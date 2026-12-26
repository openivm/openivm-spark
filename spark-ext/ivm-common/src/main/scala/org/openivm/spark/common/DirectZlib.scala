package org.openivm.spark.common

import java.nio.ByteBuffer
import java.util.Objects
import java.util.zip.{Deflater, Inflater}

/** zlib that never pins a Java array. The JDK's array overloads hold their arrays in a JNI critical region for the
  * whole native call, and a collection requested meanwhile waits for it: a GCLocker-initiated collection, whose
  * stalled allocations fail after a few retries once the heap is nearly full. These codecs copy each slice through
  * direct buffers, so zlib reads and writes native memory only. The streams they write and read are unchanged.
  */
private[spark] object DirectZlib {
  val SliceBytes: Int = 64 * 1024

  /** The caller's input, copied into a direct buffer one slice at a time as zlib consumes it. */
  private final class Pending {
    val buffer: ByteBuffer         = ByteBuffer.allocateDirect(SliceBytes)
    private var array: Array[Byte] = _
    private var offset             = 0
    var remaining                  = 0
    clear()

    def hold(input: Array[Byte], off: Int, len: Int): Unit = {
      Objects.checkFromIndexSize(off, len, input.length)
      clear()
      array = input
      offset = off
      remaining = len
    }

    def clear(): Unit = {
      array = null
      offset = 0
      remaining = 0
      buffer.clear()
      buffer.limit(0)
    }

    def refill(): Unit =
      if (!buffer.hasRemaining && remaining > 0) {
        val n = math.min(remaining, buffer.capacity)
        buffer.clear()
        buffer.put(array, offset, n)
        buffer.flip()
        offset += n
        remaining -= n
        if (remaining == 0) array = null
      }
  }

  final class Compressor(level: Int, nowrap: Boolean) extends Deflater(level, nowrap) {
    private val pending   = new Pending
    private val output    = ByteBuffer.allocateDirect(SliceBytes)
    private var finishing = false
    super.setInput(pending.buffer)

    override def setInput(input: Array[Byte], off: Int, len: Int): Unit = {
      pending.hold(input, off, len)
      super.setInput(pending.buffer)
    }

    override def needsInput(): Boolean = pending.remaining == 0 && super.needsInput()

    // zlib ends the stream with the slice it holds, so a finish waits for the caller's last slice.
    override def finish(): Unit = if (pending.remaining == 0) super.finish() else finishing = true

    private def load(): Unit = {
      pending.refill()
      if (finishing && pending.remaining == 0) {
        finishing = false
        super.finish()
      }
    }

    override def deflate(b: Array[Byte], off: Int, len: Int, flush: Int): Int = {
      Objects.checkFromIndexSize(off, len, b.length)
      load()
      output.clear()
      output.limit(math.min(len, output.capacity))
      val n = super.deflate(output, flush)
      output.flip()
      output.get(b, off, n)
      n
    }

    override def deflate(out: ByteBuffer, flush: Int): Int = {
      load()
      super.deflate(out, flush)
    }

    override def reset(): Unit = {
      super.reset()
      pending.clear()
      finishing = false
      super.setInput(pending.buffer)
    }
  }

  final class Decompressor(nowrap: Boolean) extends Inflater(nowrap) {
    private val pending = new Pending
    private val output  = ByteBuffer.allocateDirect(SliceBytes)
    super.setInput(pending.buffer)

    override def setInput(input: Array[Byte], off: Int, len: Int): Unit = {
      pending.hold(input, off, len)
      super.setInput(pending.buffer)
    }

    override def needsInput(): Boolean = pending.remaining == 0 && super.needsInput()

    override def getRemaining(): Int = pending.remaining + super.getRemaining()

    override def inflate(b: Array[Byte], off: Int, len: Int): Int = {
      Objects.checkFromIndexSize(off, len, b.length)
      pending.refill()
      output.clear()
      output.limit(math.min(len, output.capacity))
      val n = super.inflate(output)
      output.flip()
      output.get(b, off, n)
      n
    }

    override def inflate(out: ByteBuffer): Int = {
      pending.refill()
      super.inflate(out)
    }

    override def reset(): Unit = {
      super.reset()
      pending.clear()
      super.setInput(pending.buffer)
    }
  }

  // One idle codec per thread, so a stream of blocks reuses its native and direct memory.
  private val idleCompressor   = new ThreadLocal[Compressor]
  private val idleDecompressor = new ThreadLocal[Decompressor]

  /** Runs `f` with this thread's zlib-format compressor at the default level. */
  def compressing[A](f: Deflater => A): A = {
    val codec = Option(idleCompressor.get()).getOrElse(new Compressor(Deflater.DEFAULT_COMPRESSION, false))
    idleCompressor.remove()
    try f(codec)
    finally {
      codec.reset()
      idleCompressor.set(codec)
    }
  }

  /** Runs `f` with this thread's zlib-format decompressor. */
  def decompressing[A](f: Inflater => A): A = {
    val codec = Option(idleDecompressor.get()).getOrElse(new Decompressor(false))
    idleDecompressor.remove()
    try f(codec)
    finally {
      codec.reset()
      idleDecompressor.set(codec)
    }
  }
}
