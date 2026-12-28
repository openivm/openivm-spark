package org.openivm.spark.common

import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.{ByteArrayInputStream, ByteArrayOutputStream}
import java.nio.ByteBuffer
import java.util.zip.{Deflater, DeflaterOutputStream, Inflater, InflaterInputStream}
import scala.util.Random

class DirectZlibSpec extends AnyFunSpec with Matchers {
  // Runs of text and of random bytes, so zlib both compresses and stores.
  private def payload(size: Int): Array[Byte] = {
    val random = new Random(size)
    Array.tabulate(size)(i => if ((i / 8192) % 2 == 0) ('a' + i % 23).toByte else random.nextInt(256).toByte)
  }

  private def deflate(data: Array[Byte], deflater: Deflater, write: Int, buffer: Int): Array[Byte] = {
    val sink   = new ByteArrayOutputStream()
    val stream = new DeflaterOutputStream(sink, deflater, buffer)
    data.grouped(math.max(1, write)).foreach(stream.write(_))
    stream.close()
    sink.toByteArray
  }

  private def inflate(data: Array[Byte], inflater: Inflater, read: Int, buffer: Int): Array[Byte] = {
    val stream = new InflaterInputStream(new ByteArrayInputStream(data), inflater, buffer)
    val sink   = new ByteArrayOutputStream()
    val chunk  = new Array[Byte](read)
    var n      = stream.read(chunk)
    while (n >= 0) {
      sink.write(chunk, 0, n)
      n = stream.read(chunk)
    }
    sink.toByteArray
  }

  // The documented Deflater loop: all input, then finish, then deflate until finished. Bounded, so a stall fails.
  private def drain(codec: Deflater, data: Array[Byte])(step: (Deflater, Array[Byte]) => Int): Array[Byte] = {
    codec.setInput(data)
    codec.finish()
    val sink  = new ByteArrayOutputStream()
    val chunk = new Array[Byte](DirectZlib.SliceBytes)
    var calls = 0
    while (!codec.finished() && calls < 1000) {
      sink.write(chunk, 0, step(codec, chunk))
      calls += 1
    }
    sink.toByteArray
  }

  private val sizes = Seq(0, 1, DirectZlib.SliceBytes - 1, DirectZlib.SliceBytes, DirectZlib.SliceBytes + 1, 3 << 18)

  it("writes the JDK's exact zlib and raw deflate bytes, and each side reads the other's") {
    for (
      nowrap <- Seq(false, true); size <- sizes; (write, buffer) <- Seq(1 -> 512, 4096 -> 512, (1 << 20) -> (1 << 17))
    ) {
      val data = payload(size)
      val ours = deflate(data, new DirectZlib.Compressor(Deflater.DEFAULT_COMPRESSION, nowrap), write, buffer)
      val jdk  = deflate(data, new Deflater(Deflater.DEFAULT_COMPRESSION, nowrap), write, buffer)
      withClue(s"nowrap=$nowrap size=$size write=$write buffer=$buffer: ") {
        ours shouldBe jdk
        inflate(jdk, new DirectZlib.Decompressor(nowrap), math.max(1, write), buffer) shouldBe data
        inflate(ours, new Inflater(nowrap), math.max(1, write), buffer) shouldBe data
      }
    }
  }

  it("reuses this thread's codecs across streams without carrying state over") {
    val blocks  = Seq(payload(3 << 18), payload(0), payload(DirectZlib.SliceBytes + 1))
    val written = blocks.map(data => DirectZlib.compressing(deflate(data, _, 1000, 1 << 16)))
    written.map(_.toSeq) shouldBe blocks.map(deflate(_, new Deflater(), 1000, 1 << 16).toSeq)
    written.map(data => DirectZlib.decompressing(inflate(data, _, 777, 1 << 16)).toSeq) shouldBe blocks.map(_.toSeq)
  }

  it("finishes a stream only after the last slice of a larger input, through either deflate overload") {
    val data = payload(3 << 18)
    val jdk  = drain(new Deflater(), data)(_.deflate(_))
    val ours = drain(new DirectZlib.Compressor(Deflater.DEFAULT_COMPRESSION, false), data)(_.deflate(_))
    val viaBuffer = drain(new DirectZlib.Compressor(Deflater.DEFAULT_COMPRESSION, false), data) { (codec, chunk) =>
      val out = ByteBuffer.wrap(chunk)
      codec.deflate(out)
      out.position()
    }
    inflate(ours, new Inflater(), 1 << 16, 1 << 16) shouldBe data
    ours shouldBe jdk
    viaBuffer shouldBe jdk
  }

  it("inflates array input larger than a slice into a ByteBuffer") {
    val data     = payload(3 << 18)
    val inflater = new DirectZlib.Decompressor(false)
    inflater.setInput(drain(new Deflater(), data)(_.deflate(_)))
    val restored = ByteBuffer.allocate(data.length)
    var calls    = 0
    while (!inflater.finished() && calls < 1000) {
      inflater.inflate(restored)
      calls += 1
    }
    restored.array() shouldBe data
  }
}
