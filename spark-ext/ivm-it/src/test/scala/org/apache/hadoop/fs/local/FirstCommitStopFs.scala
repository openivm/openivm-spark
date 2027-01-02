package org.apache.hadoop.fs.local

import java.net.URI

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path

class FirstCommitStopFs(uri: URI, conf: Configuration) extends LocalFs(uri, conf) {
  override def renameInternal(src: Path, dst: Path, overwrite: Boolean): Unit = {
    if (FirstCommitStopFs.destination.contains(dst.toUri.getPath)) Runtime.getRuntime.halt(73)
    super.renameInternal(src, dst, overwrite)
  }
}

object FirstCommitStopFs {
  @volatile var destination: Option[String] = None
}
