package org.openivm.spark.commands

import java.nio.file.{Files, LinkOption, Paths}
import java.nio.file.attribute.BasicFileAttributes

import scala.jdk.CollectionConverters._

import org.apache.hadoop.fs.{FileContext, Options, Path}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier

/** Public residue has no ownership receipt. Never unlink its contents. */
private[commands] object ManagedCreateResidue {
  def retainCreate(spark: SparkSession, path: Path, id: String)(verify: Path => Boolean): Boolean = {
    val conf = spark.sessionState.newHadoopConf()
    val fs   = path.getFileSystem(conf)
    if (fs.getScheme != "file")
      throw new IllegalStateException(
        s"Cannot prove an atomic, non-redirected retention of unpublished CREATE at $path. " +
          "Retry its original SQL, then replace the completed materialized view. Nothing was modified."
      )
    val original = fs.makeQualified(path)
    val retained = fs.makeQualified(
      new Path(
        org.openivm.spark.common.LakehouseRoots.workRoot(spark),
        s"_ivm/create-residue/${java.util.UUID.fromString(id)}"
      )
    )
    def local(p: Path) = Paths.get(p.toUri).toAbsolutePath.normalize()
    require(
      retained.getFileSystem(conf).getUri == fs.getUri &&
        !local(retained).startsWith(local(original)),
      "CREATE retention must use the same independent filesystem"
    )
    var parent = retained.getParent
    while (!Files.exists(local(parent), LinkOption.NOFOLLOW_LINKS)) parent = parent.getParent
    val plain = localPaths()
    require(
      plain(original) && plain(parent) &&
        Files.getFileStore(local(original)) == Files.getFileStore(local(parent)),
      s"Cannot retain a redirected unpublished CREATE at $original; retry its original SQL"
    )
    require(fs.mkdirs(retained.getParent) && plain(retained.getParent), s"Cannot prepare CREATE retention at $retained")
    val ctx = FileContext.getFileContext(fs.getUri, conf)
    ctx.rename(original, retained, Options.Rename.NONE)
    var verified = false
    try {
      require(
        !fs.exists(original) && plain(retained) && verify(retained),
        s"Unpublished CREATE changed while retaining $original at $retained"
      )
      verified = true
      true
    } finally {
      if (!verified && !fs.exists(original)) ctx.rename(retained, original, Options.Rename.NONE)
      org.apache.spark.sql.delta.DeltaLog.invalidateCache(spark, original)
    }
  }

  private def localPaths(): Path => Boolean = {
    def local(p: Path) = Paths.get(p.toUri).toAbsolutePath.normalize()
    val info           = Paths.get("/proc/self/mountinfo")
    lazy val mounts = {
      val escaped = """\\\\([0-7]{3})""".r
      Files
        .readAllLines(info)
        .asScala
        .map { line =>
          Paths.get(
            escaped.replaceAllIn(
              line.split(" ")(4),
              m => java.util.regex.Matcher.quoteReplacement(Integer.parseInt(m.group(1), 8).toChar.toString)
            )
          )
        }
        .filterNot(_.getParent == null)
        .toVector
    }
    p => {
      val raw = local(p)
      Files.isReadable(info) && raw.toRealPath() == raw && !mounts.exists(m => raw.startsWith(m)) &&
      Set("ext4", "xfs", "btrfs", "overlay", "tmpfs").contains(Files.getFileStore(raw).`type`())
    }
  }

  def release(spark: SparkSession, ident: TableIdentifier, dest: Path, stage: Path): Unit = {
    val conf = spark.sessionState.newHadoopConf()
    val fs   = dest.getFileSystem(conf)
    // ABFS presents OneLake shortcuts (including a schema shortcut) as ordinary directories.
    // No Hadoop status proves absence of redirection. Leave the path alone; promotion refuses it.
    if (fs.getScheme != "file") return
    val public         = fs.makeQualified(dest)
    val retained       = fs.makeQualified(new Path(stage.getParent.getParent, s"_ivm-create-residue/${stage.getName}"))
    val ctx            = FileContext.getFileContext(fs.getUri, conf)
    def local(p: Path) = Paths.get(p.toUri).toAbsolutePath.normalize()
    val plain          = localPaths()
    def registered     = MvCommandHelper.registeredCatalogEntry(spark, ident).nonEmpty
    if (!Files.exists(local(public), LinkOption.NOFOLLOW_LINKS)) return
    require(plain(public), s"Refusing redirected or unproven managed CREATE location: $public")
    require(Files.isDirectory(local(public), LinkOption.NOFOLLOW_LINKS), s"Not a CREATE residue directory: $public")
    if (registered || fs.exists(new Path(public, "_delta_log"))) return
    // Snapshot only plain files. Do not traverse an unknown directory or a link inside the candidate.
    def key(p: Path) = {
      val attrs = Files.readAttributes(local(p), classOf[BasicFileAttributes], LinkOption.NOFOLLOW_LINKS)
      require(attrs.fileKey() != null && !attrs.isSymbolicLink, s"Unproven CREATE residue identity: $p")
      (attrs.fileKey(), attrs.size(), attrs.lastModifiedTime())
    }
    def contents(p: Path) = {
      val children = Files.newDirectoryStream(local(p))
      try
        children
          .iterator()
          .asScala
          .map { file =>
            val entry = new Path(file.toUri)
            require(
              Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS) &&
                entry.getName != "_delta_log" && plain(entry),
              s"Refusing non-file or redirected CREATE residue: $entry"
            )
            entry.getName -> key(entry)
          }
          .toMap
      finally children.close()
    }
    val original = key(public)
    val entries  = contents(public)
    // Check every existing ancestor before mkdirs: Files itself or the quarantine root could be a link.
    var parent = retained.getParent
    while (!Files.exists(local(parent), LinkOption.NOFOLLOW_LINKS)) parent = parent.getParent
    require(
      plain(parent) && Files.getFileStore(local(parent)) == Files.getFileStore(local(public)),
      s"Unproven managed CREATE quarantine: $retained"
    )
    require(fs.mkdirs(retained.getParent) && plain(retained.getParent), s"Cannot prepare CREATE quarantine: $retained")
    require(!registered && !fs.exists(new Path(public, "_delta_log")), s"Managed CREATE location was claimed: $public")
    ctx.rename(public, retained, Options.Rename.NONE)
    var verified = false
    try {
      require(
        !registered && !fs.exists(public) && plain(retained) && key(retained) == original &&
          !fs.exists(new Path(retained, "_delta_log")) && contents(retained) == entries,
        s"Managed CREATE location changed while quarantining $public at $retained"
      )
      verified = true
    } finally {
      // Restore the original directory as one unit, including any racing commit. Never overwrite a new owner.
      if (!verified && !fs.exists(public)) ctx.rename(retained, public, Options.Rename.NONE)
    }
  }
}
