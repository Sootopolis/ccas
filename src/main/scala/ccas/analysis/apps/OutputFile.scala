package ccas.analysis.apps

import java.nio.file.{FileAlreadyExistsException, Files, NoSuchFileException, Path}
import java.nio.file.StandardOpenOption.CREATE_NEW
import java.time.format.DateTimeFormatter

import scala.annotation.tailrec
import scala.jdk.CollectionConverters.*
import scala.util.Using

import zio.{Clock, RIO, RLayer, UIO, ZIO, ZLayer}

import ccas.api.misc.subtypes.ClubSlug
import ccas.utils.AppDir
import ccas.utils.config.Settings
import ccas.utils.errors.safeMessageNaming

/** Where this process writes reports: [[OutputFile.Root]], resolved once. One that can't be resolved fails the write
  * that needs it, not the process, since a server writes a report only when it stops a History job midway.
  */
final case class ReportRoot(resolved: Either[String, Path])

object ReportRoot {

  def at(path: Path): ReportRoot = ReportRoot(Right(path))

  val live: RLayer[Settings, ReportRoot] =
    ZLayer(ZIO.serviceWithZIO[Settings](OutputFile.Root.resolvedIn).map(ReportRoot(_)))
}

/** Where an app writes a report. Each write first moves the app's earlier output in that directory into `archive/`.
  * Output goes to `<Root>/{clubSlug}/{timestamp}-{appName}.{ext}`, so one club's history reads in order. A name already
  * taken, there or in `archive/`, gains a counter (`{timestamp}.1-{appName}.{ext}`) rather than replacing the file there.
  */
object OutputFile {

  /** Where reports go: `output.directory` (`CCAS_OUTPUT_DIR`), else `$XDG_DATA_HOME/ccas/output`. */
  val Root: AppDir = AppDir(
    configKey = "output.directory",
    overrideVar = "CCAS_OUTPUT_DIR",
    base = AppDir.XdgBase.Data,
    leaf = "output"
  )

  private val dateTimeFormat = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss")

  def writeAndLog(appName: String, clubSlug: ClubSlug, content: String, ext: String = "txt"): RIO[ReportRoot, Unit] =
    write(appName, clubSlug, content, ext).flatMap(path => ZIO.logInfo(s"Output written to $path"))

  // No warning for a relative root, unlike the job-log directory: `writeAndLog` logs each absolute path.
  def write(appName: String, clubSlug: ClubSlug, content: String, ext: String = "txt"): RIO[ReportRoot, Path] =
    for {
      root  <- ZIO.serviceWithZIO[ReportRoot](r => ZIO.fromEither(r.resolved).mapError(new IllegalArgumentException(_)))
      stamp <- Clock.localDateTime.map(_.format(dateTimeFormat))
      dir    = root.toAbsolutePath.resolve(ClubSlug.unwrap(clubSlug))
      suffix = s"-$appName.$ext"
      _    <- ZIO.attemptBlocking(Files.createDirectories(dir))
      _    <- archiveExisting(dir, suffix)
      path <- ZIO.attemptBlocking(claimFreeName(dir, stamp, suffix)(Files.writeString(_, content, CREATE_NEW)))
    } yield path

  // A report that can't be archived is left in place with a warning: the write that follows takes a free name.
  private def archiveExisting(dir: Path, suffix: String): UIO[Unit] =
    ZIO
      .attemptBlocking(Using.resource(Files.list(dir))(_.iterator().asScala.filter(isReport(_, suffix)).toList))
      .foldZIO(
        error => ZIO.logWarning(s"could not list earlier reports in ${error.safeMessageNaming(dir)}"),
        reports => ZIO.foreachDiscard(reports)(archive(dir, suffix, _))
      )

  private def isReport(path: Path, suffix: String): Boolean =
    Files.isRegularFile(path) && path.getFileName.toString.endsWith(suffix)

  private def archive(dir: Path, suffix: String, report: Path): UIO[Unit] = {
    val archiveDir = dir.resolve("archive")
    val stem       = report.getFileName.toString.stripSuffix(suffix)
    ZIO
      .attemptBlocking {
        Files.createDirectories(archiveDir)
        claimFreeName(archiveDir, stem, suffix)(Files.move(report, _))
      }
      .unit
      .catchAll {
        // A concurrent write to the same directory may have already moved it.
        case _: NoSuchFileException => ZIO.unit
        case e                      => ZIO.logWarning(s"could not archive ${e.safeMessageNaming(report)}")
      }
  }

  /** Makes a file with `create`, at the first of `{stem}{suffix}`, `{stem}.1{suffix}`, `{stem}.2{suffix}`, … that is
    * free; the counter's `.` sorts after the `-` that begins `suffix`, so `{stem}.1` lists after `{stem}`. `create` must
    * throw `FileAlreadyExistsException` rather than replace a file already there.
    */
  private def claimFreeName(dir: Path, stem: String, suffix: String)(create: Path => Path): Path = {
    @tailrec
    def attempt(n: Int): Path = {
      val path = dir.resolve(if (n == 0) s"$stem$suffix" else s"$stem.$n$suffix")
      val taken =
        try { create(path); false }
        catch { case _: FileAlreadyExistsException => true }
      if (taken) attempt(n + 1) else path
    }
    attempt(0)
  }
}
