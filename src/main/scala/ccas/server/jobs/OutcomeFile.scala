package ccas.server.jobs

import java.io.IOException
import java.nio.channels.FileChannel
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, StandardCopyOption, StandardOpenOption}

import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

import zio.{Task, ZIO}
import zio.json.{DecoderOps, EncoderOps}

import ccas.analysis.tables.subtypes.JobRunId

/** A job's outcome saved beside its log as `<job-id>.outcome`, from when its work ends until the outcome is recorded,
  * so a boot can record one the database refused before the server stopped (ADR 0033). The log sweep matches only
  * `*.log`, so it never removes one.
  */
object OutcomeFile {

  private val Suffix = ".outcome"

  /** Written whole or not at all: a temporary file, then an atomic move. */
  def save(logDir: Path, id: JobRunId, outcome: JobOutcome): Task[Unit] =
    ZIO.attemptBlocking {
      val temp = Files.createTempFile(logDir, s"${JobRunId.unwrap(id)}.", ".tmp")
      try {
        Files.writeString(temp, outcome.toJson, StandardCharsets.UTF_8)
        // On disk before the move, or a power cut could leave the moved file empty: the case the file is for.
        val channel = FileChannel.open(temp, StandardOpenOption.WRITE)
        try channel.force(true)
        finally channel.close()
        Files.move(temp, path(logDir, id), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
      } catch {
        // Nothing else removes it: the sweep matches only `*.log`.
        case e: Throwable =>
          try Files.deleteIfExists(temp)
          catch { case NonFatal(cleanup) => e.addSuppressed(cleanup) }
          throw e
      }
      ()
    }

  def read(logDir: Path, id: JobRunId): Task[JobOutcome] = {
    val file = path(logDir, id)
    ZIO
      .attemptBlocking(Files.readString(file, StandardCharsets.UTF_8))
      .flatMap(json => ZIO.fromEither(json.fromJson[JobOutcome]).mapError(e => new IOException(s"$file: $e")))
  }

  def delete(logDir: Path, id: JobRunId): Task[Unit] =
    ZIO.attemptBlocking(Files.deleteIfExists(path(logDir, id))).unit

  /** The jobs with an outcome saved in `logDir`. */
  def list(logDir: Path): Task[List[JobRunId]] =
    ZIO.attemptBlocking {
      val stream = Files.newDirectoryStream(logDir, s"*$Suffix")
      try stream.iterator().asScala.map(p => JobRunId(p.getFileName.toString.stripSuffix(Suffix))).toList
      finally stream.close()
    }

  private[jobs] def path(logDir: Path, id: JobRunId): Path = logDir.resolve(s"${JobRunId.unwrap(id)}$Suffix")
}
