package ccas.cli

import java.nio.file.{Files, NoSuchFileException, Path}
import java.nio.file.attribute.FileTime

import scala.jdk.CollectionConverters.*

import zio.{Clock, Console, UIO, ZIO}

/** Maintains the cache files the generated shell completions read — club slugs, criteria names and recent job ids. Every
  * operation is best-effort: IO errors are swallowed and never change a command's exit code (completion is a convenience, not
  * correctness). Each takes the file it works on: outside tests, a [[CliWiring]]'s, under the XDG cache directory,
  * matching the paths the emitted scripts read.
  */
private[cli] object CompletionCache {

  /** The files' names, for a [[CliWiring]] to place and [[CompletionEmitter]]'s scripts to read. */
  val ClubsFile      = "clubs.txt"
  val CriteriaFile   = "criteria.txt"
  val RecentJobsFile = "recent-jobs.txt"

  // Refresh a cache of names only when missing or older than this, so its requests aren't added to every command — just
  // an occasional one.
  private val NamesTtlMillis: Long = 6L * 60 * 60 * 1000

  // Cap on retained recent job ids (newest first).
  private val MaxRecentJobs = 50

  /** True when a cache of names is absent or older than the TTL (any IO error is treated as "stale" → refresh). Reads
    * the time via `Clock.instant` rather than the wall clock so the TTL boundary is testable under `TestClock`.
    */
  def stale(file: Path): UIO[Boolean] =
    Clock.instant.flatMap { now =>
      ZIO.attemptBlocking {
        !Files.exists(file) || {
          val ageMillis = now.toEpochMilli - Files.getLastModifiedTime(file).toInstant.toEpochMilli
          ageMillis > NamesTtlMillis
        }
      }.orElseSucceed(true)
    }

  /** The cached club slugs, one per line, for `ccas use-club`'s offline typo hint — never a source of truth.
    * `Some(slugs)` when the cache was read — an empty list then genuinely means "no clubs cached". `None` when the file
    * is there but unreadable (bad permissions, corrupt bytes, not a regular file).
    *
    * The distinction matters: "I know of no clubs" and "I could not find out" are different answers, and collapsing
    * them to `Nil` makes the second silently indistinguishable from the first — so the *least* certain state produces
    * the *least* output. An unreadable cache is also a persistent, user-fixable condition that breaks shell completion
    * too (the generated scripts `cat` this same file), so callers should say something rather than shrug. Still never
    * fails: a broken cache must not change any command's exit code. A file that vanishes mid-read counts as absent, not
    * unreadable — that is a benign race with `invalidate`, not a misconfiguration.
    */
  def readClubs(file: Path): UIO[Option[List[String]]] =
    ZIO
      .attemptBlocking {
        if (Files.exists(file)) { Files.readAllLines(file).asScala.toList.map(_.trim).filter(_.nonEmpty) }
        else { Nil }
      }
      .map(Some(_))
      .catchSome { case _: NoSuchFileException => ZIO.some(Nil) }
      .orElseSucceed(None)

  /** Overwrite a cache with one name per line, in the order given, each once: two clubs can answer to one slug (#254), or
    * share a criteria name. A name holding a line break or a tab is left out: a line can't hold the one, and fish cuts a name at the other. `false` means the write failed
    * and the cache is unchanged, so completion won't reflect this list — an unwritable cache directory otherwise leaves
    * completion permanently dead with nothing said. Callers for whom the refresh is incidental should discard the
    * result; a caller acting on an explicit request about club setup should report it. Never fails.
    */
  def writeNames(file: Path, names: List[String]): UIO[Boolean] =
    ZIO.attemptBlocking {
      createParent(file)
      val unique = names.distinct.filterNot(_.exists(c => c == '\n' || c == '\r' || c == '\t'))
      val trailing = if (unique.isEmpty) { "" }
      else { "\n" }
      Files.writeString(file, unique.mkString("", "\n", trailing))
    }.isSuccess

  /** Warn that a clubs-cache write to `file` failed. Naming the path is the actionable part: an unwritable cache
    * directory (a root-owned one left by a `sudo ccas` run is the usual cause) otherwise leaves tab-completion silently
    * dead with nothing to pull on. Advisory only: the command still succeeds.
    */
  def reportClubsWriteFailed(file: Path): UIO[Unit] =
    Console
      .printLineError(
        s"warning: could not update the club cache at $file — " +
          "shell completion won't reflect your managed clubs until that is writable"
      )
      .ignore

  /** Seed the clubs cache from the config's `default_clubs` so completion has suggestions before any server round-trip.
    * No-op when the list is empty or the cache already exists (an authoritative refresh must win). The seed file's
    * mtime is stamped to the epoch so [[stale]] still treats it as stale — the next server-touching command
    * replaces it with real slugs rather than trusting the seed for the full TTL.
    */
  def seedClubs(file: Path, clubs: List[String]): UIO[Unit] =
    ZIO.attemptBlocking {
      if (clubs.nonEmpty && !Files.exists(file)) {
        createParent(file)
        Files.writeString(file, clubs.mkString("", "\n", "\n"))
        Files.setLastModifiedTime(file, FileTime.fromMillis(0L))
        ()
      }
    }.ignore

  /** Delete a cache of names so the next [[stale]] check refreshes it, bypassing the TTL: for a caller that has
    * learnt a cached name may be wrong, which waiting out the 6h TTL would re-suggest on retry.
    */
  def invalidate(file: Path): UIO[Unit] =
    ZIO.attemptBlocking(Files.deleteIfExists(file)).unit.ignore

  /** Make a cache of names [[stale]] but keep it, for a caller that has changed what belongs in it: the names it holds are
    * offered until a refresh replaces them, which may fail.
    */
  def expire(file: Path): UIO[Unit] =
    Clock.instant.flatMap { now =>
      ZIO.attemptBlocking {
        Files.setLastModifiedTime(file, FileTime.from(now.minusMillis(NamesTtlMillis + 1)))
      }.unit.ignore
    }

  /** Prepend a job id (newest first), dropping any earlier duplicate and capping the list at [[MaxRecentJobs]]. */
  def appendJob(file: Path, jobId: String): UIO[Unit] =
    ZIO.attemptBlocking {
      createParent(file)
      val existing =
        if (Files.exists(file)) { Files.readAllLines(file).asScala.toList.filter(_.nonEmpty) }
        else { Nil }
      val updated = (jobId :: existing.filterNot(_ == jobId)).take(MaxRecentJobs)
      Files.writeString(file, updated.mkString("", "\n", "\n"))
    }.ignore

  private def createParent(file: Path): Unit = {
    Option(file.getParent).foreach(Files.createDirectories(_))
    ()
  }
}
