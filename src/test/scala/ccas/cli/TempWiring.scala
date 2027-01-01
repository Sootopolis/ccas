package ccas.cli

import java.nio.file.{Files, Path}
import java.util.Comparator

import scala.jdk.CollectionConverters.*
import scala.util.Using

import zio.{Task, UIO, ZIO}
import zio.http.{Response, Routes}

import ccas.cli.config.{CliConfig, ConfigWriter, CurrentClubRef}

/** A [[CliWiring]] whose files sit in a fresh temp directory and whose client answers from a [[FakeCcasServer]], so a
  * command run by a test stores what it stores there, never in the developer's own config, cache and `ccas.env`.
  */
object TempWiring {

  def apply(routes: Routes[Any, Response]): UIO[CliWiring] = tempDir.map(in(_, routes))

  def in(dir: Path, routes: Routes[Any, Response]): CliWiring =
    CliWiring(
      configFile = dir.resolve(ConfigFile),
      clubsFile = dir.resolve(CompletionCache.ClubsFile),
      criteriaFile = dir.resolve(CompletionCache.CriteriaFile),
      recentJobsFile = dir.resolve(CompletionCache.RecentJobsFile),
      serverEnvFile = dir.resolve(ServerEnvFile),
      stateDir = dir,
      clientLayer = FakeCcasServer.layer(routes)
    )

  // deleteOnExit runs last-registered first, so the leaves go before the directory, which is empty by its turn.
  def tempDir: UIO[Path] =
    ZIO.attemptBlocking {
      val dir = Files.createTempDirectory("ccas-cli")
      dir.toFile.deleteOnExit()
      List(
        ConfigFile,
        CompletionCache.ClubsFile,
        CompletionCache.CriteriaFile,
        CompletionCache.RecentJobsFile,
        ServerEnvFile
      ).foreach(leaf => dir.resolve(leaf).toFile.deleteOnExit())
      dir
    }.orDie

  /** `use` with a fresh directory, removed afterwards with whatever was left in it. */
  def withTempDir[A](use: Path => Task[A]): Task[A] =
    ZIO.acquireReleaseWith(ZIO.attemptBlocking(Files.createTempDirectory("ccas-cli"))) { dir =>
      ZIO.attemptBlocking {
        Using.resource(Files.walk(dir))(_.sorted(Comparator.reverseOrder()).iterator().asScala.foreach(Files.delete))
      }.ignore
    }(use)

  /** Stores `pointerOption` as `current_club`, as `ccas use-club` leaves it. */
  def storePointer(wiring: CliWiring, pointerOption: Option[String]): Task[Unit] =
    ZIO.foreachDiscard(pointerOption.map(CurrentClubRef.parse)) { pointer =>
      ConfigWriter.setCurrentClub(wiring.configFile, pointer.clubIdOption, pointer.slug)
    }

  /** `current_club` as the next command would load it. */
  def storedPointer(wiring: CliWiring): Task[Option[String]] =
    CliConfig.load(wiring.configFile).mapBoth(new RuntimeException(_), _.currentClubOption)

  /** A regular file in `dir` where a test needs a directory, so that a write beneath it cannot land. */
  def blocker(dir: Path): UIO[Path] =
    ZIO.attemptBlocking {
      val file = Files.writeString(dir.resolve("not-a-dir"), "")
      file.toFile.deleteOnExit()
      file
    }.orDie

  private val ConfigFile    = "config.conf"
  private val ServerEnvFile = "ccas.env"
}
