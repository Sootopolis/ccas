package ccas.analysis.tables

import java.sql.SQLException
import java.time.Instant
import java.time.temporal.ChronoUnit

import zio.{duration2DurationOps, Clock, Duration, RIO, Scope, UIO, ZIO, ZIOAppDefault}

import ccas.utils.ProgressDisplay
import ccas.utils.client.{ApiFetchFailure, ApiResponseBody, ApiResponseCache, BodyStore, ClientConfig, ClientStats}
import ccas.utils.config.Settings
import ccas.utils.sql.PostgresClient

object Tables extends ZIOAppDefault {

  override def run: RIO[Scope, Unit] =
    ProgressDisplay.installed {
      for {
        _ <- ensureTables.provide(PostgresClient.live(), BodyStore.live, Settings.live)
        _ <- ZIO.logInfo("All tables ensured")
      } yield ()
    }

  /** [[ensureTables]] with its [[BodyStore]] self-provided, so it fits the `PostgresClient.live(onInit = ...)` hook —
    * which runs the init effect with only `PostgresClient` in scope. The store instance is scoped to the init run
    * (a fresh, cheap client, distinct from the long-lived one the app wires into `ChessComClient`).
    *
    * Health tracking is per-instance, so a store outage spanning startup logs its one WARN here and another from the
    * long-lived instance later. Two lines for one outage is the accepted cost of not threading a shared store
    * through the pool's init hook.
    */
  val ensureTablesOnInit: RIO[PostgresClient & Settings, Unit] =
    ensureTables.provideSomeLayer[PostgresClient & Settings](BodyStore.live)

  def ensureTables: RIO[PostgresClient & BodyStore, Unit] =
    for {
      _ <- AppSetting.createTable
      _ <- Player.createTable
      _ <- PlayerMatchRef.createTable
      _ <- PlayerTournamentRef.createTable
      _ <- PlayerSnapshot.createTable
      _ <- Club.createTable
      _ <- ClubName.createTable
      _ <- ClubName.backfill
      _ <- PlayerName.createTable
      _ <- PlayerName.backfill
      _ <- PlayerClubList.createTable
      _ <- ClubAdmin.createTable
      _ <- ClubMatchRef.createTable
      _ <- PlayerRefSkip.createTable
      _ <- ClubRefSkip.createTable
      _ <- ClubMember.createTable
      _ <- ClubRosterCoverage.createTable
      _ <- MembershipRun.createTable
      _ <- RecruitmentCriteria.createTable
      _ <- RecruitmentAlias.createTable
      _ <- RecruitmentBlacklist.createTable
      _ <- ManagedClub.createTable
      _ <- RecruitmentRun.createTable
      _ <- RecruitmentCandidate.createTable
      _ <- PlayerRecruitmentCache.createTable
      _ <- ApiResponseBody.createTable
      _ <- ApiResponseCache.createTable
      _ <- ApiFetchFailure.createTable
      _ <- ClubMatch.createTable
      _ <- ClubMatchBoard.createTable
      _ <- ClubMatchGame.createTable
      _ <- HistoryMemberQuery.createTable
      _ <- HistoryPendingMatch.createTable
      _ <- HistoryRun.createTable
      _ <- UnresolvedBoardPlayer.createTable
      _ <- UnresolvedMatchClub.createTable
      _ <- ClientConfig.createTable
      _ <- ClientStats.createTable
    } yield ()

  /** Retention sweep for the two API-diagnostics tables, then the body objects no pointer row names any more,
    * deliberately NOT part of [[ensureTables]]: it frees an unbounded number of body objects at one round trip each, so
    * on the boot path it held the HTTP port closed for as long as the backlog took. `CcasServer` forks it alongside the
    * HTTP server instead. See docs/adr/0007-response-caching-in-postgres.md and
    * docs/adr/0039-a-body-is-uploaded-once.md.
    */
  private[ccas] def retentionSweep: RIO[PostgresClient & BodyStore, Unit] =
    ProgressDisplay.sourced("retention") {
      for {
        days        <- AppSetting.get(AppSetting.Key.CacheRetentionDays)
        failureDays <- AppSetting.get(AppSetting.Key.FetchFailureRetentionDays)
        now         <- Clock.instant
        cacheCutoff   = now.minus(days.toLong, ChronoUnit.DAYS)
        failureCutoff = now.minus(failureDays.toLong, ChronoUnit.DAYS)
        timed <- sweep(cacheCutoff, failureCutoff).timed
        (elapsed, (cacheRows, failureRows)) = timed
        _ <- ZIO.logInfo(
          s"Retention sweep: $cacheRows cache rows (>${days}d), $failureRows fetch-failure rows " +
            s"(>${failureDays}d) in ${elapsed.render}"
        )
        // Last, so it collects the objects whose pointer rows the two deletes above just freed.
        timedObjects <- ApiResponseBody.sweepUnreferencedObjects.timed
        (objectsElapsed, objectSweep) = timedObjects
        _ <- logObjectSweep(objectsElapsed, objectSweep)
      } yield ()
    }

  private[tables] def logObjectSweep(elapsed: Duration, sweep: ApiResponseBody.ObjectSweep): UIO[Unit] =
    sweep match {
      case ApiResponseBody.ObjectSweep.Swept(listed, unnamed, deleted) =>
        ZIO.logInfo(
          s"Object sweep: $unnamed of $listed body objects had no pointer row; $deleted deleted in ${elapsed.render}"
        )
      case ApiResponseBody.ObjectSweep.NotOwner(owner, database) =>
        ZIO.logWarning(
          s"Object sweep skipped: the body store belongs to database $owner, not to this one ($database), and its " +
            "objects may be named by pointer rows only that database holds. If this database has replaced it, " +
            "delete the store's owner marker (the object `owner` at the bucket root, or the file `owner` in the fs " +
            "root) and the next pass claims the store."
        )
    }

  // `ApiFetchFailure.deleteBefore` drops orphaned pointer rows too (`ApiResponseBody.deleteRowsAndSweepOrphans`), so
  // ordering it second catches pointers pinned only by a just-deleted failure row.
  private def sweep(
    cacheCutoff: Instant,
    failureCutoff: Instant
  ): ZIO[PostgresClient, SQLException, (Int, Int)] =
    for {
      cacheRows   <- ApiResponseCache.deleteBefore(cacheCutoff)
      failureRows <- ApiFetchFailure.deleteBefore(failureCutoff)
    } yield (cacheRows, failureRows)
}
