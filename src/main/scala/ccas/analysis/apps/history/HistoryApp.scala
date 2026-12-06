package ccas.analysis.apps.history

import java.time.{Duration as JDuration, Instant}

import zio.{Clock, Ref, RIO, URIO, ZEnvironment, ZIO}

import HistoryUtils.*

import ccas.analysis.apps.membership.MembershipApp
import ccas.analysis.tables.*
import ccas.analysis.tables.subtypes.{HistoryRunId, JobRunId}
import ccas.api.misc.subtypes.*
import ccas.utils.{display, ProgressDisplay}
import ccas.utils.client.ChessComClient
import ccas.utils.sql.PostgresClient

/** Discovers and persists a chess club's match history by crawling the Chess.com API.
  *
  * Starting from every player who was ever a member, on its roster or on its side of a board, it collects match IDs,
  * fetches match data, and follows links to players newly met on its side in breadth-first waves until no new matches
  * remain.
  *
  * Run modes, the four phases, and how unresolved clubs and board players are recorded: `docs/architecture.md`, under
  * "Applications" → "`HistoryApp` run modes". Submitted as `POST /api/jobs/history` (`JobOptions.HistoryOptions`).
  */
object HistoryApp {

  private case class InitResult(
    memberIds: Set[PlayerId],
    memberNames: Map[PlayerId, Username],
    queriedIds: Set[PlayerId],
    ctx: ProcessingContext,
    startedAt: Instant,
    runId: HistoryRunId
  )

  private def initialize(
    clubSlug: ClubSlug,
    expectedClubIdOption: Option[ClubId],
    full: Boolean,
    trigger: RunTrigger,
    jobRunIdOption: Option[JobRunId]
  ): RIO[ProgressDisplay & ChessComClient & PostgresClient, InitResult] =
    for {
      _ <- ZIO.logInfo(s"=== HistoryApp: $clubSlug ===")
      _ <- ZIO.logInfo("Phase 1: Initializing...")
      reconciled <- MembershipApp.reconcile(
        clubSlug = clubSlug,
        expectedClubIdOption = expectedClubIdOption,
        trustUsernames = true,
        jobRunIdOption = jobRunIdOption
      )
      // By id: reconcile may have followed a rename, leaving `clubSlug` stale. Everything past here uses `club.slug`.
      club <- Club.selectId(reconciled.clubId)
        .someOrFail(IllegalStateException(s"Club #${ClubId.unwrap(reconciled.clubId)} not found after reconcile"))
      clubId = club.clubId
      (rows, playedForClub, processedCount, queriedIds) <-
        ClubMember.selectClub(clubId) <&>
          ClubMatchBoard.selectPlayerIdsForClub(clubId) <&>
          ClubMatch.countForClub(clubId) <&>
          HistoryMemberQuery.selectClubPlayerIds(clubId)
      // A player on the club's side of a board was a member when the match started (ADR 0023).
      memberIds = rows.map(_.playerId).toSet ++ playedForClub
      memberNames <- PlayerName.selectCurrentNames(memberIds)
      _           <- HistoryPendingMatch.resetStatuses(clubId)
      startedAt   <- Clock.instant
      runId       <- HistoryRun.insert(clubId, trigger, startedAt, jobRunIdOption)
      _ <- ZIO.logInfo(
        s"  Members: ${memberIds.size}, Processed matches: $processedCount, Queried members: ${queriedIds.size}"
      )
      knownPlayersInit = memberNames.map((playerId, username) => username.value -> playerId)
      effectiveQueriedIds =
        if (full) { Set.empty[PlayerId] }
        else { queriedIds }
      client <- ZIO.service[ChessComClient]
      // Phase 2 crawls every member not queried already, so a member met on a board needs no crawl of its own.
      ctx <- ProcessingContext.make(client, clubId, club.slug, knownPlayersInit, memberIds ++ effectiveQueriedIds)
    } yield InitResult(memberIds, memberNames, effectiveQueriedIds, ctx, startedAt, runId)

  /** Orchestrates the 4-phase discover workflow for a club's match history. `includeFinished = false` is the
    * active-only fast path (Registration + InProgress); `true` also re-queues already-stored recently-Finished matches.
    */
  def discover(
    clubSlug: ClubSlug,
    expectedClubIdOption: Option[ClubId],
    full: Boolean,
    includeFinished: Boolean,
    refreshMinHours: Option[Int],
    trigger: RunTrigger,
    jobRunIdOption: Option[JobRunId]
  ): RIO[ProgressDisplay & ChessComClient & PostgresClient, Unit] =
    for {
      pgClient <- ZIO.service[PostgresClient]
      display  <- ZIO.service[ProgressDisplay]

      // === Phase 1: Initialize ===
      InitResult(memberIds, memberNames, queriedIds, ctx, startedAt, runId) <-
        initialize(clubSlug, expectedClubIdOption, full, trigger, jobRunIdOption)

      seedClubRef   <- Ref.make(0)
      memberSeedRef <- Ref.make(MemberSeedResult.empty)
      seedStaleRef  <- Ref.make(0)
      refreshedRef  <- Ref.make(0)
      // Flipped once the success-path finalizer commits, so the onInterrupt finalizer below skips a second
      // (partial-stats) finalize on a late interrupt — see #137.
      finalizedRef <- Ref.make(false)

      // === Phases 2-4: Seed + Process + Finalize (interrupt-safe as a whole) ===
      // The guard spans Phase 4 too, so an interrupt landing in finalization no longer escapes between the old
      // Phases-2-3-only guard and the finalize step, stranding a non-terminal history_run (#137). The success-path
      // finalizer (HistoryRun.complete + logSummary + finalizedRef) and the onInterrupt finalizer are mutually
      // exclusive: success runs atomically (uninterruptible) and flips finalizedRef, so a late interrupt skips the
      // interrupt path; an interrupt anywhere earlier finds finalizedRef false and completes the run with partial stats.
      _ <- {
        for {
          // Phase 2: Seed match IDs
          _ <- ZIO.logInfo(
            "Phase 2: Seeding match IDs " +
              (if (includeFinished) { "(incl. recently-finished)..." }
               else { "(active-only)..." })
          )
          (resolvedClubs, resolvedPlayers) <-
            HistorySeeding.retryUnresolvedClubs(ctx.client) <&> HistorySeeding.retryUnresolvedPlayers(ctx.client)
          _ <- ZIO.whenDiscard(resolvedClubs > 0 || resolvedPlayers > 0) {
            ZIO.logInfo(s"  Resolved $resolvedClubs clubs, $resolvedPlayers players from previous runs")
          }
          _ <- ZIO.whenDiscard(full) {
            ZIO.logInfo("  --full: clearing member query history") *> HistoryMemberQuery.deleteClub(ctx.clubId)
          }
          // Listing-seed exclusion: active-only excludes everything already stored (so known matches — chiefly
          // recently-Finished — aren't re-fetched, while genuinely-new matches of any status still seed); legacy
          // excludes only settled (>90-day Finished) matches. Known actively-changing matches are re-queued below
          // by seedStaleMatches' active branch regardless.
          excludeMatchIds <-
            if (includeFinished) { ClubMatch.selectSettledMatchIdsForClub(ctx.clubId) }
            else { ClubMatch.selectMatchIdsForClub(ctx.clubId) }

          seedClub <-
            HistorySeeding
              .seedFromClubMatches(
                ctx.client,
                ctx.clubId,
                ctx.clubSlug,
                ctx.seedClubMatchesUnchanged
              )
          _ <- seedClubRef.set(seedClub)
          _ <- ZIO.logInfo(s"  Club matches endpoint: $seedClub new match IDs")

          memberSeed <-
            HistorySeeding.seedFromMemberMatches(
              client = ctx.client,
              clubId = ctx.clubId,
              clubSlug = ctx.clubSlug,
              memberIds = memberIds,
              queriedIds = queriedIds,
              memberNames = memberNames,
              excludeMatchIds = excludeMatchIds,
              unchangedPlayerCounter = ctx.seedPlayerMatchesUnchanged,
              progress = memberSeedRef
            )
          _ <- ZIO.logInfo(
            s"  Member match lists: ${memberSeed.seeded} new IDs (queried: ${memberSeed.queried}, skipped: ${memberSeed.skipped}, failed: ${memberSeed.failed})"
          )

          seedStale <- HistorySeeding.seedStaleMatches(ctx.clubId, includeFinished)
          _         <- seedStaleRef.set(seedStale)
          _         <- ZIO.logInfo(s"  Stale match re-queue: $seedStale matches queued")

          // Phase 3: Process matches (BFS waves). `excludeMatchIds` is the pre-Phase-2 snapshot — matches stored
          // mid-run aren't in it, so a later wave's discovered-player listing may re-queue one. That costs only a
          // pending-table row, not an API call: `ProcessingContext.matchCache` dedupes the fetch within the run. Same
          // staleness the prior `settledMatchIds` snapshot had, so no behavioural regression.
          _  <- ZIO.logInfo("Phase 3: Processing matches...")
          ws <- HistoryProcessing.processWaves(ctx, excludeMatchIds)

          // Phase 3.5: Refresh settled matches (if --refresh)
          refreshed <- refreshMinHours match {
            case Some(hours) =>
              ZIO.logInfo("Phase 3.5: Refreshing settled matches...") *>
                HistoryProcessing.refreshSettledMatches(ctx, hours)
            case None => ZIO.succeed(0)
          }
          _ <- refreshedRef.set(refreshed)
          waveStats = ws.copy(matchesRefreshed = refreshed)

          // === Phase 4: Finalize ===
          stats = waveStats.withSeeding(memberSeed, seedClub, seedStale)
          // Complete + summary + flag commit atomically: an interrupt can't split them (leaving the run marked complete
          // but unlogged, or finalizedRef unset). logSummary lands the completion summary in the per-job log for HTTP-
          // and scheduler-submitted jobs too — the silent-tail gap membership #130 closed for reconcile.
          _ <- (completeRun("Complete", runId, startedAt, stats) *> finalizedRef.set(true)).uninterruptible
        } yield ()
      }.onInterrupt {
        ZIO.whenZIODiscard(finalizedRef.get.negate) {
          for {
            seedClub         <- seedClubRef.get
            memberSeed       <- memberSeedRef.get
            seedStale        <- seedStaleRef.get
            refreshed        <- refreshedRef.get
            partialStats     <- HistoryProcessing.readStats(ctx)
            pendingRemaining <- HistoryPendingMatch.count(ctx.clubId)
            stats = partialStats
              .copy(matchesRefreshed = refreshed, pendingRemaining = pendingRemaining.toInt)
              .withSeeding(memberSeed, seedClub, seedStale)
            _ <- completeRun("Interrupted", runId, startedAt, stats)
          } yield ()
        }.provideEnvironment(ZEnvironment(display, pgClient)).orDie
      }
    } yield ()

  // === Reporting ===

  /** Completes the run's row with `stats` and logs them under `outcome`. */
  private def completeRun(
    outcome: String,
    runId: HistoryRunId,
    startedAt: Instant,
    stats: RunStats
  ): RIO[ProgressDisplay & PostgresClient, Unit] =
    for {
      completedAt <- Clock.instant
      _ <- HistoryRun.complete(
        runId = runId,
        completedAt = completedAt,
        matchesProcessed = stats.matchesProcessed,
        playersDiscovered = stats.playersDiscovered,
        refreshMatchUnchanged = stats.refreshMatchUnchanged,
        seedClubMatchesUnchanged = stats.seedClubMatchesUnchanged,
        seedPlayerMatchesUnchanged = stats.seedPlayerMatchesUnchanged,
        abortedMatches = stats.matchesAborted
      )
      _ <- logSummary(outcome, stats, startedAt, completedAt)
    } yield ()

  // The only record of the totals `history_run` has no column for, an interrupted run's included (#506).
  private def logSummary(
    outcome: String,
    stats: RunStats,
    startedAt: Instant,
    completedAt: Instant
  ): URIO[ProgressDisplay, Unit] = {
    val duration = JDuration.between(startedAt, completedAt)
    for {
      _ <- ZIO.logInfo(s"=== History Discovery $outcome ===")
      _ <- ZIO.logInfo(s"Duration: ${duration.display}")
      _ <- ZIO.logInfo(
        s"Members queried: ${stats.membersQueried} | skipped: ${stats.membersSkipped} | failed: ${stats.membersFailed}"
      )
      _ <- ZIO.logInfo(s"Matches seeded: ${stats.matchesSeeded}")
      _ <- ZIO.logInfo(
        s"Matches processed: ${stats.matchesProcessed} | boards updated: ${stats.matchesBoardsUpdated} | failed: ${stats.matchesFailed} | aborted: ${stats.matchesAborted} | unidentified: ${stats.matchesUnidentified}" +
          (if (stats.matchesRefreshed > 0) { s" | refreshed: ${stats.matchesRefreshed}" }
           else { "" })
      )
      _ <- ZIO.logInfo(
        s"Players discovered: ${stats.playersDiscovered} | known: ${stats.playersKnown} | failed: ${stats.playersFailed}"
      )
      _ <- ZIO.logInfo(s"Waves: ${stats.waveCount}")
      _ <- ZIO.logInfo(s"Pending remaining: ${stats.pendingRemaining}")
      _ <- ZIO.logInfo(
        s"Unchanged skips: refresh=${stats.refreshMatchUnchanged} | seedClub=${stats.seedClubMatchesUnchanged} | seedPlayer=${stats.seedPlayerMatchesUnchanged}"
      )
    } yield ()
  }
}
