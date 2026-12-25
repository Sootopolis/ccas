package ccas.analysis.apps.ref

import java.time.{Duration as JDuration, Instant}

import com.augustnagro.magnum.sql
import zio.{Clock, Ref, RIO, UIO, ZIO}

import RefUtils.*

import ccas.analysis.tables.{ClubRefSkip, PlayerRefSkip, PlayerTournamentRef, RefSkipReason, SkipCount}
import ccas.utils.{display, ApiConcurrency, ProgressDisplay}
import ccas.utils.client.ChessComClient
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.connectZIO

object RefApp {

  // --- Entry point ---

  def populate(
    forceSkipped: Boolean,
    upgradeRefs: Boolean
  ): RIO[ProgressDisplay & ChessComClient & PostgresClient, Unit] =
    for {
      startedAt   <- Clock.instant
      client      <- ZIO.service[ChessComClient]
      ctx         <- RefContext.make(client, forceSkipped)
      _           <- resolveClubs(ctx)
      _           <- resolvePlayers(ctx)
      _           <- ZIO.whenDiscard(upgradeRefs)(upgradeTournamentPlayers(ctx))
      mismatched  <- ctx.playersMismatched.get // both player phases verify ids
      _           <- ZIO.whenDiscard(mismatched > 0)(ZIO.logWarning(s"Players skipped (ID mismatch): $mismatched"))
      _           <- ClubRefSkip.countByReason.flatMap(logSkipTotals("clubs", _))
      _           <- PlayerRefSkip.countByReason.flatMap(logSkipTotals("players", _))
      completedAt <- Clock.instant
      _           <- ZIO.logInfo(s"Duration: ${JDuration.between(startedAt, completedAt).display}")
    } yield ()

  /** `12 new (NoData 9, NotFound 3)`: this run's skips, by reason. */
  private def newSkips(skips: Map[RefSkipReason, Int]): String =
    s"${skips.values.sum} new" + (if (skips.isEmpty) { "" }
                                  else { s" (${byReason(skips.toList)})" })

  // The tables hold every skip on record, this run's and earlier ones', expired ones included.
  private def logSkipTotals(subjects: String, counts: List[SkipCount]): UIO[Unit] =
    ZIO.whenDiscard(counts.nonEmpty) {
      val total = counts.map(_.count).sum
      ZIO.logInfo(s"All $subjects on record as skipped: $total (${byReason(counts.map(c => c.reason -> c.count))})")
    }

  private def byReason[N](counts: List[(RefSkipReason, N)]): String =
    counts.sortBy(_._1.toString).map((reason, n) => s"$reason $n").mkString(", ")

  private def resolveClubs(ctx: RefContext): RIO[ProgressDisplay & ChessComClient & PostgresClient, Unit] = {
    val parallelism = ApiConcurrency.fiberCap(ctx.client)
    for {
      now   <- Clock.instant
      clubs <- selectUnresolvedClubs(ctx.forceSkipped, now)
      _     <- ZIO.logInfo(s"Clubs without match ref: ${clubs.size}")
      _ <- ZIO.scoped {
        ProgressDisplay.foreachParProgress(clubs, parallelism)((n, total) => s"  Resolving clubs: $n/$total") { club =>
          RefResolution.resolveClub(ctx, club, now)
        }
      }.onInterrupt {
        for {
          db  <- ctx.clubsResolvedDb.get
          api <- ctx.clubsResolvedApi.get
          sk  <- ctx.clubsSkippedNew.get
          _ <- ZIO.logInfo(
            s"Interrupted resolveClubs: $db (DB) + $api (API) resolved, skipped: ${newSkips(sk)} / ${clubs.size}"
          )
        } yield ()
      }
      db         <- ctx.clubsResolvedDb.get
      api        <- ctx.clubsResolvedApi.get
      skippedNew <- ctx.clubsSkippedNew.get
      unchanged  <- ctx.clubMatchesUnchanged.get
      _ <- ZIO.logInfo(
        s"Clubs resolved: $db (DB) + $api (API) = ${db + api} / ${clubs.size}, skipped: ${newSkips(skippedNew)}"
      )
      _ <- ZIO.whenDiscard(unchanged > 0) {
        ZIO.logInfo(s"Club-matches listings unchanged (skipped candidate iteration): $unchanged")
      }
    } yield ()
  }

  private def resolvePlayers(ctx: RefContext): RIO[ProgressDisplay & ChessComClient & PostgresClient, Unit] = {
    val parallelism = ApiConcurrency.fiberCap(ctx.client)
    for {
      now     <- Clock.instant
      players <- selectUnresolvedPlayers(ctx.forceSkipped, now)
      _       <- ZIO.logInfo(s"Players without match ref: ${players.size}")
      _ <- ZIO.scoped {
        ProgressDisplay.foreachParProgress(players, parallelism)((n, total) => s"  Resolving players: $n/$total") {
          player =>
            RefResolution.resolvePlayer(ctx, player, now)
        }
      }.onInterrupt {
        for {
          db  <- ctx.playersResolvedDb.get
          api <- ctx.playersResolvedApi.get
          sk  <- ctx.playersSkippedNew.get
          _ <- ZIO.logInfo(
            s"Interrupted resolvePlayers: $db (DB) + $api (API) resolved, skipped: ${newSkips(sk)} / ${players.size}"
          )
        } yield ()
      }
      db                   <- ctx.playersResolvedDb.get
      api                  <- ctx.playersResolvedApi.get
      skippedNew           <- ctx.playersSkippedNew.get
      matchesUnchanged     <- ctx.playerMatchesUnchanged.get
      tournamentsUnchanged <- ctx.playerTournamentsUnchanged.get
      _ <- ZIO.logInfo(
        s"Players resolved: $db (DB) + $api (API) = ${db + api} / ${players.size}, skipped: ${newSkips(skippedNew)}"
      )
      _ <- ZIO.whenDiscard(matchesUnchanged > 0 || tournamentsUnchanged > 0) {
        ZIO.logInfo(
          s"Player listings unchanged (skipped candidate iteration): matches=$matchesUnchanged, tournaments=$tournamentsUnchanged"
        )
      }
    } yield ()
  }

  // --- Queries ---

  // selectUnresolvedPlayers and selectUnresolvedClubs share their OR-chains, one clause per `RefSkipReason`, inside
  // their LEFT JOIN-on clauses; only the clubs' NotFound clause adds ClubData's refresh, on purpose. They cannot be
  // DRYed via a shared Frag, as Magnum's sql interpolator splices only DbCodec values. Keep the chains in lockstep.

  // Both read the name held now, not the display cache: resolution fetches under it and matches the board
  // by it, and a cached name may belong to whoever took it (ADR 0016). Holding none, a subject waits.

  // A skip from before the current name excludes nobody: it says nothing of what is found under this one (#696). So a
  // name that 404'd is not asked about again until a newer name is recorded, or, for a club, ClubData refreshes it:
  // re-asking it found nobody (#577), and it may since answer for someone else (docs/chess-com-api.md, "Usernames
  // change, and a freed one can be taken"). ClubData asks about a missing club on every sweep, as it stamps no refresh.

  private[ref] def selectUnresolvedPlayers(
    forceSkipped: Boolean,
    now: Instant
  ): RIO[PostgresClient, List[UnresolvedPlayer]] =
    if (forceSkipped) {
      connectZIO {
        sql"""SELECT n.player_id, n.username
              FROM player_name n
              LEFT JOIN player_match_ref pmr ON n.player_id = pmr.player_id
              LEFT JOIN player_tournament_ref ptr ON n.player_id = ptr.player_id
              WHERE n.until IS NULL AND pmr.player_id IS NULL AND ptr.player_id IS NULL""".query[UnresolvedPlayer]
          .run().toList
      }
    } else {
      val c = RetryWindows.allCutoffs(now)
      connectZIO {
        sql"""SELECT n.player_id, n.username
              FROM player_name n
              LEFT JOIN player_match_ref pmr ON n.player_id = pmr.player_id
              LEFT JOIN player_tournament_ref ptr ON n.player_id = ptr.player_id
              LEFT JOIN player_ref_skip prs ON n.player_id = prs.player_id
                AND prs.last_attempted >= n.since
                AND ((prs.reason = 'NoData'           AND prs.last_attempted > ${c.noData})
                  OR (prs.reason = 'IdMismatch'       AND prs.last_attempted > ${c.idMismatch})
                  OR (prs.reason = 'ResolutionFailed' AND prs.last_attempted > ${c.resolutionFailed})
                  OR (prs.reason = 'ApiError'         AND prs.last_attempted > ${c.apiError})
                  OR prs.reason = 'NotFound')
              WHERE n.until IS NULL AND pmr.player_id IS NULL AND ptr.player_id IS NULL
                AND prs.player_id IS NULL""".query[UnresolvedPlayer].run().toList
      }
    }

  private[ref] def selectUnresolvedClubs(
    forceSkipped: Boolean,
    now: Instant
  ): RIO[PostgresClient, List[UnresolvedClub]] =
    if (forceSkipped) {
      connectZIO {
        sql"""SELECT n.club_id, n.slug
              FROM club_name n
              LEFT JOIN club_match_ref cmr ON n.club_id = cmr.club_id
              WHERE n.until IS NULL AND cmr.club_id IS NULL""".query[UnresolvedClub].run().toList
      }
    } else {
      val c = RetryWindows.allCutoffs(now)
      connectZIO {
        sql"""SELECT n.club_id, n.slug
              FROM club_name n
              LEFT JOIN club_match_ref cmr ON n.club_id = cmr.club_id
              JOIN club c ON c.club_id = n.club_id
              LEFT JOIN club_ref_skip crs ON n.club_id = crs.club_id
                AND crs.last_attempted >= n.since
                AND ((crs.reason = 'NoData'           AND crs.last_attempted > ${c.noData})
                  OR (crs.reason = 'IdMismatch'       AND crs.last_attempted > ${c.idMismatch})
                  OR (crs.reason = 'ResolutionFailed' AND crs.last_attempted > ${c.resolutionFailed})
                  OR (crs.reason = 'ApiError'         AND crs.last_attempted > ${c.apiError})
                  OR (crs.reason = 'NotFound'
                      AND (c.fetched_at IS NULL OR crs.last_attempted >= c.fetched_at)))
              WHERE n.until IS NULL AND cmr.club_id IS NULL AND crs.club_id IS NULL""".query[UnresolvedClub].run()
          .toList
      }
    }

  // --- Upgrade: tournament ref → match ref ---

  private def upgradeTournamentPlayers(ctx: RefContext): RIO[ProgressDisplay & PostgresClient, Unit] = {
    val parallelism = ApiConcurrency.fiberCap(ctx.client)
    for {
      allPlayers   <- selectTournamentOnlyPlayersWithSlug
      newTournRefs <- ctx.newTournamentRefPlayerIds.get
      players = allPlayers.filterNot(trp => newTournRefs.contains(trp.playerId))
      skipped = allPlayers.size - players.size
      _ <- ZIO.logInfo(
        s"Tournament-only players eligible for upgrade: ${players.size}" +
          (if (skipped > 0) s" ($skipped skipped, created this run)" else "")
      )
      matchUpgraded <- Ref.make(0)
      tournUpgraded <- Ref.make(0)
      _ <- ZIO.scoped {
        ProgressDisplay.foreachParProgress(players, parallelism)((n, total) => s"  Upgrading refs: $n/$total") { trp =>
          val player = UnresolvedPlayer(trp.playerId, trp.username)
          RefResolution.tryUpgradeToMatchRef(ctx, player).flatMap {
            case true =>
              PlayerTournamentRef.deleteId(trp.playerId) *> matchUpgraded.update(_ + 1)
            case false =>
              ZIO.whenZIODiscard(RefResolution.tryUpgradeTournamentRef(ctx, trp))(tournUpgraded.update(_ + 1))
          }
        }
      }.onInterrupt {
        for {
          mc <- matchUpgraded.get
          tc <- tournUpgraded.get
          _ <- ZIO.logInfo(
            s"Interrupted upgradeTournamentPlayers: $mc match, $tc tournament upgrades / ${players.size}"
          )
        } yield ()
      }
      matchCount <- matchUpgraded.get
      tournCount <- tournUpgraded.get
      _ <- ZIO.logInfo(
        s"Upgraded: $matchCount to match refs, $tournCount to smaller tournaments / ${players.size}"
      )
    } yield ()
  }

  private def selectTournamentOnlyPlayersWithSlug: RIO[PostgresClient, List[TournamentRefPlayer]] =
    connectZIO {
      sql"""SELECT n.player_id, n.username, ptr.tournament_slug
            FROM player_name n
            INNER JOIN player_tournament_ref ptr ON n.player_id = ptr.player_id
            LEFT JOIN player_match_ref pmr ON n.player_id = pmr.player_id
            WHERE n.until IS NULL AND pmr.player_id IS NULL""".query[TournamentRefPlayer].run().toList
    }
}
