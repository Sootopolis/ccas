package ccas.analysis.apps.ref

import java.time.Instant

import zio.{Promise, RIO, Task, ZIO}
import zio.http.URL

import RefUtils.*

import ccas.analysis.apps.{ClubSlugRenameResolver, UsernameRenameResolver}
import ccas.analysis.apps.ref.RefHelpers.parseMatchUrl
import ccas.analysis.tables.*
import ccas.api.club.ApiClubMatches
import ccas.api.clubmatch.TeamMatchTeams
import ccas.api.misc.subtypes.{ClubMatchId, PlayerId, TournamentSlug, Username}
import ccas.api.player.{ApiPlayer, ApiPlayerMatches, ApiPlayerTournaments}
import ccas.api.player.ApiPlayerMatches.ApiPlayerMatch
import ccas.api.tournament.ApiTournamentRound
import ccas.utils.ProgressDisplay
import ccas.utils.client.{ChessComClient, FetchResult, NetworkUnavailableException, ReportedNotFound}
import ccas.utils.errors.safeMessage
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.withTransaction

private[ref] object RefResolution {

  // --- Player resolution ---

  /** `poolReadAt` is when the pool, and so `player.username`, was read. A skip is dated from it, so a name another job
    * records after that, while the run works through the pool, is new to the skip.
    */
  def resolvePlayer(
    ctx: RefContext,
    player: UnresolvedPlayer,
    poolReadAt: Instant
  ): RIO[ProgressDisplay & PostgresClient, Boolean] =
    (for {
      dbRef <- ClubMatchBoard.inferPlayerMatchRef(player.playerId)
      resolved <- dbRef match {
        case Some(ref) =>
          for {
            _ <- withTransaction {
              PlayerMatchRef.upsert(ref) *> PlayerRefSkip.deleteId(player.playerId)
            }
            _ <- ctx.playersResolvedDb.update(_ + 1)
            _ <- ZIO.logDebug(s"  ${player.username}: resolved via DB")
          } yield true
        case None =>
          resolvePlayerViaMatch(ctx, player, countResolved = true).flatMap {
            case ResolveResult.Resolved   => ZIO.succeed(true)
            case ResolveResult.SkipPlayer => skipPlayer(ctx, player, RefSkipReason.IdMismatch, poolReadAt).as(false)
            case matchOutcome => // NotFound or NoData
              resolvePlayerViaTournament(ctx, player).flatMap {
                case ResolveResult.Resolved => ZIO.succeed(true)
                case ResolveResult.SkipPlayer =>
                  skipPlayer(ctx, player, RefSkipReason.IdMismatch, poolReadAt).as(false)
                case tournamentOutcome =>
                  val reason = (matchOutcome, tournamentOutcome) match {
                    case (ResolveResult.NoData, ResolveResult.NoData) => RefSkipReason.NoData
                    case _                                            => RefSkipReason.ResolutionFailed
                  }
                  skipPlayer(ctx, player, reason, poolReadAt).as(false)
              }
          }
      }
    } yield resolved).catchAll {
      case e: ReportedNotFound =>
        // Canonical `"X not found."` 404 body — genuine rename-or-deletion. Try the rename resolver before recording
        // a permanent NotFound skip. The resolver returns Some only on rename (with the canonical fresh handle
        // reconciled into the Player table); on deletion or unresolvable cases it returns None and we fall back to
        // the NotFound skip. Recursion terminates because `resolveAndReconcile` updates Player.username before the
        // recursive call: a second 404 on the same playerId hits Tier A's deletion case (hint matches current
        // holder → None) and falls through to skipPlayer. Transient 404s (Chess.com backend hiccup, `error_type`
        // stays `HttpStatusException` not `ReportedNotFound`) fall through to the generic arm below and skip via
        // `ApiError`, picked up next run by the short `ApiError` retry window — see issue #3.
        for {
          recovered <- UsernameRenameResolver.resolveAndReconcile(ctx.client, player.username, Some(player.playerId))
          result <- recovered match {
            case Some((fresh, _)) =>
              ZIO.logInfo(s"  ${player.username}: rename recovered → $fresh; retrying resolution") *>
                resolvePlayer(ctx, player.copy(username = fresh), poolReadAt)
            case None =>
              for {
                _ <- ZIO.logInfo(s"  ${player.username}: 404 — ${e.safeMessage}")
                _ <- skipPlayer(ctx, player, RefSkipReason.NotFound, poolReadAt, Some(e.safeMessage))
              } yield false
          }
        } yield result
      case e: NetworkUnavailableException =>
        // Systemic network/DNS outage (survived the client's retry schedule), not this player's fault. Abort the run
        // instead of recording a bogus ApiError skip that would suppress the player for 3 days; the next run retries.
        ZIO.fail(e)
      case error =>
        for {
          _ <- ZIO.logWarning(s"  ${player.username}: error — ${error.safeMessage}")
          _ <- skipPlayer(ctx, player, RefSkipReason.ApiError, poolReadAt, Some(error.safeMessage))
        } yield false
    }

  private def resolvePlayerViaMatch(
    ctx: RefContext,
    player: UnresolvedPlayer,
    countResolved: Boolean
  ): RIO[ProgressDisplay & PostgresClient, ResolveResult] =
    ctx.client.getResult[ApiPlayerMatches](ApiPlayerMatches.getUrl(player.username)).flatMap { result =>
      def iterate(playerMatches: ApiPlayerMatches): RIO[ProgressDisplay & PostgresClient, ResolveResult] = {
        val candidates = (playerMatches.finished ++ playerMatches.inProgress).filter(_.board.isDefined)
        if (candidates.isEmpty) {
          ZIO.logDebug(s"  ${player.username}: no match with board").as(ResolveResult.NoData)
        } else {
          tryMatches(ctx, player, candidates.toList, countResolved)
        }
      }
      unchangedGate(ctx, result, PlayerRefSkip.selectId(player.playerId).map(_.map(_.reason))) { earlier =>
        for {
          _ <- ctx.playerMatchesUnchanged.update(_ + 1)
          _ <- ZIO.logDebug(s"  ${player.username}: player-matches unchanged, skipping candidate iteration")
        } yield ResolveResult.ofEarlierSkip(earlier)
      }(iterate)
    }

  private def tryMatches(
    ctx: RefContext,
    player: UnresolvedPlayer,
    candidates: List[ApiPlayerMatch],
    countResolved: Boolean
  ): RIO[ProgressDisplay & PostgresClient, ResolveResult] =
    ZIO.foldLeft(candidates)(ResolveResult.NotFound: ResolveResult) { (status, m) =>
      status match {
        case ResolveResult.NotFound => tryOneMatch(ctx, player, m, countResolved)
        case other                  => ZIO.succeed(other)
      }
    }

  private def tryOneMatch(
    ctx: RefContext,
    player: UnresolvedPlayer,
    m: ApiPlayerMatch,
    countResolved: Boolean
  ): RIO[ProgressDisplay & PostgresClient, ResolveResult] = {
    val parsed         = parseMatchUrl(m.`@id`)
    val boardIdxOption = m.board.get.path.segments.lastOption.flatMap(_.toIntOption).map(_.toShort)
    boardIdxOption match {
      case None =>
        ZIO.logDebug(s"  ${player.username}: malformed board URL ${m.board.get}").as(ResolveResult.NotFound)
      case Some(boardIdx) =>
        ctx.isFailedUrl(parsed.matchUrl).flatMap {
          case true => ZIO.succeed(ResolveResult.NotFound)
          case false =>
            fetchMatch(ctx, parsed.matchId, parsed.isLive).foldZIO(
              error =>
                NetworkUnavailableException.recoverUnless(error)(
                  ctx.recordFailedUrl(parsed.matchUrl, error).as(ResolveResult.NotFound)
                ),
              result =>
                onTeamMatchTeams(ctx, parsed.matchUrl, result, ResolveResult.NotFound) { teams =>
                  teams.findPlayerIsTeam1(player.username) match {
                    case None => ZIO.succeed(ResolveResult.NotFound)
                    case Some(isTeam1) =>
                      handleVerification(ctx, player) {
                        val ref = PlayerMatchRef(player.playerId, parsed.matchId, parsed.isLive, isTeam1, boardIdx)
                        for {
                          _ <- withTransaction {
                            PlayerMatchRef.upsert(ref) *> PlayerRefSkip.deleteId(player.playerId)
                          }
                          _ <- ZIO.whenDiscard(countResolved)(ctx.playersResolvedApi.update(_ + 1))
                        } yield ResolveResult.Resolved
                      }
                  }
                }
            )
        }
    }
  }

  private def resolvePlayerViaTournament(
    ctx: RefContext,
    player: UnresolvedPlayer
  ): RIO[ProgressDisplay & PostgresClient, ResolveResult] =
    ctx.client.getResult[ApiPlayerTournaments](ApiPlayerTournaments.getUrl(player.username)).flatMap { result =>
      def iterate(playerTournaments: ApiPlayerTournaments): RIO[ProgressDisplay & PostgresClient, ResolveResult] = {
        val eligible = (playerTournaments.finished ++ playerTournaments.inProgress)
          .sortBy(_.totalPlayers.getOrElse(Int.MaxValue))
        if (eligible.isEmpty) {
          ZIO.logDebug(s"  ${player.username}: no eligible tournaments").as(ResolveResult.NoData)
        } else {
          tryTournaments(ctx, player, eligible.toList)
        }
      }
      unchangedGate(ctx, result, PlayerRefSkip.selectId(player.playerId).map(_.map(_.reason))) { earlier =>
        for {
          _ <- ctx.playerTournamentsUnchanged.update(_ + 1)
          _ <- ZIO.logDebug(s"  ${player.username}: player-tournaments unchanged, skipping candidate iteration")
        } yield ResolveResult.ofEarlierSkip(earlier)
      }(iterate)
    }

  private def tryTournaments(
    ctx: RefContext,
    player: UnresolvedPlayer,
    candidates: List[ApiPlayerTournaments.ApiPlayerTournament]
  ): RIO[ProgressDisplay & PostgresClient, ResolveResult] =
    ZIO.foldLeft(candidates)(ResolveResult.NotFound: ResolveResult) { (status, t) =>
      status match {
        case ResolveResult.NotFound => tryOneTournament(ctx, player, t)
        case other                  => ZIO.succeed(other)
      }
    }

  private def tryOneTournament(
    ctx: RefContext,
    player: UnresolvedPlayer,
    t: ApiPlayerTournaments.ApiPlayerTournament
  ): RIO[ProgressDisplay & PostgresClient, ResolveResult] = {
    val slug     = TournamentSlug.fromUrl(t.`@id`)
    val roundUrl = ApiTournamentRound.getUrl(slug, 1)
    ctx.isFailedUrl(roundUrl).flatMap {
      case true => ZIO.succeed(ResolveResult.NotFound)
      case false =>
        ctx.client.get[ApiTournamentRound](roundUrl).foldZIO(
          error =>
            NetworkUnavailableException.recoverUnless(error)(
              ctx.recordFailedUrl(roundUrl, error).as(ResolveResult.NotFound)
            ),
          round => {
            val playerIdx = round.players.indexWhere(rp => rp.username == player.username)
            if (playerIdx < 0) {
              ZIO.succeed(ResolveResult.NotFound)
            } else {
              handleVerification(ctx, player) {
                val ref = PlayerTournamentRef(player.playerId, slug, playerIdx)
                for {
                  _ <- withTransaction {
                    PlayerTournamentRef.upsert(ref) *> PlayerRefSkip.deleteId(player.playerId)
                  }
                  _ <- ctx.newTournamentRefPlayerIds.update(_ + player.playerId)
                  _ <- ctx.playersResolvedApi.update(_ + 1)
                } yield ResolveResult.Resolved
              }
            }
          }
        )
    }
  }

  // --- Club resolution ---

  /** `poolReadAt` dates a skip as for [[resolvePlayer]]. */
  def resolveClub(
    ctx: RefContext,
    club: UnresolvedClub,
    poolReadAt: Instant
  ): RIO[ProgressDisplay & PostgresClient, Boolean] =
    (for {
      dbRef <- ClubMatch.inferClubMatchRef(club.clubId)
      resolved <- dbRef match {
        case Some(ref) =>
          for {
            _ <- withTransaction {
              ClubMatchRef.upsert(ref) *> ClubRefSkip.deleteId(club.clubId)
            }
            _ <- ctx.clubsResolvedDb.update(_ + 1)
            _ <- ZIO.logDebug(s"  ${club.slug}: resolved via DB")
          } yield true
        case None =>
          ctx.client.getResult[ApiClubMatches](ApiClubMatches.getUrl(club.slug)).flatMap { result =>
            def iterate(clubMatches: ApiClubMatches): RIO[ProgressDisplay & PostgresClient, Boolean] =
              if (clubMatches.finished.isEmpty) {
                skipClub(ctx, club, RefSkipReason.NoData, poolReadAt).as(false)
              } else {
                tryClubMatches(ctx, club, clubMatches.finished.toList).flatMap {
                  case true  => ZIO.succeed(true)
                  case false => skipClub(ctx, club, RefSkipReason.ResolutionFailed, poolReadAt).as(false)
                }
              }
            unchangedGate(ctx, result, ClubRefSkip.selectId(club.clubId).map(_.map(_.reason))) { earlier =>
              for {
                _ <- ctx.clubMatchesUnchanged.update(_ + 1)
                _ <- ZIO.logDebug(s"  ${club.slug}: club-matches unchanged, skipping candidate iteration")
                _ <- skipClub(ctx, club, earlier, poolReadAt)
              } yield false
            }(iterate)
          }
      }
    } yield resolved).catchAll {
      case e: ReportedNotFound =>
        // Symmetric to `resolvePlayer` above. Recursion terminates because `resolveAndPersist` updates Club.slug
        // before the recursive call: a second 404 on the same clubId hits Tier A's `current.slug == staleSlug`
        // case (returns None) and falls through to skipClub. Transient 404s fall through to the generic arm below
        // and skip via `ApiError`.
        for {
          recovered <- ClubSlugRenameResolver.resolveAndPersist(ctx.client, club.slug, Some(club.clubId))
          result <- recovered match {
            case Some(resolved) =>
              ZIO.logInfo(s"  ${club.slug}: slug rename recovered → ${resolved.slug}; retrying resolution") *>
                resolveClub(ctx, club.copy(slug = resolved.slug), poolReadAt)
            case None =>
              for {
                _ <- ZIO.logInfo(s"  ${club.slug}: 404 — ${e.safeMessage}")
                _ <- skipClub(ctx, club, RefSkipReason.NotFound, poolReadAt, Some(e.safeMessage))
              } yield false
          }
        } yield result
      case e: NetworkUnavailableException =>
        // Systemic network/DNS outage — abort rather than record a bogus ApiError skip (symmetric to resolvePlayer).
        ZIO.fail(e)
      case error =>
        for {
          _ <- ZIO.logWarning(s"  ${club.slug}: error — ${error.safeMessage}")
          _ <- skipClub(ctx, club, RefSkipReason.ApiError, poolReadAt, Some(error.safeMessage))
        } yield false
    }

  private def tryClubMatches(
    ctx: RefContext,
    club: UnresolvedClub,
    candidates: List[ApiClubMatches.ApiClubMatchFinished]
  ): RIO[ProgressDisplay & PostgresClient, Boolean] =
    ZIO.foldLeft(candidates)(false) { (resolved, m) =>
      if (resolved) { ZIO.succeed(true) }
      else { tryOneClubMatch(ctx, club, m) }
    }

  private def tryOneClubMatch(
    ctx: RefContext,
    club: UnresolvedClub,
    m: ApiClubMatches.ApiClubMatchFinished
  ): RIO[PostgresClient, Boolean] = {
    val parsed = parseMatchUrl(m.`@id`)
    ctx.isFailedUrl(parsed.matchUrl).flatMap {
      case true => ZIO.succeed(false)
      case false =>
        fetchMatch(ctx, parsed.matchId, parsed.isLive).foldZIO(
          error =>
            NetworkUnavailableException.recoverUnless(error)(
              ctx.recordFailedUrl(parsed.matchUrl, error).as(false)
            ),
          result =>
            onTeamMatchTeams(ctx, parsed.matchUrl, result, false) { teams =>
              teams.findClubIsTeam1(club.slug) match {
                case None => ZIO.succeed(false)
                case Some(isTeam1) =>
                  val ref = ClubMatchRef(club.clubId, parsed.matchId, parsed.isLive, isTeam1)
                  for {
                    _ <- withTransaction {
                      ClubMatchRef.upsert(ref) *> ClubRefSkip.deleteId(club.clubId)
                    }
                    _ <- ctx.clubsResolvedApi.update(_ + 1)
                  } yield true
              }
            }
        )
    }
  }

  // --- Unchanged-listing short-circuit helper ---

  /** Branch on [[FetchResult]]: when the listing body is unchanged *and* this subject's last skip came from reading its
    * listings and finding nothing ([[RefSkipReason.readListings]]), run `ifSkipped` with its reason without decoding
    * the body. Otherwise decode and run the full `onBody` pipeline.
    *
    * A cache entry may have been warmed by an unrelated app (HistoryApp seeding player matches, ClubData a stale
    * club's), so an unchanged body alone is no evidence that *we* have tried and failed before; the skip is. It is not
    * proof that we read the body the cache holds now, which another app may have stored since. A skip for a 404, an
    * error or another account's id says nothing about the listing, so it earns no short-circuit (#577).
    *
    * A forced run (`forceSkipped`) skips the check: a candidate that failed before, such as a match Chess.com could
    * not serve then, may load now. A missing subject is raised as the reported 404 the callers' rename recovery keys on.
    */
  private def unchangedGate[T, A](
    ctx: RefContext,
    result: FetchResult[T],
    priorSkip: RIO[PostgresClient, Option[RefSkipReason]]
  )(ifSkipped: RefSkipReason => RIO[ProgressDisplay & PostgresClient, A])(
    onBody: T => RIO[ProgressDisplay & PostgresClient, A]
  ): RIO[ProgressDisplay & PostgresClient, A] =
    result.foldZIO(
      ifMissing = missing => ZIO.fail(missing.cause),
      ifUnchanged = unchanged =>
        if (ctx.forceSkipped) { unchanged.getValue.flatMap(onBody) }
        else {
          priorSkip.flatMap {
            case Some(reason) if reason.readListings => ifSkipped(reason)
            case _                                   => unchanged.getValue.flatMap(onBody)
          }
        },
      ifChanged = changed => onBody(changed.value)
    )

  // --- Match fetching ---

  /** Caches the decoded outcome, not `FetchResult[TeamMatchTeams]`: `Unchanged`'s `getValue` is an unmemoized
    * `Task`, so caching it directly would make every waiter on a shared match re-run the DB-read-and-decode
    * instead of once. `Either` still keeps absence out of the error channel (a `Left` completes the `Promise`
    * successfully, same as every other outcome) — it just holds the already-resolved value instead of a
    * re-runnable descriptor of how to get it.
    */
  private def fetchMatch(
    ctx: RefContext,
    matchId: ClubMatchId,
    isLive: Boolean
  ): Task[Either[ReportedNotFound, TeamMatchTeams]] =
    for {
      promise <- Promise.make[Throwable, Either[ReportedNotFound, TeamMatchTeams]]
      key = MatchKey(matchId, isLive)
      action <- ctx.cache.modify { m =>
        m.get(key) match {
          case Some(existing) => (existing.await, m)
          case None           => (fetchAndComplete(ctx.client, promise, matchId, isLive), m + (key -> promise))
        }
      }
      result <- action
    } yield result

  private def fetchAndComplete(
    client: ChessComClient,
    promise: Promise[Throwable, Either[ReportedNotFound, TeamMatchTeams]],
    matchId: ClubMatchId,
    isLive: Boolean
  ): Task[Either[ReportedNotFound, TeamMatchTeams]] =
    RefHelpers.fetchTeamMatchTeamsResult(client, matchId, isLive).flatMap {
      _.foldZIO(
        ifMissing = missing => ZIO.left(missing.cause),
        ifUnchanged = _.getValue.map(Right(_)),
        ifChanged = changed => ZIO.right(changed.value)
      )
    }.tapBoth(promise.fail, promise.succeed)

  /** Branches on a match fetch's outcome: absence records the URL as failed (the same diagnostic `tryOneMatch`/
    * `tryOneClubMatch` always recorded, now reached via the value channel instead of a caught exception) and
    * answers `ifMissing`; presence runs `onTeams`. Genuine fetch failures (network, decode) stay in `fetchMatch`'s
    * own `Task` error channel, handled by the caller's outer `foldZIO`.
    */
  private def onTeamMatchTeams[R, A](
    ctx: RefContext,
    matchUrl: URL,
    result: Either[ReportedNotFound, TeamMatchTeams],
    ifMissing: A
  )(onTeams: TeamMatchTeams => RIO[R, A]): RIO[R, A] =
    result match {
      case Left(cause)  => ctx.recordFailedUrl(matchUrl, cause).as(ifMissing)
      case Right(teams) => onTeams(teams)
    }

  // --- Shared helpers ---

  private def verifyPlayerId(
    client: ChessComClient,
    username: Username,
    expectedPlayerId: PlayerId
  ): Task[Either[PlayerId, Unit]] =
    client.getUncached[ApiPlayer](ApiPlayer.getUrl(username)).map { apiPlayer =>
      if (apiPlayer.playerId == expectedPlayerId) { Right(()) }
      else { Left(apiPlayer.playerId) }
    }

  private def handleVerification(
    ctx: RefContext,
    player: UnresolvedPlayer
  )(onVerified: => RIO[PostgresClient, ResolveResult]): RIO[ProgressDisplay & PostgresClient, ResolveResult] =
    verifyPlayerId(ctx.client, player.username, player.playerId).foldZIO(
      error =>
        NetworkUnavailableException.recoverUnless(error)(
          ZIO.logWarning(s"  ${player.username}: verification error — ${error.safeMessage}").as(ResolveResult.NotFound)
        ),
      success = {
        case Left(actualId) =>
          for {
            _ <- ZIO.logWarning(
              s"  ${player.username}: player_id mismatch (expected ${player.playerId}, actual $actualId), skipping"
            )
            _ <- ctx.playersMismatched.update(_ + 1)
          } yield ResolveResult.SkipPlayer
        case Right(()) => onVerified
      }
    )

  private def skipPlayer(
    ctx: RefContext,
    player: UnresolvedPlayer,
    reason: RefSkipReason,
    poolReadAt: Instant,
    detail: Option[String] = None
  ): RIO[PostgresClient, Unit] =
    PlayerRefSkip.upsert(PlayerRefSkip(player.playerId, reason, detail, poolReadAt)) *>
      ctx.playersSkippedNew.update(counted(_, reason))

  private def skipClub(
    ctx: RefContext,
    club: UnresolvedClub,
    reason: RefSkipReason,
    poolReadAt: Instant,
    detail: Option[String] = None
  ): RIO[PostgresClient, Unit] =
    ClubRefSkip.upsert(ClubRefSkip(club.clubId, reason, detail, poolReadAt)) *>
      ctx.clubsSkippedNew.update(counted(_, reason))

  private def counted(skips: Map[RefSkipReason, Int], reason: RefSkipReason): Map[RefSkipReason, Int] =
    skips.updated(reason, skips.getOrElse(reason, 0) + 1)

  // --- Upgrade: tournament ref → match ref ---

  /** Attempt to find a match ref for a player who currently only has a tournament ref. Returns true if upgraded
    * successfully. Does not create skip records or bump resolution counters. The caller is responsible for deleting the
    * old tournament ref on success.
    */
  private[ref] def tryUpgradeToMatchRef(
    ctx: RefContext,
    player: UnresolvedPlayer
  ): RIO[ProgressDisplay & PostgresClient, Boolean] =
    (for {
      dbRef <- ClubMatchBoard.inferPlayerMatchRef(player.playerId)
      resolved <- dbRef match {
        case Some(ref) =>
          for {
            _ <- PlayerMatchRef.upsert(ref)
            _ <- ZIO.logDebug(s"  ${player.username}: upgraded via DB")
          } yield true
        case None =>
          resolvePlayerViaMatch(ctx, player, countResolved = false).map {
            case ResolveResult.Resolved => true
            case _                      => false
          }
      }
    } yield resolved).catchAll(NetworkUnavailableException.recoverUnless(_)(ZIO.succeed(false)))

  // --- Upgrade: tournament ref → smaller tournament ref ---

  /** Attempt to replace a tournament ref with one from a smaller tournament. Returns true if a better ref was found and
    * stored. Does not create skip records or bump resolution counters.
    */
  private[ref] def tryUpgradeTournamentRef(
    ctx: RefContext,
    trp: TournamentRefPlayer
  ): RIO[ProgressDisplay & PostgresClient, Boolean] =
    (for {
      playerTournaments <- ctx.client.get[ApiPlayerTournaments](ApiPlayerTournaments.getUrl(trp.username))
      eligible = (playerTournaments.finished ++ playerTournaments.inProgress)
        .sortBy(_.totalPlayers.getOrElse(Int.MaxValue))
      result <-
        if (eligible.isEmpty) ZIO.succeed(false)
        else tryBetterTournaments(ctx, trp, eligible.toList)
    } yield result).catchAll(NetworkUnavailableException.recoverUnless(_)(ZIO.succeed(false)))

  private def tryBetterTournaments(
    ctx: RefContext,
    trp: TournamentRefPlayer,
    candidates: List[ApiPlayerTournaments.ApiPlayerTournament]
  ): RIO[ProgressDisplay & PostgresClient, Boolean] =
    ZIO.foldLeft(candidates)(Option.empty[Boolean]) { (done, t) =>
      done match {
        case Some(_) => ZIO.succeed(done)
        case None    => tryOneTournamentUpgrade(ctx, trp, t)
      }
    }.map(_.getOrElse(false))

  private def tryOneTournamentUpgrade(
    ctx: RefContext,
    trp: TournamentRefPlayer,
    t: ApiPlayerTournaments.ApiPlayerTournament
  ): RIO[ProgressDisplay & PostgresClient, Option[Boolean]] = {
    val slug = TournamentSlug.fromUrl(t.`@id`)
    if (slug == trp.tournamentSlug) { ZIO.some(false) }
    else {
      val roundUrl = ApiTournamentRound.getUrl(slug, 1)
      ctx.isFailedUrl(roundUrl).flatMap {
        case true => ZIO.none
        case false =>
          ctx.client.get[ApiTournamentRound](roundUrl).foldZIO(
            error => NetworkUnavailableException.recoverUnless(error)(ctx.recordFailedUrl(roundUrl, error).as(None)),
            round => {
              val playerIdx = round.players.indexWhere(rp => rp.username == trp.username)
              ZIO.when(playerIdx >= 0) {
                val ref = PlayerTournamentRef(trp.playerId, slug, playerIdx)
                for {
                  _ <- PlayerTournamentRef.upsert(ref)
                  _ <- ZIO.logDebug(s"  ${trp.username}: tournament ref upgraded to $slug")
                } yield true
              }
            }
          )
      }
    }
  }
}
