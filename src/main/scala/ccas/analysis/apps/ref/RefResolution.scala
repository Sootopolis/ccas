package ccas.analysis.apps.ref

import java.time.Instant

import zio.{RIO, Task, ZIO}
import zio.http.URL

import RefUtils.*

import ccas.analysis.apps.{ClubSlugRenameResolver, UsernameRenameResolver}
import ccas.analysis.apps.ref.RefHelpers.parseMatchUrl
import ccas.analysis.tables.*
import ccas.api.club.{ApiClub, ApiClubMatches}
import ccas.api.clubmatch.TeamMatchTeams
import ccas.api.misc.subtypes.{ClubMatchId, PlayerId, TournamentSlug, Username}
import ccas.api.player.{ApiPlayer, ApiPlayerMatches, ApiPlayerTournaments}
import ccas.api.player.ApiPlayerMatches.ApiPlayerMatch
import ccas.api.tournament.ApiTournamentRound
import ccas.utils.{OncePerKey, ProgressDisplay}
import ccas.utils.client.{ChessComClient, FetchResult, ReportedNotFound}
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
        // A canonical `"X not found."` 404: a rename or a deletion (`afterRecovery`). A transient 404's `error_type`
        // stays `HttpStatusException`, so it takes the generic arm (#3).
        UsernameRenameResolver.resolveAndReconcile(ctx.client, player.username, player.playerId).foldZIO(
          error => skipOnError(ctx, player, poolReadAt, error),
          recovered => afterRecovery(ctx, player, poolReadAt, e, recovered.map(_.username))
        )
      case error => skipOnError(ctx, player, poolReadAt, error)
    }

  /** A rename found, reconciled into the player table, retries under the new name; recursion ends because a second 404
    * for the player hits Tier A's deletion case. None found is a NotFound skip.
    */
  private def afterRecovery(
    ctx: RefContext,
    player: UnresolvedPlayer,
    poolReadAt: Instant,
    notFound: ReportedNotFound,
    freshOption: Option[Username]
  ): RIO[ProgressDisplay & PostgresClient, Boolean] =
    freshOption match {
      case Some(fresh) =>
        ZIO.logInfo(s"  ${player.username}: rename recovered → $fresh; retrying resolution") *>
          resolvePlayer(ctx, player.copy(username = fresh), poolReadAt)
      case None =>
        for {
          _ <- ZIO.logInfo(s"  ${player.username}: 404 — ${notFound.safeMessage}")
          _ <- skipPlayer(ctx, player, RefSkipReason.NotFound, poolReadAt, Some(notFound.safeMessage))
        } yield false
    }

  /** A failure, a rename recovery that cannot tell included (#593), skips as `ApiError` for a short retry rather than
    * failing the run on it.
    */
  private def skipOnError(
    ctx: RefContext,
    player: UnresolvedPlayer,
    poolReadAt: Instant,
    error: Throwable
  ): RIO[PostgresClient, Boolean] =
    for {
      _ <- ZIO.logWarning(s"  ${player.username}: error — ${error.safeMessage}")
      _ <- skipPlayer(ctx, player, RefSkipReason.ApiError, poolReadAt, Some(error.safeMessage))
    } yield false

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
              error => ctx.recordFailedUrl(parsed.matchUrl, error).as(ResolveResult.NotFound),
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
    val roundUrl = ApiTournamentRound.firstRoundUrl(slug)
    ctx.isFailedUrl(roundUrl).flatMap {
      case true => ZIO.succeed(ResolveResult.NotFound)
      case false =>
        ctx.client.get[ApiTournamentRound](roundUrl).foldZIO(
          error => ctx.recordFailedUrl(roundUrl, error).as(ResolveResult.NotFound),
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
          resolveClubFromList(ctx, club, confirmedOption = None, poolReadAt)
      }
    } yield resolved).catchAll(error => skipClubOnError(ctx, club, poolReadAt, error))

  /** Takes the club's ref from its match list. The list came by name, so the club's profile must confirm the name before
    * a match on it is used: `confirmedOption` holds it when a rename search has just read it. A confirmed club is not
    * looked for again, which is what ends the retry under a new name. An empty list is taken at its word, since
    * confirming it would cost a request for each club without matches.
    */
  private def resolveClubFromList(
    ctx: RefContext,
    club: UnresolvedClub,
    confirmedOption: Option[ApiClub],
    poolReadAt: Instant
  ): RIO[ProgressDisplay & PostgresClient, Boolean] = {
    // A skip made under the old name says nothing of the new one's list.
    val priorSkip =
      if (confirmedOption.isDefined) { ZIO.none }
      else { ClubRefSkip.selectId(club.clubId).map(_.map(_.reason)) }
    (for {
      result <- ctx.client.getResult[ApiClubMatches](ApiClubMatches.getUrl(club.slug))
      resolved <- unchangedGate(ctx, result, priorSkip) { earlier =>
        for {
          _ <- ctx.clubMatchesUnchanged.update(_ + 1)
          _ <- ZIO.logDebug(s"  ${club.slug}: club-matches unchanged, skipping candidate iteration")
          _ <- skipClub(ctx, club, earlier, poolReadAt)
        } yield false
      } { clubMatches =>
        if (clubMatches.finished.isEmpty) { skipClub(ctx, club, RefSkipReason.NoData, poolReadAt).as(false) }
        else { resolveFromMatches(ctx, club, confirmedOption, clubMatches.finished.toList, poolReadAt) }
      }
    } yield resolved).catchSome { case e: ReportedNotFound =>
      // Only the list raises this: a profile reported missing is a `None` in `resolveFromMatches`.
      val lookUp =
        if (confirmedOption.isDefined) { ZIO.none }
        else { ClubSlugRenameResolver.resolveAndPersist(ctx.client, club.slug, Some(club.clubId)) }
      lookUp.flatMap(retryRenamed(ctx, club, _, s"404 — ${e.safeMessage}", poolReadAt))
    }
  }

  private def resolveFromMatches(
    ctx: RefContext,
    club: UnresolvedClub,
    confirmedOption: Option[ApiClub],
    candidates: List[ApiClubMatches.ApiClubMatchFinished],
    poolReadAt: Instant
  ): RIO[ProgressDisplay & PostgresClient, Boolean] =
    confirmedOption match {
      case Some(apiClub) =>
        tryClubMatches(ctx, apiClub, candidates).tap { found =>
          ZIO.whenDiscard(!found)(skipClub(ctx, club, RefSkipReason.ResolutionFailed, poolReadAt))
        }
      case None =>
        ClubSlugRenameResolver.followClub(ctx.client, club.clubId, club.slug).flatMap {
          case Some(resolved) if resolved.slug == club.slug =>
            resolveFromMatches(ctx, club, Some(resolved.api), candidates, poolReadAt)
          case freshOption =>
            retryRenamed(
              ctx,
              club,
              freshOption,
              "the club's profile is not under this name, and no new name was found",
              poolReadAt
            )
        }
    }

  /** A new name found retries under it, and none found is a NotFound skip for the reason `ifNone`. */
  private def retryRenamed(
    ctx: RefContext,
    club: UnresolvedClub,
    freshOption: Option[ClubSlugRenameResolver.ResolvedClub],
    ifNone: String,
    poolReadAt: Instant
  ): RIO[ProgressDisplay & PostgresClient, Boolean] =
    freshOption match {
      case Some(fresh) =>
        ZIO.logInfo(s"  ${club.slug}: slug rename recovered → ${fresh.slug}; retrying resolution") *>
          resolveClubFromList(ctx, club.copy(slug = fresh.slug), Some(fresh.api), poolReadAt)
      case None =>
        for {
          _ <- ZIO.logInfo(s"  ${club.slug}: $ifNone")
          _ <- skipClub(ctx, club, RefSkipReason.NotFound, poolReadAt, Some(ifNone))
        } yield false
    }

  /** A failure, a rename recovery that cannot tell included, skips as `ApiError` for a short retry rather than failing
    * the run on it.
    */
  private def skipClubOnError(
    ctx: RefContext,
    club: UnresolvedClub,
    poolReadAt: Instant,
    error: Throwable
  ): RIO[PostgresClient, Boolean] =
    for {
      _ <- ZIO.logWarning(s"  ${club.slug}: error — ${error.safeMessage}")
      _ <- skipClub(ctx, club, RefSkipReason.ApiError, poolReadAt, Some(error.safeMessage))
    } yield false

  private def tryClubMatches(
    ctx: RefContext,
    club: ApiClub,
    candidates: List[ApiClubMatches.ApiClubMatchFinished]
  ): RIO[ProgressDisplay & PostgresClient, Boolean] =
    ZIO.foldLeft(candidates)(false) { (resolved, m) =>
      if (resolved) { ZIO.succeed(true) }
      else { tryOneClubMatch(ctx, club, m) }
    }

  private def tryOneClubMatch(
    ctx: RefContext,
    club: ApiClub,
    m: ApiClubMatches.ApiClubMatchFinished
  ): RIO[PostgresClient, Boolean] = {
    val parsed = parseMatchUrl(m.`@id`)
    ctx.isFailedUrl(parsed.matchUrl).flatMap {
      case true => ZIO.succeed(false)
      case false =>
        fetchMatch(ctx, parsed.matchId, parsed.isLive).foldZIO(
          error => ctx.recordFailedUrl(parsed.matchUrl, error).as(false),
          result =>
            onTeamMatchTeams(ctx, parsed.matchUrl, result, false) { teams =>
              RefHelpers.clubRef(club, parsed, teams) match {
                case None => ZIO.succeed(false)
                case Some(ref) =>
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

  /** Caches the decoded outcome, not `FetchResult[TeamMatchTeams]`: `Unchanged`'s `getValue` is an unmemoised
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
    OncePerKey(ctx.cache, MatchKey(matchId, isLive))(fetchOutcome(ctx.client, matchId, isLive))

  private def fetchOutcome(
    client: ChessComClient,
    matchId: ClubMatchId,
    isLive: Boolean
  ): Task[Either[ReportedNotFound, TeamMatchTeams]] =
    RefHelpers.fetchTeamMatchTeamsResult(client, matchId, isLive).flatMap {
      _.foldZIO(
        ifMissing = missing => ZIO.left(missing.cause),
        ifUnchanged = _.getValue.map(Right(_)),
        ifChanged = changed => ZIO.right(changed.value)
      )
    }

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
        ZIO.logWarning(s"  ${player.username}: verification error — ${error.safeMessage}").as(ResolveResult.NotFound),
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
    } yield resolved).orElseSucceed(false)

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
    } yield result).orElseSucceed(false)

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
      val roundUrl = ApiTournamentRound.firstRoundUrl(slug)
      ctx.isFailedUrl(roundUrl).flatMap {
        case true => ZIO.none
        case false =>
          ctx.client.get[ApiTournamentRound](roundUrl).foldZIO(
            error => ctx.recordFailedUrl(roundUrl, error).as(None),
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
