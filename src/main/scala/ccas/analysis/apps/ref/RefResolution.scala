package ccas.analysis.apps.ref

import java.time.Instant

import zio.{Chunk, RIO, Task, UIO, ZIO}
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
          for {
            viaMatch <- resolvePlayerViaMatch(ctx, player)
            outcome  <- viaMatch.orTry(resolvePlayerViaTournament(ctx, player))
            hasRef   <- playerOutcome(ctx, player, poolReadAt, outcome)
          } yield hasRef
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

  /** Counts a ref found through the API, or records the skip any other outcome calls for, and answers whether the player
    * has a ref.
    */
  private def playerOutcome(
    ctx: RefContext,
    player: UnresolvedPlayer,
    poolReadAt: Instant,
    outcome: ResolveResult
  ): RIO[PostgresClient, Boolean] =
    outcome match {
      case ResolveResult.Resolved   => ctx.playersResolvedApi.update(_ + 1).as(true)
      case ResolveResult.SkipPlayer => skipPlayer(ctx, player, RefSkipReason.IdMismatch, poolReadAt).as(false)
      case ResolveResult.NoData     => skipPlayer(ctx, player, RefSkipReason.NoData, poolReadAt).as(false)
      case ResolveResult.NotFound   => skipPlayer(ctx, player, RefSkipReason.ResolutionFailed, poolReadAt).as(false)
      case ResolveResult.Unreadable(detail) =>
        skipPlayer(ctx, player, RefSkipReason.ApiError, poolReadAt, Some(detail)).as(false)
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
      _ <- logFailure(player.username, error)
      _ <- skipPlayer(ctx, player, RefSkipReason.ApiError, poolReadAt, Some(error.safeMessage))
    } yield false

  private def logFailure(username: Username, error: Throwable): UIO[Unit] =
    ZIO.logWarning(s"  $username: error — ${error.safeMessage}")

  /** A match list that can't be read is an outcome, not a failure, so the player's tournaments are tried after it: a
    * tournament ref serves too. One reported missing does fail, for [[resolvePlayer]] to look for a new name.
    */
  private def resolvePlayerViaMatch(
    ctx: RefContext,
    player: UnresolvedPlayer
  ): RIO[ProgressDisplay & PostgresClient, ResolveResult] = {
    val listUrl = ApiPlayerMatches.getUrl(player.username)
    def ifUnreadable(error: Throwable): Task[ResolveResult] =
      error match {
        case e: ReportedNotFound => ZIO.fail(e)
        case _                   => logFailure(player.username, error).as(ResolveResult.ofFailure(listUrl, error))
      }
    ctx.client.getResult[ApiPlayerMatches](listUrl)
      .foldZIO(ifUnreadable, tryMatchList(ctx, player, _, ifUnreadable))
  }

  private def tryMatchList(
    ctx: RefContext,
    player: UnresolvedPlayer,
    result: FetchResult[ApiPlayerMatches],
    ifUnreadable: Throwable => Task[ResolveResult]
  ): RIO[ProgressDisplay & PostgresClient, ResolveResult] = {
    def iterate(playerMatches: ApiPlayerMatches): RIO[ProgressDisplay & PostgresClient, ResolveResult] = {
      val candidates = (playerMatches.finished ++ playerMatches.inProgress).filter(_.board.isDefined)
      if (candidates.isEmpty) {
        ZIO.logDebug(s"  ${player.username}: no match with board").as(ResolveResult.NoData)
      } else {
        tryInTurn(candidates)(tryOneMatch(ctx, player, _))
      }
    }
    unchangedGate(ctx, result, PlayerRefSkip.selectReasonUnderCurrentName(player.playerId), ifUnreadable) { earlier =>
      for {
        _ <- ctx.playerMatchesUnchanged.update(_ + 1)
        _ <- ZIO.logDebug(s"  ${player.username}: player-matches unchanged, skipping candidate iteration")
      } yield ResolveResult.ofEarlierSkip(earlier)
    }(iterate)
  }

  private def tryOneMatch(
    ctx: RefContext,
    player: UnresolvedPlayer,
    m: ApiPlayerMatch
  ): RIO[ProgressDisplay & PostgresClient, ResolveResult] = {
    val parsed         = parseMatchUrl(m.`@id`)
    val boardIdxOption = m.board.get.path.segments.lastOption.flatMap(_.toIntOption).map(_.toShort)
    boardIdxOption match {
      case None =>
        ZIO.logDebug(s"  ${player.username}: malformed board URL ${m.board.get}").as(ResolveResult.NotFound)
      case Some(boardIdx) =>
        onPage(ctx, parsed.matchUrl, fetchMatch(ctx, parsed.matchId, parsed.isLive)) { teams =>
          teams.findPlayerIsTeam1(player.username) match {
            case None => ZIO.succeed(ResolveResult.NotFound)
            case Some(isTeam1) =>
              handleVerification(ctx, player) {
                val ref = PlayerMatchRef(player.playerId, parsed.matchId, parsed.isLive, isTeam1, boardIdx)
                withTransaction {
                  PlayerMatchRef.upsert(ref) *> PlayerRefSkip.deleteId(player.playerId)
                }.as(ResolveResult.Resolved)
              }
          }
        }
    }
  }

  private def resolvePlayerViaTournament(
    ctx: RefContext,
    player: UnresolvedPlayer
  ): RIO[ProgressDisplay & PostgresClient, ResolveResult] =
    ctx.client.getResult[ApiPlayerTournaments](ApiPlayerTournaments.getUrl(player.username)).flatMap { result =>
      def iterate(playerTournaments: ApiPlayerTournaments): RIO[ProgressDisplay & PostgresClient, ResolveResult] = {
        val eligible = smallestFirst(playerTournaments)
        if (eligible.isEmpty) {
          ZIO.logDebug(s"  ${player.username}: no eligible tournaments").as(ResolveResult.NoData)
        } else {
          tryInTurn(eligible)(tryOneTournament(ctx, player, _)).tap { outcome =>
            ZIO.whenDiscard(outcome == ResolveResult.Resolved) {
              ctx.newTournamentRefPlayerIds.update(_ + player.playerId)
            }
          }
        }
      }
      unchangedGate(ctx, result, PlayerRefSkip.selectReasonUnderCurrentName(player.playerId), ZIO.fail(_)) { earlier =>
        for {
          _ <- ctx.playerTournamentsUnchanged.update(_ + 1)
          _ <- ZIO.logDebug(s"  ${player.username}: player-tournaments unchanged, skipping candidate iteration")
        } yield ResolveResult.ofEarlierSkip(earlier)
      }(iterate)
    }

  private def smallestFirst(tournaments: ApiPlayerTournaments): Chunk[ApiPlayerTournaments.ApiPlayerTournament] =
    (tournaments.finished ++ tournaments.inProgress).sortBy(_.totalPlayers.getOrElse(Int.MaxValue))

  private def tryOneTournament(
    ctx: RefContext,
    player: UnresolvedPlayer,
    t: ApiPlayerTournaments.ApiPlayerTournament
  ): RIO[ProgressDisplay & PostgresClient, ResolveResult] = {
    val roundUrl = ApiTournamentRound.firstRoundUrl(t.slug)
    onPage(ctx, roundUrl, ctx.client.get[ApiTournamentRound](roundUrl)) { round =>
      val playerIdx = round.players.indexWhere(rp => rp.username == player.username)
      if (playerIdx < 0) {
        ZIO.succeed(ResolveResult.NotFound)
      } else {
        handleVerification(ctx, player) {
          val ref = PlayerTournamentRef(player.playerId, t.slug, playerIdx)
          for {
            _ <- withTransaction {
              PlayerTournamentRef.upsert(ref) *> PlayerRefSkip.deleteId(player.playerId)
            }
            _ <- ZIO.logDebug(s"  ${player.username}: tournament ref to ${t.slug}")
          } yield ResolveResult.Resolved
        }
      }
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
  ): RIO[ProgressDisplay & PostgresClient, Boolean] =
    (for {
      result <- ctx.client.getResult[ApiClubMatches](ApiClubMatches.getUrl(club.slug))
      resolved <- unchangedGate(ctx, result, ClubRefSkip.selectReasonUnderCurrentName(club.clubId), ZIO.fail(_)) {
        earlier =>
          for {
            _ <- ctx.clubMatchesUnchanged.update(_ + 1)
            _ <- ZIO.logDebug(s"  ${club.slug}: club-matches unchanged, skipping candidate iteration")
            _ <- skipClub(ctx, club, earlier, poolReadAt)
          } yield false
      } { clubMatches =>
        if (clubMatches.finished.isEmpty) { skipClub(ctx, club, RefSkipReason.NoData, poolReadAt).as(false) }
        else { resolveFromMatches(ctx, club, confirmedOption, clubMatches.finished, poolReadAt) }
      }
    } yield resolved).catchSome { case e: ReportedNotFound =>
      // Only the list raises this: a profile reported missing is a `None` in `resolveFromMatches`.
      val lookUp =
        if (confirmedOption.isDefined) { ZIO.none }
        else { ClubSlugRenameResolver.resolveAndPersist(ctx.client, club.slug, Some(club.clubId)) }
      lookUp.flatMap(retryRenamed(ctx, club, _, s"404 — ${e.safeMessage}", poolReadAt))
    }

  private def resolveFromMatches(
    ctx: RefContext,
    club: UnresolvedClub,
    confirmedOption: Option[ApiClub],
    candidates: Chunk[ApiClubMatches.ApiClubMatchFinished],
    poolReadAt: Instant
  ): RIO[ProgressDisplay & PostgresClient, Boolean] =
    confirmedOption match {
      case Some(apiClub) =>
        tryInTurn(candidates)(tryOneClubMatch(ctx, apiClub, _)).flatMap {
          case ResolveResult.Resolved => ZIO.succeed(true)
          case ResolveResult.Unreadable(detail) =>
            skipClub(ctx, club, RefSkipReason.ApiError, poolReadAt, Some(detail)).as(false)
          case ResolveResult.NotFound | ResolveResult.NoData | ResolveResult.SkipPlayer =>
            skipClub(ctx, club, RefSkipReason.ResolutionFailed, poolReadAt).as(false)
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

  private def tryOneClubMatch(
    ctx: RefContext,
    club: ApiClub,
    m: ApiClubMatches.ApiClubMatchFinished
  ): RIO[PostgresClient, ResolveResult] = {
    val parsed = parseMatchUrl(m.`@id`)
    onPage(ctx, parsed.matchUrl, fetchMatch(ctx, parsed.matchId, parsed.isLive)) { teams =>
      RefHelpers.clubRef(club, parsed, teams) match {
        case None => ZIO.succeed(ResolveResult.NotFound)
        case Some(ref) =>
          for {
            _ <- withTransaction {
              ClubMatchRef.upsert(ref) *> ClubRefSkip.deleteId(club.clubId)
            }
            _ <- ctx.clubsResolvedApi.update(_ + 1)
          } yield ResolveResult.Resolved
      }
    }
  }

  // --- Candidate pages ---

  /** Tries `candidates` in turn until one settles the subject. A page that can't be read doesn't stop the rest being
    * tried, but if none of them settles it, that page is the outcome.
    */
  private def tryInTurn[R, C](candidates: Chunk[C])(tryOne: C => RIO[R, ResolveResult]): RIO[R, ResolveResult] =
    ZIO.foldLeft(candidates)(ResolveResult.NotFound: ResolveResult) { (soFar, candidate) =>
      soFar.orTry(tryOne(candidate))
    }

  /** Runs `onRead` on a candidate's page. One that failed earlier in the run is not fetched again: what it came to then
    * is the outcome for every subject that lists it.
    */
  private def onPage[R, T](ctx: RefContext, url: URL, fetch: Task[T])(
    onRead: T => RIO[R, ResolveResult]
  ): RIO[R, ResolveResult] =
    ctx.failureOf(url).someOrElseZIO(fetch.foldZIO(error => ctx.recordFailedUrl(url, error), onRead))

  // --- Unchanged-listing short-circuit helper ---

  /** Branch on [[FetchResult]]: when the listing body is unchanged *and* this subject's last skip under their present
    * name (`priorSkip`) came from reading its listings and finding nothing ([[RefSkipReason.readListings]]), run
    * `ifSkipped` with its reason without decoding the body. Otherwise decode and run the full `onBody` pipeline.
    *
    * A cache entry may have been warmed by an unrelated app (HistoryApp seeding player matches, ClubData a stale
    * club's), so an unchanged body alone is no evidence that *we* have tried and failed before; the skip is. It is not
    * proof that we read the body the cache holds now, which another app may have stored since. A skip for a 404, an
    * error or another account's id says nothing about the listing, so it earns no short-circuit (#577).
    *
    * A forced run (`forceSkipped`) skips the check: a page reported missing before may be back. A missing subject is
    * raised as the reported 404 the callers' rename recovery keys on. An unchanged body is loaded and decoded only here,
    * and `ifUnreadable` answers for one that can't be.
    */
  private def unchangedGate[T, A](
    ctx: RefContext,
    result: FetchResult[T],
    priorSkip: RIO[PostgresClient, Option[RefSkipReason]],
    ifUnreadable: Throwable => Task[A]
  )(ifSkipped: RefSkipReason => RIO[ProgressDisplay & PostgresClient, A])(
    onBody: T => RIO[ProgressDisplay & PostgresClient, A]
  ): RIO[ProgressDisplay & PostgresClient, A] =
    result.foldZIO(
      ifMissing = missing => ZIO.fail(missing.cause),
      ifUnchanged = unchanged => {
        val readBody = unchanged.getValue.foldZIO(ifUnreadable, onBody)
        if (ctx.forceSkipped) { readBody }
        else {
          priorSkip.flatMap {
            case Some(reason) if reason.readListings => ifSkipped(reason)
            case _                                   => readBody
          }
        }
      },
      ifChanged = changed => onBody(changed.value)
    )

  // --- Match fetching ---

  /** Caches the decoded teams, not the [[FetchResult]]: `Unchanged`'s `getValue` is an unmemoised `Task`, so every
    * waiter on a shared match would load and decode the body again.
    */
  private def fetchMatch(ctx: RefContext, matchId: ClubMatchId, isLive: Boolean): Task[TeamMatchTeams] =
    OncePerKey(ctx.cache, MatchKey(matchId, isLive)) {
      RefHelpers.fetchTeamMatchTeamsResult(ctx.client, matchId, isLive).flatMap(_.getValue)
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

  /** Fails if the profile can't be read, which ends the attempt: any other match or tournament needs the same profile. */
  private def handleVerification(
    ctx: RefContext,
    player: UnresolvedPlayer
  )(onVerified: => RIO[PostgresClient, ResolveResult]): RIO[ProgressDisplay & PostgresClient, ResolveResult] =
    verifyPlayerId(ctx.client, player.username, player.playerId).flatMap {
      case Left(actualId) =>
        for {
          _ <- ZIO.logWarning(
            s"  ${player.username}: player_id mismatch (expected ${player.playerId}, actual $actualId), skipping"
          )
          _ <- ctx.playersMismatched.update(_ + 1)
        } yield ResolveResult.SkipPlayer
      case Right(()) => onVerified
    }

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

  // --- Upgrade: tournament ref → match ref, or a smaller tournament's ---

  /** Replaces a tournament ref with a match ref or, if no match gives one, with a smaller tournament's. Records no skip
    * and does not count the player as resolved. A name that is missing or someone else's, or a profile that can't be
    * read, ends the attempt, and the ref stays as it was. The caller deletes the tournament ref of a player upgraded to a
    * match.
    */
  def tryUpgrade(
    ctx: RefContext,
    trp: TournamentRefPlayer
  ): RIO[ProgressDisplay & PostgresClient, UpgradeResult] = {
    val player = UnresolvedPlayer(trp.playerId, trp.username)
    upgradeToMatch(ctx, player).flatMap {
      case ResolveResult.Resolved => ZIO.succeed(UpgradeResult.ToMatch)
      case viaMatch =>
        viaMatch.orTry(upgradeToSmallerTournament(ctx, player, trp.tournamentSlug)).map {
          case ResolveResult.Resolved => UpgradeResult.ToSmallerTournament
          case _                      => UpgradeResult.Kept
        }
    }.catchAll {
      case e: ReportedNotFound =>
        ZIO.logInfo(s"  ${player.username}: 404 — ${e.safeMessage}").as(UpgradeResult.Kept)
      case error => logFailure(player.username, error).as(UpgradeResult.Kept)
    }
  }

  private def upgradeToMatch(
    ctx: RefContext,
    player: UnresolvedPlayer
  ): RIO[ProgressDisplay & PostgresClient, ResolveResult] =
    ClubMatchBoard.inferPlayerMatchRef(player.playerId).flatMap {
      case Some(ref) =>
        PlayerMatchRef.upsert(ref) *>
          ZIO.logDebug(s"  ${player.username}: upgraded via DB").as(ResolveResult.Resolved)
      case None => resolvePlayerViaMatch(ctx, player)
    }

  private def upgradeToSmallerTournament(
    ctx: RefContext,
    player: UnresolvedPlayer,
    currentSlug: TournamentSlug
  ): RIO[ProgressDisplay & PostgresClient, ResolveResult] =
    for {
      playerTournaments <- ctx.client.get[ApiPlayerTournaments](ApiPlayerTournaments.getUrl(player.username))
      // Every one of them, larger ones too, if the current one isn't listed: that ref may not be the player's.
      smaller = smallestFirst(playerTournaments).takeWhile(_.slug != currentSlug)
      result <- tryInTurn(smaller)(tryOneTournament(ctx, player, _))
    } yield result
}
