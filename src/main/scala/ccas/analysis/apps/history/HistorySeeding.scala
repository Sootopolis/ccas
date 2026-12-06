package ccas.analysis.apps.history

import zio.{Chunk, Clock, Ref, RIO, ZIO}

import HistoryUtils.*

import ccas.analysis.apps.{
  withClubSlugRenameRecovery,
  withPlayerRenameRecovery,
  ClubSlugRenameResolver,
  PlayerUpdater,
  UsernameRenameResolver
}
import ccas.analysis.tables.*
import ccas.api.club.ApiClubMatches
import ccas.api.misc.subtypes.*
import ccas.api.player.{ApiPlayer, ApiPlayerMatches}
import ccas.utils.ApiConcurrency
import ccas.utils.ProgressDisplay
import ccas.utils.client.{onNotFound, ChessComClient, NetworkUnavailableException}
import ccas.utils.errors.safeMessage
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.withTransaction

private[history] object HistorySeeding {

  /** Retries resolution for clubs previously recorded in `unresolved_match_club`. Groups entries by slug so each unique
    * club is resolved at most once. On success, patches all matching `club_match` rows and removes the unresolved
    * entries. Returns total count of resolved entries.
    */
  def retryUnresolvedClubs(client: ChessComClient): RIO[ProgressDisplay & PostgresClient, Int] =
    for {
      unresolved <- UnresolvedMatchClub.selectAll
      result <-
        if (unresolved.isEmpty) { ZIO.succeed(0) }
        else {
          val grouped = unresolved.groupBy(_.slug)
          val total   = grouped.size
          ZIO.logInfo(s"  Retrying ${unresolved.size} unresolved clubs ($total unique)...") *>
            ZIO.scoped {
              for {
                bar         <- ProgressDisplay.progressBar
                counterRef  <- Ref.make(0)
                resolvedRef <- Ref.make(0)
                _ <- ZIO.foreachDiscard(grouped.toList) { case (slug, entries) =>
                  // Apps-layer counterpart of the deleted `Club.resolveOrFetch`. Slug-rename recovery is not wired
                  // through this entry point — see `ClubSlugRenameResolver.resolveOrFetch`'s scaladoc for why.
                  ClubSlugRenameResolver.resolveOrFetch(client, slug).flatMap {
                    case Some(clubId) =>
                      withTransaction {
                        ZIO.foreachDiscard(entries) { entry =>
                          ClubMatch.updateTeamClubId(entry.matchId, entry.isTeam1, clubId) *>
                            UnresolvedMatchClub.delete(entry.matchId, entry.isTeam1)
                        }
                      } *> resolvedRef.update(_ + entries.size)
                    case None => ZIO.unit
                  }.catchAll(e => NetworkUnavailableException.recoverUnless(e)(ZIO.unit)) *>
                    counterRef.updateAndGet(_ + 1)
                      .flatMap(n => bar.print(n, total, s"  Retrying unresolved clubs: $n/$total"))
                }
                resolved <- resolvedRef.get
              } yield resolved
            }
        }
    } yield result

  /** Retries resolution for players previously recorded in `unresolved_board_player`. Groups entries by username so
    * each unique stale username is fetched at most once on the happy path. On 404, falls back to per-entry rename
    * recovery: reads the current username from the board endpoint (cross-referenced with the opposing side's known
    * identity) and retries with the rediscovered name. On success, ensures the player row is up to date (archiving
    * prior state to `player_snapshot` when a rename is detected), patches `club_match_board`, and deletes the entry.
    * Returns total count of resolved entries.
    */
  def retryUnresolvedPlayers(client: ChessComClient): RIO[ProgressDisplay & PostgresClient, Int] =
    for {
      unresolved <- UnresolvedBoardPlayer.selectAll
      result <-
        if (unresolved.isEmpty) { ZIO.succeed(0) }
        else {
          val grouped = unresolved.groupBy(_.username)
          val total   = grouped.size
          ZIO.logInfo(s"  Retrying ${unresolved.size} unresolved players ($total unique)...") *>
            ZIO.scoped {
              for {
                bar         <- ProgressDisplay.progressBar
                counterRef  <- Ref.make(0)
                resolvedRef <- Ref.make(0)
                _ <- ZIO.foreachParDiscard(grouped.toList) { case (username, entries) =>
                  resolveByUsername(client, username, entries)
                    .onNotFound { _ =>
                      recoverEntriesAfter404(client, username, entries)
                    }
                    .catchAll { error =>
                      NetworkUnavailableException.recoverUnless(error)(
                        ZIO.logWarning(s"  Retry $username: ${error.safeMessage}").as(0)
                      )
                    }
                    .flatMap(n => resolvedRef.update(_ + n)) *>
                    counterRef.updateAndGet(_ + 1)
                      .flatMap(n => bar.print(n, total, s"  Retrying unresolved players: $n/$total"))
                }.withParallelism(ApiConcurrency.fiberCap(client))
                resolved <- resolvedRef.get
              } yield resolved
            }
        }
    } yield result

  /** Fetches a player by `username` and reconciles the result against our `player` table via
    * [[PlayerUpdater.reconcile]] (archive-to-snapshot on drift, insert on absence), then links every passed `entries`
    * row via [[ClubMatchBoard.updatePlayerId]] before deleting from `unresolved_board_player`. Errors from the HTTP
    * fetch propagate so callers can catch 404s for rename recovery. Returns the number of entries fully resolved.
    */
  private def resolveByUsername(
    client: ChessComClient,
    username: Username,
    entries: Iterable[UnresolvedBoardPlayer]
  ): RIO[ProgressDisplay & PostgresClient, Int] =
    for {
      apiPlayer <- client.getUncached[ApiPlayer](ApiPlayer.getUrl(username))
      playerId = apiPlayer.playerId
      _ <- withTransaction {
        PlayerUpdater.reconcile(apiPlayer) *>
          ZIO.foreachDiscard(entries) { entry =>
            ClubMatchBoard.updatePlayerId(entry.matchId, entry.board, entry.isTeam1, playerId) *>
              UnresolvedBoardPlayer.delete(entry.matchId, entry.board, entry.isTeam1)
          }
      }
    } yield entries.size

  /** Per-entry recovery for a 404 from [[resolveByUsername]]. For each entry, tries to rediscover the current username
    * via the board endpoint and retry resolution. Errors within each entry are caught and logged so one bad entry
    * doesn't abort the rest of the group. Returns the sum of entries resolved across the group.
    */
  private def recoverEntriesAfter404(
    client: ChessComClient,
    staleUsername: Username,
    entries: Iterable[UnresolvedBoardPlayer]
  ): RIO[ProgressDisplay & PostgresClient, Int] =
    ZIO.foldLeft(entries)(0) { (acc, entry) =>
      recoverRenamedUsername(client, entry).flatMap {
        case Some(newUsername) =>
          ZIO.logInfo(
            s"  Renamed $staleUsername → $newUsername (match ${entry.matchId} board ${entry.board})"
          ) *> resolveByUsername(client, newUsername, Chunk(entry))
        case None =>
          ZIO.logWarning(
            s"  Rename recovery failed for $staleUsername (match ${entry.matchId} board ${entry.board}); leaving row"
          ).as(0)
      }.catchAll { error =>
        NetworkUnavailableException.recoverUnless(error)(
          ZIO.logWarning(
            s"  Rename recovery errored for $staleUsername (match ${entry.matchId} board ${entry.board}): ${error.safeMessage}"
          ).as(0)
        )
      }.map(acc + _)
    }

  /** Delegates to [[UsernameRenameResolver.resolveFromBoard]]. The resolver owns the board-endpoint primitive used
    * for both this unresolved-player retry path and HistoryApp Phase 2 / other rename-recovery sites.
    */
  private def recoverRenamedUsername(
    client: ChessComClient,
    entry: UnresolvedBoardPlayer
  ): RIO[PostgresClient, Option[Username]] =
    UsernameRenameResolver.resolveFromBoard(
      client,
      staleUsername = entry.username,
      matchId = entry.matchId,
      board = entry.board,
      isTeam1 = entry.isTeam1,
      isLive = false
    )

  /** Fetches the club's match listing endpoint and inserts any not-yet-known match IDs as pending. Unchanged
    * responses skip the select-known-ids + filter + insert pipeline entirely — the listing can only grow, so an
    * unchanged response means no new matches.
    */
  private[history] def seedFromClubMatches(
    client: ChessComClient,
    clubId: ClubId,
    clubSlug: ClubSlug,
    unchangedCounter: Ref[Int]
  ): RIO[ProgressDisplay & PostgresClient, Int] = {
    def fetch(slug: ClubSlug): RIO[PostgresClient, Int] =
      client.getResult[ApiClubMatches](ApiClubMatches.getUrl(slug))
        .flatMap {
          _.foldPresentZIO(
            ifUnchanged = _ => unchangedCounter.update(_ + 1).as(0),
            ifChanged = changed => insertPendingFromClubMatches(clubId, changed.value)
          )
        }
    fetch(clubSlug)
      .withClubSlugRenameRecovery(client, clubSlug, Some(clubId))(fetch)
      .catchAll { error =>
        NetworkUnavailableException.recoverUnless(error)(
          ZIO.logWarning(s"  Failed to fetch club matches: ${error.safeMessage}").as(0)
        )
      }
  }

  private def insertPendingFromClubMatches(
    clubId: ClubId,
    clubMatches: ApiClubMatches
  ): RIO[PostgresClient, Int] = {
    val allDaily = clubMatches.dailyFinished ++ clubMatches.dailyInProgress ++ clubMatches.dailyRegistered
    val dailyPending =
      allDaily.map(m => HistoryPendingMatch(clubId = clubId, matchId = ClubMatchId.fromUrl(m.`@id`), isLive = false))
    val nonDaily = clubMatches.finished.filterNot(_.timeClass.isDaily) ++
      clubMatches.inProgress.filterNot(_.timeClass.isDaily) ++
      clubMatches.registered.filterNot(_.timeClass.isDaily)
    val livePending =
      nonDaily.map(m => HistoryPendingMatch(clubId = clubId, matchId = ClubMatchId.fromUrl(m.`@id`), isLive = true))
    val all = dailyPending ++ livePending
    for {
      knownIds <- ClubMatch.selectMatchIdsForClub(clubId)
      newOnly = all.filterNot(p => knownIds.contains(p.matchId))
      _ <- insertPendingMatches(newOnly)
    } yield newOnly.size
  }

  /** Queries each un-queried member's match list to find club match IDs. Skips already-queried members unless --full.
    * Keeps `progress` current as it goes, so a run stopped midway can still say how far it got.
    */
  def seedFromMemberMatches(
    client: ChessComClient,
    clubId: ClubId,
    clubSlug: ClubSlug,
    memberIds: Set[PlayerId],
    queriedIds: Set[PlayerId],
    memberNames: Map[PlayerId, Username],
    excludeMatchIds: Set[ClubMatchId],
    unchangedPlayerCounter: Ref[Int],
    progress: Ref[MemberSeedResult]
  ): RIO[ProgressDisplay & PostgresClient, MemberSeedResult] =
    for {
      // A member holding no name has nothing to be queried under — its display cache may name whoever took it. It
      // rejoins the queue once another path (board appearance, roster refresh) records the name it answers to now.
      toQuery = memberIds.toList
        .filterNot(queriedIds.contains)
        .flatMap(playerId => memberNames.get(playerId).map(username => (playerId, username)))
      total = toQuery.size
      _ <- progress.set(MemberSeedResult(seeded = 0, queried = 0, failed = 0, skipped = memberIds.size - total))
      _ <- ZIO.scoped {
        for {
          bar <- ProgressDisplay.progressBar
          _ <- ZIO.foreachParDiscard(toQuery) { case (playerId, username) =>
            seedMatchesForPlayer(
              client,
              clubId = clubId,
              clubSlug = clubSlug,
              playerId = playerId,
              username = username,
              excludeMatchIds = excludeMatchIds,
              unchangedCounter = unchangedPlayerCounter
            )
              .foldZIO(
                error =>
                  NetworkUnavailableException.recoverUnless(error)(
                    progress.update(r => r.copy(failed = r.failed + 1))
                      *> ZIO.logWarning(s"  $username: failed — ${error.safeMessage}")
                  ),
                count =>
                  progress.updateAndGet(r => r.copy(seeded = r.seeded + count, queried = r.queried + 1)).flatMap { r =>
                    bar.print(r.queried, total, s"  Querying member matches: ${r.queried}/$total")
                  }
              )
          }.withParallelism(ApiConcurrency.fiberCap(client))
        } yield ()
      }
      result <- progress.get
    } yield result

  private[history] def isClubDailyMatch(m: ApiPlayerMatches.ApiPlayerMatch, clubSlug: ClubSlug): Boolean =
    ClubSlug.fromUrlOption(m.club).contains(clubSlug)
      && !m.`@id`.path.segments.contains("live")

  private[history] def isClubLiveMatch(m: ApiPlayerMatches.ApiPlayerMatch, clubSlug: ClubSlug): Boolean =
    ClubSlug.fromUrlOption(m.club).contains(clubSlug)
      && m.`@id`.path.segments.contains("live")

  /** Filters a player's match list for a specific club and inserts matching entries as pending. `excludeMatchIds` is the
    * set of match ids to skip: in active-only mode the club's full known-match set (so already-stored matches — chiefly
    * recently-Finished ones — aren't re-fetched, while genuinely-new matches of any status still seed), and in
    * include-finished mode the settled (>90-day Finished) set only.
    */
  private def seedMatchesFromPlayerMatches(
    clubId: ClubId,
    clubSlug: ClubSlug,
    excludeMatchIds: Set[ClubMatchId],
    playerMatches: ApiPlayerMatches
  ): RIO[PostgresClient, Int] = {
    val allMatches = playerMatches.finished ++ playerMatches.inProgress ++ playerMatches.registered
    val dailyPending = allMatches.collect {
      case m if isClubDailyMatch(m, clubSlug) =>
        HistoryPendingMatch(clubId = clubId, matchId = ClubMatchId.fromUrl(m.`@id`), isLive = false)
    }
    val livePending = allMatches.collect {
      case m if isClubLiveMatch(m, clubSlug) =>
        HistoryPendingMatch(clubId = clubId, matchId = ClubMatchId.fromUrl(m.`@id`), isLive = true)
    }
    val all = (dailyPending ++ livePending).filterNot(p => excludeMatchIds.contains(p.matchId))
    insertPendingMatches(all).as(all.size)
  }

  def seedMatchesForPlayer(
    client: ChessComClient,
    clubId: ClubId,
    clubSlug: ClubSlug,
    playerId: PlayerId,
    username: Username,
    excludeMatchIds: Set[ClubMatchId],
    unchangedCounter: Ref[Int]
  ): RIO[PostgresClient, Int] = {
    // Records that `playerId`'s matches were queried for `clubId`.
    val stamp = Clock.instant.flatMap(now => HistoryMemberQuery.upsert(HistoryMemberQuery(clubId, playerId, now))).unit
    def fetch(uname: Username): RIO[PostgresClient, Int] =
      client.getResult[ApiPlayerMatches](ApiPlayerMatches.getUrl(uname)).flatMap {
        _.foldPresentZIO(
          ifUnchanged = _ => unchangedCounter.update(_ + 1) *> stamp.as(0),
          ifChanged =
            changed => seedMatchesFromPlayerMatches(clubId, clubSlug, excludeMatchIds, changed.value).zipLeft(stamp)
        )
      }
    fetch(username).withPlayerRenameRecovery(client, username, Some(playerId))(fetch)
  }

  private def insertPendingMatches(items: Iterable[HistoryPendingMatch]): RIO[PostgresClient, Unit] =
    ZIO.foreachDiscard(items.grouped(1000).toList)(HistoryPendingMatch.insertBatch)

  /** Re-queues stale matches as pending for reprocessing. In include-finished mode this is the full stale set
    * (unfinished or recently completed, via [[ClubMatch.selectStaleForClub]]); in active-only mode it is the
    * actively-changing set only (Registration + InProgress, via [[ClubMatch.selectActiveForClub]]) so already-stored
    * recently-Finished matches aren't re-fetched.
    */
  def seedStaleMatches(
    clubId: ClubId,
    includeFinished: Boolean
  ): RIO[PostgresClient, Int] =
    for {
      ids <-
        if (includeFinished) { ClubMatch.selectStaleForClub(clubId) }
        else { ClubMatch.selectActiveForClub(clubId) }
      _ <- insertPendingMatches(ids.map(id => HistoryPendingMatch(clubId = clubId, matchId = id, isLive = false)))
    } yield ids.size
}
