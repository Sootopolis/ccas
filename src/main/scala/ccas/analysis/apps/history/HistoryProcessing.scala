package ccas.analysis.apps.history

import java.time.{Duration as JDuration, Instant}

import zio.{Clock, Promise, Ref, RIO, Task, UIO, ZIO}
import zio.http.URL

import HistoryUtils.*

import ccas.analysis.apps.{ClubSlugRenameResolver, PlayerUpdater, UsernameRenameResolver}
import ccas.analysis.tables.*
import ccas.api.clubmatch.{ApiDailyMatch, ApiLiveMatch, ApiMatchBoard}
import ccas.api.clubmatch.ApiDailyMatch.*
import ccas.api.misc.subtypes.*
import ccas.utils.{ApiConcurrency, ProgressBar, ProgressDisplay}
import ccas.utils.client.{ApiResponseBody, NetworkUnavailableException, ReportedNotFound}
import ccas.utils.errors.safeMessage
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.withTransaction

private[history] object HistoryProcessing {

  private val BatchSize = 500

  // === BFS Wave Processing ===

  /** BFS wave loop: processes pending matches in batches, discovers new players, seeds their match lists, and repeats
    * until no new pending matches remain. Returns accumulated stats.
    */
  def processWaves(
    ctx: ProcessingContext,
    excludeMatchIds: Set[ClubMatchId],
    shared: Option[SharedContext] = None
  ): RIO[ProgressDisplay & PostgresClient, RunStats] = {
    def waveLoop(waveCount: Int, waveDetails: List[WaveDetail]): RIO[ProgressDisplay & PostgresClient, RunStats] =
      for {
        pendingCount <- HistoryPendingMatch.countNew(ctx.clubId)
        result <-
          if (pendingCount == 0) { readStats(ctx, waveCount, waveDetails) }
          else {
            val wave = waveCount + 1
            for {
              _           <- ZIO.logInfo(s"  Wave $wave: $pendingCount matches to process")
              _           <- ctx.newPlayers.set(Set.empty)
              beforeCount <- ctx.matchesProcessed.get

              waveCounter <- Ref.make(0)
              _ <- ZIO.scoped {
                ProgressDisplay.progressBar.flatMap { waveBar =>
                  processAllPending(ctx, waveBar, waveCounter, pendingCount, shared)
                }
              }

              afterCount  <- ctx.matchesProcessed.get
              failedCount <- ctx.matchesFailed.get
              waveProcessed = afterCount - beforeCount
              _ <- ZIO.logInfo(s"  Wave $wave complete: $waveProcessed processed, $failedCount failed total")

              // Seed matches for newly discovered players (track in shared context so later clubs don't re-query)
              newPlayers <- ctx.newPlayers.get
              _ <- ZIO.whenDiscard(newPlayers.nonEmpty) {
                ZIO.logInfo(s"  Querying match lists for ${newPlayers.size} discovered players...") *>
                  ZIO.foreachParDiscard(newPlayers) { dp =>
                    HistorySeeding
                      .seedMatchesForPlayer(
                        client = ctx.client,
                        clubId = ctx.clubId,
                        clubSlug = ctx.clubSlug,
                        playerId = dp.playerId,
                        username = dp.username,
                        excludeMatchIds = excludeMatchIds,
                        unchangedCounter = ctx.seedPlayerMatchesUnchanged
                      )
                      .zipLeft(ZIO.foreachDiscard(shared)(_.queriedPlayers.update(_ + dp.playerId)))
                      .catchAll { error =>
                        NetworkUnavailableException.recoverUnless(error)(
                          ZIO.logWarning(s"  ${dp.username}: failed to seed — ${error.safeMessage}")
                        )
                      }
                  }.withParallelism(ApiConcurrency.fiberCap(ctx.client))
              }

              newPendingNew <- HistoryPendingMatch.countNew(ctx.clubId)
              updatedDetails = waveDetails :+ WaveDetail(wave, waveProcessed)
              r <-
                if (newPendingNew > 0 && newPlayers.nonEmpty) { waveLoop(wave, updatedDetails) }
                else {
                  for {
                    pendingTotal <- HistoryPendingMatch.count(ctx.clubId)
                    stats        <- readStats(ctx, wave, updatedDetails)
                  } yield stats.copy(pendingRemaining = pendingTotal.toInt)
                }
            } yield r
          }
      } yield result

    waveLoop(0, Nil)
  }

  private def processAllPending(
    ctx: ProcessingContext,
    bar: ProgressBar,
    counter: Ref[Int],
    waveTotal: Long,
    shared: Option[SharedContext]
  ): RIO[ProgressDisplay & PostgresClient, Unit] =
    for {
      batch <- HistoryPendingMatch.selectClubBatch(ctx.clubId, BatchSize)
      _ <- ZIO.whenDiscard(batch.nonEmpty) {
        processMatchBatch(ctx, batch, bar, counter, waveTotal, shared) *>
          processAllPending(ctx, bar, counter, waveTotal, shared)
      }
    } yield ()

  private def processMatchBatch(
    ctx: ProcessingContext,
    pending: List[HistoryPendingMatch],
    bar: ProgressBar,
    counter: Ref[Int],
    waveTotal: Long,
    shared: Option[SharedContext]
  ): RIO[ProgressDisplay & PostgresClient, Unit] =
    ZIO.foreachParDiscard(pending) { pm =>
      for {
        _ <- processMatch(ctx, pm.matchId, pm.isLive, shared).catchAll {
          // Systemic outage — re-raise so the wave aborts instead of marking this match `ApiError` (a bogus skip).
          case e: NetworkUnavailableException => ZIO.fail(e)
          case _: ReportedNotFound =>
            for {
              _         <- ctx.matchesAborted.update(_ + 1)
              abortedAt <- Clock.instant
              // markAborted=0 → no club_match row (orphan ref from a /matches list); just drop the pending entry
              // so we stop re-attempting. Orphan-skip-table handling is out of scope (covered by #3 option 2).
              _ <- withTransaction {
                ClubMatch.markAborted(pm.matchId, abortedAt) *>
                  HistoryPendingMatch.delete(ctx.clubId, pm.matchId, pm.isLive)
              }
              _ <- ZIO.logWarning(
                s"    Match ${pm.matchId}${if (pm.isLive) " (live)" else ""}: aborted (reported not found)"
              )
            } yield ()
          case error =>
            for {
              _ <- ctx.matchesFailed.update(_ + 1)
              _ <- ctx.failedMatches.update(_ :+ FailedMatch(MatchKey(pm.matchId, pm.isLive), error.safeMessage))
              _ <- HistoryPendingMatch.updateStatus(ctx.clubId, pm.matchId, pm.isLive, PendingMatchStatus.ApiError)
              _ <- ZIO.logWarning(s"    Match ${pm.matchId}${if (pm.isLive) " (live)" else ""}: ${error.safeMessage}")
            } yield ()
        }
        n <- counter.updateAndGet(_ + 1)
        _ <- bar.print(n, waveTotal.toInt, s"    Processing matches: $n/$waveTotal")
      } yield ()
    }.withParallelism(ApiConcurrency.fiberCap(ctx.client))

  private def processMatch(
    ctx: ProcessingContext,
    matchId: ClubMatchId,
    isLive: Boolean,
    shared: Option[SharedContext]
  ): RIO[ProgressDisplay & PostgresClient, Unit] =
    for {
      alreadyProcessed <- shared.fold(ZIO.succeed(false))(_.processedMatches.get.map(_.contains(matchId)))
      _ <-
        if (alreadyProcessed) {
          // Match was fully processed by a prior club in this batch — skip API calls, just clean up pending
          HistoryPendingMatch.delete(ctx.clubId, matchId, isLive) *>
            ctx.matchesSharedSkip.update(_ + 1)
        } else {
          (if (isLive) { processLiveMatch(ctx, matchId, shared) }
           else { processDailyMatch(ctx, matchId, shared) }) *>
            ctx.matchesProcessed.update(_ + 1)
        }
    } yield ()

  /** Fetches a daily match from the API, resolves team clubs, builds and persists board rows. Marks the match
    * Unidentified if the target club is not found in either team (data saved, BFS skipped).
    */
  private def processDailyMatch(
    ctx: ProcessingContext,
    matchId: ClubMatchId,
    shared: Option[SharedContext]
  ): RIO[ProgressDisplay & PostgresClient, Unit] =
    for {
      dailyMatch <- fetchMatch(ctx, matchId)

      // Resolve both team club IDs symmetrically
      (team1ClubIdOption, team2ClubIdOption) <-
        resolveClubIdFromTeamUrl(ctx, dailyMatch.teams.team1.`@id`) <&>
          resolveClubIdFromTeamUrl(ctx, dailyMatch.teams.team2.`@id`)

      _ <- trackUnresolvedClub(
        matchId = matchId,
        isTeam1 = true,
        teamUrl = dailyMatch.teams.team1.`@id`,
        resolvedIdOption = team1ClubIdOption
      ) <&>
        trackUnresolvedClub(
          matchId = matchId,
          isTeam1 = false,
          teamUrl = dailyMatch.teams.team2.`@id`,
          resolvedIdOption = team2ClubIdOption
        )

      fetchedAt <- Clock.instant
      clubMatch = HistoryBoardBuilder.buildClubMatchRow(
        matchId,
        dailyMatch,
        team1ClubIdOption,
        team2ClubIdOption,
        fetchedAt
      )

      // Determine our team position from resolved IDs
      weAreTeam1: Option[Boolean] =
        if (team1ClubIdOption.contains(ctx.clubId)) { Some(true) }
        else if (team2ClubIdOption.contains(ctx.clubId)) { Some(false) }
        else { None }

      // Check if board scores are unchanged — if so, skip board API calls and row rebuild
      expectedScores = HistoryBoardBuilder.computeExpectedScores(dailyMatch)
      _              <- warnAbortedGames(matchId, dailyMatch)
      existingBoards <- ClubMatchBoard.selectMatch(matchId)
      boardSkip = HistoryBoardBuilder.scoresMatch(expectedScores, existingBoards)

      _ <-
        if (boardSkip) {
          withTransaction {
            for {
              _ <- ClubMatch.upsert(clubMatch)
              _ <-
                if (weAreTeam1.isDefined) {
                  HistoryPendingMatch.delete(clubId = ctx.clubId, matchId = matchId, isLive = false)
                } else {
                  HistoryPendingMatch.updateStatus(ctx.clubId, matchId, false, PendingMatchStatus.Unidentified)
                }
            } yield ()
          }
        } else {
          for {
            boardAndGames <- buildBoardAndGameRows(ctx, matchId, dailyMatch, weAreTeam1)
            (boardRows, gameRowLists) = boardAndGames.unzip
            gameRows                  = gameRowLists.flatten
            _ <- withTransaction {
              for {
                _ <- ClubMatch.upsert(clubMatch)
                _ <- ClubMatchBoard.deleteMatch(matchId)
                _ <- ClubMatchBoard.insertBatch(boardRows)
                _ <- ClubMatchGame.insertBatch(gameRows)
                _ <-
                  if (weAreTeam1.isDefined) {
                    HistoryPendingMatch.delete(clubId = ctx.clubId, matchId = matchId, isLive = false)
                  } else {
                    HistoryPendingMatch.updateStatus(ctx.clubId, matchId, false, PendingMatchStatus.Unidentified)
                  }
              } yield ()
            }
            _ <- ctx.matchesBoardsUpdated.update(_ + 1)
          } yield ()
        }
      _ <- ZIO.whenDiscard(weAreTeam1.isEmpty) {
        ctx.matchesUnidentified.update(_ + 1) *>
          ZIO.logWarning(s"    Match $matchId: club ${ctx.clubId} not found in either team (data saved, BFS skipped)")
      }
      _ <- ZIO.foreachDiscard(shared)(_.processedMatches.update(_ + matchId))
    } yield ()

  /** Fetches a live match and resolves its players for BFS expansion. No board rows are persisted for live matches. */
  private def processLiveMatch(
    ctx: ProcessingContext,
    matchId: ClubMatchId,
    shared: Option[SharedContext]
  ): RIO[ProgressDisplay & PostgresClient, Unit] =
    for {
      liveMatch <- fetchLiveMatch(ctx, matchId)

      // Resolve both team club IDs (for caching/persistence)
      _ <- resolveClubIdFromTeamUrl(ctx, liveMatch.teams.team1.`@id`) <&>
        resolveClubIdFromTeamUrl(ctx, liveMatch.teams.team2.`@id`)

      // Discover players from both teams (for BFS wave expansion)
      _ <- ZIO.foreachParDiscard(liveMatch.teams.team1.players ++ liveMatch.teams.team2.players) { p =>
        resolvePlayerId(ctx, p.username, isOurTeam = false)
      }

      _ <- HistoryPendingMatch.delete(clubId = ctx.clubId, matchId = matchId, isLive = true)
      _ <- ZIO.foreachDiscard(shared)(_.processedMatches.update(_ + matchId))
    } yield ()

  // === Settled Match Refresh ===

  /** Refreshes settled matches by re-fetching from the API — no pending table involvement. A match is settled when it is
    * finished and its `fetchedAt` is at least `StaleWindowDays` (90) past `endTime`; non-finished and recently finished
    * matches are always handled by stale seeding in Phase 2 instead. Uses cursor-based pagination (`ORDER BY match_id`)
    * so each match is attempted at most once per run; failed matches keep their old `fetchedAt` and are retried on the
    * next `--refresh` invocation.
    */
  def refreshSettledMatches(
    ctx: ProcessingContext,
    minAgeHours: Int
  ): RIO[ProgressDisplay & PostgresClient, Int] =
    for {
      now <- Clock.instant
      cutoffTime =
        if (minAgeHours <= 0) { now }
        else { now.minus(JDuration.ofHours(minAgeHours.toLong)) }
      total <- ClubMatch.countSettledForRefresh(ctx.clubId, cutoffTime)
      refreshed <-
        if (total == 0) { ZIO.logInfo("  No settled matches to refresh").as(0) }
        else {
          ZIO.logInfo(s"  $total settled matches to refresh") *>
            ZIO.scoped {
              for {
                bar     <- ProgressDisplay.progressBar
                counter <- Ref.make(0)
                failed  <- Ref.make(0)
                _       <- refreshLoop(ctx, cutoffTime, bar, counter, failed, total.toInt, ClubMatchId(0))
                f       <- failed.get
                _       <- ZIO.whenDiscard(f > 0)(ZIO.logInfo(s"  Refresh: $f failed (will retry next run)"))
              } yield total.toInt - f
            }
        }
    } yield refreshed

  private def refreshLoop(
    ctx: ProcessingContext,
    cutoffTime: Instant,
    bar: ProgressBar,
    counter: Ref[Int],
    failed: Ref[Int],
    total: Int,
    cursor: ClubMatchId
  ): RIO[ProgressDisplay & PostgresClient, Unit] =
    for {
      batch <- ClubMatch.selectSettledForRefreshBatch(ctx.clubId, cutoffTime, BatchSize, cursor)
      _ <- ZIO.whenDiscard(batch.nonEmpty) {
        ZIO.foreachParDiscard(batch) { matchId =>
          for {
            _ <- refreshSingleMatch(ctx, matchId).catchAll {
              // Systemic outage — re-raise so the refresh aborts instead of counting this match as a one-off failure.
              case e: NetworkUnavailableException => ZIO.fail(e)
              // No transaction needed here: the refresh path has no pending-table row to delete, and
              // `markAborted` is the only write. `selectSettledForRefreshBatch` selected this row so
              // rows-affected is virtually always 1; rows == 0 indicates a concurrent delete.
              case _: ReportedNotFound =>
                for {
                  _         <- ctx.matchesAborted.update(_ + 1)
                  abortedAt <- Clock.instant
                  rows      <- ClubMatch.markAborted(matchId, abortedAt)
                  msg =
                    if (rows == 0) s"    Refresh $matchId: reported not found but row vanished (no Aborted write)"
                    else s"    Refresh $matchId: aborted (reported not found)"
                  _ <- ZIO.logWarning(msg)
                } yield ()
              case error =>
                for {
                  _ <- failed.update(_ + 1)
                  _ <- ZIO.logWarning(s"    Refresh $matchId: ${error.safeMessage}")
                } yield ()
            }
            n <- counter.updateAndGet(_ + 1)
            _ <- bar.print(n, total, s"    Refreshing: $n/$total")
          } yield ()
        }.withParallelism(ApiConcurrency.fiberCap(ctx.client)) *>
          refreshLoop(ctx, cutoffTime, bar, counter, failed, total, batch.last)
      }
    } yield ()

  /** A settled match can't change on Chess.com's side, but "the client reports the body unchanged" is not on its
    * own proof that *we* successfully applied it last time — a prior attempt's write can fail after the client's
    * cache already committed the body (see #257). So `Unchanged` only short-circuits when the fetch's content hash
    * matches `club_match.processedBodyHash`, the marker `refreshSingleMatchWithBody` sets in the same transaction
    * as the write it guards; any mismatch (including no marker at all) forces a real reprocess. A hash rather than
    * the client cache's `body_id`: application data should stay meaningful even if every cache row is gone.
    */
  private[history] def refreshSingleMatch(
    ctx: ProcessingContext,
    matchId: ClubMatchId
  ): RIO[ProgressDisplay & PostgresClient, Unit] =
    ctx.client.getResult[ApiDailyMatch](ApiDailyMatch.getUrl(matchId)).flatMap {
      _.foldPresentZIO(
        unchanged =>
          (ClubMatch.selectProcessedBodyHash(matchId) <&> ApiResponseBody.hashById(unchanged.bodyId)).flatMap {
            case (Some(marker), Some(hash)) if marker == hash =>
              ctx.refreshMatchUnchanged.update(_ + 1) *>
                Clock.instant.flatMap(ClubMatch.updateFetchedAt(matchId, _)).unit
            case (_, hash) =>
              unchanged.getValue.flatMap(refreshSingleMatchWithBody(ctx, matchId, _, hash))
          },
        changed =>
          changed.bodyIdOption
            .fold[RIO[PostgresClient, Option[String]]](ZIO.none)(ApiResponseBody.hashById)
            .flatMap(hash => refreshSingleMatchWithBody(ctx, matchId, changed.value, hash))
      )
    }

  private def refreshSingleMatchWithBody(
    ctx: ProcessingContext,
    matchId: ClubMatchId,
    dailyMatch: ApiDailyMatch,
    newBodyHash: Option[String]
  ): RIO[ProgressDisplay & PostgresClient, Unit] =
    for {
      (team1ClubIdOption, team2ClubIdOption) <-
        resolveClubIdFromTeamUrl(ctx, dailyMatch.teams.team1.`@id`) <&>
          resolveClubIdFromTeamUrl(ctx, dailyMatch.teams.team2.`@id`)

      _ <- trackUnresolvedClub(
        matchId = matchId,
        isTeam1 = true,
        teamUrl = dailyMatch.teams.team1.`@id`,
        resolvedIdOption = team1ClubIdOption
      ) <&>
        trackUnresolvedClub(
          matchId = matchId,
          isTeam1 = false,
          teamUrl = dailyMatch.teams.team2.`@id`,
          resolvedIdOption = team2ClubIdOption
        )

      fetchedAt <- Clock.instant
      clubMatch =
        HistoryBoardBuilder.buildClubMatchRow(matchId, dailyMatch, team1ClubIdOption, team2ClubIdOption, fetchedAt)
          .copy(processedBodyHash = newBodyHash)

      weAreTeam1: Option[Boolean] =
        if (team1ClubIdOption.contains(ctx.clubId)) { Some(true) }
        else if (team2ClubIdOption.contains(ctx.clubId)) { Some(false) }
        else { None }

      expectedScores = HistoryBoardBuilder.computeExpectedScores(dailyMatch)
      _              <- warnAbortedGames(matchId, dailyMatch)
      existingBoards <- ClubMatchBoard.selectMatch(matchId)
      boardSkip = HistoryBoardBuilder.scoresMatch(expectedScores, existingBoards)

      _ <-
        if (boardSkip) {
          ClubMatch.upsert(clubMatch)
        } else {
          for {
            boardAndGames <- buildBoardAndGameRows(ctx, matchId, dailyMatch, weAreTeam1)
            (boardRows, gameRowLists) = boardAndGames.unzip
            _ <- withTransaction {
              for {
                _ <- ClubMatch.upsert(clubMatch)
                _ <- ClubMatchBoard.deleteMatch(matchId)
                _ <- ClubMatchBoard.insertBatch(boardRows)
                _ <- ClubMatchGame.insertBatch(gameRowLists.flatten)
              } yield ()
            }
            _ <- ctx.matchesBoardsUpdated.update(_ + 1)
          } yield ()
        }
    } yield ()

  /** Warns of the boards where a game reads aborted, whether or not their rows are rebuilt. Seen only in live
    * tournaments so far, so a first one in a match is worth checking against Chess.com (docs/chess-com-api.md).
    */
  private def warnAbortedGames(matchId: ClubMatchId, dailyMatch: ApiDailyMatch): UIO[Unit] = {
    val boards = dailyMatch match {
      case _: ApiDailyMatchRegistered => Nil
      case _ =>
        (dailyMatch.teams.team1.players ++ dailyMatch.teams.team2.players).collect {
          case p: MatchPlayerStarted if List(p.playedAsWhite, p.playedAsBlack).exists(_.exists(!_.scored)) =>
            p.board.path.segments.last.toInt
        }.distinct.sorted.toList
    }
    val where = if (boards.size == 1) s"board ${boards.mkString}" else s"boards ${boards.mkString(", ")}"
    ZIO.whenDiscard(boards.nonEmpty) {
      ZIO.logWarning(
        s"Match $matchId: a game on $where reads aborted, so it scores 0-0 as a double forfeit; check the result and " +
          "the match score on Chess.com"
      )
    }
  }

  // === Board Row Construction ===

  /** Constructs ClubMatchBoard and ClubMatchGame rows by resolving player IDs, normalizing game outcomes, and
    * optionally fetching board-level API data for game IDs, times, and ratings. Players that can't be resolved are
    * recorded in `unresolved_board_player` and the board row gets a None player ID.
    */
  private def buildBoardAndGameRows(
    ctx: ProcessingContext,
    matchId: ClubMatchId,
    dailyMatch: ApiDailyMatch,
    weAreTeam1: Option[Boolean]
  ): RIO[ProgressDisplay & PostgresClient, List[(ClubMatchBoard, List[ClubMatchGame])]] =
    dailyMatch match {
      case _: ApiDailyMatchRegistered => ZIO.succeed(Nil)
      case _ =>
        val teams   = dailyMatch.teams
        val team1Fp = teams.team1.fairPlayRemovals.map(_.value)
        val team2Fp = teams.team2.fairPlayRemovals.map(_.value)

        val team1ByBoard: Map[Short, MatchPlayerStarted] = teams.team1.players.collect { case p: MatchPlayerStarted =>
          p.board.path.segments.last.toShort -> p
        }.toMap
        val team2ByBoard: Map[Short, MatchPlayerStarted] = teams.team2.players.collect { case p: MatchPlayerStarted =>
          p.board.path.segments.last.toShort -> p
        }.toMap

        val allBoards = (team1ByBoard.keySet ++ team2ByBoard.keySet).toList.sorted

        ZIO.foreachPar(allBoards) { boardNum =>
          for {
            t1Player <- ZIO.fromOption(team1ByBoard.get(boardNum))
              .orElseFail(Exception(s"Match $matchId board $boardNum: missing team1 player"))
            t2Player <- ZIO.fromOption(team2ByBoard.get(boardNum))
              .orElseFail(Exception(s"Match $matchId board $boardNum: missing team2 player"))

            t1Username = t1Player.username
            t2Username = t2Player.username
            t1FairPlay = team1Fp.contains(t1Username.value)
            t2FairPlay = team2Fp.contains(t2Username.value)

            t1PidOption <- resolvePlayerId(ctx, t1Username, isOurTeam = weAreTeam1.contains(true))
            t2PidOption <- resolvePlayerId(ctx, t2Username, isOurTeam = weAreTeam1.contains(false))
            _           <- trackUnresolvedBoardPlayer(matchId, boardNum, isTeam1 = true, t1Username, t1PidOption)
            _           <- trackUnresolvedBoardPlayer(matchId, boardNum, isTeam1 = false, t2Username, t2PidOption)

            // Per-board fetch failures degrade to a board row with no API data; a systemic outage re-raises so the
            // match isn't persisted with dataless boards.
            boardData <- ctx.client.get[ApiMatchBoard](ApiMatchBoard.dailyUrl(matchId, boardNum))
              .map(Option(_))
              .catchAll(err => NetworkUnavailableException.recoverUnless(err)(ZIO.none))
          } yield {
            val g1 = HistoryBoardBuilder.normalizeGameOutcome(
              whiteResult = t1Player.playedAsWhite,
              blackResult = t2Player.playedAsBlack,
              whiteTeamIsTeam1 = true
            )
            val g2 = HistoryBoardBuilder.normalizeGameOutcome(
              whiteResult = t2Player.playedAsWhite,
              blackResult = t1Player.playedAsBlack,
              whiteTeamIsTeam1 = false
            )
            val score = HistoryBoardBuilder.computeScoreX2(g1.winner, g2.winner, t1FairPlay, t2FairPlay)

            val board = ClubMatchBoard(
              matchId = matchId,
              board = boardNum,
              team1PlayerIdOption = t1PidOption,
              team1FairPlay = t1FairPlay,
              team2PlayerIdOption = t2PidOption,
              team2FairPlay = t2FairPlay,
              team1ScoreX2 = score.team1,
              team2ScoreX2 = score.team2
            )

            // Partition board API games by team perspective (team1-white vs team2-white)
            val (game1Data, game2Data) = boardData match {
              case Some(bd) =>
                val (t1w, t2w) = bd.games.partition(g => g.white.exists(_.username == t1Username))
                (t1w.headOption, t2w.headOption)
              case None => (None, None)
            }

            val games = List(
              HistoryBoardBuilder.buildGameRow(
                matchId = matchId,
                board = boardNum,
                team1IsWhite = true,
                winner = g1.winner,
                detail = g1.detail,
                boardGame = game1Data
              ),
              HistoryBoardBuilder.buildGameRow(
                matchId = matchId,
                board = boardNum,
                team1IsWhite = false,
                winner = g2.winner,
                detail = g2.detail,
                boardGame = game2Data
              )
            ).flatten

            (board, games)
          }
        }
    }

  // === Player Resolution ===

  /** Resolves a username to a PlayerId, checking the in-memory cache first and otherwise discovering the player via the
    * API. A player on our team was a member, so one the run did not start from has their match list crawled, once,
    * whichever team they were first met on. Returns None for unresolvable players (closed/deleted accounts).
    */
  private[history] def resolvePlayerId(
    ctx: ProcessingContext,
    username: Username,
    isOurTeam: Boolean
  ): RIO[ProgressDisplay & PostgresClient, Option[PlayerId]] = {
    val key = username.value
    for {
      knownOption <- ctx.knownPlayers.get.map(_.get(key))
      playerOption <- knownOption match {
        case Some(playerId) => ctx.playersKnown.update(_ + 1).as(Some(DiscoveredPlayer(playerId, username)))
        case None           => discoverPlayer(ctx, username, key)
      }
      _ <- ZIO.whenDiscard(isOurTeam)(ZIO.foreachDiscard(playerOption)(crawlOnce(ctx, _)))
    } yield playerOption.map(_.playerId)
  }

  /** Queues `player`'s match list to be crawled after this wave, unless the run started from them, an earlier run
    * queried it, or it is queued already.
    */
  private def crawlOnce(ctx: ProcessingContext, player: DiscoveredPlayer): UIO[Unit] =
    ZIO.whenZIODiscard(ctx.crawledPlayers.modify(crawled => (!crawled(player.playerId), crawled + player.playerId))) {
      ctx.newPlayers.update(_ + player)
    }

  /** Gates the full discovery flow (API fetch + DB insert) behind a Promise so that concurrent fibers resolving the
    * same unknown player share a single API call and a single DB insert.
    */
  private def discoverPlayer(
    ctx: ProcessingContext,
    username: Username,
    key: String
  ): RIO[ProgressDisplay & PostgresClient, Option[DiscoveredPlayer]] =
    for {
      promise <- Promise.make[Throwable, Option[DiscoveredPlayer]]
      action <- ctx.discoveryCache.modify { m =>
        m.get(key) match {
          case Some(existing) => (existing.await, m)
          case None           => (doDiscoverPlayer(ctx, username, key, promise), m + (key -> promise))
        }
      }
      result <- action
    } yield result

  private def doDiscoverPlayer(
    ctx: ProcessingContext,
    username: Username,
    key: String,
    promise: Promise[Throwable, Option[DiscoveredPlayer]]
  ): RIO[ProgressDisplay & PostgresClient, Option[DiscoveredPlayer]] = {
    val work = for {
      apiPlayer <- UsernameRenameResolver.fetchOrRecover(ctx.client, username)
      // Resolver's verification fetch authenticated apiPlayer; no double-reconcile.
      isNew <- withTransaction(PlayerUpdater.reconcile(apiPlayer))
      _     <- ctx.knownPlayers.update(_ + (key -> apiPlayer.playerId))
      _     <- ZIO.whenDiscard(isNew)(ctx.playersDiscovered.update(_ + 1))
    } yield Some(DiscoveredPlayer(apiPlayer.playerId, apiPlayer.username))

    // The doer handles success/failure and completes the promise.
    // On a non-network failure: log once, count once, resolve promise to None so awaiting fibers get None (not an
    // exception). A systemic outage instead re-raises (interrupting the parallel region) — the promise is left
    // un-completed and torn down with the failing fiber tree. Log uses the input `username` since a failure here
    // means we couldn't even authenticate it.
    work.foldZIO(
      error =>
        NetworkUnavailableException.recoverUnless(error) {
          for {
            _ <- ctx.playersFailed.update(_ + 1)
            _ <- ZIO.logWarning(s"    Cannot resolve player $username: ${error.safeMessage}")
            _ <- promise.succeed(None)
          } yield None
        },
      result => promise.succeed(result).as(result)
    )
  }

  // === Caching ===

  /** Caches the resolved value, not `FetchResult[ApiDailyMatch]`: neither consumer below ever branches on the
    * fetch's shape (both want "fail loudly on absence"), and `FetchResult`'s `Unchanged` variants carry an
    * unmemoized `Task[T]` — caching that instead of the decoded value would make every waiter re-run the DB-read-
    * and-decode independently rather than once. `client.get` already forces it exactly once, here.
    */
  private def fetchMatch(ctx: ProcessingContext, matchId: ClubMatchId): Task[ApiDailyMatch] =
    for {
      promise <- Promise.make[Throwable, ApiDailyMatch]
      action <- ctx.matchCache.modify { m =>
        m.get(matchId) match {
          case Some(existing) => (existing.await, m)
          case None =>
            val fetch =
              ctx.client.get[ApiDailyMatch](ApiDailyMatch.getUrl(matchId)).tapBoth(promise.fail, promise.succeed)
            (fetch, m + (matchId -> promise))
        }
      }
      result <- action
    } yield result

  private def fetchLiveMatch(ctx: ProcessingContext, matchId: ClubMatchId): Task[ApiLiveMatch] =
    for {
      promise <- Promise.make[Throwable, ApiLiveMatch]
      action <- ctx.liveMatchCache.modify { m =>
        m.get(matchId) match {
          case Some(existing) => (existing.await, m)
          case None =>
            val fetch =
              ctx.client.get[ApiLiveMatch](ApiLiveMatch.getUrl(matchId)).tapBoth(promise.fail, promise.succeed)
            (fetch, m + (matchId -> promise))
        }
      }
      result <- action
    } yield result

  // === Helpers ===

  /** Records a board player in `unresolved_board_player` when their username resolved to no player. */
  private def trackUnresolvedBoardPlayer(
    matchId: ClubMatchId,
    board: Short,
    isTeam1: Boolean,
    username: Username,
    resolvedIdOption: Option[PlayerId]
  ): RIO[PostgresClient, Unit] =
    ZIO.whenDiscard(resolvedIdOption.isEmpty) {
      Clock.instant.flatMap(UnresolvedBoardPlayer.insert(matchId, board, isTeam1, username, _)).ignore
    }

  /** Records a club slug in `unresolved_match_club` when team club URL resolution fails. */
  private def trackUnresolvedClub(
    matchId: ClubMatchId,
    isTeam1: Boolean,
    teamUrl: URL,
    resolvedIdOption: Option[ClubId]
  ): RIO[PostgresClient, Unit] =
    ZIO.whenDiscard(resolvedIdOption.isEmpty) {
      ZIO.foreachDiscard(teamUrl.path.segments.lastOption) { segment =>
        Clock.instant.flatMap(UnresolvedMatchClub.insert(matchId, isTeam1, ClubSlug.wrap(segment), _)).ignore
      }
    }

  /** Resolves a team URL to a ClubId via Promise-based cache. Falls back to DB lookup then API fetch. */
  private def resolveClubIdFromTeamUrl(ctx: ProcessingContext, teamUrl: URL): RIO[PostgresClient, Option[ClubId]] =
    teamUrl.path.segments.lastOption match {
      case None => ZIO.none
      case Some(segment) =>
        val slug = ClubSlug.wrap(segment)
        val key  = slug.value
        for {
          promise <- Promise.make[Throwable, Option[ClubId]]
          action <- ctx.clubCache.modify { m =>
            m.get(key) match {
              case Some(existing) => (existing.await, m)
              case None =>
                val work = ClubSlugRenameResolver.resolveOrFetch(ctx.client, slug)
                  .tapBoth(promise.fail, promise.succeed)
                (work, m + (key -> promise))
            }
          }
          result <- action
        } yield result
    }

  // === Stats ===

  def readStats(ctx: ProcessingContext, waveCount: Int, waveDetails: List[WaveDetail]): UIO[RunStats] =
    for {
      matchesProcessed           <- ctx.matchesProcessed.get
      matchesFailed              <- ctx.matchesFailed.get
      matchesAborted             <- ctx.matchesAborted.get
      matchesUnidentified        <- ctx.matchesUnidentified.get
      matchesBoardsUpdated       <- ctx.matchesBoardsUpdated.get
      matchesSharedSkip          <- ctx.matchesSharedSkip.get
      playersDiscovered          <- ctx.playersDiscovered.get
      playersKnown               <- ctx.playersKnown.get
      playersFailed              <- ctx.playersFailed.get
      failedMatches              <- ctx.failedMatches.get
      refreshMatchUnchanged      <- ctx.refreshMatchUnchanged.get
      seedClubMatchesUnchanged   <- ctx.seedClubMatchesUnchanged.get
      seedPlayerMatchesUnchanged <- ctx.seedPlayerMatchesUnchanged.get
    } yield RunStats(
      matchesProcessed = matchesProcessed,
      matchesFailed = matchesFailed,
      matchesAborted = matchesAborted,
      matchesUnidentified = matchesUnidentified,
      matchesBoardsUpdated = matchesBoardsUpdated,
      matchesSharedSkip = matchesSharedSkip,
      playersDiscovered = playersDiscovered,
      playersKnown = playersKnown,
      playersFailed = playersFailed,
      waveCount = waveCount,
      refreshMatchUnchanged = refreshMatchUnchanged,
      seedClubMatchesUnchanged = seedClubMatchesUnchanged,
      seedPlayerMatchesUnchanged = seedPlayerMatchesUnchanged,
      waveDetails = waveDetails,
      failedMatches = failedMatches
    )
}
