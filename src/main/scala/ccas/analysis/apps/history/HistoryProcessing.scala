package ccas.analysis.apps.history

import java.time.{Duration as JDuration, Instant}

import zio.{Clock, IO, Ref, RIO, Task, UIO, ZIO}
import zio.http.URL

import HistoryUtils.*

import ccas.analysis.apps.{ClubSlugRenameResolver, PlayerUpdater}
import ccas.analysis.tables.*
import ccas.api.clubmatch.{ApiDailyMatch, ApiLiveMatch, ApiMatchBoard}
import ccas.api.clubmatch.ApiDailyMatch.*
import ccas.api.misc.subtypes.*
import ccas.api.player.ApiPlayer
import ccas.utils.{ApiConcurrency, OncePerKey, ProgressBar, ProgressDisplay}
import ccas.utils.client.{ApiResponseBody, HttpStatusException, ReportedNotFound}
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
    excludeMatchIds: Set[ClubMatchId]
  ): RIO[ProgressDisplay & PostgresClient, RunStats] = {
    def waveLoop(waveCount: Int): RIO[ProgressDisplay & PostgresClient, RunStats] =
      for {
        pendingCount <- HistoryPendingMatch.countNew(ctx.clubId)
        result <-
          if (pendingCount == 0) { readStats(ctx) }
          else {
            val wave = waveCount + 1
            for {
              _           <- ctx.wavesStarted.set(wave)
              _           <- ZIO.logInfo(s"  Wave $wave: $pendingCount matches to process")
              _           <- ctx.newPlayers.set(Set.empty)
              beforeCount <- ctx.matchesProcessed.get

              waveCounter <- Ref.make(0)
              _ <- ZIO.scoped {
                ProgressDisplay.progressBar.flatMap { waveBar =>
                  processAllPending(ctx, waveBar, waveCounter, pendingCount)
                }
              }

              afterCount      <- ctx.matchesProcessed.get
              failedCount     <- ctx.matchesFailed.get
              fromBoardsCount <- ctx.matchesReadFromBoards.get
              waveProcessed = afterCount - beforeCount
              _ <- ZIO.logInfo(
                s"  Wave $wave complete: $waveProcessed processed, $failedCount failed total, " +
                  s"$fromBoardsCount read from boards total"
              )

              // Seed matches for newly discovered players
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
                      .catchAll { error =>
                        ZIO.logWarning(s"  ${dp.username}: failed to seed — ${error.safeMessage}")
                      }
                  }.withParallelism(ApiConcurrency.fiberCap(ctx.client))
              }

              newPendingNew <- HistoryPendingMatch.countNew(ctx.clubId)
              r <-
                if (newPendingNew > 0 && newPlayers.nonEmpty) { waveLoop(wave) }
                else {
                  for {
                    pendingTotal <- HistoryPendingMatch.count(ctx.clubId)
                    stats        <- readStats(ctx)
                  } yield stats.copy(pendingRemaining = pendingTotal.toInt)
                }
            } yield r
          }
      } yield result

    waveLoop(0)
  }

  private def processAllPending(
    ctx: ProcessingContext,
    bar: ProgressBar,
    counter: Ref[Int],
    waveTotal: Long
  ): RIO[ProgressDisplay & PostgresClient, Unit] =
    for {
      batch <- HistoryPendingMatch.selectClubBatch(ctx.clubId, BatchSize)
      _ <- ZIO.whenDiscard(batch.nonEmpty) {
        processMatchBatch(ctx, batch, bar, counter, waveTotal) *>
          processAllPending(ctx, bar, counter, waveTotal)
      }
    } yield ()

  private def processMatchBatch(
    ctx: ProcessingContext,
    pending: List[HistoryPendingMatch],
    bar: ProgressBar,
    counter: Ref[Int],
    waveTotal: Long
  ): RIO[ProgressDisplay & PostgresClient, Unit] =
    ZIO.foreachParDiscard(pending) { pm =>
      for {
        _ <- processMatch(ctx, pm.matchId, pm.isLive).catchAll {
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
    isLive: Boolean
  ): RIO[ProgressDisplay & PostgresClient, Unit] =
    if (isLive) { processLiveMatch(ctx, matchId) *> ctx.matchesProcessed.update(_ + 1) }
    else {
      fetchMatch(ctx, matchId).foldZIO(
        {
          case missing: ReportedNotFound                                 => ZIO.fail(missing)
          case failure: HttpStatusException if failure.statusCode == 404 => readBoardsInstead(ctx, matchId, failure)
          case error                                                     => ZIO.fail(error)
        },
        dailyMatch => processDailyMatch(ctx, matchId, dailyMatch) *> ctx.matchesProcessed.update(_ + 1)
      )
    }

  /** Resolves a fetched daily match's team clubs, then builds and persists its board rows. Marks the match
    * Unidentified if the target club is not found in either team (data saved, BFS skipped).
    */
  private def processDailyMatch(
    ctx: ProcessingContext,
    matchId: ClubMatchId,
    dailyMatch: ApiDailyMatch
  ): RIO[ProgressDisplay & PostgresClient, Unit] =
    for {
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

      // Skip the board API calls and row rebuild if the stored rows are up to date
      expectedBoards = HistoryBoardBuilder.computeExpectedBoards(dailyMatch)
      _              <- warnAbortedGames(matchId, dailyMatch)
      existingBoards <- ClubMatchBoard.selectMatch(matchId)
      existingGames  <- ClubMatchGame.selectMatch(matchId)
      _              <- warnLostResults(matchId, HistoryBoardBuilder.boardsLosingAResult(expectedBoards, existingGames))
      boardSkip = HistoryBoardBuilder.boardsUpToDate(expectedBoards, existingBoards, existingGames)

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
            boardAndGames <- buildBoardAndGameRows(ctx, matchId, dailyMatch, weAreTeam1, existingBoards, existingGames)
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
    } yield ()

  /** Warns of results the rebuild is about to drop. Seen only if a match page lags its boards, whose results are stored
    * while it fails; whether it can is unknown (#685).
    */
  private def warnLostResults(matchId: ClubMatchId, boards: List[Short]): UIO[Unit] =
    ZIO.whenDiscard(boards.nonEmpty) {
      ZIO.logWarning(
        s"    Match $matchId: its page shows no result for a game stored as finished on ${boardList(boards)}; the " +
          "result is dropped until the page has it"
      )
    }

  // === Boards in Place of a Failing Match Page ===

  private final case class BoardPage(board: Short, page: ApiMatchBoard, sides: HistoryBoardBuilder.BoardSides)

  /** Takes a match's new results from its boards, which still answer while its page returns an internal-error 404
    * (docs/chess-com-api.md, "A match page can fail while its boards answer"). The match stays queued, its `club_match`
    * row as it was, since only the page gives its status, end and team scores. Fails, for the match to count as failed,
    * with `pageError` if no boards are stored; if another run read the page meanwhile, whose rows then stay; or, having
    * saved the rest, if any board could not be read.
    */
  private def readBoardsInstead(
    ctx: ProcessingContext,
    matchId: ClubMatchId,
    pageError: HttpStatusException
  ): RIO[PostgresClient, Unit] =
    for {
      // Read before the boards, so that `saveBoardPages` sees any read of the match page that lands after them.
      seenFetchedAtOption <- ClubMatch.selectId(matchId).map(_.map(_.fetchedAt))
      boards              <- ClubMatchBoard.selectMatch(matchId)
      _                   <- ZIO.whenDiscard(boards.isEmpty)(ZIO.fail(pageError))
      games               <- ClubMatchGame.selectMatch(matchId)
      incomplete = boards.filter(b => games.count(g => g.board == b.board && g.isComplete) < 2).sortBy(_.board)
      names <- PlayerName
        .selectPlayers(incomplete.flatMap(b => b.team1PlayerIdOption ++ b.team2PlayerIdOption).distinct)
      (unread, pages) <- ZIO.foreachPar(incomplete)(readBoardPage(ctx, _, names).either).map(_.partitionMap(identity))
      saved <-
        if (pages.isEmpty) { ZIO.succeed(true) }
        else { saveBoardPages(matchId, seenFetchedAtOption, pages) }
      _ <- ZIO.whenDiscard(!saved) {
        ZIO.fail(
          Exception(s"${pageError.safeMessage}; another run read it while we read its boards, so theirs was kept")
        )
      }
      outcome =
        if (incomplete.isEmpty) { "every game's result is already stored" }
        else if (pages.isEmpty) { "read none of its boards" }
        else { s"read ${boardList(pages.map(_.board))} instead" }
      _ <- ZIO.whenDiscard(unread.nonEmpty) {
        ZIO.fail(Exception(s"${pageError.safeMessage}; $outcome, but could not read ${unread.mkString(", ")}"))
      }
      _ <- HistoryPendingMatch.updateStatus(ctx.clubId, matchId, isLive = false, PendingMatchStatus.BoardsRead)
      _ <- ctx.matchesReadFromBoards.update(_ + 1)
      _ <- ZIO.logInfo(s"    Match $matchId: ${pageError.safeMessage}; $outcome; its page is tried again next run")
    } yield ()

  /** Fetches one board's page and places its players, or fails with the board and why it can't be read. */
  private def readBoardPage(
    ctx: ProcessingContext,
    stored: ClubMatchBoard,
    names: List[PlayerName]
  ): IO[String, BoardPage] =
    for {
      page <- ctx.client.get[ApiMatchBoard](ApiMatchBoard.dailyUrl(stored.matchId, stored.board))
        .mapError(error => s"board ${stored.board} (${error.safeMessage})")
      sides <- ZIO.fromOption(HistoryBoardBuilder.sidesOf(stored, names, page))
        .orElseFail(s"board ${stored.board} (can't tell its players ${page.usernames.mkString(" and ")} apart)")
    } yield BoardPage(stored.board, page, sides)

  /** Merges `pages` into the rows as they are now, or returns false if the match page has been read since
    * `seenFetchedAtOption`, by another club's run, and leaves its rows alone.
    */
  private def saveBoardPages(
    matchId: ClubMatchId,
    seenFetchedAtOption: Option[Instant],
    pages: List[BoardPage]
  ): RIO[PostgresClient, Boolean] =
    for {
      mergedOption <- withTransaction {
        ClubMatch.selectFetchedAtForUpdate(matchId).flatMap { fetchedAtOption =>
          if (fetchedAtOption != seenFetchedAtOption) { ZIO.none }
          else { mergeBoardPages(matchId, pages).asSome }
        }
      }
      unexplained = mergedOption.toList.flatten.filterNot(_.scoreExplained).map(_.board.board)
      _ <- ZIO.whenDiscard(unexplained.nonEmpty) {
        ZIO.logWarning(
          s"    Match $matchId: the score of ${boardList(unexplained)} doesn't fit its games and known fair-play " +
            "removals; kept the removals as stored"
        )
      }
    } yield mergedOption.isDefined

  private def mergeBoardPages(
    matchId: ClubMatchId,
    pages: List[BoardPage]
  ): RIO[PostgresClient, List[HistoryBoardBuilder.MergedBoard]] =
    for {
      boards <- ClubMatchBoard.selectMatch(matchId)
      games  <- ClubMatchGame.selectMatch(matchId)
      merged = for {
        read   <- pages
        stored <- boards.find(_.board == read.board)
      } yield HistoryBoardBuilder.mergeBoardPage(stored, games, read.page, read.sides)
      _ <- ZIO.foreachDiscard(merged.map(_.board)) { board =>
        ClubMatchBoard.updateResult(board) *> ClubMatchGame.deleteBoard(matchId, board.board)
      }
      _ <- ClubMatchGame.insertBatch(merged.flatMap(_.games))
    } yield merged

  /** Fetches a live match and resolves its players for BFS expansion. No board rows are persisted for live matches. */
  private def processLiveMatch(
    ctx: ProcessingContext,
    matchId: ClubMatchId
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

      expectedBoards = HistoryBoardBuilder.computeExpectedBoards(dailyMatch)
      _              <- warnAbortedGames(matchId, dailyMatch)
      existingBoards <- ClubMatchBoard.selectMatch(matchId)
      existingGames  <- ClubMatchGame.selectMatch(matchId)
      boardSkip = HistoryBoardBuilder.boardsUpToDate(expectedBoards, existingBoards, existingGames)

      _ <-
        if (boardSkip) {
          ClubMatch.upsert(clubMatch)
        } else {
          for {
            boardAndGames <- buildBoardAndGameRows(ctx, matchId, dailyMatch, weAreTeam1, existingBoards, existingGames)
            (boardRows, gameRowLists) = boardAndGames.unzip
            gameRows                  = gameRowLists.flatten
            // No marker while a finished game lacks its end date, so the next refresh asks for its board again.
            markerOption = newBodyHash.filterNot(_ => gameRows.exists(_.isUndated))
            _ <- withTransaction {
              for {
                _ <- ClubMatch.upsert(clubMatch.copy(processedBodyHash = markerOption))
                _ <- ClubMatchBoard.deleteMatch(matchId)
                _ <- ClubMatchBoard.insertBatch(boardRows)
                _ <- ClubMatchGame.insertBatch(gameRows)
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
            p.board.path.segments.last.toShort
        }.distinct.sorted.toList
    }
    ZIO.whenDiscard(boards.nonEmpty) {
      ZIO.logWarning(
        s"Match $matchId: a game on ${boardList(boards)} reads aborted, so it scores 0-0 as a double forfeit; " +
          "check the result and the match score on Chess.com"
      )
    }
  }

  // === Board Row Construction ===

  /** Constructs ClubMatchBoard and ClubMatchGame rows by resolving player IDs, normalising game outcomes, and
    * optionally fetching board-level API data for game IDs, times, and ratings. Players that can't be resolved are
    * recorded in `unresolved_board_player` and the board row gets a None player ID. What this run can't learn is
    * kept from the stored rows: a player's ID from `existingBoards`, a finished game's details from `existingGames`.
    */
  private def buildBoardAndGameRows(
    ctx: ProcessingContext,
    matchId: ClubMatchId,
    dailyMatch: ApiDailyMatch,
    weAreTeam1: Option[Boolean],
    existingBoards: List[ClubMatchBoard],
    existingGames: List[ClubMatchGame]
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

            // The page can still hold a renamed player's old name, which an earlier run's retry has traced to them.
            stored = existingBoards.find(_.board == boardNum)
            t1PidOption <- resolvePlayerId(ctx, t1Username, isOurTeam = weAreTeam1.contains(true))
              .map(_.orElse(stored.flatMap(_.team1PlayerIdOption)))
            t2PidOption <- resolvePlayerId(ctx, t2Username, isOurTeam = weAreTeam1.contains(false))
              .map(_.orElse(stored.flatMap(_.team2PlayerIdOption)))
            _ <- trackUnresolvedBoardPlayer(matchId, boardNum, isTeam1 = true, t1Username, t1PidOption)
            _ <- trackUnresolvedBoardPlayer(matchId, boardNum, isTeam1 = false, t2Username, t2PidOption)

            // A board that can't be fetched keeps only the details stored for it earlier.
            boardData <- ctx.client.get[ApiMatchBoard](ApiMatchBoard.dailyUrl(matchId, boardNum))
              .option
          } yield {
            val g1 = HistoryBoardBuilder.normaliseGameOutcome(
              whiteResult = t1Player.playedAsWhite,
              blackResult = t2Player.playedAsBlack,
              whiteTeamIsTeam1 = true
            )
            val g2 = HistoryBoardBuilder.normaliseGameOutcome(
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

            val game1Data = boardData.flatMap(_.gameBetween(white = t1Username, black = t2Username))
            val game2Data = boardData.flatMap(_.gameBetween(white = t2Username, black = t1Username))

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
            ).flatten.map(_.orStoredDetails(existingGames))

            (board, games)
          }
        }
    }

  private def boardList(boards: List[Short]): String =
    if (boards.size == 1) { s"board ${boards.mkString}" }
    else { s"boards ${boards.mkString(", ")}" }

  // === Player Resolution ===

  /** Resolves a username to a PlayerId, checking the in-memory cache first and otherwise discovering the player via the
    * API. A player on our team was a member, so one the run did not start from has their match list crawled, once,
    * whichever team they were first met on. Returns None for a player it cannot resolve, such as one renamed away,
    * whom the next run's retry looks for on a daily match's board.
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
    OncePerKey(ctx.discoveryCache, key)(doDiscoverPlayer(ctx, username, key))

  private def doDiscoverPlayer(
    ctx: ProcessingContext,
    username: Username,
    key: String
  ): RIO[ProgressDisplay & PostgresClient, Option[DiscoveredPlayer]] = {
    val work = for {
      // No rename recovery: a daily board whose name is reported missing is left to the next run's retry, which reads
      // who played it from the board rather than guessing from our records; a live match stores no boards (#634).
      apiPlayer <- ctx.client.getUncached[ApiPlayer](ApiPlayer.getUrl(username))
      isNew     <- withTransaction(PlayerUpdater.reconcile(apiPlayer))
      _         <- ctx.knownPlayers.update(_ + (key -> apiPlayer.playerId))
      _         <- ZIO.whenDiscard(isNew)(ctx.playersDiscovered.update(_ + 1))
    } yield Some(DiscoveredPlayer(apiPlayer.playerId, apiPlayer.username))

    // On a failure: log once, count once, and answer None, so fibers awaiting the same player get None rather than
    // an exception. Log uses the input `username` since a failure here means we couldn't even authenticate it.
    work.catchAll { error =>
      for {
        _ <- ctx.playersFailed.update(_ + 1)
        _ <- ZIO.logWarning(s"    Cannot resolve player $username: ${error.safeMessage}")
      } yield None
    }
  }

  // === Caching ===

  /** Caches the resolved value, not `FetchResult[ApiDailyMatch]`: neither consumer below ever branches on the
    * fetch's shape (both want "fail loudly on absence"), and `FetchResult`'s `Unchanged` variants carry an
    * unmemoised `Task[T]` — caching that instead of the decoded value would make every waiter re-run the DB-read-
    * and-decode independently rather than once. `client.get` already forces it exactly once, here.
    */
  private def fetchMatch(ctx: ProcessingContext, matchId: ClubMatchId): Task[ApiDailyMatch] =
    OncePerKey(ctx.matchCache, matchId)(ctx.client.get[ApiDailyMatch](ApiDailyMatch.getUrl(matchId)))

  private def fetchLiveMatch(ctx: ProcessingContext, matchId: ClubMatchId): Task[ApiLiveMatch] =
    OncePerKey(ctx.liveMatchCache, matchId)(ctx.client.get[ApiLiveMatch](ApiLiveMatch.getUrl(matchId)))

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
        OncePerKey(ctx.clubCache, slug.value)(ClubSlugRenameResolver.resolveOrFetch(ctx.client, slug))
    }

  // === Stats ===

  def readStats(ctx: ProcessingContext): UIO[RunStats] =
    for {
      matchesProcessed           <- ctx.matchesProcessed.get
      matchesFailed              <- ctx.matchesFailed.get
      matchesReadFromBoards      <- ctx.matchesReadFromBoards.get
      matchesAborted             <- ctx.matchesAborted.get
      matchesUnidentified        <- ctx.matchesUnidentified.get
      matchesBoardsUpdated       <- ctx.matchesBoardsUpdated.get
      playersDiscovered          <- ctx.playersDiscovered.get
      playersKnown               <- ctx.playersKnown.get
      playersFailed              <- ctx.playersFailed.get
      waveCount                  <- ctx.wavesStarted.get
      refreshMatchUnchanged      <- ctx.refreshMatchUnchanged.get
      seedClubMatchesUnchanged   <- ctx.seedClubMatchesUnchanged.get
      seedPlayerMatchesUnchanged <- ctx.seedPlayerMatchesUnchanged.get
    } yield RunStats(
      matchesProcessed = matchesProcessed,
      matchesFailed = matchesFailed,
      matchesReadFromBoards = matchesReadFromBoards,
      matchesAborted = matchesAborted,
      matchesUnidentified = matchesUnidentified,
      matchesBoardsUpdated = matchesBoardsUpdated,
      playersDiscovered = playersDiscovered,
      playersKnown = playersKnown,
      playersFailed = playersFailed,
      waveCount = waveCount,
      refreshMatchUnchanged = refreshMatchUnchanged,
      seedClubMatchesUnchanged = seedClubMatchesUnchanged,
      seedPlayerMatchesUnchanged = seedPlayerMatchesUnchanged
    )
}
