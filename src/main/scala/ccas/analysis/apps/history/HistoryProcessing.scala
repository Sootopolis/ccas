package ccas.analysis.apps.history

import java.time.{Duration as JDuration, Instant}

import zio.{Clock, IO, Ref, RIO, Task, UIO, ZIO}
import zio.http.URL

import HistoryUtils.*

import ccas.analysis.apps.{ClubSlugRenameResolver, PlayerUpdater}
import ccas.analysis.tables.*
import ccas.api.clubmatch.{ApiDailyMatch, ApiMatchBoard}
import ccas.api.clubmatch.ApiDailyMatch.*
import ccas.api.misc.enums.ClubMatchStatus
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
                for {
                  _ <- ZIO.logInfo(s"  Querying match lists for ${newPlayers.size} discovered players...")
                  // By the names they hold now: the one on a match page can have passed to someone else.
                  names    <- PlayerName.selectCurrentNames(newPlayers)
                  progress <- Ref.make(MemberSeedResult.empty)
                  seed <- HistorySeeding.seedFromMemberMatches(
                    client = ctx.client,
                    clubId = ctx.clubId,
                    clubSlug = ctx.clubSlug,
                    memberIds = newPlayers,
                    queriedIds = Set.empty,
                    memberNames = names,
                    excludeMatchIds = excludeMatchIds,
                    progress = progress
                  )
                  _ <- ZIO.logInfo(
                    s"  Their match lists: ${seed.seeded} new IDs (queried: ${seed.queried}, " +
                      s"no current name: ${seed.skipped}, failed: ${seed.failed})"
                  )
                } yield ()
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
        _ <- processMatch(ctx, pm.matchId).catchAll {
          case _: ReportedNotFound =>
            // One not stored (an orphan ref from a /matches list) only loses its pending entry, and a list that still
            // names it queues it again next run. Orphan-skip-table handling is out of scope (covered by #3 option 2).
            withTransaction(markMissing(pm.matchId) <* HistoryPendingMatch.delete(ctx.clubId, pm.matchId))
              .flatMap(reportMissing(ctx, s"Match ${pm.matchId}", _))
          case error =>
            for {
              _ <- ctx.matchesFailed.update(_ + 1)
              _ <- HistoryPendingMatch.updateStatus(ctx.clubId, pm.matchId, PendingMatchStatus.ApiError)
              _ <- ZIO.logWarning(s"    Match ${pm.matchId}: ${error.safeMessage}")
            } yield ()
        }
        n <- counter.updateAndGet(_ + 1)
        _ <- bar.print(n, waveTotal.toInt, s"    Processing matches: $n/$waveTotal")
      } yield ()
    }.withParallelism(ApiConcurrency.fiberCap(ctx.client))

  /** Marks a match Chess.com reports missing as aborted, or returns true if it is kept for the results stored. It then
    * counts as read now, so that a refresh doesn't ask for it again each time.
    */
  private def markMissing(matchId: ClubMatchId): RIO[PostgresClient, Boolean] =
    for {
      at        <- Clock.instant
      _         <- ClubMatch.markAborted(matchId, at)
      rowOption <- ClubMatch.selectId(matchId)
      kept = rowOption.exists(_.status != ClubMatchStatus.Aborted)
      _ <- ZIO.whenDiscard(kept)(ClubMatch.updateFetchedAt(matchId, at))
    } yield kept

  private def reportMissing(ctx: ProcessingContext, subject: String, kept: Boolean): UIO[Unit] =
    if (kept) { ZIO.logWarning(s"    $subject: reported not found; kept as finished, with the results stored") }
    else { ctx.matchesAborted.update(_ + 1) *> ZIO.logWarning(s"    $subject: aborted (reported not found)") }

  private def processMatch(
    ctx: ProcessingContext,
    matchId: ClubMatchId
  ): RIO[ProgressDisplay & PostgresClient, Unit] =
    fetchMatch(ctx, matchId).foldZIO(
      {
        case missing: ReportedNotFound                                 => ZIO.fail(missing)
        case failure: HttpStatusException if failure.statusCode == 404 => readBoardsInstead(ctx, matchId, failure)
        case error                                                     => ZIO.fail(error)
      },
      dailyMatch => processDailyMatch(ctx, matchId, dailyMatch) *> ctx.matchesProcessed.update(_ + 1)
    )

  /** Saves a fetched daily match and takes it off the queue, or marks it Unidentified there if the target club is in
    * neither team (data saved, BFS skipped).
    */
  private def processDailyMatch(
    ctx: ProcessingContext,
    matchId: ClubMatchId,
    dailyMatch: ApiDailyMatch
  ): RIO[ProgressDisplay & PostgresClient, Unit] =
    for {
      identified <- saveMatchPage(ctx, matchId, dailyMatch, bodyHashOption = None) { identified =>
        if (identified) { HistoryPendingMatch.delete(ctx.clubId, matchId) }
        else { HistoryPendingMatch.updateStatus(ctx.clubId, matchId, PendingMatchStatus.Unidentified) }
      }
      _ <- ZIO.whenDiscard(!identified) {
        ctx.matchesUnidentified.update(_ + 1) *>
          ZIO.logWarning(s"    Match $matchId: club ${ctx.clubId} not found in either team (data saved, BFS skipped)")
      }
    } yield ()

  /** Stores a match from its page, requesting only the boards whose own page has something to add. Returns whether the
    * target club is one of its teams, which `alsoSave` is told too, to write in the same transaction.
    *
    * `bodyHashOption` becomes the match's `processedBodyHash`, unless a board still has something to add: then none is
    * stored, so that the next refresh asks for that board again though the match page hasn't changed.
    */
  private def saveMatchPage(
    ctx: ProcessingContext,
    matchId: ClubMatchId,
    dailyMatch: ApiDailyMatch,
    bodyHashOption: Option[String]
  )(alsoSave: Boolean => RIO[PostgresClient, Any]): RIO[ProgressDisplay & PostgresClient, Boolean] =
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
      clubMatch =
        HistoryBoardBuilder.buildClubMatchRow(matchId, dailyMatch, team1ClubIdOption, team2ClubIdOption, fetchedAt)

      // Determine our team position from resolved IDs
      weAreTeam1Option =
        if (team1ClubIdOption.contains(ctx.clubId)) { Some(true) }
        else { Option.when(team2ClubIdOption.contains(ctx.clubId))(false) }

      expected <- ZIO.fromEither(HistoryBoardBuilder.computeExpectedBoards(dailyMatch))
        .mapError(boards => Exception(s"the match page has only one team's player on ${boardList(boards)}"))
      _      <- warnAbortedGames(matchId, dailyMatch)
      stored <- selectRows(matchId)
      _      <- warnKeptResults(matchId, expected.filter(_.lags(stored.games)).map(_.number))
      fromPage  = HistoryBoardBuilder.mergeMatchPage(matchId, expected, stored, reads = Map.empty)
      toRequest = fromPage.boardsToRequest
      upToDate  = fromPage == stored && toRequest.isEmpty
      reads <-
        if (upToDate) { ZIO.succeed(Map.empty) }
        else { readBoards(ctx, matchId, expected, stored, toRequest, weAreTeam1Option) }

      changed <- withTransaction {
        for {
          // First, as it locks the match: another run saving its boards has then finished, or waits for this one.
          _ <- ClubMatch.upsert(clubMatch.copy(processedBodyHash = bodyHashOption.filter(_ => upToDate)))
          // A stored board lacking a player is read again too: a retry may have found them since.
          current <-
            if (upToDate && !stored.lacksAPlayer) { ZIO.succeed(stored) }
            else { selectRows(matchId) }
          rows = HistoryBoardBuilder.mergeMatchPage(matchId, expected, current, reads)
          _ <- saveRows(matchId, current, rows)
          _ <- recordUnresolvedPlayers(expected, rows, fetchedAt)
          _ <- ZIO.whenDiscard(!upToDate && bodyHashOption.isDefined && rows.boardsToRequest.isEmpty) {
            ClubMatch.upsert(clubMatch.copy(processedBodyHash = bodyHashOption))
          }
          _ <- alsoSave(weAreTeam1Option.isDefined)
        } yield rows != current
      }
      _ <- ZIO.whenDiscard(changed)(ctx.matchesBoardsUpdated.update(_ + 1))
    } yield weAreTeam1Option.isDefined

  private def selectRows(matchId: ClubMatchId): RIO[PostgresClient, HistoryBoardBuilder.MatchRows] =
    for {
      boards <- ClubMatchBoard.selectMatch(matchId)
      games  <- ClubMatchGame.selectMatch(matchId)
    } yield HistoryBoardBuilder.MatchRows(boards.toSet, games.toSet)

  /** Turns the match's `current` rows into `merged`, writing only the boards that differ. */
  private def saveRows(
    matchId: ClubMatchId,
    current: HistoryBoardBuilder.MatchRows,
    merged: HistoryBoardBuilder.MatchRows
  ): RIO[PostgresClient, Unit] = {
    val differing = merged.boardsDifferingFrom(current)
    ZIO.whenDiscard(differing.nonEmpty) {
      for {
        _ <- ClubMatchBoard.deleteBoards(matchId, differing)
        _ <- ClubMatchBoard.insertBatch(merged.boards.filter(row => differing(row.board)))
        _ <- ClubMatchGame.insertBatch(merged.games.filter(row => differing(row.board)))
      } yield ()
    }
  }

  /** Warns of stored results the match page doesn't show: the page lags its boards, whose results are stored while it
    * fails, or another run has stored a newer page since this one was read. Whether a page can lag is unknown (#685).
    */
  private def warnKeptResults(matchId: ClubMatchId, boards: List[Short]): UIO[Unit] =
    ZIO.whenDiscard(boards.nonEmpty) {
      ZIO.logWarning(
        s"    Match $matchId: its page shows no result for a game stored as finished on ${boardList(boards)}; kept " +
          "the stored result"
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
        else if (pages.size == 1) { "read 1 board instead" }
        else { s"read ${pages.size} boards instead" }
      _ <- ZIO.whenDiscard(unread.nonEmpty) {
        ZIO.fail(Exception(s"${pageError.safeMessage}; $outcome, but could not read ${unread.mkString(", ")}"))
      }
      _ <- HistoryPendingMatch.updateStatus(ctx.clubId, matchId, PendingMatchStatus.BoardsRead)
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
      page <- requestBoard(ctx, stored.matchId, stored.board)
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

  // === Settled Match Refresh ===

  /** Refreshes settled matches by re-fetching from the API — no pending table involvement. A match is settled when it is
    * finished and its `fetchedAt` is at least `StaleWindowDays` (90) past `endTime`; non-finished and recently finished
    * matches are always handled by stale seeding in Phase 2 instead. One this run has already read, such as one queued
    * to date a result, is left out by `runStartedAt`. Uses cursor-based pagination (`ORDER BY match_id`)
    * so each match is attempted at most once per run; failed matches keep their old `fetchedAt` and are retried on the
    * next `--refresh` invocation.
    */
  def refreshSettledMatches(
    ctx: ProcessingContext,
    minAgeHours: Int,
    runStartedAt: Instant
  ): RIO[ProgressDisplay & PostgresClient, Int] =
    for {
      now <- Clock.instant
      cutoffTime =
        if (minAgeHours <= 0) { runStartedAt }
        else { List(runStartedAt, now.minus(JDuration.ofHours(minAgeHours.toLong))).min }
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
              // No transaction needed here, as the refresh path has no pending-table row to delete.
              case _: ReportedNotFound =>
                markMissing(matchId).flatMap(reportMissing(ctx, s"Refresh $matchId", _))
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
    * matches `club_match.processedBodyHash`, the marker `saveMatchPage` sets in the same transaction
    * as the write it guards; any mismatch (including no marker at all) forces a real reprocess. A hash rather than
    * the client cache's `body_id`: application data should stay meaningful even if every cache row is gone.
    */
  private[history] def refreshSingleMatch(
    ctx: ProcessingContext,
    matchId: ClubMatchId
  ): RIO[ProgressDisplay & PostgresClient, Unit] = {
    def save(dailyMatch: ApiDailyMatch, bodyHashOption: Option[String]) =
      saveMatchPage(ctx, matchId, dailyMatch, bodyHashOption)(_ => ZIO.unit).unit
    ctx.client.getResult[ApiDailyMatch](ApiDailyMatch.getUrl(matchId)).flatMap {
      _.foldPresentZIO(
        unchanged =>
          (ClubMatch.selectProcessedBodyHash(matchId) <&> ApiResponseBody.hashById(unchanged.bodyId)).flatMap {
            case (Some(marker), Some(hash)) if marker == hash =>
              ctx.refreshMatchUnchanged.update(_ + 1) *>
                Clock.instant.flatMap(ClubMatch.updateFetchedAt(matchId, _)).unit
            case (_, hash) =>
              unchanged.getValue.flatMap(save(_, hash))
          },
        changed =>
          changed.bodyIdOption
            .fold[RIO[PostgresClient, Option[String]]](ZIO.none)(ApiResponseBody.hashById)
            .flatMap(hash => save(changed.value, hash))
      )
    }
  }

  /** Warns of the boards where a game reads aborted, whether or not their rows change. Seen only in live
    * tournaments so far, so a first one in a match is worth checking against Chess.com (docs/chess-com-api.md).
    */
  private def warnAbortedGames(matchId: ClubMatchId, dailyMatch: ApiDailyMatch): UIO[Unit] = {
    val boards = (dailyMatch.teams.team1.players ++ dailyMatch.teams.team2.players).collect {
      case p: MatchPlayerStarted if List(p.playedAsWhite, p.playedAsBlack).exists(_.exists(!_.scored)) =>
        p.board.path.segments.last.toShort
    }.distinct.sorted.toList
    ZIO.whenDiscard(boards.nonEmpty) {
      ZIO.logWarning(
        s"Match $matchId: a game on ${boardList(boards)} reads aborted, so it scores 0-0 as a double forfeit; " +
          "check the result and the match score on Chess.com"
      )
    }
  }

  // === Boards ===

  /** What the match page and the `stored` rows lack: the players no row names, and the pages of the boards in
    * `toRequest`. A board that can't be read is left as the page and the stored rows have it.
    */
  private def readBoards(
    ctx: ProcessingContext,
    matchId: ClubMatchId,
    expected: List[HistoryBoardBuilder.ExpectedBoard],
    stored: HistoryBoardBuilder.MatchRows,
    toRequest: Set[Short],
    weAreTeam1Option: Option[Boolean]
  ): RIO[ProgressDisplay & PostgresClient, Map[Short, HistoryBoardBuilder.BoardRead]] =
    ZIO.foreachPar(expected) { board =>
      val storedOption = stored.boards.find(_.board == board.number)
      def playerId(isTeam1: Boolean, username: Username, storedIdOption: Option[PlayerId]) =
        resolvePlayerId(ctx, storedIdOption, username, isOurTeam = weAreTeam1Option.contains(isTeam1))
      for {
        team1IdOption <- playerId(isTeam1 = true, board.sides.team1, storedOption.flatMap(_.team1PlayerIdOption))
        team2IdOption <- playerId(isTeam1 = false, board.sides.team2, storedOption.flatMap(_.team2PlayerIdOption))
        pageOption <-
          if (toRequest(board.number)) { requestBoard(ctx, matchId, board.number).option }
          else { ZIO.none }
      } yield board.number -> HistoryBoardBuilder.BoardRead(team1IdOption, team2IdOption, pageOption)
    }.map(_.toMap)

  private def requestBoard(ctx: ProcessingContext, matchId: ClubMatchId, board: Short): Task[ApiMatchBoard] =
    ctx.boardsRequested.update(_ + 1) *> ctx.client.get[ApiMatchBoard](ApiMatchBoard.dailyUrl(matchId, board))

  private def boardList(boards: List[Short]): String =
    if (boards.size == 1) { s"board ${boards.mkString}" }
    else { s"boards ${boards.mkString(", ")}" }

  // === Player Resolution ===

  /** Who plays one side of a board: the player stored there or, with none stored, whoever answers to `username`, by the
    * in-memory cache or else the API. A player on our team was a member, so one the run did not start from has their
    * match list crawled, once, whichever team they were first met on. Returns None for a player it cannot resolve, such
    * as one renamed away, whom the next run's retry looks for on a daily match's board.
    */
  private[history] def resolvePlayerId(
    ctx: ProcessingContext,
    storedIdOption: Option[PlayerId],
    username: Username,
    isOurTeam: Boolean
  ): RIO[ProgressDisplay & PostgresClient, Option[PlayerId]] = {
    val key = username.value
    for {
      knownOption <- ctx.knownPlayers.get.map(known => storedIdOption.orElse(known.get(key)))
      playerIdOption <- knownOption match {
        case Some(_) => ctx.playersKnown.update(_ + 1).as(knownOption)
        case None    => discoverPlayer(ctx, username, key)
      }
      _ <- ZIO.whenDiscard(isOurTeam)(ZIO.foreachDiscard(playerIdOption)(crawlOnce(ctx, _)))
    } yield playerIdOption
  }

  /** Queues the player's match list to be crawled after this wave, unless the run started from them, an earlier run
    * queried it, or it is queued already.
    */
  private def crawlOnce(ctx: ProcessingContext, playerId: PlayerId): UIO[Unit] =
    ZIO.whenZIODiscard(ctx.crawledPlayers.modify(crawled => (!crawled(playerId), crawled + playerId))) {
      ctx.newPlayers.update(_ + playerId)
    }

  /** Gates the full discovery flow (API fetch + DB insert) behind a Promise so that concurrent fibers resolving the
    * same unknown player share a single API call and a single DB insert.
    */
  private def discoverPlayer(
    ctx: ProcessingContext,
    username: Username,
    key: String
  ): RIO[ProgressDisplay & PostgresClient, Option[PlayerId]] =
    OncePerKey(ctx.discoveryCache, key)(doDiscoverPlayer(ctx, username, key))

  private def doDiscoverPlayer(
    ctx: ProcessingContext,
    username: Username,
    key: String
  ): RIO[ProgressDisplay & PostgresClient, Option[PlayerId]] = {
    val work = for {
      // No rename recovery: a daily board whose name is reported missing is left to the next run's retry, which reads
      // who played it from the board rather than guessing from our records (#634).
      apiPlayer <- ctx.client.getUncached[ApiPlayer](ApiPlayer.getUrl(username))
      isNew     <- withTransaction(PlayerUpdater.reconcile(apiPlayer))
      _         <- ctx.knownPlayers.update(_ + (key -> apiPlayer.playerId))
      _         <- ZIO.whenDiscard(isNew)(ctx.playersDiscovered.update(_ + 1))
    } yield Some(apiPlayer.playerId)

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

  /** Caches the resolved value, not `FetchResult[ApiDailyMatch]`: `processMatch` never branches on the
    * fetch's shape (it wants "fail loudly on absence"), and `FetchResult`'s `Unchanged` variants carry an
    * unmemoised `Task[T]` — caching that instead of the decoded value would make every waiter re-run the DB-read-
    * and-decode independently rather than once. `client.get` already forces it exactly once, here.
    */
  private def fetchMatch(ctx: ProcessingContext, matchId: ClubMatchId): Task[ApiDailyMatch] =
    OncePerKey(ctx.matchCache, matchId)(ctx.client.get[ApiDailyMatch](ApiDailyMatch.getUrl(matchId)))

  // === Helpers ===

  /** Records in `unresolved_board_player` each side of a match's `rows` that holds no player, by its name on the match
    * page. It goes with the rows' transaction, since the retry drops an entry even if its board isn't stored yet.
    */
  private def recordUnresolvedPlayers(
    expected: List[HistoryBoardBuilder.ExpectedBoard],
    rows: HistoryBoardBuilder.MatchRows,
    at: Instant
  ): RIO[PostgresClient, Unit] = {
    val sidesByBoard = expected.map(board => board.number -> board.sides).toMap
    ZIO.foreachDiscard(rows.boards) { row =>
      ZIO.foreachDiscard(sidesByBoard.get(row.board)) { sides =>
        ZIO.whenDiscard(row.team1PlayerIdOption.isEmpty) {
          UnresolvedBoardPlayer.insert(row.matchId, row.board, isTeam1 = true, sides.team1, at)
        } *> ZIO.whenDiscard(row.team2PlayerIdOption.isEmpty) {
          UnresolvedBoardPlayer.insert(row.matchId, row.board, isTeam1 = false, sides.team2, at)
        }
      }
    }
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
      matchesProcessed      <- ctx.matchesProcessed.get
      matchesFailed         <- ctx.matchesFailed.get
      matchesReadFromBoards <- ctx.matchesReadFromBoards.get
      matchesAborted        <- ctx.matchesAborted.get
      matchesUnidentified   <- ctx.matchesUnidentified.get
      matchesBoardsUpdated  <- ctx.matchesBoardsUpdated.get
      boardsRequested       <- ctx.boardsRequested.get
      playersDiscovered     <- ctx.playersDiscovered.get
      playersKnown          <- ctx.playersKnown.get
      playersFailed         <- ctx.playersFailed.get
      waveCount             <- ctx.wavesStarted.get
      refreshMatchUnchanged <- ctx.refreshMatchUnchanged.get
    } yield RunStats(
      matchesProcessed = matchesProcessed,
      matchesFailed = matchesFailed,
      matchesReadFromBoards = matchesReadFromBoards,
      matchesAborted = matchesAborted,
      matchesUnidentified = matchesUnidentified,
      matchesBoardsUpdated = matchesBoardsUpdated,
      boardsRequested = boardsRequested,
      playersDiscovered = playersDiscovered,
      playersKnown = playersKnown,
      playersFailed = playersFailed,
      waveCount = waveCount,
      refreshMatchUnchanged = refreshMatchUnchanged
    )
}
