package ccas.analysis.apps.history

import java.time.{Duration, Instant, LocalDateTime, ZoneOffset}

import zio.{LogLevel, Ref, ZEnvironment}
import zio.http.*
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault, ZTestLogger}

import ccas.analysis.apps.history.HistoryUtils.ProcessingContext
import ccas.analysis.tables.*
import ccas.api.clubmatch.ApiDailyMatch
import ccas.api.misc.enums.{BoardGameWinner, ClubMatchStatus, GameResultDetail, PlayerStatusCategory, TimeClass}
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug, PlayerId, Username}
import ccas.utils.ProgressDisplay
import ccas.utils.client.{ApiFetchFailure, TestChessComClientSupport}
import ccas.utils.json.JsonDecodingException
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient}

/** What a re-fetched match's body does to the boards already stored for it (#416). A body that can't be read must leave
  * them alone on both routes that can delete them, while a match nobody played still clears them.
  */
object TestMatchBoardsOnRefetch extends ZIOSpecDefault {

  private val t0: Instant = LocalDateTime.of(2025, 6, 1, 0, 0).toInstant(ZoneOffset.UTC)

  private val clubId       = ClubId(730)
  private val clubSlug     = ClubSlug("refetch-test-club")
  private val club         = Club(clubId, t0, clubSlug, "Refetch Test Club", None, None, None, None)
  private val opponentId   = ClubId(731)
  private val opponentSlug = ClubSlug("refetch-test-opponent")
  private val opponentClub = Club(opponentId, t0, opponentSlug, "Refetch Test Opponent", None, None, None, None)

  // `Instant.EPOCH` is no fixture's date, so comparing to it shows whether anything wrote the row.
  private val initialFetchedAt = Instant.EPOCH

  private def matchRow(matchId: ClubMatchId, processedBodyHash: Option[String]): ClubMatch =
    ClubMatch(
      matchId = matchId,
      name = s"Match $matchId",
      status = ClubMatchStatus.Finished,
      timeClass = TimeClass.Daily,
      startTime = Some(t0),
      endTime = Some(t0.plus(Duration.ofDays(7))),
      boards = 1,
      team1ClubIdOption = Some(clubId),
      team1ScoreX2 = 2,
      team2ClubIdOption = Some(opponentId),
      team2ScoreX2 = 2,
      fetchedAt = initialFetchedAt,
      processedBodyHash = processedBodyHash
    )

  private def boardRow(matchId: ClubMatchId): ClubMatchBoard =
    ClubMatchBoard(
      matchId = matchId,
      board = 1,
      team1PlayerIdOption = None,
      team1FairPlay = false,
      team2PlayerIdOption = None,
      team2FairPlay = false,
      team1ScoreX2 = 2,
      team2ScoreX2 = 2
    )

  private def seedMatch(matchId: ClubMatchId, processedBodyHash: Option[String]) =
    Club.upsert(club) *> Club.upsert(opponentClub) *> ClubMatch.upsert(matchRow(matchId, processedBodyHash)) *>
      ClubMatchBoard.insertBatch(List(boardRow(matchId)))

  private def teamBody(slug: ClubSlug, score: Int, players: String): String =
    s"""{
      "@id": "https://api.chess.com/pub/club/${slug.value}",
      "name": "${slug.value}",
      "url": "https://www.chess.com/club/${slug.value}",
      "score": $score,
      "result": "draw",
      "players": [$players],
      "fair_play_removals": []
    }"""

  private def matchBody(matchId: ClubMatchId, team1: String, team2: String): String =
    s"""{
      "@id": "https://api.chess.com/pub/match/$matchId",
      "name": "Match $matchId",
      "url": "https://www.chess.com/club/matches/$matchId",
      "start_time": ${t0.getEpochSecond},
      "end_time": ${t0.plus(Duration.ofDays(7)).getEpochSecond},
      "status": "finished",
      "boards": 1,
      "settings": {"rules": "chess", "time_class": "daily", "time_control": "1/259200", "min_required_games": 0},
      "teams": {"team1": $team1, "team2": $team2}
    }"""

  private def stats(username: String) = s"https://api.chess.com/pub/player/$username/stats"

  /** A player on board 1 who has finished both games, with these results. */
  private def boardPlayer(matchId: ClubMatchId, username: String, asWhite: String, asBlack: String) =
    s"""{
      "username": "$username",
      "stats": "${stats(username)}",
      "played_as_white": "$asWhite",
      "played_as_black": "$asBlack",
      "board": "https://api.chess.com/pub/match/$matchId/1"
    }"""

  private def bodyWithUnknownResult(matchId: ClubMatchId): String = {
    matchBody(
      matchId = matchId,
      team1 = teamBody(clubSlug, 1, boardPlayer(matchId, "first-player", "no-such-result", "win")),
      team2 = teamBody(opponentSlug, 1, boardPlayer(matchId, "second-player", "no-such-result", "win"))
    )
  }

  /** Board 1's first game aborted on both sides; its second won by team 1. */
  private def bodyWithAbortedGame(matchId: ClubMatchId): String = {
    matchBody(
      matchId = matchId,
      team1 = teamBody(clubSlug, 1, boardPlayer(matchId, "first-player", "aborted", "win")),
      team2 = teamBody(opponentSlug, 0, boardPlayer(matchId, "second-player", "checkmated", "aborted"))
    )
  }

  private def cancelledBody(matchId: ClubMatchId): String = {
    def player(username: String) = s"""{"username": "$username", "stats": "${stats(username)}"}"""
    matchBody(
      matchId = matchId,
      team1 = teamBody(clubSlug, 0, player("first-player")),
      team2 = teamBody(opponentSlug, 0, player("second-player"))
    )
  }

  private def contextServing(body: String) = {
    val routes = Routes(
      Method.GET / "pub" / "match" / long("matchId") -> handler((_: Long, _: Request) => Response.json(body))
    )
    TestChessComClientSupport.fakeClient(routes)
      .flatMap(ProcessingContext.make(_, clubId, clubSlug, Map.empty, Set.empty))
  }

  private val gameEnd = t0.plus(Duration.ofDays(3)).getEpochSecond

  /** Board 1 whose first game, `first-player` with White, still runs and is listed first; team 1 won the second. */
  private def boardWithSecondGameFinished(matchId: ClubMatchId): String = {
    def profile(username: String) = s"https://api.chess.com/pub/player/$username"
    def player(username: String, result: String) =
      s"""{"username": "$username", "rating": 1500, "result": "$result", "@id": "${profile(username)}"}"""
    def game(id: Long, white: String, black: String, end: String) =
      s"""{"white": $white, "black": $black, "url": "https://www.chess.com/game/daily/$id", "fen": "",
         "start_time": ${t0.getEpochSecond}, $end "time_control": "1/259200", "rated": true}"""
    val running = game(
      id = runningGameId(matchId),
      white = s""""${profile("first-player")}"""",
      black = s""""${profile("second-player")}"""",
      end = ""
    )
    val finished = game(
      id = finishedGameId(matchId),
      white = player("second-player", "resigned"),
      black = player("first-player", "win"),
      end = s""""end_time": $gameEnd,"""
    )
    s"""{"board_scores": {"first-player": 1, "second-player": 0}, "games": [$running, $finished]}"""
  }

  private def runningGameId(matchId: ClubMatchId)  = ClubMatchId.unwrap(matchId) * 10 + 1
  private def finishedGameId(matchId: ClubMatchId) = ClubMatchId.unwrap(matchId) * 10 + 2

  /** The match page of [[boardWithSecondGameFinished]]: team 1 won with Black, and the other game has no result. */
  private def bodyWithSecondGameFinished(matchId: ClubMatchId): String = {
    def player(username: String, result: String) =
      s"""{"username": "$username", "stats": "${stats(username)}", $result,
         "board": "https://api.chess.com/pub/match/$matchId/1"}"""
    matchBody(
      matchId = matchId,
      team1 = teamBody(clubSlug, 1, player("first-player", """"played_as_black": "win"""")),
      team2 = teamBody(opponentSlug, 0, player("second-player", """"played_as_white": "resigned""""))
    )
  }

  /** Board 1 as stored after [[bodyWithSecondGameFinished]], its finished game under `gameId` with this end. */
  private def seedSecondGameFinished(matchId: ClubMatchId, gameId: Long, endTime: Option[Long], team1ScoreX2: Short) =
    for {
      _ <- Club.upsert(club) *> Club.upsert(opponentClub) *> ClubMatch.upsert(matchRow(matchId, None))
      _ <- ClubMatchBoard.insertBatch(List(boardRow(matchId).copy(team1ScoreX2 = team1ScoreX2, team2ScoreX2 = 0)))
      _ <- ClubMatchGame.insertBatch(
        List(
          ClubMatchGame(
            matchId = matchId,
            board = 1,
            team1IsWhite = false,
            gameIdOption = Some(gameId),
            startTime = Some(t0.getEpochSecond),
            endTime = endTime,
            winner = Some(BoardGameWinner.Team1),
            detail = Some(GameResultDetail.Resigned),
            team1Rating = None,
            team2Rating = None
          )
        )
      )
    } yield ()

  /** Serves the match page above, and its board as `boardResponse`, counting the board's requests. */
  private def contextServingBoard(matchId: ClubMatchId, boardResponse: Response) =
    for {
      requests <- Ref.make(0)
      routes = Routes(
        Method.GET / "pub" / "match" / long("matchId") ->
          handler((_: Long, _: Request) => Response.json(bodyWithSecondGameFinished(matchId))),
        Method.GET / "pub" / "match" / long("matchId") / int("board") ->
          handler((_: Long, _: Int, _: Request) => requests.update(_ + 1).as(boardResponse))
      )
      client <- TestChessComClientSupport.fakeClient(routes)
      ctx    <- ProcessingContext.make(client, clubId, clubSlug, Map.empty, Set.empty)
    } yield (ctx, requests)

  private def secondGame(matchId: ClubMatchId) =
    ClubMatchGame.selectMatch(matchId).map(_.find(!_.team1IsWhite))

  private def warningsFor(matchId: ClubMatchId) =
    ZTestLogger.logOutput.map(_.filter(_.logLevel == LogLevel.Warning).map(_.message()))
      .map(_.filter(_.contains(s"Match $matchId: ")))

  private def abortedWarnings(matchId: ClubMatchId) =
    warningsFor(matchId).map(_.filter(_.contains("a game on board 1 reads aborted")))

  private def withoutProgress(env: ZEnvironment[PostgresClient]) =
    env.add[ProgressDisplay](ProgressDisplay.make(enabled = false))

  private def runWaves(ctx: ProcessingContext) =
    HistoryProcessing.processWaves(ctx, Set.empty).provideSomeEnvironment[PostgresClient](withoutProgress)

  private def runRefresh(ctx: ProcessingContext, matchId: ClubMatchId) =
    HistoryProcessing.refreshSingleMatch(ctx, matchId).provideSomeEnvironment[PostgresClient](withoutProgress)

  private def pendingRow(matchId: ClubMatchId) =
    HistoryPendingMatch(clubId = clubId, matchId = matchId)

  override def spec: Spec[Any, Throwable] = suite("a re-fetched match and the boards stored for it")(
    test("an unknown game result on a re-queued match keeps its boards and leaves it pending as ApiError") {
      val matchId = ClubMatchId(9101)
      for {
        _       <- seedMatch(matchId, None)
        _       <- HistoryPendingMatch.insertBatch(List(pendingRow(matchId)))
        ctx     <- contextServing(bodyWithUnknownResult(matchId))
        _       <- runWaves(ctx)
        boards  <- ClubMatchBoard.selectMatch(matchId)
        row     <- ClubMatch.selectId(matchId)
        pending <- HistoryPendingMatch.selectClub(clubId)
        failed  <- warningsFor(matchId)
      } yield assertTrue(
        boards == List(boardRow(matchId)),
        row.exists(_.fetchedAt == initialFetchedAt),
        pending.find(_.matchId == matchId).map(_.status).contains(PendingMatchStatus.ApiError),
        failed.exists(_.contains("played_as_white"))
      )
    },
    test("an unknown game result on a refresh keeps the match's boards, marker and fetched_at") {
      val matchId      = ClubMatchId(9102)
      val markerOption = Some("marker-from-an-earlier-body")
      for {
        _      <- seedMatch(matchId, markerOption)
        ctx    <- contextServing(bodyWithUnknownResult(matchId))
        result <- runRefresh(ctx, matchId).either
        boards <- ClubMatchBoard.selectMatch(matchId)
        row    <- ClubMatch.selectId(matchId)
      } yield assertTrue(
        result.left.exists(_.isInstanceOf[JsonDecodingException]),
        boards == List(boardRow(matchId)),
        row.exists(_.processedBodyHash == markerOption),
        row.exists(_.fetchedAt == initialFetchedAt)
      )
    },
    test("an unknown game result leaves a failure row naming the field") {
      val matchId = ClubMatchId(9103)
      for {
        _        <- seedMatch(matchId, None)
        ctx      <- contextServing(bodyWithUnknownResult(matchId))
        _        <- runRefresh(ctx, matchId).either
        failures <- ApiFetchFailure.selectRecent(Instant.EPOCH)
        ofMatch = failures.filter(_.url == ApiDailyMatch.getUrl(matchId).encode)
      } yield assertTrue(
        ofMatch.map(_.errorType) == List("JsonDecodingException"),
        ofMatch.exists(_.errorMessage.exists(_.contains("played_as_white")))
      )
    },
    test("a cancelled match's body on a refresh clears boards stored earlier and records its marker") {
      val matchId = ClubMatchId(9105)
      for {
        _      <- seedMatch(matchId, None)
        ctx    <- contextServing(cancelledBody(matchId))
        _      <- runRefresh(ctx, matchId)
        boards <- ClubMatchBoard.selectMatch(matchId)
        row    <- ClubMatch.selectId(matchId)
      } yield assertTrue(
        boards.isEmpty,
        row.exists(_.team1ScoreX2 == 0),
        row.exists(_.processedBodyHash.isDefined)
      )
    },
    test("a game aborted on both sides scores 0-0, keeps Aborted as its detail and logs a warning") {
      val matchId = ClubMatchId(9106)
      for {
        _        <- seedMatch(matchId, None)
        ctx      <- contextServing(bodyWithAbortedGame(matchId))
        _        <- runRefresh(ctx, matchId)
        boards   <- ClubMatchBoard.selectMatch(matchId)
        games    <- ClubMatchGame.selectMatch(matchId)
        warnings <- abortedWarnings(matchId)
      } yield assertTrue(
        boards.map(b => (b.team1ScoreX2, b.team2ScoreX2)) == List((2, 0)),
        games.find(_.team1IsWhite).flatMap(_.detail).contains(GameResultDetail.Aborted),
        warnings.nonEmpty
      )
    },
    test("an aborted game logs a warning though its board is already stored with the same score") {
      val matchId = ClubMatchId(9107)
      for {
        _        <- Club.upsert(club) *> Club.upsert(opponentClub) *> ClubMatch.upsert(matchRow(matchId, None))
        _        <- ClubMatchBoard.insertBatch(List(boardRow(matchId).copy(team1ScoreX2 = 2, team2ScoreX2 = 0)))
        ctx      <- contextServing(bodyWithAbortedGame(matchId))
        _        <- runRefresh(ctx, matchId)
        boards   <- ClubMatchBoard.selectMatch(matchId)
        warnings <- abortedWarnings(matchId)
      } yield assertTrue(
        boards.map(b => (b.team1ScoreX2, b.team2ScoreX2)) == List((2, 0)),
        warnings.nonEmpty
      )
    },
    test("a cancelled match's body on a re-queued match clears boards stored earlier") {
      val matchId = ClubMatchId(9104)
      for {
        _       <- seedMatch(matchId, None)
        _       <- HistoryPendingMatch.insertBatch(List(pendingRow(matchId)))
        ctx     <- contextServing(cancelledBody(matchId))
        _       <- runWaves(ctx)
        boards  <- ClubMatchBoard.selectMatch(matchId)
        row     <- ClubMatch.selectId(matchId)
        pending <- HistoryPendingMatch.selectClub(clubId)
        updated <- ctx.matchesBoardsUpdated.get
      } yield assertTrue(
        boards.isEmpty,
        row.exists(_.team1ScoreX2 == 0),
        !pending.exists(_.matchId == matchId),
        updated == 1
      )
    },
    test("a finished second game keeps its own id and dates while the first, listed before it, is still running") {
      val matchId = ClubMatchId(9108)
      for {
        _        <- seedMatch(matchId, None)
        (ctx, _) <- contextServingBoard(matchId, Response.json(boardWithSecondGameFinished(matchId)))
        _        <- runRefresh(ctx, matchId)
        games    <- ClubMatchGame.selectMatch(matchId)
      } yield assertTrue(
        games.map(g => (g.team1IsWhite, g.gameIdOption, g.endTime, g.winner)).toSet == Set(
          (true, Some(runningGameId(matchId)), None, None),
          (false, Some(finishedGameId(matchId)), Some(gameEnd), Some(BoardGameWinner.Team1))
        )
      )
    },
    test("a finished game stored without an end date takes its own id and date though its scores have not changed") {
      val requeued  = ClubMatchId(9109)
      val refreshed = ClubMatchId(9110)
      def seed(matchId: ClubMatchId) =
        seedSecondGameFinished(matchId, gameId = runningGameId(matchId), endTime = None, team1ScoreX2 = 2)
      for {
        _               <- seed(requeued) *> HistoryPendingMatch.insertBatch(List(pendingRow(requeued)))
        (wavesCtx, _)   <- contextServingBoard(requeued, Response.json(boardWithSecondGameFinished(requeued)))
        _               <- runWaves(wavesCtx)
        requeuedGame    <- secondGame(requeued)
        _               <- seed(refreshed)
        (refreshCtx, _) <- contextServingBoard(refreshed, Response.json(boardWithSecondGameFinished(refreshed)))
        _               <- runRefresh(refreshCtx, refreshed)
        refreshedGame   <- secondGame(refreshed)
      } yield assertTrue(
        requeuedGame.exists(g => g.gameIdOption.contains(finishedGameId(requeued)) && g.endTime.contains(gameEnd)),
        refreshedGame.exists(g => g.gameIdOption.contains(finishedGameId(refreshed)) && g.endTime.contains(gameEnd))
      )
    },
    test("a refresh that could not date a finished game is tried again by the next one, though the page is unchanged") {
      val matchId = ClubMatchId(9114)
      for {
        _              <- seedMatch(matchId, None)
        (failing, _)   <- contextServingBoard(matchId, Response.status(Status.NotFound))
        _              <- runRefresh(failing, matchId)
        failedGame     <- secondGame(matchId)
        failedMarker   <- ClubMatch.selectId(matchId).map(_.flatMap(_.processedBodyHash))
        (answering, _) <- contextServingBoard(matchId, Response.json(boardWithSecondGameFinished(matchId)))
        _              <- runRefresh(answering, matchId)
        repairedGame   <- secondGame(matchId)
        repairedMarker <- ClubMatch.selectId(matchId).map(_.flatMap(_.processedBodyHash))
      } yield assertTrue(
        failedGame.exists(_.isUndated),
        failedMarker.isEmpty,
        repairedGame.exists(_.endTime.contains(gameEnd)),
        repairedMarker.isDefined
      )
    },
    test("a running game takes its own id from the board, not another's stored for it with an end date") {
      val matchId = ClubMatchId(9116)
      for {
        _ <- seedSecondGameFinished(matchId, runningGameId(matchId), endTime = None, team1ScoreX2 = 2)
        // The finished game's id and end, filed under the running game.
        misfiled <- secondGame(matchId).someOrFailException.map {
          _.copy(
            team1IsWhite = true,
            gameIdOption = Some(finishedGameId(matchId)),
            endTime = Some(gameEnd),
            winner = None,
            detail = None
          )
        }
        _        <- ClubMatchGame.insertBatch(List(misfiled))
        (ctx, _) <- contextServingBoard(matchId, Response.json(boardWithSecondGameFinished(matchId)))
        _        <- runRefresh(ctx, matchId)
        games    <- ClubMatchGame.selectMatch(matchId)
      } yield assertTrue(
        games.map(g => (g.team1IsWhite, g.gameIdOption, g.endTime)).toSet == Set(
          (true, Some(runningGameId(matchId)), None),
          (false, Some(finishedGameId(matchId)), Some(gameEnd))
        )
      )
    },
    test("a board keeps the stored id of a player whose name on the match page no longer resolves") {
      val matchId = ClubMatchId(9115)
      val traced  = PlayerId.wrap(9115L)
      for {
        _ <- Player.insertIfNew(Player(traced, t0, Username.wrap("newer-name"), PlayerStatusCategory.Active, None, t0))
        _ <- seedSecondGameFinished(matchId, runningGameId(matchId), endTime = None, team1ScoreX2 = 2)
        _ <- ClubMatchBoard.updatePlayerId(matchId, 1, isTeam1 = true, traced)
        (ctx, _)   <- contextServingBoard(matchId, Response.json(boardWithSecondGameFinished(matchId)))
        _          <- runRefresh(ctx, matchId)
        updated    <- ctx.matchesBoardsUpdated.get
        boards     <- ClubMatchBoard.selectMatch(matchId)
        unresolved <- UnresolvedBoardPlayer.selectAll.map(_.filter(_.matchId == matchId))
      } yield assertTrue(
        updated == 1,
        boards.map(_.team1PlayerIdOption) == List(Some(traced)),
        unresolved.map(_.isTeam1) == List(false)
      )
    },
    test(
      "a match whose finished games all have end dates keeps its boards untouched when its scores have not changed"
    ) {
      val matchId = ClubMatchId(9111)
      for {
        _ <- seedSecondGameFinished(matchId, finishedGameId(matchId), endTime = Some(gameEnd), team1ScoreX2 = 2)
        (ctx, requests) <- contextServingBoard(matchId, Response.json(boardWithSecondGameFinished(matchId)))
        _               <- runRefresh(ctx, matchId)
        requested       <- requests.get
        updated         <- ctx.matchesBoardsUpdated.get
      } yield assertTrue(requested == 0, updated == 0)
    },
    test("a board that can't be fetched keeps its result, but no details stored without an end date") {
      val matchId = ClubMatchId(9113)
      for {
        _               <- seedSecondGameFinished(matchId, runningGameId(matchId), endTime = None, team1ScoreX2 = 2)
        (ctx, requests) <- contextServingBoard(matchId, Response.status(Status.NotFound))
        _               <- runRefresh(ctx, matchId)
        requested       <- requests.get
        game            <- secondGame(matchId)
      } yield assertTrue(
        requested > 0,
        game.exists(g => g.gameIdOption.isEmpty && g.winner.contains(BoardGameWinner.Team1))
      )
    },
    test("a stored score the match page contradicts is corrected without requesting the board of a dated game") {
      val matchId = ClubMatchId(9112)
      for {
        _ <- seedSecondGameFinished(matchId, finishedGameId(matchId), endTime = Some(gameEnd), team1ScoreX2 = 0)
        (ctx, requests) <- contextServingBoard(matchId, Response.status(Status.NotFound))
        _               <- runRefresh(ctx, matchId)
        requested       <- requests.get
        boards          <- ClubMatchBoard.selectMatch(matchId)
        game            <- secondGame(matchId)
      } yield assertTrue(
        requested == 0,
        boards.map(_.team1ScoreX2) == List(2),
        game.exists(g => g.gameIdOption.contains(finishedGameId(matchId)) && g.endTime.contains(gameEnd))
      )
    }
  ).provideShared(
    FreshSchemaLayer("test_match_boards_on_refetch", Tables.ensureTables)
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock
}
