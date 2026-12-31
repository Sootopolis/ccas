package ccas.analysis.apps.stats

import java.time.{Duration, Instant, LocalDateTime, ZoneOffset}

import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault}

import ccas.analysis.tables.{Club, ClubMatch, ClubMatchBoard, ClubMatchGame, Player, Tables}
import ccas.api.misc.enums.*
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug, PlayerId, Username}
import ccas.utils.sql.{FreshSchemaLayer, TestDbCleanup}

object TestClubBoardSql extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = suite("TestClubBoardSql")(
    testSelectClubBoardsTeam1,
    testSelectClubBoardsTeam2Flipped,
    testSelectClubBoardsTeam2DrawPreserved,
    testSelectClubBoardsTeam2NullPreserved,
    testAllTimeCountsRunningMatches,
    testUnidentifiedPlayer,
    testPeriodGoesByGameEnd,
    testPeriodCountsOneGameOfBoard,
    testPeriodUndatedGame,
    testFinishedWithUndatedResult,
    testPeriodExcludesAborted,
    testSelectClubBoardsBothSides
  ).provideShared(
    FreshSchemaLayer(schema = "test_club_board_sql", onInit = Tables.ensureTables)
  ) @@ TestAspect.sequential

  private object Times {
    val t0: Instant = LocalDateTime.of(2025, 6, 1, 0, 0).toInstant(ZoneOffset.UTC)
    val t1: Instant = t0.plus(Duration.ofDays(30))
    val t2: Instant = t0.plus(Duration.ofDays(60))
    val t3: Instant = t0.plus(Duration.ofDays(90))
  }

  private val ourClubId = ClubId(100)
  private val oppClubId = ClubId(200)
  private val player1   = PlayerId.wrap(1L)
  private val player2   = PlayerId.wrap(2L)
  private val matchId1  = ClubMatchId(1001L)
  private val matchId2  = ClubMatchId(1002L)
  private val matchId3  = ClubMatchId(1003L)

  private val seedClubs = for {
    _ <- Club.upsert(Club(ourClubId, Times.t0, ClubSlug("our-club"), "Our Club", None, None, None, None))
    _ <- Club.upsert(Club(oppClubId, Times.t0, ClubSlug("opp-club"), "Opponent Club", None, None, None, None))
  } yield ()

  private val seedPlayers = for {
    _ <- Player.insertIfNew(
      Player(player1, Times.t0, Username.wrap("alice"), PlayerStatusCategory.Active, None, Times.t0)
    )
    _ <- Player.insertIfNew(
      Player(player2, Times.t0, Username.wrap("bob"), PlayerStatusCategory.Active, None, Times.t0)
    )
  } yield ()

  private def matchRow(
    matchId: ClubMatchId,
    team1Club: ClubId,
    team2Club: ClubId,
    status: ClubMatchStatus = ClubMatchStatus.Finished,
    endTime: Option[Instant] = Some(Times.t1)
  ): ClubMatch =
    ClubMatch(
      matchId = matchId,
      name = s"Match ${ClubMatchId.unwrap(matchId)}",
      status = status,
      timeClass = TimeClass.Daily,
      startTime = Some(Times.t0),
      endTime = endTime,
      boards = 10,
      team1ClubIdOption = Some(team1Club),
      team1ScoreX2 = 10,
      team2ClubIdOption = Some(team2Club),
      team2ScoreX2 = 10,
      fetchedAt = Times.t1,
      processedBodyHash = None
    )

  private def boardRow(
    matchId: ClubMatchId,
    board: Short,
    team1Player: Option[PlayerId],
    team2Player: Option[PlayerId],
    team1FP: Boolean = false,
    team2FP: Boolean = false
  ): ClubMatchBoard =
    ClubMatchBoard(matchId, board, team1Player, team1FP, team2Player, team2FP, 1, 1)

  private def gameRow(
    matchId: ClubMatchId,
    board: Short,
    team1IsWhite: Boolean,
    winner: Option[BoardGameWinner],
    endTime: Option[Instant]
  ): ClubMatchGame =
    ClubMatchGame(
      matchId = matchId,
      board = board,
      team1IsWhite = team1IsWhite,
      gameIdOption = None,
      startTime = None,
      endTime = endTime.map(_.getEpochSecond),
      winner = winner,
      detail = winner.map(_ => GameResultDetail.Resigned),
      team1Rating = None,
      team2Rating = None
    )

  private val seedAll = TestDbCleanup.clearMatches *> seedClubs *> seedPlayers

  private def insertBoardWithGames(
    matchId: ClubMatchId,
    board: Short,
    team1Player: Option[PlayerId],
    team2Player: Option[PlayerId],
    g1: Option[BoardGameWinner] = Some(BoardGameWinner.Team1),
    g2: Option[BoardGameWinner] = Some(BoardGameWinner.Team2),
    team1FP: Boolean = false,
    team2FP: Boolean = false,
    end1: Option[Instant] = None,
    end2: Option[Instant] = None
  ) = for {
    _ <- ClubMatchBoard.insertBatch(List(boardRow(matchId, board, team1Player, team2Player, team1FP, team2FP)))
    _ <- ClubMatchGame.insertBatch(
      List(
        g1.map(w => gameRow(matchId = matchId, board = board, team1IsWhite = true, winner = Some(w), endTime = end1)),
        g2.map(w => gameRow(matchId = matchId, board = board, team1IsWhite = false, winner = Some(w), endTime = end2))
      ).flatten
    )
  } yield ()

  // --- Tests ---

  private def testSelectClubBoardsTeam1 = test("returns boards when our club is team1") {
    for {
      _      <- seedAll
      _      <- ClubMatch.upsert(matchRow(matchId1, ourClubId, oppClubId))
      _      <- insertBoardWithGames(matchId1, 1, Some(player1), Some(player2))
      boards <- ClubBoard.selectClubBoards(ourClubId)
    } yield assertTrue(
      boards.size == 1,
      boards.head.playerIdOption.contains(player1),
      boards.head.game1Winner.contains(BoardGameWinner.Team1),
      boards.head.game2Winner.contains(BoardGameWinner.Team2),
      boards.head.ourFairPlay == false,
      boards.head.oppFairPlay == false
    )
  }

  private def testSelectClubBoardsTeam2Flipped = test("flips winners when our club is team2") {
    for {
      _ <- seedAll
      _ <- ClubMatch.upsert(matchRow(matchId1, oppClubId, ourClubId))
      _ <- insertBoardWithGames(
        matchId = matchId1,
        board = 1,
        team1Player = Some(player2),
        team2Player = Some(player1),
        g1 = Some(BoardGameWinner.Team1),
        g2 = Some(BoardGameWinner.Team2),
        team1FP = false,
        team2FP = true
      )
      boards <- ClubBoard.selectClubBoards(ourClubId)
    } yield assertTrue(
      boards.size == 1,
      boards.head.playerIdOption.contains(player1),
      boards.head.game1Winner.contains(BoardGameWinner.Team2),
      boards.head.game2Winner.contains(BoardGameWinner.Team1),
      boards.head.ourFairPlay == true,
      boards.head.oppFairPlay == false
    )
  }

  private def testSelectClubBoardsTeam2DrawPreserved = test("Draw stays Draw when flipped for team2") {
    for {
      _ <- seedAll
      _ <- ClubMatch.upsert(matchRow(matchId1, oppClubId, ourClubId))
      _ <- insertBoardWithGames(
        matchId = matchId1,
        board = 1,
        team1Player = Some(player2),
        team2Player = Some(player1),
        g1 = Some(BoardGameWinner.Draw),
        g2 = Some(BoardGameWinner.Draw)
      )
      boards <- ClubBoard.selectClubBoards(ourClubId)
    } yield assertTrue(
      boards.size == 1,
      boards.head.game1Winner.contains(BoardGameWinner.Draw),
      boards.head.game2Winner.contains(BoardGameWinner.Draw)
    )
  }

  private def testSelectClubBoardsTeam2NullPreserved = test("null winner stays null when flipped for team2") {
    for {
      _ <- seedAll
      _ <- ClubMatch.upsert(matchRow(matchId1, oppClubId, ourClubId))
      // board with no games at all (both winners null)
      _      <- ClubMatchBoard.insertBatch(List(boardRow(matchId1, 1, Some(player2), Some(player1))))
      boards <- ClubBoard.selectClubBoards(ourClubId)
    } yield assertTrue(
      boards.size == 1,
      boards.head.game1Winner.isEmpty,
      boards.head.game2Winner.isEmpty
    )
  }

  private def runningMatch(matchId: ClubMatchId, team1Club: ClubId = ourClubId, team2Club: ClubId = oppClubId) =
    matchRow(matchId, team1Club, team2Club, status = ClubMatchStatus.InProgress, endTime = None)

  private def testAllTimeCountsRunningMatches =
    test("all-time counts a running match's finished games, and leaves out a board with none") {
      for {
        _      <- seedAll
        _      <- ClubMatch.upsert(runningMatch(matchId1))
        _      <- ClubMatch.upsert(runningMatch(matchId2, team1Club = oppClubId, team2Club = ourClubId))
        _      <- insertBoardWithGames(matchId1, 1, Some(player1), Some(player2), g2 = None)
        _      <- insertBoardWithGames(matchId1, 2, Some(player1), Some(player2), g1 = None, g2 = None)
        _      <- insertBoardWithGames(matchId2, 1, Some(player2), Some(player1), g1 = None)
        _      <- insertBoardWithGames(matchId2, 2, Some(player2), Some(player1), g1 = None, g2 = None)
        boards <- ClubBoard.selectClubBoards(ourClubId)
      } yield assertTrue(
        boards.sortBy(_.matchId.toString).map(b => (b.matchId, b.game1Winner, b.game2Winner)) == List(
          (matchId1, Some(BoardGameWinner.Team1), None),
          (matchId2, None, Some(BoardGameWinner.Team1))
        )
      )
    }

  private def testUnidentifiedPlayer =
    test("a board whose player on our side isn't identified comes back without one, never with the opponent") {
      for {
        _       <- seedAll
        _       <- ClubMatch.upsert(matchRow(matchId1, ourClubId, oppClubId))
        _       <- ClubMatch.upsert(matchRow(matchId2, oppClubId, ourClubId))
        _       <- insertBoardWithGames(matchId1, 1, None, Some(player2))
        _       <- insertBoardWithGames(matchId2, 1, Some(player2), None)
        allTime <- ClubBoard.selectClubBoards(ourClubId)
        period  <- ClubBoard.selectClubBoardsInPeriod(ourClubId, Times.t1, Times.t2)
        players = (boards: List[ClubBoard]) => boards.map(b => (b.matchId, b.playerIdOption)).toSet
      } yield assertTrue(
        players(allTime) == Set((matchId1, None), (matchId2, None)),
        players(period) == players(allTime)
      )
    }

  private def testPeriodGoesByGameEnd = test("a window counts a game that ended in it, whenever its match ends") {
    // The window is [t1, t2). Each match has one board and one game.
    def oneGame(clubMatch: ClubMatch, gameEnd: Instant) =
      ClubMatch.upsert(clubMatch) *>
        insertBoardWithGames(clubMatch.matchId, 1, Some(player1), Some(player2), g2 = None, end1 = Some(gameEnd))
    def finished(matchId: ClubMatchId, end: Instant) =
      matchRow(matchId, ourClubId, oppClubId, endTime = Some(end))
    val justBefore = ClubMatchId(1004L)
    val atUntil    = ClubMatchId(1005L)
    for {
      _      <- seedAll
      _      <- oneGame(finished(matchId1, end = Times.t3), gameEnd = Times.t1)
      _      <- oneGame(runningMatch(matchId2), gameEnd = Times.t2.minusSeconds(1))
      _      <- oneGame(finished(matchId3, end = Times.t1.plusSeconds(60)), gameEnd = Times.t1.plusSeconds(30))
      _      <- oneGame(finished(justBefore, end = Times.t1.plusSeconds(60)), gameEnd = Times.t1.minusSeconds(1))
      _      <- oneGame(finished(atUntil, end = Times.t2), gameEnd = Times.t2)
      boards <- ClubBoard.selectClubBoardsInPeriod(ourClubId, Times.t1, Times.t2)
    } yield assertTrue(boards.map(_.matchId).toSet == Set(matchId1, matchId2, matchId3), boards.size == 3)
  }

  private def testPeriodCountsOneGameOfBoard =
    test("a board with one game in the window counts only that game, from either side") {
      for {
        _ <- seedAll
        _ <- ClubMatch.upsert(matchRow(matchId1, ourClubId, oppClubId, endTime = Some(Times.t2)))
        _ <- ClubMatch.upsert(matchRow(matchId2, oppClubId, ourClubId, endTime = Some(Times.t2)))
        _ <- insertBoardWithGames(
          matchId = matchId1,
          board = 1,
          team1Player = Some(player1),
          team2Player = Some(player2),
          end1 = Some(Times.t1),
          end2 = Some(Times.t0)
        )
        _ <- insertBoardWithGames(
          matchId = matchId2,
          board = 1,
          team1Player = Some(player2),
          team2Player = Some(player1),
          team2FP = true,
          end1 = Some(Times.t0),
          end2 = Some(Times.t1)
        )
        boards <- ClubBoard.selectClubBoardsInPeriod(ourClubId, Times.t1, Times.t2)
      } yield assertTrue(
        boards.sortBy(_.matchId.toString) == List(
          ClubBoard(
            matchId = matchId1,
            playerIdOption = Some(player1),
            ourFairPlay = false,
            oppFairPlay = false,
            game1Winner = Some(BoardGameWinner.Team1),
            game2Winner = None
          ),
          ClubBoard(
            matchId = matchId2,
            playerIdOption = Some(player1),
            ourFairPlay = true,
            oppFairPlay = false,
            game1Winner = None,
            game2Winner = Some(BoardGameWinner.Team1)
          )
        )
      )
    }

  private def testPeriodUndatedGame =
    test("a game with no end date counts at its match's end, and not at all while the match runs") {
      for {
        _      <- seedAll
        _      <- ClubMatch.upsert(matchRow(matchId1, ourClubId, oppClubId, endTime = Some(Times.t1)))
        _      <- ClubMatch.upsert(matchRow(matchId2, ourClubId, oppClubId, endTime = Some(Times.t2)))
        _      <- ClubMatch.upsert(runningMatch(matchId3))
        _      <- insertBoardWithGames(matchId1, 1, Some(player1), Some(player2))
        _      <- insertBoardWithGames(matchId2, 1, Some(player1), Some(player2))
        _      <- insertBoardWithGames(matchId3, 1, Some(player1), Some(player2))
        boards <- ClubBoard.selectClubBoardsInPeriod(ourClubId, Times.t1, Times.t2)
      } yield assertTrue(boards.map(_.matchId) == List(matchId1))
    }

  private def testFinishedWithUndatedResult =
    test("a finished match with an undated result is listed if it ran across either end of the period") {
      val second = Duration.ofSeconds(1)
      def listed(
        start: Option[Instant],
        end: Instant,
        status: ClubMatchStatus = ClubMatchStatus.Finished,
        winner: Option[BoardGameWinner] = Some(BoardGameWinner.Team1),
        gameEnd: Option[Instant] = None
      ) =
        for {
          _ <- seedAll
          _ <- ClubMatch.upsert(
            matchRow(matchId1, oppClubId, ourClubId, status = status, endTime = Some(end)).copy(startTime = start)
          )
          _       <- ClubMatchBoard.insertBatch(List(boardRow(matchId1, 1, Some(player1), Some(player2))))
          _       <- ClubMatchGame.insertBatch(List(gameRow(matchId1, 1, team1IsWhite = true, winner, gameEnd)))
          matches <- ClubBoard.selectFinishedWithUndatedResult(ourClubId, since = Times.t1, until = Times.t2)
        } yield matches == List(matchId1)
      for {
        acrossStart <- listed(Some(Times.t1.minus(second)), Times.t1)
        acrossEnd   <- listed(Some(Times.t2.minus(second)), Times.t2)
        acrossBoth  <- listed(Some(Times.t0), Times.t3)
        noStart     <- listed(None, Times.t1)
        inside      <- listed(Some(Times.t1), Times.t2.minus(second))
        before      <- listed(Some(Times.t0), Times.t1.minus(second))
        after       <- listed(Some(Times.t2), Times.t3)
        dated       <- listed(Some(Times.t0), Times.t3, gameEnd = Some(Times.t1))
        noResult    <- listed(Some(Times.t0), Times.t3, winner = None)
        aborted     <- listed(Some(Times.t0), Times.t3, status = ClubMatchStatus.Aborted)
      } yield assertTrue(
        acrossStart,
        acrossEnd,
        acrossBoth,
        noStart,
        !inside,
        !before,
        !after,
        !dated,
        !noResult,
        !aborted
      )
    }

  private def testPeriodExcludesAborted = test("a window leaves out an aborted match's games") {
    for {
      _ <- seedAll
      _ <- ClubMatch.upsert(matchRow(matchId1, ourClubId, oppClubId, status = ClubMatchStatus.Aborted))
      _ <- insertBoardWithGames(
        matchId = matchId1,
        board = 1,
        team1Player = Some(player1),
        team2Player = Some(player2),
        end1 = Some(Times.t1),
        end2 = Some(Times.t1)
      )
      boards <- ClubBoard.selectClubBoardsInPeriod(ourClubId, Times.t0, Times.t2)
    } yield assertTrue(boards.isEmpty)
  }

  private def testSelectClubBoardsBothSides = test("returns boards from both team1 and team2 matches") {
    for {
      _      <- seedAll
      _      <- ClubMatch.upsert(matchRow(matchId1, ourClubId, oppClubId))
      _      <- ClubMatch.upsert(matchRow(matchId2, oppClubId, ourClubId))
      _      <- insertBoardWithGames(matchId1, 1, Some(player1), Some(player2))
      _      <- insertBoardWithGames(matchId2, 1, Some(player2), Some(player1))
      boards <- ClubBoard.selectClubBoards(ourClubId)
    } yield assertTrue(boards.size == 2)
  }
}
