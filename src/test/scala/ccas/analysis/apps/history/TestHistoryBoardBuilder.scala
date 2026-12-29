package ccas.analysis.apps.history

import java.time.Instant

import zio.Chunk
import zio.http.URL
import zio.json.readJsonLinesAs
import zio.test.{assertNever, assertTrue, Spec, ZIOSpecDefault}

import ccas.analysis.apps.history.HistoryBoardBuilder.{BoardSides, ExpectedBoard, FairPlayFlags, GameOutcome, MatchRows}
import ccas.analysis.tables.{ClubMatchBoard, ClubMatchGame, PlayerName}
import ccas.api.clubmatch.{ApiDailyMatch, ApiMatchBoard}
import ccas.api.clubmatch.ApiMatchBoard.{ApiBoardGame, ApiBoardPlayer}
import ccas.api.misc.enums.{BoardGameWinner, GameResultDetail}
import ccas.api.misc.subtypes.{ClubMatchId, Elo, PlayerId, Username}

object TestHistoryBoardBuilder extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = suite("TestHistoryBoardBuilder")(
    suiteFinishedRating,
    suiteBuildGameRow,
    suiteComputeExpectedBoards,
    testLags,
    suiteMergeMatchPage,
    suiteMergeBoardPage
  )

  private def url(s: String): URL = URL.decode(s).toOption.get

  private def elo(n: Int): Elo = Elo(n.toShort)

  private def boardPlayer(username: String, rating: Int, result: Option[GameResultDetail]): ApiBoardPlayer =
    ApiBoardPlayer(
      username = Username(username),
      rating = elo(rating),
      result = result,
      `@id` = url(s"https://api.chess.com/pub/player/$username")
    )

  private def boardGame(
    white: Either[URL, ApiBoardPlayer],
    black: Either[URL, ApiBoardPlayer],
    startTime: Option[Long] = Some(1000L),
    endTime: Option[Long] = Some(2000L)
  ): ApiBoardGame = ApiBoardGame(
    white = white,
    black = black,
    accuracies = None,
    url = url("https://www.chess.com/game/daily/100"),
    fen = "",
    pgn = None,
    startTime = startTime,
    endTime = endTime,
    timeControl = "1/259200",
    rules = Some("chess"),
    rated = true,
    eco = None,
    `match` = None
  )

  // ==========================================================================
  // Suite: finishedRating
  // ==========================================================================

  private def suiteFinishedRating = suite("finishedRating")(
    test("returns Some(rating) for a finished player with a result") {
      val player = boardPlayer("alice", 1500, Some(GameResultDetail.Win))
      assertTrue(HistoryBoardBuilder.finishedRating(Right(player)).contains(elo(1500)))
    },
    test("returns None when player has no result (game not finished)") {
      val player = boardPlayer("alice", 1500, None)
      assertTrue(HistoryBoardBuilder.finishedRating(Right(player)).isEmpty)
    },
    test("returns None for a side of an aborted game, which nobody finished") {
      val player = boardPlayer("alice", 1500, Some(GameResultDetail.Aborted))
      assertTrue(HistoryBoardBuilder.finishedRating(Right(player)).isEmpty)
    },
    test("returns None for a closed account (URL-only side)") {
      val left: Either[URL, ApiBoardPlayer] = Left(url("https://api.chess.com/pub/player/closed"))
      assertTrue(HistoryBoardBuilder.finishedRating(left).isEmpty)
    }
  )

  // ==========================================================================
  // Suite: buildGameRow
  // ==========================================================================

  private val matchId = ClubMatchId(1234567L)

  private def suiteBuildGameRow = suite("buildGameRow")(
    test("returns a row for an aborted game, though it has no winner and its board was not fetched") {
      val row = HistoryBoardBuilder.buildGameRow(
        matchId = matchId,
        board = 1,
        team1IsWhite = true,
        winner = None,
        detail = Some(GameResultDetail.Aborted),
        boardGame = None
      )
      assertTrue(row.flatMap(_.detail).contains(GameResultDetail.Aborted), row.exists(_.winner.isEmpty))
    },
    test("returns None when winner, detail and boardGame are all absent") {
      val row = HistoryBoardBuilder.buildGameRow(
        matchId = matchId,
        board = 1,
        team1IsWhite = true,
        winner = None,
        detail = None,
        boardGame = None
      )
      assertTrue(row.isEmpty)
    },
    test("returns row with no ratings when boardGame is absent") {
      val row = HistoryBoardBuilder.buildGameRow(
        matchId = matchId,
        board = 1,
        team1IsWhite = true,
        winner = Some(BoardGameWinner.Team1),
        detail = Some(GameResultDetail.Checkmated),
        boardGame = None
      )
      val r = row.get
      assertTrue(
        r.matchId == matchId,
        r.board == 1.toShort,
        r.team1IsWhite,
        r.winner.contains(BoardGameWinner.Team1),
        r.detail.contains(GameResultDetail.Checkmated),
        r.team1Rating.isEmpty,
        r.team2Rating.isEmpty,
        r.startTime.isEmpty,
        r.endTime.isEmpty,
        r.gameIdOption.isEmpty
      )
    },
    test("when team1IsWhite=true ratings come from white→team1, black→team2") {
      val game = boardGame(
        white = Right(boardPlayer("alice", 1500, Some(GameResultDetail.Win))),
        black = Right(boardPlayer("bob", 1300, Some(GameResultDetail.Checkmated)))
      )
      val row = HistoryBoardBuilder.buildGameRow(
        matchId = matchId,
        board = 1,
        team1IsWhite = true,
        winner = Some(BoardGameWinner.Team1),
        detail = Some(GameResultDetail.Checkmated),
        boardGame = Some(game)
      ).get
      assertTrue(
        row.team1Rating.contains(elo(1500)),
        row.team2Rating.contains(elo(1300)),
        row.gameIdOption.contains(100L),
        row.startTime.contains(1000L),
        row.endTime.contains(2000L)
      )
    },
    test("when team1IsWhite=false ratings flip: white→team2, black→team1") {
      val game = boardGame(
        white = Right(boardPlayer("carol", 1700, Some(GameResultDetail.Win))),
        black = Right(boardPlayer("dave", 1400, Some(GameResultDetail.Resigned)))
      )
      val row = HistoryBoardBuilder.buildGameRow(
        matchId = matchId,
        board = 2,
        team1IsWhite = false,
        winner = Some(BoardGameWinner.Team2),
        detail = Some(GameResultDetail.Resigned),
        boardGame = Some(game)
      ).get
      assertTrue(
        row.team1Rating.contains(elo(1400)),
        row.team2Rating.contains(elo(1700))
      )
    }
  )

  // ==========================================================================
  // Suite: computeExpectedBoards (against the matchFinished.json fixture)
  // ==========================================================================

  private val matchFinishedFixture =
    readJsonLinesAs[ApiDailyMatch]("data/test/api/matchFinished.json").runHead.someOrFailException

  private def suiteComputeExpectedBoards = suite("computeExpectedBoards")(
    test("a match in registration has no boards") {
      readJsonLinesAs[ApiDailyMatch]("data/test/api/matchRegistered.json").runHead.someOrFailException.map { m =>
        assertTrue(HistoryBoardBuilder.computeExpectedBoards(m) == Right(Nil))
      }
    },
    test("a finished match has each of its boards once, in order, with a result for both games") {
      matchFinishedFixture.map { m =>
        val boards = HistoryBoardBuilder.computeExpectedBoards(m).toOption.toList.flatten
        // matchFinished.json has 13 boards
        assertTrue(
          boards.map(_.number.toInt) == (1 to 13).toList,
          boards.forall(b => b.asWhite.winner.isDefined && b.asBlack.winner.isDefined)
        )
      }
    },
    test("a match with a player from one team only on a board has no boards, and names that one") {
      matchFinishedFixture.map {
        case m: ApiDailyMatch.ApiDailyMatchFinished =>
          val teams   = m.teams
          val without = teams.copy(team2 = teams.team2.copy(players = teams.team2.players.drop(1)))
          val missing = teams.team2.players.head.board.path.segments.last.toShort
          assertTrue(
            HistoryBoardBuilder.computeExpectedBoards(m.copy(teams = without)) == Left(List(missing))
          )
        case other => assertNever(s"the fixture is a finished match, not ${other.status}")
      }
    }
  )

  // ==========================================================================
  // Suite: mergeBoardPage (a board read from its own page)
  // ==========================================================================

  private val alice = Username("alice") // team 1
  private val bob   = Username("bob")   // team 2
  private val sides = BoardSides(team1 = alice, team2 = bob)

  private val storedBoard = ClubMatchBoard(
    matchId = ClubMatchId(1L),
    board = 1,
    team1PlayerIdOption = Some(PlayerId(1L)),
    team1FairPlay = false,
    team2PlayerIdOption = Some(PlayerId(2L)),
    team2FairPlay = false,
    team1ScoreX2 = 0,
    team2ScoreX2 = 0
  )

  private def pageGame(
    id: Long,
    white: Username,
    whiteResult: GameResultDetail,
    blackResult: GameResultDetail
  ): ApiBoardGame = {
    val black = if (white == alice) bob else alice
    boardGame(
      white = Right(boardPlayer(white.value, 1500, Some(whiteResult))),
      black = Right(boardPlayer(black.value, 1500, Some(blackResult)))
    ).copy(url = url(s"https://www.chess.com/game/daily/$id"))
  }

  private def runningGame(id: Long, white: Username): ApiBoardGame = {
    val black                   = if (white == alice) bob else alice
    def profile(name: Username) = Left(url(s"https://api.chess.com/pub/player/$name"))
    boardGame(profile(white), profile(black), endTime = None).copy(url = url(s"https://www.chess.com/game/daily/$id"))
  }

  private def page(aliceScore: Double, bobScore: Double)(games: ApiBoardGame*): ApiMatchBoard =
    ApiMatchBoard(Map(alice -> aliceScore, bob -> bobScore), Chunk.fromIterable(games))

  /** Alice's two games: won with White as game 11, won with Black as game 12. */
  private val aliceWonBoth = List(
    pageGame(11, white = alice, GameResultDetail.Win, GameResultDetail.Resigned),
    pageGame(12, white = bob, GameResultDetail.Resigned, GameResultDetail.Win)
  )

  private def storedGame(team1IsWhite: Boolean, id: Long): ClubMatchGame = ClubMatchGame(
    matchId = storedBoard.matchId,
    board = storedBoard.board,
    team1IsWhite = team1IsWhite,
    gameIdOption = Some(id),
    startTime = Some(1000L),
    endTime = None,
    winner = None,
    detail = None,
    team1Rating = None,
    team2Rating = None
  )

  private val noResult = GameOutcome(None, None)
  private val aliceWon = GameOutcome(Some(BoardGameWinner.Team1), Some(GameResultDetail.Resigned))

  /** What the match page says of the board: `asWhite` is the game Alice has White in. */
  private def expected(asWhite: GameOutcome, asBlack: GameOutcome): ExpectedBoard = ExpectedBoard(
    number = storedBoard.board,
    sides = BoardSides(team1 = alice, team2 = bob),
    asWhite = asWhite,
    asBlack = asBlack,
    flags = FairPlayFlags(team1 = false, team2 = false)
  )

  private def testLags =
    test("the page lags a board where it has no result for a game stored as finished, an abort included") {
      val won     = storedGame(team1IsWhite = false, 12).copy(winner = aliceWon.winner, detail = aliceWon.detail)
      val aborted = won.copy(winner = None, detail = Some(GameResultDetail.Aborted))
      assertTrue(
        expected(noResult, noResult).lags(List(won)),
        expected(asWhite = aliceWon, asBlack = noResult).lags(List(won)),
        expected(noResult, noResult).lags(List(aborted)),
        !expected(asWhite = noResult, asBlack = aliceWon).lags(List(won)),
        !expected(noResult, noResult).lags(List(storedGame(team1IsWhite = false, 12))),
        !expected(noResult, noResult).lags(List(won.copy(board = (won.board + 1).toShort)))
      )
    }

  private def mergePage(board: ExpectedBoard, stored: MatchRows): MatchRows =
    HistoryBoardBuilder.mergeMatchPage(storedBoard.matchId, List(board), stored, reads = Map.empty)

  private def suiteMergeMatchPage = {
    val runningWhite = storedGame(team1IsWhite = true, 11)
    val runningBlack = storedGame(team1IsWhite = false, 12)
    def won(game: ClubMatchGame, endTime: Option[Long]) =
      game.copy(winner = aliceWon.winner, detail = aliceWon.detail, endTime = endTime)
    val wonWhite                                           = won(runningWhite, Some(2000L))
    val wonBlack                                           = won(runningBlack, Some(3000L))
    val bothWon                                            = expected(asWhite = aliceWon, asBlack = aliceWon)
    def rows(games: ClubMatchGame*)                        = MatchRows(Set(storedBoard), games.toSet)
    def requested(board: ExpectedBoard, stored: MatchRows) = mergePage(board, stored).boardsToRequest
    suite("mergeMatchPage")(
      test("a board is requested if no game is stored for it, or the page has a result stored without an end date") {
        val aborted     = GameOutcome(None, Some(GameResultDetail.Aborted))
        val stillUnseen = expected(noResult, noResult)
        val board       = Set(storedBoard.board)
        assertTrue(
          requested(stillUnseen, MatchRows(Set.empty, Set.empty)) == board,
          requested(stillUnseen, rows()) == board,
          requested(bothWon, rows(wonWhite)) == board,
          requested(bothWon, rows(wonWhite, runningBlack)) == board,
          requested(bothWon, rows(wonWhite, won(runningBlack, None))) == board,
          requested(expected(asWhite = aliceWon, asBlack = aborted), rows(wonWhite, runningBlack)) == board,
          // The page lags this one, but its board can still give the end date.
          requested(expected(asWhite = aliceWon, asBlack = noResult), rows(wonWhite, won(runningBlack, None))) == board
        )
      },
      test("a board whose results are all stored with end dates is not requested, though its score or flags differ") {
        val removed = bothWon.copy(flags = FairPlayFlags(team1 = true, team2 = false))
        val stored  = rows(wonWhite, wonBlack)
        val merged  = mergePage(removed, stored)
        assertTrue(
          requested(bothWon, stored).isEmpty,
          merged.boardsToRequest.isEmpty,
          merged.games == stored.games,
          merged.boards == Set(storedBoard.copy(team1FairPlay = true, team1ScoreX2 = 0, team2ScoreX2 = 4))
        )
      },
      test(
        "a board with one game over and the other running is not requested, and keeps the running game's id and start"
      ) {
        val merged = mergePage(expected(asWhite = aliceWon, asBlack = noResult), rows(wonWhite, runningBlack))
        assertTrue(
          merged.boardsToRequest.isEmpty,
          merged.games == Set(wonWhite, runningBlack),
          merged.boards == Set(storedBoard.copy(team1ScoreX2 = 2))
        )
      },
      test("a result stored from the board's own page before the match page had it needs no second request") {
        // As stored when the board's page shows the game over and the match page doesn't yet.
        val ended  = runningBlack.copy(endTime = Some(3000L))
        val merged = mergePage(bothWon, rows(wonWhite, ended))
        assertTrue(merged.boardsToRequest.isEmpty, merged.games == Set(wonWhite, wonBlack))
      },
      test("a stored result the page lacks is kept and counted in the board's score") {
        val merged = mergePage(expected(noResult, noResult), rows(wonWhite, runningBlack))
        assertTrue(
          merged.games == Set(wonWhite, runningBlack),
          merged.boards == Set(storedBoard.copy(team1ScoreX2 = 2))
        )
      },
      test(
        "a stored removal stays while the page lacks a result stored beside it, and goes once the page has them all"
      ) {
        val removed = MatchRows(Set(storedBoard.copy(team1FairPlay = true)), Set(wonWhite, wonBlack))
        def flagAndScores(page: ExpectedBoard) =
          mergePage(page, removed).boards.map(b => (b.team1FairPlay, b.team1ScoreX2.toInt, b.team2ScoreX2.toInt))
        assertTrue(
          flagAndScores(expected(noResult, noResult)) == Set((true, 0, 4)),
          flagAndScores(expected(asWhite = aliceWon, asBlack = noResult)) == Set((true, 0, 4)),
          flagAndScores(bothWon) == Set((false, 4, 0))
        )
      },
      test("a result the page has corrected replaces the stored one, dated or not") {
        val drawn = GameOutcome(Some(BoardGameWinner.Draw), Some(GameResultDetail.Agreed))
        def winners(stored: MatchRows) =
          mergePage(expected(asWhite = drawn, asBlack = noResult), stored).games.map(g => g.team1IsWhite -> g.winner)
        val corrected = Set(true -> drawn.winner, false -> None)
        assertTrue(
          winners(rows(wonWhite, runningBlack)) == corrected,
          winners(rows(won(runningWhite, None), runningBlack)) == corrected
        )
      }
    )
  }

  private def flagsAndScore(merged: HistoryBoardBuilder.MergedBoard) =
    (merged.board.team1FairPlay, merged.board.team2FairPlay, merged.board.team1ScoreX2, merged.board.team2ScoreX2)

  private def suiteMergeBoardPage = suite("mergeBoardPage")(
    test("a score that disagrees with the games flags the removed player, or both") {
      def merge(aliceScore: Double, bobScore: Double) =
        HistoryBoardBuilder.mergeBoardPage(storedBoard, Nil, page(aliceScore, bobScore)(aliceWonBoth*), sides)
      val won = aliceWonBoth.map(_ => Some(BoardGameWinner.Team1))
      assertTrue(
        flagsAndScore(merge(2, 0)) == (false, false, 4, 0),
        flagsAndScore(merge(0, 2)) == (true, false, 0, 4),
        flagsAndScore(merge(1, 1)) == (true, true, 2, 2),
        merge(0, 2).games.map(_.winner) == won
      )
    },
    test("a removal that changes no score flags nobody") {
      // What a removed Bob, who had lost both games anyway, leaves on the page.
      val merged = HistoryBoardBuilder.mergeBoardPage(storedBoard, Nil, page(2, 0)(aliceWonBoth*), sides)
      assertTrue(flagsAndScore(merged) == (false, false, 4, 0), merged.scoreExplained)
    },
    test("a board with an aborted game flags nobody, whatever its score") {
      val aborted = pageGame(12, white = bob, GameResultDetail.Aborted, GameResultDetail.Aborted)
      val merged =
        HistoryBoardBuilder.mergeBoardPage(storedBoard, Nil, page(0, 1)(aliceWonBoth.head, aborted), sides)
      assertTrue(flagsAndScore(merged) == (false, false, 2, 0), merged.scoreExplained)
    },
    test("a flag stored from the match page is not cleared by a board whose score lacks it") {
      val flagged = storedBoard.copy(team1FairPlay = true)
      val merged  = HistoryBoardBuilder.mergeBoardPage(flagged, Nil, page(2, 0)(aliceWonBoth*), sides)
      assertTrue(flagsAndScore(merged) == (true, false, 0, 4), !merged.scoreExplained)
    },
    test("a score that shows no removal, where one is stored, does not flag the other player") {
      val oneWinEach = page(1, 1)(
        pageGame(11, white = alice, GameResultDetail.Win, GameResultDetail.Resigned),
        pageGame(12, white = bob, GameResultDetail.Win, GameResultDetail.Resigned)
      )
      val merged = HistoryBoardBuilder.mergeBoardPage(storedBoard.copy(team1FairPlay = true), Nil, oneWinEach, sides)
      assertTrue(flagsAndScore(merged) == (true, false, 0, 4), !merged.scoreExplained)
    },
    test("a score no removal explains keeps the flags and says so") {
      val merged = HistoryBoardBuilder.mergeBoardPage(storedBoard, Nil, page(1.5, 0.5)(aliceWonBoth*), sides)
      assertTrue(flagsAndScore(merged) == (false, false, 4, 0), !merged.scoreExplained)
    },
    test("a finished game is not replaced by an older view of it still running") {
      val won = storedGame(team1IsWhite = true, 11).copy(
        winner = Some(BoardGameWinner.Team1),
        detail = Some(GameResultDetail.Resigned)
      )
      val dated   = won.copy(endTime = Some(2000L))
      val running = page(0, 0)(runningGame(11, white = alice), runningGame(12, white = bob))
      def first(stored: ClubMatchGame) =
        HistoryBoardBuilder.mergeBoardPage(storedBoard, List(stored), running, sides)
      assertTrue(
        first(dated).games.find(_.team1IsWhite).contains(dated),
        first(won).games.find(_.team1IsWhite).contains(won),
        flagsAndScore(first(dated)) == (false, false, 2, 0)
      )
    },
    test("a stored game holding the other game's id takes its own, and keeps its result if the page lacks it") {
      val misfiled = storedGame(team1IsWhite = false, 11)
      val finished = misfiled.copy(winner = Some(BoardGameWinner.Team1), detail = Some(GameResultDetail.Resigned))
      def merge(stored: ClubMatchGame, games: ApiBoardGame*) =
        HistoryBoardBuilder.mergeBoardPage(storedBoard, List(stored), page(games.size, 0)(games*), sides)
          .games.map(g => (g.team1IsWhite, g.gameIdOption, g.winner))
      val firstWon = (true, Some(11L), Some(BoardGameWinner.Team1))
      assertTrue(
        merge(misfiled, aliceWonBoth*) == List(firstWon, (false, Some(12L), Some(BoardGameWinner.Team1))),
        merge(misfiled, aliceWonBoth.head) == List(firstWon),
        merge(finished, aliceWonBoth.head) == List(firstWon, (false, None, Some(BoardGameWinner.Team1)))
      )
    },
    test("names that changed hands place the players by both names, then by a current one, or not at all") {
      def name(id: Long, username: String, until: Option[Instant]) =
        PlayerName(PlayerId(id), Username(username), Instant.EPOCH, until)
      val past = Some(Instant.EPOCH.plusSeconds(60))
      val read = page(2, 0)(aliceWonBoth*)
      // Team 1's player now holds the name team 2's once held.
      val taken = List(name(1, "alice", None), name(2, "alice", past), name(2, "robert", None))
      // Both of the page's names are former ones, and team 2's player has since taken the one team 1's gave up.
      val handedOver =
        List(name(1, "alice", past), name(1, "alicia", None), name(2, "bob", past), name(2, "alice", None))
      // Both stored players once held the same one of the page's names, and nothing else is known.
      val unclear = List(name(1, "alice", past), name(2, "alice", past))
      assertTrue(
        HistoryBoardBuilder.sidesOf(storedBoard, taken, read).contains(sides),
        HistoryBoardBuilder.sidesOf(storedBoard, handedOver, read).contains(sides),
        HistoryBoardBuilder.sidesOf(storedBoard, unclear, read).isEmpty,
        HistoryBoardBuilder.sidesOf(storedBoard, Nil, read).isEmpty
      )
    }
  )
}
