package ccas.analysis.apps.history

import java.time.Instant

import zio.Chunk
import zio.http.URL
import zio.json.readJsonLinesAs
import zio.test.{assertTrue, Spec, ZIOSpecDefault}

import ccas.analysis.apps.history.HistoryBoardBuilder.{BoardSides, ExpectedBoard, FairPlayFlags, GameOutcome, ScoreX2}
import ccas.analysis.tables.{ClubMatchBoard, ClubMatchGame, PlayerName}
import ccas.api.clubmatch.{ApiDailyMatch, ApiMatchBoard}
import ccas.api.clubmatch.ApiMatchBoard.{ApiBoardGame, ApiBoardPlayer}
import ccas.api.misc.enums.{BoardGameWinner, GameResultDetail}
import ccas.api.misc.subtypes.{ClubMatchId, Elo, PlayerId, Username}

object TestHistoryBoardBuilder extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = suite("TestHistoryBoardBuilder")(
    suiteFinishedRating,
    suiteBuildGameRow,
    suiteBoardsMatch,
    suiteComputeExpectedBoards,
    testBoardsLosingAResult,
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
  // Suite: boardsMatch
  // ==========================================================================

  private def boardRow(boardNum: Short, t1: Short, t2: Short): ClubMatchBoard =
    ClubMatchBoard(
      matchId = matchId,
      board = boardNum,
      team1PlayerIdOption = Some(PlayerId(1)),
      team1FairPlay = false,
      team2PlayerIdOption = Some(PlayerId(2)),
      team2FairPlay = false,
      team1ScoreX2 = t1,
      team2ScoreX2 = t2
    )

  private def unflagged(team1: Short, team2: Short) =
    expectedBoard(ScoreX2(team1, team2), FairPlayFlags(team1 = false, team2 = false))

  private val noResult = GameOutcome(None, None)

  private def expectedBoard(score: ScoreX2, flags: FairPlayFlags) = ExpectedBoard(noResult, noResult, score, flags)

  private def suiteBoardsMatch = suite("boardsMatch")(
    test("returns true for empty expected and empty existing") {
      assertTrue(HistoryBoardBuilder.boardsMatch(Map.empty, Nil))
    },
    test("returns true when expected and existing align board-by-board") {
      val expected =
        Map[Short, ExpectedBoard](1.toShort -> unflagged(4, 0), 2.toShort -> unflagged(2, 2))
      val existing = List(boardRow(1, 4, 0), boardRow(2, 2, 2))
      assertTrue(HistoryBoardBuilder.boardsMatch(expected, existing))
    },
    test("returns false when sizes differ") {
      val expected = Map[Short, ExpectedBoard](1.toShort -> unflagged(4, 0))
      val existing = List(boardRow(1, 4, 0), boardRow(2, 2, 2))
      assertTrue(!HistoryBoardBuilder.boardsMatch(expected, existing))
    },
    test("returns false when a board's score differs") {
      val expected = Map[Short, ExpectedBoard](1.toShort -> unflagged(4, 0))
      val existing = List(boardRow(1, 3, 1))
      assertTrue(!HistoryBoardBuilder.boardsMatch(expected, existing))
    },
    test("returns false when only a fair-play flag differs") {
      val expected = Map[Short, ExpectedBoard](
        1.toShort -> expectedBoard(ScoreX2(4, 0), FairPlayFlags(team1 = false, team2 = true))
      )
      assertTrue(!HistoryBoardBuilder.boardsMatch(expected, List(boardRow(1, 4, 0))))
    },
    test("returns false when a board number is missing from expected") {
      val expected = Map[Short, ExpectedBoard](1.toShort -> unflagged(4, 0))
      val existing = List(boardRow(2, 4, 0))
      assertTrue(!HistoryBoardBuilder.boardsMatch(expected, existing))
    }
  )

  // ==========================================================================
  // Suite: computeExpectedBoards (against the matchFinished.json fixture)
  // ==========================================================================

  private val matchFinishedFixture =
    readJsonLinesAs[ApiDailyMatch]("data/test/api/matchFinished.json").runHead.someOrFailException

  private def suiteComputeExpectedBoards = suite("computeExpectedBoards")(
    test("Registered match returns empty map") {
      readJsonLinesAs[ApiDailyMatch]("data/test/api/matchRegistered.json").runHead.someOrFailException.map { m =>
        assertTrue(HistoryBoardBuilder.computeExpectedBoards(m).isEmpty)
      }
    },
    test("Finished match returns one entry per board with totals summing to 4") {
      matchFinishedFixture.map { m =>
        val scores           = HistoryBoardBuilder.computeExpectedBoards(m)
        val allTotalsAreFour = scores.values.forall(b => (b.score.team1 + b.score.team2) == 4)
        // matchFinished.json has 13 boards
        assertTrue(
          scores.size == 13,
          allTotalsAreFour
        )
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

  private def testBoardsLosingAResult =
    test("a board loses a result when the page lists it without one the stored game has, an abort aside") {
      val won     = storedGame(team1IsWhite = false, 12).copy(winner = Some(BoardGameWinner.Team1))
      val aborted = storedGame(team1IsWhite = false, 12).copy(detail = Some(GameResultDetail.Aborted))
      val none    = unflagged(0, 0)
      val has     = none.copy(asBlack = GameOutcome(Some(BoardGameWinner.Team1), Some(GameResultDetail.Resigned)))
      val hasOnlyTheOther = none.copy(asWhite = has.asBlack)
      def lost(page: ExpectedBoard, game: ClubMatchGame) =
        HistoryBoardBuilder.boardsLosingAResult(Map(game.board -> page), List(game))
      assertTrue(
        lost(none, won) == List(won.board),
        lost(hasOnlyTheOther, won) == List(won.board),
        lost(has, won).isEmpty,
        lost(none, aborted).isEmpty,
        HistoryBoardBuilder.boardsLosingAResult(Map.empty, List(won)).isEmpty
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
