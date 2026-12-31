package ccas.analysis.apps.stats

import java.time.{Duration, Instant, LocalDateTime, ZoneOffset}

import zio.test.{assertTrue, Spec, TestAspect, TestClock, ZIOSpecDefault}

import ccas.analysis.apps.stats.StatsApp.Period
import ccas.analysis.tables.{Club, ClubMatch, ClubMatchBoard, ClubMatchGame, Player, Tables}
import ccas.api.misc.enums.*
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug, PlayerId, Username}
import ccas.utils.sql.FreshSchemaLayer

object TestStatsApp extends ZIOSpecDefault {

  override def spec: Spec[Any, Any] = suite("TestStatsApp")(
    testMemberStatsReturnsResult,
    testMemberStatsEmptyClub,
    testMemberStatsTeam2Perspective,
    testMemberStatsMatchesButNoBoards,
    testPlayerOfPeriodFilters,
    testUnidentifiedBoardsCountedApart,
    testPeriodParsesBothDates,
    testPeriodAbsentIsAllTime,
    testPeriodHalfGivenOrUnreadable,
    testPeriodMustRunForwards,
    testPeriodDataLag
  ).provideShared(
    FreshSchemaLayer(schema = "test_stats_app", onInit = Tables.ensureTables)
  ) @@ TestAspect.sequential @@ TestAspect.before(TestClock.setTime(Times.now))

  private object Times {
    val t0: Instant = LocalDateTime.of(2025, 6, 1, 0, 0).toInstant(ZoneOffset.UTC)
    val t1: Instant = t0.plus(Duration.ofDays(30))
    val t2: Instant = t0.plus(Duration.ofDays(60))
    val t3: Instant = t0.plus(Duration.ofDays(90))
    // The app clock in every test, later than any period one asks about.
    val now: Instant = t0.plus(Duration.ofDays(120))
  }

  private val clubId   = ClubId(100)
  private val clubSlug = ClubSlug("test-club")
  private val oppId    = ClubId(200)
  private val pid1     = PlayerId.wrap(1L)
  private val matchId1 = ClubMatchId(1001L)
  private val matchId2 = ClubMatchId(1002L)
  private val matchId3 = ClubMatchId(1003L)
  private val pid2     = PlayerId.wrap(2L)

  private def answer(clubId: ClubId, periodOption: Option[Period]) =
    StatsApp.answer(clubId, periodOption, lastRunStartedAtOption = None, runningJobIdOption = None)

  private def contributions(clubId: ClubId, periodOption: Option[Period]) =
    answer(clubId, periodOption).map(_.contributions)

  private def testMemberStatsReturnsResult = test("all-time contributions count each player's boards and results") {
    for {
      _ <- Club.upsert(Club(clubId, Times.t0, clubSlug, "Test Club", None, None, None, None))
      _ <- Club.upsert(Club(oppId, Times.t0, ClubSlug("opp"), "Opponent", None, None, None, None))
      _ <- Player.insertIfNew(
        Player(pid1, Times.t0, Username.wrap("alice"), PlayerStatusCategory.Active, None, Times.t0)
      )
      _ <- ClubMatch.upsert(
        ClubMatch(
          matchId = matchId1,
          name = "Match 1",
          status = ClubMatchStatus.Finished,
          timeClass = TimeClass.Daily,
          startTime = Some(Times.t0),
          endTime = Some(Times.t1),
          boards = 10,
          team1ClubIdOption = Some(clubId),
          team1ScoreX2 = 10,
          team2ClubIdOption = Some(oppId),
          team2ScoreX2 = 10,
          fetchedAt = Times.t1,
          processedBodyHash = None
        )
      )
      _ <- ClubMatchBoard.insertBatch(
        List(
          ClubMatchBoard(matchId1, 1, Some(pid1), false, None, false, 1, 1)
        )
      )
      _ <- ClubMatchGame.insertBatch(
        List(
          ClubMatchGame(matchId1, 1, true, None, None, None, Some(BoardGameWinner.Team1), None, None, None)
        )
      )
      result <- contributions(clubId, None)
    } yield assertTrue(
      result.size == 1,
      result.head.displayName == "alice",
      result.head.raw.wins == 1,
      result.head.raw.boards == 1
    )
  }

  private def testMemberStatsEmptyClub = test("a club with no matches has no contributions") {
    val emptySlug = ClubSlug("empty-club")
    for {
      _      <- Club.upsert(Club(ClubId(300), Times.t0, emptySlug, "Empty Club", None, None, None, None))
      result <- contributions(ClubId(300), None)
    } yield assertTrue(result.isEmpty)
  }

  private def testMemberStatsTeam2Perspective =
    test("a board the club played as team2 counts from the club's side") {
      val team2Slug = ClubSlug("team2-club")
      val team2Id   = ClubId(400)
      for {
        _ <- Club.upsert(Club(team2Id, Times.t0, team2Slug, "Team2 Club", None, None, None, None))
        _ <- Player.insertIfNew(
          Player(pid2, Times.t0, Username.wrap("dave"), PlayerStatusCategory.Active, None, Times.t0)
        )
        // Match where team2-club is team2; opponent (clubId=100) wins as Team1
        _ <- ClubMatch.upsert(
          ClubMatch(
            matchId = matchId3,
            name = "Match 3",
            status = ClubMatchStatus.Finished,
            timeClass = TimeClass.Daily,
            startTime = Some(Times.t0),
            endTime = Some(Times.t1),
            boards = 10,
            team1ClubIdOption = Some(clubId),
            team1ScoreX2 = 10,
            team2ClubIdOption = Some(team2Id),
            team2ScoreX2 = 10,
            fetchedAt = Times.t1,
            processedBodyHash = None
          )
        )
        // dave is on team2 side
        _ <- ClubMatchBoard.insertBatch(
          List(
            ClubMatchBoard(matchId3, 1, None, false, Some(pid2), false, 1, 1)
          )
        )
        // game1: Team2 wins (from match perspective). After flip for team2-club, this becomes Team1 = win for dave.
        _ <- ClubMatchGame.insertBatch(
          List(
            ClubMatchGame(matchId3, 1, true, None, None, None, Some(BoardGameWinner.Team2), None, None, None)
          )
        )
        result <- contributions(team2Id, None)
      } yield assertTrue(
        result.size == 1,
        result.head.displayName == "dave",
        result.head.raw.wins == 1,
        result.head.raw.losses == 0
      )
    }

  private def testMemberStatsMatchesButNoBoards =
    test("a club whose matches have no boards has no contributions") {
      val noBoardSlug = ClubSlug("noboard-club")
      val noBoardId   = ClubId(500)
      for {
        _ <- Club.upsert(Club(noBoardId, Times.t0, noBoardSlug, "No Board Club", None, None, None, None))
        _ <- ClubMatch.upsert(
          ClubMatch(
            matchId = ClubMatchId(2001L),
            name = "Match NB",
            status = ClubMatchStatus.Finished,
            timeClass = TimeClass.Daily,
            startTime = Some(Times.t0),
            endTime = Some(Times.t1),
            boards = 10,
            team1ClubIdOption = Some(noBoardId),
            team1ScoreX2 = 10,
            team2ClubIdOption = Some(oppId),
            team2ScoreX2 = 10,
            fetchedAt = Times.t1,
            processedBodyHash = None
          )
        )
        result <- contributions(noBoardId, None)
      } yield assertTrue(result.isEmpty)
    }

  private def testPlayerOfPeriodFilters = test("contributions over a period leave out games that ended outside it") {
    for {
      // Both matches end at t1, within [t0, t2). matchId1's game has no end date, and matchId2's ended before t0.
      _ <- ClubMatch.upsert(
        ClubMatch(
          matchId = matchId2,
          name = "Match 2",
          status = ClubMatchStatus.Finished,
          timeClass = TimeClass.Daily,
          startTime = Some(Times.t0.minus(Duration.ofDays(2))),
          endTime = Some(Times.t1),
          boards = 10,
          team1ClubIdOption = Some(clubId),
          team1ScoreX2 = 10,
          team2ClubIdOption = Some(oppId),
          team2ScoreX2 = 10,
          fetchedAt = Times.t3,
          processedBodyHash = None
        )
      )
      _ <- ClubMatchBoard.insertBatch(
        List(
          ClubMatchBoard(matchId2, 1, Some(pid1), false, None, false, 1, 1)
        )
      )
      _ <- ClubMatchGame.insertBatch(
        List(
          ClubMatchGame(
            matchId = matchId2,
            board = 1,
            team1IsWhite = true,
            gameIdOption = None,
            startTime = None,
            endTime = Some(Times.t0.minus(Duration.ofDays(1)).getEpochSecond),
            winner = Some(BoardGameWinner.Team1),
            detail = None,
            team1Rating = None,
            team2Rating = None
          )
        )
      )
      result <- contributions(clubId, Some(Period(Times.t0, Times.t2)))
    } yield assertTrue(
      result.size == 1,
      result.head.raw.boards == 1, // only matchId1's game is in range
      result.head.raw.wins == 1
    )
  }

  private def testUnidentifiedBoardsCountedApart =
    test("a board of ours with no identified player is counted apart, and only when a game of it ended in the period") {
      val unknownClub = ClubId(600)
      // Boards 1 and 2 ended a game in and after the period; board 3 has none finished.
      def board(number: Short) = ClubMatchBoard(ClubMatchId(3001L), number, None, false, None, false, 1, 1)
      def game(number: Short, end: Instant) =
        ClubMatchGame(
          matchId = ClubMatchId(3001L),
          board = number,
          team1IsWhite = true,
          gameIdOption = None,
          startTime = None,
          endTime = Some(end.getEpochSecond),
          winner = Some(BoardGameWinner.Team1),
          detail = None,
          team1Rating = None,
          team2Rating = None
        )
      for {
        _ <- Club.upsert(Club(unknownClub, Times.t0, ClubSlug("unknown-players"), "Unknown", None, None, None, None))
        _ <- ClubMatch.upsert(
          ClubMatch(
            matchId = ClubMatchId(3001L),
            name = "Match U",
            status = ClubMatchStatus.Finished,
            timeClass = TimeClass.Daily,
            startTime = Some(Times.t0),
            endTime = Some(Times.t3),
            boards = 3,
            team1ClubIdOption = Some(unknownClub),
            team1ScoreX2 = 4,
            team2ClubIdOption = None,
            team2ScoreX2 = 0,
            fetchedAt = Times.t3,
            processedBodyHash = None
          )
        )
        _       <- ClubMatchBoard.insertBatch(List(board(1), board(2), board(3)))
        _       <- ClubMatchGame.insertBatch(List(game(1, Times.t1), game(2, Times.t2)))
        period  <- answer(unknownClub, Some(Period(Times.t0, Times.t2)))
        allTime <- answer(unknownClub, None)
      } yield assertTrue(
        period.unidentifiedBoards == List(ClubMatchId(3001L)),
        allTime.unidentifiedBoards == List(ClubMatchId(3001L), ClubMatchId(3001L)),
        period.contributions.isEmpty,
        allTime.contributions.isEmpty
      )
    }

  private def testPeriodParsesBothDates = test("period reads a date or an instant for each end") {
    StatsApp.period(Some("2025-06-01"), Some("2025-07-01T00:00:00Z")).map { periodOption =>
      assertTrue(periodOption.contains(Period(Times.t0, Times.t1)))
    }
  }

  private def testPeriodAbsentIsAllTime = test("period with neither since nor until is all-time") {
    StatsApp.period(None, None).map(periodOption => assertTrue(periodOption.isEmpty))
  }

  private def testPeriodHalfGivenOrUnreadable =
    test("period refuses one of since and until without the other, and a date it can't read") {
      for {
        onlySince <- StatsApp.period(Some("2025-06-01"), None).flip
        onlyUntil <- StatsApp.period(None, Some("2025-06-01")).flip
        badDate   <- StatsApp.period(Some("not-a-date"), Some("2025-06-01")).flip
      } yield assertTrue(
        onlySince.getMessage == "Both 'since' and 'until' are required for period stats",
        onlyUntil.getMessage == onlySince.getMessage,
        badDate.getMessage.startsWith("Invalid 'since'")
      )
    }

  private def testPeriodMustRunForwards = test("period refuses a since that is not before its until") {
    for {
      empty    <- StatsApp.period(Some("2025-06-01"), Some("2025-06-01")).flip
      reversed <- StatsApp.period(Some("2025-07-01"), Some("2025-06-01")).flip
    } yield assertTrue(
      empty.getMessage.startsWith("'since' must be before 'until'"),
      reversed.getMessage.startsWith("'since' must be before 'until'")
    )
  }

  private def testPeriodDataLag = test("period refuses an until less than 12 hours before the app clock's now") {
    val asked = StatsApp.period(Some(Times.t0.toString), Some(Times.t2.toString))
    for {
      _       <- TestClock.setTime(Times.t2.plus(Duration.ofHours(12)).minusSeconds(1))
      tooSoon <- asked.either
      _       <- TestClock.setTime(Times.t2.plus(Duration.ofHours(12)))
      lagged  <- asked.either
    } yield assertTrue(
      tooSoon.left.exists(_.getMessage.startsWith("'until' must be at least 12 hours before now")),
      lagged.isRight
    )
  }
}
