package ccas.analysis.apps.history

import java.time.Instant

import zio.Chunk
import zio.http.URL
import zio.json.readJsonLinesAs
import zio.test.{assertTrue, Spec, ZIOSpecDefault}

import ccas.api.clubmatch.ApiDailyMatch
import ccas.api.misc.enums.{BoardGameWinner, ClubMatchStatus, GameResultDetail, TimeClass}
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug}
import ccas.api.player.ApiPlayerMatches.ApiPlayerMatch

object TestHistoryApp extends ZIOSpecDefault {
  override def spec: Spec[Any, Throwable] = suite("TestHistoryApp")(
    testClubMatchIdFromUrl,
    testBuildClubMatchRowFinished,
    testBuildClubMatchRowWithNoneClubId,
    testBuildClubMatchRowInProgress,
    testBuildClubMatchRowRegistered,
    testIsClubDailyMatchAcceptsOwnClub,
    testIsClubDailyMatchRejectsOtherClub,
    testIsClubDailyMatchRejectsLiveMatch,
    testIsClubDailyMatchCaseInsensitive,
    suiteNormalizeGameOutcome,
    suiteComputeScoreX2,
    suiteParseArgs
  )

  private def url(s: String): URL = URL.decode(s).toOption.get

  // --- ClubMatchId.fromUrl ---

  private def testClubMatchIdFromUrl = test("ClubMatchId.fromUrl extracts match ID from API URL") {
    val apiUrl = url("https://api.chess.com/pub/match/1650919")
    val id     = ClubMatchId.fromUrl(apiUrl)
    assertTrue(ClubMatchId.unwrap(id) == 1650919L)
  }

  // --- buildClubMatchRow ---

  private val matchFixture =
    readJsonLinesAs[ApiDailyMatch]("data/test/api/matchFinished.json").runHead.someOrFailException

  private val fetchedAt = Instant.parse("2026-01-01T00:00:00Z")

  private def testBuildClubMatchRowFinished = test("buildClubMatchRow correctly maps a finished match") {
    matchFixture.map { m =>
      val matchId           = ClubMatchId.fromUrl(m.`@id`)
      val team1ClubIdOption = Some(ClubId(100))
      val team2ClubIdOption = Some(ClubId(200))
      val row = HistoryBoardBuilder.buildClubMatchRow(matchId, m, team1ClubIdOption, team2ClubIdOption, fetchedAt)

      assertTrue(
        row.matchId == ClubMatchId(1650919),
        row.name == "TURK CHESS PLAYERS vs The Great British Empire. U1300 14.07.2024",
        row.status == ClubMatchStatus.Finished,
        row.timeClass == TimeClass.Daily,
        row.startTime.contains(Instant.ofEpochSecond(1720908242L)),
        row.endTime.contains(Instant.ofEpochSecond(1735309563L)),
        row.boards == 13,
        row.team1ClubIdOption == team1ClubIdOption,
        row.team1ScoreX2 == 20,
        row.team2ClubIdOption == team2ClubIdOption,
        row.team2ScoreX2 == 32,
        row.fetchedAt == fetchedAt
      )
    }
  }

  private def testBuildClubMatchRowWithNoneClubId =
    test("buildClubMatchRow passes through None club IDs") {
      matchFixture.map { m =>
        val matchId = ClubMatchId.fromUrl(m.`@id`)
        val row     = HistoryBoardBuilder.buildClubMatchRow(matchId, m, None, Some(ClubId(200)), fetchedAt)

        assertTrue(
          row.team1ClubIdOption.isEmpty,
          row.team2ClubIdOption.contains(ClubId(200))
        )
      }
    }

  private val inProgressFixture =
    readJsonLinesAs[ApiDailyMatch]("data/test/api/matchInProgress.json").runHead.someOrFailException

  private val registeredFixture =
    readJsonLinesAs[ApiDailyMatch]("data/test/api/matchRegistered.json").runHead.someOrFailException

  private def testBuildClubMatchRowInProgress =
    test("buildClubMatchRow maps in-progress match with no endTime/results") {
      inProgressFixture.map { m =>
        val matchId = ClubMatchId.fromUrl(m.`@id`)
        val row     = HistoryBoardBuilder.buildClubMatchRow(matchId, m, Some(ClubId(100)), None, fetchedAt)

        assertTrue(
          row.status == ClubMatchStatus.InProgress,
          row.startTime.isDefined,
          row.endTime.isEmpty
        )
      }
    }

  private def testBuildClubMatchRowRegistered = test("buildClubMatchRow maps registered match with optional startTime") {
    registeredFixture.map { m =>
      val matchId = ClubMatchId.fromUrl(m.`@id`)
      val row     = HistoryBoardBuilder.buildClubMatchRow(matchId, m, Some(ClubId(100)), None, fetchedAt)

      assertTrue(
        row.status == ClubMatchStatus.Registration,
        row.endTime.isEmpty
      )
    }
  }

  // --- isClubDailyMatch ---

  private def makePlayerMatch(clubUrl: String, idUrl: String): ApiPlayerMatch =
    ApiPlayerMatch(
      name = "test",
      url = url("https://www.chess.com/club/matches/123"),
      `@id` = url(idUrl),
      club = url(clubUrl),
      board = None
    )

  private def testIsClubDailyMatchAcceptsOwnClub = test("isClubDailyMatch accepts match for target club") {
    val m = makePlayerMatch(
      clubUrl = "https://api.chess.com/pub/club/devon-chess",
      idUrl = "https://api.chess.com/pub/match/1597947"
    )
    assertTrue(HistorySeeding.isClubDailyMatch(m, ClubSlug("devon-chess")))
  }

  private def testIsClubDailyMatchRejectsOtherClub = test("isClubDailyMatch rejects match for different club") {
    val m = makePlayerMatch(
      clubUrl = "https://api.chess.com/pub/club/other-club",
      idUrl = "https://api.chess.com/pub/match/1597947"
    )
    assertTrue(!HistorySeeding.isClubDailyMatch(m, ClubSlug("devon-chess")))
  }

  private def testIsClubDailyMatchRejectsLiveMatch = test("isClubDailyMatch rejects live match") {
    val m = makePlayerMatch(
      clubUrl = "https://api.chess.com/pub/club/devon-chess",
      idUrl = "https://api.chess.com/pub/match/live/1597947"
    )
    assertTrue(!HistorySeeding.isClubDailyMatch(m, ClubSlug("devon-chess")))
  }

  private def testIsClubDailyMatchCaseInsensitive = test("isClubDailyMatch is case-insensitive on club name") {
    val m = makePlayerMatch(
      clubUrl = "https://api.chess.com/pub/club/Devon-Chess",
      idUrl = "https://api.chess.com/pub/match/1597947"
    )
    assertTrue(HistorySeeding.isClubDailyMatch(m, ClubSlug("devon-chess")))
  }

  // ==========================================================================
  // Suite: normalizeGameOutcome
  // ==========================================================================

  private def suiteNormalizeGameOutcome = suite("normalizeGameOutcome")(
    testWhiteWinsWinnerIsWhitesTeam,
    testBlackWinsWinnerIsBlacksTeam,
    testDrawWinnerIsDraw,
    testNotPlayedBothNone,
    testAbortedNotPlayed,
    testFalseFlipsWinnerMapping,
    testFalseBlackWinsTeam1
  )

  private def testWhiteWinsWinnerIsWhitesTeam = test("white wins → winner is white's team, detail is loss reason") {
    val outcome = HistoryBoardBuilder.normalizeGameOutcome(
      whiteResult = Some(GameResultDetail.Win),
      blackResult = Some(GameResultDetail.Checkmated),
      whiteTeamIsTeam1 = true
    )
    assertTrue(
      outcome.winner.contains(BoardGameWinner.Team1),
      outcome.detail.contains(GameResultDetail.Checkmated)
    )
  }

  private def testBlackWinsWinnerIsBlacksTeam = test("black wins → winner is black's team, detail is loss reason") {
    val outcome = HistoryBoardBuilder.normalizeGameOutcome(
      whiteResult = Some(GameResultDetail.Resigned),
      blackResult = Some(GameResultDetail.Win),
      whiteTeamIsTeam1 = true
    )
    assertTrue(
      outcome.winner.contains(BoardGameWinner.Team2),
      outcome.detail.contains(GameResultDetail.Resigned)
    )
  }

  private def testAbortedNotPlayed =
    test("a game aborted on either side reads as not played, with Aborted as its detail") {
      val pairs = List(
        GameResultDetail.Aborted -> GameResultDetail.Aborted,
        GameResultDetail.Win     -> GameResultDetail.Aborted,
        GameResultDetail.Aborted -> GameResultDetail.Agreed
      )
      val outcomes = pairs.map { (white, black) =>
        HistoryBoardBuilder.normalizeGameOutcome(Some(white), Some(black), whiteTeamIsTeam1 = true)
      }
      assertTrue(outcomes.forall(_ == HistoryBoardBuilder.GameOutcome(None, Some(GameResultDetail.Aborted))))
    }

  private def testDrawWinnerIsDraw = test("draw → winner is Draw, detail is draw reason") {
    val outcome = HistoryBoardBuilder.normalizeGameOutcome(
      whiteResult = Some(GameResultDetail.Stalemate),
      blackResult = Some(GameResultDetail.Stalemate),
      whiteTeamIsTeam1 = true
    )
    assertTrue(
      outcome.winner.contains(BoardGameWinner.Draw),
      outcome.detail.contains(GameResultDetail.Stalemate)
    )
  }

  private def testNotPlayedBothNone = test("not played → both None") {
    val outcome =
      HistoryBoardBuilder.normalizeGameOutcome(whiteResult = None, blackResult = None, whiteTeamIsTeam1 = true)
    assertTrue(outcome.winner.isEmpty, outcome.detail.isEmpty)
  }

  private def testFalseFlipsWinnerMapping = test("whiteTeamIsTeam1=false flips winner mapping") {
    val outcome = HistoryBoardBuilder.normalizeGameOutcome(
      whiteResult = Some(GameResultDetail.Win),
      blackResult = Some(GameResultDetail.Timeout),
      whiteTeamIsTeam1 = false
    )
    assertTrue(
      outcome.winner.contains(BoardGameWinner.Team2),
      outcome.detail.contains(GameResultDetail.Timeout)
    )
  }

  private def testFalseBlackWinsTeam1 = test("whiteTeamIsTeam1=false black wins → Team1") {
    val outcome = HistoryBoardBuilder.normalizeGameOutcome(
      whiteResult = Some(GameResultDetail.Resigned),
      blackResult = Some(GameResultDetail.Win),
      whiteTeamIsTeam1 = false
    )
    assertTrue(
      outcome.winner.contains(BoardGameWinner.Team1),
      outcome.detail.contains(GameResultDetail.Resigned)
    )
  }

  // ==========================================================================
  // Suite: computeScoreX2
  // ==========================================================================

  private def suiteComputeScoreX2 = suite("computeScoreX2")(
    testTeam1WinsBothGames,
    testSplitResults,
    testBothDraws,
    testTeam1BannedTeam2Gets2PerGame,
    testTeam2BannedTeam1Gets2PerGame,
    testBothBannedEachGets1PerGame,
    testGameNotPlayedBothGet0,
    testOneGamePlayedOneNot
  )

  private def testTeam1WinsBothGames = test("normal scoring: team1 wins both games") {
    val score = HistoryBoardBuilder.computeScoreX2(
      game1Winner = Some(BoardGameWinner.Team1),
      game2Winner = Some(BoardGameWinner.Team1),
      team1FairPlay = false,
      team2FairPlay = false
    )
    assertTrue(score.team1 == 4, score.team2 == 0)
  }

  private def testSplitResults = test("normal scoring: split results") {
    val score = HistoryBoardBuilder.computeScoreX2(
      game1Winner = Some(BoardGameWinner.Team1),
      game2Winner = Some(BoardGameWinner.Team2),
      team1FairPlay = false,
      team2FairPlay = false
    )
    assertTrue(score.team1 == 2, score.team2 == 2)
  }

  private def testBothDraws = test("normal scoring: both draws") {
    val score = HistoryBoardBuilder.computeScoreX2(
      game1Winner = Some(BoardGameWinner.Draw),
      game2Winner = Some(BoardGameWinner.Draw),
      team1FairPlay = false,
      team2FairPlay = false
    )
    assertTrue(score.team1 == 2, score.team2 == 2)
  }

  private def testTeam1BannedTeam2Gets2PerGame = test("team1 banned: team2 gets 2 per game") {
    val score = HistoryBoardBuilder.computeScoreX2(
      game1Winner = Some(BoardGameWinner.Team2),
      game2Winner = Some(BoardGameWinner.Team2),
      team1FairPlay = true,
      team2FairPlay = false
    )
    assertTrue(score.team1 == 0, score.team2 == 4)
  }

  private def testTeam2BannedTeam1Gets2PerGame = test("team2 banned: team1 gets 2 per game") {
    val score = HistoryBoardBuilder.computeScoreX2(
      game1Winner = Some(BoardGameWinner.Team2),
      game2Winner = Some(BoardGameWinner.Team2),
      team1FairPlay = false,
      team2FairPlay = true
    )
    assertTrue(score.team1 == 4, score.team2 == 0)
  }

  private def testBothBannedEachGets1PerGame = test("both players banned: each gets 1 per game") {
    val score = HistoryBoardBuilder.computeScoreX2(
      game1Winner = Some(BoardGameWinner.Team1),
      game2Winner = Some(BoardGameWinner.Team1),
      team1FairPlay = true,
      team2FairPlay = true
    )
    assertTrue(score.team1 == 2, score.team2 == 2)
  }

  private def testGameNotPlayedBothGet0 = test("game not played: both get 0") {
    val score = HistoryBoardBuilder.computeScoreX2(
      game1Winner = None,
      game2Winner = None,
      team1FairPlay = false,
      team2FairPlay = false
    )
    assertTrue(score.team1 == 0, score.team2 == 0)
  }

  private def testOneGamePlayedOneNot = test("one game played, one not") {
    val score = HistoryBoardBuilder.computeScoreX2(
      game1Winner = Some(BoardGameWinner.Team1),
      game2Winner = None,
      team1FairPlay = false,
      team2FairPlay = false
    )
    assertTrue(score.team1 == 2, score.team2 == 0)
  }

  // --- parseArgs ---

  private def suiteParseArgs = suite("parseArgs")(
    test("no flags returns slugs with full=false, includeFinished=false and no refresh") {
      val parsed = HistoryApp.parseArgs(Chunk("club-a", "club-b"))
      assertTrue(parsed.exists { p =>
        p.slugs.toList == List(ClubSlug("club-a"), ClubSlug("club-b")) &&
        !p.full && !p.includeFinished && p.refreshMinHours.isEmpty
      })
    },
    test("--include-finished sets includeFinished and is stripped from slugs") {
      val parsed = HistoryApp.parseArgs(Chunk("club-a", "--include-finished"))
      assertTrue(parsed.exists { p =>
        p.slugs.toList == List(ClubSlug("club-a")) && p.includeFinished && !p.full && p.refreshMinHours.isEmpty
      })
    },
    test("--full sets full and is stripped from slugs") {
      val parsed = HistoryApp.parseArgs(Chunk("club-a", "--full"))
      assertTrue(parsed.exists { p =>
        p.slugs.toList == List(ClubSlug("club-a")) && p.full && p.refreshMinHours.isEmpty
      })
    },
    test("--refresh without hours returns Some(0) and strips flag") {
      val parsed = HistoryApp.parseArgs(Chunk("club-a", "--refresh", "--full"))
      assertTrue(parsed.exists { p =>
        p.slugs.toList == List(ClubSlug("club-a")) && p.full && p.refreshMinHours.contains(0)
      })
    },
    test("--refresh with hours returns Some(hours) and strips both") {
      val parsed = HistoryApp.parseArgs(Chunk("club-a", "--refresh", "24"))
      assertTrue(parsed.exists { p =>
        p.slugs.toList == List(ClubSlug("club-a")) && p.refreshMinHours.contains(24)
      })
    },
    test("--refresh at end of args returns Some(0)") {
      val parsed = HistoryApp.parseArgs(Chunk("club-a", "--refresh"))
      assertTrue(parsed.exists { p =>
        p.slugs.toList == List(ClubSlug("club-a")) && p.refreshMinHours.contains(0)
      })
    },
    test("--refresh followed by non-integer keeps next arg as positional") {
      val parsed = HistoryApp.parseArgs(Chunk("--refresh", "club-a"))
      assertTrue(parsed.exists { p =>
        p.slugs.toList == List(ClubSlug("club-a")) && p.refreshMinHours.contains(0)
      })
    },
    test("no positional slugs is an error") {
      val parsed = HistoryApp.parseArgs(Chunk("--full"))
      assertTrue(parsed.isLeft)
    }
  )
}
