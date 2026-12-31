package ccas.analysis.apps.recruitment

import java.time.{Duration, Instant}
import java.util.concurrent.TimeUnit

import com.augustnagro.magnum.sql
import org.postgresql.util.PSQLState
import zio.{durationInt, Clock, Promise, Ref, RIO, UIO, ZIO, ZLayer}
import zio.json.*
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault, ZTestLogger}

import ccas.analysis.apps.TestTimes
import ccas.analysis.apps.clubdata.ClubAdminResolver.AdminResolution
import ccas.analysis.apps.recruitment.RecruitmentFilterDefs.CheckAdminOfDiscoveredClub.{Candidate, FetchedAdminClub}
import ccas.analysis.apps.recruitment.RecruitmentTestSupport.*
import ccas.analysis.tables.*
import ccas.analysis.tables.subtypes.RecruitmentRunId
import ccas.api.club.ApiClub
import ccas.api.misc.enums.{ClubMatchStatus, PlayerStatusCategory, TimeClass}
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug, CountryCode, Elo, PlayerId, Username}
import ccas.api.player.ApiPlayer
import ccas.utils.ProgressDisplay
import ccas.utils.client.{ApiFetchFailure, BodyStore}
import ccas.utils.sql.{FailStatementDataSource, FreshSchemaLayer, HoldDataSource, PostgresClient, TestDbCleanup}
import ccas.utils.sql.FailStatementDataSource.Stage
import ccas.utils.sql.HoldDataSource.At
import ccas.utils.sql.PostgresClient.connectZIO

object TestRecruitmentFilterChain extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = suite("TestRecruitmentFilterChain")(
    suiteFilterChain
  ).provideShared(
    FreshSchemaLayer(schema = "test_recruitment_filter_chain", onInit = Tables.ensureTables),
    ZLayer.succeed(ProgressDisplay.make(enabled = false))
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock

  // ==========================================================================
  // Suite: Filter chain
  // ==========================================================================

  /** The outcome and reason stored for a single candidate, read back from the run's row. */
  private def evalSingle(
    responses: Map[String, String],
    criteria: RecruitmentCriteria,
    username: String = "alice"
  ): RIO[ProgressDisplay & PostgresClient & BodyStore, Option[Recorded]] =
    for {
      _          <- seedDb
      criteriaId <- seedCriteria(criteria)
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      client     <- fakeChessComClient(responses)
      _          <- evalCandidates(client, runId, List(Username.wrap(username)), criteria)
      rows       <- RecruitmentCandidate.selectByRun(runId)
    } yield rows.headOption.map(recordedOf)

  private def suiteFilterChain = suite("filter chain")(
    testRejectsClosedAccount,
    testClosedAccountRejectedWithoutReadingCountry,
    testRejectsByMinDaysSinceRegistration,
    testAcceptsPlayerMeetingMinDaysSinceRegistration,
    testRejectsByNationalityExcludeMode,
    testAcceptsPlayerNotInNationalityExcludeList,
    testRejectsByNationalityIncludeModeWhenNotInList,
    testAcceptsPlayerInNationalityIncludeList,
    testUnknownCountryIsNotListed,
    testAcceptsPlayerWithinEloRange,
    testFirstFailingCriterionIsRecorded,
    testDailyMinGamesFinishedCountsTeamMatchGames,
    testDailyMinGamesFinishedExcludesNonDailyGames,
    testDailyMinGamesFinishedExcludesAbortedGames,
    testDailyMinGamesFinishedCountsEveryDailyGame,
    testUnratedNoMoveTmTimeoutCounts,
    testNoArchivesStoreNoGameCount,
    testStatsRejectionsReadNoArchives,
    testZeroLimitRateRejectsWithoutArchives,
    testRateWithinLimitReadsNoArchives,
    testMinimumOfNoGamesReadsNoArchives,
    testZeroLimitCasualTimeoutRejectsLive,
    testZeroLimitTeamMatchTimeoutRejectsLive,
    testArchiveFetchFailureRecordedInApiFetchFailure,
    testExtractLastDailyTimeoutIgnoresNonDailyGames,
    testRejectsByDailyMaxHoursPerMove,
    testAcceptsPlayerWithinDailyMaxHoursPerMove,
    testRejectsByExcludeClubs,
    testRejectsWhenPlayerHasMatchAgainstTargetClub,
    testAcceptsWhenPlayerMatchesDontOverlapTargetClub,
    testRejectsByDaysSinceLastInvited,
    testGatherClubCandidatesExcludesExistingAndEvaluated,
    testGatherClubCandidatesExcludesAdminsWhenEnabled,
    testGatherClubCandidatesKeepsAdminsWhenDisabled,
    testCacheIsPopulatedAfterEvaluation,
    testFormerMemberRejectedWhenExcludeFormerMembersTrue,
    testFormerMemberAcceptedWhenExcludeFormerMembersFalse,
    testPlayerOnTheClubsSideOfABoardIsAFormerMember,
    testHiddenMemberActiveAgainIsAFormerMember,
    testOpenRowIsAFormerMember,
    testAdminOfSizableClubRejected,
    testAdminOfSmallClubAccepted,
    testAdminOfNewlyDiscoveredSizableClubRejected,
    testLateAdminCheckUsesTheCandidatesProfile,
    testListedCandidateIsAnAdminUnresolved,
    testRenamedCandidateHandsInNoProfile,
    testAdminOfNewlyDiscoveredSmallClubAccepted,
    testTwoCandidatesAdminsOfSameNewlyDiscoveredClub,
    testAdminsRejectedWhenAnotherAdminFails,
    testCandidateListedUnderANameTheyLeftIsRejected,
    testLateAdminCheckLookUpNamesTheClub,
    testLaterCandidateListedUnderANameTheyLeftIsRejected,
    testCandidateWhoseFormerNameAnswersForAnotherIsNotRejected,
    testCandidateWhoseLookUpFailedEarlierIsRejected,
    testStoreFailureStillRejectsListedCandidate,
    testLaterCandidateAfterStoreFailureIsChecked,
    testClubFailingTheGateIsFetchedOnce,
    testCandidateGivingARenamedClubsNewNameIsChecked,
    testClubFetchedUnderAFormerNameIsGatedOnItsOwnActivity,
    testStoredAdminOfAClubThatNeverPlayedPasses,
    testListedAdminOfAClubThatNeverPlayedPasses,
    testFormerAdminLeavesWhenAFormerNameIsFetched,
    testCandidateFindingAClubUnderANameItLeftIsChecked,
    testCandidateCheckedDuringAStoreWaitsForIt,
    testCandidateAlongsideAPartialStoreIsNotCheckedAgainstIt,
    testCandidateReadingAdminsDuringAPartialStoreIsNotCheckedAgainstThem
  )

  private def testRejectsClosedAccount = test("rejects closed account") {
    val responses = Map("player/alice" -> apiPlayerJson(playerId = 200, username = "alice", status = "closed"))
    for { recorded <- evalSingle(responses, makeCriteria()) } yield assertTrue(
      recorded.contains(rejectedFor(RejectionReason.AccountNotActive))
    )
  }

  private def testClosedAccountRejectedWithoutReadingCountry =
    test("a closed account is rejected as not active without its country being read") {
      // A country URL with no path, which the nationality check cannot read.
      val player = apiPlayerJson(playerId = 200, username = "alice", status = "closed")
        .replace("https://api.chess.com/pub/country/US", "https://api.chess.com")
      val criteria = makeCriteria().copy(nationalityCountries = countries("GB"))
      for {
        recorded <- evalSingle(Map("player/alice" -> player), criteria)
      } yield assertTrue(recorded.contains(rejectedFor(RejectionReason.AccountNotActive)))
    }

  private def testRejectsByMinDaysSinceRegistration = test("rejects by minDaysSinceRegistration") {
    // Player joined 5 days ago, config requires 30 days
    val recentJoin = Instant.now().minus(Duration.ofDays(5)).getEpochSecond
    val responses  = Map("player/alice" -> apiPlayerJson(playerId = 200, username = "alice", joined = recentJoin))
    val criteria   = makeCriteria().copy(minDaysSinceRegistration = Some(30))
    for { recorded <- evalSingle(responses, criteria) } yield assertTrue(
      recorded.contains(rejectedFor(RejectionReason.MinDaysSinceRegistration))
    )
  }

  private def testAcceptsPlayerMeetingMinDaysSinceRegistration =
    test("accepts player meeting minDaysSinceRegistration") {
      // Player joined 60 days ago, config requires 30 days
      val oldJoin   = Instant.now().minus(Duration.ofDays(60)).getEpochSecond
      val responses = Map("player/alice" -> apiPlayerJson(playerId = 200, username = "alice", joined = oldJoin))
      val criteria  = makeCriteria().copy(minDaysSinceRegistration = Some(30))
      for { recorded <- evalSingle(responses, criteria) } yield assertTrue(recorded.contains(passed))
    }

  private def countries(codes: String*): List[CountryCode] = codes.map(CountryCode(_)).toList

  private def testRejectsByNationalityExcludeMode = test("rejects by nationality exclude mode") {
    val responses = Map("player/alice" -> apiPlayerJson(playerId = 200, username = "alice", country = "GB"))
    val criteria  = makeCriteria().copy(nationalityExclude = true, nationalityCountries = countries("GB", "FR"))
    for { recorded <- evalSingle(responses, criteria) } yield assertTrue(
      recorded.contains(rejectedFor(RejectionReason.Nationality))
    )
  }

  private def testAcceptsPlayerNotInNationalityExcludeList = test("accepts player not in nationality exclude list") {
    val responses = Map("player/alice" -> apiPlayerJson(playerId = 200, username = "alice", country = "DE"))
    val criteria  = makeCriteria().copy(nationalityExclude = true, nationalityCountries = countries("GB", "FR"))
    for { recorded <- evalSingle(responses, criteria) } yield assertTrue(recorded.contains(passed))
  }

  private def testRejectsByNationalityIncludeModeWhenNotInList =
    test("rejects by nationality include mode when not in list") {
      val responses = Map("player/alice" -> apiPlayerJson(playerId = 200, username = "alice", country = "DE"))
      val criteria  = makeCriteria().copy(nationalityExclude = false, nationalityCountries = countries("GB", "FR"))
      for { recorded <- evalSingle(responses, criteria) } yield assertTrue(
        recorded.contains(rejectedFor(RejectionReason.Nationality))
      )
    }

  private def testAcceptsPlayerInNationalityIncludeList = test("accepts player in nationality include list") {
    val responses = Map("player/alice" -> apiPlayerJson(playerId = 200, username = "alice", country = "FR"))
    val criteria  = makeCriteria().copy(nationalityExclude = false, nationalityCountries = countries("GB", "FR"))
    for { recorded <- evalSingle(responses, criteria) } yield assertTrue(recorded.contains(passed))
  }

  // `ZZ` stands for a code Chess.com adds after `CountryCode` was written.
  private def testUnknownCountryIsNotListed = test("a player from a country we don't know is not listed") {
    val responses = Map("player/alice" -> apiPlayerJson(playerId = 200, username = "alice", country = "ZZ"))
    val criteria  = makeCriteria().copy(nationalityCountries = countries("GB"))
    for {
      excluding <- evalSingle(responses, criteria.copy(nationalityExclude = true))
      requiring <- evalSingle(responses, criteria.copy(nationalityExclude = false))
    } yield assertTrue(
      excluding.contains(passed),
      requiring.contains(rejectedFor(RejectionReason.Nationality))
    )
  }

  private def testAcceptsPlayerWithinEloRange = test("accepts player within Elo range") {
    val responses = Map(
      "player/alice"       -> apiPlayerJson(200, "alice"),
      "player/alice/stats" -> apiPlayerStatsJson(dailyElo = 1500)
    )
    val criteria = makeCriteria().copy(dailyMinElo = Some(Elo(1000)), dailyMaxElo = Some(Elo(2000)))
    for { recorded <- evalSingle(responses, criteria) } yield assertTrue(recorded.contains(passed))
  }

  private def testFirstFailingCriterionIsRecorded =
    test("the first failing criterion within a filter is the one recorded") {
      val responses = Map(
        "player/alice"       -> apiPlayerJson(200, "alice"),
        "player/alice/stats" -> apiPlayerStatsJson(dailyElo = 1200, timeoutPct = 15.0)
      )
      val criteria = makeCriteria().copy(dailyMinElo = Some(Elo(1600)), dailyMaxTimeoutPercent = Some(10.0))
      for {
        recorded <- evalSingle(responses, criteria)
      } yield assertTrue(recorded.contains(rejectedFor(RejectionReason.DailyMinElo)))
    }

  private def testDailyMinGamesFinishedCountsTeamMatchGames =
    test("dailyMinGamesFinished counts team match games from archives") {
      // Archive has 2 TM games + 1 non-TM game = 3 daily games in 90d window
      val now        = Instant.now()
      val recent     = now.minus(Duration.ofDays(10)).getEpochSecond
      val archiveKey = currentMonthArchiveKey("alice", now)
      val games = List(
        archiveGameJson(
          white = "alice",
          black = "bob",
          endTime = recent,
          matchUrl = Some("https://api.chess.com/pub/match/111")
        ),
        archiveGameJson(
          white = "carol",
          black = "alice",
          whiteResult = "checkmated",
          blackResult = "win",
          endTime = recent,
          matchUrl = Some("https://api.chess.com/pub/match/222")
        ),
        archiveGameJson(white = "alice", black = "dave", endTime = recent)
      )
      val responses = Map(
        "player/alice"       -> apiPlayerJson(200, "alice"),
        "player/alice/stats" -> apiPlayerStatsJson(wins = 100, losses = 50, draws = 10),
        archiveKey           -> archiveJson(games)
      )
      // Require 3 games — should pass because TM games are included
      val criteria = makeCriteria().copy(dailyMinGamesFinished = Some(3))
      for { recorded <- evalSingle(responses, criteria) } yield assertTrue(recorded.contains(passed))
    }

  private def testDailyMinGamesFinishedExcludesNonDailyGames =
    test("dailyMinGamesFinished excludes non-daily games from archives") {
      val now        = Instant.now()
      val recent     = now.minus(Duration.ofDays(10)).getEpochSecond
      val archiveKey = currentMonthArchiveKey("alice", now)
      val games = List(
        archiveGameJson(white = "alice", black = "bob", endTime = recent, timeClass = "daily"),
        archiveGameJson(white = "alice", black = "carol", endTime = recent, timeClass = "blitz"),
        archiveGameJson(white = "alice", black = "dave", endTime = recent, timeClass = "rapid")
      )
      val responses = Map(
        "player/alice"       -> apiPlayerJson(200, "alice"),
        "player/alice/stats" -> apiPlayerStatsJson(wins = 100, losses = 50, draws = 10),
        archiveKey           -> archiveJson(games)
      )
      // Only 1 daily game in archives — require 2, should reject
      val criteria = makeCriteria().copy(dailyMinGamesFinished = Some(2))
      for { recorded <- evalSingle(responses, criteria) } yield assertTrue(
        recorded.contains(rejectedFor(RejectionReason.DailyMinGamesFinished))
      )
    }

  private def testDailyMinGamesFinishedExcludesAbortedGames =
    test("dailyMinGamesFinished excludes aborted games from archives") {
      val now        = Instant.now()
      val recent     = now.minus(Duration.ofDays(10)).getEpochSecond
      val archiveKey = currentMonthArchiveKey("alice", now)
      val games = List(
        archiveGameJson(white = "alice", black = "bob", endTime = recent),
        archiveGameJson(
          white = "alice",
          black = "carol",
          whiteResult = "aborted",
          blackResult = "aborted",
          endTime = recent
        )
      )
      val responses = Map(
        "player/alice"       -> apiPlayerJson(200, "alice"),
        "player/alice/stats" -> apiPlayerStatsJson(wins = 100, losses = 50, draws = 10),
        archiveKey           -> archiveJson(games)
      )
      // Only 1 played daily game — require 2, should reject
      val criteria = makeCriteria().copy(dailyMinGamesFinished = Some(2))
      for { recorded <- evalSingle(responses, criteria) } yield assertTrue(
        recorded.contains(rejectedFor(RejectionReason.DailyMinGamesFinished))
      )
    }

  private def testDailyMinGamesFinishedCountsEveryDailyGame =
    test("dailyMinGamesFinished counts casual and chess960 daily games, and ones nobody moved in (#476)") {
      val now    = Instant.now()
      val recent = now.minus(Duration.ofDays(10)).getEpochSecond
      // The fixture's PGN is empty: nobody moved in any of these.
      val games = List(
        archiveGameJson(white = "alice", black = "bob", endTime = recent, rated = false),
        archiveGameJson(white = "alice", black = "carol", endTime = recent, rules = "chess960")
      )
      val responses = Map(
        "player/alice"                       -> apiPlayerJson(200, "alice"),
        "player/alice/stats"                 -> apiPlayerStatsJson(),
        currentMonthArchiveKey("alice", now) -> archiveJson(games)
      )
      val criteria = makeCriteria().copy(dailyMinGamesFinished = Some(2))
      for { recorded <- evalSingle(responses, criteria) } yield assertTrue(recorded.contains(passed))
    }

  private def testUnratedNoMoveTmTimeoutCounts =
    test("an unrated team-match timeout in a game nobody moved in counts towards dailyMaxTmTimeoutPercent (#476)") {
      val now    = Instant.now()
      val recent = now.minus(Duration.ofDays(10)).getEpochSecond
      val games = List(
        archiveGameJson(
          white = "alice",
          black = "bob",
          whiteResult = "timeout",
          blackResult = "win",
          endTime = recent,
          matchUrl = Some("https://api.chess.com/pub/match/111"),
          rated = false
        ),
        archiveGameJson(
          white = "alice",
          black = "carol",
          endTime = recent,
          matchUrl = Some("https://api.chess.com/pub/match/222")
        )
      )
      val responses = Map(
        "player/alice"                       -> apiPlayerJson(200, "alice"),
        "player/alice/stats"                 -> apiPlayerStatsJson(),
        currentMonthArchiveKey("alice", now) -> archiveJson(games)
      )
      val criteria = makeCriteria().copy(dailyMaxTmTimeoutPercent = Some(5.0))
      for { recorded <- evalSingle(responses, criteria) } yield assertTrue(
        recorded.contains(rejectedFor(RejectionReason.DailyMaxTmTimeoutPercent))
      )
    }

  /** Alice, whose only timeout in the window is `game`, by Chess.com's rate never timed out. */
  private def aliceTimedOutOnlyIn(game: Instant => String): Map[String, String] = {
    val now = Instant.now()
    Map(
      "player/alice"                       -> apiPlayerJson(200, "alice"),
      "player/alice/stats"                 -> apiPlayerStatsJson(timeoutPct = 0.0),
      currentMonthArchiveKey("alice", now) -> archiveJson(List(game(now.minus(Duration.ofDays(10)))))
    )
  }

  private val zeroDailyTolerance = makeCriteria().copy(dailyMaxTimeoutPercent = Some(0.0))

  private def testZeroLimitCasualTimeoutRejectsLive =
    test(
      "at a daily timeout limit of 0, a casual timeout that Chess.com's rate leaves out rejects in the run that finds it"
    ) {
      val responses = aliceTimedOutOnlyIn { ended =>
        archiveGameJson(
          white = "alice",
          black = "bob",
          whiteResult = "timeout",
          blackResult = "win",
          endTime = ended.getEpochSecond,
          rated = false
        )
      }
      for { recorded <- evalSingle(responses, zeroDailyTolerance) } yield assertTrue(
        recorded.contains(rejectedFor(RejectionReason.RecentDailyTimeout))
      )
    }

  private def testZeroLimitTeamMatchTimeoutRejectsLive =
    test("at a daily timeout limit of 0, an unrated team-match timeout counts too") {
      val responses = aliceTimedOutOnlyIn { ended =>
        archiveGameJson(
          white = "alice",
          black = "bob",
          whiteResult = "timeout",
          blackResult = "win",
          endTime = ended.getEpochSecond,
          matchUrl = Some("https://api.chess.com/pub/match/111"),
          rated = false
        )
      }
      for { recorded <- evalSingle(responses, zeroDailyTolerance) } yield assertTrue(
        recorded.contains(rejectedFor(RejectionReason.RecentDailyTimeout))
      )
    }

  private def testNoArchivesStoreNoGameCount =
    test("a daily stats check that reads no archives stores no game count, which a later minimum can't reject from") {
      val responses = Map(
        "player/alice"       -> apiPlayerJson(200, "alice"),
        "player/alice/stats" -> apiPlayerStatsJson(wins = 5, losses = 0, draws = 0)
      )
      val criteria = makeCriteria()
      for {
        _         <- evalSingle(responses, criteria)
        cachedRow <- PlayerRecruitmentCache.selectId(pid0).someOrFailException
        now       <- Clock.instant
        laterCheck = FigureCheck(cachedRow, criteria.copy(dailyMinGamesFinished = Some(20)), now)
      } yield assertTrue(
        cachedRow.dailyGamesFinished.isEmpty,
        FigureCriterion.firstFromCache(laterCheck).isEmpty
      )
    }

  /** Alice with these stats, and archives nobody can read: an evaluation that asks for one ends as an `Error`. */
  private def aliceWithUnreadableArchives(statsJson: String): Map[String, String] =
    archivesInWindow("alice", Instant.now(), "NOT VALID JSON") ++ Map(
      "player/alice"       -> apiPlayerJson(200, "alice"),
      "player/alice/stats" -> statsJson
    )

  private def testStatsRejectionsReadNoArchives =
    test("a candidate the daily stats rule out has no game archive read (#718)") {
      // The minimum of games needs the archives of whoever the stats let through.
      val criteria = makeCriteria().copy(
        dailyMinElo = Some(Elo(1000)),
        dailyMinScoreRate = Some(0.5),
        dailyMaxTimeoutPercent = Some(10.0),
        dailyMaxHoursPerMove = Some(24),
        dailyMinGamesFinished = Some(1)
      )
      val ruledOut = List(
        apiPlayerStatsJson(dailyElo = 999)                 -> RejectionReason.DailyMinElo,
        apiPlayerStatsJson(wins = 0, losses = 9)           -> RejectionReason.DailyMinScoreRate,
        apiPlayerStatsJson(timeoutPct = 15.0)              -> RejectionReason.DailyMaxTimeoutPercent,
        apiPlayerStatsJson(timePerMove = 24 * 60 * 60 + 1) -> RejectionReason.DailyMaxHoursPerMove
      )
      for {
        letThrough <- evalSingle(aliceWithUnreadableArchives(apiPlayerStatsJson()), criteria)
        recorded <- ZIO.foreach(ruledOut) { (statsJson, _) =>
          evalSingle(aliceWithUnreadableArchives(statsJson), criteria)
        }
      } yield assertTrue(
        letThrough.contains((CandidateOutcome.Error, None)), // a read shows, so none was made for the rest
        recorded == ruledOut.map((_, reason) => Some(rejectedFor(reason)))
      )
    }

  private def testZeroLimitRateRejectsWithoutArchives =
    test("at a daily timeout limit of 0, a rate above 0 rejects without reading the archives") {
      val responses = aliceWithUnreadableArchives(apiPlayerStatsJson(timeoutPct = 4.0))
      for { recorded <- evalSingle(responses, zeroDailyTolerance) } yield assertTrue(
        recorded.contains(rejectedFor(RejectionReason.DailyMaxTimeoutPercent))
      )
    }

  private def testRateWithinLimitReadsNoArchives =
    test("a timeout rate within the limit reads no archives when no limit needs them") {
      val responses = aliceWithUnreadableArchives(apiPlayerStatsJson(timeoutPct = 3.0))
      val criteria  = makeCriteria().copy(dailyMaxTimeoutPercent = Some(5.0))
      for { recorded <- evalSingle(responses, criteria) } yield assertTrue(recorded.contains(passed))
    }

  private def testMinimumOfNoGamesReadsNoArchives =
    test("a minimum of 0 daily games, which rejects nobody, reads no archives") {
      val responses = aliceWithUnreadableArchives(apiPlayerStatsJson())
      val criteria  = makeCriteria().copy(dailyMinGamesFinished = Some(0))
      for { recorded <- evalSingle(responses, criteria) } yield assertTrue(recorded.contains(passed))
    }

  private def testArchiveFetchFailureRecordedInApiFetchFailure =
    test("archive fetch failure is recorded in ApiFetchFailure") {
      val now        = Instant.now()
      val archiveKey = currentMonthArchiveKey("alice", now)
      val responses = Map(
        "player/alice"       -> apiPlayerJson(200, "alice"),
        "player/alice/stats" -> apiPlayerStatsJson(wins = 100, losses = 50, draws = 10),
        archiveKey           -> "NOT VALID JSON"
      )
      // dailyMinGamesFinished triggers archive fetch
      val criteria = makeCriteria().copy(dailyMinGamesFinished = Some(1))
      for {
        _          <- seedDb
        criteriaId <- seedCriteria(criteria)
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
        client     <- fakeChessComClient(responses)
        _          <- evalCandidates(client, runId, List(Username.wrap("alice")), criteria)
        failures   <- ApiFetchFailure.selectRecent(now.minus(Duration.ofMinutes(1)))
        cands      <- RecruitmentCandidate.selectByRun(runId)
      } yield assertTrue(
        failures.nonEmpty,
        failures.exists(_.errorType == "JsonDecodingException"),
        cands.head.outcome == CandidateOutcome.Error
      )
    }

  private def testExtractLastDailyTimeoutIgnoresNonDailyGames =
    test("extractLastDailyTimeout ignores non-daily timeClass games") {
      val now        = Instant.now()
      val recent     = now.minus(Duration.ofDays(10)).getEpochSecond
      val archiveKey = currentMonthArchiveKey("alice", now)
      val games = List(
        // Blitz timeout — should NOT count as lastDailyTimeoutAt
        archiveGameJson(
          white = "alice",
          black = "bob",
          whiteResult = "timeout",
          blackResult = "win",
          endTime = recent,
          timeClass = "blitz"
        ),
        // Daily win — no timeout
        archiveGameJson(white = "alice", black = "carol", endTime = recent, timeClass = "daily")
      )
      val responses = Map(
        "player/alice"       -> apiPlayerJson(200, "alice"),
        "player/alice/stats" -> apiPlayerStatsJson(),
        archiveKey           -> archiveJson(games)
      )
      // dailyMinGamesFinished triggers archive fetch
      val criteria = makeCriteria().copy(dailyMinGamesFinished = Some(1))
      for {
        _          <- seedDb
        criteriaId <- seedCriteria(criteria)
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
        client     <- fakeChessComClient(responses)
        _          <- evalCandidates(client, runId, List(Username.wrap("alice")), criteria)
        cache      <- PlayerRecruitmentCache.selectId(pid0)
      } yield assertTrue(
        cache.flatMap(_.dailyGamesFinished).contains(1), // the daily win, so the archives were read
        cache.flatMap(_.lastDailyTimeoutAt).isEmpty      // blitz timeout should not be stored
      )
    }

  private def testRejectsByDailyMaxHoursPerMove = test("rejects by dailyMaxHoursPerMove") {
    val responses = Map(
      "player/alice"       -> apiPlayerJson(200, "alice"),
      "player/alice/stats" -> apiPlayerStatsJson(timePerMove = 86400) // 24 hours
    )
    val criteria = makeCriteria().copy(dailyMaxHoursPerMove = Some(12))
    for { recorded <- evalSingle(responses, criteria) } yield assertTrue(
      recorded.contains(rejectedFor(RejectionReason.DailyMaxHoursPerMove))
    )
  }

  private def testAcceptsPlayerWithinDailyMaxHoursPerMove = test("accepts player within dailyMaxHoursPerMove") {
    val responses = Map(
      "player/alice"       -> apiPlayerJson(200, "alice"),
      "player/alice/stats" -> apiPlayerStatsJson(timePerMove = 36000) // 10 hours
    )
    val criteria = makeCriteria().copy(dailyMaxHoursPerMove = Some(12))
    for { recorded <- evalSingle(responses, criteria) } yield assertTrue(recorded.contains(passed))
  }

  private def testRejectsByExcludeClubs = test("rejects by excludeClubs") {
    val bannedClubId = ClubId(777)
    val responses = Map(
      "player/alice"       -> apiPlayerJson(200, "alice"),
      "player/alice/clubs" -> apiPlayerClubsJson(List("good-club", "banned-club"))
    )
    val criteria = makeCriteria(excludeClubs = List(bannedClubId))
    for {
      _ <- seedDb
      _ <- Club.upsert(Club(bannedClubId, Times.t0, ClubSlug("banned-club"), "Banned Club", None, None, None, None))
      criteriaId <- seedCriteria(criteria)
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      client     <- fakeChessComClient(responses)
      _          <- evalCandidates(client, runId, List(Username.wrap("alice")), criteria)
      cands      <- RecruitmentCandidate.selectByRun(runId)
    } yield assertTrue(recordedOf(cands.head) == rejectedFor(RejectionReason.ExcludeClubs))
  }

  private def testRejectsWhenPlayerHasMatchAgainstTargetClub =
    test("rejects when player has match against target club") {
      val matchId = "https://api.chess.com/pub/match/12345"
      val responses = Map(
        "player/alice"            -> apiPlayerJson(200, "alice"),
        "player/alice/matches"    -> apiPlayerMatchesJson(registeredIds = List(matchId)),
        s"club/$clubSlug/matches" -> apiClubMatchesJson(registeredIds = List(matchId))
      )
      for { recorded <- evalSingle(responses, makeCriteria()) } yield assertTrue(
        recorded.contains(rejectedFor(RejectionReason.InClubMatch))
      )
    }

  private def testAcceptsWhenPlayerMatchesDontOverlapTargetClub =
    test("accepts when player matches don't overlap target club") {
      val responses = Map(
        "player/alice"            -> apiPlayerJson(200, "alice"),
        "player/alice/matches"    -> apiPlayerMatchesJson(registeredIds = List("https://api.chess.com/pub/match/999")),
        s"club/$clubSlug/matches" -> apiClubMatchesJson(registeredIds = List("https://api.chess.com/pub/match/888"))
      )
      for { recorded <- evalSingle(responses, makeCriteria()) } yield assertTrue(recorded.contains(passed))
    }

  private def testRejectsByDaysSinceLastInvited = test("rejects by daysSinceLastInvited") {
    val criteria = makeCriteria().copy(daysSinceLastInvited = Some(30))
    for {
      _          <- seedDb
      criteriaId <- seedCriteria(criteria)
      // Seed player row for FK constraint
      _ <- seedPlayer(pid0)
      // Create a prior run with alice invited recently
      priorRunId <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Instant.now(), None, None, None)
      _ <- RecruitmentCandidate.insertIfNew(
        RecruitmentCandidate(priorRunId, pid0, Instant.now(), CandidateOutcome.Invited, None, None, None)
      )
      // Now evaluate alice again
      runId  <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      client <- fakeChessComClient(Map("player/alice" -> apiPlayerJson(200, "alice")))
      _      <- evalCandidates(client, runId, List(Username("alice")), criteria)
      cands  <- RecruitmentCandidate.selectByRun(runId)
    } yield assertTrue(recordedOf(cands.head) == rejectedFor(RejectionReason.DaysSinceLastInvited))
  }

  private def testGatherClubCandidatesExcludesExistingAndEvaluated =
    test("gatherClubCandidates excludes existing and evaluated usernames") {
      val responses = Map(
        "club/source-club" -> apiClubJson(sourceClubId.value, "source-club"),
        "club/source-club/members" -> apiClubMembersJson(
          List(
            ("existing-member", Times.t0.getEpochSecond),
            ("already-evaluated", Times.t0.getEpochSecond),
            ("fresh-candidate", Times.t0.getEpochSecond)
          )
        )
      )

      for {
        client <- fakeChessComClient(responses)
        candidates <- RecruitmentExplore.gatherClubCandidates(
          client = client,
          clubSlug = ClubSlug("source-club"),
          excludeSourceAdmins = false,
          existingUsernames = Set(Username("existing-member")),
          evaluatedUsernames = Set(Username("already-evaluated"))
        )
      } yield assertTrue(
        candidates == List(Username("fresh-candidate"))
      )
    }

  private def testGatherClubCandidatesExcludesAdminsWhenEnabled =
    test("gatherClubCandidates excludes admins when enabled") {
      val responses = Map(
        "club/source-club" -> apiClubJson(
          clubId = sourceClubId.value,
          slug = "source-club",
          admins = List("admin-user")
        ),
        "club/source-club/members" -> apiClubMembersJson(
          List(
            ("admin-user", Times.t0.getEpochSecond),
            ("regular-user", Times.t0.getEpochSecond)
          )
        )
      )

      for {
        client <- fakeChessComClient(responses)
        candidates <- RecruitmentExplore.gatherClubCandidates(
          client = client,
          clubSlug = ClubSlug("source-club"),
          excludeSourceAdmins = true,
          existingUsernames = Set.empty,
          evaluatedUsernames = Set.empty
        )
      } yield assertTrue(
        candidates.size == 1,
        candidates.head == Username("regular-user")
      )
    }

  private def testGatherClubCandidatesKeepsAdminsWhenDisabled =
    test("gatherClubCandidates keeps admins when disabled") {
      val responses = Map(
        "club/source-club" -> apiClubJson(
          clubId = sourceClubId.value,
          slug = "source-club",
          admins = List("admin-user")
        ),
        "club/source-club/members" -> apiClubMembersJson(
          List(
            ("admin-user", Times.t0.getEpochSecond),
            ("regular-user", Times.t0.getEpochSecond)
          )
        )
      )

      for {
        client <- fakeChessComClient(responses)
        candidates <- RecruitmentExplore.gatherClubCandidates(
          client = client,
          clubSlug = ClubSlug("source-club"),
          excludeSourceAdmins = false,
          existingUsernames = Set.empty,
          evaluatedUsernames = Set.empty
        )
      } yield assertTrue(
        candidates.size == 2,
        candidates.toSet == Set(Username("admin-user"), Username("regular-user"))
      )
    }

  private def testCacheIsPopulatedAfterEvaluation = test("cache is populated after evaluation") {
    val responses = Map("player/alice" -> apiPlayerJson(200, "alice"))
    val criteria  = makeCriteria()
    for {
      _          <- seedDb
      criteriaId <- seedCriteria(criteria)
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      client     <- fakeChessComClient(responses)
      _          <- evalCandidates(client, runId, List(Username("alice")), criteria)
      cached     <- PlayerRecruitmentCache.selectId(pid0)
    } yield assertTrue(
      cached.isDefined,
      cached.get.clubCount.contains(0),
      cached.get.ongoingGames.contains(0),
      cached.get.dailyElo.contains(1200),
      cached.get.lastDailyTimeoutAt.isEmpty,
      cached.get.lastTmTimeoutAt.isEmpty
    )
  }

  private def testFormerMemberRejectedWhenExcludeFormerMembersTrue =
    test("former member rejected when excludeFormerMembers = true") {
      val responses = Map("player/alice" -> apiPlayerJson(200, "alice"))
      val criteria  = makeCriteria(excludeFormerMembers = true)
      for {
        _          <- seedDb
        criteriaId <- seedCriteria(criteria)
        // Seed alice as a former member of the club (player row needed for FK)
        _ <- seedPlayer(pid0)
        _ <- ClubMember.insertBatch(
          List(
            ClubMember(
              clubId = clubId,
              playerId = pid0,
              since = Times.t0,
              lastSeen = Some(Times.t0),
              until = Some(Times.t1),
              lastListed = None,
              firstSeen = None,
              lastAbsent = None
            )
          )
        )
        runId  <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
        client <- fakeChessComClient(responses)
        _      <- evalCandidates(client, runId, List(Username("alice")), criteria)
        cands  <- RecruitmentCandidate.selectByRun(runId)
      } yield assertTrue(recordedOf(cands.head) == rejectedFor(RejectionReason.FormerMember))
    }

  private def testFormerMemberAcceptedWhenExcludeFormerMembersFalse =
    test("former member accepted when excludeFormerMembers = false") {
      val responses = Map("player/alice" -> apiPlayerJson(200, "alice"))
      val criteria  = makeCriteria(excludeFormerMembers = false)
      for {
        _          <- seedDb
        criteriaId <- seedCriteria(criteria)
        // Seed alice as a former member of the club
        _ <- seedPlayer(pid0)
        _ <- ClubMember.insertBatch(
          List(
            ClubMember(
              clubId = clubId,
              playerId = pid0,
              since = Times.t0,
              lastSeen = Some(Times.t0),
              until = Some(Times.t1),
              lastListed = None,
              firstSeen = None,
              lastAbsent = None
            )
          )
        )
        runId  <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
        client <- fakeChessComClient(responses)
        _      <- evalCandidates(client, runId, List(Username("alice")), criteria)
        cands  <- RecruitmentCandidate.selectByRun(runId)
      } yield assertTrue(cands.head.outcome == CandidateOutcome.Deferred)
    }

  /** History records no row for a membership only a match shows (ADR 0023). */
  private def testPlayerOnTheClubsSideOfABoardIsAFormerMember =
    test("a player who sat on the club's side of a board, with no row, is rejected as a former member") {
      val responses = Map("player/alice" -> apiPlayerJson(200, "alice"))
      val criteria  = makeCriteria(excludeFormerMembers = true)
      val board = connectZIO {
        sql"""INSERT INTO club_match (match_id, name, status, time_class, start_time, boards, team1_club_id,
                team1_score_x2, team2_club_id, team2_score_x2, fetched_at)
              VALUES (941001, 'A match', 'Finished', 'Daily', ${Times.t0}, 1, NULL, 2, $clubId, 2, now())""".update.run()
        sql"""INSERT INTO club_match_board (match_id, board, team1_player_id, team1_fair_play, team2_player_id,
                team2_fair_play, team1_score_x2, team2_score_x2)
              VALUES (941001, 1, NULL, false, $pid0, false, 2, 2)""".update.run()
      }
      (for {
        _          <- seedDb
        criteriaId <- seedCriteria(criteria)
        _          <- seedPlayer(pid0)
        _          <- board
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
        client     <- fakeChessComClient(responses)
        _          <- evalCandidates(client, runId, List(Username("alice")), criteria)
        cands      <- RecruitmentCandidate.selectByRun(runId)
      } yield assertTrue(recordedOf(cands.head) == rejectedFor(RejectionReason.FormerMember))).ensuring(
        TestDbCleanup.clearMatches.orDie
      )
    }

  /** A player whose account reopened, and who left the club before any reconcile saw them back, keeps the row the
    * closure hid (ADR 0022).
    */
  private def testHiddenMemberActiveAgainIsAFormerMember =
    test("a player a closed account hid is rejected as a former member once the account is active again") {
      val responses = Map("player/alice" -> apiPlayerJson(200, "alice"))
      val criteria  = makeCriteria(excludeFormerMembers = true)
      val closed = Player(
        playerId = pid0,
        joined = Times.t0,
        username = Username("alice"),
        status = PlayerStatusCategory.Closed,
        title = None,
        since = Times.t1
      )
      val hidden = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0).hidden(Times.t1)
      for {
        _          <- seedDb
        criteriaId <- seedCriteria(criteria)
        _          <- Player.insertIfNew(closed)
        _          <- ClubMember.insertBatch(List(hidden))
        runId <- RecruitmentRun.insert(
          clubId = clubId,
          criteriaId = criteriaId,
          trigger = RunTrigger.Cli,
          startedAt = Times.t0,
          target = None,
          jobRunIdOption = None,
          countedFrom = None
        )
        former <- RecruitmentApp.formerMembersOf(clubId)
        client <- fakeChessComClient(responses)
        _      <- evalCandidates(client, runId, List(Username("alice")), criteria)
        cands  <- RecruitmentCandidate.selectByRun(runId)
      } yield assertTrue(
        former.contains(pid0),
        recordedOf(cands.head) == rejectedFor(RejectionReason.FormerMember)
      )
    }

  private def testOpenRowIsAFormerMember =
    test("a player with an open row in the club is rejected as a former member") {
      val responses = Map("player/alice" -> apiPlayerJson(200, "alice"))
      val criteria  = makeCriteria(excludeFormerMembers = true)
      for {
        _          <- seedDb
        criteriaId <- seedCriteria(criteria)
        _          <- seedPlayer(pid0)
        _ <- ClubMember.insertBatch(List(ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0)))
        runId <- RecruitmentRun.insert(
          clubId = clubId,
          criteriaId = criteriaId,
          trigger = RunTrigger.Cli,
          startedAt = Times.t0,
          target = None,
          jobRunIdOption = None,
          countedFrom = None
        )
        former <- RecruitmentApp.formerMembersOf(clubId)
        client <- fakeChessComClient(responses)
        _      <- evalCandidates(client, runId, List(Username("alice")), criteria)
        cands  <- RecruitmentCandidate.selectByRun(runId)
      } yield assertTrue(
        former.contains(pid0),
        recordedOf(cands.head) == rejectedFor(RejectionReason.FormerMember)
      )
    }

  private def testAdminOfSizableClubRejected =
    test("admin of sizable club rejected when avoidAdminMinClubSize is set") {
      val responses = Map("player/alice" -> apiPlayerJson(200, "alice"))
      val criteria  = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
      for {
        _ <- seedDb
        // Seed a sizable club and make alice an admin of it
        _ <- Club.upsert(
          Club(sizableClubId, Times.t0, ClubSlug("sizable-club"), "Sizable Club", Some(500), None, None, None)
        )
        _          <- seedPlayer(pid0)
        _          <- ClubAdmin.addForClub(sizableClubId, Set(pid0))
        criteriaId <- seedCriteria(criteria)
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
        client     <- fakeChessComClient(responses)
        _          <- evalCandidates(client, runId, List(Username("alice")), criteria)
        cands      <- RecruitmentCandidate.selectByRun(runId)
      } yield assertTrue(recordedOf(cands.head) == rejectedFor(RejectionReason.AdminOfSizableClub))
    }

  private def testAdminOfSmallClubAccepted = test("admin of small club accepted when avoidAdminMinClubSize is set") {
    val responses = Map("player/alice" -> apiPlayerJson(200, "alice"))
    val criteria  = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
    for {
      _ <- seedDb
      // Seed a small club and make alice an admin of it
      _ <- Club.upsert(Club(sizableClubId, Times.t0, ClubSlug("small-club"), "Small Club", Some(50), None, None, None))
      _ <- seedPlayer(pid0)
      _ <- ClubAdmin.addForClub(sizableClubId, Set(pid0))
      criteriaId <- seedCriteria(criteria)
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      client     <- fakeChessComClient(responses)
      _          <- evalCandidates(client, runId, List(Username("alice")), criteria)
      cands      <- RecruitmentCandidate.selectByRun(runId)
    } yield assertTrue(cands.head.outcome == CandidateOutcome.Deferred)
  }

  /** Late-confirm path: the candidate is admin of a sizable club we have NOT crawled into our DB. The early prune misses
    * it (no club_admin rows exist), but [[CheckAdminOfDiscoveredClub]] fetches the club via ApiPlayerClubs → ApiClub,
    * persists club + club_admin rows, and rejects the candidate.
    */
  private def testAdminOfNewlyDiscoveredSizableClubRejected = test(
    "admin of newly discovered sizable club rejected by late-confirm filter"
  ) {
    val mysterySlug = "mystery-club"
    val responses = Map(
      "player/alice"       -> apiPlayerJson(200, "alice"),
      "player/alice/clubs" -> apiPlayerClubsJson(List(mysterySlug)),
      s"club/$mysterySlug" -> apiClubJson(
        clubId = sizableClubId.value,
        slug = mysterySlug,
        admins = List("alice"),
        membersCount = 500
      )
    )
    val criteria = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
    for {
      _               <- seedDb
      criteriaId      <- seedCriteria(criteria)
      runId           <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      client          <- fakeChessComClient(responses)
      _               <- evalCandidates(client, runId, List(Username("alice")), criteria)
      cands           <- RecruitmentCandidate.selectByRun(runId)
      persistedClub   <- ClubName.selectCurrentHolder(ClubSlug(mysterySlug))
      persistedAdmins <- ClubAdmin.selectPlayerIdsByClub(sizableClubId)
    } yield assertTrue(
      recordedOf(cands.head) == rejectedFor(RejectionReason.AdminOfDiscoveredClub),
      persistedClub.exists(_.membersCount.contains(500)),
      persistedAdmins.contains(pid0)
    )
  }

  /** The late check hands the candidate's profile to the admin resolver, which stores them as an admin without a second
    * fetch of it, which here would fail (#593).
    */
  private def testLateAdminCheckUsesTheCandidatesProfile = test(
    "the late admin check rejects and stores a new candidate listed as a discovered club's admin without fetching " +
      "their profile again"
  ) {
    val mysterySlug = "mystery-club"
    val responses = Map(
      "player/alice"       -> apiPlayerJson(200, "alice"),
      "player/alice/clubs" -> apiPlayerClubsJson(List(mysterySlug)),
      s"club/$mysterySlug" -> apiClubJson(
        clubId = sizableClubId.value,
        slug = mysterySlug,
        admins = List("alice"),
        membersCount = 500
      )
    )
    val criteria = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
    for {
      _          <- seedDb
      criteriaId <- seedCriteria(criteria)
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      client     <- fakeChessComClientProfileOnce(responses)
      _          <- evalCandidates(client, runId, List(Username("alice")), criteria)
      cands      <- RecruitmentCandidate.selectByRun(runId)
      admins     <- ClubAdmin.selectPlayerIdsByClub(sizableClubId)
    } yield assertTrue(
      recordedOf(cands.head) == rejectedFor(RejectionReason.AdminOfDiscoveredClub),
      admins.contains(pid0)
    )
  }

  private def testListedCandidateIsAnAdminUnresolved =
    test(
      "a candidate on a club's admin list under their current name counts as its admin even when the resolver could " +
        "not resolve them"
    ) {
      def decode[A: JsonDecoder](json: String) = ZIO.fromEither(json.fromJson[A]).mapError(IllegalStateException(_))
      for {
        apiClub  <- decode[ApiClub](apiClubJson(sizableClubId.value, "mystery-club", admins = List("alice")))
        alice    <- decode[ApiPlayer](apiPlayerJson(200, "alice"))
        stranger <- decode[ApiPlayer](apiPlayerJson(201, "stranger"))
        // Nothing resolved: the store failed.
        resolved <- Promise.make[Nothing, Option[AdminResolution]].tap(_.succeed(None))
        fetched = FetchedAdminClub(qualifies = true, apiClub.adminUsernames, resolved)
        slug    = apiClub.canonicalSlug
        listed            <- fetched.rejects(Candidate(alice, Username("alice")), Set.empty, slug)
        renamedIntoListed <- fetched.rejects(Candidate(stranger, Username("alice")), Set.empty, slug)
        unlisted          <- fetched.rejects(Candidate(stranger, Username("stranger")), Set.empty, slug)
      } yield assertTrue(
        listed,
        // Renamed to alice since their profile was read: the list names who they are now.
        renamedIntoListed,
        !unlisted
      )
    }

  private def testRenamedCandidateHandsInNoProfile =
    test("a candidate renamed since their profile was read hands the admin resolver no profile") {
      for {
        alice <- ZIO.fromEither(apiPlayerJson(200, "alice").fromJson[ApiPlayer]).mapError(IllegalStateException(_))
      } yield assertTrue(
        Candidate(alice, Username("alice")).currentProfileOption.contains(alice),
        Candidate(alice, Username("alice-2")).currentProfileOption.isEmpty
      )
    }

  /** Regression test for the mid-run skip bug: when the late-confirm filter persists club_admin rows during a run,
    * subsequent candidates with the same club must NOT be silently accepted just because the rows now exist (the
    * run-start early prune didn't see them). Two candidates, both admins of the same freshly-discovered sizable club —
    * both must be rejected.
    */
  private def testTwoCandidatesAdminsOfSameNewlyDiscoveredClub = test(
    "both admins of newly discovered sizable club rejected when processed sequentially"
  ) {
    val mysterySlug = "shared-mystery-club"
    val responses = Map(
      "player/alice"       -> apiPlayerJson(200, "alice"),
      "player/bob"         -> apiPlayerJson(201, "bob"),
      "player/alice/clubs" -> apiPlayerClubsJson(List(mysterySlug)),
      "player/bob/clubs"   -> apiPlayerClubsJson(List(mysterySlug)),
      s"club/$mysterySlug" ->
        apiClubJson(clubId = sizableClubId.value, slug = mysterySlug, admins = List("alice", "bob"), membersCount = 500)
    )
    val criteria = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
    for {
      _          <- seedDb
      criteriaId <- seedCriteria(criteria)
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      client     <- fakeChessComClient(responses)
      _          <- evalCandidates(client, runId, List(Username("alice"), Username("bob")), criteria)
      cands      <- RecruitmentCandidate.selectByRun(runId)
    } yield assertTrue(
      cands.size == 2,
      cands.forall(recordedOf(_) == rejectedFor(RejectionReason.AdminOfDiscoveredClub))
    )
  }

  /** Seeds a player we hold under `current`, who held `former` before. */
  private def seedRenamedPlayer(playerId: PlayerId, former: String, current: String): RIO[PostgresClient, Unit] = {
    def player(username: String) =
      Player(playerId, TestTimes.t0, Username(username), PlayerStatusCategory.Active, None, TestTimes.t0)
    Player.insertIfNew(player(former)) *> Player.updateCurrentState(player(current).copy(since = TestTimes.t1)).unit
  }

  private val aliceOldsClub = "mystery-club"

  /** Alice, whom we hold as alice and before that as alice-old, is listed as alice-old on a discovered club's list, and
    * Chess.com reports alice-old missing, as a list can for a while after a rename (#637). Evaluates her.
    */
  private def evaluateAliceListedUnderANameSheLeft
    : RIO[ProgressDisplay & PostgresClient & BodyStore, RecruitmentRunId] = {
    val responses = Map(
      "player/alice"       -> apiPlayerJson(200, "alice"),
      "player/alice/clubs" -> apiPlayerClubsJson(List(aliceOldsClub)),
      s"club/$aliceOldsClub" ->
        apiClubJson(clubId = sizableClubId.value, slug = aliceOldsClub, admins = List("alice-old"), membersCount = 500)
    )
    val criteria = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
    for {
      _          <- seedDb
      _          <- seedRenamedPlayer(pid0, "alice-old", "alice")
      criteriaId <- seedCriteria(criteria)
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      client     <- fakeChessComClient(responses, notFound = Set("player/alice-old"))
      _          <- evalCandidates(client, runId, List(Username("alice")), criteria)
    } yield runId
  }

  /** Nothing ties whoever the list names to alice, so nothing is stored, but she counts as its admin for the run. */
  private def testCandidateListedUnderANameTheyLeftIsRejected = test(
    "the late admin check rejects a candidate a discovered club's list names under a name they left, and stores no one"
  ) {
    for {
      runId  <- evaluateAliceListedUnderANameSheLeft
      cands  <- RecruitmentCandidate.selectByRun(runId)
      admins <- ClubAdmin.selectPlayerIdsByClub(sizableClubId)
    } yield assertTrue(
      cands.size == 1,
      recordedOf(cands.head) == rejectedFor(RejectionReason.AdminOfDiscoveredClub),
      admins.isEmpty
    )
  }

  /** The resolver's line about alice-old is about a club other than the run's, so it has to name that club. */
  private def testLateAdminCheckLookUpNamesTheClub = test(
    "the admin late-check's look-up lines name the club it looked up"
  ) {
    for {
      _       <- evaluateAliceListedUnderANameSheLeft
      entries <- ZTestLogger.logOutput
      // The entries themselves are not asserted on: printing one recurses through its fiber refs.
      clubs = entries.filter(_.message().startsWith("Admin 'alice-old' 404s")).map(
        _.annotations.get(ProgressDisplay.LogClub)
      )
    } yield assertTrue(clubs == List(Some(aliceOldsClub)))
  }.provideSomeLayer[PostgresClient & BodyStore & ProgressDisplay](ZTestLogger.default)

  /** As above, but bob's check fetches the club first and stores him alone: alice, checked later against the list he
    * fetched, is counted all the same.
    */
  private def testLaterCandidateListedUnderANameTheyLeftIsRejected = test(
    "a later candidate in the run is rejected when a club another candidate fetched lists them under a name they left"
  ) {
    val mysterySlug = "mystery-club"
    val responses = Map(
      "player/alice"       -> apiPlayerJson(200, "alice"),
      "player/bob"         -> apiPlayerJson(201, "bob"),
      "player/alice/clubs" -> apiPlayerClubsJson(List(mysterySlug)),
      "player/bob/clubs"   -> apiPlayerClubsJson(List(mysterySlug)),
      s"club/$mysterySlug" -> apiClubJson(
        clubId = sizableClubId.value,
        slug = mysterySlug,
        admins = List("bob", "alice-old"),
        membersCount = 500
      )
    )
    val criteria = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
    for {
      _          <- seedDb
      _          <- seedRenamedPlayer(pid0, "alice-old", "alice")
      criteriaId <- seedCriteria(criteria)
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      client     <- fakeChessComClient(responses, notFound = Set("player/alice-old"))
      _          <- evalCandidates(client, runId, List(Username("bob"), Username("alice")), criteria)
      cands      <- RecruitmentCandidate.selectByRun(runId)
      admins     <- ClubAdmin.selectPlayerIdsByClub(sizableClubId)
    } yield assertTrue(
      cands.size == 2,
      cands.forall(recordedOf(_) == rejectedFor(RejectionReason.AdminOfDiscoveredClub)),
      admins == Set(pid1)
    )
  }

  /** Alice held knight before; Chess.com now answers knight as player 210, whom we have never seen and who is the one
    * the list names. Her former name on the list is no reason to reject her.
    */
  private def testCandidateWhoseFormerNameAnswersForAnotherIsNotRejected = test(
    "a candidate whose former name on a club's list now answers for another account is not rejected"
  ) {
    val mysterySlug = "mystery-club"
    val responses = Map(
      "player/alice"       -> apiPlayerJson(200, "alice"),
      "player/knight"      -> apiPlayerJson(210, "knight"),
      "player/alice/clubs" -> apiPlayerClubsJson(List(mysterySlug)),
      s"club/$mysterySlug" ->
        apiClubJson(clubId = sizableClubId.value, slug = mysterySlug, admins = List("knight"), membersCount = 500)
    )
    val criteria = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
    for {
      _          <- seedDb
      _          <- seedRenamedPlayer(pid0, "knight", "alice")
      criteriaId <- seedCriteria(criteria)
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      client     <- fakeChessComClient(responses)
      _          <- evalCandidates(client, runId, List(Username("alice")), criteria)
      cands      <- RecruitmentCandidate.selectByRun(runId)
      admins     <- ClubAdmin.selectPlayerIdsByClub(sizableClubId)
    } yield assertTrue(
      cands.size == 1,
      recordedOf(cands.head) == passed,
      admins == Set(PlayerId(210))
    )
  }

  // Storing nothing for an incomplete admin list would let bob through, unchecked against alice's stored rows (#583).
  private def testAdminsRejectedWhenAnotherAdminFails = test(
    "admins of a newly discovered club are rejected when another admin's look-up fails"
  ) {
    val mysterySlug = "partly-resolved-club"
    val responses = Map(
      "player/alice"       -> apiPlayerJson(200, "alice"),
      "player/bob"         -> apiPlayerJson(201, "bob"),
      "player/alice/clubs" -> apiPlayerClubsJson(List(mysterySlug)),
      "player/bob/clubs"   -> apiPlayerClubsJson(List(mysterySlug)),
      s"club/$mysterySlug" -> apiClubJson(
        clubId = sizableClubId.value,
        slug = mysterySlug,
        admins = List("alice", "bob", "carol"),
        membersCount = 500
      )
    )
    val criteria = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
    for {
      _          <- seedDb
      criteriaId <- seedCriteria(criteria)
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      client     <- fakeChessComClient(responses, serverErrors = Set("player/carol"))
      _          <- evalCandidates(client, runId, List(Username("alice"), Username("bob")), criteria)
      cands      <- RecruitmentCandidate.selectByRun(runId)
      admins     <- ClubAdmin.selectPlayerIdsByClub(sizableClubId)
    } yield assertTrue(
      cands.size == 2,
      cands.forall(recordedOf(_) == rejectedFor(RejectionReason.AdminOfDiscoveredClub)),
      admins == Set(pid0, pid1)
    )
  }

  /** Responses for candidates who all belong to one discovered sizable club, which lists every one of them as admin. */
  private def discoveredClubResponses(
    slug: String,
    admins: List[(Long, String)],
    membersCount: Int
  ): Map[String, String] = {
    val club = apiClubJson(sizableClubId.value, slug, admins.map(_._2), membersCount)
    admins.flatMap { (playerId, username) =>
      List(
        s"player/$username"       -> apiPlayerJson(playerId, username),
        s"player/$username/clubs" -> apiPlayerClubsJson(List(slug))
      )
    }.toMap + (s"club/$slug" -> club)
  }

  /** `sizableClubId` as Chess.com answers under "new-club", listing `admins`, with a match whose endpoint gives that
    * name: what rename recovery from a former name finds it by.
    */
  private def renamedClubResponses(admins: List[String]): Map[String, String] = Map(
    "club/new-club" -> apiClubJson(sizableClubId.value, "new-club", admins, 500),
    "match/8001" -> apiDailyMatchJson(
      matchId = 8001L,
      team1Club = "new-club",
      team2Club = "other-club",
      team1Players = List(("p1", 1)),
      team2Players = List(("p2", 1))
    )
  )

  /** Holds `sizableClubId` under each of `names` in turn, the last held now, and records its match from
    * [[renamedClubResponses]], which gives rename recovery its hint.
    */
  private def seedRenamedClub(names: List[String], latestMatchAt: Option[Instant]): RIO[PostgresClient, Unit] = {
    val clubMatch = ClubMatch(
      matchId = ClubMatchId(8001),
      name = "Renamed match",
      status = ClubMatchStatus.Finished,
      timeClass = TimeClass.Daily,
      startTime = Some(Times.t0),
      endTime = Some(Times.t0),
      boards = 1,
      team1ClubIdOption = Some(sizableClubId),
      team1ScoreX2 = 2,
      team2ClubIdOption = None,
      team2ScoreX2 = 0,
      fetchedAt = Times.t0,
      processedBodyHash = None
    )
    for {
      _ <- ZIO.foreachDiscard(names) { name =>
        Club.upsert(Club(sizableClubId, Times.t0, ClubSlug(name), "Renamed", Some(400), None, None, None))
      }
      _ <- Club.updateLatestMatchAt(sizableClubId, latestMatchAt)
      _ <- ClubMatch.upsert(clubMatch)
      _ <- ClubMatchRef.upsert(ClubMatchRef(sizableClubId, ClubMatchId(8001), isLive = false, isTeam1 = true))
    } yield ()
  }

  /** For [[fakeChessComClientFailing]]: fails nothing, and counts the requests for `key`. */
  private def countingFetches(key: String, count: Ref[Int]): String => UIO[Boolean] =
    requested => ZIO.whenDiscard(requested == key)(count.update(_ + 1)).as(false)

  /** Carol's look-up fails while alice is checked, so only alice is stored. Checked against the stored ids alone, carol
    * would pass on her own turn (#607).
    */
  private def testCandidateWhoseLookUpFailedEarlierIsRejected = test(
    "a candidate whose admin look-up failed during an earlier candidate's check is rejected on their own turn"
  ) {
    val responses = discoveredClubResponses("partly-resolved-club", List(200L -> "alice", 201L -> "carol"), 500)
    val criteria  = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
    for {
      _          <- seedDb
      criteriaId <- seedCriteria(criteria)
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      carolDown  <- Ref.make(true)
      client     <- fakeChessComClientFailing(responses, key => carolDown.get.map(_ && key == "player/carol"))
      runCtx     <- runContextFor(client, criteria)
      filters = RecruitmentFilters.buildFilterChain(criteria)
      _ <- RecruitmentFilters.evaluateCandidate(runId, byName("alice"), CandidateSource.SourceClub, runCtx, filters)
      adminsAfterTurn <- ClubAdmin.selectPlayerIdsByClub(sizableClubId)
      _               <- carolDown.set(false)
      _     <- RecruitmentFilters.evaluateCandidate(runId, byName("carol"), CandidateSource.SourceClub, runCtx, filters)
      cands <- RecruitmentCandidate.selectByRun(runId)
    } yield assertTrue(
      adminsAfterTurn == Set(pid0),
      cands.size == 2,
      cands.forall(recordedOf(_) == rejectedFor(RejectionReason.AdminOfDiscoveredClub))
    )
  }

  private def testStoreFailureStillRejectsListedCandidate = test(
    "a database failure while storing a discovered club's admins still rejects a candidate on its list"
  ) {
    val responses = discoveredClubResponses("unstorable-club", List(200L -> "alice"), 500)
    val criteria  = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
    for {
      _          <- seedDb
      criteriaId <- seedCriteria(criteria)
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      client     <- fakeChessComClient(responses)
      base       <- ZIO.service[PostgresClient]
      (failing, failDs) = FailStatementDataSource.rig(
        base,
        _.startsWith("INSERT INTO club_admin "),
        Stage.Execute,
        PSQLState.UNIQUE_VIOLATION.getState
      )
      _ <- evalCandidates(client, runId, List(Username("alice")), criteria).updateService[PostgresClient](_ => failing)
      cands  <- RecruitmentCandidate.selectByRun(runId)
      admins <- ClubAdmin.selectPlayerIdsByClub(sizableClubId)
    } yield assertTrue(
      failDs.fired,
      admins.isEmpty,
      recordedOf(cands.head) == rejectedFor(RejectionReason.AdminOfDiscoveredClub)
    )
  }

  /** Before #607, a failure to store marked the club failed for the run, and bob skipped the check entirely. */
  private def testLaterCandidateAfterStoreFailureIsChecked = test(
    "a later candidate in a club whose admins could not be stored is checked against its fetched list, not skipped"
  ) {
    val slug      = "unstorable-club"
    val responses = discoveredClubResponses(slug, List(200L -> "alice", 201L -> "bob"), 500)
    val criteria  = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
    for {
      _           <- seedDb
      criteriaId  <- seedCriteria(criteria)
      runId       <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      clubFetches <- Ref.make(0)
      client      <- fakeChessComClientFailing(responses, countingFetches(s"club/$slug", clubFetches))
      base        <- ZIO.service[PostgresClient]
      (failing, failDs) = FailStatementDataSource.rig(
        base,
        _.startsWith("INSERT INTO club "),
        Stage.Execute,
        PSQLState.UNIQUE_VIOLATION.getState
      )
      _ <- evalCandidates(client, runId, List(Username("alice"), Username("bob")), criteria)
        .updateService[PostgresClient](_ => failing)
      cands   <- RecruitmentCandidate.selectByRun(runId)
      fetches <- clubFetches.get
    } yield assertTrue(
      failDs.fired,
      fetches == 1,
      cands.size == 2,
      cands.forall(recordedOf(_) == rejectedFor(RejectionReason.AdminOfDiscoveredClub))
    )
  }

  /** A club below the size threshold stores no admins, so before #607 each later candidate in it fetched it again. */
  private def testClubFailingTheGateIsFetchedOnce = test(
    "a discovered club that fails the admin gate is not fetched again for a later candidate in it"
  ) {
    val slug      = "small-discovered-club"
    val responses = discoveredClubResponses(slug, List(200L -> "alice", 201L -> "bob"), 50)
    val criteria  = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
    for {
      _           <- seedDb
      criteriaId  <- seedCriteria(criteria)
      runId       <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      clubFetches <- Ref.make(0)
      client      <- fakeChessComClientFailing(responses, countingFetches(s"club/$slug", clubFetches))
      _           <- evalCandidates(client, runId, List(Username("alice"), Username("bob")), criteria)
      cands       <- RecruitmentCandidate.selectByRun(runId)
      fetches     <- clubFetches.get
    } yield assertTrue(fetches == 1, cands.size == 2, cands.forall(recordedOf(_) == passed))
  }

  /** Alice's club list gives the club's old name, which the late check follows to its new one, storing alice alone as
    * carol's look-up fails. Carol's list gives the new name, the one the stored set is found under now (#607).
    */
  private def testCandidateGivingARenamedClubsNewNameIsChecked = test(
    "a candidate whose club list gives a club's new name, after another's gave its old one, is checked against the " +
      "list fetched"
  ) {
    val responses = renamedClubResponses(List("alice", "carol")) ++ Map(
      "player/alice"       -> apiPlayerJson(200, "alice"),
      "player/carol"       -> apiPlayerJson(201, "carol"),
      "player/alice/clubs" -> apiPlayerClubsJson(List("old-club")),
      "player/carol/clubs" -> apiPlayerClubsJson(List("new-club"))
    )
    val criteria = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
    for {
      _          <- seedDb
      _          <- seedRenamedClub(List("old-club"), None)
      criteriaId <- seedCriteria(criteria)
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      carolDown  <- Ref.make(true)
      client     <- fakeChessComClientFailing(responses, key => carolDown.get.map(_ && key == "player/carol"))
      runCtx     <- runContextFor(client, criteria)
      filters = RecruitmentFilters.buildFilterChain(criteria)
      _ <- RecruitmentFilters.evaluateCandidate(runId, byName("alice"), CandidateSource.SourceClub, runCtx, filters)
      adminsAfterTurn <- ClubAdmin.selectPlayerIdsByClub(sizableClubId)
      holder          <- ClubName.selectCurrentHolder(ClubSlug("new-club"))
      _               <- carolDown.set(false)
      _     <- RecruitmentFilters.evaluateCandidate(runId, byName("carol"), CandidateSource.SourceClub, runCtx, filters)
      cands <- RecruitmentCandidate.selectByRun(runId)
    } yield assertTrue(
      adminsAfterTurn == Set(pid0),
      holder.map(_.clubId).contains(sizableClubId),
      cands.size == 2,
      cands.forall(recordedOf(_) == rejectedFor(RejectionReason.AdminOfDiscoveredClub))
    )
  }

  /** We hold the club under its new name, inactive for years. Alice's club list gives its former name, which no club
    * holds now, so its gate has only the club as we hold it to go by, and passes none of its admins (#607).
    */
  private def testClubFetchedUnderAFormerNameIsGatedOnItsOwnActivity = test(
    "a club fetched under a name it no longer holds is gated on its own match activity"
  ) {
    val responses = renamedClubResponses(List("alice")) ++ Map(
      "player/alice"       -> apiPlayerJson(200, "alice"),
      "player/alice/clubs" -> apiPlayerClubsJson(List("old-club"))
    )
    val criteria = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
    for {
      _          <- seedDb
      _          <- seedRenamedClub(List("old-club", "new-club"), Some(Instant.parse("2020-01-01T00:00:00Z")))
      criteriaId <- seedCriteria(criteria)
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      client     <- fakeChessComClient(responses)
      _          <- evalCandidates(client, runId, List(Username("alice")), criteria)
      cands      <- RecruitmentCandidate.selectByRun(runId)
      club       <- Club.selectId(sizableClubId)
    } yield assertTrue(
      // The members count the list gave: the club was fetched and stored, not skipped.
      club.exists(_.membersCount.contains(500)),
      cands.size == 1,
      recordedOf(cands.head) == passed
    )
  }

  /** `sizableClubId` under `slug`, founded over a year ago, its match list read and holding no started match (#728). */
  private def seedClubThatNeverPlayed(slug: String): RIO[PostgresClient, Unit] =
    Clock.instant.flatMap { now =>
      val founded = now.minus(Club.MaxInactivity).minusSeconds(60)
      val club = Club(
        sizableClubId,
        founded,
        ClubSlug(slug),
        "Never Played",
        membersCount = Some(500),
        latestMatchAt = None,
        matchesReadAt = Some(now),
        fetchedAt = None
      )
      Club.upsert(club).unit
    }

  private def testStoredAdminOfAClubThatNeverPlayedPasses = test(
    "an admin stored for a club that has never played, founded over a year ago, passes both admin checks"
  ) {
    val responses = discoveredClubResponses("never-played", List(200L -> "alice"), 500)
    val criteria  = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
    for {
      _          <- seedDb
      _          <- seedClubThatNeverPlayed("never-played")
      _          <- seedPlayer(pid0)
      _          <- ClubAdmin.addForClub(sizableClubId, Set(pid0))
      criteriaId <- seedCriteria(criteria)
      runId      <- insertRun(criteriaId)
      client     <- fakeChessComClient(responses)
      _          <- evalCandidates(client, runId, List(Username("alice")), criteria)
      cands      <- RecruitmentCandidate.selectByRun(runId)
    } yield assertTrue(cands.map(recordedOf) == List(passed))
  }

  /** With no admins stored for it, the club is fetched, and its list names alice. */
  private def testListedAdminOfAClubThatNeverPlayedPasses = test(
    "an admin on the fetched list of a club that has never played, founded over a year ago, passes the late check"
  ) {
    val slug      = "never-played"
    val responses = discoveredClubResponses(slug, List(200L -> "alice"), 500)
    val criteria  = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
    for {
      _           <- seedDb
      _           <- seedClubThatNeverPlayed(slug)
      criteriaId  <- seedCriteria(criteria)
      runId       <- insertRun(criteriaId)
      clubFetches <- Ref.make(0)
      client      <- fakeChessComClientFailing(responses, countingFetches(s"club/$slug", clubFetches))
      _           <- evalCandidates(client, runId, List(Username("alice")), criteria)
      cands       <- RecruitmentCandidate.selectByRun(runId)
      fetches     <- clubFetches.get
    } yield assertTrue(fetches == 1, cands.map(recordedOf) == List(passed))
  }

  /** We hold the club under its new name with player_203 as its admin, who has since stepped down. Alice's club list
    * gives its former name, and carol's look-up fails, so only part of the list is stored: player_203, who answers
    * under their name, comes off it rather than staying on record (#607).
    */
  private def testFormerAdminLeavesWhenAFormerNameIsFetched = test(
    "a stored admin missing from a club's list is removed when the club is fetched under a former name"
  ) {
    val responses = renamedClubResponses(List("alice", "carol")) ++ Map(
      "player/alice"       -> apiPlayerJson(200, "alice"),
      "player/carol"       -> apiPlayerJson(201, "carol"),
      "player/player_203"  -> apiPlayerJson(203, "player_203"),
      "player/alice/clubs" -> apiPlayerClubsJson(List("old-club"))
    )
    val criteria = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
    for {
      _          <- seedDb
      _          <- seedRenamedClub(List("old-club", "new-club"), None)
      _          <- seedPlayer(pid3)
      _          <- ClubAdmin.addForClub(sizableClubId, Set(pid3))
      criteriaId <- seedCriteria(criteria)
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      client     <- fakeChessComClientFailing(responses, key => ZIO.succeed(key == "player/carol"))
      _          <- evalCandidates(client, runId, List(Username("alice")), criteria)
      admins     <- ClubAdmin.selectPlayerIdsByClub(sizableClubId)
    } yield assertTrue(admins == Set(pid0))
  }

  /** We hold the club as "mid-club"; Chess.com answers "old-club" with it as "new-club", as it can for a name it has
    * moved on from. Carol's check finds it under "mid-club" and is held there; alice's then fetches it under
    * "old-club" and stores alice alone, carol's look-up failing. Carol, reading that set once released, must find the
    * list by the club's id, which none of her names gives (#607).
    */
  private def testCandidateFindingAClubUnderANameItLeftIsChecked = test(
    "a candidate who finds a club under a name it leaves while another's check stores its partial admins is checked " +
      "against the list fetched"
  ) {
    val responses = Map(
      "club/old-club"      -> apiClubJson(sizableClubId.value, "new-club", List("alice", "carol"), 500),
      "player/alice"       -> apiPlayerJson(200, "alice"),
      "player/carol"       -> apiPlayerJson(201, "carol"),
      "player/alice/clubs" -> apiPlayerClubsJson(List("old-club")),
      "player/carol/clubs" -> apiPlayerClubsJson(List("mid-club"))
    )
    val criteria = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
    for {
      _ <- seedDb
      _ <- Club.upsert(Club(sizableClubId, Times.t0, ClubSlug("mid-club"), "Moved", Some(400), None, None, None))
      criteriaId <- seedCriteria(criteria)
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      carolDown  <- Ref.make(false)
      client     <- fakeChessComClientFailing(responses, key => carolDown.get.map(_ && key == "player/carol"))
      runCtx     <- runContextFor(client, criteria)
      filters = RecruitmentFilters.buildFilterChain(criteria)
      base <- ZIO.service[PostgresClient]
      (holding, holdDs) =
        HoldDataSource.rig(base, _.contains("FROM club_name WHERE slug = ? AND until IS NULL"), At.AfterExecute)
      carol <- RecruitmentFilters.evaluateCandidate(
        runId,
        byName("carol"),
        CandidateSource.SourceClub,
        runCtx,
        filters
      )
        .updateService[PostgresClient](_ => holding)
        .fork
      held <- ZIO.attemptBlocking(holdDs.reached.await(30, TimeUnit.SECONDS))
      _    <- carolDown.set(true)
      _ <- RecruitmentFilters.evaluateCandidate(runId, byName("alice"), CandidateSource.SourceClub, runCtx, filters)
        .ensuring(carolDown.set(false) *> ZIO.succeed(holdDs.release.countDown()))
      admins <- ClubAdmin.selectPlayerIdsByClub(sizableClubId)
      _      <- carol.join
      cands  <- RecruitmentCandidate.selectByRun(runId)
    } yield assertTrue(
      held,
      admins == Set(pid0),
      cands.size == 2,
      cands.forall(recordedOf(_) == rejectedFor(RejectionReason.AdminOfDiscoveredClub))
    )
  }

  /** Alice's check stores a partial set, carol's look-up having failed, and is held once that store commits. Carol,
    * checked in that window, must not take the partial set for the club's admins (#607).
    */
  private def testCandidateAlongsideAPartialStoreIsNotCheckedAgainstIt = test(
    "a candidate checked while another candidate's check stores a club's partial admins is checked against the " +
      "list fetched"
  ) {
    val responses = discoveredClubResponses("partly-resolved-club", List(200L -> "alice", 201L -> "carol"), 500)
    val criteria  = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
    for {
      _          <- seedDb
      criteriaId <- seedCriteria(criteria)
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      carolDown  <- Ref.make(true)
      client     <- fakeChessComClientFailing(responses, key => carolDown.get.map(_ && key == "player/carol"))
      runCtx     <- runContextFor(client, criteria)
      filters = RecruitmentFilters.buildFilterChain(criteria)
      base <- ZIO.service[PostgresClient]
      (holding, holdDs) = HoldDataSource.rig(
        base,
        _.startsWith("INSERT INTO club_admin "),
        At.AfterCommit
      )
      alice <- RecruitmentFilters.evaluateCandidate(
        runId,
        byName("alice"),
        CandidateSource.SourceClub,
        runCtx,
        filters
      )
        .updateService[PostgresClient](_ => holding)
        .fork
      held <- ZIO.attemptBlocking(holdDs.reached.await(30, TimeUnit.SECONDS))
      _    <- carolDown.set(false)
      _ <- RecruitmentFilters.evaluateCandidate(runId, byName("carol"), CandidateSource.SourceClub, runCtx, filters)
        .ensuring(ZIO.succeed(holdDs.release.countDown()))
      _     <- alice.join
      cands <- RecruitmentCandidate.selectByRun(runId)
    } yield assertTrue(
      held,
      cands.size == 2,
      cands.forall(recordedOf(_) == rejectedFor(RejectionReason.AdminOfDiscoveredClub))
    )
  }

  /** The slug's club is on record from before the run, with no admins stored. Carol's late check is held just before
    * it reads them; alice's check then stores a partial set, carol's look-up having failed. Carol, reading that set
    * once released, must not take it for the club's admins (#607).
    */
  private def testCandidateReadingAdminsDuringAPartialStoreIsNotCheckedAgainstThem = test(
    "a candidate whose read of a club's stored admins lands after another candidate's partial store is checked " +
      "against the list fetched"
  ) {
    val responses = discoveredClubResponses("partly-resolved-club", List(200L -> "alice", 201L -> "carol"), 500)
    val criteria  = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
    for {
      _          <- seedDb
      criteriaId <- seedCriteria(criteria)
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      _ <- Club.upsert(
        Club(sizableClubId, Times.t0, ClubSlug("partly-resolved-club"), "Partly", Some(500), None, None, None)
      )
      carolDown <- Ref.make(false)
      client    <- fakeChessComClientFailing(responses, key => carolDown.get.map(_ && key == "player/carol"))
      runCtx    <- runContextFor(client, criteria)
      filters = RecruitmentFilters.buildFilterChain(criteria)
      base <- ZIO.service[PostgresClient]
      (holding, holdDs) = HoldDataSource.rig(base, _.startsWith("SELECT player_id FROM club_admin "), At.BeforeExecute)
      carol <- RecruitmentFilters.evaluateCandidate(
        runId,
        byName("carol"),
        CandidateSource.SourceClub,
        runCtx,
        filters
      )
        .updateService[PostgresClient](_ => holding)
        .fork
      held <- ZIO.attemptBlocking(holdDs.reached.await(30, TimeUnit.SECONDS))
      _    <- carolDown.set(true)
      _ <- RecruitmentFilters.evaluateCandidate(runId, byName("alice"), CandidateSource.SourceClub, runCtx, filters)
        .ensuring(carolDown.set(false) *> ZIO.succeed(holdDs.release.countDown()))
      _     <- carol.join
      cands <- RecruitmentCandidate.selectByRun(runId)
    } yield assertTrue(
      held,
      cands.size == 2,
      cands.forall(recordedOf(_) == rejectedFor(RejectionReason.AdminOfDiscoveredClub))
    )
  }

  /** Dave renamed to dave-new after his profile was read, so only his id can match the list, once alice's check has
    * stored it. Dave reads the club's stored admins, none yet, and decides while that store is held: before the
    * remembered list carried its store's outcome, he was checked against the empty set he read (#607).
    */
  private def testCandidateCheckedDuringAStoreWaitsForIt = test(
    "a candidate checked while another candidate's check is storing a club's admins waits for them and is checked " +
      "against them"
  ) {
    val slug = "renamed-admins-club"
    val responses = Map(
      "player/alice"       -> apiPlayerJson(200, "alice"),
      "player/dave"        -> apiPlayerJson(203, "dave"),
      "player/dave-new"    -> apiPlayerJson(203, "dave-new"),
      "player/alice/clubs" -> apiPlayerClubsJson(List(slug)),
      "player/dave/clubs"  -> apiPlayerClubsJson(List(slug)),
      s"club/$slug"        -> apiClubJson(sizableClubId.value, slug, List("alice", "dave-new"), 500)
    )
    val criteria = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
    for {
      _          <- seedDb
      criteriaId <- seedCriteria(criteria)
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      client     <- fakeChessComClient(responses)
      runCtx     <- runContextFor(client, criteria)
      filters = RecruitmentFilters.buildFilterChain(criteria)
      base <- ZIO.service[PostgresClient]
      (aliceDb, aliceHold) = HoldDataSource.rig(base, _.startsWith("INSERT INTO club_admin "), At.BeforeExecute)
      (daveDb, daveHold) = HoldDataSource.rig(base, _.startsWith("SELECT player_id FROM club_admin "), At.AfterExecute)
      alice <- RecruitmentFilters.evaluateCandidate(
        runId,
        byName("alice"),
        CandidateSource.SourceClub,
        runCtx,
        filters
      )
        .updateService[PostgresClient](_ => aliceDb)
        .fork
      aliceHeld <- ZIO.attemptBlocking(aliceHold.reached.await(30, TimeUnit.SECONDS))
      dave <- RecruitmentFilters.evaluateCandidate(runId, byName("dave"), CandidateSource.SourceClub, runCtx, filters)
        .updateService[PostgresClient](_ => daveDb)
        .fork
      daveHeld  <- ZIO.attemptBlocking(daveHold.reached.await(30, TimeUnit.SECONDS))
      _         <- ZIO.succeed(daveHold.release.countDown())
      daveEarly <- dave.await.timeout(1.second)
      _         <- ZIO.succeed(aliceHold.release.countDown()) *> alice.join *> dave.join
      cands     <- RecruitmentCandidate.selectByRun(runId)
    } yield assertTrue(
      aliceHeld,
      daveHeld,
      daveEarly.isEmpty,
      cands.size == 2,
      cands.forall(recordedOf(_) == rejectedFor(RejectionReason.AdminOfDiscoveredClub))
    )
  }

  /** Late-confirm path: the candidate is admin of a small (sub-threshold) unknown club. The filter fetches the club but
    * the gate rejects it as not sizable, so the candidate is NOT rejected. The Club row is still persisted as a side
    * effect, but no club_admin rows are written (we don't pay the admin-resolution cost for non-qualifying clubs).
    */
  private def testAdminOfNewlyDiscoveredSmallClubAccepted = test(
    "admin of newly discovered small club not rejected by late-confirm filter"
  ) {
    val tinySlug = "tiny-club"
    val responses = Map(
      "player/alice"       -> apiPlayerJson(200, "alice"),
      "player/alice/clubs" -> apiPlayerClubsJson(List(tinySlug)),
      s"club/$tinySlug" -> apiClubJson(
        clubId = sizableClubId.value,
        slug = tinySlug,
        admins = List("alice"),
        membersCount = 50
      )
    )
    val criteria = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
    for {
      _               <- seedDb
      criteriaId      <- seedCriteria(criteria)
      runId           <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      client          <- fakeChessComClient(responses)
      _               <- evalCandidates(client, runId, List(Username("alice")), criteria)
      cands           <- RecruitmentCandidate.selectByRun(runId)
      persistedClub   <- ClubName.selectCurrentHolder(ClubSlug(tinySlug))
      persistedAdmins <- ClubAdmin.selectPlayerIdsByClub(sizableClubId)
    } yield assertTrue(
      cands.head.outcome == CandidateOutcome.Deferred,
      persistedClub.exists(_.membersCount.contains(50)),
      persistedAdmins.isEmpty
    )
  }
}
