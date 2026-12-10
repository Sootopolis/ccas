package ccas.analysis.apps.recruitment

import java.time.{Duration, Instant}

import com.augustnagro.magnum.sql
import zio.{Clock, RIO, ZIO, ZLayer}
import zio.json.*
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault}

import ccas.analysis.apps.clubdata.ClubAdminResolver.AdminResolution
import ccas.analysis.apps.recruitment.RecruitmentFilterDefs.CheckAdminOfDiscoveredClub
import ccas.analysis.apps.recruitment.RecruitmentFilterDefs.CheckAdminOfDiscoveredClub.Candidate
import ccas.analysis.apps.recruitment.RecruitmentTestSupport.*
import ccas.analysis.tables.*
import ccas.api.club.ApiClub
import ccas.api.misc.enums.PlayerStatusCategory
import ccas.api.misc.subtypes.{ClubId, ClubSlug, Elo, Username}
import ccas.api.player.ApiPlayer
import ccas.utils.ProgressDisplay
import ccas.utils.client.{ApiFetchFailure, BodyStore}
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient, TestDbCleanup}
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
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None)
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
    testAcceptsPlayerWithinEloRange,
    testFirstFailingCriterionIsRecorded,
    testDailyMinGamesFinishedCountsTeamMatchGames,
    testDailyMinGamesFinishedExcludesNonDailyGames,
    testDailyMinGamesFinishedExcludesAbortedGames,
    testDailyMinGamesFinishedCountsEveryDailyGame,
    testUnratedNoMoveTmTimeoutCounts,
    testNoArchivesStoreNoGameCount,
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
    testAdminsRejectedWhenAnotherAdminFails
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
      val criteria = makeCriteria().copy(nationalityCountries = List("XX"))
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

  private def testRejectsByNationalityExcludeMode = test("rejects by nationality exclude mode") {
    val responses = Map("player/alice" -> apiPlayerJson(playerId = 200, username = "alice", country = "XX"))
    val criteria  = makeCriteria().copy(nationalityExclude = true, nationalityCountries = List("XX", "YY"))
    for { recorded <- evalSingle(responses, criteria) } yield assertTrue(
      recorded.contains(rejectedFor(RejectionReason.Nationality))
    )
  }

  private def testAcceptsPlayerNotInNationalityExcludeList = test("accepts player not in nationality exclude list") {
    val responses = Map("player/alice" -> apiPlayerJson(playerId = 200, username = "alice", country = "ZZ"))
    val criteria  = makeCriteria().copy(nationalityExclude = true, nationalityCountries = List("XX", "YY"))
    for { recorded <- evalSingle(responses, criteria) } yield assertTrue(recorded.contains(passed))
  }

  private def testRejectsByNationalityIncludeModeWhenNotInList =
    test("rejects by nationality include mode when not in list") {
      val responses = Map("player/alice" -> apiPlayerJson(playerId = 200, username = "alice", country = "ZZ"))
      val criteria  = makeCriteria().copy(nationalityExclude = false, nationalityCountries = List("XX", "YY"))
      for { recorded <- evalSingle(responses, criteria) } yield assertTrue(
        recorded.contains(rejectedFor(RejectionReason.Nationality))
      )
    }

  private def testAcceptsPlayerInNationalityIncludeList = test("accepts player in nationality include list") {
    val responses = Map("player/alice" -> apiPlayerJson(playerId = 200, username = "alice", country = "YY"))
    val criteria  = makeCriteria().copy(nationalityExclude = false, nationalityCountries = List("XX", "YY"))
    for { recorded <- evalSingle(responses, criteria) } yield assertTrue(recorded.contains(passed))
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
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None)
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
        "player/alice/stats" -> apiPlayerStatsJson(timeoutPct = 5.0, wins = 100, losses = 50, draws = 10),
        archiveKey           -> archiveJson(games)
      )
      // timeoutPct > 0 triggers archive fetch; not high enough to reject
      val criteria = makeCriteria().copy(dailyMaxTimeoutPercent = Some(10.0))
      for {
        _          <- seedDb
        criteriaId <- seedCriteria(criteria)
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None)
        client     <- fakeChessComClient(responses)
        _          <- evalCandidates(client, runId, List(Username.wrap("alice")), criteria)
        cache      <- PlayerRecruitmentCache.selectId(pid0)
      } yield assertTrue(
        cache.isDefined,
        cache.get.lastDailyTimeoutAt.isEmpty // blitz timeout should not be stored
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
      _          <- seedDb
      _          <- Club.upsert(Club(bannedClubId, Times.t0, ClubSlug("banned-club"), "Banned Club", None, None, None))
      criteriaId <- seedCriteria(criteria)
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None)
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
      priorRunId <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Instant.now(), None, None)
      _ <- RecruitmentCandidate.insertIfNew(
        RecruitmentCandidate(priorRunId, pid0, Instant.now(), CandidateOutcome.Invited, None, None)
      )
      // Now evaluate alice again
      runId  <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None)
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
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None)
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
              lastListed = None
            )
          )
        )
        runId  <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None)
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
              lastListed = None
            )
          )
        )
        runId  <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None)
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
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None)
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
          jobRunIdOption = None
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
          jobRunIdOption = None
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
        _ <- Club.upsert(Club(sizableClubId, Times.t0, ClubSlug("sizable-club"), "Sizable Club", Some(500), None, None))
        _ <- seedPlayer(pid0)
        _ <- ClubAdmin.addForClub(sizableClubId, Set(pid0))
        criteriaId <- seedCriteria(criteria)
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None)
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
      _ <- Club.upsert(Club(sizableClubId, Times.t0, ClubSlug("small-club"), "Small Club", Some(50), None, None))
      _ <- seedPlayer(pid0)
      _ <- ClubAdmin.addForClub(sizableClubId, Set(pid0))
      criteriaId <- seedCriteria(criteria)
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None)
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
      runId           <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None)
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
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None)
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
        unresolved = AdminResolution(Set.empty, Set(Username("alice")))
      } yield assertTrue(
        CheckAdminOfDiscoveredClub.isListedAdmin(apiClub, Candidate(alice, Username("alice")), unresolved),
        // Renamed to alice since their profile was read: the list names who they are now.
        CheckAdminOfDiscoveredClub.isListedAdmin(apiClub, Candidate(stranger, Username("alice")), unresolved),
        !CheckAdminOfDiscoveredClub.isListedAdmin(apiClub, Candidate(stranger, Username("stranger")), unresolved)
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
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None)
      client     <- fakeChessComClient(responses)
      _          <- evalCandidates(client, runId, List(Username("alice"), Username("bob")), criteria)
      cands      <- RecruitmentCandidate.selectByRun(runId)
    } yield assertTrue(
      cands.size == 2,
      cands.forall(recordedOf(_) == rejectedFor(RejectionReason.AdminOfDiscoveredClub))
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
      runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None)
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
      runId           <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None)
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
