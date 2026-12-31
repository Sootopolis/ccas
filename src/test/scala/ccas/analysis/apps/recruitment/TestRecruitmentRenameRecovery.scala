package ccas.analysis.apps.recruitment

import java.net.URI
import java.time.Instant

import zio.{Ref, RIO, ZIO, ZLayer}
import zio.http.URL
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault, ZTestLogger}

import ccas.analysis.apps.TestTimes
import ccas.analysis.apps.recruitment.RecruitmentFilterDefs.CheckAdminOfDiscoveredClub.FetchedAdminClubs
import ccas.analysis.apps.recruitment.RecruitmentTestSupport.*
import ccas.analysis.tables.*
import ccas.analysis.tables.subtypes.RecruitmentRunId
import ccas.api.misc.enums.{ClubMatchStatus, PlayerStatus, PlayerStatusCategory, TimeClass}
import ccas.api.misc.subtypes.{ClubMatchId, ClubSlug, Elo, PlayerId, Username}
import ccas.api.player.ApiPlayer
import ccas.utils.ProgressDisplay
import ccas.utils.client.{BodyStore, ChessComClient, ReportedNotFound}
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient}

/** Exercises rename recovery on the recruitment-side player fetches wired in PR for issue #22, and what an evaluation
  * does with the handle it recovers.
  *
  * Most tests record the player holding the stale handle and then the canonical (post-rename) one, so the resolver's
  * Tier A history lookup can rediscover the canonical name without needing a board endpoint trick.
  */
object TestRecruitmentRenameRecovery extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = suite("TestRecruitmentRenameRecovery")(
    fetchTmStatsRecoversFromArchive404,
    checkTmStatsReadsCachedArchivesUnderRecoveredHandle,
    recentArchivesSearchesOncePerRename,
    recentArchivesFailedSearchRunsOnce,
    recentArchivesKeepsThe404WithNoNewName,
    recentArchivesDoesNotSearchForWhoeverAnswers,
    checkOpponentMatchWrapRecoversFromMatches404,
    checkClubsWrapRecoversFromClubs404,
    checkOngoingGamesWrapRecoversFromGames404,
    checkDailyStatsWrapRecoversFromStats404,
    checkDailyArchivesWrapRecoversFromArchive404,
    renameBetweenMonthsKeepsTheOpponentsTimeoutTheirs,
    checkTmStatsWrapRecoversFromArchive404,
    statsFiltersReadGamesUnderAnsweredHandle,
    recoveredHandleIsNotWrittenBack,
    failedEvaluationLeavesStoredNameAlone,
    gatherClubCandidatesRecoversViaTierBMatchRef,
    recruitConfirmsRenamedCandidateById,
    recruitDoesNotTakeAMissingNameAsItsFormerHolder,
    recruitConfirmsCandidatesSharingAHandleById,
    twoNamesInTurnWriteAndFindOnce,
    twoNamesAtOnceWriteAndFindOnce,
    failedSecondEvaluationKeepsFirstRow,
    recruitCountsPlayerListedUnderTwoNamesOnce,
    recruitFindsRenamedHeldOverById,
    recruitEvaluatesHeldOverNotTheNamesTaker,
    recruitFindsHeldOverWithoutANameById,
    recruitFindsHeldOverWhoseNameAMemberTook,
    recruitDoesNotScoutHeldOverWhoRenamedAndJoined,
    recruitEvaluatesRenamedHeldOverOnce,
    recruitSettlesHeldOverFoundUnderNoName,
    recruitFindsUnderANewNameWhomItCouldNotFindByTheOld,
    recruitKeepsHeldOverWhenTheCheckUnderANewNameFails,
    recruitEvaluatesSomeoneNotFoundOnceAClubListsThem,
    recruitEvaluatesWhoeverHoldsTheDeadNameNow,
    recruitKeepsHeldOverWhoseNewNameCannotBeChecked,
    recruitKeepsHeldOverWhoseBoardIsOutOfDate,
    recruitFindsRenamedFinishedMatchOpponentById
  ).provideShared(
    FreshSchemaLayer(schema = "test_recruitment_rename_recovery", onInit = Tables.ensureTables),
    ZLayer.succeed(ProgressDisplay.make(enabled = false))
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock

  private val staleU = Username("alice-old")
  private val freshU = Username("alice-new")
  private val pid    = pid0 // PlayerId(200) per RecruitmentTestSupport

  private val freshProfile = Map("player/alice-new" -> apiPlayerJson(200, "alice-new"))

  // Chess.com answering the name the player left with the profile they hold now: how a run meets one player under two
  // names, since a name reported missing is no longer taken as its former holder's (#634).
  private val oldNameAnswersFresh = freshProfile + ("player/alice-old" -> apiPlayerJson(200, "alice-new"))

  /** The profile lags the rename and still answers under alice-old, while the endpoints after it have moved on. */
  private val laggingProfile = Map(
    "player/alice-old" -> apiPlayerJson(200, "alice-old"),
    "player/alice-new" -> apiPlayerJson(200, "alice-new")
  )

  /** Records the stale handle and then the canonical one in `player_name`, so Tier A succeeds. */
  private def seedRenameHistory: RIO[PostgresClient, Unit] = {
    val joined = Instant.parse("2019-01-01T00:00:00Z")
    for {
      _ <- seedDb
      _ <- Player.insertIfNew(Player(pid, joined, staleU, PlayerStatusCategory.Active, None, joined))
      _ <- Player.updateCurrentState(
        Player(pid, joined, freshU, PlayerStatusCategory.Active, None, Instant.parse("2020-01-01T00:00:00Z"))
      )
    } yield ()
  }

  /** [[seedRenameHistory]], then a run under `makeCriteria()` to evaluate in. */
  private def seedRenameHistoryAndRun: RIO[PostgresClient, RecruitmentRunId] =
    for {
      _          <- seedRenameHistory
      criteriaId <- seedCriteria(makeCriteria())
      runId <- RecruitmentRun.insert(
        clubId = clubId,
        criteriaId = criteriaId,
        trigger = RunTrigger.Cli,
        startedAt = Times.t0,
        target = None,
        jobRunIdOption = None,
        countedFrom = None
      )
    } yield runId

  /** ApiPlayer pre-set to the stale handle to mimic mid-pipeline state. The filter wrap passes
    * `apiPlayer.playerId` as the resolver hint.
    */
  private val staleApiPlayer: ApiPlayer = ApiPlayer(
    playerId = pid,
    username = staleU,
    name = None,
    country = URL.fromURI(URI("https://api.chess.com/pub/country/US")).get,
    location = None,
    status = PlayerStatus.Basic,
    joined = Instant.parse("2020-01-01T00:00:00Z").getEpochSecond,
    lastOnline = Instant.parse("2020-01-01T00:00:00Z").getEpochSecond,
    title = None,
    avatar = None,
    followers = 0,
    isStreamer = false,
    verified = false,
    fide = None
  )

  private val staleCandidate: CandidateContext =
    CandidateContext.initial(ListedPlayer(staleU, None), CandidateSource.SourceClub).copy(apiPlayerOption =
      Some(staleApiPlayer)
    )

  private def runContext(client: ChessComClient): RIO[Any, RunContext] =
    for {
      discoveredOpponents <- Ref.make(Set.empty[Username])
      failedAdminSlugs    <- Ref.make(Set.empty[ClubSlug])
      fetchedAdminClubs   <- Ref.make(FetchedAdminClubs.empty)
    } yield RunContext(
      client = client,
      criteria = makeCriteria().copy(
        maxClubs = Some(50),
        dailyMaxTimeoutPercent = Some(10.0),
        dailyMinTmGamesFinished = Some(0)
      ),
      clubId = clubId,
      clubMatchIds = Set.empty,
      formerMemberIds = Set.empty,
      adminExcludedPlayerIds = Set.empty,
      excludedSlugs = Set.empty,
      now = Instant.now(),
      discoveredOpponents = discoveredOpponents,
      failedAdminSlugs = failedAdminSlugs,
      fetchedAdminClubs = fetchedAdminClubs
    )

  private def freshArchives(now: Instant, archive: String): Map[String, String] =
    archivesInWindow("alice-new", now, archive)

  /** A daily game alice-new lost on time a day before `now`: read under the stale handle, the opponent did. */
  private def timeoutGame(now: Instant, matchUrl: Option[String]): String = archiveGameJson(
    white = "alice-new",
    black = "opponent",
    whiteResult = "timeout",
    blackResult = "win",
    endTime = now.minusSeconds(86400).getEpochSecond,
    matchUrl = matchUrl
  )

  private val someMatch = Some("https://www.chess.com/match/9999")

  // --- fetchTmStats ---

  private def fetchTmStatsRecoversFromArchive404 =
    test("fetchTmStats: archive 404 → resolver Tier A → retries with fresh username") {
      val now = Instant.parse("2026-04-01T00:00:00Z")
      // Build one archive month with a non-timeout daily team-match game so opponent extraction has signal.
      val game = archiveGameJson(
        white = "alice-new",
        black = "opponent",
        whiteResult = "win",
        blackResult = "checkmated",
        endTime = now.minusSeconds(86400).getEpochSecond,
        matchUrl = Some("https://www.chess.com/match/9999"),
        timeClass = "daily"
      )
      val months    = RecruitmentStatsHelpers.recentArchiveMonths(now, 90)
      val responses = freshProfile ++ freshArchives(now, archiveJson(List(game)))
      val criteria  = makeCriteria().copy(dailyMinTmGamesFinished = Some(0), dailyMaxTmTimeoutPercent = Some(50.0))
      for {
        _      <- seedRenameHistory
        client <- fakeChessComClient(responses = responses, failures = Set("alice-old"))
        result <- RecruitmentStatsHelpers.fetchTmStats(
          client = client,
          username = staleU,
          playerIdHint = pid,
          criteria = criteria,
          now = now,
          recentArchivesOption = None
        )
      } yield assertTrue(
        result.gamesFinished == months.size,
        result.opponentUsernames == Set(Username("opponent")),
        // Predicates must use the post-rename effective username (alice-new), not the stale input. If they used the
        // stale name, `sideOf` would treat alice-new as the "opponent" and miscount.
        result.timeoutPct.contains(0.0),
        result.username == freshU
      )
    }

  private def checkTmStatsReadsCachedArchivesUnderRecoveredHandle =
    test("CheckTmStats: archives read by a recovering CheckDailyArchives are read under the recovered handle") {
      // CheckTmStats reuses CheckDailyArchives' archives without fetching, so only the handle CheckDailyArchives wrote
      // back tells it which side of each game is the candidate's. Under the stale one, the timeout counts as the
      // opponent's.
      val now       = Instant.now()
      val responses = freshProfile ++ freshArchives(now, archiveJson(List(timeoutGame(now, someMatch))))
      for {
        _      <- seedRenameHistory
        client <- fakeChessComClient(responses = responses, failures = Set("alice-old"))
        runCtx <- runContext(client).map(_.copy(now = now))
        daily  <- RecruitmentFilterDefs.CheckDailyArchives.apply(FilterEnv(runCtx, staleCandidate))
        tm     <- RecruitmentFilterDefs.CheckTmStats.apply(FilterEnv(runCtx, daily.candidate))
      } yield assertTrue(
        daily.candidate.recentArchivesOption.isDefined,
        tm.candidate.cacheOption.flatMap(_.tmTimeoutPct90d).contains(100.0)
      )
    }

  // --- recentArchives ---

  // A window of four months, September to December.
  private val decemberNow = Instant.parse("2026-12-22T00:00:00Z")

  private def profilesAsked(paths: List[String]): List[String] =
    paths.filter(_.matches("/pub/player/[^/]+")).map(_.stripPrefix("/pub/player/"))

  private def archivesAsked(paths: List[String], username: String): List[String] =
    paths.map(_.stripPrefix("/pub/")).filter(_.startsWith(s"player/$username/games/"))

  private def recentArchivesSearchesOncePerRename =
    test("recentArchives: a renamed player's months lead to one search, and every month is read under the new name") {
      val archives = freshArchives(decemberNow, archiveJson(List(timeoutGame(decemberNow, someMatch))))
      for {
        _               <- seedRenameHistory
        (client, asked) <- pathRecordingClient(freshProfile ++ archives, failures = Set("alice-old"))
        (name, read)    <- RecruitmentStatsHelpers.recentArchives(client, staleU, pid, decemberNow)
        paths           <- asked.get
      } yield assertTrue(
        name == freshU,
        read.size == 4,
        read.forall(_.games.size == 1),
        profilesAsked(paths) == List("alice-new"),
        archivesAsked(paths, "alice-new").sorted == archives.keys.toList.sorted
      )
    }

  private def recentArchivesFailedSearchRunsOnce =
    test("recentArchives: a search that cannot find the player's new name runs once") {
      val board = Map(
        "match/8001/1"      -> apiMatchBoardJson(8001L, 1, "stranger-a", "stranger-b"),
        "player/stranger-a" -> apiPlayerJson(251, "stranger-a"),
        "player/stranger-b" -> apiPlayerJson(252, "stranger-b")
      )
      for {
        _               <- seedDb *> seedNamed(pid, staleU.value) *> seedBoardOfAlice
        (client, asked) <- pathRecordingClient(board, failures = Set("alice-old"))
        result          <- RecruitmentStatsHelpers.recentArchives(client, staleU, pid, decemberNow).either
        paths           <- asked.get
      } yield assertTrue(
        result.left.exists(_.getMessage.contains("none of the names checked answers for them")),
        profilesAsked(paths).sorted == List("stranger-a", "stranger-b")
      )
    }

  private def recentArchivesKeepsThe404WithNoNewName =
    test("recentArchives: with no new name to find, the original 404 stands") {
      for {
        _               <- seedDb *> seedNamed(pid, staleU.value)
        (client, asked) <- pathRecordingClient(Map.empty, failures = Set("alice-old"))
        result          <- RecruitmentStatsHelpers.recentArchives(client, staleU, pid, decemberNow).either
        paths           <- asked.get
      } yield assertTrue(
        result.left.exists {
          case e: ReportedNotFound => e.url.encode.contains("/player/alice-old/games/2026/")
          case _                   => false
        },
        archivesAsked(paths, "alice-old").size == paths.size
      )
    }

  private def recentArchivesDoesNotSearchForWhoeverAnswers =
    test("recentArchives: a player whose months all answer is not searched for") {
      val archives = archivesInWindow("alice-old", decemberNow, archiveJson(Nil))
      for {
        _               <- seedRenameHistory
        (client, asked) <- pathRecordingClient(freshProfile ++ archives, failures = Set.empty)
        (name, read)    <- RecruitmentStatsHelpers.recentArchives(client, staleU, pid, decemberNow)
        paths           <- asked.get
      } yield assertTrue(
        name == staleU,
        read.size == 4,
        archivesAsked(paths, "alice-old").sorted == archives.keys.toList.sorted,
        paths.size == 4
      )
    }

  // --- Filter wraps ---

  private def checkOpponentMatchWrapRecoversFromMatches404 =
    test("CheckOpponentMatch: matches 404 → wrap recovers via Tier A and carries the fresh handle") {
      val responses = Map(
        "player/alice-new"         -> apiPlayerJson(200, "alice-new"),
        "player/alice-new/matches" -> emptyPlayerMatchesJson
      )
      for {
        _      <- seedRenameHistory
        client <- fakeChessComClient(responses = responses, failures = Set("alice-old"))
        runCtx <- runContext(client)
        cand = staleCandidate
        result <- RecruitmentFilterDefs.CheckOpponentMatch.apply(FilterEnv(runCtx, cand))
      } yield assertTrue(
        result.rejectionOption.isEmpty,
        result.candidate.playerMatchesOption.isDefined,
        result.candidate.username == freshU
      )
    }

  private def checkClubsWrapRecoversFromClubs404 =
    test("CheckClubs: clubs 404 → wrap recovers via Tier A and carries the fresh handle") {
      val responses = Map(
        "player/alice-new"       -> apiPlayerJson(200, "alice-new"),
        "player/alice-new/clubs" -> apiPlayerClubsJson(List("test-club"))
      )
      for {
        _      <- seedRenameHistory
        client <- fakeChessComClient(responses = responses, failures = Set("alice-old"))
        runCtx <- runContext(client)
        cand = staleCandidate
        result <- RecruitmentFilterDefs.CheckClubs.apply(FilterEnv(runCtx, cand))
      } yield assertTrue(
        result.rejectionOption.isEmpty,
        result.candidate.playerClubsOption.isDefined,
        result.candidate.username == freshU
      )
    }

  private def checkOngoingGamesWrapRecoversFromGames404 =
    test("CheckOngoingGames: games 404 → wrap recovers via Tier A and carries the fresh handle") {
      val responses = Map(
        "player/alice-new"       -> apiPlayerJson(200, "alice-new"),
        "player/alice-new/games" -> emptyCurrentGamesJson
      )
      for {
        _      <- seedRenameHistory
        client <- fakeChessComClient(responses = responses, failures = Set("alice-old"))
        runCtx <- runContext(client)
        cand = staleCandidate
        result <- RecruitmentFilterDefs.CheckOngoingGames.apply(FilterEnv(runCtx, cand))
      } yield assertTrue(
        result.rejectionOption.isEmpty,
        result.candidate.username == freshU
      )
    }

  private def checkDailyStatsWrapRecoversFromStats404 =
    test("CheckDailyStats: stats 404 → wrap recovers and carries the fresh handle") {
      val responses = Map(
        "player/alice-new"       -> apiPlayerJson(200, "alice-new"),
        "player/alice-new/stats" -> apiPlayerStatsJson(dailyElo = 1500, timeoutPct = 0.0),
        "player/alice-new/clubs" -> apiPlayerClubsJson()
      )
      for {
        _      <- seedRenameHistory
        client <- fakeChessComClient(responses = responses, failures = Set("alice-old"))
        runCtx <- runContext(client)
        cand = staleCandidate
        result <- RecruitmentFilterDefs.CheckDailyStats.apply(FilterEnv(runCtx, cand))
      } yield assertTrue(
        result.rejectionOption.isEmpty,
        result.candidate.cacheOption.exists(_.dailyElo.contains(Elo(1500))),
        result.candidate.username == freshU
      )
    }

  private def checkDailyArchivesWrapRecoversFromArchive404 =
    test("CheckDailyArchives: archive 404 → wrap recovers and carries the fresh handle") {
      val now       = Instant.now()
      val responses = freshProfile ++ freshArchives(now, archiveJson(List(timeoutGame(now, matchUrl = None))))
      for {
        _      <- seedRenameHistory
        client <- fakeChessComClient(responses = responses, failures = Set("alice-old"))
        runCtx <- runContext(client).map(_.copy(now = now))
        result <- RecruitmentFilterDefs.CheckDailyArchives.apply(FilterEnv(runCtx, staleCandidate))
      } yield assertTrue(
        result.rejectionOption.isEmpty,
        result.candidate.username == freshU,
        result.candidate.cacheOption.exists(_.lastDailyTimeoutAt.isDefined)
      )
    }

  private def renameBetweenMonthsKeepsTheOpponentsTimeoutTheirs =
    test("CheckDailyArchives: a rename that only some months answer to leaves the opponent's timeout theirs") {
      val now = Instant.now()
      def opponentTimedOut(player: String): String = archiveJson(
        List(
          archiveGameJson(
            white = player,
            black = "opponent",
            blackResult = "timeout",
            endTime = now.minusSeconds(86400).getEpochSecond
          )
        )
      )
      // The current month 404s under alice-old, while the months before it still answer to that name.
      val responses = freshProfile ++ freshArchives(now, opponentTimedOut("alice-new")) ++
        archivesInWindow("alice-old", now, opponentTimedOut("alice-old"))
      for {
        _      <- seedRenameHistory
        client <- fakeChessComClient(responses, notFound = Set(currentMonthArchiveKey("alice-old", now)))
        runCtx <- runContext(client).map(_.copy(now = now))
        result <- RecruitmentFilterDefs.CheckDailyArchives.apply(FilterEnv(runCtx, staleCandidate))
      } yield assertTrue(
        result.candidate.username == freshU,
        result.candidate.cacheOption.flatMap(_.dailyGamesFinished).exists(_ > 0),
        result.candidate.cacheOption.exists(_.lastDailyTimeoutAt.isEmpty)
      )
    }

  private def checkTmStatsWrapRecoversFromArchive404 =
    test("CheckTmStats: archive 404 → wrap recovers via Tier A and carries the fresh handle") {
      for {
        _      <- seedRenameHistory
        client <- fakeChessComClient(responses = freshProfile, failures = Set("alice-old"))
        runCtx <- runContext(client)
        cand = staleCandidate.copy(
          cacheOption = Some(PlayerRecruitmentCache.empty(playerId = pid, fetchedAt = runCtx.now))
        )
        result <- RecruitmentFilterDefs.CheckTmStats.apply(FilterEnv(runCtx, cand))
      } yield assertTrue(result.candidate.username == freshU)
    }

  private def statsFiltersReadGamesUnderAnsweredHandle = test(
    "CheckDailyArchives and CheckTmStats: a player renamed since we stored them has their games read under the handle Chess.com answered to, not ours"
  ) {
    val now       = Instant.now()
    val games     = List(timeoutGame(now, matchUrl = None), timeoutGame(now, someMatch))
    val responses = freshArchives(now, archiveJson(games))
    val joined    = Instant.parse("2019-01-01T00:00:00Z")
    for {
      _ <- seedDb
      // We still hold the name the player has left. Nothing recovers: the profile already answered under the new one.
      _      <- Player.insertIfNew(Player(pid, joined, staleU, PlayerStatusCategory.Active, None, joined))
      client <- fakeChessComClient(responses = responses)
      runCtx <- runContext(client).map(_.copy(now = now))
      cand = staleCandidate.copy(username = freshU, apiPlayerOption = Some(staleApiPlayer.copy(username = freshU)))
      daily <- RecruitmentFilterDefs.CheckDailyArchives.apply(FilterEnv(runCtx, cand))
      tm    <- RecruitmentFilterDefs.CheckTmStats.apply(FilterEnv(runCtx, daily.candidate))
    } yield assertTrue(
      daily.candidate.cacheOption.exists(_.lastDailyTimeoutAt.isDefined),
      tm.candidate.cacheOption.flatMap(_.tmTimeoutPct90d).contains(100.0)
    )
  }

  private def recoveredHandleIsNotWrittenBack =
    test("evaluateCandidate: a handle recovered mid-evaluation is not overwritten by the one the profile answered to") {
      for {
        runId   <- seedRenameHistoryAndRun
        client  <- fakeChessComClient(responses = laggingProfile, notFound = Set("player/alice-old/matches"))
        found   <- evalCandidates(client, runId, List(staleU), makeCriteria())
        current <- PlayerName.selectCurrentName(pid)
      } yield assertTrue(
        found == List(freshU),
        current.contains(freshU)
      )
    }

  private def failedEvaluationLeavesStoredNameAlone =
    test("evaluateCandidate: an evaluation that fails after recovering a rename leaves the stored name alone") {
      // CheckDailyArchives recovers alice-new, then can't read its archives, so the `Error` row is written from the
      // candidate as it entered CheckDailyArchives, still under alice-old.
      val now       = Instant.now()
      val responses = laggingProfile ++ freshArchives(now, "NOT VALID JSON")
      val missing   = archivesInWindow("alice-old", now, "").keySet
      for {
        runId   <- seedRenameHistoryAndRun
        client  <- fakeChessComClient(responses = responses, notFound = missing)
        _       <- evalCandidates(client, runId, List(staleU), makeCriteria().copy(dailyMinGamesFinished = Some(1)))
        rows    <- RecruitmentCandidate.selectByRun(runId)
        current <- PlayerName.selectCurrentName(pid)
      } yield assertTrue(
        rows.map(_.outcome) == List(CandidateOutcome.Error),
        current.contains(freshU)
      )
    }

  // --- Club slug recovery (PR 2) ---

  private def gatherClubCandidatesRecoversViaTierBMatchRef =
    test("gatherClubCandidates: club 404 → Tier B match-ref recovers canonical slug") {
      val staleSlug   = ClubSlug("renamed-old")
      val freshSlug   = ClubSlug("renamed-new")
      val staleClubId = sourceClubId // ClubId(600) per RecruitmentTestSupport
      val matchId     = ClubMatchId(8001)
      // Match endpoint exposes team1 URL → we put fresh-slug there so Tier B can read it.
      val matchJson = apiDailyMatchJson(
        matchId = 8001L,
        team1Club = "renamed-new",
        team2Club = "other-club",
        team1Players = List(("p1", 1)),
        team2Players = List(("p2", 1))
      )
      val responses = Map(
        s"club/${freshSlug.value}" -> apiClubJson(
          clubId = 600L,
          slug = freshSlug.value,
          admins = Nil,
          membersCount = 5
        ),
        s"club/${freshSlug.value}/members" -> apiClubMembersJson(List(("memberA", 0L), ("memberB", 0L))),
        s"match/8001"                      -> matchJson
      )
      val founded = Instant.parse("2020-01-01T00:00:00Z")
      for {
        _ <- seedDb
        // DB still believes the stale slug — so deriveHint, resolving it locally, finds clubId.
        _ <- Club.upsert(
          bareClub(staleClubId, founded, staleSlug, "Renamed").copy(membersCount = Some(5))
        )
        // ClubMatchRef seeds Tier B's match-endpoint trick.
        _ <- ClubMatch.upsert(
          ClubMatch(
            matchId = matchId,
            name = "Renamed match",
            status = ClubMatchStatus.Finished,
            timeClass = TimeClass.Daily,
            startTime = Some(Instant.parse("2020-01-01T00:00:00Z")),
            endTime = Some(Instant.parse("2020-01-02T00:00:00Z")),
            boards = 1,
            team1ClubIdOption = Some(staleClubId),
            team1ScoreX2 = 2,
            team2ClubIdOption = None,
            team2ScoreX2 = 0,
            fetchedAt = Instant.parse("2020-01-01T00:00:00Z"),
            processedBodyHash = None
          )
        )
        _ <- ClubMatchRef.upsert(ClubMatchRef(clubId = staleClubId, matchId = matchId, isLive = false, isTeam1 = true))
        client <- fakeChessComClient(responses = responses, failures = Set(staleSlug.value))
        result <- RecruitmentExplore.gatherClubCandidates(
          client = client,
          clubSlug = staleSlug,
          excludeSourceAdmins = false,
          existingUsernames = Set.empty,
          evaluatedUsernames = Set.empty
        )
        // DB row's slug should be updated to the fresh handle by the resolver's resolveAndPersist.
        updatedClub <- Club.selectId(staleClubId)
      } yield assertTrue(
        result == List(Username("memberA"), Username("memberB")),
        updatedClub.exists(_.slug == freshSlug)
      )
    }

  // --- Confirmation ---

  private def recruitConfirmsRenamedCandidateById = test(
    "recruit: a candidate whose handle answers with another name is confirmed by player id and logged under that name"
  ) {
    val joined = TestTimes.t0.getEpochSecond
    val responses = Map(
      s"club/$clubSlug"          -> apiClubJson(clubId.value, clubSlug.value),
      s"club/$clubSlug/members"  -> apiClubMembersJson(List(("existing", joined))),
      "club/source-club"         -> apiClubJson(sourceClubId.value, "source-club"),
      "club/source-club/members" -> apiClubMembersJson(List(("alice-old", joined))),
      "player/existing"          -> apiPlayerJson(199, "existing"),
      "player/alice-new"         -> apiPlayerJson(200, "alice-new"),
      "player/alice-old"         -> apiPlayerJson(200, "alice-new")
    )
    for {
      _       <- seedRenameHistory
      _       <- seedCriteria(makeCriteria())
      client  <- fakeChessComClient(responses = responses)
      run     <- runRecruit(client, sourceClubs = List(ClubSlug("source-club")))
      invited <- RecruitmentCandidate.selectInvitedByRun(run.runId)
      logged  <- ZTestLogger.logOutput.map(_.map(_.message()))
    } yield assertTrue(
      run.candidatesFound == 1,
      invited.map(_.playerId) == List(pid),
      logged.contains("  alice-new"),
      !logged.contains("  alice-old")
    )
  }.provideSomeLayer[PostgresClient & BodyStore & ProgressDisplay](ZTestLogger.default)

  // alice-old is reported missing and alice-new is the only player our records show held it; nothing ties the source
  // club's alice-old to them, so no one is evaluated in its place (#634).
  private def recruitDoesNotTakeAMissingNameAsItsFormerHolder =
    test("recruit: a candidate whose name 404s is not evaluated as its former holder") {
      val joined = TestTimes.t0.getEpochSecond
      val responses = Map(
        s"club/$clubSlug"          -> apiClubJson(clubId.value, clubSlug.value),
        s"club/$clubSlug/members"  -> apiClubMembersJson(List(("existing", joined))),
        "club/source-club"         -> apiClubJson(sourceClubId.value, "source-club"),
        "club/source-club/members" -> apiClubMembersJson(List(("alice-old", joined))),
        "player/existing"          -> apiPlayerJson(199, "existing"),
        "player/alice-new"         -> apiPlayerJson(200, "alice-new")
      )
      for {
        _      <- seedRenameHistory
        _      <- seedCriteria(makeCriteria())
        client <- fakeChessComClient(responses = responses, failures = Set("alice-old"))
        run    <- runRecruit(client, sourceClubs = List(ClubSlug("source-club")))
        rows   <- RecruitmentCandidate.selectByRun(run.runId)
      } yield assertTrue(run.candidatesFound == 0, rows.isEmpty)
    }

  // #254 step 5b: a handle can pass from one candidate to another within a run, the second answering under the handle
  // the first was verified holding. Each is confirmed as the player its profile fetch verified; confirming by handle
  // would mark whichever holds it last, and never the other.
  private def recruitConfirmsCandidatesSharingAHandleById =
    test("recruit: two candidates verified under one handle are each confirmed by player id") {
      val joined = TestTimes.t0.getEpochSecond
      val responses = Map(
        s"club/$clubSlug"          -> apiClubJson(clubId.value, clubSlug.value),
        s"club/$clubSlug/members"  -> apiClubMembersJson(List(("existing", joined))),
        "club/source-club"         -> apiClubJson(sourceClubId.value, "source-club"),
        "club/source-club/members" -> apiClubMembersJson(List(("handed-on", joined), ("took-it", joined))),
        "player/existing"          -> apiPlayerJson(199, "existing"),
        "player/handed-on"         -> apiPlayerJson(PlayerId.unwrap(pid0), "handed-on"),
        "player/took-it"           -> apiPlayerJson(PlayerId.unwrap(pid1), "handed-on")
      )
      for {
        _       <- seedDb
        _       <- seedCriteria(makeCriteria())
        client  <- fakeChessComClient(responses)
        run     <- runRecruit(client, sourceClubs = List(ClubSlug("source-club")))
        invited <- RecruitmentCandidate.selectInvitedByRun(run.runId)
      } yield assertTrue(run.candidatesFound == 2, invited.map(_.playerId).toSet == Set(pid0, pid1))
    }

  // --- One player, two names ---

  private def twoNamesInTurnWriteAndFindOnce =
    test("evaluateCandidate: a player listed under an old and then a current name is written and found once") {
      for {
        runId  <- seedRenameHistoryAndRun
        client <- fakeChessComClient(responses = oldNameAnswersFresh)
        found  <- evalCandidates(client, runId, List(staleU, freshU), makeCriteria())
        rows   <- RecruitmentCandidate.selectByRun(runId)
      } yield assertTrue(
        found == List(freshU),
        rows.map(row => (row.playerId, row.outcome)) == List((pid, CandidateOutcome.Deferred))
      )
    }

  private def twoNamesAtOnceWriteAndFindOnce =
    test("evaluateCandidate: a player's two names evaluated at once are written and found once") {
      for {
        runId  <- seedRenameHistoryAndRun
        client <- fakeChessComClient(responses = oldNameAnswersFresh)
        runCtx <- runContext(client)
        filters = RecruitmentFilters.buildFilterChain(runCtx.criteria)
        found <- ZIO.foreachPar(List(staleU, freshU).map(ListedPlayer(_, None)))(
          RecruitmentFilters.evaluateCandidate(runId, _, CandidateSource.SourceClub, runCtx, filters)
        )
        rows <- RecruitmentCandidate.selectByRun(runId)
      } yield assertTrue(
        found.flatten.map(_.playerId) == List(pid),
        rows.map(row => (row.playerId, row.outcome)) == List((pid, CandidateOutcome.Deferred))
      )
    }

  private def failedSecondEvaluationKeepsFirstRow = test(
    "evaluateCandidate: an evaluation that fails for a player the run already holds keeps the first row and carries on"
  ) {
    for {
      runId <- seedRenameHistoryAndRun
      // The row the evaluation under the player's other name already wrote.
      _ <- insertCandidate(runId, pid, Times.t0, CandidateOutcome.Deferred, source = None)
      client <- fakeChessComClient(
        responses = oldNameAnswersFresh + ("player/alice-new/stats" -> "NOT VALID JSON")
      )
      found <- evalCandidates(client, runId, List(staleU), makeCriteria())
      rows  <- RecruitmentCandidate.selectByRun(runId)
    } yield assertTrue(
      found.isEmpty,
      rows.map(row => (row.playerId, row.outcome)) == List((pid, CandidateOutcome.Deferred))
    )
  }

  private def recruitCountsPlayerListedUnderTwoNamesOnce =
    test("recruit: a player a source lists under two names completes the run and is counted once") {
      val joined = TestTimes.t0.getEpochSecond
      // One club listing both names stands in for the usual route in: an old name from our database beside the current
      // one from Chess.com. Either way both land in one chunk.
      val responses = Map(
        s"club/$clubSlug"          -> apiClubJson(clubId.value, clubSlug.value),
        s"club/$clubSlug/members"  -> apiClubMembersJson(List(("existing", joined))),
        "club/source-club"         -> apiClubJson(sourceClubId.value, "source-club"),
        "club/source-club/members" -> apiClubMembersJson(List(("alice-old", joined), ("alice-new", joined))),
        "player/existing"          -> apiPlayerJson(199, "existing"),
        "player/alice-new"         -> apiPlayerJson(200, "alice-new"),
        "player/alice-old"         -> apiPlayerJson(200, "alice-new")
      )
      for {
        _      <- seedRenameHistory
        _      <- seedCriteria(makeCriteria())
        client <- fakeChessComClient(responses = responses)
        run    <- runRecruit(client, sourceClubs = List(ClubSlug("source-club")))
        rows   <- RecruitmentCandidate.selectByRun(run.runId)
      } yield assertTrue(
        run.candidatesFound == 1,
        rows.map(row => (row.playerId, row.outcome)) == List((pid, CandidateOutcome.Invited))
      )
    }

  // --- Players our own rows list (#719) ---

  private val takerId = PlayerId(250)

  // Our rows say alice-old; the board alice played on names her as alice-new.
  private val renamedOnBoard = freshProfile ++ Map(
    s"club/$clubSlug"         -> apiClubJson(clubId.value, clubSlug.value),
    s"club/$clubSlug/members" -> apiClubMembersJson(Nil),
    "match/8001/1"            -> apiMatchBoardJson(8001L, 1, "alice-new", "opponent")
  )

  private val oldNameTaken = renamedOnBoard + ("player/alice-old" -> apiPlayerJson(takerId.value, "alice-old"))

  private val newNameInSourceClub = renamedOnBoard ++ Map(
    "club/source-club"         -> apiClubJson(sourceClubId.value, "source-club"),
    "club/source-club/members" -> apiClubMembersJson(List(("alice-new", Times.t0.getEpochSecond)))
  )

  private def membersOfClub(name: String): (String, String) =
    s"club/$clubSlug/members" -> apiClubMembersJson(List((name, Times.t0.getEpochSecond)))

  /** alice, whom we still know as alice-old, held over by an earlier run. */
  private def seedHeldOver: RIO[PostgresClient, Unit] = seedHeldOver(makeCriteria())

  private def seedHeldOver(criteria: RecruitmentCriteria): RIO[PostgresClient, Unit] =
    for {
      _          <- seedDb
      criteriaId <- seedCriteria(criteria)
      _          <- seedNamed(pid, staleU.value)
      earlier    <- insertRun(criteriaId)
      _          <- insertCandidate(earlier, pid, Times.t0, CandidateOutcome.Deferred, source = None)
    } yield ()

  private def seedBoardOfAlice: RIO[PostgresClient, Unit] =
    PlayerMatchRef.upsert(PlayerMatchRef(pid, ClubMatchId(8001), isLive = false, isTeam1 = true, boardIdx = 1)).unit

  private def stillHeld: RIO[PostgresClient, List[PlayerId]] =
    RecruitmentCandidate.selectDeferredByClub(clubId).map(_.map(_.playerId))

  private def recruitFindsRenamedHeldOverById =
    test("recruit: a held-over candidate who has renamed is found by player id and invited under the new name") {
      for {
        _       <- seedHeldOver *> seedBoardOfAlice
        client  <- fakeChessComClient(responses = renamedOnBoard, failures = Set("alice-old"))
        run     <- runRecruit(client, target = Some(5))
        rows    <- RecruitmentCandidate.selectByRun(run.runId)
        current <- PlayerName.selectCurrentName(pid)
        held    <- stillHeld
      } yield assertTrue(
        rows.map(row => (row.playerId, row.outcome, row.source)) ==
          List((pid, CandidateOutcome.Invited, Some(CandidateSource.HeldOver))),
        current.contains(freshU),
        held.isEmpty
      )
    }

  private def recruitEvaluatesHeldOverNotTheNamesTaker = test(
    "recruit: a held-over candidate whose name another account has taken is evaluated as themselves, not as that account"
  ) {
    for {
      _      <- seedHeldOver *> seedBoardOfAlice
      client <- fakeChessComClient(responses = oldNameTaken)
      run    <- runRecruit(client, target = Some(5))
      rows   <- RecruitmentCandidate.selectByRun(run.runId)
      taker  <- Player.selectId(takerId)
    } yield assertTrue(
      rows.map(row => (row.playerId, row.outcome)) == List((pid, CandidateOutcome.Invited)),
      taker.isEmpty
    )
  }

  private def recruitFindsHeldOverWithoutANameById =
    test("recruit: a held-over candidate who holds no name on record is found by player id") {
      for {
        _          <- seedHeldOver *> seedBoardOfAlice
        _          <- seedNamed(takerId, staleU.value)
        nameBefore <- PlayerName.selectCurrentName(pid)
        client     <- fakeChessComClient(responses = oldNameTaken)
        run        <- runRecruit(client, target = Some(5))
        rows       <- RecruitmentCandidate.selectByRun(run.runId)
      } yield assertTrue(
        nameBefore.isEmpty,
        rows.map(row => (row.playerId, row.outcome)) == List((pid, CandidateOutcome.Invited))
      )
    }

  private def recruitFindsHeldOverWhoseNameAMemberTook =
    test("recruit: a held-over candidate whose name a member of the club has taken is not passed over as that member") {
      for {
        _      <- seedHeldOver *> seedBoardOfAlice
        client <- fakeChessComClient(responses = oldNameTaken + membersOfClub("alice-old"))
        run    <- runRecruit(client, target = Some(5))
        rows   <- RecruitmentCandidate.selectByRun(run.runId)
        holder <- PlayerName.selectCurrentHolder(staleU)
      } yield assertTrue(
        holder.contains(takerId),
        rows.map(row => (row.playerId, row.outcome)) == List((pid, CandidateOutcome.Invited))
      )
    }

  private def recruitDoesNotScoutHeldOverWhoRenamedAndJoined =
    test("recruit: a held-over candidate who has renamed and joined the club is not scouted") {
      for {
        _               <- seedHeldOver *> seedBoardOfAlice
        (client, asked) <- recordingClient(renamedOnBoard + membersOfClub("alice-new"))
        run             <- runRecruit(client, target = Some(5))
        rows            <- RecruitmentCandidate.selectByRun(run.runId)
        names           <- asked.get
      } yield assertTrue(rows.isEmpty, !names.contains("alice-old"))
    }

  private def recruitEvaluatesRenamedHeldOverOnce =
    test("recruit: a held-over candidate found under a new name is not evaluated again when a source club lists it") {
      for {
        _               <- seedHeldOver *> seedBoardOfAlice
        (client, asked) <- recordingClient(newNameInSourceClub)
        _               <- runRecruit(client, target = Some(5), sourceClubs = List(ClubSlug("source-club")))
        names           <- asked.get
      } yield assertTrue(names == List("alice-old", "alice-new"))
    }

  private def recruitSettlesHeldOverFoundUnderNoName =
    test("recruit: a held-over candidate found under no name is settled, and costs the next run no request") {
      for {
        _               <- seedHeldOver
        (client, asked) <- recordingClient(renamedOnBoard)
        run             <- runRecruit(client, target = Some(5))
        rows            <- RecruitmentCandidate.selectByRun(run.runId)
        held            <- stillHeld
        askedFirst      <- asked.getAndSet(Nil)
        nextRun         <- runRecruit(client, target = Some(5))
        nextRows        <- RecruitmentCandidate.selectByRun(nextRun.runId)
        askedNext       <- asked.get
      } yield assertTrue(
        rows.map(row => row.playerId -> recordedOf(row)) == List(pid -> rejectedFor(RejectionReason.NameNotFound)),
        held.isEmpty,
        askedFirst == List("alice-old"),
        nextRows.isEmpty,
        askedNext.isEmpty
      )
    }

  private def recruitFindsUnderANewNameWhomItCouldNotFindByTheOld = test(
    "recruit: a held-over candidate found under no name is still invited when a source club lists them by their new one"
  ) {
    for {
      _      <- seedHeldOver
      client <- fakeChessComClient(responses = newNameInSourceClub)
      run    <- runRecruit(client, target = Some(5), sourceClubs = List(ClubSlug("source-club")))
      rows   <- RecruitmentCandidate.selectByRun(run.runId)
    } yield assertTrue(
      run.candidatesFound == 1,
      rows.map(row => (row.playerId, row.source, recordedOf(row))) ==
        List((pid, Some(CandidateSource.SourceClub), (CandidateOutcome.Invited, None)))
    )
  }

  private def recruitKeepsHeldOverWhenTheCheckUnderANewNameFails =
    test("recruit: a held-over candidate found under no name, then failing to be checked by their new one, stays held") {
      for {
        _      <- seedHeldOver
        client <- fakeChessComClient(newNameInSourceClub + ("player/alice-new/stats" -> "NOT VALID JSON"))
        run    <- runRecruit(client, target = Some(5), sourceClubs = List(ClubSlug("source-club")))
        rows   <- RecruitmentCandidate.selectByRun(run.runId)
        held   <- stillHeld
      } yield assertTrue(rows.map(recordedOf) == List((CandidateOutcome.Error, None)), held == List(pid))
    }

  private def recruitEvaluatesSomeoneNotFoundOnceAClubListsThem =
    test("recruit: someone found under no name is evaluated once a source club lists them, within `daysSinceRejected`") {
      for {
        _         <- seedHeldOver(makeCriteria(daysSinceRejected = Some(30)))
        client    <- fakeChessComClient(responses = newNameInSourceClub)
        firstRun  <- runRecruit(client, target = Some(5))
        firstRows <- RecruitmentCandidate.selectByRun(firstRun.runId)
        _       <- Player.updateCurrentState(Player(pid, Times.t0, freshU, PlayerStatusCategory.Active, None, Times.t1))
        nextRun <- runRecruit(client, target = Some(5), sourceClubs = List(ClubSlug("source-club")))
        nextRows <- RecruitmentCandidate.selectByRun(nextRun.runId)
      } yield assertTrue(
        firstRows.map(recordedOf) == List(rejectedFor(RejectionReason.NameNotFound)),
        nextRows.map(row => (row.playerId, row.outcome)) == List((pid, CandidateOutcome.Invited))
      )
    }

  private def recruitEvaluatesWhoeverHoldsTheDeadNameNow =
    test(
      "recruit: whoever a source club lists under a name that led to no one is evaluated, though we know it as another's"
    ) {
      val responses = newNameInSourceClub ++ oldNameTaken +
        ("club/source-club/members" -> apiClubMembersJson(List(("alice-old", Times.t0.getEpochSecond))))
      for {
        _            <- seedHeldOver(makeCriteria(daysSinceRejected = Some(30)))
        client       <- fakeChessComClient(responses = responses)
        firstRun     <- runRecruit(client, target = Some(5))
        firstRows    <- RecruitmentCandidate.selectByRun(firstRun.runId)
        holderBefore <- PlayerName.selectCurrentHolder(staleU)
        nextRun      <- runRecruit(client, target = Some(5), sourceClubs = List(ClubSlug("source-club")))
        nextRows     <- RecruitmentCandidate.selectByRun(nextRun.runId)
      } yield assertTrue(
        firstRows.map(row => row.playerId -> recordedOf(row)) == List(pid -> rejectedFor(RejectionReason.NameNotFound)),
        holderBefore.contains(pid),
        nextRows.map(row => (row.playerId, row.outcome)) == List((takerId, CandidateOutcome.Invited))
      )
    }

  private def recruitKeepsHeldOverWhoseNewNameCannotBeChecked =
    test("recruit: a held-over candidate whose new name cannot be checked stays held over, with no row") {
      for {
        _ <- seedHeldOver *> seedBoardOfAlice
        client <- fakeChessComClient(
          responses = renamedOnBoard,
          failures = Set("alice-old"),
          unreportedNotFound = Set("player/alice-new")
        )
        run  <- runRecruit(client, target = Some(5))
        rows <- RecruitmentCandidate.selectByRun(run.runId)
        held <- stillHeld
      } yield assertTrue(rows.isEmpty, held == List(pid))
    }

  private def recruitKeepsHeldOverWhoseBoardIsOutOfDate =
    test(
      "recruit: a held-over candidate whose board still shows the old name stays held over, with no row, and is logged"
    ) {
      val responses = renamedOnBoard ++ Map(
        "match/8001/1"    -> apiMatchBoardJson(8001L, 1, "alice-old", "opponent"),
        "player/opponent" -> apiPlayerJson(takerId.value, "opponent")
      )
      for {
        _      <- seedHeldOver *> seedBoardOfAlice
        client <- fakeChessComClient(responses = responses, failures = Set("alice-old"))
        run    <- runRecruit(client, target = Some(5))
        rows   <- RecruitmentCandidate.selectByRun(run.runId)
        held   <- stillHeld
        logged <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        rows.isEmpty,
        held == List(pid),
        logged.count(_.contains(s"Could not check player $pid, last known as alice-old")) == 1
      )
    }

  private def recruitFindsRenamedFinishedMatchOpponentById =
    test("recruit: a finished-match opponent who has renamed is found by player id") {
      val own       = PlayerId(251)
      val responses = renamedOnBoard + ("match/8001/1" -> apiMatchBoardJson(8001L, 1, "own-player", "alice-new"))
      for {
        _      <- seedDb
        _      <- seedCriteria(makeCriteria())
        _      <- seedNamed(own, "own-player") *> seedNamed(pid, staleU.value)
        _      <- seedMatchWithBoard(ClubMatchId(8001), Some(clubId), own, pid)
        client <- fakeChessComClient(responses = responses, failures = Set("alice-old"))
        run    <- runRecruit(client, target = Some(5), explore = true)
        rows   <- RecruitmentCandidate.selectByRun(run.runId)
      } yield assertTrue(
        rows.map(row => (row.playerId, row.outcome, row.source)) ==
          List((pid, CandidateOutcome.Invited, Some(CandidateSource.FinishedMatchOpponent)))
      )
    }
}
