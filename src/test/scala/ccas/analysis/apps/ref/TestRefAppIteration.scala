package ccas.analysis.apps.ref

import zio.{Clock, LogLevel, Scope, ZIO, ZLayer}
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault, ZTestLogger}

import RefUtils.{RefContext, UnresolvedPlayer}
import TestRefAppSupport.*

import ccas.analysis.apps.recruitment.RecruitmentTestSupport.apiDailyMatchJson
import ccas.analysis.tables.{ClubMatchRef, PlayerMatchRef, PlayerRefSkip, PlayerTournamentRef, RefSkipReason, Tables}
import ccas.api.misc.subtypes.{ClubMatchId, TournamentSlug, Username}
import ccas.utils.ProgressDisplay
import ccas.utils.client.BodyStore
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient}

object TestRefAppIteration extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = suite("TestRefAppIteration")(
    suiteIteration,
    suiteFullPopulate
  ).provideShared(
    FreshSchemaLayer(schema = "test_ref_app_iteration", onInit = Tables.ensureTables),
    Scope.default
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock

  // ==========================================================================
  // Suite: iteration and failed-URL cache
  // ==========================================================================

  private val matchId3 = 9003L

  private def suiteIteration = suite("iteration and failed-URL cache")(
    testFallsBackToSecondMatchWhenFirstMatch404s,
    testFallsBackToTournamentWhenAllMatchesFail,
    testFallsBackToSecondTournamentWhenFirstTournamentRound404s,
    testFailedTournamentUrlIsNotRetriedForAnotherPlayer,
    testFailedFetchIsLoggedOnce,
    testSkipTotalsAreLogged,
    testMissingSubjectIsLoggedAtInfo,
    testThisRunsSkipsAreCountedByReason,
    testClubResolutionIteratesPastFailedMatch
  )

  private def testFallsBackToSecondMatchWhenFirstMatch404s = test("falls back to second match when first match 404s") {
    val matchJson2 = apiDailyMatchJson(
      matchId = matchId2,
      team1Club = "our-club",
      team2Club = "other-club",
      team1Players = List(("alice", 5)),
      team2Players = List(("opponent1", 1))
    )
    for {
      _ <- seedDb
      client <- fakeChessComClient(
        Map(
          // alice has two matches; matchId1 will 404 (not in responses), matchId2 succeeds
          s"player/alice/matches"   -> apiPlayerMatchesJson(List((matchId1, Some(3)), (matchId2, Some(5)))),
          s"player/bob/matches"     -> emptyPlayerMatchesJson,
          s"player/charlie/matches" -> emptyPlayerMatchesJson,
          s"match/$matchId2"        -> matchJson2
          // match/$matchId1 not present -> 404
        )
      )
      _   <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
      ref <- PlayerMatchRef.selectId(pid0)
    } yield assertTrue(
      ref.isDefined,
      ref.get.matchId == ClubMatchId.wrap(matchId2),
      ref.get.boardIdx == 5
    )
  }

  private def testFallsBackToTournamentWhenAllMatchesFail = test("falls back to tournament when all matches fail") {
    for {
      _ <- seedDb
      client <- fakeChessComClient(
        Map(
          // alice has a match that will 404, then falls back to tournament
          s"player/alice/matches"       -> apiPlayerMatchesJson(List((matchId1, Some(3)))),
          s"player/bob/matches"         -> emptyPlayerMatchesJson,
          s"player/charlie/matches"     -> emptyPlayerMatchesJson,
          s"player/alice/tournaments"   -> apiPlayerTournamentsJson(List(("tourney-1", 5))),
          s"player/bob/tournaments"     -> emptyPlayerTournamentsJson,
          s"player/charlie/tournaments" -> emptyPlayerTournamentsJson,
          s"tournament/tourney-1/1"     -> apiTournamentRoundJson(List("alice", "other-player"))
          // match/$matchId1 not present -> 404
        )
      )
      _        <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
      matchRef <- PlayerMatchRef.selectId(pid0)
      tournRef <- PlayerTournamentRef.selectId(pid0)
    } yield assertTrue(
      matchRef.isEmpty,
      tournRef.isDefined,
      tournRef.get.tournamentSlug == TournamentSlug("tourney-1"),
      tournRef.get.playerIdx == 0
    )
  }

  private def testFallsBackToSecondTournamentWhenFirstTournamentRound404s =
    test("falls back to second tournament when first tournament round 404s") {
      for {
        _ <- seedDb
        client <- fakeChessComClient(
          Map(
            s"player/alice/matches"       -> emptyPlayerMatchesJson,
            s"player/bob/matches"         -> emptyPlayerMatchesJson,
            s"player/charlie/matches"     -> emptyPlayerMatchesJson,
            s"player/alice/tournaments"   -> apiPlayerTournamentsJson(List(("bad-tourney", 5), ("good-tourney", 5))),
            s"player/bob/tournaments"     -> emptyPlayerTournamentsJson,
            s"player/charlie/tournaments" -> emptyPlayerTournamentsJson,
            // bad-tourney/1 not present -> 404
            s"tournament/good-tourney/1" -> apiTournamentRoundJson(List("alice", "someone"))
          )
        )
        _   <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        ref <- PlayerTournamentRef.selectId(pid0)
      } yield assertTrue(
        ref.isDefined,
        ref.get.tournamentSlug == TournamentSlug("good-tourney"),
        ref.get.playerIdx == 0
      )
    }

  private def testFailedTournamentUrlIsNotRetriedForAnotherPlayer =
    test("failed tournament URL is not retried for another player") {
      // Both alice and bob share bad-tourney (which 404s) and good-tourney. They are resolved one after the other, as
      // two at once may each ask for a page before either has failed.
      val responses = Map(
        tournamentList("alice", "bad-tourney", "good-tourney"),
        tournamentList("bob", "bad-tourney", "good-tourney"),
        roundPage("good-tourney", "alice", "bob", "someone")
      )
      for {
        _          <- seedDb
        poolReadAt <- Clock.instant
        recording  <- recordingChessComClient(responses, notFound = Map.empty)
        (client, asked) = recording
        ctx <- RefContext.make(client, forceSkipped = false)
        _ <- ZIO.foreachDiscard(List(pid0 -> "alice", pid1 -> "bob")) { (playerId, username) =>
          RefResolution
            .resolvePlayer(ctx, UnresolvedPlayer(playerId, Username(username)), poolReadAt)
            .provideSomeLayer[PostgresClient](ZLayer.succeed(ProgressDisplay.make(enabled = false)))
        }
        aliceRef <- PlayerTournamentRef.selectId(pid0)
        bobRef   <- PlayerTournamentRef.selectId(pid1)
        paths    <- asked.get
      } yield assertTrue(
        aliceRef.exists(_.tournamentSlug == TournamentSlug("good-tourney")),
        bobRef.exists(_.tournamentSlug == TournamentSlug("good-tourney")),
        paths.count(_ == "/pub/tournament/bad-tourney/1") == 1
      )
    }

  private def testFailedFetchIsLoggedOnce =
    test("a match or round MatchRef can't fetch is logged once a run, with its URL and error") {
      val sharedMatch      = apiPlayerMatchesJson(List((matchId1, Some(3))))
      val sharedTournament = apiPlayerTournamentsJson(List(("bad-tourney", 5)))
      val matchUrl         = s"https://api.chess.com/pub/match/$matchId1"
      val roundUrl         = "https://api.chess.com/pub/tournament/bad-tourney/1"
      for {
        _ <- seedDb
        client <- fakeChessComClient(
          Map(
            s"player/alice/matches"     -> sharedMatch,
            s"player/bob/matches"       -> sharedMatch,
            s"player/alice/tournaments" -> sharedTournament,
            s"player/bob/tournaments"   -> sharedTournament,
            // The match answers 404, the round something that isn't one.
            "tournament/bad-tourney/1" -> """{"not":"a round"}"""
          )
        )
        _      <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        logged <- ZTestLogger.logOutput.map(_.filter(_.logLevel == LogLevel.Warning).map(_.message()))
      } yield assertTrue(
        logged.size == 2,
        logged.contains(s"  Failed fetch: HTTP 404 for: $matchUrl"),
        logged.exists(_.startsWith(s"  Failed fetch: unreadable answer from $roundUrl: "))
      )
    }.provideSomeLayer[PostgresClient & BodyStore & Scope](ZTestLogger.default)

  private def testSkipTotalsAreLogged = test("MatchRef's log gives the skip totals by reason") {
    for {
      _      <- seedDb
      now    <- Clock.instant
      _      <- PlayerRefSkip.upsert(PlayerRefSkip(pid0, RefSkipReason.NotFound, None, now)) // an earlier run's
      client <- fakeChessComClient(Map.empty)
      _      <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
      logged <- ZTestLogger.logOutput.map(_.map(_.message()))
    } yield assertTrue(
      logged.contains("All clubs on record as skipped: 2 (NoData 2)"),
      logged.contains("All players on record as skipped: 3 (NoData 2, NotFound 1)")
    )
  }.provideSomeLayer[PostgresClient & BodyStore & Scope](ZTestLogger.default)

  private val missingAliceAndOurClub = Map(
    "player/alice/matches"  -> reportedNotFoundBody("Player", "alice"),
    "club/our-club/matches" -> reportedNotFoundBody("Club", "our-club")
  )

  private def testMissingSubjectIsLoggedAtInfo =
    test("a subject Chess.com reports missing is logged at INFO, not as a warning") {
      for {
        _      <- seedDb
        client <- fakeChessComClient(Map.empty, notFound = missingAliceAndOurClub)
        _      <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        logged <- ZTestLogger.logOutput
        missing = logged.filter(_.message().contains(": 404 — ")).map { e =>
          e.message().trim.takeWhile(_ != ':') -> e.logLevel
        }
      } yield assertTrue(missing.sortBy(_._1) == List("alice" -> LogLevel.Info, "our-club" -> LogLevel.Info))
    }.provideSomeLayer[PostgresClient & BodyStore & Scope](ZTestLogger.default)

  private def testThisRunsSkipsAreCountedByReason = test("MatchRef's log counts this run's skips by reason") {
    for {
      _      <- seedDb
      client <- fakeChessComClient(Map.empty, notFound = missingAliceAndOurClub)
      _      <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
      logged <- ZTestLogger.logOutput.map(_.map(_.message()))
    } yield assertTrue(
      logged.contains("Clubs resolved: 0 (DB) + 0 (API) = 0 / 2, skipped: 2 new (NoData 1, NotFound 1)"),
      logged.contains("Players resolved: 0 (DB) + 0 (API) = 0 / 3, skipped: 3 new (NoData 2, NotFound 1)")
    )
  }.provideSomeLayer[PostgresClient & BodyStore & Scope](ZTestLogger.default)

  private def testClubResolutionIteratesPastFailedMatch = test("club resolution iterates past failed match") {
    val matchJson3 = apiDailyMatchJson(
      matchId = matchId3,
      team1Club = "our-club",
      team2Club = "other-club",
      team1Players = List(("player1", 1)),
      team2Players = List(("player2", 2))
    )
    for {
      _ <- seedDb
      client <- fakeChessComClient(
        Map(
          s"player/alice/matches"    -> emptyPlayerMatchesJson,
          s"player/bob/matches"      -> emptyPlayerMatchesJson,
          s"player/charlie/matches"  -> emptyPlayerMatchesJson,
          s"club/our-club/matches"   -> apiClubMatchesJson(List(matchId1, matchId3)),
          s"club/other-club/matches" -> emptyClubMatchesJson,
          // match/$matchId1 not present -> 404
          s"match/$matchId3" -> matchJson3
        )
      )
      _   <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
      ref <- ClubMatchRef.selectId(clubId0)
    } yield assertTrue(
      ref.isDefined,
      ref.get.matchId == ClubMatchId.wrap(matchId3),
      ref.get.isTeam1
    )
  }

  // ==========================================================================
  // Suite: full populate
  // ==========================================================================

  private def suiteFullPopulate = suite("full populate")(
    testResolvesBothPlayersAndClubsInOneRun,
    testAlreadyResolvedEntitiesAreNotReProcessed
  )

  private def testResolvesBothPlayersAndClubsInOneRun = test("resolves both players and clubs in one run") {
    val matchJson = apiDailyMatchJson(
      matchId = matchId1,
      team1Club = "our-club",
      team2Club = "other-club",
      team1Players = List(("alice", 3)),
      team2Players = List(("opponent1", 1))
    )
    for {
      _ <- seedDb
      client <- fakeChessComClient(
        Map(
          s"player/alice/matches"    -> apiPlayerMatchesJson(List((matchId1, Some(3)))),
          s"player/bob/matches"      -> emptyPlayerMatchesJson,
          s"player/charlie/matches"  -> emptyPlayerMatchesJson,
          s"club/our-club/matches"   -> apiClubMatchesJson(List(matchId1)),
          s"club/other-club/matches" -> emptyClubMatchesJson,
          s"match/$matchId1"         -> matchJson
        )
      )
      _         <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
      playerRef <- PlayerMatchRef.selectId(pid0)
      clubRef   <- ClubMatchRef.selectId(clubId0)
    } yield assertTrue(
      playerRef.isDefined,
      playerRef.get.matchId == ClubMatchId.wrap(matchId1),
      clubRef.isDefined,
      clubRef.get.matchId == ClubMatchId.wrap(matchId1)
    )
  }

  private def testAlreadyResolvedEntitiesAreNotReProcessed = test("already-resolved entities are not re-processed") {
    for {
      _ <- seedDb
      // Pre-seed match refs
      _ <- PlayerMatchRef.upsert(
        PlayerMatchRef(
          playerId = pid0,
          matchId = ClubMatchId.wrap(matchId1),
          isLive = false,
          isTeam1 = true,
          boardIdx = 3
        )
      )
      _ <- ClubMatchRef.upsert(
        ClubMatchRef(clubId = clubId0, matchId = ClubMatchId.wrap(matchId1), isLive = false, isTeam1 = true)
      )
      // Provide no API responses -- if populate tries to fetch, it would get empty/404
      client <- fakeChessComClient(
        Map(
          s"player/bob/matches"      -> emptyPlayerMatchesJson,
          s"player/charlie/matches"  -> emptyPlayerMatchesJson,
          s"club/other-club/matches" -> emptyClubMatchesJson
        )
      )
      _         <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
      playerRef <- PlayerMatchRef.selectId(pid0)
      clubRef   <- ClubMatchRef.selectId(clubId0)
    } yield assertTrue(
      playerRef.isDefined,
      playerRef.get.matchId == ClubMatchId.wrap(matchId1),
      playerRef.get.isTeam1,
      playerRef.get.boardIdx == 3,
      clubRef.isDefined,
      clubRef.get.matchId == ClubMatchId.wrap(matchId1),
      clubRef.get.isTeam1
    )
  }
}
