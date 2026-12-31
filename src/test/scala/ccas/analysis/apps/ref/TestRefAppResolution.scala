package ccas.analysis.apps.ref

import java.time.Duration

import zio.{Clock, Scope}
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault}

import RefUtils.RetryWindows
import TestRefAppSupport.*

import ccas.analysis.apps.recruitment.RecruitmentTestSupport.{apiClubJson, apiDailyMatchJson, apiPlayerClubsJson}
import ccas.analysis.tables.*
import ccas.api.club.ApiClubMatches
import ccas.api.misc.enums.PlayerStatusCategory.Active
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug, TournamentSlug, Username}
import ccas.utils.sql.FreshSchemaLayer

object TestRefAppResolution extends ZIOSpecDefault {

  private val t1 = t0.plusSeconds(86400)

  override def spec: Spec[Any, Throwable] = suite("TestRefAppResolution")(
    suitePlayerResolution,
    suiteClubResolution,
    suiteTournamentResolution
  ).provideShared(
    FreshSchemaLayer(schema = "test_ref_app_resolution", onInit = Tables.ensureTables),
    Scope.default
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock

  // ==========================================================================
  // Suite: player resolution
  // ==========================================================================

  // #254: a player holding no name has nothing to be fetched under, so it is not selected at all — not fetched, and
  // not skipped either, since a skip would record a failure it never had.
  private def testLeavesPlayerHoldingNoNameAlone = test("leaves a player holding no name alone") {
    for {
      _ <- seedDb
      // pid1 takes pid0's name, leaving pid0 holding none
      _      <- Player.updateCurrentState(Player(pid1, t0, Username("alice"), Active, None, t1))
      client <- fakeChessComClient(Map.empty)
      _      <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
      ref    <- PlayerMatchRef.selectId(pid0)
      skip   <- PlayerRefSkip.selectId(pid0)
      taker  <- PlayerRefSkip.selectId(pid1)
    } yield assertTrue(ref.isEmpty, skip.isEmpty, taker.isDefined)
  }

  private def suitePlayerResolution = suite("player resolution")(
    testResolvesPlayerOnTeam1,
    testResolvesPlayerOnTeam2,
    testSkipsPlayerWithNoFinishedMatchWithBoard,
    testSkipsPlayerNotFoundInEitherTeam,
    testApiErrorForOnePlayerDoesNotBlockOthers,
    testLeavesPlayerHoldingNoNameAlone,
    testTakenNameGetsNoMatchRef
  )

  private def testResolvesPlayerOnTeam1 = test("resolves player on team1") {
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
          s"player/alice/matches"   -> apiPlayerMatchesJson(List((matchId1, Some(3)))),
          s"player/bob/matches"     -> emptyPlayerMatchesJson,
          s"player/charlie/matches" -> emptyPlayerMatchesJson,
          s"match/$matchId1"        -> matchJson
        )
      )
      _   <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
      ref <- PlayerMatchRef.selectId(pid0)
    } yield assertTrue(
      ref.isDefined,
      ref.get.matchId == ClubMatchId.wrap(matchId1),
      ref.get.isTeam1,
      ref.get.boardIdx == 3
    )
  }

  private def testResolvesPlayerOnTeam2 = test("resolves player on team2") {
    val matchJson = apiDailyMatchJson(
      matchId = matchId2,
      team1Club = "some-club",
      team2Club = "bobs-club",
      team1Players = List(("opponent2", 1)),
      team2Players = List(("bob", 5))
    )
    for {
      _ <- seedDb
      client <- fakeChessComClient(
        Map(
          s"player/alice/matches"   -> emptyPlayerMatchesJson,
          s"player/bob/matches"     -> apiPlayerMatchesJson(List((matchId2, Some(5)))),
          s"player/charlie/matches" -> emptyPlayerMatchesJson,
          s"match/$matchId2"        -> matchJson
        )
      )
      _   <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
      ref <- PlayerMatchRef.selectId(pid1)
    } yield assertTrue(
      ref.isDefined,
      ref.get.matchId == ClubMatchId.wrap(matchId2),
      !ref.get.isTeam1,
      ref.get.boardIdx == 5
    )
  }

  private def testSkipsPlayerWithNoFinishedMatchWithBoard = test("skips player with no finished match with board") {
    for {
      _ <- seedDb
      client <- fakeChessComClient(
        Map(
          s"player/alice/matches"   -> apiPlayerMatchesJson(List((matchId1, None))),
          s"player/bob/matches"     -> emptyPlayerMatchesJson,
          s"player/charlie/matches" -> emptyPlayerMatchesJson
        )
      )
      _   <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
      ref <- PlayerMatchRef.selectId(pid0)
    } yield assertTrue(ref.isEmpty)
  }

  private def testSkipsPlayerNotFoundInEitherTeam = test("skips player not found in either team") {
    val matchJson = apiDailyMatchJson(
      matchId = matchId1,
      team1Club = "club-a",
      team2Club = "club-b",
      team1Players = List(("stranger1", 1)),
      team2Players = List(("stranger2", 2))
    )
    for {
      _ <- seedDb
      client <- fakeChessComClient(
        Map(
          s"player/alice/matches"   -> apiPlayerMatchesJson(List((matchId1, Some(3)))),
          s"player/bob/matches"     -> emptyPlayerMatchesJson,
          s"player/charlie/matches" -> emptyPlayerMatchesJson,
          s"match/$matchId1"        -> matchJson
        )
      )
      _   <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
      ref <- PlayerMatchRef.selectId(pid0)
    } yield assertTrue(ref.isEmpty)
  }

  private def testApiErrorForOnePlayerDoesNotBlockOthers = test("API error for one player does not block others") {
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
        responses = Map(
          s"player/alice/matches" -> apiPlayerMatchesJson(List((matchId1, Some(3)))),
          s"player/bob/matches"   -> emptyPlayerMatchesJson,
          s"match/$matchId1"      -> matchJson
        ),
        failures = Set("charlie")
      )
      _          <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
      aliceRef   <- PlayerMatchRef.selectId(pid0)
      charlieRef <- PlayerMatchRef.selectId(pid2)
    } yield assertTrue(
      aliceRef.isDefined,
      aliceRef.get.matchId == ClubMatchId.wrap(matchId1),
      charlieRef.isEmpty
    )
  }

  private def testTakenNameGetsNoMatchRef =
    test("a player whose name answers for someone else gets no match ref, and an IdMismatch skip") {
      for {
        _ <- seedDb
        client <- fakeChessComClient(
          Map(profile("alice", strangerId), matchList("alice", matchId1), matchPage(matchId1, "alice"))
        )
        _    <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        ref  <- PlayerMatchRef.selectId(pid0)
        skip <- PlayerRefSkip.selectId(pid0)
      } yield assertTrue(ref.isEmpty, skip.exists(_.reason == RefSkipReason.IdMismatch))
    }

  // ==========================================================================
  // Suite: club resolution
  // ==========================================================================

  private def suiteClubResolution = suite("club resolution")(
    testResolvesClubOnTeam1,
    testResolvesClubOnTeam2,
    testSkipsClubWithNoFinishedMatch,
    testSkipsClubNotFoundInEitherTeam,
    testDoesNotResolveClubUnderATakenName,
    testNameThatAnswersForAnotherClub,
    testTakenNameResolvedUnderNewOne,
    testOldNameStillReachesClub,
    testOldSkipDoesNotCoverNewName,
    testNewNameConfirmedOnce,
    testNewNameWithoutList,
    testMissingProfileSearchedOnce,
    testUnreadableClubProfile
  )

  // #254: a club whose name another club took keeps it as its display cache. Resolving under that would fetch the
  // taker's matches and record the taker's board side as this club's ref.
  private def testDoesNotResolveClubUnderATakenName = test("does not resolve a club under a name another club took") {
    for {
      _      <- seedDb
      _      <- Club.upsert(Club(clubId1, t0, clubSlug0, "Club 1", None, None, None, None))
      client <- fakeChessComClient(takenNameResponses(clubId1))
      _      <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
      loser  <- ClubMatchRef.selectId(clubId0)
      taker  <- ClubMatchRef.selectId(clubId1)
      skip   <- ClubRefSkip.selectId(clubId0)
    } yield assertTrue(loser.isEmpty, skip.isEmpty, taker.exists(_.isTeam1))
  }

  /** `our-club` answers as `taker`, down to its match page, so only the profile's id says the name has moved (#727). */
  private def takenNameResponses(taker: ClubId): Map[String, String] = Map(
    "club/our-club"         -> apiClubJson(ClubId.unwrap(taker), clubSlug0.value),
    "club/our-club/matches" -> apiClubMatchesJson(List(matchId1)),
    s"match/$matchId1" -> apiDailyMatchJson(
      matchId = matchId1,
      team1Club = "our-club",
      team2Club = "some-club",
      team1Players = List(("player1", 1)),
      team2Players = List(("player2", 2))
    )
  )

  private def testNameThatAnswersForAnotherClub = test(
    "a club whose name answers for another club gets no ref from that club's matches, and the name is recorded as the other club's"
  ) {
    for {
      _      <- seedDb
      client <- fakeChessComClient(takenNameResponses(takerClubId))
      _      <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
      ref    <- ClubMatchRef.selectId(clubId0)
      skip   <- ClubRefSkip.selectId(clubId0)
      holder <- ClubName.selectCurrentHolder(clubSlug0)
    } yield assertTrue(
      ref.isEmpty,
      skip.exists(_.reason == RefSkipReason.NotFound),
      holder.exists(_.clubId == takerClubId)
    )
  }

  /** [[takenNameResponses]], with our club found as `new-club` through its admin, alice. */
  private val takenNameAndNewOne: Map[String, String] = takenNameResponses(takerClubId) ++ Map(
    "player/alice/clubs"    -> apiPlayerClubsJson(List("new-club")),
    "club/new-club"         -> apiClubJson(ClubId.unwrap(clubId0), "new-club"),
    "club/new-club/matches" -> apiClubMatchesJson(List(matchId2)),
    s"match/$matchId2" -> apiDailyMatchJson(
      matchId = matchId2,
      team1Club = "some-club",
      team2Club = "new-club",
      team1Players = List(("player1", 1)),
      team2Players = List(("player2", 2))
    )
  )

  private def testTakenNameResolvedUnderNewOne =
    test("a club whose name was taken gets its ref under its new name, when one is found") {
      for {
        _      <- seedDb
        _      <- ClubAdmin.replaceForClub(clubId0, Set(pid0))
        client <- fakeChessComClient(takenNameAndNewOne)
        _      <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        ref    <- ClubMatchRef.selectId(clubId0)
        name   <- ClubName.selectCurrentName(clubId0)
      } yield assertTrue(
        ref.contains(ClubMatchRef(clubId0, ClubMatchId(matchId2), isLive = false, isTeam1 = false)),
        name.contains(ClubSlug("new-club"))
      )
    }

  private def testOldNameStillReachesClub =
    test("a club whose old name still reaches it has its new name recorded, and gets its ref under it") {
      val responses = takenNameAndNewOne + ("club/our-club" -> apiClubJson(ClubId.unwrap(clubId0), "new-club"))
      for {
        _      <- seedDb
        client <- fakeChessComClient(responses)
        _      <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        ref    <- ClubMatchRef.selectId(clubId0)
        name   <- ClubName.selectCurrentName(clubId0)
      } yield assertTrue(ref.exists(_.matchId == ClubMatchId(matchId2)), name.contains(ClubSlug("new-club")))
    }

  private def testOldSkipDoesNotCoverNewName =
    test("a club found under a new name has its matches tried, though it was skipped under the old one") {
      for {
        _      <- seedDb
        _      <- ClubAdmin.replaceForClub(clubId0, Set(pid0))
        client <- fakeChessComClient(takenNameAndNewOne)
        _      <- client.getResult[ApiClubMatches](ApiClubMatches.getUrl(ClubSlug("new-club"))) // another job's read
        now    <- Clock.instant
        lapsed = now.minus(Duration.ofDays(RetryWindows.ResolutionFailed + 1))
        _   <- ClubRefSkip.upsert(ClubRefSkip(clubId0, RefSkipReason.ResolutionFailed, None, lapsed))
        _   <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        ref <- ClubMatchRef.selectId(clubId0)
      } yield assertTrue(ref.exists(_.matchId == ClubMatchId(matchId2)))
    }

  private def testNewNameConfirmedOnce =
    test("a club found under a new name is not asked for its profile again") {
      for {
        _         <- seedDb
        _         <- ClubAdmin.replaceForClub(clubId0, Set(pid0))
        recording <- recordingChessComClient(takenNameAndNewOne, notFound = Map.empty)
        (client, asked) = recording
        _     <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        paths <- asked.get
        fromNewList = paths.dropWhile(_ != "/pub/club/new-club/matches")
      } yield assertTrue(fromNewList.nonEmpty, !fromNewList.contains("/pub/club/new-club"))
    }

  private def testNewNameWithoutList =
    test("a club whose new name has no match list is not looked for again") {
      val noList = Map("club/new-club/matches" -> reportedNotFoundBody("Club", "new-club"))
      for {
        _         <- seedDb
        _         <- ClubAdmin.replaceForClub(clubId0, Set(pid0))
        recording <- recordingChessComClient(takenNameAndNewOne, noList)
        (client, asked) = recording
        _     <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        skip  <- ClubRefSkip.selectId(clubId0)
        paths <- asked.get
      } yield assertTrue(
        skip.exists(_.reason == RefSkipReason.NotFound),
        paths.count(_ == "/pub/player/alice/clubs") == 1
      )
    }

  private def testMissingProfileSearchedOnce =
    test("a club whose match list answers but whose profile is reported missing is looked for once") {
      val missing = Map("club/our-club" -> reportedNotFoundBody("Club", "our-club"))
      for {
        _         <- seedDb
        _         <- ClubAdmin.replaceForClub(clubId0, Set(pid0))
        recording <- recordingChessComClient(takenNameResponses(takerClubId), missing)
        (client, asked) = recording
        _     <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        ref   <- ClubMatchRef.selectId(clubId0)
        skip  <- ClubRefSkip.selectId(clubId0)
        paths <- asked.get
      } yield assertTrue(
        ref.isEmpty,
        skip.exists(_.reason == RefSkipReason.NotFound),
        paths.count(_ == "/pub/player/alice/clubs") == 1
      )
    }

  private def testUnreadableClubProfile =
    test("a club whose profile can't be read gets no ref, and is retried as an API error") {
      for {
        _      <- seedDb
        client <- fakeChessComClient(takenNameResponses(takerClubId), failures = Set("our-club"))
        _      <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        ref    <- ClubMatchRef.selectId(clubId0)
        skip   <- ClubRefSkip.selectId(clubId0)
      } yield assertTrue(ref.isEmpty, skip.exists(_.reason == RefSkipReason.ApiError))
    }

  private def testResolvesClubOnTeam1 = test("resolves club on team1") {
    val matchJson = apiDailyMatchJson(
      matchId = matchId1,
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
          s"club/our-club/matches"   -> apiClubMatchesJson(List(matchId1)),
          s"club/other-club/matches" -> emptyClubMatchesJson,
          s"match/$matchId1"         -> matchJson
        )
      )
      _   <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
      ref <- ClubMatchRef.selectId(clubId0)
    } yield assertTrue(
      ref.isDefined,
      ref.get.matchId == ClubMatchId.wrap(matchId1),
      ref.get.isTeam1
    )
  }

  private def testResolvesClubOnTeam2 = test("resolves club on team2") {
    val matchJson = apiDailyMatchJson(
      matchId = matchId1,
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
          s"club/our-club/matches"   -> emptyClubMatchesJson,
          s"club/other-club/matches" -> apiClubMatchesJson(List(matchId1)),
          s"match/$matchId1"         -> matchJson
        )
      )
      _   <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
      ref <- ClubMatchRef.selectId(clubId1)
    } yield assertTrue(
      ref.isDefined,
      ref.get.matchId == ClubMatchId.wrap(matchId1),
      !ref.get.isTeam1
    )
  }

  private def testSkipsClubWithNoFinishedMatch = test("skips club with no finished match") {
    for {
      _ <- seedDb
      client <- fakeChessComClient(
        Map(
          s"player/alice/matches"    -> emptyPlayerMatchesJson,
          s"player/bob/matches"      -> emptyPlayerMatchesJson,
          s"player/charlie/matches"  -> emptyPlayerMatchesJson,
          s"club/our-club/matches"   -> emptyClubMatchesJson,
          s"club/other-club/matches" -> emptyClubMatchesJson
        )
      )
      _   <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
      ref <- ClubMatchRef.selectId(clubId0)
    } yield assertTrue(ref.isEmpty)
  }

  private def testSkipsClubNotFoundInEitherTeam = test("skips club not found in either team") {
    val matchJson = apiDailyMatchJson(
      matchId = matchId1,
      team1Club = "club-x",
      team2Club = "club-y",
      team1Players = List(("player1", 1)),
      team2Players = List(("player2", 2))
    )
    for {
      _ <- seedDb
      client <- fakeChessComClient(
        Map(
          s"player/alice/matches"   -> emptyPlayerMatchesJson,
          s"player/bob/matches"     -> emptyPlayerMatchesJson,
          s"player/charlie/matches" -> emptyPlayerMatchesJson,
          s"club/our-club/matches"  -> apiClubMatchesJson(List(matchId1)),
          s"match/$matchId1"        -> matchJson
        )
      )
      _   <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
      ref <- ClubMatchRef.selectId(clubId0)
    } yield assertTrue(ref.isEmpty)
  }

  // ==========================================================================
  // Suite: tournament resolution
  // ==========================================================================

  private def suiteTournamentResolution = suite("tournament resolution")(
    testResolvesPlayerViaTournamentRound1,
    testSkipsTournamentWherePlayerNotFoundInRound1,
    testTakenNameGetsNoTournamentRef
  )

  private def testResolvesPlayerViaTournamentRound1 = test("resolves player via tournament round 1") {
    for {
      _ <- seedDb
      client <- fakeChessComClient(
        Map(
          s"player/alice/matches"       -> emptyPlayerMatchesJson,
          s"player/bob/matches"         -> emptyPlayerMatchesJson,
          s"player/charlie/matches"     -> emptyPlayerMatchesJson,
          s"player/alice/tournaments"   -> apiPlayerTournamentsJson(List(("tourney-1", 5))),
          s"player/bob/tournaments"     -> emptyPlayerTournamentsJson,
          s"player/charlie/tournaments" -> emptyPlayerTournamentsJson,
          s"tournament/tourney-1/1"     -> apiTournamentRoundJson(List("other-player", "alice", "third-player"))
        )
      )
      _   <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
      ref <- PlayerTournamentRef.selectId(pid0)
    } yield assertTrue(
      ref.isDefined,
      ref.get.tournamentSlug == TournamentSlug("tourney-1"),
      ref.get.playerIdx == 1 // index in round 1 players
    )
  }

  private def testSkipsTournamentWherePlayerNotFoundInRound1 =
    test("skips tournament where player not found in round 1") {
      for {
        _ <- seedDb
        client <- fakeChessComClient(
          Map(
            s"player/alice/matches"       -> emptyPlayerMatchesJson,
            s"player/bob/matches"         -> emptyPlayerMatchesJson,
            s"player/charlie/matches"     -> emptyPlayerMatchesJson,
            s"player/alice/tournaments"   -> apiPlayerTournamentsJson(List(("tourney-1", 5))),
            s"player/bob/tournaments"     -> emptyPlayerTournamentsJson,
            s"player/charlie/tournaments" -> emptyPlayerTournamentsJson,
            s"tournament/tourney-1/1"     -> apiTournamentRoundJson(List("stranger1", "stranger2"))
          )
        )
        _   <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        ref <- PlayerTournamentRef.selectId(pid0)
      } yield assertTrue(ref.isEmpty)
    }

  private def testTakenNameGetsNoTournamentRef =
    test("a player whose name answers for someone else gets no tournament ref, and an IdMismatch skip") {
      for {
        _ <- seedDb
        client <- fakeChessComClient(
          Map(profile("alice", strangerId), tournamentList("alice", "tourney-1"), roundPage("tourney-1", "alice"))
        )
        _    <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        ref  <- PlayerTournamentRef.selectId(pid0)
        skip <- PlayerRefSkip.selectId(pid0)
      } yield assertTrue(ref.isEmpty, skip.exists(_.reason == RefSkipReason.IdMismatch))
    }
}
