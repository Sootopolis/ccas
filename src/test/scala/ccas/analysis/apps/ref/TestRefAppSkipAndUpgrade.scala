package ccas.analysis.apps.ref

import java.time.{Duration, Instant}
import java.time.temporal.ChronoUnit

import zio.{Clock, Scope, ZIO, ZLayer}
import zio.http.*
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault, ZTestLogger}

import RefUtils.{RefContext, RetryWindows, UnresolvedClub, UnresolvedPlayer}
import TestRefAppSupport.*

import ccas.analysis.apps.recruitment.RecruitmentTestSupport.{apiClubJson, apiDailyMatchJson}
import ccas.analysis.tables.*
import ccas.api.club.ApiClubMatches
import ccas.api.misc.enums.PlayerStatusCategory.Active
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug, TournamentSlug, Username}
import ccas.api.player.{ApiPlayerMatches, ApiPlayerTournaments}
import ccas.utils.ProgressDisplay
import ccas.utils.client.{BodyStore, ChessComClient, TestChessComClientSupport}
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient}

object TestRefAppSkipAndUpgrade extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = suite("TestRefAppSkipAndUpgrade")(
    suiteSkipTracking,
    suiteForceSkipped,
    suiteTournamentSorting,
    suiteUpgrade
  ).provideShared(
    FreshSchemaLayer(schema = "test_ref_app_skip_upgrade", onInit = Tables.ensureTables),
    Scope.default
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock

  // ==========================================================================
  // Suite: skip tracking
  // ==========================================================================

  private def suiteSkipTracking = suite("skip tracking")(
    testWritesNoDataSkipForPlayerWithNoMatchesAndNoTournaments,
    testWritesNoDataSkipForClubWithNoFinishedMatches,
    testWritesApiErrorSkipForPlayerWithApiFailure,
    testWritesResolutionFailedSkipWhenPlayerHasMatchesButNotInRoster,
    testSkippedPlayerIsExcludedFromSubsequentRun,
    testExpiredSkipAllowsRetryAndSkipRowDeletedOnResolution,
    testWritesNotFoundSkipForPlayerWithCanonical404,
    testWritesApiErrorSkipForPlayerWithTransient404,
    testWritesNotFoundSkipForClubWithCanonical404,
    testWritesApiErrorSkipForClubWithTransient404,
    testClubSkipWindowFromInstantGiven,
    testPlayerSkipWindowFromInstantGiven,
    testNotFoundPlayerStaysSkippedUnderTheSameName,
    testRenamedNotFoundPlayerIsRetriedUnderTheNewName,
    testNoSkipFromBeforeTheNameHoldsAnyoneBack,
    testNotFoundClubStaysSkippedUntilSomethingNew,
    testNotFoundClubIsRetriedOnANewerName,
    testNotFoundClubIsRetriedAfterClubDataRefreshesIt,
    testNotFoundClubReadsAnUnchangedListing,
    testApiErrorPlayerReadsAnUnchangedListing,
    testSkipUnderAnOldNameDoesNotCoverTheNewOne,
    testSkipFromTheRunThatFoundTheNewNameDoesNotCoverIt,
    testReadListingSkipStillPassesOverAnUnchangedListing,
    testSkipIsDatedFromThePoolRead,
    testFailedRenameRecoverySkipsAsApiError,
    testFailedClubRenameRecoverySkipsAsApiError,
    testNoDataSkipStaysNoDataOnAnUnchangedListing
  )

  // The reviewer's case: ClubData records alice's new name after the pool was read, and rename recovery misses it.
  private def testSkipIsDatedFromThePoolRead =
    test("a skip is dated from when the run read its pool, so a name recorded later in the run counts as new") {
      for {
        _          <- seedDb
        poolReadAt <- Clock.instant.map(_.truncatedTo(ChronoUnit.MICROS))
        renamedAt  <- Clock.instant
        _          <- Player.updateCurrentState(Player(pid0, t0, Username("alice-2"), Active, None, renamedAt))
        client <- fakeChessComClient(
          Map.empty,
          notFound = Map(
            "player/alice/matches" -> reportedNotFoundBody("Player", "alice"),
            "player/alice-2"       -> reportedNotFoundBody("Player", "alice-2") // so recovery can't verify it
          )
        )
        ctx <- RefContext.make(client, forceSkipped = false)
        _ <- RefResolution
          .resolvePlayer(ctx, UnresolvedPlayer(pid0, Username("alice")), poolReadAt)
          .provideSomeLayer[PostgresClient](ZLayer.succeed(ProgressDisplay.make(enabled = false)))
        skip    <- PlayerRefSkip.selectId(pid0)
        now     <- Clock.instant
        nextRun <- RefApp.selectUnresolvedPlayers(forceSkipped = false, now)
      } yield assertTrue(
        skip.map(_.reason).contains(RefSkipReason.NotFound),
        skip.map(_.lastAttempted).contains(poolReadAt),
        nextRun.find(_.playerId == pid0).map(_.username).contains(Username("alice-2"))
      )
    }

  // alice's new name is recorded after the pool was read, and its verification fetch fails: recovery cannot tell
  // whether alice-2 is hers, which is neither a rename nor a NotFound, and must not end the run (#593).
  private def testFailedRenameRecoverySkipsAsApiError =
    test("a rename recovery that fails records an ApiError skip, and the run goes on") {
      for {
        _          <- seedDb
        poolReadAt <- Clock.instant.map(_.truncatedTo(ChronoUnit.MICROS))
        renamedAt  <- Clock.instant
        _          <- Player.updateCurrentState(Player(pid0, t0, Username("alice-2"), Active, None, renamedAt))
        client <- fakeChessComClient(
          Map.empty,
          failures = Set("alice-2"),
          notFound = Map("player/alice/matches" -> reportedNotFoundBody("Player", "alice"))
        )
        ctx <- RefContext.make(client, forceSkipped = false)
        resolved <- RefResolution
          .resolvePlayer(ctx, UnresolvedPlayer(pid0, Username("alice")), poolReadAt)
          .provideSomeLayer[PostgresClient](ZLayer.succeed(ProgressDisplay.make(enabled = false)))
        skip <- PlayerRefSkip.selectId(pid0)
      } yield assertTrue(!resolved, skip.map(_.reason).contains(RefSkipReason.ApiError))
    }

  // The club twin: our-club's new slug is recorded after the pool was read, and its verification answers 500.
  private def testFailedClubRenameRecoverySkipsAsApiError =
    test("a club rename recovery that fails records an ApiError skip, and the run goes on") {
      val routes: Routes[Any, Response] = Routes(
        Method.GET / "pub" / "club" / "our-club" / "matches" -> handler {
          Response.json(reportedNotFoundBody("Club", "our-club")).copy(status = Status.NotFound)
        },
        Method.GET / "pub" / "club" / "our-club-2" -> handler(Response.status(Status.InternalServerError))
      )
      for {
        _          <- seedDb
        poolReadAt <- Clock.instant.map(_.truncatedTo(ChronoUnit.MICROS))
        _          <- Club.upsert(Club(clubId0, t0, ClubSlug("our-club-2"), "Club 0", None, None, None, None))
        client     <- TestChessComClientSupport.fakeClient(routes)
        ctx        <- RefContext.make(client, forceSkipped = false)
        resolved <- RefResolution
          .resolveClub(ctx, UnresolvedClub(clubId0, clubSlug0), poolReadAt)
          .provideSomeLayer[PostgresClient](ZLayer.succeed(ProgressDisplay.make(enabled = false)))
        skip <- ClubRefSkip.selectId(clubId0)
      } yield assertTrue(!resolved, skip.map(_.reason).contains(RefSkipReason.ApiError))
    }

  private def testNoDataSkipStaysNoDataOnAnUnchangedListing =
    test("a subject skipped for having no matches stays NoData when its listings come back unchanged") {
      for {
        _      <- seedDb
        client <- fakeChessComClient(Map.empty) // every listing empty
        _      <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        now    <- Clock.instant
        lapsed = now.minus(Duration.ofDays(RetryWindows.NoData + 1))
        _      <- ClubRefSkip.upsert(ClubRefSkip(clubId0, RefSkipReason.NoData, None, lapsed))
        _      <- PlayerRefSkip.upsert(PlayerRefSkip(pid0, RefSkipReason.NoData, None, lapsed))
        _      <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        club   <- ClubRefSkip.selectId(clubId0)
        player <- PlayerRefSkip.selectId(pid0)
        logged <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        club.map(_.reason).contains(RefSkipReason.NoData),
        club.exists(_.lastAttempted.isAfter(lapsed)),
        player.map(_.reason).contains(RefSkipReason.NoData),
        player.exists(_.lastAttempted.isAfter(lapsed)),
        // the shortcut renewed them: re-reading an empty listing would also give NoData
        logged.contains("Club-matches listings unchanged (skipped candidate iteration): 1"),
        logged.contains("Player listings unchanged (skipped candidate iteration): matches=1, tournaments=1")
      )
    }.provideSomeLayer[PostgresClient & BodyStore & Scope](ZTestLogger.default)

  private val longAfter = Duration.ofDays(3650)

  private def testNotFoundPlayerStaysSkippedUnderTheSameName =
    test(
      "a player skipped as not found stays skipped, however long ago, while the name that 404'd is still the one we hold"
    ) {
      for {
        _         <- seedDb
        attempted <- Clock.instant // after seeding, so the name we hold is the one that 404'd
        _         <- PlayerRefSkip.upsert(PlayerRefSkip(pid0, RefSkipReason.NotFound, None, attempted))
        later     <- RefApp.selectUnresolvedPlayers(forceSkipped = false, attempted.plus(longAfter))
        forced    <- RefApp.selectUnresolvedPlayers(forceSkipped = true, attempted)
      } yield assertTrue(!later.exists(_.playerId == pid0), forced.exists(_.playerId == pid0))
    }

  private def testRenamedNotFoundPlayerIsRetriedUnderTheNewName =
    test("a renamed player skipped as not found is retried under the new name on the next run") {
      val matchJson = apiDailyMatchJson(
        matchId = matchId1,
        team1Club = "our-club",
        team2Club = "other-club",
        team1Players = List(("alice-2", 3)),
        team2Players = List(("opponent1", 1))
      )
      for {
        _ <- seedDb
        before <- fakeChessComClient(
          Map.empty,
          notFound = Map("player/alice/matches" -> reportedNotFoundBody("Player", "alice"))
        )
        _       <- runPopulate(before, forceSkipped = false, upgradeRefs = false)
        skipped <- PlayerRefSkip.selectId(pid0)
        renamed <- Clock.instant
        _       <- Player.updateCurrentState(Player(pid0, t0, Username("alice-2"), Active, None, renamed))
        after <- fakeChessComClient(
          Map(
            "player/alice-2/matches" -> apiPlayerMatchesJson(List((matchId1, Some(3)))),
            s"match/$matchId1"       -> matchJson
          )
        )
        _         <- runPopulate(after, forceSkipped = false, upgradeRefs = false)
        ref       <- PlayerMatchRef.selectId(pid0)
        skipAfter <- PlayerRefSkip.selectId(pid0)
      } yield assertTrue(
        skipped.map(_.reason).contains(RefSkipReason.NotFound),
        ref.map(_.boardIdx).contains(3),
        skipAfter.isEmpty
      )
    }

  private def testNoSkipFromBeforeTheNameHoldsAnyoneBack =
    test("a player or club skipped for any reason is retried as soon as a newer name is recorded for it") {
      def isRetried(reason: RefSkipReason) =
        for {
          _         <- seedDb
          attempted <- Clock.instant
          _         <- PlayerRefSkip.upsert(PlayerRefSkip(pid0, reason, None, attempted))
          _         <- ClubRefSkip.upsert(ClubRefSkip(clubId0, reason, None, attempted))
          held      <- isInPools(attempted)
          renamedAt <- Clock.instant
          _         <- Player.updateCurrentState(Player(pid0, t0, Username("alice-2"), Active, None, renamedAt))
          _         <- Club.upsert(Club(clubId0, t0, ClubSlug("our-club-2"), "Club 0", None, None, None, None))
          renamed   <- isInPools(attempted)
        } yield (reason, held, renamed)
      def isInPools(now: Instant) =
        for {
          players <- RefApp.selectUnresolvedPlayers(forceSkipped = false, now)
          clubs   <- RefApp.selectUnresolvedClubs(forceSkipped = false, now)
        } yield (players.exists(_.playerId == pid0), clubs.exists(_.clubId == clubId0))
      ZIO.foreach(RefSkipReason.values.toList)(isRetried).map { seen =>
        assertTrue(seen == RefSkipReason.values.toList.map(reason => (reason, (false, false), (true, true))))
      }
    }

  private def testNotFoundClubStaysSkippedUntilSomethingNew =
    test(
      "a club skipped as not found stays skipped, however long ago, while it holds the same name and ClubData has not refreshed it since"
    ) {
      for {
        _         <- seedDb
        attempted <- Clock.instant
        _         <- Club.updateFetchedAt(clubId0, attempted.minusSeconds(60))
        _         <- ClubRefSkip.upsert(ClubRefSkip(clubId0, RefSkipReason.NotFound, None, attempted))
        _      <- ClubRefSkip.upsert(ClubRefSkip(clubId1, RefSkipReason.NotFound, None, attempted)) // never refreshed
        later  <- RefApp.selectUnresolvedClubs(forceSkipped = false, attempted.plus(longAfter))
        forced <- RefApp.selectUnresolvedClubs(forceSkipped = true, attempted)
      } yield assertTrue(
        !later.exists(c => c.clubId == clubId0 || c.clubId == clubId1),
        forced.exists(_.clubId == clubId0),
        forced.exists(_.clubId == clubId1)
      )
    }

  private def testNotFoundClubIsRetriedOnANewerName =
    test("a club skipped as not found is retried as soon as a newer name is recorded for it") {
      for {
        _         <- seedDb
        attempted <- Clock.instant
        _         <- ClubRefSkip.upsert(ClubRefSkip(clubId0, RefSkipReason.NotFound, None, attempted))
        _         <- Club.upsert(Club(clubId0, t0, ClubSlug("our-club-2"), "Club 0", None, None, None, None))
        clubs     <- RefApp.selectUnresolvedClubs(forceSkipped = false, attempted)
      } yield assertTrue(clubs.find(_.clubId == clubId0).map(_.slug).contains(ClubSlug("our-club-2")))
    }

  private def testNotFoundClubIsRetriedAfterClubDataRefreshesIt =
    test("a club skipped as not found is retried as soon as ClubData refreshes it") {
      for {
        _         <- seedDb
        attempted <- Clock.instant
        _         <- ClubRefSkip.upsert(ClubRefSkip(clubId0, RefSkipReason.NotFound, None, attempted))
        _         <- Club.updateFetchedAt(clubId0, attempted.plusSeconds(1))
        clubs     <- RefApp.selectUnresolvedClubs(forceSkipped = false, attempted.plusSeconds(2))
      } yield assertTrue(clubs.exists(_.clubId == clubId0))
    }

  // ClubData caches the listing as it refreshes the club, so MatchRef finds it unchanged, though it never read it.
  private def testNotFoundClubReadsAnUnchangedListing =
    test("a club retried after a not-found skip reads its match listing even when the cache holds it unchanged") {
      val matchJson = apiDailyMatchJson(
        matchId = matchId1,
        team1Club = "our-club",
        team2Club = "other-club",
        team1Players = List(("player1", 1)),
        team2Players = List(("player2", 2))
      )
      for {
        _ <- seedDb
        before <- fakeChessComClient(
          Map.empty,
          notFound = Map("club/our-club/matches" -> reportedNotFoundBody("Club", "our-club"))
        )
        _       <- runPopulate(before, forceSkipped = false, upgradeRefs = false)
        skipped <- ClubRefSkip.selectId(clubId0)
        after <- fakeChessComClient(
          Map("club/our-club/matches" -> apiClubMatchesJson(List(matchId1)), s"match/$matchId1" -> matchJson)
        )
        _         <- after.getResult[ApiClubMatches](ApiClubMatches.getUrl(clubSlug0)) // ClubData's refresh
        refreshed <- Clock.instant
        _         <- Club.updateFetchedAt(clubId0, refreshed)
        _         <- runPopulate(after, forceSkipped = false, upgradeRefs = false)
        ref       <- ClubMatchRef.selectId(clubId0)
        skipAfter <- ClubRefSkip.selectId(clubId0)
      } yield assertTrue(
        skipped.map(_.reason).contains(RefSkipReason.NotFound),
        ref.map(_.matchId).contains(ClubMatchId.wrap(matchId1)),
        skipAfter.isEmpty
      )
    }

  private def testApiErrorPlayerReadsAnUnchangedListing =
    test("a player retried after an ApiError skip reads their listings even when the cache holds them unchanged") {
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
            "player/alice/matches" -> apiPlayerMatchesJson(List((matchId1, Some(3)))),
            s"match/$matchId1"     -> matchJson
          )
        )
        _   <- client.getResult[ApiPlayerMatches](ApiPlayerMatches.getUrl(Username("alice"))) // History's seeding
        now <- Clock.instant
        lapsed = now.minus(Duration.ofDays(RetryWindows.ApiError + 1))
        _         <- PlayerRefSkip.upsert(PlayerRefSkip(pid0, RefSkipReason.ApiError, None, lapsed))
        _         <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        ref       <- PlayerMatchRef.selectId(pid0)
        skipAfter <- PlayerRefSkip.selectId(pid0)
      } yield assertTrue(ref.map(_.boardIdx).contains(3), skipAfter.isEmpty)
    }

  // History recorded the new name and read its lists before MatchRef came to it, so MatchRef finds them unchanged.
  private def testSkipUnderAnOldNameDoesNotCoverTheNewOne =
    test(
      "a player or club renamed since its skip has its new name's lists read, though another job cached them first"
    ) {
      val responses = Map(
        matchList("alice-2", matchId1),
        tournamentList("bob-2", "tourney-1"),
        "club/our-club-2/matches" -> apiClubMatchesJson(List(matchId2)),
        "club/our-club-2"         -> apiClubJson(ClubId.unwrap(clubId0), "our-club-2"),
        matchPage(matchId1, "alice-2"),
        roundPage("tourney-1", "bob-2"),
        s"match/$matchId2" -> apiDailyMatchJson(
          matchId = matchId2,
          team1Club = "our-club-2",
          team2Club = "other-club",
          team1Players = List(("player1", 1)),
          team2Players = List(("player2", 2))
        )
      )
      for {
        _   <- seedDb
        now <- Clock.instant
        lapsed = now.minus(Duration.ofDays(RetryWindows.NoData + 1))
        _      <- PlayerRefSkip.upsert(PlayerRefSkip(pid0, RefSkipReason.ResolutionFailed, None, lapsed))
        _      <- PlayerRefSkip.upsert(PlayerRefSkip(pid1, RefSkipReason.NoData, None, lapsed))
        _      <- ClubRefSkip.upsert(ClubRefSkip(clubId0, RefSkipReason.ResolutionFailed, None, lapsed))
        _      <- Player.updateCurrentState(Player(pid0, t0, Username("alice-2"), Active, None, now))
        _      <- Player.updateCurrentState(Player(pid1, t0, Username("bob-2"), Active, None, now))
        _      <- Club.upsert(Club(clubId0, t0, ClubSlug("our-club-2"), "Club 0", None, None, None, None))
        client <- fakeChessComClient(responses)
        _      <- client.getResult[ApiPlayerMatches](ApiPlayerMatches.getUrl(Username("alice-2")))
        _      <- client.getResult[ApiPlayerTournaments](ApiPlayerTournaments.getUrl(Username("bob-2")))
        _      <- client.getResult[ApiClubMatches](ApiClubMatches.getUrl(ClubSlug("our-club-2")))
        _      <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        alice  <- PlayerMatchRef.selectId(pid0)
        bob    <- PlayerTournamentRef.selectId(pid1)
        club   <- ClubMatchRef.selectId(clubId0)
      } yield assertTrue(alice.isDefined, bob.isDefined, club.isDefined)
    }

  // The match page still names alice when the first attempt finds she is alice-2, and has caught up by the second.
  private def testSkipFromTheRunThatFoundTheNewNameDoesNotCoverIt =
    test(
      "a player found under a new name on a page that still has the old one gets their ref once the page catches up"
    ) {
      val lists = Map(matchList("alice", matchId1), matchList("alice-2", matchId1))
      def attempt(client: ChessComClient, username: String, poolReadAt: Instant) =
        for {
          ctx <- RefContext.make(client, forceSkipped = false)
          resolved <- RefResolution
            .resolvePlayer(ctx, UnresolvedPlayer(pid0, Username(username)), poolReadAt)
            .provideSomeLayer[PostgresClient](ZLayer.succeed(ProgressDisplay.make(enabled = false)))
        } yield resolved
      for {
        _          <- seedDb
        poolReadAt <- Clock.instant
        renamedAt  <- Clock.instant
        _          <- Player.updateCurrentState(Player(pid0, t0, Username("alice-2"), Active, None, renamedAt))
        before <- fakeChessComClient(
          lists + matchPage(matchId1, "alice"),
          notFound = Map("player/alice" -> reportedNotFoundBody("Player", "alice"))
        )
        first  <- attempt(before, "alice", poolReadAt)
        skip   <- PlayerRefSkip.selectId(pid0)
        after  <- fakeChessComClient(lists + matchPage(matchId1, "alice-2"))
        later  <- Clock.instant
        second <- attempt(after, "alice-2", later)
      } yield assertTrue(!first, skip.map(_.reason).contains(RefSkipReason.ResolutionFailed), second)
    }

  private def testReadListingSkipStillPassesOverAnUnchangedListing =
    test("a skip from reading a listing still lets MatchRef pass over the same listing unchanged") {
      val matchJson = apiDailyMatchJson(
        matchId = matchId1,
        team1Club = "our-club",
        team2Club = "other-club",
        team1Players = List(("player1", 1)),
        team2Players = List(("player2", 2))
      )
      val listings = Map("club/our-club/matches" -> apiClubMatchesJson(List(matchId1)))
      for {
        _       <- seedDb
        before  <- fakeChessComClient(listings) // the match is reported missing
        _       <- runPopulate(before, forceSkipped = false, upgradeRefs = false)
        skipped <- ClubRefSkip.selectId(clubId0)
        now     <- Clock.instant
        lapsed = now.minus(Duration.ofDays(RetryWindows.ResolutionFailed + 1))
        _       <- ClubRefSkip.upsert(ClubRefSkip(clubId0, RefSkipReason.ResolutionFailed, None, lapsed))
        after   <- fakeChessComClient(listings + (s"match/$matchId1" -> matchJson))
        _       <- runPopulate(after, forceSkipped = false, upgradeRefs = false)
        ref     <- ClubMatchRef.selectId(clubId0)
        retried <- ClubRefSkip.selectId(clubId0)
      } yield assertTrue(
        skipped.map(_.reason).contains(RefSkipReason.ResolutionFailed),
        ref.isEmpty,
        retried.map(_.reason).contains(RefSkipReason.ResolutionFailed),
        retried.exists(_.lastAttempted.isAfter(lapsed))
      )
    }

  private val lastAttempted = Instant.parse("2026-01-01T00:00:00Z")
  private val noDataLapses  = lastAttempted.plus(Duration.ofDays(RetryWindows.NoData))

  private def testClubSkipWindowFromInstantGiven =
    test("a club's skip holds inside its retry window and lapses after it, measured from the instant given") {
      for {
        _      <- seedDb
        _      <- ClubRefSkip.upsert(ClubRefSkip(clubId0, RefSkipReason.NoData, None, lastAttempted))
        inside <- RefApp.selectUnresolvedClubs(forceSkipped = false, noDataLapses.minusSeconds(1))
        after  <- RefApp.selectUnresolvedClubs(forceSkipped = false, noDataLapses.plusSeconds(1))
      } yield assertTrue(!inside.exists(_.clubId == clubId0), after.exists(_.clubId == clubId0))
    }

  private def testPlayerSkipWindowFromInstantGiven =
    test("a player's skip holds inside its retry window and lapses after it, measured from the instant given") {
      for {
        _      <- seedDb
        _      <- PlayerRefSkip.upsert(PlayerRefSkip(pid0, RefSkipReason.NoData, None, lastAttempted))
        inside <- RefApp.selectUnresolvedPlayers(forceSkipped = false, noDataLapses.minusSeconds(1))
        after  <- RefApp.selectUnresolvedPlayers(forceSkipped = false, noDataLapses.plusSeconds(1))
      } yield assertTrue(!inside.exists(_.playerId == pid0), after.exists(_.playerId == pid0))
    }

  private def testWritesNoDataSkipForPlayerWithNoMatchesAndNoTournaments =
    test("writes NoData skip for player with no matches and no tournaments") {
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
        _     <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        skip0 <- PlayerRefSkip.selectId(pid0)
        skip1 <- PlayerRefSkip.selectId(pid1)
        skip2 <- PlayerRefSkip.selectId(pid2)
      } yield assertTrue(
        skip0.isDefined,
        skip0.get.reason == RefSkipReason.NoData,
        skip1.isDefined,
        skip1.get.reason == RefSkipReason.NoData,
        skip2.isDefined,
        skip2.get.reason == RefSkipReason.NoData
      )
    }

  private def testWritesNoDataSkipForClubWithNoFinishedMatches =
    test("writes NoData skip for club with no finished matches") {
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
        _     <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        skip0 <- ClubRefSkip.selectId(clubId0)
        skip1 <- ClubRefSkip.selectId(clubId1)
      } yield assertTrue(
        skip0.isDefined,
        skip0.get.reason == RefSkipReason.NoData,
        skip1.isDefined,
        skip1.get.reason == RefSkipReason.NoData
      )
    }

  private def testWritesApiErrorSkipForPlayerWithApiFailure = test("writes ApiError skip for player with API failure") {
    for {
      _ <- seedDb
      client <- fakeChessComClient(
        responses = Map(
          s"player/alice/matches"    -> emptyPlayerMatchesJson,
          s"player/bob/matches"      -> emptyPlayerMatchesJson,
          s"club/our-club/matches"   -> emptyClubMatchesJson,
          s"club/other-club/matches" -> emptyClubMatchesJson
        ),
        failures = Set("charlie")
      )
      _    <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
      skip <- PlayerRefSkip.selectId(pid2)
    } yield assertTrue(
      skip.isDefined,
      skip.get.reason == RefSkipReason.ApiError
    )
  }

  private def testWritesResolutionFailedSkipWhenPlayerHasMatchesButNotInRoster =
    test("writes ResolutionFailed skip when player has matches but is not in roster") {
      val matchJson = apiDailyMatchJson(
        matchId = matchId1,
        team1Club = "club-x",
        team2Club = "club-y",
        team1Players = List(("stranger1", 1)),
        team2Players = List(("stranger2", 2))
      )
      for {
        _ <- seedDb
        client <- fakeChessComClient(
          Map(
            s"player/alice/matches"    -> apiPlayerMatchesJson(List((matchId1, Some(3)))),
            s"player/bob/matches"      -> emptyPlayerMatchesJson,
            s"player/charlie/matches"  -> emptyPlayerMatchesJson,
            s"club/our-club/matches"   -> emptyClubMatchesJson,
            s"club/other-club/matches" -> emptyClubMatchesJson,
            s"match/$matchId1"         -> matchJson
          )
        )
        _    <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        skip <- PlayerRefSkip.selectId(pid0)
      } yield assertTrue(
        skip.isDefined,
        skip.get.reason == RefSkipReason.ResolutionFailed
      )
    }

  private def testSkippedPlayerIsExcludedFromSubsequentRun = test("skipped player is excluded from subsequent run") {
    for {
      _ <- seedDb
      // Run 1: all fail -> skip rows written
      client1 <- fakeChessComClient(
        Map(
          s"player/alice/matches"    -> emptyPlayerMatchesJson,
          s"player/bob/matches"      -> emptyPlayerMatchesJson,
          s"player/charlie/matches"  -> emptyPlayerMatchesJson,
          s"club/our-club/matches"   -> emptyClubMatchesJson,
          s"club/other-club/matches" -> emptyClubMatchesJson
        )
      )
      _             <- runPopulate(client1, forceSkipped = false, upgradeRefs = false)
      skipAfterRun1 <- PlayerRefSkip.selectId(pid0)
      // Run 2: provide data that WOULD resolve alice -- but she should be skipped
      matchJson = apiDailyMatchJson(
        matchId = matchId1,
        team1Club = "our-club",
        team2Club = "other-club",
        team1Players = List(("alice", 3)),
        team2Players = List(("opponent1", 1))
      )
      client2 <- fakeChessComClient(
        Map(
          s"player/alice/matches"    -> apiPlayerMatchesJson(List((matchId1, Some(3)))),
          s"player/bob/matches"      -> emptyPlayerMatchesJson,
          s"player/charlie/matches"  -> emptyPlayerMatchesJson,
          s"club/our-club/matches"   -> emptyClubMatchesJson,
          s"club/other-club/matches" -> emptyClubMatchesJson,
          s"match/$matchId1"         -> matchJson
        )
      )
      _             <- runPopulate(client2, forceSkipped = false, upgradeRefs = false)
      ref           <- PlayerMatchRef.selectId(pid0)
      skipAfterRun2 <- PlayerRefSkip.selectId(pid0)
    } yield assertTrue(
      skipAfterRun1.isDefined,
      ref.isEmpty, // alice was not resolved -- she was skipped
      skipAfterRun2.isDefined,
      skipAfterRun2.get.lastAttempted == skipAfterRun1.get.lastAttempted // not re-attempted
    )
  }

  private def testWritesNotFoundSkipForPlayerWithCanonical404 =
    test("writes NotFound skip for player with canonical 404 body (#3)") {
      for {
        _ <- seedDb
        client <- fakeChessComClient(
          responses = Map(
            s"player/bob/matches"      -> emptyPlayerMatchesJson,
            s"player/charlie/matches"  -> emptyPlayerMatchesJson,
            s"club/our-club/matches"   -> emptyClubMatchesJson,
            s"club/other-club/matches" -> emptyClubMatchesJson
          ),
          notFound = Map(s"player/alice/matches" -> reportedNotFoundBody("Player", "alice"))
        )
        _    <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        skip <- PlayerRefSkip.selectId(pid0)
      } yield assertTrue(
        skip.isDefined,
        skip.get.reason == RefSkipReason.NotFound
      )
    }

  private def testWritesApiErrorSkipForPlayerWithTransient404 =
    test("writes ApiError skip for player with transient 404 body (#3)") {
      for {
        _ <- seedDb
        client <- fakeChessComClient(
          responses = Map(
            s"player/bob/matches"      -> emptyPlayerMatchesJson,
            s"player/charlie/matches"  -> emptyPlayerMatchesJson,
            s"club/our-club/matches"   -> emptyClubMatchesJson,
            s"club/other-club/matches" -> emptyClubMatchesJson
          ),
          notFound = Map(s"player/alice/matches" -> transientInternalErrorBody)
        )
        _    <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        skip <- PlayerRefSkip.selectId(pid0)
      } yield assertTrue(
        skip.isDefined,
        skip.get.reason == RefSkipReason.ApiError
      )
    }

  private def testWritesNotFoundSkipForClubWithCanonical404 =
    test("writes NotFound skip for club with canonical 404 body (#3)") {
      for {
        _ <- seedDb
        client <- fakeChessComClient(
          responses = Map(
            s"player/alice/matches"    -> emptyPlayerMatchesJson,
            s"player/bob/matches"      -> emptyPlayerMatchesJson,
            s"player/charlie/matches"  -> emptyPlayerMatchesJson,
            s"club/other-club/matches" -> emptyClubMatchesJson
          ),
          notFound = Map(s"club/our-club/matches" -> reportedNotFoundBody("Club", "our-club"))
        )
        _    <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        skip <- ClubRefSkip.selectId(clubId0)
      } yield assertTrue(
        skip.isDefined,
        skip.get.reason == RefSkipReason.NotFound
      )
    }

  private def testWritesApiErrorSkipForClubWithTransient404 =
    test("writes ApiError skip for club with transient 404 body (#3)") {
      for {
        _ <- seedDb
        client <- fakeChessComClient(
          responses = Map(
            s"player/alice/matches"    -> emptyPlayerMatchesJson,
            s"player/bob/matches"      -> emptyPlayerMatchesJson,
            s"player/charlie/matches"  -> emptyPlayerMatchesJson,
            s"club/other-club/matches" -> emptyClubMatchesJson
          ),
          notFound = Map(s"club/our-club/matches" -> transientInternalErrorBody)
        )
        _    <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        skip <- ClubRefSkip.selectId(clubId0)
      } yield assertTrue(
        skip.isDefined,
        skip.get.reason == RefSkipReason.ApiError
      )
    }

  private def testExpiredSkipAllowsRetryAndSkipRowDeletedOnResolution =
    test("expired skip allows retry and skip row is deleted on resolution") {
      val matchJson = apiDailyMatchJson(
        matchId = matchId1,
        team1Club = "our-club",
        team2Club = "other-club",
        team1Players = List(("alice", 3)),
        team2Players = List(("opponent1", 1))
      )
      for {
        _ <- seedDb
        // Seed an expired skip for alice (last attempted 15 days ago, NoData window is 14 days)
        expiredTime = Instant.now().minus(15, ChronoUnit.DAYS)
        _ <- PlayerRefSkip.upsert(PlayerRefSkip(pid0, RefSkipReason.NoData, None, expiredTime))
        client <- fakeChessComClient(
          Map(
            s"player/alice/matches"    -> apiPlayerMatchesJson(List((matchId1, Some(3)))),
            s"player/bob/matches"      -> emptyPlayerMatchesJson,
            s"player/charlie/matches"  -> emptyPlayerMatchesJson,
            s"club/our-club/matches"   -> emptyClubMatchesJson,
            s"club/other-club/matches" -> emptyClubMatchesJson,
            s"match/$matchId1"         -> matchJson
          )
        )
        _    <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        ref  <- PlayerMatchRef.selectId(pid0)
        skip <- PlayerRefSkip.selectId(pid0)
      } yield assertTrue(
        ref.isDefined, // alice was resolved
        ref.get.boardIdx == 3,
        skip.isEmpty // skip row was cleaned up
      )
    }

  // ==========================================================================
  // Suite: forceSkipped flag
  // ==========================================================================

  private def suiteForceSkipped = suite("forceSkipped")(
    testForceSkippedReProcessesPlayersWithActiveSkipRecords,
    testForceSkippedReProcessesClubsWithActiveSkipRecords,
    testForceSkippedRetriesAClubWhoseListingIsUnchanged,
    testForceSkippedRetriesAPlayerWhoseListingIsUnchanged
  )

  // In run 1 the match is reported missing, so the subject is skipped; run 2 finds the same listing, an unchanged body,
  // and the match is back. Only a forced run looks past the unchanged listing to it.
  private def testForceSkippedRetriesAClubWhoseListingIsUnchanged =
    test("forceSkipped retries a skipped club whose match listing is unchanged since") {
      val matchJson = apiDailyMatchJson(
        matchId = matchId1,
        team1Club = "our-club",
        team2Club = "other-club",
        team1Players = List(("player1", 1)),
        team2Players = List(("player2", 2))
      )
      val listings = Map(s"club/our-club/matches" -> apiClubMatchesJson(List(matchId1)))
      for {
        _         <- seedDb
        before    <- fakeChessComClient(listings)
        _         <- runPopulate(before, forceSkipped = false, upgradeRefs = false)
        skipped   <- ClubRefSkip.selectId(clubId0)
        after     <- fakeChessComClient(listings + (s"match/$matchId1" -> matchJson))
        _         <- runPopulate(after, forceSkipped = true, upgradeRefs = false)
        ref       <- ClubMatchRef.selectId(clubId0)
        skipAfter <- ClubRefSkip.selectId(clubId0)
      } yield assertTrue(
        skipped.map(_.reason).contains(RefSkipReason.ResolutionFailed),
        ref.map(_.matchId).contains(ClubMatchId.wrap(matchId1)),
        skipAfter.isEmpty
      )
    }

  private def testForceSkippedRetriesAPlayerWhoseListingIsUnchanged =
    test("forceSkipped retries a skipped player whose match listing is unchanged since") {
      val matchJson = apiDailyMatchJson(
        matchId = matchId2,
        team1Club = "our-club",
        team2Club = "other-club",
        team1Players = List(("alice", 3)),
        team2Players = List(("opponent1", 1))
      )
      val listings = Map(s"player/alice/matches" -> apiPlayerMatchesJson(List((matchId2, Some(3)))))
      for {
        _         <- seedDb
        before    <- fakeChessComClient(listings)
        _         <- runPopulate(before, forceSkipped = false, upgradeRefs = false)
        skipped   <- PlayerRefSkip.selectId(pid0)
        after     <- fakeChessComClient(listings + (s"match/$matchId2" -> matchJson))
        _         <- runPopulate(after, forceSkipped = true, upgradeRefs = false)
        ref       <- PlayerMatchRef.selectId(pid0)
        skipAfter <- PlayerRefSkip.selectId(pid0)
      } yield assertTrue(
        skipped.map(_.reason).contains(RefSkipReason.ResolutionFailed),
        ref.map(_.boardIdx).contains(3),
        skipAfter.isEmpty
      )
    }

  private def testForceSkippedReProcessesPlayersWithActiveSkipRecords =
    test("forceSkipped re-processes players with active skip records") {
      val matchJson = apiDailyMatchJson(
        matchId = matchId1,
        team1Club = "our-club",
        team2Club = "other-club",
        team1Players = List(("alice", 3)),
        team2Players = List(("opponent1", 1))
      )
      for {
        _ <- seedDb
        // Seed a fresh skip for alice (within retry window)
        _ <- PlayerRefSkip.upsert(PlayerRefSkip(pid0, RefSkipReason.NoData, None, Instant.now()))
        // Normal run: alice should be skipped
        client <- fakeChessComClient(
          Map(
            s"player/alice/matches"    -> apiPlayerMatchesJson(List((matchId1, Some(3)))),
            s"player/bob/matches"      -> emptyPlayerMatchesJson,
            s"player/charlie/matches"  -> emptyPlayerMatchesJson,
            s"club/our-club/matches"   -> emptyClubMatchesJson,
            s"club/other-club/matches" -> emptyClubMatchesJson,
            s"match/$matchId1"         -> matchJson
          )
        )
        _         <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        refBefore <- PlayerMatchRef.selectId(pid0)
        // Force run: alice should be re-processed and resolved
        _         <- runPopulate(client, forceSkipped = true, upgradeRefs = false)
        refAfter  <- PlayerMatchRef.selectId(pid0)
        skipAfter <- PlayerRefSkip.selectId(pid0)
      } yield assertTrue(
        refBefore.isEmpty,  // not resolved on normal run
        refAfter.isDefined, // resolved on forced run
        refAfter.get.boardIdx == 3,
        skipAfter.isEmpty // skip row cleaned up
      )
    }

  private def testForceSkippedReProcessesClubsWithActiveSkipRecords =
    test("forceSkipped re-processes clubs with active skip records") {
      val matchJson = apiDailyMatchJson(
        matchId = matchId1,
        team1Club = "our-club",
        team2Club = "other-club",
        team1Players = List(("player1", 1)),
        team2Players = List(("player2", 2))
      )
      for {
        _ <- seedDb
        // Seed a fresh skip for our-club
        _ <- ClubRefSkip.upsert(ClubRefSkip(clubId0, RefSkipReason.NoData, None, Instant.now()))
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
        // Normal run: club should be skipped
        _         <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        refBefore <- ClubMatchRef.selectId(clubId0)
        // Force run: club should be re-processed and resolved
        _         <- runPopulate(client, forceSkipped = true, upgradeRefs = false)
        refAfter  <- ClubMatchRef.selectId(clubId0)
        skipAfter <- ClubRefSkip.selectId(clubId0)
      } yield assertTrue(
        refBefore.isEmpty,
        refAfter.isDefined,
        refAfter.get.matchId == ClubMatchId.wrap(matchId1),
        skipAfter.isEmpty
      )
    }

  // ==========================================================================
  // Suite: tournament sorting by size
  // ==========================================================================

  private def suiteTournamentSorting = suite("tournament sorting")(
    testPrefersSmallerTournamentWhenMultipleAreAvailable
  )

  private def testPrefersSmallerTournamentWhenMultipleAreAvailable =
    test("prefers smaller tournament when multiple are available") {
      for {
        _ <- seedDb
        client <- fakeChessComClient(
          Map(
            s"player/alice/matches"   -> emptyPlayerMatchesJson,
            s"player/bob/matches"     -> emptyPlayerMatchesJson,
            s"player/charlie/matches" -> emptyPlayerMatchesJson,
            // big-tourney listed first in API response but has more players
            s"player/alice/tournaments"   -> apiPlayerTournamentsJson(List(("big-tourney", 100), ("small-tourney", 4))),
            s"player/bob/tournaments"     -> emptyPlayerTournamentsJson,
            s"player/charlie/tournaments" -> emptyPlayerTournamentsJson,
            s"tournament/big-tourney/1"   -> apiTournamentRoundJson(List("alice", "other1", "other2")),
            s"tournament/small-tourney/1" -> apiTournamentRoundJson(List("other3", "alice"))
          )
        )
        _   <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        ref <- PlayerTournamentRef.selectId(pid0)
      } yield assertTrue(
        ref.isDefined,
        ref.get.tournamentSlug == TournamentSlug("small-tourney"),
        ref.get.playerIdx == 1
      )
    }

  // ==========================================================================
  // Suite: tournament -> match upgrade
  // ==========================================================================

  private def suiteUpgrade = suite("tournament to match upgrade")(
    testUpgradesTournamentRefToMatchRef,
    testUpgradeLogsAFailureToReadTheProfile,
    testLeavesTournamentRefIntactWhenMatchResolutionFails,
    testUpgradesTournamentRefToSmallerTournament,
    testLeavesTournamentRefUnchangedWhenAlreadySmallest,
    testSkipsFailedSmallerTournamentAndKeepsCurrentRef,
    testUpgradeGoesPastATournamentItCannotRead,
    testUpgradeReplacesATournamentNotOnThePlayersList,
    testUpgradeKeepsTheTournamentUnderATakenName,
    testUpgradeStopsOnceTheNameIsTaken,
    testUpgradeStopsOnceTheNameIsMissing,
    testUpgradeKeepsTheTournamentWhenTheProfileCannotBeRead,
    testNewRefsAreCountedAndNotUpgraded,
    testUpgradesAreCountedByKind,
    testUpgradePhaseDoesNotRunWhenUpgradeRefsIsFalse
  )

  private def testUpgradesTournamentRefToMatchRef =
    test("upgrades tournament ref to match ref when match data is available") {
      val matchJson = apiDailyMatchJson(
        matchId = matchId1,
        team1Club = "our-club",
        team2Club = "other-club",
        team1Players = List(("alice", 3)),
        team2Players = List(("opponent1", 1))
      )
      for {
        _ <- seedDb
        // Pre-seed a tournament ref for alice
        _ <- PlayerTournamentRef.upsert(PlayerTournamentRef(pid0, TournamentSlug("tourney-1"), 1))
        client <- fakeChessComClient(
          Map(
            s"player/alice/matches"    -> apiPlayerMatchesJson(List((matchId1, Some(3)))),
            s"player/bob/matches"      -> emptyPlayerMatchesJson,
            s"player/charlie/matches"  -> emptyPlayerMatchesJson,
            s"club/our-club/matches"   -> emptyClubMatchesJson,
            s"club/other-club/matches" -> emptyClubMatchesJson,
            s"match/$matchId1"         -> matchJson
          )
        )
        _        <- runPopulate(client, forceSkipped = false, upgradeRefs = true)
        matchRef <- PlayerMatchRef.selectId(pid0)
        tournRef <- PlayerTournamentRef.selectId(pid0)
      } yield assertTrue(
        matchRef.isDefined,
        matchRef.get.matchId == ClubMatchId.wrap(matchId1),
        matchRef.get.boardIdx == 3,
        tournRef.isEmpty // tournament ref was deleted after upgrade
      )
    }

  private def testUpgradeLogsAFailureToReadTheProfile =
    test("a player whose profile can't be read keeps their tournament ref in an upgrade, and the log says why") {
      for {
        _ <- seedDb
        _ <- PlayerTournamentRef.upsert(PlayerTournamentRef(pid0, TournamentSlug("tourney-1"), 1))
        client <- fakeChessComClient(
          Map(matchList("alice", matchId1), matchPage(matchId1, "alice")),
          notFound = Map("player/alice" -> transientInternalErrorBody)
        )
        _        <- runPopulate(client, forceSkipped = false, upgradeRefs = true)
        matchRef <- PlayerMatchRef.selectId(pid0)
        tournRef <- PlayerTournamentRef.selectId(pid0)
        warnings <- loggedWarnings
      } yield assertTrue(
        matchRef.isEmpty,
        tournRef.isDefined,
        warnings == List("alice: error — HTTP 404 for: https://api.chess.com/pub/player/alice")
      )
    }.provideSomeLayer[PostgresClient & BodyStore & Scope](ZTestLogger.default)

  private def testLeavesTournamentRefIntactWhenMatchResolutionFails =
    test("leaves tournament ref intact when match resolution fails") {
      for {
        _ <- seedDb
        // Pre-seed a tournament ref for alice
        _ <- PlayerTournamentRef.upsert(PlayerTournamentRef(pid0, TournamentSlug("tourney-1"), 1))
        client <- fakeChessComClient(
          Map(
            s"player/alice/matches"    -> emptyPlayerMatchesJson,
            s"player/bob/matches"      -> emptyPlayerMatchesJson,
            s"player/charlie/matches"  -> emptyPlayerMatchesJson,
            s"club/our-club/matches"   -> emptyClubMatchesJson,
            s"club/other-club/matches" -> emptyClubMatchesJson
          )
        )
        _        <- runPopulate(client, forceSkipped = false, upgradeRefs = true)
        matchRef <- PlayerMatchRef.selectId(pid0)
        tournRef <- PlayerTournamentRef.selectId(pid0)
      } yield assertTrue(
        matchRef.isEmpty,
        tournRef.isDefined,
        tournRef.get.tournamentSlug == TournamentSlug("tourney-1")
      )
    }

  private def testUpgradesTournamentRefToSmallerTournament =
    test("upgrades tournament ref to smaller tournament when match upgrade fails") {
      for {
        _ <- seedDb
        _ <- PlayerTournamentRef.upsert(PlayerTournamentRef(pid0, TournamentSlug("tourney-big"), 0))
        client <- fakeChessComClient(
          Map(
            s"player/alice/matches"       -> emptyPlayerMatchesJson,
            s"player/alice/tournaments"   -> apiPlayerTournamentsJson(List(("tourney-small", 4), ("tourney-big", 50))),
            s"player/bob/matches"         -> emptyPlayerMatchesJson,
            s"player/charlie/matches"     -> emptyPlayerMatchesJson,
            s"club/our-club/matches"      -> emptyClubMatchesJson,
            s"club/other-club/matches"    -> emptyClubMatchesJson,
            s"tournament/tourney-small/1" -> apiTournamentRoundJson(List("someone", "alice", "other"))
          )
        )
        _        <- runPopulate(client, forceSkipped = false, upgradeRefs = true)
        matchRef <- PlayerMatchRef.selectId(pid0)
        tournRef <- PlayerTournamentRef.selectId(pid0)
      } yield assertTrue(
        matchRef.isEmpty,
        tournRef.isDefined,
        tournRef.get.tournamentSlug == TournamentSlug("tourney-small"),
        tournRef.get.playerIdx == 1 // index of "alice" in round players
      )
    }

  private def testLeavesTournamentRefUnchangedWhenAlreadySmallest =
    test("leaves tournament ref unchanged, and reads no tournament, when already the smallest") {
      val current = PlayerTournamentRef(pid0, TournamentSlug("tourney-small"), 1)
      for {
        _ <- seedDb
        _ <- PlayerTournamentRef.upsert(current)
        recording <- recordingChessComClient(
          Map(
            "player/alice/tournaments" -> apiPlayerTournamentsJson(List(("tourney-small", 4), ("tourney-big", 50))),
            roundPage("tourney-small", "someone", "alice"),
            roundPage("tourney-big", "alice")
          ),
          notFound = Map.empty
        )
        (client, asked) = recording
        _     <- runPopulate(client, forceSkipped = false, upgradeRefs = true)
        ref   <- PlayerTournamentRef.selectId(pid0)
        paths <- asked.get
      } yield assertTrue(
        ref.contains(current),
        paths.contains("/pub/player/alice/tournaments"),
        !paths.exists(_.startsWith("/pub/tournament/"))
      )
    }

  private def testSkipsFailedSmallerTournamentAndKeepsCurrentRef =
    test("skips failed smaller tournament and keeps current ref") {
      for {
        _ <- seedDb
        _ <- PlayerTournamentRef.upsert(PlayerTournamentRef(pid0, TournamentSlug("tourney-medium"), 2))
        client <- fakeChessComClient(
          Map(
            s"player/alice/matches"     -> emptyPlayerMatchesJson,
            s"player/alice/tournaments" -> apiPlayerTournamentsJson(List(("tourney-tiny", 2), ("tourney-medium", 20))),
            s"player/bob/matches"       -> emptyPlayerMatchesJson,
            s"player/charlie/matches"   -> emptyPlayerMatchesJson,
            s"club/our-club/matches"    -> emptyClubMatchesJson,
            s"club/other-club/matches"  -> emptyClubMatchesJson,
            s"tournament/tourney-medium/1" -> apiTournamentRoundJson(List("x", "y", "alice"))
            // tourney-tiny/1 not provided -> 404
          )
        )
        _        <- runPopulate(client, forceSkipped = false, upgradeRefs = true)
        tournRef <- PlayerTournamentRef.selectId(pid0)
      } yield assertTrue(
        tournRef.isDefined,
        tournRef.get.tournamentSlug == TournamentSlug("tourney-medium"),
        tournRef.get.playerIdx == 2 // unchanged
      )
    }

  private def testUpgradeGoesPastATournamentItCannotRead =
    test("an upgrade goes past a smaller tournament it can't read to one that lists the player") {
      val tournaments = List(("tourney-tiny", 2), ("tourney-small", 5), ("tourney-medium", 20))
      for {
        _ <- seedDb
        _ <- PlayerTournamentRef.upsert(PlayerTournamentRef(pid0, TournamentSlug("tourney-medium"), 2))
        client <- fakeChessComClient(
          Map(
            "player/alice/tournaments" -> apiPlayerTournamentsJson(tournaments),
            roundPage("tourney-small", "x", "alice")
          ),
          notFound = Map("tournament/tourney-tiny/1" -> transientInternalErrorBody)
        )
        _   <- runPopulate(client, forceSkipped = false, upgradeRefs = true)
        ref <- PlayerTournamentRef.selectId(pid0)
      } yield assertTrue(ref.contains(PlayerTournamentRef(pid0, TournamentSlug("tourney-small"), 1)))
    }

  private val aliceTournament = PlayerTournamentRef(pid0, TournamentSlug("tourney-big"), 2)

  private def testUpgradeReplacesATournamentNotOnThePlayersList =
    test("an upgrade replaces a tournament that isn't on the player's own list, even with a larger one") {
      for {
        _ <- seedDb
        _ <- PlayerTournamentRef.upsert(aliceTournament)
        client <- fakeChessComClient(
          Map(
            "player/alice/tournaments" -> apiPlayerTournamentsJson(List(("tourney-huge", 5000))),
            roundPage("tourney-huge", "alice")
          )
        )
        _   <- runPopulate(client, forceSkipped = false, upgradeRefs = true)
        ref <- PlayerTournamentRef.selectId(pid0)
      } yield assertTrue(ref.contains(PlayerTournamentRef(pid0, TournamentSlug("tourney-huge"), 0)))
    }

  // The list under a taken name is the new holder's, so it doesn't hold alice's tournament.
  private def testUpgradeKeepsTheTournamentUnderATakenName =
    test("an upgrade keeps a player's tournament when their name now answers for someone else") {
      val responses = Map(
        profile("alice", strangerId),
        tournamentList("alice", "tourney-1", "tourney-2"),
        roundPage("tourney-1", "x", "alice"),
        roundPage("tourney-2", "alice")
      )
      for {
        _         <- seedDb
        _         <- PlayerTournamentRef.upsert(aliceTournament)
        recording <- recordingChessComClient(responses, notFound = Map.empty)
        (client, asked) = recording
        _     <- runPopulate(client, forceSkipped = false, upgradeRefs = true)
        ref   <- PlayerTournamentRef.selectId(pid0)
        paths <- asked.get
      } yield assertTrue(
        ref.contains(aliceTournament),
        paths.count(_ == "/pub/player/alice") == 1,
        !paths.contains("/pub/tournament/tourney-2/1")
      )
    }

  private def testUpgradeStopsOnceTheNameIsTaken =
    test("a name the match step finds is someone else's is not tried for tournaments, and is warned of once") {
      val responses = Map(
        profile("alice", strangerId),
        matchList("alice", matchId1),
        matchPage(matchId1, "alice"),
        tournamentList("alice", "tourney-1"),
        roundPage("tourney-1", "alice")
      )
      for {
        _         <- seedDb
        _         <- PlayerTournamentRef.upsert(aliceTournament)
        recording <- recordingChessComClient(responses, notFound = Map.empty)
        (client, asked) = recording
        _        <- runPopulate(client, forceSkipped = false, upgradeRefs = true)
        matchRef <- PlayerMatchRef.selectId(pid0)
        ref      <- PlayerTournamentRef.selectId(pid0)
        paths    <- asked.get
        warnings <- loggedWarnings
      } yield assertTrue(
        matchRef.isEmpty,
        ref.contains(aliceTournament),
        !paths.contains("/pub/player/alice/tournaments"),
        warnings == List(
          s"alice: player_id mismatch (expected $pid0, actual $strangerId), skipping",
          "Players skipped (ID mismatch): 1"
        )
      )
    }.provideSomeLayer[PostgresClient & BodyStore & Scope](ZTestLogger.default)

  private def testUpgradeStopsOnceTheNameIsMissing =
    test("an upgrade that finds a player's name missing asks nothing more, and logs it once") {
      for {
        _ <- seedDb
        _ <- PlayerTournamentRef.upsert(aliceTournament)
        recording <- recordingChessComClient(
          Map(tournamentList("alice", "tourney-1"), roundPage("tourney-1", "alice")),
          notFound = Map("player/alice/matches" -> reportedNotFoundBody("Player", "alice"))
        )
        (client, asked) = recording
        _        <- runPopulate(client, forceSkipped = false, upgradeRefs = true)
        ref      <- PlayerTournamentRef.selectId(pid0)
        paths    <- asked.get
        messages <- ZTestLogger.logOutput.map(_.map(_.message().trim))
      } yield assertTrue(
        ref.contains(aliceTournament),
        paths.filter(_.startsWith("/pub/player/alice")) == List("/pub/player/alice/matches"),
        messages.count(_.startsWith("alice: 404")) == 1
      )
    }.provideSomeLayer[PostgresClient & BodyStore & Scope](ZTestLogger.default)

  private def testUpgradeKeepsTheTournamentWhenTheProfileCannotBeRead =
    test("a smaller tournament whose player's profile can't be read leaves the ref as it was, and the log says why") {
      for {
        _ <- seedDb
        _ <- PlayerTournamentRef.upsert(aliceTournament)
        client <- fakeChessComClient(
          Map(tournamentList("alice", "tourney-1"), roundPage("tourney-1", "alice")),
          notFound = Map("player/alice" -> transientInternalErrorBody)
        )
        _        <- runPopulate(client, forceSkipped = false, upgradeRefs = true)
        ref      <- PlayerTournamentRef.selectId(pid0)
        warnings <- loggedWarnings
      } yield assertTrue(
        ref.contains(aliceTournament),
        warnings == List("alice: error — HTTP 404 for: https://api.chess.com/pub/player/alice")
      )
    }.provideSomeLayer[PostgresClient & BodyStore & Scope](ZTestLogger.default)

  private def testNewRefsAreCountedAndNotUpgraded =
    test("the log counts players given a match or a tournament, and the same run doesn't upgrade the tournament") {
      for {
        _ <- seedDb
        client <- fakeChessComClient(
          Map(
            matchList("alice", matchId1),
            matchPage(matchId1, "alice"),
            tournamentList("bob", "tourney-1"),
            roundPage("tourney-1", "bob")
          )
        )
        _      <- runPopulate(client, forceSkipped = false, upgradeRefs = true)
        logged <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        logged.contains("Players resolved: 0 (DB) + 2 (API) = 2 / 3, skipped: 1 new (NoData 1)"),
        logged.contains("Tournament-only players eligible for upgrade: 0 (1 skipped, created this run)")
      )
    }.provideSomeLayer[PostgresClient & BodyStore & Scope](ZTestLogger.default)

  private def testUpgradesAreCountedByKind =
    test(
      "the log counts upgrades to a match and to a smaller tournament apart, and leaves out a player who kept theirs"
    ) {
      for {
        _ <- seedDb
        _ <- ZIO.foreachDiscard(List(pid0, pid1, pid2)) { playerId =>
          PlayerTournamentRef.upsert(aliceTournament.copy(playerId = playerId))
        }
        client <- fakeChessComClient(
          Map(
            matchList("alice", matchId1),
            matchPage(matchId1, "alice"),
            tournamentList("bob", "tourney-1", "tourney-big"),
            roundPage("tourney-1", "bob"),
            tournamentList("charlie", "tourney-big")
          )
        )
        _      <- runPopulate(client, forceSkipped = false, upgradeRefs = true)
        logged <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(logged.contains("Upgraded: 1 to match refs, 1 to smaller tournaments / 3"))
    }.provideSomeLayer[PostgresClient & BodyStore & Scope](ZTestLogger.default)

  private def testUpgradePhaseDoesNotRunWhenUpgradeRefsIsFalse =
    test("upgrade phase does not run when upgradeRefs is false") {
      for {
        _ <- seedDb
        // Pre-seed a tournament ref for alice
        _ <- PlayerTournamentRef.upsert(PlayerTournamentRef(pid0, TournamentSlug("tourney-1"), 1))
        matchJson = apiDailyMatchJson(
          matchId = matchId1,
          team1Club = "our-club",
          team2Club = "other-club",
          team1Players = List(("alice", 3)),
          team2Players = List(("opponent1", 1))
        )
        client <- fakeChessComClient(
          Map(
            s"player/alice/matches"    -> apiPlayerMatchesJson(List((matchId1, Some(3)))),
            s"player/bob/matches"      -> emptyPlayerMatchesJson,
            s"player/charlie/matches"  -> emptyPlayerMatchesJson,
            s"club/our-club/matches"   -> emptyClubMatchesJson,
            s"club/other-club/matches" -> emptyClubMatchesJson,
            s"match/$matchId1"         -> matchJson
          )
        )
        _        <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        matchRef <- PlayerMatchRef.selectId(pid0)
        tournRef <- PlayerTournamentRef.selectId(pid0)
      } yield assertTrue(
        matchRef.isEmpty,  // no upgrade attempted
        tournRef.isDefined // tournament ref unchanged
      )
    }
}
