package ccas.analysis.apps.ref

import java.time.{Duration, Instant}

import zio.{Clock, Ref, RIO, Scope, ZLayer}
import zio.http.*
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault}

import RefUtils.{RefContext, RetryWindows, UnresolvedPlayer}
import TestRefAppSupport.*

import ccas.analysis.tables.*
import ccas.api.misc.enums.PlayerStatusCategory.Active
import ccas.api.misc.subtypes.{ClubMatchId, TournamentSlug, Username}
import ccas.api.player.ApiPlayerMatches
import ccas.utils.ProgressDisplay
import ccas.utils.client.{BodyStore, FetchResult, TestChessComClientSupport}
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient}

/** A page MatchRef couldn't read says nothing of who is on it, so it must not end in a skip that reads "tried them all"
  * (#696).
  */
object TestRefAppUnreadablePages extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = suite("TestRefAppUnreadablePages")(
    testMatchPageRetriedOnceItAnswers,
    testRoundPageRetriedOnceItAnswers,
    testClubMatchPageRetriedOnceItAnswers,
    testEveryPlayerOnAFailedPage,
    testReportedMissingPageCountsAsRead,
    testUndecodablePageIsNamed,
    testUnreadablePageIsRemembered,
    testUnreadablePageDoesNotStopALaterOne,
    testUnreadableMatchListFallsBackToATournament,
    testUndecodableCachedMatchListFallsBackToATournament,
    testCachedMatchListSinceGoneIsNotFound,
    testUnreadableMatchListIsNamedInTheSkip,
    testUnreadableProfileStopsTheSearch,
    testMissingProfileStartsTheRenameSearch
  ).provideShared(
    FreshSchemaLayer(schema = "test_ref_app_unreadable_pages", onInit = Tables.ensureTables),
    Scope.default
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock

  private def broken(paths: String*): Map[String, String] = paths.map(_ -> transientInternalErrorBody).toMap

  /** One MatchRef run in which the `unreadable` paths answer with an internal error. */
  private def run(responses: Map[String, String], unreadable: String*): RIO[Scope & PostgresClient & BodyStore, Unit] =
    fakeChessComClient(responses, notFound = broken(unreadable*))
      .flatMap(runPopulate(_, forceSkipped = false, upgradeRefs = false))

  /** alice's skip from a run in which `unreadable` can't be read. The skip then lapses, and a run that can read `page`
    * follows, her `list` being the same.
    */
  private def aliceSkippedThenRetried(list: (String, String), page: (String, String), unreadable: String) =
    for {
      _       <- seedDb
      _       <- run(Map(list), unreadable)
      skipped <- PlayerRefSkip.selectId(pid0)
      now     <- Clock.instant
      _       <- PlayerRefSkip.upsert(skipped.get.copy(lastAttempted = lapsed(now)))
      _       <- run(Map(list, page))
    } yield skipped

  /** An instant from which an `ApiError` skip has lapsed by now. */
  private def lapsed(now: Instant): Instant = now.minus(Duration.ofDays(RetryWindows.ApiError + 1))

  private def testMatchPageRetriedOnceItAnswers =
    test(
      "a player whose only match page can't be read is skipped as an API error, and gets their ref once it answers, though their list hasn't changed"
    ) {
      for {
        skipped <- aliceSkippedThenRetried(
          list = matchList("alice", matchId1),
          page = matchPage(matchId1, "alice"),
          unreadable = s"match/$matchId1"
        )
        ref  <- PlayerMatchRef.selectId(pid0)
        skip <- PlayerRefSkip.selectId(pid0)
      } yield assertTrue(
        skipped.exists(_.reason == RefSkipReason.ApiError),
        skipped.flatMap(_.detail).exists(_.endsWith(s"/pub/match/$matchId1")),
        ref.exists(_.matchId == ClubMatchId.wrap(matchId1)),
        skip.isEmpty
      )
    }

  private def testRoundPageRetriedOnceItAnswers =
    test(
      "a player whose only tournament page can't be read is skipped as an API error, and gets their ref once it answers, though their list hasn't changed"
    ) {
      for {
        skipped <- aliceSkippedThenRetried(
          list = tournamentList("alice", "tourney-1"),
          page = roundPage("tourney-1", "alice"),
          unreadable = "tournament/tourney-1/1"
        )
        ref  <- PlayerTournamentRef.selectId(pid0)
        skip <- PlayerRefSkip.selectId(pid0)
      } yield assertTrue(
        skipped.exists(_.reason == RefSkipReason.ApiError),
        skipped.flatMap(_.detail).exists(_.endsWith("/pub/tournament/tourney-1/1")),
        ref.exists(_.tournamentSlug == TournamentSlug("tourney-1")),
        skip.isEmpty
      )
    }

  private def testClubMatchPageRetriedOnceItAnswers =
    test(
      "a club whose only match page can't be read is skipped as an API error, and gets its ref once it answers, though its list hasn't changed"
    ) {
      val list = Map("club/our-club/matches" -> apiClubMatchesJson(List(matchId1)))
      for {
        _       <- seedDb
        _       <- run(list, s"match/$matchId1")
        skipped <- ClubRefSkip.selectId(clubId0)
        now     <- Clock.instant
        _       <- ClubRefSkip.upsert(skipped.get.copy(lastAttempted = lapsed(now)))
        _       <- run(list + matchPage(matchId1, "stranger"))
        ref     <- ClubMatchRef.selectId(clubId0)
        skip    <- ClubRefSkip.selectId(clubId0)
      } yield assertTrue(
        skipped.exists(_.reason == RefSkipReason.ApiError),
        skipped.flatMap(_.detail).exists(_.endsWith(s"/pub/match/$matchId1")),
        ref.exists(_.matchId == ClubMatchId.wrap(matchId1)),
        skip.isEmpty
      )
    }

  // our-club is resolved first, so the page has already failed when the players come to it.
  private def testEveryPlayerOnAFailedPage =
    test("every player who lists a page that failed in the run is skipped as an API error, not only the first") {
      val lists = Map(
        "club/our-club/matches" -> apiClubMatchesJson(List(matchId1)),
        matchList("alice", matchId1),
        matchList("bob", matchId1)
      )
      for {
        _         <- seedDb
        recording <- recordingChessComClient(lists, notFound = broken(s"match/$matchId1"))
        (client, asked) = recording
        _     <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        club  <- ClubRefSkip.selectId(clubId0)
        alice <- PlayerRefSkip.selectId(pid0)
        bob   <- PlayerRefSkip.selectId(pid1)
        paths <- asked.get
      } yield assertTrue(
        club.exists(_.reason == RefSkipReason.ApiError),
        alice.exists(_.reason == RefSkipReason.ApiError),
        bob.exists(_.reason == RefSkipReason.ApiError),
        bob.flatMap(_.detail).exists(_.endsWith(s"/pub/match/$matchId1")),
        paths.count(_ == s"/pub/match/$matchId1") == 1
      )
    }

  // The fake reports a match or round it isn't given as not found.
  private def testReportedMissingPageCountsAsRead =
    test("a match or round Chess.com reports missing counts as read, so the player is skipped as unresolved") {
      for {
        _    <- seedDb
        _    <- run(Map(matchList("alice", matchId1), tournamentList("alice", "tourney-1")))
        skip <- PlayerRefSkip.selectId(pid0)
      } yield assertTrue(skip.exists(_.reason == RefSkipReason.ResolutionFailed))
    }

  private def testUndecodablePageIsNamed =
    test("a player whose only match page can't be decoded is skipped as an API error naming the page") {
      for {
        _    <- seedDb
        _    <- run(Map(matchList("alice", matchId1), s"match/$matchId1" -> "{}"))
        skip <- PlayerRefSkip.selectId(pid0)
      } yield assertTrue(
        skip.exists(_.reason == RefSkipReason.ApiError),
        skip.flatMap(_.detail).exists(_.contains(s"/pub/match/$matchId1"))
      )
    }

  // alice's unreadable page is a match, bob's a tournament's; charlie's is a match, and his tournament is read.
  private def testUnreadablePageIsRemembered =
    test("an unreadable page is not forgotten when a later one is read without the player") {
      val responses = Map(
        matchList("alice", matchId1, matchId2),
        matchPage(matchId2, "stranger"),
        tournamentList("bob", "bad-tourney", "good-tourney"),
        matchList("charlie", matchId1),
        tournamentList("charlie", "good-tourney"),
        roundPage("good-tourney", "stranger")
      )
      for {
        _       <- seedDb
        _       <- run(responses, s"match/$matchId1", "tournament/bad-tourney/1")
        alice   <- PlayerRefSkip.selectId(pid0)
        bob     <- PlayerRefSkip.selectId(pid1)
        charlie <- PlayerRefSkip.selectId(pid2)
      } yield assertTrue(
        alice.exists(_.reason == RefSkipReason.ApiError),
        bob.exists(_.reason == RefSkipReason.ApiError),
        charlie.exists(_.reason == RefSkipReason.ApiError)
      )
    }

  private def testUnreadablePageDoesNotStopALaterOne =
    test("an unreadable page does not stop a later one giving the ref") {
      val responses = Map(
        "club/our-club/matches" -> apiClubMatchesJson(List(matchId1, matchId2)),
        matchList("alice", matchId1, matchId2),
        matchPage(matchId2, "alice"),
        tournamentList("bob", "bad-tourney", "good-tourney"),
        roundPage("good-tourney", "bob")
      )
      for {
        _     <- seedDb
        _     <- run(responses, s"match/$matchId1", "tournament/bad-tourney/1")
        club  <- ClubMatchRef.selectId(clubId0)
        alice <- PlayerMatchRef.selectId(pid0)
        bob   <- PlayerTournamentRef.selectId(pid1)
      } yield assertTrue(
        club.exists(_.matchId == ClubMatchId.wrap(matchId2)),
        alice.exists(_.matchId == ClubMatchId.wrap(matchId2)),
        bob.exists(_.tournamentSlug == TournamentSlug("good-tourney"))
      )
    }

  private def testUnreadableMatchListFallsBackToATournament =
    test("a player whose match list can't be read gets a tournament ref") {
      val responses = Map(tournamentList("alice", "tourney-1"), roundPage("tourney-1", "alice"))
      for {
        _    <- seedDb
        _    <- run(responses, "player/alice/matches")
        ref  <- PlayerTournamentRef.selectId(pid0)
        skip <- PlayerRefSkip.selectId(pid0)
      } yield assertTrue(ref.exists(_.tournamentSlug == TournamentSlug("tourney-1")), skip.isEmpty)
    }

  // The cache keeps a list it couldn't decode, so the run gets it as unchanged and fails only on reading it.
  private def testUndecodableCachedMatchListFallsBackToATournament =
    test("a player whose match list is cached but can't be decoded gets a tournament ref") {
      val responses = Map(
        "player/alice/matches" -> "{}",
        tournamentList("alice", "tourney-1"),
        roundPage("tourney-1", "alice")
      )
      for {
        _      <- seedDb
        client <- fakeChessComClient(responses)
        listed = client.getResult[ApiPlayerMatches](ApiPlayerMatches.getUrl(Username("alice")))
        first  <- listed.either
        cached <- listed
        _      <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        ref    <- PlayerTournamentRef.selectId(pid0)
      } yield assertTrue(
        first.isLeft,
        cached.isInstanceOf[FetchResult.Unchanged[?]],
        ref.exists(_.tournamentSlug == TournamentSlug("tourney-1"))
      )
    }

  // The cached list is still fresh, so the run gets it without a request. The client can't decode it and asks again,
  // which finds alice gone.
  private def testCachedMatchListSinceGoneIsNotFound =
    test("a player whose cached match list is reported missing when read again is skipped as not found") {
      val undecodable = Response.json("{}").addHeader(Header.CacheControl.MaxAge(3600))
      val gone        = Response.json(reportedNotFoundBody("Player", "alice")).copy(status = Status.NotFound)
      for {
        _          <- seedDb
        poolReadAt <- Clock.instant
        requests   <- Ref.make(0)
        client <- TestChessComClientSupport.fakeClient(
          Routes(
            Method.GET / "pub" / "player" / "alice" / "matches" -> handler {
              requests.updateAndGet(_ + 1).map { n =>
                if (n == 1) { undecodable }
                else { gone }
              }
            },
            Method.GET / "pub" / "player" / "alice" / "tournaments" -> handler(
              Response.json(emptyPlayerTournamentsJson)
            )
          )
        )
        _   <- client.getResult[ApiPlayerMatches](ApiPlayerMatches.getUrl(Username("alice"))).either
        ctx <- RefContext.make(client, forceSkipped = false)
        _ <- RefResolution
          .resolvePlayer(ctx, UnresolvedPlayer(pid0, Username("alice")), poolReadAt)
          .provideSomeLayer[PostgresClient](ZLayer.succeed(ProgressDisplay.make(enabled = false)))
        asked <- requests.get
        skip  <- PlayerRefSkip.selectId(pid0)
      } yield assertTrue(asked == 2, skip.exists(_.reason == RefSkipReason.NotFound))
    }

  private def testUnreadableMatchListIsNamedInTheSkip =
    test(
      "a player whose match list can't be read, and whom no tournament resolves, is skipped as an API error naming the list"
    ) {
      val responses = Map(tournamentList("alice", "tourney-1"), roundPage("tourney-1", "stranger"))
      for {
        _    <- seedDb
        _    <- run(responses, "player/alice/matches")
        skip <- PlayerRefSkip.selectId(pid0)
      } yield assertTrue(
        skip.exists(_.reason == RefSkipReason.ApiError),
        skip.flatMap(_.detail).exists(_.endsWith("/pub/player/alice/matches"))
      )
    }

  private def testUnreadableProfileStopsTheSearch =
    test(
      "a player whose profile can't be read is skipped as an API error after one page, a match's or a tournament's"
    ) {
      val responses = Map(
        matchList("alice", matchId1, matchId2),
        matchPage(matchId1, "alice"),
        matchPage(matchId2, "alice"),
        tournamentList("alice", "tourney-1"),
        tournamentList("bob", "tourney-1", "tourney-2"),
        roundPage("tourney-1", "alice", "bob"),
        roundPage("tourney-2", "bob")
      )
      for {
        _         <- seedDb
        recording <- recordingChessComClient(responses, notFound = broken("player/alice", "player/bob"))
        (client, asked) = recording
        _     <- runPopulate(client, forceSkipped = false, upgradeRefs = false)
        alice <- PlayerRefSkip.selectId(pid0)
        bob   <- PlayerRefSkip.selectId(pid1)
        paths <- asked.get
        pages = paths.filter(path => path.startsWith("/pub/match/") || path.startsWith("/pub/tournament/"))
      } yield assertTrue(
        alice.exists(_.reason == RefSkipReason.ApiError),
        alice.flatMap(_.detail).exists(_.endsWith("/pub/player/alice")),
        bob.exists(_.reason == RefSkipReason.ApiError),
        pages.sorted == List(s"/pub/match/$matchId1", "/pub/tournament/tourney-1/1")
      )
    }

  // The page naming alice is an old copy: she is alice-2 now, which another job recorded after the pool was read.
  private def testMissingProfileStartsTheRenameSearch =
    test("a player whose list answers but whose profile is reported missing gets their ref under their new name") {
      val responses = Map(
        matchList("alice", matchId1),
        matchPage(matchId1, "alice"),
        matchList("alice-2", matchId2),
        matchPage(matchId2, "alice-2")
      )
      for {
        _          <- seedDb
        poolReadAt <- Clock.instant
        renamedAt  <- Clock.instant
        _          <- Player.updateCurrentState(Player(pid0, t0, Username("alice-2"), Active, None, renamedAt))
        client <- fakeChessComClient(
          responses,
          notFound = Map("player/alice" -> reportedNotFoundBody("Player", "alice"))
        )
        ctx <- RefContext.make(client, forceSkipped = false)
        resolved <- RefResolution
          .resolvePlayer(ctx, UnresolvedPlayer(pid0, Username("alice")), poolReadAt)
          .provideSomeLayer[PostgresClient](ZLayer.succeed(ProgressDisplay.make(enabled = false)))
        ref  <- PlayerMatchRef.selectId(pid0)
        skip <- PlayerRefSkip.selectId(pid0)
      } yield assertTrue(resolved, ref.exists(_.matchId == ClubMatchId.wrap(matchId2)), skip.isEmpty)
    }
}
