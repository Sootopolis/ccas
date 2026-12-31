package ccas.analysis.apps.recruitment

import java.time.{Duration, Instant}

import zio.{durationInt, Exit, RIO, ZEnvironment, ZIO, ZLayer}
import zio.http.Response
import zio.test.{assertTrue, Live, Spec, TestAspect, TestClock, ZIOSpecDefault}

import ccas.analysis.apps.NamedClub
import ccas.analysis.apps.recruitment.RecruitmentTestSupport.*
import ccas.analysis.tables.*
import ccas.api.misc.enums.PlayerStatusCategory.Active
import ccas.api.misc.subtypes.{ClubSlug, Username}
import ccas.utils.ProgressDisplay
import ccas.utils.client.{BodyStore, ReportedNotFound, TestChessComClientSupport}
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient}

object TestRecruitmentBlacklist extends ZIOSpecDefault {

  private val blacklistClubSlug = ClubSlug("blacklist-club")
  private val blacklistClub     = NamedClub(blacklistClubId, blacklistClubSlug)

  // The app takes a club already resolved, so the club row exists before anything is blacklisted against it.
  private val seedBlacklistClub =
    Club.upsert(Club(blacklistClubId, Times.t0, blacklistClubSlug, "Blacklist Club", None, None, None, None))

  override def spec: Spec[Any, Throwable] = suite("TestRecruitmentBlacklist")(
    suiteBlacklist @@ TestAspect.withLiveClock,
    suiteBlacklistApp @@ TestAspect.withLiveClock,
    testReadsPlayersUnderOneLimit,
    testGivesUpOnPlayersTogether
  ).provideShared(
    FreshSchemaLayer(schema = "test_recruitment_blacklist", onInit = Tables.ensureTables),
    ZLayer.succeed(ProgressDisplay.make(enabled = false))
  ) @@ TestAspect.sequential

  // ==========================================================================
  // Suite: Blacklist
  // ==========================================================================

  private def suiteBlacklist = suite("blacklist")(
    testBlacklistedPlayerRejected,
    testExpiredBlacklistDoesNotReject
  )

  private def testBlacklistedPlayerRejected = test("blacklisted player is rejected during evaluation") {
    val responses = Map("player/alice" -> apiPlayerJson(200, "alice"))
    val criteria  = makeCriteria()
    for {
      _          <- seedDb
      _          <- seedPlayer(pid0)
      criteriaId <- seedCriteria(criteria)
      // Blacklist alice (indefinite)
      _ <- RecruitmentBlacklist.upsert(
        RecruitmentBlacklist(
          clubId = clubId,
          playerId = pid0,
          addedAt = Times.t0,
          expiresAt = None,
          reason = Some("banned")
        )
      )
      runId  <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
      client <- fakeChessComClient(responses)
      _      <- evalCandidates(client, runId, List(Username("alice")), criteria)
      cands  <- RecruitmentCandidate.selectByRun(runId)
    } yield assertTrue(
      cands.size == 1,
      cands.head.outcome == CandidateOutcome.Rejected
    )
  }

  private def testExpiredBlacklistDoesNotReject = test("expired blacklist entry does not reject the player") {
    val now       = Instant.now()
    val responses = Map("player/alice" -> apiPlayerJson(200, "alice"))
    val criteria  = makeCriteria()
    for {
      _          <- seedDb
      _          <- seedPlayer(pid0)
      criteriaId <- seedCriteria(criteria)
      // Blacklist alice with an already-expired entry
      _ <- RecruitmentBlacklist.upsert(
        RecruitmentBlacklist(
          clubId = clubId,
          playerId = pid0,
          addedAt = Times.t0,
          expiresAt = Some(now.minus(Duration.ofDays(1))),
          reason = Some("temp ban")
        )
      )
      runId  <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, now, None, None, None)
      client <- fakeChessComClient(responses)
      _      <- evalCandidates(client, runId, List(Username("alice")), criteria)
      cands  <- RecruitmentCandidate.selectByRun(runId)
    } yield assertTrue(
      cands.size == 1,
      cands.head.outcome == CandidateOutcome.Deferred
    )
  }

  // ==========================================================================
  // Suite: BlacklistApp
  // ==========================================================================

  private def suiteBlacklistApp = suite("BlacklistApp")(
    testInsertWithReasonAndExpiresAt,
    testInsertWithoutOptionalFields,
    testUpsertExistingEntry,
    testListShowsActiveEntries,
    testRemoveDeletesByUsername,
    testHandlesMultipleUsernames,
    testUnreadableNameBlacklistsNobody,
    testReconcilesRenamedPlayer,
    testMissingNameBlacklistsItsFormerHolder
  )

  private def testInsertWithReasonAndExpiresAt = test("inserts blacklist entry with reason and expiresAt") {
    val futureInstant = Times.t3
    val responses     = Map("player/target-player" -> apiPlayerJson(203, "target-player"))
    for {
      _        <- seedDb
      _        <- seedBlacklistClub
      client   <- fakeChessComClient(responses)
      pgClient <- ZIO.service[PostgresClient]
      _ <- BlacklistApp.addToBlacklist(
        club = blacklistClub,
        usernames = List(Username("target-player")),
        reason = Some("toxic"),
        expiresAt = Some(futureInstant)
      )
        .provideEnvironment(ZEnvironment(client, pgClient, ProgressDisplay.make(enabled = false)))
      entries <- RecruitmentBlacklist.selectByClub(blacklistClubId)
    } yield assertTrue(
      entries.size == 1,
      entries.head.playerId == pid3,
      entries.head.reason.contains("toxic"),
      entries.head.expiresAt.contains(futureInstant)
    )
  }

  private def testInsertWithoutOptionalFields = test("inserts blacklist entry without optional fields") {
    val responses = Map("player/target-player" -> apiPlayerJson(203, "target-player"))
    for {
      _        <- seedDb
      _        <- seedBlacklistClub
      client   <- fakeChessComClient(responses)
      pgClient <- ZIO.service[PostgresClient]
      _ <- BlacklistApp.addToBlacklist(blacklistClub, List(Username("target-player")), None, None)
        .provideEnvironment(ZEnvironment(client, pgClient, ProgressDisplay.make(enabled = false)))
      entries <- RecruitmentBlacklist.selectByClub(blacklistClubId)
    } yield assertTrue(
      entries.size == 1,
      entries.head.reason.isEmpty,
      entries.head.expiresAt.isEmpty
    )
  }

  private def testUpsertExistingEntry = test("upserts existing blacklist entry instead of failing on duplicate") {
    val responses = Map("player/target-player" -> apiPlayerJson(203, "target-player"))
    for {
      _        <- seedDb
      _        <- seedBlacklistClub
      client   <- fakeChessComClient(responses)
      pgClient <- ZIO.service[PostgresClient]
      _ <- BlacklistApp.addToBlacklist(blacklistClub, List(Username("target-player")), Some("first"), None)
        .provideEnvironment(ZEnvironment(client, pgClient, ProgressDisplay.make(enabled = false)))
      _ <- BlacklistApp.addToBlacklist(
        club = blacklistClub,
        usernames = List(Username("target-player")),
        reason = Some("updated"),
        expiresAt = Some(Times.t3)
      )
        .provideEnvironment(ZEnvironment(client, pgClient, ProgressDisplay.make(enabled = false)))
      entries <- RecruitmentBlacklist.selectByClub(blacklistClubId)
    } yield assertTrue(
      entries.size == 1,
      entries.head.reason.contains("updated"),
      entries.head.expiresAt.contains(Times.t3)
    )
  }

  private def testListShowsActiveEntries = test("listBlacklist shows active entries") {
    for {
      _ <- seedDb
      _ <- seedBlacklistClub
      _ <- Player.insertIfNew(Player(pid0, Times.t0, Username("alice"), Active, None, Times.t0))
      _ <- RecruitmentBlacklist.upsert(
        RecruitmentBlacklist(blacklistClubId, pid0, Times.t0, None, Some("indefinite"))
      )
      // Expired entry should not appear
      _ <- seedPlayer(pid1)
      _ <- RecruitmentBlacklist.upsert(
        RecruitmentBlacklist(
          clubId = blacklistClubId,
          playerId = pid1,
          addedAt = Times.t0,
          expiresAt = Some(Instant.now().minus(Duration.ofDays(1))),
          reason = Some("expired")
        )
      )
      entries <- RecruitmentBlacklist.selectActiveByClub(blacklistClubId, Instant.now())
    } yield assertTrue(
      entries.size == 1,
      entries.head.playerId == pid0,
      entries.head.usernameOption.contains(Username("alice")),
      entries.head.reason.contains("indefinite")
    )
  }

  private def testRemoveDeletesByUsername = test("removeFromBlacklist deletes by username and says whether it did") {
    for {
      _ <- seedDb
      _ <- seedBlacklistClub
      _ <- Player.insertIfNew(Player(pid0, Times.t0, Username("alice"), Active, None, Times.t0))
      _ <- RecruitmentBlacklist.upsert(
        RecruitmentBlacklist(blacklistClubId, pid0, Times.t0, None, Some("banned"))
      )
      before <- RecruitmentBlacklist.selectByClub(blacklistClubId)
      first  <- BlacklistApp.removeFromBlacklist(blacklistClub, Username("alice"))
      after  <- RecruitmentBlacklist.selectByClub(blacklistClubId)
      again  <- BlacklistApp.removeFromBlacklist(blacklistClub, Username("alice"))
    } yield assertTrue(
      before.size == 1,
      after.isEmpty,
      first,
      !again
    )
  }

  private def testHandlesMultipleUsernames = test("addToBlacklist handles multiple usernames") {
    val responses = Map(
      "player/alice"   -> apiPlayerJson(200, "alice"),
      "player/bob"     -> apiPlayerJson(201, "bob"),
      "player/charlie" -> apiPlayerJson(202, "charlie")
    )
    for {
      _        <- seedDb
      _        <- seedBlacklistClub
      client   <- fakeChessComClient(responses)
      pgClient <- ZIO.service[PostgresClient]
      blacklisted <- BlacklistApp.addToBlacklist(
        club = blacklistClub,
        usernames = List(Username("alice"), Username("bob"), Username("charlie")),
        reason = Some("batch ban"),
        expiresAt = None
      ).provideEnvironment(ZEnvironment(client, pgClient, ProgressDisplay.make(enabled = false)))
      entries <- RecruitmentBlacklist.selectByClub(blacklistClubId)
    } yield assertTrue(
      blacklisted == List(Username("alice"), Username("bob"), Username("charlie")),
      entries.size == 3,
      entries.map(_.playerId).toSet == Set(pid0, pid1, pid2),
      entries.forall(_.reason.contains("batch ban")),
      entries.forall(_.expiresAt.isEmpty)
    )
  }

  private def testUnreadableNameBlacklistsNobody =
    test("addToBlacklist: a name Chess.com doesn't have blacklists nobody, the names before it included") {
      for {
        _        <- seedDb
        _        <- seedBlacklistClub
        client   <- fakeChessComClient(Map("player/alice" -> apiPlayerJson(200, "alice")))
        pgClient <- ZIO.service[PostgresClient]
        exit <- BlacklistApp
          .addToBlacklist(blacklistClub, List(Username("alice"), Username("nobody-has-this")), None, None)
          .provideEnvironment(ZEnvironment(client, pgClient))
          .exit
        entries <- RecruitmentBlacklist.selectByClub(blacklistClubId)
      } yield assertTrue(
        exit.causeOption.flatMap(_.failureOption).exists(_.isInstanceOf[ReportedNotFound]),
        entries.isEmpty
      )
    }

  private val threeNames = List("alice", "bob", "charlie")

  /** Blacklisting [[threeNames]] as it stands 20 s on, Chess.com answering for each after `delay`, and who is listed. */
  private def after20s(
    delay: String => zio.Duration
  ): RIO[PostgresClient & BodyStore, (Exit[Throwable, List[Username]], Int)] =
    for {
      _        <- seedDb
      _        <- seedBlacklistClub
      pgClient <- ZIO.service[PostgresClient]
      (client, _, _) <- TestChessComClientSupport.makeClient { request =>
        val name = request.url.path.segments.last
        ZIO.sleep(delay(name)).as(Response.json(apiPlayerJson(200L + threeNames.indexOf(name), name)))
      }
      adding <- BlacklistApp
        .addToBlacklist(blacklistClub, threeNames.map(Username(_)), None, None)
        .provideEnvironment(ZEnvironment(client, pgClient))
        .exit
        .fork
      _       <- TestClock.adjust(20.seconds)
      exit    <- Live.live(adding.join.timeoutFail(new IllegalStateException("no answer after 20 s"))(5.seconds))
      entries <- RecruitmentBlacklist.selectByClub(blacklistClubId)
    } yield (exit, entries.size)

  private def testReadsPlayersUnderOneLimit =
    test("addToBlacklist reads its players together: 3 answers of 8 s each fit in the 20 s a web request has") {
      after20s(_ => 8.seconds).map { (exit, listed) =>
        assertTrue(exit == Exit.succeed(threeNames.map(Username(_))), listed == 3)
      }
    }

  private def testGivesUpOnPlayersTogether =
    test("addToBlacklist gives up after 20 s if one player's answer is slower, and blacklists nobody") {
      after20s(name => if (name == "charlie") 1.minute else 1.second).map { (exit, listed) =>
        assertTrue(TestChessComClientSupport.isOutage(exit), listed == 0)
      }
    }

  private def testReconcilesRenamedPlayer =
    test("addToBlacklist reconciles a renamed player — archives prior state and updates Player row") {
      val oldUsername = Username("blist-old")
      val newUsername = Username("blist-new")
      val responses   = Map(s"player/${newUsername.value}" -> apiPlayerJson(203, newUsername.value))
      for {
        _        <- seedDb
        _        <- seedBlacklistClub
        _        <- Player.insertIfNew(Player(pid3, Times.t0, oldUsername, Active, None, Times.t0))
        client   <- fakeChessComClient(responses)
        pgClient <- ZIO.service[PostgresClient]
        _ <- BlacklistApp.addToBlacklist(blacklistClub, List(newUsername), None, None)
          .provideEnvironment(ZEnvironment(client, pgClient, ProgressDisplay.make(enabled = false)))
        row     <- Player.selectId(pid3)
        snaps   <- PlayerSnapshot.selectId(pid3)
        names   <- PlayerName.selectPlayers(List(pid3))
        entries <- RecruitmentBlacklist.selectByClub(blacklistClubId)
      } yield assertTrue(
        row.exists(_.username == newUsername),
        snaps.size == 1,
        names.map(n => (n.username, n.until.isEmpty)) == List((oldUsername, false), (newUsername, true)),
        entries.size == 1,
        entries.head.playerId == pid3
      )
    }

  // The operator types a name no account answers to now; the only player our records show held it is the one they most
  // likely mean, and the answer names them as they are now (#634).
  private def testMissingNameBlacklistsItsFormerHolder =
    test("addToBlacklist: a name that 404s blacklists its only former holder") {
      val goneUsername = Username("blist-gone")
      val nowUsername  = Username("blist-now")
      val responses    = Map(s"player/${nowUsername.value}" -> apiPlayerJson(203, nowUsername.value))
      for {
        _        <- seedDb
        _        <- seedBlacklistClub
        _        <- Player.insertIfNew(Player(pid3, Times.t0, goneUsername, Active, None, Times.t0))
        _        <- Player.updateCurrentState(Player(pid3, Times.t0, nowUsername, Active, None, Times.t1))
        client   <- fakeChessComClient(responses)
        pgClient <- ZIO.service[PostgresClient]
        answered <- BlacklistApp.addToBlacklist(blacklistClub, List(goneUsername), None, None)
          .provideEnvironment(ZEnvironment(client, pgClient, ProgressDisplay.make(enabled = false)))
        entries <- RecruitmentBlacklist.selectByClub(blacklistClubId)
      } yield assertTrue(answered == List(nowUsername), entries.map(_.playerId) == List(pid3))
    }
}
