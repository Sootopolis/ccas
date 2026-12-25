package ccas.analysis.apps.membership

import java.time.{Clock as JClock, Duration, Instant, ZoneOffset}
import java.time.temporal.ChronoUnit

import com.augustnagro.magnum.sql
import zio.{Chunk, Clock, LogLevel, Promise, Ref, UIO, ZIO, ZLayer}
import zio.http.*
import zio.test.{assertTrue, check, Gen, Spec, TestAspect, TestResult, ZIOSpecDefault, ZTestLogger}

import TestMembershipAppSupport.*

import ccas.analysis.apps.ClubSlugRenameResolver.ClubMismatchException
import ccas.analysis.apps.PlayerUpdater
import ccas.analysis.apps.membership.MembershipChange.*
import ccas.analysis.apps.membership.MembershipChange.MemberChange.*
import ccas.analysis.apps.membership.MembershipReport.InferredMember
import ccas.analysis.apps.recruitment.RecruitmentTestSupport.{
  apiClubJson,
  apiClubMembersJson,
  apiMatchBoardJson,
  apiPlayerJson
}
import ccas.analysis.tables.*
import ccas.api.misc.enums.PlayerStatusCategory
import ccas.api.misc.enums.PlayerStatusCategory.{Active, Closed}
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug, PlayerId, Username}
import ccas.utils.ProgressDisplay
import ccas.utils.client.{BodyStore, TestChessComClientSupport}
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient, TestDbCleanup}
import ccas.utils.sql.PostgresClient.{connectZIO, withTransaction}

object TestMembershipAppIntegration extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = suite("TestMembershipAppIntegration")(
    suiteLookupJoinInvitations,
    suiteLoadStoredRoster,
    suiteExternalMemberDetection,
    suiteClassifyApiMembers,
    suiteClassifyDisappeared,
    suiteReconcile,
    suiteReportRange,
    suiteRowRules,
    suiteReport
  ).provideShared(
    FreshSchemaLayer(schema = "test_membership_app_integration", onInit = Tables.ensureTables),
    ZLayer.succeed(ProgressDisplay.make(enabled = false))
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock

  // ==========================================================================
  // Suite D: lookupJoinInvitations (DB)
  // ==========================================================================

  private def suiteLookupJoinInvitations = suite("lookupJoinInvitations")(
    testReturnsInvitationForOurClub,
    testDoesNotReturnInvitationFromDifferentClub,
    testSkipsLookupForNonJoinChanges
  )

  private def testReturnsInvitationForOurClub = test("returns invitation for player invited by our club") {
    val player    = Player(pid0, Times.t0, Username("alice"), Active, None, Times.t0)
    val summaries = List(MemberChangeSummary(pid0, Username("alice"), Chunk(NewMember(Times.t2, None))))
    for {
      _      <- seedDb(players = List(player))
      _      <- seedRecruitmentInvitation(clubId, pid0, Times.t1)
      result <- MembershipReport.lookupJoinInvitations(clubId, summaries)
    } yield assertTrue(result == Map(pid0 -> List(Times.t1)))
  }

  private def testDoesNotReturnInvitationFromDifferentClub = test("does NOT return invitation from a different club") {
    val player    = Player(pid1, Times.t0, Username("bob"), Active, None, Times.t0)
    val summaries = List(MemberChangeSummary(pid1, Username("bob"), Chunk(NewMember(Times.t2, None))))
    for {
      _      <- seedDb(players = List(player))
      _      <- Club.upsert(otherClub)
      _      <- seedRecruitmentInvitation(otherClubId, pid1, Times.t1)
      result <- MembershipReport.lookupJoinInvitations(clubId, summaries)
    } yield assertTrue(result.isEmpty)
  }

  private def testSkipsLookupForNonJoinChanges = test("skips lookup for non-join changes") {
    val summaries = List(
      MemberChangeSummary(pid0, Username("alice"), Chunk(UsernameChange(Times.t1, Username("old"), Username("alice"))))
    )
    for {
      result <- MembershipReport.lookupJoinInvitations(clubId, summaries)
    } yield assertTrue(result.isEmpty)
  }

  // ==========================================================================
  // Suite E: loadStoredRoster (DB)
  // ==========================================================================

  private def suiteLoadStoredRoster = suite("loadStoredRoster")(
    testLoadsTheStoredRosterMaps,
    testExcludesFormerMembers
  )

  private def testLoadsTheStoredRosterMaps = test("loads the stored roster maps") {
    val player0 = Player(pid0, Times.t0, Username("alice"), Active, None, Times.t1)
    val player1 = Player(pid1, Times.t0, Username("bob"), Active, None, Times.t1)
    val mem0    = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t1)
    val mem1    = ClubMember.joined(clubId = clubId, playerId = pid1, since = Times.t1)

    for {
      _ <- seedDb(
        players = List(player0, player1),
        members = List(mem0, mem1)
      )
      storedRoster <- MembershipApp.loadStoredRoster(clubId)
    } yield assertTrue(
      storedRoster.membersByPlayerId.size == 2,
      storedRoster.membersByPlayerId.contains(pid0),
      storedRoster.membersByPlayerId.contains(pid1),
      storedRoster.membersByPlayerId(pid0).player == player0,
      storedRoster.membersByPlayerId(pid0).member == mem0,
      storedRoster.membersByUsername.size == 2,
      storedRoster.membersByUsername.contains(Username("alice")),
      storedRoster.membersByUsername.contains(Username("bob")),
      storedRoster.knownPlayersByUsername.contains(Username("alice")),
      storedRoster.knownPlayersByUsername.contains(Username("bob")),
      storedRoster.knownPlayersByUsername(Username("alice")) == player0,
      storedRoster.knownPlayersByUsername(Username("bob")) == player1
    )
  }

  private def testExcludesFormerMembers = test("excludes former members from StoredRoster") {
    val player0 = Player(pid0, Times.t0, Username("alice"), Active, None, Times.t1)
    val formerMem = ClubMember(
      clubId = clubId,
      playerId = pid0,
      since = Times.t0,
      lastSeen = Some(Times.t0),
      until = Some(Times.t1),
      lastListed = None,
      firstSeen = None,
      lastAbsent = None
    )

    for {
      _ <- seedDb(
        players = List(player0),
        members = List(formerMem)
      )
      storedRoster <- MembershipApp.loadStoredRoster(clubId)
    } yield assertTrue(
      storedRoster.membersByPlayerId.isEmpty,
      storedRoster.knownPlayersByUsername.contains(Username("alice"))
    )
  }

  // ==========================================================================
  // Suite F: external member detection (DB)
  // ==========================================================================

  private def suiteExternalMemberDetection = suite("external member detection")(
    testMergeResultsIncludesExternalChanges,
    testCurrentMembersHadStarted,
    testCurrentMembersLeaveOutTheLeft,
    testSelectLatestCompletedReturnsCompletedRuns,
    testSelectLatestCompletedReturnsNoneWhenNoCompletedRuns,
    testSelectLatestReportedSkipsIncompleteAndDependencyRuns,
    testSelectLatestReportedTakesTheLastToComplete
  )

  private def testMergeResultsIncludesExternalChanges = test("mergeResults includes what other reconciles recorded") {
    val extChange = MemberChangeSummary(pid1, Username("bob"), Chunk(JoinedClub(Times.t1, None)))
    val movement  = RosterMovement(before = Set(pid0), after = Set(pid0, pid1))
    val result = MembershipApp.mergeResults(
      clubId = clubId,
      b = nothingListed,
      c = nothingDisappeared,
      settlement = noSettlement,
      refused = Chunk.empty,
      rosterMovement = movement,
      startedAt = Times.t0,
      completedAt = Times.t1,
      externalChanges = Chunk(extChange)
    )
    assertTrue(
      result.changes == Chunk(extChange),
      result.rosterMovement == movement
    )
  }

  private def testCurrentMembersHadStarted =
    test("the members current at a moment are those whose rows had started by then") {
      val player0 = Player(pid0, Times.t0, Username("alice"), Active, None, Times.t0)
      val player1 = Player(pid1, Times.t0, Username("bob"), Active, None, Times.t0)
      // alice: current member since t0
      val mem0 = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0)
      // bob: joined at t2, so not current at t1
      val mem1 = ClubMember.joined(clubId = clubId, playerId = pid1, since = Times.t2)

      for {
        _    <- seedDb(players = List(player0, player1), members = List(mem0, mem1))
        rows <- storedRows
        atT1 = rows.filter(_.currentAt(Times.t1)).map(_.playerId).toSet
        atT3 = rows.filter(_.currentAt(Times.t3)).map(_.playerId).toSet
      } yield assertTrue(
        atT1 == Set(pid0),
        atT3 == Set(pid0, pid1)
      )
    }

  private def testCurrentMembersLeaveOutTheLeft =
    test("the members current at a moment leave out those who had left by then") {
      val player0 = Player(pid0, Times.t0, Username("alice"), Active, None, Times.t0)
      // alice: was member from t0 to t1
      val mem0 = ClubMember(
        clubId = clubId,
        playerId = pid0,
        since = Times.t0,
        lastSeen = Some(Times.t0),
        until = Some(Times.t1),
        lastListed = None,
        firstSeen = None,
        lastAbsent = None
      )

      for {
        _    <- seedDb(players = List(player0), members = List(mem0))
        rows <- storedRows
        atT0 = rows.filter(_.currentAt(Times.t0)).map(_.playerId).toSet
        atT2 = rows.filter(_.currentAt(Times.t2)).map(_.playerId).toSet
      } yield assertTrue(
        atT0 == Set(pid0),
        atT2.isEmpty
      )
    }

  private def testSelectLatestCompletedReturnsCompletedRuns = test("selectLatestCompleted returns only completed runs") {
    for {
      _ <- seedDb()
      // Insert a completed run
      runId1 <- MembershipRun.insert(clubId, RunTrigger.Cli, Times.t0, None)
      _      <- MembershipRun.complete(runId1, Times.t1)
      // Insert an incomplete run (no completedAt)
      _      <- MembershipRun.insert(clubId, RunTrigger.Cli, Times.t2, None)
      result <- MembershipRun.selectLatestCompleted(clubId)
    } yield assertTrue(
      result.isDefined,
      result.get.startedAt == Times.t0,
      result.get.completedAt.contains(Times.t1)
    )
  }

  private def testSelectLatestCompletedReturnsNoneWhenNoCompletedRuns =
    test("selectLatestCompleted returns None when no completed runs exist") {
      for {
        _      <- seedDb()
        _      <- connectZIO(sql"DELETE FROM membership_run WHERE club_id = $clubId".update.run())
        _      <- MembershipRun.insert(clubId, RunTrigger.Cli, Times.t0, None)
        result <- MembershipRun.selectLatestCompleted(clubId)
      } yield assertTrue(result.isEmpty)
    }

  private def testSelectLatestReportedSkipsIncompleteAndDependencyRuns =
    test("selectLatestReported skips incomplete runs and runs another job made") {
      for {
        _          <- seedDb()
        _          <- deleteRuns
        reported   <- MembershipRun.insert(clubId, RunTrigger.Cli, Times.t0, None)
        _          <- MembershipRun.complete(reported, Times.t1)
        dependency <- MembershipRun.insert(clubId, RunTrigger.Dependency, Times.t2, None)
        _          <- MembershipRun.complete(dependency, Times.t2.plusSeconds(60))
        _          <- MembershipRun.insert(clubId, RunTrigger.Cli, Times.t3, None)
        result     <- MembershipRun.selectLatestReported(clubId)
      } yield assertTrue(result.map(_.runId).contains(reported))
    }

  // Taking the later start, the next report would repeat what the run that saved last reported (#312).
  private def testSelectLatestReportedTakesTheLastToComplete =
    test("selectLatestReported returns the run that completed last, not the one that started last") {
      for {
        _             <- seedDb()
        _             <- deleteRuns
        startedFirst  <- MembershipRun.insert(clubId, RunTrigger.Cli, Times.t0, None)
        startedSecond <- MembershipRun.insert(clubId, RunTrigger.Cli, Times.t1, None)
        _             <- MembershipRun.complete(startedSecond, Times.t2)
        _             <- MembershipRun.complete(startedFirst, Times.t3)
        result        <- MembershipRun.selectLatestReported(clubId)
      } yield assertTrue(result.map(_.runId).contains(startedFirst))
    }

  // ==========================================================================
  // Suite G: classifyApiMembers (DB + fake HTTP)
  // ==========================================================================

  private def suiteClassifyApiMembers = suite("classifyApiMembers")(
    testUnchangedMemberMatchingSince,
    testDifferentSinceRejoined,
    testUsernameChangeSamePlayerId,
    testMemberHoldingNoNameListedUnderItsLastName,
    testNewPlayerNotInDb,
    testExistingPlayerJoinsClub,
    testExistingPlayerHoldingNoNameJoinsClub,
    testUsernameChangeAndStatusChange,
    testANameAFormerMemberHoldsGoesToTheMemberWhoTookIt,
    testANameAFormerMemberHoldsRecordsTheNewcomerWhoTookIt,
    testAFormerMembersUnknownNameIsLeftUnread,
    testANewNameAnswering500IsLeftUnread,
    testANewNameWithAnUnreportedNotFoundIsLeftUnread,
    testANewNameNotFoundIsLeftUnread,
    testANewNameWhoseRenameCannotTellIsLeftUnread,
    testAClosedAccountListedAgainIsLeftUnreadHeldByItsPlayer,
    testANameWeHoldAtItsMembershipsStartIsNotRead,
    testANameWeHoldAtALaterJoinIsLeftUnreadIfItCannotBeRead,
    testAFormerMemberBesideAnUnreadNameIsPlaced,
    testAnyListedJoinLeavesRowsValidAndApart,
    testAnyPlacedJoinPassesTheCheck
  )

  /** A member a roster lists since some join, and whether Chess.com is documented to list it (docs/chess-com-api.md, "A
    * member list shows each active member's current membership"): their latest row's start, or a join after every row's
    * start and end. Half the joins are those. The rest are any row's start or any day at all. The latest row is one the
    * roster should list if it is open, or hidden while the account is active; else they are known by name. The roster is
    * read up to 8 hours before the join it lists ("A recent `joined` can lie in the future"), and after every read the
    * rows record.
    */
  private val listedAgain = for {
    rows <- MembershipGen.history(clubId = clubId, playerId = pid0, minRows = 1)
    rejoinFrom = (rows.map(_.since.plus(Duration.ofDays(1))) ++ rows.flatMap(_.until)).max
    join <- Gen.oneOf(
      Gen.const(rows.last.since),
      Gen.int(0, 2).map(days => rejoinFrom.plus(Duration.ofDays(days))),
      Gen.fromIterable(rows.map(_.since)),
      MembershipGen.instant
    )
    lastObservedAt <- Gen.option(MembershipGen.instant)
    hoursEarly     <- Gen.int(0, 8)
    recordedReads = lastObservedAt.toList ++ rows.flatMap(row => row.since :: row.lastSeen.toList ++ row.until)
    seenAt        = (join.minus(Duration.ofHours(hoursEarly)) :: recordedReads).max
  } yield ListedAgain(rows, join, join == rows.last.since || !join.isBefore(rejoinFrom), lastObservedAt, seenAt)

  private final case class ListedAgain(
    rows: List[ClubMember],
    join: Instant,
    documented: Boolean,
    lastObservedAt: Option[Instant],
    seenAt: Instant
  )

  private val listedAlice = Player(pid0, Times.t0, Username("alice"), Active, None, Times.t0)

  /** What a reconcile holds for [[listedAlice]] with `rows`, the latest of which the roster should list if it is open. */
  private def storedRosterOfAlice(rows: List[ClubMember], lastObservedAt: Option[Instant]) = {
    val listedOption = rows.lastOption.filter(_.until.isEmpty)
    StoredRoster(
      membersByPlayerId = listedOption.map(listed => pid0 -> MemberState(listedAlice, listed)).toMap,
      membersByUsername = listedOption.map(listed => listedAlice.username -> MemberState(listedAlice, listed)).toMap,
      unlistedByPlayerId = Map(pid0 -> rows.filterNot(listedOption.contains)),
      lastObservedAt = lastObservedAt,
      slugs = Set.empty,
      knownPlayersByUsername = Map(listedAlice.username -> listedAlice)
    )
  }

  private def testAnyListedJoinLeavesRowsValidAndApart =
    test(
      "whatever join a roster lists for a returning member, their rows stay valid and apart: one open at it if they " +
        "can place it, else untouched and reported"
    ) {
      def key(row: ClubMember) = (row.clubId, row.playerId, row.since)
      (seedDb(players = List(listedAlice)) *> fakeChessComClient(Map(profileOf(pid0, "alice")))).flatMap { client =>
        check(listedAgain) { listed =>
          val storedRoster = storedRosterOfAlice(listed.rows, listed.lastObservedAt)
          val apiMap       = Map(listedAlice.username -> listed.join.getEpochSecond)
          MembershipClassify.classifyApiMembers(
            client,
            clubId,
            apiMap,
            storedRoster,
            listed.seenAt
          ).map { result =>
            val changed = result.closedMemberships ++ result.reopenedMemberships
            val after = listed.rows.map(row => changed.find(key(_) == key(row)).getOrElse(row)) ++ result.newMemberships
            val reported = result.unsettledJoins
            // The save lets go of a held date for whoever the roster lists, which classifying leaves to it (ADR 0036).
            // A new row holds the reads around its start (ADR 0038); a reopened one keeps what it held.
            val opened = reported.isEmpty &&
              after.filter(_.until.isEmpty).map(row => withoutStartWindow(row.copy(lastListed = None))) ==
              List(ClubMember.joined(clubId = clubId, playerId = pid0, since = listed.join)) &&
              result.newMemberships.forall {
                _ == ClubMember.listed(
                  clubId,
                  pid0,
                  since = listed.join,
                  seenAt = listed.seenAt,
                  previousRosterOption = listed.lastObservedAt
                )
              }
            val untouched = after == listed.rows && reported == Chunk(
              UnsettledJoin(
                playerId = pid0,
                username = listedAlice.username,
                joinedAt = listed.join,
                latest = listed.rows.last
              )
            )
            val closedRunning = result.closedMemberships.forall { closed =>
              listed.rows.exists(row => key(row) == key(closed) && row.until.forall(_.isAfter(listed.join)))
            }
            assertTrue(
              changed.forall(row => listed.rows.exists(key(_) == key(row))),
              closedRunning,
              MemberRows(after).conflict.isEmpty,
              result.resolvedIds == Set(pid0),
              opened || untouched,
              !listed.documented || opened,
              // Which joins inside an ended row can be placed is left to the examples, so as not to restate the rule.
              !listed.join.isBefore(listed.rows.last.since) || untouched
            )
          }
        }
      }
    }

  private def testAnyPlacedJoinPassesTheCheck =
    test("whatever the valid history and join, the changes a join's placement leads to pass the check") {
      fakeChessComClient(Map.empty).flatMap { client =>
        check(listedAgain) { listed =>
          val storedRoster = storedRosterOfAlice(listed.rows, listed.lastObservedAt)
          val apiMap       = Map(listedAlice.username -> listed.join.getEpochSecond)
          MembershipClassify.classifyApiMembers(
            client,
            clubId,
            apiMap,
            storedRoster,
            listed.seenAt
          ).map { result =>
            assertTrue(MembershipVerdictCheck(storedRoster, result, nothingDisappeared, noSettlement).refused.isEmpty)
          }
        }
      }
    }

  private def testUnchangedMemberMatchingSince = test("unchanged member — matching since") {
    val player = Player(pid0, Times.t0, Username("alice"), Active, None, Times.t1)
    val mem    = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t1)
    val storedRoster = StoredRoster(
      membersByPlayerId = Map(pid0 -> MemberState(player, mem)),
      membersByUsername = Map(Username("alice") -> MemberState(player, mem)),
      unlistedByPlayerId = Map.empty,
      lastObservedAt = None,
      slugs = Set.empty,
      knownPlayersByUsername = Map.empty
    )
    val apiMap = Map(Username("alice") -> Times.t1.getEpochSecond)

    for {
      client <- fakeChessComClient(Map.empty)
      result <- MembershipClassify.classifyApiMembers(
        client,
        clubId,
        apiMap,
        storedRoster,
        Times.t2
      )
    } yield assertTrue(
      result.resolvedIds.contains(pid0),
      result.changes.isEmpty,
      result.reopenedMemberships.isEmpty
    )
  }

  private def testDifferentSinceRejoined =
    test("different since, the profile still theirs → Rejoined, the old row ending at the new join") {
      val player       = Player(pid1, Times.t0, Username("bob"), Active, None, Times.t0)
      val mem          = ClubMember.joined(clubId = clubId, playerId = pid1, since = Times.t0)
      val lastObserved = Times.t0.plusSeconds(3600)
      val storedRoster = StoredRoster(
        membersByPlayerId = Map(pid1 -> MemberState(player, mem)),
        membersByUsername = Map(Username("bob") -> MemberState(player, mem)),
        unlistedByPlayerId = Map.empty,
        lastObservedAt = Some(lastObserved),
        slugs = Set.empty,
        knownPlayersByUsername = Map.empty
      )
      val apiMap = Map(Username("bob") -> Times.t1.getEpochSecond)

      for {
        client <- fakeChessComClient(Map(profileOf(pid1, "bob")))
        result <- MembershipClassify.classifyApiMembers(
          client,
          clubId,
          apiMap,
          storedRoster,
          Times.t2
        )
      } yield {
        val change = result.changes.head.changes.head
        assertTrue(
          result.resolvedIds.contains(pid1),
          result.changes.size == 1,
          // The API's join time, not the reconcile's, ends the old row.
          change == Rejoined(
            ts = Times.t1,
            previous = PreviousMembership.Recorded(lastSeen = lastObserved, until = Times.t1),
            None
          ),
          result.closedMemberships == Chunk(mem.copy(lastSeen = Some(lastObserved), until = Some(Times.t1))),
          result.newMemberships ==
            Chunk(ClubMember.listed(clubId, pid1, since = Times.t1, seenAt = Times.t2, Some(lastObserved)))
        )
      }
    }

  private def testUsernameChangeSamePlayerId = test("username change — same player ID, different username") {
    val player = Player(pid2, Times.t0, Username("charlie-old"), Active, None, Times.t0)
    val mem    = ClubMember.joined(clubId = clubId, playerId = pid2, since = Times.t0)
    val storedRoster = StoredRoster(
      membersByPlayerId = Map(pid2 -> MemberState(player, mem)),
      membersByUsername = Map(Username("charlie-old") -> MemberState(player, mem)),
      unlistedByPlayerId = Map.empty,
      lastObservedAt = None,
      slugs = Set.empty,
      knownPlayersByUsername = Map.empty
    )
    val apiMap    = Map(Username("charlie-new") -> Times.t0.getEpochSecond)
    val responses = Map("charlie-new" -> apiPlayerJson(102, "charlie-new"))

    for {
      client <- fakeChessComClient(responses)
      result <- MembershipClassify.classifyApiMembers(
        client,
        clubId,
        apiMap,
        storedRoster,
        Times.t2
      )
    } yield assertTrue(
      result.resolvedIds.contains(pid2),
      result.changes.size == 1,
      result.changes.head.changes ==
        Chunk(UsernameChange(Times.t2, Username("charlie-old"), Username("charlie-new"))),
      result.updatedPlayers.nonEmpty
    )
  }

  // #254 step 5b: a member holding no name is absent from `membersByUsername`, which is keyed by held names, though its
  // row still stores the name it lost. Listed under that very name, it must be written back, not found unchanged.
  private def testMemberHoldingNoNameListedUnderItsLastName =
    test("a member holding no name, listed under the name its row stores, is updated to hold it") {
      val player = Player(pid2, Times.t0, Username("erin"), Active, None, Times.t0)
      val mem    = ClubMember.joined(clubId = clubId, playerId = pid2, since = Times.t0)
      val storedRoster = StoredRoster(
        membersByPlayerId = Map(pid2 -> MemberState(player, mem)),
        membersByUsername = Map.empty,
        unlistedByPlayerId = Map.empty,
        lastObservedAt = None,
        slugs = Set.empty,
        knownPlayersByUsername = Map.empty
      )
      val apiMap    = Map(Username("erin") -> Times.t0.getEpochSecond)
      val responses = Map("erin" -> apiPlayerJson(PlayerId.unwrap(pid2), "erin"))

      for {
        client <- fakeChessComClient(responses)
        result <- MembershipClassify.classifyApiMembers(
          client,
          clubId,
          apiMap,
          storedRoster,
          Times.t2
        )
      } yield assertTrue(
        result.resolvedIds.contains(pid2),
        result.updatedPlayers.map(p => (p.playerId, p.username)) == Chunk((pid2, Username("erin"))),
        result.changes.forall(_.changes.isEmpty)
      )
    }

  private def testNewPlayerNotInDb = test("new player — not in DB") {
    val apiMap    = Map(Username("diana") -> Times.t0.getEpochSecond)
    val responses = Map("diana" -> apiPlayerJson(103, "diana"))

    for {
      _      <- seedDb()
      client <- fakeChessComClient(responses)
      result <- MembershipClassify.classifyApiMembers(
        client,
        clubId,
        apiMap,
        emptyStoredRoster,
        Times.t2
      )
    } yield {
      val change = result.changes.head.changes.head
      assertTrue(
        result.resolvedIds.contains(pid3),
        result.changes.size == 1,
        change.isInstanceOf[NewMember],
        change.timestamp == Times.t0, // API join time, not reconciliation time
        result.newPlayers.nonEmpty,
        result.newMemberships.nonEmpty
      )
    }
  }

  private def testExistingPlayerJoinsClub = test("existing player joins club") {
    val player4   = Player(pid4, Times.t0, Username("eve"), Active, None, Times.t0)
    val apiMap    = Map(Username("eve") -> Times.t1.getEpochSecond)
    val responses = Map("eve" -> apiPlayerJson(104, "eve"))

    for {
      _      <- seedDb(players = List(player4))
      client <- fakeChessComClient(responses)
      result <- MembershipClassify.classifyApiMembers(
        client,
        clubId,
        apiMap,
        emptyStoredRoster,
        Times.t2
      )
    } yield {
      val change = result.changes.head.changes.head
      assertTrue(
        result.resolvedIds.contains(pid4),
        result.changes.size == 1,
        change.isInstanceOf[JoinedClub],
        change.timestamp == Times.t1, // API join time, not reconciliation time
        result.newMemberships.nonEmpty
      )
    }
  }

  // #254 step 5b: the same as a member holding no name, for a player outside the club, whose held name comes from
  // `player_name` rather than the roster matching.
  private def testExistingPlayerHoldingNoNameJoinsClub =
    test("existing player holding no name joins under the name its row stores, and is updated to hold it") {
      val nameless  = Player(pid4, Times.t0, Username("gail"), Active, None, Times.t0)
      val taker     = Player(pid3, Times.t0, Username("gail"), Active, None, Times.t0)
      val apiMap    = Map(Username("gail") -> Times.t1.getEpochSecond)
      val responses = Map("gail" -> apiPlayerJson(104, "gail"))

      for {
        _      <- seedDb(players = List(nameless))
        _      <- Player.insertIfNew(taker)
        client <- fakeChessComClient(responses)
        result <- MembershipClassify.classifyApiMembers(
          client,
          clubId,
          apiMap,
          emptyStoredRoster,
          Times.t2
        )
      } yield assertTrue(
        result.updatedPlayers.map(p => (p.playerId, p.username)) == Chunk((pid4, Username("gail"))),
        result.changes.flatMap(_.changes) == Chunk(JoinedClub(Times.t1, None)),
        result.newMemberships.map(_.playerId) == Chunk(pid4)
      )
    }

  private def testUsernameChangeAndStatusChange = test("username change + status change") {
    val player = Player(pid5, Times.t0, Username("frank-old"), Active, None, Times.t0)
    val mem    = ClubMember.joined(clubId = clubId, playerId = pid5, since = Times.t0)
    val storedRoster = StoredRoster(
      membersByPlayerId = Map(pid5 -> MemberState(player, mem)),
      membersByUsername = Map(Username("frank-old") -> MemberState(player, mem)),
      unlistedByPlayerId = Map.empty,
      lastObservedAt = None,
      slugs = Set.empty,
      knownPlayersByUsername = Map.empty
    )
    val apiMap    = Map(Username("frank-new") -> Times.t0.getEpochSecond)
    val responses = Map("frank-new" -> apiPlayerJson(playerId = 105, username = "frank-new", status = "closed"))

    for {
      client <- fakeChessComClient(responses)
      result <- MembershipClassify.classifyApiMembers(
        client,
        clubId,
        apiMap,
        storedRoster,
        Times.t2
      )
    } yield assertTrue(
      result.resolvedIds.contains(pid5),
      result.changes.size == 1,
      result.changes.head.changes.exists(_.isInstanceOf[UsernameChange]),
      result.changes.head.changes.exists(_.isInstanceOf[StatusChange])
    )
  }

  // --- A name a former member holds is read (#614) ---

  private val formerNick = activePlayer(pid3, "nick")
  private val nickEnded  = endedRow(playerId = pid3, since = Times.t0, until = Times.t1)

  // bob dropped "bob" for "nick", the name the former member still holds for us, and is listed under it.
  private def testANameAFormerMemberHoldsGoesToTheMemberWhoTookIt =
    test("a name a former member holds, listed for the member who took it, goes to that member") {
      for {
        client <- fakeChessComClient(Map(profileOf(pid1, "nick")))
        result <- MembershipClassify.classifyApiMembers(
          client,
          clubId,
          Map(Username("nick") -> Times.t0.getEpochSecond),
          storedRosterOfBob(List(formerNick)).copy(unlistedByPlayerId = Map(pid3 -> List(nickEnded))),
          Times.t2
        )
      } yield assertTrue(
        result.resolvedIds == Set(pid1),
        result.newMemberships.isEmpty,
        result.updatedPlayers.map(player => (player.playerId, player.username)) == Chunk((pid1, Username("nick")))
      )
    }

  private def testANameAFormerMemberHoldsRecordsTheNewcomerWhoTookIt =
    test("a name a former member holds, listed for a newcomer who took it, records the newcomer") {
      val storedRoster = emptyStoredRoster.copy(
        unlistedByPlayerId = Map(pid3 -> List(nickEnded)),
        knownPlayersByUsername = Map(formerNick.username -> formerNick)
      )
      for {
        _      <- seedDb(players = List(formerNick), members = List(nickEnded))
        client <- fakeChessComClient(Map(profileOf(pid5, "nick")))
        result <- MembershipClassify.classifyApiMembers(
          client,
          clubId,
          Map(Username("nick") -> Times.t2.getEpochSecond),
          storedRoster,
          Times.t3
        )
      } yield assertTrue(
        result.resolvedIds == Set(pid5),
        result.newPlayers.map(_.playerId) == Chunk(pid5),
        result.newMemberships ==
          Chunk(ClubMember.listed(clubId, pid5, since = Times.t2, seenAt = Times.t3, previousRosterOption = None))
      )
    }

  private def testAFormerMembersUnknownNameIsLeftUnread =
    test("a former member's name Chess.com does not know is left unread") {
      (seedDb() *> classifyNewName("nick", List(formerNick), Map.empty)).map { result =>
        assertTrue(leftUnread(result, "nick", Some(pid3)))
      }
    }

  // --- A new name the run could not read (ADR 0036) ---

  private val listedBob = activePlayer(pid1, "bob")

  /** What a reconcile holds for a club whose only member is [[listedBob]], and `known` besides. */
  private def storedRosterOfBob(known: List[Player]) = {
    val state = MemberState(listedBob, openRow(pid1))
    emptyStoredRoster.copy(
      membersByPlayerId = Map(pid1 -> state),
      membersByUsername = Map(listedBob.username -> state),
      knownPlayersByUsername = (listedBob :: known).map(player => player.username -> player).toMap
    )
  }

  /** Classifies a roster listing [[listedBob]] and `name`, joined at t1, which no listed member holds, with Chess.com
    * answering the profiles of `profileFailures` with their responses and every other as not found.
    */
  private def classifyNewName(name: String, known: List[Player], profileFailures: Map[String, Response]) =
    for {
      client <- fakeChessComClient(responses = Map.empty, profileFailures = profileFailures)
      result <- MembershipClassify.classifyApiMembers(
        client,
        clubId,
        Map(listedBob.username -> Times.t0.getEpochSecond, Username(name) -> Times.t1.getEpochSecond),
        storedRosterOfBob(known),
        Times.t2
      )
    } yield result

  /** Whether `result` classified bob alone, leaving the one entry it could not read, `name`, which may be
    * `candidateOption`.
    */
  private def leftUnread(result: MembershipClassify.PhaseBResult, name: String, candidateOption: Option[PlayerId]) =
    result.unread.map(entry => (entry.username, entry.joinedAt, entry.candidateOption)) ==
      Chunk((Username(name), Times.t1, candidateOption)) &&
      result.resolvedIds == Set(pid1) &&
      (result.changes ++ result.newPlayers ++ result.newMemberships ++ result.updatedPlayers).isEmpty

  /** Classifies a roster listing [[listedBob]] alone, joined at `join`, with his profile answering 500. */
  private def classifyBobAt(join: Instant) =
    for {
      client <- fakeChessComClient(responses = Map.empty, profileFailures = Map("bob" -> serverError))
      result <- MembershipClassify.classifyApiMembers(
        client,
        clubId,
        Map(listedBob.username -> join.getEpochSecond),
        storedRosterOfBob(Nil),
        Times.t2
      )
    } yield result

  // bob's open row starts at t0: a read would answer 500 and leave him unread.
  private def testANameWeHoldAtItsMembershipsStartIsNotRead =
    test("a member listed under the name we hold at their membership's start is placed without a read") {
      classifyBobAt(Times.t0).map { result =>
        assertTrue(result.resolvedIds == Set(pid1), result.unread.isEmpty, result.changes.isEmpty)
      }
    }

  // A join at t1 would end bob's row, as it would list whoever took his name, so only his profile can place it.
  private def testANameWeHoldAtALaterJoinIsLeftUnreadIfItCannotBeRead =
    test("a member listed under the name we hold at a later join is left unread, held by them, if it cannot be read") {
      classifyBobAt(Times.t1).map { result =>
        assertTrue(
          result.unread.map(entry => (entry.username, entry.joinedAt, entry.candidateOption)) ==
            Chunk((listedBob.username, Times.t1, Some(pid1))),
          result.resolvedIds.isEmpty,
          (result.changes ++ result.newMemberships ++ result.closedMemberships).isEmpty
        )
      }
    }

  // carol's ended row runs to t2, so her join at t1 ends it; her profile places it, whatever else is unread.
  private def testAFormerMemberBesideAnUnreadNameIsPlaced =
    test("a former member listed again beside a name the run could not read is placed") {
      val carol = activePlayer(pid3, "carol")
      val ended = endedRow(playerId = pid3, since = Times.t0, until = Times.t2)
      for {
        _      <- seedDb(players = List(carol))
        client <- fakeChessComClient(Map(profileOf(pid3, "carol")), profileFailures = Map("newbie" -> serverError))
        result <- MembershipClassify.classifyApiMembers(
          client,
          clubId,
          Map(
            listedBob.username -> Times.t0.getEpochSecond,
            carol.username     -> Times.t1.getEpochSecond,
            Username("newbie") -> Times.t1.getEpochSecond
          ),
          storedRosterOfBob(List(carol)).copy(unlistedByPlayerId = Map(pid3 -> List(ended))),
          Times.t2
        )
      } yield assertTrue(
        result.resolvedIds == Set(pid1, pid3),
        result.newMemberships.map(withoutStartWindow) ==
          Chunk(ClubMember.joined(clubId = clubId, playerId = pid3, since = Times.t1))
      )
    }

  private def testANewNameAnswering500IsLeftUnread =
    test("a new name whose profile answers 500 is left unread, and the rest of the roster is classified") {
      (seedDb() *> classifyNewName("newbie", Nil, Map("newbie" -> serverError))).map { result =>
        assertTrue(leftUnread(result, "newbie", None), result.unread.forall(_.reason.contains("HTTP 500")))
      }
    }

  private def testANewNameWithAnUnreportedNotFoundIsLeftUnread =
    test("a new name whose profile 404s without Chess.com reporting it is left unread") {
      (seedDb() *> classifyNewName("newbie", Nil, Map("newbie" -> unreportedNotFound))).map { result =>
        assertTrue(leftUnread(result, "newbie", None), result.unread.forall(_.reason.contains("HTTP 404")))
      }
    }

  // The roster was built before the player renamed, and nothing shows the new name yet.
  private def testANewNameNotFoundIsLeftUnread =
    test("a new name Chess.com reports not found, with no rename found, is left unread rather than failing the run") {
      (seedDb() *> classifyNewName("kev", Nil, Map.empty)).map { result =>
        assertTrue(
          leftUnread(result, "kev", None),
          result.unread.map(_.reason) ==
            Chunk("Chess.com reports no account under this name, and no rename was found")
        )
      }
    }

  // gus-old reports 404; we hold that gus took gus-new, whose profile answers 500, so the resolution cannot tell.
  private def testANewNameWhoseRenameCannotTellIsLeftUnread =
    test("a new name whose rename resolution cannot tell is left unread") {
      val gus = activePlayer(pid4, "gus-old")
      for {
        _ <- seedDb(players = List(gus))
        _ <- Player.writeBatch(
          inserted = Nil,
          updated = List(gus.copy(username = Username("gus-new"), since = Times.t1))
        )
        result <- classifyNewName("gus-old", Nil, Map("gus-new" -> serverError))
      } yield assertTrue(leftUnread(result, "gus-old", None), result.unread.forall(_.reason.contains("gus-new")))
    }

  private def testAClosedAccountListedAgainIsLeftUnreadHeldByItsPlayer =
    test("a closed account listed again whose profile cannot be read is left unread, held by the player we know") {
      val lena = Player(pid3, Times.t0, Username("lena"), Closed, None, Times.t0)
      (seedDb() *> classifyNewName("lena", List(lena), Map("lena" -> serverError))).map { result =>
        assertTrue(leftUnread(result, "lena", Some(pid3)))
      }
    }

  // ==========================================================================
  // Suite H: classifyDisappeared (fake HTTP)
  // ==========================================================================

  private def suiteClassifyDisappeared = suite("classifyDisappeared")(
    testActivePlayerLeftClub,
    testClosedAccountListingTheClubIsHidden,
    testClosedAccountNotListingTheClubLeftFirst,
    testClosedAccountWithoutAListIsHidden,
    testAClosureAnotherJobSawIsCheckedToo,
    testMatchRefFallbackRenamedStillInClub,
    testMatchRefFallbackRenamedLeftClub,
    testMatchRefFallbackRenamedClosed,
    testMatchRefFallbackRenamedReopened,
    testApi404Unresolvable,
    testDifferentPlayerIdUnresolvable,
    testAllResolvedEmptyResults,
    testAnUnreadableProfileLeavesTheMemberUnchecked,
    testAnUnreportedNotFoundLeavesTheMemberUnchecked,
    testARenameThatCannotTellLeavesTheMemberUnchecked,
    testAnUnreadableBoardLeavesTheMemberUnchecked,
    testAnUncheckedHiddenMemberKeepsItsRow,
    testAMemberUncheckedTwiceKeepsTheFirstDate,
    testAMemberWhoseRenameIsNotFoundStaysWhileANameIsUnread,
    testAMemberWhoseOwnNameIsUnreadIsUncheckedWithoutARead
  )

  private def testActivePlayerLeftClub = test("active player left club → LeftClub with now timestamp") {
    val player = Player(pid0, Times.t0, Username("alice"), Active, None, Times.t0)
    val mem    = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0)
    val storedRoster = StoredRoster(
      membersByPlayerId = Map(pid0 -> MemberState(player, mem)),
      membersByUsername = Map(Username("alice") -> MemberState(player, mem)),
      unlistedByPlayerId = Map.empty,
      lastObservedAt = None,
      slugs = Set.empty,
      knownPlayersByUsername = Map.empty
    )
    val responses = Map("alice" -> apiPlayerJson(100, "alice"))

    for {
      client <- fakeChessComClient(responses)
      result <- MembershipClassify.classifyDisappeared(
        client = client,
        storedRoster = storedRoster,
        phaseB = nothingListed,
        apiMap = Map.empty,
        now = Times.t2
      )
    } yield {
      val change = result.changes.head.changes.head
      assertTrue(
        result.changes.size == 1,
        change.isInstanceOf[LeftClub],
        change.timestamp == Times.t2, // detection time — no authoritative departure time
        result.closedMemberships.nonEmpty,
        result.closedMemberships.head.until.contains(Times.t2)
      )
    }
  }

  /** Classifies bob, a member this roster no longer lists, whose account closed after a last visit at t1 and whose club
    * list is `clubsOption`, if Chess.com has one. `storedStatus` is the status we held for him.
    */
  private def classifyClosedBob(storedStatus: PlayerStatusCategory, clubsOption: Option[String]) = {
    val bob = Player(pid1, Times.t0, Username("bob"), storedStatus, None, Times.t0)
    val row = ClubMember.joined(clubId = clubId, playerId = pid1, since = Times.t0)
    val storedRoster = StoredRoster(
      membersByPlayerId = Map(pid1 -> MemberState(bob, row)),
      membersByUsername = Map(Username("bob") -> MemberState(bob, row)),
      unlistedByPlayerId = Map.empty,
      lastObservedAt = None,
      slugs = Set(club.slug),
      knownPlayersByUsername = Map.empty
    )
    val profile = apiPlayerJson(
      playerId = 101,
      username = "bob",
      status = "closed",
      lastOnline = Some(Times.t1.getEpochSecond)
    )
    for {
      _ <- seedDb(players = List(bob), members = List(row))
      client <- fakeChessComClient(
        responses = Map("bob" -> profile),
        clubsResponses = clubsOption.map("bob" -> _).toMap
      )
      result <- MembershipClassify.classifyDisappeared(
        client,
        storedRoster,
        phaseB = nothingListed,
        apiMap = Map.empty,
        Times.t2
      )
    } yield (row, result)
  }

  private val keptClubs =
    connectZIO(sql"SELECT COUNT(*)::INT FROM player_club_list_entry WHERE player_id = $pid1".query[Int].run().head)

  private def testClosedAccountListingTheClubIsHidden =
    test("a member whose closed account still lists the club is hidden since its last visit, not ended") {
      for {
        (row, result) <- classifyClosedBob(Active, Some(clubListJson("test-club" -> Times.t0)))
        kept          <- keptClubs
      } yield assertTrue(
        result.changes.flatMap(_.changes) == Chunk(AccountClosed(Times.t1, Closed)),
        result.updatedPlayers.map(_.status) == Chunk(Closed),
        result.hiddenMemberships == Chunk(row.hidden(Times.t1)),
        result.closedMemberships.isEmpty,
        kept == 1
      )
    }

  private def testClosedAccountNotListingTheClubLeftFirst =
    test("a member whose closed account's list leaves the club out had left, and ends at this roster") {
      classifyClosedBob(Active, Some(clubListJson("other-club" -> Times.t0))).map { (row, result) =>
        assertTrue(
          result.changes.flatMap(_.changes) ==
            Chunk(StatusChange(Times.t2, Active, Closed), LeftClub(Times.t2)),
          result.closedMemberships == Chunk(row.copy(lastSeen = Some(Times.t0), until = Some(Times.t2))),
          result.hiddenMemberships.isEmpty
        )
      }
    }

  /** An absence from the roster is not a leave (docs/chess-com-api.md, closed accounts). */
  private def testClosedAccountWithoutAListIsHidden =
    test("a member whose closed account has no club list to be had, or none readable, stays a member, hidden") {
      for {
        (row, absent)   <- classifyClosedBob(Active, None)
        (_, unreadable) <- classifyClosedBob(Active, Some("{}"))
      } yield assertTrue(
        absent.hiddenMemberships == Chunk(row.hidden(Times.t1)),
        unreadable.hiddenMemberships == Chunk(row.hidden(Times.t1)),
        (absent.closedMemberships ++ unreadable.closedMemberships).isEmpty
      )
    }

  private def testAClosureAnotherJobSawIsCheckedToo =
    test("a member whose closure another job recorded is checked against its club list like any other") {
      classifyClosedBob(Closed, Some(clubListJson("test-club" -> Times.t0))).map { (row, result) =>
        assertTrue(
          result.changes.flatMap(_.changes) == Chunk(AccountClosed(Times.t1, Closed)),
          result.updatedPlayers.isEmpty,
          result.hiddenMemberships == Chunk(row.hidden(Times.t1))
        )
      }
    }

  private val matchRefId = ClubMatchId(999000L)

  /** Runs classifyDisappeared for a player whose old username 404s and resolves via match-ref to "ed-new", with
    * `profile` and `clubLists` as Chess.com's answers under that name. Caller controls apiMap to simulate "still in
    * club under new name" vs "actually left".
    */
  private def runMatchRefFallbackRenamed(
    apiMap: Map[Username, Long],
    storedStatus: PlayerStatusCategory,
    profile: String,
    clubLists: Map[String, String],
    profileFailures: Map[String, Response],
    board: String
  ) = {
    val player = Player(pid5, Times.t0, Username("ed-old"), storedStatus, None, Times.t0)
    val mem    = ClubMember.joined(clubId = clubId, playerId = pid5, since = Times.t0)
    val ref    = PlayerMatchRef(playerId = pid5, matchId = matchRefId, isLive = false, isTeam1 = true, boardIdx = 1)
    val storedRoster = StoredRoster(
      membersByPlayerId = Map(pid5 -> MemberState(player, mem)),
      membersByUsername = Map(Username("ed-old") -> MemberState(player, mem)),
      unlistedByPlayerId = Map.empty,
      lastObservedAt = None,
      slugs = Set(club.slug),
      knownPlayersByUsername = Map.empty
    )
    val responses = Map("ed-new" -> profile)
    // The rename search reads /pub/match/{id}/{board} and takes the name on it that answers for the player's id.
    val boardResponses = Map((matchRefId.value.toString, "1") -> board)

    for {
      _ <- seedDb(players = List(player), members = List(mem), matchRefs = List(ref))
      client <- fakeChessComClient(
        responses = responses,
        failures = Set("ed-old"),
        clubsResponses = clubLists,
        boardResponses = boardResponses,
        profileFailures = profileFailures
      )
      result <- MembershipClassify.classifyDisappeared(
        client = client,
        storedRoster = storedRoster,
        phaseB = nothingListed,
        apiMap = apiMap,
        now = Times.t2
      )
    } yield result
  }

  /** Board 1 of the match at [[matchRefId]], with `name` against `opponent`. */
  private def boardShowing(name: String) =
    apiMatchBoardJson(matchId = matchRefId.value, board = 1, team1Username = name, team2Username = "opponent")

  private val edNewProfile = apiPlayerJson(playerId = 105, username = "ed-new")

  private def testMatchRefFallbackRenamedStillInClub =
    test("matchRefFallback: renamed player still in club → no LeftClub, membership not closed, listed after all") {
      runMatchRefFallbackRenamed(
        apiMap = Map(Username("ed-new") -> Times.t0.getEpochSecond),
        storedStatus = Active,
        profile = edNewProfile,
        clubLists = Map.empty,
        profileFailures = Map.empty,
        board = boardShowing("ed-new")
      ).map { result =>
        val changes = result.changes.head.changes
        assertTrue(
          result.changes.size == 1,
          changes.exists(_.isInstanceOf[UsernameChange]),
          !changes.exists(_.isInstanceOf[LeftClub]),
          result.updatedPlayers.head.username == Username("ed-new"),
          result.closedMemberships.isEmpty,
          result.listed == Map(Username("ed-new") -> pid5)
        )
      }
    }

  private def testMatchRefFallbackRenamedLeftClub =
    test("matchRefFallback: renamed player no longer in club → LeftClub and membership closed") {
      runMatchRefFallbackRenamed(
        apiMap = Map.empty,
        storedStatus = Active,
        profile = edNewProfile,
        clubLists = Map.empty,
        profileFailures = Map.empty,
        board = boardShowing("ed-new")
      ).map { result =>
        val changes = result.changes.head.changes
        assertTrue(
          result.changes.size == 1,
          changes.exists(_.isInstanceOf[UsernameChange]),
          changes.exists(_.isInstanceOf[LeftClub]),
          result.updatedPlayers.head.username == Username("ed-new"),
          result.closedMemberships.nonEmpty,
          result.closedMemberships.head.until.contains(Times.t2),
          result.listed.isEmpty
        )
      }
    }

  /** Its list is fetched under the name the match led to, which its profile has just answered to. */
  private def testMatchRefFallbackRenamedClosed =
    test("matchRefFallback: renamed member whose closed account lists the club → hidden since its last visit") {
      val closed = apiPlayerJson(
        playerId = 105,
        username = "ed-new",
        status = "closed",
        lastOnline = Some(Times.t1.getEpochSecond)
      )
      runMatchRefFallbackRenamed(
        apiMap = Map.empty,
        storedStatus = Active,
        profile = closed,
        clubLists = Map("ed-new" -> clubListJson("test-club" -> Times.t0)),
        profileFailures = Map.empty,
        board = boardShowing("ed-new")
      ).map { result =>
        assertTrue(
          result.changes.flatMap(_.changes).toSet ==
            Set(UsernameChange(Times.t2, Username("ed-old"), Username("ed-new")), AccountClosed(Times.t1, Closed)),
          result.hiddenMemberships.map(_.lastSeen) == Chunk(Some(Times.t1)),
          result.closedMemberships.isEmpty
        )
      }
    }

  private def testMatchRefFallbackRenamedReopened =
    test("matchRefFallback: renamed member whose closed account reopened, still in club → StatusChange, row kept") {
      runMatchRefFallbackRenamed(
        apiMap = Map(Username("ed-new") -> Times.t0.getEpochSecond),
        storedStatus = Closed,
        profile = edNewProfile,
        clubLists = Map.empty,
        profileFailures = Map.empty,
        board = boardShowing("ed-new")
      ).map { result =>
        assertTrue(
          result.changes.flatMap(_.changes).toSet ==
            Set(
              UsernameChange(Times.t2, Username("ed-old"), Username("ed-new")),
              StatusChange(Times.t2, Closed, Active)
            ),
          result.closedMemberships.isEmpty,
          result.hiddenMemberships.isEmpty
        )
      }
    }

  private def testApi404Unresolvable = test("API 404 → Unresolvable") {
    val player = Player(pid2, Times.t0, Username("charlie"), Active, None, Times.t0)
    val mem    = ClubMember.joined(clubId = clubId, playerId = pid2, since = Times.t0)
    val storedRoster = StoredRoster(
      membersByPlayerId = Map(pid2 -> MemberState(player, mem)),
      membersByUsername = Map(Username("charlie") -> MemberState(player, mem)),
      unlistedByPlayerId = Map.empty,
      lastObservedAt = None,
      slugs = Set.empty,
      knownPlayersByUsername = Map.empty
    )

    for {
      client <- fakeChessComClient(responses = Map.empty, failures = Set("charlie"))
      result <- MembershipClassify.classifyDisappeared(
        client = client,
        storedRoster = storedRoster,
        phaseB = nothingListed,
        apiMap = Map.empty,
        now = Times.t2
      )
    } yield assertTrue(
      result.changes.size == 1,
      result.changes.head.changes.exists(_.isInstanceOf[Unresolvable]),
      result.closedMemberships.nonEmpty
    )
  }

  private def testDifferentPlayerIdUnresolvable = test("different player ID at same username → Unresolvable") {
    val player = Player(pid3, Times.t0, Username("diana"), Active, None, Times.t0)
    val mem    = ClubMember.joined(clubId = clubId, playerId = pid3, since = Times.t0)
    val storedRoster = StoredRoster(
      membersByPlayerId = Map(pid3 -> MemberState(player, mem)),
      membersByUsername = Map(Username("diana") -> MemberState(player, mem)),
      unlistedByPlayerId = Map.empty,
      lastObservedAt = None,
      slugs = Set.empty,
      knownPlayersByUsername = Map.empty
    )
    val responses = Map("diana" -> apiPlayerJson(999, "diana"))

    for {
      client <- fakeChessComClient(responses)
      result <- MembershipClassify.classifyDisappeared(
        client = client,
        storedRoster = storedRoster,
        phaseB = nothingListed,
        apiMap = Map.empty,
        now = Times.t2
      )
    } yield assertTrue(
      result.changes.size == 1,
      result.changes.head.changes.exists(_.isInstanceOf[Unresolvable]),
      result.closedMemberships.nonEmpty
    )
  }

  private def testAllResolvedEmptyResults = test("all resolved → empty results") {
    val player = Player(pid0, Times.t0, Username("alice"), Active, None, Times.t0)
    val mem    = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0)
    val storedRoster = StoredRoster(
      membersByPlayerId = Map(pid0 -> MemberState(player, mem)),
      membersByUsername = Map(Username("alice") -> MemberState(player, mem)),
      unlistedByPlayerId = Map.empty,
      lastObservedAt = None,
      slugs = Set.empty,
      knownPlayersByUsername = Map.empty
    )

    for {
      client <- fakeChessComClient(Map.empty)
      result <- MembershipClassify.classifyDisappeared(
        client = client,
        storedRoster = storedRoster,
        phaseB = nothingListed.copy(resolvedIds = Set(pid0)),
        apiMap = Map.empty,
        now = Times.t2
      )
    } yield assertTrue(
      result.changes.isEmpty,
      result.updatedPlayers.isEmpty,
      result.closedMemberships.isEmpty
    )
  }

  // --- A member the run could not check (ADR 0036) ---

  private val rosterBefore = Times.t1

  /** `row` as alice's, whom the roster after one at [[rosterBefore]] leaves out, with Chess.com answering her profile
    * with `profile`.
    */
  private def classifyAliceGone(row: ClubMember, profile: Response) =
    for {
      _      <- seedDb(players = List(listedAlice), members = List(row))
      client <- fakeChessComClient(responses = Map.empty, profileFailures = Map("alice" -> profile))
      result <- MembershipClassify.classifyDisappeared(
        client = client,
        storedRoster = storedRosterOfAlice(List(row), Some(rosterBefore)),
        phaseB = nothingListed,
        apiMap = Map.empty,
        now = Times.t2
      )
    } yield result

  private def uncheckedIn(result: MembershipClassify.PhaseCResult) =
    result.changes.flatMap(_.changes).collect { case unchecked: Unchecked => unchecked }

  private val serverError = Response.status(Status.InternalServerError)

  private def testAnUnreadableProfileLeavesTheMemberUnchecked =
    test("a disappeared member whose profile answers 500 stays a member, last listed at the previous roster") {
      classifyAliceGone(openRow(pid0), serverError).map { result =>
        assertTrue(
          result.changes.flatMap(_.changes) == uncheckedIn(result),
          uncheckedIn(result).map(unchecked => (unchecked.ts, unchecked.lastSeen)) == Chunk((Times.t2, rosterBefore)),
          uncheckedIn(result).forall(_.reason.contains("HTTP 500")),
          result.uncheckedMemberships == Chunk(openRow(pid0).copy(lastListed = Some(rosterBefore))),
          (result.closedMemberships ++ result.hiddenMemberships).isEmpty
        )
      }
    }

  private def testAnUnreportedNotFoundLeavesTheMemberUnchecked =
    test("a disappeared member whose profile 404s without Chess.com reporting it is unchecked, not unresolvable") {
      classifyAliceGone(openRow(pid0), unreportedNotFound).map { result =>
        assertTrue(
          result.changes.flatMap(_.changes) == uncheckedIn(result),
          uncheckedIn(result).map(unchecked => (unchecked.ts, unchecked.lastSeen)) == Chunk((Times.t2, rosterBefore)),
          uncheckedIn(result).forall(_.reason.contains("HTTP 404")),
          result.uncheckedMemberships == Chunk(openRow(pid0).copy(lastListed = Some(rosterBefore))),
          (result.closedMemberships ++ result.hiddenMemberships).isEmpty
        )
      }
    }

  // ed-old reports 404, the board leads to ed-new, and ed-new's profile answers 500: nothing says whether he left.
  private def testARenameThatCannotTellLeavesTheMemberUnchecked =
    test("a rename resolution that cannot tell leaves the member unchecked rather than failing the run") {
      runMatchRefFallbackRenamed(
        apiMap = Map.empty,
        storedStatus = Active,
        profile = edNewProfile,
        clubLists = Map.empty,
        profileFailures = Map("ed-new" -> serverError),
        board = boardShowing("ed-new")
      ).map { result =>
        val row = ClubMember.joined(clubId = clubId, playerId = pid5, since = Times.t0)
        assertTrue(
          uncheckedIn(result).map(_.lastSeen) == Chunk(Times.t0),
          result.changes.flatMap(_.changes).size == 1,
          result.uncheckedMemberships == Chunk(row.copy(lastListed = Some(Times.t0))),
          result.updatedPlayers.isEmpty,
          result.closedMemberships.isEmpty
        )
      }
    }

  // ed-old reports 404, and the board that would name him says so little that it does not decode.
  private def testAnUnreadableBoardLeavesTheMemberUnchecked =
    test("a member the roster dropped whose board cannot be read stays a member, unchecked") {
      runMatchRefFallbackRenamed(
        apiMap = Map.empty,
        storedStatus = Active,
        profile = edNewProfile,
        clubLists = Map.empty,
        profileFailures = Map.empty,
        board = "{}"
      ).map { result =>
        assertTrue(
          uncheckedIn(result).map(_.lastSeen) == Chunk(Times.t0),
          result.closedMemberships.isEmpty
        )
      }
    }

  private def testAnUncheckedHiddenMemberKeepsItsRow =
    test(
      "a hidden member the roster should list but the run cannot check keeps the row, which holds the date already"
    ) {
      val lastSeen = Times.t0.plusSeconds(60)
      classifyAliceGone(openRow(pid0).hidden(lastSeen), serverError).map { result =>
        assertTrue(
          uncheckedIn(result).map(_.lastSeen) == Chunk(lastSeen),
          (result.uncheckedMemberships ++ result.closedMemberships ++ result.hiddenMemberships).isEmpty
        )
      }
    }

  private def testAMemberUncheckedTwiceKeepsTheFirstDate =
    test("a member unchecked on two runs keeps the first run's date") {
      val firstLastListed = Times.t0.plusSeconds(60)
      classifyAliceGone(openRow(pid0).copy(lastListed = Some(firstLastListed)), serverError).map { result =>
        assertTrue(
          uncheckedIn(result).map(_.lastSeen) == Chunk(firstLastListed),
          (result.uncheckedMemberships ++ result.closedMemberships).isEmpty
        )
      }
    }

  // alice's held name reports 404 and no rename turns up, but the roster lists alice2, which could not be read.
  private def testAMemberWhoseRenameIsNotFoundStaysWhileANameIsUnread =
    test(
      "a disappeared member whose rename is not found stays unchecked while the roster lists a name the run " +
        "could not read"
    ) {
      for {
        _      <- seedDb(players = List(listedAlice), members = List(openRow(pid0)))
        client <- fakeChessComClient(responses = Map.empty, failures = Set("alice"))
        result <- MembershipClassify.classifyDisappeared(
          client = client,
          storedRoster = storedRosterOfAlice(List(openRow(pid0)), Some(rosterBefore)),
          phaseB = nothingListed.copy(unread = Chunk(UnreadEntry(Username("alice2"), Times.t0, None, "HTTP 500"))),
          apiMap = Map(Username("alice2") -> Times.t0.getEpochSecond),
          now = Times.t2
        )
      } yield assertTrue(
        result.changes.flatMap(_.changes) == uncheckedIn(result),
        uncheckedIn(result).map(_.lastSeen) == Chunk(rosterBefore),
        uncheckedIn(result).forall(_.reason.contains("may be theirs")),
        result.uncheckedMemberships == Chunk(openRow(pid0).copy(lastListed = Some(rosterBefore))),
        result.closedMemberships.isEmpty
      )
    }

  // alice's profile answers for her here, so a read would make her a leaver while the roster lists her name.
  private def testAMemberWhoseOwnNameIsUnreadIsUncheckedWithoutARead =
    test("a member listed under the name we hold, which the run could not read, is unchecked without a second read") {
      for {
        _     <- seedDb(players = List(listedAlice), members = List(openRow(pid0)))
        reads <- Ref.make(0)
        routes = clubRoutesRunning(
          roster = List("alice" -> Times.t2),
          profiles = Map(profileOf(pid0, "alice")),
          clubLists = Map.empty,
          profileFailures = Map.empty,
          onRosterFetch = ZIO.unit,
          onProfileFetch = reads.update(_ + 1)
        )
        client <- TestChessComClientSupport.fakeClient(routes)
        result <- MembershipClassify.classifyDisappeared(
          client = client,
          storedRoster = storedRosterOfAlice(List(openRow(pid0)), Some(rosterBefore)),
          phaseB =
            nothingListed.copy(unread = Chunk(UnreadEntry(listedAlice.username, Times.t2, Some(pid0), "HTTP 500"))),
          apiMap = Map(listedAlice.username -> Times.t2.getEpochSecond),
          now = Times.t3
        )
        readCount <- reads.get
      } yield assertTrue(
        readCount == 0,
        result.changes.flatMap(_.changes) == uncheckedIn(result),
        uncheckedIn(result).forall(_.reason.contains("could not tell whose it is")),
        result.uncheckedMemberships == Chunk(openRow(pid0).copy(lastListed = Some(rosterBefore))),
        result.closedMemberships.isEmpty
      )
    }

  // ==========================================================================
  // Suite I: reconcile (end-to-end)
  // ==========================================================================

  private def suiteReconcile = suite("reconcile (end-to-end)")(
    testDeltaReflectsNewJoinAcrossRuns,
    testAbortsWhenSlugAnswersAsAnotherClub,
    testALeaveEndsBetweenTwoRosters,
    testRejoinPersistsBothRows,
    testAFormerMemberListedAgainIsReadBeforeTheyRejoin,
    testAMemberListedOnlyUnderAFormerNameKeepsTheirName,
    testARecoveredNameAtAnotherJoinPlacesNoRejoin,
    testARecoveredNameOpensNoMembershipForAPlayerWithNoRows,
    testASittingMemberARecoveredNameMayBeIsHeldUnchecked,
    testARecoveredNameBeforeTheMembershipsStartReportsNoConflict,
    testARecoveredNameAtAnEndedMembershipsStartReopensIt,
    testAFormerMembersNameThatPassedReopensNoMembershipOfTheirs,
    testAMembersNameThatPassedToANewcomerRecordsTheNewcomer,
    testAnEarlierJoinUnderAHeldNameGoesToItsNewHolder,
    testJoinsADependencySawAreReportedNext,
    testARostersBeforeIsThePreviousReportsAfter,
    testEveryRosterGainAndLossIsNamed,
    testALeaveAnotherJobRecordedIsNamed,
    testAClosureAnotherJobRecordedIsNamed,
    testAnEndedRowOfAClosedAccountAnotherJobRecordedIsAClosure,
    testAReopeningAnotherJobRecordedIsNamed,
    testANewPlayerAnotherJobRecordedDatedBeforeTheReportIsAJoin,
    testWhatAnotherJobRecordedIsNamedOnce,
    testEveryMoveIsNamedWhicheverReconcileRecordedIt,
    testARenameAnotherJobRecordedIsNamed,
    testARenameIsNamedOnce,
    testARenameSavedElsewhereDuringARunIsNamedOnce,
    testAMemberRenamedThenGoneIsNamedForBoth,
    testAFormerMembersLaterRenameIsNotNamed,
    testWithoutAMarkNoOtherJobsRenameIsNamed,
    testAClosedAccountThatMovedNothingGetsNoLine,
    testAReconcileOverlappingAnotherBuildsOnItsSave,
    testARunThatCannotCompleteSavesNothing,
    testAHiddenMemberListedAgainReopens,
    testARowEndedAtAClosureReopens,
    testAHiddenMemberWhoRejoinedHadLeft,
    testAClosedAccountsListHidesItsEndedRow,
    testAClosedAccountsListOpensTheMembershipItShows,
    testAListKeptEarlierNamesItsRowByTheLatestName,
    testANameThatNoLongerAnswersIsReportedOnce,
    testAListOverlappingARecordedMembershipSettlesNothing,
    testAClosedAccountThatPlayedForTheClubIsAsked,
    testANameAnsweringForAnotherPlayerSettlesNothing,
    testAReactivatedAccountListedAgainReopens,
    testAReopeningAnotherJobSawIsAnAccountReopening,
    testAReactivatedAccountMissingFromTheRosterHasLeft,
    testAReactivatedAccountUnderANewNameReopens,
    testAnOlderRowsJoinLeavesTheRowsAlone,
    testAHiddenMemberListedAtAnOlderRowsJoinKeepsBothRows,
    testAJoinBetweenRowsLeavesTheLatestWhole,
    testAJoinInsideAnEndedRowRejoins,
    testAJoinAnEndedRowWasSeenAfterLeavesItAlone,
    testAnUnsettledJoinIsInNeitherEndOfTheRoster,
    testAnUnsettledJoinIsReportedUntilALaterJoinSettlesIt,
    testARenamedMemberAtAnOlderJoinIsReportedInThatRun,
    testARenamedMemberAtALaterJoinRejoinsInThatRun,
    testAnotherJobsReconcileWarnsOfAnUnsettledJoin,
    testAMembershipReconcileLogsAnUnsettledJoinOnce,
    testAClosedAccountListedAtAnOlderRowsJoin,
    testANameGivenUpIsReadForItsNewHolder,
    testOnlyAnUnsettledJoinNamesNoChange,
    testARefusedPlayerKeepsTheirRows,
    testARefusedPlayerStillSavesARenameAndStatus,
    testTwoEntriesReachingOnePlayerAreReadOnce,
    testARosterBeforeAJoinIsRefusedThenTheNextEndsIt,
    testAJoinListedAfterItsRosterIsNamedOnce,
    testANewRowRecordsTheReadsAroundItsStart,
    testAClubsFirstRosterGivesNoEarlierRead,
    testAJoinIsNamedAtTheReadAsStored,
    testALeaveBeforeTheListedJoinIsRecorded,
    testARejoinListedLaterEndsTheOldRowAtItsRoster,
    testAReopeningIsNamedThoughItsListedJoinIsToCome,
    testAnotherJobsReconcileWarnsOfARefusedPlayer,
    testAMembershipReconcileListsARefusedPlayerOnce,
    testARejoinReadsTheSameInBothReports,
    testARejoinADependencySawIsReportedAsARejoin,
    testAnUncheckedMemberStaysWhileTheRestSaves,
    testAnUncheckedMemberWhoLeftIsLastSeenBeforeIt,
    testAnUncheckedMemberWhoClosedIsHiddenBeforeIt,
    testAnUncheckedMemberListedAgainHoldsNothing,
    testAnUncheckedMemberListedAtAnEarlierJoinHoldsNothing,
    testAnUncheckedMemberWhoRejoinedEndsBeforeIt,
    testANewNameLeftUnreadWhileTheRestSaves,
    testANewNameLeftUnreadIsRecordedOnceRead,
    testAMemberUnderAnUnreadNameStaysUntilItIsRead,
    testAMemberTheRenameSearchFindsListedLetsGoOfTheDate,
    testAClosedAccountListedAgainUnreadKeepsItsRows,
    testAMemberWhoseNameMayHavePassedKeepsTheirRow
  )

  /** Chess.com for the test club: `roster` as its members with when each joined, and `profiles` as the players it
    * knows by name.
    */
  private def clubRoutes(roster: List[(String, Instant)], profiles: Map[String, String]): Routes[Any, Response] =
    clubRoutesListing(roster = roster, profiles = profiles, clubLists = Map.empty)

  /** [[clubRoutes]], with `clubLists` as the club lists of the players it knows by name. */
  private def clubRoutesListing(
    roster: List[(String, Instant)],
    profiles: Map[String, String],
    clubLists: Map[String, String]
  ): Routes[Any, Response] =
    clubRoutesRunning(
      roster = roster,
      profiles = profiles,
      clubLists = clubLists,
      profileFailures = Map.empty,
      onRosterFetch = ZIO.unit,
      onProfileFetch = ZIO.unit
    )

  /** [[clubRoutesListing]], answering the profiles of `profileFailures` with their responses, and running
    * `onRosterFetch` before it answers each fetch of the roster, and `onProfileFetch` before each of a player's profile.
    */
  private def clubRoutesRunning(
    roster: List[(String, Instant)],
    profiles: Map[String, String],
    clubLists: Map[String, String],
    profileFailures: Map[String, Response],
    onRosterFetch: UIO[Any],
    onProfileFetch: UIO[Any]
  ): Routes[Any, Response] = {
    val notFound = reportedNotFound
    Routes(
      Method.GET / "pub" / "club" / string("slug") / "members" -> handler { (_: String, _: Request) =>
        onRosterFetch.as(Response.json(apiClubMembersJson(roster.map((name, joined) => (name, joined.getEpochSecond)))))
      },
      Method.GET / "pub" / "club" / string("slug") -> handler { (slug: String, _: Request) =>
        Response.json(apiClubJson(ClubId.unwrap(clubId), slug))
      },
      Method.GET / "pub" / "player" / string("username") -> handler { (username: String, _: Request) =>
        onProfileFetch.as(
          profileFailures.get(username).orElse(profiles.get(username).map(Response.json(_))).getOrElse(notFound)
        )
      },
      Method.GET / "pub" / "player" / string("username") / "clubs" -> handler { (username: String, _: Request) =>
        clubLists.get(username).fold(notFound)(Response.json(_))
      }
    )
  }

  /** Another job's reconcile for [[RunTrigger.Dependency]], and for the others the one a plain report prints. */
  private def reconcileWith(routes: Routes[Any, Response], trigger: RunTrigger) =
    TestChessComClientSupport.fakeClient(routes).flatMap { client =>
      val slug = ClubSlug("test-club")
      val reconciled =
        if (trigger == RunTrigger.Dependency) {
          MembershipApp.reconcile(slug, None, jobRunIdOption = None)
        } else {
          MembershipApp.reconcileUnreported(
            clubSlug = slug,
            expectedClubIdOption = None,
            trigger = trigger,
            jobRunIdOption = None
          )
        }
      reconciled
        .provideSomeLayer[ProgressDisplay & PostgresClient](ZLayer.succeed(client))
    }

  // --- A member the run could not check, across runs (ADR 0036) ---

  // The roster that last listed alice, before the one a run could not check her against, and the one after that.
  private val aliceLastListed   = Times.t0.plusSeconds(3600)
  private val uncheckedObserved = Times.t0.plusSeconds(7200)

  /** alice's row as a run that could not check her left it, the club's roster coverage as that run moved it, and that
    * run as the last report.
    */
  private def seedAliceUnchecked =
    deleteRuns *>
      seedDb(
        players = List(activePlayer(pid0, "alice")),
        members = List(openRow(pid0).copy(lastListed = Some(aliceLastListed)))
      ) *> ClubRosterCoverage.observe(clubId, uncheckedObserved) *>
      completedRun(startedAt = uncheckedObserved, completedAt = uncheckedObserved.plusSeconds(60))

  /** alice's open row, the roster at [[aliceLastListed]] that listed her as the club's coverage, and that run as the
    * last report.
    */
  private def seedAliceListed =
    deleteRuns *>
      seedDb(players = List(activePlayer(pid0, "alice")), members = List(openRow(pid0))) *>
      ClubRosterCoverage.observe(clubId, aliceLastListed) *>
      completedRun(startedAt = aliceLastListed, completedAt = aliceLastListed.plusSeconds(60))

  private def testAnUncheckedMemberStaysWhileTheRestSaves =
    test("a disappeared member whose profile answers 500 stays a member while the rest of the roster saves") {
      val routes = clubRoutesRunning(
        roster = List("bob" -> Times.t1),
        profiles = Map(profileOf(pid1, "bob")),
        clubLists = Map.empty,
        profileFailures = Map("alice" -> serverError),
        onRosterFetch = ZIO.unit,
        onProfileFetch = ZIO.unit
      )
      for {
        _      <- seedAliceListed
        result <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
        now    <- Clock.instant
        count = rows.count(_.countedAt(now))
      } yield assertTrue(
        rows.toSet == Set(
          openRow(pid0).copy(lastListed = Some(aliceLastListed)),
          ClubMember.joined(clubId = clubId, playerId = pid1, since = Times.t1)
        ),
        result.changes.map(summary => (summary.playerId, summary.changes.map(_.getClass.getSimpleName).toList)).toSet ==
          Set((pid0, List("Unchecked")), (pid1, List("NewMember"))),
        count == 2
      )
    }

  private def testAnUncheckedMemberWhoLeftIsLastSeenBeforeIt =
    test(
      "an unchecked member seen active and still gone next run leaves, last seen at the roster before the unchecked one"
    ) {
      val routes = clubRoutes(roster = Nil, profiles = Map(profileOf(pid0, "alice")))
      for {
        _      <- seedAliceUnchecked
        result <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
      } yield assertTrue(
        rows.map(row => (row.lastSeen, row.until.nonEmpty, row.lastListed)) == List(
          (Some(aliceLastListed), true, None)
        ),
        result.changes.flatMap(_.changes).map(_.getClass.getSimpleName) == Chunk("LeftClub")
      )
    }

  private def testAnUncheckedMemberWhoClosedIsHiddenBeforeIt =
    test("an unchecked member found closed next run is hidden from the roster before the unchecked one") {
      val routes = clubRoutesListing(
        roster = Nil,
        profiles = Map(closedProfileOf(pid0, "alice", lastOnline = Times.t0.plusSeconds(1800))),
        clubLists = Map("alice" -> clubListJson("test-club" -> Times.t0))
      )
      for {
        _    <- seedAliceUnchecked
        _    <- reconcileWith(routes, RunTrigger.Cli)
        rows <- storedRows
      } yield assertTrue(rows == List(openRow(pid0).hidden(aliceLastListed)))
    }

  private def testAnUncheckedMemberListedAgainHoldsNothing =
    test("an unchecked member listed again with the same join holds nothing and is named nowhere") {
      val routes = clubRoutes(roster = List("alice" -> Times.t0), profiles = Map(profileOf(pid0, "alice")))
      for {
        _      <- seedAliceUnchecked
        result <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
      } yield assertTrue(rows == List(openRow(pid0)), result.changes.isEmpty)
    }

  // The join contradicts the row, which keeps its start (ADR 0026), but the roster lists her all the same.
  private def testAnUncheckedMemberListedAtAnEarlierJoinHoldsNothing =
    test("an unchecked member listed at a join before their row's start lets go of the held date") {
      val row    = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t1)
      val routes = clubRoutes(roster = List("alice" -> Times.t0), profiles = Map(profileOf(pid0, "alice")))
      for {
        _ <- seedDb(
          players = List(activePlayer(pid0, "alice")),
          members = List(row.copy(lastListed = Some(Times.t1.plusSeconds(3600))))
        )
        _      <- ClubRosterCoverage.observe(clubId, Times.t1.plusSeconds(7200))
        result <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
      } yield assertTrue(rows == List(row), result.unsettledJoins.map(_.joinedAt) == Chunk(Times.t0))
    }

  private def testAnUncheckedMemberWhoRejoinedEndsBeforeIt =
    test("an unchecked member who rejoins with a new join ends at the roster before the unchecked one") {
      val routes = clubRoutes(roster = List("alice" -> Times.t1), profiles = Map(profileOf(pid0, "alice")))
      for {
        _    <- seedAliceUnchecked
        _    <- reconcileWith(routes, RunTrigger.Cli)
        rows <- storedRows
      } yield assertTrue(
        rows.toSet == Set(
          openRow(pid0).copy(lastSeen = Some(aliceLastListed), until = Some(Times.t1)),
          ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t1)
        )
      )
    }

  // --- A new name the run could not read, across runs (ADR 0036) ---

  /** The test club listing `roster`, with `profiles` as the players it knows by name, and `name`'s profile answered
    * with `answer`: a failure, or the profile.
    */
  private def rosterAnswering(
    roster: List[(String, Instant)],
    profiles: Map[String, String],
    name: String,
    answer: Either[Response, String]
  ) =
    clubRoutesRunning(
      roster = roster,
      profiles = profiles ++ answer.toOption.map(name -> _),
      clubLists = Map.empty,
      profileFailures = answer.left.toOption.map(name -> _).toMap,
      onRosterFetch = ZIO.unit,
      onProfileFetch = ZIO.unit
    )

  /** The test club listing bob since t1 and newbie since t2, newbie's profile answered with `newbie`. */
  private def rosterWithNewbie(newbie: Either[Response, String]) =
    rosterAnswering(List("bob" -> Times.t1, "newbie" -> Times.t2), Map(profileOf(pid1, "bob")), "newbie", newbie)

  private def testANewNameLeftUnreadWhileTheRestSaves =
    test(
      "a new name whose profile answers 500 is left out while the rest of the roster saves, and is reported under " +
        "[NOT CHECKED]"
    ) {
      for {
        _         <- deleteRuns
        _         <- seedDb()
        result    <- reconcileWith(rosterWithNewbie(Left(serverError)), RunTrigger.Cli)
        rows      <- storedRows
        completed <- MembershipRun.selectLatestCompleted(clubId)
        output = reconciliationText(result)
      } yield assertTrue(
        rows == List(ClubMember.joined(clubId = clubId, playerId = pid1, since = Times.t1)),
        result.newPlayers.map(_.playerId) == Chunk(pid1),
        completed.nonEmpty,
        output.contains(
          s"[NOT CHECKED]\n  newbie — listed as joined at ${Times.t2} — could not tell who they are: HTTP 500 for: "
        ),
        output.contains("/pub/player/newbie — left out of this save, read again next run\n")
      )
    }

  private def testANewNameLeftUnreadIsRecordedOnceRead =
    test(
      "a new name left out is recorded by the next run that reads it, joined at the date the roster gives, and " +
        "named as a join"
    ) {
      for {
        _      <- deleteRuns
        _      <- seedDb()
        _      <- reconcileWith(rosterWithNewbie(Left(serverError)), RunTrigger.Cli)
        result <- reconcileWith(rosterWithNewbie(Right(profileOf(pid2, "newbie")._2)), RunTrigger.Cli)
        rows   <- storedRows
      } yield assertTrue(
        rows.toSet == Set(
          ClubMember.joined(clubId = clubId, playerId = pid1, since = Times.t1),
          ClubMember.joined(clubId = clubId, playerId = pid2, since = Times.t2)
        ),
        result.unread.isEmpty,
        result.rosterMovement.gains == Set(pid2),
        reconciliationText(result).contains(s"[JOINED]\n  newbie — at ${Times.t2}\n")
      )
    }

  // alice took the name alice2, whose profile answers 500; nothing shows the rename, so only the roster says she stays.
  private def testAMemberUnderAnUnreadNameStaysUntilItIsRead =
    test(
      "a member listed under a new name that cannot be read, whose rename is not found, stays a member until a run " +
        "reads the name"
    ) {
      def roster(alice2: Either[Response, String]) =
        rosterAnswering(List("alice2" -> Times.t0), Map.empty, "alice2", alice2)
      for {
        _         <- seedAliceListed
        unchecked <- reconcileWith(roster(Left(serverError)), RunTrigger.Cli)
        heldRows  <- storedRows
        read      <- reconcileWith(roster(Right(profileOf(pid0, "alice2")._2)), RunTrigger.Cli)
        rows      <- storedRows
      } yield assertTrue(
        heldRows == List(openRow(pid0).copy(lastListed = Some(aliceLastListed))),
        unchecked.changes.flatMap(_.changes).map(_.getClass.getSimpleName) == Chunk("Unchecked"),
        rows == List(openRow(pid0)),
        read.changes.flatMap(_.changes).map(_.getClass.getSimpleName) == Chunk("UsernameChange")
      )
    }

  // Only a read of alice2 that fails and then answers reaches this: the roster's read fails, the rename search's works.
  private def testAMemberTheRenameSearchFindsListedLetsGoOfTheDate =
    test(
      "a member the rename search finds listed under a name the run could not first read lets go of the date an " +
        "earlier run held"
    ) {
      val ref      = PlayerMatchRef(playerId = pid0, matchId = matchRefId, isLive = false, isTeam1 = true, boardIdx = 1)
      val matchId  = matchRefId.value.toString
      val notFound = reportedNotFound
      def routes(alice2Reads: Ref[Int]): Routes[Any, Response] =
        Routes(
          Method.GET / "pub" / "club" / string("slug") / "members" -> handler { (_: String, _: Request) =>
            Response.json(apiClubMembersJson(List("alice2" -> Times.t0.getEpochSecond)))
          },
          Method.GET / "pub" / "club" / string("slug") -> handler { (slug: String, _: Request) =>
            Response.json(apiClubJson(ClubId.unwrap(clubId), slug))
          },
          Method.GET / "pub" / "player" / string("username") -> handler { (username: String, _: Request) =>
            if (username == "alice2") {
              alice2Reads.getAndUpdate(_ + 1).map { reads =>
                if (reads == 0) { serverError }
                else { Response.json(profileOf(pid0, "alice2")._2) }
              }
            } else { ZIO.succeed(notFound) }
          },
          Method.GET / "pub" / "match" / string("id") / string("board") -> handler {
            (id: String, boardIdx: String, _: Request) =>
              if (id == matchId && boardIdx == "1") { Response.json(boardShowing("alice2")) }
              else { notFound }
          }
        )
      for {
        _      <- seedAliceUnchecked
        _      <- PlayerMatchRef.upsert(ref)
        reads  <- Ref.make(0)
        result <- reconcileWith(routes(reads), RunTrigger.Cli)
        rows   <- storedRows
        name   <- PlayerName.selectCurrentName(pid0)
      } yield assertTrue(
        rows == List(openRow(pid0)),
        name.contains(Username("alice2")),
        // Read in the end, alice2 is no longer reported as a name the run could not read.
        result.unread.isEmpty,
        result.changes.flatMap(_.changes).map(_.getClass.getSimpleName) == Chunk("UsernameChange")
      )
    }

  // alice took alice2, whose profile first answers 500, and bob took the name she gave up, joining later.
  private def testAMemberWhoseNameMayHavePassedKeepsTheirRow =
    test(
      "a member whose name passed to a newcomer, beside their new name the run could not read, stays unchecked " +
        "while the newcomer joins, until the new name reads as theirs"
    ) {
      def roster(alice2: Either[Response, String]) =
        rosterAnswering(
          List("alice" -> Times.t2, "alice2" -> Times.t0),
          Map(profileOf(pid1, "alice")),
          "alice2",
          alice2
        )
      val bobRow = ClubMember.joined(clubId = clubId, playerId = pid1, since = Times.t2)
      for {
        _        <- seedAliceListed
        held     <- reconcileWith(roster(Left(serverError)), RunTrigger.Cli)
        heldRows <- storedRows
        read     <- reconcileWith(roster(Right(profileOf(pid0, "alice2")._2)), RunTrigger.Cli)
        rows     <- storedRows
        name     <- PlayerName.selectCurrentName(pid0)
      } yield assertTrue(
        heldRows.toSet == Set(openRow(pid0).copy(lastListed = Some(aliceLastListed)), bobRow),
        held.changes.map(summary => (summary.playerId, summary.changes.map(_.getClass.getSimpleName).toList)).toSet ==
          Set((pid0, List("Unchecked")), (pid1, List("NewMember"))),
        held.unread.map(_.username) == Chunk(Username("alice2")),
        reconciliationText(held).contains("may be theirs"),
        rows.toSet == Set(openRow(pid0), bobRow),
        name.contains(Username("alice2")),
        read.changes.flatMap(_.changes).map(_.getClass.getSimpleName) == Chunk("UsernameChange")
      )
    }

  // erin's account reopened, but her profile answers 500, so all we know is that the roster lists the name we hold.
  private def testAClosedAccountListedAgainUnreadKeepsItsRows =
    test(
      "a closed account listed again whose profile cannot be read keeps its rows, whatever its kept club list says"
    ) {
      val erin  = Player(pid4, Times.t0, Username("erin"), Closed, None, Times.t1)
      val ended = endedRow(playerId = pid4, since = Times.t0, until = Times.t1)
      val kept = PlayerClubList(
        playerId = pid4,
        fetchedAt = Times.t2,
        lastOnlineOption = Some(Times.t1),
        clubs = Map(club.slug -> Times.t0)
      )
      val routes = clubRoutesRunning(
        roster = List("erin" -> Times.t0),
        profiles = Map.empty,
        clubLists = Map.empty,
        profileFailures = Map("erin" -> serverError),
        onRosterFetch = ZIO.unit,
        onProfileFetch = ZIO.unit
      )
      for {
        _      <- seedDb(players = List(erin), members = List(ended))
        _      <- PlayerClubList.save(kept)
        result <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
      } yield assertTrue(
        rows == List(ended),
        result.unread.map(_.candidateOption) == Chunk(Some(pid4)),
        result.settlement.hidden.isEmpty
      )
    }

  private def completedRun(startedAt: Instant, completedAt: Instant) =
    MembershipRun
      .insert(clubId, RunTrigger.Cli, startedAt, None)
      .flatMap(MembershipRun.complete(_, completedAt))

  private val deleteRuns = connectZIO(sql"DELETE FROM membership_run WHERE club_id = $clubId".update.run())

  private def testALeaveEndsBetweenTwoRosters =
    test("a member a roster no longer lists was last seen at the previous roster and gone at this one") {
      val alice        = Player(pid0, Times.t0, Username("alice"), Active, None, Times.t0)
      val aliceRow     = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0)
      val lastObserved = Times.t0.plusSeconds(3600)
      val profiles     = Map("alice" -> apiPlayerJson(playerId = PlayerId.unwrap(pid0), username = "alice"))
      for {
        _        <- seedDb(players = List(alice), members = List(aliceRow))
        _        <- ClubRosterCoverage.observe(clubId, lastObserved)
        before   <- ZIO.succeed(Instant.now())
        _        <- reconcileWith(clubRoutes(roster = Nil, profiles = profiles), RunTrigger.Cli)
        after    <- ZIO.succeed(Instant.now())
        rows     <- storedRows
        coverage <- ClubRosterCoverage.select(clubId)
      } yield assertTrue(
        rows.map(_.lastSeen) == List(Some(lastObserved)),
        rows.flatMap(_.until).exists(until => !until.isBefore(before) && !until.isAfter(after)),
        coverage.map(_.firstObservedAt).contains(lastObserved),
        coverage.map(_.lastObservedAt) == rows.flatMap(_.until).headOption
      )
    }

  // The new row would overlap the old one if it opened before the old one closed. The join would end bob's open row,
  // as it would list whoever took his name, so his profile is read first (#627).
  private def testRejoinPersistsBothRows =
    test("a member's rejoin is read once, then closes the old row at the new join and opens the new one") {
      val bob          = Player(pid1, Times.t0, Username("bob"), Active, None, Times.t0)
      val oldRow       = ClubMember.joined(clubId = clubId, playerId = pid1, since = Times.t0)
      val lastObserved = Times.t0.plusSeconds(3600)
      for {
        _     <- seedDb(players = List(bob), members = List(oldRow))
        _     <- ClubRosterCoverage.observe(clubId, lastObserved)
        reads <- Ref.make(0)
        routes = clubRoutesRunning(
          roster = List("bob" -> Times.t1),
          profiles = Map(profileOf(pid1, "bob")),
          clubLists = Map.empty,
          profileFailures = Map.empty,
          onRosterFetch = ZIO.unit,
          onProfileFetch = reads.update(_ + 1)
        )
        _         <- reconcileWith(routes, RunTrigger.Cli)
        rows      <- storedRows
        readCount <- reads.get
      } yield assertTrue(
        readCount == 1,
        rows.toSet == Set(
          oldRow.copy(lastSeen = Some(lastObserved), until = Some(Times.t1)),
          ClubMember.joined(clubId = clubId, playerId = pid1, since = Times.t1)
        )
      )
    }

  private def testAFormerMemberListedAgainIsReadBeforeTheyRejoin =
    test("a former member listed again under the name we hold is read before they rejoin") {
      val diana = activePlayer(pid3, "diana")
      val ended = endedRow(playerId = pid3, since = Times.t0, until = Times.t1)
      for {
        _     <- seedDb(players = List(diana), members = List(ended))
        reads <- Ref.make(0)
        routes = clubRoutesRunning(
          roster = List("diana" -> Times.t2),
          profiles = Map(profileOf(pid3, "diana")),
          clubLists = Map.empty,
          profileFailures = Map.empty,
          onRosterFetch = ZIO.unit,
          onProfileFetch = reads.update(_ + 1)
        )
        _         <- reconcileWith(routes, RunTrigger.Cli)
        rows      <- storedRows
        readCount <- reads.get
      } yield assertTrue(
        readCount == 1,
        rows.toSet == Set(ended, ClubMember.joined(clubId = clubId, playerId = pid3, since = Times.t2))
      )
    }

  // pam held "pam-old", then "pam", which another job recorded. The roster lists only "pam-old", which 404s, so
  // rename recovery finds her profile under "pam" (#629). Besides `expect`, she keeps "pam" and the run names no
  // rename back to "pam-old"; the report names the one to "pam" as another job's.
  private def pamListedAsPamOld(rows: List[ClubMember], listedSince: Instant)(
    expect: (ReconciliationResult, List[ClubMember]) => TestResult
  ) = {
    val routes = clubRoutes(roster = List("pam-old" -> listedSince), profiles = Map(profileOf(pid0, "pam")))
    for {
      _       <- seedDb(players = List(activePlayer(pid0, "pam-old")), members = rows)
      _       <- renamedElsewhere(pid0, "pam")
      result  <- reconcileWith(routes, RunTrigger.Cli)
      rows    <- storedRows
      pamName <- PlayerName.selectCurrentName(pid0)
      renamesBack = result.changes.flatMap(_.changes).collect { case rename: UsernameChange => rename.newUsername }
    } yield assertTrue(pamName.contains(Username("pam")), !renamesBack.contains(Username("pam-old"))) &&
      expect(result, rows)
  }

  private def testAMemberListedOnlyUnderAFormerNameKeepsTheirName =
    test("a member listed only under a former name keeps the name their profile gives, with no rename") {
      val row = openRow(pid0)
      pamListedAsPamOld(List(row), Times.t0)((_, rows) => assertTrue(rows == List(row)))
    }

  // The roster's "pam-old" may be whoever took the name after pam: only her membership's start ties it to her (#631).
  private def leftUnreadHeldByPam(result: ReconciliationResult) =
    result.unread.map(entry => (entry.username, entry.candidateOption)) == Chunk((Username("pam-old"), Some(pid0)))

  private def pamsChanges(result: ReconciliationResult) = result.changes.filter(_.playerId == pid0).flatMap(_.changes)

  private def testARecoveredNameAtAnotherJoinPlacesNoRejoin =
    test(
      "a name recovered to a former member, at a join that is not their membership's start, places no rejoin and " +
        "stands unread"
    ) {
      val ended = endedRow(playerId = pid0, since = Times.t0, until = Times.t1)
      pamListedAsPamOld(List(ended), Times.t2) { (result, rows) =>
        assertTrue(rows == List(ended), leftUnreadHeldByPam(result), pamsChanges(result).isEmpty)
      }
    }

  private def testARecoveredNameOpensNoMembershipForAPlayerWithNoRows =
    test("a name recovered to a player with no rows in the club opens no membership for them") {
      pamListedAsPamOld(Nil, Times.t2) { (result, rows) =>
        assertTrue(rows.isEmpty, leftUnreadHeldByPam(result), pamsChanges(result).isEmpty)
      }
    }

  private def testASittingMemberARecoveredNameMayBeIsHeldUnchecked =
    test("a sitting member a recovered name may be, listed at another join, is held unchecked, not closed") {
      pamListedAsPamOld(List(openRow(pid0)), Times.t2) { (result, rows) =>
        assertTrue(
          rows.map(row => (row.since, row.until, row.lastListed.nonEmpty)) == List((Times.t0, None, true)),
          leftUnreadHeldByPam(result),
          pamsChanges(result).exists(_.isInstanceOf[Unchecked]),
          !pamsChanges(result).exists(_.isInstanceOf[LeftClub])
        )
      }
    }

  private def testARecoveredNameBeforeTheMembershipsStartReportsNoConflict =
    test("a name recovered to a member, listed before their membership's start, reports no join conflict") {
      pamListedAsPamOld(List(ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t1)), Times.t0) {
        (result, rows) =>
          assertTrue(
            rows.map(row => (row.since, row.until)) == List((Times.t1, None)),
            leftUnreadHeldByPam(result),
            result.unsettledJoins.isEmpty
          )
      }
    }

  private def testARecoveredNameAtAnEndedMembershipsStartReopensIt =
    test("a name recovered to a former member, listed at their ended membership's start, reopens it") {
      val ended = endedRow(playerId = pid0, since = Times.t0, until = Times.t1)
      pamListedAsPamOld(List(ended), Times.t0) { (result, rows) =>
        assertTrue(
          rows == List(ended.copy(lastSeen = None, until = None)),
          result.unread.isEmpty,
          pamsChanges(result).exists(_.isInstanceOf[Reopened])
        )
      }
    }

  // The issue's example: q left holding "nick", x took it after leaving the roster as "xold" (#614).
  private def testAFormerMembersNameThatPassedReopensNoMembershipOfTheirs =
    test("a former member's name that passed to a member reopens no membership of theirs") {
      val q      = activePlayer(pid3, "nick")
      val x      = activePlayer(pid1, "xold")
      val qEnded = endedRow(playerId = pid3, since = Times.t0, until = Times.t1)
      val xOpen  = ClubMember.joined(clubId = clubId, playerId = pid1, since = Times.t2)
      val routes = clubRoutes(roster = List("nick" -> Times.t2), profiles = Map(profileOf(pid1, "nick")))
      for {
        _      <- seedDb(players = List(q, x), members = List(qEnded, xOpen))
        result <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
        xName  <- PlayerName.selectCurrentName(pid1)
      } yield assertTrue(
        rows.toSet == Set(qEnded, xOpen),
        xName.contains(Username("nick")),
        !result.changes.exists(_.playerId == pid3)
      )
    }

  // The issue's example: alice left and renamed, and bob took "alice" and joined later (#627).
  private def testAMembersNameThatPassedToANewcomerRecordsTheNewcomer =
    test("a member's name that passed to a newcomer joining later records the newcomer, not a rejoin") {
      val routes = clubRoutes(roster = List("alice" -> Times.t2), profiles = Map(profileOf(pid1, "alice")))
      for {
        _      <- seedAliceListed
        result <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
      } yield {
        val events = result.changes.flatMap(summary => summary.changes.map(summary.playerId -> _))
        assertTrue(
          rows.filter(_.playerId == pid0).map(_.until.nonEmpty) == List(true),
          rows.filter(_.playerId == pid1) == List(
            ClubMember.joined(clubId = clubId, playerId = pid1, since = Times.t2)
          ),
          events.collect { case (playerId, _: NewMember) => playerId } == Chunk(pid1),
          !events.exists((_, change) => change.isInstanceOf[Rejoined])
        )
      }
    }

  // alice holds "alice" from t1; carol, a member since t0, has since renamed to it, so the roster lists it at t0.
  private def testAnEarlierJoinUnderAHeldNameGoesToItsNewHolder =
    test("a member listed under the name we hold at a join before their row's start is read, and its holder takes it") {
      val alice    = activePlayer(pid0, "alice")
      val carol    = activePlayer(pid3, "carol")
      val aliceRow = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t1)
      val carolRow = openRow(pid3)
      val routes   = clubRoutes(roster = List("alice" -> Times.t0), profiles = Map(profileOf(pid3, "alice")))
      for {
        _         <- seedDb(players = List(alice, carol), members = List(aliceRow, carolRow))
        result    <- reconcileWith(routes, RunTrigger.Cli)
        rows      <- storedRows
        carolName <- PlayerName.selectCurrentName(pid3)
      } yield assertTrue(
        result.unsettledJoins.isEmpty,
        carolName.contains(Username("alice")),
        rows.filter(_.playerId == pid3) == List(carolRow),
        rows.filter(_.playerId == pid0).map(_.until.nonEmpty) == List(true)
      )
    }

  private def testJoinsADependencySawAreReportedNext =
    test("a join a reconcile run by another job saw is reported by the next membership run") {
      val alice    = Player(pid0, Times.t0, Username("alice"), Active, None, Times.t0)
      val aliceRow = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0)
      val routes = clubRoutes(
        roster = List("alice" -> Times.t0, "bob" -> Times.t1),
        profiles = Map("bob" -> apiPlayerJson(playerId = PlayerId.unwrap(pid1), username = "bob"))
      )
      for {
        _      <- deleteRuns
        _      <- seedDb(players = List(alice), members = List(aliceRow))
        _      <- completedRun(startedAt = Times.t0, completedAt = Times.t0.plusSeconds(60))
        _      <- reconcileWith(routes, RunTrigger.Dependency)
        result <- reconcileWith(routes, RunTrigger.Cli)
      } yield assertTrue(
        result.changes.map(c => (c.playerId, c.changes.toList)) == Chunk((pid1, List(JoinedClub(Times.t1, None)))),
        result.rosterMovement == RosterMovement(before = Set(pid0), after = Set(pid0, pid1))
      )
    }

  private def testARostersBeforeIsThePreviousReportsAfter =
    test("a report's roster before is the previous report's roster after, when no other job reconciled between them") {
      val alice    = Player(pid0, Times.t0, Username("alice"), Active, None, Times.t0)
      val aliceRow = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0)
      val profiles = Map(
        "alice" -> apiPlayerJson(playerId = PlayerId.unwrap(pid0), username = "alice"),
        "bob"   -> apiPlayerJson(playerId = PlayerId.unwrap(pid1), username = "bob")
      )
      val withBob    = clubRoutes(roster = List("alice" -> Times.t0, "bob" -> Times.t1), profiles = profiles)
      val withoutBob = clubRoutes(roster = List("alice" -> Times.t0), profiles = profiles)
      for {
        _      <- deleteRuns
        _      <- seedDb(players = List(alice), members = List(aliceRow))
        _      <- completedRun(startedAt = Times.t0, completedAt = Times.t0.plusSeconds(60))
        first  <- reconcileWith(withBob, RunTrigger.Cli)
        second <- reconcileWith(withoutBob, RunTrigger.Cli)
      } yield assertTrue(
        first.rosterMovement == RosterMovement(before = Set(pid0), after = Set(pid0, pid1)),
        second.rosterMovement.before == first.rosterMovement.after,
        second.rosterMovement.losses == Set(pid1)
      )
    }

  // A gain or loss with no line beside it leaves the operator to work out who it was.
  private def testEveryRosterGainAndLossIsNamed =
    test("every roster gain and loss of a run is named under an event in its report") {
      val erinEnded = endedRow(playerId = pid4, since = Times.t0, until = Times.t2).copy(lastSeen = Some(Times.t1))
      val routes = clubRoutesListing(
        roster = List("alice" -> Times.t0, "dave" -> Times.t3.plusSeconds(3600), "erin" -> Times.t0),
        profiles = Map(
          profileOf(pid0, "alice"),
          profileOf(pid1, "bob"),
          closedProfileOf(pid2, "carol", lastOnline = Times.t3),
          profileOf(pid3, "dave"),
          profileOf(pid4, "erin")
        ),
        clubLists = Map("carol" -> clubListJson("test-club" -> Times.t0))
      )
      for {
        _ <- deleteRuns
        _ <- seedDb(
          players = List(
            activePlayer(pid0, "alice"),
            activePlayer(pid1, "bob"),
            activePlayer(pid2, "carol"),
            activePlayer(pid4, "erin")
          ),
          members = List(openRow(pid0), openRow(pid1), openRow(pid2), erinEnded)
        )
        _      <- completedRun(startedAt = Times.t3, completedAt = Times.t3.plusSeconds(60))
        result <- reconcileWith(routes, RunTrigger.Cli)
        output = reconciliationText(result)
      } yield assertTrue(
        result.rosterMovement.gains == Set(pid3, pid4),
        result.rosterMovement.losses == Set(pid1, pid2),
        output.contains("[JOINED]\n  dave — "),
        output.contains("[BACK ON ROSTER]\n  erin — "),
        output.contains("[LEFT CLUB]\n  bob\n"),
        output.contains("[ACCOUNT CLOSED]\n  carol — ")
      )
    }

  private def activePlayer(playerId: PlayerId, name: String) =
    Player(playerId, Times.t0, Username(name), Active, None, Times.t0)

  private def openRow(playerId: PlayerId) = ClubMember.joined(clubId = clubId, playerId = playerId, since = Times.t0)

  private def profileOf(playerId: PlayerId, name: String) =
    name -> apiPlayerJson(playerId = PlayerId.unwrap(playerId), username = name)

  private def closedProfileOf(playerId: PlayerId, name: String, lastOnline: Instant) =
    name -> apiPlayerJson(
      playerId = PlayerId.unwrap(playerId),
      username = name,
      status = "closed",
      lastOnline = Some(lastOnline.getEpochSecond)
    )

  /** The previous report, ending after every fixture's date, so a later run's rows are what moved. */
  private def reportedAfterTheFixtures = completedRun(startedAt = Times.t3, completedAt = Times.t3.plusSeconds(60))

  /** A club of alice and bob, whom another job's reconcile records leaving, ahead of the membership runs. */
  private def bobLeftInAnotherJobsReconcile = {
    val routes = clubRoutes(
      roster = List("alice" -> Times.t0),
      profiles = Map(profileOf(pid0, "alice"), profileOf(pid1, "bob"))
    )
    for {
      _ <- deleteRuns
      _ <- seedDb(
        players = List(activePlayer(pid0, "alice"), activePlayer(pid1, "bob")),
        members = List(openRow(pid0), openRow(pid1))
      )
      _    <- reportedAfterTheFixtures
      _    <- reconcileWith(routes, RunTrigger.Dependency)
      rows <- storedRows
      until = rows.find(_.playerId == pid1).flatMap(_.until)
    } yield (routes, until)
  }

  private def testALeaveAnotherJobRecordedIsNamed =
    test("a leave another job's reconcile recorded is named by the next membership run") {
      for {
        (routes, until) <- bobLeftInAnotherJobsReconcile
        result          <- reconcileWith(routes, RunTrigger.Cli)
      } yield assertTrue(
        result.rosterMovement.losses == Set(pid1),
        until.nonEmpty,
        result.changes.map(summary => (summary.playerId, summary.changes.toList)) ==
          Chunk((pid1, until.toList.map(LeftClub(_))))
      )
    }

  private def testAClosureAnotherJobRecordedIsNamed =
    test(
      "an account closure another job's reconcile recorded is named by the next membership run, even dated before " +
        "the previous report ended"
    ) {
      val routes = clubRoutesListing(
        roster = List("alice" -> Times.t0),
        profiles = Map(profileOf(pid0, "alice"), closedProfileOf(pid2, "carol", lastOnline = Times.t1)),
        clubLists = Map("carol" -> clubListJson("test-club" -> Times.t0))
      )
      for {
        _ <- deleteRuns
        _ <- seedDb(
          players = List(activePlayer(pid0, "alice"), activePlayer(pid2, "carol")),
          members = List(openRow(pid0), openRow(pid2))
        )
        _      <- reportedAfterTheFixtures
        _      <- reconcileWith(routes, RunTrigger.Dependency)
        result <- reconcileWith(routes, RunTrigger.Cli)
        output = reconciliationText(result)
      } yield assertTrue(
        result.rosterMovement.losses == Set(pid2),
        result.changes.flatMap(_.changes) == Chunk(AccountClosed(Times.t1, Closed)),
        output.contains(s"[ACCOUNT CLOSED]\n  carol — status: closed, after ${Times.t1}\n")
      )
    }

  private def testAnEndedRowOfAClosedAccountAnotherJobRecordedIsAClosure =
    test(
      "an account another job's reconcile saw close, ending its row, is named as a closure by the next membership run"
    ) {
      val routes = clubRoutesListing(
        roster = List("alice" -> Times.t0),
        profiles = Map(profileOf(pid0, "alice"), closedProfileOf(pid2, "carol", lastOnline = Times.t1)),
        clubLists = Map("carol" -> clubListJson("other-club" -> Times.t0))
      )
      for {
        _ <- deleteRuns
        _ <- seedDb(
          players = List(activePlayer(pid0, "alice"), activePlayer(pid2, "carol")),
          members = List(openRow(pid0), openRow(pid2))
        )
        _      <- reportedAfterTheFixtures
        _      <- reconcileWith(routes, RunTrigger.Dependency)
        rows   <- storedRows
        result <- reconcileWith(routes, RunTrigger.Cli)
      } yield assertTrue(
        rows.find(_.playerId == pid2).flatMap(_.until).nonEmpty,
        result.rosterMovement.losses == Set(pid2),
        result.changes.flatMap(_.changes).collect { case closure: AccountClosed => closure.newStatus } == Chunk(Closed),
        !result.changes.flatMap(_.changes).exists(_.isInstanceOf[LeftClub])
      )
    }

  private def testAReopeningAnotherJobRecordedIsNamed =
    test(
      "a hidden membership another job's reconcile reopened is named by the next membership run as an account reopening"
    ) {
      val olga   = Player(pid4, Times.t0, Username("olga"), Closed, None, Times.t0)
      val hidden = openRow(pid4).hidden(Times.t1)
      val routes = clubRoutes(roster = List("olga" -> Times.t0), profiles = Map(profileOf(pid4, "olga")))
      for {
        _        <- deleteRuns
        _        <- seedDb(players = List(olga), members = List(hidden))
        _        <- reportedAfterTheFixtures
        _        <- reconcileWith(routes, RunTrigger.Dependency)
        reopened <- Player.selectId(pid4)
        result   <- reconcileWith(routes, RunTrigger.Cli)
        output = reconciliationText(result)
      } yield assertTrue(
        result.rosterMovement.gains == Set(pid4),
        reopened.map(_.status).contains(Active),
        result.changes.flatMap(_.changes).toList == reopened.toList.map(p => StatusChange(p.since, Closed, Active)),
        output.contains("[ACCOUNT REOPENED]\n  olga — by ")
      )
    }

  private def testANewPlayerAnotherJobRecordedDatedBeforeTheReportIsAJoin =
    test("a new player another job's reconcile recorded, dated before the previous report ended, is named as a join") {
      val routes = clubRoutes(
        roster = List("alice" -> Times.t0, "dave" -> Times.t1),
        profiles = Map(profileOf(pid0, "alice"), profileOf(pid3, "dave"))
      )
      for {
        _      <- deleteRuns
        _      <- seedDb(players = List(activePlayer(pid0, "alice")), members = List(openRow(pid0)))
        _      <- reportedAfterTheFixtures
        _      <- reconcileWith(routes, RunTrigger.Dependency)
        result <- reconcileWith(routes, RunTrigger.Cli)
      } yield assertTrue(
        result.rosterMovement.gains == Set(pid3),
        result.changes.map(summary => (summary.playerId, summary.changes.toList)) ==
          Chunk((pid3, List(JoinedClub(Times.t1, None))))
      )
    }

  private def testWhatAnotherJobRecordedIsNamedOnce =
    test("what another job's reconcile recorded is named by one report only") {
      for {
        (routes, _) <- bobLeftInAnotherJobsReconcile
        first       <- reconcileWith(routes, RunTrigger.Cli)
        second      <- reconcileWith(routes, RunTrigger.Cli)
      } yield assertTrue(
        first.changes.map(_.playerId) == Chunk(pid1),
        second.changes.isEmpty,
        second.rosterMovement.gains.isEmpty,
        second.rosterMovement.losses.isEmpty
      )
    }

  private def testEveryMoveIsNamedWhicheverReconcileRecordedIt =
    test("every roster gain and loss is named, whichever reconcile recorded it") {
      val olga = Player(pid4, Times.t0, Username("olga"), Closed, None, Times.t0)
      val profiles = Map(
        profileOf(pid0, "alice"),
        profileOf(pid1, "bob"),
        closedProfileOf(pid2, "carol", lastOnline = Times.t1),
        profileOf(pid3, "dave"),
        profileOf(pid4, "olga"),
        profileOf(pid5, "erin")
      )
      val carolsList     = Map("carol" -> clubListJson("test-club" -> Times.t0))
      val onlyTheStayers = List("alice" -> Times.t0, "dave" -> Times.t3.plusSeconds(3600), "olga" -> Times.t0)
      for {
        _ <- deleteRuns
        _ <- seedDb(
          players = List(
            activePlayer(pid0, "alice"),
            activePlayer(pid1, "bob"),
            activePlayer(pid2, "carol"),
            olga,
            activePlayer(pid5, "erin")
          ),
          members = List(openRow(pid0), openRow(pid1), openRow(pid2), openRow(pid4).hidden(Times.t1), openRow(pid5))
        )
        _ <- reportedAfterTheFixtures
        // Bob leaves, carol's account closes, dave joins and olga's account reopens in another job's reconcile.
        _ <- reconcileWith(
          clubRoutesListing(
            roster = onlyTheStayers :+ ("erin" -> Times.t0),
            profiles = profiles,
            clubLists = carolsList
          ),
          RunTrigger.Dependency
        )
        // Erin leaves in this one.
        result <- reconcileWith(
          clubRoutesListing(roster = onlyTheStayers, profiles = profiles, clubLists = carolsList),
          RunTrigger.Cli
        )
        output = reconciliationText(result)
      } yield assertTrue(
        result.rosterMovement.gains == Set(pid3, pid4),
        result.rosterMovement.losses == Set(pid1, pid2, pid5),
        output.contains("[JOINED]\n  dave — "),
        output.contains("[ACCOUNT REOPENED]\n  olga — "),
        output.contains("[LEFT CLUB]\n  bob — by "),
        output.contains("\n  erin\n"),
        output.contains("[ACCOUNT CLOSED]\n  carol — ")
      )
    }

  // Alice's club, its roster listing her under her new name.
  private val aliceRenamed =
    clubRoutes(roster = List("alice-new" -> Times.t0), profiles = Map(profileOf(pid0, "alice-new")))

  private def seedAliceReported = seedAlice *> reportedAfterTheFixtures

  private def lastRenameOf(playerId: PlayerId) = PlayerName.selectPlayers(List(playerId)).map(_.last.since)

  private val aliceToNew =
    UsernameChange(_: Instant, oldUsername = Username("alice"), newUsername = Username("alice-new"))

  /** `playerId` renamed to `name` by a job that refreshed them, with no reconcile of the club. */
  private def renamedElsewhere(playerId: PlayerId, name: String) =
    for {
      player <- Player.selectId(playerId).someOrFailException
      now    <- Clock.instant
      _ <- withTransaction {
        PlayerUpdater.updateIfDrifted(player, Username(name), player.status, player.title, now)
      }
    } yield ()

  private def testARenameAnotherJobRecordedIsNamed =
    test("a rename another job's reconcile recorded is named by the next membership run") {
      for {
        _         <- seedAliceReported
        _         <- reconcileWith(aliceRenamed, RunTrigger.Dependency)
        renamedAt <- lastRenameOf(pid0)
        result    <- reconcileWith(aliceRenamed, RunTrigger.Cli)
        output = reconciliationText(result)
      } yield assertTrue(
        result.changes == Chunk(MemberChangeSummary(pid0, Username("alice-new"), Chunk(aliceToNew(renamedAt)))),
        result.rosterMovement.gains.isEmpty,
        result.rosterMovement.losses.isEmpty,
        output.contains(s"[USERNAME CHANGED]\n  alice → alice-new — by $renamedAt\n")
      )
    }

  // A run dates its own renames after its `completedAt`, so a report measuring from that would repeat them (#573).
  private def testARenameIsNamedOnce =
    test("a rename is named by one report only, whichever reconcile recorded it") {
      val changesInTwoReports = ZIO
        .foreach(Chunk(1, 2))(_ => reconcileWith(aliceRenamed, RunTrigger.Cli))
        .map(_.map(_.changes.flatMap(_.changes).size))
      for {
        _           <- seedAliceReported
        ownRename   <- changesInTwoReports
        _           <- seedAliceReported
        _           <- reconcileWith(aliceRenamed, RunTrigger.Dependency)
        otherRename <- changesInTwoReports
      } yield assertTrue(ownRename == Chunk(1, 0), otherRename == Chunk(1, 0))
    }

  private def testARenameSavedElsewhereDuringARunIsNamedOnce =
    test("a rename another job saved while this run was fetching is named once") {
      for {
        _           <- seedAliceReported
        environment <- ZIO.environment[PostgresClient]
        // The profile is fetched once the old name is loaded, so this run finds the rename for itself as well.
        rename = renamedElsewhere(pid0, "alice-new").orDie.provideEnvironment(environment)
        routes = clubRoutesRunning(
          roster = List("alice-new" -> Times.t0),
          profiles = Map(profileOf(pid0, "alice-new")),
          clubLists = Map.empty,
          profileFailures = Map.empty,
          onRosterFetch = ZIO.unit,
          onProfileFetch = rename
        )
        result <- reconcileWith(routes, RunTrigger.Cli)
        names  <- PlayerName.selectPlayers(List(pid0))
      } yield assertTrue(
        names.map(_.username) == List(Username("alice"), Username("alice-new")),
        result.changes.flatMap(_.changes).collect { case rename: UsernameChange => rename.newUsername } ==
          Chunk(Username("alice-new"))
      )
    }

  private def testAMemberRenamedThenGoneIsNamedForBoth =
    test("a member renamed and then gone, both recorded by another job, is named for both") {
      val gone = clubRoutes(roster = Nil, profiles = Map(profileOf(pid0, "alice-new")))
      for {
        _      <- seedAliceReported
        _      <- reconcileWith(aliceRenamed, RunTrigger.Dependency)
        _      <- reconcileWith(gone, RunTrigger.Dependency)
        result <- reconcileWith(gone, RunTrigger.Cli)
        output = reconciliationText(result)
      } yield assertTrue(
        output.contains("[LEFT CLUB]\n  alice-new — by "),
        output.contains("[USERNAME CHANGED]\n  alice → alice-new — by ")
      )
    }

  private def testAFormerMembersLaterRenameIsNotNamed =
    test("a player who left before the previous report is not named for a later rename") {
      for {
        _ <- deleteRuns
        _ <- seedDb(
          players = List(activePlayer(pid0, "alice"), activePlayer(pid1, "bob")),
          members = List(openRow(pid0), endedRow(playerId = pid1, since = Times.t0, until = Times.t2))
        )
        _      <- reportedAfterTheFixtures
        _      <- renamedElsewhere(pid1, "bob-new")
        names  <- PlayerName.selectPlayers(List(pid1))
        result <- reconcileWith(clubRoutes(List("alice" -> Times.t0), Map.empty), RunTrigger.Cli)
      } yield assertTrue(names.size == 2, result.changes.isEmpty)
    }

  // A run from before the mark was recorded has none, and its own renames can't be told from later ones.
  private def testWithoutAMarkNoOtherJobsRenameIsNamed =
    test("a report whose previous run has no names mark names no rename another job recorded") {
      for {
        _     <- seedAliceReported
        _     <- connectZIO(sql"UPDATE membership_run SET names_read_at = NULL WHERE club_id = $clubId".update.run())
        _     <- reconcileWith(aliceRenamed, RunTrigger.Dependency)
        first <- reconcileWith(aliceRenamed, RunTrigger.Cli)
        _     <- renamedElsewhere(pid0, "alice-newer")
        newer = clubRoutes(List("alice-newer" -> Times.t0), Map.empty)
        second <- reconcileWith(newer, RunTrigger.Cli)
      } yield assertTrue(
        first.changes.isEmpty,
        second.changes.flatMap(_.changes).collect { case rename: UsernameChange => rename.newUsername } ==
          Chunk(Username("alice-newer"))
      )
    }

  private def testAClosedAccountThatMovedNothingGetsNoLine =
    test("a closed account whose row moved nothing gets no line") {
      val carol = Player(pid2, Times.t0, Username("carol"), Closed, None, Times.t0)
      for {
        _      <- deleteRuns
        _      <- seedDb(players = List(carol), members = List(openRow(pid2).hidden(Times.t1)))
        _      <- reportedAfterTheFixtures
        result <- reconcileWith(clubRoutes(roster = Nil, profiles = Map.empty), RunTrigger.Cli)
      } yield assertTrue(
        result.changes.isEmpty,
        result.rosterMovement.gains.isEmpty,
        result.rosterMovement.losses.isEmpty
      )
    }

  // #312: the later of two overlapping reconciles inserted the member the earlier had saved, and failed on the key.
  private def testAReconcileOverlappingAnotherBuildsOnItsSave =
    test("a reconcile another one saved during fetches the roster again and saves against what that one saved") {
      val alice    = Player(pid0, Times.t0, Username("alice"), Active, None, Times.t0)
      val aliceRow = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0)
      val bobRow   = ClubMember.joined(clubId = clubId, playerId = pid1, since = Times.t1)
      val completedRuns = connectZIO {
        sql"SELECT COUNT(*)::INT FROM membership_run WHERE club_id = $clubId AND completed_at IS NOT NULL"
          .query[Int].run().head
      }
      for {
        _             <- deleteRuns
        _             <- seedDb(players = List(alice), members = List(aliceRow))
        _             <- ClubRosterCoverage.observe(clubId, Times.t0)
        _             <- completedRun(startedAt = Times.t0, completedAt = Times.t0.plusSeconds(60))
        reached       <- Promise.make[Nothing, Unit]
        gate          <- Promise.make[Nothing, Unit]
        rosterFetches <- Ref.make(0)
        // The first fetch answers only after the other reconcile saves, so the version the first read is older than
        // that save, whether the rows it loaded alongside are or not.
        holdFirst = rosterFetches.updateAndGet(_ + 1).flatMap { fetches =>
          ZIO.whenDiscard(fetches == 1)(reached.succeed(()) *> gate.await)
        }
        routes = clubRoutesRunning(
          roster = List("alice" -> Times.t0, "bob" -> Times.t1),
          profiles = Map("bob" -> apiPlayerJson(playerId = PlayerId.unwrap(pid1), username = "bob")),
          clubLists = Map.empty,
          profileFailures = Map.empty,
          onRosterFetch = holdFirst,
          onProfileFetch = ZIO.unit
        )
        first   <- reconcileWith(routes, RunTrigger.Cli).fork
        _       <- reached.await
        _       <- reconcileWith(routes, RunTrigger.Dependency)
        _       <- gate.succeed(())
        result  <- first.join
        rows    <- storedRows
        fetches <- rosterFetches.get
        runs    <- completedRuns
      } yield assertTrue(
        rows.toSet == Set(aliceRow, bobRow),
        fetches == 3,
        runs == 3,
        result.changes.map(c => (c.playerId, c.changes.toList)) == Chunk((pid1, List(JoinedClub(Times.t1, None))))
      )
    }

  // Otherwise the stale check and the report's baseline would measure from a run older than the rows.
  private def testARunThatCannotCompleteSavesNothing =
    test("a reconcile that cannot mark its run complete saves nothing its roster implied") {
      val alice    = Player(pid0, Times.t0, Username("alice"), Active, None, Times.t0)
      val aliceRow = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0)
      val profiles = Map("alice" -> apiPlayerJson(playerId = PlayerId.unwrap(pid0), username = "alice"))
      val refuseCompletion = connectZIO {
        sql"""CREATE OR REPLACE FUNCTION refuse_completion() RETURNS trigger LANGUAGE plpgsql
              AS 'BEGIN RAISE EXCEPTION ''completion refused''; END'""".update.run()
        sql"DROP TRIGGER IF EXISTS refuse_completion ON membership_run".update.run()
        sql"""CREATE TRIGGER refuse_completion BEFORE UPDATE OF completed_at ON membership_run
              FOR EACH ROW EXECUTE FUNCTION refuse_completion()""".update.run()
      }
      val allowCompletion = connectZIO {
        sql"DROP TRIGGER IF EXISTS refuse_completion ON membership_run".update.run()
        sql"DROP FUNCTION IF EXISTS refuse_completion()".update.run()
      }
      for {
        _ <- seedDb(players = List(alice), members = List(aliceRow))
        exit <- ZIO.acquireReleaseWith(refuseCompletion)(_ => allowCompletion.orDie) { _ =>
          reconcileWith(clubRoutes(roster = Nil, profiles = profiles), RunTrigger.Cli).exit
        }
        rows     <- storedRows
        coverage <- ClubRosterCoverage.select(clubId)
      } yield assertTrue(
        exit.causeOption.flatMap(_.failureOption).exists(_.getMessage.contains("completion refused")),
        rows == List(aliceRow),
        coverage.isEmpty
      )
    }

  private def testAbortsWhenSlugAnswersAsAnotherClub =
    test("a slug that now answers as a different club aborts before writing anything") {
      val expected = ClubId(ClubId.unwrap(clubId) + 1000)
      val routes: Routes[Any, Response] = Routes(
        Method.GET / "pub" / "club" / string("slug") -> handler { (slug: String, _: Request) =>
          Response.json(apiClubJson(ClubId.unwrap(clubId), slug))
        }
      )
      for {
        client     <- TestChessComClientSupport.fakeClient(routes)
        runsBefore <- connectZIO(sql"SELECT COUNT(*)::INT FROM membership_run".query[Int].run().head)
        exit <- MembershipApp.reconcile(
          clubSlug = ClubSlug("test-club"),
          expectedClubIdOption = Some(expected),
          jobRunIdOption = None
        )
          .provideSomeLayer[ProgressDisplay & PostgresClient](ZLayer.succeed(client))
          .exit
        runsAfter <- connectZIO(sql"SELECT COUNT(*)::INT FROM membership_run".query[Int].run().head)
      } yield assertTrue(
        exit.causeOption.flatMap(_.failureOption).exists(_.isInstanceOf[ClubMismatchException]),
        runsAfter == runsBefore
      )
    }

  private def testDeltaReflectsNewJoinAcrossRuns =
    test("the roster before ignores rows this run inserts (regression)") {
      // Regression: the previous count used to be sampled after this run completed itself,
      // so selectLatestCompleted returned THIS run and the delta always collapsed to 0.
      val bobJoined       = Times.t1.minusSeconds(600) // before the prior run completed
      val alice           = Player(pid0, Times.t0, Username("alice"), Active, None, Times.t0)
      val aliceMembership = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0)
      val routes = clubRoutes(
        roster = List("alice" -> Times.t0, "bob" -> bobJoined),
        profiles = Map(
          "alice" -> apiPlayerJson(playerId = PlayerId.unwrap(pid0), username = "alice"),
          "bob" -> apiPlayerJson(
            playerId = PlayerId.unwrap(pid1),
            username = "bob",
            joined = bobJoined.getEpochSecond
          )
        )
      )
      for {
        _      <- deleteRuns
        _      <- seedDb(players = List(alice), members = List(aliceMembership))
        _      <- completedRun(startedAt = Times.t0, completedAt = Times.t1)
        result <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
      } yield assertTrue(
        rows.toSet == Set(aliceMembership, ClubMember.joined(clubId = clubId, playerId = pid1, since = bobJoined)),
        result.rosterMovement == RosterMovement(before = Set(pid0), after = Set(pid0, pid1))
      )
    }

  // --- Closed accounts (ADR 0022) ---

  private def endedRow(playerId: PlayerId, since: Instant, until: Instant) = ClubMember(
    clubId = clubId,
    playerId = playerId,
    since = since,
    lastSeen = Some(since),
    until = Some(until),
    lastListed = None,
    firstSeen = None,
    lastAbsent = None
  )

  private def closedProfile(playerId: PlayerId, username: String, lastOnline: Instant) = apiPlayerJson(
    playerId = PlayerId.unwrap(playerId),
    username = username,
    status = "closed",
    lastOnline = Some(lastOnline.getEpochSecond)
  )

  /** A second row since the same join would break the key, and every later reconcile of the club with it (#311). */
  private def testAHiddenMemberListedAgainReopens =
    test("a member a closed account hid, listed again since the same join, reopens rather than joining again") {
      val bob    = Player(pid1, Times.t0, Username("bob"), Closed, None, Times.t0)
      val hidden = ClubMember.joined(clubId = clubId, playerId = pid1, since = Times.t0).hidden(Times.t1)
      val routes = clubRoutes(
        roster = List("bob" -> Times.t0),
        profiles = Map("bob" -> apiPlayerJson(playerId = PlayerId.unwrap(pid1), username = "bob"))
      )
      for {
        _      <- seedDb(players = List(bob), members = List(hidden))
        result <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
        player <- Player.selectId(pid1)
      } yield assertTrue(
        rows == List(ClubMember.joined(clubId = clubId, playerId = pid1, since = Times.t0)),
        result.changes.flatMap(_.changes).contains(Reopened(Times.t0, MembershipStanding.Hidden(Times.t1))),
        player.map(_.status).contains(Active)
      )
    }

  /** A row ended at its account's closure would wedge the same way. The roster, not the list kept while the account was
    * closed, settles a member it lists.
    */
  private def testARowEndedAtAClosureReopens =
    test("a row a closure ended reopens when the roster lists its join again, whatever the list kept says") {
      val carol = Player(pid2, Times.t0, Username("carol"), Closed, None, Times.t1)
      val ended = endedRow(playerId = pid2, since = Times.t0, until = Times.t1)
      val kept = PlayerClubList(
        playerId = pid2,
        fetchedAt = Times.t2,
        lastOnlineOption = Some(Times.t1),
        clubs = Map(club.slug -> Times.t0)
      )
      val routes = clubRoutes(
        roster = List("carol" -> Times.t0),
        profiles = Map("carol" -> apiPlayerJson(playerId = PlayerId.unwrap(pid2), username = "carol"))
      )
      for {
        _    <- seedDb(players = List(carol), members = List(ended))
        _    <- PlayerClubList.save(kept)
        _    <- reconcileWith(routes, RunTrigger.Cli)
        rows <- storedRows
      } yield assertTrue(rows == List(ClubMember.joined(clubId = clubId, playerId = pid2, since = Times.t0)))
    }

  /** Its account is active again, so the roster lists it; the later join is read, as it would list whoever took the
    * name (#627).
    */
  private def testAHiddenMemberWhoRejoinedHadLeft =
    test("a member a closed account hid, listed since a later join, had left: the hidden row ends at that join") {
      val dave   = Player(pid3, Times.t0, Username("dave"), Active, None, Times.t0)
      val hidden = ClubMember.joined(clubId = clubId, playerId = pid3, since = Times.t0).hidden(Times.t1)
      val routes = clubRoutes(roster = List("dave" -> Times.t2), profiles = Map(profileOf(pid3, "dave")))
      for {
        _      <- seedDb(players = List(dave), members = List(hidden))
        result <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
      } yield assertTrue(
        rows.toSet == Set(
          hidden.copy(until = Some(Times.t2)),
          ClubMember.joined(clubId = clubId, playerId = pid3, since = Times.t2)
        ),
        result.changes.flatMap(_.changes) == Chunk(
          Rejoined(ts = Times.t2, previous = PreviousMembership.Recorded(lastSeen = Times.t1, until = Times.t2), None)
        )
      )
    }

  private def testAClosedAccountsListHidesItsEndedRow =
    test("a closed account whose list shows the club since a row's start has the row hidden") {
      val erin  = Player(pid4, Times.t0, Username("erin"), Closed, None, Times.t1)
      val ended = endedRow(playerId = pid4, since = Times.t0, until = Times.t1)
      val routes = clubRoutesListing(
        roster = Nil,
        profiles = Map("erin" -> closedProfile(playerId = pid4, username = "erin", lastOnline = Times.t2)),
        clubLists = Map("erin" -> clubListJson("test-club" -> Times.t0))
      )
      for {
        _      <- seedDb(players = List(erin), members = List(ended))
        result <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
      } yield assertTrue(
        rows == List(ended.hidden(Times.t2)),
        result.settlement.hidden == Chunk(
          ClosedAccountClubs.Hidden(Username("erin"), ended.hidden(Times.t2), Closed)
        ),
        result.settlement.unsettled.isEmpty
      )
    }

  private def testAClosedAccountsListOpensTheMembershipItShows =
    test("a closed account whose club list shows a membership no row records has it opened hidden, after an earlier") {
      val finn    = Player(pid5, Times.t0, Username("finn"), Closed, None, Times.t1)
      val earlier = endedRow(playerId = pid5, since = Times.t0.minusSeconds(864_000), until = Times.t0.minusSeconds(1))
      val routes = clubRoutesListing(
        roster = Nil,
        profiles = Map("finn" -> closedProfile(playerId = pid5, username = "finn", lastOnline = Times.t3)),
        clubLists = Map("finn" -> clubListJson("test-club" -> Times.t0, "other-club" -> Times.t1))
      )
      for {
        _      <- seedDb(players = List(finn), members = List(earlier))
        result <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
      } yield {
        val listed = ClubMember.joined(clubId = clubId, playerId = pid5, since = Times.t0).hidden(Times.t3)
        assertTrue(
          rows.toSet == Set(earlier, listed),
          result.settlement.opened.map(opened => opened.copy(row = withoutStartWindow(opened.row))) ==
            Chunk(ClosedAccountClubs.Opened(Username("finn"), listed, Closed))
        )
      }
    }

  /** Not fetched this run, so the name comes from the names the player has held, not from a fetch. */
  private def testAListKeptEarlierNamesItsRowByTheLatestName =
    test("a row settled by a list kept on an earlier run is named by its player's latest name") {
      val kara  = Player(pid2, Times.t0, Username("kara"), Closed, None, Times.t1)
      val ended = endedRow(playerId = pid2, since = Times.t0, until = Times.t1)
      val kept = PlayerClubList(
        playerId = pid2,
        fetchedAt = Times.t3,
        lastOnlineOption = Some(Times.t2),
        clubs = Map(ClubSlug("test-club") -> Times.t0)
      )
      val routes = clubRoutesListing(roster = Nil, profiles = Map.empty, clubLists = Map.empty)
      for {
        _ <- seedDb(players = List(kara), members = List(ended))
        _ <- Player.writeBatch(
          inserted = Nil,
          updated = List(kara.copy(username = Username("kara-now"), since = Times.t2))
        )
        _      <- PlayerClubList.save(kept)
        result <- reconcileWith(routes, RunTrigger.Cli)
      } yield assertTrue(
        result.settlement.hidden.map(_.username) == Chunk(Username("kara-now")),
        result.settlement.unsettled.isEmpty
      )
    }

  private def testANameThatNoLongerAnswersIsReportedOnce =
    test("a closed account whose name no longer answers is reported once, its row left as it was") {
      val gina   = Player(pid0, Times.t0, Username("gina"), Closed, None, Times.t1)
      val ended  = endedRow(playerId = pid0, since = Times.t0, until = Times.t1)
      val routes = clubRoutesListing(roster = Nil, profiles = Map.empty, clubLists = Map.empty)
      for {
        _      <- seedDb(players = List(gina), members = List(ended))
        first  <- reconcileWith(routes, RunTrigger.Cli)
        second <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
      } yield assertTrue(
        first.settlement.unsettled.map(_.username) == Chunk(Username("gina")),
        second.settlement.unsettled.isEmpty,
        rows == List(ended)
      )
    }

  private def testAListOverlappingARecordedMembershipSettlesNothing =
    test("a closed account whose list shows a join inside a recorded membership is reported, its rows left alone") {
      val hank  = Player(pid1, Times.t0, Username("hank"), Closed, None, Times.t2)
      val ended = endedRow(playerId = pid1, since = Times.t1, until = Times.t2)
      val routes = clubRoutesListing(
        roster = Nil,
        profiles = Map("hank" -> closedProfile(playerId = pid1, username = "hank", lastOnline = Times.t3)),
        clubLists = Map("hank" -> clubListJson("test-club" -> Times.t0))
      )
      for {
        _      <- seedDb(players = List(hank), members = List(ended))
        result <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
      } yield assertTrue(result.settlement.unsettled.map(_.username) == Chunk(Username("hank")), rows == List(ended))
    }

  /** A closed account linked by a board alone is asked only if it played on the club's side. */
  private def testAClosedAccountThatPlayedForTheClubIsAsked =
    test("a closed account that played for the club, with no row, has its list read; one that played against it not") {
      val ivan = Player(pid2, Times.t0, Username("ivan"), Closed, None, Times.t1)
      val jack = Player(pid3, Times.t0, Username("jack"), Closed, None, Times.t1)
      val routes = clubRoutesListing(
        roster = Nil,
        profiles = Map(
          "ivan" -> closedProfile(playerId = pid2, username = "ivan", lastOnline = Times.t2),
          "jack" -> closedProfile(playerId = pid3, username = "jack", lastOnline = Times.t2)
        ),
        clubLists = Map(
          "ivan" -> clubListJson("test-club" -> Times.t0),
          "jack" -> clubListJson("test-club" -> Times.t0)
        )
      )
      val board = connectZIO {
        sql"""INSERT INTO club_match (match_id, name, status, time_class, boards, team1_club_id, team1_score_x2,
                team2_club_id, team2_score_x2, fetched_at)
              VALUES (931001, 'A match', 'Finished', 'Daily', 1, $clubId, 2, NULL, 2, now())""".update.run()
        sql"""INSERT INTO club_match_board (match_id, board, team1_player_id, team1_fair_play, team2_player_id,
                team2_fair_play, team1_score_x2, team2_score_x2)
              VALUES (931001, 1, $pid2, false, $pid3, false, 2, 2)""".update.run()
      }
      (for {
        _     <- seedDb(players = List(ivan, jack))
        _     <- board
        _     <- reconcileWith(routes, RunTrigger.Cli)
        rows  <- storedRows
        asked <- connectZIO(sql"SELECT player_id FROM player_club_list".query[PlayerId].run().toSet)
      } yield assertTrue(
        rows == List(ClubMember.joined(clubId = clubId, playerId = pid2, since = Times.t0).hidden(Times.t2)),
        asked == Set(pid2)
      )).ensuring(TestDbCleanup.clearMatches.orDie)
    }

  /** A club list carries no player id, so the list under a name that passed to another account is never asked for. */
  private def testANameAnsweringForAnotherPlayerSettlesNothing =
    test("a closed account whose name now answers for another player is reported, its row left as it was") {
      val nora  = Player(pid3, Times.t0, Username("nora"), Closed, None, Times.t1)
      val ended = endedRow(playerId = pid3, since = Times.t0, until = Times.t1)
      val routes = clubRoutesListing(
        roster = Nil,
        profiles = Map("nora" -> closedProfile(playerId = PlayerId(931_311), username = "nora", lastOnline = Times.t2)),
        clubLists = Map("nora" -> clubListJson("test-club" -> Times.t0))
      )
      for {
        _      <- seedDb(players = List(nora), members = List(ended))
        result <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
      } yield assertTrue(result.settlement.unsettled.map(_.username) == Chunk(Username("nora")), rows == List(ended))
    }

  /** Another job saw the account active again, so the roster should list the row its closure hid. */
  private def testAReactivatedAccountListedAgainReopens =
    test("a member a closed account hid, active again and listed since the same join, reopens") {
      val olga   = Player(pid4, Times.t0, Username("olga"), Active, None, Times.t2)
      val hidden = ClubMember.joined(clubId = clubId, playerId = pid4, since = Times.t0).hidden(Times.t1)
      for {
        _    <- seedDb(players = List(olga), members = List(hidden))
        _    <- reconcileWith(clubRoutes(roster = List("olga" -> Times.t0), profiles = Map.empty), RunTrigger.Cli)
        rows <- storedRows
      } yield assertTrue(rows == List(ClubMember.joined(clubId = clubId, playerId = pid4, since = Times.t0)))
    }

  // Another job refreshed the status first, so this run sees no status change, only the hidden row reopening.
  private def testAReopeningAnotherJobSawIsAnAccountReopening =
    test("a hidden membership whose account another job saw reopen is reported as an account reopening") {
      val olga   = Player(pid4, Times.t0, Username("olga"), Active, None, Times.t2)
      val hidden = ClubMember.joined(clubId = clubId, playerId = pid4, since = Times.t0).hidden(Times.t1)
      for {
        _      <- seedDb(players = List(olga), members = List(hidden))
        result <- reconcileWith(clubRoutes(roster = List("olga" -> Times.t0), profiles = Map.empty), RunTrigger.Cli)
        output = reconciliationText(result)
      } yield assertTrue(
        output.contains(s"[ACCOUNT REOPENED]\n  olga — member since ${Times.t0}, last seen ${Times.t1}\n"),
        !output.contains("[BACK ON ROSTER]")
      )
    }

  private def testAReactivatedAccountMissingFromTheRosterHasLeft =
    test("a member a closed account hid, active again but missing from the roster, has left since last seen") {
      val kate   = Player(pid0, Times.t0, Username("kate"), Active, None, Times.t2)
      val hidden = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0).hidden(Times.t1)
      val routes = clubRoutes(
        roster = Nil,
        profiles = Map("kate" -> apiPlayerJson(playerId = PlayerId.unwrap(pid0), username = "kate"))
      )
      for {
        _      <- seedDb(players = List(kate), members = List(hidden))
        result <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
      } yield assertTrue(
        rows.map(_.lastSeen) == List(Some(Times.t1)),
        rows.forall(_.until.nonEmpty),
        result.changes.flatMap(_.changes).exists(_.isInstanceOf[LeftClub]),
        result.rosterMovement.after.isEmpty
      )
    }

  private def testAReactivatedAccountUnderANewNameReopens =
    test("a member a closed account hid, active again and listed under a new name since the same join, reopens") {
      val lena   = Player(pid1, Times.t0, Username("lena"), Active, None, Times.t2)
      val hidden = ClubMember.joined(clubId = clubId, playerId = pid1, since = Times.t0).hidden(Times.t1)
      val routes = clubRoutes(
        roster = List("lena-new" -> Times.t0),
        profiles = Map("lena-new" -> apiPlayerJson(playerId = PlayerId.unwrap(pid1), username = "lena-new"))
      )
      for {
        _      <- seedDb(players = List(lena), members = List(hidden))
        result <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
      } yield assertTrue(
        rows == List(ClubMember.joined(clubId = clubId, playerId = pid1, since = Times.t0)),
        result.changes.flatMap(_.changes).exists(_.isInstanceOf[UsernameChange])
      )
    }

  private val rita = Player(pid5, Times.t0, Username("rita"), Active, None, Times.t0)

  // Chess.com for the test club, whose roster lists only rita, joined at `join`.
  private def ritaListedAt(join: Instant) =
    clubRoutes(roster = List("rita" -> join), profiles = Map(profileOf(pid5, "rita")))

  private def unsettledJoins(result: ReconciliationResult) =
    result.unsettledJoins.map(join => (join.joinedAt, join.latest))

  /** The new row would share the older row's key, which failed every reconcile of the club (#401). */
  private def testAnOlderRowsJoinLeavesTheRowsAlone =
    test("a roster listing a member's older row's join leaves their rows alone, and the rest of the club saves") {
      val ended = endedRow(playerId = pid5, since = Times.t0, until = Times.t1)
      val open  = ClubMember.joined(clubId = clubId, playerId = pid5, since = Times.t2)
      val routes = clubRoutes(
        roster = List("rita" -> Times.t0, "bob" -> Times.t3),
        profiles = Map(profileOf(pid5, "rita"), profileOf(pid1, "bob"))
      )
      for {
        _      <- seedDb(players = List(rita), members = List(ended, open))
        result <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
      } yield assertTrue(
        rows.toSet == Set(ended, open, ClubMember.joined(clubId = clubId, playerId = pid1, since = Times.t3)),
        unsettledJoins(result) == Chunk((Times.t0, open))
      )
    }

  /** Reopening the older row beside the hidden one would leave two open, which failed the same way (#401). */
  private def testAHiddenMemberListedAtAnOlderRowsJoinKeepsBothRows =
    test(
      "a member a closed account hid, active again and listed at an older row's join, keeps both rows as they were"
    ) {
      val ended  = endedRow(playerId = pid5, since = Times.t0, until = Times.t1)
      val hidden = ClubMember.joined(clubId = clubId, playerId = pid5, since = Times.t2).hidden(Times.t3)
      for {
        _      <- seedDb(players = List(rita), members = List(ended, hidden))
        result <- reconcileWith(ritaListedAt(Times.t0), RunTrigger.Cli)
        rows   <- storedRows
      } yield assertTrue(
        rows.toSet == Set(ended, hidden),
        unsettledJoins(result) == Chunk((Times.t0, hidden))
      )
    }

  /** The database would accept this one: closing the latest row before its start leaves it empty. */
  private def testAJoinBetweenRowsLeavesTheLatestWhole =
    test("a roster listing a join between a member's rows leaves the latest whole") {
      val ended = endedRow(playerId = pid5, since = Times.t0, until = Times.t1)
      val open  = ClubMember.joined(clubId = clubId, playerId = pid5, since = Times.t3)
      for {
        _      <- seedDb(players = List(rita), members = List(ended, open))
        result <- reconcileWith(ritaListedAt(Times.t2), RunTrigger.Cli)
        rows   <- storedRows
      } yield assertTrue(
        rows.toSet == Set(ended, open),
        unsettledJoins(result) == Chunk((Times.t2, open))
      )
    }

  /** The roster that dropped them was built before they rejoined and stamped after, and `joined` is in whole seconds. */
  private def testAJoinInsideAnEndedRowRejoins =
    test("a former member listed at a join inside their ended row rejoins, the row ending at that join") {
      val ended = endedRow(playerId = pid5, since = Times.t0, until = Times.t1.plusMillis(700))
      for {
        _      <- seedDb(players = List(rita), members = List(ended))
        result <- reconcileWith(ritaListedAt(Times.t1), RunTrigger.Cli)
        rows   <- storedRows
      } yield assertTrue(
        rows.toSet == Set(
          ended.copy(until = Some(Times.t1)),
          ClubMember.joined(clubId = clubId, playerId = pid5, since = Times.t1)
        ),
        unsettledJoins(result).isEmpty,
        result.changes.flatMap(_.changes).exists(_.isInstanceOf[Rejoined])
      )
    }

  private def testAJoinAnEndedRowWasSeenAfterLeavesItAlone =
    test("a former member listed at a join up to when their ended row was last seen keeps the row, and is reported") {
      val ended = endedRow(playerId = pid5, since = Times.t0, until = Times.t3).copy(lastSeen = Some(Times.t2))
      def listedAt(join: Instant) =
        for {
          _      <- seedDb(players = List(rita), members = List(ended))
          result <- reconcileWith(ritaListedAt(join), RunTrigger.Cli)
          rows   <- storedRows
        } yield (rows, unsettledJoins(result))
      for {
        before <- listedAt(Times.t1)
        at     <- listedAt(Times.t2)
      } yield assertTrue(
        before == (List(ended), Chunk((Times.t1, ended))),
        at == (List(ended), Chunk((Times.t2, ended)))
      )
    }

  // A roster count taken from the list would gain them on every run, while their line says they are not counted.
  private def testAnUnsettledJoinIsInNeitherEndOfTheRoster =
    test("a player the roster lists whose join the rows cannot place is in neither end of the roster, run after run") {
      val ended  = endedRow(playerId = pid5, since = Times.t0, until = Times.t3).copy(lastSeen = Some(Times.t2))
      val routes = ritaListedAt(Times.t1)
      val none   = RosterMovement(before = Set.empty, after = Set.empty)
      for {
        _      <- deleteRuns
        _      <- seedDb(players = List(rita), members = List(ended))
        first  <- reconcileWith(routes, RunTrigger.Cli)
        second <- reconcileWith(routes, RunTrigger.Cli)
      } yield assertTrue(
        unsettledJoins(first) == Chunk((Times.t1, ended)),
        unsettledJoins(second) == Chunk((Times.t1, ended)),
        first.rosterMovement == none,
        second.rosterMovement == none
      )
    }

  private def testAnUnsettledJoinIsReportedUntilALaterJoinSettlesIt =
    test("a join the rows cannot place is reported again by the next reconcile, and a later join settles it") {
      val ended  = endedRow(playerId = pid5, since = Times.t0, until = Times.t1)
      val open   = ClubMember.joined(clubId = clubId, playerId = pid5, since = Times.t2)
      val older  = ritaListedAt(Times.t0)
      val latest = ritaListedAt(Times.t3)
      for {
        _      <- seedDb(players = List(rita), members = List(ended, open))
        first  <- reconcileWith(older, RunTrigger.Cli)
        second <- reconcileWith(older, RunTrigger.Cli)
        third  <- reconcileWith(latest, RunTrigger.Cli)
        rows   <- storedRows
      } yield assertTrue(
        unsettledJoins(first) == Chunk((Times.t0, open)),
        unsettledJoins(second) == Chunk((Times.t0, open)),
        unsettledJoins(third).isEmpty,
        rows.toSet == Set(
          ended,
          open.copy(lastSeen = Some(Times.t3), until = Some(Times.t3)),
          ClubMember.joined(clubId = clubId, playerId = pid5, since = Times.t3)
        )
      )
    }

  private val ritaRenamed = Map("rita-new" -> apiPlayerJson(playerId = PlayerId.unwrap(pid5), username = "rita-new"))

  private def testARenamedMemberAtAnOlderJoinIsReportedInThatRun =
    test(
      "a member found under a new name at a join their rows cannot place is reported in that run, with the rename " +
        "saved and their rows left alone"
    ) {
      val ended  = endedRow(playerId = pid5, since = Times.t0, until = Times.t1)
      val open   = ClubMember.joined(clubId = clubId, playerId = pid5, since = Times.t2)
      val routes = clubRoutes(roster = List("rita-new" -> Times.t0), profiles = ritaRenamed)
      for {
        _      <- seedDb(players = List(rita), members = List(ended, open))
        result <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
        player <- Player.selectId(pid5)
      } yield assertTrue(
        rows.toSet == Set(ended, open),
        player.map(_.username).contains(Username("rita-new")),
        unsettledJoins(result) == Chunk((Times.t0, open)),
        result.changes.flatMap(_.changes).exists(_.isInstanceOf[UsernameChange])
      )
    }

  private def testARenamedMemberAtALaterJoinRejoinsInThatRun =
    test("a member found under a new name at a later join rejoins in that run, with the rename saved") {
      val open   = ClubMember.joined(clubId = clubId, playerId = pid5, since = Times.t0)
      val routes = clubRoutes(roster = List("rita-new" -> Times.t1), profiles = ritaRenamed)
      for {
        _      <- seedDb(players = List(rita), members = List(open))
        result <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
        player <- Player.selectId(pid5)
      } yield assertTrue(
        rows.toSet == Set(
          open.copy(lastSeen = Some(Times.t0), until = Some(Times.t1)),
          ClubMember.joined(clubId = clubId, playerId = pid5, since = Times.t1)
        ),
        player.map(_.username).contains(Username("rita-new")),
        result.changes.flatMap(_.changes).exists(_.isInstanceOf[Rejoined]),
        result.changes.flatMap(_.changes).exists(_.isInstanceOf[UsernameChange])
      )
    }

  private def testAnotherJobsReconcileWarnsOfAnUnsettledJoin =
    test("a reconcile another job runs warns of a join the rows cannot place, naming the player and both dates") {
      val open = ClubMember.joined(clubId = clubId, playerId = pid5, since = Times.t2)
      for {
        _      <- seedDb(players = List(rita), members = List(open))
        _      <- reconcileWith(ritaListedAt(Times.t1), RunTrigger.Dependency)
        logged <- ZTestLogger.logOutput
        warnings = logged.filter(_.logLevel == LogLevel.Warning).map(_.message())
      } yield assertTrue(
        warnings == List(
          s"[JOIN DATE CONFLICT] rita — Chess.com lists them as joined at ${Times.t1}; we hold their membership from " +
            s"${Times.t2} — our record is kept; this repeats each run until the roster changes or the record is " +
            "corrected by hand"
        )
      )
    }.provideSomeLayer[PostgresClient & BodyStore & ProgressDisplay](ZTestLogger.default)

  private def testAMembershipReconcileLogsAnUnsettledJoinOnce =
    test("a Membership reconcile counts a join the rows cannot place and logs it once, under its section") {
      val open   = ClubMember.joined(clubId = clubId, playerId = pid5, since = Times.t2)
      val routes = ritaListedAt(Times.t1)
      for {
        _      <- seedDb(players = List(rita), members = List(open))
        client <- TestChessComClientSupport.fakeClient(routes)
        _ <- MembershipApp
          .reconcileAndReport(
            club = namedClub,
            trigger = RunTrigger.Cli,
            jobRunIdOption = None
          )
          .provideSomeLayer[ProgressDisplay & PostgresClient](ZLayer.succeed(client))
        logged <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        logged.contains("Join date conflicts:  1"),
        logged.exists(_.startsWith("[JOIN DATE CONFLICT] — ")),
        logged.count(_.contains("rita — Chess.com lists them as joined")) == 1
      )
    }.provideSomeLayer[PostgresClient & BodyStore & ProgressDisplay](ZTestLogger.default)

  private def testAClosedAccountListedAtAnOlderRowsJoin =
    test("a closed account listed again at an older row's join keeps both rows, its reopening saved, and is reported") {
      val ended  = endedRow(playerId = pid5, since = Times.t0, until = Times.t1)
      val hidden = ClubMember.joined(clubId = clubId, playerId = pid5, since = Times.t2).hidden(Times.t3)
      val routes = clubRoutes(
        roster = List("rita" -> Times.t0),
        profiles = Map("rita" -> apiPlayerJson(playerId = PlayerId.unwrap(pid5), username = "rita"))
      )
      for {
        _      <- seedDb(players = List(rita.copy(status = Closed)), members = List(ended, hidden))
        result <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
        player <- Player.selectId(pid5)
      } yield assertTrue(
        rows.toSet == Set(ended, hidden),
        player.map(_.status).contains(Active),
        unsettledJoins(result) == Chunk((Times.t0, hidden)),
        result.changes.flatMap(_.changes).exists(_.isInstanceOf[StatusChange])
      )
    }

  /** Another account took the name as its holder rejoined under a new one. Its join would end the holder's row, so it
    * is read, and found to be the new holder's in the same run (#627).
    */
  private def testANameGivenUpIsReadForItsNewHolder =
    test("a name a member gave up, listed for whoever took it as they rejoin under a new one, is its new holder's") {
      val open = ClubMember.joined(clubId = clubId, playerId = pid5, since = Times.t0)
      val routes = clubRoutes(
        roster = List("rita" -> Times.t2, "rita-new" -> Times.t1),
        profiles = ritaRenamed + ("rita" -> apiPlayerJson(playerId = PlayerId.unwrap(pid4), username = "rita"))
      )
      val rejoined = Set(
        open.copy(lastSeen = Some(Times.t0), until = Some(Times.t1)),
        ClubMember.joined(clubId = clubId, playerId = pid5, since = Times.t1)
      )
      for {
        _      <- seedDb(players = List(rita), members = List(open))
        _      <- reconcileWith(routes, RunTrigger.Cli)
        first  <- storedRows
        _      <- reconcileWith(routes, RunTrigger.Cli)
        second <- storedRows
      } yield assertTrue(
        first.toSet == rejoined + ClubMember.joined(clubId = clubId, playerId = pid4, since = Times.t2),
        second.toSet == first.toSet
      )
    }

  private def testOnlyAnUnsettledJoinNamesNoChange =
    test("a member with only an unsettled join has no entry among the changes") {
      val open = ClubMember.joined(clubId = clubId, playerId = pid5, since = Times.t2)
      for {
        _      <- deleteRuns
        _      <- seedDb(players = List(rita), members = List(open))
        _      <- completedRun(startedAt = Times.t3, completedAt = Times.t3.plusSeconds(60))
        result <- reconcileWith(ritaListedAt(Times.t1), RunTrigger.Cli)
      } yield assertTrue(result.changes.isEmpty, unsettledJoins(result) == Chunk((Times.t1, open)))
    }

  // --- Refused verdicts (ADR 0027) ---

  /** An open row with an empty one after it, which older code could leave (#404). The empty row reads as the latest, so
    * a later join opens a row the open one overlaps.
    */
  private val ritaOpen   = ClubMember.joined(clubId = clubId, playerId = pid5, since = Times.t0)
  private val ritaEmpty  = endedRow(playerId = pid5, since = Times.t1, until = Times.t1)
  private val ritaJoined = ClubMember.joined(clubId = clubId, playerId = pid5, since = Times.t2)

  /** Seeds those rows behind a report run that had them, so that only this run can name the player among the changes. */
  private def seedRitasOverlap(player: Player) =
    deleteRuns *>
      seedDb(players = List(player), members = List(ritaOpen, ritaEmpty)) *>
      completedRun(startedAt = Times.t1, completedAt = Times.t1.plusSeconds(60))

  private def testARefusedPlayerKeepsTheirRows =
    test("a player the check refuses keeps their rows and is reported, and the rest of the club saves") {
      val routes = clubRoutes(
        roster = List("rita" -> Times.t2, "bob" -> Times.t3),
        profiles = Map(profileOf(pid5, "rita"), profileOf(pid1, "bob"))
      )
      val refused = RefusedMembershipVerdict(
        playerId = pid5,
        username = Username("rita"),
        conflict = MemberRowConflict.Overlap(ritaOpen, ritaJoined),
        unreported = Chunk(Rejoined(Times.t2, PreviousMembership.Recorded(lastSeen = Times.t1, until = Times.t1), None))
      )
      // The row the roster would have opened holds the live clock's reads (ADR 0038), which this test is not about.
      def comparable(verdict: RefusedMembershipVerdict) = verdict.conflict match {
        case MemberRowConflict.Overlap(earlier, later) =>
          verdict.copy(conflict = MemberRowConflict.Overlap(earlier, withoutStartWindow(later)))
        case _ => verdict
      }
      for {
        _      <- seedRitasOverlap(rita)
        result <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
      } yield assertTrue(
        rows.toSet == Set(ritaOpen, ritaEmpty, ClubMember.joined(clubId = clubId, playerId = pid1, since = Times.t3)),
        result.refused.map(comparable) == Chunk(refused),
        result.changes.map(_.playerId) == Chunk(pid1)
      )
    }

  private def testARefusedPlayerStillSavesARenameAndStatus =
    test("a refused player's rename and status change still save") {
      val routes = clubRoutes(roster = List("rita-new" -> Times.t2), profiles = ritaRenamed)
      for {
        _      <- seedRitasOverlap(rita.copy(status = Closed))
        result <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
        player <- Player.selectId(pid5)
        changes = result.changes.flatMap(_.changes)
      } yield assertTrue(
        rows.toSet == Set(ritaOpen, ritaEmpty),
        player.map(_.username).contains(Username("rita-new")),
        player.map(_.status).contains(Active),
        result.refused.map(_.playerId) == Chunk(pid5),
        changes.exists(_.isInstanceOf[UsernameChange]),
        changes.exists(_.isInstanceOf[StatusChange]),
        !changes.exists(_.changesRows)
      )
    }

  /** Reading both would write the player twice, and the second write leaves them holding no current name. The next run
    * holds the name read, so its entry has to go on outranking the other, or the name would flip with every run.
    */
  private def testTwoEntriesReachingOnePlayerAreReadOnce =
    test(
      "of two roster entries that reach one player, only the one under the name their profile gives is read, on this " +
        "run and the next"
    ) {
      val profile = apiPlayerJson(playerId = PlayerId.unwrap(pid5), username = "rita-b")
      val routes = clubRoutes(
        roster = List("rita-a" -> Times.t1, "rita-b" -> Times.t2),
        profiles = Map("rita-a" -> profile, "rita-b" -> profile)
      )
      for {
        _      <- deleteRuns
        _      <- seedDb()
        first  <- reconcileWith(routes, RunTrigger.Cli)
        second <- reconcileWith(routes, RunTrigger.Cli)
        rows   <- storedRows
        player <- Player.selectId(pid5)
        name   <- PlayerName.selectCurrentName(pid5)
      } yield assertTrue(
        rows == List(ClubMember.joined(clubId = clubId, playerId = pid5, since = Times.t2)),
        first.refused.isEmpty,
        second.changes.isEmpty,
        second.unsettledJoins.isEmpty,
        player.map(_.username).contains(Username("rita-b")),
        name.contains(Username("rita-b"))
      )
    }

  /** A reconcile reads its own clock, so the next roster is the phase it runs, given a time after the join. */
  private def testARosterBeforeAJoinIsRefusedThenTheNextEndsIt =
    test(
      "a member a roster seen before their join no longer lists keeps their row, is reported, and ends at the next " +
        "roster, last seen at their join rather than the roster that refused it"
    ) {
      val join     = Instant.now().truncatedTo(ChronoUnit.SECONDS).plus(Duration.ofDays(1))
      val row      = ClubMember.joined(clubId = clubId, playerId = pid5, since = join)
      val profile  = apiPlayerJson(playerId = PlayerId.unwrap(pid5), username = "rita")
      val nextSeen = join.plusSeconds(60)
      for {
        _      <- seedDb(players = List(rita), members = List(row))
        result <- reconcileWith(clubRoutes(roster = Nil, profiles = Map("rita" -> profile)), RunTrigger.Cli)
        rows   <- storedRows
        stored <- MembershipApp.loadStoredRoster(clubId)
        client <- fakeChessComClient(Map("rita" -> profile))
        next <- MembershipClassify.classifyDisappeared(
          client,
          stored,
          phaseB = nothingListed,
          apiMap = Map.empty,
          nextSeen
        )
        checked = MembershipVerdictCheck(stored, nothingListed, next, noSettlement)
      } yield assertTrue(
        rows == List(row),
        result.refused.map(_.playerId) == Chunk(pid5),
        !result.changes.flatMap(_.changes).exists(_.isInstanceOf[LeftClub]),
        checked.refused.isEmpty,
        checked.c.closedMemberships.flatMap(_.until) == Chunk(nextSeen),
        checked.c.closedMemberships.flatMap(_.lastSeen) == Chunk(join)
      )
    }

  // --- A join listed after the roster that lists it (ADR 0038) ---

  /** A whole second after now, so that a roster fetched in the next moment lists a join still to come. */
  private def aJoinStillToCome(after: Duration) =
    Clock.instant.map(_.truncatedTo(ChronoUnit.SECONDS).plus(after).plusSeconds(1))

  private def coveredUntil = ClubRosterCoverage.select(clubId).map(_.map(_.lastObservedAt))

  private def testAJoinListedAfterItsRosterIsNamedOnce =
    test("a join listed after the roster that lists it counts at that roster and is named once") {
      for {
        _    <- deleteRuns
        _    <- seedDb(players = List(activePlayer(pid0, "alice")), members = List(openRow(pid0)))
        _    <- completedRun(startedAt = Times.t0, completedAt = Times.t1)
        join <- aJoinStillToCome(Duration.ofSeconds(2))
        routes = clubRoutes(roster = List("alice" -> Times.t0, "bob" -> join), profiles = Map(profileOf(pid1, "bob")))
        first    <- reconcileWith(routes, RunTrigger.Cli)
        listedAt <- coveredUntil
        _        <- Clock.instant.flatMap(now => ZIO.sleep(Duration.between(now, join).plusMillis(100)))
        second   <- reconcileWith(routes, RunTrigger.Cli)
      } yield assertTrue(
        listedAt.exists(_.isBefore(join)),
        first.rosterMovement == RosterMovement(before = Set(pid0), after = Set(pid0, pid1)),
        first.changes.flatMap(_.changes) == Chunk(NewMember(listedAt.get, Some(join))),
        second.rosterMovement == RosterMovement(before = Set(pid0, pid1), after = Set(pid0, pid1)),
        second.changes.isEmpty
      )
    }

  private def testANewRowRecordsTheReadsAroundItsStart =
    test("a new row records the roster that first listed it and the club's roster before") {
      for {
        _ <- seedDb(players = List(activePlayer(pid0, "alice")), members = List(openRow(pid0)))
        _ <- ClubRosterCoverage.observe(clubId, Times.t1)
        routes = clubRoutes(
          roster = List("alice" -> Times.t0, "bob" -> Times.t2),
          profiles = Map(profileOf(pid1, "bob"))
        )
        _        <- reconcileWith(routes, RunTrigger.Cli)
        listedAt <- coveredUntil
        rows     <- ClubMember.selectClub(clubId)
      } yield assertTrue(
        rows.map(row => (row.playerId, row.firstSeen, row.lastAbsent)).toSet ==
          Set((pid0, None, None), (pid1, listedAt, Some(Times.t1)))
      )
    }

  private def testAClubsFirstRosterGivesNoEarlierRead =
    test("a club's first roster gives its rows no earlier read") {
      for {
        _ <- seedDb()
        _ <- reconcileWith(clubRoutes(roster = List("bob" -> Times.t2), Map(profileOf(pid1, "bob"))), RunTrigger.Cli)
        listedAt <- coveredUntil
        rows     <- ClubMember.selectClub(clubId)
      } yield assertTrue(rows.map(row => (row.playerId, row.firstSeen, row.lastAbsent)) == List((pid1, listedAt, None)))
    }

  /** A clock finer than Postgres's microseconds, as the JDK's is on Linux, so a reconcile once named a time no row held. */
  private def testAJoinIsNamedAtTheReadAsStored =
    test("a join named by the roster read that listed it is named at that read's time as stored") {
      val readAt = Instant.parse("2026-12-16T16:55:11.283456789Z")
      val join   = Instant.parse("2026-12-17T00:42:49Z")
      val routes = clubRoutes(roster = List("bob" -> join), Map(profileOf(pid1, "bob")))
      for {
        _ <- seedDb()
        result <- ZIO.withClock(Clock.ClockJava(JClock.fixed(readAt, ZoneOffset.UTC)))(
          reconcileWith(routes, RunTrigger.Cli)
        )
        rows <- ClubMember.selectClub(clubId)
      } yield assertTrue(
        rows.flatMap(_.firstSeen) == List(readAt.truncatedTo(ChronoUnit.MICROS)),
        result.changes.flatMap(_.changes) == Chunk.fromIterable(rows.map(row => NewMember(row.start, Some(join))))
      )
    }

  /** Before ADR 0038 the row's start was the listed join, after the roster that saw them leave, so it was refused. */
  private def testALeaveBeforeTheListedJoinIsRecorded =
    test(
      "a member who leaves before their listed join is recorded as leaving, last seen at the roster that listed them"
    ) {
      val alice = "alice" -> Times.t0
      for {
        _        <- seedDb(players = List(activePlayer(pid0, "alice")), members = List(openRow(pid0)))
        join     <- aJoinStillToCome(Duration.ofDays(1))
        _        <- reconcileWith(clubRoutes(List(alice, "bob" -> join), Map(profileOf(pid1, "bob"))), RunTrigger.Cli)
        listedAt <- coveredUntil
        left     <- reconcileWith(clubRoutes(List(alice), Map(profileOf(pid1, "bob"))), RunTrigger.Cli)
        leftAt   <- coveredUntil
        rows     <- ClubMember.selectClub(clubId)
      } yield assertTrue(
        left.refused.isEmpty,
        left.changes.flatMap(_.changes).collect { case change: LeftClub => change } == Chunk(LeftClub(leftAt.get)),
        rows.find(_.playerId == pid1).map(row => (row.since, row.lastSeen, row.until)) == Some((join, listedAt, leftAt))
      )
    }

  private def testARejoinListedLaterEndsTheOldRowAtItsRoster =
    test("a rejoin listed in the future ends the old row at the roster that listed it") {
      val oldRow = ClubMember.joined(clubId = clubId, playerId = pid1, since = Times.t0)
      for {
        _        <- seedDb(players = List(activePlayer(pid1, "bob")), members = List(oldRow))
        _        <- ClubRosterCoverage.observe(clubId, Times.t1)
        join     <- aJoinStillToCome(Duration.ofDays(1))
        result   <- reconcileWith(clubRoutes(List("bob" -> join), Map(profileOf(pid1, "bob"))), RunTrigger.Cli)
        listedAt <- coveredUntil
        rows     <- ClubMember.selectClub(clubId)
      } yield assertTrue(
        rows.toSet == Set(
          oldRow.copy(lastSeen = Some(Times.t1), until = listedAt),
          ClubMember.listed(clubId, pid1, since = join, seenAt = listedAt.get, previousRosterOption = Some(Times.t1))
        ),
        result.changes.flatMap(_.changes) == Chunk(
          Rejoined(listedAt.get, PreviousMembership.Recorded(lastSeen = Times.t1, until = listedAt.get), Some(join))
        )
      )
    }

  /** The row began, by the roster that listed it, before the last report, which is what makes this a reopening. */
  private def testAReopeningIsNamedThoughItsListedJoinIsToCome =
    test("a reopening another job recorded is named as one, though its membership's listed join is still to come") {
      val olga = Player(pid4, Times.t0, Username("olga"), Closed, None, Times.t0)
      for {
        _    <- deleteRuns
        join <- aJoinStillToCome(Duration.ofDays(1))
        hidden = ClubMember.listed(clubId, pid4, since = join, seenAt = Times.t0, None).hidden(Times.t1)
        routes = clubRoutes(roster = List("olga" -> join), profiles = Map(profileOf(pid4, "olga")))
        _        <- seedDb(players = List(olga), members = List(hidden))
        _        <- reportedAfterTheFixtures
        _        <- reconcileWith(routes, RunTrigger.Dependency)
        reopened <- Player.selectId(pid4)
        result   <- reconcileWith(routes, RunTrigger.Cli)
      } yield assertTrue(
        result.rosterMovement.gains == Set(pid4),
        result.changes.flatMap(_.changes).toList == reopened.toList.map(p => StatusChange(p.since, Closed, Active))
      )
    }

  private def testAnotherJobsReconcileWarnsOfARefusedPlayer =
    test("a reconcile another job runs warns of a refused player, naming them and why") {
      for {
        _      <- seedRitasOverlap(rita)
        _      <- reconcileWith(ritaListedAt(Times.t2), RunTrigger.Dependency)
        logged <- ZTestLogger.logOutput
        warnings = logged.filter(_.logLevel == LogLevel.Warning).map(_.message())
      } yield assertTrue(
        warnings == List(
          s"[MEMBERSHIP NOT RECORDED] rita — this run saw [REJOINED] at ${Times.t2} — previous membership last seen " +
            s"at ${Times.t1}; recording it would overlap their memberships from ${Times.t0} and from ${Times.t2} — " +
            "our record is kept and the rest of the club saved; this repeats each run until the roster changes or " +
            "the record is corrected by hand, and is worth an issue if it persists"
        )
      )
    }.provideSomeLayer[PostgresClient & BodyStore & ProgressDisplay](ZTestLogger.default)

  private def testAMembershipReconcileListsARefusedPlayerOnce =
    test("a Membership reconcile counts a refused player and lists them once, under their section") {
      val routes = ritaListedAt(Times.t2)
      for {
        _      <- seedRitasOverlap(rita)
        client <- TestChessComClientSupport.fakeClient(routes)
        _ <- MembershipApp
          .reconcileAndReport(
            club = namedClub,
            trigger = RunTrigger.Cli,
            jobRunIdOption = None
          )
          .provideSomeLayer[ProgressDisplay & PostgresClient](ZLayer.succeed(client))
        logged <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        logged.contains("Not recorded:         1"),
        logged.exists(_.startsWith("[MEMBERSHIP NOT RECORDED] — ")),
        logged.count(_.contains("rita — this run saw [REJOINED]")) == 1
      )
    }.provideSomeLayer[PostgresClient & BodyStore & ProgressDisplay](ZTestLogger.default)

  // --- A former member's join, in each report ---

  private val ritasRejoin =
    Rejoined(ts = Times.t2, previous = PreviousMembership.Recorded(lastSeen = Times.t0, until = Times.t1), None)

  private def testARejoinReadsTheSameInBothReports =
    test("a former member who rejoins is [REJOINED] in a reconcile's report as in the date-range report") {
      val ended  = endedRow(playerId = pid5, since = Times.t0, until = Times.t1)
      val routes = ritaListedAt(Times.t2)
      for {
        _      <- seedDb(players = List(rita), members = List(ended))
        result <- reconcileWith(routes, RunTrigger.Cli)
        report <- MembershipReport.report(namedClub, ReportRange(Times.t2, Some(Times.t3)))
      } yield assertTrue(
        result.changes.flatMap(_.changes) == Chunk(ritasRejoin),
        report.summaries.flatMap(_.changes) == List(ritasRejoin)
      )
    }

  private def testARejoinADependencySawIsReportedAsARejoin =
    test("a former member's rejoin another job's reconcile saw is reported as a rejoin by the next membership run") {
      val ended  = endedRow(playerId = pid5, since = Times.t0, until = Times.t1)
      val routes = ritaListedAt(Times.t2)
      for {
        _      <- deleteRuns
        _      <- seedDb(players = List(rita), members = List(ended))
        _      <- completedRun(startedAt = Times.t1, completedAt = Times.t1.plusSeconds(60))
        _      <- reconcileWith(routes, RunTrigger.Dependency)
        result <- reconcileWith(routes, RunTrigger.Cli)
      } yield assertTrue(result.changes.flatMap(_.changes) == Chunk(ritasRejoin))
    }

  // ==========================================================================
  // Suite: a report on dates (end-to-end)
  // ==========================================================================

  private def suiteReportRange = suite("reportRange (end-to-end)")(
    testSinceAloneReconcilesAndReportsUpToNow,
    testARangeARunCoversIsReportedWithoutReconciling,
    testARangeNoRunCoversReconcilesFirst,
    testStaleCheckIgnoresAFailedRun,
    testADateRangeReportLeavesTheBaselineAlone,
    testADateRangeReportNamesTheRenameItsReconcileRecorded,
    testARenameAfterTheRangeIsNamedByTheNextPlainReport,
    testADateRangeReportAfterAClubRenameUsesTheNewName
  ).provideSomeLayer[PostgresClient & BodyStore & ProgressDisplay](ZTestLogger.default)

  /** Runs a date-range report against `routes`, and returns the messages it logged. */
  private def reportRangeWith(
    routes: Routes[Any, Response],
    since: Instant,
    until: Option[Instant]
  ) =
    for {
      client <- TestChessComClientSupport.fakeClient(routes)
      _ <- MembershipApp
        .reportRange(
          club = namedClub,
          range = ReportRange(since, until),
          jobRunIdOption = None
        )
        .provideSomeLayer[ProgressDisplay & PostgresClient](ZLayer.succeed(client))
      logged <- ZTestLogger.logOutput
    } yield logged.map(_.message()).toList

  private def headerOf(logged: List[String]): Option[String] = logged.find(_.startsWith("=== Report for "))

  private val completedTriggers =
    connectZIO {
      sql"""SELECT trigger FROM membership_run WHERE club_id = $clubId AND completed_at IS NOT NULL
            ORDER BY run_id""".query[RunTrigger].run().toList
    }

  // Alice has been in since t0, and the roster shows that bob joined at t2.
  private val bobJoined = clubRoutes(
    roster = List("alice" -> Times.t0, "bob" -> Times.t2),
    profiles = Map(profileOf(pid0, "alice"), profileOf(pid1, "bob"))
  )

  private def seedAlice =
    deleteRuns *> seedDb(players = List(activePlayer(pid0, "alice")), members = List(openRow(pid0)))

  private def testSinceAloneReconcilesAndReportsUpToNow =
    test("--since alone reconciles and reports up to now") {
      for {
        _        <- seedAlice
        before   <- Clock.instant
        logged   <- reportRangeWith(bobJoined, since = Times.t1, until = None)
        triggers <- completedTriggers
        end = headerOf(logged).map(_.stripPrefix(s"=== Report for test-club from ${Times.t1} to ").stripSuffix(" ==="))
      } yield assertTrue(
        triggers == List(RunTrigger.Dependency),
        end.exists(text => !Instant.parse(text).isBefore(before)),
        logged.contains("Members: 1 → 2 (+1)"),
        logged.contains(s"  bob — at ${Times.t2}")
      )
    }

  private def testARangeARunCoversIsReportedWithoutReconciling =
    test("a range a completed run already covers, even one that started at its end, is reported without reconciling") {
      for {
        _        <- seedAlice
        _        <- completedRun(startedAt = Times.t3, completedAt = Times.t3.plusSeconds(60))
        logged   <- reportRangeWith(bobJoined, since = Times.t1, until = Some(Times.t3))
        triggers <- completedTriggers
      } yield assertTrue(
        triggers == List(RunTrigger.Cli),
        headerOf(logged).contains(s"=== Report for test-club from ${Times.t1} to ${Times.t3} ==="),
        logged.contains("No changes")
      )
    }

  private def testARangeNoRunCoversReconcilesFirst =
    test("a range that ends after the last completed run started is reconciled first") {
      for {
        _        <- seedAlice
        _        <- completedRun(startedAt = Times.t2, completedAt = Times.t3.plusSeconds(60))
        logged   <- reportRangeWith(bobJoined, since = Times.t1, until = Some(Times.t3))
        triggers <- completedTriggers
      } yield assertTrue(
        triggers == List(RunTrigger.Cli, RunTrigger.Dependency),
        logged.contains(s"  bob — at ${Times.t2}")
      )
    }

  private def testStaleCheckIgnoresAFailedRun =
    test("a report reconciles first when the only run newer than its end failed") {
      for {
        _        <- seedAlice
        _        <- completedRun(startedAt = Times.t0, completedAt = Times.t0.plusSeconds(60))
        _        <- MembershipRun.insert(clubId, RunTrigger.Cli, Times.t3, None)
        _        <- reportRangeWith(bobJoined, since = Times.t1, until = Some(Times.t2))
        triggers <- completedTriggers
      } yield assertTrue(triggers == List(RunTrigger.Cli, RunTrigger.Dependency))
    }

  private def testADateRangeReportLeavesTheBaselineAlone =
    test(
      "a date-range report leaves the next plain report's baseline alone, so a join before its range is still named"
    ) {
      for {
        _      <- seedAlice
        _      <- completedRun(startedAt = Times.t1, completedAt = Times.t1.plusSeconds(60))
        logged <- reportRangeWith(bobJoined, since = Times.t3, until = None)
        plain  <- reconcileWith(bobJoined, RunTrigger.Api)
      } yield assertTrue(
        logged.contains("No changes"),
        plain.changes.map(summary => (summary.playerId, summary.changes.toList)) ==
          Chunk((pid1, List(JoinedClub(Times.t2, None))))
      )
    }

  private def testADateRangeReportNamesTheRenameItsReconcileRecorded =
    test("a date-range report names a sitting member's rename that its own reconcile recorded") {
      for {
        _         <- seedAlice
        logged    <- reportRangeWith(aliceRenamed, since = Times.t3, until = None)
        renamedAt <- lastRenameOf(pid0)
      } yield assertTrue(
        logged.contains("[USERNAME CHANGED]"),
        logged.contains(s"  alice → alice-new — by $renamedAt")
      )
    }

  private def testARenameAfterTheRangeIsNamedByTheNextPlainReport =
    test("a rename a date-range report's reconcile recorded after the range's end is named by the next plain report") {
      for {
        _         <- seedAlice
        _         <- completedRun(startedAt = Times.t1, completedAt = Times.t1.plusSeconds(60))
        seeded    <- PlayerName.selectPlayers(List(pid0))
        logged    <- reportRangeWith(aliceRenamed, since = Times.t2, until = Some(Times.t3))
        renamedAt <- lastRenameOf(pid0)
        plain     <- reconcileWith(aliceRenamed, RunTrigger.Api)
      } yield assertTrue(
        seeded.size == 1,
        logged.contains("No changes"),
        plain.changes.flatMap(_.changes) == Chunk(aliceToNew(renamedAt))
      )
    }

  private def testADateRangeReportAfterAClubRenameUsesTheNewName =
    test("a date-range report whose reconcile finds the club renamed is headed by its new name") {
      val renamed: Routes[Any, Response] = Routes(
        Method.GET / "pub" / "club" / string("slug") / "members" -> handler { (_: String, _: Request) =>
          Response.json(apiClubMembersJson(Nil))
        },
        Method.GET / "pub" / "club" / string("slug") -> handler { (_: String, _: Request) =>
          Response.json(apiClubJson(ClubId.unwrap(clubId), "renamed-club"))
        }
      )
      for {
        _      <- deleteRuns
        _      <- seedDb()
        logged <- reportRangeWith(renamed, since = Times.t1, until = None)
      } yield assertTrue(headerOf(logged).exists(_.startsWith("=== Report for renamed-club from ")))
    }

  // ==========================================================================
  // Suite: the rules on a player's rows (DB)
  // ==========================================================================

  private def suiteRowRules = suite("the rules on a player's rows (DB)")(
    test("the row rules refuse exactly what the database refuses, whatever rows are drawn") {
      seedDb(players = List(listedAlice)) *>
        check(MembershipGen.anyRows(clubId = clubId, playerId = pid0)) { rows =>
          for {
            _     <- connectZIO(sql"DELETE FROM club_member WHERE club_id = $clubId".update.run())
            saved <- ClubMember.insertBatch(rows).exit
          } yield assertTrue(saved.isSuccess == MemberRows(rows).conflict.isEmpty)
        }
    }
  )

  // ==========================================================================
  // Suite: report (DB)
  // ==========================================================================

  private def suiteReport = suite("report (DB)")(
    testReportReadsStatusAndNameHistories,
    testReportInfersFromBoardsAndCountsFromRows,
    testAnOpenEndedReportReachesANameDatedAfterOurClock,
    testAnOpenEndedReportReachesAJoinDatedAfterOurClock,
    testARangeReportDatesAJoinFromItsStart
  )

  /** Chess.com lists the join 8 hours after the roster that listed it (ADR 0038). */
  private def testARangeReportDatesAJoinFromItsStart =
    test("a date-range report counts and dates a join from its start") {
      val listedJoin = Times.t2.plus(Duration.ofHours(8))
      val row        = ClubMember.listed(clubId, pid0, since = listedJoin, seenAt = Times.t2, Some(Times.t1))
      for {
        _      <- seedDb(players = List(activePlayer(pid0, "alice")), members = List(row))
        result <- MembershipReport.report(namedClub, ReportRange(Times.t1, Some(Times.t2.plus(Duration.ofHours(1)))))
      } yield assertTrue(
        result.summaries.flatMap(_.changes) == List(JoinedClub(Times.t2, Some(listedJoin))),
        result.memberCountAtStart == 0,
        result.memberCountAtEnd == 1
      )
    }

  private def testAnOpenEndedReportReachesAJoinDatedAfterOurClock =
    test("a report without an end names and counts a join Chess.com dated after our clock") {
      for {
        now <- Clock.instant
        joinedAt = now.truncatedTo(ChronoUnit.SECONDS).plusSeconds(3600)
        _ <- seedDb(players = List(activePlayer(pid0, "alice")), members = List(openRow(pid0).copy(since = joinedAt)))
        result <- MembershipReport.report(namedClub, ReportRange(Times.t3, None))
      } yield assertTrue(
        result.summaries.flatMap(_.changes) == List(JoinedClub(joinedAt, None)),
        result.memberCountAtStart == 0,
        result.memberCountAtEnd == 1
      )
    }

  private def testAnOpenEndedReportReachesANameDatedAfterOurClock =
    test("a report without an end names a rename the database's clock dated after ours") {
      for {
        _   <- seedDb(players = List(activePlayer(pid0, "alice")), members = List(openRow(pid0)))
        now <- Clock.instant
        renamedAt = now.truncatedTo(ChronoUnit.SECONDS).plusSeconds(3600)
        _ <- connectZIO {
          sql"UPDATE player_name SET until = $renamedAt WHERE player_id = $pid0".update.run()
          sql"INSERT INTO player_name (player_id, username, since) VALUES ($pid0, 'alice-new', $renamedAt)".update.run()
        }
        result <- MembershipReport.report(namedClub, ReportRange(Times.t3, None))
      } yield assertTrue(
        result.summaries.flatMap(_.changes) ==
          List(UsernameChange(renamedAt, Username("alice"), Username("alice-new")))
      )
    }

  // The report reads statuses from `player_snapshot` and `player`, and names from `player_name` (#254 step 5b): a
  // closure followed by a rename keeps the closure's date, and the rename is dated when it was recorded.
  private def testReportReadsStatusAndNameHistories =
    test("report dates a status change and a later rename each from its own history") {
      val member  = Player(pid0, Times.t0, Username("hal-old"), Active, None, Times.t0)
      val renamed = Username("hal-new")
      for {
        _ <- seedDb(
          players = List(member),
          members = List(ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t1))
        )
        _         <- withTransaction(PlayerUpdater.archiveAndUpdate(member, member.username, Closed, None, Times.t2))
        closed    <- Player.selectId(pid0).someOrFailException
        _         <- withTransaction(PlayerUpdater.archiveAndUpdate(closed, renamed, Closed, None, Times.t3))
        renamedAt <- PlayerName.selectPlayers(List(pid0)).map(_.last.since)
        result    <- MembershipReport.report(namedClub, ReportRange(Times.t0, Some(renamedAt.plusSeconds(1))))
      } yield assertTrue(
        result.summaries.map(_.username) == List(renamed),
        result.summaries.flatMap(_.changes) == List(
          JoinedClub(Times.t1, None),
          StatusChange(Times.t2, Active, Closed),
          UsernameChange(renamedAt, member.username, renamed)
        )
      )
    }

  /** Kim played twice for the club before joining it, Lee's account closed while a member, and Mo played for it once
    * before the range.
    */
  private def testReportInfersFromBoardsAndCountsFromRows =
    test("report lists a membership its boards show, a rejoin after it, and counts each change its events give") {
      val kim    = Player(pid1, Times.t0, Username("kim"), Active, None, Times.t0)
      val lee    = Player(pid4, Times.t0, Username("lee"), Closed, None, Times.t2)
      val mo     = Player(pid5, Times.t0, Username("mo"), Active, None, Times.t0)
      val kimRow = ClubMember.joined(clubId = clubId, playerId = pid1, since = Times.t2)
      val leeRow = ClubMember.joined(clubId = clubId, playerId = pid4, since = Times.t0).hidden(Times.t2)
      val played = List(Times.t1, Times.t1.plusSeconds(3600))
      val boards = played.map(pid1 -> _) :+ (pid5 -> Times.t0)
      val matches = connectZIO {
        boards.zipWithIndex.foreach { case ((playerId, startTime), i) =>
          val matchId = 931_101L + i
          sql"""INSERT INTO club_match (match_id, name, status, time_class, start_time, boards, team1_club_id,
                  team1_score_x2, team2_club_id, team2_score_x2, fetched_at)
                VALUES ($matchId, 'A match', 'Finished', 'Daily', $startTime, 1, $clubId, 2, NULL, 2, now())"""
            .update.run()
          sql"""INSERT INTO club_match_board (match_id, board, team1_player_id, team1_fair_play, team2_player_id,
                  team2_fair_play, team1_score_x2, team2_score_x2)
                VALUES ($matchId, 1, $playerId, false, NULL, false, 2, 2)""".update.run()
        }
      }
      (for {
        _      <- seedDb(players = List(kim, lee, mo), members = List(kimRow, leeRow))
        _      <- matches
        result <- MembershipReport.report(namedClub, ReportRange(Times.t1, Some(Times.t3)))
      } yield {
        val previous = PreviousMembership.Inferred(firstMatch = played.head, lastMatch = played.last)
        assertTrue(
          result.inferred == List(
            InferredMember(
              username = Username("kim"),
              membership = InferredMembership(
                playerId = pid1,
                firstMatch = played.head,
                lastMatch = played.last,
                matches = 2
              )
            )
          ),
          result.summaries.flatMap(_.changes).toSet ==
            Set(Rejoined(ts = Times.t2, previous = previous, None), AccountClosed(Times.t2, Closed)),
          result.memberCountAtStart == 1,
          result.memberCountAtEnd == 1
        )
      }).ensuring(TestDbCleanup.clearMatches.orDie)
    }
}
