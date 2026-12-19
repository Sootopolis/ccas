package ccas.analysis.apps.membership

import java.time.{Duration, Instant}

import zio.Chunk
import zio.test.{assertTrue, check, Gen, Spec, TestAspect, ZIOSpecDefault}

import TestMembershipAppSupport.*

import ccas.analysis.apps.membership.MembershipChange.*
import ccas.analysis.apps.membership.MembershipChange.MemberChange.*
import ccas.analysis.apps.membership.MembershipReport.InferredMember
import ccas.analysis.tables.{ClubMember, MembershipStanding, Player, PlayerName, PlayerSnapshot}
import ccas.api.misc.enums.PlayerStatusCategory.{Abuse, Active, Closed, Fairplay, Unknown}
import ccas.api.misc.subtypes.Username

object TestMembershipAppPure extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = suite("TestMembershipAppPure")(
    suiteClassifyFromDb,
    suiteRosterMovement,
    suiteUnnamedMoves,
    suiteUnnamedRenames,
    suiteMergeResults,
    suiteReconcileReport,
    suiteDateRangeReport,
    suiteClose
  ) @@ TestAspect.sequential

  // ==========================================================================
  // Suite A: classifyFromDb (pure)
  // ==========================================================================

  private def suiteClassifyFromDb = suite("classifyFromDb")(
    testEmptyInputs,
    testMemberSinceInRangeNoSnapshots,
    testMemberSinceInRangeWithSnapshots,
    testMemberSinceInRangeWithClosedMembership,
    testLaterMembershipIsNotAPriorOne,
    testJoinAfterAnInferredMembershipIsARejoin,
    testRejoinNamesTheLatestPreviousMembership,
    testMemberUntilInRangeActiveSnap,
    testMemberUntilInRangeClosedSnap,
    testAClosureOnAnEndedRowIsDatedByItsLastSighting,
    testMemberUntilInRangeNoSnapshot,
    testHiddenRowIsAClosureWhenLastSeen,
    testHiddenRowOfAReopenedAccountIsStillAClosure,
    testTwoSnapsWithDifferentUsernames,
    testTwoSnapsWithDifferentStatuses,
    testStatusChangeThenRename,
    testAllDatesOutsideRange,
    testASittingMembersRenameIsNamed,
    testASittingMembersReopeningIsNamed,
    testAFormerMembersRenameIsNotNamed
  )

  private def suiteRosterMovement = suite("rosterMovement")(
    test("gains and losses compare distinct player ids at the roster boundaries") {
      val movement = RosterMovement(before = Set(pid0, pid1), after = Set(pid1, pid2))
      assertTrue(
        movement.gains == Set(pid2),
        movement.losses == Set(pid0),
        movement.net == 0
      )
    },
    test("the active roster uses account status at the report boundary") {
      val members = Set(pid0, pid1, pid2)
      val states = List(
        PlayerSnapshot(pid0, Times.t0, Active, None),
        PlayerSnapshot(pid0, Times.t2, Closed, None),
        PlayerSnapshot(pid1, Times.t0, Closed, None),
        PlayerSnapshot(pid1, Times.t2, Active, None),
        PlayerSnapshot(pid2, Times.t0, Active, None)
      )
      val previous = RosterMovement.activeAt(members, states, Times.t1)
      val current  = RosterMovement.activeAt(members, states, Times.t3)
      val movement = RosterMovement(before = previous, after = current)
      assertTrue(
        previous == Set(pid0, pid2),
        current == Set(pid1, pid2),
        movement.gains == Set(pid1),
        movement.losses == Set(pid0)
      )
    }
  )

  private def suiteUnnamedMoves = suite("unnamedMoves")(
    test("a member whose move this run's own event names gets no second line") {
      val movement = RosterMovement(before = Set(pid1), after = Set(pid0))
      val changes = Chunk(
        MemberChangeSummary(pid0, Username("alice"), Chunk(JoinedClub(Times.t1, None))),
        MemberChangeSummary(pid1, Username("bob"), Chunk(LeftClub(Times.t1)))
      )
      val moves = MembershipClassify.unnamedMoves(movement, changes, noSettlement)
      assertTrue(moves.playerIds.isEmpty)
    },
    test("a rename alone does not name a move") {
      val movement = RosterMovement(before = Set(pid1), after = Set(pid0))
      val changes = Chunk(
        MemberChangeSummary(
          pid0,
          Username("alice"),
          Chunk(UsernameChange(Times.t1, Username("old-alice"), Username("alice")))
        ),
        MemberChangeSummary(
          pid1,
          Username("bob"),
          Chunk(UsernameChange(Times.t1, Username("old-bob"), Username("bob")))
        )
      )
      val moves = MembershipClassify.unnamedMoves(movement, changes, noSettlement)
      assertTrue(moves.gains == Set(pid0), moves.losses == Set(pid1))
    },
    test("a closure a club list found names the loss") {
      val movement = RosterMovement(before = Set(pid1), after = Set.empty)
      val moves    = MembershipClassify.unnamedMoves(movement, Chunk.empty, settlement)
      assertTrue(moves.playerIds.isEmpty)
    },
    test("each event names a gain, a loss, or neither") {
      val previous = PreviousMembership.Recorded(lastSeen = Times.t0, until = Times.t1)
      val gains = List(
        NewMember(Times.t1, None),
        JoinedClub(Times.t1, None),
        Rejoined(Times.t1, previous, None),
        Reopened(Times.t1, MembershipStanding.Hidden(Times.t0)),
        StatusChange(Times.t1, Closed, Active)
      )
      val losses = List(
        LeftClub(Times.t1),
        AccountClosed(Times.t1, Closed),
        Unresolvable(Times.t1, Username("old")),
        StatusChange(Times.t1, Active, Closed)
      )
      val neither =
        List(UsernameChange(Times.t1, Username("old"), Username("new")), StatusChange(Times.t1, Closed, Fairplay))
      assertTrue(
        gains.forall(change => change.gains && !change.loses),
        losses.forall(change => change.loses && !change.gains),
        neither.forall(change => !change.gains && !change.loses)
      )
    },
    test("a gain whose row began after the last report is a join, though the account was closed then") {
      val row    = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t2)
      val roster = emptyStoredRoster.copy(unlistedByPlayerId = Map(pid0 -> List(row)))
      val states = List(PlayerSnapshot(pid0, Times.t0, Closed, None), PlayerSnapshot(pid0, Times.t2, Active, None))
      val named = MembershipClassify.nameMoves(
        MembershipClassify.UnnamedMoves(gains = Set(pid0), losses = Set.empty),
        roster,
        states,
        Nil,
        previousReportAtOption = Some(Times.t1)
      )
      assertTrue(named.flatMap(_.changes) == Chunk(JoinedClub(Times.t2, None)))
    },
    test("a loss whose row is still open is named from the account's status, dated when it first closed") {
      val row    = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0)
      val roster = emptyStoredRoster.copy(unlistedByPlayerId = Map(pid0 -> List(row)))
      val states = List(
        PlayerSnapshot(pid0, Times.t0, Active, None),
        PlayerSnapshot(pid0, Times.t2, Closed, None),
        PlayerSnapshot(pid0, Times.t3, Closed, None)
      )
      val named = MembershipClassify.nameMoves(
        MembershipClassify.UnnamedMoves(gains = Set.empty, losses = Set(pid0)),
        roster,
        states,
        Nil,
        previousReportAtOption = Some(Times.t1)
      )
      assertTrue(named.flatMap(_.changes) == Chunk(StatusChange(Times.t2, Active, Closed)))
    }
  )

  private def testEmptyInputs = test("empty inputs") {
    val result = MembershipReport.classifyFromDb(clubId, Nil, Nil, Nil, Nil, ReportRange(Times.t0, Some(Times.t2)))
    assertTrue(result.isEmpty)
  }

  private def testMemberSinceInRangeNoSnapshots = test("member since in range, no prior snaps → NewMember") {
    val member = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t1)
    val result =
      MembershipReport.classifyFromDb(clubId, List(member), Nil, Nil, Nil, ReportRange(Times.t0, Some(Times.t2)))
    assertTrue(
      result.size == 1,
      result.head.playerId == pid0,
      result.head.changes.exists(_.isInstanceOf[NewMember])
    )
  }

  private def testMemberSinceInRangeWithSnapshots = test("member since in range, prior snaps exist → JoinedClub") {
    val member = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t1)
    val snap   = PlayerSnapshot(pid0, Times.t0, Active, None)
    val result =
      MembershipReport.classifyFromDb(clubId, List(member), Nil, List(snap), Nil, ReportRange(Times.t0, Some(Times.t2)))
    assertTrue(
      result.size == 1,
      result.head.changes.exists(_.isInstanceOf[JoinedClub])
    )
  }

  private def testMemberSinceInRangeWithClosedMembership =
    test("member since in range, prior closed membership → Rejoined, with when that membership ended") {
      val lastSeen = Times.t0.plusSeconds(3600)
      val oldMember = ClubMember(
        clubId = clubId,
        playerId = pid0,
        since = Times.t0,
        lastSeen = Some(lastSeen),
        until = Some(Times.t1),
        lastListed = None,
        firstSeen = None,
        lastAbsent = None
      )
      val newMember = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t2)
      val members   = List(oldMember, newMember)
      val result =
        MembershipReport.classifyFromDb(clubId, members, Nil, Nil, Nil, ReportRange(Times.t1, Some(Times.t3)))
      val previous = PreviousMembership.Recorded(lastSeen = lastSeen, until = Times.t1)
      assertTrue(result.size == 1, result.head.changes.contains(Rejoined(ts = Times.t2, previous = previous, None)))
    }

  private def testLaterMembershipIsNotAPriorOne =
    test("a join is a rejoin only of a membership that started before it") {
      def closed(since: Instant, until: Instant) = ClubMember(
        clubId = clubId,
        playerId = pid0,
        since = since,
        lastSeen = Some(since),
        until = Some(until),
        lastListed = None,
        firstSeen = None,
        lastAbsent = None
      )
      val members = List(closed(since = Times.t0, until = Times.t1), closed(since = Times.t2, until = Times.t3))
      val result =
        MembershipReport.classifyFromDb(clubId, members, Nil, Nil, Nil, ReportRange(Times.t0, Some(Times.t3)))
      val rejoins  = result.flatMap(_.changes.toList).collect { case r: Rejoined => r }
      val previous = PreviousMembership.Recorded(lastSeen = Times.t0, until = Times.t1)
      assertTrue(rejoins == List(Rejoined(ts = Times.t2, previous = previous, None)))
    }

  private def testJoinAfterAnInferredMembershipIsARejoin =
    test("a join after a membership inferred from matches → Rejoined, with when those matches were played") {
      val inferred = InferredMembership(playerId = pid0, firstMatch = Times.t0, lastMatch = Times.t1, matches = 3)
      val member   = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t2)
      val result = MembershipReport.classifyFromDb(
        clubId,
        List(member),
        List(inferred),
        Nil,
        Nil,
        ReportRange(Times.t1, Some(Times.t3))
      )
      val previous = PreviousMembership.Inferred(firstMatch = Times.t0, lastMatch = Times.t1)
      assertTrue(result.flatMap(_.changes) == List(Rejoined(ts = Times.t2, previous = previous, None)))
    }

  private def testRejoinNamesTheLatestPreviousMembership =
    test("a rejoin names the latest membership before it, recorded or inferred, and none after it") {
      val recorded = ClubMember(
        clubId = clubId,
        playerId = pid0,
        since = Times.t0,
        lastSeen = Some(Times.t0),
        until = Some(Times.t0.plusSeconds(3600)),
        lastListed = None,
        firstSeen = None,
        lastAbsent = None
      )
      val earlier  = InferredMembership(playerId = pid0, firstMatch = Times.t1, lastMatch = Times.t1, matches = 1)
      val later    = InferredMembership(playerId = pid0, firstMatch = Times.t3, lastMatch = Times.t3, matches = 1)
      val member   = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t2)
      val members  = List(recorded, member)
      val inferred = List(earlier, later)
      val result =
        MembershipReport.classifyFromDb(clubId, members, inferred, Nil, Nil, ReportRange(Times.t2, Some(Times.t2)))
      val previous = PreviousMembership.Inferred(firstMatch = Times.t1, lastMatch = Times.t1)
      assertTrue(result.flatMap(_.changes) == List(Rejoined(ts = Times.t2, previous = previous, None)))
    }

  private def testMemberUntilInRangeActiveSnap = test("member until in range, latest snap Active → LeftClub") {
    val member = ClubMember(
      clubId = clubId,
      playerId = pid0,
      since = Times.t0,
      lastSeen = Some(Times.t0),
      until = Some(Times.t1),
      lastListed = None,
      firstSeen = None,
      lastAbsent = None
    )
    val snap = PlayerSnapshot(pid0, Times.t0, Active, None)
    val result =
      MembershipReport.classifyFromDb(clubId, List(member), Nil, List(snap), Nil, ReportRange(Times.t0, Some(Times.t2)))
    assertTrue(
      result.size == 1,
      result.head.changes.exists(_.isInstanceOf[LeftClub])
    )
  }

  private def testMemberUntilInRangeClosedSnap = test("member until in range, latest snap Closed → AccountClosed") {
    val member = ClubMember(
      clubId = clubId,
      playerId = pid0,
      since = Times.t0,
      lastSeen = Some(Times.t0),
      until = Some(Times.t1),
      lastListed = None,
      firstSeen = None,
      lastAbsent = None
    )
    val snap = PlayerSnapshot(pid0, Times.t0, Closed, None)
    val result =
      MembershipReport.classifyFromDb(clubId, List(member), Nil, List(snap), Nil, ReportRange(Times.t0, Some(Times.t2)))
    assertTrue(
      result.size == 1,
      result.head.changes.exists(_.isInstanceOf[AccountClosed])
    )
  }

  private def testMemberUntilInRangeNoSnapshot = test("member until in range, no snapshot → Unresolvable") {
    val member = ClubMember(
      clubId = clubId,
      playerId = pid0,
      since = Times.t0,
      lastSeen = Some(Times.t0),
      until = Some(Times.t1),
      lastListed = None,
      firstSeen = None,
      lastAbsent = None
    )
    val result =
      MembershipReport.classifyFromDb(clubId, List(member), Nil, Nil, Nil, ReportRange(Times.t0, Some(Times.t2)))
    assertTrue(
      result.size == 1,
      result.head.changes.exists(_.isInstanceOf[Unresolvable])
    )
  }

  /** A closure hides the membership rather than ending it, dated when the player was last known in (ADR 0022). */
  private def testAClosureOnAnEndedRowIsDatedByItsLastSighting =
    test("an account closure on an ended row is dated by its last sighting, not by when a roster missed it") {
      val member =
        ClubMember(
          clubId,
          pid0,
          Times.t0,
          lastSeen = Some(Times.t0),
          until = Some(Times.t1),
          lastListed = None,
          firstSeen = None,
          lastAbsent = None
        )
      val snap = PlayerSnapshot(pid0, Times.t0, Closed, None)
      val result = MembershipReport.classifyFromDb(
        clubId,
        List(member),
        Nil,
        List(snap),
        Nil,
        ReportRange(Times.t0, Some(Times.t2))
      )
      assertTrue(
        result.flatMap(_.changes).collect { case closure: AccountClosed => closure } ==
          List(AccountClosed(Times.t0, Closed))
      )
    }

  private def testHiddenRowIsAClosureWhenLastSeen =
    test("a row a closed account hides, last seen in range → AccountClosed then, not LeftClub") {
      val member = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0).hidden(Times.t1)
      val states = List(PlayerSnapshot(pid0, Times.t0, Active, None), PlayerSnapshot(pid0, Times.t2, Closed, None))
      val result =
        MembershipReport.classifyFromDb(clubId, List(member), Nil, states, Nil, ReportRange(Times.t1, Some(Times.t3)))
      val ends = result.flatMap(_.changes.toList).collect { case end @ (_: AccountClosed | _: LeftClub) => end }
      assertTrue(ends == List(AccountClosed(Times.t1, Closed)))
    }

  /** The count drops at the row's `lastSeen` until a roster reopens it, so the closure stays reported until then. */
  private def testHiddenRowOfAReopenedAccountIsStillAClosure =
    test("a row still hidden though its account has reopened still reports the closure that hid it") {
      val member = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0).hidden(Times.t1)
      val states = List(PlayerSnapshot(pid0, Times.t2, Closed, None), PlayerSnapshot(pid0, Times.t3, Active, None))
      val result =
        MembershipReport.classifyFromDb(clubId, List(member), Nil, states, Nil, ReportRange(Times.t1, Some(Times.t3)))
      val closures = result.flatMap(_.changes).collect { case closure: AccountClosed => closure }
      assertTrue(closures == List(AccountClosed(Times.t1, Closed)))
    }

  private def testTwoSnapsWithDifferentUsernames = test("a rename in range with no status change → UsernameChange") {
    val member = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0)
    val snap   = PlayerSnapshot(pid0, Times.t0, Active, None)
    val names = List(
      PlayerName(pid0, Username("alice-old"), Times.t0, Some(Times.t1)),
      PlayerName(pid0, Username("alice-new"), Times.t1, None)
    )
    val result = MembershipReport.classifyFromDb(
      clubId,
      List(member),
      Nil,
      List(snap),
      names,
      ReportRange(Times.t0, Some(Times.t2))
    )
    assertTrue(
      result.size == 1,
      result.head.username == Username("alice-new"),
      result.head.changes == Chunk(
        NewMember(Times.t0, None),
        UsernameChange(Times.t1, Username("alice-old"), Username("alice-new"))
      )
    )
  }

  private def testTwoSnapsWithDifferentStatuses = test("two snaps in range, different statuses → StatusChange") {
    val member = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0)
    val snap1  = PlayerSnapshot(pid0, Times.t0, Active, None)
    val snap2  = PlayerSnapshot(pid0, Times.t1, Closed, None)
    val result = MembershipReport.classifyFromDb(
      clubId,
      List(member),
      Nil,
      List(snap1, snap2),
      Nil,
      ReportRange(Times.t0, Some(Times.t2))
    )
    assertTrue(
      result.size == 1,
      result.head.changes.exists(_.isInstanceOf[StatusChange])
    )
  }

  // The rename archives the Closed state it interrupts (`PlayerUpdater`), so the closure keeps its own date rather than
  // being read as starting at the rename.
  private def testStatusChangeThenRename = test("a status change, then a rename → each reported when it happened") {
    val member = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0)
    val states = List(
      PlayerSnapshot(pid0, Times.t0, Active, None),
      PlayerSnapshot(pid0, Times.t1, Closed, None),
      PlayerSnapshot(pid0, Times.t2, Closed, None)
    )
    val names = List(
      PlayerName(pid0, Username("before"), Times.t0, Some(Times.t2)),
      PlayerName(pid0, Username("after"), Times.t2, None)
    )
    val result =
      MembershipReport.classifyFromDb(clubId, List(member), Nil, states, names, ReportRange(Times.t0, Some(Times.t3)))
    assertTrue(
      result.map(_.changes) == List(
        Chunk(
          NewMember(Times.t0, None),
          StatusChange(Times.t1, Active, Closed),
          UsernameChange(Times.t2, Username("before"), Username("after"))
        )
      )
    )
  }

  private def testAllDatesOutsideRange = test("all dates outside range → empty list") {
    val member = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0)
    val snap   = PlayerSnapshot(pid0, Times.t0, Active, None)
    val result =
      MembershipReport.classifyFromDb(clubId, List(member), Nil, List(snap), Nil, ReportRange(Times.t2, Some(Times.t3)))
    assertTrue(result.isEmpty)
  }

  /** Alice, who became alice-new at `at`. */
  private def renamedAt(at: Instant) =
    List(
      PlayerName(pid0, Username("alice"), Times.t0, Some(at)),
      PlayerName(pid0, Username("alice-new"), at, None)
    )

  private def testASittingMembersRenameIsNamed =
    test("a sitting member's rename in the range is named, and one outside it is not") {
      val member = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0)
      def changes(at: Instant) =
        MembershipReport
          .classifyFromDb(clubId, List(member), Nil, Nil, renamedAt(at), ReportRange(Times.t2, Some(Times.t3)))
          .flatMap(_.changes)
      assertTrue(
        changes(Times.t2) == List(UsernameChange(Times.t2, Username("alice"), Username("alice-new"))),
        changes(Times.t1).isEmpty,
        changes(Times.t3.plusSeconds(1)).isEmpty
      )
    }

  private def testASittingMembersReopeningIsNamed =
    test("a sitting member's account reopening in the range is named") {
      val member = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0)
      val states = List(PlayerSnapshot(pid0, Times.t1, Closed, None), PlayerSnapshot(pid0, Times.t2, Active, None))
      val result =
        MembershipReport.classifyFromDb(clubId, List(member), Nil, states, Nil, ReportRange(Times.t2, Some(Times.t3)))
      assertTrue(result.flatMap(_.changes) == List(StatusChange(Times.t2, Closed, Active)))
    }

  private def testAFormerMembersRenameIsNotNamed =
    test("a member who left, or whose account closed, before the range is not named for a later rename") {
      val ended =
        ClubMember(
          clubId,
          pid0,
          Times.t0,
          lastSeen = Some(Times.t0),
          until = Some(Times.t1),
          lastListed = None,
          firstSeen = None,
          lastAbsent = None
        )
      val hidden = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0).hidden(Times.t1)
      def named(row: ClubMember) =
        MembershipReport.classifyFromDb(
          clubId,
          List(row),
          Nil,
          Nil,
          renamedAt(Times.t3),
          ReportRange(Times.t2, Some(Times.t3))
        )
      assertTrue(named(ended).isEmpty, named(hidden).isEmpty)
    }

  private def suiteUnnamedRenames = {
    def held(name: String, since: Instant, until: Option[Instant]) = PlayerName(pid0, Username(name), since, until)
    def renamed(at: Instant, from: String, to: String) =
      UsernameChange(at, oldUsername = Username(from), newUsername = Username(to))
    // Unordered, as no caller has to sort them.
    val toAndFro = List(
      held("bob", Times.t3, None),
      held("alice", Times.t0, Some(Times.t1)),
      held("bob", Times.t1, Some(Times.t2)),
      held("alice", Times.t2, Some(Times.t3))
    )
    def renamesNamed(since: Instant, until: Instant, thisRun: Chunk[MemberChangeSummary]) =
      MembershipClassify.unnamedRenames(toAndFro, since = since, until = until, thisRun = thisRun).flatMap(_.changes)
    suite("unnamedRenames")(
      test("every rename since the last report is named but this run's own, the latest to the name it gives") {
        val first  = renamed(Times.t1, "alice", "bob")
        val second = renamed(Times.t2, "bob", "alice")
        val third  = renamed(Times.t3, "alice", "bob")
        assertTrue(
          renamesNamed(Times.t0, Times.t3, thisRun = Chunk.empty) == Chunk(first, second, third),
          renamesNamed(Times.t0, Times.t3, thisRun = summariesOf("bob" -> third)) == Chunk(first, second),
          // Another job renamed them again before this run saved.
          renamesNamed(Times.t0, Times.t3, thisRun = summariesOf("alice" -> second)) == Chunk(first, third)
        )
      },
      test("a rename at the previous mark is not named, and one at this report's mark is") {
        assertTrue(
          renamesNamed(Times.t1, Times.t2, thisRun = Chunk.empty) == Chunk(renamed(Times.t2, "bob", "alice"))
        )
      }
    )
  }

  // ==========================================================================
  // Suite B: mergeResults (pure)
  // ==========================================================================

  private def suiteMergeResults = suite("mergeResults")(
    testConcatenatesPhaseBAndPhaseCFields
  )

  private def testConcatenatesPhaseBAndPhaseCFields = test("concatenates PhaseBResult and PhaseCResult fields") {
    val bChange  = MemberChangeSummary(pid0, Username("alice"), Chunk(NewMember(Times.t1, None)))
    val cChange  = MemberChangeSummary(pid1, Username("bob"), Chunk(LeftClub(Times.t1)))
    val bPlayer  = Player(pid0, Times.t0, Username("alice"), Active, None, Times.t0)
    val bUpdated = Player(pid0, Times.t0, Username("alice"), Active, None, Times.t1)
    val cUpdated = Player(pid1, Times.t0, Username("bob"), Closed, None, Times.t1)
    val ritasRow = ClubMember.joined(clubId = clubId, playerId = pid5, since = Times.t0)

    val bUnsettled =
      UnsettledJoin(playerId = pid5, username = Username("rita"), joinedAt = Times.t0, latest = ritasRow)
    val refused = RefusedMembershipVerdict(
      playerId = pid5,
      username = Username("rita"),
      conflict = MemberRowConflict.SameStart(ritasRow),
      unreported = Chunk.empty
    )
    val bUnread = UnreadEntry(Username("sid"), Times.t0, candidateOption = None, reason = "a reason")
    val phaseB = nothingListed.copy(
      changes = Chunk(bChange),
      newPlayers = Chunk(bPlayer),
      updatedPlayers = Chunk(bUpdated),
      unsettledJoins = Chunk(bUnsettled),
      unread = Chunk(bUnread)
    )
    val phaseC = nothingDisappeared.copy(changes = Chunk(cChange), updatedPlayers = Chunk(cUpdated))
    val result = MembershipApp.mergeResults(
      clubId = clubId,
      b = phaseB,
      c = phaseC,
      settlement = noSettlement,
      refused = Chunk(refused),
      rosterMovement = noMovement,
      startedAt = Times.t0,
      completedAt = Times.t1,
      externalChanges = Chunk.empty
    )

    assertTrue(
      result.changes == Chunk(bChange, cChange),
      result.newPlayers == Chunk(bPlayer),
      result.updatedPlayers == Chunk(bUpdated, cUpdated),
      result.unsettledJoins == Chunk(bUnsettled),
      result.unread == Chunk(bUnread),
      result.refused == Chunk(refused)
    )
  }

  // ==========================================================================
  // The reconcile report (pure)
  // ==========================================================================

  /** erin's ended row hidden at t2; finn's membership opened hidden at t1; gina unsettled. */
  private val settlement = ClosedAccountClubs.Settlement(
    hidden = Chunk(
      ClosedAccountClubs.Hidden(
        username = Username("erin"),
        row = ClubMember.joined(clubId = clubId, playerId = pid1, since = Times.t0).hidden(Times.t2),
        status = Closed
      )
    ),
    opened = Chunk(
      ClosedAccountClubs.Opened(
        username = Username("finn"),
        row = ClubMember.joined(clubId = clubId, playerId = pid2, since = Times.t0).hidden(Times.t1),
        status = Closed
      )
    ),
    unsettled = Chunk(ClosedAccountClubs.Unsettled(pid3, Username("gina"), "a reason"))
  )

  private def reconciliation(
    changes: Chunk[MemberChangeSummary],
    settlement: ClosedAccountClubs.Settlement
  ) = ReconciliationResult(
    clubId = clubId,
    changes = changes,
    newPlayers = Chunk.empty,
    updatedPlayers = Chunk.empty,
    unsettledJoins = Chunk.empty,
    unread = Chunk.empty,
    refused = Chunk.empty,
    settlement = settlement,
    rosterMovement = noMovement,
    startedAt = Times.t0,
    completedAt = Times.t1
  )

  private val noMovement = RosterMovement(before = Set.empty, after = Set.empty)

  private def suiteReconcileReport = suite("reconcile report")(
    testClubListFindingsAreGroupedByEvent,
    testRosterSummaryCountsDistinctGainsAndLosses,
    testNoEventSectionsWhenNothingChanged,
    testAClosureIsDatedAfterItsLastSighting,
    testAStatusClosureShowsTheAccountStatus,
    testAChangeTheRunNoticedCarriesNoTime,
    testAChangeNoticedBeforeTheRunSaysByWhen,
    testAnUnsettledJoinHasItsSection,
    testARefusedPlayerHasASection,
    testARefusedReopeningIsNamedOnce,
    testARefusedReopeningIsNamedOnceBesideAnotherJobsChange,
    testAMemberBackOnTheRosterIsNamed,
    testAHiddenRowReopeningIsAnAccountReopening,
    testAnAccountReopeningIsNamedOnce,
    testAccountReopenedHasItsOwnSection,
    testAChangeOfClosureReasonNamesBothReasons
  )

  private def testClubListFindingsAreGroupedByEvent =
    test(
      "club-list findings appear under join and account-closed events"
    ) {
      val output = reconciliationText(reconciliation(Chunk.empty, settlement))
      assertTrue(
        output.endsWith(
          s"""[JOINED]
             |  finn — at ${Times.t0}
             |
             |[ACCOUNT CLOSED]
             |  finn — status: closed, after ${Times.t1}
             |  erin — status: closed, after ${Times.t2}
             |
             |[MEMBERSHIP NEEDS REVIEW]
             |  gina — a reason
             |""".stripMargin
        ),
        !output.contains("[CLUB LIST SETTLED]"),
        !output.contains("end undone")
      )
    }

  private def testRosterSummaryCountsDistinctGainsAndLosses =
    test(
      "the roster summary gives both rosters' sizes, the gains and the losses, and a closure is not reported as a leave"
    ) {
      val closed   = MemberChangeSummary(pid0, Username("alice"), Chunk(AccountClosed(Times.t2, Closed)))
      val movement = RosterMovement(before = Set(pid0), after = Set(pid1, pid2))
      val result   = reconciliation(Chunk(closed), noSettlement).copy(rosterMovement = movement)
      val output   = reconciliationText(result)
      assertTrue(
        output.contains("Active roster:        1 → 2 (+1)\n"),
        output.contains("Roster gains:         2\n"),
        output.contains("Roster losses:        1\n"),
        output.contains("[ACCOUNT CLOSED]\n  alice — "),
        !output.contains("[LEFT CLUB]"),
        !output.contains("Hidden memberships:")
      )
    }

  private def testAClosureIsDatedAfterItsLastSighting =
    test("an account closure a reconcile found is dated after its last sighting") {
      val closed = MemberChangeSummary(pid0, Username("alice"), Chunk(AccountClosed(Times.t2, Fairplay)))
      val output = reconciliationText(reconciliation(Chunk(closed), noSettlement))
      assertTrue(
        output.contains(s"[ACCOUNT CLOSED]\n  alice — status: closed for fair-play violations, after ${Times.t2}\n")
      )
    }

  private def testNoEventSectionsWhenNothingChanged =
    test("a run with no roster movement has zero gains and losses and no event sections") {
      val output = reconciliationText(reconciliation(Chunk.empty, noSettlement))
      assertTrue(
        output.contains("Roster gains:         0\n"),
        output.contains("Roster losses:        0\n"),
        !output.contains("[JOINED]"),
        !output.contains("[ACCOUNT CLOSED]")
      )
    }

  private def testAStatusClosureShowsTheAccountStatus =
    test("a status closure shows the account status") {
      val changes = summariesOf(
        "alice" -> StatusChange(Times.t2, Active, Closed),
        "bob"   -> StatusChange(Times.t2, Active, Fairplay),
        "carol" -> StatusChange(Times.t2, Active, Abuse)
      )
      val result = reconciliation(changes = changes, settlement = noSettlement)
      val output = reconciliationText(result)
      assertTrue(
        output.endsWith(
          """[ACCOUNT CLOSED]
            |  alice — status: closed
            |  bob — status: closed for fair-play violations
            |  carol — status: closed for abuse
            |""".stripMargin
        )
      )
    }

  /** One of each change that Chess.com gives no time for, noticed at `at`. */
  private def noticedChanges(at: Instant): List[(String, MemberChange)] =
    List(
      "alice" -> LeftClub(at),
      "bob"   -> StatusChange(at, Active, Closed),
      "carol" -> StatusChange(at, Closed, Active),
      "dave"  -> UsernameChange(at, Username("dave-old"), Username("dave")),
      "erin"  -> Unresolvable(at, Username("erin-old")),
      "finn"  -> StatusChange(at, Closed, Fairplay)
    )

  /** [[noticedChanges]] as a report that says by when each was noticed reads. */
  private def noticedByLines(at: Instant) =
    s"""[LEFT CLUB]
       |  alice — by $at
       |
       |[ACCOUNT CLOSED]
       |  bob — status: closed, by $at
       |
       |[ACCOUNT REOPENED]
       |  carol — by $at
       |
       |[USERNAME CHANGED]
       |  dave-old → dave — by $at
       |
       |[UNRESOLVED MEMBER]
       |  erin — by $at — old username: erin-old
       |
       |[ACCOUNT STATUS CHANGE]
       |  finn — by $at — closure reason changed from none shown to fair-play violations
       |""".stripMargin

  private val runStart = reconciliation(Chunk.empty, noSettlement).startedAt

  /** The report of a reconcile that began at [[runStart]], of changes noticed at `at`. */
  private def noticedReport(at: Instant) =
    reconciliationText(reconciliation(summariesOf(noticedChanges(at)*), noSettlement))

  private def testAChangeTheRunNoticedCarriesNoTime =
    test("a change the run noticed itself carries no time, even one from the moment the run started") {
      val expected =
        """[LEFT CLUB]
          |  alice
          |
          |[ACCOUNT CLOSED]
          |  bob — status: closed
          |
          |[ACCOUNT REOPENED]
          |  carol
          |
          |[USERNAME CHANGED]
          |  dave-old → dave
          |
          |[UNRESOLVED MEMBER]
          |  erin — old username: erin-old
          |
          |[ACCOUNT STATUS CHANGE]
          |  finn — closure reason changed from none shown to fair-play violations
          |""".stripMargin
      assertTrue(
        noticedReport(runStart).endsWith(expected),
        noticedReport(runStart.plusSeconds(1)).endsWith(expected)
      )
    }

  private def testAChangeNoticedBeforeTheRunSaysByWhen =
    test("a change another job noticed before the run started says by when") {
      val before = runStart.minusSeconds(1)
      assertTrue(noticedReport(before).endsWith(noticedByLines(before)))
    }

  private def testAnUnsettledJoinHasItsSection =
    test(
      "a join date Chess.com lists that our record contradicts is counted in the header and listed under " +
        "[JOIN DATE CONFLICT] with that date, the membership we hold, and whether they are counted"
    ) {
      val open   = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t2)
      val ended  = open.copy(playerId = pid1, since = Times.t2, lastSeen = Some(Times.t2), until = Some(Times.t3))
      val hidden = ClubMember.joined(clubId = clubId, playerId = pid2, since = Times.t3).hidden(Times.t3)
      val joins = Chunk(
        UnsettledJoin(playerId = pid0, username = Username("alice"), joinedAt = Times.t0, latest = open),
        UnsettledJoin(playerId = pid1, username = Username("bob"), joinedAt = Times.t1, latest = ended),
        UnsettledJoin(playerId = pid2, username = Username("carol"), joinedAt = Times.t2, latest = hidden)
      )
      val result = reconciliation(Chunk.empty, noSettlement).copy(unsettledJoins = joins)
      val output = reconciliationText(result)
      assertTrue(
        output.contains("Join date conflicts:  3\n"),
        output.contains(
          s"""[JOIN DATE CONFLICT] — our record is kept; this repeats each run until the roster changes or the record is corrected by hand
             |  alice — Chess.com lists them as joined at ${Times.t0}; we hold their membership from ${Times.t2}
             |  bob — Chess.com lists them as joined at ${Times.t1}; we hold their membership from ${Times.t2}, ended by ${Times.t3} and last seen ${Times.t2}, so they are not counted as a member
             |  carol — Chess.com lists them as joined at ${Times.t2}; we hold their membership from ${Times.t3}, account closed after ${Times.t3}
             |""".stripMargin
        )
      )
    }

  private def testARefusedPlayerHasASection =
    test(
      "a refused player is counted in the header and listed under [MEMBERSHIP NOT RECORDED] with what the run saw " +
        "and what recording it would break"
    ) {
      val first  = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0)
      val second = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t2)
      val outside = ClubMember(
        clubId,
        pid2,
        Times.t1,
        Some(Times.t0),
        Some(Times.t0),
        lastListed = None,
        firstSeen = None,
        lastAbsent = None
      )
      val refused = Chunk(
        RefusedMembershipVerdict(
          playerId = pid0,
          username = Username("alice"),
          conflict = MemberRowConflict.Overlap(first, second),
          unreported = Chunk(JoinedClub(Times.t2, None), AccountClosed(Times.t2, Closed))
        ),
        RefusedMembershipVerdict(
          playerId = pid1,
          username = Username("bob"),
          conflict = MemberRowConflict.SameStart(second),
          unreported = Chunk(LeftClub(Times.t2))
        ),
        RefusedMembershipVerdict(
          playerId = pid2,
          username = Username("carol"),
          conflict = MemberRowConflict.OutOfOrder(outside),
          unreported = Chunk.empty
        )
      )
      val result = reconciliation(Chunk.empty, noSettlement).copy(refused = refused)
      val output = reconciliationText(result)
      assertTrue(
        output.contains("Not recorded:         3\n"),
        output.contains(
          s"""[MEMBERSHIP NOT RECORDED] — our record is kept and the rest of the club saved; this repeats each run until the roster changes or the record is corrected by hand, and is worth an issue if it persists
             |  alice — this run saw [JOINED] at ${Times.t2}; [ACCOUNT CLOSED] status: closed, after ${Times.t2}; recording it would overlap their memberships from ${Times.t0} and from ${Times.t2}
             |  bob — this run saw [LEFT CLUB]; recording it would give them two memberships from ${Times.t2}
             |  carol — recording it would leave their membership from ${Times.t1} with its dates out of order: last seen ${Times.t0}, ended ${Times.t0}
             |""".stripMargin
        )
      )
    }

  private def testARefusedReopeningIsNamedOnce =
    test("a refused player whose account turned active is named under [ACCOUNT REOPENED] once, not again as refused") {
      val row = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0).hidden(Times.t1)
      val reported =
        MemberChangeSummary(pid0, Username("alice"), Chunk(StatusChange(Times.t2, Closed, Active)))
      val refused = RefusedMembershipVerdict(
        playerId = pid0,
        username = Username("alice"),
        conflict = MemberRowConflict.SameStart(row),
        unreported = Chunk(Reopened(Times.t0, MembershipStanding.Hidden(Times.t1)))
      )
      val result = reconciliation(Chunk(reported), noSettlement).copy(refused = Chunk(refused))
      val output = reconciliationText(result)
      assertTrue(
        output.contains("[ACCOUNT REOPENED]\n  alice\n"),
        output.contains(s"\n  alice — recording it would give them two memberships from ${Times.t0}\n"),
        !output.contains("member since")
      )
    }

  private def testARefusedReopeningIsNamedOnceBesideAnotherJobsChange =
    test(
      "a refused player whose account turned active is not named again as refused when another job's change for " +
        "them is listed separately"
    ) {
      val row         = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0).hidden(Times.t1)
      val reactivated = MemberChangeSummary(pid0, Username("alice"), Chunk(StatusChange(Times.t2, Closed, Active)))
      val external =
        MemberChangeSummary(pid0, Username("alice"), Chunk(UsernameChange(Times.t1, Username("al"), Username("alice"))))
      val refused = RefusedMembershipVerdict(
        playerId = pid0,
        username = Username("alice"),
        conflict = MemberRowConflict.SameStart(row),
        unreported = Chunk(Reopened(Times.t0, MembershipStanding.Hidden(Times.t1)))
      )
      val result = reconciliation(Chunk(reactivated, external), noSettlement).copy(refused = Chunk(refused))
      val output = reconciliationText(result)
      assertTrue(
        output.contains(s"\n  alice — recording it would give them two memberships from ${Times.t0}\n"),
        !output.contains("member since")
      )
    }

  private def testAMemberBackOnTheRosterIsNamed =
    test(
      "a member back on the roster in a membership we had ended is named under [BACK ON ROSTER], with when they " +
        "were last seen and missed"
    ) {
      val back = MemberChangeSummary(
        playerId = pid0,
        username = Username("bob"),
        changes = Chunk(Reopened(Times.t0, MembershipStanding.Ended(lastSeen = Times.t1, until = Times.t2)))
      )
      val output = reconciliationText(reconciliation(Chunk(back), noSettlement))
      assertTrue(
        output.contains(
          s"[BACK ON ROSTER]\n  bob — same membership since ${Times.t0}; last seen ${Times.t1}, missing by ${Times.t2}\n"
        ),
        !output.contains("[JOINED]"),
        !output.contains("[ACCOUNT REOPENED]")
      )
    }

  private def testAHiddenRowReopeningIsAnAccountReopening =
    test("a hidden membership that reopens is an account reopening, though no status change came with it") {
      val reopened = MemberChangeSummary(
        playerId = pid0,
        username = Username("alice"),
        changes = Chunk(Reopened(Times.t0, MembershipStanding.Hidden(Times.t1)))
      )
      val output = reconciliationText(reconciliation(Chunk(reopened), noSettlement))
      assertTrue(
        output.contains(s"[ACCOUNT REOPENED]\n  alice — member since ${Times.t0}, last seen ${Times.t1}\n"),
        !output.contains("[BACK ON ROSTER]")
      )
    }

  private def testAnAccountReopeningIsNamedOnce =
    test("an account reopening whose row and status both changed is named once") {
      val reactivated = StatusChange(Times.t2, Closed, Active)
      val changes = Chunk(
        MemberChangeSummary(
          playerId = pid0,
          username = Username("alice"),
          changes = Chunk(Reopened(Times.t0, MembershipStanding.Hidden(Times.t1)), reactivated)
        ),
        MemberChangeSummary(
          playerId = pid1,
          username = Username("bob"),
          changes =
            Chunk(Reopened(Times.t0, MembershipStanding.Ended(lastSeen = Times.t0, until = Times.t1)), reactivated)
        )
      )
      val output = reconciliationText(reconciliation(changes, noSettlement))
      assertTrue(
        output.endsWith("[ACCOUNT REOPENED]\n  alice\n  bob\n"),
        !output.contains("[BACK ON ROSTER]")
      )
    }

  private def testAccountReopenedHasItsOwnSection =
    test("an account reopening is separate from a membership returning to the roster") {
      val change = StatusChange(Times.t1, Closed, Active)
      val result = reconciliation(
        changes = Chunk(MemberChangeSummary(pid0, Username("alice"), Chunk(change))),
        settlement = noSettlement
      )
      val output = reconciliationText(result)
      assertTrue(
        output.contains("[ACCOUNT REOPENED]\n  alice\n"),
        !output.contains("[BACK ON ROSTER]")
      )
    }

  private def testAChangeOfClosureReasonNamesBothReasons =
    test("a change of closure reason names the reason before and after") {
      val changes = summariesOf(
        "alice" -> StatusChange(Times.t1, Closed, Fairplay),
        "bob"   -> StatusChange(Times.t2, Abuse, Closed),
        "carol" -> StatusChange(Times.t3, Unknown, Closed)
      )
      val output = reconciliationText(reconciliation(changes, noSettlement))
      assertTrue(
        output.contains(
          """[ACCOUNT STATUS CHANGE]
            |  alice — closure reason changed from none shown to fair-play violations
            |  bob — closure reason changed from abuse to none shown
            |  carol — changed from unknown to closed
            |""".stripMargin
        )
      )
    }

  // ==========================================================================
  // Suite C: the date-range report (pure)
  // ==========================================================================

  private def suiteDateRangeReport = suite("date-range report")(
    testEmptySummariesNoChanges,
    testGroupsChangesByCategory,
    testCategoriesInReportOrder,
    testEntriesSortedByTimestamp,
    testADateRangeReportSaysByWhenAChangeWasNoticed,
    testEachRenameIsNamedByItsOwnNames,
    testAClosureReadFromARowAndAStatusIsNamedOnce,
    testEachOfTwoClosuresInARangeIsNamed,
    testAClosureRecordedBeforeTheLastSightingIsNamedOnce,
    testAClosureAReopeningFollowedIsNamedApart,
    testAClosureAfterAReopeningPastTheLastSightingIsNamedApart,
    testShowsMemberCountDelta,
    testShowsInvitationDateOnJoinChanges,
    testShowsInvitationDateOnRejoinedChanges,
    testAJoinShowsTheLatestInviteBeforeIt,
    testARejoinShowsNoInviteFromItsPreviousMembership,
    testRejoinAfterEndsThatMeet,
    testRejoinAfterAnInferredMembership,
    testListsInferredMemberships,
    testInferredMembershipsAloneAreNotNoChanges
  )

  private def testEmptySummariesNoChanges = test("empty summaries → 'No changes'") {
    val rr     = MembershipReport.ReportResult(Nil, Nil, 10, 10, Map.empty)
    val output = rangeText(rr)
    assertTrue(
      output.contains("Members: 10 → 10 (+0)"),
      output.contains("No changes")
    )
  }

  private def testGroupsChangesByCategory = test("groups changes by category, not by player") {
    val summaries = List(
      MemberChangeSummary(
        playerId = pid0,
        username = Username("alice"),
        changes = Chunk(NewMember(Times.t1, None), UsernameChange(Times.t2, Username("alice-old"), Username("alice")))
      ),
      MemberChangeSummary(pid1, Username("bob"), Chunk(NewMember(Times.t1, None)))
    )
    val rr     = MembershipReport.ReportResult(summaries, Nil, 8, 10, Map.empty)
    val output = rangeText(rr)
    assertTrue(
      output.contains("[JOINED]\n  alice"),
      output.contains("[JOINED]\n  alice") && output.contains("  bob"),
      output.contains("[USERNAME CHANGED]\n  alice-old → alice — ")
    )
  }

  private def testCategoriesInReportOrder = test("categories appear in report order") {
    val summaries = summariesOf(
      "alice" -> UsernameChange(Times.t2, Username("old"), Username("alice")),
      "bob"   -> NewMember(Times.t1, None)
    )
    val rr     = MembershipReport.ReportResult(summaries.toList, Nil, 8, 9, Map.empty)
    val output = rangeText(rr)
    val newIdx = output.indexOf("[JOINED]")
    val usrIdx = output.indexOf("[USERNAME CHANGED]")
    assertTrue(
      newIdx >= 0,
      usrIdx >= 0,
      newIdx < usrIdx
    )
  }

  private def testEntriesSortedByTimestamp = test("entries within a category are sorted by timestamp") {
    val summaries = summariesOf("bob" -> NewMember(Times.t2, None), "alice" -> NewMember(Times.t1, None))
    val rr        = MembershipReport.ReportResult(summaries.toList, Nil, 8, 10, Map.empty)
    val output    = rangeText(rr)
    val aliceIdx  = output.indexOf("alice")
    val bobIdx    = output.indexOf("bob")
    assertTrue(aliceIdx < bobIdx)
  }

  private def testADateRangeReportSaysByWhenAChangeWasNoticed =
    test("a date-range report says by when each change was noticed, and at what time a member joined") {
      val summaries = summariesOf(("gina" -> JoinedClub(Times.t2, None)) :: noticedChanges(Times.t1)*).toList
      val output    = rangeText(MembershipReport.ReportResult(summaries, Nil, 10, 10, Map.empty))
      assertTrue(output.endsWith(s"[JOINED]\n  gina — at ${Times.t2}\n\n${noticedByLines(Times.t1)}"))
    }

  private def testEachRenameIsNamedByItsOwnNames =
    test("a member renamed twice has a line for each rename, from the old name to the one it gave them") {
      val member = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0)
      val names = List(
        PlayerName(pid0, Username("first"), Times.t0, Some(Times.t1)),
        PlayerName(pid0, Username("second"), Times.t1, Some(Times.t2)),
        PlayerName(pid0, Username("third"), Times.t2, None)
      )
      val summaries =
        MembershipReport.classifyFromDb(clubId, List(member), Nil, Nil, names, ReportRange(Times.t0, Some(Times.t3)))
      val output = rangeText(MembershipReport.ReportResult(summaries, Nil, 1, 1, Map.empty))
      assertTrue(
        output.endsWith(
          s"[USERNAME CHANGED]\n  first → second — by ${Times.t1}\n  second → third — by ${Times.t2}\n"
        )
      )
    }

  private def testAClosureReadFromARowAndAStatusIsNamedOnce =
    test("a closure the date-range report reads from both a row and a status change is named once") {
      val member = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0).hidden(Times.t1)
      val states = List(PlayerSnapshot(pid0, Times.t0, Active, None), PlayerSnapshot(pid0, Times.t2, Closed, None))
      val summaries =
        MembershipReport.classifyFromDb(clubId, List(member), Nil, states, Nil, ReportRange(Times.t1, Some(Times.t3)))
      val output = rangeText(MembershipReport.ReportResult(summaries, Nil, 1, 0, Map.empty))
      assertTrue(output.endsWith(s"[ACCOUNT CLOSED]\n  unknown — status: closed, after ${Times.t1}\n"))
    }

  private def testEachOfTwoClosuresInARangeIsNamed =
    test("an account closed, reopened and closed again in the range has both closures named, and the reopening") {
      val firstClosure = Times.t1.plus(Duration.ofDays(1))
      val reopening    = Times.t1.plus(Duration.ofDays(2))
      val member       = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0).hidden(Times.t2)
      val states = List(
        PlayerSnapshot(pid0, Times.t0, Active, None),
        PlayerSnapshot(pid0, firstClosure, Closed, None),
        PlayerSnapshot(pid0, reopening, Active, None),
        PlayerSnapshot(pid0, Times.t2.plus(Duration.ofDays(1)), Closed, None)
      )
      val summaries =
        MembershipReport.classifyFromDb(clubId, List(member), Nil, states, Nil, ReportRange(Times.t1, Some(Times.t3)))
      val output = rangeText(MembershipReport.ReportResult(summaries, Nil, 1, 0, Map.empty))
      assertTrue(
        output.contains(
          s"[ACCOUNT CLOSED]\n  unknown — status: closed, by $firstClosure\n" +
            s"  unknown — status: closed, after ${Times.t2}\n\n[ACCOUNT REOPENED]\n  unknown — by $reopening\n"
        ),
        "status: closed".r.findAllIn(output).size == 2
      )
    }

  private def testAClosureRecordedBeforeTheLastSightingIsNamedOnce =
    test("a closure the account's status shows before the row's last sighting is named once, by the row") {
      val member = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0).hidden(Times.t2)
      val states =
        List(PlayerSnapshot(pid0, Times.t0, Active, None), PlayerSnapshot(pid0, Times.t1.plusSeconds(1), Closed, None))
      val summaries =
        MembershipReport.classifyFromDb(clubId, List(member), Nil, states, Nil, ReportRange(Times.t1, Some(Times.t3)))
      val output = rangeText(MembershipReport.ReportResult(summaries, Nil, 1, 0, Map.empty))
      assertTrue(output.endsWith(s"[ACCOUNT CLOSED]\n  unknown — status: closed, after ${Times.t2}\n"))
    }

  private def testAClosureAfterAReopeningPastTheLastSightingIsNamedApart =
    test("a closure after a reopening since the row's last sighting is named apart from the row's closure") {
      val reopening   = Times.t2.plus(Duration.ofDays(1))
      val nextClosure = Times.t2.plus(Duration.ofDays(2))
      // The row stays hidden though the account reopened: no roster has listed it since.
      val member = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0).hidden(Times.t2)
      val states = List(
        PlayerSnapshot(pid0, Times.t0, Active, None),
        PlayerSnapshot(pid0, Times.t1.plusSeconds(1), Closed, None),
        PlayerSnapshot(pid0, reopening, Active, None),
        PlayerSnapshot(pid0, nextClosure, Closed, None)
      )
      val summaries =
        MembershipReport.classifyFromDb(clubId, List(member), Nil, states, Nil, ReportRange(Times.t1, Some(Times.t3)))
      val output = rangeText(MembershipReport.ReportResult(summaries, Nil, 1, 0, Map.empty))
      assertTrue(
        output.contains(
          s"[ACCOUNT CLOSED]\n  unknown — status: closed, after ${Times.t2}\n" +
            s"  unknown — status: closed, by $nextClosure\n\n[ACCOUNT REOPENED]\n  unknown — by $reopening\n"
        ),
        "status: closed".r.findAllIn(output).size == 2
      )
    }

  private def testAClosureAReopeningFollowedIsNamedApart =
    test("a closure the account reopened from before the row's last sighting is named apart from the row's closure") {
      val firstClosure = Times.t1.plus(Duration.ofDays(1))
      val reopening    = Times.t1.plus(Duration.ofDays(2))
      val member       = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0).hidden(Times.t2)
      // The closure behind the row is recorded after the range, so only the row names it.
      val states = List(
        PlayerSnapshot(pid0, Times.t0, Active, None),
        PlayerSnapshot(pid0, firstClosure, Closed, None),
        PlayerSnapshot(pid0, reopening, Active, None),
        PlayerSnapshot(pid0, Times.t3.plus(Duration.ofDays(1)), Closed, None)
      )
      val summaries =
        MembershipReport.classifyFromDb(clubId, List(member), Nil, states, Nil, ReportRange(Times.t1, Some(Times.t3)))
      val output = rangeText(MembershipReport.ReportResult(summaries, Nil, 1, 0, Map.empty))
      assertTrue(
        output.contains(
          s"[ACCOUNT CLOSED]\n  unknown — status: closed, by $firstClosure\n" +
            s"  unknown — status: closed, after ${Times.t2}\n\n[ACCOUNT REOPENED]\n  unknown — by $reopening\n"
        )
      )
    }

  private def testShowsMemberCountDelta = test("shows member count delta") {
    val rr     = MembershipReport.ReportResult(Nil, Nil, 12, 10, Map.empty)
    val output = rangeText(rr)
    assertTrue(output.contains("Members: 12 → 10 (-2)"))
  }

  private def testShowsInvitationDateOnJoinChanges =
    test("shows invitation date on join changes but not on other changes") {
      val invitedAt = Times.t0
      val summaries = List(
        MemberChangeSummary(
          playerId = pid0,
          username = Username("alice"),
          changes = Chunk(NewMember(Times.t1, None), UsernameChange(Times.t2, Username("alice-old"), Username("alice")))
        ),
        MemberChangeSummary(pid1, Username("bob"), Chunk(JoinedClub(Times.t1, None)))
      )
      val invitations     = Map(pid0 -> List(invitedAt))
      val rr              = MembershipReport.ReportResult(summaries, Nil, 8, 10, invitations)
      val output          = rangeText(rr)
      val joinedSection   = output.substring(output.indexOf("[JOINED]"), output.indexOf("[USERNAME CHANGED]"))
      val usernameSection = output.substring(output.indexOf("[USERNAME CHANGED]"))
      assertTrue(
        joinedSection.contains(s"alice — at ${Times.t1} — invited at $invitedAt"),
        !joinedSection.contains(s"bob — at ${Times.t1} — invited"),
        !usernameSection.contains("invited")
      )
    }

  private def testShowsInvitationDateOnRejoinedChanges = test("shows invitation date on rejoined changes") {
    val invitedAt   = Times.t1
    val previous    = PreviousMembership.Recorded(lastSeen = Times.t0, until = Times.t1)
    val rejoined    = Rejoined(ts = Times.t2, previous = previous, None)
    val summaries   = List(MemberChangeSummary(pid0, Username("alice"), Chunk(rejoined)))
    val invitations = Map(pid0 -> List(invitedAt))
    val rr          = MembershipReport.ReportResult(summaries, Nil, 10, 10, invitations)
    val output      = rangeText(rr)
    assertTrue(
      output.contains(
        s"at ${Times.t2} — previous membership ended between ${Times.t0} and ${Times.t1} — invited at $invitedAt"
      )
    )
  }

  private def testAJoinShowsTheLatestInviteBeforeIt =
    test("a join shows the latest invite before it, and none sent after it") {
      val joins = List(
        MemberChangeSummary(pid0, Username("alice"), Chunk(NewMember(Times.t2, None))),
        MemberChangeSummary(pid1, Username("bob"), Chunk(NewMember(Times.t2, None)))
      )
      val invitations = Map(pid0 -> List(Times.t0, Times.t1, Times.t3), pid1 -> List(Times.t3))
      val output      = rangeText(MembershipReport.ReportResult(joins, Nil, 8, 10, invitations))
      assertTrue(
        output.contains(s"  alice — at ${Times.t2} — invited at ${Times.t1}\n"),
        output.contains(s"  bob — at ${Times.t2}\n")
      )
    }

  private def testARejoinShowsNoInviteFromItsPreviousMembership =
    test("a rejoin shows no invite sent before its previous membership was last known, only one since") {
      val recorded  = Rejoined(ts = Times.t3, previous = PreviousMembership.Recorded(Times.t1, until = Times.t2), None)
      val inferred  = Rejoined(ts = Times.t3, previous = PreviousMembership.Inferred(Times.t0, Times.t1), None)
      val summaries = summariesOf("alice" -> recorded, "bob" -> recorded, "carol" -> inferred).toList
      val invitations = Map(pid0 -> List(Times.t0), pid1 -> List(Times.t0, Times.t2), pid2 -> List(Times.t0))
      val output      = rangeText(MembershipReport.ReportResult(summaries, Nil, 10, 10, invitations))
      assertTrue(
        output.contains(s"  alice — at ${Times.t3} — previous membership ended between ${Times.t1} and ${Times.t2}\n"),
        output.contains(
          s"  bob — at ${Times.t3} — previous membership ended between ${Times.t1} and ${Times.t2} — " +
            s"invited at ${Times.t2}\n"
        ),
        output.contains(s"  carol — at ${Times.t3} — previously played for the club from ${Times.t0} to ${Times.t1}\n")
      )
    }

  private def testRejoinAfterEndsThatMeet =
    test("a previous membership whose ends meet gives only when the player was last seen") {
      val previous  = PreviousMembership.Recorded(lastSeen = Times.t1, until = Times.t1)
      val rejoined  = Rejoined(ts = Times.t2, previous = previous, None)
      val summaries = List(MemberChangeSummary(pid0, Username("alice"), Chunk(rejoined)))
      val output    = rangeText(MembershipReport.ReportResult(summaries, Nil, 10, 10, Map.empty))
      assertTrue(output.contains(s"alice — at ${Times.t2} — previous membership last seen at ${Times.t1}\n"))
    }

  private def testRejoinAfterAnInferredMembership =
    test("a rejoin after an inferred membership gives when the player played for the club") {
      val previous  = PreviousMembership.Inferred(firstMatch = Times.t0, lastMatch = Times.t1)
      val rejoined  = Rejoined(ts = Times.t2, previous = previous, None)
      val summaries = List(MemberChangeSummary(pid0, Username("alice"), Chunk(rejoined)))
      val output    = rangeText(MembershipReport.ReportResult(summaries, Nil, 10, 10, Map.empty))
      val played    = s"previously played for the club from ${Times.t0} to ${Times.t1}"
      assertTrue(output.contains(s"alice — at ${Times.t2} — $played\n"))
    }

  private def testListsInferredMemberships =
    test("inferred memberships are listed in a section of their own, after the changes") {
      val summaries = List(MemberChangeSummary(pid1, Username("bob"), Chunk(NewMember(Times.t2, None))))
      val alice     = InferredMembership(playerId = pid0, firstMatch = Times.t0, lastMatch = Times.t1, matches = 2)
      val carol     = InferredMembership(playerId = pid2, firstMatch = Times.t1, lastMatch = Times.t1, matches = 1)
      val inferred  = List(InferredMember(Username("alice"), alice), InferredMember(Username("carol"), carol))
      val output    = rangeText(MembershipReport.ReportResult(summaries, inferred, 9, 10, Map.empty))
      assertTrue(
        output.endsWith(
          s"""[INFERRED FROM MATCHES]
             |  alice — played for the club from ${Times.t0} to ${Times.t1}, 2 matches
             |  carol — played for the club from ${Times.t1} to ${Times.t1}, 1 match
             |""".stripMargin
        ),
        output.indexOf("[JOINED]") < output.indexOf("[INFERRED FROM MATCHES]")
      )
    }

  private def testInferredMembershipsAloneAreNotNoChanges =
    test("a range with inferred memberships and no changes lists them rather than 'No changes'") {
      val alice    = InferredMembership(playerId = pid0, firstMatch = Times.t0, lastMatch = Times.t1, matches = 2)
      val inferred = List(InferredMember(Username("alice"), alice))
      val output   = rangeText(MembershipReport.ReportResult(Nil, inferred, 10, 10, Map.empty))
      assertTrue(!output.contains("No changes"), output.contains("[INFERRED FROM MATCHES]\n  alice"))
    }

  // ==========================================================================
  // StoredRoster.close (pure)
  // ==========================================================================

  private def suiteClose = {
    val row = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t1)
    def observedAt(lastObservedAt: Option[Instant]) =
      StoredRoster(
        membersByPlayerId = Map.empty,
        membersByUsername = Map.empty,
        unlistedByPlayerId = Map.empty,
        lastObservedAt = lastObservedAt,
        slugs = Set.empty,
        knownPlayersByUsername = Map.empty
      )
    def ends(closed: ClubMember) = (closed.lastSeen, closed.until)

    val currentRow     = MembershipGen.current(clubId = clubId, playerId = pid0)
    val previousRoster = Gen.option(MembershipGen.instant)

    suite("close")(
      test("last seen at the previous roster, which listed the row") {
        assertTrue(ends(observedAt(Some(Times.t2)).close(row, Times.t3)) == (Some(Times.t2), Some(Times.t3)))
      },
      test("last seen at its start when the previous roster came before it") {
        assertTrue(ends(observedAt(Some(Times.t0)).close(row, Times.t3)) == (Some(Times.t1), Some(Times.t3)))
      },
      test("last seen at its end when it ends before the previous roster") {
        assertTrue(ends(observedAt(Some(Times.t3)).close(row, Times.t2)) == (Some(Times.t2), Some(Times.t2)))
      },
      test("last seen at its start when no roster was seen before") {
        assertTrue(ends(observedAt(None).close(row, Times.t3)) == (Some(Times.t1), Some(Times.t3)))
      },
      test("an end before the start is kept, so the row breaks its window rather than gain an end nothing observed") {
        val closed = observedAt(Some(Times.t2)).close(row, Times.t0)
        assertTrue(ends(closed) == (Some(Times.t0), Some(Times.t0)), !closed.windowHolds)
      },
      test("a hidden row, which no roster listed since, keeps when it was last seen") {
        assertTrue(
          ends(observedAt(Some(Times.t3)).close(row.hidden(Times.t2), Times.t3)) == (Some(Times.t2), Some(Times.t3))
        )
      },
      test("a closure hides a row from the later of its last listing and the account's last visit") {
        val roster = observedAt(Some(Times.t2))
        assertTrue(roster.hiddenAt(row, Times.t3) == Times.t3, roster.hiddenAt(row, Times.t0) == Times.t2)
      },
      test("a membership is hidden at its last sighting only while no until has ended it") {
        val closed = observedAt(Some(Times.t2)).close(row, Times.t3)
        assertTrue(row.hiddenAt.isEmpty, row.hidden(Times.t2).hiddenAt.contains(Times.t2), closed.hiddenAt.isEmpty)
      },
      test("closing a valid row ends it at the close, leaving it valid exactly when that is not before its start") {
        check(currentRow, MembershipGen.instant, previousRoster) { (member, at, lastObservedAt) =>
          val closed = observedAt(lastObservedAt).close(member, at)
          assertTrue(closed.windowHolds == !at.isBefore(member.since), closed.until.contains(at))
        }
      },
      test("hiding a valid row leaves a valid hidden row, last seen no earlier than before") {
        check(currentRow, MembershipGen.instant, previousRoster) { (member, lastOnline, lastObservedAt) =>
          val hidden = member.hidden(observedAt(lastObservedAt).hiddenAt(member, lastOnline))
          assertTrue(
            hidden.windowHolds,
            hidden.hiddenAt.nonEmpty,
            member.lastSeen.forall(before => hidden.lastSeen.exists(!_.isBefore(before)))
          )
        }
      }
    )
  }
}
