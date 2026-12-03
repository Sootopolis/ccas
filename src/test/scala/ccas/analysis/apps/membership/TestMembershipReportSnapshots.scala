package ccas.analysis.apps.membership

import snapshot4s.generated.snapshotConfig
import zio.Chunk
import zio.test.{assertTrue, Spec, ZIOSpecDefault}

import TestMembershipAppSupport.*

import ccas.analysis.apps.{NamedClub, TestTimes}
import ccas.analysis.apps.membership.MembershipChange.*
import ccas.analysis.apps.membership.MembershipChange.MemberChange.*
import ccas.analysis.apps.membership.MembershipReport.{InferredMember, ReportResult}
import ccas.analysis.tables.{ClubMember, MembershipStanding}
import ccas.api.misc.enums.PlayerStatusCategory.{Abuse, Active, Closed, Fairplay}
import ccas.api.misc.subtypes.{PlayerId, Username}
import ccas.server.jobs.JobLogFile
import ccas.utils.ZioSnapshots

/** Each membership report whole, as the operator reads it, against a checked-in file under
  * `src/test/resources/snapshot/membership/`: a report file as written, a job log as its `.log` file holds it. A
  * deliberate change to the wording fails here: `sbt snapshot4sPromote` rewrites the files, and their diff is the
  * change as the operator will see it (#455).
  */
object TestMembershipReportSnapshots extends ZIOSpecDefault with ZioSnapshots {

  override def spec: Spec[Any, Throwable] = suite("TestMembershipReportSnapshots")(
    test("the reconcile report file, with every section filled, reads as checked in") {
      assertFileSnapshot(
        MembershipReport.formatReconciliation(everySection, invitations),
        "membership/reconcile-report.txt"
      )
    },
    test("the reconcile job log, with every section filled, reads as checked in") {
      JobLogFile
        .of(MembershipReport.reportReconciliation(everySection, invitations))
        .map(assertFileSnapshot(_, "membership/reconcile-log.txt"))
    },
    test("the warnings a reconcile logs for what it did not record read as checked in") {
      JobLogFile
        .of(MembershipReport.warnOfWhatWasNotRecorded(everySection))
        .map(assertFileSnapshot(_, "membership/reconcile-warnings.txt"))
    },
    test("the report file of a reconcile with nothing to say reads as checked in") {
      assertFileSnapshot(
        MembershipReport.formatReconciliation(nothingToSay, Map.empty),
        "membership/reconcile-report-empty.txt"
      )
    },
    test("the job log of a reconcile with nothing to say reads as checked in") {
      JobLogFile
        .of(MembershipReport.reportReconciliation(nothingToSay, Map.empty))
        .map(assertFileSnapshot(_, "membership/reconcile-log-empty.txt"))
    },
    test("the date-range report, with every section and inferred memberships, reads as checked in") {
      assertFileSnapshot(MembershipReport.formatReport(everyRangeSection), "membership/date-range-report.txt")
    },
    test("the date-range job log, with every section and inferred memberships, reads as checked in") {
      JobLogFile
        .of(MembershipReport.logReport(namedClub, TestTimes.t1, TestTimes.t3, everyRangeSection))
        .map(assertFileSnapshot(_, "membership/date-range-log.txt"))
    },
    test("a date-range report with nothing to say reads as checked in") {
      assertFileSnapshot(MembershipReport.formatReport(emptyRange), "membership/date-range-report-empty.txt")
    },
    test("the job log of a date-range report with nothing to say reads as checked in") {
      JobLogFile
        .of(MembershipReport.logReport(namedClub, TestTimes.t1, TestTimes.t3, emptyRange))
        .map(assertFileSnapshot(_, "membership/date-range-log-empty.txt"))
    },
    test("no report or job log ends in a blank line when a section of member changes comes last") {
      for {
        reconcileLog <- JobLogFile.of(MembershipReport.reportReconciliation(changesOnly, invitations))
        rangeLog <- JobLogFile.of(MembershipReport.logReport(namedClub, TestTimes.t1, TestTimes.t3, changesOnlyRange))
        outputs = List(
          MembershipReport.formatReconciliation(changesOnly, invitations),
          MembershipReport.formatReport(changesOnlyRange),
          reconcileLog,
          rangeLog
        )
      } yield assertTrue(outputs.forall(output => output.endsWith("\n") && !output.endsWith("\n\n")))
    }
  )

  /** The players with no change among [[memberChanges]], whose ids begin well above theirs. */
  private enum Other {
    case Noah, Olga, Pete, Quinn, Rosa, Sam, Tom, Uma, Vic, Wes, Xena

    def id: PlayerId       = PlayerId(200 + ordinal)
    def username: Username = Username(toString)
  }

  /** One member, or two where a section reads differently with each, for every section of member changes. The reconcile
    * starts at `t3`, so it noticed what is dated then, and another job noticed fred gone before it.
    */
  private val memberChanges = summariesOf(
    "alice" -> NewMember(TestTimes.t2),
    "bob"   -> JoinedClub(TestTimes.t2),
    "carol" -> Rejoined(TestTimes.t2, PreviousMembership.Recorded(lastSeen = TestTimes.t0, until = TestTimes.t1)),
    "dave" ->
      Rejoined(TestTimes.t3, PreviousMembership.Inferred(firstMatch = TestTimes.t0, lastMatch = TestTimes.t1)),
    "erin"  -> Reopened(TestTimes.t0, MembershipStanding.Ended(lastSeen = TestTimes.t1, until = TestTimes.t2)),
    "frank" -> LeftClub(TestTimes.t3),
    "fred"  -> LeftClub(TestTimes.t2),
    "gina"  -> AccountClosed(TestTimes.t1, Fairplay),
    "hugo"  -> StatusChange(TestTimes.t3, Active, Abuse),
    "ivy"   -> Reopened(TestTimes.t0, MembershipStanding.Hidden(TestTimes.t1)),
    "jack"  -> StatusChange(TestTimes.t3, Closed, Active),
    "kate"  -> UsernameChange(TestTimes.t3, Username("kate-old"), Username("kate")),
    "liam"  -> Unresolvable(TestTimes.t3, Username("liam-old")),
    "mia"   -> StatusChange(TestTimes.t3, Closed, Fairplay)
  )

  /** alice and carol were invited; bob joined uninvited. */
  private val invitations = {
    val invitedAt = Map("alice" -> TestTimes.t1, "carol" -> TestTimes.t0)
    memberChanges.flatMap(summary => invitedAt.get(summary.username.value).map(summary.playerId -> _)).toMap
  }

  private val settlement = ClosedAccountClubs.Settlement(
    hidden = Chunk(
      ClosedAccountClubs.Hidden(
        username = Other.Noah.username,
        row = ClubMember.joined(clubId = clubId, playerId = Other.Noah.id, since = TestTimes.t0).hidden(TestTimes.t2),
        status = Closed
      )
    ),
    opened = Chunk(
      ClosedAccountClubs.Opened(
        username = Other.Olga.username,
        row = ClubMember.joined(clubId = clubId, playerId = Other.Olga.id, since = TestTimes.t0).hidden(TestTimes.t1),
        status = Closed
      )
    ),
    unsettled = Chunk(
      ClosedAccountClubs.Unsettled(
        Other.Pete.id,
        Other.Pete.username,
        "the closed account's club list can't be read under the name we hold"
      )
    )
  )

  /** One join date conflict for each standing of the membership we hold. */
  private val unsettledJoins = {
    val open   = ClubMember.joined(clubId = clubId, playerId = Other.Quinn.id, since = TestTimes.t2)
    val ended  = open.copy(playerId = Other.Rosa.id, lastSeen = Some(TestTimes.t2), until = Some(TestTimes.t3))
    val hidden = ClubMember.joined(clubId = clubId, playerId = Other.Sam.id, since = TestTimes.t3).hidden(TestTimes.t3)
    Chunk(
      UnsettledJoin(playerId = Other.Quinn.id, username = Other.Quinn.username, joinedAt = TestTimes.t0, latest = open),
      UnsettledJoin(playerId = Other.Rosa.id, username = Other.Rosa.username, joinedAt = TestTimes.t1, latest = ended),
      UnsettledJoin(playerId = Other.Sam.id, username = Other.Sam.username, joinedAt = TestTimes.t2, latest = hidden)
    )
  }

  /** One refusal for each conflict, the first two with events the run saw. */
  private val refused = {
    val first  = ClubMember.joined(clubId = clubId, playerId = Other.Tom.id, since = TestTimes.t0)
    val second = ClubMember.joined(clubId = clubId, playerId = Other.Tom.id, since = TestTimes.t2)
    val outside = ClubMember(
      clubId = clubId,
      playerId = Other.Vic.id,
      since = TestTimes.t1,
      lastSeen = Some(TestTimes.t0),
      until = Some(TestTimes.t0)
    )
    Chunk(
      RefusedMembershipVerdict(
        playerId = Other.Tom.id,
        username = Other.Tom.username,
        conflict = MemberRowConflict.Overlap(first, second),
        unreported = Chunk(JoinedClub(TestTimes.t2), AccountClosed(TestTimes.t2, Closed))
      ),
      RefusedMembershipVerdict(
        playerId = Other.Uma.id,
        username = Other.Uma.username,
        conflict = MemberRowConflict.SameStart(second),
        unreported = Chunk(LeftClub(TestTimes.t3))
      ),
      RefusedMembershipVerdict(
        playerId = Other.Vic.id,
        username = Other.Vic.username,
        conflict = MemberRowConflict.OutOfOrder(outside),
        unreported = Chunk.empty
      )
    )
  }

  /** Members on neither side of the changes above, so the roster's movement doesn't contradict them. */
  private def onRoster(range: Range): Set[PlayerId] = range.map(n => PlayerId(1000 + n)).toSet

  private val everySection = ReconciliationResult(
    clubId = clubId,
    changes = memberChanges,
    newPlayers = Chunk.empty,
    updatedPlayers = Chunk.empty,
    unsettledJoins = unsettledJoins,
    refused = refused,
    settlement = settlement,
    rosterMovement = RosterMovement(before = onRoster(1 to 40), after = onRoster(3 to 44)),
    startedAt = TestTimes.t3,
    completedAt = TestTimes.t3.plusSeconds(754)
  )

  private val nothingToSay = ReconciliationResult(
    clubId = clubId,
    changes = Chunk.empty,
    newPlayers = Chunk.empty,
    updatedPlayers = Chunk.empty,
    unsettledJoins = Chunk.empty,
    refused = Chunk.empty,
    settlement = noSettlement,
    rosterMovement = RosterMovement(before = onRoster(1 to 40), after = onRoster(1 to 40)),
    startedAt = TestTimes.t3,
    completedAt = TestTimes.t3.plusSeconds(754)
  )

  private val inferredMembers = List(
    InferredMember(Other.Wes.username, InferredMembership(Other.Wes.id, TestTimes.t0, TestTimes.t2, matches = 3)),
    InferredMember(Other.Xena.username, InferredMembership(Other.Xena.id, TestTimes.t1, TestTimes.t1, matches = 1))
  )

  private val namedClub = NamedClub(clubId, club.slug)

  private val everyRangeSection = ReportResult(
    summaries = memberChanges.toList,
    inferred = inferredMembers,
    memberCountAtStart = 40,
    memberCountAtEnd = 42,
    invitations = invitations
  )

  /** Each report with a section of member changes last: no conflicts, refusals or inferred memberships after it. */
  private val changesOnly =
    everySection.copy(unsettledJoins = Chunk.empty, refused = Chunk.empty, settlement = noSettlement)

  private val changesOnlyRange = everyRangeSection.copy(inferred = Nil)

  private val emptyRange =
    ReportResult(Nil, Nil, memberCountAtStart = 40, memberCountAtEnd = 40, invitations = Map.empty)
}
