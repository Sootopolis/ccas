package ccas.analysis.apps.membership

import zio.Chunk
import zio.test.{assertTrue, check, Gen, Spec, ZIOSpecDefault}

import TestMembershipAppSupport.*

import ccas.analysis.apps.membership.ClosedAccountClubs.Outcome
import ccas.analysis.apps.membership.MembershipChange.*
import ccas.analysis.apps.membership.MembershipChange.MemberChange.*
import ccas.analysis.apps.membership.MembershipClassify.PhaseBResult
import ccas.analysis.apps.membership.MembershipGen.day
import ccas.analysis.tables.{ClubMember, MembershipStanding}
import ccas.analysis.tables.PlayerClubList.Listing
import ccas.api.misc.enums.PlayerStatusCategory.{Active, Closed}
import ccas.api.misc.subtypes.Username

object TestMemberRows extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] =
    suite("TestMemberRows")(
      suitePlace,
      suiteStart,
      suiteStanding,
      suiteTheCheck,
      suiteADroppedMember,
      suiteAClosedAccountsList
    )

  /** The latest row, started on day 10: last seen on day 20 and ended on day 30 where it has either. */
  private val open   = ClubMember.joined(clubId = clubId, playerId = pid0, since = day(10))
  private val hidden = open.hidden(day(20))
  private val ended  = open.copy(lastSeen = Some(day(20)), until = Some(day(30)))

  private def after(latest: ClubMember) = {
    val older = ClubMember(
      clubId = clubId,
      playerId = pid0,
      since = day(0),
      lastSeen = Some(day(2)),
      until = Some(day(5)),
      lastListed = None,
      firstSeen = None,
      lastAbsent = None
    )
    MemberRows(List(older, latest))
  }

  private def suitePlace = suite("place")(
    test("a player with no rows is joining for the first time") {
      assertTrue(MemberRows(Nil).place(day(10)) == JoinPlacement.First)
    },
    test("a join at the latest row's start is the same membership, whether the row is open, hidden or ended") {
      assertTrue(
        after(open).place(day(10)) == JoinPlacement.SameMembership(open),
        after(hidden).place(day(10)) == JoinPlacement.SameMembership(hidden),
        after(ended).place(day(10)) == JoinPlacement.SameMembership(ended)
      )
    },
    test("a join before the latest row's start contradicts the rows") {
      assertTrue(
        after(open).place(day(0)) == JoinPlacement.Contradicted(open),
        after(hidden).place(day(7)) == JoinPlacement.Contradicted(hidden),
        after(ended).place(day(9)) == JoinPlacement.Contradicted(ended)
      )
    },
    test("a join inside an ended row, up to when it was last seen, contradicts the rows") {
      assertTrue(
        after(ended).place(day(15)) == JoinPlacement.Contradicted(ended),
        after(ended).place(day(20)) == JoinPlacement.Contradicted(ended)
      )
    },
    test("a join inside an ended row, after it was last seen, ends the row") {
      assertTrue(after(ended).place(day(25)) == JoinPlacement.EndsLatest(ended))
    },
    test("a join after an open or hidden row's start ends the row") {
      assertTrue(
        after(open).place(day(11)) == JoinPlacement.EndsLatest(open),
        after(hidden).place(day(15)) == JoinPlacement.EndsLatest(hidden),
        after(hidden).place(day(25)) == JoinPlacement.EndsLatest(hidden)
      )
    },
    test("a join at or after an ended row's end follows it") {
      assertTrue(
        after(ended).place(day(30)) == JoinPlacement.FollowsLatest(ended),
        after(ended).place(day(35)) == JoinPlacement.FollowsLatest(ended)
      )
    }
  )

  private def suiteStanding = suite("standing")(
    test("a row's standing is open, hidden or ended by its last sighting and end") {
      assertTrue(
        open.standing == MembershipStanding.Open,
        hidden.standing == MembershipStanding.Hidden(day(20)),
        ended.standing == MembershipStanding.Ended(day(20), day(30))
      )
    },
    test("only an open row may hold when it was last listed, and no earlier than its start") {
      val held = Some(day(15))
      assertTrue(
        open.copy(lastListed = held).windowHolds,
        open.copy(lastListed = held).standing == MembershipStanding.Open,
        !open.copy(lastListed = Some(day(5))).windowHolds,
        !hidden.copy(lastListed = held).windowHolds,
        !ended.copy(lastListed = held).windowHolds
      )
    }
  )

  private def listed(
    changes: Chunk[MemberChangeSummary],
    newMemberships: Chunk[ClubMember],
    closedMemberships: Chunk[ClubMember]
  ) = nothingListed.copy(changes = changes, newMemberships = newMemberships, closedMemberships = closedMemberships)

  private def holding(rows: ClubMember*) = emptyStoredRoster.copy(unlistedByPlayerId = rows.toList.groupBy(_.playerId))

  private def openFrom(n: Int) = ClubMember.joined(clubId = clubId, playerId = pid0, since = day(n))

  private def refusalOf(storedRoster: StoredRoster, b: PhaseBResult) =
    MembershipVerdictCheck(storedRoster, b, nothingDisappeared, noSettlement).refused.map(_.conflict)

  private def suiteTheCheck = suite("the check")(
    test("changes that leave two rows overlapping are refused") {
      val b = listed(changes = Chunk.empty, newMemberships = Chunk(openFrom(14)), closedMemberships = Chunk.empty)
      assertTrue(refusalOf(holding(openFrom(10)), b) == Chunk(MemberRowConflict.Overlap(openFrom(10), openFrom(14))))
    },
    test("changes that give two rows one start are refused") {
      val endedAtThatStart = openFrom(10).copy(lastSeen = Some(day(10)), until = Some(day(10)))
      val b = listed(changes = Chunk.empty, newMemberships = Chunk(endedAtThatStart), closedMemberships = Chunk.empty)
      assertTrue(refusalOf(holding(endedAtThatStart), b) == Chunk(MemberRowConflict.SameStart(endedAtThatStart)))
    },
    test("a row whose dates are out of order is refused") {
      val endedBeforeItStarted = openFrom(10).copy(lastSeen = Some(day(9)), until = Some(day(9)))
      val b =
        listed(changes = Chunk.empty, newMemberships = Chunk.empty, closedMemberships = Chunk(endedBeforeItStarted))
      assertTrue(refusalOf(holding(openFrom(10)), b) == Chunk(MemberRowConflict.OutOfOrder(endedBeforeItStarted)))
    },
    test("a row changed twice is refused if either write would break a rule, though the last would not") {
      val endedBeforeItStarted = openFrom(10).copy(lastSeen = Some(day(9)), until = Some(day(9)))
      val b = nothingListed.copy(
        closedMemberships = Chunk(endedBeforeItStarted),
        reopenedMemberships = Chunk(openFrom(10))
      )
      assertTrue(refusalOf(holding(openFrom(10)), b) == Chunk(MemberRowConflict.OutOfOrder(endedBeforeItStarted)))
    },
    test("an open row with an empty row after it refuses a later join") {
      val empty = openFrom(12).copy(lastSeen = Some(day(12)), until = Some(day(12)))
      val b     = listed(changes = Chunk.empty, newMemberships = Chunk(openFrom(14)), closedMemberships = Chunk.empty)
      assertTrue(
        MemberRows(List(openFrom(10), empty)).place(day(14)) == JoinPlacement.FollowsLatest(empty),
        refusalOf(holding(openFrom(10), empty), b) == Chunk(MemberRowConflict.Overlap(openFrom(10), openFrom(14)))
      )
    },
    test("a refused player keeps their rename, status change and closure, and only they lose their row changes") {
      val bobsRow = ClubMember.joined(clubId = clubId, playerId = pid1, since = day(14))
      val kept = Chunk[MemberChange](
        AccountClosed(day(14), Closed),
        UsernameChange(day(14), Username("rita-old"), Username("rita")),
        StatusChange(day(14), Active, Closed)
      )
      val ritas = MemberChangeSummary(pid0, Username("rita"), kept :+ JoinedClub(day(14), None))
      val bobs  = MemberChangeSummary(pid1, Username("bob"), Chunk(NewMember(day(14), None)))
      val b = listed(
        changes = Chunk(ritas, bobs),
        newMemberships = Chunk(openFrom(14), bobsRow),
        closedMemberships = Chunk.empty
      )
      val checked = MembershipVerdictCheck(holding(openFrom(10)), b, nothingDisappeared, noSettlement)
      assertTrue(
        checked.b.newMemberships == Chunk(bobsRow),
        checked.b.changes.map(_.playerId) == Chunk(pid0, pid1),
        checked.b.changes.head.changes.toSet == kept.toSet,
        checked.b.changes.last == bobs,
        checked.refused.map(_.username) == Chunk(Username("rita"))
      )
    },
    test("a player refused over a club list is named as the list names them, and the row it would open stays out") {
      val opening = ClosedAccountClubs.Opened(
        username = Username("finn"),
        row = openFrom(14).hidden(day(15)),
        status = Closed
      )
      val lists   = noSettlement.copy(opened = Chunk(opening))
      val b       = listed(changes = Chunk.empty, newMemberships = Chunk.empty, closedMemberships = Chunk.empty)
      val checked = MembershipVerdictCheck(holding(openFrom(10)), b, nothingDisappeared, lists)
      assertTrue(checked.settlement.opened.isEmpty, checked.refused.map(_.username) == Chunk(Username("finn")))
    },
    test("a refused player's verdict carries the events it took out of the report, not the rename or status it kept") {
      val kept =
        Chunk[MemberChange](
          UsernameChange(day(14), Username("rita-old"), Username("rita")),
          StatusChange(day(14), Active, Closed)
        )
      val ritas = MemberChangeSummary(pid0, Username("rita"), kept :+ JoinedClub(day(14), None))
      val b     = listed(changes = Chunk(ritas), newMemberships = Chunk(openFrom(14)), closedMemberships = Chunk.empty)
      val checked = MembershipVerdictCheck(holding(openFrom(10)), b, nothingDisappeared, noSettlement)
      assertTrue(checked.refused.map(_.unreported) == Chunk(Chunk(JoinedClub(day(14), None))))
    },
    test("a refused player's verdict carries what a closed account's club list showed") {
      val opening = ClosedAccountClubs.Opened(
        username = Username("finn"),
        row = openFrom(14).hidden(day(15)),
        status = Closed
      )
      val lists   = noSettlement.copy(opened = Chunk(opening))
      val b       = listed(changes = Chunk.empty, newMemberships = Chunk.empty, closedMemberships = Chunk.empty)
      val checked = MembershipVerdictCheck(holding(openFrom(10)), b, nothingDisappeared, lists)
      assertTrue(
        checked.refused.map(_.unreported) == Chunk(Chunk(JoinedClub(day(14), None), AccountClosed(day(15), Closed)))
      )
    }
  )

  /** A player's rows whose latest a roster should list, when the club's roster was last fetched, when this one was, and
    * when the account was last online.
    */
  private val aDroppedMember = for {
    rows         <- MembershipGen.history(clubId = clubId, playerId = pid0, minRows = 1).filter(_.last.until.isEmpty)
    lastObserved <- Gen.option(MembershipGen.instant)
    at           <- MembershipGen.instant
    lastOnline   <- MembershipGen.instant
  } yield (rows, emptyStoredRoster.copy(lastObservedAt = lastObserved), at, lastOnline)

  private def narrowing(row: ClubMember) =
    MemberRowChanges(narrowed = Chunk(row), widened = Chunk.empty, opened = Chunk.empty)

  private def suiteADroppedMember = suite("a member the roster dropped")(
    // So a refused close leaves the coverage before the row's start, which the next run's close skips (ADR 0027).
    test("a dropped member's close is refused only when the roster came before the row's start, a hide or hold never") {
      check(aDroppedMember) { (rows, storedRoster, at, lastOnline) =>
        val member = rows.last
        val hidden = member.hidden(storedRoster.hiddenAt(member, lastOnline))
        assertTrue(
          MemberRows(rows).conflictAfter(narrowing(storedRoster.close(member, at))).nonEmpty ==
            at.isBefore(member.start),
          MemberRows(rows).conflictAfter(narrowing(hidden)).isEmpty,
          storedRoster.unchecked(member).forall(row => MemberRows(rows).conflictAfter(narrowing(row)).isEmpty)
        )
      }
    }
  )

  private val aListAgainstRows = for {
    rows       <- MembershipGen.history(clubId = clubId, playerId = pid0, minRows = 0)
    joined     <- Gen.oneOf(MembershipGen.instant, Gen.fromIterable(day(0) :: rows.map(_.since)))
    lastOnline <- MembershipGen.instant
    // A closed account leaves every roster, so its list is read after every read its rows hold.
    readsHeld = rows.flatMap(row => row.since :: row.lastSeen.toList ++ row.until.toList ++ row.firstSeen.toList)
    fetchedAt <- Gen.int(0, MembershipGen.Days).map(day).filter(at => readsHeld.forall(!at.isBefore(_)))
  } yield (rows, Listing(pid0, fetchedAt = fetchedAt, lastOnline = lastOnline, joined = joined, status = Closed))

  /** A join Chess.com lists 8 hours after the roster that listed it (docs/chess-com-api.md, "A recent `joined` can lie
    * in the future").
    */
  private val listedEarly =
    ClubMember.listed(clubId, pid0, since = day(10).plusSeconds(8 * 3600), seenAt = day(10), Some(day(9)))

  private def suiteStart = suite("a membership's start (ADR 0038)")(
    test("a membership starts at Chess.com's join, or at the first roster that listed it if that came first") {
      val listedLate = ClubMember.listed(clubId, pid0, since = day(10), seenAt = day(11), Some(day(9)))
      assertTrue(listedEarly.start == day(10), listedLate.start == day(10), open.start == day(10))
    },
    test("a row listed before its join passes the window and overlap rules from its start") {
      val leftSoon   = listedEarly.copy(lastSeen = Some(day(10)), until = Some(day(10).plusSeconds(3600)))
      val endedAtIt  = ended.copy(since = day(0), lastSeen = Some(day(5)), until = Some(day(10)))
      val endedAfter = endedAtIt.copy(until = Some(day(10).plusSeconds(3600)))
      assertTrue(
        leftSoon.windowHolds,
        listedEarly.copy(lastListed = Some(day(10))).windowHolds,
        !listedEarly.overlaps(endedAtIt),
        listedEarly.overlaps(endedAfter)
      )
    },
    test("a start window whose earlier read is not before the first listing is refused, and none is drawn from one") {
      assertTrue(
        !listedEarly.copy(lastAbsent = Some(day(10))).windowHolds,
        !listedEarly.copy(firstSeen = None).windowHolds,
        ClubMember.listed(clubId, pid0, since = day(10), seenAt = day(10), Some(day(10))).lastAbsent.isEmpty
      )
    }
  )

  private def suiteAClosedAccountsList = suite("a closed account's list")(
    test("a row opened from a closed account's club list starts no later than the list's read, last seen no earlier") {
      def opened(listing: Listing) = ClosedAccountClubs.outcome(clubId, MemberRows(Nil), listing) match {
        case Outcome.Open(row, _) => Some((row.start, row.firstSeen, row.lastAbsent, row.lastSeen))
        case _                    => None
      }
      val listedLate = Listing(pid0, fetchedAt = day(11), lastOnline = day(10), joined = day(12), status = Closed)
      val listedTrue = listedLate.copy(joined = day(9))
      assertTrue(
        opened(listedLate) == Some((day(11), Some(day(11)), None, Some(day(11)))),
        opened(listedTrue) == Some((day(9), Some(day(11)), None, Some(day(10))))
      )
    },
    test("whatever join a closed account's list shows, their rows stay valid and apart") {
      check(aListAgainstRows) { (rows, listing) =>
        val unchanged = MemberRowChanges(narrowed = Chunk.empty, widened = Chunk.empty, opened = Chunk.empty)
        val changes = ClosedAccountClubs.outcome(clubId, MemberRows(rows), listing) match {
          case Outcome.Hide(row, _)                 => unchanged.copy(widened = Chunk(row))
          case Outcome.Open(row, _)                 => unchanged.copy(opened = Chunk(row))
          case Outcome.Overlaps | Outcome.Unchanged => unchanged
        }
        assertTrue(MemberRows(rows).conflictAfter(changes).isEmpty)
      }
    }
  )
}
