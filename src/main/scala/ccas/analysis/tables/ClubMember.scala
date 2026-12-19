package ccas.analysis.tables

import java.sql.SQLException
import java.time.Instant

import scala.annotation.unused

import com.augustnagro.magnum.*
import zio.ZIO

import ccas.api.misc.enums.PlayerStatusCategory
import ccas.api.misc.enums.PlayerStatusCategory.Active
import ccas.api.misc.subtypes.{ClubId, PlayerId}
import ccas.utils.sql.DbCodecs.given
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.{connectZIO, transactZIO}

/** Where a membership stands: on the roster, off it behind a closed account (ADR 0022), or over (ADR 0021). */
sealed trait MembershipStanding

object MembershipStanding {
  case object Open extends MembershipStanding

  /** A membership no roster is listing, which the same join seen again reopens. */
  sealed trait OffRoster extends MembershipStanding

  final case class Hidden(lastSeen: Instant)                extends OffRoster
  final case class Ended(lastSeen: Instant, until: Instant) extends OffRoster
}

/** One period a player was a member of a club. `since` is the join Chess.com lists, which can lie hours after the
  * roster that lists it; the first roster that did is `firstSeen`, and the club's roster before it, which did not,
  * `lastAbsent`, so the membership began between them ([[start]], ADR 0038). The player was known to be in at
  * `lastSeen` and known to be out at `until` (ADR 0021). Both are empty while the membership is open, and only `until`
  * while a closed account hides them from the roster (ADR 0022). An open row the roster left out, where the run could
  * not tell why, holds in `lastListed` when the player was last known in: the last roster that listed them, or else
  * the row's start (ADR 0036).
  */
final case class ClubMember(
  clubId: ClubId,
  playerId: PlayerId,
  since: Instant,
  lastSeen: Option[Instant],
  until: Option[Instant],
  lastListed: Option[Instant],
  firstSeen: Option[Instant],
  lastAbsent: Option[Instant]
) derives DbCodec {

  /** When the membership began, as counts and reports date it: Chess.com's join, unless a roster listed it before then
    * (ADR 0038). `since` itself is the key: what a listed join is matched against, and what orders a player's rows.
    */
  def start: Instant = firstSeen.filter(_.isBefore(since)).getOrElse(since)

  /** The join Chess.com lists, where a read listed the membership before it. */
  def listedJoinOption: Option[Instant] = Option.when(since != start)(since)

  /** This membership hidden by a closed account, last known in at `lastSeen`. */
  def hidden(lastSeen: Instant): ClubMember = copy(lastSeen = Some(lastSeen), until = None, lastListed = None)

  /** When a closed account hid this membership, dated by when it was last known in; `None` while a roster lists it or
    * once it has ended (ADR 0022).
    */
  def hiddenAt: Option[Instant] = lastSeen.filter(_ => until.isEmpty)

  /** When this membership stopped counting, as [[countedAt]] has it: a hidden one, at its last sighting. */
  def countedUntil: Option[Instant] = until.orElse(hiddenAt)

  /** `club_member_window` ties `until` to `lastSeen`, so a row lacking its sighting reads as last seen at its start. */
  def standing: MembershipStanding =
    (lastSeen, until) match {
      case (_, Some(until))       => MembershipStanding.Ended(lastSeen.getOrElse(start), until)
      case (Some(lastSeen), None) => MembershipStanding.Hidden(lastSeen)
      case (None, None)           => MembershipStanding.Open
    }

  /** Whether `club_member_window`, `club_member_last_listed` and `club_member_start_window` pass this row, as SQL reads
    * each `CHECK`, where a comparison with null passes.
    */
  def windowHolds: Boolean =
    (until.isEmpty || lastSeen.nonEmpty) &&
      lastSeen.forall(seen => !seen.isBefore(start) && until.forall(!seen.isAfter(_))) &&
      lastListed.forall(listed => lastSeen.isEmpty && until.isEmpty && !listed.isBefore(start)) &&
      lastAbsent.forall(absent => firstSeen.exists(absent.isBefore))

  /** Whether `club_member_no_overlap` refuses this row and `other` together. Each is `[start, until)`: unbounded without
    * an `until`, and empty, overlapping nothing, when its ends meet.
    */
  def overlaps(other: ClubMember): Boolean = {
    def nonEmpty(row: ClubMember) = row.until.forall(row.start.isBefore)
    clubId == other.clubId && playerId == other.playerId && nonEmpty(this) && nonEmpty(other) &&
    until.forall(other.start.isBefore) && other.until.forall(start.isBefore)
  }

  /** Whether this membership was current at `at`: begun, and not yet known to be over. */
  def currentAt(at: Instant): Boolean = !start.isAfter(at) && until.forall(at.isBefore)

  /** Whether a count of members at `at` counts this row: a hidden one only until its last sighting. */
  def countedAt(at: Instant): Boolean = !start.isAfter(at) && countedUntil.forall(at.isBefore)
}

object ClubMember {
  private val selectCols =
    SqlLiteral("club_id, player_id, since, last_seen, until, last_listed, first_seen, last_absent")

  /** The row of a member a read at `seenAt` listed as joined at `since`, by Chess.com's account: the club's roster, or
    * a closed account's club list (ADR 0022). The club's roster before it, if any, read at `previousRosterOption`, did
    * not list them, and bounds the start if it came first.
    */
  def listed(
    clubId: ClubId,
    playerId: PlayerId,
    since: Instant,
    seenAt: Instant,
    previousRosterOption: Option[Instant]
  ): ClubMember =
    ClubMember(
      clubId = clubId,
      playerId = playerId,
      since = since,
      lastSeen = None,
      until = None,
      lastListed = None,
      firstSeen = Some(seenAt),
      lastAbsent = previousRosterOption.filter(_.isBefore(seenAt))
    )

  /** The row of a member who joined at `since`, by Chess.com's account, with no read to bound its start. */
  @unused // tests' fixture: a row as rows recorded before ADR 0038 are, starting at its listed join
  def joined(clubId: ClubId, playerId: PlayerId, since: Instant): ClubMember =
    ClubMember(
      clubId = clubId,
      playerId = playerId,
      since = since,
      lastSeen = None,
      until = None,
      lastListed = None,
      firstSeen = None,
      lastAbsent = None
    )

  /** Fails with a pointer to the runbook when `btree_gist` is missing: see [[BtreeGist]]. */
  def createTable: ZIO[PostgresClient, SQLException, Int] =
    transactZIO {
      BtreeGist.require("club_member")
      sql"""CREATE TABLE IF NOT EXISTS club_member (
              club_id           BIGINT NOT NULL,
              player_id         BIGINT NOT NULL,
              since             TIMESTAMPTZ NOT NULL,
              last_seen         TIMESTAMPTZ,
              until             TIMESTAMPTZ,
              last_listed       TIMESTAMPTZ,
              first_seen        TIMESTAMPTZ,
              last_absent       TIMESTAMPTZ,
              PRIMARY KEY (club_id, player_id, since),
              FOREIGN KEY (club_id) REFERENCES club (club_id) ON DELETE RESTRICT,
              FOREIGN KEY (player_id) REFERENCES player (player_id) ON DELETE RESTRICT,
              CONSTRAINT club_member_window
                CHECK ((until IS NULL OR last_seen IS NOT NULL) AND LEAST(since, first_seen) <= last_seen
                       AND last_seen <= until),
              CONSTRAINT club_member_last_listed
                CHECK (last_listed IS NULL
                       OR (last_seen IS NULL AND until IS NULL AND LEAST(since, first_seen) <= last_listed)),
              CONSTRAINT club_member_start_window
                CHECK (last_absent IS NULL OR (first_seen IS NOT NULL AND last_absent < first_seen)),
              CONSTRAINT club_member_no_overlap
                EXCLUDE USING gist (club_id WITH =, player_id WITH =, tstzrange(LEAST(since, first_seen), until) WITH &&)
            )""".update.run()
      sql"""CREATE INDEX IF NOT EXISTS idx_club_member_player_id
            ON club_member (player_id)""".update.run()
      sql"""CREATE INDEX IF NOT EXISTS idx_club_member_current
            ON club_member (club_id) WHERE until IS NULL""".update.run()
    }

  def selectClub(clubId: ClubId): ZIO[PostgresClient, SQLException, List[ClubMember]] =
    connectZIO(sql"SELECT $selectCols FROM club_member WHERE club_id = $clubId".query[ClubMember].run().toList)

  /** The rows the club's roster should list: every open one but those a closure hid while the account stays closed. */
  def selectClubListed(clubId: ClubId): ZIO[PostgresClient, SQLException, List[ClubMember]] =
    connectZIO(
      sql"""SELECT cm.club_id, cm.player_id, cm.since, cm.last_seen, cm.until, cm.last_listed, cm.first_seen,
                   cm.last_absent
            FROM club_member cm
            JOIN player p ON p.player_id = cm.player_id
            WHERE cm.club_id = $clubId AND cm.until IS NULL
              AND (cm.last_seen IS NULL OR p.status = ${Active})""".query[ClubMember].run().toList
    )

  def insertBatch(items: Iterable[ClubMember]): ZIO[PostgresClient, SQLException, BatchUpdateResult] =
    transactZIO {
      batchUpdate(items) { item =>
        sql"""INSERT INTO club_member (club_id, player_id, since, last_seen, until, last_listed, first_seen, last_absent)
              VALUES (${item.clubId}, ${item.playerId}, ${item.since}, ${item.lastSeen}, ${item.until},
                      ${item.lastListed}, ${item.firstSeen}, ${item.lastAbsent})""".update
      }
    }

  def updateBatch(items: Iterable[ClubMember]): ZIO[PostgresClient, SQLException, BatchUpdateResult] =
    transactZIO {
      batchUpdate(items) { item =>
        sql"""UPDATE club_member
              SET last_seen = ${item.lastSeen}, until = ${item.until}, last_listed = ${item.lastListed}
              WHERE club_id = ${item.clubId} AND player_id = ${item.playerId} AND since = ${item.since}""".update
      }
    }

  /** Lets go of the date each of `playerIds`' open rows held for a roster that left them out, as a roster lists them
    * again (ADR 0036), answering with the rows changed.
    */
  def clearLastListed(clubId: ClubId, playerIds: Set[PlayerId]): ZIO[PostgresClient, SQLException, Int] =
    if (playerIds.isEmpty) { ZIO.succeed(0) }
    else {
      connectZIO {
        val ids = playerIds.toList
        sql"""UPDATE club_member SET last_listed = NULL
              WHERE club_id = $clubId AND last_listed IS NOT NULL AND player_id = ANY($ids)""".update.run()
      }
    }
}
