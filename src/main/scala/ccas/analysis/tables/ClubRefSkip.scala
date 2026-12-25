package ccas.analysis.tables

import java.sql.SQLException
import java.time.Instant

import scala.annotation.unused

import com.augustnagro.magnum.*
import zio.ZIO

import RefSkipReason.given

import ccas.api.misc.subtypes.ClubId
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.connectZIO

final case class ClubRefSkip(
  clubId: ClubId,
  reason: RefSkipReason,
  detail: Option[String],
  lastAttempted: Instant
) derives DbCodec

object ClubRefSkip {

  def createTable: ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"""CREATE TABLE IF NOT EXISTS club_ref_skip (
              club_id        BIGINT PRIMARY KEY REFERENCES club (club_id) ON DELETE RESTRICT,
              reason         TEXT NOT NULL,
              detail         TEXT,
              last_attempted TIMESTAMPTZ NOT NULL
            )""".update.run()
    }

  /** Why the club was last skipped, if that was under the name it holds now: a skip from before it says nothing of this
    * name's listings.
    */
  def selectReasonUnderCurrentName(clubId: ClubId): ZIO[PostgresClient, SQLException, Option[RefSkipReason]] =
    connectZIO {
      sql"""SELECT s.reason FROM club_ref_skip s
            JOIN club_name n ON n.club_id = s.club_id AND n.until IS NULL
            WHERE s.club_id = $clubId AND s.last_attempted >= n.since""".query[RefSkipReason].run().headOption
    }

  @unused // tests' read-back: production reads only the reason, and only under the current name
  def selectId(clubId: ClubId): ZIO[PostgresClient, SQLException, Option[ClubRefSkip]] =
    connectZIO {
      sql"SELECT club_id, reason, detail, last_attempted FROM club_ref_skip WHERE club_id = $clubId"
        .query[ClubRefSkip].run().headOption
    }

  def countByReason: ZIO[PostgresClient, SQLException, List[SkipCount]] =
    connectZIO {
      sql"SELECT reason, COUNT(*) FROM club_ref_skip GROUP BY reason"
        .query[(RefSkipReason, Long)].run().map((r, c) => SkipCount(r, c)).toList
    }

  def upsert(item: ClubRefSkip): ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"""INSERT INTO club_ref_skip (club_id, reason, detail, last_attempted)
            VALUES (${item.clubId}, ${item.reason}, ${item.detail}, ${item.lastAttempted})
            ON CONFLICT (club_id) DO UPDATE SET
              reason = EXCLUDED.reason,
              detail = EXCLUDED.detail,
              last_attempted = EXCLUDED.last_attempted""".update.run()
    }

  def deleteId(clubId: ClubId): ZIO[PostgresClient, SQLException, Int] =
    connectZIO(sql"DELETE FROM club_ref_skip WHERE club_id = $clubId".update.run())
}
