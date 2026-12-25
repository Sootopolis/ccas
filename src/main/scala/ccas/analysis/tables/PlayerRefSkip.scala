package ccas.analysis.tables

import java.sql.SQLException
import java.time.Instant

import scala.annotation.unused

import com.augustnagro.magnum.*
import zio.ZIO

import RefSkipReason.given

import ccas.api.misc.subtypes.PlayerId
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.connectZIO

final case class PlayerRefSkip(
  playerId: PlayerId,
  reason: RefSkipReason,
  detail: Option[String],
  lastAttempted: Instant
) derives DbCodec

object PlayerRefSkip {

  def createTable: ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"""CREATE TABLE IF NOT EXISTS player_ref_skip (
              player_id      BIGINT PRIMARY KEY REFERENCES player (player_id) ON DELETE RESTRICT,
              reason         TEXT NOT NULL,
              detail         TEXT,
              last_attempted TIMESTAMPTZ NOT NULL
            )""".update.run()
    }

  /** Why the player was last skipped, if that was under the name they hold now: a skip from before it says nothing of this
    * name's listings.
    */
  def selectReasonUnderCurrentName(playerId: PlayerId): ZIO[PostgresClient, SQLException, Option[RefSkipReason]] =
    connectZIO {
      sql"""SELECT s.reason FROM player_ref_skip s
            JOIN player_name n ON n.player_id = s.player_id AND n.until IS NULL
            WHERE s.player_id = $playerId AND s.last_attempted >= n.since""".query[RefSkipReason].run().headOption
    }

  @unused // tests' read-back: production reads only the reason, and only under the current name
  def selectId(playerId: PlayerId): ZIO[PostgresClient, SQLException, Option[PlayerRefSkip]] =
    connectZIO {
      sql"SELECT player_id, reason, detail, last_attempted FROM player_ref_skip WHERE player_id = $playerId"
        .query[PlayerRefSkip].run().headOption
    }

  def countByReason: ZIO[PostgresClient, SQLException, List[SkipCount]] =
    connectZIO {
      sql"SELECT reason, COUNT(*) FROM player_ref_skip GROUP BY reason"
        .query[(RefSkipReason, Long)].run().map((r, c) => SkipCount(r, c)).toList
    }

  def upsert(item: PlayerRefSkip): ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"""INSERT INTO player_ref_skip (player_id, reason, detail, last_attempted)
            VALUES (${item.playerId}, ${item.reason}, ${item.detail}, ${item.lastAttempted})
            ON CONFLICT (player_id) DO UPDATE SET
              reason = EXCLUDED.reason,
              detail = EXCLUDED.detail,
              last_attempted = EXCLUDED.last_attempted""".update.run()
    }

  def deleteId(playerId: PlayerId): ZIO[PostgresClient, SQLException, Int] =
    connectZIO(sql"DELETE FROM player_ref_skip WHERE player_id = $playerId".update.run())
}
