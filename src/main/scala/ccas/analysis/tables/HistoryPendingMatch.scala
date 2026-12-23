package ccas.analysis.tables

import java.sql.SQLException
import java.time.Instant

import scala.annotation.unused

import com.augustnagro.magnum.*
import zio.ZIO

import PendingMatchStatus.given

import ccas.api.misc.subtypes.{ClubId, ClubMatchId}
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.{connectZIO, transactZIO}

final case class HistoryPendingMatch(
  clubId: ClubId,
  matchId: ClubMatchId,
  isLive: Boolean,
  status: PendingMatchStatus = PendingMatchStatus.New
) derives DbCodec

object HistoryPendingMatch {

  def createTable: ZIO[PostgresClient, SQLException, Int] =
    transactZIO {
      // Transient work queue — PK includes is_live to distinguish daily/live match IDs.
      sql"""CREATE TABLE IF NOT EXISTS history_pending_match (
              club_id    BIGINT NOT NULL REFERENCES club (club_id) ON DELETE RESTRICT,
              match_id   BIGINT NOT NULL,
              is_live    BOOLEAN NOT NULL,
              status     TEXT NOT NULL,
              PRIMARY KEY (club_id, match_id, is_live)
            )""".update.run()
      sql"""CREATE INDEX IF NOT EXISTS idx_history_pending_new
            ON history_pending_match (club_id) WHERE status = 'New'""".update.run()
    }

  @unused // tests' read-back: production reads only New rows, a batch at a time
  def selectClub(clubId: ClubId): ZIO[PostgresClient, SQLException, List[HistoryPendingMatch]] =
    connectZIO {
      sql"SELECT club_id, match_id, is_live, status FROM history_pending_match WHERE club_id = $clubId"
        .query[HistoryPendingMatch].run().toList
    }

  def selectClubBatch(clubId: ClubId, limit: Int): ZIO[PostgresClient, SQLException, List[HistoryPendingMatch]] =
    connectZIO {
      val status = PendingMatchStatus.New
      sql"""SELECT club_id, match_id, is_live, status FROM history_pending_match
            WHERE club_id = $clubId AND status = $status LIMIT $limit"""
        .query[HistoryPendingMatch].run().toList
    }

  def count(clubId: ClubId): ZIO[PostgresClient, SQLException, Long] =
    connectZIO {
      sql"SELECT COUNT(*) FROM history_pending_match WHERE club_id = $clubId"
        .query[Long].run().head
    }

  /** The club's queued daily matches whose results could be missing up to `readSince`: any never stored, or stored
    * without the club on either side, which no query for the club's boards finds, and any not finished when last read
    * before then, unless it starts at `periodEndOption` or later. The queue's status alone can't tell, since every run
    * resets it before it reads anything. So a match read from its boards, which has its results, is left out only until
    * the next run starts, and again once that run has read it. Nor is it known when a match was queued: one never stored
    * counts, though it may be newer than the period.
    */
  def selectUnreadSince(
    clubId: ClubId,
    readSince: Instant,
    periodEndOption: Option[Instant]
  ): ZIO[PostgresClient, SQLException, List[ClubMatchId]] =
    connectZIO {
      val boardsRead = PendingMatchStatus.BoardsRead
      sql"""SELECT p.match_id FROM history_pending_match p
            WHERE p.club_id = $clubId AND NOT p.is_live
              AND NOT EXISTS (
                SELECT 1 FROM club_match cm
                WHERE cm.match_id = p.match_id AND (cm.team1_club_id = $clubId OR cm.team2_club_id = $clubId)
                  AND (cm.fetched_at >= $readSince OR cm.status = 'Finished' OR p.status = $boardsRead
                    OR cm.start_time >= $periodEndOption))
            ORDER BY p.match_id"""
        .query[ClubMatchId].run().toList
    }

  def countNew(clubId: ClubId): ZIO[PostgresClient, SQLException, Long] =
    connectZIO {
      val status = PendingMatchStatus.New
      sql"SELECT COUNT(*) FROM history_pending_match WHERE club_id = $clubId AND status = $status"
        .query[Long].run().head
    }

  def insertBatch(items: Iterable[HistoryPendingMatch]): ZIO[PostgresClient, SQLException, BatchUpdateResult] =
    transactZIO {
      batchUpdate(items) { item =>
        sql"""INSERT INTO history_pending_match (club_id, match_id, is_live, status)
              VALUES (${item.clubId}, ${item.matchId}, ${item.isLive}, ${item.status})
              ON CONFLICT (club_id, match_id, is_live) DO NOTHING""".update
      }
    }

  def updateStatus(
    clubId: ClubId,
    matchId: ClubMatchId,
    isLive: Boolean,
    status: PendingMatchStatus
  ): ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"""UPDATE history_pending_match SET status = $status
            WHERE club_id = $clubId AND match_id = $matchId AND is_live = $isLive""".update.run()
    }

  def resetStatuses(clubId: ClubId): ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      val target = PendingMatchStatus.New
      sql"""UPDATE history_pending_match SET status = $target
            WHERE club_id = $clubId AND status != $target""".update.run()
    }

  def delete(clubId: ClubId, matchId: ClubMatchId, isLive: Boolean): ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"DELETE FROM history_pending_match WHERE club_id = $clubId AND match_id = $matchId AND is_live = $isLive"
        .update.run()
    }
}
