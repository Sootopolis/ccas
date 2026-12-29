package ccas.analysis.tables

import java.sql.SQLException
import java.time.Instant

import com.augustnagro.magnum.*
import zio.ZIO

import ccas.api.misc.enums.{ClubMatchStatus, TimeClass}
import ccas.api.misc.subtypes.{ClubId, ClubMatchId}
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.{connectZIO, transactZIO}

@Table(PostgresDbType, SqlNameMapper.CamelToSnakeCase)
final case class ClubMatch(
  @Id matchId: ClubMatchId,
  name: String,
  status: ClubMatchStatus,
  timeClass: TimeClass,
  startTime: Option[Instant],
  endTime: Option[Instant],
  boards: Short,
  @SqlName("team1_club_id") team1ClubIdOption: Option[ClubId],
  team1ScoreX2: Short,
  @SqlName("team2_club_id") team2ClubIdOption: Option[ClubId],
  team2ScoreX2: Short,
  fetchedAt: Instant,
  // SHA-256 of the fetch body last confirmed to have produced this row's `club_match_board` state; `None` always
  // forces a real reprocess rather than trusting `FetchResult.Unchanged` alone. A content hash, not the client
  // cache's surrogate `body_id` — self-contained application data even if the cache is wiped. Why: issue #257.
  processedBodyHash: Option[String]
) derives DbCodec

object ClubMatch {
  private val repo            = ImmutableRepo[ClubMatch, ClubMatchId]
  private val StaleWindowDays = 90

  def createTable: ZIO[PostgresClient, SQLException, Int] =
    transactZIO {
      sql"""CREATE TABLE IF NOT EXISTS club_match (
              match_id        BIGINT PRIMARY KEY,
              name            TEXT NOT NULL,
              status          TEXT NOT NULL,
              time_class      TEXT NOT NULL,
              start_time      TIMESTAMPTZ,
              end_time        TIMESTAMPTZ,
              boards          SMALLINT NOT NULL,
              team1_club_id   BIGINT REFERENCES club (club_id) ON DELETE RESTRICT,
              team1_score_x2  SMALLINT NOT NULL,
              team2_club_id   BIGINT REFERENCES club (club_id) ON DELETE RESTRICT,
              team2_score_x2  SMALLINT NOT NULL,
              fetched_at      TIMESTAMPTZ NOT NULL,
              processed_body_hash TEXT
            )""".update.run()
      sql"""CREATE INDEX IF NOT EXISTS idx_club_match_team1_club ON club_match (team1_club_id)""".update.run()
      sql"""CREATE INDEX IF NOT EXISTS idx_club_match_team2_club ON club_match (team2_club_id)""".update.run()
    }

  def selectId(matchId: ClubMatchId): ZIO[PostgresClient, SQLException, Option[ClubMatch]] =
    connectZIO(repo.findById(matchId))

  def selectMatchIdsForClub(clubId: ClubId): ZIO[PostgresClient, SQLException, Set[ClubMatchId]] =
    connectZIO {
      sql"""SELECT match_id FROM club_match
            WHERE team1_club_id = $clubId OR team2_club_id = $clubId"""
        .query[ClubMatchId].run().toSet
    }

  def selectStaleForClub(clubId: ClubId): ZIO[PostgresClient, SQLException, List[ClubMatchId]] =
    connectZIO {
      sql"""SELECT match_id FROM club_match
            WHERE (team1_club_id = $clubId OR team2_club_id = $clubId)
            AND status != 'Aborted'
            AND (status != 'Finished' OR fetched_at < end_time + $StaleWindowDays * INTERVAL '1 day')"""
        .query[ClubMatchId].run().toList
    }

  /** Returns only the actively-changing matches for the club — Registration and InProgress, excluding all Finished
    * (and Aborted) rows. This is the active-only (fast-path) counterpart to [[selectStaleForClub]]: it never re-queues
    * a match we already have stored as Finished, since Finished data is effectively immutable; those stored with an
    * undated game are [[selectFinishedWithUndatedGame]]'s. Newly-finished matches absent from `club_match` are still
    * discovered via the listing-seed paths, and an InProgress row that has since finished is re-fetched here (it is
    * stored as InProgress) so the terminal state is captured exactly once.
    */
  def selectActiveForClub(clubId: ClubId): ZIO[PostgresClient, SQLException, List[ClubMatchId]] =
    connectZIO {
      sql"""SELECT match_id FROM club_match
            WHERE (team1_club_id = $clubId OR team2_club_id = $clubId)
            AND status NOT IN ('Aborted', 'Finished')"""
        .query[ClubMatchId].run().toList
    }

  /** The club's finished matches holding a game that [[ClubMatchGame.isUndated]], however long ago they finished: its
    * board could not be read when the match last was.
    */
  def selectFinishedWithUndatedGame(clubId: ClubId): ZIO[PostgresClient, SQLException, List[ClubMatchId]] =
    connectZIO {
      sql"""SELECT cm.match_id FROM club_match cm
            WHERE (cm.team1_club_id = $clubId OR cm.team2_club_id = $clubId)
            AND cm.status = 'Finished'
            AND EXISTS (
              SELECT 1 FROM club_match_game g
              WHERE g.match_id = cm.match_id AND ${ClubMatchGame.isUndatedSql})"""
        .query[ClubMatchId].run().toList
    }

  /** Returns match IDs that are finished and were fetched past the stale window (inverse of `selectStaleForClub`).
    * These matches have stable data and don't need re-fetching.
    */
  def selectSettledMatchIdsForClub(clubId: ClubId): ZIO[PostgresClient, SQLException, Set[ClubMatchId]] =
    connectZIO {
      sql"""SELECT match_id FROM club_match
            WHERE (team1_club_id = $clubId OR team2_club_id = $clubId)
            AND status = 'Finished'
            AND fetched_at >= end_time + $StaleWindowDays * INTERVAL '1 day'"""
        .query[ClubMatchId].run().toSet
    }

  /** When the latest match we store for the club started. One in registration or aborted doesn't count, as its
    * `start_time` may be a planned start that never came.
    */
  def selectLatestStartForClub(clubId: ClubId): ZIO[PostgresClient, SQLException, Option[Instant]] =
    connectZIO {
      sql"""SELECT MAX(start_time) FROM club_match
            WHERE (team1_club_id = $clubId OR team2_club_id = $clubId)
            AND status NOT IN ('Registration', 'Aborted')"""
        .query[Option[Instant]].run().headOption.flatten
    }

  /** Infers a [[ClubMatchRef]] value by reading the `club_match` table — does **not** query the `club_match_ref` table.
    * Used as the synthesis tier beneath `ClubMatchRef.findOrInfer`; prefer that helper unless you explicitly need to
    * skip the explicit ref table (e.g., when operating on `UnresolvedClub` inputs where tier 1 is empty by definition).
    */
  def inferClubMatchRef(clubId: ClubId): ZIO[PostgresClient, SQLException, Option[ClubMatchRef]] =
    connectZIO {
      sql"""SELECT match_id, (time_class != ${TimeClass.Daily}) AS is_live, (team1_club_id = $clubId) AS is_team1
            FROM club_match
            WHERE team1_club_id = $clubId OR team2_club_id = $clubId
            LIMIT 1""".query[(ClubMatchId, Boolean, Boolean)].run().headOption.map { case (matchId, isLive, isTeam1) =>
        ClubMatchRef(clubId, matchId, isLive, isTeam1)
      }
    }

  def countForClub(clubId: ClubId): ZIO[PostgresClient, SQLException, Long] =
    connectZIO {
      sql"""SELECT COUNT(*) FROM club_match
            WHERE team1_club_id = $clubId OR team2_club_id = $clubId"""
        .query[Long].run().head
    }

  def upsert(item: ClubMatch): ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"""INSERT INTO club_match (match_id, name, status, time_class, start_time, end_time, boards,
              team1_club_id, team1_score_x2,
              team2_club_id, team2_score_x2, fetched_at, processed_body_hash)
            VALUES (${item.matchId}, ${item.name}, ${item.status}, ${item.timeClass},
              ${item.startTime}, ${item.endTime}, ${item.boards},
              ${item.team1ClubIdOption}, ${item.team1ScoreX2},
              ${item.team2ClubIdOption}, ${item.team2ScoreX2},
              ${item.fetchedAt}, ${item.processedBodyHash})
            ON CONFLICT (match_id) DO UPDATE SET
              name = EXCLUDED.name, status = EXCLUDED.status,
              time_class = EXCLUDED.time_class, start_time = EXCLUDED.start_time, end_time = EXCLUDED.end_time,
              boards = EXCLUDED.boards,
              team1_club_id = COALESCE(EXCLUDED.team1_club_id, club_match.team1_club_id),
              team1_score_x2 = EXCLUDED.team1_score_x2,
              team2_club_id = COALESCE(EXCLUDED.team2_club_id, club_match.team2_club_id),
              team2_score_x2 = EXCLUDED.team2_score_x2,
              fetched_at = EXCLUDED.fetched_at, processed_body_hash = EXCLUDED.processed_body_hash""".update.run()
    }

  /** Counts settled matches (finished + past stale window) with `fetchedAt` before the given cutoff. */
  def countSettledForRefresh(clubId: ClubId, cutoffTime: Instant): ZIO[PostgresClient, SQLException, Long] =
    connectZIO {
      sql"""SELECT COUNT(*) FROM club_match
            WHERE (team1_club_id = $clubId OR team2_club_id = $clubId)
            AND status = 'Finished'
            AND fetched_at >= end_time + $StaleWindowDays * INTERVAL '1 day'
            AND fetched_at < $cutoffTime"""
        .query[Long].run().head
    }

  /** Returns up to `limit` settled match IDs with `fetchedAt` before the given cutoff, ordered by `match_id` for
    * cursor-based pagination. Pass `afterMatchId` from the previous batch's last element to advance the cursor.
    */
  def selectSettledForRefreshBatch(
    clubId: ClubId,
    cutoffTime: Instant,
    limit: Int,
    afterMatchId: ClubMatchId
  ): ZIO[PostgresClient, SQLException, List[ClubMatchId]] =
    connectZIO {
      sql"""SELECT match_id FROM club_match
            WHERE (team1_club_id = $clubId OR team2_club_id = $clubId)
            AND status = 'Finished'
            AND fetched_at >= end_time + $StaleWindowDays * INTERVAL '1 day'
            AND fetched_at < $cutoffTime
            AND match_id > $afterMatchId
            ORDER BY match_id
            LIMIT $limit"""
        .query[ClubMatchId].run().toList
    }

  def updateTeamClubId(matchId: ClubMatchId, isTeam1: Boolean, clubId: ClubId): ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      if (isTeam1) {
        sql"UPDATE club_match SET team1_club_id = $clubId WHERE match_id = $matchId".update.run()
      } else {
        sql"UPDATE club_match SET team2_club_id = $clubId WHERE match_id = $matchId".update.run()
      }
    }

  def updateFetchedAt(matchId: ClubMatchId, at: Instant): ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"UPDATE club_match SET fetched_at = $at WHERE match_id = $matchId".update.run()
    }

  /** When the match page was last read, locking the row so that no other read of it lands before the transaction ends. */
  def selectFetchedAtForUpdate(matchId: ClubMatchId): ZIO[PostgresClient, SQLException, Option[Instant]] =
    connectZIO {
      sql"SELECT fetched_at FROM club_match WHERE match_id = $matchId FOR UPDATE".query[Instant].run().headOption
    }

  /** The `processed_body_hash` marker `refreshSingleMatch` compares a fetch's content hash against. `None` for a
    * nonexistent row and for a row that has never had the marker recorded are indistinguishable — both correctly
    * force a reprocess.
    */
  def selectProcessedBodyHash(matchId: ClubMatchId): ZIO[PostgresClient, SQLException, Option[String]] =
    selectId(matchId).map(_.flatMap(_.processedBodyHash))

  /** Marks a match Chess.com reports missing as Aborted, which takes it out of the figures and of what runs re-queue. A
    * finished match with a result stored is left as it is, since it was played. Returns 0 then, and for a match not
    * stored.
    */
  def markAborted(matchId: ClubMatchId, at: Instant): ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"""UPDATE club_match cm SET status = 'Aborted', fetched_at = $at
            WHERE cm.match_id = $matchId
            AND NOT (cm.status = 'Finished' AND EXISTS (
              SELECT 1 FROM club_match_game g WHERE g.match_id = cm.match_id AND g.winner IS NOT NULL))""".update.run()
    }
}
