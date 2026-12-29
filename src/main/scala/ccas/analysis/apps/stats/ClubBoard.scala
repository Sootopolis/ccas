package ccas.analysis.apps.stats

import java.sql.SQLException
import java.time.Instant

import com.augustnagro.magnum.*
import zio.ZIO

import ccas.analysis.tables.ClubMatchGame
import ccas.api.misc.enums.BoardGameWinner
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, PlayerId}
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.connectZIO

/** A single board from our club's perspective, with the team1/team2 orientation normalised so that "team1" = our player.
  *
  * For matches where the club was team2, game winners are flipped (`Team1<->Team2`) and score/fairplay columns are
  * swapped, so consumers can always treat `Team1` as "us" regardless of the original match orientation.
  *
  * @param playerIdOption
  *   our player, or none while History can't tell who they are (`unresolved_board_player`).
  */
final case class ClubBoard(
  matchId: ClubMatchId,
  @SqlName("player_id") playerIdOption: Option[PlayerId],
  ourFairPlay: Boolean,
  oppFairPlay: Boolean,
  game1Winner: Option[BoardGameWinner],
  game2Winner: Option[BoardGameWinner]
) derives DbCodec {

  def hasResult: Boolean = game1Winner.isDefined || game2Winner.isDefined
}

object ClubBoard {

  /** The club's boards of all time, normalised to our-team perspective. A running match's board is one once either of
    * its games has finished.
    */
  def selectClubBoards(clubId: ClubId): ZIO[PostgresClient, SQLException, List[ClubBoard]] =
    connectZIO {
      sql"""SELECT b.match_id, b.team1_player_id, b.team1_fair_play, b.team2_fair_play, g1.winner, g2.winner
            FROM club_match_board b
            JOIN club_match cm ON cm.match_id = b.match_id
            LEFT JOIN club_match_game g1 ON g1.match_id = b.match_id AND g1.board = b.board AND g1.team1_is_white = true
            LEFT JOIN club_match_game g2 ON g2.match_id = b.match_id AND g2.board = b.board AND g2.team1_is_white = false
            WHERE cm.team1_club_id = $clubId
              AND (cm.status = 'Finished'
                OR (cm.status = 'InProgress' AND (g1.winner IS NOT NULL OR g2.winner IS NOT NULL)))

            UNION ALL

            SELECT b.match_id, b.team2_player_id, b.team2_fair_play, b.team1_fair_play,
                   CASE g1.winner WHEN 'Team1' THEN 'Team2' WHEN 'Team2' THEN 'Team1' ELSE g1.winner END,
                   CASE g2.winner WHEN 'Team1' THEN 'Team2' WHEN 'Team2' THEN 'Team1' ELSE g2.winner END
            FROM club_match_board b
            JOIN club_match cm ON cm.match_id = b.match_id
            LEFT JOIN club_match_game g1 ON g1.match_id = b.match_id AND g1.board = b.board AND g1.team1_is_white = true
            LEFT JOIN club_match_game g2 ON g2.match_id = b.match_id AND g2.board = b.board AND g2.team1_is_white = false
            WHERE cm.team2_club_id = $clubId
              AND (cm.status = 'Finished'
                OR (cm.status = 'InProgress' AND (g1.winner IS NOT NULL OR g2.winner IS NOT NULL)))"""
        .query[ClubBoard].run().toList
    }

  /** The club's running matches, started before `until`, with a result stored without its end date, which
    * [[selectClubBoardsInPeriod]] leaves out while the match runs. The page of its board could not be read, or still
    * showed the game as running; the next History run tries it again.
    */
  def selectRunningWithUndatedResult(
    clubId: ClubId,
    until: Instant
  ): ZIO[PostgresClient, SQLException, List[ClubMatchId]] =
    connectZIO {
      sql"""SELECT cm.match_id FROM club_match cm
            WHERE (cm.team1_club_id = $clubId OR cm.team2_club_id = $clubId)
              AND cm.status = 'InProgress' AND COALESCE(cm.start_time < $until, true)
              AND EXISTS (
                SELECT 1 FROM club_match_game g
                WHERE g.match_id = cm.match_id AND g.winner IS NOT NULL AND ${ClubMatchGame.isUndatedSql})"""
        .query[ClubMatchId].run().toList
    }

  /** The club's finished matches with a result stored without its end date that [[selectClubBoardsInPeriod]] may count
    * in the wrong period: those that ran across `since` or `until`, as one wholly inside the period, or outside it, has
    * its games counted rightly whenever they ended. Each History run reads them again.
    */
  def selectFinishedWithUndatedResult(
    clubId: ClubId,
    since: Instant,
    until: Instant
  ): ZIO[PostgresClient, SQLException, List[ClubMatchId]] =
    connectZIO {
      sql"""SELECT cm.match_id FROM club_match cm
            WHERE (cm.team1_club_id = $clubId OR cm.team2_club_id = $clubId)
              AND cm.status = 'Finished'
              AND ((COALESCE(cm.start_time < $since, true) AND cm.end_time >= $since)
                OR (COALESCE(cm.start_time < $until, true) AND cm.end_time >= $until))
              AND EXISTS (
                SELECT 1 FROM club_match_game g
                WHERE g.match_id = cm.match_id AND g.winner IS NOT NULL AND ${ClubMatchGame.isUndatedSql})
            ORDER BY cm.match_id"""
        .query[ClubMatchId].run().toList
    }

  /** The club's boards with a game that ended from `since` up to, but not at, `until`, normalised to our-team
    * perspective. A game that ended outside those dates, or is still running, has no winner here. One stored without
    * an end date is taken to end with its match, so it waits while the match runs.
    */
  def selectClubBoardsInPeriod(
    clubId: ClubId,
    since: Instant,
    until: Instant
  ): ZIO[PostgresClient, SQLException, List[ClubBoard]] =
    connectZIO {
      // Starts from the games, since joining them to every board of the club took seconds (#681).
      sql"""WITH ended AS (
              SELECT cm.match_id, cm.team1_club_id, cm.team2_club_id, g.board,
                     MIN(g.winner) FILTER (WHERE g.team1_is_white) AS winner1,
                     MIN(g.winner) FILTER (WHERE NOT g.team1_is_white) AS winner2
              FROM club_match cm
              JOIN club_match_game g ON g.match_id = cm.match_id
              WHERE (cm.team1_club_id = $clubId OR cm.team2_club_id = $clubId)
                AND cm.status IN ('Finished', 'InProgress')
                AND g.winner IS NOT NULL
                AND COALESCE(to_timestamp(g.end_time), cm.end_time) >= $since
                AND COALESCE(to_timestamp(g.end_time), cm.end_time) < $until
              GROUP BY cm.match_id, g.board
            )
            SELECT b.match_id, b.team1_player_id, b.team1_fair_play, b.team2_fair_play, e.winner1, e.winner2
            FROM ended e
            JOIN club_match_board b ON b.match_id = e.match_id AND b.board = e.board
            WHERE e.team1_club_id = $clubId

            UNION ALL

            SELECT b.match_id, b.team2_player_id, b.team2_fair_play, b.team1_fair_play,
                   CASE e.winner1 WHEN 'Team1' THEN 'Team2' WHEN 'Team2' THEN 'Team1' ELSE e.winner1 END,
                   CASE e.winner2 WHEN 'Team1' THEN 'Team2' WHEN 'Team2' THEN 'Team1' ELSE e.winner2 END
            FROM ended e
            JOIN club_match_board b ON b.match_id = e.match_id AND b.board = e.board
            WHERE e.team2_club_id = $clubId"""
        .query[ClubBoard].run().toList
    }
}
