package ccas.analysis.tables

import java.sql.SQLException

import com.augustnagro.magnum.*
import zio.ZIO

import ccas.api.misc.enums.{BoardGameWinner, GameResultDetail}
import ccas.api.misc.subtypes.{ClubMatchId, Elo}
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.{connectZIO, transactZIO}

final case class ClubMatchGame(
  matchId: ClubMatchId,
  board: Short,
  team1IsWhite: Boolean,
  @SqlName("game_id") gameIdOption: Option[Long],
  startTime: Option[Long],
  endTime: Option[Long],
  winner: Option[BoardGameWinner],
  detail: Option[GameResultDetail],
  team1Rating: Option[Elo],
  team2Rating: Option[Elo]
) derives DbCodec {

  /** True for a finished game, an aborted one included, stored without its end date, as when its board could not be
    * fetched.
    */
  def isUndated: Boolean = detail.isDefined && endTime.isEmpty

  /** True once the game's result, an abort included, and its end date are both known: its board has nothing to add. */
  def isComplete: Boolean = detail.isDefined && endTime.isDefined

  /** This game without what only its board's page gives: the id, times and ratings. */
  def withoutBoardDetails: ClubMatchGame =
    copy(gameIdOption = None, startTime = None, endTime = None, team1Rating = None, team2Rating = None)

  /** This game or, if its board gave nothing for it, this game with the id, times and ratings of `storedOption`, the
    * row stored for it. Details stored without an end date are left, since they may well be the board's other game's
    * (#681).
    */
  def orDetailsOf(storedOption: Option[ClubMatchGame]): ClubMatchGame =
    if (gameIdOption.isDefined) { this }
    else { storedOption.filter(_.endTime.isDefined).fold(this)(_.copy(winner = winner, detail = detail)) }
}

object ClubMatchGame {

  /** [[ClubMatchGame.isUndated]] in SQL, for a query that calls this table `g`. */
  private[analysis] val isUndatedSql = SqlLiteral("g.detail IS NOT NULL AND g.end_time IS NULL")

  def createTable: ZIO[PostgresClient, SQLException, Int] =
    transactZIO {
      sql"""CREATE TABLE IF NOT EXISTS club_match_game (
              match_id         BIGINT NOT NULL,
              board            SMALLINT NOT NULL,
              team1_is_white   BOOLEAN NOT NULL,
              game_id          BIGINT,
              start_time       BIGINT,
              end_time         BIGINT,
              winner           TEXT,
              detail           TEXT,
              team1_rating     SMALLINT,
              team2_rating     SMALLINT,
              PRIMARY KEY (match_id, board, team1_is_white),
              FOREIGN KEY (match_id, board) REFERENCES club_match_board (match_id, board) ON DELETE CASCADE
            )""".update.run()
      sql"""CREATE UNIQUE INDEX IF NOT EXISTS idx_club_match_game_game_id
            ON club_match_game (game_id) WHERE game_id IS NOT NULL""".update.run()
    }

  def insertBatch(items: Iterable[ClubMatchGame]): ZIO[PostgresClient, SQLException, BatchUpdateResult] =
    transactZIO {
      batchUpdate(items) { item =>
        sql"""INSERT INTO club_match_game (match_id, board, team1_is_white, game_id,
                start_time, end_time, winner, detail, team1_rating, team2_rating)
              VALUES (${item.matchId}, ${item.board}, ${item.team1IsWhite}, ${item.gameIdOption},
                ${item.startTime}, ${item.endTime},
                ${item.winner}, ${item.detail},
                ${item.team1Rating}, ${item.team2Rating})""".update
      }
    }

  def selectMatch(matchId: ClubMatchId): ZIO[PostgresClient, SQLException, List[ClubMatchGame]] =
    connectZIO {
      sql"""SELECT match_id, board, team1_is_white, game_id, start_time, end_time,
                   winner, detail, team1_rating, team2_rating
            FROM club_match_game WHERE match_id = $matchId""".query[ClubMatchGame].run().toList
    }

  def deleteBoard(matchId: ClubMatchId, board: Short): ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"DELETE FROM club_match_game WHERE match_id = $matchId AND board = $board".update.run()
    }
}
