package ccas.analysis.apps.history

import java.time.Instant

import zio.http.URL

import ccas.analysis.GameScoring
import ccas.analysis.tables.{ClubMatch, ClubMatchBoard, ClubMatchGame}
import ccas.api.clubmatch.ApiDailyMatch
import ccas.api.clubmatch.ApiDailyMatch.*
import ccas.api.clubmatch.ApiMatchBoard.{ApiBoardGame, ApiBoardPlayer}
import ccas.api.misc.enums.*
import ccas.api.misc.subtypes.*

/** Pure transformations from API match data to DB rows. No ZIO effects, no shared state — callable from both
  * `HistoryProcessing.processDailyMatch` (first-time ingest) and `HistoryProcessing.refreshSingleMatchWithBody`
  * (settled-match refresh).
  */
private[history] object HistoryBoardBuilder {

  /** Builds a ClubMatchGame row if there's a match-level outcome, an aborted game's detail or board-level game data.
    * Extracts game ID, start/end times, and post-game ratings from the board API data when available.
    */
  private[history] def buildGameRow(
    matchId: ClubMatchId,
    board: Short,
    team1IsWhite: Boolean,
    winner: Option[BoardGameWinner],
    detail: Option[GameResultDetail],
    boardGame: Option[ApiBoardGame]
  ): Option[ClubMatchGame] =
    Option.when(winner.isDefined || detail.isDefined || boardGame.isDefined) {
      val gameIdOption = boardGame.map(g => g.url.path.segments.last.toLong)
      val startTime    = boardGame.flatMap(_.startTime)
      val endTime      = boardGame.flatMap(_.endTime)

      // team1 is white when team1IsWhite=true, so white=team1, black=team2
      // team1 is black when team1IsWhite=false, so white=team2, black=team1
      val (t1Rating, t2Rating) = boardGame match {
        case Some(g) =>
          if (team1IsWhite) { (finishedRating(g.white), finishedRating(g.black)) }
          else { (finishedRating(g.black), finishedRating(g.white)) }
        case None => (None, None)
      }

      ClubMatchGame(
        matchId = matchId,
        board = board,
        team1IsWhite = team1IsWhite,
        gameIdOption = gameIdOption,
        startTime = startTime,
        endTime = endTime,
        winner = winner,
        detail = detail,
        team1Rating = t1Rating,
        team2Rating = t2Rating
      )
    }

  private[history] def finishedRating(p: Either[URL, ApiBoardPlayer]): Option[Elo] =
    p.toOption.filter(_.result.exists(_.scored)).map(_.rating)

  private[history] case class GameOutcome(winner: Option[BoardGameWinner], detail: Option[GameResultDetail])

  private[history] def normaliseGameOutcome(
    whiteResult: Option[GameResultDetail],
    blackResult: Option[GameResultDetail],
    whiteTeamIsTeam1: Boolean
  ): GameOutcome =
    (whiteResult, blackResult) match {
      case (Some(white), Some(black)) =>
        (white, black) match {
          // Aborted: a double forfeit, so neither side scores, and the detail says why (docs/chess-com-api.md).
          case (unscored, _) if !unscored.scored =>
            GameOutcome(None, Some(unscored))
          case (_, unscored) if !unscored.scored =>
            GameOutcome(None, Some(unscored))
          case (GameResultDetail.Win, loss) =>
            val winner = if (whiteTeamIsTeam1) { BoardGameWinner.Team1 }
            else { BoardGameWinner.Team2 }
            GameOutcome(Some(winner), Some(loss))
          case (loss, GameResultDetail.Win) =>
            val winner = if (whiteTeamIsTeam1) { BoardGameWinner.Team2 }
            else { BoardGameWinner.Team1 }
            GameOutcome(Some(winner), Some(loss))
          case (draw, _) if draw.category.contains(GameResult.Draw) =>
            GameOutcome(Some(BoardGameWinner.Draw), Some(draw))
          case _ =>
            // Mismatched results — treat as not played
            GameOutcome(None, None)
        }
      case _ =>
        // Unfinished, or one side played and the other didn't — treat as not played
        GameOutcome(None, None)
    }

  /** Doubled scores for the two sides — of a single game, or of a board once its two games are added. Named rather
    * than a `(Short, Short)` because the sides are the same type: a transposition anywhere on the path from here to
    * `club_match_board` would invert a result silently.
    */
  private[history] final case class ScoreX2(team1: Short, team2: Short)

  private[history] def computeScoreX2(
    game1Winner: Option[BoardGameWinner],
    game2Winner: Option[BoardGameWinner],
    team1FairPlay: Boolean,
    team2FairPlay: Boolean
  ): ScoreX2 = {
    def gameScore(winner: Option[BoardGameWinner]): ScoreX2 = {
      val t1 = GameScoring.classifyGame(winner, team1FairPlay, team2FairPlay).fold(0)(_.scoreX2)
      val t2 = winner.fold(0)(_ => 2 - t1)
      ScoreX2(t1.toShort, t2.toShort)
    }

    val g1 = gameScore(game1Winner)
    val g2 = gameScore(game2Winner)
    ScoreX2((g1.team1 + g2.team1).toShort, (g1.team2 + g2.team2).toShort)
  }

  /** Computes expected board scores from match-level data alone (no board endpoint needed). */
  private[history] def computeExpectedScores(dailyMatch: ApiDailyMatch): Map[Short, ScoreX2] =
    dailyMatch match {
      case _: ApiDailyMatchRegistered => Map.empty
      case _ =>
        val teams   = dailyMatch.teams
        val team1Fp = teams.team1.fairPlayRemovals.map(_.value)
        val team2Fp = teams.team2.fairPlayRemovals.map(_.value)

        val team1ByBoard: Map[Short, MatchPlayerStarted] = teams.team1.players.collect { case p: MatchPlayerStarted =>
          p.board.path.segments.last.toShort -> p
        }.toMap
        val team2ByBoard: Map[Short, MatchPlayerStarted] = teams.team2.players.collect { case p: MatchPlayerStarted =>
          p.board.path.segments.last.toShort -> p
        }.toMap

        val allBoards = team1ByBoard.keySet ++ team2ByBoard.keySet
        allBoards.flatMap { boardNum =>
          for {
            t1 <- team1ByBoard.get(boardNum)
            t2 <- team2ByBoard.get(boardNum)
          } yield {
            val t1FairPlay = team1Fp.contains(t1.username.value)
            val t2FairPlay = team2Fp.contains(t2.username.value)
            val g1 = normaliseGameOutcome(
              whiteResult = t1.playedAsWhite,
              blackResult = t2.playedAsBlack,
              whiteTeamIsTeam1 = true
            )
            val g2 = normaliseGameOutcome(
              whiteResult = t2.playedAsWhite,
              blackResult = t1.playedAsBlack,
              whiteTeamIsTeam1 = false
            )
            boardNum -> computeScoreX2(g1.winner, g2.winner, t1FairPlay, t2FairPlay)
          }
        }.toMap
    }

  /** True if a match's stored rows need no rebuild: the scores are `expected`, and every finished game has its end
    * date, without which it may also hold the board's other game's details (#681).
    */
  private[history] def boardsUpToDate(
    expected: Map[Short, ScoreX2],
    boards: List[ClubMatchBoard],
    games: List[ClubMatchGame]
  ): Boolean =
    scoresMatch(expected, boards) && !games.exists(_.isUndated)

  /** Returns true if the expected board scores match the existing DB rows exactly. */
  private[history] def scoresMatch(
    expected: Map[Short, ScoreX2],
    existing: List[ClubMatchBoard]
  ): Boolean =
    expected.size == existing.size && existing.forall { b =>
      expected.get(b.board).contains(ScoreX2(b.team1ScoreX2, b.team2ScoreX2))
    }

  private[history] def buildClubMatchRow(
    matchId: ClubMatchId,
    dailyMatch: ApiDailyMatch,
    team1ClubIdOption: Option[ClubId],
    team2ClubIdOption: Option[ClubId],
    fetchedAt: Instant
  ): ClubMatch = {
    val teams = dailyMatch.teams
    val (startTime, endTime) = dailyMatch match {
      case m: ApiDailyMatchFinished =>
        (Some(Instant.ofEpochSecond(m.startTime)), Some(Instant.ofEpochSecond(m.endTime)))
      case m: ApiDailyMatchCancelled =>
        (Some(Instant.ofEpochSecond(m.startTime)), Some(Instant.ofEpochSecond(m.endTime)))
      case m: ApiDailyMatchInProgress => (Some(Instant.ofEpochSecond(m.startTime)), None)
      case m: ApiDailyMatchRegistered => (m.startTime.map(Instant.ofEpochSecond), None)
    }
    ClubMatch(
      matchId = matchId,
      name = dailyMatch.name,
      status = dailyMatch.status,
      timeClass = dailyMatch.settings.timeClass,
      startTime = startTime,
      endTime = endTime,
      boards = dailyMatch.boards.toShort,
      team1ClubIdOption = team1ClubIdOption,
      team1ScoreX2 = (teams.team1.score * 2).toShort,
      team2ClubIdOption = team2ClubIdOption,
      team2ScoreX2 = (teams.team2.score * 2).toShort,
      fetchedAt = fetchedAt,
      // Only the settled-refresh path (HistoryProcessing.refreshSingleMatchWithBody) knows the fetch's content
      // hash; it overrides this via `.copy` before upserting. Every other caller leaves it unset.
      processedBodyHash = None
    )
  }
}
