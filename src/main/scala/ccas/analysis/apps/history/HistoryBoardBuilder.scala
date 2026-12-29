package ccas.analysis.apps.history

import java.time.Instant

import zio.http.URL

import ccas.analysis.GameScoring
import ccas.analysis.tables.{ClubMatch, ClubMatchBoard, ClubMatchGame, PlayerName}
import ccas.api.clubmatch.{ApiDailyMatch, ApiMatchBoard}
import ccas.api.clubmatch.ApiDailyMatch.*
import ccas.api.clubmatch.ApiMatchBoard.{ApiBoardGame, ApiBoardPlayer}
import ccas.api.misc.enums.*
import ccas.api.misc.subtypes.*

/** Pure transformations from API match data to DB rows. No ZIO effects, no shared state — callable from
  * `HistoryProcessing.saveMatchPage` (a match whose page was read) and `HistoryProcessing.readBoardsInstead` (one whose
  * page fails).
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

  /** Which of a board's players were removed for fair play. */
  private[history] final case class FairPlayFlags(team1: Boolean, team2: Boolean) {
    def or(other: FairPlayFlags): FairPlayFlags = FairPlayFlags(team1 || other.team1, team2 || other.team2)
  }

  /** A board's two players by team, under the names a page gives them. */
  private[history] final case class BoardSides(team1: Username, team2: Username) {

    /** The game on a board's page in which team 1 has White, or the one in which it has Black. */
    def gameOn(page: ApiMatchBoard, team1IsWhite: Boolean): Option[ApiBoardGame] =
      if (team1IsWhite) { page.gameBetween(white = team1, black = team2) }
      else { page.gameBetween(white = team2, black = team1) }
  }

  /** What the match page alone says of a board, `asWhite` being the game in which team 1 has White. */
  private[history] final case class ExpectedBoard(
    number: Short,
    sides: BoardSides,
    asWhite: GameOutcome,
    asBlack: GameOutcome,
    flags: FairPlayFlags
  ) {
    def outcome(team1IsWhite: Boolean): GameOutcome =
      if (team1IsWhite) { asWhite }
      else { asBlack }

    /** True if the match page has no result, an abort included, for a game of this board stored as finished. */
    def lags(storedGames: Iterable[ClubMatchGame]): Boolean =
      storedGames.exists(g => g.board == number && g.detail.isDefined && outcome(g.team1IsWhite).detail.isEmpty)
  }

  /** The boards a match page lists, of which it has none until the match starts, or if it was cancelled. Left if
    * it lists a player from one team only on some board, with the numbers of those boards.
    */
  private[history] def computeExpectedBoards(dailyMatch: ApiDailyMatch): Either[List[Short], List[ExpectedBoard]] = {
    def playersByBoard(team: ApiDailyMatchTeam): Map[Short, MatchPlayerStarted] =
      team.players.collect { case p: MatchPlayerStarted => p.board.path.segments.last.toShort -> p }.toMap

    val teams        = dailyMatch.teams
    val team1ByBoard = playersByBoard(teams.team1)
    val team2ByBoard = playersByBoard(teams.team2)
    val paired       = team1ByBoard.keySet & team2ByBoard.keySet
    val unpaired     = (team1ByBoard.keySet | team2ByBoard.keySet) -- paired

    def expectedBoard(number: Short): ExpectedBoard = {
      val player1 = team1ByBoard(number)
      val player2 = team2ByBoard(number)
      ExpectedBoard(
        number = number,
        sides = BoardSides(team1 = player1.username, team2 = player2.username),
        asWhite = normaliseGameOutcome(
          whiteResult = player1.playedAsWhite,
          blackResult = player2.playedAsBlack,
          whiteTeamIsTeam1 = true
        ),
        asBlack = normaliseGameOutcome(
          whiteResult = player2.playedAsWhite,
          blackResult = player1.playedAsBlack,
          whiteTeamIsTeam1 = false
        ),
        flags = FairPlayFlags(
          team1 = teams.team1.fairPlayRemovals.contains(player1.username),
          team2 = teams.team2.fairPlayRemovals.contains(player2.username)
        )
      )
    }

    Either.cond(unpaired.isEmpty, paired.toList.sorted.map(expectedBoard), unpaired.toList.sorted)
  }

  /** A match's rows in `club_match_board` and `club_match_game`. */
  private[history] final case class MatchRows(boards: Set[ClubMatchBoard], games: Set[ClubMatchGame]) {

    /** The boards whose own page has something to add: those with no game stored, and those with a finished game that
      * lacks its end date, which may also hold the board's other game's details (#681).
      */
    def boardsToRequest: Set[Short] = {
      val gamesByBoard = games.groupBy(_.board)
      boards.map(_.board).filter(number => gamesByBoard.get(number).forall(_.exists(_.isUndated)))
    }

    def lacksAPlayer: Boolean = boards.exists(b => b.team1PlayerIdOption.isEmpty || b.team2PlayerIdOption.isEmpty)

    /** The boards whose row or games aren't the same in `other`, those only one of the two has included. */
    def boardsDifferingFrom(other: MatchRows): Set[Short] = {
      def oneSided[A](these: Set[A], those: Set[A]) = (these diff those) ++ (those diff these)
      oneSided(boards, other.boards).map(_.board) ++ oneSided(games, other.games).map(_.board)
    }
  }

  /** What a run learned of a board beyond the match page: who plays it, where its row doesn't say, and its own page. */
  private[history] final case class BoardRead(
    team1PlayerIdOption: Option[PlayerId],
    team2PlayerIdOption: Option[PlayerId],
    pageOption: Option[ApiMatchBoard]
  )

  /** A match's rows once its page, and what was read of its boards, are merged into those `stored`. The match page
    * gives each game's result and the fair-play flags; the board's own page or, failing that, its stored games give the
    * rest. A stored result stays though the match page lacks it, with the removals stored beside it, and so do the
    * stored players: a started match can't change them, while a name on its page can pass to someone else. A board the
    * match page doesn't list is dropped.
    */
  private[history] def mergeMatchPage(
    matchId: ClubMatchId,
    expected: List[ExpectedBoard],
    stored: MatchRows,
    reads: Map[Short, BoardRead]
  ): MatchRows = {
    val storedBoards = stored.boards.map(board => board.board -> board).toMap
    val storedGames  = stored.games.toList.groupBy(_.board)
    val merged = expected.map { board =>
      val storedOption = storedBoards.get(board.number)
      val readOption   = reads.get(board.number)
      val ownGames     = storedGames.getOrElse(board.number, Nil)
      val games        = gamesOnMatchPage(matchId, board, ownGames, pageOption = readOption.flatMap(_.pageOption))
      // A page behind on a board's results may be behind on its removals too, so it can't clear one.
      val flags = storedOption.filter(_ => board.lags(ownGames)).map(storedFlags).fold(board.flags)(board.flags.or)
      val score = scoreOf(games, flags)
      val row = ClubMatchBoard(
        matchId = matchId,
        board = board.number,
        team1PlayerIdOption =
          storedOption.flatMap(_.team1PlayerIdOption).orElse(readOption.flatMap(_.team1PlayerIdOption)),
        team1FairPlay = flags.team1,
        team2PlayerIdOption =
          storedOption.flatMap(_.team2PlayerIdOption).orElse(readOption.flatMap(_.team2PlayerIdOption)),
        team2FairPlay = flags.team2,
        team1ScoreX2 = score.team1,
        team2ScoreX2 = score.team2
      )
      row -> games
    }
    val (boards, games) = merged.unzip
    MatchRows(boards.toSet, games.flatten.toSet)
  }

  private def gamesOnMatchPage(
    matchId: ClubMatchId,
    board: ExpectedBoard,
    stored: List[ClubMatchGame],
    pageOption: Option[ApiMatchBoard]
  ): List[ClubMatchGame] = {
    def game(team1IsWhite: Boolean): Option[ClubMatchGame] = {
      val outcome   = board.outcome(team1IsWhite)
      val boardGame = pageOption.flatMap(board.sides.gameOn(_, team1IsWhite))
      buildGameRow(matchId, board.number, team1IsWhite, outcome.winner, outcome.detail, boardGame)
    }
    mergeGames(stored, asWhite = game(team1IsWhite = true), asBlack = game(team1IsWhite = false))
  }

  private def storedFlags(board: ClubMatchBoard): FairPlayFlags =
    FairPlayFlags(team1 = board.team1FairPlay, team2 = board.team2FairPlay)

  // === One board from its own page ===

  /** A board's rows once its page is merged into them. `scoreExplained` is false when the page's score doesn't fit
    * its games and the fair-play flags, stored or added.
    */
  private[history] final case class MergedBoard(
    board: ClubMatchBoard,
    games: List[ClubMatchGame],
    scoreExplained: Boolean
  )

  /** Which of the page's two players is on which team, by the names `stored`'s players hold or once held. One known
    * name places both, so a rename we haven't seen is no obstacle, but names change hands: a placement that fits both
    * comes first, then one by a current name. None if no name is known, or they disagree.
    */
  private[history] def sidesOf(
    stored: ClubMatchBoard,
    names: List[PlayerName],
    page: ApiMatchBoard
  ): Option[BoardSides] =
    page.usernames match {
      case List(first, second) =>
        def sidesBy(known: List[PlayerName], fitting: Int): Option[BoardSides] = {
          def isName(playerIdOption: Option[PlayerId], username: Username): Boolean =
            known.exists(name => playerIdOption.contains(name.playerId) && name.username == username)
          List(BoardSides(first, second), BoardSides(second, first)).filter { sides =>
            val fits =
              List(isName(stored.team1PlayerIdOption, sides.team1), isName(stored.team2PlayerIdOption, sides.team2))
            fits.count(identity) >= fitting
          } match {
            case List(only) => Some(only)
            case _          => None
          }
        }
        sidesBy(names, fitting = 2)
          .orElse(sidesBy(names.filter(_.until.isEmpty), fitting = 1))
          .orElse(sidesBy(names, fitting = 1))
      case _ => None
    }

  /** Merges a board's page into the rows stored for it, for a match whose own page can't be read. The page can add a
    * fair-play flag but not clear one, and an older view of a game doesn't undo its stored result.
    */
  private[history] def mergeBoardPage(
    stored: ClubMatchBoard,
    storedGames: List[ClubMatchGame],
    page: ApiMatchBoard,
    sides: BoardSides
  ): MergedBoard = {
    val asWhite     = gameFromPage(stored, page, sides, team1IsWhite = true)
    val asBlack     = gameFromPage(stored, page, sides, team1IsWhite = false)
    val games       = mergeGames(storedGames.filter(_.board == stored.board), asWhite, asBlack)
    val flagsOption = fairPlayFlags(storedFlags(stored), List(asWhite, asBlack).flatten, page, sides)
    val flags       = flagsOption.getOrElse(storedFlags(stored))
    val score       = scoreOf(games, flags)
    MergedBoard(
      board = stored.copy(
        team1FairPlay = flags.team1,
        team2FairPlay = flags.team2,
        team1ScoreX2 = score.team1,
        team2ScoreX2 = score.team2
      ),
      games = games,
      scoreExplained = flagsOption.isDefined
    )
  }

  private def gameFromPage(
    stored: ClubMatchBoard,
    page: ApiMatchBoard,
    sides: BoardSides,
    team1IsWhite: Boolean
  ): Option[ClubMatchGame] =
    sides.gameOn(page, team1IsWhite).flatMap { game =>
      val outcome = normaliseGameOutcome(
        whiteResult = game.white.toOption.flatMap(_.result),
        blackResult = game.black.toOption.flatMap(_.result),
        whiteTeamIsTeam1 = team1IsWhite
      )
      buildGameRow(stored.matchId, stored.board, team1IsWhite, outcome.winner, outcome.detail, Some(game))
    }

  /** A board's stored games with those a page gives, `asWhite` being the one in which team 1 has White. */
  private def mergeGames(
    storedGames: List[ClubMatchGame],
    asWhite: Option[ClubMatchGame],
    asBlack: Option[ClubMatchGame]
  ): List[ClubMatchGame] = {
    def storedOption(team1IsWhite: Boolean) = storedGames.find(_.team1IsWhite == team1IsWhite)
    List(
      mergeGame(storedOption(team1IsWhite = true), pageOption = asWhite, otherPageOption = asBlack),
      mergeGame(storedOption(team1IsWhite = false), pageOption = asBlack, otherPageOption = asWhite)
    ).flatten
  }

  private def mergeGame(
    storedOption: Option[ClubMatchGame],
    pageOption: Option[ClubMatchGame],
    otherPageOption: Option[ClubMatchGame]
  ): Option[ClubMatchGame] = {
    // A row stored before #681 can hold the id and dates of the board's other game: only its result is right.
    val ownOption = storedOption.flatMap { game =>
      if (game.gameIdOption.isDefined && otherPageOption.exists(_.gameIdOption == game.gameIdOption)) {
        Option.when(game.detail.isDefined)(game.withoutBoardDetails)
      } else { Some(game) }
    }
    pageOption.map(_.orDetailsOf(ownOption)).fold(ownOption) { fromPage =>
      ownOption.filter(_.detail.isDefined) match {
        case Some(finished) =>
          if (finished.isComplete && !fromPage.isComplete) { Some(finished) }
          else if (fromPage.detail.isEmpty) { Some(fromPage.copy(winner = finished.winner, detail = finished.detail)) }
          else { Some(fromPage) }
        case None => Some(fromPage)
      }
    }
  }

  private def scoreOf(games: List[ClubMatchGame], flags: FairPlayFlags): ScoreX2 = {
    def winnerWhen(team1IsWhite: Boolean) = games.find(_.team1IsWhite == team1IsWhite).flatMap(_.winner)
    computeScoreX2(winnerWhen(team1IsWhite = true), winnerWhen(team1IsWhite = false), flags.team1, flags.team2)
  }

  /** The `stored` flags or, where the page's score needs one more, those with it: a removed player scores 0 for every
    * finished game, though the games keep their results (docs/chess-com-api.md, "A board's score shows a fair-play
    * removal"). None if the score doesn't fit, or shows no removal where one is stored. How an aborted game scores is
    * unknown, so a board with one keeps its flags.
    */
  private def fairPlayFlags(
    stored: FairPlayFlags,
    pageGames: List[ClubMatchGame],
    page: ApiMatchBoard,
    sides: BoardSides
  ): Option[FairPlayFlags] =
    if (pageGames.exists(_.detail.exists(!_.scored))) { Some(stored) }
    else {
      val pageScore      = ScoreX2(team1 = page.scoreX2(sides.team1), team2 = page.scoreX2(sides.team2))
      val showsNoRemoval = scoreOf(pageGames, FairPlayFlags(team1 = false, team2 = false)) == pageScore
      val candidates =
        if (showsNoRemoval) { List(stored) }
        else {
          List(stored, stored.copy(team1 = true), stored.copy(team2 = true), FairPlayFlags(team1 = true, team2 = true))
        }
      candidates.find(scoreOf(pageGames, _) == pageScore)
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
      // `HistoryProcessing.saveMatchPage` sets it, on a refresh, once no board has anything to add.
      processedBodyHash = None
    )
  }
}
