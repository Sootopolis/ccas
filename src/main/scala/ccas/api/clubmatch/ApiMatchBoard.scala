package ccas.api.clubmatch

import zio.Chunk
import zio.http.URL
import zio.json.{jsonMemberNames, DeriveJsonDecoder, JsonDecoder, SnakeCase}

import ccas.api.clubmatch.ApiMatchBoard.ApiBoardGame
import ccas.api.misc.Accuracies
import ccas.api.misc.enums.GameResultDetail
import ccas.api.misc.subtypes.{ClubMatchId, Elo, Username}
import ccas.utils.json.JsonDecoding.given

@jsonMemberNames(SnakeCase)
final case class ApiMatchBoard(boardScores: Map[Username, Double], games: Chunk[ApiBoardGame]) {

  /** Every player on the board, once each. */
  def usernames: List[Username] = games.toList.flatMap(_.usernames).distinct

  /** The player's score on the board, doubled so that it stays whole: 0 for a player it doesn't list. */
  def scoreX2(username: Username): Short = (boardScores.getOrElse(username, 0.0) * 2).round.toShort

  /** The game `white` played with White against `black`. Either name identifies it, since a board can know a renamed
    * player by a newer name than the match page does.
    */
  def gameBetween(white: Username, black: Username): Option[ApiBoardGame] =
    games.find(game => game.whiteUsernameOption.contains(white) || game.blackUsernameOption.contains(black))
}

object ApiMatchBoard {
  def dailyUrl(clubMatchId: ClubMatchId, boardId: Int): URL =
    ApiDailyMatch.getUrl(clubMatchId).addPath(boardId.toString)

  def liveUrl(clubMatchId: ClubMatchId, boardId: Int): URL =
    ApiLiveMatch.getUrl(clubMatchId).addPath(boardId.toString)

  private given JsonDecoder[Either[URL, ApiBoardPlayer]] =
    JsonDecoder[URL].orElseEither(JsonDecoder[ApiBoardPlayer])

  // Not a `require`: what a constructor throws while decoding is a defect, which stops the run (#721).
  given JsonDecoder[ApiMatchBoard] = DeriveJsonDecoder.gen[ApiMatchBoard].mapOrFail { board =>
    val count = board.games.length
    Either.cond(count == 1 || count == 2, board, s"a board has 1 or 2 games, not $count")
  }

  @jsonMemberNames(SnakeCase)
  final case class ApiBoardGame(
    white: Either[URL, ApiBoardPlayer],
    black: Either[URL, ApiBoardPlayer],
    accuracies: Option[Accuracies],
    url: URL,
    fen: String,
    pgn: Option[String],
    startTime: Option[Long],
    endTime: Option[Long],
    timeControl: String,
    rules: Option[String],
    rated: Boolean,
    eco: Option[URL],
    `match`: Option[URL]
  ) derives JsonDecoder {

    /** Both sides' usernames. A side that decodes as a bare URL is named by its last path segment, and dropped for a
      * closed-account placeholder with an empty path (defensive against Chess.com edge cases — every observed URL has
      * a `/pub/player/<name>` shape, but a caller should not throw if the API ever ships an unusual response).
      */
    def usernames: List[Username] = List(whiteUsernameOption, blackUsernameOption).flatten

    private[ApiMatchBoard] def whiteUsernameOption: Option[Username] = usernameOf(white)
    private[ApiMatchBoard] def blackUsernameOption: Option[Username] = usernameOf(black)

    private def usernameOf(side: Either[URL, ApiBoardPlayer]): Option[Username] = side match {
      case Right(player) => Some(player.username)
      case Left(url)     => url.path.segments.lastOption.map(Username.wrap)
    }
  }

  @jsonMemberNames(SnakeCase)
  final case class ApiBoardPlayer(username: Username, rating: Elo, result: Option[GameResultDetail], `@id`: URL)
      derives JsonDecoder
}
