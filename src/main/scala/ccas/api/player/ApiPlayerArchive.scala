package ccas.api.player

import java.time.Instant
import java.util.UUID

import zio.Chunk
import zio.http.URL
import zio.json.{jsonMemberNames, JsonDecoder, SnakeCase}

import ccas.api.misc.Accuracies
import ccas.api.misc.enums.GameResultDetail
import ccas.api.misc.subtypes.{Elo, Username}
import ccas.api.player.ApiPlayerArchive.ApiPlayerArchiveGame
import ccas.utils.json.JsonDecoding.given

@jsonMemberNames(SnakeCase)
final case class ApiPlayerArchive(games: Chunk[ApiPlayerArchiveGame]) derives JsonDecoder {

  /** [[games]] less those nobody finished, which no count of finished games should include. */
  def playedGames: Chunk[ApiPlayerArchiveGame] = games.filter(_.played)

  /** The daily [[playedGames]] that ended at `since` or later. */
  def playedDailyGames(since: Instant): Chunk[ApiPlayerArchiveGame] =
    playedGames.filter(game => game.timeClass == "daily" && game.endTime >= since.getEpochSecond)
}

object ApiPlayerArchive {

  @jsonMemberNames(SnakeCase)
  final case class ApiPlayerArchiveGame(
    white: ApiPlayerArchiveGamePlayer,
    black: ApiPlayerArchiveGamePlayer,
    rated: Boolean,
    accuracies: Option[Accuracies],
    URL: URL,
    fen: String,
    pgn: Option[String],
    tcn: String,
    UUID: UUID,
    initialSetup: String,
    startTime: Option[Long],
    endTime: Long,
    timeControl: String,
    rules: Option[String],
    eco: Option[URL],
    tournament: Option[URL],
    `match`: Option[URL],
    timeClass: String
  ) derives JsonDecoder {

    /** False for a game nobody finished, such as an aborted one. */
    def played: Boolean = white.result.scored && black.result.scored

    /** Whether each side's `rating` is their rating at standard chess, not at a variant with one of its own. */
    def hasStandardRatings: Boolean = rules.contains("chess")

    /** The side `username` played: white if it is white's username, else black. */
    def sideOf(username: Username): ApiPlayerArchiveGamePlayer = if (white.username == username) white else black

    /** The side `username` played against: black if it is white's username, else white. */
    def opponentOf(username: Username): ApiPlayerArchiveGamePlayer = if (white.username == username) black else white
  }

  @jsonMemberNames(SnakeCase)
  final case class ApiPlayerArchiveGamePlayer(
    username: Username,
    `@id`: URL,
    rating: Elo,
    uuid: UUID,
    result: GameResultDetail
  ) derives JsonDecoder

  def getUrl(username: Username, year: Int, month: Int): URL = {
    require(year > 1970, "year must be greater than 1970")
    require((1 to 12).contains(month), "month must be between 1 and 12")
    val monthString = f"$month%02d"
    ApiPlayerGamesCurrent.getUrl(username).addPath(year.toString).addPath(monthString)
  }
}
