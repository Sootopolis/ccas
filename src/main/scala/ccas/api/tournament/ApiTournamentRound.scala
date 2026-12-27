package ccas.api.tournament

import zio.Chunk
import zio.http.URL
import zio.json.{jsonMemberNames, JsonDecoder, SnakeCase}

import ccas.api.misc.Hosts
import ccas.api.misc.subtypes.{TournamentSlug, Username}

@jsonMemberNames(SnakeCase)
final case class ApiTournamentRound(
  players: Chunk[ApiTournamentRound.ApiTournamentRoundPlayer]
) derives JsonDecoder {

  /** The names less than a group's length from `place`, nearest first. Results move a player about within their group, so
    * one stored at `place` should be among them still (`docs/chess-com-api.md`, "A round 1 page changes order while the
    * round is played").
    */
  def usernamesNear(place: Int): List[Username] =
    List.range(1 - ApiTournamentRound.LargestGroup, ApiTournamentRound.LargestGroup).sortBy(_.abs)
      .flatMap(offset => players.lift(place + offset)).map(_.username)
}

object ApiTournamentRound {

  /** The largest seen in a daily tournament, not a documented limit. */
  private val LargestGroup = 12

  /** Round 1's page, the one a `PlayerTournamentRef`'s position counts on. Other pages order the players differently
    * (`docs/chess-com-api.md`, "A tournament's pages order its players differently").
    */
  def firstRoundUrl(slug: TournamentSlug): URL =
    Hosts.api.addPath("tournament").addPath(slug.value).addPath("1")

  @jsonMemberNames(SnakeCase)
  final case class ApiTournamentRoundPlayer(
    username: Username
  ) derives JsonDecoder
}
