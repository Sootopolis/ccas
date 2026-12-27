package ccas.api.player

import zio.Chunk
import zio.http.URL
import zio.json.{jsonMemberNames, JsonDecoder, SnakeCase}

import ccas.api.misc.subtypes.{TournamentSlug, Username}
import ccas.api.player.ApiPlayerTournaments.ApiPlayerTournament
import ccas.utils.json.JsonDecoding.given

@jsonMemberNames(SnakeCase)
final case class ApiPlayerTournaments(
  finished: Chunk[ApiPlayerTournament],
  inProgress: Chunk[ApiPlayerTournament],
  registered: Chunk[ApiPlayerTournament]
) derives JsonDecoder

object ApiPlayerTournaments {
  def getUrl(username: Username): URL = ApiPlayer.getUrl(username).addPath("tournaments")

  // Union type: fields vary by category (registered has minimal fields, finished has the most).
  // status is a raw String because values span contexts:
  //   finished/in-progress: "eliminated", "active", "winner", "withdrew", "removed", "registered"
  //   registration: "invited", "registered"
  @jsonMemberNames(SnakeCase)
  final case class ApiPlayerTournament(
    url: URL,
    `@id`: URL,
    wins: Option[Int],
    losses: Option[Int],
    draws: Option[Int],
    pointsAwarded: Option[Double],
    placement: Option[Int],
    status: String,
    totalPlayers: Option[Int]
  ) derives JsonDecoder {
    def slug: TournamentSlug = TournamentSlug.fromUrl(`@id`)
  }
}
