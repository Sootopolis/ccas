package ccas.api.club

import java.time.Instant

import zio.Chunk
import zio.http.URL
import zio.json.{jsonMemberNames, JsonDecoder, SnakeCase}

import ccas.api.club.ApiClubMatches.{ApiClubMatchFinished, ApiClubMatchInProgress, ApiClubMatchRegistered}
import ccas.api.misc.enums.TimeClass
import ccas.api.misc.subtypes.ClubSlug
import ccas.utils.json.JsonDecoding.given

@jsonMemberNames(SnakeCase)
final case class ApiClubMatches(
  finished: Chunk[ApiClubMatchFinished],
  inProgress: Chunk[ApiClubMatchInProgress],
  registered: Chunk[ApiClubMatchRegistered]
) derives JsonDecoder {
  def dailyFinished: Chunk[ApiClubMatchFinished] = finished.filter(_.timeClass == TimeClass.Daily)

  def dailyInProgress: Chunk[ApiClubMatchInProgress] = inProgress.filter(_.timeClass == TimeClass.Daily)

  def dailyRegistered: Chunk[ApiClubMatchRegistered] = registered.filter(_.timeClass == TimeClass.Daily)

  /** When the club's latest match started. A match in registration doesn't count: it can stay open for years
    * (docs/chess-com-api.md, "A match can stay in registration for years"). A cancelled match does count, by its planned
    * start, as the list doesn't mark it.
    */
  def latestStart: Option[Instant] =
    (inProgress.map(_.startTime) ++ finished.map(_.startTime)).maxOption.map(Instant.ofEpochSecond)
}

object ApiClubMatches {
  sealed trait ApiClubMatch {
    val `@id`: URL
  }

  @jsonMemberNames(SnakeCase)
  final case class ApiClubMatchRegistered(name: String, `@id`: URL, opponent: URL, timeClass: TimeClass)
      extends ApiClubMatch derives JsonDecoder

  @jsonMemberNames(SnakeCase)
  final case class ApiClubMatchInProgress(
    name: String,
    `@id`: URL,
    opponent: URL,
    timeClass: TimeClass,
    startTime: Long
  ) extends ApiClubMatch derives JsonDecoder

  @jsonMemberNames(SnakeCase)
  final case class ApiClubMatchFinished(
    name: String,
    `@id`: URL,
    opponent: URL,
    timeClass: TimeClass,
    startTime: Long
  ) extends ApiClubMatch derives JsonDecoder

  def getUrl(clubSlug: ClubSlug): URL = ApiClub.getUrl(clubSlug).addPath("matches")
}
