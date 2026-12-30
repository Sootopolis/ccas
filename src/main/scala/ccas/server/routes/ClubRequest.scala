package ccas.server.routes

import java.net.URLEncoder
import java.nio.charset.StandardCharsets

import zio.{Chunk, IO, RIO, ZIO}
import zio.http.Request
import zio.json.{jsonField, DeriveJsonCodec, JsonCodec}

import ccas.analysis.apps.{ClubQuery, ClubRef, ClubResolution, NamedClub, UpstreamClub}
import ccas.analysis.tables.ManagedClub
import ccas.api.club.ApiClub
import ccas.api.misc.subtypes.{ClubId, ClubSlug}
import ccas.utils.client.{ChessComClient, ChessComUnavailableException}
import ccas.utils.errors.{BadRequestException, ConflictException}
import ccas.utils.sql.PostgresClient

/** What a synchronous request that names a club did with it. `club` labels it for a human, as `ClubJobResult`'s does.
  * `result` is present exactly when `resolution` found a club to act on, so a caller reads a miss or an ambiguity from
  * the resolution rather than from a status code; a failure past resolution is still an HTTP error.
  */
private[ccas] final case class ClubResult[A](
  club: String,
  resolution: ClubResolution,
  @jsonField("result") resultOption: Option[A]
) {

  /** The club acted on and what came of it, or why nothing was done. */
  def toEither: Either[String, (NamedClub, A)] =
    resolution.runnable.flatMap(ref => resultOption.map(ref -> _).toRight(notActed))

  /** [[toEither]] for a request answered by [[ClubRequest.runOnReached]], which may act on a club holding no name. When
    * nothing was done, the reason is the resolution's own where it has one — a server that answered through
    * [[ClubRequest.run]] leaves a nameless club untouched for that reason.
    */
  def reachedEither: Either[String, (ClubRef, A)] =
    (resolution.reachedOption, resultOption) match {
      case (Some(ref), Some(result)) => Right((ref, result))
      case _                         => Left(resolution.runnable.swap.getOrElse(notActed))
    }

  private def notActed: String = s"the server did not act on $club"
}

object ClubResult {
  given [A: JsonCodec]: JsonCodec[ClubResult[A]] = DeriveJsonCodec.gen
}

/** The server half of naming a club. Every route that takes one reads it as a [[ClubQuery]] and resolves it the way a
  * job submit does — local reach, then Chess.com for a name only history knows — so a name means the same club
  * whichever command it is typed into (ADR 0016, #254). Managing a club goes further, putting every name to Chess.com
  * ([[runFinding]], #180). A ClubData submission's are resolved the same way, but by its job, which takes several. A
  * body carries the query as JSON; a URL carries it as exactly one of two query parameters.
  */
object ClubRequest {
  private val ClubIdParam = "clubId"
  private val SlugParam   = "slug"

  /** The query string naming the club, then each of `params` that has a value. */
  def queryString(query: ClubQuery, params: (String, Option[String])*): String = {
    val club = query match {
      case ClubQuery.ById(clubId) => ClubIdParam -> ClubId.unwrap(clubId).toString
      case ClubQuery.BySlug(slug) => SlugParam   -> ClubSlug.unwrap(slug)
    }
    (club +: params.collect { case (name, Some(value)) => name -> value })
      .map((name, value) => s"$name=${URLEncoder.encode(value, StandardCharsets.UTF_8)}")
      .mkString("&")
  }

  /** Every value given for each parameter, so a repeated one is refused rather than silently narrowed to its first. */
  def fromParams(clubIds: Chunk[String], slugs: Chunk[String]): Either[String, ClubQuery] =
    (clubIds.toList, slugs.toList) match {
      case (List(raw), Nil) =>
        raw.trim.toLongOption
          .filter(_ > 0L)
          .map(id => ClubQuery.ById(ClubId(id)))
          .toRight(s"'$ClubIdParam' must be a positive integer, got '$raw'")
      case (Nil, List(raw)) if raw.trim.nonEmpty => Right(ClubQuery.BySlug(ClubSlug(raw.trim)))
      case (Nil, List(_))                        => Left(s"'$SlugParam' must not be blank")
      case _ => Left(s"name the club with exactly one '$ClubIdParam' or '$SlugParam'")
    }

  def query(req: Request): IO[BadRequestException, ClubQuery] =
    ZIO
      .fromEither(fromParams(req.queryParams(ClubIdParam), req.queryParams(SlugParam)))
      .mapError(BadRequestException(_))

  /** [[ClubResolution.resolveAndAdjudicate]], keeping the local answer through an outage too, or when Chess.com is slow:
    * adjudication only refines a usable answer, so neither must fail a submit (ADR 0034).
    */
  def resolve(query: ClubQuery): RIO[ChessComClient & PostgresClient, ClubResolution] =
    ZIO.serviceWithZIO[ChessComClient] { client =>
      ClubResolution.resolve(query).flatMap { local =>
        throughOutage(query, local)(client.promptly(ClubResolution.adjudicate(client, local)))
      }
    }

  private def throughOutage[R, A](query: ClubQuery, local: A)(ask: RIO[R, A]): RIO[R, A] =
    ask.catchSomeDefect { case outage: ChessComUnavailableException =>
      ZIO.logWarning(s"  Upstream check for ${query.describe} failed, keeping the local answer: ${outage.getMessage}")
        .as(local)
    }

  /** The club's name once resolution found one, else the query as it arrived. */
  def label(query: ClubQuery, resolution: ClubResolution): String =
    resolution.runnable.fold(_ => query.describe, club => ClubSlug.unwrap(club.slug))

  /** The command that manages the club `slug` names, for an operator to paste. After `--`, a name that starts with a dash
    * isn't read as an option.
    */
  def addCommand(slug: String): String = {
    val marker = if (slug.startsWith("-")) { "-- " }
    else { "" }
    s"ccas club add $marker$slug"
  }

  /** Why a request is refused for a club this deployment doesn't manage (#177), or none when it does. */
  def unmanagedRefusal(club: NamedClub): RIO[PostgresClient, Option[String]] =
    ManagedClub.selectByClubId(club.clubId).map { managedOption =>
      val slug = ClubSlug.unwrap(club.slug)
      Option.when(managedOption.isEmpty)(s"Club $slug is not managed; add it with '${addCommand(slug)}'")
    }

  /** Fails the request for a club this deployment doesn't manage, with [[unmanagedRefusal]]'s reason. */
  def requireManaged(club: NamedClub): RIO[PostgresClient, Unit] =
    unmanagedRefusal(club).flatMap(ZIO.foreachDiscard(_)(refusal => ZIO.fail(ConflictException(refusal))))

  /** Resolves `query` and runs `action` against the club it names, if it names one. */
  def run[R, A](query: ClubQuery)(
    action: NamedClub => RIO[R, A]
  ): RIO[R & ChessComClient & PostgresClient, ClubResult[A]] =
    runOn(query, _.runnable.toOption)(action)

  /** [[run]] for bringing a club in, so any name is put to Chess.com: one no club here has held
    * ([[ClubResolution.findUnseen]]), and one we think we know ([[ClubResolution.currentHolder]]). Nothing is stored: a
    * club Chess.com answered with comes with its profile, for `action` to store if it is to act on the club.
    */
  def runFinding[R, A](query: ClubQuery)(
    action: (NamedClub, Option[ApiClub]) => RIO[R, A]
  ): RIO[R & ChessComClient & PostgresClient, ClubResult[A]] =
    for {
      client <- ZIO.service[ChessComClient]
      local  <- ClubResolution.resolve(query)
      upstreamOption <- local match {
        case _: ClubResolution.NotLocal => client.promptly(ClubResolution.findUnseen(client, local))
        case _ =>
          throughOutage(query, Option.empty[UpstreamClub]) {
            client.promptly(ClubResolution.currentHolder(client, query, local))
          }
      }
      resolution = upstreamOption.fold(local)(_.resolution)
      resultOption <- ZIO.foreach(resolution.runnable.toOption)(action(_, upstreamOption.map(_.apiClub)))
    } yield ClubResult(club = label(query, resolution), resolution = resolution, resultOption = resultOption)

  /** [[run]] for an action that needs only the club's id, so it acts on a club holding no name as well. */
  def runOnReached[R, A](query: ClubQuery)(
    action: ClubId => RIO[R, A]
  ): RIO[R & ChessComClient & PostgresClient, ClubResult[A]] =
    runOn(query, _.reachedOption.map(_.clubId))(action)

  private def runOn[R, C, A](query: ClubQuery, actsOn: ClubResolution => Option[C])(
    action: C => RIO[R, A]
  ): RIO[R & ChessComClient & PostgresClient, ClubResult[A]] =
    for {
      resolution   <- resolve(query)
      resultOption <- ZIO.foreach(actsOn(resolution))(action)
    } yield ClubResult(club = label(query, resolution), resolution = resolution, resultOption = resultOption)
}
