package ccas.server.routes

import java.net.URLEncoder
import java.nio.charset.StandardCharsets

import zio.{IO, ZIO}
import zio.http.*

import ccas.analysis.apps.ClubQuery
import ccas.analysis.apps.stats.StatsApp
import ccas.server.routes.RouteHelpers.*
import ccas.utils.client.ChessComClient
import ccas.utils.errors.{BadRequestException, ConflictException}
import ccas.utils.sql.PostgresClient

object StatsRoutes {

  private val SinceParam = "since"
  private val UntilParam = "until"

  private[ccas] def path(query: ClubQuery, since: Option[String], until: Option[String]): String = {
    val dates = List(SinceParam -> since, UntilParam -> until).collect { case (name, Some(value)) =>
      s"&$name=${URLEncoder.encode(value, StandardCharsets.UTF_8)}"
    }
    s"/api/stats?${ClubRequest.queryString(query)}${dates.mkString}"
  }

  // A repeated one is refused, as a repeated club is, rather than narrowed to its first.
  private def dateParam(req: Request, name: String): IO[BadRequestException, Option[String]] =
    req.queryParams(name).toList match {
      case Nil         => ZIO.none
      case List(value) => ZIO.some(value)
      case _           => ZIO.fail(BadRequestException(s"'$name' must be given only once"))
    }

  /** `GET /api/stats`: every player's figures, for the caller to rank and filter. The period is checked before the club
    * is resolved, which can ask Chess.com. An unmanaged club is refused: without its own History crawl, its figures
    * would cover only its matches against the clubs that have one.
    */
  val routes: Routes[ChessComClient & PostgresClient, Nothing] = Routes(
    Method.GET / "api" / "stats" -> handler { (req: Request) =>
      for {
        query        <- ClubRequest.query(req)
        since        <- dateParam(req, SinceParam)
        until        <- dateParam(req, UntilParam)
        periodOption <- StatsApp.period(since, until)
        result <- ClubRequest.run(query) { club =>
          ClubRequest.unmanagedRefusal(club).flatMap {
            case Some(refusal) => ZIO.fail(ConflictException(refusal))
            case None          => StatsApp.contributions(club.clubId, periodOption)
          }
        }
      } yield jsonResponse(Status.Ok, result)
    }
  ).handleErrorRequestCauseZIO(renderError)
}
