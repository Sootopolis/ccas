package ccas.server.routes

import zio.RIO
import zio.http.*

import ccas.analysis.apps.ClubQuery
import ccas.analysis.apps.stats.{StatsAnswer, StatsApp}
import ccas.api.misc.subtypes.ClubId
import ccas.server.jobs.{JobKind, JobRun}
import ccas.server.routes.RouteHelpers.*
import ccas.utils.client.ChessComClient
import ccas.utils.sql.PostgresClient

object StatsRoutes {

  private val SinceParam = "since"
  private val UntilParam = "until"

  private[ccas] def path(query: ClubQuery, since: Option[String], until: Option[String]): String =
    s"/api/stats?${ClubRequest.queryString(query, SinceParam -> since, UntilParam -> until)}"

  /** `GET /api/stats`: every player's figures, for the caller to rank and filter, and how far History has read the
    * club's matches. The period is checked before the club is resolved, which can ask Chess.com. An unmanaged club is
    * refused: without its own History crawl, its figures would cover only its matches against the clubs that have one.
    */
  val routes: Routes[ChessComClient & PostgresClient, Nothing] = Routes(
    Method.GET / "api" / "stats" -> handler { (req: Request) =>
      for {
        query        <- ClubRequest.query(req)
        since        <- optionalParam(req, SinceParam)
        until        <- optionalParam(req, UntilParam)
        periodOption <- StatsApp.period(since, until)
        result <- ClubRequest.run(query) { club =>
          ClubRequest.requireManaged(club) *> answer(club.clubId, periodOption)
        }
      } yield jsonResponse(Status.Ok, result)
    }
  ).handleErrorRequestCauseZIO(renderError)

  /** The running job is read first: one that ends before the next read then shows as completed, not as neither. */
  private def answer(clubId: ClubId, periodOption: Option[StatsApp.Period]): RIO[PostgresClient, StatsAnswer] =
    for {
      runningOption <- JobRun.selectRunning(JobKind.History, clubId)
      lastOption    <- JobRun.selectLastCompleted(JobKind.History, clubId)
      answer <- StatsApp.answer(
        clubId = clubId,
        periodOption = periodOption,
        lastRunStartedAtOption = lastOption.map(_.startedAt),
        runningJobIdOption = runningOption.map(_.id)
      )
    } yield answer
}
