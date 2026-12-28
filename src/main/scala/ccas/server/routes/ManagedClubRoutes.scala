package ccas.server.routes

import zio.{IO, ZIO}
import zio.http.*
import zio.json.{jsonField, DeriveJsonCodec, JsonCodec}

import ccas.analysis.apps.{ClubQuery, ClubRef, ManagedClubApp, NamedClub}
import ccas.analysis.tables.ManagedClubView
import ccas.api.misc.subtypes.{ClubId, ClubSlug}
import ccas.server.routes.RouteHelpers.*
import ccas.server.scheduler.JobScheduler
import ccas.utils.client.ChessComClient
import ccas.utils.errors.ConflictException
import ccas.utils.sql.PostgresClient

/** Synchronous CRUD for the managed-club marker (delegates to [[ManagedClubApp]], not `JobRunner`). Mirrors
  * `BlacklistRoutes` / `RecruitmentCriteriaRoutes`.
  */
object ManagedClubRoutes {

  // --- Request/response types ---

  /** `confirmedClubIdOption` is the club an operator was shown and said yes to; the request is refused if `club` reaches
    * another by then.
    */
  private[ccas] case class MarkManagedRequest(
    club: ClubQuery,
    @jsonField("confirmedClubId") confirmedClubIdOption: Option[ClubId]
  )
  object MarkManagedRequest {
    given JsonCodec[MarkManagedRequest] = DeriveJsonCodec.gen
  }

  // `slug` is absent for a managed club that has lost its name to another, which can still be reached by id (#385).
  private[ccas] case class ManagedClubResponse(
    clubId: Long,
    @jsonField("slug") slugOption: Option[String],
    name: String,
    markedAt: String
  ) {

    /** The club this row names, by its id and the name it holds now, if any. */
    def ref: ClubRef = ClubRef(ClubId(clubId), slugOption.map(ClubSlug(_)))
  }
  object ManagedClubResponse {
    given JsonCodec[ManagedClubResponse] = DeriveJsonCodec.gen

    def fromView(v: ManagedClubView): ManagedClubResponse =
      ManagedClubResponse(
        clubId = ClubId.unwrap(v.clubId),
        slugOption = v.slugOption.map(ClubSlug.unwrap),
        name = v.name,
        markedAt = v.markedAt.toString
      )
  }

  // Shared with the CLI, which asks this before it marks a club.
  private[ccas] def candidatePath(query: ClubQuery): String =
    s"/api/managed-clubs/candidate?${ClubRequest.queryString(query)}"

  // A name can reach another club than it did when shown: it changed hands since, or Chess.com said so then and can't be
  // asked now, which leaves the answer to an older record here.
  private def requireConfirmed(request: MarkManagedRequest, club: NamedClub): IO[ConflictException, Unit] =
    ZIO.foreachDiscard(request.confirmedClubIdOption.filter(_ != club.clubId)) { confirmed =>
      ZIO.fail(
        ConflictException(
          s"${request.club.describe} reached club #${ClubId.unwrap(confirmed)} when it was shown, and reaches " +
            s"#${ClubId.unwrap(club.clubId)} now; nothing was added, run the command again"
        )
      )
    }

  // --- Routes ---

  // Marking and unmarking answer with a `ClubResult` saying whether the marker changed. Marking alone takes a name
  // never seen here, by asking Chess.com, and the candidate shown before it does the same (#180).
  val routes: Routes[ChessComClient & JobScheduler & PostgresClient, Nothing] = Routes(
    Method.GET / "api" / "managed-clubs" -> handler { (_: Request) =>
      ManagedClubApp.list.map(views => jsonResponse(Status.Ok, views.map(ManagedClubResponse.fromView)))
    },
    Method.POST / "api" / "managed-clubs" -> handler { (req: Request) =>
      for {
        body <- parseJsonBody[MarkManagedRequest](req)
        result <- ClubRequest.runFinding(body.club) { (club, profileOption) =>
          requireConfirmed(body, club) *> ManagedClubApp.mark(club.clubId, profileOption)
        }
      } yield jsonResponse(Status.Ok, result)
    },
    Method.GET / "api" / "managed-clubs" / "candidate" -> handler { (req: Request) =>
      for {
        query <- ClubRequest.query(req)
        result <- ClubRequest.runFinding(query) { (club, profileOption) =>
          ManagedClubApp.candidate(club.clubId, profileOption)
        }
      } yield jsonResponse(Status.Ok, result)
    },
    Method.DELETE / "api" / "managed-clubs" -> handler { (req: Request) =>
      // The club's schedules go with its marker (`JobSchedule.createTable`), hence the recheck. Unmanaging needs only the
      // id, so a club that has lost its name can still be unmanaged (#385).
      for {
        query  <- ClubRequest.query(req)
        result <- ClubRequest.runOnReached(query)(clubId => ManagedClubApp.unmark(clubId) <* JobScheduler.recheck)
      } yield jsonResponse(Status.Ok, result)
    }
  ).handleErrorRequestCauseZIO(renderError)
}
