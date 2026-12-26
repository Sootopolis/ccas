package ccas.server.routes

import zio.http.*
import zio.json.{jsonField, jsonNoExtraFields, DeriveJsonCodec, JsonCodec}

import ccas.analysis.apps.ClubQuery
import ccas.analysis.apps.recruitment.{CriteriaRecap, CriteriaSpec, RecruitmentCriteriaApp}
import ccas.server.routes.RouteHelpers.*
import ccas.utils.client.ChessComClient
import ccas.utils.sql.PostgresClient

object RecruitmentCriteriaRoutes {

  // --- Request/response types ---

  // A setting put beside `criteria` instead of in it would be dropped, and read as unset.
  @jsonNoExtraFields
  private[ccas] case class SetCriteriaRequest(club: ClubQuery, alias: String, criteria: CriteriaSpec)
  object SetCriteriaRequest {
    given JsonCodec[SetCriteriaRequest] = DeriveJsonCodec.gen
  }

  private[ccas] case class SetCriteriaResponse(criteriaId: Long)
  object SetCriteriaResponse {
    given JsonCodec[SetCriteriaResponse] = DeriveJsonCodec.gen
  }

  /** An alias's criteria, and the recap a run under them would print. `criteriaId` names this version, for a recruit
    * the operator confirms to send back (`RecruitmentRequest.confirmedCriteriaIdOption`); a server from before #485's
    * follow-up omits it, so a newer CLI still reads its answer.
    */
  private[ccas] case class CriteriaView(
    @jsonField("criteriaId") criteriaIdOption: Option[Long],
    criteria: CriteriaSpec,
    recap: List[String]
  )
  object CriteriaView {
    given JsonCodec[CriteriaView] = DeriveJsonCodec.gen
  }

  private[ccas] case class AliasSummary(alias: String, since: String, criteriaId: Long)
  object AliasSummary {
    given JsonCodec[AliasSummary] = DeriveJsonCodec.gen
  }

  // --- Routes ---

  // Each answers with a `ClubResult` carrying the new criteria id, the alias's criteria with their recap, or the club's
  // aliases.
  val routes: Routes[ChessComClient & PostgresClient, Nothing] = Routes(
    Method.POST / "api" / "recruitment-criteria" -> handler { (req: Request) =>
      for {
        body <- parseJsonBody[SetCriteriaRequest](req)
        criteria = body.criteria.toCriteria
        _ <- RecruitmentCriteriaApp.validateSet(body.alias, criteria)
        result <- ClubRequest.run(body.club) { club =>
          RecruitmentCriteriaApp.set(club, body.alias, criteria).map(SetCriteriaResponse(_))
        }
      } yield jsonResponse(Status.Ok, result)
    },
    Method.GET / "api" / "recruitment-criteria" / string("alias") -> handler { (alias: String, req: Request) =>
      for {
        query <- ClubRequest.query(req)
        result <- ClubRequest.run(query) { club =>
          for {
            criteria <- RecruitmentCriteriaApp.show(club, alias)
            recap    <- CriteriaRecap.of(criteria)
          } yield CriteriaView(Some(criteria.criteriaId), CriteriaSpec.fromCriteria(criteria), recap)
        }
      } yield jsonResponse(Status.Ok, result)
    },
    Method.GET / "api" / "recruitment-criteria" -> handler { (req: Request) =>
      for {
        query <- ClubRequest.query(req)
        result <- ClubRequest.run(query) { club =>
          RecruitmentCriteriaApp
            .list(club.clubId)
            .map(_.map(a => AliasSummary(a.alias, a.since.toString, a.criteriaId)))
        }
      } yield jsonResponse(Status.Ok, result)
    }
  ).handleErrorRequestCauseZIO(renderError)
}
