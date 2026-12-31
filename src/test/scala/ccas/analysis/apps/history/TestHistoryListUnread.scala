package ccas.analysis.apps.history

import java.time.Instant

import com.augustnagro.magnum.sql
import zio.ZLayer
import zio.http.*
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault, ZTestLogger}

import ccas.analysis.apps.TestTimes.t0
import ccas.analysis.apps.recruitment.RecruitmentTestSupport.{apiClubJson, apiClubMembersJson, apiDailyMatchJson}
import ccas.analysis.tables.{Club, ClubMatch, Tables}
import ccas.api.misc.enums.{ClubMatchStatus, TimeClass}
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug}
import ccas.utils.ProgressDisplay
import ccas.utils.client.TestChessComClientSupport
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient}
import ccas.utils.sql.PostgresClient.connectZIO

/** A completed History job is taken to have read every match, so one that couldn't list them must not be (#646). */
object TestHistoryListUnread extends ZIOSpecDefault {

  private val club = Club(ClubId(911_200), t0, ClubSlug("history-list-unread"), "List unread", None, None, None, None)
  private val opponent =
    Club(ClubId(911_201), t0, ClubSlug("history-list-opponent"), "Opponent", None, None, None, None)

  private val running = ClubMatch(
    matchId = ClubMatchId(911_202L),
    name = "Match 911202",
    status = ClubMatchStatus.InProgress,
    timeClass = TimeClass.Daily,
    startTime = Some(t0),
    endTime = None,
    boards = 0,
    team1ClubIdOption = Some(club.clubId),
    team1ScoreX2 = 0,
    team2ClubIdOption = Some(opponent.clubId),
    team2ScoreX2 = 0,
    fetchedAt = t0,
    processedBodyHash = None
  )

  private val matchPage =
    apiDailyMatchJson(ClubMatchId.unwrap(running.matchId), club.slug.value, opponent.slug.value, Nil, Nil)

  private val routes = Routes(
    Method.GET / "pub" / "club" / string("slug") / "members" -> handler { (_: String, _: Request) =>
      Response.json(apiClubMembersJson(Nil))
    },
    Method.GET / "pub" / "club" / string("slug") / "matches" -> handler { (_: String, _: Request) =>
      Response.status(Status.InternalServerError)
    },
    Method.GET / "pub" / "match" / string("id") -> handler((_: String, _: Request) => Response.json(matchPage)),
    Method.GET / "pub" / "club" / string("slug") -> handler { (name: String, _: Request) =>
      Response.json(apiClubJson(ClubId.unwrap(club.clubId), name))
    }
  )

  override def spec: Spec[Any, Throwable] = suite("TestHistoryListUnread")(
    test("a run that can't read the club's match list updates its running matches, completes its run row, and fails") {
      for {
        client <- TestChessComClientSupport.fakeClient(routes)
        _      <- Club.upsert(club) *> Club.upsert(opponent) *> ClubMatch.upsert(running)
        result <- HistoryTestSupport.plainRun(club.slug)
          .provideSomeLayer[ProgressDisplay & PostgresClient](ZLayer.succeed(client))
          .either
        row <- ClubMatch.selectId(running.matchId)
        completed <- connectZIO {
          sql"SELECT completed_at FROM history_run WHERE club_id = ${club.clubId}".query[Option[Instant]].run().toList
        }
        logged <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        result.left.exists(_.getMessage.startsWith("Could not read the club's match list")),
        row.exists(m => m.status == ClubMatchStatus.Finished && m.team1ScoreX2 == 20 && m.fetchedAt.isAfter(t0)),
        completed.size == 1,
        completed.forall(_.isDefined),
        logged.contains("=== History Discovery Incomplete ==="),
        !logged.contains("=== History Discovery Complete ===")
      )
    }
  ).provideShared(
    FreshSchemaLayer(schema = "test_history_list_unread", onInit = Tables.ensureTables),
    ZLayer.succeed(ProgressDisplay.make(enabled = false))
  ) @@ TestAspect.withLiveClock
}
