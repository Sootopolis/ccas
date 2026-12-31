package ccas.analysis.apps.history

import java.time.Instant

import com.augustnagro.magnum.sql
import zio.{Promise, ZIO, ZLayer}
import zio.http.*
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault, ZTestLogger}

import ccas.analysis.apps.TestTimes
import ccas.analysis.apps.recruitment.RecruitmentTestSupport.{apiClubJson, apiClubMembersJson}
import ccas.analysis.tables.{Club, Tables}
import ccas.api.misc.subtypes.{ClubId, ClubSlug}
import ccas.utils.ProgressDisplay
import ccas.utils.client.TestChessComClientSupport
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient}
import ccas.utils.sql.PostgresClient.connectZIO

/** A History run stopped midway records what it did: its run row and its job log are the only record (#506). */
object TestHistoryInterrupted extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = suite("TestHistoryInterrupted")(
    test("an interrupted History run completes its run row and logs its partial totals as interrupted") {
      val clubId = ClubId(911_100)
      val slug   = ClubSlug("history-interrupted")
      for {
        fetching <- Promise.make[Nothing, Unit]
        routes = Routes(
          Method.GET / "pub" / "club" / string("slug") / "members" -> handler { (_: String, _: Request) =>
            Response.json(apiClubMembersJson(Nil))
          },
          Method.GET / "pub" / "club" / string("slug") / "matches" -> handler { (_: String, _: Request) =>
            Response.json(oneMatchInProgressJson)
          },
          // Wave 1 fetches the one match seeded, and the run parks there with its counters part-filled.
          Method.GET / "pub" / "match" / string("id") -> handler { (_: String, _: Request) =>
            fetching.succeed(()) *> ZIO.never.as(Response.ok)
          },
          Method.GET / "pub" / "club" / string("slug") -> handler { (name: String, _: Request) =>
            Response.json(apiClubJson(ClubId.unwrap(clubId), name))
          }
        )
        client <- TestChessComClientSupport.fakeClient(routes)
        _      <- Club.upsert(Club(clubId, TestTimes.t0, slug, "Interrupted", None, None, None, None))
        fiber <- HistoryTestSupport.plainRun(slug)
          .provideSomeLayer[ProgressDisplay & PostgresClient](ZLayer.succeed(client))
          .fork
        _    <- fetching.await
        exit <- fiber.interrupt
        completed <- connectZIO {
          sql"SELECT completed_at FROM history_run WHERE club_id = $clubId".query[Option[Instant]].run().toList
        }
        logged <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        exit.isInterruptedOnly,
        completed.size == 1,
        completed.forall(_.isDefined),
        logged.contains("=== History Discovery Interrupted ==="),
        !logged.contains("=== History Discovery Complete ==="),
        logged.contains("Matches seeded: 1"),
        logged.contains("Waves: 1"),
        logged.contains("Pending remaining: 1")
      )
    }
  ).provideShared(
    FreshSchemaLayer(schema = "test_history_interrupted", onInit = Tables.ensureTables),
    ZLayer.succeed(ProgressDisplay.make(enabled = false))
  ) @@ TestAspect.withLiveClock

  private val oneMatchInProgressJson =
    s"""{"finished":[],"in_progress":[{"name":"Match 911101","@id":"https://api.chess.com/pub/match/911101","opponent":"https://api.chess.com/pub/club/other","time_class":"daily","start_time":${TestTimes.t0.getEpochSecond}}],"registered":[]}"""
}
