package ccas.analysis.apps.recruitment

import java.time.Instant

import zio.{Ref, Scope, ZIO, ZLayer}
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault}

import ccas.analysis.apps.recruitment.RecruitmentTestSupport.*
import ccas.analysis.tables.{ClubAdmin, RecruitmentCandidate, RecruitmentRun, RunTrigger, Tables}
import ccas.api.misc.subtypes.{ClubSlug, Username}
import ccas.utils.ProgressDisplay
import ccas.utils.client.TestChessComClientSupport
import ccas.utils.client.TestChessComClientSupport.isNetworkUnavailable
import ccas.utils.sql.FreshSchemaLayer

/** A systemic outage during candidate evaluation must abort, not be persisted. `evaluateCandidate`'s first filter
  * (`FetchAndCheckPlayer`) fetches the candidate's profile; under an outage its `catchAll` must re-raise rather than
  * persist a per-candidate `Error` row that would suppress the candidate as evaluated for the alias. Issue #119.
  */
object TestRecruitmentAppNetworkOutage extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = suite("TestRecruitmentAppNetworkOutage")(
    testEvaluateCandidateOutageReRaises,
    testLateAdminCheckOutageStopsTheRun
  ).provideShared(
    FreshSchemaLayer(schema = "test_recruitment_app_network_outage", onInit = Tables.ensureTables),
    Scope.default,
    ZLayer.succeed(ProgressDisplay.make(enabled = false))
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock

  private def testEvaluateCandidateOutageReRaises =
    test("outage during candidate evaluation re-raises without persisting an Error row") {
      val criteria = makeCriteria()
      for {
        _          <- seedDb
        criteriaId <- seedCriteria(criteria)
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None)
        client     <- TestChessComClientSupport.networkDownClient
        discovered <- Ref.make(Set.empty[Username])
        failed     <- Ref.make(Set.empty[ClubSlug])
        runCtx = RunContext(
          client = client,
          criteria = criteria,
          clubId = clubId,
          alias = "default",
          clubMatchIds = Set.empty,
          formerMemberIds = Set.empty,
          adminExcludedPlayerIds = Set.empty,
          excludedSlugs = Set.empty,
          now = Instant.now(),
          discoveredOpponents = discovered,
          failedAdminSlugs = failed
        )
        filters = RecruitmentFilters.buildFilterChain(criteria)
        exit       <- RecruitmentFilters.evaluateCandidate(runId, Username("bob"), runCtx, filters).exit
        candidates <- RecruitmentCandidate.selectByRun(runId)
      } yield assertTrue(isNetworkUnavailable(exit), candidates.isEmpty)
    }

  // The late check fetches the club, then each admin we hold no name for: an outage at either must stop the run.
  private def testLateAdminCheckOutageStopsTheRun =
    test("an outage in the late admin check stops the run instead of letting the candidate through") {
      val mysterySlug = "mystery-club"
      val responses = Map(
        "player/alice"       -> apiPlayerJson(200, "alice"),
        "player/alice/clubs" -> apiPlayerClubsJson(List(mysterySlug)),
        "player/carol"       -> apiPlayerJson(201, "carol"),
        s"club/$mysterySlug" -> apiClubJson(
          clubId = sizableClubId.value,
          slug = mysterySlug,
          admins = List("alice", "carol"),
          membersCount = 500
        )
      )
      val criteria = makeCriteria().copy(avoidAdminMinClubSize = Some(100))
      ZIO.foreach(List(s"/pub/club/$mysterySlug", "/pub/player/carol")) { path =>
        for {
          _          <- seedDb
          criteriaId <- seedCriteria(criteria)
          runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None)
          client     <- fakeChessComClientWithOutage(responses, _.url.path.encode == path)
          exit       <- evalCandidates(client, runId, List(Username("alice")), criteria).exit
          candidates <- RecruitmentCandidate.selectByRun(runId)
          admins     <- ClubAdmin.selectPlayerIdsByClub(sizableClubId)
        } yield assertTrue(isNetworkUnavailable(exit), candidates.isEmpty, admins.isEmpty).label(path)
      }.map(_.reduce(_ && _))
    }
}
