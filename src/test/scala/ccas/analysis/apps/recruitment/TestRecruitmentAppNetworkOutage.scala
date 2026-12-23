package ccas.analysis.apps.recruitment

import java.time.Instant

import zio.{Ref, Scope, ZIO, ZLayer}
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault}

import ccas.analysis.apps.recruitment.RecruitmentFilterDefs.CheckAdminOfDiscoveredClub.FetchedAdminClubs
import ccas.analysis.apps.recruitment.RecruitmentTestSupport.*
import ccas.analysis.tables.{CandidateSource, ClubAdmin, RecruitmentCandidate, RecruitmentRun, RunTrigger, Tables}
import ccas.api.misc.subtypes.{ClubSlug, Username}
import ccas.utils.ProgressDisplay
import ccas.utils.client.TestChessComClientSupport
import ccas.utils.client.TestChessComClientSupport.isOutage
import ccas.utils.sql.FreshSchemaLayer

/** A systemic outage during candidate evaluation must stop the run, not be persisted. `evaluateCandidate`'s first
  * filter (`FetchAndCheckPlayer`) fetches the candidate's profile; an outage there must not become a per-candidate
  * `Error` row that would suppress the candidate as evaluated for the alias. Issue #119.
  */
object TestRecruitmentAppNetworkOutage extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = suite("TestRecruitmentAppNetworkOutage")(
    testEvaluateCandidateOutageStopsTheRun,
    testLateAdminCheckOutageStopsTheRun,
    testCandidateMatchRefOutageStopsTheRun,
    testClubMatchRefOutageStopsTheRun
  ).provideShared(
    FreshSchemaLayer(schema = "test_recruitment_app_network_outage", onInit = Tables.ensureTables),
    Scope.default,
    ZLayer.succeed(ProgressDisplay.make(enabled = false))
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock

  private def testEvaluateCandidateOutageStopsTheRun =
    test("outage during candidate evaluation stops the run without persisting an Error row") {
      val criteria = makeCriteria()
      for {
        _          <- seedDb
        criteriaId <- seedCriteria(criteria)
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
        client     <- TestChessComClientSupport.networkDownClient
        discovered <- Ref.make(Set.empty[Username])
        failed     <- Ref.make(Set.empty[ClubSlug])
        fetched    <- Ref.make(FetchedAdminClubs.empty)
        runCtx = RunContext(
          client = client,
          criteria = criteria,
          clubId = clubId,
          clubMatchIds = Set.empty,
          formerMemberIds = Set.empty,
          adminExcludedPlayerIds = Set.empty,
          excludedSlugs = Set.empty,
          now = Instant.now(),
          discoveredOpponents = discovered,
          failedAdminSlugs = failed,
          fetchedAdminClubs = fetched
        )
        filters = RecruitmentFilters.buildFilterChain(criteria)
        exit <- RecruitmentFilters.evaluateCandidate(
          runId,
          Username("bob"),
          CandidateSource.SourceClub,
          runCtx,
          filters
        ).exit
        candidates <- RecruitmentCandidate.selectByRun(runId)
      } yield assertTrue(isOutage(exit), candidates.isEmpty)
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
          runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
          client     <- fakeChessComClientWithOutage(responses, _.url.path.encode == path)
          exit       <- evalCandidates(client, runId, List(Username("alice")), criteria).exit
          candidates <- RecruitmentCandidate.selectByRun(runId)
          admins     <- ClubAdmin.selectPlayerIdsByClub(sizableClubId)
        } yield assertTrue(isOutage(exit), candidates.isEmpty, admins.isEmpty).label(path)
      }.map(_.reduce(_ && _))
    }

  // The ref is written last, and its failure is ignored (#584): an outage there must still stop the run.
  private def testCandidateMatchRefOutageStopsTheRun =
    test("an outage on the match fetch that writes a candidate's match ref stops the run") {
      val matchId = 8102L
      val responses = Map(
        s"club/$clubSlug"           -> apiClubJson(clubId.value, clubSlug.value),
        s"club/$clubSlug/members"   -> apiClubMembersJson(Nil),
        "player/ref-outage"         -> apiPlayerJson(310, "ref-outage"),
        "player/ref-outage/matches" -> apiPlayerMatchesJsonWithFinished(finishedMatches = List((matchId, 3)))
      )
      val criteria = makeCriteria()
      for {
        _          <- seedDb
        criteriaId <- seedCriteria(criteria)
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
        client     <- fakeChessComClientWithOutage(responses, _.url.path.encode == s"/pub/match/$matchId")
        exit       <- evalCandidates(client, runId, List(Username("ref-outage")), criteria).exit
      } yield assertTrue(isOutage(exit))
    }

  private def testClubMatchRefOutageStopsTheRun =
    test("an outage on the match fetch that writes the club's match ref stops the run") {
      val matchId = 8101L
      val responses = Map(
        s"club/$clubSlug"          -> apiClubJson(clubId.value, clubSlug.value),
        s"club/$clubSlug/members"  -> apiClubMembersJson(Nil),
        s"club/$clubSlug/matches"  -> apiClubMatchesJson(finishedIds = List(matchId)),
        "club/source-club"         -> apiClubJson(sourceClubId.value, "source-club"),
        "club/source-club/members" -> apiClubMembersJson(Nil)
      )
      for {
        _      <- seedDb
        _      <- seedCriteria(makeCriteria())
        client <- fakeChessComClientWithOutage(responses, _.url.path.encode == s"/pub/match/$matchId")
        exit   <- runRecruit(client, sourceClubs = List(ClubSlug("source-club"))).exit
      } yield assertTrue(isOutage(exit))
    }
}
