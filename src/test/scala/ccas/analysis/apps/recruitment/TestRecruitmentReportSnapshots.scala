package ccas.analysis.apps.recruitment

import java.time.{Duration, Instant}

import snapshot4s.generated.snapshotConfig
import zio.test.{Spec, ZIOSpecDefault}

import ccas.analysis.apps.TestTimes
import ccas.analysis.tables.{CandidateSource, RecruitmentAlias, RecruitmentCriteria, RejectionCount, SourceCount}
import ccas.analysis.tables.CandidateOutcome.{Rejected, RejectedFromCache}
import ccas.analysis.tables.RejectionReason.*
import ccas.api.misc.subtypes.{ClubId, ClubSlug}
import ccas.server.jobs.JobLogFile
import ccas.utils.ZioSnapshots

/** A recruit run's report as `ccas recruit --report` prints it, and the criteria and rejection blocks of its job log,
  * as the operator reads them, against checked-in files under `src/test/resources/snapshot/recruitment/`.
  * `sbt snapshot4sPromote` rewrites them after a deliberate change, and their diff is the change as the operator will
  * see it (#478).
  */
object TestRecruitmentReportSnapshots extends ZIOSpecDefault with ZioSnapshots {

  override def spec: Spec[Any, Throwable] = suite("TestRecruitmentReportSnapshots")(
    test("the recruit report, with candidates held and rejections live, cached and unrecorded, reads as checked in") {
      assertFileSnapshot(report(rejections, sources, held = 3), "recruitment/report.txt")
    },
    test("the recruit job log's rejection block reads as checked in") {
      JobLogFile
        .of(RecruitmentApp.logRejections(rejections))
        .map(assertFileSnapshot(_, "recruitment/rejections-log.txt"))
    },
    test("the recruit report of a run that rejected no one reads as checked in") {
      assertFileSnapshot(report(Nil, sources = Nil, held = 0), "recruitment/report-no-rejections.txt")
    },
    test("the recruit job log's criteria block reads as checked in") {
      JobLogFile
        .of(RecruitmentApp.logLines(criteriaLines))
        .map(assertFileSnapshot(_, "recruitment/criteria-log.txt"))
    }
  )

  /** Production's criteria when #481 was built: `defaultDaily`, avoiding admins of clubs of 100 or more. */
  private val criteriaLines = CriteriaRecap.lines(
    List(RecruitmentAlias(ClubId(1), "default", Instant.parse("2026-03-18T09:00:00Z"), criteriaId = 1)),
    RecruitmentCriteria.defaultDaily.copy(avoidAdminMinClubSize = Some(100)),
    Map(ClubId(1) -> ClubSlug("team-alpha"))
  )

  /** Two invited, `held` left for a later run, and every other candidate rejected, so the figures add up as a real
    * run's would.
    */
  private def report(rejections: List[RejectionCount], sources: List[SourceCount], held: Int): String = {
    val run = RecruitmentTestSupport.reportedRun(Some(TestTimes.t0.plus(Duration.ofMinutes(12))))
    val lines = RecruitmentApp.reportLines(
      run,
      criteriaLines,
      invitedCount = 2,
      heldCount = held,
      evaluatedCount = 2 + held + rejections.map(_.count).sum,
      rejections = rejections,
      sources = sources
    )
    RecruitmentReport(lines, List("alice", "bob")).text + "\n"
  }

  /** Out of draw order, and adding up to the 65 evaluated and the 5 who passed. */
  private val sources = List(
    SourceCount(CandidateSource.StartingPlayerOpponent, evaluated = 41, passed = 4),
    SourceCount(CandidateSource.HeldOver, evaluated = 3, passed = 1),
    SourceCount(CandidateSource.CheckedPlayerOpponent, evaluated = 21, passed = 0)
  )

  /** maxClubs both live and from cache, so the two add up; a tie at 4 between two checks; both checks of one field;
    * a row from before #430.
    */
  private val rejections = List(
    RejectionCount(Some(MaxClubs), Rejected, 17),
    RejectionCount(Some(MaxClubs), RejectedFromCache, 9),
    RejectionCount(Some(DailyMinElo), Rejected, 12),
    RejectionCount(Some(DailyMinGamesFinished), RejectedFromCache, 6),
    RejectionCount(Some(InClubMatch), Rejected, 4),
    RejectionCount(Some(AccountNotActive), Rejected, 4),
    RejectionCount(Some(AdminOfSizableClub), Rejected, 3),
    RejectionCount(Some(AdminOfDiscoveredClub), Rejected, 2),
    RejectionCount(Some(RecentTmTimeout), RejectedFromCache, 2),
    RejectionCount(None, Rejected, 1)
  )
}
