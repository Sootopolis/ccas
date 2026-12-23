package ccas.server.jobs

import zio.ZIO
import zio.test.{assertCompletes, assertTrue, Spec, ZIOSpecDefault}

import ccas.analysis.apps.recruitment.Lookback
import ccas.analysis.tables.RunTrigger
import ccas.server.jobs.JobOptions.{ClubDataOptions, HistoryOptions, RecruitmentOptions}

/** The rules a job's options carry, which an HTTP submission and a schedule share. */
object TestJobOptions extends ZIOSpecDefault {

  override def spec: Spec[Any, Any] = suite("TestJobOptions")(
    test("a recruitment with no time limit runs for at most JobCaps.MaxTimeLimitMinutes") {
      ZIO.succeed(assertTrue(RecruitmentOptions.Default.cappedTimeLimitMinutes == JobCaps.MaxTimeLimitMinutes))
    },
    test("a recruitment's time limit and target are capped at JobCaps, and smaller ones pass through") {
      val over  = RecruitmentOptions.Default.copy(target = Some(1000), timeLimitMinutes = Some(600))
      val under = RecruitmentOptions.Default.copy(target = Some(5), timeLimitMinutes = Some(10))
      ZIO.succeed(
        assertTrue(
          over.cappedTarget.contains(JobCaps.MaxTarget),
          over.cappedTimeLimitMinutes == JobCaps.MaxTimeLimitMinutes,
          under.cappedTarget.contains(5),
          under.cappedTimeLimitMinutes == 10,
          RecruitmentOptions.Default.cappedTarget.isEmpty
        )
      )
    },
    test(
      "lookback hours win over cumulative and are capped, and with neither a recruitment counts only its own invites"
    ) {
      def lookback(cumulative: Option[Boolean], hours: Option[Int]) =
        RecruitmentOptions.Default.copy(cumulative = cumulative, lookbackHours = hours).lookbackOption
      ZIO.succeed(
        assertTrue(
          lookback(cumulative = None, hours = None).isEmpty,
          lookback(cumulative = Some(false), hours = None).isEmpty,
          lookback(cumulative = Some(true), hours = None).contains(Lookback.Today),
          lookback(cumulative = None, hours = Some(12)).contains(Lookback.Hours(12)),
          lookback(cumulative = Some(true), hours = Some(12)).contains(Lookback.Hours(12)),
          lookback(cumulative = None, hours = Some(1000)).contains(Lookback.Hours(JobCaps.MaxLookbackHours))
        )
      )
    },
    test("a recruitment target, time limit or lookback below 1 is refused before any job is built") {
      def refusal(options: RecruitmentOptions) =
        options.effect(RunTrigger.Api, autoConfirm = true, confirmedCriteriaIdOption = None).flip.map(_.getMessage)
      for {
        zeroTarget     <- refusal(RecruitmentOptions.Default.copy(target = Some(0)))
        negativeTarget <- refusal(RecruitmentOptions.Default.copy(target = Some(-5)))
        zeroLimit      <- refusal(RecruitmentOptions.Default.copy(timeLimitMinutes = Some(0)))
        zeroLookback   <- refusal(RecruitmentOptions.Default.copy(lookbackHours = Some(0)))
      } yield assertTrue(
        zeroTarget == "'target' must be at least 1 (got 0)",
        negativeTarget == "'target' must be at least 1 (got -5)",
        zeroLimit == "'timeLimitMinutes' must be at least 1 (got 0)",
        zeroLookback == "'lookbackHours' must be at least 1 (got 0)"
      )
    },
    test("a recruitment target, time limit and lookback of 1 are accepted") {
      RecruitmentOptions.Default
        .copy(target = Some(1), timeLimitMinutes = Some(1), lookbackHours = Some(1))
        .effect(RunTrigger.Api, autoConfirm = true, confirmedCriteriaIdOption = None)
        .as(assertCompletes)
    },
    test("History refresh coalesce: hours wins, else bare flag means 0, else None") {
      val explicitHours = HistoryOptions(None, None, Some(true), Some(5))
      val bareFlag      = HistoryOptions(None, None, Some(true), None)
      ZIO.succeed(
        assertTrue(
          explicitHours.effectiveRefresh.contains(5),
          bareFlag.effectiveRefresh.contains(0),
          HistoryOptions.Default.effectiveRefresh.isEmpty
        )
      )
    },
    // 0 means something for each: refresh every settled match, skip no club.
    test("a history refreshMinHours or ClubData minAgeHours below 0 is refused, and 0 is accepted") {
      def history(n: Int)  = HistoryOptions(None, None, None, Some(n)).effect(RunTrigger.Api)
      def clubData(n: Int) = ClubDataOptions(Some(n), None).effect
      for {
        refresh <- history(-1).flip
        minAge  <- clubData(-1).flip
        _       <- history(0) *> clubData(0)
      } yield assertTrue(
        refresh.getMessage == "'refreshMinHours' must be at least 0 (got -1)",
        minAge.getMessage == "'minAgeHours' must be at least 0 (got -1)"
      )
    }
  )
}
