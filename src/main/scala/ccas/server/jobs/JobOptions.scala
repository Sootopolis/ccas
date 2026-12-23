package ccas.server.jobs

import zio.{IO, NonEmptyChunk}
import zio.json.{jsonNoExtraFields, DeriveJsonCodec, JsonCodec}
import zio.json.ast.Json

import ccas.analysis.apps.ClubQuery
import ccas.analysis.apps.clubdata.ClubDataApp
import ccas.analysis.apps.history.HistoryApp
import ccas.analysis.apps.membership.{MembershipApp, ReportRange}
import ccas.analysis.apps.recruitment.{Lookback, RecruitmentApp}
import ccas.analysis.apps.ref.RefApp
import ccas.analysis.tables.{RecruitmentAlias, RunTrigger}
import ccas.api.misc.subtypes.ClubSlug
import ccas.utils.errors.BadRequestException
import ccas.utils.errors.BadRequestException.requireAtLeast

/** Each job kind's tunable options, and the one place they become the job's effect. An HTTP submission carries them
  * under `options` (`JobRoutes`) and a schedule in its `params` column (`JobScheduler`), as the same JSON. Every field
  * is optional, so `{}` and each kind's `Default` mean the app's usual run; an unknown key is refused, not dropped.
  */
object JobOptions {

  @jsonNoExtraFields
  final case class RecruitmentOptions(
    alias: Option[String],
    target: Option[Int],
    cumulative: Option[Boolean],
    lookbackHours: Option[Int],
    sourceClubs: Option[List[ClubSlug]],
    timeLimitMinutes: Option[Int],
    explore: Option[Boolean]
  ) {

    def cappedTarget: Option[Int] = target.map(_ min JobCaps.MaxTarget)

    /** Hours, when given, count back that far with or without `cumulative`, which alone counts from the day's start. */
    def lookbackOption: Option[Lookback] =
      lookbackHours.map(hours => Lookback.Hours(hours min JobCaps.MaxLookbackHours))
        .orElse(Option.when(cumulative.contains(true))(Lookback.Today))

    /** [[lookbackOption]], refusing hours below 1, which would count no earlier run. */
    def checkedLookback: IO[BadRequestException, Option[Lookback]] =
      requireAtLeast("lookbackHours", 1, lookbackHours).as(lookbackOption)

    /** An absent limit is the cap, so no recruitment job runs unbounded (#265). */
    def cappedTimeLimitMinutes: Int =
      timeLimitMinutes.fold(JobCaps.MaxTimeLimitMinutes)(_ min JobCaps.MaxTimeLimitMinutes)

    /** `autoConfirm` and `confirmedCriteriaIdOption` are the interactive CLI's, so they are not options a schedule
      * could set: a scheduled run auto-confirms, with no criteria read at a terminal. A target or time limit below 1 is
      * refused here, before a job is submitted: either would end the run at once as if it had finished (#548).
      */
    def effect(
      trigger: RunTrigger,
      autoConfirm: Boolean,
      confirmedCriteriaIdOption: Option[Long]
    ): IO[BadRequestException, ClubJobEffect] =
      for {
        _              <- requireAtLeast("target", 1, target)
        _              <- requireAtLeast("timeLimitMinutes", 1, timeLimitMinutes)
        lookbackOption <- checkedLookback
      } yield (club, jobRunIdOption) =>
        RecruitmentApp.recruit(
          clubSlug = club.slug,
          expectedClubIdOption = Some(club.clubId),
          alias = alias.getOrElse(RecruitmentAlias.Default),
          target = cappedTarget,
          lookbackOption = lookbackOption,
          sourceClubs = sourceClubs.getOrElse(Nil),
          timeLimitMinutes = Some(cappedTimeLimitMinutes),
          explore = explore.getOrElse(RecruitmentOptions.DefaultExplore),
          trigger = trigger,
          autoConfirm = autoConfirm,
          jobRunIdOption = jobRunIdOption,
          confirmedCriteriaIdOption = confirmedCriteriaIdOption
        )
  }
  object RecruitmentOptions {
    given JsonCodec[RecruitmentOptions] = DeriveJsonCodec.gen
    val Default: RecruitmentOptions     = RecruitmentOptions(None, None, None, None, None, None, None)

    /** Whether a run scouts beyond its source clubs when not told; `ccas recruit --help` names it. */
    val DefaultExplore = true
  }

  @jsonNoExtraFields
  final case class MembershipOptions(
    since: Option[String],
    until: Option[String]
  ) {

    /** A reconcile and its report, or with `since` a report on those dates. Dates that make no range are refused here,
      * before a job is submitted.
      */
    def effect(trigger: RunTrigger): IO[BadRequestException, ClubJobEffect] =
      ReportRange.parse(since, until).map {
        case Some(range) => (club, jobRunIdOption) => MembershipApp.reportRange(club, range, jobRunIdOption)
        case None =>
          (club, jobRunIdOption) =>
            MembershipApp.reconcileAndReport(
              club = club,
              trigger = trigger,
              jobRunIdOption = jobRunIdOption
            )
      }
  }
  object MembershipOptions {
    given JsonCodec[MembershipOptions] = DeriveJsonCodec.gen
    val Default: MembershipOptions     = MembershipOptions(None, None)
  }

  @jsonNoExtraFields
  final case class HistoryOptions(
    full: Option[Boolean],
    includeFinished: Option[Boolean],
    refresh: Option[Boolean],
    refreshMinHours: Option[Int]
  ) {

    /** `HistoryApp.discover`'s `refreshMinHours`: an explicit hours value wins, else a bare `refresh: true` means
      * "always refresh" (0 hours), else `None`.
      */
    def effectiveRefresh: Option[Int] = refreshMinHours.orElse(refresh.filter(identity).map(_ => 0))

    /** A negative `refreshMinHours` is refused: it would refresh exactly as 0 does (#555). */
    def effect(trigger: RunTrigger): IO[BadRequestException, ClubJobEffect] =
      requireAtLeast("refreshMinHours", 0, refreshMinHours).as { (club, jobRunIdOption) =>
        HistoryApp.discover(
          clubSlug = club.slug,
          expectedClubIdOption = Some(club.clubId),
          full = full.getOrElse(false),
          includeFinished = includeFinished.getOrElse(false),
          refreshMinHours = effectiveRefresh,
          trigger = trigger,
          jobRunIdOption = jobRunIdOption
        )
      }
  }
  object HistoryOptions {
    given JsonCodec[HistoryOptions] = DeriveJsonCodec.gen
    val Default: HistoryOptions     = HistoryOptions(None, None, None, None)
  }

  @jsonNoExtraFields
  final case class MatchRefOptions(forceSkipped: Option[Boolean], upgradeRefs: Option[Boolean]) {

    def effect: JobEffect =
      _ => RefApp.populate(forceSkipped.getOrElse(false), upgradeRefs.getOrElse(false))
  }
  object MatchRefOptions {
    given JsonCodec[MatchRefOptions] = DeriveJsonCodec.gen
    val Default: MatchRefOptions     = MatchRefOptions(None, None)
  }

  @jsonNoExtraFields
  final case class ClubDataOptions(minAgeHours: Option[Int], clubs: Option[NonEmptyChunk[ClubQuery]]) {

    /** Every known club, or only `clubs`. A negative `minAgeHours` is refused: like 0, it would skip no club (#555). */
    def effect: IO[BadRequestException, JobEffect] =
      requireAtLeast("minAgeHours", 0, minAgeHours).as { _ =>
        clubs match {
          case Some(queries) => ClubDataApp.refreshNamed(queries, minAgeHours)
          case None          => ClubDataApp.refresh(minAgeHours)
        }
      }
  }
  object ClubDataOptions {
    // A `null` would decode as no list, which means every club: refused, as an empty list is.
    given JsonCodec[ClubDataOptions] = {
      val derived = DeriveJsonCodec.gen[ClubDataOptions]
      JsonCodec(
        derived.encoder,
        Json.Obj.decoder.mapOrFail { obj =>
          if (obj.get("clubs").contains(Json.Null)) { Left("'clubs' names no club; leave it out for every club") }
          else { derived.decoder.fromJsonAST(obj) }
        }
      )
    }
    val Default: ClubDataOptions = ClubDataOptions(None, None)
  }
}
