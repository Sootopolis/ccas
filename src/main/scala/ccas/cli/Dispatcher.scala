package ccas.cli

import java.nio.charset.StandardCharsets
import java.nio.file.Path
import java.util.Base64

import zio.*

import ccas.analysis.apps.{ClubCandidate, ClubQuery, ClubRef, ClubResolution, NamedClub}
import ccas.analysis.apps.recruitment.{RecruitmentCriteriaApp, RecruitmentReport}
import ccas.analysis.tables.RecruitmentAlias
import ccas.api.club.ApiClub
import ccas.api.misc.subtypes.{ClubId, ClubSlug, Username}
import ccas.api.player.ApiPlayer
import ccas.cli.config.{ConfigWriter, CurrentClubRef}
import ccas.server.jobs.JobOptions.{
  ClubDataOptions,
  HistoryOptions,
  MatchRefOptions,
  MembershipOptions,
  RecruitmentOptions
}
import ccas.server.routes.{ClubRequest, ClubResult, ClubRoutes, JobRoutes, ManagedClubRoutes}
import ccas.server.routes.BlacklistRoutes.{BlacklistEntryResponse, CreateBlacklistRequest}
import ccas.server.routes.ClubRoutes.{ClubInfo, ClubsResponse}
import ccas.server.routes.JobRoutes.{
  CancelResult,
  ClubDataRequest,
  ClubJobResult,
  ConfirmResult,
  HistoryRequest,
  InvitedUsernames,
  JobResult,
  JobStatusResponse,
  MatchRefRequest,
  MembershipRequest,
  RecruitmentRequest
}
import ccas.server.routes.ManagedClubRoutes.{ManagedClubResponse, MarkManagedRequest}
import ccas.server.routes.RecruitmentCriteriaRoutes.CriteriaView
import ccas.server.routes.ScheduleRoutes.{CreateScheduleRequest, CreateScheduleResponse, ScheduleResponse}
import ccas.server.scheduler.{MisfirePolicy, ScheduleTrigger, TriggerType}
import ccas.utils.{Question, YesNo}
import ccas.utils.errors.safeMessage

/** Maps a parsed [[CliCommand]] to HTTP calls against the local server and renders the result, returning the process
  * exit code. `Serve` is handled in [[Main]] (it boots the server rather than calling it), never here.
  */
object Dispatcher {

  // A full MatchRef or ClubData run can pass an hour, and what `admin match-ref`'s switches add is on top of that.
  private val MaxJobWait: Duration = 4.hours
  // Auto-reconnect tuning for a dropped log follow (#161): the server reaps the connection at its 60s read-idle
  // timeout during a silent job phase, so we re-follow. `MaxJobWait` is the real wall-clock bound; `MaxReconnects` is
  // only a busy-loop backstop for a stream that redrops instantly, sized well above any real job's silent-phase count.
  private val ReconnectBackoff: Duration = 2.seconds
  private val MaxReconnects: Int         = 1000

  /** Runs `cmd` against its server. A command printed for the operator to paste names that server only when it isn't
    * `defaultServer`, the one a command without `--server` reaches, so a paste reaches the same server either way.
    */
  private[cli] def dispatch(wiring: CliWiring)(
    cmd: CliCommand.ServerCommand,
    currentClubOption: Option[String],
    defaultServer: String
  ): UIO[ExitCode] = {
    val nonDefaultServerOption = Option.when(cmd.server != defaultServer)(cmd.server)
    val run = for {
      api <- CcasApiClient.live(cmd.server)
      // Bars render only on an interactive terminal (hasTty) and unless `--no-progress` was passed; piped/redirected
      // output stays plain lines regardless.
      jobFollower = JobFollower(
        api = api,
        maxWait = MaxJobWait,
        reconnectBackoff = ReconnectBackoff,
        maxReconnects = MaxReconnects,
        showProgress = hasTty && !noProgressFor(cmd),
        recentJobsFile = wiring.recentJobsFile
      )
      code <- runCommand(wiring, api, jobFollower, cmd, currentClubOption, nonDefaultServerOption)
      _    <- refreshClubsCache(wiring, api)
    } yield code
    run
      .provide(wiring.clientLayer)
      .catchAll(reportFailure)
      // Last-resort net for unexpected defects (e.g. an invalid opaque-type construction) so the binary prints a
      // clean message instead of dumping a fiber stack trace.
      .catchAllDefect(d => Console.printLineError(s"error: ${d.safeMessage}").orDie.as(1))
      .map(ExitCode(_))
  }

  /** Prints a failed command's error and returns its exit code: a [[CliError]]'s own, otherwise 1. */
  private[cli] def reportFailure(failure: Throwable): UIO[Int] =
    failure match {
      case e: CliError  => Console.printLineError(s"error: ${e.message}").orDie.as(e.exitCode)
      case e: Throwable => Console.printLineError(s"error: ${e.safeMessage}").orDie.as(1)
    }

  // Whether `--no-progress` was set — only the job-following commands carry the flag; the rest never draw bars.
  private def noProgressFor(cmd: CliCommand.ServerCommand): Boolean = cmd match {
    case c: CliCommand.FollowingCommand => c.noProgress
    case _                              => false
  }

  // Best-effort, staleness-gated refresh of the completion club-slug cache after a successful command. Fully ignored:
  // it never blocks the result or alters the exit code (`dispatch`'s `<*` runs it only on the success channel).
  private def refreshClubsCache(wiring: CliWiring, api: CcasApiClient): UIO[Unit] =
    ZIO.whenZIODiscard(CompletionCache.clubsStale(wiring.clubsFile))(writeClubsCache(wiring, api))

  // Prefer the managed set: those are the only clubs `--all` expands to and the only ones that keep scheduled jobs, so
  // they're what `--club` completion should offer. `/api/clubs` is every club ever ingested — a few history crawls put
  // it in the thousands, almost all opponents and scouted clubs — so it serves only as a fallback for a fresh install
  // with nothing managed yet, leaving completion useful before the first `club add`.
  private def writeClubsCache(wiring: CliWiring, api: CcasApiClient): UIO[Unit] =
    writeClubsCacheResult(wiring, api).ignore

  // Reporting variant for the `club add`/`remove` handlers: a *write* failure (cache dir unwritable) is named on stderr,
  // while a *fetch* failure stays silent. The distinction matters — the server call that preceded this just succeeded,
  // so a subsequent managed-set fetch failing is a transient blip, not a cache-dir problem, and blaming the cache would
  // misdirect. Never fails and never changes the exit code: a broken completion cache is not a failed command (#181).
  private def writeClubsCacheReporting(wiring: CliWiring, api: CcasApiClient): UIO[Unit] =
    writeClubsCacheResult(wiring, api).foldZIO(
      failure = _ => ZIO.unit,
      success = wrote => ZIO.whenDiscard(!wrote)(CompletionCache.reportClubsWriteFailed(wiring.clubsFile))
    )

  // Shared core: pick the managed set (falling back to all clubs only for a fresh install with nothing managed), write
  // it, and return whether the write landed. Fails only if the *fetch* fails; `writeClubs` itself never fails.
  private def writeClubsCacheResult(wiring: CliWiring, api: CcasApiClient): Task[Boolean] =
    managedSlugs(api)
      .flatMap { slugs =>
        if (slugs.nonEmpty) { ZIO.succeed(slugs) }
        else { allClubSlugs(api) }
      }
      .flatMap(CompletionCache.writeClubs(wiring.clubsFile, _))

  private def managedSlugs(api: CcasApiClient): Task[List[String]] =
    api.getJson[List[ManagedClubResponse]]("/api/managed-clubs").map(_.flatMap(_.slugOption))

  private def allClubSlugs(api: CcasApiClient): Task[List[String]] =
    api.getJson[ClubsResponse]("/api/clubs").map(_.clubs.map(club => ClubSlug.unwrap(club.slug)))

  private def runCommand(
    wiring: CliWiring,
    api: CcasApiClient,
    follower: JobFollower,
    cmd: CliCommand.ServerCommand,
    currentClubOption: Option[String],
    nonDefaultServerOption: Option[String]
  ): Task[Int] = cmd match {
    case membership: CliCommand.Membership =>
      for {
        targets <- resolveClubs(api, membership.clubs, currentClubOption)
        code <- followEachClub(wiring, follower, targets, membership.following.detach, currentClubOption) { target =>
          api.postJson[MembershipRequest, List[ClubJobResult]](
            path = "/api/jobs/membership",
            body = MembershipRequest(
              NonEmptyChunk.single(target.query),
              MembershipOptions(
                since = membership.window.since,
                until = membership.window.until
              )
            )
          )
        }
      } yield code

    case history: CliCommand.History =>
      for {
        targets <- resolveClubs(api, history.clubs, currentClubOption)
        code <- followEachClub(wiring, follower, targets, history.following.detach, currentClubOption) { target =>
          api.postJson[HistoryRequest, List[ClubJobResult]](
            path = "/api/jobs/history",
            body = HistoryRequest(
              NonEmptyChunk.single(target.query),
              HistoryOptions(
                full = flag(history.crawl.full),
                includeFinished = flag(history.crawl.includeFinished),
                refresh = flag(history.crawl.refresh),
                refreshMinHours = history.crawl.refreshMinHours
              )
            )
          )
        }
      } yield code

    case clubData: CliCommand.AdminClubData =>
      for {
        targetsOption <- ClubResolver.named(clubData.clubs, clubData.clubIdOption)
        clubs = targetsOption.fold("every known club")(_.map(_.label).mkString(", "))
        result <- api.postJson[ClubDataRequest, JobResult](
          path = "/api/jobs/clubdata",
          body = ClubDataRequest(
            ClubDataOptions(minAgeHours = clubData.minAgeHours, clubs = targetsOption.map(_.map(_.query)))
          )
        )
        code <- followClubless(wiring, follower, s"club-data for $clubs", result, clubData.following.detach)
      } yield code

    case matchRef: CliCommand.AdminMatchRef =>
      for {
        result <- api.postJson[MatchRefRequest, JobResult](
          path = "/api/jobs/matchref",
          body = MatchRefRequest(
            MatchRefOptions(forceSkipped = flag(matchRef.forceSkipped), upgradeRefs = flag(matchRef.upgradeRefs))
          )
        )
        code <- followClubless(wiring, follower, "match-ref", result, matchRef.following.detach)
      } yield code

    case recruit: CliCommand.Recruit =>
      recruitUsageError(recruit) match {
        case Some(message) => ZIO.fail(CliError(message, 2))
        case None =>
          if (recruit.report) {
            reportRun(wiring, api, recruit, currentClubOption)
          } else {
            // Marking Invited is destructive (a forgotten invite burns the candidate for the cooldown), so it needs
            // positive intent: only `--stdout` (programmatic consumption) auto-confirms from the CLI. An interactive
            // run prompts; any other non-interactive run (e.g. stdout redirected to a file) defers rather than
            // silently inviting: `autoConfirm = Some(false)` for all but `--stdout` has the server leave them Deferred.
            val interactiveConfirm = !recruit.stdout && hasTty
            scout(wiring, api, follower, recruit, currentClubOption, nonDefaultServerOption, interactiveConfirm)
          }
      }

    case show: CliCommand.CriteriaShow => CriteriaCommand.show(wiring, api, currentClubOption, show)
    case set: CliCommand.CriteriaSet   => CriteriaCommand.set(wiring, api, currentClubOption, set, interactive = hasTty)
    case list: CliCommand.CriteriaList =>
      CriteriaCommand.list(wiring, api, currentClubOption, nonDefaultServerOption, list)

    case stats: CliCommand.Stats =>
      StatsCommand.run(wiring, api, follower, currentClubOption, stats, interactive = hasTty)

    case CliCommand.Jobs(_, limit) =>
      api.getJson[List[JobStatusResponse]]("/api/jobs").flatMap(all => printJobs(limit.fold(all)(all.take)).as(0))

    case CliCommand.Logs(_, jobId, _) =>
      refuseEmpty("job id", jobId) *> follower.followJob(jobId)

    // A 404 (no running job to cancel) fails in the client as a CliError, rendered by `dispatch`'s catchAll as
    // "error: …" with exit 1 — so success here means the interrupt was dispatched.
    case CliCommand.Cancel(_, jobId) =>
      refuseEmpty("job id", jobId)
        *> api.postEmpty[CancelResult](s"${CcasApiClient.jobPath(jobId)}/cancel")
        *> Console.printLine(s"cancellation requested for job $jobId").orDie.as(0)

    case add: CliCommand.BlacklistAdd =>
      for {
        usernames <- ZIO.foreach(add.usernames)(playerNamed)
        target    <- resolveClub(add.club, currentClubOption)
        (resolved, blacklisted) <- actOnClub(wiring, currentClubOption, target) { chosen =>
          api.postJson[CreateBlacklistRequest, ClubResult[List[String]]](
            path = "/api/blacklist",
            body = CreateBlacklistRequest(chosen.query, usernames, add.reason, add.months)
          )
        }
        _ <- Console.printLine(s"blacklisted ${blacklisted.mkString(", ")} for ${ClubSlug.unwrap(resolved.slug)}").orDie
      } yield 0

    case CliCommand.BlacklistList(_, club) =>
      for {
        target <- resolveClub(club, currentClubOption)
        (_, entries) <- actOnClub(wiring, currentClubOption, target) { chosen =>
          api.getJson[ClubResult[List[BlacklistEntryResponse]]](
            s"/api/blacklist?${ClubRequest.queryString(chosen.query)}"
          )
        }
        _ <- printBlacklist(entries)
      } yield 0

    case remove: CliCommand.BlacklistRemove =>
      for {
        username <- playerNamed(remove.username)
        target   <- resolveClub(remove.club, currentClubOption)
        segment = CcasApiClient.pathSegment(Username.unwrap(username))
        (resolved, removed) <- actOnClub(wiring, currentClubOption, target) { chosen =>
          api.deleteJson[ClubResult[Boolean]](s"/api/blacklist/$segment?${ClubRequest.queryString(chosen.query)}")
        }
        name = ClubSlug.unwrap(resolved.slug)
        _ <- Console.printLine(
          if (removed) { s"removed $username from $name blacklist" }
          else { s"$username was not blacklisted for $name" }
        ).orDie
      } yield 0

    case CliCommand.ScheduleList(_) =>
      api.getJson[List[ScheduleResponse]]("/api/schedules").flatMap(schedules => printSchedules(schedules).as(0))

    case add: CliCommand.ScheduleAdd =>
      // --interval-hours and --cron are mutually exclusive (exactly one required); the server enforces the XOR
      // and returns a clean 400 if both/neither are given. triggerType follows whether --cron is present.
      for {
        mp <- ZIO.foreach(add.trigger.misfire)(parseMisfire)
        triggerType = if (add.trigger.cron.isDefined) TriggerType.Cron else TriggerType.Interval
        targetOption <- ClubResolver.optional(add.club)
        s <- createSchedule(wiring, currentClubOption, targetOption) { clubOption =>
          api.postJson[CreateScheduleRequest, CreateScheduleResponse](
            path = "/api/schedules",
            body = CreateScheduleRequest(
              kind = add.kind,
              clubOption = clubOption,
              params = add.params,
              triggerType = Some(triggerType),
              intervalHours = add.trigger.intervalHours,
              cron = add.trigger.cron,
              timezone = add.trigger.tz,
              misfire = mp
            )
          )
        }
        _ <- Console.printLine(s"created schedule ${s.id} (${s.kind}, ${triggerSummary(s)})").orDie
      } yield 0

    case CliCommand.ScheduleRemove(_, id) =>
      api.delete(s"/api/schedules/$id") *> Console.printLine(s"deleted schedule $id").orDie.as(0)

    case CliCommand.SettingsList(_) => SettingsCommand.list(api, nonDefaultServerOption)
    case CliCommand.SettingsSet(_, key, value) =>
      refuseEmpty("setting key", key) *> SettingsCommand.set(api, key, value)
    case CliCommand.SettingsUnset(_, key) =>
      refuseEmpty("setting key", key) *> SettingsCommand.unset(api, key)

    // Both change the managed set, the cache's source, so they rewrite the cache here — the post-command refresh then
    // no-ops on the fresh file — and report a failed write (#181): setting up club context is when a broken cache dir
    // should be named, and the write, not a delete, is what fails on an unwritable dir.
    case add: CliCommand.ClubsAdd => addClub(wiring, api, currentClubOption, add, interactive = hasTty)

    case CliCommand.ClubsRemove(_, slugOption, clubIdOption) =>
      for {
        target <- ClubResolver.operand(slugOption, clubIdOption)
        // No pointer refresh: it only ever rewrites a `current_club` naming this club, which the removal then clears.
        result <- settleAndNote(target, hasTty, noteOutcomes(wiring, currentClubOption, _)) { chosen =>
          api.deleteJson[ClubResult[Boolean]](s"/api/managed-clubs?${ClubRequest.queryString(chosen.query)}")
        }
        // Unmanaging needs only the id, so the server also acts on a club that has lost its name (#385).
        (club, removed) <- ZIO.fromEither(result.reachedEither).mapError(CliError(_, 1))
        name = club.label
        _ <- Console.printLine(if (removed) {
          s"stopped managing $name"
        } else { s"$name was not managed" }).orDie
        _ <- clearCurrentIfRemoved(wiring, club, target.query, currentClubOption)
        _ <- writeClubsCacheReporting(wiring, api)
      } yield 0

    case CliCommand.ClubsList(_) =>
      api
        .getJson[List[ManagedClubResponse]]("/api/managed-clubs")
        .flatMap(clubs => printManagedClubs(clubs, currentClubOption).as(0))

    case CliCommand.ClubsShow(_, slugOption, clubIdOption) => showClub(api, slugOption, clubIdOption)
  }

  /** Manages a club, one the server has never seen included. An interactive run is first shown which club the name
    * reaches and asked, since a misspelt name can be another real club's (#180). A no stores nothing on the server, and
    * leaves `current_club` as it was.
    */
  private[cli] def addClub(
    wiring: CliWiring,
    api: CcasApiClient,
    currentClubOption: Option[String],
    add: CliCommand.ClubsAdd,
    interactive: Boolean
  ): Task[Int] = {
    val note = noteAdding(wiring, currentClubOption, _)
    def post(target: ClubTarget, confirmedClubIdOption: Option[ClubId]): Task[ClubResult[Boolean]] =
      api.postJson[MarkManagedRequest, ClubResult[Boolean]](
        "/api/managed-clubs",
        MarkManagedRequest(target.query, confirmedClubIdOption)
      )
    def finish(typed: ClubTarget, result: ClubResult[Boolean]): Task[Int] =
      for {
        (club, added) <- actedOn(result)
        _             <- refreshCurrentClub(wiring.configFile, currentClubOption, typed.query, result.resolution)
        name = ClubSlug.unwrap(club.slug)
        _ <- Console.printLine(if (added) {
          s"now managing $name"
        } else { s"already managing $name" }).orDie
        _ <- writeClubsCacheReporting(wiring, api)
      } yield 0
    ClubResolver.operand(add.slugOption, add.clubIdOption).flatMap { typed =>
      if (interactive) {
        confirmCandidate(api, typed, note).flatMap {
          case Some(shown) => post(shown.target, Some(shown.clubId)).flatMap(finish(typed, _))
          case None        => Console.printLine("Not added.").orDie.as(0)
        }
      } else {
        settleAndNote(typed, interactive = false, note)(post(_, confirmedClubIdOption = None)).flatMap(finish(typed, _))
      }
    }
  }

  /** The club an interactive `club add` is to go ahead with, and the target that reached it: the name typed, or the id
    * picked for an ambiguous one.
    */
  private final case class ShownClub(target: ClubTarget, clubId: ClubId)

  // None for a no. A club managed already needs no question, but is still sent: that is how one that lost its name gets
  // its new one.
  private def confirmCandidate(
    api: CcasApiClient,
    typed: ClubTarget,
    note: List[ClubOutcome] => UIO[Unit]
  ): Task[Option[ShownClub]] =
    for {
      result <- settleAndNote(typed, interactive = true, note) { chosen =>
        api
          .getJson[ClubResult[ClubCandidate]](ManagedClubRoutes.candidatePath(chosen.query))
          .map(answer => answer.copy(resultOption = answer.resultOption.map(chosen -> _)))
      }
      (club, (target, candidate)) <- actedOn(result)
      confirmed <-
        if (candidate.managed) { ZIO.succeed(true) }
        else {
          Console.printLine(candidate.name).orDie *>
            Console.printLine(ApiClub.getProfileUrl(club.slug).encode).orDie *>
            YesNo.ask("Manage this club?", default = true)
        }
    } yield Option.when(confirmed)(ShownClub(target, club.clubId))

  // The hint for a current club the server has never seen is to run the `club add` that has just failed on its name.
  private def noteAdding(
    wiring: CliWiring,
    currentClubOption: Option[String],
    outcomes: List[ClubOutcome]
  ): UIO[Unit] = {
    val refusedByName = outcomes.map(_.resolution).exists {
      case ClubResolution.NotLocal(ClubQuery.BySlug(_)) => true
      case _                                            => false
    }
    noteOutcomes(wiring, currentClubOption.filterNot(_ => refusedByName), outcomes)
  }

  // A look, not an act: an ambiguous name is listed rather than prompted for, and `current_club` is not rewritten. A
  // name that reaches no club fails with its reason, so `club show x && …` gates on it.
  private[cli] def showClub(api: CcasApiClient, slugOption: Option[String], clubIdOption: Option[Long]): Task[Int] =
    for {
      target    <- ClubResolver.operand(slugOption, clubIdOption)
      result    <- api.getJson[ClubResult[ClubInfo]](ClubRoutes.resolvePath(target.query))
      (_, info) <- actedOn(result)
      _         <- ZIO.foreachDiscard(shownClub(result.resolution, info.name))(line => Console.printLine(line).orDie)
    } yield 0

  // `club show`'s answer: the club a command naming it would act on, then why, when that is not simply the club holding
  // the name asked for. A resolution with no club to show has already failed the command with its reason.
  private def shownClub(resolution: ClubResolution, name: String): List[String] = {
    def line(club: NamedClub) = s"#${ClubId.unwrap(club.clubId)}  ${ClubSlug.unwrap(club.slug)}  $name"
    resolution match {
      case ClubResolution.Known(club) => List(line(club))
      case ClubResolution.Renamed(club, requested) =>
        List(line(club), s"'${ClubSlug.unwrap(requested)}' is a former name of this club")
      case ClubResolution.Moved(club, requested, previous) =>
        List(
          line(club),
          s"'${ClubSlug.unwrap(requested)}' now belongs to this club on Chess.com, not to " +
            previous.map(_.display).mkString(", ")
        )
      case _ => Nil
    }
  }

  // Unmanaging leaves the `club` row intact, so a `current_club` still pointing at the removed club would keep
  // resolving to it: jobs would be refused, but `blacklist` and the rest would still act on it. Clear it so the next
  // bare command fails loudly with `ClubResolver.NoClubError`.
  private def clearCurrentIfRemoved(
    wiring: CliWiring,
    removed: ClubRef,
    query: ClubQuery,
    currentClubOption: Option[String]
  ): UIO[Unit] =
    ZIO.whenDiscard(currentClubOption.map(CurrentClubRef.parse).exists(_.means(removed, query))) {
      ConfigWriter
        .clearCurrentClub(wiring.configFile)
        .foldZIO(clearFailed, _ => currentClubCleared)
    }

  private def currentClubCleared: UIO[Unit] =
    Console.printLine("that was your current club; cleared it — set a new one with 'ccas use-club <slug>'").orDie

  // Don't fail the command: the removal itself succeeded server-side. Say what's left dangling and how to fix it.
  private def clearFailed(e: Throwable): UIO[Unit] =
    Console
      .printLineError(
        s"warning: that was your current club, but clearing it failed (${e.safeMessage}); " +
          "clear it with 'ccas use-club --clear'"
      )
      .orDie

  // The warning is deliberately outside the branch: an empty managed set is precisely when "your current club isn't
  // managed" is *certainly* true, so suppressing it there hid the clearest case (and disagreed with `use-club`, which
  // warns in that same server state).
  private[cli] def printManagedClubs(clubs: List[ManagedClubResponse], currentClubOption: Option[String]): UIO[Unit] = {
    val pointerOption = currentClubOption.map(CurrentClubRef.parse)
    val listing =
      if (clubs.isEmpty) { Console.printLine("no managed clubs").orDie }
      else { ZIO.foreachDiscard(clubs)(c => Console.printLine(clubLine(c, pointerOption)).orDie) }
    listing *> warnUnmanagedCurrent(clubs, pointerOption)
  }

  // `*` marks the club bare commands target, so `club list` answers "which one am I on?" as well as "which do I have?".
  // Matches by id when `current_club` carries one, so a renamed current club is still marked against its new slug.
  private def clubLine(c: ManagedClubResponse, pointerOption: Option[CurrentClubRef]): String = {
    val marker = if (pointerOption.exists(_.pointsAt(c.ref))) { "*" }
    else { " " }
    s"$marker ${c.ref.label}  ${c.name}  marked=${c.markedAt}"
  }

  // A current club outside the managed set still resolves today, so it can't be silently omitted from the listing
  // without leaving the user wondering which club their bare commands actually hit. The `club add` it suggests names
  // the club the way the pointer does, since the name an id pointer shows may since have passed to another club.
  private def warnUnmanagedCurrent(clubs: List[ManagedClubResponse], pointerOption: Option[CurrentClubRef]): UIO[Unit] =
    ZIO.foreachDiscard(pointerOption.filterNot(pointer => clubs.exists(c => pointer.pointsAt(c.ref)))) { pointer =>
      val add = pointer.clubIdOption.fold(ClubRequest.addCommand(pointer.slug)) { clubId =>
        s"ccas club add --club-id ${ClubId.unwrap(clubId)}"
      }
      Console
        .printLineError(
          s"warning: current club '${pointer.slug}' is not in this list; add it with '$add' " +
            "or switch with 'ccas use-club <slug>'"
        )
        .orDie
    }

  // Run each club through submit-then-follow ONE at a time: the next club isn't submitted until the current one's
  // follow completes, and overall exit is 0 only if every club succeeded. Each `submitOne` posts a single-club job
  // (the batch routes accept a one-element list) whose result `handleBatch` follows. With `--detach` (#170) the
  // follow is skipped but the same loop is reused, so error handling and scoring stay identical.
  //
  // Why serialised rather than concurrent, and why each club is best-effort:
  // docs/adr/0011-cli-locality-and-the-current-club-pointer.md.
  private def followEachClub(
    wiring: CliWiring,
    follower: JobFollower,
    targets: NonEmptyChunk[ClubTarget],
    detach: Boolean,
    currentClubOption: Option[String]
  )(
    submitOne: ClubTarget => Task[List[ClubJobResult]]
  ): Task[Int] = {
    val handle: List[ClubJobResult] => Task[Int] =
      if (detach) {
        ZIO
          .foreach(_)(result => reportDetached(wiring, result.club, result.failure, result.jobIdOption))
          .map(JobFollower.overallExitCode)
      } else { follower.handleBatch(_, logsToStderr = false) }
    ZIO
      .foreach(targets.toChunk.toList) { target =>
        (for {
          results <- sendSettlingAmbiguity(target, (rs: List[ClubJobResult]) => rs.map(_.resolution), hasTty)(submitOne)
          _       <- noteResolutions(wiring, currentClubOption, target, results.map(jobOutcome))
          code    <- handle(results)
        } yield code)
          .catchAll(e => Console.printLineError(s"${target.label}: ${e.safeMessage}").orDie.as(1))
      }
      .map(JobFollower.overallExitCode)
  }

  private def followClubless(
    wiring: CliWiring,
    follower: JobFollower,
    label: String,
    result: JobResult,
    detach: Boolean
  ): Task[Int] =
    if (detach) { reportDetached(wiring, label, result.error, result.jobIdOption) }
    else { follower.handleClubless(label, result) }

  // Detached submit of a single job (#170): print its id (or its submit error) and DON'T follow. Cache the id for
  // `ccas logs`/`ccas cancel` completion, and note the reattach command. Exit 1 for a submit failure so a partial
  // `--all --detach` batch still scores as failed overall (mirrors `handleClub`'s error scoring).
  private def reportDetached(
    wiring: CliWiring,
    label: String,
    failure: Option[String],
    jobIdOption: Option[String]
  ): UIO[Int] =
    JobFollower.whenSubmitted(label, failure, jobIdOption) { id =>
      CompletionCache.appendJob(wiring.recentJobsFile, id) *>
        Console.printLine(s"$label submitted (detached): $id — follow with 'ccas logs $id'").orDie.as(0)
    }

  /** How a request that named a club was answered: the resolution, and whether the server then acted on the club —
    * started a job, or did what a synchronous command asked.
    */
  private[cli] final case class ClubOutcome(resolution: ClubResolution, acted: Boolean)

  private def jobOutcome(result: ClubJobResult): ClubOutcome =
    ClubOutcome(resolution = result.resolution, acted = result.jobIdOption.isDefined)

  // Every request that names a club acts on its resolutions the same way: a missing club busts the cache and may hint,
  // a former name gets a note, and a resolved current club refreshes `current_club`.
  private def noteResolutions(
    wiring: CliWiring,
    currentClubOption: Option[String],
    target: ClubTarget,
    outcomes: List[ClubOutcome]
  ): UIO[Unit] =
    noteOutcomes(wiring, currentClubOption, outcomes) *>
      ZIO.foreachDiscard(outcomes.headOption) { outcome =>
        refreshCurrentClub(
          configFile = wiring.configFile,
          currentClubOption = currentClubOption,
          query = target.query,
          resolution = outcome.resolution
        )
      }

  private def noteOutcomes(
    wiring: CliWiring,
    currentClubOption: Option[String],
    outcomes: List[ClubOutcome]
  ): UIO[Unit] =
    noteMissingClubs(wiring, missingFrom(outcomes), currentClubOption) *>
      noteNameChanges(wiring, nameChangesFrom(outcomes))

  // The synchronous club commands resolve on the server just as a submit does, so they settle an ambiguous name, note
  // a changed one and refresh the pointer the same way; a club the server could not act on fails the command.
  private[cli] def actOnClub[A](wiring: CliWiring, currentClubOption: Option[String], target: ClubTarget)(
    send: ClubTarget => Task[ClubResult[A]]
  ): Task[(NamedClub, A)] =
    settleAndNote(target, hasTty, noteResolutions(wiring, currentClubOption, target, _))(send).flatMap(actedOn)

  /** A request by id, once the club is settled: the answer is the club's, or why it no longer has one. */
  private[cli] def clubAnswer[A](request: Task[ClubResult[A]]): Task[A] =
    request.flatMap(actedOn).map((_, answer) => answer)

  // The club the server acted on and its answer, or the reason there is none as the command's error.
  private def actedOn[A](result: ClubResult[A]): IO[CliError, (NamedClub, A)] =
    ZIO.fromEither(result.toEither).mapError(CliError(_, 1))

  // Answers with the whole result, since what counts as a club acted on depends on what the route needed of it.
  private def settleAndNote[A](target: ClubTarget, interactive: Boolean, note: List[ClubOutcome] => UIO[Unit])(
    send: ClubTarget => Task[ClubResult[A]]
  ): Task[ClubResult[A]] =
    sendSettlingAmbiguity(target, (r: ClubResult[A]) => List(r.resolution), interactive)(send).tap { result =>
      note(List(ClubOutcome(resolution = result.resolution, acted = result.resultOption.isDefined)))
    }

  // A schedule names a club only for the kinds that take one, and without one there is nothing to settle or note.
  private def createSchedule(wiring: CliWiring, currentClubOption: Option[String], targetOption: Option[ClubTarget])(
    send: Option[ClubQuery] => Task[CreateScheduleResponse]
  ): Task[ScheduleResponse] =
    targetOption match {
      case None => send(None).flatMap(scheduleOf)
      case Some(target) =>
        for {
          created <- sendSettlingAmbiguity(target, (r: CreateScheduleResponse) => r.resolutionOption.toList, hasTty)(
            chosen => send(Some(chosen.query))
          )
          outcomeOption = created.resolutionOption.map(ClubOutcome(_, created.scheduleOption.isDefined))
          _        <- noteResolutions(wiring, currentClubOption, target, outcomeOption.toList)
          schedule <- scheduleOf(created)
        } yield schedule
    }

  private def scheduleOf(created: CreateScheduleResponse): IO[CliError, ScheduleResponse] =
    ZIO
      .fromOption(created.scheduleOption)
      .orElseFail(
        CliError(created.resolutionOption.flatMap(_.runnable.left.toOption).getOrElse("no schedule was created"), 1)
      )

  // Ambiguity is the one resolution the user can settle on the spot, so an interactive run lists the candidates and
  // sends again for the one picked — the same answer `--club-id` gives a headless run (#254). Every other
  // resolution, and an abort, is returned exactly as it came back. `interactive` is passed in rather than read here,
  // so the resend is exercised with a fake `submit` instead of a terminal.
  private[cli] def sendSettlingAmbiguity[A](
    target: ClubTarget,
    resolutionsOf: A => List[ClubResolution],
    interactive: Boolean
  )(submit: ClubTarget => Task[A]): Task[A] =
    submit(target).flatMap { result =>
      resolutionsOf(result).collectFirst { case ambiguous: ClubResolution.Ambiguous => ambiguous } match {
        case None => ZIO.succeed(result)
        case Some(ambiguous) =>
          promptForClub(ambiguous, interactive).flatMap {
            case None         => ZIO.succeed(result)
            case Some(clubId) => submit(ClubTarget.byId(clubId))
          }
      }
    }

  // Nothing is prompted without a terminal: the error already names `--club-id`, which is this same choice made
  // up front. The prompt goes to stderr so a piped stdout still carries only the command's own output. Only a blank
  // answer or ended input aborts; any other answer that isn't an offered number is asked again, as a yes/no is
  // (#496). Only candidates that still hold a name are offered: one holding none resolves `Nameless` by id (#254).
  private[cli] def promptForClub(ambiguous: ClubResolution.Ambiguous, interactive: Boolean): UIO[Option[ClubId]] = {
    val (offered, nameless)          = ambiguous.holders.partition(_.slugOption.isDefined)
    val aborted: UIO[Option[ClubId]] = Console.printLineError("aborted").orDie.as(None)
    val ask: UIO[Option[ClubId]] = Question.ask(
      s"which club did you mean? [1-${offered.size}, blank to abort] ",
      Console.readLine.option,
      Console.printError(_).orDie,
      aborted
    ) { typed =>
      if (typed.isEmpty) { aborted.asRight }
      else {
        ZIO.succeed(
          typed.toIntOption
            .filter(n => n >= 1 && n <= offered.size)
            .map(n => Some(offered(n - 1).clubId))
            .toRight(s"enter a number from 1 to ${offered.size}")
        )
      }
    }
    if (!interactive || offered.isEmpty) { ZIO.none }
    else {
      for {
        _ <- Console.printLineError(
          s"'${ClubSlug.unwrap(ambiguous.requested)}' was held by ${ambiguous.holders.size} clubs, " +
            "and nobody holds it now:"
        ).orDie
        _ <- ZIO.foreachDiscard(offered.zipWithIndex) { case (club, index) =>
          Console.printLineError(s"  ${index + 1}) ${club.display}").orDie
        }
        _ <- ZIO.whenDiscard(nameless.nonEmpty) {
          Console.printLineError(s"  (${nameless.size} more hold no name we know of, so nothing can run there)").orDie
        }
        pickedOption <- ask
      } yield pickedOption
    }
  }

  // A club-scoped result is "missing" — worth busting the completion cache and hinting a stranded `current_club` — when
  // the server has no usable club for what was asked. Answers with what was asked, so the caller can tell whether the
  // club that went missing was the current one. `Renamed` ran its job and `Ambiguous` needs no hint.
  private[cli] def missingQuery(resolution: ClubResolution): Option[ClubQuery] =
    resolution match {
      case ClubResolution.NotLocal(requested)           => Some(requested)
      case ClubResolution.Nameless(clubId)              => Some(ClubQuery.ById(clubId))
      case ClubResolution.RenamedNameless(_, requested) => Some(ClubQuery.BySlug(requested))
      case _                                            => None
    }

  // A club the server acted on is not missing, even one it can't name: unmanaging needs only the id (#385).
  private[cli] def missingFrom(outcomes: List[ClubOutcome]): List[ClubResolution] =
    outcomes.filterNot(_.acted).map(_.resolution).filter(missingQuery(_).isDefined)

  // Drop the cache so the next refresh repopulates it — this command's own, unless the miss failed it — since the 6h
  // TTL would otherwise re-suggest the same dead slug on an immediate retry; and call out a stranded `current_club`.
  private def noteMissingClubs(
    wiring: CliWiring,
    missing: List[ClubResolution],
    currentClubOption: Option[String]
  ): UIO[Unit] =
    ZIO.whenDiscard(missing.nonEmpty) {
      CompletionCache.invalidate(wiring.clubsFile) *>
        ZIO.foreachDiscard(staleCurrentClubHint(currentClubOption, missing))(Console.printLineError(_).orDie)
    }

  /** The hint for a `current_club` among the `missing` clubs, worded for why the server could not act on it, or none
    * when the pointer is unset or names none of them.
    */
  private[cli] def staleCurrentClubHint(
    currentClubOption: Option[String],
    missing: List[ClubResolution]
  ): Option[String] =
    currentClubOption.map(CurrentClubRef.parse).flatMap { ref =>
      missing.find(missingQuery(_).exists(ref.names)).flatMap(strandedHint(ref.slug, _))
    }

  // A name the server has seen resolves through its name history, never as a miss, so no hint blames a rename. A club
  // held without a name needs no repointing: the pointer refreshes once the server sees what it is called now.
  private def strandedHint(slug: String, resolution: ClubResolution): Option[String] = {
    val elsewhere = "point at another club with 'ccas use-club <slug>', or drop it with 'ccas use-club --clear'."
    val waiting = "which the server holds but can't name now. It will reach the club again once the server sees its " +
      s"new name; meanwhile, $elsewhere"
    resolution match {
      case ClubResolution.NotLocal(ClubQuery.ById(clubId)) =>
        Some(
          s"note: '$slug' is your current club, #${ClubId.unwrap(clubId)}, which this server has no record of. If it " +
            s"was set against another server, reach that one with --server; otherwise $elsewhere"
        )
      case ClubResolution.NotLocal(ClubQuery.BySlug(_)) =>
        Some(
          s"note: '$slug' is your current club, but this server knows no club by that name — misspelt, or one it " +
            s"hasn't seen yet, which 'ccas club add' takes. ${elsewhere.capitalize}"
        )
      case ClubResolution.Nameless(clubId) =>
        Some(s"note: '$slug' is your current club, #${ClubId.unwrap(clubId)}, $waiting")
      case ClubResolution.RenamedNameless(clubId, _) =>
        Some(s"note: '$slug' is your current club, a former name of #${ClubId.unwrap(clubId)}, $waiting")
      case _ => None
    }
  }

  // One that did nothing (a job already running) gets no note, since the note says which club was acted on.
  private[cli] def nameChangesFrom(outcomes: List[ClubOutcome]): List[String] =
    outcomes.filter(_.acted).flatMap(outcome => nameChangeNote(outcome.resolution))

  /** The note for acting on a club reached by a name it does not hold, or none when the name was its own. */
  private[cli] def nameChangeNote(resolution: ClubResolution): Option[String] =
    resolution.nameChange.map(change => s"note: $change")

  // A name that reached the server attached to a different club than it names now means the completion cache may still
  // be offering the old one, so drop the cache alongside the note.
  private[cli] def noteNameChanges(wiring: CliWiring, notes: List[String]): UIO[Unit] =
    ZIO.whenDiscard(notes.nonEmpty) {
      CompletionCache.invalidate(wiring.clubsFile) *>
        ZIO.foreachDiscard(notes)(note => Console.printLineError(note).orDie)
    }

  // Resolution lives in the pure, testable `ClubResolver`; the `--all` expansion's network call is injected here. A
  // `ClubTarget` names its club by the stable id wherever one is known (`current_club`, `--club-id`, `--all`).
  private def resolveClub(club: ClubChoice, currentClubOption: Option[String]): IO[CliError, ClubTarget] =
    ClubResolver.single(club, currentClubOption)

  // `"$X"` with X unset. Sent, it would leave its part of the path empty and so reach another route, or none. Spaces
  // are sent: a stored setting's key can be nothing else, and `settings unset` is how to remove it.
  private def refuseEmpty(what: String, typed: String): IO[CliError, Unit] =
    ZIO.whenDiscard(typed.isEmpty)(ZIO.fail(CliError(s"$what must not be blank", 2)))

  private def playerNamed(typed: String): IO[CliError, Username] =
    ZIO.fromEither(TypedName.player(typed)).mapError(CliError(_, 2))

  private def resolveClubs(
    api: CcasApiClient,
    clubs: ClubsChoice,
    currentClubOption: Option[String]
  ): Task[NonEmptyChunk[ClubTarget]] =
    ClubResolver.multi(
      fetchManaged = api.getJson[List[ManagedClubResponse]]("/api/managed-clubs").map(_.map(_.ref)),
      choice = clubs,
      currentClubOption = currentClubOption
    )

  /** Freshens `current_club` in `configFile` after a command that sent `query` was answered with `resolution`, as
    * [[CurrentClubRef.refreshedRef]] decides. Best-effort: keeping the pointer fresh never fails a command, and a failed
    * write gets no note.
    */
  private[cli] def refreshCurrentClub(
    configFile: Path,
    currentClubOption: Option[String],
    query: ClubQuery,
    resolution: ClubResolution
  ): UIO[Unit] = {
    val next       = CurrentClubRef.refreshedRef(stored = currentClubOption, query = query, resolution = resolution)
    val noteOption = followedNameNote(currentClubOption, resolution)
    ZIO.foreachDiscard(next) { ref =>
      ConfigWriter
        .setCurrentClub(configFile, ref.clubIdOption, ref.slug)
        .foldZIO(
          failure = _ => ZIO.unit,
          success = _ => ZIO.foreachDiscard(noteOption)(Console.printLineError(_).orDie)
        )
    }
  }

  /** The note for a bare `current_club` whose own name has just [[ClubResolution.Moved]], taking the pointer with it,
    * or none when the pointer still means the club it did. It stands alone, since the move's own note is printed only
    * when the server acted on the club.
    */
  private[cli] def followedNameNote(stored: Option[String], resolution: ClubResolution): Option[String] =
    resolution match {
      case ClubResolution.Moved(club, requested, _) =>
        stored
          .map(CurrentClubRef.parse)
          .filter(pointer => pointer.clubIdOption.isEmpty && pointer.names(ClubQuery.BySlug(requested)))
          .map { pointer =>
            s"note: your current club, '${pointer.slug}', now means club ${club.display}, which holds that name on " +
              "Chess.com — to point it at another club, run 'ccas use-club <slug>'"
          }
      case _ => None
    }

  // Absent flag -> None (server defaults to false); present -> Some(true). Avoids sending a redundant `false`.
  private def flag(b: Boolean): Option[Boolean] = Option.when(b)(true)

  // Is this an interactive terminal? Fully qualified because `import zio.*` brings `zio.System` into scope. Null when
  // either stdin or stdout is redirected, which is exactly when we must not prompt or emit an OSC 52 clipboard escape.
  private def hasTty: Boolean = java.lang.System.console() != null

  /** A recruit scout: an interactive one confirms its criteria first and sends the version confirmed, so the run
    * refuses any other and names them in one line instead of repeating them (#485).
    */
  private[cli] def scout(
    wiring: CliWiring,
    api: CcasApiClient,
    follower: JobFollower,
    recruit: CliCommand.Recruit,
    currentClubOption: Option[String],
    nonDefaultServerOption: Option[String],
    interactiveConfirm: Boolean
  ): Task[Int] = {
    val criteriaName = recruit.scouting.criteriaNameOption.getOrElse(RecruitmentAlias.Default)
    for {
      sourceClubs <- ClubResolver.slugs("--source-clubs", recruit.scouting.sourceClubs)
      clubTarget  <- resolveClub(recruit.club, currentClubOption)
      options = recruitmentOptions(recruit.scouting, sourceClubs)
      submit = (target: ClubTarget, confirmedCriteriaIdOption: Option[Long]) =>
        submitRecruit(
          wiring,
          api,
          follower,
          options,
          recruit.stdout,
          currentClubOption,
          interactiveConfirm,
          target,
          confirmedCriteriaIdOption
        )
      code <-
        if (interactiveConfirm) {
          // An older server answers no criteria id; the run then logs its full recap, as one that confirmed nothing.
          confirmCriteria(wiring, api, currentClubOption, nonDefaultServerOption, clubTarget, criteriaName)(submit)
        } else { submit(clubTarget, None) }
    } yield code
  }

  // A wrong criteria's rejections keep their players out for `daysSinceRejected`, however soon the criteria are
  // fixed, so an interactive run shows them and asks first (#485). A yes submits by id to the club settled while
  // reading them, so an ambiguous name is asked about, and a changed one noted, only once.
  private[cli] def confirmCriteria(
    wiring: CliWiring,
    api: CcasApiClient,
    currentClubOption: Option[String],
    nonDefaultServerOption: Option[String],
    target: ClubTarget,
    criteriaName: String
  )(submit: (ClubTarget, Option[Long]) => Task[Int]): Task[Int] =
    for {
      (club, view) <- actOnClub(wiring, currentClubOption, target) { chosen =>
        api.getJson[ClubResult[CriteriaView]](CriteriaCommand.viewPath(criteriaName, chosen.query))
      }
      _         <- ZIO.foreachDiscard(view.recap)(line => Console.printLine(line).orDie)
      confirmed <- YesNo.ask("Run with these criteria?", default = true)
      edit = CriteriaCommand.setCommand(nonDefaultServerOption, club.slug, criteriaName)
      code <-
        if (confirmed) { submit(ClubTarget.byId(club.clubId), view.criteriaIdOption) }
        else { Console.printLine(s"Not started. Edit the criteria with: $edit").orDie.as(0) }
    } yield code

  private def submitRecruit(
    wiring: CliWiring,
    api: CcasApiClient,
    follower: JobFollower,
    options: RecruitmentOptions,
    stdout: Boolean,
    currentClubOption: Option[String],
    interactiveConfirm: Boolean,
    target: ClubTarget,
    confirmedCriteriaIdOption: Option[Long]
  ): Task[Int] =
    for {
      result <- sendSettlingAmbiguity(target, (r: ClubJobResult) => List(r.resolution), hasTty) { chosen =>
        api.postJson[RecruitmentRequest, ClubJobResult](
          path = "/api/jobs/recruitment",
          body = RecruitmentRequest(
            club = chosen.query,
            options = options,
            autoConfirm = Option.when(!stdout)(false),
            confirmedCriteriaIdOption = confirmedCriteriaIdOption
          )
        )
      }
      _    <- noteResolutions(wiring, currentClubOption, target, List(jobOutcome(result)))
      code <- handleRecruitResult(follower, api, result, stdout, interactiveConfirm)
    } yield code

  // Deliver a completed scout's result per mode. The two that aren't interactive route the job log to stderr so stdout
  // carries only the username payload (clean for a pipe or a redirect):
  //   --stdout        : bare invited usernames to stdout (auto-confirmed; for piping)
  //   interactive TTY : deferred-confirm — show the found candidates, prompt to mark them Invited and copy
  //   non-interactive : deferred, NOT invited — print the deferred list and note how to confirm (nothing burned)
  private def handleRecruitResult(
    follower: JobFollower,
    api: CcasApiClient,
    result: ClubJobResult,
    stdout: Boolean,
    interactiveConfirm: Boolean
  ): Task[Int] =
    if (stdout) { follower.handleClub(result, logsToStderr = true, onComplete = deliverInvited(api, _)) }
    else if (interactiveConfirm) {
      val alert = Attention.alert("ccas recruit")
      follower.handleClub(
        result,
        logsToStderr = false,
        onComplete = confirmFlow(api, result.club, _, alert, copyToClipboard)
      )
    } else { follower.handleClub(result, logsToStderr = true, onComplete = deferReport(api, _)) }

  // Fetch the usernames a completed auto-confirm scout counts as invited and print them bare to stdout. A fetch/decode
  // failure is not propagated (the scout already succeeded and is persisted): `deliveryFailed` notes it and the command
  // exits 0.
  private def deliverInvited(api: CcasApiClient, jobId: String): Task[Unit] =
    api.getJson[InvitedUsernames](s"${CcasApiClient.jobPath(jobId)}/recruitment/invited")
      .flatMap(r => printBare(r.usernames))
      .catchAll(deliveryFailed)

  // Bare newline list to stdout — the pipe payload for `--stdout` (logs already routed to stderr).
  private def printBare(names: List[String]): Task[Unit] =
    ZIO.foreachDiscard(names)(n => Console.printLine(n).orDie)

  // `<username> <profile-url>` per line — the human-review form, as `ApiPlayer.profileReviewBlock` lists players.
  private def profileUrlLine(name: String): String = ApiPlayer.profileLine(Username.wrap(name))

  /** Deferred-confirm flow: the scout left candidates Deferred. Show them, ask, and only then flip to Invited + copy.
    * Declining (or a read failure defaulting to "n") leaves them Deferred — nobody is burned, and they resurface.
    * Until then all the run counts as invited is a cumulative run's earlier invites, which are copied with its own, or
    * alone if it found nobody. `club` is the job's label, which for a club that ran is its slug: the prompt names the
    * club the invites are for. `copy` takes the text to copy and what to call it.
    */
  private[cli] def confirmFlow(
    api: CcasApiClient,
    club: String,
    jobId: String,
    alert: String => UIO[Unit],
    copy: (String, String) => Task[Unit]
  ): Task[Unit] = {
    def usernames(list: String): Task[List[String]] =
      api.getJson[InvitedUsernames](s"${CcasApiClient.jobPath(jobId)}/recruitment/$list").map(_.usernames)
    val flow = for {
      (found, earlier) <- usernames("found").zipPar(usernames("invited"))
      toCopy <-
        if (found.isEmpty) { reportNoneFound(earlier.size).as(earlier) }
        else { confirmPrompt(api, club, jobId, found, earlier.size, alert) }
      _ <- printAndCopy(toCopy, copy)
    } yield ()
    flow.catchAll(confirmFailed)
  }

  private def reportNoneFound(earlierCount: Int): UIO[Unit] =
    Console.printLine("No candidates found.").orDie *>
      ZIO.whenDiscard(earlierCount > 0)(Console.printLine(s"Invited earlier: $earlierCount").orDie)

  /** Answers with the names to copy: everyone the run counts once confirmed, and nobody if the operator declines. */
  private def confirmPrompt(
    api: CcasApiClient,
    club: String,
    jobId: String,
    names: List[String],
    earlierCount: Int,
    alert: String => UIO[Unit]
  ): Task[List[String]] =
    for {
      _ <- Console.printLine(s"\nFound ${names.size} candidates:").orDie
      _ <- ZIO.foreachDiscard(names)(n => Console.printLine(s"  ${profileUrlLine(n)}").orDie)
      _ <- Console.printLine("").orDie
      // Asked minutes after the command was typed, so the operator may have looked away (#533).
      waiting = alert(s"${names.size} found for $club: confirm the invites")
      withEarlier =
        if (earlierCount > 0) { s" with the $earlierCount invited earlier" }
        else { "" }
      mark <- Attention.whileWaiting(waiting, Attention.Every, Attention.Repeats) {
        YesNo.ask(s"Mark all ${names.size} as invited to $club and copy to clipboard$withEarlier?", default = true)
      }
      invited <-
        if (mark) { confirmInvites(api, jobId, earlierCount) }
        else {
          Console.printLine(s"Left ${names.size} as deferred; they'll resurface on the next run.").orDie.as(Nil)
        }
    } yield invited

  private def confirmInvites(api: CcasApiClient, jobId: String, earlierCount: Int): Task[List[String]] =
    for {
      result <- api.postEmpty[ConfirmResult](s"${CcasApiClient.jobPath(jobId)}/recruitment/confirm")
      _      <- Console.printLine(s"Marked ${result.marked} as invited.").orDie
      _ <- ZIO.whenDiscard(earlierCount > 0) {
        Console.printLine(s"All ${result.usernames.size}, earlier invites included:").orDie
      }
    } yield result.usernames

  // Canonicalise once and share it between the printed line and the copied block so they can't diverge. Print just the
  // paste-ready space-separated line, and copy the full review block, that line + profile URLs, so a paste carries both.
  private def printAndCopy(usernames: List[String], copy: (String, String) => Task[Unit]): Task[Unit] =
    ZIO.whenDiscard(usernames.nonEmpty) {
      val names = usernames.map(Username.wrap)
      Console.printLine(names.mkString(" ")).orDie *>
        copy(ApiPlayer.profileReviewBlock(names), s"${names.size} usernames + profile URLs")
    }

  // Non-interactive run with no --stdout: the server deferred the candidates (nothing invited). We can't prompt, so
  // print the deferred list to stdout (useful when redirected to a file) and note on stderr how to confirm them.
  private def deferReport(api: CcasApiClient, jobId: String): Task[Unit] =
    api.getJson[InvitedUsernames](s"${CcasApiClient.jobPath(jobId)}/recruitment/found").flatMap { found =>
      val names = found.usernames
      if (names.isEmpty) { Console.printLineError("No candidates found.").orDie }
      else {
        printBare(names) *>
          Console.printLineError(
            s"note: ${names.size} candidates deferred, NOT invited (non-interactive run). Re-run in a terminal to " +
              "confirm, or with --stdout to auto-confirm; otherwise they resurface on the next scout."
          ).orDie
      }
    }.catchAll(deliveryFailed)

  // Confirmation didn't complete cleanly. It may have committed server-side before the response was lost, so don't
  // assert an outcome — point the operator at --report to check. Anything genuinely unconfirmed stays Deferred (safe).
  private def confirmFailed(e: Throwable): UIO[Unit] =
    Console.printLineError(
      s"note: confirmation may not have completed (${e.safeMessage}); check with 'ccas recruit --report'. " +
        "Any unconfirmed candidates stay deferred and resurface on the next run."
    ).orDie

  private def recruitmentOptions(scouting: CliCommand.Scouting, sourceClubs: List[ClubSlug]): RecruitmentOptions =
    RecruitmentOptions(
      alias = scouting.criteriaNameOption,
      target = scouting.target,
      cumulative = flag(scouting.cumulative),
      lookbackHours = scouting.lookbackHours,
      sourceClubs = Option.when(sourceClubs.nonEmpty)(sourceClubs),
      timeLimitMinutes = scouting.timeLimitMinutes,
      explore = scouting.explore
    )

  // A run id is read-only, so without `--report` it would be silently dropped and launch a fresh scout — with
  // `--stdout`, auto-confirming that scout's invites. It also names its run outright, so a club, criteria or period
  // beside it would be silently ignored, as a report would ignore how to scout. All are refused before anything is sent.
  private[cli] def recruitUsageError(recruit: CliCommand.Recruit): Option[String] = {
    val besideRunId = CliCommand.optionsGiven(
      "--club"    -> recruit.club.slugOption.isDefined,
      "--club-id" -> recruit.club.clubIdOption.isDefined
    ) ++ recruit.scouting.coverage
    val scoutingOnly = recruit.scouting.scoutingOnly
    if (recruit.runIdOption.isDefined && !recruit.report) { Some("a run id can only be given with --report") }
    else if (recruit.report && scoutingOnly.nonEmpty) {
      Some(s"--report scouts nothing, so it can't take ${eitherOf(scoutingOnly)}")
    } else if (recruit.runIdOption.isDefined && besideRunId.nonEmpty) {
      Some(s"a run id already names the run; pass it without ${eitherOf(besideRunId)}")
    } else { None }
  }

  private def eitherOf(options: List[String]): String = options match {
    case init :+ last if init.nonEmpty => s"${init.mkString(", ")} or $last"
    case _                             => options.mkString
  }

  // Report a past run (`ccas recruit --report [run-id]`): the run given, otherwise the club's latest, with everyone
  // invited in the period if one is given.
  private def reportRun(
    wiring: CliWiring,
    api: CcasApiClient,
    recruit: CliCommand.Recruit,
    currentClubOption: Option[String]
  ): Task[Int] = {
    val scouting = recruit.scouting
    val covered = if (scouting.coversPeriod) {
      s"in that period${RecruitmentCriteriaApp.under(scouting.criteriaNameOption)}"
    } else { "for that run" }
    for {
      report <- recruit.runIdOption match {
        case Some(id) => api.getJson[RecruitmentReport](s"/api/recruitment/runs/$id/report")
        case None =>
          for {
            target <- resolveClub(recruit.club, currentClubOption)
            (_, latest) <- actOnClub(wiring, currentClubOption, target) { chosen =>
              api.getJson[ClubResult[RecruitmentReport]](
                JobRoutes.latestReportPath(
                  query = chosen.query,
                  criteriaNameOption = scouting.criteriaNameOption,
                  cumulative = scouting.cumulative,
                  lookbackHours = scouting.lookbackHours
                )
              )
            }
          } yield latest
      }
      _ <- renderReport(report, recruit.stdout, covered)
    } yield 0
  }

  // --stdout: the bare names alone, the pipe payload. Otherwise the whole report, and on a terminal the names block
  // copied, paste-ready for the invites. `covered` is where the names come from, for a message that there are none.
  private def renderReport(report: RecruitmentReport, stdout: Boolean, covered: String): Task[Unit] =
    if (stdout) {
      if (report.usernames.isEmpty) { Console.printLineError(s"no invited usernames $covered").orDie }
      else { printBare(report.usernames) }
    } else {
      Console.printLine(report.text).orDie *>
        ZIO.whenDiscard(hasTty && report.usernames.nonEmpty) {
          copyToClipboard(report.namesBlock, s"${report.usernames.size} usernames + profile URLs")
        }
    }

  // The scout itself succeeded and is persisted; only the follow-up username fetch failed. Don't propagate (that
  // would render as "error: …" and invite a wasteful re-scout) — the invited usernames already streamed in the job
  // log above, so point the operator there and let the command exit 0.
  private def deliveryFailed(e: Throwable): UIO[Unit] =
    Console.printLineError(
      s"note: recruit completed but fetching the invited usernames failed (${e.safeMessage}); " +
        "they are listed in the job log above."
    ).orDie

  // Copy `payload` to the system clipboard, printing "Copied <summary>." only on success. A native clipboard tool is
  // preferred: its forked daemon keeps owning the selection after this short-lived CLI exits, whereas an in-process JVM
  // clipboard (AWT) would lose the contents the moment we exit. The OSC 52 terminal escape is only a fallback for a
  // remote/SSH session whose *local* terminal implements it — many terminals (notably GNOME Terminal / VTE) silently
  // ignore OSC 52 clipboard writes, which is why the old escape-only path copied nothing.
  private def copyToClipboard(payload: String, summary: String): Task[Unit] =
    ZIO.whenDiscard(payload.nonEmpty) {
      clipboardCommand match {
        case None => copyFallback(payload)
        case Some(cmd) =>
          copyViaTool(cmd, payload).flatMap { copied =>
            if (copied) Console.printLine(s"Copied $summary.").orDie
            else copyFallback(payload)
          }
      }
    }

  // The native clipboard command for this session, if any; none routes to the OSC 52 fallback.
  private def clipboardCommand: Option[List[String]] =
    Desktop.current match {
      case Desktop.Mac      => Some(List("pbcopy"))
      case Desktop.Wayland  => Some(List("wl-copy"))
      case Desktop.X11      => Some(List("xclip", "-selection", "clipboard"))
      case Desktop.Headless => None
    }

  // Feed `payload` to the clipboard tool's stdin, then wait. Returns true only if the process
  // launched and exited 0; a launch failure (tool not installed -> IOException) or non-zero exit yields false so the
  // caller falls back. Closing stdin sends EOF, which wl-copy / xclip / pbcopy wait for before taking ownership.
  private def copyViaTool(cmd: List[String], payload: String): UIO[Boolean] =
    ZIO.attemptBlocking {
      val pb = new ProcessBuilder(cmd*)
      // Discard the tool's stdout/stderr rather than leaving an un-drained pipe that could wedge waitFor if the tool
      // ever got chatty (wl-copy / xclip / pbcopy are silent on success, but this is robust regardless).
      pb.redirectOutput(ProcessBuilder.Redirect.DISCARD)
      pb.redirectError(ProcessBuilder.Redirect.DISCARD)
      val process = pb.start()
      val stdin   = process.getOutputStream
      try stdin.write(payload.getBytes(StandardCharsets.UTF_8))
      finally stdin.close()
      process.waitFor() == 0
    }.orElseSucceed(false)

  // No working native clipboard tool. The list was already printed by the caller (renderReport / printAndCopy), so
  // don't reprint it — on a TTY emit the OSC 52 escape as a best-effort copy (works only if the terminal honours
  // it, e.g. an SSH session into kitty / tmux with `set -g set-clipboard on`) and note the caveat on stderr. ESC/BEL as
  // \u escapes per the repo's no-raw-control-bytes convention.
  private def copyFallback(payload: String): Task[Unit] =
    if (hasTty) {
      val b64   = Base64.getEncoder.encodeToString(payload.getBytes(StandardCharsets.UTF_8))
      val osc52 = "\u001b]52;c;" + b64 + "\u0007"
      Console.print(osc52).orDie *>
        Console.printLineError(
          "no clipboard tool found (install wl-copy or xclip); sent an OSC 52 copy escape as a fallback — it only " +
            "works if your terminal supports it. The list is shown above."
        ).orDie
    } else {
      Console.printLineError(
        "clipboard unavailable (no clipboard tool and not an interactive terminal); the list is shown above."
      ).orDie
    }

  // A policy is also read without its underscore, as `catchup`.
  private[cli] def parseMisfire(s: String): IO[CliError, MisfirePolicy] = {
    val typed = s.trim.toLowerCase
    val names = MisfirePolicy.values.map(_.wireName)
    ZIO
      .fromOption(
        MisfirePolicy.values.find(policy => Set(policy.wireName, policy.wireName.replace("_", "")).contains(typed))
      )
      .orElseFail(CliError(s"invalid --misfire '$typed' (expected ${names.mkString(" or ")})", 2))
  }

  // One-line trigger description for a schedule response (interval vs cron).
  private def triggerSummary(s: ScheduleResponse): String =
    s.cron match {
      case Some(c) =>
        val zone    = s.timezone.getOrElse(ScheduleTrigger.DefaultZone)
        val misfire = s.misfire.getOrElse(MisfirePolicy.Default.wireName)
        s"cron '$c' ($zone, misfire $misfire)"
      case None => s"every ${s.intervalHours.getOrElse(0)}h"
    }

  private def printJobs(jobs: List[JobStatusResponse]): UIO[Unit] =
    if (jobs.isEmpty) { Console.printLine("no jobs").orDie }
    else {
      ZIO.foreachDiscard(jobs) { j =>
        Console
          .printLine(s"${j.id}  ${j.kind}  ${j.status}  started=${j.startedAt}${j.error.fold("")(e => s"  error=$e")}")
          .orDie
      }
    }

  private def printSchedules(schedules: List[ScheduleResponse]): UIO[Unit] =
    if (schedules.isEmpty) { Console.printLine("no schedules").orDie }
    else {
      ZIO.foreachDiscard(schedules) { s =>
        Console
          .printLine(
            s"#${s.id}  ${s.kind}  ${triggerSummary(s)}  enabled=${s.enabled}" +
              s.clubIdOption.fold("")(c => s"  club=$c")
          )
          .orDie
      }
    }

  private def printBlacklist(entries: List[BlacklistEntryResponse]): UIO[Unit] =
    if (entries.isEmpty) { Console.printLine("blacklist is empty").orDie }
    else {
      ZIO.foreachDiscard(entries) { e =>
        Console
          .printLine(
            s"${e.usernameOption.getOrElse(s"player#${e.playerId}")}  added=${e.addedAt}" +
              s"${e.expiresAt.fold("")(x => s"  expires=$x")}${e.reason.fold("")(r => s"  reason=$r")}"
          )
          .orDie
      }
    }
}
