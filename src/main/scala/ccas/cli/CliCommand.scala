package ccas.cli

import zio.cli.*

import ccas.analysis.apps.stats.{StatsApp, StatsReport}
import ccas.analysis.tables.RecruitmentAlias
import ccas.cli.serve.{Detach, HealthProbe}
import ccas.server.config.ServerEnvKeys
import ccas.server.jobs.{JobCaps, JobKind}
import ccas.server.jobs.JobOptions.RecruitmentOptions
import ccas.server.scheduler.{MisfirePolicy, ScheduleTrigger}

/** Parsed `ccas` subcommand. Each variant carries the resolved server URL plus its already-validated arguments, so
  * the dispatcher only translates these into HTTP calls; zio-cli does all parsing and validation.
  *
  * The global `--server` option is composed into every subcommand. zio-cli takes bare option names and renders the
  * leading dashes itself (`server` -> `--server`). Club targeting is by option, never positional — see
  * `docs/adr/0011-cli-locality-and-the-current-club-pointer.md`.
  *
  * Options go before arguments, e.g. `ccas blacklist add --club team-alpha alice bob`: zio-cli stops reading options at
  * the first argument, and [[CommandLine]] refuses a line with one after it.
  */
sealed trait CliCommand

object CliCommand {

  /** Built-in fallback server URL, used when neither `--server` nor config `api_url` is set. `Main` reads it to seed
    * the resolved default before parsing.
    */
  val DefaultServer = "http://127.0.0.1:8080"

  /** What `ccas` is, as its help gives it. */
  val Summary = "Chess Club Admin System"

  /** The words that print the version, which `Main` reads before zio-cli, as the first word only. */
  val VersionFlags: List[String] = List("-V", "--version")

  /** Subcommands that reach a running server as an HTTP client; each carries the resolved base URL. Local commands
    * (`Serve`, `Completion`) are handled in-process by `Main`, don't extend this, and never reach `Dispatcher`.
    */
  sealed trait ServerCommand extends CliCommand {
    def server: String
  }

  /** A server command that can follow a job, drawing its progress bars unless told not to. */
  sealed trait FollowingCommand extends ServerCommand {
    def noProgress: Boolean
  }

  // Local commands — handled in `Main`, no client HTTP, no `--server`.
  final case class Serve(detach: Boolean, readyTimeoutSeconds: Option[Int]) extends CliCommand
  final case class Stop(portOption: Option[Int])                            extends CliCommand
  final case class ServerStatus(portOption: Option[Int])                    extends CliCommand
  case object ServerList                                                    extends CliCommand
  final case class Completion(shell: String)                                extends CliCommand
  final case class Use(slugOption: Option[String], clear: Boolean)          extends CliCommand
  final case class ConfigGet(key: String)                                   extends CliCommand
  final case class ConfigSet(key: String, value: String)                    extends CliCommand
  final case class ConfigUnset(key: String)                                 extends CliCommand
  final case class ConfigList(showSecrets: Boolean)                         extends CliCommand
  case object ConfigPath                                                    extends CliCommand
  case object ConfigInit                                                    extends CliCommand

  // Server commands — dispatched as HTTP calls by `Dispatcher`. Club-targeting fields hold the *parsed* request (a
  // `ClubChoice` or `ClubsChoice` may name no club); `Dispatcher` resolves them against the config's `current_club`.
  // Options that belong together are grouped as they are parsed, so no command reads a wide tuple apart by position.

  /** A date window as typed, which the server reads. */
  final case class DateWindow(since: Option[String], until: Option[String])

  /** Whether to draw progress bars while following the job, and whether to follow it at all. */
  final case class Following(noProgress: Boolean, detach: Boolean)

  /** What a history crawl covers beyond the matches it has not seen. */
  final case class Crawl(full: Boolean, includeFinished: Boolean, refresh: Boolean, refreshMinHours: Option[Int])

  /** Which criteria a scouting run judges by, where it looks, and when it stops. A report reads some of these too. */
  final case class Scouting(
    criteriaNameOption: Option[String],
    target: Option[Int],
    cumulative: Boolean,
    lookbackHours: Option[Int],
    sourceClubs: List[String],
    timeLimitMinutes: Option[Int],
    explore: Option[Boolean]
  ) {

    /** Whether earlier invites count or are listed too, from a period either option gives. */
    def coversPeriod: Boolean = cumulative || lookbackHours.isDefined

    /** The options given that `--report` reads too, to pick what it covers. */
    def coverage: List[String] = optionsGiven(
      "--criteria"       -> criteriaNameOption.isDefined,
      "--cumulative"     -> cumulative,
      "--lookback-hours" -> lookbackHours.isDefined
    )

    /** The options given that mean nothing to `--report`. */
    def scoutingOnly: List[String] = optionsGiven(
      "--target"             -> target.isDefined,
      "--source-clubs"       -> sourceClubs.nonEmpty,
      "--time-limit-minutes" -> timeLimitMinutes.isDefined,
      "--explore"            -> explore.contains(true),
      "--no-explore"         -> explore.contains(false)
    )
  }

  /** The names of those options that were given. */
  private[cli] def optionsGiven(options: (String, Boolean)*): List[String] =
    options.toList.collect { case (name, true) => name }

  /** A schedule's trigger as typed: an interval, or a cron expression with its zone and misfire policy. */
  final case class Trigger(
    intervalHours: Option[Int],
    cron: Option[String],
    tz: Option[String],
    misfire: Option[String]
  )

  final case class Membership(server: String, clubs: ClubsChoice, window: DateWindow, following: Following)
      extends FollowingCommand {
    def noProgress: Boolean = following.noProgress
  }
  final case class History(server: String, clubs: ClubsChoice, crawl: Crawl, following: Following)
      extends FollowingCommand {
    def noProgress: Boolean = following.noProgress
  }
  final case class Recruit(
    server: String,
    club: ClubChoice,
    scouting: Scouting,
    stdout: Boolean,
    report: Boolean,
    runIdOption: Option[Int],
    noProgress: Boolean
  ) extends FollowingCommand
  final case class CriteriaList(server: String, club: ClubChoice) extends ServerCommand
  final case class CriteriaShow(server: String, club: ClubChoice, json: Boolean, nameOption: Option[String])
      extends ServerCommand
  final case class CriteriaSet(server: String, club: ClubChoice, fileOption: Option[String], nameOption: Option[String])
      extends ServerCommand
  final case class Stats(
    server: String,
    club: ClubChoice,
    window: DateWindow,
    minGames: Option[Int],
    limit: Option[Int],
    csv: Boolean,
    update: Boolean,
    noProgress: Boolean
  ) extends FollowingCommand
  final case class Jobs(server: String, limit: Option[Int])                 extends ServerCommand
  final case class Logs(server: String, jobId: String, noProgress: Boolean) extends FollowingCommand
  final case class Cancel(server: String, jobId: String)                    extends ServerCommand
  final case class BlacklistAdd(
    server: String,
    club: ClubChoice,
    usernames: List[String],
    reason: Option[String],
    months: Option[Int]
  ) extends ServerCommand
  final case class BlacklistList(server: String, club: ClubChoice)                     extends ServerCommand
  final case class BlacklistRemove(server: String, club: ClubChoice, username: String) extends ServerCommand
  final case class ScheduleList(server: String)                                        extends ServerCommand
  final case class ScheduleAdd(
    server: String,
    kind: String,
    trigger: Trigger,
    club: ClubChoice,
    params: Option[String]
  ) extends ServerCommand
  final case class ScheduleRemove(server: String, id: Long) extends ServerCommand
  final case class ClubsAdd(server: String, slugOption: Option[String], clubIdOption: Option[Long])
      extends ServerCommand
  final case class ClubsRemove(server: String, slugOption: Option[String], clubIdOption: Option[Long])
      extends ServerCommand
  final case class ClubsList(server: String) extends ServerCommand
  final case class ClubsShow(server: String, slugOption: Option[String], clubIdOption: Option[Long])
      extends ServerCommand

  final case class AdminClubData(
    server: String,
    clubs: List[String],
    clubIdOption: Option[Long],
    minAgeHours: Option[Int],
    following: Following
  ) extends FollowingCommand {
    def noProgress: Boolean = following.noProgress
  }
  final case class AdminMatchRef(server: String, forceSkipped: Boolean, upgradeRefs: Boolean, following: Following)
      extends FollowingCommand {
    def noProgress: Boolean = following.noProgress
  }
  final case class SettingsList(server: String)                            extends ServerCommand
  final case class SettingsSet(server: String, key: String, value: String) extends ServerCommand
  final case class SettingsUnset(server: String, key: String)              extends ServerCommand

  // --- Shared options ---

  // Parameterised by the resolved default (config `api_url`, else `DefaultServer`) so an absent `--server` falls back to
  // it — zio-cli then expresses the issue's resolution order natively: explicit `--server` > config > built-in default.
  private def serverOpt(default: String): Options[String] =
    Options.text("server").withDefault(default).withPseudoName(
      "url"
    ) ?? s"Base URL of the ccas server (default $default)"

  /** A switch and its `--no-` form, reduced to Option[Boolean]: `--no-x` wins, `--x` gives Some(true), and neither
    * gives None, for the server's default, which `default` names in the help of the switch that gives it.
    */
  private def switches(name: String, on: String, off: String, default: Boolean): Options[Option[Boolean]] = {
    def described(help: String, gives: Boolean): String =
      if (gives == default) { s"$help (the default)" }
      else { help }
    ((Options.boolean(name) ?? described(on, gives = true)) ++
      (Options.boolean(s"no-$name") ?? described(off, gives = false))).map {
      case (_, true) => Some(false)
      case (true, _) => Some(true)
      case _         => None
    }
  }

  private val exploreOpt: Options[Option[Boolean]] = switches(
    name = "explore",
    on = "Scout players from clubs beyond the listed source clubs",
    off = "Restrict scouting to the given source clubs only",
    default = RecruitmentOptions.DefaultExplore
  )

  // Opt out of live progress bars while following a job (plain log lines only). Bars otherwise render on an interactive
  // terminal; a non-TTY (piped/redirected) already suppresses them regardless of this flag.
  private val noProgressOpt: Options[Boolean] =
    Options.boolean("no-progress") ?? "Don't render progress bars while following the job (plain log lines only)"

  // Fire-and-forget: submit the job and return immediately without following it. Reattach later with `ccas logs <id>`.
  // Not offered on `recruit` (its result delivery / invite confirmation needs the follow) or `logs` (which IS the follow).
  private val detachOpt: Options[Boolean] =
    Options.boolean("detach") ??
      "Submit the job and return immediately without following it (reattach with 'ccas logs <job-id>')"

  private val followingOpt: Options[Following] = (noProgressOpt ++ detachOpt).as(Following.apply)

  // `Options.integer` and `Args.integer` yield a BigInt and a bare `.toInt` WRAPS, so `--limit 4294967297` would silently
  // become 1 — a different request, not a rejected one. Out-of-range values fail as usage errors instead.
  private def int32(label: String, n: BigInt): Either[HelpDoc, Int] =
    Either.cond(n.isValidInt, n.toInt, HelpDoc.p(s"$label must fit in a 32-bit integer (got $n)"))

  // The same for an id held as a `Long`.
  private def int64(label: String, n: BigInt): Either[HelpDoc, Long] =
    Either.cond(n.isValidLong, n.toLong, HelpDoc.p(s"$label must fit in a 64-bit integer (got $n)"))

  private def intOpt(name: String): Options[Option[Int]] =
    Options
      .integer(name)
      .withPseudoName("n")
      .mapOrFail(n => int32(s"--$name", n).left.map(ValidationError(ValidationErrorType.InvalidValue, _)))
      .optional

  // A value below `min` means nothing the operator could want (#548, #555). Refused while parsing even where the server
  // checks it too, as for recruit, whose interactive run would otherwise ask the operator to confirm criteria first.
  private def intOptAtLeast(name: String, min: Int): Options[Option[Int]] =
    intOpt(name).mapOrFail {
      case Some(n) if n < min =>
        Left(
          ValidationError(
            validationErrorType = ValidationErrorType.InvalidValue,
            error = HelpDoc.p(s"--$name must be at least $min (got $n)")
          )
        )
      case valueOption => Right(valueOption)
    }

  // Single-club target. Absent → Dispatcher falls back to the config's `current_club`.
  private val clubOpt: Options[Option[String]] =
    Options.text("club").withPseudoName("slug").optional ??
      "Club slug or page URL; falls back to the current club (set with 'ccas use-club')"

  // A blank slug is kept, a trailing one included (hence the -1), for `ClubResolver.slugs` to refuse: dropped
  // here, `--club ""` would read as no `--club` at all (#568).
  private def slugs(listOption: Option[String]): List[String] =
    listOption.fold(List.empty[String])(_.split(",", -1).toList.map(_.trim))

  // Multi-club target: comma-separated slugs. Absent (and without --all) → Dispatcher falls back to `current_club`.
  private val clubsOpt: Options[List[String]] =
    (Options.text("club").withPseudoName("slugs").optional ??
      "Comma-separated club slugs or page URLs; falls back to the current club (set with 'ccas use-club')").map(slugs)

  private val allOpt: Options[Boolean] =
    Options.boolean("all") ?? "Run for every managed club instead of the current one (not with --club or --club-id)"

  // Names the club a slug can't: a former name several clubs have held and nobody holds now, which the server refuses
  // to guess at. It names the club outright, so it replaces `--club` rather than joining it.
  private val clubIdOpt: Options[Option[Long]] =
    Options
      .integer("club-id")
      .withPseudoName("id")
      .mapOrFail { n =>
        if (n.isValidLong && n > 0) { Right(n.toLong) }
        else {
          Left(
            ValidationError(
              validationErrorType = ValidationErrorType.InvalidValue,
              error = HelpDoc.p(s"--club-id must be a positive club id (got $n)")
            )
          )
        }
      }
      .optional ?? "Chess.com club id to target instead of a name (settles a name several clubs have held)"

  private val clubChoiceOpt: Options[ClubChoice] = (clubOpt ++ clubIdOpt).as(ClubChoice.apply)

  private val clubsChoiceOpt: Options[ClubsChoice] = (clubsOpt ++ clubIdOpt ++ allOpt).as(ClubsChoice.apply)

  // --- Leaf commands (each typed Command[CliCommand] so subcommands share a uniform type) ---

  // NOTE: `Detach.reconstruct`/`fallbackCommand` rebuild the detached child as `... ccas.cli.Main server up`, so
  // renaming this subcommand requires updating them in lockstep or detached launch breaks.
  // The readiness deadline is meaningless without a `--detach` to wait, so the pair is rejected here rather than
  // silently dropped — the same stance `--all` with `--club` takes, and it keeps `Main` free of parse rules.
  private val serverUpOptions: Options[(Boolean, Option[Int])] =
    ((Options.boolean("detach").alias("d") ??
      "Run the server as a detached background process (writes a pid file; stop with 'ccas server down')") ++
      (intOpt("ready-timeout-seconds") ??
        (s"Seconds --detach waits for readiness (default ${Detach.DefaultReadyDeadline.toSeconds}; overrides " +
          "ready_timeout_seconds in the CLI config file)")))
      .mapOrFail {
        case (false, Some(_)) =>
          Left(
            ValidationError(
              validationErrorType = ValidationErrorType.InvalidValue,
              error = HelpDoc.p("--ready-timeout-seconds applies only to a detached server; add --detach")
            )
          )
        case parsed => Right(parsed)
      }

  private val serverUp: Command[CliCommand] =
    Command("up", serverUpOptions)
      .withHelp("Run the ccas backend HTTP server (foreground by default; --detach/-d to background it)")
      .map { case (detach, readyTimeout) => Serve(detach, readyTimeout) }

  /** Reaches a server other than the one this shell's SERVER_PORT picks, so it is held to the same range. Like
    * `intOpt`, it rejects a value past `Int` rather than letting `.toInt` wrap it onto some other port.
    */
  private val portOpt: Options[Option[Int]] =
    Options
      .integer("port")
      .withPseudoName("port")
      .mapOrFail { n =>
        if (n.isValidInt && HealthProbe.isPort(n.toInt)) { Right(n.toInt) }
        else {
          Left(
            ValidationError(
              validationErrorType = ValidationErrorType.InvalidValue,
              error = HelpDoc.p(s"--port must be a port from 1 to 65535 (got $n)")
            )
          )
        }
      }
      .optional ?? "Port of the server to act on, instead of this shell's (SERVER_PORT, from the environment or ccas.env)"

  private val serverDown: Command[CliCommand] =
    Command("down", portOpt)
      .withHelp("Stop a detached ccas server (reads the pid file and sends SIGTERM)")
      .map(Stop.apply)

  private val serverStatus: Command[CliCommand] =
    Command("status", portOpt)
      .withHelp("Report whether the local ccas server is running and ready")
      .map(ServerStatus.apply)

  private val serverList: Command[CliCommand] =
    Command("list")
      .withHelp("List the detached ccas servers on this machine, and a foreground one on this shell's port")
      .map(_ => ServerList)

  private val serverGroup: Command[CliCommand] =
    Command("server")
      .withHelp("Run and manage the ccas backend HTTP server")
      .subcommands(serverUp, serverDown, serverStatus, serverList)

  // The slug is optional so a bare `ccas use-club` PRINTS the current club rather than erroring — the only read path
  // for an otherwise write-only value. `--clear` drops it; passing both is rejected as conflicting intent.
  private val useClub: Command[CliCommand] =
    Command(
      name = "use-club",
      options = Options.boolean("clear") ?? "Clear the current club instead of setting one",
      args = (Args.text("slug") ?? "Club slug or page URL to set as the current club; omit to print the current one")
        .atMost(1)
        .map(_.headOption)
    ).withHelp("Show, set, or clear the current club used by commands that omit --club")
      .map { case (clear, slugOption) => Use(slugOption, clear) }

  private def membership(default: String): Command[CliCommand] =
    Command(
      name = "membership",
      options = serverOpt(default) ++
        ((Options.text("since").withPseudoName("date").optional ??
          "Report who joined, left or changed from this date on, instead of since the last report (ISO-8601 date or instant)") ++
          (Options.text("until").withPseudoName("date").optional ??
            "End of the date window (default now; requires --since)")).as(DateWindow.apply) ++
        clubsChoiceOpt ++ followingOpt
    )
      .withHelp(
        "Submit a job that syncs the club's members and reports what changed (current club, --club a,b, or --all " +
          "managed clubs)"
      )
      .map { case (server, window, clubs, following) => Membership(server, clubs, window, following) }

  private def history(default: String): Command[CliCommand] =
    Command(
      name = "history",
      options = serverOpt(default) ++
        ((Options.boolean("full") ?? "Clear member-query history and re-crawl all members") ++
          (Options.boolean("include-finished") ?? "Re-queue recently finished matches for refresh") ++
          (Options.boolean("refresh") ?? "Refresh already-stored matches, not just newly seen ones") ++
          (intOptAtLeast("refresh-min-hours", 0) ??
            "Refresh as --refresh does, but skip a match seen within the last N hours")).as(Crawl.apply) ++
        clubsChoiceOpt ++ followingOpt
    ).withHelp("Submit a match-history crawl job (current club, --club a,b, or --all managed clubs)")
      .map { case (server, crawl, clubs, following) => History(server, clubs, crawl, following) }

  private val sourceClubsOpt: Options[List[String]] =
    (Options.text("source-clubs").withPseudoName("slugs").optional ??
      "Comma-separated club slugs or page URLs to scout for candidates").map(slugs)

  private def recruit(default: String): Command[CliCommand] =
    Command(
      name = "recruit",
      options = serverOpt(default) ++
        ((Options.text("criteria").withPseudoName("name").optional ??
          (s"Which of the club's named criteria to use (default: \"${RecruitmentAlias.Default}\"; with --report, " +
            "any)")) ++
          (intOptAtLeast("target", 1) ?? s"Stop once N candidates have been found (at most ${JobCaps.MaxTarget})") ++
          (Options.boolean("cumulative") ??
            ("Count everyone invited by runs started today (UTC), under any criteria, towards the target, and list " +
              "them with the new invites; with --report, list them after the latest run's report")) ++
          (intOptAtLeast("lookback-hours", 1) ??
            ("Count or list earlier invites as --cumulative does, but from runs started in the last N hours " +
              s"(at most ${JobCaps.MaxLookbackHours})")) ++
          sourceClubsOpt ++
          (intOptAtLeast("time-limit-minutes", 1) ??
            s"Stop scouting after roughly N minutes (at most, and by default, ${JobCaps.MaxTimeLimitMinutes})") ++
          // Not `as`, which takes six values at most.
          exploreOpt).map(Scouting.apply.tupled) ++ clubChoiceOpt ++
        (Options.boolean("stdout") ??
          ("Print invited usernames (bare, newline-separated) to stdout for piping to a clipboard tool " +
            "(e.g. wl-copy); logs go to stderr. Auto-confirms invites")) ++
        (Options.boolean("report") ??
          ("Show a past run's criteria, counts, rejections, sources and invited usernames instead of scouting " +
            "(the club's latest run, or the run id given as an argument); takes --criteria, --cumulative and " +
            "--lookback-hours, but no other scouting option")) ++
        noProgressOpt,
      args = (Args.integer("run-id") ?? "With --report, the run id to show (default: the club's latest run)")
        .mapOrFail(int32("run-id", _))
        .atMost(1)
        .map(_.headOption)
    ).withHelp(
      "Submit a recruitment scouting job for a club, or show a past run's report with --report (interactive runs " +
        "confirm the criteria first, and invites before marking them)"
    )
      // Options and the optional `[run-id]` arg combine as (optionsTuple, argValue), so destructure the two levels.
      .map { case ((server, scouting, club, stdout, report, noProgress), runIdOption) =>
        Recruit(
          server = server,
          club = club,
          scouting = scouting,
          stdout = stdout,
          report = report,
          runIdOption = runIdOption,
          noProgress = noProgress
        )
      }

  private val criteriaNameArg: Args[Option[String]] =
    (Args.text("name") ??
      s"Which of the club's named criteria (default: \"${RecruitmentAlias.Default}\")").atMost(1).map(_.headOption)

  private def criteriaShow(default: String): Command[CliCommand] =
    Command(
      name = "show",
      options = serverOpt(default) ++ clubChoiceOpt ++
        (Options.boolean("json") ?? "Print the criteria as JSON, a file 'recruitment-criteria set --file' reads"),
      args = criteriaNameArg
    ).withHelp("Show a club's recruitment criteria, one setting per line")
      .map { case ((server, club, json), nameOption) => CriteriaShow(server, club, json, nameOption) }

  private def criteriaSet(default: String): Command[CliCommand] =
    Command(
      name = "set",
      options = serverOpt(default) ++ clubChoiceOpt ++
        (Options.text("file").withPseudoName(
          "path"
        ).optional ?? "Read the criteria from a JSON file, as 'show --json' prints, not prompts"),
      args = criteriaNameArg
    ).withHelp("Set a club's recruitment criteria, asking for each setting; a save makes a new version")
      .map { case ((server, club, fileOption), nameOption) => CriteriaSet(server, club, fileOption, nameOption) }

  private def criteriaList(default: String): Command[CliCommand] =
    Command("list", serverOpt(default) ++ clubChoiceOpt)
      .withHelp("List a club's named recruitment criteria, each with its version")
      .map { case (server, club) => CriteriaList(server, club) }

  private def recruitmentCriteria(default: String): Command[CliCommand] =
    Command("recruitment-criteria")
      .withHelp("Show, set and list the named criteria a club's recruit runs judge players by")
      .subcommands(criteriaShow(default), criteriaSet(default), criteriaList(default))

  private def stats(default: String): Command[CliCommand] =
    Command(
      name = "stats",
      options = serverOpt(default) ++
        ((Options.text("since").withPseudoName("date").optional ??
          "Start of the date window (ISO-8601 date or instant)") ++
          (Options.text("until").withPseudoName("date").optional ??
            s"End of the date window, itself excluded; at least ${StatsApp.SettleHours} hours ago (requires --since)"))
          .as(DateWindow.apply) ++
        (intOptAtLeast("min-games", 0) ??
          (s"Leave out players with fewer games (default ${StatsReport.DefaultMinGamesPeriod} for a date window, " +
            s"else ${StatsReport.DefaultMinGamesAllTime})")) ++
        (intOptAtLeast("limit", 1) ??
          s"Show only the first N players (default ${StatsReport.DefaultLimit}; with --csv, all)") ++
        (Options.boolean("csv") ?? "Print CSV instead of a table") ++
        (Options.boolean("update") ??
          ("Have History read the club's matches first, unless it already covers the date window; Ctrl-C cancels the " +
            "job, unless it was already running")) ++
        noProgressOpt ++ clubChoiceOpt
    ).withHelp(
      "Show each player's results in the club's daily matches, all-time or for the games that ended in a date window, " +
        "best first"
    )
      .map { case (server, window, minGames, limit, csv, update, noProgress, club) =>
        Stats(
          server = server,
          club = club,
          window = window,
          minGames = minGames,
          limit = limit,
          csv = csv,
          update = update,
          noProgress = noProgress
        )
      }

  private def jobs(default: String): Command[CliCommand] =
    Command(
      "jobs",
      serverOpt(default) ++ (intOptAtLeast("limit", 1) ??
        s"List only the N most recent jobs (at most, and by default, ${JobCaps.RecentJobsListed})")
    )
      .withHelp("List recent jobs and their status")
      .map { case (server, limit) => Jobs(server, limit) }

  private def logs(default: String): Command[CliCommand] =
    Command("logs", serverOpt(default) ++ noProgressOpt, Args.text("job-id") ?? "Job run id to poll")
      .withHelp("Poll a job's status and logs until it finishes")
      .map { case ((server, noProgress), jobId) => Logs(server, jobId, noProgress) }

  private def cancel(default: String): Command[CliCommand] =
    Command("cancel", serverOpt(default), Args.text("job-id") ?? "Job run id to cancel")
      .withHelp("Request cancellation of a running job (the job stops as soon as it reaches an interruptible point)")
      .map { case (server, jobId) => Cancel(server, jobId) }

  private def blacklistAdd(default: String): Command[CliCommand] =
    Command(
      name = "add",
      options = serverOpt(default) ++
        (Options.text("reason").optional ?? "Reason recorded with the blacklist entry") ++
        (intOptAtLeast("months", 1) ?? "Auto-expire the entry after N months") ++ clubChoiceOpt,
      args = Args.text("username").repeat1 ?? "Username(s) or profile URL(s) to blacklist"
    ).withHelp("Blacklist one or more usernames for a club")
      .map { case ((server, reason, months, club), usernames) =>
        BlacklistAdd(server = server, club = club, usernames = usernames, reason = reason, months = months)
      }

  private def blacklistList(default: String): Command[CliCommand] =
    Command("list", serverOpt(default) ++ clubChoiceOpt)
      .withHelp("List a club's blacklist entries")
      .map { case (server, club) => BlacklistList(server, club) }

  private def blacklistRemove(default: String): Command[CliCommand] =
    Command(
      name = "remove",
      options = serverOpt(default) ++ clubChoiceOpt,
      args = Args.text("username") ?? "Username or profile URL to remove"
    ).withHelp("Remove a username from a club's blacklist")
      .map { case ((server, club), username) => BlacklistRemove(server, club, username) }

  private def blacklist(default: String): Command[CliCommand] =
    Command("blacklist")
      .withHelp("Manage a club's recruitment blacklist")
      .subcommands(blacklistAdd(default), blacklistList(default), blacklistRemove(default))

  private def scheduleList(default: String): Command[CliCommand] =
    Command("list", serverOpt(default))
      .withHelp("List scheduled jobs")
      .map(ScheduleList.apply)

  // Each policy as the server reads it, the one it takes when given none marked.
  private val misfirePolicies: String =
    MisfirePolicy.values
      .map { policy =>
        if (policy == MisfirePolicy.Default) { s"${policy.wireName} (default)" }
        else { policy.wireName }
      }
      .mkString(" or ")

  private def scheduleAdd(default: String): Command[CliCommand] =
    Command(
      name = "add",
      options = serverOpt(default) ++
        (Options.text("kind").withPseudoName("kind") ?? s"Job kind: ${JobKind.values.mkString(", ")}") ++
        ((intOpt("interval-hours") ?? "Interval trigger: run the job every N hours") ++
          (Options.text("cron").withPseudoName("expr").optional ??
            "Cron trigger: 5-field expression, e.g. '0 9 * * MON'") ++
          (Options.text("tz").withPseudoName("zone").optional ??
            s"Cron timezone (IANA, e.g. Europe/London; default ${ScheduleTrigger.DefaultZone})") ++
          (Options.text("misfire").withPseudoName("policy").optional ?? s"Cron misfire policy: $misfirePolicies"))
          .as(Trigger.apply) ++
        ((Options.text("club").withPseudoName("slug").optional ??
          "Slug or page URL of the club the job targets (when the kind needs one)") ++ clubIdOpt).as(
          ClubChoice.apply
        ) ++
        (Options.text("params").withPseudoName("json").optional ??
          "Options as JSON, e.g. '{\"refresh\":true}' (History)")
    ).withHelp("Create a scheduled job (interval via --interval-hours, or wall-clock via --cron)")
      .map { case (server, kind, trigger, club, params) =>
        ScheduleAdd(server = server, kind = kind, trigger = trigger, club = club, params = params)
      }

  private def scheduleRemove(default: String): Command[CliCommand] =
    Command("remove", serverOpt(default), Args.integer("id").mapOrFail(int64("id", _)) ?? "Schedule id to delete")
      .withHelp("Delete a scheduled job by id")
      .map { case (server, id) =>
        ScheduleRemove(server, id)
      }

  private def schedule(default: String): Command[CliCommand] =
    Command("schedule")
      .withHelp("Manage scheduled jobs")
      .subcommands(scheduleList(default), scheduleAdd(default), scheduleRemove(default))

  // `club add`/`remove`/`show` are about the club itself, so it is the direct operand — a positional slug (like
  // `git remote add <name>`) or `--club-id` in its place, not the `--club` context option the operation commands use.
  // The slug is optional so the id can stand alone; `ClubResolver.operand` refuses neither and both.
  private def clubsAdd(default: String): Command[CliCommand] =
    Command(
      name = "add",
      options = serverOpt(default) ++ clubIdOpt,
      args = (Args.text("slug") ?? "Club slug or page URL to start managing").atMost(1).map(_.headOption)
    ).withHelp("Manage a club, asking first when run on a terminal")
      .map { case ((server, clubIdOption), slugOption) => ClubsAdd(server, slugOption, clubIdOption) }

  private def clubsRemove(default: String): Command[CliCommand] =
    Command(
      name = "remove",
      options = serverOpt(default) ++ clubIdOpt,
      args = (Args.text("slug") ?? "Club slug or page URL to stop managing").atMost(1).map(_.headOption)
    ).withHelp("Remove a club from the ones you manage")
      .map { case ((server, clubIdOption), slugOption) => ClubsRemove(server, slugOption, clubIdOption) }

  private def clubsList(default: String): Command[CliCommand] =
    Command("list", serverOpt(default))
      .withHelp("List the clubs you manage with CCAS")
      .map(ClubsList.apply)

  private def clubsShow(default: String): Command[CliCommand] =
    Command(
      name = "show",
      options = serverOpt(default) ++ clubIdOpt,
      args = (Args.text("slug") ?? "Club slug or page URL to look up").atMost(1).map(_.headOption)
    ).withHelp("Show which club a name or id reaches, without acting on it")
      .map { case ((server, clubIdOption), slugOption) => ClubsShow(server, slugOption, clubIdOption) }

  // The group help names `use-club` because the two are easy to confuse and live on opposite sides of the tree: this
  // group edits the server-side managed set, while `use-club` is a local pointer at which of them commands target.
  private def clubs(default: String): Command[CliCommand] =
    Command("club")
      .withHelp("Manage the set of clubs you run CCAS for (pick the one commands target with 'ccas use-club')")
      .subcommands(clubsAdd(default), clubsRemove(default), clubsList(default), clubsShow(default))

  // Not `clubsOpt`: left out, this one means every known club, never the current one.
  private val knownClubsOpt: Options[List[String]] =
    (Options.text("club").withPseudoName("slugs").optional ??
      "Comma-separated club slugs or page URLs to refresh (default: every known club)").map(slugs)

  private def adminClubData(default: String): Command[CliCommand] =
    Command(
      name = "club-data",
      options = serverOpt(default) ++ knownClubsOpt ++ clubIdOpt ++
        (intOptAtLeast("min-age-hours", 0) ?? "Skip clubs refreshed within the last N hours") ++
        followingOpt
    ).withHelp("Submit a job that refreshes the profile and admins of every known club, or of those named")
      .map { case (server, clubs, clubIdOption, minAgeHours, following) =>
        AdminClubData(
          server = server,
          clubs = clubs,
          clubIdOption = clubIdOption,
          minAgeHours = minAgeHours,
          following = following
        )
      }

  private def adminMatchRef(default: String): Command[CliCommand] =
    Command(
      name = "match-ref",
      options = serverOpt(default) ++
        (Options.boolean("force-skipped") ?? "Also retry the clubs and players earlier runs found nothing for") ++
        (Options.boolean("upgrade-refs") ??
          "Also look for a match, or a smaller tournament, for players with only a tournament") ++
        followingOpt
    ).withHelp("Submit a job that finds each club and player a match or tournament to trace a rename by")
      .map { case (server, forceSkipped, upgradeRefs, following) =>
        AdminMatchRef(server = server, forceSkipped = forceSkipped, upgradeRefs = upgradeRefs, following = following)
      }

  private def admin(default: String): Command[CliCommand] =
    Command("admin")
      .withHelp("Run the jobs that keep the server's club and player data current, which it also runs on a schedule")
      .subcommands(adminClubData(default), adminMatchRef(default))

  private def settingsList(default: String): Command[CliCommand] =
    Command("list", serverOpt(default))
      .withHelp("List every setting with its value and default, and any stored row no setting reads")
      .map(SettingsList.apply)

  private def settingsSet(default: String): Command[CliCommand] =
    Command("set", serverOpt(default), (Args.text("key") ?? "Setting to change") ++ (Args.text("value") ?? "Its value"))
      .withHelp("Change a setting; an unknown setting, or a value it doesn't take, is refused and nothing is stored")
      .map { case (server, (key, value)) => SettingsSet(server, key, value) }

  private def settingsUnset(default: String): Command[CliCommand] =
    Command("unset", serverOpt(default), Args.text("key") ?? "Setting, or a stored row's key, to remove")
      .withHelp("Remove a setting's stored value, so it reads its default again")
      .map { case (server, key) => SettingsUnset(server, key) }

  private def settings(default: String): Command[CliCommand] =
    Command("settings")
      .withHelp("Show and change the settings the server keeps in its database, shared by every client")
      .subcommands(settingsList(default), settingsSet(default), settingsUnset(default))

  private val completion: Command[CliCommand] =
    Command("completion", Args.text("shell") ?? s"Shell to emit completions for: ${CompletionShell.names}")
      .withHelp(s"Emit a shell completion script (${CompletionShell.names})")
      .map(Completion.apply)

  // `ccas config` — local management of the server-bootstrap env file (ccas.env). No `--server`: it edits a local file,
  // not a running server. Named `configCmd` because `config` is already the zio-cli `CliConfig` val below.
  private val showSecretsOpt: Options[Boolean] =
    Options.boolean(
      "show-secrets"
    ) ?? s"Reveal secret values (${ServerEnvKeys.secretNames.mkString(", ")}) instead of ****"

  private val configGet: Command[CliCommand] =
    Command("get", Args.text("key") ?? "Env var name to read")
      .withHelp("Print one value from the server config file (ccas.env)")
      .map(ConfigGet.apply)

  private val configSet: Command[CliCommand] =
    Command("set", (Args.text("key") ?? "Env var name to set") ++ (Args.text("value") ?? "Value to store"))
      .withHelp("Set a value in the server config file (written 0600); warns on an unknown key")
      .map { case (key, value) => ConfigSet(key, value) }

  private val configUnset: Command[CliCommand] =
    Command("unset", Args.text("key") ?? "Env var name to remove")
      .withHelp("Remove a value from the server config file")
      .map(ConfigUnset.apply)

  private val configList: Command[CliCommand] =
    Command("list", showSecretsOpt)
      .withHelp(
        "List each setting's value and default. (env) marks a value from this shell's environment, which beats " +
          "ccas.env; a server started elsewhere may not have it"
      )
      .map(ConfigList.apply)

  private val configPath: Command[CliCommand] =
    Command("path")
      .withHelp("Print the server config file path")
      .map(_ => ConfigPath)

  private val configInit: Command[CliCommand] =
    Command("init")
      .withHelp("Interactive wizard to create the server config file (ccas.env)")
      .map(_ => ConfigInit)

  private val configCmd: Command[CliCommand] =
    Command("config")
      .withHelp("Manage the local server-bootstrap config file (ccas.env)")
      .subcommands(configGet, configSet, configUnset, configList, configPath, configInit)

  /** zio-cli config for the `ccas` command tree. `finalCheckBuiltIn = false` works around a zio-cli 0.8.1 bug: with
    * the default `true`, `ccas <sub> --help` renders the FIRST subcommand's help (`server`) instead of the named one.
    * `Command.Subcommands.parse` feeds the child `OrElse` a `finalCheckBuiltIn = true` config, so
    * `Command.Single.parse`'s `exhaustiveSearch` claims the `--help` token for the first alternative regardless of the
    * command name, short-circuiting the `OrElse`. Disabling it routes `--help` to the correct subcommand (and to the
    * parent for `ccas <parent> --help`). `Main` and the parser tests both use this so behaviour matches.
    *
    * `caseSensitive = true` because zio-cli otherwise reads `--Club x` as `--club` and then loses its value.
    */
  val config: CliConfig = CliConfig.default.copy(finalCheckBuiltIn = false, caseSensitive = true)

  /** Build the `ccas` command tree with `defaultServer` as the `--server` default — `Main` resolves it from config
    * `api_url` (else [[DefaultServer]]) before parsing, so an absent `--server` inherits it.
    */
  def command(defaultServer: String): Command[CliCommand] =
    Command("ccas").withHelp(Summary).subcommands(
      serverGroup,
      useClub,
      membership(defaultServer),
      history(defaultServer),
      recruit(defaultServer),
      recruitmentCriteria(defaultServer),
      stats(defaultServer),
      jobs(defaultServer),
      logs(defaultServer),
      cancel(defaultServer),
      blacklist(defaultServer),
      schedule(defaultServer),
      clubs(defaultServer),
      admin(defaultServer),
      settings(defaultServer),
      configCmd,
      completion
    )
}
