package ccas.cli

import zio.{Console, NonEmptyChunk, Task, UIO, ZIO}

import ccas.analysis.apps.{ClubQuery, NamedClub}
import ccas.analysis.apps.stats.{StatsAnswer, StatsCoverage, StatsReport, StatsTable}
import ccas.api.misc.subtypes.{ClubMatchId, ClubSlug}
import ccas.server.jobs.JobOptions.HistoryOptions
import ccas.server.routes.{ClubResult, StatsRoutes}
import ccas.server.routes.JobRoutes.{ClubJobResult, HistoryRequest}
import ccas.utils.displayUtc

/** `ccas stats`: a club's figures from the match history stored, with a warning on stderr of whatever they may leave
  * out. `--update` has History read the club's matches first.
  */
private[cli] object StatsCommand {

  /** A warning names this many matches, then counts the rest. */
  private val MatchesNamed = 5

  /** `interactive` is whether a terminal shows both the job's log and the figures, so that neither spoils the other. */
  def run(
    wiring: CliWiring,
    api: CcasApiClient,
    follower: JobFollower,
    currentClubOption: Option[String],
    stats: CliCommand.Stats,
    interactive: Boolean
  ): Task[Int] =
    for {
      target <- ClubResolver.single(stats.club, currentClubOption)
      (club, stored) <- Dispatcher.actOnClub(wiring, currentClubOption, target) { chosen =>
        api.getJson[ClubResult[StatsAnswer]](path(stats, chosen.query))
      }
      answerOption <-
        if (stats.update) { update(api, follower, stats, club, stored, logsToStderr = stats.csv || !interactive) }
        else { ZIO.some(stored) }
      code <- answerOption match {
        case Some(answer) => print(stats, club, answer).as(0)
        case None =>
          Console
            .printLineError("no figures shown, as History did not complete; leave out --update for those stored")
            .orDie
            .as(1)
      }
    } yield code

  private def path(stats: CliCommand.Stats, query: ClubQuery): String =
    StatsRoutes.path(query, stats.window.since, stats.window.until)

  // --- Updating ---

  /** The figures once History has caught up, or none if its job didn't complete. A job already in progress is waited for
    * first. All-time has no end to be covered up to, so it always takes a run, and one in progress will do.
    */
  private def update(
    api: CcasApiClient,
    follower: JobFollower,
    stats: CliCommand.Stats,
    club: NamedClub,
    stored: StatsAnswer,
    logsToStderr: Boolean
  ): Task[Option[StatsAnswer]] = {
    val byId    = ClubQuery.ById(club.clubId)
    val allTime = stored.coverage.windowEndOption.isEmpty

    def ask: Task[StatsAnswer] =
      Dispatcher.clubAnswer(api.getJson[ClubResult[StatsAnswer]](path(stats, byId)))

    // The server refuses ours if another is running. One that started since the figures were read is waited for instead,
    // but not the one just followed: its log was lost, so following it again could go on for ever.
    def runHistory(followedOption: Option[String]): Task[Option[StatsAnswer]] =
      for {
        submitted <- api.postJson[HistoryRequest, List[ClubJobResult]](
          path = "/api/jobs/history",
          body = HistoryRequest(NonEmptyChunk.single(byId), HistoryOptions.Default)
        )
        refusedOption <- ZIO.when(submitted.forall(_.jobIdOption.isEmpty))(ask)
        answerOption <- refusedOption
          .flatMap(_.coverage.runningJobIdOption)
          .filterNot(followedOption.contains)
          .fold(follower.handleBatch(submitted, logsToStderr).flatMap(code => ZIO.when(code == 0)(ask)))(waitFor)
      } yield answerOption

    // A completed run will do unless it started too soon for the period: if it could not read a match, ours would hardly
    // do so a moment later. One that failed may still have read all that the period was missing.
    def waitFor(jobId: String): Task[Option[StatsAnswer]] =
      for {
        _    <- Console.printLineError(s"History is already running; following $jobId, which Ctrl-C leaves running")
        code <- follower.watchJob(jobId, logsToStderr)
        caughtUpOption <- ZIO.when(!allTime || code == 0)(ask).map(_.filter { answer =>
          if (code == 0) { answer.coverage.reachesEnd }
          else { answer.coverage.covered }
        })
        answerOption <-
          if (caughtUpOption.isDefined) { ZIO.succeed(caughtUpOption) }
          else { runHistory(followedOption = Some(jobId)) }
      } yield answerOption

    if (!allTime && stored.coverage.covered) { ZIO.some(stored) }
    else { stored.coverage.runningJobIdOption.fold(runHistory(followedOption = None))(waitFor) }
  }

  // --- Printing ---

  /** `--csv` prints nothing else to stdout, so it can be redirected or piped as it is. The server refuses one of
    * `since` and `until` without the other, so either says which kind of stats these are.
    */
  private def print(stats: CliCommand.Stats, club: NamedClub, answer: StatsAnswer): UIO[Unit] = {
    val limit = stats.limit.orElse(Option.when(!stats.csv)(StatsReport.DefaultLimit))
    val (span, table) = stats.window.since.zip(stats.window.until) match {
      case Some((since, until)) =>
        (s"$since to $until", StatsReport.period(answer.contributions, stats.minGames, limit))
      case None =>
        (allTimeSpan(answer.coverage), StatsReport.allTime(answer.contributions, stats.minGames, limit))
    }
    val figures =
      if (stats.csv) { Console.print(table.csv).orDie }
      else {
        ZIO.foreachDiscard(table.lines(s"${ClubSlug.unwrap(club.slug)}, $span"))(line => Console.printLine(line).orDie)
      }
    // The time is in the table's title, which CSV has none of.
    val note = answer.coverage.completeToOption.flatMap { completeTo =>
      Option.when(stats.csv && answer.coverage.windowEndOption.isEmpty)(
        s"note: these figures are complete to ${completeTo.displayUtc}"
      )
    }
    figures *> ZIO.foreachDiscard(note ++ warnings(answer, updated = stats.update).map(line => s"warning: $line")) {
      line => Console.printLineError(line).orDie
    }
  }

  private def allTimeSpan(coverage: StatsCoverage): String =
    coverage.completeToOption.fold("all time")(completeTo => s"all time, complete to ${completeTo.displayUtc}")

  /** What the figures may leave out or misplace, a line for each reason. Once `updated`, none suggests `--update`. */
  private def warnings(answer: StatsAnswer, updated: Boolean): List[String] = {
    val coverage = answer.coverage
    val remedy =
      if (updated) { "The next History run tries again." }
      else if (coverage.runningJobIdOption.isDefined) { "History is running now; add --update to wait for it." }
      else { "Add --update to run it first." }
    val behind = Option.when(!coverage.reachesEnd) {
      val lastRun = coverage.lastRunStartedAtOption
        .zip(coverage.completeToOption)
        .fold("History has never completed a run for this club.") { (startedAt, completeTo) =>
          s"History last completed a run started ${startedAt.displayUtc}, which covers games up to " +
            s"${completeTo.displayUtc}."
        }
      s"these figures may be incomplete. $lastRun $remedy"
    }
    val unread = Option.when(coverage.unreadMatches.nonEmpty) {
      s"these figures may leave out the latest games of ${StatsTable.counted(coverage.unreadMatches.size, "match", "matches")} " +
        s"History has still to read: ${named(coverage.unreadMatches)}. $remedy"
    }
    val undated = Option.when(coverage.undatedMatches.nonEmpty) {
      s"these figures may count games of ${StatsTable.counted(coverage.undatedMatches.size, "match", "matches")} in the " +
        s"wrong period, as History has no end date for them: ${named(coverage.undatedMatches)}. $remedy"
    }
    val unidentified = Option.when(answer.unidentifiedBoards.nonEmpty) {
      s"these figures leave out ${StatsTable.counted(answer.unidentifiedBoards.size, "board", "boards")} whose player we can't " +
        s"identify, in: ${named(answer.unidentifiedBoards.distinct)}. Each 'ccas history' run tries to."
    }
    List(behind, unread, undated, unidentified).flatten
  }

  private def named(matches: List[ClubMatchId]): String = {
    val more = matches.size - MatchesNamed
    matches.take(MatchesNamed).mkString(", ") +
      (if (more > 0) { s" and $more more" }
       else { "" })
  }
}
