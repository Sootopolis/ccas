package ccas.server.jobs

import java.io.IOException
import java.nio.file.{Files, NoSuchFileException, Path}
import java.sql.SQLException
import java.time.Instant
import java.time.temporal.ChronoUnit

import zio.*
import zio.json.EncoderOps
import zio.stream.{SubscriptionRef, ZStream}

import ccas.analysis.tables.{AppSetting, Club, RunTrigger}
import ccas.analysis.tables.subtypes.JobRunId
import ccas.api.misc.subtypes.{ClubId, ClubSlug}
import ccas.utils.{AppDir, BarSnapshot, JobLogSink, ProgressDisplay, ProgressSnapshot}
import ccas.utils.client.{ChessComClient, ChessComUnavailableException}
import ccas.utils.config.Settings
import ccas.utils.errors.{safeMessage, ConflictException}
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.withTransaction

/** Why a job's logs might not stream, so the route can tell an unknown job from one whose log has aged out instead of
  * answering both with an empty success (#244).
  */
enum JobLogs {
  case NoSuchJob
  case Expired
  case Streaming(lines: ZStream[Any, Throwable, String])
}

/** Asynchronous job executor that runs analysis tasks as forked fibers.
  *
  * Each submitted job is tracked in the `job_run` database table with a ULID identifier. Only one job of a given kind
  * (optionally scoped to a club) may run at a time; duplicate submissions are rejected with a [[ccas.utils.errors.ConflictException]].
  */
trait JobRunner {

  /** Fork a new job and return its ID. Fails with [[ccas.utils.errors.ConflictException]] if a matching job is already running.
    *
    * The effect receives the job run ID so that analysis apps can link their own run records back to the server-level
    * job.
    */
  def submit(
    kind: JobKind,
    clubIdOption: Option[ClubId],
    params: Option[String],
    trigger: RunTrigger,
    effect: JobEffect
  ): RIO[PostgresClient, JobRunId]

  /** Look up a job by ID, returning `None` if no such job exists. */
  def status(id: JobRunId): RIO[PostgresClient, Option[JobRun]]

  /** Request cancellation of a running job: its work is interrupted, and the job records `Cancelled` unless the work
    * had already ended, whose outcome then stands. Returns `true` if the job is running in THIS process, `false`
    * otherwise (unknown id, an already-terminal job, or — under the unsupported multi-server model — a job owned by
    * another instance). Asynchronous: `true` means "cancellation requested", not "already stopped" (ADR 0033).
    */
  def cancel(id: JobRunId): UIO[Boolean]

  /** Interrupt every job running in THIS process, as a shutdown does, including any submitted while it waits, and wait
    * for each to unwind, which ends its `logStream` and `progressStream` followers. Unlike [[cancel]], it records
    * nothing, so each row stays `Running` for the next boot, which records an outcome the job saved or else marks it
    * failed. `CcasServer` calls it before stopping the HTTP server, whose drain would otherwise wait on those
    * followers (#334).
    */
  def interruptAll: UIO[Unit]

  /** Return the most recent jobs ordered by start time descending, up to `limit`. */
  def recentJobs(limit: Int): RIO[PostgresClient, List[JobRun]]

  /** Stream the log lines for a job. The stream tails the per-job log file live and closes once the job is terminal
    * and the tail has reached EOF.
    */
  def logStream(id: JobRunId): RIO[PostgresClient, JobLogs]

  /** Stream a job's live progress as latest-wins [[ccas.utils.ProgressSnapshot]] JSON frames (one per line), or `None`
    * if no such job exists. Each frame merges the job's own app bars with the shared client's global API gauge. The
    * stream closes when the job is terminal — bars are ephemeral, so nothing is persisted or replayed.
    */
  def progressStream(id: JobRunId): RIO[PostgresClient, Option[ZStream[Any, Throwable, String]]]

  /** Delete job logs older than `job_log_retention_days`, returning the count removed. */
  def sweepLogs: URIO[PostgresClient, Int]
}

object JobRunner {

  // How often the file-tail transport re-polls a job's log file for newly-appended lines while the job is running.
  private val LogTailPollInterval: Duration = 250.millis

  // Floor for the `/progress` sample interval (see `AppSetting.Key.ProgressRefreshIntervalMillis`) — guards a mis-set
  // 0/negative value from busy-looping the sampler. ~60 fps, far tighter than any sensible configured cap.
  private val MinRefreshInterval: Duration = 16.millis

  /** Where job logs go: `job-logs.directory` (`JOB_LOGS_DIR`), else `$XDG_STATE_HOME/ccas/job-logs`. */
  val LogDir: AppDir = AppDir(
    configKey = "job-logs.directory",
    overrideVar = "JOB_LOGS_DIR",
    base = AppDir.XdgBase.State,
    leaf = "job-logs"
  )

  // A relative setting is honoured, but pinned once at boot and named in a warning: a boot from another directory puts
  // its logs somewhere else, and this says where.
  private[jobs] def prepareLogDir(configured: Path): Task[Path] = {
    val dir = configured.toAbsolutePath
    for {
      _ <- ZIO.whenDiscard(!configured.isAbsolute) {
        ZIO.logWarning(s"job-logs.directory '$configured' is relative; resolved against the launch directory to $dir")
      }
      _ <- ZIO
        .attemptBlocking(Files.createDirectories(dir))
        .mapError(e => new IOException(s"Cannot create job-log directory $dir; set JOB_LOGS_DIR to a writable one", e))
    } yield dir
  }

  // A job's outcome is retried until it lands: one that gave up would leave the row `Running`, holding its kind and
  // club, until the next boot (#580).
  private val OutcomeRetry: Schedule[Any, Any, Any] = Schedule.exponential(1.second) || Schedule.spaced(1.minute)

  /** Record the outcome each job saved beside its log (see [[OutcomeFile]]) but had not recorded when the server
    * stopped, then remove its file. One it cannot read or record is left in place, and its row falls to
    * `markOrphansAsFailed`. So is one whose job this database lacks: servers on one machine share the directory by
    * default (ADR 0024).
    */
  private[jobs] def settleSavedOutcomes(logDir: Path): URIO[PostgresClient, Unit] =
    for {
      ids <- OutcomeFile.list(logDir).catchAll { e =>
        ZIO.logWarning(s"Cannot list saved outcomes in $logDir: ${e.safeMessage}").as(Nil)
      }
      _ <- ZIO.foreachDiscard(ids) { id =>
        OutcomeFile
          .read(logDir, id)
          .flatMap(settleSavedOutcome(logDir, id, _))
          // Another server's job, recorded and removed since the listing (ADR 0024).
          .catchSome { case _: NoSuchFileException => ZIO.unit }
          .catchAll(e => ZIO.logWarning(s"Cannot record job $id's saved outcome; left in $logDir: ${e.safeMessage}"))
      }
    } yield ()

  private def settleSavedOutcome(logDir: Path, id: JobRunId, outcome: JobOutcome): RIO[PostgresClient, Unit] =
    JobRun.recordOutcome(id, outcome).flatMap {
      case 0 => ZIO.whenZIODiscard(JobRun.selectId(id).map(_.isDefined))(OutcomeFile.delete(logDir, id))
      case _ =>
        ZIO.logInfo(s"Recorded job $id as ${outcome.status} from the outcome it saved before the server stopped") *>
          OutcomeFile.delete(logDir, id)
    }

  /** Runs `effect` logging as a job does: through `display`'s logger, tagged with `label`, into `sink`. */
  private[jobs] def logAsJob[R, E, A](display: ProgressDisplay, label: String, sink: JobLogSink)(
    effect: ZIO[R, E, A]
  ): ZIO[R, E, A] =
    display.installLogger(ProgressDisplay.sourced(label)(JobLogSink.currentSink.locally(sink)(effect)))

  val live: RLayer[JobEnv & Settings, JobRunner] =
    ZLayer.scoped {
      for {
        display  <- ZIO.service[ProgressDisplay]
        client   <- ZIO.service[ChessComClient]
        pgClient <- ZIO.service[PostgresClient]
        // Built from these services alone, not taken whole: the layer's own environment holds its Scope too.
        env = ZEnvironment(display, client, pgClient)
        completions <- Ref.make(Map.empty[JobRunId, Promise[Nothing, Unit]])
        // Per-job progress channels, registered on submit and dropped on completion — the in-memory analog of
        // `completions`, read by `progressStream` to serve `GET /api/jobs/{id}/progress`.
        jobChannels <- Ref.make(Map.empty[JobRunId, ProgressDisplay.BarChannel])
        // Per-job handles, read by `cancel` and `interruptAll`. Like `completions`/`jobChannels` an entry is registered
        // BEFORE the fork, so `release`'s de-register can't race ahead of the register and strand it. The map is
        // per-process, so `cancel` only reaches jobs in THIS server (see the trait doc / #110).
        runningJobs <- Ref.make(Map.empty[JobRunId, RunningJob])
        // The layer's own scope owns the job fibers (see `submit`), detaching each from the request that submitted it,
        // and interrupts any still in flight when the layer is released, normally none after `interruptAll`. `forkIn`
        // self-cleans — a job's child scope closes when its fiber exits — so completed jobs don't accumulate.
        layerScope       <- ZIO.scope
        configuredLogDir <- ZIO.serviceWithZIO[Settings](LogDir.in)
        logDir           <- prepareLogDir(configuredLogDir)
        _                <- settleSavedOutcomes(logDir).provideEnvironment(ZEnvironment(pgClient))
        now              <- Clock.instant
        _                <- JobRun.markOrphansAsFailed(now).provideEnvironment(ZEnvironment(pgClient))
      } yield new JobRunnerLive(
        display,
        env,
        completions,
        jobChannels,
        runningJobs,
        layerScope,
        logDir
      )
    }

  // A running job's handles: its fiber, for `interruptAll` to interrupt, and the signal an operator's `cancel` completes.
  private final case class RunningJob(
    fiber: Promise[Nothing, Fiber.Runtime[Nothing, Unit]],
    cancelSignal: Promise[Nothing, Unit]
  )

  private class JobRunnerLive(
    display: ProgressDisplay,
    env: ZEnvironment[JobEnv],
    completions: Ref[Map[JobRunId, Promise[Nothing, Unit]]],
    jobChannels: Ref[Map[JobRunId, ProgressDisplay.BarChannel]],
    runningJobs: Ref[Map[JobRunId, RunningJob]],
    layerScope: Scope,
    logDir: Path
  ) extends JobRunner {

    private val transport = new FileTail(logDir, completions, LogTailPollInterval)

    override def submit(
      kind: JobKind,
      clubIdOption: Option[ClubId],
      params: Option[String],
      trigger: RunTrigger,
      effect: JobEffect
    ): RIO[PostgresClient, JobRunId] = {
      // `cancelling`: the blocker was already asked to cancel, but its work is still unwinding or its outcome has yet to
      // land. A `ccas ...` right after a Ctrl-C cancel would otherwise read "already running" for the job just killed,
      // not the self-resolving "finishing cancellation" (#170).
      def conflictError(cancelling: Boolean): ConflictException = {
        val forClub = clubIdOption.fold("")(c => s" for club $c")
        if (cancelling) { ConflictException(s"A $kind job$forClub is finishing cancellation — retry in a moment") }
        else { ConflictException(s"A $kind job is already running$forClub") }
      }
      (for {
        id <- withTransaction {
          for {
            existing <- JobRun.selectRunningForUpdate(kind, clubIdOption)
            _ <- ZIO.foreachDiscard(existing) { job =>
              cancelRequested(job.id).flatMap(cancelling => ZIO.fail(conflictError(cancelling)))
            }
            id = JobRunId.generate()
            now <- Clock.instant
            jobRun = JobRun(id, kind, clubIdOption, trigger, JobRunStatus.Running, params, now, None, None)
            _ <- JobRun.insert(jobRun)
          } yield id
        }
        // Source tag for this job's log lines (`[Kind/slug]`), resolved best-effort — a missing club or read failure
        // degrades to the numeric id, never fails the submit. Resolved before the sink is opened so this interruptible
        // DB read (can block seconds on a Neon cold start) holds no fd: an interrupt here leaks nothing.
        slugOption <- ZIO.foreach(clubIdOption)(Club.selectId).map(_.flatten.map(_.slug)).catchAll(_ => ZIO.none)
        label = clubIdOption.fold(kind.toString) { cid =>
          s"$kind/${slugOption.fold(s"#${ClubId.unwrap(cid)}")(ClubSlug.unwrap)}"
        }
        // `FileSink.make` opens an fd whose only close path is `release`, so open, register and fork share one mask.
        // The child inherits it, so `release` and the logging context are in place before `restore` lets the job be
        // interrupted: a fiber interrupted as it turns interruptible runs nothing inside (#335).
        _ <- ZIO.uninterruptibleMask { restore =>
          for {
            sink    <- FileSink.make(logDir, JobRunId.unwrap(id))
            promise <- Promise.make[Nothing, Unit]
            // The per-job bar channel: app bars created inside this job (via `currentChannel.locally` below) publish
            // here; `progressStream` merges it with the global API gauge to serve this job's `/progress`.
            channel <- SubscriptionRef.make(Map.empty[Int, BarSnapshot])
            // Runs in the CHILD fiber when the job ends (success, failure, or interruption): close the sink (flush +
            // close the held-open writer) FIRST, then fire the completion promise, then de-register — so a tailer
            // observes a fully written, closed file before it sees the job done, and always gets EOF, incl. on shutdown.
            // The channel de-registers too: `/progress`'s `interruptWhen(promise)` already ends live followers, and a
            // later subscribe finds no channel (job terminal) and emits a single settling frame.
            // Registered before the fork (see `runningJobs`) so the job is addressable the instant it is live;
            // `fiberSlot` is completed with the fiber below.
            fiberSlot    <- Promise.make[Nothing, Fiber.Runtime[Nothing, Unit]]
            cancelSignal <- Promise.make[Nothing, Unit]
            release = for {
              _ <- sink.close()
              _ <- promise.succeed(())
              _ <- completions.update(_ - id)
              _ <- jobChannels.update(_ - id)
              _ <- runningJobs.update(_ - id)
            } yield ()
            // Before the fork, so a log-tail subscribe sees the promise the instant submit returns. `release` completes
            // and de-registers it in the child, which is why a single `acquireRelease` doesn't fit.
            _ <- completions.update(_ + (id -> promise))
            _ <- jobChannels.update(_ + (id -> channel))
            _ <- runningJobs.update(_ + (id -> RunningJob(fiberSlot, cancelSignal)))
            // `logAsJob`'s `installLogger` forces ProgressDisplay's ZLogger onto the job fiber itself, so the per-job
            // FileSink is written regardless of which fiber submitted the job. `forkIn` inherits the submitter's
            // loggers, which needn't include it: an HTTP request handler's didn't until #334, and HTTP-submitted jobs'
            // per-job files stayed empty (#132). It wraps the handlers too, so their lines land in the file.
            // `currentChannel.locally` scopes bar publishing to this job's channel for the whole run (forked children
            // inherit the FiberRef), mirroring `currentSink` for log lines.
            fiber <- logAsJob(display, label, sink)(
              ProgressDisplay.currentChannel.locally(Some(channel))(
                restore(runJob(id, effect(Some(id)), cancelSignal))
              )
            ).ensuring(release).forkIn(layerScope)
            _ <- fiberSlot.succeed(fiber)
          } yield ()
        }
      } yield id).catchSome {
        // Phantom-row race: two transactions both saw no running job, the unique partial index
        // on (kind, COALESCE(club_id, -1)) WHERE status = 'Running' caught the second insert. A genuine concurrent
        // submit (not a cancel-in-flight), so the plain "already running" wording is right.
        case e: SQLException if PostgresClient.isUniqueViolation(e) => ZIO.fail(conflictError(cancelling = false))
      }
    }

    // The work runs on a child fiber, so a cancel stops only the work, and the job goes on to record how it ended. The
    // outcome is saved beside the job's log first and removed once it lands, so a shutdown while the database refuses
    // it leaves it for the next boot (ADR 0033).
    private def runJob(id: JobRunId, effect: RIO[JobEnv, Any], cancelSignal: Promise[Nothing, Unit]): UIO[Unit] =
      ZIO.uninterruptibleMask { restore =>
        for {
          // A cancel that arrived before the job's first step runs none of its work (#335).
          exit <- ZIO.ifZIO(cancelSignal.isDone)(
            onTrue = ZIO.succeed(Exit.interrupt(FiberId.None)),
            onFalse = runWork(restore, effect.provideEnvironment(env), cancelSignal)
          )
          completedAt <- Clock.instant
          cancelled   <- cancelSignal.isDone
          outcome = outcomeOf(exit, cancelled, completedAt)
          _ <- OutcomeFile.save(logDir, id, outcome).catchAll { e =>
            ZIO.logWarning(s"Could not save the job's outcome beside its log: ${e.safeMessage}")
          }
          _ <- restore(recordOutcome(id, outcome))
          _ <- OutcomeFile.delete(logDir, id).catchAll { e =>
            ZIO.logWarning(s"Could not remove the job's saved outcome: ${e.safeMessage}")
          }
        } yield ()
      }

    // Waits for the work to end or a cancel to arrive, then interrupts the work, waiting for it to unwind, and returns
    // how it ended. A shutdown's interrupt stops the work before the job's `release` closes its log, which ZIO's own
    // interruption of a fiber's children would not: it comes after the fiber's finalisers.
    private def runWork(
      restore: ZIO.InterruptibilityRestorer,
      work: Task[Any],
      cancelSignal: Promise[Nothing, Unit]
    ): UIO[Exit[Throwable, Any]] =
      for {
        worker <- restore(work.tapDefect(logDefect)).fork
        _      <- restore(worker.await.unit.raceFirst(cancelSignal.await)).onInterrupt(worker.interrupt)
        exit   <- worker.interrupt
      } yield exit

    /** An outage is Chess.com's, not a bug in the job, so it gets one line rather than a trace (ADR 0034). */
    private def logDefect(cause: Cause[Nothing]): UIO[Unit] =
      ChessComUnavailableException.in(cause) match {
        // Fibers in flight when the outage struck can each die of it.
        case Some(outage) if cause.defects.forall(_.isInstanceOf[ChessComUnavailableException]) =>
          ZIO.logWarning(s"Job stopped: ${outage.getMessage}")
        case _ => ZIO.logErrorCause("Job died", cause)
      }

    // Work that stopped on nothing but an interruption, with no cancel asked for, interrupted itself: recorded as a
    // failure, since leaving the row `Running` would hold its kind and club until the next boot. Not `squash`, which
    // names the siblings a dying fiber interrupted before the defect that stopped them.
    private def outcomeOf(exit: Exit[Throwable, Any], cancelled: Boolean, completedAt: Instant): JobOutcome =
      exit match {
        case Exit.Success(_) => JobOutcome(JobRunStatus.Completed, completedAt, None)
        case Exit.Failure(cause) =>
          if (cancelled && cause.isInterrupted) {
            JobOutcome(JobRunStatus.Cancelled, completedAt, Some("Cancelled by operator"))
          } else {
            val message = ChessComUnavailableException
              .in(cause)
              .orElse(cause.failureOption)
              .orElse(cause.defects.headOption)
              .fold("Interrupted from within the job")(_.safeMessage)
            // Postgres refuses U+0000 in text on every attempt, so a message holding one would never land.
            JobOutcome(JobRunStatus.Failed, completedAt, Some(message.replace("\u0000", "")))
          }
      }

    // Defects are retried too: giving up on one would leave the row `Running` as surely as giving up on an error.
    private def recordOutcome(id: JobRunId, outcome: JobOutcome): UIO[Unit] =
      JobRun
        .recordOutcome(id, outcome)
        .provideEnvironment(env)
        .resurrect
        .tapError(e => ZIO.logWarning(s"Could not record the job as ${outcome.status}; retrying: ${e.safeMessage}"))
        .retry(OutcomeRetry)
        .unit
        .orDie

    private def cancelRequested(id: JobRunId): UIO[Boolean] =
      runningJobs.get.flatMap(_.get(id).fold(ZIO.succeed(false))(_.cancelSignal.isDone))

    override def status(id: JobRunId): RIO[PostgresClient, Option[JobRun]] =
      JobRun.selectId(id)

    override def cancel(id: JobRunId): UIO[Boolean] =
      runningJobs.get.map(_.get(id)).flatMap {
        case None      => ZIO.succeed(false)
        case Some(job) => job.cancelSignal.succeed(()).as(true)
      }

    // Records nothing, so each row stays `Running`. `interrupt`, unlike a cancel, waits for the job to unwind, by which
    // time `release` has de-registered it. So going round again finds only jobs submitted meanwhile, which can still
    // arrive: the HTTP server is taking requests.
    override def interruptAll: UIO[Unit] =
      runningJobs.get.flatMap { running =>
        ZIO.whenDiscard(running.nonEmpty) {
          ZIO.foreachParDiscard(running.values)(_.fiber.await.flatMap(_.interrupt)) *> interruptAll
        }
      }

    override def recentJobs(limit: Int): RIO[PostgresClient, List[JobRun]] =
      JobRun.selectRecent(limit)

    override def logStream(id: JobRunId): RIO[PostgresClient, JobLogs] =
      status(id).flatMap {
        case None => ZIO.succeed(JobLogs.NoSuchJob)
        // A running job streams whatever it has: an open failure degrades `FileSink` to a suppressed sink that retries
        // on later writes, so a file missing now may still appear, and the tailer waits that out. Only for a terminal
        // row does a missing file mean gone for good — `job_run` has no retention, the log directory does.
        case Some(job) if job.status == JobRunStatus.Running =>
          ZIO.succeed(JobLogs.Streaming(transport.subscribe(id)))
        case Some(_) =>
          // The sweep can still delete the file between this check and the tail's first read; by then the 200 is on
          // the wire and cannot become a 410, so it reads as empty — the old answer, narrowed to a microsecond.
          ZIO.attemptBlocking(Files.exists(logDir.resolve(s"${JobRunId.unwrap(id)}.log"))).map {
            case true  => JobLogs.Streaming(transport.subscribe(id))
            case false => JobLogs.Expired
          }
      }

    override def sweepLogs: URIO[PostgresClient, Int] =
      ProgressDisplay.sourced("retention") {
        (for {
          days   <- AppSetting.get(AppSetting.Key.JobLogRetentionDays)
          window <- retentionWindow(days)
          now    <- Clock.instant
          // `completions` and not `runningJobs`: `release` closes the sink before de-registering (see `submit`),
          // so an id is present here for at least as long as its log file is open.
          live  <- completions.get.map(_.keySet.map(JobRunId.unwrap))
          swept <- FileSink.sweepBefore(logDir, now.minus(window.toLong, ChronoUnit.DAYS), live)
          _     <- ZIO.logInfo(s"Retention sweep: $swept job log(s) (>${window}d) from $logDir")
        } yield swept)
          .tapError(t => ZIO.logWarning(s"Job-log retention sweep failed: ${t.safeMessage}"))
          .orElseSucceed(0)
      }

    // A window of 0 or less puts the cutoff at or past `now`, so every log that isn't pinned matches. Treated like an
    // unparseable value, which `AppSetting.get` already falls back to the compiled default for.
    private def retentionWindow(days: Int): UIO[Int] =
      if (days > 0) { ZIO.succeed(days) }
      else {
        val fallback = AppSetting.Key.JobLogRetentionDays.default
        ZIO
          .logWarning(s"app_setting 'job_log_retention_days' = $days is not positive; using default $fallback")
          .as(fallback)
      }

    override def progressStream(id: JobRunId): RIO[PostgresClient, Option[ZStream[Any, Throwable, String]]] =
      status(id).flatMap {
        case None => ZIO.none
        case Some(_) =>
          for {
            chans <- jobChannels.get
            comps <- completions.get
            // The refresh cap is a non-essential tuning knob for best-effort bars — a failed settings read (transient DB
            // error) falls back to the compiled-in default rather than failing the `/progress` subscribe.
            ms <- AppSetting
              .get(AppSetting.Key.ProgressRefreshIntervalMillis)
              .orElseSucceed(AppSetting.Key.ProgressRefreshIntervalMillis.default)
          } yield Some(progressFrames(chans.get(id), comps.get(id), ms.millis))
      }

    // Build the `/progress` frame stream by SAMPLING the merged bar state (the shared global gauge channel plus this
    // job's channel — later keys win; a job never shares a bar id with the gauge, so the union is disjoint) at
    // `refreshInterval` and de-duplicating consecutive-identical samples. Sampling + `changes` gives conflation: a busy
    // job's rapid updates collapse to at most one frame per interval (bounding the encode + send the operator asked to
    // cap), an idle job emits nothing (consecutive samples are equal), and — unlike dropping excess — the LATEST state
    // is always delivered within one interval, so a bar that ticks once then goes quiet still reaches the follower.
    // Frames render bar-id-ordered (creation order: gauge first, then app bars). The stream ends when the job completes;
    // a terminal job (no live channel / promise) emits a single settling frame and closes.
    private def progressFrames(
      jobChannel: Option[ProgressDisplay.BarChannel],
      completion: Option[Promise[Nothing, Unit]],
      refreshInterval: Duration
    ): ZStream[Any, Throwable, String] = {
      val readState: UIO[Map[Int, BarSnapshot]] =
        for {
          global <- display.globalBarSnapshot
          job    <- jobChannel.fold(ZIO.succeed(Map.empty[Int, BarSnapshot]))(_.get)
        } yield global ++ job
      // Floor the interval so a mis-set 0/negative can't busy-loop the sampler.
      val interval = if (refreshInterval.toNanos > MinRefreshInterval.toNanos) { refreshInterval }
      else { MinRefreshInterval }
      val frames =
        ZStream
          .fromZIO(readState)
          .repeat(Schedule.spaced(interval))
          .changes
          .map(m => ProgressSnapshot(m.values.toList.sortBy(_.id)).toJson)
      completion match {
        case Some(p) => frames.interruptWhen(p.await)
        case None    => frames.take(1)
      }
    }
  }
}
