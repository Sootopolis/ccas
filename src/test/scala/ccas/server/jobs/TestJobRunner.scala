package ccas.server.jobs

import java.net.UnknownHostException
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths, StandardOpenOption}
import java.nio.file.attribute.FileTime
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.concurrent.Executors

import scala.jdk.CollectionConverters.*

import com.augustnagro.magnum.sql
import com.typesafe.config.ConfigFactory
import zio.{durationInt, Cause, Clock, Duration, Executor, FiberId, Promise, Ref, Task, UIO, ZIO, ZLayer}
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault}

import ccas.analysis.tables.{AppSetting, Club, RunTrigger}
import ccas.analysis.tables.subtypes.JobRunId
import ccas.api.misc.subtypes.{ClubId, ClubSlug}
import ccas.server.ServerTables
import ccas.utils.ProgressDisplay
import ccas.utils.client.{ChessComUnavailableException, TestChessComClientSupport}
import ccas.utils.config.Settings
import ccas.utils.errors.ConflictException
import ccas.utils.sql.{FreshSchemaLayer, TestDbCleanup}
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.connectZIO

object TestJobRunner extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = suite("TestJobRunner")(
    testSubmitSucceeds,
    testSubmitRecordsFailed,
    testSubmitRecordsFailedOnDefect,
    testOutageIsNotLoggedAsDying,
    testFailureMessageLosesItsNulByte,
    testSubmitRejectsDuplicate,
    testConflictWhileCancelInFlight,
    testConcurrentSubmitConflict,
    testSubmitAllowsDifferentClub,
    testSubmitAllowsDifferentKind,
    testStatusUnknown,
    testCancelInterruptsRunningJob,
    testCancelUnknownReturnsFalse,
    testSelfInterruptIsRecordedFailed,
    testRefusedOutcomeIsRetriedAndHoldsTheKind,
    testCompletionTimeIsWhenTheWorkEnded,
    testRefusedOutcomeIsSavedUntilItLands,
    testRefusedCancellationIsRetried,
    testCancelDuringRetryLeavesTheRealOutcome,
    testShutdownDuringRetryKeepsTheSavedOutcome,
    testBootRecordsASavedOutcome,
    testBootRemovesASavedOutcomeAlreadyRecorded,
    testBootLeavesAnUnreadableSavedOutcome,
    testBootLeavesASavedOutcomeItCannotRecord,
    testBootLeavesAnotherDatabasesSavedOutcome,
    testShutdownUnwindsTheWorkBeforeTheLogCloses,
    testInterruptAllEndsFollowsAndLeavesRunning,
    testInterruptAllCatchesAJobSubmittedWhileItWaits,
    testCancelBeforeFirstRunEndsFollow,
    testCancelBeforeFirstRunIsRecorded,
    testInterruptAllBeforeFirstRun,
    testRecentJobsOrdered,
    testSubmitWritesJobLog,
    testLogStreamReplaysCompletedJob,
    testLogStreamUnknownReturnsNone,
    testLogStreamReportsASweptLogAsExpired,
    testLogStreamKeepsStreamingARunningJobWithNoFile,
    testLogStreamTailsLiveJob,
    testLogStreamCarriesPartialLineAcrossTicks,
    testLogStreamJoinsMultibyteCharAcrossTicks,
    testLogStreamReassemblesCjkAndEmojiTornMidChar,
    testProgressStreamTailsLiveJobAndCloses,
    testProgressStreamUnknownReturnsNone,
    testSweepLogsRemovesAgedLogsAndSparesLiveJobs,
    testSweepLogsIgnoresANonPositiveRetentionWindow
  ).provideShared(
    FreshSchemaLayer(schema = "test_job_runner", onInit = ServerTables.ensureTables),
    TestChessComClientSupport.dummyLayer,
    JobRunner.live,
    // The runner's log directory is one this suite chooses, so its files are found without reading the test config.
    ZLayer.succeed(
      Settings.from(
        ConfigFactory.parseString(s"job-logs.directory = \"$logDir\"").withFallback(ConfigFactory.load())
      )
    ),
    // #132 regression seam: provide ProgressDisplay as a plain *service* with NO ambient ZLogger. `ProgressDisplay.live`
    // would install `asZLogger` into `currentLoggers` for the whole suite fiber tree, so every `submit` would inherit it
    // and fill the per-job file even on the unfixed code — masking the bug. `make` installs no logger, so each `submit`
    // here runs without `asZLogger`, as a zio-http request handler did until #334 (the condition #132 fails under).
    // The fix wraps each job in `display.installLogger`, so the per-job-log assertions (testSubmitWritesJobLog,
    // testLogStreamReplaysCompletedJob, testLogStreamTailsLiveJob) pass only with the fix applied. Caveat: without
    // `live`'s suite-wide default-logger removal, a test that logs at the test-fiber level (outside a job) hits the
    // default logger, not `asZLogger` — assert per-job-log behaviour only through `submit`.
    ZLayer.succeed(ProgressDisplay.make(enabled = false))
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock @@ TestAspect.timeout(30.seconds)

  private val logDir = Paths.get("target", "test-job-runner-logs")

  private object Times {
    val t0: Instant = Instant.parse("2025-06-01T00:00:00Z")
    val t1: Instant = t0.plus(1, ChronoUnit.DAYS)
    val t2: Instant = t0.plus(2, ChronoUnit.DAYS)
  }

  private val clubIdA = ClubId(200)
  private val clubIdB = ClubId(201)
  private val clubIdC = ClubId(202)

  private val deleteAllJobRuns = for {
    _ <- TestDbCleanup.clearJobRuns
    _ <- Club.upsert(Club(clubIdA, Times.t0, ClubSlug("club-a"), "Club A", None, None, None, None))
    _ <- Club.upsert(Club(clubIdB, Times.t0, ClubSlug("club-b"), "Club B", None, None, None, None))
    _ <- Club.upsert(Club(clubIdC, Times.t0, ClubSlug("club-c"), "Club C", None, None, None, None))
    _ <- Club.upsert(Club(ClubId(203), Times.t0, ClubSlug("test-club"), "Test Club", None, None, None, None))
    _ <- Club.upsert(Club(ClubId(204), Times.t0, ClubSlug("dup-club"), "Dup Club", None, None, None, None))
  } yield ()

  private def awaitStatus(
    runner: JobRunner,
    id: JobRunId,
    maxWait: Duration = 10.seconds
  ): ZIO[PostgresClient, Throwable, JobRun] =
    runner.status(id).flatMap {
      case Some(job) if job.status != JobRunStatus.Running => ZIO.succeed(job)
      case _                                               => ZIO.sleep(100.millis) *> awaitStatus(runner, id, maxWait)
    }.timeoutFail(new Exception(s"Job $id did not complete in time"))(maxWait)

  // --- Tests ---

  private def testSubmitSucceeds = test("submit succeeds and completes") {
    for {
      _      <- deleteAllJobRuns
      runner <- ZIO.service[JobRunner]
      id     <- runner.submit(JobKind.Recruitment, Some(ClubId(203)), None, RunTrigger.Cli, _ => ZIO.unit)
      job    <- awaitStatus(runner, id)
    } yield assertTrue(
      job.status == JobRunStatus.Completed,
      job.completedAt.isDefined
    )
  }

  private def testSubmitRecordsFailed = test("submit records Failed on effect failure") {
    for {
      _      <- deleteAllJobRuns
      runner <- ZIO.service[JobRunner]
      id     <- runner.submit(JobKind.MatchRef, None, None, RunTrigger.Cli, _ => ZIO.fail(new Exception("boom")))
      job    <- awaitStatus(runner, id)
    } yield assertTrue(
      job.status == JobRunStatus.Failed,
      job.error.contains("boom")
    )
  }

  private def testSubmitRecordsFailedOnDefect =
    test("submit records Failed when the effect dies, so the same job can run again") {
      for {
        _      <- deleteAllJobRuns
        runner <- ZIO.service[JobRunner]
        id     <- runner.submit(JobKind.MatchRef, None, None, RunTrigger.Cli, _ => ZIO.dieMessage("crash"))
        job    <- awaitStatus(runner, id)
        again  <- runner.submit(JobKind.MatchRef, None, None, RunTrigger.Cli, _ => ZIO.unit).either
      } yield assertTrue(job.status == JobRunStatus.Failed, job.error.contains("crash"), again.isRight)
    }

  private def testOutageIsNotLoggedAsDying =
    test("an outage that stops a job is recorded Failed with its message, and not logged as the job dying") {
      val outage = new ChessComUnavailableException(new UnknownHostException("down"))
      // Two fibers in flight die of the outage before the interrupt reaches them, and their siblings are interrupted.
      val work = ZIO.failCause(Cause.die(outage) && Cause.die(outage) && Cause.interrupt(FiberId.None))
      for {
        _      <- deleteAllJobRuns
        runner <- ZIO.service[JobRunner]
        id     <- runner.submit(JobKind.MatchRef, None, None, RunTrigger.Cli, _ => work)
        job    <- awaitStatus(runner, id)
        // Logged by the work's own fiber, and written through, before its outcome is recorded.
        log <- ZIO.attemptBlocking(Files.readString(logPath(id)))
      } yield assertTrue(
        job.status == JobRunStatus.Failed,
        job.error.exists(_.contains(outage.getMessage)),
        log.contains(s"Job stopped: ${outage.getMessage}"),
        !log.contains("Job died")
      )
    }

  // Postgres refuses U+0000 in text, so the message would be refused on every retry and the job hold its kind.
  private def testFailureMessageLosesItsNulByte =
    test("a failure whose message holds a NUL byte is recorded without it, rather than retried forever") {
      for {
        _      <- deleteAllJobRuns
        runner <- ZIO.service[JobRunner]
        id <- runner.submit(JobKind.MatchRef, None, None, RunTrigger.Cli, _ => ZIO.fail(new Exception("bad\u0000byte")))
        job <- awaitStatus(runner, id)
      } yield assertTrue(job.status == JobRunStatus.Failed, job.error.contains("badbyte"))
    }

  private def testSubmitRejectsDuplicate = test("submit rejects duplicate running job") {
    for {
      _      <- deleteAllJobRuns
      runner <- ZIO.service[JobRunner]
      _      <- runner.submit(JobKind.Recruitment, Some(ClubId(204)), None, RunTrigger.Cli, _ => ZIO.never)
      result <- runner.submit(JobKind.Recruitment, Some(ClubId(204)), None, RunTrigger.Cli, _ => ZIO.unit).either
    } yield assertTrue(
      result.isLeft,
      result.left.exists(_.isInstanceOf[ConflictException])
    )
  }

  // #170. The work parks in an UNINTERRUPTIBLE await, so after `cancel` the job waits on its unwinding: the row is still
  // Running AND a cancel is requested, the window `submit` special-cases. Releasing the gate lets the interrupt land.
  private def testConflictWhileCancelInFlight =
    test("a resubmit racing an in-flight cancel gets the 'finishing cancellation' message") {
      for {
        _       <- deleteAllJobRuns
        runner  <- ZIO.service[JobRunner]
        started <- Promise.make[Nothing, Unit]
        gate    <- Promise.make[Nothing, Unit]
        id <- runner.submit(
          kind = JobKind.Membership,
          clubIdOption = Some(clubIdA),
          params = None,
          trigger = RunTrigger.Cli,
          effect = _ => (started.succeed(()) *> gate.await).uninterruptible
        )
        _      <- started.await
        _      <- runner.cancel(id) // the work's interrupt can't land while it is uninterruptible
        result <- runner.submit(JobKind.Membership, Some(clubIdA), None, RunTrigger.Cli, _ => ZIO.unit).either
        _      <- gate.succeed(())  // release the await → pending interrupt lands → job settles Cancelled
        _      <- awaitStatus(runner, id)
      } yield assertTrue(
        result.left.exists {
          case e: ConflictException => e.getMessage.contains("finishing cancellation")
          case _                    => false
        }
      )
    }

  private def testConcurrentSubmitConflict = test("concurrent submits for same kind/club produce exactly one winner") {
    for {
      _      <- deleteAllJobRuns
      runner <- ZIO.service[JobRunner]
      gate   <- Promise.make[Nothing, Unit]
      fibers <- ZIO.foreach(List.fill(5)(())) { _ =>
        (gate.await *> runner.submit(
          kind = JobKind.Recruitment,
          clubIdOption = Some(ClubId(204)),
          params = None,
          trigger = RunTrigger.Cli,
          effect = _ => ZIO.never
        ).either).fork
      }
      _       <- gate.succeed(())
      results <- ZIO.foreach(fibers)(_.join)
      successes = results.count(_.isRight)
      conflicts = results.count(_.left.exists(_.isInstanceOf[ConflictException]))
    } yield assertTrue(
      successes == 1,
      conflicts == results.size - 1
    )
  }

  private def testSubmitAllowsDifferentClub = test("submit allows same kind with different club") {
    for {
      _      <- deleteAllJobRuns
      runner <- ZIO.service[JobRunner]
      _      <- runner.submit(JobKind.Recruitment, Some(clubIdA), None, RunTrigger.Cli, _ => ZIO.never)
      id2    <- runner.submit(JobKind.Recruitment, Some(clubIdB), None, RunTrigger.Cli, _ => ZIO.unit)
    } yield assertTrue(JobRunId.unwrap(id2).nonEmpty)
  }

  private def testSubmitAllowsDifferentKind = test("submit allows different kind with same club") {
    for {
      _      <- deleteAllJobRuns
      runner <- ZIO.service[JobRunner]
      _      <- runner.submit(JobKind.Recruitment, Some(clubIdC), None, RunTrigger.Cli, _ => ZIO.never)
      id2    <- runner.submit(JobKind.Membership, Some(clubIdC), None, RunTrigger.Cli, _ => ZIO.unit)
    } yield assertTrue(JobRunId.unwrap(id2).nonEmpty)
  }

  private def testStatusUnknown = test("status returns None for unknown id") {
    for {
      runner <- ZIO.service[JobRunner]
      result <- runner.status(JobRunId.wrap("nonexistent"))
    } yield assertTrue(result.isEmpty)
  }

  private def testCancelInterruptsRunningJob = test("cancel interrupts a running job and marks it Cancelled") {
    for {
      _       <- deleteAllJobRuns
      runner  <- ZIO.service[JobRunner]
      started <- Promise.make[Nothing, Unit]
      // The job announces it is running, then blocks forever — so it is unambiguously live when we cancel.
      id        <- runner.submit(JobKind.MatchRef, None, None, RunTrigger.Cli, _ => started.succeed(()) *> ZIO.never)
      _         <- started.await
      cancelled <- runner.cancel(id)
      job       <- awaitStatus(runner, id) // returns once the job leaves Running
    } yield assertTrue(
      cancelled,
      job.status == JobRunStatus.Cancelled,
      job.completedAt.isDefined,
      job.error.exists(_.contains("Cancelled"))
    )
  }

  private def testCancelUnknownReturnsFalse = test("cancel returns false for unknown id") {
    for {
      runner <- ZIO.service[JobRunner]
      result <- runner.cancel(JobRunId.wrap("does-not-exist"))
    } yield assertTrue(!result)
  }

  // Work that interrupts itself, say by joining an interrupted fiber, ends with no live job to record it: left Running,
  // the row would hold its kind and club until the next boot (#580).
  private def testSelfInterruptIsRecordedFailed =
    test("a job whose work interrupts itself is recorded Failed, so it can run again") {
      for {
        _      <- deleteAllJobRuns
        runner <- ZIO.service[JobRunner]
        id     <- runner.submit(JobKind.MatchRef, None, None, RunTrigger.Cli, _ => ZIO.interrupt)
        job    <- awaitStatus(runner, id)
        again  <- runner.submit(JobKind.MatchRef, None, None, RunTrigger.Cli, _ => ZIO.unit).either
      } yield assertTrue(
        job.status == JobRunStatus.Failed,
        job.error.contains("Interrupted from within the job"),
        again.isRight
      )
    }

  // The tests from here to the boot's use a trigger to refuse every status change, as an unreachable database would.
  private def testRefusedOutcomeIsRetriedAndHoldsTheKind =
    test("an outcome the database refuses is retried until it lands, and the job holds its kind until then") {
      whileOutcomesAreRefused {
        for {
          _       <- deleteAllJobRuns
          runner  <- ZIO.service[JobRunner]
          id      <- runner.submit(JobKind.MatchRef, None, None, RunTrigger.Cli, _ => ZIO.unit)
          _       <- awaitRetry(id, JobRunStatus.Completed)
          held    <- runner.status(id)
          blocked <- runner.submit(JobKind.MatchRef, None, None, RunTrigger.Cli, _ => ZIO.unit).either
          _       <- allowOutcomes
          job     <- awaitStatus(runner, id)
          again   <- runner.submit(JobKind.MatchRef, None, None, RunTrigger.Cli, _ => ZIO.unit).either
        } yield assertTrue(
          held.exists(_.status == JobRunStatus.Running),
          blocked.left.exists(_.isInstanceOf[ConflictException]),
          job.status == JobRunStatus.Completed,
          again.isRight
        )
      }
    }

  private def testCompletionTimeIsWhenTheWorkEnded =
    test("a job's completion time is when its work ended, not when its outcome landed") {
      whileOutcomesAreRefused {
        for {
          _         <- deleteAllJobRuns
          runner    <- ZIO.service[JobRunner]
          workEnded <- Promise.make[Nothing, Instant]
          id <- runner.submit(
            JobKind.MatchRef,
            None,
            None,
            RunTrigger.Cli,
            _ => Clock.instant.flatMap(workEnded.succeed)
          )
          _         <- awaitRetry(id, JobRunStatus.Completed)
          allowedAt <- Clock.instant
          _         <- allowOutcomes
          job       <- awaitStatus(runner, id)
          ended     <- workEnded.await
        } yield assertTrue(
          job.completedAt.exists(at => !at.isBefore(ended.truncatedTo(ChronoUnit.MICROS)) && at.isBefore(allowedAt))
        )
      }
    }

  private def testRefusedOutcomeIsSavedUntilItLands =
    test("a job's outcome is saved beside its log until it lands, and the file goes then") {
      whileOutcomesAreRefused {
        for {
          _      <- deleteAllJobRuns
          runner <- ZIO.service[JobRunner]
          id     <- runner.submit(JobKind.MatchRef, None, None, RunTrigger.Cli, _ => ZIO.fail(new Exception("boom")))
          _      <- awaitRetry(id, JobRunStatus.Failed)
          saved  <- OutcomeFile.read(logDir, id)
          _      <- allowOutcomes
          _      <- awaitJobEnd(runner, id)
          kept   <- outcomeSaved(id)
        } yield assertTrue(saved.status == JobRunStatus.Failed, saved.error.contains("boom"), !kept)
      }
    }

  private def testRefusedCancellationIsRetried =
    test("a cancelled job's outcome is retried until it lands") {
      whileOutcomesAreRefused {
        for {
          _       <- deleteAllJobRuns
          runner  <- ZIO.service[JobRunner]
          started <- Promise.make[Nothing, Unit]
          id      <- runner.submit(JobKind.MatchRef, None, None, RunTrigger.Cli, _ => started.succeed(()) *> ZIO.never)
          _       <- started.await
          _       <- runner.cancel(id)
          _       <- awaitRetry(id, JobRunStatus.Cancelled)
          _       <- allowOutcomes
          job     <- awaitStatus(runner, id)
        } yield assertTrue(job.status == JobRunStatus.Cancelled, job.error.contains("Cancelled by operator"))
      }
    }

  private def testCancelDuringRetryLeavesTheRealOutcome =
    test("a cancel while a finished job's outcome is being retried leaves the real outcome") {
      whileOutcomesAreRefused {
        for {
          _         <- deleteAllJobRuns
          runner    <- ZIO.service[JobRunner]
          id        <- runner.submit(JobKind.MatchRef, None, None, RunTrigger.Cli, _ => ZIO.unit)
          _         <- awaitRetry(id, JobRunStatus.Completed)
          cancelled <- runner.cancel(id)
          _         <- allowOutcomes
          job       <- awaitStatus(runner, id)
        } yield assertTrue(cancelled, job.status == JobRunStatus.Completed)
      }
    }

  private def testShutdownDuringRetryKeepsTheSavedOutcome =
    test("a shutdown stops a job whose outcome is being retried, leaves it Running, and keeps its saved outcome") {
      whileOutcomesAreRefused {
        for {
          _       <- deleteAllJobRuns
          runner  <- ZIO.service[JobRunner]
          id      <- runner.submit(JobKind.MatchRef, None, None, RunTrigger.Cli, _ => ZIO.unit)
          _       <- awaitRetry(id, JobRunStatus.Completed)
          logs    <- runner.logStream(id)
          stream  <- streamingLines(logs)
          follow  <- stream.runDrain.fork
          stopped <- runner.interruptAll.timeout(5.seconds)
          ended   <- follow.join.timeout(5.seconds)
          job     <- runner.status(id)
          saved   <- OutcomeFile.read(logDir, id).ensuring(OutcomeFile.delete(logDir, id).orDie)
        } yield assertTrue(
          stopped.isDefined,
          ended.isDefined,
          job.exists(_.status == JobRunStatus.Running),
          saved.status == JobRunStatus.Completed
        )
      }
    }

  private def testBootRecordsASavedOutcome =
    test("the boot records a saved outcome instead of \"Service restarted\", and removes the file") {
      val id = JobRunId.generate()
      for {
        _    <- deleteAllJobRuns
        _    <- JobRun.insert(runningRow(id))
        _    <- OutcomeFile.save(logDir, id, JobOutcome(JobRunStatus.Completed, Times.t1, None))
        _    <- JobRunner.settleSavedOutcomes(logDir)
        _    <- JobRun.markOrphansAsFailed(Times.t2)
        job  <- JobRun.selectId(id)
        kept <- outcomeSaved(id)
      } yield assertTrue(
        job.exists(j => j.status == JobRunStatus.Completed && j.completedAt.contains(Times.t1) && j.error.isEmpty),
        !kept
      )
    }

  private def testBootRemovesASavedOutcomeAlreadyRecorded =
    test("the boot removes a saved outcome whose job was already recorded, and leaves the row alone") {
      val id = JobRunId.generate()
      val completed =
        runningRow(id).copy(status = JobRunStatus.Completed, completedAt = Some(Times.t1))
      for {
        _    <- deleteAllJobRuns
        _    <- JobRun.insert(completed)
        _    <- OutcomeFile.save(logDir, id, JobOutcome(JobRunStatus.Failed, Times.t2, Some("late")))
        _    <- JobRunner.settleSavedOutcomes(logDir)
        job  <- JobRun.selectId(id)
        kept <- outcomeSaved(id)
      } yield assertTrue(job.contains(completed), !kept)
    }

  private def testBootLeavesAnUnreadableSavedOutcome =
    test("the boot leaves a saved outcome it cannot read in place, and its job falls to \"Service restarted\"") {
      val id = JobRunId.generate()
      (for {
        _    <- deleteAllJobRuns
        _    <- JobRun.insert(runningRow(id))
        _    <- ZIO.attemptBlocking(Files.writeString(OutcomeFile.path(logDir, id), "{not json"))
        _    <- JobRunner.settleSavedOutcomes(logDir)
        _    <- JobRun.markOrphansAsFailed(Times.t2)
        job  <- JobRun.selectId(id)
        kept <- outcomeSaved(id)
      } yield assertTrue(job.exists(_.error.contains("Service restarted")), kept))
        .ensuring(OutcomeFile.delete(logDir, id).orDie)
    }

  private def testBootLeavesASavedOutcomeItCannotRecord =
    test("the boot leaves a saved outcome it cannot record in place") {
      val id = JobRunId.generate()
      (for {
        _    <- deleteAllJobRuns
        _    <- JobRun.insert(runningRow(id))
        _    <- OutcomeFile.save(logDir, id, JobOutcome(JobRunStatus.Completed, Times.t1, None))
        _    <- whileOutcomesAreRefused(JobRunner.settleSavedOutcomes(logDir))
        kept <- outcomeSaved(id)
      } yield assertTrue(kept)).ensuring(OutcomeFile.delete(logDir, id).orDie)
    }

  // Servers on one machine share the log directory by default (ADR 0024), so a job this database lacks may be
  // another server's, whose own boot is to record it.
  private def testBootLeavesAnotherDatabasesSavedOutcome =
    test("the boot leaves a saved outcome whose job this database doesn't have") {
      val id = JobRunId.generate()
      (for {
        _    <- deleteAllJobRuns
        _    <- OutcomeFile.save(logDir, id, JobOutcome(JobRunStatus.Completed, Times.t1, None))
        _    <- JobRunner.settleSavedOutcomes(logDir)
        kept <- outcomeSaved(id)
      } yield assertTrue(kept)).ensuring(OutcomeFile.delete(logDir, id).orDie)
    }

  // ZIO interrupts a fiber's children only after its finalisers, which close the job's log, so the work's last lines
  // would be lost without the job interrupting its work first.
  private def testShutdownUnwindsTheWorkBeforeTheLogCloses =
    test("a shutdown lets the work unwind before the job's log closes") {
      for {
        _       <- deleteAllJobRuns
        runner  <- ZIO.service[JobRunner]
        started <- Promise.make[Nothing, Unit]
        id <- runner.submit(
          kind = JobKind.MatchRef,
          clubIdOption = None,
          params = None,
          trigger = RunTrigger.Cli,
          effect = _ => (started.succeed(()) *> ZIO.never).onInterrupt(ZIO.logInfo("work unwound"))
        )
        _     <- started.await
        _     <- runner.interruptAll
        lines <- ZIO.attemptBlocking(Files.readAllLines(logPath(id)).asScala.toList)
      } yield assertTrue(lines.exists(_.contains("work unwound")))
    }

  private def runningRow(id: JobRunId): JobRun =
    JobRun(id, JobKind.MatchRef, None, RunTrigger.Cli, JobRunStatus.Running, None, Times.t0, None, None)

  private val refuseOutcomes = connectZIO {
    sql"""CREATE OR REPLACE FUNCTION refuse_job_outcome() RETURNS trigger LANGUAGE plpgsql
          AS 'BEGIN RAISE EXCEPTION ''job outcome refused''; END'""".update.run()
    sql"DROP TRIGGER IF EXISTS refuse_job_outcome ON job_run".update.run()
    sql"""CREATE TRIGGER refuse_job_outcome BEFORE UPDATE OF status ON job_run
          FOR EACH ROW EXECUTE FUNCTION refuse_job_outcome()""".update.run()
  }

  private val allowOutcomes = connectZIO {
    sql"DROP TRIGGER IF EXISTS refuse_job_outcome ON job_run".update.run()
    sql"DROP FUNCTION IF EXISTS refuse_job_outcome()".update.run()
  }

  // The body may allow outcomes itself; they are allowed again however it ends.
  private def whileOutcomesAreRefused[R, A](body: ZIO[R, Throwable, A]): ZIO[R & PostgresClient, Throwable, A] =
    ZIO.acquireReleaseWith(refuseOutcomes)(_ => allowOutcomes.orDie)(_ => body)

  private def awaitRetry(id: JobRunId, status: JobRunStatus): Task[Unit] = {
    val warning = s"Could not record the job as $status; retrying"
    def poll: Task[Unit] =
      ZIO.attemptBlocking(Files.exists(logPath(id)) && Files.readString(logPath(id)).contains(warning)).flatMap {
        case true  => ZIO.unit
        case false => ZIO.sleep(50.millis) *> poll
      }
    poll.timeoutFail(new Exception(s"Job $id logged no retry of $status"))(10.seconds)
  }

  // The follow ends once the job's `release` has run, after its saved outcome is removed.
  private def awaitJobEnd(runner: JobRunner, id: JobRunId): ZIO[PostgresClient, Throwable, Unit] =
    runner.logStream(id).flatMap(streamingLines).flatMap(_.runDrain)
      .timeoutFail(new Exception(s"Job $id did not end in time"))(10.seconds)

  private def logPath(id: JobRunId): Path = logDir.resolve(s"${JobRunId.unwrap(id)}.log")

  private def outcomeSaved(id: JobRunId): Task[Boolean] =
    ZIO.attemptBlocking(Files.exists(OutcomeFile.path(logDir, id)))

  // What a shutdown relies on before it stops the HTTP server: the follower's stream ends, so the server's drain has
  // nothing to wait for (#334), and the row stays Running for the next boot's orphan sweep.
  private def testInterruptAllEndsFollowsAndLeavesRunning =
    test("interruptAll ends a running job's log stream and leaves its row Running for the next boot") {
      for {
        _       <- deleteAllJobRuns
        runner  <- ZIO.service[JobRunner]
        started <- Promise.make[Nothing, Unit]
        id <- runner.submit(
          kind = JobKind.MatchRef,
          clubIdOption = None,
          params = None,
          trigger = RunTrigger.Cli,
          effect = _ => started.succeed(()) *> ZIO.never
        )
        _      <- started.await
        logs   <- runner.logStream(id)
        stream <- streamingLines(logs)
        follow <- stream.runCollect.fork
        _      <- runner.interruptAll
        ended  <- follow.join.timeout(5.seconds)
        job    <- runner.status(id)
      } yield assertTrue(ended.isDefined, job.exists(j => j.status == JobRunStatus.Running && j.completedAt.isEmpty))
    }

  // A shutdown runs `interruptAll` while the HTTP server still takes requests, so a job can arrive while it waits on
  // another's unwinding. Missed, that job's follower would hold the server's drain after all (#334).
  private def testInterruptAllCatchesAJobSubmittedWhileItWaits =
    test("interruptAll also interrupts a job submitted while it waits for another to unwind") {
      for {
        _         <- deleteAllJobRuns
        runner    <- ZIO.service[JobRunner]
        running   <- Promise.make[Nothing, Unit]
        unwinding <- Promise.make[Nothing, Unit]
        hold      <- Promise.make[Nothing, Unit]
        _ <- runner.submit(
          kind = JobKind.MatchRef,
          clubIdOption = None,
          params = None,
          trigger = RunTrigger.Cli,
          effect = _ => (running.succeed(()) *> ZIO.never).onInterrupt(unwinding.succeed(()) *> hold.await)
        )
        _        <- running.await
        stopping <- runner.interruptAll.fork
        _        <- unwinding.await
        started  <- Promise.make[Nothing, Unit]
        late <- runner.submit(
          kind = JobKind.MatchRef,
          clubIdOption = Some(clubIdA),
          params = None,
          trigger = RunTrigger.Cli,
          effect = _ => started.succeed(()) *> ZIO.never
        )
        _       <- started.await
        _       <- hold.succeed(())
        stopped <- stopping.join.timeout(5.seconds)
        // `cancel` finds no live fiber for a job that has already been interrupted and released.
        missed <- runner.cancel(late)
      } yield assertTrue(stopped.isDefined, !missed)
    }

  private def testCancelBeforeFirstRunEndsFollow =
    test("a job cancelled before its fiber first runs still ends its log follow") {
      for {
        _      <- deleteAllJobRuns
        runner <- ZIO.service[JobRunner]
        early  <- interruptBeforeFirstRun(runner, runner.cancel)
      } yield assertTrue(!early.ran, early.followEnded)
    }

  private def testCancelBeforeFirstRunIsRecorded =
    test("a job cancelled before its fiber first runs is recorded Cancelled, so it can run again") {
      for {
        _      <- deleteAllJobRuns
        runner <- ZIO.service[JobRunner]
        early  <- interruptBeforeFirstRun(runner, runner.cancel)
        job    <- awaitStatus(runner, early.id)
        again  <- runner.submit(JobKind.MatchRef, None, None, RunTrigger.Cli, _ => ZIO.unit)
        rerun  <- awaitStatus(runner, again)
      } yield assertTrue(!early.ran, job.status == JobRunStatus.Cancelled, rerun.status == JobRunStatus.Completed)
    }

  // A shutdown can land just as the scheduler or a request submits a job, and `interruptAll` waits for each job to
  // unwind, so a job whose cleanup never ran would hold the shutdown up.
  private def testInterruptAllBeforeFirstRun =
    test("interruptAll ends the follow of a job interrupted before its fiber first runs, and leaves it Running") {
      for {
        _      <- deleteAllJobRuns
        runner <- ZIO.service[JobRunner]
        // Clears the jobs earlier tests left running, so the one below is the only job `interruptAll` finds.
        _     <- runner.interruptAll
        early <- interruptBeforeFirstRun(runner, _ => runner.interruptAll)
        job   <- runner.status(early.id)
      } yield assertTrue(
        !early.ran,
        early.followEnded,
        job.exists(j => j.status == JobRunStatus.Running && j.completedAt.isEmpty)
      )
    }

  private final case class EarlyInterrupt(id: JobRunId, ran: Boolean, followEnded: Boolean)

  // On one thread, a forked job can't start until its submitter lets go of the thread. `cancel` signals, and
  // `interruptAll` on a lone job queues its interrupt, before letting go, so either is in place before the job's first
  // step (#335). The follow runs to its end before the thread shuts down, since the job unwinds there.
  private def interruptBeforeFirstRun(
    runner: JobRunner,
    interrupt: JobRunId => UIO[Any]
  ): ZIO[PostgresClient, Throwable, EarlyInterrupt] =
    ZIO.scoped {
      for {
        pool    <- ZIO.acquireRelease(ZIO.succeed(Executors.newSingleThreadExecutor()))(p => ZIO.succeed(p.shutdown()))
        started <- Ref.make(false)
        id <- runner
          .submit(
            kind = JobKind.MatchRef,
            clubIdOption = None,
            params = None,
            trigger = RunTrigger.Cli,
            effect = _ => started.set(true) *> ZIO.never
          )
          .tap(interrupt)
          .onExecutor(Executor.fromJavaExecutor(pool))
        logs   <- runner.logStream(id)
        stream <- streamingLines(logs)
        ended  <- stream.runDrain.timeout(5.seconds)
        ran    <- started.get
      } yield EarlyInterrupt(id = id, ran = ran, followEnded = ended.isDefined)
    }

  private def testSubmitWritesJobLog = test("submit routes job log lines into the per-job file") {
    for {
      _      <- deleteAllJobRuns
      runner <- ZIO.service[JobRunner]
      id     <- runner.submit(JobKind.MatchRef, None, None, RunTrigger.Cli, _ => ZIO.logInfo("hello from job"))
      _      <- awaitStatus(runner, id)
      path = logDir.resolve(s"${JobRunId.unwrap(id)}.log")
      lines <- ZIO.attempt(Files.readAllLines(path).asScala.toList)
    } yield assertTrue(
      lines.exists(_.contains("hello from job")),
      // ANSI stripped — file should be readable. The formatter emits at least one ESC byte; stripped output has none.
      lines.forall(!_.contains(0x1B.toChar))
    )
  }

  /** `sweepLogs` runs on `CcasServer`'s repeating retention fiber, so unlike its predecessor on the boot path it can
    * overlap a job that still holds its log file open — hence the live-job half of this assertion (#244).
    */
  private def testSweepLogsRemovesAgedLogsAndSparesLiveJobs =
    test("sweepLogs honours the stored window, deletes aged job logs, and never a running job's") {
      val aged = logDir.resolve("aged-by-test.log")
      (for {
        _ <- deleteAllJobRuns
        // A window shorter than the compiled default, so a two-day-old log is swept only if this pass re-read the row.
        _       <- AppSetting.setParsed(AppSetting.Key.JobLogRetentionDays, "1")
        runner  <- ZIO.service[JobRunner]
        started <- Promise.make[Nothing, Unit]
        release <- Promise.make[Nothing, Unit]
        id <- runner.submit(
          kind = JobKind.MatchRef,
          clubIdOption = None,
          params = None,
          trigger = RunTrigger.Cli,
          effect = _ => ZIO.logInfo("still running") *> started.succeed(()) *> release.await
        )
        _ <- started.await
        liveLog = logDir.resolve(s"${JobRunId.unwrap(id)}.log")
        _ <- ZIO.attempt {
          Files.write(aged, "aged".getBytes(StandardCharsets.UTF_8))
          Files.setLastModifiedTime(aged, twoDaysAgo)
          Files.setLastModifiedTime(liveLog, twoDaysAgo)
        }
        _        <- runner.sweepLogs
        agedGone <- ZIO.attempt(!Files.exists(aged))
        liveKept <- ZIO.attempt(Files.exists(liveLog))
        _        <- release.succeed(())
        _        <- awaitStatus(runner, id)
      } yield assertTrue(agedGone, liveKept)).ensuring(restoreRetentionDefault)
    }

  /** A non-positive window would put the cutoff at or past `now` and wipe every unpinned log on every pass, so
    * `sweepLogs` falls back to the compiled default instead (#244).
    */
  private def testSweepLogsIgnoresANonPositiveRetentionWindow =
    test("sweepLogs falls back to the default window rather than sweeping everything on a non-positive setting") {
      val recent = logDir.resolve("recent-by-test.log")
      (for {
        // Written past `setParsed`, which refuses it, as SQL by hand could.
        _ <- connectZIO {
          sql"""INSERT INTO app_setting (key, value) VALUES (${AppSetting.Key.JobLogRetentionDays.key}, '-1')
                ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value""".update.run()
        }
        runner <- ZIO.service[JobRunner]
        _ <- ZIO.attempt {
          Files.write(recent, "recent".getBytes(StandardCharsets.UTF_8))
          Files.setLastModifiedTime(recent, twoDaysAgo)
        }
        _    <- runner.sweepLogs
        kept <- ZIO.attempt(Files.exists(recent))
      } yield assertTrue(kept)).ensuring(restoreRetentionDefault)
    }

  // Both sweep tests overwrite the shared row, so neither may leave its value behind for whatever runs next.
  private def restoreRetentionDefault =
    AppSetting.unset(AppSetting.Key.JobLogRetentionDays.key).orDie

  // Older than the 1-day window these tests store, younger than the compiled default — which applied decides survival.
  private def twoDaysAgo = FileTime.from(Instant.now().minus(2, ChronoUnit.DAYS))

  private def testLogStreamReplaysCompletedJob = test("logStream replays a completed job's log and ends") {
    for {
      _      <- deleteAllJobRuns
      runner <- ZIO.service[JobRunner]
      id <- runner.submit(
        kind = JobKind.MatchRef,
        clubIdOption = None,
        params = None,
        trigger = RunTrigger.Cli,
        effect = _ => ZIO.logInfo("line one") *> ZIO.logInfo("line two")
      )
      _      <- awaitStatus(runner, id)
      logs   <- runner.logStream(id)
      stream <- streamingLines(logs)
      lines  <- stream.runCollect.map(_.toList)
    } yield assertTrue(
      lines.exists(_.contains("line one")),
      lines.exists(_.contains("line two"))
    )
  }

  private def testLogStreamUnknownReturnsNone = test("logStream reports an unknown id as NoSuchJob") {
    for {
      runner <- ZIO.service[JobRunner]
      result <- runner.logStream(JobRunId.wrap("does-not-exist"))
    } yield assertTrue(result == JobLogs.NoSuchJob)
  }

  /** A swept log leaves the `job_run` row behind, and the old `Option` result could not tell that from a job that
    * logged nothing — the route answered both with an empty 200 (#244).
    */
  private def testLogStreamReportsASweptLogAsExpired =
    test("logStream reports a job whose log file is gone as Expired, not an empty stream") {
      for {
        _      <- deleteAllJobRuns
        runner <- ZIO.service[JobRunner]
        id     <- runner.submit(JobKind.MatchRef, None, None, RunTrigger.Cli, _ => ZIO.logInfo("will be swept"))
        _      <- awaitStatus(runner, id)
        _      <- ZIO.attempt(Files.delete(logDir.resolve(s"${JobRunId.unwrap(id)}.log")))
        result <- runner.logStream(id)
        status <- runner.status(id)
      } yield assertTrue(result == JobLogs.Expired, status.isDefined)
    }

  /** A suppressed sink retries the open on later writes, so a running job with no file yet must still stream — only a
    * terminal row with no file has lost its log for good (#244).
    */
  private def testLogStreamKeepsStreamingARunningJobWithNoFile =
    test("logStream streams a running job even when its log file is absent") {
      for {
        _       <- deleteAllJobRuns
        runner  <- ZIO.service[JobRunner]
        started <- Promise.make[Nothing, Unit]
        release <- Promise.make[Nothing, Unit]
        id <- runner.submit(
          kind = JobKind.MatchRef,
          clubIdOption = None,
          params = None,
          trigger = RunTrigger.Cli,
          effect = _ => started.succeed(()) *> release.await
        )
        _      <- started.await
        _      <- ZIO.attempt(Files.deleteIfExists(logDir.resolve(s"${JobRunId.unwrap(id)}.log")))
        result <- runner.logStream(id)
        _      <- release.succeed(())
        _      <- awaitStatus(runner, id)
      } yield assertTrue(result.isInstanceOf[JobLogs.Streaming])
    }

  private def streamingLines(logs: JobLogs) =
    logs match {
      case JobLogs.Streaming(lines) => ZIO.succeed(lines)
      case other                    => ZIO.fail(new Exception(s"expected a stream, got $other"))
    }

  // End-to-end for `progressStream`: submit → `currentChannel.locally` → a job bar publishes into the per-job channel →
  // the stream emits its snapshot → the job completes → `interruptWhen(promise)` closes the stream. We wait for a bar
  // frame *before* releasing the job (deterministic — otherwise the job could finish and drop the bar before the
  // subscriber observes it), then assert the stream ended on completion. Global-gauge merge is None here (the suite's
  // `ProgressDisplay.make` has no global channel), so this covers the `(None, Some(job))` path + the completion halt.
  private def testProgressStreamTailsLiveJobAndCloses =
    test("progressStream emits a running job's bar snapshots and closes when it finishes") {
      for {
        _      <- deleteAllJobRuns
        runner <- ZIO.service[JobRunner]
        gate   <- Promise.make[Nothing, Unit]
        id <- runner.submit(
          kind = JobKind.MatchRef,
          clubIdOption = None,
          params = None,
          trigger = RunTrigger.Cli,
          effect = _ =>
            ZIO.scoped {
              for {
                bar <- ProgressDisplay.progressBar
                _   <- bar.print(1, 2, "working")
                _   <- gate.await // stay Running until the subscriber has seen the bar frame
              } yield ()
            }
        )
        streamOption <- runner.progressStream(id)
        stream       <- ZIO.fromOption(streamOption).orElseFail(new Exception("expected a live progress stream"))
        seen         <- Promise.make[Nothing, Unit]
        framesRef    <- Ref.make(List.empty[String])
        collect <- stream
          .runForeach(f => framesRef.update(f :: _) *> ZIO.whenDiscard(f.contains("working"))(seen.succeed(()).unit))
          .fork
        _      <- seen.await.timeoutFail(new Exception("no bar frame observed"))(10.seconds)
        _      <- gate.succeed(())
        _      <- awaitStatus(runner, id)
        _      <- collect.join // returns only if the stream ended — proves close-on-completion
        frames <- framesRef.get
      } yield assertTrue(frames.exists(_.contains("\"text\":\"working\"")))
    }

  private def testProgressStreamUnknownReturnsNone = test("progressStream returns None for unknown id") {
    for {
      runner <- ZIO.service[JobRunner]
      result <- runner.progressStream(JobRunId.wrap("does-not-exist"))
    } yield assertTrue(result.isEmpty)
  }

  private def testLogStreamTailsLiveJob = test("logStream tails a running job and closes when it finishes") {
    for {
      _      <- deleteAllJobRuns
      runner <- ZIO.service[JobRunner]
      gate   <- Promise.make[Nothing, Unit]
      // The job logs a line, then blocks on the gate so it stays Running while we subscribe.
      id <- runner.submit(
        kind = JobKind.MatchRef,
        clubIdOption = None,
        params = None,
        trigger = RunTrigger.Cli,
        effect = _ => ZIO.logInfo("streaming line") *> gate.await
      )
      logs    <- runner.logStream(id)
      stream  <- streamingLines(logs)
      collect <- stream.runCollect.fork
      _       <- gate.succeed(())
      _       <- awaitStatus(runner, id)
      lines   <- collect.join.map(_.toList)
    } yield assertTrue(lines.exists(_.contains("streaming line")))
  }

  // Offset-incremental tail: a line written across two appends (no newline on the first) must be buffered and emitted
  // once complete, never as a torn fragment. Drives `FileTail` directly with a hand-built completions map so we control
  // the partial-then-complete timing; an uncompleted promise keeps the job "live" until we flip it terminal.
  private def testLogStreamCarriesPartialLineAcrossTicks =
    test("FileTail buffers a line split across two appends and emits it exactly once") {
      for {
        dir <- ZIO.attempt(Files.createTempDirectory("ccas-filetail-partial"))
        jobId = JobRunId.wrap("partial-line-job")
        path  = dir.resolve(s"${JobRunId.unwrap(jobId)}.log")
        promise <- Promise.make[Nothing, Unit]
        ref     <- Ref.make(Map(jobId -> promise)) // present + uncompleted => treated as live
        tail = new FileTail(dir, ref, 20.millis) // small poll interval for a fast, deterministic test
        collect <- tail.subscribe(jobId).runCollect.fork
        _       <- appendBytes(path, "hello".getBytes(StandardCharsets.UTF_8)) // no trailing newline: stays buffered
        _     <- ZIO.sleep(200.millis) // > pollInterval: a tick observes the partial
        _     <- appendBytes(path, " world\n".getBytes(StandardCharsets.UTF_8))
        _     <- ZIO.sleep(200.millis) // let a live tick emit the joined line before we flip terminal
        _     <- promise.succeed(())   // job now terminal => stream drains and ends
        lines <- collect.join.map(_.toList)
      } yield assertTrue(lines == List("hello world"))
    }

  // A multibyte UTF-8 char (é = 0xC3 0xA9) split across two appends must decode whole. Proves the byte-offset tail
  // never tears a char at a read boundary: splitting on the '\n' byte (0x0A, which never appears mid-sequence) always
  // lands on a char boundary, so the half-char stays buffered until its second byte arrives.
  private def testLogStreamJoinsMultibyteCharAcrossTicks =
    test("FileTail joins a multibyte UTF-8 char split across two appends") {
      for {
        dir <- ZIO.attempt(Files.createTempDirectory("ccas-filetail-multibyte"))
        jobId = JobRunId.wrap("multibyte-line-job")
        path  = dir.resolve(s"${JobRunId.unwrap(jobId)}.log")
        promise <- Promise.make[Nothing, Unit]
        ref     <- Ref.make(Map(jobId -> promise))
        tail = new FileTail(dir, ref, 20.millis)
        collect <- tail.subscribe(jobId).runCollect.fork
        _       <- appendBytes(path, Array[Byte]('x'.toByte, 0xC3.toByte))  // "x" + lead byte of é, no newline
        _       <- ZIO.sleep(200.millis)
        _       <- appendBytes(path, Array[Byte](0xA9.toByte, '\n'.toByte)) // trailing byte of é + newline
        _       <- ZIO.sleep(200.millis)
        _       <- promise.succeed(())
        lines   <- collect.join.map(_.toList)
      } yield assertTrue(lines == List("x\u00e9")) // "x" + e-acute (U+00E9), decoded from bytes 0xC3 0xA9
    }

  // Club names carry Chinese (3-byte UTF-8) and emoji (4-byte UTF-8 / surrogate pair) glyphs, so log lines do too.
  // Split a line right through the middle of the 4-byte emoji (after only 2 of its bytes) across two appends: the tail
  // must still emit the line whole. Worst case for the byte-offset reader \u2014 the torn fragment is wider than the 2-byte
  // \u00e9 case and the break lands deep inside the sequence.
  private def testLogStreamReassemblesCjkAndEmojiTornMidChar =
    test("FileTail reassembles a Chinese + emoji line torn mid-emoji across appends") {
      val line =
        "\u4e2d\u6587\ud83d\ude00" // U+4E2D U+6587 (3-byte CJK each) + grinning-face emoji U+1F600 (4-byte / surrogate pair)
      val bytes = line.getBytes(StandardCharsets.UTF_8) // 10 bytes total: 3 + 3 + 4
      for {
        dir <- ZIO.attempt(Files.createTempDirectory("ccas-filetail-cjk"))
        jobId = JobRunId.wrap("cjk-emoji-job")
        path  = dir.resolve(s"${JobRunId.unwrap(jobId)}.log")
        promise <- Promise.make[Nothing, Unit]
        ref     <- Ref.make(Map(jobId -> promise))
        tail = new FileTail(dir, ref, 20.millis)
        collect <- tail.subscribe(jobId).runCollect.fork
        _       <- appendBytes(path, bytes.slice(0, 8)) // \u4e2d\u6587 + first 2 of the emoji's 4 bytes, no newline
        _       <- ZIO.sleep(200.millis)
        _     <- appendBytes(path, bytes.slice(8, bytes.length) ++ Array('\n'.toByte)) // last 2 emoji bytes + newline
        _     <- ZIO.sleep(200.millis)
        _     <- promise.succeed(())
        lines <- collect.join.map(_.toList)
      } yield assertTrue(lines == List(line))
    }

  // Append raw bytes, flushing synchronously (open/write/close per call), so the on-disk state is settled before the
  // next poll observes it.
  private def appendBytes(path: Path, bytes: Array[Byte]): ZIO[Any, Throwable, Unit] =
    ZIO.attemptBlocking {
      Files.write(path, bytes, StandardOpenOption.CREATE, StandardOpenOption.APPEND)
      ()
    }

  private def testRecentJobsOrdered = test("recentJobs returns ordered list") {
    for {
      _      <- deleteAllJobRuns
      runner <- ZIO.service[JobRunner]
      id1    <- runner.submit(JobKind.MatchRef, None, None, RunTrigger.Cli, _ => ZIO.unit)
      _      <- awaitStatus(runner, id1)
      id2    <- runner.submit(JobKind.MatchRef, None, None, RunTrigger.Cli, _ => ZIO.unit)
      _      <- awaitStatus(runner, id2)
      // Poll until all follow-up jobs settle (no Running jobs remain)
      _ <- runner.recentJobs(50).repeatUntil(_.forall(_.status != JobRunStatus.Running))
        .timeoutFail(new Exception("Follow-up jobs did not settle"))(10.seconds)
      recent <- runner.recentJobs(50)
    } yield assertTrue(
      recent.size >= 2,
      recent.head.startedAt.isAfter(recent.last.startedAt) || recent.head.startedAt == recent.last.startedAt
    )
  }
}
