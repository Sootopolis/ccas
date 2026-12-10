package ccas.server

import com.augustnagro.magnum.sql
import zio.{RIO, UIO, URIO, ZIO, ZLayer}
import zio.stream.ZStream
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault, ZTestLogger}

import ccas.analysis.tables.{AppSetting, Club, RunTrigger}
import ccas.analysis.tables.subtypes.JobRunId
import ccas.api.misc.subtypes.ClubId
import ccas.server.jobs.{JobEffect, JobKind, JobLogs, JobRun, JobRunner}
import ccas.utils.ProgressDisplay
import ccas.utils.client.{BodyStore, ChessComClient, TestChessComClientSupport}
import ccas.utils.config.Settings
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient}
import ccas.utils.sql.PostgresClient.connectZIO

/** Covers the composition in `CcasServer.retentionPass` rather than any step on its own: that both sweeps and the
  * settings check (#604) run in one pass, the cheap-and-bounded sweep first and the table sweep last; that a failing
  * step is logged and does not end the pass; and that neither sweep's failure can skip the other (#244).
  */
object TestRetentionPass extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = suite("TestRetentionPass")(
    testPassRunsBothHalvesFileSweepFirst,
    testTableHalfFailureStillRunsTheFileSweep,
    testFileHalfDefectStillRunsTheTableSweep,
    testPassWarnsAboutAnUnknownSettingKey,
    testSettingsCheckFailureDoesNotFailThePass
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock

  private def testPassRunsBothHalvesFileSweepFirst =
    test("one pass sweeps job logs and then the API-diagnostics tables") {
      for {
        _    <- CcasServer.retentionPass
        logs <- sweepLines
        fileIdx  = logs.indexWhere(_.contains("job log(s)"))
        tableIdx = logs.indexWhere(_.contains("cache rows"))
      } yield assertTrue(fileIdx >= 0, tableIdx >= 0, fileIdx < tableIdx)
    }.provide(
      FreshSchemaLayer(schema = "test_retention_pass_both", onInit = ServerTables.ensureTables),
      liveJobRunner,
      ZTestLogger.default
    )

  /** The table half needs `api_response_cache`; this schema deliberately holds only what `JobRunner` itself does, so
    * `Tables.retentionSweep` fails on a missing relation with no stubbing.
    */
  private def testTableHalfFailureStillRunsTheFileSweep =
    test("a failing table sweep is logged and does not skip the job-log sweep or end the pass") {
      for {
        exit <- CcasServer.retentionPass.exit
        logs <- sweepLines
        errs <- loggedMessages("Retention sweep failed")
      } yield assertTrue(exit.isSuccess, logs.exists(_.contains("job log(s)")), errs.nonEmpty)
    }.provide(
      FreshSchemaLayer(
        schema = "test_retention_pass_broken",
        onInit = (Club.createTable *> JobRun.createTable *> AppSetting.createTable).unit
      ),
      liveJobRunner,
      ZTestLogger.default
    )

  /** `sweepLogs` absorbs its own failures, so only a defect can reach the job-log half's guard — hence a dying stub
    * where the table half gets a broken schema.
    */
  private def testFileHalfDefectStillRunsTheTableSweep =
    test("a job-log sweep that dies is logged and does not skip the table sweep or end the pass") {
      for {
        exit <- CcasServer.retentionPass.exit
        logs <- sweepLines
        errs <- loggedMessages("Job-log sweep failed")
      } yield assertTrue(exit.isSuccess, logs.exists(_.contains("cache rows")), errs.nonEmpty)
    }.provide(
      FreshSchemaLayer(schema = "test_retention_pass_dying", onInit = ServerTables.ensureTables),
      ZLayer.succeed[JobRunner](DyingJobRunner),
      ZTestLogger.default
    )

  private def testPassWarnsAboutAnUnknownSettingKey =
    test(
      "a pass warns about an app_setting row with an unknown key, naming the known settings, before the table sweep"
    ) {
      for {
        _    <- connectZIO(sql"INSERT INTO app_setting (key, value) VALUES ('cache_retention_day', '14')".update.run())
        _    <- CcasServer.retentionPass
        logs <- allMessages
        isWarning = (line: String) => line.contains("'cache_retention_day' = '14' is not a known setting")
        warns     = logs.filter(isWarning)
        warnIdx   = logs.indexWhere(isWarning)
        tableIdx  = logs.indexWhere(_.contains("cache rows"))
      } yield assertTrue(
        warns.size == 1,
        warns.headOption.exists(warning => AppSetting.Key.names.forall(warning.contains)),
        tableIdx >= 0,
        warnIdx < tableIdx
      )
    }.provide(
      FreshSchemaLayer(schema = "test_retention_pass_unknown_setting", onInit = ServerTables.ensureTables),
      liveJobRunner,
      ZTestLogger.default
    )

  /** With no `app_setting` table both sweeps fail to read their windows too, so this asserts only the check's own
    * guard, which is what keeps a failed check from skipping the table sweep after it.
    */
  private def testSettingsCheckFailureDoesNotFailThePass =
    test("a failing settings check is logged and does not fail the pass") {
      for {
        exit <- CcasServer.retentionPass.exit
        errs <- loggedMessages("Settings check failed")
      } yield assertTrue(exit.isSuccess, errs.nonEmpty)
    }.provide(
      FreshSchemaLayer(
        schema = "test_retention_pass_no_settings",
        onInit = (Club.createTable *> JobRun.createTable).unit
      ),
      liveJobRunner,
      ZTestLogger.default
    )

  private val allMessages = ZTestLogger.logOutput.map(_.map(_.message()))

  private def isSweepLine(line: String) = line.startsWith("Retention sweep:")

  private val sweepLines = allMessages.map(_.filter(isSweepLine))

  private def loggedMessages(fragment: String) = allMessages.map(_.filter(_.contains(fragment)))

  // `ProgressDisplay.make` installs no ZLogger of its own, so the sweep's lines reach `ZTestLogger` (see TestJobRunner).
  private val liveJobRunner =
    ZLayer.makeSome[PostgresClient & BodyStore, JobRunner](
      TestChessComClientSupport.dummyLayer,
      ZLayer.succeed(ProgressDisplay.make(enabled = false)),
      JobRunner.live,
      Settings.live
    )

  private object DyingJobRunner extends JobRunner {
    private def unused: Nothing = throw new NotImplementedError("TestRetentionPass drives sweepLogs only")

    override def sweepLogs: URIO[PostgresClient, Int] = ZIO.die(new RuntimeException("simulated job-log sweep defect"))

    override def submit(
      kind: JobKind,
      clubIdOption: Option[ClubId],
      params: Option[String],
      trigger: RunTrigger,
      effect: JobEffect
    ): RIO[PostgresClient, JobRunId] = unused

    override def status(id: JobRunId): RIO[PostgresClient, Option[JobRun]] = unused
    override def cancel(id: JobRunId): UIO[Boolean]                        = unused
    override def interruptAll: UIO[Unit]                                   = unused
    override def recentJobs(limit: Int): RIO[PostgresClient, List[JobRun]] = unused

    override def logStream(id: JobRunId): RIO[PostgresClient, JobLogs] = unused

    override def progressStream(id: JobRunId): RIO[PostgresClient, Option[ZStream[Any, Throwable, String]]] = unused
  }
}
