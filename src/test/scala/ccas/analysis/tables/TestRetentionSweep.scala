package ccas.analysis.tables

import java.time.{Duration, Instant, LocalDateTime, ZoneOffset}

import zio.durationInt
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault, ZTestLogger}

import ccas.utils.client.{ApiResponseBody, ApiResponseCache, BodyUpload}
import ccas.utils.sql.FreshSchemaLayer

/** Retention lives in its own schema on purpose: `retentionSweep` deletes every row past the retention window, which
  * in a shared suite would reach across into another test's fixtures depending on list order.
  */
object TestRetentionSweep extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = suite("TestRetentionSweep")(
    testEnsureTablesLeavesRetentionToTheSweep,
    testObjectSweepReport,
    testSkippedObjectSweepReport
  ).provideShared(
    FreshSchemaLayer(schema = "test_retention_sweep", onInit = Tables.ensureTables)
  ) @@ TestAspect.sequential

  private val url  = "https://api.chess.com/pub/club/stale-test"
  private val body = """{"name":"stale-only-body"}"""

  // Far outside any retention window, so the sweep's own cutoff is the only thing under test.
  private val staleAt: Instant =
    LocalDateTime.of(2025, 6, 1, 0, 0).toInstant(ZoneOffset.UTC).minus(Duration.ofDays(400))

  private def testEnsureTablesLeavesRetentionToTheSweep =
    test("ensureTables leaves expired rows alone; retentionSweep removes them") {
      for {
        _ <- ApiResponseCache.upsertWithBody(
          url = url,
          body = body,
          etag = None,
          lastModified = None,
          maxAgeSeconds = None,
          contentType = None,
          fetchedAt = staleAt,
          upload = BodyUpload.IfUnstored
        )
        _           <- Tables.ensureTables
        afterEnsure <- ApiResponseCache.lookupMeta(url)
        _           <- Tables.retentionSweep
        afterSweep  <- ApiResponseCache.lookupMeta(url)
      } yield assertTrue(afterEnsure.isDefined, afterSweep.isEmpty)
      // Live clock: `retentionSweep` derives its cutoff from `Clock.instant`, and the default TestClock sits at the
      // epoch, which makes every row look fresh.
    } @@ TestAspect.withLiveClock

  private def testObjectSweepReport =
    test("the object sweep's report tells what had no pointer row apart from what was deleted") {
      // #664: a store refusing deletes must not read as a store with nothing to collect.
      val swept = ApiResponseBody.ObjectSweep.Swept(listed = 37408, unnamed = 3150, deleted = 0)
      for {
        _      <- Tables.logObjectSweep(2.seconds, swept)
        output <- ZTestLogger.logOutput
        messages = output.map(_.message())
      } yield assertTrue(
        messages.exists(_.startsWith("Object sweep: 3150 of 37408 body objects had no pointer row; 0 deleted in "))
      )
    }

  private def testSkippedObjectSweepReport =
    test("a skipped object sweep names both databases and the marker to delete") {
      val skipped = ApiResponseBody.ObjectSweep.NotOwner(owner = "1/production", database = "2/rehearsal")
      for {
        _      <- Tables.logObjectSweep(2.seconds, skipped)
        output <- ZTestLogger.logOutput
        message = output.map(_.message()).find(_.startsWith("Object sweep skipped")).getOrElse("")
      } yield assertTrue(
        message.contains("database 1/production"),
        message.contains("(2/rehearsal)"),
        message.contains("delete the store's owner marker")
      )
    }
}
