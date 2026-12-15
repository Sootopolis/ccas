package ccas.utils.sql

import java.sql.SQLException
import java.time.{Instant, LocalDateTime, ZoneOffset}
import java.util.concurrent.atomic.AtomicInteger

import com.augustnagro.magnum.{sql, DbCon}
import zio.{durationInt, Promise, Scope, ZIO}
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault}

import ccas.analysis.tables.RunTrigger
import ccas.analysis.tables.subtypes.JobRunId
import ccas.server.ServerTables
import ccas.server.jobs.{JobKind, JobRun, JobRunStatus}
import ccas.utils.sql.FailStatementDataSource.Stage
import ccas.utils.sql.PostgresClient.{connectZIO, withTransaction}

object TestWithTransaction extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = suite("TestWithTransaction")(
    testCommitOnSuccess,
    testRollbackOnSqlException,
    testRollbackOnZioFail,
    testRollbackOnDefect,
    testConnectionSharing,
    testConnectionFailureIsTyped,
    testTransientConnectionFailureRetries,
    testAbandonedTransactionReleasesLocks,
    testIdleEndedTransactionReruns,
    testWithTransactionLimitsIdle,
    testTransactLimitsIdle,
    testIdleLimitEndsWithTransaction
  ).provideShared(
    FreshSchemaLayer(schema = Schema, onInit = ServerTables.ensureTables)
  ) @@ TestAspect.sequential

  private val Schema = "test_with_tx"

  private val t0: Instant = LocalDateTime.of(2025, 6, 1, 0, 0).toInstant(ZoneOffset.UTC)

  private val idA = JobRunId.wrap("tx-test-a")
  private val idB = JobRunId.wrap("tx-test-b")

  private val runA = JobRun(idA, JobKind.Recruitment, None, RunTrigger.Cli, JobRunStatus.Running, None, t0, None, None)
  private val runB = JobRun(idB, JobKind.Membership, None, RunTrigger.Cli, JobRunStatus.Running, None, t0, None, None)

  private val deleteAll = TestDbCleanup.clearJobRuns

  // --- Tests ---

  private def testCommitOnSuccess = test("commit on success: both inserts are visible") {
    for {
      _ <- deleteAll
      _ <- withTransaction(JobRun.insert(runA) *> JobRun.insert(runB))
      a <- JobRun.selectId(idA)
      b <- JobRun.selectId(idB)
    } yield assertTrue(
      a.isDefined,
      b.isDefined
    )
  }

  private def testRollbackOnSqlException = test("rollback on SQLException: first insert is undone") {
    for {
      _      <- deleteAll
      result <- withTransaction(JobRun.insert(runA) *> JobRun.insert(runA)).exit
      a      <- JobRun.selectId(idA)
    } yield assertTrue(
      result.isFailure,
      a.isEmpty
    )
  }

  private def testRollbackOnZioFail = test("rollback on ZIO.fail: first insert is undone") {
    for {
      _      <- deleteAll
      result <- withTransaction(JobRun.insert(runA) *> ZIO.fail(new SQLException("simulated"))).exit
      a      <- JobRun.selectId(idA)
    } yield assertTrue(
      result.isFailure,
      a.isEmpty
    )
  }

  private def testRollbackOnDefect = test("rollback on defect: first insert is undone") {
    for {
      _      <- deleteAll
      result <- withTransaction(JobRun.insert(runA) *> ZIO.die(new RuntimeException("boom"))).exit
      a      <- JobRun.selectId(idA)
    } yield assertTrue(
      result.isFailure,
      a.isEmpty
    )
  }

  private def testConnectionSharing = test("connectZIO calls inside withTransaction share one connection") {
    for {
      _ <- deleteAll
      a <- withTransaction(JobRun.insert(runA) *> JobRun.selectId(idA))
    } yield assertTrue(
      a.isDefined,
      a.get.id == idA
    )
  }

  private def testConnectionFailureIsTyped =
    test("a Connection method that fails inside withTransaction fails with its SQLException, not a defect") {
      for {
        _                <- deleteAll
        (client, failDs) <- failingPrepare(_ => true, sqlState = "42501")
        result           <- client.withTransaction(JobRun.insert(runA)).exit
      } yield assertTrue(
        failDs.fired,
        result.causeOption.flatMap(_.failureOption).map(_.getSQLState).contains("42501")
      )
    }

  private def testTransientConnectionFailureRetries =
    test("a transient Connection failure partway through withTransaction reruns the whole transaction") {
      val inserts = new AtomicInteger(0)
      for {
        _ <- deleteAll
        (client, failDs) <- failingPrepare(
          sql => sql.startsWith("INSERT INTO job_run ") && inserts.incrementAndGet() == 2,
          sqlState = "08003"
        )
        _ <- client.withTransaction(JobRun.insert(runA) *> JobRun.insert(runB))
        a <- JobRun.selectId(idA)
        b <- JobRun.selectId(idB)
      } yield assertTrue(
        failDs.fired,
        a.isDefined,
        b.isDefined
      )
    } @@ TestAspect.withLiveClock

  // The incident in #643: a retry blocked on its own first attempt, whose connection had dropped mid-transaction.
  private def testAbandonedTransactionReleasesLocks =
    test("a transaction its client stops talking to is ended by the server, releasing its locks") {
      ZIO.scoped {
        for {
          _         <- deleteAll
          client    <- shortTimeoutPool(size = 2)
          locked    <- Promise.make[Nothing, Unit]
          abandoned <- client.withTransaction(JobRun.insert(runA) *> locked.succeed(()) *> ZIO.never).fork
          _         <- locked.await
          inserted  <- client.withTransaction(JobRun.insert(runA)).timeout(5.seconds)
          _         <- abandoned.interrupt
          a         <- JobRun.selectId(idA)
        } yield assertTrue(
          inserted.contains(1),
          a.isDefined
        )
      }
    } @@ TestAspect.withLiveClock

  private def testIdleEndedTransactionReruns = test("a transaction the server ends for idling is rerun whole") {
    val attempts = new AtomicInteger(0)
    ZIO.scoped {
      for {
        _      <- deleteAll
        client <- shortTimeoutPool(size = 1)
        _ <- client.withTransaction {
          for {
            _ <- JobRun.insert(runA)
            _ <- ZIO.whenDiscard(attempts.incrementAndGet() == 1)(ZIO.sleep(2500.millis))
            _ <- JobRun.insert(runB)
          } yield ()
        }
        a <- JobRun.selectId(idA)
        b <- JobRun.selectId(idB)
      } yield assertTrue(
        attempts.get == 2,
        a.isDefined,
        b.isDefined
      )
    }
  } @@ TestAspect.withLiveClock

  private def testWithTransactionLimitsIdle =
    test("withTransaction limits its idle time to half the socket timeout") {
      ZIO.scoped {
        for {
          client <- shortTimeoutPool(size = 1)
          limit  <- client.withTransaction(connectZIO(readIdleLimit))
        } yield assertTrue(limit == "1s")
      }
    }

  private def testTransactLimitsIdle = test("transact limits its idle time to half the socket timeout") {
    ZIO.scoped {
      for {
        client <- shortTimeoutPool(size = 1)
        limit  <- client.transact(readIdleLimit)
      } yield assertTrue(limit == "1s")
    }
  }

  // A pooled server connection serves other clients next, and must not carry the limit to them.
  private def testIdleLimitEndsWithTransaction = test("the idle limit ends with its transaction") {
    ZIO.scoped {
      for {
        client <- shortTimeoutPool(size = 1)
        before <- client.connect(readIdleLimit)
        inside <- client.withTransaction(connectZIO(readIdleLimit))
        after  <- client.connect(readIdleLimit)
      } yield assertTrue(
        inside == "1s",
        after == before
      )
    }
  }

  // --- Helpers ---

  private def readIdleLimit(using DbCon): String =
    sql"SELECT current_setting('idle_in_transaction_session_timeout')".query[String].run().head

  /** A pool of `size` connections on this suite's schema, whose 2-second socket timeout gives a 1-second idle limit. */
  private def shortTimeoutPool(size: Int): ZIO[Scope, Throwable, PostgresClient] =
    for {
      config <- TestDatabases.configured
      pool = config.pool.copy(socketTimeoutSeconds = 2, maximumPoolSize = size, minimumIdle = 0)
      client <- PostgresClient.make(config.copy(pool = pool), schema = Some(Schema), onInit = ZIO.unit)
    } yield client

  /** A client on the test database whose first `prepareStatement` of SQL `matches` picks throws a SQLException with
    * `sqlState`, and its data source: a failure in a `Connection` method, which `withTransaction`'s proxy calls
    * through, unlike one in a `PreparedStatement`.
    */
  private def failingPrepare(
    matches: String => Boolean,
    sqlState: String
  ): ZIO[PostgresClient, Nothing, (PostgresClient, FailStatementDataSource)] =
    ZIO.serviceWith[PostgresClient](FailStatementDataSource.rig(_, matches, Stage.Prepare, sqlState))
}
