package ccas.utils.client

import java.time.Instant

import com.augustnagro.magnum.sql
import org.postgresql.util.PSQLState
import zio.*
import zio.http.Response
import zio.test.*

import ccas.analysis.tables.Tables
import ccas.utils.ProgressDisplay
import ccas.utils.client.TestChessComClientSupport.{given, *}
import ccas.utils.config.Settings
import ccas.utils.sql.{FailOnceDataSource, FailStatementDataSource, FreshSchemaLayer, HoldDataSource, PostgresClient}
import ccas.utils.sql.PostgresClient.connectZIO

object TestChessComClientPersistence extends ZIOSpecDefault {

  override def spec: Spec[TestEnvironment, Any] = suite("TestChessComClientPersistence")(
    suitePersistStats.provideShared(FreshSchemaLayer("test_client_persistence", Tables.ensureTables)),
    // A schema of its own: a starting client takes up the newest pace in the table, whichever test wrote it.
    suitePace.provideShared(FreshSchemaLayer("test_client_pace", Tables.ensureTables))
  ) @@ TestAspect.withLiveClock @@ TestAspect.timeout(15.seconds)

  private val config = ChessComClient.ThrottleConfig(
    maxInFlight = 8,
    minRequestDelayMs = 100,
    paceHold = 30.minutes,
    maxBlock = 30.minutes,
    serialAfterRefusals = 1,
    max429Retries = 5,
    connectionRetryBase = 1.second,
    maxConnectionRetries = 3,
    serverErrorRetryBase = 1.second,
    maxServerErrorRetries = 4
  )

  private def makeFlushContext(
    appLabel: String,
    statsRef: Ref[ClientStatsAccumulator],
    pgClient: PostgresClient
  ): ZIO[Any, Nothing, ClientStatsFlushContext] =
    for {
      configIdRef    <- Ref.make(Option.empty[Long])
      lastFlushedRef <- Ref.make(ClientStatsAccumulator())
      startedAt      <- ZIO.succeed(Instant.now())
      pacerRef       <- Ref.make(RequestPacer.start(config.pacing))
    } yield ClientStatsFlushContext(
      sessionId = s"test-$appLabel",
      appLabel = appLabel,
      startedAt = startedAt,
      statsRef = statsRef,
      configIdRef = configIdRef,
      config = config,
      pacerRef = pacerRef,
      pgClient = pgClient,
      lastFlushedRef = lastFlushedRef
    )

  private def rowOf(ctx: ClientStatsFlushContext): ZIO[PostgresClient, Throwable, Option[ClientStats]] =
    ClientStats.selectRecent(ctx.startedAt.minusSeconds(60)).map(_.find(_.appLabel == ctx.appLabel))

  // Longer than `completed_at`'s resolution, so a second write would show in it.
  private val pause = ZIO.sleep(5.millis)

  private def suitePersistStats = suite("persistStats")(
    test("a flush with unchanged totals writes nothing, so completed_at stays put") {
      for {
        pgClient <- ZIO.service[PostgresClient]
        statsRef <- Ref.make(ClientStatsAccumulator().copy(requests = 2, successes = 2, activeMs = 200))
        ctx      <- makeFlushContext("test-unchanged", statsRef, pgClient)
        _        <- ClientStatsPersistence.persistStats(ctx)
        first    <- rowOf(ctx)
        _        <- pause
        _        <- ClientStatsPersistence.persistStats(ctx)
        second   <- rowOf(ctx)
      } yield assertTrue(
        first.isDefined,
        second.map(_.completedAt) == first.map(_.completedAt)
      )
    },
    test("a change after a skipped flush is written") {
      for {
        pgClient <- ZIO.service[PostgresClient]
        statsRef <- Ref.make(ClientStatsAccumulator().copy(requests = 2, successes = 2, activeMs = 200))
        ctx      <- makeFlushContext("test-change-after-skip", statsRef, pgClient)
        _        <- ClientStatsPersistence.persistStats(ctx)
        first    <- rowOf(ctx)
        _        <- ClientStatsPersistence.persistStats(ctx)
        _        <- pause
        _        <- statsRef.update(_.copy(requests = 3))
        _        <- ClientStatsPersistence.persistStats(ctx)
        second   <- rowOf(ctx)
      } yield assertTrue(
        second.exists(_.requests == 3L),
        second.map(_.completedAt) != first.map(_.completedAt)
      )
    },
    test("the final flush writes nothing when the totals are unchanged") {
      for {
        pgClient <- ZIO.service[PostgresClient]
        statsRef <- Ref.make(ClientStatsAccumulator().copy(requests = 2, successes = 2, activeMs = 200))
        ctx      <- makeFlushContext("test-final-unchanged", statsRef, pgClient)
        _        <- ClientStatsPersistence.persistStats(ctx)
        first    <- rowOf(ctx)
        _        <- pause
        _        <- ClientStatsPersistence.finalFlush(ctx)
        second   <- rowOf(ctx)
      } yield assertTrue(
        first.isDefined,
        second.map(_.completedAt) == first.map(_.completedAt)
      )
    },
    test("the final flush writes totals that changed since the last flush") {
      for {
        pgClient <- ZIO.service[PostgresClient]
        statsRef <- Ref.make(ClientStatsAccumulator().copy(requests = 2, successes = 2, activeMs = 200))
        ctx      <- makeFlushContext("test-final-changed", statsRef, pgClient)
        _        <- ClientStatsPersistence.persistStats(ctx)
        _        <- statsRef.update(_.copy(requests = 9))
        _        <- ClientStatsPersistence.finalFlush(ctx)
        row      <- rowOf(ctx)
      } yield assertTrue(row.exists(_.requests == 9L))
    },
    test("a failed write is retried on the next flush though nothing changed") {
      for {
        pgClient <- ZIO.service[PostgresClient]
        statsRef <- Ref.make(ClientStatsAccumulator().copy(requests = 2, successes = 2, activeMs = 200))
        ctx      <- makeFlushContext("test-failed-write", statsRef, pgClient)
        // The first flush also resolves the config, so the rigged connection below fails the upsert itself.
        _ <- ClientStatsPersistence.persistStats(ctx)
        _ <- statsRef.update(_.copy(requests = 3))
        rigged = ctx.copy(pgClient = FailOnceDataSource.rig(base = pgClient, transient = false)._1)
        _           <- ClientStatsPersistence.persistStats(rigged)
        afterFailed <- rowOf(ctx)
        _           <- ClientStatsPersistence.persistStats(rigged)
        afterRetry  <- rowOf(ctx)
      } yield assertTrue(
        afterFailed.exists(_.requests == 2L),
        afterRetry.exists(_.requests == 3L)
      )
    },
    test("time at one request at a time alone writes nothing, so it cannot keep the compute awake") {
      for {
        pgClient <- ZIO.service[PostgresClient]
        statsRef <- Ref.make(ClientStatsAccumulator().copy(requests = 2, successes = 2, activeMs = 200))
        ctx      <- makeFlushContext("test-one-at-a-time", statsRef, pgClient)
        at       <- now
        _        <- ctx.pacerRef.update(refusedAt(_, at - 100_000))
        _        <- ClientStatsPersistence.persistStats(ctx)
        first    <- rowOf(ctx)
        _        <- pause
        _        <- ClientStatsPersistence.persistStats(ctx)
        second   <- rowOf(ctx)
      } yield assertTrue(
        first.exists(row => row.oneAtATimeMs >= 100_000L && row.oneAtATimeMs < 120_000L),
        second.map(_.completedAt) == first.map(_.completedAt)
      )
    },
    test("repeated flushes upsert a single cumulative row") {
      for {
        pgClient <- ZIO.service[PostgresClient]
        statsRef <- Ref.make(
          ClientStatsAccumulator().copy(
            requests = 5,
            successes = 4,
            failures = 1,
            activeMs = 500
          )
        )
        ctx       <- makeFlushContext("test-upsert", statsRef, pgClient)
        _         <- ClientStatsPersistence.persistStats(ctx)
        configId1 <- ctx.configIdRef.get
        // Second flush after more requests: should UPDATE the same row
        _ <- statsRef.update {
          _.copy(
            requests = 12,
            successes = 11,
            activeMs = 1200
          )
        }
        _         <- ClientStatsPersistence.persistStats(ctx)
        configId2 <- ctx.configIdRef.get
        recent    <- ClientStats.selectRecent(ctx.startedAt.minusSeconds(60))
        rows = recent.filter(_.appLabel == "test-upsert")
      } yield assertTrue(
        configId1.isDefined,
        configId2 == configId1,
        rows.size == 1,
        rows(0).requests == 12L,
        rows(0).successes == 11L,
        rows(0).activeMs == 1200L,
        rows(0).configId == configId1.get
      )
    },
    test("flush does not mutate the stats accumulator") {
      for {
        pgClient <- ZIO.service[PostgresClient]
        statsRef <- Ref.make(
          ClientStatsAccumulator().copy(requests = 3, successes = 3, activeMs = 300)
            .updatePeak(5).recordLatency(100).recordLatency(200)
        )
        ctx <- makeFlushContext("test-no-mutate", statsRef, pgClient)
        _   <- ClientStatsPersistence.persistStats(ctx)
        s   <- statsRef.get
      } yield assertTrue(
        s.peakConcurrent == 5,
        s.latencyMinMs == 100L,
        s.latencyMaxMs == 200L,
        s.latencyBuckets == Vector(0L, 0L, 1L, 1L, 0L, 0L),
        s.requests == 3L,
        s.successes == 3L
      )
    },
    test("ensureConfig deduplicates identical configs") {
      val cc = {
        val c = ClientConfig(
          configId = 0L,
          configHash = "",
          maxInFlight = 99,
          minRequestDelayMs = 500,
          paceHoldMins = 88,
          maxBlockMins = 77,
          serialAfterRefusals = 33,
          max429Retries = 22,
          connectionRetryBaseSecs = 66,
          maxConnectionRetries = 55,
          serverErrorRetryBaseSecs = 44,
          maxServerErrorRetries = 11
        )
        c.copy(configHash = c.computeHash)
      }
      for {
        id1 <- ClientConfig.ensureConfig(cc)
        id2 <- ClientConfig.ensureConfig(cc)
      } yield assertTrue(id1 == id2)
    },
    test("separate sessions with same config reuse existing config row") {
      for {
        pgClient <- ZIO.service[PostgresClient]
        stats1   <- Ref.make(ClientStatsAccumulator().copy(requests = 3, successes = 3, activeMs = 300))
        ctx1     <- makeFlushContext("test-dedup-1", stats1, pgClient)
        _        <- ClientStatsPersistence.persistStats(ctx1)
        cid1     <- ctx1.configIdRef.get
        stats2   <- Ref.make(ClientStatsAccumulator().copy(requests = 7, successes = 7, activeMs = 700))
        ctx2     <- makeFlushContext("test-dedup-2", stats2, pgClient)
        _        <- ClientStatsPersistence.persistStats(ctx2)
        cid2     <- ctx2.configIdRef.get
      } yield assertTrue(
        cid1.isDefined,
        cid2 == cid1
      )
    },
    test("a session with a different config gets a config row of its own") {
      for {
        pgClient <- ZIO.service[PostgresClient]
        stats1   <- Ref.make(ClientStatsAccumulator().copy(requests = 3, successes = 3, activeMs = 300))
        ctx1     <- makeFlushContext("test-distinct-1", stats1, pgClient)
        _        <- ClientStatsPersistence.persistStats(ctx1)
        cid1     <- ctx1.configIdRef.get
        stats2   <- Ref.make(ClientStatsAccumulator().copy(requests = 7, successes = 7, activeMs = 700))
        base     <- makeFlushContext("test-distinct-2", stats2, pgClient)
        ctx2 = base.copy(config = base.config.copy(max429Retries = 7))
        _    <- ClientStatsPersistence.persistStats(ctx2)
        cid2 <- ctx2.configIdRef.get
      } yield assertTrue(cid1.isDefined, cid2.isDefined, cid2 != cid1)
    },
    test("the config hash covers every setting") {
      for {
        pgClient <- ZIO.service[PostgresClient]
        stats    <- Ref.make(ClientStatsAccumulator())
        ctx      <- makeFlushContext("test-config-hash", stats, pgClient)
        base = ctx.config
        changed = List(
          base.copy(maxInFlight = base.maxInFlight + 1),
          base.copy(minRequestDelayMs = base.minRequestDelayMs + 1),
          base.copy(paceHold = base.paceHold.plusMinutes(1)),
          base.copy(maxBlock = base.maxBlock.plusMinutes(1)),
          base.copy(serialAfterRefusals = base.serialAfterRefusals + 1),
          base.copy(max429Retries = base.max429Retries + 1),
          base.copy(connectionRetryBase = base.connectionRetryBase.plusSeconds(1)),
          base.copy(maxConnectionRetries = base.maxConnectionRetries + 1),
          base.copy(serverErrorRetryBase = base.serverErrorRetryBase.plusSeconds(1)),
          base.copy(maxServerErrorRetries = base.maxServerErrorRetries + 1)
        )
        configId <- ClientConfig.ensureConfig(base.toClientConfig)
        stored <- connectZIO(
          sql"""SELECT max_in_flight, pace_hold_mins, max_block_mins, serial_after_refusals
                FROM client_config WHERE config_id = $configId""".query[(Int, Int, Int, Int)].run().head
        )
      } yield assertTrue(
        (base :: changed).map(_.toClientConfig.configHash).distinct.size == changed.size + 1,
        stored == (8, 30, 30, 1)
      )
    },
    test("skips persist when no requests made") {
      for {
        pgClient <- ZIO.service[PostgresClient]
        statsRef <- Ref.make(ClientStatsAccumulator())
        ctx      <- makeFlushContext("test-noop", statsRef, pgClient)
        _        <- ClientStatsPersistence.persistStats(ctx)
        recent   <- ClientStats.selectRecent(ctx.startedAt.minusSeconds(60))
      } yield assertTrue(
        recent.count(_.appLabel == "test-noop") == 0
      )
    },
    test("persists when cache-only activity (requests = 0, cacheHits > 0)") {
      for {
        pgClient <- ZIO.service[PostgresClient]
        statsRef <- Ref.make(ClientStatsAccumulator().copy(cacheHits = 3))
        ctx      <- makeFlushContext("test-cache-only", statsRef, pgClient)
        _        <- ClientStatsPersistence.persistStats(ctx)
        recent   <- ClientStats.selectRecent(ctx.startedAt.minusSeconds(60))
        row = recent.find(_.appLabel == "test-cache-only")
      } yield assertTrue(
        row.exists(_.requests == 0L),
        row.exists(_.cacheHits == 3L)
      )
    }
  )

  /** `pacer` after 150 requests answered in the minute before `at`, and one refused then: 420 ms apart. */
  private def refusedAt(pacer: RequestPacer, at: Long): RequestPacer =
    (1 to 150).foldLeft(pacer)((acc, _) => acc.answered(at - 1_000, at - 1_000)._2).refused(at - 1, at)._2

  /** Stores the pace of a session refused at `at`. */
  private def storePace(appLabel: String, at: Long): RIO[PostgresClient, ClientStatsFlushContext] =
    for {
      pgClient <- ZIO.service[PostgresClient]
      statsRef <- Ref.make(ClientStatsAccumulator().copy(requests = 151, errors429 = 1))
      ctx      <- makeFlushContext(appLabel, statsRef, pgClient)
      _        <- connectZIO(sql"UPDATE client_stats SET paced_at = NULL".update.run())
      _        <- ctx.pacerRef.update(refusedAt(_, at))
      _        <- ClientStatsPersistence.persistStats(ctx)
    } yield ctx

  /** The `client_stats` row of a session that makes one request and ends. */
  private def rowOfNewSession(appLabel: String): RIO[PostgresClient & BodyStore, Option[ClientStats]] =
    for {
      startedAt <- Clock.instant
      _ <- ZIO
        .serviceWithZIO[ChessComClient](_.getUncached[Payload](testUrl.addPath(appLabel)))
        .provideSome[PostgresClient & BodyStore](
          Settings.live,
          ZLayer.succeed(stubClient(_ => ZIO.succeed(Response.json(jsonBody)))),
          ZLayer.succeed(ProgressDisplay.make(enabled = false)),
          ChessComClient.live(appLabel)
        )
      rows <- ClientStats.selectRecent(startedAt)
    } yield rows.find(_.appLabel == appLabel)

  /** The spacing a client starts with when it reads the stored pace through `pgClient`, and what it warns of. */
  private def startingThrough(pgClient: PostgresClient, readLimit: Duration): UIO[(Double, Chunk[String])] =
    (for {
      pacer  <- ChessComClient.startingPacer(config, readLimit).provideEnvironment(ZEnvironment(pgClient))
      at     <- now
      logged <- ZTestLogger.logOutput
      warned = logged.filter(_.logLevel == LogLevel.Warning).map(_.message())
    } yield (pacer.spacingMs(at), warned)).provideLayer(ZTestLogger.default)

  private def readsPace(sql: String): Boolean = sql.startsWith("SELECT allowed_per_minute")

  private def suitePace = suite("pace")(
    test("the measured limit and the pace are written to client_stats") {
      for {
        at  <- now
        ctx <- storePace("test-pace-written", at)
        row <- rowOf(ctx)
      } yield assertTrue(
        row.flatMap(_.allowedPerMinuteOption).contains(150),
        row.flatMap(_.spacingMsOption).contains(420L),
        row.flatMap(_.pacedAtOption).map(_.toEpochMilli).contains(at)
      )
    },
    test("a client started soon after another takes up its pace") {
      for {
        at <- now.map(_ - 5.minutes.toMillis)
        _  <- storePace("test-pace-recent", at)
        // Read back from its own session, so through `live`, as the server builds it.
        row <- rowOfNewSession("pace-recent")
      } yield assertTrue(
        row.flatMap(_.spacingMsOption).contains(420L),
        row.flatMap(_.pacedAtOption).map(_.toEpochMilli).contains(at)
      )
    },
    test("a pace measured hours ago leaves the client at the minimum") {
      for {
        at                <- now
        _                 <- storePace("test-pace-old", at - 5.hours.toMillis)
        base              <- ZIO.service[PostgresClient]
        (spacing, warned) <- startingThrough(base, readLimit = 5.seconds)
      } yield assertTrue(spacing == 100.0, warned.isEmpty)
    },
    test("a client that cannot read the stored pace starts at the minimum, and says so") {
      for {
        at   <- now
        _    <- storePace("test-pace-unreadable", at)
        base <- ZIO.service[PostgresClient]
        (failing, failDs) = FailStatementDataSource.rig(
          base,
          readsPace,
          FailStatementDataSource.Stage.Execute,
          PSQLState.UNDEFINED_TABLE.getState
        )
        (spacing, warned) <- startingThrough(failing, readLimit = 5.seconds)
      } yield assertTrue(
        failDs.fired,
        spacing == 100.0,
        warned == Chunk("Couldn't read the last request pace, so starting at full speed: injected failure")
      )
    },
    test("a client whose stored pace is slow to read starts at the minimum, and says so") {
      for {
        at   <- now
        _    <- storePace("test-pace-slow", at)
        base <- ZIO.service[PostgresClient]
        (holding, holdDs) = HoldDataSource.rig(base, readsPace, HoldDataSource.At.BeforeExecute)
        (spacing, warned) <- startingThrough(holding, readLimit = 100.millis)
          .ensuring(ZIO.succeed(holdDs.release.countDown()))
      } yield assertTrue(
        spacing == 100.0,
        warned == Chunk("Couldn't read the last request pace, so starting at full speed: no answer within 100 ms")
      )
    }
  ) @@ TestAspect.sequential
}
