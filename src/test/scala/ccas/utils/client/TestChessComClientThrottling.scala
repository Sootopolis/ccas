package ccas.utils.client

import java.io.{File, IOException}
import java.net.UnknownHostException
import java.time.Instant
import java.util.concurrent.{CountDownLatch, TimeUnit}

import scala.util.Try

import com.augustnagro.magnum.sql
import com.typesafe.config.{ConfigFactory, ConfigResolveOptions, ConfigValueFactory}
import io.netty.handler.codec.PrematureChannelClosureException
import zio.*
import zio.http.*
import zio.test.*

import ccas.ShippedConfig
import ccas.analysis.tables.Tables
import ccas.utils.ProgressDisplay
import ccas.utils.client.ChessComClient.ChessComClientConfig
import ccas.utils.client.TestChessComClientSupport.*
import ccas.utils.config.Settings
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient}
import ccas.utils.sql.PostgresClient.connectZIO

object TestChessComClientThrottling extends ZIOSpecDefault {

  // A fan-out as wide as the client's permits, so the gate, not the caller, decides what runs.
  private def fetchAll(client: ChessComClient, urls: Iterable[URL]): Task[Chunk[Payload]] =
    ZIO.foreachPar(Chunk.from(urls))(client.get[Payload]).withParallelism(client.maxPermits.toInt)

  // Generous virtual-time advance for Pattern A tests (fork → adjust → join). Sized to dwarf any
  // single retry cascade or one cooldown wait. For tests that need to capture transient states
  // mid-recovery (Pattern C), staged adjusts anchored on `state.throttledSince` are used instead.
  private val advanceWindow: Duration = 60.seconds

  /** Advance the virtual clock so that `Clock.currentTime` reaches `targetMs`. No-op if already
    * past `targetMs`. Used by progression tests to land precisely between daemon transition
    * boundaries (e.g. between cooldown 1 and cooldown 2 from throttle-down).
    */
  private def advanceTo(targetMs: Long) =
    Clock.currentTime(TimeUnit.MILLISECONDS).flatMap { now =>
      if (targetMs > now) TestClock.adjust((targetMs - now).millis) else ZIO.unit
    }

  private def blockingRateLimitLogger(entered: CountDownLatch, release: CountDownLatch): ZLogger[String, Unit] =
    new ZLogger[String, Unit] {
      def apply(
        trace: Trace,
        fiberId: FiberId,
        logLevel: LogLevel,
        message: () => String,
        cause: Cause[Any],
        context: FiberRefs,
        spans: List[LogSpan],
        annotations: Map[String, String]
      ): Unit = {
        if (message().contains("Rate limit throttle:")) {
          entered.countDown()
          if (!release.await(10, TimeUnit.SECONDS)) {
            throw new IllegalStateException("test did not release the rate-limit warning")
          }
        }
      }
    }

  /** A client whose load a test sets step by step: every request is refused or answered as `refuse` says, except those
    * [[hold]] sends, which never finish. Tiers 2, 4 and 8, each lasting one 10 s cooldown.
    */
  private final class LoadedClient(
    val client: ChessComClient,
    val stateRef: Ref[ChessComClient.ThrottleState],
    refuse: Ref[Boolean],
    held: Queue[Unit]
  ) {

    /** Refuse until the client throttles down, then answer enough requests to clear the refusals from its window.
      * Returns when it throttled down, which the ladder's steps are timed from.
      */
    def throttleDown: Task[Long] =
      for {
        fiber     <- (refuse.set(true) *> request(5)).fork
        _         <- TestClock.adjust(4.seconds)
        _         <- fiber.join
        throttled <- stateRef.get
        flush     <- (refuse.set(false) *> ZIO.foreachDiscard(1 to 20)(_ => request(1))).fork
        _         <- TestClock.adjust(4.seconds)
        _         <- flush.join
        since     <- ZIO.getOrFail(throttled.throttledSince)
      } yield since

    /** Occupy `n` slots until the scope closes, returning once all `n` requests are in flight. */
    def hold(n: Int): URIO[Scope, Unit] =
      ZIO.foreachParDiscard(1 to n)(i => client.get[Payload](testUrl.addPath(s"held/$i"))).forkScoped *>
        held.takeN(n).unit

    /** Send `n` requests at once that are refused, retries included. */
    def refused(n: Int): URIO[Scope, Unit] = refuse.set(true) *> request(n).forkScoped.unit

    private def request(n: Int): UIO[Unit] =
      ZIO.foreachParDiscard(1 to n)(i => client.get[Payload](testUrl.addPath(s"load/$i")).exit)
  }

  private def loadedClient(
    minRequestDelayMs: Long = 0
  ): URIO[Scope & PostgresClient & BodyStore, LoadedClient] =
    for {
      refuse <- Ref.make(false)
      held   <- Queue.unbounded[Unit]
      (client, stateRef, _) <- makeClient(
        handler = request =>
          if (request.url.path.encode.contains("/held/")) { held.offer(()) *> ZIO.never }
          else {
            refuse.get.map { refused =>
              if (refused) { Response(status = Status.TooManyRequests) }
              else { Response.json(jsonBody) }
            }
          },
        permits = 8,
        cooldown = 10.seconds,
        recoveryTiers = Some(Vector(2, 4, 8)),
        minRequestDelayMs = minRequestDelayMs
      )
    } yield LoadedClient(client, stateRef, refuse, held)

  /** What a client with the shipped window settings counts after its smallest sample, the last `refusals` of it 429s. */
  private def smallestSampleAtShippedThreshold(
    refusals: Int
  ): RIO[PostgresClient & BodyStore, ClientStatsAccumulator] =
    ZIO.scoped {
      for {
        shipped <- ShippedConfig.resolved
        smallest = shipped.getInt("chess-com-client.min-sample-size")
        counter <- Ref.make(1)
        (client, _, statsRef) <- makeClient(
          handler = _ =>
            counter.getAndUpdate(_ + 1).map { n =>
              if (n > smallest - refusals) { Response(status = Status.TooManyRequests) }
              else { Response.json(jsonBody) }
            },
          failureWindowSize = shipped.getInt("chess-com-client.failure-window-size"),
          failureThreshold = shipped.getDouble("chess-com-client.failure-threshold"),
          max429Retries = 0,
          minSampleSize = smallest
        )
        fiber <- ZIO.foreachDiscard(1 to smallest)(i => client.get[Payload](testUrl.addPath(s"sample/$i")).exit).fork
        _     <- TestClock.adjust(1.second)
        _     <- fiber.join
        stats <- statsRef.get
      } yield stats
    }

  /** A [[BodyStore]] whose writes consume a fixed amount of '''virtual''' time.
    *
    * Deliberately a `ZIO.sleep`, unlike [[FaultyBodyStore]]'s stalls, which are a blocking `Thread.sleep` because
    * what they test is a call that ignores `Thread.interrupt`. Here the sleep has to register on the `TestClock`
    * that `.timed` reads: a blocking stall would elapse in real time and measure as zero virtual milliseconds,
    * which is exactly the contamination the test using this store exists to detect.
    */
  private final class SlowWriteBodyStore(delegate: BodyStore, delay: Duration) extends BodyStore {
    def get(hash: String): Task[Option[Array[Byte]]]                = delegate.get(hash)
    def put(hash: String, bytes: Array[Byte]): Task[Unit]           = ZIO.sleep(delay) *> delegate.put(hash, bytes)
    def delete(hash: String): Task[Unit]                            = delegate.delete(hash)
    def listPage(after: Option[String]): Task[BodyStore.ObjectPage] = delegate.listPage(after)
    def owner: Task[Option[String]]                                 = delegate.owner
    def claim(owner: String): Task[Unit]                            = delegate.claim(owner)
  }

  override def spec: Spec[Any, Throwable] = suite("TestChessComClientThrottling")(
    test("normal 200 succeeds without throttle activation") {
      ZIO.scoped {
        for {
          (client, _, _) <- makeClient(_ => ZIO.succeed(Response.json(jsonBody)))
          result         <- client.get[Payload](testUrl)
        } yield assertTrue(result.value == "ok")
      }
    },
    test("429 triggers retry and succeeds on subsequent attempt") {
      ZIO.scoped {
        for {
          counter <- Ref.make(0)
          (client, _, statsRef) <- makeClient { _ =>
            counter.getAndUpdate(_ + 1).map { n =>
              if (n == 0) { Response(status = Status.TooManyRequests) }
              else { Response.json(jsonBody) }
            }
          }
          fiber  <- client.get[Payload](testUrl).fork
          _      <- TestClock.adjust(advanceWindow)
          result <- fiber.join
          count  <- counter.get
          s      <- statsRef.get
          // 1 request, 2 attempts (first 429, second succeeds)
        } yield assertTrue(
          result.value == "ok",
          count == 2,
          s.requests == 1L,
          s.attempts == 2L,
          s.errors429 == 1L,
          s.successes == 1L,
          s.failures == 0L
        )
      }
    },
    test("attempts and 429s are attributed to the tier active at the time") {
      ZIO.scoped {
        for {
          (client, _, statsRef) <- makeClient(_ => ZIO.succeed(Response(status = Status.TooManyRequests)))
          fiber                 <- client.get[Payload](testUrl).exit.fork
          _                     <- TestClock.adjust(advanceWindow)
          _                     <- fiber.join
          s                     <- statsRef.get
          // permits=5 (default), single URL, 1 initial + 5 retries = 6 attempts all at tier 5
        } yield assertTrue(
          s.attempts == 6L,
          s.attemptsByTier == Map(5 -> 6L),
          s.errors429 == 6L,
          s.errors429ByTier == Map(5 -> 6L)
        )
      }
    },
    test("exhausted retries surface HttpStatusException") {
      ZIO.scoped {
        for {
          (client, _, statsRef) <- makeClient(_ => ZIO.succeed(Response(status = Status.TooManyRequests)))
          fiber                 <- client.get[Payload](testUrl).exit.fork
          _                     <- TestClock.adjust(advanceWindow)
          exit                  <- fiber.join
          s                     <- statsRef.get
          // 1 request, 1 initial + 5 retries = 6 attempts, all 429
        } yield assertTrue(exit.isFailure, s.requests == 1L, s.attempts == 6L, s.errors429 == 6L, s.failures == 1L)
      }
    },
    test("failure rate below threshold does not trigger throttle-down") {
      ZIO.scoped {
        for {
          counter <- Ref.make(0)
          // 1 failure out of 15 requests = 6.7% < 20% threshold
          (client, stateRef, _) <- makeClient(
            handler = { _ =>
              counter.getAndUpdate(_ + 1).map { n =>
                if (n == 5) { Response(status = Status.TooManyRequests) }
                else { Response.json(jsonBody) }
              }
            },
            failureThreshold = 0.2
          )
          urls = (1 to 15).map(i => URL.decode(s"http://test.example.com/api/$i").toOption.get)
          fiber <- fetchAll(client, urls).fork
          _     <- TestClock.adjust(advanceWindow)
          _     <- fiber.join
          state <- stateRef.get
        } yield assertTrue(state.currentMax == 5L) // unchanged from initial permits
      }
    },
    test("failure rate above threshold triggers throttle-down") {
      ZIO.scoped {
        for {
          // All requests return 429 — coolingDown limits to one drop per cooldown cycle
          (client, stateRef, _) <- makeClient(
            handler = _ => ZIO.succeed(Response(status = Status.TooManyRequests)),
            permits = 20,
            cooldown = 60.seconds,
            failureThreshold = 0.2
          )
          fiber <- ZIO.foreachParDiscard(1 to 5) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get).exit
          }.fork
          // Adjust covers retry tail (~310ms cumulative) and throttle activation; well under
          // cooldown=60s so the daemon stays stalled in cooldown.
          _     <- TestClock.adjust(1.second)
          _     <- fiber.join
          state <- stateRef.get
        } yield assertTrue(state.currentMax == 1L, state.coolingDown)
      }
    },
    test("recovery walks configured tiers, not doubling") {
      ZIO.scoped {
        for {
          shouldFail <- Ref.make(true)
          // Tiers [3, 5] — doubling from 1 would give 2, but tier-based gives 3
          (client, stateRef, _) <- makeClient(
            handler = { _ =>
              shouldFail.get.map { fail =>
                if (fail) Response(status = Status.TooManyRequests)
                else Response.json(jsonBody)
              }
            },
            permits = 5,
            cooldown = 1.second,
            failureThreshold = 0.2,
            recoveryTiers = Some(Vector(3, 5))
          )
          // Phase 1: trigger throttle-down. Adjust < cooldown so the daemon's first transition
          // hasn't fired by the time we observe `throttled`.
          fiber1 <- ZIO.foreachParDiscard(1 to 5) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get).exit
          }.fork
          _         <- TestClock.adjust(500.millis)
          _         <- fiber1.join
          throttled <- stateRef.get
          throttleDownAt = throttled.throttledSince.getOrElse(0L)
          // Phase 2: switch to success and flush the outcome window. Adjust just enough for the
          // requests to drain; daemon still mid-cooldown.
          _ <- shouldFail.set(false)
          fiber2 <- ZIO.foreachDiscard(6 to 35) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get)
          }.fork
          _ <- TestClock.adjust(200.millis)
          _ <- fiber2.join
          // Phase 3: advance to throttleDownAt + 1500ms — past the first transition (cooldown=1s)
          // but before the second (2s). Captures the daemon at tier 3 only.
          _          <- advanceTo(throttleDownAt + 1500)
          afterStep1 <- stateRef.get
        } yield assertTrue(
          throttled.currentMax == 1L,
          afterStep1.currentMax == 3L
        )
      }
    },
    test("recovery doubles permits after cooldown when failure rate drops") {
      ZIO.scoped {
        for {
          shouldFail <- Ref.make(true)
          (client, stateRef, _) <- makeClient(
            handler = { _ =>
              shouldFail.get.map { fail =>
                if (fail) { Response(status = Status.TooManyRequests) }
                else { Response.json(jsonBody) }
              }
            },
            permits = 20,
            cooldown = 100.millis,
            failureThreshold = 0.2
          )
          // Phase 1: trigger throttle-down. Adjust covers the retry-tail (~310ms) but is below
          // the first daemon transition (cooldown=100ms after throttle-down, but daemon's drop-loop
          // would step up on empty outcomes once the foreachPar finishes — capture state at 400ms,
          // before that "step-up on empty" can fire (which happens after the foreachPar's last
          // outcome ages out of the window).
          fiber1 <- ZIO.foreachParDiscard(1 to 5) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get).exit
          }.fork
          _              <- TestClock.adjust(400.millis)
          _              <- fiber1.join
          throttledState <- stateRef.get
          throttledMax = throttledState.currentMax
          // Phase 2: switch to success, fill outcome window. Generous adjust drives the daemon
          // through the recovery ladder; we only care that `currentMax > throttledMax`.
          _ <- shouldFail.set(false)
          fiber2 <- ZIO.foreachDiscard(6 to 30) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get)
          }.fork
          _          <- TestClock.adjust(advanceWindow)
          _          <- fiber2.join
          finalState <- stateRef.get
        } yield assertTrue(
          throttledMax < 20L,
          finalState.currentMax > throttledMax
        )
      }
    },
    test("generation counter prevents stale recovery") {
      ZIO.scoped {
        for {
          counter <- Ref.make(0)
          (client, stateRef, _) <- makeClient(
            handler = { _ =>
              counter.getAndUpdate(_ + 1).map { n =>
                // Sustained failures to trigger throttle-down
                if (n < 30) { Response(status = Status.TooManyRequests) }
                else { Response.json(jsonBody) }
              }
            },
            permits = 20,
            cooldown = 500.millis,
            failureThreshold = 0.2
          )
          urls = (1 to 5).map(i => URL.decode(s"http://test.example.com/api/$i").toOption.get)
          fiber <- fetchAll(client, urls).exit.fork // may exhaust retries
          // Adjust covers retry tail (~310ms) but is below the daemon's first cooldown
          // transition (cooldown=500ms after throttle-down at ~10ms = fires at ~510ms).
          _     <- TestClock.adjust(400.millis)
          _     <- fiber.join
          state <- stateRef.get
        } yield assertTrue(
          state.generation >= 1L,
          state.currentMax < 20L
        )
      }
    },
    test("Cloudflare 403 triggers hard throttle-down") {
      ZIO.scoped {
        for {
          (client, stateRef, _) <- makeClient(
            handler = _ => ZIO.succeed(Response(status = Status.Forbidden, body = Body.fromString(cfBody))),
            permits = 16,
            cooldown = 60.seconds,
            failureThreshold = 0.2
          )
          fiber <- ZIO.foreachParDiscard(1 to 5) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get).exit
          }.fork
          // Adjust covers CF retries (cfRetryDelay=10ms × 2 = ~20ms cumulative) plus throttle
          // activation; well under cfCooldown=60s so the daemon stays stalled in cooldown.
          _     <- TestClock.adjust(1.second)
          _     <- fiber.join
          state <- stateRef.get
        } yield assertTrue(state.currentMax == 1L, state.coolingDown)
      }
    },
    test("Cloudflare 403 is retried by the CF schedule (2 retries)") {
      ZIO.scoped {
        for {
          counter <- Ref.make(0)
          (client, _, statsRef) <- makeClient { _ =>
            counter.getAndUpdate(_ + 1).as(Response(status = Status.Forbidden, body = Body.fromString(cfBody)))
          }
          fiber <- client.get[Payload](testUrl).exit.fork
          _     <- TestClock.adjust(advanceWindow)
          _     <- fiber.join
          count <- counter.get
          s     <- statsRef.get
          // 1 initial + 2 CF retries = 3 attempts, all CF 403
        } yield assertTrue(
          count == 3,
          s.requests == 1L,
          s.attempts == 3L,
          s.errorsCf403 == 3L,
          s.failures == 1L
        )
      }
    },
    test("non-CF 403 is not retried and is not a throttle signal") {
      ZIO.scoped {
        for {
          counter <- Ref.make(0)
          (client, stateRef, statsRef) <- makeClient { _ =>
            counter.getAndUpdate(_ + 1).as(Response(status = Status.Forbidden, body = Body.fromString("Forbidden")))
          }
          _     <- client.get[Payload](testUrl).exit
          count <- counter.get
          s     <- statsRef.get
          state <- stateRef.get
          // 1 attempt, no retries; non-CF 403 is treated like any non-rate-limit response:
          // it contributes to the outcome window as a non-failure (like 404 or 500).
        } yield assertTrue(
          count == 1,
          s.requests == 1L,
          s.attempts == 1L,
          s.failures == 1L,
          state.outcomes == Vector(true)
        )
      }
    },
    test("IOException triggers connection retry and succeeds") {
      ZIO.scoped {
        for {
          counter <- Ref.make(0)
          (client, _, statsRef) <- makeClient { _ =>
            counter.getAndUpdate(_ + 1).flatMap { n =>
              if (n == 0) ZIO.fail(IOException("Connection reset"))
              else ZIO.succeed(Response.json(jsonBody))
            }
          }
          fiber  <- client.get[Payload](testUrl).fork
          _      <- TestClock.adjust(advanceWindow)
          result <- fiber.join
          count  <- counter.get
          s      <- statsRef.get
          // 1 request, 2 attempts (first IOException, second succeeds)
        } yield assertTrue(
          result.value == "ok",
          count == 2,
          s.requests == 1L,
          s.attempts == 2L,
          s.connectionErrors == 1L,
          s.successes == 1L,
          s.failures == 0L
        )
      }
    },
    test("PrematureChannelClosureException triggers connection retry and succeeds") {
      ZIO.scoped {
        for {
          counter <- Ref.make(0)
          (client, _, statsRef) <- makeClient { _ =>
            counter.getAndUpdate(_ + 1).flatMap { n =>
              if (n == 0) ZIO.fail(PrematureChannelClosureException("Channel closed"))
              else ZIO.succeed(Response.json(jsonBody))
            }
          }
          fiber  <- client.get[Payload](testUrl).fork
          _      <- TestClock.adjust(advanceWindow)
          result <- fiber.join
          count  <- counter.get
          s      <- statsRef.get
          // 1 request, 2 attempts (first PrematureChannelClosure, second succeeds)
        } yield assertTrue(
          result.value == "ok",
          count == 2,
          s.requests == 1L,
          s.attempts == 2L,
          s.connectionErrors == 1L,
          s.successes == 1L,
          s.failures == 0L
        )
      }
    },
    test("connection errors do not trigger throttle-down") {
      ZIO.scoped {
        for {
          (client, stateRef, _) <- makeClient(
            handler = _ => ZIO.fail(IOException("Connection reset")),
            permits = 20,
            cooldown = 60.seconds,
            failureThreshold = 0.2
          )
          fiber <- ZIO.foreachParDiscard(1 to 5) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get).exit
          }.fork
          _     <- TestClock.adjust(advanceWindow)
          _     <- fiber.join
          state <- stateRef.get
        } yield assertTrue(state.currentMax == 20L, !state.coolingDown)
      }
    },
    test("max-429-retries = 0 means no retries on 429") {
      ZIO.scoped {
        for {
          counter <- Ref.make(0)
          (client, _, statsRef) <- makeClient(
            handler = _ => counter.getAndUpdate(_ + 1).as(Response(status = Status.TooManyRequests)),
            max429Retries = 0
          )
          _     <- client.get[Payload](testUrl).exit
          count <- counter.get
          s     <- statsRef.get
          // max429Retries=0 → exactly 1 attempt, 0 retries
        } yield assertTrue(count == 1, s.attempts == 1L, s.errors429 == 1L, s.failures == 1L)
      }
    },
    test("non-transient non-HTTP error is not retried") {
      ZIO.scoped {
        for {
          counter <- Ref.make(0)
          (client, _, _) <- makeClient { _ =>
            counter.getAndUpdate(_ + 1) *> ZIO.fail(RuntimeException("unexpected"))
          }
          exit  <- client.get[Payload](testUrl).exit
          count <- counter.get
        } yield assertTrue(exit.isFailure, count == 1)
      }
    },
    test("recovery fibers are interrupted when scope closes") {
      // Inside the scope: drive Phase 1 to throttle-down, leaving the recovery daemon mid-cooldown.
      // Closing the scope interrupts the daemon. Post-scope, advance virtual time well past cooldown
      // to verify no step-up happens — proving the interrupt landed.
      for {
        (stateRef, insideState) <- ZIO.scoped {
          for {
            (client, stateRef, _) <- makeClient(
              handler = _ => ZIO.succeed(Response(status = Status.TooManyRequests)),
              permits = 20,
              cooldown = 30.seconds,
              failureThreshold = 0.2
            )
            fiber <- ZIO.foreachParDiscard(1 to 5) { i =>
              client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get).exit
            }.fork
            _           <- TestClock.adjust(10.seconds) // drains retries; < cooldown so daemon stalls in cooldown
            _           <- fiber.join
            insideState <- stateRef.get
          } yield (stateRef, insideState) // scope closes here, recovery fibers should be interrupted
        }
        // 60s = 2 × cooldown: an uninterrupted fiber would have cleared cooldown and stepped up.
        _          <- TestClock.adjust(60.seconds)
        afterState <- stateRef.get
      } yield assertTrue(
        insideState.currentMax == 1L, // Phase 1 actually triggered throttle-down
        afterState.currentMax == 1L   // no post-scope step-up → fiber was interrupted
      )
    },
    test("request interruption during throttle-down still recovers permits") {
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      ZIO.scoped {
        ZIO.withLoggerScoped(blockingRateLimitLogger(entered, release)) *>
          (for {
            (client, stateRef, _) <- makeClient(
              handler = _ => ZIO.succeed(Response(status = Status.Forbidden, body = Body.fromString(cfBody))),
              permits = 4,
              cooldown = 50.millis,
              maxCfRetries = 0
            )
            request <- client.get[Payload](testUrl).fork
            _       <- ZIO.addFinalizer(ZIO.succeed(release.countDown()))
            reached <- ZIO.attemptBlocking(entered.await(10, TimeUnit.SECONDS)).orDie
            _       <- ZIO.whenDiscard(!reached)(ZIO.dieMessage("rate-limit warning was not reached"))
            _       <- request.interruptFork
            _       <- ZIO.succeed(release.countDown())
            exit    <- request.await
            states <- ZIO.foreach(1 to 5) { _ =>
              TestClock.adjust(advanceWindow) *> stateRef.get
            }
            recovered = states.last
          } yield assertTrue(
            exit.isInterruptedOnly,
            recovered.currentMax == 4L,
            !recovered.coolingDown
          ))
      }
    },
    test("sequential ordering when throttled to 1 permit") {
      ZIO.scoped {
        for {
          counter <- Ref.make(0)
          order   <- Ref.make(Chunk.empty[Int])
          // currentMax = 1 enforces sequential execution via the gate; with default doublingTiers
          // maxPermits = 2 and `withParallelism(2)` lets a second fiber start, so awaitCapacity
          // polls on Schedule.spaced(10ms) — which needs the clock to advance under TestClock.
          (client, _, _) <- makeClient(
            handler = { _ =>
              for {
                n <- counter.getAndUpdate(_ + 1)
                _ <- order.update(_ :+ n)
              } yield Response.json(jsonBody)
            },
            permits = 1
          )
          urls = (1 to 3).map(i => URL.decode(s"http://test.example.com/api/$i").toOption.get)
          fiber    <- fetchAll(client, urls).fork
          _        <- TestClock.adjust(advanceWindow)
          _        <- fiber.join
          recorded <- order.get
        } yield assertTrue(recorded == Chunk(0, 1, 2))
      }
    },
    test("pending requests cancel promptly on interruption") {
      ZIO.scoped {
        for {
          served <- Ref.make(0)
          // Slow handler: each request takes 500ms, only 1 permit so requests queue at the gate
          (client, _, _) <- makeClient(
            handler = { _ =>
              served.update(_ + 1) *> ZIO.sleep(500.millis).as(Response.json(jsonBody))
            },
            permits = 1,
            cooldown = 60.seconds
          )
          urls = (1 to 20).map(i => URL.decode(s"http://test.example.com/api/$i").toOption.get)
          fiber <- fetchAll(client, urls).fork
          // Virtual time 800ms: request 1 finished at 500ms, request 2 started (`served` updated)
          // and is mid-sleep, would finish at 1000ms.
          _     <- TestClock.adjust(800.millis)
          _     <- fiber.interrupt
          count <- served.get
          // If gate wait were uninterruptible, all 20 would drain through one-by-one.
          // With interruptible gate, exactly 2 (one done, one interrupted mid-sleep).
        } yield assertTrue(count == 2)
      }
    },
    test("Cloudflare throttle during recovery drops to 1") {
      ZIO.scoped {
        for {
          mode <- Ref.make("429")
          (client, stateRef, _) <- makeClient(
            handler = { _ =>
              mode.get.map {
                case "429" => Response(status = Status.TooManyRequests)
                case "cf"  => Response(status = Status.Forbidden, body = Body.fromString(cfBody))
                case _     => Response.json(jsonBody)
              }
            },
            permits = 8,
            cooldown = 1.second,
            failureThreshold = 0.2,
            recoveryTiers = Some(Vector(3, 5, 8)),
            minTierObservation = 3.seconds
          )
          // Phase 1: trigger failure-rate throttle → 1. Adjust < cooldown.
          fiber1 <- ZIO.foreachParDiscard(1 to 5) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get).exit
          }.fork
          _         <- TestClock.adjust(500.millis)
          _         <- fiber1.join
          throttled <- stateRef.get
          throttleDownAt = throttled.throttledSince.getOrElse(0L)
          // Phase 2: switch to success, flush window
          _ <- mode.set("ok")
          fiber2 <- ZIO.foreachDiscard(6 to 35) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get)
          }.fork
          _ <- TestClock.adjust(200.millis)
          _ <- fiber2.join
          // Advance past the 1st recovery transition (cooldown=1s + observation=3s = 3s gap)
          // but before the 2nd. Target throttleDownAt + 5s puts us between tier 3 (at +3s)
          // and tier 5 (at +6s).
          _        <- advanceTo(throttleDownAt + 5000)
          midState <- stateRef.get
          gen1 = midState.generation
          // Phase 3: CF challenge overrides recovery. Adjust covers the CF retry tail
          // (cfRetryDelay=10ms × 2 retries) plus throttle-down activation; well below the
          // daemon's first CF recovery transition (cfCooldown=1s + observation residual=2s).
          _      <- mode.set("cf")
          fiber3 <- client.get[Payload](URL.decode("http://test.example.com/api/cf").toOption.get).exit.fork
          _      <- TestClock.adjust(500.millis)
          _      <- fiber3.join
          state  <- stateRef.get
        } yield assertTrue(
          midState.currentMax == 3L,
          midState.coolingDown,
          state.currentMax == 1L,
          state.generation > gen1
        )
      }
    },
    test("coolingDown stays true during recovery ladder") {
      ZIO.scoped {
        for {
          shouldFail <- Ref.make(true)
          (client, stateRef, _) <- makeClient(
            handler = { _ =>
              shouldFail.get.map { fail =>
                if (fail) Response(status = Status.TooManyRequests)
                else Response.json(jsonBody)
              }
            },
            permits = 8,
            cooldown = 1.second,
            failureThreshold = 0.2,
            recoveryTiers = Some(Vector(2, 4, 8)),
            minTierObservation = 500.millis
          )
          // Phase 1: throttle-down. Adjust < cooldown.
          fiber1 <- ZIO.foreachParDiscard(1 to 5) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get).exit
          }.fork
          _         <- TestClock.adjust(500.millis)
          _         <- fiber1.join
          throttled <- stateRef.get
          throttleDownAt = throttled.throttledSince.getOrElse(0L)
          // Phase 2: success, flush window
          _ <- shouldFail.set(false)
          fiber2 <- ZIO.foreachDiscard(6 to 35) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get)
          }.fork
          _ <- TestClock.adjust(200.millis)
          _ <- fiber2.join
          // Advance past 1st transition (cooldown=1s, observation=500ms — cooldown dominates,
          // so gap = 1s) but before 2nd: target throttleDownAt + 1500ms.
          _        <- advanceTo(throttleDownAt + 1500)
          midState <- stateRef.get
          // Drive to full recovery and verify coolingDown clears at the top tier.
          _          <- TestClock.adjust(advanceWindow)
          finalState <- stateRef.get
        } yield assertTrue(
          midState.currentMax == 2L,
          midState.coolingDown,
          finalState.currentMax == 8L,
          !finalState.coolingDown
        )
      }
    },
    test("EMA resets to 0 on full recovery") {
      ZIO.scoped {
        for {
          shouldFail <- Ref.make(true)
          (client, stateRef, _) <- makeClient(
            handler = { _ =>
              shouldFail.get.flatMap { fail =>
                if (fail) ZIO.succeed(Response(status = Status.TooManyRequests))
                else ZIO.sleep(5.millis).as(Response.json(jsonBody))
              }
            },
            permits = 4,
            cooldown = 300.millis,
            failureThreshold = 0.2,
            recoveryTiers = Some(Vector(2, 4)),
            max429Retries = 0
          )
          // Phase 1: trigger throttle-down. max429Retries=0 means each request is one instant
          // 429; need >= minSampleSize=10 outcomes, 12 requests cover that. Adjust modestly so
          // the daemon hasn't reached full recovery.
          fiber1 <- ZIO.foreachParDiscard(1 to 12) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get).exit
          }.fork
          _         <- TestClock.adjust(200.millis)
          _         <- fiber1.join
          throttled <- stateRef.get
          // Phase 2: switch to success, build up EMA via 5ms-per-request handler. Adjust just
          // enough for the requests to drain (18 × 5ms = 90ms virtual + small overhead).
          _ <- shouldFail.set(false)
          fiber2 <- ZIO.foreachDiscard(13 to 30) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get)
          }.fork
          _ <- TestClock.adjust(200.millis)
          _ <- fiber2.join
          // Capture EMA mid-recovery (before full-recovery resets it). Even if the daemon has
          // already stepped up to tier 2 by now, EMA is preserved across non-final transitions.
          emaBefore <- stateRef.get.map(_.responseTimeEma)
          // Drive to full recovery
          _          <- TestClock.adjust(advanceWindow)
          finalState <- stateRef.get
        } yield assertTrue(
          throttled.currentMax == 1L,
          emaBefore > 0.0,
          finalState.currentMax == 4L,
          !finalState.coolingDown,
          finalState.responseTimeEma == 0.0
        )
      }
    },
    test("time-based EMA: outlier sample is decayed by subsequent samples once emaDelay kicks in") {
      ZIO.scoped {
        for {
          counter <- Ref.make(0)
          (client, stateRef, _) <- makeClient(
            handler = _ =>
              counter.getAndUpdate(_ + 1).flatMap { n =>
                val responseTime = if (n == 0) 30.seconds else 5.millis
                ZIO.sleep(responseTime).as(Response.json(jsonBody))
              },
            permits = 4,
            emaTauMs = 500L
          )
          // Sequential 3-request loop: r0 is the 30 s outlier; r1 records dt = 5 ms (gap not yet
          // widened by emaDelay because r0 was sent 30 s ago); r2 sees emaDelay enforce a
          // target ~= ema/4 sleep, making dt large enough that alpha ≈ 1 and EMA collapses to
          // the fast-sample value.
          fiber <- ZIO.foreachDiscard(1 to 3) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get)
          }.fork
          _          <- TestClock.adjust(advanceWindow)
          _          <- fiber.join
          finalState <- stateRef.get
        } yield assertTrue(
          // Computed trace: after r2's emaDelay-widened dt, alpha ≈ 1 collapses EMA to fast-sample value ≈ 5 ms.
          finalState.responseTimeEma < 50.0,
          finalState.lastEmaSampleAt > 0L
        )
      }
    },
    test("time-based EMA: steady-state convergence tracks repeated samples") {
      ZIO.scoped {
        for {
          (client, stateRef, _) <- makeClient(
            handler = _ => ZIO.sleep(50.millis).as(Response.json(jsonBody)),
            permits = 4,
            emaTauMs = 500L
          )
          // After many ~50 ms samples, EMA must converge close to 50 ms regardless of starting
          // value (which is 0 → seeded to first sample = 50).
          fiber <- ZIO.foreachDiscard(1 to 20) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get)
          }.fork
          _          <- TestClock.adjust(advanceWindow)
          _          <- fiber.join
          finalState <- stateRef.get
        } yield assertTrue(
          finalState.responseTimeEma > 40.0,
          finalState.responseTimeEma < 60.0
        )
      }
    },
    test("time-based EMA: first sample after full recovery re-seeds (no blend with stale EMA)") {
      ZIO.scoped {
        for {
          shouldFail <- Ref.make(true)
          (client, stateRef, _) <- makeClient(
            handler = _ =>
              shouldFail.get.flatMap { fail =>
                if (fail) ZIO.succeed(Response(status = Status.TooManyRequests))
                else ZIO.sleep(5.millis).as(Response.json(jsonBody))
              },
            permits = 4,
            cooldown = 300.millis,
            failureThreshold = 0.2,
            recoveryTiers = Some(Vector(2, 4)),
            max429Retries = 0,
            emaTauMs = 500L
          )
          // Drive throttle-down (12 × 429 → minSampleSize satisfied).
          fiber1 <- ZIO.foreachParDiscard(1 to 12) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get).exit
          }.fork
          _ <- TestClock.adjust(200.millis)
          _ <- fiber1.join
          // Switch to success + drive past recovery ladder to full.
          _ <- shouldFail.set(false)
          fiber2 <- ZIO.foreachDiscard(13 to 30) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get)
          }.fork
          _         <- TestClock.adjust(advanceWindow)
          _         <- fiber2.join
          recovered <- stateRef.get
          // After full recovery, responseTimeEma was reset to 0.0 and lastEmaSampleAt to 0L.
          // The next sample should seed EMA to exactly its own latency, not blend with anything.
          fiber3      <- client.get[Payload](URL.decode("http://test.example.com/api/post").toOption.get).fork
          _           <- TestClock.adjust(1.second)
          _           <- fiber3.join
          afterReseed <- stateRef.get
        } yield assertTrue(
          recovered.currentMax == 4L,
          recovered.responseTimeEma == 0.0,
          recovered.lastEmaSampleAt == 0L,
          // First post-recovery sample (5 ms response) seeds the EMA directly.
          afterReseed.responseTimeEma == 5.0,
          afterReseed.lastEmaSampleAt > 0L
        )
      }
    },
    test("time-based EMA: long idle collapses prior EMA on next sample") {
      ZIO.scoped {
        for {
          counter <- Ref.make(0)
          (client, stateRef, _) <- makeClient(
            handler = _ =>
              counter.getAndUpdate(_ + 1).flatMap { n =>
                val responseTime = if (n == 0) 500.millis else 5.millis
                ZIO.sleep(responseTime).as(Response.json(jsonBody))
              },
            permits = 4,
            emaTauMs = 500L
          )
          fiber1 <- client.get[Payload](URL.decode("http://test.example.com/api/1").toOption.get).fork
          _      <- TestClock.adjust(1.second)
          _      <- fiber1.join
          // 10 × τ idle → alpha = 1 - exp(-10) ≈ 0.99995 → next sample fully replaces prior EMA.
          _          <- TestClock.adjust(5.seconds)
          fiber2     <- client.get[Payload](URL.decode("http://test.example.com/api/2").toOption.get).fork
          _          <- TestClock.adjust(1.second)
          _          <- fiber2.join
          finalState <- stateRef.get
        } yield assertTrue(
          // Second sample (5 ms) effectively replaces the first (500 ms) after long idle.
          finalState.responseTimeEma < 10.0
        )
      }
    },
    test("EMA and latency measure the HTTP exchange only, never the cache write (#216)") {
      ZIO.scoped {
        for {
          fsStore <- ZIO.service[BodyStore]
          // 20 ms on the wire, 500 ms writing the body to the store. Before #216 the EMA sampled all of `rawGet`
          // and would read 520 — pacing every subsequent Chess.com request off our own storage latency. The body is
          // this test's own: one a sibling already stored is not uploaded again (#664), so it would never be slow.
          (client, stateRef, statsRef) <- makeClient(
            handler = _ => ZIO.sleep(20.millis).as(Response.json("""{"value":"ema-window-unique"}""")),
            permits = 4,
            emaTauMs = 500L
          ).provideSomeLayer[Scope & PostgresClient](
            ZLayer.succeed[BodyStore](new SlowWriteBodyStore(fsStore, 500.millis))
          )
          fiber      <- client.get[Payload](URL.decode("http://test.example.com/api/ema-window").toOption.get).fork
          _          <- TestClock.adjust(advanceWindow)
          _          <- fiber.join
          finalState <- stateRef.get
          s          <- statsRef.get
        } yield assertTrue(
          // First sample seeds the EMA directly, so this is the measured value itself rather than a blend.
          finalState.responseTimeEma == 20.0,
          s.latencyMaxMs == 20L,
          // activeMs keeps the wider window on purpose: an active slot IS held across the store write.
          s.activeMs >= 520L
        )
      }
    },
    test("a 0 ms exchange is a sample, not an absent one: pacing falls back to the minimum delay floor") {
      ZIO.scoped {
        for {
          // Put the clock somewhere non-zero first, so `lastEmaSampleAt` can't read as "never sampled" simply
          // because TestClock starts at the epoch.
          _ <- TestClock.adjust(1.second)
          (client, stateRef, statsRef) <- makeClient(
            handler = _ => ZIO.succeed(Response.json(jsonBody)), // no sleep: 0 virtual ms on the wire
            permits = 4,
            minRequestDelayMs = 50
          )
          fiber <- ZIO.foreachDiscard(1 to 4) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/floor-$i").toOption.get)
          }.fork
          _          <- TestClock.adjust(advanceWindow)
          _          <- fiber.join
          finalState <- stateRef.get
          s          <- statsRef.get
          // Reachable only since #216 narrowed the window to the exchange: `Duration.toMillis` truncates, so a
          // sub-millisecond exchange samples 0. While `emaDelay` gated on `responseTimeEma > 0` that zero was
          // indistinguishable from "no sample yet" and disabled pacing outright — floor included.
        } yield assertTrue(
          finalState.responseTimeEma == 0.0,
          finalState.lastEmaSampleAt > 0L,
          s.emaDelayMs >= 50L
        )
      }
    },
    test("an error response feeds neither the EMA nor the latency histogram") {
      ZIO.scoped {
        for {
          (client, stateRef, statsRef) <- makeClient(
            handler = _ => ZIO.sleep(20.millis).as(Response(status = Status.NotFound)),
            permits = 4
          )
          fiber      <- client.get[Payload](URL.decode("http://test.example.com/api/missing").toOption.get).exit.fork
          _          <- TestClock.adjust(advanceWindow)
          exit       <- fiber.join
          finalState <- stateRef.get
          s          <- statsRef.get
          // Narrowing the measurement window (#216) deliberately did not widen the sample population: only an
          // attempt whose whole `rawGet` succeeded is recorded. Pinned because moving the EMA update next to the
          // exchange it now measures is an easy-looking simplification that would silently start sampling 404s,
          // and 404s are routine noise on the history crawl — cheap ones would pull the EMA down and speed us up.
        } yield assertTrue(
          exit.isFailure,
          finalState.responseTimeEma == 0.0,
          s.latencyCount == 0L,
          s.failures == 1L
        )
      }
    },
    test("recovery drops back when new tier shows failures instead of advancing on stale outcomes") {
      ZIO.scoped {
        for {
          phase <- Ref.make(1)
          (client, stateRef, _) <- makeClient(
            handler = { _ =>
              phase.get.map {
                case 1 => Response(status = Status.TooManyRequests)
                case 2 => Response.json(jsonBody)
                case _ => Response(status = Status.TooManyRequests)
              }
            },
            permits = 8,
            cooldown = 500.millis,
            failureThreshold = 0.2,
            recoveryTiers = Some(Vector(2, 4, 8))
          )
          // Phase 1: throttle-down. Retry tail (~310ms cumulative) needs to drain before fiber1
          // can join. Adjust 400ms covers it but stays below cooldown=500ms so the daemon's first
          // recovery transition hasn't fired.
          fiber1 <- ZIO.foreachParDiscard(1 to 5) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get).exit
          }.fork
          _  <- TestClock.adjust(400.millis)
          _  <- fiber1.join
          s1 <- stateRef.get
          throttleDownAt = s1.throttledSince.getOrElse(0L)
          // Phase 2: successes at tier 1
          _ <- phase.set(2)
          fiber2 <- ZIO.foreachDiscard(6 to 25) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get)
          }.fork
          _ <- TestClock.adjust(100.millis)
          _ <- fiber2.join
          // Advance past 1st transition (cooldown=500ms past throttleDown) but before 2nd (1s).
          _          <- advanceTo(throttleDownAt + 750)
          tier2State <- stateRef.get
          // Phase 3: 429s at tier 2 — outcomes are cleared on step-up, so only tier-2 failures
          // are visible to the recovery check, causing a drop-back to 1. With currentMax=2, two
          // forked fibers fit under capacity (no awaitCapacity polling); each retries 5× under
          // max429Retries=5, giving 12 outcomes — past minSampleSize=10. Advance precisely past
          // the daemon's drop-back fire (tier2EnteredAt + cooldown=500ms ≈ throttleDownAt+1010ms).
          _ <- phase.set(3)
          fiber3 <- ZIO.foreachParDiscard(26 to 27) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get).exit
          }.fork
          _          <- advanceTo(throttleDownAt + 1100)
          _          <- fiber3.interrupt
          finalState <- stateRef.get
        } yield assertTrue(
          s1.currentMax == 1L,
          tier2State.currentMax == 2L,
          finalState.currentMax == 1L
        )
      }
    },
    test("recovery under constant load still evaluates each tier") {
      ZIO.scoped {
        for {
          loaded      <- loadedClient()
          throttledAt <- loaded.throttleDown
          _           <- advanceTo(throttledAt + 15000)
          tier2       <- loaded.stateRef.get
          _           <- loaded.hold(2)
          _           <- advanceTo(throttledAt + 25000)
          tier4       <- loaded.stateRef.get
          _           <- advanceTo(throttledAt + 35000)
          top         <- loaded.stateRef.get
        } yield assertTrue(
          tier2.currentMax == 2L,
          tier4.currentMax == 4L,
          top.currentMax == 8L,
          !top.coolingDown
        )
      }
    },
    test("recovery under constant load steps back from a tier that is refused") {
      ZIO.scoped {
        for {
          loaded      <- loadedClient()
          throttledAt <- loaded.throttleDown
          _           <- advanceTo(throttledAt + 15000)
          _           <- loaded.hold(2)
          _           <- advanceTo(throttledAt + 25000)
          tier4       <- loaded.stateRef.get
          _           <- loaded.refused(2)
          _           <- advanceTo(throttledAt + 35000)
          after       <- loaded.stateRef.get
        } yield assertTrue(tier4.currentMax == 4L, after.currentMax == 2L)
      }
    },
    test("refusals past the threshold lengthen the gap between requests") {
      ZIO.scoped {
        for {
          refuse     <- Ref.make(true)
          timestamps <- Ref.make(Chunk.empty[Long])
          (client, _, _) <- makeClient(
            handler = _ =>
              refuse.get.flatMap {
                case true => ZIO.succeed(Response(status = Status.TooManyRequests))
                case false =>
                  Clock.currentTime(TimeUnit.MILLISECONDS).flatMap(now => timestamps.update(_ :+ now)) *>
                    ZIO.sleep(2.millis).as(Response.json(jsonBody))
              },
            cooldown = 60.seconds,
            minRequestDelayMs = 100
          )
          fiber <- ZIO.foreachParDiscard(1 to 5)(i => client.get[Payload](testUrl.addPath(s"gap/$i")).exit).fork
          _     <- TestClock.adjust(5.seconds)
          _     <- fiber.join
          _     <- refuse.set(false)
          fiber <- ZIO.foreachDiscard(6 to 15)(i => client.get[Payload](testUrl.addPath(s"gap/$i"))).fork
          _     <- TestClock.adjust(5.seconds)
          _     <- fiber.join
          gaps  <- timestamps.get.map(ts => ts.drop(1).zip(ts).map(_ - _))
          // 125 ms less the moment's decay, cut to whole milliseconds.
        } yield assertTrue(gaps.size == 9, gaps.forall(_ == 124L))
      }
    },
    // What a restart into a block looks like: no success yet, so no response time to pace by.
    test("a client that is only ever refused still lengthens its gap, and says so while held at 1 permit") {
      ZIO.scoped {
        for {
          timestamps <- Ref.make(Chunk.empty[Long])
          (client, _, _) <- makeClient(
            handler = _ =>
              Clock.currentTime(TimeUnit.MILLISECONDS).flatMap(now => timestamps.update(_ :+ now))
                .as(Response(status = Status.TooManyRequests)),
            permits = 8,
            cooldown = 10.seconds,
            max429Retries = 0,
            minSampleSize = 2,
            minRequestDelayMs = 100
          )
          fiber <- ZIO.foreachDiscard(1 to 5)(i => client.get[Payload](testUrl.addPath(s"block/$i")).exit).fork
          _     <- TestClock.adjust(1.second)
          _     <- fiber.join
          _     <- TestClock.adjust(10.seconds)
          gaps  <- timestamps.get.map(ts => ts.drop(1).zip(ts).map(_ - _))
          lines <- ZTestLogger.logOutput.map(_.map(_.message()).filter(_.startsWith("Rate limit")))
        } yield assertTrue(
          gaps == Chunk(100L, 125L, 124L, 124L),
          lines == Chunk(
            "Rate limit throttle: 8 \u2192 1 permit, requests at least 125 ms apart",
            "Rate limit still in force: 1 permit(s), requests at least 155 ms apart"
          )
        )
      }.provideSomeLayer[PostgresClient & BodyStore](ZTestLogger.default)
    },
    test("a step back during recovery lengthens the gap again") {
      ZIO.scoped {
        for {
          loaded      <- loadedClient(minRequestDelayMs = 100)
          throttledAt <- loaded.throttleDown
          _           <- advanceTo(throttledAt + 15000)
          tier2       <- loaded.stateRef.get
          _           <- loaded.refused(2)
          _           <- advanceTo(throttledAt + 25000)
          after       <- loaded.stateRef.get
          now         <- Clock.currentTime(TimeUnit.MILLISECONDS)
          before = tier2.spacing.at(now, 100)
          gap    = after.spacing.at(now, 100)
        } yield assertTrue(tier2.currentMax == 2L, after.currentMax == 1L, before < 125.0, gap > 150.0, gap < 156.25)
      }
    },
    test("a Cloudflare challenge leaves the gap alone") {
      ZIO.scoped {
        for {
          (client, stateRef, _) <- makeClient(
            handler = _ => ZIO.succeed(Response(status = Status.Forbidden, body = Body.fromString(cfBody))),
            cooldown = 60.seconds,
            maxCfRetries = 0,
            minRequestDelayMs = 100
          )
          _     <- client.get[Payload](testUrl).exit
          state <- stateRef.get
        } yield assertTrue(state.currentMax == 1L, state.spacing == RequestSpacing.Shortest)
      }
    },
    test("one stray 429 in the smallest sample does not throttle at the shipped threshold") {
      for { stats <- smallestSampleAtShippedThreshold(refusals = 1) } yield assertTrue(
        stats.errors429 == 1L,
        stats.throttleDowns == 0L
      )
    },
    test("two 429s in the smallest sample throttle at the shipped threshold") {
      for { stats <- smallestSampleAtShippedThreshold(refusals = 2) } yield assertTrue(
        stats.errors429 == 2L,
        stats.throttleDowns == 1L
      )
    },
    // The recovery's lines come from a fiber forked inside the look-up that was refused, long after it ended (#656).
    test("rate-limit lines logged after a job's look-up do not name its club") {
      ZIO.scoped {
        for {
          loaded <- loadedClient()
          _      <- ProgressDisplay.sourced("Membership")(ProgressDisplay.forClub("some-club")(loaded.throttleDown))
          _      <- TestClock.adjust(advanceWindow)
          lines  <- ZTestLogger.logOutput.map(_.filter(_.message().startsWith("Rate limit")))
          messages    = lines.map(_.message())
          annotations = lines.map(_.annotations)
        } yield assertTrue(
          messages == Chunk(
            "Rate limit throttle: 8 \u2192 1 permit",
            "Rate limit easing: 1 \u2192 2 permits",
            "Rate limit easing: 2 \u2192 4 permits",
            "Rate limit throttle lifted"
          ),
          annotations.forall(_ == Map("src" -> "rate-limit"))
        )
      }.provideSomeLayer[PostgresClient & BodyStore](ZTestLogger.default)
    },
    test("rate-limit lines say how far apart requests are kept once refusals have lengthened it") {
      ZIO.scoped {
        for {
          loaded <- loadedClient(minRequestDelayMs = 100)
          _      <- loaded.throttleDown
          lines  <- ZTestLogger.logOutput.map(_.map(_.message()).filter(_.startsWith("Rate limit")))
        } yield assertTrue(lines == Chunk("Rate limit throttle: 8 \u2192 1 permit, requests at least 125 ms apart"))
      }.provideSomeLayer[PostgresClient & BodyStore](ZTestLogger.default)
    },
    test("mid-recovery failures do not re-trigger throttle-down") {
      ZIO.scoped {
        for {
          counter <- Ref.make(0)
          (client, _, statsRef) <- makeClient(
            handler = { _ =>
              counter.getAndUpdate(_ + 1).map { n =>
                // First batch: 429s to trigger throttle
                if (n < 15) Response(status = Status.TooManyRequests)
                // Mid-recovery: inject some 429s among successes
                else if (n >= 25 && n < 28) Response(status = Status.TooManyRequests)
                else Response.json(jsonBody)
              }
            },
            permits = 8,
            cooldown = 200.millis,
            failureThreshold = 0.2,
            recoveryTiers = Some(Vector(2, 4, 8))
          )
          // Phase 1: trigger throttle-down
          fiber1 <- ZIO.foreachParDiscard(1 to 5) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get).exit
          }.fork
          _  <- TestClock.adjust(advanceWindow)
          _  <- fiber1.join
          s1 <- statsRef.get
          // Phase 2: successes with some 429s mixed in during recovery
          fiber2 <- ZIO.foreachDiscard(16 to 40) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get).catchAll(_ => ZIO.unit)
          }.fork
          _  <- TestClock.adjust(advanceWindow)
          _  <- fiber2.join
          s2 <- statsRef.get
        } yield assertTrue(
          s1.throttleDowns == 1L,
          s2.throttleDowns == 1L
        )
      }
    },
    test("min delay floor enforces minimum inter-request spacing") {
      ZIO.scoped {
        for {
          // Measure actual inter-request spacing: under TestClock the gaps reflect virtual sleeps
          // exactly, so the floor's enforcement is observable directly in the timestamps.
          timestamps <- Ref.make(List.empty[Long])
          (client, _, statsRef) <- makeClient(
            handler = _ =>
              for {
                now <- Clock.currentTime(TimeUnit.MILLISECONDS)
                _   <- timestamps.update(now :: _)
                _   <- ZIO.sleep(2.millis)
              } yield Response.json(jsonBody),
            permits = 2,
            minRequestDelayMs = 50
          )
          // Sequential so every request after the first goes through the floor check.
          fiber <- ZIO.foreachDiscard(1 to 10) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get)
          }.fork
          _  <- TestClock.adjust(advanceWindow)
          _  <- fiber.join
          s  <- statsRef.get
          ts <- timestamps.get.map(_.reverse)
          gaps = ts.sliding(2).collect { case List(a, b) => b - a }.toList
        } yield assertTrue(
          s.successes == 10L,
          ts.size == 10,
          gaps.forall(_ == 50L) // virtual time is exact under TestClock
        )
      }
    },
    test("min delay floor is inactive when maxPermits is 1") {
      ZIO.scoped {
        for {
          // `recoveryTiers` is what sets `ThrottleConfig.maxPermits` (it is `recoveryTiers.last`), and `permits = 1`
          // alone does not produce a single-permit *config*: `doublingTiers` floors the ladder at 2, so this test
          // used to run with maxPermits = 2 and passed only because a sleepless handler left the EMA at 0 and the
          // delay block was skipped for that reason instead. Pin the tier explicitly so the short-circuit under
          // test is the one actually being exercised.
          (client, _, statsRef) <- makeClient(
            handler = _ => ZIO.succeed(Response.json(jsonBody)),
            permits = 1,
            recoveryTiers = Some(Vector(1)),
            minRequestDelayMs = 500
          )
          urls = (1 to 3).map(i => URL.decode(s"http://test.example.com/api/$i").toOption.get)
          fiber <- fetchAll(client, urls).fork
          _     <- TestClock.adjust(advanceWindow)
          _     <- fiber.join
          s     <- statsRef.get
          // emaDelay short-circuits when maxPermits == 1, so no virtual sleeps from the floor.
        } yield assertTrue(s.emaDelayMs == 0L)
      }
    },
    test("min tier observation prevents premature recovery step-up") {
      ZIO.scoped {
        for {
          shouldFail <- Ref.make(true)
          (client, stateRef, _) <- makeClient(
            handler = { _ =>
              shouldFail.get.map { fail =>
                if (fail) Response(status = Status.TooManyRequests)
                else Response.json(jsonBody)
              }
            },
            permits = 8,
            cooldown = 50.millis,
            failureThreshold = 0.2,
            recoveryTiers = Some(Vector(2, 4, 8)),
            minTierObservation = 2.seconds
          )
          // Phase 1: throttle-down
          fiber1 <- ZIO.foreachParDiscard(1 to 5) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get).exit
          }.fork
          _ <- TestClock.adjust(1.second) // generous; daemon schedules cooldown(50)+observation(1950)
          // wait, won't fire until throttleDownAt + 2000ms.
          _         <- fiber1.join
          throttled <- stateRef.get
          throttleDownAt = throttled.throttledSince.getOrElse(0L)
          // Phase 2: switch to success, flush outcome window
          _ <- shouldFail.set(false)
          fiber2 <- ZIO.foreachDiscard(6 to 30) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get)
          }.fork
          _ <- TestClock.adjust(500.millis)
          _ <- fiber2.join
          // Advance past first step-up: cooldown=50ms + observation=2000ms = 2000ms gap (observation
          // dominates). Target throttleDownAt + 2100ms — small headroom past the transition.
          _          <- advanceTo(throttleDownAt + 2100)
          tier2State <- stateRef.get
          stepUpAt = tier2State.tierEnteredAt.getOrElse(-1L)
        } yield assertTrue(
          throttled.currentMax == 1L,
          tier2State.currentMax >= 2L,
          (stepUpAt - throttleDownAt) == 2000L // exact under TestClock: cooldown + observation residual
        )
      }
    },
    test("tier observation resets on each recovery step") {
      ZIO.scoped {
        for {
          shouldFail <- Ref.make(true)
          (client, stateRef, _) <- makeClient(
            handler = { _ =>
              shouldFail.get.map { fail =>
                if (fail) Response(status = Status.TooManyRequests)
                else Response.json(jsonBody)
              }
            },
            permits = 4,
            cooldown = 50.millis,
            failureThreshold = 0.2,
            recoveryTiers = Some(Vector(2, 4)),
            minTierObservation = 1.second
          )
          // Phase 1: throttle-down
          fiber1 <- ZIO.foreachParDiscard(1 to 5) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get).exit
          }.fork
          _         <- TestClock.adjust(500.millis)
          _         <- fiber1.join
          throttled <- stateRef.get
          throttleDownAt = throttled.throttledSince.getOrElse(0L)
          // Phase 2: successes
          _ <- shouldFail.set(false)
          fiber2 <- ZIO.foreachDiscard(6 to 30) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get)
          }.fork
          _ <- TestClock.adjust(200.millis)
          _ <- fiber2.join
          // Advance to throttleDownAt + 1100ms — past first step-up (gap = observation = 1000ms).
          _          <- advanceTo(throttleDownAt + 1100)
          tier2State <- stateRef.get
          // Then advance another 800ms (less than minTierObservation=1s) and verify still at tier 2.
          // This proves the observation timer resets at tier 2: even after 800ms post-step-up,
          // tier 4 transition hasn't fired.
          _              <- TestClock.adjust(800.millis)
          midObservation <- stateRef.get
          // Finally advance generously to drive full recovery.
          _          <- TestClock.adjust(advanceWindow)
          finalState <- stateRef.get
        } yield assertTrue(
          throttled.currentMax == 1L,
          tier2State.currentMax == 2L,
          midObservation.currentMax == 2L, // observation reset proven: tier 4 didn't fire mid-window
          finalState.currentMax == 4L      // tier 4 reached eventually
        )
      }
    },
    test("a connection error surviving the retry schedule dies with ChessComUnavailableException") {
      ZIO.scoped {
        val cause = new UnknownHostException("api.chess.com: Temporary failure in name resolution")
        for {
          (client, _, _) <- makeClient(handler = _ => ZIO.fail(cause))
          fiber          <- client.get[Payload](testUrl).exit.fork
          _              <- TestClock.adjust(advanceWindow)
          exit           <- fiber.join
        } yield assertTrue(exit.causeOption.flatMap(ChessComUnavailableException.in).exists(_.getCause eq cause))
      }
    },
    test("an outage still counts as a failure in the client's stats") {
      ZIO.scoped {
        for {
          (client, _, statsRef) <- makeClient(handler = _ => ZIO.fail(new UnknownHostException("down")))
          fiber                 <- client.get[Payload](testUrl).exit.fork
          _                     <- TestClock.adjust(advanceWindow)
          exit                  <- fiber.join
          s                     <- statsRef.get
        } yield assertTrue(isOutage(exit), s.failures == 1L, s.successes == 0L)
      }
    },
    test("no typed error handler can swallow an outage") {
      ZIO.scoped {
        for {
          (client, _, _) <- makeClient(handler = _ => ZIO.fail(new UnknownHostException("down")))
          fetch = client.get[Payload](testUrl).unit
          handled = List(
            "catchAll" -> fetch.catchAll(_ => ZIO.unit),
            "ignore"   -> fetch.ignore,
            "either"   -> fetch.either.unit,
            "orElse"   -> fetch.orElse(ZIO.unit),
            "retry"    -> fetch.retry(Schedule.recurs(1)),
            "foldZIO"  -> fetch.foldZIO(_ => ZIO.unit, ZIO.succeed(_)),
            "mapError" -> fetch.mapError(RuntimeException(_))
          )
          results <- ZIO.foreach(handled) { case (name, effect) =>
            for {
              fiber <- effect.exit.fork
              _     <- TestClock.adjust(advanceWindow)
              exit  <- fiber.join
            } yield assertTrue(isOutage(exit)).label(name)
          }
        } yield results.reduce(_ && _)
      }
    },
    test("HTTP 500 is not wrapped as ChessComUnavailableException") {
      ZIO.scoped {
        for {
          (client, _, _) <- makeClient(handler = _ => ZIO.succeed(Response(status = Status.InternalServerError)))
          fiber          <- client.get[Payload](testUrl).exit.fork
          _              <- TestClock.adjust(advanceWindow)
          exit           <- fiber.join
        } yield assertTrue(isStatus(exit, 500))
      }
    },
    test("network-down request logs the raw UnknownHostException in api_fetch_failure, not the wrapper") {
      ZIO.scoped {
        val downUrl = URL.decode("http://test.example.com/dns-down").toOption.get
        val cause   = new UnknownHostException("api.chess.com: Temporary failure in name resolution")
        for {
          (client, _, _) <- makeClient(handler = _ => ZIO.fail(cause))
          fiber          <- client.get[Payload](downUrl).exit.fork
          _              <- TestClock.adjust(advanceWindow)
          _              <- fiber.join
          errorTypes <- connectZIO(
            sql"SELECT error_type FROM api_fetch_failure WHERE url = ${downUrl.encode}".query[String].run()
          )
        } yield assertTrue(
          errorTypes.nonEmpty,                           // every attempt recorded a row
          errorTypes.forall(_ == "UnknownHostException") // root cause, never the ChessComUnavailableException wrapper
        )
      }
    },
    suiteTimingStats,
    suiteAbsence,
    suiteServerErrors,
    suiteStatsAccumulator,
    suiteConfig
  ).provideShared(
    FreshSchemaLayer("test_client_throttling", Tables.ensureTables)
  ) @@ TestAspect.timeout(15.seconds)

  // Timing stats: these two deliberately run on the real clock, and the intent is wall-clock integration.
  // Test 1 calls `fetchAll` synchronously, so the handler's `ZIO.sleep` would block forever under TestClock and
  // `latencyMinMs` would measure virtual sleeps. Test 2's `foreachParDiscard` holds 429-retry loops on
  // `Schedule.exponential`, and its `repeatUntil(!s.coolingDown)` polls for a cooldown that never expires
  // without `TestClock.adjust`. Migrating means fork + adjust per phase and a staged adjust for `repeatUntil`.

  private def suiteTimingStats = suite("timing stats")(
    test("successful requests populate gate wait, EMA delay, and latency") {
      ZIO.scoped {
        for {
          (client, _, statsRef) <- makeClient(
            handler = _ => ZIO.sleep(5.millis).as(Response.json(jsonBody)),
            permits = 2
          )
          urls = (1 to 5).map(i => URL.decode(s"http://test.example.com/api/$i").toOption.get)
          _ <- fetchAll(client, urls)
          s <- statsRef.get
        } yield assertTrue(
          s.successes == 5L,
          s.gateWaitMs >= 0L,
          s.emaDelayMs >= 0L,
          s.latencyCount == 5L,
          s.latencyMinMs > 0L
        )
      }
    },
    test("throttle-down and recovery records throttled duration") {
      ZIO.scoped {
        for {
          shouldFail <- Ref.make(true)
          (client, stateRef, statsRef) <- makeClient(
            handler = { _ =>
              shouldFail.get.map { fail =>
                if (fail) Response(status = Status.TooManyRequests)
                else Response.json(jsonBody)
              }
            },
            permits = 20,
            cooldown = 100.millis,
            failureThreshold = 0.2
          )
          // Trigger throttle-down
          _ <- ZIO.foreachParDiscard(1 to 5) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get).exit
          }
          // Switch to success and drive recovery
          _ <- shouldFail.set(false)
          _ <- ZIO.foreachDiscard(6 to 30) { i =>
            client.get[Payload](URL.decode(s"http://test.example.com/api/$i").toOption.get)
          }
          // Poll until full recovery, which flushes throttledMs. Live-clock (see suite comment): the budget must
          // absorb CI-runner scheduling jitter over the 100ms cooldown. 12s sits deliberately UNDER the suite's
          // `@@ timeout(15.seconds)` so this specific "recovery did not complete" message fires first, instead of a
          // tight 5s that a loaded runner can trip.
          _ <- stateRef.get.repeatUntil(s => !s.coolingDown)
            .timeoutFail(new RuntimeException("recovery did not complete"))(12.seconds)
          s <- statsRef.get
        } yield assertTrue(
          s.throttleDowns >= 1L,
          s.throttledMs > 0L
        )
      }
    }
  ) @@ TestAspect.withLiveClock

  // ==========================================================================
  // ClientStatsAccumulator (pure)
  // ==========================================================================

  // Absence is an answer (#234): a reported 404 completes the exchange, so it is a value the caller folds on, not
  // an error. The internal-error 404 is the control — it looks identical at the status line and must stay a failure.
  // reportedNotFoundBody / internalErrorBody / notFoundClient live in TestChessComClientSupport.

  private def missUrl(path: String): URL = testUrl.addPath(path)

  private def suiteAbsence = suite("absence is an answer")(
    test("a reported 404 yields Missing and counts as a completed exchange") {
      ZIO.scoped {
        for {
          (client, _, statsRef) <- notFoundClient(reportedNotFoundBody)
          result                <- client.getResult[Payload](missUrl("absent"))
          stats                 <- statsRef.get
        } yield assertTrue(
          result.isInstanceOf[FetchResult.Missing],
          stats.successes == 1L,
          stats.failures == 0L,
          stats.errorsOther == 0L
        )
      }
    },
    test("a reported 404 is still written to api_fetch_failure") {
      val url = missUrl("absent-recorded")
      ZIO.scoped {
        for {
          (client, _, _) <- notFoundClient(reportedNotFoundBody)
          _              <- client.getResult[Payload](url)
          rows <- connectZIO(
            sql"SELECT error_type FROM api_fetch_failure WHERE url = ${url.encode}".query[String].run()
          )
        } yield assertTrue(rows == Vector("ReportedNotFound"))
      }
    },
    // Its page is 1.3 MB and differs every time, so storing it filled the body store (#670).
    test("a 429 is recorded without its body; other failures keep theirs") {
      ZIO.scoped {
        for {
          status <- Ref.make(Status.TooManyRequests: Status)
          (client, _, _) <- makeClient(
            handler = _ => status.get.map(s => Response(status = s, body = Body.fromString("a page"))),
            max429Retries = 0
          )
          refusedUrl = missUrl("recorded-429")
          brokenUrl  = missUrl("recorded-500")
          _    <- client.get[Payload](refusedUrl).exit
          _    <- status.set(Status.InternalServerError)
          _    <- client.get[Payload](brokenUrl).exit
          rows <- ApiFetchFailure.selectRecent(Instant.EPOCH)
          recorded = (url: URL) => rows.filter(_.url == url.encode).map(row => (row.errorMessage, row.responseBody))
        } yield assertTrue(
          recorded(refusedUrl) == List((Some("429"), None)),
          recorded(brokenUrl) == List((Some("500"), Some("a page")))
        )
      }
    },
    test("get still fails on absence, with the reported 404 the recovery combinators match on") {
      ZIO.scoped {
        for {
          (client, _, statsRef) <- notFoundClient(reportedNotFoundBody)
          error                 <- client.get[Payload](missUrl("absent-get")).either
          stats                 <- statsRef.get
          // The exchange succeeded; only this caller's policy turned it into a failure, so the counters say so.
        } yield assertTrue(
          error.left.exists(_.isInstanceOf[ReportedNotFound]),
          stats.successes == 1L,
          stats.failures == 0L
        )
      }
    },
    test("getOptional yields None on absence") {
      ZIO.scoped {
        for {
          (client, _, statsRef) <- notFoundClient(reportedNotFoundBody)
          result                <- client.getOptional[Payload](missUrl("absent-optional"))
          stats                 <- statsRef.get
        } yield assertTrue(result.isEmpty, stats.successes == 1L, stats.errorsOther == 0L)
      }
    },
    test("a 404 carrying an internal-error body is a failure, not an absence") {
      ZIO.scoped {
        for {
          (client, _, statsRef) <- notFoundClient(internalErrorBody)
          error                 <- client.getResult[Payload](missUrl("broken")).either
          stats                 <- statsRef.get
        } yield assertTrue(
          error.left.exists(e => e.isInstanceOf[HttpStatusException] && !e.isInstanceOf[ReportedNotFound]),
          stats.failures == 1L,
          stats.errorsOther == 1L,
          stats.successes == 0L
        )
      }
    },
    test("a 500 is a failure") {
      ZIO.scoped {
        for {
          (client, _, statsRef) <- makeClient(_ => ZIO.succeed(Response(status = Status.InternalServerError)))
          _                     <- client.getResult[Payload](missUrl("server-error")).either
          stats                 <- statsRef.get
        } yield assertTrue(stats.failures == 1L, stats.errorsOther == 1L, stats.successes == 0L)
      }
    }
  )

  /** A client answering each request with `answer(path, attempt)`, `attempt` counting from 0 per path. */
  private def scriptedClient(answer: (String, Int) => Status) =
    for {
      attemptsRef <- Ref.make(Map.empty[String, Int])
      made <- makeClient { request =>
        val path = request.url.path.encode
        attemptsRef.modify(m => (m.getOrElse(path, 0), m.updated(path, m.getOrElse(path, 0) + 1))).map { attempt =>
          val status = answer(path, attempt)
          if (status == Status.Ok) { Response.json(jsonBody) }
          else { Response(status = status) }
        }
      }
    } yield (made._1, made._2, made._3, attemptsRef)

  private def failureOf(exit: Exit[Throwable, Any]): Option[Throwable] = exit.causeOption.flatMap(_.failureOption)

  private def isStatus(exit: Exit[Throwable, Any], code: Int): Boolean =
    failureOf(exit).exists {
      case e: HttpStatusException => e.statusCode == code
      case _                      => false
    }

  private def suiteServerErrors = suite("server errors")(
    test("a gateway 5xx (502 to 504, 520 to 524) is retried and succeeds on a later attempt") {
      ZIO.foreach(List(502, 503, 504, 520, 521, 522, 523, 524).map(Status.fromInt)) { status =>
        ZIO.scoped {
          for {
            (client, _, statsRef, attemptsRef) <- scriptedClient((_, n) => if (n == 0) status else Status.Ok)
            fiber                              <- client.get[Payload](missUrl(s"brief-${status.code}")).fork
            _                                  <- TestClock.adjust(advanceWindow)
            result                             <- fiber.join
            attempts                           <- attemptsRef.get
            s                                  <- statsRef.get
          } yield assertTrue(
            result.value == "ok",
            attempts.values.toList == List(2),
            s.attempts == 2L,
            s.successes == 1L,
            s.failures == 0L
          ).label(status.code.toString)
        }
      }.map(_.reduce(_ && _))
    },
    test("a 500 is not retried") {
      ZIO.scoped {
        for {
          (client, _, _, attemptsRef) <- scriptedClient((_, _) => Status.InternalServerError)
          fiber                       <- client.get[Payload](missUrl("stuck")).exit.fork
          _                           <- TestClock.adjust(advanceWindow)
          exit                        <- fiber.join
          attempts                    <- attemptsRef.get
        } yield assertTrue(isStatus(exit, 500), attempts.values.toList == List(1))
      }
    },
    test("a gateway error that outlasts its retries surfaces as HttpStatusException") {
      ZIO.scoped {
        for {
          (client, _, _, attemptsRef) <- scriptedClient((_, _) => Status.BadGateway)
          fiber                       <- client.get[Payload](missUrl("gateway-always")).exit.fork
          _                           <- TestClock.adjust(advanceWindow)
          exit                        <- fiber.join
          attempts                    <- attemptsRef.get
          // makeClient's 2 server-error retries: 3 attempts in all.
        } yield assertTrue(isStatus(exit, 502), attempts.values.toList == List(3))
      }
    },
    test("every retried attempt is still written to api_fetch_failure") {
      val url = missUrl("gateway-recorded")
      ZIO.scoped {
        for {
          (client, _, _, _) <- scriptedClient((_, n) => if (n < 2) Status.BadGateway else Status.Ok)
          fiber             <- client.get[Payload](url).fork
          _                 <- TestClock.adjust(advanceWindow)
          _                 <- fiber.join
          rows <- connectZIO(
            sql"SELECT error_message FROM api_fetch_failure WHERE url = ${url.encode}".query[Option[String]].run()
          )
        } yield assertTrue(rows == Vector(Some("502"), Some("502")))
      }
    },
    test("retried 5xx are not a throttle signal") {
      val urls = (1 to 12).map(i => missUrl(s"gateway-many-$i"))
      ZIO.scoped {
        for {
          (client, stateRef, statsRef, _) <- scriptedClient((_, n) => if (n == 0) Status.BadGateway else Status.Ok)
          fiber                           <- fetchAll(client, urls).fork
          _                               <- TestClock.adjust(advanceWindow)
          results                         <- fiber.join
          state                           <- stateRef.get
          s                               <- statsRef.get
          // 24 outcomes, half of them 502: well past min-sample-size 10 and threshold 0.2, were a 5xx a failure.
        } yield assertTrue(results.size == 12, s.throttleDowns == 0L, state.currentMax == 5L)
      }
    },
    test("5xx from five different URLs in a row die with ChessComUnavailableException") {
      ZIO.scoped {
        for {
          client <- serverErrorClient
          exits  <- ZIO.foreach((1 to 5).toList)(i => client.get[Payload](missUrl(s"outage-$i")).exit)
        } yield assertTrue(
          exits.take(4).forall(isStatus(_, 500)),
          exits.last.causeOption.flatMap(ChessComUnavailableException.in).exists { e =>
            e.getMessage.contains("5 different URLs") && e.getCause.isInstanceOf[HttpStatusException]
          }
        )
      }
    },
    test("one URL failing again and again stays an HttpStatusException") {
      ZIO.scoped {
        for {
          client <- serverErrorClient
          exits  <- ZIO.foreach((1 to 6).toList)(_ => client.get[Payload](missUrl("stuck-again")).exit)
        } yield assertTrue(exits.forall(isStatus(_, 500)))
      }
    },
    test("an answer between 5xx failures ends the streak") {
      val paths = (1 to 4).map(i => s"before-$i") ++ List("answers") ++ (1 to 4).map(i => s"after-$i")
      ZIO.scoped {
        for {
          (client, _, _, _) <- scriptedClient { (path, _) =>
            if (path.endsWith("answers")) Status.Ok else Status.InternalServerError
          }
          exits <- ZIO.foreach(paths.toList)(p => client.get[Payload](missUrl(p)).exit)
        } yield assertTrue(!exits.exists(isOutage))
      }
    },
    test("a 429 or a Cloudflare challenge does not end the streak") {
      val paths = (1 to 4).map(i => s"down-$i") ++ List("rate-limited", "challenged", "down-5")
      ZIO.scoped {
        for {
          (client, _, _) <- makeClient(
            handler = { request =>
              val path = request.url.path.encode
              ZIO.succeed {
                if (path.endsWith("rate-limited")) { Response(status = Status.TooManyRequests) }
                else if (path.endsWith("challenged")) {
                  Response(status = Status.Forbidden, body = Body.fromString(cfBody))
                } else { Response(status = Status.InternalServerError) }
              }
            },
            permits = 5
          )
          fiber <- ZIO.foreach(paths.toList)(p => client.get[Payload](missUrl(p)).exit).fork
          _     <- TestClock.adjust(advanceWindow)
          exits <- fiber.join
        } yield assertTrue(isOutage(exits.last), !exits.init.exists(isOutage))
      }
    }
  )

  private def suiteStatsAccumulator = suite("ClientStatsAccumulator")(
    test("incErrorOther increments errorsOther only") {
      val s = ClientStatsAccumulator().incErrorOther.incErrorOther
      assertTrue(s.errorsOther == 2L, s.errorsCf403 == 0L, s.errors429 == 0L)
    },
    test("incCf403AtTier increments both errorsCf403 and per-tier map") {
      val s = ClientStatsAccumulator()
        .incCf403AtTier(8)
        .incCf403AtTier(8)
        .incCf403AtTier(4)
      assertTrue(
        s.errorsCf403 == 3L,
        s.errorsCf403ByTier == Map(8 -> 2L, 4 -> 1L),
        s.errors429 == 0L,
        s.errorsOther == 0L
      )
    },
    test("recordLatency tracks min, max, and histogram buckets") {
      val s = ClientStatsAccumulator()
        .recordLatency(30)   // bucket 0: 0-50
        .recordLatency(75)   // bucket 1: 50-100
        .recordLatency(150)  // bucket 2: 100-200
        .recordLatency(300)  // bucket 3: 200-500
        .recordLatency(800)  // bucket 4: 500-1000
        .recordLatency(1500) // bucket 5: 1000+
      assertTrue(
        s.latencyMinMs == 30L,
        s.latencyMaxMs == 1500L,
        s.latencySumMs == 2855L,
        s.latencyCount == 6L,
        s.latencyBuckets == Vector(1L, 1L, 1L, 1L, 1L, 1L)
      )
    },
    test("recordLatency assigns boundary values to lower bucket") {
      // Exactly 50 is NOT < 50, so it goes to the 50-100 bucket
      val s = ClientStatsAccumulator()
        .recordLatency(50)
        .recordLatency(100)
        .recordLatency(1000)
      assertTrue(
        s.latencyBuckets == Vector(0L, 1L, 1L, 0L, 0L, 1L)
      )
    },
    test("updatePeak tracks maximum concurrent") {
      val s = ClientStatsAccumulator()
        .updatePeak(3)
        .updatePeak(1)
        .updatePeak(5)
        .updatePeak(2)
      assertTrue(s.peakConcurrent == 5)
    },
    test("addGateWait accumulates total") {
      val s = ClientStatsAccumulator().addGateWait(100).addGateWait(50)
      assertTrue(s.gateWaitMs == 150L)
    },
    test("addEmaDelay accumulates total") {
      val s = ClientStatsAccumulator().addEmaDelay(200).addEmaDelay(30)
      assertTrue(s.emaDelayMs == 230L)
    },
    test("addThrottled accumulates total") {
      val s = ClientStatsAccumulator().addThrottled(5000).addThrottled(3000)
      assertTrue(s.throttledMs == 8000L)
    },
    test("addActiveMs accumulates total") {
      val s = ClientStatsAccumulator().addActiveMs(100).addActiveMs(200)
      assertTrue(s.activeMs == 300L)
    },
    test("ThrottleConfig.nextTier walks up the recovery ladder") {
      val cfg = ChessComClient.ThrottleConfig(
        recoveryTiers = Vector(2, 4, 6, 8),
        cooldown = 30.seconds,
        cfCooldown = 5.seconds,
        retryBase = 1.second,
        cfRetryDelay = 10.seconds,
        connectionRetryBase = 1.second,
        max429Retries = 5,
        maxCfRetries = 2,
        maxConnectionRetries = 3,
        serverErrorRetryBase = 1.second,
        maxServerErrorRetries = 4,
        failureWindowSize = 20,
        failureThreshold = 0.2,
        minSampleSize = 10,
        minRequestDelayMs = 0,
        minTierObservation = Duration.Zero,
        emaTauMs = 500L
      )
      assertTrue(
        cfg.maxPermits == 8L,
        cfg.nextTier(1) == 2L,
        cfg.nextTier(2) == 4L,
        cfg.nextTier(4) == 6L,
        cfg.nextTier(6) == 8L,
        cfg.nextTier(8) == 8L, // at top, stays at top
        cfg.nextTier(3) == 4L  // between tiers, goes to next
      )
    },
    test("ThrottleConfig.previousTier walks down the recovery ladder") {
      val cfg = ChessComClient.ThrottleConfig(
        recoveryTiers = Vector(2, 4, 6, 8),
        cooldown = 30.seconds,
        cfCooldown = 5.seconds,
        retryBase = 1.second,
        cfRetryDelay = 10.seconds,
        connectionRetryBase = 1.second,
        max429Retries = 5,
        maxCfRetries = 2,
        maxConnectionRetries = 3,
        serverErrorRetryBase = 1.second,
        maxServerErrorRetries = 4,
        failureWindowSize = 20,
        failureThreshold = 0.2,
        minSampleSize = 10,
        minRequestDelayMs = 0,
        minTierObservation = Duration.Zero,
        emaTauMs = 500L
      )
      assertTrue(
        cfg.previousTier(8) == 6L,
        cfg.previousTier(6) == 4L,
        cfg.previousTier(4) == 2L,
        cfg.previousTier(2) == 1L, // below first tier, falls to 1
        cfg.previousTier(1) == 1L, // already at 1, stays at 1
        cfg.previousTier(5) == 4L  // between tiers, goes to previous
      )
    },
    test("ThrottleConfig rejects invalid recovery tiers") {
      val cases = List(
        Vector.empty[Int], // empty
        Vector(0, 2, 4),   // contains 0
        Vector(4, 2, 8),   // not sorted
        Vector(2, 2, 4)    // duplicates
      )
      assertTrue(cases.forall { tiers =>
        Try(
          ChessComClient.ThrottleConfig(
            recoveryTiers = tiers,
            cooldown = 30.seconds,
            cfCooldown = 5.seconds,
            retryBase = 1.second,
            cfRetryDelay = 10.seconds,
            connectionRetryBase = 1.second,
            max429Retries = 5,
            maxCfRetries = 2,
            maxConnectionRetries = 3,
            serverErrorRetryBase = 1.second,
            maxServerErrorRetries = 4,
            failureWindowSize = 20,
            failureThreshold = 0.2,
            minSampleSize = 10,
            minRequestDelayMs = 0,
            minTierObservation = Duration.Zero,
            emaTauMs = 500L
          )
        ).isFailure
      })
    },
    test("ThrottleConfig rejects invalid timing and window values") {
      val tiers = Vector(2, 4, 8)
      def cfg(
        cooldown: Duration = 30.seconds,
        cfCooldown: Duration = 5.seconds,
        retryBase: Duration = 1.second,
        cfRetryDelay: Duration = 10.seconds,
        connectionRetryBase: Duration = 1.second,
        max429Retries: Int = 5,
        maxCfRetries: Int = 2,
        maxConnectionRetries: Int = 3,
        serverErrorRetryBase: Duration = 1.second,
        maxServerErrorRetries: Int = 4,
        failureWindowSize: Int = 20,
        failureThreshold: Double = 0.2,
        minSampleSize: Int = 10,
        minRequestDelayMs: Long = 0,
        minTierObservation: Duration = Duration.Zero,
        emaTauMs: Long = 500
      ) = Try(
        ChessComClient.ThrottleConfig(
          recoveryTiers = tiers,
          cooldown = cooldown,
          cfCooldown = cfCooldown,
          retryBase = retryBase,
          cfRetryDelay = cfRetryDelay,
          connectionRetryBase = connectionRetryBase,
          max429Retries = max429Retries,
          maxCfRetries = maxCfRetries,
          maxConnectionRetries = maxConnectionRetries,
          serverErrorRetryBase = serverErrorRetryBase,
          maxServerErrorRetries = maxServerErrorRetries,
          failureWindowSize = failureWindowSize,
          failureThreshold = failureThreshold,
          minSampleSize = minSampleSize,
          minRequestDelayMs = minRequestDelayMs,
          minTierObservation = minTierObservation,
          emaTauMs = emaTauMs
        )
      )
      assertTrue(
        cfg(cooldown = (-1).seconds).isFailure,
        cfg(cfCooldown = (-1).seconds).isFailure,
        cfg(retryBase = 0.seconds).isFailure, // must be strictly positive
        cfg(retryBase = (-1).seconds).isFailure,
        cfg(cfRetryDelay = (-1).seconds).isFailure,
        cfg(connectionRetryBase = 0.seconds).isFailure, // must be strictly positive
        cfg(connectionRetryBase = (-1).seconds).isFailure,
        cfg(max429Retries = -1).isFailure,
        cfg(maxCfRetries = -1).isFailure,
        cfg(maxConnectionRetries = -1).isFailure,
        cfg(serverErrorRetryBase = 0.seconds).isFailure, // must be strictly positive
        cfg(serverErrorRetryBase = (-1).seconds).isFailure,
        cfg(maxServerErrorRetries = -1).isFailure,
        cfg(failureWindowSize = 0).isFailure,
        cfg(failureWindowSize = -1).isFailure,
        cfg(minSampleSize = 0).isFailure,
        cfg(minSampleSize = 25).isFailure, // > windowSize (20)
        cfg(failureThreshold = -0.01).isFailure,
        cfg(failureThreshold = 1.01).isFailure,
        cfg(minRequestDelayMs = -1).isFailure,
        cfg(minTierObservation = (-1).seconds).isFailure,
        cfg(emaTauMs = 0).isFailure, // must be strictly positive
        cfg(emaTauMs = -1).isFailure,
        // Edge cases that SHOULD be accepted
        cfg(cooldown = 0.seconds).isSuccess, // 0 cooldown = immediate recovery
        cfg(failureThreshold = 0.0).isSuccess,
        cfg(failureThreshold = 1.0).isSuccess,
        cfg(minSampleSize = 20).isSuccess, // equal to windowSize
        cfg(minRequestDelayMs = 0).isSuccess,
        cfg(minTierObservation = Duration.Zero).isSuccess
      )
    },
    test("incAttemptAtTier increments both total and per-tier counters") {
      val s = ClientStatsAccumulator()
        .incAttemptAtTier(8)
        .incAttemptAtTier(8)
        .incAttemptAtTier(4)
        .incAttemptAtTier(1)
      assertTrue(
        s.attempts == 4L,
        s.attemptsByTier == Map(8 -> 2L, 4 -> 1L, 1 -> 1L)
      )
    },
    test("incError429AtTier increments both errors429 and per-tier map") {
      val s = ClientStatsAccumulator()
        .incError429AtTier(8)
        .incError429AtTier(8)
        .incError429AtTier(4)
      assertTrue(
        s.errors429 == 3L,
        s.errors429ByTier == Map(8 -> 2L, 4 -> 1L)
      )
    },
    test("serializeTierMap produces sorted pipe-delimited string") {
      assertTrue(
        ClientStatsAccumulator.serializeTierMap(Map(8 -> 5L, 2 -> 3L, 4 -> 1L)) == "2:3|4:1|8:5",
        ClientStatsAccumulator.serializeTierMap(Map.empty) == ""
      )
    }
  )

  private def suiteConfig = suite("ChessComClientConfig")(
    test("ChessComClientConfig loads from test application.conf") {
      for {
        settings <- Settings.load
        cfg      <- ChessComClient.loadConfig(settings)
        tc       <- ZIO.attempt(cfg.toThrottleConfig)
      } yield assertTrue(
        cfg.contactEmail == "test@test.com",
        cfg.recoveryTiers == Vector(2, 4),
        cfg.cooldownSeconds == 1L,
        cfg.cfCooldownSeconds == 1L,
        cfg.failureWindowSize == 20,
        cfg.failureThreshold == 0.2,
        cfg.minSampleSize == 10,
        cfg.minRequestDelayMs == 0L,
        cfg.minTierObservationSeconds == 0L,
        cfg.retryBaseSeconds == 1L,
        cfg.cfRetryDelaySeconds == 1L,
        cfg.connectionRetryBaseSeconds == 1L,
        cfg.max429Retries == 2,
        cfg.maxCfRetries == 1,
        cfg.maxConnectionRetries == 2,
        cfg.serverErrorRetryBaseSeconds == 3L,
        cfg.maxServerErrorRetries == 2,
        cfg.statsFlushIntervalSeconds == 30L,
        tc.maxPermits == 4L,
        tc.cooldown == 1.second,
        tc.retryBase == 1.second,
        tc.serverErrorRetryBase == 3.seconds
      )
    },
    test("ChessComClientConfig refuses a blank contact email") {
      val blank = ConfigFactory.load().withValue("chess-com-client.contact-email", ConfigValueFactory.fromAnyRef(" "))
      for {
        exit <- ChessComClient.loadConfig(Settings.from(blank)).exit
      } yield assertTrue(exit.causeOption.flatMap(_.failureOption).exists(_.getMessage.contains("CCAS_CONTACT_EMAIL")))
    },
    // A program that never calls Chess.com (`Tables`) must load config without CCAS_CONTACT_EMAIL. Resolves the shipped
    // file with no environment at all, so CI's exported CCAS_CONTACT_EMAIL cannot make it pass.
    test("the shipped application.conf resolves with no environment") {
      for {
        resolved <- ZIO.attempt {
          ConfigFactory
            .parseFile(new File("src/main/resources/application.conf"))
            .resolve(ConfigResolveOptions.defaults().setUseSystemEnvironment(false))
        }
      } yield assertTrue(resolved.getString("chess-com-client.contact-email").isEmpty)
    }
  )
}
