package ccas.utils.client

import java.io.{File, IOException}
import java.net.UnknownHostException
import java.time.Instant

import scala.util.Try

import com.augustnagro.magnum.sql
import com.typesafe.config.{ConfigFactory, ConfigResolveOptions, ConfigValueFactory}
import io.netty.handler.codec.PrematureChannelClosureException
import zio.*
import zio.http.*
import zio.test.*

import ccas.analysis.tables.Tables
import ccas.utils.ProgressDisplay
import ccas.utils.client.ChessComClient.ChessComClientConfig
import ccas.utils.client.TestChessComClientSupport.*
import ccas.utils.config.Settings
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient}
import ccas.utils.sql.PostgresClient.connectZIO

object TestChessComClientThrottling extends ZIOSpecDefault {

  // Generous virtual time for a request to finish in, its retries and a first pause of 10 s included.
  private val advanceWindow: Duration = 60.seconds

  private def url(path: String): URL = testUrl.addPath(path)

  private val refusal: Response = Response(status = Status.TooManyRequests)

  private val challenge: Response = Response(status = Status.Forbidden, body = Body.fromString(cfBody))

  /** Every rate-limit line logged so far, with its annotations. */
  private val rateLimitLines: UIO[Chunk[ZTestLogger.LogEntry]] =
    ZTestLogger.logOutput.map(_.filter(_.annotations.get(ProgressDisplay.LogSource).contains("rate-limit")))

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
    suitePauses,
    suitePacing,
    test("non-CF 403 is an answer: it is not retried and pauses nothing") {
      ZIO.scoped {
        for {
          counter <- Ref.make(0)
          (client, pacerRef, statsRef) <- makeClient { _ =>
            counter.getAndUpdate(_ + 1).as(Response(status = Status.Forbidden, body = Body.fromString("Forbidden")))
          }
          _     <- client.get[Payload](testUrl).exit
          count <- counter.get
          s     <- statsRef.get
          pacer <- pacerRef.get
        } yield assertTrue(
          count == 1,
          s.attempts == 1L,
          s.failures == 1L,
          pacer.pauseOption.isEmpty,
          pacer.answers.size == 1
        )
      }
    },
    test("a connection error pauses nothing") {
      for {
        (client, pacerRef, _) <- makeClient(_ => ZIO.fail(IOException("Connection reset")))
        fiber                 <- client.get[Payload](testUrl).exit.fork
        _                     <- TestClock.adjust(advanceWindow)
        _                     <- fiber.join
        pacer                 <- pacerRef.get
      } yield assertTrue(pacer.pauseOption.isEmpty, pacer.answers.isEmpty)
    },
    test("latency measures the HTTP exchange only, never the cache write (#216)") {
      for {
        fsStore <- ZIO.service[BodyStore]
        // The body is this test's own: one a sibling already stored is not uploaded again (#664), so never slow.
        (client, _, statsRef) <- makeClient { _ =>
          ZIO.sleep(20.millis).as(Response.json("""{"value":"latency-window-unique"}"""))
        }.provideSomeLayer[PostgresClient](ZLayer.succeed[BodyStore](new SlowWriteBodyStore(fsStore, 500.millis)))
        fiber <- client.get[Payload](url("latency-window")).fork
        _     <- TestClock.adjust(advanceWindow)
        _     <- fiber.join
        s     <- statsRef.get
        // activeMs keeps the wider window on purpose: a slot is held across the store write.
      } yield assertTrue(s.latencyMaxMs == 20L, s.activeMs >= 520L)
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
    test("pending requests cancel promptly on interruption") {
      ZIO.scoped {
        for {
          served <- Ref.make(0)
          // Slow handler: each request takes 500ms, only 1 slot so requests queue at the gate
          (client, _, _) <- makeClient(
            handler = { _ =>
              served.update(_ + 1) *> ZIO.sleep(500.millis).as(Response.json(jsonBody))
            },
            maxInFlight = 1
          )
          urls = (1 to 20).map(i => URL.decode(s"http://test.example.com/api/$i").toOption.get)
          fiber <- ZIO.foreachPar(urls)(client.get[Payload]).withParallelism(client.maxInFlight).fork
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
    test("min delay floor enforces minimum inter-request spacing") {
      ZIO.scoped {
        for {
          // Measure actual inter-request spacing: under TestClock the gaps reflect virtual sleeps
          // exactly, so the floor's enforcement is observable directly in the timestamps.
          timestamps <- Ref.make(List.empty[Long])
          (client, _, statsRef) <- makeClient(
            handler = _ =>
              for {
                at <- now
                _  <- timestamps.update(at :: _)
                _  <- ZIO.sleep(2.millis)
              } yield Response.json(jsonBody),
            maxInFlight = 2,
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
    test("a connection error surviving the retry schedule dies with ChessComUnavailableException") {
      ZIO.scoped {
        val cause = new UnknownHostException("api.chess.com: Temporary failure in name resolution")
        for {
          (client, _, _) <- makeClient(handler = _ => ZIO.fail(cause))
          fiber          <- client.get[Payload](testUrl).exit.fork
          _              <- TestClock.adjust(advanceWindow)
          exit           <- fiber.join
        } yield assertTrue(outageOf(exit).exists(_.getCause eq cause))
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
    suiteAbsence,
    suiteServerErrors,
    suiteStatsAccumulator,
    suiteConfig
  ).provideShared(
    FreshSchemaLayer("test_client_throttling", Tables.ensureTables)
  ) @@ TestAspect.timeout(15.seconds)

  private def suitePauses = suite("refusals")(
    test("a refused request is sent again once the pause is over") {
      for {
        sentAt <- Ref.make(Vector.empty[Long])
        (client, _, statsRef) <- makeClient { _ =>
          now.flatMap(at => sentAt.modify(sent => (if (sent.isEmpty) refusal else Response.json(jsonBody), sent :+ at)))
        }
        fiber  <- client.get[Payload](testUrl).fork
        _      <- TestClock.adjust(advanceWindow)
        result <- fiber.join
        sent   <- sentAt.get
        s      <- statsRef.get
      } yield assertTrue(
        result.value == "ok",
        sent == Vector(0L, 10_000L),
        (s.requests, s.attempts, s.errors429, s.successes, s.failures) == (1L, 2L, 1L, 1L, 0L),
        (s.throttleDowns, s.throttledMs) == (1L, 10_000L)
      )
    },
    test("a refusal pauses every request, not only the one refused") {
      for {
        sentAt <- Ref.make(Vector.empty[Long])
        (client, _, _) <- makeClient { _ =>
          now.flatMap(at => sentAt.modify(sent => (if (sent.isEmpty) refusal else Response.json(jsonBody), sent :+ at)))
        }
        refused <- client.get[Payload](url("pause-refused")).fork
        _       <- TestClock.adjust(1.second)
        other   <- client.get[Payload](url("pause-other")).fork
        _       <- TestClock.adjust(advanceWindow)
        _       <- refused.join *> other.join
        sent    <- sentAt.get
      } yield assertTrue(sent == Vector(0L, 10_000L, 10_000L))
    },
    test("a Cloudflare challenge pauses and is retried, and leaves the pace alone") {
      for {
        asked <- Ref.make(0)
        (client, pacerRef, statsRef) <- makeClient(
          handler = _ => asked.getAndUpdate(_ + 1).map(n => if (n == 0) challenge else Response.json(jsonBody)),
          minRequestDelayMs = 100
        )
        fiber  <- client.get[Payload](url("challenged-once")).fork
        _      <- TestClock.adjust(advanceWindow)
        result <- fiber.join
        s      <- statsRef.get
        pacer  <- pacerRef.get
      } yield assertTrue(
        result.value == "ok",
        (s.attempts, s.errorsCf403, s.errors429, s.throttledMs) == (2L, 1L, 0L, 10_000L),
        pacer.paceOption.isEmpty
      )
    },
    test("a one-minute block loses no request, even from a job that sends one at a time") {
      for {
        (client, _, statsRef) <- makeClient(
          handler = _ =>
            now.flatMap { at =>
              val blocked = at >= 1_000 && at < 61_000
              ZIO.sleep(400.millis).as(if (blocked) refusal else Response.json(jsonBody))
            },
          max429Retries = 1
        )
        fiber <- ZIO.foreach(Chunk.fromIterable(1 to 5))(i => client.get[Payload](url(s"serial-block-$i"))).fork
        _     <- TestClock.adjust(2.minutes)
        read  <- fiber.join
        s     <- statsRef.get
      } yield assertTrue(read.size == 5, s.failures == 0L, s.errors429 == 3L)
    },
    test("refusals during a block do not use up a request's retries") {
      for {
        (client, _, statsRef) <- makeClient(
          handler = _ => now.map(at => if (at < 300_000) refusal else Response.json(jsonBody)),
          max429Retries = 1
        )
        fiber  <- client.get[Payload](url("long-block")).fork
        _      <- TestClock.adjust(7.minutes)
        result <- fiber.join
        s      <- statsRef.get
      } yield assertTrue(
        result.value == "ok",
        // Paused for 10, 20 and 40 s, then for a minute four times.
        (s.errors429, s.throttleDowns, s.throttledMs) == (7L, 7L, 310_000L)
      )
    },
    test("a URL refused while others are answered still fails after its retries") {
      for {
        (client, _, _) <- makeClient(
          handler = request =>
            if (request.url.path.encode.endsWith("poisoned")) ZIO.sleep(300.millis).as(refusal)
            else ZIO.sleep(100.millis).as(Response.json(jsonBody)),
          max429Retries = 2
        )
        others   <- (ZIO.sleep(1.second) *> client.getUncached[Payload](url("answered"))).forever.fork
        poisoned <- client.get[Payload](url("poisoned")).exit.fork
        _        <- TestClock.adjust(advanceWindow)
        exit     <- poisoned.join
        _        <- others.interrupt
      } yield assertTrue(isStatus(exit, 429))
    },
    test("setting the computer's clock back during a pause does not lengthen it") {
      for {
        asked <- Ref.make(0)
        (client, _, _) <- makeClient(
          _ => asked.getAndUpdate(_ + 1).map(before => if (before == 0) refusal else Response.json(jsonBody)),
          minRequestDelayMs = 120,
          max429Retries = 0
        )
        _ <- TestClock.setTime(Instant.ofEpochMilli(10.minutes.toMillis))
        // Fails at once: the test clock would never wake a request asleep when it is set back, as a real one does.
        refused <- client.get[Payload](url("clock-refused")).exit
        _       <- TestClock.adjust(1.second)
        _       <- TestClock.setTime(Instant.ofEpochMilli(5.minutes.toMillis))
        other   <- client.get[Payload](url("clock-other")).fork
        _       <- TestClock.adjust(8.seconds)
        early   <- other.poll
        _       <- TestClock.adjust(3.seconds)
        exit    <- other.poll
      } yield assertTrue(isStatus(refused, 429), early.isEmpty, exit.exists(_.isSuccess))
    },
    test("max-429-retries = 0 fails a request at its first refusal") {
      for {
        (client, _, statsRef) <- makeClient(handler = _ => ZIO.succeed(refusal), max429Retries = 0)
        exit                  <- client.get[Payload](testUrl).exit
        s                     <- statsRef.get
      } yield assertTrue(isStatus(exit, 429), s.attempts == 1L, s.errors429 == 1L, s.failures == 1L)
    },
    test("a block longer than the setting dies with ChessComUnavailableException") {
      for {
        (client, _, _) <- makeClient(handler = _ => ZIO.succeed(refusal), maxBlock = 2.minutes)
        fiber          <- client.get[Payload](url("block-too-long")).exit.fork
        _              <- TestClock.adjust(2.minutes)
        early          <- fiber.poll
        _              <- TestClock.adjust(1.minute)
        exit           <- fiber.join
        outage = outageOf(exit)
      } yield assertTrue(early.isEmpty, outage.exists(_.getMessage.contains("refused every request for 2 min")))
    },
    test("an interrupted request leaves no slot taken and no pause behind") {
      for {
        started <- Promise.make[Nothing, Unit]
        asked   <- Ref.make(0)
        (client, _, _) <- makeClient(
          handler = _ =>
            asked.getAndUpdate(_ + 1).flatMap {
              case 0 => started.succeed(()) *> ZIO.never
              case 1 => ZIO.succeed(refusal)
              case _ => ZIO.succeed(Response.json(jsonBody))
            },
          maxInFlight = 1
        )
        hanging      <- client.get[Payload](url("interrupted-in-flight")).fork
        _            <- started.await
        inFlightExit <- hanging.interrupt
        paused       <- client.get[Payload](url("interrupted-in-pause")).fork
        _            <- TestClock.adjust(5.seconds)
        pausedExit   <- paused.interrupt
        next         <- client.get[Payload](url("after-interruption")).fork
        _            <- TestClock.adjust(5.seconds)
        result       <- next.join
      } yield assertTrue(inFlightExit.isInterruptedOnly, pausedExit.isInterruptedOnly, result.value == "ok")
    },
    test("rate-limit lines do not name a job's club, and say what the pause and the pace are") {
      (for {
        asked <- Ref.make(0)
        (client, _, _) <- makeClient(
          handler = _ =>
            asked.getAndUpdate(_ + 1).map { n =>
              if (n == 0) refusal.addHeader(Header.Custom("Retry-After", "60")) else Response.json(jsonBody)
            },
          minRequestDelayMs = 100
        )
        fiber <- ProgressDisplay
          .sourced("Membership")(ProgressDisplay.forClub("some-club")(client.get[Payload](url("refused-in-a-job"))))
          .fork
        _     <- TestClock.adjust(advanceWindow)
        _     <- fiber.join
        lines <- rateLimitLines
        messages    = lines.map(_.message())
        annotations = lines.map(_.annotations)
      } yield assertTrue(
        messages == Chunk(
          "Chess.com refused a request (429) (Retry-After: 60): pausing 10 s, then requests at least 125 ms apart",
          "Chess.com is answering again after 10 s: requests at least 125 ms apart"
        ),
        annotations.forall(_ == Map(ProgressDisplay.LogSource -> "rate-limit"))
      )).provideSomeLayer[PostgresClient & BodyStore](ZTestLogger.default)
    },
    test("a web request gives up after 20 s, saying how long the pause has left") {
      for {
        (client, _, _) <- makeClient(_ => ZIO.succeed(refusal))
        fiber          <- client.promptly(client.get[Payload](url("web-refused"))).exit.fork
        _              <- TestClock.adjust(20.seconds)
        exit           <- fiber.join
        outage = outageOf(exit)
        // Refused at 0 and 10 s, so paused until 30 s.
      } yield assertTrue(outage.exists(_.getMessage == "Chess.com is refusing our requests for now; try again in 10 s"))
    },
    test("a web request goes ahead of the requests jobs have waiting") {
      for {
        (client, _, _) <- makeClient(_ => ZIO.succeed(Response.json(jsonBody)), minRequestDelayMs = 1_000)
        jobs           <- ZIO.foreachPar(1 to 20)(i => client.get[Payload](url(s"job-$i"))).withParallelism(20).fork
        _              <- TestClock.adjust(1.second)
        web            <- client.promptly(client.get[Payload](url("web-ahead"))).fork
        // One of the jobs' may already be at the gate, and each second lets one go.
        _       <- TestClock.adjust(1.second).repeatN(2)
        webExit <- web.poll
        jobExit <- jobs.poll
        _       <- jobs.interrupt
      } yield assertTrue(webExit.exists(_.isSuccess), jobExit.isEmpty)
    },
    test("a web request gives up on an answer that takes too long, and passes on one that does not") {
      for {
        (client, _, _) <- makeClient { request =>
          ZIO.sleep(if (request.url.path.encode.endsWith("slow")) 1.minute else 1.second).as(Response.json(jsonBody))
        }
        slow  <- client.promptly(client.get[Payload](url("web-slow"))).exit.fork
        quick <- client.promptly(client.get[Payload](url("web-quick"))).fork
        _     <- TestClock.adjust(20.seconds)
        exit  <- slow.join
        read  <- quick.join
        outage = outageOf(exit)
      } yield assertTrue(
        read.value == "ok",
        outage.exists(_.getMessage.startsWith("Couldn't get an answer from Chess.com within 20 s"))
      )
    }
  )

  private def suitePacing = suite("requests in flight")(
    test("no more than the cap are in flight at once") {
      for {
        active <- Ref.make(0)
        most   <- Ref.make(0)
        (client, _, statsRef) <- makeClient(
          handler = _ =>
            active.updateAndGet(_ + 1).flatMap(n => most.update(_.max(n))) *> ZIO.sleep(50.millis) *>
              active.update(_ - 1).as(Response.json(jsonBody)),
          maxInFlight = 3
        )
        fiber <- ZIO.foreachParDiscard(1 to 9)(i => client.get[Payload](url(s"capped-$i"))).fork
        _     <- TestClock.adjust(1.second)
        _     <- fiber.join
        seen  <- most.get
        s     <- statsRef.get
      } yield assertTrue(seen == 3, s.peakConcurrent == 3, s.gateWaitMs > 0L)
    },
    test("one at a time waits for the requests already in flight") {
      for {
        sentAt <- Ref.make(Map.empty[String, Long])
        (client, _, _) <- makeClient(
          handler = request => {
            val name = request.url.path.encode.split('/').last
            for {
              at    <- now
              first <- sentAt.modify(sent => (!sent.contains(name), sent.updated(name, at)))
              // The long ones outlast the 10 s pause by 100 ms.
              _ <- ZIO.sleep(if (name.startsWith("long")) 10_150.millis else 50.millis)
            } yield if (first && name == "refused") refusal else Response.json(jsonBody)
          },
          serialAfterRefusals = 1
        )
        fiber <- ZIO.foreachParDiscard(List("long-1", "long-2", "refused", "after")) { name =>
          ZIO.sleep(if (name == "after") 1.second else Duration.Zero) *> client.get[Payload](url(name))
        }.fork
        _    <- TestClock.adjust(20.seconds)
        _    <- fiber.join
        sent <- sentAt.get
        // Refused at 50 ms, so paused until 10,050; the long ones end at 10,150.
      } yield assertTrue(
        sent("refused") >= 10_150L,
        sent("after") >= 10_150L,
        math.abs(sent("after") - sent("refused")) >= 50L
      )
    }
  )

  // ==========================================================================
  // ClientStatsAccumulator (pure)
  // ==========================================================================

  // Absence is an answer (#234): a reported 404 completes the exchange, so it is a value the caller folds on, not
  // an error. The internal-error 404 is the control — it looks identical at the status line and must stay a failure.
  // reportedNotFoundBody / internalErrorBody / notFoundClient live in TestChessComClientSupport.

  private def suiteAbsence = suite("absence is an answer")(
    test("a reported 404 yields Missing and counts as a completed exchange") {
      ZIO.scoped {
        for {
          (client, _, statsRef) <- notFoundClient(reportedNotFoundBody)
          result                <- client.getResult[Payload](url("absent"))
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
      val asked = url("absent-recorded")
      ZIO.scoped {
        for {
          (client, _, _) <- notFoundClient(reportedNotFoundBody)
          _              <- client.getResult[Payload](asked)
          rows <- connectZIO(
            sql"SELECT error_type FROM api_fetch_failure WHERE url = ${asked.encode}".query[String].run()
          )
        } yield assertTrue(rows == Vector("ReportedNotFound"))
      }
    },
    // Its page is 1.3 MB and differs every time, so storing it filled the body store (#670).
    test("a 429 is recorded without its body; other failures keep theirs") {
      ZIO.scoped {
        for {
          status <- Ref.make(Status.InternalServerError: Status)
          (client, _, _) <- makeClient(
            handler = _ => status.get.map(s => Response(status = s, body = Body.fromString("a page"))),
            max429Retries = 0
          )
          refusedUrl = url("recorded-429")
          brokenUrl  = url("recorded-500")
          _    <- client.get[Payload](brokenUrl).exit
          _    <- status.set(Status.TooManyRequests)
          _    <- client.get[Payload](refusedUrl).exit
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
          error                 <- client.get[Payload](url("absent-get")).either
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
          result                <- client.getOptional[Payload](url("absent-optional"))
          stats                 <- statsRef.get
        } yield assertTrue(result.isEmpty, stats.successes == 1L, stats.errorsOther == 0L)
      }
    },
    test("a 404 carrying an internal-error body is a failure, not an absence") {
      ZIO.scoped {
        for {
          (client, _, statsRef) <- notFoundClient(internalErrorBody)
          error                 <- client.getResult[Payload](url("broken")).either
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
          _                     <- client.getResult[Payload](url("server-error")).either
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
            fiber                              <- client.get[Payload](url(s"brief-${status.code}")).fork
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
          fiber                       <- client.get[Payload](url("stuck")).exit.fork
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
          fiber                       <- client.get[Payload](url("gateway-always")).exit.fork
          _                           <- TestClock.adjust(advanceWindow)
          exit                        <- fiber.join
          attempts                    <- attemptsRef.get
          // makeClient's 2 server-error retries: 3 attempts in all.
        } yield assertTrue(isStatus(exit, 502), attempts.values.toList == List(3))
      }
    },
    test("every retried attempt is still written to api_fetch_failure") {
      val asked = url("gateway-recorded")
      ZIO.scoped {
        for {
          (client, _, _, _) <- scriptedClient((_, n) => if (n < 2) Status.BadGateway else Status.Ok)
          fiber             <- client.get[Payload](asked).fork
          _                 <- TestClock.adjust(advanceWindow)
          _                 <- fiber.join
          rows <- connectZIO(
            sql"SELECT error_message FROM api_fetch_failure WHERE url = ${asked.encode}".query[Option[String]].run()
          )
        } yield assertTrue(rows == Vector(Some("502"), Some("502")))
      }
    },
    test("5xx from five different URLs in a row die with ChessComUnavailableException") {
      ZIO.scoped {
        for {
          client <- serverErrorClient
          exits  <- ZIO.foreach((1 to 5).toList)(i => client.get[Payload](url(s"outage-$i")).exit)
        } yield assertTrue(
          exits.take(4).forall(isStatus(_, 500)),
          outageOf(exits.last).exists { e =>
            e.getMessage.contains("5 different URLs") && e.getCause.isInstanceOf[HttpStatusException]
          }
        )
      }
    },
    test("a gateway error pauses nothing") {
      for {
        (client, pacerRef, _, _) <- scriptedClient((_, n) => if (n == 0) Status.BadGateway else Status.Ok)
        fiber                    <- client.get[Payload](url("gateway-paces-nothing")).fork
        _                        <- TestClock.adjust(advanceWindow)
        _                        <- fiber.join
        pacer                    <- pacerRef.get
      } yield assertTrue(pacer.pauseOption.isEmpty)
    },
    // The last URL is refused once and then answers 500, so it is the fifth in a row only if the refusal left the four
    // before it standing.
    test("a 429 or a Cloudflare challenge does not end the streak") {
      ZIO.foreach(List("429" -> refusal, "challenge" -> challenge)) { (name, refused) =>
        for {
          asked <- Ref.make(0)
          (client, _, _) <- makeClient { _ =>
            asked.updateAndGet(_ + 1).map(n => if (n == 5) refused else Response(status = Status.InternalServerError))
          }
          fiber <- ZIO.foreach((1 to 5).toList)(i => client.get[Payload](url(s"streak-$name-$i")).exit).fork
          _     <- TestClock.adjust(advanceWindow)
          exits <- fiber.join
        } yield assertTrue(isOutage(exits.last), !exits.init.exists(isOutage)).label(name)
      }.map(_.reduce(_ && _))
    },
    test("one URL failing again and again stays an HttpStatusException") {
      ZIO.scoped {
        for {
          client <- serverErrorClient
          exits  <- ZIO.foreach((1 to 6).toList)(_ => client.get[Payload](url("stuck-again")).exit)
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
          exits <- ZIO.foreach(paths.toList)(p => client.get[Payload](url(p)).exit)
        } yield assertTrue(!exits.exists(isOutage))
      }
    }
  )

  private def suiteStatsAccumulator = suite("ClientStatsAccumulator")(
    test("incErrorOther increments errorsOther only") {
      val s = ClientStatsAccumulator().incErrorOther.incErrorOther
      assertTrue(s.errorsOther == 2L, s.errorsCf403 == 0L, s.errors429 == 0L)
    },
    test("addPause counts a pause and its length") {
      val s = ClientStatsAccumulator().addPause(10_000).addPause(20_000)
      assertTrue(s.throttleDowns == 2L, s.throttledMs == 30_000L)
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
    test("addActiveMs accumulates total") {
      val s = ClientStatsAccumulator().addActiveMs(100).addActiveMs(200)
      assertTrue(s.activeMs == 300L)
    }
  )

  private def suiteConfig = suite("ChessComClientConfig")(
    test("ThrottleConfig rejects values it can't work with") {
      def rejects(change: ChessComClient.ThrottleConfig => ChessComClient.ThrottleConfig): Task[Boolean] =
        Settings.load
          .flatMap(ChessComClient.loadConfig)
          .map(loaded => Try(change(loaded.toThrottleConfig)).isFailure)
      for {
        rejected <- ZIO.foreach(
          List[ChessComClient.ThrottleConfig => ChessComClient.ThrottleConfig](
            _.copy(maxInFlight = 0),
            _.copy(minRequestDelayMs = -1),
            _.copy(paceHold = (-1).minutes),
            _.copy(maxBlock = 0.minutes),
            _.copy(serialAfterRefusals = -1),
            _.copy(max429Retries = -1),
            _.copy(connectionRetryBase = 0.seconds),
            _.copy(maxConnectionRetries = -1),
            _.copy(serverErrorRetryBase = 0.seconds),
            _.copy(maxServerErrorRetries = -1)
          )
        )(rejects)
        accepted <- rejects {
          _.copy(
            maxInFlight = 1,
            minRequestDelayMs = 0,
            paceHold = 0.minutes,
            serialAfterRefusals = 0,
            max429Retries = 0
          )
        }.negate
      } yield assertTrue(rejected == List.fill(10)(true), accepted)
    },
    test("ChessComClientConfig loads from test application.conf") {
      for {
        settings <- Settings.load
        cfg      <- ChessComClient.loadConfig(settings)
        tc       <- ZIO.attempt(cfg.toThrottleConfig)
      } yield assertTrue(
        cfg.contactEmail == "test@test.com",
        cfg.maxInFlight == 4,
        cfg.minRequestDelayMs == 0L,
        cfg.paceHoldMinutes == 7L,
        cfg.maxBlockMinutes == 9L,
        cfg.serialAfterRefusals == 2,
        cfg.max429Retries == 2,
        cfg.connectionRetryBaseSeconds == 1L,
        cfg.maxConnectionRetries == 2,
        cfg.serverErrorRetryBaseSeconds == 3L,
        cfg.maxServerErrorRetries == 2,
        cfg.statsFlushIntervalSeconds == 30L,
        tc.paceHold == 7.minutes,
        tc.maxBlock == 9.minutes,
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
