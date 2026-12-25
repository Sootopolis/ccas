package ccas.utils.client

import java.net.UnknownHostException

import zio.{durationInt, Duration, Exit, Fiber, Ref, RIO, Scope, Semaphore, Task, Trace, URLayer, ZIO, ZLayer}
import zio.http.*
import zio.json.*

import ccas.utils.ProgressDisplay
import ccas.utils.sql.PostgresClient

object TestChessComClientSupport {

  case class Payload(value: String)
  given JsonDecoder[Payload] = DeriveJsonDecoder.gen[Payload]

  val testUrl: URL     = URL.decode("http://test.example.com/api").toOption.get
  val jsonBody: String = """{"value":"ok"}"""
  val cfBody: String =
    """<html><head><title>Just a moment...</title></head><body><script src="/cdn-cgi/challenge-platform/scripts/jsd/main.js"></script></body></html>"""

  /** Canonical Chess.com reported-not-found body — classifies as [[ReportedNotFound]]. The subject text is
    * arbitrary; nothing in these tests asserts on it.
    */
  val reportedNotFoundBody: String = """{"code":0,"message":"Match \"1\" not found."}"""

  /** A 404 with an internal-error body — classifies as a bare [[HttpStatusException]], not [[ReportedNotFound]].
    * Used to assert that this class of 404 stays a failure rather than becoming [[FetchResult.Missing]].
    */
  val internalErrorBody: String = """{"code":3024,"message":"An internal error has occurred."}"""

  /** Generate doubling recovery tiers up to `max`, e.g. max=20 → Vector(2, 4, 8, 16, 20). */
  def doublingTiers(max: Int): Vector[Int] = {
    val base  = Iterator.iterate(2)(_ * 2).takeWhile(_ < max.max(2)).toVector
    val tiers = base :+ max.max(2)
    tiers.distinct
  }

  def makeClient(
    handler: Request => Task[Response],
    permits: Long = 5,
    cooldown: Duration = 50.millis,
    retryBase: Duration = 10.millis,
    failureWindowSize: Int = 20,
    failureThreshold: Double = 0.2,
    minSampleSize: Int = 10,
    recoveryTiers: Option[Vector[Int]] = None,
    max429Retries: Int = 5,
    maxCfRetries: Int = 2,
    maxConnectionRetries: Int = 3,
    minRequestDelayMs: Long = 0,
    minTierObservation: Duration = Duration.Zero,
    emaTauMs: Long = 500
  ): ZIO[
    Scope & PostgresClient & BodyStore,
    Nothing,
    (ChessComClient, Ref[ChessComClient.ThrottleState], Ref[ClientStatsAccumulator])
  ] =
    for {
      pgClient      <- ZIO.service[PostgresClient]
      bodyStore     <- ZIO.service[BodyStore]
      stateRef      <- Ref.make(ChessComClient.ThrottleState(permits, 0, Vector.empty))
      activeRef     <- Ref.make(0)
      rateLimitGate <- Semaphore.make(1)
      // As on a real clock, where 0 is long ago: the `TestClock` starts at 0, which would make a first request wait.
      lastReqRef       <- Ref.make(-86400000L)
      streakRef        <- Ref.make(ServerErrorStreak.answered)
      recoveryFiberRef <- Ref.make(Option.empty[Fiber.Runtime[Throwable, Unit]])
      // Mirror `ChessComClient.live`: interrupt the in-flight recovery fiber when the scope closes, so a throttled
      // client doesn't leak its recovery daemon past the test scope.
      _     <- ZIO.addFinalizer(recoveryFiberRef.get.flatMap(ZIO.foreachDiscard(_)(_.interrupt)))
      bar   <- ProgressDisplay.make(enabled = false).addBar
      stats <- Ref.make(ClientStatsAccumulator())
      config = ChessComClient.ThrottleConfig(
        recoveryTiers = recoveryTiers.getOrElse(doublingTiers(permits.toInt)),
        cooldown = cooldown,
        cfCooldown = cooldown,
        retryBase = retryBase,
        cfRetryDelay = 10.millis,
        connectionRetryBase = retryBase,
        max429Retries = max429Retries,
        maxCfRetries = maxCfRetries,
        maxConnectionRetries = maxConnectionRetries,
        serverErrorRetryBase = retryBase,
        maxServerErrorRetries = 2,
        failureWindowSize = failureWindowSize,
        failureThreshold = failureThreshold,
        minSampleSize = minSampleSize,
        minRequestDelayMs = minRequestDelayMs,
        minTierObservation = minTierObservation,
        emaTauMs = emaTauMs
      )
      refs = ChessComClient.ThrottleRefs(
        stateRef = stateRef,
        activeRef = activeRef,
        rateLimitGate = rateLimitGate,
        lastRequestRef = lastReqRef,
        serverErrorStreakRef = streakRef
      )
    } yield {
      val driver = new ZClient.Driver[Any, Scope, Throwable] {
        override def request(
          version: Version,
          method: Method,
          url: URL,
          headers: Headers,
          body: Body,
          sslConfig: Option[ClientSSLConfig],
          proxy: Option[Proxy]
        )(implicit trace: Trace): ZIO[Scope, Throwable, Response] =
          handler(Request(method = method, url = url, headers = headers, body = body))

        override def socket[Env1 <: Any](
          version: Version,
          url: URL,
          headers: Headers,
          app: WebSocketApp[Env1]
        )(implicit
          trace: Trace,
          ev: Scope =:= Scope
        ): ZIO[Env1 & Scope, Throwable, Response] =
          ZIO.die(new UnsupportedOperationException)
      }
      val client = ChessComClient(
        client = ZClient.fromDriver(driver),
        pgClient = pgClient,
        bodyStore = bodyStore,
        headers = Headers.empty,
        throttle = refs,
        statsRef = stats,
        progressBar = bar,
        config = config,
        recoveryFiberRef = recoveryFiberRef
      )
      (client, stateRef, stats)
    }

  /** A client whose every request fails with a DNS error — simulates a machine-wide network outage. The real
    * `ChessComClient` wraps the surviving `UnknownHostException` into a `ChessComUnavailableException` once its
    * connection-retry schedule exhausts. Small retry knobs keep that exhaustion fast under `withLiveClock` tests.
    * Built on `makeClient` (not `fakeClient`) because only a failing `handler` produces a transport-level error.
    */
  def networkDownClient: ZIO[Scope & PostgresClient & BodyStore, Nothing, ChessComClient] =
    clientWithOutage(Routes.empty, _ => true)

  /** [[networkDownClient]] for the requests `isDown` picks; `routes` serves the rest, so a test can put the outage at
    * one fetch deep in a run.
    */
  def clientWithOutage(
    routes: Routes[Any, Response],
    isDown: Request => Boolean
  ): ZIO[Scope & PostgresClient & BodyStore, Nothing, ChessComClient] =
    makeClient(
      handler = request =>
        if (isDown(request)) { ZIO.fail(UnknownHostException("api.chess.com: Temporary failure in name resolution")) }
        else { ZIO.scoped(routes.runZIO(request)) },
      retryBase = 10.millis,
      maxConnectionRetries = 2,
      permits = 5
    ).map(_._1)

  /** A client to which Chess.com answers every request with a 500, which is not retried, so a run reaches the
    * [[ServerErrorStreak]] outage at its fifth different URL without waiting on any clock.
    */
  def serverErrorClient: ZIO[Scope & PostgresClient & BodyStore, Nothing, ChessComClient] =
    makeClient(handler = _ => ZIO.succeed(Response(status = Status.InternalServerError)), permits = 5).map(_._1)

  /** Whether a run died of the outage the client raises once its retries run out, or a 5xx streak completes. */
  def isOutage(exit: Exit[Throwable, Any]): Boolean =
    exit.causeOption.flatMap(ChessComUnavailableException.in).isDefined

  /** A client whose every request 404s with the given body — [[reportedNotFoundBody]] or [[internalErrorBody]],
    * typically. Shared by the absence-handling tests in `TestChessComClientThrottling` / `TestChessComClientCaching`.
    */
  def notFoundClient(body: String): ZIO[
    Scope & PostgresClient & BodyStore,
    Nothing,
    (ChessComClient, Ref[ChessComClient.ThrottleState], Ref[ClientStatsAccumulator])
  ] =
    makeClient(_ => ZIO.succeed(Response.json(body).status(Status.NotFound)))

  /** Dummy ChessComClient layer that returns 404 for all requests. Useful for tests that need a ChessComClient in the
    * environment but never actually make HTTP calls.
    */
  val dummyLayer: URLayer[PostgresClient & BodyStore, ChessComClient] =
    ZLayer.fromZIO {
      makeClient(_ => ZIO.succeed(Response(status = Status.NotFound))).provideSomeLayer(Scope.default).map(_._1)
    }

  /** [[fakeClient]], with the path of every request made, in order. */
  def recordingClient(
    routes: Routes[Any, Response]
  ): RIO[PostgresClient & BodyStore, (ChessComClient, Ref[List[String]])] =
    for {
      asked <- Ref.make(List.empty[String])
      recording = Routes(Method.GET / trailing -> handler { (_: Path, request: Request) =>
        asked.update(_ :+ request.url.path.encode) *> ZIO.scoped(routes.runZIO(request))
      })
      client <- fakeClient(recording)
    } yield (client, asked)

  /** Build a [[ChessComClient]] backed by in-memory [[Routes]] instead of a real HTTP connection. Eliminates the
    * boilerplate of creating ThrottleRefs, a ZClient.Driver, and wiring them together that was previously duplicated
    * across test files.
    *
    * @param routes
    *   ZIO HTTP routes that serve as the fake API
    * @param permits
    *   max concurrent requests (default 1 — sequential, simplest for tests)
    */
  def fakeClient(
    routes: Routes[Any, Response],
    permits: Long = 1
  ): RIO[PostgresClient & BodyStore, ChessComClient] =
    for {
      pgClient      <- ZIO.service[PostgresClient]
      bodyStore     <- ZIO.service[BodyStore]
      stateRef      <- Ref.make(ChessComClient.ThrottleState(permits, 0, Vector.empty))
      activeRef     <- Ref.make(0)
      rateLimitGate <- Semaphore.make(1)
      lastReqRef    <- Ref.make(0L)
      streakRef     <- Ref.make(ServerErrorStreak.answered)
      // No scope finaliser for this ref (unlike `makeClient`/`ChessComClient.live`): `fakeClient` isn't scoped. Safe
      // because it never drives a throttle-down — default `permits = 1` keeps `currentMax` at 1 (throttle-down needs
      // `currentMax > 1`) and route fakes return no 429s, so no recovery fiber is ever forked. Use `makeClient` for
      // tests that need throttling with cleanup.
      recoveryFiberRef <- Ref.make(Option.empty[Fiber.Runtime[Throwable, Unit]])
      bar              <- ProgressDisplay.make(enabled = false).addBar
      stats            <- Ref.make(ClientStatsAccumulator())
    } yield {
      val driver = new ZClient.Driver[Any, Scope, Throwable] {
        override def request(
          version: Version,
          method: Method,
          url: URL,
          headers: Headers,
          body: Body,
          sslConfig: Option[ClientSSLConfig],
          proxy: Option[Proxy]
        )(implicit trace: Trace): ZIO[Scope, Throwable, Response] =
          routes.runZIO(Request(method = method, url = url, headers = headers, body = body))

        override def socket[Env1 <: Any](
          version: Version,
          url: URL,
          headers: Headers,
          app: WebSocketApp[Env1]
        )(implicit
          trace: Trace,
          ev: Scope =:= Scope
        ): ZIO[Env1 & Scope, Throwable, Response] =
          ZIO.die(new UnsupportedOperationException)
      }
      val refs = ChessComClient.ThrottleRefs(
        stateRef = stateRef,
        activeRef = activeRef,
        rateLimitGate = rateLimitGate,
        lastRequestRef = lastReqRef,
        serverErrorStreakRef = streakRef
      )
      ChessComClient(
        client = ZClient.fromDriver(driver),
        pgClient = pgClient,
        bodyStore = bodyStore,
        headers = Headers.empty,
        throttle = refs,
        statsRef = stats,
        progressBar = bar,
        config = ChessComClient.ThrottleConfig(
          recoveryTiers = Vector(2, permits.toInt.max(2)).distinct,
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
        ),
        recoveryFiberRef = recoveryFiberRef
      )
    }
}
