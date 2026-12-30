package ccas.utils.client

import java.net.UnknownHostException
import java.util.concurrent.TimeUnit

import zio.{durationInt, Clock, Duration, Exit, Ref, RIO, Scope, Task, Trace, UIO, URIO, URLayer, ZIO, ZLayer}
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

  /** An HTTP client whose requests `handler` answers. */
  def stubClient(handler: Request => Task[Response]): Client = {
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
    ZClient.fromDriver(driver)
  }

  /** A client whose requests `handler` answers, with the state its throttle keeps. Spacing is off unless a test sets
    * `minRequestDelayMs`; a refusal still pauses it, for 10 s at first.
    */
  def makeClient(
    handler: Request => Task[Response],
    maxInFlight: Int = 5,
    minRequestDelayMs: Long = 0,
    maxBlock: Duration = 30.minutes,
    serialAfterRefusals: Int = 3,
    max429Retries: Int = 5,
    retryBase: Duration = 10.millis,
    maxConnectionRetries: Int = 3
  ): URIO[PostgresClient & BodyStore, (ChessComClient, Ref[RequestPacer], Ref[ClientStatsAccumulator])] = {
    val config = ChessComClient.ThrottleConfig(
      maxInFlight = maxInFlight,
      minRequestDelayMs = minRequestDelayMs,
      paceHold = 30.minutes,
      maxBlock = maxBlock,
      serialAfterRefusals = serialAfterRefusals,
      max429Retries = max429Retries,
      connectionRetryBase = retryBase,
      maxConnectionRetries = maxConnectionRetries,
      serverErrorRetryBase = retryBase,
      maxServerErrorRetries = 2
    )
    for {
      pgClient  <- ZIO.service[PostgresClient]
      bodyStore <- ZIO.service[BodyStore]
      refs      <- ChessComClient.ThrottleRefs.make(RequestPacer.start(config.pacing))
      bar       <- ProgressDisplay.make(enabled = false).addBar
      stats     <- Ref.make(ClientStatsAccumulator())
      client = ChessComClient(
        client = stubClient(handler),
        pgClient = pgClient,
        bodyStore = bodyStore,
        headers = Headers.empty,
        throttle = refs,
        statsRef = stats,
        progressBar = bar,
        config = config
      )
    } yield (client, refs.pacerRef, stats)
  }

  /** A client whose every request fails with a DNS error — simulates a machine-wide network outage. The real
    * `ChessComClient` wraps the surviving `UnknownHostException` into a `ChessComUnavailableException` once its
    * connection-retry schedule exhausts. Small retry knobs keep that exhaustion fast under `withLiveClock` tests.
    * Built on `makeClient` (not `fakeClient`) because only a failing `handler` produces a transport-level error.
    */
  def networkDownClient: URIO[PostgresClient & BodyStore, ChessComClient] =
    clientWithOutage(Routes.empty, _ => true)

  /** [[networkDownClient]] for the requests `isDown` picks; `routes` serves the rest, so a test can put the outage at
    * one fetch deep in a run.
    */
  def clientWithOutage(
    routes: Routes[Any, Response],
    isDown: Request => Boolean
  ): URIO[PostgresClient & BodyStore, ChessComClient] =
    makeClient(
      handler = request =>
        if (isDown(request)) { ZIO.fail(UnknownHostException("api.chess.com: Temporary failure in name resolution")) }
        else { ZIO.scoped(routes.runZIO(request)) },
      maxConnectionRetries = 2
    ).map(_._1)

  /** A client to which Chess.com answers every request with a 500, which is not retried, so a run reaches the
    * [[ServerErrorStreak]] outage at its fifth different URL without waiting on any clock.
    */
  def serverErrorClient: URIO[PostgresClient & BodyStore, ChessComClient] =
    makeClient(_ => ZIO.succeed(Response(status = Status.InternalServerError))).map(_._1)

  /** The outage a run died of, if it did. */
  def outageOf(exit: Exit[Throwable, Any]): Option[ChessComUnavailableException] =
    exit.causeOption.flatMap(ChessComUnavailableException.in)

  def isOutage(exit: Exit[Throwable, Any]): Boolean = outageOf(exit).isDefined

  val now: UIO[Long] = Clock.currentTime(TimeUnit.MILLISECONDS)

  /** A client whose every request 404s with the given body — [[reportedNotFoundBody]] or [[internalErrorBody]],
    * typically. Shared by the absence-handling tests in `TestChessComClientThrottling` / `TestChessComClientCaching`.
    */
  def notFoundClient(
    body: String
  ): URIO[PostgresClient & BodyStore, (ChessComClient, Ref[RequestPacer], Ref[ClientStatsAccumulator])] =
    makeClient(_ => ZIO.succeed(Response.json(body).status(Status.NotFound)))

  /** Dummy ChessComClient layer that returns 404 for all requests. Useful for tests that need a ChessComClient in the
    * environment but never actually make HTTP calls.
    */
  val dummyLayer: URLayer[PostgresClient & BodyStore, ChessComClient] =
    ZLayer.fromZIO(makeClient(_ => ZIO.succeed(Response(status = Status.NotFound))).map(_._1))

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

  /** A [[ChessComClient]] whose requests in-memory [[Routes]] answer, with production's retry delays.
    *
    * @param maxInFlight
    *   most concurrent requests (default 1 — sequential, simplest for tests)
    */
  def fakeClient(routes: Routes[Any, Response], maxInFlight: Int = 1): RIO[PostgresClient & BodyStore, ChessComClient] =
    makeClient(
      handler = request => ZIO.scoped(routes.runZIO(request)),
      maxInFlight = maxInFlight,
      retryBase = 1.second
    ).map(_._1)
}
