package ccas.cli

import java.net.ServerSocket

import zio.*
import zio.http.*
import zio.test.{assertTrue, Spec, TestConsole, ZIOSpecDefault}

/** Verifies the transport-level behaviour of the live client: an unreachable server yields a friendly message. */
object TestCcasApiClient extends ZIOSpecDefault {

  /** Bind then immediately close to obtain a port that is guaranteed refused. */
  private val refusedPort: Task[Int] = ZIO.attempt {
    val socket = new ServerSocket(0)
    try { socket.getLocalPort }
    finally { socket.close() }
  }

  private val jobs = Routes(
    Method.GET / "api" / "jobs" -> handler(Response.text("[]")),
    Method.GET / "api" / "jobs" / string("jobId") / "logs" -> handler { (jobId: String, _: Request) =>
      Response.text(s"Job $jobId not found").status(Status.NotFound)
    }
  )

  private def lacking(route: String): CliError =
    CliError(
      s"the server at ${FakeCcasServer.Url} has no $route. It may be running an older ccas than this one: " +
        "restart it, then try again",
      1
    )

  override def spec: Spec[Any, Throwable] = suite("TestCcasApiClient")(
    test("an unreachable server fails a request with ServerUnreachable, saying to start one") {
      for {
        port <- refusedPort
        result <- CcasApiClient
          .live(s"http://127.0.0.1:$port")
          .flatMap(_.getJson[String]("/api/jobs"))
          .provide(Client.default)
          .either
      } yield assertTrue(result match {
        case Left(e: ServerUnreachable) => e.message.contains("cannot reach") && e.message.contains("ccas server up")
        case _                          => false
      })
    },
    test("an unreachable server reaches the operator as 'error: cannot reach', with exit code 1") {
      for {
        port <- refusedPort
        code <- CcasApiClient
          .live(s"http://127.0.0.1:$port")
          .flatMap(_.getJson[String]("/api/jobs"))
          .provide(Client.default)
          .as(0)
          .catchAll(Dispatcher.reportFailure)
        err <- TestConsole.outputErr
      } yield assertTrue(code == 1, err.exists(_.startsWith("error: cannot reach")))
    },
    test("streamLines against an unreachable server fails with ServerUnreachable, not StreamDropped") {
      for {
        port <- refusedPort
        result <- CcasApiClient
          .live(s"http://127.0.0.1:$port")
          .flatMap(_.streamLines("/api/jobs/job-1/logs")(_ => ZIO.unit))
          .provide(Client.default)
          .either
      } yield assertTrue(result match {
        // Never reached the server, so it can't have dropped mid-stream.
        case Left(e: ServerUnreachable) => e.message.contains("cannot reach")
        case _                          => false
      })
    },
    test("a route the server lacks fails with a message naming it and suggesting a restart") {
      for {
        api    <- FakeCcasServer.api(jobs)
        result <- api.getJson[String]("/api/clubs/resolve?slug=team-alpha").either
      } yield assertTrue(result == Left(lacking("GET /api/clubs/resolve")))
    },
    test("a method the server lacks on a path it has reads the same") {
      for {
        api     <- FakeCcasServer.api(jobs)
        posted  <- api.postEmpty[String]("/api/jobs").either
        deleted <- api.delete("/api/jobs").either
      } yield assertTrue(
        posted == Left(lacking("POST /api/jobs")),
        deleted == Left(lacking("DELETE /api/jobs"))
      )
    },
    test("streamLines on a route the server lacks reads the same") {
      for {
        api    <- FakeCcasServer.api(jobs)
        result <- api.streamLines("/api/jobs/job-1/progress")(_ => ZIO.unit).either
      } yield assertTrue(result == Left(lacking("GET /api/jobs/job-1/progress")))
    },
    test("a job id with a slash or a space reaches the job's own route") {
      for {
        api <- FakeCcasServer.api(jobs)
        results <- ZIO.foreach(List("a/b", "a b")) { id =>
          api.streamLines(s"${CcasApiClient.jobPath(id)}/logs")(_ => ZIO.unit).either
        }
      } yield assertTrue(
        results == List(Left(CliError("Job a/b not found", 1)), Left(CliError("Job a b not found", 1)))
      )
    },
    test("a 404 with a body keeps the server's own message") {
      for {
        api    <- FakeCcasServer.api(jobs)
        result <- api.streamLines("/api/jobs/job-1/logs")(_ => ZIO.unit).either
      } yield assertTrue(result == Left(CliError("Job job-1 not found", 1)))
    }
  )
}
