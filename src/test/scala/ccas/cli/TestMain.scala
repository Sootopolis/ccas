package ccas.cli

import java.nio.file.Files

import zio.{Chunk, ExitCode, Ref, Task, ZIO, ZIOAppArgs, ZLayer}
import zio.http.{handler, trailing, Method, Request, Response, Routes}
import zio.test.{assertTrue, Spec, TestConsole, ZIOSpecDefault}

import ccas.cli.config.CliConfig

/** Runs whole command lines through [[Main.runLine]] against a server that records what it is asked. */
object TestMain extends ZIOSpecDefault {

  private val DefaultServer = "http://default.test"

  /** What a line did: its exit code, what it printed, the URLs it asked for, and whether it wrote `config.conf`. */
  private final case class Ran(
    code: ExitCode,
    out: String,
    err: String,
    asked: Chunk[String],
    wroteConfig: Boolean
  )

  private def run(line: String): Task[Ran] =
    for {
      askedRef <- Ref.make(Chunk.empty[String])
      // An empty list answers the jobs list and the managed clubs that refresh the completion cache alike.
      routes = Routes(Method.ANY / trailing -> handler { (req: Request) =>
        askedRef.update(_ :+ req.url.encode).as(Response.json("[]"))
      })
      wiring <- TempWiring(routes)
      config = CliConfig.empty.copy(apiUrl = Some(DefaultServer), currentClubOption = Some("1:team-alpha"))
      code  <- Main.runLine(wiring, config)(line.split(' ').toList).provide(ZLayer.succeed(ZIOAppArgs(Chunk.empty)))
      out   <- TestConsole.output
      err   <- TestConsole.outputErr
      asked <- askedRef.get
      wrote <- ZIO.attemptBlocking(Files.exists(wiring.configFile))
    } yield Ran(code = code, out = out.mkString, err = err.mkString, asked = asked, wroteConfig = wrote)

  override def spec: Spec[Any, Throwable] = suite("TestMain")(
    test("a refused line sends nothing, prints to stderr and exits 2") {
      run("jobs --limt 5 --server http://named.test").map { ran =>
        assertTrue(
          ran.code == ExitCode(2),
          ran.asked.isEmpty,
          ran.out.isEmpty,
          ran.err == "error: 'ccas jobs' has no option --limt; did you mean --limit?\nSee 'ccas jobs --help'.\n"
        )
      }
    },
    test("a refused use-club leaves the current club alone") {
      run("use-club --claer").map { ran =>
        assertTrue(ran.code == ExitCode(2), ran.asked.isEmpty, !ran.wroteConfig)
      }
    },
    test("--help after --all shows the help, sends nothing and exits 0") {
      run("membership --all --help").map { ran =>
        assertTrue(ran.code == ExitCode.success, ran.asked.isEmpty, ran.out.contains("trust-usernames"))
      }
    },
    test("a valid line reaches the server it names") {
      run("jobs --server http://named.test --limit 5").map { ran =>
        assertTrue(
          ran.code == ExitCode.success,
          ran.asked.headOption.exists(_.startsWith("http://named.test/api/jobs")),
          ran.asked.forall(_.startsWith("http://named.test/"))
        )
      }
    },
    test("a value zio-cli refuses exits 2 and sends nothing") {
      run("jobs --limit abc").map(ran => assertTrue(ran.code == ExitCode(2), ran.asked.isEmpty))
    }
  )
}
