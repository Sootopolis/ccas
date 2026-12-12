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

  private def run(line: String): Task[Ran] = runWords(line.split(' ').toList)

  /** For a line with a blank word, which `run`'s split can't give. */
  private def runWords(words: List[String]): Task[Ran] =
    for {
      // A test may run more than one line, and each reads only its own output.
      _        <- TestConsole.clearOutput
      askedRef <- Ref.make(Chunk.empty[String])
      // An empty list answers the jobs list and the managed clubs that refresh the completion cache alike.
      routes = Routes(Method.ANY / trailing -> handler { (req: Request) =>
        askedRef.update(_ :+ req.url.encode).as(Response.json("[]"))
      })
      wiring <- TempWiring(routes)
      config = CliConfig(
        apiUrl = Some(DefaultServer),
        defaultClubs = Nil,
        logDir = None,
        currentClubOption = Some("1:team-alpha"),
        readyTimeoutSeconds = None
      )
      code  <- Main.runLine(wiring, config)(words).provide(ZLayer.succeed(ZIOAppArgs(Chunk.empty)))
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
        assertTrue(ran.code == ExitCode.success, ran.asked.isEmpty, ran.out.contains("syncs the club's members"))
      }
    },
    test("a bare group shows its help and exits 0") {
      run("blacklist").map { ran =>
        assertTrue(
          ran.code == ExitCode.success,
          ran.asked.isEmpty,
          ran.out.startsWith("Usage: ccas blacklist <command>\n"),
          ran.out.contains("List a club's blacklist entries")
        )
      }
    },
    test("-h shows the same help as --help") {
      for {
        short <- run("blacklist add -h")
        long  <- run("blacklist add --help")
      } yield assertTrue(
        short.code == ExitCode.success,
        short.out.startsWith("Usage: ccas blacklist add"),
        short.out == long.out
      )
    },
    test("help carries no terminal colour codes") {
      run("recruit --help").map(ran => assertTrue(ran.out.contains("Usage:"), !ran.out.contains("\u001b")))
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
    },
    // Each is what a shell makes of `"$X"` with X unset, and a current club is set for it to fall back to (#568).
    test("a blank club name, alone or in a list, exits 2 and sends nothing") {
      def blank(option: String)  = s"error: $option names no club; pass a slug, or leave $option out\n"
      def inList(option: String) = s"error: $option has a blank name in its list; check the commas\n"
      val refusals = List(
        List("blacklist", "add", "--club", "", "alice")                 -> blank("--club"),
        List("blacklist", "add", "--club=", "alice")                    -> blank("--club"),
        List("membership", "--detach", "--club", "")                    -> blank("--club"),
        List("membership", "--detach", "--all", "--club", "")           -> blank("--club"),
        List("history", "--detach", "--club", "team-alpha,")            -> inList("--club"),
        List("recruit", "--club", "team-alpha", "--source-clubs", "")   -> blank("--source-clubs"),
        List("recruit", "--club", "team-alpha", "--source-clubs", "x,") -> inList("--source-clubs")
      )
      for {
        rans <- ZIO.foreach(refusals)((words, _) => runWords(words))
        // The console keeps what every line printed, in order.
        err <- TestConsole.outputErr
      } yield assertTrue(
        rans.forall(ran => ran.code == ExitCode(2) && ran.asked.isEmpty),
        err == refusals.map((_, message) => message).toVector
      )
    }
  )
}
