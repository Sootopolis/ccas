package ccas.cli.serve

import java.nio.file.{Files, Path}

import com.typesafe.config.ConfigFactory
import zio.{duration2DurationOps, durationInt, Cause, ExitCode, Ref, Scope, UIO, ZIO}
import zio.test.{assertTrue, Spec, TestAspect, TestClock, TestConsole, ZIOSpecDefault, ZTestLogger}

import ccas.cli.Main
import ccas.cli.serve.HealthProbe.Readiness
import ccas.cli.serve.PidFile.State
import ccas.cli.serve.ServerList.Row
import ccas.server.{BootGuard, CcasServer}
import ccas.utils.config.Settings

/** Deterministic, DB-free unit tests for the `ccas server up --detach` / `status` / `down` / `list` lifecycle. The pure
  * decision logic ([[Detach.reconstruct]], [[Detach.resolveDeadline]], [[Detach.timeoutMessage]],
  * [[Detach.diedMessage]], [[Detach.startedMessage]], [[PidFile.parse]], [[PidFile.portOf]], [[PidFile.alreadyRunning]],
  * [[ServerStatus.describe]], [[ServerList.Row.vacant]], [[ServerList.render]], [[HealthProbe.portIn]],
  * [[HealthProbe.classify]]) is tested directly; the effectful pid-file paths are exercised against an explicit temp
  * path (the `CliWiring.live` default reads `System.getenv`, which can't be set in-process). The full
  * spawn/health-poll round-trip is covered by manual e2e, not here.
  */
object TestServeLifecycle extends ZIOSpecDefault {

  private def withTempDir[A](f: Path => A): A = {
    val dir = Files.createTempDirectory("ccas-serve-test")
    dir.toFile.deleteOnExit()
    f(dir)
  }

  // A pid guaranteed not to map to a live process: spawn a trivial command, wait for it to exit, reuse its pid.
  private def deadPid(): Long = {
    val p = new ProcessBuilder("sh", "-c", "exit 0").start()
    p.waitFor()
    p.pid()
  }

  // A live process to stand in for a running server: a harmless one, should a test wrongly signal it.
  private val liveProcess: ZIO[Scope, Throwable, Process] =
    ZIO.acquireRelease(ZIO.attempt(new ProcessBuilder("sleep", "60").start())) { p =>
      ZIO.succeed(p.destroyForcibly()).unit
    }

  // `down`'s probes for a server that is local: nothing to ask, and any question answered yes.
  private val localDatabase: UIO[Option[String]]        = ZIO.some("localhost:5432/ccas")
  private val answerYes: String => UIO[Option[Boolean]] = _ => ZIO.some(true)

  /** `list`'s probe for a machine where no server answers on any port. */
  private val nothingAnswers: Int => UIO[(Readiness, Boolean)] = _ => ZIO.succeed((Readiness.NoAnswer, false))

  /** The port column of a `list` line, after the two-character marker. */
  private def portOfLine(line: String): String = line.drop(2).trim.takeWhile(_.isDigit)

  override def spec: Spec[Any, Any] = suite("TestServeLifecycle")(
    suite("PidFile.parse")(
      test("parses a positive pid, trimming whitespace") {
        assertTrue(PidFile.parse("1234\n").contains(1234L), PidFile.parse("  77 ").contains(77L))
      },
      test("rejects blank, non-numeric, zero, and negative") {
        assertTrue(
          PidFile.parse("").isEmpty,
          PidFile.parse("   ").isEmpty,
          PidFile.parse("abc").isEmpty,
          PidFile.parse("0").isEmpty,
          PidFile.parse("-5").isEmpty
        )
      }
    ),
    suite("PidFile.alreadyRunning")(
      test("no pid -> not running") {
        assertTrue(PidFile.alreadyRunning(None, _ => true).isEmpty)
      },
      test("pid present but dead -> not running") {
        assertTrue(PidFile.alreadyRunning(Some(5L), _ => false).isEmpty)
      },
      test("pid present and alive -> running") {
        assertTrue(PidFile.alreadyRunning(Some(5L), _ => true).contains(5L))
      }
    ),
    suite("PidFile.path")(
      test("two ports never share a pid file") {
        withTempDir { dir =>
          val main = PidFile.path(dir, 8080)
          val wip  = PidFile.path(dir, 8081)
          assertTrue(main != wip, main.getParent == dir, wip.getParent == dir)
        }
      }
    ),
    suite("PidFile.portOf")(
      test("a pid file's name gives back its port, and no other file in the state directory does") {
        withTempDir { dir =>
          assertTrue(
            PidFile.portOf(PidFile.path(dir, 8081).getFileName.toString).contains(8081),
            PidFile.portOf("ccas.pid").isEmpty,
            PidFile.portOf("ccas-abc.pid").isEmpty,
            PidFile.portOf("ccas-0.pid").isEmpty,
            PidFile.portOf("ccas-08080.pid").isEmpty,
            PidFile.portOf("ccas-70000.pid").isEmpty,
            PidFile.portOf("server-8080.log").isEmpty
          )
        }
      }
    ),
    suite("PidFile.state")(
      // A directory at the pid file's path, which no reader can read, root included.
      test(
        "a pid file says live, dead, corrupt (bytes that aren't text included), unreadable or absent, without throwing"
      ) {
        withTempDir { dir =>
          ZIO.scoped {
            for {
              server <- liveProcess
              dead = deadPid()
              _ <- ZIO.attempt(Files.writeString(PidFile.path(dir, 8080), server.pid().toString + "\n"))
              _ <- ZIO.attempt(Files.writeString(PidFile.path(dir, 8081), dead.toString + "\n"))
              _ <- ZIO.attempt(Files.writeString(PidFile.path(dir, 8082), "not a pid\n"))
              _ <- ZIO.attempt(Files.createDirectory(PidFile.path(dir, 8083)).toFile.deleteOnExit())
              _ <- ZIO.attempt(Files.write(PidFile.path(dir, 8085), Array(0xFF.toByte, 0xFE.toByte)))
              // Read here, while `server` is in scope: `assertTrue` evaluates its arguments after the scope closes.
              states <- ZIO.attemptBlocking {
                List(8080, 8081, 8082, 8083, 8084, 8085).map(p => PidFile.state(PidFile.path(dir, p)))
              }
            } yield assertTrue(
              states == List(
                State.Live(server.pid()),
                State.Dead(dead),
                State.Corrupt,
                State.Unreadable,
                State.Absent,
                State.Corrupt
              )
            )
          }
        }
      }
    ),
    suite("PidFile.read")(
      test("reads a written pid and returns None for an absent file") {
        withTempDir { dir =>
          val present = dir.resolve("ccas-8080.pid")
          Files.writeString(present, "4242\n")
          assertTrue(PidFile.read(present).contains(4242L), PidFile.read(dir.resolve("absent.pid")).isEmpty)
        }
      }
    ),
    suite("Detach.reconstruct")(
      test("truncates at ccas.cli.Main, drops trailing CLI args, appends server up") {
        val args =
          List(
            "--enable-native-access=ALL-UNNAMED",
            "-cp",
            "/a.jar:/b.jar",
            "ccas.cli.Main",
            "server",
            "up",
            "--detach"
          )
        assertTrue(
          Detach.reconstruct("/usr/bin/java", args).contains(
            List(
              "/usr/bin/java",
              "--enable-native-access=ALL-UNNAMED",
              "-cp",
              "/a.jar:/b.jar",
              "ccas.cli.Main",
              "server",
              "up"
            )
          )
        )
      },
      test("returns None when the main-class token is absent") {
        assertTrue(Detach.reconstruct("/usr/bin/java", List("-cp", "/a.jar", "some.Other.Main", "x")).isEmpty)
      }
    ),
    suite("Detach.resolveDeadline")(
      test("no flag and no config -> the built-in default") {
        assertTrue(Detach.resolveDeadline(None, None).contains(Detach.DefaultReadyDeadline))
      },
      test("config supplies the deadline when the flag is absent") {
        assertTrue(Detach.resolveDeadline(None, Some(120)).contains(120.seconds))
      },
      test("the flag wins over the config") {
        assertTrue(Detach.resolveDeadline(Some(5), Some(120)).contains(5.seconds))
      },
      test("a non-positive flag is rejected, naming the flag") {
        val left = Detach.resolveDeadline(Some(0), None).swap.toOption
        assertTrue(left.exists(_.contains("--ready-timeout-seconds")), left.exists(_.contains("(got 0)")))
      },
      test("a non-positive config value is rejected, naming the key") {
        val left = Detach.resolveDeadline(None, Some(-5)).swap.toOption
        assertTrue(left.exists(_.contains("ready_timeout_seconds")), left.exists(_.contains("(got -5)")))
      }
    ),
    suite("Detach.startRefusal")(
      test("a live pid file for this port refuses the start, naming the pid and port") {
        withTempDir { dir =>
          val pidPath = PidFile.path(dir, 8081)
          ZIO.scoped {
            for {
              server <- liveProcess
              _      <- ZIO.attempt(Files.writeString(pidPath, server.pid().toString + "\n"))
              refusal <- Detach.startRefusal(
                pidPath = pidPath,
                port = 8081,
                portAnswering = ZIO.succeed(false),
                listenProblem = ZIO.none
              )
            } yield assertTrue(refusal.contains(s"already running on 127.0.0.1:8081, pid=${server.pid()}"))
          }
        }
      },
      test("a server answering this port with no pid file refuses the start instead of passing as the new one") {
        withTempDir { dir =>
          val pidPath = PidFile.path(dir, 8080)
          Detach
            .startRefusal(pidPath = pidPath, port = 8080, portAnswering = ZIO.succeed(true), listenProblem = ZIO.none)
            .map { refusal =>
              assertTrue(
                refusal.exists(_.contains("already answering on 127.0.0.1:8080")),
                refusal.exists(_.contains("SERVER_PORT"))
              )
            }
        }
      },
      test("a port nothing answers on but the server couldn't listen on refuses the start, saying why") {
        withTempDir { dir =>
          Detach
            .startRefusal(
              pidPath = PidFile.path(dir, 8080),
              port = 8080,
              portAnswering = ZIO.succeed(false),
              listenProblem = ZIO.some("Cannot listen on 127.0.0.1:8080")
            )
            .map(refusal => assertTrue(refusal.contains("Cannot listen on 127.0.0.1:8080")))
        }
      },
      test("a free port with no live pid file starts") {
        withTempDir { dir =>
          val pidPath = PidFile.path(dir, 8080)
          for {
            _ <- ZIO.attempt(Files.writeString(pidPath, deadPid().toString + "\n"))
            refusal <- Detach.startRefusal(
              pidPath = pidPath,
              port = 8080,
              portAnswering = ZIO.succeed(false),
              listenProblem = ZIO.none
            )
          } yield assertTrue(refusal.isEmpty)
        }
      }
    ),
    suite("Detach.startUnlessRefused")(
      test("a server that comes up during the question refuses the start, without spawning anything") {
        for {
          refusals <- Ref.make(List(Option.empty[String], Some("already running on 127.0.0.1:8080, pid=7")))
          started  <- Ref.make(false)
          code <- Detach.startUnlessRefused(
            refusal = refusals.modify(left => (left.head, left.tail)),
            confirmed = ZIO.succeed(true),
            start = started.set(true).as(ExitCode.success)
          )
          wasStarted <- started.get
          err        <- TestConsole.outputErr
        } yield assertTrue(code == ExitCode(1), !wasStarted, err.exists(_.contains("pid=7")))
      },
      test("a refusal before the question is given without asking") {
        for {
          asked <- Ref.make(false)
          code <- Detach.startUnlessRefused(
            refusal = ZIO.some("already running on 127.0.0.1:8080, pid=7"),
            confirmed = asked.set(true).as(true),
            start = ZIO.succeed(ExitCode.success)
          )
          wasAsked <- asked.get
        } yield assertTrue(code == ExitCode(1), !wasAsked)
      },
      test("a declined question exits 1 without spawning anything") {
        for {
          started <- Ref.make(false)
          code <- Detach.startUnlessRefused(
            refusal = ZIO.none,
            confirmed = ZIO.succeed(false),
            start = started.set(true).as(ExitCode.success)
          )
          wasStarted <- started.get
        } yield assertTrue(code == ExitCode(1), !wasStarted)
      },
      test("with no refusal either side of a yes, the start goes ahead") {
        Detach
          .startUnlessRefused(refusal = ZIO.none, confirmed = ZIO.succeed(true), start = ZIO.succeed(ExitCode(42)))
          .map(code => assertTrue(code == ExitCode(42)))
      }
    ),
    suite("Detach.serverLog")(
      test("two ports never share a server log") {
        val logDir = Path.of("/state/logs")
        assertTrue(Detach.serverLog(logDir, 8080) != Detach.serverLog(logDir, 8081))
      }
    ),
    suite("Detach failure messages")(
      // The regression this guards: an empty tail used to render as "Last log lines:" followed by nothing, which
      // promised evidence the CLI did not have and left the operator with no next move.
      test("an empty log names the file instead of an empty 'last log lines' section") {
        val msg = Detach.timeoutMessage(30.seconds, Some(true), Path.of("/state/server-8080.log"), "")
        assertTrue(
          msg.contains("Nothing has been written to /state/server-8080.log yet."),
          !msg.contains("Last log lines")
        )
      },
      test("a non-empty log is quoted and attributed to the file") {
        val msg = Detach.timeoutMessage(30.seconds, Some(false), Path.of("/state/server-8080.log"), "boom")
        assertTrue(msg.contains("Last log lines from /state/server-8080.log:\nboom"))
      },
      test("a still-running server is told the deadline is raisable, with a concrete larger value") {
        val msg = Detach.timeoutMessage(45.seconds, Some(true), Path.of("/state/server-8080.log"), "")
        assertTrue(
          msg.contains("did not become ready within 45s"),
          msg.contains("still running"),
          msg.contains("--ready-timeout-seconds 90"),
          msg.contains("ready_timeout_seconds"),
          msg.contains("in the foreground to watch it boot")
        )
      },
      test("a failed liveness read says so rather than claiming the server was up") {
        val msg = Detach.timeoutMessage(30.seconds, None, Path.of("/state/server-8080.log"), "")
        assertTrue(
          msg.contains("state could not be read"),
          !msg.contains("was still running"),
          msg.contains("--ready-timeout-seconds 60")
        )
      },
      test("a dead server is told a longer deadline will not help") {
        val msg = Detach.timeoutMessage(30.seconds, Some(false), Path.of("/state/server-8080.log"), "")
        assertTrue(
          msg.contains("already gone"),
          msg.contains("longer deadline will not help"),
          !msg.contains("--ready-timeout-seconds 60")
        )
      },
      test("an exit during startup with no log suggests the foreground run") {
        val msg = Detach.diedMessage(Path.of("/state/server-8080.log"), "")
        assertTrue(msg.contains("Nothing has been written"), msg.contains("in the foreground"))
      },
      test("an exit during startup with a log leaves the log to speak") {
        val msg = Detach.diedMessage(Path.of("/state/server-8080.log"), "Caused by: ConnectException")
        assertTrue(msg.contains("Caused by: ConnectException"), !msg.contains("in the foreground"))
      }
    ),
    suite("the shutdown time limit")(
      test("ccas server up and ccas-server give up on a stuck shutdown before ccas server down would SIGKILL them") {
        assertTrue(
          Main.gracefulShutdownTimeout == CcasServer.gracefulShutdownTimeout,
          CcasServer.gracefulShutdownTimeout < ServerStop.TermTimeout
        )
      }
    ),
    suite("Main.serverExit")(
      test("a refused boot exits 1 and logs no crash, since it has already said why") {
        for {
          code <- Main.serverExit(Cause.fail(BootGuard.Refused))
          logs <- ZTestLogger.logOutput.map(_.map(_.message()))
        } yield assertTrue(code == ExitCode(1), logs.isEmpty)
      }.provide(ZTestLogger.default),
      test("any other failure logs the crash") {
        for {
          code <- Main.serverExit(Cause.fail(new IllegalStateException("boom")))
          logs <- ZTestLogger.logOutput.map(_.map(_.message()))
        } yield assertTrue(code == ExitCode.failure, logs.contains("ccas server exited abnormally"))
      }.provide(ZTestLogger.default)
    ),
    suite("Main.applyServerEnv")(
      // A directory at the file's path, which no reader can read, root included.
      test("a server command that only reads the port warns of an unreadable ccas.env on stderr, in the CLI's form") {
        withTempDir { dir =>
          val file = dir.resolve("ccas.env")
          for {
            // Registered after `dir`, so it is deleted first and `dir` is empty by its turn.
            _   <- ZIO.attemptBlocking(Files.createDirectory(file).toFile.deleteOnExit())
            _   <- Main.applyServerEnv(file)
            err <- TestConsole.outputErr
          } yield assertTrue(err.size == 1, err.head.startsWith(s"warning: could not read server config $file: "))
        }
      }
    ),
    suite("Main.serverPort")(
      test("an explicit --port is used as given, without reading ccas.env") {
        withTempDir { dir =>
          val file = dir.resolve("ccas.env")
          for {
            _    <- ZIO.attemptBlocking(Files.createDirectory(file).toFile.deleteOnExit())
            port <- Main.serverPort(Some(9137), file)
            err  <- TestConsole.outputErr
          } yield assertTrue(port == 9137, err.isEmpty)
        }
      },
      // The guard #326 needs: a SERVER_PORT set only in ccas.env still picks the port. The warning shows it was read.
      test("without --port, ccas.env is read before the port is resolved") {
        withTempDir { dir =>
          val file = dir.resolve("ccas.env")
          for {
            _   <- ZIO.attemptBlocking(Files.createDirectory(file).toFile.deleteOnExit())
            _   <- Main.serverPort(None, file)
            err <- TestConsole.outputErr
          } yield assertTrue(err.exists(_.startsWith(s"warning: could not read server config $file: ")))
        }
      }
    ),
    suite("ServerList.Row.vacant")(
      test("a row is vacant only with no pid file and no answer from either probe") {
        def row(pidFile: State, readiness: Readiness, up: Boolean) =
          Row(port = 8080, pidFile = pidFile, readiness = readiness, up = up)
        assertTrue(
          row(pidFile = State.Absent, readiness = Readiness.NoAnswer, up = false).vacant,
          !row(pidFile = State.Absent, readiness = Readiness.NoAnswer, up = true).vacant,
          !row(pidFile = State.Absent, readiness = Readiness.Ready(None), up = true).vacant,
          !row(pidFile = State.Dead(70114L), readiness = Readiness.NoAnswer, up = false).vacant,
          !row(pidFile = State.Corrupt, readiness = Readiness.NoAnswer, up = false).vacant,
          !row(pidFile = State.Unreadable, readiness = Readiness.NoAnswer, up = false).vacant
        )
      }
    ),
    suite("ServerList.render")(
      test("a row names the port, the pid file, the probe's answer and the database the server reports") {
        def line(row: Row) = ServerList.render(List(row), 9999).head
        val live           = State.Live(4821L)
        assertTrue(
          line(
            Row(port = 8080, pidFile = live, readiness = Readiness.Ready(Some("localhost:5432/ccas")), up = true)
          ) ==
            "  8080  pid 4821  ready  db localhost:5432/ccas",
          line(Row(port = 8080, pidFile = State.Absent, readiness = Readiness.Ready(None), up = true)) ==
            "  8080  no pid file  ready  database not reported",
          line(
            Row(port = 8080, pidFile = live, readiness = Readiness.Unready(Some("ep-x.neon.tech/neondb")), up = true)
          ) ==
            "  8080  pid 4821  db unavailable  db ep-x.neon.tech/neondb",
          line(Row(port = 8080, pidFile = live, readiness = Readiness.NoAnswer, up = true)) ==
            "  8080  pid 4821  db unavailable",
          line(Row(port = 8080, pidFile = State.Dead(70114L), readiness = Readiness.NoAnswer, up = false)) ==
            "  8080  pid 70114 dead  not answering",
          line(Row(port = 8080, pidFile = State.Corrupt, readiness = Readiness.NoAnswer, up = false)) ==
            "  8080  corrupt pid file  not answering",
          line(Row(port = 8080, pidFile = State.Unreadable, readiness = Readiness.NoAnswer, up = false)) ==
            "  8080  unreadable pid file  not answering"
        )
      },
      test("this shell's port is marked, and columns line up across rows") {
        val rows = List(
          Row(
            port = 8080,
            pidFile = State.Live(4821L),
            readiness = Readiness.Ready(Some("ep-x.neon.tech/neondb")),
            up = true
          ),
          Row(
            port = 8081,
            pidFile = State.Live(66382L),
            readiness = Readiness.Ready(Some("localhost:5432/ccas")),
            up = true
          ),
          Row(port = 8082, pidFile = State.Dead(70114L), readiness = Readiness.NoAnswer, up = false)
        )
        assertTrue(
          ServerList.render(rows, 8081) == List(
            "  8080  pid 4821        ready          db ep-x.neon.tech/neondb",
            "* 8081  pid 66382       ready          db localhost:5432/ccas",
            "  8082  pid 70114 dead  not answering"
          )
        )
      }
    ),
    suite("ServerList.run")(
      test("lists every pid file's server, sorted by port") {
        withTempDir { dir =>
          for {
            _    <- ZIO.attempt(Files.writeString(PidFile.path(dir, 8082), deadPid().toString + "\n"))
            _    <- ZIO.attempt(Files.writeString(PidFile.path(dir, 8080), deadPid().toString + "\n"))
            _    <- ZIO.attempt(Files.writeString(dir.resolve("server-8083.log"), "booting\n"))
            code <- ServerList.run(stateDir = dir, shellPort = 8081, probe = nothingAnswers)
            out  <- TestConsole.output
          } yield assertTrue(code == ExitCode.success, out.map(portOfLine) == Vector("8080", "8082"))
        }
      },
      test("a stale pid file is listed as dead and left in place") {
        withTempDir { dir =>
          val stale = PidFile.path(dir, 8082)
          val pid   = deadPid()
          for {
            _    <- ZIO.attempt(Files.writeString(stale, pid.toString + "\n"))
            _    <- ServerList.run(stateDir = dir, shellPort = 8081, probe = nothingAnswers)
            out  <- TestConsole.output
            kept <- ZIO.attempt(Files.exists(stale))
          } yield assertTrue(out.exists(_.contains(s"pid $pid dead")), kept)
        }
      },
      test("an unreadable pid file is listed as such and doesn't hide the other servers") {
        withTempDir { dir =>
          for {
            _    <- ZIO.attempt(Files.writeString(PidFile.path(dir, 8080), deadPid().toString + "\n"))
            _    <- ZIO.attempt(Files.createDirectory(PidFile.path(dir, 8082)).toFile.deleteOnExit())
            code <- ServerList.run(stateDir = dir, shellPort = 8081, probe = nothingAnswers)
            out  <- TestConsole.output
          } yield assertTrue(
            code == ExitCode.success,
            out.map(portOfLine) == Vector("8080", "8082"),
            out.last.contains("unreadable pid file")
          )
        }
      },
      test("this shell's port is listed even with no pid file, so a foreground server shows") {
        withTempDir { dir =>
          val foreground: Int => UIO[(Readiness, Boolean)] = {
            case 8081 => ZIO.succeed((Readiness.Ready(Some("localhost:5432/ccas")), true))
            case _    => nothingAnswers(0)
          }
          for {
            _   <- ServerList.run(stateDir = dir, shellPort = 8081, probe = foreground)
            out <- TestConsole.output
          } yield assertTrue(out == Vector("* 8081  no pid file  ready  db localhost:5432/ccas\n"))
        }
      },
      test("this shell's port is left out when it has no pid file and nothing answers there") {
        withTempDir { dir =>
          for {
            _   <- ZIO.attempt(Files.writeString(PidFile.path(dir, 8082), deadPid().toString + "\n"))
            _   <- ServerList.run(stateDir = dir, shellPort = 8081, probe = nothingAnswers)
            out <- TestConsole.output
            err <- TestConsole.outputErr
          } yield assertTrue(out.map(portOfLine) == Vector("8082"), err.isEmpty)
        }
      },
      test("with no pid files and nothing on this shell's port, no rows are printed and stderr names the port") {
        withTempDir { dir =>
          for {
            empty  <- ServerList.run(stateDir = dir, shellPort = 8081, probe = nothingAnswers)
            absent <- ServerList.run(stateDir = dir.resolve("absent"), shellPort = 8081, probe = nothingAnswers)
            out    <- TestConsole.output
            err    <- TestConsole.outputErr
          } yield assertTrue(
            empty == ExitCode.success,
            absent == ExitCode.success,
            out.isEmpty,
            err == Vector.fill(2)("no servers: no pid files, and nothing answers on this shell's port (8081)\n")
          )
        }
      },
      test("a state directory that can't be listed fails with exit 1 and says why") {
        withTempDir { dir =>
          val notADirectory = dir.resolve("state")
          for {
            _    <- ZIO.attempt(Files.writeString(notADirectory, "a file, not a directory\n"))
            code <- ServerList.run(stateDir = notADirectory, shellPort = 8081, probe = nothingAnswers)
            out  <- TestConsole.output
            err  <- TestConsole.outputErr
          } yield assertTrue(code == ExitCode(1), out.isEmpty, err.exists(_.contains(notADirectory.toString)))
        }
      },
      test("probes every server at once, so a cold database delays the list by one timeout, not one per server") {
        withTempDir { dir =>
          val cold: Int => UIO[(Readiness, Boolean)] = _ => ZIO.sleep(10.seconds).as((Readiness.NoAnswer, false))
          def stale(port: Int) = Files.writeString(PidFile.path(dir, port), deadPid().toString + "\n")
          for {
            _      <- ZIO.foreachDiscard(List(8080, 8082, 8083))(port => ZIO.attempt(stale(port)))
            listed <- ServerList.run(stateDir = dir, shellPort = 8081, probe = cold).fork
            _      <- TestClock.adjust(10.seconds)
            code   <- listed.join
            out    <- TestConsole.output
          } yield assertTrue(code == ExitCode.success, out.size == 3)
        }
      } @@ TestAspect.timeout(30.seconds)
    ),
    suite("ServerStop.stopQuestion")(
      test("a server on a loopback database stops without asking") {
        assertTrue(
          ServerStop.stopQuestion(port = 8081, pid = 4821L, databaseOption = Some("localhost:5432/ccas")).isEmpty,
          ServerStop.stopQuestion(port = 8081, pid = 4821L, databaseOption = Some("127.0.0.1:5432/ccas")).isEmpty
        )
      },
      test("a server on any other database asks, naming its port, pid and database") {
        assertTrue(
          ServerStop.stopQuestion(port = 8080, pid = 4821L, databaseOption = Some("ep-x.neon.tech/neondb")).contains(
            "Stop the server on 127.0.0.1:8080 (pid 4821, db ep-x.neon.tech/neondb)?"
          )
        )
      },
      test("a server that names no database asks") {
        val question = ServerStop.stopQuestion(port = 8080, pid = 4821L, databaseOption = None)
        assertTrue(question.exists(_.contains("database not reported")))
      }
    ),
    suite("ServerStop.run")(
      // The probes are injected so these exercise every branch without touching the network or a terminal — no
      // dependence on whether anything happens to be listening on the port. Where a test is about the pid file, the
      // server is local and the answer yes, so nothing but the pid file stands between a bug and the signal.
      test("no pid file, no live server -> non-zero, clear message, no foreground hint") {
        withTempDir { dir =>
          for {
            code <- ServerStop.run(
              stateDir = dir,
              port = 8080,
              serverAnswering = ZIO.succeed(false),
              serverDatabase = localDatabase,
              ask = answerYes
            )
            err <- TestConsole.outputErr
          } yield assertTrue(
            code == ExitCode(1),
            err.exists(_.contains("no detached server running")),
            !err.exists(_.contains("still responding"))
          )
        }
      },
      test("stale pid file, no live server -> non-zero, message, and the file is removed") {
        withTempDir { dir =>
          val stale = PidFile.path(dir, 8080)
          for {
            _ <- ZIO.attempt(Files.writeString(stale, deadPid().toString + "\n"))
            code <- ServerStop.run(
              stateDir = dir,
              port = 8080,
              serverAnswering = ZIO.succeed(false),
              serverDatabase = localDatabase,
              ask = answerYes
            )
            err     <- TestConsole.outputErr
            removed <- ZIO.attempt(!Files.exists(stale))
          } yield assertTrue(code == ExitCode(1), err.exists(_.contains("stale pid file")), removed)
        }
      },
      test("no detached pid but a server is still up -> appends the foreground hint naming its port") {
        withTempDir { dir =>
          for {
            code <- ServerStop.run(
              stateDir = dir,
              port = 9137,
              serverAnswering = ZIO.succeed(true),
              serverDatabase = localDatabase,
              ask = answerYes
            )
            err <- TestConsole.outputErr
          } yield assertTrue(code == ExitCode(1), err.exists(_.contains("still responding on 127.0.0.1:9137")))
        }
      },
      // The bug in #326: one shared pid file let `down` in the 8081 shell stop the 8080 server, possibly production.
      test("down for one port leaves another port's server and pid file alone") {
        withTempDir { dir =>
          val otherPidFile = PidFile.path(dir, 8080)
          ZIO.scoped {
            for {
              server <- liveProcess
              _      <- ZIO.attempt(Files.writeString(otherPidFile, server.pid().toString + "\n"))
              code <- ServerStop.run(
                stateDir = dir,
                port = 8081,
                serverAnswering = ZIO.succeed(false),
                serverDatabase = localDatabase,
                ask = answerYes
              )
              err      <- TestConsole.outputErr
              alive    <- ZIO.attempt(server.isAlive)
              fileKept <- ZIO.attempt(Files.exists(otherPidFile))
            } yield assertTrue(
              code == ExitCode(1),
              err.exists(_.contains("no detached server running")),
              alive,
              fileKept
            )
          }
        }
      },
      test("a declined stop leaves the server running and its pid file in place") {
        withTempDir { dir =>
          val pidPath = PidFile.path(dir, 8080)
          ZIO.scoped {
            for {
              asked  <- Ref.make(Option.empty[String])
              server <- liveProcess
              _      <- ZIO.attempt(Files.writeString(pidPath, server.pid().toString + "\n"))
              code <- ServerStop.run(
                stateDir = dir,
                port = 8080,
                serverAnswering = ZIO.succeed(false),
                serverDatabase = ZIO.some("ep-x.neon.tech/neondb"),
                ask = question => asked.set(Some(question)).as(Some(false))
              )
              question <- asked.get
              out      <- TestConsole.output
              err      <- TestConsole.outputErr
              alive    <- ZIO.attempt(server.isAlive)
              fileKept <- ZIO.attempt(Files.exists(pidPath))
            } yield assertTrue(
              code == ExitCode(1),
              question.exists(_.contains("db ep-x.neon.tech/neondb")),
              err.exists(_.contains("not stopped")),
              !out.exists(_.contains("stopped")),
              alive,
              fileKept
            )
          }
        }
      },
      test("with no terminal to ask on, a server on another database is not stopped") {
        withTempDir { dir =>
          val pidPath = PidFile.path(dir, 8080)
          ZIO.scoped {
            for {
              server <- liveProcess
              _      <- ZIO.attempt(Files.writeString(pidPath, server.pid().toString + "\n"))
              code <- ServerStop.run(
                stateDir = dir,
                port = 8080,
                serverAnswering = ZIO.succeed(false),
                serverDatabase = ZIO.some("ep-x.neon.tech/neondb"),
                ask = _ => ZIO.none
              )
              err      <- TestConsole.outputErr
              alive    <- ZIO.attempt(server.isAlive)
              fileKept <- ZIO.attempt(Files.exists(pidPath))
            } yield assertTrue(code == ExitCode(1), err.exists(_.contains("no terminal to ask on")), alive, fileKept)
          }
        }
      },
      test("a confirmed stop signals the server and names the port and database it stopped") {
        withTempDir { dir =>
          val pidPath = PidFile.path(dir, 8080)
          ZIO.scoped {
            for {
              asked  <- Ref.make(Option.empty[String])
              server <- liveProcess
              _      <- ZIO.attempt(Files.writeString(pidPath, server.pid().toString + "\n"))
              code <- ServerStop.run(
                stateDir = dir,
                port = 8080,
                serverAnswering = ZIO.succeed(false),
                serverDatabase = ZIO.some("ep-x.neon.tech/neondb"),
                ask = question => asked.set(Some(question)).as(Some(true))
              )
              question <- asked.get
              out      <- TestConsole.output
              alive    <- ZIO.attempt(server.isAlive)
              removed  <- ZIO.attempt(!Files.exists(pidPath))
              stopped = s"stopped the server on 127.0.0.1:8080 (pid ${server.pid()}, db ep-x.neon.tech/neondb)"
            } yield assertTrue(
              code == ExitCode.success,
              question.isDefined,
              out.exists(_.contains(stopped)),
              !alive,
              removed
            )
          }
        }
      },
      test("foregroundHint names the probed port and both ways to stop a foreground server") {
        val hint = ServerStop.foregroundHint(9137)
        assertTrue(
          hint.contains("127.0.0.1:9137"),
          hint.contains("Ctrl-C"),
          hint.contains("lsof -ti tcp:9137")
        )
      }
    ),
    suite("ServerStatus.describe")(
      test("ready with a live pid -> success, shows pid and the database the server names") {
        val (msg, code) = ServerStatus.describe(
          readiness = Readiness.Ready(Some("localhost:5432/ccas")),
          up = true,
          livePidOption = Some(48213L),
          stalePid = false,
          port = 8080
        )
        assertTrue(
          code == ExitCode.success,
          msg == "running (ready)  pid 48213  127.0.0.1:8080  db ok (localhost:5432/ccas)"
        )
      },
      test("ready with no pid file (foreground server) -> success, no pid shown") {
        val (msg, code) = ServerStatus.describe(
          readiness = Readiness.Ready(Some("localhost:5432/ccas")),
          up = true,
          livePidOption = None,
          stalePid = false,
          port = 9000
        )
        assertTrue(code == ExitCode.success, msg == "running (ready)  127.0.0.1:9000  db ok (localhost:5432/ccas)")
      },
      test("a server that names no database says so rather than printing a bare db ok") {
        val (msg, code) = ServerStatus.describe(
          readiness = Readiness.Ready(None),
          up = true,
          livePidOption = None,
          stalePid = false,
          port = 9000
        )
        assertTrue(code == ExitCode.success, msg == "running (ready)  127.0.0.1:9000  db ok (database not reported)")
      },
      test("db unavailable names the database the server could not reach") {
        val (msg, code) = ServerStatus.describe(
          readiness = Readiness.Unready(Some("ep-x.neon.tech/neondb")),
          up = true,
          livePidOption = Some(7L),
          stalePid = false,
          port = 8080
        )
        assertTrue(
          code == ExitCode(1),
          msg == "running (db unavailable)  pid 7  127.0.0.1:8080  db down (ep-x.neon.tech/neondb)"
        )
      },
      test("readiness unanswered but /health up -> db unavailable, non-zero") {
        val (msg, code) = ServerStatus.describe(
          readiness = Readiness.NoAnswer,
          up = true,
          livePidOption = Some(7L),
          stalePid = false,
          port = 8080
        )
        assertTrue(code == ExitCode(1), msg == "running (db unavailable)  pid 7  127.0.0.1:8080")
      },
      test("not responding but pid alive -> starting/unhealthy, non-zero") {
        val (msg, code) = ServerStatus.describe(
          readiness = Readiness.NoAnswer,
          up = false,
          livePidOption = Some(7L),
          stalePid = false,
          port = 8080
        )
        assertTrue(code == ExitCode(1), msg == "starting or unhealthy (pid 7, no response on :8080)")
      },
      test("not responding, no pid -> not running, non-zero") {
        val (msg, code) = ServerStatus.describe(
          readiness = Readiness.NoAnswer,
          up = false,
          livePidOption = None,
          stalePid = false,
          port = 8080
        )
        assertTrue(code == ExitCode(1), msg == "not running")
      },
      test("not responding, stale pid file -> not running (stale pid file), non-zero") {
        val (msg, code) = ServerStatus.describe(
          readiness = Readiness.NoAnswer,
          up = false,
          livePidOption = None,
          stalePid = true,
          port = 8080
        )
        assertTrue(code == ExitCode(1), msg == "not running (stale pid file)")
      }
    ),
    suite("HealthProbe.portIn")(
      test("a port that isn't 1 to 65535 is an error, never the default port") {
        def portIn(value: String) =
          HealthProbe.portIn(Settings.from(ConfigFactory.parseString(s"server.port = $value"))).either
        for {
          typo     <- portIn("808l")
          zero     <- portIn("0")
          tooLarge <- portIn("70000")
          port     <- portIn("8081")
        } yield assertTrue(
          typo.left.exists(_.contains("server.port")),
          zero.isLeft,
          tooLarge.isLeft,
          port == Right(8081)
        )
      }
    ),
    suite("Readiness.databaseOption")(
      test("a server names its database whether ready or not, and one that didn't answer names none") {
        assertTrue(
          Readiness.Ready(Some("localhost:5432/ccas")).databaseOption.contains("localhost:5432/ccas"),
          Readiness.Unready(Some("ep-x.neon.tech/neondb")).databaseOption.contains("ep-x.neon.tech/neondb"),
          Readiness.Ready(None).databaseOption.isEmpty,
          Readiness.NoAnswer.databaseOption.isEmpty
        )
      }
    ),
    suite("HealthProbe.classify")(
      test("a 200 naming the database reads as ready with that database") {
        assertTrue(
          HealthProbe.classify(200, """{"database":"localhost:5432/ccas"}""") ==
            Readiness.Ready(Some("localhost:5432/ccas"))
        )
      },
      test("a 503 naming the database reads as unready with that database") {
        assertTrue(
          HealthProbe.classify(503, """{"database":"ep-x.neon.tech/neondb"}""") ==
            Readiness.Unready(Some("ep-x.neon.tech/neondb"))
        )
      },
      test("an empty 200 body, as an older server sends, reads as ready with no database named") {
        assertTrue(HealthProbe.classify(200, "") == Readiness.Ready(None))
      },
      test("any other status reads as no answer") {
        assertTrue(
          HealthProbe.classify(500, """{"database":"localhost:5432/ccas"}""") == Readiness.NoAnswer,
          HealthProbe.classify(404, "") == Readiness.NoAnswer
        )
      }
    ),
    suite("Detach.startedMessage")(
      test("the started line names the database the server reports") {
        val pidPath = Path.of("/state/ccas-8080.pid")
        val logFile = Path.of("/state/server-8080.log")
        val started = Detach.startedMessage(
          pidOption = Some(4821L),
          databaseOption = Some("localhost:5432/ccas"),
          pidPath = pidPath,
          logFile = logFile
        )
        val pidUnread = Detach.startedMessage(
          pidOption = None,
          databaseOption = Some("localhost:5432/ccas"),
          pidPath = pidPath,
          logFile = logFile
        )
        val unnamed =
          Detach.startedMessage(pidOption = Some(4821L), databaseOption = None, pidPath = pidPath, logFile = logFile)
        assertTrue(
          started == "ccas server started, pid=4821, db localhost:5432/ccas (logs: /state/server-8080.log)",
          pidUnread.contains("db localhost:5432/ccas"),
          unnamed.contains("database not reported")
        )
      }
    )
  )
}
