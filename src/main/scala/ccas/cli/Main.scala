package ccas.cli

import java.nio.file.{Path, Paths}

import zio.{Cause, Console, Duration, ExitCode, IO, Scope, Task, UIO, URIO, ZIO, ZIOAppArgs, ZIOAppDefault}
import zio.cli.{CliApp, CliError, HelpDoc}

import ccas.cli.config.CliConfig
import ccas.cli.serve.{Detach, HealthProbe, ServerList, ServerStatus, ServerStop}
import ccas.info.BuildInfo
import ccas.server.{BootGuard, CcasServer}
import ccas.server.config.{ServerEnvDefaults, ServerEnvOverlay}
import ccas.utils.config.Settings
import ccas.utils.errors.safeMessage

/** Single entry point for the `ccas` binary.
  *
  * `zio-cli` parses argv against the [[CliCommand]] tree and hands the parsed model to [[execute]]; a line it reads as
  * asking for help shows [[HelpScreen]]'s screen instead. `server up` boots [[CcasServer]] in this process; every
  * other subcommand is dispatched as a thin HTTP client ([[Dispatcher]]). Exit codes: 0 success / help, 1 job failure, 2 usage error.
  */
object Main extends ZIOAppDefault {

  override def run: ZIO[ZIOAppArgs & Scope, Any, Any] =
    StdinConsole.make.flatMap(ZIO.withConsole(_)(commandLine))

  private def commandLine: ZIO[ZIOAppArgs, Any, Any] =
    ZIOAppArgs.getArgs.flatMap { args =>
      // zio-cli has no built-in --version (its BuiltInOption is help/wizard/completions only), so handle it here,
      // before reading config — `--version` must work regardless of the config file's state.
      if (args.headOption.exists(CliCommand.VersionFlags.contains)) {
        Console.printLine(s"ccas ${BuildInfo.version}").orDie *> exit(ExitCode.success)
      } else {
        // Resolve the CLI config first: its `api_url` becomes the `--server` default (built-in fallback if absent), and
        // `default_clubs` seeds completion. A malformed file, or no directory to find it in, fails fast with a message
        // saying what to fix (exit 2).
        val resolved = for {
          wiring <- ZIO.fromEither(CliWiring.live)
          cfg    <- CliConfig.load(wiring.configFile)
        } yield (wiring, cfg)
        resolved.foldZIO(configLoadFailed, (wiring, cfg) => runLine(wiring, cfg)(args.toList).flatMap(exit(_)))
      }
    }

  // `server up` runs the server in this JVM, a `--detach` child included, so its limit is the server's; `CcasServer`'s
  // override says why. Every other command shares it: a client stuck on exit gives up too, instead of waiting forever.
  override def gracefulShutdownTimeout: Duration = CcasServer.gracefulShutdownTimeout

  private def configLoadFailed(message: String): UIO[Unit] =
    Console.printLineError(s"error: $message").orDie *> exit(ExitCode(2))

  /** Runs one command line and answers with its exit code. [[CommandLine.check]] goes first, so a line that would only
    * be partly read never reaches a command.
    */
  private[cli] def runLine(wiring: CliWiring, cfg: CliConfig)(argList: List[String]): URIO[ZIOAppArgs, ExitCode] = {
    // The tree's `--server` default, also `use-club`'s probe target; `dispatch` compares each command's server with it.
    val defaultServer = cfg.apiUrl.getOrElse(CliCommand.DefaultServer)
    val command       = CliCommand.command(defaultServer)
    val cliApp = CliApp.make(
      name = "ccas",
      version = BuildInfo.version,
      summary = HelpDoc.Span.text(CliCommand.Summary),
      command = command,
      config = CliCommand.config
    )(execute(wiring, cfg, defaultServer))
    CompletionCache.seedClubs(wiring.clubsFile, cfg.defaultClubs) *>
      CommandLine
        .check(command, argList)
        .foldZIO(
          failure = message => Console.printLineError(s"error: $message").orDie.as(ExitCode(2)),
          success = checked =>
            HelpScreen.requested(command, checked).flatMap {
              case Some(screen) => Console.print(screen).orDie.as(ExitCode.success)
              case None         => runApp(cliApp, checked)
            }
        )
  }

  private def runApp(cliApp: CliApp[ZIOAppArgs, Nothing, ExitCode], args: List[String]): URIO[ZIOAppArgs, ExitCode] =
    cliApp
      .run(args)
      .fold(
        failure = {
          case _: CliError.BuiltIn => ExitCode.success // a built-in other than help, already rendered
          case _                   => ExitCode(2)      // parse/validation error, usage already rendered
        },
        success = _.getOrElse(ExitCode.success)
      )

  private def execute(wiring: CliWiring, cfg: CliConfig, defaultServer: String)(
    cmd: CliCommand
  ): URIO[ZIOAppArgs, ExitCode] = cmd match {
    // `Serve(false, Some(_))` never reaches here: `CliCommand.serverUpOptions` rejects it at parse time.
    case CliCommand.Serve(false, _)          => serve(wiring.serverEnvFile)
    case CliCommand.Serve(true, timeout)     => detachServe(wiring, cfg, timeout)
    case CliCommand.Stop(portOption)         => stopServe(wiring, portOption)
    case CliCommand.ServerStatus(portOption) => statusServe(wiring, portOption)
    case CliCommand.ServerList               => listServe(wiring)
    case CliCommand.Completion(shell)        => printCompletion(shell)
    case CliCommand.Use(slugOption, clear)   =>
      // Same server the `--server`-less commands resolve to (config `api_url`, else the built-in default): use-club has
      // no `--server` flag of its own — its network use is a best-effort probe against the configured server, not a
      // server operation — so it inherits the same default the command tree was built with.
      UseClub.run(wiring)(
        slugOption = slugOption,
        clear = clear,
        currentClubOption = cfg.currentClubOption,
        server = defaultServer
      )
    case CliCommand.ConfigGet(key)    => ServerEnvDefaults.load.flatMap(ConfigCommand.get(wiring.serverEnvFile, _)(key))
    case CliCommand.ConfigSet(key, v) => ConfigCommand.set(wiring.serverEnvFile)(key, v)
    case CliCommand.ConfigUnset(key)  => ConfigCommand.unset(wiring.serverEnvFile)(key)
    case CliCommand.ConfigList(secrets) =>
      ServerEnvDefaults.load.flatMap(ConfigCommand.list(wiring.serverEnvFile, _, sys.env)(secrets))
    case CliCommand.ConfigPath => ConfigCommand.path(wiring.serverEnvFile)
    case CliCommand.ConfigInit => ConfigCommand.init(wiring.serverEnvFile)
    case other: CliCommand.ServerCommand =>
      Dispatcher.dispatch(wiring)(other, cfg.currentClubOption, defaultServer)
  }

  // Detached serve: the settings come from `serverSettings`, so a file-only SERVER_PORT reaches the port this parent
  // JVM resolves (it picks the pid file, the log and the readiness probe), then the foreground's mandatory-config
  // precheck. The detached child applies the file again in its own JVM.
  private def detachServe(
    wiring: CliWiring,
    cfg: CliConfig,
    readyTimeoutSeconds: Option[Int]
  ): URIO[ZIOAppArgs, ExitCode] =
    serverSettings(wiring.serverEnvFile).foldZIO(
      error => Console.printLineError(s"error: ${error.safeMessage}").orDie.as(ExitCode(2)),
      detachWith(wiring, cfg, readyTimeoutSeconds, _)
    )

  private def detachWith(
    wiring: CliWiring,
    cfg: CliConfig,
    readyTimeoutSeconds: Option[Int],
    settings: Settings
  ): UIO[ExitCode] =
    (missingServeEnv, Detach.resolveDeadline(readyTimeoutSeconds, cfg.readyTimeoutSeconds)) match {
      case (Some(msg), _) => Console.printLineError(s"error: $msg").orDie.as(ExitCode(2))
      // A non-positive deadline is a usage error (exit 2), from the flag or the config file alike — not a failed boot.
      case (None, Left(msg)) => Console.printLineError(s"error: $msg").orDie.as(ExitCode(2))
      case (None, Right(deadline)) =>
        val logDir = cfg.logDir.fold(wiring.stateDir.resolve("logs"))(Paths.get(_))
        onServerPort(HealthProbe.portIn(settings))(Detach.run(logDir, wiring.stateDir, _, settings, deadline))
    }

  /** `server status`: the port picks both the probe and the pid file. Unlike `serve`, no mandatory-config precheck —
    * status only needs the port, not CCAS_CONTACT_EMAIL / a database.
    */
  private def statusServe(wiring: CliWiring, portOption: Option[Int]): URIO[ZIOAppArgs, ExitCode] =
    onServerPort(serverPort(portOption, wiring.serverEnvFile))(port => ServerStatus.run(wiring.stateDir, port))

  /** `server down`: the port picks the pid file, and the port the "still responding?" hint
    * (ServerStop.foregroundHint) probes — a wrong one could stop another port's server.
    */
  private def stopServe(wiring: CliWiring, portOption: Option[Int]): URIO[ZIOAppArgs, ExitCode] =
    onServerPort(serverPort(portOption, wiring.serverEnvFile))(port => ServerStop.run(wiring.stateDir, port))

  /** `server list`: the shell's port is the row it marks, and listed with no pid file when a server answers there. */
  private def listServe(wiring: CliWiring): URIO[ZIOAppArgs, ExitCode] =
    onServerPort(serverPort(None, wiring.serverEnvFile))(port => ServerList.run(wiring.stateDir, port))

  // For the commands above, which don't run the server in this JVM: a file that can't be read is a CLI warning, on
  // stderr like every other. `serve` logs it through the server's display instead.
  private[cli] def applyServerEnv(file: Path): UIO[Unit] =
    ServerEnvOverlay(file).unit.catchAll(message => Console.printLineError(s"warning: $message").orDie)

  /** This shell's server settings, loaded once `file` has been applied, so a value set only there counts. `server
    * status`, `down`, `list` and `up --detach`'s parent take theirs from here; `server up` from `withServerEnv`.
    */
  private[cli] def serverSettings(file: Path): Task[Settings] = applyServerEnv(file) *> Settings.load

  /** The port `server status`, `down` and `list` act on: `--port` as given, else this shell's [[serverSettings]]'.
    * With `--port`, `envFile` isn't read: these commands consult it for the port alone.
    */
  private[cli] def serverPort(portOption: Option[Int], envFile: Path): IO[String, Int] =
    portOption.fold(serverSettings(envFile).mapError(_.safeMessage).flatMap(HealthProbe.portIn))(ZIO.succeed(_))

  /** An unreadable port is a usage error, never the default's: the port picks which server's pid file is used (#326). */
  private def onServerPort(port: IO[String, Int])(withPort: Int => UIO[ExitCode]): UIO[ExitCode] =
    port.foldZIO(msg => Console.printLineError(s"error: $msg").orDie.as(ExitCode(2)), withPort)

  // Apply the ccas.env overlay (file → system properties for any env var not already set) BEFORE checking mandatory
  // config or booting CcasServer, so the server can boot from `ccas config`'s file without hand-exported env vars.
  // `suspendSucceed` defers `missingServeEnv` until after the overlay has run (it reads the system properties just set).
  private def serve(envFile: Path): URIO[ZIOAppArgs, ExitCode] =
    CcasServer
      .withServerEnv(Right(envFile)) {
        ZIO.suspendSucceed {
          missingServeEnv match {
            // Known missing config → a one-line message, not the failure of the layer that would have read it.
            case Some(msg) => Console.printLineError(s"error: $msg").orDie.as(ExitCode(2))
            case None      => ZIO.scoped(CcasServer.serve).as(ExitCode.success)
          }
        }
      }
      // `.fold(_ => failure, _ => success)` would be the deprecated `ZIO#exitCode`, which swallows the cause; CcasServer
      // logs nothing itself, so `serverExit` does. Outside the display, since a crash's cause is the diagnostic and the
      // display truncates causes.
      .foldCauseZIO(serverExit, ZIO.succeed(_))

  // A refused boot has already said why, on the terminal or in the log, so it isn't a crash to log.
  private[cli] def serverExit(cause: Cause[Any]): UIO[ExitCode] =
    cause.failureOption match {
      case Some(BootGuard.Refused) => ZIO.succeed(ExitCode(1))
      case _                       => ZIO.logErrorCause("ccas server exited abnormally", cause).as(ExitCode.failure)
    }

  // Mandatory server config resolves from the process env OR the ccas.env overlay (applied as system properties by
  // `ServerEnvOverlay` before this runs). Surface the first missing piece as a clean message instead of the failure
  // of the layer that reads it.
  private def missingServeEnv: Option[String] = {
    def unset(name: String): Boolean =
      sys.env.get(name).orElse(Option(System.getProperty(name))).forall(_.trim.isEmpty)
    if (unset("CCAS_CONTACT_EMAIL")) {
      Some(
        "CCAS_CONTACT_EMAIL is not set (required for the Chess.com API User-Agent). " +
          "Set it with 'ccas config init' (or 'ccas config set'), or export it — see README → Configuration."
      )
    } else if (unset("DATABASE_URL") && unset("DB_NAME")) {
      Some(
        "no database configured. Set DATABASE_URL, or DB_HOST/DB_PORT/DB_NAME/DB_USER/DB_PASSWORD, " +
          "via 'ccas config init'. See README → Configuration."
      )
    } else {
      None
    }
  }

  // Pure, offline: emit the script to stdout (so `eval "$(ccas completion bash)"` works), errors to stderr. No server.
  private def printCompletion(shell: String): UIO[ExitCode] =
    CompletionEmitter.render(shell) match {
      case Right(script) => Console.print(script).orDie.as(ExitCode.success)
      case Left(message) => Console.printLineError(s"error: $message").orDie.as(ExitCode(2))
    }
}
