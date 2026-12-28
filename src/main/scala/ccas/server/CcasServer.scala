package ccas.server

import java.net.{InetAddress, ServerSocket}
import java.nio.file.{Files, Path, Paths}

import zio.*
import zio.http.{Routes, Server}
import zio.http.netty.NettyConfig

import ccas.analysis.tables.{AppSetting, SchemaVersion, Tables}
import ccas.server.config.{ServerConfig, ServerEnvOverlay, ServerEnvPaths}
import ccas.server.jobs.JobRunner
import ccas.server.routes.{
  BlacklistRoutes,
  ClubRoutes,
  HealthRoutes,
  JobRoutes,
  ManagedClubRoutes,
  RecruitmentCriteriaRoutes,
  ScheduleRoutes,
  SettingRoutes,
  StatsRoutes
}
import ccas.server.scheduler.JobScheduler
import ccas.utils.ProgressDisplay
import ccas.utils.client.{BodyStore, ChessComClient, HttpClientLayer}
import ccas.utils.config.Settings
import ccas.utils.errors.safeMessage
import ccas.utils.sql.PostgresClient

object CcasServer extends ZIOAppDefault {

  // The standalone `ccas-server`. A refused boot exits 1 here rather than failing, which ZIOApp would log as an error
  // with a stack trace. `exit` is safe only in the app that owns the JVM: called under `ccas.cli.Main`, it would
  // deadlock with Main's shutdown hook, so `ccas server up` runs [[serve]] and handles `Refused` itself.
  override def run: ZIO[Any & ZIOAppArgs & Scope, Any, Any] =
    withServerEnv(ServerEnvPaths.file)(serve).catchSome { case BootGuard.Refused => exit(ExitCode(1)) }

  // ZIO's default waits forever (#316). Shorter than `ccas server down`'s wait before SIGKILL, so a stuck server exits
  // on its own, having logged the step it waits on (`ShutdownLog`). `ccas.cli.Main` uses the same limit.
  override def gracefulShutdownTimeout: Duration = 15.seconds

  /** Runs `zio` under the server's display, with `file` applied by [[ServerEnvOverlay]] and then the [[Settings]]
    * loaded, so a value set only in the file reaches them. Every process that runs the server starts here, `ccas server
    * up` included, so the file is applied once and a file that can't be read is logged in the format of every line
    * after it (#363). So is having nowhere to look for it (`Left`): a `ccas-server` with no home directory boots from
    * its environment alone. Nothing `zio` runs may install a display of its own: a second one would add a second
    * logger, and every line would print twice.
    */
  private[ccas] def withServerEnv[R, E >: Throwable, A](
    file: Either[String, Path]
  )(zio: ZIO[R & ProgressDisplay & Settings, E, A]): ZIO[R, E, A] =
    ProgressDisplay.installed {
      for {
        _        <- ZIO.fromEither(file).flatMap(ServerEnvOverlay(_).unit).catchAll(message => ZIO.logWarning(message))
        settings <- Settings.load
        result   <- zio.provideSomeEnvironment[R & ProgressDisplay](_.add(settings))
      } yield result
    }

  /** Boots the server with the settings [[withServerEnv]] loaded. */
  private[ccas] def serve: ZIO[Scope & ProgressDisplay & Settings, Throwable, Unit] =
    for {
      settings <- ZIO.service[Settings]
      server   <- ServerConfig.load
      _ <- startOn(
        host = server.host,
        port = server.port,
        pidFileOption = detachedPidFileOption,
        confirmed = BootGuard
          .confirmedFor(detachedChild = detachedPidFileOption.isDefined)
          .provideEnvironment(ZEnvironment(settings)),
        services = ZLayer.makeSome[ProgressDisplay, Served](
          ZLayer.succeed(settings),
          loggedLayer("the Chess.com client")(ChessComClient.live("server")),
          loggedLayer("the HTTP client")(HttpClientLayer.live),
          loggedLayer("the body store")(BodyStore.live),
          loggedLayer("the database pool")(PostgresClient.live(onInit = poolInit)),
          loggedLayer("the job runner")(JobRunner.live),
          JobScheduler.live
        )
      )
    } yield ()

  private def loggedLayer[RIn, E, A](name: String)(layer: ZLayer[RIn, E, A]): ZLayer[RIn, E, A] =
    BootLog.layer(name)(ShutdownLog.layer(name)(layer))

  // In this order because building `services` writes to the database (the pool's `onInit`, then `JobRunner.live`), and
  // a boot that can't listen must not have done that (#446). The port comes first so nobody is asked about a boot that
  // could never come up, and again after `confirmed`, which can wait on the operator for any length of time.
  private[server] def startOn(
    host: String,
    port: Int,
    pidFileOption: Option[Path],
    confirmed: UIO[Boolean],
    services: ZLayer[ProgressDisplay, Throwable, Served]
  ): ZIO[Scope & ProgressDisplay, Throwable, Unit] =
    refuseUnlessListenable(host, port) *>
      ZIO.ifZIO(confirmed)(
        onTrue = refuseUnlessListenable(host, port) *> serveWith(pidFileOption, services, httpServer(host, port)),
        onFalse = ZIO.fail(BootGuard.Refused)
      )

  private def refuseUnlessListenable(host: String, port: Int): IO[BootGuard.Refused.type, Unit] =
    listenProblem(host, port).flatMap(ZIO.foreachDiscard(_)(refuse))

  private def refuse(reason: String): IO[BootGuard.Refused.type, Nothing] =
    ProgressDisplay.sourced("boot")(ZIO.logError(reason)) *> ZIO.fail(BootGuard.Refused)

  /** Why a server couldn't listen on `host:port`, if it couldn't, as the operator should read it. Binds and releases at
    * once: holding the socket until the real bind would leave clients hanging on it until their timeouts through every
    * boot, so a boot that loses the port while its layers build is left to that bind, ahead of the loops (`running`).
    * `reuseAddress`, the JDK's default here, is what lets a restart past connections in TIME_WAIT.
    */
  private[ccas] def listenProblem(host: String, port: Int): UIO[Option[String]] =
    ZIO.attemptBlocking(new ServerSocket(port, 1, InetAddress.getByName(host)).close()).fold(
      error =>
        Some(
          s"Cannot listen on $host:$port: ${error.safeMessage}. Nothing was started and the database wasn't touched. " +
            "Stop what holds the port, or set SERVER_PORT or SERVER_HOST to an address this machine can listen on."
        ),
      _ => None
    )

  /** The HTTP server a boot listens with. */
  private[server] def httpServer(host: String, port: Int): ZLayer[Any, Throwable, Server] = {
    // Read-idle reaper: zio-http leaves `idleTimeout=None`, so a client that vanishes without FIN/RST would pin
    // a Netty channel and fd forever. Read-only, so it never resets on writes — which means every live log/progress
    // follow is reaped on this schedule and reconnects transparently (#161).
    // See docs/adr/0015-server-read-idle-reaper.md before changing the duration.
    val config = Server.Config.default.binding(host, port).idleTimeout(60.seconds)
    // Netty's default makes every stop wait out a 2 s quiet period (#366). The drain of in-flight requests is
    // zio-http's own finaliser, bounded by `config`'s `gracefulShutdownTimeout`, and runs before Netty's shutdown.
    (ZLayer.succeed(config) ++ ZLayer.succeed(NettyConfig.defaultWithFastShutdown)) >>> Server.customized
  }

  /** The services a boot builds for the HTTP server and the loops to run on. */
  private[server] type Served = JobScheduler & JobRunner & PostgresClient & BodyStore & ChessComClient

  // The pid file stays in the caller's scope, so it outlives the services. The rest gets a scope of its own, closed
  // before the services' one (#334), and acquired so that shutdown stops the loops, then the jobs, which ends their
  // followers' requests, then the HTTP server, whose drain would otherwise wait on those requests.
  private[server] def serveWith(
    pidFileOption: Option[Path],
    services: ZLayer[ProgressDisplay, Throwable, Served],
    server: ZLayer[Any, Throwable, Server]
  ): ZIO[Scope & ProgressDisplay, Throwable, Unit] =
    ShutdownLog.Stopwatch.make.flatMap { shutdown =>
      BootLog.boot { started =>
        (pidFileManaged(pidFileOption) *> ZIO.scoped {
          for {
            serverEnv <- ShutdownLog.step("the HTTP server")(server.build)
            _ <- ShutdownLog.step("the running jobs")(ZIO.addFinalizer(ZIO.serviceWithZIO[JobRunner](_.interruptAll)))
            _ <- running(started)
              .onInterrupt(shutdown.start("Shutting down"))
              .provideSomeEnvironment[Scope & Served](_ ++ serverEnv)
          } yield ()
        }).provideSomeLayer[Scope & ProgressDisplay](services)
          .ensuring(shutdown.stop("Stopped"))
      }
    }

  private def running(started: UIO[Unit]): URIO[Scope & Served & Server, Unit] = {
    val routes: Routes[JobRunner & JobScheduler & ChessComClient & PostgresClient, Nothing] =
      List(
        HealthRoutes.routes,
        JobRoutes.routes,
        ScheduleRoutes.routes,
        SettingRoutes.routes,
        BlacklistRoutes.routes,
        RecruitmentCriteriaRoutes.routes,
        ManagedClubRoutes.routes,
        ClubRoutes.routes,
        StatsRoutes.routes
      ).reduce(_ ++ _)

    for {
      // Not `Server.serve`, whose first install is what binds the port and which never returns: the boot has started
      // only once this has, and a port already taken must leave this step open. Ahead of the loops, whose first passes
      // run at once, so a boot that loses the port has no schedule fired or cache row swept to answer for (#446).
      _         <- BootLog.step("the HTTP server")(Server.install(routes))
      scheduler <- ZIO.service[JobScheduler]
      _         <- ShutdownLog.step("the scheduler")(scheduler.start)
      _         <- ShutdownLog.step("the retention sweep")(retentionSweepForked)
      _         <- started
      _         <- ZIO.never
    } yield ()
  }

  /** The pool's `onInit`: names the database, then applies the tables, refusing the boot if they are at another schema.
    * The pool is lazy by default (`initializationFailTimeout = -1`), so naming it first means even a boot that then
    * fails to connect says where it tried (#320).
    */
  private[server] val poolInit: RIO[PostgresClient & Settings, Unit] =
    ZIO.serviceWithZIO[PostgresClient] { client =>
      ZIO.logInfo(s"Database: ${client.addressOption.fold("address not readable from the configuration")(_.render)}")
    } *> ServerTables.ensureTables.catchSome { case mismatch: SchemaVersion.Mismatch =>
      refuse(s"${mismatch.getMessage} Nothing was started and the database wasn't changed.")
    }

  /** One pass of every retention sweep this server runs — the job-log files, then the two API-diagnostics tables —
    * with a check for `app_setting` rows nothing reads (#604) between them. Each step is caught on its own — one bad
    * pass must not end the loop, and no step's failure may skip another — and none is fatal: a stale cache row costs
    * one conditional GET, so nothing here is worth refusing to serve over. The table half goes last because it frees an
    * unbounded number of body objects at a round trip each, where the file sweep is one directory walk and the check
    * one small `SELECT`, so the check's warning reaches the boot log before the slow step.
    */
  private[server] val retentionPass: URIO[PostgresClient & BodyStore & JobRunner, Unit] =
    // A step that reads the database ahead of the job-log sweep reaches TestServerBoot's stub pool, which refuses it.
    logFailure("Job-log sweep")(ZIO.serviceWithZIO[JobRunner](_.sweepLogs)) *>
      logFailure("Settings check")(warnUnknownSettings) *>
      logFailure("Retention sweep")(Tables.retentionSweep)

  private def logFailure[R](step: String)(effect: RIO[R, Any]): URIO[R, Unit] =
    effect.unit.catchAllCause(cause => ZIO.logErrorCause(s"$step failed", cause))

  private def warnUnknownSettings: RIO[PostgresClient, Unit] =
    ProgressDisplay.sourced("settings") {
      AppSetting.unknownRows.flatMap { rows =>
        ZIO.foreachDiscard(rows) { row =>
          ZIO.logWarning(
            s"app_setting '${row.key}' = '${row.value}' is not a known setting and has no effect; " +
              s"known settings: ${AppSetting.Key.names.mkString(", ")}; " +
              s"remove it with: ${SettingRoutes.unsetCommand(None, row.key)}"
          )
        }
      }
    }

  // Daily, because every retention window is day-granular. Each pass re-reads `app_setting`, so a retention change
  // takes effect, and a row under an unknown key is reported, within a day rather than at the next restart.
  private val RetentionSweepInterval = 24.hours

  /** Forked so the boot finishes without waiting for a pass, and daily so no pass has more than a day of backlog to
    * clear. See docs/adr/0007-response-caching-in-postgres.md. Shutdown interrupts whatever pass is in flight, which
    * leaks nothing: the rows, files and objects it had not reached are still there for the next pass.
    */
  private val retentionSweepForked: URIO[Scope & PostgresClient & BodyStore & JobRunner, Unit] =
    retentionPass.repeat(Schedule.fixed(RetentionSweepInterval)).forkScoped.unit

  /** Set only on a `--detach` child, by its parent: the pid-file path, as [[pidFileManaged]] says. */
  private[ccas] val PidFileEnv = "CCAS_PID_FILE"

  private val detachedPidFileOption: Option[Path] =
    sys.env.get(PidFileEnv).map(_.trim).filter(_.nonEmpty).map(Paths.get(_))

  /** Writes this JVM's pid to the pid file on boot and deletes it on shutdown, for a server started by `ccas server up
    * --detach`, whose parent passes the path in [[PidFileEnv]]. The server owns its pid-file lifecycle, so the path is
    * computed CLI-side (no `ccas.cli` import / package cycle) and the recorded pid is the real server JVM, not an
    * intermediate `setsid` process. Foreground `ccas server up` and the `ccas-server` deployable pass no path, so this
    * is a no-op for them. Sequenced before `Server.install` so the file exists by the time `/health/ready` is 200; the
    * release runs on SIGTERM because ZIOAppDefault's shutdown hook interrupts this scope.
    */
  private[server] def pidFileManaged(pidFileOption: Option[Path]): ZIO[Scope, Throwable, Unit] =
    ZIO.foreachDiscard(pidFileOption) { path =>
      ZIO.acquireRelease(
        ZIO.attemptBlocking {
          Option(path.getParent).foreach(Files.createDirectories(_))
          Files.writeString(path, ProcessHandle.current().pid().toString + "\n")
        }
      )(_ => ZIO.attemptBlocking(Files.deleteIfExists(path)).ignore)
    }
}
