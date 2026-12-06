package ccas.utils.client

import java.time.Instant
import java.util.concurrent.TimeUnit

import zio.{Clock, Ref, UIO, ZEnvironment, ZIO}

import ccas.utils.errors.safeMessage
import ccas.utils.sql.PostgresClient

/** Bundles the refs and config needed by periodic and final stats flushes. Created once in `ChessComClient.live` and
  * passed to `persistStats` / `finalFlush`.
  *
  * `lastFlushedRef` holds the totals of the last successful write, empty before the first, so an idle session can tell
  * it has nothing to say.
  */
private[ccas] case class ClientStatsFlushContext(
  sessionId: String,
  appLabel: String,
  startedAt: Instant,
  statsRef: Ref[ClientStatsAccumulator],
  configIdRef: Ref[Option[Long]],
  config: ChessComClient.ThrottleConfig,
  stateRef: Ref[ChessComClient.ThrottleState],
  pgClient: PostgresClient,
  lastFlushedRef: Ref[ClientStatsAccumulator]
)

private[ccas] object ClientStatsPersistence {

  /** Upsert the cumulative stats snapshot for this session, if it has changed since the last successful write. An idle
    * session therefore writes nothing, so it cannot hold a Neon compute awake, and `completed_at` stays at its last
    * write: see `docs/adr/0012-gate-based-adaptive-throttle.md`. Each write overwrites the single row for this session,
    * creating it on first flush. On first insert, also inserts the `ClientConfig` row. Silently swallows DB errors
    * so it is safe to call from finalisers and background fibers.
    */
  def persistStats(ctx: ClientStatsFlushContext): UIO[Unit] =
    (for {
      current <- ctx.statsRef.get
      flushed <- ctx.lastFlushedRef.get
      _ <- ZIO.whenDiscard(current.hasActivity && current != flushed) {
        for {
          now        <- Clock.instant
          inProgress <- inProgressThrottleMs(ctx.stateRef)
          configId <- ctx.configIdRef.get.flatMap {
            case Some(id) => ZIO.succeed(id)
            case None =>
              ClientConfig.ensureConfig(ctx.config.toClientConfig)
                .provideEnvironment(ZEnvironment(ctx.pgClient))
                .tap(id => ctx.configIdRef.set(Some(id)))
          }
          row = current.toClientStats(ctx.sessionId, ctx.appLabel, ctx.startedAt, now, configId, inProgress)
          _ <- ClientStats.upsert(row).provideEnvironment(ZEnvironment(ctx.pgClient))
          _ <- ctx.lastFlushedRef.set(current)
        } yield ()
      }
    } yield ())
      .tapError(e => ZIO.logWarning(s"Failed to persist client_stats for session ${ctx.sessionId}: ${e.safeMessage}"))
      .ignore

  /** Final stats flush: one last [[persistStats]], then logs a summary. Called by the scope finaliser. */
  def finalFlush(ctx: ClientStatsFlushContext): UIO[Unit] =
    ctx.statsRef.get.flatMap { cumulative =>
      persistStats(ctx) *>
        ZIO.whenDiscard(cumulative.hasActivity)(ZIO.logInfo(cumulative.summary))
    }

  private def inProgressThrottleMs(stateRef: Ref[ChessComClient.ThrottleState]): UIO[Long] =
    Clock.currentTime(TimeUnit.MILLISECONDS).flatMap { now =>
      stateRef.get.map(_.throttledSince.fold(0L)(now - _))
    }
}
