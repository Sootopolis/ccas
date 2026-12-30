package ccas.utils.client

import java.sql.SQLException
import java.time.Instant

import scala.annotation.unused

import com.augustnagro.magnum.*
import zio.ZIO

import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.{connectZIO, transactZIO}

@Table(PostgresDbType, SqlNameMapper.CamelToSnakeCase)
final case class ClientStats(
  // identity
  sessionId: String,
  appLabel: String,
  configId: Long,
  startedAt: Instant,
  // Changes meaning at #420: earlier rows hold the session's end, later ones the last write, and a flush with nothing
  // new writes nothing (ADR 0043).
  completedAt: Instant,
  // throughput
  requests: Long,
  // successes / failures (and errors_other below) change meaning at #234: a reported-not-found 404 is a completed
  // exchange (FetchResult.Missing), so it counts as a success where earlier rows counted it as a failure.
  successes: Long,
  failures: Long,
  attempts: Long,
  // errors
  errors429: Long,
  errorsCf403: Long,
  errorsOther: Long,
  connectionErrors: Long,
  // throttle. Both of these change meaning at #763: earlier rows count drops to one permit and the time until permits
  // had recovered, later ones the pauses after a refusal and their length.
  throttleDowns: Long,
  throttledMs: Long,
  // Time held to one request at a time, a last resort new at #763. Earlier rows hold 0, whatever their permits did.
  oneAtATimeMs: Long,
  peakConcurrent: Int,
  // The pace last measured, as it was then, and what it was worked out from: it has eased since `paced_at`. One from
  // before `started_at` was measured by an earlier session, not this one.
  @SqlName("allowed_per_minute") allowedPerMinuteOption: Option[Int],
  @SqlName("spacing_ms") spacingMsOption: Option[Long],
  @SqlName("paced_at") pacedAtOption: Option[Instant],
  // overhead
  activeMs: Long,
  gateWaitMs: Long,
  // Until #763 this was the wait set by a response-time average as well as by the spacing.
  spacingWaitMs: Long,
  // latency
  latencyMinMs: Long,
  latencyMaxMs: Long,
  latencyMeanMs: Long,
  latencyBucket0To50: Long,
  latencyBucket50To100: Long,
  latencyBucket100To200: Long,
  latencyBucket200To500: Long,
  latencyBucket500To1000: Long,
  latencyBucket1000Plus: Long,
  // cache
  cacheHits: Long,
  cacheRevalidations: Long,
  cacheMisses: Long,
  // Reconciling term for the optimistic cacheHits / cacheRevalidations: an entry counted as served whose body could
  // not actually be loaded, forcing a refetch (#211, #215). Served = hits + revalidations - unserved.
  cacheUnserved: Long
) derives DbCodec

object ClientStats {

  private val allCols = SqlLiteral(
    """session_id, app_label, config_id, started_at, completed_at,
       requests, successes, failures, attempts,
       errors429, errors_cf403, errors_other, connection_errors,
       throttle_downs, throttled_ms, one_at_a_time_ms, peak_concurrent,
       allowed_per_minute, spacing_ms, paced_at,
       active_ms, gate_wait_ms, spacing_wait_ms,
       latency_min_ms, latency_max_ms, latency_mean_ms,
       latency_bucket0_to50, latency_bucket50_to100, latency_bucket100_to200,
       latency_bucket200_to500, latency_bucket500_to1000, latency_bucket1000_plus,
       cache_hits, cache_revalidations, cache_misses, cache_unserved"""
  )

  // No DEFAULTs on the cache counters. A default is load-bearing only while backfilling an existing table, so the
  // migration adds it and drops it again (sql/2026-08-14-client-stats-cache-unserved.sql, following
  // sql/2026-04-25-drop-client-stats-cache-defaults.sql); leaving one behind would make raw-SQL inserts look
  // optional about a column `upsert` always writes.
  def createTable: ZIO[PostgresClient, SQLException, Int] =
    transactZIO {
      sql"""CREATE TABLE IF NOT EXISTS client_stats (
              session_id               TEXT PRIMARY KEY,
              app_label                TEXT NOT NULL,
              config_id                BIGINT NOT NULL,
              started_at               TIMESTAMPTZ NOT NULL,
              completed_at             TIMESTAMPTZ NOT NULL,
              requests                 BIGINT NOT NULL,
              successes                BIGINT NOT NULL,
              failures                 BIGINT NOT NULL,
              attempts                 BIGINT NOT NULL,
              errors429                BIGINT NOT NULL,
              errors_cf403             BIGINT NOT NULL,
              errors_other             BIGINT NOT NULL,
              connection_errors        BIGINT NOT NULL,
              throttle_downs           BIGINT NOT NULL,
              throttled_ms             BIGINT NOT NULL,
              one_at_a_time_ms         BIGINT NOT NULL,
              peak_concurrent          INT NOT NULL,
              allowed_per_minute       INT,
              spacing_ms               BIGINT,
              paced_at                 TIMESTAMPTZ,
              active_ms                BIGINT NOT NULL,
              gate_wait_ms             BIGINT NOT NULL,
              spacing_wait_ms          BIGINT NOT NULL,
              latency_min_ms           BIGINT NOT NULL,
              latency_max_ms           BIGINT NOT NULL,
              latency_mean_ms          BIGINT NOT NULL,
              latency_bucket0_to50     BIGINT NOT NULL,
              latency_bucket50_to100   BIGINT NOT NULL,
              latency_bucket100_to200  BIGINT NOT NULL,
              latency_bucket200_to500  BIGINT NOT NULL,
              latency_bucket500_to1000 BIGINT NOT NULL,
              latency_bucket1000_plus  BIGINT NOT NULL,
              cache_hits               BIGINT NOT NULL,
              cache_revalidations      BIGINT NOT NULL,
              cache_misses             BIGINT NOT NULL,
              cache_unserved           BIGINT NOT NULL,
              FOREIGN KEY (config_id) REFERENCES client_config (config_id) ON DELETE RESTRICT
            )""".update.run()
      sql"""CREATE INDEX IF NOT EXISTS idx_client_stats_started_at
            ON client_stats (started_at)""".update.run()
    }

  def upsert(item: ClientStats): ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"""INSERT INTO client_stats (
              $allCols
            ) VALUES (
              ${item.sessionId}, ${item.appLabel}, ${item.configId},
              ${item.startedAt}, ${item.completedAt},
              ${item.requests}, ${item.successes}, ${item.failures},
              ${item.attempts}, ${item.errors429}, ${item.errorsCf403},
              ${item.errorsOther}, ${item.connectionErrors},
              ${item.throttleDowns}, ${item.throttledMs}, ${item.oneAtATimeMs}, ${item.peakConcurrent},
              ${item.allowedPerMinuteOption}, ${item.spacingMsOption}, ${item.pacedAtOption},
              ${item.activeMs}, ${item.gateWaitMs}, ${item.spacingWaitMs},
              ${item.latencyMinMs}, ${item.latencyMaxMs}, ${item.latencyMeanMs},
              ${item.latencyBucket0To50}, ${item.latencyBucket50To100}, ${item.latencyBucket100To200},
              ${item.latencyBucket200To500}, ${item.latencyBucket500To1000}, ${item.latencyBucket1000Plus},
              ${item.cacheHits}, ${item.cacheRevalidations}, ${item.cacheMisses}, ${item.cacheUnserved}
            ) ON CONFLICT (session_id) DO UPDATE SET
              completed_at = EXCLUDED.completed_at,
              requests = EXCLUDED.requests,
              successes = EXCLUDED.successes,
              failures = EXCLUDED.failures,
              attempts = EXCLUDED.attempts,
              errors429 = EXCLUDED.errors429,
              errors_cf403 = EXCLUDED.errors_cf403,
              errors_other = EXCLUDED.errors_other,
              connection_errors = EXCLUDED.connection_errors,
              throttle_downs = EXCLUDED.throttle_downs,
              throttled_ms = EXCLUDED.throttled_ms,
              one_at_a_time_ms = EXCLUDED.one_at_a_time_ms,
              peak_concurrent = EXCLUDED.peak_concurrent,
              allowed_per_minute = EXCLUDED.allowed_per_minute,
              spacing_ms = EXCLUDED.spacing_ms,
              paced_at = EXCLUDED.paced_at,
              active_ms = EXCLUDED.active_ms,
              gate_wait_ms = EXCLUDED.gate_wait_ms,
              spacing_wait_ms = EXCLUDED.spacing_wait_ms,
              latency_min_ms = EXCLUDED.latency_min_ms,
              latency_max_ms = EXCLUDED.latency_max_ms,
              latency_mean_ms = EXCLUDED.latency_mean_ms,
              latency_bucket0_to50 = EXCLUDED.latency_bucket0_to50,
              latency_bucket50_to100 = EXCLUDED.latency_bucket50_to100,
              latency_bucket100_to200 = EXCLUDED.latency_bucket100_to200,
              latency_bucket200_to500 = EXCLUDED.latency_bucket200_to500,
              latency_bucket500_to1000 = EXCLUDED.latency_bucket500_to1000,
              latency_bucket1000_plus = EXCLUDED.latency_bucket1000_plus,
              cache_hits = EXCLUDED.cache_hits,
              cache_revalidations = EXCLUDED.cache_revalidations,
              cache_misses = EXCLUDED.cache_misses,
              cache_unserved = EXCLUDED.cache_unserved
            """.update.run()
    }

  /** The pace measured last, by whichever session: Chess.com's limit is on our address, not on a process. */
  def selectLatestPace: ZIO[PostgresClient, SQLException, Option[RequestPacer.Pace]] =
    connectZIO {
      sql"""SELECT allowed_per_minute, spacing_ms, paced_at
            FROM client_stats WHERE paced_at IS NOT NULL AND spacing_ms IS NOT NULL
            ORDER BY paced_at DESC LIMIT 1"""
        .query[(Option[Int], Long, Instant)].run().headOption
        .map((allowedOption, spacingMs, at) => RequestPacer.Pace(allowedOption, spacingMs.toDouble, at.toEpochMilli))
    }

  @unused // tests' read-back: production only writes this table; the operator reads it with SQL
  def selectRecent(since: Instant): ZIO[PostgresClient, SQLException, List[ClientStats]] =
    connectZIO {
      sql"""SELECT $allCols
            FROM client_stats WHERE started_at >= $since
            ORDER BY started_at DESC"""
        .query[ClientStats].run().toList
    }
}
