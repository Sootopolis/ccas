package ccas.analysis.tables

import java.sql.SQLException

import com.augustnagro.magnum.*
import zio.{UIO, ZIO}

import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.connectZIO

/** Generic single-row-per-key store (`app_setting (key TEXT PK, value TEXT)`) for DB-owned app-level settings: values
  * tunable at runtime without a config-file edit or redeploy, and consistent across every process sharing one DB (the
  * server plus any CLI invocation that boots `Tables.ensureTables`). A single server is the supported deployment model
  * (see CLAUDE.md, Deployment). Kept orthogonal to `client_config`, which holds per-process `ChessComClient`
  * tuning.
  *
  * Typed access goes through [[AppSetting.Key]], whose cases are every known setting, so the stringly-typed table is
  * confined to one place; each key carries a compiled-in default and the rule its value must meet, checked before a
  * value is stored (#616) and again when it is read, which falls back to the default. A row under any other key has no
  * effect: [[AppSetting.unknown]] finds it, for the server to warn about. There is no HOCON/env mirror — the DB row is
  * the only tunable source, the code constant the only default.
  */
@Table(PostgresDbType, SqlNameMapper.CamelToSnakeCase)
final case class AppSetting(key: String, value: String) derives DbCodec

object AppSetting {

  /** How a setting's value is read from and written to its row, and what it takes, in the words a refusal quotes. */
  final case class Codec[A](parse: String => Option[A], render: A => String, expects: String)

  object Codec {

    /** A whole number of `unit` from `min` to `max`: any other is refused at write, and read as absent. */
    def between(min: Int, max: Int, unit: String): Codec[Int] =
      Codec(_.toIntOption.filter(n => n >= min && n <= max), _.toString, s"a whole number of $unit, from $min to $max")

    // Below 1, every sweep would delete everything. The upper limit only refuses a slip: a sweep with a longer window
    // works too, and deletes nothing. A million leaves room for any "keep it for ever" already stored.
    val RetentionDays: Codec[Int] = between(1, 1000000, "days")
  }

  /** A typed setting: its DB key, compiled-in default, and the [[Codec]] its row is read and written with. */
  enum Key[A](val key: String, val default: A, codec: Codec[A]) {

    /** Retention window (days) for `api_response_cache`, applied by the server's retention sweep. */
    // 60 rather than the original 7: bodies left metered Postgres for the BodyStore (#191), so keeping an entry costs
    // R2 storage plus a ~200-byte metadata row. `touch` bumps `fetched_at` on every revalidation, so this only decides
    // how long an entry nothing revisits survives — 60 days covers a monthly crawl cycle with room for drift.
    case CacheRetentionDays extends Key[Int]("cache_retention_days", 60, Codec.RetentionDays)

    /** Retention window (days) for `api_fetch_failure`, applied alongside the cache sweep. Every failed attempt writes
      * a row (plus a deduped body, except a 429's), a 404 body embeds the requested slug so SHA-256 dedup never
      * collapses distinct bogus slugs, and orphan bodies are pinned by `ON DELETE RESTRICT` — so without this sweep the
      * table grows unbounded under any volume of bogus-slug traffic. These rows are the diagnostic audit trail for API
      * failures, kept for post-hoc analysis rather than to serve reads.
      */
    case FetchFailureRetentionDays extends Key[Int]("fetch_failure_retention_days", 30, Codec.RetentionDays)

    /** Retention window (days) for per-job log files in `${JOB_LOGS_DIR}`, applied by the server's retention sweep. */
    case JobLogRetentionDays extends Key[Int]("job_log_retention_days", 14, Codec.RetentionDays)

    /** Sample spacing (milliseconds) for progress-bar frames on `GET /api/jobs/{id}/progress`. The server samples the
      * merged bar state at this interval and de-duplicates, so a busy job's updates collapse to at most one encoded +
      * sent frame per interval (an idle job sends none). Caps server work + follower traffic while still delivering
      * the latest state within one interval. Default 100ms (10 fps): smooth for a bar, light on the server; at least
      * 16ms (~60 fps), so a mis-set value can't busy-loop the sampler, and at most a minute, so a bar never looks hung
      * for longer. Read per subscribe in `JobRunner`.
      */
    case ProgressRefreshIntervalMillis
        extends Key[Int]("progress_refresh_interval_ms", 100, Codec.between(16, 60000, "milliseconds"))

    def parse(raw: String): Option[A] = codec.parse(raw)

    def render(value: A): String = codec.render(value)

    /** What the setting takes, as a refusal names it. */
    def expects: String = codec.expects

    /** The compiled-in default, as a row would hold it. */
    def renderedDefault: String = render(default)

    /** `raw` as a row holds it (`030` as `30`), or `None` when the setting doesn't take it. */
    def canonical(raw: String): Option[String] = parse(raw).map(render)
  }

  object Key {

    /** Every setting's DB key, in declaration order. */
    val names: List[String] = values.toList.map(_.key)

    /** The setting whose key is `name`, if any is. */
    def byName(name: String): Option[Key[?]] = values.find(_.key == name)
  }

  /** Every stored row, by key, whether or not a [[Key]] declares it. */
  def rows: ZIO[PostgresClient, SQLException, List[AppSetting]] =
    connectZIO {
      sql"SELECT key, value FROM app_setting ORDER BY key".query[AppSetting].run().toList
    }

  /** The rows whose key is not a [[Key]]'s: a typo, or a key since renamed or removed. No setting reads one. */
  def unknown(rows: List[AppSetting]): List[AppSetting] = rows.filter(row => Key.byName(row.key).isEmpty)

  /** Every stored row no setting reads, as [[unknown]] picks them. */
  def unknownRows: ZIO[PostgresClient, SQLException, List[AppSetting]] = rows.map(unknown)

  def createTable: ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"""CREATE TABLE IF NOT EXISTS app_setting (
              key   TEXT PRIMARY KEY,
              value TEXT NOT NULL
            )""".update.run()
    }

  /** Typed read: the stored value parsed, falling back to the key's compiled default when the row is absent or holds a
    * value the key doesn't take. Such a value is logged and treated as absent rather than failing startup.
    */
  def get[A](k: Key[A]): ZIO[PostgresClient, SQLException, A] =
    selectRaw(k.key).flatMap {
      case None      => ZIO.succeed(k.default)
      case Some(raw) => parseOrDefault(k, raw)
    }

  /** Stores `raw` under `k` in its [[Key.canonical]] form, returning rows affected; `None`, storing nothing, when `k`
    * doesn't take it. The only write, so nothing stores a value its key would read as the default.
    */
  def setParsed(k: Key[?], raw: String): ZIO[PostgresClient, SQLException, Option[Int]] =
    ZIO.foreach(k.canonical(raw)) { value =>
      connectZIO {
        sql"""INSERT INTO app_setting (key, value) VALUES (${k.key}, $value)
              ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value""".update.run()
      }
    }

  /** Deletes the row under `key`, a [[Key]]'s or any other, so a known setting reads its default again. Returns rows
    * affected.
    */
  def unset(key: String): ZIO[PostgresClient, SQLException, Int] =
    connectZIO(sql"DELETE FROM app_setting WHERE key = $key".update.run())

  private def parseOrDefault[A](k: Key[A], raw: String): UIO[A] =
    k.parse(raw) match {
      case Some(a) => ZIO.succeed(a)
      case None =>
        ZIO
          .logWarning(s"app_setting '${k.key}' = '$raw' is not ${k.expects}; using default ${k.renderedDefault}")
          .as(k.default)
    }

  private def selectRaw(key: String): ZIO[PostgresClient, SQLException, Option[String]] =
    connectZIO {
      sql"SELECT value FROM app_setting WHERE key = $key".query[String].run().headOption
    }
}
