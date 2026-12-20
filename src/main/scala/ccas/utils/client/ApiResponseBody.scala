package ccas.utils.client

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.sql.SQLException
import java.time.Duration

import com.augustnagro.magnum.*
import zio.{Chunk, Clock, URIO, ZIO}

import ccas.utils.opaque.PositiveLongCompanion
import ccas.utils.sql.DbCodecs.given
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.{connectZIO, withTransaction}

/** `api_response_body.body_id`: a `BIGSERIAL` surrogate, so it starts at 1. */
type ApiResponseBodyId = ApiResponseBodyId.Type

object ApiResponseBodyId extends PositiveLongCompanion

/** Whether [[ApiResponseBody.putBody]] uploads a body a pointer row already names. */
enum BodyUpload {

  /** Skip the upload: the object is stored already. Every cache write but a repair. */
  case IfUnstored

  /** Upload regardless, where a pointer cannot vouch for the object: the repair after a read found it missing, and a
    * failure's evidence, which no read ever repairs.
    */
  case Always
}

/** Content-addressed pointer index for cached Chess.com response bodies. Since #191 the bodies themselves live in a
  * [[BodyStore]] (Cloudflare R2 in prod, local filesystem in dev/test), keyed by the SHA-256 hash — the blob cache is
  * not source of truth, so it has no business round-tripping through metered Postgres egress. This table keeps only
  * `(body_id, body_hash)`: the surrogate `body_id` preserves the existing FKs from `api_response_cache` and
  * `api_fetch_failure`, and `body_hash` is both the dedup key and the key the BodyStore is addressed by.
  */
final case class ApiResponseBody(
  bodyHash: String
) derives DbCodec

object ApiResponseBody {

  /** Canonical body stored for Cloudflare challenge 403 responses, so every challenge shares one pointer row and object.
    * Contains the CF challenge marker so that downstream retry schedules (which pattern-match on the marker) continue
    * to work.
    */
  val CfCanonicalBody = "[Cloudflare challenge: /cdn-cgi/challenge-platform/]"

  def createTable: ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"""CREATE TABLE IF NOT EXISTS api_response_body (
              body_id   BIGSERIAL PRIMARY KEY,
              body_hash TEXT NOT NULL UNIQUE
            )""".update.run()
    }

  /** Store a body's bytes in the [[BodyStore]] and return its SHA-256 hash — the store key and dedup key — or
    * `None` when the store rejected the write. Under [[BodyUpload.IfUnstored]] a body a pointer row already names is
    * not uploaded again: `docs/adr/0039-a-body-is-uploaded-once.md`.
    *
    * Call this BEFORE opening the JDBC transaction that writes the pointer, cache or failure row; why, and why
    * put-then-insert is the safe order: `docs/adr/0008-body-store-outside-postgres.md`. `None` is the store-outage
    * signal (see [[BodyStore.putOrSkip]]): skip the pointer row entirely rather than failing the request.
    *
    * '''Pass `source` and `body` by name.''' They are both `String`, so a transposition compiles and stores the URL
    * as the body, and every later read of that entry decodes a URL as JSON.
    */
  def putBody(
    source: String,
    body: String,
    upload: BodyUpload
  ): ZIO[PostgresClient & BodyStore, SQLException, Option[String]] = {
    val hash = sha256(body)
    val put  = BodyStore.putOrSkip(hash, body.getBytes(StandardCharsets.UTF_8), source).map(Option.when(_)(hash))
    upload match {
      case BodyUpload.IfUnstored => ZIO.ifZIO(isStored(hash))(onTrue = ZIO.some(hash), onFalse = put)
      case BodyUpload.Always     => put
    }
  }

  // A committed pointer had its object behind it when it committed (put-then-insert). What can remove the object
  // since, and how that heals, is ADR 0039.
  private def isStored(hash: String): ZIO[PostgresClient, SQLException, Boolean] =
    connectZIO {
      sql"SELECT EXISTS (SELECT 1 FROM api_response_body WHERE body_hash = $hash)".query[Boolean].run().head
    }

  /** Upsert the hash-pointer row for an already-stored body (see [[putBody]]) and return its `body_id`. Pure DB, so
    * it composes inside the caller's `withTransaction` without holding a connection across any object-store I/O.
    * `DO UPDATE` (a no-op write of body_hash to itself) is required because `ON CONFLICT DO NOTHING ... RETURNING`
    * returns no row on conflict — we need a `body_id` in every case.
    */
  def ensureBodyPointer(hash: String): ZIO[PostgresClient, SQLException, ApiResponseBodyId] =
    connectZIO {
      sql"""INSERT INTO api_response_body (body_hash) VALUES ($hash)
            ON CONFLICT (body_hash) DO UPDATE SET body_hash = EXCLUDED.body_hash
            RETURNING body_id""".query[Long].run().headOption
    }.someOrFail(new SQLException("INSERT RETURNING produced no rows"))
      .map(ApiResponseBodyId.wrap)

  /** Resolve a body's SHA-256 hash from its surrogate id — a tiny indexed Neon read, no object-store I/O. Lets a
    * caller fingerprint a fetch's content (e.g. as a durable, self-contained marker in its own table) without
    * pulling in `BodyStore` or paying for the body itself.
    */
  def hashById(bodyId: ApiResponseBodyId): ZIO[PostgresClient, SQLException, Option[String]] =
    connectZIO {
      val raw = ApiResponseBodyId.unwrap(bodyId)
      sql"SELECT body_hash FROM api_response_body WHERE body_id = $raw".query[String].run().headOption
    }

  /** Read a cached body by id: resolve the hash-pointer row (a tiny Neon read) then load the bytes from the
    * [[BodyStore]]. Used by `FetchResult.Fresh` / `Revalidated` lazy-loading. Every non-`Found` outcome is a cache
    * miss the caller heals with a network refetch — see [[BodyRead]] for why the two failure cases get different
    * repairs. Either way the refetch here is unconditional rather than validated: a conditional GET could come
    * back 304, leaving us with metadata and still no body.
    */
  def loadById(bodyId: ApiResponseBodyId): ZIO[PostgresClient & BodyStore, SQLException, BodyRead[String]] =
    hashById(bodyId).flatMap {
      case Some(hash) => BodyStore.read(hash).map(_.map(bytes => new String(bytes, StandardCharsets.UTF_8)))
      case None       => ZIO.succeed(BodyRead.NotStored)
    }

  /** Delete pointer rows no longer referenced by the cache or by `api_fetch_failure`. Their objects are left to
    * [[sweepUnreferencedObjects]], which finds them later in the same retention pass.
    */
  private def deleteOrphanRows: ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"""DELETE FROM api_response_body b
            WHERE NOT EXISTS (
              SELECT 1 FROM api_fetch_failure f WHERE f.response_body_id = b.body_id
            )
              AND NOT EXISTS (
              SELECT 1 FROM api_response_cache c WHERE c.body_id = b.body_id
            )""".update.run()
    }

  /** Run a caller's row delete and the orphan-pointer sweep in ONE transaction, returning the caller's own row count.
    * Shared by the retention sweeps in [[ApiResponseCache]] and [[ApiFetchFailure]].
    */
  private[client] def deleteRowsAndSweepOrphans(
    deleteRows: ZIO[PostgresClient, SQLException, Int]
  ): ZIO[PostgresClient, SQLException, Int] =
    withTransaction {
      for {
        count <- deleteRows
        _     <- deleteOrphanRows
      } yield count
    }

  /** What one object sweep did. */
  enum ObjectSweep {

    /** It listed `listed` objects, found `unnamed` that no pointer row named, and deleted `deleted` of those. */
    case Swept(listed: Int, unnamed: Int, deleted: Int)

    /** It deleted nothing, because the store's owner marker names `owner`, not this `database`. */
    case NotOwner(owner: String, database: String)
  }

  /** Delete every object no pointer row names once it is older than [[UnreferencedObjectGrace]]: the only way an
    * object leaves the store. Only in a store this database owns: the first sweep of an unclaimed store claims it, and
    * a store another database claimed is left alone, since its objects are named by pointer rows this one cannot see.
    *
    * A page at a time, so neither the listing nor the hashes asked about are ever held whole. A failure to list ends
    * the pass, leaving every object not yet listed in place. Why a sweep rather than the bucket's age rule, why an
    * owner, and the race it leaves: `docs/adr/0039-a-body-is-uploaded-once.md`.
    */
  def sweepUnreferencedObjects: ZIO[PostgresClient & BodyStore, Throwable, ObjectSweep] =
    for {
      database <- databaseIdentity
      owner <- BodyStore.owner.someOrElseZIO {
        for {
          _ <- BodyStore.claim(database)
          _ <- ZIO.logInfo(s"Body store claimed for database $database")
          // Read back: of two databases claiming one store at once, the earlier claim then sees the later.
          claimed <- BodyStore.owner.someOrFail(
            new IllegalStateException("The body store's owner marker was gone just after it was written")
          )
        } yield claimed
      }
      result <- owner match {
        case `database` => sweepOwnedStore
        case claimed    => ZIO.succeed(ObjectSweep.NotOwner(claimed, database))
      }
    } yield result

  /** This database as the owner marker names it: the cluster's `system_identifier`, which a dump restored elsewhere
    * does not carry; the database's name, which tells apart two databases in one cluster; and on Neon the timeline,
    * which tells a branch from its parent, whose `system_identifier` it shares. `concat_ws` drops the timeline where
    * the setting does not exist.
    */
  private[client] val databaseIdentity: ZIO[PostgresClient, SQLException, String] =
    connectZIO {
      sql"""SELECT concat_ws('/', system_identifier::text, current_database(), current_setting('neon.timeline_id', true))
            FROM pg_control_system()""".query[String].run().head
    }

  private def sweepOwnedStore: ZIO[PostgresClient & BodyStore, Throwable, ObjectSweep] =
    Clock.instant.flatMap { now =>
      val cutoff = now.minus(UnreferencedObjectGrace)
      def fromPage(
        after: Option[String],
        soFar: ObjectSweep.Swept
      ): ZIO[PostgresClient & BodyStore, Throwable, ObjectSweep] =
        for {
          page <- BodyStore.listPage(after)
          aged = page.objects.filter(stored => isHash(stored.hash) && stored.lastModified.isBefore(cutoff))
          unnamed <- unnamedHashes(aged.map(_.hash))
          removed <- deleteObjects(unnamed)
          swept = new ObjectSweep.Swept(
            listed = soFar.listed + page.objects.size,
            unnamed = soFar.unnamed + unnamed.size,
            deleted = soFar.deleted + removed
          )
          result <- page.objects.lastOption match {
            case Some(last) if page.more => fromPage(Some(last.hash), swept)
            case _                       => ZIO.succeed(swept)
          }
        } yield result
      fromPage(after = None, soFar = new ObjectSweep.Swept(listed = 0, unnamed = 0, deleted = 0))
    }

  // Anything else under the prefix (a dashboard's folder marker, a copy someone left) was not written by `put`.
  private def isHash(key: String): Boolean = key.length == 64 && key.forall(c => c.isDigit || ('a' to 'f').contains(c))

  /** Covers an object whose upload has landed and whose pointer has not yet committed: a gap no longer than the write
    * deadline plus one transaction. A leaked object lives only this much longer for it.
    */
  private[client] val UnreferencedObjectGrace: Duration = Duration.ofDays(1)

  // The complement, not the named hashes: nearly every object is named, and this way only the few to delete come back.
  private def unnamedHashes(hashes: Chunk[String]): ZIO[PostgresClient, SQLException, Chunk[String]] =
    if (hashes.isEmpty) { ZIO.succeed(Chunk.empty) }
    else {
      connectZIO {
        val candidates = hashes.toList
        sql"""SELECT h FROM unnest($candidates) AS h
              WHERE NOT EXISTS (SELECT 1 FROM api_response_body b WHERE b.body_hash = h)"""
          .query[String].run().to(Chunk)
      }
    }

  /** Delete objects, returning how many deletes succeeded. Bounded-parallel: a sweep can free thousands of objects
    * and each delete is a round trip. Best-effort: a failed delete leaves the object for the next pass.
    */
  private def deleteObjects(hashes: Chunk[String]): URIO[BodyStore, Int] =
    ZIO
      .foreachPar(hashes)(hash => BodyStore.delete(hash).fold(_ => 0, _ => 1))
      .withParallelism(ObjectDeleteParallelism)
      .map(_.sum)

  /** Deliberately modest: the sweep runs against the same store the fetch path reads from, so a wide delete burst
    * buys sweep throughput with cache-read latency for its whole duration. Raise it from measurement
    * (`client_stats.cache_unserved` during a sweep), not from argument.
    */
  private[client] val ObjectDeleteParallelism = 8

  private def sha256(input: String): String = {
    val digest = MessageDigest.getInstance("SHA-256")
    val bytes  = digest.digest(input.getBytes(StandardCharsets.UTF_8))
    bytes.map(b => String.format("%02x", b)).mkString
  }
}
