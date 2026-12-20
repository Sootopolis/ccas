package ccas.utils.client

import java.nio.file.{Files, Path}
import java.sql.SQLException
import java.time.Instant
import java.util.Comparator

import zio.{Scope, ZEnvironment, ZIO}

import ccas.utils.sql.PostgresClient

/** Fixtures shared by the suites that need a [[BodyStore]] of their own rather than the suite's shared one. */
object TestBodyStoreSupport {

  /** An [[FsBodyStore]] on a new temp directory, deleted when the scope closes, and that directory. */
  def freshStore: ZIO[Scope, Throwable, (FsBodyStore, Path)] =
    ZIO
      .acquireRelease(ZIO.attemptBlocking(Files.createTempDirectory("ccas-bodystore-test"))) { dir =>
        ZIO.attemptBlocking(deleteRecursively(dir)).ignore
      }
      .map(dir => (new FsBodyStore(dir), dir))

  private def deleteRecursively(dir: Path): Unit =
    if (Files.exists(dir)) {
      Files.walk(dir).sorted(Comparator.reverseOrder()).forEach(p => { Files.deleteIfExists(p); () })
    }

  /** Cache `body` under `url` as a fetch would, uploading it through `store` rather than the environment's store. */
  def cacheThrough(
    store: BodyStore,
    url: String,
    body: String,
    upload: BodyUpload,
    fetchedAt: Instant
  ): ZIO[PostgresClient, SQLException, Option[ApiResponseBodyId]] =
    ZIO.serviceWithZIO[PostgresClient] { pg =>
      ApiResponseCache
        .upsertWithBody(
          url = url,
          body = body,
          etag = None,
          lastModified = None,
          maxAgeSeconds = None,
          contentType = None,
          fetchedAt = fetchedAt,
          upload = upload
        )
        .provideEnvironment(ZEnvironment[PostgresClient, BodyStore](pg, store))
    }
}
