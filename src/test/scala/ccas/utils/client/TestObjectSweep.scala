package ccas.utils.client

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.attribute.FileTime
import java.time.{Duration as JDuration, Instant}

import com.augustnagro.magnum.sql
import zio.*
import zio.test.*

import ccas.analysis.tables.Tables
import ccas.utils.client.TestBodyStoreSupport.{cacheThrough, freshStore}
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient}
import ccas.utils.sql.PostgresClient.connectZIO

/** [[ApiResponseBody.sweepUnreferencedObjects]]: which objects it deletes, which it keeps, and the owner check that
  * keeps it out of another database's store (#664). Each test sweeps a store of its own, so no sibling's objects or
  * an earlier run's are counted.
  */
object TestObjectSweep extends ZIOSpecDefault {

  override def spec: Spec[TestEnvironment & Scope, Any] = suite("TestObjectSweep")(
    test("the object sweep deletes an object no pointer row names once it is a day old") {
      for {
        (store, _) <- freshStore
        _          <- store.put(hashA, bytes)
        _          <- age(store, hashA, stale)
        swept      <- sweep(store)
        after      <- store.get(hashA)
      } yield assertTrue(
        swept == ApiResponseBody.ObjectSweep.Swept(listed = 1, unnamed = 1, deleted = 1),
        after.isEmpty
      )
    },
    test("the object sweep keeps an object a pointer row names, however old") {
      for {
        (store, _) <- freshStore
        hash       <- cache(store, url = "https://api.chess.com/pub/club/named", body = """{"name":"named"}""")
        _          <- age(store, hash, JDuration.ofDays(400))
        swept      <- sweep(store)
        after      <- store.get(hash)
      } yield assertTrue(
        swept == ApiResponseBody.ObjectSweep.Swept(listed = 1, unnamed = 0, deleted = 0),
        after.isDefined
      )
    },
    test("the object sweep keeps an object younger than a day, whose pointer may not be committed yet") {
      for {
        (store, _) <- freshStore
        _          <- store.put(hashA, bytes)
        swept      <- sweep(store)
        after      <- store.get(hashA)
      } yield assertTrue(
        swept == ApiResponseBody.ObjectSweep.Swept(listed = 1, unnamed = 0, deleted = 0),
        after.isDefined
      )
    },
    test("the object sweep reaches objects past the first page") {
      val hashes = (0 to BodyStore.ListPageSize).map(i => f"$i%064x")
      for {
        (store, _) <- freshStore
        _          <- ZIO.foreachDiscard(hashes)(hash => store.put(hash, bytes) *> age(store, hash, stale))
        swept      <- sweep(store)
        left       <- store.listPage(None)
      } yield assertTrue(
        swept == ApiResponseBody.ObjectSweep.Swept(listed = hashes.size, unnamed = hashes.size, deleted = hashes.size),
        left.objects.isEmpty
      )
    },
    test("a second sweep by the store's owner sweeps it") {
      // Every other test sweeps a store once, while it is unclaimed; from its second day, production's pass is this one.
      for {
        (store, _) <- freshStore
        _          <- sweep(store)
        _          <- store.put(hashA, bytes)
        _          <- age(store, hashA, stale)
        swept      <- sweep(store)
      } yield assertTrue(swept == ApiResponseBody.ObjectSweep.Swept(listed = 1, unnamed = 1, deleted = 1))
    },
    test("the object sweep leaves alone a key that is not a hash") {
      val stray = "bodies-backup"
      for {
        (store, _) <- freshStore
        _          <- store.put(stray, bytes)
        _          <- age(store, stray, stale)
        swept      <- sweep(store)
        after      <- store.get(stray)
      } yield assertTrue(
        swept == ApiResponseBody.ObjectSweep.Swept(listed = 1, unnamed = 0, deleted = 0),
        after.isDefined
      )
    },
    test("a store that cannot list leaves every object in place") {
      for {
        (store, _) <- freshStore
        _          <- store.put(hashA, bytes)
        _          <- age(store, hashA, stale)
        faulty     <- FaultyBodyStore.make(store)
        _          <- faulty.breakListing
        exit       <- sweep(faulty).exit
        after      <- store.get(hashA)
      } yield assertTrue(exit.isFailure, after.isDefined)
    },
    test("the first sweep claims an unclaimed store for its database") {
      for {
        (store, _) <- freshStore
        before     <- store.owner
        _          <- sweep(store)
        after      <- store.owner
        database   <- ApiResponseBody.databaseIdentity
      } yield assertTrue(before.isEmpty, after.contains(database))
    },
    test("a sweep of a store another database claimed deletes nothing") {
      // The rehearsal case: a server on a restored dump, pointed at the production store, sees fewer pointer rows than
      // the store's own database holds, so every object it cannot name would look unreferenced.
      for {
        (store, _) <- freshStore
        _          <- store.claim("1234567890/elsewhere")
        _          <- store.put(hashA, bytes)
        _          <- age(store, hashA, stale)
        swept      <- sweep(store)
        after      <- store.get(hashA)
      } yield assertTrue(
        swept match {
          case ApiResponseBody.ObjectSweep.NotOwner(owner, _) => owner == "1234567890/elsewhere"
          case _: ApiResponseBody.ObjectSweep.Swept           => false
        },
        after.isDefined
      )
    },
    test("a sweep whose claim another database's overwrote deletes nothing") {
      for {
        (store, _) <- freshStore
        _          <- store.put(hashA, bytes)
        _          <- age(store, hashA, stale)
        swept      <- sweep(new OutclaimedBodyStore(store))
        after      <- store.get(hashA)
      } yield assertTrue(swept.isInstanceOf[ApiResponseBody.ObjectSweep.NotOwner], after.isDefined)
    },
    test("the row sweep leaves the objects it frees to the object sweep") {
      val url = "https://api.chess.com/pub/club/freed"
      for {
        (store, _) <- freshStore
        hash       <- cache(store, url = url, body = """{"name":"freed"}""")
        _          <- ApiResponseCache.invalidate(url)
        _          <- ApiResponseBody.deleteRowsAndSweepOrphans(ZIO.succeed(0))
        pointer <- connectZIO(
          sql"SELECT COUNT(*) FROM api_response_body WHERE body_hash = $hash".query[Long].run().head
        )
        after <- store.get(hash)
      } yield assertTrue(pointer == 0L, after.isDefined)
    }
  ).provideSomeShared[Scope](
    FreshSchemaLayer(schema = "test_object_sweep", onInit = Tables.ensureTables)
    // Live clock: the sweep compares objects' modification times, which are real, against `Clock.instant`.
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock

  private val hashA = "a" * 64
  private val bytes = """{"value":"unnamed"}""".getBytes(StandardCharsets.UTF_8)

  /** Older than the sweep's grace, by an hour. */
  private val stale = ApiResponseBody.UnreferencedObjectGrace.plusHours(1)

  /** Back-date an object, as an upload that long ago would have left it. */
  private def age(store: FsBodyStore, hash: String, by: JDuration): Task[Unit] =
    ZIO.attemptBlocking(Files.setLastModifiedTime(store.pathFor(hash), FileTime.from(Instant.now().minus(by)))).unit

  private def sweep(store: BodyStore): ZIO[PostgresClient, Throwable, ApiResponseBody.ObjectSweep] =
    ZIO.serviceWithZIO[PostgresClient] { pg =>
      ApiResponseBody.sweepUnreferencedObjects.provideEnvironment(ZEnvironment[PostgresClient, BodyStore](pg, store))
    }

  /** Cache `body` under `url` through `store`, returning its hash. */
  private def cache(store: BodyStore, url: String, body: String): ZIO[PostgresClient, Throwable, String] =
    for {
      bodyIdOption <- cacheThrough(
        store,
        url = url,
        body = body,
        upload = BodyUpload.IfUnstored,
        fetchedAt = Instant.now()
      )
      bodyId <- ZIO.fromOption(bodyIdOption).orElseFail(new IllegalStateException(s"$url was not cached"))
      hash   <- ApiResponseBody.hashById(bodyId).someOrFail(new IllegalStateException(s"$url has no pointer row"))
    } yield hash

  /** A store on which another database's claim lands between this one's claim and its read-back. */
  private final class OutclaimedBodyStore(delegate: BodyStore) extends BodyStore {
    def get(hash: String): Task[Option[Array[Byte]]]                = delegate.get(hash)
    def put(hash: String, bytes: Array[Byte]): Task[Unit]           = delegate.put(hash, bytes)
    def delete(hash: String): Task[Unit]                            = delegate.delete(hash)
    def listPage(after: Option[String]): Task[BodyStore.ObjectPage] = delegate.listPage(after)
    def owner: Task[Option[String]]                                 = delegate.owner
    def claim(owner: String): Task[Unit] = delegate.claim(owner) *> delegate.claim("9/elsewhere")
  }
}
