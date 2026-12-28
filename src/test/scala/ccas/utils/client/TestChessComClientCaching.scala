package ccas.utils.client

import java.net.UnknownHostException
import java.nio.charset.StandardCharsets
import java.time.{Clock as JClock, Instant, ZoneOffset}

import com.augustnagro.magnum.sql
import zio.*
import zio.http.*
import zio.json.JsonDecoder
import zio.test.*

import ccas.analysis.tables.Tables
import ccas.utils.client.TestChessComClientSupport.*
import ccas.utils.json.JsonDecodingException
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient}
import ccas.utils.sql.PostgresClient.connectZIO

object TestChessComClientCaching extends ZIOSpecDefault {

  override def spec: Spec[TestEnvironment, Any] = suite("TestChessComClientCaching")(
    suiteCacheable,
    suiteUnreadableResponseLog
  ).provideShared(
    FreshSchemaLayer("test_client_caching", Tables.ensureTables)
    // `sequential`: these tests share one schema + one per-suite fs body-store, and most reuse `jsonBody` (so one
    // SHA-256-deduped body object). Run in parallel (ZIO Test's default), the orphan-sweep test can delete that
    // shared object mid-flight out from under a sibling's `getValue` → an extra refetch skews revalidation/attempt
    // counts. Removing the within-suite concurrency kills the race at root (cf. #65's `Test/parallelExecution := false`).
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock @@ TestAspect.timeout(15.seconds)

  /** Build a `Response` with typed Cache-Control / ETag / Content-Type headers so the cache-parsing path is
    * exercised end-to-end. `maxAge = None` + `noStore = false` + `noCache = false` produces no Cache-Control header
    * at all. `noStore` or `noCache` combine with `maxAge` via `Header.CacheControl.Multiple` so the parser's
    * directive-walking path is also covered. `lastModified` is attached as a raw custom header so tests can inject
    * Chess.com's non-RFC date format verbatim and verify `HttpDate.parse` handles it.
    */
  private def cacheable200(
    body: String,
    maxAge: Option[Int] = Some(300),
    etag: Option[String] = Some("v1"),
    lastModified: Option[String] = None,
    noStore: Boolean = false,
    noCache: Boolean = false
  ): Response = {
    val directives: Vector[Header.CacheControl] =
      maxAge.map(n => Header.CacheControl.MaxAge(n)).toVector ++
        (if (noStore) Vector(Header.CacheControl.NoStore) else Vector.empty) ++
        (if (noCache) Vector(Header.CacheControl.NoCache) else Vector.empty)
    val ccHeader: Option[Header.CacheControl] = directives match {
      case Vector()  => None
      case Vector(d) => Some(d)
      case ds        => Some(Header.CacheControl.Multiple(NonEmptyChunk.fromIterable(ds.head, ds.tail)))
    }
    val etagHeader: Option[Header.ETag] = etag.map(Header.ETag.Strong(_))
    val allHeaders = Headers(Header.ContentType(MediaType.application.json)) ++
      ccHeader.fold(Headers.empty)(h => Headers(h)) ++
      etagHeader.fold(Headers.empty)(h => Headers(h)) ++
      lastModified.fold(Headers.empty)(lm => Headers(Header.Custom("Last-Modified", lm)))
    Response(status = Status.Ok, headers = allHeaders, body = Body.fromString(body))
  }

  /** Build a 304 Not Modified response with optional refreshed headers. Used by the metadata-refresh tests to
    * verify `handleNotModified` merges fresh `Cache-Control` / ETag / Last-Modified values from the 304 into the
    * stored cache entry.
    */
  private def notModified304(
    maxAge: Option[Int],
    etag: Option[String],
    lastModified: Option[String] = None,
    noCache: Boolean = false
  ): Response = {
    val directives: Vector[Header.CacheControl] =
      maxAge.map(n => Header.CacheControl.MaxAge(n)).toVector ++
        (if (noCache) Vector(Header.CacheControl.NoCache) else Vector.empty)
    val ccHeader: Option[Header.CacheControl] = directives match {
      case Vector()  => None
      case Vector(d) => Some(d)
      case ds        => Some(Header.CacheControl.Multiple(NonEmptyChunk.fromIterable(ds.head, ds.tail)))
    }
    val etagHeader: Option[Header.ETag] = etag.map(Header.ETag.Strong(_))
    val allHeaders = Headers.empty ++
      ccHeader.fold(Headers.empty)(h => Headers(h)) ++
      etagHeader.fold(Headers.empty)(h => Headers(h)) ++
      lastModified.fold(Headers.empty)(lm => Headers(Header.Custom("Last-Modified", lm)))
    Response(status = Status.NotModified, headers = allHeaders)
  }

  private def suiteCacheable = suite("cacheable dispatch")(
    test("first call returns Changed and populates cache") {
      val url = URL.decode("http://test.example.com/api/cacheable/changed-first").toOption.get
      ZIO.scoped {
        for {
          (client, _, stats) <- makeClient(_ => ZIO.succeed(cacheable200(jsonBody)))
          result             <- client.getResult[Payload](url)
          value              <- result.getValue
          meta               <- ApiResponseCache.lookupMeta(url.encode)
          s                  <- stats.get
        } yield assertTrue(
          result.isInstanceOf[FetchResult.Changed[?]],
          value.value == "ok",
          meta.exists(_.etag.contains("\"v1\"")),
          meta.exists(_.maxAgeSeconds.contains(300L)),
          s.requests == 1L,
          s.cacheMisses == 1L,
          s.cacheHits == 0L,
          s.cacheRevalidations == 0L
        )
      }
    },
    test("second call within max-age returns Fresh without a network call") {
      val url = URL.decode("http://test.example.com/api/cacheable/fresh-hit").toOption.get
      ZIO.scoped {
        for {
          netCalls <- Ref.make(0)
          (client, _, stats) <- makeClient { _ =>
            netCalls.update(_ + 1).as(cacheable200(jsonBody, maxAge = Some(3600)))
          }
          _      <- client.getResult[Payload](url) // populate cache
          result <- client.getResult[Payload](url) // should Fresh
          value  <- result.getValue
          calls  <- netCalls.get
          s      <- stats.get
        } yield assertTrue(
          result.isInstanceOf[FetchResult.Fresh[?]],
          value.value == "ok",
          calls == 1, // only the first populate call hit the network
          s.requests == 1L,
          s.cacheHits == 1L
        )
      }
    },
    test("an entry stays Fresh until its max-age has passed on the app clock, then revalidates") {
      val url    = URL.decode("http://test.example.com/api/cacheable/fresh-until-max-age").toOption.get
      val stored = Instant.parse("2026-01-01T00:00:00Z")
      // A fixed java.time clock rather than TestClock: its sleeps stay real, so the client's pacing still runs.
      def at(instant: Instant) = Clock.ClockJava(JClock.fixed(instant, ZoneOffset.UTC))
      ZIO.scoped {
        for {
          netCalls <- Ref.make(0)
          (client, _, _) <- makeClient { _ =>
            netCalls.getAndUpdate(_ + 1).map { n =>
              if (n == 0) cacheable200(jsonBody, maxAge = Some(3600))
              else Response(status = Status.NotModified)
            }
          }
          _      <- ZIO.withClock(at(stored))(client.getResult[Payload](url))
          within <- ZIO.withClock(at(stored.plusSeconds(3599)))(client.getResult[Payload](url))
          after  <- ZIO.withClock(at(stored.plusSeconds(3601)))(client.getResult[Payload](url))
          calls  <- netCalls.get
        } yield assertTrue(
          within.isInstanceOf[FetchResult.Fresh[?]],
          after.isInstanceOf[FetchResult.Revalidated[?]],
          calls == 2
        )
      }
    },
    test("a 304 between 5xx failures ends the server-error streak") {
      val cached       = URL.decode("http://test.example.com/api/cacheable/answers-304").toOption.get
      def down(i: Int) = URL.decode(s"http://test.example.com/api/down-$i").toOption.get
      ZIO.scoped {
        for {
          cachedCalls <- Ref.make(0)
          (client, _, _) <- makeClient { request =>
            if (request.url.encode != cached.encode) { ZIO.succeed(Response(status = Status.InternalServerError)) }
            else {
              cachedCalls.getAndUpdate(_ + 1).map { n =>
                if (n == 0) cacheable200(jsonBody, maxAge = Some(0)) else Response(status = Status.NotModified)
              }
            }
          }
          _       <- client.getResult[Payload](cached)
          before  <- ZIO.foreach((1 to 4).toList)(i => client.getResult[Payload](down(i)).exit)
          revalid <- client.getResult[Payload](cached)
          after   <- ZIO.foreach((5 to 8).toList)(i => client.getResult[Payload](down(i)).exit)
        } yield assertTrue(
          revalid.isInstanceOf[FetchResult.Revalidated[?]],
          !(before ++ after).exists(isOutage)
        )
      }
    },
    test("stale entry with 304 response returns Revalidated and touches fetched_at") {
      val url = URL.decode("http://test.example.com/api/cacheable/revalidated").toOption.get
      ZIO.scoped {
        for {
          callCount <- Ref.make(0)
          (client, _, stats) <- makeClient { _ =>
            callCount.getAndUpdate(_ + 1).map { n =>
              if (n == 0) cacheable200(jsonBody, maxAge = Some(0)) // immediately stale on read
              else Response(status = Status.NotModified)
            }
          }
          _      <- client.getResult[Payload](url)
          before <- ApiResponseCache.lookupMeta(url.encode)
          _      <- ZIO.sleep(20.millis) // ensure touched fetched_at differs
          result <- client.getResult[Payload](url)
          value  <- result.getValue
          after  <- ApiResponseCache.lookupMeta(url.encode)
          s      <- stats.get
        } yield assertTrue(
          result.isInstanceOf[FetchResult.Revalidated[?]],
          value.value == "ok",
          before.exists(b => after.exists(_.fetchedAt.isAfter(b.fetchedAt))),
          s.cacheRevalidations == 1L,
          s.cacheHits == 0L,
          // 304 responses are attributed to the current permit tier in attemptsByTier, same as any other request —
          // the tier counter increments inside rawGet before the network call, so the 304 branch inherits it.
          s.attemptsByTier.values.sum == 2L // one populate attempt + one revalidation attempt
        )
      }
    },
    test("stale entry with 200 identical body returns IdenticalBody") {
      val url = URL.decode("http://test.example.com/api/cacheable/identical").toOption.get
      ZIO.scoped {
        for {
          // Always return the same body with a zero max-age so the cache row is always stale
          (client, _, stats) <- makeClient(_ => ZIO.succeed(cacheable200(jsonBody, maxAge = Some(0))))
          _                  <- client.getResult[Payload](url) // populate cache
          result             <- client.getResult[Payload](url) // server returns identical body
          value              <- result.getValue
          s                  <- stats.get
        } yield assertTrue(
          result.isInstanceOf[FetchResult.IdenticalBody[?]],
          value.value == "ok",
          s.requests == 2L,    // both calls hit the network
          s.cacheMisses == 1L, // first call
          s.cacheHits == 1L    // second call — IdenticalBody increments cacheHits
        )
      }
    },
    test("stale entry with 200 different body returns Changed and replaces the cache row") {
      val url   = URL.decode("http://test.example.com/api/cacheable/changed-on-revalidate").toOption.get
      val body1 = """{"value":"first"}"""
      val body2 = """{"value":"second"}"""
      ZIO.scoped {
        for {
          callCount <- Ref.make(0)
          (client, _, stats) <- makeClient { _ =>
            callCount.getAndUpdate(_ + 1).map { n =>
              if (n == 0) cacheable200(body1, maxAge = Some(0), etag = Some("v1"))
              else cacheable200(body2, maxAge = Some(0), etag = Some("v2"))
            }
          }
          _            <- client.getResult[Payload](url)
          firstBodyId  <- ApiResponseCache.lookupMeta(url.encode).map(_.get.bodyId)
          result       <- client.getResult[Payload](url)
          value        <- result.getValue
          secondBodyId <- ApiResponseCache.lookupMeta(url.encode).map(_.get.bodyId)
          s            <- stats.get
        } yield assertTrue(
          result.isInstanceOf[FetchResult.Changed[?]],
          value.value == "second",
          firstBodyId != secondBodyId,
          s.cacheMisses == 2L
        )
      }
    },
    test("Cache-Control: no-store response is not cached") {
      val url = URL.decode("http://test.example.com/api/cacheable/no-store").toOption.get
      ZIO.scoped {
        for {
          (client, _, _) <- makeClient(_ => ZIO.succeed(cacheable200(jsonBody, noStore = true)))
          result         <- client.getResult[Payload](url)
          _              <- result.getValue
          meta           <- ApiResponseCache.lookupMeta(url.encode)
        } yield assertTrue(
          result.isInstanceOf[FetchResult.Changed[?]],
          meta.isEmpty
        )
      }
    },
    test("response without Cache-Control is never fresh (always revalidates or misses)") {
      val url = URL.decode("http://test.example.com/api/cacheable/no-cache-control").toOption.get
      ZIO.scoped {
        for {
          netCalls <- Ref.make(0)
          (client, _, _) <- makeClient { _ =>
            netCalls.update(_ + 1).as(cacheable200(jsonBody, maxAge = None, etag = Some("only-etag")))
          }
          _      <- client.getResult[Payload](url) // populates cache without max-age
          result <- client.getResult[Payload](url) // should NOT be Fresh — server returned 200 with same body
          _      <- result.getValue
          calls  <- netCalls.get
        } yield assertTrue(
          // Without max-age the entry is never fresh; second call hits the network. With the same body returned,
          // ApiResponseBody dedupes by SHA-256 and we get IdenticalBody.
          result.isInstanceOf[FetchResult.IdenticalBody[?]],
          calls == 2
        )
      }
    },
    test("Cache-Control: no-cache strips max-age so entries are always revalidated") {
      val url = URL.decode("http://test.example.com/api/cacheable/no-cache").toOption.get
      ZIO.scoped {
        for {
          netCalls <- Ref.make(0)
          (client, _, _) <- makeClient { _ =>
            // Server sends no-cache alongside an hour-long max-age. Per RFC 7234 §5.2.2.2, the no-cache directive
            // wins: we must revalidate before reuse regardless of the max-age value.
            netCalls.update(_ + 1).as(cacheable200(jsonBody, maxAge = Some(3600), noCache = true))
          }
          _      <- client.getResult[Payload](url) // populates cache
          meta   <- ApiResponseCache.lookupMeta(url.encode)
          result <- client.getResult[Payload](url) // must hit the network despite max-age=3600
          _      <- result.getValue
          calls  <- netCalls.get
        } yield assertTrue(
          meta.exists(_.maxAgeSeconds.isEmpty), // no-cache stripped the max-age at persist time
          !result.isInstanceOf[FetchResult.Fresh[?]],
          calls == 2
        )
      }
    },
    test("conditional request attaches If-None-Match in wire format (quotes preserved)") {
      val url = URL.decode("http://test.example.com/api/cacheable/if-none-match").toOption.get
      ZIO.scoped {
        for {
          lastHeaders <- Ref.make(Headers.empty)
          (client, _, _) <- makeClient { req =>
            lastHeaders.set(req.headers).as(cacheable200(jsonBody, maxAge = Some(0), etag = Some("abc")))
          }
          _  <- client.getResult[Payload](url) // populate cache with etag
          _  <- client.getResult[Payload](url) // second call sends If-None-Match
          hs <- lastHeaders.get
          inm = hs.rawHeader("If-None-Match")
        } yield assertTrue(
          // Chess.com expects quoted etag on the wire (RFC 7232). Bare "abc" would be rejected.
          inm.contains("\"abc\"")
        )
      }
    },
    test("Fresh whose body was pruned mid-flight falls through to a network refetch") {
      // Simulates a retention race: a caller receives FetchResult.Fresh, holds the lazy load, and between
      // `lookupMeta` and `getValue` the body row gets deleted (e.g. by ApiResponseCache.deleteBefore on another
      // app's startup). loadAndDecode should treat the missing body as a cache miss and fetch fresh data.
      // Use a body that's unique to this test so the orphan sweep can actually remove it —
      // the shared jsonBody is referenced by cache rows from sibling tests and would be preserved.
      val url        = URL.decode("http://test.example.com/api/cacheable/race-delete").toOption.get
      val uniqueBody = """{"value":"race-delete-unique"}"""
      ZIO.scoped {
        for {
          netCalls <- Ref.make(0)
          (client, _, _) <- makeClient { _ =>
            netCalls.update(_ + 1).as(cacheable200(uniqueBody, maxAge = Some(3600)))
          }
          _     <- client.getResult[Payload](url) // populates cache (network call #1)
          fresh <- client.getResult[Payload](url) // Fresh hit; body not loaded yet
          // Simulate the race: cascade-delete the cache row and its body row.
          _     <- ApiResponseCache.invalidate(url.encode)
          _     <- ApiResponseBody.deleteRowsAndSweepOrphans(ZIO.succeed(0))
          value <- fresh.getValue // must recover via recursive get[T] (network #2)
          calls <- netCalls.get
        } yield assertTrue(
          fresh.isInstanceOf[FetchResult.Fresh[?]],
          value.value == "race-delete-unique",
          calls == 2
        )
      }
    },
    test("Chess.com-format Last-Modified is parsed to an Instant and stored") {
      val url             = URL.decode("http://test.example.com/api/cacheable/lm-chess-com").toOption.get
      val chessComFormat  = "Thursday, 16-Apr-2026 23:13:22 GMT+0000"
      val expectedInstant = Instant.parse("2026-04-16T23:13:22Z")
      ZIO.scoped {
        for {
          (client, _, _) <- makeClient { _ =>
            ZIO.succeed(
              cacheable200(jsonBody, lastModified = Some(chessComFormat))
            )
          }
          _    <- client.getResult[Payload](url)
          meta <- ApiResponseCache.lookupMeta(url.encode)
        } yield assertTrue(meta.exists(_.lastModified.contains(expectedInstant)))
      }
    },
    test("conditional request sends If-Modified-Since in IMF-fixdate form regardless of received format") {
      val url            = URL.decode("http://test.example.com/api/cacheable/if-modified-since").toOption.get
      val chessComFormat = "Thursday, 16-Apr-2026 23:13:22 GMT+0000"
      ZIO.scoped {
        for {
          lastHeaders <- Ref.make(Headers.empty)
          (client, _, _) <- makeClient { req =>
            lastHeaders.set(req.headers).as(
              cacheable200(jsonBody, maxAge = Some(0), etag = Some("abc"), lastModified = Some(chessComFormat))
            )
          }
          _  <- client.getResult[Payload](url)
          _  <- client.getResult[Payload](url)
          hs <- lastHeaders.get
          ims = hs.rawHeader("If-Modified-Since")
        } yield assertTrue(
          ims.contains("Thu, 16 Apr 2026 23:13:22 GMT")
        )
      }
    },
    test("response without Last-Modified leaves column NULL and omits If-Modified-Since on revalidation") {
      val url = URL.decode("http://test.example.com/api/cacheable/lm-absent").toOption.get
      ZIO.scoped {
        for {
          lastHeaders <- Ref.make(Headers.empty)
          (client, _, _) <- makeClient { req =>
            lastHeaders.set(req.headers).as(cacheable200(jsonBody, maxAge = Some(0), etag = Some("abc")))
          }
          _    <- client.getResult[Payload](url)
          _    <- client.getResult[Payload](url)
          meta <- ApiResponseCache.lookupMeta(url.encode)
          hs   <- lastHeaders.get
          ims = hs.rawHeader("If-Modified-Since")
        } yield assertTrue(
          meta.exists(_.lastModified.isEmpty),
          ims.isEmpty
        )
      }
    },
    test("304 with Cache-Control: max-age=3600 overwrites the stored max_age_seconds") {
      val url = URL.decode("http://test.example.com/api/cacheable/304-max-age-bump").toOption.get
      ZIO.scoped {
        for {
          callCount <- Ref.make(0)
          (client, _, _) <- makeClient { _ =>
            callCount.getAndUpdate(_ + 1).map { n =>
              if (n == 0) cacheable200(jsonBody, maxAge = Some(0), etag = Some("abc"))
              else notModified304(maxAge = Some(3600), etag = Some("abc"))
            }
          }
          _    <- client.getResult[Payload](url)
          _    <- client.getResult[Payload](url)
          meta <- ApiResponseCache.lookupMeta(url.encode)
        } yield assertTrue(meta.exists(_.maxAgeSeconds.contains(3600L)))
      }
    },
    test("304 with Cache-Control: no-cache clears the stored max_age_seconds") {
      val url = URL.decode("http://test.example.com/api/cacheable/304-no-cache").toOption.get
      ZIO.scoped {
        for {
          callCount <- Ref.make(0)
          (client, _, _) <- makeClient { _ =>
            callCount.getAndUpdate(_ + 1).map { n =>
              if (n == 0) cacheable200(jsonBody, maxAge = Some(0), etag = Some("abc"))
              else notModified304(maxAge = Some(3600), etag = Some("abc"), noCache = true)
            }
          }
          _    <- client.getResult[Payload](url)
          _    <- client.getResult[Payload](url)
          meta <- ApiResponseCache.lookupMeta(url.encode)
        } yield assertTrue(meta.exists(_.maxAgeSeconds.isEmpty))
      }
    },
    test("304 with no refresh headers preserves stored metadata, only touches fetched_at") {
      val url             = URL.decode("http://test.example.com/api/cacheable/304-no-refresh").toOption.get
      val chessComFormat  = "Thursday, 16-Apr-2026 23:13:22 GMT+0000"
      val expectedInstant = Instant.parse("2026-04-16T23:13:22Z")
      ZIO.scoped {
        for {
          callCount <- Ref.make(0)
          (client, _, _) <- makeClient { _ =>
            callCount.getAndUpdate(_ + 1).map { n =>
              if (n == 0)
                cacheable200(jsonBody, maxAge = Some(0), etag = Some("abc"), lastModified = Some(chessComFormat))
              else Response(status = Status.NotModified)
            }
          }
          _      <- client.getResult[Payload](url)
          before <- ApiResponseCache.lookupMeta(url.encode)
          _      <- ZIO.sleep(20.millis) // ensure touched fetched_at differs measurably
          _      <- client.getResult[Payload](url)
          after  <- ApiResponseCache.lookupMeta(url.encode)
        } yield assertTrue(
          before.isDefined,
          after.isDefined,
          after.get.fetchedAt.isAfter(before.get.fetchedAt),
          after.get.etag == before.get.etag,
          after.get.lastModified.contains(expectedInstant),
          after.get.maxAgeSeconds == before.get.maxAgeSeconds,
          after.get.contentType == before.get.contentType
        )
      }
    },
    test("getUncached on a 200 response leaves api_response_cache untouched") {
      val url = URL.decode("http://test.example.com/api/cacheable/uncached-no-write").toOption.get
      ZIO.scoped {
        for {
          (client, _, stats) <- makeClient(_ => ZIO.succeed(cacheable200(jsonBody)))
          value              <- client.getUncached[Payload](url)
          meta               <- ApiResponseCache.lookupMeta(url.encode)
          s                  <- stats.get
        } yield assertTrue(
          value.value == "ok",
          meta.isEmpty,       // no cache row written
          s.requests == 1L,   // network call still tracked
          s.cacheMisses == 1L // still counted as a miss for the body-download stat
        )
      }
    },
    test("getUncached returns Fresh from a pre-existing cache row without a network call") {
      // A previously-cached entry from another caller must still be served. The opt-out only suppresses *writes*;
      // reads remain free.
      val url = URL.decode("http://test.example.com/api/cacheable/uncached-fresh-read").toOption.get
      ZIO.scoped {
        for {
          netCalls <- Ref.make(0)
          (client, _, _) <- makeClient { _ =>
            netCalls.update(_ + 1).as(cacheable200(jsonBody, maxAge = Some(3600)))
          }
          _     <- client.getResult[Payload](url)   // populate
          value <- client.getUncached[Payload](url) // should serve from Fresh cache
          calls <- netCalls.get
        } yield assertTrue(
          value.value == "ok",
          calls == 1 // only the populate call hit the network
        )
      }
    },
    test("getUncached on a 304 path does not bump fetched_at but still counts as revalidation") {
      val url = URL.decode("http://test.example.com/api/cacheable/uncached-304-no-touch").toOption.get
      ZIO.scoped {
        for {
          callCount <- Ref.make(0)
          (client, _, stats) <- makeClient { _ =>
            callCount.getAndUpdate(_ + 1).map { n =>
              if (n == 0) cacheable200(jsonBody, maxAge = Some(0)) // immediately stale on read
              else Response(status = Status.NotModified)
            }
          }
          _      <- client.getResult[Payload](url)   // populate
          before <- ApiResponseCache.lookupMeta(url.encode)
          _      <- ZIO.sleep(20.millis)             // would surface a touch if it happened
          value  <- client.getUncached[Payload](url) // 304 path, must NOT touch
          after  <- ApiResponseCache.lookupMeta(url.encode)
          s      <- stats.get
        } yield assertTrue(
          value.value == "ok",
          before.exists(b => after.exists(_.fetchedAt == b.fetchedAt)),
          // 304 transport event is still recorded — stat is Chess.com API load attribution, not DB-write success.
          s.cacheRevalidations == 1L
        )
      }
    },
    test("getUncached recovers from a corrupt cached body without repopulating the cache") {
      // Exercises loadAndDecode's catchSome path under cacheWrites=false: a Fresh hit whose body fails to decode
      // must trigger a refetch that DOES NOT write a new cache row. If `cacheWrites` plumbing through loadAndDecode
      // is broken, the recovery refetch would silently re-cache via the recursive `getResultImpl` call.
      val url         = URL.decode("http://test.example.com/api/cacheable/uncached-schema-drift").toOption.get
      val refetchBody = """{"value":"uncached-recovered"}"""
      ZIO.scoped {
        for {
          netCalls <- Ref.make(0)
          (client, _, _) <- makeClient { _ =>
            netCalls.update(_ + 1).as(cacheable200(refetchBody, maxAge = Some(3600)))
          }
          _      <- client.getResult[Payload](url) // populate (network #1)
          before <- ApiResponseCache.lookupMeta(url.encode)
          bodyId = before.get.bodyId
          // Corrupt the cached body so loadAndDecode's decode fails on the next read.
          hash <- connectZIO(
            sql"SELECT body_hash FROM api_response_body WHERE body_id = ${ApiResponseBodyId.unwrap(bodyId)}".query[
              String
            ].run().head
          )
          _     <- ZIO.serviceWithZIO[BodyStore](_.put(hash, """{"oops":true}""".getBytes(StandardCharsets.UTF_8)))
          value <- client.getUncached[Payload](url) // Fresh hit → decode fails → refetch (network #2)
          calls <- netCalls.get
          meta  <- ApiResponseCache.lookupMeta(url.encode)
        } yield assertTrue(
          value.value == "uncached-recovered",
          calls == 2,
          // Refetch under cacheWrites=false invalidated the row and did NOT repopulate it.
          meta.isEmpty
        )
      }
    },
    test("getUncached whose stored object is gone (NotStored) drops the cache row") {
      // #215's other half. `Unavailable` keeps the cache row (TestBodyStoreOutage) because it is still accurate;
      // `NotStored` means it points at nothing, so it must be dropped. Under cacheWrites=true the recovery refetch's
      // upsert rewrites the row either way, so `getUncached` is the only shape that can observe the invalidate —
      // without it, collapsing the two arms passes the whole suite.
      //
      // Deleting the object while leaving both the pointer row and the cache row is also the one production shape
      // that yields `NotStored`: the FK is ON DELETE RESTRICT, so in-app pruning can never strand a referenced row.
      // It takes something outside the pointer table: the object sweep racing a fetch, or someone clearing the store.
      val url         = URL.decode("http://test.example.com/api/cacheable/uncached-body-missing").toOption.get
      val refetchBody = """{"value":"body-missing"}""" // unique, so its hash isn't shared with a sibling's row
      ZIO.scoped {
        for {
          netCalls <- Ref.make(0)
          (client, _, _) <- makeClient { _ =>
            netCalls.update(_ + 1).as(cacheable200(refetchBody, maxAge = Some(3600)))
          }
          _      <- client.getResult[Payload](url) // populate (network #1)
          before <- ApiResponseCache.lookupMeta(url.encode)
          bodyId = before.get.bodyId
          hash <- connectZIO(
            sql"SELECT body_hash FROM api_response_body WHERE body_id = ${ApiResponseBodyId.unwrap(bodyId)}".query[
              String
            ].run().head
          )
          _     <- ZIO.serviceWithZIO[BodyStore](_.delete(hash))
          value <- client.getUncached[Payload](url) // Fresh hit → NotStored → invalidate + refetch (network #2)
          calls <- netCalls.get
          meta  <- ApiResponseCache.lookupMeta(url.encode)
        } yield assertTrue(
          value.value == "body-missing",
          calls == 2,
          meta.isEmpty
        )
      }
    },
    test("a cached body found missing is uploaded again, so other URLs sharing it read it from the cache") {
      // #664: a body a pointer row names is not uploaded again, so once its object has gone, only the refetch that
      // found it missing can put it back. Without that, the second URL's read would find it missing too, and refetch.
      val first  = URL.decode("http://test.example.com/api/cacheable/shared-missing-1").toOption.get
      val second = URL.decode("http://test.example.com/api/cacheable/shared-missing-2").toOption.get
      val shared = """{"value":"shared-missing"}"""
      ZIO.scoped {
        for {
          netCalls <- Ref.make(0)
          (client, _, _) <- makeClient { _ =>
            netCalls.update(_ + 1).as(cacheable200(shared, maxAge = Some(3600)))
          }
          _      <- client.getResult[Payload](first)  // network #1, uploads the body
          _      <- client.getResult[Payload](second) // network #2, the body is already stored
          meta   <- ApiResponseCache.lookupMeta(first.encode)
          hash   <- ApiResponseBody.hashById(meta.get.bodyId).someOrFail(new IllegalStateException("no pointer"))
          _      <- ZIO.serviceWithZIO[BodyStore](_.delete(hash))
          viaOne <- client.get[Payload](first)        // Fresh → NotStored → refetch (network #3), uploading it again
          viaTwo <- client.get[Payload](second)       // Fresh → Found: no network call
          calls  <- netCalls.get
        } yield assertTrue(viaOne.value == "shared-missing", viaTwo.value == "shared-missing", calls == 3)
      }
    },
    test("a 200 whose body is already stored uploads nothing") {
      // TestApiResponseCacheSql pins the skip itself; this pins that an ordinary fetch asks for it.
      val first  = URL.decode("http://test.example.com/api/cacheable/shared-upload-1").toOption.get
      val second = URL.decode("http://test.example.com/api/cacheable/shared-upload-2").toOption.get
      ZIO.scoped {
        for {
          counting <- ZIO.serviceWithZIO[BodyStore](FaultyBodyStore.make)
          (client, _, _) <- makeClient(_ => ZIO.succeed(cacheable200("""{"value":"shared-upload"}""")))
            .provideSomeLayer[Scope & PostgresClient](ZLayer.succeed[BodyStore](counting))
          _       <- client.getResult[Payload](first)
          _       <- client.getResult[Payload](second)
          uploads <- counting.uploads
        } yield assertTrue(uploads == 1)
      }
    },
    test("getOptional yields None when the refetch behind a pruned body finds the resource gone") {
      // The Missing arm of `optional` cannot cover this: the cache hit takes the present arm, and absence only
      // appears inside `getValue`'s recovery refetch. Without the catchSome there, getOptional fails instead of
      // answering None, which is the one contract it has (#234).
      val url  = URL.decode("http://test.example.com/api/cacheable/optional-gone-on-refetch").toOption.get
      val body = """{"value":"gone-later"}"""
      ZIO.scoped {
        for {
          netCalls <- Ref.make(0)
          (client, _, _) <- makeClient { _ =>
            netCalls.updateAndGet(_ + 1).map { n =>
              if (n == 1) { cacheable200(body, maxAge = Some(3600)) }
              else { Response.json(reportedNotFoundBody).status(Status.NotFound) }
            }
          }
          _      <- client.getResult[Payload](url) // populate (network #1)
          before <- ApiResponseCache.lookupMeta(url.encode)
          bodyId = before.get.bodyId
          hash <- connectZIO(
            sql"SELECT body_hash FROM api_response_body WHERE body_id = ${ApiResponseBodyId.unwrap(bodyId)}".query[
              String
            ].run().head
          )
          _      <- ZIO.serviceWithZIO[BodyStore](_.delete(hash))
          result <- client.getOptional[Payload](url) // Fresh hit → body gone → refetch #2 → reported 404
          calls  <- netCalls.get
        } yield assertTrue(result.isEmpty, calls == 2)
      }
    },
    test("loadAndDecode bounds recovery to one refetch — persistently bad JSON propagates without looping") {
      // Regression guard for an unbounded retry loop: previously `catchSome` was scoped to the whole chain so a
      // refetch whose body ALSO failed to decode would trigger another refetch, ad infinitum. Now `catchSome` only
      // wraps the cached-body decode; the refetch's own decode failure must propagate as JsonDecodingException
      // after exactly one refetch attempt (network call #2).
      val url = URL.decode("http://test.example.com/api/cacheable/bounded-recovery").toOption.get
      ZIO.scoped {
        for {
          netCalls <- Ref.make(0)
          (client, _, _) <- makeClient { _ =>
            netCalls.updateAndGet(_ + 1).map { n =>
              if (n == 1) cacheable200("""{"value":"valid"}""", maxAge = Some(3600))
              else cacheable200("""{"oops":true}""", maxAge = Some(3600)) // refetch returns un-decodable JSON
            }
          }
          _    <- client.getResult[Payload](url) // populate (network #1)
          meta <- ApiResponseCache.lookupMeta(url.encode)
          bodyId = meta.get.bodyId
          // Corrupt cached body so the next read triggers loadAndDecode → catchSome → refetch.
          hash <- connectZIO(
            sql"SELECT body_hash FROM api_response_body WHERE body_id = ${ApiResponseBodyId.unwrap(bodyId)}".query[
              String
            ].run().head
          )
          _ <- ZIO.serviceWithZIO[BodyStore](_.put(hash, """{"oops":true}""".getBytes(StandardCharsets.UTF_8)))
          // `get` forces full decode. Refetch returns bad JSON too; without the bounded-catchSome fix this would
          // loop forever and hit the suite-level timeout. With the fix, fails after exactly one refetch.
          err   <- client.get[Payload](url).flip
          calls <- netCalls.get
        } yield assertTrue(
          err.isInstanceOf[JsonDecodingException],
          calls == 2 // populate + one refetch attempt; no further retries
        )
      }
    },
    test("cached body that no longer parses (schema drift) triggers invalidate + refetch") {
      val url         = URL.decode("http://test.example.com/api/cacheable/schema-drift").toOption.get
      val beforeBody  = """{"value":"schema-drift-before"}"""
      val refetchBody = """{"value":"schema-drift-after"}"""
      ZIO.scoped {
        for {
          netCalls <- Ref.make(0)
          stage    <- Ref.make(0)
          (client, _, _) <- makeClient { _ =>
            stage.getAndUpdate(_ + 1).flatMap { s =>
              netCalls.update(_ + 1).as(
                // First call populates the cache with the original body; after the UPDATE-in-place below corrupts
                // that row, the recovery refetch should see a new body and replace the cache row.
                if (s == 0) cacheable200(beforeBody, maxAge = Some(3600))
                else cacheable200(refetchBody, maxAge = Some(3600))
              )
            }
          }
          _     <- client.getResult[Payload](url)
          fresh <- client.getResult[Payload](url) // Fresh hit; body not loaded yet
          bodyId = fresh.asInstanceOf[FetchResult.Fresh[Payload]].bodyId
          // Corrupt the cached body so the next decode throws JsonDecodingException. Unique body content means
          // this UPDATE only affects the row we created for this URL — no other test shares it.
          hash <- connectZIO(
            sql"SELECT body_hash FROM api_response_body WHERE body_id = ${ApiResponseBodyId.unwrap(bodyId)}".query[
              String
            ].run().head
          )
          _     <- ZIO.serviceWithZIO[BodyStore](_.put(hash, """{"oops":true}""".getBytes(StandardCharsets.UTF_8)))
          value <- fresh.getValue // decode fails → invalidate + refetch from network
          calls <- netCalls.get
          meta  <- ApiResponseCache.lookupMeta(url.encode)
        } yield assertTrue(
          value.value == "schema-drift-after",
          calls == 2,    // first populate + recovery refetch
          meta.isDefined // refetch re-populated the cache
        )
      }
    },
    test("a body that fails to decode is recorded in api_fetch_failure with that body and the decoder's reason alone") {
      val url     = URL.decode("http://test.example.com/api/cacheable/undecodable-recorded").toOption.get
      val badBody = """{"oops":"undecodable-recorded"}"""
      ZIO.scoped {
        for {
          (client, _, _) <- makeClient(_ => ZIO.succeed(cacheable200(badBody)))
          err            <- client.getUncached[Payload](url).flip
          rows           <- ApiFetchFailure.selectRecent(Instant.EPOCH)
        } yield assertTrue(
          err.isInstanceOf[JsonDecodingException],
          rows.filter(_.url == url.encode).map(r => (r.errorType, r.errorMessage, r.responseBody)) ==
            List(("JsonDecodingException", Some(".value(missing)"), Some(badBody)))
        )
      }
    },
    test("an identical body that no longer decodes is recorded in api_fetch_failure with that body") {
      // The cached body decoded fine as `Payload`; `StrictPayload` stands in for a decoder that has since tightened.
      val url  = URL.decode("http://test.example.com/api/cacheable/identical-undecodable-recorded").toOption.get
      val body = """{"value":"identical-undecodable-recorded"}"""
      ZIO.scoped {
        for {
          (client, _, _) <- makeClient(_ => ZIO.succeed(cacheable200(body, maxAge = Some(0))))
          _              <- client.get[Payload](url)
          result         <- client.getResult[StrictPayload](url)
          err            <- result.getValue.flip
          rows           <- ApiFetchFailure.selectRecent(Instant.EPOCH)
        } yield assertTrue(
          result.isInstanceOf[FetchResult.IdenticalBody[?]],
          err.isInstanceOf[JsonDecodingException],
          rows.filter(_.url == url.encode).map(r => (r.errorType, r.errorMessage, r.responseBody)) ==
            List(("JsonDecodingException", Some(".extra(missing)"), Some(body)))
        )
      }
    }
  )

  private val loggedErrors = ZTestLogger.logOutput.map(_.filter(_.logLevel == LogLevel.Error).map(_.message()))

  private def suiteUnreadableResponseLog = suite("a response we can't read reaches the log at error level")(
    test("a body that fails to decode logs one error naming the URL and the field") {
      val url = URL.decode("http://test.example.com/api/cacheable/unreadable-logged").toOption.get
      ZIO.scoped {
        for {
          (client, _, _) <- makeClient(_ => ZIO.succeed(cacheable200("""{"oops":"unreadable-logged"}""")))
          _              <- client.get[Payload](url).either
          errors         <- loggedErrors
        } yield assertTrue(
          errors.size == 1,
          errors.exists(_.startsWith(s"Chess.com sent a response we can't read: ${url.encode}: .value(missing). "))
        )
      }
    },
    test("an identical body that no longer decodes logs one error naming the URL and the field") {
      val url  = URL.decode("http://test.example.com/api/cacheable/identical-unreadable-logged").toOption.get
      val body = """{"value":"identical-unreadable-logged"}"""
      ZIO.scoped {
        for {
          (client, _, _) <- makeClient(_ => ZIO.succeed(cacheable200(body, maxAge = Some(0))))
          _              <- client.get[Payload](url)
          result         <- client.getResult[StrictPayload](url)
          _              <- result.getValue.either
          errors         <- loggedErrors
        } yield assertTrue(
          result.isInstanceOf[FetchResult.IdenticalBody[?]],
          errors.size == 1,
          errors.exists(_.startsWith(s"Chess.com sent a response we can't read: ${url.encode}: .extra(missing). "))
        )
      }
    },
    test("a cached body that no longer decodes but refetches cleanly logs no error") {
      val url = URL.decode("http://test.example.com/api/cacheable/unreadable-then-clean").toOption.get
      ZIO.scoped {
        for {
          netCalls <- Ref.make(0)
          (client, _, _) <- makeClient { _ =>
            netCalls.getAndUpdate(_ + 1).map { n =>
              val extra = if (n == 0) { "" }
              else { ""","extra":1""" }
              cacheable200(s"""{"value":"unreadable-then-clean"$extra}""", maxAge = Some(3600))
            }
          }
          _      <- client.get[Payload](url)
          value  <- client.get[StrictPayload](url)
          calls  <- netCalls.get
          errors <- loggedErrors
        } yield assertTrue(value.extra == 1, calls == 2, errors.isEmpty)
      }
    },
    test("a reported 404 logs no error") {
      val url = URL.decode("http://test.example.com/api/cacheable/reported-missing-not-logged").toOption.get
      ZIO.scoped {
        for {
          (client, _, _) <- makeClient { _ =>
            ZIO.succeed(Response.json(reportedNotFoundBody).status(Status.NotFound))
          }
          result <- client.getResult[Payload](url)
          errors <- loggedErrors
        } yield assertTrue(result.isInstanceOf[FetchResult.Missing], errors.isEmpty)
      }
    },
    test("a connection failure logs no error") {
      val url = URL.decode("http://test.example.com/api/cacheable/connection-failure-not-logged").toOption.get
      ZIO.scoped {
        for {
          (client, _, _) <- makeClient(_ => ZIO.fail(new UnknownHostException("test.example.com")))
          exit           <- client.get[Payload](url).exit
          errors         <- loggedErrors
        } yield assertTrue(isOutage(exit), errors.isEmpty)
      }
    }
  ).provideSomeLayer[PostgresClient & BodyStore](ZTestLogger.default)

  private final case class StrictPayload(value: String, extra: Int) derives JsonDecoder
}
