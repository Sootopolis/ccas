package ccas.utils.client

import java.time.{Instant, ZoneOffset}
import java.util.concurrent.{TimeoutException, TimeUnit}

import scala.util.control.NoStackTrace

import zio.*
import zio.config.derivation.{kebabCase, name}
import zio.config.magnolia.DeriveConfig
import zio.http.*
import zio.http.Method.GET
import zio.json.JsonDecoder

import ccas.info.BuildInfo
import ccas.utils.{HttpDate, ProgressBar, ProgressDisplay}
import ccas.utils.config.Settings
import ccas.utils.errors.safeMessage
import ccas.utils.json.JsonDecodingException
import ccas.utils.sql.PostgresClient

/** HTTP client for the Chess.com public API with adaptive rate limiting and response caching.
  *
  * Wraps a zio-http `Client` from [[HttpClientLayer]] and adds, in layers: a single-permit gate that admits requests as
  * the [[RequestPacer]] allows, which learns the pace from refusals (429s) and pauses every request on one, as on a
  * Cloudflare challenge; retries for refusals, connection errors and gateway 5xx, with non-Cloudflare 403, 404 and
  * other 5xx never retried; a [[ServerErrorStreak]] that turns 5xx across many URLs into an outage; response caching
  * via [[getResult]], which returns a [[FetchResult]] and defers body load and decode; and a daemon fiber flushing
  * cumulative `client_stats` whenever they change, with a final flush in the scope finaliser.
  *
  * Rationale: ADRs 0043 (pacing), 0007 (caching) and 0032 (server errors), in `docs/adr/`. Configured from the
  * `chess-com-client` section of [[Settings]] by [[ChessComClient.live]].
  */
final class ChessComClient(
  client: Client,
  pgClient: PostgresClient,
  bodyStore: BodyStore,
  headers: Headers,
  throttle: ChessComClient.ThrottleRefs,
  statsRef: Ref[ClientStatsAccumulator],
  progressBar: ProgressBar,
  config: ChessComClient.ThrottleConfig
) {
  import throttle.*

  /** The most requests this client has in flight. Exposed for callers that size their fiber pools relative to the gate
    * (e.g. `ApiConcurrency`).
    */
  def maxInFlight: Int = config.maxInFlight

  /** The most connections the pool this client writes through opens, when known: `ApiConcurrency` caps fan-out by it. */
  def dbPoolSizeOption: Option[Int] = pgClient.maxPoolSizeOption

  // `ZClientAspect.followRedirects` treats every 3xx as a redirect, including 304 Not Modified, and fails on the
  // missing Location header. Return the 304 response as-is so conditional-GET revalidation works; other redirect
  // failures still propagate as errors.
  private val batchedClient = client.batched @@ ZClientAspect.followRedirects(3) { (resp, message) =>
    if (resp.status == Status.NotModified) ZIO.succeed(resp)
    else ZIO.fail(Exception(s"Redirect failed: $message"))
  }

  /** One HTTP attempt. A successful one records its latency, that of the HTTP exchange alone: the rest is our own
    * storage I/O, whose slowness is not Chess.com's (#216).
    *
    * So the timed region is `batchedClient(request)` and nothing else. That single call covers the whole network read,
    * since `client.batched` materialises the response into memory before resuming.
    */
  private def rawGet[T](
    url: URL,
    conditional: Option[ApiResponseCache],
    sentAt: Long,
    cacheWrites: ChessComClient.CacheWrites
  )(using jsonDecoder: JsonDecoder[T]): Task[FetchResult[T]] = {
    val request = buildRequest(url, conditional)
    (for {
      _ <- statsRef.update(_.incAttempts)
      (exchange, response) <- batchedClient(request).tapError { e =>
        ZIO.whenDiscard(ConnectionError.isConnectionError(e))(statsRef.update(_.incConnectionErrors))
      }.timed
      result <- handleResponse[T](url, conditional, response, sentAt, cacheWrites)
      _      <- statsRef.update(_.recordLatency(exchange.toMillis))
    } yield result).tapError {
      case refused: ChessComClient.Refused => recordFetchFailure(url, refused.error)
      case error                           => recordFetchFailure(url, error)
    }
  }

  /** Record the forensic row for a fetch that yielded no value. Also called for a [[FetchResult.Missing]], which is
    * not an error and so never reaches a `tapError`: this table is the only place an absence is written down (ADR
    * 0019). A response we can't read also logs an error: Chess.com may have sent something new, and a best-effort
    * caller would otherwise hide that.
    */
  private def recordFetchFailure(url: URL, error: Throwable): UIO[Unit] = {
    val (errorType, msg, body, logIt) = error match {
      case e: HttpStatusException =>
        // A 429's page is 1.3 MB and differs every time, so a body for each filled the store (ADR 0043).
        val bodyOption = Option.when(e.statusCode != Status.TooManyRequests.code)(e.responseBody)
        (e.getClass.getSimpleName, Some(e.statusCode.toString), bodyOption, ZIO.unit)
      case e: JsonDecodingException =>
        (e.getClass.getSimpleName, Some(e.reason), e.responseBody, logUnreadable(e))
      case other => (other.getClass.getSimpleName, Option(other.getMessage), None, ZIO.unit)
    }
    logIt *> Clock.instant
      .flatMap(failedAt => ApiFetchFailure.insert(ApiFetchFailure(failedAt, url.encode, errorType, msg, body)))
      .provideEnvironment(ZEnvironment(pgClient, bodyStore))
      .tapError(dbErr => ZIO.logWarning(s"Failed to record api_fetch_failure for ${url.encode}: ${dbErr.safeMessage}"))
      .ignore
  }

  private def logUnreadable(error: JsonDecodingException): UIO[Unit] =
    ZIO.logError(
      s"Chess.com sent a response we can't read: ${error.url.encode}: ${error.reason}. A one-off may be a maintenance " +
        "page; otherwise it has probably added a value or changed a field, and the decoder needs updating. The " +
        "failure is recorded in api_fetch_failure."
    )

  /** Build the outgoing request, attaching `If-None-Match` and `If-Modified-Since` when a prior cache entry exists.
    *
    * `If-None-Match` goes through `Header.Custom` with the raw wire-format etag, quotes included, because
    * `Header.ETag.parse` strips the delimiters and the origin then never matches. Both validators are sent for
    * correctness even though Chess.com honours only the etag. Why, and the `Last-Modified` parsing quirk:
    * `docs/adr/0007-response-caching-in-postgres.md`.
    */
  private def buildRequest(url: URL, conditional: Option[ApiResponseCache]): Request = {
    val base = Request(method = GET, url = url).addHeaders(headers)
    conditional match {
      case None => base
      case Some(meta) =>
        val withEtag = meta.etag.fold(base)(et => base.addHeader(Header.Custom("If-None-Match", et)))
        meta.lastModified.fold(withEtag) { lm =>
          withEtag.addHeader(Header.IfModifiedSince(lm.atZone(ZoneOffset.UTC)))
        }
    }
  }

  /** Dispatch on response status. 304 is handled before the generic error path so conditional revalidation bypasses
    * `HttpStatusException`. 2xx is routed to `handleSuccessBody` for cache upsert and decode. A refusal goes to
    * [[refuse]]; everything else is an answer, and is counted as one before its error is raised.
    */
  private def handleResponse[T](
    url: URL,
    conditional: Option[ApiResponseCache],
    response: Response,
    sentAt: Long,
    cacheWrites: ChessComClient.CacheWrites
  )(using jsonDecoder: JsonDecoder[T]): Task[FetchResult[T]] = {
    if (response.status == Status.NotModified) {
      noteAnswer(sentAt) *> serverErrorStreakRef.set(ServerErrorStreak.answered) *> (conditional match {
        case Some(meta) => handleNotModified[T](url, meta, response, cacheWrites)
        case None       => ZIO.fail(Exception(s"Unexpected 304 Not Modified for non-conditional request: $url"))
      })
    } else {
      response.body.asString.flatMap { string =>
        def classified(body: String) = HttpStatusException.classify(response.status.code, url, body)
        // A 429 or a challenge may come from in front of Chess.com, so neither shows its servers answering (#579).
        if (isCloudflareChallenge(response, string)) {
          statsRef.update(_.incCf403) *>
            refuse(classified(ApiResponseBody.CfCanonicalBody), response, sentAt)(_.challenged(_, _))
        } else if (response.status == Status.TooManyRequests) {
          statsRef.update(_.incError429) *> refuse(classified(string), response, sentAt)(_.refused(_, _))
        } else {
          val streakEffect =
            ZIO.whenDiscard(!response.status.isServerError)(serverErrorStreakRef.set(ServerErrorStreak.answered))
          val resultEffect =
            if (response.status.isSuccess) { handleSuccessBody[T](url, conditional, response, string, cacheWrites) }
            else {
              classified(string) match {
                // Chess.com answered: nothing lives here. The exchange completed, so it counts as one, and what
                // absence means is the caller's decision (#234).
                case missing: ReportedNotFound => recordFetchFailure(url, missing).as(FetchResult.Missing(missing))
                case error                     => statsRef.update(_.incErrorOther) *> ZIO.fail(error)
              }
            }
          noteAnswer(sentAt) *> streakEffect *> resultEffect
        }
      }
    }
  }

  /** Read the cache-relevant validators from a response in a single place so the 200 and 304 paths can't drift
    * apart. Notably, `Last-Modified` must go through [[HttpDate.parse]] because Chess.com's wire format is not
    * RFC 7231 HTTP-date (see [[HttpDate]]); ETag goes through the typed parser and is re-rendered so the stored
    * value is in wire format (`"..."` / `W/"..."`), matching what we echo back via `Header.Custom("If-None-Match", …)`.
    */
  private def extractValidators(response: Response): ChessComClient.ResponseValidators =
    ChessComClient.ResponseValidators(
      etag = response.header(Header.ETag).map(Header.ETag.render),
      lastModified = response.rawHeader("Last-Modified").flatMap(HttpDate.parse),
      contentType = response.header(Header.ContentType).map(_.mediaType.fullType)
    )

  // If the origin sends an ETag we couldn't parse, the next request goes out without `If-None-Match`
  // and a 200 comes back instead of a 304. Surfacing a debug log makes the regression visible.
  private def logEtagParseMiss(response: Response): UIO[Unit] = {
    val raw   = response.rawHeader("ETag")
    val typed = response.header(Header.ETag)
    ZIO.whenDiscard(raw.isDefined && typed.isEmpty) {
      ZIO.logDebug(s"ETag header present but unparseable by zio-http: ${raw.getOrElse("")}")
    }
  }

  /** 304 path: bump `fetched_at` and merge any fresh validators or cache-control value from the response.
    *
    * The `maxAgeUpdate` ADT carries the wire-level intent, and the validators merge via COALESCE inside
    * [[ApiResponseCache.touch]]: `docs/adr/0007-response-caching-in-postgres.md`.
    */
  private def handleNotModified[T](
    url: URL,
    meta: ApiResponseCache,
    response: Response,
    cacheWrites: ChessComClient.CacheWrites
  )(using jsonDecoder: JsonDecoder[T]): Task[FetchResult[T]] = {
    val directives = parseCacheDirectives(response)
    val maxAgeUpdate: ApiResponseCache.MaxAgeUpdate =
      if (response.header(Header.CacheControl).isEmpty) ApiResponseCache.MaxAgeUpdate.Preserve
      else if (directives.noCache) ApiResponseCache.MaxAgeUpdate.Clear
      else
        directives.maxAgeSeconds.fold[ApiResponseCache.MaxAgeUpdate](ApiResponseCache.MaxAgeUpdate.Clear)(
          ApiResponseCache.MaxAgeUpdate.Overwrite(_)
        )
    val validators = extractValidators(response)
    val touchEffect =
      ZIO.whenDiscard(cacheWrites.uploadOption.isDefined) {
        Clock.instant.flatMap { fetchedAt =>
          ApiResponseCache
            .touch(
              url = url.encode,
              fetchedAt = fetchedAt,
              etag = validators.etag,
              lastModified = validators.lastModified,
              maxAgeUpdate = maxAgeUpdate,
              contentType = validators.contentType
            )
            .provideEnvironment(ZEnvironment(pgClient))
            .unit
        }
      }
    // `incCacheRevalidation` fires before `touchEffect` on purpose: the stat reports Chess.com API load (a 304 was
    // received), not DB-write success. A failed `touch` shouldn't blank the load attribution. Asymmetric with
    // `handleSuccessBody`'s post-upsert bumps, which need the upsert's `body_id` for hit-vs-miss discrimination.
    for {
      _ <- logEtagParseMiss(response)
      _ <- statsRef.update(_.incCacheRevalidation)
      _ <- touchEffect
    } yield FetchResult.Revalidated(meta.bodyId, loadAndDecode[T](url, meta.bodyId, cacheWrites))
  }

  /** Success path: extract cache-control headers, upsert the response body into the cache (unless `no-store`), and
    * return `IdenticalBody` when the new body deduped to the same `body_id` as the prior cache entry, otherwise
    * `Changed` with the eagerly-decoded value. A body-store outage makes the upsert a no-op (see
    * [[ApiResponseCache.upsertWithBody]]) and the result `Changed` — the value is already in memory, so the request
    * succeeds uncached rather than failing on a non-authoritative cache.
    */
  private def handleSuccessBody[T](
    url: URL,
    conditional: Option[ApiResponseCache],
    response: Response,
    string: String,
    cacheWrites: ChessComClient.CacheWrites
  )(using jsonDecoder: JsonDecoder[T]): Task[FetchResult[T]] = {
    val directives = parseCacheDirectives(response)
    val validators = extractValidators(response)
    // RFC 7234 §5.2.2.2: `Cache-Control: no-cache` means "cache but always revalidate before reuse". We honour it
    // by dropping any `max-age` so `isFresh` never returns true — subsequent requests go out as conditional GETs
    // (validated via etag / last-modified) rather than being served locally.
    val effectiveMaxAge = if (directives.noCache) None else directives.maxAgeSeconds
    // `newBodyIdOption` is `None` in three cases: the caller opted out of cache writes, the response said `no-store`,
    // or the body store rejected the write (outage — `upsertWithBody` then persists nothing at all). All three land
    // on the `Changed` arm below and increment `cacheMisses`, never `IdenticalBody`. That is intentional: hit-vs-miss
    // discrimination requires comparing the new body's `body_id` against the prior one, which only the upsert
    // produces. Don't try to "fix" by SHA-256-ing the body to reconstruct the comparison — the stat is meant to
    // count Chess.com bytes downloaded, and an uncached caller has by definition just downloaded fresh bytes.
    val upsertEffect: Task[Option[ApiResponseBodyId]] =
      cacheWrites.uploadOption match {
        case Some(upload) if !directives.noStore =>
          Clock.instant.flatMap { fetchedAt =>
            ApiResponseCache
              .upsertWithBody(
                url = url.encode,
                body = string,
                etag = validators.etag,
                lastModified = validators.lastModified,
                maxAgeSeconds = effectiveMaxAge,
                contentType = validators.contentType,
                fetchedAt = fetchedAt,
                upload = upload
              )
              .provideEnvironment(ZEnvironment(pgClient, bodyStore))
          }
        case _ => ZIO.none
      }
    val decodeLazy =
      ZIO.fromEither(jsonDecoder.decodeJson(string)).mapError(JsonDecodingException(url, _, Some(string)))
    for {
      _               <- logEtagParseMiss(response)
      newBodyIdOption <- upsertEffect
      result <- (newBodyIdOption, conditional.map(_.bodyId)) match {
        // This decode runs after `rawGet` has returned, beyond its `tapError`, so it records its own failure row.
        case (Some(newBodyId), Some(oldBodyId)) if newBodyId == oldBodyId =>
          val recordedDecode = decodeLazy.tapError(recordFetchFailure(url, _))
          statsRef.update(_.incCacheHit).as(FetchResult.IdenticalBody(newBodyId, recordedDecode))
        case _ =>
          statsRef.update(_.incCacheMiss) *> decodeLazy.map(FetchResult.Changed(_, newBodyIdOption))
      }
    } yield result
  }

  private def parseCacheDirectives(response: Response): ChessComClient.CacheDirectives = {
    def walk(cc: Header.CacheControl, acc: ChessComClient.CacheDirectives): ChessComClient.CacheDirectives = cc match {
      case Header.CacheControl.MaxAge(n)     => acc.copy(maxAgeSeconds = Some(n.toLong))
      case Header.CacheControl.NoStore       => acc.copy(noStore = true)
      case Header.CacheControl.NoCache       => acc.copy(noCache = true)
      case Header.CacheControl.Multiple(nec) => nec.foldLeft(acc)((a, d) => walk(d, a))
      case _                                 => acc
    }
    response
      .header(Header.CacheControl)
      .fold(ChessComClient.CacheDirectives.empty)(walk(_, ChessComClient.CacheDirectives.empty))
  }

  /** Lazy body-load and decode for `Fresh` and `Revalidated` results.
    *
    * Recovery always refetches unconditionally, inherits the caller's `cacheWrites` (raised to `Rewrite` after
    * [[BodyRead.NotStored]], see [[ChessComClient.CacheWrites.afterMissingObject]]), and is bounded to one attempt —
    * `catchSome` is scoped to the cached-body decode, so a fresh-body decode failure propagates instead of looping.
    * Whether the cache row survives differs by failure: a decode failure or `NotStored` drops it,
    * [[BodyRead.Unavailable]] keeps it. Why keeping it matters: `docs/adr/0008-body-store-outside-postgres.md` (#215).
    *
    * Every path records `cacheUnserved` — see [[ClientStatsAccumulator.cacheUnserved]].
    */
  private def loadAndDecode[T](url: URL, bodyId: ApiResponseBodyId, cacheWrites: ChessComClient.CacheWrites)(using
    jsonDecoder: JsonDecoder[T]
  ): Task[T] = {
    // No `lookupMeta` round-trip on the way back in: the row was either just deleted or is deliberately being
    // preserved, and in both cases the next step is the same unconditional GET the miss arm of `getResultImpl`
    // would have dispatched.
    def refetch(writes: ChessComClient.CacheWrites) =
      statsRef.update(_.incCacheUnserved.incRequests) *>
        withRetries(gatedRawGet[T](url, conditional = None, cacheWrites = writes)).flatMap(_.getValue)
    def invalidateAndRefetch(writes: ChessComClient.CacheWrites) = ApiResponseCache
      .invalidate(url.encode)
      .provideEnvironment(ZEnvironment(pgClient))
      .ignore *> refetch(writes)
    for {
      _    <- refuseInsideTransaction(url)
      read <- ApiResponseBody.loadById(bodyId).provideEnvironment(ZEnvironment(pgClient, bodyStore))
      value <- read match {
        case BodyRead.Found(body) =>
          ZIO.fromEither(jsonDecoder.decodeJson(body))
            .mapError(JsonDecodingException(url, _, Some(body)))
            .catchSome { case _: JsonDecodingException => invalidateAndRefetch(cacheWrites) }
        // The BodyStore is content-addressed and so URL-agnostic; its own logs can only name a hash. This is the
        // nearest frame that knows which endpoint lost its cached body, so it is where the URL gets recorded.
        case BodyRead.NotStored =>
          ZIO.logDebug(s"Cached body missing for ${url.encode}; invalidating and refetching") *>
            invalidateAndRefetch(cacheWrites.afterMissingObject)
        case BodyRead.Unavailable =>
          ZIO.logDebug(
            s"Body store could not serve the cached body for ${url.encode}; refetching and keeping the cache entry"
          ) *> refetch(cacheWrites)
      }
    } yield value
  }

  /** Dies on a fiber inside `withTransaction`, where a fetch, or a cached-body load from the body store, would hold the
    * transaction's connection and locks open while it waits (#300). A defect rather than a failure, because a caller's
    * fallback (`catchAll`, `ignore`) would absorb a failure and hide the mistake.
    */
  private def refuseInsideTransaction(url: URL): UIO[Unit] =
    ZIO.whenZIODiscard(PostgresClient.insideTransaction.get) {
      ZIO.dieMessage(s"ChessComClient used inside withTransaction: ${url.encode}")
    }

  /** True if a cached entry is still within its `Cache-Control: max-age` window. Entries without a `max-age` are
    * never fresh — we always revalidate (via conditional headers, or a full fetch if no validators are available).
    */
  private def isFresh(meta: ApiResponseCache, now: Instant): Boolean =
    meta.maxAgeSeconds.exists(maxAge => now.isBefore(meta.fetchedAt.plusSeconds(maxAge)))

  /** `rawGet` once the gate lets it go, holding a slot throughout. A successful one records how long it held the slot,
    * which is longer than the latency `rawGet` records.
    */
  private def gatedRawGet[T](url: URL, conditional: Option[ApiResponseCache], cacheWrites: ChessComClient.CacheWrites)(
    using jsonDecoder: JsonDecoder[T]
  ): Task[FetchResult[T]] =
    ZIO.scoped {
      for {
        sentAt         <- atGate(awaitTurn.flatMap(takeSlot))
        (held, result) <- rawGet(url, conditional, sentAt, cacheWrites).timed
        _              <- statsRef.update(_.addActiveMs(held.toMillis))
      } yield result
    }

  /** Cache-aware entry point returning the full outcome — the answer this class exists to give, and the one every
    * `get*` method below is a fixed policy over. Checks `api_response_cache` first; on a fresh hit (within
    * `max-age`) returns a `Fresh` result without a network call. Otherwise dispatches to the gated + retried
    * `rawGet`, passing any prior cache row so `If-None-Match` / `If-Modified-Since` validators can be attached.
    * Callers that just want `T` should use `get`, or `getUncached` to suppress cache writes for one-shot
    * volatile-body endpoints.
    *
    * Error contract: a connection / DNS error that survives the connection-retry schedule (the network was
    * unreachable across all attempts, not a one-off blip), a 5xx that completes a [[ServerErrorStreak]], or a block that
    * outlasts `max-block-minutes`, dies with [[ChessComUnavailableException]], which stops the run. Other HTTP
    * failures fail with [[HttpStatusException]]. An absent resource is not a failure — it returns
    * [[FetchResult.Missing]].
    */
  def getResult[T](url: URL)(using jsonDecoder: JsonDecoder[T]): Task[FetchResult[T]] =
    getResultImpl[T](url, ChessComClient.CacheWrites.Write)

  /** Shared implementation behind `getResult` (`CacheWrites.Write`) and `getUncached` (`CacheWrites.Off`). Under
    * `Off`, a successful 200 response is decoded but never written to `api_response_cache` /
    * `api_response_body`, and a 304 does not bump `fetched_at` on any pre-existing cache row. The read path is
    * unchanged: a `Fresh` row from another caller is still served without a network call.
    */
  private def getResultImpl[T](url: URL, cacheWrites: ChessComClient.CacheWrites)(using
    jsonDecoder: JsonDecoder[T]
  ): Task[FetchResult[T]] =
    for {
      _            <- refuseInsideTransaction(url)
      cachedOption <- ApiResponseCache.lookupMeta(url.encode).provideEnvironment(ZEnvironment(pgClient))
      now          <- Clock.instant
      result <- cachedOption match {
        case Some(meta) if isFresh(meta, now) =>
          statsRef
            .update(_.incCacheHit)
            .as(FetchResult.Fresh(meta.bodyId, loadAndDecode[T](url, meta.bodyId, cacheWrites)))
        case _ =>
          statsRef.update(_.incRequests) *> withRetries(gatedRawGet[T](url, cachedOption, cacheWrites))
      }
    } yield result

  def get[T](url: URL)(using jsonDecoder: JsonDecoder[T]): Task[T] =
    getResult[T](url).flatMap(_.getValue)

  /** Like `get` but skips cache writes (and 304 `touch`). Reads still hit the cache. */
  def getUncached[T](url: URL)(using jsonDecoder: JsonDecoder[T]): Task[T] =
    getResultImpl[T](url, ChessComClient.CacheWrites.Off).flatMap(_.getValue)

  /** `get` for a resource the caller knows may not exist: absence yields `None` instead of failing. */
  def getOptional[T](url: URL)(using jsonDecoder: JsonDecoder[T]): Task[Option[T]] =
    optional(getResultImpl[T](url, ChessComClient.CacheWrites.Write))

  /** [[getOptional]] with `getUncached`'s cache-write suppression. */
  def getUncachedOptional[T](url: URL)(using jsonDecoder: JsonDecoder[T]): Task[Option[T]] =
    optional(getResultImpl[T](url, ChessComClient.CacheWrites.Off))

  /** The `catchSome` is not redundant with the `Missing` arm: a cache hit whose body has been pruned refetches
    * inside `getValue` (see [[loadAndDecode]]), and that refetch is where a since-deleted resource reports absent.
    */
  private def optional[T](fetched: Task[FetchResult[T]]): Task[Option[T]] =
    fetched.flatMap {
      case _: FetchResult.Missing => ZIO.none
      case present                => present.getValue.asSome.catchSome { case _: ReportedNotFound => ZIO.none }
    }

  /** `fetches`, made for a web request: ahead of any that jobs have waiting. It can't wait out a pause as a job does,
    * because the server drops a connection that has been idle for a minute (ADR 0015), so it dies of the outage while
    * there is still time to say so.
    */
  def promptly[R, E, A](fetches: ZIO[R, E, A]): ZIO[R, E, A] =
    ChessComClient.forWebRequest.locally(true)(fetches).disconnect.timeout(ChessComClient.WebPatience).someOrElseZIO {
      currentMs.zipWith(pacerRef.get)((now, pacer) => pacer.pauseLeftMs(now).map(_.millis))
        .flatMap(leftOption => ZIO.die(ChessComUnavailableException.tooSlow(ChessComClient.WebPatience, leftOption)))
    }

  /** Sends a refused request again. It waits at the gate for the pause to end, so it needs no backoff of its own, and
    * only a refusal that follows an answer uses up a retry: a block refuses everything, whichever request asks.
    */
  private def retryRefused[T](attempt: Task[T], retriesLeft: Int): Task[T] =
    attempt.catchSome { case refused: ChessComClient.Refused =>
      refused.verdict match {
        case RequestPacer.Verdict.BlockedTooLong(blockedMs, _) =>
          ZIO.fail(ChessComUnavailableException.refusing(blockedMs.millis, refused.error))
        case _: RequestPacer.Verdict.NewBlock =>
          if (retriesLeft > 0) retryRefused(attempt, retriesLeft - 1) else ZIO.fail(refused.error)
        case RequestPacer.Verdict.Stale | _: RequestPacer.Verdict.StillBlocked => retryRefused(attempt, retriesLeft)
      }
    }

  private def withRetries[T](effect: Task[T]): Task[T] =
    retryRefused(effect, config.max429Retries)
      .retry(retryConnectionSchedule)
      .retry(retryServerErrorSchedule)
      .catchAll {
        // Every retry schedule is exhausted by the time we get here: a connection error that survives means the network
        // has been unreachable across all attempts, and a 5xx may complete a streak (ADR 0032). The wrap happens outside
        // `rawGet`'s `tapError`, so `api_fetch_failure` still records the real type per attempt.
        case e if ConnectionError.isConnectionError(e) => ZIO.fail(new ChessComUnavailableException(e))
        case e: HttpStatusException if e.isServerError => failServerError(e)
        case e                                         => ZIO.fail(e)
      }
      .tapBoth(
        _ => statsRef.update(_.incFailures),
        _ => statsRef.update(_.incSuccesses)
      )
      // Counted as a failure above, then out of the error channel, where no caller's handler can swallow it (ADR 0034).
      .catchSome { case outage: ChessComUnavailableException => ZIO.die(outage) }

  /** A request ended in a 5xx, after any retries: one more URL in the [[ServerErrorStreak]], and the outage instead of
    * the 5xx once the streak is long enough.
    */
  private def failServerError(error: HttpStatusException): IO[Throwable, Nothing] =
    for {
      now    <- currentMs
      streak <- serverErrorStreakRef.updateAndGet(_.failed(error.url.encode, now))
      failed <- ZIO.fail(
        if (streak.isOutage) ChessComUnavailableException.serverErrors(streak.urls.size, error) else error
      )
    } yield failed

  // ---------------------------------------------------------------------------
  // Progress bar
  // ---------------------------------------------------------------------------

  private def updateBar(active: Int): UIO[Unit] =
    currentMs.zip(pacerRef.get).flatMap { (now, pacer) =>
      val inFlight = pacer.inFlight(now)
      val suffix   = if (pacer.isSlowed(now)) " (throttled)" else ""
      progressBar.print(active, inFlight, s"  API: $active/$inFlight$suffix")
    }

  // ---------------------------------------------------------------------------
  // Pacing
  // ---------------------------------------------------------------------------

  private def currentMs: UIO[Long] =
    Clock.currentTime(TimeUnit.MILLISECONDS).flatMap(clock => timeRef.modify(_.read(clock)))

  /** Runs `turn` alone, first come first served. Jobs' requests queue at a gate of their own first, so that a web
    * request, which has only [[ChessComClient.WebPatience]], finds one of theirs ahead of it at most.
    */
  private def atGate[A](turn: URIO[Scope, A]): URIO[Scope, A] =
    ChessComClient.forWebRequest.get.flatMap { forWebRequest =>
      val alone = rateLimitGate.withPermit(turn)
      if (forWebRequest) alone else jobGate.withPermit(alone)
    }

  /** Wait until the pacer lets a request go, answering with when it did. Runs inside the gate, so one request waits at a
    * time and the slot it finds is still free when [[takeSlot]] takes it. Asks again after every wait: a refusal may
    * have come in meanwhile.
    */
  private def awaitTurn: UIO[Long] =
    nextTurn.flatMap {
      case (RequestPacer.Turn.Go, now)       => ZIO.succeed(now)
      case (RequestPacer.Turn.Paused(ms), _) => ZIO.sleep(ms.millis) *> awaitTurn
      case (RequestPacer.Turn.Spaced(ms), _) =>
        ZIO.sleep(ms.millis) *> statsRef.update(_.addSpacingWait(ms)) *> awaitTurn
      case (RequestPacer.Turn.Full, _) =>
        ZIO.sleep(ChessComClient.SlotPoll) *>
          statsRef.update(_.addGateWait(ChessComClient.SlotPoll.toMillis)) *> awaitTurn
    }

  private def nextTurn: UIO[(RequestPacer.Turn, Long)] =
    for {
      now            <- currentMs
      pacer          <- pacerRef.get
      active         <- activeRef.get
      lastSentOption <- lastSentRef.get
    } yield (pacer.turn(now, lastSentOption, active), now)

  /** Take a slot for the rest of the scope, for a request sent `at` the time its turn was judged, which it answers with:
    * by a later clock, one let through just as another was refused would seem to have been sent during the pause.
    */
  private def takeSlot(at: Long): URIO[Scope, Long] =
    for {
      active <- ZIO.acquireRelease(activeRef.updateAndGet(_ + 1).tap(updateBar))(_ => releaseSlot())
      _      <- lastSentRef.set(Some(at))
      _      <- statsRef.update(_.updatePeak(active))
    } yield at

  private def releaseSlot(): UIO[Unit] =
    activeRef.updateAndGet(_ - 1).flatMap(updateBar).ignore

  private def noteAnswer(sentAt: Long): UIO[Unit] =
    for {
      now <- currentMs
      (endedOption, pacer) <- pacerRef.modify { pacer =>
        val (ended, next) = pacer.answered(sentAt, now)
        ((ended, next), next)
      }
      _ <- ZIO.foreachDiscard(endedOption) { blockedMs =>
        ChessComClient.logRateLimit(
          ZIO.logInfo(
            s"Chess.com is answering again after ${ChessComClient.rounded(blockedMs)}: ${ChessComClient.paceText(pacer, now)}"
          )
        )
      }
    } yield ()

  /** Fail with a refusal, once `judge` has said what it means for every request to come. */
  private def refuse(error: HttpStatusException, response: Response, sentAt: Long)(
    judge: (RequestPacer, Long, Long) => (RequestPacer.Verdict, RequestPacer)
  ): Task[Nothing] =
    for {
      now <- currentMs
      (verdict, pacer) <- pacerRef.modify { pacer =>
        val (verdict, next) = judge(pacer, sentAt, now)
        ((verdict, next), next)
      }
      _      <- notePause(verdict, error, response, pacer, now)
      failed <- ZIO.fail(new ChessComClient.Refused(error, verdict))
    } yield failed

  private def notePause(
    verdict: RequestPacer.Verdict,
    error: HttpStatusException,
    response: Response,
    pacer: RequestPacer,
    now: Long
  ): UIO[Unit] = {
    def paused(ms: Long, message: String) =
      statsRef.update(_.addPause(ms)) *> ChessComClient.logRateLimit(ZIO.logWarning(message))
    verdict match {
      case RequestPacer.Verdict.Stale        => ZIO.unit
      case RequestPacer.Verdict.NewBlock(ms) =>
        // Chess.com is not known to send one, so say if it does (#763).
        val retryAfter = response.rawHeader("Retry-After").fold("")(value => s" (Retry-After: ${value.take(40)})")
        val allowed = pacer.paceOption.filter(_.measuredAt == now).flatMap(_.allowedOption)
          .fold("")(count => s" after $count answers in a minute")
        val pause = ChessComClient.rounded(ms)
        paused(
          ms,
          s"Chess.com refused a request (${error.statusCode})$allowed$retryAfter: pausing $pause, then ${ChessComClient.paceText(pacer, now)}"
        )
      case RequestPacer.Verdict.StillBlocked(ms) =>
        paused(ms, s"Chess.com still refuses us: pausing ${ChessComClient.rounded(ms)}")
      case RequestPacer.Verdict.BlockedTooLong(blockedMs, ms) =>
        paused(ms, s"Chess.com has refused us for ${ChessComClient.rounded(blockedMs)}: giving up")
    }
  }

  private val CfChallengeMarker = "/cdn-cgi/challenge-platform/"

  private def isCloudflareChallenge(response: Response, body: String): Boolean =
    response.status == Status.Forbidden && body.contains(CfChallengeMarker)

  private val retryConnectionSchedule: Schedule[Any, Throwable, Any] =
    Schedule.exponential(config.connectionRetryBase) && Schedule.recurs(config.maxConnectionRetries) &&
      Schedule.recurWhile[Throwable](ConnectionError.isConnectionError)

  private val retryServerErrorSchedule: Schedule[Any, Throwable, Any] =
    Schedule.exponential(config.serverErrorRetryBase).jittered && Schedule.recurs(config.maxServerErrorRetries) &&
      Schedule.recurWhile[Throwable] {
        case e: HttpStatusException => e.isBriefServerError
        case _                      => false
      }
}

object ChessComClient {

  /** Whether a fetch writes to the cache, and how it uploads the body when it does. */
  private[client] enum CacheWrites(val uploadOption: Option[BodyUpload]) {

    /** `getUncached`: the cache is read, never written. */
    case Off extends CacheWrites(None)

    /** Every cache-writing fetch: a body already stored is not uploaded again. */
    case Write extends CacheWrites(Some(BodyUpload.IfUnstored))

    /** The refetch after a read found its object missing, so the pointer row names nothing until this uploads it. */
    case Rewrite extends CacheWrites(Some(BodyUpload.Always))

    /** The writes a refetch makes when the cached body's object has gone: a caller that writes must upload it again,
      * or every row sharing that body stays unreadable (`docs/adr/0039-a-body-is-uploaded-once.md`).
      */
    def afterMissingObject: CacheWrites = this match {
      case Off             => Off
      case Write | Rewrite => Rewrite
    }
  }

  /** Parsed subset of `Cache-Control` directives that influence our caching decisions. Anything outside these three
    * (e.g. `must-revalidate`, `immutable`, `public`, `private`) is ignored.
    */
  private[ccas] final case class CacheDirectives(
    maxAgeSeconds: Option[Long],
    noStore: Boolean,
    noCache: Boolean
  )

  private[ccas] object CacheDirectives {
    val empty: CacheDirectives = CacheDirectives(None, false, false)
  }

  /** Validators and content-type extracted from a response and persisted alongside the cached body. Shared by the
    * 200 (`handleSuccessBody`) and 304 (`handleNotModified`) paths so the header-parsing rules live in one place.
    */
  private[ccas] final case class ResponseValidators(
    etag: Option[String],
    lastModified: Option[Instant],
    contentType: Option[String]
  )

  /** A refusal on its way to `retryRefused`, which unwraps it, so no caller sees one. */
  private final class Refused(val error: HttpStatusException, val verdict: RequestPacer.Verdict)
      extends Exception(error)
      with NoStackTrace

  /** True on a fiber that fetches for a web request ([[ChessComClient.promptly]]). */
  private val forWebRequest: FiberRef[Boolean] =
    Unsafe.unsafe(implicit unsafe => FiberRef.unsafe.make(false))

  /** How long [[ChessComClient.promptly]] waits. */
  private[ccas] val WebPatience: Duration = 20.seconds

  private val SlotPoll: Duration      = 10.millis
  private val PaceReadLimit: Duration = 5.seconds

  private[client] def rounded(ms: Long): String =
    if (ms < 120_000) s"${math.round(ms / 1000.0)} s" else s"${math.round(ms / 60_000.0)} min"

  // Marked global, so a line does not name the club of whichever job happened to send the request.
  private def logRateLimit(line: UIO[Unit]): UIO[Unit] = ProgressDisplay.global("rate-limit")(line)

  private def paceText(pacer: RequestPacer, now: Long): String = {
    val spacing = s"requests at least ${pacer.spacingMs(now).toLong} ms apart"
    if (pacer.inFlight(now) == 1 && pacer.settings.maxInFlight > 1) s"$spacing, one at a time" else spacing
  }

  private[ccas] case class ThrottleRefs(
    timeRef: Ref[SteadyTime],
    pacerRef: Ref[RequestPacer],
    activeRef: Ref[Int],
    rateLimitGate: Semaphore,
    jobGate: Semaphore,
    lastSentRef: Ref[Option[Long]],
    serverErrorStreakRef: Ref[ServerErrorStreak]
  )

  private[ccas] object ThrottleRefs {
    def make(pacer: RequestPacer): UIO[ThrottleRefs] =
      for {
        timeRef       <- Ref.make(SteadyTime.start)
        pacerRef      <- Ref.make(pacer)
        activeRef     <- Ref.make(0)
        rateLimitGate <- Semaphore.make(1)
        jobGate       <- Semaphore.make(1)
        lastSentRef   <- Ref.make(Option.empty[Long])
        streakRef     <- Ref.make(ServerErrorStreak.answered)
      } yield ThrottleRefs(
        timeRef = timeRef,
        pacerRef = pacerRef,
        activeRef = activeRef,
        rateLimitGate = rateLimitGate,
        jobGate = jobGate,
        lastSentRef = lastSentRef,
        serverErrorStreakRef = streakRef
      )
  }

  /** @param maxInFlight
    *   Most requests in flight. The client goes below it by itself, as a last resort ([[RequestPacer]]).
    * @param minRequestDelayMs
    *   Least inter-request spacing in milliseconds, which refusals lengthen. 0 disables both.
    * @param paceHold
    *   How long a pace measured from a refusal is kept before it quickens again.
    * @param maxBlock
    *   How long Chess.com may refuse every request before the run stops as in an outage.
    * @param serialAfterRefusals
    *   Refusals in a run that drop the client to one request at a time (0 = never).
    * @param max429Retries
    *   Maximum number of retries of one request that is refused, by a 429 or a Cloudflare challenge, while others are
    *   answered (0 = no retries).
    * @param connectionRetryBase
    *   Base duration for exponential-backoff retry on transient connection errors.
    * @param maxConnectionRetries
    *   Maximum number of retries on transient connection errors.
    * @param serverErrorRetryBase
    *   Base duration for jittered exponential-backoff retry on gateway 5xx (`HttpStatusException.isBriefServerError`).
    * @param maxServerErrorRetries
    *   Maximum number of retries on gateway 5xx.
    */
  private[ccas] case class ThrottleConfig(
    maxInFlight: Int,
    minRequestDelayMs: Long,
    paceHold: Duration,
    maxBlock: Duration,
    serialAfterRefusals: Int,
    max429Retries: Int,
    connectionRetryBase: Duration,
    maxConnectionRetries: Int,
    serverErrorRetryBase: Duration,
    maxServerErrorRetries: Int
  ) {
    require(maxInFlight >= 1, s"maxInFlight must be >= 1, got: $maxInFlight")
    require(minRequestDelayMs >= 0, s"minRequestDelayMs must be >= 0, got: $minRequestDelayMs")
    require(!paceHold.isNegative, s"paceHold must be non-negative, got: $paceHold")
    require(!maxBlock.isNegative && !maxBlock.isZero, s"maxBlock must be positive, got: $maxBlock")
    require(serialAfterRefusals >= 0, s"serialAfterRefusals must be >= 0, got: $serialAfterRefusals")
    require(max429Retries >= 0, s"max429Retries must be >= 0, got: $max429Retries")
    require(
      !connectionRetryBase.isNegative && !connectionRetryBase.isZero,
      s"connectionRetryBase must be positive, got: $connectionRetryBase"
    )
    require(maxConnectionRetries >= 0, s"maxConnectionRetries must be >= 0, got: $maxConnectionRetries")
    require(
      !serverErrorRetryBase.isNegative && !serverErrorRetryBase.isZero,
      s"serverErrorRetryBase must be positive, got: $serverErrorRetryBase"
    )
    require(maxServerErrorRetries >= 0, s"maxServerErrorRetries must be >= 0, got: $maxServerErrorRetries")

    def pacing: RequestPacer.Settings =
      RequestPacer.Settings(
        minSpacingMs = minRequestDelayMs,
        maxInFlight = maxInFlight,
        hold = paceHold,
        maxBlock = maxBlock,
        serialAfterRefusals = serialAfterRefusals
      )

    /** This config as a `client_config` row, carrying the hash [[ClientConfig.ensureConfig]] looks it up by. */
    def toClientConfig: ClientConfig = {
      val cc = ClientConfig(
        configId = 0,
        configHash = "",
        maxInFlight = maxInFlight,
        minRequestDelayMs = minRequestDelayMs,
        paceHoldMins = paceHold.toMinutes.toInt,
        maxBlockMins = maxBlock.toMinutes.toInt,
        serialAfterRefusals = serialAfterRefusals,
        max429Retries = max429Retries,
        connectionRetryBaseSecs = connectionRetryBase.getSeconds.toInt,
        maxConnectionRetries = maxConnectionRetries,
        serverErrorRetryBaseSecs = serverErrorRetryBase.getSeconds.toInt,
        maxServerErrorRetries = maxServerErrorRetries
      )
      cc.copy(configHash = cc.computeHash)
    }
  }

  /** Raw config case class mapping 1:1 to HOCON keys under `chess-com-client`. Durations are kept as Long to match
    * the plain-integer HOCON values (env var overrides are plain numbers); conversion to `Duration` happens in
    * `toThrottleConfig`.
    */
  @kebabCase
  private[ccas] case class ChessComClientConfig(
    contactEmail: String,
    maxInFlight: Int,
    minRequestDelayMs: Long,
    paceHoldMinutes: Long,
    maxBlockMinutes: Long,
    serialAfterRefusals: Int,
    @name("max-429-retries") max429Retries: Int,
    connectionRetryBaseSeconds: Long,
    maxConnectionRetries: Int,
    serverErrorRetryBaseSeconds: Long,
    maxServerErrorRetries: Int,
    statsFlushIntervalSeconds: Long
  ) {
    def toThrottleConfig: ThrottleConfig = ThrottleConfig(
      maxInFlight = maxInFlight,
      minRequestDelayMs = minRequestDelayMs,
      paceHold = paceHoldMinutes.minutes,
      maxBlock = maxBlockMinutes.minutes,
      serialAfterRefusals = serialAfterRefusals,
      max429Retries = max429Retries,
      connectionRetryBase = connectionRetryBaseSeconds.seconds,
      maxConnectionRetries = maxConnectionRetries,
      serverErrorRetryBase = serverErrorRetryBaseSeconds.seconds,
      maxServerErrorRetries = maxServerErrorRetries
    )

    def statsFlushInterval: Duration = statsFlushIntervalSeconds.seconds
  }

  private[ccas] object ChessComClientConfig {
    given DeriveConfig[ChessComClientConfig] = DeriveConfig.derived
  }

  /** Loads `chess-com-client` from `settings`, refusing a blank contact email here rather than at config load — see the
    * key's comment in `application.conf`.
    */
  private[ccas] def loadConfig(settings: Settings): Task[ChessComClientConfig] =
    settings
      .section[ChessComClientConfig]("chess-com-client")
      .filterOrFail(_.contactEmail.trim.nonEmpty)(
        IllegalArgumentException("CCAS_CONTACT_EMAIL is not set; Chess.com asks API clients for a contact")
      )

  private def userAgentHeaders(contactEmail: String): Headers =
    Headers(
      Header.Custom("User-Agent", s"${BuildInfo.name.toUpperCase}/${BuildInfo.version} (contact: $contactEmail)"),
      Header.Accept(MediaType.application.json),
      Header.AcceptEncoding.GZip()
    )

  /** The pacer a client starts with: at the pace another session measured last, however long ago, since the pacer allows
    * for its age, or at full speed when there is none or it can't be read within `readLimit`.
    */
  private[ccas] def startingPacer(config: ThrottleConfig, readLimit: Duration): URIO[PostgresClient, RequestPacer] = {
    val fresh = RequestPacer.start(config.pacing)
    ClientStats.selectLatestPace.disconnect
      .timeoutFail(TimeoutException(s"no answer within ${readLimit.render}"))(readLimit)
      .flatMap(_.fold(ZIO.succeed(fresh))(takeUp(fresh, _)))
      .catchAll { e =>
        ZIO
          .logWarning(s"Couldn't read the last request pace, so starting at full speed: ${e.safeMessage}")
          .as(fresh)
      }
  }

  private def takeUp(fresh: RequestPacer, pace: RequestPacer.Pace): UIO[RequestPacer] =
    for {
      now <- Clock.currentTime(TimeUnit.MILLISECONDS)
      pacer = fresh.resumed(pace, now)
      _ <- ZIO.whenDiscard(pacer.isSlowed(now)) {
        logRateLimit(ZIO.logInfo(s"Rate limit measured earlier still applies: ${paceText(pacer, now)}"))
      }
    } yield pacer

  def live(appLabel: String): RLayer[Settings & Client & PostgresClient & ProgressDisplay & BodyStore, ChessComClient] =
    ZLayer.scoped {
      for {
        rawConfig      <- ZIO.serviceWithZIO[Settings](loadConfig)
        throttleConfig <- ZIO.attempt(rawConfig.toThrottleConfig)
        statsFlushInterval = rawConfig.statsFlushInterval
        _ <- ZIO.attempt {
          require(
            !statsFlushInterval.isNegative && !statsFlushInterval.isZero,
            s"stats-flush-interval-seconds must be positive, got: $statsFlushInterval"
          )
        }
        client    <- ZIO.service[Client]
        pgClient  <- ZIO.service[PostgresClient]
        bodyStore <- ZIO.service[BodyStore]
        display   <- ZIO.service[ProgressDisplay]
        pacer     <- startingPacer(throttleConfig, PaceReadLimit)
        refs      <- ThrottleRefs.make(pacer)
        startedAt <- Clock.instant
        sessionId = startedAt.toString.replace(":", "").replace("-", "")
        stats          <- Ref.make(ClientStatsAccumulator())
        configIdRef    <- Ref.make(Option.empty[Long])
        lastFlushedRef <- Ref.make(ClientStatsAccumulator())
        bar            <- display.addBarScoped
        flushCtx =
          ClientStatsFlushContext(
            sessionId = sessionId,
            appLabel = appLabel,
            startedAt = startedAt,
            statsRef = stats,
            configIdRef = configIdRef,
            config = throttleConfig,
            pacerRef = refs.pacerRef,
            pgClient = pgClient,
            lastFlushedRef = lastFlushedRef
          )
        flushFiber <- ClientStatsPersistence.persistStats(flushCtx).repeat(
          Schedule.fixed(statsFlushInterval)
        ).forkDaemon
        // Bounded, best-effort final flush so a dead DB pool can't wedge scope-close (#193): interruptFork (don't await
        // a periodic flush that may be parked in a blocking checkout), then a disconnected 5s timeout so the doomed
        // write unwinds in the background instead of blocking shutdown for the full connectionTimeout x retry cycle.
        _ <- ZIO.addFinalizer {
          flushFiber.interruptFork *> ClientStatsPersistence.finalFlush(flushCtx).disconnect.timeout(5.seconds)
        }
      } yield ChessComClient(
        client = client,
        pgClient = pgClient,
        bodyStore = bodyStore,
        headers = userAgentHeaders(rawConfig.contactEmail),
        throttle = refs,
        statsRef = stats,
        progressBar = bar,
        config = throttleConfig
      )
    }
}
