package ccas.utils.client

import java.time.{Instant, ZoneOffset}
import java.util.concurrent.TimeUnit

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
  * Wraps a zio-http `Client` from [[HttpClientLayer]] and adds, in layers: a single-permit gate admitting requests
  * against `currentMax`, so a throttle-down takes effect at once; EMA-based pacing with a `min-request-delay-ms`
  * floor that refusals raise; a rolling failure window that drops `currentMax` to 1, an immediate hard throttle on a Cloudflare 403, and
  * a generation-gated ladder walking permits back up; separate retry schedules for 429, Cloudflare 403, connection
  * errors and gateway 5xx, with non-Cloudflare 403, 404 and other 5xx never retried; a [[ServerErrorStreak]] that
  * turns 5xx across many URLs into an outage; response caching via [[getResult]], which returns a [[FetchResult]]
  * and defers body load and decode; and a daemon fiber flushing cumulative `client_stats` whenever they change, with
  * a final flush in the scope finaliser.
  *
  * Rationale: ADRs 0012 (throttle), 0006 (what the EMA measures), 0007 (caching), 0032 (server errors) and 0040 (request spacing), in
  * `docs/adr/`. Configured from the `chess-com-client` section of [[Settings]] by [[ChessComClient.live]].
  */
final class ChessComClient(
  client: Client,
  pgClient: PostgresClient,
  bodyStore: BodyStore,
  headers: Headers,
  throttle: ChessComClient.ThrottleRefs,
  statsRef: Ref[ClientStatsAccumulator],
  progressBar: ProgressBar,
  config: ChessComClient.ThrottleConfig,
  recoveryFiberRef: Ref[Option[Fiber.Runtime[Throwable, Unit]]]
) {
  import throttle.*

  /** Top of the gate's recovery ladder — the maximum number of in-flight requests this instance will permit at
    * steady state. Exposed for callers that size their fiber pools relative to the gate (e.g. `ApiConcurrency`).
    */
  def maxPermits: Int = config.maxPermits.toInt

  /** The most connections the pool this client writes through opens, when known: `ApiConcurrency` caps fan-out by it. */
  def dbPoolSizeOption: Option[Int] = pgClient.maxPoolSizeOption

  // `ZClientAspect.followRedirects` treats every 3xx as a redirect, including 304 Not Modified, and fails on the
  // missing Location header. Return the 304 response as-is so conditional-GET revalidation works; other redirect
  // failures still propagate as errors.
  private val batchedClient = client.batched @@ ZClientAspect.followRedirects(3) { (resp, message) =>
    if (resp.status == Status.NotModified) ZIO.succeed(resp)
    else ZIO.fail(Exception(s"Redirect failed: $message"))
  }

  /** One HTTP attempt, paired with the duration of the exchange itself (see [[ChessComClient.TimedFetch]]).
    *
    * The timed region is `batchedClient(request)` and nothing else. That single call covers the whole network read:
    * `client.batched` materialises the response into memory before resuming, so `handleResponse`'s
    * `response.body.asString` is an in-memory operation and everything below the exchange — the cache upsert, the
    * body-store put, the `tapError` failure row — is our own storage I/O.
    */
  private def rawGet[T](url: URL, conditional: Option[ApiResponseCache], cacheWrites: ChessComClient.CacheWrites)(using
    jsonDecoder: JsonDecoder[T]
  ): Task[ChessComClient.TimedFetch[T]] = {
    val request = buildRequest(url, conditional)
    (for {
      tier <- stateRef.get.map(_.currentMax.toInt)
      _    <- statsRef.update(_.incAttemptAtTier(tier))
      (exchange, response) <- batchedClient(request).tapError { e =>
        ZIO.whenDiscard(ConnectionError.isConnectionError(e))(statsRef.update(_.incConnectionErrors))
      }.timed
      result <- handleResponse[T](url, conditional, response, tier, cacheWrites)
    } yield ChessComClient.TimedFetch(exchange.toMillis, result)).tapError(recordFetchFailure(url, _))
  }

  /** Record the forensic row for a fetch that yielded no value. Also called for a [[FetchResult.Missing]], which is
    * not an error and so never reaches a `tapError`: this table is the only place an absence is written down (ADR
    * 0019). A response we can't read also logs an error: Chess.com may have sent something new, and a best-effort
    * caller would otherwise hide that.
    */
  private def recordFetchFailure(url: URL, error: Throwable): UIO[Unit] = {
    val (errorType, msg, body, logIt) = error match {
      case e: HttpStatusException =>
        // A 429's page is 1.3 MB and differs every time, so a body for each filled the store (ADR 0040).
        val bodyOption = Option.when(e.statusCode != Status.TooManyRequests.code)(e.responseBody)
        (e.getClass.getSimpleName, Some(e.statusCode.toString), bodyOption, ZIO.unit)
      case e: JsonDecodingException =>
        (e.getClass.getSimpleName, Option(e.getMessage), e.responseBody, logUnreadable(url, e))
      case other => (other.getClass.getSimpleName, Option(other.getMessage), None, ZIO.unit)
    }
    logIt *> Clock.instant
      .flatMap(failedAt => ApiFetchFailure.insert(ApiFetchFailure(failedAt, url.encode, errorType, msg, body)))
      .provideEnvironment(ZEnvironment(pgClient, bodyStore))
      .tapError(dbErr => ZIO.logWarning(s"Failed to record api_fetch_failure for ${url.encode}: ${dbErr.safeMessage}"))
      .ignore
  }

  private def logUnreadable(url: URL, error: JsonDecodingException): UIO[Unit] =
    ZIO.logError(
      s"Chess.com sent a response we can't read: ${url.encode}: ${error.safeMessage}. A one-off may be a maintenance " +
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
    * `HttpStatusException`. 2xx is routed to `handleSuccessBody` for cache upsert and decode. Everything else flows
    * through the existing error-recording machinery unchanged.
    */
  private def handleResponse[T](
    url: URL,
    conditional: Option[ApiResponseCache],
    response: Response,
    tier: Int,
    cacheWrites: ChessComClient.CacheWrites
  )(using jsonDecoder: JsonDecoder[T]): Task[FetchResult[T]] = {
    if (response.status == Status.NotModified) {
      serverErrorStreakRef.set(ServerErrorStreak.answered) *> (conditional match {
        case Some(meta) => handleNotModified[T](url, meta, response, cacheWrites)
        case None       => ZIO.fail(Exception(s"Unexpected 304 Not Modified for non-conditional request: $url"))
      })
    } else {
      response.body.asString.flatMap { string =>
        val cfChallenge = isCloudflareChallenge(response, string)
        val errorBody   = if (cfChallenge) ApiResponseBody.CfCanonicalBody else string
        val outcomeEffect =
          if (cfChallenge) throttleDown(config.cfCooldown, lengthenSpacing = false)
          else recordOutcome(response.status != Status.TooManyRequests)
        // A 429 or a challenge may come from in front of Chess.com, so neither shows its servers answering (#579).
        val answered     = !cfChallenge && response.status != Status.TooManyRequests && !response.status.isServerError
        val streakEffect = ZIO.whenDiscard(answered)(serverErrorStreakRef.set(ServerErrorStreak.answered))
        val errorPath =
          if (response.status.isSuccess) {
            handleSuccessBody[T](url, conditional, response, string, cacheWrites)
          } else {
            HttpStatusException.classify(response.status.code, url, errorBody) match {
              // Chess.com answered: nothing lives here. The exchange completed, so it counts as one, and what
              // absence means is the caller's decision (#234).
              case missing: ReportedNotFound => recordFetchFailure(url, missing).as(FetchResult.Missing(missing))
              case error =>
                val errorUpdate = {
                  if (cfChallenge) statsRef.update(_.incCf403AtTier(tier))
                  else if (response.status.code == 429) statsRef.update(_.incError429AtTier(tier))
                  else statsRef.update(_.incErrorOther)
                }
                errorUpdate *> ZIO.fail(error)
            }
          }
        outcomeEffect *> streakEffect *> errorPath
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
    * A 304 counts as a success for the failure window — the origin is reachable and willing to serve us. The
    * `maxAgeUpdate` ADT carries the wire-level intent, and the validators merge via COALESCE inside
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
      _ <- recordOutcome(true)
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
    val decodeLazy = ZIO.fromEither(jsonDecoder.decodeJson(string)).mapError(JsonDecodingException(_, Some(string)))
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
            .mapError(JsonDecodingException(_, Some(body)))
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

  /** Wrap the gate / permit / latency-timing block around `rawGet`. All throttle, retry and error-recording
    * machinery lives inside here.
    *
    * The two durations recorded are deliberately different numbers: `exchangeMs` is the Chess.com HTTP exchange
    * alone, which paces the next request; `held` is the whole of `rawGet`, which is how long a slot was occupied.
    * Why they must not be the same, and why a 404 feeds neither:
    * `docs/adr/0006-pacing-ema-measures-the-http-exchange-only.md` (#216).
    */
  private def gatedRawGet[T](url: URL, conditional: Option[ApiResponseCache], cacheWrites: ChessComClient.CacheWrites)(
    using jsonDecoder: JsonDecoder[T]
  ): Task[FetchResult[T]] =
    ZIO.scoped {
      for {
        _ <- rateLimitGate.withPermit {
          for {
            (gateWait, _) <- awaitCapacity.timed
            (emaWait, _)  <- emaDelay.timed
            active        <- ZIO.acquireRelease(activeRef.updateAndGet(_ + 1).tap(updateBar))(_ => releaseSlot())
            _ <- statsRef.update(_.addGateWait(gateWait.toMillis).addEmaDelay(emaWait.toMillis).updatePeak(active))
          } yield ()
        }
        (held, fetch) <- rawGet(url, conditional, cacheWrites).timed
        _             <- updateResponseTimeEma(fetch.exchangeMs)
        _             <- statsRef.update(_.recordLatency(fetch.exchangeMs).addActiveMs(held.toMillis))
      } yield fetch.result
    }

  /** Cache-aware entry point returning the full outcome — the answer this class exists to give, and the one every
    * `get*` method below is a fixed policy over. Checks `api_response_cache` first; on a fresh hit (within
    * `max-age`) returns a `Fresh` result without a network call. Otherwise dispatches to the gated + retried
    * `rawGet`, passing any prior cache row so `If-None-Match` / `If-Modified-Since` validators can be attached.
    * Callers that just want `T` should use `get`, or `getUncached` to suppress cache writes for one-shot
    * volatile-body endpoints.
    *
    * Error contract: a connection / DNS error that survives the connection-retry schedule (the network was
    * unreachable across all attempts, not a one-off blip), or a 5xx that completes a [[ServerErrorStreak]], dies with
    * [[ChessComUnavailableException]] (with the underlying exception as its cause), which stops the run. Other HTTP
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

  private def withRetries[T](effect: Task[T]): Task[T] =
    effect
      .retry(retry429Schedule)
      .retry(retryCfSchedule)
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
      now    <- Clock.currentTime(TimeUnit.MILLISECONDS)
      streak <- serverErrorStreakRef.updateAndGet(_.failed(error.url.encode, now))
      failed <- ZIO.fail(
        if (streak.isOutage) ChessComUnavailableException.serverErrors(streak.urls.size, error) else error
      )
    } yield failed

  // ---------------------------------------------------------------------------
  // Progress bar
  // ---------------------------------------------------------------------------

  private def updateBar(active: Int): ZIO[Any, Nothing, Unit] =
    stateRef.get.flatMap { state =>
      val suffix = if (state.currentMax < config.maxPermits) " (throttled)" else ""
      progressBar.print(active, state.currentMax.toInt, s"  API: $active/${state.currentMax.toInt}$suffix")
    }

  // ---------------------------------------------------------------------------
  // Adaptive throttle
  // ---------------------------------------------------------------------------

  private def releaseSlot(): UIO[Unit] =
    activeRef.updateAndGet(_ - 1).flatMap(updateBar).ignore

  /** Poll until an active slot is available. Runs inside the serializing admission gate; the slot increment happens
    * inside the same gate-protected region (via `ZIO.acquireRelease` in `get`) so that the capacity check and
    * increment are atomic with respect to other admitting fibers. The polling itself is interruptible so that
    * pending requests can be cancelled promptly on shutdown.
    */
  private def awaitCapacity: Task[Unit] =
    (for {
      active <- activeRef.get
      state  <- stateRef.get
    } yield active < state.currentMax.toInt)
      .repeat(Schedule.spaced(10.millis) && Schedule.recurWhile(!_)).unit

  /** Space this request off the previous one, by the average response time per permit or the request spacing, whichever
    * is longer. Until a request has succeeded the average is 0 and the spacing alone applies: a client that is only
    * ever refused still has to slow down.
    */
  private def emaDelay: Task[Unit] =
    ZIO.whenDiscard(config.maxPermits > 1) {
      for {
        state <- stateRef.get
        now   <- Clock.currentTime(TimeUnit.MILLISECONDS)
        last  <- lastRequestRef.get
        spacing     = state.spacing.at(now, config.minRequestDelayMs)
        targetDelay = math.max(state.responseTimeEma / state.currentMax, spacing).toLong
        gap         = now - last
        _ <- ZIO.whenDiscard(gap < targetDelay)(ZIO.sleep((targetDelay - gap).millis))
        _ <- Clock.currentTime(TimeUnit.MILLISECONDS).flatMap(lastRequestRef.set)
      } yield ()
    }

  /** Wall-clock EMA update: `alpha = 1 - exp(-dt / emaTauMs)`, so an outlier decays in real time. `dt` is
    * deliberately uncapped — after a long idle the prior EMA is stale and snapping to the new sample is correct.
    *
    * "First sample" is `lastEmaSampleAt == 0L` alone, never `responseTimeEma > 0`: a genuine 0 ms exchange is
    * reachable, so testing the value would re-seed and discard the blend. See
    * `docs/adr/0006-pacing-ema-measures-the-http-exchange-only.md` (#216).
    */
  private def updateResponseTimeEma(responseMs: Long): UIO[Unit] =
    Clock.currentTime(TimeUnit.MILLISECONDS).flatMap { now =>
      stateRef.update { state =>
        val newEma =
          if (state.lastEmaSampleAt == 0L) {
            responseMs.toDouble
          } else {
            // Floor dt at 1 ms so two concurrent updates landing on the same wall-clock millisecond
            // still contribute a (tiny) alpha rather than being silently dropped via alpha = 0.
            val dt    = (now - state.lastEmaSampleAt).max(1L)
            val alpha = 1.0 - math.exp(-dt.toDouble / config.emaTauMs.toDouble)
            alpha * responseMs + (1 - alpha) * state.responseTimeEma
          }
        state.copy(responseTimeEma = newEma, lastEmaSampleAt = now)
      }
    }

  /** Record a rate-limit outcome (429 vs non-429) and trigger throttle-down if failure rate exceeds threshold. Only
    * called for HTTP responses, not connection errors — transient network failures are retried but do not feed the
    * failure window. Skipped while cooling down to prevent cascading reductions from a single burst of failures.
    */
  private def recordOutcome(success: Boolean): Task[Unit] =
    stateRef.modify { state =>
      val newOutcomes =
        if (state.outcomes.size >= config.failureWindowSize) { state.outcomes.tail :+ success }
        else { state.outcomes :+ success }
      val shouldThrottle = !success &&
        !state.coolingDown &&
        newOutcomes.size >= config.minSampleSize &&
        state.currentMax > 1 &&
        failureRate(newOutcomes) > config.failureThreshold
      (shouldThrottle, state.copy(outcomes = newOutcomes))
    }.flatMap { shouldThrottle =>
      ZIO.whenDiscard(shouldThrottle)(throttleDown(config.cooldown, lengthenSpacing = true))
    }

  /** Drop the effective concurrency limit to 1 and schedule drain-then-recover. Clears the outcome window and sets
    * coolingDown to prevent cascading reductions.
    *
    * @param cooldown
    *   how long recovery waits once in-flight requests have drained
    * @param lengthenSpacing
    *   true for refusals; a Cloudflare challenge says nothing about rate
    */
  private def throttleDown(cooldown: Duration, lengthenSpacing: Boolean): Task[Unit] =
    Clock.currentTime(TimeUnit.MILLISECONDS).flatMap { now =>
      ZIO.uninterruptibleMask { restore =>
        for {
          transitionOption <- stateRef.modify { state =>
            if (state.currentMax <= 1) {
              (None, state)
            } else {
              val spacing =
                if (lengthenSpacing) state.spacing.lengthened(now, config.minRequestDelayMs)
                else state.spacing
              val newState = state.copy(
                currentMax = 1,
                generation = state.generation + 1,
                outcomes = Vector.empty,
                coolingDown = true,
                throttledSince = Some(now),
                tierEnteredAt = Some(now),
                spacing = spacing
              )
              (Some(ChessComClient.Transition(state, newState)), newState)
            }
          }
          _ <- ZIO.foreachDiscard(transitionOption) { step =>
            val message =
              s"Rate limit throttle: ${step.before.currentMax} \u2192 1 permit${spacingSuffix(step.after, now)}"
            applyThrottle(message, step.after.generation, cooldown, restore)
          }
        } yield ()
      }
    }

  private def applyThrottle(
    message: String,
    gen: Long,
    cooldown: Duration,
    restore: ZIO.InterruptibilityRestorer
  ): Task[Unit] =
    for {
      _     <- statsRef.update(_.incThrottleDowns)
      _     <- ProgressDisplay.global("rate-limit")(ZIO.logWarning(message))
      fiber <- restore(scheduleRecovery(gen, cooldown)).forkDaemon
      // Interrupt-and-replace so at most one recovery fiber is ever retained: a fresh throttle-down supersedes any
      // in-flight recovery (the older one is already a generation-stale no-op — see the `generation` guard in
      // `scheduleRecovery`). A single scope finalizer (in `live`) interrupts whatever fiber remains at shutdown.
      // `interruptFork` so this response-path effect never blocks awaiting the superseded fiber's teardown.
      prev <- recoveryFiberRef.getAndSet(Some(fiber))
      _    <- ZIO.foreachDiscard(prev)(_.interruptFork)
    } yield ()

  /** Wait out the requests a higher limit let in, sleep for the cooldown, then step `currentMax` up one recovery tier,
    * or back down one, lengthening the request spacing, if the failure rate is still above threshold. Enforces
    * `minTierObservation` so a tier is tested under real load before promotion, clears the outcome window and
    * `tierEnteredAt` on each step, holds `coolingDown` until permits reach `maxPermits`, and resets the EMA on full
    * recovery. Why each of those: `docs/adr/0012-gate-based-adaptive-throttle.md`.
    */
  private def scheduleRecovery(generation: Long, cooldown: Duration): Task[Unit] =
    for {
      _ <- awaitExcessDrained
      _ <- ZIO.sleep(cooldown)
      _ <- stateRef.get.flatMap { state =>
        state.tierEnteredAt match {
          case Some(enteredAt) =>
            Clock.currentTime(TimeUnit.MILLISECONDS).flatMap { now =>
              val remaining = config.minTierObservation.toMillis - (now - enteredAt)
              ZIO.whenDiscard(remaining > 0)(ZIO.sleep(remaining.millis))
            }
          case None => ZIO.unit
        }
      }
      now <- Clock.currentTime(TimeUnit.MILLISECONDS)
      option <- stateRef.modify { state =>
        if (state.generation != generation) (None, state)
        else if (failureRate(state.outcomes) > config.failureThreshold) {
          val dropTo = config.previousTier(state.currentMax)
          val newState = state.copy(
            currentMax = dropTo,
            outcomes = Vector.empty,
            tierEnteredAt = Some(now),
            spacing = state.spacing.lengthened(now, config.minRequestDelayMs)
          )
          (Some(ChessComClient.Transition(state, newState)), newState)
        } else {
          val newMax         = config.nextTier(state.currentMax)
          val fullyRecovered = newMax == config.maxPermits
          val newState = state.copy(
            currentMax = newMax,
            coolingDown = !fullyRecovered,
            outcomes = Vector.empty,
            throttledSince = if (fullyRecovered) None else state.throttledSince,
            tierEnteredAt = if (fullyRecovered) None else Some(now),
            responseTimeEma = if (fullyRecovered) 0.0 else state.responseTimeEma,
            lastEmaSampleAt = if (fullyRecovered) 0L else state.lastEmaSampleAt
          )
          (Some(ChessComClient.Transition(state, newState)), newState)
        }
      }
      _ <- ZIO.foreachDiscard(option) { step =>
        val oldMax    = step.before.currentMax
        val newMax    = step.after.currentMax
        val suffix    = spacingSuffix(step.after, now)
        val recovered = newMax == config.maxPermits
        val recordThrottled = ZIO.foreachDiscard(step.before.throttledSince) { since =>
          statsRef.update(_.addThrottled(now - since))
        }
        val log =
          if (newMax == oldMax) { ZIO.logWarning(s"Rate limit still in force: $newMax permit(s)$suffix") }
          else if (newMax < oldMax) {
            ZIO.logWarning(s"Rate limit dropping back: $oldMax \u2192 $newMax permit(s)$suffix")
          } else if (recovered) { ZIO.logInfo(s"Rate limit throttle lifted$suffix") }
          else { ZIO.logInfo(s"Rate limit easing: $oldMax \u2192 $newMax permits$suffix") }
        ZIO.whenDiscard(recovered)(recordThrottled) *>
          ProgressDisplay.global("rate-limit")(log) *>
          ZIO.whenDiscard(!recovered)(scheduleRecovery(generation, cooldown))
      }
    } yield ()

  /** Wait until no more requests are in flight than the current limit allows, which the gate guarantees will come:
    * until then it admits none but one it was already pacing. Waiting for fewer would never end under a busy job (#670).
    */
  private def awaitExcessDrained: Task[Unit] =
    activeRef.get
      .zipWith(stateRef.get)(_ > _.currentMax)
      .repeat(Schedule.spaced(200.millis) && Schedule.recurWhile(identity))
      .unit

  /** What a rate-limit line adds while refusals keep requests further apart than the configured minimum. */
  private def spacingSuffix(state: ChessComClient.ThrottleState, now: Long): String = {
    val spacing = state.spacing.at(now, config.minRequestDelayMs).toLong // cut, as `emaDelay` does
    if (spacing > config.minRequestDelayMs) s", requests at least $spacing ms apart" else ""
  }

  private val CfChallengeMarker = "/cdn-cgi/challenge-platform/"

  private def isCloudflareChallenge(response: Response, body: String): Boolean =
    response.status == Status.Forbidden && body.contains(CfChallengeMarker)

  private def failureRate(outcomes: Vector[Boolean]): Double =
    if (outcomes.isEmpty) 0.0 else outcomes.count(!_).toDouble / outcomes.size

  private val retry429Schedule: Schedule[Any, Throwable, Any] =
    Schedule.exponential(config.retryBase).jittered && Schedule.recurs(config.max429Retries) && Schedule.recurWhile[
      Throwable
    ] {
      case e: HttpStatusException => e.statusCode == 429
      case _                      => false
    }

  private val retryCfSchedule: Schedule[Any, Throwable, Any] =
    Schedule.fixed(config.cfRetryDelay) && Schedule.recurs(config.maxCfRetries) && Schedule.recurWhile[Throwable] {
      case e: HttpStatusException => e.statusCode == 403 && e.responseBody.contains(CfChallengeMarker)
      case _                      => false
    }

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

  /** A completed fetch attempt, carrying how long the Chess.com HTTP exchange alone took.
    *
    * The duration is threaded out of `rawGet` rather than measured around it, because `rawGet` also performs the
    * cache upsert, the `BodyStore` put and the `api_fetch_failure` row — folding those into the EMA let a slow
    * store throttle a healthy Chess.com. See `docs/adr/0006-pacing-ema-measures-the-http-exchange-only.md`.
    */
  private[ccas] final case class TimedFetch[T](exchangeMs: Long, result: FetchResult[T])

  /** Validators and content-type extracted from a response and persisted alongside the cached body. Shared by the
    * 200 (`handleSuccessBody`) and 304 (`handleNotModified`) paths so the header-parsing rules live in one place.
    */
  private[ccas] final case class ResponseValidators(
    etag: Option[String],
    lastModified: Option[Instant],
    contentType: Option[String]
  )

  private[ccas] case class ThrottleRefs(
    stateRef: Ref[ThrottleState],
    activeRef: Ref[Int],
    rateLimitGate: Semaphore,
    lastRequestRef: Ref[Long],
    serverErrorStreakRef: Ref[ServerErrorStreak]
  )

  private[ccas] case class ThrottleState(
    currentMax: Long,
    generation: Long,
    outcomes: Vector[Boolean],
    coolingDown: Boolean = false,
    throttledSince: Option[Long] = None,
    tierEnteredAt: Option[Long] = None,
    responseTimeEma: Double = 0.0,
    lastEmaSampleAt: Long = 0L,
    spacing: RequestSpacing = RequestSpacing.Shortest
  )

  /** One change of the concurrency limit, for what has to be logged and counted after it. */
  private final case class Transition(before: ThrottleState, after: ThrottleState)

  /** @param recoveryTiers
    *   Strictly-increasing permit counts (all >= 2) that define the recovery ladder. Throttle-down always drops to 1;
    *   recovery walks up the tiers until reaching the last value, which is the maximum permit count (`maxPermits`).
    * @param cooldown
    *   Time to wait after draining in-flight requests before attempting recovery from a failure-rate throttle-down.
    * @param cfCooldown
    *   Time to wait after draining in-flight requests before attempting recovery from a Cloudflare throttle-down.
    * @param retryBase
    *   Base duration for exponential-backoff retry on 429 responses.
    * @param cfRetryDelay
    *   Fixed delay between retries on Cloudflare challenge 403 responses.
    * @param connectionRetryBase
    *   Base duration for exponential-backoff retry on transient connection errors.
    * @param max429Retries
    *   Maximum number of retries on 429 responses (0 = no retries, i.e. fail on first 429).
    * @param maxCfRetries
    *   Maximum number of retries on Cloudflare challenge 403 responses.
    * @param maxConnectionRetries
    *   Maximum number of retries on transient connection errors.
    * @param serverErrorRetryBase
    *   Base duration for jittered exponential-backoff retry on gateway 5xx (`HttpStatusException.isBriefServerError`).
    * @param maxServerErrorRetries
    *   Maximum number of retries on gateway 5xx.
    * @param failureWindowSize
    *   Rolling window size for tracking success/failure outcomes.
    * @param failureThreshold
    *   Fraction of failures in the window (0.0–1.0) that triggers a throttle-down.
    * @param minSampleSize
    *   Minimum outcomes in the window before the failure rate is evaluated.
    * @param minRequestDelayMs
    *   Least inter-request spacing in milliseconds, which refusals lengthen ([[RequestSpacing]]). 0 disables both.
    * @param minTierObservation
    *   Minimum wall-clock time at a recovery tier before it is evaluated for promotion.
    * @param emaTauMs
    *   Time constant in milliseconds for the response-time EMA's wall-clock decay: each sample shifts the EMA by
    *   `1 - exp(-dt / emaTauMs)`.
    */
  private[ccas] case class ThrottleConfig(
    recoveryTiers: Vector[Int],
    cooldown: Duration,
    cfCooldown: Duration,
    retryBase: Duration,
    cfRetryDelay: Duration,
    connectionRetryBase: Duration,
    max429Retries: Int,
    maxCfRetries: Int,
    maxConnectionRetries: Int,
    serverErrorRetryBase: Duration,
    maxServerErrorRetries: Int,
    failureWindowSize: Int,
    failureThreshold: Double,
    minSampleSize: Int,
    minRequestDelayMs: Long,
    minTierObservation: Duration,
    emaTauMs: Long
  ) {
    require(
      recoveryTiers.nonEmpty && recoveryTiers.forall(_ >= 1) && recoveryTiers == recoveryTiers.sorted.distinct,
      s"recoveryTiers must be a non-empty strictly-increasing list of positive integers, got: $recoveryTiers"
    )
    require(!cooldown.isNegative, s"cooldown must be non-negative, got: $cooldown")
    require(!cfCooldown.isNegative, s"cfCooldown must be non-negative, got: $cfCooldown")
    require(!retryBase.isNegative && !retryBase.isZero, s"retryBase must be positive, got: $retryBase")
    require(!cfRetryDelay.isNegative, s"cfRetryDelay must be non-negative, got: $cfRetryDelay")
    require(
      !connectionRetryBase.isNegative && !connectionRetryBase.isZero,
      s"connectionRetryBase must be positive, got: $connectionRetryBase"
    )
    require(max429Retries >= 0, s"max429Retries must be >= 0, got: $max429Retries")
    require(maxCfRetries >= 0, s"maxCfRetries must be >= 0, got: $maxCfRetries")
    require(maxConnectionRetries >= 0, s"maxConnectionRetries must be >= 0, got: $maxConnectionRetries")
    require(
      !serverErrorRetryBase.isNegative && !serverErrorRetryBase.isZero,
      s"serverErrorRetryBase must be positive, got: $serverErrorRetryBase"
    )
    require(maxServerErrorRetries >= 0, s"maxServerErrorRetries must be >= 0, got: $maxServerErrorRetries")
    require(failureWindowSize > 0, s"failureWindowSize must be positive, got: $failureWindowSize")
    require(minSampleSize > 0, s"minSampleSize must be positive, got: $minSampleSize")
    require(
      minSampleSize <= failureWindowSize,
      s"minSampleSize ($minSampleSize) must be <= failureWindowSize ($failureWindowSize)"
    )
    require(
      failureThreshold >= 0.0 && failureThreshold <= 1.0,
      s"failureThreshold must be in [0.0, 1.0], got: $failureThreshold"
    )
    require(minRequestDelayMs >= 0, s"minRequestDelayMs must be >= 0, got: $minRequestDelayMs")
    require(!minTierObservation.isNegative, s"minTierObservation must be non-negative, got: $minTierObservation")
    require(emaTauMs > 0, s"emaTauMs must be positive, got: $emaTauMs")

    val maxPermits: Long = recoveryTiers.last.toLong

    /** Return the next tier strictly greater than `currentMax`, or `maxPermits` if already at or above the top. */
    def nextTier(currentMax: Long): Long =
      recoveryTiers.find(_.toLong > currentMax).fold(maxPermits)(_.toLong)

    /** Return the previous tier strictly less than `currentMax`, or 1 if already at or below the first tier. */
    def previousTier(currentMax: Long): Long =
      recoveryTiers.findLast(_.toLong < currentMax).fold(1L)(_.toLong)

    /** This config as a `client_config` row, carrying the hash [[ClientConfig.ensureConfig]] looks it up by. */
    def toClientConfig: ClientConfig = {
      val cc = ClientConfig(
        configId = 0,
        configHash = "",
        recoveryTiers = recoveryTiers.toList,
        minRequestDelayMs = minRequestDelayMs,
        emaTauMs = emaTauMs,
        cooldownSecs = cooldown.getSeconds.toInt,
        cfCooldownSecs = cfCooldown.getSeconds.toInt,
        minTierObservationSecs = minTierObservation.getSeconds.toInt,
        failureWindowSize = failureWindowSize,
        failureThreshold = failureThreshold,
        minSampleSize = minSampleSize,
        retryBaseSecs = retryBase.getSeconds.toInt,
        cfRetrySecs = cfRetryDelay.getSeconds.toInt,
        connectionRetryBaseSecs = connectionRetryBase.getSeconds.toInt,
        max429Retries = max429Retries,
        maxCfRetries = maxCfRetries,
        maxConnectionRetries = maxConnectionRetries,
        serverErrorRetryBaseSecs = serverErrorRetryBase.getSeconds.toInt,
        maxServerErrorRetries = maxServerErrorRetries
      )
      cc.copy(configHash = cc.computeHash)
    }
  }

  /** Raw config case class mapping 1:1 to HOCON keys under `chess-com-client`. Seconds fields are kept as Long to match
    * the plain-integer HOCON values (env var overrides are plain numbers); conversion to `Duration` happens in
    * `toThrottleConfig`.
    */
  @kebabCase
  private[ccas] case class ChessComClientConfig(
    contactEmail: String,
    recoveryTiers: Vector[Int],
    cooldownSeconds: Long,
    cfCooldownSeconds: Long,
    failureWindowSize: Int,
    failureThreshold: Double,
    minSampleSize: Int,
    minRequestDelayMs: Long,
    minTierObservationSeconds: Long,
    emaTauMs: Long,
    retryBaseSeconds: Long,
    cfRetryDelaySeconds: Long,
    connectionRetryBaseSeconds: Long,
    @name("max-429-retries") max429Retries: Int,
    maxCfRetries: Int,
    maxConnectionRetries: Int,
    serverErrorRetryBaseSeconds: Long,
    maxServerErrorRetries: Int,
    statsFlushIntervalSeconds: Long
  ) {
    def toThrottleConfig: ThrottleConfig = ThrottleConfig(
      recoveryTiers = recoveryTiers,
      cooldown = cooldownSeconds.seconds,
      cfCooldown = cfCooldownSeconds.seconds,
      retryBase = retryBaseSeconds.seconds,
      cfRetryDelay = cfRetryDelaySeconds.seconds,
      connectionRetryBase = connectionRetryBaseSeconds.seconds,
      max429Retries = max429Retries,
      maxCfRetries = maxCfRetries,
      maxConnectionRetries = maxConnectionRetries,
      serverErrorRetryBase = serverErrorRetryBaseSeconds.seconds,
      maxServerErrorRetries = maxServerErrorRetries,
      failureWindowSize = failureWindowSize,
      failureThreshold = failureThreshold,
      minSampleSize = minSampleSize,
      minRequestDelayMs = minRequestDelayMs,
      minTierObservation = minTierObservationSeconds.seconds,
      emaTauMs = emaTauMs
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
        client        <- ZIO.service[Client]
        pgClient      <- ZIO.service[PostgresClient]
        bodyStore     <- ZIO.service[BodyStore]
        display       <- ZIO.service[ProgressDisplay]
        stateRef      <- Ref.make(ThrottleState(throttleConfig.maxPermits, 0, Vector.empty))
        activeRef     <- Ref.make(0)
        rateLimitGate <- Semaphore.make(1)
        lastReqRef    <- Ref.make(0L)
        streakRef     <- Ref.make(ServerErrorStreak.answered)
        // Holds the single in-flight rate-limit recovery fiber (interrupt-and-replaced per throttle in `applyThrottle`);
        // the finalizer below interrupts whatever remains at shutdown.
        recoveryFiberRef <- Ref.make(Option.empty[Fiber.Runtime[Throwable, Unit]])
        startedAt        <- Clock.instant
        sessionId = startedAt.toString.replace(":", "").replace("-", "")
        stats          <- Ref.make(ClientStatsAccumulator())
        configIdRef    <- Ref.make(Option.empty[Long])
        lastFlushedRef <- Ref.make(ClientStatsAccumulator())
        bar            <- display.addBarScoped
        refs = ThrottleRefs(stateRef, activeRef, rateLimitGate, lastReqRef, streakRef)
        flushCtx =
          ClientStatsFlushContext(
            sessionId = sessionId,
            appLabel = appLabel,
            startedAt = startedAt,
            statsRef = stats,
            configIdRef = configIdRef,
            config = throttleConfig,
            stateRef = stateRef,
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
        _ <- ZIO.addFinalizer(recoveryFiberRef.get.flatMap(ZIO.foreachDiscard(_)(_.interrupt)))
      } yield ChessComClient(
        client = client,
        pgClient = pgClient,
        bodyStore = bodyStore,
        headers = userAgentHeaders(rawConfig.contactEmail),
        throttle = refs,
        statsRef = stats,
        progressBar = bar,
        config = throttleConfig,
        recoveryFiberRef = recoveryFiberRef
      )
    }
}
