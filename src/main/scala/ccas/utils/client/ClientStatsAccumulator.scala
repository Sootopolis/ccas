package ccas.utils.client

import java.time.Instant

private[ccas] case class ClientStatsAccumulator(
  requests: Long = 0,
  successes: Long = 0,
  failures: Long = 0,
  attempts: Long = 0,
  errors429: Long = 0,
  errorsCf403: Long = 0,
  errorsOther: Long = 0,
  connectionErrors: Long = 0,
  throttleDowns: Long = 0,
  peakConcurrent: Int = 0,
  latencyMinMs: Long = Long.MaxValue,
  latencyMaxMs: Long = 0,
  latencySumMs: Long = 0,
  latencyCount: Long = 0,
  latencyBuckets: Vector[Long] = Vector.fill(ClientStatsAccumulator.LatencyBucketCount)(0L),
  gateWaitMs: Long = 0,
  spacingWaitMs: Long = 0,
  activeMs: Long = 0,
  throttledMs: Long = 0,
  cacheHits: Long = 0,
  cacheRevalidations: Long = 0,
  cacheMisses: Long = 0,
  cacheUnserved: Long = 0
) {
  def incRequests: ClientStatsAccumulator          = copy(requests = requests + 1)
  def incSuccesses: ClientStatsAccumulator         = copy(successes = successes + 1)
  def incFailures: ClientStatsAccumulator          = copy(failures = failures + 1)
  def incConnectionErrors: ClientStatsAccumulator  = copy(connectionErrors = connectionErrors + 1)
  def incAttempts: ClientStatsAccumulator          = copy(attempts = attempts + 1)
  def incError429: ClientStatsAccumulator          = copy(errors429 = errors429 + 1)
  def incCf403: ClientStatsAccumulator             = copy(errorsCf403 = errorsCf403 + 1)
  def incCacheHit: ClientStatsAccumulator          = copy(cacheHits = cacheHits + 1)
  def incCacheRevalidation: ClientStatsAccumulator = copy(cacheRevalidations = cacheRevalidations + 1)
  def incCacheMiss: ClientStatsAccumulator         = copy(cacheMisses = cacheMisses + 1)

  /** A cache entry already counted as served could not actually be served, forcing a network refetch.
    *
    * The reconciling term for the optimistic `cacheHits` / `cacheRevalidations`: genuinely-served entries are
    * `cacheHits + cacheRevalidations - cacheUnserved`, but only if each result's `getValue` is forced at most once,
    * which nothing enforces. Read it as an estimate, not an identity — and see
    * `docs/adr/0007-response-caching-in-postgres.md` for why the counter stays additive rather than retracting.
    */
  def incCacheUnserved: ClientStatsAccumulator = copy(cacheUnserved = cacheUnserved + 1)

  /** True if this session did anything worth persisting. `requests` covers every network request
    * (cacheMisses and cacheRevalidations both ride along with `incRequests`); `cacheHits` catches the one case
    * where a session did only Fresh max-age hits and never touched the network.
    */
  def hasActivity: Boolean = requests > 0 || cacheHits > 0

  def updatePeak(n: Int): ClientStatsAccumulator       = copy(peakConcurrent = peakConcurrent.max(n))
  def addGateWait(ms: Long): ClientStatsAccumulator    = copy(gateWaitMs = gateWaitMs + ms)
  def addSpacingWait(ms: Long): ClientStatsAccumulator = copy(spacingWaitMs = spacingWaitMs + ms)
  def addActiveMs(ms: Long): ClientStatsAccumulator    = copy(activeMs = activeMs + ms)

  /** Record a pause after a refusal, whole as it begins. */
  def addPause(ms: Long): ClientStatsAccumulator =
    copy(throttleDowns = throttleDowns + 1, throttledMs = throttledMs + ms)

  /** Record a non-rate-limit error. 429s go through `incError429` and Cloudflare 403s through `incCf403`;
    * everything else (plain 403, 5xx, a 404 carrying an internal-error body) is counted here. A reported-not-found
    * 404 is not an error at all — it returns `FetchResult.Missing` and counts as a completed exchange (#234).
    */
  def incErrorOther: ClientStatsAccumulator =
    copy(errorsOther = errorsOther + 1)

  /** Record one response latency.
    *
    * The series changes meaning at #216 — earlier rows include our own storage write, later rows do not — and
    * nothing in `client_stats` marks the break, so a regression straddling it is suspect.
    */
  def recordLatency(ms: Long): ClientStatsAccumulator = {
    val idx = ClientStatsAccumulator.LatencyBuckets.indexWhere(ms < _) match {
      case -1 => ClientStatsAccumulator.LatencyBuckets.length
      case i  => i
    }
    copy(
      latencyMinMs = latencyMinMs.min(ms),
      latencyMaxMs = latencyMaxMs.max(ms),
      latencySumMs = latencySumMs + ms,
      latencyCount = latencyCount + 1,
      latencyBuckets = latencyBuckets.updated(idx, latencyBuckets(idx) + 1)
    )
  }

  def toClientStats(
    sessionId: String,
    appLabel: String,
    startedAt: Instant,
    completedAt: Instant,
    configId: Long,
    pacer: RequestPacer
  ): ClientStats = {
    val minDisplay  = if (latencyMinMs == Long.MaxValue) 0L else latencyMinMs
    val meanLatency = if (latencyCount > 0) latencySumMs / latencyCount else 0L
    ClientStats(
      sessionId = sessionId,
      appLabel = appLabel,
      configId = configId,
      startedAt = startedAt,
      completedAt = completedAt,
      requests = requests,
      successes = successes,
      failures = failures,
      attempts = attempts,
      errors429 = errors429,
      errorsCf403 = errorsCf403,
      errorsOther = errorsOther,
      connectionErrors = connectionErrors,
      throttleDowns = throttleDowns,
      throttledMs = throttledMs,
      oneAtATimeMs = pacer.serialMs(completedAt.toEpochMilli),
      peakConcurrent = peakConcurrent,
      allowedPerMinuteOption = pacer.paceOption.flatMap(_.allowedOption),
      spacingMsOption = pacer.paceOption.map(_.spacingMs.round),
      pacedAtOption = pacer.paceOption.map(pace => Instant.ofEpochMilli(pace.measuredAt)),
      activeMs = activeMs,
      gateWaitMs = gateWaitMs,
      spacingWaitMs = spacingWaitMs,
      latencyMinMs = minDisplay,
      latencyMaxMs = latencyMaxMs,
      latencyMeanMs = meanLatency,
      latencyBucket0To50 = latencyBuckets(0),
      latencyBucket50To100 = latencyBuckets(1),
      latencyBucket100To200 = latencyBuckets(2),
      latencyBucket200To500 = latencyBuckets(3),
      latencyBucket500To1000 = latencyBuckets(4),
      latencyBucket1000Plus = latencyBuckets(5),
      cacheHits = cacheHits,
      cacheRevalidations = cacheRevalidations,
      cacheMisses = cacheMisses,
      cacheUnserved = cacheUnserved
    )
  }

  def summary: String = {
    val retries        = attempts - requests
    val meanLatency    = if (latencyCount > 0) latencySumMs / latencyCount else 0L
    val minDisplay     = if (latencyMinMs == Long.MaxValue) 0L else latencyMinMs
    val failedSuffix   = if (failures > 0) s" ($failures failed)" else ""
    val retrySuffix    = if (retries > 0) s", $retries retries" else ""
    val throttleSuffix = if (throttleDowns > 0) s", $throttleDowns pauses" else ""
    val latencySuffix =
      if (latencyCount > 0) s", latency min/mean/max = $minDisplay/$meanLatency/${latencyMaxMs}ms" else ""
    val overheadParts = List(
      Option.when(gateWaitMs > 0)(s"gate=${gateWaitMs}ms"),
      Option.when(spacingWaitMs > 0)(s"spacing=${spacingWaitMs}ms"),
      Option.when(throttledMs > 0)(s"paused=${throttledMs}ms")
    ).flatten
    val overheadSuffix = if (overheadParts.nonEmpty) s", overhead ${overheadParts.mkString(", ")}" else ""
    val unservedSuffix = if (cacheUnserved > 0) s" / $cacheUnserved unserved" else ""
    val cacheSuffix =
      if (cacheHits > 0 || cacheRevalidations > 0 || cacheMisses > 0 || cacheUnserved > 0)
        s", cache: $cacheHits hits / $cacheRevalidations revalidated / $cacheMisses misses$unservedSuffix"
      else ""
    s"API stats: $requests requests$failedSuffix$retrySuffix$throttleSuffix$latencySuffix$overheadSuffix$cacheSuffix"
  }
}

private[ccas] object ClientStatsAccumulator {

  /** Upper-exclusive boundaries for latency histogram buckets, in milliseconds. A latency < 50 lands in bucket 0, a
    * latency in [50, 100) lands in bucket 1, etc. Values >= 1000 land in the final overflow bucket.
    */
  private val LatencyBuckets: Array[Long] = Array(50, 100, 200, 500, 1000)

  /** Bucket count: one per boundary plus an overflow bucket for values >= the largest boundary. */
  private val LatencyBucketCount: Int = LatencyBuckets.length + 1
}
