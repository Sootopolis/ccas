package ccas.utils.client

/** The different URLs whose requests ended in a 5xx since Chess.com last answered, or since the streak went stale.
  * Enough of them is an outage; one URL failing again and again is a stuck endpoint. Why:
  * `docs/adr/0032-a-streak-of-server-errors-is-an-outage.md`.
  */
final case class ServerErrorStreak(urls: Set[String], lastFailedAtMs: Long) {

  /** A request to `url` ended in a 5xx at `nowMs`. */
  def failed(url: String, nowMs: Long): ServerErrorStreak = {
    val kept = if (nowMs - lastFailedAtMs > ServerErrorStreak.StaleAfterMs) Set.empty[String] else urls
    ServerErrorStreak(kept + url, nowMs)
  }

  def isOutage: Boolean = urls.size >= ServerErrorStreak.OutageUrls
}

object ServerErrorStreak {

  /** Stuck endpoints never put more than 2 different URLs into 5 minutes of production failures (2026-11-09 to 12-07). */
  val OutageUrls: Int = 5

  /** An outage fails a request at least once per retry budget (~30 s), so failures 5 minutes apart are not one: the
    * older ones say nothing about Chess.com now.
    */
  val StaleAfterMs: Long = 5L * 60 * 1000

  /** Chess.com answered: whatever was failing, it is serving again. */
  val answered: ServerErrorStreak = ServerErrorStreak(Set.empty, 0L)
}
