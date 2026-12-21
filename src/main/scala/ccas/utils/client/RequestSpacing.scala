package ccas.utils.client

/** The least time between two requests: `min-request-delay-ms`, plus an extra that refusals add and time takes away.
  *
  * Permits alone can't slow the client below a limit on request rate, because the delay between requests is the same at
  * every tier from the middle of the ladder up. Why it adapts, and where the three constants come from:
  * `docs/adr/0040-refusals-lengthen-the-request-spacing.md`.
  *
  * @param extraMs
  *   the extra as it stood at `since`
  */
private[client] final case class RequestSpacing(extraMs: Double, since: Long) {

  /** The spacing at `now`, worked out when asked, so nothing has to run for it to shrink. */
  def at(now: Long, minimumMs: Long): Double = {
    val halvings = (now - since).max(0L).toDouble / RequestSpacing.HalfLifeMs
    minimumMs + extraMs * math.pow(0.5, halvings)
  }

  /** One more verdict that Chess.com refuses too much. A minimum of 0 turns spacing off, and stays off. */
  def lengthened(now: Long, minimumMs: Long): RequestSpacing = {
    val longest = minimumMs * RequestSpacing.MaxMultiple
    RequestSpacing((at(now, minimumMs) * RequestSpacing.Factor).min(longest) - minimumMs, now)
  }
}

private[client] object RequestSpacing {
  val Shortest: RequestSpacing = RequestSpacing(extraMs = 0, since = 0)

  private val Factor: Double      = 1.25
  private val MaxMultiple: Double = 4
  private val HalfLifeMs: Double  = 7.5 * 60 * 1000
}
