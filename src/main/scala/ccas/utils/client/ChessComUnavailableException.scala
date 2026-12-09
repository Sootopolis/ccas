package ccas.utils.client

import zio.Cause

import ccas.utils.errors.safeMessage

/** Chess.com cannot serve us, not one resource: a connection / network error that survives the connection-retry
  * schedule (~7s by default), or a streak of 5xx across different URLs ([[ServerErrorStreak]]). The error that ended it
  * is preserved as the cause, and every attempt is recorded verbatim in `api_fetch_failure` before the wrap.
  *
  * The client raises it as a defect, outside the typed error channel, so no `catchAll`, `ignore` or `either` on a
  * fetch path can take it for one item's failure: the run stops unless code reads the whole `Cause`, which only a
  * boundary should (docs/adr/0034-an-outage-stops-a-run-outside-the-error-channel.md).
  */
final class ChessComUnavailableException(message: String, cause: Throwable) extends Exception(message, cause) {
  def this(cause: Throwable) = this(s"Network unavailable: ${cause.safeMessage}", cause)
}

object ChessComUnavailableException {

  /** The outage a [[ServerErrorStreak]] of `urls` different URLs declared, at the 5xx that completed it. */
  def serverErrors(urls: Int, last: HttpStatusException): ChessComUnavailableException =
    new ChessComUnavailableException(
      s"Chess.com is failing: $urls different URLs answered 5xx in a row (last: ${last.getMessage})",
      last
    )

  /** The outage `cause` died of, if it did. */
  def in(cause: Cause[Any]): Option[ChessComUnavailableException] =
    cause.defects.collectFirst { case outage: ChessComUnavailableException => outage }
}
