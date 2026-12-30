package ccas.utils.client

import java.util.concurrent.TimeoutException

import zio.{Cause, Duration}

import ccas.utils.errors.safeMessage

/** Chess.com cannot serve us, not one resource: a connection / network error that survives the connection-retry
  * schedule (~7s by default), a streak of 5xx across different URLs ([[ServerErrorStreak]]), or every request refused
  * for `max-block-minutes`. The error that ended it is preserved as the cause, and every attempt is recorded verbatim in
  * `api_fetch_failure` before the wrap. A web request, which can't wait as long as a job, also takes a slow answer for
  * one ([[ChessComClient.promptly]]).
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

  /** Chess.com has refused every request for `blockedFor`, the last with `last`. */
  def refusing(blockedFor: Duration, last: HttpStatusException): ChessComUnavailableException =
    new ChessComUnavailableException(
      s"Chess.com has refused every request for ${ChessComClient.rounded(blockedFor.toMillis)} (last: ${last.getMessage})",
      last
    )

  /** Nothing came back within `patience`. While Chess.com refuses us, the pause that is left says when to try again. */
  def tooSlow(patience: Duration, pauseLeftOption: Option[Duration]): ChessComUnavailableException = {
    val reason = pauseLeftOption match {
      case Some(left) => s"Chess.com is refusing our requests for now; try again in ${(left.toMillis + 999) / 1000} s"
      case None       => s"Couldn't get an answer from Chess.com within ${patience.toSeconds} s; try again shortly"
    }
    new ChessComUnavailableException(reason, new TimeoutException(s"no answer within ${patience.toSeconds} s"))
  }

  /** The outage `cause` died of, if it did. */
  def in(cause: Cause[Any]): Option[ChessComUnavailableException] =
    cause.defects.collectFirst { case outage: ChessComUnavailableException => outage }
}
