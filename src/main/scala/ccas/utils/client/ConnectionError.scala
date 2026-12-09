package ccas.utils.client

import java.io.IOException

import io.netty.handler.codec.PrematureChannelClosureException
import io.netty.handler.timeout.ReadTimeoutException

import ccas.utils.json.JsonDecodingException

/** Single authority for what counts as a transient connection / network error from the Chess.com client's transport.
  *
  * Type-based: `UnknownHostException` (DNS) and every other `IOException` subtype (`ConnectException`,
  * `SocketException`, …) plus Netty's `PrematureChannelClosureException` and `ReadTimeoutException` count;
  * HTTP-status and JSON-decode errors do not. The two Netty cases both need explicit entries
  * because each extends `RuntimeException` (via `CodecException` / `ChannelException`), not `IOException`, so the
  * `IOException` case below does not cover them. If a connection error ever surfaces as another non-`IOException`
  * type, add a case here.
  *
  * This predicate is internal to the client: it drives both `retryConnectionSchedule` (what to retry) and the final
  * "I retried and the network is still down" decision in `withRetries` (what to wrap as
  * [[ChessComUnavailableException]]). Application code never re-classifies raw throwables.
  */
object ConnectionError {

  def isConnectionError(e: Throwable): Boolean = e match {
    case _: HttpStatusException   => false // HTTP status codes are an answer from the origin, not a network fault
    case _: JsonDecodingException => false // we reached the origin; the body just didn't parse
    case _: IOException           => true  // UnknownHostException (DNS), ConnectException, SocketException, …
    case _: PrematureChannelClosureException => true // Netty mid-request channel close (not an IOException)
    case _: ReadTimeoutException =>
      true // Netty read-timeout: idleTimeout's ReadTimeoutHandler fired (not an IOException)
    case _ => false
  }
}
