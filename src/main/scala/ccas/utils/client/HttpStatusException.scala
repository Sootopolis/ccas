package ccas.utils.client

import zio.ZIO
import zio.http.URL

class HttpStatusException(val statusCode: Int, val url: URL, val responseBody: String)
    extends Exception(s"HTTP $statusCode for: $url") {

  def isServerError: Boolean = statusCode >= 500

  /** A gateway failing to reach Chess.com, worth retrying: a 502 has hit many URLs for seconds, while every 500 we
    * hold stuck to one URL for weeks. 520 to 524 are Cloudflare's, unseen so far.
    * `docs/adr/0032-a-streak-of-server-errors-is-an-outage.md`.
    */
  def isBriefServerError: Boolean = (statusCode >= 502 && statusCode <= 504) || (statusCode >= 520 && statusCode <= 524)
}

/** A 404 whose body is the canonical Chess.com `"X \"id\" not found."` shape (across `/match`, `/player`, `/club`,
  * `/tournament`). Distinguishes server-reported "this name resolves to nothing" from transient backend failures
  * that also surface as 404 with an `"An internal error has occurred"` body (codes 0 / 3024 / 403). The body
  * substring match is sufficient until #3 lands a structured body classifier.
  *
  * Note: "reported" rather than "permanent" — per #27, a `not found` on Chess.com is timeline-unstable. Slugs and
  * usernames can flip 404→200 if the original holder renames back, or if a different account registers the freed
  * handle. Callers must treat this as "missing right now," not "missing forever."
  *
  * Usually reached as the payload of [[FetchResult.Missing]] rather than as a failure: it is raised only where a
  * caller has decided absence is an error (`get`, `foldPresentZIO`). See
  * `docs/adr/0019-a-reported-404-is-an-answer.md`.
  */
class ReportedNotFound(u: URL, b: String) extends HttpStatusException(404, u, b)

object HttpStatusException {

  /** Construct the right subclass for a non-2xx response. Used at the single classification point in
    * `ChessComClient` — which returns a [[ReportedNotFound]] as [[FetchResult.Missing]] and fails with anything
    * else — and by tests that fabricate exceptions directly.
    *
    * The match anchors on the JSON-string closing quote (`not found."`), not the bare phrase, so a body merely
    * mentioning "not found." mid-sentence won't classify. Case-sensitive on purpose: Chess.com's production wire is
    * lowercase, so loosening would mask test-fixture drift rather than catch a signal. Structured classification is
    * #3.
    *
    * `api_fetch_failure.error_type` comes from `getClass.getSimpleName`, so aggregations spanning this class's
    * introduction must treat `HttpStatusException` and `ReportedNotFound` as one shape.
    */
  def classify(statusCode: Int, url: URL, body: String): HttpStatusException =
    if (statusCode == 404 && body.contains("not found.\"")) ReportedNotFound(url, body)
    else HttpStatusException(statusCode, url, body)
}

/** Recovery for a caller whose answer to *any* 404 is the same — including the internal-error kind, which
  * [[FetchResult.Missing]] deliberately excludes. Used where one broken resource must not end a scan.
  */
extension [R, A](effect: ZIO[R, Throwable, A])
  def onNotFound[R1 <: R, A1 >: A](recover: HttpStatusException => ZIO[R1, Throwable, A1]): ZIO[R1, Throwable, A1] =
    effect.catchSome { case e: HttpStatusException if e.statusCode == 404 => recover(e) }
