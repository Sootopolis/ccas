package ccas.utils.client

import zio.{RIO, ZIO}

import ccas.utils.errors.safeMessage

/** Typed contract error surfaced by `ChessComClient` when Chess.com cannot serve us, not one resource: a connection /
  * network error that survives the connection-retry schedule (~7s by default), or a streak of 5xx across different
  * URLs ([[ServerErrorStreak]]). The error that ended it is preserved as the cause (and every attempt is recorded
  * verbatim in `api_fetch_failure` before the wrap), so telemetry keeps the real type while callers get a single type
  * to match on. The name predates the 5xx case (#579).
  *
  * Apps match this type to react to a systemic outage (abort, flush partial-but-valid data, log, …); only the client
  * decides when to throw it.
  */
final class NetworkUnavailableException(message: String, cause: Throwable) extends Exception(message, cause) {
  def this(cause: Throwable) = this(s"Network unavailable: ${cause.safeMessage}", cause)
}

object NetworkUnavailableException {

  /** The outage a [[ServerErrorStreak]] of `urls` different URLs declared, at the 5xx that completed it. */
  def serverErrors(urls: Int, last: HttpStatusException): NetworkUnavailableException =
    new NetworkUnavailableException(
      s"Chess.com is failing: $urls different URLs answered 5xx in a row (last: ${last.getMessage})",
      last
    )

  /** For use in a `foldZIO` / `catchAll` error arm: re-raise a systemic [[NetworkUnavailableException]] so the run
    * aborts; otherwise run `recover`. Per-resource swallow-sites (a failed-URL record, a `NotFound`, …) call this so a
    * network outage that reaches a deeper fetch isn't masked as ordinary per-resource state. Keyed on the caught error
    * — not the whole effect — so it never intercepts failures from the success path (DB writes, verification, …).
    * Shared across apps; only the client throws the type, every consumer reuses this guard.
    */
  def recoverUnless[R, A](error: Throwable)(recover: => RIO[R, A]): RIO[R, A] =
    error match {
      case e: NetworkUnavailableException => ZIO.fail(e)
      case _                              => recover
    }
}

/** Recovery-internal swallow for tiered rename / slug resolution: a tier's own failure must never replace the
  * caller's original 404, but a systemic outage must still abort the run rather than record a bogus skip (#119).
  * The tier design is `docs/adr/0010-rename-recovery-for-usernames-and-club-slugs.md` (tombstones superseded).
  *
  *   - [[NetworkUnavailableException]] — re-raise (systemic outage, abort the run).
  *   - [[HttpStatusException]] — `None`, silently (cancelled match, missing tournament, intermittent 5xx).
  *   - anything else (DB / decode) — debug-log for triage, then `None`.
  */
extension [R, A](self: RIO[R, Option[A]])
  def swallowRecoveryErrors(context: String): RIO[R, Option[A]] =
    self.catchAll {
      case e: NetworkUnavailableException => ZIO.fail(e)
      case _: HttpStatusException         => ZIO.none
      case e => ZIO.logDebug(s"  recovery internal error ($context): ${e.safeMessage}").as(None)
    }
