package ccas.utils.client

import java.sql.SQLException

import zio.{RIO, ZIO}

import ccas.utils.errors.safeMessage

/** Recovery-internal swallow for tiered rename / slug resolution: a tier whose resource cannot answer yields `None`,
  * so the caller's original 404 stands. An outage is a defect, so it passes through and stops the run. The tier
  * design is `docs/adr/0010-rename-recovery-for-usernames-and-club-slugs.md` (tombstones superseded).
  *
  *   - [[HttpStatusException]] — `None`, silently (cancelled match, missing tournament, intermittent 5xx).
  *   - `SQLException` — fails: our own database not answering says nothing about the name (#593).
  *   - anything else (decode) — debug-log for triage, then `None`.
  */
extension [R, A](self: RIO[R, Option[A]])
  def swallowRecoveryErrors(context: String): RIO[R, Option[A]] =
    self.catchAll {
      case _: HttpStatusException => ZIO.none
      case e: SQLException        => ZIO.fail(e)
      case e                      => ZIO.logDebug(s"  recovery internal error ($context): ${e.safeMessage}").as(None)
    }
