package ccas.analysis.tables

import ccas.utils.sql.EnumSql

enum RefSkipReason {
  case NoData           // no matches/tournaments found at all
  case NotFound         // 404 from Chess.com (deleted/renamed account), or a name now another club's
  case IdMismatch       // player ID verification failed
  case ResolutionFailed // had candidates but none resolved
  case ApiError         // transient API error

  /** Whether the skip came from reading the subject's listings and finding nothing usable in them. */
  def readListings: Boolean = this == NoData || this == ResolutionFailed
}

object RefSkipReason extends EnumSql[RefSkipReason]

case class SkipCount(reason: RefSkipReason, count: Long)
