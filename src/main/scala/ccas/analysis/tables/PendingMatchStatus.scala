package ccas.analysis.tables

import ccas.utils.sql.EnumSql

enum PendingMatchStatus {
  case New          // discovered but not yet attempted
  case ApiError     // fetch from Chess.com API failed
  case Unidentified // match data saved but source club not found in either team
  case BoardsRead   // match page failed, so results came from its boards; the page is still to be read
}

object PendingMatchStatus extends EnumSql[PendingMatchStatus]
