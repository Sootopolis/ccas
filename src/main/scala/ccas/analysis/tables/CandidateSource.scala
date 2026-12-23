package ccas.analysis.tables

import ccas.utils.sql.EnumSql

/** Where a run found a candidate, in the order a run draws on them (ADR 0041). Stored by case name, so renaming a case
  * is a data migration.
  */
enum CandidateSource(val label: String) {
  case HeldOver               extends CandidateSource("held over from earlier runs")
  case SourceClub             extends CandidateSource("members of source clubs")
  case CheckedPlayerOpponent  extends CandidateSource("opponents of players checked")
  case StartingPlayerOpponent extends CandidateSource("opponents of starting players")
  case FinishedMatchOpponent  extends CandidateSource("opponents in finished matches")

  /** Whether its candidates are opponents, whose rating was known to suit the criteria before any request. */
  def givesOpponents: Boolean = this match {
    case HeldOver | SourceClub                                                  => false
    case CheckedPlayerOpponent | StartingPlayerOpponent | FinishedMatchOpponent => true
  }
}

object CandidateSource extends EnumSql[CandidateSource]
