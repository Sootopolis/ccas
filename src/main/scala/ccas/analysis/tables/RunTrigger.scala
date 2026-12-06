package ccas.analysis.tables

import ccas.utils.sql.EnumSql

// What initiated an app run or job execution.
enum RunTrigger {
  case Cli        // a run from an app's own main; #506 removed the mains, but stored rows keep it
  case Api        // one-off request to the server REST API
  case Scheduled  // triggered by the JobScheduler on a recurring schedule
  case FollowUp   // auto-triggered after another job completes (e.g. MatchRef after Recruitment)
  case Dependency // run as a step of a job, e.g. the reconcile History, Recruitment and a date-range report start with
}

object RunTrigger extends EnumSql[RunTrigger]
