package ccas.server.jobs

/** Upper bounds on job options, applied by `JobOptions` whichever way the job was submitted. */
object JobCaps {

  /** Cap on a recruitment run's candidate target — bounds API usage per run. */
  val MaxTarget: Int = 40

  /** Cap on a recruitment run's wall-clock time limit (minutes) — keeps individual jobs bounded. */
  val MaxTimeLimitMinutes: Int = 30

  /** Cap on how far back a recruitment run counts earlier invites (hours). */
  val MaxLookbackHours: Int = 168

  /** How many of the most recent jobs the server lists, so the most `ccas jobs --limit` can show. */
  val RecentJobsListed: Int = 50
}
