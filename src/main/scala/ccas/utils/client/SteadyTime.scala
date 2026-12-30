package ccas.utils.client

/** The computer's time, except that it never goes back. If the clock were set back during a pause, the pause would last
  * until the clock had caught up, and refusals would seem to be of requests sent before it. Not `System.nanoTime`: that
  * stands still while a Mac sleeps, when pauses should run out.
  *
  * @param latest
  *   the latest the clock has read
  * @param aheadMs
  *   how far this time is ahead of the clock, from the times the clock was set back
  */
private[client] final case class SteadyTime(latest: Long, aheadMs: Long) {

  /** The time now that the clock reads `clock`. */
  def read(clock: Long): (Long, SteadyTime) = {
    val backMs = latest - clock
    val next =
      if (backMs <= 0) { copy(latest = clock) }
      else if (backMs < SteadyTime.LeastStepMs) { this }
      else { SteadyTime(clock, aheadMs + backMs) }
    (next.latest + next.aheadMs, next)
  }
}

private[client] object SteadyTime {

  /** Fibres that read the clock together can report out of order. Counting that as a step would add up. */
  private val LeastStepMs: Long = 1_000

  val start: SteadyTime = SteadyTime(latest = 0, aheadMs = 0)
}
