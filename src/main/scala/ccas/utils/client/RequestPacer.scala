package ccas.utils.client

import zio.Duration

/** When the next Chess.com request may go out. A refusal is taken as a measurement: what was answered in the minute
  * before it is the limit, and the pace, the pauses and the requests in flight follow from that.
  *
  * Pure, and worked out for the time asked about, so nothing has to run for a pause to end or for the pace to recover.
  * Times are epoch milliseconds. Why it measures, and where the constants come from:
  * `docs/adr/0043-a-refusal-measures-the-limit.md`.
  *
  * @param pauseOption
  *   the last pause, kept once it is over: a refusal of a request sent before it says nothing new
  * @param blockedSinceOption
  *   the first refusal since a request was last answered
  * @param refusalsInRun
  *   refusals that each came within 10 minutes of the last block's end, up to the one that set the pace
  * @param droppedToOne
  *   whether the refusal that set the pace also dropped the client to one request at a time
  * @param earlierSerialMs
  *   time spent at one request at a time before that refusal
  * @param answers
  *   when each request answered in the last minute was answered
  */
private[ccas] final case class RequestPacer(
  settings: RequestPacer.Settings,
  paceOption: Option[RequestPacer.Pace],
  pauseOption: Option[RequestPacer.Pause],
  blockedSinceOption: Option[Long],
  refusalsInRun: Int,
  droppedToOne: Boolean,
  earlierSerialMs: Long,
  answers: Vector[Long]
) {
  import RequestPacer.*

  /** Whether a request may go out at `now`, with `active` in flight, and if not, what it waits for. */
  def turn(now: Long, lastSentOption: Option[Long], active: Int): Turn =
    pauseLeftMs(now) match {
      case Some(left) => Turn.Paused(left)
      case None =>
        val wait = lastSentOption.fold(0L)(_ + spacingMs(now).toLong - now)
        if (active >= inFlight(now)) Turn.Full else if (wait > 0) Turn.Spaced(wait) else Turn.Go
    }

  def pauseLeftMs(now: Long): Option[Long] = pauseOption.map(_.until - now).filter(_ > 0)

  /** The least time between two requests. A minimum of 0 turns spacing off. */
  def spacingMs(now: Long): Double =
    paceOption.filter(_ => settings.minSpacingMs > 0).fold(settings.minSpacingMs.toDouble) { pace =>
      // Requests in flight recover first, so that a refusal shows which of the two brought it.
      val regrowthMs  = if (droppedToOne) settings.doublings * MinuteMs else 0L
      val quickenedMs = (now - pace.measuredAt - settings.hold.toMillis - regrowthMs).max(0L)
      (pace.spacingMs * math.pow(QuickeningPerMinute, quickenedMs.toDouble / MinuteMs)).max(
        settings.minSpacingMs.toDouble
      )
    }

  /** The most requests in flight: the setting, except from a drop to one until it has doubled back. */
  def inFlight(now: Long): Int =
    serialSinceOption.fold(settings.maxInFlight) { since =>
      val sinceHold = now - since - settings.hold.toMillis
      if (sinceHold < 0) { 1 }
      else { (1L << (sinceHold / MinuteMs + 1).min(30L)).min(settings.maxInFlight.toLong).toInt }
    }

  /** Whether refusals still hold requests back at `now`. */
  def isSlowed(now: Long): Boolean =
    pauseLeftMs(now).isDefined || inFlight(now) < settings.maxInFlight || spacingMs(now) > settings.minSpacingMs

  /** How long the client has been held to one request at a time, in all. */
  def serialMs(now: Long): Long =
    earlierSerialMs + serialSinceOption.fold(0L)(since => (now - since).max(0L).min(settings.hold.toMillis))

  /** Chess.com answered a request, whatever the answer. Returns how long it had refused us, if this ends a block. The
    * hold of the pace that the block set starts now, or a long block would use it up while nothing was sent.
    */
  def answered(sentAt: Long, now: Long): (Option[Long], RequestPacer) = {
    // Judged by the block's start, not the last pause's: a refusal can overtake the answer to a request sent before it.
    val endedOption = openBlockOption(now).filter(sentAt > _)
    val setItsPace  = paceOption.exists(pace => endedOption.contains(pace.measuredAt))
    (
      endedOption.map(now - _),
      copy(
        paceOption = if (setItsPace) paceOption.map(_.copy(measuredAt = now)) else paceOption,
        earlierSerialMs = if (setItsPace) serialMs(now) else earlierSerialMs,
        answers = recentAnswers(now) :+ now,
        blockedSinceOption = blockedSinceOption.filter(sentAt <= _)
      )
    )
  }

  /** Chess.com refused a request for asking too much. */
  def refused(sentAt: Long, now: Long): (Verdict, RequestPacer) = judged(sentAt, now)(_.measured(now))

  /** Cloudflare challenged a request, which says nothing about how much we ask: it pauses us and no more. */
  def challenged(sentAt: Long, now: Long): (Verdict, RequestPacer) = judged(sentAt, now)(identity)

  /** Takes up a pace that another session measured. */
  def resumed(pace: Pace, now: Long): RequestPacer =
    copy(paceOption = Some(pace.copy(measuredAt = pace.measuredAt.min(now))))

  private def judged(sentAt: Long, now: Long)(onNewBlock: RequestPacer => RequestPacer): (Verdict, RequestPacer) =
    if (pauseOption.exists(sentAt <= _.from)) (Verdict.Stale, this)
    else {
      openBlockOption(now) match {
        case Some(since) =>
          val pause      = Pause(now, pauseOption.fold(FirstPauseMs)(_.ms * 2).min(LongestPauseMs))
          val blockedFor = now - since
          val verdict =
            if (blockedFor >= settings.maxBlock.toMillis) { Verdict.BlockedTooLong(blockedFor, pause.ms) }
            else { Verdict.StillBlocked(pause.ms) }
          (verdict, copy(pauseOption = Some(pause)))
        case None =>
          val pause = Pause(now, FirstPauseMs)
          (Verdict.NewBlock(pause.ms), onNewBlock(this).copy(pauseOption = Some(pause), blockedSinceOption = Some(now)))
      }
    }

  private def measured(now: Long): RequestPacer = {
    val current       = spacingMs(now)
    val allowedOption = Some(recentAnswers(now).size).filter(_ >= LeastToMeasure)
    val target = allowedOption match {
      case Some(allowed) => WindowMs.toDouble / allowed * Margin
      case None          => (current * UnmeasuredFactor).min(LongestUnmeasuredMs)
    }
    val run        = if (paceOption.exists(now - _.measuredAt < RunGapMs)) refusalsInRun + 1 else 1
    val recovering = inFlight(now) < settings.maxInFlight
    val toOne      = recovering || (settings.serialAfterRefusals > 0 && run >= settings.serialAfterRefusals)
    copy(
      paceOption = Some(Pace(allowedOption, target.max(current), now)),
      refusalsInRun = if (toOne) 0 else run,
      droppedToOne = toOne,
      earlierSerialMs = serialMs(now)
    )
  }

  /** When the client dropped to one request at a time, until a refusal starts again from the full number. */
  private def serialSinceOption: Option[Long] = paceOption.filter(_ => droppedToOne).map(_.measuredAt)

  /** When the block we are in began. Nothing asked for a while leaves its end unknown, so an old one is not carried on. */
  private def openBlockOption(now: Long): Option[Long] =
    blockedSinceOption.filter(_ => pauseOption.exists(now - _.from < RunGapMs))

  private def recentAnswers(now: Long): Vector[Long] = answers.dropWhile(_ <= now - WindowMs)
}

private[ccas] object RequestPacer {

  /** @param minSpacingMs
    *   the pace when nothing is refused; 0 turns spacing off
    * @param hold
    *   how long a measured pace, and one request at a time, are kept before they recover
    * @param maxBlock
    *   how long Chess.com may refuse everything before it counts as an outage
    * @param serialAfterRefusals
    *   how many refusals in a run drop the client to one request at a time; 0 never does
    */
  final case class Settings(
    minSpacingMs: Long,
    maxInFlight: Int,
    hold: Duration,
    maxBlock: Duration,
    serialAfterRefusals: Int
  ) {

    /** How many doublings take one request in flight to `maxInFlight`. */
    private[RequestPacer] def doublings: Long = (32 - Integer.numberOfLeadingZeros(maxInFlight - 1)).toLong
  }

  /** A pace set by a refusal. `allowedOption` is the requests answered in the minute before it, if enough to go by.
    * `measuredAt` moves on to the end of the block that the refusal began.
    */
  final case class Pace(allowedOption: Option[Int], spacingMs: Double, measuredAt: Long)

  final case class Pause(from: Long, ms: Long) {
    def until: Long = from + ms
  }

  enum Turn {
    case Go
    case Full
    case Paused(ms: Long)
    case Spaced(ms: Long)
  }

  /** What a refusal meant. */
  enum Verdict {

    /** The request went out before the last pause began, so it was refused for the same reason. */
    case Stale

    /** The first refusal since a request was answered. The only kind that counts against a request's retries. */
    case NewBlock(pauseMs: Long)

    /** Nothing has been answered since the last pause. */
    case StillBlocked(pauseMs: Long)

    /** Nothing has been answered for longer than [[Settings.maxBlock]]. */
    case BlockedTooLong(blockedMs: Long, pauseMs: Long)
  }

  def start(settings: Settings): RequestPacer =
    RequestPacer(
      settings = settings,
      paceOption = None,
      pauseOption = None,
      blockedSinceOption = None,
      refusalsInRun = 0,
      droppedToOne = false,
      earlierSerialMs = 0,
      answers = Vector.empty
    )

  private val MinuteMs: Long = 60_000

  /** The limits seen so far are per minute. */
  private val WindowMs: Long              = MinuteMs
  private val Margin: Double              = 1.05
  private val LeastToMeasure: Int         = 60
  private val UnmeasuredFactor: Double    = 1.25
  private val LongestUnmeasuredMs: Double = 1000
  private val QuickeningPerMinute: Double = 0.95
  private val FirstPauseMs: Long          = 10_000
  private val LongestPauseMs: Long        = 60_000
  private val RunGapMs: Long              = 10 * MinuteMs
}
