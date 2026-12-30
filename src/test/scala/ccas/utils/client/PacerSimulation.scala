package ccas.utils.client

import scala.annotation.tailrec
import scala.util.Random

import ccas.utils.client.RequestPacer.{Turn, Verdict}

/** Runs [[RequestPacer]] against a limiter in simulated time, so that a sweep of hours is checked in milliseconds. It
  * paces and retries as [[ChessComClient]] does, on the figures measured in December 2026 (#763): 18 workers, answers
  * of 220 ms at the median, and limits that Cloudflare enforces a few seconds late.
  */
object PacerSimulation {

  /** Whether the request sent at `now`, with `active` others in flight, is answered. */
  trait Server {
    def answers(now: Long, active: Int): Boolean
  }

  /** `limit(now)` requests in any `windowMs`, counted 4 s late. The next is refused, and for `blockMs` after it
    * everything is.
    */
  final class RateLimited(limit: Long => Int, windowMs: Long, blockMs: Long) extends Server {
    private var accepted     = Vector.empty[Long]
    private var blockedUntil = 0L

    def answers(now: Long, active: Int): Boolean = {
      accepted = accepted.dropWhile(_ <= now - windowMs - CountedLateMs)
      if (now < blockedUntil) { false }
      else if (accepted.count(_ <= now - CountedLateMs) >= limit(now)) {
        if (blockMs > 0) {
          blockedUntil = now + blockMs
          accepted = Vector.empty
        }
        false
      } else {
        accepted = accepted :+ now
        true
      }
    }
  }

  /** `server`, with another client on our address that sends a request every `everyMs`, answered or not. */
  final class Shared(server: Server, everyMs: Long) extends Server {
    private var nextOther = 0L

    def answers(now: Long, active: Int): Boolean = {
      while (nextOther <= now) {
        server.answers(nextOther, active)
        nextOther += everyMs
      }
      server.answers(now, active)
    }
  }

  /** @param lost
    *   requests that failed after their retries
    * @param serial
    *   whether refusals ever dropped the client to one request at a time
    */
  final case class Outcome(
    minutes: Double,
    attempts: Int,
    refused: Int,
    lost: Int,
    outage: Boolean,
    serial: Boolean
  ) {
    def refusedShare: Double = refused.toDouble / attempts
  }

  /** Sends `count` requests, `workers` at a time at most, until each is answered or lost, or the pacer calls an outage. */
  def run(
    server: Server,
    count: Int,
    settings: RequestPacer.Settings,
    slowerByMs: Long,
    workers: Int
  ): Outcome = {
    val random = Random(7)
    @tailrec
    def step(at: State): Outcome = {
      val started = (workers - at.waiting.size - at.flying.size).min(at.unsent).max(0)
      val queue   = at.waiting ++ Vector.fill(started)(Retries)
      val state   = at.copy(waiting = queue, unsent = at.unsent - started)
      val nextEnd = state.flying.map(_.endsAt).minOption.getOrElse(Long.MaxValue)
      if (state.sum.outage || (queue.isEmpty && state.flying.isEmpty)) {
        state.sum.copy(minutes = state.now / 60_000.0)
      } else if (nextEnd <= state.now) { step(state.ended(state.flying.minBy(_.endsAt))) }
      else {
        val turn = if (queue.isEmpty) Turn.Full else state.pacer.turn(state.now, state.lastOption, state.flying.size)
        turn match {
          case Turn.Go =>
            val answered = server.answers(state.now, state.flying.size)
            val takes =
              if (answered) { (220 * math.exp(0.6 * random.nextGaussian())).toLong + slowerByMs }
              else { 150L }
            step(state.sent(answered, takes.max(1)))
          case Turn.Paused(ms) => step(state.copy(now = (state.now + ms + TimerMs).min(nextEnd)))
          case Turn.Spaced(ms) => step(state.copy(now = (state.now + ms + TimerMs).min(nextEnd)))
          case Turn.Full       => step(state.copy(now = nextEnd))
        }
      }
    }
    step(
      State(
        now = 0,
        pacer = RequestPacer.start(settings),
        lastOption = None,
        waiting = Vector.empty,
        unsent = count,
        flying = Vector.empty,
        sum = Outcome(minutes = 0, attempts = 0, refused = 0, lost = 0, outage = false, serial = false)
      )
    )
  }

  private final case class InFlight(retriesLeft: Int, sentAt: Long, endsAt: Long, answered: Boolean)

  /** @param waiting
    *   the retries left of each request a worker holds and hasn't sent
    */
  private final case class State(
    now: Long,
    pacer: RequestPacer,
    lastOption: Option[Long],
    waiting: Vector[Int],
    unsent: Int,
    flying: Vector[InFlight],
    sum: Outcome
  ) {
    def sent(answered: Boolean, takes: Long): State =
      copy(
        lastOption = Some(now),
        waiting = waiting.tail,
        flying = flying :+ InFlight(waiting.head, now, now + takes, answered),
        sum = sum.copy(attempts = sum.attempts + 1)
      )

    def ended(request: InFlight): State = {
      val rest = copy(flying = flying.filterNot(_ eq request))
      if (request.answered) { rest.copy(pacer = pacer.answered(request.sentAt, now)._2) }
      else {
        val (verdict, next) = pacer.refused(request.sentAt, now)
        val refused         = rest.copy(pacer = next, sum = sum.copy(refused = sum.refused + 1))
        verdict match {
          case _: Verdict.BlockedTooLong => refused.copy(sum = refused.sum.copy(outage = true))
          case _: Verdict.NewBlock       => refused.newBlock(request.retriesLeft)
          case _                         => refused.copy(waiting = waiting :+ request.retriesLeft)
        }
      }
    }

    private def newBlock(retriesLeft: Int): State = {
      val noted = sum.copy(serial = sum.serial || pacer.inFlight(now) == 1)
      if (retriesLeft == 0) { copy(sum = noted.copy(lost = noted.lost + 1)) }
      else { copy(waiting = waiting :+ (retriesLeft - 1), sum = noted) }
    }
  }

  val Retries: Int = 5

  val Workers: Int = 18

  private val CountedLateMs: Long = 4_000

  /** How late a timer wakes, about: a request goes out this much after its turn came. */
  private val TimerMs: Long = 2
}
