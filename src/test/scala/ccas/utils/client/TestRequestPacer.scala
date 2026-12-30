package ccas.utils.client

import zio.*
import zio.test.*

import ccas.ShippedConfig
import ccas.utils.client.ChessComClient.ChessComClientConfig
import ccas.utils.client.PacerSimulation.{Outcome, RateLimited, Server, Shared}
import ccas.utils.client.RequestPacer.{Pace, Turn, Verdict}
import ccas.utils.config.Settings

object TestRequestPacer extends ZIOSpecDefault {

  private val Minimum: Long = 120
  private val Minute: Long  = 60_000

  private val shipped = RequestPacer.Settings(
    minSpacingMs = Minimum,
    maxInFlight = 16,
    hold = 30.minutes,
    maxBlock = 30.minutes,
    serialAfterRefusals = 4
  )

  private val fresh = RequestPacer.start(shipped)

  /** `count` requests answered over the minute up to `until`, the last at `until` itself. */
  private def answering(pacer: RequestPacer, count: Int, until: Long): RequestPacer =
    (1 to count).foldLeft(pacer) { (acc, i) =>
      val at = until - (count - i) * (Minute / count)
      acc.answered(sentAt = at, now = at)._2
    }

  private def refusedAt(pacer: RequestPacer, at: Long): RequestPacer = pacer.refused(sentAt = at - 1, now = at)._2

  /** Refused at each of `times`, with a request answered a second before each but the first. */
  private def refusedAtEach(times: Long*): RequestPacer =
    times.foldLeft(fresh) { (acc, at) =>
      val answered = if (acc.pauseOption.isEmpty) acc else acc.answered(at - 1_000, at - 1_000)._2
      refusedAt(answered, at)
    }

  /** Refused four times in a run, the fourth at 9 minutes. */
  private val droppedToOne = refusedAtEach(1 * Minute, 3 * Minute, 5 * Minute, 9 * Minute)

  override def spec: Spec[Any, Throwable] = suite("TestRequestPacer")(
    suitePace,
    suitePause,
    suiteInFlight,
    suiteSimulated
  )

  private def suitePace = suite("pace")(
    test("a refusal sets the spacing from what got through in the last minute") {
      val at    = 10 * Minute
      val pacer = refusedAt(answering(fresh, 150, at - 1), at)
      assertTrue(pacer.spacingMs(at) == 420.0, pacer.paceOption.flatMap(_.allowedOption).contains(150))
    },
    test("answers older than a minute are not counted") {
      val at    = 10 * Minute
      val early = answering(fresh, 200, at - Minute)
      val pacer = refusedAt(answering(early, 100, at - 1), at)
      assertTrue(pacer.paceOption.flatMap(_.allowedOption).contains(100))
    },
    test("with too little traffic to measure, a refusal lengthens the spacing by a quarter") {
      val at    = 10 * Minute
      val pacer = refusedAt(answering(fresh, 59, at - 1), at)
      assertTrue(pacer.spacingMs(at) == 150.0, pacer.paceOption.exists(_.allowedOption.isEmpty))
    },
    test("a refusal never shortens the spacing") {
      val at      = 10 * Minute
      val slow    = refusedAt(answering(fresh, 60, at - 1), at)
      val later   = at + 5 * Minute
      val counted = refusedAt(answering(slow, 300, later - 1), later)
      val guessed = refusedAt(slow.answered(later - 1, later - 1)._2, later)
      assertTrue(slow.spacingMs(at) == 1050.0, counted.spacingMs(later) == 1050.0, guessed.spacingMs(later) == 1050.0)
    },
    test("the spacing holds, then shortens by 5% a minute, never below the minimum") {
      val at    = 10 * Minute
      val pacer = refusedAt(answering(fresh, 150, at - 1), at)
      assertTrue(
        pacer.spacingMs(at + 30 * Minute) == 420.0,
        math.abs(pacer.spacingMs(at + 31 * Minute) - 399.0) < 1e-6,
        pacer.spacingMs(at + 120 * Minute) == Minimum.toDouble,
        !pacer.isSlowed(at + 120 * Minute)
      )
    },
    test("the hold starts when the block ends, for the pace and for one request at a time") {
      val at       = 10 * Minute
      val oneAtOne = RequestPacer.start(shipped.copy(serialAfterRefusals = 1))
      val blocked  = refusedAt(answering(oneAtOne, 150, at - 1), at)
      // Refused all along, 25 minutes in all.
      val stillBlocked = (1 to 25).foldLeft(blocked)((acc, i) => refusedAt(acc, at + i * Minute))
      val ended        = at + 26 * Minute
      val pacer        = stillBlocked.answered(ended - 1, ended)._2
      assertTrue(
        pacer.spacingMs(ended + 30 * Minute) == 420.0,
        pacer.inFlight(ended + 30 * Minute - 1) == 1,
        pacer.inFlight(ended + 30 * Minute) == 2,
        pacer.serialMs(ended) == stillBlocked.serialMs(ended),
        pacer.serialMs(ended + 5 * Minute) == 31 * Minute
      )
    },
    test("a challenge's block leaves the hold of an earlier pace as it was") {
      val at         = 10 * Minute
      val paced      = refusedAt(answering(fresh, 150, at - 1), at).answered(at + 10_000, at + 10_000)._2
      val challenged = paced.challenged(at + 5 * Minute - 1, at + 5 * Minute)._2
      val ended      = at + 6 * Minute
      assertTrue(challenged.answered(ended - 1, ended)._2.paceOption == paced.paceOption)
    },
    test("a minimum of 0 keeps spacing off") {
      val at     = 10 * Minute
      val pacer  = RequestPacer.start(shipped.copy(minSpacingMs = 0))
      val paused = refusedAt(answering(pacer, 150, at - 1), at)
      assertTrue(paused.spacingMs(at) == 0.0, paused.pauseLeftMs(at).contains(10_000L))
    },
    test("a pace taken up from another session is as old as its measurement, and never from the future") {
      val at      = 100 * Minute
      val resumed = fresh.resumed(Pace(Some(150), 420.0, at - 31 * Minute), at)
      val ahead   = fresh.resumed(Pace(Some(150), 420.0, at + 90 * Minute), at)
      assertTrue(
        math.abs(resumed.spacingMs(at) - 399.0) < 1e-6,
        ahead.paceOption.map(_.measuredAt).contains(at)
      )
    },
    test("a request waits until the spacing since the last one has passed") {
      assertTrue(
        fresh.turn(now = 1_000, lastSentOption = None, active = 0) == Turn.Go,
        fresh.turn(now = 1_000, lastSentOption = Some(950), active = 0) == Turn.Spaced(70),
        fresh.turn(now = 1_000, lastSentOption = Some(880), active = 0) == Turn.Go
      )
    }
  )

  private def suitePause = suite("pause")(
    test("pauses double from 10 s to 60 s, and start again at 10 s once something gets through") {
      val times = List(0L, 10_000L, 30_000L, 70_000L, 130_000L).map(_ + Minute)
      val (blocked, verdicts) = times.foldLeft((fresh, Vector.empty[Verdict])) { case ((pacer, seen), at) =>
        val (verdict, next) = pacer.refused(sentAt = at, now = at)
        (next, seen :+ verdict)
      }
      val (endedOption, open) = blocked.answered(sentAt = 200_000, now = 200_100)
      assertTrue(
        verdicts == Vector(
          Verdict.NewBlock(10_000),
          Verdict.StillBlocked(20_000),
          Verdict.StillBlocked(40_000),
          Verdict.StillBlocked(60_000),
          Verdict.StillBlocked(60_000)
        ),
        endedOption.contains(200_100 - Minute),
        open.refused(sentAt = 201_000, now = 201_100)._1 == Verdict.NewBlock(10_000)
      )
    },
    test("nothing is sent during a pause") {
      val pacer = refusedAt(fresh, Minute)
      assertTrue(
        pacer.turn(Minute + 4_000, None, active = 0) == Turn.Paused(6_000),
        pacer.turn(Minute + 10_000, None, active = 0) == Turn.Go
      )
    },
    test("refusals of requests sent before a pause count once") {
      val paused          = refusedAt(fresh, Minute)
      val (verdict, next) = paused.refused(sentAt = Minute - 100, now = Minute + 100)
      assertTrue(verdict == Verdict.Stale, next == paused)
    },
    test("an answer to a request sent before a pause does not end the block") {
      val paused              = refusedAt(fresh, Minute)
      val (endedOption, next) = paused.answered(sentAt = Minute - 100, now = Minute + 100)
      assertTrue(endedOption.isEmpty, next.refused(Minute + 10_000, Minute + 10_100)._1 == Verdict.StillBlocked(20_000))
    },
    test("an answer overtaken by a refusal still ends the block") {
      val blocked             = refusedAt(fresh, Minute)
      val (_, again)          = blocked.refused(sentAt = Minute + 10_200, now = Minute + 10_300)
      val (endedOption, next) = again.answered(sentAt = Minute + 10_000, now = Minute + 11_000)
      assertTrue(
        endedOption.contains(11_000L),
        next.pauseLeftMs(Minute + 11_000).contains(19_300L),
        next.refused(Minute + 31_000, Minute + 31_100)._1 == Verdict.NewBlock(10_000)
      )
    },
    test("a Cloudflare challenge pauses without changing the spacing, and counts towards no run") {
      val at               = 10 * Minute
      val (verdict, pacer) = answering(fresh, 150, at - 1).challenged(at - 1, at)
      val challengedAgainAndAgain = (1 to 5).foldLeft(pacer) { (acc, i) =>
        val next = at + i * Minute
        acc.answered(next - 1_000, next - 1_000)._2.challenged(next - 1, next)._2
      }
      assertTrue(
        verdict == Verdict.NewBlock(10_000),
        pacer.pauseLeftMs(at).contains(10_000L),
        challengedAgainAndAgain.spacingMs(at + 5 * Minute) == Minimum.toDouble,
        challengedAgainAndAgain.inFlight(at + 5 * Minute) == 16
      )
    },
    test("a block is too long once nothing has been answered for the time set") {
      val times = Iterator.iterate(Minute)(_ + Minute).takeWhile(_ <= 31 * Minute).toList
      val verdicts = times
        .scanLeft((fresh, Verdict.Stale: Verdict)) { case ((pacer, _), at) => pacer.refused(at, at).swap }
        .map(_._2)
        .drop(1)
      assertTrue(
        !verdicts.init.exists(_.isInstanceOf[Verdict.BlockedTooLong]),
        verdicts.last == Verdict.BlockedTooLong(30 * Minute, 60_000)
      )
    },
    test("a block nobody has tested for 10 minutes is not carried on") {
      val paused = refusedAt(fresh, Minute)
      val later  = 8 * 60 * Minute
      assertTrue(
        paused.refused(later, later + 100)._1 == Verdict.NewBlock(10_000),
        paused.answered(later, later + 100)._1.isEmpty
      )
    }
  )

  private def suiteInFlight = suite("requests in flight")(
    test("a fourth refusal in a run drops to one request at a time, and a third does not") {
      val third  = refusedAtEach(1 * Minute, 3 * Minute, 5 * Minute)
      val fourth = droppedToOne
      assertTrue(third.inFlight(5 * Minute) == 16, fourth.inFlight(9 * Minute) == 1)
    },
    test("refusals more than 10 minutes apart are not a run") {
      val pacer = refusedAtEach(1 * Minute, 3 * Minute, 5 * Minute, 16 * Minute)
      assertTrue(pacer.inFlight(16 * Minute) == 16)
    },
    test("the refusals that drop to one are a setting: 1 at the first, 0 never") {
      def after(setting: Int, refusals: Int) = {
        val start = RequestPacer.start(shipped.copy(serialAfterRefusals = setting))
        (1 to refusals).foldLeft(start) { (acc, i) =>
          refusedAt(acc.answered(i * Minute - 1_000, i * Minute - 1_000)._2, i * Minute)
        }.inFlight(refusals * Minute)
      }
      assertTrue(after(setting = 1, refusals = 1) == 1, after(setting = 0, refusals = 9) == 16)
    },
    test("after the hold, requests in flight double each minute up to the cap, and only then does the pace quicken") {
      val pacer   = droppedToOne
      val held    = 39 * Minute
      val spacing = pacer.spacingMs(9 * Minute)
      assertTrue(
        List(-1L, 0L, Minute, 2 * Minute, 3 * Minute).map(ms => pacer.inFlight(held + ms)) == List(1, 2, 4, 8, 16),
        pacer.spacingMs(held + 4 * Minute) == spacing,
        pacer.spacingMs(held + 5 * Minute) < spacing
      )
    },
    test("a cap that is not a power of two is reached, not passed") {
      val capped = RequestPacer.start(shipped.copy(maxInFlight = 5, serialAfterRefusals = 1))
      val pacer  = refusedAt(capped, Minute)
      assertTrue((0 to 3).map(m => pacer.inFlight((31 + m) * Minute)).toList == List(2, 4, 5, 5))
    },
    test("a refusal while requests in flight are growing goes back to one") {
      val serial = droppedToOne
      val at     = 40 * Minute + 30_000
      val again  = refusedAt(serial.answered(at - 1_000, at - 1_000)._2, at)
      assertTrue(serial.inFlight(at) == 4, again.inFlight(at) == 1, again.inFlight(at + 29 * Minute) == 1)
    },
    test("a refusal once requests in flight have recovered measures the limit and starts a new run") {
      val serial = droppedToOne
      val at     = 45 * Minute
      val again  = refusedAt(answering(serial, 150, at - 1), at)
      assertTrue(again.inFlight(at) == 16, again.spacingMs(at) == 420.0)
    },
    test("a request waits for a slot while as many are in flight as allowed") {
      val serial = droppedToOne
      val at     = 10 * Minute
      assertTrue(
        fresh.turn(at, None, active = 15) == Turn.Go,
        fresh.turn(at, None, active = 16) == Turn.Full,
        serial.turn(at, None, active = 1) == Turn.Full
      )
    },
    test("time at one request at a time adds up over several drops, and stops at the hold") {
      val first  = droppedToOne
      val second = refusedAt(first.answered(19 * Minute - 1_000, 19 * Minute - 1_000)._2, 19 * Minute)
      assertTrue(
        first.serialMs(14 * Minute) == 5 * Minute,
        first.serialMs(200 * Minute) == 30 * Minute,
        second.serialMs(20 * Minute) == 11 * Minute
      )
    }
  )

  // About a full ClubData sweep: 13,723 clubs, and a match list for 83% of them.
  private val Sweep: Int = 25_000

  private def paced(
    server: Server,
    count: Int,
    settings: RequestPacer.Settings = shipped,
    slowerByMs: Long = 0,
    workers: Int = PacerSimulation.Workers
  ): Outcome = PacerSimulation.run(server, count, settings, slowerByMs, workers)

  private def perMinute(limit: Int, blockMs: Long): Server = RateLimited(_ => limit, Minute, blockMs)

  private def suiteSimulated = suite("against a limiter")(
    test("the settings simulated are the ones that ship") {
      for {
        resolved <- ShippedConfig.resolved
        shipping <- Settings.from(resolved).section[ChessComClientConfig]("chess-com-client").map(_.toThrottleConfig)
      } yield assertTrue(shipping.pacing == shipped, shipping.max429Retries == PacerSimulation.Retries)
    },
    test("a sweep that meets no limit runs at the minimum spacing") {
      val outcome = paced(perMinute(500, 0), Sweep)
      assertTrue(outcome.refused == 0, outcome.minutes < 51)
    },
    test("against 300 requests a minute, under 1% are refused and none is lost") {
      val outcome = paced(perMinute(300, 0), Sweep)
      assertTrue(outcome.refusedShare < 0.01, outcome.lost == 0, outcome.minutes < 95, !outcome.serial)
    },
    test("against 150 a minute with one-minute blocks, under 1% are refused and none is lost") {
      val outcome = paced(perMinute(150, Minute), Sweep)
      assertTrue(outcome.refusedShare < 0.01, outcome.lost == 0, outcome.minutes < 200)
    },
    test("a limit that rises during a sweep is found again") {
      val outcome = paced(RateLimited(now => if (now < 45 * Minute) 150 else 300, Minute, Minute), Sweep)
      assertTrue(outcome.lost == 0, outcome.minutes < 140)
    },
    test("limits counted over other windows, and five-minute blocks, lose nothing") {
      val servers = List(
        "25 per 10 s, one-minute blocks"   -> RateLimited(_ => 25, 10_000, Minute),
        "50 per 10 s"                      -> RateLimited(_ => 50, 10_000, 0),
        "750 per 5 minutes, minute blocks" -> RateLimited(_ => 750, 5 * Minute, Minute),
        "150 a minute, five-minute blocks" -> perMinute(150, 5 * Minute)
      )
      servers.map { (name, server) =>
        val outcome = paced(server, Sweep / 2)
        assertTrue(outcome.lost == 0, outcome.refusedShare < 0.01, !outcome.outage).label(name)
      }.reduce(_ && _)
    },
    test("a job that sends one request at a time loses nothing to one-minute blocks") {
      val outcome = paced(perMinute(150, Minute), Sweep / 4, workers = 1)
      assertTrue(outcome.refused > 0, outcome.lost == 0, outcome.refusedShare < 0.01)
    },
    test("another client on our address that takes a third of the limit costs no request") {
      val outcome = paced(Shared(perMinute(150, Minute), everyMs = 1_200), Sweep / 4)
      assertTrue(outcome.refused > 0, outcome.lost == 0, outcome.refusedShare < 0.02, !outcome.outage)
    },
    test("against a server that refuses parallel requests, no request is lost, and one at a time is what saves it") {
      val serial: Server = (_, active) => active == 0
      val kept           = paced(serial, Sweep / 4)
      val never          = paced(serial, Sweep / 4, shipped.copy(serialAfterRefusals = 0))
      assertTrue(kept.lost == 0, kept.refusedShare < 0.01, kept.minutes < never.minutes * 0.6)
    },
    test("a limit on requests in flight is not taken for an outage, though refusals overtake the answers") {
      val outcome = paced((_, active) => active < 2, Sweep / 4, slowerByMs = 1_000)
      assertTrue(!outcome.outage, outcome.lost == 0)
    },
    test("a 20-minute block loses nothing, and one of an hour ends the run") {
      def blockedFor(minutes: Int): Server = (now, _) => now < 10 * Minute || now >= (10 + minutes) * Minute
      val short                            = paced(blockedFor(20), Sweep / 4)
      val long                             = paced(blockedFor(60), Sweep / 4)
      assertTrue(short.lost == 0, !short.outage, long.outage, long.lost == 0)
    }
  )
}
