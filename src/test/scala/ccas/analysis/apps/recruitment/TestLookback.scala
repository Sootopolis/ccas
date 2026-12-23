package ccas.analysis.apps.recruitment

import java.time.Instant

import zio.test.{assertTrue, Spec, ZIOSpecDefault}

object TestLookback extends ZIOSpecDefault {

  override def spec: Spec[Any, Any] = suite("TestLookback")(
    // 29 March 2026 is 23 hours long in Europe/London, where the clock change falls at 01:00 UTC.
    test("today starts at 00:00 UTC of the day the run started, on a clock-change day too") {
      val midnight = Instant.parse("2026-03-29T00:00:00Z")
      assertTrue(
        Lookback.Today.start(Instant.parse("2026-03-29T23:59:59.999Z")) == midnight,
        Lookback.Today.start(Instant.parse("2026-03-29T00:30:00Z")) == midnight,
        Lookback.Today.start(midnight) == midnight
      )
    },
    test("N hours back starts N hours before the run did, on a whole second") {
      val runStart = Instant.parse("2026-12-23T08:00:04.468Z")
      assertTrue(Lookback.Hours(12).start(runStart) == Instant.parse("2026-12-22T20:00:04Z"))
    }
  )
}
