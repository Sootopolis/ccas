package ccas.utils.client

import zio.durationInt
import zio.test.{assertTrue, Spec, ZIOSpecDefault}

object TestRequestSpacing extends ZIOSpecDefault {

  private val Minimum = 80L

  private def after(minutes: Double): Long = (minutes * 1.minute.toMillis).toLong

  private def refusedTimes(n: Int): RequestSpacing =
    (1 to n).foldLeft(RequestSpacing.Shortest)((spacing, _) => spacing.lengthened(0, Minimum))

  override def spec: Spec[Any, Nothing] = suite("TestRequestSpacing")(
    test("it is the minimum until something is refused") {
      assertTrue(RequestSpacing.Shortest.at(after(1), Minimum) == Minimum.toDouble)
    },
    test("each refusal verdict lengthens it by a quarter") {
      assertTrue(refusedTimes(1).at(0, Minimum) == 100.0, refusedTimes(2).at(0, Minimum) == 125.0)
    },
    test("the extra halves every 7.5 minutes, and never takes it below the minimum") {
      val spacing = refusedTimes(1)
      assertTrue(
        spacing.at(after(7.5), Minimum) == 90.0,
        spacing.at(after(15), Minimum) == 85.0,
        spacing.at(after(60 * 24 * 365), Minimum) == Minimum.toDouble
      )
    },
    test("a later verdict builds on what is left of the earlier ones") {
      val spacing = refusedTimes(1).lengthened(after(7.5), Minimum)
      assertTrue(spacing.at(after(7.5), Minimum) == 112.5)
    },
    test("it never exceeds four times the minimum") {
      assertTrue(refusedTimes(50).at(0, Minimum) == 320.0)
    },
    test("a minimum of 0 keeps it off") {
      assertTrue(RequestSpacing.Shortest.lengthened(0, 0).at(0, 0) == 0.0)
    }
  )
}
