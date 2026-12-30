package ccas.utils.client

import zio.test.*

object TestSteadyTime extends ZIOSpecDefault {

  /** What the clock's `readings` give, in order. */
  private def readings(clock: Long*): List[Long] =
    clock.scanLeft((0L, SteadyTime.start)) { case ((_, time), at) => time.read(at) }.map(_._1).drop(1).toList

  override def spec: Spec[Any, Nothing] = suite("TestSteadyTime")(
    test("time follows the clock, a jump forward included") {
      assertTrue(readings(10_000, 10_005, 900_000) == List(10_000L, 10_005L, 900_000L))
    },
    test("time runs on from where it was when the clock is set back, however often") {
      assertTrue(
        readings(600_000, 300_000, 310_000, 100_000, 101_000) == List(600_000L, 600_000L, 610_000L, 610_000L, 611_000L)
      )
    },
    test("readings that arrive out of order do not add up") {
      assertTrue(readings(10_000, 9_998, 10_001, 9_999, 10_002) == List(10_000L, 10_000L, 10_001L, 10_001L, 10_002L))
    }
  )
}
