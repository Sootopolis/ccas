package ccas.utils.client

import zio.test.*

/** What ends a streak lives in the client: `TestChessComClientThrottling`, "an answer between 5xx failures ends the
  * streak" and "a 429 or a Cloudflare challenge does not end the streak".
  */
object TestServerErrorStreak extends ZIOSpecDefault {

  /** Whether each failure, a second after the one before, completes an outage. */
  private def outages(urls: List[String]): List[Boolean] =
    urls.zipWithIndex.scanLeft(ServerErrorStreak.answered) { case (streak, (url, i)) =>
      streak.failed(url, 1_000L * (i + 1))
    }.tail.map(_.isOutage)

  override def spec: Spec[Any, Nothing] = suite("TestServerErrorStreak")(
    test("the fifth different URL to fail with a 5xx, with no answer between, is an outage") {
      assertTrue(outages((1 to 5).map(i => s"/u$i").toList) == List(false, false, false, false, true))
    },
    test("a URL failing again does not lengthen the streak") {
      assertTrue(!outages(List("/a", "/b", "/a", "/b", "/a", "/b", "/c", "/d")).contains(true))
    },
    test("a streak whose last failure is more than five minutes old starts again") {
      val fourFailed = (1 to 4).foldLeft(ServerErrorStreak.answered)((s, i) => s.failed(s"/u$i", 1_000L * i))
      val lastFailed = fourFailed.lastFailedAtMs
      val justInTime = fourFailed.failed("/u5", lastFailed + ServerErrorStreak.StaleAfterMs)
      val tooLate    = fourFailed.failed("/u5", lastFailed + ServerErrorStreak.StaleAfterMs + 1)
      assertTrue(justInTime.isOutage, !tooLate.isOutage, tooLate.urls == Set("/u5"))
    }
  )
}
