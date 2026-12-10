package ccas.utils.client

import java.net.UnknownHostException
import java.sql.SQLException

import zio.{RIO, ZIO}
import zio.http.URL
import zio.test.{assertTrue, Spec, ZIOSpecDefault}

/** Unit contract for the `swallowRecoveryErrors` extension (issue #119): an outage, a defect, passes through and stops
  * the run; a database error fails (#593); expected HTTP errors and any other unexpected error resolve to `None`;
  * success passes through unchanged.
  */
object TestRecoveryErrors extends ZIOSpecDefault {

  private val url: URL = URL.decode("http://test.example.com/x").toOption.get

  override def spec: Spec[Any, Throwable] = suite("TestRecoveryErrors")(
    test("an outage passes through swallowRecoveryErrors") {
      val outage                     = new ChessComUnavailableException(new UnknownHostException("down"))
      val eff: RIO[Any, Option[Int]] = ZIO.die(outage)
      eff.swallowRecoveryErrors("ctx").exit.map { exit =>
        assertTrue(exit.causeOption.flatMap(ChessComUnavailableException.in).contains(outage))
      }
    },
    test("HttpStatusException → None (expected, silent)") {
      val eff: RIO[Any, Option[Int]] = ZIO.fail(HttpStatusException(500, url, "boom"))
      eff.swallowRecoveryErrors("ctx").map(r => assertTrue(r.isEmpty))
    },
    test("ReportedNotFound (404) → None") {
      val eff: RIO[Any, Option[Int]] = ZIO.fail(ReportedNotFound(url, "not found.\""))
      eff.swallowRecoveryErrors("ctx").map(r => assertTrue(r.isEmpty))
    },
    test("a database error fails rather than reading as no answer") {
      val error                      = new SQLException("connection lost")
      val eff: RIO[Any, Option[Int]] = ZIO.fail(error)
      eff.swallowRecoveryErrors("ctx").exit.map { exit =>
        assertTrue(exit.causeOption.flatMap(_.failureOption).contains(error))
      }
    },
    test("other Throwable (decode) → None (debug-logged)") {
      val eff: RIO[Any, Option[Int]] = ZIO.fail(new RuntimeException("decode boom"))
      eff.swallowRecoveryErrors("ctx").map(r => assertTrue(r.isEmpty))
    },
    test("success passes through") {
      val eff: RIO[Any, Option[Int]] = ZIO.some(5)
      eff.swallowRecoveryErrors("ctx").map(r => assertTrue(r.contains(5)))
    }
  )
}
