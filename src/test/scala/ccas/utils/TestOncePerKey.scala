package ccas.utils

import java.net.UnknownHostException

import zio.{Promise, Ref, ZIO}
import zio.test.{assertTrue, Spec, ZIOSpecDefault}

import ccas.utils.client.{ChessComUnavailableException, TestChessComClientSupport}

object TestOncePerKey extends ZIOSpecDefault {

  private val makeCache = Ref.make(Map.empty[String, Promise[Throwable, Int]])

  override def spec: Spec[Any, Throwable] = suite("TestOncePerKey")(
    test("fibers asking for the same key share one run of its effect") {
      for {
        cache   <- makeCache
        runs    <- Ref.make(0)
        release <- Promise.make[Nothing, Unit]
        effect = runs.update(_ + 1) *> release.await.as(7)
        first  <- OncePerKey(cache, "k")(effect).fork
        _      <- cache.get.repeatUntil(_.contains("k"))
        second <- OncePerKey(cache, "k")(effect).fork
        _      <- release.succeed(())
        a      <- first.join
        b      <- second.join
        count  <- runs.get
      } yield assertTrue(a == 7, b == 7, count == 1)
    },
    test("a fiber asking for a key whose effect died of an outage dies of it too, rather than waiting for ever") {
      val outage = new ChessComUnavailableException(new UnknownHostException("down"))
      for {
        cache <- makeCache
        owner <- OncePerKey(cache, "k")(ZIO.die(outage)).exit
        // Checked first, since asking again of a key never completed would hang the suite.
        done  <- cache.get.flatMap(_("k").isDone)
        later <- ZIO.when(done)(OncePerKey(cache, "k")(ZIO.succeed(1)).exit)
      } yield assertTrue(
        TestChessComClientSupport.isOutage(owner),
        done,
        later.exists(TestChessComClientSupport.isOutage)
      )
    },
    test("a key whose effect was only interrupted runs again for the next fiber to ask") {
      for {
        cache   <- makeCache
        started <- Promise.make[Nothing, Unit]
        owner   <- OncePerKey(cache, "k")(started.succeed(()) *> ZIO.never).fork
        _       <- started.await
        _       <- owner.interrupt
        later   <- OncePerKey(cache, "k")(ZIO.succeed(2))
      } yield assertTrue(later == 2)
    }
  )
}
