package ccas.utils

import zio.{Promise, Ref, ZIO}

/** One run of `effect` per key, shared by every fiber that asks for the key while `cache` lives: concurrent fibers
  * resolving the same match, club or player share one fetch. The promise is completed with whatever exit the effect
  * reaches, a defect included, so no fiber waits for ever on a key whose effect died (ADR 0034). An effect that was
  * only interrupted interrupts its waiters but leaves the key, so the next fiber to ask runs it again.
  */
object OncePerKey {

  def apply[R, K, A](cache: Ref[Map[K, Promise[Throwable, A]]], key: K)(
    effect: ZIO[R, Throwable, A]
  ): ZIO[R, Throwable, A] =
    // Uninterruptible between claiming the key and watching the effect's exit, so a claimed key is always completed.
    ZIO.uninterruptibleMask { restore =>
      for {
        promise <- Promise.make[Throwable, A]
        action <- cache.modify { m =>
          m.get(key) match {
            case Some(existing) => (restore(existing.await), m)
            case None =>
              val run = restore(effect).onExit { exit =>
                ZIO.whenDiscard(exit.causeOption.exists(_.isInterruptedOnly))(cache.update(_ - key)) *>
                  promise.done(exit)
              }
              (run, m + (key -> promise))
          }
        }
        result <- action
      } yield result
    }
}
