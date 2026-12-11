package ccas.utils.sql

import java.sql.{Connection, PreparedStatement}
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import javax.sql.DataSource

import zio.durationInt

import ccas.utils.sql.JdbcProxies.{invoke, preparesMatching, proxy}

/** DataSource wrapper that holds the first statement `matches` picks at `at`, so a test can run other work in the
  * window: before the statement runs, once it has run, or once the transaction that ran it has committed. The hold
  * opens `reached`, and lasts until the test opens `release`.
  */
private[ccas] class HoldDataSource(delegate: DataSource, matches: String => Boolean, at: HoldDataSource.At)
    extends DelegatingDataSource(delegate) {
  val reached          = new CountDownLatch(1)
  val release          = new CountDownLatch(1)
  private val heldOnce = new AtomicBoolean(false)

  // Bounded, so a test that never releases fails rather than hanging the suite on a held connection.
  private def hold(): Unit =
    if (heldOnce.compareAndSet(false, true)) {
      reached.countDown()
      if (!release.await(30, TimeUnit.SECONDS)) { throw new IllegalStateException("hold never released") }
    }

  override def getConnection: Connection = {
    val connection = delegate.getConnection
    val ranTarget  = new AtomicBoolean(false)
    proxy[Connection] { (method, args) =>
      val target = preparesMatching(method, args, matches)
      if (target) { ranTarget.set(true) }
      (invoke(connection, method, args), at) match {
        case (statement: PreparedStatement, HoldDataSource.At.BeforeExecute | HoldDataSource.At.AfterExecute)
            if target =>
          holdingOnExecute(statement)
        case (result, HoldDataSource.At.AfterCommit) if method.getName == "commit" && ranTarget.get =>
          hold()
          result
        case (result, _) => result
      }
    }
  }

  private def holdingOnExecute(statement: PreparedStatement): PreparedStatement =
    proxy[PreparedStatement] { (method, args) =>
      val executes = method.getName.startsWith("execute")
      if (executes && at == HoldDataSource.At.BeforeExecute) { hold() }
      val result = invoke(statement, method, args)
      if (executes && at == HoldDataSource.At.AfterExecute) { hold() }
      result
    }
}

private[ccas] object HoldDataSource {

  enum At {
    case BeforeExecute, AfterExecute, AfterCommit
  }

  /** A client on `base`'s database that holds the first statement `matches` picks at `at`, and its data source. */
  def rig(base: PostgresClient, matches: String => Boolean, at: At): (PostgresClient, HoldDataSource) = {
    val holdDs = new HoldDataSource(base.dataSource, matches, at)
    val client = PostgresClient.fromDataSource(dataSource = holdDs, retryBaseDelay = 10.millis, retryMaxRetries = 3)
    (client, holdDs)
  }
}
