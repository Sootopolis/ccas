package ccas.utils.sql

import java.sql.{Connection, SQLException}
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource

import zio.durationInt

/** DataSource wrapper that throws a SQLException on the first call to `getConnection`, then delegates. */
private[ccas] class FailOnceDataSource(delegate: DataSource, transient: Boolean)
    extends DelegatingDataSource(delegate) {
  val attempts       = new AtomicInteger(0)
  private val failed = new AtomicInteger(0)

  override def getConnection: Connection = {
    attempts.incrementAndGet()
    if (failed.getAndIncrement() == 0) {
      val state = if (transient) "08006" else "23505"
      throw new SQLException("injected failure", state)
    }
    delegate.getConnection
  }
}

private[ccas] object FailOnceDataSource {

  /** A client on `base`'s database whose first connection fails, and the data source that counts its attempts. */
  def rig(base: PostgresClient, transient: Boolean): (PostgresClient, FailOnceDataSource) = {
    val failDs = new FailOnceDataSource(base.dataSource, transient)
    val client = PostgresClient.fromDataSource(dataSource = failDs, retryBaseDelay = 10.millis, retryMaxRetries = 3)
    (client, failDs)
  }
}
