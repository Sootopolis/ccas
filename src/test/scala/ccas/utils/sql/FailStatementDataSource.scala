package ccas.utils.sql

import java.sql.{Connection, PreparedStatement, SQLException}
import java.util.concurrent.atomic.AtomicBoolean
import javax.sql.DataSource

import zio.durationInt

import ccas.utils.sql.JdbcProxies.{invoke, preparesMatching, proxy}

/** DataSource wrapper whose first execution of a statement `matches` picks throws a non-transient SQLException, where
  * a real constraint or connection error would surface: a database failure at one write, with every read and write
  * before it going through.
  */
private[ccas] class FailStatementDataSource(delegate: DataSource, matches: String => Boolean)
    extends DelegatingDataSource(delegate) {
  private val failed = new AtomicBoolean(false)

  /** Whether the failure has been thrown, so a test can tell it reached the statement it names. */
  def fired: Boolean = failed.get

  override def getConnection: Connection = {
    val connection = delegate.getConnection
    proxy[Connection] { (method, args) =>
      invoke(connection, method, args) match {
        case statement: PreparedStatement if preparesMatching(method, args, matches) => failingOnExecute(statement)
        case result                                                                  => result
      }
    }
  }

  private def failingOnExecute(statement: PreparedStatement): PreparedStatement =
    proxy[PreparedStatement] { (method, args) =>
      if (method.getName.startsWith("execute") && failed.compareAndSet(false, true)) {
        throw new SQLException("injected failure", "23505")
      } else { invoke(statement, method, args) }
    }
}

private[ccas] object FailStatementDataSource {

  /** A client on `base`'s database whose first execution of a statement `matches` picks fails, and its data source. */
  def rig(base: PostgresClient, matches: String => Boolean): (PostgresClient, FailStatementDataSource) = {
    val failDs = new FailStatementDataSource(base.dataSource, matches)
    val client = PostgresClient.fromDataSource(dataSource = failDs, retryBaseDelay = 10.millis, retryMaxRetries = 3)
    (client, failDs)
  }
}
