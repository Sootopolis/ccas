package ccas.utils.sql

import java.sql.{Connection, PreparedStatement, SQLException}
import java.util.concurrent.atomic.AtomicBoolean
import javax.sql.DataSource

import zio.durationInt

import ccas.utils.sql.FailStatementDataSource.Stage
import ccas.utils.sql.JdbcProxies.{invoke, preparesMatching, proxy}

/** DataSource wrapper that throws a SQLException with `sqlState` the first time a statement `matches` picks reaches
  * `stage`: a database failure at one statement, with every read and write before it going through.
  */
private[ccas] class FailStatementDataSource(
  delegate: DataSource,
  matches: String => Boolean,
  stage: Stage,
  sqlState: String
) extends DelegatingDataSource(delegate) {
  private val failed = new AtomicBoolean(false)

  /** Whether the failure has been thrown, so a test can tell it reached the statement it names. */
  def fired: Boolean = failed.get

  override def getConnection: Connection = {
    val connection = delegate.getConnection
    proxy[Connection] { (method, args) =>
      if (preparesMatching(method, args, matches)) {
        stage match {
          case Stage.Prepare => failOnce(invoke(connection, method, args))
          case Stage.Execute =>
            invoke(connection, method, args) match {
              case statement: PreparedStatement => failingOnExecute(statement)
              case result                       => result
            }
        }
      } else { invoke(connection, method, args) }
    }
  }

  private def failOnce(otherwise: => AnyRef): AnyRef =
    if (failed.compareAndSet(false, true)) { throw new SQLException("injected failure", sqlState) }
    else { otherwise }

  private def failingOnExecute(statement: PreparedStatement): PreparedStatement =
    proxy[PreparedStatement] { (method, args) =>
      if (method.getName.startsWith("execute")) { failOnce(invoke(statement, method, args)) }
      else { invoke(statement, method, args) }
    }
}

private[ccas] object FailStatementDataSource {

  /** Where the failure is thrown: from `Connection.prepareStatement`, or from the prepared statement's execution. */
  enum Stage {
    case Prepare, Execute
  }

  /** A client on `base`'s database whose first statement `matches` picks fails at `stage`, and its data source. */
  def rig(
    base: PostgresClient,
    matches: String => Boolean,
    stage: Stage,
    sqlState: String
  ): (PostgresClient, FailStatementDataSource) = {
    val failDs = new FailStatementDataSource(base.dataSource, matches, stage, sqlState)
    val client = PostgresClient.fromDataSource(dataSource = failDs, retryBaseDelay = 10.millis, retryMaxRetries = 3)
    (client, failDs)
  }
}
