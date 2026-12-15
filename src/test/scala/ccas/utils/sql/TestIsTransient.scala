package ccas.utils.sql

import java.sql.{SQLException, SQLTransientConnectionException}

import zio.test.{assertTrue, Spec, ZIOSpecDefault}

object TestIsTransient extends ZIOSpecDefault {

  override def spec: Spec[Any, Nothing] = suite("PostgresClient.isTransient")(
    test("SQLState 08000 (connection_exception) is transient") {
      assertTrue(PostgresClient.isTransient(sqlEx("08000", "connection_exception")))
    },
    test("SQLState 08003 (connection_does_not_exist) is transient") {
      assertTrue(PostgresClient.isTransient(sqlEx("08003", "connection_does_not_exist")))
    },
    test("SQLState 08006 (connection_failure) is transient") {
      assertTrue(PostgresClient.isTransient(sqlEx("08006", "connection_failure")))
    },
    test("SQLState 25P03 (idle_in_transaction_session_timeout) is transient, whatever its message") {
      assertTrue(PostgresClient.isTransient(sqlEx("25P03", "idle_in_transaction_session_timeout")))
    },
    test("message containing 'terminating connection' is transient") {
      assertTrue(PostgresClient.isTransient(sqlEx(null, "terminating connection due to administrator command")))
    },
    test("message containing 'Connection is closed' is transient") {
      assertTrue(PostgresClient.isTransient(sqlEx(null, "Connection is closed")))
    },
    test("message containing 'This connection has been closed' is transient") {
      assertTrue(PostgresClient.isTransient(sqlEx(null, "This connection has been closed")))
    },
    test("Hikari pool timeout (SQLTransientConnectionException) is not transient even with an 08xxx state") {
      // Hikari stamps its pool-timeout with the last connect failure's SQLState, so the 08xxx branch would retry it.
      // Fail fast on the type so retrying doesn't just re-time-out after another connectionTimeout.
      assertTrue(
        !PostgresClient.isTransient(
          new SQLTransientConnectionException(
            "HikariPool-1 - Connection is not available, request timed out after 30000ms",
            "08001"
          )
        )
      )
    },
    test("SQLState 23505 (unique_violation) is not transient") {
      assertTrue(!PostgresClient.isTransient(sqlEx("23505", "duplicate key value violates unique constraint")))
    },
    test("SQLState 42P01 (undefined_table) is not transient") {
      assertTrue(!PostgresClient.isTransient(sqlEx("42P01", "relation does not exist")))
    },
    test("generic RuntimeException is not transient") {
      assertTrue(!PostgresClient.isTransient(new RuntimeException("something went wrong")))
    },
    test("SQLException with null state and unrelated message is not transient") {
      assertTrue(!PostgresClient.isTransient(sqlEx(null, "syntax error at position 42")))
    },
    test("SQLException with null state and null message is not transient") {
      assertTrue(!PostgresClient.isTransient(new SQLException()))
    }
  )

  private def sqlEx(state: String, message: String): SQLException =
    new SQLException(message, state)
}
