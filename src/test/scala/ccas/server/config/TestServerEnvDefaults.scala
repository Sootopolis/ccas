package ccas.server.config

import com.typesafe.config.ConfigFactory
import zio.test.{assertTrue, Spec, ZIOSpecDefault}

import ccas.ShippedConfig
import ccas.ShippedConfig.NoEnvironment
import ccas.utils.client.ChessComClient.ChessComClientConfig
import ccas.utils.config.Settings

/** Tests [[ServerEnvDefaults]] on the shipped `application.conf`. */
object TestServerEnvDefaults extends ZIOSpecDefault {

  // What the operator must supply, or may leave out, with no default either way.
  private val WithoutDefault = Set(
    "CCAS_CONTACT_EMAIL",
    "DATABASE_URL",
    "DB_HOST",
    "DB_PORT",
    "DB_NAME",
    "DB_USER",
    "DB_PASSWORD",
    "DB_SCHEMA",
    "CCAS_R2_ENDPOINT",
    "CCAS_R2_BUCKET",
    "CCAS_R2_ACCESS_KEY",
    "CCAS_R2_SECRET_KEY"
  )

  override def spec: Spec[Any, Throwable] = suite("TestServerEnvDefaults")(
    test("every known key either has a default or is listed as having none") {
      ShippedConfig.parsed.map { config =>
        val defaults = ServerEnvDefaults.from(config)
        val without  = ServerEnvKeys.all.map(_.name).filter(defaults.of(_).isEmpty).toSet
        assertTrue(without == WithoutDefault)
      }
    },
    test("each default is the value the shipped application.conf resolves to with no environment") {
      for {
        defaults <- ShippedConfig.parsed.map(ServerEnvDefaults.from)
        resolved <- ShippedConfig.resolved
      } yield assertTrue(
        defaults.of("SERVER_PORT").contains(resolved.getString("server.port")),
        defaults.of("DB_POOL_MAX").contains(resolved.getString("database.pool.maximumPoolSize")),
        defaults.of("DB_POOL_CONNECTION_TEST_QUERY").contains(resolved.getString("database.pool.connectionTestQuery")),
        defaults
          .of("CHESS_COM_API_FAILURE_THRESHOLD")
          .contains(resolved.getString("chess-com-client.failure-threshold")),
        defaults.of("SCHEDULER_HISTORY_ENABLED").contains(resolved.getString("scheduler.defaults.history.enabled"))
      )
    },
    test("a default can be given to ccas config set as printed, lists included") {
      for {
        config <- ShippedConfig.parsed
        defaults = ServerEnvDefaults.from(config)
        // Each printed default given back as its variable, a string, as the environment and ccas.env hand it over.
        setAsPrinted = ServerEnvKeys.all.flatMap(key => defaults.of(key.name).map(key.name -> _)).foldLeft(config) {
          case (acc, (key, value)) =>
            ConfigFactory.parseString(s"$key = ${zio.json.ast.Json.Str(value)}").withFallback(acc)
        }
        asShipped <- Settings.from(config.resolve(NoEnvironment)).section[ChessComClientConfig]("chess-com-client")
        asSet <- Settings.from(setAsPrinted.resolve(NoEnvironment)).section[ChessComClientConfig]("chess-com-client")
      } yield assertTrue(asSet == asShipped)
    },
    test("a default ignores the process environment and system properties, which carry ccas.env") {
      // Both are set in any JVM, so a default read through either would not be 8080.
      val config = ConfigFactory.parseString("""
        server.port = 8080
        server.port = ${?PATH}
        server.port = ${?java.version}
        server.port = ${?SERVER_PORT}
      """)
      assertTrue(
        sys.env.contains("PATH"),
        ServerEnvDefaults.from(config).of("SERVER_PORT").contains("8080")
      )
    }
  )
}
