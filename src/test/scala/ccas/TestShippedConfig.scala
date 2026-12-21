package ccas

import scala.jdk.CollectionConverters.*

import com.typesafe.config.ConfigValueType
import zio.Config
import zio.test.{assertCompletes, assertTrue, Spec, ZIOSpecDefault}

import ccas.server.config.{ServerConfig, ServerEnvDefaults, ServerEnvKeys}
import ccas.server.config.ServerEnvKey.Values.Toggle
import ccas.server.scheduler.SchedulerConfig
import ccas.utils.client.BodyStore.BodyStoreConfig
import ccas.utils.client.ChessComClient.ChessComClientConfig
import ccas.utils.config.Settings
import ccas.utils.sql.DatabaseConfig

// #205 took a relative default off body-store.fs-root and left job-logs.directory's in the same file, for #344 to find
// in production. A path literal resolves against wherever the process starts, so path settings default in code.
object TestShippedConfig extends ZIOSpecDefault {

  // A key whose last word names a path, kebab or camel case: `directory`, `fs-root`, `logDir`, but not `profile`.
  private val PathSetting =
    "(?:.*[-_])?(?:dir|directory|root|path|file|folder)|.*[a-z0-9](?:Dir|Directory|Root|Path|File|Folder)".r

  override def spec: Spec[Any, Throwable] = suite("ShippedConfig")(
    // The code holds no fallback for a key the shipped file sets (#509), so each section must decode from it alone.
    test(
      "every section decodes from the shipped application.conf with no environment, so no default is needed in code"
    ) {
      for {
        resolved <- ShippedConfig.resolved
        settings = Settings.from(resolved)
        _ <- settings.section[ChessComClientConfig]("chess-com-client")
        _ <- settings.section[BodyStoreConfig]("body-store")
        _ <- settings.section[DatabaseConfig]("database")
        _ <- settings.section[SchedulerConfig]("scheduler")
        _ <- settings.section[ServerConfig]("server")
        _ <- settings.read("job-logs.directory", Config.string.optional)
      } yield assertCompletes
    },
    test(
      "no path setting in the shipped application.conf has a literal default, so none resolves against the launch directory"
    ) {
      for {
        resolved <- ShippedConfig.resolved
        literals = resolved.entrySet.asScala.map(_.getKey).filter(key => PathSetting.matches(key.split('.').last))
      } yield assertTrue(literals.isEmpty)
    },
    // `ccas config set` offers true|false for a toggle and warns on what getBoolean won't read, so a boolean setting
    // whose key isn't a toggle goes without both; #203's own list of them missed DB_TCP_KEEP_ALIVE.
    test("the toggles in ServerEnvKeys are exactly the env keys whose shipped default is a boolean") {
      for {
        parsed <- ShippedConfig.parsed
        shipped     = ServerEnvDefaults.shippedValues(parsed)
        booleanKeys = shipped.collect { case (key, value) if value.valueType == ConfigValueType.BOOLEAN => key }.toSet
        toggles     = ServerEnvKeys.all.filter(_.values == Toggle).map(_.name).toSet
      } yield assertTrue(booleanKeys.nonEmpty, booleanKeys == toggles)
    },
    // Neon suspends after 5 quiet minutes; the old defaults pinged two idle connections every 2 minutes (#420).
    test(
      "the shipped pool holds no idle connection and sends no keepalive, so an idle server lets a scale-to-zero database suspend"
    ) {
      for {
        resolved <- ShippedConfig.resolved
        pool = resolved.getConfig("database.pool")
      } yield assertTrue(
        pool.getInt("minimumIdle") == 0,
        pool.getLong("keepaliveTime") == 0L,
        pool.getLong("idleTimeout") <= 60000L
      )
    }
  )
}
