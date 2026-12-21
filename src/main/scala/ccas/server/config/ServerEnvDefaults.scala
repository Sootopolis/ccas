package ccas.server.config

import scala.jdk.CollectionConverters.*

import com.typesafe.config.{
  Config as TypesafeConfig,
  ConfigFactory,
  ConfigList,
  ConfigParseOptions,
  ConfigResolveOptions,
  ConfigValue
}
import zio.{UIO, ZIO}

import ccas.server.jobs.JobRunner
import ccas.utils.client.BodyStore

/** What each [[ServerEnvKeys]] key is when nothing sets it, read from the shipped `application.conf`, or from the code
  * for the few that default there, so that no default is written down twice.
  */
final class ServerEnvDefaults private (values: Map[String, String]) {

  /** The default of `key`, as `ccas config set` would take it; `None` for a key with none, or one not registered. */
  def of(key: String): Option[String] = values.get(key)
}

object ServerEnvDefaults {

  private val NoEnvironment = ConfigResolveOptions.defaults().setUseSystemEnvironment(false)

  /** Dies when `application.conf` can't be read: it ships inside the jar, so that is a broken build. */
  val load: UIO[ServerEnvDefaults] =
    ZIO.attemptBlocking {
      // A missing resource is an empty config by default, which would report every setting as having no default.
      val mustExist = ConfigParseOptions.defaults().setAllowMissing(false)
      from(ConfigFactory.parseResources("application.conf", mustExist))
    }.orDie

  /** The defaults in `parsed`, an `application.conf` not yet resolved, and those in code. */
  private[ccas] def from(parsed: TypesafeConfig): ServerEnvDefaults = {
    val inFile = shippedValues(parsed).view.mapValues(shown).filter { case (_, value) => value.trim.nonEmpty }.toMap
    new ServerEnvDefaults(inCode ++ inFile)
  }

  /** The value `parsed` gives each key's setting with no environment, for the keys it gives one. */
  private[ccas] def shippedValues(parsed: TypesafeConfig): Map[String, ConfigValue] = {
    // Every key set to its own name, so a resolved value says which key reaches that path. Layered over the file, not
    // passed to `resolveWith`, which can't resolve an `x = 6` / `x = ${?VAR}` pair from a separate source.
    val ownNames = ConfigFactory.parseMap(ServerEnvKeys.all.map(key => key.name -> key.name).toMap.asJava)
    val reached  = entries(ownNames.withFallback(parsed).resolve(NoEnvironment))
    val defaults = entries(parsed.resolve(NoEnvironment))
    for {
      (path, value) <- reached
      key           <- ServerEnvKeys.byName(value.unwrapped.toString)
      default       <- defaults.get(path)
    } yield key.name -> default
  }

  private def entries(config: TypesafeConfig): Map[String, ConfigValue] =
    config.entrySet.asScala.map(entry => entry.getKey -> entry.getValue).toMap

  // Settings reads a comma-separated string as a list, and would not read `[2,4]` as one.
  private def shown(value: ConfigValue): String = value match {
    case list: ConfigList => list.unwrapped.asScala.mkString(",")
    case single           => single.unwrapped.toString
  }

  // A directory that can't be resolved, for a user with no home, has no default to show.
  private def inCode: Map[String, String] = {
    val directories = for {
      dir  <- List(JobRunner.LogDir, BodyStore.FsRoot)
      path <- dir.fromEnvironment(None).toOption
    } yield dir.overrideVar -> path.toString
    val timeouts = List(
      "CCAS_BODY_STORE_READ_TIMEOUT_MS"  -> BodyStore.DefaultReadTimeoutMs,
      "CCAS_BODY_STORE_WRITE_TIMEOUT_MS" -> BodyStore.DefaultWriteTimeoutMs,
      "CCAS_R2_CONNECT_TIMEOUT_MS"       -> BodyStore.DefaultS3ConnectTimeoutMs,
      "CCAS_R2_SOCKET_TIMEOUT_MS"        -> BodyStore.DefaultS3SocketTimeoutMs
    ).map { case (key, millis) => key -> millis.toString }
    (directories ++ timeouts).toMap
  }
}
