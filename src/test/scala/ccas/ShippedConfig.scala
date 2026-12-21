package ccas

import java.io.File

import com.typesafe.config.{Config as TypesafeConfig, ConfigFactory, ConfigParseOptions, ConfigResolveOptions}
import zio.{Task, ZIO}

/** The `application.conf` that ships, read as a file: on the test classpath the resource of that name is the test
  * config merged over it.
  */
object ShippedConfig {

  val NoEnvironment: ConfigResolveOptions = ConfigResolveOptions.defaults().setUseSystemEnvironment(false)

  // `parseFile` reads a missing file as an empty config by default, which would pass a test on nothing.
  private val MustExist = ConfigParseOptions.defaults().setAllowMissing(false)

  /** Unresolved, its `${?VAR}` substitutions still in place. */
  val parsed: Task[TypesafeConfig] =
    ZIO.attemptBlocking(ConfigFactory.parseFile(new File("src/main/resources/application.conf"), MustExist))

  /** What it says when no variable is set. */
  val resolved: Task[TypesafeConfig] = parsed.map(_.resolve(NoEnvironment))
}
