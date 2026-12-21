package ccas.cli

import java.nio.file.{Files, Path}

import com.typesafe.config.ConfigFactory
import zio.{ExitCode, UIO, ZIO}
import zio.http.Routes
import zio.test.{assertTrue, Spec, TestAspect, TestConsole, ZIOSpecDefault}

import ccas.server.config.{ServerEnvDefaults, ServerEnvFile}

/** Tests [[ConfigCommand]]'s handlers whole, each against a `ccas.env` in its own [[TempWiring]] directory, so what
  * they print, the exit code they return and what they leave in the file are pinned without reaching the developer's
  * own. The file model itself is [[ccas.server.config.TestServerEnvFile]]'s.
  */
object TestConfigCommand extends ZIOSpecDefault {

  private def envFile: UIO[Path] = TempWiring(Routes.empty).map(_.serverEnvFile)

  private def seeded(content: String): UIO[Path] =
    envFile.tap(file => ZIO.attemptBlocking(Files.writeString(file, content)).orDie)

  private def read(file: Path): UIO[String] = ZIO.attemptBlocking(Files.readString(file)).orDie

  private def exists(file: Path): UIO[Boolean] = ZIO.attemptBlocking(Files.exists(file)).orDie

  /** What a command printed to stdout, as lines, however many prints it took. */
  private def outLines: UIO[List[String]] = TestConsole.output.map(_.mkString.linesIterator.toList)

  // Made up, so these tests hold whatever application.conf ships.
  private val defaults = ServerEnvDefaults.from(
    ConfigFactory.parseString("""
      server { port = 1234, port = ${?SERVER_PORT} }
      pool = 5, pool = ${?DB_POOL_MAX}
    """)
  )

  private def list(file: Path, environment: Map[String, String] = Map.empty, showSecrets: Boolean = false) =
    ConfigCommand.list(file, defaults, environment)(showSecrets)

  /** The printed row of each setting, split at its column gaps. */
  private def cells: UIO[Map[String, List[String]]] =
    outLines.map(_.map(_.split(" {2,}").toList).collect { case setting :: rest => setting -> rest }.toMap)

  private val url = "jdbc:postgresql://db.example/ccas?user=admin&password=hunter2"

  // Contact email, the JDBC-URL branch, the URL, Enter for the default port, Enter to save.
  private val wizardAnswers = List("me@example.com", "1", url, "", "")

  override def spec: Spec[Any, Any] = suite("TestConfigCommand")(
    suite("get")(
      test("prints a set key's value, a secret's in full") {
        for {
          file <- seeded("DB_PASSWORD=hunter2\n")
          code <- ConfigCommand.get(file, defaults)("DB_PASSWORD")
          out  <- TestConsole.output
        } yield assertTrue(code == ExitCode.success, out == Vector("hunter2\n"))
      },
      test("a key that isn't set exits 2 and names it") {
        for {
          file <- envFile
          code <- ConfigCommand.get(file, defaults)("DB_HOST")
          err  <- TestConsole.outputErr
        } yield assertTrue(code == ExitCode(2), err == Vector("error: DB_HOST is not set in ccas.env\n"))
      },
      test("get on an unset key names its default on stderr and prints nothing to stdout") {
        for {
          file <- envFile
          code <- ConfigCommand.get(file, defaults)("SERVER_PORT")
          out  <- TestConsole.output
          err  <- TestConsole.outputErr
        } yield assertTrue(
          code == ExitCode(2),
          out.isEmpty,
          err == Vector("error: SERVER_PORT is not set in ccas.env (default 1234)\n")
        )
      }
    ),
    test("a blank key exits 2 from get, set and unset, and writes nothing") {
      for {
        file <- envFile
        codes <- ZIO.collectAll(
          List(
            ConfigCommand.get(file, defaults)("  "),
            ConfigCommand.set(file)("  ", "x"),
            ConfigCommand.unset(file)("  ")
          )
        )
        err   <- TestConsole.outputErr
        wrote <- exists(file)
      } yield assertTrue(
        codes == List.fill(3)(ExitCode(2)),
        err == Vector.fill(3)("error: key must not be blank\n"),
        !wrote
      )
    },
    suite("set")(
      test("stores the value and echoes a secret masked") {
        for {
          file   <- envFile
          code   <- ConfigCommand.set(file)("DB_PASSWORD", "hunter2")
          out    <- TestConsole.output
          stored <- ServerEnvFile.get(file, "DB_PASSWORD")
        } yield assertTrue(
          code == ExitCode.success,
          out == Vector("set DB_PASSWORD = ****\n"),
          stored.contains("hunter2")
        )
      },
      test("a blank value exits 2, points at unset, and writes nothing") {
        for {
          file  <- envFile
          code  <- ConfigCommand.set(file)("SERVER_PORT", "   ")
          err   <- TestConsole.outputErr
          wrote <- exists(file)
        } yield assertTrue(
          code == ExitCode(2),
          err == Vector(
            "error: value for SERVER_PORT must not be blank (use 'ccas config unset SERVER_PORT' to remove it)\n"
          ),
          !wrote
        )
      },
      test("a key ccas doesn't know is written, with a warning") {
        for {
          file   <- envFile
          code   <- ConfigCommand.set(file)("MY_SETTING", "x")
          err    <- TestConsole.outputErr
          stored <- ServerEnvFile.get(file, "MY_SETTING")
        } yield assertTrue(
          code == ExitCode.success,
          err == Vector("warning: 'MY_SETTING' is not a known ccas setting (writing anyway)\n"),
          stored.contains("x")
        )
      },
      test("a value its key doesn't take is written, with a warning naming the ones it does") {
        for {
          file    <- envFile
          backend <- ConfigCommand.set(file)("CCAS_BODY_STORE_BACKEND", "S3")
          toggle  <- ConfigCommand.set(file)("SCHEDULER_HISTORY_ENABLED", "ture")
          err     <- TestConsole.outputErr
          stored  <- ServerEnvFile.readMap(file)
        } yield assertTrue(
          backend == ExitCode.success,
          toggle == ExitCode.success,
          err == Vector(
            "warning: CCAS_BODY_STORE_BACKEND takes fs or s3, not 'S3' (writing anyway)\n",
            "warning: SCHEDULER_HISTORY_ENABLED takes true or false, not 'ture' (writing anyway)\n"
          ),
          stored == Map("CCAS_BODY_STORE_BACKEND" -> "S3", "SCHEDULER_HISTORY_ENABLED" -> "ture")
        )
      },
      test("yes, on, no and off raise no warning on a toggle key") {
        for {
          file  <- envFile
          codes <- ZIO.foreach(List("yes", "on", "no", "off"))(ConfigCommand.set(file)("DB_TCP_KEEP_ALIVE", _))
          err   <- TestConsole.outputErr
        } yield assertTrue(codes.forall(_ == ExitCode.success), err.isEmpty)
      },
      test("an unusable DATABASE_URL is written, with a warning that never echoes it") {
        val unusable = "mysql://admin:hunter2@db.example/ccas"
        for {
          file   <- envFile
          code   <- ConfigCommand.set(file)("DATABASE_URL", unusable)
          out    <- TestConsole.output
          err    <- TestConsole.outputErr
          stored <- ServerEnvFile.get(file, "DATABASE_URL")
        } yield assertTrue(
          code == ExitCode.success,
          err.size == 1,
          err.head.startsWith("warning: database.url has an unrecognised scheme"),
          err.head.endsWith("(writing anyway)\n"),
          !(out ++ err).exists(_.contains("hunter2")),
          stored.contains(unusable)
        )
      },
      test("a JDBC or libpq DATABASE_URL raises no warning") {
        for {
          file  <- envFile
          jdbc  <- ConfigCommand.set(file)("DATABASE_URL", url)
          libpq <- ConfigCommand.set(file)("DATABASE_URL", "postgresql://admin:hunter2@db.example/ccas")
          err   <- TestConsole.outputErr
        } yield assertTrue(jdbc == ExitCode.success, libpq == ExitCode.success, err.isEmpty)
      },
      test("a file that can't be written exits 1") {
        for {
          dir     <- TempWiring.tempDir
          blocker <- TempWiring.blocker(dir)
          code    <- ConfigCommand.set(TempWiring.in(blocker, Routes.empty).serverEnvFile)("SERVER_PORT", "9090")
          err     <- TestConsole.outputErr
        } yield assertTrue(code == ExitCode(1), err.size == 1, err.head.startsWith("error: "))
      }
    ),
    suite("unset")(
      test("removes a set key, and says when it wasn't set") {
        for {
          file   <- seeded("SERVER_PORT=9090\n")
          first  <- ConfigCommand.unset(file)("SERVER_PORT")
          second <- ConfigCommand.unset(file)("SERVER_PORT")
          out    <- TestConsole.output
          stored <- ServerEnvFile.get(file, "SERVER_PORT")
        } yield assertTrue(
          first == ExitCode.success,
          second == ExitCode.success,
          out == Vector("unset SERVER_PORT\n", "SERVER_PORT was not set\n"),
          stored.isEmpty
        )
      }
    ),
    suite("list")(
      test("masks secrets unless asked to show them") {
        for {
          file   <- seeded("DB_PASSWORD=hunter2\nCCAS_R2_SECRET_KEY=s3cr3t\nSERVER_PORT=9090\n")
          _      <- list(file)
          raw    <- outLines
          masked <- cells
          _      <- TestConsole.clearOutput
          _      <- list(file, showSecrets = true)
          shown  <- cells
        } yield assertTrue(
          masked.get("DB_PASSWORD").contains(List("****", "-")),
          masked.get("CCAS_R2_SECRET_KEY").contains(List("****", "-")),
          masked.get("SERVER_PORT").contains(List("9090", "1234")),
          !raw.exists(line => line.contains("hunter2") || line.contains("s3cr3t")),
          shown.get("DB_PASSWORD").contains(List("hunter2", "-")),
          shown.get("CCAS_R2_SECRET_KEY").contains(List("s3cr3t", "-"))
        )
      },
      test("list shows a set key's value beside its default") {
        for {
          file <- seeded("SERVER_PORT=9090\n")
          code <- list(file)
          rows <- cells
        } yield assertTrue(code == ExitCode.success, rows.get("SERVER_PORT").contains(List("9090", "1234")))
      },
      test("list shows a dash for an unset key's value, beside its default") {
        for {
          file <- envFile
          _    <- list(file)
          rows <- cells
        } yield assertTrue(rows.get("SERVER_PORT").contains(List("-", "1234")))
      },
      test("list shows a dash for the default of a key that has none") {
        for {
          file <- seeded("DB_HOST=db.example\n")
          _    <- list(file)
          rows <- cells
        } yield assertTrue(
          rows.get("DB_HOST").contains(List("db.example", "-")),
          rows.get("DB_NAME").contains(List("-", "-"))
        )
      },
      test("list treats a blank value in the file as unset") {
        for {
          file <- seeded("SERVER_PORT=\n")
          _    <- list(file)
          rows <- cells
        } yield assertTrue(rows.get("SERVER_PORT").contains(List("-", "1234")))
      },
      // At boot the file's value replaces a blank variable, but nothing else does: the server reads the blank.
      test("list shows the file's value over a blank variable, and says a variable is blank when the file has none") {
        for {
          file <- seeded("DB_POOL_MAX=7\nDB_HOST=\n")
          _    <- list(file, environment = Map("DB_POOL_MAX" -> " ", "SERVER_PORT" -> "", "DB_HOST" -> ""))
          rows <- cells
        } yield assertTrue(
          rows.get("DB_POOL_MAX").contains(List("7", "5")),
          rows.get("SERVER_PORT").contains(List("(blank) (env)", "1234")),
          rows.get("DB_HOST").contains(List("(blank) (env)", "-"))
        )
      },
      test("list marks a value from the environment, which wins over the file, and masks a secret that comes from it") {
        for {
          file <- seeded("DB_POOL_MAX=7\n")
          _    <- list(file, environment = Map("DB_POOL_MAX" -> "9", "DB_PASSWORD" -> "hunter2", "HOME" -> "/home/x"))
          raw  <- outLines
          rows <- cells
        } yield assertTrue(
          rows.get("DB_POOL_MAX").contains(List("9 (env)", "5")),
          rows.get("DB_PASSWORD").contains(List("**** (env)", "-")),
          !raw.exists(_.contains("hunter2")),
          !rows.contains("HOME")
        )
      },
      test("list puts one header row first, and keys it doesn't know under their own heading last") {
        for {
          file <- seeded("MY_SETTING=x\n")
          _    <- list(file)
          out  <- outLines
        } yield assertTrue(
          out.headOption.exists(_.split(" +").toList == List("SETTING", "VALUE", "DEFAULT")),
          out.count(_.startsWith("SETTING ")) == 1,
          out.takeRight(2).map(_.split(" {2,}").toList) ==
            List(List("# Other keys set in the file:"), List("MY_SETTING", "x", "-"))
        )
      },
      test("list lines its columns up, a value too long for its column aside") {
        val long = "https://" + "a" * 60
        for {
          file <- seeded(s"CCAS_R2_ENDPOINT=$long\nSERVER_PORT=9090\n")
          _    <- list(file)
          out  <- outLines
          defaultAt = out.headOption.fold(-1)(_.indexOf("DEFAULT"))
          rows      = out.drop(1).filter(line => line.nonEmpty && !line.startsWith("#") && !line.contains(long))
        } yield assertTrue(
          defaultAt > 0 && defaultAt < 80,
          rows.nonEmpty,
          rows.forall(line => line.charAt(defaultAt) != ' ' && line.charAt(defaultAt - 1) == ' ')
        )
      }
    ),
    test("path prints the file it manages") {
      for {
        file <- envFile
        code <- ConfigCommand.path(file)
        out  <- TestConsole.output
      } yield assertTrue(code == ExitCode.success, out == Vector(s"$file\n"))
    },
    suite("init")(
      test("with no file, writes the answers and masks secrets in the preview") {
        for {
          file   <- envFile
          _      <- TestConsole.feedLines(wizardAnswers*)
          code   <- ConfigCommand.init(file)
          out    <- TestConsole.output
          stored <- ServerEnvFile.readMap(file)
        } yield assertTrue(
          code == ExitCode.success,
          stored == Map("CCAS_CONTACT_EMAIL" -> "me@example.com", "DATABASE_URL" -> url),
          out.contains("  DATABASE_URL=****\n"),
          !out.exists(_.contains("hunter2")),
          out.last == s"wrote $file\n"
        )
      },
      test("over an existing file, answering no leaves it untouched") {
        val before = "# mine\nSERVER_PORT=9090\n"
        for {
          file  <- seeded(before)
          _     <- TestConsole.feedLines("n")
          code  <- ConfigCommand.init(file)
          out   <- TestConsole.output
          after <- read(file)
        } yield assertTrue(code == ExitCode.success, out.last == "aborted\n", after == before)
      },
      test("over an existing file, Enter is no and leaves it untouched") {
        val before = "SERVER_PORT=9090\n"
        for {
          file  <- seeded(before)
          _     <- TestConsole.feedLines("")
          code  <- ConfigCommand.init(file)
          out   <- TestConsole.output
          after <- read(file)
        } yield assertTrue(
          code == ExitCode.success,
          out.head == s"$file already exists — update it with these values? [y/N] ",
          out.last == "aborted\n",
          after == before
        )
      },
      test("an answer to save that is neither yes nor no is asked again") {
        for {
          file   <- envFile
          _      <- TestConsole.feedLines((wizardAnswers.init ++ List("sure", "y"))*)
          code   <- ConfigCommand.init(file)
          out    <- TestConsole.output
          stored <- ServerEnvFile.readMap(file)
        } yield assertTrue(
          code == ExitCode.success,
          out.count(_ == s"Save to $file? [Y/n] ") == 2,
          out.contains("  enter y or n\n"),
          stored.contains("DATABASE_URL")
        )
      },
      test("a required value left blank is asked again") {
        for {
          file   <- envFile
          _      <- TestConsole.feedLines(("" :: wizardAnswers)*)
          code   <- ConfigCommand.init(file)
          out    <- TestConsole.output
          stored <- ServerEnvFile.readMap(file)
        } yield assertTrue(
          code == ExitCode.success,
          out.count(_ == "Contact email (CCAS_CONTACT_EMAIL): ") == 2,
          out.contains("  value is required\n"),
          stored.get("CCAS_CONTACT_EMAIL").contains("me@example.com")
        )
      },
      test("a database choice other than 1 or 2 is asked again") {
        for {
          file   <- envFile
          _      <- TestConsole.feedLines((wizardAnswers.head :: "3" :: wizardAnswers.tail)*)
          code   <- ConfigCommand.init(file)
          out    <- TestConsole.output
          stored <- ServerEnvFile.readMap(file)
        } yield assertTrue(
          code == ExitCode.success,
          out.count(_.startsWith("Database connection: ")) == 2,
          out.contains("  enter 1 or 2\n"),
          stored.get("DATABASE_URL").contains(url)
        )
      },
      test("over an existing file, answering yes updates what it asked and keeps the rest") {
        for {
          file   <- seeded("CCAS_CONTACT_EMAIL=old@example.com\nSERVER_PORT=9090\n")
          _      <- TestConsole.feedLines(("y" :: wizardAnswers)*)
          code   <- ConfigCommand.init(file)
          stored <- ServerEnvFile.readMap(file)
        } yield assertTrue(
          code == ExitCode.success,
          stored == Map("CCAS_CONTACT_EMAIL" -> "me@example.com", "DATABASE_URL" -> url, "SERVER_PORT" -> "9090")
        )
      },
      test("with no input, exits 1 and says it needs a terminal, whether or not the file exists") {
        val before = "SERVER_PORT=9090\n"
        for {
          fresh    <- envFile
          freshEnd <- ConfigCommand.init(fresh)
          existing <- seeded(before)
          overEnd  <- ConfigCommand.init(existing)
          err      <- TestConsole.outputErr
          wrote    <- exists(fresh)
          after    <- read(existing)
        } yield assertTrue(
          freshEnd == ExitCode(1),
          overEnd == ExitCode(1),
          err == Vector.fill(2)("error: 'ccas config init' requires an interactive terminal\n"),
          !wrote,
          after == before
        )
      },
      test("input that ends at the save question says it needs a terminal, and writes nothing") {
        for {
          file  <- envFile
          _     <- TestConsole.feedLines(wizardAnswers.init*)
          code  <- ConfigCommand.init(file)
          err   <- TestConsole.outputErr
          wrote <- exists(file)
        } yield assertTrue(
          code == ExitCode(1),
          err == Vector("error: 'ccas config init' requires an interactive terminal\n"),
          !wrote
        )
      }
    )
  ) @@ TestAspect.silent // `list` prints every known key; three of those would bury the rest of the suite's log.
}
