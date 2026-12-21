package ccas.cli

import java.nio.file.{Files, Path}

import zio.{Console, ExitCode, Task, UIO, ZIO}

import ccas.server.config.{ServerEnvDefaults, ServerEnvFile, ServerEnvKeys}
import ccas.utils.YesNo
import ccas.utils.errors.safeMessage
import ccas.utils.sql.PostgresClient

/** Handlers for `ccas config` — a purely local command (no server, no DB) that manages the server-bootstrap env file
  * which [[ccas.server.config.ServerEnvOverlay]] applies at boot: the one each is handed, a [[CliWiring]]'s
  * `serverEnvFile` (`~/.config/ccas/ccas.env` outside tests). Modelled on [[UseClub]]: each entry point returns a
  * `UIO[ExitCode]` (0 ok / 2 usage error / 1 I/O failure), prints results to stdout and errors to stderr. The keys
  * [[ccas.server.config.ServerEnvKeys]] marks secret are redacted by `list` unless `--show-secrets`, and always
  * in the `set` echo; `get` of a single explicitly-named key prints the raw value.
  */
object ConfigCommand {

  def get(file: Path, defaults: ServerEnvDefaults)(key: String): UIO[ExitCode] = {
    val k = key.trim
    if (k.isEmpty) { blankKeyError }
    else { ServerEnvFile.get(file, k).foldZIO(ioError, printGet(k, _, defaults.of(k))) }
  }

  def set(file: Path)(key: String, value: String): UIO[ExitCode] = {
    val k = key.trim
    if (k.isEmpty) { blankKeyError }
    // A blank value is useless (the boot overlay skips blanks) and would render as "set" in `list`, so reject it
    // rather than write a value-vs-effect mismatch. `value` is otherwise stored verbatim (no trim) to keep exact bytes.
    else if (value.trim.isEmpty) {
      Console
        .printLineError(s"error: value for $k must not be blank (use 'ccas config unset $k' to remove it)")
        .orDie
        .as(ExitCode(2))
    } else {
      warnIfUnknown(k) *> warnIfNotTaken(k, value) *> warnIfUnusableDatabaseUrl(k, value) *> ServerEnvFile
        .set(file, k, value)
        .foldZIO(
          ioError,
          _ => Console.printLine(s"set $k = ${ServerEnvKeys.redact(k, value)}").orDie.as(ExitCode.success)
        )
    }
  }

  def unset(file: Path)(key: String): UIO[ExitCode] = {
    val k = key.trim
    if (k.isEmpty) { blankKeyError }
    else { ServerEnvFile.unset(file, k).foldZIO(ioError, printUnset(k, _)) }
  }

  /** Each setting's value and default. `environment` is this process's, whose variables beat the file at boot. */
  def list(file: Path, defaults: ServerEnvDefaults, environment: Map[String, String])(
    showSecrets: Boolean
  ): UIO[ExitCode] =
    ServerEnvFile.readMap(file).foldZIO(
      ioError,
      stored => Console.printLine(listing(stored, defaults, environment, showSecrets)).orDie.as(ExitCode.success)
    )

  def path(file: Path): UIO[ExitCode] = Console.printLine(file.toString).orDie.as(ExitCode.success)

  def init(file: Path): UIO[ExitCode] = initProgram(file).foldZIO(ioError, ZIO.succeed(_))

  // --- single-key handlers ---

  private def printGet(key: String, valueOption: Option[String], defaultOption: Option[String]): UIO[ExitCode] =
    valueOption match {
      case Some(value) => Console.printLine(value).orDie.as(ExitCode.success)
      case None =>
        val default = defaultOption.fold("")(d => s" (default $d)")
        Console.printLineError(s"error: $key is not set in ccas.env$default").orDie.as(ExitCode(2))
    }

  private def printUnset(key: String, removed: Boolean): UIO[ExitCode] =
    if (removed) { Console.printLine(s"unset $key").orDie.as(ExitCode.success) }
    else { Console.printLine(s"$key was not set").orDie.as(ExitCode.success) }

  private def warnIfUnknown(key: String): UIO[Unit] =
    ZIO.whenDiscard(ServerEnvKeys.byName(key).isEmpty) {
      Console.printLineError(s"warning: '$key' is not a known ccas setting (writing anyway)").orDie
    }

  /** A value its key doesn't take is otherwise first noticed when the server boots on it; writes anyway, as above. */
  private def warnIfNotTaken(key: String, value: String): UIO[Unit] =
    ServerEnvKeys.byName(key).map(_.values).filterNot(_.accepts(value)).fold(ZIO.unit) { values =>
      val taken = values.candidates.mkString(" or ")
      val shown = ServerEnvKeys.redact(key, value)
      Console.printLineError(s"warning: $key takes $taken, not '$shown' (writing anyway)").orDie
    }

  /** Surface an unusable `DATABASE_URL` here rather than at the next `ccas server up`. Both the JDBC and libpq forms are
    * accepted at boot ([[ccas.utils.sql.PostgresClient.normaliseJdbcUrl]]); anything else only fails once the pool is
    * built, so warn at write time. Writes anyway — same reasoning as `warnIfUnknown`: this is a bootstrap file, and
    * refusing a value the operator meant to stage would be worse than a warning. The message comes from the normaliser
    * and never echoes the URL, so a mistyped password cannot land in the terminal scrollback.
    */
  private def warnIfUnusableDatabaseUrl(key: String, value: String): UIO[Unit] =
    if (key != "DATABASE_URL") { ZIO.unit }
    else {
      PostgresClient
        .normaliseJdbcUrl(value)
        .fold(msg => Console.printLineError(s"warning: $msg (writing anyway)").orDie, _ => ZIO.unit)
    }

  // --- list ---

  private final case class Row(setting: String, value: String, default: String)

  private val Header = Row("SETTING", "VALUE", "DEFAULT")

  private val Absent = "-"

  // A longer value, such as a URL, runs past its column rather than pushing every other row's default off the screen.
  private val WidestAligned = 24

  /** A header row, then the known keys under a `# <domain>` line each (registry order within a domain), then the keys
    * in the file that no setting reads.
    */
  private def listing(
    stored: Map[String, String],
    defaults: ServerEnvDefaults,
    environment: Map[String, String],
    showSecrets: Boolean
  ): String = {
    def display(name: String, value: String): String =
      if (showSecrets) { value }
      else { ServerEnvKeys.redact(name, value) }
    // As at boot: a value in the environment beats the file's, and one in the file beats a blank in either. A variable
    // left blank with nothing in the file still hides the default: the server reads the blank.
    def valueOf(name: String): String = {
      val exportedOption = environment.get(name)
      val storedOption   = stored.get(name).filter(_.trim.nonEmpty)
      (exportedOption, storedOption) match {
        case (Some(exported), _) if exported.trim.nonEmpty => s"${display(name, exported)} (env)"
        case (_, Some(value))                              => display(name, value)
        case (Some(_), None)                               => "(blank) (env)"
        case (None, None)                                  => Absent
      }
    }
    def row(name: String): Row = Row(
      setting = name,
      value = valueOf(name),
      default = defaults.of(name).getOrElse(Absent)
    )
    val known = ServerEnvKeys.grouped.map { case (domain, keys) => domain.label -> keys.map(key => row(key.name)) }
    val unknownNames = stored.keys.toList.filter(ServerEnvKeys.byName(_).isEmpty).sorted
    val unknown      = Option.when(unknownNames.nonEmpty)("Other keys set in the file:" -> unknownNames.map(row))
    val sections     = known ++ unknown
    val rows         = Header :: sections.flatMap { case (_, sectionRows) => sectionRows }
    val settingWidth = rows.map(_.setting.length).max
    val valueWidth   = rows.map(_.value.length).filter(_ <= WidestAligned).max
    def line(row: Row): String =
      s"${row.setting.padTo(settingWidth, ' ')}  ${row.value.padTo(valueWidth, ' ')}  ${row.default}"
    val blocks = sections.map { case (label, sectionRows) => (s"# $label" :: sectionRows.map(line)).mkString("\n") }
    (line(Header) :: blocks).mkString("\n\n")
  }

  // --- init wizard ---

  private def initProgram(file: Path): Task[ExitCode] =
    for {
      exists <- ZIO.attemptBlocking(Files.exists(file))
      proceed <-
        if (exists) { confirmOverwrite(file) }
        else { ZIO.succeed(true) }
      code <-
        if (proceed) { runWizard(file) }
        else { Console.printLine("aborted").as(ExitCode.success) }
    } yield code

  private def runWizard(file: Path): Task[ExitCode] =
    for {
      email      <- promptRequired("Contact email (CCAS_CONTACT_EMAIL): ")
      dbPairs    <- promptDatabase
      portOption <- promptOptional("Server port [8080] (Enter to keep the default): ")
      pairs = ("CCAS_CONTACT_EMAIL" -> email) :: dbPairs ::: portOption.map("SERVER_PORT" -> _).toList
      _      <- preview(pairs)
      saving <- confirm(s"Save to $file?", default = true)
      code <-
        if (saving) { save(file, pairs) }
        else { Console.printLine("aborted").as(ExitCode.success) }
    } yield code

  private def save(file: Path, pairs: List[(String, String)]): Task[ExitCode] =
    ServerEnvFile.setAll(file, pairs) *> Console.printLine(s"wrote $file").as(ExitCode.success)

  private def promptDatabase: Task[List[(String, String)]] =
    ask("Database connection: [1] full JDBC URL  [2] separate host/port/name/user/password — choose [1/2]: ") {
      case "1" | "" => ZIO.right(true)
      case "2"      => ZIO.right(false)
      case _        => ZIO.left("enter 1 or 2")
    }.flatMap { byUrl =>
      if (byUrl) { promptDbUrl }
      else { promptDbFields }
    }

  private def promptDbUrl: Task[List[(String, String)]] =
    promptRequired("DATABASE_URL (jdbc:postgresql://host/db?user=…&password=…&sslmode=require): ")
      .map(url => List("DATABASE_URL" -> url))

  private def promptDbFields: Task[List[(String, String)]] =
    for {
      host   <- promptDefault("DB_HOST [localhost]: ", "localhost")
      port   <- promptDefault("DB_PORT [5432]: ", "5432")
      name   <- promptRequired("DB_NAME: ")
      user   <- promptRequired("DB_USER: ")
      _      <- Console.printLine("  note: the password is visible as you type (no echo masking)")
      pass   <- promptRequired("DB_PASSWORD: ")
      schema <- promptOptional("DB_SCHEMA (Enter to skip): ")
    } yield List("DB_HOST" -> host, "DB_PORT" -> port, "DB_NAME" -> name, "DB_USER" -> user, "DB_PASSWORD" -> pass) :::
      schema.map("DB_SCHEMA" -> _).toList

  private def preview(pairs: List[(String, String)]): Task[Unit] =
    Console.printLine("\nWill write:") *>
      ZIO.foreachDiscard(pairs) { case (k, v) => Console.printLine(s"  $k=${ServerEnvKeys.redact(k, v)}") }

  // --- prompt primitives ---

  private val NeedsTerminal = "'ccas config init' requires an interactive terminal"

  // `init` is interactive-only, so input that ends (`ccas config init </dev/null`), at any question, says so.
  private def ask[A](label: String)(answer: String => Task[Either[String, A]]): Task[A] =
    CliPrompt.ask(label, ended = NeedsTerminal)(answer)

  private def prompt(label: String): Task[String] =
    CliPrompt.line(label, ended = NeedsTerminal)

  private def promptRequired(label: String): Task[String] =
    ask(label)(s => ZIO.succeed(Option.when(s.nonEmpty)(s).toRight("value is required")))

  private def promptOptional(label: String): Task[Option[String]] =
    prompt(label).map(s => Option(s).filter(_.nonEmpty))

  private def promptDefault(label: String, default: String): Task[String] =
    prompt(label).map { s =>
      if (s.nonEmpty) { s }
      else { default }
    }

  private def confirmOverwrite(file: Path): Task[Boolean] =
    confirm(s"$file already exists — update it with these values?", default = false)

  private def confirm(question: String, default: Boolean): Task[Boolean] =
    YesNo.askOr(question, default, ZIO.fail(CliError(NeedsTerminal, 1)))

  // --- shared ---

  private def blankKeyError: UIO[ExitCode] =
    Console.printLineError("error: key must not be blank").orDie.as(ExitCode(2))

  private def ioError(e: Throwable): UIO[ExitCode] =
    Console.printLineError(s"error: ${e.safeMessage}").orDie.as(ExitCode(1))
}
