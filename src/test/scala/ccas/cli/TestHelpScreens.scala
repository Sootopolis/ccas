package ccas.cli

import snapshot4s.generated.snapshotConfig
import zio.cli.{Args, Options}
import zio.test.{assertTrue, Spec, ZIOSpecDefault}

import ccas.server.config.ServerEnvKeys
import ccas.server.jobs.JobKind
import ccas.utils.ZioSnapshots

/** Every `--help` screen as the operator reads it, against checked-in files under
  * `src/test/resources/snapshot/cli-help/`, one per command. `sbt snapshot4sPromote` rewrites them after a deliberate
  * change, and their diff is the screen as it will read (#592).
  */
object TestHelpScreens extends ZIOSpecDefault with ZioSnapshots {

  private val command = CliCommand.command(CliCommand.DefaultServer)

  /** A command and the screen its `--help` shows. */
  private final case class Screen(node: HelpScreen.Node, text: String) {

    // `ccas` alone is `ccas.txt`; `blacklist add` is `blacklist-add.txt`.
    def fileName: String =
      if (node.path.sizeIs == 1) { node.name }
      else { node.path.tail.mkString("-") }
  }

  /** Every command's screen, in tree order, `ccas` first. */
  private val screens: List[Screen] =
    HelpScreen.tree(command).flatMap(_.all).map(node => Screen(node, HelpScreen.render(node)))

  private def screenOf(path: String): String =
    screens.find(_.node.name == s"ccas $path").fold(s"no command 'ccas $path'")(_.text)

  // What zio-cli adds to each option and argument of ours, of its type and arity.
  private val genericSentences = List(
    "This setting is optional",
    "A user-defined piece of text",
    "A true or false value",
    "An integer.",
    "must be repeated"
  )

  private def optionNames(node: HelpScreen.Node): List[String] =
    node.single.options.flatten.collect { case single: Options.Single[?] => single.names }.flatten

  private def argumentNames(args: Args[?]): List[String] = args match {
    case single: Args.Single[?]     => single.pseudoName.toList
    case Args.Both(head, tail)      => argumentNames(head) ++ argumentNames(tail)
    case Args.Variadic(value, _, _) => argumentNames(value)
    case Args.Map(value, _)         => argumentNames(value)
    case Args.Empty                 => Nil
  }

  override def spec: Spec[Any, Throwable] = suite("TestHelpScreens")(
    suite("every screen reads as checked in")(
      screens.map { screen =>
        test(s"${screen.node.name} --help reads as checked in") {
          assertFileSnapshot(screen.text, s"cli-help/${screen.fileName}.txt")
        }
      }*
    ),
    test("no help screen carries zio-cli's generic sentences") {
      val found = for {
        screen   <- screens
        sentence <- genericSentences
        if screen.text.contains(sentence)
      } yield s"${screen.node.name}: $sentence"
      assertTrue(found.isEmpty)
    },
    test("every option and argument in the tree appears on its command's screen") {
      val missing = for {
        screen <- screens
        name   <- optionNames(screen.node) ++ argumentNames(screen.node.single.args).map(name => s"<$name>")
        if !screen.text.contains(name)
      } yield s"${screen.node.name}: $name"
      assertTrue(missing.isEmpty)
    },
    test("ccas --help lists every runnable command") {
      // A row starts with its command, so a command named only in another's description isn't counted.
      val rows    = screens.headOption.fold(List.empty[String])(_.text.linesIterator.toList)
      val listed  = (path: String) => rows.exists(_.startsWith(s"  $path "))
      val missing = screens.map(_.node).filter(_.children.isEmpty).map(_.path.tail.mkString(" ")).filterNot(listed)
      assertTrue(missing.isEmpty)
    },
    test("no help line is wider than 80 columns, except one long word") {
      val wide = for {
        screen <- screens
        line   <- screen.text.linesIterator.toList
        if line.length > 80 && line.trim.contains(' ')
      } yield s"${screen.node.name}: $line"
      assertTrue(wide.isEmpty)
    },
    test("a required option is marked required, in the usage line and beside it") {
      val text = screenOf("schedule add")
      assertTrue(
        text.linesIterator.nextOption().exists(_.startsWith("Usage: ccas schedule add --kind <kind> [options]")),
        text.linesIterator.exists(line => line.contains("--kind <kind>") && line.contains("(required)"))
      )
    },
    test("an optional argument is shown in brackets, and a repeated one with an ellipsis") {
      assertTrue(
        screenOf("recruit").startsWith("Usage: ccas recruit [options] [<run-id>]\n"),
        screenOf("blacklist add").startsWith("Usage: ccas blacklist add [options] <username>...\n")
      )
    },
    test("config list --show-secrets names every key ServerEnvKeys marks secret") {
      val text = screenOf("config list")
      // Read through `isSecret`, the rule redaction applies, not through `secretNames`, which the help itself reads.
      val secrets = ServerEnvKeys.all.map(_.name).filter(ServerEnvKeys.isSecret)
      assertTrue(secrets.nonEmpty, secrets.forall(text.contains))
    },
    test("schedule add --kind names every job kind") {
      val text = screenOf("schedule add")
      assertTrue(JobKind.values.forall(kind => text.contains(kind.toString)))
    }
  )
}
