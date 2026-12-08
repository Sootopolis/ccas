package ccas.cli

import scala.annotation.tailrec

import zio.UIO
import zio.cli.{Args, BuiltInOption, Command, CommandDirective, HelpDoc, Options}

/** The `--help` screens, drawn from the [[CliCommand]] tree. zio-cli still decides that a line asks for help; this
  * decides what the screen says, since zio-cli's own surrounds each line of ours with generic sentences about its
  * type and arity, and a banner (#592).
  */
private[cli] object HelpScreen {

  /** A command at `path` from `ccas`, with its subcommands. */
  final case class Node(path: List[String], single: Command.Single[?, ?], children: List[Node]) {

    val name: String = path.mkString(" ")

    /** The runnable commands at or below this one, in tree order. */
    def leaves: List[Node] =
      if (children.isEmpty) { List(this) }
      else { children.flatMap(_.leaves) }

    /** This command and every one below it, in tree order. */
    def all: List[Node] = this :: children.flatMap(_.all)
  }

  private val Width = 80

  private val Indent = "  "

  private val Gap = "  "

  /** The widest name a two-column list makes room for; a wider one puts its description on the next line. */
  private val MaxNameWidth = 26

  /** The `ccas` command and the tree below it. */
  def tree(command: Command[?]): List[Node] = nodes(command, Nil)

  private def nodes(command: Command[?], prefix: List[String]): List[Node] = command match {
    case Command.Map(inner, _)       => nodes(inner, prefix)
    case Command.OrElse(left, right) => nodes(left, prefix) ++ nodes(right, prefix)
    case Command.Subcommands(parent, child) =>
      nodes(parent, prefix).map(node => node.copy(children = nodes(child, node.path)))
    case single: Command.Single[?, ?] => List(Node(prefix :+ single.name, single, Nil))
  }

  /** The screen a line shows, if zio-cli reads it as asking for help: `--help` or `-h`, or a group named alone. */
  def requested(command: Command[?], words: List[String]): UIO[Option[String]] =
    command
      .parse("ccas" :: words, CliCommand.config)
      .fold(
        _ => None,
        {
          case CommandDirective.BuiltIn(BuiltInOption.ShowHelp(_, _)) => forLine(command, words)
          case _                                                      => None
        }
      )

  /** The screen of the command a line's leading words name. Like zio-cli, it passes over a `--` before a name. */
  private def forLine(command: Command[?], words: List[String]): Option[String] =
    named(tree(command), "ccas" :: words, None).map(render)

  @tailrec
  private def named(candidates: List[Node], words: List[String], foundOption: Option[Node]): Option[Node] =
    words.dropWhile(_ == "--") match {
      case word :: rest =>
        candidates.find(_.path.last == word) match {
          case Some(node) => named(node.children, rest, Some(node))
          case None       => foundOption
        }
      case Nil => foundOption
    }

  def render(node: Node): String = {
    val sections = List(
      List(s"Usage: ${usage(node)}"),
      wrap(text(node.single.help), Width),
      section("Arguments", arguments(node).map(_.row)),
      section("Commands", commands(node)),
      section("Options", options(node).map(_.row) ++ builtIns(node)),
      footer(node)
    )
    sections.filter(_.nonEmpty).map(_.mkString("\n")).mkString("", "\n\n", "\n")
  }

  // --- What a command takes ---

  private final case class Row(name: String, description: String)

  private final case class OptionEntry(single: Options.Single[?], required: Boolean) {

    def synopsis: String = {
      val value = if (single.primType.isBool) { "" }
      else { s" <${single.pseudoName.getOrElse(single.primType.typeName)}>" }
      single.names.mkString(", ") + value
    }

    def row: Row = {
      // First, where a long description can't wrap it out of sight.
      val marked = if (required) { "(required) " }
      else { "" }
      Row(synopsis, marked + text(single.description))
    }
  }

  private final case class Argument(name: String, description: String, optional: Boolean, repeated: Boolean) {

    def synopsis: String = {
      val once = if (repeated) { s"$name..." }
      else { name }
      if (optional) { s"[$once]" }
      else { once }
    }

    def row: Row = Row(synopsis, description)
  }

  private def options(node: Node): List[OptionEntry] = optionsIn(node.single.options, required = true)

  // An option is required unless a default stands behind it, as `.optional` and `Options.boolean` give it one.
  private def optionsIn(options: Options[?], required: Boolean): List[OptionEntry] = options match {
    case single: Options.Single[?]     => List(OptionEntry(single, required))
    case Options.WithDefault(inner, _) => optionsIn(inner, required = false)
    case Options.Map(inner, _)         => optionsIn(inner, required)
    case Options.Both(left, right)     => optionsIn(left, required) ++ optionsIn(right, required)
    case Options.OrElse(left, right)   => optionsIn(left, required = false) ++ optionsIn(right, required = false)
    case other => other.flatten.collect { case single: Options.Single[?] => OptionEntry(single, required) }
  }

  private def arguments(node: Node): List[Argument] = argumentsIn(node.single.args, optional = false, repeated = false)

  private def argumentsIn(args: Args[?], optional: Boolean, repeated: Boolean): List[Argument] = args match {
    case Args.Empty => Nil
    case single: Args.Single[?] =>
      val name = s"<${single.pseudoName.getOrElse(single.primType.typeName)}>"
      List(Argument(name, text(single.description), optional, repeated))
    case Args.Both(head, tail) => argumentsIn(head, optional, repeated) ++ argumentsIn(tail, optional, repeated)
    case Args.Variadic(value, min, max) =>
      argumentsIn(value, optional = min.forall(_ == 0), repeated = max.forall(_ > 1))
    case Args.Map(value, _) => argumentsIn(value, optional, repeated)
  }

  // --- Sections ---

  private def usage(node: Node): String =
    if (node.children.nonEmpty) { s"${node.name} <command>" }
    else {
      val (required, optional) = options(node).partition(_.required)
      val words = node.name :: required.map(_.synopsis) ++ Option.when(optional.nonEmpty)("[options]") ++
        arguments(node).map(_.synopsis)
      words.mkString(" ")
    }

  // Every runnable command below this one, named from here, so `ccas --help` shows the whole tree.
  private def commands(node: Node): List[Row] =
    if (node.children.isEmpty) { Nil }
    else { node.leaves.map(leaf => Row(leaf.path.drop(node.path.size).mkString(" "), text(leaf.single.help))) }

  // `--version` is read by `Main` before zio-cli, and only as the first word, so only the root offers it.
  private def builtIns(node: Node): List[Row] =
    Row("-h, --help", "Show this help") ::
      Option.when(node.path.sizeIs == 1)(Row(CliCommand.VersionFlags.mkString(", "), "Print the version")).toList

  private def footer(node: Node): List[String] =
    if (node.children.isEmpty) { Nil }
    else { wrap(s"Run '${node.name} <command> --help' for a command's arguments and options.", Width) }

  private def section(title: String, rows: List[Row]): List[String] =
    if (rows.isEmpty) { Nil }
    else { s"$title:" :: twoColumns(rows) }

  private def twoColumns(rows: List[Row]): List[String] = {
    val nameWidth = rows.map(_.name.length).filter(_ <= MaxNameWidth).maxOption.getOrElse(0)
    val start     = Indent.length + nameWidth + Gap.length
    val hanging   = " " * start
    rows.flatMap { row =>
      val lines = wrap(row.description, Width - start)
      if (row.name.length > nameWidth) { (Indent + row.name) :: lines.map(hanging + _) }
      else {
        lines match {
          case first :: rest => (Indent + row.name.padTo(nameWidth, ' ') + Gap + first) :: rest.map(hanging + _)
          case Nil           => List(Indent + row.name)
        }
      }
    }
  }

  // --- Text ---

  /** `text`'s words in lines of at most `width`, but for a word longer than that, which has a line of its own. */
  private def wrap(text: String, width: Int): List[String] =
    text.split(' ').filter(_.nonEmpty).foldLeft(List.empty[String]) {
      case (line :: done, word) if line.length + 1 + word.length <= width => s"$line $word" :: done
      case (lines, word)                                                  => word :: lines
    }.reverse

  // Our help is paragraphs of plain text; anything richer falls back to zio-cli's own rendering of it.
  private def text(doc: HelpDoc): String = doc match {
    case HelpDoc.Empty                 => ""
    case HelpDoc.Paragraph(span)       => span.text
    case HelpDoc.Sequence(left, right) => List(text(left), text(right)).filter(_.nonEmpty).mkString(" ")
    case other                         => other.toPlaintext(color = false).trim
  }
}
