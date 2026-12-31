package ccas.cli

import scala.annotation.tailrec

import zio.cli.{Args, Command, Options}

/** The [[CliCommand]] tree as data, each command by its path, for the help screens, the completion scripts and the check
  * on a typed line.
  */
private[cli] object CommandTree {

  /** A command at `path` from `ccas`, with its subcommands. */
  final case class Node(path: List[String], single: Command.Single[?, ?], children: List[Node]) {

    val name: String = path.mkString(" ")

    /** Its own options, in the order its help lists them. */
    def options: List[Options.Single[?]] =
      single.options.flatten.collect { case option: Options.Single[?] => option }

    /** Its arguments in order, a repeated one once. */
    def arguments: List[Args.Single[?]] = argumentsIn(single.args)

    /** The runnable commands at or below this one, in tree order. */
    def leaves: List[Node] =
      if (children.isEmpty) { List(this) }
      else { children.flatMap(_.leaves) }

    /** This command and every one below it, in tree order. */
    def all: List[Node] = this :: children.flatMap(_.all)
  }

  /** A command, and the words typed after its name. */
  final case class Named(node: Node, words: List[String])

  /** The commands `command` names, `ccas` alone for the whole tree, each with those below it. */
  def of(command: Command[?]): List[Node] = nodes(command, Nil)

  /** The command that `words`, `ccas` first, name as far as they go. Like zio-cli, it passes over a `--` before a name. */
  def find(command: Command[?], words: List[String]): Option[Named] = named(of(command), words, None)

  @tailrec
  private def named(candidates: List[Node], words: List[String], foundOption: Option[Named]): Option[Named] =
    words.dropWhile(_ == "--") match {
      case word :: rest =>
        candidates.find(_.path.last == word) match {
          case Some(node) => named(node.children, rest, Some(Named(node, rest)))
          case None       => foundOption
        }
      case Nil => foundOption
    }

  private def nodes(command: Command[?], prefix: List[String]): List[Node] = command match {
    case Command.Map(inner, _)       => nodes(inner, prefix)
    case Command.OrElse(left, right) => nodes(left, prefix) ++ nodes(right, prefix)
    case Command.Subcommands(parent, child) =>
      nodes(parent, prefix).map(node => node.copy(children = nodes(child, node.path)))
    case single: Command.Single[?, ?] => List(Node(prefix :+ single.name, single, Nil))
  }

  private def argumentsIn(args: Args[?]): List[Args.Single[?]] = args match {
    case Args.Empty                 => Nil
    case single: Args.Single[?]     => List(single)
    case Args.Both(head, tail)      => argumentsIn(head) ++ argumentsIn(tail)
    case Args.Variadic(value, _, _) => argumentsIn(value)
    case Args.Map(value, _)         => argumentsIn(value)
  }
}
