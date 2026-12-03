package ccas.cli

import scala.annotation.tailrec

import zio.{IO, UIO, ZIO}
import zio.cli.{Command, Options, ValidationError, ValidationErrorType}

/** Refuses a command line that zio-cli would only partly read. zio-cli stops at the first word that is not an option it
  * expects, then drops the rest or takes it as names, and runs the command either way (zio/zio-cli#627), so a mistyped
  * option could send a command to the wrong club or server (#564).
  */
private[cli] object CommandLine {

  /** The runnable command a line names, by its path from `ccas`, and the words after that path. */
  private final case class Leaf(path: List[String], single: Command.Single[?, ?], words: List[String]) {

    val name: String = path.mkString(" ")

    val options: List[Options.Single[?]] = single.options.flatten.collect { case option: Options.Single[?] => option }

    val maxArgs: Int = single.args.maxSize

    /** Whether it takes its arguments as typed, having no options to mistake them for. `config set` is one, and its
      * value may be a secret, so a refusal of such a command repeats no argument.
      */
    val verbatim: Boolean = options.isEmpty && maxArgs > 0

    /** The option `word` gives, alone or as `--option=value`. */
    def option(word: String): Option[Options.Single[?]] = options.find(_.names.contains(nameIn(word)))
  }

  private def nameIn(word: String): String = word.takeWhile(_ != '=')

  private val HelpFlags = Set("--help", "-h")

  /** The arguments to hand zio-cli in place of `args`, or why the line is refused. Words after a `--` are arguments even
    * if they start with a dash, as some clubs' and players' names do. `--help` after other words still asks for help.
    */
  def check(command: Command[?], args: List[String]): IO[String, List[String]] =
    find(command, Nil, "ccas" :: args) match {
      case Some(leaf) => checkLeaf(leaf)
      // The line names no runnable command: zio-cli shows a group's help, or refuses the name.
      case None => ZIO.succeed(args)
    }

  // zio-cli passes over a `--` before a command's name, so it is passed over here too.
  private def find(command: Command[?], path: List[String], words: List[String]): Option[Leaf] =
    command match {
      case Command.Map(inner, _)       => find(inner, path, words)
      case Command.OrElse(left, right) => find(left, path, words).orElse(find(right, path, words))
      case Command.Subcommands(parent, child) =>
        named(words, parent.names).flatMap((name, rest) => find(child, path :+ name, rest))
      case single: Command.Single[?, ?] =>
        named(words, single.names).map((name, rest) => Leaf(path :+ name, single, rest))
    }

  private def named(words: List[String], names: Set[String]): Option[(String, List[String])] =
    words.dropWhile(_ == "--") match {
      case name :: rest if names.contains(name) => Some((name, rest))
      case _                                    => None
    }

  private def checkLeaf(leaf: Leaf): IO[String, List[String]] = {
    val (typed, marked) = leaf.words.span(_ != "--")
    if (typed.exists(HelpFlags.contains)) { ZIO.succeed(leaf.path.tail :+ "--help") }
    else {
      refusal(leaf, typed, marked.drop(1)).flatMap {
        case Some(reason) => ZIO.fail(s"$reason\nSee '${leaf.name} --help'.")
        case None         => ZIO.succeed(leaf.path.tail ++ typed ++ markedForEachLevel(leaf, marked))
      }
    }
  }

  // Every level of the tree uses up one `--`, the root's included, so one alone never reaches the command.
  private def markedForEachLevel(leaf: Leaf, marked: List[String]): List[String] =
    if (marked.isEmpty) { Nil }
    else { leaf.path.map(_ => "--") ++ marked.tail }

  /** The words left once zio-cli has read the options it can. Each option is optional here, so that a required one left
    * out does not hide the word that stopped the reading.
    */
  private def unread(options: List[Options.Single[?]], words: List[String]): IO[ValidationError, List[String]] = {
    val allOptional = options.foldLeft[Options[Any]](Options.none)((all, option) => Options.Both(all, option.optional))
    Options.validate(allOptional, words, CliCommand.config).map { case (_, rest, _) => rest }
  }

  /** Why the line can't be run, judged by the first word that is out of place. `names` are the words after a `--`. */
  private def refusal(leaf: Leaf, typed: List[String], names: List[String]): UIO[Option[String]] =
    withoutValue(leaf, typed) match {
      case Some(option) => ZIO.some(s"$option needs a value")
      case None =>
        unread(leaf.options, typed).foldZIO(
          // An option's value is invalid, which zio-cli refuses with a message of its own.
          failure = _ => ZIO.none,
          success = rest => outOfPlace(leaf, rest, names)
        )
    }

  // zio-cli takes whatever follows an option as its value, so `--reason --club x` would give the reason `--club`.
  @tailrec
  private def withoutValue(leaf: Leaf, words: List[String]): Option[String] =
    words match {
      case Nil => None
      case word :: rest =>
        leaf.option(word) match {
          case None                          => None
          case Some(_) if word.contains('=') => withoutValue(leaf, rest)
          // zio-cli reads a `true` or `false` after a switch as its value.
          case Some(known) if known.primType.isBool => withoutValue(leaf, rest.dropWhile(Set("true", "false").contains))
          case Some(_) if rest.headOption.forall(leaf.option(_).isDefined) => Some(word)
          case Some(_)                                                     => withoutValue(leaf, rest.drop(1))
        }
    }

  private def outOfPlace(leaf: Leaf, rest: List[String], names: List[String]): UIO[Option[String]] = {
    val (arguments, fromOption) = rest.span(word => leaf.verbatim || !looksLikeOption(word))
    // The names come last, so an option out of place is met before one name too many.
    val received = if (fromOption.isEmpty) { arguments ++ names }
    else { arguments }
    received.lift(leaf.maxArgs) match {
      case Some(extra) => ZIO.some(tooMany(leaf, extra, received.size))
      case None        => ZIO.foreach(fromOption.headOption)(misplaced(leaf, arguments, _))
    }
  }

  // A lone `-` is an argument, as it is to most commands.
  private def looksLikeOption(word: String): Boolean = word.startsWith("-") && word != "-"

  private def tooMany(leaf: Leaf, extra: String, received: Int): String =
    if (leaf.verbatim) { s"'${leaf.name}' takes ${count(leaf.maxArgs)}, but got $received" }
    else if (leaf.maxArgs == 0) { s"'${leaf.name}' takes no arguments, but got '$extra'" }
    else { s"'${leaf.name}' takes ${count(leaf.maxArgs)}, so '$extra' is one too many" }

  private def count(arguments: Int): String = s"$arguments argument${if (arguments == 1) "" else "s"}"

  private def misplaced(leaf: Leaf, arguments: List[String], word: String): UIO[String] = {
    val option = nameIn(word)
    (leaf.option(word), arguments.headOption) match {
      case (None, _) => unknown(leaf, option)
      case (Some(_), Some(argument)) =>
        ZIO.succeed(s"$option must come before '$argument': options go before arguments")
      // zio-cli reads no `=` after a short name, so `-d=true` is left unread too.
      case (Some(known), None) if known.primType.isBool && word != option =>
        ZIO.succeed(s"$option can't be given a value with =")
      // zio-cli takes an option once, so a known one it left unread was already given.
      case (Some(_), None) => ZIO.succeed(s"$option was given more than once")
    }
  }

  private def unknown(leaf: Leaf, option: String): UIO[String] =
    ZIO.filter(leaf.options)(isNearMiss(_, option)).map { near =>
      val hint = near.flatMap(_.uid) match {
        case Nil if leaf.maxArgs > 0 => " (if it is a name, put it last, after --)"
        case Nil                     => ""
        case meant                   => s"; did you mean ${meant.mkString(" or ")}?"
      }
      s"'${leaf.name}' has no option $option$hint"
    }

  private def isNearMiss(option: Options.Single[?], typed: String): UIO[Boolean] =
    option
      .parse(List(typed), CliCommand.config)
      .fold(_.validationErrorType == ValidationErrorType.CorrectedFlag, _ => false)
}
