package ccas.cli

import zio.cli.Options

import ccas.analysis.tables.AppSetting
import ccas.server.config.ServerEnvKeys
import ccas.server.jobs.JobKind
import ccas.server.scheduler.MisfirePolicy

/** What the shell completions offer, for [[CompletionEmitter]] to write as scripts. The commands, their options and
  * their arguments are read from the [[CliCommand]] tree. What completes a value is not in the tree, so
  * [[optionValues]] and [[argumentValues]] give it, and `TestCcasCompletion` fails on a value they leave out.
  */
object CompletionSpec {

  /** What completes a value, an option's or an argument's. */
  enum Offer {

    /** The lines of a file [[CompletionCache]] keeps. */
    case Cached(file: String)

    /** A fixed list, which the bash and zsh scripts each hold once, under `tag`. */
    case Words(tag: String, words: List[String])

    /** Paths on this machine. */
    case Files

    /** The words that suit the argument before it, held as [[Words]] are. */
    case WordsAfter(tag: String, choices: List[Choice])

    /** Nothing, as for a number or a date. */
    case FreeForm
  }

  /** The words offered after any of `keys`. */
  final case class Choice(keys: List[String], words: List[String])

  /** An option by its long name, and what completes its value; `None` for a switch, which takes none. */
  final case class Flag(name: String, aliases: List[String], valueOption: Option[Offer])

  /** A word that can follow `ccas`: a command, or a group of them. */
  sealed trait Entry {
    def name: String
    def summary: String
  }

  /** A runnable command at `path` below `ccas`, with what completes each of its arguments, a repeated one once. */
  final case class Leaf(path: List[String], summary: String, flags: List[Flag], arguments: List[Offer]) extends Entry {
    def name: String = path.last
  }

  final case class Group(name: String, summary: String, leaves: List[Leaf]) extends Entry

  private val Clubs       = Offer.Cached(CompletionCache.ClubsFile)
  private val Criteria    = Offer.Cached(CompletionCache.CriteriaFile)
  private val RecentJobs  = Offer.Cached(CompletionCache.RecentJobsFile)
  private val Shells      = Offer.Words("shells", CompletionShell.values.map(_.name).toList)
  private val EnvKeys     = Offer.Words("envkeys", ServerEnvKeys.all.map(_.name))
  private val SettingKeys = Offer.Words("settingkeys", AppSetting.Key.names)
  private val JobKinds    = Offer.Words("jobkinds", JobKind.values.map(_.toString).toList)
  private val Misfires    = Offer.Words("misfires", MisfirePolicy.values.map(_.wireName).toList)

  /** The values `config set` offers for each key that takes a fixed set of them. */
  private val EnvValues = {
    val keysAndValues = ServerEnvKeys.all.map(key => key.name -> key.values.candidates).filter(_._2.nonEmpty)
    val choices = keysAndValues.map(_._2).distinct.map { values =>
      Choice(keysAndValues.collect { case (key, `values`) => key }, values)
    }
    Offer.WordsAfter("envvalues", choices)
  }

  /** What completes the value of each option that takes one, the same on every command that has the option. */
  private[cli] val optionValues: Map[String, Offer] = Map(
    "--club"                  -> Clubs,
    "--club-id"               -> Offer.FreeForm,
    "--criteria"              -> Criteria,
    "--cron"                  -> Offer.FreeForm,
    "--file"                  -> Offer.Files,
    "--interval-hours"        -> Offer.FreeForm,
    "--kind"                  -> JobKinds,
    "--limit"                 -> Offer.FreeForm,
    "--lookback-hours"        -> Offer.FreeForm,
    "--min-age-hours"         -> Offer.FreeForm,
    "--min-games"             -> Offer.FreeForm,
    "--misfire"               -> Misfires,
    "--months"                -> Offer.FreeForm,
    "--params"                -> Offer.FreeForm,
    "--port"                  -> Offer.FreeForm,
    "--ready-timeout-seconds" -> Offer.FreeForm,
    "--reason"                -> Offer.FreeForm,
    "--refresh-min-hours"     -> Offer.FreeForm,
    "--server"                -> Offer.FreeForm,
    "--since"                 -> Offer.FreeForm,
    // Clubs to scout, so not the managed ones the cache holds.
    "--source-clubs"       -> Offer.FreeForm,
    "--target"             -> Offer.FreeForm,
    "--time-limit-minutes" -> Offer.FreeForm,
    // The JDK's zones change with its version, and the committed script would with them.
    "--tz"    -> Offer.FreeForm,
    "--until" -> Offer.FreeForm
  )

  /** What completes the arguments of each command that takes any, in order. */
  private[cli] val argumentValues: Map[String, List[Offer]] = Map(
    "blacklist add"             -> List(Offer.FreeForm),
    "blacklist remove"          -> List(Offer.FreeForm),
    "cancel"                    -> List(RecentJobs),
    "club add"                  -> List(Clubs),
    "club remove"               -> List(Clubs),
    "club show"                 -> List(Clubs),
    "completion"                -> List(Shells),
    "config get"                -> List(EnvKeys),
    "config set"                -> List(EnvKeys, EnvValues),
    "config unset"              -> List(EnvKeys),
    "logs"                      -> List(RecentJobs),
    "recruit"                   -> List(Offer.FreeForm),
    "recruitment-criteria set"  -> List(Criteria),
    "recruitment-criteria show" -> List(Criteria),
    "schedule remove"           -> List(Offer.FreeForm),
    "settings set"              -> List(SettingKeys, Offer.FreeForm),
    "settings unset"            -> List(SettingKeys),
    "use-club"                  -> List(Clubs)
  )

  /** The words that can follow `ccas`, in tree order. */
  val entries: List[Entry] =
    CommandTree.of(CliCommand.command(CliCommand.DefaultServer)).flatMap(_.children).map { node =>
      if (node.children.isEmpty) { leaf(node) }
      else { Group(node.path.last, node.single.shortDesc, node.leaves.map(leaf)) }
    }

  /** Every runnable command, in tree order. */
  val leaves: List[Leaf] = entries.flatMap {
    case leaf: Leaf   => List(leaf)
    case group: Group => group.leaves
  }

  /** The options `ccas` itself takes. */
  val globalFlags: List[String] = List("--help", "--version")

  private def leaf(node: CommandTree.Node): Leaf = {
    val path = node.path.tail
    Leaf(
      path = path,
      summary = node.single.shortDesc,
      flags = node.options.map(flag),
      arguments = argumentValues.getOrElse(path.mkString(" "), Nil).padTo(node.arguments.size, Offer.FreeForm)
    )
  }

  private def flag(option: Options.Single[?]): Flag = {
    // The name it is declared by, which every option of ours has long.
    val name = option.uid.getOrElse(option.names.last)
    Flag(
      name = name,
      aliases = option.names.filterNot(_ == name),
      valueOption = Option.when(!option.primType.isBool)(optionValues.getOrElse(name, Offer.FreeForm))
    )
  }
}
