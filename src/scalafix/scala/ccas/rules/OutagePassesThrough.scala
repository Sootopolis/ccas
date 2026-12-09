package ccas.rules

import scala.annotation.tailrec
import scala.meta.*

import metaconfig.{Conf, Configured}
import scalafix.v1.*

/** An outage reaches the job as a defect, which no typed handler catches, so the run stops wherever it struck. This
  * rule reports the ZIO methods that can catch or drop a defect, in the packages `OutagePassesThrough.packages` in
  * `.scalafix.conf` lists, so one is never written on a fetch path unnoticed. A deliberate use is waived where it
  * stands with `// scalafix:ok OutagePassesThrough`, and a comment saying why. It reads names, not types, so a
  * method of ours with one of these names is reported too. See
  * docs/adr/0034-an-outage-stops-a-run-outside-the-error-channel.md.
  */
class OutagePassesThrough(packages: List[String]) extends SyntacticRule("OutagePassesThrough") {

  def this() = this(Nil)

  private val CatchesDefects = Set(
    "absorb",
    "absorbWith",
    "catchAllCause",
    "catchAllDefect",
    "catchSomeCause",
    "catchSomeDefect",
    "collectAllSuccesses",
    "collectAllSuccessesPar",
    "exit",
    "exitCode",
    "foldCause",
    "foldCauseZIO",
    "mapErrorCause",
    "race",
    "raceAll",
    "raceEither",
    "raceWith",
    "resurrect",
    "sandbox",
    "sandboxWith",
    "unrefine",
    "unrefineTo",
    "unrefineWith"
  )

  // Only an explicit `packages = []` turns the rule off: a missing or misspelt key would otherwise pass every file.
  override def withConfiguration(config: Configuration): Configured[Rule] =
    config.conf
      .getOrElse[Conf]("OutagePassesThrough")(Conf.Obj.empty)
      .andThen(_.getOrElse[Option[List[String]]]("packages")(None))
      .andThen {
        case Some(packages) => Configured.ok[Rule](new OutagePassesThrough(packages))
        case None =>
          Configured.error("OutagePassesThrough.packages is missing from .scalafix.conf; `packages = []` turns it off")
      }

  override def fix(implicit doc: SyntacticDocument): Patch =
    if (packages.nonEmpty && packageOf(doc.tree).exists(covered)) {
      doc.tree.collect {
        case Term.Select(_, name @ Term.Name(value)) if CatchesDefects.contains(value) => report(name)
        case infix: Term.ApplyInfix if CatchesDefects.contains(infix.op.value)         => report(infix.op)
      }.asPatch
    } else { Patch.empty }

  private def report(name: Term.Name): Patch =
    Patch.lint(
      Diagnostic(
        id = "",
        message =
          s"${name.value} can catch or drop a defect, and an outage is one (ADR 0034): let it pass, or waive this " +
            "line with `// scalafix:ok OutagePassesThrough` and say why",
        position = name.pos
      )
    )

  private def covered(pkg: String): Boolean =
    packages.exists(prefix => pkg == prefix || pkg.startsWith(s"$prefix."))

  // The file's package, read down its chain of package clauses as PackageLayers reads it, which keeps a file to one.
  private def packageOf(tree: Tree): Option[String] = {
    @tailrec
    def descend(stats: List[Stat], names: List[String]): List[String] =
      stats.collectFirst { case pkg: Pkg => pkg } match {
        case Some(pkg) => descend(pkg.body.stats, names :+ pkg.ref.syntax.filterNot(_.isWhitespace))
        case None      => names
      }
    tree match {
      case source: Source =>
        val names = descend(source.stats, Nil)
        Option.when(names.nonEmpty)(names.mkString("."))
      case _ => None
    }
  }
}
