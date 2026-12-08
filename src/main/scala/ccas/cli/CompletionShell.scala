package ccas.cli

/** A shell `ccas completion` writes a script for. Apart from [[CompletionEmitter]], whose scripts read the command
  * tree while it is built, so the tree's help can name these without a cycle.
  */
enum CompletionShell {
  case Bash, Zsh, Fish

  /** As `ccas completion` takes it. */
  def name: String = toString.toLowerCase
}

object CompletionShell {

  /** Every shell's name, as `ccas completion`'s help lists them. */
  val names: String = values.map(_.name).mkString(", ")
}
