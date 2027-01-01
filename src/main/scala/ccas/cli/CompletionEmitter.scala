package ccas.cli

import ccas.cli.CompletionSpec.{Flag, Group, Leaf, Offer}

/** Emits self-contained, pure-shell completion scripts (bash/zsh/fish) generated from [[CompletionSpec]]. The scripts
  * run entirely in the shell at `<TAB>` time — no JVM boot, no network — so completion is instant (the issue's <50ms
  * bar). The only JVM cost is running `ccas completion <shell>` once at install. Club slugs,
  * criteria names and job ids come from cache files written by normal `ccas` commands (see [[CompletionCache]]).
  *
  * bash and zsh offer an option only where [[CommandLine]] accepts it, which `TestCcasCompletion` checks after each
  * command, each of its options and an argument. fish still offers options after an argument, and again once given.
  *
  * Output is a pure function of [[CompletionSpec]] and is byte-stable (fixed iteration order), so `completions/ccas.bash`
  * can be the committed output of `bash` and `TestCcasCompletion` can assert the two match exactly.
  */
object CompletionEmitter {

  def render(shell: String): Either[String, String] =
    CompletionShell.values
      .find(_.name == shell)
      .map {
        case CompletionShell.Bash => bash
        case CompletionShell.Zsh  => zsh
        case CompletionShell.Fish => fish
      }
      .toRight(s"unknown shell '$shell' (expected one of: ${CompletionShell.names})")

  private val flags: List[Flag] = CompletionSpec.leaves.flatMap(_.flags).distinct

  private val groups: List[Group] = CompletionSpec.entries.collect { case group: Group => group }

  // --- bash and zsh: one text, but for how each hands words to its shell ---

  // `_ccas_cache FILE` prints a cache file, a relative XDG_CACHE_HOME ignored as `AppDir.XdgBase` does.
  private val posixCacheFunction: String =
    """_ccas_cache() {
      |  local base="${XDG_CACHE_HOME:-}"
      |  [[ $base == /* ]] || base="$HOME/.cache"
      |  local f="$base/ccas/$1"
      |  [[ -r $f ]] && cat -- "$f"
      |}""".stripMargin

  /** What the scripts call a kind of value, if they offer anything for it. */
  private def kindOf(offer: Offer): Option[String] = offer match {
    case Offer.Cached(file)       => Some(file)
    case Offer.Words(tag, _)      => Some(tag)
    case Offer.WordsAfter(tag, _) => Some(tag)
    case Offer.Files              => Some("files")
    case Offer.FreeForm           => None
  }

  private def printed(words: List[String]): String = s"printf '%s\\n' ${words.mkString(" ")}"

  // `_ccas_list KIND KEY` prints what completes a value of that kind, a line each, KEY being the argument before it.
  private val posixListFunction: String = {
    val offers = (flags.flatMap(_.valueOption) ++ CompletionSpec.leaves.flatMap(_.arguments)).distinct
    val arms = offers.flatMap {
      case Offer.Cached(file)      => List(s"    $file) _ccas_cache $file ;;")
      case Offer.Words(tag, words) => List(s"    $tag) ${printed(words)} ;;")
      case Offer.WordsAfter(tag, choices) =>
        List(s"    $tag)", "      case \"$2\" in") ++
          choices.map(choice => s"        ${choice.keys.mkString("|")}) ${printed(choice.words)} ;;") ++
          List("      esac ;;")
      case Offer.Files | Offer.FreeForm => Nil
    }
    (List("_ccas_list() {", "  case \"$1\" in") ++ arms ++ List("  esac", "}")).mkString("\n")
  }

  // Before a `--`, an argument that starts with a dash is refused, so none is offered.
  private val posixValueFunction: String =
    """# _ccas_value KIND KEY UNDASHED: complete a value of that kind; UNDASHED leaves out those that start with a dash.
      |_ccas_value() {
      |  if [[ $1 == files ]]; then _ccas_files; return; fi
      |  local value
      |  local -a found
      |  while IFS= read -r value; do
      |    [[ -z $value || ( -n $3 && $value == -* ) ]] || found+=("$value")
      |  done < <(_ccas_list "$1" "$2")
      |  _ccas_offer "${found[@]}"
      |}""".stripMargin

  /** The `case` arm that says what a runnable command takes: its options, and the kind of argument now being typed. */
  private def leafArm(leaf: Leaf): String = {
    val optsOption = Option.when(leaf.flags.nonEmpty)(s"opts=(${leaf.flags.map(_.name).mkString(" ")})")
    val kinds = leaf.arguments.map(kindOf).zipWithIndex.collect { case (Some(kind), i) => s"$i) kind=\"$kind\" ;;" }
    val kindOption = Option.when(kinds.nonEmpty)(s"case $$args in ${kinds.mkString(" ")} esac")
    val takes      = (optsOption ++ kindOption).map(" " + _).mkString(";")
    s"    \"${leaf.path.mkString(" ")}\")$takes ;;"
  }

  private val commandArms: List[String] = CompletionSpec.entries.flatMap {
    case leaf: Leaf => List(leafArm(leaf))
    case group: Group =>
      s"    \"${group.name}\") _ccas_offer ${group.leaves.map(_.name).mkString(" ")} --help; return ;;" ::
        group.leaves.map(leafArm)
  }

  private val posixOptionValueFunction: String = {
    val arms =
      flags.flatMap(flag => flag.valueOption.flatMap(kindOf).map(kind => s"    ${flag.name}) _ccas_value $kind ;;"))
    (List("# _ccas_option_value OPTION: complete its value.", "_ccas_option_value() {", "  case \"$1\" in") ++ arms ++
      List("  esac", "}")).mkString("\n")
  }

  private val aliasArms: String =
    flags.filter(_.aliases.nonEmpty).map(flag => s"${flag.aliases.mkString("|")}) w=\"${flag.name}\" ;;").mkString(" ")

  // `_ccas_complete` works out what may follow the words typed so far, by `CommandLine`'s rules: options go before
  // arguments and are given once, and only after a `--` may an argument start with a dash.
  private val posixCompleteFunction: String = {
    val valueFlags = flags.filter(_.valueOption.isDefined).map(_.name).mkString("|")
    val flagNames  = flags.flatMap(flag => flag.name :: flag.aliases).distinct.mkString("|")
    val top        = (CompletionSpec.entries.map(_.name) ++ CompletionSpec.globalFlags).mkString(" ")
    val verbatim = CompletionSpec.leaves
      .filter(leaf => leaf.flags.isEmpty && leaf.arguments.nonEmpty)
      .map(leaf => s"\"${leaf.path.mkString(" ")}\"")
      .mkString("|")
    s"""# Completes $$cur after the words in $$typed, those between "ccas" and it.
       |_ccas_complete() {
       |  # The command; "named" once it is a runnable one, "verbatim" if it has no options, and "names" after a --.
       |  local cmd="" named="" verbatim="" names=""
       |  # The options given, one whose value comes next, whether the last word was a switch, and the arguments.
       |  local given=" " awaiting="" switch="" args=0 last="" w
       |  for w in "$${typed[@]}"; do
       |    if [[ -n $$names || ( -n $$verbatim && $$w != -- ) ]]; then (( args++ )); last="$$w"; continue; fi
       |    if [[ -n $$awaiting ]]; then
       |      # An option is no value, nor is a --: the one before is refused without its own.
       |      case "$${w%%=*}" in --|$flagNames) return ;; esac
       |      given+="$$awaiting "; awaiting=""; continue
       |    fi
       |    # A true or false after a switch is its value.
       |    if [[ -n $$switch ]]; then switch=""; [[ $$w == true || $$w == false ]] && continue; fi
       |    # Before a command, an option is refused, or makes the line a call for help.
       |    [[ -n $$named || $$w == -- || $$w != -* ]] || return
       |    case "$$w" in $aliasArms esac
       |    case "$$w" in
       |      --) names="$$named" ;;
       |      $valueFlags) awaiting="$$w" ;;
       |      -*=*) given+="$${w%%=*} " ;;
       |      -?*) switch=1; given+="$$w " ;;
       |      *)
       |        if [[ -n $$named ]]; then (( args++ )); last="$$w"
       |        else
       |          cmd="$${cmd:+$$cmd }$$w"
       |          case "$$cmd" in
       |            ${groups.map(_.name).mkString("|")}) ;;
       |            $verbatim) named=1 verbatim=1 ;;
       |            *) named=1 ;;
       |          esac
       |        fi ;;
       |    esac
       |  done
       |
       |  local kind=""
       |  local -a opts left
       |  case "$$cmd" in
       |    "") _ccas_offer $top; return ;;
       |${commandArms.mkString("\n")}
       |    *) return ;;
       |  esac
       |
       |  # After an argument every option is refused but --help, and so is one already given.
       |  if (( args == 0 )); then
       |    for w in "$${opts[@]}"; do [[ $$given == *" $$w "* ]] || left+=("$$w"); done
       |  fi
       |  # An option's value, after it or joined to it, is completed only where the option itself may be given.
       |  if [[ -z $$awaiting && -z $$names && $$cur == --*=* ]]; then
       |    awaiting="$${cur%%=*}"; _ccas_joined
       |    # The shell leaves a ~ there as it is, and ccas would look for a file of that name.
       |    [[ $${cur#[\\"\\']} != '~'* ]] || return
       |  fi
       |  if [[ -n $$awaiting ]]; then
       |    for w in "$${left[@]}"; do if [[ $$w == "$$awaiting" ]]; then _ccas_option_value "$$w"; fi; done
       |  elif [[ -n $$names ]]; then _ccas_value "$$kind" "$$last"
       |  elif [[ $${cur#[\\"\\']} == -* || ( -z $$kind && $$args == 0 ) ]]; then _ccas_offer "$${left[@]}" --help
       |  else _ccas_value "$$kind" "$$last" undashed; fi
       |}""".stripMargin
  }

  private val posixFunctions: List[String] =
    List(posixCacheFunction, posixListFunction, posixValueFunction, posixOptionValueFunction, posixCompleteFunction)

  // --- bash ---

  // Readline replaces only `$2` of the word typed: in bash, what follows its last : or =, or starts at its last @. So a
  // name is offered less `$kept`, what comes before that, and after `$lead`, an option it replaces with the value joined to
  // it. Readline quotes no name but a path's, in bash 4+.
  private val bashAddFunction: String =
    """# _ccas_add NAME QUOTE: offer a name, less what readline keeps of the word typed; QUOTE if readline won't quote it.
      |_ccas_add() {
      |  local name="$lead${1#"$kept"}" added="${1#"${word%\$}"}"
      |  # After an opening quote a name needs no other, but none is offered that adds what the shell would read there.
      |  # Readline quotes a path's ' there, but leaves a $ or a ` live inside "", so those go for paths too.
      |  case "$cur" in
      |    \"*) [[ $added != *[\$\`\"\\!]* ]] || return ;;
      |    \'*) [[ -z $2 || $added != *\'* ]] || return ;;
      |    *) [[ -z $2 ]] || printf -v name '%q' "$name" ;;
      |  esac
      |  COMPREPLY+=("$name")
      |}""".stripMargin

  private val bashOfferFunction: String =
    """_ccas_offer() {
      |  local name
      |  for name in "$@"; do if [[ $name == "$word"* ]]; then _ccas_add "$name" quote; fi; done
      |}""".stripMargin

  // `_ccas_files` uses bash-completion's `_filedir` where loaded, and else reads paths line by line. compopt (bash 4+)
  // has readline quote them and end a directory with its `/`, which bash 3.2 gets from here (#499). Readline can't tell a
  // directory by a path that `$kept` is missing from, or that `$lead` is before, and it quotes the latter wrongly.
  private val bashFilesFunction: String =
    """_ccas_files() {
      |  local f quote="" found=()
      |  if declare -F _filedir >/dev/null 2>&1; then
      |    _filedir; found=("${COMPREPLY[@]}"); COMPREPLY=()
      |  else
      |    compopt -o filenames 2>/dev/null || quote=1
      |    while IFS= read -r f; do found+=("$f"); done < <(compgen -f -- "$word")
      |  fi
      |  if [[ -n $lead ]]; then compopt +o filenames 2>/dev/null; quote=1; fi
      |  for f in "${found[@]}"; do
      |    if [[ -n $quote$kept && -d ${f/#\~\//$HOME/} ]]; then f+=/; compopt -o nospace 2>/dev/null; fi
      |    _ccas_add "$f" "$quote"
      |  done
      |}""".stripMargin

  private val bashUnquoteFunction: String =
    """# Sets $REPLY to a typed word less its opening quote and its backslashes, but for one that was itself escaped.
      |_ccas_unquote() {
      |  REPLY="${1#[\"\']}"
      |  REPLY="${REPLY//\\\\/$'\001'}"
      |  REPLY="${REPLY//\\/}"
      |  REPLY="${REPLY//$'\001'/\\}"
      |}""".stripMargin

  private val bashJoinedFunction: String =
    """# Leaves $cur the value of an option joined to it. Where = doesn't split a word, readline keeps nothing of it, and so
      |# replaces the option too.
      |_ccas_joined() {
      |  local REPLY
      |  [[ -n $kept ]] || lead="${cur%%=*}="
      |  kept="${kept#*=}"; cur="${cur#*=}"
      |  [[ $cur != [\"\']* ]] || kept="${kept#[\"\']}"
      |  _ccas_unquote "$cur"; word="$REPLY"
      |}""".stripMargin

  private val bashMainFunction: String =
    """_ccas() {
      |  # What follows reads empty arrays and arguments not given, which `set -u` would refuse.
      |  if [[ $- == *u* ]]; then set +u; _ccas "$@"; set -u; return; fi
      |  local cur prev words cword w
      |  COMPREPLY=()
      |  if declare -F _init_completion >/dev/null 2>&1; then
      |    _init_completion -n :=@ || return
      |  else
      |    # bash 4+ splits a word at : = and @, so a URL would pass for several arguments: rejoin what no space parts.
      |    local line="$COMP_LINE"
      |    words=() cword=-1
      |    for w in "${COMP_WORDS[@]:0:COMP_CWORD+1}"; do
      |      if (( cword < 0 )) || [[ $line == [[:space:]]* ]]; then
      |        (( cword++ )); line="${line#"${line%%[![:space:]]*}"}"
      |      fi
      |      words[cword]+="$w"
      |      line="${line#"$w"}"
      |    done
      |    # The word under the cursor, up to it.
      |    line="${COMP_LINE:COMP_POINT}"
      |    cur="${words[cword]%"${line%%[[:space:]]*}"}"
      |  fi
      |  # The words before it as ccas will read them, less any redirection and the file it names. <(this) is no redirection.
      |  local REPLY word kept="" lead="" typed=() redirected="" redirection='^([0-9]*|\{[A-Za-z0-9_]+\})[<>]+'
      |  for w in "${words[@]:1:cword-1}"; do
      |    if [[ -n $redirected ]]; then redirected=""
      |    elif [[ $w =~ $redirection && $w != [\<\>]\(* ]]; then [[ $w == "${BASH_REMATCH[0]}" ]] && redirected=1
      |    else _ccas_unquote "$w"; typed+=("${REPLY%[\"\']}"); fi
      |  done
      |  [[ -z $redirected ]] || return
      |  _ccas_unquote "$cur"; word="$REPLY"
      |  _ccas_unquote "$2"; [[ $word == *"$REPLY" ]] && kept="${word%"$REPLY"}"
      |  _ccas_complete
      |}""".stripMargin

  // bash 3.2 has no compopt to drop the space after a directory for one completion, so it registers with nospace and
  // adds the space itself to every candidate but a directory, or one in quotes, where it would go inside them.
  private val bashRegistration: String =
    """if type compopt >/dev/null 2>&1; then
      |  complete -F _ccas ccas
      |else
      |  _ccas_spaced() {
      |    _ccas "$@"
      |    [[ ${COMP_WORDS[COMP_CWORD]} == [\"\']* || ${COMP_WORDS[COMP_CWORD]} == --*=[\"\']* ]] && return
      |    local i
      |    for i in "${!COMPREPLY[@]}"; do [[ ${COMPREPLY[i]} == */ ]] || COMPREPLY[i]+=" "; done
      |  }
      |  complete -o nospace -F _ccas_spaced ccas
      |fi""".stripMargin

  val bash: String = {
    val header =
      """# bash completion for ccas — generated, pure-shell (JVM-free, instant). See Sootopolis/ccas#49.
        |#
        |# DO NOT EDIT — generated by `ccas completion bash`.
        |# In the ccas repo, regenerate completions/ccas.bash after a command-tree change as .claude/rules/cli.md says.
        |# TestCcasCompletion asserts this file equals the emitter output and stays valid bash.
        |#
        |# Install:  ln -sf "$PWD/completions/ccas.bash" ~/.local/share/bash-completion/completions/ccas
        |# (bash-completion auto-loads it; or `source` it from ~/.bashrc).
        |#
        |# Club names, criteria names and job ids come from files in ${XDG_CACHE_HOME:-$HOME/.cache}/ccas/, one to a line,
        |# which normal ccas commands refresh.""".stripMargin
    // The registration ends the function it registers.
    val bashFunctions = List(
      bashAddFunction,
      bashOfferFunction,
      bashFilesFunction,
      bashUnquoteFunction,
      bashJoinedFunction,
      bashMainFunction + "\n" + bashRegistration
    )
    (List(header) ++ posixFunctions ++ bashFunctions).mkString("\n\n") + "\n"
  }

  // --- zsh ---

  val zsh: String = {
    val header =
      """# zsh completion for ccas — generated, pure-shell (JVM-free). See Sootopolis/ccas#49.
        |# Enable:  eval "$(ccas completion zsh)"   (add to ~/.zshrc, after `autoload -Uz compinit && compinit`).""".stripMargin
    val main =
      """_ccas_offer() { compadd -- "$@" }
        |
        |_ccas_files() { _files }
        |
        |# Leaves $cur the value of an option joined to it. zsh undoes a compset when its function ends, unless told not to.
        |_ccas_joined() { compset -P 1 '*='; compstate[restore]=""; cur="${cur#*=}" }
        |
        |_ccas() {
        |  local cur="${words[CURRENT]}"
        |  local -a typed
        |  typed=("${(@Q)words[2,CURRENT-1]}")
        |  _ccas_complete
        |}
        |
        |compdef _ccas ccas 2>/dev/null""".stripMargin
    (List(header) ++ posixFunctions ++ List(main)).mkString("\n\n") + "\n"
  }

  // --- fish ---

  private def fishCond(leaf: Leaf): String = leaf.path.map("__fish_seen_subcommand_from " + _).mkString("; and ")

  private def fishFlagLines(leaf: Leaf): List[String] = {
    // `--help` is on every command (zio-cli built-in); append it for parity with the bash/zsh scripts.
    val help = Flag(name = "--help", aliases = Nil, valueOption = None)
    (leaf.flags :+ help).map { flag =>
      val names = (flag.aliases :+ flag.name).map { name =>
        if (name.startsWith("--")) { s" -l ${name.drop(2)}" }
        else { s" -s ${name.drop(1)}" }
      }
      s"complete -c ccas -n '${fishCond(leaf)}'${names.mkString}${flag.valueOption.fold("")(" -r" + fishValue(_))}"
    }
  }

  /** What a `complete` line adds to offer a value; `-F` overrides the script's own `complete -c ccas -f`. */
  private def fishValue(offer: Offer): String = offer match {
    case Offer.Cached(file)                      => s" -a '(__fish_ccas_cache $file)'"
    case Offer.Words(_, words)                   => s" -a '${words.mkString(" ")}'"
    case Offer.Files                             => " -F"
    case Offer.WordsAfter(_, _) | Offer.FreeForm => ""
  }

  // fish offers a command's arguments without counting those typed: it has no portable way to. Harmless, as they are
  // prefix-filtered. A fixed list is offered until one of its words is typed, and what suits a word once that is.
  private def fishArgumentLines(leaf: Leaf): List[String] = {
    val cond = fishCond(leaf)
    leaf.arguments.distinct.flatMap {
      case Offer.WordsAfter(_, choices) =>
        choices.map { choice =>
          fishArgumentLine(
            s"$cond; and __fish_seen_subcommand_from ${choice.keys.mkString(" ")}",
            s" -a '${choice.words.mkString(" ")}'"
          )
        }
      case offer @ Offer.Words(_, words) =>
        List(fishArgumentLine(s"$cond; and not __fish_seen_subcommand_from ${words.mkString(" ")}", fishValue(offer)))
      case Offer.FreeForm => Nil
      case offer          => List(fishArgumentLine(cond, fishValue(offer)))
    }
  }

  private def fishArgumentLine(when: String, offered: String): String = s"complete -c ccas -n '$when' -f$offered"

  // The help is free text from `CliCommand`, so what fish's double quotes would read as syntax is escaped.
  private def fishDescription(summary: String): String =
    "\"" + summary.replace("\\", "\\\\").replace("\"", "\\\"").replace("$", "\\$") + "\""

  val fish: String = {
    val header = List(
      "# fish completion for ccas — generated, pure-shell (JVM-free). See Sootopolis/ccas#49.",
      "# Install:  ccas completion fish > ~/.config/fish/completions/ccas.fish",
      "",
      "function __fish_ccas_cache",
      "  set -l base \"$XDG_CACHE_HOME\"",
      "  string match -q -- '/*' \"$base\"; or set base \"$HOME/.cache\"",
      "  set -l f \"$base/ccas/$argv[1]\"",
      "  test -r \"$f\"; and cat -- \"$f\"",
      "end",
      "",
      "complete -c ccas -f"
    )
    // Top-level subcommands (only before any subcommand is chosen).
    val topSubs = CompletionSpec.entries.map { entry =>
      s"complete -c ccas -n '__fish_use_subcommand' -a '${entry.name}' -d ${fishDescription(entry.summary)}"
    }
    // Group children (e.g. blacklist add/list/remove), shown once the group is seen but no child is.
    val groupChildren = groups.flatMap { group =>
      val when = s"__fish_seen_subcommand_from ${group.name}; and not __fish_seen_subcommand_from " +
        group.leaves.map(_.name).mkString(" ")
      group.leaves.map(leaf => s"complete -c ccas -n '$when' -a '${leaf.name}' -d ${fishDescription(leaf.summary)}")
    }
    val flagLines = CompletionSpec.leaves.flatMap(fishFlagLines) :+
      "complete -c ccas -n '__fish_use_subcommand' -l version"
    val argumentLines = CompletionSpec.leaves.flatMap(fishArgumentLines)
    List(header, topSubs, groupChildren, flagLines, argumentLines).map(_.mkString("\n")).mkString("\n\n") + "\n"
  }
}
