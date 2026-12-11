package ccas.cli

import ccas.analysis.tables.AppSetting
import ccas.cli.CompletionSpec.{Group, Leaf, PositionalKind}
import ccas.server.config.ServerEnvKeys

/** Emits self-contained, pure-shell completion scripts (bash/zsh/fish) generated from [[CompletionSpec]]. The scripts
  * run entirely in the shell at `<TAB>` time — no JVM boot, no network — so completion is instant (the issue's <50ms
  * bar). The only JVM cost is running `ccas completion <shell>` once at install. Dynamic club-slug and job-id
  * candidates come from cache files written by normal `ccas` commands (see [[CompletionCache]]).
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

  // --- shared spec-derived fragments ---

  /** What completion offers as `ccas completion`'s argument. */
  private val shellWords: String = CompletionShell.values.map(_.name).mkString(" ")

  private def posTag(k: PositionalKind): String = k match {
    case PositionalKind.Slug       => "slug"
    case PositionalKind.JobId      => "jobid"
    case PositionalKind.Shell      => "shell"
    case PositionalKind.EnvKey     => "envkey"
    case PositionalKind.EnvSetting => "envset"
    case PositionalKind.SettingKey => "setkey"
    case _                         => ""
  }

  // Static, compile-time candidate list for the `config get/set/unset` env-var-name positional. The completion scripts
  // are pure-shell (no JVM callback), so the names are embedded directly. Registry order → byte-stable output.
  private val envKeys: String = ServerEnvKeys.all.map(_.name).mkString(" ")

  // Likewise the keys `settings set/unset` take, as this build declares them.
  private val settingKeys: String = AppSetting.Key.names.mkString(" ")

  /** The keys `config set <key> <TAB>` offers values for, grouped by those values, in registry order. */
  private val envValueGroups: List[(String, List[String])] = {
    val offering = ServerEnvKeys.all.filter(_.values.candidates.nonEmpty)
    offering.map(_.values).distinct.map { values =>
      values.candidates.mkString(" ") -> offering.filter(_.values == values).map(_.name)
    }
  }

  // bash and zsh both: `_ccas_env_values KEY` prints the values `config set KEY` offers, or nothing for a free-form key.
  private val envValuesFunction: List[String] =
    List("_ccas_env_values() {", "  case \"$1\" in") ++
      envValueGroups.map { case (values, keys) => "    " + keys.mkString("|") + ") echo \"" + values + "\" ;;" } ++
      List("  esac", "}")

  // bash and zsh both: `_ccas_cache FILE` prints a cache file, a relative XDG_CACHE_HOME ignored as `AppDir.XdgBase` does.
  private val posixCacheFunction: List[String] =
    List(
      "_ccas_cache() {",
      "  local base=\"${XDG_CACHE_HOME:-}\"",
      "  [[ $base == /* ]] || base=\"$HOME/.cache\"",
      "  local f=\"$base/ccas/$1\"",
      "  [[ -r $f ]] && cat -- \"$f\"",
      "}"
    )

  // bash: `_ccas_files` uses bash-completion's `_filedir` where loaded. Without it, the typed word is unescaped for
  // compgen and paths read line by line; compopt (bash 4+) has readline quote them, and bash 3.2 gets them quoted here,
  // a directory with its `/`, kept free of a trailing space by `bashRegistration` (#499).
  private val bashFilesFunction: List[String] =
    List(
      "_ccas_files() {",
      "  if declare -F _filedir >/dev/null 2>&1; then _filedir; return; fi",
      "  local f quote=1 word=\"${cur//\\\\\\\\/$'\\001'}\"",
      "  word=\"${word//\\\\/}\"",
      "  word=\"${word//$'\\001'/\\\\}\"",
      "  COMPREPLY=()",
      "  compopt -o filenames 2>/dev/null && quote=0",
      "  while IFS= read -r f; do",
      "    if (( quote )); then",
      "      [[ -d $f ]] && f+=/",
      "      COMPREPLY+=(\"$(printf '%q' \"$f\")\")",
      "    else COMPREPLY+=(\"$f\"); fi",
      "  done < <(compgen -f -- \"$word\")",
      "}"
    )

  // bash 3.2 has no compopt to drop the space after a directory for one completion, so it registers with nospace and
  // adds the space itself to every candidate but a directory.
  private val bashRegistration: List[String] =
    List(
      "if type compopt >/dev/null 2>&1; then",
      "  complete -F _ccas ccas",
      "else",
      "  _ccas_spaced() {",
      "    _ccas",
      "    local i",
      "    for i in \"${!COMPREPLY[@]}\"; do [[ ${COMPREPLY[i]} == */ ]] || COMPREPLY[i]+=\" \"; done",
      "  }",
      "  complete -o nospace -F _ccas_spaced ccas",
      "fi"
    )

  // `--help` is appended by the emitted scripts themselves, so it is dropped from the per-command option list here.
  private def optsOf(leaf: Leaf): String = leaf.flags.filterNot(_ == "--help").mkString(" ")

  /** `opts="…"; pos="…"` assignment fragment for a leaf (either half omitted when empty). */
  private def assigns(leaf: Leaf): String = {
    val opts = optsOf(leaf)
    val pos  = posTag(leaf.positional)
    List(
      Option.when(opts.nonEmpty)("opts=\"" + opts + "\""),
      Option.when(pos.nonEmpty)("pos=\"" + pos + "\"")
    ).flatten.mkString("; ")
  }

  private val top: String        = CompletionSpec.topLevel.mkString(" ")
  private val global: String     = CompletionSpec.globalFlags.mkString(" ")
  private val valueGuard: String = CompletionSpec.valueFlags.mkString("|")

  // Group commands consume two leading words (group + subcommand) before positionals, so their positional `base` is 2.
  // Derived from the group list so adding a group can't silently leave its subcommands' slug completion off-by-one.
  private val groupBaseGuard: String = CompletionSpec.groups.map(g => "$cmd == " + g.name).mkString(" || ")
  private val groupNames: String     = CompletionSpec.groups.map(_.name).mkString("/")

  // --- bash ---

  private def bashLeafArm(leaf: Leaf): String =
    "    " + leaf.name + ") " + assigns(leaf) + " ;;"

  private def bashGroupArm(group: Group): String = {
    val header = List(
      "    " + group.name + ")",
      "      case \"$sub\" in",
      "        \"\") COMPREPLY=( $(compgen -W \"" + group.children.mkString(" ") + " --help\" -- \"$cur\") ); return ;;"
    )
    val childArms = CompletionSpec.leavesOf(group.name).map(l => "        " + l.name + ") " + assigns(l) + " ;;")
    val footer    = List("        *) COMPREPLY=(); return ;;", "      esac ;;")
    (header ++ childArms ++ footer).mkString("\n")
  }

  val bash: String = {
    val arms = CompletionSpec.topLevel.flatMap { name =>
      CompletionSpec.groups.find(_.name == name).map(bashGroupArm)
        .orElse(CompletionSpec.topLevelLeaves.find(_.name == name).map(bashLeafArm))
    }
    val lines = List(
      "# bash completion for ccas — generated, pure-shell (JVM-free, instant). See Sootopolis/ccas#49.",
      "#",
      "# DO NOT EDIT — generated by `ccas completion bash`.",
      "# In the ccas repo, regenerate completions/ccas.bash after a command-tree change as .claude/rules/cli.md says.",
      "# TestCcasCompletion asserts this file equals the emitter output and stays valid bash.",
      "#",
      "# Install:  ln -sf \"$PWD/completions/ccas.bash\" ~/.local/share/bash-completion/completions/ccas",
      "# (bash-completion auto-loads it; or `source` it from ~/.bashrc).",
      "#",
      "# Club-slug and job-id completion read caches refreshed by normal ccas commands:",
      "#   ${XDG_CACHE_HOME:-$HOME/.cache}/ccas/clubs.txt        (one slug per line)",
      "#   ${XDG_CACHE_HOME:-$HOME/.cache}/ccas/recent-jobs.txt  (one job id per line)",
      "#",
      "# COMPREPLY=( $(compgen ...) ) is the standard, bash-3.2/macOS-safe completion idiom; the word-splitting is",
      "# intentional (compgen yields newline-separated, space-free candidates). mapfile is the SC2207 fix but is bash 4+.",
      "# File paths may hold spaces or glob characters, so _ccas_files reads them line by line instead.",
      "# shellcheck disable=SC2207",
      ""
    ) ++ posixCacheFunction ++ List(
      ""
    ) ++ envValuesFunction ++ List(
      ""
    ) ++ bashFilesFunction ++ List(
      "",
      "_ccas() {",
      "  local cur prev words cword",
      "  if declare -F _init_completion >/dev/null 2>&1; then",
      "    _init_completion -n : || return",
      "  else",
      "    cur=\"${COMP_WORDS[COMP_CWORD]}\"",
      "    prev=\"${COMP_WORDS[COMP_CWORD-1]}\"",
      "    cword=$COMP_CWORD",
      "    words=(\"${COMP_WORDS[@]}\")",
      "  fi",
      "",
      "  local top=\"" + top + "\"",
      "  local global=\"" + global + "\"",
      "  local envkeys=\"" + envKeys + "\"",
      "  local setkeys=\"" + settingKeys + "\"",
      "",
      "  # First non-flag word after \"ccas\" is the command; the next is the subcommand (" + groupNames + ").",
      "  local cmd=\"\" sub=\"\" i",
      "  for (( i = 1; i < cword; i++ )); do",
      "    case \"${words[i]}\" in",
      "      -*) ;;",
      "      *) if [[ -z $cmd ]]; then cmd=\"${words[i]}\"; else sub=\"${words[i]}\"; break; fi ;;",
      "    esac",
      "  done",
      "",
      "  # Right after --club: offer cached club slugs. After --file: paths. Right after any other value flag: nothing.",
      "  case \"$prev\" in",
      "    " + CompletionSpec.clubFlag + ") COMPREPLY=( $(compgen -W \"$(_ccas_cache clubs.txt)\" -- \"$cur\") ); return ;;",
      "    " + CompletionSpec.fileFlag + ") _ccas_files; return ;;",
      "    " + valueGuard + ") return ;;",
      "  esac",
      "",
      "  local opts=\"\" pos=\"\"",
      "  case \"$cmd\" in",
      "    \"\") COMPREPLY=( $(compgen -W \"$top $global\" -- \"$cur\") ); return ;;"
    ) ++ arms ++ List(
      "    *) COMPREPLY=(); return ;;",
      "  esac",
      "",
      "  if [[ $cur == -* ]]; then",
      "    COMPREPLY=( $(compgen -W \"$opts --help\" -- \"$cur\") ); return",
      "  fi",
      "",
      "  # Index of the current positional (0 = first), skipping flags and the value a value-flag consumes.",
      "  local posn=0 j skip=0 w base=1",
      "  for (( j = 1; j < cword; j++ )); do",
      "    w=\"${words[j]}\"",
      "    if (( skip )); then skip=0; continue; fi",
      "    case \"$w\" in",
      "      -*) case \"$w\" in " + valueGuard + ") skip=1 ;; esac ;;",
      "      *) (( posn++ )) ;;",
      "    esac",
      "  done",
      "  [[ " + groupBaseGuard + " ]] && base=2",
      "  local posIndex=$(( posn - base ))",
      "",
      "  case \"$pos\" in",
      "    slug)   (( posIndex == 0 )) && COMPREPLY=( $(compgen -W \"$(_ccas_cache clubs.txt)\" -- \"$cur\") ) ;;",
      "    jobid)  (( posIndex == 0 )) && COMPREPLY=( $(compgen -W \"$(_ccas_cache recent-jobs.txt)\" -- \"$cur\") ) ;;",
      "    shell)  (( posIndex == 0 )) && COMPREPLY=( $(compgen -W \"" + shellWords + "\" -- \"$cur\") ) ;;",
      "    envkey) (( posIndex == 0 )) && COMPREPLY=( $(compgen -W \"$envkeys\" -- \"$cur\") ) ;;",
      // `config set` takes no flags, so the word before its value is always the key.
      "    envset) (( posIndex == 0 )) && COMPREPLY=( $(compgen -W \"$envkeys\" -- \"$cur\") )",
      "            (( posIndex == 1 )) && COMPREPLY=( $(compgen -W \"$(_ccas_env_values \"$prev\")\" -- \"$cur\") ) ;;",
      "    setkey) (( posIndex == 0 )) && COMPREPLY=( $(compgen -W \"$setkeys\" -- \"$cur\") ) ;;",
      "    *) COMPREPLY=( $(compgen -W \"$opts --help\" -- \"$cur\") ) ;;",
      "  esac",
      "}"
    ) ++ bashRegistration
    lines.mkString("\n") + "\n"
  }

  // --- zsh ---

  private def zshLeafArm(leaf: Leaf): String =
    "    " + leaf.name + ") " + assigns(leaf) + " ;;"

  private def zshGroupArm(group: Group): String = {
    val header = List(
      "    " + group.name + ")",
      "      case \"$sub\" in",
      "        \"\") compadd -- " + group.children.mkString(" ") + " --help; return ;;"
    )
    val childArms = CompletionSpec.leavesOf(group.name).map(l => "        " + l.name + ") " + assigns(l) + " ;;")
    val footer    = List("        *) return ;;", "      esac ;;")
    (header ++ childArms ++ footer).mkString("\n")
  }

  val zsh: String = {
    val arms = CompletionSpec.topLevel.flatMap { name =>
      CompletionSpec.groups.find(_.name == name).map(zshGroupArm)
        .orElse(CompletionSpec.topLevelLeaves.find(_.name == name).map(zshLeafArm))
    }
    val lines = List(
      "# zsh completion for ccas — generated, pure-shell (JVM-free). See Sootopolis/ccas#49.",
      "# Enable:  eval \"$(ccas completion zsh)\"   (add to ~/.zshrc, after `autoload -Uz compinit && compinit`).",
      ""
    ) ++ posixCacheFunction ++ List(
      ""
    ) ++ envValuesFunction ++ List(
      "",
      "_ccas() {",
      "  local top=\"" + top + "\"",
      "  local global=\"" + global + "\"",
      "  local envkeys=\"" + envKeys + "\"",
      "  local setkeys=\"" + settingKeys + "\"",
      "  local cur=\"${words[CURRENT]}\" prev=\"${words[CURRENT-1]}\"",
      "",
      "  local cmd=\"\" sub=\"\" i",
      "  for (( i = 2; i < CURRENT; i++ )); do",
      "    case \"${words[i]}\" in",
      "      -*) ;;",
      "      *) if [[ -z $cmd ]]; then cmd=\"${words[i]}\"; else sub=\"${words[i]}\"; break; fi ;;",
      "    esac",
      "  done",
      "",
      "  case \"$prev\" in",
      "    " + CompletionSpec.clubFlag + ") compadd -- ${(f)\"$(_ccas_cache clubs.txt)\"}; return ;;",
      "    " + CompletionSpec.fileFlag + ") _files; return ;;",
      "    " + valueGuard + ") return ;;",
      "  esac",
      "",
      "  local opts=\"\" pos=\"\"",
      "  case \"$cmd\" in",
      "    \"\") compadd -- ${=top} ${=global}; return ;;"
    ) ++ arms ++ List(
      "    *) return ;;",
      "  esac",
      "",
      "  if [[ $cur == -* ]]; then compadd -- ${=opts} --help; return; fi",
      "",
      "  local posn=0 j skip=0 w base=1",
      "  for (( j = 2; j < CURRENT; j++ )); do",
      "    w=\"${words[j]}\"",
      "    if (( skip )); then skip=0; continue; fi",
      "    case \"$w\" in",
      "      -*) case \"$w\" in " + valueGuard + ") skip=1 ;; esac ;;",
      "      *) (( posn++ )) ;;",
      "    esac",
      "  done",
      "  [[ " + groupBaseGuard + " ]] && base=2",
      "  local posIndex=$(( posn - base ))",
      "",
      "  case \"$pos\" in",
      "    slug)   (( posIndex == 0 )) && compadd -- ${(f)\"$(_ccas_cache clubs.txt)\"} ;;",
      "    jobid)  (( posIndex == 0 )) && compadd -- ${(f)\"$(_ccas_cache recent-jobs.txt)\"} ;;",
      s"    shell)  (( posIndex == 0 )) && compadd -- $shellWords ;;",
      "    envkey) (( posIndex == 0 )) && compadd -- ${=envkeys} ;;",
      "    envset) (( posIndex == 0 )) && compadd -- ${=envkeys}",
      "            (( posIndex == 1 )) && compadd -- ${=$(_ccas_env_values \"$prev\")} ;;",
      "    setkey) (( posIndex == 0 )) && compadd -- ${=setkeys} ;;",
      "    *) compadd -- ${=opts} --help ;;",
      "  esac",
      "}",
      "",
      "compdef _ccas ccas 2>/dev/null"
    )
    lines.mkString("\n") + "\n"
  }

  // --- fish ---

  private def fishLong(flag: String): String = flag.stripPrefix("--")

  private def fishCond(leaf: Leaf): String = leaf.path match {
    case g :: c :: Nil => "__fish_seen_subcommand_from " + g + "; and __fish_seen_subcommand_from " + c
    case name :: Nil   => "__fish_seen_subcommand_from " + name
    case _             => ""
  }

  private def fishFlagLines(leaf: Leaf): List[String] = {
    val cond = fishCond(leaf)
    // `--help` is on every command (zio-cli built-in); append it for parity with the bash/zsh scripts.
    (leaf.flags :+ "--help").distinct.map { f =>
      val rArg = if (leaf.valueFlags.contains(f)) " -r" else ""
      // `--club` takes a club slug as its value: offer the cached slugs as its argument candidates. `-F` offers files
      // to `--file`, overriding the script's `complete -c ccas -f`.
      val valueArg =
        if (f == CompletionSpec.clubFlag) { " -a '(__fish_ccas_cache clubs.txt)'" }
        else if (f == CompletionSpec.fileFlag) { " -F" }
        else { "" }
      "complete -c ccas -n '" + cond + "' -l " + fishLong(f) + rArg + valueArg
    }
  }

  // NOTE: fish offers a command's positional candidates (club slugs for `use-club`, job ids for `logs`, shells for
  // `completion`) without a positional-count guard — fish has no portable positional primitive. Harmless: they are
  // prefix-filtered. `config set` offers key names until a key is typed, then its values, even after a value.
  private def fishPosLines(leaf: Leaf): List[String] = {
    val cond = fishCond(leaf)
    leaf.positional match {
      case PositionalKind.Slug   => List(fishArgLine(cond, "(__fish_ccas_cache clubs.txt)"))
      case PositionalKind.JobId  => List(fishArgLine(cond, "(__fish_ccas_cache recent-jobs.txt)"))
      case PositionalKind.Shell  => List(fishArgLine(cond, shellWords))
      case PositionalKind.EnvKey => List(fishArgLine(cond, envKeys))
      case PositionalKind.EnvSetting =>
        fishArgLine(cond + "; and not __fish_seen_subcommand_from " + envKeys, envKeys) :: envValueGroups.map {
          case (values, keys) => fishArgLine(cond + "; and __fish_seen_subcommand_from " + keys.mkString(" "), values)
        }
      // Until a key is typed, so `settings set <key>` offers nothing for the value.
      case PositionalKind.SettingKey =>
        List(fishArgLine(cond + "; and not __fish_seen_subcommand_from " + settingKeys, settingKeys))
      case _ => Nil
    }
  }

  private def fishArgLine(when: String, offered: String): String =
    "complete -c ccas -n '" + when + "' -f -a '" + offered + "'"

  // The help is free text from `CliCommand`, so what fish's double quotes would read as syntax is escaped.
  private def fishDescription(path: List[String]): String =
    "\"" + CompletionSpec.summary(path).replace("\\", "\\\\").replace("\"", "\\\"").replace("$", "\\$") + "\""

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
    val topSubs = CompletionSpec.topLevel.map { name =>
      "complete -c ccas -n '__fish_use_subcommand' -a '" + name + "' -d " + fishDescription(List(name))
    }
    // Group children (e.g. blacklist add/list/remove), shown once the group is seen but no child is.
    val groupChildren = CompletionSpec.groups.flatMap { g =>
      val notAny = "; and not __fish_seen_subcommand_from " + g.children.mkString(" ")
      CompletionSpec.leavesOf(g.name).map { l =>
        "complete -c ccas -n '__fish_seen_subcommand_from " + g.name + notAny + "' -a '" + l.name +
          "' -d " + fishDescription(l.path)
      }
    }
    val flagLines = CompletionSpec.leaves.flatMap(fishFlagLines) ++
      List("complete -c ccas -n '__fish_use_subcommand' -l version")
    val posLines = CompletionSpec.leaves.flatMap(fishPosLines)
    (header ++ List("") ++ topSubs ++ List("") ++ groupChildren ++ List("") ++ flagLines ++ List("") ++ posLines)
      .mkString("\n") + "\n"
  }
}
