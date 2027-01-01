package ccas.cli

import java.io.IOException
import java.nio.file.{Files, Path, Paths}

import zio.ZIO
import zio.cli.Options
import zio.test.{assertCompletes, assertTrue, Spec, TestAspect, TestResult, ZIOSpecDefault}

import ccas.analysis.tables.AppSetting
import ccas.cli.CompletionSpec.{Entry, Group, Leaf, Offer}
import ccas.server.config.ServerEnvKeys
import ccas.server.jobs.JobKind
import ccas.utils.ShellWord

/** Guards the generated shell completions ([[CompletionEmitter]]):
  *   1. the committed `completions/ccas.bash` equals the bash emitter output (regenerate it as `.claude/rules/cli.md`
  *      says), and README's `Commands:` line lists the commands completion offers;
  *   2. every emitted script is valid for its shell;
  *   3. what bash and zsh offer, run for real on typed lines: every command and option, and no word `ccas` refuses;
  *   4. [[CompletionSpec]] says what completes every value in the [[CliCommand]] tree;
  *   5. each script reads the completion cache from where the CLI writes it.
  *
  * A check that needs a shell which isn't installed is skipped. Paths are relative to the repo root (sbt's test cwd).
  */
object TestCcasCompletion extends ZIOSpecDefault {

  private val BashScriptPath = "completions/ccas.bash"

  private val ReadmePath = "README.md"

  /** README's `Commands:` line as [[CompletionSpec]] gives it: each top-level command in tree order, a group followed
    * by its subcommands.
    */
  private val commandsLine: String = {
    val commands = CompletionSpec.entries.map {
      case leaf: Leaf   => leaf.name
      case group: Group => s"${group.name} {${group.leaves.map(_.name).mkString("|")}}"
    }
    commands.map(command => s"`$command`").mkString("Commands: ", ", ", ".")
  }

  private val command = CliCommand.command(CliCommand.DefaultServer)

  /** Every command, `ccas` itself first, read from the tree rather than from [[CompletionSpec]]. */
  private val tree: List[CommandTree.Node] = CommandTree.of(command).flatMap(_.all)

  private val runnable: List[CommandTree.Node] = CommandTree.of(command).flatMap(_.leaves)

  private val help = command.helpDoc.toPlaintext(1000, color = false)

  private final case class NoShell(cause: IOException) extends Exception(cause)

  /** Starts a shell, failing with [[NoShell]] if it isn't on PATH. */
  private def spawn(builder: ProcessBuilder): ZIO[Any, Throwable, Process] =
    ZIO.attemptBlocking(builder.start()).mapError {
      case e: IOException => NoShell(e)
      case e              => e
    }

  // A check that spawns a shell passes when that shell isn't on PATH.
  private def unlessNoShell(check: ZIO[Any, Throwable, TestResult]): ZIO[Any, Throwable, TestResult] =
    check.catchSome { case _: NoShell => ZIO.succeed(assertCompletes) }

  // Run `<shell> -n <file>` on the emitted script (parse-only, no execution).
  private def syntaxCheck(shell: String, script: String): ZIO[Any, Throwable, TestResult] =
    unlessNoShell {
      for {
        tmp    <- ZIO.attempt(Files.createTempFile("ccas-completion-", s".$shell"))
        _      <- ZIO.attempt(Files.writeString(tmp, script))
        proc   <- spawn(new ProcessBuilder(shell, "-n", tmp.toString).redirectErrorStream(true))
        output <- ZIO.attempt(new String(proc.getInputStream.readAllBytes()))
        code   <- ZIO.attemptBlocking(proc.waitFor())
        _      <- ZIO.attempt(Files.deleteIfExists(tmp))
      } yield assertTrue(code == 0, output.isEmpty)
    }

  /** A shell that can be asked what its emitted script offers. `driver` defines `offer LINE WORD...`, which completes
    * the last word as a `<TAB>` there would, and prints what is offered, a line each. `wordsOf` is how the shell splits
    * a typed word before a completion sees it, and `quoted` how the script offers a name with spaces or shell syntax.
    */
  private final case class Completer(
    name: String,
    argv: List[String],
    script: String,
    driver: String,
    wordsOf: String => List[String],
    quoted: String => String
  )

  // Without rc files bash-completion isn't loaded, so the script reads `COMP_WORDS` itself.
  private val Bash = Completer(
    name = "bash",
    argv = List("bash", "--noprofile", "--norc"),
    script = CompletionEmitter.bash,
    driver =
      """offer() {
        |  # A | marks the cursor, if it isn't at the end.
        |  local before="${1%%|*}"; COMP_LINE="${1/|/}"; COMP_POINT=${#before}
        |  shift; COMP_WORDS=("${@/|/}"); COMP_CWORD=$(( $# - 1 )); COMPREPLY=()
        |  # The part of the last word that readline replaces, as bash 3.2 and 5.3 both pass it. `breaks` stands for
        |  # what the operator has left of : and = in COMP_WORDBREAKS.
        |  local fn options="$-" replaced="${@: -1}"; replaced="${replaced%%|*}"
        |  case "$replaced" in
        |    [\"\']*) replaced="${replaced:1}" ;;
        |    *=[\"\']*) replaced="${replaced#*=?}" ;;
        |    *) replaced="${replaced##*[${breaks-:=}]}"; [[ $replaced != *@* ]] || replaced="@${replaced##*@}" ;;
        |  esac
        |  # Without a completion, the call would run the operator's own ccas.
        |  fn=$(complete -p ccas) || exit; fn=${fn##*-F }; ${fn%% *} ccas "$replaced"
        |  [[ $- == "$options" ]] || echo "shell options changed from $options to $-"
        |  (( ${#COMPREPLY[@]} )) && printf '%s\n' "${COMPREPLY[@]}"
        |}""".stripMargin,
    wordsOf = List(_),
    quoted = _.replaceAll("[^\\w=:-]", "\\\\$0")
  )

  // Without bash-completion, bash 4+ hands a completion `--club=x` as three words. bash 3.2 does not split it.
  private val SplittingBash = Bash.copy(
    name = "bash 4+",
    wordsOf = word =>
      if (word.isEmpty) { List(word) }
      else { "[:=@]+|[^:=@]+".r.findAllIn(word).toList }
  )

  // Stands in for what works only inside a real completion. The real `compadd` matches the prefix too, which is the whole
  // word again once zsh undoes a `compset`, as it does when the function calling it ends, unless `restore` is emptied.
  private val Zsh = Completer(
    name = "zsh",
    argv = List("zsh", "-f"),
    script = CompletionEmitter.zsh,
    driver = """typeset -A compstate
               |compset() { split=1 }
               |undone() { [[ -n $split && -n $compstate[restore] ]] }
               |compadd() { shift; undone || offered+=(${(M)@:#${cur}*}) }
               |_files() { undone || offered+=("<files>") }
               |offer() {
               |  shift; words=("$@"); CURRENT=$#; offered=(); split=""; compstate[restore]=auto; _ccas
               |  (( $#offered )) && print -rl -- $offered
               |}""".stripMargin,
    wordsOf = List(_),
    // The real `compadd` quotes what it inserts.
    quoted = identity
  )

  // No club has such a name, but criteria may.
  private val OddName = "$(echo two) words"

  private val CachedClubs = List("team-alpha", "-dash-club", "two words", OddName)

  private val CachedCriteria = List("1500-1900", "-dashed", "weekend long", "a=b", "c\\d:e", OddName)

  private val CachedJobs = List("job-2", "job-1")

  private val EndOfOffers = "<end>"

  /** What `completer` offers for each of `lines`, once `prelude` has run: a stand-in for what the shell would have at a
    * real `<TAB>`. A line's last word is the one under the cursor. stderr joins the offers, so a script that fails to
    * load can't pass for one that offers nothing.
    */
  private def offersAfter(completer: Completer, prelude: String)(
    lines: List[List[String]]
  ): ZIO[Any, Throwable, List[List[String]]] =
    TempWiring.withTempDir { root =>
      val asked = lines.map { words =>
        val asGiven = (words.mkString(" ") :: words.flatMap(completer.wordsOf)).map(ShellWord.quote)
        s"offer ${asGiven.mkString(" ")}; echo '$EndOfOffers'"
      }
      val driver = (List(prelude, "source \"$1\"", completer.driver) ++ asked).mkString("\n")
      val cache  = root.resolve("cache/ccas")
      for {
        _ <- CompletionCache.writeNames(cache.resolve(CompletionCache.ClubsFile), CachedClubs)
        _ <- CompletionCache.writeNames(cache.resolve(CompletionCache.CriteriaFile), CachedCriteria)
        // The last one added is listed first.
        _ <- ZIO.foreachDiscard(CachedJobs.reverse)(
          CompletionCache.appendJob(cache.resolve(CompletionCache.RecentJobsFile), _)
        )
        files <- ZIO.attemptBlocking {
          List(
            Files.writeString(root.resolve("driver"), driver),
            Files.writeString(root.resolve("script"), completer.script)
          )
        }
        builder = new ProcessBuilder((completer.argv ++ files.map(_.toString))*).redirectErrorStream(true)
        _      <- ZIO.attempt(builder.environment().put("XDG_CACHE_HOME", root.resolve("cache").toString))
        proc   <- spawn(builder)
        output <- ZIO.attemptBlocking(new String(proc.getInputStream.readAllBytes()))
        _      <- ZIO.attemptBlocking(proc.waitFor())
      } yield output.split(s"$EndOfOffers\n", -1).toList.init.map(_.linesIterator.toList)
    }

  /** The words of a line given as typed: one that ends in a space completes a new, empty word. */
  private def words(line: String): List[String] = line.split(" ", -1).toList

  /** As [[offersAfter]], less the space that the script itself ends each word with in bash 3.2, which has no `compopt`. */
  private def wordsOffered(completer: Completer, prelude: String)(
    lines: List[List[String]]
  ): ZIO[Any, Throwable, List[List[String]]] =
    offersAfter(completer, prelude)(lines).map(_.map(_.map(_.stripSuffix(" "))))

  /** That each line is offered exactly what is beside it, once `prelude` has run. */
  private def offersExactlyAfter(completer: Completer, prelude: String)(
    expected: (String, List[String])*
  ): ZIO[Any, Throwable, TestResult] =
    unlessNoShell {
      wordsOffered(completer, prelude)(expected.toList.map((line, _) => words(line))).map { offered =>
        val wrong = expected.toList.zip(offered).collect {
          case ((line, wanted), got) if got != wanted => s"'$line' offered $got, not $wanted"
        }
        assertTrue(offered.size == expected.size, wrong.isEmpty)
      }
    }

  private def offersExactly(completer: Completer)(expected: (String, List[String])*): ZIO[Any, Throwable, TestResult] =
    offersExactlyAfter(completer, prelude = "")(expected*)

  // bash 3.2 lacks it, and says so.
  private val WithoutCompopt = "enable -n compopt 2>/dev/null"

  /** What bash offers after `--file` for `typed` in a directory holding `names` (a directory where one ends in `/`),
    * checked by `check` against that directory. `compopt` works only inside a real completion, so bash 4+'s is stood in
    * for where `readlineQuotes`, and disabled elsewhere to stand for bash 3.2, which lacks it.
    */
  private def filesOffered(names: List[String], typed: String, readlineQuotes: Boolean)(
    check: (Path, List[String]) => TestResult
  ): ZIO[Any, Throwable, TestResult] =
    TempWiring.withTempDir { root =>
      val prelude = if (readlineQuotes) { "compopt() { [[ $2 == filenames ]] || echo \"compopt $2\"; }" }
      else { WithoutCompopt }
      for {
        _ <- ZIO.attemptBlocking {
          names.foreach { name =>
            if (name.endsWith("/")) { Files.createDirectory(root.resolve(name)) }
            else { Files.writeString(root.resolve(name), "{}") }
          }
        }
        result <- unlessNoShell {
          offersAfter(Bash, prelude)(List(List("ccas", "recruitment-criteria", "set", "--file", s"$root/$typed")))
            .map(offered => check(root, offered.flatten))
        }
      } yield result
    }

  /** A shell, its emitted script, and the command line that sources a script and reads `clubs.txt` through its helper. */
  private final case class CacheReader(shell: String, script: String, argv: Path => List[String])

  private val PosixRead = "source \"$1\"; _ccas_cache clubs.txt"

  private val CacheReaders = List(
    CacheReader(
      shell = "bash",
      script = CompletionEmitter.bash,
      argv = s => Bash.argv ++ List("-c", PosixRead, "bash", s.toString)
    ),
    CacheReader(
      shell = "zsh",
      script = CompletionEmitter.zsh,
      argv = s => Zsh.argv ++ List("-c", PosixRead, "zsh", s.toString)
    ),
    CacheReader(
      shell = "fish",
      script = CompletionEmitter.fish,
      argv = s => List("fish", "--no-config", "-c", "source $argv[1]; __fish_ccas_cache clubs.txt", s.toString)
    )
  )

  /** That `reader`'s helper prints `expected` with `XDG_CACHE_HOME` as `xdgCacheHome` gives it, launched from a directory
    * where `$HOME/.cache`, an absolute `xdg` and a relative `relative` each hold a club list naming itself, so the output
    * says which was read: an unguarded helper would find `relative` from here.
    */
  private def readsClubs(
    reader: CacheReader,
    xdgCacheHome: Path => String,
    expected: String
  ): ZIO[Any, Throwable, TestResult] =
    TempWiring.withTempDir { root =>
      for {
        script <- ZIO.attemptBlocking {
          List(".home/.cache" -> "home", "xdg" -> "xdg", "relative" -> "relative").foreach { case (base, name) =>
            val file = root.resolve(base).resolve("ccas/clubs.txt")
            Files.createDirectories(file.getParent)
            Files.writeString(file, name + "\n")
          }
          Files.writeString(root.resolve("completion-script"), reader.script)
        }
        result <- unlessNoShell {
          for {
            builder <- ZIO.attempt {
              val builder = new ProcessBuilder(reader.argv(script)*)
                .directory(root.toFile)
                .redirectError(ProcessBuilder.Redirect.DISCARD)
              builder.environment().put("HOME", root.resolve(".home").toString)
              builder.environment().put("XDG_CACHE_HOME", xdgCacheHome(root))
              builder
            }
            proc   <- spawn(builder)
            output <- ZIO.attemptBlocking(new String(proc.getInputStream.readAllBytes()))
            _      <- ZIO.attemptBlocking(proc.waitFor())
          } yield assertTrue(output.trim == expected)
        }
      } yield result
    }

  private val cacheLocationTests = CacheReaders.flatMap { reader =>
    List(
      test(s"${reader.shell} reads the completion cache under an absolute XDG_CACHE_HOME") {
        readsClubs(reader = reader, xdgCacheHome = _.resolve("xdg").toString, expected = "xdg")
      },
      test(s"${reader.shell} ignores a relative XDG_CACHE_HOME and reads under $$HOME/.cache, where the CLI writes it") {
        readsClubs(reader = reader, xdgCacheHome = _ => "relative", expected = "home")
      }
    )
  }

  /** The words before a new one after which completion is asked what may come next, for the command at `node`: none, an
    * argument, a `--`, and each of its options by each of its names, with a value if it needs one, or with a `--` or
    * another of its options where the value should be.
    */
  private def contexts(node: CommandTree.Node): List[List[String]] = {
    val options = for {
      option <- node.options
      name   <- option.names
      others = node.options.filterNot(_ == option).take(1).flatMap(_.names)
      unvalued =
        if (option.primType.isBool) { Nil }
        else { ("--" :: others ++ others.map(_ + "=1")).map(List(name, _)) }
      typed <- withValue(option, name) :: unvalued
    } yield typed
    (List(Nil, List("x"), List("--")) ++ options).map(node.path ++ _)
  }

  private def withValue(option: Options.Single[?], name: String): List[String] =
    name :: Option.when(!option.primType.isBool)("1").toList

  /** `line` with `word` after it, as it would be typed on: with a value if `word` is an option that needs one. */
  private def typedOn(node: CommandTree.Node, line: List[String], word: String): List[String] =
    line ++ node.options.find(_.names.contains(word)).fold(List(word))(withValue(_, word))

  /** Each option that something completes, after the command that takes it, as `ccas membership --club`. */
  private val completedOptions: List[String] = for {
    leaf <- CompletionSpec.leaves
    flag <- leaf.flags
    if flag.valueOption.exists(_ != Offer.FreeForm)
  } yield s"ccas ${leaf.path.mkString(" ")} ${flag.name}"

  private def offerTests(completer: Completer): List[Spec[Any, Throwable]] = List(
    test(s"${completer.name} offers no word that ccas refuses, after any command, any of its options or an argument") {
      val lines = for {
        node   <- runnable
        line   <- contexts(node)
        cursor <- List("", "-")
      } yield (node, line, cursor)
      unlessNoShell {
        for {
          offered <- wordsOffered(completer, prelude = "")(lines.map((_, line, cursor) => line :+ cursor))
          typed = lines.zip(offered).flatMap { case ((node, line, _), words) => words.map(typedOn(node, line, _)) }
          refused <- ZIO.filterNot(typed)(line => CommandLine.check(command, line.tail).isSuccess)
        } yield assertTrue(offered.size == lines.size, typed.size > runnable.size, refused.map(_.mkString(" ")).isEmpty)
      }
    },
    test(s"${completer.name} offers every command, every subcommand and every option at its place in the tree") {
      val expected = tree.map { node =>
        val builtIns = if (node.path.sizeIs == 1) { CompletionSpec.globalFlags }
        else { List("--help") }
        // Only an option starts with a dash, so asking after one passes over what completes an argument.
        val (cursor, own) = if (node.children.isEmpty) { ("-", node.options.flatMap(_.uid)) }
        else { ("", node.children.map(_.path.last)) }
        (node.path :+ cursor).mkString(" ") -> (own ++ builtIns)
      }
      offersExactly(completer)(expected*)
    },
    test(s"after an argument ${completer.name} offers only --help, and only once a dash is typed") {
      offersExactly(completer)(
        "ccas blacklist add alice "              -> Nil,
        "ccas blacklist add alice -"             -> List("--help"),
        "ccas blacklist add alice bob "          -> Nil,
        "ccas use-club team-alpha "              -> Nil,
        "ccas use-club team-alpha -"             -> List("--help"),
        "ccas recruitment-criteria show weekly " -> Nil,
        "ccas membership stray "                 -> Nil
      )
    },
    test(s"${completer.name} offers a club whose name starts with a dash after --club or a --, and not before") {
      val every = CachedClubs.map(completer.quoted)
      offersExactly(completer)(
        "ccas use-club "                -> every.filterNot(_.startsWith("-")),
        "ccas use-club -"               -> List("--clear", "--help"),
        "ccas use-club -- "             -> every,
        "ccas use-club -- -"            -> List("-dash-club"),
        "ccas use-club -- -dash-club -" -> Nil,
        "ccas membership --club "       -> every
      )
    },
    test(s"${completer.name} offers a cached name as one word, and runs nothing in it") {
      offersExactly(completer)(
        "ccas use-club tw" -> List(completer.quoted("two words")),
        "ccas use-club $"  -> List(completer.quoted(OddName)),
        "ccas use-club wo" -> Nil
      )
    },
    test(s"${completer.name} does not offer an option again once it is given, by either of its names") {
      offersExactly(completer)(
        "ccas membership --club team-alpha --c"   -> List("--club-id"),
        "ccas membership --club=team-alpha --c"   -> List("--club-id"),
        "ccas server up --detach -"               -> List("--ready-timeout-seconds", "--help"),
        "ccas server up -d -"                     -> List("--ready-timeout-seconds", "--help"),
        "ccas jobs --server http://x --limit 5 -" -> List("--help")
      )
    },
    test(s"${completer.name} takes no switch's true or false, and no option's value, for an argument") {
      offersExactly(completer)(
        "ccas server up --detach true "    -> List("--ready-timeout-seconds", "--help"),
        "ccas blacklist remove --club x "  -> List("--server", "--club-id", "--help"),
        "ccas blacklist remove --club -x " -> List("--server", "--club-id", "--help"),
        // The value of --club, not a switch's.
        "ccas blacklist remove --club true alice " -> Nil
      )
    },
    test(s"${completer.name} reads a word typed in quotes as ccas will") {
      offersExactly(completer)(
        "ccas jobs \"--limit\" 5 --s"           -> List("--server"),
        "ccas 'jobs' --server 'x' --l"          -> List("--limit"),
        "ccas config set \"SERVER_PORT\" "      -> Nil,
        "ccas config set 'DB_TCP_KEEP_ALIVE' t" -> List("true")
      )
    },
    test(s"${completer.name} counts a dashed argument of a command that has no options, which takes it as typed") {
      offersExactly(completer)(
        "ccas config set DB_TCP_KEEP_ALIVE -5 t" -> Nil,
        "ccas config get -x DATABASE_U"          -> Nil,
        "ccas config get -- DATABASE_U"          -> List("DATABASE_URL")
      )
    },
    test(
      s"${completer.name} offers the criteria names after --criteria, and for the name recruitment-criteria show and set take"
    ) {
      val every = CachedCriteria.map(completer.quoted)
      offersExactly(completer)(
        "ccas recruit --criteria "                -> every,
        "ccas recruit --criteria we"              -> List(completer.quoted("weekend long")),
        "ccas recruitment-criteria show "         -> every.filterNot(_.startsWith("-")),
        "ccas recruitment-criteria set --club x " -> every.filterNot(_.startsWith("-")),
        "ccas recruitment-criteria set -- -"      -> List("-dashed")
      )
    },
    test(s"${completer.name} offers the job kinds after --kind and the misfire policies after --misfire") {
      offersExactly(completer)(
        "ccas schedule add --kind "    -> JobKind.values.map(_.toString).toList,
        "ccas schedule add --misfire " -> List("skip", "catch_up")
      )
    },
    test(s"${completer.name} offers a value joined to its option by = as it does after a space") {
      unlessNoShell {
        for {
          spaced <- wordsOffered(completer, prelude = "")(completedOptions.map(option => words(s"$option ")))
          joined <- wordsOffered(completer, prelude = "")(completedOptions.map(option => words(s"$option=")))
        } yield assertTrue(
          completedOptions.contains("ccas recruitment-criteria set --file"),
          spaced.forall(_.nonEmpty),
          joined == spaced
        )
      }
    },
    test(s"${completer.name} offers the same whatever characters IFS holds") {
      offersExactlyAfter(completer, prelude = "IFS=$'\\n'")(
        "ccas membership --club te"   -> List("team-alpha"),
        "ccas membership --club=te"   -> List("team-alpha"),
        "ccas schedule add --kind=Me" -> List("Membership"),
        "ccas membership --cl"        -> List("--club", "--club-id")
      )
    },
    test(s"${completer.name} offers only the joined values that start as typed") {
      offersExactly(completer)(
        "ccas membership --club=te"           -> List("team-alpha"),
        "ccas membership --club=tw"           -> List(completer.quoted("two words")),
        "ccas membership --club=-"            -> List("-dash-club"),
        "ccas membership --club=zz"           -> Nil,
        "ccas schedule add --club x --kind=M" -> List("Membership", "MatchRef")
      )
    },
    test(
      s"${completer.name} offers no value for an option already given, after an argument, or not the command's own"
    ) {
      offersExactly(completer)(
        "ccas membership --club x --club te"  -> Nil,
        "ccas membership --club=x --club te"  -> Nil,
        "ccas blacklist remove bob --club te" -> Nil,
        "ccas jobs --club te"                 -> Nil,
        "ccas membership --club x --club=te"  -> Nil,
        "ccas membership --club=x --club=te"  -> Nil,
        "ccas membership --since --club=te"   -> Nil,
        "ccas blacklist remove bob --club=te" -> Nil,
        "ccas use-club -- --club=te"          -> Nil,
        "ccas jobs --club=te"                 -> Nil,
        "ccas --club=te"                      -> Nil,
        // The shell expands no ~ there.
        "ccas recruitment-criteria set --file=~/"   -> Nil,
        "ccas recruitment-criteria set --file=\"~/" -> Nil,
        "ccas recruitment-criteria set --file='~/"  -> Nil,
        // Nothing completes it.
        "ccas membership --since=" -> Nil,
        // Typed as an argument, of a command that has no options.
        "ccas config set --club=te" -> Nil
      )
    },
    test(s"${completer.name} offers the recent job ids after 'logs' and 'cancel'") {
      offersExactly(completer)(
        "ccas logs "                 -> CachedJobs,
        "ccas logs --no-progress jo" -> CachedJobs,
        "ccas cancel job-1"          -> List("job-1"),
        "ccas cancel job-1 "         -> Nil
      )
    },
    test(
      s"${completer.name} offers the server settings after 'config set', then the values of a key that has a fixed set"
    ) {
      offersExactly(completer)(
        "ccas config set "                            -> ServerEnvKeys.all.map(_.name),
        "ccas config set CCAS_BODY_STORE_BACKEND "    -> List("fs", "s3"),
        "ccas config set SCHEDULER_HISTORY_ENABLED "  -> List("true", "false"),
        "ccas config set SCHEDULER_HISTORY_ENABLED t" -> List("true"),
        "ccas config set SERVER_PORT "                -> Nil,
        "ccas config get SERVER_P"                    -> List("SERVER_PORT"),
        "ccas config unset SERVER_P"                  -> List("SERVER_PORT")
      )
    },
    test(
      s"${completer.name} offers the setting keys after 'settings set' and 'settings unset', and nothing for the value"
    ) {
      offersExactly(completer)(
        "ccas settings set "                      -> AppSetting.Key.names,
        "ccas settings set --server http://x job" -> List("job_log_retention_days"),
        "ccas settings unset "                    -> AppSetting.Key.names,
        "ccas settings set cache_retention_days " -> Nil
      )
    },
    test(s"${completer.name} offers the shells after 'completion', and nothing for a value only the operator knows") {
      offersExactly(completer)(
        "ccas completion "          -> CompletionShell.values.map(_.name).toList,
        "ccas membership --since "  -> Nil,
        "ccas membership --since -" -> Nil,
        // Refused, whatever follows.
        "ccas membership --since --until " -> Nil,
        "ccas --server http://x mem"       -> Nil,
        "ccas config --show-secrets l"     -> Nil,
        "ccas nonsense "                   -> Nil
      )
    }
  )

  override def spec: Spec[Any, Any] = suite("TestCcasCompletion")(
    test(s"$BashScriptPath equals the bash emitter output") {
      val committed = Files.readString(Paths.get(BashScriptPath))
      // On failure: regenerate it as `.claude/rules/cli.md` says.
      assertTrue(committed == CompletionEmitter.bash)
    },
    test(s"$ReadmePath's command list is the commands completion offers, in order") {
      val readmeLine = Files.readString(Paths.get(ReadmePath)).linesIterator.find(_.startsWith("Commands: "))
      // On failure: put the expected line in README.
      assertTrue(readmeLine == Some(commandsLine))
    },
    // These three checks spawn `<shell> -n` subprocesses. They previously carried `@@ TestAspect.flaky` to absorb
    // transient fork failures under parallel-suite memory pressure; that band-aid is gone now that suites run
    // one-at-a-time (`Test / parallelExecution := false`, see build.sbt) — on an unloaded machine the fork is
    // reliable. The suite is `@@ sequential` (below) so the spawns don't overlap each other either. A genuine syntax
    // error still surfaces as a non-zero exit (no retry masks it); a missing shell is skipped inside `syntaxCheck`.
    test("emitted bash is syntactically valid") {
      syntaxCheck("bash", CompletionEmitter.bash)
    },
    test("emitted zsh is syntactically valid (skipped if zsh absent)") {
      syntaxCheck("zsh", CompletionEmitter.zsh)
    },
    test("emitted fish is syntactically valid (skipped if fish absent)") {
      syntaxCheck("fish", CompletionEmitter.fish)
    },
    suite("the completion cache")(cacheLocationTests*),
    suite("what bash offers")(offerTests(Bash)*),
    suite("what zsh offers")(offerTests(Zsh)*),
    // As at a real <TAB> in bash 5.3 without bash-completion, where the URL below is five words.
    test("bash 4+ splits a URL or an option joined to its value, and neither is taken for an argument") {
      offersExactly(SplittingBash)(
        "ccas logs --server http://h:8080 "                      -> CachedJobs,
        "ccas jobs --server http://h:8080 "                      -> List("--limit", "--help"),
        "ccas membership --club=team-alpha --c"                  -> List("--club-id"),
        "ccas blacklist remove --club=x --server=http://h:8080 " -> List("--club-id", "--help"),
        "ccas blacklist add --reason a@b " -> List("--server", "--months", "--club", "--club-id", "--help"),
        "ccas blacklist remove alice@x "   -> Nil
      )
    },
    test("bash offers a joined value whether or not readline splits the word at =") {
      def offered(breaks: String, option: String) =
        offersExactlyAfter(Bash, prelude = s"breaks='$breaks'")(
          "ccas membership --club=te" -> List(s"${option}team-alpha"),
          "ccas membership --club=tw" -> List(s"${option}two\\ words"),
          "ccas membership --club="   -> CachedClubs.map(name => option + Bash.quoted(name))
        )
      for {
        split <- offered(breaks = ":=", option = "")
        whole <- offered(breaks = ":", option = "--club=")
        escaped <- unlessNoShell {
          offersAfter(Bash, prelude = WithoutCompopt)(List(List("ccas", "membership", "--club=two\\ w")))
            .map(offered => assertTrue(offered == List(List("two\\ words "))))
        }
      } yield split && whole && escaped
    },
    // zsh sees to the next five itself.
    test("bash completes a name typed after a quote, or with a backslash in it") {
      offersExactly(Bash)(
        "ccas use-club \"te"                    -> List("team-alpha"),
        "ccas use-club 'te"                     -> List("team-alpha"),
        "ccas use-club te\\am"                  -> List("team-alpha"),
        "ccas use-club \"tw"                    -> List("two words"),
        "ccas recruit --criteria=\"we"          -> List("weekend long"),
        "ccas recruit --criteria=\"a="          -> List("a=b"),
        "ccas recruit --criteria=a="            -> List("b"),
        "ccas recruit --criteria c\\\\d:"       -> List("e"),
        "ccas recruit --criteria=c\\\\d:"       -> List("e"),
        "ccas membership \"--cl"                -> List("--club", "--club-id"),
        "ccas recruitment-criteria show \"--js" -> List("--json")
      )
    },
    test("after an opening quote, bash offers no name that adds what the shell would read there") {
      offersExactly(Bash)(
        "ccas use-club \""  -> List("team-alpha", "two words"),
        "ccas use-club \"$" -> Nil,
        // Typed already, as in a path that starts with "$HOME.
        "ccas use-club \"$(ec"      -> List(OddName),
        "ccas use-club '$"          -> List(OddName),
        "ccas membership --club=\"" -> List("team-alpha", "-dash-club", "two words")
      )
    },
    test("bash completes the word under the cursor by what is before the cursor") {
      offersExactly(Bash)(
        "ccas use-club te|x"         -> List("team-alpha"),
        "ccas use-club te|team-alph" -> List("team-alpha"),
        "ccas serv|er"               -> List("server")
      )
    },
    test("bash takes no redirection, nor the file it names, for an argument, and offers nothing for that file") {
      offersExactly(Bash)(
        "ccas jobs >out --li"         -> List("--limit"),
        "ccas jobs 2>/dev/null --li"  -> List("--limit"),
        "ccas jobs > out --li"        -> List("--limit"),
        "ccas logs < in >> out "      -> CachedJobs,
        "ccas use-club > te"          -> Nil,
        "ccas jobs {fd}>out --li"     -> List("--limit"),
        "ccas jobs --server \">x\" -" -> List("--limit", "--help"),
        // This is a value.
        "ccas recruitment-criteria set --file <(echo) --se" -> List("--server")
      )
    },
    test("bash completes under set -u, and leaves it set") {
      offersExactlyAfter(Bash, prelude = "set -u")(
        "ccas serv"                 -> List("server"),
        "ccas membership --club te" -> List("team-alpha"),
        "ccas config set SERVER_P"  -> List("SERVER_PORT"),
        "ccas jobs --li"            -> List("--limit")
      )
    },
    test("in a word with a : = or @, bash offers a path from where readline replaces it") {
      val names = List("k=v.json", "a@b.json", "c:d.json", "x y@z.json")
      ZIO.foreach(
        List("k=v" -> "v.json", "k=" -> "v.json", "a@b" -> "@b.json", "c:d" -> "d.json", "x\\ y@" -> "@z.json")
      ) { (typed, expected) =>
        for {
          bash4 <- filesOffered(names, typed, readlineQuotes = true)((_, got) => assertTrue(got == List(expected)))
          bash32 <- filesOffered(names, typed, readlineQuotes = false) { (_, got) =>
            assertTrue(got == List(s"$expected "))
          }
        } yield bash4 && bash32
      }.map(_.reduce(_ && _))
    },
    test(
      "in a word with a : = or @, where readline can't tell a directory (bash 4+), the script adds its / and no space"
    ) {
      filesOffered(List("a@dir/"), typed = "a@", readlineQuotes = true) { (_, offered) =>
        assertTrue(offered == List("compopt nospace", "@dir/"))
      }
    },
    test("where readline can't mark directories (bash 3.2), one under ~ is still offered with its /") {
      // The script's own directory holds `cache`.
      unlessNoShell {
        offersAfter(Bash, prelude = s"$WithoutCompopt\nHOME=\"$${1%/*}\"")(
          List(words("ccas recruitment-criteria set --file ~/cac"))
        )
          // bash 3.2 quotes no ~, but the bash 5 that may stand in for it does.
          .map(offered => assertTrue(offered.map(_.map(_.stripPrefix("\\"))) == List(List("~/cache/"))))
      }
    },
    test("where readline can't end a word with a space (bash 3.2), none is put inside an open quote") {
      unlessNoShell {
        offersAfter(Bash, prelude = WithoutCompopt)(
          List("ccas logs \"job-1", "ccas logs job-1", "ccas membership --club=\"te").map(words)
        ).map(offered => assertTrue(offered == List(List("job-1"), List("job-1 "), List("team-alpha"))))
      }
    },
    test("bash offers file paths after 'recruitment-criteria set --file'") {
      filesOffered(List("criteria.json", "other.txt"), typed = "cr", readlineQuotes = true) { (root, offered) =>
        assertTrue(offered == List(s"$root/criteria.json"))
      }
    },
    test("where readline quotes names (bash 4+), a path with a space or a glob character is offered as it is") {
      val names = List("my criteria.json", "crit[1].json", "crit1.json")
      filesOffered(names, typed = "", readlineQuotes = true) { (root, offered) =>
        assertTrue(offered.sorted == names.map(name => s"$root/$name").sorted)
      }
    },
    test("where bash-completion is loaded, its _filedir offers the paths, from where readline replaces the word") {
      offersExactlyAfter(Bash, prelude = "_filedir() { COMPREPLY=(\"$cur from _filedir\"); }")(
        "ccas recruitment-criteria set --file my"  -> List("my from _filedir"),
        "ccas recruitment-criteria set --file k=v" -> List("v from _filedir"),
        "ccas recruitment-criteria set --file=my"  -> List("my from _filedir"),
        "ccas recruitment-criteria set --file=k=v" -> List("v from _filedir")
      )
    },
    test("bash offers no path that would run a command after an opening double quote, and escapes one joined by =") {
      // Made in the script's own directory.
      val prelude = "compopt() { :; }\nbreaks=:\ncd \"${1%/*}\"; : > 'zz$(x).json'"
      val lines =
        List("--file \"zz", "--file=\"zz", "--file=zz").map(typed => words(s"ccas recruitment-criteria set $typed"))
      val escaped = List(Nil, Nil, List("--file=zz\\$\\(x\\).json"))
      unlessNoShell {
        for {
          own     <- offersAfter(Bash, prelude)(lines)
          filedir <- offersAfter(Bash, s"$prelude\n_filedir() { COMPREPLY=('zz$$(x).json'); }")(lines)
        } yield assertTrue(own == escaped, filedir == own)
      }
    },
    test("where readline replaces the option too, a path joined to it is offered after it, a directory with its /") {
      // The script's own directory holds `cache`.
      val prelude = "compopt() { [[ $2 == filenames ]] || echo \"compopt $2\"; }\nbreaks=:\ncd \"${1%/*}\""
      val line    = words("ccas recruitment-criteria set --file=cac")
      unlessNoShell {
        for {
          own     <- offersAfter(Bash, prelude)(List(line))
          filedir <- offersAfter(Bash, s"$prelude\n_filedir() { COMPREPLY=(cache); }")(List(line))
        } yield assertTrue(own == List(List("compopt nospace", "--file=cache/")), filedir == own)
      }
    },
    test(
      "after --file and an opening quote, readline can tell a directory (bash 4+), so the script leaves the / to it"
    ) {
      // The script's own directory holds `cache`.
      val prelude = "compopt() { [[ $2 == filenames ]] || echo \"compopt $2\"; }\ncd \"${1%/*}\""
      offersExactlyAfter(Bash, prelude)("ccas recruitment-criteria set --file=\"cac" -> List("cache"))
    },
    test("where readline quotes names (bash 4+), a path with an apostrophe is offered after an opening quote") {
      val filedir = "compopt() { :; }\n_filedir() { COMPREPLY=(\"it's.json\"); }"
      for {
        own <- filesOffered(List("it's.json"), typed = "it", readlineQuotes = true) { (root, got) =>
          assertTrue(got == List(s"$root/it's.json"))
        }
        loaded <- offersExactlyAfter(Bash, prelude = filedir)(
          "ccas recruitment-criteria set --file 'it" -> List("it's.json"),
          "ccas recruitment-criteria set --file='it" -> List("it's.json")
        )
      } yield own && loaded
    },
    test("where bash-completion is loaded, its words are used, unsplit at the characters a URL holds") {
      // As its own does: the characters after -n are kept in a word.
      val prelude =
        """_init_completion() {
          |  [[ $1 == -n && $2 == *:* && $2 == *=* ]] || echo "asked to split: $*"
          |  words=(ccas logs --server http://h:8080 ""); cword=4; cur=""
          |}""".stripMargin
      offersExactlyAfter(Bash, prelude)("ccas ignored" -> CachedJobs)
    },
    test("where readline can't quote names (bash 3.2), the script quotes them itself, a space closing the word") {
      filesOffered(List("my criteria.json"), typed = "my", readlineQuotes = false) { (root, offered) =>
        assertTrue(offered == List(s"$root/my\\ criteria.json "))
      }
    },
    test("a name typed with an escaped space completes again, whether readline quotes names or not") {
      for {
        bash4 <- filesOffered(List("my criteria.json"), typed = "my\\ cr", readlineQuotes = true) { (root, offered) =>
          assertTrue(offered == List(s"$root/my criteria.json"))
        }
        bash32 <- filesOffered(List("my criteria.json"), typed = "my\\ cr", readlineQuotes = false) { (root, offered) =>
          assertTrue(offered == List(s"$root/my\\ criteria.json "))
        }
      } yield bash4 && bash32
    },
    test("where readline can't mark directories (bash 3.2), a directory is offered with its / and no space") {
      filesOffered(List("sub dir/", "subtitle.json"), typed = "sub", readlineQuotes = false) { (root, offered) =>
        assertTrue(offered.sorted == List(s"$root/sub\\ dir/", s"$root/subtitle.json ").sorted)
      }
    },
    test("zsh and fish offer files after --file") {
      offersExactly(Zsh)("ccas recruitment-criteria set --file " -> List("<files>"))
        .map(_ && assertTrue(CompletionEmitter.fish.linesIterator.exists(_.endsWith("-l file -r -F"))))
    },
    test("fish is given -d as the short name of --detach") {
      val lines = CompletionEmitter.fish.linesIterator.filter(_.contains("-l detach")).toList
      assertTrue(lines.exists(_.endsWith("-s d -l detach")), !CompletionEmitter.fish.contains("-l -"))
    },
    test("every command has a summary, and it is the help --help shows for it") {
      val summaries =
        (CompletionSpec.entries ++ CompletionSpec.leaves).map((entry: Entry) => entry.name -> entry.summary)
      val missing = summaries.filter((_, summary) => summary.isEmpty)
      // Ends a line, so a summary cut short (`recruit`'s was a prefix of its help) is not shown.
      val unshown = summaries.filterNot((_, summary) => help.linesIterator.exists(_.trim.endsWith(summary)))
      assertTrue(missing.isEmpty, unshown.isEmpty)
    },
    test("every option that takes a value says what completes it, and no other does") {
      val taking = tree.flatMap(_.options).filterNot(_.primType.isBool).flatMap(_.uid).toSet
      assertTrue(CompletionSpec.optionValues.keySet == taking)
    },
    test("every command that takes arguments says what completes each, and no other does") {
      val taking = runnable.map(node => node.path.tail.mkString(" ") -> node.arguments.size).filter(_._2 > 0).toMap
      assertTrue(CompletionSpec.argumentValues.view.mapValues(_.size).toMap == taking)
    },
    // The scripts tell an option by its name alone, whatever the command. Not every command need have both names.
    test("a name stands for the same option, taking a value or not, on every command that has it") {
      val meanings = for {
        option <- tree.flatMap(_.options)
        name   <- option.names
      } yield name -> (option.uid, option.primType.isBool)
      val several = meanings.distinct.groupMap((name, _) => name)((_, meaning) => meaning).filter(_._2.sizeIs > 1)
      assertTrue(meanings.nonEmpty, several.isEmpty)
    }
  ) @@ TestAspect.sequential
}
