package ccas.cli

import zio.ZIO
import zio.test.{assertTrue, Spec, ZIOSpecDefault}

/** Pins which lines [[CommandLine]] refuses, what it says, and that what it lets through reaches the command as typed. */
object TestCommandLine extends ZIOSpecDefault {

  private val command = CliCommand.command(CliCommand.DefaultServer)

  private def words(line: String): List[String] = line.split(' ').toList

  private def check(line: String) = CommandLine.check(command, words(line))

  /** Why `line` is refused, without the pointer to `--help` that ends every refusal; `None` if it is let through. */
  private def refusal(line: String) =
    check(line).either.map(_.left.toOption.map(_.takeWhile(_ != '\n')))

  private def parsed(line: String) = ParsedLine.command(CliCommand.DefaultServer, words(line))

  private def helpText(line: String) = ParsedLine.help(CliCommand.DefaultServer, words(line))

  /** Every runnable command, read from the tree: a path that no longer path continues. */
  private val commands: List[String] = {
    val paths = CompletionSpec.helpByPath.keys.toList
    paths.filter(path => !paths.exists(other => other != path && other.startsWith(path))).map(_.mkString(" ")).sorted
  }

  /** The commands without options of their own, whose arguments are taken as typed. */
  private val verbatim = List("completion", "config get", "config set", "config unset")

  override def spec: Spec[Any, Any] = suite("TestCommandLine")(
    test("every command refuses an option it doesn't have, before or after its arguments, unless it has none") {
      for {
        before <- ZIO.filterNot(commands) { name =>
          refusal(s"$name --no-such-option x").map(
            _.exists(_.startsWith(s"'ccas $name' has no option --no-such-option"))
          )
        }
        after <- ZIO.filter(commands)(name => refusal(s"$name x --no-such-option").map(_.isEmpty))
      } yield assertTrue(
        before == verbatim,
        // `x --no-such-option` is one argument too many for the others.
        after == List("config set")
      )
    },
    test("every command but blacklist add, which takes any number, refuses an argument too many") {
      ZIO.filter(commands)(name => refusal(s"$name a b c").map(_.isEmpty)).map { accepted =>
        assertTrue(accepted == List("blacklist add"))
      }
    },
    test("an argument too many is named, and the number the command takes given") {
      for {
        none <- refusal("membership team-beta")
        one  <- refusal("cancel job-1 job-2")
        list <- refusal("history --club team-alpha, team-beta")
      } yield assertTrue(
        none.contains("'ccas membership' takes no arguments, but got 'team-beta'"),
        one.contains("'ccas cancel' takes 1 argument, so 'job-2' is one too many"),
        list.contains("'ccas history' takes no arguments, but got 'team-beta'")
      )
    },
    test("a mistyped option is refused with the one it was probably meant to be") {
      for {
        jobs      <- refusal("jobs --limt 5 --server http://named.test")
        withValue <- refusal("jobs --limt=5")
        detach    <- refusal("membership --dettach --club team-alpha")
        clubId    <- refusal("membership --clubid 621")
        blacklist <- refusal("blacklist add --reson spam alice")
        required  <- refusal("schedule add --foo --kind History")
      } yield assertTrue(
        jobs.contains("'ccas jobs' has no option --limt; did you mean --limit?"),
        withValue == jobs,
        clubId.contains("'ccas membership' has no option --clubid; did you mean --club or --club-id?"),
        detach.contains("'ccas membership' has no option --dettach; did you mean --detach?"),
        blacklist.contains("'ccas blacklist add' has no option --reson; did you mean --reason?"),
        required.contains("'ccas schedule add' has no option --foo")
      )
    },
    test("a refusal ends by naming the command's help") {
      check("club list --foo").either.map { refused =>
        assertTrue(refused.left.exists(_.endsWith("\nSee 'ccas club list --help'.")))
      }
    },
    test("an option after an argument is refused, not dropped or taken as a name") {
      for {
        blacklist <- refusal("blacklist add alice --club team-beta")
        cancel    <- refusal("cancel job-1 --server http://named.test")
        remove    <- refusal("schedule remove 7 --server http://named.test")
        report    <- refusal("recruit --report 42 --club team-beta")
        useClub   <- refusal("use-club team-alpha --clear")
      } yield assertTrue(
        blacklist.contains("--club must come before 'alice': options go before arguments"),
        cancel.contains("--server must come before 'job-1': options go before arguments"),
        remove.contains("--server must come before '7': options go before arguments"),
        report.contains("--club must come before '42': options go before arguments"),
        useClub.contains("--clear must come before 'team-alpha': options go before arguments")
      )
    },
    test("an option given twice is refused") {
      for {
        club <- refusal("membership --club team-alpha --club team-beta")
        all  <- refusal("membership --all --all")
      } yield assertTrue(
        club.contains("--club was given more than once"),
        all.contains("--all was given more than once")
      )
    },
    test("an option without its value is refused, not left at its default") {
      for {
        server <- refusal("jobs --server")
        club   <- refusal("membership --detach --club")
        names  <- refusal("blacklist add --reason -- alice")
      } yield assertTrue(
        server.contains("--server needs a value"),
        club.contains("--club needs a value"),
        names.contains("--reason needs a value")
      )
    },
    test("an option does not take the next one as its value, unless joined to it by =") {
      for {
        reason  <- refusal("blacklist add --reason --club team-beta alice")
        equals  <- refusal("blacklist add --reason --club=team-beta alice")
        later   <- refusal("blacklist add --club team-beta --reason --months 3 alice")
        integer <- refusal("jobs --limit --server http://named.test")
        switch  <- refusal("history --refresh true --club --detach")
        joined  <- parsed("blacklist add --reason=--club --club team-beta alice")
      } yield assertTrue(
        reason.contains("--reason needs a value"),
        equals == reason,
        later == reason,
        integer.contains("--limit needs a value"),
        switch.contains("--club needs a value"),
        joined.exists {
          case add: CliCommand.BlacklistAdd =>
            add.reason.contains("--club") && add.club.slugOption.contains("team-beta") && add.usernames == List("alice")
          case _ => false
        }
      )
    },
    test("a switch given a value is refused as such, not as given twice") {
      refusal("server up -d=true").map(refused => assertTrue(refused.contains("-d can't be given a value with =")))
    },
    test("a -- before a command's name does not let the rest of the line by") {
      for {
        jobs      <- refusal("-- jobs --limt 5")
        blacklist <- refusal("blacklist -- add alice --club team-beta")
        valid     <- parsed("-- blacklist -- list --club team-beta")
      } yield assertTrue(
        jobs.contains("'ccas jobs' has no option --limt; did you mean --limit?"),
        blacklist.contains("--club must come before 'alice': options go before arguments"),
        valid.contains(CliCommand.BlacklistList(CliCommand.DefaultServer, ClubChoice(Some("team-beta"), None)))
      )
    },
    test("an option in the wrong case is refused, not dropped") {
      refusal("membership --Club team-beta").map { refused =>
        assertTrue(refused.contains("'ccas membership' has no option --Club; did you mean --club?"))
      }
    },
    test("--help after other words shows that command's help") {
      for {
        membership <- helpText("membership --all --help")
        short      <- helpText("membership --all -h")
        add        <- helpText("blacklist add alice --help")
        mistyped   <- helpText("jobs --limt 5 --help")
        set        <- helpText("config set DB_HOST --help")
        asValue    <- helpText("membership --club --help")
        afterBad   <- helpText("jobs --limit abc --help")
      } yield assertTrue(
        membership.exists(_.contains("syncs the club's members")),
        short == membership,
        add.exists(_.contains("Username(s) or profile URL(s) to blacklist")),
        mistyped.exists(_.contains("List only the N most recent jobs")),
        set.isDefined,
        asValue == membership,
        afterBad == mistyped
      )
    },
    test("a name that starts with a dash is refused with how to pass it, and taken as typed after --") {
      for {
        refused <- refusal("blacklist add -alice-")
        one     <- parsed("use-club -- --clear")
        two     <- parsed("blacklist add --club team-alpha -- -alice- --reason")
        mixed   <- parsed("blacklist add bob -- --alice--")
        help    <- parsed("use-club -- --help")
        single  <- parsed("cancel -- -x")
        tooMany <- refusal("cancel job-1 -- -x")
      } yield assertTrue(
        refused.contains("'ccas blacklist add' has no option -alice- (if it is a name, put it last, after --)"),
        one.contains(CliCommand.Use(Some("--clear"), clear = false)),
        two.exists {
          case add: CliCommand.BlacklistAdd =>
            add.club.slugOption.contains("team-alpha") && add.usernames == List(
              "-alice-",
              "--reason"
            ) && add.reason.isEmpty
          case _ => false
        },
        mixed.exists {
          case add: CliCommand.BlacklistAdd => add.usernames == List("bob", "--alice--")
          case _                            => false
        },
        help.contains(CliCommand.Use(Some("--help"), clear = false)),
        single.contains(CliCommand.Cancel(CliCommand.DefaultServer, "-x")),
        tooMany.contains("'ccas cancel' takes 1 argument, so '-x' is one too many")
      )
    },
    test("an option's value may start with a dash, or hold an = or a comma") {
      for {
        dash  <- parsed("blacklist list --club -team-beta")
        url   <- parsed("jobs --server=http://named.test/?a=b")
        clubs <- parsed("membership --club team-alpha,team-beta")
      } yield assertTrue(
        dash.contains(CliCommand.BlacklistList(CliCommand.DefaultServer, ClubChoice(Some("-team-beta"), None))),
        url.contains(CliCommand.Jobs("http://named.test/?a=b", None)),
        clubs.exists {
          case membership: CliCommand.Membership => membership.clubs.slugs == List("team-alpha", "team-beta")
          case _                                 => false
        }
      )
    },
    test("a config value that starts with a dash is stored as typed") {
      parsed("config set DB_PASSWORD -s3cret").map { set =>
        assertTrue(set.contains(CliCommand.ConfigSet("DB_PASSWORD", "-s3cret")))
      }
    },
    test("config set with too many arguments is refused without printing them") {
      refusal("config set DB_PASSWORD my secret").map { refused =>
        assertTrue(refused.contains("'ccas config set' takes 2 arguments, but got 3"))
      }
    },
    test("a line that names no runnable command is left to zio-cli") {
      for {
        group   <- check("club")
        unknown <- check("nonsense --foo")
        wrong   <- check("club nonsense --foo")
      } yield assertTrue(
        group == List("club"),
        unknown == List("nonsense", "--foo"),
        wrong == List("club", "nonsense", "--foo")
      )
    }
  )
}
