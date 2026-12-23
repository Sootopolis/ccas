package ccas.cli

import zio.ZIO
import zio.cli.Options
import zio.test.{assertTrue, Spec, ZIOSpecDefault}

/** Pins the `recruit` option combinations refused before anything reaches the server. */
object TestRecruitUsage extends ZIOSpecDefault {

  /** What `--report` reads or can honour: it draws no progress bars, so `--no-progress` asks for what it does. */
  private val usedByReport = Set(
    "--server",
    "--club",
    "--club-id",
    "--criteria",
    "--cumulative",
    "--lookback-hours",
    "--stdout",
    "--report",
    "--no-progress"
  )

  private def refusal(line: String*): ZIO[Any, Exception, Option[String]] =
    ParsedLine.command(CliCommand.DefaultServer, "recruit" :: line.toList).flatMap {
      case Some(recruit: CliCommand.Recruit) => ZIO.succeed(Dispatcher.recruitUsageError(recruit))
      case other                             => ZIO.fail(new IllegalStateException(s"$line parsed to $other"))
    }

  /** Each option `recruit` takes, with a value if it needs one. */
  private val options: List[List[String]] =
    for {
      node   <- HelpScreen.tree(CliCommand.command(CliCommand.DefaultServer)).flatMap(_.all)
      single <- node.single.options.flatten if node.name == "ccas recruit"
      option <- List(single).collect { case option: Options.Single[?] => option }
      name   <- option.names
    } yield name :: Option.when(!option.primType.isBool)("1").toList

  override def spec: Spec[Any, Exception] = suite("TestRecruitUsage")(
    test("every recruit option is either used by --report or refused with it by name") {
      for {
        refusals <- ZIO.foreach(options.filterNot(_.contains("--report"))) { option =>
          refusal("--report" :: option*).map(option.head -> _)
        }
        (used, unused) = refusals.partition((name, _) => usedByReport.contains(name))
      } yield assertTrue(
        usedByReport.subsetOf(options.map(_.head).toSet),
        used.forall((_, refused) => refused.isEmpty),
        unused.nonEmpty,
        unused.forall((name, refused) => refused.exists(_.endsWith(s" $name")))
      )
    },
    test("a refusal names every option given that a report can't use") {
      for {
        two   <- refusal("--report", "--target", "5", "--explore")
        three <- refusal("--report", "--time-limit-minutes", "5", "--no-explore", "--source-clubs", "a,b")
      } yield assertTrue(
        two.contains("--report scouts nothing, so it can't take --target or --explore"),
        three.contains(
          "--report scouts nothing, so it can't take --source-clubs, --time-limit-minutes or --no-explore"
        )
      )
    },
    test("a run id without --report is refused, since it would launch a fresh scout instead") {
      refusal("42").map(refused => assertTrue(refused.contains("a run id can only be given with --report")))
    },
    test("a run id beside a club, a period or criteria is refused rather than silently overriding it") {
      val beside = List(
        List("--club", "team-alpha"),
        List("--club-id", "621"),
        List("--criteria", "default"),
        List("--cumulative"),
        List("--lookback-hours", "12")
      )
      ZIO.foreach(beside)(option => refusal(("--report" :: option) :+ "42"*).map(option.head -> _)).map { refusals =>
        assertTrue(
          refusals.forall { (name, refused) =>
            refused.contains(s"a run id already names the run; pass it without $name")
          }
        )
      }
    },
    test("a report names its run or its club, and a scout takes a club, without complaint") {
      for {
        run    <- refusal("--report", "42")
        latest <- refusal("--report", "--club", "team-alpha")
        scout  <- refusal("--club-id", "621", "--target", "5", "--explore")
      } yield assertTrue(run.isEmpty, latest.isEmpty, scout.isEmpty)
    }
  )
}
