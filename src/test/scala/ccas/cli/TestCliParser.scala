package ccas.cli

import zio.cli.CommandDirective
import zio.test.{assertTrue, Spec, ZIOSpecDefault}

/** Tests for the `zio-cli` command tree, parsed as the binary does — no server, no DB. Asserts argv parses to the expected
  * [[CliCommand]] (a `UserDefined` directive), errors fail validation, and `--help` routes to the correct command
  * (a `BuiltIn` `ShowHelp` directive). Parsing uses [[CliCommand.config]] so behaviour matches the real binary.
  */
object TestCliParser extends ZIOSpecDefault {

  private val DefaultServer = "http://127.0.0.1:8080"

  // The real binary passes the config-resolved default server; tests use DefaultServer unless exercising resolution.
  private def parse(args: String*) = ParsedLine.directive(DefaultServer, args.toList)

  private def parsed(args: String*) = ParsedLine.command(DefaultServer, args.toList)

  private def serverOf(default: String)(args: String*) =
    ParsedLine.command(default, args.toList).map(_.collect { case cmd: CliCommand.ServerCommand => cmd.server })

  private def helpText(args: String*) = ParsedLine.help(DefaultServer, args.toList)

  // `ccas membership` with nothing else on the line.
  private val membership = CliCommand.Membership(
    server = DefaultServer,
    clubs = Nil,
    clubIdOption = None,
    all = false,
    since = None,
    until = None,
    trustUsernames = None,
    noProgress = false,
    detach = false
  )

  override def spec: Spec[Any, Any] = suite("TestCliParser")(
    test("membership parses comma-separated --club and defaults the server") {
      parsed("membership", "--club", "team-alpha,team-beta").map { c =>
        assertTrue(
          c.contains(
            membership.copy(clubs = List("team-alpha", "team-beta"))
          )
        )
      }
    },
    // Kept for `ClubResolver` to refuse: dropped here, a blank --club would read as one left out (#568).
    test("membership and history keep a blank name in --club, a trailing one included") {
      def clubsOf(args: String*) = parsed(args*).map(_.collect {
        case m: CliCommand.Membership => m.clubs
        case h: CliCommand.History    => h.clubs
      })
      for {
        blank    <- clubsOf("membership", "--club", "")
        equals   <- clubsOf("history", "--club=")
        trailing <- clubsOf("history", "--club", "team-alpha,")
        between  <- clubsOf("membership", "--club", "team-alpha,,team-beta")
      } yield assertTrue(
        blank.contains(List("")),
        equals.contains(List("")),
        trailing.contains(List("team-alpha", "")),
        between.contains(List("team-alpha", "", "team-beta"))
      )
    },
    test("membership --all parses with no explicit clubs") {
      parsed("membership", "--all").map { c =>
        assertTrue(c.contains(membership.copy(all = true)))
      }
    },
    test("use-club parses the slug (local, no server)") {
      parsed("use-club", "team-alpha").map(c => assertTrue(c.contains(CliCommand.Use(Some("team-alpha"), false))))
    },
    test("bare use-club parses with no slug (the show-current form)") {
      parsed("use-club").map(c => assertTrue(c.contains(CliCommand.Use(None, false))))
    },
    test("use-club --clear parses with no slug") {
      parsed("use-club", "--clear").map(c => assertTrue(c.contains(CliCommand.Use(None, true))))
    },
    test("config set parses key and value (local, no server)") {
      parsed("config", "set", "DB_HOST", "localhost").map { c =>
        assertTrue(c.contains(CliCommand.ConfigSet("DB_HOST", "localhost")))
      }
    },
    test("config get parses the key") {
      parsed("config", "get", "DATABASE_URL").map(c => assertTrue(c.contains(CliCommand.ConfigGet("DATABASE_URL"))))
    },
    test("config list defaults --show-secrets to false") {
      parsed("config", "list").map(c => assertTrue(c.contains(CliCommand.ConfigList(false))))
    },
    test("config list --show-secrets parses the flag") {
      parsed("config", "list", "--show-secrets").map(c => assertTrue(c.contains(CliCommand.ConfigList(true))))
    },
    test("config init parses with no args") {
      parsed("config", "init").map(c => assertTrue(c.contains(CliCommand.ConfigInit)))
    },
    test("--server overrides the default") {
      parsed("jobs", "--server", "http://example:9000").map { c =>
        assertTrue(c.contains(CliCommand.Jobs("http://example:9000", None)))
      }
    },
    test("cancel parses the jobId (options before the positional)") {
      parsed("cancel", "--server", "http://example:9000", "job-123").map { c =>
        assertTrue(c.contains(CliCommand.Cancel("http://example:9000", "job-123")))
      }
    },
    test("config api_url becomes the default when --server is absent") {
      serverOf("http://config:1234")("jobs").map(s => assertTrue(s.contains("http://config:1234")))
    },
    test("--server overrides the config-resolved default") {
      serverOf("http://config:1234")("jobs", "--server", "http://flag:9999").map { s =>
        assertTrue(s.contains("http://flag:9999"))
      }
    },
    // No slug and no --club/--all now PARSES (empty clubs); the "no club" error is raised later by the Dispatcher
    // against the config's current_club, not at parse time.
    test("membership with no club parses to empty clubs") {
      parsed("membership").map { c =>
        assertTrue(c.contains(membership))
      }
    },
    // Parsing accepts an id on its own; whether it may accompany `--club` is `ClubResolver`'s rule, not zio-cli's.
    test("--club-id parses to the id on a submit and on stats") {
      for {
        m <- parsed("membership", "--club-id", "621")
        s <- parsed("stats", "--club-id", "621")
      } yield assertTrue(
        m.contains(membership.copy(clubIdOption = Some(621L))),
        s.contains(CliCommand.Stats(DefaultServer, None, Some(621L), None, None, None, None, false))
      )
    },
    test("--club-id parses on every command that names a club, the operand of club add/remove/show included") {
      for {
        list     <- parsed("blacklist", "list", "--club-id", "621")
        remove   <- parsed("blacklist", "remove", "--club-id", "621", "alice")
        schedule <- parsed("schedule", "add", "--kind", "Membership", "--interval-hours", "24", "--club-id", "621")
        add      <- parsed("club", "add", "--club-id", "621")
        unmanage <- parsed("club", "remove", "--club-id", "621")
        show     <- parsed("club", "show", "--club-id", "621")
      } yield assertTrue(
        show.contains(CliCommand.ClubsShow(DefaultServer, None, Some(621L))),
        list.contains(CliCommand.BlacklistList(DefaultServer, None, Some(621L))),
        remove.contains(CliCommand.BlacklistRemove(DefaultServer, None, Some(621L), "alice")),
        schedule.exists {
          case s: CliCommand.ScheduleAdd => s.clubIdOption.contains(621L) && s.club.isEmpty
          case _                         => false
        },
        add.contains(CliCommand.ClubsAdd(DefaultServer, None, Some(621L))),
        unmanage.contains(CliCommand.ClubsRemove(DefaultServer, None, Some(621L)))
      )
    },
    test("--club-id rejects a value that is not a positive club id") {
      parse("membership", "--club-id", "0").exit.map(e => assertTrue(e.isFailure))
    },
    test("--no-trust-usernames maps to Some(false)") {
      parsed("membership", "--no-trust-usernames", "--club", "team-alpha").map { c =>
        assertTrue(
          c.contains(
            membership.copy(clubs = List("team-alpha"), trustUsernames = Some(false))
          )
        )
      }
    },
    test("--no-progress sets the flag on a follow command") {
      parsed("membership", "--no-progress", "--club", "team-alpha").map { c =>
        assertTrue(
          c.contains(
            membership.copy(clubs = List("team-alpha"), noProgress = true)
          )
        )
      }
    },
    test("--detach sets the flag on membership and history (#170)") {
      for {
        m <- parsed("membership", "--detach", "--club", "team-alpha")
        h <- parsed("history", "--detach", "--club", "team-alpha")
      } yield assertTrue(
        m.contains(
          membership.copy(clubs = List("team-alpha"), detach = true)
        ),
        h.contains(
          CliCommand.History(DefaultServer, List("team-alpha"), None, false, false, false, false, None, false, true)
        )
      )
    },
    test("membership parses --since and --until") {
      for {
        both  <- parsed("membership", "--since", "2026-11-01", "--until", "2026-12-01", "--all")
        since <- parsed("membership", "--since", "2026-11-01")
        dates = List(both, since).map(_.collect { case m: CliCommand.Membership => (m.since, m.until) })
      } yield assertTrue(
        dates == List(Some((Some("2026-11-01"), Some("2026-12-01"))), Some((Some("2026-11-01"), None)))
      )
    },
    test("stats parses its dates, thresholds and --csv") {
      for {
        bare <- parsed("stats", "--club", "team-alpha")
        full <- parsed(
          "stats",
          "--since",
          "2026-11-01",
          "--until",
          "2026-12-01",
          "--min-games",
          "0",
          "--limit",
          "5",
          "--csv"
        )
      } yield assertTrue(
        bare.contains(CliCommand.Stats(DefaultServer, Some("team-alpha"), None, None, None, None, None, csv = false)),
        full.contains(
          CliCommand.Stats(
            server = DefaultServer,
            club = None,
            clubIdOption = None,
            since = Some("2026-11-01"),
            until = Some("2026-12-01"),
            minGames = Some(0),
            limit = Some(5),
            csv = true
          )
        )
      )
    },
    test("stats refuses a --limit below 1 and a negative --min-games") {
      for {
        limit    <- parse("stats", "--limit", "0").exit
        minGames <- parse("stats", "--min-games", "-1").exit
      } yield assertTrue(limit.isFailure, minGames.isFailure)
    },
    test("recruit parses options, comma-separated source-clubs, and --club") {
      parsed("recruit", "--target", "5", "--no-explore", "--source-clubs", "x,y", "--club", "team-alpha").map { c =>
        assertTrue(
          c.contains(
            CliCommand.Recruit(
              server = DefaultServer,
              club = Some("team-alpha"),
              clubIdOption = None,
              criteriaNameOption = None,
              target = Some(5),
              cumulative = false,
              sourceClubs = List("x", "y"),
              timeLimitMinutes = None,
              explore = Some(false),
              stdout = false,
              report = false,
              runId = None,
              noProgress = false
            )
          )
        )
      }
    },
    test("recruit's --criteria names the criteria to use") {
      parsed("recruit", "--criteria", "strict").map { c =>
        assertTrue(c.exists {
          case recruit: CliCommand.Recruit => recruit.criteriaNameOption.contains("strict")
          case _                           => false
        })
      }
    },
    test("recruit keeps a blank name in --source-clubs, a trailing one included") {
      def sourcesOf(value: String) = parsed("recruit", "--source-clubs", value).map(_.collect {
        case recruit: CliCommand.Recruit => recruit.sourceClubs
      })
      for {
        blank    <- sourcesOf("")
        trailing <- sourcesOf("x,")
      } yield assertTrue(blank.contains(List("")), trailing.contains(List("x", "")))
    },
    test("recruit with no --club parses to None") {
      parsed("recruit").map { c =>
        assertTrue(
          c.contains(
            CliCommand.Recruit(DefaultServer, None, None, None, None, false, Nil, None, None, false, false, None, false)
          )
        )
      }
    },
    test("recruit --stdout sets stdout") {
      parsed("recruit", "--stdout").map { c =>
        assertTrue(
          c.contains(
            CliCommand.Recruit(DefaultServer, None, None, None, None, false, Nil, None, None, true, false, None, false)
          )
        )
      }
    },
    test("recruit --report parses, with an optional run-id argument") {
      for {
        r <- parsed("recruit", "--report")
        n <- parsed("recruit", "--report", "42")
      } yield assertTrue(
        r.contains(
          CliCommand.Recruit(DefaultServer, None, None, None, None, false, Nil, None, None, false, true, None, false)
        ),
        n.contains(
          CliCommand.Recruit(
            server = DefaultServer,
            club = None,
            clubIdOption = None,
            criteriaNameOption = None,
            target = None,
            cumulative = false,
            sourceClubs = Nil,
            timeLimitMinutes = None,
            explore = None,
            stdout = false,
            report = true,
            runId = Some(42),
            noProgress = false
          )
        )
      )
    },
    test("history flags parse") {
      parsed("history", "--full", "--include-finished", "--club", "team-alpha").map { c =>
        assertTrue(
          c.contains(
            CliCommand.History(DefaultServer, List("team-alpha"), None, false, true, true, false, None, false, false)
          )
        )
      }
    },
    test("blacklist add parses usernames and options") {
      parsed("blacklist", "add", "--reason", "spam", "--months", "3", "--club", "team-alpha", "u1", "u2").map { c =>
        assertTrue(
          c.contains(
            CliCommand.BlacklistAdd(
              server = DefaultServer,
              club = Some("team-alpha"),
              clubIdOption = None,
              usernames = List("u1", "u2"),
              reason = Some("spam"),
              months = Some(3)
            )
          )
        )
      }
    },
    test("recruitment-criteria show takes an optional criteria name, defaulting to \"default\"") {
      for {
        bare    <- parsed("recruitment-criteria", "show")
        named   <- parsed("recruitment-criteria", "show", "--json", "weekend")
        unnamed <- CriteriaCommand.criteriaName(None)
      } yield assertTrue(
        bare.contains(CliCommand.CriteriaShow(DefaultServer, None, None, json = false, nameOption = None)),
        named.contains(CliCommand.CriteriaShow(DefaultServer, None, None, json = true, nameOption = Some("weekend"))),
        unnamed == "default"
      )
    },
    test("recruitment-criteria set takes --file and a criteria name") {
      parsed("recruitment-criteria", "set", "--club", "team-alpha", "--file", "c.json", "weekend").map { c =>
        assertTrue(
          c.contains(CliCommand.CriteriaSet(DefaultServer, Some("team-alpha"), None, Some("c.json"), Some("weekend")))
        )
      }
    },
    test("schedule add parses kind and interval") {
      parsed("schedule", "add", "--kind", "Recruitment", "--interval-hours", "24", "--club", "team-alpha").map { c =>
        assertTrue(
          c.contains(
            CliCommand.ScheduleAdd(
              server = DefaultServer,
              kind = "Recruitment",
              intervalHours = Some(24),
              cron = None,
              tz = None,
              misfire = None,
              club = Some("team-alpha"),
              clubIdOption = None,
              params = None
            )
          )
        )
      }
    },
    test("schedule add parses cron, tz and misfire") {
      parsed(
        "schedule",
        "add",
        "--kind",
        "ClubData",
        "--cron",
        "0 9 * * MON",
        "--tz",
        "Europe/London",
        "--misfire",
        "catch_up"
      ).map { c =>
        assertTrue(
          c.contains(
            CliCommand.ScheduleAdd(
              server = DefaultServer,
              kind = "ClubData",
              intervalHours = None,
              cron = Some("0 9 * * MON"),
              tz = Some("Europe/London"),
              misfire = Some("catch_up"),
              club = None,
              clubIdOption = None,
              params = None
            )
          )
        )
      }
    },
    test("settings list takes no argument") {
      for {
        listed <- parsed("settings", "list")
        extra  <- parse("settings", "list", "cache_retention_days").either
      } yield assertTrue(listed.contains(CliCommand.SettingsList(DefaultServer)), extra.isLeft)
    },
    test("settings set takes a key and a value") {
      for {
        set     <- parsed("settings", "set", "cache_retention_days", "30")
        missing <- parse("settings", "set", "cache_retention_days").either
      } yield assertTrue(
        set.contains(CliCommand.SettingsSet(DefaultServer, "cache_retention_days", "30")),
        missing.isLeft
      )
    },
    // The server's refusal says what the key takes; here the line is refused first, and says how to send it.
    test("settings set reads a negative value as an option, and its refusal points at --") {
      parse("settings", "set", "job_log_retention_days", "-1").flip.map { error =>
        assertTrue(error.getMessage.contains("-1"), error.getMessage.contains("after --"))
      }
    },
    test("settings unset takes one key") {
      for {
        unset <- parsed("settings", "unset", "cache_retention_day")
        two   <- parse("settings", "unset", "a", "b").either
      } yield assertTrue(unset.contains(CliCommand.SettingsUnset(DefaultServer, "cache_retention_day")), two.isLeft)
    },
    test("schedule remove parses the id") {
      parsed("schedule", "remove", "7").map(c => assertTrue(c.contains(CliCommand.ScheduleRemove(DefaultServer, 7L))))
    },
    // 2^64 + 1, which a bare `.toLong` wraps to 1 (#569).
    test("schedule remove refuses an id that would wrap round to another") {
      for {
        largest  <- parsed("schedule", "remove", Long.MaxValue.toString)
        wrapping <- parse("schedule", "remove", "18446744073709551617").flip
      } yield assertTrue(
        largest.contains(CliCommand.ScheduleRemove(DefaultServer, Long.MaxValue)),
        wrapping.getMessage.contains("id must fit in a 64-bit integer (got 18446744073709551617)")
      )
    },
    // 2^32 + 1 and 1 - 2^32, which a bare `.toInt` wraps to 1.
    test("recruit --report refuses a run id that would wrap round to another") {
      for {
        largest  <- parsed("recruit", "--report", Int.MaxValue.toString)
        wrapping <- parse("recruit", "--report", "4294967297").flip
        negative <- parse("recruit", "--report", "--", "-4294967295").flip
      } yield assertTrue(
        largest.exists {
          case recruit: CliCommand.Recruit => recruit.runId.contains(Int.MaxValue)
          case _                           => false
        },
        wrapping.getMessage.contains("run-id must fit in a 32-bit integer (got 4294967297)"),
        negative.getMessage.contains("run-id must fit in a 32-bit integer (got -4294967295)")
      )
    },
    test("club add parses the slug positional") {
      parsed("club", "add", "team-alpha").map { c =>
        assertTrue(c.contains(CliCommand.ClubsAdd(DefaultServer, Some("team-alpha"), None)))
      }
    },
    test("club remove parses the slug positional") {
      parsed("club", "remove", "team-alpha").map { c =>
        assertTrue(c.contains(CliCommand.ClubsRemove(DefaultServer, Some("team-alpha"), None)))
      }
    },
    test("club list parses with no slug and defaults the server") {
      parsed("club", "list").map(c => assertTrue(c.contains(CliCommand.ClubsList(DefaultServer))))
    },
    test("club show parses the slug positional") {
      parsed("club", "show", "team-alpha").map { c =>
        assertTrue(c.contains(CliCommand.ClubsShow(DefaultServer, Some("team-alpha"), None)))
      }
    },
    // `club add`/`remove` manage the set, so the club is a required operand — but a slug or `--club-id` can supply
    // it, so a bare `club add` parses and `ClubResolver.operand` refuses it (not a current_club fallback).
    test("club add with no slug parses, leaving the missing operand to ClubResolver") {
      parsed("club", "add").map(c => assertTrue(c.contains(CliCommand.ClubsAdd(DefaultServer, None, None))))
    },
    test("admin club-data parses its clubs, --club-id, age and follow flags, all absent by default") {
      val bare = CliCommand.AdminClubData(
        server = DefaultServer,
        clubs = Nil,
        clubIdOption = None,
        minAgeHours = None,
        noProgress = false,
        detach = false
      )
      for {
        none  <- parsed("admin", "club-data")
        named <- parsed("admin", "club-data", "--club", "team-alpha,team-beta", "--min-age-hours", "24", "--detach")
        byId  <- parsed("admin", "club-data", "--club-id", "621", "--no-progress")
        blank <- parsed("admin", "club-data", "--club=")
      } yield assertTrue(
        none.contains(bare),
        named.contains(bare.copy(clubs = List("team-alpha", "team-beta"), minAgeHours = Some(24), detach = true)),
        byId.contains(bare.copy(clubIdOption = Some(621L), noProgress = true)),
        blank.contains(bare.copy(clubs = List(""))) // kept, for ClubResolver to refuse
      )
    },
    test("admin club-data --min-age-hours takes 0 or more, and a negative is rejected") {
      for {
        zero     <- parsed("admin", "club-data", "--min-age-hours", "0")
        negative <- parse("admin", "club-data", "--min-age-hours=-1").exit.map(_.isFailure)
      } yield assertTrue(
        zero.collect { case c: CliCommand.AdminClubData => c.minAgeHours }.contains(Some(0)),
        negative
      )
    },
    test("admin match-ref parses its switches, each off by default") {
      val bare = CliCommand.AdminMatchRef(
        server = DefaultServer,
        forceSkipped = false,
        upgradeRefs = false,
        noProgress = false,
        detach = false
      )
      for {
        none    <- parsed("admin", "match-ref")
        force   <- parsed("admin", "match-ref", "--force-skipped", "--no-progress")
        upgrade <- parsed("admin", "match-ref", "--upgrade-refs", "--detach")
      } yield assertTrue(
        none.contains(bare),
        force.contains(bare.copy(forceSkipped = true, noProgress = true)),
        upgrade.contains(bare.copy(upgradeRefs = true, detach = true))
      )
    },
    test("completion parses the shell argument (no server)") {
      parsed("completion", "bash").map(c => assertTrue(c.contains(CliCommand.Completion("bash"))))
    },
    test("server up defaults to foreground (no --detach)") {
      parsed("server", "up").map(c => assertTrue(c.contains(CliCommand.Serve(false, None))))
    },
    test("server up --detach parses the flag") {
      parsed("server", "up", "--detach").map(c => assertTrue(c.contains(CliCommand.Serve(true, None))))
    },
    test("server up -d parses the detach alias") {
      parsed("server", "up", "-d").map(c => assertTrue(c.contains(CliCommand.Serve(true, None))))
    },
    test("server up --ready-timeout-seconds parses the readiness deadline") {
      parsed("server", "up", "--detach", "--ready-timeout-seconds", "120")
        .map(c => assertTrue(c.contains(CliCommand.Serve(true, Some(120)))))
    },
    // A bare `.toInt` on zio-cli's BigInt would wrap this to 1 and silently run with a 1-second deadline.
    test("an integer option beyond Int range fails validation instead of wrapping") {
      parse("server", "up", "--detach", "--ready-timeout-seconds", "4294967297").exit.map(e => assertTrue(e.isFailure))
    },
    test("server up --ready-timeout-seconds without --detach is rejected, not ignored") {
      parse("server", "up", "--ready-timeout-seconds", "120").exit.map(e => assertTrue(e.isFailure))
    },
    test("server down parses to Stop (no server)") {
      parsed("server", "down").map(c => assertTrue(c.contains(CliCommand.Stop(None))))
    },
    test("server status parses (no server)") {
      parsed("server", "status").map(c => assertTrue(c.contains(CliCommand.ServerStatus(None))))
    },
    test("server list parses (no server)") {
      parsed("server", "list").map(c => assertTrue(c.contains(CliCommand.ServerList)))
    },
    test("server status --port and server down --port parse the port") {
      for {
        status <- parsed("server", "status", "--port", "8080")
        down   <- parsed("server", "down", "--port", "8081")
      } yield assertTrue(
        status.contains(CliCommand.ServerStatus(Some(8080))),
        down.contains(CliCommand.Stop(Some(8081)))
      )
    },
    // 4294967297 is the one that matters: a bare `.toInt` wraps it to 1, which is a port.
    test("--port takes 1 to 65535 inclusive, and anything outside is rejected, not wrapped") {
      for {
        lowest   <- parsed("server", "status", "--port", "1")
        highest  <- parsed("server", "status", "--port", "65535")
        zero     <- parse("server", "status", "--port", "0").exit.map(_.isFailure)
        tooHigh  <- parse("server", "status", "--port", "65536").exit.map(_.isFailure)
        wrapping <- parse("server", "down", "--port", "4294967297").exit.map(_.isFailure)
      } yield assertTrue(
        lowest.contains(CliCommand.ServerStatus(Some(1))),
        highest.contains(CliCommand.ServerStatus(Some(65535))),
        zero,
        tooHigh,
        wrapping
      )
    },
    // 0 would end the run at once as if it had finished (#548). The negative goes in `--name=value` form, which the
    // `=1` case shows parses, since a bare "-3" could fail as an unknown flag without reaching the bound.
    test("recruit --target and --time-limit-minutes take 1 or more, and 0 or less is rejected") {
      for {
        lowest         <- parsed("recruit", "--target=1", "--time-limit-minutes", "1")
        zeroTarget     <- parse("recruit", "--target", "0").exit.map(_.isFailure)
        negativeTarget <- parse("recruit", "--target=-3").exit.map(_.isFailure)
        zeroLimit      <- parse("recruit", "--time-limit-minutes", "0").exit.map(_.isFailure)
      } yield assertTrue(
        lowest.exists {
          case recruit: CliCommand.Recruit => recruit.target.contains(1) && recruit.timeLimitMinutes.contains(1)
          case _                           => false
        },
        zeroTarget,
        negativeTarget,
        zeroLimit
      )
    },
    // `--limit 0` listed "no jobs", as if there were none (#555).
    test("jobs --limit takes 1 or more, and 0 or less is rejected") {
      for {
        one      <- parsed("jobs", "--limit", "1")
        zero     <- parse("jobs", "--limit", "0").exit.map(_.isFailure)
        negative <- parse("jobs", "--limit=-1").exit.map(_.isFailure)
      } yield assertTrue(one.contains(CliCommand.Jobs(DefaultServer, Some(1))), zero, negative)
    },
    // `--months 0` expired the entry on arrival, lifting an existing ban (#555).
    test("blacklist add --months takes 1 or more, and 0 or less is rejected") {
      for {
        one      <- parsed("blacklist", "add", "--months", "1", "u1")
        zero     <- parse("blacklist", "add", "--months", "0", "u1").exit.map(_.isFailure)
        negative <- parse("blacklist", "add", "--months=-2", "u1").exit.map(_.isFailure)
      } yield assertTrue(
        one.exists {
          case add: CliCommand.BlacklistAdd => add.months.contains(1)
          case _                            => false
        },
        zero,
        negative
      )
    },
    // 0 means "refresh every settled match"; a negative refreshed exactly as 0 does (#555).
    test("history --refresh-min-hours takes 0 or more, and a negative is rejected") {
      for {
        zero     <- parsed("history", "--refresh-min-hours", "0", "--club", "team-alpha")
        negative <- parse("history", "--refresh-min-hours=-1", "--club", "team-alpha").exit.map(_.isFailure)
      } yield assertTrue(
        zero.exists {
          case history: CliCommand.History => history.refreshMinHours.contains(0)
          case _                           => false
        },
        negative
      )
    },
    test("top-level serve and stop no longer parse (grouped under server)") {
      for {
        serveFailed <- parse("serve").exit.map(_.isFailure)
        stopFailed  <- parse("stop").exit.map(_.isFailure)
      } yield assertTrue(serveFailed, stopFailed)
    },
    test("unknown subcommand fails validation") {
      parse("nonsense").exit.map(e => assertTrue(e.isFailure))
    },
    test("--help yields a BuiltIn directive") {
      parse("--help").map(d => assertTrue(d.isInstanceOf[CommandDirective.BuiltIn]))
    },
    // Regression: zio-cli 0.8.1 routed every `<sub> --help` to the FIRST subcommand (now `server`). With
    // CliCommand.config (finalCheckBuiltIn = false), each --help must render its own command's help.
    test("membership --help renders membership help, not the first subcommand") {
      helpText("membership", "--help").map { t =>
        assertTrue(t.exists(_.contains("trust-usernames"))) // membership-only option; absent from serve
      }
    },
    test("recruit --help renders recruit help") {
      helpText("recruit", "--help").map(t => assertTrue(t.exists(_.contains("source-clubs"))))
    },
    // Match child help sentences, not bare names: "blacklist" contains the substring "list", which would
    // false-positive a `contains("list")` check.
    test("blacklist --help lists the child subcommands") {
      helpText("blacklist", "--help").map { t =>
        assertTrue(t.exists(s => s.contains("List a club's blacklist entries") && s.contains("Remove a username")))
      }
    },
    // `remove` is NOT the first child of `blacklist`, so this catches the routing bug — the bug rendered the
    // first child (add), whose `--months` help "Auto-expire" must be absent here.
    test("blacklist remove --help renders remove, not the first child") {
      helpText("blacklist", "remove", "--help").map { t =>
        assertTrue(t.exists(s => s.contains("Username to remove") && !s.contains("Auto-expire")))
      }
    }
  )
}
