package ccas.cli

import zio.{Task, ZIO}
import zio.test.{assertTrue, Spec, ZIOSpecDefault}

import ccas.analysis.apps.{ClubQuery, ClubRef}
import ccas.api.misc.subtypes.{ClubId, ClubSlug}

/** Tests the pure club-target resolution ([[ClubResolver]]): explicit `--club` / `--club-id` / `--all` wins, then the
  * config's `current_club`, then a usage error (exit 2). Naming a club twice over is always a usage error, never a
  * silent precedence. The `--all` managed-club fetch is injected as a thunk, so a branch that must not fetch is
  * asserted by passing a thunk that fails if forced. No server, no DB.
  */
object TestClubResolver extends ZIOSpecDefault {

  // A fetch thunk that fails if it is ever evaluated — used to prove the non-`--all` branches never touch the network.
  private def mustNotFetch: Task[List[ClubRef]] = ZIO.fail(new RuntimeException("managed-club fetch should not run"))

  private def managed(clubId: Long, slug: String): ClubRef = ClubRef(ClubId(clubId), Some(ClubSlug(slug)))

  private def isUsageError(e: Throwable): Boolean = e match {
    case c: CliError => c.exitCode == 2
    case _           => false
  }

  private def refuses(message: String)(e: Throwable): Boolean = isUsageError(e) && e.getMessage == message

  private val BlankClub = "--club names no club; pass a slug, or leave --club out"

  override def spec: Spec[Any, Any] = suite("TestClubResolver")(
    test("single: explicit --club wins over current_club") {
      ClubResolver.single(ClubChoice(Some("explicit"), None), Some("current")).map { s =>
        assertTrue(s.label == "explicit")
      }
    },
    test("single: falls back to current_club when --club is absent") {
      ClubResolver.single(ClubChoice(None, None), Some("current")).map { s =>
        assertTrue(s.label == "current")
      }
    },
    test("single: fails with exit 2 when neither is set") {
      ClubResolver.single(ClubChoice(None, None), None).either.map { r =>
        assertTrue(r.left.exists(_.exitCode == 2))
      }
    },
    // The label is what every message about this club says, so it reads as the normalised name rather than as typed.
    test("single: trims surrounding whitespace and labels by the normalised slug") {
      for {
        padded <- ClubResolver.single(ClubChoice(Some("  team-a  "), None), None)
        mixed  <- ClubResolver.single(ClubChoice(Some("Team-A"), None), None)
      } yield assertTrue(padded.label == "team-a", mixed.label == "team-a")
    },
    // `--club "$X"` with X unset names a club, or meant to, so falling back would act on another (#568).
    test("single: a blank --club is a usage error, not a fall back to current_club") {
      ZIO
        .foreach(List("", "   ")) { blank =>
          ClubResolver.single(ClubChoice(Some(blank), None), Some("current")).either
        }
        .map(results => assertTrue(results.forall(_.left.exists(refuses(BlankClub)))))
    },
    test("single: a blank --club beside --club-id is a usage error") {
      ClubResolver.single(ClubChoice(Some(""), Some(621L)), None).either.map { r =>
        assertTrue(r.left.exists(refuses(BlankClub)))
      }
    },
    test("single: a blank current_club counts as unset") {
      ClubResolver.single(ClubChoice(None, None), Some("  ")).either.map { r =>
        assertTrue(r.left.exists(refuses(ClubResolver.NoClubError)))
      }
    },
    // Pins the deliberate non-validation the auto-clear in `Dispatcher` exists to compensate for: an unmanaged (or
    // renamed-away) current_club resolves verbatim, so nothing here catches a club the user has stopped managing.
    test("single: returns an unmanaged current_club verbatim — it validates nothing") {
      ClubResolver.single(ClubChoice(None, None), Some("no-longer-managed")).map { s =>
        assertTrue(s.label == "no-longer-managed")
      }
    },
    test("single: an id:slug current_club carries the stable id (rename-proof target)") {
      ClubResolver.single(ClubChoice(None, None), Some("42:team-a")).map { t =>
        assertTrue(t.query == ClubQuery.ById(ClubId(42L)), t.label == "team-a")
      }
    },
    test("single: an explicit --club carries no id (freshly-typed slug)") {
      ClubResolver.single(ClubChoice(Some("team-a"), None), Some("42:current")).map { t =>
        assertTrue(t.query == ClubQuery.BySlug(ClubSlug(t.label)))
      }
    },
    test("single: a bare-slug current_club carries no id yet") {
      ClubResolver.single(ClubChoice(None, None), Some("team-a")).map { t =>
        assertTrue(t.query == ClubQuery.BySlug(ClubSlug(t.label)), t.label == "team-a")
      }
    },
    test("multi: an id:slug current_club carries the id") {
      ClubResolver.multi(
        fetchManaged = mustNotFetch,
        choice = ClubsChoice(Nil, None, all = false),
        currentClubOption = Some("7:team-a")
      ).map { cs =>
        assertTrue(cs.head.query == ClubQuery.ById(ClubId(7L)), cs.head.label == "team-a")
      }
    },
    test("multi: --all targets each managed club by its id, labelled by the name it holds now") {
      val fetched = ZIO.succeed(List(managed(11L, "m1"), managed(12L, "m2")))
      ClubResolver
        .multi(
          fetchManaged = fetched,
          choice = ClubsChoice(Nil, None, all = true),
          currentClubOption = Some("current")
        )
        .map { cs =>
          assertTrue(
            cs.toList == List(
              ClubTarget(ClubQuery.ById(ClubId(11L)), "m1"),
              ClubTarget(ClubQuery.ById(ClubId(12L)), "m2")
            )
          )
        }
    },
    // Left out, it would be skipped without a word; sent, the server says why it can't run (#385).
    test("multi: --all targets a managed club that holds no name by its id, labelled as club list shows it") {
      val fetched = ZIO.succeed(List(managed(11L, "m1"), ClubRef(ClubId(13L), None)))
      ClubResolver
        .multi(
          fetchManaged = fetched,
          choice = ClubsChoice(Nil, None, all = true),
          currentClubOption = None
        )
        .map(cs => assertTrue(cs.toList.last == ClubTarget(ClubQuery.ById(ClubId(13L)), "#13 (no known name)")))
    },
    test("multi: explicit list wins, without fetching managed clubs") {
      ClubResolver.multi(
        fetchManaged = mustNotFetch,
        choice = ClubsChoice(List("a", "b"), None, all = false),
        currentClubOption = Some("current")
      ).map { cs =>
        assertTrue(cs.map(t => t.label).toList == List("a", "b"))
      }
    },
    test("multi: falls back to current_club when no explicit clubs and not --all") {
      ClubResolver.multi(
        fetchManaged = mustNotFetch,
        choice = ClubsChoice(Nil, None, all = false),
        currentClubOption = Some("current")
      ).map { cs =>
        assertTrue(cs.map(t => t.label).toList == List("current"))
      }
    },
    test("multi: trims the spaces around each name") {
      ClubResolver.multi(
        fetchManaged = mustNotFetch,
        choice = ClubsChoice(List(" a ", "b "), None, all = false),
        currentClubOption = None
      ).map { cs =>
        assertTrue(cs.map(t => t.label).toList == List("a", "b"))
      }
    },
    // `mustNotFetch` proves a blank never widens to every managed club, nor asks for them.
    test("multi: a blank --club is a usage error, alone or beside --all or --club-id, and never fetches") {
      ZIO
        .foreach(List((false, None), (true, None), (false, Some(621L)))) { (all, clubIdOption) =>
          ClubResolver.multi(
            fetchManaged = mustNotFetch,
            choice = ClubsChoice(List(" "), clubIdOption, all = all),
            currentClubOption = Some("current")
          ).either
        }
        .map(results => assertTrue(results.forall(_.left.exists(refuses(BlankClub)))))
    },
    // Dropped, `--club "$A,$B"` with B unset would run for A alone and say nothing of the other.
    test("multi: a blank name among others is a usage error, not dropped") {
      ZIO
        .foreach(List(List("a", "", "b"), List("a", " "), List("", "b"))) { explicit =>
          ClubResolver.multi(
            fetchManaged = mustNotFetch,
            choice = ClubsChoice(explicit, None, all = false),
            currentClubOption = Some("current")
          ).either
        }
        .map { results =>
          assertTrue(results.forall(_.left.exists(refuses("--club has a blank name in its list; check the commas"))))
        }
    },
    // The guard fires before the fetch: `mustNotFetch` proves --all+--club is rejected without a network call.
    test("multi: --all together with explicit --club is rejected with exit 2") {
      ClubResolver.multi(
        fetchManaged = mustNotFetch,
        choice = ClubsChoice(List("a"), None, all = true),
        currentClubOption = Some("current")
      ).either.map { r =>
        assertTrue(r.left.exists(refuses(ClubResolver.BothError)))
      }
    },
    test("multi: --all with no managed clubs fails with exit 2") {
      ClubResolver.multi(
        fetchManaged = ZIO.succeed(Nil),
        choice = ClubsChoice(Nil, None, all = true),
        currentClubOption = Some("ignored")
      ).either.map { r =>
        assertTrue(r.left.exists(refuses(ClubResolver.NoManagedError)))
      }
    },
    test("multi: fails with exit 2 when nothing is resolvable") {
      ClubResolver.multi(
        fetchManaged = mustNotFetch,
        choice = ClubsChoice(Nil, None, all = false),
        currentClubOption = None
      ).either.map { r =>
        assertTrue(r.left.exists(isUsageError))
      }
    },
    // `--club-id` names the club outright, which is what settles a name several clubs have held. An id and a name are
    // two answers that can disagree, so passing both is refused rather than one quietly winning (#254).
    test("single: --club-id names the club on its own, labelled by its id, outranking current_club") {
      ClubResolver.single(ClubChoice(None, Some(621L)), Some("42:current")).map { t =>
        assertTrue(t.query == ClubQuery.ById(ClubId(621L)), t.label == "#621")
      }
    },
    test("single: --club-id together with --club is a usage error") {
      ClubResolver.single(ClubChoice(Some("was-shared"), Some(621L)), None).either.map { r =>
        assertTrue(r.left.exists(e => e.exitCode == 2 && e.message == ClubResolver.ClubIdError))
      }
    },
    test("multi: --club-id is one target, and never fetches the managed set") {
      ClubResolver.multi(
        fetchManaged = mustNotFetch,
        choice = ClubsChoice(Nil, Some(621L), all = false),
        currentClubOption = Some("42:current")
      ).map { cs =>
        assertTrue(cs.head.query == ClubQuery.ById(ClubId(621L)), cs.size == 1)
      }
    },
    test("multi: --club-id with --club or with --all is a usage error, and never fetches") {
      for {
        withClub <- ClubResolver.multi(
          fetchManaged = mustNotFetch,
          choice = ClubsChoice(List("a"), Some(621L), all = false),
          currentClubOption = None
        ).either
        withAll <- ClubResolver.multi(
          fetchManaged = mustNotFetch,
          choice = ClubsChoice(Nil, Some(621L), all = true),
          currentClubOption = None
        ).either
      } yield assertTrue(
        withClub.left.exists(refuses(ClubResolver.ClubIdError)),
        withAll.left.exists(refuses(ClubResolver.ClubIdAllError))
      )
    },
    // Pasted from a browser (#750). `TestTypedName` has the forms an address takes.
    test("a club can be given as its page's address, alone, in a list or as an operand") {
      val address = "https://www.chess.com/club/Team-A"
      val teamA   = ClubTarget(ClubQuery.BySlug(ClubSlug("team-a")), "team-a")
      val teamB   = ClubTarget(ClubQuery.BySlug(ClubSlug("team-b")), "team-b")
      for {
        single  <- ClubResolver.single(ClubChoice(Some(address), None), None)
        named   <- ClubResolver.named(explicit = List("team-b", address), clubIdOption = None)
        operand <- ClubResolver.operand(slugOption = Some(address), clubIdOption = None)
        multi <- ClubResolver.multi(
          fetchManaged = mustNotFetch,
          choice = ClubsChoice(List(address, "team-b"), None, all = false),
          currentClubOption = None
        )
      } yield assertTrue(
        single == teamA,
        named.map(_.toList).contains(List(teamB, teamA)),
        operand == teamA,
        multi.toList == List(teamA, teamB)
      )
    },
    test("an address of something else is a usage error, and one in a list refuses the whole list") {
      val player     = "https://www.chess.com/member/alice"
      val refusal    = s"'$player' is a player's page, not a club's, which is https://www.chess.com/club/<slug>"
      val oneOfThree = List("team-a", player, "team-b")
      for {
        single  <- ClubResolver.single(ClubChoice(Some(player), None), Some("current")).either
        named   <- ClubResolver.named(explicit = oneOfThree, clubIdOption = None).either
        operand <- ClubResolver.operand(slugOption = Some(player), clubIdOption = None).either
        multi <- ClubResolver.multi(
          fetchManaged = mustNotFetch,
          choice = ClubsChoice(oneOfThree, None, all = false),
          currentClubOption = Some("current")
        ).either
      } yield assertTrue(
        single.left.exists(refuses(refusal)),
        named.left.exists(refuses(refusal)),
        operand.left.exists(refuses(refusal)),
        multi.left.exists(refuses(refusal))
      )
    },
    // `schedule add` takes a club only for the kinds that run against one, so no club is an answer, not a usage error.
    test("optional: names a club by --club or --club-id, and nothing at all is no club rather than current_club") {
      for {
        bySlug  <- ClubResolver.optional(ClubChoice(Some(" Team-A "), None))
        byId    <- ClubResolver.optional(ClubChoice(None, Some(621L)))
        neither <- ClubResolver.optional(ClubChoice(None, None))
        both    <- ClubResolver.optional(ClubChoice(Some("team-a"), Some(621L))).either
      } yield assertTrue(
        bySlug.map(_.query).contains(ClubQuery.BySlug(ClubSlug("team-a"))),
        byId.map(_.query).contains(ClubQuery.ById(ClubId(621L))),
        neither.isEmpty,
        both.left.exists(refuses(ClubResolver.ClubIdError))
      )
    },
    // With no current_club to fall back to, dropping a blank --club would schedule a club-scoped job against no club.
    test("optional: a blank --club is a usage error, not the absence of one") {
      ClubResolver.optional(ClubChoice(Some("  "), None)).either.map { r =>
        assertTrue(r.left.exists(refuses(BlankClub)))
      }
    },
    // `admin club-data`, where no club means every known one.
    test("named: takes several slugs or one --club-id, and nothing at all is no club rather than current_club") {
      for {
        bySlug  <- ClubResolver.named(explicit = List("team-a", "Team-B"), clubIdOption = None)
        byId    <- ClubResolver.named(explicit = Nil, clubIdOption = Some(621L))
        neither <- ClubResolver.named(explicit = Nil, clubIdOption = None)
        both    <- ClubResolver.named(explicit = List("team-a"), clubIdOption = Some(621L)).either
        blank   <- ClubResolver.named(explicit = List(""), clubIdOption = None).either
      } yield assertTrue(
        bySlug.map(_.map(_.query).toList)
          .contains(List(ClubQuery.BySlug(ClubSlug("team-a")), ClubQuery.BySlug(ClubSlug("team-b")))),
        byId.map(_.map(_.query).toList).contains(List(ClubQuery.ById(ClubId(621L)))),
        neither.isEmpty,
        both.left.exists(refuses(ClubResolver.ClubIdError)),
        blank.left.exists(refuses(BlankClub))
      )
    },
    test("operand: club add/remove/show take exactly one slug or --club-id, never current_club") {
      for {
        bySlug <- ClubResolver.operand(slugOption = Some("team-a"), clubIdOption = None)
        byId   <- ClubResolver.operand(slugOption = None, clubIdOption = Some(621L))
        none   <- ClubResolver.operand(slugOption = Some(" "), clubIdOption = None).either
        both   <- ClubResolver.operand(slugOption = Some("team-a"), clubIdOption = Some(621L)).either
      } yield assertTrue(
        bySlug.query == ClubQuery.BySlug(ClubSlug("team-a")),
        byId.query == ClubQuery.ById(ClubId(621L)),
        none.left.exists(refuses(ClubResolver.NoOperandError)),
        both.left.exists(refuses(ClubResolver.OperandIdError))
      )
    },
    test("operand: a blank slug beside --club-id is a usage error") {
      ClubResolver.operand(slugOption = Some(" "), clubIdOption = Some(621L)).either.map { r =>
        assertTrue(r.left.exists(refuses(ClubResolver.BlankOperandError)))
      }
    }
  )
}
