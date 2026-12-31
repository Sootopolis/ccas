package ccas.analysis.apps

import java.time.Instant

import com.augustnagro.magnum.sql
import zio.{RIO, ZEnvironment, ZIO}
import zio.http.{handler, long, string, Method, Request, Response, Routes}
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault}

import ccas.analysis.apps.recruitment.RecruitmentTestSupport.{
  apiClubJson,
  apiDailyMatchJson,
  apiPlayerClubsJson,
  fakeChessComClient
}
import ccas.analysis.tables.{Club, ClubAdmin, ClubMatchRef, ClubName, Player, Tables}
import ccas.api.misc.enums.PlayerStatusCategory
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug, PlayerId, Username}
import ccas.utils.client.TestChessComClientSupport
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient, TestDbCleanup}
import ccas.utils.sql.PostgresClient.connectZIO

object TestClubSlugRenameResolver extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = (suite("TestClubSlugRenameResolver")(
    suite("resolveOrFetch")(
      happyPathLocalHit,
      coldDiscoveryFetchesAndPersists,
      fourOhFourReturnsNone
    ),
    suite("resolveAndPersist without a caller's hint")(
      formerNameRecoversToItsClub,
      formerNameRefusesAnotherClub,
      formerNameOfNamelessClubRecovers
    ),
    suite("resolveAndPersist tier C (admin-clubs lookup)")(
      tierCHitFromAdminClubs,
      tierCMissAllAdminsChurned,
      tierCEmptyAdminListReturnsNone,
      tierCSkipsAdminHoldingNoName,
      tierCSkipsClosedAdminUsername,
      tierCSkipsSlugsAlreadyKnownToDb,
      tierCFindsANameRecordedMeanwhile,
      tierCAdvancesPastAdminWhose404s,
      tierCNoOpWithoutHint
    ),
    suite("slugFromMatchRef (tier B)")(
      slugFromMatchRefRejectsABoardNamingNoClub
    )
  ) @@ TestAspect.before(resetTables)).provideShared(
    FreshSchemaLayer(schema = "test_club_slug_rename_resolver", onInit = Tables.ensureTables)
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock

  private val resetTables: RIO[PostgresClient, Unit] =
    TestDbCleanup.clearApiCache *> TestDbCleanup.clearClub *> TestDbCleanup.clearPlayer

  private val t0 = Instant.parse("2025-01-01T00:00:00Z")

  private def insertPlayer(pid: PlayerId, username: String): RIO[PostgresClient, Unit] =
    Player.insertIfNew(Player(pid, t0, Username(username), PlayerStatusCategory.Active, None, t0)).unit

  private def insertClosedPlayer(pid: PlayerId, username: String): RIO[PostgresClient, Unit] =
    Player.insertIfNew(Player(pid, t0, Username(username), PlayerStatusCategory.Closed, None, t0)).unit

  private def insertAdmin(clubId: ClubId, playerId: PlayerId): RIO[PostgresClient, Unit] =
    ClubAdmin.addForClub(clubId, Set(playerId)).unit

  // A club local history knows by `former-f`, now called `current-f`: only `club_name` can derive a hint for it.
  private val formerId = ClubId(901_010)
  private val renamedAway = for {
    _ <- Club.upsert(Club(formerId, t0, ClubSlug("former-f"), "Former", None, None, None, None))
    _ <- Club.upsert(Club(formerId, t0, ClubSlug("current-f"), "Former", None, None, None, None))
  } yield ()

  private def formerNameRecoversToItsClub =
    test("a former name derives its club from club_name, so Tier A recovers the name it holds now") {
      val responses = Map("club/current-f" -> apiClubJson(ClubId.unwrap(formerId), "current-f"))
      for {
        _      <- renamedAway
        client <- fakeChessComClient(responses)
        result <- ClubSlugRenameResolver.resolveAndPersist(client, ClubSlug("former-f"), None)
      } yield assertTrue(result.map(_.slug).contains(ClubSlug("current-f")))
    }

  // The derived hint is what the candidate came from, so it is what the candidate must answer as.
  private def formerNameRefusesAnotherClub =
    test("a candidate derived from a former name is refused when another club now answers to it") {
      val stranger  = ClubId(901_011)
      val responses = Map("club/current-f" -> apiClubJson(ClubId.unwrap(stranger), "current-f"))
      for {
        _         <- renamedAway
        client    <- fakeChessComClient(responses)
        result    <- ClubSlugRenameResolver.resolveAndPersist(client, ClubSlug("former-f"), None)
        persisted <- Club.selectId(stranger)
      } yield assertTrue(result.isEmpty, persisted.isEmpty)
    }

  // Tier A has no name to offer for a club holding none, so the hint matters only for the tiers that ask Chess.com.
  private def formerNameOfNamelessClubRecovers =
    test("a former name of a club holding none derives that club, so Tier C recovers the name it answers to now") {
      val namelessId = ClubId(901_020)
      val adminPid   = PlayerId(901_120)
      val adminName  = "nameless-admin"
      val responses = Map(
        s"player/$adminName/clubs" -> apiPlayerClubsJson(List("fresh-n")),
        "club/fresh-n"             -> apiClubJson(ClubId.unwrap(namelessId), "fresh-n")
      )
      for {
        _       <- Club.upsert(Club(namelessId, t0, ClubSlug("former-n"), "Nameless", None, None, None, None))
        _       <- Club.upsert(Club(namelessId, t0, ClubSlug("taken-n"), "Nameless", None, None, None, None))
        _       <- Club.upsert(Club(ClubId(901_021), t0, ClubSlug("taken-n"), "Taker", None, None, None, None))
        _       <- insertPlayer(adminPid, adminName)
        _       <- insertAdmin(namelessId, adminPid)
        client  <- fakeChessComClient(responses)
        result  <- ClubSlugRenameResolver.resolveAndPersist(client, ClubSlug("former-n"), None)
        current <- ClubName.selectCurrentName(namelessId)
      } yield assertTrue(result.map(_.slug).contains(ClubSlug("fresh-n")), current.contains(ClubSlug("fresh-n")))
    }

  private def fetchFailureCountFor(urlSubstring: String): RIO[PostgresClient, Long] =
    connectZIO {
      sql"SELECT COUNT(*) FROM api_fetch_failure WHERE url LIKE ${"%" + urlSubstring + "%"}"
        .query[Long].run().head
    }

  // --- resolveOrFetch suite ---

  private def happyPathLocalHit = test("local hit: returns clubId without HTTP") {
    val clubId = ClubId(901_001)
    val slug   = ClubSlug("locally-known")
    for {
      _ <- Club.upsert(Club(clubId, t0, slug, "Local", None, None, None, None))
      // No HTTP routes registered — any API call would 404.
      client <- fakeChessComClient(Map.empty)
      result <- ClubSlugRenameResolver.resolveOrFetch(client, slug)
    } yield assertTrue(result.contains(clubId))
  }

  private def coldDiscoveryFetchesAndPersists = test("cold discovery: fetches, persists, returns clubId") {
    val clubId    = ClubId(901_002)
    val slug      = ClubSlug("first-time")
    val responses = Map(s"club/${slug.value}" -> apiClubJson(ClubId.unwrap(clubId), slug.value))
    for {
      client    <- fakeChessComClient(responses)
      result    <- ClubSlugRenameResolver.resolveOrFetch(client, slug)
      persisted <- ClubName.selectCurrentHolder(slug)
    } yield assertTrue(result.contains(clubId), persisted.exists(_.clubId == clubId))
  }

  private def fourOhFourReturnsNone =
    test("404 + no Club row: returns None (recovery not wired through this entry point)") {
      val slug = ClubSlug("never-existed")
      for {
        client <- fakeChessComClient(Map.empty)
        result <- ClubSlugRenameResolver.resolveOrFetch(client, slug)
      } yield assertTrue(result.isEmpty)
    }

  // --- Tier C suite ---

  private def tierCHitFromAdminClubs =
    test("Tier C: admin's club list yields a slug whose ApiClub.clubId matches the hint → returns fresh slug") {
      val clubId    = ClubId(902_001)
      val staleSlug = ClubSlug("tier-c-stale")
      val freshSlug = ClubSlug("tier-c-fresh")
      val adminPid  = PlayerId(902_101)
      val adminName = "tier-c-admin"
      val responses = Map(
        s"player/$adminName/clubs" -> apiPlayerClubsJson(List(freshSlug.value)),
        s"club/${freshSlug.value}" -> apiClubJson(ClubId.unwrap(clubId), freshSlug.value)
      )
      for {
        _       <- Club.upsert(Club(clubId, t0, staleSlug, "Old Name", None, None, None, None))
        _       <- insertPlayer(adminPid, adminName)
        _       <- insertAdmin(clubId, adminPid)
        client  <- fakeChessComClient(responses)
        result  <- ClubSlugRenameResolver.resolveAndPersist(client, staleSlug, Some(clubId))
        updated <- Club.selectId(clubId)
      } yield assertTrue(
        result.exists(r => r.slug == freshSlug && r.api.clubId == clubId),
        updated.exists(_.slug == freshSlug)
      )
    }

  private def tierCMissAllAdminsChurned =
    test("Tier C: no admin's clubs list contains a slug matching the hint → None") {
      val clubId    = ClubId(902_002)
      val staleSlug = ClubSlug("tier-c-no-match")
      val otherSlug = ClubSlug("unrelated-club")
      val adminPid  = PlayerId(902_102)
      val adminName = "lonely-admin"
      // Admin belongs to `unrelated-club` whose ApiClub returns a different clubId → no match.
      val responses = Map(
        s"player/$adminName/clubs" -> apiPlayerClubsJson(List(otherSlug.value)),
        s"club/${otherSlug.value}" -> apiClubJson(ClubId.unwrap(ClubId(999_999)), otherSlug.value)
      )
      for {
        _      <- Club.upsert(Club(clubId, t0, staleSlug, "Stale", None, None, None, None))
        _      <- insertPlayer(adminPid, adminName)
        _      <- insertAdmin(clubId, adminPid)
        client <- fakeChessComClient(responses)
        result <- ClubSlugRenameResolver.resolveAndPersist(client, staleSlug, Some(clubId))
      } yield assertTrue(result.isEmpty)
    }

  private def tierCEmptyAdminListReturnsNone =
    test("Tier C: no ClubAdmin rows for the club → None (no HTTP fan-out)") {
      val clubId    = ClubId(902_003)
      val staleSlug = ClubSlug("tier-c-empty-admins")
      // No routes — any HTTP call would 404, proving the tier didn't fan out.
      for {
        _      <- Club.upsert(Club(clubId, t0, staleSlug, "No Admins", None, None, None, None))
        client <- fakeChessComClient(Map.empty)
        result <- ClubSlugRenameResolver.resolveAndPersist(client, staleSlug, Some(clubId))
      } yield assertTrue(result.isEmpty)
    }

  // #254 step 5b: an admin holding no name — what the `_stale_<id>` tombstone used to mark — still stores the name it
  // lost, so asking under it would ask about the player that took it.
  private def tierCSkipsAdminHoldingNoName =
    test("Tier C: an admin holding no name is skipped without an HTTP call; another admin still resolves") {
      val clubId      = ClubId(902_004)
      val staleSlug   = ClubSlug("tier-c-nameless")
      val freshSlug   = ClubSlug("tier-c-nameless-fresh")
      val namelessPid = PlayerId(902_201)
      val livePid     = PlayerId(902_202)
      val takerPid    = PlayerId(902_203)
      val livename    = "live-admin"
      val lostName    = "lost-admin"
      val responses = Map(
        s"player/$livename/clubs"  -> apiPlayerClubsJson(List(freshSlug.value)),
        s"club/${freshSlug.value}" -> apiClubJson(ClubId.unwrap(clubId), freshSlug.value)
      )
      for {
        _      <- Club.upsert(Club(clubId, t0, staleSlug, "TS Test", None, None, None, None))
        _      <- insertPlayer(namelessPid, lostName)
        _      <- insertPlayer(takerPid, lostName)
        _      <- insertPlayer(livePid, livename)
        _      <- insertAdmin(clubId, namelessPid)
        _      <- insertAdmin(clubId, livePid)
        client <- fakeChessComClient(responses)
        result <- ClubSlugRenameResolver.resolveAndPersist(client, staleSlug, Some(clubId))
        // No `api_fetch_failure` row should reference the lost name's URL — proves Tier C never asked under it.
        lostNameFailures <- fetchFailureCountFor(s"player/$lostName")
      } yield assertTrue(
        result.exists(_.slug == freshSlug),
        lostNameFailures == 0L
      )
    }

  private def tierCSkipsClosedAdminUsername =
    test("Tier C: closed admin row is skipped without an HTTP call; another admin still resolves") {
      val clubId     = ClubId(902_008)
      val staleSlug  = ClubSlug("tier-c-closed")
      val freshSlug  = ClubSlug("tier-c-closed-fresh")
      val closedPid  = PlayerId(902_501)
      val livePid    = PlayerId(902_502)
      val closedName = "closed-admin"
      val liveName   = "live-admin-c"
      val responses = Map(
        s"player/$liveName/clubs"  -> apiPlayerClubsJson(List(freshSlug.value)),
        s"club/${freshSlug.value}" -> apiClubJson(ClubId.unwrap(clubId), freshSlug.value)
      )
      for {
        _              <- Club.upsert(Club(clubId, t0, staleSlug, "Closed Admin Test", None, None, None, None))
        _              <- insertClosedPlayer(closedPid, closedName)
        _              <- insertPlayer(livePid, liveName)
        _              <- insertAdmin(clubId, closedPid)
        _              <- insertAdmin(clubId, livePid)
        client         <- fakeChessComClient(responses)
        result         <- ClubSlugRenameResolver.resolveAndPersist(client, staleSlug, Some(clubId))
        closedFailures <- fetchFailureCountFor(s"player/$closedName")
      } yield assertTrue(
        result.exists(_.slug == freshSlug),
        closedFailures == 0L
      )
    }

  private def tierCSkipsSlugsAlreadyKnownToDb =
    test(
      "Tier C: candidate slugs already present in the Club table are skipped (would otherwise verify an unrelated club)"
    ) {
      val targetClubId = ClubId(902_005)
      val knownClubId  = ClubId(902_006)
      val staleSlug    = ClubSlug("tier-c-known-skip")
      val knownSlug    = ClubSlug("admin-other-known-club")
      val freshSlug    = ClubSlug("tier-c-known-skip-fresh")
      val adminPid     = PlayerId(902_301)
      val adminName    = "shared-admin"
      // Admin belongs to BOTH the known-club (already in DB; should be skipped) AND the renamed club (freshSlug).
      // If the resolver fetched the known slug, no `api_fetch_failure` row would still appear (200 OK), but the
      // primary correctness signal is that the result is the rename, not a false None.
      val responses = Map(
        s"player/$adminName/clubs" -> apiPlayerClubsJson(List(knownSlug.value, freshSlug.value)),
        s"club/${knownSlug.value}" -> apiClubJson(ClubId.unwrap(knownClubId), knownSlug.value),
        s"club/${freshSlug.value}" -> apiClubJson(ClubId.unwrap(targetClubId), freshSlug.value)
      )
      for {
        _      <- Club.upsert(Club(targetClubId, t0, staleSlug, "Stale", None, None, None, None))
        _      <- Club.upsert(Club(knownClubId, t0, knownSlug, "Known", None, None, None, None))
        _      <- insertPlayer(adminPid, adminName)
        _      <- insertAdmin(targetClubId, adminPid)
        client <- fakeChessComClient(responses)
        result <- ClubSlugRenameResolver.resolveAndPersist(client, staleSlug, Some(targetClubId))
      } yield assertTrue(result.exists(_.slug == freshSlug))
    }

  // Two clubs that swap names and are refreshed together: each one's refresh records the other's new name.
  private def tierCFindsANameRecordedMeanwhile =
    test("Tier C: the club's new name is found though another job records it during the look-up") {
      val clubId              = ClubId(901_020)
      val adminId             = PlayerId(901_021)
      def named(slug: String) = Club(clubId, t0, ClubSlug(slug), "Swapped", None, None, None, None)
      for {
        pgClient <- ZIO.service[PostgresClient]
        _        <- Club.upsert(named("before-swap"))
        _        <- insertPlayer(adminId, "swap-admin")
        _        <- insertAdmin(clubId, adminId)
        routes = Routes(
          Method.GET / "pub" / "player" / string("username") / "clubs" -> handler { (_: String, _: Request) =>
            Club.upsert(named("after-swap")).provideEnvironment(ZEnvironment(pgClient)).orDie
              .as(Response.json(apiPlayerClubsJson(List("after-swap"))))
          },
          Method.GET / "pub" / "club" / string("slug") -> handler { (slug: String, _: Request) =>
            Response.json(apiClubJson(ClubId.unwrap(clubId), slug))
          }
        )
        client <- TestChessComClientSupport.fakeClient(routes)
        found  <- ClubSlugRenameResolver.resolveAndPersist(client, ClubSlug("before-swap"), Some(clubId))
      } yield assertTrue(found.exists(_.slug == ClubSlug("after-swap")))
    }

  private def tierCAdvancesPastAdminWhose404s =
    test("Tier C: first admin's /clubs 404s → moves to next admin and resolves") {
      val clubId    = ClubId(902_007)
      val staleSlug = ClubSlug("tier-c-skip-404")
      val freshSlug = ClubSlug("tier-c-skip-404-fresh")
      val gonePid   = PlayerId(902_401)
      val livePid   = PlayerId(902_402)
      val goneName  = "gone-admin"
      val liveName  = "still-here-admin"
      // gone-admin gets no /clubs route → 404. live-admin returns the rename.
      val responses = Map(
        s"player/$liveName/clubs"  -> apiPlayerClubsJson(List(freshSlug.value)),
        s"club/${freshSlug.value}" -> apiClubJson(ClubId.unwrap(clubId), freshSlug.value)
      )
      for {
        _ <- Club.upsert(Club(clubId, t0, staleSlug, "Stale", None, None, None, None))
        _ <- insertPlayer(gonePid, goneName)
        _ <- insertPlayer(livePid, liveName)
        _ <- insertAdmin(clubId, gonePid)
        _ <- insertAdmin(clubId, livePid)
        // failures gates `/pub/player/$user/*` to 404 unconditionally.
        client <- fakeChessComClient(responses = responses, failures = Set(goneName))
        result <- ClubSlugRenameResolver.resolveAndPersist(client, staleSlug, Some(clubId))
      } yield assertTrue(result.exists(_.slug == freshSlug))
    }

  private def tierCNoOpWithoutHint =
    test("Tier C: no clubIdHint AND stale slug not in Club table → no admin fan-out, returns None") {
      // deriveHint resolves no club for the slug → effectiveHint = None → Tier C bails immediately.
      val staleSlug = ClubSlug("orphan-stale")
      for {
        client <- fakeChessComClient(Map.empty)
        result <- ClubSlugRenameResolver.resolveAndPersist(client, staleSlug, None)
      } yield assertTrue(result.isEmpty)
    }

  // A board that names no club is a malformed response, not "no rename to be had": Tier B must see the difference,
  // since its answer to absence is to move on quietly (ADR 0019).
  private def slugFromMatchRefRejectsABoardNamingNoClub =
    test("slugFromMatchRef fails when the board's team URL names no club") {
      val club    = Club(ClubId(240), t0, ClubSlug("board-says-nothing"), "Boardless", None, None, None, None)
      val matchId = ClubMatchId(9610)
      val matchJson = apiDailyMatchJson(
        matchId = ClubMatchId.unwrap(matchId),
        team1Club = "renamed-club",
        team2Club = "opponent-club",
        team1Players = List(("p1", 1)),
        team2Players = List(("p2", 1))
      ).replace("https://api.chess.com/pub/club/renamed-club", "https://api.chess.com")
      val routes = Routes(
        Method.GET / "pub" / "match" / long("matchId") -> handler((_: Long, _: Request) => Response.json(matchJson))
      )
      for {
        _ <- Club.upsert(club)
        _ <- ClubMatchRef.upsert(ClubMatchRef(clubId = club.clubId, matchId = matchId, isLive = false, isTeam1 = true))
        client <- TestChessComClientSupport.fakeClient(routes)
        result <- ClubSlugRenameResolver.slugFromMatchRef(club.clubId, client).either
      } yield assertTrue(result.left.exists(_.isInstanceOf[IllegalArgumentException]))
    }
}
