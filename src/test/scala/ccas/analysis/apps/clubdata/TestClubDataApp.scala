package ccas.analysis.apps.clubdata

import java.time.Instant

import zio.{LogLevel, NonEmptyChunk, Ref, RIO, UIO, ZEnvironment, ZIO, ZLayer}
import zio.http.*
import zio.json.*
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault, ZTestLogger}

import ccas.analysis.apps.{ClubQuery, TestTimes}
import ccas.analysis.apps.recruitment.RecruitmentTestSupport.{
  apiClubJson,
  apiClubMatchesJson,
  apiDailyMatchJson,
  apiPlayerJson,
  emptyClubMatchesJson
}
import ccas.analysis.tables.*
import ccas.api.club.ApiClubMatches
import ccas.api.misc.enums.{ClubMatchStatus, PlayerStatusCategory, TimeClass}
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug, PlayerId, Username}
import ccas.api.player.ApiPlayer
import ccas.utils.ProgressDisplay
import ccas.utils.client.{BodyStore, ChessComClient, TestChessComClientSupport}
import ccas.utils.client.TestChessComClientSupport.{clientWithOutage, isOutage, networkDownClient, serverErrorClient}
import ccas.utils.errors.NotFoundException
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient, TestDbCleanup}

object TestClubDataApp extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = suite("TestClubDataApp")(
    suiteRefreshClub,
    suiteLatestMatchDate,
    suiteNetworkOutage,
    suiteRefreshNamed,
    suiteResolveAndPersistAdmins
  ).provideShared(
    FreshSchemaLayer(schema = "test_club_data_app", onInit = Tables.ensureTables),
    ZLayer.succeed(ProgressDisplay.make(enabled = false))
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock

  // ==========================================================================
  // Suite: refreshClub rename-404 recovery
  // ==========================================================================

  private val stuckClubId = ClubId(9000)
  private val oldSlug     = ClubSlug("old-slug")
  private val newSlug     = ClubSlug("new-slug")
  private val refMatchId  = ClubMatchId(9_999_001)

  private val reportedNotFoundBody = """{"code": 0, "message": "Club \"old-slug\" not found."}"""
  private val transientNotFoundBody =
    """{"code": 3024, "message": "An internal error has occurred. Please contact admin."}"""

  /** Wipes the tables touched by the refreshClub and resolveAndPersistAdmins tests so each case starts from a clean
    * slate.
    */
  private val clearTables: ZIO[PostgresClient, Throwable, Unit] =
    TestDbCleanup.clearClub *> TestDbCleanup.clearPlayer

  private val seedCreated      = Instant.parse("2024-01-01T00:00:00Z")
  private val seedMatchStart   = Instant.parse("2024-06-01T00:00:00Z")
  private val seedMatchEnd     = Instant.parse("2024-06-30T00:00:00Z")
  private val seedMatchFetched = Instant.parse("2024-07-01T00:00:00Z")

  /** Seeds a stale club. `withInferredRef` seeds a `club_match` row (tier-2 synthesis source for `findOrInfer`);
    * `withExplicitRef` seeds a `club_match_ref` row directly (tier-1 source). Independent flags — either, both, or
    * neither can be set.
    */
  private def seedStaleClub(
    clubId: ClubId,
    slug: ClubSlug,
    withInferredRef: Boolean,
    withExplicitRef: Boolean
  ): ZIO[PostgresClient, Throwable, Unit] =
    for {
      _ <- Club.upsert(Club(clubId, seedCreated, slug, "Stale Club", None, None, None))
      _ <- ZIO.whenDiscard(withInferredRef) {
        ClubMatch.upsert(
          ClubMatch(
            matchId = refMatchId,
            name = s"Match ${ClubMatchId.unwrap(refMatchId)}",
            status = ClubMatchStatus.Finished,
            timeClass = TimeClass.Daily,
            startTime = Some(seedMatchStart),
            endTime = Some(seedMatchEnd),
            boards = 1,
            team1ClubIdOption = Some(clubId),
            team1ScoreX2 = 20,
            team2ClubIdOption = None,
            team2ScoreX2 = 10,
            fetchedAt = seedMatchFetched,
            processedBodyHash = None
          )
        )
      }
      _ <- ZIO.whenDiscard(withExplicitRef) {
        ClubMatchRef.upsert(ClubMatchRef(clubId = clubId, matchId = refMatchId, isLive = false, isTeam1 = true))
      }
    } yield ()

  private def fakeClient(
    responses: Map[String, String],
    profileFailureStatus: Status = Status.NotFound,
    profileFailureBody: String = reportedNotFoundBody,
    clubMatches: String = emptyClubMatchesJson,
    matchesFailure: Option[(Status, String)] = None,
    playerFailures: Map[String, (Status, String)] = Map.empty
  ): RIO[PostgresClient & BodyStore, ChessComClient] = {
    val routes: Routes[Any, Response] = Routes(
      Method.GET / "pub" / "club" / string("slug") / "matches" -> handler { (_: String, _: Request) =>
        matchesFailure match {
          case Some((status, body)) => Response.json(body).copy(status = status)
          case None                 => Response.json(clubMatches)
        }
      },
      Method.GET / "pub" / "club" / string("slug") -> handler { (slug: String, _: Request) =>
        responses.get(s"club/$slug") match {
          case Some(json) => Response.json(json)
          case None       => Response.json(profileFailureBody).copy(status = profileFailureStatus)
        }
      },
      Method.GET / "pub" / "match" / long("matchId") -> handler { (matchId: Long, _: Request) =>
        responses.get(s"match/$matchId") match {
          case Some(json) => Response.json(json)
          case None       => Response.json(reportedNotFoundBody).copy(status = Status.NotFound)
        }
      },
      Method.GET / "pub" / "player" / string("username") -> handler { (username: String, _: Request) =>
        playerFailures.get(username) match {
          case Some((status, body)) => Response.json(body).copy(status = status)
          case None =>
            responses.get(s"player/$username")
              .fold(Response.json(reportedNotFoundBody).copy(status = Status.NotFound))(Response.json(_))
        }
      }
    )
    TestChessComClientSupport.fakeClient(routes)
  }

  // Every club, counted as it went, without the job's verdict on a run that refreshed none.
  private def runRefresh(client: ChessComClient): RIO[ProgressDisplay & PostgresClient, ClubDataApp.RefreshResult] =
    for {
      xa     <- ZIO.service[PostgresClient]
      logger <- ZIO.service[ProgressDisplay]
      clubs  <- Club.selectAll
      result <- ClubDataApp.refreshClubs(clubs).provideEnvironment(ZEnvironment(client, xa, logger))
    } yield result

  private def suiteRefreshClub = suite("refreshClub rename-404 recovery")(
    test("404 + match ref with new slug → rediscovers, retries, and persists new slug") {
      val matchJson = apiDailyMatchJson(
        matchId = ClubMatchId.unwrap(refMatchId),
        team1Club = newSlug.value,
        team2Club = "opponent-club",
        team1Players = List(("alice", 1)),
        team2Players = List(("bob", 1))
      )
      val responses = Map(
        s"club/${newSlug.value}"                   -> apiClubJson(ClubId.unwrap(stuckClubId), newSlug.value),
        s"match/${ClubMatchId.unwrap(refMatchId)}" -> matchJson
      )
      for {
        _       <- clearTables
        _       <- seedStaleClub(clubId = stuckClubId, slug = oldSlug, withInferredRef = true, withExplicitRef = false)
        client  <- fakeClient(responses)
        result  <- runRefresh(client)
        updated <- Club.selectId(stuckClubId)
        // Verify the tier-2 synthesis was promoted to an explicit `club_match_ref` row by `findOrInfer`.
        promoted <- ClubMatchRef.selectId(stuckClubId)
      } yield assertTrue(
        result.clubsProcessed == 1,
        result.clubsFailed == 0,
        updated.exists(_.slug == newSlug),
        updated.exists(_.fetchedAt.isDefined),
        promoted.exists(_.matchId == refMatchId)
      )
    },
    // Regression: production `mkr-community` had a `club_match_ref` row but no `club_match` row; before the
    // `ClubMatchRef.findOrInfer` fix, Tier B's `slugFromMatchRef` consulted only `club_match` (via
    // `ClubMatch.inferClubMatchRef`) and the rename recovery never fired.
    test(
      "404 + explicit club_match_ref only (no club_match row) → rediscovers via tier 1, retries, persists new slug"
    ) {
      val matchJson = apiDailyMatchJson(
        matchId = ClubMatchId.unwrap(refMatchId),
        team1Club = newSlug.value,
        team2Club = "opponent-club",
        team1Players = List(("alice", 1)),
        team2Players = List(("bob", 1))
      )
      val responses = Map(
        s"club/${newSlug.value}"                   -> apiClubJson(ClubId.unwrap(stuckClubId), newSlug.value),
        s"match/${ClubMatchId.unwrap(refMatchId)}" -> matchJson
      )
      for {
        _       <- clearTables
        _       <- seedStaleClub(clubId = stuckClubId, slug = oldSlug, withInferredRef = false, withExplicitRef = true)
        client  <- fakeClient(responses)
        result  <- runRefresh(client)
        updated <- Club.selectId(stuckClubId)
      } yield assertTrue(
        result.clubsProcessed == 1,
        result.clubsFailed == 0,
        updated.exists(_.slug == newSlug),
        updated.exists(_.fetchedAt.isDefined)
      )
    },
    test("404 + no match ref → counted as not found, fetched_at untouched") {
      for {
        _      <- clearTables
        _      <- seedStaleClub(clubId = stuckClubId, slug = oldSlug, withInferredRef = false, withExplicitRef = false)
        client <- fakeClient(Map.empty) // old-slug 404s, no match ref to recover
        result <- runRefresh(client)
        unchanged <- Club.selectId(stuckClubId)
      } yield assertTrue(
        result.clubsProcessed == 1,
        result.clubsFailed == 0,
        result.clubsNotFound == 1,
        unchanged.exists(_.slug == oldSlug),
        unchanged.exists(_.fetchedAt.isEmpty)
      )
    },
    test("404 + match ref returns same slug → no retry, counted as not found") {
      val matchJson = apiDailyMatchJson(
        matchId = ClubMatchId.unwrap(refMatchId),
        team1Club = oldSlug.value, // ref points back at the same stale slug
        team2Club = "opponent-club",
        team1Players = List(("alice", 1)),
        team2Players = List(("bob", 1))
      )
      val responses = Map(
        s"match/${ClubMatchId.unwrap(refMatchId)}" -> matchJson
      )
      for {
        _      <- clearTables
        _      <- seedStaleClub(clubId = stuckClubId, slug = oldSlug, withInferredRef = true, withExplicitRef = false)
        client <- fakeClient(responses)
        result <- runRefresh(client)
        unchanged <- Club.selectId(stuckClubId)
      } yield assertTrue(
        result.clubsProcessed == 1,
        result.clubsFailed == 0,
        result.clubsNotFound == 1,
        unchanged.exists(_.slug == oldSlug),
        unchanged.exists(_.fetchedAt.isEmpty)
      )
    },
    test("404 with transient body → no rediscover attempt (gated by ReportedNotFound)") {
      // Match ref points at newSlug — if recovery were to run, it would find and persist newSlug. With a transient
      // 404 body the resolver should not run, so the club remains at oldSlug.
      val matchJson = apiDailyMatchJson(
        matchId = ClubMatchId.unwrap(refMatchId),
        team1Club = newSlug.value,
        team2Club = "opponent-club",
        team1Players = List(("alice", 1)),
        team2Players = List(("bob", 1))
      )
      val responses = Map(
        s"club/${newSlug.value}"                   -> apiClubJson(ClubId.unwrap(stuckClubId), newSlug.value),
        s"match/${ClubMatchId.unwrap(refMatchId)}" -> matchJson
      )
      for {
        _      <- clearTables
        _      <- seedStaleClub(clubId = stuckClubId, slug = oldSlug, withInferredRef = true, withExplicitRef = false)
        client <- fakeClient(responses = responses, profileFailureBody = transientNotFoundBody)
        result <- runRefresh(client)
        unchanged <- Club.selectId(stuckClubId)
      } yield assertTrue(
        result.clubsProcessed == 1,
        result.clubsFailed == 1,
        result.clubsNotFound == 0,
        unchanged.exists(_.slug == oldSlug),
        unchanged.exists(_.fetchedAt.isEmpty)
      )
    },
    test("non-404 profile error → no rediscover attempt") {
      val matchJson = apiDailyMatchJson(
        matchId = ClubMatchId.unwrap(refMatchId),
        team1Club = newSlug.value,
        team2Club = "opponent-club",
        team1Players = List(("alice", 1)),
        team2Players = List(("bob", 1))
      )
      // Even though a match ref exists pointing at newSlug, a 500 on the profile must NOT trigger the 404 recovery
      // path. The club should fail, and the slug should stay as-is (since no ApiClub upsert happens).
      val responses = Map(
        s"club/${newSlug.value}"                   -> apiClubJson(ClubId.unwrap(stuckClubId), newSlug.value),
        s"match/${ClubMatchId.unwrap(refMatchId)}" -> matchJson
      )
      for {
        _      <- clearTables
        _      <- seedStaleClub(clubId = stuckClubId, slug = oldSlug, withInferredRef = true, withExplicitRef = false)
        client <- fakeClient(responses = responses, profileFailureStatus = Status.InternalServerError)
        result <- runRefresh(client)
        unchanged <- Club.selectId(stuckClubId)
      } yield assertTrue(
        result.clubsProcessed == 1,
        result.clubsFailed == 1,
        result.clubsNotFound == 0,
        unchanged.exists(_.slug == oldSlug),
        unchanged.exists(_.fetchedAt.isEmpty)
      )
    },
    // #254 step 4: what the `_stale_<id>` tombstone used to force. The cached slug now names the club that took it,
    // so fetching under it would refresh the wrong club and stamp this one as done.
    test("a club that holds no name goes to the tiers, not to the name another club took") {
      val takerId = ClubId(9001)
      val matchJson = apiDailyMatchJson(
        matchId = ClubMatchId.unwrap(refMatchId),
        team1Club = newSlug.value,
        team2Club = "opponent-club",
        team1Players = List(("alice", 1)),
        team2Players = List(("bob", 1))
      )
      val responses = Map(
        s"club/${oldSlug.value}"                   -> apiClubJson(ClubId.unwrap(takerId), oldSlug.value),
        s"club/${newSlug.value}"                   -> apiClubJson(ClubId.unwrap(stuckClubId), newSlug.value),
        s"match/${ClubMatchId.unwrap(refMatchId)}" -> matchJson
      )
      for {
        _      <- clearTables
        _      <- seedStaleClub(clubId = stuckClubId, slug = oldSlug, withInferredRef = true, withExplicitRef = false)
        _      <- Club.upsert(Club(takerId, seedCreated, oldSlug, "Taker Club", None, None, None))
        client <- fakeClient(responses)
        result <- runRefresh(client)
        recovered <- Club.selectId(stuckClubId)
        holder    <- ClubName.selectCurrentHolder(oldSlug)
      } yield assertTrue(
        result.clubsProcessed == 2,
        result.clubsFailed == 0,
        recovered.exists(_.slug == newSlug),
        recovered.exists(_.fetchedAt.isDefined),
        holder.map(_.clubId).contains(takerId)
      )
    },
    // The name still resolves here, so it never 404s: without the mismatch fallback this club would fail every sweep.
    test("a name that answers as another club is recorded there, and this club falls back to the tiers") {
      val otherId = ClubId(9002)
      val matchJson = apiDailyMatchJson(
        matchId = ClubMatchId.unwrap(refMatchId),
        team1Club = newSlug.value,
        team2Club = "opponent-club",
        team1Players = List(("alice", 1)),
        team2Players = List(("bob", 1))
      )
      val responses = Map(
        s"club/${oldSlug.value}"                   -> apiClubJson(ClubId.unwrap(otherId), oldSlug.value),
        s"club/${newSlug.value}"                   -> apiClubJson(ClubId.unwrap(stuckClubId), newSlug.value),
        s"match/${ClubMatchId.unwrap(refMatchId)}" -> matchJson
      )
      for {
        _      <- clearTables
        _      <- seedStaleClub(clubId = stuckClubId, slug = oldSlug, withInferredRef = true, withExplicitRef = false)
        client <- fakeClient(responses)
        result <- runRefresh(client)
        recovered <- Club.selectId(stuckClubId)
        holder    <- ClubName.selectCurrentHolder(oldSlug)
      } yield assertTrue(
        result.clubsProcessed == 1,
        result.clubsFailed == 0,
        recovered.exists(_.slug == newSlug),
        recovered.exists(_.fetchedAt.isDefined),
        holder.map(_.clubId).contains(otherId)
      )
    },
    test(
      "a name that answers as another club with no rename to find counts this club as not found, leaving it holding none"
    ) {
      val otherId   = ClubId(9003)
      val responses = Map(s"club/${oldSlug.value}" -> apiClubJson(ClubId.unwrap(otherId), oldSlug.value))
      for {
        _      <- clearTables
        _      <- seedStaleClub(clubId = stuckClubId, slug = oldSlug, withInferredRef = false, withExplicitRef = false)
        client <- fakeClient(responses)
        result <- runRefresh(client)
        unchanged <- Club.selectId(stuckClubId)
        nameless  <- ClubName.selectCurrentName(stuckClubId)
        holder    <- ClubName.selectCurrentHolder(oldSlug)
      } yield assertTrue(
        result.clubsProcessed == 1,
        result.clubsFailed == 0,
        result.clubsNotFound == 1,
        unchanged.exists(_.slug == oldSlug), // the display cache keeps the last name it answered to
        unchanged.exists(_.fetchedAt.isEmpty),
        nameless.isEmpty,
        holder.map(_.clubId).contains(otherId)
      )
    },
    test("a club holding no name, with no rename to find, is counted as not found") {
      val takerId   = ClubId(9004)
      val responses = Map(s"club/${oldSlug.value}" -> apiClubJson(ClubId.unwrap(takerId), oldSlug.value))
      for {
        _      <- clearTables
        _      <- seedStaleClub(clubId = stuckClubId, slug = oldSlug, withInferredRef = false, withExplicitRef = false)
        _      <- Club.upsert(Club(takerId, seedCreated, oldSlug, "Taker Club", None, None, None))
        client <- fakeClient(responses)
        result <- runRefresh(client)
        stuck  <- Club.selectId(stuckClubId)
        nameless <- ClubName.selectCurrentName(stuckClubId)
      } yield assertTrue(
        result.clubsProcessed == 2, // the taker refreshes as usual
        result.clubsFailed == 0,
        result.clubsNotFound == 1,
        stuck.exists(_.fetchedAt.isEmpty),
        nameless.isEmpty
      )
    },
    test("a club reported missing is logged once, as not found") {
      for {
        _      <- clearTables
        _      <- seedStaleClub(clubId = stuckClubId, slug = oldSlug, withInferredRef = false, withExplicitRef = false)
        client <- fakeClient(responses = Map.empty, matchesFailure = Some((Status.NotFound, reportedNotFoundBody)))
        result <- runRefresh(client)
        logged <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        result.clubsFailed == 0,
        result.clubsNotFound == 1,
        logged.count(_.contains(oldSlug.value)) == 1,
        logged.contains(s"Not found: ${oldSlug.value} (club #${ClubId.unwrap(stuckClubId)})")
      )
    },
    test("a match list that returns 500 stays a log line, and the profile still refreshes") {
      val responses = Map(s"club/${oldSlug.value}" -> apiClubJson(ClubId.unwrap(stuckClubId), oldSlug.value))
      for {
        _ <- clearTables
        _ <- seedStaleClub(clubId = stuckClubId, slug = oldSlug, withInferredRef = false, withExplicitRef = false)
        _ <- Club.updateLatestMatchAt(stuckClubId, Some(seedMatchStart))
        client <- fakeClient(
          responses = responses,
          matchesFailure = Some((Status.InternalServerError, "<html>421</html>"))
        )
        result  <- runRefresh(client)
        updated <- Club.selectId(stuckClubId)
        logged  <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        result.clubsFailed == 0,
        result.clubsNotFound == 0,
        updated.exists(_.fetchedAt.isDefined),
        updated.exists(_.latestMatchAt.contains(seedMatchStart)),
        logged.exists(_.startsWith(s"Match fetch failed for ${oldSlug.value}"))
      )
    },
    test("the log's summary counts clubs not found apart from failed ones") {
      for {
        _      <- clearTables
        _      <- seedClub(stuckClubId, oldSlug)
        _      <- seedClub(otherClubId, otherSlug)
        client <- fakeClient(Map(s"club/${otherSlug.value}" -> "not a club"))
        _      <- runRefresh(client)
        logged <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(logged.exists(_.startsWith("Done: 2/2 clubs, 1 failed, 1 not found,")))
    },
    test("a club with an admin that could not be resolved is counted as failed, and its fetched_at is not stamped") {
      val responses = Map(
        s"club/${oldSlug.value}" ->
          apiClubJson(ClubId.unwrap(stuckClubId), oldSlug.value, admins = List(carol.value, robert.value)),
        s"player/${carol.value}" -> apiPlayerJson(PlayerId.unwrap(carolId), carol.value)
      )
      for {
        _         <- clearTables
        _         <- seedClub(stuckClubId, oldSlug)
        client    <- fakeClient(responses, playerFailures = Map(robert.value -> serverError))
        result    <- runRefresh(client)
        refreshed <- isRefreshed(stuckClubId)
        admins    <- ClubAdmin.selectPlayerIdsByClub(stuckClubId)
        logged    <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        result.clubsFailed == 1,
        !refreshed,
        admins == Set(carolId),
        logged.contains(s"Failed to refresh ${oldSlug.value}: could not resolve admins ${robert.value}")
      )
    },
    test("an admin look-up's log lines name the club they were for") {
      val responses = Map(
        s"club/${oldSlug.value}" -> apiClubJson(ClubId.unwrap(stuckClubId), oldSlug.value, admins = List(robert.value))
      )
      for {
        _       <- clearTables
        _       <- seedClub(stuckClubId, oldSlug)
        client  <- fakeClient(responses)
        _       <- runRefresh(client)
        entries <- ZTestLogger.logOutput
        // The entries themselves are not asserted on: printing one recurses through its fiber refs.
        clubs = entries.filter(_.message().startsWith(s"Admin '${robert.value}' is gone"))
          .map(_.annotations.get(ProgressDisplay.LogClub))
      } yield assertTrue(clubs == List(Some(oldSlug.value)))
    }
    // Built afresh for each test, so a test reading the log sees only its own lines.
  ).provideSomeLayer[PostgresClient & BodyStore & ProgressDisplay](ZTestLogger.default)

  // ==========================================================================
  // Suite: the date of a club's latest match (#691)
  // ==========================================================================

  private val registeredUrl = "https://api.chess.com/pub/match/7268"

  /** The club after a sweep in which its match list is `clubMatches`; `before` runs first, on the same client. */
  private def sweptWith(clubMatches: String, responses: Map[String, String] = Map.empty)(
    before: ChessComClient => RIO[PostgresClient, Any]
  ): RIO[ProgressDisplay & PostgresClient & BodyStore, Option[Club]] =
    for {
      _       <- clearTables
      _       <- seedClub(stuckClubId, oldSlug)
      client  <- fakeClient(responses = responses + profileOf(stuckClubId, oldSlug), clubMatches = clubMatches)
      _       <- before(client)
      _       <- runRefresh(client)
      updated <- Club.selectId(stuckClubId)
    } yield updated

  private def suiteLatestMatchDate = suite("the date of a club's latest match")(
    test("a match list another job cached first still dates the club, and gives it a match ref") {
      val matchId = ClubMatchId.unwrap(refMatchId)
      val matchJson = apiDailyMatchJson(
        matchId = matchId,
        team1Club = oldSlug.value,
        team2Club = "opponent-club",
        team1Players = List(("alice", 1)),
        team2Players = List(("bob", 1))
      )
      for {
        updated <- sweptWith(apiClubMatchesJson(finishedIds = List(matchId)), Map(s"match/$matchId" -> matchJson)) {
          _.get[ApiClubMatches](ApiClubMatches.getUrl(oldSlug)) // MatchRef, say
        }
        ref <- ClubMatchRef.selectId(stuckClubId)
      } yield assertTrue(
        updated.exists(_.latestMatchAt.contains(TestTimes.t0)),
        ref.exists(_.matchId == refMatchId)
      )
    },
    test("a match in registration does not count: the club is dated by its last start") {
      val list = apiClubMatchesJson(
        registeredIds = List(registeredUrl),
        finishedIds = List(ClubMatchId.unwrap(refMatchId))
      )
      sweptWith(list)(_ => ZIO.unit)
        .map(updated => assertTrue(updated.exists(_.latestMatchAt.contains(TestTimes.t0))))
    },
    test("a match in progress dates the club when it started after the last finished one") {
      val list = apiClubMatchesJson(finishedIds = List(ClubMatchId.unwrap(refMatchId)), inProgressIds = List(7269L))
      sweptWith(list)(_ => ZIO.unit)
        .map(updated => assertTrue(updated.exists(_.latestMatchAt.contains(TestTimes.t1))))
    },
    test("a club whose only match is in registration has no date") {
      sweptWith(apiClubMatchesJson(registeredIds = List(registeredUrl)))(_ => ZIO.unit)
        .map(updated => assertTrue(updated.exists(club => club.fetchedAt.isDefined && club.latestMatchAt.isEmpty)))
    }
  )

  // ==========================================================================
  // Suite: network outage
  // ==========================================================================

  private val outageMatchId   = 9_999_002L
  private val oldAdminId      = PlayerId(9310)
  private val oldAdmin        = Username.wrap("old-admin")
  private val newAdmin        = Username.wrap("new-admin")
  private val profilePath     = s"/pub/club/${oldSlug.value}"
  private val matchesPath     = s"$profilePath/matches"
  private val matchPath       = s"/pub/match/$outageMatchId"
  private val newAdminPath    = s"/pub/player/${newAdmin.value}"
  private val everyOutagePath = List(matchesPath, matchPath, profilePath, newAdminPath)

  /** A club whose sweep reaches each of [[everyOutagePath]]. */
  private val outageRoutes: Routes[Any, Response] = {
    val matchJson = apiDailyMatchJson(
      matchId = outageMatchId,
      team1Club = oldSlug.value,
      team2Club = "opponent-club",
      team1Players = List(("alice", 1)),
      team2Players = List(("bob", 1))
    )
    Routes(
      Method.GET / "pub" / "club" / string("slug") / "matches" -> handler { (_: String, _: Request) =>
        Response.json(apiClubMatchesJson(finishedIds = List(outageMatchId)))
      },
      Method.GET / "pub" / "club" / string("slug") -> handler { (slug: String, _: Request) =>
        Response.json(apiClubJson(ClubId.unwrap(stuckClubId), slug, admins = List(newAdmin.value)))
      },
      Method.GET / "pub" / "match" / long("matchId") -> handler((_: Long, _: Request) => Response.json(matchJson)),
      Method.GET / "pub" / "player" / string("username") -> handler { (username: String, _: Request) =>
        Response.json(apiPlayerJson(9320, username))
      }
    )
  }

  private def suiteNetworkOutage = suite("network outage")(
    test("an outage stops the ClubData run without counting any club as failed") {
      for {
        _      <- clearTables *> TestDbCleanup.clearApiCache
        _      <- seedClub(stuckClubId, oldSlug)
        _      <- seedClub(otherClubId, otherSlug)
        exit   <- ZIO.scoped(networkDownClient.flatMap(runRefresh(_))).exit
        logged <- ZTestLogger.logOutput.map(_.map(_.message()))
        stuck  <- isRefreshed(stuckClubId)
        other  <- isRefreshed(otherClubId)
      } yield assertTrue(
        isOutage(exit),
        logged.exists(_.startsWith("Stopped: 0/2 clubs, 0 failed, 0 not found,")),
        !logged.exists(_.startsWith("Failed to refresh")),
        !stuck,
        !other
      )
    },
    test(
      "an outage at any of a club's fetches stops the run, leaving the club unrefreshed and its admins as they were"
    ) {
      ZIO.foreach(everyOutagePath) { path =>
        for {
          _         <- clearTables *> TestDbCleanup.clearApiCache
          _         <- seedClub(stuckClubId, oldSlug)
          _         <- seedPlayer(oldAdminId, oldAdmin)
          _         <- ClubAdmin.replaceForClub(stuckClubId, Set(oldAdminId))
          exit      <- ZIO.scoped(clientWithOutage(outageRoutes, _.url.path.encode == path).flatMap(runRefresh(_))).exit
          refreshed <- isRefreshed(stuckClubId)
          admins    <- ClubAdmin.selectPlayerIdsByClub(stuckClubId)
        } yield assertTrue(isOutage(exit), !refreshed, admins == Set(oldAdminId)).label(path)
      }.map(_.reduce(_ && _))
    },
    // Three clubs reach six URLs, a match list and a profile each: the fifth to answer 5xx is an outage (#579).
    test("a Chess.com 5xx outage stops the sweep rather than counting every club failed") {
      for {
        _      <- clearTables *> TestDbCleanup.clearApiCache
        _      <- seedClub(stuckClubId, oldSlug)
        _      <- seedClub(otherClubId, otherSlug)
        _      <- seedClub(thirdClubId, thirdSlug)
        exit   <- ZIO.scoped(serverErrorClient.flatMap(runRefresh(_))).exit
        logged <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        isOutage(exit),
        logged.exists(_.startsWith("Stopped:"))
      )
    }
  ).provideSomeLayer[PostgresClient & BodyStore & ProgressDisplay](ZTestLogger.default)

  private val thirdClubId = ClubId(9020)
  private val thirdSlug   = ClubSlug("third-club")

  // ==========================================================================
  // Suite: refreshNamed
  // ==========================================================================

  private val otherClubId = ClubId(9010)
  private val otherSlug   = ClubSlug("other-club")

  private def seedClub(clubId: ClubId, slug: ClubSlug): RIO[PostgresClient, Unit] =
    seedStaleClub(clubId = clubId, slug = slug, withInferredRef = false, withExplicitRef = false)

  private def profileOf(clubId: ClubId, slug: ClubSlug): (String, String) =
    s"club/${slug.value}" -> apiClubJson(ClubId.unwrap(clubId), slug.value)

  private def runNamed(client: ChessComClient, minAgeHours: Option[Int])(
    query: ClubQuery,
    more: ClubQuery*
  ): RIO[ProgressDisplay & PostgresClient, ClubDataApp.RefreshResult] =
    ClubDataApp
      .refreshNamed(NonEmptyChunk(query, more*), minAgeHours)
      .provideSomeEnvironment[ProgressDisplay & PostgresClient](_.add(client))

  private val isRefreshed: ClubId => RIO[PostgresClient, Boolean] =
    Club.selectId(_).map(_.exists(_.fetchedAt.isDefined))

  private val loggedWarnings: UIO[List[String]] =
    ZTestLogger.logOutput.map(_.filter(_.logLevel == LogLevel.Warning).map(_.message()).toList)

  private def suiteRefreshNamed = suite("refreshNamed")(
    test("a ClubData job for named clubs refreshes only those, and warns about a name that reaches none") {
      for {
        _        <- clearTables
        _        <- seedClub(stuckClubId, oldSlug)
        _        <- seedClub(otherClubId, otherSlug)
        client   <- fakeClient(Map(profileOf(stuckClubId, oldSlug), profileOf(otherClubId, otherSlug)))
        result   <- runNamed(client, None)(ClubQuery.BySlug(oldSlug), ClubQuery.BySlug(ClubSlug("no-such-club")))
        named    <- isRefreshed(stuckClubId)
        unnamed  <- isRefreshed(otherClubId)
        warnings <- loggedWarnings
      } yield assertTrue(
        result.clubsProcessed == 1,
        named,
        !unnamed,
        warnings == List("Club not found: no-such-club")
      )
    },
    test("a ClubData job whose names all reach no club fails") {
      for {
        _       <- clearTables
        _       <- seedClub(otherClubId, otherSlug)
        client  <- fakeClient(Map(profileOf(otherClubId, otherSlug)))
        result  <- runNamed(client, None)(ClubQuery.BySlug(ClubSlug("no-such-club")), ClubQuery.ById(ClubId(1))).either
        unnamed <- isRefreshed(otherClubId)
      } yield assertTrue(
        result.left.exists {
          case e: NotFoundException => e.getMessage == "Club not found: no-such-club; Club not found: #1"
          case _                    => false
        },
        !unnamed
      )
    },
    test("a ClubData job refreshes a club that holds no name, given its id") {
      val matchJson = apiDailyMatchJson(
        matchId = ClubMatchId.unwrap(refMatchId),
        team1Club = newSlug.value,
        team2Club = "opponent-club",
        team1Players = List(("alice", 1)),
        team2Players = List(("bob", 1))
      )
      val responses = Map(profileOf(stuckClubId, newSlug), s"match/${ClubMatchId.unwrap(refMatchId)}" -> matchJson)
      for {
        _        <- clearTables
        _        <- seedStaleClub(clubId = stuckClubId, slug = oldSlug, withInferredRef = true, withExplicitRef = false)
        _        <- seedClub(otherClubId, oldSlug) // takes the name
        nameless <- ClubName.selectCurrentName(stuckClubId)
        client   <- fakeClient(responses)
        _        <- runNamed(client, None)(ClubQuery.ById(stuckClubId))
        name     <- ClubName.selectCurrentName(stuckClubId)
        named    <- isRefreshed(stuckClubId)
      } yield assertTrue(nameless.isEmpty, name.contains(newSlug), named)
    },
    test("two names for one club refresh it once, and the log says which is a former one") {
      for {
        _      <- clearTables
        _      <- seedClub(stuckClubId, oldSlug)
        _      <- seedClub(stuckClubId, newSlug)
        client <- fakeClient(Map(profileOf(stuckClubId, newSlug)))
        result <- runNamed(client, None)(
          ClubQuery.BySlug(newSlug),
          ClubQuery.BySlug(oldSlug),
          ClubQuery.ById(stuckClubId)
        )
        logged <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        result.clubsProcessed == 1,
        result.clubsRefreshed == 1,
        logged.count(_ == "'old-slug' is a former name of 'new-slug'; using 'new-slug'") == 1
      )
    },
    test("a ClubData job that refreshes none of its named clubs fails, and one that refreshes some completes") {
      val failing = ClubQuery.BySlug(oldSlug)
      for {
        _ <- clearTables
        _ <- seedClub(stuckClubId, oldSlug)
        _ <- seedClub(otherClubId, otherSlug)
        client <- fakeClient(
          responses = Map(profileOf(otherClubId, otherSlug)),
          profileFailureBody = transientNotFoundBody
        )
        none <- runNamed(client, None)(failing).either
        some <- runNamed(client, None)(failing, ClubQuery.BySlug(otherSlug))
      } yield assertTrue(
        none.left.exists(_.getMessage == "No club was refreshed: 1 failed, 0 not found"),
        some.clubsFailed == 1,
        some.clubsRefreshed == 1
      )
    },
    test("a ClubData job over every club that refreshes none fails, and one that refreshes some completes") {
      def runEvery(client: ChessComClient) =
        ClubDataApp.refresh(None).provideSomeEnvironment[ProgressDisplay & PostgresClient](_.add(client))
      for {
        _       <- clearTables
        _       <- seedClub(stuckClubId, oldSlug)
        failing <- fakeClient(responses = Map.empty, profileFailureBody = transientNotFoundBody)
        none    <- runEvery(failing).either
        _       <- seedClub(otherClubId, otherSlug)
        mixed <- fakeClient(
          responses = Map(profileOf(otherClubId, otherSlug)),
          profileFailureBody = transientNotFoundBody
        )
        some <- runEvery(mixed)
      } yield assertTrue(
        none.left.exists(_.getMessage == "No club was refreshed: 1 failed, 0 not found"),
        some.clubsFailed == 1,
        some.clubsRefreshed == 1
      )
    },
    test("a ClubData job whose named clubs were all refreshed recently completes") {
      for {
        _      <- clearTables
        _      <- seedClub(stuckClubId, oldSlug)
        client <- fakeClient(Map(profileOf(stuckClubId, oldSlug)))
        _      <- runNamed(client, None)(ClubQuery.BySlug(oldSlug))
        again  <- runNamed(client, Some(24))(ClubQuery.BySlug(oldSlug))
      } yield assertTrue(again.clubsProcessed == 0)
    }
  ).provideSomeLayer[PostgresClient & BodyStore & ProgressDisplay](ZTestLogger.default)

  // ==========================================================================
  // Suite: ClubAdminResolver.resolveAndPersistAdmins
  // ==========================================================================

  private val adminClubId   = ClubId(9500)
  private val adminClubSlug = ClubSlug("admin-club")

  // Admins of the club, and a name whose profile fails, for the tests of a list that does not fully resolve (#583).
  private val alice       = Username.wrap("alice")
  private val aliceId     = PlayerId(9400)
  private val bob         = Username.wrap("bob")
  private val bobId       = PlayerId(9401)
  private val robert      = Username.wrap("robert")
  private val carol       = Username.wrap("carol")
  private val carolId     = PlayerId(9402)
  private val serverError = (Status.InternalServerError, """{"message": "Internal Server Error"}""")

  private def seedAdminClub: RIO[PostgresClient, Unit] =
    Club.upsert(Club(adminClubId, seedCreated, adminClubSlug, "Admin Club", None, None, None)).unit

  /** bob, who held bob and now holds robert. */
  private val seedBobNowRobert =
    seedPlayer(bobId, bob) *> Player.updateCurrentState(
      Player(bobId, seedCreated, robert, PlayerStatusCategory.Active, None, seedMatchStart)
    )

  private def seedPlayer(
    playerId: PlayerId,
    username: Username,
    status: PlayerStatusCategory = PlayerStatusCategory.Active
  ): RIO[PostgresClient, Unit] =
    Player.insertIfNew(Player(playerId, seedCreated, username, status, None, seedCreated)).unit

  private def snapshotCount(playerId: PlayerId): RIO[PostgresClient, Int] =
    PlayerSnapshot.selectId(playerId).map(_.size)

  private def suiteResolveAndPersistAdmins = suite("resolveAndPersistAdmins")(
    test("fresh admin not in DB → Player inserted, no snapshot, club_admin row written") {
      val adminUsername = Username.wrap("fresh-admin")
      val adminPlayerId = PlayerId(9100)
      val responses = Map(
        s"player/${adminUsername.value}" -> apiPlayerJson(PlayerId.unwrap(adminPlayerId), adminUsername.value)
      )
      for {
        _      <- clearTables
        _      <- seedAdminClub
        client <- fakeClient(responses)
        result <- ClubAdminResolver.resolveAndPersistAdmins(
          client,
          adminClubId,
          Set(adminUsername),
          Set.empty,
          None
        )
        row    <- Player.selectId(adminPlayerId)
        snaps  <- snapshotCount(adminPlayerId)
        admins <- ClubAdmin.selectPlayerIdsByClub(adminClubId)
      } yield assertTrue(
        result == ClubAdminResolver.AdminResolution(Set(adminPlayerId), Set.empty, Set.empty),
        row.exists(_.username == adminUsername),
        snaps == 0,
        admins == Set(adminPlayerId)
      )
    },
    test(
      "admin already in DB under current username → no fetch needed, no snapshot, club_admin row points to existing player"
    ) {
      val adminUsername = Username.wrap("current-admin")
      val adminPlayerId = PlayerId(9150)
      // Intentionally provide NO player/ response: if the resolver tries to fetch the player endpoint for an
      // already-current username, the fake client will 404 and the test will fail.
      for {
        _      <- clearTables
        _      <- seedAdminClub
        _      <- seedPlayer(adminPlayerId, adminUsername)
        client <- fakeClient(Map.empty)
        result <- ClubAdminResolver.resolveAndPersistAdmins(
          client,
          adminClubId,
          Set(adminUsername),
          Set.empty,
          None
        )
        row    <- Player.selectId(adminPlayerId)
        snaps  <- snapshotCount(adminPlayerId)
        admins <- ClubAdmin.selectPlayerIdsByClub(adminClubId)
      } yield assertTrue(
        result == ClubAdminResolver.AdminResolution(Set(adminPlayerId), Set.empty, Set.empty),
        row.exists(_.username == adminUsername),
        snaps == 0,
        admins == Set(adminPlayerId)
      )
    },
    test("renamed admin — existing Player row under old username → snapshot archives prior state, Player updated") {
      val oldUsername   = Username.wrap("old-admin")
      val newUsername   = Username.wrap("new-admin")
      val adminPlayerId = PlayerId(9200)
      val responses = Map(
        s"player/${newUsername.value}" -> apiPlayerJson(PlayerId.unwrap(adminPlayerId), newUsername.value)
      )
      for {
        _      <- clearTables
        _      <- seedAdminClub
        _      <- seedPlayer(adminPlayerId, oldUsername)
        client <- fakeClient(responses)
        result <- ClubAdminResolver.resolveAndPersistAdmins(
          client,
          adminClubId,
          Set(newUsername),
          Set.empty,
          None
        )
        row    <- Player.selectId(adminPlayerId)
        snaps  <- PlayerSnapshot.selectId(adminPlayerId)
        names  <- PlayerName.selectPlayers(List(adminPlayerId))
        admins <- ClubAdmin.selectPlayerIdsByClub(adminClubId)
      } yield assertTrue(
        result == ClubAdminResolver.AdminResolution(Set(adminPlayerId), Set.empty, Set.empty),
        row.exists(_.username == newUsername),
        snaps.size == 1,
        names.map(n => (n.username, n.until.isEmpty)) == List((oldUsername, false), (newUsername, true)),
        admins == Set(adminPlayerId)
      )
    },
    test("renamed admin — re-running does not write duplicate snapshot") {
      val oldUsername   = Username.wrap("rerun-old")
      val newUsername   = Username.wrap("rerun-new")
      val adminPlayerId = PlayerId(9250)
      val responses = Map(
        s"player/${newUsername.value}" -> apiPlayerJson(PlayerId.unwrap(adminPlayerId), newUsername.value)
      )
      for {
        _      <- clearTables
        _      <- seedAdminClub
        _      <- seedPlayer(adminPlayerId, oldUsername)
        client <- fakeClient(responses)
        _ <- ClubAdminResolver.resolveAndPersistAdmins(
          client,
          adminClubId,
          Set(newUsername),
          Set.empty,
          None
        )
        _ <- ClubAdminResolver.resolveAndPersistAdmins(
          client,
          adminClubId,
          Set(newUsername),
          Set(adminPlayerId),
          None
        )
        row   <- Player.selectId(adminPlayerId)
        snaps <- snapshotCount(adminPlayerId)
      } yield assertTrue(
        row.exists(_.username == newUsername),
        snaps == 1
      )
    },
    // bob is stored under his old name, and his new one fails to resolve: replacing would remove him (#583).
    test("an admin whose look-up fails stays on record, and the admins that resolved are added") {
      val responses = Map(s"player/${carol.value}" -> apiPlayerJson(PlayerId.unwrap(carolId), carol.value))
      for {
        _      <- clearTables
        _      <- seedAdminClub
        _      <- seedPlayer(aliceId, alice)
        _      <- seedPlayer(bobId, bob)
        _      <- ClubAdmin.replaceForClub(adminClubId, Set(aliceId, bobId))
        client <- fakeClient(responses, playerFailures = Map(robert.value -> serverError))
        result <- ClubAdminResolver.resolveAndPersistAdmins(
          client,
          adminClubId,
          Set(alice, robert, carol),
          Set(aliceId, bobId),
          None
        )
        admins <- ClubAdmin.selectPlayerIdsByClub(adminClubId)
      } yield assertTrue(
        result == ClubAdminResolver.AdminResolution(Set(aliceId, bobId, carolId), Set(robert), Set.empty),
        admins == Set(aliceId, bobId, carolId)
      )
    },
    test("a look-up that fails short of an outage leaves the admin unresolved") {
      val failures = List(
        "a 500"                 -> serverError,
        "a 404 not reported"    -> (Status.NotFound, transientNotFoundBody),
        "an unreadable profile" -> (Status.Ok, """{"player_id": "not a number"}""")
      )
      ZIO.foreach(failures) { case (label, failure) =>
        for {
          _      <- clearTables
          _      <- seedAdminClub
          _      <- seedPlayer(bobId, bob)
          _      <- ClubAdmin.replaceForClub(adminClubId, Set(bobId))
          client <- fakeClient(Map.empty, playerFailures = Map(robert.value -> failure))
          result <- ClubAdminResolver.resolveAndPersistAdmins(
            client,
            adminClubId,
            Set(robert),
            Set(bobId),
            None
          )
          admins <- ClubAdmin.selectPlayerIdsByClub(adminClubId)
        } yield assertTrue(
          result == ClubAdminResolver.AdminResolution(Set(bobId), Set(robert), Set.empty),
          admins == Set(bobId)
        ).label(label)
      }.map(_.reduce(_ && _))
    },
    test("a name reported missing with no rename found is an answer, so the club's admins are replaced") {
      for {
        _      <- clearTables
        _      <- seedAdminClub
        _      <- seedPlayer(bobId, bob)
        _      <- ClubAdmin.replaceForClub(adminClubId, Set(bobId))
        client <- fakeClient(Map.empty)
        result <- ClubAdminResolver.resolveAndPersistAdmins(
          client,
          adminClubId,
          Set(robert),
          Set(bobId),
          None
        )
        admins <- ClubAdmin.selectPlayerIdsByClub(adminClubId)
      } yield assertTrue(
        result == ClubAdminResolver.AdminResolution.empty,
        admins.isEmpty
      )
    },
    // alice and bob are stored, and bob, missing from a list robert's failure leaves incomplete, still answers as
    // himself under his name, so robert cannot be him (#593).
    test("on an incomplete list, a stored admin who still answers under their name is removed") {
      val responses = Map(s"player/${bob.value}" -> apiPlayerJson(PlayerId.unwrap(bobId), bob.value))
      for {
        _      <- clearTables
        _      <- seedAdminClub
        _      <- seedPlayer(aliceId, alice)
        _      <- seedPlayer(bobId, bob)
        _      <- ClubAdmin.replaceForClub(adminClubId, Set(aliceId, bobId))
        client <- fakeClient(responses, playerFailures = Map(robert.value -> serverError))
        result <- ClubAdminResolver
          .resolveAndPersistAdmins(
            client,
            adminClubId,
            Set(alice, robert),
            Set(aliceId, bobId),
            None
          )
        admins <- ClubAdmin.selectPlayerIdsByClub(adminClubId)
      } yield assertTrue(
        result == ClubAdminResolver.AdminResolution(Set(aliceId), Set(robert), Set.empty),
        admins == Set(aliceId)
      )
    },
    test(
      "on an incomplete list, a stored admin whose name is reported missing, answers as another player, holds no " +
        "name, or fails to fetch stays on record"
    ) {
      final case class Case(
        label: String,
        responses: Map[String, String],
        bobFailure: Map[String, (Status, String)],
        nameTaken: Boolean
      )
      val bobAsThemself = Map(s"player/${bob.value}" -> apiPlayerJson(PlayerId.unwrap(bobId), bob.value))
      val cases = List(
        Case("reported missing", responses = Map.empty, bobFailure = Map.empty, nameTaken = false),
        Case(
          "another player",
          responses = Map(s"player/${bob.value}" -> apiPlayerJson(9499, bob.value)),
          bobFailure = Map.empty,
          nameTaken = false
        ),
        // Another player has taken bob's name, so his row's stale name must not be fetched.
        Case("no name held", responses = bobAsThemself, bobFailure = Map.empty, nameTaken = true),
        Case("a failed fetch", responses = Map.empty, bobFailure = Map(bob.value -> serverError), nameTaken = false)
      )
      ZIO.foreach(cases) { c =>
        for {
          _      <- clearTables
          _      <- seedAdminClub
          _      <- seedPlayer(bobId, bob)
          _      <- ZIO.whenDiscard(c.nameTaken)(seedPlayer(PlayerId(9499), bob))
          _      <- ClubAdmin.replaceForClub(adminClubId, Set(bobId))
          client <- fakeClient(c.responses, playerFailures = c.bobFailure + (robert.value -> serverError))
          result <- ClubAdminResolver.resolveAndPersistAdmins(
            client,
            adminClubId,
            Set(robert),
            Set(bobId),
            None
          )
          admins <- ClubAdmin.selectPlayerIdsByClub(adminClubId)
        } yield assertTrue(
          result == ClubAdminResolver.AdminResolution(Set(bobId), Set(robert), Set.empty),
          admins == Set(bobId)
        ).label(c.label)
      }.map(_.reduce(_ && _))
    },
    // The list still names bob, whom we hold as robert; robert's verification fails once, then answers as bob. That he
    // answers under robert must not remove him: the unresolved bob is him (#593).
    test(
      "on an incomplete list, a stored admin who held an unresolved name stays on record however their name answers"
    ) {
      for {
        _        <- clearTables
        _        <- seedAdminClub
        _        <- seedBobNowRobert
        _        <- ClubAdmin.replaceForClub(adminClubId, Set(bobId))
        answered <- Ref.make(false)
        routes = Routes(
          Method.GET / "pub" / "player" / string("username") -> handler { (username: String, _: Request) =>
            if (username == robert.value) {
              answered.getAndSet(true).map { before =>
                if (before) { Response.json(apiPlayerJson(PlayerId.unwrap(bobId), robert.value)) }
                else { Response.json(serverError._2).copy(status = serverError._1) }
              }
            } else { ZIO.succeed(Response.json(reportedNotFoundBody).copy(status = Status.NotFound)) }
          }
        )
        client <- TestChessComClientSupport.fakeClient(routes)
        result <- ClubAdminResolver.resolveAndPersistAdmins(client, adminClubId, Set(bob), Set(bobId), None)
        admins <- ClubAdmin.selectPlayerIdsByClub(adminClubId)
      } yield assertTrue(
        result == ClubAdminResolver.AdminResolution(Set(bobId), Set(bob), Set.empty),
        admins == Set(bobId)
      )
    },
    // bob now holds robert in our records, and the list still names bob, which Chess.com reports missing: a list can
    // lag an admin's rename, so their record as this club's admin stands (#634).
    test("a name that 404s, whose only former holder is a stored admin of the club, keeps them on record") {
      val responses = Map(s"player/${robert.value}" -> apiPlayerJson(PlayerId.unwrap(bobId), robert.value))
      for {
        _      <- clearTables
        _      <- seedAdminClub
        _      <- seedBobNowRobert
        _      <- ClubAdmin.replaceForClub(adminClubId, Set(bobId))
        client <- fakeClient(responses)
        result <- ClubAdminResolver.resolveAndPersistAdmins(client, adminClubId, Set(bob), Set(bobId), None)
        admins <- ClubAdmin.selectPlayerIdsByClub(adminClubId)
      } yield assertTrue(
        result == ClubAdminResolver.AdminResolution(Set(bobId), Set.empty, Set.empty),
        admins == Set(bobId)
      )
    },
    // As above, through a sweep: ClubData takes the guess for the admins it holds for the club.
    test("a sweep keeps an admin the club's list still names under the name they left") {
      val responses = Map(
        s"club/${adminClubSlug.value}" -> apiClubJson(ClubId.unwrap(adminClubId), adminClubSlug.value, List(bob.value)),
        s"player/${robert.value}"      -> apiPlayerJson(PlayerId.unwrap(bobId), robert.value)
      )
      for {
        _      <- clearTables
        _      <- seedAdminClub
        _      <- seedBobNowRobert
        _      <- ClubAdmin.replaceForClub(adminClubId, Set(bobId))
        client <- fakeClient(responses)
        result <- runRefresh(client)
        admins <- ClubAdmin.selectPlayerIdsByClub(adminClubId)
      } yield assertTrue(result.clubsFailed == 0, admins == Set(bobId))
    },
    // As above, but bob is not on record as this club's admin: nothing ties whoever the list names as bob to them, so
    // bob is reported as a guess, for a caller to count, not stored (#637).
    test(
      "a name that 404s, whose only former holder is not the club's admin, stores no one and reports them as its " +
        "former holder"
    ) {
      val responses = Map(s"player/${robert.value}" -> apiPlayerJson(PlayerId.unwrap(bobId), robert.value))
      for {
        _      <- clearTables
        _      <- seedAdminClub
        _      <- seedBobNowRobert
        client <- fakeClient(responses)
        result <- ClubAdminResolver.resolveAndPersistAdmins(client, adminClubId, Set(bob), Set.empty, None)
        admins <- ClubAdmin.selectPlayerIdsByClub(adminClubId)
      } yield assertTrue(
        result == ClubAdminResolver.AdminResolution(Set.empty, Set.empty, formerHolders = Set(bobId)),
        admins.isEmpty
      )
    },
    // bob now holds robert in our records; the list still names bob, which no one holds and Chess.com reports missing,
    // so recovery's candidate is robert, whose verification meets an internal-error 404 (#593).
    test("a renamed admin whose verification meets a 404 Chess.com did not report stays on record") {
      for {
        _      <- clearTables
        _      <- seedAdminClub
        _      <- seedBobNowRobert
        _      <- ClubAdmin.replaceForClub(adminClubId, Set(bobId))
        client <- fakeClient(Map.empty, playerFailures = Map(robert.value -> (Status.NotFound, transientNotFoundBody)))
        result <- ClubAdminResolver.resolveAndPersistAdmins(client, adminClubId, Set(bob), Set(bobId), None)
        admins <- ClubAdmin.selectPlayerIdsByClub(adminClubId)
      } yield assertTrue(
        result == ClubAdminResolver.AdminResolution(Set(bobId), Set(bob), Set.empty),
        admins == Set(bobId)
      )
    },
    test("a profile the caller hands in resolves its name without a fetch") {
      for {
        _ <- clearTables
        _ <- seedAdminClub
        carolProfile <- ZIO.fromEither(apiPlayerJson(PlayerId.unwrap(carolId), carol.value).fromJson[ApiPlayer])
          .mapError(new IllegalStateException(_))
        client <- fakeClient(Map.empty, playerFailures = Map(carol.value -> serverError))
        result <- ClubAdminResolver
          .resolveAndPersistAdmins(client, adminClubId, Set(carol), Set.empty, Some(carolProfile))
        admins <- ClubAdmin.selectPlayerIdsByClub(adminClubId)
        row    <- Player.selectId(carolId)
      } yield assertTrue(
        result == ClubAdminResolver.AdminResolution(Set(carolId), Set.empty, Set.empty),
        admins == Set(carolId),
        row.nonEmpty
      )
    }
  )

}
