package ccas.analysis.apps.history

import java.time.{Instant, LocalDateTime, ZoneOffset}

import com.augustnagro.magnum.sql
import zio.{Ref, RIO, ZIO}
import zio.http.*
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault}

import ccas.analysis.tables.*
import ccas.api.misc.enums.PlayerStatusCategory
import ccas.api.misc.subtypes.*
import ccas.api.player.ApiPlayerMatches
import ccas.utils.client.{BodyStore, ChessComClient, TestChessComClientSupport}
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient}
import ccas.utils.sql.PostgresClient.connectZIO

object TestSeedMatchesForPlayer extends ZIOSpecDefault {

  private val t0: Instant = LocalDateTime.of(2025, 6, 1, 0, 0).toInstant(ZoneOffset.UTC)

  private val clubId   = ClubId(700)
  private val clubSlug = ClubSlug("test-club")
  private val club     = Club(clubId, t0, clubSlug, "Test Club", None, None, None, None)

  private val playerId = PlayerId(7001)
  private val username = Username("alice")
  private val player   = Player(playerId, t0, username, PlayerStatusCategory.Active, None, t0)

  // Distinct player/username for the active-only guard test so its listing URL doesn't collide with `alice`'s
  // cached response in the shared schema's api_response_cache.
  private val playerId2 = PlayerId(7002)
  private val username2 = Username("carol")
  private val player2   = Player(playerId2, t0, username2, PlayerStatusCategory.Active, None, t0)

  /** A match list with each club's finished matches. */
  private def playerMatchesJson(matchIdsByClub: (ClubSlug, List[Long])*): String = {
    finishedJson(matchIdsByClub.flatMap((slug, matchIds) => matchIds.map(id => entryJson(slug, id.toString))))
  }

  private def entryJson(slug: ClubSlug, matchPath: String): String =
    s"""{"name":"M","url":"https://www.chess.com/club/matches/$matchPath","@id":"https://api.chess.com/pub/match/$matchPath","club":"https://api.chess.com/pub/club/${slug.value}","results":null,"board":null}"""

  private def finishedJson(entries: Seq[String]): String =
    s"""{"finished":[${entries.mkString(",")}],"in_progress":[],"registered":[]}"""

  /** Adds `Cache-Control: max-age=3600` + ETag and increments `counter` on every route hit. Lets the test prove
    * the cache layer served a second call from cache without touching the fake.
    */
  private def fakeChessComClientCounting(
    json: String,
    counter: Ref[Int]
  ): RIO[PostgresClient & BodyStore, ChessComClient] = {
    val routes: Routes[Any, Response] = Routes(
      Method.GET / "pub" / "player" / string("username") / "matches" -> handler { (_: String, _: Request) =>
        counter.update(_ + 1).as(
          Response.json(json)
            .addHeader(Header.CacheControl.MaxAge(3600))
            .addHeader(Header.ETag.Strong("v1"))
        )
      }
    )
    TestChessComClientSupport.fakeClient(routes)
  }

  override def spec: Spec[Any, Throwable] = suite("seedMatchesForPlayer")(
    testReadsAListAnotherJobCached,
    testEachClubQueuesItsOwnMatches,
    testSkipsLiveMatches,
    testUnreadableListIsNotMarkedRead,
    testActiveOnlyExcludesKnownSeedsNew
  ).provideShared(
    FreshSchemaLayer("test_seed_matches_player", Tables.ensureTables)
  ) @@ TestAspect.sequential

  /** The active-only fast-path's correctness crux: passing the club's known-match set as `excludeMatchIds` skips
    * re-seeding (hence re-fetching) matches we already have — chiefly recently-Finished ones — while a genuinely-new
    * match in the same listing is still ingested. Both halves are exercised in a single call against a listing that
    * mixes a known and a new finished match.
    */
  private def testActiveOnlyExcludesKnownSeedsNew =
    test("excludeMatchIds skips already-known matches but still seeds new ones") {
      val json    = playerMatchesJson(clubSlug -> List(8001, 8002)) // both finished; 8001 already known, 8002 new
      val knownId = ClubMatchId(8001)
      for {
        _       <- Club.upsert(club)
        _       <- Player.insertIfNew(player2)
        counter <- Ref.make(0)
        client  <- fakeChessComClientCounting(json, counter)
        seeded <- HistorySeeding.seedMatchesForPlayer(
          client = client,
          clubId = clubId,
          clubSlug = clubSlug,
          playerId = playerId2,
          username = username2,
          excludeMatchIds = Set(knownId)
        )
        pending <- HistoryPendingMatch.selectClub(clubId)
        _       <- ZIO.foreachDiscard(pending)(p => HistoryPendingMatch.delete(clubId, p.matchId))
        _       <- HistoryMemberQuery.deleteClub(clubId)
      } yield assertTrue(
        seeded == 1,                                      // only the new finished match seeded
        pending.map(_.matchId) == List(ClubMatchId(8002)) // known 8001 excluded; new 8002 ingested
      )
    }

  private def seed(client: ChessComClient, forClub: Club): RIO[PostgresClient, Int] =
    HistorySeeding.seedMatchesForPlayer(
      client = client,
      clubId = forClub.clubId,
      clubSlug = forClub.slug,
      playerId = playerId,
      username = username,
      excludeMatchIds = Set.empty
    )

  /** The matches queued for `forClub` and the players marked read for it, both then cleared for the next test. */
  private def takeResults(forClub: Club): RIO[PostgresClient, (Set[ClubMatchId], Set[PlayerId])] =
    for {
      pending <- HistoryPendingMatch.selectClub(forClub.clubId)
      queried <- HistoryMemberQuery.selectClubPlayerIds(forClub.clubId)
      _       <- ZIO.foreachDiscard(pending)(p => HistoryPendingMatch.delete(forClub.clubId, p.matchId))
      _       <- HistoryMemberQuery.deleteClub(forClub.clubId)
    } yield (pending.map(_.matchId).toSet, queried)

  private def testReadsAListAnotherJobCached =
    test("a member's list another job cached is read, and its matches queued") {
      for {
        _       <- clearCache
        _       <- Club.upsert(club)
        _       <- Player.insertIfNew(player)
        counter <- Ref.make(0)
        client  <- fakeChessComClientCounting(playerMatchesJson(clubSlug -> List(5001, 5002)), counter)
        // Another job's fetch: the list is in the cache before History first asks for it.
        _                  <- client.get[ApiPlayerMatches](ApiPlayerMatches.getUrl(username))
        seeded             <- seed(client, club)
        (pending, queried) <- takeResults(club)
        netCalls           <- counter.get
      } yield assertTrue(
        seeded == 2,
        pending == Set(ClubMatchId(5001), ClubMatchId(5002)),
        queried == Set(playerId),
        netCalls == 1 // within max-age, so History's own read came from the cache
      )
    }

  private def testEachClubQueuesItsOwnMatches =
    test("two clubs sharing a member each queue their own matches from that member's list") {
      val other = Club(ClubId(701), t0, ClubSlug("other-club"), "Other Club", None, None, None, None)
      val json  = playerMatchesJson(clubSlug -> List(6001), other.slug -> List(6002, 6003))
      for {
        _                            <- clearCache
        _                            <- Club.upsert(club)
        _                            <- Club.upsert(other)
        _                            <- Player.insertIfNew(player)
        counter                      <- Ref.make(0)
        client                       <- fakeChessComClientCounting(json, counter)
        _                            <- seed(client, club)
        _                            <- seed(client, other)
        (pending, queried)           <- takeResults(club)
        (otherPending, otherQueried) <- takeResults(other)
      } yield assertTrue(
        pending == Set(ClubMatchId(6001)),
        otherPending == Set(ClubMatchId(6002), ClubMatchId(6003)),
        queried == Set(playerId),
        otherQueried == Set(playerId)
      )
    }

  private def testSkipsLiveMatches =
    test("a live match on a member's list is neither queued nor counted as new") {
      for {
        _       <- clearCache
        _       <- Club.upsert(club)
        _       <- Player.insertIfNew(player)
        counter <- Ref.make(0)
        json = finishedJson(List(entryJson(clubSlug, "6501"), entryJson(clubSlug, "live/6502")))
        client             <- fakeChessComClientCounting(json, counter)
        seeded             <- seed(client, club)
        (pending, queried) <- takeResults(club)
      } yield assertTrue(seeded == 1, pending == Set(ClubMatchId(6501)), queried == Set(playerId))
    }

  private def testUnreadableListIsNotMarkedRead =
    test("a member whose list can't be read is not marked as read") {
      val routes: Routes[Any, Response] = Routes(
        Method.GET / "pub" / "player" / string("username") / "matches" -> handler { (_: String, _: Request) =>
          Response.status(Status.InternalServerError)
        }
      )
      for {
        _                  <- clearCache
        _                  <- Club.upsert(club)
        _                  <- Player.insertIfNew(player)
        client             <- TestChessComClientSupport.fakeClient(routes)
        exit               <- seed(client, club).exit
        (pending, queried) <- takeResults(club)
      } yield assertTrue(exit.isFailure, pending.isEmpty, queried.isEmpty)
    }

  // Each test serves its own list under the one member's URL, so none may start from another's cached copy.
  private val clearCache = connectZIO(sql"DELETE FROM api_response_cache".update.run())
}
