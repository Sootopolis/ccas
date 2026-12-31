package ccas.analysis.apps.history

import java.time.{Duration, Instant, LocalDateTime, ZoneOffset}

import zio.{Ref, RIO, ZIO}
import zio.http.*
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault}

import ccas.analysis.tables.{Club, ClubMatch, HistoryPendingMatch, Tables}
import ccas.api.club.ApiClubMatches
import ccas.api.misc.enums.{ClubMatchStatus, TimeClass}
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug}
import ccas.utils.ProgressDisplay
import ccas.utils.client.{BodyStore, ChessComClient, TestChessComClientSupport}
import ccas.utils.sql.FreshSchemaLayer
import ccas.utils.sql.PostgresClient

object TestSeedFromClubMatches extends ZIOSpecDefault {

  private object Times {
    val t0: Instant = LocalDateTime.of(2025, 6, 1, 0, 0).toInstant(ZoneOffset.UTC)
    val t1: Instant = t0.plus(Duration.ofDays(30))
  }

  private val clubId       = ClubId(500)
  private val clubSlug     = ClubSlug("test-club")
  private val club         = Club(clubId, Times.t0, clubSlug, "Test Club", None, None, None, None)
  private val opponentId   = ClubId(999)
  private val opponentClub = Club(opponentId, Times.t0, ClubSlug("other"), "Other Club", None, None, None, None)

  private def clubMatchRow(matchId: Long, status: ClubMatchStatus = ClubMatchStatus.Finished): ClubMatch =
    ClubMatch(
      matchId = ClubMatchId(matchId),
      name = s"Match $matchId",
      status = status,
      timeClass = TimeClass.Daily,
      startTime = Some(Times.t0),
      endTime = Option.when(status == ClubMatchStatus.Finished)(Times.t1),
      boards = 10,
      team1ClubIdOption = Some(clubId),
      team1ScoreX2 = 10,
      team2ClubIdOption = Some(ClubId(999)),
      team2ScoreX2 = 10,
      fetchedAt = Times.t1,
      processedBodyHash = None
    )

  private def apiClubMatchesJson(
    finishedIds: List[Long],
    inProgressIds: List[Long] = Nil,
    finishedLiveIds: List[Long] = Nil
  ): String = {
    def finishedEntry(id: Long): String =
      s"""{"name":"Match $id","@id":"https://api.chess.com/pub/match/$id","opponent":"https://api.chess.com/pub/club/other","time_class":"daily","start_time":${Times.t0.getEpochSecond},"result":"win"}"""
    def finishedLiveEntry(id: Long): String =
      s"""{"name":"Match $id","@id":"https://api.chess.com/pub/match/live/$id","opponent":"https://api.chess.com/pub/club/other","time_class":"blitz","start_time":${Times.t0.getEpochSecond},"result":"win"}"""
    def inProgressEntry(id: Long): String =
      s"""{"name":"Match $id","@id":"https://api.chess.com/pub/match/$id","opponent":"https://api.chess.com/pub/club/other","time_class":"daily","start_time":${Times.t0.getEpochSecond}}"""
    val finished = finishedIds.map(finishedEntry) ++ finishedLiveIds.map(finishedLiveEntry)
    s"""{"finished":[${finished.mkString(",")}],"in_progress":[${inProgressIds.map(
        inProgressEntry
      ).mkString(",")}],"registered":[]}"""
  }

  private def fakeChessComClient(
    clubMatchesJson: String
  ): RIO[PostgresClient & BodyStore, ChessComClient] = {
    val routes: Routes[Any, Response] = Routes(
      Method.GET / "pub" / "club" / string("club") / "matches" -> handler { (_: String, _: Request) =>
        Response.json(clubMatchesJson)
      }
    )
    TestChessComClientSupport.fakeClient(routes)
  }

  /** Variant that adds `Cache-Control: max-age=3600` + an ETag and increments `counter` on every route hit. Lets
    * tests prove the cache layer served a second call from cache without touching the fake.
    */
  private def fakeChessComClientCounting(
    clubMatchesJson: String,
    counter: Ref[Int]
  ): RIO[PostgresClient & BodyStore, ChessComClient] = {
    val routes: Routes[Any, Response] = Routes(
      Method.GET / "pub" / "club" / string("club") / "matches" -> handler { (_: String, _: Request) =>
        counter.update(_ + 1).as(
          Response.json(clubMatchesJson)
            .addHeader(Header.CacheControl.MaxAge(3600))
            .addHeader(Header.ETag.Strong("v1"))
        )
      }
    )
    TestChessComClientSupport.fakeClient(routes)
  }

  override def spec: Spec[Any, Throwable] = suite("seedFromClubMatches")(
    testSkipsKnownMatches,
    testSeedsAllWhenNoneKnown,
    testSeedsNewAlongsideKnown,
    testSkipsLiveMatches,
    testEmptyMatchesListSeedsNothing,
    testFailsWhenListUnread,
    testReadsAListAnotherJobCached
  ).provideShared(
    FreshSchemaLayer("test_seed_club", Tables.ensureTables)
  ) @@ TestAspect.sequential

  private def testSkipsKnownMatches = test("returns 0 and seeds nothing when all matches are already known") {
    val json = apiClubMatchesJson(List(1001, 1002))
    for {
      _      <- Club.upsert(club)
      _      <- Club.upsert(opponentClub)
      _      <- ClubMatch.upsert(clubMatchRow(1001))
      _      <- ClubMatch.upsert(clubMatchRow(1002))
      client <- fakeChessComClient(json)
      count <- HistorySeeding.seedFromClubMatches(client, clubId, clubSlug)
        .provideSomeEnvironment[PostgresClient](_.add[ProgressDisplay](ProgressDisplay.make(enabled = false)))
      pending <- HistoryPendingMatch.selectClub(clubId)
    } yield assertTrue(count == 0, pending.isEmpty)
  }

  private def testSeedsAllWhenNoneKnown = test("seeds all matches when none are in club_match") {
    val json = apiClubMatchesJson(List(2001, 2002, 2003))
    for {
      _      <- Club.upsert(club)
      _      <- Club.upsert(opponentClub)
      client <- fakeChessComClient(json)
      count <- HistorySeeding.seedFromClubMatches(client, clubId, clubSlug)
        .provideSomeEnvironment[PostgresClient](_.add[ProgressDisplay](ProgressDisplay.make(enabled = false)))
      pending <- HistoryPendingMatch.selectClub(clubId)
      _       <- ZIO.foreachDiscard(pending)(p => HistoryPendingMatch.delete(clubId, p.matchId))
    } yield assertTrue(
      count == 3,
      pending.map(_.matchId).toSet == Set(ClubMatchId(2001), ClubMatchId(2002), ClubMatchId(2003))
    )
  }

  private def testSeedsNewAlongsideKnown = test("seeds only new matches when some are already known") {
    val json = apiClubMatchesJson(List(3001, 3002, 3003))
    for {
      _      <- Club.upsert(club)
      _      <- Club.upsert(opponentClub)
      _      <- ClubMatch.upsert(clubMatchRow(3001))
      client <- fakeChessComClient(json)
      count <- HistorySeeding.seedFromClubMatches(client, clubId, clubSlug)
        .provideSomeEnvironment[PostgresClient](_.add[ProgressDisplay](ProgressDisplay.make(enabled = false)))
      pending <- HistoryPendingMatch.selectClub(clubId)
      _       <- ZIO.foreachDiscard(pending)(p => HistoryPendingMatch.delete(clubId, p.matchId))
    } yield assertTrue(
      count == 2,
      pending.map(_.matchId).toSet == Set(ClubMatchId(3002), ClubMatchId(3003))
    )
  }

  private def testSkipsLiveMatches =
    test("a live match on the club's list is neither queued nor counted as new") {
      val json = apiClubMatchesJson(List(3501), finishedLiveIds = List(3502))
      for {
        _      <- Club.upsert(club)
        client <- fakeChessComClient(json)
        count <- HistorySeeding.seedFromClubMatches(client, clubId, clubSlug)
          .provideSomeEnvironment[PostgresClient](_.add[ProgressDisplay](ProgressDisplay.make(enabled = false)))
        pending <- HistoryPendingMatch.selectClub(clubId)
        _       <- ZIO.foreachDiscard(pending)(p => HistoryPendingMatch.delete(clubId, p.matchId))
      } yield assertTrue(count == 1, pending.map(_.matchId) == List(ClubMatchId(3501)))
    }

  private def testEmptyMatchesListSeedsNothing = test("returns 0 when API returns empty match lists") {
    val json = apiClubMatchesJson(Nil)
    for {
      _      <- Club.upsert(club)
      client <- fakeChessComClient(json)
      count <- HistorySeeding.seedFromClubMatches(client, clubId, clubSlug)
        .provideSomeEnvironment[PostgresClient](_.add[ProgressDisplay](ProgressDisplay.make(enabled = false)))
      pending <- HistoryPendingMatch.selectClub(clubId)
    } yield assertTrue(count == 0, pending.isEmpty)
  }

  private def fakeChessComClientError: RIO[PostgresClient & BodyStore, ChessComClient] = {
    val routes: Routes[Any, Response] = Routes(
      Method.GET / "pub" / "club" / string("club") / "matches" -> handler { (_: String, _: Request) =>
        Response.status(Status.InternalServerError)
      }
    )
    TestChessComClientSupport.fakeClient(routes)
  }

  private def testFailsWhenListUnread = test("fails when the club's list can't be read") {
    for {
      _      <- Club.upsert(club)
      client <- fakeChessComClientError
      result <- HistorySeeding.seedFromClubMatches(client, clubId, clubSlug)
        .provideSomeEnvironment[PostgresClient](_.add[ProgressDisplay](ProgressDisplay.make(enabled = false)))
        .either
    } yield assertTrue(result.isLeft)
  }

  private def testReadsAListAnotherJobCached =
    test("a club's list another job cached is read, and its new matches queued") {
      val json = apiClubMatchesJson(List(4001, 4002))
      for {
        _       <- Club.upsert(club)
        _       <- Club.upsert(opponentClub)
        _       <- ClubMatch.upsert(clubMatchRow(4001))
        counter <- Ref.make(0)
        client  <- fakeChessComClientCounting(json, counter)
        // Another job's fetch: the list is in the cache before History first asks for it.
        _ <- client.get[ApiClubMatches](ApiClubMatches.getUrl(clubSlug))
        count <- HistorySeeding.seedFromClubMatches(client, clubId, clubSlug)
          .provideSomeEnvironment[PostgresClient](_.add[ProgressDisplay](ProgressDisplay.make(enabled = false)))
        pending  <- HistoryPendingMatch.selectClub(clubId)
        _        <- ZIO.foreachDiscard(pending)(p => HistoryPendingMatch.delete(clubId, p.matchId))
        netCalls <- counter.get
      } yield assertTrue(
        count == 1,
        pending.map(_.matchId) == List(ClubMatchId(4002)),
        netCalls == 1 // within max-age, so History's own read came from the cache
      )
    }
}
