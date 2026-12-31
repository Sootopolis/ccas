package ccas.analysis.tables

import java.time.{Duration, Instant, LocalDateTime, ZoneOffset}

import com.augustnagro.magnum.{sql, BatchUpdateResult}
import zio.ZIO
import zio.test.{assertCompletes, assertTrue, Spec, TestAspect, ZIOSpecDefault}

import ccas.api.misc.enums.{ClubMatchStatus, PlayerStatusCategory, TimeClass}
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug, Elo, PlayerId, Username}
import ccas.utils.sql.{FreshSchemaLayer, TestDbCleanup}
import ccas.utils.sql.PostgresClient.connectZIO

object TestClubMatchSql extends ZIOSpecDefault {
  override def spec: Spec[Any, Throwable] = suite("TestClubMatchSql")(
    testCreateTables,
    testClubMatchUpsert,
    testClubMatchUpsertUpdate,
    testClubMatchUpsertKeepsClubs,
    testClubMatchSelectMatchIdsForClub,
    testClubMatchSelectLatestStart,
    testClubMatchSelectStaleForClub,
    testClubMatchSelectActiveForClub,
    testClubMatchSelectSettledForClub,
    testClubMatchSelectSettledForRefresh,
    testClubMatchMarkAborted,
    testClubMatchSelectStaleExcludesAborted,
    testClubMatchInferClubMatchRefIsLive,
    testClubMatchRefFindOrInfer,
    testClubMatchBoardInsertAndSelect,
    testClubMatchBoardNullableGameFields,
    testReplacingOneBoardsResults,
    testClubMatchBoardDeleteBoards,
    testSightingsOfAClubsMatches,
    testOpponentsOfAClubsFinishedMatches,
    testOpponentsMostRecentFirst,
    testHistoryPendingMatchInsert,
    testHistoryPendingMatchCount,
    testHistoryPendingMatchBatch,
    testHistoryPendingMatchSelectClubBatch,
    testHistoryPendingMatchDelete,
    testHistoryPendingMatchUpdateStatus,
    testHistoryPendingMatchCountNew,
    testHistoryPendingMatchSelectClubBatchFiltersStatus,
    testHistoryPendingMatchResetStatuses,
    testHistoryMemberQueryUpsert,
    testHistoryMemberQueryDeleteClub,
    testHistoryRunInsertAndComplete,
    testUnresolvedBoardPlayerInsertAndSelect,
    testUnresolvedBoardPlayerDoNothing,
    testUnresolvedBoardPlayerDelete,
    testUnresolvedMatchClubInsertAndSelect,
    testUnresolvedMatchClubDoNothing,
    testUnresolvedMatchClubDelete,
    testClubMatchUpdateTeamClubId,
    testClubMatchBoardUpdatePlayerId,
    testClubMatchBoardInferPlayerMatchRefIsLive,
    testPlayerMatchRefUpsert,
    testPlayerMatchRefFindOrInfer,
    testClubMatchSelectProcessedBodyHash
  ).provideShared(
    FreshSchemaLayer(schema = "test_club_match_sql", onInit = Tables.ensureTables)
  ) @@ TestAspect.sequential

  private object Times {
    val t0: Instant = LocalDateTime.of(2025, 6, 1, 0, 0).toInstant(ZoneOffset.UTC)
    val t1: Instant = t0.plus(Duration.ofDays(1))
    val t2: Instant = t0.plus(Duration.ofDays(2))
    val t3: Instant = t0.plus(Duration.ofDays(30))
    val t4: Instant = t0.plus(Duration.ofDays(120))
  }

  private val clubA = Club(ClubId(300), Times.t0, ClubSlug("club-a"), "Club A", None, None, None, None)
  private val clubB = Club(ClubId(301), Times.t0, ClubSlug("club-b"), "Club B", None, None, None, None)

  private val player0 =
    Player(PlayerId(50), Times.t0, Username("p0"), PlayerStatusCategory.Active, None, Times.t0)
  private val player1 =
    Player(PlayerId(51), Times.t0, Username("p1"), PlayerStatusCategory.Active, None, Times.t0)

  private val matchFinished = ClubMatch(
    matchId = ClubMatchId(1001),
    name = "Club A vs Club B",
    status = ClubMatchStatus.Finished,
    timeClass = TimeClass.Daily,
    startTime = Some(Times.t0),
    endTime = Some(Times.t1),
    boards = 5,
    team1ClubIdOption = Some(clubA.clubId),
    team1ScoreX2 = 12,
    team2ClubIdOption = Some(clubB.clubId),
    team2ScoreX2 = 8,
    fetchedAt = Times.t2,
    processedBodyHash = None
  )

  private val matchInProgress = ClubMatch(
    matchId = ClubMatchId(1002),
    name = "Club A vs Unknown",
    status = ClubMatchStatus.InProgress,
    timeClass = TimeClass.Daily,
    startTime = Some(Times.t1),
    endTime = None,
    boards = 3,
    team1ClubIdOption = Some(clubA.clubId),
    team1ScoreX2 = 4,
    team2ClubIdOption = None,
    team2ScoreX2 = 2,
    fetchedAt = Times.t2,
    processedBodyHash = None
  )

  // --- ClubMatch tests ---

  private def testCreateTables = test("createTables") {
    for {
      _ <- ZIO.foreachDiscard(List(clubA, clubB))(Club.upsert)
      _ <- Player.writeBatch(inserted = List(player0, player1), updated = Nil)
    } yield assertCompletes
  }

  private def testClubMatchUpsert = test("ClubMatch upsert insert") {
    for {
      _      <- ClubMatch.upsert(matchFinished)
      result <- ClubMatch.selectId(matchFinished.matchId)
    } yield assertTrue(result.contains(matchFinished))
  }

  private def testClubMatchUpsertUpdate = test("ClubMatch upsert update") {
    val updated = matchFinished.copy(team1ScoreX2 = 14, fetchedAt = Times.t3)
    for {
      _      <- ClubMatch.upsert(updated)
      result <- ClubMatch.selectId(matchFinished.matchId)
    } yield assertTrue(
      result.contains(updated),
      result.get.team1ScoreX2 == 14,
      result.get.fetchedAt == Times.t3
    )
  }

  private def testClubMatchUpsertKeepsClubs =
    test("a match read again keeps its stored clubs where they could not be looked up, and takes those that could") {
      def readAgain(team1: Option[ClubId], team2: Option[ClubId]) =
        ClubMatch.upsert(matchFinished.copy(team1ClubIdOption = team1, team2ClubIdOption = team2)) *>
          ClubMatch.selectId(matchFinished.matchId).map(_.map(row => (row.team1ClubIdOption, row.team2ClubIdOption)))
      val (a, b) = (Some(clubA.clubId), Some(clubB.clubId))
      for {
        _        <- ZIO.foreachDiscard(List(clubA, clubB))(Club.upsert)
        _        <- readAgain(a, b)
        notFound <- readAgain(None, None)
        swapped  <- readAgain(b, a)
        _        <- ClubMatch.upsert(matchFinished)
      } yield assertTrue(notFound.contains((a, b)), swapped.contains((b, a)))
    }

  private def testClubMatchSelectMatchIdsForClub = test("selectMatchIdsForClub") {
    for {
      _       <- ClubMatch.upsert(matchFinished.copy(fetchedAt = Times.t2)) // restore original
      _       <- ClubMatch.upsert(matchInProgress)
      idsA    <- ClubMatch.selectMatchIdsForClub(clubA.clubId)
      idsB    <- ClubMatch.selectMatchIdsForClub(clubB.clubId)
      idsNone <- ClubMatch.selectMatchIdsForClub(ClubId(999))
    } yield assertTrue(
      idsA == Set(ClubMatchId(1001), ClubMatchId(1002)),
      idsB == Set(ClubMatchId(1001)),
      idsNone.isEmpty
    )
  }

  private def testClubMatchSelectLatestStart =
    test(
      "selectLatestStartForClub returns the latest start, not one only planned for a match in registration or aborted"
    ) {
      // Its own clubs and matches, so it reads nothing an earlier test wrote. Club C plays a finished match against D
      // (t0) and one in progress (t1); D also has one in registration and one aborted, each with a planned start.
      val clubC = clubA.copy(clubId = ClubId(320), slug = ClubSlug("club-c"), name = "Club C")
      val clubD = clubB.copy(clubId = ClubId(321), slug = ClubSlug("club-d"), name = "Club D")
      val finished = matchFinished.copy(
        matchId = ClubMatchId(1101),
        team1ClubIdOption = Some(clubC.clubId),
        team2ClubIdOption = Some(clubD.clubId)
      )
      val inProgress = matchInProgress.copy(matchId = ClubMatchId(1102), team1ClubIdOption = Some(clubC.clubId))
      val registered = matchFinished.copy(
        matchId = ClubMatchId(1103),
        status = ClubMatchStatus.Registration,
        startTime = Some(Times.t4),
        endTime = None,
        team1ClubIdOption = Some(clubD.clubId),
        team2ClubIdOption = None
      )
      val aborted = registered.copy(
        matchId = ClubMatchId(1104),
        status = ClubMatchStatus.Aborted,
        startTime = Some(Times.t3)
      )
      for {
        _          <- ZIO.foreachDiscard(List(clubC, clubD))(Club.upsert)
        _          <- ZIO.foreachDiscard(List(finished, inProgress, registered, aborted))(ClubMatch.upsert)
        latestC    <- ClubMatch.selectLatestStartForClub(clubC.clubId)
        latestD    <- ClubMatch.selectLatestStartForClub(clubD.clubId)
        latestNone <- ClubMatch.selectLatestStartForClub(ClubId(999))
        _          <- connectZIO(sql"DELETE FROM club_match WHERE match_id IN (1101, 1102, 1103, 1104)".update.run())
      } yield assertTrue(
        latestC.contains(Times.t1),
        latestD.contains(Times.t0),
        latestNone.isEmpty
      )
    }

  private def testClubMatchSelectStaleForClub = test("selectStaleForClub returns non-finished and stale finished") {
    // matchFinished: end_time=Times.t1, fetched_at=Times.t2. Stale if fetched_at < end_time + 90 days.
    // Times.t2 < Times.t1 + 90 days → stale.
    // matchInProgress: not finished → always stale.
    for {
      staleA <- ClubMatch.selectStaleForClub(clubA.clubId)
    } yield assertTrue(
      staleA.toSet == Set(ClubMatchId(1001), ClubMatchId(1002))
    )
  }

  private def testClubMatchSelectActiveForClub =
    test("selectActiveForClub returns only Registration + InProgress, excluding Finished") {
      // Base state: matchFinished (1001, Finished, clubA+clubB) and matchInProgress (1002, InProgress, clubA only).
      // Active-only must drop the Finished row entirely (regardless of stale window) and keep InProgress.
      for {
        activeA <- ClubMatch.selectActiveForClub(clubA.clubId)
        activeB <- ClubMatch.selectActiveForClub(clubB.clubId)
      } yield assertTrue(
        activeA.toSet == Set(ClubMatchId(1002)), // InProgress only; 1001 Finished excluded
        activeB.isEmpty                          // clubB only has the Finished match
      )
    }

  private def testClubMatchSelectSettledForClub =
    test("selectSettledMatchIdsForClub returns only finished matches fetched past stale window") {
      // Upsert matchFinished with fetchedAt=t4 (day 120). end_time=t1 (day 1).
      // t4 >= t1 + 90 days (day 91) → settled.
      // matchInProgress is not finished → never settled.
      val settled = matchFinished.copy(fetchedAt = Times.t4)
      for {
        _           <- ClubMatch.upsert(settled)
        settledA    <- ClubMatch.selectSettledMatchIdsForClub(clubA.clubId)
        settledB    <- ClubMatch.selectSettledMatchIdsForClub(clubB.clubId)
        settledNone <- ClubMatch.selectSettledMatchIdsForClub(ClubId(999))
        // Also verify it's no longer stale
        staleA <- ClubMatch.selectStaleForClub(clubA.clubId)
        // Restore original fetchedAt for subsequent tests
        _ <- ClubMatch.upsert(matchFinished)
      } yield assertTrue(
        settledA == Set(ClubMatchId(1001)),
        settledB == Set(ClubMatchId(1001)),
        settledNone.isEmpty,
        staleA.toSet == Set(ClubMatchId(1002)) // only matchInProgress is stale now
      )
    }

  private def testClubMatchSelectSettledForRefresh =
    test("selectSettledForRefreshBatch and countSettledForRefresh filter by cutoffTime") {
      // Make matchFinished settled: fetchedAt=t4 (day 120) >= endTime(day 1) + 90 days
      val settled     = matchFinished.copy(fetchedAt = Times.t4)
      val cutoffAfter = Times.t4.plus(Duration.ofSeconds(1))
      for {
        _ <- ClubMatch.upsert(settled)
        // cutoffTime after fetchedAt → match is included
        count <- ClubMatch.countSettledForRefresh(clubA.clubId, cutoffAfter)
        batch <- ClubMatch.selectSettledForRefreshBatch(clubA.clubId, cutoffAfter, 100, ClubMatchId(0))
        // cutoffTime equal to fetchedAt → match is NOT included (fetchedAt < cutoffTime is false)
        countExact <- ClubMatch.countSettledForRefresh(clubA.clubId, Times.t4)
        batchExact <- ClubMatch.selectSettledForRefreshBatch(clubA.clubId, Times.t4, 100, ClubMatchId(0))
        // matchInProgress is not settled → never included
        // Cursor advancement: afterMatchId = 1001 should exclude match 1001
        batchCursor <- ClubMatch.selectSettledForRefreshBatch(clubA.clubId, cutoffAfter, 100, ClubMatchId(1001))
        _           <- ClubMatch.upsert(matchFinished) // restore
      } yield assertTrue(
        count == 1L,
        batch == List(ClubMatchId(1001)),
        countExact == 0L,
        batchExact.isEmpty,
        batchCursor.isEmpty // cursor past 1001 excludes the only settled match
      )
    }

  private def testClubMatchMarkAborted = test("markAborted flips status to Aborted; returns 0 for unknown match") {
    val target = matchInProgress.matchId
    val now    = Instant.parse("2026-05-07T10:00:00Z")
    for {
      hit   <- ClubMatch.markAborted(target, now)
      after <- ClubMatch.selectId(target)
      miss  <- ClubMatch.markAborted(ClubMatchId(99_999), now)
      _     <- ClubMatch.upsert(matchInProgress) // restore for downstream tests
    } yield assertTrue(
      hit == 1,
      after.exists(_.status == ClubMatchStatus.Aborted),
      after.exists(_.fetchedAt == now),
      miss == 0
    )
  }

  private def testClubMatchSelectStaleExcludesAborted =
    test("selectStaleForClub excludes Aborted rows") {
      val abortedId = ClubMatchId(1009)
      val aborted = matchFinished.copy(
        matchId = abortedId,
        status = ClubMatchStatus.Aborted,
        endTime = None,
        team2ClubIdOption = None,
        fetchedAt = Times.t2
      )
      for {
        _      <- ClubMatch.upsert(aborted)
        staleA <- ClubMatch.selectStaleForClub(clubA.clubId)
        _      <- connectZIO(sql"DELETE FROM club_match WHERE match_id = $abortedId".update.run())
      } yield assertTrue(!staleA.contains(abortedId))
    }

  private def testClubMatchInferClubMatchRefIsLive =
    test("inferClubMatchRef derives isLive from time_class") {
      val clubRefId = ClubId(310)
      val clubRef   = Club(clubRefId, Times.t0, ClubSlug("club-ref-test"), "Club Ref Test", None, None, None, None)
      val dailyMatch = matchFinished.copy(
        matchId = ClubMatchId(2001),
        timeClass = TimeClass.Daily,
        team1ClubIdOption = Some(clubRefId),
        team2ClubIdOption = None
      )
      val liveMatch = matchFinished.copy(
        matchId = ClubMatchId(2002),
        timeClass = TimeClass.Blitz,
        team1ClubIdOption = None,
        team2ClubIdOption = Some(clubRefId)
      )
      for {
        _        <- Club.upsert(clubRef)
        _        <- ClubMatch.upsert(dailyMatch)
        dailyRef <- ClubMatch.inferClubMatchRef(clubRefId)
        _        <- connectZIO(sql"DELETE FROM club_match WHERE match_id = 2001".update.run())
        _        <- ClubMatch.upsert(liveMatch)
        liveRef  <- ClubMatch.inferClubMatchRef(clubRefId)
        _        <- connectZIO(sql"DELETE FROM club_match WHERE match_id = 2002".update.run())
        _        <- TestDbCleanup.deleteClub(clubRefId)
      } yield assertTrue(
        dailyRef.exists(r => !r.isLive && r.isTeam1 && r.matchId == ClubMatchId(2001)),
        liveRef.exists(r => r.isLive && !r.isTeam1 && r.matchId == ClubMatchId(2002))
      )
    }

  private def testClubMatchRefFindOrInfer =
    test("ClubMatchRef.findOrInfer prefers explicit, infers and promotes otherwise, returns None when neither") {
      val c           = ClubId(311)
      val explicitRef = ClubMatchRef(clubId = c, matchId = ClubMatchId(2100), isLive = true, isTeam1 = false)
      val inferableMatch = matchFinished.copy(
        matchId = ClubMatchId(2101),
        timeClass = TimeClass.Blitz,
        team1ClubIdOption = Some(c),
        team2ClubIdOption = None
      )
      for {
        _ <- Club.upsert(Club(c, Times.t0, ClubSlug("foi-club"), "FoI Club", None, None, None, None))

        _     <- ClubMatchRef.upsert(explicitRef)
        tier1 <- ClubMatchRef.findOrInfer(c)
        _     <- connectZIO(sql"DELETE FROM club_match_ref WHERE club_id = $c".update.run())

        _        <- ClubMatch.upsert(inferableMatch)
        tier2    <- ClubMatchRef.findOrInfer(c)
        promoted <- ClubMatchRef.selectId(c)
        _        <- connectZIO(sql"DELETE FROM club_match_ref WHERE club_id = $c".update.run())
        _        <- connectZIO(sql"DELETE FROM club_match WHERE match_id = ${inferableMatch.matchId}".update.run())

        miss       <- ClubMatchRef.findOrInfer(c)
        stillEmpty <- ClubMatchRef.selectId(c)

        _ <- TestDbCleanup.deleteClub(c)
      } yield assertTrue(
        tier1.contains(explicitRef),
        tier2.exists(r => r.matchId == inferableMatch.matchId && r.isLive && r.isTeam1),
        promoted.exists(_.matchId == inferableMatch.matchId),
        miss.isEmpty,
        stillEmpty.isEmpty
      )
    }

  // --- ClubMatchBoard tests ---

  private val boardA = ClubMatchBoard(
    matchId = matchFinished.matchId,
    board = 1,
    team1PlayerIdOption = Some(player0.playerId),
    team1FairPlay = false,
    team2PlayerIdOption = Some(player1.playerId),
    team2FairPlay = false,
    team1ScoreX2 = 2,
    team2ScoreX2 = 2
  )

  private val boardB = ClubMatchBoard(
    matchId = matchFinished.matchId,
    board = 2,
    team1PlayerIdOption = Some(player1.playerId),
    team1FairPlay = false,
    team2PlayerIdOption = None,
    team2FairPlay = false,
    team1ScoreX2 = 1,
    team2ScoreX2 = 1
  )

  private def testClubMatchBoardInsertAndSelect = test("ClubMatchBoard insertBatch and selectMatch") {
    for {
      _       <- ClubMatchBoard.insertBatch(List(boardA, boardB))
      results <- ClubMatchBoard.selectMatch(matchFinished.matchId)
    } yield assertTrue(results.toSet == Set(boardA, boardB))
  }

  private def testClubMatchBoardNullableGameFields = test("ClubMatchBoard with null player IDs round-trips") {
    val noPlayers = ClubMatchBoard(
      matchId = matchFinished.matchId,
      board = 3,
      team1PlayerIdOption = None,
      team1FairPlay = true,
      team2PlayerIdOption = None,
      team2FairPlay = false,
      team1ScoreX2 = 0,
      team2ScoreX2 = 0
    )
    for {
      _       <- ClubMatchBoard.insertBatch(List(noPlayers))
      results <- ClubMatchBoard.selectMatch(matchFinished.matchId)
      board3 = results.find(_.board == 3).get
    } yield assertTrue(
      board3 == noPlayers,
      board3.team1PlayerIdOption.isEmpty,
      board3.team1FairPlay
    )
  }

  private def testReplacingOneBoardsResults =
    test("a board's result and games are replaced without touching its players or the match's other boards") {
      def game(board: ClubMatchBoard, team1IsWhite: Boolean) = ClubMatchGame(
        matchId = board.matchId,
        board = board.board,
        team1IsWhite = team1IsWhite,
        gameIdOption = None,
        startTime = None,
        endTime = None,
        winner = None,
        detail = None,
        team1Rating = None,
        team2Rating = None
      )
      // A match of its own, which it deletes: the tests around it count the shared one's boards.
      val clubMatch =
        matchFinished.copy(matchId = ClubMatchId(1682), team1ClubIdOption = None, team2ClubIdOption = None)
      val replaced = boardA.copy(matchId = clubMatch.matchId)
      val other    = boardB.copy(matchId = clubMatch.matchId)
      val scored   = replaced.copy(team1FairPlay = true, team2FairPlay = true, team1ScoreX2 = 1, team2ScoreX2 = 3)
      for {
        _       <- ZIO.foreachDiscard(List(player0, player1))(Player.insertIfNew)
        _       <- ClubMatch.upsert(clubMatch) *> ClubMatchBoard.insertBatch(List(replaced, other))
        _       <- ClubMatchGame.insertBatch(List(game(replaced, true), game(replaced, false), game(other, true)))
        updated <- ClubMatchBoard.updateResult(scored.copy(team1PlayerIdOption = None, team2PlayerIdOption = None))
        deleted <- ClubMatchGame.deleteBoard(replaced.matchId, replaced.board)
        boards  <- ClubMatchBoard.selectMatch(clubMatch.matchId)
        games   <- ClubMatchGame.selectMatch(clubMatch.matchId)
        _       <- ClubMatchBoard.deleteBoards(clubMatch.matchId, boards.map(_.board))
        _       <- connectZIO(sql"DELETE FROM club_match WHERE match_id = ${clubMatch.matchId}".update.run())
      } yield assertTrue(
        (updated, deleted) == (1, 2),
        boards.toSet == Set(scored, other),
        games == List(game(other, true))
      )
    }

  private def testClubMatchBoardDeleteBoards = test("ClubMatchBoard deleteBoards deletes the boards named, no others") {
    val matchId = matchFinished.matchId
    for {
      before  <- ClubMatchBoard.selectMatch(matchId)
      none    <- ClubMatchBoard.deleteBoards(matchId, Nil)
      deleted <- ClubMatchBoard.deleteBoards(matchId, before.tail.map(_.board))
      left    <- ClubMatchBoard.selectMatch(matchId)
      last    <- ClubMatchBoard.deleteBoards(matchId, before.map(_.board))
      results <- ClubMatchBoard.selectMatch(matchId)
    } yield assertTrue(
      (none, deleted, last) == (0, 2, 1),
      left == before.take(1),
      results.isEmpty
    )
  }

  private def matchBetween(id: Long, team1: Option[Club], team2: Option[Club]): ClubMatch =
    matchFinished.copy(
      matchId = ClubMatchId(id),
      team1ClubIdOption = team1.map(_.clubId),
      team2ClubIdOption = team2.map(_.clubId)
    )

  private def player(id: Long, name: String): Player =
    Player(PlayerId(id), Times.t0, Username(name), PlayerStatusCategory.Active, None, Times.t0)

  private def boardBetween(id: Long, number: Short, team1: Option[Player], team2: Option[Player]): ClubMatchBoard =
    boardA.copy(
      matchId = ClubMatchId(id),
      board = number,
      team1PlayerIdOption = team1.map(_.playerId),
      team2PlayerIdOption = team2.map(_.playerId)
    )

  /** A match not yet started has no sighting, the other team's club can be unresolved, and a player only ever met
    * against the club has none.
    */
  private def testSightingsOfAClubsMatches =
    test("sightings are the started boards of each player on the club's side of one, and its players are those") {
      val opponent =
        Player(PlayerId(62), Times.t0, Username("only-against"), PlayerStatusCategory.Active, None, Times.t0)
      def clubMatch(id: Long, team1: Option[Club], team2: Option[Club], startTime: Option[Instant]) =
        matchBetween(id, team1 = team1, team2 = team2).copy(startTime = startTime)
      val matches = List(
        clubMatch(id = 1501, team1 = Some(clubA), team2 = Some(clubB), startTime = Some(Times.t0)),
        clubMatch(id = 1502, team1 = None, team2 = Some(clubA), startTime = Some(Times.t1)),
        clubMatch(id = 1503, team1 = Some(clubA), team2 = Some(clubB), startTime = None),
        clubMatch(id = 1504, team1 = Some(clubB), team2 = None, startTime = Some(Times.t2)),
        clubMatch(id = 1505, team1 = Some(clubA), team2 = Some(clubB), startTime = Some(Times.t3))
      )
      val boards = List(
        boardBetween(id = 1501, number = 1, team1 = Some(player0), team2 = Some(player1)),
        boardBetween(id = 1501, number = 2, team1 = None, team2 = Some(player1)),
        boardBetween(id = 1502, number = 1, team1 = Some(player1), team2 = Some(player0)),
        boardBetween(id = 1503, number = 1, team1 = Some(player1), team2 = Some(player0)),
        boardBetween(id = 1504, number = 1, team1 = Some(player0), team2 = Some(player1)),
        boardBetween(id = 1505, number = 1, team1 = Some(player1), team2 = Some(opponent))
      )
      def sighting(player: Player, at: Instant, forClub: Boolean) =
        ClubMatchBoard.Sighting(playerId = player.playerId, startTime = at, forClub = forClub)
      val cleanUp = connectZIO {
        sql"DELETE FROM club_match_board WHERE match_id BETWEEN 1501 AND 1505".update.run()
        sql"DELETE FROM club_match WHERE match_id BETWEEN 1501 AND 1505".update.run()
      }
      (for {
        _         <- Player.insertIfNew(opponent)
        _         <- ZIO.foreachDiscard(matches)(ClubMatch.upsert)
        _         <- ClubMatchBoard.insertBatch(boards)
        sightings <- ClubMatchBoard.selectSightings(clubA.clubId)
        ownIds    <- ClubMatchBoard.selectPlayerIdsForClub(clubA.clubId)
      } yield assertTrue(
        sightings.sortBy(s => (s.startTime, s.playerId.value)) == List(
          sighting(player = player0, at = Times.t0, forClub = true),
          sighting(player = player1, at = Times.t0, forClub = false),
          sighting(player = player1, at = Times.t0, forClub = false),
          sighting(player = player0, at = Times.t1, forClub = true),
          sighting(player = player1, at = Times.t1, forClub = false),
          sighting(player = player1, at = Times.t3, forClub = true)
        ),
        ownIds == Set(player0.playerId, player1.playerId)
      )).ensuring(cleanUp.orDie)
    }

  /** The other team's club can be unresolved, and so can the player across the board. */
  private def testOpponentsOfAClubsFinishedMatches =
    test("a club's opponents are the players across from it on the boards of its finished matches") {
      val own             = player(70, "own-player")
      val metAsTeam1      = player(71, "met-as-team-1")
      val metAsTeam2      = player(72, "met-as-team-2")
      val metWhileRunning = player(73, "met-while-running")
      val neverMet        = player(74, "never-met")
      val players         = List(own, metAsTeam1, metAsTeam2, metWhileRunning, neverMet)
      val running         = ClubMatchStatus.InProgress
      val matches = List(
        matchBetween(id = 1511, team1 = Some(clubA), team2 = Some(clubB)),
        matchBetween(id = 1512, team1 = None, team2 = Some(clubA)),
        matchBetween(id = 1513, team1 = Some(clubA), team2 = Some(clubB)).copy(status = running),
        matchBetween(id = 1514, team1 = Some(clubB), team2 = Some(clubA)).copy(status = running),
        matchBetween(id = 1515, team1 = Some(clubB), team2 = None)
      )
      val boards = List(
        boardBetween(id = 1511, number = 1, team1 = Some(own), team2 = Some(metAsTeam2)),
        boardBetween(id = 1511, number = 2, team1 = Some(own), team2 = None),
        boardBetween(id = 1512, number = 1, team1 = Some(metAsTeam1), team2 = Some(own)),
        boardBetween(id = 1512, number = 2, team1 = None, team2 = Some(own)),
        boardBetween(id = 1513, number = 1, team1 = Some(own), team2 = Some(metWhileRunning)),
        boardBetween(id = 1514, number = 1, team1 = Some(metWhileRunning), team2 = Some(own)),
        boardBetween(id = 1515, number = 1, team1 = Some(neverMet), team2 = Some(neverMet))
      )
      val cleanUp = connectZIO(sql"DELETE FROM club_match WHERE match_id BETWEEN 1511 AND 1515".update.run())
      (for {
        _         <- ZIO.foreachDiscard(List(clubA, clubB))(Club.upsert)
        _         <- Player.writeBatch(inserted = players, updated = Nil)
        _         <- ZIO.foreachDiscard(matches)(ClubMatch.upsert)
        _         <- ClubMatchBoard.insertBatch(boards)
        opponents <- ClubMatchBoard.selectOpponentsForClub(clubA.clubId)
      } yield assertTrue(opponents.map(_.playerId).toSet == Set(metAsTeam1.playerId, metAsTeam2.playerId))).ensuring(
        cleanUp.orDie
      )
    }

  /** A finished match in which `opponent` met the club, whose `clubFirst` says it is the first team, with their rating
    * and the day the game ended where known.
    */
  private case class Met(
    matchId: Long,
    clubFirst: Boolean,
    opponent: Player,
    ratingOption: Option[Int],
    dayOption: Option[Int]
  )

  /** Each opponent's boards are in matches of their own, so only the games' dates and ratings tell them apart. */
  private def testOpponentsMostRecentFirst =
    test("finished-match opponents come most recent first, each with the last rating recorded") {
      val own        = player(80, "order-own")
      val metLast    = player(81, "order-met-last")
      val metFirst   = player(82, "order-met-first")
      val fallen     = player(83, "order-fallen-out")
      val risen      = player(84, "order-risen-into")
      val unrated    = player(85, "order-unrated")
      val matchDated = player(86, "order-dated-by-match")
      val players    = List(own, metLast, metFirst, fallen, risen, unrated, matchDated)
      val met = List(
        Met(1521, clubFirst = true, metFirst, ratingOption = Some(1500), dayOption = Some(1)),
        Met(1522, clubFirst = false, metLast, ratingOption = Some(1900), dayOption = Some(50)),
        Met(1523, clubFirst = true, fallen, ratingOption = Some(1700), dayOption = Some(2)),
        Met(1524, clubFirst = true, fallen, ratingOption = Some(1400), dayOption = Some(40)),
        Met(1525, clubFirst = false, risen, ratingOption = Some(1400), dayOption = Some(3)),
        Met(1526, clubFirst = true, risen, ratingOption = Some(1600), dayOption = Some(18)),
        // Their last game: it moves them ahead of `unrated`, and leaves the rating before it standing.
        Met(1529, clubFirst = true, risen, ratingOption = None, dayOption = Some(30)),
        Met(1527, clubFirst = true, unrated, ratingOption = None, dayOption = Some(20)),
        Met(1528, clubFirst = true, matchDated, ratingOption = Some(1700), dayOption = None)
      )
      val matches = met.map { m =>
        val (team1, team2) = if (m.clubFirst) (clubA, clubB) else (clubB, clubA)
        matchBetween(id = m.matchId, team1 = Some(team1), team2 = Some(team2))
          .copy(endTime = Some(Times.t0.plus(Duration.ofDays(10))))
      }
      val boards = met.map { m =>
        val (team1, team2) = if (m.clubFirst) (own, m.opponent) else (m.opponent, own)
        boardBetween(id = m.matchId, number = 1, team1 = Some(team1), team2 = Some(team2))
      }
      val games = met.map { m =>
        val opponentRating = m.ratingOption.map(rating => Elo(rating.toShort))
        // The club's own player is rated apart from everyone else, which shows if their side is read instead.
        val ownRating = Some(Elo(1000))
        ClubMatchGame(
          matchId = ClubMatchId(m.matchId),
          board = 1,
          team1IsWhite = true,
          gameIdOption = None,
          startTime = None,
          endTime = m.dayOption.map(day => Times.t0.plus(Duration.ofDays(day)).getEpochSecond),
          winner = None,
          detail = None,
          team1Rating = if (m.clubFirst) ownRating else opponentRating,
          team2Rating = if (m.clubFirst) opponentRating else ownRating
        )
      }
      val cleanUp = connectZIO(sql"DELETE FROM club_match WHERE match_id BETWEEN 1521 AND 1529".update.run())
      (for {
        _     <- ZIO.foreachDiscard(List(clubA, clubB))(Club.upsert)
        _     <- Player.writeBatch(inserted = players, updated = Nil)
        _     <- ZIO.foreachDiscard(matches)(ClubMatch.upsert)
        _     <- ClubMatchBoard.insertBatch(boards)
        _     <- ClubMatchGame.insertBatch(games)
        found <- ClubMatchBoard.selectOpponentsForClub(clubA.clubId)
      } yield assertTrue(
        found.map(opponent => (opponent.playerId, opponent.ratingOption.map(_.value.toInt))) == List(
          metLast.playerId    -> Some(1900),
          fallen.playerId     -> Some(1400),
          risen.playerId      -> Some(1600),
          unrated.playerId    -> None,
          matchDated.playerId -> Some(1700),
          metFirst.playerId   -> Some(1500)
        )
      )).ensuring(cleanUp.orDie)
    }

  // --- HistoryPendingMatch tests ---

  private def testHistoryPendingMatchInsert = test("HistoryPendingMatch insertBatch ignores a duplicate") {
    for {
      r1 <- HistoryPendingMatch.insertBatch(
        List(
          HistoryPendingMatch(clubId = clubA.clubId, matchId = ClubMatchId(2001))
        )
      )
      r2 <- HistoryPendingMatch.insertBatch(
        List(
          HistoryPendingMatch(clubId = clubA.clubId, matchId = ClubMatchId(2001))
        )
      ) // duplicate
      ids <- HistoryPendingMatch.selectClub(clubA.clubId)
    } yield assertTrue(
      r1 == BatchUpdateResult.Success(1),
      r2 == BatchUpdateResult.Success(0),
      ids == List(
        HistoryPendingMatch(
          clubId = clubA.clubId,
          matchId = ClubMatchId(2001),
          status = PendingMatchStatus.New
        )
      )
    )
  }

  private def testHistoryPendingMatchCount = test("HistoryPendingMatch count") {
    for {
      count <- HistoryPendingMatch.count(clubA.clubId)
    } yield assertTrue(count == 1L)
  }

  private def testHistoryPendingMatchBatch = test("HistoryPendingMatch insertBatch") {
    for {
      _ <- HistoryPendingMatch.insertBatch(
        List(
          HistoryPendingMatch(clubId = clubA.clubId, matchId = ClubMatchId(2002)),
          HistoryPendingMatch(clubId = clubA.clubId, matchId = ClubMatchId(2003)),
          HistoryPendingMatch(clubId = clubA.clubId, matchId = ClubMatchId(2001)) // duplicate, should be ignored
        )
      )
      count <- HistoryPendingMatch.count(clubA.clubId)
      ids   <- HistoryPendingMatch.selectClub(clubA.clubId)
    } yield assertTrue(
      count == 3L,
      ids.map(_.matchId).toSet == Set(ClubMatchId(2001), ClubMatchId(2002), ClubMatchId(2003))
    )
  }

  private def testHistoryPendingMatchSelectClubBatch = test("HistoryPendingMatch selectClubBatch respects limit") {
    for {
      batch <- HistoryPendingMatch.selectClubBatch(clubA.clubId, 2)
    } yield assertTrue(batch.size == 2)
  }

  private def testHistoryPendingMatchDelete = test("HistoryPendingMatch delete") {
    for {
      deleted   <- HistoryPendingMatch.delete(clubId = clubA.clubId, matchId = ClubMatchId(2001))
      remaining <- HistoryPendingMatch.count(clubA.clubId)
    } yield assertTrue(
      deleted == 1,
      remaining == 2L
    )
  }

  // After the delete test, 2 entries remain: matchId 2002 and 2003, both New.

  private def testHistoryPendingMatchUpdateStatus = test("HistoryPendingMatch updateStatus") {
    for {
      updated <- HistoryPendingMatch.updateStatus(
        clubId = clubA.clubId,
        matchId = ClubMatchId(2002),
        status = PendingMatchStatus.ApiError
      )
      entries <- HistoryPendingMatch.selectClub(clubA.clubId)
      statuses = entries.map(e => (e.matchId, e.status)).toMap
    } yield assertTrue(
      updated == 1,
      statuses(ClubMatchId(2002)) == PendingMatchStatus.ApiError,
      statuses(ClubMatchId(2003)) == PendingMatchStatus.New
    )
  }

  private def testHistoryPendingMatchCountNew = test("HistoryPendingMatch countNew excludes non-New") {
    for {
      total   <- HistoryPendingMatch.count(clubA.clubId)
      newOnly <- HistoryPendingMatch.countNew(clubA.clubId)
    } yield assertTrue(
      total == 2L,
      newOnly == 1L // only 2003 is New; 2002 is ApiError
    )
  }

  private def testHistoryPendingMatchSelectClubBatchFiltersStatus =
    test("HistoryPendingMatch selectClubBatch only returns New") {
      for {
        batch <- HistoryPendingMatch.selectClubBatch(clubA.clubId, 10)
      } yield assertTrue(
        batch.size == 1,
        batch.head.matchId == ClubMatchId(2003)
      )
    }

  private def testHistoryPendingMatchResetStatuses = test("HistoryPendingMatch resetStatuses resets all to New") {
    for {
      _ <- HistoryPendingMatch.updateStatus(
        clubId = clubA.clubId,
        matchId = ClubMatchId(2003),
        status = PendingMatchStatus.Unidentified
      )
      beforeNew <- HistoryPendingMatch.countNew(clubA.clubId)
      reset     <- HistoryPendingMatch.resetStatuses(clubA.clubId)
      afterNew  <- HistoryPendingMatch.countNew(clubA.clubId)
    } yield assertTrue(
      beforeNew == 0L, // both 2002=ApiError, 2003=Unidentified
      reset == 2,
      afterNew == 2L
    )
  }

  // --- HistoryMemberQuery tests ---

  private def testHistoryMemberQueryUpsert = test("HistoryMemberQuery upsert") {
    for {
      _   <- HistoryMemberQuery.upsert(HistoryMemberQuery(clubA.clubId, player0.playerId, Times.t1))
      _   <- HistoryMemberQuery.upsert(HistoryMemberQuery(clubA.clubId, player1.playerId, Times.t1))
      ids <- HistoryMemberQuery.selectClubPlayerIds(clubA.clubId)
      // Upsert same player with new timestamp
      _        <- HistoryMemberQuery.upsert(HistoryMemberQuery(clubA.clubId, player0.playerId, Times.t2))
      idsAfter <- HistoryMemberQuery.selectClubPlayerIds(clubA.clubId)
    } yield assertTrue(
      ids == Set(player0.playerId, player1.playerId),
      idsAfter == Set(player0.playerId, player1.playerId) // same set, timestamp updated
    )
  }

  private def testHistoryMemberQueryDeleteClub = test("HistoryMemberQuery deleteClub") {
    for {
      deleted <- HistoryMemberQuery.deleteClub(clubA.clubId)
      ids     <- HistoryMemberQuery.selectClubPlayerIds(clubA.clubId)
    } yield assertTrue(
      deleted == 2,
      ids.isEmpty
    )
  }

  // --- HistoryRun tests ---

  private def testHistoryRunInsertAndComplete = test("HistoryRun insert and complete") {
    for {
      runId <- HistoryRun.insert(clubA.clubId, RunTrigger.Cli, Times.t0, None)
      _ <- HistoryRun.complete(
        runId = runId,
        completedAt = Times.t1,
        matchesProcessed = 42,
        playersDiscovered = 7,
        refreshMatchUnchanged = 3,
        abortedMatches = 2
      )
    } yield assertTrue(runId.value > 0L)
  }

  // --- UnresolvedBoardPlayer tests ---

  private def testUnresolvedBoardPlayerInsertAndSelect = test("UnresolvedBoardPlayer insert and selectAll") {
    for {
      r1 <- UnresolvedBoardPlayer.insert(
        matchId = ClubMatchId(1001),
        board = 1,
        isTeam1 = false,
        username = Username("opp1"),
        firstSeen = Times.t0
      )
      r2 <- UnresolvedBoardPlayer.insert(
        matchId = ClubMatchId(1001),
        board = 2,
        isTeam1 = true,
        username = Username("opp2"),
        firstSeen = Times.t0
      )
      all <- UnresolvedBoardPlayer.selectAll
    } yield assertTrue(
      r1 == 1,
      r2 == 1,
      all.size == 2,
      all.exists(_.username == Username("opp1")),
      all.exists(_.username == Username("opp2"))
    )
  }

  private def testUnresolvedBoardPlayerDoNothing = test("UnresolvedBoardPlayer ON CONFLICT DO NOTHING") {
    for {
      r <- UnresolvedBoardPlayer.insert(
        matchId = ClubMatchId(1001),
        board = 1,
        isTeam1 = false,
        username = Username("opp1-updated"),
        firstSeen = Times.t1
      )
    } yield assertTrue(r == 0)
  }

  private def testUnresolvedBoardPlayerDelete = test("UnresolvedBoardPlayer delete") {
    for {
      deleted   <- UnresolvedBoardPlayer.delete(ClubMatchId(1001), board = 1, isTeam1 = false)
      remaining <- UnresolvedBoardPlayer.selectAll
    } yield assertTrue(
      deleted == 1,
      remaining.size == 1,
      remaining.head.username == Username("opp2")
    )
  }

  // --- UnresolvedMatchClub tests ---

  private def testUnresolvedMatchClubInsertAndSelect = test("UnresolvedMatchClub insert and selectAll") {
    for {
      r1 <- UnresolvedMatchClub.insert(
        matchId = ClubMatchId(1001),
        isTeam1 = false,
        slug = ClubSlug("unknown-club"),
        firstSeen = Times.t0
      )
      all <- UnresolvedMatchClub.selectAll
    } yield assertTrue(
      r1 == 1,
      all.size == 1,
      all.head.slug == ClubSlug("unknown-club")
    )
  }

  private def testUnresolvedMatchClubDoNothing = test("UnresolvedMatchClub ON CONFLICT DO NOTHING") {
    for {
      r <- UnresolvedMatchClub.insert(
        matchId = ClubMatchId(1001),
        isTeam1 = false,
        slug = ClubSlug("different-slug"),
        firstSeen = Times.t1
      )
    } yield assertTrue(r == 0)
  }

  private def testUnresolvedMatchClubDelete = test("UnresolvedMatchClub delete") {
    for {
      deleted   <- UnresolvedMatchClub.delete(ClubMatchId(1001), isTeam1 = false)
      remaining <- UnresolvedMatchClub.selectAll
    } yield assertTrue(
      deleted == 1,
      remaining.isEmpty
    )
  }

  // --- updateTeamClubId / updatePlayerId tests ---

  private def testClubMatchUpdateTeamClubId = test("ClubMatch updateTeamClubId patches correct team column") {
    // matchInProgress has team2ClubIdOption = None
    for {
      before <- ClubMatch.selectId(matchInProgress.matchId)
      _ = assert(before.get.team2ClubIdOption.isEmpty)
      updated <- ClubMatch.updateTeamClubId(matchId = matchInProgress.matchId, isTeam1 = false, clubId = clubB.clubId)
      after   <- ClubMatch.selectId(matchInProgress.matchId)
      // team1 unchanged
      noOp <- ClubMatch.updateTeamClubId(matchId = ClubMatchId(9999), isTeam1 = true, clubId = clubA.clubId)
    } yield assertTrue(
      updated == 1,
      after.get.team2ClubIdOption.contains(clubB.clubId),
      after.get.team1ClubIdOption == before.get.team1ClubIdOption,
      noOp == 0
    )
  }

  // PlayerMatchRef has a single row per player_id. upsert refreshes all non-PK columns so that
  // parallel resolution/recruitment fibers writing a ref for the same player don't crash with a
  // duplicate-key error, and the most recent successful resolution wins.
  private def testPlayerMatchRefUpsert = test("PlayerMatchRef upsert refreshes on conflict") {
    val initial = PlayerMatchRef(
      playerId = player0.playerId,
      matchId = ClubMatchId(1001),
      isLive = false,
      isTeam1 = true,
      boardIdx = 1
    )
    val refreshed = initial.copy(matchId = ClubMatchId(1002), isLive = true, isTeam1 = false, boardIdx = 3)
    for {
      _     <- PlayerMatchRef.upsert(initial)
      first <- PlayerMatchRef.selectId(player0.playerId)
      _     <- PlayerMatchRef.upsert(refreshed)
      after <- PlayerMatchRef.selectId(player0.playerId)
    } yield assertTrue(
      first.contains(initial),
      after.contains(refreshed)
    )
  }

  private def testPlayerMatchRefFindOrInfer =
    test("PlayerMatchRef.findOrInfer prefers explicit, infers and promotes otherwise, returns None when neither") {
      // Fresh player so shared `club_match_board` fixtures for player0/player1 don't leak into the tier-2/miss steps.
      val player = Player(PlayerId(60), Times.t0, Username("foi-player"), PlayerStatusCategory.Active, None, Times.t0)
      val p      = player.playerId
      val explicitRef =
        PlayerMatchRef(playerId = p, matchId = ClubMatchId(2200), isLive = true, isTeam1 = true, boardIdx = 4)
      val parentMatch = matchFinished.copy(
        matchId = ClubMatchId(2201),
        team1ClubIdOption = Some(clubA.clubId),
        team2ClubIdOption = None
      )
      val boardRow = ClubMatchBoard(
        matchId = parentMatch.matchId,
        board = 2,
        team1PlayerIdOption = Some(p),
        team1FairPlay = false,
        team2PlayerIdOption = None,
        team2FairPlay = false,
        team1ScoreX2 = 0,
        team2ScoreX2 = 0
      )
      for {
        _ <- Player.insertIfNew(player)

        _     <- PlayerMatchRef.upsert(explicitRef)
        tier1 <- PlayerMatchRef.findOrInfer(p)
        _     <- connectZIO(sql"DELETE FROM player_match_ref WHERE player_id = $p".update.run())

        _        <- ClubMatch.upsert(parentMatch)
        _        <- ClubMatchBoard.insertBatch(List(boardRow))
        tier2    <- PlayerMatchRef.findOrInfer(p)
        promoted <- PlayerMatchRef.selectId(p)
        _        <- connectZIO(sql"DELETE FROM player_match_ref WHERE player_id = $p".update.run())
        // ON DELETE CASCADE on club_match_board → parent delete also removes the board row.
        _ <- connectZIO(sql"DELETE FROM club_match WHERE match_id = ${parentMatch.matchId}".update.run())

        miss       <- PlayerMatchRef.findOrInfer(p)
        stillEmpty <- PlayerMatchRef.selectId(p)

        _ <- TestDbCleanup.deletePlayer(p)
      } yield assertTrue(
        tier1.contains(explicitRef),
        // parentMatch inherits TimeClass.Daily from matchFinished → isLive must be derived as false.
        tier2.exists(r => r.matchId == parentMatch.matchId && r.boardIdx == 2 && !r.isLive && r.isTeam1),
        promoted.exists(_.matchId == parentMatch.matchId),
        miss.isEmpty,
        stillEmpty.isEmpty
      )
    }

  private def testClubMatchBoardUpdatePlayerId =
    test("ClubMatchBoard updatePlayerId fills the empty side named, and never replaces a stored player") {
      // Re-insert boards since testClubMatchBoardDeleteBoards removed them
      for {
        _ <- ClubMatchBoard.insertBatch(List(boardA, boardB))
        // boardB has team2PlayerIdOption = None — patch it
        updated <- ClubMatchBoard.updatePlayerId(
          matchId = boardB.matchId,
          board = boardB.board,
          isTeam1 = false,
          playerId = player0.playerId
        )
        replaced <- ZIO.foreach(List(true -> player1, false -> player0)) { (isTeam1, other) =>
          ClubMatchBoard.updatePlayerId(boardA.matchId, boardA.board, isTeam1, other.playerId)
        }
        boards <- ClubMatchBoard.selectMatch(matchFinished.matchId)
        patched  = boards.find(_.board == boardB.board).get
        original = boards.find(_.board == boardA.board).get
        // non-existent board returns 0
        noOp <- ClubMatchBoard.updatePlayerId(
          matchId = ClubMatchId(9999),
          board = 1,
          isTeam1 = true,
          playerId = player0.playerId
        )
      } yield assertTrue(
        updated == 1,
        patched.team2PlayerIdOption.contains(player0.playerId),
        patched.team1PlayerIdOption == boardB.team1PlayerIdOption,
        replaced == List(0, 0),
        original == boardA,
        noOp == 0
      )
    }

  private def testClubMatchBoardInferPlayerMatchRefIsLive =
    test("inferPlayerMatchRef derives isLive from the parent club_match's time_class") {
      val player = Player(PlayerId(61), Times.t0, Username("infer-live"), PlayerStatusCategory.Active, None, Times.t0)
      val p      = player.playerId
      val dailyMatch = matchFinished.copy(
        matchId = ClubMatchId(2300),
        timeClass = TimeClass.Daily,
        team1ClubIdOption = Some(clubA.clubId),
        team2ClubIdOption = None
      )
      val liveMatch = matchFinished.copy(
        matchId = ClubMatchId(2301),
        timeClass = TimeClass.Blitz,
        team1ClubIdOption = Some(clubA.clubId),
        team2ClubIdOption = None
      )
      val dailyBoard = ClubMatchBoard(
        matchId = dailyMatch.matchId,
        board = 1,
        team1PlayerIdOption = Some(p),
        team1FairPlay = false,
        team2PlayerIdOption = None,
        team2FairPlay = false,
        team1ScoreX2 = 0,
        team2ScoreX2 = 0
      )
      val liveBoard = ClubMatchBoard(
        matchId = liveMatch.matchId,
        board = 2,
        team1PlayerIdOption = None,
        team1FairPlay = false,
        team2PlayerIdOption = Some(p),
        team2FairPlay = false,
        team1ScoreX2 = 0,
        team2ScoreX2 = 0
      )
      for {
        _        <- Player.insertIfNew(player)
        _        <- ClubMatch.upsert(dailyMatch)
        _        <- ClubMatchBoard.insertBatch(List(dailyBoard))
        dailyRef <- ClubMatchBoard.inferPlayerMatchRef(p)
        // ON DELETE CASCADE from club_match → club_match_board removes the board row with the parent.
        _       <- connectZIO(sql"DELETE FROM club_match WHERE match_id = ${dailyMatch.matchId}".update.run())
        _       <- ClubMatch.upsert(liveMatch)
        _       <- ClubMatchBoard.insertBatch(List(liveBoard))
        liveRef <- ClubMatchBoard.inferPlayerMatchRef(p)
        _       <- connectZIO(sql"DELETE FROM club_match WHERE match_id = ${liveMatch.matchId}".update.run())
        _       <- TestDbCleanup.deletePlayer(p)
      } yield assertTrue(
        dailyRef.exists(r => !r.isLive && r.isTeam1 && r.matchId == dailyMatch.matchId && r.boardIdx == 1),
        liveRef.exists(r => r.isLive && !r.isTeam1 && r.matchId == liveMatch.matchId && r.boardIdx == 2)
      )
    }

  private def testClubMatchSelectProcessedBodyHash =
    test("selectProcessedBodyHash round-trips through upsert; None for an unset marker and for an unknown match") {
      val withMarker = matchFinished.copy(processedBodyHash = Some("deadbeef"))
      for {
        unset   <- ClubMatch.selectProcessedBodyHash(matchFinished.matchId) // matchFinished currently has no marker
        _       <- ClubMatch.upsert(withMarker)
        set     <- ClubMatch.selectProcessedBodyHash(matchFinished.matchId)
        unknown <- ClubMatch.selectProcessedBodyHash(ClubMatchId(99_999))
        _       <- ClubMatch.upsert(matchFinished)                          // restore for downstream tests
      } yield assertTrue(
        unset.isEmpty,
        set.contains("deadbeef"),
        unknown.isEmpty
      )
    }
}
