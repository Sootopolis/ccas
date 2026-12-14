package ccas.analysis.apps

import java.sql.SQLException

import com.augustnagro.magnum.sql
import zio.{Exit, RIO, ZEnvironment, ZIO}
import zio.http.*
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault}

import ccas.analysis.apps.recruitment.RecruitmentTestSupport.*
import ccas.analysis.tables.*
import ccas.api.misc.enums.{ClubMatchStatus, PlayerStatusCategory, TimeClass}
import ccas.api.misc.subtypes.{ClubMatchId, PlayerId, Username}
import ccas.utils.client.{BodyStore, ChessComClient, ReportedNotFound, TestChessComClientSupport}
import ccas.utils.sql.{FailOnceDataSource, FreshSchemaLayer, PostgresClient}
import ccas.utils.sql.PostgresClient.transactZIO

object TestUsernameRenameResolver extends ZIOSpecDefault {

  private val pidA = PlayerId(9101)
  private val pidB = PlayerId(9102)

  private val resetTables = transactZIO {
    sql"DELETE FROM player_match_ref".update.run()
    sql"DELETE FROM club_match_board".update.run()
    sql"DELETE FROM club_match WHERE match_id = 90001".update.run()
    sql"DELETE FROM player_name".update.run()
    sql"DELETE FROM player_snapshot".update.run()
    sql"DELETE FROM player".update.run()
  }

  override def spec: Spec[Any, Throwable] = (suite("TestUsernameRenameResolver")(
    testTierADeletionWhenHintHoldsStale,
    testTierARecycledHandle,
    testTierASnapshotResolves,
    testTierAAmbiguousSnapshotWithoutHint,
    testTierASoleFormerHolderHoldingNoName,
    testTierADatabaseErrorFails,
    testVerificationFailureReturnsNone,
    testVerificationUnreportedNotFoundFails,
    testFetchOrRecoverFailsWithItsOwnError,
    testFetchOrRecoverReadsUnderTheName,
    testFetchOrRecoverMarksTheFormerHolder,
    testVerificationPlayerIdMismatchReturnsNone,
    testVerificationWithoutHintChecksTheFormerHolder,
    testTierBBoardEndpointResolves,
    testTierBFallsBackToMatchEndpointWhenOpponentUnlinked,
    testResolveAndReconcileUpdatesPlayer
  ) @@ TestAspect.before(resetTables)).provideShared(
    FreshSchemaLayer(schema = "test_username_rename_resolver", onInit = Tables.ensureTables)
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock

  private def verifyHinted(client: ChessComClient, stale: Username, playerId: PlayerId) =
    UsernameRenameResolver.resolveAndVerify(client, stale, playerId, tournamentFallback = true)

  /** Whether `exit` failed with the original reported 404, no former holder taken in its place. */
  private def reportedMissing(exit: Exit[Throwable, ProfileRead]): Boolean =
    exit.causeOption.flatMap(_.failureOption).exists(_.isInstanceOf[ReportedNotFound])

  private def insertPlayer(
    pid: PlayerId,
    username: String,
    status: PlayerStatusCategory = PlayerStatusCategory.Active
  ) =
    Player.insertIfNew(Player(pid, TestTimes.t0, Username(username), status, None, TestTimes.t0))

  /** Local fake client that adds a `/pub/match/{id}/{board}` route on top of the shared `RecruitmentTestSupport`
    * routes. Used by Tier B tests since `buildRoutes` doesn't expose the board endpoint.
    */
  private def fakeClientWithBoard(responses: Map[String, String]): RIO[PostgresClient & BodyStore, ChessComClient] = {
    val routes: Routes[Any, Response] = Routes(
      Method.GET / "pub" / "player" / string("username") -> handler { (username: String, _: Request) =>
        responses.get(s"player/$username") match {
          case Some(json) => Response.json(json)
          case None       => notFoundResponse
        }
      },
      Method.GET / "pub" / "match" / long("id") / int("board") -> handler { (id: Long, board: Int, _: Request) =>
        responses.get(s"match/$id/$board") match {
          case Some(json) => Response.json(json)
          case None       => notFoundResponse
        }
      },
      Method.GET / "pub" / "match" / long("id") -> handler { (id: Long, _: Request) =>
        responses.get(s"match/$id") match {
          case Some(json) => Response.json(json)
          case None       => notFoundResponse
        }
      }
    )
    TestChessComClientSupport.fakeClient(routes)
  }

  // Holds `former`, then `current` from a later write: the history Tier A reads, recorded the way production does.
  private def insertRenamed(pid: PlayerId, former: String, current: String) =
    insertPlayer(pid, former) *>
      Player.updateCurrentState(
        Player(pid, TestTimes.t0, Username(current), PlayerStatusCategory.Active, None, TestTimes.t1)
      )

  private def testTierADeletionWhenHintHoldsStale =
    test("Tier A: hint matches current holder of stale name → None (deletion, not rename)") {
      for {
        client <- fakeChessComClient(Map.empty)
        _      <- insertPlayer(pidA, "alpha")
        result <- verifyHinted(client, Username("alpha"), pidA).map(_.map(_.username))
      } yield assertTrue(result.isEmpty)
    }

  private def testTierARecycledHandle =
    test(
      "Tier A: stale name now held by different player AND hint exists with new name → returns hint's current name"
    ) {
      // Player A renamed: alpha → newA. Player B took the freed handle: ??? → alpha.
      // DB state: pidA=newA (verified ApiPlayer matches hint), pidB=alpha.
      val responses = Map(
        s"player/newa" -> apiPlayerJson(PlayerId.unwrap(pidA), "newa")
      )
      for {
        client <- fakeChessComClient(responses)
        _      <- insertPlayer(pidA, "newa")
        _      <- insertPlayer(pidB, "alpha")
        result <- verifyHinted(client, Username("alpha"), pidA).map(_.map(_.username))
      } yield assertTrue(result.contains(Username("newa")))
    }

  private def testTierASnapshotResolves =
    test("Tier A: a former name no one holds now resolves to its sole former holder's current name") {
      // pidA renamed: alpha → newA, and nobody has taken alpha since.
      val responses = Map(
        s"player/newa" -> apiPlayerJson(PlayerId.unwrap(pidA), "newa")
      )
      for {
        client <- fakeChessComClient(responses)
        _      <- insertRenamed(pidA, "alpha", "newa")
        result <- verifyHinted(client, Username("alpha"), pidA).map(_.map(_.username))
      } yield assertTrue(result.contains(Username("newa")))
    }

  private def testTierAAmbiguousSnapshotWithoutHint =
    test("Tier A: no hint AND several former holders of the name → the 404 stands (ambiguous)") {
      for {
        client <- fakeChessComClient(Map.empty)
        _      <- insertRenamed(pidA, "shared", "currentA")
        _      <- insertRenamed(pidB, "shared", "currentB")
        exit   <- UsernameRenameResolver.fetchOrRecover(client, Username("shared")).exit
      } yield assertTrue(reportedMissing(exit))
    }

  private def testTierASoleFormerHolderHoldingNoName =
    test("Tier A: the sole former holder holds no name now → the 404 stands, never the name it last stored") {
      // pidA held alpha, then beta, which pidB has since taken, so pidA holds no name while its row still stores beta.
      for {
        client <- fakeChessComClient(Map.empty)
        _      <- insertRenamed(pidA, "alpha", "beta")
        _      <- insertPlayer(pidB, "beta")
        // No hint, no Tier B.
        exit <- UsernameRenameResolver.fetchOrRecover(client, Username("alpha")).exit
      } yield assertTrue(reportedMissing(exit))
    }

  private def testVerificationFailureReturnsNone =
    test("Verification: a reported 404 on the candidate → None, so the original error propagates") {
      // Tier A finds "newA" candidate from snapshot, but verification fetch 404s.
      for {
        client <- fakeChessComClient(responses = Map.empty, failures = Set("newa"))
        _      <- insertRenamed(pidA, "alpha", "newa")
        result <- verifyHinted(client, Username("alpha"), pidA).map(_.map(_.username))
      } yield assertTrue(result.isEmpty)
    }

  private def testTierADatabaseErrorFails =
    test("Tier A: a database error fails the resolution, rather than reading as no rename") {
      for {
        client <- fakeChessComClient(Map.empty)
        _      <- insertRenamed(pidA, "alpha", "newa")
        base   <- ZIO.service[PostgresClient]
        (failing, _) = FailOnceDataSource.rig(base, transient = false)
        exit <- verifyHinted(client, Username("alpha"), pidA)
          .provideEnvironment(ZEnvironment(failing))
          .exit
      } yield assertTrue(exit.causeOption.flatMap(_.failureOption).exists(_.isInstanceOf[SQLException]))
    }

  private def testVerificationUnreportedNotFoundFails =
    test("Verification: a 404 Chess.com did not report fails the resolution") {
      for {
        client <- fakeChessComClient(Map.empty, unreportedNotFound = Set("player/newa"))
        _      <- insertRenamed(pidA, "alpha", "newa")
        exit   <- verifyHinted(client, Username("alpha"), pidA).exit
      } yield assertTrue(exit.isFailure)
    }

  private def testFetchOrRecoverFailsWithItsOwnError =
    test("fetchOrRecover: a resolution that cannot tell fails with its own error, not the original 404") {
      for {
        client <- fakeChessComClient(Map.empty, unreportedNotFound = Set("player/newa"))
        _      <- insertRenamed(pidA, "alpha", "newa")
        exit   <- UsernameRenameResolver.fetchOrRecover(client, Username("alpha")).exit
        errorOption = exit.causeOption.flatMap(_.failureOption)
      } yield assertTrue(
        errorOption.exists(!_.isInstanceOf[ReportedNotFound]),
        errorOption.exists(_.getMessage.contains("newa"))
      )
    }

  private def testFetchOrRecoverReadsUnderTheName =
    test("fetchOrRecover: a name that answers is read under that name") {
      // alpha's former holder is on record too, so only reading the name itself gives this answer.
      val responses = Map(
        "player/alpha" -> apiPlayerJson(PlayerId.unwrap(pidB), "alpha"),
        "player/newa"  -> apiPlayerJson(PlayerId.unwrap(pidA), "newa")
      )
      for {
        client <- fakeChessComClient(responses)
        _      <- insertRenamed(pidA, "alpha", "newa")
        read   <- UsernameRenameResolver.fetchOrRecover(client, Username("alpha"))
      } yield assertTrue(read.isInstanceOf[ProfileRead.UnderName], read.apiPlayer.playerId == pidB)
    }

  private def testFetchOrRecoverMarksTheFormerHolder =
    test("fetchOrRecover: a reported 404 with one former holder is marked as that holder's, from our records") {
      val responses = Map("player/newa" -> apiPlayerJson(PlayerId.unwrap(pidA), "newa"))
      for {
        client <- fakeChessComClient(responses)
        _      <- insertRenamed(pidA, "alpha", "newa")
        read   <- UsernameRenameResolver.fetchOrRecover(client, Username("alpha"))
      } yield assertTrue(read.isInstanceOf[ProfileRead.OfFormerHolder], read.apiPlayer.playerId == pidA)
    }

  private def testVerificationPlayerIdMismatchReturnsNone =
    test("Verification: candidate's playerId differs from hint → None") {
      // Tier A would return "newA" pointing to pidA, but ApiPlayer for newA returns pidB → mismatch.
      val responses = Map(
        s"player/newa" -> apiPlayerJson(PlayerId.unwrap(pidB), "newa")
      )
      for {
        client <- fakeChessComClient(responses)
        _      <- insertRenamed(pidA, "alpha", "newa")
        result <- verifyHinted(client, Username("alpha"), pidA).map(_.map(_.username))
      } yield assertTrue(result.isEmpty)
    }

  private def testVerificationWithoutHintChecksTheFormerHolder =
    test(
      "Verification: without a hint, a candidate answering for another than the name's sole former holder → the 404 stands"
    ) {
      // pidA held alpha, then newa, which now answers for pidB: pidA renamed again and pidB took the freed name.
      val responses = Map(s"player/newa" -> apiPlayerJson(PlayerId.unwrap(pidB), "newa"))
      for {
        client <- fakeChessComClient(responses)
        _      <- insertRenamed(pidA, "alpha", "newa")
        exit   <- UsernameRenameResolver.fetchOrRecover(client, Username("alpha")).exit
      } yield assertTrue(reportedMissing(exit))
    }

  private def testTierBBoardEndpointResolves =
    test("Tier B: board endpoint identifies the renamed player by eliminating opponent") {
      // pidA renamed alpha → newA, and the database only ever saw it as older-a, so no one held "alpha" → Tier A None.
      // PlayerMatchRef(pidA, match=90001, board=1, isTeam1=true) exists. Board endpoint returns newA vs opponent.
      // Opponent (pidB, "opponent") is resolved via ClubMatchBoard.team2PlayerIdOption.
      val matchId = ClubMatchId(90001L)
      val responses = Map(
        s"match/90001/1" -> apiMatchBoardJson(90001L, 1, "newa", "opponent"),
        s"player/newa"   -> apiPlayerJson(PlayerId.unwrap(pidA), "newa")
      )
      for {
        client <- fakeClientWithBoard(responses)
        _      <- insertPlayer(pidA, "older-a")
        _      <- insertPlayer(pidB, "opponent")
        _ <- ClubMatch.upsert(
          ClubMatch(
            matchId = matchId,
            name = "Test Match",
            status = ClubMatchStatus.Finished,
            timeClass = TimeClass.Daily,
            startTime = Some(TestTimes.t0),
            endTime = Some(TestTimes.t1),
            boards = 1,
            team1ClubIdOption = None,
            team1ScoreX2 = 20,
            team2ClubIdOption = None,
            team2ScoreX2 = 10,
            fetchedAt = TestTimes.t0,
            processedBodyHash = None
          )
        )
        _ <- ClubMatchBoard.insertBatch(
          List(ClubMatchBoard(matchId, 1, Some(pidA), false, Some(pidB), false, 2, 0))
        )
        _ <- PlayerMatchRef.upsert(
          PlayerMatchRef(playerId = pidA, matchId = matchId, isLive = false, isTeam1 = true, boardIdx = 1)
        )
        result <- verifyHinted(client, Username("alpha"), pidA).map(_.map(_.username))
      } yield assertTrue(result.contains(Username("newa")))
    }

  // Regression for #258: opposingCurrentUsername prefers the DB link (club_match_board.team2PlayerIdOption), so the
  // above test never actually reaches RefHelpers.fetchTeamMatchTeamsOptional. This forces the opposing side
  // unlinked so the fallback to the full match endpoint is what resolves the rename.
  private def testTierBFallsBackToMatchEndpointWhenOpponentUnlinked =
    test("Tier B: opposing side not linked in club_match_board falls back to the match endpoint") {
      val matchId = ClubMatchId(90002L)
      val responses = Map(
        s"match/90002" -> apiDailyMatchJson(
          matchId = 90002L,
          team1Club = "clubx",
          team2Club = "cluby",
          team1Players = List(("newa", 1)),
          team2Players = List(("opponent", 1))
        ),
        s"match/90002/1" -> apiMatchBoardJson(90002L, 1, "newa", "opponent"),
        s"player/newa"   -> apiPlayerJson(PlayerId.unwrap(pidA), "newa")
      )
      for {
        client <- fakeClientWithBoard(responses)
        _      <- insertPlayer(pidA, "older-a")
        _ <- ClubMatch.upsert(
          ClubMatch(
            matchId = matchId,
            name = "Test Match",
            status = ClubMatchStatus.Finished,
            timeClass = TimeClass.Daily,
            startTime = Some(TestTimes.t0),
            endTime = Some(TestTimes.t1),
            boards = 1,
            team1ClubIdOption = None,
            team1ScoreX2 = 20,
            team2ClubIdOption = None,
            team2ScoreX2 = 10,
            fetchedAt = TestTimes.t0,
            processedBodyHash = None
          )
        )
        _ <- ClubMatchBoard.insertBatch(
          List(ClubMatchBoard(matchId, 1, Some(pidA), false, None, false, 2, 0))
        )
        _ <- PlayerMatchRef.upsert(
          PlayerMatchRef(playerId = pidA, matchId = matchId, isLive = false, isTeam1 = true, boardIdx = 1)
        )
        result <- verifyHinted(client, Username("alpha"), pidA).map(_.map(_.username))
      } yield assertTrue(result.contains(Username("newa")))
    }

  private def testResolveAndReconcileUpdatesPlayer =
    test("resolveAndReconcile returns the verified ApiPlayer and leaves Player table consistent") {
      // Terminal state we want to test against:
      //   pidA: current=newa (already reflects the rename in the DB)
      //   pidB: current=alpha (recycled-handle holder)
      //   player_name: pidA held alpha before newa — historical evidence of the rename
      // resolveAndReconcile should return pidA's profile under newa, and reconcile should be a no-op since
      // Player(pidA).username already matches.
      val responses = Map(
        s"player/newa" -> apiPlayerJson(PlayerId.unwrap(pidA), "newa")
      )
      for {
        client <- fakeChessComClient(responses)
        _      <- insertRenamed(pidA, "alpha", "newa")
        _      <- insertPlayer(pidB, "alpha")
        result <- UsernameRenameResolver.resolveAndReconcile(client, Username("alpha"), pidA)
        post   <- Player.selectId(pidA).someOrFailException
      } yield assertTrue(
        result.exists(ap => ap.username == Username("newa") && ap.playerId == pidA),
        post.username == Username("newa")
      )
    }
}
