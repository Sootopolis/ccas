package ccas.analysis.apps

import java.sql.SQLException

import com.augustnagro.magnum.sql
import zio.{Exit, Ref, RIO, ZEnvironment, ZIO}
import zio.http.*
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault, ZTestLogger}

import ccas.analysis.apps.recruitment.RecruitmentTestSupport.*
import ccas.analysis.apps.ref.TestRefAppSupport.apiTournamentRoundJson
import ccas.analysis.tables.*
import ccas.api.misc.enums.PlayerStatusCategory
import ccas.api.misc.subtypes.{ClubMatchId, PlayerId, TournamentSlug, Username}
import ccas.api.player.ApiPlayer
import ccas.utils.client.{BodyStore, ChessComClient, ReportedNotFound, TestChessComClientSupport}
import ccas.utils.errors.safeMessage
import ccas.utils.sql.{FailOnceDataSource, FreshSchemaLayer, PostgresClient}
import ccas.utils.sql.PostgresClient.transactZIO

object TestUsernameRenameResolver extends ZIOSpecDefault {

  private val pidA = PlayerId(9101)
  private val pidB = PlayerId(9102)

  private val resetTables = transactZIO {
    sql"DELETE FROM api_response_cache".update.run()
    sql"DELETE FROM player_match_ref".update.run()
    sql"DELETE FROM player_tournament_ref".update.run()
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
    testBoardNamesPlayerThoughOpponentRenamed,
    testBoardAloneIsEnough,
    testBoardStillShowingTheOldNameCannotTell,
    testReasonIsTheFailedRequest,
    testFailedRequestIsTheReasonAfterAMissingProfile,
    testBoardShowingANameNobodyHoldsCannotTell,
    testBoardRequestFailureCannotTell,
    testUnreadableProfileOnTheBoardCannotTell,
    testUnreadableOpponentDoesNotHideThePlayer,
    testBoardOfOthersCannotTell,
    testPagesReportedNotFoundGiveNoNewName,
    testBoardReportedNotFoundFallsBackToTheTournament,
    testTournamentRoundNamesThePlayerAtThePosition,
    testTournamentFindsAPlayerWhoHasMoved,
    testTournamentLooksNoFurtherThanAGroup,
    testTournamentStillShowingTheOldNameCannotTell,
    testPlayerFoundBesideWhoeverTookTheirName,
    testPlayerFoundThoughTheOldNameCannotBeRead,
    testTournamentRequestFailureCannotTell,
    testTournamentWithNobodyNearThePositionCannotTell,
    testWrongNameOnRecordSendsTheSearchToTheBoard,
    testSearchThatCannotTellLogsThe404,
    testResolveAndReconcileUpdatesPlayer
  ) @@ TestAspect.before(resetTables)).provideShared(
    FreshSchemaLayer(schema = "test_username_rename_resolver", onInit = Tables.ensureTables)
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock

  private def verifyHinted(client: ChessComClient, stale: Username, playerId: PlayerId) =
    UsernameRenameResolver.resolveAndVerify(client, stale, playerId)

  /** Whether `exit` failed with the original reported 404, no former holder taken in its place. */
  private def reportedMissing(exit: Exit[Throwable, ProfileRead]): Boolean =
    exit.causeOption.flatMap(_.failureOption).exists(_.isInstanceOf[ReportedNotFound])

  private def insertPlayer(
    pid: PlayerId,
    username: String,
    status: PlayerStatusCategory = PlayerStatusCategory.Active
  ) =
    Player.insertIfNew(Player(pid, TestTimes.t0, Username(username), status, None, TestTimes.t0))

  private val boardPath      = "match/90001/1"
  private val tournamentPath = "tournament/some-open/1"

  /** A client answering `responses` by path under `/pub/`, `broken` paths with a 500, and any other with a reported 404,
    * with the paths asked for.
    */
  private def pagesClient(
    responses: Map[String, String],
    broken: Set[String] = Set.empty
  ): RIO[PostgresClient & BodyStore, (ChessComClient, Ref[List[String]])] =
    TestChessComClientSupport.recordingClient(
      Routes(
        Method.GET / "pub" / trailing -> handler { (path: Path, _: Request) =>
          val key = path.segments.mkString("/")
          if (broken(key)) { Response.status(Status.InternalServerError) }
          else { responses.get(key).fold(notFoundResponse)(Response.json(_)) }
        }
      )
    )

  private def profile(pid: PlayerId, username: String): (String, String) =
    s"player/$username" -> apiPlayerJson(PlayerId.unwrap(pid), username)

  private def board(white: String, black: String): (String, String) =
    boardPath -> apiMatchBoardJson(90001L, 1, white, black)

  private def tournamentRound(usernames: String*): (String, String) =
    tournamentPath -> apiTournamentRoundJson(usernames.toList)

  /** pidA, whom we know as alpha, on the board at [[boardPath]]. */
  private def seedAlphaOnBoard =
    insertPlayer(pidA, "alpha") *>
      PlayerMatchRef.upsert(PlayerMatchRef(pidA, ClubMatchId(90001L), isLive = false, isTeam1 = true, boardIdx = 1))

  /** pidA's place on the page at [[tournamentPath]]. */
  private def seedTournament(position: Int) =
    PlayerTournamentRef.upsert(PlayerTournamentRef(pidA, TournamentSlug("some-open"), position))

  /** What looking for pidA, last known as alpha, comes to. */
  private def searchForAlpha(client: ChessComClient): RIO[PostgresClient, Either[String, Option[Username]]] =
    verifyHinted(client, Username("alpha"), pidA).mapBoth(_.safeMessage, _.map(_.username)).either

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

  private def testBoardNamesPlayerThoughOpponentRenamed =
    test("Tier B: the board names the player by id, though the opponent has renamed too") {
      for {
        _           <- seedAlphaOnBoard *> insertPlayer(pidB, "opponent")
        (client, _) <- pagesClient(Map(board("opponent-2", "newa"), profile(pidA, "newa"), profile(pidB, "opponent-2")))
        result      <- searchForAlpha(client)
      } yield assertTrue(result == Right(Some(Username("newa"))))
    }

  // Match pages can fail for days while their boards answer (docs/chess-com-api.md).
  private def testBoardAloneIsEnough =
    test("Tier B: the board alone is enough: no match page is requested, nor the opponent's profile once found") {
      for {
        _               <- seedAlphaOnBoard
        (client, asked) <- pagesClient(Map(board("newa", "opponent"), profile(pidA, "newa"), profile(pidB, "opponent")))
        result          <- searchForAlpha(client)
        paths           <- asked.get
      } yield assertTrue(
        result == Right(Some(Username("newa"))),
        paths == List(s"/pub/$boardPath", "/pub/player/newa")
      )
    }

  private def testBoardStillShowingTheOldNameCannotTell =
    test("Tier B: a board that still shows the old name cannot tell") {
      for {
        _           <- seedAlphaOnBoard
        (client, _) <- pagesClient(Map(board("alpha", "opponent"), profile(pidB, "opponent")))
        result      <- searchForAlpha(client)
      } yield assertTrue(result.left.exists(_.contains("still shows the name we hold, alpha")))
    }

  private def testReasonIsTheFailedRequest =
    test(
      "Tier B: a search that finds nobody says so, with the request that failed, not the opponent's missing profile"
    ) {
      for {
        _           <- seedAlphaOnBoard
        (client, _) <- pagesClient(Map(board("newa", "opponent")), broken = Set("player/newa"))
        result      <- searchForAlpha(client)
      } yield assertTrue(
        result.left.exists(_.contains("none of the names checked answers for them (HTTP 500 for: ")),
        result.left.exists(_.contains("player/newa"))
      )
    }

  private def testFailedRequestIsTheReasonAfterAMissingProfile =
    test("Tier B: a search that finds nobody gives the request that failed, though a missing profile came first") {
      for {
        _           <- insertPlayer(pidA, "alpha") *> seedTournament(0)
        (client, _) <- pagesClient(Map(tournamentRound("gone", "newa")), broken = Set("player/newa"))
        result      <- searchForAlpha(client)
      } yield assertTrue(result.left.exists(_.contains("player/newa")), result.left.exists(!_.contains("gone")))
    }

  // pidA has renamed again since the board was read.
  private def testBoardShowingANameNobodyHoldsCannotTell =
    test("Tier B: a board showing a name nobody holds now cannot tell") {
      for {
        _           <- seedAlphaOnBoard
        (client, _) <- pagesClient(Map(board("newa", "opponent"), profile(pidB, "opponent")))
        result      <- searchForAlpha(client)
      } yield assertTrue(result.left.exists(_.contains("nobody holds the name newa")))
    }

  private def testBoardRequestFailureCannotTell =
    test("Tier B: a board request that fails cannot tell") {
      for {
        _           <- seedAlphaOnBoard
        (client, _) <- pagesClient(Map.empty, broken = Set(boardPath))
        result      <- searchForAlpha(client)
      } yield assertTrue(result.left.exists(_.contains(s"HTTP 500 for: https://api.chess.com/pub/$boardPath")))
    }

  private def testUnreadableProfileOnTheBoardCannotTell =
    test("Tier B: a name on the board whose profile cannot be read cannot tell") {
      for {
        _           <- seedAlphaOnBoard
        (client, _) <- pagesClient(Map(board("newa", "opponent"), profile(pidB, "opponent")), Set("player/newa"))
        result      <- searchForAlpha(client)
      } yield assertTrue(result.left.exists(_.contains("player/newa")))
    }

  private def testUnreadableOpponentDoesNotHideThePlayer =
    test("Tier B: an opponent whose profile cannot be read does not hide the player") {
      for {
        _           <- seedAlphaOnBoard
        (client, _) <- pagesClient(Map(board("opponent", "newa"), profile(pidA, "newa")), Set("player/opponent"))
        result      <- searchForAlpha(client)
      } yield assertTrue(result == Right(Some(Username("newa"))))
    }

  private def testBoardOfOthersCannotTell =
    test("Tier B: a board whose names both answer for others cannot tell") {
      for {
        _ <- seedAlphaOnBoard
        (client, _) <- pagesClient(
          Map(board("stranger", "opponent"), profile(PlayerId(9103), "stranger"), profile(pidB, "opponent"))
        )
        result <- searchForAlpha(client)
      } yield assertTrue(result.left.exists(_.contains("none of the names checked answers for them")))
    }

  private def testPagesReportedNotFoundGiveNoNewName =
    test("Tier B: a board and a tournament both reported not found give no new name") {
      for {
        _               <- seedAlphaOnBoard *> seedTournament(0)
        (client, asked) <- pagesClient(Map.empty)
        result          <- searchForAlpha(client)
        paths           <- asked.get
      } yield assertTrue(result == Right(None), paths == List(s"/pub/$boardPath", s"/pub/$tournamentPath"))
    }

  private def testBoardReportedNotFoundFallsBackToTheTournament =
    test("Tier B: a board reported not found falls back to the tournament") {
      for {
        _           <- seedAlphaOnBoard *> seedTournament(0)
        (client, _) <- pagesClient(Map(tournamentRound("newa", "winner"), profile(pidA, "newa")))
        result      <- searchForAlpha(client)
      } yield assertTrue(result == Right(Some(Username("newa"))))
    }

  // The tournament's own page lists players in another order and can leave some out, so it may not show them at all.
  private def testTournamentRoundNamesThePlayerAtThePosition =
    test("Tier B: the tournament's round 1 page, not the tournament's own, names the player at the stored position") {
      val ownPage = "tournament/some-open" -> apiTournamentRoundJson(List("winner", "third"))
      val responses = Map(
        ownPage,
        tournamentRound("third", "newa", "winner"),
        profile(pidA, "newa"),
        profile(pidB, "winner"),
        profile(PlayerId(9103), "third")
      )
      for {
        _               <- insertPlayer(pidA, "alpha") *> seedTournament(1)
        (client, asked) <- pagesClient(responses)
        result          <- searchForAlpha(client)
        paths           <- asked.get
      } yield assertTrue(
        result == Right(Some(Username("newa"))),
        paths == List(s"/pub/$tournamentPath", "/pub/player/newa")
      )
    }

  private def testTournamentFindsAPlayerWhoHasMoved =
    test("Tier B: a player who has moved a few places on the round 1 page is found, asking the nearest names first") {
      for {
        _ <- insertPlayer(pidA, "alpha") *> seedTournament(1)
        (client, asked) <- pagesClient(
          Map(tournamentRound("other0", "other1", "other2", "newa", "other4"), profile(pidA, "newa"))
        )
        result <- searchForAlpha(client)
        paths  <- asked.get
      } yield assertTrue(
        result == Right(Some(Username("newa"))),
        paths == s"/pub/$tournamentPath" :: List("other1", "other0", "other2", "newa").map(name => s"/pub/player/$name")
      )
    }

  private def testTournamentLooksNoFurtherThanAGroup =
    test(
      "Tier B: a tournament search asks about no name a group's length or more from the stored position, and cannot tell"
    ) {
      val others = (0 until 40).map(index => s"other$index").toList
      // Twelve places from the stored position, one more than the largest group could have moved them.
      val round     = tournamentRound(others.updated(32, "newa")*)
      val responses = Map.from(others.map(profile(pidB, _))) + round + profile(pidA, "newa")
      for {
        _               <- insertPlayer(pidA, "alpha") *> seedTournament(20)
        (client, asked) <- pagesClient(responses)
        result          <- searchForAlpha(client)
        paths           <- asked.get
      } yield assertTrue(
        result.left.exists(_.contains("none of the names checked answers for them")),
        paths.tail.sorted == others.slice(9, 32).map(name => s"/pub/player/$name").sorted
      )
    }

  private def testTournamentStillShowingTheOldNameCannotTell =
    test("Tier B: a tournament page that still shows the old name cannot tell, and no other name is asked about") {
      for {
        _               <- insertPlayer(pidA, "alpha") *> seedTournament(1)
        (client, asked) <- pagesClient(Map(tournamentRound("other0", "other1", "alpha")))
        result          <- searchForAlpha(client)
        paths           <- asked.get
      } yield assertTrue(
        result.left.exists(_.contains("still shows the name we hold, alpha")),
        paths == List(s"/pub/$tournamentPath", "/pub/player/alpha")
      )
    }

  private def testPlayerFoundBesideWhoeverTookTheirName =
    test("Tier B: a player is found on a page that also shows whoever took their old name") {
      for {
        _ <- insertPlayer(pidA, "alpha") *> seedTournament(1)
        (client, _) <- pagesClient(
          Map(tournamentRound("alpha", "newa"), profile(pidB, "alpha"), profile(pidA, "newa"))
        )
        result <- searchForAlpha(client)
      } yield assertTrue(result == Right(Some(Username("newa"))))
    }

  private def testPlayerFoundThoughTheOldNameCannotBeRead =
    test("Tier B: a player is found on a page that also shows their old name, though its profile cannot be read") {
      for {
        _ <- insertPlayer(pidA, "alpha") *> seedTournament(1)
        (client, _) <- pagesClient(
          Map(tournamentRound("alpha", "newa"), profile(pidA, "newa")),
          broken = Set("player/alpha")
        )
        result <- searchForAlpha(client)
      } yield assertTrue(result == Right(Some(Username("newa"))))
    }

  private def testTournamentRequestFailureCannotTell =
    test("Tier B: a tournament request that fails cannot tell") {
      for {
        _           <- insertPlayer(pidA, "alpha") *> seedTournament(0)
        (client, _) <- pagesClient(Map.empty, broken = Set(tournamentPath))
        result      <- searchForAlpha(client)
      } yield assertTrue(result.left.exists(_.contains(tournamentPath)))
    }

  private def testTournamentWithNobodyNearThePositionCannotTell =
    test("Tier B: a tournament page with nobody near the stored position cannot tell") {
      for {
        _           <- insertPlayer(pidA, "alpha") *> seedTournament(20)
        (client, _) <- pagesClient(Map(tournamentRound("winner", "third")))
        result      <- searchForAlpha(client)
      } yield assertTrue(result.left.exists(_.contains("none of the names checked answers for them")))
    }

  // pidA went from alpha to beta, which we recorded, then to newa, which we have not.
  private def testWrongNameOnRecordSendsTheSearchToTheBoard =
    test("a new name on record that is not theirs sends the search on to the board") {
      for {
        _ <- insertRenamed(pidA, "alpha", "beta")
        _ <- PlayerMatchRef.upsert(PlayerMatchRef(pidA, ClubMatchId(90001L), isLive = false, isTeam1 = true, 1))
        (client, _) <- pagesClient(Map(board("newa", "opponent"), profile(pidA, "newa"), profile(pidB, "opponent")))
        result      <- searchForAlpha(client)
      } yield assertTrue(result == Right(Some(Username("newa"))))
    }

  // The name is theirs still: it is the stats page that is missing.
  private def testSearchThatCannotTellLogsThe404 =
    test(
      "withPlayerRenameRecovery: a search that cannot tell fails with its own error, and the original 404 is logged"
    ) {
      for {
        _           <- seedAlphaOnBoard
        (client, _) <- pagesClient(Map(board("alpha", "opponent"), profile(pidA, "alpha"), profile(pidB, "opponent")))
        fetch = (name: Username) => client.getUncached[ApiPlayer](ApiPlayer.getUrl(name).addPath("stats"))
        result <- fetch(Username("alpha")).withPlayerRenameRecovery(client, Username("alpha"), pidA)(fetch).either
        logged <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        result.left.exists(_.safeMessage.contains(boardPath)),
        logged.exists(line => line.contains("player/alpha/stats") && line.contains("could not tell"))
      )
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
