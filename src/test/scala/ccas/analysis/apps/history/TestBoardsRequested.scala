package ccas.analysis.apps.history

import java.sql.SQLException
import java.time.Duration

import com.augustnagro.magnum.*
import zio.{Ref, ZIO}
import zio.http.Response
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault, ZTestLogger}

import MatchFixture.*

import ccas.analysis.apps.TestTimes.t0
import ccas.analysis.apps.recruitment.RecruitmentTestSupport.apiPlayerJson
import ccas.analysis.tables.*
import ccas.api.misc.enums.ClubMatchStatus
import ccas.api.misc.subtypes.{ClubMatchId, PlayerId, Username}
import ccas.utils.client.BodyStore
import ccas.utils.sql.{ForcedOverlap, FreshSchemaLayer, PostgresClient}
import ccas.utils.sql.PostgresClient.connectZIO

/** Which boards and players History asks Chess.com for once it has read a match's page, and which stored rows it keeps
  * (#685).
  */
object TestBoardsRequested extends ZIOSpecDefault {

  /** Processes the queued `fixture`, every board of which has a page on which we won both games. */
  private def process(fixture: MatchFixture, page: Response) =
    MatchFixture.process(page, fixture.profile)(n => ZIO.succeed(fixture.bothWon(n)))

  /** Stores board `n` as another run would, having read that we won both games there. */
  private def saveWonBoard(fixture: MatchFixture, n: Int): ZIO[PostgresClient, SQLException, Unit] =
    for {
      _ <- ClubMatchBoard.updateResult(fixture.board(n).copy(team1ScoreX2 = 4))
      _ <- ClubMatchGame.deleteBoard(fixture.matchId, n.toShort)
      _ <- ClubMatchGame.insertBatch(fixture.wonBoth(n))
    } yield ()

  override def spec: Spec[Any, Throwable] = (suite("the boards History requests for a match")(
    test("a new match has every board requested and every player looked up") {
      val fixture = MatchFixture(ClubMatchId(6851), boards = 2)
      for {
        _       <- fixture.seedClubs *> fixture.queue
        run     <- process(fixture, fixture.page(wonOn = Set(1, 2), removed = Nil))
        boards  <- ClubMatchBoard.selectMatch(fixture.matchId)
        results <- fixture.storedGames(2)
        counted <- run.ctx.boardsRequested.get
      } yield assertTrue(
        run.boardsRequested == List(1, 2),
        counted == 2,
        run.profilesRequested.toSet ==
          Set(fixture.ours(1), fixture.theirs(1), fixture.ours(2), fixture.theirs(2)).map(_.value),
        boards.toSet == Set(1, 2).map(n => fixture.board(n).copy(team1ScoreX2 = 4)),
        results == fixture.wonBoth(2)
      )
    },
    test("a new result on one board requests that board alone and leaves the others' rows as stored") {
      val fixture = MatchFixture(ClubMatchId(6852), boards = 3)
      for {
        _        <- fixture.seed(fixture.wonBoth(1))
        run      <- process(fixture, fixture.page(wonOn = Set(1, 2), removed = Nil))
        finished <- fixture.storedGames(1)
        results  <- fixture.storedGames(2)
        running  <- fixture.storedGames(3)
        boards   <- ClubMatchBoard.selectMatch(fixture.matchId)
        status   <- fixture.pendingStatus
      } yield assertTrue(
        run.boardsRequested == List(2),
        run.profilesRequested.isEmpty,
        finished == fixture.wonBoth(1),
        results == fixture.wonBoth(2),
        running == fixture.running(3),
        boards.map(b => b.board.toInt -> b.team1ScoreX2.toInt).toMap == Map(1 -> 4, 2 -> 4, 3 -> 0),
        status.isEmpty
      )
    },
    test("a new result on one board writes that board's rows alone") {
      val fixture = MatchFixture(ClubMatchId(6861), boards = 3)
      // The transaction that wrote each row, by board.
      val writers = connectZIO {
        sql"""SELECT board, xmin::text FROM club_match_board WHERE match_id = ${fixture.matchId}
              UNION ALL SELECT board, xmin::text FROM club_match_game WHERE match_id = ${fixture.matchId}"""
          .query[(Int, String)].run().toSet
      }
      for {
        _      <- fixture.seed(fixture.wonBoth(1))
        before <- writers
        _      <- process(fixture, fixture.page(wonOn = Set(1, 2), removed = Nil))
        after  <- writers
        of = (rows: Set[(Int, String)], board: Int) => rows.filter(_._1 == board)
      } yield assertTrue(
        of(after, 1) == of(before, 1),
        of(after, 3) == of(before, 3),
        of(after, 2).intersect(of(before, 2)).isEmpty
      )
    },
    test("a fair-play removal is stored without requesting a board") {
      val fixture = MatchFixture(ClubMatchId(6853), boards = 2)
      for {
        _     <- fixture.seed(fixture.wonBoth(1))
        run   <- process(fixture, fixture.page(wonOn = Set(1), removed = List(fixture.ours(1))))
        board <- fixture.storedBoard(1)
        games <- fixture.storedGames(1)
      } yield assertTrue(
        run.boardsRequested.isEmpty,
        board.contains(fixture.board(1).copy(team1FairPlay = true, team2ScoreX2 = 4)),
        games == fixture.wonBoth(1)
      )
    },
    test("a stored player is kept when the page's name now answers for someone else, with no profile requested") {
      val fixture  = MatchFixture(ClubMatchId(6854), boards = 1)
      val stranger = PlayerId(6_854_999L)
      for {
        _ <- fixture.seed(Set.empty)
        run <- MatchFixture.process(
          page = fixture.page(wonOn = Set(1), removed = Nil),
          profile = name => Response.json(apiPlayerJson(PlayerId.unwrap(stranger), name.value))
        )(n => ZIO.succeed(fixture.bothWon(n)))
        board   <- fixture.storedBoard(1)
        results <- fixture.storedGames(1)
      } yield assertTrue(
        board.contains(fixture.board(1).copy(team1ScoreX2 = 4)),
        results == fixture.wonBoth(1),
        run.profilesRequested.isEmpty
      )
    },
    test("a stored player of ours is crawled under the name they hold now, not the match page's") {
      val fixture = MatchFixture(ClubMatchId(6855), boards = 1)
      val renamed = playerNamed(fixture.oursId(1), Username("ours-now"), t0.plusSeconds(60))
      for {
        _   <- fixture.seed(Set.empty) *> Player.updateCurrentState(renamed)
        run <- process(fixture, fixture.page(wonOn = Set(1), removed = Nil))
      } yield assertTrue(run.matchListsRequested == List("ours-now"))
    },
    test("a stored player of ours whose name someone else now holds is not crawled under it, and the log says so") {
      val fixture  = MatchFixture(ClubMatchId(6862), boards = 1)
      val newOwner = playerNamed(PlayerId(6_862_999L), fixture.ours(1), t0.plusSeconds(60))
      for {
        _      <- fixture.seed(Set.empty) *> Player.insertIfNew(newOwner)
        run    <- process(fixture, fixture.page(wonOn = Set(1), removed = Nil))
        logged <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        run.matchListsRequested.isEmpty,
        logged.count(_.contains("(queried: 0, no current name: 1, failed: 0)")) == 1
      )
    },
    test("a board that could not be read is the only one the next run requests") {
      val fixture = MatchFixture(ClubMatchId(6856), boards = 2)
      val page    = fixture.page(wonOn = Set(1, 2), removed = Nil)
      for {
        _ <- fixture.seed(Set.empty)
        first <- MatchFixture.process(page, fixture.profile) { n =>
          ZIO.succeed(if (n == 1) brokenPage else fixture.bothWon(n))
        }
        undated <- fixture.storedGames(1)
        _       <- fixture.queue
        second  <- process(fixture, page)
        results <- fixture.storedGames(1)
      } yield assertTrue(
        first.boardsRequested.distinct == List(1, 2),
        undated.map(_.isUndated) == Set(true),
        second.boardsRequested == List(1),
        results == fixture.wonBoth(1)
      )
    },
    test("a result another run saves while the boards are being read is kept") {
      val fixture = MatchFixture(ClubMatchId(6857), boards = 2)
      for {
        _ <- fixture.seed(Set.empty)
        // Ours can't read board 2, so on its own it would store that board's results without their dates.
        run <- MatchFixture.process(fixture.page(wonOn = Set(1, 2), removed = Nil), fixture.profile) { n =>
          if (n == 1) { ZIO.succeed(fixture.bothWon(n)) }
          else { saveWonBoard(fixture, 2).as(brokenPage) }
        }
        ours   <- fixture.storedGames(1)
        theirs <- fixture.storedGames(2)
        board  <- fixture.storedBoard(2)
      } yield assertTrue(
        run.boardsRequested.distinct == List(1, 2),
        ours == fixture.wonBoth(1),
        theirs == fixture.wonBoth(2),
        board.exists(_.team1ScoreX2 == 4)
      )
    },
    test("a result another run is part-way through saving is waited for, and kept") {
      val fixture = MatchFixture(ClubMatchId(6858), boards = 2)
      for {
        _      <- fixture.seed(Set.empty)
        bodies <- ZIO.environment[BodyStore]
        overlap <- ForcedOverlap.run(
          first = ClubMatch.selectFetchedAtForUpdate(fixture.matchId) *> saveWonBoard(fixture, 2),
          // Ours can't read board 2, as in the test above.
          second = MatchFixture.process(fixture.page(wonOn = Set(1, 2), removed = Nil), fixture.profile) { n =>
            ZIO.succeed(if (n == 1) fixture.bothWon(n) else brokenPage)
          }.provideSomeEnvironment[PostgresClient](_ ++ bodies).orDie
        )
        ours   <- fixture.storedGames(1)
        theirs <- fixture.storedGames(2)
      } yield assertTrue(overlap.waitedOn == "transactionid", ours == fixture.wonBoth(1), theirs == fixture.wonBoth(2))
    },
    test("a player nobody answers for is recorded with their board, not before it, and again if the record is lost") {
      val fixture = MatchFixture(ClubMatchId(6864), boards = 1)
      val page    = fixture.page(wonOn = Set(1), removed = Nil)
      def profile(name: Username) =
        if (name == fixture.theirs(1)) { missingPage }
        else { fixture.profile(name) }
      val recorded =
        UnresolvedBoardPlayer.selectAll.map(
          _.filter(_.matchId == fixture.matchId).map(p => (p.board.toInt, p.username))
        )
      for {
        _          <- fixture.seedClubs *> fixture.queue
        whileRead  <- Ref.make(List.empty[(Int, Username)])
        _          <- MatchFixture.process(page, profile)(n => recorded.flatMap(whileRead.set).as(fixture.bothWon(n)))
        before     <- whileRead.get
        withBoard  <- recorded
        board      <- fixture.storedBoard(1)
        _          <- UnresolvedBoardPlayer.delete(fixture.matchId, 1, isTeam1 = false) *> fixture.queue
        _          <- MatchFixture.process(page, profile)(n => ZIO.succeed(fixture.bothWon(n)))
        afterwards <- recorded
      } yield assertTrue(
        before.isEmpty,
        withBoard == List((1, fixture.theirs(1))),
        board.exists(b => b.team1PlayerIdOption.contains(fixture.oursId(1)) && b.team2PlayerIdOption.isEmpty),
        afterwards == withBoard
      )
    },
    test("a player a retry finds while their match is read again is not recorded as unresolved once more") {
      val fixture = MatchFixture(ClubMatchId(6865), boards = 1)
      for {
        _      <- fixture.seedClubs *> fixture.seedPlayers *> ClubMatch.upsert(fixture.row) *> fixture.queue
        _      <- ClubMatchBoard.insertBatch(List(fixture.board(1).copy(team2PlayerIdOption = None)))
        _      <- ClubMatchGame.insertBatch(fixture.running(1))
        bodies <- ZIO.environment[BodyStore]
        _ <- ForcedOverlap.run(
          first = ClubMatch.selectFetchedAtForUpdate(fixture.matchId) *>
            ClubMatchBoard.updatePlayerId(fixture.matchId, 1, isTeam1 = false, fixture.theirsId(1)),
          second = process(fixture, fixture.page(wonOn = Set.empty, removed = Nil))
            .provideSomeEnvironment[PostgresClient](_ ++ bodies).orDie
        )
        board      <- fixture.storedBoard(1)
        unresolved <- UnresolvedBoardPlayer.selectAll
      } yield assertTrue(board.contains(fixture.board(1)), unresolved.isEmpty)
    },
    test("a page with one team's player only on a board fails the match and leaves its rows as stored") {
      val fixture = MatchFixture(ClubMatchId(6866), boards = 2)
      for {
        _ <- fixture.seed(fixture.wonBoth(1))
        page = fixture.pageListing(ourBoards = List(1, 2), theirBoards = List(1), wonOn = Set(1, 2), removed = Nil)
        run    <- process(fixture, page)
        failed <- run.ctx.matchesFailed.get
        row    <- ClubMatch.selectId(fixture.matchId)
        boards <- ClubMatchBoard.selectMatch(fixture.matchId)
        games  <- ClubMatchGame.selectMatch(fixture.matchId)
        status <- fixture.pendingStatus
        logged <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        (failed, status) == (1, Some(PendingMatchStatus.ApiError)),
        run.boardsRequested.isEmpty,
        row.contains(fixture.row),
        boards.toSet == Set(fixture.board(1).copy(team1ScoreX2 = 4), fixture.board(2)),
        games.toSet == fixture.wonBoth(1) ++ fixture.running(2),
        logged.exists(_.contains("the match page has only one team's player on board 2"))
      )
    },
    test("a refresh requests only the boards with an undated result, and then records its marker") {
      val fixture = MatchFixture(ClubMatchId(6859), boards = 2)
      val undated = Set(true, false).map(fixture.won(2, _, endTime = None))
      for {
        _ <- fixture.seed(fixture.wonBoth(1) ++ undated)
        run <- serving(fixture.page(wonOn = Set(1, 2), removed = Nil), fixture.profile) { n =>
          ZIO.succeed(fixture.bothWon(n))
        }(HistoryProcessing.refreshSingleMatch(_, fixture.matchId))
        results <- fixture.storedGames(2)
        marker  <- ClubMatch.selectProcessedBodyHash(fixture.matchId)
      } yield assertTrue(
        run.boardsRequested == List(2),
        results == fixture.wonBoth(2),
        marker.isDefined
      )
    },
    test("a run's summary counts the boards its refresh requested") {
      val fixture = MatchFixture(ClubMatchId(6863), boards = 2)
      val undated = Set(true, false).map(fixture.won(2, _, endTime = None))
      val settled = fixture.row.copy(
        status = ClubMatchStatus.Finished,
        endTime = Some(t0.plus(Duration.ofDays(4))),
        fetchedAt = t0.plus(Duration.ofDays(100))
      )
      for {
        _ <- fixture.seed(fixture.wonBoth(1) ++ undated)
        _ <- ClubMatch.upsert(settled) *> HistoryPendingMatch.delete(clubId, fixture.matchId)
        run <- runHistory(fixture.page(wonOn = Set(1, 2), removed = Nil), HistoryTestSupport.refreshRun(clubSlug)) { n =>
          ZIO.succeed(fixture.bothWon(n))
        }
        logged <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        run.boardsRequested == List(2),
        logged.contains("Boards requested: 1"),
        logged.exists(m => m.contains("boards updated: 1 |") && m.contains("| refreshed: 1"))
      )
    },
    test("a board the page no longer lists is removed, and the others are not requested") {
      val fixture = MatchFixture(ClubMatchId(6860), boards = 2)
      for {
        _ <- fixture.seed(fixture.wonBoth(1) ++ fixture.wonBoth(2))
        run <- process(
          fixture,
          fixture.pageListing(ourBoards = List(1), theirBoards = List(1), wonOn = Set(1), removed = Nil)
        )
        boards <- ClubMatchBoard.selectMatch(fixture.matchId)
        games  <- ClubMatchGame.selectMatch(fixture.matchId)
      } yield assertTrue(
        run.boardsRequested.isEmpty,
        boards == List(fixture.board(1).copy(team1ScoreX2 = 4)),
        games.toSet == fixture.wonBoth(1)
      )
    }
  ) @@ TestAspect.before(clearMatches)).provideShared(
    FreshSchemaLayer("test_boards_requested", Tables.ensureTables)
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock
}
