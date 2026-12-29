package ccas.analysis.apps.history

import java.sql.SQLException

import com.augustnagro.magnum.*
import zio.{Clock, Ref, RIO, ZIO}
import zio.http.Response
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault, ZTestLogger}

import MatchFixture.*

import ccas.analysis.apps.TestTimes.t0
import ccas.analysis.apps.recruitment.RecruitmentTestSupport.apiPlayerJson
import ccas.analysis.tables.*
import ccas.api.misc.enums.ClubMatchStatus
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, PlayerId, Username}
import ccas.utils.ProgressDisplay
import ccas.utils.client.{BodyStore, ChessComClient}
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

  /** Both games of board `n`, won by us and stored without their end dates. */
  private def undatedOn(fixture: MatchFixture, n: Int): Set[ClubMatchGame] =
    Set(true, false).map(fixture.won(n, _, endTime = None))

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
      val undated = undatedOn(fixture, 2)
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
      for {
        // Board 2's games are stored as running, not as undated results, which the run would queue before its refresh.
        _ <- fixture.seedSettled(fixture.wonBoth(1))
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
    test("an ordinary run dates a finished match's undated results, requesting only their board") {
      val fixture = MatchFixture(ClubMatchId(6871), boards = 2)
      for {
        _ <- fixture.seedSettled(fixture.wonBoth(1) ++ undatedOn(fixture, 2))
        run <- runHistory(fixture.finishedPage, HistoryTestSupport.plainRun(clubSlug)) { n =>
          ZIO.succeed(fixture.bothWon(n))
        }
        results <- fixture.storedGames(2)
        row     <- ClubMatch.selectId(fixture.matchId)
        status  <- fixture.pendingStatus
        logged  <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        run.boardsRequested == List(2),
        results == fixture.wonBoth(2),
        row.exists(_.status == ClubMatchStatus.Finished),
        status.isEmpty,
        logged.contains("  Finished matches with an undated result: 1 queued, to date them")
      )
    },
    test("a refresh leaves out a match its own run has just tried to date, its board unread or its page missing") {
      val fixture = MatchFixture(ClubMatchId(6876), boards = 1)
      def requestsOf(page: Response, history: RIO[ProgressDisplay & ChessComClient & PostgresClient, Unit]) =
        MatchFixture.clearMatches *> fixture.seedSettled(undatedOn(fixture, 1)) *>
          runHistory(page, history)(_ => ZIO.succeed(brokenPage)).map(_.boardsRequested)
      for {
        ordinary  <- requestsOf(fixture.finishedPage, HistoryTestSupport.plainRun(clubSlug))
        refreshed <- requestsOf(fixture.finishedPage, HistoryTestSupport.refreshRun(clubSlug))
        _         <- requestsOf(missingPage, HistoryTestSupport.refreshRun(clubSlug))
        missing   <- ZTestLogger.logOutput.map(_.map(_.message()).filter(_.contains("6876: reported not found")))
      } yield assertTrue(
        ordinary.nonEmpty,
        refreshed == ordinary,
        missing.toList == List("    Match 6876: reported not found; kept as finished, with the results stored")
      )
    },
    test("a finished match whose undated result's board can't be read is tried again by the next run") {
      val fixture = MatchFixture(ClubMatchId(6872), boards = 1)
      val undated = undatedOn(fixture, 1)
      def run(board: Response) =
        runHistory(fixture.finishedPage, HistoryTestSupport.plainRun(clubSlug))(_ => ZIO.succeed(board))
      for {
        _      <- fixture.seedSettled(undated)
        failed <- run(brokenPage)
        kept   <- fixture.storedGames(1)
        read   <- run(fixture.bothWon(1))
        dated  <- fixture.storedGames(1)
      } yield assertTrue(
        failed.boardsRequested.distinct == List(1),
        kept.map(game => (game.team1IsWhite, game.winner, game.endTime)) ==
          undated.map(game => (game.team1IsWhite, game.winner, None)),
        read.boardsRequested == List(1),
        dated == fixture.wonBoth(1)
      )
    },
    test("of finished matches, only the club's own with an undated result are queued again, however old") {
      val fixture = MatchFixture(ClubMatchId(6873), boards = 1)
      // What a run queues, in the default mode and with --include-finished.
      def queuedFor(club: ClubId) =
        ZIO.foreach(List(false, true))(HistorySeeding.seedStaleMatches(club, _))
      def queuedWith(games: Set[ClubMatchGame], row: ClubMatch) =
        MatchFixture.clearMatches *> fixture.seedSettled(games) *> ClubMatch.upsert(row) *> queuedFor(clubId)
      val undated = undatedOn(fixture, 1)
      val none    = List.fill(2)(HistorySeeding.StaleSeed(stale = 0, undated = 0))
      for {
        toDate   <- queuedWith(undated, fixture.settled)
        status   <- fixture.pendingStatus
        others   <- queuedFor(ClubId(684))
        dated    <- queuedWith(fixture.wonBoth(1), fixture.settled)
        noResult <- queuedWith(Set.empty, fixture.settled)
        aborted  <- queuedWith(undated, fixture.settled.copy(status = ClubMatchStatus.Aborted))
        // Queued as stale in the second mode, so not counted twice.
        recent <- queuedWith(undated, fixture.settled.copy(fetchedAt = matchEnd))
      } yield assertTrue(
        toDate == List.fill(2)(HistorySeeding.StaleSeed(stale = 0, undated = 1)),
        status.contains(PendingMatchStatus.New),
        List(others, dated, noResult, aborted).forall(_ == none),
        recent == List(HistorySeeding.StaleSeed(0, undated = 1), HistorySeeding.StaleSeed(stale = 1, undated = 0))
      )
    },
    test("a finished match with results that is reported not found is kept, and counts as read, queued or refreshed") {
      val fixture = MatchFixture(ClubMatchId(6874), boards = 1)
      val undated = undatedOn(fixture, 1)
      val state =
        ClubMatch.selectId(fixture.matchId).someOrFailException <*> fixture.storedGames(1) <*> fixture.pendingStatus
      for {
        _          <- fixture.seedSettled(undated) *> fixture.queue
        queued     <- process(fixture, missingPage)
        afterQueue <- state
        refreshed <- serving(missingPage, fixture.profile)(_ => ZIO.succeed(missingPage)) { ctx =>
          Clock.instant.flatMap(HistoryProcessing.refreshSettledMatches(ctx, minAgeHours = 0, _))
        }
        afterwards <- state
        aborted    <- ZIO.foreach(List(queued, refreshed))(_.ctx.matchesAborted.get)
        logged     <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        List(afterQueue, afterwards).forall { (row, games, status) =>
          row.copy(fetchedAt = fixture.settled.fetchedAt) == fixture.settled && games == undated && status.isEmpty
        },
        afterQueue._1.fetchedAt.isAfter(fixture.settled.fetchedAt),
        afterwards._1.fetchedAt.isAfter(afterQueue._1.fetchedAt),
        aborted == List(0, 0),
        List("Match", "Refresh").forall { subject =>
          logged.contains(s"    $subject 6874: reported not found; kept as finished, with the results stored")
        }
      )
    },
    test("a match reported not found is still aborted while it runs, or if it finished with no result stored") {
      val fixture = MatchFixture(ClubMatchId(6875), boards = 1)
      def statusAfter(row: ClubMatch, games: Set[ClubMatchGame]) =
        for {
          _       <- MatchFixture.clearMatches *> fixture.seed(games) *> ClubMatch.upsert(row)
          run     <- process(fixture, missingPage)
          after   <- ClubMatch.selectId(fixture.matchId)
          aborted <- run.ctx.matchesAborted.get
        } yield (after.map(_.status), aborted)
      for {
        running  <- statusAfter(fixture.row, fixture.wonBoth(1))
        noResult <- statusAfter(fixture.settled, Set.empty)
      } yield assertTrue(List(running, noResult).forall(_ == (Some(ClubMatchStatus.Aborted), 1)))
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
