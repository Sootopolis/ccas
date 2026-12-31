package ccas.analysis.apps.history

import java.time.{Duration, Instant}

import com.augustnagro.magnum.sql
import zio.{durationInt, Ref, RIO, ZIO}
import zio.http.*

import MatchFixture.*

import ccas.analysis.apps.TestTimes.t0
import ccas.analysis.apps.history.HistoryUtils.ProcessingContext
import ccas.analysis.apps.recruitment.RecruitmentTestSupport.{
  apiClubJson,
  apiClubMembersJson,
  apiPlayerJson,
  emptyClubMatchesJson,
  emptyPlayerMatchesJson
}
import ccas.analysis.tables.*
import ccas.api.misc.enums.{BoardGameWinner, ClubMatchStatus, GameResultDetail, PlayerStatusCategory, TimeClass}
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug, Elo, PlayerId, Username}
import ccas.utils.ProgressDisplay
import ccas.utils.client.{BodyStore, ChessComClient, TestChessComClientSupport}
import ccas.utils.sql.{PostgresClient, TestDbCleanup}
import ccas.utils.sql.PostgresClient.connectZIO

/** A running match with `boards` boards, each between a player of ours, as team 1, and an opponent: as stored, and as
  * Chess.com serves it.
  */
private[history] final case class MatchFixture(matchId: ClubMatchId, boards: Int) {
  private val base    = ClubMatchId.unwrap(matchId)
  private val numbers = (1 to boards).toList

  def ours(board: Int): Username        = Username(s"ours-$base-$board")
  def theirs(board: Int): Username      = Username(s"theirs-$base-$board")
  def oursId(board: Int): PlayerId      = PlayerId(base * 100 + board * 2)
  def theirsId(board: Int): PlayerId    = PlayerId(base * 100 + board * 2 + 1)
  def oursIsWhiteId(board: Int): Long   = base * 100 + board * 2
  def theirsIsWhiteId(board: Int): Long = base * 100 + board * 2 + 1

  // === As stored ===

  val row: ClubMatch = ClubMatch(
    matchId = matchId,
    name = s"Match $matchId",
    status = ClubMatchStatus.InProgress,
    timeClass = TimeClass.Daily,
    startTime = Some(t0),
    endTime = None,
    boards = boards.toShort,
    team1ClubIdOption = Some(clubId),
    team1ScoreX2 = 0,
    team2ClubIdOption = Some(opponentId),
    team2ScoreX2 = 0,
    fetchedAt = fetchedAt,
    processedBodyHash = None
  )

  /** [[row]] once the match has finished and was last read past the stale window. */
  val settled: ClubMatch = row.copy(
    status = ClubMatchStatus.Finished,
    endTime = Some(matchEnd),
    fetchedAt = matchEnd.plus(Duration.ofDays(100))
  )

  def board(number: Int): ClubMatchBoard = ClubMatchBoard(
    matchId = matchId,
    board = number.toShort,
    team1PlayerIdOption = Some(oursId(number)),
    team1FairPlay = false,
    team2PlayerIdOption = Some(theirsId(number)),
    team2FairPlay = false,
    team1ScoreX2 = 0,
    team2ScoreX2 = 0
  )

  def game(board: Int, oursIsWhite: Boolean): ClubMatchGame = ClubMatchGame(
    matchId = matchId,
    board = board.toShort,
    team1IsWhite = oursIsWhite,
    gameIdOption = Some(if (oursIsWhite) oursIsWhiteId(board) else theirsIsWhiteId(board)),
    startTime = Some(t0.getEpochSecond),
    endTime = None,
    winner = None,
    detail = None,
    team1Rating = None,
    team2Rating = None
  )

  def running(board: Int): Set[ClubMatchGame] = Set(game(board, oursIsWhite = true), game(board, oursIsWhite = false))

  def won(board: Int, oursIsWhite: Boolean, endTime: Option[Long]): ClubMatchGame =
    game(board, oursIsWhite).copy(
      endTime = endTime,
      winner = Some(BoardGameWinner.Team1),
      detail = Some(GameResultDetail.Resigned)
    )

  /** Both games of a board as stored from its page, [[bothWon]]. */
  def wonBoth(board: Int): Set[ClubMatchGame] =
    Set(won(board, oursIsWhite = true, Some(end1)), won(board, oursIsWhite = false, Some(end2)))
      .map(_.copy(team1Rating = Some(Elo(1500)), team2Rating = Some(Elo(1500))))

  def seedPlayers: ZIO[PostgresClient, Throwable, Unit] = {
    val players = numbers.flatMap(n => List(oursId(n) -> ours(n), theirsId(n) -> theirs(n)))
    ZIO.foreachDiscard(players)((id, name) => Player.insertIfNew(playerNamed(id, name, t0)))
  }

  def seedClubs: ZIO[PostgresClient, Throwable, Unit] =
    Club.upsert(Club(clubId, t0, clubSlug, "Ours", None, None, None, None)) *>
      Club.upsert(Club(opponentId, t0, opponentSlug, "Theirs", None, None, None, None)).unit

  def queue: ZIO[PostgresClient, Throwable, Unit] =
    HistoryPendingMatch.insertBatch(List(HistoryPendingMatch(clubId, matchId))).unit

  /** The match as stored, queued for our club, every game still running except those in `games`. */
  def seed(games: Set[ClubMatchGame]): ZIO[PostgresClient, Throwable, Unit] = {
    val stillRunning = for {
      number      <- numbers
      oursIsWhite <- List(true, false)
      if !games.exists(g => g.board == number.toShort && g.team1IsWhite == oursIsWhite)
    } yield game(number, oursIsWhite)
    val rows = numbers.map { number =>
      board(number).copy(team1ScoreX2 = (games.count(g => g.board == number.toShort && g.winner.isDefined) * 2).toShort)
    }
    for {
      _ <- seedClubs *> seedPlayers
      _ <- ClubMatch.upsert(row)
      _ <- ClubMatchBoard.insertBatch(rows)
      _ <- ClubMatchGame.insertBatch(games ++ stillRunning)
      _ <- queue
    } yield ()
  }

  /** The match as stored once [[settled]], in nobody's queue. */
  def seedSettled(games: Set[ClubMatchGame]): ZIO[PostgresClient, Throwable, Unit] =
    seed(games) *> ClubMatch.upsert(settled) *> HistoryPendingMatch.delete(clubId, matchId).unit

  def storedBoard(number: Int): ZIO[PostgresClient, Throwable, Option[ClubMatchBoard]] =
    ClubMatchBoard.selectMatch(matchId).map(_.find(_.board == number.toShort))

  def storedGames(number: Int): ZIO[PostgresClient, Throwable, Set[ClubMatchGame]] =
    ClubMatchGame.selectMatch(matchId).map(_.filter(_.board == number.toShort).toSet)

  def pendingStatus: ZIO[PostgresClient, Throwable, Option[PendingMatchStatus]] =
    HistoryPendingMatch.selectClub(clubId).map(_.find(_.matchId == matchId).map(_.status))

  // === As served ===

  /** A board's page on which we won both games, under these names. */
  def bothWon(board: Int, ourName: Username, theirName: Username): Response = {
    def finished(id: Long, white: Username, black: Username, whiteWon: Boolean, end: Long) = {
      def side(name: Username, won: Boolean) =
        s"""{"username": "$name", "rating": 1500, "result": "${if (won) "win" else "resigned"}",
           "@id": "https://api.chess.com/pub/player/$name"}"""
      s"""{"white": ${side(white, whiteWon)}, "black": ${side(black, !whiteWon)},
         "url": "https://www.chess.com/game/daily/$id", "fen": "", "start_time": ${t0.getEpochSecond},
         "end_time": $end, "time_control": "1/259200", "rated": true}"""
    }
    val asWhite = finished(oursIsWhiteId(board), ourName, theirName, whiteWon = true, end1)
    val asBlack = finished(theirsIsWhiteId(board), theirName, ourName, whiteWon = false, end2)
    Response.json(s"""{"board_scores": {"$ourName": 2, "$theirName": 0}, "games": [$asWhite, $asBlack]}""")
  }

  def bothWon(board: Int): Response = bothWon(board, ours(board), theirs(board))

  /** The match's own page listing every board, with both games won by us on the boards in `wonOn`, the others still
    * running, and the players in `removed` removed for fair play.
    */
  def page(wonOn: Set[Int], removed: List[Username]): Response =
    pageListing(ourBoards = numbers, theirBoards = numbers, wonOn, removed)

  /** The match's own page once it has finished, with every game won by us. */
  def finishedPage: Response =
    listing(numbers, numbers, wonOn = numbers.toSet, removed = Nil, endOption = Some(matchEnd))

  /** [[page]], listing each team's players only on the boards given for it. */
  def pageListing(
    ourBoards: List[Int],
    theirBoards: List[Int],
    wonOn: Set[Int],
    removed: List[Username]
  ): Response =
    listing(ourBoards, theirBoards, wonOn, removed, endOption = None)

  /** The match's page, of a match finished at `endOption` or, without it, still running. */
  private def listing(
    ourBoards: List[Int],
    theirBoards: List[Int],
    wonOn: Set[Int],
    removed: List[Username],
    endOption: Option[Instant]
  ): Response = {
    def team(slug: ClubSlug, score: Int, listed: List[Int], name: Int => Username, result: String) = {
      val names    = listed.map(name)
      val removals = removed.filter(names.contains).map(name => s""""$name"""")
      val players = listed.map { n =>
        s"""{"username": "${name(n)}", "stats": "https://api.chess.com/pub/player/${name(n)}/stats",
           ${if (wonOn(n)) s""""played_as_white": "$result", "played_as_black": "$result",""" else ""}
           "board": "https://api.chess.com/pub/match/$matchId/$n"}"""
      }
      s"""{"@id": "https://api.chess.com/pub/club/$slug", "name": "$slug", "url": "https://www.chess.com/club/$slug",
         "score": $score, "players": [${players.mkString(",")}], "fair_play_removals": [${removals.mkString(",")}]}"""
    }
    val status = endOption.fold(""""in_progress"""")(end => s""""finished", "end_time": ${end.getEpochSecond}""")
    Response.json(s"""{"@id": "https://api.chess.com/pub/match/$matchId", "name": "Match $matchId",
         "url": "https://www.chess.com/club/matches/$matchId", "start_time": ${t0.getEpochSecond},
         "status": $status, "boards": ${ourBoards.size},
         "settings": {"rules": "chess", "time_class": "daily", "time_control": "1/259200", "min_required_games": 0},
         "teams": {"team1": ${team(clubSlug, wonOn.size * 2, ourBoards, ours, "win")},
                   "team2": ${team(opponentSlug, 0, theirBoards, theirs, "resigned")}}}""")
  }

  /** The profile that answers to one of the match's names, as they were when the match was seeded. */
  def profile(username: Username): Response =
    numbers.flatMap(n => List(ours(n) -> oursId(n), theirs(n) -> theirsId(n))).toMap.get(username)
      .fold(missingPage)(playerId => Response.json(apiPlayerJson(PlayerId.unwrap(playerId), username.value)))
}

private[history] object MatchFixture {

  /** Run before each test: a run takes up every match its club has queued or stored as running, and every player no run
    * has found.
    */
  val clearMatches: ZIO[PostgresClient, Throwable, Any] =
    connectZIO(sql"DELETE FROM unresolved_board_player".update.run()) *>
      TestDbCleanup.clearHistoryPendingMatches *> TestDbCleanup.clearMatches

  val clubId: ClubId         = ClubId(682)
  val clubSlug: ClubSlug     = ClubSlug("boards-test-club")
  val opponentId: ClubId     = ClubId(683)
  val opponentSlug: ClubSlug = ClubSlug("boards-test-opponent")

  val fetchedAt: Instant = t0.plus(Duration.ofDays(1))
  val end1: Long         = t0.plus(Duration.ofDays(2)).getEpochSecond
  val end2: Long         = t0.plus(Duration.ofDays(3)).getEpochSecond

  val matchEnd: Instant = t0.plus(Duration.ofDays(4))

  def brokenPage: Response =
    Response.json(TestChessComClientSupport.internalErrorBody).status(Status.NotFound)
  def missingPage: Response =
    Response.json(TestChessComClientSupport.reportedNotFoundBody).status(Status.NotFound)

  def playerNamed(id: PlayerId, name: Username, since: Instant): Player =
    Player(id, since, name, PlayerStatusCategory.Active, None, since)

  /** What a run asked Chess.com for beyond match pages: boards by number, and players by name. */
  final case class Run(
    ctx: ProcessingContext,
    boardsRequested: List[Int],
    profilesRequested: List[String],
    matchListsRequested: List[String]
  )

  /** Runs `work` for our club with match pages answering `page`, boards `boardPage` and profiles `profile`. */
  def serving(
    page: Response,
    profile: Username => Response
  )(boardPage: Int => ZIO[PostgresClient, Throwable, Response])(
    work: ProcessingContext => RIO[ProgressDisplay & PostgresClient, Any]
  ): RIO[PostgresClient & BodyStore, Run] =
    ZIO.scoped {
      for {
        env        <- ZIO.environment[PostgresClient]
        boards     <- Ref.make(List.empty[Int])
        profiles   <- Ref.make(List.empty[String])
        matchLists <- Ref.make(List.empty[String])
        routes = Routes(
          Method.GET / "pub" / "match" / long("matchId") -> handler((_: Long, _: Request) => page),
          Method.GET / "pub" / "match" / long("matchId") / int("board") -> handler { (_: Long, board: Int, _: Request) =>
            boards.update(_ :+ board) *> boardPage(board).provideEnvironment(env).orDie
          },
          Method.GET / "pub" / "player" / string("name") -> handler { (name: String, _: Request) =>
            profiles.update(_ :+ name).as(profile(Username(name)))
          },
          Method.GET / "pub" / "player" / string("name") / "matches" -> handler { (name: String, _: Request) =>
            matchLists.update(_ :+ name).as(Response.json(emptyPlayerMatchesJson))
          },
          Method.GET / "pub" / "club" / string("slug") -> handler { (slug: String, _: Request) =>
            Response.json(apiClubJson(ClubId.unwrap(clubId), slug))
          },
          Method.GET / "pub" / "club" / string("slug") / "members" -> handler { (_: String, _: Request) =>
            Response.json(apiClubMembersJson(Nil))
          },
          Method.GET / "pub" / "club" / string("slug") / "matches" -> handler { (_: String, _: Request) =>
            Response.json(emptyClubMatchesJson)
          }
        )
        // `makeClient`, for its short retries: `fakeClient` backs off for seconds. No retry of a 429, which waits 10 s.
        (client, _, _) <- TestChessComClientSupport.makeClient(
          handler = request => ZIO.scoped(routes.runZIO(request)),
          retryBase = 1.milli,
          max429Retries = 0
        )
        ctx <- ProcessingContext.make(client, clubId, clubSlug, Map.empty, Set.empty)
        _ <- work(ctx)
          .provideSomeEnvironment[PostgresClient](_.add[ProgressDisplay](ProgressDisplay.make(enabled = false)))
        boardsRequested     <- boards.get
        profilesRequested   <- profiles.get
        matchListsRequested <- matchLists.get
      } yield Run(ctx, boardsRequested.sorted, profilesRequested.sorted, matchListsRequested.sorted)
    }

  /** A whole History run for our club, such as [[HistoryTestSupport.plainRun]]: see [[serving]]. */
  def runHistory(page: Response, history: RIO[ProgressDisplay & ChessComClient & PostgresClient, Unit])(
    boardPage: Int => ZIO[PostgresClient, Throwable, Response]
  ): RIO[PostgresClient & BodyStore, Run] =
    serving(page, profile = _ => missingPage)(boardPage) { ctx =>
      history.provideSomeEnvironment[ProgressDisplay & PostgresClient](_.add[ChessComClient](ctx.client))
    }

  /** Processes our club's queue: see [[serving]]. */
  def process(
    page: Response,
    profile: Username => Response
  )(boardPage: Int => ZIO[PostgresClient, Throwable, Response]): RIO[PostgresClient & BodyStore, Run] =
    serving(page, profile)(boardPage)(HistoryProcessing.processWaves(_, Set.empty))
}
