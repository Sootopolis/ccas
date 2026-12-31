package ccas.analysis.apps.history

import java.time.Instant

import com.augustnagro.magnum.sql
import zio.{Chunk, Ref, UIO, ZIO, ZLayer}
import zio.http.*
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault}

import ccas.analysis.apps.recruitment.RecruitmentTestSupport.{
  apiClubJson,
  apiClubMembersJson,
  apiDailyMatchJson,
  emptyClubMatchesJson,
  emptyPlayerMatchesJson,
  notFoundResponse
}
import ccas.analysis.tables.*
import ccas.api.misc.enums.PlayerStatusCategory
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug, PlayerId, Username}
import ccas.api.player.ApiPlayerMatches
import ccas.utils.ProgressDisplay
import ccas.utils.client.TestChessComClientSupport
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient}
import ccas.utils.sql.PostgresClient.connectZIO

/** The players a History run starts from, whose match lists it queries. */
object TestHistoryMembers extends ZIOSpecDefault {

  private val t0 = Instant.parse("2024-01-01T00:00:00Z")

  override def spec: Spec[Any, Throwable] = suite("TestHistoryMembers")(
    test("a run starts from a player who sat on the club's side of a board, though no row records them") {
      val clubId = ClubId(910_900)
      val slug   = ClubSlug("history-members")
      val player = Player(PlayerId(910_901), t0, Username("board-only"), PlayerStatusCategory.Active, None, t0)
      for {
        queried <- Ref.make(Chunk.empty[String])
        served = routes(clubIds = Map(slug.value -> clubId), matchPages = Map.empty) { username =>
          queried.update(_ :+ username).as(emptyPlayerMatchesJson)
        }
        client <- TestChessComClientSupport.fakeClient(served)
        _      <- seedBoardPlayer(clubId, slug, player, matchId = 910_902)
        _ <- HistoryTestSupport.plainRun(slug)
          .provideSomeLayer[ProgressDisplay & PostgresClient](ZLayer.succeed(client))
        names   <- queried.get
        members <- ClubMember.selectClub(clubId)
      } yield assertTrue(names == Chunk(player.username.value), members.isEmpty)
    },
    test("a --full run finds a match on a member's list that the cache already held") {
      val clubId  = ClubId(910_910)
      val slug    = ClubSlug("history-full")
      val other   = "history-full-opponent"
      val matchId = ClubMatchId(910_913)
      val player  = Player(PlayerId(910_911), t0, Username("cached-list"), PlayerStatusCategory.Active, None, t0)
      val list =
        s"""{"finished": [{"name": "M", "url": "https://www.chess.com/club/matches/$matchId", "@id": "https://api.chess.com/pub/match/$matchId", "club": "https://api.chess.com/pub/club/$slug", "results": null, "board": null}], "in_progress": [], "registered": []}"""
      val page = apiDailyMatchJson(
        matchId = ClubMatchId.unwrap(matchId),
        team1Club = slug.value,
        team2Club = other,
        team1Players = Nil,
        team2Players = Nil
      )
      val served = routes(
        clubIds = Map(slug.value -> clubId, other -> ClubId(910_912)),
        matchPages = Map(ClubMatchId.unwrap(matchId) -> page)
      )(_ => ZIO.succeed(list))
      for {
        client <- TestChessComClientSupport.fakeClient(served)
        _      <- seedBoardPlayer(clubId, slug, player, matchId = 910_914)
        // Another job cached the list, and an earlier run marked the member read without looking at it (#684).
        _      <- client.get[ApiPlayerMatches](ApiPlayerMatches.getUrl(player.username))
        _      <- HistoryMemberQuery.upsert(HistoryMemberQuery(clubId, player.playerId, t0))
        before <- ClubMatch.selectId(matchId)
        _ <- HistoryTestSupport.fullRun(slug)
          .provideSomeLayer[ProgressDisplay & PostgresClient](ZLayer.succeed(client))
        after <- ClubMatch.selectId(matchId)
      } yield assertTrue(before.isEmpty, after.flatMap(_.team1ClubIdOption).contains(clubId))
    }
  ).provideShared(
    FreshSchemaLayer(schema = "test_history_members", onInit = Tables.ensureTables),
    ZLayer.succeed(ProgressDisplay.make(enabled = false))
  ) @@ TestAspect.withLiveClock

  /** Chess.com with an empty roster and match list for every club, serving `matchPages` by match id and each player's
    * match list from `playerList`.
    */
  private def routes(clubIds: Map[String, ClubId], matchPages: Map[Long, String])(
    playerList: String => UIO[String]
  ): Routes[Any, Response] = Routes(
    Method.GET / "pub" / "club" / string("slug") / "members" -> handler { (_: String, _: Request) =>
      Response.json(apiClubMembersJson(Nil))
    },
    Method.GET / "pub" / "club" / string("slug") / "matches" -> handler { (_: String, _: Request) =>
      Response.json(emptyClubMatchesJson)
    },
    Method.GET / "pub" / "club" / string("slug") -> handler { (name: String, _: Request) =>
      clubIds.get(name).fold(notFoundResponse)(id => Response.json(apiClubJson(ClubId.unwrap(id), name)))
    },
    Method.GET / "pub" / "player" / string("username") / "matches" -> handler { (username: String, _: Request) =>
      playerList(username).map(Response.json(_))
    },
    Method.GET / "pub" / "match" / long("id") -> handler { (id: Long, _: Request) =>
      matchPages.get(id).fold(notFoundResponse)(Response.json(_))
    }
  )

  /** Stores the club, and `player` on its side of the one board of a stored, finished match. */
  private def seedBoardPlayer(
    clubId: ClubId,
    slug: ClubSlug,
    player: Player,
    matchId: Long
  ): ZIO[PostgresClient, Throwable, Unit] =
    for {
      _ <- Club.upsert(Club(clubId, t0, slug, slug.value, None, None, None, None))
      _ <- Player.writeBatch(inserted = List(player), updated = Nil)
      _ <- connectZIO {
        sql"""INSERT INTO club_match (match_id, name, status, time_class, boards, team1_club_id, team1_score_x2,
                team2_club_id, team2_score_x2, fetched_at)
              VALUES ($matchId, 'A match', 'Finished', 'Daily', 1, $clubId, 2, NULL, 2, now())""".update.run()
        sql"""INSERT INTO club_match_board (match_id, board, team1_player_id, team1_fair_play, team2_player_id,
                team2_fair_play, team1_score_x2, team2_score_x2)
              VALUES ($matchId, 1, ${player.playerId}, false, NULL, false, 2, 2)""".update.run()
      }
    } yield ()
}
