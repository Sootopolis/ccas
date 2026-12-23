package ccas.analysis.apps.membership

import java.sql.SQLException
import java.time.Instant

import com.augustnagro.magnum.sql
import zio.{Chunk, RIO, ZIO}
import zio.http.*

import ccas.analysis.apps.{NamedClub, TestTimes}
import ccas.analysis.apps.membership.MembershipChange.{
  MemberChange,
  MemberChangeSummary,
  ReconciliationResult,
  StoredRoster
}
import ccas.analysis.apps.membership.MembershipClassify.{PhaseBResult, PhaseCResult}
import ccas.analysis.apps.membership.MembershipReport.ReportResult
import ccas.analysis.tables.{
  CandidateOutcome,
  Club,
  ClubMember,
  Player,
  PlayerMatchRef,
  PlayerSnapshot,
  RecruitmentCandidate
}
import ccas.analysis.tables.subtypes.RecruitmentRunId
import ccas.api.misc.subtypes.{ClubId, ClubSlug, PlayerId, Username}
import ccas.utils.client.{BodyStore, ChessComClient, TestChessComClientSupport}
import ccas.utils.sql.{PostgresClient, TestDbCleanup}
import ccas.utils.sql.PostgresClient.connectZIO

object TestMembershipAppSupport {

  // Back-compat alias so test files that wildcard-import this object still resolve `Times.t0`. New tests should
  // reference `TestTimes` directly.
  val Times = TestTimes

  // --- IDs ---

  val pid0 = PlayerId(100)
  val pid1 = PlayerId(101)
  val pid2 = PlayerId(102)
  val pid3 = PlayerId(103)
  val pid4 = PlayerId(104)
  val pid5 = PlayerId(105)

  val clubId = ClubId(500)
  val club   = Club(clubId, TestTimes.t0, ClubSlug("test-club"), "Test Club", None, None, None)

  val namedClub = NamedClub(clubId, club.slug)

  val otherClubId = ClubId(501)
  val otherClub   = Club(otherClubId, TestTimes.t0, ClubSlug("other-club"), "Other Club", None, None, None)

  // --- Helpers ---

  /** One player per named change, numbered from [[pid0]] by their place in the list. */
  def summariesOf(changes: (String, MemberChange)*): Chunk[MemberChangeSummary] =
    Chunk.from(changes).zipWithIndex.map { case ((name, change), index) =>
      MemberChangeSummary(PlayerId(PlayerId.unwrap(pid0) + index), Username(name), Chunk(change))
    }

  /** A reconcile's report as its job log reads, without each line's time. */
  def reconciliationText(result: ReconciliationResult): String =
    MembershipReport.reconciliationReportLines(result, invitations = Map.empty).map(_ + "\n").mkString

  /** A date-range report as its job log reads, without each line's time. */
  def rangeText(result: ReportResult): String =
    MembershipReport.reportLines(namedClub, TestTimes.t0, TestTimes.t3, result).map(_ + "\n").mkString

  val emptyStoredRoster: StoredRoster = StoredRoster(
    membersByPlayerId = Map.empty,
    membersByUsername = Map.empty,
    unlistedByPlayerId = Map.empty,
    lastObservedAt = None,
    slugs = Set.empty,
    knownPlayersByUsername = Map.empty
  )

  val noSettlement: ClosedAccountClubs.Settlement =
    ClosedAccountClubs.Settlement(hidden = Chunk.empty, opened = Chunk.empty, unsettled = Chunk.empty)

  val nothingListed: PhaseBResult = PhaseBResult(
    resolvedIds = Set.empty,
    changes = Chunk.empty,
    newPlayers = Chunk.empty,
    updatedPlayers = Chunk.empty,
    archivedSnapshots = Chunk.empty,
    newMemberships = Chunk.empty,
    closedMemberships = Chunk.empty,
    reopenedMemberships = Chunk.empty,
    unsettledJoins = Chunk.empty,
    unread = Chunk.empty
  )

  val nothingDisappeared: PhaseCResult = PhaseCResult(
    changes = Chunk.empty,
    updatedPlayers = Chunk.empty,
    archivedSnapshots = Chunk.empty,
    closedMemberships = Chunk.empty,
    hiddenMemberships = Chunk.empty,
    uncheckedMemberships = Chunk.empty,
    listed = Map.empty
  )

  /** A player's club list: each club by slug, with when they joined it. */
  def clubListJson(clubs: (String, Instant)*): String =
    clubs.map { (slug, joined) =>
      s"""{"name": "Club", "last_activity": 0, "url": "https://www.chess.com/club/$slug",
         | "joined": ${joined.getEpochSecond}}""".stripMargin
    }.mkString("""{"clubs": [""", ", ", "]}")

  // Mirrors Chess.com's canonical "not found." 404 body so HttpStatusException.classify dispatches to ReportedNotFound.
  private val notFoundBody: String = """{"code": 0, "message": "Resource \"\" not found."}"""

  /** Chess.com's 404 reporting that what was asked for does not exist (ADR 0019). */
  val reportedNotFound: Response = Response.json(notFoundBody).copy(status = Status.NotFound)

  /** A 404 whose body is not Chess.com's "not found.", which is a malfunction rather than an answer (ADR 0019). */
  val unreportedNotFound: Response =
    Response.json(TestChessComClientSupport.internalErrorBody).copy(status = Status.NotFound)

  def fakeChessComClient(
    responses: Map[String, String],
    failures: Set[String] = Set.empty,
    clubsResponses: Map[String, String] = Map.empty,
    matchResponses: Map[String, String] = Map.empty,
    boardResponses: Map[(String, String), String] = Map.empty,
    profileFailures: Map[String, Response] = Map.empty
  ): RIO[PostgresClient & BodyStore, ChessComClient] = {
    val routes: Routes[Any, Response] = Routes(
      Method.GET / "pub" / "player" / string("username") -> handler { (username: String, _: Request) =>
        if (failures.contains(username)) { Response.json(notFoundBody).copy(status = Status.NotFound) }
        else {
          profileFailures.getOrElse(
            username,
            responses.get(username).fold(Response.json(notFoundBody).copy(status = Status.NotFound))(Response.json(_))
          )
        }
      },
      Method.GET / "pub" / "player" / string("username") / "clubs" -> handler { (username: String, _: Request) =>
        clubsResponses.get(username).fold(Response.json(notFoundBody).copy(status = Status.NotFound))(Response.json(_))
      },
      // /pub/match/{id}/{board} — the board endpoint used by `UsernameRenameResolver`'s Tier B fallback.
      Method.GET / "pub" / "match" / string("matchId") / string("board") -> handler {
        (matchId: String, board: String, _: Request) =>
          boardResponses.get((matchId, board)).fold(Response.json(notFoundBody).copy(status = Status.NotFound))(
            Response.json(_)
          )
      },
      Method.GET / "pub" / "match" / string("matchId") -> handler { (matchId: String, _: Request) =>
        matchResponses.get(matchId).fold(Response.json(notFoundBody).copy(status = Status.NotFound))(Response.json(_))
      }
    )
    TestChessComClientSupport.fakeClient(routes)
  }

  private val testPlayerIds = List(pid0, pid1, pid2, pid3, pid4, pid5)

  def seedDb(
    players: List[Player] = Nil,
    snapshots: List[PlayerSnapshot] = Nil,
    members: List[ClubMember] = Nil,
    matchRefs: List[PlayerMatchRef] = Nil
  ): RIO[PostgresClient, Unit] =
    for {
      _ <- connectZIO(sql"DELETE FROM club_member WHERE club_id = $clubId".update.run())
      _ <- connectZIO(sql"DELETE FROM club_roster_coverage WHERE club_id = $clubId".update.run())
      _ <- ZIO.foreachDiscard(testPlayerIds) { pid =>
        connectZIO(sql"DELETE FROM recruitment_candidate WHERE player_id = $pid".update.run()) *>
          connectZIO(sql"DELETE FROM player_match_ref WHERE player_id = $pid".update.run()) *>
          connectZIO(sql"DELETE FROM player_snapshot WHERE player_id = $pid".update.run()) *>
          connectZIO(sql"DELETE FROM player_club_list WHERE player_id = $pid".update.run()) *>
          TestDbCleanup.deletePlayer(pid)
      }
      _ <- Club.upsert(club)
      _ <- Player.writeBatch(inserted = players, updated = Nil)
      _ <- ZIO.whenDiscard(snapshots.nonEmpty)(PlayerSnapshot.insertBatch(snapshots))
      _ <- ZIO.whenDiscard(members.nonEmpty)(ClubMember.insertBatch(members))
      _ <- ZIO.foreachDiscard(matchRefs)(PlayerMatchRef.upsert)
    } yield ()

  /** The club's rows as most tests compare them: without the window a roster gives a new row's start, which the live
    * clock dates (ADR 0038). The tests of that window read it from [[ClubMember.selectClub]].
    */
  def storedRows: RIO[PostgresClient, List[ClubMember]] =
    ClubMember.selectClub(clubId).map(_.map(withoutStartWindow))

  def withoutStartWindow(row: ClubMember): ClubMember = row.copy(firstSeen = None, lastAbsent = None)

  def seedRecruitmentInvitation(
    forClubId: ClubId,
    playerId: PlayerId,
    evaluatedAt: Instant
  ): ZIO[PostgresClient, SQLException, Unit] =
    for {
      criteriaId <- connectZIO {
        sql"""INSERT INTO recruitment_criteria (
                nationality_exclude, nationality_countries, exclude_clubs,
                exclude_source_admins, exclude_former_members
              ) VALUES (false, '{}', '{}', false, false)
              RETURNING criteria_id""".query[Long].run().head
      }
      runId <- connectZIO {
        sql"""INSERT INTO recruitment_run (club_id, criteria_id, trigger, started_at, candidates_found)
              VALUES ($forClubId, $criteriaId, 'Cli', $evaluatedAt, 1)
              RETURNING run_id""".query[RecruitmentRunId].run().head
      }
      _ <- RecruitmentCandidate.insertIfNew(
        RecruitmentCandidate(runId, playerId, evaluatedAt, CandidateOutcome.Invited, None, None, None)
      )
    } yield ()
}
