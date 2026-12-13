package ccas.analysis.apps

import zio.{RIO, ZIO}

import ccas.analysis.apps.ref.RefHelpers
import ccas.analysis.tables.*
import ccas.api.clubmatch.ApiMatchBoard
import ccas.api.clubmatch.TeamMatchPlayerStarted
import ccas.api.misc.subtypes.{ClubMatchId, PlayerId, Username}
import ccas.api.player.ApiPlayer
import ccas.api.tournament.ApiTournament
import ccas.utils.client.{swallowRecoveryErrors, ChessComClient, HttpStatusException, ReportedNotFound}
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.withTransaction

/** Resolves the current canonical username for a player whose previously-known username 404s on Chess.com.
  *
  *  - **Tier A (DB lookup)** — never fires HTTP: [[PlayerName.selectCurrentHolder]], then
  *    [[PlayerName.selectHolders]] on a miss, for renames our DB already learned by another path.
  *  - **Tier B (board endpoint)** — only when Tier A returns `None` and a `playerIdHint` is supplied. Fetches a
  *    `PlayerMatchRef` board and identifies the player by eliminating the opposing side's canonical name, optionally
  *    falling back to `PlayerTournamentRef`.
  *
  * A verification fetch confirms the `playerId` before the name is returned; [[resolveAndReconcile]] also runs
  * `PlayerUpdater.reconcile` so future lookups skip the resolver. Every candidate is a name some player holds now, so
  * a player holding none yields no candidate from the database.
  *
  * Why the entry points gate on [[ccas.utils.client.ReportedNotFound]] rather than any 404, and what a failed
  * resolution does: `docs/adr/0010-rename-recovery-for-usernames-and-club-slugs.md` (tombstones superseded).
  */
object UsernameRenameResolver {

  /** Resolves the current canonical username AND verifies via `ApiPlayer` fetch. Does NOT update the `player` table
    * — callers that batch the rename into their own transaction (alongside other writes) should use this and run
    * `PlayerUpdater.reconcile` themselves so the rename and downstream writes commit atomically. Callers that just
    * want the rename persisted with no other side effects should use [[resolveAndReconcile]].
    *
    * `None` means no rename was found. A resolution that cannot tell — a database error, or a verification fetch that
    * fails other than by a reported 404 — fails with its own error instead.
    */
  def resolveAndVerify(
    client: ChessComClient,
    staleUsername: Username,
    playerIdHint: Option[PlayerId],
    tournamentFallback: Boolean = true
  ): RIO[PostgresClient, Option[(Username, ApiPlayer)]] =
    resolveCandidate(staleUsername, playerIdHint, client, tournamentFallback).flatMap {
      case None            => ZIO.none
      case Some(candidate) => verify(client, candidate)
    }

  /** Resolves the current canonical username AND persists the discovery via `PlayerUpdater.reconcile` in a dedicated
    * transaction. Returns the verified `ApiPlayer`. Use this when the caller has no other writes to coordinate;
    * otherwise prefer [[resolveAndVerify]] + caller-side reconcile inside the caller's existing transaction.
    */
  def resolveAndReconcile(
    client: ChessComClient,
    staleUsername: Username,
    playerIdHint: Option[PlayerId],
    tournamentFallback: Boolean = true
  ): RIO[PostgresClient, Option[(Username, ApiPlayer)]] =
    resolveAndVerify(client, staleUsername, playerIdHint, tournamentFallback).tap {
      case Some((_, apiPlayer)) => withTransaction(PlayerUpdater.reconcile(apiPlayer))
      case None                 => ZIO.unit
    }

  /** Convenience: fetches `/pub/player/{username}` and falls back to rename recovery on 404. Returns the verified
    * (post-recovery) `ApiPlayer`; on 404 with no rename found, the original 404 propagates, and a resolution that
    * cannot tell fails with its own error, so a caller never reads it as absence. Suitable for callers
    * that will run their own `PlayerUpdater.reconcile` inside a transaction with subsequent writes.
    */
  def fetchOrRecover(
    client: ChessComClient,
    username: Username,
    playerIdHint: Option[PlayerId] = None
  ): RIO[PostgresClient, ApiPlayer] =
    client.getUncached[ApiPlayer](ApiPlayer.getUrl(username)).catchSome { case e: ReportedNotFound =>
      resolveAndVerify(client, username, playerIdHint).flatMap {
        case Some((_, apiPlayer)) => ZIO.succeed(apiPlayer)
        case None                 => ZIO.fail(e)
      }
    }

  /** Board-keyed entry point used by `HistorySeeding.retryUnresolvedPlayers`. Given a stale username plus the board
    * coordinates from `unresolved_board_player`, fetches the board endpoint, eliminates the opposing side's known
    * canonical name, and returns the surviving username. Verification is the caller's responsibility (the existing
    * unresolved-player retry flow already calls `resolveByUsername` after this).
    */
  def resolveFromBoard(
    client: ChessComClient,
    staleUsername: Username,
    matchId: ClubMatchId,
    board: Short,
    isTeam1: Boolean,
    isLive: Boolean
  ): RIO[PostgresClient, Option[Username]] =
    for {
      boardData <- fetchBoard(client, matchId, board, isLive)
      usernames = boardData.usernames
      result <-
        if (usernames.size != 2) { ZIO.none }
        else {
          opposingCurrentUsername(client, matchId, board, isTeam1, isLive).map(_.flatMap { other =>
            usernames.filterNot(_ == other) match {
              case ours :: Nil if ours != staleUsername => Some(ours)
              case _                                    => None
            }
          })
        }
    } yield result

  // ---- Tier A: DB lookup ----

  /** The player a tier found, with the name to ask Chess.com for them under. */
  private final case class Candidate(playerId: PlayerId, username: Username)

  /** The player the stale name points to, with the name they hold now. */
  private def tierADb(
    staleUsername: Username,
    playerIdHint: Option[PlayerId]
  ): RIO[PostgresClient, Option[Candidate]] = {
    val playerIdOption = PlayerName.selectCurrentHolder(staleUsername).flatMap {
      case Some(currentHolder) =>
        // A hint matching the current holder means the 404 is a deletion, not a rename; one differing from it means
        // the freed handle was recycled, so the hint is ours. With no hint, deletion and recycling look alike.
        ZIO.succeed(playerIdHint.filter(_ != currentHolder))
      case None =>
        // No player holds the stale username now; ask who held it before.
        PlayerName.selectHolders(staleUsername).map { holders =>
          playerIdHint match {
            case Some(hint) => Option.when(holders.contains(hint))(hint)
            case None =>
              holders match {
                case pid :: Nil => Some(pid)
                case _          => None // ambiguous (several former holders) or never held
              }
          }
        }
    }
    playerIdOption.flatMap {
      case Some(playerId) => PlayerName.selectCurrentName(playerId).map(_.map(Candidate(playerId, _)))
      case None           => ZIO.none
    }
  }

  // ---- Tier B: Board endpoint trick ----

  private def tierBBoard(
    client: ChessComClient,
    playerId: PlayerId,
    staleUsername: Username,
    tournamentFallback: Boolean
  ): RIO[PostgresClient, Option[Username]] =
    PlayerMatchRef.findOrInfer(playerId).flatMap {
      case Some(ref) => resolveFromBoard(client, staleUsername, ref.matchId, ref.boardIdx, ref.isTeam1, ref.isLive)
      case None =>
        if (tournamentFallback) {
          PlayerTournamentRef.selectId(playerId).flatMap {
            case None      => ZIO.none
            case Some(ref) => resolveFromTournament(client, ref, staleUsername)
          }
        } else { ZIO.none }
    }.swallowRecoveryErrors(s"Tier B rename recovery for $staleUsername")

  private def fetchBoard(
    client: ChessComClient,
    matchId: ClubMatchId,
    board: Short,
    isLive: Boolean
  ): RIO[Any, ApiMatchBoard] = {
    val url = if (isLive) { ApiMatchBoard.liveUrl(matchId, board.toInt) }
    else { ApiMatchBoard.dailyUrl(matchId, board.toInt) }
    client.get[ApiMatchBoard](url)
  }

  /** Finds the opposing player's current username on this board, preferring the DB-first path. If the opposing side
    * is already linked on `club_match_board`, reads their current username from `player_name`. Otherwise falls back to
    * the match endpoint's match-time username (still authoritative for the common case where only one side was
    * renamed). The fallback dispatches to the daily or live match endpoint via `RefHelpers.fetchTeamMatchTeamsOptional`.
    */
  private def opposingCurrentUsername(
    client: ChessComClient,
    matchId: ClubMatchId,
    board: Short,
    isTeam1: Boolean,
    isLive: Boolean
  ): RIO[PostgresClient, Option[Username]] =
    for {
      rows <- ClubMatchBoard.selectMatch(matchId)
      opposingPidOption = rows.find(_.board == board).flatMap { row =>
        if (isTeam1) { row.team2PlayerIdOption }
        else { row.team1PlayerIdOption }
      }
      result <- opposingPidOption match {
        case Some(pid) => PlayerName.selectCurrentName(pid)
        case None      => opposingUsernameFromMatchEndpoint(client, matchId, board, isTeam1, isLive)
      }
    } yield result

  private def opposingUsernameFromMatchEndpoint(
    client: ChessComClient,
    matchId: ClubMatchId,
    board: Short,
    isTeam1: Boolean,
    isLive: Boolean
  ): RIO[Any, Option[Username]] =
    RefHelpers.fetchTeamMatchTeamsOptional(client, matchId, isLive).map { teamsOption =>
      teamsOption.flatMap { teams =>
        val opposingTeam = if (isTeam1) { teams.team2 }
        else { teams.team1 }
        opposingTeam.players.collectFirst {
          case p: TeamMatchPlayerStarted if p.board.path.segments.lastOption.exists(_.toShort == board) => p.username
        }
      }
    }.catchSome { case _: HttpStatusException => ZIO.none }

  private def resolveFromTournament(
    client: ChessComClient,
    ref: PlayerTournamentRef,
    staleUsername: Username
  ): RIO[Any, Option[Username]] =
    client.get[ApiTournament](ApiTournament.getUrl(ref.tournamentSlug)).map { tournament =>
      tournament.players.lift(ref.playerIdx).map(_.username).filter(_ != staleUsername)
    }.catchSome { case _: HttpStatusException => ZIO.none }

  // ---- Orchestration ----

  /** Tier A first; if it returns None and we have a hint, try Tier B. Either names the player it found, with the name
    * to verify. A tier whose resource cannot answer yields `None`, so the caller's original 404 stands; a database
    * error fails, since it says nothing about the name ([[swallowRecoveryErrors]]).
    */
  private def resolveCandidate(
    staleUsername: Username,
    playerIdHint: Option[PlayerId],
    client: ChessComClient,
    tournamentFallback: Boolean
  ): RIO[PostgresClient, Option[Candidate]] =
    tierADb(staleUsername, playerIdHint).flatMap {
      case some @ Some(_) => ZIO.succeed(some)
      case None =>
        playerIdHint match {
          case Some(pid) => tierBBoard(client, pid, staleUsername, tournamentFallback).map(_.map(Candidate(pid, _)))
          case None      => ZIO.none
        }
    }.swallowRecoveryErrors(s"resolver for $staleUsername")

  /** Verification fetch. Confirms the candidate's name resolves on Chess.com to the candidate's player: with no hint,
    * a name our records gave a stale name's former holder may since have passed to another account (#629).
    * Returns `None` on a reported 404 (resolver guessed wrong) or on playerId mismatch. Any other failure, a 404 with
    * an internal-error body included, says nothing about the guess, so it fails (#593).
    */
  private def verify(
    client: ChessComClient,
    candidate: Candidate
  ): RIO[Any, Option[(Username, ApiPlayer)]] =
    client.getUncachedOptional[ApiPlayer](ApiPlayer.getUrl(candidate.username)).map { apiPlayerOption =>
      apiPlayerOption.filter(_.playerId == candidate.playerId).map(p => (p.username, p))
    }
}

/** Adds a `withPlayerRenameRecovery` combinator that wraps any 404-prone effect with the resolver and a caller-
  * supplied retry. The caller passes the URL's username and an optional `playerIdHint`; on a 404 we attempt the
  * full Tier-A → Tier-B → verification → reconcile flow and re-execute `retryWith(freshUsername)` on success. Any
  * other failure, or a resolver miss, propagates the original error; a resolution that cannot tell fails with its own.
  */
extension [R, A](self: ZIO[R, Throwable, A])
  def withPlayerRenameRecovery(
    client: ChessComClient,
    stale: Username,
    playerIdHint: Option[PlayerId]
  )(retryWith: Username => ZIO[R, Throwable, A]): ZIO[R & PostgresClient, Throwable, A] =
    self.catchSome { case e: ReportedNotFound =>
      UsernameRenameResolver.resolveAndReconcile(client, stale, playerIdHint).flatMap {
        case Some((fresh, _)) =>
          ZIO.logInfo(s"  Rename recovered: $stale → $fresh; retrying") *> retryWith(fresh)
        case None => ZIO.fail(e)
      }
    }
