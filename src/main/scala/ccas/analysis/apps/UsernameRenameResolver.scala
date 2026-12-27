package ccas.analysis.apps

import zio.{RIO, Task, ZIO}
import zio.http.URL

import ccas.analysis.apps.ref.RefHelpers
import ccas.analysis.tables.*
import ccas.api.clubmatch.ApiMatchBoard
import ccas.api.clubmatch.TeamMatchPlayerStarted
import ccas.api.misc.subtypes.{ClubMatchId, PlayerId, Username}
import ccas.api.player.ApiPlayer
import ccas.api.tournament.ApiTournamentRound
import ccas.utils.client.{ChessComClient, HttpStatusException, ReportedNotFound}
import ccas.utils.errors.safeMessage
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.withTransaction

/** Resolves the current canonical username for a player whose previously-known username 404s on Chess.com.
  *
  *  - **Tier A (DB lookup)** — never fires HTTP: [[PlayerName.selectCurrentHolder]], then
  *    [[PlayerName.selectHolders]] on a miss, for renames our DB already learned by another path.
  *  - **Tier B (a page they appear on)** — only with a player id, when Tier A leads nowhere. Reads the match board on
  *    record for the player, or else round 1 of the tournament on record, and takes the name on it that answers for
  *    their id.
  *
  * Either way a profile fetch confirms the player id before the name is returned; [[resolveAndReconcile]] also runs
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
    * `None` means our records lead to no rename and no page to look on. A search that cannot tell — a database error, a
    * page or a profile that cannot be read, or a page that does not lead to the player — fails with its own error
    * instead. The player id is required: with none, recovery can only guess, which [[fetchOrRecover]] marks (#634).
    */
  def resolveAndVerify(
    client: ChessComClient,
    staleUsername: Username,
    playerIdHint: PlayerId
  ): RIO[PostgresClient, Option[ApiPlayer]] =
    ZIO.collectFirst(
      List(
        resolveFromRecords(client, staleUsername, Some(playerIdHint)),
        tierBPage(client, playerIdHint, staleUsername)
      )
    )(identity)

  /** Resolves the current canonical username AND persists the discovery via `PlayerUpdater.reconcile` in a dedicated
    * transaction. Returns the verified `ApiPlayer`. Use this when the caller has no other writes to coordinate;
    * otherwise prefer [[resolveAndVerify]] + caller-side reconcile inside the caller's existing transaction.
    */
  def resolveAndReconcile(
    client: ChessComClient,
    staleUsername: Username,
    playerIdHint: PlayerId
  ): RIO[PostgresClient, Option[ApiPlayer]] =
    resolveAndVerify(client, staleUsername, playerIdHint).tap {
      case Some(apiPlayer) => withTransaction(PlayerUpdater.reconcile(apiPlayer))
      case None            => ZIO.unit
    }

  /** Fetches `/pub/player/{username}`, and on a reported 404 takes the profile of the name's only former holder in our
    * records, marked as such: nothing ties that player to whoever the caller saw under the name, so each caller decides
    * whether to take it (#634). With no former holder the original 404 propagates; a resolution that cannot tell fails
    * with its own error, so a caller never reads it as absence. Does not reconcile.
    */
  def fetchOrRecover(client: ChessComClient, username: Username): RIO[PostgresClient, ProfileRead] =
    client.getUncached[ApiPlayer](ApiPlayer.getUrl(username)).map(ProfileRead.UnderName(_)).catchSome {
      case e: ReportedNotFound =>
        resolveFromRecords(client, username, None)
          .someOrFail(e)
          .map(ProfileRead.OfFormerHolder(_))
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
      boardData <- client.get[ApiMatchBoard](boardUrl(matchId, board, isLive))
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

  /** Tier A's player, under the name our records give them now, if that name answers for them. */
  private def resolveFromRecords(
    client: ChessComClient,
    staleUsername: Username,
    playerIdHint: Option[PlayerId]
  ): RIO[PostgresClient, Option[ApiPlayer]] =
    tierADb(staleUsername, playerIdHint).flatMap(ZIO.foreach(_)(verify(client, _))).map(_.flatten)

  /** The player our records find, with the name to ask Chess.com for them under. */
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

  // ---- Tier B: a page the player appears on ----

  /** The names on a page the player appears on under their current name: both sides of a board, or those near their
    * place in a tournament.
    */
  private final case class NamePage(url: URL, names: List[Username])

  /** A page the player should be on that does not say what they are called now. */
  private final class InconclusivePageException(page: NamePage, detail: String)
      extends RuntimeException(s"${page.url.encode} cannot tell a new name: $detail")

  /** `None` if no page is on record for the player, or those on record are reported not found. */
  private def tierBPage(
    client: ChessComClient,
    playerId: PlayerId,
    staleUsername: Username
  ): RIO[PostgresClient, Option[ApiPlayer]] = {
    val board = PlayerMatchRef.findOrInfer(playerId).flatMap(ZIO.foreach(_)(readBoard(client, _))).map(_.flatten)
    val tournament =
      PlayerTournamentRef.selectId(playerId).flatMap(ZIO.foreach(_)(readTournament(client, _))).map(_.flatten)
    for {
      pageOption   <- ZIO.collectFirst(List(board, tournament))(identity)
      playerOption <- ZIO.foreach(pageOption)(playerOn(client, _, playerId, staleUsername))
    } yield playerOption
  }

  private def readBoard(client: ChessComClient, ref: PlayerMatchRef): Task[Option[NamePage]] = {
    val url = boardUrl(ref.matchId, ref.boardIdx, ref.isLive)
    client.getOptional[ApiMatchBoard](url).map(_.map(board => NamePage(url, board.usernames)))
  }

  private def readTournament(client: ChessComClient, ref: PlayerTournamentRef): Task[Option[NamePage]] = {
    val url = ApiTournamentRound.firstRoundUrl(ref.tournamentSlug)
    client.getOptional[ApiTournamentRound](url).map {
      _.map(round => NamePage(url, round.usernamesNear(ref.playerIdx)))
    }
  }

  /** Whichever of the page's names answers for the player. Our records put them on the page, so if none does, it cannot
    * tell what they are called now, and the search fails rather than answer "no rename". The reason it gives is a request
    * that failed, if any did, before a name nobody holds.
    */
  private def playerOn(
    client: ChessComClient,
    page: NamePage,
    playerId: PlayerId,
    staleUsername: Username
  ): Task[ApiPlayer] = {
    def inconclusive(detail: String) = new InconclusivePageException(page, detail)

    def profileOf(name: Username): Task[Option[ApiPlayer]] =
      client.getUncachedOptional[ApiPlayer](ApiPlayer.getUrl(name))

    def search(names: List[Username], reasonOption: Option[String]): Task[ApiPlayer] =
      names match {
        case Nil =>
          val reason = reasonOption.fold("")(text => s" ($text)")
          ZIO.fail(inconclusive(s"none of the names checked answers for them$reason"))
        case name :: rest =>
          profileOf(name).foldZIO(
            error => search(rest, Some(error.safeMessage)),
            {
              case Some(apiPlayer) =>
                if (apiPlayer.playerId == playerId) { ZIO.succeed(apiPlayer) }
                else { search(rest, reasonOption) }
              case None => search(rest, reasonOption.orElse(Some(s"nobody holds the name $name, which it shows")))
            }
          )
      }

    def searchOthers(reasonOption: Option[String]) = search(page.names.filterNot(_ == staleUsername), reasonOption)

    if (page.names.contains(staleUsername)) {
      // That entry is theirs, so none of the others is, unless someone else holds the name now.
      profileOf(staleUsername).foldZIO(
        error => searchOthers(Some(error.safeMessage)),
        holderOption =>
          if (holderOption.exists(_.playerId != playerId)) { searchOthers(None) }
          else { ZIO.fail(inconclusive(s"it still shows the name we hold, $staleUsername")) }
      )
    } else { searchOthers(None) }
  }

  private def boardUrl(matchId: ClubMatchId, board: Short, isLive: Boolean): URL =
    if (isLive) { ApiMatchBoard.liveUrl(matchId, board.toInt) }
    else { ApiMatchBoard.dailyUrl(matchId, board.toInt) }

  // ---- The board endpoint without a player id ----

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

  /** Verification fetch. Confirms the candidate's name resolves on Chess.com to the candidate's player: with no hint,
    * a name our records gave a stale name's former holder may since have passed to another account (#629).
    * Returns `None` on a reported 404 (resolver guessed wrong) or on playerId mismatch. Any other failure, a 404 with
    * an internal-error body included, says nothing about the guess, so it fails (#593).
    */
  private def verify(
    client: ChessComClient,
    candidate: Candidate
  ): RIO[Any, Option[ApiPlayer]] =
    client.getUncachedOptional[ApiPlayer](ApiPlayer.getUrl(candidate.username)).map(
      _.filter(_.playerId == candidate.playerId)
    )
}

/** A profile read for a name, and how the name led to it. */
enum ProfileRead {
  def apiPlayer: ApiPlayer

  /** The name answered with this profile, which may give another name. */
  case UnderName(apiPlayer: ApiPlayer)

  /** The name was reported missing, and this is the profile of its only former holder in our records. */
  case OfFormerHolder(apiPlayer: ApiPlayer)
}

/** Adds a `withPlayerRenameRecovery` combinator that wraps any 404-prone effect with the resolver and a caller-
  * supplied retry. The caller passes the URL's username and the player's id; on a 404 we attempt the
  * full Tier-A → Tier-B → verification → reconcile flow and re-execute `retryWith(freshUsername)` on success. Any
  * other failure, or a resolver miss, propagates the original error; a resolution that cannot tell fails with its own,
  * and the 404 is logged, as the name may be theirs still and the 404 the real trouble.
  *
  * Wrap several requests under one name together, not each on its own, so that a rename costs one search (#680).
  */
extension [R, A](self: ZIO[R, Throwable, A])
  def withPlayerRenameRecovery(
    client: ChessComClient,
    stale: Username,
    playerIdHint: PlayerId
  )(retryWith: Username => ZIO[R, Throwable, A]): ZIO[R & PostgresClient, Throwable, A] =
    self.catchSome { case e: ReportedNotFound =>
      val searched = UsernameRenameResolver.resolveAndReconcile(client, stale, playerIdHint)
        .tapError(_ => ZIO.logInfo(s"  $stale: ${e.safeMessage}, and the search for a new name could not tell"))
      searched.flatMap {
        case Some(apiPlayer) =>
          val fresh = apiPlayer.username
          ZIO.logInfo(s"  Rename recovered: $stale → $fresh; retrying") *> retryWith(fresh)
        case None => ZIO.fail(e)
      }
    }
