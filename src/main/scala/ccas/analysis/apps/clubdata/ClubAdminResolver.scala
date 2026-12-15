package ccas.analysis.apps.clubdata

import zio.{RIO, ZIO}

import ccas.analysis.apps.{PlayerUpdater, ProfileRead, UsernameRenameResolver}
import ccas.analysis.tables.{ClubAdmin, PlayerName}
import ccas.api.misc.subtypes.{ClubId, PlayerId, Username}
import ccas.api.player.ApiPlayer
import ccas.utils.client.{ChessComClient, ReportedNotFound}
import ccas.utils.errors.safeMessage
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.withTransaction

object ClubAdminResolver {

  /** A club's admins as `club_admin` holds them afterwards, and the names on its list whose look-up failed for a reason
    * other than absence. `formerHolders` are the players a listed name reported missing was traced to, as its only
    * former holder in our records, and not put on record: a guess (#634), which a caller may count but not store.
    */
  final case class AdminResolution(onRecord: Set[PlayerId], unresolved: Set[Username], formerHolders: Set[PlayerId]) {
    def complete: Boolean = unresolved.isEmpty
  }

  object AdminResolution {
    val empty: AdminResolution = AdminResolution(Set.empty, Set.empty, Set.empty)
  }

  private enum Lookup {
    case Found(playerId: PlayerId)
    case Gone
    case OfFormerHolder(playerId: PlayerId)
    case Failed(username: Username)
  }

  /** Resolves a club's admin usernames to player ids and stores them. A name no player holds now takes its profile from
    * `profileOption`, read by the caller moments before, or else fetches it, with rename recovery on a reported 404
    * that finds only an admin already on record (#634); the player is reconciled via [[PlayerUpdater.reconcile]], and a
    * reported 404 with no rename taken means the admin is gone, the only former holder found reported. A fully resolved
    * list replaces the club's admins when it differs from `existingAdminIds`. While a look-up fails any other way, the
    * admins that resolved are added, and a stored admin missing from the list is removed only once their profile shows
    * they hold another name and they never held an unresolved one, which may be theirs (#583, #593). A network outage
    * fails the call.
    */
  def resolveAndPersistAdmins(
    client: ChessComClient,
    clubId: ClubId,
    adminUsernames: Set[Username],
    existingAdminIds: Set[PlayerId],
    profileOption: Option[ApiPlayer]
  ): RIO[PostgresClient, AdminResolution] =
    if (adminUsernames.isEmpty) {
      ZIO.whenDiscard(existingAdminIds.nonEmpty)(ClubAdmin.deleteByClub(clubId))
        .as(AdminResolution.empty)
    } else {
      for {
        knownByUsername <- PlayerName.selectCurrentHolders(adminUsernames)
        lookups <- ZIO.foreach((adminUsernames -- knownByUsername.keySet).toList) { username =>
          lookUpAdmin(client, username, existingAdminIds, profileOption.filter(_.username == username))
        }
        resolved      = knownByUsername.values.toSet ++ lookups.collect { case Lookup.Found(playerId) => playerId }
        unresolved    = lookups.collect { case Lookup.Failed(username) => username }.toSet
        formerHolders = lookups.collect { case Lookup.OfFormerHolder(playerId) => playerId }.toSet
        onRecord <-
          if (unresolved.isEmpty) {
            ZIO.whenDiscard(resolved != existingAdminIds)(ClubAdmin.replaceForClub(clubId, resolved)).as(resolved)
          } else { persistIncomplete(client, clubId, resolved, unresolved, existingAdminIds) }
      } yield AdminResolution(onRecord, unresolved, formerHolders)
    }

  private def persistIncomplete(
    client: ChessComClient,
    clubId: ClubId,
    resolved: Set[PlayerId],
    unresolved: Set[Username],
    existingAdminIds: Set[PlayerId]
  ): RIO[PostgresClient, Set[PlayerId]] =
    for {
      // One who held an unresolved name may still be listed under it, however their current name answers.
      formerHolders <- ZIO.foreach(unresolved.toList)(PlayerName.selectHolders).map(_.flatten.toSet)
      missingNames  <- PlayerName.selectCurrentNames(existingAdminIds -- resolved -- formerHolders)
      departed <- ZIO.filter(missingNames.toSet)((playerId, username) => holdsAnotherName(client, playerId, username))
      departedIds = departed.map(_._1)
      _ <- withTransaction {
        ClubAdmin.addForClub(clubId, resolved -- existingAdminIds) *> ClubAdmin.deleteForClub(clubId, departedIds)
      }
    } yield (existingAdminIds -- departedIds) ++ resolved

  /** Whether a stored admin missing from the list still answers as themselves under `username`, the name they hold,
    * which the list lacks, so none of its unresolved names is theirs. An admin holding no name is never asked, and
    * anything short of that answer keeps them, an outage aside.
    */
  private def holdsAnotherName(client: ChessComClient, playerId: PlayerId, username: Username): RIO[Any, Boolean] =
    client.getUncachedOptional[ApiPlayer](ApiPlayer.getUrl(username)).map(_.exists(_.playerId == playerId)).catchAll {
      error =>
        ZIO.logInfo(s"[ClubAdminResolver] Could not confirm admin '$username' left: ${error.safeMessage}").as(false)
    }

  /** Looks up an admin whose name no player holds now, and reconciles the player found. Anything that goes wrong short
    * of an outage, the reconcile included, leaves the name unresolved.
    */
  private def lookUpAdmin(
    client: ChessComClient,
    username: Username,
    existingAdminIds: Set[PlayerId],
    knownOption: Option[ApiPlayer]
  ): RIO[PostgresClient, Lookup] =
    knownOption.fold(findAndReconcile(client, username, existingAdminIds))(reconcile).catchAll { error =>
      ZIO.logInfo(s"[ClubAdminResolver] Could not resolve admin '$username': ${error.safeMessage}")
        .as(Lookup.Failed(username))
    }

  /** A name reported missing is taken as its only former holder's only if they are this club's admin already: a list
    * can name an admin's old name for a while after a rename, but nothing ties anyone else to it (#634). Anyone else is
    * reported, not stored.
    */
  private def findAndReconcile(
    client: ChessComClient,
    username: Username,
    existingAdminIds: Set[PlayerId]
  ): RIO[PostgresClient, Lookup] =
    for {
      // Only a reported 404 is absence: any other 404 is a failure, not an answer (ADR 0019).
      readOption <- UsernameRenameResolver.fetchOrRecover(client, username).asSome.catchSome {
        case _: ReportedNotFound => ZIO.none
      }
      lookup <- readOption match {
        case Some(read) =>
          read match {
            case ProfileRead.UnderName(apiPlayer) => reconcile(apiPlayer)
            case ProfileRead.OfFormerHolder(apiPlayer) =>
              if (existingAdminIds.contains(apiPlayer.playerId)) { reconcile(apiPlayer) }
              else {
                ZIO.logInfo(
                  s"[ClubAdminResolver] Admin '$username' 404s: its only former holder in our records, now " +
                    s"'${apiPlayer.username}', is not on record as this club's admin, so is not stored"
                ).as(Lookup.OfFormerHolder(apiPlayer.playerId))
              }
          }
        case None =>
          ZIO.logInfo(s"[ClubAdminResolver] Admin '$username' is gone (404, no rename found)").as(Lookup.Gone)
      }
    } yield lookup

  private def reconcile(apiPlayer: ApiPlayer): RIO[PostgresClient, Lookup] =
    withTransaction(PlayerUpdater.reconcile(apiPlayer)).as(Lookup.Found(apiPlayer.playerId))
}
