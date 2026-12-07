package ccas.analysis.apps.clubdata

import zio.{RIO, ZIO}

import ccas.analysis.apps.{PlayerUpdater, UsernameRenameResolver}
import ccas.analysis.tables.{ClubAdmin, PlayerName}
import ccas.api.misc.subtypes.{ClubId, PlayerId, Username}
import ccas.utils.client.{ChessComClient, NetworkUnavailableException, ReportedNotFound}
import ccas.utils.errors.safeMessage
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.withTransaction

object ClubAdminResolver {

  /** A club's admins as `club_admin` holds them afterwards, and the names on its list whose look-up failed for a reason
    * other than absence.
    */
  final case class AdminResolution(onRecord: Set[PlayerId], unresolved: Set[Username]) {
    def complete: Boolean = unresolved.isEmpty
  }

  private enum Lookup {
    case Found(playerId: PlayerId)
    case Gone
    case Failed(username: Username)
  }

  /** Resolves a club's admin usernames to player ids and stores them. A name no player holds now is fetched, with rename
    * recovery on a reported 404, and the player reconciled via [[PlayerUpdater.reconcile]]; a reported 404 with no
    * rename found means the admin is gone. A fully resolved list replaces the club's admins when it differs from
    * `existingAdminIds`. A look-up that fails any other way adds the admins that resolved and removes none: replacing
    * would drop the unresolved admin, and storing nothing would lose those Recruitment's later candidates are checked
    * against (#583). A network outage fails the call.
    */
  def resolveAndPersistAdmins(
    client: ChessComClient,
    clubId: ClubId,
    adminUsernames: Set[Username],
    existingAdminIds: Set[PlayerId]
  ): RIO[PostgresClient, AdminResolution] =
    if (adminUsernames.isEmpty) {
      ZIO.whenDiscard(existingAdminIds.nonEmpty)(ClubAdmin.deleteByClub(clubId))
        .as(AdminResolution(Set.empty, Set.empty))
    } else {
      for {
        knownByUsername <- PlayerName.selectCurrentHolders(adminUsernames)
        lookups         <- ZIO.foreach((adminUsernames -- knownByUsername.keySet).toList)(lookUpAdmin(client, _))
        resolved   = knownByUsername.values.toSet ++ lookups.collect { case Lookup.Found(playerId) => playerId }
        unresolved = lookups.collect { case Lookup.Failed(username) => username }.toSet
        onRecord <-
          if (unresolved.isEmpty) {
            ZIO.whenDiscard(resolved != existingAdminIds)(ClubAdmin.replaceForClub(clubId, resolved)).as(resolved)
          } else {
            ClubAdmin.addForClub(clubId, resolved -- existingAdminIds).as(existingAdminIds ++ resolved)
          }
      } yield AdminResolution(onRecord, unresolved)
    }

  /** Looks up an admin whose name no player holds now, and reconciles the player found. Anything that goes wrong short
    * of an outage, the reconcile included, leaves the name unresolved.
    */
  private def lookUpAdmin(client: ChessComClient, username: Username): RIO[PostgresClient, Lookup] =
    findAndReconcile(client, username).catchAll { error =>
      NetworkUnavailableException.recoverUnless(error) {
        ZIO.logInfo(s"[ClubAdminResolver] Could not resolve admin '$username': ${error.safeMessage}")
          .as(Lookup.Failed(username))
      }
    }

  private def findAndReconcile(client: ChessComClient, username: Username): RIO[PostgresClient, Lookup] =
    for {
      // Only a reported 404 is absence: any other 404 is a failure, not an answer (ADR 0019).
      apiPlayerOption <- UsernameRenameResolver.fetchOrRecover(client, username).asSome.catchSome {
        case _: ReportedNotFound => ZIO.none
      }
      lookup <- apiPlayerOption match {
        case Some(apiPlayer) =>
          withTransaction(PlayerUpdater.reconcile(apiPlayer)).as(Lookup.Found(apiPlayer.playerId))
        case None =>
          ZIO.logInfo(s"[ClubAdminResolver] Admin '$username' is gone (404, no rename found)").as(Lookup.Gone)
      }
    } yield lookup
}
