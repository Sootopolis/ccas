package ccas.analysis.apps.clubdata

import zio.{RIO, ZIO}

import ccas.analysis.apps.{PlayerUpdater, UsernameRenameResolver}
import ccas.analysis.tables.{ClubAdmin, PlayerName}
import ccas.api.misc.subtypes.{ClubId, PlayerId, Username}
import ccas.api.player.ApiPlayer
import ccas.utils.client.{ChessComClient, HttpStatusException, NetworkUnavailableException}
import ccas.utils.errors.safeMessage
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.withTransaction

object ClubAdminResolver {

  /** Resolves admin usernames to player IDs (fetching `ApiPlayer` for any usernames no player is known to hold now,
    * archiving prior state to `player_snapshot` when an existing row by `player_id` has drifted, and inserting
    * new rows otherwise — via [[PlayerUpdater.reconcile]]), then atomically replaces the `club_admin` rows for the
    * club via [[ClubAdmin.replaceForClub]] when the resolved set differs from `existingAdminIds`. Per-username
    * resolution failures are logged and dropped from the result; a network outage fails the call and replaces nothing.
    * Returns the resolved set of admin player IDs that were persisted.
    */
  def resolveAndPersistAdmins(
    client: ChessComClient,
    clubId: ClubId,
    adminUsernames: Set[Username],
    existingAdminIds: Set[PlayerId]
  ): RIO[PostgresClient, Set[PlayerId]] =
    if (adminUsernames.isEmpty) {
      ZIO.whenDiscard(existingAdminIds.nonEmpty)(ClubAdmin.deleteByClub(clubId))
        .as(Set.empty[PlayerId])
    } else {
      for {
        knownByUsername <- PlayerName.selectCurrentHolders(adminUsernames)
        unknownUsernames = adminUsernames -- knownByUsername.keySet

        resolvedUnknowns <- ZIO.foreach(unknownUsernames.toList) { username =>
          resolveAndReconcileAdmin(client, username).catchAll { error =>
            // An outage would otherwise drop the admin, and the replace below would write the club without them.
            NetworkUnavailableException.recoverUnless(error) {
              ZIO.logInfo(s"[ClubAdminResolver] Could not resolve admin '$username': ${error.safeMessage}").as(None)
            }
          }
        }.map(_.flatten.toMap)

        allAdminIds = (knownByUsername ++ resolvedUnknowns).values.toSet
        _ <- ZIO.whenDiscard(allAdminIds != existingAdminIds)(ClubAdmin.replaceForClub(clubId, allAdminIds))
      } yield allAdminIds
    }

  /** Resolves an admin username (or its post-rename current handle) and reconciles in a single transaction. Returns
    * `Some(username -> playerId)` on success, `None` when the username 404s and no rename can be inferred. Other
    * errors propagate to the caller's per-admin catchAll, which re-raises an outage and logs the rest.
    */
  private def resolveAndReconcileAdmin(
    client: ChessComClient,
    username: Username
  ): RIO[PostgresClient, Option[(Username, PlayerId)]] =
    client.getUncached[ApiPlayer](ApiPlayer.getUrl(username)).map(Some(_)).catchSome {
      case e: HttpStatusException if e.statusCode == 404 =>
        UsernameRenameResolver.resolveAndVerify(client, staleUsername = username, playerIdHint = None).map(
          _.map(_._2)
        )
    }.flatMap {
      case Some(apiPlayer) =>
        withTransaction(PlayerUpdater.reconcile(apiPlayer))
          .as(Some(apiPlayer.username -> apiPlayer.playerId))
      case None =>
        ZIO.logInfo(s"[ClubAdminResolver] Could not resolve admin '$username' (404, no rename found)").as(None)
    }
}
