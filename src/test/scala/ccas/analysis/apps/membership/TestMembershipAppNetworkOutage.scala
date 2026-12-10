package ccas.analysis.apps.membership

import zio.{Scope, ZLayer}
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault}

import TestMembershipAppSupport.*

import ccas.analysis.apps.membership.MembershipChange.{MemberState, StoredRoster}
import ccas.analysis.tables.{ClubMember, Player, Tables}
import ccas.api.misc.enums.PlayerStatusCategory.Active
import ccas.api.misc.subtypes.Username
import ccas.utils.ProgressDisplay
import ccas.utils.client.TestChessComClientSupport
import ccas.utils.client.TestChessComClientSupport.isOutage
import ccas.utils.sql.FreshSchemaLayer

/** A systemic network outage during membership classification must abort, not be swallowed into a member
  * classification. A disappeared *active* member routes through `classifyOneDisappearedActive`, whose `ApiPlayer.get`
  * is the first network call; an outage there must stop the run rather than fall through to the match-ref fallback (which
  * would misclassify the member as left / closed / unresolvable on incomplete data). Issue #119.
  */
object TestMembershipAppNetworkOutage extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = suite("TestMembershipAppNetworkOutage")(
    testClassifyDisappearedOutageStopsTheRun,
    testANewNamesOutageStopsTheRun
  ).provideShared(
    FreshSchemaLayer(schema = "test_membership_app_network_outage", onInit = Tables.ensureTables),
    ZLayer.succeed(ProgressDisplay.make(enabled = false)),
    Scope.default
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock

  private def testClassifyDisappearedOutageStopsTheRun =
    test("outage during classifyDisappeared stops the run instead of misclassifying the member") {
      val player = Player(pid0, Times.t0, Username("alice"), Active, None, Times.t0)
      val mem    = ClubMember.joined(clubId = clubId, playerId = pid0, since = Times.t0)
      val storedRoster = StoredRoster(
        membersByPlayerId = Map(pid0 -> MemberState(player, mem)),
        membersByUsername = Map(Username("alice") -> MemberState(player, mem)),
        unlistedByPlayerId = Map.empty,
        lastObservedAt = None,
        slugs = Set.empty,
        knownPlayersByUsername = Map.empty
      )
      for {
        client <- TestChessComClientSupport.networkDownClient
        exit <- MembershipClassify.classifyDisappeared(
          client,
          storedRoster,
          resolvedIds = Set.empty,
          held = Set.empty,
          rosterRead = true,
          apiMap = Map.empty,
          Times.t2
        ).exit
      } yield assertTrue(isOutage(exit))
    }

  // A failed read of a new name leaves it unread, so this guards the outage from reading as one (ADR 0036).
  private def testANewNamesOutageStopsTheRun =
    test("an outage while reading a new name on the roster stops the run") {
      for {
        client <- TestChessComClientSupport.networkDownClient
        exit <- MembershipClassify
          .classifyApiMembers(
            client,
            clubId,
            Map(Username("newbie") -> Times.t1.getEpochSecond),
            emptyStoredRoster,
            Times.t2,
            trustUsernames = true
          )
          .exit
      } yield assertTrue(isOutage(exit))
    }
}
