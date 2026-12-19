package ccas.analysis.apps.membership

import java.time.Instant

import zio.Chunk

import ccas.analysis.tables.{ClubMember, MembershipStanding, Player, PlayerName, PlayerSnapshot}
import ccas.api.misc.enums.PlayerStatusCategory
import ccas.api.misc.subtypes.{ClubId, ClubSlug, PlayerId, Username}

object MembershipChange {
  final case class MemberChangeSummary(playerId: PlayerId, username: Username, changes: Chunk[MemberChange])

  object MemberChangeSummary {
    def apply(playerId: PlayerId, username: Username, changes: Chunk[MemberChange]) =
      new MemberChangeSummary(playerId, username, changes.sortBy(_.timestamp))
  }

  final case class MemberState(player: Player, member: ClubMember)

  private[membership] def later(a: Instant, b: Instant): Instant   = if (a.isAfter(b)) a else b
  private[membership] def earlier(a: Instant, b: Instant): Instant = if (a.isBefore(b)) a else b

  /** A join is dated by its membership's start; `listedJoinOption` is the later join Chess.com lists, where a roster
    * listed the player before it (ADR 0038).
    */
  enum MemberChange(val timestamp: Instant) {
    case NewMember(ts: Instant, listedJoinOption: Option[Instant])                              extends MemberChange(ts)
    case JoinedClub(ts: Instant, listedJoinOption: Option[Instant])                             extends MemberChange(ts)
    case Rejoined(ts: Instant, previous: PreviousMembership, listedJoinOption: Option[Instant]) extends MemberChange(ts)
    case Reopened(ts: Instant, was: MembershipStanding.OffRoster)                               extends MemberChange(ts)
    case LeftClub(ts: Instant)                                                                  extends MemberChange(ts)
    case AccountClosed(ts: Instant, newStatus: PlayerStatusCategory)                            extends MemberChange(ts)
    case Unresolvable(ts: Instant, oldUsername: Username)                                       extends MemberChange(ts)
    case Unchecked(ts: Instant, lastSeen: Instant, reason: String)                              extends MemberChange(ts)
    case UsernameChange(ts: Instant, oldUsername: Username, newUsername: Username)              extends MemberChange(ts)
    case StatusChange(ts: Instant, oldStatus: PlayerStatusCategory, newStatus: PlayerStatusCategory)
        extends MemberChange(ts)

    /** Whether this only happened if the player's rows changed, so a refused verdict takes it back (ADR 0027). */
    def changesRows: Boolean = this match {
      case _: NewMember | _: JoinedClub | _: Rejoined | _: Reopened | _: LeftClub | _: Unresolvable => true
      case _: AccountClosed | _: Unchecked | _: UsernameChange | _: StatusChange                    => false
    }

    /** Whether this puts a player on the active roster. */
    def gains: Boolean = this match {
      case _: NewMember | _: JoinedClub | _: Rejoined | _: Reopened => true
      case StatusChange(_, _, newStatus)                            => newStatus == PlayerStatusCategory.Active
      case _: LeftClub | _: AccountClosed | _: Unresolvable | _: Unchecked | _: UsernameChange => false
    }

    /** Whether this takes a player off the active roster. */
    def loses: Boolean = this match {
      case _: LeftClub | _: AccountClosed | _: Unresolvable => true
      case StatusChange(_, oldStatus, _)                    => oldStatus == PlayerStatusCategory.Active
      case _: NewMember | _: JoinedClub | _: Rejoined | _: Reopened | _: Unchecked | _: UsernameChange => false
    }
  }

  object MemberChange {

    /** The join that began `row`, following the row `previousOption`: a rejoin if that row has ended. */
    def join(row: ClubMember, previousOption: Option[ClubMember]): MemberChange =
      previousOption.flatMap(PreviousMembership.of).fold[MemberChange](JoinedClub(row.start, row.listedJoinOption)) {
        Rejoined(row.start, _, row.listedJoinOption)
      }

    /** Each rename that one player's `names`, oldest first, show. */
    def renames(names: List[PlayerName]): List[UsernameChange] =
      names.zip(names.drop(1)).collect {
        case (previous, name) if previous.username != name.username =>
          UsernameChange(name.since, oldUsername = previous.username, newUsername = name.username)
      }
  }

  /** The membership a rejoin follows. */
  enum PreviousMembership {

    /** One a roster recorded, which ended between `lastSeen` and `until`. */
    case Recorded(lastSeen: Instant, until: Instant)

    /** One inferred from the matches the player played for the club (ADR 0023). */
    case Inferred(firstMatch: Instant, lastMatch: Instant)

    /** The last time the player is known to have been in it. */
    def lastKnownIn: Instant = this match {
      case Recorded(lastSeen, _)  => lastSeen
      case Inferred(_, lastMatch) => lastMatch
    }
  }

  object PreviousMembership {

    /** The membership `row` recorded, once it has ended. */
    def of(row: ClubMember): Option[PreviousMembership] =
      row.standing match {
        case MembershipStanding.Ended(lastSeen, until)              => Some(Recorded(lastSeen, until))
        case MembershipStanding.Open | _: MembershipStanding.Hidden => None
      }
  }

  /** A club's active members at the previous report's end and after this reconcile's save, both read from the rows
    * (ADR 0026).
    */
  final case class RosterMovement(before: Set[PlayerId], after: Set[PlayerId]) {
    def gains: Set[PlayerId]  = after -- before
    def losses: Set[PlayerId] = before -- after
    def net: Int              = after.size - before.size
  }

  object RosterMovement {

    /** Those of `memberIds` whose account was active at `at`, by the states each has been in. */
    def activeAt(memberIds: Set[PlayerId], states: List[PlayerSnapshot], at: Instant): Set[PlayerId] = {
      val activePlayers = states
        .filterNot(_.since.isAfter(at))
        .groupBy(_.playerId)
        .flatMap { case (playerId, history) =>
          history.maxByOption(_.since).filter(_.status == PlayerStatusCategory.Active).map(_ => playerId)
        }
        .toSet
      memberIds.intersect(activePlayers)
    }
  }

  /** A roster entry under a name not taken on trust, whose profile this run could not read, or could not tie to the
    * entry, so nothing is stored for it and the next run reads it again (ADR 0036). `candidateOption` is the player the
    * entry may be: the one we hold the name for, or the former holder rename recovery found (#631).
    */
  final case class UnreadEntry(
    username: Username,
    joinedAt: Instant,
    candidateOption: Option[PlayerId],
    reason: String
  )

  /** A join a player's rows cannot place, which changes none of them (ADR 0026). */
  final case class UnsettledJoin(playerId: PlayerId, username: Username, joinedAt: Instant, latest: ClubMember)

  /** A player whose rows, as this reconcile would leave them, the database would refuse (ADR 0027), and the events
    * the refusal took out of the report, so that it can still say what the run saw.
    */
  final case class RefusedMembershipVerdict(
    playerId: PlayerId,
    username: Username,
    conflict: MemberRowConflict,
    unreported: Chunk[MemberChange]
  )

  /** What we held about a club's membership before a reconcile, which the fetched roster is compared against: the
    * members its roster should list, keyed by id and by the name each holds now, every other row by player, every
    * player it has had, every slug it has held, and when its roster was last fetched.
    */
  final case class StoredRoster(
    membersByPlayerId: Map[PlayerId, MemberState],
    membersByUsername: Map[Username, MemberState],
    unlistedByPlayerId: Map[PlayerId, List[ClubMember]],
    lastObservedAt: Option[Instant],
    slugs: Set[ClubSlug],
    knownPlayersByUsername: Map[Username, Player]
  ) {

    /** All `playerId`'s rows in the club, listed or not. */
    def rowsOf(playerId: PlayerId): MemberRows =
      MemberRows(membersByPlayerId.get(playerId).map(_.member).toList ++ unlistedByPlayerId.getOrElse(playerId, Nil))

    /** `member` ended at `at`, and was last known in no later than that. An `at` before its start is kept, so the row
      * fails [[MembershipVerdictCheck]] and is reported, rather than given an end nothing observed (ADR 0027).
      */
    def close(member: ClubMember, at: Instant): ClubMember =
      member.copy(lastSeen = Some(earlier(lastKnownIn(member), at)), until = Some(at), lastListed = None)

    /** `member`'s row holding [[lastKnownIn]], left off this roster for a reason the run could not tell, if that
      * changes it: a hidden row holds the date already, in `lastSeen`, and so does a row unchecked before (ADR 0036).
      */
    def unchecked(member: ClubMember): Option[ClubMember] =
      Option.when(member.standing == MembershipStanding.Open && member.lastListed.isEmpty)(
        member.copy(lastListed = Some(lastKnownIn(member)))
      )

    /** When `member` was last known in, its account having closed after `lastOnline` with the club on its list. */
    def hiddenAt(member: ClubMember, lastOnline: Instant): Instant = later(lastKnownIn(member), lastOnline)

    /** The last time `member` is known to have been in, before this roster: the last roster that listed it, which is
      * the club's previous one unless a run could not tell why a later one left it out, or its start if it began after
      * that roster (ADRs 0021, 0036, 0038).
      */
    def lastKnownIn(member: ClubMember): Instant =
      member.lastSeen.orElse(member.lastListed)
        .getOrElse(lastObservedAt.filterNot(_.isBefore(member.start)).getOrElse(member.start))

    /** The name `state`'s player holds now. `membersByUsername` is keyed by exactly that, so a member absent from it
      * under the name its row stores holds none: the row keeps a name another player took as a display label.
      */
    def heldName(state: MemberState): Option[Username] =
      Option.when(membersByUsername.get(state.player.username).exists(_.player.playerId == state.player.playerId))(
        state.player.username
      )
  }

  final case class ReconciliationResult(
    clubId: ClubId,
    changes: Chunk[MemberChangeSummary],
    newPlayers: Chunk[Player],
    updatedPlayers: Chunk[Player],
    unsettledJoins: Chunk[UnsettledJoin],
    unread: Chunk[UnreadEntry],
    refused: Chunk[RefusedMembershipVerdict],
    settlement: ClosedAccountClubs.Settlement,
    rosterMovement: RosterMovement,
    startedAt: Instant,
    completedAt: Instant
  )
}
