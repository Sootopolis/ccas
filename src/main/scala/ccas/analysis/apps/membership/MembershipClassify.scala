package ccas.analysis.apps.membership

import java.time.Instant

import zio.{Chunk, RIO, ZIO}

import ccas.analysis.apps.UsernameRenameResolver
import ccas.analysis.apps.membership.MembershipChange.*
import ccas.analysis.apps.membership.MembershipChange.MemberChange.*
import ccas.analysis.tables.*
import ccas.api.misc.enums.{PlayerStatusCategory, Title}
import ccas.api.misc.subtypes.{ClubId, PlayerId, Username}
import ccas.api.player.ApiPlayer
import ccas.utils.{ApiConcurrency, ProgressDisplay}
import ccas.utils.client.{ChessComClient, ReportedNotFound}
import ccas.utils.errors.safeMessage
import ccas.utils.sql.PostgresClient

private[membership] object MembershipClassify {

  // --- Phase B: Classify API members ---

  final case class PhaseBResult(
    resolvedIds: Set[PlayerId],
    changes: Chunk[MemberChangeSummary],
    newPlayers: Chunk[Player],
    updatedPlayers: Chunk[Player],
    archivedSnapshots: Chunk[PlayerSnapshot],
    newMemberships: Chunk[ClubMember],
    closedMemberships: Chunk[ClubMember],
    reopenedMemberships: Chunk[ClubMember],
    unsettledJoins: Chunk[UnsettledJoin],
    unread: Chunk[UnreadEntry]
  ) {

    /** The players a name this phase left unread may be: the one we hold it for, or the one rename recovery found. */
    def unreadCandidates: Set[PlayerId] = unread.flatMap(_.candidateOption).toSet

    /** These results, with the entries Phase C read among those left unread: a member it found listed under a name
      * this phase could not read, by the name (ADR 0036).
      */
    def withListed(listed: Map[Username, PlayerId]): PhaseBResult =
      copy(
        resolvedIds = resolvedIds ++ listed.values,
        unread = unread.filterNot(entry => listed.contains(entry.username))
      )
  }

  /** What ties a roster entry to its player, weakest first. A profile under another name ties a stale entry to them
    * only through our records' rename history, so it places only their membership's start (#631) and never outranks
    * the name we hold, listed there.
    */
  private enum RosterEntryClaim {
    case Profile, NameWeHold, ProfileUnderThisName
  }

  private case class PhaseBMemberResult(
    resolvedId: PlayerId,
    changes: Chunk[MemberChangeSummary],
    newPlayers: Chunk[Player],
    updatedPlayers: Chunk[Player],
    archivedSnapshots: Chunk[PlayerSnapshot],
    newMemberships: Chunk[ClubMember],
    closedMemberships: Chunk[ClubMember],
    reopenedMemberships: Chunk[ClubMember],
    unsettledJoins: Chunk[UnsettledJoin],
    claim: RosterEntryClaim
  )

  def classifyApiMembers(
    client: ChessComClient,
    clubId: ClubId,
    apiMap: Map[Username, Long],
    storedRoster: StoredRoster,
    now: Instant
  ): RIO[ProgressDisplay & PostgresClient, PhaseBResult] = {
    val label = (n: Int, total: Int) => s"  Classifying API members: $n/$total"
    ZIO.scoped {
      for {
        results <- ProgressDisplay.foreachParProgress(apiMap, ApiConcurrency.fiberCap(client))(label) {
          case (username, joinedEpoch) =>
            classifyOneMember(client, clubId, username, joinedEpoch, storedRoster, now)
        }
        (unread, classified) = results.partitionMap(identity)
        kept                 = oneEntryPerPlayer(classified)
      } yield PhaseBResult(
        resolvedIds = kept.map(_.resolvedId).toSet,
        changes = kept.flatMap(_.changes),
        newPlayers = kept.flatMap(_.newPlayers),
        updatedPlayers = kept.flatMap(_.updatedPlayers),
        archivedSnapshots = kept.flatMap(_.archivedSnapshots),
        newMemberships = kept.flatMap(_.newMemberships),
        closedMemberships = kept.flatMap(_.closedMemberships),
        reopenedMemberships = kept.flatMap(_.reopenedMemberships),
        unsettledJoins = kept.flatMap(_.unsettledJoins),
        unread = unread
      )
    }
  }

  /** Two entries can reach one player: one under the name we hold, at their membership's start, and a stale one whose
    * read found them through rename recovery (docs/chess-com-api.md, "Usernames change, and a freed one can be
    * taken"). The entry with the strongest claim is theirs, and any other is read again on the next reconcile. One
    * entry each also means one write of each player, which a second would leave without a current name (ADR 0027).
    */
  private def oneEntryPerPlayer(results: Chunk[PhaseBMemberResult]): Chunk[PhaseBMemberResult] = {
    val strongest = results.groupBy(_.resolvedId).map((playerId, entries) => playerId -> entries.maxBy(_.claim.ordinal))
    results.filter(result => strongest.get(result.resolvedId).exists(_ eq result))
  }

  private def classifyOneMember(
    client: ChessComClient,
    clubId: ClubId,
    username: Username,
    joinedEpoch: Long,
    storedRoster: StoredRoster,
    now: Instant
  ): RIO[PostgresClient, Either[UnreadEntry, PhaseBMemberResult]] = {
    val since = Instant.ofEpochSecond(joinedEpoch)

    // A name we hold is taken on trust only at the start of its holder's membership, which lists no one else. Any other
    // join may be whoever took the name, as may a name a former member holds, so it is read (#614, #627).
    val holderOption = storedRoster.membersByUsername.get(username)
    holderOption.map(state => state -> storedRoster.rowsOf(state.player.playerId).place(since)) match {
      case Some((state, _: JoinPlacement.SameMembership)) =>
        ZIO.right(
          classifyListedJoin(
            storedRoster,
            clubId,
            state.player.playerId,
            username,
            since = since,
            seenAt = now,
            PlayerChangeResult.Unchanged
          )
        )
      case _ => fetchAndClassifyNewMember(client, clubId, username, since, storedRoster, now)
    }
  }

  /** The row of a member the roster read at `seenAt` lists as joined at `since`, which it bounds (ADR 0038). */
  private def listedRow(
    storedRoster: StoredRoster,
    clubId: ClubId,
    playerId: PlayerId,
    since: Instant,
    seenAt: Instant
  ) =
    ClubMember.listed(clubId, playerId, since, seenAt, previousRosterOption = storedRoster.lastObservedAt)

  /** A player the roster read at `seenAt` lists as joined at `since`, which their rows place (ADR 0026). The same
    * membership reopens its row unless it is open already, a contradicted join changes no row and is reported, and any
    * other join opens a new row, which starts no later than that roster (ADR 0038).
    */
  private def classifyListedJoin(
    storedRoster: StoredRoster,
    clubId: ClubId,
    playerId: PlayerId,
    username: Username,
    since: Instant,
    seenAt: Instant,
    change: PlayerChangeResult
  ): PhaseBMemberResult = {
    def result(
      memberChanges: Chunk[MemberChange],
      newMemberships: Chunk[ClubMember],
      closedMemberships: Chunk[ClubMember],
      reopenedMemberships: Chunk[ClubMember],
      unsettledJoins: Chunk[UnsettledJoin]
    ) = {
      val changes = memberChanges ++ change.changes
      PhaseBMemberResult(
        resolvedId = playerId,
        changes = Chunk.fromIterable(Option.when(changes.nonEmpty)(MemberChangeSummary(playerId, username, changes))),
        newPlayers = Chunk.empty,
        updatedPlayers = Chunk.fromIterable(change.updated),
        archivedSnapshots = Chunk.fromIterable(change.archived),
        newMemberships = newMemberships,
        closedMemberships = closedMemberships,
        reopenedMemberships = reopenedMemberships,
        unsettledJoins = unsettledJoins,
        claim = RosterEntryClaim.NameWeHold
      )
    }
    val opened = listedRow(storedRoster, clubId, playerId, since = since, seenAt = seenAt)
    def opening(previousOption: Option[ClubMember], closedMemberships: Chunk[ClubMember]) =
      result(
        memberChanges = Chunk(MemberChange.join(opened, previousOption)),
        newMemberships = Chunk(opened),
        closedMemberships = closedMemberships,
        reopenedMemberships = Chunk.empty,
        unsettledJoins = Chunk.empty
      )
    def sameMembership(memberChanges: Chunk[MemberChange], reopened: Chunk[ClubMember]) =
      result(
        memberChanges = memberChanges,
        newMemberships = Chunk.empty,
        closedMemberships = Chunk.empty,
        reopenedMemberships = reopened,
        unsettledJoins = Chunk.empty
      )
    storedRoster.rowsOf(playerId).place(since) match {
      case JoinPlacement.First                 => opening(None, Chunk.empty)
      case JoinPlacement.FollowsLatest(latest) => opening(Some(latest), Chunk.empty)
      case JoinPlacement.EndsLatest(latest)    =>
        // At the new membership's start, not the listed join, which can lie after this roster (ADR 0038).
        val closed = storedRoster.close(member = latest, at = opened.start)
        opening(Some(closed), Chunk(closed))
      case JoinPlacement.Contradicted(latest) =>
        result(
          memberChanges = Chunk.empty,
          newMemberships = Chunk.empty,
          closedMemberships = Chunk.empty,
          reopenedMemberships = Chunk.empty,
          unsettledJoins = Chunk(UnsettledJoin(playerId, username, since, latest))
        )
      case JoinPlacement.SameMembership(latest) =>
        latest.standing match {
          case MembershipStanding.Open => sameMembership(Chunk.empty, Chunk.empty)
          case was: MembershipStanding.OffRoster =>
            sameMembership(Chunk(Reopened(latest.start, was)), Chunk(latest.copy(lastSeen = None, until = None)))
        }
    }
  }

  /** A roster name not taken on trust, read to find who it is. Only an answer places the entry: if the read or its
    * rename recovery fails, a reported 404 with no rename found included, it is left unread, and the next run reads it
    * again (ADR 0036). So is a profile rename recovery found that the entry may not be (#631). An outage is a defect,
    * so it stops the run, as does a database error after the read; one during rename recovery leaves the entry unread,
    * as it leaves a member unchecked.
    */
  private def fetchAndClassifyNewMember(
    client: ChessComClient,
    clubId: ClubId,
    username: Username,
    since: Instant,
    storedRoster: StoredRoster,
    now: Instant
  ): RIO[PostgresClient, Either[UnreadEntry, PhaseBMemberResult]] =
    UsernameRenameResolver.fetchOrRecover(client, username).foldZIO(
      error => ZIO.left(unreadEntry(storedRoster, username, since, error)),
      read => classifyNewMemberProfile(clubId, username, since, storedRoster, now, read.apiPlayer)
    )

  private def unreadEntry(storedRoster: StoredRoster, username: Username, since: Instant, error: Throwable) = {
    val reason = error match {
      case _: ReportedNotFound => "Chess.com reports no account under this name, and no rename was found"
      case _                   => error.safeMessage
    }
    UnreadEntry(username, since, storedRoster.knownPlayersByUsername.get(username).map(_.playerId), reason)
  }

  /** The entry listing `username` since `since`, whose profile `apiPlayer` is. Rename recovery can give that profile
    * under another name, the one the player holds now, so the player's changes take its name, never the entry's. Such
    * a profile ties the entry to the player only through our records, which cannot tell them from whoever took the
    * name since, so it places only their membership's start, the one join nobody else can be listed at (#631).
    */
  private def classifyNewMemberProfile(
    clubId: ClubId,
    username: Username,
    since: Instant,
    storedRoster: StoredRoster,
    now: Instant,
    apiPlayer: ApiPlayer
  ): RIO[PostgresClient, Either[UnreadEntry, PhaseBMemberResult]] = {
    val playerId = apiPlayer.playerId
    val name     = apiPlayer.username
    val claim    = if (name == username) RosterEntryClaim.ProfileUnderThisName else RosterEntryClaim.Profile

    if (
      claim == RosterEntryClaim.Profile &&
      !storedRoster.rowsOf(playerId).place(since).isInstanceOf[JoinPlacement.SameMembership]
    ) {
      val reason = s"Chess.com reports no account under this name; the only player we know held it, now $name, " +
        "has no latest membership here that began then"
      ZIO.left(UnreadEntry(username, since, Some(playerId), reason))
    } else { classifyProfile(clubId, since, storedRoster, now, apiPlayer, claim).map(Right(_)) }
  }

  /** The entry listing `apiPlayer` since `since`, tied to them by `claim`. */
  private def classifyProfile(
    clubId: ClubId,
    since: Instant,
    storedRoster: StoredRoster,
    now: Instant,
    apiPlayer: ApiPlayer,
    claim: RosterEntryClaim
  ): RIO[PostgresClient, PhaseBMemberResult] = {
    val playerId       = apiPlayer.playerId
    val name           = apiPlayer.username
    val statusCategory = apiPlayer.status.category

    storedRoster.membersByPlayerId.get(playerId) match {
      case Some(state) =>
        val change =
          playerChanges(state.player, storedRoster.heldName(state), name, statusCategory, apiPlayer.title, now)
        val classified = classifyListedJoin(storedRoster, clubId, playerId, name, since, seenAt = now, change)
        ZIO.succeed(classified.copy(claim = claim))

      case None =>
        // Check if player exists in DB at all
        (Player.selectId(playerId) <*> PlayerName.selectCurrentName(playerId)).map {
          case (Some(existing), heldNameOption) =>
            val change = playerChanges(existing, heldNameOption, name, statusCategory, apiPlayer.title, now)
            classifyListedJoin(storedRoster, clubId, playerId, name, since, seenAt = now, change).copy(claim = claim)

          case (None, _) =>
            // Brand new player — create with all fields, no snapshot
            val player  = Player(playerId, apiPlayer.joinedAt, name, statusCategory, apiPlayer.title, now)
            val member  = listedRow(storedRoster, clubId, playerId, since = since, seenAt = now)
            val summary = MemberChangeSummary(playerId, name, Chunk(NewMember(member.start, member.listedJoinOption)))
            PhaseBMemberResult(
              resolvedId = playerId,
              changes = Chunk(summary),
              newPlayers = Chunk(player),
              updatedPlayers = Chunk.empty,
              archivedSnapshots = Chunk.empty,
              newMemberships = Chunk(member),
              closedMemberships = Chunk.empty,
              reopenedMemberships = Chunk.empty,
              unsettledJoins = Chunk.empty,
              claim = claim
            )
        }
    }
  }

  // --- What other reconciles recorded ---

  /** Those a roster movement moved with no event of this run's behind them: a reconcile another job ran, or a status
    * refresh, recorded those moves (#440).
    */
  final case class UnnamedMoves(gains: Set[PlayerId], losses: Set[PlayerId]) {
    def playerIds: Set[PlayerId] = gains ++ losses
  }

  /** Who `movement` moved that this run's `changes` and club lists don't name. A rename, say, doesn't name a move. */
  def unnamedMoves(
    movement: RosterMovement,
    changes: Chunk[MemberChangeSummary],
    settlement: ClosedAccountClubs.Settlement
  ): UnnamedMoves = {
    def naming(event: MemberChange => Boolean) = changes.filter(_.changes.exists(event)).map(_.playerId).toSet
    val closedByLists = (settlement.hidden.map(_.row.playerId) ++ settlement.opened.map(_.row.playerId)).toSet
    UnnamedMoves(
      gains = movement.gains -- naming(_.gains),
      losses = movement.losses -- naming(_.loses) -- closedByLists
    )
  }

  /** What each of `moves` was, from `states` and `names`, the movers' histories, and `storedRoster`, the rows as other
    * reconciles left them: this run changed none of a mover's rows, or an event would name them.
    */
  def nameMoves(
    moves: UnnamedMoves,
    storedRoster: StoredRoster,
    states: List[PlayerSnapshot],
    names: List[PlayerName],
    previousReportAtOption: Option[Instant]
  ): Chunk[MemberChangeSummary] = {
    val statesByPlayer               = states.groupBy(_.playerId)
    val namesByPlayer                = names.groupBy(_.playerId)
    def statesOf(playerId: PlayerId) = statesByPlayer.getOrElse(playerId, Nil).sortBy(_.since)
    def namesOf(playerId: PlayerId)  = namesByPlayer.getOrElse(playerId, Nil).sortBy(_.since)
    def summaryOf(playerId: PlayerId)(change: MemberChange) =
      MemberChangeSummary(playerId, MembershipReport.latestName(namesOf(playerId)), Chunk(change))
    val gained = moves.gains.toList.flatMap { playerId =>
      gainOf(storedRoster.rowsOf(playerId), statesOf(playerId), previousReportAtOption).map(summaryOf(playerId))
    }
    val lost = moves.losses.toList.flatMap { playerId =>
      lossOf(storedRoster.rowsOf(playerId), statesOf(playerId), namesOf(playerId)).map(summaryOf(playerId))
    }
    Chunk.from(gained ++ lost)
  }

  /** A row already there at the last report, whose account was closed then and is active since, reopened. Any other
    * gain is a join.
    */
  private def gainOf(
    rows: MemberRows,
    playerStates: List[PlayerSnapshot],
    previousReportAtOption: Option[Instant]
  ): Option[MemberChange] =
    rows.latestOption.map { latest =>
      val reopeningOption = previousReportAtOption.filterNot(latest.start.isAfter).flatMap { at =>
        val (byThen, sinceThen) = playerStates.partition(!_.since.isAfter(at))
        for {
          closed <- byThen.lastOption.filter(_.status != PlayerStatusCategory.Active)
          active <- sinceThen.find(_.status == PlayerStatusCategory.Active)
        } yield StatusChange(active.since, closed.status, active.status)
      }
      reopeningOption.getOrElse(MemberChange.join(latest, rows.latestBefore(latest.since)))
    }

  /** How the latest row went off the roster. Still open, another job has seen the account close before any roster did:
    * the next run names the closure from its row as well.
    */
  private def lossOf(
    rows: MemberRows,
    playerStates: List[PlayerSnapshot],
    playerNames: List[PlayerName]
  ): Option[MemberChange] =
    rows.latestOption.flatMap(MembershipReport.offRosterChange(_, playerStates, playerNames)).orElse {
      playerStates.reverse.takeWhile(_.status != PlayerStatusCategory.Active).lastOption.map { state =>
        StatusChange(state.since, PlayerStatusCategory.Active, state.status)
      }
    }

  /** The renames `names` show after `since`, where the previous report read them, up to `until`, less those of
    * `thisRun`: this run's save is among `names`, and another job may have saved the same rename first (#573).
    */
  def unnamedRenames(
    names: List[PlayerName],
    since: Instant,
    until: Instant,
    thisRun: Chunk[MemberChangeSummary]
  ): Chunk[MemberChangeSummary] = {
    val namedByThisRun = thisRun.flatMap { summary =>
      summary.changes.collect { case rename: UsernameChange => (summary.playerId, rename.newUsername) }
    }.toSet
    val summaries = names.groupBy(_.playerId).toList.map { (playerId, unordered) =>
      val playerNames = unordered.sortBy(_.since)
      val recorded = MemberChange
        .renames(playerNames)
        .filter(rename => rename.timestamp.isAfter(since) && !rename.timestamp.isAfter(until))
      // This run's is the latest to the name it gives: an earlier one to that name was undone in between.
      val ownIndex = recorded.lastIndexWhere(rename => namedByThisRun.contains((playerId, rename.newUsername)))
      val unnamed  = recorded.zipWithIndex.collect { case (rename, index) if index != ownIndex => rename }
      MemberChangeSummary(playerId, MembershipReport.latestName(playerNames), Chunk.from(unnamed))
    }
    Chunk.from(summaries.filter(_.changes.nonEmpty))
  }

  // --- Phase C: Classify disappeared members ---

  final case class PhaseCResult(
    changes: Chunk[MemberChangeSummary],
    updatedPlayers: Chunk[Player],
    archivedSnapshots: Chunk[PlayerSnapshot],
    closedMemberships: Chunk[ClubMember],
    hiddenMemberships: Chunk[ClubMember],
    uncheckedMemberships: Chunk[ClubMember],
    listed: Map[Username, PlayerId]
  )

  /** The member's row as this roster leaves it, if it changed: ended, hidden by a closed account, or holding when it
    * was last listed. `listedOption` is the new name the roster lists the member under after all, with their id.
    */
  private case class PhaseCMemberResult(
    changes: Chunk[MemberChangeSummary],
    updatedPlayers: Chunk[Player],
    archivedSnapshots: Chunk[PlayerSnapshot],
    rowOption: Option[ClubMember],
    listedOption: Option[(Username, PlayerId)]
  )

  def classifyDisappeared(
    client: ChessComClient,
    storedRoster: StoredRoster,
    phaseB: PhaseBResult,
    apiMap: Map[Username, Long],
    now: Instant
  ): RIO[ProgressDisplay & PostgresClient, PhaseCResult] = {
    val disappeared =
      storedRoster.membersByPlayerId.values.filterNot(s => phaseB.resolvedIds.contains(s.player.playerId))
    // Phase B could not tell whether a name that may be theirs is, so a read here could not tell them from whoever
    // took it.
    val listedUnread = phaseB.unreadCandidates
    val rosterRead   = phaseB.unread.isEmpty
    val label        = (n: Int, total: Int) => s"  Classifying disappeared members: $n/$total"
    ZIO.scoped {
      for {
        results <- ProgressDisplay.foreachParProgress(disappeared, ApiConcurrency.fiberCap(client))(label) { state =>
          if (listedUnread.contains(state.player.playerId)) {
            ZIO.succeed(uncheckedMember(storedRoster, state, now, NameWeHoldUnread))
          } else { classifyOneDisappeared(client, storedRoster, state, rosterRead, apiMap, now) }
        }
        rows = results.flatMap(_.rowOption)
      } yield PhaseCResult(
        changes = results.flatMap(_.changes),
        updatedPlayers = results.flatMap(_.updatedPlayers),
        archivedSnapshots = results.flatMap(_.archivedSnapshots),
        closedMemberships = rows.filter(_.until.nonEmpty),
        hiddenMemberships = rows.filter(_.hiddenAt.nonEmpty),
        uncheckedMemberships = rows.filter(_.lastListed.nonEmpty),
        listed = results.flatMap(_.listedOption).toMap
      )
    }
  }

  /** Only a reported 404, or the name answering for another player, asks for a rename. Any other failure says nothing
    * about the member, so they stay one until a run can tell (ADR 0036). An outage is a defect, so it stops the run.
    */
  private def classifyOneDisappeared(
    client: ChessComClient,
    storedRoster: StoredRoster,
    state: MemberState,
    rosterRead: Boolean,
    apiMap: Map[Username, Long],
    now: Instant
  ): RIO[PostgresClient, PhaseCMemberResult] =
    client.getUncachedOptional[ApiPlayer](ApiPlayer.getUrl(state.player.username)).foldZIO(
      error => ZIO.succeed(uncheckedMember(storedRoster, state, now, error.safeMessage)),
      {
        case Some(apiPlayer) if apiPlayer.playerId == state.player.playerId =>
          profileUnderHeldName(client, storedRoster, state, apiPlayer, now)
        case _ => matchRefFallback(client, storedRoster, state, rosterRead, apiMap, now)
      }
    )

  /** A member the roster dropped whose profile still answers to the name we hold: gone if active, else closed. */
  private def profileUnderHeldName(
    client: ChessComClient,
    storedRoster: StoredRoster,
    state: MemberState,
    apiPlayer: ApiPlayer,
    now: Instant
  ): RIO[PostgresClient, PhaseCMemberResult] = {
    val statusCategory = apiPlayer.status.category
    val change = playerChanges(
      player = state.player,
      heldNameOption = storedRoster.heldName(state),
      username = apiPlayer.username,
      statusCategory = statusCategory,
      title = apiPlayer.title,
      now = now
    )

    if (statusCategory == PlayerStatusCategory.Active) {
      val allChanges = change.changes :+ LeftClub(now)
      ZIO.succeed(
        PhaseCMemberResult(
          changes = Chunk(MemberChangeSummary(state.player.playerId, apiPlayer.username, allChanges)),
          updatedPlayers = Chunk.fromIterable(change.updated),
          archivedSnapshots = Chunk.fromIterable(change.archived),
          rowOption = Some(storedRoster.close(member = state.member, at = now)),
          listedOption = None
        )
      )
    } else {
      closedAccount(
        client,
        storedRoster = storedRoster,
        state = state,
        profile = apiPlayer,
        otherChanges = change.changes.filterNot(_.isInstanceOf[StatusChange]),
        updatedPlayers = Chunk.fromIterable(change.updated),
        archivedSnapshots = Chunk.fromIterable(change.archived),
        now = now
      )
    }
  }

  /** A member the roster dropped where this run could not tell why, for `reason`: still a member, with the row holding
    * when they were last listed, so the run that can tell dates their leave from then (ADR 0036).
    */
  private def uncheckedMember(
    storedRoster: StoredRoster,
    state: MemberState,
    now: Instant,
    reason: String
  ): PhaseCMemberResult = {
    val unchecked = Unchecked(now, lastSeen = storedRoster.lastKnownIn(state.member), reason = reason)
    PhaseCMemberResult(
      changes = Chunk(MemberChangeSummary(state.player.playerId, state.player.username, Chunk(unchecked))),
      updatedPlayers = Chunk.empty,
      archivedSnapshots = Chunk.empty,
      rowOption = storedRoster.unchecked(state.member),
      listedOption = None
    )
  }

  /** A member the roster dropped because their account closed, with `otherChanges` besides. That ends the membership
    * only if the account's club list, kept as at closure, leaves the club out; without a list to say so, the membership
    * stands, hidden (ADR 0022).
    */
  private def closedAccount(
    client: ChessComClient,
    storedRoster: StoredRoster,
    state: MemberState,
    profile: ApiPlayer,
    otherChanges: Chunk[MemberChange],
    updatedPlayers: Chunk[Player],
    archivedSnapshots: Chunk[PlayerSnapshot],
    now: Instant
  ): RIO[PostgresClient, PhaseCMemberResult] =
    ClosedAccountClubs.fetchFor(client, profile).map { listOption =>
      val statusCategory = profile.status.category
      // The reconcile has just confirmed the club's slug, which is the one a list fetched now gives it.
      val leftFirst = listOption.exists { list =>
        list.lastOnlineOption.nonEmpty && !list.clubs.keySet.exists(storedRoster.slugs.contains)
      }
      val (changes, row) =
        if (leftFirst) {
          val leaving = otherChanges ++ statusChange(state.player, statusCategory, now) :+ LeftClub(now)
          (leaving, storedRoster.close(member = state.member, at = now))
        } else {
          // AccountClosed conveys the status change, so a StatusChange would repeat it.
          val lastSeen = storedRoster.hiddenAt(member = state.member, lastOnline = profile.lastOnlineAt)
          (otherChanges :+ AccountClosed(lastSeen, statusCategory), state.member.hidden(lastSeen))
        }
      PhaseCMemberResult(
        changes = Chunk(MemberChangeSummary(state.player.playerId, profile.username, changes)),
        updatedPlayers = updatedPlayers,
        archivedSnapshots = archivedSnapshots,
        rowOption = Some(row),
        listedOption = None
      )
    }

  private case class PlayerChangeResult(
    updated: Option[Player],
    archived: Option[PlayerSnapshot],
    changes: Chunk[MemberChange]
  )
  private object PlayerChangeResult {
    val Unchanged: PlayerChangeResult = PlayerChangeResult(updated = None, archived = None, changes = Chunk.empty)
  }

  /** Compares new API data against the existing player state and the name it holds now. If anything changed, returns
    * the updated Player, an archive snapshot of the old state, and the changes.
    */
  private def playerChanges(
    player: Player,
    heldNameOption: Option[Username],
    username: Username,
    statusCategory: PlayerStatusCategory,
    title: Option[Title],
    now: Instant
  ): PlayerChangeResult =
    if (!player.stateMatches(heldNameOption, username, statusCategory, title)) {
      val archive = player.toSnapshot
      val updated = player.copy(username = username, status = statusCategory, title = title, since = now)
      val changes = Chunk.newBuilder[MemberChange]
      changes ++= statusChange(player, statusCategory, now)
      if (player.username != username) {
        changes += UsernameChange(now, oldUsername = player.username, newUsername = username)
      }
      PlayerChangeResult(Some(updated), Some(archive), changes.result())
    } else { PlayerChangeResult.Unchanged }

  private def statusChange(player: Player, statusCategory: PlayerStatusCategory, now: Instant): Option[MemberChange] =
    Option.when(player.status != statusCategory)(StatusChange(now, player.status, statusCategory))

  private def matchRefFallback(
    client: ChessComClient,
    storedRoster: StoredRoster,
    state: MemberState,
    rosterRead: Boolean,
    apiMap: Map[Username, Long],
    now: Instant
  ): RIO[PostgresClient, PhaseCMemberResult] = {
    val playerId = state.player.playerId

    def unresolvable: PhaseCMemberResult = PhaseCMemberResult(
      changes = Chunk(
        MemberChangeSummary(playerId, state.player.username, Chunk(Unresolvable(now, state.player.username)))
      ),
      updatedPlayers = Chunk.empty,
      archivedSnapshots = Chunk.empty,
      rowOption = Some(storedRoster.close(member = state.member, at = now)),
      listedOption = None
    )

    // Unless the run read every name on the roster, one it could not may be the one they took (ADR 0036).
    def notFound: PhaseCMemberResult =
      if (rosterRead) { unresolvable }
      else { uncheckedMember(storedRoster, state, now, UnreadNameMayBeTheirs) }

    // `resolveAndVerify` does not reconcile: the rename goes out through `updatedPlayers`, so the membership save
    // commits it with the rows. A resolution that cannot tell fails, and says nothing about the member (ADR 0036).
    UsernameRenameResolver
      .resolveAndVerify(
        client,
        staleUsername = state.player.username,
        playerIdHint = playerId,
        tournamentFallback = true
      )
      .foldZIO(
        error => ZIO.succeed(uncheckedMember(storedRoster, state, now, error.safeMessage)),
        {
          case None                  => ZIO.succeed(notFound)
          case Some(resolvedProfile) => onProfileResolved(client, storedRoster, state, apiMap, now, resolvedProfile)
        }
      )
  }

  private val NameWeHoldUnread =
    "the roster lists a name that may be theirs, at a join other than their membership's start, as it would whoever " +
      "took the name, and this run could not tell whose it is"

  private val UnreadNameMayBeTheirs =
    "the name we hold is no longer theirs and no rename was found, but the roster lists a name this run could not " +
      "read, which may be theirs"

  private def onProfileResolved(
    client: ChessComClient,
    storedRoster: StoredRoster,
    state: MemberState,
    apiMap: Map[Username, Long],
    now: Instant,
    resolvedProfile: ApiPlayer
  ): RIO[PostgresClient, PhaseCMemberResult] = {
    val playerId         = state.player.playerId
    val resolvedUsername = resolvedProfile.username
    val oldUsername      = state.player.username
    val statusCategory   = resolvedProfile.status.category
    val archive          = state.player.toSnapshot
    val updated = state.player.copy(
      username = resolvedUsername,
      status = statusCategory,
      title = resolvedProfile.title,
      since = now
    )
    val baseChanges = Chunk(UsernameChange(now, oldUsername = oldUsername, newUsername = resolvedUsername))

    if (statusCategory == PlayerStatusCategory.Active) {
      val hasLeft    = !apiMap.contains(resolvedUsername)
      val leftOption = Option.when(hasLeft)(LeftClub(now))
      val changes    = baseChanges ++ statusChange(state.player, statusCategory, now) ++ leftOption
      ZIO.succeed(
        PhaseCMemberResult(
          changes = Chunk(MemberChangeSummary(playerId, resolvedUsername, changes)),
          updatedPlayers = Chunk(updated),
          archivedSnapshots = Chunk(archive),
          rowOption = Option.when(hasLeft)(storedRoster.close(member = state.member, at = now)),
          listedOption = Option.when(!hasLeft)(resolvedUsername -> playerId)
        )
      )
    } else {
      closedAccount(
        client,
        storedRoster = storedRoster,
        state = state,
        profile = resolvedProfile,
        otherChanges = baseChanges,
        updatedPlayers = Chunk(updated),
        archivedSnapshots = Chunk(archive),
        now = now
      )
    }
  }
}
