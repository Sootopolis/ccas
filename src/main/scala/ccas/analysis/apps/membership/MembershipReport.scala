package ccas.analysis.apps.membership

import java.sql.SQLException
import java.time.{Duration as JDuration, Instant}

import zio.{Chunk, RIO, UIO, ZIO}

import ccas.analysis.apps.NamedClub
import ccas.analysis.apps.membership.MembershipChange.*
import ccas.analysis.apps.membership.MembershipChange.MemberChange.*
import ccas.analysis.tables.*
import ccas.api.misc.enums.PlayerStatusCategory
import ccas.api.misc.subtypes.{ClubId, PlayerId, Username}
import ccas.utils.display
import ccas.utils.sql.PostgresClient

private[membership] object MembershipReport {

  /** A membership inferred from matches, under its player's name now. */
  final case class InferredMember(username: Username, membership: InferredMembership)

  /** `inferred` holds the memberships inferred from matches that overlap the range. */
  case class ReportResult(
    summaries: List[MemberChangeSummary],
    inferred: List[InferredMember],
    memberCountAtStart: Int,
    memberCountAtEnd: Int,
    invitations: Map[PlayerId, Instant]
  )

  /** Counts come from the rows alone, so each change in them has an event in `summaries` behind it. */
  def report(club: NamedClub, since: Instant, until: Instant): RIO[PostgresClient, ReportResult] =
    for {
      members   <- ClubMember.selectClub(club.clubId)
      sightings <- ClubMatchBoard.selectSightings(club.clubId)
      coverage  <- ClubRosterCoverage.select(club.clubId)
      inferred  = InferredMembership.infer(members, sightings, coverage.map(_.firstObservedAt))
      memberIds = members.map(_.playerId).distinct
      // Only rows are classified, so only their players' states are read; an inferred membership needs just a name.
      states <- PlayerSnapshot.selectHistory(memberIds)
      names  <- PlayerName.selectPlayers((memberIds ++ inferred.map(_.playerId)).distinct)
      summaries   = classifyFromDb(club.clubId, members, inferred, states, names, since, until)
      overlapping = inferredOverlapping(inferred, names, since, until)
      invitations  <- lookupJoinInvitations(club.clubId, summaries)
      countAtStart <- ClubMember.countAt(club.clubId, since)
      countAtEnd   <- ClubMember.countAt(club.clubId, until)
      result = ReportResult(summaries, overlapping, countAtStart, countAtEnd, invitations)
      _ <- logReport(club, since, until, result)
    } yield result

  /** What a date-range report writes to its job log, which streams to the CLI. */
  def logReport(club: NamedClub, since: Instant, until: Instant, rr: ReportResult): UIO[Unit] =
    logOf(List(s"=== Report for ${club.slug} from $since to $until ===", memberCount(rr)) :: rangeBlocks(rr))

  def formatReport(rr: ReportResult): String = fileOf(List(memberCount(rr)) :: rangeBlocks(rr))

  /** The rows' member count at each end of the range. A hidden row counts until its `lastSeen`, so this is not the
    * roster a reconcile counts.
    */
  private def memberCount(rr: ReportResult): String =
    s"Members: ${rr.memberCountAtStart} → ${rr.memberCountAtEnd} (${signed(rr.memberCountAtEnd - rr.memberCountAtStart)})"

  /** A date-range report's blocks after its header. */
  private def rangeBlocks(rr: ReportResult): List[List[String]] = {
    val inferred = inferredLines(rr.inferred)
    val changes  = sections(memberLines(rr.summaries, rr.invitations, runStartOption = None))
    val blocks   = changes ++ Option.when(inferred.nonEmpty)(inferred)
    if (blocks.isEmpty) { List(List("No changes")) }
    else { blocks }
  }

  /** A report's lines, its blocks with a blank line between each, so its file and its job log are spaced alike. */
  private def layout(blocks: List[List[String]]): List[String] = blocks.flatMap("" :: _).drop(1)

  private def fileOf(blocks: List[List[String]]): String = layout(blocks).map(_ + "\n").mkString

  private def logOf(blocks: List[List[String]]): UIO[Unit] = ZIO.foreachDiscard(layout(blocks))(ZIO.logInfo(_))

  private def signed(n: Int): String = if (n >= 0) s"+$n" else n.toString

  /** Each of `inferred` that overlaps `[since, until]`, under its player's name now, earliest first. */
  private def inferredOverlapping(
    inferred: List[InferredMembership],
    names: List[PlayerName],
    since: Instant,
    until: Instant
  ): List[InferredMember] = {
    val namesByPlayer = names.groupBy(_.playerId)
    inferred
      .filter(membership => !membership.firstMatch.isAfter(until) && !membership.lastMatch.isBefore(since))
      .sortBy(_.firstMatch)
      .map { membership =>
        InferredMember(
          username = latestName(namesByPlayer.getOrElse(membership.playerId, Nil)),
          membership = membership
        )
      }
  }

  private[membership] def latestName(names: List[PlayerName]): Username =
    names.maxByOption(_.since).fold(Username.wrap("unknown"))(_.username)

  /** Memberships no roster recorded, which the club's matches show (ADR 0023). */
  private def inferredLines(inferred: List[InferredMember]): List[String] = {
    val lines = inferred.map { case InferredMember(username, membership) =>
      s"  $username — played for the club from ${membership.firstMatch} to ${membership.lastMatch}, " +
        s"${membership.matches} ${if (membership.matches == 1) "match" else "matches"}"
    }
    Option.when(lines.nonEmpty)("[INFERRED FROM MATCHES]").toList ++ lines
  }

  def reportReconciliation(
    result: ReconciliationResult,
    invitations: Map[PlayerId, Instant]
  ): UIO[Unit] = {
    val duration = JDuration.between(result.startedAt, result.completedAt)
    // The log's own times have no date, and a change this run noticed carries none.
    val times = List(s"Started:              ${result.startedAt}", s"Duration:             ${duration.display}")
    logOf(("=== Reconciliation Complete ===" :: times ++ totals(result)) :: reconciliationBlocks(result, invitations))
  }

  def formatReconciliation(result: ReconciliationResult, invitations: Map[PlayerId, Instant]): String = {
    val duration = JDuration.between(result.startedAt, result.completedAt)
    val times = List(
      s"Started:   ${result.startedAt}",
      s"Completed: ${result.completedAt}",
      s"Duration:  ${duration.display}"
    )
    fileOf(times :: ("=== Reconciliation Complete ===" :: totals(result)) :: reconciliationBlocks(result, invitations))
  }

  /** A reconcile's blocks after its header. */
  private def reconciliationBlocks(
    result: ReconciliationResult,
    invitations: Map[PlayerId, Instant]
  ): List[List[String]] =
    sections(reconciliationLines(result, invitations)) ++ listSections(result)

  private def totals(result: ReconciliationResult): List[String] = {
    val movement = result.rosterMovement
    List(
      s"Active roster:        ${movement.before.size} → ${movement.after.size} (${signed(movement.net)})",
      s"Roster gains:         ${movement.gains.size}",
      s"Roster losses:        ${movement.losses.size}",
      s"New players:          ${result.newPlayers.size}",
      s"Updated players:      ${result.updatedPlayers.size}",
      s"Join date conflicts:  ${result.unsettledJoins.size}",
      s"Not recorded:         ${result.refused.size}"
    )
  }

  /** The sections of a reconciliation's report that are not changes to a member, those with anything to say. */
  private def listSections(result: ReconciliationResult): List[List[String]] =
    List(
      joinConflictLines(result.unsettledJoins),
      adviseOnce(RefusedLabel, RefusedAdvice, refusals(result).toList),
      unsettledLines(result.settlement)
    ).filter(_.nonEmpty)

  /** Closed accounts whose club list settled nothing, so their rows stay as they were (ADR 0022). */
  private def unsettledLines(settlement: ClosedAccountClubs.Settlement): List[String] =
    Option.when(settlement.unsettled.nonEmpty)("[MEMBERSHIP NEEDS REVIEW]").toList ++
      settlement.unsettled.map(unsettled => s"  ${unsettled.username} — ${unsettled.reason}")

  /** The sections of changes to members, in the order a report prints them. */
  private enum Section(val label: String) {
    case Joins         extends Section("[JOINED]")
    case Rejoins       extends Section("[REJOINED]")
    case Returns       extends Section("[BACK ON ROSTER]")
    case Leaves        extends Section("[LEFT CLUB]")
    case Closures      extends Section("[ACCOUNT CLOSED]")
    case Reopenings    extends Section("[ACCOUNT REOPENED]")
    case Renames       extends Section("[USERNAME CHANGED]")
    case Unresolved    extends Section("[UNRESOLVED MEMBER]")
    case StatusChanges extends Section("[ACCOUNT STATUS CHANGE]")
  }

  /** What happened to `subject`, under `section`, placed in it by `timestamp`. `details` is empty when the section says
    * it all.
    */
  private final case class ReportLine(section: Section, subject: String, timestamp: Instant, details: List[String])

  /** Each section with anything in it, its label then its lines earliest first. */
  private def sections(lines: List[ReportLine]): List[List[String]] =
    lines.groupBy(_.section).toList.sortBy((section, _) => section.ordinal).map { (section, inSection) =>
      val ordered = inSection.sortBy(line => (line.timestamp, line.subject))
      section.label :: ordered.map(line => "  " + (line.subject :: line.details).mkString(" — "))
    }

  /** The lines `summaries`' changes make, one per event. */
  private def memberLines(
    summaries: List[MemberChangeSummary],
    invitations: Map[PlayerId, Instant],
    runStartOption: Option[Instant]
  ): List[ReportLine] =
    for {
      summary <- summaries
      change  <- namedEvents(summary.changes)
      (section, details) = changeLine(change, invitations.get(summary.playerId), runStartOption)
    } yield ReportLine(
      section = section,
      subject = subjectOf(summary.username, change),
      timestamp = change.timestamp,
      details = details
    )

  /** A reconcile's changes to members, then what closed accounts' kept club lists showed, as the events they record. */
  private def reconciliationLines(
    result: ReconciliationResult,
    invitations: Map[PlayerId, Instant]
  ): List[ReportLine] = {
    val runStartOption = Some(result.startedAt)
    memberLines(result.changes.toList, invitations, runStartOption) ++
      memberLines(settlementChanges(result.settlement), Map.empty, runStartOption)
  }

  /** Those of one player's `changes` a report names, one per event: a closure a row names covers the status change
    * behind it, and an account turning active covers the row it reopens.
    */
  private def namedEvents(changes: Chunk[MemberChange]): Chunk[MemberChange] = {
    val closureNamed = changes.exists(_.isInstanceOf[AccountClosed])
    val reactivated = changes.exists {
      case StatusChange(_, _, newStatus) => newStatus == PlayerStatusCategory.Active
      case _                             => false
    }
    changes.filterNot {
      case _: Reopened => reactivated
      case StatusChange(_, oldStatus, newStatus) =>
        closureNamed && oldStatus == PlayerStatusCategory.Active && newStatus != PlayerStatusCategory.Active
      case _ => false
    }
  }

  /** Who a change happened to: `username`, or for a rename both its names, as the player may have been renamed since. */
  private def subjectOf(username: Username, change: MemberChange): String =
    change match {
      case UsernameChange(_, oldUsername, newUsername) => s"$oldUsername → $newUsername"
      case _                                           => username.value
    }

  /** By when a change that Chess.com gives no time for had been noticed. Nothing for one noticed since the reconcile being
    * reported began, at `runStartOption`, as its own times say that already; one from before then was another job's.
    */
  private def noticed(at: Instant, runStartOption: Option[Instant]): List[String] =
    Option.when(runStartOption.forall(at.isBefore))(s"by $at").toList

  private def changeLine(
    change: MemberChange,
    lastInvited: Option[Instant],
    runStartOption: Option[Instant]
  ): (Section, List[String]) = {
    val invited   = lastInvited.map(ts => s"invited at $ts").toList
    val noticedBy = noticed(change.timestamp, runStartOption)
    change match {
      case NewMember(ts)                   => Section.Joins    -> (s"at $ts" :: invited)
      case JoinedClub(ts)                  => Section.Joins    -> (s"at $ts" :: invited)
      case Rejoined(ts, previous)          => Section.Rejoins  -> (s"at $ts" :: previousMembership(previous) :: invited)
      case Reopened(since, was)            => reopening(since, was)
      case _: LeftClub                     => Section.Leaves   -> noticedBy
      case AccountClosed(lastSeen, status) => Section.Closures -> List(closure(status, lastSeen))
      case Unresolvable(_, oldUsername)          => Section.Unresolved -> (noticedBy :+ s"old username: $oldUsername")
      case _: UsernameChange                     => Section.Renames    -> noticedBy
      case StatusChange(_, oldStatus, newStatus) => statusChangeLine(oldStatus, newStatus, noticedBy)
    }
  }

  /** A row reopened at its start `since`. A hidden one was a closed account's; an ended one we had taken as gone. */
  private def reopening(since: Instant, was: MembershipStanding.OffRoster): (Section, List[String]) =
    was match {
      case MembershipStanding.Hidden(lastSeen) =>
        Section.Reopenings -> List(s"member since $since, last seen $lastSeen")
      case MembershipStanding.Ended(lastSeen, until) =>
        val missing = if (lastSeen == until) "" else s", missing by $until"
        Section.Returns -> List(s"same membership since $since; last seen $lastSeen$missing")
    }

  /** A status change: a closure or a reopening if it crosses active, else a change between inactive ones. */
  private def statusChangeLine(
    oldStatus: PlayerStatusCategory,
    newStatus: PlayerStatusCategory,
    noticedBy: List[String]
  ): (Section, List[String]) =
    (oldStatus == PlayerStatusCategory.Active, newStatus == PlayerStatusCategory.Active) match {
      case (true, false) =>
        Section.Closures -> List((s"status: ${statusDescription(newStatus)}" :: noticedBy).mkString(", "))
      case (false, true) => Section.Reopenings    -> noticedBy
      case _             => Section.StatusChanges -> (noticedBy :+ statusChangeDetail(oldStatus, newStatus))
    }

  /** Between two closures only the reason differs, so it is the reason that is named. */
  private def statusChangeDetail(oldStatus: PlayerStatusCategory, newStatus: PlayerStatusCategory): String =
    (closureReason(oldStatus), closureReason(newStatus)) match {
      case (Some(was), Some(now)) => s"closure reason changed from $was to $now"
      case _                      => s"changed from ${statusDescription(oldStatus)} to ${statusDescription(newStatus)}"
    }

  private def closureReason(status: PlayerStatusCategory): Option[String] = status match {
    case PlayerStatusCategory.Closed                                => Some("none shown")
    case PlayerStatusCategory.Fairplay                              => Some("fair-play violations")
    case PlayerStatusCategory.Abuse                                 => Some("abuse")
    case PlayerStatusCategory.Active | PlayerStatusCategory.Unknown => None
  }

  /** An account that closed some time after `lastSeen`, the last we knew of it. */
  private def closure(status: PlayerStatusCategory, lastSeen: Instant): String =
    s"status: ${statusDescription(status)}, after $lastSeen"

  private def statusDescription(status: PlayerStatusCategory): String = status match {
    case PlayerStatusCategory.Active   => "active"
    case PlayerStatusCategory.Closed   => "closed"
    case PlayerStatusCategory.Fairplay => "closed for fair-play violations"
    case PlayerStatusCategory.Abuse    => "closed for abuse"
    case PlayerStatusCategory.Unknown  => "unknown"
  }

  /** What kept club lists showed (ADR 0022): a closure the rows had as an end, or a membership they lacked. */
  private def settlementChanges(settlement: ClosedAccountClubs.Settlement): List[MemberChangeSummary] =
    (settlement.hidden.map(hidden => MemberChangeSummary(hidden.row.playerId, hidden.username, hidden.changes)) ++
      settlement.opened.map(opened => MemberChangeSummary(opened.row.playerId, opened.username, opened.changes))).toList

  private val JoinConflictLabel = "[JOIN DATE CONFLICT]"
  private val JoinConflictAdvice =
    "our record is kept; this repeats each run until the roster changes or the record is corrected by hand"
  private val RefusedLabel = "[MEMBERSHIP NOT RECORDED]"
  private val RefusedAdvice =
    "our record is kept and the rest of the club saved; this repeats each run until the roster changes or the record " +
      "is corrected by hand, and is worth an issue if it persists"

  /** A section that gives its advice once, on its label line. */
  private def adviseOnce(label: String, advice: String, lines: List[String]): List[String] =
    Option.when(lines.nonEmpty)(s"$label — $advice").toList ++ lines.map("  " + _)

  private def joinConflictLines(joins: Chunk[UnsettledJoin]): List[String] =
    adviseOnce(JoinConflictLabel, JoinConflictAdvice, joins.sortBy(_.joinedAt).toList.map(joinConflict))

  /** When an ended membership was last seen is why a join inside it conflicts, and only it keeps them off the roster. */
  private def joinConflict(join: UnsettledJoin): String = {
    val held = join.latest
    val standing = held.standing match {
      case MembershipStanding.Open       => ""
      case MembershipStanding.Hidden(at) => s", account closed after $at"
      case MembershipStanding.Ended(lastSeen, until) =>
        s", ended by $until and last seen $lastSeen, so they are not counted as a member"
    }
    s"${join.username} — Chess.com lists them as joined at ${join.joinedAt}; we hold their membership from " +
      s"${held.since}$standing"
  }

  /** Each refused player's line, naming only the events their reported ones do not already cover. Another job's
    * reconcile can leave a player a summary of its own beside this run's, so a player's summaries are read together.
    */
  private def refusals(result: ReconciliationResult): Chunk[String] = {
    val reported = result.changes.groupMapReduce(_.playerId)(_.changes)(_ ++ _)
    result.refused.map { verdict =>
      refusal(verdict, reported.getOrElse(verdict.playerId, Chunk.empty), result.startedAt)
    }
  }

  /** What the run saw, as the sections the refusal took it out of, and what recording it would break. */
  private def refusal(verdict: RefusedMembershipVerdict, reported: Chunk[MemberChange], runStart: Instant): String = {
    val named = namedEvents(reported ++ verdict.unreported)
    val seen = verdict.unreported.filter(named.contains).map { change =>
      val (section, details) = changeLine(change, lastInvited = None, runStartOption = Some(runStart))
      s"${section.label} ${details.mkString(" — ")}".trim
    }
    val sawPart = Option.when(seen.nonEmpty)(s"this run saw ${seen.mkString("; ")}; ").getOrElse("")
    val breaks = verdict.conflict match {
      case MemberRowConflict.Overlap(earlier, later) =>
        s"overlap their memberships from ${earlier.since} and from ${later.since}"
      case MemberRowConflict.SameStart(row) => s"give them two memberships from ${row.since}"
      case MemberRowConflict.OutOfOrder(row) =>
        val lastSeen = row.lastSeen.fold("never")(_.toString)
        val until    = row.until.fold("not ended")(_.toString)
        s"leave their membership from ${row.since} with its dates out of order: last seen $lastSeen, ended $until"
    }
    s"${verdict.username} — ${sawPart}recording it would $breaks"
  }

  /** Warns of each join date that conflicts with our record (ADR 0026) and each verdict refused (ADR 0027). Only a
    * Membership reconcile prints its report, so without this another job's reconcile, or one a report runs first,
    * would not say.
    */
  def warnOfWhatWasNotRecorded(result: ReconciliationResult): UIO[Unit] =
    ZIO.foreachDiscard(result.unsettledJoins) { join =>
      ZIO.logWarning(s"$JoinConflictLabel ${joinConflict(join)} — $JoinConflictAdvice")
    } *> ZIO.foreachDiscard(refusals(result)) { refusal =>
      ZIO.logWarning(s"$RefusedLabel $refusal — $RefusedAdvice")
    }

  /** No one is seen in and out at once, so recorded ends that meet hold no sighting of the player gone, only of them
    * in.
    */
  private def howItEnded(lastSeen: Instant, until: Instant): String =
    if (lastSeen == until) s"last seen at $lastSeen" else s"ended between $lastSeen and $until"

  private def previousMembership(previous: PreviousMembership): String =
    previous match {
      case PreviousMembership.Recorded(lastSeen, until) => s"previous membership ${howItEnded(lastSeen, until)}"
      case PreviousMembership.Inferred(firstMatch, lastMatch) =>
        s"previously played for the club from $firstMatch to $lastMatch"
    }

  // --- Invitation lookup ---

  private[membership] def lookupJoinInvitations(
    clubId: ClubId,
    summaries: List[MemberChangeSummary]
  ): ZIO[PostgresClient, SQLException, Map[PlayerId, Instant]] = {
    val joinPlayerIds = summaries
      .filter(_.changes.exists {
        case _: NewMember | _: JoinedClub | _: Rejoined => true
        case _                                          => false
      })
      .map(_.playerId)
      .distinct
    ZIO.foreach(joinPlayerIds) { pid =>
      RecruitmentCandidate.selectLatestInvitedByClub(pid, clubId).map(_.map(c => pid -> c.evaluatedAt))
    }.map(_.flatten.toMap)
  }

  /** How `row` went off the roster, read from the states its player has been in and the names they have held, each
    * oldest first. `None` while it is open.
    */
  private[membership] def offRosterChange(
    row: ClubMember,
    playerStates: List[PlayerSnapshot],
    playerNames: List[PlayerName]
  ): Option[MemberChange] =
    row.standing match {
      case MembershipStanding.Open => None
      case MembershipStanding.Ended(lastSeen, until) =>
        Some(playerStates.findLast(!_.since.isAfter(until)) match {
          case Some(state) =>
            if (state.status == PlayerStatusCategory.Active) { LeftClub(until) }
            else { AccountClosed(lastSeen, state.status) }
          case None => Unresolvable(until, playerNames.headOption.fold(Username.wrap("unknown"))(_.username))
        })
      // Whatever the account's status now: History can see it active again before a roster reopens the row.
      case MembershipStanding.Hidden(lastSeen) =>
        playerStates.findLast(_.status != PlayerStatusCategory.Active).map { state =>
          AccountClosed(lastSeen, state.status)
        }
    }

  // --- Report mode: DB-only ---

  /** Classifies each member whose membership began or ended in `[since, until]`, from the club's memberships, those
    * `inferred` from its matches, the states its players have been in (status and title) and the names they have held.
    */
  def classifyFromDb(
    clubId: ClubId,
    members: List[ClubMember],
    inferred: List[InferredMembership],
    states: List[PlayerSnapshot],
    names: List[PlayerName],
    since: Instant,
    until: Instant
  ): List[MemberChangeSummary] = {
    val statesByPlayer               = states.groupBy(_.playerId)
    val namesByPlayer                = names.groupBy(_.playerId)
    val inferredByPlayer             = inferred.groupBy(_.playerId)
    def inRange(t: Instant): Boolean = t.compareTo(since) >= 0 && t.compareTo(until) <= 0

    /** The membership `playerId` had before the one starting at `start`, recorded or inferred, by when it started. */
    def previousTo(playerId: PlayerId, start: Instant): Option[PreviousMembership] = {
      val recorded = members
        .filter(m => m.clubId == clubId && m.playerId == playerId && m.since.isBefore(start))
        .flatMap(m => PreviousMembership.of(m).map(m.since -> _))
      val fromMatches = inferredByPlayer.getOrElse(playerId, Nil).collect {
        case membership if membership.lastMatch.isBefore(start) =>
          membership.firstMatch -> PreviousMembership.Inferred(membership.firstMatch, membership.lastMatch)
      }
      (recorded ++ fromMatches).maxByOption((began, _) => began).map((_, previous) => previous)
    }

    // Find membership changes in the time range
    val changedMembers = members.filter(m => inRange(m.since) || m.until.exists(inRange) || m.hiddenAt.exists(inRange))

    // Group by player
    val membersByPlayer = changedMembers.groupBy(_.playerId)

    membersByPlayer.toList.map { case (playerId, cms) =>
      val playerStates = statesByPlayer.getOrElse(playerId, Nil).sortBy(_.since)
      val playerNames  = namesByPlayer.getOrElse(playerId, Nil).sortBy(_.since)
      val changes      = Chunk.newBuilder[MemberChange]

      cms.foreach { cm =>
        // New membership in range
        if (inRange(cm.since)) {
          previousTo(playerId, cm.since) match {
            case Some(previous) => changes += Rejoined(ts = cm.since, previous = previous)
            case None           =>
              // Check if player has states before this membership — existing player joining club
              if (playerStates.exists(_.since.isBefore(cm.since))) { changes += JoinedClub(cm.since) }
              else { changes += NewMember(cm.since) }
          }
        }

        if (cm.until.orElse(cm.hiddenAt).exists(inRange)) { changes ++= offRosterChange(cm, playerStates, playerNames) }
      }

      // Two histories now (#254): a status change is read from the states, a rename from the name windows.
      playerStates.zip(playerStates.drop(1)).foreach { (previous, state) =>
        if (inRange(state.since) && previous.status != state.status) {
          changes += StatusChange(state.since, previous.status, state.status)
        }
      }
      playerNames.zip(playerNames.drop(1)).foreach { (previous, name) =>
        if (inRange(name.since) && previous.username != name.username) {
          changes += UsernameChange(name.since, oldUsername = previous.username, newUsername = name.username)
        }
      }

      MemberChangeSummary(playerId, latestName(playerNames), changes.result())
    }.filter(_.changes.nonEmpty)
  }
}
