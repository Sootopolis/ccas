package ccas.analysis.apps.membership

import java.sql.SQLException
import java.time.{Duration as JDuration, Instant}

import zio.{Chunk, Clock, RIO, UIO, ZIO}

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
    invitations: Map[PlayerId, List[Instant]]
  )

  /** Counts come from the rows alone, so each change in them has an event in `summaries` behind it. */
  def report(club: NamedClub, range: ReportRange): RIO[PostgresClient, ReportResult] =
    for {
      members   <- ClubMember.selectClub(club.clubId)
      sightings <- ClubMatchBoard.selectSightings(club.clubId)
      coverage  <- ClubRosterCoverage.select(club.clubId)
      inferred  = InferredMembership.infer(members, sightings, coverage.map(_.firstObservedAt))
      memberIds = members.map(_.playerId).distinct
      // Only rows are classified, so only their players' states are read; an inferred membership needs just a name.
      states <- PlayerSnapshot.selectHistory(memberIds)
      names  <- PlayerName.selectPlayers((memberIds ++ inferred.map(_.playerId)).distinct)
      summaries   = classifyFromDb(club.clubId, members, inferred, states, names, range)
      overlapping = inferredOverlapping(inferred, names, range)
      invitations <- lookupJoinInvitations(club.clubId, summaries)
      countAtStart = members.count(_.countedAt(range.since))
      countAtEnd   = members.count(member => range.until.fold(member.countedUntil.isEmpty)(member.countedAt))
      result       = ReportResult(summaries, overlapping, countAtStart, countAtEnd, invitations)
      now <- Clock.instant
      _   <- logReport(club, range.since, range.until.getOrElse(now), result)
    } yield result

  def logReport(club: NamedClub, since: Instant, until: Instant, rr: ReportResult): UIO[Unit] =
    log(reportLines(club, since, until, rr))

  /** What a date-range report writes to its job log, which streams to the CLI. */
  def reportLines(club: NamedClub, since: Instant, until: Instant, rr: ReportResult): List[String] =
    layout(List(s"=== Report for ${club.slug} from $since to $until ===", memberCount(rr)) :: rangeBlocks(rr))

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

  /** A report's lines, its blocks with a blank line between each. */
  private def layout(blocks: List[List[String]]): List[String] = blocks.flatMap("" :: _).drop(1)

  private def log(lines: List[String]): UIO[Unit] = ZIO.foreachDiscard(lines)(ZIO.logInfo(_))

  private def signed(n: Int): String = if (n >= 0) s"+$n" else n.toString

  /** Each of `inferred` that overlaps `range`, under its player's name now, earliest first. */
  private def inferredOverlapping(
    inferred: List[InferredMembership],
    names: List[PlayerName],
    range: ReportRange
  ): List[InferredMember] = {
    val namesByPlayer = names.groupBy(_.playerId)
    inferred
      .filter(membership => range.overlaps(membership.firstMatch, Some(membership.lastMatch)))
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

  def logReconciliation(result: ReconciliationResult, invitations: Map[PlayerId, List[Instant]]): UIO[Unit] =
    log(reconciliationReportLines(result, invitations))

  /** What a reconcile's report writes to its job log, which streams to the CLI. */
  def reconciliationReportLines(
    result: ReconciliationResult,
    invitations: Map[PlayerId, List[Instant]]
  ): List[String] = {
    val duration = JDuration.between(result.startedAt, result.completedAt)
    // The log's own times have no date, and a change this run noticed carries none.
    val times  = List(s"Started:              ${result.startedAt}", s"Duration:             ${duration.display}")
    val header = "=== Reconciliation Complete ===" :: times ++ totals(result)
    layout(header :: sections(reconciliationLines(result, invitations)) ++ listSections(result))
  }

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
    case Unchecked     extends Section("[NOT CHECKED]")
    case StatusChanges extends Section("[ACCOUNT STATUS CHANGE]")
  }

  /** What happened to `subject`, under `section`, placed in it by `timestamp`. `details` is empty when the section says
    * it all.
    */
  private final case class ReportLine(section: Section, subject: String, timestamp: Instant, details: List[String]) {
    def text: String = (subject :: details).mkString(" — ")
  }

  /** Each section with anything in it, its label then its lines earliest first. */
  private def sections(lines: List[ReportLine]): List[List[String]] =
    lines.groupBy(_.section).toList.sortBy((section, _) => section.ordinal).map { (section, inSection) =>
      val ordered = inSection.sortBy(line => (line.timestamp, line.subject))
      section.label :: ordered.map("  " + _.text)
    }

  /** The lines `summaries`' changes make, one per event. */
  private def memberLines(
    summaries: List[MemberChangeSummary],
    invitations: Map[PlayerId, List[Instant]],
    runStartOption: Option[Instant]
  ): List[ReportLine] =
    for {
      summary <- summaries
      change  <- namedEvents(summary.changes)
      invitedAtOption    = inviteBehind(change, invitations.getOrElse(summary.playerId, Nil))
      (section, details) = changeLine(change, invitedAtOption, runStartOption)
    } yield ReportLine(
      section = section,
      subject = subjectOf(summary.username, change),
      timestamp = change.timestamp,
      details = details
    )

  /** A reconcile's changes to members, then what closed accounts' kept club lists showed, as the events they record,
    * and the roster entries it could not read.
    */
  private def reconciliationLines(
    result: ReconciliationResult,
    invitations: Map[PlayerId, List[Instant]]
  ): List[ReportLine] = {
    val runStartOption = Some(result.startedAt)
    memberLines(result.changes.toList, invitations, runStartOption) ++
      memberLines(settlementChanges(result.settlement), Map.empty, runStartOption) ++
      result.unread.toList.map(unreadLine)
  }

  /** A roster entry nothing was stored for, as it could not be told who it is (ADR 0036). */
  private def unreadLine(entry: UnreadEntry): ReportLine =
    ReportLine(
      section = Section.Unchecked,
      subject = entry.username.value,
      timestamp = entry.joinedAt,
      details = List(
        s"listed as joined at ${entry.joinedAt}",
        s"could not tell who they are: ${oneLine(entry.reason)}",
        "left out of this save, read again next run"
      )
    )

  private def oneLine(reason: String): String = reason.linesIterator.map(_.trim).filter(_.nonEmpty).mkString(" ")

  /** The latest of `invites` that could have led to `change`: none sent after it, nor, for a rejoin, before the player
    * was last known to be in the membership before it.
    */
  private def inviteBehind(change: MemberChange, invites: List[Instant]): Option[Instant] = {
    val notBeforeOption = change match {
      case Rejoined(_, previous, _) => Some(previous.lastKnownIn)
      case _                        => None
    }
    invites.filter(at => !at.isAfter(change.timestamp) && notBeforeOption.forall(!at.isBefore(_))).maxOption
  }

  /** Those of one player's `changes` a report names, one per event: a closure a row names covers the status change
    * behind it, and an account turning active covers the row it reopens.
    */
  private def namedEvents(changes: Chunk[MemberChange]): Chunk[MemberChange] = {
    val explained = closuresBehindRows(changes)
    val reactivated = changes.exists {
      case StatusChange(_, _, newStatus) => newStatus == PlayerStatusCategory.Active
      case _                             => false
    }
    changes.filterNot {
      case _: Reopened          => reactivated
      case change: StatusChange => explained.contains(change)
      case _                    => false
    }
  }

  /** The status change behind each closure a row names in `changes`: the account's first across active since the row
    * was last seen, if a closing, as a closed account drops off the roster. If none, or a reopening, the account was
    * closed by then, so the last before it, if a closing: the sighting takes the account's last visit, which can follow
    * a closed status we recorded earlier. Any other closing is a closure of its own.
    */
  private def closuresBehindRows(changes: Chunk[MemberChange]): Set[StatusChange] = {
    // A refusal's changes come in two parts, unsorted.
    val crossings = changes.collect { case change: StatusChange if change.loses || change.gains => change }
      .sortBy(_.timestamp)
    changes.flatMap {
      case AccountClosed(lastSeen, _) =>
        val (before, since) = crossings.partition(_.timestamp.isBefore(lastSeen))
        since.headOption.filter(_.loses).orElse(before.lastOption.filter(_.loses))
      case _ => None
    }.toSet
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
      case NewMember(ts, listed)  => Section.Joins -> (joinedAt(ts, listed) :: invited)
      case JoinedClub(ts, listed) => Section.Joins -> (joinedAt(ts, listed) :: invited)
      case Rejoined(ts, previous, listed) =>
        Section.Rejoins -> (joinedAt(ts, listed) :: previousMembership(previous) :: invited)
      case Reopened(since, was)                  => reopening(since, was)
      case _: LeftClub                           => Section.Leaves     -> noticedBy
      case AccountClosed(lastSeen, status)       => Section.Closures   -> List(closure(status, lastSeen))
      case Unresolvable(_, oldUsername)          => Section.Unresolved -> (noticedBy :+ s"old username: $oldUsername")
      case Unchecked(_, lastSeen, reason)        => Section.Unchecked  -> uncheckedDetails(lastSeen, reason)
      case _: UsernameChange                     => Section.Renames    -> noticedBy
      case StatusChange(_, oldStatus, newStatus) => statusChangeLine(oldStatus, newStatus, noticedBy)
    }
  }

  /** When a membership began: at Chess.com's join, or by the roster that listed it before then (ADR 0038). */
  private def joinedAt(start: Instant, listedJoinOption: Option[Instant]): String =
    listedJoinOption.fold(s"at $start")(listed => s"by $start, listed as joined at $listed")

  /** Why a member the roster left out is still one (ADR 0036). */
  private def uncheckedDetails(lastSeen: Instant, reason: String): List[String] =
    List(
      s"last seen at $lastSeen",
      s"could not tell why: ${oneLine(reason)}",
      "still a member, checked again next run"
    )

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
        s"overlap their memberships from ${earlier.start} and from ${later.start}"
      case MemberRowConflict.SameStart(row) => s"give them two memberships from ${row.since}"
      case MemberRowConflict.OutOfOrder(row) =>
        val lastSeen = row.lastSeen.fold("never")(_.toString)
        val until    = row.until.fold("not ended")(_.toString)
        s"leave their membership from ${row.start} with its dates out of order: last seen $lastSeen, ended $until"
    }
    s"${verdict.username} — ${sawPart}recording it would $breaks"
  }

  /** Warns of each join date that conflicts with our record (ADR 0026), each verdict refused (ADR 0027), and each
    * member or roster entry the run could not check (ADR 0036). Only a Membership reconcile prints its report, so
    * without this another job's reconcile, or one a report runs first, would not say.
    */
  def warnOfWhatWasNotRecorded(result: ReconciliationResult): UIO[Unit] =
    ZIO.foreachDiscard(result.unsettledJoins) { join =>
      ZIO.logWarning(s"$JoinConflictLabel ${joinConflict(join)} — $JoinConflictAdvice")
    } *> ZIO.foreachDiscard(refusals(result)) { refusal =>
      ZIO.logWarning(s"$RefusedLabel $refusal — $RefusedAdvice")
    } *> ZIO.foreachDiscard(uncheckedMembers(result)) { line =>
      ZIO.logWarning(s"${Section.Unchecked.label} $line")
    }

  /** Each member, and each roster entry, the reconcile could not check, as its report names them. */
  private def uncheckedMembers(result: ReconciliationResult): List[String] =
    reconciliationLines(result, invitations = Map.empty)
      .filter(_.section == Section.Unchecked)
      .map(_.text)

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

  /** When the club invited each player who joined in `summaries`. */
  private[membership] def lookupJoinInvitations(
    clubId: ClubId,
    summaries: List[MemberChangeSummary]
  ): ZIO[PostgresClient, SQLException, Map[PlayerId, List[Instant]]] = {
    val joinPlayerIds = summaries
      .filter(_.changes.exists {
        case _: NewMember | _: JoinedClub | _: Rejoined => true
        case _                                          => false
      })
      .map(_.playerId)
      .distinct
    RecruitmentCandidate
      .selectInvitesByClub(joinPlayerIds, clubId)
      .map(_.groupMap(_.playerId)(_.evaluatedAt))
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

  /** What happened in `range` to each player who was a member during it, from the club's memberships, those
    * `inferred` from its matches, the states its players have been in (status and title) and the names they have held.
    */
  def classifyFromDb(
    clubId: ClubId,
    members: List[ClubMember],
    inferred: List[InferredMembership],
    states: List[PlayerSnapshot],
    names: List[PlayerName],
    range: ReportRange
  ): List[MemberChangeSummary] = {
    val statesByPlayer   = states.groupBy(_.playerId)
    val namesByPlayer    = names.groupBy(_.playerId)
    val inferredByPlayer = inferred.groupBy(_.playerId)

    /** The membership `playerId` had before the one starting at `start`, recorded or inferred, by when it started. */
    def previousTo(playerId: PlayerId, start: Instant): Option[PreviousMembership] = {
      val recorded = members
        .filter(m => m.clubId == clubId && m.playerId == playerId && m.start.isBefore(start))
        .flatMap(m => PreviousMembership.of(m).map(m.start -> _))
      val fromMatches = inferredByPlayer.getOrElse(playerId, Nil).collect {
        case membership if membership.lastMatch.isBefore(start) =>
          membership.firstMatch -> PreviousMembership.Inferred(membership.firstMatch, membership.lastMatch)
      }
      (recorded ++ fromMatches).maxByOption((began, _) => began).map((_, previous) => previous)
    }

    val inClub = members.filter(m => range.overlaps(m.start, m.countedUntil))

    inClub.groupBy(_.playerId).toList.map { case (playerId, cms) =>
      val playerStates = statesByPlayer.getOrElse(playerId, Nil).sortBy(_.since)
      val playerNames  = namesByPlayer.getOrElse(playerId, Nil).sortBy(_.since)
      val changes      = Chunk.newBuilder[MemberChange]

      cms.foreach { cm =>
        // New membership in range
        if (range.contains(cm.start)) {
          val listed = cm.listedJoinOption
          previousTo(playerId, cm.start) match {
            case Some(previous) => changes += Rejoined(ts = cm.start, previous = previous, listedJoinOption = listed)
            case None           =>
              // Check if player has states before this membership — existing player joining club
              if (playerStates.exists(_.since.isBefore(cm.start))) { changes += JoinedClub(cm.start, listed) }
              else { changes += NewMember(cm.start, listed) }
          }
        }

        if (cm.countedUntil.exists(range.contains)) { changes ++= offRosterChange(cm, playerStates, playerNames) }
      }

      // Two histories now (#254): a status change is read from the states, a rename from the name windows.
      playerStates.zip(playerStates.drop(1)).foreach { (previous, state) =>
        if (range.contains(state.since) && previous.status != state.status) {
          changes += StatusChange(state.since, previous.status, state.status)
        }
      }
      changes ++= MemberChange.renames(playerNames).filter(rename => range.contains(rename.timestamp))

      MemberChangeSummary(playerId, latestName(playerNames), changes.result())
    }.filter(_.changes.nonEmpty)
  }
}
