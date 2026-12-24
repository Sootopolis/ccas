package ccas.analysis.apps.recruitment

import java.time.Instant

import zio.{Ref, RIO}
import zio.http.URL
import zio.json.{DeriveJsonCodec, JsonCodec}

import RecruitmentFilterDefs.CheckAdminOfDiscoveredClub.FetchedAdminClubs

import ccas.analysis.tables.{
  CandidateOutcome,
  CandidateSource,
  PlayerRecruitmentCache,
  RecruitmentCriteria,
  RejectionReason
}
import ccas.analysis.tables.subtypes.RecruitmentRunId
import ccas.api.misc.subtypes.{ClubId, ClubSlug, PlayerId, Username}
import ccas.api.player.{ApiPlayer, ApiPlayerArchive, ApiPlayerClubs, ApiPlayerMatches}
import ccas.utils.ProgressBar
import ccas.utils.client.ChessComClient
import ccas.utils.sql.PostgresClient

/** A past run's report as `ccas recruit --report` gets it: the report's lines, and apart from them the names invited,
  * by the run or in the period asked for, so that `--stdout` and the clipboard carry only the names.
  */
final case class RecruitmentReport(lines: List[String], usernames: List[String]) {

  /** The names, then each with its profile link: what the clipboard takes. */
  def namesBlock: String = ApiPlayer.profileReviewBlock(usernames.map(Username.wrap))

  /** The report as printed, ending with the names block when anyone was invited. */
  def text: String = (lines ++ Option.when(usernames.nonEmpty)(s"\n$namesBlock")).mkString("\n")
}
object RecruitmentReport {
  given JsonCodec[RecruitmentReport] = DeriveJsonCodec.gen
}

// --- Filter pipeline types ---

private[recruitment] trait RecruitmentFilter {
  def apply(env: FilterEnv): RIO[PostgresClient, FilterResult]

  /** The outcome stored when this filter rejects a candidate. */
  def rejectedAs: CandidateOutcome = CandidateOutcome.Rejected
}

/** Shared across all candidates in a run. */
private[recruitment] case class RunContext(
  client: ChessComClient,
  criteria: RecruitmentCriteria,
  clubId: ClubId,
  clubMatchIds: Set[URL],
  formerMemberIds: Set[PlayerId],
  adminExcludedPlayerIds: Set[PlayerId],
  excludedSlugs: Set[ClubSlug],
  now: Instant,
  discoveredOpponents: Ref[Set[Username]],
  /** Slugs whose `ApiClub.get` failed during this run (e.g. a Chess.com internal-error 404). The
    * [[ccas.analysis.apps.recruitment.RecruitmentFilterDefs.CheckAdminOfDiscoveredClub]] filter skips them for the
    * rest of the run, unless another candidate's fetch of one succeeds.
    */
  failedAdminSlugs: Ref[Set[ClubSlug]],
  /** Clubs the late admin check has fetched this run. Later candidates in one are checked against the list fetched as
    * well as the admins stored, which may be partial or not stored yet (#607).
    */
  fetchedAdminClubs: Ref[FetchedAdminClubs]
)

/** A player as a source lists them. `playerIdOption` is theirs when the name comes from our own rows, which a rename can
  * leave behind; a name Chess.com has just listed has none, as nothing says whose it is (#719).
  */
private[recruitment] case class ListedPlayer(username: Username, playerIdOption: Option[PlayerId])

/** Accumulated per-candidate state — populated as filters run.
  *
  * @param username
  *   The handle Chess.com last answered to. A filter whose fetch recovers a rename writes the fresh one back, so later
  *   filters and persistence never act on the name the player left.
  * @param listedIdOption
  *   Who the source says the candidate is, if it knows: see [[ListedPlayer]].
  */
private[recruitment] case class CandidateContext(
  username: Username,
  listedIdOption: Option[PlayerId],
  source: CandidateSource,
  apiPlayerOption: Option[ApiPlayer],
  isNewPlayer: Boolean,
  cacheOption: Option[PlayerRecruitmentCache],
  recentArchivesOption: Option[List[ApiPlayerArchive]] = None,
  playerMatchesOption: Option[ApiPlayerMatches] = None,
  playerClubsOption: Option[ApiPlayerClubs] = None
)
private[recruitment] object CandidateContext {
  def initial(listed: ListedPlayer, source: CandidateSource): CandidateContext =
    CandidateContext(
      username = listed.username,
      listedIdOption = listed.playerIdOption,
      source = source,
      apiPlayerOption = None,
      isNewPlayer = false,
      cacheOption = None
    )
}

/** A candidate who passed every filter. `username` is the handle Chess.com last answered to — after a rename
  * recovery, not the name they were listed under.
  */
private[recruitment] case class FoundCandidate(playerId: PlayerId, username: Username)

/** Groups contexts passed to each filter. */
private[recruitment] case class FilterEnv(run: RunContext, candidate: CandidateContext)

/** `rejectionOption` is the first check this filter's candidate failed, if any. */
private[recruitment] case class FilterResult(rejectionOption: Option[RejectionReason], candidate: CandidateContext)

/** A rejection as it is stored: the rejecting filter's outcome, and the check that failed. */
private[recruitment] case class Rejection(outcome: CandidateOutcome, reason: RejectionReason)

// --- Explore mode types ---

private[recruitment] sealed trait SourceDescriptor {

  /** Names the source in the log and the progress line, and keys it in the pool. */
  def id: String
  def kind: CandidateSource
}

private[recruitment] case class ClubSource(clubSlug: ClubSlug) extends SourceDescriptor {
  val id: String            = ClubSlug.unwrap(clubSlug)
  val kind: CandidateSource = CandidateSource.SourceClub
}

private[recruitment] case class PlayerSource(kind: CandidateSource, players: List[ListedPlayer])
    extends SourceDescriptor {
  val id: String = kind.label
}

/** What a [[SourceStrategy]] found, which can be no one, and how to draw on it again: None once it has no more. */
private[recruitment] case class SourceDraw(source: PlayerSource, nextOption: Option[SourceStrategy])

/** A way to find more sources once a run has used up those it has. */
private[recruitment] type SourceStrategy = RIO[PostgresClient, SourceDraw]

/** Players our own rows rule out, before any request about them; `label` says why, in the run's log. `chainRejects` is
  * whether the filter chain would reject them for it too, storing a row.
  */
private[recruitment] case class RuledOut(label: String, playerIds: Set[PlayerId], chainRejects: Boolean)

private[recruitment] case class TmStatsResult(
  gamesFinished: Int,
  timeoutPct: Option[Double],
  lastTimeoutAt: Option[Instant],
  opponentUsernames: Set[Username],
  username: Username
)

private[recruitment] case class ActivationResult(
  pool: Map[String, SourceState],
  pending: List[SourceDescriptor],
  visited: Set[ClubSlug]
)

private[recruitment] case class SourceState(
  kind: CandidateSource,
  remaining: List[ListedPlayer],
  evaluated: Int,
  rejected: Int,
  consecutiveRejects: Int
)

// Grim constants (server-side, not user-configurable). Raised 50 → 100 (2026-06-19): the hardened API client
// (adaptive pacing, response caching, higher fiberCap) makes deeper scans of a source cheap, so we tolerate more
// consecutive rejects before abandoning — trading a bounded amount of extra evaluation for better source coverage.
private[recruitment] val GrimConsecutiveRejects = 100

private[recruitment] def isGrim(s: SourceState): Boolean = s.consecutiveRejects >= GrimConsecutiveRejects

// --- ExploreContext: bundles constant parameters across explore loop recursion ---

private[recruitment] case class ExploreContext(
  runId: RecruitmentRunId,
  clubSlug: ClubSlug,
  filters: List[RecruitmentFilter],
  runCtx: RunContext,
  foundRef: Ref[List[FoundCandidate]],
  evaluatedRef: Ref[Set[Username]],
  evalCountRef: Ref[Int],
  target: Int,
  /** Nobody here is scouted: the club's members, and those a cumulative run already counts. */
  existingUsernames: Set[Username],
  /** The same people by id, as far as our rows know them. */
  existingIds: Set[PlayerId],
  /** Passed over unevaluated, but for those held over from an earlier run whom the filter chain would reject. The chain
    * checks whoever is left again, since a name can have passed to another player since we stored it.
    */
  ruledOut: List[RuledOut],
  /** Opponents still unevaluated in a source abandoned as grim, whom no later source offers again. A source club's
    * members are not among them: they were not chosen for their rating, so its rejections say little of the rest.
    */
  abandonedOpponents: Ref[Set[Username]],
  exploreConcurrency: Int,
  evalChunkSize: Int,
  explore: Boolean,
  progressBar: ProgressBar
) {

  /** Whether `player` is among those not scouted: by id where the source knows it, since a member may have taken the name
    * they are listed under.
    */
  def isExisting(player: ListedPlayer): Boolean =
    player.playerIdOption.fold(existingUsernames(player.username))(existingIds)
}
