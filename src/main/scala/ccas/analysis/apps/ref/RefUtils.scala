package ccas.analysis.apps.ref

import java.time.Instant
import java.time.temporal.ChronoUnit

import com.augustnagro.magnum.DbCodec
import zio.{Promise, Ref, RIO, UIO, ZIO}
import zio.http.URL

import ccas.analysis.tables.{MatchKey, RefSkipReason}
import ccas.api.clubmatch.TeamMatchTeams
import ccas.api.misc.subtypes.{ClubId, ClubSlug, PlayerId, TournamentSlug, Username}
import ccas.utils.client.{ChessComClient, HttpStatusException, ReportedNotFound}
import ccas.utils.errors.safeMessage
import ccas.utils.json.JsonDecodingException

private[ref] object RefUtils {

  final case class UnresolvedPlayer(playerId: PlayerId, username: Username) derives DbCodec
  final case class UnresolvedClub(clubId: ClubId, slug: ClubSlug) derives DbCodec
  final case class TournamentRefPlayer(playerId: PlayerId, username: Username, tournamentSlug: TournamentSlug)
      derives DbCodec

  enum ResolveResult {
    case Resolved
    case NotFound                   // had candidates, read them all, none worked
    case NoData                     // API returned empty candidate list
    case SkipPlayer                 // player ID mismatch — don't try more matches/tournaments
    case Unreadable(detail: String) // something could not be read, so what it holds is unknown

    /** This outcome if it settles the subject, else what it and that of the `next` attempt come to together. Something
      * unreadable is remembered unless the next attempt settles the subject.
      */
    def orTry[R](next: => RIO[R, ResolveResult]): RIO[R, ResolveResult] =
      if (this == Resolved || this == SkipPlayer) { ZIO.succeed(this) }
      else { next.map(combinedWith) }

    private def combinedWith(next: ResolveResult): ResolveResult =
      (this, next) match {
        case (_, Resolved | SkipPlayer | _: Unreadable) => next
        case (_: Unreadable, _)                         => this
        case (NoData, NoData)                           => NoData
        case _                                          => NotFound
      }
  }

  object ResolveResult {

    /** What the page at `url`, having failed to load, says of the subject it was read for. A reported "not found" is an
      * answer, as good as a page without them (ADR 0019); any other failure says nothing (#696).
      */
    def ofFailure(url: URL, error: Throwable): ResolveResult =
      error match {
        case _: ReportedNotFound => NotFound
        case _                   => Unreadable(describeFailure(url, error))
      }

    /** Why fetching `url` failed, naming it once: the client's own exceptions name it themselves. */
    def describeFailure(url: URL, error: Throwable): String =
      error match {
        case _: HttpStatusException | _: JsonDecodingException => error.safeMessage
        case _                                                 => s"${url.encode}: ${error.safeMessage}"
      }

    /** What a listing unchanged since an earlier skip yields again, so `NoData` stays `NoData`. One skip covers both of
      * a player's listings, so after a mixed outcome this is a best guess for the one that is unchanged.
      */
    def ofEarlierSkip(earlier: RefSkipReason): ResolveResult =
      if (earlier == RefSkipReason.NoData) { NoData }
      else { NotFound }
  }

  /** What an upgrade did for a player who had only a tournament ref. */
  enum UpgradeResult {
    case ToMatch, ToSmallerTournament, Kept
  }

  /** No window for `NotFound`: a name that 404'd is asked about again only once something new is known (#577). */
  object RetryWindows {
    val NoData: Long           = 14 // days
    val IdMismatch: Long       = 90
    val ResolutionFailed: Long = 7
    val ApiError: Long         = 3

    case class Cutoffs(
      noData: Instant,
      idMismatch: Instant,
      resolutionFailed: Instant,
      apiError: Instant
    )

    def allCutoffs(now: Instant): Cutoffs = {
      def daysBefore(days: Long) = now.minus(days, ChronoUnit.DAYS)
      Cutoffs(
        noData = daysBefore(NoData),
        idMismatch = daysBefore(IdMismatch),
        resolutionFailed = daysBefore(ResolutionFailed),
        apiError = daysBefore(ApiError)
      )
    }
  }

  /** `forceSkipped` retries a subject skipped before even when its listing is unchanged since. */
  class RefContext(
    val client: ChessComClient,
    val forceSkipped: Boolean,
    val cache: Ref[Map[MatchKey, Promise[Throwable, TeamMatchTeams]]],
    val failedUrls: Ref[Map[String, ResolveResult]],
    val clubsResolvedDb: Ref[Int],
    val clubsResolvedApi: Ref[Int],
    val playersResolvedDb: Ref[Int],
    val playersResolvedApi: Ref[Int],
    val playersMismatched: Ref[Int],
    val playersSkippedNew: Ref[Map[RefSkipReason, Int]],
    val clubsSkippedNew: Ref[Map[RefSkipReason, Int]],
    val newTournamentRefPlayerIds: Ref[Set[PlayerId]],
    val playerMatchesUnchanged: Ref[Int],
    val playerTournamentsUnchanged: Ref[Int],
    val clubMatchesUnchanged: Ref[Int]
  ) {

    /** What `url` came to when it failed earlier in this run, if it did. */
    def failureOf(url: URL): UIO[Option[ResolveResult]] = failedUrls.get.map(_.get(url.encode))

    /** What a failed fetch of `url` comes to, remembered for the rest of the run. Logs the first failure of `url` only:
      * players who share a match all wait on the one fetch of it.
      */
    def recordFailedUrl(url: URL, error: Throwable): UIO[ResolveResult] = {
      val outcome = ResolveResult.ofFailure(url, error)
      val isFirst = failedUrls.modify(urls => (!urls.contains(url.encode), urls.updated(url.encode, outcome)))
      val warning = s"  Failed fetch: ${ResolveResult.describeFailure(url, error)}"
      ZIO.whenZIODiscard(isFirst)(ZIO.logWarning(warning)).as(outcome)
    }
  }

  object RefContext {
    def make(client: ChessComClient, forceSkipped: Boolean): UIO[RefContext] =
      for {
        cache                      <- Ref.make(Map.empty[MatchKey, Promise[Throwable, TeamMatchTeams]])
        failedUrls                 <- Ref.make(Map.empty[String, ResolveResult])
        clubsResolvedDb            <- Ref.make(0)
        clubsResolvedApi           <- Ref.make(0)
        playersResolvedDb          <- Ref.make(0)
        playersResolvedApi         <- Ref.make(0)
        playersMismatched          <- Ref.make(0)
        playersSkippedNew          <- Ref.make(Map.empty[RefSkipReason, Int])
        clubsSkippedNew            <- Ref.make(Map.empty[RefSkipReason, Int])
        newTournamentRefPlayerIds  <- Ref.make(Set.empty[PlayerId])
        playerMatchesUnchanged     <- Ref.make(0)
        playerTournamentsUnchanged <- Ref.make(0)
        clubMatchesUnchanged       <- Ref.make(0)
      } yield new RefContext(
        client = client,
        forceSkipped = forceSkipped,
        cache = cache,
        failedUrls = failedUrls,
        clubsResolvedDb = clubsResolvedDb,
        clubsResolvedApi = clubsResolvedApi,
        playersResolvedDb = playersResolvedDb,
        playersResolvedApi = playersResolvedApi,
        playersMismatched = playersMismatched,
        playersSkippedNew = playersSkippedNew,
        clubsSkippedNew = clubsSkippedNew,
        newTournamentRefPlayerIds = newTournamentRefPlayerIds,
        playerMatchesUnchanged = playerMatchesUnchanged,
        playerTournamentsUnchanged = playerTournamentsUnchanged,
        clubMatchesUnchanged = clubMatchesUnchanged
      )
  }

}
