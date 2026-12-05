package ccas.analysis.apps.ref

import java.time.Instant
import java.time.temporal.ChronoUnit

import com.augustnagro.magnum.DbCodec
import zio.{Promise, Ref, UIO, ZIO}
import zio.http.URL

import ccas.analysis.tables.{MatchKey, RefSkipReason}
import ccas.api.clubmatch.TeamMatchTeams
import ccas.api.misc.subtypes.{ClubId, ClubSlug, PlayerId, TournamentSlug, Username}
import ccas.utils.client.{ChessComClient, ReportedNotFound}
import ccas.utils.errors.safeMessage

private[ref] object RefUtils {

  final case class UnresolvedPlayer(playerId: PlayerId, username: Username) derives DbCodec
  final case class UnresolvedClub(clubId: ClubId, slug: ClubSlug) derives DbCodec
  final case class TournamentRefPlayer(playerId: PlayerId, username: Username, tournamentSlug: TournamentSlug)
      derives DbCodec

  enum ResolveResult {
    case Resolved
    case NotFound   // had candidates, tried them, none worked
    case NoData     // API returned empty candidate list
    case SkipPlayer // player ID mismatch — don't try more matches/tournaments
  }

  object RetryWindows {
    val NoData: Long           = 14 // days
    val NotFound: Long         = 30
    val IdMismatch: Long       = 90
    val ResolutionFailed: Long = 7
    val ApiError: Long         = 3

    private def cutoff(reason: RefSkipReason, now: Instant): Instant = {
      val days = reason match {
        case RefSkipReason.NoData           => NoData
        case RefSkipReason.NotFound         => NotFound
        case RefSkipReason.IdMismatch       => IdMismatch
        case RefSkipReason.ResolutionFailed => ResolutionFailed
        case RefSkipReason.ApiError         => ApiError
      }
      now.minus(days, ChronoUnit.DAYS)
    }

    case class Cutoffs(
      noData: Instant,
      notFound: Instant,
      idMismatch: Instant,
      resolutionFailed: Instant,
      apiError: Instant
    )

    def allCutoffs(now: Instant): Cutoffs = Cutoffs(
      noData = cutoff(RefSkipReason.NoData, now),
      notFound = cutoff(RefSkipReason.NotFound, now),
      idMismatch = cutoff(RefSkipReason.IdMismatch, now),
      resolutionFailed = cutoff(RefSkipReason.ResolutionFailed, now),
      apiError = cutoff(RefSkipReason.ApiError, now)
    )
  }

  /** `forceSkipped` retries a subject skipped before even when its listing is unchanged since. */
  class RefContext(
    val client: ChessComClient,
    val forceSkipped: Boolean,
    val cache: Ref[Map[MatchKey, Promise[Throwable, Either[ReportedNotFound, TeamMatchTeams]]]],
    val failedUrls: Ref[Set[String]],
    val clubsResolvedDb: Ref[Int],
    val clubsResolvedApi: Ref[Int],
    val playersResolvedDb: Ref[Int],
    val playersResolvedApi: Ref[Int],
    val playersMismatched: Ref[Int],
    val playersSkippedNew: Ref[Int],
    val clubsSkippedNew: Ref[Int],
    val newTournamentRefPlayerIds: Ref[Set[PlayerId]],
    val playerMatchesUnchanged: Ref[Int],
    val playerTournamentsUnchanged: Ref[Int],
    val clubMatchesUnchanged: Ref[Int]
  ) {
    def isFailedUrl(url: URL): UIO[Boolean] = failedUrls.get.map(_.contains(url.encode))

    /** Logs the first failure of `url` only: players who share a match all wait on the one fetch of it. */
    def recordFailedUrl(url: URL, error: Throwable): UIO[Unit] =
      ZIO.whenZIODiscard(failedUrls.modify(urls => (!urls.contains(url.encode), urls + url.encode))) {
        ZIO.logWarning(s"  Could not fetch ${url.encode}: ${error.safeMessage}")
      }
  }

  object RefContext {
    def make(client: ChessComClient, forceSkipped: Boolean): UIO[RefContext] =
      for {
        cache             <- Ref.make(Map.empty[MatchKey, Promise[Throwable, Either[ReportedNotFound, TeamMatchTeams]]])
        failedUrls        <- Ref.make(Set.empty[String])
        clubsResolvedDb   <- Ref.make(0)
        clubsResolvedApi  <- Ref.make(0)
        playersResolvedDb <- Ref.make(0)
        playersResolvedApi         <- Ref.make(0)
        playersMismatched          <- Ref.make(0)
        playersSkippedNew          <- Ref.make(0)
        clubsSkippedNew            <- Ref.make(0)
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
