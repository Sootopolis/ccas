package ccas.analysis.apps

import java.sql.SQLException

import zio.{RIO, Task, UIO, ZIO}
import zio.json.{jsonDiscriminator, jsonField, jsonHintNames, DeriveJsonCodec, JsonCodec, SnakeCase}

import ccas.analysis.tables.{Club, ClubName}
import ccas.api.club.ApiClub
import ccas.api.misc.subtypes.{ClubId, ClubSlug}
import ccas.utils.client.{ChessComClient, HttpStatusException}
import ccas.utils.errors.{safeMessage, BadGatewayException}
import ccas.utils.json.JsonDecodingException
import ccas.utils.sql.PostgresClient

/** How a caller named the club it wants. The two are exclusive by construction: an id resolves rename-proof and a name
  * has to be looked up, and a caller that had both could disagree with itself — which is the one thing resolution must
  * never have to guess about (ADR 0016).
  */
@jsonDiscriminator("kind")
@jsonHintNames(SnakeCase)
enum ClubQuery {
  case ById(clubId: ClubId)
  case BySlug(slug: ClubSlug)

  /** The club as the caller named it, for a message they have to recognise. */
  def describe: String = this match {
    case ById(clubId) => s"#${ClubId.unwrap(clubId)}"
    case BySlug(slug) => ClubSlug.unwrap(slug)
  }
}

object ClubQuery {
  given JsonCodec[ClubQuery] = DeriveJsonCodec.gen
}

/** A club and the name it holds now — the only shape a job can be addressed to, since a club is reached upstream by
  * name and nothing else (ADR 0016).
  */
final case class NamedClub(clubId: ClubId, slug: ClubSlug) derives JsonCodec {

  /** How to name this club to a user who asked for it by some other name. */
  def display: String = ClubRef.of(this).display
}

/** A club resolution can only name, not act on: its id, and the name it holds now if it holds one. It holds none
  * once another club has taken that name and we have not yet seen what it answers to (ADR 0016).
  */
final case class ClubRef(clubId: ClubId, @jsonField("slug") slugOption: Option[ClubSlug]) derives JsonCodec {

  /** How to name this club to a user who asked for it by some other name: the id it will always answer to, plus the
    * name it holds now.
    */
  def display: String = {
    val current = slugOption.fold("no known name")(slug => s"now ${ClubSlug.unwrap(slug)}")
    s"#${ClubId.unwrap(clubId)} ($current)"
  }

  /** How to name this club on its own: the name it holds now, or its [[display]] when it holds none. */
  def label: String = slugOption.fold(display)(ClubSlug.unwrap)

  /** The club to act on, when it is one we can still name. */
  def namedOption: Option[NamedClub] = slugOption.map(NamedClub(clubId, _))
}

object ClubRef {
  def of(club: NamedClub): ClubRef = ClubRef(club.clubId, Some(club.slug))
}

/** The club Chess.com has under a name asked for, and how that name reaches it. Not stored by whoever found it, so it
  * may be one that nothing here can act on by id yet.
  */
final case class UpstreamClub(resolution: ClubResolution, apiClub: ApiClub)

/** How a club the CLI is targeting resolved: from local data ([[ClubResolution.resolve]]), then from Chess.com when
  * local data answered with history ([[ClubResolution.adjudicate]]). The lookup order and its rationale are in ADR
  * 0016. Club-scoped submit responses carry it as-is, so the CLI branches on the case rather than on a parallel status
  * field.
  *
  * [[NotLocal]] is deliberately not `NotFound`: a DB miss is not proof the club is gone from Chess.com, since it may
  * never have been ingested. Every case but [[Known]] says what was asked for, so a message built from it names
  * something the user recognises rather than whatever the club answers to now — as a [[ClubQuery]] for the miss either
  * lookup can end in, as the id for the one only an id can reach, and as the slug itself for the four only a name can.
  */
@jsonDiscriminator("kind")
@jsonHintNames(SnakeCase)
enum ClubResolution {
  case Known(club: NamedClub)
  case Renamed(club: NamedClub, requested: ClubSlug)
  case NotLocal(requested: ClubQuery)

  /** The club the id names holds no name we know of — another club took it, and we have not seen what this one
    * answers to now. Chess.com reaches a club by name alone, so there is nothing to ask it.
    */
  case Nameless(clubId: ClubId)

  /** A former name of the one club that held it ([[Renamed]]), which holds no name now ([[Nameless]]). */
  case RenamedNameless(clubId: ClubId, requested: ClubSlug)
  case Ambiguous(requested: ClubSlug, holders: List[ClubRef])

  /** Chess.com says `club` holds the requested name now, and it is not a club local history pointed at — the name
    * moved. The job runs against the holder; `previous` is who held it locally, which the CLI names in its note.
    */
  case Moved(club: NamedClub, requested: ClubSlug, previous: List[ClubRef])

  /** The one club this reached, whether or not it holds a name, or why it reached none: enough for an action that needs
    * only its id, such as unmanaging it, where [[runnable]] needs a name to fetch under.
    */
  def reached: Either[String, ClubRef] = this match {
    case Nameless(clubId)           => Right(ClubRef(clubId, None))
    case RenamedNameless(clubId, _) => Right(ClubRef(clubId, None))
    case _                          => runnable.map(ClubRef.of)
  }

  def reachedOption: Option[ClubRef] = reached.toOption

  /** That the club was reached by a name it does not hold, or none when the name was its own. */
  def nameChange: Option[String] = this match {
    case Renamed(club, requested) =>
      val current = ClubSlug.unwrap(club.slug)
      Some(s"'${ClubSlug.unwrap(requested)}' is a former name of '$current'; using '$current'")
    // Chess.com's answer wins, so say whose name this was here before acting on another club entirely (#254).
    case Moved(club, requested, previous) =>
      Some(
        s"'${ClubSlug.unwrap(requested)}' now belongs to club ${club.display} on Chess.com, not to " +
          s"${previous.map(_.display).mkString(", ")}; using the club that holds it"
      )
    // Only what needs no name acts on it, such as `club remove` (#385), and it names the club by id, which the
    // operator did not type.
    case RenamedNameless(clubId, requested) =>
      Some(
        s"'${ClubSlug.unwrap(requested)}' is a former name of club #${ClubId.unwrap(clubId)}, which holds none now"
      )
    case _ => None
  }

  /** The club a job should run against, or why the job must not run. */
  def runnable: Either[String, NamedClub] = this match {
    case Known(club)         => Right(club)
    case Renamed(club, _)    => Right(club)
    case Moved(club, _, _)   => Right(club)
    case NotLocal(requested) => Left(s"Club not found: ${requested.describe}")
    case Nameless(clubId) =>
      Left(
        s"Club #${ClubId.unwrap(clubId)} can't be reached — it has lost its name to another club, and the server " +
          "hasn't seen what it is called now"
      )
    case RenamedNameless(clubId, requested) =>
      Left(
        s"Club ${ClubSlug.unwrap(requested)} can't be reached — #${ClubId.unwrap(clubId)}, the club that held that " +
          "name, has since lost its name to another club, and the server hasn't seen what it is called now"
      )
    case Ambiguous(requested, holders) =>
      val candidates = holders.map(_.display).mkString(", ")
      Left(
        s"Club ${ClubSlug.unwrap(requested)} is ambiguous — no club holds that name now, and it was held by " +
          s"$candidates; name the one you meant with --club-id <id>"
      )
  }
}

object ClubResolution {
  given JsonCodec[ClubResolution] = DeriveJsonCodec.gen

  /** An id resolves straight through, rename-proof; a name asks who holds it now, and only on a miss who ever held it
    * (ADR 0016). Local-only: no Chess.com request.
    */
  def resolve(query: ClubQuery): ZIO[PostgresClient, SQLException, ClubResolution] =
    query match {
      case ClubQuery.ById(clubId) =>
        ClubName.selectCurrentName(clubId).flatMap {
          case Some(slug) => ZIO.succeed(Known(NamedClub(clubId, slug)))
          case None       => Club.selectId(clubId).map(_.fold(NotLocal(query))(_ => Nameless(clubId)))
        }
      case ClubQuery.BySlug(slug) =>
        ClubName.selectCurrentHolder(slug).flatMap {
          case Some(holder) => ZIO.succeed(Known(NamedClub(holder.clubId, slug)))
          case None         => fromFormer(slug)
        }
    }

  // Nobody holds the name now, so each club that ever held it is reported by the name it holds instead — which it may
  // have lost the same way, leaving it nameable only by id.
  private def fromFormer(requested: ClubSlug): ZIO[PostgresClient, SQLException, ClubResolution] =
    for {
      clubIds <- ClubName.selectHolders(requested)
      names   <- ClubName.selectCurrentNames(clubIds)
      holders = clubIds.map(clubId => ClubRef(clubId, names.get(clubId)))
    } yield holders match {
      case Nil           => NotLocal(ClubQuery.BySlug(requested))
      case holder :: Nil => holder.namedOption.fold(RenamedNameless(holder.clubId, requested))(Renamed(_, requested))
      case several       => Ambiguous(requested, several)
    }

  /** Asks Chess.com who holds the requested name when [[resolve]] answered out of history — one former holder
    * ([[Renamed]], [[RenamedNameless]]) or several ([[Ambiguous]]). Whoever holds it now wins, known to us or not, and
    * is persisted, so the name resolves locally from here on; a reported 404 means nobody holds it and the local
    * answer stands (#254, #274).
    *
    * Every other case is returned untouched and fires no request: [[Known]] is already current, [[NotLocal]] is a name
    * we have never seen, which only [[findUnseen]] asks about, and a [[Nameless]] club was named by an id, which
    * Chess.com cannot be asked about.
    *
    * A failed request degrades to the local answer: adjudication refines a usable answer rather than producing one, so
    * an unreachable Chess.com must not fail the submit. An outage stops the caller, as everywhere; a route keeps the
    * local answer through one (`ClubRequest.resolve`).
    */
  def adjudicate(client: ChessComClient, resolution: ClubResolution): RIO[PostgresClient, ClubResolution] =
    historical(resolution) match {
      case None => ZIO.succeed(resolution)
      case Some((requested, previous)) =>
        askHolder(client, requested, previous)
          .flatMap {
            case None           => ZIO.succeed(resolution)
            case Some(upstream) => Club.upsert(Club.fromApi(upstream.apiClub)).as(upstream.resolution)
          }
          .catchAll(keepingLocal(requested, _).as(resolution))
    }

  /** The question [[adjudicate]] asks, without storing the answer, and asked of a [[Known]] name as well: a club can
    * have taken it since we last looked. `None` where the local answer stands, a failed request included. `query` is
    * what `resolution` answered, since a club known by its id has no name to ask about.
    */
  def currentHolder(client: ChessComClient, query: ClubQuery, resolution: ClubResolution): UIO[Option[UpstreamClub]] = {
    val askedOption = (query, resolution) match {
      // Without its name here, which it has lost if another club turns out to hold it.
      case (ClubQuery.BySlug(requested), Known(club)) => Some((requested, List(ClubRef(club.clubId, None))))
      case _                                          => historical(resolution)
    }
    askedOption match {
      case None => ZIO.none
      case Some((requested, previous)) =>
        askHolder(client, requested, previous).catchAll(keepingLocal(requested, _).as(None))
    }
  }

  private def askHolder(
    client: ChessComClient,
    requested: ClubSlug,
    previous: List[ClubRef]
  ): Task[Option[UpstreamClub]] =
    ApiClub
      .getOptional(client, requested)
      .map(_.map(apiClub => UpstreamClub(fromHolder(apiClub, requested, previous), apiClub)))

  private def keepingLocal(requested: ClubSlug, error: Throwable): UIO[Unit] =
    ZIO.logWarning(s"  Upstream check for '$requested' failed, keeping the local answer: ${error.safeMessage}")

  /** The answer a job that names a club acts on: local reach first, then Chess.com for a name only local history
    * knows. A route keeps the local answer through an outage as well, so it pairs the two in `ClubRequest.resolve`.
    */
  def resolveAndAdjudicate(client: ChessComClient, query: ClubQuery): RIO[PostgresClient, ClubResolution] =
    resolve(query).flatMap(adjudicate(client, _))

  /** Asks Chess.com for the club behind a name no club here has held ([[NotLocal]]), storing nothing. `None` when it
    * reports no such club, and for any other resolution, which sends no request. For bringing a club in and nothing
    * else: elsewhere, refusing an unseen name is what stops a misspelt one acting on a stranger's club (ADR 0016).
    *
    * There is no local answer to fall back on, so a request that fails says so, as a [[BadGatewayException]], rather
    * than reading as not found.
    */
  def findUnseen(client: ChessComClient, resolution: ClubResolution): Task[Option[UpstreamClub]] =
    resolution match {
      case NotLocal(ClubQuery.BySlug(requested)) =>
        ApiClub
          .getOptional(client, requested)
          .mapBoth(
            unanswered(requested, _),
            _.map(apiClub => UpstreamClub(answering(holderOf(apiClub), requested), apiClub))
          )
      case _ => ZIO.none
    }

  // Only what the fetch itself can fail with: a database error keeps its own class, and so its generic answer.
  private def unanswered(requested: ClubSlug, error: Throwable): Throwable = {
    def saying(problem: String) =
      BadGatewayException(
        s"couldn't tell from Chess.com whether '$requested' is a club: $problem; nothing was added, try again later"
      )
    error match {
      case e: HttpStatusException   => saying(e.safeMessage)
      case e: JsonDecodingException => saying(s"unreadable answer, ${e.safeMessage}")
      case e                        => e
    }
  }

  /** The requested name and who local history says held it, for the three answers worth adjudicating. */
  private def historical(resolution: ClubResolution): Option[(ClubSlug, List[ClubRef])] =
    resolution match {
      case Renamed(club, requested)           => Some((requested, List(ClubRef.of(club))))
      case RenamedNameless(clubId, requested) => Some((requested, List(ClubRef(clubId, None))))
      case Ambiguous(requested, holders)      => Some((requested, holders))
      case _                                  => None
    }

  private def holderOf(apiClub: ApiClub): NamedClub = NamedClub(apiClub.clubId, apiClub.canonicalSlug)

  // A holder local history passed over is `Moved` — the same job, but the CLI says the name changed hands. The rest is
  // the club we meant.
  private def fromHolder(apiClub: ApiClub, requested: ClubSlug, previous: List[ClubRef]): ClubResolution = {
    val holder = holderOf(apiClub)
    if (previous.exists(_.clubId == holder.clubId)) { answering(holder, requested) }
    else { Moved(holder, requested, previous) }
  }

  // The club meant answers under its canonical slug, so it is `Known` only if that is the name asked for: Chess.com can
  // answer a request under a name it has normalised away, still a former name to whoever typed it.
  private def answering(holder: NamedClub, requested: ClubSlug): ClubResolution =
    if (holder.slug == requested) { Known(holder) }
    else { Renamed(holder, requested) }
}
