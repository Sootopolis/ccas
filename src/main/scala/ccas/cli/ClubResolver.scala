package ccas.cli

import zio.*

import ccas.analysis.apps.{ClubQuery, ClubRef}
import ccas.api.misc.subtypes.{ClubId, ClubSlug}
import ccas.cli.config.CurrentClubRef

/** A club a command is targeting: how the server should look it up, and what to call it until it answers. `--club-id`,
  * a `current_club` that knows its club's id and the `--all` managed expansion send the stable id, which resolves
  * whatever the club has since been renamed to (#176, #255); a typed `--club <slug>` and a bare-slug `current_club` send
  * the name. The label is only ever for display: the name last seen where there is one, being friendlier than `#<id>`.
  */
final case class ClubTarget(query: ClubQuery, label: String)

object ClubTarget {

  /** A club named by its id, which is all the label can say until the server answers with a name. */
  def byId(clubId: ClubId): ClubTarget = {
    val query = ClubQuery.ById(clubId)
    ClubTarget(query, query.describe)
  }

  /** A club the server has just listed, addressed by its id so a name that changes hands before the submit can't
    * redirect it, and labelled as `club list` shows it.
    */
  def of(club: ClubRef): ClubTarget = ClubTarget(ClubQuery.ById(club.clubId), club.label)
}

/** The club a command names by option, as typed: `--club`, `--club-id`, either or neither. */
final case class ClubChoice(slugOption: Option[String], clubIdOption: Option[Long])

/** The clubs a multi-club command names by option, as typed: `--club a,b`, `--club-id` and `--all`. */
final case class ClubsChoice(slugs: List[String], clubIdOption: Option[Long], all: Boolean)

/** Resolves a command's club target(s) from the parsed request and the config's `current_club`. Pure and free of the
  * HTTP client (the `--all` expansion is injected as a `fetchManaged` thunk), so it is testable without a server.
  *
  * Precedence — single-club: `--club` > `current_club` > usage error. Multi-club: `--all` (every managed club) or
  * `--club a,b` > `current_club` > usage error. A failure carries exit code 2.
  *
  * Naming a club two ways is refused, `--club-id` included: the two can disagree, and neither the CLI nor the server
  * must have to pick (ADR 0016). So is a blank `--club`, which is what `--club "$X"` becomes with `X` unset: read as one
  * left out, it would act on a club the operator did not name (#568).
  *
  * Some commands name a club without falling back to `current_club`: `schedule add`, whose job kinds don't all take a
  * club ([[optional]]), `admin club-data`, which takes none to mean every known club ([[named]]), and `club add` /
  * `remove` / `show`, whose club is the operand ([[operand]]).
  */
object ClubResolver {

  val NoClubError =
    "no club specified: pass --club <slug> or set a current club with `ccas use-club <slug>`"
  val NoManagedError    = "no managed clubs; add one with `ccas club add`"
  val BothError         = "--all and --club are mutually exclusive; pass one or the other"
  val ClubIdError       = "--club-id and --club are mutually exclusive; the id already names the club"
  val ClubIdAllError    = "--club-id names one club; pass it on its own, not with --all"
  val NoOperandError    = "no club specified: pass its slug or --club-id <id>"
  val OperandIdError    = "a slug and --club-id are mutually exclusive; the id already names the club"
  val BlankOperandError = "the slug beside --club-id is blank; leave it out to go by the id"

  def single(choice: ClubChoice, currentClubOption: Option[String]): IO[CliError, ClubTarget] =
    optional(choice).someOrElseZIO(currentTarget(currentClubOption))

  def optional(choice: ClubChoice): IO[CliError, Option[ClubTarget]] =
    named(choice.slugOption.toList, choice.clubIdOption).map(_.map(_.head))

  def named(explicit: List[String], clubIdOption: Option[Long]): IO[CliError, Option[NonEmptyChunk[ClubTarget]]] =
    slugs("--club", explicit).flatMap { read =>
      (NonEmptyChunk.fromIterableOption(read), clubIdOption) match {
        case (Some(_), Some(_))  => ZIO.fail(CliError(ClubIdError, 2))
        case (Some(slugs), None) => ZIO.some(slugs.map(bySlug))
        case (None, Some(id))    => ZIO.some(NonEmptyChunk.single(ClubTarget.byId(ClubId(id))))
        case (None, None)        => ZIO.none
      }
    }

  def operand(slugOption: Option[String], clubIdOption: Option[Long]): IO[CliError, ClubTarget] =
    (slugOption, clubIdOption) match {
      case (Some(slug), Some(_)) if slug.trim.isEmpty => ZIO.fail(CliError(BlankOperandError, 2))
      case (Some(_), Some(_))                         => ZIO.fail(CliError(OperandIdError, 2))
      case (None, Some(id))                           => ZIO.succeed(ClubTarget.byId(ClubId(id)))
      case (Some(slug), None) if slug.trim.nonEmpty   => slugOf(slug).map(bySlug)
      case (_, None)                                  => ZIO.fail(CliError(NoOperandError, 2))
    }

  /** The slugs given to `option`, each by name or by its page's address. Fails if any is blank, saying whether that
    * leaves the option naming no club at all, or is the address of something else.
    */
  def slugs(option: String, typed: List[String]): IO[CliError, List[ClubSlug]] =
    refuseBlank(option, typed) *> ZIO.foreach(typed)(slugOf)

  private def slugOf(typed: String): IO[CliError, ClubSlug] =
    ZIO.fromEither(TypedName.club(typed)).mapError(CliError(_, 2))

  private def refuseBlank(option: String, slugs: List[String]): IO[CliError, Unit] = {
    val (blank, named) = slugs.partition(_.trim.isEmpty)
    val message =
      if (named.isEmpty) { s"$option names no club; pass a slug, or leave $option out" }
      else { s"$option has a blank name in its list; check the commas" }
    ZIO.whenDiscard(blank.nonEmpty)(ZIO.fail(CliError(message, 2)))
  }

  // Labels are the normalised name rather than the text as typed, so a `--club Team-Alpha` reads back the way every
  // other mention of the club does.
  private def bySlug(slug: ClubSlug): ClubTarget = ClubTarget(ClubQuery.BySlug(slug), ClubSlug.unwrap(slug))

  // A pointer that knows its club's id targets by id and keeps the stored slug as the label; one that doesn't is
  // nothing more than a name the user typed once.
  private def fromCurrent(raw: String): ClubTarget = {
    val ref = CurrentClubRef.parse(raw)
    // Trimmed here, since `ClubSlug.normalise` only lowercases.
    val slug = ClubSlug(ref.slug.trim)
    ref.clubIdOption match {
      case Some(clubId) => ClubTarget(ClubQuery.ById(clubId), ClubSlug.unwrap(slug))
      case None         => bySlug(slug)
    }
  }

  def multi(
    fetchManaged: => Task[List[ClubRef]],
    choice: ClubsChoice,
    currentClubOption: Option[String]
  ): Task[NonEmptyChunk[ClubTarget]] =
    slugs("--club", choice.slugs).flatMap { read =>
      (choice.clubIdOption, NonEmptyChunk.fromIterableOption(read)) match {
        case (Some(_), _) if choice.all    => ZIO.fail(CliError(ClubIdAllError, 2))
        case (Some(_), Some(_))            => ZIO.fail(CliError(ClubIdError, 2))
        case (Some(clubId), None)          => ZIO.succeed(NonEmptyChunk.single(ClubTarget.byId(ClubId(clubId))))
        case (None, Some(_)) if choice.all => ZIO.fail(CliError(BothError, 2))
        case (None, None) if choice.all    => fetchManaged.flatMap(managedTargets)
        case (None, Some(slugs))           => ZIO.succeed(slugs.map(bySlug))
        case (None, None)                  => currentTarget(currentClubOption).map(NonEmptyChunk.single)
      }
    }

  private def currentTarget(currentClubOption: Option[String]): IO[CliError, ClubTarget] =
    currentClubOption.map(_.trim).filter(_.nonEmpty) match {
      case Some(raw) => ZIO.succeed(fromCurrent(raw))
      case None      => ZIO.fail(CliError(NoClubError, 2))
    }

  private def managedTargets(clubs: List[ClubRef]): IO[CliError, NonEmptyChunk[ClubTarget]] =
    ZIO.fromOption(NonEmptyChunk.fromIterableOption(clubs.map(ClubTarget.of))).orElseFail(CliError(NoManagedError, 2))
}
