package ccas.cli

import zio.{Console, Task, UIO, ZIO}

import ccas.analysis.tables.RecruitmentCriteria
import ccas.api.misc.subtypes.{ClubId, ClubSlug, CountryCode, Elo}
import ccas.utils.YesNo

/** Asks for each recruitment criteria setting in turn, offering the current value, for
  * `ccas recruitment-criteria set`. Each answer is checked as it is given, by the rules the server saves by, and one it
  * would refuse is asked again rather than discovered after the last setting.
  */
private[cli] object CriteriaPrompts {

  /** How excluded clubs are named for the operator, and found from what the operator types: the server's answers.
    *
    * @param name the club's slug, or `#<id>` for one the server can't name
    * @param find the club a slug reaches, or why it reaches none
    * @param note tells the operator what names reached, once a line of them is taken
    */
  final case class ClubNames(
    name: ClubId => Task[String],
    find: ClubSlug => Task[Either[String, Reached]],
    note: List[String] => UIO[Unit]
  )

  /** The club a typed name excludes, and a note to show when that is not simply the club holding the name now. */
  final case class Reached(clubId: ClubId, noteOption: Option[String])

  /** How many club lookups go to the server at once. */
  val LookupParallelism = 8

  /** Prints `heading`, then asks for every setting, starting from `base`. */
  def criteria(heading: String, base: RecruitmentCriteria, clubs: ClubNames): Task[RecruitmentCriteria] =
    Console.printLine(heading) *>
      ZIO.foldLeft(steps(clubs))(base.copy(criteriaId = 0))((answered, step) => step(answered))

  // One per setting, in the order the criteria hold them: each offers the setting from the answers so far and writes
  // the operator's answer back into them, where the rules can see it beside every earlier one.
  private def steps(clubs: ClubNames): List[RecruitmentCriteria => Task[RecruitmentCriteria]] = List(
    c => promptCount("minDaysSinceRegistration", c.minDaysSinceRegistration)(v => c.copy(minDaysSinceRegistration = v)),
    c => promptCount("daysSinceLastInvited", c.daysSinceLastInvited)(v => c.copy(daysSinceLastInvited = v)),
    c => promptCount("daysSinceRejected", c.daysSinceRejected)(v => c.copy(daysSinceRejected = v)),
    c => promptBool("nationalityExclude", c.nationalityExclude).map(v => c.copy(nationalityExclude = v)),
    c => promptCountries("nationalityCountries", c.nationalityCountries).map(v => c.copy(nationalityCountries = v)),
    c => promptClubs("excludeClubs", c.excludeClubs, clubs).map(v => c.copy(excludeClubs = v)),
    c => promptCount("maxClubs", c.maxClubs)(v => c.copy(maxClubs = v)),
    c => promptBool("excludeSourceAdmins", c.excludeSourceAdmins).map(v => c.copy(excludeSourceAdmins = v)),
    c => promptCount("avoidAdminMinClubSize", c.avoidAdminMinClubSize)(v => c.copy(avoidAdminMinClubSize = v)),
    c => promptBool("excludeFormerMembers", c.excludeFormerMembers).map(v => c.copy(excludeFormerMembers = v)),
    c => promptElo("dailyMinElo", c.dailyMinElo)(v => c.copy(dailyMinElo = v)),
    c => promptElo("dailyMaxElo", c.dailyMaxElo)(v => c.copy(dailyMaxElo = v)),
    c => promptRate("dailyMinScoreRate", c.dailyMinScoreRate)(v => c.copy(dailyMinScoreRate = v)),
    c => promptRate("dailyMaxScoreRate", c.dailyMaxScoreRate)(v => c.copy(dailyMaxScoreRate = v)),
    c => promptCount("dailyMinGamesFinished", c.dailyMinGamesFinished)(v => c.copy(dailyMinGamesFinished = v)),
    c => promptCount("dailyMinTmGamesFinished", c.dailyMinTmGamesFinished)(v => c.copy(dailyMinTmGamesFinished = v)),
    c => promptRate("dailyMaxTimeoutPercent", c.dailyMaxTimeoutPercent)(v => c.copy(dailyMaxTimeoutPercent = v)),
    c => promptRate("dailyMaxTmTimeoutPercent", c.dailyMaxTmTimeoutPercent)(v => c.copy(dailyMaxTmTimeoutPercent = v)),
    c => promptCount("dailyMaxHoursPerMove", c.dailyMaxHoursPerMove)(v => c.copy(dailyMaxHoursPerMove = v)),
    c => promptCount("dailyMinOngoingGames", c.dailyMinOngoingGames)(v => c.copy(dailyMinOngoingGames = v)),
    c => promptCount("dailyMaxOngoingGames", c.dailyMaxOngoingGames)(v => c.copy(dailyMaxOngoingGames = v)),
    c =>
      promptCount("dailyMinOngoingTeamMatches", c.dailyMinOngoingTeamMatches) { v =>
        c.copy(dailyMinOngoingTeamMatches = v)
      }
  )

  private val Ended = "input ended before every setting was answered"

  private def ask[A](label: String)(answer: String => Task[Either[String, A]]): Task[A] =
    CliPrompt.ask(label, Ended)(answer)

  /** Asks until the answer parses and, written into the criteria by `fill`, breaks none of the
    * [[RecruitmentCriteria.Rules]] for `label`, a kept answer included: the max of a min/max pair is judged against the
    * min, which may have changed. The only prompt that checks them: a rule for a setting asked any other way fails
    * `TestRecruitmentCriteriaCommand`.
    */
  private def promptOpt[A](
    label: String,
    current: Option[A],
    show: A => String,
    parse: String => Either[String, A],
    fill: Option[A] => RecruitmentCriteria
  ): Task[RecruitmentCriteria] = {
    val shown = current.fold("none")(show)
    ask(s"$label [$shown] (Enter=keep, - =none): ") { typed =>
      val answer = typed match {
        case ""  => Right(current)
        case "-" => Right(None)
        case s   => parse(s).map(Some(_))
      }
      ZIO.succeed(answer.map(fill).flatMap(answered => answered.problemsAt(label).toLeft(answered)))
    }
  }

  /** A day or count setting: a whole number. */
  private def promptCount(label: String, current: Option[Int])(
    fill: Option[Int] => RecruitmentCriteria
  ): Task[RecruitmentCriteria] =
    promptOpt(label, current, _.toString, s => s.toIntOption.toRight(s"'$s' is not an integer"), fill)

  /** A rate or a percentage. */
  private def promptRate(label: String, current: Option[Double])(
    fill: Option[Double] => RecruitmentCriteria
  ): Task[RecruitmentCriteria] =
    promptOpt(label, current, _.toString, s => s.toDoubleOption.toRight(s"'$s' is not a number"), fill)

  private def promptElo(label: String, current: Option[Elo])(
    fill: Option[Elo] => RecruitmentCriteria
  ): Task[RecruitmentCriteria] =
    promptOpt(
      label = label,
      current = current,
      show = e => Elo.unwrap(e).toString,
      parse = s =>
        s.toIntOption.toRight(s"'$s' is not an integer").flatMap { i =>
          if (i < 0 || i > Short.MaxValue) Left(s"must be in [0, ${Short.MaxValue}] (got $i)")
          else Right(Elo(i.toShort))
        },
      fill = fill
    )

  // Shown as yes or no, as the recap shows a flag, since that is what it is answered with.
  private def promptBool(label: String, current: Boolean): Task[Boolean] = {
    val shown = if (current) { "yes" }
    else { "no" }
    val question = s"$label [$shown] (y/n, Enter=keep): "
    YesNo.askWith(question, current, CliPrompt.readLine, Console.print(_), ZIO.fail(CliError(Ended, 1)))
  }

  private def promptCountries(label: String, current: List[CountryCode]): Task[List[CountryCode]] =
    ask(s"$label [${current.map(_.value).mkString(",")}] (comma-separated codes, Enter=keep, - =empty): ") {
      case ""  => ZIO.right(current)
      case "-" => ZIO.right(Nil)
      case typed =>
        ZIO.succeed(commaSeparated(typed).flatMap(_.partitionMap(CountryCode.parse) match {
          case (Nil, codes)  => Right(codes.distinct)
          case (problems, _) => Left(problems.mkString("; "))
        }))
    }

  // A stray comma names nothing, and is no more a wish to empty the list than Enter is.
  private def commaSeparated(typed: String): Either[String, List[String]] =
    typed.split(',').map(_.trim).filter(_.nonEmpty).toList match {
      case Nil   => Left("enter at least one, or - for an empty list")
      case items => Right(items)
    }

  /** Clubs shown by slug, or as `#<id>` where the server can't name one, and taken in either form or by page URL. */
  private def promptClubs(label: String, current: List[ClubId], clubs: ClubNames): Task[List[ClubId]] =
    ZIO.foreachPar(current)(clubs.name).withParallelism(LookupParallelism).flatMap { shown =>
      ask(s"$label [${shown.mkString(",")}] (comma-separated slugs, page URLs or #ids, Enter=keep, - =empty): ") {
        case ""    => ZIO.right(current)
        case "-"   => ZIO.right(Nil)
        case typed => commaSeparated(typed).fold(ZIO.left(_), clubsNamed(_, clubs))
      }
    }

  // A line is taken whole or asked again whole, so a name's note is shown only once every name on it is found.
  private def clubsNamed(names: List[String], clubs: ClubNames): Task[Either[String, List[ClubId]]] =
    ZIO.foreachPar(names)(club(_, clubs)).withParallelism(LookupParallelism).flatMap { found =>
      found.partitionMap(identity) match {
        case (Nil, reached) => clubs.note(reached.flatMap(_.noteOption)).as(Right(reached.map(_.clubId).distinct))
        case (problems, _)  => ZIO.left(problems.mkString("; "))
      }
    }

  // `#<id>` is the club's identity and needs no server. Anything else is a slug or its page's address, found
  // through it, digits included, since a slug can be all digits.
  private def club(typed: String, clubs: ClubNames): Task[Either[String, Reached]] =
    if (typed.startsWith("#")) {
      ZIO.succeed(
        typed.drop(1).toLongOption.filter(_ > 0).map(id => Reached(ClubId(id), None)).toRight(
          s"'$typed' is not a club id"
        )
      )
    } else { TypedName.club(typed).fold(ZIO.left(_), clubs.find) }
}
