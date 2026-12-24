package ccas.analysis.apps.recruitment

import java.nio.file.Files

import zio.{durationInt, ZIO}
import zio.json.{EncoderOps, JsonDecoder}
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault}

import ccas.analysis.apps.NamedClub
import ccas.analysis.apps.recruitment.RecruitmentTestSupport.*
import ccas.analysis.tables.*
import ccas.api.misc.subtypes.Elo
import ccas.utils.errors.BadRequestException
import ccas.utils.sql.FreshSchemaLayer

object TestRecruitmentCriteriaApp extends ZIOSpecDefault {

  private val club = NamedClub(clubId, clubSlug)

  override def spec: Spec[Any, Throwable] = suite("TestRecruitmentCriteriaApp")(
    testSetInsertsCriteriaAndAlias,
    testSetVersioning,
    testSetDedupUnchanged,
    testSetStoresALongWait,
    testSetRejectsInvalid,
    testSetRejectsLongAlias,
    testValidateRejectsBadRanges,
    testRulesNameSettings,
    testDiffLinesNewAndChanges,
    testCriteriaSpecRoundTrip,
    testLoadFromJsonMissingFile,
    testLoadFromJsonInvalidPath
  ).provideShared(
    FreshSchemaLayer(schema = "test_recruitment_criteria", onInit = Tables.ensureTables)
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock

  private def testSetInsertsCriteriaAndAlias = test("set inserts criteria and a newest-wins alias row") {
    val criteria = makeCriteria(excludeFormerMembers = true)
    for {
      _        <- seedDb
      id       <- RecruitmentCriteriaApp.set(club, "default", criteria)
      aliasRow <- RecruitmentAlias.selectLatest(clubId, "default")
      stored   <- RecruitmentCriteria.selectId(id)
    } yield assertTrue(
      aliasRow.exists(_.criteriaId == id),
      stored.exists(_.criteriaId == id),
      stored.exists(_.excludeFormerMembers)
    )
  }

  private def testSetVersioning =
    test("second set creates a new criteria row; alias resolves to the newest") {
      for {
        _        <- seedDb
        id1      <- RecruitmentCriteriaApp.set(club, "default", makeCriteria(daysSinceRejected = Some(10)))
        _        <- ZIO.sleep(5.millis) // distinct `since` so the composite PK doesn't collide
        id2      <- RecruitmentCriteriaApp.set(club, "default", makeCriteria(daysSinceRejected = Some(20)))
        latest   <- RecruitmentAlias.selectLatest(clubId, "default")
        distinct <- RecruitmentAlias.selectClub(clubId).map(_.size)
        criteria <- ZIO.foreach(latest)(row => RecruitmentCriteria.selectId(row.criteriaId)).map(_.flatten)
      } yield assertTrue(
        id1 != id2,
        latest.exists(_.criteriaId == id2),
        distinct == 1,
        criteria.exists(_.daysSinceRejected.contains(20))
      )
    }

  private def testSetDedupUnchanged =
    test("set with unchanged criteria reuses the existing version, no new row") {
      val criteria = makeCriteria(daysSinceRejected = Some(30))
      for {
        _        <- seedDb
        id1      <- RecruitmentCriteriaApp.set(club, "default", criteria)
        _        <- ZIO.sleep(5.millis)
        id2      <- RecruitmentCriteriaApp.set(club, "default", criteria)
        distinct <- RecruitmentAlias.selectClub(clubId).map(_.size)
      } yield assertTrue(id1 == id2, distinct == 1)
    }

  private def testSetStoresALongWait = test("a wait of more than 180 days is stored as set") {
    val criteria = makeCriteria(daysSinceRejected = Some(366)).copy(daysSinceLastInvited = Some(365))
    for {
      _      <- seedDb
      id     <- RecruitmentCriteriaApp.set(club, "default", criteria)
      stored <- RecruitmentCriteria.selectId(id)
    } yield assertTrue(
      stored.exists(_.daysSinceLastInvited.contains(365)),
      stored.exists(_.daysSinceRejected.contains(366))
    )
  }

  private def testSetRejectsInvalid = test("set rejects invalid criteria with BadRequestException") {
    val bad = makeCriteria().copy(dailyMinScoreRate = Some(2.0))
    for {
      _      <- seedDb
      result <- RecruitmentCriteriaApp.set(club, "default", bad).either
    } yield assertTrue(result.left.exists(_.isInstanceOf[BadRequestException]))
  }

  private def testValidateRejectsBadRanges = test("validate rejects inverted and out-of-range fields") {
    val badElo     = makeCriteria().copy(dailyMinElo = Some(Elo(2000)), dailyMaxElo = Some(Elo(1000)))
    val badRate    = makeCriteria().copy(dailyMinScoreRate = Some(1.5))
    val badOngoing = makeCriteria().copy(dailyMinOngoingGames = Some(10), dailyMaxOngoingGames = Some(5))
    val good       = makeCriteria().copy(dailyMinElo = Some(Elo(1000)), dailyMaxElo = Some(Elo(2000)))
    assertTrue(
      badElo.validate.isLeft,
      badRate.validate.isLeft,
      badOngoing.validate.isLeft,
      good.validate.isRight
    )
  }

  // A rule is checked at the prompt that asks for its setting, so one whose setting is no field would never be.
  private def testRulesNameSettings = test("every rule names a setting of the criteria, and validate reports each") {
    val negative = Some(-1)
    val breaksEveryRule = makeCriteria().copy(
      minDaysSinceRegistration = negative,
      daysSinceLastInvited = negative,
      daysSinceRejected = negative,
      maxClubs = negative,
      avoidAdminMinClubSize = negative,
      dailyMinGamesFinished = negative,
      dailyMinTmGamesFinished = negative,
      dailyMaxHoursPerMove = negative,
      dailyMinOngoingGames = negative,
      dailyMaxOngoingGames = Some(-2),
      dailyMinOngoingTeamMatches = negative,
      dailyMinScoreRate = Some(2.0),
      dailyMaxScoreRate = Some(1.5),
      dailyMaxTimeoutPercent = Some(150.0),
      dailyMaxTmTimeoutPercent = Some(150.0),
      dailyMinElo = Some(Elo(2000)),
      dailyMaxElo = Some(Elo(1000))
    )
    val settings = breaksEveryRule.productElementNames.toSet
    val messages = RecruitmentCriteria.Rules.map(_.check(breaksEveryRule))
    assertTrue(
      RecruitmentCriteria.Rules.forall(rule => settings.contains(rule.setting)),
      messages.forall(_.isDefined),
      breaksEveryRule.validate == Left(messages.flatten.mkString("; "))
    )
  }

  private def testSetRejectsLongAlias = test("set rejects an alias longer than MaxAliasLength") {
    val tooLong = "x" * (RecruitmentCriteriaApp.MaxAliasLength + 1)
    for {
      _      <- seedDb
      result <- RecruitmentCriteriaApp.set(club, tooLong, makeCriteria()).either
    } yield assertTrue(result.left.exists(_.isInstanceOf[BadRequestException]))
  }

  private def testDiffLinesNewAndChanges =
    test("diffLines: (new criteria) when no prior; labelled lines when changed") {
      val before      = makeCriteria(daysSinceRejected = Some(10), excludeFormerMembers = false)
      val after       = makeCriteria(daysSinceRejected = Some(20), excludeFormerMembers = true)
      val newLines    = RecruitmentCriteriaApp.diffLines(None, after, _.toString)
      val changeLines = RecruitmentCriteriaApp.diffLines(Some(before), after, _.toString)
      val unchanged   = RecruitmentCriteriaApp.diffLines(Some(after), after, _.toString)
      assertTrue(
        newLines == List("(new criteria)"),
        changeLines.exists(_.startsWith("daysSinceRejected: 10 → 20")),
        changeLines.exists(_.startsWith("excludeFormerMembers: false → true")),
        changeLines.size == 2,
        unchanged.isEmpty
      )
    }

  private def testCriteriaSpecRoundTrip =
    test("CriteriaSpec round-trips JSON and is identity over RecruitmentCriteria") {
      val criteria = RecruitmentCriteria.defaultDaily
      val spec     = CriteriaSpec.fromCriteria(criteria)
      val decoded  = JsonDecoder[CriteriaSpec].decodeJson(spec.toJson)
      assertTrue(
        decoded == Right(spec),
        spec.toCriteria == criteria
      )
    }

  // A real NoSuchFileException, whose message is only the path, whoever runs the tests.
  private def testLoadFromJsonMissingFile =
    test("a criteria file that doesn't exist is named once in the error") {
      for {
        dir <- ZIO.attemptBlocking(Files.createTempDirectory("ccas-criteria"))
        path = dir.resolve("crit.json")
        loaded <- RecruitmentCriteriaApp.loadFromJson(path.toString).either
        _      <- ZIO.attemptBlocking(Files.delete(dir))
      } yield assertTrue(loaded.left.map(_.getMessage) == Left(s"cannot read $path: No such file or directory"))
    }

  // A NUL is the one character a Unix path can't hold, so `Path.of` itself fails.
  private def testLoadFromJsonInvalidPath =
    test("a criteria path the OS can't name is a bad request, not a crash") {
      RecruitmentCriteriaApp.loadFromJson("crit\u0000.json").either.map { loaded =>
        assertTrue(loaded.left.exists(_.isInstanceOf[BadRequestException]))
      }
    }
}
