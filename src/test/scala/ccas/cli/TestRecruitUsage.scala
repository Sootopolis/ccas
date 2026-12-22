package ccas.cli

import zio.test.{assertTrue, Spec, ZIOSpecDefault}

/** Pins the `recruit` flag combinations refused before anything reaches the server. */
object TestRecruitUsage extends ZIOSpecDefault {

  override def spec: Spec[Any, Nothing] = suite("TestRecruitUsage")(
    test("a run id without --report is refused, since it would launch a fresh scout instead") {
      val refused =
        Dispatcher.recruitUsageError(report = false, runIdOption = Some(42), club = ClubChoice(None, None))
      assertTrue(refused.isDefined)
    },
    test("a run id beside --club or --club-id is refused rather than silently overriding the club") {
      assertTrue(
        Dispatcher
          .recruitUsageError(
            report = true,
            runIdOption = Some(42),
            club = ClubChoice(Some("team-alpha"), None)
          )
          .isDefined,
        Dispatcher.recruitUsageError(
          report = true,
          runIdOption = Some(42),
          club = ClubChoice(None, Some(621L))
        ).isDefined
      )
    },
    test("a report names its run or its club, and a scout takes a club, without complaint") {
      assertTrue(
        Dispatcher.recruitUsageError(
          report = true,
          runIdOption = Some(42),
          club = ClubChoice(None, None)
        ).isEmpty,
        Dispatcher
          .recruitUsageError(report = true, runIdOption = None, club = ClubChoice(Some("team-alpha"), None))
          .isEmpty,
        Dispatcher.recruitUsageError(
          report = false,
          runIdOption = None,
          club = ClubChoice(None, Some(621L))
        ).isEmpty
      )
    }
  )
}
