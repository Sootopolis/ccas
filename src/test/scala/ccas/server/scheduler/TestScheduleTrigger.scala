package ccas.server.scheduler

import zio.test.{assertTrue, Spec, ZIOSpecDefault}

/** Pure tests for the 5-field unix -> 6-field cron4s normalisation and the cron/timezone validators. */
object TestScheduleTrigger extends ZIOSpecDefault {

  override def spec: Spec[Any, Any] = suite("TestScheduleTrigger")(
    test("normalise prepends a seconds field and maps unix day wildcards onto cron4s's `?` rule") {
      assertTrue(
        ScheduleTrigger.normalise("0 9 * * *") == Right("0 0 9 * * ?"),       // every day  -> blank the dow
        ScheduleTrigger.normalise("0 15 * * MON") == Right("0 0 15 ? * MON"), // weekday    -> blank the dom
        ScheduleTrigger.normalise("0 9 1 * *") == Right("0 0 9 1 * ?")        // day-of-month -> blank the dow
      )
    },
    test("normalise trusts a `?` the user typed directly") {
      assertTrue(ScheduleTrigger.normalise("0 15 ? * MON") == Right("0 0 15 ? * MON"))
    },
    test("normalise rejects the wrong number of fields") {
      assertTrue(
        ScheduleTrigger.normalise("0 9 * *").isLeft,
        ScheduleTrigger.normalise("0 9 * * * *").isLeft
      )
    },
    test("normalise rejects restricting both day-of-month and day-of-week") {
      assertTrue(ScheduleTrigger.normalise("0 9 1 * MON").isLeft)
    },
    test("validateCron returns the normalised 6-field string for a valid cron") {
      assertTrue(
        ScheduleTrigger.validateCron("0 9 * * *") == Right("0 0 9 * * ?"),
        ScheduleTrigger.validateCron("*/15 * * * *") == Right("0 */15 * * * ?")
      )
    },
    test("validateCron rejects an out-of-range field") {
      assertTrue(ScheduleTrigger.validateCron("99 9 * * *").isLeft)
    },
    test("validateZone accepts an IANA zone and rejects garbage") {
      assertTrue(
        ScheduleTrigger.validateZone("Europe/London").isRight,
        ScheduleTrigger.validateZone("UTC").isRight,
        ScheduleTrigger.validateZone("Mars/Phobos").isLeft
      )
    }
  )
}
