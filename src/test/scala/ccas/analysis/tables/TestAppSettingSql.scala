package ccas.analysis.tables

import com.augustnagro.magnum.sql
import zio.ZIO
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault}

import ccas.utils.sql.FreshSchemaLayer
import ccas.utils.sql.PostgresClient.connectZIO

object TestAppSettingSql extends ZIOSpecDefault {

  import AppSetting.Key
  import AppSetting.Key.CacheRetentionDays

  // Each DB test wipes first, so tests are order-independent; sequential keeps the shared table race-free.
  override def spec: Spec[Any, Throwable] = suite("TestAppSettingSql")(
    testKeysUniqueAndDefaultsRoundTrip,
    testEachKeyRefusesOutsideItsRange,
    testGetMissingReturnsDefault,
    testSetThenGetRoundTrips,
    testSetOverridesDefault,
    testGetUnparseableFallsBackToDefault,
    testSetParsedStoresCanonicalForm,
    testSetParsedRefusesAndStoresNothing,
    testUnsetRemovesAnyKeysRow,
    testUnknownRowsReturnsOnlyUndeclaredKeys
  ).provideShared(
    FreshSchemaLayer(schema = "test_app_setting", onInit = AppSetting.createTable.unit)
  ) @@ TestAspect.sequential

  // Pure guard (no DB): every key must have its own name, and every key's codec must round-trip its own default —
  // else get would store-then-reject a setting and silently fall back.
  private def testKeysUniqueAndDefaultsRoundTrip =
    test("every key has a unique name and its codec round-trips its default") {
      assertTrue(Key.names.distinct == Key.names, Key.values.forall(k => roundTrips(k)))
    }

  // A retention window of 0 or less puts the sweep's cutoff at or past now, so it would delete everything on every
  // pass, and one of millions of days puts it before any timestamp Postgres stores, so every pass fails. A progress
  // interval under 16 ms would busy-loop the sampler, and one of minutes would leave a bar looking hung.
  private def testEachKeyRefusesOutsideItsRange =
    test(
      "a retention window outside 1 to a million days, and a progress interval outside 16 ms to a minute, do not parse"
    ) {
      val ranges = Map(
        Key.CacheRetentionDays            -> (1, 1000000),
        Key.FetchFailureRetentionDays     -> (1, 1000000),
        Key.JobLogRetentionDays           -> (1, 1000000),
        Key.ProgressRefreshIntervalMillis -> (16, 60000)
      )
      assertTrue(
        ranges.keySet == Key.values.toSet,
        ranges.forall { case (k, (min, max)) =>
          List(min - 1, max + 1).forall(n => k.parse(n.toString).isEmpty) &&
          List(min, max).forall(n => k.parse(n.toString).contains(n))
        }
      )
    }

  private def testGetMissingReturnsDefault = test("get returns the compiled default when the row is absent") {
    for {
      _ <- wipe
      v <- AppSetting.get(CacheRetentionDays)
    } yield assertTrue(v == CacheRetentionDays.default)
  }

  private def testSetThenGetRoundTrips = test("setParsed then get round-trips a value") {
    for {
      _ <- wipe
      _ <- AppSetting.setParsed(CacheRetentionDays, "14")
      v <- AppSetting.get(CacheRetentionDays)
    } yield assertTrue(v == 14)
  }

  private def testSetOverridesDefault = test("a stored value overrides the compiled default") {
    for {
      _ <- wipe
      _ <- AppSetting.setParsed(CacheRetentionDays, "3")
      v <- AppSetting.get(CacheRetentionDays)
    } yield assertTrue(v == 3, CacheRetentionDays.default != 3)
  }

  private def testGetUnparseableFallsBackToDefault =
    test("get falls back to the default when the stored value is unparseable or below the key's minimum") {
      for {
        _ <- wipe
        read <- ZIO.foreach(List("not-a-number", "0")) { raw =>
          writeRaw(CacheRetentionDays.key, raw) *> AppSetting.get(CacheRetentionDays)
        }
      } yield assertTrue(read == List(CacheRetentionDays.default, CacheRetentionDays.default))
    }

  private def testSetParsedStoresCanonicalForm =
    test("setParsed stores a value in its key's canonical form") {
      for {
        _      <- wipe
        stored <- AppSetting.setParsed(CacheRetentionDays, "030")
        rows   <- AppSetting.rows
      } yield assertTrue(stored.contains(1), rows == List(AppSetting(CacheRetentionDays.key, "30")))
    }

  private def testSetParsedRefusesAndStoresNothing =
    test("setParsed refuses a value its key does not parse, and stores nothing") {
      for {
        _       <- wipe
        _       <- writeRaw(CacheRetentionDays.key, "14")
        refused <- ZIO.foreach(List("abc", "0", ""))(AppSetting.setParsed(CacheRetentionDays, _))
        rows    <- AppSetting.rows
      } yield assertTrue(refused.forall(_.isEmpty), rows == List(AppSetting(CacheRetentionDays.key, "14")))
    }

  private def testUnsetRemovesAnyKeysRow =
    test("unset removes the stored row under any key, and removes nothing when there is none") {
      for {
        _        <- wipe
        _        <- writeRaw(CacheRetentionDays.key, "14")
        _        <- writeRaw("cache_retention_day", "14")
        known    <- AppSetting.unset(CacheRetentionDays.key)
        unknown  <- AppSetting.unset("cache_retention_day")
        again    <- AppSetting.unset(CacheRetentionDays.key)
        rows     <- AppSetting.rows
        afterVal <- AppSetting.get(CacheRetentionDays)
      } yield assertTrue(
        known == 1,
        unknown == 1,
        again == 0,
        rows.isEmpty,
        afterVal == CacheRetentionDays.default
      )
    }

  private def testUnknownRowsReturnsOnlyUndeclaredKeys =
    test("unknownRows returns a row whose key no setting declares, and leaves out every known key's row") {
      for {
        _       <- wipe
        _       <- ZIO.foreachDiscard(Key.values)(k => writeRaw(k.key, k.renderedDefault))
        _       <- writeRaw("cache_retention_day", "14")
        unknown <- AppSetting.unknownRows
      } yield assertTrue(unknown == List(AppSetting("cache_retention_day", "14")))
    }

  private def roundTrips[A](k: Key[A]): Boolean = k.parse(k.renderedDefault).contains(k.default)

  private val wipe = connectZIO(sql"DELETE FROM app_setting".update.run())

  // Write a raw (possibly invalid or unknown) row directly, to reach the paths get and set cannot.
  private def writeRaw(key: String, value: String) =
    connectZIO {
      sql"""INSERT INTO app_setting (key, value) VALUES ($key, $value)
            ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value""".update.run()
    }
}
