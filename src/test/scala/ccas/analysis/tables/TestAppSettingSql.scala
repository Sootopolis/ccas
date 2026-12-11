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
    testGetMissingReturnsDefault,
    testSetThenGetRoundTrips,
    testSetOverridesDefault,
    testGetUnparseableFallsBackToDefault,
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

  private def testGetMissingReturnsDefault = test("get returns the compiled default when the row is absent") {
    for {
      _ <- wipe
      v <- AppSetting.get(CacheRetentionDays)
    } yield assertTrue(v == CacheRetentionDays.default)
  }

  private def testSetThenGetRoundTrips = test("set then get round-trips a typed value") {
    for {
      _ <- wipe
      _ <- AppSetting.set(CacheRetentionDays, 14)
      v <- AppSetting.get(CacheRetentionDays)
    } yield assertTrue(v == 14)
  }

  private def testSetOverridesDefault = test("a stored value overrides the compiled default") {
    for {
      _ <- wipe
      _ <- AppSetting.set(CacheRetentionDays, 3)
      v <- AppSetting.get(CacheRetentionDays)
    } yield assertTrue(v == 3, CacheRetentionDays.default != 3)
  }

  private def testGetUnparseableFallsBackToDefault =
    test("get falls back to the default when the stored value is unparseable") {
      for {
        _ <- wipe
        _ <- writeRaw(CacheRetentionDays.key, "not-a-number")
        v <- AppSetting.get(CacheRetentionDays)
      } yield assertTrue(v == CacheRetentionDays.default)
    }

  private def testUnknownRowsReturnsOnlyUndeclaredKeys =
    test("unknownRows returns a row whose key no setting declares, and leaves out every known key's row") {
      for {
        _       <- wipe
        _       <- ZIO.foreachDiscard(Key.values)(k => writeRaw(k.key, k.render(k.default)))
        _       <- writeRaw("cache_retention_day", "14")
        unknown <- AppSetting.unknownRows
      } yield assertTrue(unknown == List(AppSetting("cache_retention_day", "14")))
    }

  private def roundTrips[A](k: Key[A]): Boolean = k.parse(k.render(k.default)).contains(k.default)

  private val wipe = connectZIO(sql"DELETE FROM app_setting".update.run())

  // Write a raw (possibly invalid or unknown) row directly, to reach the paths get and set cannot.
  private def writeRaw(key: String, value: String) =
    connectZIO {
      sql"""INSERT INTO app_setting (key, value) VALUES ($key, $value)
            ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value""".update.run()
    }
}
