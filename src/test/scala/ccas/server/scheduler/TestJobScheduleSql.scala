package ccas.server.scheduler

import java.time.{Duration, Instant, LocalDateTime, ZoneOffset}

import com.augustnagro.magnum.sql
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault}

import ccas.analysis.tables.{Club, ManagedClub}
import ccas.api.misc.subtypes.{ClubId, ClubSlug}
import ccas.server.ServerTables
import ccas.server.jobs.JobKind
import ccas.utils.config.Settings
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient}
import ccas.utils.sql.PostgresClient.connectZIO

object TestJobScheduleSql extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = suite("TestJobScheduleSql")(
    testInsertAndSelectId,
    testSelectAll,
    testSelectEnabledFiltersDisabled,
    testUpdateLastRunAt,
    testUpdateAllFields,
    testUpdatePartialFields,
    testUpdateNoFields,
    testUpdateSetParamsToNull,
    testDelete,
    testSecondForClubRefused,
    testSecondClublessRefused,
    testCreateTableAddsClublessRule,
    testCronRoundTrip,
    testCheckRejectsMismatchedShape,
    testSeedGlobalInsertsRow,
    testSeedGlobalIdempotent,
    testSeedGlobalPreservesExisting,
    testSeedPerClubInsertsRow,
    testSeedPerClubIdempotent,
    testSeedPerClubDistinctClubs,
    testSeedPerClubRespectsEnabled,
    testSeedPerClubPreservesExisting,
    testEnsureTablesSeedsManagedOnly,
    testDeleteByClubRemovesAllKinds,
    testDeleteByClubLeavesOtherClubs,
    testDeleteByClubLeavesGlobalRows
  ).provideShared(
    FreshSchemaLayer(schema = "test_job_schedule", onInit = ServerTables.ensureTables),
    Settings.live
  ) @@ TestAspect.sequential

  private object Times {
    val t0: Instant = LocalDateTime.of(2025, 6, 1, 0, 0).toInstant(ZoneOffset.UTC)
    val t1: Instant = t0.plus(Duration.ofDays(1))
  }

  private val clubIdA = ClubId(200)
  private val clubIdB = ClubId(201)

  private val deleteAll = for {
    _ <- connectZIO(sql"DELETE FROM managed_club".update.run())
    _ <- connectZIO(sql"DELETE FROM job_schedule".update.run())
    _ <- Club.upsert(Club(clubIdA, Times.t0, ClubSlug("club-a"), "Club A", None, None, None))
    _ <- Club.upsert(Club(clubIdB, Times.t0, ClubSlug("club-b"), "Club B", None, None, None))
  } yield ()

  // --- Tests ---

  private def testInsertAndSelectId = test("insert returns generated id and selectId retrieves") {
    val schedule =
      JobSchedule.interval(
        id = 0L,
        kind = JobKind.Recruitment,
        clubIdOption = Some(clubIdA),
        params = Some("p=1"),
        intervalHours = 24,
        enabled = true,
        lastRunAt = None
      )
    for {
      _      <- deleteAll
      id     <- JobSchedule.insert(schedule)
      result <- JobSchedule.selectId(id)
    } yield assertTrue(
      id > 0L,
      result.isDefined,
      result.get.id == id,
      result.get.kind == JobKind.Recruitment,
      result.get.clubIdOption.contains(clubIdA),
      result.get.params.contains("p=1"),
      result.get.intervalHours.contains(24),
      result.get.enabled,
      result.get.lastRunAt.isEmpty
    )
  }

  private def testSelectAll = test("selectAll returns all schedules") {
    val s1 = JobSchedule.interval(
      id = 0L,
      kind = JobKind.Recruitment,
      clubIdOption = Some(clubIdA),
      params = None,
      intervalHours = 12,
      enabled = true,
      lastRunAt = None
    )
    val s2 = JobSchedule.interval(
      id = 0L,
      kind = JobKind.Membership,
      clubIdOption = Some(clubIdB),
      params = None,
      intervalHours = 24,
      enabled = true,
      lastRunAt = None
    )
    for {
      _   <- deleteAll
      _   <- JobSchedule.insert(s1)
      _   <- JobSchedule.insert(s2)
      all <- JobSchedule.selectAll
    } yield assertTrue(all.size == 2)
  }

  private def testSelectEnabledFiltersDisabled = test("selectEnabled filters disabled") {
    val enabled = JobSchedule.interval(
      id = 0L,
      kind = JobKind.Recruitment,
      clubIdOption = Some(clubIdA),
      params = None,
      intervalHours = 12,
      enabled = true,
      lastRunAt = None
    )
    val disabled = JobSchedule.interval(
      id = 0L,
      kind = JobKind.Membership,
      clubIdOption = Some(clubIdB),
      params = None,
      intervalHours = 24,
      enabled = false,
      lastRunAt = None
    )
    for {
      _      <- deleteAll
      _      <- JobSchedule.insert(enabled)
      _      <- JobSchedule.insert(disabled)
      result <- JobSchedule.selectEnabled
    } yield assertTrue(
      result.size == 1,
      result.head.kind == JobKind.Recruitment
    )
  }

  private def testUpdateLastRunAt = test("updateLastRunAt sets timestamp") {
    val schedule = JobSchedule.interval(
      id = 0L,
      kind = JobKind.Recruitment,
      clubIdOption = Some(clubIdA),
      params = None,
      intervalHours = 12,
      enabled = true,
      lastRunAt = None
    )
    for {
      _      <- deleteAll
      id     <- JobSchedule.insert(schedule)
      _      <- JobSchedule.updateLastRunAt(id, Times.t0)
      result <- JobSchedule.selectId(id)
    } yield assertTrue(result.get.lastRunAt.contains(Times.t0))
  }

  private def testUpdateAllFields = test("update with all optional fields") {
    val schedule = JobSchedule.interval(
      id = 0L,
      kind = JobKind.Recruitment,
      clubIdOption = Some(clubIdA),
      params = None,
      intervalHours = 12,
      enabled = true,
      lastRunAt = None
    )
    for {
      _      <- deleteAll
      id     <- JobSchedule.insert(schedule)
      _      <- JobSchedule.update(id, Some(48), None, None, None, Some(false), Some(Some("new-params")))
      result <- JobSchedule.selectId(id)
    } yield assertTrue(
      result.get.intervalHours.contains(48),
      !result.get.enabled,
      result.get.params.contains("new-params")
    )
  }

  private def testUpdatePartialFields = test("update with partial fields") {
    val schedule =
      JobSchedule.interval(
        id = 0L,
        kind = JobKind.Recruitment,
        clubIdOption = Some(clubIdA),
        params = Some("original"),
        intervalHours = 12,
        enabled = true,
        lastRunAt = None
      )
    for {
      _      <- deleteAll
      id     <- JobSchedule.insert(schedule)
      _      <- JobSchedule.update(id, Some(48), None, None, None, None, None)
      result <- JobSchedule.selectId(id)
    } yield assertTrue(
      result.get.intervalHours.contains(48),
      result.get.enabled,
      result.get.params.contains("original")
    )
  }

  private def testUpdateNoFields = test("update with no fields is a no-op") {
    val schedule = JobSchedule.interval(
      id = 0L,
      kind = JobKind.Recruitment,
      clubIdOption = Some(clubIdA),
      params = None,
      intervalHours = 12,
      enabled = true,
      lastRunAt = None
    )
    for {
      _      <- deleteAll
      id     <- JobSchedule.insert(schedule)
      _      <- JobSchedule.update(id, None, None, None, None, None, None)
      result <- JobSchedule.selectId(id)
    } yield assertTrue(
      result.get.intervalHours.contains(12),
      result.get.enabled
    )
  }

  private def testUpdateSetParamsToNull = test("update can set params to null via Some(None)") {
    val schedule =
      JobSchedule.interval(
        id = 0L,
        kind = JobKind.Recruitment,
        clubIdOption = Some(clubIdA),
        params = Some("original"),
        intervalHours = 12,
        enabled = true,
        lastRunAt = None
      )
    for {
      _      <- deleteAll
      id     <- JobSchedule.insert(schedule)
      _      <- JobSchedule.update(id, None, None, None, None, None, Some(None))
      result <- JobSchedule.selectId(id)
    } yield assertTrue(
      result.get.params.isEmpty,
      result.get.intervalHours.contains(12),
      result.get.enabled
    )
  }

  private def testDelete = test("delete removes the schedule") {
    val schedule = JobSchedule.interval(
      id = 0L,
      kind = JobKind.Recruitment,
      clubIdOption = Some(clubIdA),
      params = None,
      intervalHours = 12,
      enabled = true,
      lastRunAt = None
    )
    for {
      _      <- deleteAll
      id     <- JobSchedule.insert(schedule)
      _      <- JobSchedule.delete(id)
      result <- JobSchedule.selectId(id)
    } yield assertTrue(result.isEmpty)
  }

  private def every24h(kind: JobKind, clubIdOption: Option[ClubId]): JobSchedule =
    JobSchedule.interval(
      id = 0L,
      kind = kind,
      clubIdOption = clubIdOption,
      params = None,
      intervalHours = 24,
      enabled = true,
      lastRunAt = None
    )

  private def insertTwice(schedule: JobSchedule) =
    for {
      _      <- JobSchedule.insert(schedule)
      second <- JobSchedule.insert(schedule).either
      rows   <- JobSchedule.selectAll
    } yield assertTrue(second.left.exists(PostgresClient.isUniqueViolation), rows.size == 1)

  private def testSecondForClubRefused =
    test("a second schedule of one kind and club is refused as a unique violation") {
      deleteAll *> insertTwice(every24h(JobKind.Recruitment, Some(clubIdA)))
    }

  private def testSecondClublessRefused =
    test("a second clubless schedule of one kind is refused as a unique violation") {
      deleteAll *> insertTwice(every24h(JobKind.ClubData, None))
    }

  // As a database made before #552 gets it, at its next boot.
  private def testCreateTableAddsClublessRule =
    test("createTable adds the clubless rule to a table made without it") {
      for {
        _      <- deleteAll
        _      <- connectZIO(sql"DROP INDEX idx_job_schedule_clubless_unique".update.run())
        _      <- JobSchedule.createTable
        result <- insertTwice(every24h(JobKind.ClubData, None))
      } yield result
    }

  private def testCronRoundTrip = test("cron schedule round-trips through insert/selectId and decodes its trigger") {
    val sched = JobSchedule.cron(
      id = 0L,
      kind = JobKind.MatchRef,
      clubIdOption = None,
      params = None,
      cronExpr = "0 0 9 ? * MON",
      timezone = "Europe/London",
      misfire = MisfirePolicy.CatchUp,
      enabled = true,
      lastRunAt = Some(Times.t0)
    )
    for {
      _      <- deleteAll
      id     <- JobSchedule.insert(sched)
      result <- JobSchedule.selectId(id)
    } yield assertTrue(
      result.isDefined,
      result.get.triggerType == TriggerType.Cron,
      result.get.cronExpr.contains("0 0 9 ? * MON"),
      result.get.timezone.contains("Europe/London"),
      result.get.misfirePolicy.contains(MisfirePolicy.CatchUp),
      result.get.intervalHours.isEmpty,
      result.get.trigger.isInstanceOf[ScheduleTrigger.Cron]
    )
  }

  private def testCheckRejectsMismatchedShape =
    test("trigger-shape CHECK rejects an interval row carrying cron columns") {
      // Raw apply (not the smart ctors) deliberately violates the trigger-shape invariant.
      val bad = JobSchedule(
        id = 0L,
        kind = JobKind.MatchRef,
        clubIdOption = None,
        params = None,
        triggerType = TriggerType.Interval,
        intervalHours = Some[Short](24),
        cronExpr = Some("0 0 9 ? * MON"),
        timezone = Some("UTC"),
        misfirePolicy = Some(MisfirePolicy.Skip),
        enabled = true,
        lastRunAt = None
      )
      for {
        _      <- deleteAll
        result <- JobSchedule.insert(bad).exit
      } yield assertTrue(!result.isSuccess)
    }

  private def globalRows(kind: JobKind) =
    JobSchedule.selectAll.map(_.filter(s => s.kind == kind && s.clubIdOption.isEmpty))

  private def testSeedGlobalInsertsRow = test("seedGlobalIfAbsent inserts a global (club_id NULL) row") {
    for {
      _ <- deleteAll
      inserted <- JobSchedule.seedGlobalIfAbsent(
        ScheduleSeed(kind = JobKind.MatchRef, intervalHours = 24, enabled = true)
      )
      rows <- globalRows(JobKind.MatchRef)
    } yield assertTrue(
      inserted == 1,
      rows.size == 1,
      rows.head.clubIdOption.isEmpty,
      rows.head.intervalHours.contains(24),
      rows.head.enabled,
      rows.head.lastRunAt.isEmpty
    )
  }

  private def testSeedGlobalIdempotent = test("seedGlobalIfAbsent is a no-op on re-seed") {
    for {
      _      <- deleteAll
      first  <- JobSchedule.seedGlobalIfAbsent(ScheduleSeed(kind = JobKind.ClubData, intervalHours = 6, enabled = true))
      second <- JobSchedule.seedGlobalIfAbsent(ScheduleSeed(kind = JobKind.ClubData, intervalHours = 6, enabled = true))
      rows   <- globalRows(JobKind.ClubData)
    } yield assertTrue(first == 1, second == 0, rows.size == 1)
  }

  private def testSeedGlobalPreservesExisting =
    test("seedGlobalIfAbsent leaves a hand-disabled global row untouched") {
      val existing = JobSchedule.interval(
        id = 0L,
        kind = JobKind.MatchRef,
        clubIdOption = None,
        params = None,
        intervalHours = 99,
        enabled = false,
        lastRunAt = None
      )
      for {
        _ <- deleteAll
        _ <- JobSchedule.insert(existing)
        n <- JobSchedule.seedGlobalIfAbsent(ScheduleSeed(kind = JobKind.MatchRef, intervalHours = 24, enabled = true))
        rows <- globalRows(JobKind.MatchRef)
      } yield assertTrue(
        n == 0,
        rows.size == 1,
        rows.head.intervalHours.contains(99),
        !rows.head.enabled
      )
    }

  private def perClubRows(kind: JobKind, clubId: ClubId) =
    JobSchedule.selectAll.map(_.filter(s => s.kind == kind && s.clubIdOption.contains(clubId)))

  private def testSeedPerClubInsertsRow = test("seedPerClubIfAbsent inserts a per-club (club_id non-NULL) row") {
    for {
      _ <- deleteAll
      inserted <- JobSchedule.seedPerClubIfAbsent(
        clubIdA,
        ScheduleSeed(kind = JobKind.History, intervalHours = 24, enabled = true)
      )
      rows <- perClubRows(JobKind.History, clubIdA)
    } yield assertTrue(
      inserted == 1,
      rows.size == 1,
      rows.head.clubIdOption.contains(clubIdA),
      rows.head.intervalHours.contains(24),
      rows.head.enabled,
      rows.head.params.isEmpty,
      rows.head.lastRunAt.isEmpty
    )
  }

  private def testSeedPerClubIdempotent = test("seedPerClubIfAbsent is a no-op on re-seed") {
    for {
      _ <- deleteAll
      first <- JobSchedule.seedPerClubIfAbsent(
        clubIdA,
        ScheduleSeed(kind = JobKind.History, intervalHours = 24, enabled = true)
      )
      second <- JobSchedule.seedPerClubIfAbsent(
        clubIdA,
        ScheduleSeed(kind = JobKind.History, intervalHours = 24, enabled = true)
      )
      rows <- perClubRows(JobKind.History, clubIdA)
    } yield assertTrue(first == 1, second == 0, rows.size == 1)
  }

  private def testSeedPerClubDistinctClubs = test("seedPerClubIfAbsent seeds one row per club, not globally") {
    for {
      _ <- deleteAll
      a <- JobSchedule.seedPerClubIfAbsent(
        clubIdA,
        ScheduleSeed(kind = JobKind.History, intervalHours = 24, enabled = true)
      )
      b <- JobSchedule.seedPerClubIfAbsent(
        clubIdB,
        ScheduleSeed(kind = JobKind.History, intervalHours = 24, enabled = true)
      )
      ra <- perClubRows(JobKind.History, clubIdA)
      rb <- perClubRows(JobKind.History, clubIdB)
    } yield assertTrue(a == 1, b == 1, ra.size == 1, rb.size == 1)
  }

  private def testSeedPerClubRespectsEnabled = test("seedPerClubIfAbsent honours the enabled flag") {
    for {
      _ <- deleteAll
      _ <- JobSchedule.seedPerClubIfAbsent(
        clubIdA,
        ScheduleSeed(kind = JobKind.History, intervalHours = 24, enabled = false)
      )
      rows <- perClubRows(JobKind.History, clubIdA)
      en   <- JobSchedule.selectEnabled
    } yield assertTrue(
      rows.size == 1,
      !rows.head.enabled,
      !en.exists(s => s.kind == JobKind.History && s.clubIdOption.contains(clubIdA))
    )
  }

  private def testSeedPerClubPreservesExisting =
    test("seedPerClubIfAbsent leaves an existing edited per-club row untouched") {
      val existing = JobSchedule.interval(
        id = 0L,
        kind = JobKind.History,
        clubIdOption = Some(clubIdA),
        params = None,
        intervalHours = 99,
        enabled = false,
        lastRunAt = None
      )
      for {
        _ <- deleteAll
        _ <- JobSchedule.insert(existing)
        n <- JobSchedule.seedPerClubIfAbsent(
          clubIdA,
          ScheduleSeed(kind = JobKind.History, intervalHours = 24, enabled = true)
        )
        rows <- perClubRows(JobKind.History, clubIdA)
      } yield assertTrue(
        n == 0,
        rows.size == 1,
        rows.head.intervalHours.contains(99),
        !rows.head.enabled
      )
    }

  private def testDeleteByClubRemovesAllKinds =
    test("deleteByClub removes all per-club rows for the club (any kind)") {
      for {
        _ <- deleteAll
        _ <- JobSchedule.seedPerClubIfAbsent(
          clubIdA,
          ScheduleSeed(kind = JobKind.History, intervalHours = 24, enabled = true)
        )
        _ <- JobSchedule.seedPerClubIfAbsent(
          clubIdA,
          ScheduleSeed(kind = JobKind.Membership, intervalHours = 24, enabled = true)
        )
        n   <- JobSchedule.deleteByClub(clubIdA)
        all <- JobSchedule.selectAll
      } yield assertTrue(n == 2, !all.exists(_.clubIdOption.contains(clubIdA)))
    }

  private def testDeleteByClubLeavesOtherClubs =
    test("deleteByClub leaves other clubs' rows untouched") {
      for {
        _ <- deleteAll
        _ <- JobSchedule.seedPerClubIfAbsent(
          clubIdA,
          ScheduleSeed(kind = JobKind.History, intervalHours = 24, enabled = true)
        )
        _ <- JobSchedule.seedPerClubIfAbsent(
          clubIdB,
          ScheduleSeed(kind = JobKind.History, intervalHours = 24, enabled = true)
        )
        n  <- JobSchedule.deleteByClub(clubIdA)
        ra <- perClubRows(JobKind.History, clubIdA)
        rb <- perClubRows(JobKind.History, clubIdB)
      } yield assertTrue(n == 1, ra.isEmpty, rb.size == 1)
    }

  private def testDeleteByClubLeavesGlobalRows =
    test("deleteByClub leaves global (club_id NULL) rows untouched") {
      for {
        _ <- deleteAll
        _ <- JobSchedule.seedPerClubIfAbsent(
          clubIdA,
          ScheduleSeed(kind = JobKind.History, intervalHours = 24, enabled = true)
        )
        _  <- JobSchedule.seedGlobalIfAbsent(ScheduleSeed(kind = JobKind.MatchRef, intervalHours = 24, enabled = true))
        n  <- JobSchedule.deleteByClub(clubIdA)
        ra <- perClubRows(JobKind.History, clubIdA)
        glob <- globalRows(JobKind.MatchRef)
      } yield assertTrue(n == 1, ra.isEmpty, glob.size == 1)
    }

  private def testEnsureTablesSeedsManagedOnly =
    test("ensureTables seeds History+Membership for managed clubs only") {
      for {
        _  <- deleteAll
        _  <- ManagedClub.markManaged(clubIdA, Times.t0)
        _  <- ServerTables.ensureTables
        ha <- perClubRows(JobKind.History, clubIdA)
        ma <- perClubRows(JobKind.Membership, clubIdA)
        hb <- perClubRows(JobKind.History, clubIdB)
        mb <- perClubRows(JobKind.Membership, clubIdB)
      } yield assertTrue(ha.size == 1, ma.size == 1, hb.isEmpty, mb.isEmpty)
    }
}
