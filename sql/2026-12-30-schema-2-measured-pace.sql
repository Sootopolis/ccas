-- #763, ADR 0043: a refusal sets the request pace, in place of a ladder of permit tiers. Takes schema 1 to 2.
-- Safe to run twice while the copies below exist. Once they are dropped, a second run fails and changes nothing.
--
-- `client_stats` and `client_config` are first copied whole, to `client_stats_schema_1` and `client_config_schema_1`,
-- so that the new pacing can be compared with the old on the figures it no longer keeps. No code reads the copies. The
-- trial of the new pacing ends by dropping them, and with them the way back below.
--
-- Order, against one database: stop the server (an older binary writes the dropped columns), run this script, re-stage
-- the launcher, boot. Then remove the retired CHESS_COM_API_* settings, which `ccas config list` shows under "Other
-- keys". Only CHESS_COM_API_RECOVERY_TIERS has a successor: its last figure is CHESS_COM_API_MAX_IN_FLIGHT now.
--
-- Run: psql -v ON_ERROR_STOP=1 -f sql/2026-12-30-schema-2-measured-pace.sql <database>
--
-- The way back, for an older binary. Sessions and settings from since the migration get the old defaults:
--
--   BEGIN;
--   DO $$ BEGIN
--     IF NOT EXISTS (SELECT 1 FROM schema_version WHERE version IN (1, 2)) THEN
--       RAISE EXCEPTION 'this way back takes schema 2 to 1';
--     END IF;
--   END $$;
--   ALTER TABLE client_config
--     ADD COLUMN recovery_tiers            INTEGER[],
--     ADD COLUMN ema_tau_ms                BIGINT NOT NULL DEFAULT 500,
--     ADD COLUMN cooldown_secs             INT NOT NULL DEFAULT 15,
--     ADD COLUMN cf_cooldown_secs          INT NOT NULL DEFAULT 30,
--     ADD COLUMN min_tier_observation_secs INT NOT NULL DEFAULT 10,
--     ADD COLUMN failure_window_size       INT NOT NULL DEFAULT 40,
--     ADD COLUMN failure_threshold         DOUBLE PRECISION NOT NULL DEFAULT 0.1,
--     ADD COLUMN min_sample_size           INT NOT NULL DEFAULT 15,
--     ADD COLUMN retry_base_secs           INT NOT NULL DEFAULT 1,
--     ADD COLUMN cf_retry_secs             INT NOT NULL DEFAULT 10,
--     ADD COLUMN max_cf_retries            INT NOT NULL DEFAULT 2;
--   UPDATE client_config SET recovery_tiers = ARRAY[max_in_flight];
--   UPDATE client_config c SET
--     recovery_tiers = o.recovery_tiers, ema_tau_ms = o.ema_tau_ms, cooldown_secs = o.cooldown_secs,
--     cf_cooldown_secs = o.cf_cooldown_secs, min_tier_observation_secs = o.min_tier_observation_secs,
--     failure_window_size = o.failure_window_size, failure_threshold = o.failure_threshold,
--     min_sample_size = o.min_sample_size, retry_base_secs = o.retry_base_secs, cf_retry_secs = o.cf_retry_secs,
--     max_cf_retries = o.max_cf_retries
--   FROM client_config_schema_1 o WHERE o.config_id = c.config_id;
--   ALTER TABLE client_config
--     ALTER COLUMN recovery_tiers SET NOT NULL,
--     ALTER COLUMN ema_tau_ms DROP DEFAULT,
--     ALTER COLUMN cooldown_secs DROP DEFAULT,
--     ALTER COLUMN cf_cooldown_secs DROP DEFAULT,
--     ALTER COLUMN min_tier_observation_secs DROP DEFAULT,
--     ALTER COLUMN failure_window_size DROP DEFAULT,
--     ALTER COLUMN failure_threshold DROP DEFAULT,
--     ALTER COLUMN min_sample_size DROP DEFAULT,
--     ALTER COLUMN retry_base_secs DROP DEFAULT,
--     ALTER COLUMN cf_retry_secs DROP DEFAULT,
--     ALTER COLUMN max_cf_retries DROP DEFAULT,
--     DROP COLUMN max_in_flight,
--     DROP COLUMN pace_hold_mins,
--     DROP COLUMN max_block_mins,
--     DROP COLUMN serial_after_refusals;
--   ALTER TABLE client_stats RENAME COLUMN spacing_wait_ms TO ema_delay_ms;
--   ALTER TABLE client_stats
--     ADD COLUMN attempts_by_tier     TEXT NOT NULL DEFAULT '',
--     ADD COLUMN errors429_by_tier    TEXT NOT NULL DEFAULT '',
--     ADD COLUMN errors_cf403_by_tier TEXT NOT NULL DEFAULT '',
--     DROP COLUMN one_at_a_time_ms,
--     DROP COLUMN allowed_per_minute,
--     DROP COLUMN spacing_ms,
--     DROP COLUMN paced_at;
--   UPDATE client_stats s SET
--     attempts_by_tier = o.attempts_by_tier, errors429_by_tier = o.errors429_by_tier,
--     errors_cf403_by_tier = o.errors_cf403_by_tier
--   FROM client_stats_schema_1 o WHERE o.session_id = s.session_id;
--   ALTER TABLE client_stats
--     ALTER COLUMN attempts_by_tier DROP DEFAULT,
--     ALTER COLUMN errors429_by_tier DROP DEFAULT,
--     ALTER COLUMN errors_cf403_by_tier DROP DEFAULT;
--   DROP TABLE client_stats_schema_1, client_config_schema_1;
--   UPDATE schema_version SET version = 1;
--   COMMIT;

BEGIN;

DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM schema_version WHERE version IN (1, 2)) THEN
    RAISE EXCEPTION 'this migration takes schema 1 to 2';
  END IF;
END $$;

-- On a second run the copies exist, and the tables no longer hold what they were taken for.
CREATE TABLE IF NOT EXISTS client_stats_schema_1 AS TABLE client_stats;
CREATE TABLE IF NOT EXISTS client_config_schema_1 AS TABLE client_config;

-- The three settings that are new read 0 on the rows of older sessions, which ran without them.
ALTER TABLE client_config
  ADD COLUMN IF NOT EXISTS max_in_flight         INT,
  ADD COLUMN IF NOT EXISTS pace_hold_mins        INT NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS max_block_mins        INT NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS serial_after_refusals INT NOT NULL DEFAULT 0;

-- The top of the ladder was the most requests in flight.
UPDATE client_config c SET max_in_flight = o.recovery_tiers[cardinality(o.recovery_tiers)]
FROM client_config_schema_1 o
WHERE o.config_id = c.config_id AND c.max_in_flight IS NULL;

ALTER TABLE client_config
  ALTER COLUMN max_in_flight SET NOT NULL,
  ALTER COLUMN pace_hold_mins DROP DEFAULT,
  ALTER COLUMN max_block_mins DROP DEFAULT,
  ALTER COLUMN serial_after_refusals DROP DEFAULT,
  DROP COLUMN IF EXISTS recovery_tiers,
  DROP COLUMN IF EXISTS ema_tau_ms,
  DROP COLUMN IF EXISTS cooldown_secs,
  DROP COLUMN IF EXISTS cf_cooldown_secs,
  DROP COLUMN IF EXISTS min_tier_observation_secs,
  DROP COLUMN IF EXISTS failure_window_size,
  DROP COLUMN IF EXISTS failure_threshold,
  DROP COLUMN IF EXISTS min_sample_size,
  DROP COLUMN IF EXISTS retry_base_secs,
  DROP COLUMN IF EXISTS cf_retry_secs,
  DROP COLUMN IF EXISTS max_cf_retries;

DO $$ BEGIN
  IF EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = current_schema() AND table_name = 'client_stats' AND column_name = 'ema_delay_ms'
  ) THEN
    ALTER TABLE client_stats RENAME COLUMN ema_delay_ms TO spacing_wait_ms;
  END IF;
END $$;

ALTER TABLE client_stats
  ADD COLUMN IF NOT EXISTS one_at_a_time_ms BIGINT NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS allowed_per_minute INT,
  ADD COLUMN IF NOT EXISTS spacing_ms BIGINT,
  ADD COLUMN IF NOT EXISTS paced_at TIMESTAMPTZ,
  DROP COLUMN IF EXISTS attempts_by_tier,
  DROP COLUMN IF EXISTS errors429_by_tier,
  DROP COLUMN IF EXISTS errors_cf403_by_tier;
ALTER TABLE client_stats ALTER COLUMN one_at_a_time_ms DROP DEFAULT;

UPDATE schema_version SET version = 2;

COMMIT;
