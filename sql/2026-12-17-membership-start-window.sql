-- #658, ADR 0038: a membership's start becomes a window. club_member gains `first_seen` (the roster that first listed
-- the membership) and `last_absent` (the club's roster before it), and the rules that date a row read its start as
-- LEAST(since, first_seen), which Postgres takes as `since` while `first_seen` is NULL.
-- Idempotent, so safe to run twice: the columns are added if missing, each constraint is dropped and added again, and
-- the backfill touches only rows still without a window.
--
-- Order, against one database: stop the server, run this script, re-stage the launcher, boot. The new binary needs the
-- columns, as it reads and writes them; an older binary on the new schema is harmless, as it never writes `first_seen`.
--
-- Run: psql -v ON_ERROR_STOP=1 -f 2026-12-17-membership-start-window.sql <database>
--
-- Rolling back to an older binary: revert the code and keep this schema. Restoring the old constraints would refuse
-- any row the new code closed before its listed `since`, and the older binary refuses every later verdict for the
-- player of such a row (ADR 0027), as its own row rules read the start from `since`.

BEGIN;

ALTER TABLE club_member ADD COLUMN IF NOT EXISTS first_seen TIMESTAMPTZ;
ALTER TABLE club_member ADD COLUMN IF NOT EXISTS last_absent TIMESTAMPTZ;

-- Production only: the two joins whose first listing a report recorded (#658). Each `first_seen` is the completion of
-- the run that first listed the player, after its roster arrived; each `last_absent` the start of the club's run
-- before it, before its roster arrived. Matches nothing on another database.
UPDATE club_member SET first_seen = '2026-12-09T11:16:54.870Z', last_absent = '2026-12-08T15:28:29.339Z'
WHERE club_id = 19328 AND player_id = 83572170 AND since = '2026-12-09T15:53:00Z' AND first_seen IS NULL;
UPDATE club_member SET first_seen = '2026-12-16T16:55:11.283Z', last_absent = '2026-12-16T13:42:32.155Z'
WHERE club_id = 19328 AND player_id = 65619768 AND since = '2026-12-17T00:42:49Z' AND first_seen IS NULL;

ALTER TABLE club_member DROP CONSTRAINT IF EXISTS club_member_window;
ALTER TABLE club_member ADD CONSTRAINT club_member_window
  CHECK ((until IS NULL OR last_seen IS NOT NULL) AND LEAST(since, first_seen) <= last_seen AND last_seen <= until);

ALTER TABLE club_member DROP CONSTRAINT IF EXISTS club_member_last_listed;
ALTER TABLE club_member ADD CONSTRAINT club_member_last_listed
  CHECK (last_listed IS NULL OR (last_seen IS NULL AND until IS NULL AND LEAST(since, first_seen) <= last_listed));

ALTER TABLE club_member DROP CONSTRAINT IF EXISTS club_member_start_window;
ALTER TABLE club_member ADD CONSTRAINT club_member_start_window
  CHECK (last_absent IS NULL OR (first_seen IS NOT NULL AND last_absent < first_seen));

ALTER TABLE club_member DROP CONSTRAINT IF EXISTS club_member_no_overlap;
ALTER TABLE club_member ADD CONSTRAINT club_member_no_overlap
  EXCLUDE USING gist (club_id WITH =, player_id WITH =, tstzrange(LEAST(since, first_seen), until) WITH &&);

-- A row recorded before this change whose listed join is still to come starts then, so a leave or rejoin seen before
-- that time is refused (ADR 0027) until it passes, up to 8 hours. Name any, so a refusal in the next reports is expected.
DO $$
DECLARE pending integer;
BEGIN
  SELECT count(*) INTO pending FROM club_member WHERE first_seen IS NULL AND since > now();
  RAISE NOTICE '% membership(s) listed as joined after now, without a first listing', pending;
END $$;

COMMIT;
