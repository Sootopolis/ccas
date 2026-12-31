-- #728: a club that has never started a match counts as inactive a year after it was founded. Takes schema 2 to 3.
-- Safe to run twice.
--
-- `club.matches_read_at` is when ClubData last read the club's match list. It tells a club with no `latest_match_at`
-- because it has never played from one whose list could not be read. Nothing is filled in here: ClubData reads the list
-- of each club without a date whenever it refreshes that club, and until it has, such a club counts as active, as
-- before. So let the first sweep afterwards cover every club, without `--min-age-hours`.
--
-- Order, against one database: stop the server, run this script, re-stage the launcher, boot.
--
-- Run: psql -v ON_ERROR_STOP=1 -f sql/2026-12-30-schema-3-matches-read-at.sql <database>
--
-- The way back, for an older binary. It loses only what the next sweep on schema 3 would read again:
--
--   BEGIN;
--   DO $$ BEGIN
--     IF NOT EXISTS (SELECT 1 FROM schema_version WHERE version IN (2, 3)) THEN
--       RAISE EXCEPTION 'this way back takes schema 3 to 2';
--     END IF;
--   END $$;
--   ALTER TABLE club DROP COLUMN IF EXISTS matches_read_at;
--   UPDATE schema_version SET version = 2;
--   COMMIT;

BEGIN;

DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM schema_version WHERE version IN (2, 3)) THEN
    RAISE EXCEPTION 'this migration takes schema 2 to 3';
  END IF;
END $$;

ALTER TABLE club ADD COLUMN IF NOT EXISTS matches_read_at TIMESTAMPTZ;

UPDATE schema_version SET version = 3;

COMMIT;
