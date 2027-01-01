-- Transactional outbox of SolidEngine: the tables of one source, for SQLite 3.37 or later.
--
-- The owner of the database runs this script once, in the file of the application. The server never creates nor changes a table.
--
--   sqlite3 -bail production.sqlite3 < sqlite.sql
--
-- The file must have the journal mode WAL: PRAGMA journal_mode = WAL. The identities are 16 bytes, the dates microseconds since 1970 in UTC.

BEGIN IMMEDIATE;

-- The control row. It belongs to the engine that serves the source: nobody else changes it.
CREATE TABLE solid_engine_outbox_source (
  one        INTEGER PRIMARY KEY DEFAULT 1 CHECK (one = 1),                                 -- a single row
  source_id  BLOB    NOT NULL DEFAULT (randomblob(16)) CHECK (length(source_id) = 16),
  format     INTEGER NOT NULL DEFAULT 1,                                                    -- version of these tables
  state      INTEGER NOT NULL DEFAULT 0 CHECK (state BETWEEN 0 AND 3),                      -- 0 new, 1 attached, 2 released, 3 restored
  engine_id  BLOB    CHECK (length(engine_id) = 16),                                        -- owner of the source
  link       BLOB    NOT NULL DEFAULT (randomblob(16)) CHECK (length(link) = 16),           -- replaced by every write of the engine
  marks      INTEGER NOT NULL DEFAULT 0 CHECK (marks >= 0),                                 -- number of the last mark of the engine
  last_mark  INTEGER NOT NULL DEFAULT 0 CHECK (last_mark >= 0),                             -- the last one that delivered rows, and how many
  last_count INTEGER NOT NULL DEFAULT 0 CHECK (last_count >= 0),
  finished   INTEGER NOT NULL DEFAULT 0 CHECK (finished >= 0),                              -- every job delivered up to this mark has ended
  marked_at  INTEGER,
  waits      INTEGER NOT NULL DEFAULT 0,                                                    -- commits of the engine that only wait for the disk
  CHECK (state <> 1 OR engine_id IS NOT NULL)
) STRICT;
INSERT INTO solid_engine_outbox_source DEFAULT VALUES;

-- One row is one job. The application inserts it in the transaction of its business data, and never changes it afterwards.
CREATE TABLE solid_engine_outbox (
  id            BLOB    NOT NULL PRIMARY KEY DEFAULT (randomblob(16))                       -- identity of the job: random, used once
                        CHECK (length(id) = 16 AND id <> x'00000000000000000000000000000000'),
  channel       TEXT    NOT NULL CHECK (length(CAST(channel AS BLOB)) <= 255),              -- a name of the configuration of the source
  partition_key BLOB    NOT NULL DEFAULT x'' CHECK (length(partition_key) <= 1024),
  -- SQLite writes a whole row again for each change of its state: the server needs twice this size for a moment.
  payload       BLOB    NOT NULL CHECK (length(payload) <= 16777216),
  priority      INTEGER NOT NULL DEFAULT 0 CHECK (priority BETWEEN 0 AND 255),
  max_attempts  INTEGER NOT NULL DEFAULT 0 CHECK (max_attempts BETWEEN 0 AND 2147483647),   -- 0: the default of the engine
  run_at        INTEGER NOT NULL DEFAULT (CAST((julianday('now') - 2440587.5) * 86400000000 AS INTEGER)),     -- not before this date
  created_at    INTEGER NOT NULL DEFAULT (CAST((julianday('now') - 2440587.5) * 86400000000 AS INTEGER)),
  -- 0 pending, 1 delivered (the engine has the job), 2 blocked (refused for good), 3 uncertain, 4 skipped, 5 again, 6 dead
  state         INTEGER NOT NULL DEFAULT 0 CHECK (state BETWEEN 0 AND 6),
  mark          INTEGER,                                                                    -- the transaction that delivered it
  delivered_at  INTEGER,
  -- 1 identifier 0, 2 payload too large, 3 identifier already used, 4 unknown channel, 5 priority or number of attempts
  refusal       INTEGER,
  CHECK (state <> 1 OR mark IS NOT NULL)                                                    -- only the engine says that it has a job
) STRICT;
CREATE INDEX solid_engine_outbox_pending ON solid_engine_outbox (run_at, id) WHERE state IN (0, 5);
CREATE INDEX solid_engine_outbox_mark ON solid_engine_outbox (mark) WHERE mark IS NOT NULL;

-- What the commands of the operators did.
CREATE TABLE solid_engine_outbox_log (
  at               INTEGER NOT NULL DEFAULT (CAST((julianday('now') - 2440587.5) * 86400000000 AS INTEGER)),
  action           TEXT    NOT NULL,
  engine_id        BLOB,
  former_engine_id BLOB,
  statement        TEXT,
  details          TEXT
) STRICT;

COMMIT;
