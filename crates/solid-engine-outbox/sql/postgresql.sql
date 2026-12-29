-- Transactional outbox of SolidEngine: the tables of one source, for PostgreSQL 15 or later.
--
-- The owner of the database runs this script once, in the schema of the application. The server never creates nor changes a table.
--
--   psql --single-transaction --set ON_ERROR_STOP=1 --command 'SET search_path = app' --file postgresql.sql <database>

-- The control row. It belongs to the engine that serves the source: nobody else changes it.
CREATE TABLE solid_engine_outbox_source (
  source_id  uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
  format     smallint    NOT NULL DEFAULT 1,                                    -- version of these tables
  state      smallint    NOT NULL DEFAULT 0 CHECK (state BETWEEN 0 AND 3),      -- 0 new, 1 attached, 2 released, 3 restored
  engine_id  uuid,                                                              -- owner of the source
  link       uuid        NOT NULL DEFAULT gen_random_uuid(),                    -- replaced by every write of the engine
  marks      bigint      NOT NULL DEFAULT 0 CHECK (marks >= 0),                 -- number of the last transaction of the engine, or mark
  last_mark  bigint      NOT NULL DEFAULT 0 CHECK (last_mark >= 0),             -- the last one that delivered rows, and how many
  last_count integer     NOT NULL DEFAULT 0 CHECK (last_count >= 0),
  finished   bigint      NOT NULL DEFAULT 0 CHECK (finished >= 0),              -- every job delivered up to this mark has ended
  marked_at  timestamptz,
  CHECK (state <> 1 OR engine_id IS NOT NULL)
);
CREATE UNIQUE INDEX solid_engine_outbox_one_source ON solid_engine_outbox_source ((true));
INSERT INTO solid_engine_outbox_source DEFAULT VALUES;

-- One row is one job. The application inserts it in the transaction of its business data, and never changes it afterwards.
CREATE TABLE solid_engine_outbox (
  id            uuid        PRIMARY KEY DEFAULT gen_random_uuid()               -- identity of the job: random, used once
                            CHECK (id <> '00000000-0000-0000-0000-000000000000'),
  channel       text        NOT NULL CHECK (octet_length(channel) <= 255),      -- a name of the configuration of the source
  partition_key bytea       NOT NULL DEFAULT '' CHECK (octet_length(partition_key) <= 1024),
  payload       bytea       NOT NULL,
  priority      smallint    NOT NULL DEFAULT 0 CHECK (priority BETWEEN 0 AND 255),
  max_attempts  integer     NOT NULL DEFAULT 0 CHECK (max_attempts >= 0),       -- 0: the default of the engine
  run_at        timestamptz NOT NULL DEFAULT now() CHECK (isfinite(run_at)),    -- not before this date
  created_at    timestamptz NOT NULL DEFAULT now(),
  -- 0 pending, 1 delivered (the engine has the job), 2 blocked (refused for good), 3 uncertain, 4 skipped, 5 again, 6 dead
  state         smallint    NOT NULL DEFAULT 0 CHECK (state BETWEEN 0 AND 6),
  mark          bigint,                                                         -- the transaction that delivered it
  delivered_at  timestamptz,
  -- 1 identifier 0, 2 payload too large, 3 identifier already used, 4 unknown channel, 5 priority or number of attempts
  refusal       smallint,
  CHECK (state <> 1 OR mark IS NOT NULL)                                        -- only the engine says that it has a job
);
CREATE INDEX solid_engine_outbox_pending ON solid_engine_outbox (run_at, id) WHERE state IN (0, 5);
CREATE INDEX solid_engine_outbox_mark ON solid_engine_outbox (mark) WHERE mark IS NOT NULL;

-- What the commands of the operators did.
CREATE TABLE solid_engine_outbox_log (
  at               timestamptz NOT NULL DEFAULT now(),
  action           text        NOT NULL,
  engine_id        uuid,
  former_engine_id uuid,
  operator         text        NOT NULL DEFAULT session_user,
  statement        text,
  details          text
);

-- Rights, with the names of your own schema and roles. The application only inserts. The role of the server needs nothing on any other table.
--
--   GRANT USAGE ON SCHEMA <schema> TO <application>, <server>;
--   GRANT INSERT (id, channel, partition_key, payload, priority, max_attempts, run_at) ON solid_engine_outbox TO <application>;
--   GRANT SELECT, UPDATE (state, mark, delivered_at, refusal) ON solid_engine_outbox TO <server>;
--   GRANT SELECT, UPDATE (state, engine_id, link, marks, last_mark, last_count, finished, marked_at) ON solid_engine_outbox_source TO <server>;
--   GRANT INSERT ON solid_engine_outbox_log TO <server>;
--
-- Only if the server has to delete the old rows (keep_delivered in its configuration):
--
--   GRANT DELETE ON solid_engine_outbox TO <server>;
