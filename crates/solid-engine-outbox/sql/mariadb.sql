-- Transactional outbox of SolidEngine: the tables of one source, for MariaDB 10.11 or later.
--
-- The owner of the database runs this script once, in the database of the application. The server never creates nor changes a table.
--
--   mariadb <database> < mariadb.sql
--
-- The identities are 16 bytes, the dates are in UTC. A session that is not strict cuts a value that is too long, without an error: some columns are
-- larger than their limit by one, so that their CHECK still sees it.

-- The control row. It belongs to the engine that serves the source: nobody else changes it.
CREATE TABLE solid_engine_outbox_source (
  one        TINYINT     NOT NULL PRIMARY KEY DEFAULT 1 CHECK (one = 1),              -- a single row
  source_id  BINARY(16)  NOT NULL DEFAULT (RANDOM_BYTES(16)),
  format     SMALLINT    NOT NULL DEFAULT 1,                                          -- version of these tables
  state      TINYINT     NOT NULL DEFAULT 0 CHECK (state BETWEEN 0 AND 3),            -- 0 new, 1 attached, 2 released, 3 restored
  engine_id  BINARY(16),                                                              -- owner of the source
  link       BINARY(16)  NOT NULL DEFAULT (RANDOM_BYTES(16)),                         -- replaced by every write of the engine
  marks      BIGINT      NOT NULL DEFAULT 0 CHECK (marks >= 0),                       -- number of the last mark of the engine
  last_mark  BIGINT      NOT NULL DEFAULT 0 CHECK (last_mark >= 0),                   -- the last one that delivered rows, and how many
  last_count INT         NOT NULL DEFAULT 0 CHECK (last_count >= 0),
  finished   BIGINT      NOT NULL DEFAULT 0 CHECK (finished >= 0),                    -- every job delivered up to this mark has ended
  marked_at  DATETIME(6),
  waits      BIGINT      NOT NULL DEFAULT 0,                                          -- commits of the engine that only wait for the disk
  CHECK (state <> 1 OR engine_id IS NOT NULL)
) ENGINE = InnoDB;
INSERT INTO solid_engine_outbox_source () VALUES ();

-- One row is one job. The application inserts it in the transaction of its business data, and never changes it afterwards.
CREATE TABLE solid_engine_outbox (
  id            VARBINARY(17)   NOT NULL DEFAULT (RANDOM_BYTES(16))                   -- identity of the job: random, used once
                                CHECK (OCTET_LENGTH(id) = 16 AND id <> X'00000000000000000000000000000000'),
  channel       VARCHAR(256)    CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL    -- a name of the configuration of the source
                                CHECK (channel <> '' AND OCTET_LENGTH(channel) <= 255),
  partition_key VARBINARY(1025) NOT NULL DEFAULT '' CHECK (OCTET_LENGTH(partition_key) <= 1024),
  payload       LONGBLOB        NOT NULL,
  priority      SMALLINT        NOT NULL DEFAULT 0 CHECK (priority BETWEEN 0 AND 255),
  max_attempts  INT             NOT NULL DEFAULT 0 CHECK (max_attempts >= 0),         -- 0: the default of the engine
  run_at        DATETIME(6)     NOT NULL DEFAULT (UTC_TIMESTAMP(6)) CHECK (run_at >= '1970-01-01'),     -- not before this date
  created_at    DATETIME(6)     NOT NULL DEFAULT (UTC_TIMESTAMP(6)),
  -- 0 pending, 1 delivered (the engine has the job), 2 blocked (refused for good), 3 uncertain, 4 skipped, 5 again, 6 dead
  state         TINYINT         NOT NULL DEFAULT 0 CHECK (state BETWEEN 0 AND 6),
  mark          BIGINT,                                                               -- the transaction that delivered it
  delivered_at  DATETIME(6),
  -- 1 identifier 0, 2 payload too large, 3 identifier already used, 4 unknown channel, 5 priority or number of attempts
  refusal       SMALLINT,
  due           DATETIME(6)     AS (IF(state IN (0, 5), run_at, NULL)) STORED,        -- date of a row to deliver
  size          BIGINT          AS (OCTET_LENGTH(payload)) STORED,
  PRIMARY KEY (id),
  KEY solid_engine_outbox_pending (due, id, size),
  KEY solid_engine_outbox_mark (mark),
  CHECK (state <> 1 OR mark IS NOT NULL)                                              -- only the engine says that it has a job
) ENGINE = InnoDB;

-- What the commands of the operators did.
CREATE TABLE solid_engine_outbox_log (
  entry            BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
  at               DATETIME(6)  NOT NULL DEFAULT (UTC_TIMESTAMP(6)),
  action           VARCHAR(64)  NOT NULL,
  engine_id        BINARY(16),
  former_engine_id BINARY(16),
  operator         VARCHAR(400) NOT NULL DEFAULT (SESSION_USER()),
  statement        TEXT         CHARACTER SET utf8mb4,
  details          TEXT         CHARACTER SET utf8mb4
) ENGINE = InnoDB;

-- Rights, with the names of your own accounts. The application only inserts. The account of the server needs nothing on any other table.
--
--   GRANT INSERT (id, channel, partition_key, payload, priority, max_attempts, run_at) ON solid_engine_outbox TO <application>;
--   GRANT SELECT, UPDATE (state, mark, delivered_at, refusal) ON solid_engine_outbox TO <server>;
--   GRANT SELECT, UPDATE (state, engine_id, link, marks, last_mark, last_count, finished, marked_at, waits) ON solid_engine_outbox_source TO <server>;
--   GRANT INSERT (action, engine_id, former_engine_id, statement, details) ON solid_engine_outbox_log TO <server>;
--
-- Only if the server has to delete the old rows (keep_delivered in its configuration):
--
--   GRANT DELETE ON solid_engine_outbox TO <server>;
