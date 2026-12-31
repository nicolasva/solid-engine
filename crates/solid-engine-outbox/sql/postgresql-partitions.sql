-- Transactional outbox of SolidEngine: the rows by day, for PostgreSQL 15 or later. The rows of an old day disappear together, with their file,
-- instead of being deleted one by one.
--
-- It is optional. The owner of the database runs this script once, just after postgresql.sql and before the rights, in the same schema:
--
--   psql --single-transaction --set ON_ERROR_STOP=1 --command 'SET search_path = app' --file postgresql-partitions.sql <database>
--
-- Then, every day: the next days in advance, and the end of an old one. The time is at least the restore_horizon of the server.
--
--   SELECT solid_engine_outbox_add_days(current_date, 7);
--   SELECT solid_engine_outbox_drop_partition('solid_engine_outbox_20270115', '30 days');

DO $$ BEGIN
  IF EXISTS (SELECT FROM solid_engine_outbox) THEN
    RAISE 'solid_engine_outbox already has rows';
  END IF;
END $$;

-- A job is unique in all the partitions, so its identity is what divides them: a UUID of version 7, which begins with its date.
ALTER TABLE solid_engine_outbox RENAME TO solid_engine_outbox_former;
CREATE TABLE solid_engine_outbox (LIKE solid_engine_outbox_former INCLUDING ALL) PARTITION BY RANGE (id);
DROP TABLE solid_engine_outbox_former;
-- What the end of a day looks for: blocked, uncertain, skipped or dead rows.
CREATE INDEX solid_engine_outbox_other ON solid_engine_outbox (state) WHERE state NOT IN (0, 1, 5);
-- The other identities, and the days that nobody has created: without this partition, their insertion would fail.
CREATE TABLE solid_engine_outbox_default PARTITION OF solid_engine_outbox DEFAULT;

-- A random identity of now. PostgreSQL 18 has uuidv7(), which does the same.
CREATE FUNCTION solid_engine_outbox_new_id() RETURNS uuid LANGUAGE sql VOLATILE PARALLEL SAFE AS $$
  SELECT encode(set_bit(set_bit(overlay(uuid_send(gen_random_uuid())
    PLACING substring(int8send((extract(epoch FROM clock_timestamp()) * 1000)::bigint) FROM 3) FROM 1 FOR 6), 52, 1), 53, 1), 'hex')::uuid
$$;
ALTER TABLE solid_engine_outbox ALTER id SET DEFAULT solid_engine_outbox_new_id();

-- Before all the identities of this day (UTC).
CREATE FUNCTION solid_engine_outbox_first_id(day date) RETURNS uuid LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT rpad(lpad(to_hex((extract(epoch FROM day::timestamp) * 1000)::bigint), 12, '0'), 32, '0')::uuid
$$;

-- One partition for each of these days, unless it exists. The insertions go on.
CREATE FUNCTION solid_engine_outbox_add_days(first date, days integer) RETURNS void LANGUAGE plpgsql
SET search_path FROM CURRENT SET lock_timeout = '2s' AS $$
DECLARE
  day  date;
  name text;
BEGIN
  FOR day IN SELECT first + n FROM generate_series(0, days - 1) n LOOP
    name := 'solid_engine_outbox_' || to_char(day, 'YYYYMMDD');
    IF to_regclass(name) IS NULL THEN
      EXECUTE format('CREATE TABLE %I (LIKE solid_engine_outbox INCLUDING ALL)', name);
      EXECUTE format('ALTER TABLE solid_engine_outbox ATTACH PARTITION %I FOR VALUES FROM (%L) TO (%L)',
        name, solid_engine_outbox_first_id(day), solid_engine_outbox_first_id(day + 1));
    END IF;
  END LOOP;
END $$;

-- Deletes a partition, unless it still has a row that is not delivered, whose job has not ended, or that was delivered since this time. The table is
-- locked while the indexes say it: insertions wait for some milliseconds. The other days are not locked: an automatic VACUUM of one of them can last.
-- If another transaction has the table, a backup for example, the insertions wait behind this function: it gives up after 0.2 s. Call it again later.
CREATE FUNCTION solid_engine_outbox_drop_partition(old regclass, keep interval) RETURNS void LANGUAGE plpgsql
SET search_path FROM CURRENT SET lock_timeout = '200ms' AS $$
DECLARE
  is_over boolean;
BEGIN
  LOCK TABLE ONLY solid_engine_outbox IN ACCESS EXCLUSIVE MODE;
  IF NOT EXISTS (SELECT FROM pg_inherits JOIN pg_class ON oid = inhrelid WHERE oid = old AND inhparent = 'solid_engine_outbox'::regclass
      AND pg_get_expr(relpartbound, oid) <> 'DEFAULT') THEN
    RAISE '% is not a day of solid_engine_outbox', old;
  END IF;
  EXECUTE format('LOCK TABLE %s IN ACCESS EXCLUSIVE MODE', old);
  EXECUTE format('
    SELECT NOT EXISTS (SELECT FROM %1$s WHERE state IN (0, 5)) AND NOT EXISTS (SELECT FROM %1$s WHERE state NOT IN (0, 1, 5))
      AND (l.mark IS NULL OR (l.mark <= s.finished AND l.mark < s.last_mark AND l.delivered_at < now() - $1) IS TRUE)
    FROM solid_engine_outbox_source s
      LEFT JOIN (SELECT mark, delivered_at FROM %1$s WHERE mark IS NOT NULL ORDER BY mark DESC LIMIT 1) l ON true', old) INTO is_over USING keep;
  IF is_over IS NOT TRUE THEN
    RAISE '% still has rows to keep', old;
  END IF;
  EXECUTE format('DROP TABLE %s', old);
END $$;
