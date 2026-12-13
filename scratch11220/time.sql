\set ON_ERROR_STOP on
\timing on
SET statement_timeout = '900s';
DROP SCHEMA IF EXISTS s11220 CASCADE;
CREATE SCHEMA s11220;
SET search_path = s11220;
CREATE TABLE prd (server_id integer NOT NULL, day date NOT NULL, database_name text, query_id bigint, plan_id bigint, replica_role text, query_plan_hash text,
  execs bigint, cpu_us_sum numeric, last_exec timestamp) PARTITION BY RANGE (day);
CREATE TABLE prd_d0 PARTITION OF prd FOR VALUES FROM ('2026-03-01') TO ('2026-03-02');
CREATE TABLE prd_d1 PARTITION OF prd FOR VALUES FROM ('2026-03-02') TO ('2026-03-03');
CREATE UNIQUE INDEX ux_prd ON prd (server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash) NULLS NOT DISTINCT;
CREATE INDEX ix_prd_sd ON prd (server_id, day);
-- key generator: some NULL keys in every nullable column
CREATE FUNCTION kdb(q int) RETURNS text LANGUAGE sql IMMUTABLE AS $$ SELECT CASE WHEN q % 50 = 0 THEN NULL ELSE 'db' END $$;
CREATE FUNCTION krr(q int) RETURNS text LANGUAGE sql IMMUTABLE AS $$ SELECT CASE WHEN q % 5 = 0 THEN NULL ELSE 'PRIMARY' END $$;
CREATE FUNCTION kph(q int) RETURNS text LANGUAGE sql IMMUTABLE AS $$ SELECT CASE WHEN q % 7 = 0 THEN NULL ELSE 'h' || q END $$;
INSERT INTO prd SELECT 1, DATE '2026-03-01', kdb(q), q, q, krr(q), kph(q), q, q, now() FROM generate_series(1, 40000) q;
INSERT INTO prd SELECT 1, DATE '2026-03-02', kdb(q), q, q, krr(q), kph(q), q, q, now() FROM generate_series(1, 3000) q;
INSERT INTO prd SELECT 2, DATE '2026-03-01', kdb(q), q, q, krr(q), kph(q), q, q, now() FROM generate_series(1, 3000) q;
-- the slice: 5000 rows, 2500 existing keys (every 16th), 2500 new keys, NULLs in both halves
CREATE TABLE src AS
SELECT 1 AS server_id, DATE '2026-03-01' AS day, kdb(q) AS database_name, q::bigint AS query_id, q::bigint AS plan_id, krr(q) AS replica_role, kph(q) AS query_plan_hash, 5::bigint AS execs, 5::numeric AS cpu_us_sum, now()::timestamp AS last_exec
FROM (SELECT q * 16 AS q FROM generate_series(1, 2500) q UNION ALL SELECT 50000 + q FROM generate_series(1, 2500) q) x(q);
ANALYZE prd; ANALYZE src;
SELECT count(*) AS day_rows_before FROM prd WHERE server_id = 1 AND day = DATE '2026-03-01';

\echo === OLD (the PR's statement), three runs
BEGIN;
EXPLAIN (ANALYZE, TIMING OFF, SUMMARY ON)
WITH merged AS (
  INSERT INTO prd AS t (server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash, execs, cpu_us_sum, last_exec)
  SELECT server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash, execs, cpu_us_sum, last_exec FROM src
  ON CONFLICT (server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash)
  DO UPDATE SET execs = COALESCE(t.execs, 0) + COALESCE(EXCLUDED.execs, 0), cpu_us_sum = COALESCE(t.cpu_us_sum, 0) + COALESCE(EXCLUDED.cpu_us_sum, 0)
  RETURNING t.server_id, t.day, t.database_name, t.query_id, t.plan_id, t.replica_role, t.query_plan_hash
)
SELECT count(*)::bigint,
       (count(*) - (SELECT count(*) FROM merged AS m JOIN prd AS p
                      ON p.server_id = m.server_id AND p.day = m.day
                      AND p.database_name IS NOT DISTINCT FROM m.database_name AND p.query_id IS NOT DISTINCT FROM m.query_id
                      AND p.plan_id IS NOT DISTINCT FROM m.plan_id AND p.replica_role IS NOT DISTINCT FROM m.replica_role
                      AND p.query_plan_hash IS NOT DISTINCT FROM m.query_plan_hash))::bigint
FROM merged;
ROLLBACK;

\echo === NEW (upsert, then the day row count), three runs
BEGIN;
EXPLAIN (ANALYZE, TIMING OFF, SUMMARY ON)
WITH merged AS (
  INSERT INTO prd AS t (server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash, execs, cpu_us_sum, last_exec)
  SELECT server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash, execs, cpu_us_sum, last_exec FROM src
  ON CONFLICT (server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash)
  DO UPDATE SET execs = COALESCE(t.execs, 0) + COALESCE(EXCLUDED.execs, 0), cpu_us_sum = COALESCE(t.cpu_us_sum, 0) + COALESCE(EXCLUDED.cpu_us_sum, 0)
  RETURNING 1
)
SELECT count(*)::bigint FROM merged;
EXPLAIN (ANALYZE, TIMING OFF, SUMMARY ON) SELECT count(*)::bigint FROM prd WHERE server_id = 1 AND day = DATE '2026-03-01';
SELECT count(*) AS day_rows_after FROM prd WHERE server_id = 1 AND day = DATE '2026-03-01';
ROLLBACK;
\echo === DEV
DO $$ BEGIN
  BEGIN
    INSERT INTO prd AS t (server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash, execs)
    SELECT server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash, execs FROM src
    ON CONFLICT (server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash) DO UPDATE SET execs = t.execs + EXCLUDED.execs
    RETURNING (t.xmax = 0) AS inserted;
    RAISE NOTICE 'DEVSLICE: accepted';
  EXCEPTION WHEN OTHERS THEN RAISE NOTICE 'DEVSLICE: % (%)', SQLERRM, SQLSTATE;
  END;
END $$;
SELECT 'DEVSLICE rows written: ' || count(*) FROM prd WHERE server_id = 1 AND day = DATE '2026-03-01' AND execs <> query_id AND execs <> 0 AND query_id <= 40000;
DROP SCHEMA s11220 CASCADE;
