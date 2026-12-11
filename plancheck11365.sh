PSQL="/c/GitHub/worktrees/rigs/$ID/pgsql/bin/psql.exe"
PORT=$(echo "$DARLING_TEST_PG" | sed -E 's/.*Port=([0-9]+).*/\1/')
run() { "$PSQL" -h 127.0.0.1 -p "$PORT" -U darling -d darlingtest -q -X -v ON_ERROR_STOP=1 "$@"; }
run <<'SQL'
CREATE SCHEMA IF NOT EXISTS collect;
CREATE TABLE collect.query_store_interval_wide (
  collection_time timestamp NOT NULL, server_id integer NOT NULL, database_name text, query_id bigint, plan_id bigint,
  execution_type_desc text, first_execution_time timestamp NOT NULL, execution_count bigint, runtime_stats_interval_id bigint,
  interval_start_time_utc timestamp, replica_role text
) PARTITION BY RANGE (first_execution_time);
DO $$ DECLARE d date; BEGIN
  FOR d IN SELECT generate_series((now() at time zone 'utc')::date - 3, (now() at time zone 'utc')::date + 1, interval '1 day')::date LOOP
    EXECUTE format('CREATE TABLE collect.wide_p_%s PARTITION OF collect.query_store_interval_wide FOR VALUES FROM (%L) TO (%L)', to_char(d,'YYYYMMDD'), d, d + 1);
  END LOOP; END $$;
CREATE UNIQUE INDEX ux_wide ON collect.query_store_interval_wide (server_id, database_name, runtime_stats_interval_id, plan_id, query_id, replica_role, first_execution_time, execution_type_desc) NULLS NOT DISTINCT;
CREATE INDEX ix_wide_server_first_exec ON collect.query_store_interval_wide (server_id, first_execution_time);
CREATE TABLE collect.query_store_plan_map (server_id integer NOT NULL, database_name text NOT NULL, plan_id bigint NOT NULL, digest bytea, plan_hash text, last_seen timestamp NOT NULL, PRIMARY KEY (server_id, database_name, plan_id));
INSERT INTO collect.query_store_interval_wide
SELECT t.hr + interval '40 minutes', s.sid, 'db' || (pl.p % 3), pl.p * 10, pl.p, et.name, t.hr + interval '5 minutes', 5,
       (extract(epoch from t.hr) / 3600)::bigint, t.hr, NULL
FROM (SELECT generate_series(1, 12000) AS p) AS pl
CROSS JOIN (SELECT generate_series(date_trunc('hour', now() at time zone 'utc') - interval '23 hours', date_trunc('hour', now() at time zone 'utc'), interval '1 hour') AS hr) AS t
CROSS JOIN (VALUES (1), (2)) AS s(sid)
JOIN (VALUES ('Regular', 0, 1), ('Aborted', 1, 3), ('Exception', 2, 2), ('Unknown', 3, 5)) AS et(name, k, m) ON (et.k = 0 OR (et.k = 1 AND pl.p % 3 < 2) OR (et.k = 2 AND pl.p % 2 = 0) OR (et.k = 3 AND pl.p % 5 = 0));
INSERT INTO collect.query_store_plan_map SELECT 1, 'db' || (p % 3), p, '\x01', 'h', now() FROM generate_series(1, 12000) p WHERE p % 3 = 0;
ANALYZE collect.query_store_interval_wide;
ANALYZE collect.query_store_plan_map;
SELECT 'rows for the server: ' || count(*) FROM collect.query_store_interval_wide WHERE server_id = 1;
PREPARE seed(int, timestamp, timestamp) AS
SELECT s.database_name, s.plan_id, s.query_id, s.runtime_stats_interval_id, s.start_time
FROM (
    SELECT w.database_name, w.plan_id, max(w.query_id) AS query_id, w.runtime_stats_interval_id,
           min(w.interval_start_time_utc) AS start_time,
           count(*) OVER (PARTITION BY w.database_name, w.plan_id) AS intervals
    FROM collect.query_store_interval_wide AS w
    WHERE w.server_id = $1 AND w.first_execution_time >= $2 AND w.interval_start_time_utc >= $3
    AND w.plan_id > 0 AND w.database_name IS NOT NULL AND w.runtime_stats_interval_id IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM collect.query_store_plan_map AS m WHERE m.server_id = w.server_id AND m.database_name = w.database_name AND m.plan_id = w.plan_id)
    GROUP BY w.database_name, w.plan_id, w.runtime_stats_interval_id
) AS s
WHERE s.intervals >= 2
ORDER BY s.database_name, s.plan_id, s.start_time;
\o /tmp/plan11365.txt
EXPLAIN (ANALYZE, BUFFERS) EXECUTE seed(1, (now() at time zone 'utc') - interval '25 hours', (now() at time zone 'utc') - interval '24 hours');
EXPLAIN (ANALYZE, BUFFERS) EXECUTE seed(1, (now() at time zone 'utc') - interval '25 hours', (now() at time zone 'utc') - interval '24 hours');
EXPLAIN (ANALYZE, BUFFERS) EXECUTE seed(1, (now() at time zone 'utc') - interval '25 hours', (now() at time zone 'utc') - interval '24 hours');
SQL
grep -E "Execution Time" /tmp/plan11365.txt | sed 's/^/KEEP: /'
awk '/QUERY PLAN/{n++} n==3' /tmp/plan11365.txt | cut -c1-190 | sed 's/^/KEEP: /'
