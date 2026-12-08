-- lab-11061-field.sql, a read-only psql script for #11061 (the Query Store grid's 'Past 30 days' read over the closed-day rollup).
--
-- It runs the two statements the Viewer sends for that read, each under EXPLAIN (ANALYZE, BUFFERS, SETTINGS), on one server id of the
-- store, in the Viewer's own order and transaction shape: the keys statement, then the by-keys statement over the first top + 5 keys
-- the first one returned (the Viewer's first fetch round). The statement texts are the product's (ViewerDataService.QueryStore.cs,
-- the split-arm pair, for a store whose WideNullStartFirstExec index is built);
-- only the $n parameters are replaced by what the Viewer binds. The tag join and the self-statement slot of the keys statement are not
-- applied (no tags; the slot is a comment here).
--
--   psql -h <host> -U <user> -d <store database> -v server_id=<server id> -f lab-11061-field.sql > field-out.txt
--
-- Optional variables: -v days=30 (the window in days; the store keeps only the horizon, so try 7 or 10 too), -v top=50 (the grid page size), -v horizon=10 (retention days the served-day lookup clips to),
-- -v slack="interval '1500 minutes'" (the split arms' upper slack: the longest interval span plus an hour; the Viewer reads the span from
-- the data, 24 h is its fallback). Run it twice and keep both outputs: the first run is the cold read.
-- Everything runs in one READ ONLY REPEATABLE READ transaction that is rolled back. Send back field-out.txt.
\set ON_ERROR_STOP on
\pset pager off
\timing on
\if :{?server_id}
\else
  \echo 'give -v server_id=<server id>'
  \quit
\endif
\if :{?top}
\else
  \set top 50
\endif
\if :{?days}
\else
  \set days 30
\endif
\if :{?horizon}
\else
  \set horizon 10
\endif
\if :{?slack}
\else
  \set slack 'interval ''1500 minutes'''
\endif

\echo '== the split index (valid = the split pair applies; none = use lab-11061-field-plain.sql)'
SELECT c.relname, i.indisvalid FROM pg_index AS i JOIN pg_class AS c ON c.oid = i.indexrelid WHERE c.relname LIKE 'ix_query_store_interval_wide_nullstart_first_exec%' ORDER BY 1;

\echo '== the rows the read can touch for this server'
SELECT (SELECT count(*) FROM collect.query_store_grid_daily WHERE server_id = :server_id) AS daily_rows,
       (SELECT count(*) FROM collect.query_store_closed_day_built WHERE server_id = :server_id AND NOT removed) AS built_days,
       (SELECT count(*) FROM collect.query_store_interval_wide WHERE server_id = :server_id AND collection_time >= now() AT TIME ZONE 'UTC' - make_interval(days => :days)) AS interval_rows_30d,
       pg_size_pretty(pg_total_relation_size('collect.query_store_grid_daily')) AS daily_size,
       current_setting('work_mem') AS work_mem;

BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
-- The Viewer sets both parallel costs to zero for the keys statement (SetKeysParallelCostsAsync).
SET LOCAL parallel_setup_cost TO 0;
SET LOCAL parallel_tuple_cost TO 0;

-- Past :days days ending now: the window is [now - :days days, now) on the UTC clock, and the end is open ($3 is NULL).
SELECT to_char(now() AT TIME ZONE 'UTC' - make_interval(days => :days), 'YYYY-MM-DD HH24:MI:SS.US') AS read_start,
       ((now() AT TIME ZONE 'UTC' - make_interval(days => :days))::date
        + CASE WHEN (now() AT TIME ZONE 'UTC' - make_interval(days => :days))::time > time '00:00' THEN 1 ELSE 0 END) AS first_day,
       (now() AT TIME ZONE 'UTC')::date AS after_last
\gset

-- The served run: the product's ServedDaysSql over the window's whole days, then the longest unbroken run of those days.
WITH d AS (
SELECT b.day_utc
FROM collect.query_store_closed_day_built AS b
WHERE b.server_id = :server_id
  AND b.day_utc >= :'first_day'::date
  AND b.day_utc < :'after_last'::date
  AND b.day_utc >= ((COALESCE(NULL::timestamp, now() AT TIME ZONE 'UTC') - make_interval(days => :horizon)) + interval '1 day' - interval '1 microsecond')::date
  AND NOT b.rebuild_needed
  AND NOT b.removed
  AND (SELECT max(n.built_at) FROM collect.query_store_closed_day_built AS n WHERE n.server_id = :server_id AND NOT n.removed)
      >= (now() AT TIME ZONE 'UTC') - interval '36 hours'
ORDER BY b.day_utc
),
g AS (SELECT day_utc, day_utc - (row_number() OVER (ORDER BY day_utc))::integer AS grp FROM d),
r AS (SELECT min(day_utc) AS s, max(day_utc) + 1 AS e, count(*) AS n FROM g GROUP BY grp ORDER BY count(*) DESC, min(day_utc) DESC LIMIT 1)
SELECT to_char(s, 'YYYY-MM-DD') AS run_start, to_char(e, 'YYYY-MM-DD') AS run_end, n AS run_days FROM r
\gset
\echo '== window from' :read_start 'served run' :run_start 'to' :run_end '(' :run_days 'built days )'

\echo '== STATEMENT 1: the keys statement'
EXPLAIN (ANALYZE, BUFFERS, SETTINGS)
WITH deduped AS NOT MATERIALIZED (
    SELECT
        database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role,
        module_name, execution_count, CAST(avg_duration_us AS double precision) * execution_count AS avg_duration_us_wsum, CAST(avg_cpu_time_us AS double precision) * execution_count AS avg_cpu_time_us_wsum, CAST(avg_logical_io_reads AS double precision) * execution_count AS avg_logical_io_reads_wsum, CAST(avg_logical_io_writes AS double precision) * execution_count AS avg_logical_io_writes_wsum, CAST(avg_physical_io_reads AS double precision) * execution_count AS avg_physical_io_reads_wsum, CAST(avg_rowcount AS double precision) * execution_count AS avg_rowcount_wsum, CAST(avg_clr_time_us AS double precision) * execution_count AS avg_clr_time_us_wsum, CAST(avg_tempdb_space_used AS double precision) * execution_count AS avg_tempdb_space_used_wsum, CAST(avg_log_bytes_used AS double precision) * execution_count AS avg_log_bytes_used_wsum, CAST(avg_query_max_used_memory AS double precision) * execution_count AS avg_query_max_used_memory_wsum, CAST(avg_num_physical_io_reads AS double precision) * execution_count AS avg_num_physical_io_reads_wsum, CAST(min_duration_us AS double precision) AS min_duration_us, CAST(max_duration_us AS double precision) AS max_duration_us, CAST(min_cpu_time_us AS double precision) AS min_cpu_time_us, CAST(max_cpu_time_us AS double precision) AS max_cpu_time_us, CAST(min_logical_io_reads AS double precision) AS min_logical_io_reads, CAST(max_logical_io_reads AS double precision) AS max_logical_io_reads, CAST(min_logical_io_writes AS double precision) AS min_logical_io_writes, CAST(max_logical_io_writes AS double precision) AS max_logical_io_writes, CAST(min_physical_io_reads AS double precision) AS min_physical_io_reads, CAST(max_physical_io_reads AS double precision) AS max_physical_io_reads, CAST(min_clr_time_us AS double precision) AS min_clr_time_us, CAST(max_clr_time_us AS double precision) AS max_clr_time_us, CAST(min_rowcount AS double precision) AS min_rowcount, CAST(max_rowcount AS double precision) AS max_rowcount, CAST(min_log_bytes_used AS double precision) AS min_log_bytes_used, CAST(max_log_bytes_used AS double precision) AS max_log_bytes_used, CAST(min_tempdb_space_used AS double precision) AS min_tempdb_space_used, CAST(max_tempdb_space_used AS double precision) AS max_tempdb_space_used, CAST(min_query_max_used_memory AS double precision) AS min_query_max_used_memory, CAST(max_query_max_used_memory AS double precision) AS max_query_max_used_memory, CAST(min_num_physical_io_reads AS double precision) AS min_num_physical_io_reads, CAST(max_num_physical_io_reads AS double precision) AS max_num_physical_io_reads, min_dop, max_dop, last_execution_time, query_plan_hash, is_forced_plan, plan_forcing_type, first_execution_time, plan_type, force_failure_count, last_force_failure_reason, compatibility_level,
        1 AS rn
    FROM query_store_interval_wide
    WHERE server_id = :server_id
    AND   interval_start_time_utc IS NOT NULL
    AND   interval_start_time_utc >= :'read_start'::timestamp
    AND   interval_start_time_utc < :'run_start'::timestamp::timestamp
    AND   first_execution_time >= :'read_start'::timestamp - interval '60 minutes'
    AND   first_execution_time <= :'run_start'::timestamp::timestamp + :slack
    AND   (NULL::text[]::text[] IS NULL OR database_name = ANY(NULL::text[]))
    
    UNION ALL
    SELECT
        database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role,
        module_name, execution_count, CAST(avg_duration_us AS double precision) * execution_count AS avg_duration_us_wsum, CAST(avg_cpu_time_us AS double precision) * execution_count AS avg_cpu_time_us_wsum, CAST(avg_logical_io_reads AS double precision) * execution_count AS avg_logical_io_reads_wsum, CAST(avg_logical_io_writes AS double precision) * execution_count AS avg_logical_io_writes_wsum, CAST(avg_physical_io_reads AS double precision) * execution_count AS avg_physical_io_reads_wsum, CAST(avg_rowcount AS double precision) * execution_count AS avg_rowcount_wsum, CAST(avg_clr_time_us AS double precision) * execution_count AS avg_clr_time_us_wsum, CAST(avg_tempdb_space_used AS double precision) * execution_count AS avg_tempdb_space_used_wsum, CAST(avg_log_bytes_used AS double precision) * execution_count AS avg_log_bytes_used_wsum, CAST(avg_query_max_used_memory AS double precision) * execution_count AS avg_query_max_used_memory_wsum, CAST(avg_num_physical_io_reads AS double precision) * execution_count AS avg_num_physical_io_reads_wsum, CAST(min_duration_us AS double precision) AS min_duration_us, CAST(max_duration_us AS double precision) AS max_duration_us, CAST(min_cpu_time_us AS double precision) AS min_cpu_time_us, CAST(max_cpu_time_us AS double precision) AS max_cpu_time_us, CAST(min_logical_io_reads AS double precision) AS min_logical_io_reads, CAST(max_logical_io_reads AS double precision) AS max_logical_io_reads, CAST(min_logical_io_writes AS double precision) AS min_logical_io_writes, CAST(max_logical_io_writes AS double precision) AS max_logical_io_writes, CAST(min_physical_io_reads AS double precision) AS min_physical_io_reads, CAST(max_physical_io_reads AS double precision) AS max_physical_io_reads, CAST(min_clr_time_us AS double precision) AS min_clr_time_us, CAST(max_clr_time_us AS double precision) AS max_clr_time_us, CAST(min_rowcount AS double precision) AS min_rowcount, CAST(max_rowcount AS double precision) AS max_rowcount, CAST(min_log_bytes_used AS double precision) AS min_log_bytes_used, CAST(max_log_bytes_used AS double precision) AS max_log_bytes_used, CAST(min_tempdb_space_used AS double precision) AS min_tempdb_space_used, CAST(max_tempdb_space_used AS double precision) AS max_tempdb_space_used, CAST(min_query_max_used_memory AS double precision) AS min_query_max_used_memory, CAST(max_query_max_used_memory AS double precision) AS max_query_max_used_memory, CAST(min_num_physical_io_reads AS double precision) AS min_num_physical_io_reads, CAST(max_num_physical_io_reads AS double precision) AS max_num_physical_io_reads, min_dop, max_dop, last_execution_time, query_plan_hash, is_forced_plan, plan_forcing_type, first_execution_time, plan_type, force_failure_count, last_force_failure_reason, compatibility_level,
        1 AS rn
    FROM query_store_interval_wide
    WHERE server_id = :server_id
    AND   interval_start_time_utc IS NULL
    AND   collection_time >= :'read_start'::timestamp
    AND   collection_time < :'run_start'::timestamp::timestamp
    AND   first_execution_time >= :'read_start'::timestamp - interval '1560 minutes'
    AND   first_execution_time <= :'run_start'::timestamp::timestamp + interval '1500 minutes'
    AND   (NULL::text[]::text[] IS NULL OR database_name = ANY(NULL::text[]))
    
    UNION ALL
    SELECT
        database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role,
        module_name, execution_count, CAST(avg_duration_us AS double precision) * execution_count AS avg_duration_us_wsum, CAST(avg_cpu_time_us AS double precision) * execution_count AS avg_cpu_time_us_wsum, CAST(avg_logical_io_reads AS double precision) * execution_count AS avg_logical_io_reads_wsum, CAST(avg_logical_io_writes AS double precision) * execution_count AS avg_logical_io_writes_wsum, CAST(avg_physical_io_reads AS double precision) * execution_count AS avg_physical_io_reads_wsum, CAST(avg_rowcount AS double precision) * execution_count AS avg_rowcount_wsum, CAST(avg_clr_time_us AS double precision) * execution_count AS avg_clr_time_us_wsum, CAST(avg_tempdb_space_used AS double precision) * execution_count AS avg_tempdb_space_used_wsum, CAST(avg_log_bytes_used AS double precision) * execution_count AS avg_log_bytes_used_wsum, CAST(avg_query_max_used_memory AS double precision) * execution_count AS avg_query_max_used_memory_wsum, CAST(avg_num_physical_io_reads AS double precision) * execution_count AS avg_num_physical_io_reads_wsum, CAST(min_duration_us AS double precision) AS min_duration_us, CAST(max_duration_us AS double precision) AS max_duration_us, CAST(min_cpu_time_us AS double precision) AS min_cpu_time_us, CAST(max_cpu_time_us AS double precision) AS max_cpu_time_us, CAST(min_logical_io_reads AS double precision) AS min_logical_io_reads, CAST(max_logical_io_reads AS double precision) AS max_logical_io_reads, CAST(min_logical_io_writes AS double precision) AS min_logical_io_writes, CAST(max_logical_io_writes AS double precision) AS max_logical_io_writes, CAST(min_physical_io_reads AS double precision) AS min_physical_io_reads, CAST(max_physical_io_reads AS double precision) AS max_physical_io_reads, CAST(min_clr_time_us AS double precision) AS min_clr_time_us, CAST(max_clr_time_us AS double precision) AS max_clr_time_us, CAST(min_rowcount AS double precision) AS min_rowcount, CAST(max_rowcount AS double precision) AS max_rowcount, CAST(min_log_bytes_used AS double precision) AS min_log_bytes_used, CAST(max_log_bytes_used AS double precision) AS max_log_bytes_used, CAST(min_tempdb_space_used AS double precision) AS min_tempdb_space_used, CAST(max_tempdb_space_used AS double precision) AS max_tempdb_space_used, CAST(min_query_max_used_memory AS double precision) AS min_query_max_used_memory, CAST(max_query_max_used_memory AS double precision) AS max_query_max_used_memory, CAST(min_num_physical_io_reads AS double precision) AS min_num_physical_io_reads, CAST(max_num_physical_io_reads AS double precision) AS max_num_physical_io_reads, min_dop, max_dop, last_execution_time, query_plan_hash, is_forced_plan, plan_forcing_type, first_execution_time, plan_type, force_failure_count, last_force_failure_reason, compatibility_level,
        1 AS rn
    FROM query_store_interval_wide
    WHERE server_id = :server_id
    AND   interval_start_time_utc IS NOT NULL
    AND   interval_start_time_utc >= :'run_end'::timestamp::timestamp
    AND   (NULL::timestamp::timestamp IS NULL OR interval_start_time_utc < NULL::timestamp)
    AND   first_execution_time >= :'run_end'::timestamp::timestamp - interval '60 minutes'
    AND   (NULL::timestamp::timestamp IS NULL OR first_execution_time <= NULL::timestamp + :slack)
    AND   (NULL::text[]::text[] IS NULL OR database_name = ANY(NULL::text[]))
    
    UNION ALL
    SELECT
        database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role,
        module_name, execution_count, CAST(avg_duration_us AS double precision) * execution_count AS avg_duration_us_wsum, CAST(avg_cpu_time_us AS double precision) * execution_count AS avg_cpu_time_us_wsum, CAST(avg_logical_io_reads AS double precision) * execution_count AS avg_logical_io_reads_wsum, CAST(avg_logical_io_writes AS double precision) * execution_count AS avg_logical_io_writes_wsum, CAST(avg_physical_io_reads AS double precision) * execution_count AS avg_physical_io_reads_wsum, CAST(avg_rowcount AS double precision) * execution_count AS avg_rowcount_wsum, CAST(avg_clr_time_us AS double precision) * execution_count AS avg_clr_time_us_wsum, CAST(avg_tempdb_space_used AS double precision) * execution_count AS avg_tempdb_space_used_wsum, CAST(avg_log_bytes_used AS double precision) * execution_count AS avg_log_bytes_used_wsum, CAST(avg_query_max_used_memory AS double precision) * execution_count AS avg_query_max_used_memory_wsum, CAST(avg_num_physical_io_reads AS double precision) * execution_count AS avg_num_physical_io_reads_wsum, CAST(min_duration_us AS double precision) AS min_duration_us, CAST(max_duration_us AS double precision) AS max_duration_us, CAST(min_cpu_time_us AS double precision) AS min_cpu_time_us, CAST(max_cpu_time_us AS double precision) AS max_cpu_time_us, CAST(min_logical_io_reads AS double precision) AS min_logical_io_reads, CAST(max_logical_io_reads AS double precision) AS max_logical_io_reads, CAST(min_logical_io_writes AS double precision) AS min_logical_io_writes, CAST(max_logical_io_writes AS double precision) AS max_logical_io_writes, CAST(min_physical_io_reads AS double precision) AS min_physical_io_reads, CAST(max_physical_io_reads AS double precision) AS max_physical_io_reads, CAST(min_clr_time_us AS double precision) AS min_clr_time_us, CAST(max_clr_time_us AS double precision) AS max_clr_time_us, CAST(min_rowcount AS double precision) AS min_rowcount, CAST(max_rowcount AS double precision) AS max_rowcount, CAST(min_log_bytes_used AS double precision) AS min_log_bytes_used, CAST(max_log_bytes_used AS double precision) AS max_log_bytes_used, CAST(min_tempdb_space_used AS double precision) AS min_tempdb_space_used, CAST(max_tempdb_space_used AS double precision) AS max_tempdb_space_used, CAST(min_query_max_used_memory AS double precision) AS min_query_max_used_memory, CAST(max_query_max_used_memory AS double precision) AS max_query_max_used_memory, CAST(min_num_physical_io_reads AS double precision) AS min_num_physical_io_reads, CAST(max_num_physical_io_reads AS double precision) AS max_num_physical_io_reads, min_dop, max_dop, last_execution_time, query_plan_hash, is_forced_plan, plan_forcing_type, first_execution_time, plan_type, force_failure_count, last_force_failure_reason, compatibility_level,
        1 AS rn
    FROM query_store_interval_wide
    WHERE server_id = :server_id
    AND   interval_start_time_utc IS NULL
    AND   collection_time >= :'run_end'::timestamp::timestamp
    AND   (NULL::timestamp::timestamp IS NULL OR collection_time < NULL::timestamp)
    AND   first_execution_time >= :'run_end'::timestamp::timestamp - interval '1560 minutes'
    AND   (NULL::timestamp::timestamp IS NULL OR first_execution_time <= NULL::timestamp + interval '1500 minutes')
    AND   (NULL::text[]::text[] IS NULL OR database_name = ANY(NULL::text[]))
    
    UNION ALL
    SELECT
        database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role,
        module_name, execution_count, avg_duration_us_wsum, avg_cpu_time_us_wsum, avg_logical_io_reads_wsum, avg_logical_io_writes_wsum, avg_physical_io_reads_wsum, avg_rowcount_wsum, avg_clr_time_us_wsum, avg_tempdb_space_used_wsum, avg_log_bytes_used_wsum, avg_query_max_used_memory_wsum, avg_num_physical_io_reads_wsum, min_duration_us, max_duration_us, min_cpu_time_us, max_cpu_time_us, min_logical_io_reads, max_logical_io_reads, min_logical_io_writes, max_logical_io_writes, min_physical_io_reads, max_physical_io_reads, min_clr_time_us, max_clr_time_us, min_rowcount, max_rowcount, min_log_bytes_used, max_log_bytes_used, min_tempdb_space_used, max_tempdb_space_used, min_query_max_used_memory, max_query_max_used_memory, min_num_physical_io_reads, max_num_physical_io_reads, min_dop, max_dop, last_execution_time, query_plan_hash, is_forced_plan, plan_forcing_type, first_execution_time, plan_type, force_failure_count, last_force_failure_reason, compatibility_level,
        1 AS rn
    FROM query_store_grid_daily
    WHERE server_id = :server_id
    AND   day_utc >= CAST(:'run_start'::timestamp::timestamp AS date)
    AND   day_utc < CAST(:'run_end'::timestamp::timestamp AS date)
    AND   (NULL::text[]::text[] IS NULL OR database_name = ANY(NULL::text[]))
    
),
keys AS (
    SELECT
        database_name,
        query_id,
        plan_id,
        query_hash,
        execution_type_desc,
        replica_role,
        SUM(avg_duration_us_wsum) AS rank_cost
    FROM deduped
    WHERE rn = 1
    /*SELFKEY:deduped*/
    /*TAG:hash:query_hash*/
    GROUP BY database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role
    ORDER BY SUM(avg_duration_us_wsum) DESC, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role
    LIMIT 250
)
SELECT database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role FROM keys
ORDER BY rank_cost DESC, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role;

-- The kept keys, as the Viewer holds them: the first round fetches the first top + 5 keys in rank order, as arrays.
WITH k AS MATERIALIZED (
WITH deduped AS NOT MATERIALIZED (
    SELECT
        database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role,
        module_name, execution_count, CAST(avg_duration_us AS double precision) * execution_count AS avg_duration_us_wsum, CAST(avg_cpu_time_us AS double precision) * execution_count AS avg_cpu_time_us_wsum, CAST(avg_logical_io_reads AS double precision) * execution_count AS avg_logical_io_reads_wsum, CAST(avg_logical_io_writes AS double precision) * execution_count AS avg_logical_io_writes_wsum, CAST(avg_physical_io_reads AS double precision) * execution_count AS avg_physical_io_reads_wsum, CAST(avg_rowcount AS double precision) * execution_count AS avg_rowcount_wsum, CAST(avg_clr_time_us AS double precision) * execution_count AS avg_clr_time_us_wsum, CAST(avg_tempdb_space_used AS double precision) * execution_count AS avg_tempdb_space_used_wsum, CAST(avg_log_bytes_used AS double precision) * execution_count AS avg_log_bytes_used_wsum, CAST(avg_query_max_used_memory AS double precision) * execution_count AS avg_query_max_used_memory_wsum, CAST(avg_num_physical_io_reads AS double precision) * execution_count AS avg_num_physical_io_reads_wsum, CAST(min_duration_us AS double precision) AS min_duration_us, CAST(max_duration_us AS double precision) AS max_duration_us, CAST(min_cpu_time_us AS double precision) AS min_cpu_time_us, CAST(max_cpu_time_us AS double precision) AS max_cpu_time_us, CAST(min_logical_io_reads AS double precision) AS min_logical_io_reads, CAST(max_logical_io_reads AS double precision) AS max_logical_io_reads, CAST(min_logical_io_writes AS double precision) AS min_logical_io_writes, CAST(max_logical_io_writes AS double precision) AS max_logical_io_writes, CAST(min_physical_io_reads AS double precision) AS min_physical_io_reads, CAST(max_physical_io_reads AS double precision) AS max_physical_io_reads, CAST(min_clr_time_us AS double precision) AS min_clr_time_us, CAST(max_clr_time_us AS double precision) AS max_clr_time_us, CAST(min_rowcount AS double precision) AS min_rowcount, CAST(max_rowcount AS double precision) AS max_rowcount, CAST(min_log_bytes_used AS double precision) AS min_log_bytes_used, CAST(max_log_bytes_used AS double precision) AS max_log_bytes_used, CAST(min_tempdb_space_used AS double precision) AS min_tempdb_space_used, CAST(max_tempdb_space_used AS double precision) AS max_tempdb_space_used, CAST(min_query_max_used_memory AS double precision) AS min_query_max_used_memory, CAST(max_query_max_used_memory AS double precision) AS max_query_max_used_memory, CAST(min_num_physical_io_reads AS double precision) AS min_num_physical_io_reads, CAST(max_num_physical_io_reads AS double precision) AS max_num_physical_io_reads, min_dop, max_dop, last_execution_time, query_plan_hash, is_forced_plan, plan_forcing_type, first_execution_time, plan_type, force_failure_count, last_force_failure_reason, compatibility_level,
        1 AS rn
    FROM query_store_interval_wide
    WHERE server_id = :server_id
    AND   interval_start_time_utc IS NOT NULL
    AND   interval_start_time_utc >= :'read_start'::timestamp
    AND   interval_start_time_utc < :'run_start'::timestamp::timestamp
    AND   first_execution_time >= :'read_start'::timestamp - interval '60 minutes'
    AND   first_execution_time <= :'run_start'::timestamp::timestamp + :slack
    AND   (NULL::text[]::text[] IS NULL OR database_name = ANY(NULL::text[]))
    
    UNION ALL
    SELECT
        database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role,
        module_name, execution_count, CAST(avg_duration_us AS double precision) * execution_count AS avg_duration_us_wsum, CAST(avg_cpu_time_us AS double precision) * execution_count AS avg_cpu_time_us_wsum, CAST(avg_logical_io_reads AS double precision) * execution_count AS avg_logical_io_reads_wsum, CAST(avg_logical_io_writes AS double precision) * execution_count AS avg_logical_io_writes_wsum, CAST(avg_physical_io_reads AS double precision) * execution_count AS avg_physical_io_reads_wsum, CAST(avg_rowcount AS double precision) * execution_count AS avg_rowcount_wsum, CAST(avg_clr_time_us AS double precision) * execution_count AS avg_clr_time_us_wsum, CAST(avg_tempdb_space_used AS double precision) * execution_count AS avg_tempdb_space_used_wsum, CAST(avg_log_bytes_used AS double precision) * execution_count AS avg_log_bytes_used_wsum, CAST(avg_query_max_used_memory AS double precision) * execution_count AS avg_query_max_used_memory_wsum, CAST(avg_num_physical_io_reads AS double precision) * execution_count AS avg_num_physical_io_reads_wsum, CAST(min_duration_us AS double precision) AS min_duration_us, CAST(max_duration_us AS double precision) AS max_duration_us, CAST(min_cpu_time_us AS double precision) AS min_cpu_time_us, CAST(max_cpu_time_us AS double precision) AS max_cpu_time_us, CAST(min_logical_io_reads AS double precision) AS min_logical_io_reads, CAST(max_logical_io_reads AS double precision) AS max_logical_io_reads, CAST(min_logical_io_writes AS double precision) AS min_logical_io_writes, CAST(max_logical_io_writes AS double precision) AS max_logical_io_writes, CAST(min_physical_io_reads AS double precision) AS min_physical_io_reads, CAST(max_physical_io_reads AS double precision) AS max_physical_io_reads, CAST(min_clr_time_us AS double precision) AS min_clr_time_us, CAST(max_clr_time_us AS double precision) AS max_clr_time_us, CAST(min_rowcount AS double precision) AS min_rowcount, CAST(max_rowcount AS double precision) AS max_rowcount, CAST(min_log_bytes_used AS double precision) AS min_log_bytes_used, CAST(max_log_bytes_used AS double precision) AS max_log_bytes_used, CAST(min_tempdb_space_used AS double precision) AS min_tempdb_space_used, CAST(max_tempdb_space_used AS double precision) AS max_tempdb_space_used, CAST(min_query_max_used_memory AS double precision) AS min_query_max_used_memory, CAST(max_query_max_used_memory AS double precision) AS max_query_max_used_memory, CAST(min_num_physical_io_reads AS double precision) AS min_num_physical_io_reads, CAST(max_num_physical_io_reads AS double precision) AS max_num_physical_io_reads, min_dop, max_dop, last_execution_time, query_plan_hash, is_forced_plan, plan_forcing_type, first_execution_time, plan_type, force_failure_count, last_force_failure_reason, compatibility_level,
        1 AS rn
    FROM query_store_interval_wide
    WHERE server_id = :server_id
    AND   interval_start_time_utc IS NULL
    AND   collection_time >= :'read_start'::timestamp
    AND   collection_time < :'run_start'::timestamp::timestamp
    AND   first_execution_time >= :'read_start'::timestamp - interval '1560 minutes'
    AND   first_execution_time <= :'run_start'::timestamp::timestamp + interval '1500 minutes'
    AND   (NULL::text[]::text[] IS NULL OR database_name = ANY(NULL::text[]))
    
    UNION ALL
    SELECT
        database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role,
        module_name, execution_count, CAST(avg_duration_us AS double precision) * execution_count AS avg_duration_us_wsum, CAST(avg_cpu_time_us AS double precision) * execution_count AS avg_cpu_time_us_wsum, CAST(avg_logical_io_reads AS double precision) * execution_count AS avg_logical_io_reads_wsum, CAST(avg_logical_io_writes AS double precision) * execution_count AS avg_logical_io_writes_wsum, CAST(avg_physical_io_reads AS double precision) * execution_count AS avg_physical_io_reads_wsum, CAST(avg_rowcount AS double precision) * execution_count AS avg_rowcount_wsum, CAST(avg_clr_time_us AS double precision) * execution_count AS avg_clr_time_us_wsum, CAST(avg_tempdb_space_used AS double precision) * execution_count AS avg_tempdb_space_used_wsum, CAST(avg_log_bytes_used AS double precision) * execution_count AS avg_log_bytes_used_wsum, CAST(avg_query_max_used_memory AS double precision) * execution_count AS avg_query_max_used_memory_wsum, CAST(avg_num_physical_io_reads AS double precision) * execution_count AS avg_num_physical_io_reads_wsum, CAST(min_duration_us AS double precision) AS min_duration_us, CAST(max_duration_us AS double precision) AS max_duration_us, CAST(min_cpu_time_us AS double precision) AS min_cpu_time_us, CAST(max_cpu_time_us AS double precision) AS max_cpu_time_us, CAST(min_logical_io_reads AS double precision) AS min_logical_io_reads, CAST(max_logical_io_reads AS double precision) AS max_logical_io_reads, CAST(min_logical_io_writes AS double precision) AS min_logical_io_writes, CAST(max_logical_io_writes AS double precision) AS max_logical_io_writes, CAST(min_physical_io_reads AS double precision) AS min_physical_io_reads, CAST(max_physical_io_reads AS double precision) AS max_physical_io_reads, CAST(min_clr_time_us AS double precision) AS min_clr_time_us, CAST(max_clr_time_us AS double precision) AS max_clr_time_us, CAST(min_rowcount AS double precision) AS min_rowcount, CAST(max_rowcount AS double precision) AS max_rowcount, CAST(min_log_bytes_used AS double precision) AS min_log_bytes_used, CAST(max_log_bytes_used AS double precision) AS max_log_bytes_used, CAST(min_tempdb_space_used AS double precision) AS min_tempdb_space_used, CAST(max_tempdb_space_used AS double precision) AS max_tempdb_space_used, CAST(min_query_max_used_memory AS double precision) AS min_query_max_used_memory, CAST(max_query_max_used_memory AS double precision) AS max_query_max_used_memory, CAST(min_num_physical_io_reads AS double precision) AS min_num_physical_io_reads, CAST(max_num_physical_io_reads AS double precision) AS max_num_physical_io_reads, min_dop, max_dop, last_execution_time, query_plan_hash, is_forced_plan, plan_forcing_type, first_execution_time, plan_type, force_failure_count, last_force_failure_reason, compatibility_level,
        1 AS rn
    FROM query_store_interval_wide
    WHERE server_id = :server_id
    AND   interval_start_time_utc IS NOT NULL
    AND   interval_start_time_utc >= :'run_end'::timestamp::timestamp
    AND   (NULL::timestamp::timestamp IS NULL OR interval_start_time_utc < NULL::timestamp)
    AND   first_execution_time >= :'run_end'::timestamp::timestamp - interval '60 minutes'
    AND   (NULL::timestamp::timestamp IS NULL OR first_execution_time <= NULL::timestamp + :slack)
    AND   (NULL::text[]::text[] IS NULL OR database_name = ANY(NULL::text[]))
    
    UNION ALL
    SELECT
        database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role,
        module_name, execution_count, CAST(avg_duration_us AS double precision) * execution_count AS avg_duration_us_wsum, CAST(avg_cpu_time_us AS double precision) * execution_count AS avg_cpu_time_us_wsum, CAST(avg_logical_io_reads AS double precision) * execution_count AS avg_logical_io_reads_wsum, CAST(avg_logical_io_writes AS double precision) * execution_count AS avg_logical_io_writes_wsum, CAST(avg_physical_io_reads AS double precision) * execution_count AS avg_physical_io_reads_wsum, CAST(avg_rowcount AS double precision) * execution_count AS avg_rowcount_wsum, CAST(avg_clr_time_us AS double precision) * execution_count AS avg_clr_time_us_wsum, CAST(avg_tempdb_space_used AS double precision) * execution_count AS avg_tempdb_space_used_wsum, CAST(avg_log_bytes_used AS double precision) * execution_count AS avg_log_bytes_used_wsum, CAST(avg_query_max_used_memory AS double precision) * execution_count AS avg_query_max_used_memory_wsum, CAST(avg_num_physical_io_reads AS double precision) * execution_count AS avg_num_physical_io_reads_wsum, CAST(min_duration_us AS double precision) AS min_duration_us, CAST(max_duration_us AS double precision) AS max_duration_us, CAST(min_cpu_time_us AS double precision) AS min_cpu_time_us, CAST(max_cpu_time_us AS double precision) AS max_cpu_time_us, CAST(min_logical_io_reads AS double precision) AS min_logical_io_reads, CAST(max_logical_io_reads AS double precision) AS max_logical_io_reads, CAST(min_logical_io_writes AS double precision) AS min_logical_io_writes, CAST(max_logical_io_writes AS double precision) AS max_logical_io_writes, CAST(min_physical_io_reads AS double precision) AS min_physical_io_reads, CAST(max_physical_io_reads AS double precision) AS max_physical_io_reads, CAST(min_clr_time_us AS double precision) AS min_clr_time_us, CAST(max_clr_time_us AS double precision) AS max_clr_time_us, CAST(min_rowcount AS double precision) AS min_rowcount, CAST(max_rowcount AS double precision) AS max_rowcount, CAST(min_log_bytes_used AS double precision) AS min_log_bytes_used, CAST(max_log_bytes_used AS double precision) AS max_log_bytes_used, CAST(min_tempdb_space_used AS double precision) AS min_tempdb_space_used, CAST(max_tempdb_space_used AS double precision) AS max_tempdb_space_used, CAST(min_query_max_used_memory AS double precision) AS min_query_max_used_memory, CAST(max_query_max_used_memory AS double precision) AS max_query_max_used_memory, CAST(min_num_physical_io_reads AS double precision) AS min_num_physical_io_reads, CAST(max_num_physical_io_reads AS double precision) AS max_num_physical_io_reads, min_dop, max_dop, last_execution_time, query_plan_hash, is_forced_plan, plan_forcing_type, first_execution_time, plan_type, force_failure_count, last_force_failure_reason, compatibility_level,
        1 AS rn
    FROM query_store_interval_wide
    WHERE server_id = :server_id
    AND   interval_start_time_utc IS NULL
    AND   collection_time >= :'run_end'::timestamp::timestamp
    AND   (NULL::timestamp::timestamp IS NULL OR collection_time < NULL::timestamp)
    AND   first_execution_time >= :'run_end'::timestamp::timestamp - interval '1560 minutes'
    AND   (NULL::timestamp::timestamp IS NULL OR first_execution_time <= NULL::timestamp + interval '1500 minutes')
    AND   (NULL::text[]::text[] IS NULL OR database_name = ANY(NULL::text[]))
    
    UNION ALL
    SELECT
        database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role,
        module_name, execution_count, avg_duration_us_wsum, avg_cpu_time_us_wsum, avg_logical_io_reads_wsum, avg_logical_io_writes_wsum, avg_physical_io_reads_wsum, avg_rowcount_wsum, avg_clr_time_us_wsum, avg_tempdb_space_used_wsum, avg_log_bytes_used_wsum, avg_query_max_used_memory_wsum, avg_num_physical_io_reads_wsum, min_duration_us, max_duration_us, min_cpu_time_us, max_cpu_time_us, min_logical_io_reads, max_logical_io_reads, min_logical_io_writes, max_logical_io_writes, min_physical_io_reads, max_physical_io_reads, min_clr_time_us, max_clr_time_us, min_rowcount, max_rowcount, min_log_bytes_used, max_log_bytes_used, min_tempdb_space_used, max_tempdb_space_used, min_query_max_used_memory, max_query_max_used_memory, min_num_physical_io_reads, max_num_physical_io_reads, min_dop, max_dop, last_execution_time, query_plan_hash, is_forced_plan, plan_forcing_type, first_execution_time, plan_type, force_failure_count, last_force_failure_reason, compatibility_level,
        1 AS rn
    FROM query_store_grid_daily
    WHERE server_id = :server_id
    AND   day_utc >= CAST(:'run_start'::timestamp::timestamp AS date)
    AND   day_utc < CAST(:'run_end'::timestamp::timestamp AS date)
    AND   (NULL::text[]::text[] IS NULL OR database_name = ANY(NULL::text[]))
    
),
keys AS (
    SELECT
        database_name,
        query_id,
        plan_id,
        query_hash,
        execution_type_desc,
        replica_role,
        SUM(avg_duration_us_wsum) AS rank_cost
    FROM deduped
    WHERE rn = 1
    /*SELFKEY:deduped*/
    /*TAG:hash:query_hash*/
    GROUP BY database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role
    ORDER BY SUM(avg_duration_us_wsum) DESC, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role
    LIMIT 250
)
SELECT database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role FROM keys
ORDER BY rank_cost DESC, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role
),
n AS (SELECT *, row_number() OVER () AS rn FROM k),
f AS (SELECT * FROM n WHERE rn <= :top + 5)
SELECT count(*) AS kept,
       quote_nullable((array_agg(database_name ORDER BY rn))::text) || '::text[]' AS k_db,
       quote_nullable((array_agg(query_id ORDER BY rn))::text) || '::bigint[]' AS k_id,
       quote_nullable((array_agg(plan_id ORDER BY rn))::text) || '::bigint[]' AS k_plan,
       quote_nullable((array_agg(query_hash ORDER BY rn))::text) || '::text[]' AS k_hash,
       quote_nullable((array_agg(execution_type_desc ORDER BY rn))::text) || '::text[]' AS k_et,
       quote_nullable((array_agg(replica_role ORDER BY rn))::text) || '::text[]' AS k_role,
       CASE WHEN bool_or(database_name IS NULL OR query_id IS NULL) THEN 'NULL::text[]'
            ELSE quote_nullable((array_agg(DISTINCT database_name))::text) || '::text[]' END AS f_db,
       CASE WHEN bool_or(database_name IS NULL OR query_id IS NULL) THEN 'NULL::bigint[]'
            ELSE quote_nullable((array_agg(DISTINCT query_id))::text) || '::bigint[]' END AS f_id
FROM f
\gset
\echo '== kept keys in the first round:' :kept

-- SetPerKeyFetchPlanAsync: the parallel costs back to their defaults and plain index scans off, for the by-keys statement alone.
SET LOCAL parallel_setup_cost TO DEFAULT;
SET LOCAL parallel_tuple_cost TO DEFAULT;
SET LOCAL enable_indexscan TO off;

\echo '== STATEMENT 2: the by-keys statement'
EXPLAIN (ANALYZE, BUFFERS, SETTINGS)
WITH deduped AS NOT MATERIALIZED (
    SELECT
        database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role,
        module_name, execution_count, CAST(avg_duration_us AS double precision) * execution_count AS avg_duration_us_wsum, CAST(avg_cpu_time_us AS double precision) * execution_count AS avg_cpu_time_us_wsum, CAST(avg_logical_io_reads AS double precision) * execution_count AS avg_logical_io_reads_wsum, CAST(avg_logical_io_writes AS double precision) * execution_count AS avg_logical_io_writes_wsum, CAST(avg_physical_io_reads AS double precision) * execution_count AS avg_physical_io_reads_wsum, CAST(avg_rowcount AS double precision) * execution_count AS avg_rowcount_wsum, CAST(avg_clr_time_us AS double precision) * execution_count AS avg_clr_time_us_wsum, CAST(avg_tempdb_space_used AS double precision) * execution_count AS avg_tempdb_space_used_wsum, CAST(avg_log_bytes_used AS double precision) * execution_count AS avg_log_bytes_used_wsum, CAST(avg_query_max_used_memory AS double precision) * execution_count AS avg_query_max_used_memory_wsum, CAST(avg_num_physical_io_reads AS double precision) * execution_count AS avg_num_physical_io_reads_wsum, CAST(min_duration_us AS double precision) AS min_duration_us, CAST(max_duration_us AS double precision) AS max_duration_us, CAST(min_cpu_time_us AS double precision) AS min_cpu_time_us, CAST(max_cpu_time_us AS double precision) AS max_cpu_time_us, CAST(min_logical_io_reads AS double precision) AS min_logical_io_reads, CAST(max_logical_io_reads AS double precision) AS max_logical_io_reads, CAST(min_logical_io_writes AS double precision) AS min_logical_io_writes, CAST(max_logical_io_writes AS double precision) AS max_logical_io_writes, CAST(min_physical_io_reads AS double precision) AS min_physical_io_reads, CAST(max_physical_io_reads AS double precision) AS max_physical_io_reads, CAST(min_clr_time_us AS double precision) AS min_clr_time_us, CAST(max_clr_time_us AS double precision) AS max_clr_time_us, CAST(min_rowcount AS double precision) AS min_rowcount, CAST(max_rowcount AS double precision) AS max_rowcount, CAST(min_log_bytes_used AS double precision) AS min_log_bytes_used, CAST(max_log_bytes_used AS double precision) AS max_log_bytes_used, CAST(min_tempdb_space_used AS double precision) AS min_tempdb_space_used, CAST(max_tempdb_space_used AS double precision) AS max_tempdb_space_used, CAST(min_query_max_used_memory AS double precision) AS min_query_max_used_memory, CAST(max_query_max_used_memory AS double precision) AS max_query_max_used_memory, CAST(min_num_physical_io_reads AS double precision) AS min_num_physical_io_reads, CAST(max_num_physical_io_reads AS double precision) AS max_num_physical_io_reads, min_dop, max_dop, last_execution_time, query_plan_hash, is_forced_plan, plan_forcing_type, first_execution_time, plan_type, force_failure_count, last_force_failure_reason, compatibility_level,
        1 AS rn
    FROM query_store_interval_wide
    WHERE server_id = :server_id
    AND   interval_start_time_utc IS NOT NULL
    AND   interval_start_time_utc >= :'read_start'::timestamp
    AND   interval_start_time_utc < :'run_start'::timestamp::timestamp
    AND   first_execution_time >= :'read_start'::timestamp - interval '60 minutes'
    AND   first_execution_time <= :'run_start'::timestamp::timestamp + :slack
    AND   (NULL::text[]::text[] IS NULL OR database_name = ANY(NULL::text[]))
    AND   (:f_db::text[] IS NULL OR database_name = ANY(:f_db))
            AND   (:f_id::bigint[] IS NULL OR query_id = ANY(:f_id))
    UNION ALL
    SELECT
        database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role,
        module_name, execution_count, CAST(avg_duration_us AS double precision) * execution_count AS avg_duration_us_wsum, CAST(avg_cpu_time_us AS double precision) * execution_count AS avg_cpu_time_us_wsum, CAST(avg_logical_io_reads AS double precision) * execution_count AS avg_logical_io_reads_wsum, CAST(avg_logical_io_writes AS double precision) * execution_count AS avg_logical_io_writes_wsum, CAST(avg_physical_io_reads AS double precision) * execution_count AS avg_physical_io_reads_wsum, CAST(avg_rowcount AS double precision) * execution_count AS avg_rowcount_wsum, CAST(avg_clr_time_us AS double precision) * execution_count AS avg_clr_time_us_wsum, CAST(avg_tempdb_space_used AS double precision) * execution_count AS avg_tempdb_space_used_wsum, CAST(avg_log_bytes_used AS double precision) * execution_count AS avg_log_bytes_used_wsum, CAST(avg_query_max_used_memory AS double precision) * execution_count AS avg_query_max_used_memory_wsum, CAST(avg_num_physical_io_reads AS double precision) * execution_count AS avg_num_physical_io_reads_wsum, CAST(min_duration_us AS double precision) AS min_duration_us, CAST(max_duration_us AS double precision) AS max_duration_us, CAST(min_cpu_time_us AS double precision) AS min_cpu_time_us, CAST(max_cpu_time_us AS double precision) AS max_cpu_time_us, CAST(min_logical_io_reads AS double precision) AS min_logical_io_reads, CAST(max_logical_io_reads AS double precision) AS max_logical_io_reads, CAST(min_logical_io_writes AS double precision) AS min_logical_io_writes, CAST(max_logical_io_writes AS double precision) AS max_logical_io_writes, CAST(min_physical_io_reads AS double precision) AS min_physical_io_reads, CAST(max_physical_io_reads AS double precision) AS max_physical_io_reads, CAST(min_clr_time_us AS double precision) AS min_clr_time_us, CAST(max_clr_time_us AS double precision) AS max_clr_time_us, CAST(min_rowcount AS double precision) AS min_rowcount, CAST(max_rowcount AS double precision) AS max_rowcount, CAST(min_log_bytes_used AS double precision) AS min_log_bytes_used, CAST(max_log_bytes_used AS double precision) AS max_log_bytes_used, CAST(min_tempdb_space_used AS double precision) AS min_tempdb_space_used, CAST(max_tempdb_space_used AS double precision) AS max_tempdb_space_used, CAST(min_query_max_used_memory AS double precision) AS min_query_max_used_memory, CAST(max_query_max_used_memory AS double precision) AS max_query_max_used_memory, CAST(min_num_physical_io_reads AS double precision) AS min_num_physical_io_reads, CAST(max_num_physical_io_reads AS double precision) AS max_num_physical_io_reads, min_dop, max_dop, last_execution_time, query_plan_hash, is_forced_plan, plan_forcing_type, first_execution_time, plan_type, force_failure_count, last_force_failure_reason, compatibility_level,
        1 AS rn
    FROM query_store_interval_wide
    WHERE server_id = :server_id
    AND   interval_start_time_utc IS NULL
    AND   collection_time >= :'read_start'::timestamp
    AND   collection_time < :'run_start'::timestamp::timestamp
    AND   first_execution_time >= :'read_start'::timestamp - interval '1560 minutes'
    AND   first_execution_time <= :'run_start'::timestamp::timestamp + interval '1500 minutes'
    AND   (NULL::text[]::text[] IS NULL OR database_name = ANY(NULL::text[]))
    AND   (:f_db::text[] IS NULL OR database_name = ANY(:f_db))
            AND   (:f_id::bigint[] IS NULL OR query_id = ANY(:f_id))
    UNION ALL
    SELECT
        database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role,
        module_name, execution_count, CAST(avg_duration_us AS double precision) * execution_count AS avg_duration_us_wsum, CAST(avg_cpu_time_us AS double precision) * execution_count AS avg_cpu_time_us_wsum, CAST(avg_logical_io_reads AS double precision) * execution_count AS avg_logical_io_reads_wsum, CAST(avg_logical_io_writes AS double precision) * execution_count AS avg_logical_io_writes_wsum, CAST(avg_physical_io_reads AS double precision) * execution_count AS avg_physical_io_reads_wsum, CAST(avg_rowcount AS double precision) * execution_count AS avg_rowcount_wsum, CAST(avg_clr_time_us AS double precision) * execution_count AS avg_clr_time_us_wsum, CAST(avg_tempdb_space_used AS double precision) * execution_count AS avg_tempdb_space_used_wsum, CAST(avg_log_bytes_used AS double precision) * execution_count AS avg_log_bytes_used_wsum, CAST(avg_query_max_used_memory AS double precision) * execution_count AS avg_query_max_used_memory_wsum, CAST(avg_num_physical_io_reads AS double precision) * execution_count AS avg_num_physical_io_reads_wsum, CAST(min_duration_us AS double precision) AS min_duration_us, CAST(max_duration_us AS double precision) AS max_duration_us, CAST(min_cpu_time_us AS double precision) AS min_cpu_time_us, CAST(max_cpu_time_us AS double precision) AS max_cpu_time_us, CAST(min_logical_io_reads AS double precision) AS min_logical_io_reads, CAST(max_logical_io_reads AS double precision) AS max_logical_io_reads, CAST(min_logical_io_writes AS double precision) AS min_logical_io_writes, CAST(max_logical_io_writes AS double precision) AS max_logical_io_writes, CAST(min_physical_io_reads AS double precision) AS min_physical_io_reads, CAST(max_physical_io_reads AS double precision) AS max_physical_io_reads, CAST(min_clr_time_us AS double precision) AS min_clr_time_us, CAST(max_clr_time_us AS double precision) AS max_clr_time_us, CAST(min_rowcount AS double precision) AS min_rowcount, CAST(max_rowcount AS double precision) AS max_rowcount, CAST(min_log_bytes_used AS double precision) AS min_log_bytes_used, CAST(max_log_bytes_used AS double precision) AS max_log_bytes_used, CAST(min_tempdb_space_used AS double precision) AS min_tempdb_space_used, CAST(max_tempdb_space_used AS double precision) AS max_tempdb_space_used, CAST(min_query_max_used_memory AS double precision) AS min_query_max_used_memory, CAST(max_query_max_used_memory AS double precision) AS max_query_max_used_memory, CAST(min_num_physical_io_reads AS double precision) AS min_num_physical_io_reads, CAST(max_num_physical_io_reads AS double precision) AS max_num_physical_io_reads, min_dop, max_dop, last_execution_time, query_plan_hash, is_forced_plan, plan_forcing_type, first_execution_time, plan_type, force_failure_count, last_force_failure_reason, compatibility_level,
        1 AS rn
    FROM query_store_interval_wide
    WHERE server_id = :server_id
    AND   interval_start_time_utc IS NOT NULL
    AND   interval_start_time_utc >= :'run_end'::timestamp::timestamp
    AND   (NULL::timestamp::timestamp IS NULL OR interval_start_time_utc < NULL::timestamp)
    AND   first_execution_time >= :'run_end'::timestamp::timestamp - interval '60 minutes'
    AND   (NULL::timestamp::timestamp IS NULL OR first_execution_time <= NULL::timestamp + :slack)
    AND   (NULL::text[]::text[] IS NULL OR database_name = ANY(NULL::text[]))
    AND   (:f_db::text[] IS NULL OR database_name = ANY(:f_db))
            AND   (:f_id::bigint[] IS NULL OR query_id = ANY(:f_id))
    UNION ALL
    SELECT
        database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role,
        module_name, execution_count, CAST(avg_duration_us AS double precision) * execution_count AS avg_duration_us_wsum, CAST(avg_cpu_time_us AS double precision) * execution_count AS avg_cpu_time_us_wsum, CAST(avg_logical_io_reads AS double precision) * execution_count AS avg_logical_io_reads_wsum, CAST(avg_logical_io_writes AS double precision) * execution_count AS avg_logical_io_writes_wsum, CAST(avg_physical_io_reads AS double precision) * execution_count AS avg_physical_io_reads_wsum, CAST(avg_rowcount AS double precision) * execution_count AS avg_rowcount_wsum, CAST(avg_clr_time_us AS double precision) * execution_count AS avg_clr_time_us_wsum, CAST(avg_tempdb_space_used AS double precision) * execution_count AS avg_tempdb_space_used_wsum, CAST(avg_log_bytes_used AS double precision) * execution_count AS avg_log_bytes_used_wsum, CAST(avg_query_max_used_memory AS double precision) * execution_count AS avg_query_max_used_memory_wsum, CAST(avg_num_physical_io_reads AS double precision) * execution_count AS avg_num_physical_io_reads_wsum, CAST(min_duration_us AS double precision) AS min_duration_us, CAST(max_duration_us AS double precision) AS max_duration_us, CAST(min_cpu_time_us AS double precision) AS min_cpu_time_us, CAST(max_cpu_time_us AS double precision) AS max_cpu_time_us, CAST(min_logical_io_reads AS double precision) AS min_logical_io_reads, CAST(max_logical_io_reads AS double precision) AS max_logical_io_reads, CAST(min_logical_io_writes AS double precision) AS min_logical_io_writes, CAST(max_logical_io_writes AS double precision) AS max_logical_io_writes, CAST(min_physical_io_reads AS double precision) AS min_physical_io_reads, CAST(max_physical_io_reads AS double precision) AS max_physical_io_reads, CAST(min_clr_time_us AS double precision) AS min_clr_time_us, CAST(max_clr_time_us AS double precision) AS max_clr_time_us, CAST(min_rowcount AS double precision) AS min_rowcount, CAST(max_rowcount AS double precision) AS max_rowcount, CAST(min_log_bytes_used AS double precision) AS min_log_bytes_used, CAST(max_log_bytes_used AS double precision) AS max_log_bytes_used, CAST(min_tempdb_space_used AS double precision) AS min_tempdb_space_used, CAST(max_tempdb_space_used AS double precision) AS max_tempdb_space_used, CAST(min_query_max_used_memory AS double precision) AS min_query_max_used_memory, CAST(max_query_max_used_memory AS double precision) AS max_query_max_used_memory, CAST(min_num_physical_io_reads AS double precision) AS min_num_physical_io_reads, CAST(max_num_physical_io_reads AS double precision) AS max_num_physical_io_reads, min_dop, max_dop, last_execution_time, query_plan_hash, is_forced_plan, plan_forcing_type, first_execution_time, plan_type, force_failure_count, last_force_failure_reason, compatibility_level,
        1 AS rn
    FROM query_store_interval_wide
    WHERE server_id = :server_id
    AND   interval_start_time_utc IS NULL
    AND   collection_time >= :'run_end'::timestamp::timestamp
    AND   (NULL::timestamp::timestamp IS NULL OR collection_time < NULL::timestamp)
    AND   first_execution_time >= :'run_end'::timestamp::timestamp - interval '1560 minutes'
    AND   (NULL::timestamp::timestamp IS NULL OR first_execution_time <= NULL::timestamp + interval '1500 minutes')
    AND   (NULL::text[]::text[] IS NULL OR database_name = ANY(NULL::text[]))
    AND   (:f_db::text[] IS NULL OR database_name = ANY(:f_db))
            AND   (:f_id::bigint[] IS NULL OR query_id = ANY(:f_id))
    UNION ALL
    SELECT
        database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role,
        module_name, execution_count, avg_duration_us_wsum, avg_cpu_time_us_wsum, avg_logical_io_reads_wsum, avg_logical_io_writes_wsum, avg_physical_io_reads_wsum, avg_rowcount_wsum, avg_clr_time_us_wsum, avg_tempdb_space_used_wsum, avg_log_bytes_used_wsum, avg_query_max_used_memory_wsum, avg_num_physical_io_reads_wsum, min_duration_us, max_duration_us, min_cpu_time_us, max_cpu_time_us, min_logical_io_reads, max_logical_io_reads, min_logical_io_writes, max_logical_io_writes, min_physical_io_reads, max_physical_io_reads, min_clr_time_us, max_clr_time_us, min_rowcount, max_rowcount, min_log_bytes_used, max_log_bytes_used, min_tempdb_space_used, max_tempdb_space_used, min_query_max_used_memory, max_query_max_used_memory, min_num_physical_io_reads, max_num_physical_io_reads, min_dop, max_dop, last_execution_time, query_plan_hash, is_forced_plan, plan_forcing_type, first_execution_time, plan_type, force_failure_count, last_force_failure_reason, compatibility_level,
        1 AS rn
    FROM query_store_grid_daily
    WHERE server_id = :server_id
    AND   day_utc >= CAST(:'run_start'::timestamp::timestamp AS date)
    AND   day_utc < CAST(:'run_end'::timestamp::timestamp AS date)
    AND   (NULL::text[]::text[] IS NULL OR database_name = ANY(NULL::text[]))
    AND   (:f_db::text[] IS NULL OR database_name = ANY(:f_db))
            AND   (:f_id::bigint[] IS NULL OR query_id = ANY(:f_id))
),
keys AS (
    SELECT *
    FROM unnest(:k_db::text[], :k_id::bigint[], :k_plan::bigint[], :k_hash::text[], :k_et::text[], :k_role::text[])
         AS k(database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role)
),
ranked AS (
    SELECT
        database_name,
        query_id,
        plan_id,
        query_hash,
        /* A GROUP BY key, not MAX(): with Query Store for secondary replicas (2022+) the primary
           holds ONE shared Query Store carrying every replica's rows, so grouping without it would
           average primary and secondary workload into a single blended row — the conflation this
           column exists to expose. Grouping splits them into one row per replica role instead. On a
           standalone/non-AG server every row shares one value (NULL, or 'Primary' on 2025), so the
           grouping is a no-op and the grid is unchanged. Twins Lite's QueryStore reader. */
        replica_role,
        /* A GROUP BY key too, for the same reason: Query Store keeps Regular, Aborted and Exception
           executions of one plan in separate runtime-stats rows. MAX() showed "Regular" for any mixed
           group (it sorts last) while the averages blended a timeout's duration into the plan's normal
           cost. One row per outcome, matching Lite's grid and both SKUs' get_query_store_top. */
        execution_type_desc,
        MAX(module_name) AS module_name,
        CAST(SUM(execution_count) AS bigint) AS total_executions,
        SUM(avg_duration_us_wsum) / NULLIF(SUM(execution_count), 0) / 1000.0 AS avg_duration_ms,
        SUM(avg_cpu_time_us_wsum) / NULLIF(SUM(execution_count), 0) / 1000.0 AS avg_cpu_time_ms,
        SUM(avg_logical_io_reads_wsum) / NULLIF(SUM(execution_count), 0) AS avg_logical_reads,
        SUM(avg_logical_io_writes_wsum) / NULLIF(SUM(execution_count), 0) AS avg_logical_writes,
        SUM(avg_physical_io_reads_wsum) / NULLIF(SUM(execution_count), 0) AS avg_physical_reads,
        SUM(avg_rowcount_wsum) / NULLIF(SUM(execution_count), 0) AS avg_rowcount,
        MIN(min_dop) AS min_dop,
        MAX(max_dop) AS max_dop,
        MAX(last_execution_time) AS last_execution_time,
        MAX(query_plan_hash) AS query_plan_hash,
        bool_or(is_forced_plan) AS is_forced_plan,
        MAX(plan_forcing_type) AS plan_forcing_type,
        MIN(first_execution_time) AS first_execution_time,
        SUM(avg_clr_time_us_wsum) / NULLIF(SUM(execution_count), 0) / 1000.0 AS avg_clr_time_ms,
        SUM(avg_tempdb_space_used_wsum) / NULLIF(SUM(execution_count), 0) AS avg_tempdb_space_used,
        SUM(avg_log_bytes_used_wsum) / NULLIF(SUM(execution_count), 0) AS avg_log_bytes_used,
        MAX(plan_type) AS plan_type,
        MAX(force_failure_count) AS force_failure_count,
        MAX(last_force_failure_reason) AS last_force_failure_reason,
        MAX(compatibility_level) AS compatibility_level,
        MIN(CAST(min_duration_us AS double precision)) / 1000.0 AS min_duration_ms,
        MAX(CAST(max_duration_us AS double precision)) / 1000.0 AS max_duration_ms,
        MIN(CAST(min_cpu_time_us AS double precision)) / 1000.0 AS min_cpu_time_ms,
        MAX(CAST(max_cpu_time_us AS double precision)) / 1000.0 AS max_cpu_time_ms,
        MIN(CAST(min_logical_io_reads AS double precision)) AS min_logical_reads,
        MAX(CAST(max_logical_io_reads AS double precision)) AS max_logical_reads,
        MIN(CAST(min_logical_io_writes AS double precision)) AS min_logical_writes,
        MAX(CAST(max_logical_io_writes AS double precision)) AS max_logical_writes,
        MIN(CAST(min_physical_io_reads AS double precision)) AS min_physical_reads,
        MAX(CAST(max_physical_io_reads AS double precision)) AS max_physical_reads,
        MIN(CAST(min_clr_time_us AS double precision)) / 1000.0 AS min_clr_time_ms,
        MAX(CAST(max_clr_time_us AS double precision)) / 1000.0 AS max_clr_time_ms,
        MIN(CAST(min_rowcount AS double precision)) AS min_rowcount,
        MAX(CAST(max_rowcount AS double precision)) AS max_rowcount,
        MIN(CAST(min_log_bytes_used AS double precision)) AS min_log_bytes_used,
        MAX(CAST(max_log_bytes_used AS double precision)) AS max_log_bytes_used,
        MIN(CAST(min_tempdb_space_used AS double precision)) AS min_tempdb_space_used,
        MAX(CAST(max_tempdb_space_used AS double precision)) AS max_tempdb_space_used,
        SUM(avg_query_max_used_memory_wsum) / NULLIF(SUM(execution_count), 0) * 8.0 / 1024.0 AS avg_memory_mb,
        MIN(CAST(min_query_max_used_memory AS double precision)) * 8.0 / 1024.0 AS min_memory_mb,
        MAX(CAST(max_query_max_used_memory AS double precision)) * 8.0 / 1024.0 AS max_memory_mb,
        SUM(avg_num_physical_io_reads_wsum) / NULLIF(SUM(execution_count), 0) AS avg_num_physical_io_reads,
        MIN(CAST(min_num_physical_io_reads AS double precision)) AS min_num_physical_io_reads,
        MAX(CAST(max_num_physical_io_reads AS double precision)) AS max_num_physical_io_reads
    FROM
    (
        /* #8549: the kept keys' rows are fetched by key, not found by reading the window again. A semi-join on KeyMatch alone
           could only hash, so this pass read every row of the window a second time: on a seeded store of 1.73 million intervals it
           was 5.7 s of a 10.3 s read, and on a cold field store it doubled the wide heap pages the first read loads. The two plain
           equalities in front of KeyMatch give the planner a second way to run the same semi-join: de-duplicate the kept keys (250
           narrow rows) and probe the (server_id, database_name, query_id, first_execution_time) index once per key. KeyMatch stays
           the exact NULL-safe test. It is a semi-join and not a join on purpose: with no such index (it is built in the background)
           the planner keeps hashing the narrow keys against one scan of the window, as it did before. An inner join on the same
           equalities let it hash the WIDE rows instead on a store without the index, which wrote the temp files the narrow ranking
           exists to avoid (QueryStoreGridNarrowRankLiveTests). A key with a NULL database_name or query_id cannot match a plain
           equality, so the second branch reads the window for those keys only, and only when such a key was kept (the uncorrelated
           EXISTS runs once, before the scan). A row matches at most one branch, so none is read twice. */
        SELECT
            deduped.*
        FROM deduped
        WHERE EXISTS (SELECT 1 FROM keys AS k WHERE k.database_name = deduped.database_name AND k.query_id = deduped.query_id AND COALESCE(k.database_name, '') = COALESCE(deduped.database_name, '') AND (k.database_name IS NULL) = (deduped.database_name IS NULL)
                  AND   COALESCE(k.query_id, 0) = COALESCE(deduped.query_id, 0) AND (k.query_id IS NULL) = (deduped.query_id IS NULL)
                  AND   COALESCE(k.plan_id, 0) = COALESCE(deduped.plan_id, 0) AND (k.plan_id IS NULL) = (deduped.plan_id IS NULL)
                  AND   COALESCE(k.query_hash, '') = COALESCE(deduped.query_hash, '') AND (k.query_hash IS NULL) = (deduped.query_hash IS NULL)
                  AND   COALESCE(k.execution_type_desc, '') = COALESCE(deduped.execution_type_desc, '') AND (k.execution_type_desc IS NULL) = (deduped.execution_type_desc IS NULL)
                  AND   COALESCE(k.replica_role, '') = COALESCE(deduped.replica_role, '') AND (k.replica_role IS NULL) = (deduped.replica_role IS NULL))
        UNION ALL
        SELECT
            deduped.*
        FROM deduped
        WHERE EXISTS (SELECT 1 FROM keys AS n WHERE n.database_name IS NULL OR n.query_id IS NULL)
        AND   EXISTS (SELECT 1 FROM keys AS k WHERE (k.database_name IS NULL OR k.query_id IS NULL) AND COALESCE(k.database_name, '') = COALESCE(deduped.database_name, '') AND (k.database_name IS NULL) = (deduped.database_name IS NULL)
                  AND   COALESCE(k.query_id, 0) = COALESCE(deduped.query_id, 0) AND (k.query_id IS NULL) = (deduped.query_id IS NULL)
                  AND   COALESCE(k.plan_id, 0) = COALESCE(deduped.plan_id, 0) AND (k.plan_id IS NULL) = (deduped.plan_id IS NULL)
                  AND   COALESCE(k.query_hash, '') = COALESCE(deduped.query_hash, '') AND (k.query_hash IS NULL) = (deduped.query_hash IS NULL)
                  AND   COALESCE(k.execution_type_desc, '') = COALESCE(deduped.execution_type_desc, '') AND (k.execution_type_desc IS NULL) = (deduped.execution_type_desc IS NULL)
                  AND   COALESCE(k.replica_role, '') = COALESCE(deduped.replica_role, '') AND (k.replica_role IS NULL) = (deduped.replica_role IS NULL))
    ) AS deduped
    WHERE rn = 1
    GROUP BY database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role
),
/* #10417: the text of every candidate key, resolved once for the whole set, not once for each row the page reaches.
   txt is the collect.query_store_text row by key, and fb is the newest inline text collected inside the read's own window for the
   keys txt has none for (see the #2150 note below for the two sources). Both are MATERIALIZED so each runs once. A key with neither
   stays NULL. Twins the MCP reader's QueryStoreTopTail; keep them matching. */
txt AS MATERIALIZED (
    SELECT k.database_name, k.query_id, x.query_sql_text AS t1
    FROM (SELECT DISTINCT database_name, query_id FROM ranked) AS k
    LEFT JOIN query_store_text AS x
           ON x.server_id = :server_id
          AND x.database_name = k.database_name
          AND x.query_id = k.query_id
),
fb AS MATERIALIZED (
    SELECT DISTINCT ON (s.database_name, s.query_id) s.database_name, s.query_id, s.query_text
    FROM query_store_stats AS s
    WHERE s.server_id = :server_id
    /* #5420, #7776: bounded to the read's own window (:'read_start'::timestamp through NULL::timestamp). Without it a query with no inline text anywhere reads every
       retained chunk of query_store_stats on the time index looking for one. A query whose only inline text is older than the
       window shows none, as a query with no text at all does. The ceiling is the one the fact rows are read with
       (CollectionCeilingSql), not the bare NULL::timestamp, because the fact rows are windowed by interval start and an interval started in the
       window can be collected after NULL::timestamp. The floor stays :'read_start'::timestamp: a fact row's collection is never before its interval's start. The
       Darling MCP copy of this tail (DarlingDataReader) keeps the bare window with its own collection_time window (#7814 is the twin). */
    AND   s.collection_time > :'read_start'::timestamp
    AND   (NULL::timestamp::timestamp IS NULL OR s.collection_time <= NULL::timestamp + interval '27 hours')
    AND   s.query_text IS NOT NULL
    AND   (s.database_name, s.query_id) IN (SELECT database_name, query_id FROM txt WHERE t1 IS NULL)
    ORDER BY s.database_name, s.query_id, s.collection_time DESC, s.collection_id DESC
),
page AS (
SELECT
    p.database_name,
    p.query_id,
    p.plan_id,
    p.query_hash,
    p.query_text,
    p.module_name,
    p.total_executions,
    p.avg_duration_ms,
    p.avg_cpu_time_ms,
    p.avg_logical_reads,
    p.avg_logical_writes,
    p.avg_physical_reads,
    p.avg_rowcount,
    p.min_dop,
    p.max_dop,
    p.last_execution_time,
    p.query_plan_hash,
    p.is_forced_plan,
    p.plan_forcing_type,
    p.execution_type_desc,
    p.first_execution_time,
    p.avg_clr_time_ms,
    p.avg_tempdb_space_used,
    p.avg_log_bytes_used,
    p.plan_type,
    p.force_failure_count,
    p.last_force_failure_reason,
    p.compatibility_level,
    p.min_duration_ms,
    p.max_duration_ms,
    p.min_cpu_time_ms,
    p.max_cpu_time_ms,
    p.min_logical_reads,
    p.max_logical_reads,
    p.min_logical_writes,
    p.max_logical_writes,
    p.min_physical_reads,
    p.max_physical_reads,
    p.min_clr_time_ms,
    p.max_clr_time_ms,
    p.min_rowcount,
    p.max_rowcount,
    p.min_log_bytes_used,
    p.max_log_bytes_used,
    p.min_tempdb_space_used,
    p.max_tempdb_space_used,
    p.avg_memory_mb,
    p.min_memory_mb,
    p.max_memory_mb,
    p.avg_num_physical_io_reads,
    p.min_num_physical_io_reads,
    p.max_num_physical_io_reads,
    p.replica_role,
    ROW_NUMBER() OVER (ORDER BY p.sort_cost DESC, p.database_name, p.query_id, p.plan_id, p.query_hash, p.execution_type_desc, p.replica_role) AS page_ord
FROM (
    /* #5815: the candidates are sorted BEFORE the text join and the page keeps that order, so the LIMIT :top below stops at the
       row that fills the page, and one run at the fill's final candidate limit (TopFill.FinalCandidates) sorts no more than the first
       round did. The order is page_ord's own, so the rows, their order and page_ord are unchanged. sort_cost is the page_ord sort
       expression, projected so the outer ORDER BY matches the inner sort and the planner adds no second sort above the join.
       Twins the MCP reader's QueryStoreTopTail; keep them matching. */
    SELECT r.*, t.query_text
    FROM (
        SELECT k.*, k.total_executions * k.avg_duration_ms AS sort_cost
        FROM ranked AS k
        ORDER BY k.total_executions * k.avg_duration_ms DESC, k.database_name, k.query_id, k.plan_id, k.query_hash, k.execution_type_desc, k.replica_role
    ) AS r
    /* #2150, #10417: resolve the text in one place, so the projection above and the WAITFOR and self-statement tests below all
       read one t.query_text without knowing where it came from. First source: collect.query_store_text, one row per
       (server, database, query_id), which is where the collector lands text once the separate fetch is on (txt). Second source:
       the newest inline query_text on the fact row, which is where text lived BEFORE the cutover (fb). It stays because dropping
       it would blank the text on all existing history. A key with a NULL database or query id matches nothing in either, so its
       text is NULL. */
    LEFT JOIN (
        SELECT txt.database_name, txt.query_id, COALESCE(txt.t1, fb.query_text) AS query_text
        FROM txt
        LEFT JOIN fb
               ON fb.database_name = txt.database_name
              AND fb.query_id = txt.query_id
    ) AS t
           ON t.database_name = r.database_name
          AND t.query_id = r.query_id
    /* #6665: the monitor's own statement is left out here too, before the LIMIT, by the shared read-side predicate
       (QueryStoreSelfStatement): on Darling its row is stored, because the collector's drop tests an inline text column
       that the separate text fetch leaves empty, and the marker is only in the text resolved above. */
    WHERE (t.query_text IS NULL OR t.query_text NOT LIKE 'WAITFOR%')
    AND   strpos(COALESCE(t.query_text, ''), 'PerformanceMonitorLite') = 0
    ORDER BY r.sort_cost DESC, r.database_name, r.query_id, r.plan_id, r.query_hash, r.execution_type_desc, r.replica_role
    LIMIT :top
) AS p
ORDER BY page_ord
)
/* #5313: the candidate count rides on its own row, joined to the page, so a round whose candidates were
   ALL trimmed (every one a WAITFOR statement) still reports it; an empty page used to read as
   exhausted. page_ord is NULL on that row, which is how the caller tells it from a page row. */
SELECT p.*, c.candidate_count
FROM (SELECT COUNT(*) AS candidate_count FROM ranked) AS c
LEFT JOIN page AS p ON TRUE
ORDER BY p.page_ord;

ROLLBACK;
