/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The latest Query Store snapshot per interval for every outcome, beside <see cref="QueryStoreIntervalLatest"/>
/// (#3953). A separate table with no secondary index on its window columns (one took HOT to 0%). The apply runs
/// behind <see cref="SavepointName"/>, so a fault replays from pending. Every raw snapshot from <c>filled_since</c>
/// on is represented, except pending batches. The claim is never backdated.
/// </summary>
public sealed class QueryStoreIntervalWide
{
    /// <summary>The table: one row per Query Store interval identity, every outcome.</summary>
    public const string TableName = "query_store_interval_wide";

    /// <summary>Per server: <c>filled_since</c> and <c>applied_through</c>, this table's own claim.</summary>
    public const string CoverageTableName = "query_store_interval_wide_coverage";

    /// <summary>One row per raw batch whose apply to THIS table failed, replayed by the server's next apply.</summary>
    public const string PendingTableName = "query_store_interval_wide_pending";

    /// <summary>Same bound as <see cref="QueryStoreIntervalLatest.ApplyLockTimeoutSeconds"/>, for the same reason:
    /// a wait here holds raw's COPY transaction open.</summary>
    public const int ApplyLockTimeoutSeconds = 5;

    /// <summary>How many pending batches one apply replays, oldest first.</summary>
    public const int MaxReplaysPerApply = 16;

    /// <summary>How often the gap check runs per server.</summary>
    public static readonly TimeSpan GapCheckInterval = TimeSpan.FromHours(1);

    /// <summary>This table's own savepoint — distinct from <see cref="QueryStoreIntervalLatest.SavepointName"/> so
    /// the two applies, run one after the other in the same transaction, never share a rollback target.</summary>
    internal const string SavepointName = "qsiw_apply";

    /// <summary>
    /// The dedup's identity: V143's identity plus <c>execution_type_desc</c> (D4's design, ruled), because this
    /// table holds every outcome and two outcomes can share every other key. In the unique index's column order.
    /// </summary>
    public const string IdentityColumns =
        "server_id, database_name, runtime_stats_interval_id, plan_id, query_id, replica_role, first_execution_time, execution_type_desc";

    /// <summary>The identity minus <c>server_id</c>: one batch is one server, so this is the batch's own key.</summary>
    public const string BatchIdentityColumns =
        "database_name, runtime_stats_interval_id, plan_id, query_id, replica_role, first_execution_time, execution_type_desc";

    /// <summary>(c) The coverage row, created once per server per process before its first COPY. Same shape as
    /// <see cref="QueryStoreIntervalLatest.EnsureCoverageSql"/>: <c>filled_since</c> is the clock raised to the
    /// server's newest raw <c>collection_time</c>, so a backdated backfill slice's time is never used, and
    /// <c>applied_through</c> starts at the same value.</summary>
    public const string EnsureCoverageSql = @"
INSERT INTO collect.query_store_interval_wide_coverage (server_id, filled_since, applied_through)
SELECT
    $1,
    f.filled_since,
    f.filled_since
FROM
(
    SELECT
        GREATEST
        (
            $2,
            (
                SELECT
                    MAX(s.collection_time)
                FROM collect.query_store_stats AS s
                WHERE s.server_id = $1
                AND   s.collection_time >= $3
            )
        ) AS filled_since
) AS f
ON CONFLICT (server_id) DO NOTHING;";

    /// <summary>(g) The gap check's read: raw rows for the server newer than anything an apply of THIS table
    /// accounted for. A batch queued as pending is accounted for. Same shape as <see cref="QueryStoreIntervalLatest.GapCheckSql"/>.</summary>
    public const string GapCheckSql = @"
SELECT
    MAX(s.collection_time)
FROM collect.query_store_stats AS s
WHERE s.server_id = $1
AND   s.collection_time > $2
AND   s.collection_time >
      (
          SELECT
              c.applied_through
          FROM collect.query_store_interval_wide_coverage AS c
          WHERE c.server_id = $1
      )
AND   NOT EXISTS
      (
          SELECT
              1
          FROM collect.query_store_interval_wide_pending AS p
          WHERE p.server_id = $1
          AND   p.collection_time = s.collection_time
      );";

    /// <summary>This table's coverage row's <c>applied_through</c>, by primary key.</summary>
    public const string AppliedThroughSql = @"
SELECT
    c.applied_through
FROM collect.query_store_interval_wide_coverage AS c
WHERE c.server_id = $1;";

    /// <summary>Restarts the server's coverage claim above <c>$3</c>, a raw <c>collection_time</c> this table is
    /// known to lack. Never moves <c>filled_since</c> down.</summary>
    public const string ResetCoverageSql = @"
UPDATE collect.query_store_interval_wide_coverage
SET
    filled_since = GREATEST(filled_since, $2, $3 + INTERVAL '1 microsecond'),
    applied_through = GREATEST(applied_through, $3)
WHERE server_id = $1;";

    /// <summary>(a) The per-batch stamp, run first inside the savepoint so it takes this table's coverage row lock
    /// before anything else.</summary>
    public const string StampSql = @"
INSERT INTO collect.query_store_interval_wide_coverage AS c (server_id, filled_since, applied_through)
VALUES ($1, $3, $2)
ON CONFLICT (server_id) DO UPDATE
SET applied_through = EXCLUDED.applied_through
WHERE c.applied_through < EXCLUDED.applied_through;";

    /// <summary>(r) This server's pending batches for THIS table, oldest first, bounded.</summary>
    public const string PendingForServerSql = @"
SELECT
    p.collection_time,
    p.database_name
FROM collect.query_store_interval_wide_pending AS p
WHERE p.server_id = $1
ORDER BY
    p.collection_time,
    p.database_name
LIMIT $2;";

    /// <summary>(r) Removes one replayed pending batch.</summary>
    public const string DeletePendingSql = @"
DELETE FROM collect.query_store_interval_wide_pending
WHERE server_id = $1
AND   collection_time = $2
AND   database_name = $3;";

    /// <summary>(f) Records a batch whose apply to THIS table failed, one row per database, in the raw rows' own
    /// transaction.</summary>
    public const string RecordPendingSql = @"
INSERT INTO collect.query_store_interval_wide_pending (server_id, collection_time, database_name, recorded_at, failure)
SELECT
    $1,
    $2,
    d.database_name,
    $3,
    $4
FROM unnest($5::text[]) AS d (database_name)
ON CONFLICT (server_id, collection_time, database_name) DO NOTHING;";

    /// <summary>(f) Advances <c>applied_through</c> past a batch whose apply ran and failed. A skipped apply leaves it, so the
    /// gap check that did not complete runs again from the same point.</summary>
    public const string AdvanceAppliedThroughSql = @"
UPDATE collect.query_store_interval_wide_coverage
SET applied_through = $2
WHERE server_id = $1
AND   applied_through < $2;";

    /// <summary>
    /// (b) The upsert, one set-based statement per batch: this batch's rows (every outcome) read back from raw by
    /// <c>collection_time = $2</c>, kept only where newer under <c>(collection_time DESC, execution_count DESC)</c>. Unlike the Latest
    /// upsert there is no <c>execution_type_desc = 'Regular'</c> filter. A NULL <c>first_execution_time</c> (a <c>NOT NULL</c> column) fails closed.
    /// </summary>
    public const string UpsertSql = @"
WITH
    batch_rows AS
(
    SELECT
        COUNT(*) AS raw_rows,
        COUNT(*) FILTER (WHERE s.first_execution_time IS NULL) AS null_first_execution_rows
    FROM collect.query_store_stats AS s
    WHERE s.server_id = $1
    AND   s.collection_time = $2
    AND   s.database_name = ANY ($3::text[])
),
    upserted AS
(
    INSERT INTO collect.query_store_interval_wide AS t
    (
        collection_time,
        server_id,
        database_name,
        query_id,
        plan_id,
        execution_type_desc,
        first_execution_time,
        last_execution_time,
        module_name,
        query_text,
        query_hash,
        execution_count,
        avg_duration_us,
        min_duration_us,
        max_duration_us,
        avg_cpu_time_us,
        min_cpu_time_us,
        max_cpu_time_us,
        avg_logical_io_reads,
        min_logical_io_reads,
        max_logical_io_reads,
        avg_logical_io_writes,
        min_logical_io_writes,
        max_logical_io_writes,
        avg_physical_io_reads,
        min_physical_io_reads,
        max_physical_io_reads,
        avg_clr_time_us,
        min_clr_time_us,
        max_clr_time_us,
        min_dop,
        max_dop,
        avg_query_max_used_memory,
        min_query_max_used_memory,
        max_query_max_used_memory,
        avg_rowcount,
        min_rowcount,
        max_rowcount,
        avg_num_physical_io_reads,
        min_num_physical_io_reads,
        max_num_physical_io_reads,
        avg_log_bytes_used,
        min_log_bytes_used,
        max_log_bytes_used,
        avg_tempdb_space_used,
        min_tempdb_space_used,
        max_tempdb_space_used,
        plan_type,
        plan_forcing_type,
        is_forced_plan,
        force_failure_count,
        last_force_failure_reason,
        compatibility_level,
        query_plan_hash,
        replica_role,
        runtime_stats_interval_id,
        interval_start_time_utc,
        interval_end_time_utc
    )
    SELECT DISTINCT ON (" + BatchIdentityColumns + @")
        s.collection_time,
        s.server_id,
        s.database_name,
        s.query_id,
        s.plan_id,
        s.execution_type_desc,
        s.first_execution_time,
        s.last_execution_time,
        s.module_name,
        s.query_text,
        s.query_hash,
        s.execution_count,
        s.avg_duration_us,
        s.min_duration_us,
        s.max_duration_us,
        s.avg_cpu_time_us,
        s.min_cpu_time_us,
        s.max_cpu_time_us,
        s.avg_logical_io_reads,
        s.min_logical_io_reads,
        s.max_logical_io_reads,
        s.avg_logical_io_writes,
        s.min_logical_io_writes,
        s.max_logical_io_writes,
        s.avg_physical_io_reads,
        s.min_physical_io_reads,
        s.max_physical_io_reads,
        s.avg_clr_time_us,
        s.min_clr_time_us,
        s.max_clr_time_us,
        s.min_dop,
        s.max_dop,
        s.avg_query_max_used_memory,
        s.min_query_max_used_memory,
        s.max_query_max_used_memory,
        s.avg_rowcount,
        s.min_rowcount,
        s.max_rowcount,
        s.avg_num_physical_io_reads,
        s.min_num_physical_io_reads,
        s.max_num_physical_io_reads,
        s.avg_log_bytes_used,
        s.min_log_bytes_used,
        s.max_log_bytes_used,
        s.avg_tempdb_space_used,
        s.min_tempdb_space_used,
        s.max_tempdb_space_used,
        s.plan_type,
        s.plan_forcing_type,
        s.is_forced_plan,
        s.force_failure_count,
        s.last_force_failure_reason,
        s.compatibility_level,
        s.query_plan_hash,
        s.replica_role,
        s.runtime_stats_interval_id,
        s.interval_start_time_utc,
        s.interval_end_time_utc
    FROM collect.query_store_stats AS s
    WHERE s.server_id = $1
    AND   s.collection_time = $2
    AND   s.database_name = ANY ($3::text[])
    AND   s.first_execution_time IS NOT NULL
    ORDER BY
        " + BatchIdentityColumns + @",
        s.execution_count DESC
    ON CONFLICT (" + IdentityColumns + @")
    DO UPDATE SET
        collection_time = EXCLUDED.collection_time,
        last_execution_time = EXCLUDED.last_execution_time,
        module_name = EXCLUDED.module_name,
        query_text = EXCLUDED.query_text,
        query_hash = EXCLUDED.query_hash,
        execution_count = EXCLUDED.execution_count,
        avg_duration_us = EXCLUDED.avg_duration_us,
        min_duration_us = EXCLUDED.min_duration_us,
        max_duration_us = EXCLUDED.max_duration_us,
        avg_cpu_time_us = EXCLUDED.avg_cpu_time_us,
        min_cpu_time_us = EXCLUDED.min_cpu_time_us,
        max_cpu_time_us = EXCLUDED.max_cpu_time_us,
        avg_logical_io_reads = EXCLUDED.avg_logical_io_reads,
        min_logical_io_reads = EXCLUDED.min_logical_io_reads,
        max_logical_io_reads = EXCLUDED.max_logical_io_reads,
        avg_logical_io_writes = EXCLUDED.avg_logical_io_writes,
        min_logical_io_writes = EXCLUDED.min_logical_io_writes,
        max_logical_io_writes = EXCLUDED.max_logical_io_writes,
        avg_physical_io_reads = EXCLUDED.avg_physical_io_reads,
        min_physical_io_reads = EXCLUDED.min_physical_io_reads,
        max_physical_io_reads = EXCLUDED.max_physical_io_reads,
        avg_clr_time_us = EXCLUDED.avg_clr_time_us,
        min_clr_time_us = EXCLUDED.min_clr_time_us,
        max_clr_time_us = EXCLUDED.max_clr_time_us,
        min_dop = EXCLUDED.min_dop,
        max_dop = EXCLUDED.max_dop,
        avg_query_max_used_memory = EXCLUDED.avg_query_max_used_memory,
        min_query_max_used_memory = EXCLUDED.min_query_max_used_memory,
        max_query_max_used_memory = EXCLUDED.max_query_max_used_memory,
        avg_rowcount = EXCLUDED.avg_rowcount,
        min_rowcount = EXCLUDED.min_rowcount,
        max_rowcount = EXCLUDED.max_rowcount,
        avg_num_physical_io_reads = EXCLUDED.avg_num_physical_io_reads,
        min_num_physical_io_reads = EXCLUDED.min_num_physical_io_reads,
        max_num_physical_io_reads = EXCLUDED.max_num_physical_io_reads,
        avg_log_bytes_used = EXCLUDED.avg_log_bytes_used,
        min_log_bytes_used = EXCLUDED.min_log_bytes_used,
        max_log_bytes_used = EXCLUDED.max_log_bytes_used,
        avg_tempdb_space_used = EXCLUDED.avg_tempdb_space_used,
        min_tempdb_space_used = EXCLUDED.min_tempdb_space_used,
        max_tempdb_space_used = EXCLUDED.max_tempdb_space_used,
        plan_type = EXCLUDED.plan_type,
        plan_forcing_type = EXCLUDED.plan_forcing_type,
        is_forced_plan = EXCLUDED.is_forced_plan,
        force_failure_count = EXCLUDED.force_failure_count,
        last_force_failure_reason = EXCLUDED.last_force_failure_reason,
        compatibility_level = EXCLUDED.compatibility_level,
        query_plan_hash = EXCLUDED.query_plan_hash,
        interval_start_time_utc = EXCLUDED.interval_start_time_utc,
        interval_end_time_utc = EXCLUDED.interval_end_time_utc
    WHERE (EXCLUDED.collection_time, EXCLUDED.execution_count) > (t.collection_time, t.execution_count)
    /* #9111: the UTC day the written row is placed in, the day the closed-day rollups key it by. */
    RETURNING CAST(COALESCE(t.interval_start_time_utc, t.collection_time) AS date) AS day_utc
)
SELECT
    (SELECT COUNT(*) FROM upserted) AS applied_rows,
    b.raw_rows,
    b.null_first_execution_rows,
    (SELECT array_agg(DISTINCT u.day_utc) FROM upserted AS u) AS applied_days
FROM batch_rows AS b;";

    /* ---- the read-source decision (grid/MCP top reads, #3953, ruling issuecomment-5836972848) ------------ */
    /* This is a SEPARATE decision from QueryStoreIntervalLatest.ReadsTableAsync (V143's, which PLAN_REGRESSION
       alone uses): the two tables have independent coverage claims, and the reads gated here (the Queries grid,
       its MCP twin) have an upper bound and a per-read minimum window that PLAN_REGRESSION's
       always-open, always-14-day read does not. V143's shape is still the model for clauses 1-3; read it once,
       by offset, before touching this. */
    /* The clamp (ClampedStart) is the read's lower bound AT and ABOVE raw's chunk floor. Below that floor the
       table is the only record left, and ResolveReadAsync extends the bound down to
       ExactBelowFloorStart = max(window start, filled_since, table floor + PurgeEdgeMargin (26 h)) and no further: those are the
       three bounds under which the table provably holds what raw held before its purge.
       There is no per-server probe on this table: of its first two secondary btrees, idx_query_store_interval_wide_first_exec
       leads with first_execution_time, and the wide btree on (server_id, first_execution_time) (#4952,
       QueryStoreBackgroundIndexes.WideServerFirstExec) leads with server_id but is built in the background by the
       service, not by a migration, so a store can lack it. The per-server reads' bound on first_execution_time is
       served by that wide btree where it exists. The third secondary btree (#5807,
       QueryStoreBackgroundIndexes.WideDatabaseQueryFirstExec) serves only the one-query history read, and is built
       the same way. */

    /// <summary>
    /// This table's store-shape inputs for one server (#7746), as
    /// <see cref="QueryStoreIntervalLatest.ReadSourceInputsSql"/> plus <c>applied_through</c> and the store's UTC
    /// clock, which the viewer and MCP also need.
    /// </summary>
    public const string ReadSourceInputsSql = @"
SELECT
    c.filled_since,
    c.applied_through,
    EXISTS
    (
        SELECT
            1
        FROM collect.query_store_interval_wide_pending AS p
        WHERE p.server_id = $1
    ) AS has_pending,
    to_regclass('timescaledb_information.chunks') IS NOT NULL AS has_timescale,
    now() AT TIME ZONE 'UTC' AS store_now
FROM (SELECT 1) AS one
LEFT JOIN collect.query_store_interval_wide_coverage AS c
  ON c.server_id = $1;";

    /// <summary>
    /// Raw's floor from TimescaleDB's catalog (metadata, no scan): raw's oldest chunk, NULL when raw is not a hypertable. This table's
    /// floor is never read from the catalog (#5541): its row-capped purge DELETE (#5569) leaves emptied chunks listed.
    /// </summary>
    public const string RawChunkFloorSql = @"
SELECT
    MIN(ch.range_start) AT TIME ZONE 'UTC' AS raw_floor
FROM timescaledb_information.chunks AS ch
WHERE ch.hypertable_schema = 'collect'
AND   ch.hypertable_name = 'query_store_stats';";

    /// <summary>The table's floor <c>H</c> for one server: its oldest interval (#5541), valid because the purge deletes oldest first.
    /// After a large delete this read heap-fetches every dead index entry vacuum has not removed (#5581), so the retention pass
    /// runs it once per server (<c>QueryStoreIntervalFloorWarmUp</c>, which executes this constant).</summary>
    public const string PlainTableFloorSql = @"
SELECT
    MIN(t.first_execution_time)
FROM collect.query_store_interval_wide AS t
WHERE t.server_id = $1;";

    /// <summary>How many rows each lookup of <see cref="OldestRowFromSql"/> reads.</summary>
    internal const int OldestRowProbeRows = 25;

    /// <summary>
    /// When one server's oldest row past $2 was collected (#13313), from three short index lookups (#13344): the first rows that ran after $2,
    /// the last ones that ran before it, and the last ones of the interval before those. An interval's rows are collected again until it
    /// ends, so the rows next to $2 are the first ones collected after it. The other columns say what the lookups prove:
    /// <c>within_interval</c> the row lies at most its own interval's length past $2, <c>below_complete</c> every row that ran up to $2 was read,
    /// <c>above_through</c> the last first execution read past $2, NULL when all were read. $1 server_id, $2 <see cref="WideReadPlan.ReadStart"/>.
    /// </summary>
    public static string OldestRowFromSql => $@"
WITH above AS
(
    SELECT
        t.first_execution_time,
        t.collection_time,
        t.interval_start_time_utc,
        t.interval_end_time_utc
    FROM collect.query_store_interval_wide AS t
    WHERE t.server_id = $1
    AND   t.first_execution_time > $2
    ORDER BY
        t.first_execution_time
    LIMIT {OldestRowProbeRows}
),
below AS
(
    SELECT
        t.first_execution_time,
        t.collection_time,
        t.interval_start_time_utc,
        t.interval_end_time_utc
    FROM collect.query_store_interval_wide AS t
    WHERE t.server_id = $1
    AND   t.first_execution_time >= $2 - {PurgeEdgeMarginSql}
    AND   t.first_execution_time <= $2
    ORDER BY
        t.first_execution_time DESC
    LIMIT {OldestRowProbeRows}
),
interval_before AS
(
    SELECT
        t.first_execution_time,
        t.collection_time,
        t.interval_start_time_utc,
        t.interval_end_time_utc
    FROM collect.query_store_interval_wide AS t
    WHERE t.server_id = $1
    AND   t.first_execution_time >= $2 - {PurgeEdgeMarginSql}
    AND   t.first_execution_time < (SELECT MIN(b.interval_start_time_utc) FROM below AS b)
    ORDER BY
        t.first_execution_time DESC
    LIMIT {OldestRowProbeRows}
),
oldest AS
(
    SELECT
        r.collection_time,
        r.collection_time <= $2 + (r.interval_end_time_utc - r.interval_start_time_utc) AS within_interval
    FROM
    (
        SELECT * FROM above
        UNION ALL
        SELECT * FROM below
        UNION ALL
        SELECT * FROM interval_before
    ) AS r
    WHERE r.collection_time > $2
    ORDER BY
        r.collection_time
    LIMIT 1
)
SELECT
    o.collection_time,
    COALESCE(o.within_interval, FALSE) AS within_interval,
    (SELECT COUNT(*) FROM below) < {OldestRowProbeRows} AS below_complete,
    (SELECT MAX(a.first_execution_time) FROM above AS a HAVING COUNT(*) = {OldestRowProbeRows}) AS above_through
FROM (SELECT 1) AS one
LEFT JOIN oldest AS o
  ON TRUE;";

    /// <summary>
    /// The table's floor over every server (#7746), standing in for the purge's cutoff for a young server
    /// (<see cref="IsYoungFloor"/>). <see cref="UseTable"/> raises it to the clock minus the wide horizon, since a
    /// monitored server's clock can write rows below the cutoff. Slow after a retention drain (#5581).
    /// </summary>
    public const string PlainTableFloorAllServersSql = @"
SELECT
    MIN(t.first_execution_time)
FROM collect.query_store_interval_wide AS t;";

    /// <summary>
    /// <see cref="PlainTableFloorSql"/> for many servers in one statement (#6807): <c>$1</c> is the <c>int[]</c> of server ids,
    /// <c>$2</c> the clamp (<see cref="ClampedStart"/>), <c>$3</c> the window end (NULL when none). <c>reach</c> keeps only servers that
    /// pass <see cref="ResolveReadAsync"/>'s clauses 1, 2 and 5. A server with no rows answers NULL.
    /// </summary>
    public const string PlainTableFloorsSql = @"
WITH
    reach AS MATERIALIZED
(
    SELECT DISTINCT
        ids.server_id
    FROM unnest($1::integer[]) AS ids(server_id)
    JOIN collect.query_store_interval_wide_coverage AS c
      ON c.server_id = ids.server_id
    WHERE c.filled_since <= $2::timestamp
    AND   ($3::timestamp IS NULL OR $3::timestamp >= c.applied_through)
    AND   NOT EXISTS
          (
              SELECT
                  1
              FROM collect.query_store_interval_wide_pending AS p
              WHERE p.server_id = ids.server_id
          )
)
SELECT
    r.server_id,
    f.floor
FROM reach AS r
CROSS JOIN LATERAL
(
    SELECT
        MIN(t.first_execution_time) AS floor
    FROM collect.query_store_interval_wide AS t
    WHERE t.server_id = r.server_id
) AS f;";

    /// <summary>
    /// The deadline of <see cref="PlainTableFloorsSql"/>, in seconds (#6807). Past it, or on a fault, each server reads its own floor
    /// under the caller's full deadline, skipping index entries the fleet statement marked dead.
    /// </summary>
    public const int TableFloorsPrefetchSeconds = 5;

    /// <summary>
    /// Clause 6's probe (#4310): whether the window holds a pre-tier-2 row (no <c>runtime_stats_interval_id</c>).
    /// Such a row keeps only its latest snapshot here, so a reader that needs every <c>collection_time</c> must pass
    /// <c>LegacyRows.Refuse</c> (#6267). <see cref="PgTableTuning.LegacyRowIndexName"/> does not reach compressed
    /// chunks (#4952).
    /// </summary>
    public const string HasLegacyRowSql = @"
SELECT EXISTS
(
    SELECT
        1
    FROM collect.query_store_stats AS s
    WHERE s.server_id = $1
    AND   s.collection_time >= $2
    AND   s.collection_time <= $3
    AND   s.interval_start_time_utc IS NULL
);";

    /// <summary>
    /// The Queries grid's minimum window (#3953 clause 5): below it the table's fixed round trips cost more than the read saves.
    /// One constant per read, so the MCP read does not share it.
    /// </summary>
    public static readonly TimeSpan GridWideMinWindow = TimeSpan.FromHours(12);

    /// <summary>
    /// The window the by-Query-Store-top reads must span before the interval table serves what raw still holds (#3953): 24 hours,
    /// because at 12 the table lost to raw end to end. What raw dropped is read from the table at any length (#12998). A read's own constant, not <see cref="GridWideMinWindow"/>.
    /// <para>One value (#5971): the MCP top read (<c>DarlingDataReader.QueryStoreTopMinWindow</c>) and the by-tag rollup's Query Store
    /// section (<c>DarlingQueryTagRollupReader.QueryStoreMinWindow</c>) both read it. The 48-hour duration-trend threshold is separate.</para>
    /// </summary>
    public static readonly TimeSpan TopMinWindow = TimeSpan.FromHours(24);

    /// <summary>
    /// The window the Viewer's Query Store slicer must span before the interval table serves what raw still holds (#8549). A read's own constant,
    /// like <see cref="GridWideMinWindow"/> and <see cref="TopMinWindow"/>.
    /// </summary>
    public static readonly TimeSpan SlicerWideMinWindow = TimeSpan.FromDays(7);

    /// <summary>
    /// How long one Query Store runtime-stats interval can span: at most a day. One term of <see cref="PurgeEdgeMargin"/> (#5541),
    /// restated because the viewer does not reference the service assembly (#1661, #2530).
    /// </summary>
    public static readonly TimeSpan IntervalSpanMargin = TimeSpan.FromDays(1);

    /// <summary>The slowest Query Store collection cadence for which a read may go below raw's floor.</summary>
    public static readonly TimeSpan MaxBelowFloorCadence = TimeSpan.FromMinutes(60);

    /// <summary>The longest gap between two collections near the purge edge for which a read may go below raw's floor:
    /// <see cref="MaxBelowFloorCadence"/> and five minutes for a run that starts late (#14311).</summary>
    public static readonly TimeSpan MaxBelowFloorGap = MaxBelowFloorCadence + TimeSpan.FromMinutes(5);

    /// <summary>How far past <c>first_execution_time</c> a deleted interval's last snapshot can still land in raw: one interval
    /// length, the collector's catch-up cap, its replica look-back (<see cref="QueryStoreReplicaRouting.MaxLookBack"/>, #11207) and
    /// <see cref="MaxBelowFloorGap"/> of slack. The per-server reads of the table use it as their <c>first_execution_time</c> floor
    /// (<see cref="PurgeEdgeMarginSql"/>, #4605).</summary>
    public static readonly TimeSpan PurgeEdgeMargin =
        IntervalSpanMargin + WatermarkPolicy.MaxCatchup + QueryStoreReplicaRouting.MaxLookBack + MaxBelowFloorGap;

    /// <summary>
    /// <see cref="PurgeEdgeMargin"/> as an interval literal, rounded up, for the <c>first_execution_time</c> floor
    /// (#4605): no btree serves a filter on <c>collection_time</c> alone. No row is lost (#11207): the collector
    /// keeps intervals ending after a cutoff at most <see cref="WatermarkPolicy.MaxCatchup"/> or
    /// <see cref="QueryStoreReplicaRouting.MaxLookBack"/> back. The <see cref="MaxBelowFloorGap"/> slack is for
    /// upserts landing after their row's <c>collection_time</c>.
    /// </summary>
    public static readonly string PurgeEdgeMarginSql =
        $"interval '{(long)Math.Ceiling(PurgeEdgeMargin.TotalMinutes)} minutes'";

    /// <summary>
    /// <see cref="PurgeEdgeMargin"/> with <see cref="IntervalSpanMargin"/> replaced by the server's longest interval (#5882), by the
    /// argument in <see cref="PurgeEdgeMarginSql"/> (#11207): <c>longestSpan + <see cref="WatermarkPolicy.MaxCatchup"/> +
    /// <see cref="QueryStoreReplicaRouting.MaxLookBack"/> + <see cref="MaxBelowFloorGap"/></c>, never longer than
    /// <see cref="PurgeEdgeMargin"/>.
    /// </summary>
    public static TimeSpan EdgeMarginFor(TimeSpan longestSpan)
    {
        var margin = longestSpan + WatermarkPolicy.MaxCatchup + QueryStoreReplicaRouting.MaxLookBack + MaxBelowFloorGap;
        return margin > PurgeEdgeMargin ? PurgeEdgeMargin : margin;
    }

    /// <summary><see cref="EdgeMarginFor"/>'s answer as the interval literal <see cref="PurgeEdgeMarginSql"/> is, rounded UP
    /// to whole minutes. Equals <see cref="PurgeEdgeMarginSql"/> when the margin is the full <see cref="PurgeEdgeMargin"/>.</summary>
    public static string EdgeMarginSqlFor(TimeSpan margin) =>
        $"interval '{(long)Math.Ceiling(margin.TotalMinutes)} minutes'";

    /// <summary>#5882: <paramref name="sql"/> with every use of <see cref="PurgeEdgeMarginSql"/> replaced by
    /// <paramref name="marginSql"/> (<see cref="EdgeMarginSqlFor"/>). The margin is a literal in the statement text, not a
    /// parameter, so the planner sees the range it will scan and every caller that binds the statement by position is unchanged.</summary>
    public static string WithEdgeMargin(string sql, string marginSql) =>
        sql.Replace(PurgeEdgeMarginSql, marginSql, StringComparison.Ordinal);

    /// <summary>
    /// The longest positive <c>interval_length_minutes</c> the server's databases reported around the range, with the
    /// capture counts that say whether to trust it. Databases come from a skip scan of
    /// <c>ux_query_store_interval_wide</c> (#5815). Doubt falls back to <see cref="PurgeEdgeMargin"/>, never under-reads.
    /// </summary>
    private const string LongestIntervalSpanSql = """
        WITH RECURSIVE wide_databases AS
        (
            (
                SELECT w.database_name
                FROM query_store_interval_wide AS w
                WHERE w.server_id = $1
                ORDER BY w.database_name
                LIMIT 1
            )
            UNION ALL
            SELECT
                (
                    SELECT w.database_name
                    FROM query_store_interval_wide AS w
                    WHERE w.server_id = $1
                    AND   w.database_name > p.database_name
                    ORDER BY w.database_name
                    LIMIT 1
                )
            FROM wide_databases AS p
            WHERE p.database_name IS NOT NULL
        )
        SELECT
            MAX(h.interval_length_minutes) FILTER (WHERE h.interval_length_minutes > 0),
            COUNT(*) FILTER (WHERE h.interval_length_minutes > 0),
            COUNT(*) FILTER
            (
                WHERE (h.interval_length_minutes IS NULL OR h.interval_length_minutes <= 0)
                AND   d.database_name IS NOT NULL
            ),
            MIN(h.capture_time) FILTER (WHERE h.interval_length_minutes > 0),
            EXISTS
            (
                SELECT 1
                FROM wide_databases AS d2
                WHERE d2.database_name IS NOT NULL
                AND   NOT EXISTS
                (
                    SELECT 1
                    FROM v_query_store_health AS h2
                    WHERE h2.server_id = $1
                    AND   h2.database_name = d2.database_name
                    AND   h2.capture_time >= $2 - interval '2 days'
                    AND   h2.capture_time <= $3 + interval '1 day'
                )
            ),
            MIN(h.interval_length_minutes) FILTER (WHERE h.interval_length_minutes > 0)
        FROM v_query_store_health AS h
        LEFT JOIN wide_databases AS d
          ON d.database_name = h.database_name
        WHERE h.server_id = $1
        AND   h.capture_time >= $2 - interval '2 days'
        AND   h.capture_time <= $3 + interval '1 day'
        """;

    /// <summary>
    /// The edge margin (<see cref="EdgeMarginFor"/>) for a read of <paramref name="readStart"/> through <paramref name="end"/> on one
    /// server (#5882), or <see cref="PurgeEdgeMargin"/> whenever the longest interval cannot be trusted: no positive-length capture
    /// in the range, a NULL or non-positive length for a database with wide rows, a database with wide rows and no capture, or no
    /// capture as old as a day before the read starts. A fault propagates, since a failed statement aborts the read's transaction.
    /// </summary>
    public static async Task<TimeSpan> ResolveEdgeMarginAsync(
        NpgsqlConnection connection, int serverId, DateTime readStart, DateTime end, int commandTimeoutSeconds,
        CancellationToken cancellationToken) =>
        (await ResolveEdgeMarginAndLongestSpanAsync(connection, serverId, readStart, end, commandTimeoutSeconds, cancellationToken)).EdgeMargin;

    /// <summary>
    /// <see cref="ResolveEdgeMarginAsync"/> and <see cref="ResolveLongestIntervalSpanAsync"/> from one trust statement (#9287). Where
    /// the length cannot be trusted: <see cref="PurgeEdgeMargin"/> and <see cref="IntervalSpanMargin"/>.
    /// </summary>
    public static async Task<(TimeSpan EdgeMargin, TimeSpan LongestSpan)> ResolveEdgeMarginAndLongestSpanAsync(
        NpgsqlConnection connection, int serverId, DateTime readStart, DateTime end, int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        var (edgeMargin, longestSpan, _) = await ResolveEdgeMarginSpanAndGridAsync(connection, serverId, readStart, end, commandTimeoutSeconds, cancellationToken);
        return (edgeMargin, longestSpan);
    }

    /// <summary>
    /// <see cref="ResolveEdgeMarginAndLongestSpanAsync"/> plus <c>OnUtcDayGrid</c> (#11220): every database reports one
    /// length that divides a day. A server off the whole-hour zone might cut on local time, so the reader must also
    /// run <see cref="QueryStoreRegressionBaseline.ShowsUtcDayGridAsync"/> on the rows read.
    /// </summary>
    public static async Task<(TimeSpan EdgeMargin, TimeSpan LongestSpan, bool OnUtcDayGrid)> ResolveEdgeMarginSpanAndGridAsync(
        NpgsqlConnection connection, int serverId, DateTime readStart, DateTime end, int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        var (span, shortest) = await ResolveTrustedLongestSpanAsync(connection, null, serverId, readStart, end, commandTimeoutSeconds, cancellationToken);
        return span is { } trusted
            ? (EdgeMarginFor(trusted), trusted < IntervalSpanMargin ? trusted : IntervalSpanMargin,
               trusted < IntervalSpanMargin && shortest == trusted && trusted > TimeSpan.Zero && IntervalSpanMargin.Ticks % trusted.Ticks == 0)
            : (PurgeEdgeMargin, IntervalSpanMargin, false);
    }

    /// <summary>
    /// The server's longest Query Store interval length for a read of <paramref name="readStart"/> through <paramref name="end"/>
    /// (#9225), or <see cref="IntervalSpanMargin"/> whenever <see cref="ResolveEdgeMarginAsync"/> would fall back to
    /// <see cref="PurgeEdgeMargin"/>. The plan-regression read's live floor needs it. The caller does not ask for a day older than
    /// <see cref="QueryStoreIntervalPartitions.WideHorizonDays"/>. <paramref name="transaction"/> is the read's own transaction, when it has one.
    /// </summary>
    public static async Task<TimeSpan> ResolveLongestIntervalSpanAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, int serverId, DateTime readStart, DateTime end,
        int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var (span, _) = await ResolveTrustedLongestSpanAsync(connection, transaction, serverId, readStart, end, commandTimeoutSeconds, cancellationToken);
        return span is { } trusted && trusted < IntervalSpanMargin ? trusted : IntervalSpanMargin;
    }

    /// <summary>The longest interval length <see cref="LongestIntervalSpanSql"/> reports, or null when it cannot be trusted (the fallbacks the edge margin and the live floor share), with the shortest one it reports (#11220).</summary>
    private static async Task<(TimeSpan? Span, TimeSpan? Shortest)> ResolveTrustedLongestSpanAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, int serverId, DateTime readStart, DateTime end,
        int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(LongestIntervalSpanSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(readStart, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken)
            || reader.IsDBNull(0) || reader.IsDBNull(3)
            || reader.GetInt64(1) == 0 || reader.GetInt64(2) != 0
            || reader.GetBoolean(4))
        {
            return (null, null);
        }

        if (reader.GetDateTime(3) > DateTime.SpecifyKind(readStart, DateTimeKind.Unspecified) - IntervalSpanMargin)
        {
            return (null, null);
        }

        return (TimeSpan.FromMinutes(reader.GetInt64(0)), reader.IsDBNull(5) ? null : TimeSpan.FromMinutes(reader.GetInt64(5)));
    }

    /// <summary>
    /// The upper bound slack on <c>first_execution_time</c> for reads placed by <c>collection_time</c> (#5523): it is
    /// the monitored server's clock, which can run ahead. A server further ahead than this can drop from a closed
    /// window.
    /// </summary>
    public static readonly TimeSpan FirstExecUpperSlack = TimeSpan.FromHours(12);

    /// <summary>
    /// <see cref="FirstExecUpperSlack"/> as a Postgres interval literal (rounded UP to whole minutes), for the
    /// <c>first_execution_time &lt;= &lt;window end&gt; + FirstExecUpperSlackSql</c> bound (#5523). With the floor
    /// (<see cref="PurgeEdgeMarginSql"/>) it bounds the range <c>ix_query_store_interval_wide_server_first_exec</c> scans (#4952) at both ends.
    /// </summary>
    public static readonly string FirstExecUpperSlackSql =
        $"interval '{(long)Math.Ceiling(FirstExecUpperSlack.TotalMinutes)} minutes'";

    /// <summary>
    /// The clock slack of an as_of read's raw probe (#11340, #11347): how far before an interval's <c>first_execution_time</c> a
    /// snapshot can be stamped. Both stamps are UTC, so this covers a monitored host's clock running ahead plus the cycle's lag. An
    /// hour keeps each probe in the newest raw chunk, where <see cref="FirstExecUpperSlack"/> reads two older ones. The trade: on a host
    /// more than an hour ahead, an interval open at as_of drops out of the answer.
    /// </summary>
    public static readonly TimeSpan AsOfProbeClockSlack = TimeSpan.FromHours(1);

    /// <summary><see cref="AsOfProbeClockSlack"/> as a Postgres interval literal.</summary>
    public const string AsOfProbeClockSlackSql = "interval '60 minutes'";

    /// <summary>
    /// The server's oldest raw Query Store snapshot at or before <paramref name="end"/>, as a scalar subquery (one ordered index probe, as
    /// <see cref="RawWindowFloor"/> reads it). The purge deletes raw by time, so only an interval begun after it, less the clock slack,
    /// can have lost none of its snapshots (#13435).
    /// </summary>
    public static string AsOfRawFloorSql(string rawRelation, string server, string end) =>
        $"(SELECT f.collection_time FROM {rawRelation} AS f WHERE f.server_id = {server} AND f.collection_time <= {end} ORDER BY f.collection_time LIMIT 1)";

    /// <summary>
    /// The slack either side of a window placed by <c>interval_start_time_utc</c> (#5523, the duration trend's arm 1). Both columns
    /// are the monitored server's clock, so an hour is enough. The <c>first_execution_time</c> floor holds because Microsoft documents
    /// <c>sys.query_store_runtime_stats.first_execution_time</c> as an end time inside the interval.
    /// </summary>
    public static readonly TimeSpan IntervalStartSlack = TimeSpan.FromHours(1);

    /// <summary><see cref="IntervalStartSlack"/> as a Postgres interval literal (whole minutes, rounded up), the
    /// <c>first_execution_time &gt;= &lt;window start&gt; - IntervalStartSlackSql</c> floor of a read placed by
    /// <c>interval_start_time_utc</c> (#5523). The duration trend's floor is a day lower, for an interval that began before the window (#13035).</summary>
    public static readonly string IntervalStartSlackSql =
        $"interval '{(long)Math.Ceiling(IntervalStartSlack.TotalMinutes)} minutes'";

    /// <summary>
    /// How far a row's <c>first_execution_time</c> may sit from its own <c>interval_start_time_utc</c> and still be read by a window
    /// placed on that column (#5523): <see cref="IntervalSpanMargin"/> after it plus <see cref="IntervalStartSlack"/>.
    /// </summary>
    public static readonly TimeSpan IntervalStartFirstExecMargin = IntervalSpanMargin + IntervalStartSlack;

    /// <summary><see cref="IntervalStartFirstExecMargin"/> as a Postgres interval literal (whole minutes, rounded up),
    /// the <c>first_execution_time &lt;= &lt;window end&gt; + IntervalStartFirstExecMarginSql</c> bound of a read placed
    /// by <c>interval_start_time_utc</c> (#5523).</summary>
    public static readonly string IntervalStartFirstExecMarginSql =
        $"interval '{(long)Math.Ceiling(IntervalStartFirstExecMargin.TotalMinutes)} minutes'";

    /// <summary>
    /// <see cref="IntervalStartFirstExecMarginSql"/> for a window that ends on an interval border and a server whose longest interval is known (#13853):
    /// a first execution lies in its own interval, so it is before the window's end, with one interval (an hour at least) of slack.
    /// Never wider than <see cref="FirstExecUpperSlack"/>.
    /// </summary>
    public static string FinishedFirstExecMarginSql(TimeSpan longestSpan)
    {
        var margin = longestSpan < IntervalStartSlack ? IntervalStartSlack : longestSpan;
        return EdgeMarginSqlFor(margin < FirstExecUpperSlack ? margin : FirstExecUpperSlack);
    }

    /// <summary>The expression an interval-start-placed Query Store read windows on (#7776, #7814): the interval's own start, which is
    /// the expression the duration strip's bars are keyed on (#1892). Legacy rows have no interval start and keep <c>collection_time</c>.
    /// The Viewer's grid and the MCP top and aborts reads place their window with it, so a window's rows are the intervals its bars draw.</summary>
    public const string IntervalStartExpressionSql = "COALESCE(interval_start_time_utc, collection_time)";

    /// <summary>
    /// A per-server window as two <c>UNION ALL</c> arms, each with the <c>first_execution_time</c> floor that holds for
    /// its rows (#9276): placed by <c>interval_start_time_utc</c>, or by <c>collection_time</c> without it. Use only
    /// when <see cref="QueryStoreBackgroundIndexes.IsBuiltAsync"/>, else each arm walks the server's rows. $1 server,
    /// $2/$3 the half-open window. <paramref name="openEnd"/> (#9283) lets $3 be NULL.
    /// </summary>
    public static string IntervalStartSplitSql(string selectList, string trailingPredicates, string indent = "            ", bool openEnd = false)
    {
        /* #9283: the Viewer grid's window can have no end ($3 NULL, a preset that reads to now). Each end bound is then true, as the one-arm
           statement's are, and the start bounds and floors stay. */
        string EndBound(string predicate) => openEnd ? $"($3::timestamp IS NULL OR {predicate})" : predicate;

        return $@"{indent}SELECT
{indent}    {selectList}
{indent}FROM query_store_interval_wide
{indent}WHERE server_id = $1
{indent}AND   interval_start_time_utc IS NOT NULL
{indent}AND   interval_start_time_utc >= $2
{indent}AND   {EndBound("interval_start_time_utc < $3")}
{indent}AND   first_execution_time >= $2 - {IntervalStartSlackSql}
{indent}AND   {EndBound($"first_execution_time <= $3 + {IntervalStartFirstExecMarginSql}")}
{trailingPredicates}
{indent}UNION ALL
{indent}SELECT
{indent}    {selectList}
{indent}FROM query_store_interval_wide
{indent}WHERE server_id = $1
{indent}AND   interval_start_time_utc IS NULL
{indent}AND   collection_time >= $2
{indent}AND   {EndBound("collection_time < $3")}
{indent}AND   first_execution_time >= $2 - {PurgeEdgeMarginSql}
{indent}AND   {EndBound($"first_execution_time <= $3 + {IntervalStartFirstExecMarginSql}")}
{trailingPredicates}";
    }

    /// <summary>The <c>collection_time</c> floor beside an interval-start-placed window on the raw Query Store reads (#7776, #7814): an
    /// interval is collected after it starts, so the floor drops nothing, and the hour is clock-skew slack. It is chunk exclusion, not a filter.</summary>
    public const string CollectionFloorSlackSql = "interval '1 hour'";

    /// <summary>The longest a raw row's <c>collection_time</c> can trail its interval's start: <see cref="QueryStoreCollectionCeiling.Span"/>,
    /// which covers one interval (<see cref="IntervalSpanMargin"/>), the collector's catch-up cap and its replica look-back.</summary>
    public static readonly TimeSpan CollectionCeiling = QueryStoreCollectionCeiling.Span;

    /// <summary><see cref="CollectionCeiling"/> less the interval's own length, for a window that ends on an interval border (#13342): each of its
    /// intervals has ended by then.</summary>
    public static readonly string FinishedCollectionCeilingSql = $"interval '{(long)(CollectionCeiling - IntervalSpanMargin).TotalMinutes} minutes'";

    /// <summary>The <c>collection_time</c> ceiling beside an interval-start-placed window (#7776, #7814): <see cref="CollectionCeiling"/>
    /// above the window end, so it drops no row the window keeps. It is chunk exclusion, not a filter: a historical window reads the chunks
    /// collected within about a day of it rather than every chunk through the present. Hours, because the same span in minutes could be the
    /// text of <see cref="PurgeEdgeMarginSql"/>, which <see cref="WithEdgeMargin"/> rewrites.</summary>
    public const string CollectionCeilingSql = "interval '" + QueryStoreCollectionCeiling.Hours + " hours'";

    /// <summary>True when the server's effective <c>query_store</c> cadence (null: the default) is at most
    /// <see cref="MaxBelowFloorCadence"/> and the largest gap between successive collections near the purge edge is at
    /// most <see cref="MaxBelowFloorGap"/>. An unknown gap (no collection-log rows there) is not allowed.</summary>
    public static bool CadenceAllowsBelowFloor(int? effectiveQueryStoreCadenceMinutes, TimeSpan? maxObservedGap) =>
        TimeSpan.FromMinutes(CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(
            effectiveQueryStoreCadenceMinutes ?? CollectorScheduleDefaults.All["query_store"].FrequencyMinutes)) <= MaxBelowFloorCadence
        && maxObservedGap is TimeSpan g && g <= MaxBelowFloorGap;

    /// <summary>The per-server and fleet-wide <c>query_store</c> frequency overrides. $1 server_id.</summary>
    public const string CadenceOverridesSql = @"
SELECT server_id, frequency_minutes
FROM config.config_collector_schedules
WHERE lower(collector_name) = 'query_store'
AND   (server_id = $1 OR server_id IS NULL)";

    /// <summary>The largest gap between successive <c>status = 'SUCCESS'</c> <c>query_store</c> collections whose time is in
    /// [$2, $3], as seconds. The boundary instants join the log rows as virtual rows, so lead-in and tail gaps count and a range with
    /// no log row reads as the whole span. Only SUCCESS counts: Darling never backdates <c>collect.collection_log</c> rows, and only
    /// Lite writes SKIPPED. $1 server_id.</summary>
    public static readonly string MaxCollectionGapSql = @"
SELECT MAX(EXTRACT(EPOCH FROM (t.collection_time - t.prev)))::float8
FROM (
    SELECT c.collection_time, LAG(c.collection_time) OVER (ORDER BY c.collection_time) AS prev
    FROM (
        SELECT $2::timestamp AS collection_time
        UNION ALL
        SELECT $3::timestamp
        UNION ALL
        SELECT l.collection_time
        FROM collect.collection_log AS l
        WHERE l.server_id = $1
        AND   l.collector_name = 'query_store'
        AND   l.status = 'SUCCESS'
        AND   l.collection_time >= $2
        AND   l.collection_time <= $3
    ) AS c
) AS t";

    /// <summary>
    /// #7746: how far a newly enrolled server's own floor can sit from its <c>filled_since</c> while it is still the first interval and
    /// not a purge edge: <see cref="IntervalSpanMargin"/> plus <see cref="PurgeEdgeMargin"/>. The coverage row is created just before the
    /// first batch (<see cref="EnsureCoverageSql"/>), so the first row sits within <see cref="PurgeEdgeMargin"/> below the claim or a
    /// clock's skew above it, and the interval length is slack for the batch in flight.
    /// </summary>
    public static readonly TimeSpan YoungFloorSpan = IntervalSpanMargin + PurgeEdgeMargin;

    /// <summary>#7746: whether <paramref name="tableFloor"/>, a server's own floor on the table, sits within <see cref="YoungFloorSpan"/> of
    /// <paramref name="filledSince"/> on either side, so its oldest interval is its first and says nothing about the purge. Only such a
    /// server asks for the whole-table floor (<see cref="PlainTableFloorAllServersSql"/>) in <see cref="ResolveReadAsync"/> and takes it
    /// in <see cref="UseTable"/>, so a mature server never pays for the read nor passes on another server's row.</summary>
    public static bool IsYoungFloor(DateTime filledSince, DateTime tableFloor) =>
        (tableFloor >= filledSince ? tableFloor - filledSince : filledSince - tableFloor) <= YoungFloorSpan;

    /// <summary>A bound at or above the last cutoff the purge applied to one server's rows. For a young server
    /// (<see cref="IsYoungFloor"/>) it is the lower of its own floor and the higher of the whole table's floor and the purge's
    /// horizon (<paramref name="horizonDays"/>, the table's own) at <paramref name="utcNow"/>. For any other server it is its own floor.</summary>
    public static DateTime PurgeCutoffBound(DateTime filledSince, DateTime ownFloor, DateTime? tableFloorAllServers, DateTime? utcNow, int horizonDays)
    {
        if (tableFloorAllServers is not DateTime all || utcNow is not DateTime now || !IsYoungFloor(filledSince, ownFloor))
        {
            return ownFloor;
        }

        var horizon = TimeSpan.FromDays(horizonDays);
        var purgeHorizon = now - DateTime.MinValue >= horizon ? now - horizon : DateTime.MinValue;
        var shared = all < purgeHorizon ? purgeHorizon : all;
        return shared < ownFloor ? shared : ownFloor;
    }

    /// <summary>Whether a young server's own floor, taken as a purge edge, would raise the start of a read below raw's floor, so the
    /// whole table's floor is worth a read (#14311).</summary>
    public static bool OwnFloorRaisesYoungStart(DateTime? rawFloor, DateTime windowStart, DateTime filledSince, DateTime ownFloor) =>
        rawFloor is DateTime r && r > windowStart && filledSince < r
        && IsYoungFloor(filledSince, ownFloor)
        && ownFloor + PurgeEdgeMargin > (filledSince > windowStart ? filledSince : windowStart);

    /// <summary>
    /// Read <c>query_store_interval_wide</c> only if all five hold, else raw. The caller adds the schema version (145+)
    /// and clause 6 (<see cref="HasLegacyRowSql"/>).
    /// <list type="number">
    /// <item>Coverage exists and there is no pending batch.</item>
    /// <item><c>filledSince &lt;= max(R, S)</c>.</item>
    /// <item><c>R &gt;= H + <see cref="PurgeEdgeMargin"/></c> or <c>S - <see cref="PurgeEdgeMargin"/> &gt;= H</c>
    /// (#5541). A NULL <c>H</c> is the clock minus the wide horizon, and raw without a clock (#12637). A young server
    /// takes the lower of its own and the all-server floor (#7746), by the purge's clock, never
    /// <paramref name="appliedThrough"/>.</item>
    /// <item>A literal end is at or after <paramref name="appliedThrough"/>. A preset (NULL) skips this, since its end
    /// is the viewer's clock, and so does a splitting reader (#11340).</item>
    /// <item>The window is at least <paramref name="minWindow"/>, or raw no longer holds its start (#12998).</item>
    /// </list>
    /// A NULL <paramref name="rawFloor"/> (a plain store) is minus infinity, so <see cref="ResolveReadAsync"/> passes no minimum then
    /// for a start older than raw's retention span. Every input errs toward raw.
    /// </summary>
    public static bool UseTable(
        DateTime? filledSince,
        bool hasPending,
        DateTime? rawFloor,
        DateTime windowStart,
        DateTime windowEnd,
        DateTime? literalWindowEnd,
        DateTime appliedThrough,
        DateTime? tableFloor,
        TimeSpan minWindow,
        DateTime? tableFloorAllServers = null,
        DateTime? utcNow = null,
        bool splitAtEnd = false)
    {
        if (filledSince is not DateTime f || hasPending)
        {
            return false;
        }

        var rawReadsFrom = rawFloor is DateTime r && r > windowStart ? r : windowStart;
        if (f > rawReadsFrom)
        {
            return false;
        }

        /* #12637: no row for the server says nothing about what raw holds. The purge may have dropped every row, so the floor is
           the purge's own cutoff, and with no clock to place that cutoff the answer is raw. */
        var floorOrCutoff = tableFloor ?? utcNow?.AddDays(-QueryStoreIntervalPartitions.WideHorizonDays);
        if (floorOrCutoff is not DateTime h)
        {
            return false;
        }

        /* #7746: the server's own floor is at or above the last cutoff the purge applied, because the purge deletes oldest first on
           first_execution_time. For a young server (IsYoungFloor) that floor is its first interval, not a purge edge, and the table's
           floor over every server bounds the cutoff for it. The whole-table floor need not be at or above the cutoff: UpsertSql copies
           first_execution_time from raw with no lower bound, and raw takes it from the monitored server's clock, so one server whose
           clock runs behind holds rows below the horizon until the next purge (QueryStoreIntervalPartitions reports them in DEFAULT).
           The purge cuts at the service's UTC clock minus WideHorizonDays (DarlingRetention.PurgeIntervalTableAsync), so the whole-table
           floor is raised to utcNow - WideHorizonDays before the lower of the two floors is taken. appliedThrough is not that clock: it
           stops where this server's batches stopped while the purge keeps cutting, and a horizon taken from it sits below the purge's.
           A skewed row can lower H to the horizon and no further, and the clamp only ever raises the whole-table floor. A mature server
           keeps its own floor: another server's row cannot show the purge dropped nothing of its own. */
        h = PurgeCutoffBound(f, h, tableFloorAllServers, utcNow, QueryStoreIntervalPartitions.WideHorizonDays);

        var edgeFloor = windowStart - PurgeEdgeMargin;
        if (!((rawFloor is DateTime floor && floor >= h + PurgeEdgeMargin) || edgeFloor >= h))
        {
            return false;
        }

        if (!splitAtEnd && literalWindowEnd is DateTime end && end < appliedThrough)
        {
            return false;
        }

        return windowEnd - windowStart >= minWindow || rawReadsFrom > windowStart;
    }

    /// <summary>
    /// The test before any store round trip: whether the gate is worth asking (#12998). A window under
    /// <paramref name="minWindow"/> asks only when its start is older than <see cref="TimescaleSupport.RawRetentionSpan"/>, so a
    /// live short window reads raw at no extra cost. <paramref name="utcNow"/> defaults to this process's clock.
    /// </summary>
    public static bool MayReadTable(DateTime windowStart, DateTime windowEnd, TimeSpan minWindow, DateTime? utcNow = null) =>
        windowEnd - windowStart >= minWindow || StartIsOlderThanRaw(windowStart, utcNow);

    /// <summary>Whether <paramref name="windowStart"/> is older than raw's retention, so raw may have dropped it (#12998).</summary>
    public static bool StartIsOlderThanRaw(DateTime windowStart, DateTime? utcNow = null) =>
        windowStart < (utcNow ?? DateTime.UtcNow) - TimescaleSupport.RawRetentionSpan;

    /// <summary>$1 server ids, or NULL for every server, $2 the window's end (naive UTC).</summary>
    private const string RawHoldsAnySql =
        "SELECT EXISTS (SELECT 1 FROM collect.query_store_stats WHERE ($1::integer[] IS NULL OR server_id = ANY($1)) AND collection_time <= $2)";

    /// <summary>Marks an exception that the raw check below has thrown.</summary>
    private const string RawHoldsNoneMark = "PerformanceMonitor.QueryStoreRawHoldsNone";

    /// <summary>#13010: rethrows <paramref name="tableFault"/>, a failed table read, when raw holds none of a window that ends at <paramref name="windowEnd"/>:
    /// the end is older than raw's retention and raw has no row at or before it. A check that fails rethrows too. A fault thrown here before
    /// is thrown again with no second check. The caller holds no connection: one that does uses <see cref="ThrowIfRawHoldsNoneOnConnectionAsync"/>.</summary>
    /// <param name="serverIds">The servers the read covers, or null for every server.</param>
    public static Task ThrowIfRawHoldsNoneAsync(
        Exception tableFault, NpgsqlDataSource store, IReadOnlyCollection<int>? serverIds, DateTime windowEnd, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(store);
        return ThrowIfRawHoldsNoneAsync(tableFault, windowEnd, async () =>
        {
            await using var connection = await store.OpenConnectionAsync(cancellationToken);
            return await RawHoldsAnyAsync(connection, serverIds, windowEnd, commandTimeoutSeconds, cancellationToken);
        });
    }

    /// <summary><see cref="ThrowIfRawHoldsNoneAsync(Exception, NpgsqlDataSource, IReadOnlyCollection{int}, DateTime, int, CancellationToken)"/> for a caller
    /// that still holds its connection, such as after a failed source decision: a second one could wait for a pool that has none left (#13070).</summary>
    /// <param name="connection">Opened again when the fault broke it, also for a window that needs no check: a caller without
    /// <paramref name="aborted"/> may go on reading on it, unless <paramref name="readsOn"/> is false. A failed reopen rethrows <paramref name="tableFault"/>.</param>
    /// <param name="aborted">The transaction the fault may have aborted, which is rolled back first, or null when there is none to give up.</param>
    /// <param name="readsOn">False for a caller that reads nothing more on the connection: a window that needs no check leaves it closed (#13136).</param>
    public static Task ThrowIfRawHoldsNoneOnConnectionAsync(
        Exception tableFault, NpgsqlConnection connection, NpgsqlTransaction? aborted, IReadOnlyCollection<int>? serverIds, DateTime windowEnd,
        int commandTimeoutSeconds, CancellationToken cancellationToken, bool readsOn = true)
    {
        ArgumentNullException.ThrowIfNull(connection);
        Task<bool> ReopenAsync() => TimescaleSupport.ReopenBrokenConnectionAsync(connection, logger: null, cancellationToken);
        return ThrowIfRawHoldsNoneAsync(tableFault, windowEnd, async () =>
        {
            if (aborted is not null && connection.State == ConnectionState.Open)
            {
                try
                {
                    await aborted.RollbackAsync(cancellationToken);
                }
                catch (Exception ex) when (ex is not OperationCanceledException && connection.State != ConnectionState.Open)
                {
                    /* The rollback found the connection broken. It is opened again below. */
                }
            }

            return await ReopenAsync() && await RawHoldsAnyAsync(connection, serverIds, windowEnd, commandTimeoutSeconds, cancellationToken);
        }, aborted is null && readsOn ? ReopenAsync : null);
    }

    private static async Task ThrowIfRawHoldsNoneAsync(Exception tableFault, DateTime windowEnd, Func<Task<bool>> rawHoldsAny, Func<Task<bool>>? reopen = null)
    {
        ArgumentNullException.ThrowIfNull(tableFault);
        if (tableFault.Data.Contains(RawHoldsNoneMark))
        {
            ExceptionDispatchInfo.Throw(tableFault);
        }

        if (!StartIsOlderThanRaw(windowEnd))
        {
            if (reopen is not null && !await reopen())
            {
                ExceptionDispatchInfo.Throw(tableFault);
            }

            return;
        }

        try
        {
            if (await rawHoldsAny())
            {
                return;
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Nothing shows that raw holds the window, so the table's fault below is the answer. */
        }

        tableFault.Data[RawHoldsNoneMark] = true;
        ExceptionDispatchInfo.Throw(tableFault);
    }

    private static async Task<bool> RawHoldsAnyAsync(
        NpgsqlConnection connection, IReadOnlyCollection<int>? serverIds, DateTime windowEnd, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(RawHoldsAnySql, connection) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = serverIds is null ? DBNull.Value : serverIds.ToArray() });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified) });
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>The clamp (review D4R H3): the table read's own lower bound AT and ABOVE raw's floor,
    /// <c>max(windowStart, rawFloor)</c>; <see cref="ResolveReadAsync"/> extends it below the floor.
    /// Raw chunks drop whole, so bounding the table there returns exactly the raw read's own answer over the
    /// snapshots raw still holds, reaching further back only where raw has already dropped the chunk.</summary>
    public static DateTime ClampedStart(DateTime? rawFloor, DateTime windowStart) =>
        rawFloor is DateTime r && r > windowStart ? r : windowStart;

    /// <summary>
    /// What one <c>_wide</c> read may bind as its lower bound, and what it must disclose. Below raw's chunk floor the
    /// table reads only as far as <see cref="ExactBelowFloorStart"/>.
    /// </summary>
    /// <param name="UseTable">The gate's answer (<see cref="UseTable"/> plus clause 6).</param>
    /// <param name="ClampedStart"><c>max(windowStart, rawFloor)</c>.</param>
    /// <param name="ReadStart">The table read's lower bound.</param>
    /// <param name="BelowFloorStart">Non-null only when the read reaches below raw's floor.</param>
    /// <param name="StartBound">Which bound set <see cref="ReadStart"/>.</param>
    /// <param name="DecisionFailed">True only when the source decision faulted and the plan is the raw fallback.</param>
    /// <param name="SplitAtEnd">#11340: the table serves intervals collected at or before the literal end, raw the rest.</param>
    /// <param name="Source">#9287: the Viewer's note of which UTC days came from rollups and which from the table.</param>
    /// <param name="DecisionFault">#11559: the faulted decision's exception text. The Viewer passes no logger.</param>
    /// <param name="AppliedThrough">#13005: the server's applied point, when the table serves. A window that ends before it can have intervals
    /// whose row was collected after that end.</param>
    /// <param name="DecisionError">#13010: the faulted decision's exception, for <see cref="ThrowIfRawHoldsNoneOnConnectionAsync"/>.</param>
    public readonly record struct WideReadPlan(
        bool UseTable,
        DateTime ClampedStart,
        DateTime ReadStart,
        DateTime? BelowFloorStart,
        WideStartBound StartBound = WideStartBound.Window,
        bool DecisionFailed = false,
        QueryStoreClosedDayRollup.ReadSource? Source = null,
        bool SplitAtEnd = false,
        string? DecisionFault = null,
        DateTime? AppliedThrough = null,
        Exception? DecisionError = null)
    {
        /// <summary>Where the table's proven-complete history starts for this read: <see cref="ReadStart"/>
        /// whenever the table serves. NULL when the table does not serve (the gate could not decide), because the
        /// surface then reports the raw tier's own reach.</summary>
        public DateTime? EffectiveStart => UseTable ? ReadStart : null;
    }

    /// <summary>
    /// Whether the gate may route a window holding a legacy row (<c>interval_start_time_utc IS NULL</c>) to the table. Required by
    /// <see cref="ResolveReadAsync"/> and <see cref="ReadsTableAsync"/> so a new reader cannot reach the cheap path by omission
    /// (see <see cref="HasLegacyRowSql"/>).
    /// </summary>
    public enum LegacyRows
    {
        /// <summary>The reader keeps the newest snapshot per interval, which the table holds for a legacy row too. Clause 6 is skipped.</summary>
        Allow,
        /// <summary>The reader places a row at every <c>collection_time</c> it was stored at, which the table cannot give back. Clause 6 refuses the table when the window holds a legacy row.</summary>
        Refuse,
    }

    /// <summary>#4689: which bound set a <c>_wide</c> read's lower bound.</summary>
    public enum WideStartBound
    {
        /// <summary>The window's own start: nothing was cut.</summary>
        Window,
        /// <summary>The table's coverage claim (<c>filled_since</c>) starts later than the window.</summary>
        FilledSince,
        /// <summary>The 10-day purge edge plus the one-day interval-span margin starts later than the window.</summary>
        TablePurgeEdge,
        /// <summary>No exact span below raw's chunk floor: the read is clamped at the floor, as before #4689.</summary>
        RawFloor,
        /// <summary>The server's Query Store collection cadence is over <see cref="MaxBelowFloorCadence"/>, or a gap in its collection
        /// log near the purge edge is over <see cref="MaxBelowFloorGap"/>: the read is clamped at raw's floor.</summary>
        RawFloorSlowCadence,
        /// <summary>The table is younger than the gap check's window: the collection log does not yet cover the
        /// interval table's purge edge, so the read is clamped at raw's floor.</summary>
        RawFloorLogNotYetCovering,
    }

    /// <summary>#4689: the note a table-served Query Store read carries when the interval table started later than the window.
    /// <paramref name="settingServer"/> names the server whose history set the common start of a many-server read.
    /// <para>#4966: <paramref name="effectiveStart"/> is the start as the caller prints it in <c>effective_start</c>
    /// (<c>McpHelpers.FormatEffectiveStart</c>, UTC with the Z). The page finds the instant in the sentence by that exact text to show
    /// it in the browser's zone.</para></summary>
    public static string HistoryNote(string effectiveStart, WideStartBound bound, bool manyServers, string? settingServer = null)
    {
        var scope = manyServers ? "the servers in scope" : "this server";
        var reason = bound switch
        {
            WideStartBound.FilledSince =>
                $"The interval table began keeping complete history for {(!manyServers ? "this server" : settingServer ?? "these servers")} at {effectiveStart}.",
            WideStartBound.TablePurgeEdge =>
                "The interval table keeps 10 days, and intervals that began before its purge edge are not read.",
            WideStartBound.RawFloorSlowCadence =>
                $"{(!manyServers ? "This server's" : settingServer is null ? "A server's" : settingServer + "'s")} Query Store collection cadence is over 60 minutes, or its collection log shows a gap over 65 minutes, so older intervals are not read from the interval table.",
            WideStartBound.RawFloorLogNotYetCovering =>
                "The collection log does not yet cover the interval table's purge edge, so older intervals are not read from the interval table.",
            _ =>
                "The read is clamped at the raw tier's retention floor: nothing older than it can be shown exactly.",
        };
        return $"The window reaches further back than the Query Store history this store holds for {scope}. Nothing older than {effectiveStart} was read. Past the raw tier's retention, intervals are read from the per-interval table (kept 10 days), which holds exactly what raw held for them. "
            + reason;
    }

    /// <summary>#4689: the short parenthetical a table-served grid banner appends to its "Showing since" line, or
    /// null when the window's own start or raw's floor set the start.</summary>
    public static string? BannerReason(WideStartBound bound) => bound switch
    {
        WideStartBound.FilledSince => " (interval table complete from then)",
        WideStartBound.TablePurgeEdge => " (interval table keeps 10 days)",
        WideStartBound.RawFloorSlowCadence => " (slow Query Store cadence)",
        WideStartBound.RawFloorLogNotYetCovering => " (collection log not yet covering the purge edge)",
        _ => null,
    };

    /// <summary>The window, in days after the table floor's UTC day, the cached gap verdict covers. A superset of
    /// the two days the decision needs from any floor inside that day, so the cached maximum gap is never smaller
    /// than the exact one: a gap inside the decision's sub-window lies inside a gap of the superset series. The
    /// verdict can only clamp more, never less.</summary>
    internal const int GapCacheWindowDays = 3;

    /// <summary>A settle margin beyond <see cref="WatermarkPolicy.MaxCatchup"/>: a gap window counts as settled
    /// (no collection can still land inside it) only once its end is this much older than the catch-up cap.</summary>
    internal static readonly TimeSpan GapSettleMargin = TimeSpan.FromMinutes(5);

    /// <summary>True when the gap window of <paramref name="floorDay"/> ends at least
    /// <see cref="WatermarkPolicy.MaxCatchup"/> + <see cref="GapSettleMargin"/> before now.</summary>
    internal static bool GapWindowSettled(DateTime floorDay) =>
        floorDay.AddDays(GapCacheWindowDays) <= GapCacheClock() - WatermarkPolicy.MaxCatchup - GapSettleMargin;

    private static readonly System.Collections.Concurrent.ConcurrentDictionary<(string StoreKey, int ServerId, string Table, DateTime From, DateTime WindowEnd, int CadenceMinutes), TimeSpan?> GapCache = new();

    private static int _gapReads;

    /// <summary>The clock the settled-window rule reads; tests replace it.</summary>
    internal static Func<DateTime> GapCacheClock = static () => DateTime.UtcNow;

    private static readonly ConcurrentDictionary<string, int> GapReadsByStore = new();

    private static string GapStoreKey(NpgsqlConnection connection) => connection.Host + ":" + connection.Port + "/" + connection.Database;

    /// <summary>Actual executions of <see cref="MaxCollectionGapSql"/> against the connection's store since the last reset.</summary>
    internal static int GapReadsForStoreForTests(NpgsqlConnection connection) => GapReadsByStore.TryGetValue(GapStoreKey(connection), out var n) ? n : 0;

    /// <summary>Actual executions of <see cref="MaxCollectionGapSql"/> since the last reset.</summary>
    internal static int GapReadsForTests => Volatile.Read(ref _gapReads);

    /// <summary>Empties the gap-verdict cache and zeroes <see cref="GapReadsForTests"/>.</summary>
    internal static void ResetGapCacheForTests()
    {
        GapCache.Clear();
        Volatile.Write(ref _gapReads, 0);
        GapReadsByStore.Clear();
        GapCacheClock = static () => DateTime.UtcNow;
    }

    /// <summary>
    /// The largest query_store collection gap in the <see cref="GapCacheWindowDays"/> from the floor day, cached because
    /// it reads compressed <c>collection_log</c> chunks. Only a settled verdict is cached
    /// (<see cref="GapWindowSettled"/>). <paramref name="table"/> keys the entry so wide and latest checks do not evict
    /// each other (#6750).
    /// </summary>
    internal static async Task<TimeSpan?> MaxCollectionGapCachedAsync(
        NpgsqlConnection connection, int serverId, DateTime tableFloor, int frequencyMinutes, int commandTimeoutSeconds, CancellationToken cancellationToken,
        string table = TableName, DateTime? filledSince = null)
    {
        var floorDay = DateTime.SpecifyKind(tableFloor.Date, DateTimeKind.Unspecified);
        var windowEnd = floorDay.AddDays(GapCacheWindowDays);

        /* No read starts before filled_since, and a server has no collections before it was added. */
        var from = filledSince is DateTime f && f > floorDay && f < windowEnd ? DateTime.SpecifyKind(f, DateTimeKind.Unspecified) : floorDay;
        var storeKey = GapStoreKey(connection);
        var key = (storeKey, serverId, table, from, windowEnd, frequencyMinutes);
        if (GapCache.TryGetValue(key, out var cached))
        {
            return cached;
        }

        TimeSpan? gap = null;
        await using (var gapCommand = new NpgsqlCommand(MaxCollectionGapSql, connection) { CommandTimeout = commandTimeoutSeconds })
        {
            gapCommand.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            gapCommand.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = from });
            gapCommand.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = windowEnd });
            Interlocked.Increment(ref _gapReads);
            GapReadsByStore.AddOrUpdate(storeKey, 1, (_, n) => n + 1);
            if (await gapCommand.ExecuteScalarAsync(cancellationToken) is double seconds)
            {
                gap = TimeSpan.FromSeconds(seconds);
            }
        }

        if (gap is not null && GapWindowSettled(floorDay))
        {
            foreach (var stale in GapCache.Keys)
            {
                if (stale.StoreKey == storeKey && stale.ServerId == serverId && stale.Table == table)
                {
                    GapCache.TryRemove(stale, out _);
                }
            }

            GapCache[key] = gap;
        }

        return gap;
    }

    internal enum BelowFloorVerdict
    {
        Allowed,
        SlowCadence,
        LogNotYetCovering,
    }

    /// <summary>The cadence and gap verdict for reading below raw's floor from a table whose floor is <paramref name="tableFloor"/>.
    /// <paramref name="table"/> (#6750) keys the gap cache.
    /// <para>#11426: <paramref name="inTransaction"/> says the connection is inside an explicit transaction. The override probe, whose
    /// failure this method swallows, then runs under a SAVEPOINT (as <see cref="StoreWideInputsCache.EnsureTableFloorsAsync"/>), else a
    /// server-side error aborts the caller's transaction with 25P02. The gap read's fault propagates to
    /// <see cref="ResolveReadAsync"/>, which answers <c>DecisionFailed</c>.</para></summary>
    internal static async Task<BelowFloorVerdict> CadenceAllowsAsync(
        NpgsqlConnection connection, int serverId, DateTime tableFloor, DateTime filledSince, int commandTimeoutSeconds, ILogger? logger, CancellationToken cancellationToken,
        string table = TableName, bool inTransaction = false)
    {
        int? perServer = null;
        int? fleet = null;
        if (inTransaction)
        {
            /* Outside the try: a failure here means the transaction or connection is already gone, and it must reach the caller as the
               decision's fault, not as a slow cadence. */
            await StoreWideInputsCache.ExecuteAsync(connection, CadenceSavepointSql, commandTimeoutSeconds, cancellationToken);
        }

        try
        {
            /* The reader is closed before the RELEASE below: a statement cannot run on a connection with an open reader. */
            await using (var cadence = new NpgsqlCommand(CadenceOverridesSql, connection) { CommandTimeout = commandTimeoutSeconds })
            {
                cadence.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
                await using var reader = await cadence.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    var minutes = reader.IsDBNull(1) ? (int?)null : reader.GetInt32(1);
                    if (reader.IsDBNull(0))
                    {
                        fleet = minutes;
                    }
                    else
                    {
                        perServer = minutes;
                    }
                }
            }

            if (inTransaction)
            {
                await StoreWideInputsCache.ExecuteAsync(connection, CadenceReleaseSql, commandTimeoutSeconds, cancellationToken);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* The cadence is unknown, so reading below the floor is not allowed; the at-floor table read stands. */
            logger?.LogWarning(ex, "Query Store cadence probe failed for server {ServerId}; not reading below raw's floor", serverId);
            if (inTransaction)
            {
                /* Undo the failed probe only, so the transaction, its snapshot and every later statement on it carry on. If this fails
                   too, the connection is gone, and the gap read that follows (or the caller's next statement) fails and refuses. */
                try
                {
                    await StoreWideInputsCache.ExecuteAsync(connection, CadenceRollbackSql, commandTimeoutSeconds, cancellationToken);
                }
                catch (Exception rollback) when (rollback is not OperationCanceledException)
                {
                    logger?.LogWarning("Query Store cadence probe: the rollback to the savepoint failed ({Failure})", rollback.Message);
                }
            }

            return BelowFloorVerdict.SlowCadence;
        }

        var frequency = CollectorScheduleDefaults.ResolveFrequencyMinutes("query_store", perServer, fleet);
        if (TimeSpan.FromMinutes(CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(frequency)) > MaxBelowFloorCadence)
        {
            return BelowFloorVerdict.SlowCadence;
        }

        /* A young table's gap window reaches into time the log has not settled over yet: its virtual end row would
           read as a long tail gap, so name the real reason before reading the gap. */
        if (!GapWindowSettled(DateTime.SpecifyKind(tableFloor.Date, DateTimeKind.Unspecified)))
        {
            return BelowFloorVerdict.LogNotYetCovering;
        }

        var gap = await MaxCollectionGapCachedAsync(connection, serverId, tableFloor, frequency, commandTimeoutSeconds, cancellationToken, table, filledSince);

        return CadenceAllowsBelowFloor(frequency, gap) ? BelowFloorVerdict.Allowed : BelowFloorVerdict.SlowCadence;
    }

    /// <summary>
    /// The lowest instant below raw's floor from which the table provably equals what raw said before its purge, else
    /// NULL. Bounded by <paramref name="filledSince"/>, <paramref name="tableFloor"/> (<see cref="PurgeCutoffBound"/>) plus
    /// <see cref="PurgeEdgeMargin"/> (the purge deletes by <c>first_execution_time</c>) and the window start. Also used for
    /// <c>query_store_interval_latest</c> (#6750).
    /// </summary>
    public static (DateTime Start, WideStartBound Bound)? ExactBelowFloorStart(
        DateTime? rawFloor, DateTime windowStart, DateTime filledSince, DateTime? tableFloor)
    {
        if (rawFloor is not DateTime r || r <= windowStart || tableFloor is not DateTime h)
        {
            return null;
        }

        /* Ties prefer the coverage claim over the purge edge over the window. */
        var start = windowStart;
        var bound = WideStartBound.Window;
        var retentionSafe = h + PurgeEdgeMargin;
        if (retentionSafe >= start)
        {
            start = retentionSafe;
            bound = WideStartBound.TablePurgeEdge;
        }

        if (filledSince >= start)
        {
            start = filledSince;
            bound = WideStartBound.FilledSince;
        }

        return start < r ? (start, bound) : null;
    }

    /// <summary>
    /// <see cref="ResolveReadAsync"/> reduced to the gate's answer and the clamp (<see cref="ClampedStart"/>). A caller reading below
    /// raw's floor binds <see cref="WideReadPlan.ReadStart"/> from <see cref="ResolveReadAsync"/> instead.
    /// <paramref name="legacyRows"/> is required: <see cref="LegacyRows.Refuse"/> turns clause 6 on. A failed decision looks like "raw" here,
    /// so a reader that falls back to raw asks <see cref="ResolveReadAsync"/> and <see cref="ThrowIfRawHoldsNoneOnConnectionAsync"/> (#13010).
    /// </summary>
    public static async Task<(bool UseTable, DateTime ClampedStart)> ReadsTableAsync(
        NpgsqlConnection connection,
        int serverId,
        DateTime windowStart,
        DateTime windowEnd,
        DateTime? literalWindowEnd,
        TimeSpan minWindow,
        int commandTimeoutSeconds,
        ILogger? logger,
        LegacyRows legacyRows,
        CancellationToken cancellationToken,
        bool inTransaction = false)
    {
        var p = await ResolveReadAsync(
            connection, serverId, windowStart, windowEnd, literalWindowEnd, minWindow,
            commandTimeoutSeconds, logger, legacyRows, cancellationToken, inTransaction: inTransaction);
        return (p.UseTable, p.ClampedStart);
    }

    /// <summary>
    /// The inputs <see cref="ResolveReadAsync"/> reads that do not depend on the server: the raw floor of
    /// <see cref="RawChunkFloorSql"/>, which reads TimescaleDB's catalog for the whole store. A caller resolving many servers for one
    /// window passes one <see cref="StoreWideInputsCache"/> to each call.
    /// </summary>
    public sealed record StoreWideInputs(DateTime? RawFloor);

    /// <summary>
    /// A per-check holder for <see cref="StoreWideInputs"/>, so the raw floor is read at most once per check.
    /// <see cref="ReadTableFloorsTogether"/> fetches the named servers' table floors in one statement (#6807). Every
    /// server in one check must be resolved for the same window.
    /// </summary>
    public sealed class StoreWideInputsCache
    {
        internal StoreWideInputs? Value;

        /// <summary>The table floors <see cref="PlainTableFloorsSql"/> answered; null until it ran, and after it failed.</summary>
        internal Dictionary<int, DateTime?>? TableFloors;

        /// <summary>#7746: the table's floor over every server (<see cref="PlainTableFloorAllServersSql"/>), tried at most once per check and
        /// only when a young server's own floor (<see cref="IsYoungFloor"/>) refused clause 3 or would raise the read's start. <see cref="TableFloorAllServersRead"/> says the
        /// statement was tried; a NULL answer is an empty table, or a statement that faulted.</summary>
        internal DateTime? TableFloorAllServers;

        internal bool TableFloorAllServersRead;

        /// <summary>A test's replacement for <see cref="PlainTableFloorsSql"/>, one that faults or sleeps, to drive the fallback. Scoped to
        /// the test's own async flow, so no other caller ever sees it.</summary>
        internal static readonly AsyncLocal<string?> TableFloorsSqlForTests = new();

        /// <summary>A test's replacement for <see cref="PlainTableFloorAllServersSql"/>, one that faults, to drive the fault path (#7746).
        /// Scoped to the test's own async flow, so no other caller ever sees it.</summary>
        internal static readonly AsyncLocal<string?> TableFloorAllServersSqlForTests = new();

        private int[]? _floorServers;
        private bool _inTransaction;

        /// <summary>#11426: the caller said the connection is inside an explicit transaction (<see cref="ReadTableFloorsTogether"/>).</summary>
        internal bool InTransaction => _inTransaction;
        private bool _floorsTried;

        /// <summary>
        /// Asks for the table floors of <paramref name="serverIds"/> to be read in one statement when the first of them reaches the floor
        /// step. Reads nothing now. <paramref name="inTransaction"/>: the statement then runs under a SAVEPOINT, so its failure rolls back
        /// only itself.
        /// </summary>
        public void ReadTableFloorsTogether(IEnumerable<int> serverIds, bool inTransaction)
        {
            ArgumentNullException.ThrowIfNull(serverIds);
            _floorServers = serverIds.Distinct().ToArray();
            _inTransaction = inTransaction;
        }

        /// <summary>Runs <see cref="PlainTableFloorsSql"/> once, at the first server to reach the floor step. A fault leaves
        /// <see cref="TableFloors"/> null; cancellation propagates.</summary>
        internal async Task EnsureTableFloorsAsync(
            NpgsqlConnection connection, DateTime clampedStart, DateTime? literalWindowEnd, int commandTimeoutSeconds, ILogger? logger, CancellationToken cancellationToken)
        {
            if (_floorsTried || _floorServers is not { Length: > 0 } ids)
            {
                return;
            }

            _floorsTried = true;
            if (_inTransaction)
            {
                await ExecuteAsync(connection, TableFloorsSavepointSql, commandTimeoutSeconds, cancellationToken);
            }

            try
            {
                var floors = new Dictionary<int, DateTime?>(ids.Length);
                await using (var command = new NpgsqlCommand(TableFloorsSqlForTests.Value ?? PlainTableFloorsSql, connection) { CommandTimeout = Math.Min(TableFloorsPrefetchSeconds, commandTimeoutSeconds) })
                {
                    command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = ids });
                    command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(clampedStart, DateTimeKind.Unspecified) });
                    command.Parameters.Add(new NpgsqlParameter
                    {
                        NpgsqlDbType = NpgsqlDbType.Timestamp,
                        Value = literalWindowEnd is DateTime e ? DateTime.SpecifyKind(e, DateTimeKind.Unspecified) : DBNull.Value,
                    });
                    await using var reader = await command.ExecuteReaderAsync(cancellationToken);
                    while (await reader.ReadAsync(cancellationToken))
                    {
                        floors[reader.GetInt32(0)] = reader.IsDBNull(1) ? null : reader.GetDateTime(1);
                    }
                }

                if (_inTransaction)
                {
                    await ExecuteAsync(connection, TableFloorsReleaseSql, commandTimeoutSeconds, cancellationToken);
                }

                TableFloors = floors;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                TableFloors = null;
                logger?.LogInformation("Query Store table floors for {Servers} servers in one statement failed ({Failure}); each server reads its own", ids.Length, ex.Message);
                if (_inTransaction)
                {
                    /* Undo the failed statement only. If this fails too, the connection is gone, and each server's own statements fail
                       and refuse, as they would have on that connection without the prefetch. */
                    try
                    {
                        await ExecuteAsync(connection, TableFloorsRollbackSql, commandTimeoutSeconds, cancellationToken);
                    }
                    catch (Exception rollback) when (rollback is not OperationCanceledException)
                    {
                        logger?.LogWarning("Query Store table floors: the rollback to the savepoint failed ({Failure})", rollback.Message);
                    }
                }
            }
        }

        /// <summary>#7746: runs <see cref="PlainTableFloorAllServersSql"/> once per check, at the first young server
        /// (<see cref="IsYoungFloor"/>) whose own floor refused clause 3 or would raise the read's start, and answers later ones from <see cref="TableFloorAllServers"/>.
        /// It is marked tried first, so a fault leaves a NULL answer for later servers instead of each paying the deadline again. In a
        /// transaction it runs under the prefetch's savepoint. The fault propagates as this server's decision, which reads raw.</summary>
        internal async Task<DateTime?> ReadTableFloorAllServersAsync(NpgsqlConnection connection, int commandTimeoutSeconds, ILogger? logger, CancellationToken cancellationToken)
        {
            if (TableFloorAllServersRead)
            {
                return TableFloorAllServers;
            }

            TableFloorAllServersRead = true;
            if (_inTransaction)
            {
                await ExecuteAsync(connection, TableFloorsSavepointSql, commandTimeoutSeconds, cancellationToken);
            }

            try
            {
                await using (var command = new NpgsqlCommand(TableFloorAllServersSqlForTests.Value ?? PlainTableFloorAllServersSql, connection) { CommandTimeout = commandTimeoutSeconds })
                {
                    TableFloorAllServers = await command.ExecuteScalarAsync(cancellationToken) as DateTime?;
                }

                if (_inTransaction)
                {
                    await ExecuteAsync(connection, TableFloorsReleaseSql, commandTimeoutSeconds, cancellationToken);
                }

                return TableFloorAllServers;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                TableFloorAllServers = null;
                if (_inTransaction)
                {
                    /* Undo the failed statement only. If this fails too, the connection is gone, and every later statement on it fails and
                       refuses, as it would have on that connection without this read. */
                    try
                    {
                        await ExecuteAsync(connection, TableFloorsRollbackSql, commandTimeoutSeconds, cancellationToken);
                    }
                    catch (Exception rollback) when (rollback is not OperationCanceledException)
                    {
                        logger?.LogWarning("Query Store whole-table floor: the rollback to the savepoint failed ({Failure})", rollback.Message);
                    }
                }

                throw;
            }
        }

        internal static async Task ExecuteAsync(NpgsqlConnection connection, string sql, int commandTimeoutSeconds, CancellationToken cancellationToken)
        {
            await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = commandTimeoutSeconds };
            await command.ExecuteNonQueryAsync(cancellationToken);
        }
    }

    /// <summary>#11426: the savepoint the cadence override probe runs under inside an explicit transaction.</summary>
    private const string CadenceSavepointSql = "SAVEPOINT query_store_cadence";

    /// <summary>#11426: drops the savepoint once the cadence override probe answered.</summary>
    private const string CadenceReleaseSql = "RELEASE SAVEPOINT query_store_cadence";

    /// <summary>#11426: undoes a failed cadence override probe, and only it, so the transaction and its snapshot carry on.</summary>
    private const string CadenceRollbackSql = "ROLLBACK TO SAVEPOINT query_store_cadence; RELEASE SAVEPOINT query_store_cadence";

    /// <summary>#6807: the savepoint the fleet floor statement runs under inside an explicit transaction.</summary>
    private const string TableFloorsSavepointSql = "SAVEPOINT query_store_table_floors";

    /// <summary>#6807: drops the savepoint once the fleet floor statement answered.</summary>
    private const string TableFloorsReleaseSql = "RELEASE SAVEPOINT query_store_table_floors";

    /// <summary>#6807: undoes a failed fleet floor statement, and only it, so the transaction and its snapshot carry on.</summary>
    private const string TableFloorsRollbackSql = "ROLLBACK TO SAVEPOINT query_store_table_floors; RELEASE SAVEPOINT query_store_table_floors";

    /// <summary>
    /// <see cref="UseTable"/> plus its store round trips, the clamp and the read's lower bound, on one connection.
    /// <para><paramref name="legacyRows"/> has no default, so a new reader must choose. Use
    /// <see cref="LegacyRows.Refuse"/> when a row is placed at every <c>collection_time</c>. Allow avoids a probe that
    /// decompresses every batch.</para>
    /// <para><paramref name="splitAtLiteralEnd"/> promises the reader handles <see cref="WideReadPlan.SplitAtEnd"/>
    /// (#11340). <paramref name="inTransaction"/> puts the one fault-swallowing probe under a savepoint (#11426).</para>
    /// </summary>
    public static async Task<WideReadPlan> ResolveReadAsync(
        NpgsqlConnection connection,
        int serverId,
        DateTime windowStart,
        DateTime windowEnd,
        DateTime? literalWindowEnd,
        TimeSpan minWindow,
        int commandTimeoutSeconds,
        ILogger? logger,
        LegacyRows legacyRows,
        CancellationToken cancellationToken,
        StoreWideInputsCache? storeWide = null,
        bool splitAtLiteralEnd = false,
        bool inTransaction = false)
    {
        /* The probes bind these as timestamp-without-time-zone, which Npgsql refuses for Kind=Utc; a caller that
           resolves its window from DateTime.UtcNow (the MCP tool) would otherwise fail every decision and read raw. */
        windowStart = DateTime.SpecifyKind(windowStart, DateTimeKind.Unspecified);
        windowEnd = DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified);
        literalWindowEnd = literalWindowEnd is DateTime lw ? DateTime.SpecifyKind(lw, DateTimeKind.Unspecified) : null;
        try
        {
            DateTime? filledSince;
            DateTime appliedThrough;
            bool hasPending;
            bool hasTimescale;
            DateTime storeNow;
            await using (var inputs = new NpgsqlCommand(ReadSourceInputsSql, connection) { CommandTimeout = commandTimeoutSeconds })
            {
                inputs.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
                await using var reader = await inputs.ExecuteReaderAsync(cancellationToken);
                await reader.ReadAsync(cancellationToken);
                filledSince = reader.IsDBNull(0) ? null : reader.GetDateTime(0);
                appliedThrough = reader.IsDBNull(1) ? DateTime.MinValue : reader.GetDateTime(1);
                hasPending = reader.GetBoolean(2);
                hasTimescale = reader.GetBoolean(3);
                storeNow = reader.GetDateTime(4);
            }

            if (filledSince is null || hasPending)
            {
                return new WideReadPlan(false, windowStart, windowStart, null);
            }

            /* Review D4R H1: clauses 4 and 5 need no table floor at all, so check them before the two
               remaining round trips (RawChunkFloorSql's metadata read and, worse, PlainTableFloorSql's
               unindexed server-wide scan). A short window or a literal end before appliedThrough can only
               ever land on "raw" (UseTable's own tail), so failing here saves both queries. #12998: a short window that
               starts before raw's retention goes on, since the table may be the only place that holds it. */
            if (!MayReadTable(windowStart, windowEnd, minWindow, storeNow) || (!splitAtLiteralEnd && literalWindowEnd is DateTime e && e < appliedThrough))
            {
                return new WideReadPlan(false, windowStart, windowStart, null);
            }

            DateTime? rawFloor = null;
            if (hasTimescale && storeWide?.Value is StoreWideInputs cached)
            {
                rawFloor = cached.RawFloor;
            }
            else if (hasTimescale)
            {
                await using var floors = new NpgsqlCommand(RawChunkFloorSql, connection) { CommandTimeout = commandTimeoutSeconds };
                rawFloor = await floors.ExecuteScalarAsync(cancellationToken) as DateTime?;
                if (storeWide is not null)
                {
                    storeWide.Value = new StoreWideInputs(rawFloor);
                }
            }

            /* #12998: with no chunk floor (raw is not a hypertable) nothing here shows what the purge deleted, so a start older than raw's
               retention span has no minimum window. Clause 3 still proves the table. */
            if (rawFloor is null && StartIsOlderThanRaw(windowStart, storeNow))
            {
                minWindow = TimeSpan.Zero;
            }

            /* Clause 2 (filledSince <= max(rawFloor, windowStart)) needs only rawFloor, already in hand from
               RawChunkFloorSql's metadata read (or never set, on a non-Timescale store) — never the table floor.
               An upgraded store whose claim doesn't cover the window yet fails here, before PlainTableFloorSql's
               scan, instead of after it. */
            if (filledSince > ClampedStart(rawFloor, windowStart))
            {
                return new WideReadPlan(false, windowStart, windowStart, null);
            }

            /* #12998: raw holds the short window's start, so clause 5 refuses it and the table floor is not read. */
            if (windowEnd - windowStart < minWindow && ClampedStart(rawFloor, windowStart) == windowStart)
            {
                return new WideReadPlan(false, windowStart, windowStart, null);
            }

            DateTime? tableFloor;
            if (storeWide is not null)
            {
                await storeWide.EnsureTableFloorsAsync(connection, ClampedStart(rawFloor, windowStart), literalWindowEnd, commandTimeoutSeconds, logger, cancellationToken);
            }

            if (storeWide?.TableFloors is { } prefetched && prefetched.TryGetValue(serverId, out var prefetchedFloor))
            {
                tableFloor = prefetchedFloor;
            }
            else
            {
                await using var plain = new NpgsqlCommand(PlainTableFloorSql, connection) { CommandTimeout = commandTimeoutSeconds };
                plain.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
                tableFloor = await plain.ExecuteScalarAsync(cancellationToken) as DateTime?;
            }

            var useTable = UseTable(filledSince, hasPending, rawFloor, windowStart, windowEnd, literalWindowEnd, appliedThrough, tableFloor, minWindow, utcNow: storeNow, splitAtEnd: splitAtLiteralEnd);
            DateTime? allServersFloor = null;
            if (!useTable && tableFloor is DateTime ownFloor && IsYoungFloor(filledSince.Value, ownFloor))
            {
                /* #7746: clauses 1, 2, 4 and 5 were checked above, so this refusal is clause 3's, on the server's own floor, and the server is
                   young: its own floor is its first interval, not a purge edge. The table's floor over every server bounds the purge's cutoff
                   for this server too (PlainTableFloorAllServersSql), so the clause is asked once more with it, raised to the store clock
                   minus the horizon. A server it refuses again reads raw, as before, and a mature server never reaches this read. A fault
                   here is the decision's, and reads raw; through storeWide the statement is tried once per check, and inside a transaction
                   it runs under a savepoint. */
                allServersFloor = await ReadTableFloorAllServersAsync(connection, storeWide, commandTimeoutSeconds, logger, cancellationToken);
                useTable = UseTable(filledSince, hasPending, rawFloor, windowStart, windowEnd, literalWindowEnd, appliedThrough, tableFloor, minWindow, allServersFloor, storeNow, splitAtLiteralEnd);
            }

            var clampedStart = ClampedStart(rawFloor, windowStart);

            /* Clause 6 (2026 field review): only checked once clauses 1-5 already say "table" — a store
               refused for any other reason never pays this probe — and only for a caller that asked
               (LegacyRows.Refuse). See HasLegacyRowSql's remarks for why a legacy row
               (interval_start_time_utc IS NULL) makes the table's answer wrong for ONE kind of reader, not merely stale:
               the upsert's identity carries no collection_time, so a legacy interval re-fetched across several
               cycles keeps only its latest snapshot, and a caller that places these rows at collection_time
               needs every one of them. A caller that keeps the newest snapshot per interval reads the same rows
               either way and skips the probe. */
            if (useTable && legacyRows == LegacyRows.Refuse)
            {
                await using var legacy = new NpgsqlCommand(HasLegacyRowSql, connection) { CommandTimeout = commandTimeoutSeconds };
                legacy.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
                legacy.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = clampedStart });
                legacy.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = windowEnd });
                var hasLegacyRow = (bool)(await legacy.ExecuteScalarAsync(cancellationToken))!;
                if (hasLegacyRow)
                {
                    useTable = false;
                }
            }

            var purgeBound = tableFloor;
            if (useTable && tableFloor is DateTime edge && OwnFloorRaisesYoungStart(rawFloor, windowStart, filledSince.Value, edge))
            {
                /* #14311: the gate can pass on the server's own floor, and the start still needs the bound the gate uses for a young server. */
                allServersFloor ??= await ReadTableFloorAllServersAsync(connection, storeWide, commandTimeoutSeconds, logger, cancellationToken);
                purgeBound = PurgeCutoffBound(filledSince.Value, edge, allServersFloor, storeNow, QueryStoreIntervalPartitions.WideHorizonDays);
            }

            var below = useTable
                ? ExactBelowFloorStart(rawFloor, windowStart, filledSince.Value, purgeBound)
                : null;
            var clampReason = (WideStartBound?)null;
            if (below is not null && tableFloor is DateTime tf)
            {
                var verdict = await CadenceAllowsAsync(
                    connection, serverId, tf, filledSince!.Value, commandTimeoutSeconds, logger, cancellationToken, inTransaction: inTransaction || storeWide is { InTransaction: true });
                if (verdict != BelowFloorVerdict.Allowed)
                {
                    below = null;
                    clampReason = verdict == BelowFloorVerdict.LogNotYetCovering ? WideStartBound.RawFloorLogNotYetCovering : WideStartBound.RawFloorSlowCadence;
                }
            }

            var belowFloorStart = below?.Start;
            var readStart = belowFloorStart ?? clampedStart;
            var startBound = below?.Bound
                ?? (clampReason ?? (rawFloor is DateTime rf && rf > windowStart ? WideStartBound.RawFloor : WideStartBound.Window));

            logger?.LogDebug(
                "Query Store wide-table source for server {ServerId}: {Source} (coverage since {FilledSince:o}; applied through {AppliedThrough:o}; raw floor {RawFloor:o}; window {WindowStart:o}-{WindowEnd:o}; literal end {LiteralEnd:o}; table floor {TableFloor:o}; read start {ReadStart:o}; below-floor start {BelowFloorStart:o})",
                serverId, useTable ? "interval table" : "raw", filledSince, appliedThrough, rawFloor, windowStart, windowEnd, literalWindowEnd, tableFloor, readStart, belowFloorStart);
            var splitAtEnd = useTable && splitAtLiteralEnd && literalWindowEnd is DateTime splitEnd && splitEnd < appliedThrough;
            return new WideReadPlan(useTable, clampedStart, readStart, belowFloorStart, useTable ? startBound : WideStartBound.Window, SplitAtEnd: splitAtEnd, AppliedThrough: useTable ? appliedThrough : null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(ex, "Query Store wide-table source decision failed for server {ServerId}; reading raw", serverId);
            var fault = $"{ex.GetType().Name}: {ex.Message}" + (ex is PostgresException pg ? $" (SqlState {pg.SqlState})" : "");
            return new WideReadPlan(false, windowStart, windowStart, null, DecisionFailed: true, DecisionFault: fault, DecisionError: ex);
        }
    }

    /// <summary>#7746: <see cref="PlainTableFloorAllServersSql"/>, through <paramref name="storeWide"/> when the caller passed one
    /// (<see cref="StoreWideInputsCache.ReadTableFloorAllServersAsync"/>), so a fleet check tries it once for every young server
    /// (<see cref="IsYoungFloor"/>) whose own floor refused clause 3 or would raise the read's start. A caller without a cache runs the statement as it runs the server's
    /// own floor read.</summary>
    private static async Task<DateTime?> ReadTableFloorAllServersAsync(
        NpgsqlConnection connection, StoreWideInputsCache? storeWide, int commandTimeoutSeconds, ILogger? logger, CancellationToken cancellationToken)
    {
        if (storeWide is not null)
        {
            return await storeWide.ReadTableFloorAllServersAsync(connection, commandTimeoutSeconds, logger, cancellationToken);
        }

        await using var command = new NpgsqlCommand(StoreWideInputsCache.TableFloorAllServersSqlForTests.Value ?? PlainTableFloorAllServersSql, connection) { CommandTimeout = commandTimeoutSeconds };
        return await command.ExecuteScalarAsync(cancellationToken) as DateTime?;
    }

    private readonly ConcurrentDictionary<int, byte> _coverageEnsured = new();
    private readonly ConcurrentDictionary<int, DateTime> _gapCheckedAt = new();
    private readonly ILogger? _logger;
    private readonly Func<DateTime> _utcNow;

    /// <param name="logger">Where an apply fault's Error line goes.</param>
    /// <param name="utcNow">The service clock; injectable so a test can step it.</param>
    public QueryStoreIntervalWide(ILogger? logger = null, Func<DateTime>? utcNow = null)
    {
        _logger = logger;
        _utcNow = utcNow ?? (() => DateTime.UtcNow);
    }

    /// <summary>What one batch's apply did.</summary>
    public enum ApplyResult
    {
        /// <summary>The batch (and any replays) applied.</summary>
        Applied,

        /// <summary>The apply failed or was skipped; the batch is recorded as pending and raw commits.</summary>
        RecordedAsPending,
    }

    private DateTime Clock() => DateTime.SpecifyKind(_utcNow(), DateTimeKind.Unspecified);

    /// <summary>
    /// The two pre-transaction steps for a server: autocommit statements on the batch's connection before its COPY. Returns false on
    /// a fault, and the caller still COPYs and passes <c>skipApply: true</c> to <see cref="ApplyBatchAsync"/>.
    /// </summary>
    public async Task<bool> PrepareServerAsync(
        NpgsqlConnection connection,
        int serverId,
        int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        try
        {
            if (!_coverageEnsured.ContainsKey(serverId))
            {
                var clock = Clock();
                await using var ensure = new NpgsqlCommand(EnsureCoverageSql, connection) { CommandTimeout = commandTimeoutSeconds };
                ensure.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
                ensure.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = clock });
                ensure.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = clock.AddDays(-1) });
                await ensure.ExecuteNonQueryAsync(cancellationToken);

                _coverageEnsured[serverId] = 0;
            }

            var now = _utcNow();
            if (!_gapCheckedAt.TryGetValue(serverId, out var checkedAt) || now - checkedAt >= GapCheckInterval)
            {
                await CheckGapAsync(connection, serverId, commandTimeoutSeconds, cancellationToken);

                _gapCheckedAt[serverId] = now;
            }

            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogError(ex,
                "Query Store wide interval table (#3953): preparing server {ServerId} failed; its batches are recorded for replay",
                serverId);
            return false;
        }
    }

    /// <summary>
    /// Raw rows for the server that no apply of THIS table accounted for: an old writer that only knew V143's
    /// upsert, a rollback and re-upgrade, or a second, older process. The claim restarts above the newest such row.
    /// </summary>
    internal async Task CheckGapAsync(
        NpgsqlConnection connection,
        int serverId,
        int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        object? appliedThrough;
        await using (var read = new NpgsqlCommand(AppliedThroughSql, connection) { CommandTimeout = commandTimeoutSeconds })
        {
            read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            appliedThrough = await read.ExecuteScalarAsync(cancellationToken);
        }

        if (appliedThrough is not DateTime bound)
        {
            return;
        }

        object? newestUnaccounted;
        await using (var gap = new NpgsqlCommand(GapCheckSql, connection) { CommandTimeout = commandTimeoutSeconds })
        {
            gap.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            gap.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = bound });
            newestUnaccounted = await gap.ExecuteScalarAsync(cancellationToken);
        }

        if (newestUnaccounted is DateTime newest)
        {
            _logger?.LogWarning(
                "Query Store wide interval table (#3953): server {ServerId} has raw Query Store rows through {Newest:o} that no apply of this table wrote (an old writer that only knew V143, a build without this writer, or a second service process); its coverage restarts",
                serverId, newest);
            await ResetCoverageAsync(connection, null, serverId, newest, commandTimeoutSeconds, cancellationToken);
        }
    }

    private async Task ResetCoverageAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        int serverId,
        DateTime lacking,
        int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        await using var reset = new NpgsqlCommand(ResetCoverageSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
        reset.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        reset.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Clock() });
        reset.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = lacking });
        await reset.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// Applies one raw batch inside its COPY's transaction, behind <see cref="SavepointName"/>. A fault rolls back to it only (the
    /// Latest table's rows stay) and records the batch as pending, so raw still commits. Throws only if recording the pending row
    /// fails, or on cancellation.
    /// </summary>
    public async Task<ApplyResult> ApplyBatchAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        int serverId,
        DateTime collectionTime,
        IReadOnlyList<string> databaseNames,
        bool skipApply,
        int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(databaseNames);

        if (databaseNames.Count == 0)
        {
            return ApplyResult.Applied;
        }

        var names = new string[databaseNames.Count];
        for (var i = 0; i < names.Length; i++)
        {
            names[i] = databaseNames[i];
        }

        Exception? fault = null;
        if (!skipApply)
        {
            await transaction.SaveAsync(SavepointName, cancellationToken);
            try
            {
                await ExecuteAsync(connection, transaction,
                    "SET LOCAL lock_timeout = '" + ApplyLockTimeoutSeconds.ToString(System.Globalization.CultureInfo.InvariantCulture) + "s';",
                    commandTimeoutSeconds, cancellationToken);

                await StampAsync(connection, transaction, serverId, collectionTime, commandTimeoutSeconds, cancellationToken);
                await ReplayPendingAsync(connection, transaction, serverId, commandTimeoutSeconds, cancellationToken);
                await UpsertAsync(connection, transaction, serverId, collectionTime, names, isReplay: false, commandTimeoutSeconds, cancellationToken);

                await transaction.ReleaseAsync(SavepointName, cancellationToken);
                return ApplyResult.Applied;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                fault = ex;
                await transaction.RollbackAsync(SavepointName, cancellationToken);
            }
        }

        /* #12637: a skipped apply means the gap check did not run, so applied_through stays where the next check must start. */
        await RecordPendingAsync(connection, transaction, serverId, collectionTime, names, fault, advance: !skipApply, commandTimeoutSeconds, cancellationToken);

        _logger?.LogError(fault,
            "Query Store wide interval table (#3953): the batch for server {ServerId} at {CollectionTime:o} ({Databases}) stored its raw rows but missed this table; it is queued for replay",
            serverId, collectionTime, string.Join(", ", names));

        return ApplyResult.RecordedAsPending;
    }

    private static async Task ExecuteAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        string sql,
        int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private async Task StampAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        int serverId,
        DateTime collectionTime,
        int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        await using var stamp = new NpgsqlCommand(StampSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
        stamp.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        stamp.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = collectionTime });
        stamp.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Clock() });
        await stamp.ExecuteNonQueryAsync(cancellationToken);
    }

    private async Task ReplayPendingAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        int serverId,
        int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        var pending = new List<(DateTime CollectionTime, string DatabaseName)>();
        await using (var read = new NpgsqlCommand(PendingForServerSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds })
        {
            read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = MaxReplaysPerApply });
            await using var reader = await read.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                pending.Add((reader.GetDateTime(0), reader.GetString(1)));
            }
        }

        foreach (var (pendingTime, databaseName) in pending)
        {
            await UpsertAsync(connection, transaction, serverId, pendingTime, new[] { databaseName }, isReplay: true, commandTimeoutSeconds, cancellationToken);

            await using var delete = new NpgsqlCommand(DeletePendingSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
            delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = pendingTime });
            delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = databaseName });
            await delete.ExecuteNonQueryAsync(cancellationToken);
        }
    }

    private async Task UpsertAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        int serverId,
        DateTime collectionTime,
        string[] databaseNames,
        bool isReplay,
        int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        long rawRows;
        long nullFirstExecutionRows;
        DateOnly[] appliedDays;
        await using (var upsert = new NpgsqlCommand(UpsertSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds })
        {
            upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = collectionTime });
            upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = databaseNames });
            await using var reader = await upsert.ExecuteReaderAsync(cancellationToken);
            await reader.ReadAsync(cancellationToken);
            rawRows = reader.GetInt64(1);
            nullFirstExecutionRows = reader.GetInt64(2);
            appliedDays = reader.IsDBNull(3) ? [] : reader.GetFieldValue<DateOnly[]>(3);
        }

        /* #9111: a row written into a day the closed-day rollups may already hold marks that day for a rebuild, in this batch's own
           transaction. Today and yesterday are never built, so an ordinary batch stops at the day test and sends nothing. */
        var nowUtc = DateTime.UtcNow;
        var lateDays = QueryStoreClosedDayRollup.LateDays(appliedDays, nowUtc);
        if (lateDays.Length > 0 && await ClosedDayBuiltExistsAsync(connection, transaction, commandTimeoutSeconds, cancellationToken))
        {
            await QueryStoreClosedDayRollup.MarkLateDaysAsync(connection, transaction, serverId, lateDays, nowUtc, commandTimeoutSeconds, cancellationToken);
        }

        /* A replayed batch raw no longer holds was purged before it could apply: this table lacks it for good, so
           the claim restarts above it. */
        if (isReplay && rawRows == 0)
        {
            _logger?.LogWarning(
                "Query Store wide interval table (#3953): the pending batch for server {ServerId} at {CollectionTime:o} was purged from raw before it could replay; the server's coverage restarts above it",
                serverId, collectionTime);
            await ResetCoverageAsync(connection, transaction, serverId, collectionTime, commandTimeoutSeconds, cancellationToken);
            return;
        }

        /* The NULL seam fails closed, same as V143's (M2, ruled): this table cannot hold a row with no
           first_execution_time, of any outcome, and raw's own read keeps it, so the claim restarts above it rather
           than silently under-reading. */
        if (nullFirstExecutionRows > 0)
        {
            _logger?.LogWarning(
                "Query Store wide interval table (#3953): the batch for server {ServerId} at {CollectionTime:o} carried {Rows} row(s) with no first_execution_time, which this table cannot hold; the server's coverage restarts above it",
                serverId, collectionTime, nullFirstExecutionRows);
            await ResetCoverageAsync(connection, transaction, serverId, collectionTime, commandTimeoutSeconds, cancellationToken);
        }
    }

    /// <summary>Whether the store has the closed-day rollups' built table (V283). A yes is kept for the life of this writer; a store below
    /// that version has no rollup to mark.</summary>
    private async Task<bool> ClosedDayBuiltExistsAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        if (_closedDayBuiltExists)
        {
            return true;
        }

        await using var probe = new NpgsqlCommand(
            "SELECT to_regclass('collect.query_store_closed_day_built') IS NOT NULL", connection, transaction) { CommandTimeout = commandTimeoutSeconds };
        _closedDayBuiltExists = (bool)(await probe.ExecuteScalarAsync(cancellationToken))!;
        return _closedDayBuiltExists;
    }

    private bool _closedDayBuiltExists;

    private async Task RecordPendingAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        int serverId,
        DateTime collectionTime,
        string[] databaseNames,
        Exception? fault,
        bool advance,
        int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        if (advance)
        {
            await using var move = new NpgsqlCommand(AdvanceAppliedThroughSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
            move.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            move.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = collectionTime });
            await move.ExecuteNonQueryAsync(cancellationToken);
        }

        var failure = fault is null
            ? "not applied: preparing the server failed"
            : fault is PostgresException pg ? pg.SqlState + ": " + pg.MessageText : fault.GetType().Name + ": " + fault.Message;

        await using var record = new NpgsqlCommand(RecordPendingSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
        record.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        record.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = collectionTime });
        record.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Clock() });
        record.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = failure.Length > 2000 ? failure[..2000] : failure });
        record.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = databaseNames });
        await record.ExecuteNonQueryAsync(cancellationToken);
    }
}
