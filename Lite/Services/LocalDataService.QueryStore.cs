/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Ui;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// Gets the Query Store strip's buckets for a server, aggregated across all databases, at the width <see cref="SlicerBuckets"/>
    /// picks for the window: a minute over a short window, an hour over a day. Each bar is keyed on the interval's start.
    /// </summary>
    public async Task<List<TimeSliceBucket>> GetQueryStoreSlicerDataAsync(
        int serverId, int hoursBack, DateTime? fromDate = null, DateTime? toDate = null, IReadOnlyList<string>? databaseNames = null, CancellationToken ct = default)
    {
        /* #11757: a pass a newer request superseded stops its strip read. The token reaches the read lock wait, the connection open and the
           statement, and a token that fires mid-statement interrupts it (DuckDBCommand.Cancel); a token already fired starts nothing. */
        ct.ThrowIfCancellationRequested();
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc: null);
        var bucketMinutes = SlicerBuckets.MinutesFor(startTime, endTime);

        /* #10959: the slicer places a bar by the interval's start, as the top read does, so a server whose clock runs ahead of ours has rows below
           the one-day collection floor. The floor moves down by the skew the probe measures, and is a parameter after the database list. */
        var collectionFloor = await QueryStoreCollectionFloorAsync(serverId, startTime, ct);

        /* #7256: a window that starts after the newest archived row reads the hot table alone.
           #11695: otherwise the read opens the archive files that can hold a row at or after the collection floor, not every file. */
        return await ReadWindowOverArchiveFilesAsync("query_store_stats", "collection_time", collectionFloor, ReadAsync, ct);

        async Task<List<TimeSliceBucket>> ReadAsync(string relation)
        {
        using var connection = await OpenConnectionAsync(timer: null, ct);
        using var command = connection.CreateCommand();
        var dbClause = BuildDbInClause(databaseNames, "database_name", 5, out var dbValues);
        var floorIndex = 5 + dbValues.Count;
        /* $4 is the bucket width in minutes, on the grid every width of SlicerBuckets divides. */
        var bucket = $"time_bucket(to_minutes(CAST($4 AS INTEGER)), COALESCE(interval_start_time_utc, collection_time), {TrendBuckets.OriginSql})";

        command.CommandText = @"
WITH latest AS
(
    -- LOAD-BEARING (correctness, not just perf) -- #1841. query_store_stats rows are CUMULATIVE
    -- per-Query-Store-interval snapshots. The QueryStoreCollector is incremental and re-fetches the
    -- OPEN interval every cycle as its last_execution_time advances, so the SAME interval is stored
    -- repeatedly with a growing execution_count. Summing the raw rows counts one interval's work once per
    -- collection: a live store showed 496 collections of a single interval inside ONE hour bucket. Keep
    -- only the LATEST snapshot per interval, then aggregate.
    --
    -- #11695: the newest snapshot per interval is one hash aggregate on the narrow columns, as the grid's is
    -- (#9195), and the aggregate below reads the winning rows by a join on (collection_id, collection_time).
    -- A window over the rows of the interval sorts every row of the window, and a Past week read has the most
    -- of them. arg_max picks the greatest (collection_time, execution_count), the row a descending sort on
    -- collection_time then execution_count puts first. execution_count is nullable and DuckDB orders a NULL
    -- struct field above every value, so COALESCE(execution_count, -1) sorts a NULL count lowest (a count is
    -- never below 0). collection_time cannot be NULL here, the bounds below drop those rows.
    --
    -- runtime_stats_interval_id is the REAL interval identity (tier 2); first_execution_time stays beside
    -- it as the tier-1 PROXY. Both are in the key rather than a COALESCE of the two: the id is NULL on
    -- every row collected before tier 2 and non-NULL on every row after, so the two generations can never
    -- collide, and on a legacy-only window the id is a constant and the key degrades to exactly tier 1's.
    -- Where the id IS present it also fixes what the proxy could not -- a row whose first_execution_time is
    -- NULL had no identity at all under tier 1 and collapsed with every other such interval of the same
    -- plan, which UNDER-counts. The id is per-DATABASE (each database has its own Query Store and its own
    -- interval sequence), which is why database_name must stay in the key.
    --
    -- The execution_count tie-break is the #1907 residual, and it is NOT decoration. collection_time alone
    -- is not a total order on rows collected before that fix: Query Store hands back the flushed and the
    -- still-in-memory slice of ONE interval as two ADDITIVE rows, the collector stored both, and they then
    -- shared every key column above AND collection_time. The greater count deterministically picks the
    -- FLUSHED slice, the one holding the bulk of the interval's work, instead of flapping. The collector
    -- now combines the slices before storing, so rows collected after #1907 cannot tie at all. Closest-
    -- available, not correct -- the correct value is the SUM of the slices, which no read-side rule can
    -- express (#1912). Lite.Tests/QueryStoreSliceTieBreakSourceTests pins the ROW_NUMBER dedup sites of the
    -- files that hold them, and Darling.Tests/QueryStoreSliceTieBreakSourceTests pins Darling's.
    SELECT
        arg_max(collection_id, (collection_time, COALESCE(execution_count, -1))) AS latest_id,
        MAX(collection_time) AS latest_time
    FROM v_query_store_stats
    WHERE server_id = $1
    -- The window is filtered on the SAME expression the bars are keyed on (#1892). It used to filter on
    -- collection_time while bucketing on the interval start, and once those stopped being the same instant
    -- (#1841 tier 2) the two disagreed at both edges: an interval that started before the window but closed
    -- inside it drew an extra bar to the LEFT of the requested range, and the window's own last interval --
    -- whose closing fetch lands after the range ends -- was dropped entirely, which is the collection lag
    -- #1841 set out to remove showing up one layer down.
    AND   COALESCE(interval_start_time_utc, collection_time) >= $2
    AND   COALESCE(interval_start_time_utc, collection_time) < $3
    -- Pruning bounds, NOT filters: neither can exclude a row the predicate above keeps in any realistic
    -- store. They earn their place because v_query_store_stats unions the live table with the parquet
    -- archive, and bounds on collection_time are what let the reader skip archive row groups instead of
    -- scanning the whole glob -- without them an old fixed date range reads every file from the window
    -- through the present.
    --
    -- The FLOOR is free: an interval is always collected after it starts, so
    -- interval_start_time_utc <= collection_time, and therefore COALESCE(...) >= $2 already implies
    -- collection_time >= $2. The extra day is slack against clock skew between the monitored server's
    -- interval clock and ours.
    --
    -- The CEILING is a month rather than tight. A row's collection_time exceeds its interval start by the
    -- interval's own length -- at most 1 day, since Query Store's INTERVAL_LENGTH_MINUTES accepts only
    -- 1/5/10/15/30/60/1440 -- plus how far behind the collector was. QueryStoreCollectionCeiling bounds that
    -- for the rows this collector writes, but the parquet archive keeps months of rows, and rows earlier
    -- collector versions wrote can trail by longer (a wider backlog window, an uncapped replica look-back).
    -- So 30 days is 1 day of engine maximum and 29 of collector-outage allowance. A month-long outage that
    -- then back-collected an interval straddling an old window's edge could still omit that one bar; the
    -- data stays in the store, and the alternative (no ceiling) makes every historical window scan to the
    -- present.
    AND   collection_time >= $" + floorIndex + @"
    AND   collection_time <= $3 + INTERVAL '30 days'" + dbClause + @"
    GROUP BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
),
deduped AS
(
    SELECT
        collection_time,
        interval_start_time_utc,
        database_name,
        query_id,
        execution_count,
        avg_cpu_time_us,
        avg_duration_us,
        avg_logical_io_reads,
        avg_logical_io_writes,
        avg_physical_io_reads
    FROM v_query_store_stats
    INNER JOIN latest ON latest.latest_id = collection_id AND latest.latest_time = collection_time
    WHERE server_id = $1
    -- The same window as the aggregate above; the join on (id, time) already picks the winning snapshots, so this only has to keep them.
    AND   COALESCE(interval_start_time_utc, collection_time) >= $2
    AND   COALESCE(interval_start_time_utc, collection_time) < $3
    AND   collection_time >= $" + floorIndex + @"
    AND   collection_time <= $3 + INTERVAL '30 days'" + dbClause + @"
)
SELECT
    -- The bar sits in the hour the work RAN, not the hour it was last COLLECTED (#1841 tier 2). Query
    -- Store's default interval is 60 minutes and the closing fetch lands in the cycle AFTER the interval
    -- ends, so a collection_time bucket was reliably one bar late. interval_start_time_utc is the
    -- interval's own start boundary, converted to UTC at collection (the same clock as collection_time),
    -- so this is a placement fix and not a timezone trade. Legacy rows have no interval start and keep
    -- collection_time placement, so a window spanning the upgrade renders correctly on both sides and the
    -- lag simply disappears as the pre-upgrade rows age out.
    " + bucket + @" AS bucket,
    -- query_id starts at 1 in each database, so a query is (database_name, query_id) (#12644).
    COUNT(DISTINCT (database_name, query_id)) FILTER (WHERE query_id IS NOT NULL) AS query_count,
    COALESCE(SUM(CAST(avg_cpu_time_us AS DOUBLE PRECISION) * execution_count), 0) / 1000.0 AS total_cpu_ms,
    COALESCE(SUM(CAST(avg_duration_us AS DOUBLE PRECISION) * execution_count), 0) / 1000.0 AS total_duration_ms,
    COALESCE(SUM(CAST(avg_logical_io_reads AS DOUBLE PRECISION) * execution_count), 0) AS total_reads,
    COALESCE(SUM(CAST(avg_logical_io_writes AS DOUBLE PRECISION) * execution_count), 0) AS total_writes,
    COALESCE(SUM(CAST(avg_physical_io_reads AS DOUBLE PRECISION) * execution_count), 0) AS total_physical_reads
FROM deduped
GROUP BY " + bucket + @"
ORDER BY bucket";

        command.CommandText = SwapArchiveView(command.CommandText, "query_store_stats", relation);
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = bucketMinutes });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        command.Parameters.Add(new DuckDBParameter { Value = collectionFloor });

        var items = new List<TimeSliceBucket>();
        using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            items.Add(new TimeSliceBucket
            {
                BucketTime = reader.GetDateTime(0),
                SessionCount = reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1)),
                TotalCpu = reader.IsDBNull(2) ? 0 : ToDouble(reader.GetValue(2)),
                TotalElapsed = reader.IsDBNull(3) ? 0 : ToDouble(reader.GetValue(3)),
                /* Ordinal 4 (total_reads) is the LOGICAL-reads aggregate — TotalReads and TotalLogicalReads
                   are deliberate aliases of it, same as the query-stats slicer. Physical reads ride
                   separately at ordinal 6; this reader shipped without that mapping, so the physical
                   column was computed and then dropped on the floor (#3530). */
                TotalReads = reader.IsDBNull(4) ? 0 : ToDouble(reader.GetValue(4)),
                TotalWrites = reader.IsDBNull(5) ? 0 : ToDouble(reader.GetValue(5)),
                TotalLogicalReads = reader.IsDBNull(4) ? 0 : ToDouble(reader.GetValue(4)),
                TotalPhysicalReads = reader.IsDBNull(6) ? 0 : ToDouble(reader.GetValue(6)),
                Value = reader.IsDBNull(2) ? 0 : ToDouble(reader.GetValue(2)),
            });
        }
        return items;
    }
        }

    /// <summary>#13415: Query Store has physical I/O reads, log bytes and tempdb space from SQL Server 2017, and the store holds 0 for them on a
    /// 2016 server, so the grid and history reads give null there. An unknown version keeps the stored figures.</summary>
    private async Task<bool> IsSql2016Async(int serverId) => await GetSqlMajorVersionAsync(serverId) == 13;

    public async Task<List<QueryStoreRow>> GetQueryStoreTopQueriesAsync(int serverId, int hoursBack = 24, int top = 50, DateTime? fromDate = null, DateTime? toDate = null, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null, string? executionType = null, string? moduleName = null, QueryTagReadScope? tags = null, bool untilExhausted = false, Action<TimeSpan>? onClockAhead = null, CancellationToken ct = default)
    {
        /* #11757: the grid read of a pass a newer request superseded stops. The token reaches the read lock wait, the connection open and each
           statement, and a token that fires mid-statement interrupts it (DuckDBCommand.Cancel), so the read throws OperationCanceledException.
           A token already fired reads nothing. */
        ct.ThrowIfCancellationRequested();
        using var _q = TimeQuery("GetQueryStoreTopQueriesAsync", "v_query_store_stats top N");
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        /* #7256: a window that starts after the newest archived row ranks on the hot table alone, and each candidate's latest row and text
           come from it too. Only a candidate with no text in the hot table opens the archive (see the end of the round). */
        /* #7776: the floor is a day below the window, as the slicer's is: the window is placed by interval start, and a row's collection can trail it. */
        /* #10959: a server whose clock runs more than the floor's day ahead has rows whose interval starts inside the window and whose collection
           time sits below the one-day floor. The probe measures how far ahead its clock runs, and the floor moves down by that skew, so the read
           keeps a lower collection-time bound (DuckDB skips every Parquet row group collected before it) and a server whose skew stays steady keeps
           its rows. One floor serves the archive check, both statements (as a parameter, so the statement's text is the same for every server) and
           the latest-row lookup. onClockAhead hands the caller how far ahead the clock runs. */
        var clockAhead = await ReadQueryStoreClockAheadAsync(serverId, ct);
        if (clockAhead is { } ahead) onClockAhead?.Invoke(ahead);
        var collectionFloorTime = startTime.AddDays(-1) - (clockAhead ?? TimeSpan.Zero);
        /* #11695: a window that reaches into the archive reads the hot table and the archive files that can hold a row at or after the floor. */
        var pageRows = await ReadWindowOverArchiveFilesAsync("query_store_stats", "collection_time", collectionFloorTime, ReadAsync, ct);
        if (pageRows.Count > 0 && await IsSql2016Async(serverId))
        {
            foreach (var row in pageRows)
            {
                row.AvgNumPhysicalIoReads = row.MinNumPhysicalIoReads = row.MaxNumPhysicalIoReads = null;
                row.AvgLogBytesUsed = row.MinLogBytesUsed = row.MaxLogBytesUsed = null;
                row.AvgTempdbSpaceUsed = row.MinTempdbSpaceUsed = row.MaxTempdbSpaceUsed = null;
            }
        }

        return pageRows;

        async Task<List<QueryStoreRow>> ReadAsync(string relation)
        {
        /* #9195: a window that reaches into the archive reads the view or the cut files, and the newest-row and text lookups below would scan the archive's files
           for the page's keys. The archive's newest time is read here, before the connection (a span miss takes the read lock itself). The
           hot source is the one relation that reaches no file. */
        var archiveNewest = relation != PerformanceMonitorLite.Database.LiteTextDimensions.HotSource("query_store_stats")
            ? (await GetArchiveSpanAsync("query_store_stats", "collection_time", ct))?.Newest
            : null;
        using var connection = await OpenConnectionAsync(timer: null, ct);

        /* #5381: $4 used to be the page limit; the limit is applied after the text lookup now, so the filter parameters start at $4. */
        var dbClause = BuildDbInClause(databaseNames, "database_name", 4, out var dbValues);
        /* #5992: the query tag filter, in the population before the ranking and the cap. */
        var tagValues = new List<object>();
        var executionTypeParameterIndex = 4 + dbValues.Count;
        var executionTypeClause = string.IsNullOrWhiteSpace(executionType)
            ? ""
            : $" AND execution_type_desc = ${executionTypeParameterIndex}";
        /* After the outcome's slot when there is one: DuckDB binds $N by position, in the order added below. */
        var moduleParameterIndex = executionTypeParameterIndex + (string.IsNullOrWhiteSpace(executionType) ? 0 : 1);
        var moduleClause = string.IsNullOrWhiteSpace(moduleName)
            ? ""
            : $" AND module_name = ${moduleParameterIndex}";
        if (tags is not null) { dbClause += QueryTagReadScope.HashToken("query_hash"); tagValues.AddRange(tags.ParameterValues); }

        /* #5313: one round at a candidate limit; TopFill asks again with a larger one while WAITFOR shells left the page short. */
        /* #7776: the floor below the window; #10959: moved down by the server's measured clock skew. It is the last parameter, after the tag values. */
        var collectionFloorIndex = moduleParameterIndex + (string.IsNullOrWhiteSpace(moduleName) ? 0 : 1) + tagValues.Count;
        var collectionFloor = $"    AND   collection_time >= ${collectionFloorIndex}";
        async Task<(List<QueryStoreRow> Rows, int CandidateCount)> RunRoundAsync(int candidates)
        {
        using var command = connection.CreateCommand();
        command.CommandText = @"
WITH latest AS (
    /* LOAD-BEARING (correctness, not just perf) — #1841. query_store_stats rows are CUMULATIVE
       per-Query-Store-interval snapshots, and the collector re-fetches the OPEN interval every cycle
       as its last_execution_time advances, so the SAME interval is stored repeatedly with a growing
       execution_count. SUM(execution_count) over the raw rows reports 10 + 25 + 40 for an interval that
       reached 40, and the execution-weighted averages would count a re-collected interval again at its own
       execution count. Keep the LATEST snapshot per interval. The aggregate below projects nearly every
       payload column, so they are listed in `deduped`; #5381: query_text and query_plan_text are NOT among them.
       The text is read after the ranking, for the page's rows only (below).

       runtime_stats_interval_id is the REAL interval identity (tier 2), with first_execution_time kept
       beside it as the tier-1 proxy for rows collected before it existed — see the slicer above for why
       both are in the key rather than a COALESCE of the two.

       replica_role and execution_type_desc are in the partition because the aggregate below is grouped
       (or MAXed) on them: the dedup key must be at least as fine as the read's own row identity, or
       dedup would silently drop a row the grid is supposed to show rather than de-duplicate one.

       #5381: the window runs over the NARROW columns only (the row's id and time), and the payload comes back by a
       join on those two for the winning rows. Running the window over the payload sorted every column of every row
       in the window, which is the part of this read that grows with the window, and DuckDB keeps a copy of it per
       thread. The join's build side is one narrow row per interval. */
    /* #9195: the newest snapshot per interval by a hash aggregate on the narrow columns, not ROW_NUMBER() over them: the window sorts
       every row of the window (about 4x the aggregate's time on 480,000 rows) and a server-wide read has the most rows. arg_max picks
       the greatest (collection_time, execution_count), the row the window's ORDER BY collection_time DESC, execution_count DESC put first,
       and the NULL-safe grouping is the window partition's. execution_count is nullable and DuckDB orders a NULL struct field above every
       value, so COALESCE(execution_count, -1) sorts a NULL count lowest (a count is never below 0), which keeps the window's NULLS LAST
       order on an execution_count tie (#9195). collection_time cannot be NULL here, the bounds below drop those rows. */
    SELECT
        arg_max(collection_id, (collection_time, COALESCE(execution_count, -1))) AS latest_id,
        MAX(collection_time) AS latest_time
    FROM v_query_store_stats
    WHERE server_id = $1
    /* #7776: the window is the interval's own start, the expression the slicer's bars are keyed on (#1892), so a slice's rows are
       the intervals its bars draw: collection_time trails the interval's start by up to its length, which showed an interval
       collected inside the slice but started before it (no bar) and dropped the slice's last interval, collected after its end.
       Legacy rows have no interval start and keep collection_time. The collection_time bounds are the slicer read's pruning
       bounds (see GetQueryStoreSlicerDataAsync for the reasoning), not filters. */
    AND   COALESCE(interval_start_time_utc, collection_time) >= $2
    AND   COALESCE(interval_start_time_utc, collection_time) < $3
" + collectionFloor + @"
    AND   collection_time <= $3 + INTERVAL '30 days'" + dbClause + executionTypeClause + @"

    GROUP BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
),
deduped AS (
    SELECT
        database_name, query_id, plan_id, query_hash, replica_role, module_name, execution_type_desc,
        runtime_stats_interval_id, first_execution_time, last_execution_time, collection_time,
        execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, avg_logical_io_writes,
        avg_physical_io_reads, avg_rowcount, min_dop, max_dop, query_plan_hash, is_forced_plan,
        plan_forcing_type, avg_clr_time_us, avg_tempdb_space_used, avg_log_bytes_used, plan_type,
        force_failure_count, last_force_failure_reason, compatibility_level, min_duration_us,
        max_duration_us, min_cpu_time_us, max_cpu_time_us, min_logical_io_reads, max_logical_io_reads,
        min_logical_io_writes, max_logical_io_writes, min_physical_io_reads, max_physical_io_reads,
        min_clr_time_us, max_clr_time_us, min_rowcount, max_rowcount, min_log_bytes_used,
        max_log_bytes_used, min_tempdb_space_used, max_tempdb_space_used, avg_query_max_used_memory,
        min_query_max_used_memory, max_query_max_used_memory, avg_num_physical_io_reads,
        min_num_physical_io_reads, max_num_physical_io_reads
    FROM v_query_store_stats
    INNER JOIN latest ON latest.latest_id = collection_id AND latest.latest_time = collection_time
    WHERE server_id = $1
    /* #7776: the same window as the ranking above; the join on (id, time) already picks the winning snapshots, so this only has to keep them. */
    AND   COALESCE(interval_start_time_utc, collection_time) >= $2
    AND   COALESCE(interval_start_time_utc, collection_time) < $3
" + collectionFloor + @"
    AND   collection_time <= $3 + INTERVAL '30 days'" + dbClause + executionTypeClause + @"
),
ranked AS (
    SELECT
        database_name,
        query_id,
        plan_id,
        query_hash,
        /* A GROUP BY key, not MAX(): with Query Store for secondary replicas (2022+) the primary holds
           ONE shared Query Store carrying every replica's rows, so grouping without it would average
           primary and secondary workload into a single blended row — the conflation this column exists
           to expose. Grouping splits them into one row per replica role instead. On a standalone/non-AG
           server every row shares one value (NULL, or 'Primary' on 2025), so the grouping is a no-op
           and the grid is unchanged. */
        replica_role,
        MAX(module_name) AS module_name,
        /* A GROUP BY key, like replica_role above: Query Store keeps Regular, Aborted and Exception executions
           of one plan in separate runtime-stats rows, and MAX() here showed Regular for any mixed group (it
           sorts last) while the averages blended a timeout's duration into the plan's normal cost. One row per
           outcome instead. The execution_type filter is applied in deduped, before the ROW_NUMBER: the column
           is in the partition, so filtering first cannot change which row wins. */
        execution_type_desc,
        SUM(execution_count) AS total_executions,
        SUM(CAST(avg_duration_us AS DOUBLE PRECISION) * execution_count) / NULLIF(SUM(execution_count), 0) / 1000.0 AS avg_duration_ms,
        SUM(CAST(avg_cpu_time_us AS DOUBLE PRECISION) * execution_count) / NULLIF(SUM(execution_count), 0) / 1000.0 AS avg_cpu_time_ms,
        SUM(CAST(avg_logical_io_reads AS DOUBLE PRECISION) * execution_count) / NULLIF(SUM(execution_count), 0) AS avg_logical_reads,
        SUM(CAST(avg_logical_io_writes AS DOUBLE PRECISION) * execution_count) / NULLIF(SUM(execution_count), 0) AS avg_logical_writes,
        SUM(CAST(avg_physical_io_reads AS DOUBLE PRECISION) * execution_count) / NULLIF(SUM(execution_count), 0) AS avg_physical_reads,
        SUM(CAST(avg_rowcount AS DOUBLE PRECISION) * execution_count) / NULLIF(SUM(execution_count), 0) AS avg_rowcount,
        MIN(min_dop) AS min_dop,
        MAX(max_dop) AS max_dop,
        MAX(last_execution_time) AS last_execution_time,
        MAX(query_plan_hash) AS query_plan_hash,
        MAX(CASE WHEN is_forced_plan THEN TRUE ELSE FALSE END) AS is_forced_plan,
        MAX(plan_forcing_type) AS plan_forcing_type,
        MIN(first_execution_time) AS first_execution_time,
        SUM(CAST(avg_clr_time_us AS DOUBLE PRECISION) * execution_count) / NULLIF(SUM(execution_count), 0) / 1000.0 AS avg_clr_time_ms,
        SUM(CAST(avg_tempdb_space_used AS DOUBLE PRECISION) * execution_count) / NULLIF(SUM(execution_count), 0) AS avg_tempdb_space_used,
        SUM(CAST(avg_log_bytes_used AS DOUBLE PRECISION) * execution_count) / NULLIF(SUM(execution_count), 0) AS avg_log_bytes_used,
        MAX(plan_type) AS plan_type,
        MAX(force_failure_count) AS force_failure_count,
        MAX(last_force_failure_reason) AS last_force_failure_reason,
        MAX(compatibility_level) AS compatibility_level,
        MIN(CAST(min_duration_us AS DOUBLE PRECISION)) / 1000.0 AS min_duration_ms,
        MAX(CAST(max_duration_us AS DOUBLE PRECISION)) / 1000.0 AS max_duration_ms,
        MIN(CAST(min_cpu_time_us AS DOUBLE PRECISION)) / 1000.0 AS min_cpu_time_ms,
        MAX(CAST(max_cpu_time_us AS DOUBLE PRECISION)) / 1000.0 AS max_cpu_time_ms,
        MIN(CAST(min_logical_io_reads AS DOUBLE PRECISION)) AS min_logical_reads,
        MAX(CAST(max_logical_io_reads AS DOUBLE PRECISION)) AS max_logical_reads,
        MIN(CAST(min_logical_io_writes AS DOUBLE PRECISION)) AS min_logical_writes,
        MAX(CAST(max_logical_io_writes AS DOUBLE PRECISION)) AS max_logical_writes,
        MIN(CAST(min_physical_io_reads AS DOUBLE PRECISION)) AS min_physical_reads,
        MAX(CAST(max_physical_io_reads AS DOUBLE PRECISION)) AS max_physical_reads,
        MIN(CAST(min_clr_time_us AS DOUBLE PRECISION)) / 1000.0 AS min_clr_time_ms,
        MAX(CAST(max_clr_time_us AS DOUBLE PRECISION)) / 1000.0 AS max_clr_time_ms,
        MIN(CAST(min_rowcount AS DOUBLE PRECISION)) AS min_rowcount,
        MAX(CAST(max_rowcount AS DOUBLE PRECISION)) AS max_rowcount,
        MIN(CAST(min_log_bytes_used AS DOUBLE PRECISION)) AS min_log_bytes_used,
        MAX(CAST(max_log_bytes_used AS DOUBLE PRECISION)) AS max_log_bytes_used,
        MIN(CAST(min_tempdb_space_used AS DOUBLE PRECISION)) AS min_tempdb_space_used,
        MAX(CAST(max_tempdb_space_used AS DOUBLE PRECISION)) AS max_tempdb_space_used,
        SUM(CAST(avg_query_max_used_memory AS DOUBLE PRECISION) * execution_count) / NULLIF(SUM(execution_count), 0) * 8.0 / 1024.0 AS avg_memory_mb,
        MIN(CAST(min_query_max_used_memory AS DOUBLE PRECISION)) * 8.0 / 1024.0 AS min_memory_mb,
        MAX(CAST(max_query_max_used_memory AS DOUBLE PRECISION)) * 8.0 / 1024.0 AS max_memory_mb,
        SUM(CAST(avg_num_physical_io_reads AS DOUBLE PRECISION) * execution_count) / NULLIF(SUM(execution_count), 0) AS avg_num_physical_io_reads,
        MIN(CAST(min_num_physical_io_reads AS DOUBLE PRECISION)) AS min_num_physical_io_reads,
        MAX(CAST(max_num_physical_io_reads AS DOUBLE PRECISION)) AS max_num_physical_io_reads
    FROM deduped
    WHERE 1 = 1" + moduleClause + @"
    GROUP BY database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role
    /* #5299 round 3 (O16): the ranking ends on the whole group key - see GetTopQueriesByCpuAsync. */
    ORDER BY SUM(CAST(avg_duration_us AS DOUBLE PRECISION) * execution_count) DESC, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role
    LIMIT " + candidates + @"
),
/* #5381: `ranked` is read ONCE, here. Referencing it a second time (for a candidate count, or to find each candidate's
   text row) makes DuckDB materialise it and hold a second copy of its window and aggregate state, which doubled this
   read's peak memory (753 MB against the old read's 726 MB over a 7 day window at 1 GB). The count is the number of
   rows this statement returns, and each candidate's latest text row is found by a second statement over the
   candidates' keys (ReadQueryStoreLatestRowsAsync), so nothing here looks at the whole archive. */
page AS (
SELECT
    r.database_name,
    r.query_id,
    r.plan_id,
    r.query_hash,
    CAST(NULL AS VARCHAR) AS query_text,
    r.module_name,
    r.total_executions,
    r.avg_duration_ms,
    r.avg_cpu_time_ms,
    r.avg_logical_reads,
    r.avg_logical_writes,
    r.avg_physical_reads,
    r.avg_rowcount,
    r.min_dop,
    r.max_dop,
    r.last_execution_time,
    r.query_plan_hash,
    r.is_forced_plan,
    r.plan_forcing_type,
    r.execution_type_desc,
    r.first_execution_time,
    r.avg_clr_time_ms,
    r.avg_tempdb_space_used,
    r.avg_log_bytes_used,
    r.plan_type,
    r.force_failure_count,
    r.last_force_failure_reason,
    r.compatibility_level,
    r.min_duration_ms,
    r.max_duration_ms,
    r.min_cpu_time_ms,
    r.max_cpu_time_ms,
    r.min_logical_reads,
    r.max_logical_reads,
    r.min_logical_writes,
    r.max_logical_writes,
    r.min_physical_reads,
    r.max_physical_reads,
    r.min_clr_time_ms,
    r.max_clr_time_ms,
    r.min_rowcount,
    r.max_rowcount,
    r.min_log_bytes_used,
    r.max_log_bytes_used,
    r.min_tempdb_space_used,
    r.max_tempdb_space_used,
    r.avg_memory_mb,
    r.min_memory_mb,
    r.max_memory_mb,
    r.avg_num_physical_io_reads,
    r.min_num_physical_io_reads,
    r.max_num_physical_io_reads,
    r.replica_role,
    ROW_NUMBER() OVER (ORDER BY r.total_executions * r.avg_duration_ms DESC, r.database_name, r.query_id, r.plan_id, r.query_hash, r.execution_type_desc, r.replica_role) AS page_ord
FROM ranked r
)
/* #5313: a round reports how many candidates its ranking produced, so TopFill knows whether more exist.
   #5381: that count is the number of rows returned here (the page is not trimmed in SQL any more), and the WAITFOR
   filter and the page limit need the text, so they run in code after the text read, over the candidates in page_ord
   order - the same rows in the same order the old statement's WHERE and LIMIT $4 kept. */
SELECT p.*
FROM page p
ORDER BY p.page_ord";

        if (tags is not null) command.CommandText = tags.Apply(command.CommandText, moduleParameterIndex + (string.IsNullOrWhiteSpace(moduleName) ? 0 : 1));
        command.CommandText = SwapArchiveView(command.CommandText, "query_store_stats", relation);
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        if (!string.IsNullOrWhiteSpace(executionType))
            command.Parameters.Add(new DuckDBParameter { Value = executionType });
        if (!string.IsNullOrWhiteSpace(moduleName))
            command.Parameters.Add(new DuckDBParameter { Value = moduleName });
        foreach (var tagValue in tagValues)
            command.Parameters.Add(new DuckDBParameter { Value = tagValue });
        command.Parameters.Add(new DuckDBParameter { Value = collectionFloorTime });

        var candidateRows = new List<QueryStoreRow>();
        /* One key per candidate row, same index. The hash is in it: a cleared Query Store gives a query_id to another statement (#14177). */
        var candidateKeys = new List<(string DatabaseName, long QueryId, string? QueryHash)>();
        using (var reader = await command.ExecuteProfiledReaderAsync("query-store-top-rank", ct))
        {
        while (await reader.ReadAsync(ct))
        {
            var candidate = new QueryStoreRow
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                QueryId = reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                PlanId = reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                QueryHash = reader.IsDBNull(3) ? "" : reader.GetString(3),
                QueryText = reader.IsDBNull(4) ? "" : reader.GetString(4),
                ModuleName = reader.IsDBNull(5) ? "" : reader.GetString(5),
                TotalExecutions = reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                AvgDurationMs = reader.IsDBNull(7) ? 0 : ToDouble(reader.GetValue(7)),
                AvgCpuTimeMs = reader.IsDBNull(8) ? 0 : ToDouble(reader.GetValue(8)),
                AvgLogicalReads = reader.IsDBNull(9) ? 0 : ToDouble(reader.GetValue(9)),
                AvgLogicalWrites = reader.IsDBNull(10) ? 0 : ToDouble(reader.GetValue(10)),
                AvgPhysicalReads = reader.IsDBNull(11) ? 0 : ToDouble(reader.GetValue(11)),
                AvgRowcount = reader.IsDBNull(12) ? 0 : ToDouble(reader.GetValue(12)),
                MinDop = reader.IsDBNull(13) ? 0 : Convert.ToInt64(reader.GetValue(13)),
                MaxDop = reader.IsDBNull(14) ? 0 : Convert.ToInt64(reader.GetValue(14)),
                LastExecutionTime = reader.IsDBNull(15) ? (DateTime?)null : reader.GetDateTime(15),
                QueryPlanHash = reader.IsDBNull(16) ? "" : reader.GetString(16),
                IsForcedPlan = !reader.IsDBNull(17) && reader.GetBoolean(17),
                PlanForcingType = reader.IsDBNull(18) ? "" : reader.GetString(18),
                ExecutionTypeDesc = reader.IsDBNull(19) ? "" : reader.GetString(19),
                FirstExecutionTime = reader.IsDBNull(20) ? (DateTime?)null : reader.GetDateTime(20),
                AvgClrTimeMs = reader.IsDBNull(21) ? 0 : ToDouble(reader.GetValue(21)),
                AvgTempdbSpaceUsed = reader.IsDBNull(22) ? null : ToDouble(reader.GetValue(22)),
                AvgLogBytesUsed = reader.IsDBNull(23) ? null : ToDouble(reader.GetValue(23)),
                PlanType = reader.IsDBNull(24) ? "" : reader.GetString(24),
                ForceFailureCount = reader.IsDBNull(25) ? 0 : Convert.ToInt64(reader.GetValue(25)),
                LastForceFailureReason = reader.IsDBNull(26) ? "" : reader.GetString(26),
                CompatibilityLevel = reader.IsDBNull(27) ? 0 : Convert.ToInt32(reader.GetValue(27)),
                MinDurationMs = reader.IsDBNull(28) ? 0 : ToDouble(reader.GetValue(28)),
                MaxDurationMs = reader.IsDBNull(29) ? 0 : ToDouble(reader.GetValue(29)),
                MinCpuTimeMs = reader.IsDBNull(30) ? 0 : ToDouble(reader.GetValue(30)),
                MaxCpuTimeMs = reader.IsDBNull(31) ? 0 : ToDouble(reader.GetValue(31)),
                MinLogicalReads = reader.IsDBNull(32) ? 0 : ToDouble(reader.GetValue(32)),
                MaxLogicalReads = reader.IsDBNull(33) ? 0 : ToDouble(reader.GetValue(33)),
                MinLogicalWrites = reader.IsDBNull(34) ? 0 : ToDouble(reader.GetValue(34)),
                MaxLogicalWrites = reader.IsDBNull(35) ? 0 : ToDouble(reader.GetValue(35)),
                MinPhysicalReads = reader.IsDBNull(36) ? 0 : ToDouble(reader.GetValue(36)),
                MaxPhysicalReads = reader.IsDBNull(37) ? 0 : ToDouble(reader.GetValue(37)),
                MinClrTimeMs = reader.IsDBNull(38) ? 0 : ToDouble(reader.GetValue(38)),
                MaxClrTimeMs = reader.IsDBNull(39) ? 0 : ToDouble(reader.GetValue(39)),
                MinRowcount = reader.IsDBNull(40) ? 0 : ToDouble(reader.GetValue(40)),
                MaxRowcount = reader.IsDBNull(41) ? 0 : ToDouble(reader.GetValue(41)),
                MinLogBytesUsed = reader.IsDBNull(42) ? null : ToDouble(reader.GetValue(42)),
                MaxLogBytesUsed = reader.IsDBNull(43) ? null : ToDouble(reader.GetValue(43)),
                MinTempdbSpaceUsed = reader.IsDBNull(44) ? null : ToDouble(reader.GetValue(44)),
                MaxTempdbSpaceUsed = reader.IsDBNull(45) ? null : ToDouble(reader.GetValue(45)),
                AvgMemoryMb = reader.IsDBNull(46) ? 0 : ToDouble(reader.GetValue(46)),
                MinMemoryMb = reader.IsDBNull(47) ? 0 : ToDouble(reader.GetValue(47)),
                MaxMemoryMb = reader.IsDBNull(48) ? 0 : ToDouble(reader.GetValue(48)),
                AvgNumPhysicalIoReads = reader.IsDBNull(49) ? null : ToDouble(reader.GetValue(49)),
                MinNumPhysicalIoReads = reader.IsDBNull(50) ? null : ToDouble(reader.GetValue(50)),
                MaxNumPhysicalIoReads = reader.IsDBNull(51) ? null : ToDouble(reader.GetValue(51)),
                ReplicaRole = reader.IsDBNull(52) ? null : reader.GetString(52)
            };
            candidateRows.Add(candidate);
            candidateKeys.Add((candidate.DatabaseName, candidate.QueryId, reader.IsDBNull(3) ? null : reader.GetString(3)));
        }
        }

        /* #5381: the row that holds each candidate's text (the latest row of its database, query_id and query_hash over ALL
           history), then the text of those rows, both by key and for the candidates only. */
        /* #7256: with the window read from the hot table alone, a candidate's newest row is in the hot table (it has a row in the window,
           and the archive holds nothing that new), so the latest row and its text are read there. */
        /* #9195: every candidate has a row collected at or after this floor (the ranking's own, #10959), so its newest row is too. */
        DateTime? latestFloor = collectionFloorTime;
        var latestRows = new Dictionary<(string DatabaseName, long QueryId, string? QueryHash), (long CollectionId, DateTime CollectionTime)>();
        var texts = new Dictionary<(long CollectionId, DateTime CollectionTime), string?>();
        var remainingKeys = candidateKeys;
        if (archiveNewest is DateTime newestArchived)
        {
            /* #9195: a hot row newer than everything archived is the newest row of its key in the view too, so the keys the hot table answers
               never open the archive's files, for the row or for its text. A key with no such row (its hot rows are all older than the archive's
               newest: a backfilled slice stays in the hot table until the next archive pass) takes the view, as before. */
            var hotRelation = PerformanceMonitorLite.Database.LiteTextDimensions.HotSource("query_store_stats");
            var hotLatest = await ReadQueryStoreLatestRowsAsync(connection, serverId, candidateKeys, hotRelation, latestFloor, ct);
            var fromHot = hotLatest.Where(kv => kv.Value.CollectionTime > newestArchived).ToDictionary(kv => kv.Key, kv => kv.Value);
            if (fromHot.Count > 0)
            {
                foreach (var kv in fromHot) latestRows[kv.Key] = kv.Value;
                texts = await ReadQueryStoreTextByRowAsync(connection, serverId, fromHot.Values, hotRelation, cancellationToken: ct);
                remainingKeys = candidateKeys.Where(k => !fromHot.ContainsKey(k)).ToList();
            }
        }

        if (remainingKeys.Count > 0)
        {
            var viewLatest = await ReadQueryStoreLatestRowsAsync(connection, serverId, remainingKeys, relation, latestFloor, ct);
            foreach (var kv in viewLatest) latestRows[kv.Key] = kv.Value;
            foreach (var kv in await ReadQueryStoreTextByRowAsync(connection, serverId, viewLatest.Values, relation, _duckDb, ct)) texts[kv.Key] = kv.Value;
        }

        var items = new List<QueryStoreRow>();
        for (var i = 0; i < candidateRows.Count; i++)
        {
            var row = candidateRows[i];
            var key = candidateKeys[i];
            string? text = null;
            if (latestRows.TryGetValue(key, out var textRow))
            {
                texts.TryGetValue(textRow, out text);
                /* The old lateral skipped NULL texts: a latest row with no text resolves to the latest row WITH one. */
                text ??= await ReadQueryStoreLatestNonNullTextAsync(connection, serverId, key.DatabaseName, key.QueryId, key.QueryHash, relation, ct);
                /* #7256: only a candidate with no text anywhere in the hot table goes to the archive for it. */
                if (text is null && relation != "v_query_store_stats")
                {
                    text = await ReadQueryStoreLatestNonNullTextAsync(connection, serverId, key.DatabaseName, key.QueryId, key.QueryHash, cancellationToken: ct);
                }
            }

            /* The WAITFOR prefix test (#13797) and LIMIT $4, in page_ord order. */
            if (text is not null && PerformanceMonitor.Common.WaitForText.StartsWithWaitFor(text))
            {
                continue;
            }

            if (items.Count >= top)
            {
                break;
            }

            row.QueryText = text ?? "";
            items.Add(row);
        }

        return (items, candidateRows.Count);
        }

        /* #8570: untilExhausted is the existence test's fill (QueryStoreWindowHasRowsAsync), which ranks until a showable
           group is found or every candidate was seen; the grid and the MCP page take the bounded one. */
        return untilExhausted
            ? await TopFill.RunUntilExhaustedAsync(top, RunRoundAsync)
            : await TopFill.RunAsync(top, RunRoundAsync);
        }
    }

    /// <summary>
    /// #8570: whether the window holds at least one showable Query Store group. The bounded fill of <see cref="GetQueryStoreTopQueriesAsync"/>
    /// can return an empty top-1 page when many WAITFOR groups rank first, so this read fills until exhausted.
    /// </summary>
    public async Task<bool> QueryStoreWindowHasRowsAsync(int serverId, int hoursBack, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null)
        => (await GetQueryStoreTopQueriesAsync(serverId, hoursBack, 1, databaseNames: databaseNames, asOfUtc: asOfUtc, untilExhausted: true)).Count > 0;

    /// <summary>
    /// Gets query store comparison between a current time range and a baseline range.
    /// Uses weighted averages (execution_count * avg_metric) for accurate aggregation. Each range is [start, end) by interval start (#13342).
    /// <paramref name="excludedDatabases"/> leave both ranges before the top 100 are picked (#13437).
    /// </summary>
    public async Task<List<QueryStatsComparisonItem>> GetQueryStoreComparisonAsync(
        int serverId,
        DateTime currentStart, DateTime currentEnd,
        DateTime baselineStart, DateTime baselineEnd,
        IReadOnlyList<string>? databaseNames = null,
        IReadOnlyList<string>? excludedDatabases = null,
        QueryTagReadScope? tags = null)
    {
        using var _q = TimeQuery("GetQueryStoreComparisonAsync", "v_query_store_stats comparison");
        /* #7256: a window that starts after the newest archived row reads the hot table alone. */
        var firstStart = currentStart < baselineStart ? currentStart : baselineStart;
        var collectionFloor = await QueryStoreCollectionFloorAsync(serverId, firstStart);
        return await ComparisonTop.ReadAsync(candidates => ReadWindowSkippingEmptyArchiveAsync(
            "query_store_stats", "collection_time", collectionFloor, relation => ReadAsync(relation, candidates), CancellationToken.None));

        async Task<List<QueryStatsComparisonItem>> ReadAsync(string relation, int candidates)
        {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        var dbClause = BuildDbInClause(databaseNames, "database_name", 7, out var dbValues);
        dbClause += BuildDbExcludeClause(excludedDatabases, "database_name", 7 + dbValues.Count, out var excludedValues);
        dbValues.AddRange(excludedValues);
        /* #13522: the tag cuts both windows before their first 100 are picked. */
        dbClause += QueryTagReadScope.HashToken("query_hash");

        command.CommandText = @"
WITH deduped_current AS (
    /* LOAD-BEARING (correctness, not just perf) — #1841. query_store_stats rows are CUMULATIVE
       per-Query-Store-interval snapshots and the collector re-fetches the OPEN interval every cycle,
       so the SAME interval (same first_execution_time) is stored repeatedly with a growing
       execution_count. Keep the LATEST snapshot per interval before aggregating.

       The execution-count weighting below does NOT rescue this on its own: the repeated snapshots of
       one interval carry DIFFERENT (growing) weights AND different avg_* values, so an open interval
       is weighted by the triangular sum of its own growth. That bias is stronger in the recent window
       than in the baseline window (recent windows hold more still-open intervals), which skews the
       delta this comparison exists to compute. One deduped CTE per window, so both arms are treated
       identically. */
    SELECT
        collection_id,
        collection_time,
        database_name,
        query_id,
        query_hash,
        execution_count,
        avg_duration_us,
        avg_cpu_time_us,
        avg_logical_io_reads,
        ROW_NUMBER() OVER
        (
            PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
            ORDER BY collection_time DESC, execution_count DESC
        ) AS rn
    FROM v_query_store_stats
    WHERE server_id = $1
    /* #13342: intervals by their start, so each counts whole in one window. The collection bounds are pruning, not filters. */
    AND   COALESCE(interval_start_time_utc, collection_time) >= $2
    AND   COALESCE(interval_start_time_utc, collection_time) < $3
    AND   collection_time >= $2 - to_seconds(CAST($6 AS BIGINT))
    AND   collection_time <= $3 + INTERVAL '" + PerformanceMonitor.Collectors.QueryStoreCollectionCeiling.Hours + " hours'" + dbClause + @"
),
deduped_baseline AS (
    SELECT
        collection_id,
        collection_time,
        database_name,
        query_id,
        query_hash,
        execution_count,
        avg_duration_us,
        avg_cpu_time_us,
        avg_logical_io_reads,
        ROW_NUMBER() OVER
        (
            PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
            ORDER BY collection_time DESC, execution_count DESC
        ) AS rn
    FROM v_query_store_stats
    WHERE server_id = $1
    /* #13342: intervals by their start, so each counts whole in one window. The collection bounds are pruning, not filters. */
    AND   COALESCE(interval_start_time_utc, collection_time) >= $4
    AND   COALESCE(interval_start_time_utc, collection_time) < $5
    AND   collection_time >= $4 - to_seconds(CAST($6 AS BIGINT))
    AND   collection_time <= $5 + INTERVAL '" + PerformanceMonitor.Collectors.QueryStoreCollectionCeiling.Hours + " hours'" + dbClause + @"
),
top_current AS (
    SELECT database_name, query_hash
    FROM deduped_current
    WHERE rn = 1
    AND   execution_count > 0
    GROUP BY database_name, query_hash
    ORDER BY SUM(execution_count) DESC, query_hash, database_name /* #11493: a tie at the cut keeps one order */
    LIMIT 100
),
top_baseline AS (
    SELECT database_name, query_hash
    FROM deduped_baseline
    WHERE rn = 1
    AND   execution_count > 0
    GROUP BY database_name, query_hash
    ORDER BY SUM(execution_count) DESC, query_hash, database_name /* #11493: a tie at the cut keeps one order */
    LIMIT 100
),
top_hashes AS (
    SELECT DISTINCT database_name, query_hash
    FROM (
        SELECT * FROM top_current
        UNION ALL
        SELECT * FROM top_baseline
    ) combined
),
current_period AS (
    SELECT th.database_name, th.query_hash,
           SUM(qs.execution_count) AS exec_count,
           SUM(qs.execution_count * qs.avg_duration_us::DOUBLE PRECISION) / NULLIF(SUM(qs.execution_count), 0) / 1000.0 AS avg_duration_ms,
           SUM(qs.execution_count * qs.avg_cpu_time_us::DOUBLE PRECISION) / NULLIF(SUM(qs.execution_count), 0) / 1000.0 AS avg_cpu_ms,
           SUM(qs.execution_count * qs.avg_logical_io_reads::DOUBLE PRECISION) / NULLIF(SUM(qs.execution_count), 0) AS avg_reads
    FROM top_hashes th
    INNER JOIN deduped_current qs
      ON  qs.query_hash IS NOT DISTINCT FROM th.query_hash
      AND qs.database_name IS NOT DISTINCT FROM th.database_name
    WHERE qs.rn = 1
    AND   qs.execution_count > 0
    GROUP BY th.database_name, th.query_hash
),
baseline_period AS (
    SELECT th.database_name, th.query_hash,
           SUM(qs.execution_count) AS exec_count,
           SUM(qs.execution_count * qs.avg_duration_us::DOUBLE PRECISION) / NULLIF(SUM(qs.execution_count), 0) / 1000.0 AS avg_duration_ms,
           SUM(qs.execution_count * qs.avg_cpu_time_us::DOUBLE PRECISION) / NULLIF(SUM(qs.execution_count), 0) / 1000.0 AS avg_cpu_ms,
           SUM(qs.execution_count * qs.avg_logical_io_reads::DOUBLE PRECISION) / NULLIF(SUM(qs.execution_count), 0) AS avg_reads
    FROM top_hashes th
    INNER JOIN deduped_baseline qs
      ON  qs.query_hash IS NOT DISTINCT FROM th.query_hash
      AND qs.database_name IS NOT DISTINCT FROM th.database_name
    WHERE qs.rn = 1
    AND   qs.execution_count > 0
    GROUP BY th.database_name, th.query_hash
),
/* #5381: query_text is not carried through the window above; it is read afterwards for the rows asked for here.
   Each period's text used to be MAX(query_text) over that period's kept rows for the (database, hash) pair. The rows
   to read are the latest kept row of each query_id inside the pair: a query_id has one text for life in Query Store,
   so the MAX over those rows is the MAX over every kept row, and the lookup touches one row per query instead of
   one per collected interval. kind 1 = current period's rows, kind 2 = baseline's, kind 0 = the comparison rows. */
current_winner AS (
    SELECT database_name, query_hash, query_id, collection_id, collection_time
    FROM
    (
        SELECT
            th.database_name,
            th.query_hash,
            qs.query_id,
            qs.collection_id,
            qs.collection_time,
            ROW_NUMBER() OVER (PARTITION BY th.database_name, th.query_hash, qs.query_id ORDER BY qs.collection_time DESC, qs.collection_id DESC) AS wr
        FROM top_hashes th
        INNER JOIN deduped_current qs
          ON  qs.query_hash IS NOT DISTINCT FROM th.query_hash
          AND qs.database_name IS NOT DISTINCT FROM th.database_name
        WHERE qs.rn = 1
        AND   qs.execution_count > 0
    ) x
    WHERE wr = 1
),
baseline_winner AS (
    SELECT database_name, query_hash, query_id, collection_id, collection_time
    FROM
    (
        SELECT
            th.database_name,
            th.query_hash,
            qs.query_id,
            qs.collection_id,
            qs.collection_time,
            ROW_NUMBER() OVER (PARTITION BY th.database_name, th.query_hash, qs.query_id ORDER BY qs.collection_time DESC, qs.collection_id DESC) AS wr
        FROM top_hashes th
        INNER JOIN deduped_baseline qs
          ON  qs.query_hash IS NOT DISTINCT FROM th.query_hash
          AND qs.database_name IS NOT DISTINCT FROM th.database_name
        WHERE qs.rn = 1
        AND   qs.execution_count > 0
    ) x
    WHERE wr = 1
)
SELECT 0 AS kind,
       COALESCE(c.database_name, b.database_name) AS database_name,
       COALESCE(c.query_hash, b.query_hash) AS query_hash,
       c.exec_count, c.avg_duration_ms, c.avg_cpu_ms, c.avg_reads,
       b.exec_count AS baseline_exec_count,
       b.avg_duration_ms AS baseline_avg_duration_ms,
       b.avg_cpu_ms AS baseline_avg_cpu_ms,
       b.avg_reads AS baseline_avg_reads,
       CAST(NULL AS BIGINT) AS text_collection_id,
       CAST(NULL AS TIMESTAMP) AS text_collection_time,
       CAST(NULL AS BIGINT) AS text_query_id
FROM current_period c
FULL OUTER JOIN baseline_period b
  ON  c.database_name IS NOT DISTINCT FROM b.database_name
  AND c.query_hash IS NOT DISTINCT FROM b.query_hash
UNION ALL
SELECT 1, database_name, query_hash,
       NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
       collection_id, collection_time, query_id
FROM current_winner
UNION ALL
SELECT 2, database_name, query_hash,
       NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
       collection_id, collection_time, query_id
FROM baseline_winner;";
        command.CommandText = ComparisonTop.WithCandidates(command.CommandText, candidates);

        if (tags is not null) command.CommandText = tags.Apply(command.CommandText, 7 + dbValues.Count);
        command.CommandText = SwapArchiveView(command.CommandText, "query_store_stats", relation);
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = currentStart });
        command.Parameters.Add(new DuckDBParameter { Value = currentEnd });
        command.Parameters.Add(new DuckDBParameter { Value = baselineStart });
        command.Parameters.Add(new DuckDBParameter { Value = baselineEnd });
        command.Parameters.Add(new DuckDBParameter { Value = (long)Math.Ceiling((firstStart - collectionFloor).TotalSeconds) });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        foreach (var id in tags?.ParameterValues ?? [])
            command.Parameters.Add(new DuckDBParameter { Value = id });

        var items = new List<QueryStatsComparisonItem>();
        var currentKeys = new Dictionary<(string?, string?), List<(long, DateTime)>>();
        var baselineKeys = new Dictionary<(string?, string?), List<(long, DateTime)>>();
        var currentWinners = new List<(string? DatabaseName, string? QueryHash, long QueryId, long CollectionId, DateTime CollectionTime)>();
        var baselineWinners = new List<(string? DatabaseName, string? QueryHash, long QueryId, long CollectionId, DateTime CollectionTime)>();
        var itemKeys = new List<(string?, string?)>();
        using (var reader = await command.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
            {
                var kind = reader.GetInt32(0);
                var key = (reader.IsDBNull(1) ? null : reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetString(2));
                if (kind != 0)
                {
                    var keys = kind == 1 ? currentKeys : baselineKeys;
                    if (!keys.TryGetValue(key, out var list))
                    {
                        keys[key] = list = [];
                    }
                    list.Add((reader.GetInt64(11), reader.GetDateTime(12)));
                    (kind == 1 ? currentWinners : baselineWinners).Add((key.Item1, key.Item2, reader.GetInt64(13), reader.GetInt64(11), reader.GetDateTime(12)));
                    continue;
                }

                itemKeys.Add(key);
                items.Add(new QueryStatsComparisonItem
                {
                    DatabaseName = key.Item1 ?? "",
                    QueryHash = key.Item2 ?? "",
                    QueryText = "",
                    ExecutionCount = reader.IsDBNull(3) ? 0 : ToInt64(reader.GetValue(3)),
                    AvgDurationMs = reader.IsDBNull(4) ? 0 : ToDouble(reader.GetValue(4)),
                    AvgCpuMs = reader.IsDBNull(5) ? 0 : ToDouble(reader.GetValue(5)),
                    AvgReads = reader.IsDBNull(6) ? 0 : ToDouble(reader.GetValue(6)),
                    BaselineExecutionCount = reader.IsDBNull(7) ? 0 : ToInt64(reader.GetValue(7)),
                    BaselineAvgDurationMs = reader.IsDBNull(8) ? 0 : ToDouble(reader.GetValue(8)),
                    BaselineAvgCpuMs = reader.IsDBNull(9) ? 0 : ToDouble(reader.GetValue(9)),
                    BaselineAvgReads = reader.IsDBNull(10) ? 0 : ToDouble(reader.GetValue(10)),
                });
            }
        }

        /* #5381: the text, read by key after the ranking. COALESCE(current text, baseline text), each a MAX in UTF-8 order. */
        var texts = await ReadQueryStoreTextByRowAsync(
            connection, serverId,
            currentKeys.Values.Concat(baselineKeys.Values).SelectMany(v => v).Select(v => (v.Item1, v.Item2)), relation, _duckDb);
        /* A query_id whose latest kept row in the period carries no text: the old MAX skipped NULLs, so it still showed
           an older kept row's text from the same period (the review of #5396). Read only those queries' other kept rows,
           newest UTC day first, until each has a text. */
        await ReadQueryStoreFallbackTextsAsync(connection, serverId, currentWinners, currentStart, currentEnd, currentKeys, texts, _duckDb);
        await ReadQueryStoreFallbackTextsAsync(connection, serverId, baselineWinners, baselineStart, baselineEnd, baselineKeys, texts, _duckDb);
        for (var i = 0; i < items.Count; i++)
        {
            var text = MaxUtf8Text(currentKeys, itemKeys[i], texts) ?? MaxUtf8Text(baselineKeys, itemKeys[i], texts);
            items[i].QueryText = text ?? "";
        }

        return items;
        }
    }

    /// <summary>
    /// One point on the Query Store slicer overlay: the interval's per-interval totals, placed at the hour
    /// the work RAN.
    /// </summary>
    public sealed record QueryStoreItemTimelinePoint(DateTime PointTime, double CpuMs, double ElapsedMs, double Reads, double PhysicalReads);

    /// <summary>
    /// The selected Query Store row's execution timeline for the grid to slicer overlay (#683), deduped per interval and placed by
    /// interval start so it agrees with the bars (#1921). <see cref="GetQueryStoreHistoryAsync"/> lists every snapshot at its collection_time and cannot serve it.
    /// </summary>
    public async Task<List<QueryStoreItemTimelinePoint>> GetQueryStoreItemTimelineAsync(
        int serverId, string databaseName, long queryId, long planId,
        int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc: null);

        /* #10959: the overlay places a point by the interval's start, as the top read does, so its one-day collection floor moves down by the
           skew the probe measures for a server whose clock runs ahead of ours. The floor is the $7 parameter. */
        var collectionFloor = await QueryStoreCollectionFloorAsync(serverId, startTime);

        /* #7256: a window that starts after the newest archived row reads the hot table alone. */
        return await ReadWindowSkippingEmptyArchiveAsync("query_store_stats", "collection_time", collectionFloor, ReadAsync, CancellationToken.None);

        async Task<List<QueryStoreItemTimelinePoint>> ReadAsync(string relation)
        {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        command.CommandText = @"
WITH deduped AS
(
    -- LOAD-BEARING (correctness, not just perf) — #1841. query_store_stats rows are CUMULATIVE per-interval
    -- snapshots and the collector re-fetches the OPEN interval every cycle, so an un-deduped projection draws
    -- one interval as a rising staircase of restatements rather than new work. The overlay is drawn OVER the
    -- deduped slicer bars, so leaving it raw makes it disagree with the bars it annotates.
    --
    -- The execution_count tie-break is the #1907 residual, same as every other dedup site: rows collected
    -- before that fix can share this whole partition AND collection_time, and it resolves them to the flushed
    -- slice deterministically instead of flapping.
    SELECT
        -- Placed where the work RAN (#1921). #1841 moved the bars to the interval start and left this series
        -- on collection_time, so a point sat up to one Query Store interval — 60 minutes by default, 1440 at
        -- most — to the RIGHT of the bar describing the very same work. COALESCE, not a bare column: rows
        -- collected before tier 2 have no interval start and keep collection_time placement.
        COALESCE(interval_start_time_utc, collection_time) AS point_time,
        execution_count,
        avg_cpu_time_us,
        avg_duration_us,
        avg_logical_io_reads,
        avg_physical_io_reads,
        ROW_NUMBER() OVER
        (
            PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
            ORDER BY collection_time DESC, execution_count DESC
        ) AS rn
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   database_name = $2
    AND   query_id = $3
    AND   plan_id = $4
    -- Windowed on the SAME expression the points are placed on, and the same one the bars use. Filtering on
    -- collection_time while placing on the interval start disagrees at both edges, and disagrees with the
    -- bars about whether an interval is in the window at all.
    AND   COALESCE(interval_start_time_utc, collection_time) >= $5
    AND   COALESCE(interval_start_time_utc, collection_time) < $6
    -- Pruning bounds, NOT filters: v_query_store_stats unions the live table with the parquet archive, and
    -- bounds on collection_time are what let the reader skip archive row groups instead of scanning the whole
    -- glob. Same shipped shape and reasoning as the slicer's (#1892/#1923) — the floor is free because an
    -- interval is always collected after it starts, and the ceiling is deliberately enormous because a row's
    -- collection_time exceeds its interval start by the interval's length (at most 1 day) plus however far
    -- behind the collector was, which nothing bounds.
    AND   collection_time >= $7
    AND   collection_time <= $6 + INTERVAL '30 days'
)
SELECT
    point_time,
    COALESCE(CAST(avg_cpu_time_us AS DOUBLE PRECISION) * execution_count, 0) / 1000.0 AS cpu_ms,
    COALESCE(CAST(avg_duration_us AS DOUBLE PRECISION) * execution_count, 0) / 1000.0 AS elapsed_ms,
    COALESCE(CAST(avg_logical_io_reads AS DOUBLE PRECISION) * execution_count, 0) AS reads,
    COALESCE(CAST(avg_physical_io_reads AS DOUBLE PRECISION) * execution_count, 0) AS physical_reads
FROM deduped
WHERE rn = 1
-- Ordered on the axis the points are PLOTTED on: a series whose x-values are not monotonic draws as a
-- zig-zag rather than a curve.
ORDER BY point_time";

        command.CommandText = SwapArchiveView(command.CommandText, "query_store_stats", relation);
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = databaseName });
        command.Parameters.Add(new DuckDBParameter { Value = queryId });
        command.Parameters.Add(new DuckDBParameter { Value = planId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = collectionFloor });

        var points = new List<QueryStoreItemTimelinePoint>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            points.Add(new QueryStoreItemTimelinePoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : ToDouble(reader.GetValue(1)),
                reader.IsDBNull(2) ? 0 : ToDouble(reader.GetValue(2)),
                reader.IsDBNull(3) ? 0 : ToDouble(reader.GetValue(3)),
                reader.IsDBNull(4) ? 0 : ToDouble(reader.GetValue(4))));
        }
        return points;
    }
        }

    /// <summary>
    /// Collection-level history for all plans of a Query Store query, so plan switches and regressions are visible over time. The window is the
    /// grid's (<see cref="GetQueryStoreTopQueriesAsync"/>), by interval start, so every snapshot of an interval that starts in it is listed and
    /// the total is the grid's (#13341).
    /// Not deduped per interval (#1841): it is the raw per-collection list, and a total over it takes
    /// <see cref="QueryStoreHistoryRow.TotalExecutions"/> (#5306), which keeps the latest snapshot of each interval.
    /// runtime_stats_interval_id and replica_role are projected for that dedup and are not shown in the grid.
    /// </summary>
    public async Task<List<QueryStoreHistoryRow>> GetQueryStoreHistoryAsync(int serverId, string databaseName, long queryId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc: null);
        /* #10959: the grid's floor, a day below the window and lower for a server whose clock runs ahead. */
        var collectionFloor = await QueryStoreCollectionFloorAsync(serverId, startTime);

        /* #7256, #11695: the hot table, and the archive files that can hold a row at or after the floor. */
        var snapshots = await ReadWindowOverArchiveFilesAsync("query_store_stats", "collection_time", collectionFloor, ReadAsync, CancellationToken.None);
        if (snapshots.Count > 0 && await IsSql2016Async(serverId))
        {
            foreach (var row in snapshots)
            {
                row.AvgNumPhysicalReads = row.MinNumPhysicalReads = row.MaxNumPhysicalReads = null;
                row.AvgLogMb = row.MinLogMb = row.MaxLogMb = null;
                row.AvgTempdbMb = row.MinTempdbMb = row.MaxTempdbMb = null;
            }
        }

        return snapshots;

        async Task<List<QueryStoreHistoryRow>> ReadAsync(string relation)
        {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = @"
SELECT
    collection_time,
    execution_count,
    avg_duration_us / 1000.0 AS avg_duration_ms,
    avg_cpu_time_us / 1000.0 AS avg_cpu_time_ms,
    CAST(avg_logical_io_reads AS DOUBLE PRECISION) AS avg_logical_reads,
    CAST(avg_logical_io_writes AS DOUBLE PRECISION) AS avg_logical_writes,
    CAST(avg_physical_io_reads AS DOUBLE PRECISION) AS avg_physical_reads,
    CAST(avg_rowcount AS DOUBLE PRECISION) AS avg_rowcount,
    last_execution_time,
    min_dop,
    max_dop,
    execution_type_desc,
    first_execution_time,
    module_name,
    CAST(avg_num_physical_io_reads AS DOUBLE PRECISION) AS avg_num_physical_reads,
    CAST(min_num_physical_io_reads AS DOUBLE PRECISION) AS min_num_physical_reads,
    CAST(max_num_physical_io_reads AS DOUBLE PRECISION) AS max_num_physical_reads,
    avg_clr_time_us / 1000.0 AS avg_clr_time_ms,
    min_clr_time_us / 1000.0 AS min_clr_time_ms,
    max_clr_time_us / 1000.0 AS max_clr_time_ms,
    CAST(avg_log_bytes_used AS DOUBLE PRECISION) / 1048576.0 AS avg_log_mb,
    CAST(min_log_bytes_used AS DOUBLE PRECISION) / 1048576.0 AS min_log_mb,
    CAST(max_log_bytes_used AS DOUBLE PRECISION) / 1048576.0 AS max_log_mb,
    plan_id,
    min_duration_us / 1000.0 AS min_duration_ms,
    max_duration_us / 1000.0 AS max_duration_ms,
    min_cpu_time_us / 1000.0 AS min_cpu_time_ms,
    max_cpu_time_us / 1000.0 AS max_cpu_time_ms,
    CAST(min_logical_io_reads AS DOUBLE PRECISION) AS min_logical_reads,
    CAST(max_logical_io_reads AS DOUBLE PRECISION) AS max_logical_reads,
    CAST(min_logical_io_writes AS DOUBLE PRECISION) AS min_logical_writes,
    CAST(max_logical_io_writes AS DOUBLE PRECISION) AS max_logical_writes,
    CAST(min_physical_io_reads AS DOUBLE PRECISION) AS min_physical_reads,
    CAST(max_physical_io_reads AS DOUBLE PRECISION) AS max_physical_reads,
    CAST(min_rowcount AS DOUBLE PRECISION) AS min_rowcount,
    CAST(max_rowcount AS DOUBLE PRECISION) AS max_rowcount,
    CAST(avg_query_max_used_memory AS DOUBLE PRECISION) * 8.0 / 1024.0 AS avg_memory_mb,
    CAST(min_query_max_used_memory AS DOUBLE PRECISION) * 8.0 / 1024.0 AS min_memory_mb,
    CAST(max_query_max_used_memory AS DOUBLE PRECISION) * 8.0 / 1024.0 AS max_memory_mb,
    CAST(avg_tempdb_space_used AS DOUBLE PRECISION) * 8.0 / 1024.0 AS avg_tempdb_mb,
    CAST(min_tempdb_space_used AS DOUBLE PRECISION) * 8.0 / 1024.0 AS min_tempdb_mb,
    CAST(max_tempdb_space_used AS DOUBLE PRECISION) * 8.0 / 1024.0 AS max_tempdb_mb,
    plan_type,
    is_forced_plan,
    force_failure_count,
    last_force_failure_reason,
    plan_forcing_type,
    compatibility_level,
    query_hash,
    query_plan_hash,
    runtime_stats_interval_id,
    replica_role
FROM v_query_store_stats
WHERE server_id = $1
AND   database_name = $2
AND   query_id = $3
AND   COALESCE(interval_start_time_utc, collection_time) >= $4
AND   COALESCE(interval_start_time_utc, collection_time) < $5
-- Pruning bounds, as the grid's: they drop no row the window keeps.
AND   collection_time >= $6
AND   collection_time <= $5 + INTERVAL '30 days'
ORDER BY collection_time";

        command.CommandText = SwapArchiveView(command.CommandText, "query_store_stats", relation);
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = databaseName });
        command.Parameters.Add(new DuckDBParameter { Value = queryId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = collectionFloor });

        var items = new List<QueryStoreHistoryRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new QueryStoreHistoryRow
            {
                CollectionTime = reader.GetDateTime(0),
                ExecutionCount = reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                AvgDurationMs = reader.IsDBNull(2) ? 0 : ToDouble(reader.GetValue(2)),
                AvgCpuTimeMs = reader.IsDBNull(3) ? 0 : ToDouble(reader.GetValue(3)),
                AvgLogicalReads = reader.IsDBNull(4) ? 0 : ToDouble(reader.GetValue(4)),
                AvgLogicalWrites = reader.IsDBNull(5) ? 0 : ToDouble(reader.GetValue(5)),
                AvgPhysicalReads = reader.IsDBNull(6) ? 0 : ToDouble(reader.GetValue(6)),
                AvgRowcount = reader.IsDBNull(7) ? 0 : ToDouble(reader.GetValue(7)),
                LastExecutionTime = reader.IsDBNull(8) ? (DateTime?)null : reader.GetDateTime(8),
                MinDop = reader.IsDBNull(9) ? 0 : Convert.ToInt64(reader.GetValue(9)),
                MaxDop = reader.IsDBNull(10) ? 0 : Convert.ToInt64(reader.GetValue(10)),
                ExecutionTypeDesc = reader.IsDBNull(11) ? "" : reader.GetString(11),
                FirstExecutionTime = reader.IsDBNull(12) ? (DateTime?)null : reader.GetDateTime(12),
                ModuleName = reader.IsDBNull(13) ? "" : reader.GetString(13),
                AvgNumPhysicalReads = reader.IsDBNull(14) ? null : ToDouble(reader.GetValue(14)),
                MinNumPhysicalReads = reader.IsDBNull(15) ? null : ToDouble(reader.GetValue(15)),
                MaxNumPhysicalReads = reader.IsDBNull(16) ? null : ToDouble(reader.GetValue(16)),
                AvgClrTimeMs = reader.IsDBNull(17) ? 0 : ToDouble(reader.GetValue(17)),
                MinClrTimeMs = reader.IsDBNull(18) ? 0 : ToDouble(reader.GetValue(18)),
                MaxClrTimeMs = reader.IsDBNull(19) ? 0 : ToDouble(reader.GetValue(19)),
                AvgLogMb = reader.IsDBNull(20) ? null : ToDouble(reader.GetValue(20)),
                MinLogMb = reader.IsDBNull(21) ? null : ToDouble(reader.GetValue(21)),
                MaxLogMb = reader.IsDBNull(22) ? null : ToDouble(reader.GetValue(22)),
                PlanId = reader.IsDBNull(23) ? 0 : reader.GetInt64(23),
                MinDurationMs = reader.IsDBNull(24) ? 0 : ToDouble(reader.GetValue(24)),
                MaxDurationMs = reader.IsDBNull(25) ? 0 : ToDouble(reader.GetValue(25)),
                MinCpuTimeMs = reader.IsDBNull(26) ? 0 : ToDouble(reader.GetValue(26)),
                MaxCpuTimeMs = reader.IsDBNull(27) ? 0 : ToDouble(reader.GetValue(27)),
                MinLogicalReads = reader.IsDBNull(28) ? 0 : ToDouble(reader.GetValue(28)),
                MaxLogicalReads = reader.IsDBNull(29) ? 0 : ToDouble(reader.GetValue(29)),
                MinLogicalWrites = reader.IsDBNull(30) ? 0 : ToDouble(reader.GetValue(30)),
                MaxLogicalWrites = reader.IsDBNull(31) ? 0 : ToDouble(reader.GetValue(31)),
                MinPhysicalReads = reader.IsDBNull(32) ? 0 : ToDouble(reader.GetValue(32)),
                MaxPhysicalReads = reader.IsDBNull(33) ? 0 : ToDouble(reader.GetValue(33)),
                MinRowcount = reader.IsDBNull(34) ? 0 : ToDouble(reader.GetValue(34)),
                MaxRowcount = reader.IsDBNull(35) ? 0 : ToDouble(reader.GetValue(35)),
                AvgMemoryMb = reader.IsDBNull(36) ? 0 : ToDouble(reader.GetValue(36)),
                MinMemoryMb = reader.IsDBNull(37) ? 0 : ToDouble(reader.GetValue(37)),
                MaxMemoryMb = reader.IsDBNull(38) ? 0 : ToDouble(reader.GetValue(38)),
                AvgTempdbMb = reader.IsDBNull(39) ? null : ToDouble(reader.GetValue(39)),
                MinTempdbMb = reader.IsDBNull(40) ? null : ToDouble(reader.GetValue(40)),
                MaxTempdbMb = reader.IsDBNull(41) ? null : ToDouble(reader.GetValue(41)),
                PlanType = reader.IsDBNull(42) ? "" : reader.GetString(42),
                IsForcedPlan = !reader.IsDBNull(43) && reader.GetBoolean(43),
                ForceFailureCount = reader.IsDBNull(44) ? 0 : reader.GetInt64(44),
                LastForceFailureReason = reader.IsDBNull(45) ? "" : reader.GetString(45),
                PlanForcingType = reader.IsDBNull(46) ? "" : reader.GetString(46),
                CompatibilityLevel = reader.IsDBNull(47) ? 0 : reader.GetInt32(47),
                QueryHash = reader.IsDBNull(48) ? "" : reader.GetString(48),
                QueryPlanHash = reader.IsDBNull(49) ? "" : reader.GetString(49),
                RuntimeStatsIntervalId = reader.IsDBNull(50) ? (long?)null : Convert.ToInt64(reader.GetValue(50)),
                ReplicaRole = reader.IsDBNull(51) ? null : reader.GetString(51)
            });
        }

        return items;
    }
        }

    /// <summary>
    /// Fetches a query plan on-demand from Query Store by plan_id.
    /// Uses three-part naming with sp_executesql for Azure SQL DB compatibility.
    /// </summary>
    public static async Task<string?> FetchQueryStorePlanAsync(
        string connectionString, string databaseName, long planId, CancellationToken cancellationToken = default)
    {
        using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);

        /*
        Validate the database name exists and get the QUOTENAME'd version
        to prevent SQL injection via malicious database names
        */
        var quotedDbName = await GetValidatedDatabaseNameAsync(connection, databaseName, cancellationToken: cancellationToken);
        if (quotedDbName == null)
        {
            return null;
        }

        /*
        Use three-part naming (database.sys.sp_executesql) instead of USE statement
        for Azure SQL DB compatibility
        */
        var query = $@"
EXECUTE {quotedDbName}.sys.sp_executesql
    N'
SELECT TOP (1)
    query_plan = CONVERT(nvarchar(max), qsp.query_plan)
FROM sys.query_store_plan AS qsp
WHERE qsp.plan_id = @plan_id
AND   qsp.query_plan IS NOT NULL
OPTION(RECOMPILE);',
    N'@plan_id bigint',
    @plan_id;";

        using var command = new SqlCommand(query, connection) { CommandTimeout = 30 };
        command.Parameters.Add(new SqlParameter("@plan_id", SqlDbType.BigInt) { Value = planId });
        // #11484: the plan is nvarchar(max), and ExecuteScalarAsync's CPU grows faster than a large plan does (#9195).
        return await LivePlanXmlRead.FirstValueAsync(command, cancellationToken);
    }

    /// <summary>
    /// #11919: the query_hash Query Store holds for the query of one plan_id, as <c>0x</c> text, or null when the plan or the hash is not there.
    /// One plan_id belongs to one query_id, so every plan of a query reads the same value.
    /// </summary>
    public static async Task<string?> FetchQueryStoreQueryHashAsync(
        string connectionString, string databaseName, long planId, CancellationToken cancellationToken = default)
    {
        using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);

        var quotedDbName = await GetValidatedDatabaseNameAsync(connection, databaseName, cancellationToken: cancellationToken);
        if (quotedDbName == null)
        {
            return null;
        }

        var query = $@"
EXECUTE {quotedDbName}.sys.sp_executesql
    N'
SELECT TOP (1)
    query_hash = CONVERT(varchar(18), qsq.query_hash, 1)
FROM sys.query_store_plan AS qsp
JOIN sys.query_store_query AS qsq
  ON qsq.query_id = qsp.query_id
WHERE qsp.plan_id = @plan_id
OPTION(RECOMPILE);',
    N'@plan_id bigint',
    @plan_id;";

        using var command = new SqlCommand(query, connection) { CommandTimeout = 30 };
        command.Parameters.Add(new SqlParameter("@plan_id", SqlDbType.BigInt) { Value = planId });
        return await command.ExecuteScalarAsync(cancellationToken) as string;
    }

    /// <summary>
    /// #10842: the plans of several Query Store plan_ids for get_query_store_regressions, one connection and one query per database
    /// (<c>plan_id IN (...)</c>) inside <paramref name="budget"/>. Each command's timeout is what is left of the budget and
    /// <paramref name="cancellationToken"/> cancels what is in flight. A database it could not read is named in Problems and the others
    /// are still read. Throws only when it cannot connect. A plan Query Store does not hold is absent from Plans.
    /// </summary>
    internal static async Task<PerformanceMonitorLite.Mcp.LiveQueryStorePlans> FetchQueryStorePlansAsync(
        string connectionString, IReadOnlyDictionary<string, IReadOnlyList<long>> planIdsByDatabase, TimeSpan budget,
        CancellationToken cancellationToken, SqlConnection? openedFirst = null)
    {
        /* #11245: openedFirst is a first connection the caller opened while the store reads ran, so the cold open is not on this
           call's path. It is already open, and the caller owns it and disposes it.

           #11245: the databases were read one after another on one connection, two round trips each (the name check and the plan query), so
           the fetch took as long as the databases the page's rows span, one by one. Up to LivePlanFetchConnections workers each read their
           own database at once, each on its own connection. The first connection decides whether the server can be reached, as the single
           connection did, and its worker starts reading the moment it is open. Every other worker opens its own connection and joins the
           reads when that open ends, so a slow extra login (an empty pool, Azure SQL, a server short of worker threads) costs the first
           worker nothing. An extra whose open fails or is cancelled ends its worker and nothing else, so the fetch never fails for the sake of
           speed. */
        var width = Math.Max(1, Math.Min(LivePlanFetchConnections, planIdsByDatabase.Count));
        var first = openedFirst ?? new SqlConnection(connectionString);
        var extras = Enumerable.Range(1, width - 1).Select(_ => new SqlConnection(connectionString)).ToList();
        try
        {
            if (openedFirst is null)
                await first.OpenAsync(cancellationToken);

            static QueryStoreDatabasePlanRead ReadOn(SqlConnection connection) =>
                (databaseName, planIds, seconds, token) => ReadDatabasePlansAsync(connection, databaseName, planIds, seconds, token);

            return await ReadQueryStorePlansAsync(
                planIdsByDatabase, budget,
                async (worker, token) =>
                {
                    if (worker == 0)
                        return ReadOn(first);

                    var extra = extras[worker - 1];
                    await extra.OpenAsync(token);
                    return ReadOn(extra);
                },
                cancellationToken, width);
        }
        finally
        {
            if (openedFirst is null)
                first.Dispose();
            foreach (var extra in extras)
                extra.Dispose();
        }
    }

    /// <summary>
    /// <see cref="FetchQueryStorePlansAsync"/> with a connection of its own for each database (#13652), for an Azure SQL Database server, where
    /// a connection reads one database only. At most <see cref="LivePlanFetchConnections"/> databases are open at once, all inside the one
    /// <paramref name="budget"/>. A database that cannot be opened is named in Problems and the others are still read.
    /// </summary>
    internal static Task<PerformanceMonitorLite.Mcp.LiveQueryStorePlans> FetchQueryStorePlansPerDatabaseAsync(
        Func<string, string> connectionStringFor, IReadOnlyDictionary<string, IReadOnlyList<long>> planIdsByDatabase, TimeSpan budget,
        CancellationToken cancellationToken) =>
        ReadQueryStorePlansPerDatabaseAsync(
            planIdsByDatabase, budget,
            async (databaseName, token) =>
            {
                var connection = new SqlConnection(connectionStringFor(databaseName));
                try
                {
                    await connection.OpenAsync(token);
                }
                catch
                {
                    connection.Dispose();
                    throw;
                }

                return (connection, (name, planIds, seconds, readToken) => ReadDatabasePlansAsync(connection, name, planIds, seconds, readToken));
            },
            cancellationToken);

    /// <summary>
    /// #13652: opens one database's own connection and gives the read bound to it. The loop disposes the connection after the read. Null when
    /// the worker's connection is used, which its worker owns.
    /// </summary>
    internal delegate Task<(IDisposable? Connection, QueryStoreDatabasePlanRead Read)> QueryStoreDatabaseOpen(
        string databaseName, CancellationToken cancellationToken);

    /// <summary>The loop of <see cref="FetchQueryStorePlansPerDatabaseAsync"/> over <paramref name="open"/> (a test seam).</summary>
    internal static Task<PerformanceMonitorLite.Mcp.LiveQueryStorePlans> ReadQueryStorePlansPerDatabaseAsync(
        IReadOnlyDictionary<string, IReadOnlyList<long>> planIdsByDatabase, TimeSpan budget, QueryStoreDatabaseOpen open,
        CancellationToken cancellationToken, TimeProvider? clock = null) =>
        ReadOpenedQueryStorePlansAsync(
            planIdsByDatabase, budget, (_, _) => Task.FromResult(open), LivePlanFetchConnections, clock ?? TimeProvider.System, cancellationToken);

    /// <summary>#11245: the most connections one live plan fetch opens, one database in flight on each.</summary>
    internal const int LivePlanFetchConnections = 4;

    /// <summary>
    /// #10842: reads one database's plans for <see cref="ReadQueryStorePlansAsync"/> (a test seam). Returns null when the database is not
    /// on the monitored instance, else the plan text by plan_id. <paramref name="secondsLeft"/> is the command timeout.
    /// </summary>
    internal delegate Task<IReadOnlyDictionary<long, string>?> QueryStoreDatabasePlanRead(
        string databaseName, IReadOnlyList<long> planIds, int secondsLeft, CancellationToken cancellationToken);

    /// <summary>
    /// #10842: the per-database loop of <see cref="FetchQueryStorePlansAsync"/>. When <paramref name="cancellationToken"/> fires
    /// (SqlClient may report it as an <see cref="OperationCanceledException"/>), the database being read and every unread one are named in
    /// Problems, and plans already read are returned.
    /// </summary>
    internal static Task<PerformanceMonitorLite.Mcp.LiveQueryStorePlans> ReadQueryStorePlansAsync(
        IReadOnlyDictionary<string, IReadOnlyList<long>> planIdsByDatabase, TimeSpan budget, QueryStoreDatabasePlanRead read,
        CancellationToken cancellationToken, int concurrency = 1) =>
        ReadQueryStorePlansAsync(planIdsByDatabase, budget, (_, _) => Task.FromResult(read), cancellationToken, concurrency);

    /// <summary>
    /// #11245: gives worker <paramref name="worker"/> (0 to width - 1) the read bound to its own connection, opening it first.
    /// Worker 0's connection is already open. The token is cancelled once every database is taken. A start that throws ends that worker only.
    /// </summary>
    internal delegate Task<QueryStoreDatabasePlanRead> QueryStorePlanWorkerStart(int worker, CancellationToken cancellationToken);

    /// <summary>
    /// #11245: the loop with a connection per worker. Worker 0 starts taking databases at once and each other worker joins when its own start
    /// returns, so a slow extra open never delays the reads the first connection can already make.
    /// </summary>
    internal static Task<PerformanceMonitorLite.Mcp.LiveQueryStorePlans> ReadQueryStorePlansAsync(
        IReadOnlyDictionary<string, IReadOnlyList<long>> planIdsByDatabase, TimeSpan budget, QueryStorePlanWorkerStart start,
        CancellationToken cancellationToken, int concurrency = 1) =>
        ReadOpenedQueryStorePlansAsync(
            planIdsByDatabase, budget,
            async (worker, token) =>
            {
                var read = await start(worker, token);
                return (_, _) => Task.FromResult<(IDisposable?, QueryStoreDatabasePlanRead)>((null, read));
            },
            concurrency, TimeProvider.System, cancellationToken);

    /// <summary>The one loop under both forms: a worker starts, then for each database it takes it opens, reads and disposes.</summary>
    private static async Task<PerformanceMonitorLite.Mcp.LiveQueryStorePlans> ReadOpenedQueryStorePlansAsync(
        IReadOnlyDictionary<string, IReadOnlyList<long>> planIdsByDatabase, TimeSpan budget,
        Func<int, CancellationToken, Task<QueryStoreDatabaseOpen>> start, int concurrency, TimeProvider clock, CancellationToken cancellationToken)
    {
        var startedAt = clock.GetTimestamp();
        TimeSpan Elapsed() => clock.GetElapsedTime(startedAt);
        var plans = new Dictionary<(string DatabaseName, long PlanId), string>();
        var problems = new Dictionary<string, string>(StringComparer.Ordinal);
        var slow = new HashSet<string>(StringComparer.Ordinal);
        var gate = new object();

        int SecondsLeft() => Math.Max(1, (int)Math.Ceiling((budget - Elapsed()).TotalSeconds));

        /* #11245: up to <concurrency> databases are read at once, each worker taking the next one not yet taken. */
        var databases = planIdsByDatabase.ToList();
        var taken = -1;

        /* Cancelled when every database has been taken: an extra connection still opening then has nothing left to read. */
        using var allTaken = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        async Task WorkAsync(int worker)
        {
            QueryStoreDatabaseOpen open;
            try
            {
                open = await start(worker, allTaken.Token);
            }
            catch (Exception)
            {
                /* The open failed or was cancelled: this worker takes no database, and the others carry on. */
                return;
            }

            while (true)
            {
                var i = Interlocked.Increment(ref taken);
                if (i >= databases.Count)
                {
                    allTaken.Cancel();
                    return;
                }

                var (databaseName, planIds) = (databases[i].Key, databases[i].Value);
                if (Elapsed() >= budget || cancellationToken.IsCancellationRequested)
                {
                    lock (gate) problems[databaseName] = "the budget ran out before this database was read";
                    continue;
                }

                /* Null until the database's connection is open: a slow login says nothing about its Query Store (#12925). */
                TimeSpan? readStarted = null;
                IDisposable? connection = null;
                try
                {
                    (connection, var read) = await open(databaseName, cancellationToken);
                    readStarted = Elapsed();
                    var found = await read(databaseName, planIds, SecondsLeft(), cancellationToken);
                    lock (gate)
                    {
                        if (found == null)
                        {
                            problems[databaseName] = "the database was not found on the monitored instance";
                            continue;
                        }

                        foreach (var (planId, planXml) in found)
                            plans[(databaseName, planId)] = planXml;
                    }
                }
                catch (Exception ex) when ((ex is OperationCanceledException || ex is SqlException) && cancellationToken.IsCancellationRequested)
                {
                    /* A cancel or timeout SqlClient raises as a SqlException while the deadline is spent is the budget too. The databases
                       not yet taken are named by the caller below. */
                    lock (gate)
                    {
                        problems[databaseName] = readStarted is null
                            ? "the budget ran out while the connection to this database was opening"
                            : "the budget ran out while this database was being read";

                        /* #12908: a database is slow only when its own read had half the budget or more. One that started late was cut
                           by the time the others took. */
                        var readUntil = Elapsed() is var now && now < budget ? now : budget;
                        if (readUntil - readStarted >= budget / 2)
                            slow.Add(databaseName);

                        if (ex is CutPlanReadException cut)
                        {
                            foreach (var (planId, planXml) in cut.Found)
                                plans[(databaseName, planId)] = planXml;
                        }
                    }
                    return;
                }
                catch (SqlException ex)
                {
                    lock (gate) problems[databaseName] = "the database could not be read (" + PerformanceMonitorLite.Mcp.McpQueryStoreLivePlans.Short(ex.Message) + ")";
                }
                finally
                {
                    connection?.Dispose();
                }
            }
        }

        await Task.WhenAll(Enumerable.Range(0, Math.Max(1, Math.Min(concurrency, databases.Count))).Select(WorkAsync));

        /* A worker that met the deadline stopped, and the databases it would have taken were never read. */
        for (var j = taken + 1; j < databases.Count; j++)
            problems[databases[j].Key] = "the budget ran out before this database was read";

        return new PerformanceMonitorLite.Mcp.LiveQueryStorePlans(plans, problems, slow);
    }

    private static async Task<IReadOnlyDictionary<long, string>?> ReadDatabasePlansAsync(
        SqlConnection connection, string databaseName, IReadOnlyList<long> planIds, int secondsLeft, CancellationToken cancellationToken)
    {
        var quotedDbName = await GetValidatedDatabaseNameAsync(connection, databaseName, secondsLeft, cancellationToken);
        if (quotedDbName == null)
            return null;

        var names = planIds.Select((_, i) => "@p" + i.ToString(System.Globalization.CultureInfo.InvariantCulture)).ToList();
        var query = $@"
EXECUTE {quotedDbName}.sys.sp_executesql
    N'
SELECT
    qsp.plan_id,
    query_plan = CONVERT(nvarchar(max), qsp.query_plan)
FROM sys.query_store_plan AS qsp
WHERE qsp.plan_id IN ({string.Join(", ", names)})
AND   qsp.query_plan IS NOT NULL
OPTION(RECOMPILE);',
    N'{string.Join(", ", names.Select(n => n + " bigint"))}',
    {string.Join(", ", names)};";

        using var command = new SqlCommand(query, connection) { CommandTimeout = secondsLeft };
        for (var i = 0; i < planIds.Count; i++)
            command.Parameters.Add(new SqlParameter(names[i], SqlDbType.BigInt) { Value = planIds[i] });

        return await CutPlanReadException.ReadRowsAsync(command, cancellationToken);
    }

    /// <summary>#13950: how many points the chart's note counts as read only in part, unrated ones included.</summary>
    internal static int QueryStorePartialCount(IEnumerable<QueryTrendPoint> points, DateTime endedByUtc) =>
        QueryStorePartialPoints.Count(points.Select(p => (p.CollectionTime, p.IntervalEnd, p.PartialCoveredSeconds)), endedByUtc);

    /// <summary>
    /// Query Store duration trend, each interval's work placed when it ran (#1841).
    /// <para>Rows are cumulative per-interval snapshots, deduped per interval and placed at
    /// <c>interval_start_time_utc</c>. Rows with no start stay un-deduped at collection_time. The two arms partition
    /// the rows.</para>
    /// <para>The first placed interval has NULL rates, not 0 (#3541, see <see cref="GetQueryDurationTrendAsync"/>).</para>
    /// <para>The rate divides by the interval's length from <c>interval_end_time_utc</c> (#4765), since Query Store stores
    /// no row for an idle interval. A row with no end falls back to LAG over <c>point_time</c> (#3540).</para>
    /// </summary>
    public async Task<List<QueryTrendPoint>> GetQueryStoreDurationTrendAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        /* #10959: the trend places a point by the interval's start, as the top read does, so its one-day collection floor moves down by the
           skew the probe measures for a server whose clock runs ahead of ours. The floor is a parameter after the database list. */
        var collectionFloor = await QueryStoreCollectionFloorAsync(serverId, startTime);

        /* #7256: a window that starts after the newest archived row reads the hot table alone. */
        return await ReadWindowSkippingEmptyArchiveAsync("query_store_stats", "collection_time", collectionFloor, ReadAsync, CancellationToken.None);

        async Task<List<QueryTrendPoint>> ReadAsync(string relation)
        {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var dbClause = BuildDbInClause(databaseNames, "database_name", 4, out var dbValues);
        var floorIndex = 4 + dbValues.Count;
        var reads = await ReadQueryStoreReadThroughAsync(connection, serverId, startTime, endTime);
        var readThroughSql = ReadThroughSql(reads, floorIndex + 1, out var readThroughValues);
        var nowIndex = floorIndex + 1 + readThroughValues.Count;
        var holesSql = HolesSql(await ReadQueryStoreHolesAsync(connection, serverId, startTime, endTime, databaseNames), nowIndex + 1, out var holeValues);
        /* A run leaves the running interval out when it read it less than RefreshEvery before, and stores no row for a quiet database. The database's stamp
           says when the last run that read it began. One without a stamp, such as one read from a replica, was read at most RefreshEvery before the last run. */
        var readsThroughSql = reads.Known
            ? string.Create(CultureInfo.InvariantCulture, $"GREATEST(snapshot_time, open_read, last_read - INTERVAL '{QueryStoreOpenIntervalState.RefreshEvery.TotalMinutes} minutes')")
            : "GREATEST(snapshot_time, open_read)";
        /* #13927: no run read the end of an interval in a hole, so only the last read before the hole counts. One that ended after a hole was read after its
           end, but without the plans that last ran in the hole, so it is marked and rated over its whole length. So is one that holds a part of another
           database's hole, because that database can have no row in the point. */
        var coveredThroughSql = string.Create(CultureInfo.InvariantCulture,
            $"CASE WHEN hole_from IS NOT NULL THEN GREATEST(snapshot_time, hole_from - INTERVAL '{QueryStoreOpenIntervalState.RefreshEvery.TotalMinutes} minutes') ELSE {readsThroughSql} END");

        command.CommandText = @"
WITH placed AS
(
    -- Arm 1 (#1841 tier 2) — rows carrying the interval identity. Dedup to the interval's FINAL
    -- cumulative snapshot, then place it at interval_start_time_utc: the hour the work ran, not the
    -- cycle that last fetched it. Both halves are needed; see the method remarks for why dedup alone
    -- collapses this series and placement alone leaves it inflated.
    SELECT
        database_name,
        interval_start_time_utc AS point_time,
        interval_end_time_utc,
        execution_count,
        avg_duration_us,
        snapshot_time
    FROM
    (
        SELECT
            database_name,
            interval_start_time_utc,
            interval_end_time_utc,
            execution_count,
            avg_duration_us,
            collection_time AS snapshot_time,
            ROW_NUMBER() OVER
            (
                PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
                ORDER BY collection_time DESC, execution_count DESC
            ) AS rn
        FROM v_query_store_stats
        WHERE server_id = $1
        -- Windowed on the column this arm PLACES its points at (#1892), which inside the IS NOT NULL guard
        -- below is what COALESCE(interval_start_time_utc, collection_time) resolves to anyway. Filtering on
        -- collection_time here put a point outside the range the caller asked for, and dropped the range's
        -- final interval because its closing fetch had not happened yet.
        -- #13035: an interval that started before $2 and ends after it belongs to the answer. The one-day bound
        -- is the longest INTERVAL_LENGTH_MINUTES, and a row that stored no end counts from its start.
        AND   interval_start_time_utc >= $2 - INTERVAL '1 day'
        AND   (interval_start_time_utc >= $2 OR interval_end_time_utc > $2)
        AND   interval_start_time_utc < $3
        -- Pruning bounds only; see the slicer above for why the floor is free and why the ceiling is a
        -- month rather than tight.
        AND   collection_time >= $" + floorIndex + @"
        AND   collection_time <= $3 + INTERVAL '30 days'
        AND   interval_start_time_utc IS NOT NULL" + dbClause + @"
    ) identified
    WHERE rn = 1

    UNION ALL

    -- Arm 2 — rows collected before tier 2. No interval start exists and none can be reconstructed, so
    -- these keep the pre-tier-2 treatment byte for byte: un-deduped, placed at collection_time, still
    -- overstating. The split is on IS NULL / IS NOT NULL, so the two arms partition the rows exactly —
    -- nothing is counted twice and nothing is dropped. The end is stated NULL: a row placed at its
    -- collection time is not measured from an interval start, so it keeps the gap to the previous point
    -- below (#4765).
    SELECT
        database_name,
        collection_time AS point_time,
        CAST(NULL AS TIMESTAMP) AS interval_end_time_utc,
        execution_count,
        avg_duration_us,
        CAST(NULL AS TIMESTAMP) AS snapshot_time
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time < $3
    AND   interval_start_time_utc IS NULL" + dbClause + @"
),
open_reads AS MATERIALIZED
(
    -- Per database, the start of the last run that read its running interval, on the clock of collection_time. The collector reads a value that is
    -- no unix time, or a later one than now, as no stamp, and so does this.
    SELECT
        substr(state_key, " + (QueryStoreOpenIntervalState.WatermarkKeyPrefix.Length + 1).ToString(CultureInfo.InvariantCulture) + @") AS name,
        CASE WHEN TRY_CAST(state_value AS BIGINT) BETWEEN 1 AND CAST($" + nowIndex + @" AS BIGINT) THEN make_timestamp(TRY_CAST(state_value AS BIGINT) * 1000000) END AS began
    FROM collector_state
    WHERE server_id = $1
    AND   collector_name = '" + QueryStoreOpenIntervalState.StateCollectorName + @"'
    AND   starts_with(state_key, '" + QueryStoreOpenIntervalState.WatermarkKeyPrefix + @"')
),
holes AS MATERIALIZED
(
    " + holesSql + @"
),
per_database AS
(
    -- #13895: one row per point, database and interval length. Each database is rated over its own time: the covered time when open, its
    -- interval when whole. Its totals are scaled from that time to the point's longest interval, so the sums below over interval_seconds
    -- are the sum of the databases' rates.
    SELECT
        point_time,
        interval_end_time_utc,
        executions AS stored_executions,
        CASE WHEN rated_seconds > 0 AND rated_seconds <> longest_seconds THEN duration_ms * longest_seconds / rated_seconds ELSE duration_ms END AS duration_ms,
        CASE WHEN rated_seconds > 0 AND rated_seconds <> longest_seconds THEN executions * longest_seconds / rated_seconds ELSE executions END AS executions,
        CASE WHEN covered_seconds < own_seconds OR reaches_hole THEN rated_seconds END AS open_covered_seconds
    FROM
    (
        SELECT
            *,
            CASE WHEN covered_seconds < own_seconds THEN covered_seconds ELSE own_seconds END AS rated_seconds,
            MAX(own_seconds) OVER (PARTITION BY point_time) AS longest_seconds
        FROM
        (
            SELECT
                point_time,
                interval_end_time_utc,
                duration_ms,
                executions,
                reaches_hole,
                extract(epoch FROM (date_trunc('second', interval_end_time_utc) - date_trunc('second', point_time))) AS own_seconds,
                -- NULL for an interval that was read after its end.
                CASE WHEN hole_from IS NOT NULL OR interval_end_time_utc > GREATEST(last_read, open_read)
                     THEN extract(epoch FROM (date_trunc('second', " + coveredThroughSql + @") - date_trunc('second', point_time)))
                END AS covered_seconds
            FROM
            (
                SELECT
                    g.*,
                    " + readThroughSql + @" AS last_read,
                    COALESCE(o.began, TIMESTAMP '1970-01-01') AS open_read,
                    (
                        SELECT MAX(h.from_time)
                        FROM holes AS h
                        WHERE h.name = g.database_name
                        AND   g.interval_end_time_utc > h.from_time
                        AND   g.interval_end_time_utc <= h.to_time
                    ) AS hole_from,
                    EXISTS
                    (
                        SELECT 1
                        FROM holes AS h
                        WHERE g.point_time < h.to_time
                        AND   g.interval_end_time_utc > h.mark_from
                    ) AS reaches_hole
                FROM
                (
                    SELECT
                        point_time,
                        database_name,
                        interval_end_time_utc,
                        MAX(snapshot_time) AS snapshot_time,
                        SUM(execution_count * avg_duration_us / 1000.0) AS duration_ms,
                        SUM(execution_count) AS executions
                    FROM placed
                    GROUP BY point_time, database_name, interval_end_time_utc
                ) AS g
                LEFT JOIN open_reads AS o ON o.name = g.database_name
            ) AS r
        ) AS d
    ) AS w
),
raw AS
(
    SELECT
        point_time,
        SUM(duration_ms) AS total_duration_ms,
        SUM(executions) AS total_executions,
        SUM(stored_executions) AS stored_executions,
        -- #11187: the interval's stored end, null for a point whose rows stored none (arm 2, or collected before the column). The latest end when databases sharing the start differ in interval length (#11192).
        MAX(interval_end_time_utc) AS interval_end,
        -- #4765: the interval's OWN length, its stored end less its start. Query Store stores no row for an
        -- interval with no executions, so the gap to the previous stored point is the interval's length PLUS
        -- every quiet interval before it. Only a point whose rows stored no end (collected before the column)
        -- keeps that gap, as sample_interval_seconds does (#3540).
        COALESCE(extract(epoch FROM (date_trunc('second', MAX(interval_end_time_utc)) - date_trunc('second', point_time))), extract(epoch FROM (date_trunc('second', point_time) - date_trunc('second', LAG(point_time) OVER (ORDER BY point_time))))) AS interval_seconds,
        -- #13895: the shortest covered time of the databases whose interval was not read after its end or that holds a part of a skipped range (#13927). NULL when there is none.
        MIN(open_covered_seconds) AS open_covered_seconds
    FROM per_database
    GROUP BY point_time
),
rated AS
(
    -- #8575: a rate over under 60 seconds is noise. One open database under that leaves the point unrated (NULL, so no rate below),
    -- because a rate without that database's work would look complete.
    SELECT
        point_time,
        total_duration_ms,
        total_executions,
        stored_executions,
        interval_end,
        CASE WHEN open_covered_seconds IS NULL OR open_covered_seconds >= 60 THEN interval_seconds END AS interval_seconds,
        open_covered_seconds AS covered_seconds
    FROM raw
)
SELECT
    point_time AS collection_time,
    /* No ELSE: the first placed interval of a row with no stored end has a NULL LAG and an unknowable rate, so
       the rate is NULL — never a fabricated 0 (#3541 A12). */
    CASE WHEN interval_seconds > 0 THEN total_duration_ms / interval_seconds END AS duration_ms_per_second,
    CASE WHEN interval_seconds > 0 THEN CAST(total_executions AS DOUBLE PRECISION) / interval_seconds END AS executions_per_second,
    /* #8073: the interval's stored executions, a count the store holds whether or not the interval's length is knowable. */
    CAST(stored_executions AS BIGINT) AS execution_count,
    /* #8575: the shortest time a partial interval's rates cover, null on any other. */
    covered_seconds,
    /* #11187: the interval's stored end, so a consumer need not guess the span from the gap to the next point. */
    interval_end
FROM rated
ORDER BY point_time";

        command.CommandText = SwapArchiveView(command.CommandText, "query_store_stats", relation);
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        command.Parameters.Add(new DuckDBParameter { Value = collectionFloor });
        foreach (var value in readThroughValues)
            command.Parameters.Add(new DuckDBParameter { Value = value });
        command.Parameters.Add(new DuckDBParameter { Value = DateTimeOffset.UtcNow.ToUnixTimeSeconds() });
        foreach (var value in holeValues)
            command.Parameters.Add(new DuckDBParameter { Value = value });

        var items = new List<QueryTrendPoint>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            /* NULL stays NULL (#3541 A12) — see GetQueryDurationTrendAsync. The count is the interval's own and is
               there either way (#8073). */
            items.Add(new QueryTrendPoint
            {
                CollectionTime = reader.GetDateTime(0),
                Value = reader.IsDBNull(1) ? null : ToDouble(reader.GetValue(1)),
                ExecutionCount = reader.IsDBNull(3) ? null : ToInt64(reader.GetValue(3)),
                ExecutionsPerSecond = reader.IsDBNull(2) ? null : ToDouble(reader.GetValue(2)),
                /* #8575: a partial interval's covered seconds; null on any other. */
                PartialCoveredSeconds = reader.IsDBNull(4) ? null : ToDouble(reader.GetValue(4)),
                /* #11187: the interval's stored end, the statement's last column; null where the point stored none. */
                IntervalEnd = reader.IsDBNull(5) ? null : reader.GetDateTime(5)
            });
        }
        return items;
    }
        }
}

public class QueryStoreRow
{
    /// <summary>#5993: the row's query tag as a path ("Parent / Child"), or null. Set from the map after the read; the grid shows it.</summary>
    public string? QueryTag { get; set; }

    /// <summary>#5993: the row carries a key the "Assign query tag..." menu item can bind.</summary>
    public bool CanAssignQueryTag => Helpers.QueryTagGrid.TargetOf(this) != null;

    /// <summary>Gates "Get Actual Plan (re-run)" — see <see cref="QuerySnapshotRow.CanGetActualPlan"/>.</summary>
    public bool CanGetActualPlan => !string.IsNullOrEmpty(QueryText);

    public string DatabaseName { get; set; } = "";
    public long QueryId { get; set; }
    public long PlanId { get; set; }

    /// <summary>
    /// The replica role SQL Server 2022+ attributes the runtime stats to ('Primary', 'Secondary', 'Geo Secondary', 'Geo HA Secondary'),
    /// a GROUP BY key so an AG's shared Query Store does not blend replicas. NULL or blank means unattributed, and is not coalesced.
    /// </summary>
    public string? ReplicaRole { get; set; }
    public string QueryHash { get; set; } = "";
    public string QueryText { get; set; } = "";
    public string ModuleName { get; set; } = "";
    public long TotalExecutions { get; set; }
    public double AvgDurationMs { get; set; }
    public double AvgCpuTimeMs { get; set; }
    public double AvgLogicalReads { get; set; }
    public double AvgLogicalWrites { get; set; }
    public double AvgPhysicalReads { get; set; }
    public double AvgRowcount { get; set; }
    public long MinDop { get; set; }
    public long MaxDop { get; set; }
    public DateTime? LastExecutionTime { get; set; }
    public string QueryPlanHash { get; set; } = "";
    public bool IsForcedPlan { get; set; }
    public string PlanForcingType { get; set; } = "";
    public string ExecutionTypeDesc { get; set; } = "";
    public DateTime? FirstExecutionTime { get; set; }
    public double AvgClrTimeMs { get; set; }
    public double? AvgTempdbSpaceUsed { get; set; }
    public double? AvgLogBytesUsed { get; set; }
    public string PlanType { get; set; } = "";
    public long ForceFailureCount { get; set; }
    public string LastForceFailureReason { get; set; } = "";
    public int CompatibilityLevel { get; set; }
    // Min/max variants + memory-grant + num-physical-io-reads families, for parity with the Dashboard QS grid.
    // Duration/CPU/CLR are in ms (converted from us in SQL); reads/writes/rows/tempdb pages are raw;
    // log bytes are raw bytes; memory grant is converted pages->MB in SQL.
    public double MinDurationMs { get; set; }
    public double MaxDurationMs { get; set; }
    public double MinCpuTimeMs { get; set; }
    public double MaxCpuTimeMs { get; set; }
    public double MinLogicalReads { get; set; }
    public double MaxLogicalReads { get; set; }
    public double MinLogicalWrites { get; set; }
    public double MaxLogicalWrites { get; set; }
    public double MinPhysicalReads { get; set; }
    public double MaxPhysicalReads { get; set; }
    public double MinClrTimeMs { get; set; }
    public double MaxClrTimeMs { get; set; }
    public double MinRowcount { get; set; }
    public double MaxRowcount { get; set; }
    public double? MinLogBytesUsed { get; set; }
    public double? MaxLogBytesUsed { get; set; }
    public double? MinTempdbSpaceUsed { get; set; }
    public double? MaxTempdbSpaceUsed { get; set; }
    public double AvgMemoryMb { get; set; }
    public double MinMemoryMb { get; set; }
    public double MaxMemoryMb { get; set; }
    public double? AvgNumPhysicalIoReads { get; set; }
    public double? MinNumPhysicalIoReads { get; set; }
    public double? MaxNumPhysicalIoReads { get; set; }
    /// <summary>
    /// Whether the row's plan can be asked for: it names a plan. The grid's read carries no plan text, so the inline View
    /// button fetches the plan from the monitored server's Query Store by this plan id when it is clicked.
    /// </summary>
    public bool HasQueryPlan => PlanId > 0;
    public string FirstExecutionTimeLocal => ServerTimeHelper.FormatServerTime(FirstExecutionTime);
    public string LastExecutionTimeLocal => ServerTimeHelper.FormatServerTime(LastExecutionTime);
    public double TotalCpuMs => TotalExecutions * AvgCpuTimeMs;
    public double TotalDurationMs => TotalExecutions * AvgDurationMs;
}

public class QueryStoreHistoryRow
{
    public DateTime CollectionTime { get; set; }
    public long ExecutionCount { get; set; }
    public double AvgDurationMs { get; set; }
    public double AvgCpuTimeMs { get; set; }
    public double AvgLogicalReads { get; set; }
    public double AvgLogicalWrites { get; set; }
    public double AvgPhysicalReads { get; set; }
    public double AvgRowcount { get; set; }
    public DateTime? LastExecutionTime { get; set; }
    public long MinDop { get; set; }
    public long MaxDop { get; set; }

    // Execution type (Regular / Aborted / Exception)
    public string ExecutionTypeDesc { get; set; } = "";

    // First execution time in the interval
    public DateTime? FirstExecutionTime { get; set; }

    // Module (proc/function) the query came from
    public string ModuleName { get; set; } = "";

    // Number of physical IO reads (avg/min/max)
    public double? AvgNumPhysicalReads { get; set; }
    public double? MinNumPhysicalReads { get; set; }
    public double? MaxNumPhysicalReads { get; set; }

    // CLR time, already converted to ms in SQL (avg/min/max)
    public double AvgClrTimeMs { get; set; }
    public double MinClrTimeMs { get; set; }
    public double MaxClrTimeMs { get; set; }

    // Log bytes used, already converted to MB in SQL (avg/min/max)
    public double? AvgLogMb { get; set; }
    public double? MinLogMb { get; set; }
    public double? MaxLogMb { get; set; }

    // Per-plan identity + min/max spreads + memory/tempdb + plan-forcing metadata,
    // for parity with the Dashboard Query Store drilldown (QueryExecutionHistoryWindow).
    public long PlanId { get; set; }
    public double MinDurationMs { get; set; }
    public double MaxDurationMs { get; set; }
    public double MinCpuTimeMs { get; set; }
    public double MaxCpuTimeMs { get; set; }
    public double MinLogicalReads { get; set; }
    public double MaxLogicalReads { get; set; }
    public double MinLogicalWrites { get; set; }
    public double MaxLogicalWrites { get; set; }
    public double MinPhysicalReads { get; set; }
    public double MaxPhysicalReads { get; set; }
    public double MinRowcount { get; set; }
    public double MaxRowcount { get; set; }
    public double AvgMemoryMb { get; set; }
    public double MinMemoryMb { get; set; }
    public double MaxMemoryMb { get; set; }
    public double? AvgTempdbMb { get; set; }
    public double? MinTempdbMb { get; set; }
    public double? MaxTempdbMb { get; set; }
    public string PlanType { get; set; } = "";
    public bool IsForcedPlan { get; set; }
    public long ForceFailureCount { get; set; }
    public string LastForceFailureReason { get; set; } = "";
    public string PlanForcingType { get; set; } = "";
    public int CompatibilityLevel { get; set; }
    public string QueryHash { get; set; } = "";
    public string QueryPlanHash { get; set; } = "";

    // The rest of the interval identity, beside plan_id / first_execution_time / execution_type_desc above (#5306).
    // Not shown in the grid: LatestPerInterval keys on them. NULL on rows collected before the columns existed
    // (runtime_stats_interval_id, #1841 tier 2) and, for replica_role, off an availability group.
    public long? RuntimeStatsIntervalId { get; set; }
    public string? ReplicaRole { get; set; }

    public double TotalDurationMs => ExecutionCount * AvgDurationMs;
    public double TotalCpuMs => ExecutionCount * AvgCpuTimeMs;

    /// <summary>
    /// #5306: the newest snapshot of each Query Store interval among <paramref name="rows"/>. query_store_stats rows are cumulative per
    /// interval, so summing the history grid's rows counts an interval about N times. The input is not changed.
    /// <para>The key and the survivor order are the aggregate reads' (#1841, #1907): the greatest collection_time, then the greatest
    /// execution_count. NULL key parts match each other.</para>
    /// </summary>
    public static IReadOnlyList<QueryStoreHistoryRow> LatestPerInterval(IEnumerable<QueryStoreHistoryRow> rows) =>
        rows
            .GroupBy(r => (r.PlanId, r.RuntimeStatsIntervalId, r.FirstExecutionTime, r.ExecutionTypeDesc, r.ReplicaRole))
            .Select(interval => interval
                .OrderByDescending(r => r.CollectionTime)
                .ThenByDescending(r => r.ExecutionCount)
                .First())
            .ToList();

    /// <summary>
    /// #5306: the executions of <paramref name="rows"/>, counting each interval once at its latest snapshot (<see cref="LatestPerInterval"/>).
    /// </summary>
    public static long TotalExecutions(IEnumerable<QueryStoreHistoryRow> rows) =>
        LatestPerInterval(rows).Sum(r => r.ExecutionCount);

    /// <summary>
    /// The zone the window that shows this row draws its chart in (#4766). The window sets it on every row it loads, so the
    /// <see cref="CollectionTimeLocal"/>, <see cref="FirstExecutionTimeLocal"/> and <see cref="LastExecutionTimeLocal"/> text uses it and not
    /// the selected tab's zone. Null on a row no window set, which uses <see cref="ServerTimeHelper.FormatServerTime(DateTime?, string)"/>. Not bound in any grid.
    /// </summary>
    public Func<TimeZoneInfo>? Zone { get; set; }
    public string CollectionTimeLocal => Worded(Zone, CollectionTime);
    public string FirstExecutionTimeLocal => Worded(Zone, FirstExecutionTime);
    public string LastExecutionTimeLocal => Worded(Zone, LastExecutionTime);

    /// <summary>Words a naive-UTC instant in <see cref="Zone"/> when the window set one, else on the selected tab's clock.</summary>
    private static string Worded(Func<TimeZoneInfo>? zone, DateTime? naiveUtc) =>
        naiveUtc is not { } instant ? ""
        : zone is null ? ServerTimeHelper.FormatServerTime(instant)
        : DisplayZone.Format(instant, zone(), "yyyy-MM-dd HH:mm:ss");
}
