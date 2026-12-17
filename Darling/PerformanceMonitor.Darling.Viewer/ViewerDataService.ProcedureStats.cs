/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// One Top-Procedures-by-Duration grid row — the viewer copy of Lite's <c>ProcedureStatsRow</c>
/// (LocalDataService.QueryStats.cs). A (database, schema, object) group's summed deltas + min/max
/// spreads over the window. <see cref="FullName"/> composes schema.object like Lite;
/// <see cref="CachedTime"/>/<see cref="LastExecutionTime"/> are the server's local wall clock
/// (dm_exec_procedure_stats), shown raw. Procedure stats carry no DOP / rows columns (the DMV does
/// not expose them), matching Lite's row.
/// </summary>
public sealed class ViewerProcedureStatsRow : QueryTagRowBase
{
    public string DatabaseName { get; set; } = "";
    /// <summary>#7725: true for a row from a database the server no longer lists. The ranking puts the databases the server still lists
    /// first and fills what the limit leaves from the dropped ones, which carry this mark.</summary>
    public bool IsDropped { get; set; }
    /// <summary>#7725: what the grid's database cell shows: the name, with " (dropped)" after a database the server no longer lists.</summary>
    public string DatabaseDisplay => DroppedDatabaseMark.Display(DatabaseName, IsDropped);
    public string SchemaName { get; set; } = "";
    public string ObjectName { get; set; } = "";
    public string ObjectType { get; set; } = "";
    public long TotalExecutions { get; set; }
    public long TotalCpuUs { get; set; }
    public long TotalElapsedUs { get; set; }
    public long? TotalLogicalReads { get; set; }
    public long? TotalLogicalWrites { get; set; }
    public long? TotalPhysicalReads { get; set; }
    /* #5329: null on the hourly route. The rollup keeps min/max of per-collection deltas (sums over many
       executions), not the per-execution extremes the raw route reads, so showing them would be a wrong number. */
    public long? MinWorkerTimeUs { get; set; }
    public long? MaxWorkerTimeUs { get; set; }
    public long? MinElapsedTimeUs { get; set; }
    public long? MaxElapsedTimeUs { get; set; }
    public long? MinLogicalReads { get; set; }
    public long? MaxLogicalReads { get; set; }
    public long? MinPhysicalReads { get; set; }
    public long? MaxPhysicalReads { get; set; }
    public long? MinLogicalWrites { get; set; }
    public long? MaxLogicalWrites { get; set; }
    public long? TotalSpills { get; set; }
    public double? AvgSpills { get; set; }
    public long? MinSpills { get; set; }
    public long? MaxSpills { get; set; }
    public DateTime? CachedTime { get; set; }
    public DateTime? LastExecutionTime { get; set; }
    public string SqlHandle { get; set; } = "";
    public string PlanHandle { get; set; } = "";
    /// <summary>Whether the collector stored an execution plan for this object in the window — gates the
    /// grid's per-row "Query Plan" Download button (mirrors Lite's Top Procedures HasQueryPlan gating).</summary>
    public bool HasQueryPlan { get; set; }

    /// <summary>True when this row carries a plan_handle — gates the grid's "Fetch Live Plan" context item.</summary>
    public bool HasLivePlanHandle => !string.IsNullOrEmpty(PlanHandle);
    public string FullName => string.IsNullOrEmpty(SchemaName) ? ObjectName : $"{SchemaName}.{ObjectName}";
    public double TotalCpuMs => TotalCpuUs / 1000.0;
    public double TotalElapsedMs => TotalElapsedUs / 1000.0;
    public double AvgCpuMs => TotalExecutions > 0 ? TotalCpuMs / TotalExecutions : 0;
    public double AvgElapsedMs => TotalExecutions > 0 ? TotalElapsedMs / TotalExecutions : 0;
    public double? AvgReads => TotalLogicalReads is null ? null : TotalExecutions > 0 ? (double)TotalLogicalReads.Value / TotalExecutions : 0;
    public double? MinCpuMs => MinWorkerTimeUs is null ? null : MinWorkerTimeUs / 1000.0;
    public double? MaxCpuMs => MaxWorkerTimeUs is null ? null : MaxWorkerTimeUs / 1000.0;
    public double? MinElapsedMs => MinElapsedTimeUs is null ? null : MinElapsedTimeUs / 1000.0;
    public double? MaxElapsedMs => MaxElapsedTimeUs is null ? null : MaxElapsedTimeUs / 1000.0;
    public string CachedTimeFormatted => ViewerDataService.FormatServerClock(CachedTime);
    public string LastExecutionTimeLocal => ViewerDataService.FormatServerClock(LastExecutionTime);
}

public sealed partial class ViewerDataService
{
    /// <summary>
    /// The Top-Procedures-by-Duration read — Lite's <c>GetTopProceduresByCpuAsync</c> ported to Postgres
    /// against the base <c>procedure_stats</c> table (there is no <c>v_procedure_stats</c> view; the
    /// existing viewer reads use base tables anyway). Group by (database, schema, object, type), sum the
    /// deltas + carry min/max spreads, rank by summed <c>delta_elapsed_time</c> descending (Lite's grid
    /// default), and cap at top — no LATERAL / WAITFOR trim (procedures aren't ad-hoc text). Viewer
    /// deviations: summed bigints CAST back to bigint for GetInt64; Lite's staleness filter +
    /// utcOffsetMinutes param dropped.
    /// $1 server_id, $2 window start, $3 window end (naive UTC), $4 top, $5 the databases chosen (NULL is every one),
    /// $6 the databases the server dropped (#6651, NULL leaves out none).
    /// </summary>
    public const string TopProceduresSql = """
        SELECT
            database_name,
            schema_name,
            object_name,
            object_type,
            CAST(SUM(delta_execution_count) AS bigint) AS total_executions,
            CAST(SUM(delta_worker_time) AS bigint) AS total_cpu_us,
            CAST(SUM(delta_elapsed_time) AS bigint) AS total_elapsed_us,
            CAST(SUM(delta_logical_reads) AS bigint) AS total_reads,
            CAST(SUM(delta_logical_writes) AS bigint) AS total_writes,
            CAST(SUM(delta_physical_reads) AS bigint) AS total_physical_reads,
            MIN(min_worker_time) AS min_worker_time,
            MAX(max_worker_time) AS max_worker_time,
            MIN(min_elapsed_time) AS min_elapsed_time,
            MAX(max_elapsed_time) AS max_elapsed_time,
            MIN(min_logical_reads) AS min_logical_reads,
            MAX(max_logical_reads) AS max_logical_reads,
            MIN(min_physical_reads) AS min_physical_reads,
            MAX(max_physical_reads) AS max_physical_reads,
            MIN(min_logical_writes) AS min_logical_writes,
            MAX(max_logical_writes) AS max_logical_writes,
            CAST(SUM(delta_spills) AS bigint) AS total_spills,
            MIN(min_spills) AS min_spills,
            MAX(max_spills) AS max_spills,
            MAX(cached_time) AS cached_time,
            MAX(last_execution_time) AS last_execution_time,
            MAX(sql_handle) AS sql_handle,
            MAX(plan_handle) AS plan_handle,
            CAST(SUM(delta_spills) AS double precision) / NULLIF(SUM(delta_execution_count), 0) AS avg_spills,
            /* Whether the monitored server had a plan for this object anywhere in the window — gates the
               grid's per-row "Query Plan" Download button, matching what GetProcedureStatsPlanXmlAsync can
               fetch. A digest is enough to answer it: since #1767 the plan itself lives in query_plan_dim and
               the row carries only the key, so joining the dimension just to prove presence would buy nothing
               this test cannot see from the fact row.

               The third term is the capped rows (#3392), and it needs no cap literal to find them: DATALENGTH
               of a NULL plan is NULL, so a non-null query_plan_xml_bytes means a plan existed, and a row with
               a size but neither an inline plan nor a digest is one the size cap declined. A module-grain plan
               is the shape most likely to be one. */
            bool_or(query_plan_xml IS NOT NULL OR query_plan_digest IS NOT NULL OR query_plan_xml_bytes IS NOT NULL) AS has_query_plan
        FROM procedure_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   ($5::text[] IS NULL OR database_name = ANY($5))
        AND   ($6::text[] IS NULL OR database_name IS NULL OR database_name <> ALL($6))
        /*TAG:object:database_name,schema_name,object_name*/
        GROUP BY database_name, schema_name, object_name, object_type
        HAVING SUM(delta_execution_count) > 0 OR SUM(delta_elapsed_time) > 0
        ORDER BY SUM(delta_elapsed_time) DESC
        LIMIT $4
        """;

    /// <summary>
    /// The top procedure-stats groups for one server over [<paramref name="startUtc"/>,
    /// <paramref name="endUtc"/>], pre-sorted by total elapsed time descending (the grid's default sort).
    ///
    /// <para>#4231 stage 3b: routes to Raw or the hourly rollup exactly as the MCP reader's
    /// <c>DarlingDataReader.GetTopProceduresByCpuRoutedAsync</c> does — the tier decided over
    /// <see cref="RollupCoverage.For"/>'s legacy pair, Daily clamped to Hourly (#4231).
    /// An hourly-routed page carries only what the rollup has: <c>object_type</c>/<c>sql_handle</c>/
    /// <c>plan_handle</c> are empty, and the reads/writes/physical-reads/spills columns the rollup keeps no copy of are
    /// NULL on the row (#5329), so the grid shows them blank instead of a false 0 — the same disclosure the MCP
    /// payload's <c>tier_used</c>/<c>precision_note</c> make (null, never 0). When the io hourly rollup (<see cref="IoHourlyCoversWindow"/>) reaches the window's start, the page reads it instead and fills logical reads, physical reads and logical writes from its sums (#5329). An hourly-routed page
    /// also stops BEFORE <paramref name="endUtc"/> (a bucket is stamped at its start, so an end on the hour
    /// does not add the hour that begins there). Use
    /// <see cref="GetTopProceduresByCpuTierAsync"/> to also learn which tier answered.</para>
    /// </summary>
    public async Task<List<ViewerProcedureStatsRow>> GetTopProceduresByCpuAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int top = TopQueriesPageSize, IReadOnlyList<string>? databaseNames = null, QueryTagFilter? tags = null, CancellationToken cancellationToken = default)
    {
        var (rows, _) = await GetTopProceduresByCpuTierAsync(serverId, startUtc, endUtc, top, databaseNames, tags, cancellationToken);
        return rows;
    }

    /// <summary>#4231 stage 3b: <see cref="GetTopProceduresByCpuAsync"/>'s routed form, also returning which
    /// tier answered ("raw" or "hourly") — the Queries-tab header suffix reads this.</summary>
    public async Task<(List<ViewerProcedureStatsRow> Rows, string Tier)> GetTopProceduresByCpuTierAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int top = TopQueriesPageSize, IReadOnlyList<string>? databaseNames = null, QueryTagFilter? tags = null, CancellationToken cancellationToken = default)
    {
        var read = await GetTopProceduresByCpuRoutedAsync(serverId, startUtc, endUtc, top, databaseNames, tags, cancellationToken);
        return (read.Rows, read.Tier);
    }

    /// <summary>#5329: <see cref="GetTopProceduresByCpuTierAsync"/> with the window's real edges (see
    /// <see cref="GetTopQueriesByCpuRoutedAsync"/>).</summary>
    public async Task<ViewerRoutedRead<ViewerProcedureStatsRow>> GetTopProceduresByCpuRoutedAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int top = TopQueriesPageSize, IReadOnlyList<string>? databaseNames = null, QueryTagFilter? tags = null, CancellationToken cancellationToken = default)
    {
        var read = await GetTopProceduresByCpuRoutedUntaggedAsync(serverId, startUtc, endUtc, top, databaseNames, tags, cancellationToken);
        await LabelObjectTagsAsync(serverId, read.Rows, cancellationToken);
        return read;
    }

    /// <summary>#10111: the tier the Top Procedures grid reads for a window starting at <paramref name="startUtc"/>, as of
    /// <paramref name="now"/>: Raw or Hourly (the Daily route is clamped to Hourly, as the MCP reader's twin does), decided over
    /// the store's rollup availability and coverage. The grid and the slicer above it both ask here, so the strip never reads a
    /// tier the grid below it did not (<see cref="ResolveQueryStatsTierAsync"/> is the Top Queries twin).</summary>
    internal async Task<(RollupAvailability Rollups, RollupCoverage Coverage, RetentionTier Tier)> ResolveProcedureStatsTierAsync(
        DateTime now, DateTime startUtc, CancellationToken cancellationToken)
    {
        var (rollups, coverage) = await GetRollupAvailabilityAsync(cancellationToken);
        var routedTier = RetentionTierRouter.Resolve(
            now, startUtc, rollups.ProcedureGrainHourly, dailyAvailable: false,
            coverage.For(TimescaleSupport.ProcedureStatsHourlyView, TimescaleSupport.ProcedureStatsDailyView));
        if (routedTier == RetentionTier.Daily)
        {
            routedTier = RetentionTier.Hourly;
        }

        return (rollups, coverage, routedTier);
    }

    private async Task<ViewerRoutedRead<ViewerProcedureStatsRow>> GetTopProceduresByCpuRoutedUntaggedAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int top, IReadOnlyList<string>? databaseNames, QueryTagFilter? tags, CancellationToken cancellationToken)
    {
        /* #6651 (#5633 item 4): with no database chosen the ranking leaves out the databases the server dropped, the way
           get_top_procedures_by_cpu does (CurrentDatabaseScope.NarrowAsync, the one rule the service and the web share). The exclusion
           is in the statement ($6), so the rank's LIMIT is not filled by a dropped database; a database the user names is read as asked;
           an unknown set (no recent snapshot) leaves out nothing. A custom range that ended in the past is anchored at its end, as the
           MCP tool's as_of read is, so a database dropped since still ranks for a window it existed in. */
        var now = DateTime.UtcNow;
        var databases = await CurrentDatabaseScope.NarrowAsync(
            _dataSource, serverId, DatabaseFilter.Of(databaseNames), nowUtc: now, asOfUtc: endUtc < now ? endUtc : null,
            windowStartUtc: startUtc, logger: ViewerStoreLogger.Instance, cancellationToken: cancellationToken);
        var leftOut = DatabasesLeftOut.Distinct(databases.ExcludedNames);

        var (rollups, coverage, routedTier) = await ResolveProcedureStatsTierAsync(now, startUtc, cancellationToken);

        ViewerRoutedRead<ViewerProcedureStatsRow> read;
        if (routedTier == RetentionTier.Hourly)
        {
            var hourly = await GetTopProceduresByCpuHourlyAsync(rollups, coverage, serverId, startUtc, endUtc, top, databaseNames, databases, tags, cancellationToken);
            read = hourly with { LeftOutDatabases = leftOut };
        }
        else
        {
            read = new ViewerRoutedRead<ViewerProcedureStatsRow>(
                await GetTopProceduresByCpuRawAsync(serverId, startUtc, endUtc, top, databaseNames, databases, tags, cancellationToken, rollups, coverage), "raw", null,
                LeftOutDatabases: leftOut);
        }

        /* #7725: the databases the server still lists rank first, as above. What the limit leaves is filled from the left-out databases,
           ranked the same way and marked IsDropped (the grid shows "(dropped)"), so a dropped database's rows never push out a listed row
           and the grid is not empty while the work is on record. The banner then names only the databases with no row in the grid. */
        if (leftOut is { Count: > 0 } && read.Rows.Count < top)
        {
            var fillTop = top - read.Rows.Count;
            var leftOutNames = leftOut.ToList();
            var fill = routedTier == RetentionTier.Hourly
                ? (await GetTopProceduresByCpuHourlyAsync(rollups, coverage, serverId, startUtc, endUtc, fillTop, leftOutNames, DatabaseFilter.All, tags, cancellationToken)).Rows
                : await GetTopProceduresByCpuRawAsync(serverId, startUtc, endUtc, fillTop, leftOutNames, DatabaseFilter.All, tags, cancellationToken, rollups, coverage);
            if (fill.Count > 0)
            {
                foreach (var row in fill)
                {
                    row.IsDropped = true;
                }

                var withRows = new HashSet<string>(fill.Select(row => row.DatabaseName), StringComparer.Ordinal);
                read = read with
                {
                    Rows = [.. read.Rows, .. fill],
                    LeftOutDatabases = DatabasesLeftOut.Distinct(leftOut.Where(name => !withRows.Contains(name))),
                };
            }
        }

        return read;
    }

    /// <summary>#4231 stage 3b: the hourly-rollup arm — builds its FROM clause ONLY through
    /// <see cref="RollupCoverage.StitchedRelationSql"/> (never a literal rollup name), groups by
    /// <c>(database_name, schema_name, object_name)</c> (the rollup has no object_type), and leaves
    /// <c>object_type</c>/<c>sql_handle</c>/<c>plan_handle</c>/reads/writes/spills at their defaults — the
    /// rollup has none of those columns. #11807: when the FROM item is the io hourly alone, the whole settled days of the window are read from the io
    /// daily rollup (<see cref="ProceduresIoDailyMid"/>) and the hourly buckets outside them from the io hourly; the rows are the same.</summary>
    private async Task<ViewerRoutedRead<ViewerProcedureStatsRow>> GetTopProceduresByCpuHourlyAsync(
        RollupAvailability rollups, RollupCoverage coverage, int serverId, DateTime startUtc, DateTime endUtc, int top,
        IReadOnlyList<string>? databaseNames, DatabaseFilter databases, QueryTagFilter? tags, CancellationToken cancellationToken)
    {
        /* #5329: the io hourly rollup, when it reaches the window's start, in place of the interval rollup (same
           columns plus the three I/O sums); otherwise today's route and blank columns. See the queries arm. */
        var useIo = IoHourlyCoversWindow(rollups, coverage, TimescaleSupport.ProcedureStatsIoHourlyView, startUtc);
        /* #10226: a read that is not on the io route names the io hourly too where the interval hourly alone serves the window and the io hourly
           reaches as far back into it (RollupCoverage.IoServedHourlyFor); its columns and rows stay the stitched shape's. */
        var answeringView = useIo ? TimescaleSupport.ProcedureStatsIoHourlyView : coverage.IoServedHourlyFor(TimescaleSupport.ProcedureStatsHourlyView, startUtc);
        var fromClause = coverage.StitchedRelationSql(answeringView, "f", startUtc, RollupCoverage.StitchTier.Hourly);
        /* #5329: the materialization-ceiling bound and the window's real edges, as the queries arm and the service do. */
        var ceiling = coverage.HourlyEndCeiling(answeringView, startUtc);
        /* #11807: a read that names the io hourly as one relation takes the whole days of its window from the io daily and the hourly buckets
           outside them from the io hourly (the service's #11775 route). The tier, the first bucket, the ceiling and the edges disclosed are the
           hourly read's own, and every column the statement sums (executions, CPU, duration, the three I/O sums) is a sum column of both rollups,
           so the rows equal the io hourly alone's. A grid sort re-orders the page's rows client side and reads no other column. */
        var dailyMid = await ProceduresIoDailyMid.ChooseAsync(
            _dataSource, coverage, serverId, startUtc, endUtc, ceiling, fromClause, ViewerReadScope.Effective(cancellationToken));
        if (dailyMid is not null)
        {
            fromClause = ProceduresIoDailyMid.FromSql(ProceduresIoDailyMid.FromOrdinal(ceiling));
        }

        var sql = QueryTagReadJoin.Apply(BuildTopProceduresHourlySql(fromClause, withIo: useIo, ceiling: ceiling), serverId, tags);
        /* #5329: this server's own first bucket in the window, from the shared per-server probe, beside the grid read. */
        var firstBucketTask = coverage.GetHourlyFirstBucketAsync(
            _dataSource, answeringView, serverId, startUtc, endUtc, ceiling, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

        var rows = new List<ViewerProcedureStatsRow>();
        try
        {
            await using var command = _dataSource.CreateCommand(sql);
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            AddServerWindowParameters(command, serverId, startUtc, endUtc);
            command.Parameters.Add(new Npgsql.NpgsqlParameter<int> { TypedValue = top });
            command.Parameters.Add(DatabaseFilterParameter(databaseNames));
            command.Parameters.Add(databases.ExcludeParameter());
            AddHourlyCeilingParameter(command, ceiling);
            if (dailyMid is not null)
            {
                command.Parameters.Add(new Npgsql.NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(dailyMid.From, DateTimeKind.Unspecified) });
                command.Parameters.Add(new Npgsql.NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(dailyMid.To, DateTimeKind.Unspecified) });
            }

            await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            while (await reader.ReadAsync(cancellationToken))
            {
                rows.Add(new ViewerProcedureStatsRow
                {
                    DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                    SchemaName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                    ObjectName = reader.IsDBNull(2) ? "" : reader.GetString(2),
                    /* #4231 stage 3b: the rollup has no object_type column. */
                    ObjectType = "",
                    TotalExecutions = reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                    TotalCpuUs = reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                    TotalElapsedUs = reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                    /* #5329: from the io rollup's sums when it covers the window, else null (blank, never 0). */
                    TotalLogicalReads = useIo && !reader.IsDBNull(6) ? reader.GetInt64(6) : null,
                    TotalPhysicalReads = useIo && !reader.IsDBNull(7) ? reader.GetInt64(7) : null,
                    TotalLogicalWrites = useIo && !reader.IsDBNull(8) ? reader.GetInt64(8) : null,
                    /* #5329: the four min/max time fields stay null here. */
                });
            }
        }
        catch
        {
            /* #5329: the probe is no longer wanted, so observe its fault (never throw it over this one): otherwise one failure logs twice. */
            await ObserveAsync(firstBucketTask);
            throw;
        }

        var firstBucket = await firstBucketTask;
        return new ViewerRoutedRead<ViewerProcedureStatsRow>(rows, "hourly", HourlyEdgesNote(startUtc, endUtc, firstBucket, ceiling), useIo, firstBucket)
        {
            ServedByDailyMid = dailyMid is not null,
        };
    }

    /// <summary>The hourly-rollup arm's SQL over <paramref name="fromClause"/>. A rollup bucket is stamped at
    /// its START, so the window end is EXCLUSIVE (<c>bucket &lt; $3</c>): a range whose To is 14:00 sums the
    /// hours up to 13:00-14:00 and does not add the 14:00-15:00 hour that only begins at the end. (The raw arm
    /// stamps a sample when it was taken, so it keeps <c>&lt;=</c> on <c>collection_time</c>.) Split out so a
    /// test can read the text.</summary>
    internal static string BuildTopProceduresHourlySql(string fromClause, bool withIo = false, DateTime? ceiling = null) => $"""
        SELECT
            database_name,
            schema_name,
            object_name,
            CAST(SUM(execution_count_sum) AS bigint) AS total_executions,
            CAST(SUM(worker_time_sum) AS bigint) AS total_cpu_us,
            CAST(SUM(elapsed_time_sum) AS bigint) AS total_elapsed_us{(withIo ? IoSumsSelectSql : "")}
        FROM {fromClause}
        WHERE server_id = $1
        AND   bucket >= $2
        AND   bucket < $3{HourlyCeilingSql(ceiling, 7)}
        AND   ($5::text[] IS NULL OR database_name = ANY($5)){DatabaseFilter.ExcludeClause("database_name", 6)}
        /*TAG:object:database_name,schema_name,object_name*/
        GROUP BY database_name, schema_name, object_name
        HAVING (SUM(execution_count_sum) > 0 OR SUM(elapsed_time_sum) > 0)
        ORDER BY SUM(elapsed_time_sum) DESC
        LIMIT $4
        """;

    /// <summary>The Raw-tier read, unchanged — what <see cref="GetTopProceduresByCpuAsync"/> ran before #4231
    /// stage 3b added the hourly arm.</summary>
    private async Task<List<ViewerProcedureStatsRow>> GetTopProceduresByCpuRawAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int top, IReadOnlyList<string>? databaseNames, DatabaseFilter databases, QueryTagFilter? tags, CancellationToken cancellationToken,
        RollupAvailability? rollups = null, RollupCoverage? coverage = null)
    {
        var rows = new List<ViewerProcedureStatsRow>();

        /* #10177: a day of raw rows groups thousands of (database, schema, object, type) keys, and at the default 4MB of work memory the
           grouping spills to disk (about 80,000 temp blocks on 1.8 million rows in the lab). The same 64MB the Top Queries grid and the
           fleet collection-health reads use (raised for this read's own transaction only, never lowered) holds it in memory: 2.8 to 4.2 s
           down to 0.8 s there, the same rows. The scope lives until the reader below closes. */
        await using var workMemScope = await CollectionHealthRollupSupport.OpenWorkMemReadAsync(
            _dataSource, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ViewerReadScope.Effective(cancellationToken));

        if (rollups is not null && coverage is not null
            && await TryReadTopProceduresRankedByRollupAsync(workMemScope, rollups.Value, coverage, serverId, startUtc, endUtc, top, databaseNames, databases, tags, cancellationToken) is { } ranked)
        {
            return ranked;
        }

        await using var command = workMemScope.CreateCommand(QueryTagReadJoin.Apply(TopProceduresSql, serverId, tags));
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddServerWindowParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(new Npgsql.NpgsqlParameter<int> { TypedValue = top });
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        command.Parameters.Add(databases.ExcludeParameter());
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(RawProcedureRow(reader));
        }

        return rows;
    }

    /// <summary>One row of <see cref="TopProceduresSql"/>'s columns (and of <see cref="BuildRankedWinnersDetail"/>'s, which selects the same list).</summary>
    internal static ViewerProcedureStatsRow RawProcedureRow(Npgsql.NpgsqlDataReader reader)
    {
        return new ViewerProcedureStatsRow
        {
            DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
            SchemaName = reader.IsDBNull(1) ? "" : reader.GetString(1),
            ObjectName = reader.IsDBNull(2) ? "" : reader.GetString(2),
            ObjectType = reader.IsDBNull(3) ? "" : reader.GetString(3),
            TotalExecutions = reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
            TotalCpuUs = reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
            TotalElapsedUs = reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
            TotalLogicalReads = reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
            TotalLogicalWrites = reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
            TotalPhysicalReads = reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
            MinWorkerTimeUs = reader.IsDBNull(10) ? 0 : reader.GetInt64(10),
            MaxWorkerTimeUs = reader.IsDBNull(11) ? 0 : reader.GetInt64(11),
            MinElapsedTimeUs = reader.IsDBNull(12) ? 0 : reader.GetInt64(12),
            MaxElapsedTimeUs = reader.IsDBNull(13) ? 0 : reader.GetInt64(13),
            MinLogicalReads = reader.IsDBNull(14) ? 0 : reader.GetInt64(14),
            MaxLogicalReads = reader.IsDBNull(15) ? 0 : reader.GetInt64(15),
            MinPhysicalReads = reader.IsDBNull(16) ? 0 : reader.GetInt64(16),
            MaxPhysicalReads = reader.IsDBNull(17) ? 0 : reader.GetInt64(17),
            MinLogicalWrites = reader.IsDBNull(18) ? 0 : reader.GetInt64(18),
            MaxLogicalWrites = reader.IsDBNull(19) ? 0 : reader.GetInt64(19),
            TotalSpills = reader.IsDBNull(20) ? 0 : reader.GetInt64(20),
            MinSpills = reader.IsDBNull(21) ? 0 : reader.GetInt64(21),
            MaxSpills = reader.IsDBNull(22) ? 0 : reader.GetInt64(22),
            CachedTime = reader.IsDBNull(23) ? null : reader.GetDateTime(23),
            LastExecutionTime = reader.IsDBNull(24) ? null : reader.GetDateTime(24),
            SqlHandle = reader.IsDBNull(25) ? "" : reader.GetString(25),
            PlanHandle = reader.IsDBNull(26) ? "" : reader.GetString(26),
            AvgSpills = reader.IsDBNull(27) ? 0 : Convert.ToDouble(reader.GetValue(27)),
            HasQueryPlan = !reader.IsDBNull(28) && reader.GetBoolean(28),
        };
    }

    /// <summary>#10177: the fewest whole hours a window needs before the grid ranks from the hourly rollup. Under it the rollup saves
    /// too little raw to pay for the second statement that reads the winners' rows.</summary>
    internal const int RankedFromRollupMinWholeHours = 6;

    /// <summary>
    /// #10177: the ranking pass of <see cref="TryReadTopProceduresRankedByRollupAsync"/>: the 50 (database, schema, object) keys with the
    /// most elapsed time, read from raw rows in the partial hour at the window's start (($2, $7)), the io hourly rollup in the whole hours
    /// ([$7, $8), spliced as <paramref name="fromClause"/> through <see cref="RollupCoverage.StitchedRelationSql"/>), raw rows from the last
    /// whole hour to the end ([$8, $3]), and the raw zero-interval rows of the whole hours (the rollup leaves those out, the grid's raw read
    /// counts them, and <see cref="PgTableTuning.ProcedureStatsServerRestartRowIndexName"/> reads them from this server only, which is why
    /// the grid ranks this way only where that index exists), so each stored row is in exactly one part. The sums are bigint deltas added as numeric, so they equal the raw read's
    /// to the unit. $1 server_id, $2/$3 window, $4 top, $5 databases chosen, $6 databases left out, $7/$8 the whole hours.
    /// </summary>
    internal static string BuildRankedWinnersSql(string fromClause) => $"""
        WITH parts AS
        (
            SELECT database_name, schema_name, object_name, delta_elapsed_time AS e, delta_execution_count AS x
            FROM procedure_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time < $7
            AND   ($5::text[] IS NULL OR database_name = ANY($5)){DatabaseFilter.ExcludeClause("database_name", 6)}
            /*TAG:object:database_name,schema_name,object_name*/
            UNION ALL
            SELECT database_name, schema_name, object_name, elapsed_time_sum, execution_count_sum
            FROM {fromClause}
            WHERE server_id = $1
            AND   bucket >= $7
            AND   bucket < $8
            AND   ($5::text[] IS NULL OR database_name = ANY($5)){DatabaseFilter.ExcludeClause("database_name", 6)}
            /*TAG:object:database_name,schema_name,object_name*/
            UNION ALL
            SELECT database_name, schema_name, object_name, delta_elapsed_time, delta_execution_count
            FROM procedure_stats
            WHERE server_id = $1
            AND   collection_time >= $7
            AND   collection_time < $8
            AND   sample_interval_seconds = 0
            AND   ($5::text[] IS NULL OR database_name = ANY($5)){DatabaseFilter.ExcludeClause("database_name", 6)}
            /*TAG:object:database_name,schema_name,object_name*/
            UNION ALL
            SELECT database_name, schema_name, object_name, delta_elapsed_time, delta_execution_count
            FROM procedure_stats
            WHERE server_id = $1
            AND   collection_time >= $8
            AND   collection_time <= $3
            AND   ($5::text[] IS NULL OR database_name = ANY($5)){DatabaseFilter.ExcludeClause("database_name", 6)}
            /*TAG:object:database_name,schema_name,object_name*/
        )
        SELECT database_name, schema_name, object_name
        FROM parts
        GROUP BY database_name, schema_name, object_name
        HAVING SUM(x) > 0 OR SUM(e) > 0
        ORDER BY SUM(e) DESC
        LIMIT $4
        """;

    /// <summary>
    /// #10177: the detail pass: <see cref="TopProceduresSql"/>'s own select list, read for the keys of the ranking pass only, in one
    /// statement. The winners' rows over the whole window are a multi-key range of <see cref="ProcedureStatsNameIndex"/> (the database
    /// and the full-name expression it keys), so the read touches those procedures' rows and not every row the server stored. The
    /// winners are grouped by database and the WHERE holds one OR arm per distinct database, <c>database_name = $n AND full name =
    /// ANY($n+1::text[])</c>, because one database array and one name array would match every database against every name, and
    /// tenant databases that share procedure names would read each shared name in every database, not only in the database that won.
    /// The arms are an OR, so the planner reads each from the name index and ORs the bitmaps. The
    /// join to the keys after the grouping keeps the exact winners (two keys can share a full name in one database, a schema that is NULL
    /// against one that is empty). $1 server_id, $2/$3 window, $4/$5/$6 the keys' database, schema and object names (the join), then
    /// two parameters per distinct database from $7: its name and its keys' full names, which
    /// <see cref="BuildRankedWinnersDetail"/> returns with the SQL.
    /// </summary>
    internal static (string Sql, List<Npgsql.NpgsqlParameter> Parameters) BuildRankedWinnersDetail(
        IReadOnlyList<string?> databaseKeys, IReadOnlyList<string?> schemaKeys, IReadOnlyList<string?> objectKeys)
    {
        /* The select list is the grid's own, cut from TopProceduresSql ahead of its FROM, so the two reads can never name different columns. */
        var selectList = TopProceduresSql[..TopProceduresSql.IndexOf("FROM procedure_stats", StringComparison.Ordinal)];
        var parameters = new List<Npgsql.NpgsqlParameter>
        {
            TextArray(databaseKeys), TextArray(schemaKeys), TextArray(objectKeys),
        };

        /* Each arm's full names are worked out here, as ProcedureFullNameSql works them out: a NULL or empty schema gives the bare object. */
        var arms = new List<string>();
        var databases = databaseKeys.Distinct().ToList();
        foreach (var database in databases)
        {
            var fullNames = Enumerable.Range(0, databaseKeys.Count)
                .Where(i => databaseKeys[i] == database)
                .Select(i => (string.IsNullOrEmpty(schemaKeys[i]) ? "" : schemaKeys[i] + ".") + objectKeys[i])
                .Distinct()
                .ToArray();
            var databaseParameter = parameters.Count + 4; // the list starts at $4, after the server and window
            parameters.Add(new Npgsql.NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = database });
            parameters.Add(new Npgsql.NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, Value = fullNames });
            arms.Add($"(database_name = ${databaseParameter} AND {DurationTrendRouting.ProcedureFullNameSql} = ANY(${databaseParameter + 1}::text[]))");
        }

        var armsSql = string.Join("\n                       OR ", arms);
        var sql = $"""
            SELECT s.*
            FROM
            (
                {selectList}
                FROM procedure_stats
                WHERE server_id = $1
                AND   collection_time > $2
                AND   collection_time <= $3
                AND   (
                          {armsSql}
                      )
                GROUP BY database_name, schema_name, object_name, object_type
                HAVING SUM(delta_execution_count) > 0 OR SUM(delta_elapsed_time) > 0
            ) AS s
            JOIN unnest($4::text[], $5::text[], $6::text[]) AS w(win_database_name, win_schema_name, win_object_name)
              ON  s.database_name = w.win_database_name
              AND s.schema_name IS NOT DISTINCT FROM w.win_schema_name
              AND s.object_name = w.win_object_name
            ORDER BY s.total_elapsed_us DESC
            """;
        return (sql, parameters);

        static Npgsql.NpgsqlParameter TextArray(IReadOnlyList<string?> values) =>
            new() { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, Value = values.ToArray() };
    }

    /// <summary>
    /// #10177: the Top Procedures grid's read for a window the raw tier answers, ranked from the hourly rollup. A one-day window read
    /// every raw row of the server in it (bitmap heap scans over most pages of each recent chunk), and only the two partial hours at its
    /// edges need that. The whole hours come from <c>procedure_stats_io_hourly</c> (<see cref="BuildRankedWinnersSql"/>), the 50 winners'
    /// rows are then read from raw by name (<see cref="BuildRankedWinnersDetail"/>), and the rows are the raw read's own: the same
    /// procedures, order and every column, because only the ranking comes from the rollup and every shown value is summed from raw rows.
    /// Null, so the caller reads raw as before, when the io rollup does not reach the window's start, the window has fewer than
    /// <see cref="RankedFromRollupMinWholeHours"/> whole hours before the rollup's ceiling, the store lacks the name index or the per-server restart-row index (<see cref="PgTableTuning.ProcedureStatsServerRestartRowIndexName"/>, which keeps the zero-interval part of the ranking pass to this server's rows), a winner has no
    /// database or object name (the index seek cannot match it), or a winner holds two object types (the rollup ranks them together, raw
    /// apart).
    /// </summary>
    private async Task<List<ViewerProcedureStatsRow>?> TryReadTopProceduresRankedByRollupAsync(
        CollectionHealthRollupSupport.WorkMemReadScope scope, RollupAvailability rollups, RollupCoverage coverage, int serverId, DateTime startUtc, DateTime endUtc, int top,
        IReadOnlyList<string>? databaseNames, DatabaseFilter databases, QueryTagFilter? tags, CancellationToken cancellationToken)
    {
        const string view = TimescaleSupport.ProcedureStatsIoHourlyView;
        if (!IoHourlyCoversWindow(rollups, coverage, view, startUtc)
            || ProcSlicerWholeHours(startUtc, endUtc, coverage.HourlyEndCeiling(view, startUtc)) is not { } whole
            || (whole.End - whole.Start).TotalHours < RankedFromRollupMinWholeHours
            || !await ProcedureStatsNameIndex.IsPresentAsync(_dataSource, cancellationToken)
            || !await ProcedureStatsServerRestartRowIndex.IsPresentAsync(_dataSource, cancellationToken))
        {
            return null;
        }

        var fromClause = coverage.StitchedRelationSql(view, "f", startUtc, RollupCoverage.StitchTier.Hourly);
        var databaseKeys = new List<string?>();
        var schemaKeys = new List<string?>();
        var objectKeys = new List<string?>();
        /* #11062: the ranking pass runs with plain index scans off, so its zero-interval rows and its rollup rows are bitmap scans (block order,
           prefetched), as read from an index each costs a synchronous page wait on a cold first read. The keys are the same, and the lab day's ranking
           passes took 2.6 s down to 1.2 s cold and 0.66 s down to 0.16 s warm. A tag filter joins more tables this was not measured with, so it
           keeps the planner's choice. */
        var noIndexScans = tags is not { Active: true };
        if (noIndexScans)
        {
            await scope.AllowIndexScansAsync(false, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ViewerReadScope.Effective(cancellationToken));
        }

        await using (var winners = scope.CreateCommand(QueryTagReadJoin.Apply(BuildRankedWinnersSql(fromClause), serverId, tags)))
        {
            winners.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            AddServerWindowParameters(winners, serverId, startUtc, endUtc);
            winners.Parameters.Add(new Npgsql.NpgsqlParameter<int> { TypedValue = top });
            winners.Parameters.Add(DatabaseFilterParameter(databaseNames));
            winners.Parameters.Add(databases.ExcludeParameter());
            winners.Parameters.Add(new Npgsql.NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(whole.Start, DateTimeKind.Unspecified) });
            winners.Parameters.Add(new Npgsql.NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(whole.End, DateTimeKind.Unspecified) });
            await using var reader = await winners.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            while (await reader.ReadAsync(cancellationToken))
            {
                databaseKeys.Add(reader.IsDBNull(0) ? null : reader.GetString(0));
                schemaKeys.Add(reader.IsDBNull(1) ? null : reader.GetString(1));
                objectKeys.Add(reader.IsDBNull(2) ? null : reader.GetString(2));
            }
        }

        if (noIndexScans)
        {
            /* The detail pass seeks the winners by name through the name index, and the raw fallback below is the planner's own plan. */
            await scope.AllowIndexScansAsync(true, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ViewerReadScope.Effective(cancellationToken));
        }

        if (databaseKeys.Count == 0 || databaseKeys.Contains(null) || objectKeys.Contains(null))
        {
            return null;
        }

        var rows = new List<ViewerProcedureStatsRow>();
        var (detailSql, detailParameters) = BuildRankedWinnersDetail(databaseKeys, schemaKeys, objectKeys);
        await using var detail = scope.CreateCommand(detailSql);
        detail.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddServerWindowParameters(detail, serverId, startUtc, endUtc);
        foreach (var parameter in detailParameters)
        {
            detail.Parameters.Add(parameter);
        }

        await using var detailReader = await detail.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await detailReader.ReadAsync(cancellationToken))
        {
            rows.Add(RawProcedureRow(detailReader));
        }

        /* One row per winner, or the ranking and the raw read could disagree (two object types of one procedure rank apart in raw). */
        return rows.Count == databaseKeys.Count ? rows : null;
    }

    /// <summary>#6651: the procedure_stats collector's own run history (successful runs, and how many fell inside the window), the
    /// facts <see cref="CollectorRunFacts.ProcedureStatsEmpty"/> words an empty page from. The same three counts as the service's
    /// <c>DarlingCollectorRunFactsReader</c>, in one statement; read only when the page is empty and databases were left out.</summary>
    public const string ProcedureStatsRunFactsSql = """
        SELECT
            (SELECT COUNT(*) FROM (SELECT 1 FROM v_collection_log
                                   WHERE server_id = $1 AND collector_name = 'procedure_stats' AND status = 'SUCCESS'
                                   ORDER BY collection_time DESC LIMIT 2) AS newest) AS runs,
            (SELECT MAX(collection_time) FROM v_collection_log
             WHERE server_id = $1 AND collector_name = 'procedure_stats' AND status = 'SUCCESS' AND collection_time <= $3) AS last_success,
            (SELECT COUNT(*) FROM v_collection_log
             WHERE server_id = $1 AND collector_name = 'procedure_stats' AND status = 'SUCCESS'
             AND   collection_time > $2 AND collection_time <= $3) AS in_window
        """;

    /// <summary>#6651: <see cref="ProcedureStatsRunFactsSql"/> for the window [<paramref name="startUtc"/>, <paramref name="endUtc"/>].</summary>
    public async Task<CollectorRunFacts> GetProcedureStatsRunFactsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(ProcedureStatsRunFactsSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddServerWindowParameters(command, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        if (!await reader.ReadAsync(cancellationToken))
        {
            return CollectorRunFacts.None;
        }

        DateTime? last = reader.IsDBNull(1) ? null : DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc);
        return new CollectorRunFacts(reader.GetInt64(0), reader.GetInt64(2), last, null);
    }

    /// <summary>
    /// #4231: the raw floor for <c>procedure_stats</c> over [<paramref name="startUtc"/>,
    /// <paramref name="endUtc"/>] — the shared probe (<see cref="RawWindowFloor"/>), never a second, hand-copied
    /// floor query. The Queries tab's <c>LoadTopProceduresAsync</c> reads
    /// this beside <see cref="GetTopProceduresByCpuAsync"/> so the grid header can disclose a window the raw
    /// tier no longer fully holds, the same fact <c>get_top_procedures_by_cpu</c> reports over MCP. A window no longer than
    /// <see cref="DurationTrendRouting.TruncationSlack"/> answers null without a store read (#4966): no banner can show for one.
    /// </summary>
    public Task<DateTime?> GetProcedureStatsWindowFloorAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        /* #4966: a window no longer than the truncation slack can never get a coverage note, so the probe starts no query for it, as
           DataWindowFloor.GetForServerAsync's does not (GetQueryStatsWindowFloorAsync says why). The skip is here, in the viewer's
           methods, and not in RawWindowFloor.GetAsync: Darling's MCP tools share that probe and read its null as "nothing was read". */
        if (endUtc - startUtc <= DurationTrendRouting.TruncationSlack)
        {
            return Task.FromResult<DateTime?>(null);
        }

        return RawWindowFloor.GetAsync(_dataSource, RawWindowFloor.Table.ProcedureStats, serverId, startUtc, endUtc,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
    }

    /// <summary>
    /// Top-Procedures comparison — Lite's <c>GetProcedureStatsComparisonAsync</c> ported. Same
    /// top-100-union / FULL OUTER JOIN shape as the query-stats comparison, keyed on
    /// (database, schema, object). All three key columns are nullable in <c>procedure_stats</c>, so the period joins and
    /// the outer FULL JOIN each pair <c>COALESCE(key,'') = COALESCE(key,'')</c> with an <c>IS NULL</c> pair, keeping a
    /// NULL key and an empty-string key apart (#5420). Returns the shared <see cref="ProcedureStatsComparisonItem"/>.
    /// $1 server_id, $2/$3 current window, $4/$5 baseline window (naive UTC).
    /// </summary>
    public const string ProcedureStatsComparisonSql = """
        WITH top_current AS (
            SELECT database_name, schema_name, object_name
            FROM procedure_stats
            WHERE server_id = $1
            AND   collection_time > $2 AND collection_time <= $3
            AND   ($6::text[] IS NULL OR database_name = ANY($6))
            AND   delta_execution_count > 0
            GROUP BY database_name, schema_name, object_name
            ORDER BY SUM(delta_execution_count) DESC
            LIMIT 100
        ),
        top_baseline AS (
            SELECT database_name, schema_name, object_name
            FROM procedure_stats
            WHERE server_id = $1
            AND   collection_time > $4 AND collection_time <= $5
            AND   ($6::text[] IS NULL OR database_name = ANY($6))
            AND   delta_execution_count > 0
            GROUP BY database_name, schema_name, object_name
            ORDER BY SUM(delta_execution_count) DESC
            LIMIT 100
        ),
        top_procs AS (
            SELECT DISTINCT database_name, schema_name, object_name
            FROM (
                SELECT * FROM top_current
                UNION ALL
                SELECT * FROM top_baseline
            ) AS combined
        ),
        current_period AS (
            SELECT tp.database_name, tp.schema_name, tp.object_name,
                   w.exec_count, w.avg_duration_ms, w.avg_cpu_ms, w.avg_reads, w.sql_handle
            FROM top_procs tp
            INNER JOIN (
                SELECT ps.database_name, ps.schema_name, ps.object_name,
                       SUM(ps.delta_execution_count) AS exec_count,
                       SUM(ps.delta_elapsed_time)::double precision / NULLIF(SUM(ps.delta_execution_count), 0) / 1000.0 AS avg_duration_ms,
                       SUM(ps.delta_worker_time)::double precision / NULLIF(SUM(ps.delta_execution_count), 0) / 1000.0 AS avg_cpu_ms,
                       SUM(ps.delta_physical_reads)::double precision / NULLIF(SUM(ps.delta_execution_count), 0) AS avg_reads,
                       MAX(ps.sql_handle) AS sql_handle
                FROM procedure_stats ps
                WHERE ps.server_id = $1
                AND   ps.collection_time > $2 AND ps.collection_time <= $3
                AND   ($6::text[] IS NULL OR ps.database_name = ANY($6))
                AND   ps.delta_execution_count > 0
                GROUP BY ps.database_name, ps.schema_name, ps.object_name
            ) w
              ON  COALESCE(w.database_name, '') = COALESCE(tp.database_name, '')
              AND (w.database_name IS NULL) = (tp.database_name IS NULL)
              AND COALESCE(w.schema_name, '') = COALESCE(tp.schema_name, '')
              AND (w.schema_name IS NULL) = (tp.schema_name IS NULL)
              AND COALESCE(w.object_name, '') = COALESCE(tp.object_name, '')
              AND (w.object_name IS NULL) = (tp.object_name IS NULL)
        ),
        baseline_period AS (
            SELECT tp.database_name, tp.schema_name, tp.object_name,
                   w.exec_count, w.avg_duration_ms, w.avg_cpu_ms, w.avg_reads, w.sql_handle
            FROM top_procs tp
            INNER JOIN (
                SELECT ps.database_name, ps.schema_name, ps.object_name,
                       SUM(ps.delta_execution_count) AS exec_count,
                       SUM(ps.delta_elapsed_time)::double precision / NULLIF(SUM(ps.delta_execution_count), 0) / 1000.0 AS avg_duration_ms,
                       SUM(ps.delta_worker_time)::double precision / NULLIF(SUM(ps.delta_execution_count), 0) / 1000.0 AS avg_cpu_ms,
                       SUM(ps.delta_physical_reads)::double precision / NULLIF(SUM(ps.delta_execution_count), 0) AS avg_reads,
                       MAX(ps.sql_handle) AS sql_handle
                FROM procedure_stats ps
                WHERE ps.server_id = $1
                AND   ps.collection_time > $4 AND ps.collection_time <= $5
                AND   ($6::text[] IS NULL OR ps.database_name = ANY($6))
                AND   ps.delta_execution_count > 0
                GROUP BY ps.database_name, ps.schema_name, ps.object_name
            ) w
              ON  COALESCE(w.database_name, '') = COALESCE(tp.database_name, '')
              AND (w.database_name IS NULL) = (tp.database_name IS NULL)
              AND COALESCE(w.schema_name, '') = COALESCE(tp.schema_name, '')
              AND (w.schema_name IS NULL) = (tp.schema_name IS NULL)
              AND COALESCE(w.object_name, '') = COALESCE(tp.object_name, '')
              AND (w.object_name IS NULL) = (tp.object_name IS NULL)
        ),
        /* #5420: the representative text, found ONCE for every compared handle, from this read's own two windows
           (the current range and the baseline range, not the span between them: a "Last week" baseline with a short
           window would otherwise read every chunk in the gap, and Lite's #5381 pick uses the two ranges too). It was a LEFT JOIN LATERAL per procedure ("newest query_stats
           row with this sql_handle"): no index covers sql_handle, so each lookup walked the time index newest
           first until a row matched, and a procedure with no text anywhere (about 1 in 5 on a large store) walked
           every retained chunk. On a large store that was 105 lookups at 167 ms, 17.6 s of a 25.7 s read, and a
           bound on the lateral alone still scanned the whole window once per such procedure (the rig's 7-day read
           stayed at 12 s). One window scan, narrowed to the compared handles by a hash semi-join, with DISTINCT
           ON picking the newest row that carries a text, costs the same however many procedures have none.
           The pick is the lateral's, ORDER BY collection_time DESC, with the row collected last winning a tie on
           the time (collection_id DESC, as the Query Store tail and Lite do; the lateral left the tie arbitrary,
           and one procedure's statements normally share an instant). Difference, on purpose: a procedure whose text exists only before the window now shows no
           text, as a procedure with no text at all already did. Twins Lite's #5381 text pick. */
        texts AS (
            SELECT DISTINCT ON (qs.sql_handle) qs.sql_handle, qs.query_text
            FROM v_query_stats qs
            WHERE qs.server_id = $1
            AND   ((qs.collection_time > $2 AND qs.collection_time <= $3)
               OR  (qs.collection_time > $4 AND qs.collection_time <= $5))
            AND   qs.sql_handle IN (SELECT sql_handle FROM current_period UNION SELECT sql_handle FROM baseline_period)
            AND   qs.query_text IS NOT NULL
            ORDER BY qs.sql_handle, qs.collection_time DESC, qs.collection_id DESC
        )
        SELECT COALESCE(c.database_name, b.database_name) AS database_name,
               COALESCE(c.schema_name, b.schema_name) AS schema_name,
               COALESCE(c.object_name, b.object_name) AS object_name,
               c.exec_count, c.avg_duration_ms, c.avg_cpu_ms, c.avg_reads,
               b.exec_count AS baseline_exec_count,
               b.avg_duration_ms AS baseline_avg_duration_ms,
               b.avg_cpu_ms AS baseline_avg_cpu_ms,
               b.avg_reads AS baseline_avg_reads,
               t.query_text
        FROM current_period c
        FULL OUTER JOIN baseline_period b
          ON  COALESCE(c.database_name, '') = COALESCE(b.database_name, '')
          AND COALESCE(c.schema_name, '') = COALESCE(b.schema_name, '')
          AND COALESCE(c.object_name, '') = COALESCE(b.object_name, '')
          AND (c.database_name IS NULL) = (b.database_name IS NULL)
          AND (c.schema_name IS NULL) = (b.schema_name IS NULL)
          AND (c.object_name IS NULL) = (b.object_name IS NULL)
        /* #1981: a REPRESENTATIVE statement of the procedure via the same normalized sql_handle
           join #1568's module attribution relies on (both stores persist the identical
           CONVERT(varchar(130), ..., 1) text). procedure_stats captures no text of its own, so
           this is the latest captured statement from inside the module — parity with the other
           two comparison grids, labeled a statement rather than the definition. texts reads
           v_query_stats, which resolves the #1767 payload dimension (COALESCE(f.query_text,
           qtd.query_text) through query_text_dim). */
        LEFT JOIN texts t
          ON t.sql_handle = COALESCE(c.sql_handle, b.sql_handle)
        """;

    /// <summary>#11963: the route one Top Procedures comparison window takes, over the procedure io hourly rollup (<see cref="PlanComparisonWindow"/>).</summary>
    internal async Task<ComparisonWindow> PlanProcedureStatsComparisonWindowAsync(
        DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        var (rollups, coverage, tier) = await ResolveProcedureStatsTierAsync(DateTime.UtcNow, startUtc, cancellationToken);
        return PlanComparisonWindow(rollups, coverage, tier, TimescaleSupport.ProcedureStatsIoHourlyView, startUtc, endUtc);
    }

    private static readonly string[] ProcedureComparisonKeys = ["database_name", "schema_name", "object_name"];

    /// <summary>
    /// #11963: <see cref="ProcedureStatsComparisonSql"/>'s twin for windows of which at least one reads the procedure io hourly rollup, built as
    /// <see cref="BuildQueryStatsComparisonSql"/> builds the Top Queries one, over (database, schema, object). The statement returns no text: the rollup has no
    /// <c>sql_handle</c>, so the shown procedures take theirs from <see cref="ProcedureComparisonTextSql"/>. $1 server_id, $2/$3 current window, $4/$5
    /// baseline window, $6 database names, then the whole hours of each window that reads the rollup (current's pair first), as naive UTC.
    /// </summary>
    internal static string BuildProcedureStatsComparisonSql(ComparisonWindow current, ComparisonWindow baseline) =>
        BuildComparisonSql("procedure_stats", ProcedureComparisonKeys, current, baseline);

    /// <summary>
    /// #11963: the representative statement of each shown procedure when the rollup answered the comparison, in its own read. The rollup keeps no
    /// <c>sql_handle</c>, so each procedure's newest handle comes from its newest raw row in the one day before $5 (an index seek per procedure through
    /// <see cref="ProcedureStatsNameIndex"/>, newest first), and each handle's newest row with text comes from one scan of that day of <c>query_stats</c>. The
    /// text is resolved after that pick, for the picked rows only: <c>v_query_stats</c> would look every scanned row up in <c>query_text_dim</c> first.
    /// The pick is the one of <see cref="ProcedureStatsComparisonSql"/>'s texts, over a day and not the two windows: a procedure with no raw row and text in that day shows none. A key with a NULL part matches no row and shows none.
    /// $1 server_id, $2/$3/$4 parallel database, schema and object names, $5 the end the day is counted back from, answered as (ordinal, query_text).
    /// </summary>
    internal const string ProcedureComparisonTextSql = """
        WITH keys AS (
            SELECT k.ord, h.sql_handle
            FROM unnest($2::text[], $3::text[], $4::text[]) WITH ORDINALITY AS k(database_name, schema_name, object_name, ord)
            CROSS JOIN LATERAL (
                SELECT ps.sql_handle
                FROM procedure_stats AS ps
                WHERE ps.server_id = $1
                AND   ps.database_name = k.database_name
                AND   COALESCE(NULLIF(ps.schema_name, '') || '.', '') || ps.object_name = COALESCE(NULLIF(k.schema_name, '') || '.', '') || k.object_name
                AND   ps.collection_time > $5::timestamp - INTERVAL '1 day' AND ps.collection_time <= $5
                AND   ps.sql_handle IS NOT NULL
                ORDER BY ps.collection_time DESC
                LIMIT 1
            ) AS h
        ),
        texts AS (
            SELECT DISTINCT ON (qs.sql_handle) qs.sql_handle, qs.query_text, qs.query_text_digest
            FROM query_stats AS qs
            WHERE qs.server_id = $1
            AND   qs.collection_time > $5::timestamp - INTERVAL '1 day' AND qs.collection_time <= $5
            AND   qs.sql_handle IN (SELECT sql_handle FROM keys)
            AND   (qs.query_text IS NOT NULL OR qs.query_text_digest IS NOT NULL)
            ORDER BY qs.sql_handle, qs.collection_time DESC, qs.collection_id DESC
        )
        SELECT keys.ord, COALESCE(texts.query_text, d.query_text) AS query_text
        FROM keys
        JOIN texts ON texts.sql_handle = keys.sql_handle
        LEFT JOIN query_text_dim AS d ON d.digest = texts.query_text_digest
        """;

    /// <summary>One <see cref="ProcedureComparisonTextSql"/> round trip: the text per shown procedure, in the same order, "" where none.</summary>
    private async Task<string[]> ReadProcedureComparisonTextsAsync(
        int serverId, List<string?> databases, List<string?> schemas, List<string?> objects, DateTime anchorUtc, CancellationToken cancellationToken)
    {
        var texts = new string[databases.Count];
        Array.Fill(texts, "");
        /* Without the name index each procedure's lookup would walk the time index of the whole server, so no text shows (the grid shows none on its rollup route). */
        if (databases.Count == 0 || !await ProcedureStatsNameIndex.IsPresentAsync(_dataSource, cancellationToken))
        {
            return texts;
        }

        await using var command = _dataSource.CreateCommand(ProcedureComparisonTextSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new Npgsql.NpgsqlParameter<int> { TypedValue = serverId });
        foreach (var column in new[] { databases, schemas, objects })
        {
            command.Parameters.Add(new Npgsql.NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, Value = column.ToArray() });
        }

        command.Parameters.Add(new Npgsql.NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(anchorUtc, DateTimeKind.Unspecified) });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            if (!reader.IsDBNull(1))
            {
                texts[(int)reader.GetInt64(0) - 1] = reader.GetString(1);
            }
        }

        return texts;
    }

    /// <summary>
    /// Top-Procedures current-vs-baseline comparison rows (shared .Ui item; delta % + NEW/GONE badges).
    /// <para>#11963: each window reads the procedure io hourly rollup for its whole hours when it can (<see cref="PlanProcedureStatsComparisonWindowAsync"/>),
    /// as Top Queries does (#11952), so a busy server's read no longer takes every raw row of both windows, more than once, and a window the raw tier no longer holds
    /// still answers. When neither window can, the raw statement (<see cref="ProcedureStatsComparisonSql"/>) answers as it always did.
    /// <paramref name="sourceNote"/> receives what served the read, for the slow-load line.</para>
    /// </summary>
    public async Task<List<ProcedureStatsComparisonItem>> GetProcedureStatsComparisonAsync(
        int serverId,
        DateTime currentStart, DateTime currentEnd,
        DateTime baselineStart, DateTime baselineEnd,
        IReadOnlyList<string>? databaseNames = null,
        Action<string>? sourceNote = null,
        CancellationToken cancellationToken = default)
    {
        var current = await PlanProcedureStatsComparisonWindowAsync(currentStart, currentEnd, cancellationToken);
        var baseline = await PlanProcedureStatsComparisonWindowAsync(baselineStart, baselineEnd, cancellationToken);
        var routed = current.UsesRollup || baseline.UsesRollup;
        sourceNote?.Invoke($"current {current.Describe()}, baseline {baseline.Describe()}");

        var items = new List<ProcedureStatsComparisonItem>();
        /* The text lookup matches on the stored key, so a NULL stays NULL here and is never read as an empty name. */
        var databaseKeys = new List<string?>();
        var schemaKeys = new List<string?>();
        var objectKeys = new List<string?>();
        await using (var command = _dataSource.CreateCommand(routed ? BuildProcedureStatsComparisonSql(current, baseline) : ProcedureStatsComparisonSql))
        {
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            AddComparisonParameters(command, serverId, currentStart, currentEnd, baselineStart, baselineEnd);
            command.Parameters.Add(DatabaseFilterParameter(databaseNames));
            if (routed)
            {
                foreach (var window in new[] { current, baseline })
                {
                    if (window.Whole is { } whole)
                    {
                        command.Parameters.Add(new Npgsql.NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(whole.Start, DateTimeKind.Unspecified) });
                        command.Parameters.Add(new Npgsql.NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(whole.End, DateTimeKind.Unspecified) });
                    }
                }
            }

            await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            /* The routed statement has no text column, so it has one column fewer after the measures. */
            while (await reader.ReadAsync(cancellationToken))
            {
                databaseKeys.Add(reader.IsDBNull(0) ? null : reader.GetString(0));
                schemaKeys.Add(reader.IsDBNull(1) ? null : reader.GetString(1));
                objectKeys.Add(reader.IsDBNull(2) ? null : reader.GetString(2));
                items.Add(new ProcedureStatsComparisonItem
                {
                    DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                    SchemaName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                    ObjectName = reader.IsDBNull(2) ? "" : reader.GetString(2),
                    ExecutionCount = reader.IsDBNull(3) ? 0 : Convert.ToInt64(reader.GetValue(3)),
                    AvgDurationMs = reader.IsDBNull(4) ? 0 : Convert.ToDouble(reader.GetValue(4)),
                    AvgCpuMs = reader.IsDBNull(5) ? 0 : Convert.ToDouble(reader.GetValue(5)),
                    AvgReads = reader.IsDBNull(6) ? 0 : Convert.ToDouble(reader.GetValue(6)),
                    BaselineExecutionCount = reader.IsDBNull(7) ? 0 : Convert.ToInt64(reader.GetValue(7)),
                    BaselineAvgDurationMs = reader.IsDBNull(8) ? 0 : Convert.ToDouble(reader.GetValue(8)),
                    BaselineAvgCpuMs = reader.IsDBNull(9) ? 0 : Convert.ToDouble(reader.GetValue(9)),
                    BaselineAvgReads = reader.IsDBNull(10) ? 0 : Convert.ToDouble(reader.GetValue(10)),
                    QueryText = !routed && !reader.IsDBNull(11) ? reader.GetString(11) : "",
                });
            }
        }

        if (routed && items.Count > 0)
        {
            var anchor = currentEnd > baselineEnd ? currentEnd : baselineEnd;
            var now = DateTime.UtcNow;
            var texts = await ReadProcedureComparisonTextsAsync(serverId, databaseKeys, schemaKeys, objectKeys, anchor < now ? anchor : now, cancellationToken);
            for (var i = 0; i < items.Count; i++)
            {
                items[i].QueryText = texts[i];
            }
        }

        return items;
    }

    /// <summary>
    /// Procedure-stats buckets for the Top-Procedures slicer — Lite's <c>GetProcStatsSlicerDataAsync</c> ported (same
    /// bucket shape as the query-stats slicer, so it shares <see cref="ReadQueryStatsSlicerAsync"/>), at the width
    /// <see cref="SlicerBuckets"/> picks for the window ($5 minutes, on the grid every width of it divides: a minute over a
    /// short window, an hour over a day). The distinct-count is over object_name.
    /// $1 server_id, $2 window start, $3 window end (naive UTC).
    ///
    /// <para>#10111: a zero-interval row (the first sample after a restart or a plan-cache clear) is left out. Its delta is not the
    /// work of any interval, the hourly rollups leave it out, and so the strip reads the same whether a bucket comes from raw rows or
    /// from a rollup (<see cref="BuildProcStatsSlicerHourlySql"/>).</para>
    /// </summary>
    public const string ProcStatsSlicerSql = $"""
        SELECT
            date_bin(CAST($5 AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}) AS bucket,
            /* #5449: a procedure that did no work in a cycle has no stored row now (old data still has its zero-delta row),
               so the count is of procedures WITH work: the same number on both. */
            COUNT(DISTINCT object_name) FILTER (WHERE COALESCE(delta_execution_count, 0) > 0 OR COALESCE(delta_worker_time, 0) > 0 OR COALESCE(delta_elapsed_time, 0) > 0) AS proc_count,
            COALESCE(SUM(delta_worker_time), 0) / 1000.0 AS total_cpu_ms,
            COALESCE(SUM(delta_elapsed_time), 0) / 1000.0 AS total_elapsed_ms,
            COALESCE(SUM(delta_logical_reads), 0) AS total_reads,
            COALESCE(SUM(delta_logical_writes), 0) AS total_writes,
            COALESCE(SUM(delta_physical_reads), 0) AS total_physical_reads
        FROM procedure_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   sample_interval_seconds IS DISTINCT FROM 0
        AND   ($4::text[] IS NULL OR database_name = ANY($4))
        GROUP BY 1
        ORDER BY bucket
        """;

    /// <summary>
    /// Procedure-stats slicer buckets over [<paramref name="startUtc"/>, <paramref name="endUtc"/>], at the width <see cref="SlicerBuckets"/> picks for it.
    ///
    /// <para>#10111: the slicer reads the tier the grid below it reads (<see cref="ResolveProcedureStatsTierAsync"/>). A window the grid
    /// routes to the hourly rollup, drawn by the hour, reads the io hourly rollup for its whole hours when that rollup covers the window
    /// (<see cref="IoHourlyCoversWindow"/>), and raw rows only for the partial hours at its edges, so a month-wide strip does not read a
    /// month of raw rows. #10177: a window the grid reads from raw (a one-day pick) does the same once it holds
    /// <see cref="RankedFromRollupMinWholeHours"/> whole hours. Every bucket equals what <see cref="ProcStatsSlicerSql"/> answers over the same rows, and the rollup also
    /// answers the hours raw no longer holds. A window drawn by the minute (two hours or less), a window the rollup does not cover,
    /// and a window with no whole hour keep the raw read.</para>
    /// </summary>
    public async Task<List<TimeSliceBucket>> GetProcStatsSlicerDataAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default)
    {
        if (SlicerBuckets.MinutesFor(startUtc, endUtc) == SlicerHourlyMinutes)
        {
            var (rollups, coverage, tier) = await ResolveProcedureStatsTierAsync(DateTime.UtcNow, startUtc, cancellationToken);
            if (IoHourlyCoversWindow(rollups, coverage, TimescaleSupport.ProcedureStatsIoHourlyView, startUtc))
            {
                var fromClause = coverage.StitchedRelationSql(TimescaleSupport.ProcedureStatsIoHourlyView, "f", startUtc, RollupCoverage.StitchTier.Hourly);
                var ceiling = coverage.HourlyEndCeiling(TimescaleSupport.ProcedureStatsIoHourlyView, startUtc);
                /* #10177: a window the raw tier answers (a one-day pick) reads its whole hours from the rollup too, once it holds enough of
                   them to save a real read of raw rows (the grid above ranks the same way, TryReadTopProceduresRankedByRollupAsync). */
                if (ProcSlicerWholeHours(startUtc, endUtc, ceiling) is { } whole
                    && (tier == RetentionTier.Hourly || (whole.End - whole.Start).TotalHours >= RankedFromRollupMinWholeHours))
                {
                    return await ReadProcStatsSlicerHourlyAsync(fromClause, serverId, startUtc, endUtc, whole, databaseNames, cancellationToken);
                }
            }
        }

        return await ReadQueryStatsSlicerAsync(ProcStatsSlicerSql, serverId, startUtc, endUtc, databaseNames, cancellationToken);
    }

    /// <summary>
    /// #10111: the whole hours of (<paramref name="startUtc"/>, <paramref name="endUtc"/>] the hourly rollup answers exactly as the raw
    /// read does: from the first hour boundary AFTER the start (the raw read leaves out a row stamped on the start itself, and a rollup
    /// bucket that begins on the start would count it) to the last boundary at or before the end, and no later than the hour the
    /// rollup's materialization <paramref name="ceiling"/> falls in. The partial hours at either side are the strip's raw edges. Null
    /// when no whole hour is left, so the strip reads the window from raw.
    /// </summary>
    internal static (DateTime Start, DateTime End)? ProcSlicerWholeHours(DateTime startUtc, DateTime endUtc, DateTime? ceiling)
    {
        var start = SlicerBuckets.Floor(startUtc, SlicerHourlyMinutes).AddMinutes(SlicerHourlyMinutes);
        var end = SlicerBuckets.Floor(endUtc, SlicerHourlyMinutes);
        if (ceiling is { } c && c < end)
        {
            end = SlicerBuckets.Floor(c, SlicerHourlyMinutes);
        }

        return end > start ? (start, end) : null;
    }

    /// <summary>
    /// #10111: whether <see cref="GetProcStatsSlicerDataAsync"/> reads the hourly rollup over this window, told from what the grid's
    /// read of the same window reports (its tier and whether the io hourly rollup covers the window), so the banner knows the
    /// slicer's source without waiting for the slicer's read. The rollup's ceiling is not known here: a ceiling that leaves no whole
    /// hour leaves the grid no bucket either, and the banner then names raw's floor.
    /// </summary>
    internal static bool ProcStatsSlicerReadsRollup(string tier, bool ioRoute, DateTime startUtc, DateTime endUtc) =>
        tier == "hourly"
        && ioRoute
        && SlicerBuckets.MinutesFor(startUtc, endUtc) == SlicerHourlyMinutes
        && ProcSlicerWholeHours(startUtc, endUtc, ceiling: null) is not null;

    /// <summary>A procedure did work in the row: the rule <see cref="ProcStatsSlicerSql"/> counts procedures by (#5449).</summary>
    private const string ProcSlicerRawWorkedSql =
        "(COALESCE(delta_execution_count, 0) > 0 OR COALESCE(delta_worker_time, 0) > 0 OR COALESCE(delta_elapsed_time, 0) > 0)";

    /// <summary>
    /// #10111: the slicer's hourly-route statement over <paramref name="fromClause"/> (the io hourly rollup, spliced through
    /// <see cref="RollupCoverage.StitchedRelationSql"/>). Three parts, each stored row in at most one: raw rows in the partial hour at
    /// the window's start (($2, $6)), rollup buckets in the whole hours ([$6, $7)), and raw rows from the last whole hour to the
    /// window's end ([$7, $3], which also holds the hours past the rollup's ceiling). The rollup leaves a zero-interval row out, so
    /// both raw parts leave it out too, as <see cref="ProcStatsSlicerSql"/> does: a bucket reads the same whichever part it comes
    /// from. A rollup bucket counts as work when the largest delta in it is above zero, which is the raw rule over the rows it sums.
    /// The columns are the ones <see cref="ProcStatsSlicerSql"/> answers, in the same order. $1 server_id, $4 database names,
    /// $5 bucket minutes.
    /// </summary>
    internal static string BuildProcStatsSlicerHourlySql(string fromClause) => $"""
        WITH parts AS
        (
            SELECT
                collection_time AS t, object_name, {ProcSlicerRawWorkedSql} AS worked,
                delta_worker_time AS cpu, delta_elapsed_time AS elapsed,
                delta_logical_reads AS reads, delta_logical_writes AS writes, delta_physical_reads AS physical
            FROM procedure_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time < $6
            AND   sample_interval_seconds IS DISTINCT FROM 0
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            UNION ALL
            SELECT
                bucket, object_name,
                (COALESCE(execution_count_max, 0) > 0 OR COALESCE(worker_time_max, 0) > 0 OR COALESCE(elapsed_time_max, 0) > 0),
                worker_time_sum, elapsed_time_sum,
                logical_reads_sum, logical_writes_sum, physical_reads_sum
            FROM {fromClause}
            WHERE server_id = $1
            AND   bucket >= $6
            AND   bucket < $7
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            UNION ALL
            SELECT
                collection_time, object_name, {ProcSlicerRawWorkedSql},
                delta_worker_time, delta_elapsed_time,
                delta_logical_reads, delta_logical_writes, delta_physical_reads
            FROM procedure_stats
            WHERE server_id = $1
            AND   collection_time >= $7
            AND   collection_time <= $3
            AND   sample_interval_seconds IS DISTINCT FROM 0
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
        )
        SELECT
            date_bin(CAST($5 AS integer) * INTERVAL '1 minute', t, {TrendBucketSql.OriginSql}) AS bucket,
            COUNT(DISTINCT object_name) FILTER (WHERE worked) AS proc_count,
            COALESCE(SUM(cpu), 0) / 1000.0 AS total_cpu_ms,
            COALESCE(SUM(elapsed), 0) / 1000.0 AS total_elapsed_ms,
            COALESCE(SUM(reads), 0) AS total_reads,
            COALESCE(SUM(writes), 0) AS total_writes,
            COALESCE(SUM(physical), 0) AS total_physical_reads
        FROM parts
        GROUP BY 1
        ORDER BY bucket
        """;

    /// <summary>#10111: <see cref="BuildProcStatsSlicerHourlySql"/> read with the whole hours <paramref name="whole"/> and an hourly bucket.</summary>
    internal async Task<List<TimeSliceBucket>> ReadProcStatsSlicerHourlyAsync(
        string fromClause, int serverId, DateTime startUtc, DateTime endUtc, (DateTime Start, DateTime End) whole,
        IReadOnlyList<string>? databaseNames, CancellationToken cancellationToken)
    {
        await using var command = _dataSource.CreateCommand(BuildProcStatsSlicerHourlySql(fromClause));
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddServerWindowParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        command.Parameters.Add(new Npgsql.NpgsqlParameter<int> { TypedValue = SlicerHourlyMinutes });
        command.Parameters.Add(new Npgsql.NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(whole.Start, DateTimeKind.Unspecified) });
        command.Parameters.Add(new Npgsql.NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(whole.End, DateTimeKind.Unspecified) });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        return await ReadSlicerBucketsAsync(reader, cancellationToken);
    }
}
