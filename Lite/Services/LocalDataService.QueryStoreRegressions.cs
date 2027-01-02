/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>One Query Store regression row, the DuckDB twin of Darling's <c>DarlingQueryStoreRegressionReader.RegressionRow</c>.
/// Durations and CPU are ms (converted from stored microseconds), the percents are plain deltas. Logical reads are not reported (#5506, #6268).
/// <para>Both percents are NULLABLE (#3541 A12): each divides through <c>NULLIF(baseline, 0)</c>, so a zero baseline gives NULL, not 0.
/// A row flagged only for timeouts or errors can have no Regular runs on a side, so both percents are NULL.</para>
/// <para>#6268: <see cref="Aborted"/> and <see cref="Exception"/> are the other two groups of runs, and
/// <see cref="RegressionReason"/> says which of cost, timeouts and errors flagged the row.</para></summary>
public sealed class QueryStoreRegressionRow
{
    public string DatabaseName { get; set; } = "";
    public long QueryId { get; set; }
    public double BaselineDurationMs { get; set; }
    public double RecentDurationMs { get; set; }
    public double? DurationRegressionPercent { get; set; }
    public double BaselineCpuMs { get; set; }
    public double RecentCpuMs { get; set; }
    public double? CpuRegressionPercent { get; set; }
    public double AdditionalDurationMs { get; set; }
    public long BaselineExecCount { get; set; }
    public long RecentExecCount { get; set; }
    public int BaselinePlanCount { get; set; }
    public int RecentPlanCount { get; set; }
    public string Severity { get; set; } = "";
    public string QueryTextSample { get; set; } = "";
    public DateTime? LastExecutionTime { get; set; }
    /// <summary>#6128: every regression that passed the gate, before the row cap. The same value on every row of one read.</summary>
    public long TotalCount { get; set; }
    /// <summary>#6268: why the row is listed: cost, timeouts, errors, or a comma-separated combination in that order.</summary>
    public string RegressionReason { get; set; } = "";
    public double? BaselineRegularPerHour { get; set; }
    public double? RecentRegularPerHour { get; set; }
    public QueryStoreRunGroup Aborted { get; set; } = new();
    public QueryStoreRunGroup Exception { get; set; } = new();

    /* Flat names for the grid: its column filters read a property by name. */
    public string LastExecutionTimeLocal => ServerTimeHelper.FormatServerTime(LastExecutionTime);
    public long BaselineAbortedCount => Aborted.BaselineCount;
    public double? BaselineAbortedCpuMs => Aborted.BaselineCpuMs;
    public double? BaselineAbortedDurationMs => Aborted.BaselineDurationMs;
    public double? BaselineAbortedPerHour => Aborted.BaselinePerHour;
    public long RecentAbortedCount => Aborted.RecentCount;
    public double? RecentAbortedCpuMs => Aborted.RecentCpuMs;
    public double? RecentAbortedDurationMs => Aborted.RecentDurationMs;
    public double? RecentAbortedPerHour => Aborted.RecentPerHour;
    public long BaselineExceptionCount => Exception.BaselineCount;
    public double? BaselineExceptionCpuMs => Exception.BaselineCpuMs;
    public double? BaselineExceptionDurationMs => Exception.BaselineDurationMs;
    public double? BaselineExceptionPerHour => Exception.BaselinePerHour;
    public long RecentExceptionCount => Exception.RecentCount;
    public double? RecentExceptionCpuMs => Exception.RecentCpuMs;
    public double? RecentExceptionDurationMs => Exception.RecentDurationMs;
    public double? RecentExceptionPerHour => Exception.RecentPerHour;
}

/// <summary>One group of runs (Aborted or Exception, #6268) of one query: the execution count and the per-execution CPU and
/// duration (ms, weighted by execution count, null when the count is 0), and the count per hour, for the baseline and for the
/// recent window. Darling twin: <c>DarlingQueryStoreRegressionReader.RunGroup</c>.</summary>
public sealed class QueryStoreRunGroup
{
    public long BaselineCount { get; set; }
    public long RecentCount { get; set; }
    public double? BaselineCpuMs { get; set; }
    public double? RecentCpuMs { get; set; }
    public double? BaselineDurationMs { get; set; }
    public double? RecentDurationMs { get; set; }
    public double? BaselinePerHour { get; set; }
    public double? RecentPerHour { get; set; }
}

/*
 * The Query Store regressions read (#2484) - Lite's port of Darling's, which is itself the viewer's port
 * of the Dashboard's report.query_store_regressions inline TVF. Two windowed passes over the SAME
 * v_query_store_stats view: BASELINE is a fixed lookback before the window start, RECENT is the window.
 *
 * Both arms are DEDUPED first, and that is correctness rather than performance. Query Store rows are
 * CUMULATIVE per-interval snapshots and the collector re-fetches an open interval every cycle, so the same
 * interval is stored repeatedly with a growing execution_count. This read is the most exposed of any to
 * that: the baseline arm and the recent arm can have systematically different re-collection density per
 * interval - which alone moves the averages the regression percent is computed from and the 25% CPU gate,
 * manufacturing and hiding regressions for reasons that have nothing to do with the query.
 *
 * #6268 (Darling's #5506): THREE groups of runs are read per query, side by side: Regular (the cost the gate compares), Aborted
 * (timeouts, cancels) and Exception (errors). Counting only Regular runs hides what a timeout or an error does (one 30 s timeout
 * among 1,000 fast runs barely moves an average), and blending them into one average would hide it the same way. Cost is the
 * Regular runs' CPU and duration per execution, WEIGHTED by execution count (the summed cost over the summed executions, not an
 * average of interval averages), for both sides. A query is flagged for COST (Regular CPU up more than CostGatePercent,
 * with at least CostMinAddedCpuMs of added CPU over the window, #6781), for TIMEOUTS or ERRORS (that group's per-hour rate in the recent window at least FailureRateMultiple times the baseline's, or any at
 * all where the baseline had none, with at least FailureMinRecentRuns such runs in the recent window), or for several. The
 * thresholds are QueryStoreRegressionRules', shared with Darling. Logical reads are not read at all.
 *
 * Differences from Darling's, none of them in which rows the read returns: the query-text sample comes only from the fact rows
 * (Darling resolves it from collect.query_store_text, #2150, a Darling-store table Lite has no equivalent of); Lite keeps no
 * per-day totals table, so the baseline always comes from the fact rows. An interval belongs to the baseline or the recent
 * window by the last_execution_time of its latest snapshot (#7875, the line Darling's read splits on), so one that has a snapshot
 * on each side of the window start is counted on one side only.
 */
public partial class LocalDataService
{
    /// <summary>
    /// The baseline lookback (Darling's #4195 twin): a fixed 7 days ending at the recent window's start, so the baseline does not
    /// track how much history retention holds. A regression against a baseline older than 7 days is not caught.
    /// </summary>
    public const int BaselineLookbackDays = 7;

    /// <summary>Test seam (#9362): how many separate coverage probes this service has run. The empty answer of
    /// get_query_store_regressions reads the facts from the regressions statement, so it makes none with no database filter and
    /// one (the server-wide question) with one.</summary>
    internal int QueryStoreRegressionCoverageProbes { get; private set; }

    /// <summary>
    /// The queries whose Query Store performance got worse over [now - <paramref name="hoursBack"/>, now] compared with a fixed
    /// <see cref="BaselineLookbackDays"/>-day baseline ending at the window's start: Regular cost per execution up, or Aborted (timeouts)
    /// or Exception (errors) runs up (#6268). Cost rows come first, ranked by execution-count-weighted extra duration. Rows listed only for
    /// timeouts or errors follow and take at most <c>maxRows / FailureShareDivisor</c> slots (more when the cost rows leave room).
    /// </summary>
    public async Task<List<QueryStoreRegressionRow>> GetQueryStoreRegressionsAsync(
        int serverId, int hoursBack = 24, int maxRows = 50, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null,
        IReadOnlyList<string>? excludedDatabases = null, DateTime? dataStartUtc = null) =>
        (await GetQueryStoreRegressionsWithCoverageAsync(serverId, hoursBack, maxRows, databaseNames, asOfUtc, excludedDatabases, dataStartUtc)).Rows;

    /// <summary>
    /// #9362: <see cref="GetQueryStoreRegressionsAsync"/> plus the two coverage facts of <see cref="GetQueryStoreRegressionCoverageAsync"/>,
    /// answered by the same statement from the same deduped rows (narrowed to <paramref name="databaseNames"/>, not by
    /// <paramref name="excludedDatabases"/>, as the probe is). The empty answer reads them here and makes no second pass over the archive.
    /// </summary>
    public async Task<(List<QueryStoreRegressionRow> Rows, bool HasBaseline, bool HasRecent)> GetQueryStoreRegressionsWithCoverageAsync(
        int serverId, int hoursBack = 24, int maxRows = 50, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null,
        IReadOnlyList<string>? excludedDatabases = null, DateTime? dataStartUtc = null, DateTime? fromDate = null, DateTime? toDate = null)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);
        var baselineStartTime = startTime.AddDays(-BaselineLookbackDays);

        /* #6750: where the server's Query Store data starts, the instant the tool's window notice reports as effective_start
           (McpQueryTools.EffectiveWindowStart over GetQueryWindowFloorAsync). The tool already probes it for that notice, so it
           passes the answer in (dataStartUtc) and the read makes no second probe. A caller that passes none gets the same probe
           here: one MIN over the rows from the baseline's start, and one more only when that row sits after the start. It is
           read before this read's own connection opens, as the probe opens one of its own. It only DIVIDES: the row filters
           below keep the baseline's start. */
        var dataStart = dataStartUtc
            ?? Mcp.McpQueryTools.EffectiveWindowStart(
                await GetQueryWindowFloorAsync(QueryWindowRelation.QueryStoreStats, serverId, baselineStartTime, endTime), baselineStartTime);

        /* #7256: a window that starts after the newest archived row reads the hot table alone (the plan). #11245: otherwise the read takes
           the archive's derived newest-row files in place of every snapshot row of the baseline and the window (QueryStoreReducedSource). */
        var archivePlan = await PlanArchiveReadAsync(CancellationToken.None, new ArchiveWindow("query_store_stats", "collection_time", baselineStartTime));
        return await ReadAsync(archivePlan);

        async Task<(List<QueryStoreRegressionRow> Rows, bool HasBaseline, bool HasRecent)> ReadAsync(ArchiveReadPlan plan)
        {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var dbClause = BuildDbInClause(databaseNames, "database_name", 4, out var dbValues);
        var baselineParamIndex = 4 + dbValues.Count;
        var limitIndex = baselineParamIndex + 1;
        /* #6654: the databases the server dropped, left out of the candidates before the rank and the cap (the exclusion binds after the limit). */
        var excludeClause = BuildDbExcludeClause(excludedDatabases, "f.database_name", limitIndex + 1, out var excludeValues);

        /* The per-hour rates divide by the hours each side HOLDS (#6750), not the hours its window names: the baseline is
           [baseline start, window start) and the store holds it from the data start, the recent window [window start, window end]
           and the store holds it from the later of the two. Both are numbers computed here, written as invariant literals. A side
           that holds no hour divides by NULL, so its per-hour rate is NULL as Darling's NULLIF gives (a zero literal would depend
           on the engine's division by zero). When the store holds the whole baseline the two equal the old whole windows.
           #7875: a baseline that holds no hours counts as empty, as Darling's gates count it (base_hours = 0). The baseline rows are
           filtered on the interval's last_execution_time now, so the baseline can have rows while it holds no hours: the data start
           is at or after the window start and the first collection picked up an interval that ran before it. Its timeout and error
           counts are then not compared (baseEmpty below), a query with enough recent runs is listed as against an empty baseline, and
           its per-hour rates stay NULL. */
        static string Hours(TimeSpan held) => held > TimeSpan.Zero ? held.TotalHours.ToString("R", CultureInfo.InvariantCulture) : "CAST(NULL AS DOUBLE)";
        var baseHours = Hours(startTime - (dataStart > baselineStartTime ? dataStart : baselineStartTime));
        var recentHours = Hours(endTime - (dataStart > startTime ? dataStart : startTime));
        var baseEmpty = (startTime - (dataStart > baselineStartTime ? dataStart : baselineStartTime)) > TimeSpan.Zero ? "FALSE" : "TRUE";
        var limit = "CAST($" + limitIndex + " AS INTEGER)";

        command.CommandText = RegressionsSql(dbClause, baselineParamIndex, excludeClause, baseHours, recentHours, baseEmpty, limit);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        command.Parameters.Add(new DuckDBParameter { Value = baselineStartTime });
        command.Parameters.Add(new DuckDBParameter { Value = maxRows });
        foreach (var excluded in excludeValues)
            command.Parameters.Add(new DuckDBParameter { Value = excluded });

        var pageRows = new List<RegressionPageRow>();
        var hasBaseline = false;
        var hasRecent = false;

        /* #11245: the source is built and the statement read in one read transaction, so the pre-queries and the statement see one
           snapshot. The source adds its parameters after the statement's own. */
        await QueryStoreReducedSource.RunAsync(
            connection.Connection, _duckDb, plan, serverId, [new QueryStoreReducedSource.Window(baselineStartTime, endTime)],
            async source =>
            {
                command.CommandText = source.Apply(command, command.CommandText);
                using var reader = await command.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                {
                    /* #9362: the coverage facts ride on every row, whatever the page holds. A NULL page_ord is the one row an empty page leaves. */
                    hasBaseline = reader.GetBoolean(40);
                    hasRecent = reader.GetBoolean(41);
                    if (reader.IsDBNull(39))
                        continue;

                    var row = ReadRegressionRow(reader);
                    pageRows.Add(new RegressionPageRow(
                        row, reader.GetBoolean(17),
                        new TextKey(row.DatabaseName, row.QueryId, reader.IsDBNull(42) ? null : reader.GetString(42), reader.GetInt64(14), reader.GetDateTime(16)),
                        reader.GetBoolean(43)
                            ? new TextKey(row.DatabaseName, row.QueryId, reader.GetString(46), reader.GetInt64(44), reader.GetDateTime(45))
                            : null,
                        ReadOwnFailures(reader, 47), ReadOwnFailures(reader, 51)));
                }

                return 0;
            },
            CancellationToken.None, QueryStoreReducedSource.Kind.Regressions);

        var relation = plan.SourceFor("query_store_stats");

        var toJudge = pageRows.Where(p => p.OtherHashBaseline is not null).ToList();
        var texts = await ReadTextsAsync(connection, serverId, relation, toJudge.SelectMany(p => new[] { p.Recent, p.OtherHashBaseline! }), baselineStartTime, endTime);
        var staying = pageRows.Select(p => Judge(p, texts)).OfType<RegressionPageRow>().ToList();
        var listed = CutToLimit(staying, maxRows);

        /* #5381: the text sample, read by key for the listed rows only, from the latest kept row of each query. */
        var samples = await ReadTextsAsync(connection, serverId, relation, listed.Select(p => p.Recent), startTime, endTime);
        foreach (var page in listed)
        {
            page.Row.QueryTextSample = samples.GetValueOrDefault(page.Recent, "");
            page.Row.TotalCount -= pageRows.Count - staying.Count;
        }

        return (listed.ConvertAll(p => p.Row), hasBaseline, hasRecent);
        }
    }

    /// <summary>
    /// The text of each named row. A row that holds none takes the text its query has under the same hash after <paramref name="windowStart"/>
    /// (#11659: one read for all such rows). A key with no text is absent.
    /// </summary>
    private static async Task<Dictionary<TextKey, string>> ReadTextsAsync(
        LockedConnection connection, int serverId, string relation, IEnumerable<TextKey> wanted, DateTime windowStart, DateTime endTime)
    {
        var keys = wanted.Distinct().ToList();
        var found = new Dictionary<TextKey, string>();
        if (keys.Count == 0)
            return found;

        var byRow = await ReadQueryStoreTextByRowAsync(connection, serverId, keys.Select(k => (k.CollectionId, k.CollectionTime)), relation);
        var without = new List<TextKey>();
        foreach (var key in keys)
        {
            if (byRow.TryGetValue((key.CollectionId, key.CollectionTime), out var text) && text is not null)
                found[key] = text;
            else
                without.Add(key);
        }

        if (without.Count > 0)
        {
            var byHash = await ReadQueryStoreWindowTextsAsync(
                connection, serverId, without.Select(k => (k.DatabaseName, k.QueryId, k.QueryHash)), windowStart, endTime);
            foreach (var key in without)
            {
                if (byHash.TryGetValue((key.DatabaseName, key.QueryId, key.QueryHash), out var text))
                    found[key] = text;
            }
        }

        return found;
    }

    /// <summary>
    /// #14177: whether a baseline under another hash is another statement's, under a reused query_id: only when its text is another one too.
    /// A text that is not stored or was withheld proves nothing, so that query is compared as any other.
    /// </summary>
    private static bool IsAnotherStatement(Dictionary<TextKey, string> texts, TextKey recentKey, TextKey baselineKey) =>
        texts.TryGetValue(recentKey, out var recent) && texts.TryGetValue(baselineKey, out var baseline)
        && recent != SensitiveStatements.PlaceholderText && baseline != SensitiveStatements.PlaceholderText
        && !string.Equals(recent, baseline, StringComparison.Ordinal);

    /// <summary>The <c>query_store_stats</c> row a text is read from, and the query and hash it belongs to.</summary>
    private sealed record TextKey(string DatabaseName, long QueryId, string? QueryHash, long CollectionId, DateTime CollectionTime);

    /// <summary>One row of the statement's page. <c>OtherHashBaseline</c> is the oldest baseline row when its hash is not the recent one's.
    /// <c>OwnAborted</c> and <c>OwnException</c> are then the recent failures under the recent hash, with no baseline.</summary>
    private sealed record RegressionPageRow(
        QueryStoreRegressionRow Row, bool IsCost, TextKey Recent, TextKey? OtherHashBaseline, QueryStoreRunGroup OwnAborted, QueryStoreRunGroup OwnException);

    /// <summary>
    /// #14603: the page row as it is listed, or null when it leaves. Another statement's baseline is no baseline: the cost is not compared, and
    /// the recent statement's own failures are judged as a new query's. Under one statement, a row with no reason of its own leaves.
    /// </summary>
    private static RegressionPageRow? Judge(RegressionPageRow page, Dictionary<TextKey, string> texts)
    {
        var row = page.Row;
        if (page.OtherHashBaseline is null || !IsAnotherStatement(texts, page.Recent, page.OtherHashBaseline))
            return row.RegressionReason.Length > 0 ? page : null;

        var reasons = new List<string>(2);
        if (page.OwnAborted.RecentCount >= QueryStoreRegressionRules.FailureMinRecentRuns) reasons.Add("timeouts");
        if (page.OwnException.RecentCount >= QueryStoreRegressionRules.FailureMinRecentRuns) reasons.Add("errors");
        if (reasons.Count == 0)
            return null;

        row.RegressionReason = string.Join(",", reasons);
        row.Severity = "HIGH";
        row.BaselineDurationMs = 0;
        row.BaselineCpuMs = 0;
        row.DurationRegressionPercent = null;
        row.CpuRegressionPercent = null;
        row.AdditionalDurationMs = 0;
        row.BaselineExecCount = 0;
        row.BaselinePlanCount = 0;
        row.BaselineRegularPerHour = null;
        row.Aborted = page.OwnAborted;
        row.Exception = page.OwnException;
        return page with { IsCost = false };
    }

    /// <summary>
    /// The list of at most <paramref name="maxRows"/> rows, in the final order (a judged row can have changed its class and its count): rows listed only for timeouts or errors take their share of the
    /// limit, or more when the cost rows leave places free, and the cost rows take the rest.
    /// </summary>
    private static List<RegressionPageRow> CutToLimit(List<RegressionPageRow> page, int maxRows)
    {
        var costs = page.Count(p => p.IsCost);
        var failures = page.Count - costs;
        var failureSlots = Math.Max(Math.Min(failures, maxRows / QueryStoreRegressionRules.FailureShareDivisor), Math.Min(failures, maxRows - costs));
        var ordered = page
            .OrderByDescending(p => p.IsCost ? p.Row.AdditionalDurationMs : 0)
            .ThenByDescending(p => p.Row.RecentAbortedCount + p.Row.RecentExceptionCount)
            .ThenBy(p => p.Row.DatabaseName, StringComparer.Ordinal)
            .ThenBy(p => p.Row.QueryId)
            .ToList();
        return ordered.Where(p => p.IsCost).Take(maxRows - failureSlots)
            .Concat(ordered.Where(p => !p.IsCost).Take(failureSlots))
            .ToList();
    }

    /// <summary>
    /// #9362: the regressions statement. The page is a CTE so the one statement also answers the coverage facts (<c>has_baseline</c>,
    /// <c>has_recent</c>), and each page row carries <c>page_ord</c> to tell it from the all-NULL row an empty page leaves.
    /// The page is every row that must be judged by its text first (<c>hash_differs</c>, #14177), plus the other rows that can have a place once
    /// those are judged: <see cref="Judge"/> and <see cref="CutToLimit"/> make the list. <c>internal</c> for tests.
    /// </summary>
    internal static string RegressionsSql(
        string dbClause, int baselineParamIndex, string excludeClause, string baseHours, string recentHours, string baseEmpty, string limit)
    {
        return @"
WITH latest AS (
    /* LOAD-BEARING (correctness, not just perf) - #1841. Keep the LATEST cumulative snapshot per
       interval before aggregating; see the file header for why this read is the most exposed to it. Every outcome is
       kept (#6268): the Regular cost below and the Aborted and Exception counts are separate FILTERs over this set.
       #7875: ONE dedupe over the whole span, baseline start to window end. Two arms, each deduping inside its own
       collection_time range, kept an interval that has a snapshot on each side of the window start as the latest of the
       baseline AND the latest of the recent window, counting its executions in both. The interval's latest snapshot is
       now assigned to one side by its last_execution_time, the line Darling's read splits on (#6750). */
    SELECT
        collection_id,
        collection_time,
        database_name,
        query_id,
        query_hash,
        plan_id,
        execution_type_desc,
        execution_count,
        avg_duration_us,
        avg_cpu_time_us,
        last_execution_time,
        ROW_NUMBER() OVER
        (
            PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
            ORDER BY collection_time DESC, execution_count DESC
        ) AS rn
    FROM /*QSS*/v_query_store_stats
    WHERE server_id = $1
    AND   collection_time >= $" + baselineParamIndex + @"
    AND   collection_time <= $3" + dbClause + @"
),
deduped_baseline AS (
    SELECT
        collection_id,
        collection_time,
        database_name,
        query_id,
        query_hash,
        plan_id,
        execution_type_desc,
        execution_count,
        avg_duration_us,
        avg_cpu_time_us,
        rn
    FROM latest
    WHERE rn = 1
    AND   last_execution_time >= $" + baselineParamIndex + @"
    AND   last_execution_time < $2
),
deduped_recent AS (
    SELECT
        collection_id,
        collection_time,
        database_name,
        query_id,
        query_hash,
        plan_id,
        execution_type_desc,
        execution_count,
        avg_duration_us,
        avg_cpu_time_us,
        last_execution_time,
        rn
    FROM latest
    WHERE rn = 1
    AND   last_execution_time >= $2
),
baseline_performance AS (
    SELECT
        database_name,
        query_id,
        /* The oldest kept row: an id reused inside the baseline has the earlier statement there, and its later rows are the recent statement's. */
        arg_min({'collection_id': collection_id, 'collection_time': collection_time, 'query_hash': query_hash}, (collection_time, collection_id)) AS oldest,
        SUM(CAST(avg_duration_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Regular')
            / NULLIF(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Regular'), 0) / 1000.0 AS avg_duration_ms,
        SUM(CAST(avg_cpu_time_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Regular')
            / NULLIF(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Regular'), 0) / 1000.0 AS avg_cpu_time_ms,
        CAST(COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Regular'), 0) AS BIGINT) AS exec_count,
        CAST(COUNT(DISTINCT plan_id) FILTER (WHERE execution_type_desc = 'Regular') AS INTEGER) AS plan_count,
        CAST(COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Aborted'), 0) AS BIGINT) AS aborted_execs,
        SUM(CAST(avg_cpu_time_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Aborted') AS aborted_cpu_us,
        SUM(CAST(avg_duration_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Aborted') AS aborted_dur_us,
        CAST(COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Exception'), 0) AS BIGINT) AS exception_execs,
        SUM(CAST(avg_cpu_time_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Exception') AS exception_cpu_us,
        SUM(CAST(avg_duration_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Exception') AS exception_dur_us
    FROM deduped_baseline
    WHERE rn = 1
    GROUP BY database_name, query_id
),
recent_performance AS (
    SELECT
        database_name,
        query_id,
        /* The newest kept row: its hash, and the key its text is read by. Both columns of the order are NOT NULL. */
        arg_max({'collection_id': collection_id, 'collection_time': collection_time, 'query_hash': query_hash}, (collection_time, collection_id)) AS newest,
        SUM(CAST(avg_duration_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Regular')
            / NULLIF(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Regular'), 0) / 1000.0 AS avg_duration_ms,
        SUM(CAST(avg_cpu_time_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Regular')
            / NULLIF(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Regular'), 0) / 1000.0 AS avg_cpu_time_ms,
        CAST(COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Regular'), 0) AS BIGINT) AS exec_count,
        CAST(COUNT(DISTINCT plan_id) FILTER (WHERE execution_type_desc = 'Regular') AS INTEGER) AS plan_count,
        CAST(COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Aborted'), 0) AS BIGINT) AS aborted_execs,
        SUM(CAST(avg_cpu_time_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Aborted') AS aborted_cpu_us,
        SUM(CAST(avg_duration_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Aborted') AS aborted_dur_us,
        CAST(COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Exception'), 0) AS BIGINT) AS exception_execs,
        SUM(CAST(avg_cpu_time_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Exception') AS exception_cpu_us,
        SUM(CAST(avg_duration_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Exception') AS exception_dur_us,
        COALESCE(MAX(last_execution_time) FILTER (WHERE execution_type_desc = 'Regular'), MAX(last_execution_time)) AS last_execution_time
    FROM deduped_recent
    WHERE rn = 1
    GROUP BY database_name, query_id
),
/* #6268: a query is a candidate when it has recent Regular runs, or recent Aborted or Exception runs reaching the minimum. */
candidates AS (
    SELECT database_name, query_id
    FROM recent_performance
    WHERE exec_count > 0
    OR    aborted_execs >= " + QueryStoreRegressionRules.FailureMinRecentRuns + @"
    OR    exception_execs >= " + QueryStoreRegressionRules.FailureMinRecentRuns + @"
),
joined AS (
    SELECT
        k.database_name,
        k.query_id,
        b.avg_duration_ms AS base_dur_ms,
        r.avg_duration_ms AS recent_dur_ms,
        b.avg_cpu_time_ms AS base_cpu_ms,
        r.avg_cpu_time_ms AS recent_cpu_ms,
        COALESCE(b.exec_count, 0) AS base_execs,
        r.exec_count AS recent_execs,
        COALESCE(b.plan_count, 0) AS base_plans,
        r.plan_count AS recent_plans,
        r.last_execution_time,
        COALESCE(b.aborted_execs, 0) AS base_aborted_execs,
        r.aborted_execs AS recent_aborted_execs,
        b.aborted_cpu_us AS base_aborted_cpu_us,
        r.aborted_cpu_us AS recent_aborted_cpu_us,
        b.aborted_dur_us AS base_aborted_dur_us,
        r.aborted_dur_us AS recent_aborted_dur_us,
        COALESCE(b.exception_execs, 0) AS base_exception_execs,
        r.exception_execs AS recent_exception_execs,
        b.exception_cpu_us AS base_exception_cpu_us,
        r.exception_cpu_us AS recent_exception_cpu_us,
        b.exception_dur_us AS base_exception_dur_us,
        r.exception_dur_us AS recent_exception_dur_us,
        b.oldest AS base_oldest,
        r.newest AS recent_newest,
        /* #14177: maybe another statement under a reused query_id. The hash alone does not tell, the read compares the texts. */
        COALESCE(b.oldest.query_hash <> r.newest.query_hash, FALSE) AS hash_differs
    FROM candidates AS k
    JOIN recent_performance AS r ON r.database_name = k.database_name AND r.query_id = k.query_id
    LEFT JOIN baseline_performance AS b ON b.database_name = k.database_name AND b.query_id = k.query_id
),
/* #14603: the recent failures under the recent hash, for the rows whose baseline has another one. */
own_failures AS (
    SELECT
        d.database_name,
        d.query_id,
        CAST(COALESCE(SUM(d.execution_count) FILTER (WHERE d.execution_type_desc = 'Aborted'), 0) AS BIGINT) AS aborted_execs,
        SUM(CAST(d.avg_cpu_time_us AS DOUBLE PRECISION) * d.execution_count) FILTER (WHERE d.execution_type_desc = 'Aborted') AS aborted_cpu_us,
        SUM(CAST(d.avg_duration_us AS DOUBLE PRECISION) * d.execution_count) FILTER (WHERE d.execution_type_desc = 'Aborted') AS aborted_dur_us,
        CAST(COALESCE(SUM(d.execution_count) FILTER (WHERE d.execution_type_desc = 'Exception'), 0) AS BIGINT) AS exception_execs,
        SUM(CAST(d.avg_cpu_time_us AS DOUBLE PRECISION) * d.execution_count) FILTER (WHERE d.execution_type_desc = 'Exception') AS exception_cpu_us,
        SUM(CAST(d.avg_duration_us AS DOUBLE PRECISION) * d.execution_count) FILTER (WHERE d.execution_type_desc = 'Exception') AS exception_dur_us
    FROM deduped_recent AS d
    JOIN joined AS j ON j.database_name = d.database_name AND j.query_id = d.query_id AND j.recent_newest.query_hash = d.query_hash
    WHERE j.hash_differs
    AND   d.execution_type_desc IN ('Aborted', 'Exception')
    GROUP BY d.database_name, d.query_id
),
flagged AS (
    SELECT
        j.*,
        COALESCE(o.aborted_execs, 0) AS own_aborted_execs,
        o.aborted_cpu_us AS own_aborted_cpu_us,
        o.aborted_dur_us AS own_aborted_dur_us,
        COALESCE(o.exception_execs, 0) AS own_exception_execs,
        o.exception_cpu_us AS own_exception_cpu_us,
        o.exception_dur_us AS own_exception_dur_us,
        /* The row is a failure row if its texts turn out to be two statements'. */
        COALESCE(o.aborted_execs >= " + QueryStoreRegressionRules.FailureMinRecentRuns + @"
            OR o.exception_execs >= " + QueryStoreRegressionRules.FailureMinRecentRuns + @", FALSE) AS fails_if_reused,
        (j.recent_dur_ms - j.base_dur_ms) * 100.0 / NULLIF(j.base_dur_ms, 0) AS duration_regression_percent,
        (j.recent_cpu_ms - j.base_cpu_ms) * 100.0 / NULLIF(j.base_cpu_ms, 0) AS cpu_regression_percent,
        " + QueryStoreRegressionRules.CostTestSql("j") + @" AS is_cost,
        COALESCE(j.recent_aborted_execs >= " + QueryStoreRegressionRules.FailureMinRecentRuns + @"
            AND (j.base_aborted_execs = 0 OR " + baseEmpty + @"
                 OR (j.recent_aborted_execs / " + recentHours + @") >= " + QueryStoreRegressionRules.FailureRateMultiple + @" * (j.base_aborted_execs / " + baseHours + @")), false) AS is_timeouts,
        COALESCE(j.recent_exception_execs >= " + QueryStoreRegressionRules.FailureMinRecentRuns + @"
            AND (j.base_exception_execs = 0 OR " + baseEmpty + @"
                 OR (j.recent_exception_execs / " + recentHours + @") >= " + QueryStoreRegressionRules.FailureRateMultiple + @" * (j.base_exception_execs / " + baseHours + @")), false) AS is_errors
    FROM joined AS j
    LEFT JOIN own_failures AS o ON o.database_name = j.database_name AND o.query_id = j.query_id
),
qualified AS (
    SELECT
        f.*,
        /* A cost row keeps the duration bands (CRITICAL over 100%, HIGH over 50%, MEDIUM over 25%, else LOW),
           except that a cost row which added under a minute of duration over the window and under a second per run is LOW
           whatever its percent (#7592). A failure row is
           HIGH when its rate is at least FailureHighMultiple times the baseline's or the baseline had none, else MEDIUM; a row with
           both takes the higher band. A failure never reads CRITICAL. */
        CASE
            WHEN NOT f.is_cost THEN 0
            WHEN " + QueryStoreRegressionRules.GradeFloorSql("f") + @" THEN 1
            WHEN f.duration_regression_percent > 100 THEN 4
            WHEN f.duration_regression_percent > 50 THEN 3
            WHEN f.duration_regression_percent > 25 THEN 2
            ELSE 1
        END AS cost_rank,
        GREATEST(
            CASE WHEN NOT f.is_timeouts THEN 0
                 WHEN f.base_aborted_execs = 0 OR " + baseEmpty + @"
                      OR (f.recent_aborted_execs / " + recentHours + @") >= " + QueryStoreRegressionRules.FailureHighMultiple + @" * (f.base_aborted_execs / " + baseHours + @") THEN 3
                 ELSE 2 END,
            CASE WHEN NOT f.is_errors THEN 0
                 WHEN f.base_exception_execs = 0 OR " + baseEmpty + @"
                      OR (f.recent_exception_execs / " + recentHours + @") >= " + QueryStoreRegressionRules.FailureHighMultiple + @" * (f.base_exception_execs / " + baseHours + @") THEN 3
                 ELSE 2 END) AS failure_rank,
        (f.recent_dur_ms - f.base_dur_ms) * f.recent_execs AS additional_duration_ms
    FROM flagged AS f
    WHERE (f.is_cost OR f.is_timeouts OR f.is_errors OR f.fails_if_reused)" + excludeClause + @"
),
ranked AS (
    SELECT
        q.*,
        /* The place among the rows with no hash difference, which are certain to stay. */
        COUNT(*) FILTER (WHERE NOT q.hash_differs) OVER
        (
            PARTITION BY q.is_cost
            ORDER BY CASE WHEN q.is_cost THEN COALESCE(q.additional_duration_ms, 0) ELSE CAST(q.recent_aborted_execs + q.recent_exception_execs AS DOUBLE PRECISION) END DESC,
                     q.database_name, q.query_id
            ROWS UNBOUNDED PRECEDING
        ) AS certain_rn,
        COUNT(*) OVER () AS total_count
    FROM qualified AS q
),
slots AS (
    /* Failure-only rows: their share of the cap, or more when the cost rows leave slots free. Cost rows take the rest. A row
       whose hash differs can end as a cost row, as a failure row, or leave, so each class gets the most places it can have in any outcome. */
    SELECT
        " + limit + @" - GREATEST(LEAST(certain_failures, " + limit + @" // " + QueryStoreRegressionRules.FailureShareDivisor + @"),
                 LEAST(certain_failures, " + limit + @" - cost_total)) AS cost_slots,
        GREATEST(LEAST(failure_total, " + limit + @" // " + QueryStoreRegressionRules.FailureShareDivisor + @"),
                 LEAST(failure_total, " + limit + @" - certain_costs)) AS failure_slots
    FROM
    (
        SELECT
            COUNT(*) FILTER (WHERE is_cost) AS cost_total,
            COUNT(*) FILTER (WHERE NOT is_cost OR fails_if_reused) AS failure_total,
            COUNT(*) FILTER (WHERE is_cost AND NOT hash_differs) AS certain_costs,
            COUNT(*) FILTER (WHERE NOT is_cost AND NOT hash_differs) AS certain_failures
        FROM ranked
    ) t
),
page AS (
SELECT
    r.database_name,
    r.query_id,
    r.base_dur_ms AS baseline_duration_ms,
    r.recent_dur_ms AS recent_duration_ms,
    r.duration_regression_percent,
    r.base_cpu_ms AS baseline_cpu_ms,
    r.recent_cpu_ms AS recent_cpu_ms,
    r.cpu_regression_percent,
    COALESCE(r.additional_duration_ms, 0) AS additional_duration_ms,
    r.base_execs AS baseline_exec_count,
    r.recent_execs AS recent_exec_count,
    r.base_plans AS baseline_plan_count,
    r.recent_plans AS recent_plan_count,
    CASE GREATEST(r.cost_rank, r.failure_rank)
        WHEN 4 THEN 'CRITICAL'
        WHEN 3 THEN 'HIGH'
        WHEN 2 THEN 'MEDIUM'
        ELSE 'LOW'
    END AS severity,
    r.recent_newest.collection_id AS text_collection_id,
    r.last_execution_time,
    r.recent_newest.collection_time AS text_collection_time,
    r.is_cost,
    r.is_timeouts,
    r.is_errors,
    r.base_aborted_execs AS base_aborted_count,
    r.recent_aborted_execs AS recent_aborted_count,
    r.base_aborted_cpu_us / NULLIF(r.base_aborted_execs, 0) / 1000.0 AS base_aborted_cpu_ms,
    r.recent_aborted_cpu_us / NULLIF(r.recent_aborted_execs, 0) / 1000.0 AS recent_aborted_cpu_ms,
    r.base_aborted_dur_us / NULLIF(r.base_aborted_execs, 0) / 1000.0 AS base_aborted_dur_ms,
    r.recent_aborted_dur_us / NULLIF(r.recent_aborted_execs, 0) / 1000.0 AS recent_aborted_dur_ms,
    r.base_exception_execs AS base_exception_count,
    r.recent_exception_execs AS recent_exception_count,
    r.base_exception_cpu_us / NULLIF(r.base_exception_execs, 0) / 1000.0 AS base_exception_cpu_ms,
    r.recent_exception_cpu_us / NULLIF(r.recent_exception_execs, 0) / 1000.0 AS recent_exception_cpu_ms,
    r.base_exception_dur_us / NULLIF(r.base_exception_execs, 0) / 1000.0 AS base_exception_dur_ms,
    r.recent_exception_dur_us / NULLIF(r.recent_exception_execs, 0) / 1000.0 AS recent_exception_dur_ms,
    /* Executions per hour, so the baseline (7 days) and the recent window (hours_back) compare in one unit. */
    r.base_execs / " + baseHours + @" AS baseline_regular_per_hour,
    r.recent_execs / " + recentHours + @" AS recent_regular_per_hour,
    r.base_aborted_execs / " + baseHours + @" AS baseline_aborted_per_hour,
    r.recent_aborted_execs / " + recentHours + @" AS recent_aborted_per_hour,
    r.base_exception_execs / " + baseHours + @" AS baseline_exception_per_hour,
    r.recent_exception_execs / " + recentHours + @" AS recent_exception_per_hour,
    /* #6128: the rows that passed the flags, before the cap, in the same statement. */
    r.total_count,
    ROW_NUMBER() OVER
    (
        ORDER BY r.is_cost DESC,
                 CASE WHEN r.is_cost THEN COALESCE(r.additional_duration_ms, 0) END DESC,
                 r.recent_aborted_execs + r.recent_exception_execs DESC,
                 r.database_name,
                 r.query_id
    ) AS page_ord,
    r.recent_newest.query_hash AS text_query_hash,
    r.hash_differs,
    r.base_oldest,
    r.own_aborted_execs AS own_aborted_count,
    r.own_aborted_cpu_us / NULLIF(r.own_aborted_execs, 0) / 1000.0 AS own_aborted_cpu_ms,
    r.own_aborted_dur_us / NULLIF(r.own_aborted_execs, 0) / 1000.0 AS own_aborted_dur_ms,
    r.own_aborted_execs / " + recentHours + @" AS own_aborted_per_hour,
    r.own_exception_execs AS own_exception_count,
    r.own_exception_cpu_us / NULLIF(r.own_exception_execs, 0) / 1000.0 AS own_exception_cpu_ms,
    r.own_exception_dur_us / NULLIF(r.own_exception_execs, 0) / 1000.0 AS own_exception_dur_ms,
    r.own_exception_execs / " + recentHours + @" AS own_exception_per_hour
FROM ranked AS r
CROSS JOIN slots AS s
/* Every row whose hash differs is returned: the total is the number of rows that stay once all of them are judged. */
WHERE r.hash_differs
OR    r.certain_rn <= CASE WHEN r.is_cost THEN s.cost_slots ELSE s.failure_slots END
ORDER BY r.is_cost DESC,
         CASE WHEN r.is_cost THEN COALESCE(r.additional_duration_ms, 0) END DESC,
         r.recent_aborted_execs + r.recent_exception_execs DESC,
         r.database_name,
         r.query_id
),
/* #9362: the coverage facts the empty answer needs, folded from the same `latest` (same span, partition, order, server and
   database clause as GetQueryStoreRegressionCoverageAsync, bound before the dropped-database exclusion as the probe is), so
   an empty read costs no second pass over the archive. */
coverage AS (
    SELECT
        COALESCE(BOOL_OR(last_execution_time >= $" + baselineParamIndex + @" AND last_execution_time < $2), FALSE) AS has_baseline,
        COALESCE(BOOL_OR(last_execution_time >= $2), FALSE) AS has_recent
    FROM latest
    WHERE rn = 1
)
SELECT
    p.* EXCLUDE (text_query_hash, hash_differs, base_oldest, own_aborted_count, own_aborted_cpu_ms, own_aborted_dur_ms, own_aborted_per_hour,
                 own_exception_count, own_exception_cpu_ms, own_exception_dur_ms, own_exception_per_hour),
    c.has_baseline,
    c.has_recent,
    p.text_query_hash,
    p.hash_differs,
    p.base_oldest.collection_id AS base_text_collection_id,
    p.base_oldest.collection_time AS base_text_collection_time,
    p.base_oldest.query_hash AS base_text_query_hash,
    p.own_aborted_count,
    p.own_aborted_cpu_ms,
    p.own_aborted_dur_ms,
    p.own_aborted_per_hour,
    p.own_exception_count,
    p.own_exception_cpu_ms,
    p.own_exception_dur_ms,
    p.own_exception_per_hour
FROM coverage AS c
LEFT JOIN page AS p ON TRUE
ORDER BY p.page_ord";
    }

    /// <summary>One row of <see cref="RegressionsSql"/>'s page as the read returns it, without the query text sample. <c>internal</c>: the tests map the rows of the statement beside the read.</summary>
    internal static QueryStoreRegressionRow ReadRegressionRow(System.Data.Common.DbDataReader reader)
    {
        var reasons = new List<string>(3);
        if (reader.GetBoolean(17)) reasons.Add("cost");
        if (reader.GetBoolean(18)) reasons.Add("timeouts");
        if (reader.GetBoolean(19)) reasons.Add("errors");
        return new QueryStoreRegressionRow
        {
            DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
            QueryId = reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1)),
            BaselineDurationMs = reader.IsDBNull(2) ? 0 : ToDouble(reader.GetValue(2)),
            RecentDurationMs = reader.IsDBNull(3) ? 0 : ToDouble(reader.GetValue(3)),
            DurationRegressionPercent = reader.IsDBNull(4) ? null : ToDouble(reader.GetValue(4)),
            BaselineCpuMs = reader.IsDBNull(5) ? 0 : ToDouble(reader.GetValue(5)),
            RecentCpuMs = reader.IsDBNull(6) ? 0 : ToDouble(reader.GetValue(6)),
            CpuRegressionPercent = reader.IsDBNull(7) ? null : ToDouble(reader.GetValue(7)),
            AdditionalDurationMs = reader.IsDBNull(8) ? 0 : ToDouble(reader.GetValue(8)),
            BaselineExecCount = reader.IsDBNull(9) ? 0 : Convert.ToInt64(reader.GetValue(9)),
            RecentExecCount = reader.IsDBNull(10) ? 0 : Convert.ToInt64(reader.GetValue(10)),
            BaselinePlanCount = reader.IsDBNull(11) ? 0 : Convert.ToInt32(reader.GetValue(11)),
            RecentPlanCount = reader.IsDBNull(12) ? 0 : Convert.ToInt32(reader.GetValue(12)),
            Severity = reader.IsDBNull(13) ? "" : reader.GetString(13),
            QueryTextSample = "",
            LastExecutionTime = reader.IsDBNull(15) ? null : reader.GetDateTime(15),
            RegressionReason = string.Join(",", reasons),
            Aborted = ReadRunGroup(reader, 20, 32 + 2, 32 + 3),
            Exception = ReadRunGroup(reader, 26, 32 + 4, 32 + 5),
            BaselineRegularPerHour = reader.IsDBNull(32) ? null : ToDouble(reader.GetValue(32)),
            RecentRegularPerHour = reader.IsDBNull(33) ? null : ToDouble(reader.GetValue(33)),
            TotalCount = reader.IsDBNull(38) ? 0 : Convert.ToInt64(reader.GetValue(38)),
        };
    }

    private static QueryStoreRunGroup ReadOwnFailures(System.Data.Common.DbDataReader reader, int first) => new()
    {
        RecentCount = reader.GetInt64(first),
        RecentCpuMs = reader.IsDBNull(first + 1) ? null : ToDouble(reader.GetValue(first + 1)),
        RecentDurationMs = reader.IsDBNull(first + 2) ? null : ToDouble(reader.GetValue(first + 2)),
        RecentPerHour = reader.IsDBNull(first + 3) ? null : ToDouble(reader.GetValue(first + 3)),
    };

    private static QueryStoreRunGroup ReadRunGroup(System.Data.Common.DbDataReader reader, int first, int baselinePerHour, int recentPerHour) => new()
    {
        BaselineCount = reader.IsDBNull(first) ? 0 : Convert.ToInt64(reader.GetValue(first)),
        RecentCount = reader.IsDBNull(first + 1) ? 0 : Convert.ToInt64(reader.GetValue(first + 1)),
        BaselineCpuMs = reader.IsDBNull(first + 2) ? null : ToDouble(reader.GetValue(first + 2)),
        RecentCpuMs = reader.IsDBNull(first + 3) ? null : ToDouble(reader.GetValue(first + 3)),
        BaselineDurationMs = reader.IsDBNull(first + 4) ? null : ToDouble(reader.GetValue(first + 4)),
        RecentDurationMs = reader.IsDBNull(first + 5) ? null : ToDouble(reader.GetValue(first + 5)),
        BaselinePerHour = reader.IsDBNull(baselinePerHour) ? null : ToDouble(reader.GetValue(baselinePerHour)),
        RecentPerHour = reader.IsDBNull(recentPerHour) ? null : ToDouble(reader.GetValue(recentPerHour)),
    };

    /// <summary>
    /// #14517: what the regressions read did not compare. <c>Queries</c> counts the (database, query_id) pairs that ran in the window with no
    /// Regular run in the baseline, and those whose id another statement had there (<see cref="IsAnotherStatement"/>).
    /// <c>Databases</c> ran in the window and have no baseline. <c>AnyCompared</c>: one that ran has one.
    /// The time bounds, filters and side of each interval are <see cref="GetQueryStoreRegressionsWithCoverageAsync"/>'s.
    /// </summary>
    public async Task<(long Queries, List<string> Databases, bool AnyCompared)> GetQueryStoreNotComparedAsync(
        int serverId, int hoursBack, IReadOnlyList<string>? databaseNames, DateTime? asOfUtc, IReadOnlyList<string>? excludedDatabases)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, null, null, asOfUtc);
        var baselineStartTime = startTime.AddDays(-BaselineLookbackDays);
        var plan = await PlanArchiveReadAsync(CancellationToken.None, new ArchiveWindow("query_store_stats", "collection_time", baselineStartTime));

        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        var dbClause = BuildDbInClause(databaseNames, "database_name", 5, out var dbValues);
        var excludeClause = BuildDbExcludeClause(excludedDatabases, "database_name", 5 + dbValues.Count, out var excludeValues);
        command.CommandText = @"
WITH latest AS (
    SELECT
        collection_id,
        collection_time,
        database_name,
        query_id,
        query_hash,
        execution_type_desc,
        execution_count,
        last_execution_time,
        ROW_NUMBER() OVER
        (
            PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
            ORDER BY collection_time DESC, execution_count DESC
        ) AS rn
    FROM /*QSS*/v_query_store_stats
    WHERE server_id = $1
    AND   collection_time >= $4
    AND   collection_time <= $3" + dbClause + excludeClause + @"
),
queries AS (
    SELECT
        database_name,
        query_id,
        COALESCE(BOOL_OR(last_execution_time >= $2), FALSE) AS ran,
        COALESCE(BOOL_OR(last_execution_time >= $4 AND last_execution_time < $2), FALSE) AS has_baseline,
        COALESCE(BOOL_OR(last_execution_time >= $4 AND last_execution_time < $2 AND execution_type_desc = 'Regular' AND execution_count > 0), FALSE) AS has_cost,
        arg_min({'collection_id': collection_id, 'collection_time': collection_time, 'query_hash': query_hash}, (collection_time, collection_id))
            FILTER (WHERE last_execution_time >= $4 AND last_execution_time < $2) AS oldest,
        arg_max({'collection_id': collection_id, 'collection_time': collection_time, 'query_hash': query_hash}, (collection_time, collection_id))
            FILTER (WHERE last_execution_time >= $2) AS newest
    FROM latest
    WHERE rn = 1
    GROUP BY database_name, query_id
),
/* A query whose baseline has another hash is a row of its own (other_hash_id), for its texts to be compared. The rest are one row per database. */
marked AS (
    SELECT *, CASE WHEN oldest.query_hash <> newest.query_hash THEN query_id END AS other_hash_id
    FROM queries
)
SELECT
    database_name,
    COUNT(*) FILTER (WHERE ran AND NOT has_cost) AS without_cost,
    BOOL_OR(has_baseline) AS has_baseline,
    BOOL_OR(ran) AS ran,
    other_hash_id,
    MAX(oldest.collection_id) AS oldest_id,
    MAX(oldest.collection_time) AS oldest_time,
    MAX(oldest.query_hash) AS oldest_hash,
    MAX(newest.collection_id) AS newest_id,
    MAX(newest.collection_time) AS newest_time,
    MAX(newest.query_hash) AS newest_hash
FROM marked
GROUP BY database_name, other_hash_id
ORDER BY database_name";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = baselineStartTime });
        foreach (var value in dbValues.Concat(excludeValues))
            command.Parameters.Add(new DuckDBParameter { Value = value });

        var groups = new List<(string Database, long WithoutCost, bool HasBaseline, bool Ran, TextKey? Recent, TextKey? OtherHashBaseline)>();
        await QueryStoreReducedSource.RunAsync(
            connection.Connection, _duckDb, plan, serverId, [new QueryStoreReducedSource.Window(baselineStartTime, endTime)],
            async source =>
            {
                command.CommandText = source.Apply(command, command.CommandText);
                using var reader = await command.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                {
                    var database = reader.GetString(0);
                    TextKey? Key(int first) => reader.IsDBNull(4)
                        ? null
                        : new TextKey(database, reader.GetInt64(4), reader.GetString(first + 2), reader.GetInt64(first), reader.GetDateTime(first + 1));
                    groups.Add((database, reader.GetInt64(1), reader.GetBoolean(2), reader.GetBoolean(3), Key(8), Key(5)));
                }

                return 0;
            },
            CancellationToken.None, QueryStoreReducedSource.Kind.Regressions);

        var texts = await ReadTextsAsync(
            connection, serverId, plan.SourceFor("query_store_stats"),
            groups.Where(g => g.Recent is not null).SelectMany(g => new[] { g.Recent!, g.OtherHashBaseline! }), baselineStartTime, endTime);
        long queries = 0;
        var databases = new List<string>();
        var anyCompared = false;
        foreach (var database in groups.GroupBy(g => g.Database))
        {
            var (ran, hasBaseline) = (false, false);
            foreach (var group in database)
            {
                var reused = group.Recent is not null && IsAnotherStatement(texts, group.Recent, group.OtherHashBaseline!);
                queries += reused ? 1 : group.WithoutCost;
                ran |= group.Ran;
                hasBaseline |= group.HasBaseline && !reused;
            }

            anyCompared |= ran && hasBaseline;
            if (ran && !hasBaseline)
                databases.Add(database.Key);
        }

        return (queries, databases, anyCompared);
    }

    /// <summary>
    /// Whether this server has Query Store rows in the baseline lookback before the window, and whether it has any inside it. Run only
    /// on the empty path: a server whose whole history sits inside the window has no baseline, so it can never show a regression.
    /// Reads <c>v_query_store_stats</c>. Darling twin: <c>DarlingQueryStoreRegressionReader.RegressionCoverageSql</c>.
    /// <para>#5015: <paramref name="databaseNames"/> narrows both questions to the databases the read was asked for (null: every database).</para>
    /// </summary>
    public async Task<(bool HasBaseline, bool HasRecent)> GetQueryStoreRegressionCoverageAsync(
        int serverId, int hoursBack = 24, DateTime? asOfUtc = null, IReadOnlyList<string>? databaseNames = null)
    {
        QueryStoreRegressionCoverageProbes++;
        var (startTime, endTime) = GetTimeRange(hoursBack, null, null, asOfUtc);
        var baselineStartTime = startTime.AddDays(-BaselineLookbackDays);

        /* #7256: a window that starts after the newest archived row reads the hot table alone. */
        return await ReadWindowSkippingEmptyArchiveAsync("query_store_stats", "collection_time", baselineStartTime, ReadAsync, CancellationToken.None);

        async Task<(bool HasBaseline, bool HasRecent)> ReadAsync(string relation)
        {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var dbClause = BuildDbInClause(databaseNames, "database_name", 5, out var dbValues);

        /* #7875: the sides are the read's own (GetQueryStoreRegressionsAsync): an interval's latest snapshot in [baseline start, window
           end] is on the baseline side when its last_execution_time is before the window start, on the recent side when it is at or
           after it. Probing collection_time instead said a side had rows when the read, which splits on the interval's last run,
           put them on the other side. */
        command.CommandText = @"
WITH latest AS (
    SELECT
        last_execution_time,
        ROW_NUMBER() OVER
        (
            PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
            ORDER BY collection_time DESC, execution_count DESC
        ) AS rn
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   collection_time >= $4
    AND   collection_time <= $3" + dbClause + @"
)
SELECT
    COALESCE(BOOL_OR(last_execution_time >= $4 AND last_execution_time < $2), FALSE) AS has_baseline,
    COALESCE(BOOL_OR(last_execution_time >= $2), FALSE) AS has_recent
FROM latest
WHERE rn = 1";

        command.CommandText = SwapArchiveView(command.CommandText, "query_store_stats", relation);
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = baselineStartTime });
        foreach (var value in dbValues)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value });
        }

        using var reader = await command.ExecuteReaderAsync();
        if (!await reader.ReadAsync())
            return (false, false);
        return (reader.GetBoolean(0), reader.GetBoolean(1));
    }
        }

    /// <summary>#10842: the plan a (database, query_id) group ran under last in a window: its plan_id and its stored, statement-filtered text
    /// (null when none is stored). <paramref name="CompiledValues"/> replaces the text for a plan the live fetch or the live plan cache
    /// supplied (#11245), so the XML is not kept. <paramref name="PlanHash"/> is the stored row's query_plan_hash: with the plan_id it names the plan,
    /// so a database restored under the same name does not match a cached plan_id (#11245).</summary>
    public sealed record RecentQueryStorePlan(
        long PlanId, string? PlanXml, IReadOnlyList<KeyValuePair<string, string?>>? CompiledValues = null, string? PlanHash = null);

    /// <summary>
    /// #10842: the recent plan of each (database, query_id) group in ONE statement for the page. It is the plan_id of the newest
    /// <c>last_execution_time</c> at or after the window start among snapshots collected in [window start, window end], a tie to the higher
    /// plan_id as in Darling. The text is that plan's newest stored <c>query_plan_text</c> in the window, statement-filtered, and null
    /// when the store holds none (Lite's collector captures no plan text). A group with no snapshot in the window is absent.
    /// </summary>
    public async Task<Dictionary<(string DatabaseName, long QueryId), RecentQueryStorePlan>> GetQueryStoreRecentPlansAsync(
        int serverId, IReadOnlyCollection<(string DatabaseName, long QueryId)> groups, int hoursBack = 24, DateTime? asOfUtc = null)
    {
        var found = new Dictionary<(string DatabaseName, long QueryId), RecentQueryStorePlan>();
        if (groups.Count == 0)
            return found;

        var (startTime, endTime) = GetTimeRange(hoursBack, null, null, asOfUtc);
        var databases = groups.Select(g => g.DatabaseName).Distinct(StringComparer.Ordinal).ToList();
        var queryIds = groups.Select(g => g.QueryId).Distinct().ToList();

        /* #11245: the pick reads the archive's derived newest-row files in place of every snapshot row of the window, as the regressions
           read does (QueryStoreReducedSource, Kind.RecentPlans). A window that starts after the newest archived row reads the hot table alone. */
        var archivePlan = await PlanArchiveReadAsync(CancellationToken.None, new ArchiveWindow("query_store_stats", "collection_time", startTime));

        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        var dbList = new List<string>();
        foreach (var name in databases)
        {
            command.Parameters.Add(new DuckDBParameter { Value = name });
            dbList.Add("$" + (command.Parameters.Count));
        }

        var idList = new List<string>();
        foreach (var id in queryIds)
        {
            command.Parameters.Add(new DuckDBParameter { Value = id });
            idList.Add("$" + (command.Parameters.Count));
        }

        /* The db and id lists are a superset of the page's pairs: a pair outside the page only adds a row the C# side drops. */
        command.CommandText = @"
WITH picked AS
(
    SELECT database_name, query_id, plan_id, query_plan_hash
    FROM
    (
        SELECT
            database_name, query_id, plan_id, query_plan_hash,
            ROW_NUMBER() OVER
            (
                PARTITION BY database_name, query_id
                ORDER BY last_execution_time DESC, plan_id DESC
            ) AS rn
        FROM " + QueryStoreReducedSource.Marker + @"
        WHERE server_id = $1
        AND   collection_time >= $2
        AND   collection_time <= $3
        AND   last_execution_time >= $2
        AND   plan_id IS NOT NULL
        AND   database_name IN (" + string.Join(", ", dbList) + @")
        AND   query_id IN (" + string.Join(", ", idList) + @")
    )
    WHERE rn = 1
)
SELECT
    p.database_name,
    p.query_id,
    p.plan_id,
    p.query_plan_hash,
    (
        SELECT t.query_plan_text
        FROM " + archivePlan.SourceFor("query_store_stats") + @" AS t
        WHERE t.server_id = $1
        AND   t.database_name = p.database_name
        AND   t.query_id = p.query_id
        AND   t.plan_id = p.plan_id
        AND   t.collection_time >= $2
        AND   t.collection_time <= $3
        AND   t.query_plan_text IS NOT NULL
        ORDER BY t.collection_time DESC
        LIMIT 1
    ) AS query_plan_text
FROM picked AS p";

        var wanted = groups.ToHashSet();
        await QueryStoreReducedSource.RunAsync(
            connection.Connection, _duckDb, archivePlan, serverId, [new QueryStoreReducedSource.Window(startTime, endTime)],
            async source =>
            {
                command.CommandText = source.Apply(command, command.CommandText);
                using var reader = await command.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                {
                    var key = (reader.GetString(0), Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture));
                    if (!wanted.Contains(key))
                        continue;
                    var planHash = reader.IsDBNull(3) ? null : Convert.ToString(reader.GetValue(3), CultureInfo.InvariantCulture);
                    var plan = reader.IsDBNull(4) ? null : reader.GetString(4);
                    found[key] = new RecentQueryStorePlan(
                        Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture), SensitiveStatements.Xml(plan) ?? plan,
                        PlanHash: planHash);
                }

                return 0;
            },
            CancellationToken.None, QueryStoreReducedSource.Kind.RecentPlans);

        return found;
    }

    /// <summary>#6877: where the server's stored Query Store rows start, for a window that ends before them (the window-floor probe
    /// answers null when a window holds no row). Null when the server has none.</summary>
    public async Task<DateTime?> GetOldestQueryStoreRowAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT min(collection_time) FROM v_query_store_stats WHERE server_id = $1";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        return await command.ExecuteScalarAsync() is DateTime first ? first : null;
    }

    /// <summary>
    /// #6877: whether the collection log holds a productive run (SUCCESS, rows collected) of one collector at or before
    /// <paramref name="cutoffUtc"/>, so a window whose rows are gone lost them to retention. Twin of Darling's <c>RetentionCause</c>
    /// check, without its servers-table fallback (Lite has one horizon for the log and the data).
    /// </summary>
    public async Task<bool> CollectorStoredRowsAtOrBeforeAsync(int serverId, string collectorName, DateTime cutoffUtc)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = @"
SELECT 1
FROM v_collection_log
WHERE server_id = $1
AND   collector_name = $2
AND   status = 'SUCCESS'
AND   rows_collected > 0
AND   collection_time <= $3
LIMIT 1";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = collectorName });
        command.Parameters.Add(new DuckDBParameter { Value = cutoffUtc });
        return await command.ExecuteScalarAsync() is not null and not DBNull;
    }

    /// <summary>
    /// #7005: the oldest row one window-floor relation holds for a server, on the time column its probe windows on
    /// (<see cref="GetQueryWindowFloorAsync"/> answers null for a window that ends before the data starts). The generic form of
    /// <see cref="GetOldestQueryStoreRowAsync"/>. The view and column come from the closed <see cref="QueryWindowRelation"/> set.
    /// A relation whose time column is the server's wall clock answers null, as it is not comparable to a UTC window end.
    /// </summary>
    public async Task<DateTime?> GetOldestWindowRowAsync(QueryWindowRelation relation, int serverId)
    {
        if (QueryWindowRelationTimeIsServerLocal(relation))
        {
            return null;
        }

        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT min({QueryWindowRelationTimeColumn(relation)}) FROM {QueryWindowRelationView(relation)} WHERE server_id = $1";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        return await command.ExecuteScalarAsync() is DateTime first ? first : null;
    }
}
