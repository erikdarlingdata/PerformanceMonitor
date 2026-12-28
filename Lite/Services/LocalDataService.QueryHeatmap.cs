/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitor.Analysis.Baselines;

namespace PerformanceMonitorLite.Services;

/// <summary>One heatmap cell as the MCP read returns it — the flat twin of the chart's
/// <see cref="HeatmapCell"/>, which is a member of a 2-D grid. Darling twin:
/// <c>DarlingQueryHeatmapReader.HeatmapCellRow</c>.</summary>
public sealed class QueryHeatmapCellRow
{
    public DateTime TimeBucket { get; set; }
    public int BucketIndex { get; set; }
    public long QueryCount { get; set; }
    public string TopQueryHash { get; set; } = "";
    public string TopQueryText { get; set; } = "";

    /// <summary>True when <see cref="TopQueryText"/> is a preview shorter than the stored statement (#4198)
    /// — the caller's only way to tell "this is the whole thing" from "this is cut off" without re-asking
    /// with full_text.</summary>
    public bool TopQueryTextTruncated { get; set; }
}

/*
 * The Query Heatmap read behind get_query_heatmap (#2484) — the same query GetQueryHeatmapAsync runs for
 * the WPF chart, returning FLAT cells instead of assembling the [bucket, timeBin] grid the chart plots.
 * Two deliberate differences from the chart's copy, both of them things an MCP read needs and a chart
 * does not:
 *
 *   (1) the bin width is a bound parameter rather than the literal INTERVAL '5 minutes'. It DEFAULTS to
 *       that same 5, which is the whole point: the desktop viewer hardcodes 5 minutes whatever range is on
 *       screen, so an agent and a desktop looking at the same server over the same window get the same
 *       picture unless the caller asks for something else.
 *
 *   (2) time_bucket is given an explicit ORIGIN of the Unix epoch. This is invisible at the default and
 *       load-bearing once the width is a parameter: DuckDB's time_bucket defaults to a 2000-01-03 origin
 *       while Postgres date_bin (Darling's twin, and the viewer's) is passed the epoch. The two origins are
 *       15,780,960 minutes apart, which 5 divides exactly — so 5-minute bins agree by luck — but 7 does
 *       not, and the two SKUs would bin the same row one minute apart. Verified identical across
 *       {1, 5, 7, 13, 60, 90, 360, 1440}-minute strides on DuckDB 1.5.5 and PostgreSQL 17.
 *
 * The chart's copy in LocalDataService.QueryStats.cs is left alone: it only ever asks for 5 minutes, where
 * the two origins agree.
 */
public partial class LocalDataService
{
    /// <summary>The desktop viewer's bin width, and therefore this read's default.</summary>
    public const int ViewerHeatmapBucketMinutes = 5;

    /// <summary>The widest bin a caller may ask for: one day.</summary>
    public const int MaxHeatmapBucketMinutes = 1440;

    /// <summary>
    /// The heatmap cells over [now - <paramref name="hoursBack"/>, now], newest bin first so a capped call
    /// keeps the RECENT end of the window rather than the oldest bins.
    /// </summary>
    public async Task<List<QueryHeatmapCellRow>> GetQueryHeatmapCellsAsync(
        int serverId, HeatmapMetric metric, int hoursBack = 24,
        int bucketMinutes = ViewerHeatmapBucketMinutes, int maxRows = 500,
        IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null, int previewLength = 120,
        bool boundTheRead = true, Action<DateTime>? readStartedFrom = null)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, null, null, asOfUtc);

        /* #9965: the cap keeps the newest cells and every cell is built from the rows of its own bin, so the read covers the newest maxRows bins first.
           A slice that answers maxRows cells holds exactly the first maxRows cells of the whole-window read. A shorter slice (empty bins, a database
           filter, a metric that is null on some rows, a quiet server) is read again over the whole window. */
        if (boundTheRead && NewestHeatmapBinsFloor(startTime, endTime, bucketMinutes, maxRows) is DateTime floor)
        {
            var sliceStart = floor.AddTicks(-MicrosecondTicks);
            readStartedFrom?.Invoke(sliceStart);
            var slice = await ReadWindowSkippingEmptyArchiveAsync(
                "query_stats", "collection_time", sliceStart, relation => ReadAsync(relation, sliceStart), CancellationToken.None);
            if (slice.Count >= maxRows)
            {
                return slice;
            }
        }

        readStartedFrom?.Invoke(startTime);
        /* #7256: a window that starts after the newest archived row of query_stats reads the hot table alone. The view opens every Parquet file of it (one per day) however short the window is. */
        return await ReadWindowSkippingEmptyArchiveAsync("query_stats", "collection_time", startTime, relation => ReadAsync(relation, startTime), CancellationToken.None);

        async Task<List<QueryHeatmapCellRow>> ReadAsync(string relation, DateTime readFrom)
        {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var metricExpr = GetMetricColumn(metric);
        var dbClause = BuildDbInClause(databaseNames, "database_name", 4, out var dbValues);
        var bucketIndex = 4 + dbValues.Count;
        var limitIndex = 5 + dbValues.Count;

        /* The top statement comes back WHOLE (#5320): the statement filter judges the whole text and the preview is cut
           from the judged text in C# below, so no cut can end inside a value whose naming text lies past it. The
           truncation signal (#4198) is the judged text running past previewLength. */
        command.CommandText = $@"
WITH per_query AS (
    SELECT
        time_bucket(to_minutes(CAST(${bucketIndex} AS INTEGER)), collection_time, TIMESTAMP '1970-01-01 00:00:00') AS time_bin,
        {metricExpr} AS metric_value,
        query_hash,
        query_text AS query_preview,
        delta_execution_count
    FROM v_query_stats
    WHERE server_id = $1
    AND   collection_time > $2
    AND   collection_time <= $3
    AND   delta_execution_count > 0
    AND   {metricExpr} IS NOT NULL{dbClause}
),
binned AS (
    SELECT
        time_bin,
        CASE
            WHEN metric_value < 1 THEN 0
            WHEN metric_value < 10 THEN 1
            WHEN metric_value < 100 THEN 2
            WHEN metric_value < 1000 THEN 3
            WHEN metric_value < 10000 THEN 4
            WHEN metric_value < 100000 THEN 5
            ELSE 6
        END AS bucket_index,
        query_hash,
        query_preview,
        delta_execution_count
    FROM per_query
),
cells AS (
    /* #11264: the cell's top query is picked once, as one row, so its hash and its text belong together. Two ARG_MAX calls skip a row whose
       own argument is NULL, so a top row with no hash (or no text) gave the hash of one row and the text of another. A struct argument is never NULL. */
    SELECT
        time_bin,
        bucket_index,
        COUNT(DISTINCT COALESCE(query_hash, '')) AS query_count, /* #7881: distinct queries, not sample rows; a NULL hash is one group */
        /* #13812: a WAITFOR shell names a cell only when the cell holds nothing else. */
        COALESCE(
            ARG_MAX({{'query_hash': query_hash, 'query_text': query_preview}}, delta_execution_count) FILTER (WHERE query_preview IS NULL OR {WaitForText.Before}query_preview{WaitForText.After}),
            ARG_MAX({{'query_hash': query_hash, 'query_text': query_preview}}, delta_execution_count)) AS pick
    FROM binned
    GROUP BY time_bin, bucket_index
)
SELECT
    time_bin,
    bucket_index,
    query_count,
    pick.query_hash AS top_query_hash,
    pick.query_text AS top_query_text
FROM cells
ORDER BY time_bin DESC, bucket_index
LIMIT ${limitIndex}";
        command.CommandText = command.CommandText.Replace("v_query_stats", relation, StringComparison.Ordinal);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = readFrom });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        command.Parameters.Add(new DuckDBParameter { Value = bucketMinutes });
        command.Parameters.Add(new DuckDBParameter { Value = maxRows });

        var rows = new List<QueryHeatmapCellRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            /* #5320: the WHOLE statement is judged first, then cut, so a preview never ends inside a value whose naming
               text lies past the cut. A named statement is the placeholder, which is no cut at all. */
            var fetchedText = SensitiveStatements.Text(reader.IsDBNull(4) ? "" : reader.GetString(4)) ?? "";
            var truncated = fetchedText.Length > previewLength;
            rows.Add(new QueryHeatmapCellRow
            {
                TimeBucket = reader.GetDateTime(0),
                BucketIndex = reader.IsDBNull(1) ? 0 : (int)ToDouble(reader.GetValue(1)),
                QueryCount = reader.IsDBNull(2) ? 0 : (long)ToDouble(reader.GetValue(2)),
                TopQueryHash = reader.IsDBNull(3) ? "" : reader.GetString(3),
                TopQueryText = truncated ? fetchedText[..McpHelpers.TextElementCutLength(fetchedText, previewLength)] : fetchedText,
                TopQueryTextTruncated = truncated,
            });
        }

        return rows;
        }
    }

    private static readonly DateTime HeatmapEpoch = new(1970, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);

    /// <summary>One microsecond, the resolution of a DuckDB TIMESTAMP.</summary>
    private const long MicrosecondTicks = 10;

    /// <summary>
    /// #9965: the start of the newest <paramref name="cap"/> bins, on the epoch origin the read bins on, or null when the window
    /// starts inside them (the read is then the whole window). The slice reads from <c>boundary - 1 microsecond</c>, so
    /// <c>collection_time &gt; start</c> means <c>collection_time &gt;= boundary</c>. Darling twin: <c>DarlingQueryHeatmapReader.NewestBinsFloor</c>.
    /// </summary>
    internal static DateTime? NewestHeatmapBinsFloor(DateTime startUtc, DateTime endUtc, int bucketMinutes, int cap)
    {
        if (cap < 1 || bucketMinutes < 1 || endUtc < HeatmapEpoch)
        {
            return null;
        }

        var width = TimeSpan.FromMinutes(bucketMinutes).Ticks;
        var firstBin = (endUtc - HeatmapEpoch).Ticks / width - (cap - 1);
        if (firstBin <= 0)
        {
            return null;
        }

        var floor = DateTime.SpecifyKind(HeatmapEpoch.AddTicks(firstBin * width), DateTimeKind.Unspecified);
        return floor > startUtc ? floor : null;
    }

    /// <summary>
    /// Whether this server has query stats at all, and whether it has any inside the window: one round trip, run only on the empty
    /// path. It probes the data, not SUCCESS rows in the collection log, because <c>query_stats</c> is periodic (the collector writes
    /// rows every cycle), so a server with no rows is one nobody collected. Reads <c>v_query_stats</c>, as the read itself does.
    /// Darling twin: <c>DarlingQueryHeatmapReader.HeatmapCoverageSql</c>.
    /// </summary>
    public async Task<(bool HasAny, bool HasInWindow)> GetQueryHeatmapCoverageAsync(
        int serverId, int hoursBack = 24, DateTime? asOfUtc = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, null, null, asOfUtc);

        command.CommandText = @"
SELECT
    EXISTS (
        SELECT 1
        FROM v_query_stats
        WHERE server_id = $1
    ) AS has_any,
    EXISTS (
        SELECT 1
        FROM v_query_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
    ) AS has_in_window";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });

        using var reader = await command.ExecuteReaderAsync();
        if (!await reader.ReadAsync())
            return (false, false);
        return (reader.GetBoolean(0), reader.GetBoolean(1));
    }

    /// <summary>The viewer's per-metric magnitude labels, verbatim — the same seven rows the chart draws.
    /// Returned with every MCP result because a bare bucket_index is unreadable without them, and the two
    /// metric families label the same buckets differently (milliseconds vs plain counts).</summary>
    public static string[] HeatmapBucketLabelsFor(HeatmapMetric metric) => BucketLabelsMap[metric];

    /// <summary>The snake_case name a caller passes, and the one echoed back in the result.</summary>
    public static string HeatmapMetricName(HeatmapMetric metric) => metric switch
    {
        HeatmapMetric.Duration => "duration",
        HeatmapMetric.Cpu => "cpu",
        HeatmapMetric.LogicalReads => "logical_reads",
        HeatmapMetric.LogicalWrites => "logical_writes",
        HeatmapMetric.ExecutionCount => "execution_count",
        _ => "duration",
    };

    /// <summary>What one cell's magnitude actually measures. Without it a caller reading "1-10" cannot tell
    /// a per-execution average from a per-interval total, and execution_count is the one metric that is a
    /// TOTAL rather than an average.</summary>
    public static string HeatmapMetricUnit(HeatmapMetric metric) => metric switch
    {
        HeatmapMetric.Duration => "milliseconds of elapsed time per execution",
        HeatmapMetric.Cpu => "milliseconds of CPU per execution",
        HeatmapMetric.LogicalReads => "logical reads per execution",
        HeatmapMetric.LogicalWrites => "logical writes per execution",
        HeatmapMetric.ExecutionCount => "executions in the collection interval (a total, not a per-execution average)",
        _ => "milliseconds of elapsed time per execution",
    };

    /// <summary>Maps the caller's <c>metric</c> string onto the enum. Returns false rather than silently
    /// falling back to duration: a caller who asked for CPU and got duration would read the wrong grid with
    /// no sign anything went wrong. Darling's twin accepts exactly these five names.</summary>
    public static bool TryParseHeatmapMetric(string? metric, out HeatmapMetric parsed)
    {
        parsed = HeatmapMetric.Duration;
        if (string.IsNullOrWhiteSpace(metric)) return true;

        switch (metric.Trim().ToLowerInvariant())
        {
            case "duration": parsed = HeatmapMetric.Duration; return true;
            case "cpu": parsed = HeatmapMetric.Cpu; return true;
            case "logical_reads": parsed = HeatmapMetric.LogicalReads; return true;
            case "logical_writes": parsed = HeatmapMetric.LogicalWrites; return true;
            case "execution_count": parsed = HeatmapMetric.ExecutionCount; return true;
            default: return false;
        }
    }
}
