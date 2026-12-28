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
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>Which per-execution metric the Query Heatmap buckets rows by (Lite's <c>HeatmapMetric</c>).</summary>
public enum HeatmapMetric
{
    Duration,
    Cpu,
    LogicalReads,
    LogicalWrites,
    ExecutionCount,
}

/// <summary>One heatmap cell — the query count in a (5-minute bin × log-magnitude bucket) plus the
/// hottest query (most-executed) in that cell, for the hover tooltip. Viewer copy of Lite's
/// <c>HeatmapCell</c>.</summary>
public sealed class HeatmapCell
{
    public DateTime TimeBucket { get; set; }
    public int BucketIndex { get; set; }
    public long Count { get; set; }
    public string TopQueryHash { get; set; } = "";
    public string TopQueryText { get; set; } = "";
}

/// <summary>The assembled heatmap grid the chart renders — intensities[bucket, timeBin], the time
/// axis, the magnitude-bucket labels, and the per-cell detail for hover. Viewer copy of Lite's
/// <c>HeatmapResult</c>.</summary>
public sealed class HeatmapResult
{
    public double[,] Intensities { get; set; } = new double[0, 0];
    public DateTime[] TimeBuckets { get; set; } = Array.Empty<DateTime>();
    public string[] BucketLabels { get; set; } = Array.Empty<string>();
    public HeatmapCell[,] CellDetails { get; set; } = new HeatmapCell[0, 0];
}

public sealed partial class ViewerDataService
{
    private static readonly Dictionary<HeatmapMetric, string[]> HeatmapBucketLabels = new()
    {
        [HeatmapMetric.Duration] = new[] { "0-1ms", "1-10ms", "10-100ms", "100ms-1s", "1-10s", "10-100s", ">100s" },
        [HeatmapMetric.Cpu] = new[] { "0-1ms", "1-10ms", "10-100ms", "100ms-1s", "1-10s", "10-100s", ">100s" },
        [HeatmapMetric.LogicalReads] = new[] { "0-1", "1-10", "10-100", "100-1K", "1K-10K", "10K-100K", ">100K" },
        [HeatmapMetric.LogicalWrites] = new[] { "0-1", "1-10", "10-100", "100-1K", "1K-10K", "10K-100K", ">100K" },
        [HeatmapMetric.ExecutionCount] = new[] { "0-1", "1-10", "10-100", "100-1K", "1K-10K", "10K-100K", ">100K" },
    };

    /// <summary>
    /// The per-execution metric expression Lite's <c>GetMetricColumn</c> uses, defined once in <see cref="QueryHeatmapHourly.MetricExpressions"/> (#9993),
    /// which the hourly build also reads. Internal constants only, so composing it into the heatmap SQL is injection-safe.
    /// </summary>
    internal static string HeatmapMetricExpr(HeatmapMetric metric) => QueryHeatmapHourly.MetricExpressions[Enum.IsDefined(metric) ? (int)metric : 0];

    /// <summary>
    /// Query-Heatmap SQL for one metric, ported from Lite's <c>GetQueryHeatmapAsync</c>. The magnitude CASE, the
    /// <c>delta_execution_count &gt; 0</c> / <c>metric IS NOT NULL</c> filters and $1/$2/$3 are Lite's verbatim.
    /// <para><c>date_bin</c> with a Unix-epoch origin aligns bins like DuckDB <c>time_bucket</c>. No <c>ARG_MAX</c> in Postgres: the
    /// most-executed row is a <c>MAX</c> over bytes of <c>int8send(delta_execution_count)</c> (big-endian, positive, so bytes order
    /// as counts), hash, text and digest. Ties fall to the later bytes, and a NULL hash sorts above any named one, so it wins.</para>
    /// <para>#9993: two aggregates, no window function, since the chart draws the whole window uncapped. <c>per_hash</c> groups by
    /// cell and <c>query_hash</c> (NULL is one group, #7881) and <c>cells</c> by cell. <c>max(anyarray)</c>
    /// (<see cref="ByteaMaxSql"/>) has a combine step, so chunks aggregate separately. The hash groups under <c>C</c> collation so
    /// sorts compare bytes. The MCP raw statement (<c>DarlingQueryHeatmapReader.BuildQueryHeatmapSql</c>) is the same two
    /// aggregates, newest first. Only its rollup statement (bins of an hour or more) uses a row number.</para>
    /// <para>#4233: only each cell's top row gets the 120-character preview. <c>base</c> reads <c>query_stats</c>, not
    /// <c>v_query_stats</c> (#1767), so no row pays for the <c>query_text_dim</c> join. Inline <c>query_text</c> (pre-#1767 rows)
    /// is cut to preview width entering the array, so the <c>COALESCE</c> dim lookup runs once per cell.</para>
    /// </summary>
    public static string BuildQueryHeatmapSql(HeatmapMetric metric)
    {
        var metricExpr = HeatmapMetricExpr(metric);
        return $"""
            WITH base AS (
                SELECT
                    date_bin(INTERVAL '5 minutes', collection_time, TIMESTAMP '1970-01-01 00:00:00') AS time_bin,
                    {metricExpr} AS metric_value,
                    query_hash,
                    query_text,
                    query_text_digest,
                    delta_execution_count
                FROM query_stats
                WHERE server_id = $1
                AND   collection_time > $2
                AND   collection_time <= $3
                AND   ($4::text[] IS NULL OR database_name = ANY($4))
                AND   delta_execution_count > 0
                AND   {metricExpr} IS NOT NULL
            ),
            binned AS (
                SELECT
                    time_bin,
                    {QueryHeatmapHourly.MagnitudeCase("metric_value")} AS bucket_index,
                    query_hash,
                    query_text,
                    query_text_digest,
                    delta_execution_count
                FROM base
            ),
            per_hash AS (
                /* One row per query_hash in a cell, a NULL hash one group (#7881), with that hash's most-executed row: the count's bytes
                   lead the array, so the largest array is the row with the most executions, and its hash, inline text (cut to the preview
                   width) and text digest come out of it. The hash groups under the C collation: the same groups as under the database's
                   own, and a sort of the group key compares bytes. */
                SELECT
                    time_bin,
                    bucket_index,
                    MAX(ARRAY[int8send(delta_execution_count), convert_to(query_hash, 'UTF8'), convert_to(LEFT(query_text, {QueryHeatmapHourly.PreviewWidth}), 'UTF8'), query_text_digest]) AS top_row
                FROM binned
                GROUP BY time_bin, bucket_index, query_hash COLLATE "C"
            ),
            cells AS (
                /* #7881: query_count is DISTINCT query_hash in the cell, not the sample rows (one per collection x plan x handle, so a
                   steady query counted once per collection): per_hash holds one row per hash, and a cell with rows always has one. */
                SELECT
                    time_bin,
                    bucket_index,
                    COUNT(*) AS query_count,
                    MAX(top_row) AS top_row
                FROM per_hash
                GROUP BY time_bin, bucket_index
            ),
            ranked AS (
                SELECT
                    time_bin,
                    bucket_index,
                    query_count,
                    convert_from(top_row[2], 'UTF8') AS query_hash,
                    convert_from(top_row[3], 'UTF8') AS query_text,
                    top_row[4] AS query_text_digest
                FROM cells
            )
            SELECT
                time_bin,
                bucket_index,
                query_count,
                query_hash AS top_query_hash,
                LEFT(COALESCE(query_text, (SELECT d.query_text FROM query_text_dim d WHERE d.digest = ranked.query_text_digest)), {QueryHeatmapHourly.PreviewWidth}) AS top_query_text
            FROM ranked
            ORDER BY time_bin, bucket_index
            """;
    }

    private const int HeatmapBucketCount = 7;

    /// <summary>
    /// Where this server's query_stats coverage starts for the window (#4966). Cells come from raw and the hourly cell table built
    /// from it (#9993), which holds no hour raw lacks, so the probe is raw's. A rollup route added to the read must move the probe
    /// to its floor (<see cref="DataWindowFloor.Source.TryForRollup"/>). The caller names the earlier of this and the first drawn
    /// bin (<see cref="ViewerEventDataStart.Of"/>). Null when the window has no row and no logged run, or lies before coverage.
    /// </summary>
    public Task<DateTime?> GetQueryHeatmapDataStartAsync(int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DataWindowFloor.GetForServerAsync(_dataSource, DataWindowFloor.Source.ForCollectorTable("query_stats"), serverId, startUtc, endUtc,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

    /// <summary>
    /// The cells of the heatmap window, in no order, before the grid is assembled. Internal so a test can compare the cell list itself with the
    /// raw statement's: the grid keeps one cell per (bin, bucket), so a cell read twice would not show in it.
    /// </summary>
    internal async Task<List<HeatmapCell>> ReadQueryHeatmapCellsAsync(
        int serverId, HeatmapMetric metric, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames, CancellationToken cancellationToken)
    {
        var rawCells = new List<HeatmapCell>();

        /* #9993: a window with whole hours the hourly cell table holds reads them from it and reads raw for the rest (the edges, and any hour the
           table does not hold whole). One database or none has a set there; two or more do not (a distinct count of hashes does not add across
           databases), so that read stays on raw whole. The answer is the raw answer, cell for cell. */
        var names = databaseNames is { Count: > 0 } ? databaseNames.Distinct().ToArray() : Array.Empty<string>();
        if (names.Length <= 1 && QueryHeatmapHourly.MidOf(startUtc, endUtc) is not null)
        {
            await ReadHeatmapMixedAsync(rawCells, serverId, metric, startUtc, endUtc, names.Length == 0 ? null : names[0], databaseNames, cancellationToken);
        }
        else
        {
            var token = ViewerReadScope.Effective(cancellationToken);
            await using var connection = await _dataSource.OpenConnectionAsync(token);
            await using var command = new NpgsqlCommand(BuildQueryHeatmapSql(metric), connection);
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            AddServerWindowParameters(command, serverId, startUtc, endUtc);
            command.Parameters.Add(DatabaseFilterParameter(databaseNames));
            await ReadHeatmapCellsAsync(command, rawCells, cancellationToken);
            await NameHeatmapCellsAsync(connection, null, rawCells, serverId, metric, startUtc, endUtc, databaseNames, token);
        }

        return rawCells;
    }

    /// <summary>
    /// The Query Heatmap grid for one metric over [<paramref name="startUtc"/>, <paramref name="endUtc"/>]: query counts per (5-minute bin x log-magnitude
    /// bucket), with the hottest query per cell for hover. Cells come from the hourly cell table for the whole hours it holds and from
    /// <see cref="BuildQueryHeatmapSql"/> for the rest (<see cref="ReadQueryHeatmapCellsAsync"/>). Grid assembly is Lite's post-processing verbatim.
    /// </summary>
    public async Task<HeatmapResult> GetQueryHeatmapAsync(
        int serverId, HeatmapMetric metric, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default)
    {
        var rawCells = await ReadQueryHeatmapCellsAsync(serverId, metric, startUtc, endUtc, databaseNames, cancellationToken);

        if (rawCells.Count == 0)
        {
            return new HeatmapResult();
        }

        var times = rawCells.Select(c => c.TimeBucket).Distinct().OrderBy(t => t).ToArray();
        var timeIndex = new Dictionary<DateTime, int>();
        for (int i = 0; i < times.Length; i++)
        {
            timeIndex[times[i]] = i;
        }

        var intensities = new double[HeatmapBucketCount, times.Length];
        var cellDetails = new HeatmapCell[HeatmapBucketCount, times.Length];

        foreach (var cell in rawCells)
        {
            if (!timeIndex.TryGetValue(cell.TimeBucket, out int col))
            {
                continue;
            }

            int row = Math.Clamp(cell.BucketIndex, 0, HeatmapBucketCount - 1);
            intensities[row, col] = cell.Count;
            cellDetails[row, col] = cell;
        }

        return new HeatmapResult
        {
            Intensities = intensities,
            TimeBuckets = times,
            BucketLabels = HeatmapBucketLabels[metric],
            CellDetails = cellDetails,
        };
    }

    private static bool NeedsName(HeatmapCell cell) => QueryHeatmapNames.NeedsName(cell.Count, cell.TopQueryHash, cell.TopQueryText);

    /// <summary>#13812: names the cells a WAITFOR shell tops by their next ranked query (<see cref="QueryHeatmapNames"/>). Counts stay, and so do the names when the lookup fails.</summary>
    private static async Task NameHeatmapCellsAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, List<HeatmapCell> cells, int serverId, HeatmapMetric metric, DateTime startUtc, DateTime endUtc,
        IReadOnlyList<string>? databaseNames, CancellationToken cancellationToken)
    {
        var shells = cells.FindAll(NeedsName);
        var metricIndex = Enum.IsDefined(metric) ? (int)metric : 0;
        foreach (var (index, hash, text) in await QueryHeatmapNames.TryReadAsync(
            connection, transaction, serverId, metricIndex, databaseNames, 5, startUtc, endUtc,
            shells.ConvertAll(c => (c.TimeBucket, c.BucketIndex)), ViewerCommandDeadlines.CurrentInteractiveReadSeconds,
            ex => ViewerLogger.Warn("ViewerDataService", $"#13812 the heatmap's name lookup failed for server {serverId}; {shells.Count} cells keep the name of a WAITFOR: {ex.GetType().Name}: {ex.Message}"),
            cancellationToken))
        {
            shells[index].TopQueryHash = hash ?? "";
            shells[index].TopQueryText = text ?? "";
        }
    }

    private static async Task ReadHeatmapCellsAsync(NpgsqlCommand command, List<HeatmapCell> cells, CancellationToken cancellationToken)
    {
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            cells.Add(new HeatmapCell
            {
                TimeBucket = reader.GetDateTime(0),
                BucketIndex = reader.IsDBNull(1) ? 0 : Convert.ToInt32(reader.GetValue(1)),
                Count = reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2)),
                TopQueryHash = reader.IsDBNull(3) ? "" : reader.GetString(3),
                TopQueryText = reader.IsDBNull(4) ? "" : reader.GetString(4),
            });
        }
    }

    /// <summary>
    /// #9993: the heatmap cells of <c>(startUtc, endUtc]</c> from the hourly cell table for the hours it holds whole, and from raw for the others.
    /// The plan, the table read and each raw range run on one repeatable-read transaction so a build or a late row between them cannot change the plan.
    /// A store below V325, or a window with too few whole hours in the table, runs the one raw statement over the whole window.
    /// Cells of different hours never share a 5-minute bin, so the cells are concatenated, never summed.
    /// </summary>
    private async Task ReadHeatmapMixedAsync(
        List<HeatmapCell> cells, int serverId, HeatmapMetric metric, DateTime startUtc, DateTime endUtc, string? database,
        IReadOnlyList<string>? databaseNames, CancellationToken cancellationToken)
    {
        var timeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        /* The plan, the table read and every raw range run under the read's effective token, the scope's when the caller passed none (#9993). */
        cancellationToken = ViewerReadScope.Effective(cancellationToken);
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);
        var plan = await QueryHeatmapHourly.PlanReadAsync(connection, transaction, serverId, startUtc, endUtc, timeout, cancellationToken);

        var sql = BuildQueryHeatmapSql(metric);
        foreach (var (after, through) in plan?.RawRanges ?? new[] { (startUtc, endUtc) })
        {
            await using var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = timeout };
            AddServerWindowParameters(command, serverId, after, through);
            command.Parameters.Add(DatabaseFilterParameter(databaseNames));
            await ReadHeatmapCellsAsync(command, cells, cancellationToken);
        }

        if (plan is not null)
        {
            foreach (var cell in await QueryHeatmapHourly.ReadCellsAsync(connection, transaction, serverId, (int)metric, database, plan, timeout, cancellationToken))
            {
                cells.Add(new HeatmapCell
                {
                    TimeBucket = cell.TimeBin,
                    BucketIndex = cell.BucketIndex,
                    Count = cell.Count,
                    TopQueryHash = cell.TopQueryHash ?? "",
                    TopQueryText = cell.TopQueryText ?? "",
                });
            }
        }

        await NameHeatmapCellsAsync(connection, transaction, cells, serverId, metric, startUtc, endUtc, databaseNames, cancellationToken);
    }
}
