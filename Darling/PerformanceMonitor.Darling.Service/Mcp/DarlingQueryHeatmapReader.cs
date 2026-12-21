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
using NpgsqlTypes;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>Which per-execution metric the Query Heatmap buckets rows by — the viewer's
/// <c>HeatmapMetric</c>, which is itself Lite's. Copied rather than referenced because the headless
/// service does not (and should not) reference the WPF viewer.</summary>
public enum HeatmapMetric
{
    Duration,
    Cpu,
    LogicalReads,
    LogicalWrites,
    ExecutionCount,
}

/// <summary>
/// The service-side read behind get_query_heatmap (#2484): the viewer's <c>ViewerDataService.BuildQueryHeatmapSql</c> with a bound bin width,
/// <c>ORDER BY time_bin DESC</c> plus <c>LIMIT</c> (a cap keeps the newest bins), and a caller-side preview width (#4198).
/// A cell's distinct count and most-executed row come from <c>per_hash</c> and <c>cells</c>, with no window function (#9993, #10243).
/// Ties on the execution count break by hash, then text, so a cell has one answer whatever the plan.
/// <c>ViewerQueryHeatmapOracleLiveTests</c> holds the viewer and this read to the same cells.
/// <para>Bins use <c>date_bin</c> with the Unix epoch origin, as the viewer does. DuckDB <c>time_bucket</c> defaults to 2000-01-03,
/// which bins differently at widths such as 7 minutes, so Lite passes the epoch too.</para>
/// <para>A stored read. <c>query_stats</c> is periodic, so an empty window means nobody looked and <see cref="HeatmapCoverageSql"/> probes the data.</para>
/// <para>#4233: <c>base</c> reads <c>query_stats</c>, not <c>v_query_stats</c>, and text resolves for the top row of each kept cell only.
/// <see cref="BuildWholeTextSql"/> completes a 120-character preview (#10243).</para>
/// <para>The SQL is built by a public method so tests can pin the dialect without a live Postgres.</para>
/// </summary>
internal static class DarlingQueryHeatmapReader
{
    /// <summary>The desktop viewer's bin width, and therefore this read's default. Not derived from the
    /// window length — the viewer hardcodes <c>INTERVAL '5 minutes'</c> whatever range is on screen.</summary>
    public const int ViewerBucketMinutes = 5;

    /// <summary>The widest bin a caller may ask for: one day. Past this the "heatmap" is one column.</summary>
    public const int MaxBucketMinutes = 1440;

    /// <summary>The seven log-magnitude rows of the grid — the viewer's, not a new banding.</summary>
    public const int BucketCount = 7;

    /// <summary>One heatmap cell: the query count in a (time bin x magnitude bucket) plus its most-executed query.
    /// <see cref="TopQueryTextTruncated"/> is true when <see cref="TopQueryText"/> is a preview shorter than the stored statement (#4198).
    /// </summary>
    public sealed record HeatmapCellRow(
        DateTime TimeBucket,
        int BucketIndex,
        long QueryCount,
        string TopQueryHash,
        string TopQueryText,
        bool TopQueryTextTruncated,
        bool TopQueryTextPending = false);

    /// <summary>The viewer's per-metric magnitude labels, verbatim. Duration and CPU are milliseconds per
    /// execution; the rest are plain counts, so the two families label the same seven buckets differently.
    /// Returned with every result — a bare <c>bucket_index</c> is unreadable without them.</summary>
    public static readonly IReadOnlyDictionary<HeatmapMetric, string[]> BucketLabels =
        new Dictionary<HeatmapMetric, string[]>
        {
            [HeatmapMetric.Duration] = new[] { "0-1ms", "1-10ms", "10-100ms", "100ms-1s", "1-10s", "10-100s", ">100s" },
            [HeatmapMetric.Cpu] = new[] { "0-1ms", "1-10ms", "10-100ms", "100ms-1s", "1-10s", "10-100s", ">100s" },
            [HeatmapMetric.LogicalReads] = new[] { "0-1", "1-10", "10-100", "100-1K", "1K-10K", "10K-100K", ">100K" },
            [HeatmapMetric.LogicalWrites] = new[] { "0-1", "1-10", "10-100", "100-1K", "1K-10K", "10K-100K", ">100K" },
            [HeatmapMetric.ExecutionCount] = new[] { "0-1", "1-10", "10-100", "100-1K", "1K-10K", "10K-100K", ">100K" },
        };

    /// <summary>
    /// The per-execution metric expression, identical to the viewer's <c>HeatmapMetricExpr</c> and Lite's <c>GetMetricColumn</c>.
    /// Internal constants only, so composing it into the SQL is injection-safe. The caller's <c>metric</c> goes through <see cref="TryParseMetric"/> first.
    /// </summary>
    public static string MetricExpression(HeatmapMetric metric) => metric switch
    {
        HeatmapMetric.Duration => "(delta_elapsed_time / 1000.0) / NULLIF(delta_execution_count, 0)",
        HeatmapMetric.Cpu => "(delta_worker_time / 1000.0) / NULLIF(delta_execution_count, 0)",
        HeatmapMetric.LogicalReads => "CAST(delta_logical_reads AS DOUBLE PRECISION) / NULLIF(delta_execution_count, 0)",
        HeatmapMetric.LogicalWrites => "CAST(delta_logical_writes AS DOUBLE PRECISION) / NULLIF(delta_execution_count, 0)",
        HeatmapMetric.ExecutionCount => "CAST(delta_execution_count AS DOUBLE PRECISION)",
        _ => "(delta_elapsed_time / 1000.0) / NULLIF(delta_execution_count, 0)",
    };

    /// <summary>The snake_case name a caller passes, and the one echoed back in the result.</summary>
    public static string MetricName(HeatmapMetric metric) => metric switch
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
    public static string MetricUnit(HeatmapMetric metric) => metric switch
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
    /// no sign anything went wrong. Lite's twin accepts exactly these five names.</summary>
    public static bool TryParseMetric(string? metric, out HeatmapMetric parsed)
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

    /// <summary>
    /// The viewer's heatmap read for one metric, capped to the newest cells. $1 server_id, $2 window start, $3 window end, $4 database
    /// filter (text[] or NULL), $5 bin width in minutes, $6 cell cap. The preview is <see cref="QueryHeatmapHourly.PreviewWidth"/> characters, read from the
    /// text dimension for kept cells only. A full-width preview is completed by <see cref="BuildWholeTextSql"/> before the statement filter judges it (#5320).
    /// The truncation signal (#4198) is the judged text running past the caller's preview length.
    /// <para>#10243: <c>per_hash</c> keeps each (cell, <c>query_hash</c>) group's most-executed row (a NULL hash is one group, #7881) as an array
    /// of count bytes, hash, text preview, digest, so ties break by hash then text. <c>cells</c> counts the hashes and keeps the largest array.
    /// The hash groups under the <c>C</c> collation so sorting compares bytes whatever the database locale.</para>
    /// <para>Ordered newest bin first so the cap keeps the recent end. The tool re-sorts chronologically.</para>
    /// </summary>
    public static string BuildQueryHeatmapSql(HeatmapMetric metric)
    {
        var metricExpr = MetricExpression(metric);
        return $"""
            WITH base AS (
                SELECT
                    date_bin(($5::integer * INTERVAL '1 minute'), collection_time, TIMESTAMP '1970-01-01 00:00:00') AS time_bin,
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
                /* One row per query_hash in a cell, a NULL hash one group (#7881), with that hash's most-executed row: the count's bytes lead the
                   array, so the largest array is the row with the most executions, and its hash, inline text (cut to the preview width) and text
                   digest come out of it. */
                SELECT
                    time_bin,
                    bucket_index,
                    MAX(ARRAY[int8send(delta_execution_count), convert_to(query_hash, 'UTF8'), convert_to(LEFT(query_text, {QueryHeatmapHourly.PreviewWidth}), 'UTF8'), query_text_digest]) AS top_row
                FROM binned
                GROUP BY time_bin, bucket_index, query_hash COLLATE "C"
            ),
            cells AS (
                /* #7881: query_count is DISTINCT query_hash in the cell, not the sample rows (one per collection x plan x handle, so a steady
                   query counted once per collection): per_hash holds one row per hash, and a cell with rows always has one. */
                SELECT
                    time_bin,
                    bucket_index,
                    COUNT(*) AS query_count,
                    MAX(top_row) AS top_row
                FROM per_hash
                GROUP BY time_bin, bucket_index
            ),
            kept AS (
                SELECT
                    time_bin,
                    bucket_index,
                    query_count,
                    top_row
                FROM cells
                ORDER BY time_bin DESC, bucket_index
                LIMIT $6
            )
            SELECT
                time_bin,
                bucket_index,
                query_count,
                convert_from(top_row[2], 'UTF8') AS top_query_hash,
                LEFT(COALESCE(convert_from(top_row[3], 'UTF8'), (SELECT d.query_text FROM query_text_dim d WHERE d.digest = kept.top_row[4])), {QueryHeatmapHourly.PreviewWidth}) AS top_query_text
            FROM kept
            ORDER BY time_bin DESC, bucket_index
            """;
    }

    /// <summary>
    /// #10243: the whole statement text of cells whose 120-character preview may be cut, for the cells a capped read keeps. $1 server_id, $2 bin width
    /// in minutes, $3 database filter (text[] or NULL), $4 the cells' bins (timestamp[]), $5 their magnitude buckets (integer[]), $6 their hashes (text[],
    /// NULL for a NULL hash), $7 their previews (text[]), $8 the read's window start (exclusive) and $9 its end (inclusive). One row per cell, in order:
    /// its ordinal (from 1) and its whole text, NULL when no row answers.
    /// <para>The text is the text of the cell's own top row. The cell's array is <c>MAX(ARRAY[count bytes, hash, inline preview, digest])</c>, which compares
    /// elements in order with a NULL above any other. The lookup therefore orders by count, then rows with no inline text first, then the larger digest (NULL first),
    /// then the larger whole text under the <c>C</c> collation. That last key is not in the array: it separates inline rows of one hash that tie on count and
    /// share their first 120 characters, so one text answers whatever the plan. A NULL hash matches only NULL hashes, so each arm names its index.</para>
    /// <para>The window is the read's own, <c>(readFromUtc, endUtc]</c>, so a bin the window cuts reads the same rows as the cell statement.
    /// A probe is one range of <c>idx_query_stats_server_hash_time</c> over the cell's bin, not the hash's whole history.</para>
    /// </summary>
    public static string BuildWholeTextSql(HeatmapMetric metric)
    {
        var metricExpr = MetricExpression(metric);
        string Arm(string hashPredicate) => $"""
                    SELECT COALESCE(q.query_text, d.query_text) COLLATE "C" AS whole_text, q.delta_execution_count AS delta_execution_count, (q.query_text IS NULL) AS inline_is_null, q.query_text_digest AS query_text_digest
                    FROM query_stats AS q
                    LEFT JOIN query_text_dim AS d ON d.digest = q.query_text_digest
                    WHERE {hashPredicate}
                    AND   q.server_id = $1
                    AND   q.collection_time >= t.time_bin
                    AND   q.collection_time < t.time_bin + ($2::integer * INTERVAL '1 minute')
                    AND   q.collection_time > $8
                    AND   q.collection_time <= $9
                    AND   ($3::text[] IS NULL OR q.database_name = ANY($3))
                    AND   q.delta_execution_count > 0
                    AND   {metricExpr} IS NOT NULL
                    AND   {QueryHeatmapHourly.MagnitudeCase(metricExpr)} = t.bucket_index
                    AND   LEFT(COALESCE(q.query_text, d.query_text), {QueryHeatmapHourly.PreviewWidth}) = t.preview
                    ORDER BY q.delta_execution_count DESC, (q.query_text IS NULL) DESC, q.query_text_digest DESC NULLS FIRST, COALESCE(q.query_text, d.query_text) COLLATE "C" DESC
                    LIMIT 1
            """;
        return $"""
            SELECT t.ord, l.whole_text
            FROM unnest($4::timestamp[], $5::integer[], $6::text[], $7::text[]) WITH ORDINALITY AS t(time_bin, bucket_index, query_hash, preview, ord)
            LEFT JOIN LATERAL
            (
                (
            {Arm("t.query_hash IS NOT NULL AND q.query_hash = t.query_hash")}
                )
                UNION ALL
                (
            {Arm("t.query_hash IS NULL AND q.query_hash IS NULL")}
                )
                ORDER BY delta_execution_count DESC, inline_is_null DESC, query_text_digest DESC NULLS FIRST, whole_text DESC
                LIMIT 1
            ) AS l ON TRUE
            ORDER BY t.ord
            """;
    }

    /// <summary>
    /// Whether this server has query stats at all, and whether it has any inside the window. One round trip, run only on the empty path.
    /// <para>This probes the data, not SUCCESS rows in <c>collection_log</c>: <c>query_stats</c> is periodic, so a server with zero rows in its
    /// whole history was never collected. For blocking or deadlocks zero rows is a healthy answer, so a data probe would misreport there.</para>
    /// <para>The FROM matches the read's (<c>query_stats</c> directly, #4233). $1 server_id, $2 window start, $3 window end.</para>
    /// </summary>
    public const string HeatmapCoverageSql = """
        SELECT
            EXISTS (
                SELECT 1
                FROM query_stats
                WHERE server_id = $1
            ) AS has_any,
            EXISTS (
                SELECT 1
                FROM query_stats
                WHERE server_id = $1
                AND   collection_time > $2
                AND   collection_time <= $3
            ) AS has_in_window
        """;

    /// <summary>The bin width, in minutes, from which the heat map reads whole hours from the hourly rollup (#8570).</summary>
    public const int RollupMinBucketMinutes = 60;

    /// <summary>The source name a reply carries when the heat map read the raw <c>query_stats</c> rows only.</summary>
    public const string SourceRaw = "raw";

    /// <summary>The source name a reply carries when whole hours came from the hourly rollup (#8570). The hours the rollup does
    /// not cover yet, and the partial hours at either end of the window, are still read raw.</summary>
    public const string SourceHourlyRollup = "hourly_rollup";

    /// <summary>Whether the hourly rollup carries what <paramref name="metric"/> needs. It holds the elapsed time, the CPU time and the
    /// execution count of each hour, so the two per-execution time metrics can be rebuilt from it. It holds no logical reads or writes, and
    /// the execution count metric is a per-sample figure that an hour's sum cannot give back, so those three read raw at every bin width.</summary>
    public static bool RollupServes(HeatmapMetric metric) => metric is HeatmapMetric.Duration or HeatmapMetric.Cpu;

    /// <summary>
    /// #8570: where the rollup stands in for the raw rows. <see cref="HourlyRelation"/> is the stitched FROM item (aliased <c>f</c>),
    /// <see cref="FromUtc"/> the first whole hour the rollup serves, <see cref="ToUtc"/> the exclusive bucket bound: the
    /// earlier of the window's last whole hour and the rollup's materialization ceiling. Hours outside that span are read raw.
    /// </summary>
    internal sealed record HeatmapRollupPlan(string HourlyRelation, DateTime FromUtc, DateTime ToUtc);

    /// <summary>What one heat map read answered: the cells, the source that served them (<see cref="SourceRaw"/> or
    /// <see cref="SourceHourlyRollup"/>) and the span the rollup served. <c>Statements</c> counts the reads taken: one per slice
    /// (<see cref="FirstSliceBins"/>, <see cref="NextSliceBins"/>), plus the whole window when no slice answered enough cells.
    /// <c>BuiltHours</c> is the whole hours that came from the hourly cell table (#9993). <c>RawReads</c> and
    /// <c>Lookups</c> count the raw range statements and whole-text lookups across every step.</summary>
    internal sealed record HeatmapRead(
        List<HeatmapCellRow> Rows, string Source, HeatmapRollupPlan? Rollup, DateTime ReadFromUtc = default, int Statements = 1, int BuiltHours = 0, int RawReads = 0, int Lookups = 0);

    private static readonly DateTime Epoch = new(1970, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);

    /// <summary>
    /// #10243: the bins of the first slice read, <paramref name="limit"/> cells over the most a bin holds (<see cref="BucketCount"/> magnitude
    /// buckets): the fewest bins that can answer <paramref name="limit"/> cells. A slice that answers fewer widens by <see cref="NextSliceBins"/>.
    /// </summary>
    internal static int FirstSliceBins(int limit) => Math.Max(1, (int)(((long)Math.Max(limit, 1) + BucketCount - 1) / BucketCount));

    /// <summary>
    /// #10243: the bins of the slice after one of <paramref name="bins"/> bins that answered <paramref name="cells"/> cells, fewer than the
    /// <paramref name="limit"/> cap. If twice the bins hold the cap, the next slice is twice the bins. Otherwise it is 1.5 times the bins the cap needs
    /// (older bins can be sparser), so a read that cannot fill the cap gets there in one wide slice. A slice with no cell is sized as if it had one.
    /// The cap keeps the newest cells whatever the slice sizes, so only the statements and rows read depend on this rule.
    /// </summary>
    internal static int NextSliceBins(int bins, int cells, int limit)
    {
        var found = Math.Max(cells, 1);
        var cap = Math.Max(limit, 1);
        var binsThatHoldTheCap = ((long)bins * cap + found - 1) / found;
        if (binsThatHoldTheCap <= 2L * bins)
        {
            return (int)Math.Min(2L * bins, int.MaxValue);
        }

        return (int)Math.Min((3L * bins * cap + 2L * found - 1) / (2L * found), int.MaxValue);
    }

    /// <summary>
    /// #10243: whether the read goes by slices at all. A window of no more than three <see cref="FirstSliceBins"/> bins (where
    /// <see cref="NewestBinsFloor"/> answers null) is read whole, which costs no more than the slices would.
    /// </summary>
    internal static bool SliceBeforeTheWhole(DateTime startUtc, DateTime endUtc, int bucketMinutes, int limit)
        => NewestBinsFloor(startUtc, endUtc, bucketMinutes, (int)Math.Min(3L * FirstSliceBins(limit), int.MaxValue)) is not null;

    /// <summary>
    /// #10243: whether a slice of <paramref name="bins"/> bins spans half the window's bins or more. Slices nest, so once the next one is half the window,
    /// the slices left cost about as much as the whole read and the read goes to the whole window.
    /// </summary>
    internal static bool SliceSpansHalfTheWindow(DateTime startUtc, DateTime endUtc, int bucketMinutes, int bins)
    {
        var width = TimeSpan.FromMinutes(Math.Max(bucketMinutes, 1)).Ticks;
        var windowBins = (endUtc - Epoch).Ticks / width - (startUtc - Epoch).Ticks / width + 1;
        return 2L * bins >= windowBins;
    }

    /// <summary>
    /// #9965: the start of the newest <paramref name="bins"/> bins on the read's <c>date_bin</c> origin, or null when the window starts inside them
    /// (the read is then the whole window). Cells of bins at or after the boundary are the same whether the read starts here or at the window start.
    /// The read's start is <c>boundary - 1 microsecond</c>, so <c>collection_time &gt; start</c> means <c>collection_time &gt;= boundary</c>.
    /// </summary>
    internal static DateTime? NewestBinsFloor(DateTime startUtc, DateTime endUtc, int bucketMinutes, int bins)
    {
        if (bins < 1 || bucketMinutes < 1 || endUtc < Epoch)
        {
            return null;
        }

        var width = TimeSpan.FromMinutes(bucketMinutes).Ticks;
        var newestBin = (endUtc - Epoch).Ticks / width;
        var firstBin = newestBin - (bins - 1);
        if (firstBin <= 0)
        {
            return null;
        }

        var floor = DateTime.SpecifyKind(Epoch.AddTicks(firstBin * width), DateTimeKind.Unspecified);
        return floor > startUtc ? floor : null;
    }

    /// <summary>One microsecond, the resolution of a PostgreSQL timestamp.</summary>
    private const long MicrosecondTicks = 10;

    /// <summary>
    /// #8570: the plan for a read, or null (read raw) unless every condition holds: a bin of 60 minutes or more, a metric the rollup carries
    /// (<see cref="RollupServes"/>), a measured materialization ceiling and floor, and at least one whole hour between them and the window.
    /// The window is cut to whole hours and a partial hour at either end is read raw, so a row never comes from both sources.
    /// </summary>
    internal static HeatmapRollupPlan? PlanRollup(RollupCoverage coverage, HeatmapMetric metric, int bucketMinutes, DateTime startUtc, DateTime endUtc)
    {
        if (bucketMinutes < RollupMinBucketMinutes || !RollupServes(metric))
        {
            return null;
        }

        /* #10226: the io hourly holds the same buckets and columns as the interval hourly, so where the interval hourly alone would serve the window
           and the io view reaches as far back into it, the io hourly serves, and its own ceiling bounds the read. */
        var hourly = coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, startUtc);
        if (coverage.HourlyEndCeiling(hourly, startUtc) is not DateTime ceiling
            || coverage.For(TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView).HourlyFloorUtc is not DateTime floor)
        {
            return null;
        }

        /* #10038: the window is (start, end], so a row stamped exactly at start is not in it, and the hour that starts at start holds such a row. The first
           whole hour of the window is therefore the first hour boundary strictly after start. The floor is the other kind of bound: the start of the oldest
           hour the rollup holds, inclusive, so a window that begins before it reads from the floor itself. */
        var from = startUtc >= floor ? FirstHourAfter(startUtc) : CeilingHour(floor);
        var lastWholeHour = new DateTime(endUtc.Year, endUtc.Month, endUtc.Day, endUtc.Hour, 0, 0, DateTimeKind.Unspecified);
        var to = lastWholeHour < ceiling ? lastWholeHour : ceiling;
        if (to <= from)
        {
            return null;
        }

        return new HeatmapRollupPlan(
            coverage.StitchedRelationSql(hourly, "f", startUtc, RollupCoverage.StitchTier.Hourly),
            DateTime.SpecifyKind(from, DateTimeKind.Unspecified),
            DateTime.SpecifyKind(to, DateTimeKind.Unspecified));
    }

    /// <summary>The first whole hour boundary strictly after <paramref name="t"/>: an exclusive window start on the hour is not its own first whole hour (#10038).</summary>
    private static DateTime FirstHourAfter(DateTime t)
        => new DateTime(t.Year, t.Month, t.Day, t.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(1);

    private static DateTime CeilingHour(DateTime t)
    {
        var hour = new DateTime(t.Year, t.Month, t.Day, t.Hour, 0, 0, DateTimeKind.Unspecified);
        return hour == t ? hour : hour.AddHours(1);
    }

    /// <summary>
    /// The window-floor probe's sources for a rollup read: the raw table, plus the hourly relations the read's FROM item names. A successor
    /// a stitch takes only from the stitch floor up carries that floor, as the compose route's data-start probe does.
    /// </summary>
    internal static IReadOnlyList<DataWindowFloor.Source> NoticeSources(RollupCoverage coverage, HeatmapRollupPlan plan, DateTime startUtc)
    {
        var sources = new List<DataWindowFloor.Source> { DataWindowFloor.Source.ForCollectorTable("query_stats") };
        var successor = TimescaleSupport.SuccessorOf(TimescaleSupport.QueryStatsHourlyView);
        var stitchFloor = coverage.StitchFloor(TimescaleSupport.QueryStatsHourlyView, RollupCoverage.StitchTier.Hourly, startUtc);

        /* #10226: the io hourly can name the FROM item in the interval hourly's place, and its notice is the interval hourly's: the same probe over the
           relation the read named, from the stitch floor up when the clause is a stitch (a stitch names the interval hourly). */
        foreach (var relation in new[] { TimescaleSupport.QueryStatsHourlyView, successor, successor is null ? null : TimescaleSupport.IoSuccessorOf(successor) })
        {
            if (relation is null || !plan.HourlyRelation.Contains("collect." + relation + " ", StringComparison.Ordinal))
            {
                continue;
            }

            DateTime? lowerBound = stitchFloor is not null && string.Equals(TimescaleSupport.IntervalHourlyOf(relation), successor, StringComparison.Ordinal) ? stitchFloor : null;
            if (DataWindowFloor.Source.TryForRollup(relation, out var rollup, lowerBound))
            {
                sources.Add(rollup);
            }
        }

        return sources;
    }

    /// <summary>
    /// #8570: the heat map over the hourly rollup, for bins of <see cref="RollupMinBucketMinutes"/> minutes or more. Parameters are those of
    /// <see cref="BuildQueryHeatmapSql"/> ($1 to $6), plus $7 the first whole hour the rollup serves and $8 the exclusive bucket bound.
    /// <para>Three arms feed one <c>base</c>: raw rows before $7, the rollup's whole hours from $7 to $8, and raw rows from $8. A rollup hour
    /// (one row per database, query_hash, sql_handle) counts as one sample whose metric is the hour's sum over its executions, so a cell
    /// counts each query's hourly average where the raw read counts every sample. An hour counts once, in the bin that holds its start.</para>
    /// <para>The rollup carries no statement text. The top query of each winning cell (after the cap) takes the text of its hash's newest raw row through
    /// <c>idx_query_stats_server_hash_time</c>, falling back to <c>query_text_dim</c>. A hash whose raw rows have aged out reads empty text.
    /// <paramref name="shortAnswerReadsNoText"/> is for a slice the caller re-reads wider when it answers fewer cells than the cap ($6): the probes run
    /// only when the winners reach the cap.</para>
    /// </summary>
    public static string BuildQueryHeatmapRollupSql(HeatmapMetric metric, string hourlyRelation, bool shortAnswerReadsNoText = false)
    {
        var textGate = shortAnswerReadsNoText ? "AND   (SELECT COUNT(*) FROM winners) >= $6" : "";
        var rawMetric = MetricExpression(metric);
        var hourlyMetric = metric == HeatmapMetric.Cpu
            ? "(f.worker_time_sum / 1000.0) / NULLIF(f.execution_count_sum, 0)"
            : "(f.elapsed_time_sum / 1000.0) / NULLIF(f.execution_count_sum, 0)";
        return $"""
            WITH base AS (
                SELECT
                    date_bin(($5::integer * INTERVAL '1 minute'), collection_time, TIMESTAMP '1970-01-01 00:00:00') AS time_bin,
                    {rawMetric} AS metric_value,
                    query_hash,
                    delta_execution_count
                FROM query_stats
                WHERE server_id = $1
                AND   collection_time > $2
                AND   collection_time < $7
                AND   collection_time <= $3
                AND   ($4::text[] IS NULL OR database_name = ANY($4))
                AND   delta_execution_count > 0
                AND   {rawMetric} IS NOT NULL
                UNION ALL
                SELECT
                    date_bin(($5::integer * INTERVAL '1 minute'), f.bucket, TIMESTAMP '1970-01-01 00:00:00') AS time_bin,
                    {hourlyMetric} AS metric_value,
                    f.query_hash,
                    f.execution_count_sum AS delta_execution_count
                FROM {hourlyRelation}
                WHERE f.server_id = $1
                AND   f.bucket >= $7
                AND   f.bucket < $8
                AND   ($4::text[] IS NULL OR f.database_name = ANY($4))
                AND   f.execution_count_sum > 0
                AND   {hourlyMetric} IS NOT NULL
                UNION ALL
                SELECT
                    date_bin(($5::integer * INTERVAL '1 minute'), collection_time, TIMESTAMP '1970-01-01 00:00:00') AS time_bin,
                    {rawMetric} AS metric_value,
                    query_hash,
                    delta_execution_count
                FROM query_stats
                WHERE server_id = $1
                AND   collection_time >= $8
                AND   collection_time > $2
                AND   collection_time <= $3
                AND   ($4::text[] IS NULL OR database_name = ANY($4))
                AND   delta_execution_count > 0
                AND   {rawMetric} IS NOT NULL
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
                    delta_execution_count
                FROM base
            ),
            hashed AS (
                SELECT
                    time_bin,
                    bucket_index,
                    query_hash,
                    delta_execution_count,
                    ROW_NUMBER() OVER (PARTITION BY time_bin, bucket_index, query_hash ORDER BY delta_execution_count DESC) AS hash_rn
                FROM binned
            ),
            ranked AS (
                SELECT
                    time_bin,
                    bucket_index,
                    query_hash,
                    SUM(CASE WHEN hash_rn = 1 THEN 1 ELSE 0 END) OVER (PARTITION BY time_bin, bucket_index) AS query_count,
                    /* A tie on the execution count is decided by the hash bytes, a NULL hash first: the viewer's rule (#10243), so a cell has one answer. */
                    ROW_NUMBER() OVER (PARTITION BY time_bin, bucket_index ORDER BY delta_execution_count DESC, query_hash COLLATE "C" DESC NULLS FIRST) AS rn
                FROM hashed
            ),
            winners AS (
                SELECT time_bin, bucket_index, query_count, query_hash
                FROM ranked
                WHERE rn = 1
                ORDER BY time_bin DESC, bucket_index
                LIMIT $6
            )
            SELECT
                w.time_bin,
                w.bucket_index,
                w.query_count,
                w.query_hash AS top_query_hash,
                COALESCE(l.query_text, d.query_text) AS top_query_text
            FROM winners AS w
            LEFT JOIN LATERAL
            (
                (
                    SELECT q.query_text, q.query_text_digest, q.collection_time
                    FROM query_stats AS q
                    WHERE w.query_hash IS NOT NULL
                    {textGate}
                    AND   q.server_id = $1
                    AND   q.query_hash = w.query_hash
                    AND   (q.query_text IS NOT NULL OR EXISTS (SELECT 1 FROM query_text_dim AS d0 WHERE d0.digest = q.query_text_digest))
                    ORDER BY q.collection_time DESC
                    LIMIT 1
                )
                UNION ALL
                (
                    SELECT q.query_text, q.query_text_digest, q.collection_time
                    FROM query_stats AS q
                    WHERE w.query_hash IS NULL
                    {textGate}
                    AND   q.server_id = $1
                    AND   q.query_hash IS NULL
                    AND   (q.query_text IS NOT NULL OR EXISTS (SELECT 1 FROM query_text_dim AS d0 WHERE d0.digest = q.query_text_digest))
                    ORDER BY q.collection_time DESC
                    LIMIT 1
                )
                ORDER BY collection_time DESC
                LIMIT 1
            ) AS l ON TRUE
            LEFT JOIN query_text_dim AS d ON d.digest = l.query_text_digest
            ORDER BY w.time_bin DESC, w.bucket_index
            """;
    }

    /// <summary>
    /// #8570: <see cref="GetQueryHeatmapAsync"/> with the rollup route. Reads whole hours from the hourly rollup when <see cref="PlanRollup"/> allows
    /// it and raw otherwise, and says which.
    /// <para>#9965: the cap keeps the newest cells, so the read first covers only the newest bins (<see cref="NewestBinsFloor"/>). A slice that answers
    /// <paramref name="limit"/> cells holds exactly the first <paramref name="limit"/> cells of the whole-window read. #10243: a shorter slice is read again over
    /// the bins its own density says the cap needs (<see cref="FirstSliceBins"/>, <see cref="NextSliceBins"/>), until a slice answers enough, the next slice would span
    /// half the window (<see cref="SliceSpansHalfTheWindow"/>) or start inside it, or <see cref="SlicesWithoutGainBeforeTheWhole"/> slices in a row add no cell.
    /// The window is then read whole. A dropped short slice runs no whole-text lookup. A window of no more than three first slices is read whole at once
    /// (<see cref="SliceBeforeTheWhole"/>).</para>
    /// <para>#10243: a raw read at 5-minute bins takes whole hours from the hourly cell table and reads raw only the edges and unbuilt hours
    /// (<see cref="ReadRawStepAsync"/>). <paramref name="boundTheRead"/> false reads the whole window at once from raw rows, the oracle tests compare to.</para>
    /// </summary>
    internal static Task<HeatmapRead> GetQueryHeatmapRoutedAsync(
        NpgsqlDataSource postgres, RollupCoverage coverage, int serverId, HeatmapMetric metric, DateTime startUtc, DateTime endUtc,
        DatabaseFilter databases, int bucketMinutes, int limit, int previewLength, CancellationToken cancellationToken = default)
        => GetQueryHeatmapRoutedAsync(postgres, coverage, serverId, metric, startUtc, endUtc, databases, bucketMinutes, limit, previewLength, boundTheRead: true, cancellationToken);

    /// <summary><see cref="GetQueryHeatmapRoutedAsync(NpgsqlDataSource, RollupCoverage, int, HeatmapMetric, DateTime, DateTime, DatabaseFilter, int, int, int, CancellationToken)"/>
    /// with the choice of reading the whole window at once (<paramref name="boundTheRead"/> false), which is the oracle the tests compare the bounded read to.</summary>
    internal static Task<HeatmapRead> GetQueryHeatmapRoutedAsync(
        NpgsqlDataSource postgres, RollupCoverage coverage, int serverId, HeatmapMetric metric, DateTime startUtc, DateTime endUtc,
        DatabaseFilter databases, int bucketMinutes, int limit, int previewLength, bool boundTheRead, CancellationToken cancellationToken)
        => GetQueryHeatmapRoutedAsync(postgres, coverage, serverId, metric, startUtc, endUtc, databases, bucketMinutes, limit, previewLength, boundTheRead, hooks: null, cancellationToken);

    /// <summary>
    /// Test seams of a read, null in production. <c>AfterShortSlice</c> is called with the slices read so far after each slice that answered too few cells.
    /// <c>AfterPlan</c> is called inside a raw step before any raw statement runs: after the built-hours plan was read, or with no plan read when the step
    /// is raw alone (built hours unused, a filter of two or more databases, a bin other than 5 minutes, fewer than <see cref="QueryHeatmapHourly.MinMid"/> whole hours).
    /// A plan that answers null (cell tables absent, or too few built hours) also ends the step raw alone, with the plan's statements run before the hook.
    /// <c>BeforeLookup</c> is called inside a raw step before its whole-text lookup. <c>AfterRollupStep</c> is called after each rollup step's statement was read,
    /// with the cells it answered and how many came back with a text.
    /// A hook runs with the step's transaction (raw) or reader (rollup) still open and must not use the step's connection. A test commits from its own connection.
    /// <c>BeforeLookupCells</c> is called with the number of cells a lookup is about to complete, just before <c>BeforeLookup</c> (#11967).
    /// </summary>
    internal sealed record HeatmapReadHooks(
        Func<int, Task>? AfterShortSlice = null, Func<Task>? AfterPlan = null, Func<Task>? BeforeLookup = null, Func<int, int, Task>? AfterRollupStep = null,
        Func<int, Task>? BeforeLookupCells = null);

    /// <summary>
    /// #11967: the cut a reply makes on the cells of a read, run before any text is completed. It is given the cells (newest bin first), each with the text
    /// a 120-character preview cell has before its lookup (see <see cref="CompleteTextsAsync"/>), and returns the cells the reply keeps.
    /// The reader completes the text of those cells only. It depends on the cells' bins, buckets and counts, and on text only through its printed length.
    /// </summary>
    internal delegate IReadOnlyList<HeatmapCellRow> HeatmapReplyCut(IReadOnlyList<HeatmapCellRow> cells);

    /// <summary>The source name a read over <paramref name="plan"/> answers with: the rollup's when the plan is set, else the raw rows'.</summary>
    internal static string SourceOf(HeatmapRollupPlan? plan) => plan is null ? SourceRaw : SourceHourlyRollup;

    /// <summary>The slices that add no cell to the one before them, in a row, after which the read goes to the whole window: nested slices that find the same cells twice
    /// over twice the bins are not going to find more in the next, and each one read is a plan read, its raw ranges and a cell read.</summary>
    internal const int SlicesWithoutGainBeforeTheWhole = 2;

    /// <summary>The bounded or whole read, with the test seams of <paramref name="hooks"/> (see <see cref="HeatmapReadHooks"/>) and no reply cut: every cell's text is read.</summary>
    internal static Task<HeatmapRead> GetQueryHeatmapRoutedAsync(
        NpgsqlDataSource postgres, RollupCoverage coverage, int serverId, HeatmapMetric metric, DateTime startUtc, DateTime endUtc,
        DatabaseFilter databases, int bucketMinutes, int limit, int previewLength, bool boundTheRead, HeatmapReadHooks? hooks, CancellationToken cancellationToken)
        => GetQueryHeatmapRoutedAsync(postgres, coverage, serverId, metric, startUtc, endUtc, databases, bucketMinutes, limit, previewLength, boundTheRead, hooks, replyCut: null, cancellationToken);

    /// <summary>
    /// The bounded or whole read, with the test seams of <paramref name="hooks"/> (see <see cref="HeatmapReadHooks"/>). <paramref name="replyCut"/> set (#11967) is the cut the
    /// reply makes on the cells: only the cells it keeps have their whole text read (see <see cref="CompleteTextsAsync"/>), and the rows of the cells it drops are not for a reply.
    /// </summary>
    internal static async Task<HeatmapRead> GetQueryHeatmapRoutedAsync(
        NpgsqlDataSource postgres, RollupCoverage coverage, int serverId, HeatmapMetric metric, DateTime startUtc, DateTime endUtc,
        DatabaseFilter databases, int bucketMinutes, int limit, int previewLength, bool boundTheRead, HeatmapReadHooks? hooks, HeatmapReplyCut? replyCut, CancellationToken cancellationToken,
        bool deferWholeTexts = false)
    {
        var plan = PlanRollup(coverage, metric, bucketMinutes, startUtc, endUtc);
        var source = SourceOf(plan);
        var statements = 0;
        var rawReads = 0;
        var lookups = 0;

        if (boundTheRead && SliceBeforeTheWhole(startUtc, endUtc, bucketMinutes, limit))
        {
            var bins = FirstSliceBins(limit);
            var cellsBefore = 0;
            var slicesWithoutGain = 0;
            while (NewestBinsFloor(startUtc, endUtc, bucketMinutes, bins) is DateTime boundary)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var sliceStart = boundary.AddTicks(-MicrosecondTicks);
                var slicePlan = plan is not null && plan.FromUtc < boundary ? plan with { FromUtc = boundary } : plan;
                var slice = await RunAsync(postgres, serverId, metric, sliceStart, endUtc, databases, bucketMinutes, limit, previewLength, slicePlan, useBuiltHours: true, fullStepsOnly: true, hooks, replyCut, cancellationToken, deferWholeTexts);
                statements++;
                rawReads += slice.RawReads;
                lookups += slice.Lookups;
                if (slice.Cells >= limit)
                {
                    return new HeatmapRead(slice.Rows, source, plan, boundary, statements, slice.BuiltHours, rawReads, lookups);
                }

                if (hooks?.AfterShortSlice is { } afterShortSlice)
                {
                    await afterShortSlice(statements);
                }

                slicesWithoutGain = slice.Cells > cellsBefore ? 0 : slicesWithoutGain + 1;
                cellsBefore = slice.Cells;
                bins = NextSliceBins(bins, slice.Cells, limit);
                if (slicesWithoutGain >= SlicesWithoutGainBeforeTheWhole || SliceSpansHalfTheWindow(startUtc, endUtc, bucketMinutes, bins))
                {
                    break;
                }
            }
        }

        var whole = await RunAsync(postgres, serverId, metric, startUtc, endUtc, databases, bucketMinutes, limit, previewLength, plan, boundTheRead, fullStepsOnly: false, hooks, replyCut, cancellationToken, deferWholeTexts);
        return new HeatmapRead(whole.Rows, source, plan, startUtc, statements + 1, whole.BuiltHours, rawReads + whole.RawReads, lookups + whole.Lookups);
    }

    /// <summary>
    /// The cells one read answered: <c>Cells</c> is how many, <c>Rows</c> holds them with whole text (empty for a step told to skip the text of a short
    /// answer, see <c>fullStepsOnly</c> of <see cref="ReadRawStepAsync"/>). <c>BuiltHours</c> is the hours that came from the hourly cell table.
    /// <c>RawReads</c> and <c>Lookups</c> count the step's raw range statements and whole-text lookups.
    /// </summary>
    private sealed record StepRead(List<HeatmapCellRow> Rows, int Cells, int BuiltHours, int RawReads, int Lookups);

    /// <summary>Runs the raw read, or the rollup statement when <paramref name="plan"/> is set, over (<paramref name="readFromUtc"/>, <paramref name="endUtc"/>].
    /// <paramref name="fullStepsOnly"/> is true for a slice: a slice that answers fewer than <paramref name="limit"/> cells is read again over a wider window, so only
    /// its count of cells is used, the whole-text lookup is skipped and, on the rollup route, the statement reads no text of a short answer and builds no rows.</summary>
    private static async Task<StepRead> RunAsync(
        NpgsqlDataSource postgres, int serverId, HeatmapMetric metric, DateTime readFromUtc, DateTime endUtc,
        DatabaseFilter databases, int bucketMinutes, int limit, int previewLength, HeatmapRollupPlan? plan, bool useBuiltHours, bool fullStepsOnly, HeatmapReadHooks? hooks, HeatmapReplyCut? replyCut, CancellationToken cancellationToken,
        bool deferWholeTexts = false)
    {
        if (plan is null)
        {
            return await ReadRawStepAsync(postgres, serverId, metric, readFromUtc, endUtc, databases, bucketMinutes, limit, previewLength, useBuiltHours, fullStepsOnly, hooks, replyCut, cancellationToken, deferWholeTexts);
        }

        var cells = new List<RawCell>();
        await using var command = postgres.CreateCommand(BuildQueryHeatmapRollupSql(metric, plan.HourlyRelation, shortAnswerReadsNoText: fullStepsOnly));
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, readFromUtc, endUtc);
        command.Parameters.Add(databases.Parameter());
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = bucketMinutes });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = limit });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = plan.FromUtc, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = plan.ToUtc, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            /* The columns the statement returns, the text WHOLE (the rollup's text is not a preview). */
            cells.Add(new RawCell(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : Convert.ToInt32(reader.GetValue(1)),
                reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2)),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4)));
        }

        if (hooks?.AfterRollupStep is { } afterRollupStep)
        {
            await afterRollupStep(cells.Count, cells.Count(c => c.Preview is not null));
        }

        if (fullStepsOnly && cells.Count < limit)
        {
            return new StepRead(new List<HeatmapCellRow>(), cells.Count, 0, 0, 0);
        }

        var rows = cells.Select(c => CellRow(c.TimeBin, c.BucketIndex, c.QueryCount, c.Hash ?? "", c.Preview ?? "", previewLength)).ToList();
        return new StepRead(rows, rows.Count, 0, 0, 0);
    }

    /// <summary>One cell as the tool returns it. The whole statement text is judged by the statement filter before the preview is cut (#5320), and a
    /// named statement is the placeholder (no cut). The truncation signal (#4198) is the judged text running past <paramref name="previewLength"/>.</summary>
    private static HeatmapCellRow CellRow(DateTime timeBin, int bucketIndex, long queryCount, string hash, string wholeText, int previewLength)
    {
        var fetchedText = SensitiveStatements.Text(wholeText) ?? "";
        var truncated = fetchedText.Length > previewLength;
        return new HeatmapCellRow(
            timeBin,
            bucketIndex,
            queryCount,
            hash,
            truncated ? fetchedText[..McpHelpers.TextElementCutLength(fetchedText, previewLength)] : fetchedText,
            truncated);
    }

    /// <summary>One cell of a raw statement or of the hourly cell table, before its text is complete: the viewer's five columns, the text the
    /// preview of at most <see cref="QueryHeatmapHourly.PreviewWidth"/> characters.</summary>
    private sealed record RawCell(DateTime TimeBin, int BucketIndex, long QueryCount, string? Hash, string? Preview);

    /// <summary>
    /// #10243: the raw read of (<paramref name="readFromUtc"/>, <paramref name="endUtc"/>], newest cells first, at most <paramref name="limit"/>. At
    /// 5-minute bins and one database or none, whole hours the hourly cell table holds come from it (<see cref="QueryHeatmapHourly.PlanReadAsync"/>)
    /// and raw rows are read only for the edges and unbuilt hours. Cells of different hours never share a bin, so the sources' cells are concatenated, never summed.
    /// A filter of two or more databases has no set in the table and reads raw.
    /// <para>The plan, the table read, each raw range and the text lookup run on one repeatable-read transaction, so a build or late row cannot change what the plan answered.
    /// Slices of one call do not share a snapshot. The snapshot hides rows, not catalog changes: a raw chunk dropped by retention mid-step takes its unbuilt hours
    /// with it, as for a read made after the drop. A chunk the step has read keeps its lock to the end of the step. A built hour whose chunk is dropped
    /// before the step reads it answers from its cells, with text whole or empty.</para>
    /// <para>Each source answers its newest <paramref name="limit"/> cells, which holds the newest <paramref name="limit"/> of their union, and the cap applies to the
    /// union before any whole text is read. <paramref name="replyCut"/> set (#11967) reads whole text only for the cells the reply's cut keeps.
    /// <paramref name="useBuiltHours"/> false reads raw alone. <paramref name="fullStepsOnly"/> true is a slice the caller re-reads wider when it answers fewer than
    /// <paramref name="limit"/> cells: it returns its cell count, no rows and no lookup.</para>
    /// </summary>
    private static async Task<StepRead> ReadRawStepAsync(
        NpgsqlDataSource postgres, int serverId, HeatmapMetric metric, DateTime readFromUtc, DateTime endUtc,
        DatabaseFilter databases, int bucketMinutes, int limit, int previewLength, bool useBuiltHours, bool fullStepsOnly, HeatmapReadHooks? hooks, HeatmapReplyCut? replyCut, CancellationToken cancellationToken,
        bool deferWholeTexts = false)
    {
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);

        QueryHeatmapHourly.ReadPlan? built = null;
        if (useBuiltHours && bucketMinutes == ViewerBucketMinutes && databases.Names.Count <= 1 && QueryHeatmapHourly.MidOf(readFromUtc, endUtc) is not null)
        {
            built = await QueryHeatmapHourly.PlanReadAsync(connection, transaction, serverId, readFromUtc, endUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);
        }

        if (hooks?.AfterPlan is { } afterPlan)
        {
            await afterPlan();
        }

        var cells = new List<RawCell>();
        var rawReads = 0;
        var rawSql = BuildQueryHeatmapSql(metric);
        foreach (var (after, through) in built?.RawRanges ?? new[] { (readFromUtc, endUtc) })
        {
            rawReads++;
            await using var command = new NpgsqlCommand(rawSql, connection, transaction) { CommandTimeout = McpCommandDeadlines.ReadSeconds };
            DarlingMcpReadParameters.AddWindow(command, serverId, after, through);
            command.Parameters.Add(databases.Parameter());
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = bucketMinutes });
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = limit });

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                cells.Add(new RawCell(
                    reader.GetDateTime(0),
                    reader.IsDBNull(1) ? 0 : Convert.ToInt32(reader.GetValue(1)),
                    reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2)),
                    reader.IsDBNull(3) ? null : reader.GetString(3),
                    reader.IsDBNull(4) ? null : reader.GetString(4)));
            }
        }

        var builtHours = 0;
        if (built is not null)
        {
            var database = databases.Names.Count == 1 ? databases.Names[0] : null;
            foreach (var cell in await QueryHeatmapHourly.ReadCellsAsync(connection, transaction, serverId, (int)metric, database, built, limit, McpCommandDeadlines.ReadSeconds, cancellationToken))
            {
                cells.Add(new RawCell(cell.TimeBin, cell.BucketIndex, cell.Count, cell.TopQueryHash, cell.TopQueryText));
            }

            builtHours = (int)(built.MidEnd - built.MidStart).TotalHours - built.Excluded.Count;
        }

        var kept = cells.OrderByDescending(c => c.TimeBin).ThenBy(c => c.BucketIndex).Take(limit).ToList();
        if (fullStepsOnly && kept.Count < limit)
        {
            await transaction.CommitAsync(cancellationToken);
            return new StepRead(new List<HeatmapCellRow>(), kept.Count, builtHours, rawReads, 0);
        }

        var (rows, lookups) = await CompleteTextsAsync(connection, transaction, serverId, metric, databases, bucketMinutes, readFromUtc, endUtc, previewLength, kept, hooks, replyCut, cancellationToken, deferWholeTexts);
        await transaction.CommitAsync(cancellationToken);
        return new StepRead(rows, rows.Count, builtHours, rawReads, lookups);
    }

    /// <summary>
    /// #10243: the cells with the whole text the statement filter judges (#5320). A preview shorter than <see cref="QueryHeatmapHourly.PreviewWidth"/>
    /// is the whole text. A full-width preview may be a cut and <see cref="BuildWholeTextSql"/> completes it in one lookup over the read's own window
    /// (<paramref name="readFromUtc"/>, <paramref name="endUtc"/>]. A cell no row answers has empty text, never its cut preview, which would be judged as whole.
    /// Returns the rows and the lookup statements run.
    /// <para>#11967: with <paramref name="replyCut"/> set and a preview length under the preview width, the reply prints at most <paramref name="previewLength"/>
    /// characters, so a cell's reply size does not wait for its whole text. Each cell needing a lookup first stands in with its preview, the cut runs on that,
    /// and only kept cells are looked up. The cut runs again on the result, because a whole text can print longer or shorter than its preview (a named statement
    /// prints as a placeholder, an unanswered cell prints empty) and push a bin out or bring one in. Cells newly kept are looked up in a further statement
    /// until every kept cell is complete. A named whole text is never printed as its preview. A named whole text in the first bin the cut drops is judged by its
    /// preview there, so this read can keep one bin fewer than a read of every text.</para>
    /// </summary>
    private static async Task<(List<HeatmapCellRow> Rows, int Lookups)> CompleteTextsAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, HeatmapMetric metric, DatabaseFilter databases, int bucketMinutes,
        DateTime readFromUtc, DateTime endUtc, int previewLength, List<RawCell> kept, HeatmapReadHooks? hooks, HeatmapReplyCut? replyCut, CancellationToken cancellationToken,
        bool deferWholeTexts = false)
    {
        var rows = new HeatmapCellRow[kept.Count];
        var needs = new bool[kept.Count];
        for (var i = 0; i < kept.Count; i++)
        {
            var c = kept[i];
            needs[i] = c.Preview is { Length: >= QueryHeatmapHourly.PreviewWidth };
            if (deferWholeTexts && needs[i])
            {
                /* #12018: the web page's first read runs no whole-text lookup. A cell whose preview may be a cut is sent with an empty text, never its preview, so a cell
                   whose WHOLE text the statement filter names (#5320) cannot show its first 120 characters. The page asks for these texts when a reader hovers a cell. */
                rows[i] = new HeatmapCellRow(c.TimeBin, c.BucketIndex, c.QueryCount, c.Hash ?? "", "", false, TopQueryTextPending: true);
                continue;
            }

            rows[i] = needs[i] && replyCut is not null && previewLength < QueryHeatmapHourly.PreviewWidth
                ? StandIn(c, previewLength)
                : CellRow(c.TimeBin, c.BucketIndex, c.QueryCount, c.Hash ?? "", c.Preview ?? "", previewLength);
        }

        if (deferWholeTexts)
        {
            return (rows.ToList(), 0);
        }

        var pending = Enumerable.Range(0, kept.Count).Where(i => needs[i] && replyCut is not null && previewLength < QueryHeatmapHourly.PreviewWidth).ToHashSet();
        var lookups = 0;
        var first = true;
        while (true)
        {
            List<int> todo;
            if (replyCut is not null && previewLength < QueryHeatmapHourly.PreviewWidth)
            {
                if (pending.Count == 0)
                {
                    break;
                }

                var keptKeys = replyCut(rows).Select(r => (r.TimeBucket, r.BucketIndex)).ToHashSet();
                todo = pending.Where(i => keptKeys.Contains((kept[i].TimeBin, kept[i].BucketIndex))).OrderBy(i => i).ToList();
            }
            else
            {
                todo = first ? Enumerable.Range(0, kept.Count).Where(i => needs[i]).ToList() : new List<int>();
            }

            first = false;
            if (todo.Count == 0)
            {
                break;
            }

            if (hooks?.BeforeLookupCells is { } beforeLookupCells)
            {
                await beforeLookupCells(todo.Count);
            }

            if (hooks?.BeforeLookup is { } beforeLookup)
            {
                await beforeLookup();
            }

            var texts = await LookupWholeTextsAsync(connection, transaction, serverId, metric, databases, bucketMinutes, readFromUtc, endUtc, kept, todo, cancellationToken);
            lookups++;
            for (var j = 0; j < todo.Count; j++)
            {
                var i = todo[j];
                rows[i] = CellRow(kept[i].TimeBin, kept[i].BucketIndex, kept[i].QueryCount, kept[i].Hash ?? "", texts[j], previewLength);
                pending.Remove(i);
            }
        }

        return (rows.ToList(), lookups);
    }

    /// <summary>
    /// #11967: what a cell whose preview may be a cut stands in with until its whole text is read: its preview judged as it is, cut to <paramref name="previewLength"/>.
    /// </summary>
    private static HeatmapCellRow StandIn(RawCell c, int previewLength)
        => CellRow(c.TimeBin, c.BucketIndex, c.QueryCount, c.Hash ?? "", c.Preview ?? "", previewLength);

    /// <summary>One <see cref="BuildWholeTextSql"/> statement for the cells of <paramref name="kept"/> at <paramref name="indexes"/>: their whole texts in the same order, empty when no row answers.</summary>
    private static async Task<string[]> LookupWholeTextsAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, HeatmapMetric metric, DatabaseFilter databases, int bucketMinutes,
        DateTime readFromUtc, DateTime endUtc, List<RawCell> kept, List<int> indexes, CancellationToken cancellationToken)
    {
        var texts = new string[indexes.Count];
        Array.Fill(texts, "");
        var wholeTextSql = BuildWholeTextSql(metric);
        await using var command = new NpgsqlCommand(wholeTextSql, connection, transaction) { CommandTimeout = McpCommandDeadlines.ReadSeconds };
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = bucketMinutes });
        command.Parameters.Add(databases.Parameter());
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = indexes.Select(i => DateTime.SpecifyKind(kept[i].TimeBin, DateTimeKind.Unspecified)).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = indexes.Select(i => kept[i].BucketIndex).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = indexes.Select(i => kept[i].Hash).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = indexes.Select(i => kept[i].Preview).ToArray() });
        DarlingMcpReadParameters.AddTimestamp(command, readFromUtc);
        DarlingMcpReadParameters.AddTimestamp(command, endUtc);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            texts[(int)reader.GetInt64(0) - 1] = reader.IsDBNull(1) ? "" : reader.GetString(1);
        }

        return texts;
    }

    /// <summary>Runs <see cref="BuildQueryHeatmapSql"/> over the raw rows alone. Rows come back newest bin first. Judges
    /// each cell's whole query text (#5320), then cuts it to <paramref name="previewLength"/> before it reaches
    /// <see cref="HeatmapCellRow.TopQueryText"/>; the truncation signal (#4198) is the judged text running past it.</summary>
    public static async Task<List<HeatmapCellRow>> GetQueryHeatmapAsync(
        NpgsqlDataSource postgres, int serverId, HeatmapMetric metric, DateTime startUtc, DateTime endUtc,
        DatabaseFilter databases, int bucketMinutes, int limit, int previewLength, CancellationToken cancellationToken = default)
        => (await ReadRawStepAsync(postgres, serverId, metric, startUtc, endUtc, databases, bucketMinutes, limit, previewLength, useBuiltHours: false, fullStepsOnly: false, hooks: null, replyCut: null, cancellationToken)).Rows;

    /// <summary>Runs <see cref="HeatmapCoverageSql"/>.</summary>
    public static async Task<(bool HasAny, bool HasInWindow)> GetCoverageAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(HeatmapCoverageSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
            return (false, false);
        return (reader.GetBoolean(0), reader.GetBoolean(1));
    }
}
