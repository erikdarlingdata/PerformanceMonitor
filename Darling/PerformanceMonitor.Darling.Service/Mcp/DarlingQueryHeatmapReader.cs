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
/// The service-side read behind get_query_heatmap (#2484) — the viewer's
/// <c>ViewerDataService.BuildQueryHeatmapSql</c>, which is itself the Postgres port of Lite's DuckDB
/// heatmap. Copied VERBATIM apart from the things a desktop chart does not need and an MCP read does:
/// the bin width is a bound parameter instead of the literal <c>INTERVAL '5 minutes'</c> (defaulting to
/// that same 5), the tail carries <c>ORDER BY time_bin DESC</c> + <c>LIMIT</c> so a capped call keeps
/// the most RECENT bins rather than the oldest ones, and the preview width is
/// a caller-side cut rather than a literal 120 (#4198: at 500 cells the FIXED per-cell fields alone —
/// before one byte of query text — already ran well past the shared response budget, so the cell cap had to
/// fall regardless of the text width chosen). A cell's distinct count and most-executed row come from the
/// viewer's two aggregates, with no window function (#9993, #10243): <c>per_hash</c> keeps each hash's
/// most-executed row of a cell as a byte array and <c>cells</c> counts those and keeps the largest. A tie
/// on the execution count is decided by the hash and then by the text, so a cell has one answer whatever
/// the plan. The viewer, which draws the whole window with no cap, and this read, which keeps the newest
/// cells, answer the same cells, which <c>ViewerQueryHeatmapOracleLiveTests</c> holds them to over one
/// seed. Every other clause — the magnitude CASE, the <c>delta_execution_count &gt; 0</c> and
/// <c>metric IS NOT NULL</c> filters — is the viewer's.
///
/// <para><b>The bucketing is the viewer's, deliberately.</b> The whole point of the web/MCP surface is that
/// it answers the same question the desktop does, so a browser and a desktop pointed at the same server over
/// the same window must not draw different pictures. The viewer's bucketing turns out to be a CONSTANT
/// (5 minutes) rather than something derived from the window length, so there is nothing to reproduce — just
/// a default to honor. It is exposed as <c>bucket_minutes</c> because an agent asking about a 7-day window
/// wants coarser columns, not 2,016 of them, and because widening the bin is the one lever that covers more
/// window inside the row cap.</para>
///
/// <para><b>The origin is load-bearing once the width is a parameter.</b> Postgres <c>date_bin</c> takes an
/// explicit origin and this read passes the Unix epoch, matching the viewer. DuckDB's <c>time_bucket</c>
/// defaults to a DIFFERENT origin (2000-01-03), which is invisible at 5 minutes — the two origins are
/// 15,780,960 minutes apart, and 5 divides that exactly — and visible at 7, where the two SKUs bin the same
/// row one minute apart. Lite's twin therefore passes the epoch explicitly too. Verified across
/// {1, 5, 7, 13, 60, 90, 360, 1440}-minute strides on PostgreSQL 17 and DuckDB 1.5.5: identical bins.</para>
///
/// <para>A STORED read — no live monitored-server hit. <c>query_stats</c> is a PERIODIC table, not an edge
/// table: the collector writes rows every cycle for whatever is in the plan cache, so "no rows" here means
/// nobody looked, and an existence probe on the data is the right denominator (see
/// <see cref="HeatmapCoverageSql"/>).</para>
///
/// <para>#4233: the text is resolved for the top row of each KEPT cell only, not every row in the window.
/// <c>base</c> reads <c>query_stats</c> directly rather than <c>v_query_stats</c> (#1767's
/// payload-resolving view), so no row pays for the <c>query_text_dim</c> join: the raw inline
/// <c>query_text</c> (pre-#1767 rows only), cut to the 120-character preview, and the digest ride the
/// aggregate in its place, and the dimension row is read after the cap, for the cells kept. The statement
/// answers the viewer's five columns, and a preview that is the whole 120 characters is completed to the
/// whole statement by <see cref="BuildWholeTextSql"/> (#10243).</para>
///
/// <para>The SQL is built by a public method so the tests can pin the dialect and the shape without a live
/// Postgres.</para>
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

    /// <summary>One heatmap cell: the query count in a (time bin x magnitude bucket) plus the most-executed
    /// query in it, which is what the desktop shows on hover. <see cref="TopQueryTextTruncated"/> is true
    /// when <see cref="TopQueryText"/> is a preview shorter than the stored statement (#4198) — the caller's
    /// only way to tell "this is the whole thing" from "this is cut off" without re-asking with full text.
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
    /// The per-execution metric expression, byte-identical with the viewer's <c>HeatmapMetricExpr</c> and
    /// Lite's <c>GetMetricColumn</c> — the <c>/ 1000.0</c> microsecond-to-millisecond scaling, the
    /// <c>NULLIF(delta_execution_count, 0)</c> per-execution average, the <c>CAST(... AS DOUBLE PRECISION)</c>.
    /// Internal constants only (no caller text reaches this), so string-composing it into the SQL is
    /// injection-safe; the caller's <c>metric</c> string is mapped through <see cref="TryParseMetric"/> first
    /// and never appears in the query.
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
    /// filter (text[] or NULL), $5 bin width in minutes, $6 cell cap. It answers the viewer's five columns: the top row's text is the
    /// 120-character preview (<see cref="QueryHeatmapHourly.PreviewWidth"/>), read from the text dimension for the kept cells only. A cell
    /// whose preview is the full 120 characters has its whole text completed by <see cref="BuildWholeTextSql"/> before the statement filter judges it
    /// (#5320), so no cut can end inside a value whose naming text lies past it. The truncation signal (#4198) is the judged text running past the
    /// caller's preview length.
    /// <para>#10243: <c>per_hash</c> groups the rows by cell and <c>query_hash</c> (a NULL hash is one group, #7881) and keeps each group's
    /// most-executed row, the count's bytes leading the array, then the hash, the text preview and the digest, so a tie on the count is decided
    /// by the hash and then the text. <c>cells</c> counts the hashes of a cell, its distinct queries, and keeps the largest array. The cap and
    /// the order apply to the cells, so the dimension row is read for the kept ones. The hash groups under the <c>C</c> collation, so a sort of it
    /// compares bytes whatever locale the database has.</para>
    /// <para>Ordered newest bin first ONLY so the cap keeps the recent end of the window; the tool re-sorts
    /// chronologically before returning. The viewer needs no cap and orders ascending.</para>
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
    /// #10243: the whole statement text of cells whose 120-character preview may be a cut, for the cells a capped read keeps. $1 server_id, $2 bin width
    /// in minutes, $3 database filter (text[] or NULL), $4 the cells' bins (timestamp[]), $5 their magnitude buckets (integer[]), $6 their hashes (text[],
    /// NULL for a NULL hash), $7 their previews (text[]), $8 the read's window start (exclusive) and $9 its end (inclusive). One row for each cell, in order:
    /// its ordinal (from 1) and its whole text, NULL when no row answers.
    /// <para>The text is the text of the cell's own top row. The row is one of the cell's rows: the same server, hash (a NULL hash matches only NULL
    /// hashes, so each arm names the index it reads), bin, window, magnitude bucket and database filter as the cell's statement, whose first 120 characters of
    /// <c>COALESCE(query_text, dimension text)</c> are the cell's preview. Of those the row the cell's array holds answers. The array is
    /// <c>MAX(ARRAY[count bytes, hash, inline preview, digest])</c> and compares its elements in that order, a NULL element above any other, so the lookup orders by the
    /// count, then the rows with no inline text first (their text is in the dimension, and a NULL preview is the larger element), then the larger digest with a NULL
    /// digest first (an inline row has none), then the larger whole text under the <c>C</c> collation. The array has no element for that last key. It separates inline
    /// rows of one hash that tie on the count and share their first 120 characters but differ after them, so one text answers whatever plan the statement takes.
    /// The text column carries that collation, so the order over the two arms (one answers, by whether the hash is NULL) compares bytes as each arm's does.
    /// The window is the read's own, <c>(readFromUtc, endUtc]</c>: the cell statement counts only the rows inside it, so a bin the window cuts (the window's start
    /// and end are not on the bin grid) has a lookup that reads the same rows. A built hour and every raw range a plan leaves start and stop on a bin edge, so the
    /// window cuts a bin only at its own two ends and is every cell's own window.
    /// A probe is one range of <c>idx_query_stats_server_hash_time</c> over the cell's own bin, so it reads the
    /// few rows one hash has in five minutes, not the hash's whole history.</para>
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
    /// Whether this server has query stats AT ALL, and whether it has any inside the window.
    /// <para>One round trip for the two facts that decide what an empty grid means, run only on the empty
    /// path. This probes the DATA rather than SUCCESS rows in <c>collection_log</c>, and that is a judgement
    /// about which kind of table this is: <c>query_stats</c> is PERIODIC, not an edge table. The collector
    /// writes a row every cycle for whatever sits in the plan cache, so a server with zero rows in its whole
    /// history is a server nobody collected — unlike blocking or deadlocks, where zero rows is the healthy
    /// answer and a data probe would send someone to fix collection that works.</para>
    /// <para>Probes <c>query_stats</c> directly (#4233 moved the read itself off <c>v_query_stats</c>
    /// onto the fact table; the view's payload-dimension joins are LEFT JOINs, so they never drop a
    /// fact row, and existence here is identical either way - this keeps the probe's FROM matching the
    /// read's literally rather than by that argument). $1 server_id, $2 window start, $3 window end.</para>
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
    /// <see cref="FromUtc"/> the first whole hour of the window the rollup serves, <see cref="ToUtc"/> the bucket bound (exclusive): the
    /// earlier of the window's last whole hour and the rollup's own materialization ceiling. Hours before
    /// <see cref="FromUtc"/> and from <see cref="ToUtc"/> on are read raw.
    /// </summary>
    internal sealed record HeatmapRollupPlan(string HourlyRelation, DateTime FromUtc, DateTime ToUtc);

    /// <summary>What one heat map read answered: the cells, and the source that served them (<see cref="SourceRaw"/> or
    /// <see cref="SourceHourlyRollup"/>) with the span the rollup served. <c>Statements</c> counts the reads the answer took: one for each slice
    /// of the newest bins, widened by the density the last one found (<see cref="FirstSliceBins"/>, <see cref="NextSliceBins"/>), and the whole window when no slice answered enough cells.
    /// <c>BuiltHours</c> is the whole hours of the answering read that came from the hourly cell table (#9993) and not from the raw rows. <c>RawReads</c> and
    /// <c>Lookups</c> count, over every step of the call, the raw range statements and the whole-text lookup statements the reader ran.</summary>
    internal sealed record HeatmapRead(
        List<HeatmapCellRow> Rows, string Source, HeatmapRollupPlan? Rollup, DateTime ReadFromUtc = default, int Statements = 1, int BuiltHours = 0, int RawReads = 0, int Lookups = 0);

    private static readonly DateTime Epoch = new(1970, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);

    /// <summary>
    /// #10243: the bins of the first slice read, <paramref name="limit"/> cells over the most a bin holds (<see cref="BucketCount"/> magnitude
    /// buckets): the fewest bins that can answer <paramref name="limit"/> cells. A slice that answers fewer widens by <see cref="NextSliceBins"/>.
    /// </summary>
    internal static int FirstSliceBins(int limit) => Math.Max(1, (int)(((long)Math.Max(limit, 1) + BucketCount - 1) / BucketCount));

    /// <summary>
    /// #10243: the bins of the slice that follows one of <paramref name="bins"/> bins that answered <paramref name="cells"/> cells, fewer than the
    /// <paramref name="limit"/> cap. The cells a bin the slice gave, taken as the density of the older bins, say how many bins hold the cap. Where twice the
    /// bins hold it, the next slice is twice the bins: a margin there would read bins the cap does not need. Where twice the bins do not hold it, the next
    /// slice reads half as many bins again as the cap needs (older bins can be sparser than the newest), so a read whose first slice cannot fill the cap
    /// (a rare database filter, a quiet or unbuilt stretch) reaches it in one wider slice where doubling would pay a slice for every doubling.
    /// A slice that found no cell is sized as if it had found one, which reaches the window's start for any window shorter than the cap's worth of
    /// slices. The cap keeps the newest cells whatever the slice sizes, so the reply does not depend on this rule, only the statements and the rows read do.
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
    /// #10243: whether the read goes by slices at all. A slice that answers too few cells is read again over at least twice the bins, so a read that
    /// widens once has read at least three times <see cref="FirstSliceBins"/> bins. A window that holds no more bins than that, the one
    /// <see cref="NewestBinsFloor"/> answers null for, is read whole at once, which costs no more than the slices would.
    /// </summary>
    internal static bool SliceBeforeTheWhole(DateTime startUtc, DateTime endUtc, int bucketMinutes, int limit)
        => NewestBinsFloor(startUtc, endUtc, bucketMinutes, (int)Math.Min(3L * FirstSliceBins(limit), int.MaxValue)) is not null;

    /// <summary>
    /// #10243: whether a slice of <paramref name="bins"/> bins spans half the bins the window touches or more. Slices nest, each one reading the bins of the
    /// last again, so a read that cannot fill the cap pays every slice and then the whole window. Once the next slice is half the window, the slices left
    /// before the window's start cost about as much as the whole read does, so the read goes to the whole window instead of paying them.
    /// </summary>
    internal static bool SliceSpansHalfTheWindow(DateTime startUtc, DateTime endUtc, int bucketMinutes, int bins)
    {
        var width = TimeSpan.FromMinutes(Math.Max(bucketMinutes, 1)).Ticks;
        var windowBins = (endUtc - Epoch).Ticks / width - (startUtc - Epoch).Ticks / width + 1;
        return 2L * bins >= windowBins;
    }

    /// <summary>
    /// #9965: the start of the newest <paramref name="bins"/> bins, on the same <c>date_bin</c> origin the read bins on, or null when the window
    /// starts inside them (then the read is the whole window). The cap keeps the newest cells and every cell is built from the rows of its own bin,
    /// so the cells of bins at or after this boundary are the same whether the read starts here or at the window start. The read's start is
    /// then <c>boundary - 1 microsecond</c>, which makes <c>collection_time &gt; start</c> mean <c>collection_time &gt;= boundary</c>.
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
    /// #8570: the plan for a read, or null (read raw, as before) unless every condition holds. A bin of 60 minutes or more, a metric the rollup
    /// carries (<see cref="RollupServes"/>), a measured materialization ceiling (an unknown ceiling means the rollup may not be used), a measured
    /// floor, and at least one whole hour between the later of the window's start and the floor and the earlier of the window's last whole hour and
    /// the ceiling. The window is cut to whole hours: a partial hour at either end is read raw, so a row is read from the rollup or from raw and never from both.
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
    /// #8570: the heat map over the hourly rollup, for bins of <see cref="RollupMinBucketMinutes"/> minutes or more. Same parameters as
    /// <see cref="BuildQueryHeatmapSql"/> ($1 to $6), plus $7 the first whole hour the rollup serves and $8 the bucket bound (exclusive).
    /// <para>Three arms feed one <c>base</c>: the raw rows before $7, the rollup's whole hours from $7 to $8, and the raw rows from $8. A rollup hour
    /// is one row per (database, query_hash, sql_handle) and counts as one sample: its metric is the hour's sum over the hour's executions, so a cell
    /// counts each query's hourly average where the raw read counts every sample. With one sample per query per hour the two reads agree cell for cell.
    /// An hour counts in the bin that holds its start: at a bin width that is not a multiple of 60 minutes a bin edge can fall inside an hour, and the hour
    /// is still counted once, in the bin it starts in.</para>
    /// <para>The rollup carries no statement text. The top query of each winning cell (and only those, after the cap) takes the text of its hash's
    /// newest raw row through <c>idx_query_stats_server_hash_time</c>, falling back to <c>query_text_dim</c>. A hash whose raw rows have all aged
    /// out reads an empty text. <paramref name="shortAnswerReadsNoText"/> is for a slice the caller reads again over a wider window when it answers fewer
    /// cells than the cap ($6): the probes run only when the winners reach the cap, so a short answer reads no text, as a raw slice that is dropped runs no
    /// whole-text lookup.</para>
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
    /// it (a bin of 60 minutes or more, a metric the rollup carries, a store whose rollup has measured coverage) and raw otherwise, and says which.
    /// <para>#9965: the cap keeps the newest cells, so the read first covers only the newest bins (<see cref="NewestBinsFloor"/>). A slice that answers
    /// <paramref name="limit"/> cells holds exactly the first <paramref name="limit"/> cells of the whole-window read. #10243: the first slice is the
    /// fewest bins that can answer <paramref name="limit"/> cells (<see cref="FirstSliceBins"/>), and a shorter slice (empty bins, a database filter, a
    /// metric that is null on some rows, a quiet server) is read again over the bins its own density says the cap needs (<see cref="NextSliceBins"/>, at
    /// least twice the bins), until a slice answers enough, or the next slice would span half the window or more (<see cref="SliceSpansHalfTheWindow"/>),
    /// or would start inside the window, or <see cref="SlicesWithoutGainBeforeTheWhole"/> slices in a row add no cell to the one before; the window is then read
    /// whole. A slice that is dropped for being short runs no whole-text lookup. A window of no more bins than three first slices is read whole at once
    /// (<see cref="SliceBeforeTheWhole"/>).</para>
    /// <para>#10243: a raw read at 5-minute bins takes the whole hours the hourly cell table holds from it, and reads raw only the edges and the hours it
    /// does not hold whole (<see cref="ReadRawStepAsync"/>). <paramref name="boundTheRead"/> false reads the whole window at once from the raw rows
    /// alone, which is the oracle the tests compare the bounded read to.</para>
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
    /// Test seams of a read, null in production. <c>AfterShortSlice</c> is called with the slices read so far after each slice that answered too few cells, before the
    /// next one is read. <c>AfterPlan</c> is called inside a raw step, before any raw statement of that step runs: after the plan of built hours was read when the step
    /// reads one, and with no plan read when the step reads raw alone (built hours not used, a filter of two or more databases, a bin other than 5 minutes, a window
    /// of fewer than <see cref="QueryHeatmapHourly.MinMid"/> whole hours). A plan that is read and answers null (the cell tables are absent, or fewer than that many
    /// built whole hours) also ends the step raw alone, with the plan's statements run before the hook.
    /// <c>BeforeLookup</c> is called inside a raw step before its whole-text lookup statement runs. <c>AfterRollupStep</c> is called after each rollup step's statement was
    /// read, with the cells it answered and how many of them came back with a text: a slice's statement probes text only when its winners reach the cap, so on a slice a
    /// text on a cell is a probe that ran and found one, and the whole read probes every cell. A hook runs inside the step, with the step's transaction open (raw step)
    /// or its reader still open (rollup step): it must not use the step's connection, and a test commits a change from a connection of its own.
    /// <c>BeforeLookupCells</c> is called with the number of cells a whole-text lookup statement is about to complete, just before <c>BeforeLookup</c> (#11967).
    /// </summary>
    internal sealed record HeatmapReadHooks(
        Func<int, Task>? AfterShortSlice = null, Func<Task>? AfterPlan = null, Func<Task>? BeforeLookup = null, Func<int, int, Task>? AfterRollupStep = null,
        Func<int, Task>? BeforeLookupCells = null);

    /// <summary>
    /// #11967: the cut a reply makes on the cells of a read, run by the reader before it completes any text. It is given the read's cells (newest bin first),
    /// each with the text a cell of a 120-character preview has before its lookup (see <see cref="CompleteTextsAsync"/>), and returns the cells the reply keeps.
    /// The reader completes the text of those cells only. It must depend on the cells' bins, buckets and counts and on their text only through the length the
    /// reply prints, and it must be the cut the caller applies to the finished read, so the finished cells it keeps are all complete.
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
    /// The cells one read answered: <c>Cells</c> is how many, and <c>Rows</c> holds them with their whole text (empty for a step that was told to skip the
    /// text of a short answer, see <c>fullStepsOnly</c> of <see cref="ReadRawStepAsync"/>). <c>BuiltHours</c> is the whole hours of it that came from the
    /// hourly cell table. <c>RawReads</c> and <c>Lookups</c> count the raw range statements and the whole-text lookup statements the step ran.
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
    /// 5-minute bins and one database or none, the whole hours the hourly cell table holds come from it (<see cref="QueryHeatmapHourly.PlanReadAsync"/>,
    /// the viewer's plan) and the raw rows are read only for the edges and the hours the table does not hold whole: a built hour is read from the table
    /// and never from raw, and cells of different hours never share a bin, so the sources' cells are concatenated, never summed. A filter of two or more
    /// databases has no set in the table and reads raw. The plan, the table read, each raw range and the text lookup run on one repeatable-read
    /// transaction, so a build or a late row between them cannot change what the plan answered: one snapshot per step. Each slice of a call is its own step with
    /// its own transaction, and a rollup slice is one bare statement with its own snapshot, so the slices of one call do not share a snapshot. The snapshot is of
    /// rows: a raw chunk that retention drops from a hypertable is a catalog change the snapshot does not hide, so an unbuilt hour in a chunk the step has not read yet
    /// is gone when the drop lands mid-step, the same as for a read made after the drop. A chunk the step has read holds its lock to the end of the step, so a drop
    /// of it waits for the step. A built hour whose chunk a drop removes before the step reads it answers from its cells, with its text whole or empty. Each source
    /// answers its newest <paramref name="limit"/> cells, which holds the newest <paramref name="limit"/> of their union, and the cap is applied to the union
    /// before any whole text is read. <paramref name="replyCut"/> set (#11967) reads the whole text of the cells the reply's own cut keeps, and no other.
    /// <paramref name="useBuiltHours"/> false reads raw alone. <paramref name="fullStepsOnly"/> true is a slice that the caller reads again over a wider
    /// window when it answers fewer than <paramref name="limit"/> cells: such a step returns its count of cells and no rows, and runs no whole-text lookup.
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
    /// characters is the whole text. A preview of that width may be a cut and is completed by <see cref="BuildWholeTextSql"/>, one lookup statement for the cells
    /// that need it, over the read's own window (<paramref name="readFromUtc"/>, <paramref name="endUtc"/>], the one the cells were counted in. A cell no row
    /// answers has an empty text, never its cut preview, which would be judged as if it were whole. Returns the rows and the lookup statements run.
    /// <para>#11967: with <paramref name="replyCut"/> set, and a preview length under the preview width, the reply prints at most the first <paramref name="previewLength"/>
    /// characters of a text, so a cell's size in the reply does not wait for its whole text. Each cell that needs a lookup first stands in with its preview, judged as it
    /// is, the text it prints when its whole text is not named. The cut runs on that, and only the cells it keeps are looked up, in one statement. The cut runs again on the
    /// result: a whole text that came back longer in the reply than its preview was can push a bin out, a shorter one (a named statement prints as its placeholder, shorter than
    /// the preview, or a cell no row answers prints empty) can bring one in, and a cell the cut now keeps whose text is not read yet is looked up in a further statement, until
    /// every cell the cut keeps is complete. A named whole text is never printed as its preview: a kept cell is always completed, and the cells the cut drops keep their
    /// stand-in, which no reply prints. A named whole text in the first bin the cut drops is judged by its preview there, so a read of every text can fit that bin when
    /// the placeholder is shorter than the preview, and this read then keeps one bin fewer.</para>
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
