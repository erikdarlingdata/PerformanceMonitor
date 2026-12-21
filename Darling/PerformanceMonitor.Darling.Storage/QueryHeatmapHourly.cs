/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The hourly store of the Query Heatmap's cells (#9993): for each closed UTC hour, the cells the heatmap statement answers over that
/// hour's raw <c>collect.query_stats</c> rows, for all five metrics, once for all databases and once for each database. A long range
/// takes whole built hours from this table and reads raw only for the edges.
/// <para>It is not an existing rollup because the heatmap puts each raw row in a magnitude bucket by its own per-execution figure, which
/// an hourly sum blurs, and a cell's query count is a distinct count of hashes, which no sum gives. A row here is a finished cell built
/// by the same rules as <c>ViewerDataService.BuildQueryHeatmapSql</c>, which the oracle test holds this build to.</para>
/// <para>An hour holds the rows with <c>collection_time</c> in <c>[bucket, bucket + 1 hour)</c> in twelve 5-minute bins from the Unix
/// epoch. <c>query_count</c> is distinct hashes (a NULL hash is one). <c>database_name</c> is NULL for the all-databases set, and a row
/// with no database is in that set only. A filter of two or more databases has no row here, because distinct counts do not add, so it
/// reads raw.</para>
/// <para>The hour is read once and fanned out to the five metrics: a hash's most-executed row per (database, cell) is the first level,
/// and both sets come from it.</para>
/// <para>The job and ledger are <see cref="QueryStatsHostHourly"/>'s: an hour is closed once it has ended and <see cref="Grace"/> has
/// passed, built in one repeatable-read transaction that records <c>raw_rows</c> (rows the hour ledger counts, those with
/// <c>sample_interval_seconds</c> other than 0) and the ledger's count, and built again when the ledger differs from that count.
/// The newest hours go first, bounded by <see cref="QueryStatsHostHourly.MaxHoursPerTick"/> and
/// <see cref="QueryStatsHostHourly.MaxTickDuration"/>. The table is pruned to the horizon raw is held to
/// (<see cref="QueryStatsHostHourly.HorizonDaysAsync"/>).</para>
/// <para>An hour is whole when <see cref="IncompleteHoursAsync"/> does not list it. The heatmap's raw window is <c>(start, end]</c>, so
/// a reader reads table hours as <c>[midStart, midEnd)</c> and its raw edges as <c>(start, midStart)</c> and <c>[midEnd, end]</c>.</para>
/// </summary>
public static class QueryHeatmapHourly
{
    /// <summary>The migration that creates the two tables.</summary>
    public const int Version = 325;

    /// <summary>The cell table.</summary>
    public const string Table = "collect.query_heatmap_hourly";

    /// <summary>The table that says which (server, hour) the cell table holds and what each build counted.</summary>
    public const string BuiltTable = "collect.query_heatmap_hourly_built";

    /// <summary>The probe's mark that the rung ran: the built table, which is never dropped.</summary>
    public const string ProbeSentinelSql = "to_regclass('" + BuiltTable + "') IS NOT NULL";

    /// <summary>An hour is closed once it has ended and this has passed.</summary>
    public static readonly TimeSpan Grace = QueryStatsHostHourly.Grace;

    /// <summary>The metrics, in the order of the heatmap's <c>HeatmapMetric</c> enum: the value stored in <c>metric</c> is the ordinal.</summary>
    public static readonly string[] MetricNames = ["Duration", "Cpu", "LogicalReads", "LogicalWrites", "ExecutionCount"];

    /// <summary>
    /// The per-execution figure each metric buckets rows by: Duration and Cpu numeric, the rest double precision. This build and
    /// the Viewer's heatmap statement (<c>ViewerDataService.HeatmapMetricExpr</c>) both read it (#9993), so a boundary value lands in
    /// the same bucket in both.
    /// </summary>
    public static readonly string[] MetricExpressions =
    [
        "(delta_elapsed_time / 1000.0) / NULLIF(delta_execution_count, 0)",
        "(delta_worker_time / 1000.0) / NULLIF(delta_execution_count, 0)",
        "CAST(delta_logical_reads AS DOUBLE PRECISION) / NULLIF(delta_execution_count, 0)",
        "CAST(delta_logical_writes AS DOUBLE PRECISION) / NULLIF(delta_execution_count, 0)",
        "CAST(delta_execution_count AS DOUBLE PRECISION)",
    ];

    /// <summary>The width, in characters, of the query text preview a cell carries.</summary>
    public const int PreviewWidth = 120;

    /// <summary>
    /// The magnitude CASE: the bucket index (0 to 6) of <paramref name="valueExpression"/>, a per-execution figure. The one definition
    /// (#9993), read by this build and by the Viewer's heatmap statement, so the two cannot bucket a value differently.
    /// </summary>
    public static string MagnitudeCase(string valueExpression) => $@"CASE
                WHEN {valueExpression} < 1 THEN 0
                WHEN {valueExpression} < 10 THEN 1
                WHEN {valueExpression} < 100 THEN 2
                WHEN {valueExpression} < 1000 THEN 3
                WHEN {valueExpression} < 10000 THEN 4
                WHEN {valueExpression} < 100000 THEN 5
                ELSE 6
            END";

    /// <summary>The server-side <c>statement_timeout</c> each hour's transaction runs under.</summary>
    public const int BuildStatementTimeoutSeconds = QueryStatsHostHourly.BuildStatementTimeoutSeconds;

    private const int CommandTimeoutSeconds = BuildStatementTimeoutSeconds + 30;

    private static readonly string StatementTimeoutSql = $"SET LOCAL statement_timeout = '{BuildStatementTimeoutSeconds}s'";

    /// <summary>The <c>work_mem</c> an hour's build runs under, local to its transaction, so the hour's grouping stays in memory as the host rollup's build does (#9799).</summary>
    private const string BuildWorkMem = "256MB";

    private static readonly string BuildWorkMemSql = $"SET LOCAL work_mem = '{BuildWorkMem}'";

    /// <summary>V325: the two tables, created empty. The service's tick fills them; no data moves in the migration.</summary>
    public const string CreateSql = @"
/* #9993: the Query Heatmap's cells, one row per (server, UTC hour, metric, database, 5-minute bin, magnitude bucket). A NULL database is the
   all-databases set. */
CREATE TABLE IF NOT EXISTS collect.query_heatmap_hourly
(
    server_id integer NOT NULL,
    bucket timestamp NOT NULL,
    metric smallint NOT NULL,
    database_name text,
    time_bin timestamp NOT NULL,
    bucket_index smallint NOT NULL,
    query_count bigint NOT NULL,
    top_query_hash text,
    top_query_text text
);

/* Leads with the read's equality columns and then the hour, so a read of one metric and one database over a range of hours is one range of the
   index. NULLS NOT DISTINCT: the all-databases set has a NULL database, and two NULLs are one set. */
CREATE UNIQUE INDEX IF NOT EXISTS ux_query_heatmap_hourly
ON collect.query_heatmap_hourly (server_id, metric, database_name, bucket, time_bin, bucket_index)
NULLS NOT DISTINCT;

/* The delete of one hour and the prune read by hour. */
CREATE INDEX IF NOT EXISTS idx_query_heatmap_hourly_hour
ON collect.query_heatmap_hourly (server_id, bucket);

/* Which (server, hour) the cell table holds. raw_rows: the rows the hour ledger counts that the build read. ledger_rows: what
   collect.query_stats_hour_ledger held for the hour in the same snapshot. The hour is whole when ledger_rows equals raw_rows (the ledger
   counted what raw held) and raw_rows equals the ledger now; the tick builds the hour again when the ledger is no longer ledger_rows. The
   retention purge sets raw_rows to -1 for the hours it deletes raw rows of (MarkPurgedSql), which no ledger count equals, so such an hour reads
   from raw and is not built again (its ledger has not moved). */
CREATE TABLE IF NOT EXISTS collect.query_heatmap_hourly_built
(
    server_id integer NOT NULL,
    bucket timestamp NOT NULL,
    built_at timestamp NOT NULL,
    raw_rows bigint NOT NULL,
    ledger_rows bigint NOT NULL,
    CONSTRAINT pk_query_heatmap_hourly_built PRIMARY KEY (server_id, bucket)
);";

    /// <summary>Clears one hour of the cell table for a set of servers. $1 server ids, $2 hour.</summary>
    public const string DeleteHourSql = @"
DELETE FROM collect.query_heatmap_hourly
WHERE server_id = ANY($1::integer[])
  AND bucket = $2::timestamp;";

    private static string MetricBranch(int metric)
    {
        var expr = MetricExpressions[metric];
        return $@"
    SELECT server_id, {metric} AS metric, database_name, time_bin, query_hash, query_text, query_text_digest, delta_execution_count,
           {MagnitudeCase(expr)} AS bucket_index
    FROM base
    WHERE {expr} IS NOT NULL";
    }

    /// <summary>
    /// Fills one hour of the cell table for a set of servers, in one read of the hour. $1 server ids, $2 hour. The rows are the heatmap
    /// statement's: <c>delta_execution_count &gt; 0</c> and the metric not NULL. <c>per_hash</c> keeps each (database, cell, hash)'s
    /// most-executed row as a byte array whose leading count bytes make the largest array the most-executed row. The database sets count
    /// and take the maximum of those rows. The all-databases set merges them by hash first.
    /// </summary>
    public static readonly string BuildHourSql = $@"
INSERT INTO collect.query_heatmap_hourly (server_id, bucket, metric, database_name, time_bin, bucket_index, query_count, top_query_hash, top_query_text)
WITH base AS MATERIALIZED
(
    SELECT
        server_id,
        database_name,
        date_bin(INTERVAL '5 minutes', collection_time, TIMESTAMP '1970-01-01 00:00:00') AS time_bin,
        query_hash,
        LEFT(query_text, {PreviewWidth}) AS query_text,
        query_text_digest,
        delta_execution_count,
        delta_elapsed_time, delta_worker_time, delta_logical_reads, delta_logical_writes
    FROM
    (
        SELECT *
        FROM collect.query_stats
        WHERE server_id = ANY($1::integer[])
          AND collection_time >= $2::timestamp
          AND collection_time < $2::timestamp + interval '1 hour'
        OFFSET 0
    ) AS r
    WHERE delta_execution_count > 0
),
binned AS
({string.Join("\n    UNION ALL", Enumerable.Range(0, MetricExpressions.Length).Select(MetricBranch))}
),
per_hash AS
(
    SELECT
        server_id, metric, database_name, time_bin, bucket_index,
        query_hash COLLATE ""C"" AS query_hash,
        MAX(ARRAY[int8send(delta_execution_count), convert_to(query_hash, 'UTF8'), convert_to(query_text, 'UTF8'), query_text_digest]) AS top_row
    FROM binned
    GROUP BY server_id, metric, database_name, time_bin, bucket_index, query_hash COLLATE ""C""
),
db_cells AS
(
    SELECT server_id, metric, database_name, time_bin, bucket_index, COUNT(*) AS query_count, MAX(top_row) AS top_row
    FROM per_hash
    WHERE database_name IS NOT NULL
    GROUP BY server_id, metric, database_name, time_bin, bucket_index
),
merged AS
(
    SELECT server_id, metric, time_bin, bucket_index, query_hash, MAX(top_row) AS top_row
    FROM per_hash
    GROUP BY server_id, metric, time_bin, bucket_index, query_hash
),
all_cells AS
(
    SELECT server_id, metric, CAST(NULL AS text) AS database_name, time_bin, bucket_index, COUNT(*) AS query_count, MAX(top_row) AS top_row
    FROM merged
    GROUP BY server_id, metric, time_bin, bucket_index
),
cells AS
(
    SELECT * FROM db_cells
    UNION ALL
    SELECT * FROM all_cells
)
SELECT
    server_id, $2::timestamp, metric, database_name, time_bin, bucket_index, query_count,
    convert_from(top_row[2], 'UTF8'),
    LEFT(COALESCE(convert_from(top_row[3], 'UTF8'), (SELECT d.query_text FROM collect.query_text_dim AS d WHERE d.digest = cells.top_row[4])), {PreviewWidth})
FROM cells;";

    /// <summary>
    /// Records the build of one hour for a set of servers, in the build's own snapshot. <c>raw_rows</c> is the rows the hour ledger counts
    /// that the hour holds in raw, zero for a server with none. $1 server ids, $2 hour, $3 built_at.
    /// </summary>
    public const string RecordBuiltSql = @"
INSERT INTO collect.query_heatmap_hourly_built AS b (server_id, bucket, built_at, raw_rows, ledger_rows)
SELECT
    s.server_id, $2::timestamp, $3::timestamp,
    (SELECT COUNT(*) FROM collect.query_stats AS q
      WHERE q.server_id = s.server_id AND q.collection_time >= $2::timestamp AND q.collection_time < $2::timestamp + interval '1 hour'
        AND q.sample_interval_seconds IS DISTINCT FROM 0),
    COALESCE((SELECT SUM(l.n) FROM collect.query_stats_hour_ledger AS l WHERE l.server_id = s.server_id AND l.bucket = $2::timestamp), 0)
FROM unnest($1::integer[]) AS s(server_id)
ON CONFLICT (server_id, bucket) DO UPDATE
SET built_at = EXCLUDED.built_at,
    raw_rows = EXCLUDED.raw_rows,
    ledger_rows = EXCLUDED.ledger_rows;";

    /// <summary>
    /// The hours due now, newest first, each with the servers due in it. $1 now, $2 the horizon in days, $3 <see cref="Grace"/>, $4
    /// <see cref="QueryStatsHostHourly.SettleAfter"/>, $5 the cap on hours. The span and due rule are
    /// <see cref="QueryStatsHostHourly.PlanSql"/>'s, over this table's built rows.
    /// </summary>
    public const string PlanSql = @"
WITH span AS
(
    SELECT
        GREATEST(date_trunc('hour', $1::timestamp - make_interval(days => $2)) + interval '1 hour',
                 (SELECT t.counted_since FROM collect.query_stats_hour_ledger_state AS t WHERE t.id = 1)) AS first_hour,
        date_trunc('hour', $1::timestamp - $3::interval - interval '1 hour') AS last_hour
)
SELECT d.bucket, array_agg(s.server_id ORDER BY s.server_id)
FROM collect.servers AS s
CROSS JOIN span
CROSS JOIN LATERAL generate_series(span.first_hour, span.last_hour, interval '1 hour') AS d(bucket)
LEFT JOIN collect.query_heatmap_hourly_built AS b
  ON b.server_id = s.server_id AND b.bucket = d.bucket
WHERE s.is_enabled
  AND (b.server_id IS NULL
       OR (b.built_at < d.bucket + interval '1 hour' + $4::interval AND b.raw_rows <> b.ledger_rows)
       OR b.ledger_rows <> COALESCE((SELECT SUM(l.n) FROM collect.query_stats_hour_ledger AS l WHERE l.server_id = s.server_id AND l.bucket = d.bucket), 0))
GROUP BY d.bucket
ORDER BY d.bucket DESC
LIMIT $5;";

    /// <summary>
    /// The next slice of hours to prune, or no row when no built hour is older than the cutoff. $1 the cutoff, $2 the hours per slice.
    /// <c>servers</c> is every server the built table holds an hour for: the cell table's index leads with <c>server_id</c>, so a delete
    /// that names them reads an index range and does not scan the table. The build writes an hour's cells and built row in one
    /// transaction, so the oldest built hour is the cell table's.
    /// </summary>
    public const string NextPruneSliceSql = @"
SELECT o.lo,
       LEAST($1::timestamp, o.lo + make_interval(hours => $2)) AS hi,
       (SELECT array_agg(DISTINCT b.server_id) FROM collect.query_heatmap_hourly_built AS b) AS servers
FROM (SELECT min(b.bucket) AS lo FROM collect.query_heatmap_hourly_built AS b) AS o
WHERE o.lo < $1::timestamp;";

    /// <summary>Removes one slice of the cell table's hours. $1 server ids, $2 first hour, $3 the hour the slice stops before.</summary>
    public const string PruneSql = @"
DELETE FROM collect.query_heatmap_hourly
WHERE server_id = ANY($1::integer[])
  AND bucket >= $2::timestamp
  AND bucket < $3::timestamp;";

    /// <summary>Removes the built rows of the same slice. $1 first hour, $2 the hour the slice stops before.</summary>
    public const string PruneBuiltSql = @"
DELETE FROM collect.query_heatmap_hourly_built
WHERE bucket >= $1::timestamp
  AND bucket < $2::timestamp;";

    /// <summary>The hours one prune transaction removes from both tables. A field hour holds tens of thousands of cell rows, so a few hours is a small delete well inside <see cref="BuildStatementTimeoutSeconds"/>, and a backlog drains over ticks (#9993).</summary>
    public const int PruneSliceHours = 3;

    /// <summary>One slice of hours to prune: <c>[From, To)</c> for the servers the built table holds.</summary>
    public readonly record struct PruneSlice(DateTime From, DateTime To, int[] ServerIds);

    /// <summary>
    /// The first hour the horizon keeps: the hours before it are pruned. The first whole hour inside <paramref name="horizonDays"/> of
    /// <paramref name="nowUtc"/>.
    /// </summary>
    public static DateTime HorizonCutoff(DateTime nowUtc, int horizonDays)
    {
        var edge = nowUtc.AddDays(-horizonDays);
        return new DateTime(edge.Year, edge.Month, edge.Day, edge.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(1);
    }

    /// <summary>
    /// The whole hours of <c>[$2, $3)</c> (whole hours) that the table does not hold for server $1: before the ledger's
    /// <c>counted_since</c>, with no build, built from a different number of raw rows than the ledger holds now (a late row), or built
    /// when <c>ledger_rows</c> and <c>raw_rows</c> already differed (rows the ledger counts that raw does not hold, as after a raw purge).
    /// </summary>
    public const string IncompleteHoursSql = @"
SELECT h.bucket, b.server_id IS NOT NULL AS built
FROM generate_series($2::timestamp, $3::timestamp - interval '1 hour', interval '1 hour') AS h(bucket)
LEFT JOIN collect.query_heatmap_hourly_built AS b
  ON b.server_id = $1 AND b.bucket = h.bucket
WHERE NOT (
    h.bucket >= COALESCE((SELECT t.counted_since FROM collect.query_stats_hour_ledger_state AS t WHERE t.id = 1), 'infinity'::timestamp)
    AND b.server_id IS NOT NULL
    AND b.ledger_rows = b.raw_rows
    AND b.raw_rows = COALESCE((SELECT SUM(l.n) FROM collect.query_stats_hour_ledger AS l WHERE l.server_id = $1 AND l.bucket = h.bucket), 0))
ORDER BY h.bucket;";

    private static DateTime Unspecified(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    /// <summary>
    /// The whole hours of <c>[from, to)</c> (on the hour, naive UTC) that the table does not hold whole for <paramref name="serverId"/>,
    /// oldest first. Run it on the read's own connection and transaction, on a store at <see cref="Version"/> or above. Unlisted hours
    /// come from the table and listed hours from raw.
    /// </summary>
    public static async Task<IReadOnlyList<DateTime>> IncompleteHoursAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, int serverId, DateTime from, DateTime to, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var hours = new List<DateTime>();
        await using var command = new NpgsqlCommand(IncompleteHoursSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(from) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(to) });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            hours.Add(reader.GetDateTime(0));
        }

        return hours;
    }

    /// <summary>True when the store has the cell table, its build ledger and the hour ledger the coverage check reads (a store below V325 has no cell table).</summary>
    public const string TablesExistSql =
        "SELECT to_regclass('collect.query_heatmap_hourly') IS NOT NULL AND to_regclass('collect.query_heatmap_hourly_built') IS NOT NULL " +
        "AND to_regclass('collect.query_stats_hour_ledger') IS NOT NULL AND to_regclass('collect.query_stats_hour_ledger_state') IS NOT NULL";

    /// <summary>The fewest whole hours worth reading from the table. A shorter mid saves little.</summary>
    public static readonly TimeSpan MinMid = TimeSpan.FromHours(2);

    /// <summary>One microsecond, the resolution of a PostgreSQL timestamp.</summary>
    private const long MicrosecondTicks = 10;

    /// <summary>One cell as a reader gets it: the heatmap statement's five columns.</summary>
    public sealed record Cell(DateTime TimeBin, int BucketIndex, long Count, string? TopQueryHash, string? TopQueryText);

    /// <summary>
    /// How a read of <c>(start, end]</c> splits between the table and raw: the whole hours <c>[MidStart, MidEnd)</c> minus
    /// <see cref="Excluded"/> come from the table, and each of <see cref="RawRanges"/> is read raw as <c>collection_time &gt; After AND
    /// collection_time &lt;= Through</c> (a whole hour's edges are one microsecond below the hour).
    /// </summary>
    public sealed record ReadPlan(DateTime MidStart, DateTime MidEnd, IReadOnlyList<DateTime> Excluded, IReadOnlyList<(DateTime After, DateTime Through)> RawRanges);

    /// <summary>
    /// The whole hours <c>[MidStart, MidEnd)</c> of <c>(startUtc, endUtc]</c>, or null when fewer than <see cref="MinMid"/> fit. An hour
    /// <c>[h, h + 1h)</c> is whole only when <c>h &gt; start</c> and <c>h + 1h &lt;= end</c>.
    /// </summary>
    public static (DateTime MidStart, DateTime MidEnd)? MidOf(DateTime startUtc, DateTime endUtc)
    {
        var midStart = new DateTime(startUtc.Year, startUtc.Month, startUtc.Day, startUtc.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(1);
        var midEnd = new DateTime(endUtc.Year, endUtc.Month, endUtc.Day, endUtc.Hour, 0, 0, DateTimeKind.Unspecified);
        return midEnd - midStart < MinMid ? null : (midStart, midEnd);
    }

    /// <summary>
    /// Plans a read of <c>(startUtc, endUtc]</c>, or null when the whole window reads raw: fewer than <see cref="MinMid"/> whole hours, a
    /// store below V325, or fewer whole hours than that in the table. Hours <see cref="IncompleteHoursAsync"/> lists move to raw, so the
    /// answer is the raw answer cell for cell. Run the table read and the raw statements on the same repeatable-read transaction, so a
    /// build or late row between them cannot change what the plan answered.
    /// </summary>
    public static async Task<ReadPlan?> PlanReadAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, DateTime startUtc, DateTime endUtc, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        if (MidOf(startUtc, endUtc) is not var (midStart, midEnd))
        {
            return null;
        }

        await using (var probe = new NpgsqlCommand(TablesExistSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds })
        {
            if (!(bool)(await probe.ExecuteScalarAsync(cancellationToken))!)
            {
                return null;
            }
        }

        var excluded = await IncompleteHoursAsync(connection, transaction, serverId, midStart, midEnd, commandTimeoutSeconds, cancellationToken);
        if ((midEnd - midStart) - TimeSpan.FromHours(excluded.Count) < MinMid)
        {
            return null;
        }

        /* The raw ranges, in order: the start edge, each run of excluded hours, the end edge. A range's After is one microsecond below its first
           instant and its Through one microsecond below its end, so (After, Through] is [first, end). Ranges that touch are one range. A range with
           After >= Through holds no instant and is never read: a window that starts one microsecond below an hour (a slice whose floor is that hour)
           has no start edge. The end edge always holds the instant midEnd at least, so the list is never empty. */
        var ranges = new List<(DateTime After, DateTime Through)>();
        var firstThrough = midStart.AddTicks(-MicrosecondTicks);
        if (startUtc < firstThrough)
        {
            ranges.Add((startUtc, firstThrough));
        }

        foreach (var hour in excluded)
        {
            var after = hour.AddTicks(-MicrosecondTicks);
            var through = hour.AddHours(1).AddTicks(-MicrosecondTicks);
            if (ranges.Count > 0 && ranges[^1].Through == after)
            {
                ranges[^1] = (ranges[^1].After, through);
            }
            else
            {
                ranges.Add((after, through));
            }
        }

        var lastAfter = midEnd.AddTicks(-MicrosecondTicks);
        if (ranges.Count > 0 && ranges[^1].Through == lastAfter)
        {
            ranges[^1] = (ranges[^1].After, endUtc);
        }
        else
        {
            ranges.Add((lastAfter, endUtc));
        }

        return new ReadPlan(midStart, midEnd, excluded, ranges);
    }

    private const string ReadCellsSqlHead = @"
SELECT time_bin, bucket_index, query_count, top_query_hash, top_query_text
FROM collect.query_heatmap_hourly
WHERE server_id = $1 AND metric = $2 AND bucket >= $3 AND bucket < $4 AND NOT (bucket = ANY($5::timestamp[]))
  AND database_name ";

    /// <summary>
    /// The table's cells for a <see cref="ReadPlan"/>: one metric (its <c>HeatmapMetric</c> ordinal) and one database, or the
    /// all-databases set when <paramref name="databaseName"/> is null. Cells of different hours never share a bin, so the caller adds
    /// these to the raw ranges' cells and sums nothing.
    /// </summary>
    public static Task<List<Cell>> ReadCellsAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, int metric, string? databaseName, ReadPlan plan, int commandTimeoutSeconds, CancellationToken cancellationToken)
        => ReadCellsAsync(connection, transaction, serverId, metric, databaseName, plan, null, commandTimeoutSeconds, cancellationToken);

    /// <summary>
    /// <see cref="ReadCellsAsync(NpgsqlConnection, NpgsqlTransaction, int, int, string?, ReadPlan, int, CancellationToken)"/> for a reader
    /// that keeps only the newest cells: with <paramref name="newestFirstLimit"/> set, the newest cells, newest bin first and the lower
    /// bucket first within a bin, the order a capped read cuts in. Null reads every cell, in no order.
    /// </summary>
    public static async Task<List<Cell>> ReadCellsAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, int metric, string? databaseName, ReadPlan plan, int? newestFirstLimit, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(plan);

        var cells = new List<Cell>();
        var sql = ReadCellsSqlHead + (databaseName is null ? "IS NULL" : "= $6");
        if (newestFirstLimit is not null)
        {
            sql += "\nORDER BY time_bin DESC, bucket_index\nLIMIT $" + (databaseName is null ? "6" : "7");
        }

        await using var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Smallint, Value = (short)metric });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(plan.MidStart) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(plan.MidEnd) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = plan.Excluded.Select(Unspecified).ToArray() });
        if (databaseName is not null)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = databaseName });
        }

        if (newestFirstLimit is { } limit)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = limit });
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            cells.Add(new Cell(
                reader.GetDateTime(0), reader.GetInt16(1), reader.GetInt64(2),
                reader.IsDBNull(3) ? null : reader.GetString(3), reader.IsDBNull(4) ? null : reader.GetString(4)));
        }

        return cells;
    }

    /// <summary>The hours due at <paramref name="nowUtc"/>, newest first, at most <see cref="QueryStatsHostHourly.MaxHoursPerTick"/>.</summary>
    public static async Task<IReadOnlyList<QueryStatsHostHourly.Build>> PlanBuildsAsync(
        NpgsqlConnection connection, DateTime nowUtc, int horizonDays, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var builds = new List<QueryStatsHostHourly.Build>();
        await using var command = new NpgsqlCommand(PlanSql, connection) { CommandTimeout = CommandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(nowUtc) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = horizonDays });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = Grace });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = QueryStatsHostHourly.SettleAfter });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = QueryStatsHostHourly.MaxHoursPerTick });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            builds.Add(new QueryStatsHostHourly.Build(reader.GetDateTime(0), reader.GetFieldValue<int[]>(1)));
        }

        return builds;
    }

    private static async Task<PruneSlice?> NextPruneSliceAsync(NpgsqlConnection connection, DateTime cutoff, int sliceHours, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(NextPruneSliceSql, connection) { CommandTimeout = CommandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(cutoff) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = sliceHours });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken)
            ? new PruneSlice(reader.GetDateTime(0), reader.GetDateTime(1), reader.GetFieldValue<int[]>(2))
            : null;
    }

    /// <summary>
    /// Removes the hours before <paramref name="cutoff"/> from both tables, oldest first, <see cref="PruneSliceHours"/> hours per
    /// transaction, and returns the cell rows removed. A slice's cells and built rows go in one transaction. No slice starts once
    /// <paramref name="elapsed"/> reaches <see cref="QueryStatsHostHourly.MaxPruneDuration"/> (#9684), and a field store holds about 50
    /// thousand cell rows an hour, so one delete of a first backlog would not fit the statement timeout. With
    /// <paramref name="pacerFactory"/> each slice's WAL goes to one pacer built when the first slice is found. Null removes unpaced.
    /// </summary>
    public static async Task<long> PruneBeforeAsync(
        NpgsqlConnection connection, DateTime cutoff, Func<TimeSpan> elapsed, CancellationToken cancellationToken,
        Func<CancellationToken, Task<IBatchWalPacer?>>? pacerFactory = null)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(elapsed);

        long removed = 0;
        IBatchWalPacer? pacer = null;
        var pacerBuilt = false;
        while (elapsed() < QueryStatsHostHourly.MaxPruneDuration && await NextPruneSliceAsync(connection, cutoff, PruneSliceHours, cancellationToken) is { } slice)
        {
            if (!pacerBuilt && pacerFactory is not null)
            {
                pacer = await pacerFactory(cancellationToken);
                pacerBuilt = true;
            }

            var walBefore = pacer is null ? null : await pacer.ReadWalPositionAsync(connection, cancellationToken);
            removed += await PruneSliceAsync(connection, slice, cancellationToken);
            if (pacer is not null)
            {
                await pacer.AfterBatchAsync(connection, walBefore, cancellationToken);
            }
        }

        return removed;
    }

    private static async Task<long> PruneSliceAsync(NpgsqlConnection connection, PruneSlice slice, CancellationToken cancellationToken)
    {
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using (var timeout = new NpgsqlCommand(StatementTimeoutSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            await timeout.ExecuteNonQueryAsync(cancellationToken);
        }

        long removed;
        await using (var cells = new NpgsqlCommand(PruneSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            cells.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = slice.ServerIds });
            cells.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(slice.From) });
            cells.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(slice.To) });
            removed = await cells.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var built = new NpgsqlCommand(PruneBuiltSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            built.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(slice.From) });
            built.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(slice.To) });
            await built.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
        return removed;
    }

    /// <summary>
    /// Marks every built hour that starts before $1 (the purge's query_stats cutoff) as not whole: raw_rows = -1, so
    /// <see cref="IncompleteHoursSql"/> lists it and the Viewer reads the hour from raw. The purge's raw DELETE never touches the hour
    /// ledger (kept ninety days), so a built row left behind would keep raw_rows = ledger_rows and read as whole over raw rows that
    /// are gone (#10030). The row stays so the prunes still find the hour.
    /// </summary>
    public const string MarkPurgedSql = @"
UPDATE collect.query_heatmap_hourly_built
SET raw_rows = -1
WHERE bucket < $1 AND raw_rows <> -1;";

    /// <summary>
    /// Runs <see cref="MarkPurgedSql"/> on a connection of its own. The retention purge calls it outside its wall-budget gate, before and after its
    /// raw <c>query_stats</c> delete, so a pass that stops anywhere leaves no built hour standing over deleted raw rows.
    /// </summary>
    public static async Task<int> MarkPurgedAsync(NpgsqlDataSource dataSource, DateTime cutoff, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);

        await using var command = dataSource.CreateCommand(MarkPurgedSql);
        command.CommandTimeout = CommandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(cutoff, DateTimeKind.Unspecified) });
        return await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// The retention purge's prune (#9993): removes the hours that start before <paramref name="cutoff"/> from both tables, on its own
    /// connection. Hours left over this prune's time bound stay for the build tick's prune, which follows the configured retention and
    /// not a purge's custom days, so the purge marks them first with <see cref="MarkPurgedAsync"/>.
    /// </summary>
    public static async Task<long> PruneForPurgeAsync(NpgsqlDataSource dataSource, DateTime cutoff, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);

        await using var connection = await dataSource.OpenConnectionAsync(StoreSessionNames.QueryHeatmapHourly, cancellationToken);
        var clock = Stopwatch.StartNew();
        return await PruneBeforeAsync(connection, cutoff, () => clock.Elapsed, cancellationToken);
    }

    /// <summary>
    /// Builds one hour for the servers due in it, in one repeatable-read transaction so the raw rows the build reads and the ledger it
    /// records are one snapshot: the hour is cleared, filled again and recorded together, and a reader sees the old hour or the new one.
    /// </summary>
    public static async Task BuildHourAsync(
        NpgsqlConnection connection, int[] serverIds, DateTime bucket, DateTime nowUtc, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(serverIds);

        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);

        await using (var timeout = new NpgsqlCommand(StatementTimeoutSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            await timeout.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var workMem = new NpgsqlCommand(BuildWorkMemSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            await workMem.ExecuteNonQueryAsync(cancellationToken);
        }

        await RunHourStatementAsync(connection, transaction, DeleteHourSql, serverIds, bucket, null, cancellationToken);
        /* One statement per server: the hour's grouping for one server is a fraction of the all-servers grouping, so it fits its work_mem and
           spills nothing to temp, where one statement for every server due spilled hundreds of megabytes an hour on a large store (#9993). All of
           them run in this one repeatable-read transaction, so the hour is still cleared, filled and recorded as one snapshot. */
        foreach (var serverId in serverIds)
        {
            await RunHourStatementAsync(connection, transaction, BuildHourSql, [serverId], bucket, null, cancellationToken);
        }

        await RunHourStatementAsync(connection, transaction, RecordBuiltSql, serverIds, bucket, nowUtc, cancellationToken);

        await transaction.CommitAsync(cancellationToken);
    }

    private static async Task RunHourStatementAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, string sql, int[] serverIds, DateTime bucket, DateTime? builtAt, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = serverIds });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(bucket) });
        if (builtAt is { } stamp)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(stamp) });
        }

        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>What one tick did.</summary>
    public readonly record struct TickResult(int HoursBuilt, int ServerHoursBuilt, int Failed, int Deferred, long RowsRemoved);

    /// <summary>
    /// One tick: resolve the horizon raw is held to, remove the hours before it, plan against the same horizon, then build each planned
    /// hour in its own transaction, newest first. A failed hour is logged and planned again next tick. Once
    /// <see cref="QueryStatsHostHourly.MaxTickDuration"/> has passed no further hour starts and the rest are reported as deferred.
    /// <paramref name="retentionDays"/> is the collector's retention for <c>query_stats</c>. With <paramref name="buildPacerFactory"/>
    /// the WAL of each prune slice and built hour goes to the pacer it builds, and a factory that returns one shared pacer paces both
    /// under it. Null runs unpaced.
    /// </summary>
    public static Task<TickResult> RunTickAsync(
        NpgsqlDataSource dataSource, DateTime nowUtc, int retentionDays, ILogger logger, CancellationToken cancellationToken,
        Func<CancellationToken, Task<IBatchWalPacer?>>? buildPacerFactory = null)
    {
        var clock = Stopwatch.StartNew();
        return RunTickAsync(dataSource, nowUtc, retentionDays, logger, () => clock.Elapsed, cancellationToken, buildPacerFactory);
    }

    /// <summary><see cref="RunTickAsync(NpgsqlDataSource, DateTime, int, ILogger, CancellationToken, Func{CancellationToken, Task{IBatchWalPacer?}}?)"/> with the elapsed time since the tick began supplied by <paramref name="elapsed"/>.</summary>
    public static async Task<TickResult> RunTickAsync(
        NpgsqlDataSource dataSource, DateTime nowUtc, int retentionDays, ILogger logger, Func<TimeSpan> elapsed, CancellationToken cancellationToken,
        Func<CancellationToken, Task<IBatchWalPacer?>>? buildPacerFactory = null)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(elapsed);

        int hoursBuilt = 0, serverHours = 0, failed = 0, started = 0;
        DateTime? oldestHour = null, newestHour = null;

        await using var connection = await dataSource.OpenConnectionAsync(StoreSessionNames.QueryHeatmapHourly, cancellationToken);
        var horizonDays = await QueryStatsHostHourly.HorizonDaysAsync(connection, retentionDays, cancellationToken);
        long removed = 0;
        try
        {
            removed = await PruneBeforeAsync(connection, HorizonCutoff(nowUtc, horizonDays), elapsed, cancellationToken, buildPacerFactory);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning(ex, "Query heatmap hourly: pruning the hours before the horizon failed and is retried next tick: {Message}", ex.Message);
        }

        var plan = await PlanBuildsAsync(connection, nowUtc, horizonDays, cancellationToken);
        var buildPacer = plan.Count > 0 && buildPacerFactory is not null ? await buildPacerFactory(cancellationToken) : null;

        foreach (var item in plan)
        {
            if (elapsed() >= QueryStatsHostHourly.MaxTickDuration)
            {
                break;
            }

            started++;
            var walBefore = buildPacer is null ? null : await buildPacer.ReadWalPositionAsync(connection, cancellationToken);
            try
            {
                await BuildHourAsync(connection, item.ServerIds, item.Bucket, nowUtc, cancellationToken);
                hoursBuilt++;
                if (oldestHour is null || item.Bucket < oldestHour)
                {
                    oldestHour = item.Bucket;
                }
                if (newestHour is null || item.Bucket > newestHour)
                {
                    newestHour = item.Bucket;
                }
                serverHours += item.ServerIds.Length;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failed++;
                logger.LogWarning(ex, "Query heatmap hourly: building hour {Hour:yyyy-MM-dd HH}:00 for {Servers} server(s) failed and is retried next tick: {Message}",
                    item.Bucket, item.ServerIds.Length, ex.Message);
            }

            if (buildPacer is not null)
            {
                await buildPacer.AfterBatchAsync(connection, walBefore, cancellationToken);
            }
        }

        var deferred = plan.Count - started;
        if (hoursBuilt > 0)
        {
            logger.LogInformation("Query heatmap hourly: built {Hours} hour(s) ({OldestHour:yyyy-MM-dd HH}:00 to {NewestHour:yyyy-MM-dd HH}:00) for {ServerHours} server-hour(s), failed {Failed}, deferred {Deferred}, removed {Removed} row(s), {ElapsedMs} ms",
                hoursBuilt, oldestHour, newestHour, serverHours, failed, deferred, removed, (long)elapsed().TotalMilliseconds);
        }
        else
        {
            logger.LogInformation("Query heatmap hourly: built {Hours} hour(s) for {ServerHours} server-hour(s), failed {Failed}, deferred {Deferred}, removed {Removed} row(s), {ElapsedMs} ms",
                hoursBuilt, serverHours, failed, deferred, removed, (long)elapsed().TotalMilliseconds);
        }

        return new TickResult(hoursBuilt, serverHours, failed, deferred, removed);
    }
}
