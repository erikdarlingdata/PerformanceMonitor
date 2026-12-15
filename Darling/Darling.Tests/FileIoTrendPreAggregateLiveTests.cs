/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11777: get_file_io_trend's bucket statement sums the file rows to one row per collection and series before its window
/// functions, so the sort and the two window passes read (collections x series) rows, not one row per file per collection.
/// Two behaviours are pinned over a store with many files per series: the plan's window passes read no more rows than there
/// are (collection, series) groups (the old shape read every file row, so it fails there), and the answer equals the
/// statement it replaced, row for row in both directions, over several windows and database filters, in a store that holds
/// rows with no database, rows with no file type, restart rows, idle rows and NULL deltas.
/// </summary>
// #1776 own-store: this class mints its own scratch database through ScratchPostgres and never touches another test's rows.
public sealed class FileIoTrendPreAggregateLiveTests
{
    private const int ServerId = -911_777;
    private const int Databases = 6;
    private const int FilesPerDatabase = 9;
    private const int Collections = 384;

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>The statement before #11777, verbatim: one row per file row through the window functions.</summary>
    internal const string StatementBeforePreAggregation = $"""
        WITH base AS (
            SELECT
                collection_time,
                database_name,
                file_type,
                CASE WHEN cardinality($4::text[]) = 1 THEN file_name END AS file_name,
                delta_reads,
                delta_writes,
                delta_stall_read_ms,
                delta_stall_write_ms,
                (delta_reads > 0 OR delta_writes > 0) AS active
            FROM v_file_io_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            AND   sample_interval_seconds IS DISTINCT FROM 0
        ),
        totalled AS (
            SELECT
                base.*,
                SUM(delta_stall_read_ms + delta_stall_write_ms) FILTER (WHERE active) OVER series AS stall_ms,
                SUM(delta_reads + delta_writes) FILTER (WHERE active) OVER series AS ops,
                COUNT(*) FILTER (WHERE active) OVER series AS active_rows
            FROM base
            WINDOW series AS (PARTITION BY database_name, file_type, file_name)
        ),
        ranked AS (
            SELECT
                collection_time,
                database_name,
                file_type,
                file_name,
                delta_reads,
                delta_writes,
                delta_stall_read_ms,
                delta_stall_write_ms,
                DENSE_RANK() OVER (
                    ORDER BY stall_ms DESC,
                             ops DESC,
                             database_name,
                             file_type,
                             file_name
                ) AS series_rank
            FROM totalled
            WHERE active_rows > 0
        ),
        labelled AS (
            SELECT
                collection_time,
                CASE WHEN series_rank <= $5 THEN database_name ELSE '(other)' END AS database_name,
                CASE WHEN series_rank <= $5 THEN file_type ELSE '(other)' END AS file_type,
                CASE
                    WHEN series_rank <= $5 THEN file_name
                    WHEN cardinality($4::text[]) = 1 THEN '(other)'
                    ELSE NULL
                END AS file_name,
                delta_reads,
                delta_writes,
                delta_stall_read_ms,
                delta_stall_write_ms
            FROM ranked
            /* The lookup this replaced matched on database_name = and file_type =, which a NULL never satisfies:
               a row with no database or no file type ranked a series but charted nothing. */
            WHERE database_name IS NOT NULL
            AND   file_type IS NOT NULL
        ),
        per_collection AS (
            SELECT
                collection_time,
                database_name,
                file_type,
                file_name,
                SUM(delta_reads) AS reads,
                SUM(delta_writes) AS writes,
                SUM(CAST(delta_stall_read_ms AS double precision)) AS stall_read_ms,
                SUM(CAST(delta_stall_write_ms AS double precision)) AS stall_write_ms
            FROM labelled
            GROUP BY collection_time, database_name, file_type, file_name
        )
        SELECT
            GREATEST(date_bin(CAST($6 AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}), $2) AS bucket_start,
            database_name,
            file_type,
            file_name,
            CAST(SUM(reads) AS bigint) AS reads,
            CAST(SUM(writes) AS bigint) AS writes,
            SUM(stall_read_ms) AS stall_read_ms,
            SUM(stall_write_ms) AS stall_write_ms,
            SUM(stall_read_ms) / NULLIF(CAST(SUM(reads) AS double precision), 0) AS avg_read_latency_ms,
            SUM(stall_write_ms) / NULLIF(CAST(SUM(writes) AS double precision), 0) AS avg_write_latency_ms,
            MAX(stall_read_ms / NULLIF(CAST(reads AS double precision), 0)) AS peak_read_latency_ms,
            MAX(stall_write_ms / NULLIF(CAST(writes AS double precision), 0)) AS peak_write_latency_ms
        FROM per_collection
        GROUP BY 1, 2, 3, 4
        ORDER BY 1, 2, 3, 4
        """;

    private static async Task ExecAsync(NpgsqlConnection c, string sql, CancellationToken ct, params object[] parameters)
    {
        await using var cmd = new NpgsqlCommand(sql, c);
        foreach (var p in parameters)
        {
            cmd.Parameters.AddWithValue(p is DateTime dt ? DateTime.SpecifyKind(dt, DateTimeKind.Unspecified) : p);
        }

        cmd.CommandTimeout = 300;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Six databases of nine files (eight data, one log) sampled every fifteen minutes, plus the rows that make the ranking
    /// and the fold interesting: a series with no database and a series with no file type that out-stall every real one (they
    /// hold rank slots but chart nothing), restart rows (interval 0), idle rows, and rows with NULL deltas.</summary>
    private static async Task SeedAsync(NpgsqlConnection c, DateTime end, CancellationToken ct)
    {
        await ExecAsync(c, @"
INSERT INTO file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type,
    delta_reads, delta_writes, delta_stall_read_ms, delta_stall_write_ms, sample_interval_seconds)
SELECT 911_777_000_000_000 + s.k * 1000 + f.d * 10 + f.f,
       $2::timestamp - interval '1 minute' - s.k * interval '15 minutes', $1, 'scale',
       'Db' || f.d, 'File' || f.f, CASE WHEN f.f = 0 THEN 'LOG' ELSE 'ROWS' END,
       CASE WHEN (s.k + f.d + f.f) % 11 = 0 THEN 0 ELSE (s.k * 7 + f.d + f.f) % 50 + 1 END,
       CASE WHEN (s.k + f.d + f.f) % 11 = 0 THEN 0 ELSE (s.k * 3 + f.f) % 20 END,
       CASE WHEN (s.k + f.f) % 13 = 0 THEN NULL ELSE ((s.k * 11 + f.d * 5) % 90) + 1 END,
       (s.k + f.f) % 15,
       CASE WHEN (s.k * 5 + f.d + f.f) % 97 = 0 THEN 0 ELSE 900 END
FROM generate_series(0, $3 - 1) AS s (k)
CROSS JOIN (SELECT d, g AS f FROM generate_series(1, $4) AS d, LATERAL generate_series(0, $5 - 1) AS g) AS f", ct,
            ServerId, end, Collections, Databases, FilesPerDatabase);

        /* A series no database owns, and one no file type owns, each with a stall no real series reaches, so each takes a rank slot. */
        await ExecAsync(c, @"
INSERT INTO file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type,
    delta_reads, delta_writes, delta_stall_read_ms, delta_stall_write_ms, sample_interval_seconds)
SELECT 911_777_900_000_000 + s.k * 10 + v.n, $2::timestamp - interval '1 minute' - s.k * interval '15 minutes', $1, 'scale',
       CASE WHEN v.n = 0 THEN NULL ELSE 'Db1' END, 'Orphan' || v.n, CASE WHEN v.n = 0 THEN 'ROWS' END,
       10, 10, 5000, 5000, 900
FROM generate_series(0, $3 - 1) AS s (k) CROSS JOIN generate_series(0, 1) AS v (n)", ct, ServerId, end, Collections);
        await ExecAsync(c, "ANALYZE file_io_stats", ct);
    }

    private static NpgsqlCommand Command(NpgsqlConnection c, string sql, DateTime start, DateTime end, DatabaseFilter filter, int chartedSeries, int bucketMinutes)
    {
        var cmd = new NpgsqlCommand(sql, c);
        DarlingMcpReadParameters.AddWindow(cmd, ServerId, start, end);
        cmd.Parameters.Add(filter.Parameter());
        DarlingMcpReadParameters.AddInt(cmd, chartedSeries);
        DarlingMcpReadParameters.AddInt(cmd, bucketMinutes);
        return cmd;
    }

    private static async Task<long> CountAsync(NpgsqlConnection c, string sql, DateTime start, DateTime end, DatabaseFilter filter, int chartedSeries, int bucketMinutes, CancellationToken ct)
    {
        await using var cmd = Command(c, "SELECT count(*) FROM (" + sql + ") x", start, end, filter, chartedSeries, bucketMinutes);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static void SumWindowRows(JsonElement node, ref long rows)
    {
        if (node.TryGetProperty("Node Type", out var type) && type.GetString() == "WindowAgg")
        {
            var loops = node.TryGetProperty("Actual Loops", out var l) ? l.GetInt64() : 1;
            rows += (long)Math.Round(node.GetProperty("Actual Rows").GetDouble() * loops);
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                SumWindowRows(child, ref rows);
            }
        }
    }

    [Fact]
    public async Task TheWindowPasses_ReadOneRowPerCollectionAndSeries_NotOnePerFile()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live file I/O trend test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        var end = LiveClock.AnchoredEnd();
        await SeedAsync(c, end, ct);

        var start = end.AddHours(-(Collections / 4) - 1);
        await using var cmd = Command(c, "EXPLAIN (ANALYZE, FORMAT JSON) " + DarlingTrendReader.FileIoTrendSql, start, end, DatabaseFilter.All, 5, 1440);
        using var doc = JsonDocument.Parse((string)(await cmd.ExecuteScalarAsync(ct))!);
        long windowRows = 0;
        SumWindowRows(doc.RootElement[0].GetProperty("Plan"), ref windowRows);

        /* Each window pass sees at most one row per (collection, series). The series are the (database, file type) pairs: two per
           database, one for each of the two orphan series. The statement before #11777 numbered the window's rows by file, nine per
           collection and database, so its two passes read several times this. */
        var seriesRows = (long)Collections * (Databases * 2 + 2);
        Assert.InRange(windowRows, 1, 2 * seriesRows);
    }

    [Fact]
    public async Task TheAnswer_EqualsTheStatementBeforePreAggregation_OverEveryWindowAndFilter_AndNullSeriesStillHoldRankSlots()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live file I/O trend test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        var end = LiveClock.AnchoredEnd();
        await SeedAsync(c, end, ct);

        var filters = new[] { DatabaseFilter.All, DatabaseFilter.Of(["Db1", "Db2"]), DatabaseFilter.One("Db3") };
        foreach (var hours in new[] { 6, 24, 72, 96 })
        {
            foreach (var filter in filters)
            {
                foreach (var (charted, bucket) in new[] { (5, 60), (2, 1440), (1, 15) })
                {
                    var start = end.AddHours(-hours);
                    var label = $"{hours}h, filter {Array.IndexOf(filters, filter)}, charted {charted}, bucket {bucket}";
                    var rows = await CountAsync(c, DarlingTrendReader.FileIoTrendSql, start, end, filter, charted, bucket, ct);
                    Assert.True(rows > 0, "no rows for " + label);
                    var missing = await CountAsync(c, "(" + StatementBeforePreAggregation + ") EXCEPT (" + DarlingTrendReader.FileIoTrendSql + ")", start, end, filter, charted, bucket, ct);
                    var extra = await CountAsync(c, "(" + DarlingTrendReader.FileIoTrendSql + ") EXCEPT (" + StatementBeforePreAggregation + ")", start, end, filter, charted, bucket, ct);
                    Assert.True(missing == 0 && extra == 0, $"{label}: {missing} rows only in the old statement, {extra} only in the new");
                    Assert.Equal(await CountAsync(c, StatementBeforePreAggregation, start, end, filter, charted, bucket, ct), rows);
                }
            }
        }

        /* The two orphan series out-stall every real one and rank first and second, so with two charted series nothing real is
           charted: both slots are held by series that chart nothing, and the rest fold into "(other)". */
        await using var cmd = Command(c, DarlingTrendReader.FileIoTrendSql, end.AddHours(-24), end, DatabaseFilter.All, 2, 60);
        var named = new HashSet<string>();
        await using (var reader = await cmd.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                named.Add(reader.GetString(1) + "/" + reader.GetString(2));
            }
        }

        Assert.Equal(new[] { "(other)/(other)" }, named.ToArray());
    }
}
