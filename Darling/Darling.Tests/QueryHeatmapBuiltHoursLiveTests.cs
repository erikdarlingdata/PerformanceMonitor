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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch databases through ScratchPostgres and never touches another test's rows. */

/// <summary>
/// #10243: get_query_heatmap at 5-minute bins takes the whole hours the hourly cell table holds from it and reads the raw rows only for the window's edges and the
/// hours the table does not hold whole. The oracle is the whole-window read of the raw rows alone (<c>boundTheRead: false</c>): the bounded read must answer the same
/// cells, cell for cell, over built, unbuilt, stale and edge hours, for every metric, one database and two. The table is really read: a built hour's count moved in the
/// table shows in the answer, and in no answer that reads raw. A tie on the execution count is decided by the hash and then the text, the same way for raw rows and
/// built cells. The slice of newest bins widens only when it answers too few cells, and the whole statement text is judged before any cut.
/// </summary>
public sealed class QueryHeatmapBuiltHoursLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live #10243 heat map tests.";
    private const int ServerId = -1024301;
    private const string ServerName = "a10243-builtheat";
    private const int Bin = 5;

    private static readonly HeatmapMetric[] AllMetrics =
    {
        HeatmapMetric.Duration, HeatmapMetric.Cpu, HeatmapMetric.LogicalReads, HeatmapMetric.LogicalWrites, HeatmapMetric.ExecutionCount,
    };

    private static DateTime Unspecified(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    /// <summary>A whole hour three hours back: in the past for as_of, and on the hour so every window below has the same edges.</summary>
    private static DateTime Anchor()
    {
        var now = LiveClock.Now();
        var real = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        if (real < now)
        {
            now = real;
        }

        return new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(-3);
    }

    private static async Task RunAsync(Func<NpgsqlConnection, NpgsqlDataSource, DateTime, CancellationToken, Task> body)
    {
        var ct = TestContext.Current.CancellationToken;
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "SELECT _timescaledb_functions.stop_background_workers()");
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.servers SET is_enabled = TRUE WHERE server_id = $1", ServerId);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(connection, dataSource, Anchor(), ct);
    }

    /// <summary>
    /// <see cref="RunAsync"/> on a TimescaleDB store whose raw table is a hypertable of one-hour chunks, so the raw rows of each hour are a chunk of their own that a test
    /// can drop, the way the retention pass drops an expired chunk.
    /// </summary>
    private static async Task RunHypertableAsync(Func<NpgsqlConnection, NpgsqlDataSource, DateTime, CancellationToken, Task> body)
    {
        var ct = TestContext.Current.CancellationToken;
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The hypertable test of the live #10243 heat map tests needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "SELECT _timescaledb_functions.stop_background_workers()");
        await DarlingMcpTestData.ExecAsync(connection, ct, "SELECT set_chunk_time_interval('collect.query_stats', INTERVAL '1 hour')");
        await DarlingMcpTestData.ExecAsync(connection, ct, "SET lock_timeout = '10s'");
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.servers SET is_enabled = TRUE WHERE server_id = $1", ServerId);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(connection, dataSource, Anchor(), ct);
    }

    /// <summary>The statement text of the hash <c>0xHM</c> + k (three digits): 30, 119, 120, 121 or 300 characters by k, so a preview is whole, one short of full, full, and cut.</summary>
    private static string TextExpression(string k) =>
        $"rpad('SELECT ' || {k} || ' ', CASE {k} % 5 WHEN 0 THEN 30 WHEN 1 THEN 119 WHEN 2 THEN 120 WHEN 3 THEN 121 ELSE 300 END, 'x')";

    /// <summary>
    /// A grid: one 5-minute step at each of [from, to] (the last step included), <paramref name="hashes"/> queries in every step, each with a different execution count
    /// from step to step so the most-executed query of a cell changes and ties happen. Query k is on database Alpha (even k) or Beta, runs at 0.5 ms * 10^(k mod 7)
    /// per execution (so k mod 7 is its duration bucket), keeps its text inline (a third of the queries keep it in the text dimension instead), and each step also holds
    /// a query with no hash and a query with no database. Every row of a step falls in the step's own bin, at most 3 minutes 45 seconds after its start.
    /// </summary>
    private static async Task SeedGridAsync(NpgsqlConnection connection, DateTime from, DateTime to, int hashes, CancellationToken ct)
    {
        var text = TextExpression("g.k");
        await using (var dimension = new NpgsqlCommand($@"
INSERT INTO query_text_dim (digest, query_text, last_seen)
SELECT sha256(convert_to(t.text, 'UTF8')), t.text, $2
FROM (SELECT {TextExpression("k.k")} AS text FROM generate_series(0, $1::int - 1) AS k(k) WHERE k.k % 3 = 0) AS t
ON CONFLICT (digest) DO NOTHING", connection))
        {
            dimension.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = hashes });
            dimension.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(to) });
            await dimension.ExecuteNonQueryAsync(ct);
        }

        await using var command = new NpgsqlCommand($@"
WITH steps AS (
    SELECT s.t, (extract(epoch FROM s.t)::bigint / 300) AS n
    FROM generate_series($1::timestamp, $2::timestamp, INTERVAL '5 minutes') AS s(t)
),
grid AS (
    SELECT s.t, k.k, 1 + ((k.k * 37 + s.n * 11) % 120) AS exec
    FROM steps AS s CROSS JOIN generate_series(0, $6::int - 1) AS k(k)
),
planted AS (
    SELECT g.t + (((g.k % 4) + 1) * INTERVAL '1 minute') - INTERVAL '30 seconds' AS collection_time,
           CASE WHEN g.k % 2 = 0 THEN 'Alpha' ELSE 'Beta' END AS database_name,
           '0xHM' || lpad(g.k::text, 3, '0') AS query_hash,
           {text} AS text,
           (g.k % 3 = 0) AS in_dimension,
           g.exec,
           g.exec * 500 * pow(10, g.k % 7)::bigint AS elapsed,
           g.exec * 400 * pow(10, (g.k + 1) % 7)::bigint AS cpu,
           g.exec * 3 * pow(10, g.k % 7)::bigint AS reads,
           g.exec * ((g.k * 5) % 11) AS writes
    FROM grid AS g
    UNION ALL
    SELECT s.t + INTERVAL '3 minutes 45 seconds', 'Alpha', NULL, 'SELECT null hash', FALSE, 130, 130 * 5000, 130 * 5000, 130 * 5, 130 * 5 FROM steps AS s
    UNION ALL
    SELECT s.t + INTERVAL '3 minutes 45 seconds', NULL, '0xHMNODB', 'SELECT no database', FALSE, 125, 125 * 5000, 125 * 5000, 125 * 5, 125 * 5 FROM steps AS s
)
INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sample_interval_seconds,
       delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, query_text, query_text_digest)
SELECT $5::bigint + row_number() OVER (ORDER BY p.collection_time, p.query_hash NULLS FIRST), p.collection_time, $3, $4, p.database_name, p.query_hash, 60,
       p.exec, p.cpu, p.elapsed, p.reads, p.writes,
       CASE WHEN p.in_dimension THEN NULL ELSE p.text END,
       CASE WHEN p.in_dimension THEN sha256(convert_to(p.text, 'UTF8')) END
FROM planted AS p", connection) { CommandTimeout = 300 };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(from) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(to) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ServerId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = ServerName });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = CollectionIdGenerator.Next() + 1_000_000_000L });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = hashes });
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>What <see cref="SeedGridAsync"/> planted as the text of the cell's top row, by the hash the read answered.</summary>
    private static string ExpectedText(string hash)
    {
        switch (hash)
        {
            case "":
                return "SELECT null hash";
            case "0xHMNODB":
                return "SELECT no database";
            case "0xHMLATE":
                return "SELECT late arrival";
        }

        var k = int.Parse(hash.AsSpan(4), CultureInfo.InvariantCulture);
        var length = (k % 5) switch { 0 => 30, 1 => 119, 2 => 120, 3 => 121, _ => 300 };
        return ("SELECT " + k.ToString(CultureInfo.InvariantCulture) + " ").PadRight(length, 'x');
    }

    private static Task PlantAsync(
        NpgsqlConnection connection, DateTime time, string? database, string? hash, long exec, double perExecutionMs, string? text, byte[]? digest, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash,
     sample_interval_seconds, delta_execution_count, delta_worker_time, delta_elapsed_time,
     delta_logical_reads, delta_logical_writes, query_text, query_text_digest)
VALUES ($1, $2, $3, $4, $5, $6, 60, $7::bigint, $8::bigint, $9::bigint, $10::bigint, $11::bigint, $12, $13::bytea)",
            CollectionIdGenerator.Next(), time, ServerId, ServerName, database, hash, exec,
            (long)Math.Round(exec * perExecutionMs * 1000), (long)Math.Round(exec * perExecutionMs * 1000), exec * 5, exec * 5, text, digest);

    /// <summary>The ledger over [from, to) and the build of each of those hours, the state a store is in once its tick has run.</summary>
    private static async Task LedgerAndBuildAsync(NpgsqlConnection connection, DateTime from, DateTime to, IEnumerable<DateTime> builtHours, CancellationToken ct)
    {
        await QueryStatsLedgerSeed.SeedAsync(connection, from, to, ct);
        foreach (var hour in builtHours)
        {
            await QueryHeatmapHourly.BuildHourAsync(connection, new[] { ServerId }, hour, Unspecified(DateTime.UtcNow), ct);
        }
    }

    private static IEnumerable<DateTime> Hours(DateTime from, int count) => Enumerable.Range(0, count).Select(h => from.AddHours(h));

    private static string AsOf(DateTime naive) => DateTime.SpecifyKind(naive, DateTimeKind.Utc).ToString("o");

    private static Task<string> ToolAsync(NpgsqlDataSource pg, DateTime end, int hours, int bin, int limit, DatabaseFilter databases, bool bound, CancellationToken ct) =>
        DarlingMcpQueryHeatmapTools.GetQueryHeatmap(pg, ServerName, hours, null, databases, bin, limit, AsOf(end), false, null, bound, ct);

    private static async Task<DarlingQueryHeatmapReader.HeatmapRead> ReadAsync(
        NpgsqlDataSource pg, HeatmapMetric metric, DateTime start, DateTime end, DatabaseFilter databases, int bin, int limit, int previewLength, bool bound, CancellationToken ct)
    {
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        return await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(pg, coverage, ServerId, metric, start, end, databases, bin, limit, previewLength, bound, ct);
    }

    private static async Task<QueryHeatmapHourly.ReadPlan?> PlanAsync(NpgsqlConnection connection, DateTime start, DateTime end, CancellationToken ct)
    {
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
        var plan = await QueryHeatmapHourly.PlanReadAsync(connection, transaction, ServerId, start, end, 30, ct);
        await transaction.CommitAsync(ct);
        return plan;
    }

    private static string FilterName(DatabaseFilter databases) => databases.IsAll ? "all" : string.Join("+", databases.Names);

    /// <summary>
    /// The window (A - 5h20m, A + 40m] over the hours A - 6h to A: the hours A - 5h to A - 1h are its whole hours. A - 6h and A are its edges, built and still read raw.
    /// A - 3h is not built, A - 2h is built and then takes a late row (stale), and the others are built and whole. For every metric and for no filter, each database
    /// and both, the bounded read answers the cells of the whole-window read of the raw rows, at every cap, and every cell's text is the statement of its hash.
    /// </summary>
    [Fact]
    public Task TheBoundedRead_AnswersTheWholeWindowRawCells_OverBuiltUnbuiltStaleAndEdgeHours() => RunAsync(async (connection, pg, a, ct) =>
    {
        var end = a.AddMinutes(40);
        var start = end.AddHours(-6);
        await SeedGridAsync(connection, a.AddHours(-6), a.AddMinutes(55), hashes: 24, ct);
        var built = Hours(a.AddHours(-6), 7).Where(h => h != a.AddHours(-3));
        await LedgerAndBuildAsync(connection, a.AddHours(-6), a.AddHours(1), built, ct);
        await PlantAsync(connection, a.AddHours(-2).AddMinutes(33), "Alpha", "0xHMLATE", 999, 5, "SELECT late arrival", null, ct);
        await QueryStatsLedgerSeed.RecountAsync(connection, a.AddHours(-2), a.AddHours(-1), ct);

        var plan = await PlanAsync(connection, start, end, ct);
        Assert.NotNull(plan);
        Assert.Equal(new[] { a.AddHours(-3), a.AddHours(-2) }, plan!.Excluded.ToArray());
        Assert.Equal(a.AddHours(-5), plan.MidStart);
        Assert.Equal(a, plan.MidEnd);

        var filters = new[] { DatabaseFilter.One(null), DatabaseFilter.One("Alpha"), DatabaseFilter.One("Beta"), DatabaseFilter.Of(new[] { "Alpha", "Beta" }) };
        foreach (var metric in AllMetrics)
        {
            foreach (var databases in filters)
            {
                var whole = await ReadAsync(pg, metric, start, end, databases, Bin, 100_000, 100_000, bound: false, ct);
                var bounded = await ReadAsync(pg, metric, start, end, databases, Bin, 100_000, 100_000, bound: true, ct);
                Assert.True(whole.Rows.Count > 50, $"{metric} {FilterName(databases)} answered {whole.Rows.Count} cells");
                Assert.Equal(whole.Rows, bounded.Rows);
                Assert.All(bounded.Rows, cell => Assert.Equal(ExpectedText(cell.TopQueryHash), cell.TopQueryText));
            }
        }

        /* The late row sits in the stale hour, which is read raw: it is in the answer, where the table would not have it. */
        var late = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 100_000, 100_000, bound: true, ct);
        Assert.Contains(late.Rows, c => c.TopQueryHash == "0xHMLATE");

        /* The caps: a slice that reaches into the whole hours, one that stays in the end edge, and the cap the Queries tab sends. */
        foreach (var limit in new[] { 7, 30, 150, 400, 1001 })
        {
            foreach (var databases in new[] { DatabaseFilter.One(null), DatabaseFilter.One("Alpha") })
            {
                var whole = await ReadAsync(pg, HeatmapMetric.Duration, start, end, databases, Bin, limit, 100_000, bound: false, ct);
                var bounded = await ReadAsync(pg, HeatmapMetric.Duration, start, end, databases, Bin, limit, 100_000, bound: true, ct);
                Assert.Equal(Math.Min(limit, whole.Rows.Count), bounded.Rows.Count);
                Assert.Equal(whole.Rows, bounded.Rows);

                var tool = await ToolAsync(pg, end, 6, Bin, limit - 1, databases, bound: true, ct);
                Assert.Equal(await ToolAsync(pg, end, 6, Bin, limit - 1, databases, bound: false, ct), tool);
            }
        }
    });

    /// <summary>
    /// Every hour built. A built hour's count moved in the table shows in the answer and the cell is there once (it is not also read from raw): all databases, then one
    /// database. A filter of two databases, another bin width and an edge hour read raw, so the same move shows nowhere.
    /// </summary>
    [Fact]
    public Task ABuiltHour_IsReadFromTheTable_NotAlsoFromRaw_AndTheOtherShapesReadRaw() => RunAsync(async (connection, pg, a, ct) =>
    {
        var end = a.AddMinutes(40);
        var start = end.AddHours(-6);
        await SeedGridAsync(connection, a.AddHours(-6), a.AddMinutes(55), hashes: 12, ct);
        await LedgerAndBuildAsync(connection, a.AddHours(-6), a.AddHours(1), Hours(a.AddHours(-6), 7), ct);
        var moved = a.AddHours(-3);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE collect.query_heatmap_hourly SET query_count = query_count + 1000 WHERE server_id = $1 AND bucket = $2 AND metric = 0", ServerId, moved);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE collect.query_heatmap_hourly SET query_count = query_count + 7 WHERE server_id = $1 AND bucket = $2 AND metric = 0", ServerId, a.AddHours(-6));
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE collect.query_heatmap_hourly SET query_count = query_count + 7 WHERE server_id = $1 AND bucket = $2 AND metric = 0", ServerId, a);

        static void AssertMoved(DarlingQueryHeatmapReader.HeatmapRead whole, DarlingQueryHeatmapReader.HeatmapRead bounded, DateTime hour, long by)
        {
            Assert.Equal(whole.Rows.Count, bounded.Rows.Count);
            Assert.Contains(whole.Rows, c => c.TimeBucket >= hour && c.TimeBucket < hour.AddHours(1));
            for (var i = 0; i < whole.Rows.Count; i++)
            {
                var raw = whole.Rows[i];
                var cell = bounded.Rows[i];
                var inside = raw.TimeBucket >= hour && raw.TimeBucket < hour.AddHours(1);
                Assert.Equal(raw with { QueryCount = raw.QueryCount + (inside ? by : 0) }, cell);
            }
        }

        foreach (var (databases, by) in new[] { (DatabaseFilter.One(null), 1000L), (DatabaseFilter.One("Alpha"), 1000L), (DatabaseFilter.One("Beta"), 1000L) })
        {
            var whole = await ReadAsync(pg, HeatmapMetric.Duration, start, end, databases, Bin, 100_000, 100_000, bound: false, ct);
            var bounded = await ReadAsync(pg, HeatmapMetric.Duration, start, end, databases, Bin, 100_000, 100_000, bound: true, ct);
            AssertMoved(whole, bounded, moved, by);
        }

        /* Another metric's cells were not moved. */
        Assert.Equal(
            (await ReadAsync(pg, HeatmapMetric.Cpu, start, end, DatabaseFilter.One(null), Bin, 100_000, 100_000, bound: false, ct)).Rows,
            (await ReadAsync(pg, HeatmapMetric.Cpu, start, end, DatabaseFilter.One(null), Bin, 100_000, 100_000, bound: true, ct)).Rows);

        /* Two databases have no set in the table, and 10-minute bins are not the table's bins: both read raw, so the moved hour shows nowhere. */
        var both = DatabaseFilter.Of(new[] { "Alpha", "Beta" });
        Assert.Equal(
            (await ReadAsync(pg, HeatmapMetric.Duration, start, end, both, Bin, 100_000, 100_000, bound: false, ct)).Rows,
            (await ReadAsync(pg, HeatmapMetric.Duration, start, end, both, Bin, 100_000, 100_000, bound: true, ct)).Rows);
        Assert.Equal(
            (await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), 10, 100_000, 100_000, bound: false, ct)).Rows,
            (await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), 10, 100_000, 100_000, bound: true, ct)).Rows);
    });

    /// <summary>
    /// A tie on the execution count in one cell: three hashes (in two insertion orders), two rows of one hash whose texts differ, two rows of one hash whose first 120
    /// characters are the same and whose tails differ (the text dimension, two digests), and a hash with no hash tied with a hash. The hash decides, a hash that is NULL
    /// first, then the text, then the digest, and the whole text of the winning row is answered, from the raw rows and from the built hours alike.
    /// </summary>
    [Fact]
    public Task ATieOnTheExecutionCount_IsDecidedByTheHashThenTheText_ForRawRowsAndBuiltHours() => RunAsync(async (connection, pg, a, ct) =>
    {
        var h = a.AddHours(-4);
        var prefix = new string('p', 120);
        var digestOne = new byte[32];
        digestOne[0] = 1;
        var digestTwo = new byte[32];
        digestTwo[0] = 2;
        await DarlingMcpTestData.ExecAsync(connection, ct, "INSERT INTO query_text_dim (digest, query_text, last_seen) VALUES ($1, $2, $3), ($4, $5, $3)",
            digestOne, prefix + " tail one", h, digestTwo, prefix + " tail two");

        for (var hour = 0; hour < 2; hour++)
        {
            var at = h.AddHours(hour);
            var reversed = hour == 1;

            /* The hash tie: the hash with the largest bytes wins whichever row was written first. The texts run the other way round, so a read that decided the tie by text would answer another hash. */
            foreach (var tag in reversed ? new[] { "a", "b", "c" } : new[] { "c", "b", "a" })
            {
                await PlantAsync(connection, at.AddMinutes(11), "Alpha", "0xTIE-" + tag, 10, 5, "SELECT tie " + (char)('a' + 'c' - tag[0]), null, ct);
            }

            /* One hash, two texts: the larger text wins. */
            foreach (var tag in reversed ? new[] { "a", "b" } : new[] { "b", "a" })
            {
                await PlantAsync(connection, at.AddMinutes(21), "Alpha", "0xTIE-H", 10, 5, "SELECT text " + tag, null, ct);
            }

            /* One hash, one 120-character start, two digests: the larger digest wins, and the text answered is its whole text. */
            foreach (var digest in reversed ? new[] { digestOne, digestTwo } : new[] { digestTwo, digestOne })
            {
                await PlantAsync(connection, at.AddMinutes(31), "Alpha", "0xTIE-D", 10, 5, null, digest, ct);
            }

            /* A row with no hash ties a hash: the NULL hash first. */
            foreach (var hash in reversed ? new string?[] { null, "0xTIE-Z" } : new string?[] { "0xTIE-Z", null })
            {
                await PlantAsync(connection, at.AddMinutes(41), "Alpha", hash, 10, 5, hash is null ? "SELECT null tie" : "SELECT tie z", null, ct);
            }
        }

        await LedgerAndBuildAsync(connection, h, h.AddHours(2), Hours(h, 2), ct);
        var start = h.AddMinutes(-30);
        var end = h.AddHours(2).AddMinutes(30);

        var whole = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 1000, 100_000, bound: false, ct);
        var bounded = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 1000, 100_000, bound: true, ct);
        Assert.Equal(whole.Rows, bounded.Rows);

        foreach (var read in new[] { whole, bounded })
        {
            Assert.Equal(8, read.Rows.Count);
            for (var hour = 0; hour < 2; hour++)
            {
                var at = h.AddHours(hour);
                var cells = read.Rows.Where(c => c.TimeBucket >= at && c.TimeBucket < at.AddHours(1)).ToDictionary(c => (int)(c.TimeBucket - at).TotalMinutes);
                Assert.Equal(4, cells.Count);

                Assert.Equal(3L, cells[10].QueryCount);
                Assert.Equal("0xTIE-c", cells[10].TopQueryHash);
                Assert.Equal("SELECT tie a", cells[10].TopQueryText);

                Assert.Equal(1, cells[20].QueryCount);
                Assert.Equal("0xTIE-H", cells[20].TopQueryHash);
                Assert.Equal("SELECT text b", cells[20].TopQueryText);

                Assert.Equal(1, cells[30].QueryCount);
                Assert.Equal("0xTIE-D", cells[30].TopQueryHash);
                Assert.Equal(prefix + " tail two", cells[30].TopQueryText);

                Assert.Equal(2, cells[40].QueryCount);
                Assert.Equal("", cells[40].TopQueryHash);
                Assert.Equal("SELECT null tie", cells[40].TopQueryText);
            }
        }
    });

    /// <summary>
    /// One hash with two rows in a 5-minute bin that tie on the execution count and share their first 120 characters, one keeping its text inline and one keeping it in the
    /// text dimension, the two statements differing past the 120th character. The cell's array holds the row with no inline text (a NULL element is larger than any other),
    /// so the whole text answered is the dimension row's. A larger count decides first: an inline row with one more execution answers its own text. A row with no hash is
    /// the same. From the raw rows and from the built hours alike.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task ARowWithNoInlineText_TyingAnInlineRowOfItsHash_AnswersItsWholeText_ForRawRowsAndBuiltHours(bool built) => RunAsync(async (connection, pg, a, ct) =>
    {
        var h = a.AddHours(-4);
        var prefix = new string('p', 120);
        var digestA = new byte[32];
        digestA[0] = 1;
        var digestB = new byte[32];
        digestB[0] = 2;
        var digestC = new byte[32];
        digestC[0] = 3;
        await DarlingMcpTestData.ExecAsync(connection, ct, "INSERT INTO query_text_dim (digest, query_text, last_seen) VALUES ($1, $2, $3), ($4, $5, $3), ($6, $7, $3)",
            digestA, prefix + " dimension a", h, digestB, prefix + " dimension b", digestC, prefix + " dimension c");

        for (var hour = 0; hour < 2; hour++)
        {
            var at = h.AddHours(hour);

            /* The inline row is written first in one hour and second in the other. The cells at minutes 10 and 20 tie on the count, so the row with no inline text is the cell's.
               The cell at minute 30 has the inline row one execution ahead, so the count decides. */
            foreach (var inline in hour == 1 ? new[] { true, false } : new[] { false, true })
            {
                await PlantAsync(connection, at.AddMinutes(11), "Alpha", "0xONE-A", 10, 5, inline ? prefix + " inline a" : null, inline ? null : digestA, ct);
                await PlantAsync(connection, at.AddMinutes(21), "Alpha", null, 10, 5, inline ? prefix + " inline b" : null, inline ? null : digestB, ct);
                await PlantAsync(connection, at.AddMinutes(31), "Alpha", "0xONE-C", inline ? 11 : 10, 5, inline ? prefix + " inline c" : null, inline ? null : digestC, ct);
            }

            /* The premise of the order: the digest is bytea like the array's other elements, and the cell's array keeps the row with no inline text, since a NULL element is
               larger than any other. The two rows share their first 120 characters, so the cell's preview alone cannot tell which row the array kept. */
            await using var probe = new NpgsqlCommand(@"
SELECT pg_typeof(query_text_digest)::text,
       (SELECT (MAX(ARRAY[int8send(delta_execution_count), convert_to(query_hash, 'UTF8'), convert_to(LEFT(query_text, 120), 'UTF8'), query_text_digest]))[4] IS NOT NULL
        FROM query_stats WHERE server_id = $1 AND query_hash = '0xONE-A' AND collection_time >= $2 AND collection_time < $2 + INTERVAL '1 hour')
FROM query_stats WHERE server_id = $1 LIMIT 1", connection);
            probe.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ServerId });
            probe.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(at) });
            await using var kept = await probe.ExecuteReaderAsync(ct);
            Assert.True(await kept.ReadAsync(ct));
            Assert.Equal("bytea", kept.GetString(0));
            Assert.True(kept.GetBoolean(1));
        }

        await LedgerAndBuildAsync(connection, h, h.AddHours(2), Hours(h, 2), ct);
        var start = h.AddMinutes(-30);
        var end = h.AddHours(2).AddMinutes(30);

        /* built false reads the raw rows alone, built true takes the two whole hours from the hourly cell table. */
        var read = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 1000, 100_000, bound: built, ct);
        Assert.Equal(built ? 2 : 0, read.BuiltHours);
        Assert.Equal(6, read.Rows.Count);
        for (var hour = 0; hour < 2; hour++)
        {
            var at = h.AddHours(hour);
            var cells = read.Rows.Where(c => c.TimeBucket >= at && c.TimeBucket < at.AddHours(1)).ToDictionary(c => (int)(c.TimeBucket - at).TotalMinutes);
            Assert.Equal(3, cells.Count);
            Assert.All(cells.Values, cell => Assert.Equal(1L, cell.QueryCount));

            Assert.Equal("0xONE-A", cells[10].TopQueryHash);
            Assert.Equal(prefix + " dimension a", cells[10].TopQueryText);

            Assert.Equal("", cells[20].TopQueryHash);
            Assert.Equal(prefix + " dimension b", cells[20].TopQueryText);

            Assert.Equal("0xONE-C", cells[30].TopQueryHash);
            Assert.Equal(prefix + " inline c", cells[30].TopQueryText);
        }
    });

    /// <summary>
    /// One hash with two inline rows in a 5-minute bin that tie on the execution count, share their first 120 characters and differ past them. The cell's array holds
    /// neither over the other (its elements are equal and neither row has a digest), so the lookup's last key picks the text: the larger one in <c>C</c> collation order,
    /// whichever row was written first and whatever order the database's own collation gives (in <c>C</c> order 'a' is above 'Z'). From the raw rows and from the built
    /// hours alike. A lookup with no key past the tie answers whichever row its plan reaches first, so against such a lookup this test can pass by chance and pins the
    /// answer, not the key.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task TwoInlineRowsOfOneHash_TyingOnTheCountAndTheStart_AnswerTheLargerTextInCOrder_ForRawRowsAndBuiltHours(bool built) => RunAsync(async (connection, pg, a, ct) =>
    {
        var h = a.AddHours(-4);
        var prefix = new string('q', 120);
        var larger = prefix + " abc tail";
        var smaller = prefix + " Zed tail";

        for (var hour = 0; hour < 2; hour++)
        {
            var at = h.AddHours(hour);

            /* The larger text is written second in one hour and first in the other. */
            await PlantAsync(connection, at.AddMinutes(21), "Alpha", "0xTIE-T", 10, 5, hour == 0 ? smaller : larger, null, ct);
            await PlantAsync(connection, at.AddMinutes(22), "Alpha", "0xTIE-T", 10, 5, hour == 0 ? larger : smaller, null, ct);
        }

        await LedgerAndBuildAsync(connection, h, h.AddHours(2), Hours(h, 2), ct);
        var start = h.AddMinutes(-30);
        var end = h.AddHours(2).AddMinutes(30);

        /* built false reads the raw rows alone, built true takes the two whole hours from the hourly cell table. */
        var read = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 1000, 100_000, bound: built, ct);
        Assert.Equal(built ? 2 : 0, read.BuiltHours);
        Assert.Equal(2, read.Rows.Count);
        Assert.All(read.Rows, cell =>
        {
            Assert.Equal(1L, cell.QueryCount);
            Assert.Equal("0xTIE-T", cell.TopQueryHash);
            Assert.Equal(larger, cell.TopQueryText);
        });
    });

    /// <summary>
    /// A slice that already answers the cap is not widened: seven cells a bin and a cap of 29 read the newest 5 bins in one statement. A slice that answers too few is
    /// widened by its own density, once (6, then 12 bins for a cap of 41 over four cells a bin: the 24 cells of 6 bins say 11 bins hold the cap, so twice the
    /// bins are read). A first slice that finds nothing is followed by a slice past the window's start (369 bins over a window of 72), which reads the
    /// window whole in two statements. Each reply is the whole-window reply.
    /// </summary>
    [Fact]
    public Task TheSlice_IsWidenedOnlyWhenItAnswersTooFewCells_ByItsOwnDensity() => RunAsync(async (connection, pg, a, ct) =>
    {
        var end = a.AddMinutes(4);
        var start = end.AddHours(-6);
        await SeedGridAsync(connection, a.AddHours(-3), a, hashes: 4, ct);

        /* Four cells a bin: the first 6 bins hold 24 cells, short of 41. */
        var wide = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 41, 80, bound: true, ct);
        Assert.Equal(2, wide.Statements);
        Assert.Equal(a.AddMinutes(-55), wide.ReadFromUtc);
        Assert.Equal(41, wide.Rows.Count);
        Assert.Equal(
            (await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 41, 80, bound: false, ct)).Rows, wide.Rows);

        /* A quiet stretch: no row after A - 2h. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM query_stats WHERE server_id = $1 AND collection_time > $2", ServerId, a.AddHours(-2));
        var quiet = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 41, 80, bound: true, ct);
        Assert.Equal(2, quiet.Statements);
        Assert.Equal(start, quiet.ReadFromUtc);
        Assert.Equal(41, quiet.Rows.Count);
        Assert.Equal(
            (await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 41, 80, bound: false, ct)).Rows, quiet.Rows);
        Assert.Equal(
            await ToolAsync(pg, end, 6, Bin, 40, DatabaseFilter.One(null), bound: false, ct),
            await ToolAsync(pg, end, 6, Bin, 40, DatabaseFilter.One(null), bound: true, ct));
    });

    [Fact]
    public Task AFullSlice_IsNotWidened_AndAnswersTheWholeWindowReply() => RunAsync(async (connection, pg, a, ct) =>
    {
        var end = a.AddMinutes(4);
        var start = end.AddHours(-6);
        await SeedGridAsync(connection, a.AddHours(-3), a, hashes: 7, ct);

        var read = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 29, 80, bound: true, ct);
        Assert.Equal(1, read.Statements);
        Assert.Equal(a.AddMinutes(-20), read.ReadFromUtc);
        Assert.Equal(29, read.Rows.Count);
        Assert.Equal(
            (await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 29, 80, bound: false, ct)).Rows, read.Rows);
        Assert.Equal(
            await ToolAsync(pg, end, 6, Bin, 28, DatabaseFilter.One(null), bound: false, ct),
            await ToolAsync(pg, end, 6, Bin, 28, DatabaseFilter.One(null), bound: true, ct));
    });

    /// <summary>
    /// A window of no more bins than three first slices is read whole at once, in one statement: a cap of 41 reads 6 bins and then at least 12, so a window of 17 bins
    /// is read whole (a slice and its widening would read as many bins), and a window of 25 bins is still read by slices (6, then 12 bins). Each reply is the
    /// whole-window reply.
    /// </summary>
    [Fact]
    public Task AWindowOfNoMoreThanTheFirstTwoSlices_IsReadWhole_InOneStatement() => RunAsync(async (connection, pg, a, ct) =>
    {
        var end = a.AddMinutes(4);
        await SeedGridAsync(connection, a.AddHours(-3), a, hashes: 4, ct);

        var shortStart = a.AddMinutes(-80);
        var whole = await ReadAsync(pg, HeatmapMetric.Duration, shortStart, end, DatabaseFilter.One(null), Bin, 41, 80, bound: true, ct);
        Assert.Equal(1, whole.Statements);
        Assert.Equal(shortStart, whole.ReadFromUtc);
        Assert.Equal(41, whole.Rows.Count);
        Assert.Equal(
            (await ReadAsync(pg, HeatmapMetric.Duration, shortStart, end, DatabaseFilter.One(null), Bin, 41, 80, bound: false, ct)).Rows, whole.Rows);

        var longStart = a.AddMinutes(-120);
        var sliced = await ReadAsync(pg, HeatmapMetric.Duration, longStart, end, DatabaseFilter.One(null), Bin, 41, 80, bound: true, ct);
        Assert.Equal(2, sliced.Statements);
        Assert.Equal(a.AddMinutes(-55), sliced.ReadFromUtc);
        Assert.Equal(41, sliced.Rows.Count);
        Assert.Equal(
            (await ReadAsync(pg, HeatmapMetric.Duration, longStart, end, DatabaseFilter.One(null), Bin, 41, 80, bound: false, ct)).Rows, sliced.Rows);
    });

    /// <summary>
    /// #11775: a day request at 5-minute bins and 2016 cells (the Web Queries page's 288 columns by 7 rows) is answered with more than 1000 cells,
    /// reads its whole hours from the hourly cell table, and gives the whole-window reply. A 10-minute request over the same day reads none.
    /// </summary>
    [Fact]
    public Task TheWebPagesDayRequest_FiveMinuteBinsAt2016Cells_IsAnsweredFromTheBuiltHours() => RunAsync(async (connection, pg, a, ct) =>
    {
        var end = a.AddMinutes(40);
        var start = end.AddHours(-24);
        await SeedGridAsync(connection, a.AddHours(-24), a.AddMinutes(55), hashes: 7, ct);
        await LedgerAndBuildAsync(connection, a.AddHours(-24), a.AddHours(1), Hours(a.AddHours(-24), 25), ct);

        var page = await ToolAsync(pg, end, 24, Bin, DarlingMcpQueryHeatmapTools.MaxCellLimit, DatabaseFilter.One(null), bound: true, ct);
        using (var json = System.Text.Json.JsonDocument.Parse(page))
        {
            Assert.False(json.RootElement.TryGetProperty("message", out _), page.Length > 300 ? page[..300] : page);
            Assert.True(json.RootElement.GetProperty("cell_count").GetInt32() > 1000, "a day of 5-minute bins holds more cells than the old cap of 1000");
        }

        Assert.Equal(await ToolAsync(pg, end, 24, Bin, DarlingMcpQueryHeatmapTools.MaxCellLimit, DatabaseFilter.One(null), bound: false, ct), page);

        /* The /api/read/get_query_heatmap row clamps limit to 1..MaxCellLimit: limit=2016 reaches the tool as 2016 and the reply is the tool's own, not a 1000-cell cut. */
        var context = new Microsoft.AspNetCore.Http.DefaultHttpContext();
        context.Request.QueryString = new Microsoft.AspNetCore.Http.QueryString(
            "?server_name=" + Uri.EscapeDataString(ServerName) + "&hours=24&bucket_minutes=5&limit=2016&as_of=" + Uri.EscapeDataString(AsOf(end)));
        Assert.Equal(page, await DarlingWebEndpoints.BuildReadDispatch()["get_query_heatmap"](context, pg, null!));

        var read = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, DarlingMcpQueryHeatmapTools.MaxCellLimit + 1, 80, bound: true, ct);
        Assert.Equal(1, read.Statements);
        Assert.True(read.BuiltHours >= 22, $"built hours {read.BuiltHours}");
        Assert.True(read.RawReads <= 2, $"raw statements {read.RawReads}");

        /* A 10-minute width is not the table's, so the same day reads no built hour. */
        var tenMinutes = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), 10, 1001, 80, bound: true, ct);
        Assert.Equal(0, tenMinutes.BuiltHours);
    });

    /// <summary>
    /// A slice whose floor sits on an hour starts one microsecond below that hour, which leaves no start edge: its first raw range would be (hour - 1 microsecond,
    /// hour - 1 microsecond], a statement over no instant. A cap of 169 reads 25 bins, back to two hours before the newest bin, over two built hours: the plan's raw
    /// ranges are the end edge alone and the slice runs one raw statement, where a window that starts inside an hour keeps both edges. The reply is the whole-window reply.
    /// </summary>
    [Fact]
    public Task ASliceFlooredOnTheHour_RunsNoRawStatementForAnEmptyStartEdge() => RunAsync(async (connection, pg, a, ct) =>
    {
        var end = a.AddMinutes(4);
        await SeedGridAsync(connection, a.AddHours(-6), a, hashes: 24, ct);
        await LedgerAndBuildAsync(connection, a.AddHours(-6), a.AddHours(1), Hours(a.AddHours(-6), 7), ct);

        var onTheHour = await PlanAsync(connection, a.AddHours(-2).AddTicks(-10), end, ct);
        Assert.NotNull(onTheHour);
        var endEdge = Assert.Single(onTheHour!.RawRanges);
        Assert.Equal(a.AddTicks(-10), endEdge.After);
        Assert.Equal(end, endEdge.Through);

        var insideAnHour = await PlanAsync(connection, a.AddHours(-3).AddMinutes(20), end, ct);
        Assert.NotNull(insideAnHour);
        Assert.Equal(2, insideAnHour!.RawRanges.Count);

        var start = end.AddHours(-12);
        var read = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 169, 80, bound: true, ct);
        Assert.Equal(1, read.Statements);
        Assert.Equal(a.AddHours(-2), read.ReadFromUtc);
        Assert.Equal(2, read.BuiltHours);
        Assert.Equal(1, read.RawReads);
        Assert.Equal(169, read.Rows.Count);
        Assert.Equal(
            (await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 169, 80, bound: false, ct)).Rows, read.Rows);
        Assert.Equal(
            await ToolAsync(pg, end, 12, Bin, 168, DatabaseFilter.One(null), bound: false, ct),
            await ToolAsync(pg, end, 12, Bin, 168, DatabaseFilter.One(null), bound: true, ct));
    });

    /// <summary>
    /// A window that starts one microsecond below a whole hour (a slice whose floor is that hour) has no start edge, so the plan's raw ranges start empty. With the hour
    /// excluded (it is not built) the excluded hour is the first raw range and nothing precedes it to merge with; with no hour excluded the end edge is the only range.
    /// Either way the plan lists the ranges it reads, and the read answers the whole-window read.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public Task AWindowOneTickBelowAnHour_HasNoStartEdge_WithOrWithoutItsFirstHourExcluded(bool firstHourExcluded) => RunAsync(async (connection, pg, a, ct) =>
    {
        var end = a.AddMinutes(4);
        var start = a.AddHours(-4).AddTicks(-10);
        await SeedGridAsync(connection, a.AddHours(-6), a.AddMinutes(55), hashes: 24, ct);
        await LedgerAndBuildAsync(connection, a.AddHours(-6), a.AddHours(1), Hours(a.AddHours(-6), 7).Where(h => !firstHourExcluded || h != a.AddHours(-4)), ct);

        var plan = await PlanAsync(connection, start, end, ct);
        Assert.NotNull(plan);
        var endEdge = (a.AddTicks(-10), end);
        if (firstHourExcluded)
        {
            Assert.Equal(new[] { a.AddHours(-4) }, plan!.Excluded.ToArray());
            Assert.Equal(new[] { (a.AddHours(-4).AddTicks(-10), a.AddHours(-3).AddTicks(-10)), endEdge }, plan.RawRanges.ToArray());
        }
        else
        {
            Assert.Empty(plan!.Excluded);
            Assert.Equal(new[] { endEdge }, plan.RawRanges.ToArray());
        }

        var read = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 100_000, 80, bound: true, ct);
        Assert.Equal(firstHourExcluded ? 3 : 4, read.BuiltHours);
        Assert.Equal(firstHourExcluded ? 2 : 1, read.RawReads);
        Assert.Equal(
            (await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 100_000, 80, bound: false, ct)).Rows, read.Rows);
    });

    /// <summary>
    /// A step reads one snapshot (a slice of a call, or its whole-window read, is a step of its own). A hook run after the step's plan commits what a collector batch and the hourly build commit beside a read: a late raw row in a built
    /// hour (the most-executed row of its cell, under a hash the hour has not seen) and the build of that hour again, which puts the row in the hour's cells. The read
    /// answers the store as its plan saw it, the whole-window read taken before the change, and a read made after the change answers the changed cell.
    /// </summary>
    [Fact]
    public Task AStep_ReadsOneSnapshot_AChangeCommittedAfterItsPlanIsNotSeen() => RunAsync(async (connection, pg, a, ct) =>
    {
        var end = a.AddMinutes(40);
        var start = end.AddHours(-6);
        var changedHour = a.AddHours(-3);
        await SeedGridAsync(connection, a.AddHours(-6), a.AddMinutes(55), hashes: 24, ct);
        await LedgerAndBuildAsync(connection, a.AddHours(-6), a.AddHours(1), Hours(a.AddHours(-6), 7), ct);
        var before = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 100_000, 80, bound: false, ct);
        Assert.DoesNotContain(before.Rows, c => c.TopQueryHash == "0xHMLATE");

        var changes = 0;
        var hooks = new DarlingQueryHeatmapReader.HeatmapReadHooks(AfterPlan: async () =>
        {
            changes++;
            await PlantAsync(connection, changedHour.AddMinutes(12), "Alpha", "0xHMLATE", 999, 5, "SELECT late arrival", null, ct);
            await QueryStatsLedgerSeed.RecountAsync(connection, changedHour, changedHour.AddHours(1), ct);
            await QueryHeatmapHourly.BuildHourAsync(connection, new[] { ServerId }, changedHour, Unspecified(DateTime.UtcNow), ct);
        });
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        var read = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 100_000, 80, boundTheRead: true, hooks, ct);
        Assert.Equal(1, changes);
        Assert.Equal(1, read.Statements);
        Assert.Equal(5, read.BuiltHours);
        Assert.Equal(before.Rows, read.Rows);

        var after = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 100_000, 80, bound: true, ct);
        Assert.Contains(after.Rows, c => c.TopQueryHash == "0xHMLATE");
        Assert.NotEqual(before.Rows, after.Rows);
        Assert.Equal(
            (await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 100_000, 80, bound: false, ct)).Rows, after.Rows);
    });

    /// <summary>
    /// A retention pass that commits after a step's plan, on a plain table. The raw rows before the cutoff are deleted, the built hours before it are marked not whole and
    /// their cells are pruned, with the calls the purge makes (<see cref="QueryHeatmapHourly.MarkPurgedAsync"/>, <see cref="QueryHeatmapHourly.PruneForPurgeAsync"/>). The step reads
    /// one snapshot, so it answers the store as its plan saw it, the whole-window read taken before the purge, and a read made after the purge answers fewer cells.
    /// </summary>
    [Fact]
    public Task AStep_ReadsOneSnapshot_ARetentionPassCommittedAfterItsPlanIsNotSeen_OnAPlainTable() => RunAsync(async (connection, pg, a, ct) =>
    {
        var end = a.AddMinutes(40);
        var start = end.AddHours(-6);
        var cutoff = a.AddHours(-2);
        await SeedGridAsync(connection, a.AddHours(-6), a.AddMinutes(55), hashes: 24, ct);
        await LedgerAndBuildAsync(connection, a.AddHours(-6), a.AddHours(1), Hours(a.AddHours(-6), 7), ct);
        var before = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 100_000, 200, bound: false, ct);

        var purges = 0;
        var hooks = new DarlingQueryHeatmapReader.HeatmapReadHooks(AfterPlan: async () =>
        {
            purges++;
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.query_stats WHERE server_id = $1 AND collection_time < $2", ServerId, cutoff);
            Assert.True(await QueryHeatmapHourly.MarkPurgedAsync(pg, cutoff, ct) > 0);
            Assert.True(await QueryHeatmapHourly.PruneForPurgeAsync(pg, cutoff, ct) > 0);
        });
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        var read = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 100_000, 200, boundTheRead: true, hooks, ct);
        Assert.Equal(1, purges);
        Assert.Equal(1, read.Statements);
        Assert.Equal(5, read.BuiltHours);
        Assert.Equal(before.Rows, read.Rows);

        var after = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 100_000, 200, bound: true, ct);
        Assert.True(after.Rows.Count < before.Rows.Count, $"{after.Rows.Count} cells after the purge, {before.Rows.Count} before");
    });

    /// <summary>
    /// A built hour answers from its cells when its raw chunk is dropped after a step's plan, on a hypertable (the retention pass drops expired chunks and marks no hour
    /// there). A drop is a catalog change that the step's snapshot does not hide, so this test pins what a built hour is answered from, and no snapshot: the chunk holds
    /// one built hour's raw rows and the step has read none of them yet, so the drop takes its lock at once and the step's whole-text lookup finds no row of that hour.
    /// Each cell keeps its count, hash and bin, as the hourly cell table holds them, and its text is the whole text or the empty text of a cell no row answers, never the
    /// cut start judged as if it were whole. An unbuilt hour in a chunk the step has not read yet is gone when the drop lands mid-step, the same as for a read made after
    /// the drop.
    /// </summary>
    [Fact]
    public Task ABuiltHourAnswersFromItsCells_WhenItsRawChunkIsDroppedAfterTheStepsPlan_KeepingEveryCountAndHash_AndATextIsWholeOrEmpty_OnAHypertable() => RunHypertableAsync(async (connection, pg, a, ct) =>
    {
        const int PreviewLength = 200;
        var end = a.AddMinutes(40);
        var start = end.AddHours(-6);
        var droppedHour = a.AddHours(-3);
        await SeedGridAsync(connection, a.AddHours(-6), a.AddMinutes(55), hashes: 24, ct);
        await LedgerAndBuildAsync(connection, a.AddHours(-6), a.AddHours(1), Hours(a.AddHours(-6), 7), ct);
        var before = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 100_000, PreviewLength, bound: false, ct);

        var drops = 0;
        var hooks = new DarlingQueryHeatmapReader.HeatmapReadHooks(AfterPlan: async () =>
        {
            drops++;
            await using var drop = new NpgsqlCommand(
                "SELECT count(*) FROM drop_chunks('collect.query_stats', older_than => $1::timestamp, newer_than => $2::timestamp)", connection);
            drop.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(droppedHour.AddHours(1).AddMinutes(1)) });
            drop.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(droppedHour.AddMinutes(-1)) });
            Assert.Equal(1L, (long)(await drop.ExecuteScalarAsync(ct))!);
        });
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        var read = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 100_000, PreviewLength, boundTheRead: true, hooks, ct);
        Assert.Equal(1, drops);
        Assert.Equal(1, read.Statements);
        Assert.Equal(5, read.BuiltHours);
        Assert.Equal(before.Rows.Count, read.Rows.Count);

        var emptied = 0;
        for (var i = 0; i < before.Rows.Count; i++)
        {
            var was = before.Rows[i];
            var now = read.Rows[i];
            Assert.Equal((was.TimeBucket, was.BucketIndex, was.QueryCount, was.TopQueryHash), (now.TimeBucket, now.BucketIndex, now.QueryCount, now.TopQueryHash));
            if (now == was)
            {
                continue;
            }

            emptied++;
            Assert.Equal(string.Empty, now.TopQueryText);
            Assert.False(now.TopQueryTextTruncated);
            Assert.True(now.TimeBucket >= droppedHour && now.TimeBucket < droppedHour.AddHours(1), $"{now.TimeBucket:o} is outside the dropped hour");
        }

        Assert.True(emptied > 0, "no cell of the dropped hour had its text read from the dropped chunk");
    });

    /// <summary>The chunks of <c>collect.query_stats</c> that hold the raw rows of <paramref name="hour"/> (the table's chunks are one hour long), by the TimescaleDB function that lists or drops them.</summary>
    private static async Task<long> ChunksOfHourAsync(NpgsqlConnection connection, string function, DateTime hour, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            $"SELECT count(*) FROM {function}('collect.query_stats', older_than => $1::timestamp, newer_than => $2::timestamp)", connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(hour.AddHours(1).AddMinutes(1)) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(hour.AddMinutes(-1)) });
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    /// <summary>
    /// An unbuilt hour in a chunk the step has not read yet, on a hypertable. The third whole hour of the window is left unbuilt, so the plan sends it to the raw ranges,
    /// and its chunk is dropped after the plan, before the step's first raw statement. The step's snapshot is of rows and the drop is a catalog change it does not hide,
    /// so the step answers as a read made after the drop does: no error, none of that hour's cells, and every other cell as the whole-window read taken after the drop
    /// has it.
    /// </summary>
    [Fact]
    public Task AnUnbuiltHourInAChunkTheStepHasNotReadYet_IsOmitted_WhenItsChunkIsDroppedAfterTheStepsPlan_OnAHypertable() => RunHypertableAsync(async (connection, pg, a, ct) =>
    {
        const int PreviewLength = 200;
        var end = a.AddMinutes(40);
        var start = end.AddHours(-6);
        var unbuiltHour = a.AddHours(-3);
        await SeedGridAsync(connection, a.AddHours(-6), a.AddMinutes(55), hashes: 24, ct);
        await LedgerAndBuildAsync(connection, a.AddHours(-6), a.AddHours(1), Hours(a.AddHours(-6), 7).Where(hour => hour != unbuiltHour), ct);
        var before = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 100_000, PreviewLength, bound: false, ct);
        Assert.Contains(before.Rows, row => row.TimeBucket >= unbuiltHour && row.TimeBucket < unbuiltHour.AddHours(1));

        var drops = 0;
        var hooks = new DarlingQueryHeatmapReader.HeatmapReadHooks(AfterPlan: async () =>
        {
            drops++;
            Assert.Equal(1L, await ChunksOfHourAsync(connection, "drop_chunks", unbuiltHour, ct));
        });
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        var read = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 100_000, PreviewLength, boundTheRead: true, hooks, ct);
        Assert.Equal(1, drops);
        Assert.Equal(1, read.Statements);
        Assert.Equal(4, read.BuiltHours);
        Assert.Equal(0L, await ChunksOfHourAsync(connection, "show_chunks", unbuiltHour, ct));

        Assert.DoesNotContain(read.Rows, row => row.TimeBucket >= unbuiltHour && row.TimeBucket < unbuiltHour.AddHours(1));
        var after = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 100_000, PreviewLength, bound: false, ct);
        Assert.True(after.Rows.Count < before.Rows.Count, $"{after.Rows.Count} cells after the drop, {before.Rows.Count} before");
        Assert.Equal(after.Rows, read.Rows);
    });

    /// <summary>
    /// The backends other than <paramref name="connection"/>'s own that hold a granted ACCESS SHARE lock on the raw chunk of <paramref name="hour"/> and sit idle in a
    /// transaction of this test's database, which is how a step's backend looks while a hook runs: its connection is open in the step's repeatable-read transaction and
    /// runs no statement.
    /// </summary>
    private static async Task<long> ChunkReadersIdleInATransactionAsync(NpgsqlConnection connection, DateTime hour, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
SELECT count(*)
FROM pg_locks AS l
JOIN pg_class AS c ON c.oid = l.relation
JOIN pg_stat_activity AS s ON s.pid = l.pid
WHERE l.locktype = 'relation' AND l.mode = 'AccessShareLock' AND l.granted
  AND l.pid <> pg_backend_pid()
  AND s.datname = current_database() AND s.state = 'idle in transaction'
  AND c.oid IN (SELECT chunk::oid FROM show_chunks('collect.query_stats', older_than => $1::timestamp, newer_than => $2::timestamp) AS chunk)", connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(hour.AddHours(1).AddMinutes(1)) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(hour.AddMinutes(-1)) });
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    /// <summary>
    /// A raw chunk the step has read holds its lock to the end of the step, on a hypertable. The last hour of the window is an edge the step reads raw, so its
    /// statement reads the rows of that hour's chunk, and a drop of that chunk made before the step's whole-text lookup waits on the step's lock and trips the session's
    /// lock timeout. Before the drop, <c>pg_locks</c> shows exactly one backend other than the test's own, idle in its transaction, holding a granted ACCESS SHARE lock
    /// on that chunk, so the timeout the drop trips is the step's lock and no other. The chunk is still there for the lookup, and the reply is the whole-window reply
    /// taken before the drop. The step holds the lock for as long as the hook runs, so the drop trips whatever the length of the timeout, and nothing in the test
    /// depends on how long it takes.
    /// </summary>
    [Fact]
    public Task ARawChunkTheStepHasRead_IsNotDroppedBeforeItsLookup_TheDropTripsTheLockTimeout_OnAHypertable() => RunHypertableAsync(async (connection, pg, a, ct) =>
    {
        const int PreviewLength = 200;
        var end = a.AddMinutes(40);
        var start = end.AddHours(-6);
        var readHour = a;
        await SeedGridAsync(connection, a.AddHours(-6), a.AddMinutes(55), hashes: 24, ct);
        await LedgerAndBuildAsync(connection, a.AddHours(-6), a.AddHours(1), Hours(a.AddHours(-6), 7), ct);
        var before = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 100_000, PreviewLength, bound: false, ct);

        var attempts = 0;
        var hooks = new DarlingQueryHeatmapReader.HeatmapReadHooks(BeforeLookup: async () =>
        {
            attempts++;
            Assert.Equal(1L, await ChunksOfHourAsync(connection, "show_chunks", readHour, ct));
            Assert.Equal(1L, await ChunkReadersIdleInATransactionAsync(connection, readHour, ct));
            await DarlingMcpTestData.ExecAsync(connection, ct, "SET lock_timeout = '1s'");
            await using var drop = new NpgsqlCommand(
                "SELECT count(*) FROM drop_chunks('collect.query_stats', older_than => $1::timestamp, newer_than => $2::timestamp)", connection);
            drop.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(readHour.AddHours(1).AddMinutes(1)) });
            drop.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(readHour.AddMinutes(-1)) });
            var timedOut = await Assert.ThrowsAsync<PostgresException>(() => drop.ExecuteScalarAsync(ct));
            Assert.Equal(PostgresErrorCodes.LockNotAvailable, timedOut.SqlState);
        });
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        var read = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 100_000, PreviewLength, boundTheRead: true, hooks, ct);
        Assert.Equal(1, attempts);
        Assert.Equal(1, read.Statements);
        Assert.Equal(1, read.Lookups);
        Assert.Equal(5, read.BuiltHours);
        Assert.Equal(before.Rows, read.Rows);

        await using var chunks = new NpgsqlCommand(
            "SELECT count(*) FROM show_chunks('collect.query_stats', older_than => $1::timestamp, newer_than => $2::timestamp)", connection);
        chunks.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(readHour.AddHours(1).AddMinutes(1)) });
        chunks.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(readHour.AddMinutes(-1)) });
        Assert.Equal(1L, (long)(await chunks.ExecuteScalarAsync(ct))!);
    });

    /// <summary>A fingerprint of every row of <paramref name="table"/> (a table named by a test, never by a caller): equal before and after means no row changed.</summary>
    private static async Task<string?> FingerprintAsync(NpgsqlConnection connection, string table, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($"SELECT md5(coalesce(string_agg(t::text, ',' ORDER BY t::text), '')) FROM {table} AS t", connection);
        return (string?)await command.ExecuteScalarAsync(ct);
    }

    private static async Task<long> RowsAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    /// <summary>
    /// The retention pass on a store whose raw <c>query_stats</c> is a hypertable. The gated raw purge owns those chunks (#4299), so the pass deletes none of the raw rows, marks no
    /// built hour not whole and prunes none of the hourly cells: a built hour answers from its cells, over a raw chunk that is dropped later. The built rows, the cells and the raw
    /// rows of the hours older than the pass's cutoff are exactly what they were before the pass. On a plain table the same pass marks and prunes
    /// (<see cref="AStep_ReadsOneSnapshot_ARetentionPassCommittedAfterItsPlanIsNotSeen_OnAPlainTable"/> calls the two statements the pass runs there).
    /// </summary>
    [Fact]
    public Task ThePurgePass_OnAHypertableStore_MarksNoBuiltHour_AndPrunesNoCell_SoBuiltRowsAndCellsAreUnchanged() => RunHypertableAsync(async (connection, pg, a, ct) =>
    {
        const int PurgeDays = 10;
        var oldest = a.AddDays(-12);
        await SeedGridAsync(connection, oldest, oldest.AddHours(2).AddMinutes(55), hashes: 24, ct);
        await LedgerAndBuildAsync(connection, oldest, oldest.AddHours(3), Hours(oldest, 3), ct);

        Assert.Contains("query_stats", await TimescaleSupport.ReadRawHypertablesAsync(connection, 60, ct));
        var builtBefore = await FingerprintAsync(connection, "collect.query_heatmap_hourly_built", ct);
        var cellsBefore = await FingerprintAsync(connection, "collect.query_heatmap_hourly", ct);
        var rawBefore = await RowsAsync(connection, "SELECT count(*) FROM collect.query_stats", ct);
        Assert.True(await RowsAsync(connection, "SELECT count(*) FROM collect.query_heatmap_hourly_built WHERE bucket < now() - interval '10 days'", ct) >= 3);
        Assert.True(await RowsAsync(connection, "SELECT count(*) FROM collect.query_heatmap_hourly", ct) > 0);
        Assert.True(rawBefore > 0);

        await DarlingRetention.PurgeAsync(pg, timescaleAvailable: true, NullLogger.Instance, ct, retentionDaysFor: _ => PurgeDays);

        Assert.Equal(0L, await RowsAsync(connection, "SELECT count(*) FROM collect.query_heatmap_hourly_built WHERE raw_rows = -1", ct));
        Assert.Equal(builtBefore, await FingerprintAsync(connection, "collect.query_heatmap_hourly_built", ct));
        Assert.Equal(cellsBefore, await FingerprintAsync(connection, "collect.query_heatmap_hourly", ct));
        Assert.Equal(rawBefore, await RowsAsync(connection, "SELECT count(*) FROM collect.query_stats", ct));
    });

    /// <summary>
    /// The MCP returns the top statement's whole text, judged before the cut (#5320). A cell whose 120-character start is no secret but whose statement holds one
    /// past it answers the placeholder, from the raw rows and from a built hour. A statement of exactly 120 characters is whole, a longer one is cut to the call's
    /// preview and says so, one in the text dimension is read whole, and a cell whose rows are gone answers an empty text and never its cut start.
    /// </summary>
    [Fact]
    public Task TheWholeStatement_IsJudgedBeforeTheCut_ForRawRowsAndBuiltHours() => RunAsync(async (connection, pg, a, ct) =>
    {
        var h = a.AddHours(-4);
        var dimensionDigest = new byte[32];
        dimensionDigest[0] = 9;
        var dimensionText = "SELECT " + new string('y', 300);
        var exactly120 = ("SELECT " + new string('z', 200))[..120];
        await DarlingMcpTestData.ExecAsync(connection, ct, "INSERT INTO query_text_dim (digest, query_text, last_seen) VALUES ($1, $2, $3)", dimensionDigest, dimensionText, h);

        for (var hour = 0; hour < 2; hour++)
        {
            var at = h.AddHours(hour);
            await PlantAsync(connection, at.AddMinutes(11), "Alpha", "0xTXT-URI", 10, 5, StatementScrubCanary.UriStatement(140), null, ct);
            await PlantAsync(connection, at.AddMinutes(21), "Alpha", "0xTXT-LONG", 10, 50, "SELECT " + new string('x', 300), null, ct);
            await PlantAsync(connection, at.AddMinutes(31), "Alpha", "0xTXT-DIM", 10, 500, null, dimensionDigest, ct);
            await PlantAsync(connection, at.AddMinutes(41), "Alpha", "0xTXT-120", 10, 5000, exactly120, null, ct);
            await PlantAsync(connection, at.AddMinutes(51), "Alpha", "0xTXT-GONE", 10, 50000, "SELECT " + new string('g', 300), null, ct);
        }

        var start = h.AddMinutes(-30);
        var end = h.AddHours(2).AddMinutes(30);
        await LedgerAndBuildAsync(connection, h, h.AddHours(2), Hours(h, 2), ct);

        foreach (var bound in new[] { false, true })
        {
            var read = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 1000, 100_000, bound, ct);
            Assert.Equal(10, read.Rows.Count);
            foreach (var cell in read.Rows)
            {
                var expected = cell.TopQueryHash switch
                {
                    "0xTXT-URI" => SensitiveStatements.PlaceholderText,
                    "0xTXT-LONG" => "SELECT " + new string('x', 300),
                    "0xTXT-DIM" => dimensionText,
                    "0xTXT-120" => exactly120,
                    _ => "SELECT " + new string('g', 300),
                };
                Assert.Equal(expected, cell.TopQueryText);
                Assert.False(cell.TopQueryTextTruncated);
            }

            var cut = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 1000, 80, bound, ct);
            Assert.All(cut.Rows, cell =>
            {
                Assert.Equal(cell.TopQueryHash != "0xTXT-URI", cell.TopQueryTextTruncated);
                Assert.True(cell.TopQueryText.Length <= 80, cell.TopQueryHash);
            });

            /* A preview of 140 characters reaches into the secret the statement holds past its first 120: the statement is judged whole, so the answer is the placeholder and no part of the secret. */
            var wide = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 1000, 140, bound, ct);
            var uris = wide.Rows.Where(c => c.TopQueryHash == "0xTXT-URI").ToList();
            Assert.Equal(2, uris.Count);
            Assert.All(uris, cell =>
            {
                Assert.Equal(SensitiveStatements.PlaceholderText, cell.TopQueryText);
                Assert.DoesNotContain(StatementScrubCanary.UriSecretPartial, cell.TopQueryText, StringComparison.Ordinal);
                Assert.False(cell.TopQueryTextTruncated);
            });
        }

        /* The rows of the cells are gone while the hours stay built: the cells are the table's, and a cell whose text cannot be completed answers no text. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM query_stats WHERE server_id = $1 AND query_hash = '0xTXT-GONE'", ServerId);
        var gone = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 1000, 100_000, bound: true, ct);
        Assert.Equal(10, gone.Rows.Count);
        Assert.All(gone.Rows.Where(c => c.TopQueryHash == "0xTXT-GONE"), cell => Assert.Equal("", cell.TopQueryText));
        Assert.Equal(2, gone.Rows.Count(c => c.TopQueryHash == "0xTXT-GONE"));
    });

    /// <summary>
    /// A window whose start and end are off the 5-minute grid cuts the two bins it starts and ends in, and the whole-text lookup reads only the rows the cell counted. At each
    /// edge one hash has two rows in the bin that share their first 120 characters and differ after them: the row outside the window has the larger count, the row inside the
    /// smaller. The cell counts the inside row, so the cell's whole text is that row's, from the raw rows alone and from a read that takes two whole hours from the hourly cell
    /// table, and equal to the text of the window's most-executed row read straight from the table. The tool's reply is the same for both reads. A lookup bounded by the bin alone
    /// answers the outside row's text. The bins of the two built hours lie wholly inside the window.
    /// </summary>
    [Fact]
    public Task AWindowOffTheBinGrid_CompletesTheTextOfTheRowsInsideIt_AtBothEdges() => RunAsync(async (connection, pg, a, ct) =>
    {
        var h = a.AddHours(-4);
        var end = h.AddHours(3).AddMinutes(7);
        var start = end.AddHours(-3);
        var prefix = new string('e', 120);

        /* Start edge: the bin of h + 5 minutes holds a row at h + 6 (before the window's start at h + 7) and one at h + 8. End edge: the bin of h + 3 hours 5 minutes holds one
           at h + 3 hours 6 minutes and one at h + 3 hours 8 minutes (after the window's end at h + 3 hours 7 minutes). The row outside the window has the larger count. */
        await PlantAsync(connection, h.AddMinutes(6), "Alpha", "0xEDGE-S", 10, 5, prefix + " start outside", null, ct);
        await PlantAsync(connection, h.AddMinutes(8), "Alpha", "0xEDGE-S", 5, 5, prefix + " start inside", null, ct);
        await PlantAsync(connection, h.AddHours(3).AddMinutes(6), "Alpha", "0xEDGE-E", 5, 5, prefix + " end inside", null, ct);
        await PlantAsync(connection, h.AddHours(3).AddMinutes(8), "Alpha", "0xEDGE-E", 10, 5, prefix + " end outside", null, ct);

        /* The two whole hours between the edges, built. */
        await PlantAsync(connection, h.AddHours(1).AddMinutes(11), "Alpha", "0xEDGE-M", 7, 5, prefix + " middle", null, ct);
        await PlantAsync(connection, h.AddHours(2).AddMinutes(11), "Alpha", "0xEDGE-M", 7, 5, prefix + " middle", null, ct);
        await LedgerAndBuildAsync(connection, h, h.AddHours(4), Hours(h.AddHours(1), 2), ct);

        foreach (var hash in new[] { "0xEDGE-S", "0xEDGE-E" })
        {
            Assert.Equal(prefix + (hash == "0xEDGE-S" ? " start inside" : " end inside"), await TextOfTheMostExecutedRowAsync(connection, hash, start, end, ct));
        }

        var oracle = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 1000, 100_000, bound: false, ct);
        var bounded = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 1000, 100_000, bound: true, ct);
        Assert.Equal(0, oracle.BuiltHours);
        Assert.Equal(2, bounded.BuiltHours);
        Assert.Equal(oracle.Rows, bounded.Rows);

        var cells = oracle.Rows.OrderBy(c => c.TimeBucket).ToList();
        Assert.Equal(new[] { h.AddMinutes(5), h.AddHours(1).AddMinutes(10), h.AddHours(2).AddMinutes(10), h.AddHours(3).AddMinutes(5) }, cells.Select(c => c.TimeBucket));
        Assert.Equal(new[] { "0xEDGE-S", "0xEDGE-M", "0xEDGE-M", "0xEDGE-E" }, cells.Select(c => c.TopQueryHash));
        Assert.Equal(new[] { prefix + " start inside", prefix + " middle", prefix + " middle", prefix + " end inside" }, cells.Select(c => c.TopQueryText));
        Assert.All(cells, cell => Assert.Equal(1L, cell.QueryCount));

        Assert.Equal(
            await ToolAsync(pg, end, 3, Bin, 100, DatabaseFilter.One(null), bound: false, ct),
            await ToolAsync(pg, end, 3, Bin, 100, DatabaseFilter.One(null), bound: true, ct));
    });

    /// <summary>
    /// One hash with several rows in a 5-minute bin that tie on the execution count and share their first 120 characters. The lookup picks the row the cell's array keeps: a row
    /// with no inline text before an inline one, then the larger digest (<c>0x02</c> above <c>0x01</c>), and among inline rows the one with no digest before one that has a digest. From
    /// the raw rows and from the built hours alike, whichever row was written first.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task RowsOfOneHashTyingOnTheCount_AreOrderedByTheNullInlineTextThenTheDigest_ForRawRowsAndBuiltHours(bool built) => RunAsync(async (connection, pg, a, ct) =>
    {
        var h = a.AddHours(-4);
        var prefix = new string('d', 120);
        var digestOne = new byte[32];
        digestOne[0] = 1;
        var digestTwo = new byte[32];
        digestTwo[0] = 2;
        var digestThree = new byte[32];
        digestThree[0] = 3;
        await DarlingMcpTestData.ExecAsync(connection, ct, "INSERT INTO query_text_dim (digest, query_text, last_seen) VALUES ($1, $2, $3), ($4, $5, $3), ($6, $7, $3)",
            digestOne, prefix + " dimension one", h, digestTwo, prefix + " dimension two", digestThree, prefix + " dimension three");

        for (var hour = 0; hour < 2; hour++)
        {
            var at = h.AddHours(hour);

            /* Minute 21: an inline row, and two rows in the text dimension, written in opposite orders in the two hours. Minute 31: two inline rows, one with a digest. */
            var first = hour == 0;
            var tied = new (string? Text, byte[]? Digest)[] { (prefix + " inline", null), (null, digestTwo), (null, digestOne) };
            var digested = new (string? Text, byte[]? Digest)[] { (prefix + " plain", null), (prefix + " with digest", digestThree) };
            if (!first)
            {
                Array.Reverse(tied);
                Array.Reverse(digested);
            }

            for (var i = 0; i < tied.Length; i++)
            {
                await PlantAsync(connection, at.AddMinutes(21 + i), "Alpha", "0xDIG-T", 10, 5, tied[i].Text, tied[i].Digest, ct);
            }

            for (var i = 0; i < digested.Length; i++)
            {
                await PlantAsync(connection, at.AddMinutes(31 + i), "Alpha", "0xDIG-N", 10, 5, digested[i].Text, digested[i].Digest, ct);
            }

            /* The premise: the cell's array keeps the dimension row with the larger digest, and among the inline rows the one with no digest. */
            await using var probe = new NpgsqlCommand(@"
SELECT (SELECT (MAX(ARRAY[int8send(delta_execution_count), convert_to(query_hash, 'UTF8'), convert_to(LEFT(query_text, 120), 'UTF8'), query_text_digest]))[4]
        FROM query_stats WHERE server_id = $1 AND query_hash = '0xDIG-T' AND collection_time >= $2 AND collection_time < $2 + INTERVAL '1 hour'),
       (SELECT (MAX(ARRAY[int8send(delta_execution_count), convert_to(query_hash, 'UTF8'), convert_to(LEFT(query_text, 120), 'UTF8'), query_text_digest]))[4] IS NULL
        FROM query_stats WHERE server_id = $1 AND query_hash = '0xDIG-N' AND collection_time >= $2 AND collection_time < $2 + INTERVAL '1 hour')", connection);
            probe.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ServerId });
            probe.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(at) });
            await using var kept = await probe.ExecuteReaderAsync(ct);
            Assert.True(await kept.ReadAsync(ct));
            Assert.Equal(digestTwo, kept.GetFieldValue<byte[]>(0));
            Assert.True(kept.GetBoolean(1));
        }

        await LedgerAndBuildAsync(connection, h, h.AddHours(2), Hours(h, 2), ct);
        var start = h.AddMinutes(-30);
        var end = h.AddHours(2).AddMinutes(30);

        var read = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 1000, 100_000, bound: built, ct);
        Assert.Equal(built ? 2 : 0, read.BuiltHours);
        Assert.Equal(4, read.Rows.Count);
        Assert.Equal(2, read.Rows.Count(c => c.TopQueryHash == "0xDIG-T" && c.TopQueryText == prefix + " dimension two"));
        Assert.Equal(2, read.Rows.Count(c => c.TopQueryHash == "0xDIG-N" && c.TopQueryText == prefix + " plain"));
    });

    /// <summary>The text of the most-executed row of <paramref name="hash"/> inside (<paramref name="start"/>, <paramref name="end"/>], read straight from the table.</summary>
    private static async Task<string?> TextOfTheMostExecutedRowAsync(NpgsqlConnection connection, string hash, DateTime start, DateTime end, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT query_text FROM query_stats WHERE server_id = $1 AND query_hash = $2 AND collection_time > $3 AND collection_time <= $4 ORDER BY delta_execution_count DESC LIMIT 1", connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ServerId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = hash });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(start) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(end) });
        return (string?)await command.ExecuteScalarAsync(ct);
    }

    /// <summary>
    /// A row with a zero execution delta and a row with a negative one sit in the bin of a positive row of the same hash, with the same first 120 characters and a different
    /// tail. Neither is a row of the cell, so the cell's whole text is the positive row's, from the raw rows and from the built hours.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task ARowWithAZeroOrNegativeDelta_NeverAnswersTheCellsText_ForRawRowsAndBuiltHours(bool built) => RunAsync(async (connection, pg, a, ct) =>
    {
        var h = a.AddHours(-4);
        var prefix = new string('n', 120);
        for (var hour = 0; hour < 2; hour++)
        {
            var at = h.AddHours(hour);
            await PlantAsync(connection, at.AddMinutes(21), "Alpha", "0xDELTA", 3, 5, prefix + " positive", null, ct);
            await PlantAsync(connection, at.AddMinutes(22), "Alpha", "0xDELTA", 0, 5, prefix + " zero", null, ct);
            await PlantAsync(connection, at.AddMinutes(23), "Alpha", "0xDELTA", -5, 5, prefix + " negative", null, ct);
        }

        await LedgerAndBuildAsync(connection, h, h.AddHours(2), Hours(h, 2), ct);
        var start = h.AddMinutes(-30);
        var end = h.AddHours(2).AddMinutes(30);

        var read = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 1000, 100_000, bound: built, ct);
        Assert.Equal(built ? 2 : 0, read.BuiltHours);
        Assert.Equal(2, read.Rows.Count);
        Assert.All(read.Rows, cell =>
        {
            Assert.Equal(1L, cell.QueryCount);
            Assert.Equal("0xDELTA", cell.TopQueryHash);
            Assert.Equal(prefix + " positive", cell.TopQueryText);
        });
    });

    /// <summary>
    /// A filter of two databases has no set in the hourly cell table, so it reads the raw rows alone even where a filter of one database takes built hours from the table. At a cap
    /// that the first slice cannot answer it widens the slice, and its answer is the whole-window raw read's, texts included.
    /// </summary>
    [Fact]
    public Task AFilterOfTwoDatabases_IsReadRawBySlices_AndAnswersTheWholeWindowRows() => RunAsync(async (connection, pg, a, ct) =>
    {
        var end = a.AddMinutes(4);
        var start = end.AddHours(-6);
        await SeedGridAsync(connection, a.AddHours(-3), a, hashes: 4, ct);
        await LedgerAndBuildAsync(connection, a.AddHours(-3), a, Hours(a.AddHours(-3), 3), ct);
        var both = DatabaseFilter.Of(new[] { "Alpha", "Beta" });

        /* A cap of 41 and a first slice of 6 bins over four cells a bin: the slice answers too few cells, so the read widens over the raw rows. */
        var sliced = await ReadAsync(pg, HeatmapMetric.Duration, start, end, both, Bin, 41, 100_000, bound: true, ct);
        Assert.True(sliced.Statements >= 2, $"statements {sliced.Statements}");
        Assert.Equal(0, sliced.BuiltHours);
        Assert.Equal(41, sliced.Rows.Count);
        Assert.Equal((await ReadAsync(pg, HeatmapMetric.Duration, start, end, both, Bin, 41, 100_000, bound: false, ct)).Rows, sliced.Rows);

        /* The whole window holds three built hours: a filter of two databases still reads none of them, and a filter of one takes them from the table. */
        var twoDatabases = await ReadAsync(pg, HeatmapMetric.Duration, start, end, both, Bin, 1000, 100_000, bound: true, ct);
        var oneDatabase = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One("Alpha"), Bin, 1000, 100_000, bound: true, ct);
        Assert.Equal(0, twoDatabases.BuiltHours);
        Assert.True(oneDatabase.BuiltHours > 0, $"built hours {oneDatabase.BuiltHours}");
        Assert.Equal((await ReadAsync(pg, HeatmapMetric.Duration, start, end, both, Bin, 1000, 100_000, bound: false, ct)).Rows, twoDatabases.Rows);
        Assert.Contains(twoDatabases.Rows, cell => cell.TopQueryText.Length > QueryHeatmapHourly.PreviewWidth);
    });

    private const string HashTimeIndex = "idx_query_stats_server_hash_time";

    private static async Task<bool> IndexExistsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = 'collect' AND tablename = 'query_stats' AND indexname = $1)", connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = HashTimeIndex });
        return (bool)(await command.ExecuteScalarAsync(ct))!;
    }

    /// <summary>
    /// The whole-text lookup probes <c>idx_query_stats_server_hash_time</c>, which the service's tuning pass creates and the migrations do not. With the index and without it the
    /// lookup answers the same cells and the same whole texts, from the raw rows and from the built hours.
    /// </summary>
    [Fact]
    public Task TheWholeTextLookup_AnswersTheSame_WithAndWithoutTheHashTimeIndex() => RunAsync(async (connection, pg, a, ct) =>
    {
        var end = a.AddMinutes(4);
        var start = end.AddHours(-6);
        await SeedGridAsync(connection, a.AddHours(-3), a, hashes: 10, ct);
        await LedgerAndBuildAsync(connection, a.AddHours(-3), a, Hours(a.AddHours(-3), 3), ct);

        await DarlingMcpTestData.ExecAsync(connection, ct, $"CREATE INDEX IF NOT EXISTS {HashTimeIndex} ON collect.query_stats (server_id, query_hash, collection_time DESC)");
        Assert.True(await IndexExistsAsync(connection, ct));
        var indexed = new List<DarlingQueryHeatmapReader.HeatmapRead>();
        foreach (var bound in new[] { false, true })
        {
            indexed.Add(await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 1000, 100_000, bound, ct));
        }

        await DarlingMcpTestData.ExecAsync(connection, ct, $"DROP INDEX IF EXISTS collect.{HashTimeIndex}");
        Assert.False(await IndexExistsAsync(connection, ct));
        foreach (var (bound, i) in new[] { false, true }.Select((b, i) => (b, i)))
        {
            var bare = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 1000, 100_000, bound, ct);
            Assert.Equal(indexed[i].Rows, bare.Rows);
            Assert.Equal(indexed[i].BuiltHours, bare.BuiltHours);
        }

        Assert.Equal(0, indexed[0].BuiltHours);
        Assert.True(indexed[1].BuiltHours > 0);
        Assert.Contains(indexed[1].Rows, cell => cell.TopQueryText.Length > QueryHeatmapHourly.PreviewWidth);
        Assert.All(indexed[1].Rows, cell => Assert.Equal(ExpectedText(cell.TopQueryHash), cell.TopQueryText));
    });
}
