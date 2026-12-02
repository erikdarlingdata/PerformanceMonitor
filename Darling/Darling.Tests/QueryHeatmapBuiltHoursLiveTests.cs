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
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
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
    [Fact]
    public Task ARowWithNoInlineText_TyingAnInlineRowOfItsHash_AnswersItsWholeText_ForRawRowsAndBuiltHours() => RunAsync(async (connection, pg, a, ct) =>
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

        var whole = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 1000, 100_000, bound: false, ct);
        var bounded = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 1000, 100_000, bound: true, ct);
        Assert.Equal(0, whole.BuiltHours);
        Assert.Equal(2, bounded.BuiltHours);
        Assert.Equal(whole.Rows, bounded.Rows);

        foreach (var read in new[] { whole, bounded })
        {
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
        }
    });

    /// <summary>
    /// One hash with two inline rows in a 5-minute bin that tie on the execution count, share their first 120 characters and differ past them. The cell's array holds
    /// neither over the other (its elements are equal and neither row has a digest), so the lookup's last key picks the text: the larger one in <c>C</c> collation order,
    /// whichever row was written first and whatever order the database's own collation gives (in <c>C</c> order 'a' is above 'Z'). From the raw rows and from the built
    /// hours alike. The statement this replaced had no key past the tie, so it answered whichever row its plan reached first and the test can pass by chance there: it
    /// is not counted as a red proof.
    /// </summary>
    [Fact]
    public Task TwoInlineRowsOfOneHash_TyingOnTheCountAndTheStart_AnswerTheLargerTextInCOrder_ForRawRowsAndBuiltHours() => RunAsync(async (connection, pg, a, ct) =>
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

        var whole = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 1000, 100_000, bound: false, ct);
        var bounded = await ReadAsync(pg, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 1000, 100_000, bound: true, ct);
        Assert.Equal(0, whole.BuiltHours);
        Assert.Equal(2, bounded.BuiltHours);
        Assert.Equal(whole.Rows, bounded.Rows);

        foreach (var read in new[] { whole, bounded })
        {
            Assert.Equal(2, read.Rows.Count);
            Assert.All(read.Rows, cell =>
            {
                Assert.Equal(1L, cell.QueryCount);
                Assert.Equal("0xTIE-T", cell.TopQueryHash);
                Assert.Equal(larger, cell.TopQueryText);
            });
        }
    });

    /// <summary>
    /// A slice that already answers the cap is not widened: seven cells a bin and a cap of 29 read the newest 5 bins in one statement. A slice that answers too few is
    /// widened to twice the bins, once (6, then 12 bins for a cap of 41 over four cells a bin), and over a quiet stretch step by step (6, 12, 24, then 48 bins, four
    /// statements) and never straight to the whole window. Each reply is the whole-window reply.
    /// </summary>
    [Fact]
    public Task TheSlice_IsWidenedOnlyWhenItAnswersTooFewCells_AndStepByStep() => RunAsync(async (connection, pg, a, ct) =>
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
        Assert.Equal(4, quiet.Statements);
        Assert.Equal(a.AddMinutes(-235), quiet.ReadFromUtc);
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
    /// A window of no more bins than the first two slices together is read whole at once, in one statement: a cap of 41 reads 6 bins and then 12, so a window of 17 bins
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
}
