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
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the fixture seeds its own scratch database, so nothing here shares rows with another test. */
/// <summary>
/// #8552: the FinOps Optimization read took 12 to 30 seconds on a server's first visit on a production store, because the
/// most-expensive-queries statement read every raw <c>query_stats</c> row of the 24-hour window (a parallel sequential scan of
/// each chunk the window touches, shared by every server) while the hourly rollup already holds the same sums. The bound here is
/// not a time: it is the buffers the whole read touches (the shared blocks hit and read that <c>pg_stat_statements</c> counts for
/// the store's database), against the pages of the raw table. A read that scans the window's raw rows touches most of the table's
/// pages. A read that takes the whole hours from the hourly rollup and only the two edge hours from raw touches a few percent.
/// The ranking and the sums must not move: the test compares the read with the raw sums it replaces.
/// </summary>
public sealed class FinOpsOptimizationRollupBufferLiveTests
{
    private const int ServerA = 8552;
    private const int ServerB = 8553;
    private const int StatementsPerServer = 300;
    private const int StatementsPerSample = 150;
    private const int SampleMinutes = 2;
    private const int HoursSeeded = 36;
    private const int TopN = 20;

    /* The read may touch at most this share of the raw table's pages. The raw window scan touches about two thirds of them (24 of the
       36 seeded hours, every page shared by both servers), the rollup route about 7% (the two edge hours, the rollup rows and the
       per-statement lookups). */
    private const double MaxShareOfTablePages = 0.30;

    [Fact]
    public async Task TheRead_TakesWholeHoursFromTheRollup_AndTouchesAFractionOfTheRawPages()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live Optimization rollup buffer test.");
        var ct = TestContext.Current.CancellationToken;

        await RequireStatementCountsAsync(baseConnectionString!, ct);

        await using var scratch = await PreparedStore.Aggregates.CloneAsync(baseConnectionString!, ct);
        var end = new DateTime(DateTime.UtcNow.Ticks - DateTime.UtcNow.Ticks % TimeSpan.TicksPerMinute, DateTimeKind.Unspecified);
        var cutoff = end.AddHours(-24);
        long dbId;
        double tablePages;

        await using (var setup = new NpgsqlConnection(scratch.ConnectionString))
        {
            await setup.OpenAsync(ct);
            await Exec(setup, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements", ct);

            await RegisterAsync(setup, ServerA, end, ct);
            await RegisterAsync(setup, ServerB, end, ct);
            await SeedAsync(setup, end, ct);

            await MaterializeAsync(setup, end, HoursSeeded, ct);
            await using (var size = new NpgsqlCommand("SELECT hypertable_size('collect.query_stats') / 8192.0, (SELECT oid FROM pg_database WHERE datname = current_database())::bigint", setup))
            await using (var reader = await size.ExecuteReaderAsync(ct))
            {
                Assert.True(await reader.ReadAsync(ct));
                tablePages = Convert.ToDouble(reader.GetValue(0));
                dbId = Convert.ToInt64(reader.GetValue(1));
            }
        }

        var bodySucceeded = false;
        try
        {
            await using var counter = new NpgsqlConnection(scratch.ConnectionString);
            await counter.OpenAsync(ct);

            var (rows, buffers) = await ReadCountingBuffersAsync(counter, scratch.ConnectionString, dbId, cutoff, TopN, ct);

            Assert.Equal(TopN, rows.Count);
            Assert.True(
                buffers < tablePages * MaxShareOfTablePages,
                $"The Optimization read touched {buffers:N0} buffers, {buffers / tablePages:P1} of the raw table's {tablePages:N0} pages: it must take the whole hours of the window from the hourly rollup (limit {MaxShareOfTablePages:P0}).");

            /* The ranking and the CPU sums are the raw sums the read replaces: the same statements in the same order, to the millisecond. The
               grain and the tie-break are the read's own: statements that tie on CPU order by database, sql_handle, then hash. (#8552: this query
               once broke ties on the hash alone, and the seed gave every statement of one parity the same sum, so the top 150 tied and the two
               orders disagreed.) */
            var expected = new List<(string Hash, long CpuMs)>();
            await using (var raw = new NpgsqlCommand(@"
SELECT query_hash, SUM(delta_worker_time) / 1000.0
FROM collect.query_stats
WHERE server_id = $1 AND collection_time >= $2 AND delta_worker_time > 0 AND sample_interval_seconds IS DISTINCT FROM 0
GROUP BY database_name, sql_handle, query_hash
ORDER BY SUM(delta_worker_time) DESC, database_name, sql_handle, query_hash
LIMIT $3", counter))
            {
                raw.Parameters.AddWithValue(ServerA);
                raw.Parameters.AddWithValue(cutoff);
                raw.Parameters.AddWithValue(TopN);
                await using var reader = await raw.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    expected.Add((reader.GetString(0), Convert.ToInt64(reader.GetValue(1))));
                }
            }

            Assert.Equal(expected.Select(e => e.Hash), rows.Select(r => r.QueryHash));
            Assert.Equal(expected.Select(e => e.CpuMs), rows.Select(r => r.TotalCpuMs));

            /* Every listed row carries the CPU of the whole window, the statements below the cut of TopN included. */
            await using (var whole = new NpgsqlCommand(@"
SELECT SUM(delta_worker_time) / 1000.0
FROM collect.query_stats
WHERE server_id = $1 AND collection_time >= $2 AND sample_interval_seconds IS DISTINCT FROM 0", counter))
            {
                whole.Parameters.AddWithValue(ServerA);
                whole.Parameters.AddWithValue(cutoff);
                var windowCpuMs = (decimal)(await whole.ExecuteScalarAsync(ct))!;
                Assert.True(windowCpuMs > rows.Sum(r => r.TotalCpuMs) + TopN, "the window must hold statements below the cut");
                Assert.All(rows, r => Assert.Equal(windowCpuMs, r.WindowCpuMs, 3));
            }

            Assert.All(rows, r =>
            {
                Assert.False(string.IsNullOrEmpty(r.FullQueryText));
                Assert.NotNull(r.QueryPlanXml);
            });

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>#14283: two statements share a hash and a database. The one that stopped days ago is answered without reading the newer rows of the other.</summary>
    [Fact]
    public async Task AStatementThatStoppedDaysAgo_IsReadWithoutTheNewerRowsOfAnotherWithItsHash()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live Optimization last-hour test.");
        var ct = TestContext.Current.CancellationToken;
        await RequireStatementCountsAsync(baseConnectionString!, ct);

        await using var scratch = await PreparedStore.Aggregates.CloneAsync(baseConnectionString!, ct);
        var end = new DateTime(DateTime.UtcNow.Ticks - DateTime.UtcNow.Ticks % TimeSpan.TicksPerMinute, DateTimeKind.Unspecified);
        var cutoff = end.AddDays(-7);
        var stopped = cutoff.AddDays(2);
        const string oldText = "SELECT 1 AS stopped";
        const string oldPlan = "<ShowPlanXML>stopped</ShowPlanXML>";
        var runningText = "SELECT 2 AS running /* " + new string('x', 400) + " */";
        const string runningPlan = "<ShowPlanXML>running</ShowPlanXML>";

        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await Exec(connection, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements; CREATE TEMP SEQUENCE seed_cid", ct);
        await RegisterAsync(connection, ServerA, end, ct);
        /* Hour by hour, so the statements' rows share the heap pages as collected rows do. */
        for (var hour = cutoff.AddDays(-1); hour < end; hour = hour.AddHours(1))
        {
            if (hour < stopped)
                await SeedStatementAsync(connection, "0xSTOPPED", "0xSHARED", oldText, oldPlan, hour, hour.AddHours(1), ct);
            await SeedStatementAsync(connection, "0xRUNNING", "0xSHARED", runningText, runningPlan, hour, hour.AddHours(1), ct);
        }

        await MaterializeAsync(connection, end, 8 * 24, ct);

        long dbId;
        long newerPages;
        await using (var count = new NpgsqlCommand(@"
SELECT (SELECT oid FROM pg_database WHERE datname = current_database())::bigint,
       COUNT(DISTINCT (tableoid, (ctid::text::point)[0]))
FROM collect.query_stats
WHERE sql_handle = '0xRUNNING' AND collection_time >= $1", connection))
        {
            count.Parameters.AddWithValue(stopped);
            await using var reader = await count.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            dbId = reader.GetInt64(0);
            newerPages = reader.GetInt64(1);
        }

        var (rows, buffers) = await ReadCountingBuffersAsync(connection, scratch.ConnectionString, dbId, cutoff, TopN, ct);

        Assert.Equal(2, rows.Count);
        var old = Assert.Single(rows, r => r.FullQueryText == oldText);
        Assert.Equal(oldPlan, old.QueryPlanXml);
        var running = Assert.Single(rows, r => r.FullQueryText == runningText);
        Assert.Equal(runningPlan, running.QueryPlanXml);
        Assert.True(buffers < newerPages,
            $"The read touched {buffers:N0} buffers. The running statement's rows after the other one stopped fill {newerPages:N0} pages, and the read needs none of them.");
    }

    /// <summary>#14283: a last hour without a stored text or plan does not hide those of an earlier hour.</summary>
    [Fact]
    public async Task AStatementWhoseLastHourHasNoTextOrPlan_ShowsThoseOfAnEarlierHour()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live Optimization last-hour test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await PreparedStore.Aggregates.CloneAsync(baseConnectionString!, ct);
        var end = new DateTime(DateTime.UtcNow.Ticks - DateTime.UtcNow.Ticks % TimeSpan.TicksPerMinute, DateTimeKind.Unspecified);
        var cutoff = end.AddHours(-24);

        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await Exec(connection, "CREATE TEMP SEQUENCE seed_cid", ct);
        await RegisterAsync(connection, ServerA, end, ct);
        foreach (var (hoursAgo, text, plan) in new[] { (30, "SELECT 0", "<P0/>"), (12, "SELECT 1", "<P1/>"), (10, "SELECT 2", "<P2/>"), (5, (string?)null, (string?)null) })
        {
            var at = end.AddHours(-hoursAgo);
            await SeedStatementAsync(connection, "0xH", "0xQ", text, plan, at, at.AddMinutes(1), ct);
        }

        await MaterializeAsync(connection, end, 36, ct);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        Assert.NotNull(await DarlingFinOpsOptimizationReader.ResolveExpensiveQueriesRouteAsync(dataSource, cutoff, 120, ct));
        var row = Assert.Single(await DarlingFinOpsOptimizationReader.GetExpensiveQueriesAsync(dataSource, ServerA, cutoff, TopN, 120, ct));
        Assert.Equal("SELECT 2", row.FullQueryText);
        Assert.Equal("<P2/>", row.QueryPlanXml);
    }

    /// <summary>#14283: a statement's newest sample can be a restart row, which no figure counts. Its plan is the one shown, and nothing else changes.</summary>
    [Fact]
    public async Task ARestartRowAfterTheLastCountedHour_GivesTheTextAndPlan_AndNoFigure()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live Optimization last-hour test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await PreparedStore.Aggregates.CloneAsync(baseConnectionString!, ct);
        var end = new DateTime(DateTime.UtcNow.Ticks - DateTime.UtcNow.Ticks % TimeSpan.TicksPerMinute, DateTimeKind.Unspecified);
        var cutoff = end.AddHours(-24);
        var counted = end.AddHours(-12);

        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await Exec(connection, "CREATE TEMP SEQUENCE seed_cid", ct);
        await RegisterAsync(connection, ServerA, end, ct);
        /* The first restart row is older than every counted sample, so the start of the read shows whether it counts. */
        foreach (var (hoursAgo, text, plan, interval) in new[] { (20, "SELECT 0", "<P0/>", 0), (12, "SELECT 1", "<P1/>", 60), (5, "SELECT 2", "<P2/>", 0) })
        {
            var at = end.AddHours(-hoursAgo);
            await SeedStatementAsync(connection, "0xH", "0xQ", text, plan, at, at.AddMinutes(1), ct, interval);
        }

        /* The rollup covers the window only when it holds an hour before it. */
        await SeedStatementAsync(connection, "0xOTHER", "0xO", "SELECT 3", "<P3/>", end.AddHours(-30), end.AddHours(-30).AddMinutes(1), ct);
        await SeedStatementAsync(connection, "0xOTHER", "0xO", "SELECT 3", "<P3/>", end.AddHours(-2), end.AddHours(-2).AddMinutes(1), ct);
        await MaterializeAsync(connection, end, 36, ct);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        Assert.NotNull(await DarlingFinOpsOptimizationReader.ResolveExpensiveQueriesRouteAsync(dataSource, cutoff, 120, ct));
        var rows = await DarlingFinOpsOptimizationReader.GetExpensiveQueriesAsync(dataSource, ServerA, cutoff, TopN, 120, ct);
        Assert.Equal(2, rows.Count);
        var row = Assert.Single(rows, r => r.QueryHash == "0xQ");
        Assert.Equal(1, row.TotalCpuMs);
        Assert.Equal(1, row.Executions);
        Assert.Equal(10, row.TotalReads);
        Assert.Equal(counted.Date.AddHours(counted.Hour), row.FirstCollectionUtc);
        Assert.Equal("SELECT 2", row.FullQueryText);
        Assert.Equal("<P2/>", row.QueryPlanXml);
    }

    /// <summary>#14283: a statement whose only sample is in the hour the rollup does not hold yet shows its text and plan.</summary>
    [Fact]
    public async Task AStatementSeenOnlyInTheUnmaterializedHour_ShowsItsTextAndPlan()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live Optimization last-hour test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await PreparedStore.Aggregates.CloneAsync(baseConnectionString!, ct);
        var end = new DateTime(DateTime.UtcNow.Ticks - DateTime.UtcNow.Ticks % TimeSpan.TicksPerMinute, DateTimeKind.Unspecified);
        var cutoff = end.AddHours(-24);

        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await Exec(connection, "CREATE TEMP SEQUENCE seed_cid", ct);
        await RegisterAsync(connection, ServerA, end, ct);
        /* The rollup covers the window only when it holds an hour before it. */
        await SeedStatementAsync(connection, "0xOTHER", "0xO", "SELECT 3", "<P3/>", end.AddHours(-30), end.AddHours(-30).AddMinutes(1), ct);
        await SeedStatementAsync(connection, "0xOTHER", "0xO", "SELECT 3", "<P3/>", end.AddHours(-3), end.AddHours(-3).AddMinutes(1), ct);
        await SeedStatementAsync(connection, "0xH", "0xQ", "SELECT 1", "<P1/>", end, end.AddMinutes(1), ct);
        await MaterializeAsync(connection, end, 36, ct);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        Assert.NotNull(await DarlingFinOpsOptimizationReader.ResolveExpensiveQueriesRouteAsync(dataSource, cutoff, 120, ct));
        var rows = await DarlingFinOpsOptimizationReader.GetExpensiveQueriesAsync(dataSource, ServerA, cutoff, TopN, 120, ct);
        var row = Assert.Single(rows, r => r.QueryHash == "0xQ");
        Assert.Equal("SELECT 1", row.FullQueryText);
        Assert.Equal("<P1/>", row.QueryPlanXml);
    }

    private static async Task RequireStatementCountsAsync(string baseConnectionString, CancellationToken ct)
    {
        await using (var probe = new NpgsqlConnection(baseConnectionString))
        {
            await probe.OpenAsync(ct);
            await using var preloadCmd = new NpgsqlCommand("SELECT current_setting('shared_preload_libraries')", probe);
            var preload = (string)(await preloadCmd.ExecuteScalarAsync(ct))!;
            Assert.SkipWhen(!preload.Split(',').Select(s => s.Trim()).Contains("pg_stat_statements"),
                $"pg_stat_statements is not in shared_preload_libraries ('{preload}'): the buffer count reads it.");
        }
    }

    private static async Task RegisterAsync(NpgsqlConnection setup, int server, DateTime end, CancellationToken ct)
    {
        await using var register = new NpgsqlCommand(
            "INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date) VALUES ($1, $2, $2, TRUE, 15, $3, $3)", setup);
        register.Parameters.AddWithValue(server);
        register.Parameters.AddWithValue("rollup-buffers-8552-" + server);
        register.Parameters.AddWithValue(end);
        await register.ExecuteNonQueryAsync(ct);
    }

    private static async Task MaterializeAsync(NpgsqlConnection setup, DateTime end, int hoursSeeded, CancellationToken ct)
    {
        /* The whole hours before the current one are materialized, as the store's refresh policy keeps them. */
        var wholeHours = new DateTime(end.Year, end.Month, end.Day, end.Hour, 0, 0, DateTimeKind.Unspecified);
        await using (var refresh = new NpgsqlCommand(
            $"CALL refresh_continuous_aggregate('collect.{TimescaleSupport.QueryStatsIoHourlyView}'::regclass, $1::timestamp, $2::timestamp)", setup))
        {
            refresh.Parameters.AddWithValue(end.AddHours(-hoursSeeded - 24));
            refresh.Parameters.AddWithValue(wholeHours);
            await refresh.ExecuteNonQueryAsync(ct);
        }

        /* The indexes the service's tuning pass creates: the text and plan lookups probe the first (a store without it reads raw),
           and the second finds the restart rows without reading the others. */
        await Exec(setup, "CREATE INDEX IF NOT EXISTS idx_query_stats_server_hash_time ON collect.query_stats (server_id, query_hash, collection_time DESC)", ct);
        await Exec(setup, PgTableTuning.Statements.Single(s =>
            s.StartsWith("CREATE INDEX IF NOT EXISTS " + PgTableTuning.QueryStatsServerRestartRowIndexName + " ", StringComparison.Ordinal)), ct);
        await Exec(setup, "ANALYZE collect.query_stats", ct);
    }

    private static async Task<(List<ExpensiveQuery> Rows, long Buffers)> ReadCountingBuffersAsync(
        NpgsqlConnection counter, string connectionString, long dbId, DateTime cutoff, int topN, CancellationToken ct)
    {
        List<ExpensiveQuery> rows = new();
        long buffers = 0;
        var run = await PgStatementTable.RunAsync(counter, ct, async pass =>
        {
            /* The rollup availability and coverage probe is cached per data source for the life of the service, so only a service's first read pays
               its catalog statements (thousands of buffer hits across the store's aggregates). One read warms it and the read that is counted is
               the steady one, whose buffers are the statement's own. */
            await using var dataSource = NpgsqlDataSource.Create(connectionString);
            await DarlingFinOpsOptimizationReader.GetExpensiveQueriesAsync(dataSource, ServerA, cutoff, 1, 120, ct);

            await using (var reset = new NpgsqlCommand("SELECT pg_stat_statements_reset(0, $1, 0)", counter))
            {
                reset.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Oid, Value = (uint)dbId });
                await reset.ExecuteNonQueryAsync(ct);
            }

            rows = await DarlingFinOpsOptimizationReader.GetExpensiveQueriesAsync(dataSource, ServerA, cutoff, topN, 120, ct);

            await pass.BeforeReadAsync(ct);

            await using var sum = new NpgsqlCommand(
                "SELECT COALESCE(SUM(shared_blks_hit + shared_blks_read), 0)::bigint FROM pg_stat_statements WHERE dbid = $1 AND query NOT LIKE '%pg_stat_statements%'", counter);
            sum.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Oid, Value = (uint)dbId });
            buffers = (long)(await sum.ExecuteScalarAsync(ct))!;
        });
        PgStatementTable.AssertNoPassInside(run);
        return (rows, buffers);
    }

    /* One row per sample time, with the statement's text and plan in the row itself. */
    private static async Task SeedStatementAsync(NpgsqlConnection connection, string sqlHandle, string queryHash, string? text, string? plan,
        DateTime from, DateTime to, CancellationToken ct, int intervalSeconds = 60)
    {
        await using var insert = new NpgsqlCommand($@"
INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
    query_text, query_plan_xml, delta_worker_time, delta_execution_count, delta_logical_reads, sample_interval_seconds, last_execution_time)
SELECT nextval('seed_cid'), g, {ServerA}, 'rollup-buffers-8552-{ServerA}', 'Db', $2, $1, $3, $4, 1000, 1, 10, $7, g
FROM generate_series($5::timestamp, $6::timestamp, interval '1 minute') AS g
WHERE g < $6::timestamp", connection);
        insert.Parameters.AddWithValue(sqlHandle);
        insert.Parameters.AddWithValue(queryHash);
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)text ?? DBNull.Value });
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)plan ?? DBNull.Value });
        insert.Parameters.AddWithValue(from);
        insert.Parameters.AddWithValue(to);
        insert.Parameters.AddWithValue(intervalSeconds);
        await insert.ExecuteNonQueryAsync(ct);
    }

    private static async Task Exec(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    /* Two servers, one sample every two minutes for 36 hours, 150 of each server's 300 statements per sample, in collection order so
       the two servers' rows share every heap page, as they do on a store with many servers. Texts and plans sit in the dimensions by digest.
       The random cost of a sample is correlated to its row (st.stmt * 0) so it is drawn per row: an uncorrelated lateral runs once per batch,
       and every statement then sums to the same CPU, which leaves the ranking nothing to rank. */
    private static async Task SeedAsync(NpgsqlConnection connection, DateTime end, CancellationToken ct)
    {
        await Exec(connection, $@"
CREATE TEMP TABLE seedstmt AS
SELECT s AS server_id, k AS stmt, 'Db' || (k % 10) AS db,
       '0x0200000' || substr(md5('h' || s || '-' || (k / 2)), 1, 57) AS sql_handle,
       '0x' || substr(md5('q' || s || '-' || k), 1, 16) AS query_hash,
       sha256(convert_to('text-' || s || '-' || k, 'UTF8')) AS text_digest,
       sha256(convert_to('plan-' || s || '-' || k, 'UTF8')) AS plan_digest
FROM (VALUES ({ServerA}), ({ServerB})) AS srv(s), generate_series(0, {StatementsPerServer - 1}) AS k;

INSERT INTO collect.query_text_dim (digest, query_text, last_seen)
SELECT text_digest, 'SELECT /* seed ' || server_id || '-' || stmt || ' */ ' || repeat('col' || stmt || ', ', 40) || ' FROM dbo.t' || stmt, now() AT TIME ZONE 'utc'
FROM seedstmt;

INSERT INTO collect.query_plan_dim (digest, query_plan_xml, query_plan_gz, last_seen)
SELECT plan_digest, '<ShowPlanXML/>', NULL, now() AT TIME ZONE 'utc'
FROM seedstmt;

CREATE TEMP SEQUENCE seed_cid;", ct);

        var start = end.AddHours(-HoursSeeded);
        for (var hour = start; hour < end; hour = hour.AddHours(1))
        {
            await using var batch = new NpgsqlCommand($@"
INSERT INTO collect.query_stats (
    collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash,
    creation_time, last_execution_time, execution_count, total_worker_time, total_elapsed_time, total_logical_reads,
    total_logical_writes, total_physical_reads, total_clr_time, total_rows, total_spills,
    min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time, min_physical_reads, max_physical_reads,
    min_rows, max_rows, min_dop, max_dop, min_grant_kb, max_grant_kb, min_used_grant_kb, max_used_grant_kb,
    min_ideal_grant_kb, max_ideal_grant_kb, min_reserved_threads, max_reserved_threads, min_used_threads, max_used_threads,
    min_spills, max_spills, sql_handle, plan_handle,
    delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes,
    delta_physical_reads, delta_rows, delta_spills, plan_generation_num, sample_interval_seconds, host_object_name,
    statement_start_offset, statement_end_offset, query_text_digest, query_plan_digest)
SELECT
    nextval('seed_cid'), m.ct, st.server_id, 'rollup-buffers-8552-' || st.server_id, st.db, st.query_hash, '0x' || substr(md5('p' || st.stmt), 1, 16),
    m.ct - interval '3 days', m.ct - interval '10 seconds', 1000 + m.i, 5000000 + m.i * 1000, 9000000 + m.i * 1000, 800000 + m.i * 100,
    100, 5000, 0, 20000, 0,
    10, 90000, 10, 99000, 0, 40, 0, 500, 1, 4, 1024, 8192, 512, 4096,
    1024, 8192, 1, 4, 1, 4,
    0, 0, st.sql_handle, '0x06000' || substr(md5('ph' || st.stmt), 1, 57),
    1 + (r.v * 20)::int, 1 + (r.v * 50000)::bigint, (r.v * 80000)::bigint, (r.v * 100000)::bigint, (r.v * 100)::bigint,
    (r.v * 50)::bigint, (r.v * 500)::bigint, 0, 1, {SampleMinutes * 60}, 'dbo.seed_proc_' || (st.stmt % 50),
    (st.stmt % 9) * 120, (st.stmt % 9) * 120 + 119, st.text_digest, st.plan_digest
FROM (SELECT g AS i, $1::timestamp + g * interval '{SampleMinutes} minutes' AS ct FROM generate_series(0, {60 / SampleMinutes - 1}) AS g) AS m
CROSS JOIN (VALUES ({ServerA}), ({ServerB})) AS srv(sid)
CROSS JOIN generate_series(0, {StatementsPerSample - 1}) AS k
JOIN seedstmt st ON st.server_id = srv.sid AND st.stmt = ((k * 2) + (EXTRACT(EPOCH FROM m.ct)::bigint / {SampleMinutes * 60})::int) % {StatementsPerServer}
CROSS JOIN LATERAL (SELECT random() + st.stmt * 0 AS v) AS r
WHERE m.ct < $2::timestamp
ORDER BY m.ct, srv.sid, k", connection);
            batch.Parameters.AddWithValue(hour);
            batch.Parameters.AddWithValue(end);
            await batch.ExecuteNonQueryAsync(ct);
        }
    }
}
