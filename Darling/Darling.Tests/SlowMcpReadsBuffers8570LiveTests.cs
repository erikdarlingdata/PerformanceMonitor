/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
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

/* #1776 own-store: this class mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */

/// <summary>
/// #8570: two reads that took four to five seconds on a first call.
/// <para><c>get_top_queries_by_cpu</c>: the statement's second pass, which builds the wide row of each of the 25 winners, joined the
/// winners to a second scan of the whole 24-hour window, so it read every page of the window twice. It now asks for the winners' query
/// hashes through the (server_id, query_hash, collection_time) index. The test bounds the pages the statement reads
/// (<see cref="ExplainBuffers.DataPages(object?)"/>) against the pages one pass over the window reads, and checks the answer for a NULL
/// query hash and for a hash two winners share.</para>
/// <para><c>get_forced_plans</c>: the per-database count of forces in the newest capture built the newest-row-per-force step over every
/// capture row of the window, materializing and sorting all of them to keep a few hundred. It now reads the rows from each database's newest
/// marker on. The pages are the same either way (the window is read once), so the test asserts the statement's shape: no sort and no CTE
/// scan over thousands of rows.</para>
/// <para><c>get_forced_plans</c>, the stats of the forces: each force's rows are bounded below by its own read_from, a join qual, which
/// leaves every chunk up to the window's end in the plan, compressed ones included. The statement also carries the earliest read_from as
/// one constant. The test compresses the chunks before the window and asserts the plan runs none of them, and that each force still
/// counts from its own read_from.</para>
/// </summary>
public sealed class SlowMcpReadsBuffers8570LiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live #8570 buffer tests (they mint their own scratch databases).";
    private const int ServerId = 8570;

    /// <summary>The scratch store with the store's search path. An open connection's own string drops the password, so a data source the
    /// reader opens is built from this one.</summary>
    private static string StoreConnectionString(ScratchPostgres scratch) =>
        new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;

    private static async Task<NpgsqlConnection> OpenStoreAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(StoreConnectionString(scratch));
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, null, ct);
        if (scratch.TimescaleEnabled)
        {
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await using var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection);
            await stop.ExecuteNonQueryAsync(ct);
        }

        await PgTableTuning.ApplyAsync(connection, null, ct);
        return connection;
    }

    private static async Task<long> ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task TopQueries_SecondPass_ProbesTheWinnersRows_AndAnswersTheSame()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);

        /* 120 collections over the last 24 hours, 400 rows each: 3,000 ordinary hashes, one NULL-hash group, and one hash that two host
           objects share. The three big groups are the winners; every ordinary row is under them. */
        var end = LiveClock.AnchoredEnd();
        var start = end.AddHours(-24);
        await ExecuteAsync(connection, @"
INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, creation_time, last_execution_time,
  execution_count, total_worker_time, total_elapsed_time, total_logical_reads, total_logical_writes, total_physical_reads, total_rows, total_spills,
  min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time, min_dop, max_dop, sql_handle, plan_handle,
  delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, delta_physical_reads, delta_rows, delta_spills,
  sample_interval_seconds, host_object_name)
SELECT 880000000 + row_number() OVER (), c.ts::timestamp, " + ServerId + @", 'top-8570', 'db' || (r % 10),
  CASE WHEN r = 0 THEN NULL WHEN r IN (1, 2) THEN '0xshared' ELSE '0x' || md5('q' || r) END,
  '0x' || md5('p' || r), c.ts::timestamp - interval '3 days', c.ts::timestamp - interval '10 seconds',
  1000, 1000000, 2000000, 5000, 10, 20, 100, 0, 10, 100000, 20, 200000, 1, 4, '0x' || md5('s' || r), '0x' || md5('pl' || r),
  5, CASE WHEN r = 0 THEN 9000000 WHEN r = 1 THEN 8000000 WHEN r = 2 THEN 7000000 ELSE 100 + r END, 1000, 10, 1, 1, 10, 0,
  120, CASE WHEN r = 1 THEN 'dbo.a' WHEN r = 2 THEN 'dbo.b' END
FROM generate_series('" + end.ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture) + @"'::timestamp - interval '23 hours', '" + end.ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture) + @"'::timestamp - interval '1 minute', interval '11 minutes 30 seconds') AS c(ts)
CROSS JOIN generate_series(0, 399) AS r", ct);
        var collections = await ScalarLongAsync(connection, $"SELECT count(DISTINCT collection_time) FROM query_stats WHERE server_id = {ServerId}", ct);
        await ExecuteAsync(connection, "VACUUM (ANALYZE) query_stats", ct);

        /* The answer. A row of the NULL-hash group, and each of the two host objects of the shared hash, is summed once. */
        await using var postgres = NpgsqlDataSource.Create(StoreConnectionString(scratch));
        var top = await DarlingDataReader.GetTopQueriesByCpuAsync(postgres, ServerId, start, end, 5, DatabaseFilter.All, cancellationToken: ct);
        Assert.Equal(new[] { collections * 9_000_000, collections * 8_000_000, collections * 7_000_000 }, top.Take(3).Select(r => r.TotalCpuUs).ToArray());
        Assert.Equal(new long?[] { 5 * collections, 5 * collections, 5 * collections }, top.Take(3).Select(r => (long?)r.TotalExecutions).ToArray());
        Assert.Equal(new string?[] { null, "dbo.a", "dbo.b" }, top.Take(3).Select(r => r.HostObjectName).ToArray());

        /* The pages: one pass over the window, read as a plain aggregate with no index to read it by, against the whole statement. */
        await ExecuteAsync(connection, "SET enable_indexscan = off; SET enable_bitmapscan = off; SET max_parallel_workers_per_gather = 0", ct);
        long onePass;
        await using (var reference = new NpgsqlCommand(
            $"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT sum(delta_worker_time), sum(delta_elapsed_time), sum(delta_logical_reads), max(last_execution_time) FROM query_stats WHERE server_id = {ServerId} AND collection_time >= $1 AND collection_time <= $2",
            connection))
        {
            reference.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
            reference.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
            onePass = ExplainBuffers.DataPages(await reference.ExecuteScalarAsync(ct));
        }

        await ExecuteAsync(connection, "RESET enable_indexscan; RESET enable_bitmapscan; RESET max_parallel_workers_per_gather", ct);

        var sql = QueryTagReadJoin.Apply(TopRankings.Apply(DarlingDataReader.TopQueriesSql, TopRanking.Cpu, hourly: false), ServerId, null);
        await using var explain = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, connection);
        explain.Parameters.AddWithValue(ServerId);
        explain.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
        explain.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
        explain.Parameters.AddWithValue(5);
        explain.Parameters.Add(DatabaseFilter.All.Parameter());
        explain.Parameters.AddWithValue(0);
        explain.Parameters.AddWithValue(10);
        explain.Parameters.Add(DatabaseFilter.All.ExcludeParameter());
        var pages = ExplainBuffers.DataPages(await explain.ExecuteScalarAsync(ct));

        /* Measured on this seed and on a 360,000-row window: the old statement read the window twice (73,100 pages against 36,700 for one
           pass), the probes read it once and a few hundred pages more. 1.5 passes sits between. */
        Assert.True(pages < onePass * 1.5, $"the statement read {pages} pages, one pass over the window reads {onePass}");
    }

    /// <summary>The count statement as it was before #11774, kept here only so the seed is shown to hold the defect: $1 server, $2 start, $3 end, $4 database filter, $5 query_id, $6 plan_id.</summary>
    private static readonly string OldCountsSql = $@"
WITH newest AS (
    SELECT database_name, MAX(collection_time) AS newest_capture
    FROM collect.query_store_forced_plans
    WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3{DatabaseFilter.All.Clause("database_name", 4)} AND plan_id IS NULL
    GROUP BY database_name)
SELECT p.database_name, COUNT(DISTINCT p.plan_id)
FROM collect.query_store_forced_plans AS p
JOIN newest AS n ON n.database_name = p.database_name AND p.collection_time >= n.newest_capture
WHERE p.server_id = $1 AND p.collection_time <= $3 AND p.plan_id IS NOT NULL
AND   ($5::bigint IS NULL OR p.query_id = $5) AND ($6::bigint IS NULL OR p.plan_id = $6){DatabaseFilter.All.Clause("p.database_name", 4)}
GROUP BY p.database_name";

    /// <summary>
    /// #8570: the count reads the rows of each database's newest capture, not the whole window twice. #11774: it reads them by the capture times the caller
    /// already found, so a table that holds far more rows before the window than in it costs the count nothing. The seed holds three databases of 20 forces
    /// captured every 6 minutes for a day, and a month of hourly captures before the window; force 99 of db1 was removed halfway through the window.
    /// </summary>
    [Fact]
    public async Task ForcedPlanCounts_ReadOnlyTheRowsOfTheNewestCaptures_WhateverTheTableHoldsBeforeTheWindow()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);

        var end = LiveClock.AnchoredEnd();
        var endText = end.ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture);
        /* Force 99 of db1 was forced for the first 120 captures of the window and then removed, so it is in the window but not in the newest capture and is not counted. */
        await ExecuteAsync(connection, @"
INSERT INTO query_store_forced_plans (collection_id, collection_time, server_id, server_name, database_name, plan_id, query_id, query_plan_hash, plan_forcing_type, force_failure_count)
SELECT 770000000 + row_number() OVER (), c.ts::timestamp, " + ServerId + @", 'forced-8570', 'db' || d, f, d * 1000 + f, '0x' || md5('p' || f), 'MANUAL', 0
FROM generate_series('" + endText + @"'::timestamp - interval '24 hours', '" + endText + @"'::timestamp - interval '1 minute', interval '6 minutes') WITH ORDINALITY AS c(ts, n)
CROSS JOIN generate_series(1, 3) AS d
CROSS JOIN LATERAL (SELECT f FROM generate_series(1, 20) AS f UNION ALL SELECT NULL UNION ALL SELECT 99 WHERE d = 1 AND c.n <= 120) AS x(f)", ct);
        /* A month of hourly captures before the window: rows the count has no use for. */
        await ExecuteAsync(connection, @"
INSERT INTO query_store_forced_plans (collection_id, collection_time, server_id, server_name, database_name, plan_id, query_id, query_plan_hash, plan_forcing_type, force_failure_count)
SELECT 780000000 + row_number() OVER (), c.ts::timestamp, " + ServerId + @", 'forced-8570', 'db' || d, f, d * 1000 + f, '0x' || md5('p' || f), 'MANUAL', 0
FROM generate_series('" + endText + @"'::timestamp - interval '31 days', '" + endText + @"'::timestamp - interval '25 hours', interval '1 hour') AS c(ts)
CROSS JOIN generate_series(1, 3) AS d
CROSS JOIN LATERAL (SELECT f FROM generate_series(1, 20) AS f UNION ALL SELECT NULL) AS x(f)", ct);
        await ExecuteAsync(connection, "VACUUM (ANALYZE) query_store_forced_plans", ct);

        var start = end.AddHours(-24);
        static DateTime Naive(DateTime t) => DateTime.SpecifyKind(t, DateTimeKind.Unspecified);

        var captures = new System.Collections.Generic.List<(string Database, DateTime Newest)>();
        await using (var command = new NpgsqlCommand(DarlingForcedPlanStateReader.CapturesSql(DatabaseFilter.All), connection))
        {
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Naive(start));
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Naive(end));
            command.Parameters.Add(DatabaseFilter.All.Parameter());
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
                captures.Add((reader.GetString(0), reader.GetDateTime(1)));
        }

        Assert.Equal(3, captures.Count);

        NpgsqlCommand Bind(string text)
        {
            var command = new NpgsqlCommand(text, connection);
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, captures.Select(c => c.Database).ToArray());
            command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Timestamp, captures.Select(c => Naive(c.Newest)).ToArray());
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = DBNull.Value });
            return command;
        }

        NpgsqlCommand BindOld(string text)
        {
            var command = new NpgsqlCommand(text, connection);
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Naive(start));
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Naive(end));
            command.Parameters.Add(DatabaseFilter.All.Parameter());
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = DBNull.Value });
            return command;
        }

        var sql = DarlingForcedPlanStateReader.CountsSql;
        await using (var counts = Bind(sql))
        await using (var reader = await counts.ExecuteReaderAsync(ct))
        {
            var found = new System.Collections.Generic.List<(string, long)>();
            while (await reader.ReadAsync(ct))
                found.Add((reader.GetString(0), reader.GetInt64(1)));
            Assert.Equal(new[] { ("db1", 20L), ("db2", 20L), ("db3", 20L) }, found.OrderBy(f => f.Item1, StringComparer.Ordinal).ToArray());
        }

        async Task<JsonDocument> ExplainAsync(NpgsqlCommand explain)
        {
            await using (explain)
                return JsonDocument.Parse(Convert.ToString(await explain.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture)!);
        }

        using var explained = await ExplainAsync(Bind("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql));
        var pages = ExplainBuffers.DataPages(explained.RootElement[0].GetProperty("Plan"));
        var widest = WidestSortOrCteScan(explained.RootElement[0].GetProperty("Plan"));
        using var explainedOld = await ExplainAsync(BindOld("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + OldCountsSql));
        var oldPages = ExplainBuffers.DataPages(explainedOld.RootElement[0].GetProperty("Plan"));

        /* One pass over every row the table holds for the server, read as a plain aggregate with no index to read it by. */
        await ExecuteAsync(connection, "SET enable_indexscan = off; SET enable_bitmapscan = off; SET max_parallel_workers_per_gather = 0", ct);
        long wholeTable;
        await using (var reference = new NpgsqlCommand(
            $"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT count(DISTINCT plan_id) FROM collect.query_store_forced_plans WHERE server_id = {ServerId}", connection))
            wholeTable = ExplainBuffers.DataPages(await reference.ExecuteScalarAsync(ct));
        await ExecuteAsync(connection, "RESET enable_indexscan; RESET enable_bitmapscan; RESET max_parallel_workers_per_gather", ct);

        /* The seed holds the defect: the statement before #11774 reads about as many pages as the whole table. */
        Assert.True(oldPages * 2 > wholeTable, $"the statement before #11774 read {oldPages} pages of a table of {wholeTable}, so the seed does not show the defect");
        Assert.True(pages * 10 < wholeTable, $"the count read {pages} pages of a table of {wholeTable} (the earlier statement read {oldPages})");
        /* Its largest sort or CTE scan is a few rows, never the capture rows of the window. */
        Assert.True(widest < 1000, $"the statement sorted or scanned a CTE of {widest} rows");
    }

    [Fact]
    public async Task ForcedPlanStats_RunNoChunkBeforeTheEarliestReadFrom_AndCountEachForceFromItsOwn()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);

        var end = LiveClock.AnchoredEnd();
        var start = end.AddHours(-24);
        var recent = end.AddHours(-6);
        var at = end.ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture);

        /* Two forces of db1, query 1 plan 10 and query 2 plan 20, captured with the database's marker every 30 minutes through the window. */
        await ExecuteAsync(connection, @"
INSERT INTO query_store_forced_plans (collection_id, collection_time, server_id, server_name, database_name, plan_id, query_id, query_plan_hash, plan_forcing_type, force_failure_count)
SELECT 660000000 + row_number() OVER (), c.ts, " + ServerId + @", 'stats-8570', 'db1', x.plan_id, x.query_id, '0x' || md5('p' || x.plan_id), 'MANUAL', 0
FROM generate_series('" + at + @"'::timestamp - interval '24 hours', '" + at + @"'::timestamp - interval '1 minute', interval '30 minutes') AS c(ts)
CROSS JOIN (VALUES (10::bigint, 1::bigint), (20, 2), (NULL, NULL)) AS x(plan_id, query_id)", ct);

        /* 96 hours of stats, a snapshot every 15 minutes, each its own interval: 40 queries with plan q * 10 (one execution a snapshot), and
           an earlier plan of each forced query (plan 9 and plan 19, two executions a snapshot). Three days of it are before the window. */
        await ExecuteAsync(connection, @"
INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc,
  runtime_stats_interval_id, first_execution_time, last_execution_time, execution_count, avg_cpu_time_us, avg_duration_us, max_duration_us, replica_role)
SELECT 661000000 + row_number() OVER (), c.ts, " + ServerId + @", 'stats-8570', 'db1', p.query_id, p.plan_id, 'Regular',
  c.n, c.ts - interval '14 minutes', c.ts - interval '30 seconds', p.executions, 100, 200, 300, 'PRIMARY'
FROM (SELECT n, '" + at + @"'::timestamp - interval '1 minute' - n * interval '15 minutes' AS ts FROM generate_series(0, 383) AS n) AS c
CROSS JOIN (SELECT q, q * 10, 1 FROM generate_series(1, 40) AS q UNION ALL SELECT q, q * 10 - 1, 2 FROM generate_series(1, 2) AS q) AS p(query_id, plan_id, executions)", ct);

        var oldChunks = new System.Collections.Generic.List<(string Schema, string Name)>();
        if (scratch.TimescaleEnabled)
        {
            await TimescaleSupport.ApplyCompressionPolicyAsync(connection, null, ct);
            await using var old = new NpgsqlCommand(
                "SELECT chunk_schema, chunk_name FROM timescaledb_information.chunks WHERE hypertable_schema = 'collect' AND hypertable_name = 'query_store_stats' AND range_end <= $1",
                connection);
            old.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
            await using (var reader = await old.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                    oldChunks.Add((reader.GetString(0), reader.GetString(1)));
            }

            Assert.NotEmpty(oldChunks);
            foreach (var (schema, name) in oldChunks)
                await ExecuteAsync(connection, $"SELECT compress_chunk('{schema}.{name}', if_not_compressed => true)", ct);
        }

        await ExecuteAsync(connection, "VACUUM (ANALYZE) query_store_stats", ct);
        await ExecuteAsync(connection, "VACUUM (ANALYZE) query_store_forced_plans", ct);

        /* The answer. Query 1 was forced before the window, so it counts from the window's start: 96 snapshots. Query 2 was forced six hours
           before the end and counts from there, 24 snapshots, though the statement's constant bound is the window's start. */
        await using var postgres = NpgsqlDataSource.Create(StoreConnectionString(scratch));
        var forcedAt = new System.Collections.Generic.Dictionary<(string Database, long PlanId), DateTime>
        {
            [("db1", 10)] = end.AddDays(-4),
            [("db1", 20)] = recent,
        };
        var read = await DarlingForcedPlanStateReader.ReadAsync(postgres, ServerId, DatabaseFilter.All, null, start, end, forcedAt, cancellationToken: ct);
        var byPlan = read.Plans.ToDictionary(p => p.PlanId);
        Assert.Equal(96L, byPlan[10].ForcedExecutions);
        Assert.Equal(new[] { (9L, 192L) }, byPlan[10].OtherPlans.Select(o => (o.PlanId, o.Executions)).ToArray());
        Assert.Equal(24L, byPlan[20].ForcedExecutions);
        Assert.Equal(new[] { (19L, 48L) }, byPlan[20].OtherPlans.Select(o => (o.PlanId, o.Executions)).ToArray());

        if (!scratch.TimescaleEnabled)
            return;

        /* The plan, with the reader's parameters: no chunk that ends before the earliest read_from runs. Measured on this seed and on a
           921,600-row store with three compressed days: the statement without the constant bound decompressed every one of them. */
        static DateTime Naive(DateTime t) => DateTime.SpecifyKind(t, DateTimeKind.Unspecified);
        await using var explain = new NpgsqlCommand("EXPLAIN (ANALYZE, FORMAT JSON) " + DarlingForcedPlanStateReader.StatsSql, connection);
        explain.Parameters.AddWithValue(ServerId);
        explain.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Naive(end));
        explain.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, new[] { "db1", "db1" });
        explain.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Bigint, new[] { 1L, 2L });
        explain.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Bigint, new[] { 10L, 20L });
        explain.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Timestamp, new[] { Naive(end.AddDays(-4)), Naive(recent) });
        explain.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Timestamp, new[] { Naive(start), Naive(recent) });
        explain.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Naive(start));
        using var document = JsonDocument.Parse(Convert.ToString(await explain.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture)!);
        var ran = new System.Collections.Generic.HashSet<string>(StringComparer.Ordinal);
        RelationsRun(document.RootElement[0].GetProperty("Plan"), ran);

        Assert.DoesNotContain(oldChunks, chunk => ran.Contains(chunk.Name));
    }

    private static void RelationsRun(JsonElement plan, System.Collections.Generic.HashSet<string> ran)
    {
        if (plan.TryGetProperty("Relation Name", out var relation) && plan.TryGetProperty("Actual Loops", out var loops) && loops.GetDouble() > 0)
            ran.Add(relation.GetString()!);

        if (plan.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
                RelationsRun(child, ran);
        }
    }

    private static long WidestSortOrCteScan(JsonElement plan)
    {
        var widest = 0L;
        var type = plan.GetProperty("Node Type").GetString();
        if (type is "Sort" or "CTE Scan" or "Incremental Sort")
        {
            widest = (long)(plan.GetProperty("Actual Rows").GetDouble() * plan.GetProperty("Actual Loops").GetDouble());
        }

        if (plan.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
                widest = Math.Max(widest, WidestSortOrCteScan(child));
        }

        return widest;
    }

    private static async Task<long> ScalarLongAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }
}
