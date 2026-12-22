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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch databases through ScratchPostgres and never touches another test's rows. */
/// <summary>
/// #9215 (V291): the corrected hourly Query Store rollup keeps ONE server index, the covering
/// <c>(server_id, bucket DESC) INCLUDE (database_name, execution_count_sum, duration_us_weighted_sum)</c>. A fresh store and an upgraded store both end
/// with it and without the plain <c>(server_id, bucket)</c> group index, a second pass changes nothing, and the 7-day duration trend's rollup arm reads
/// from it.
/// </summary>
public sealed class QueryStoreServerCoveringIndexLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #9215 covering index tests.";
    private const int ServerCount = 8;
    private const int Groups = 100;
    private const int Databases = 20;
    private const long FirstServerId = -921500;

    private sealed record Store(ScratchPostgres Scratch, NpgsqlConnection Connection);

    private static async Task Exec(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<Store> CreateStoreAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        try
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
            Assert.SkipWhen(!timescaleEnabled, "The live #9215 tests need TimescaleDB.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
            await Exec(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            await Exec(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
            return new Store(scratch, connection);
        }
        catch
        {
            await connection.DisposeAsync();
            await scratch.DisposeAsync();
            throw;
        }
    }

    private static async Task<string> MaterializationAsync(NpgsqlConnection c, CancellationToken ct, string view = TimescaleSupport.QueryStoreStatsCorrectedHourlyView)
    {
        await using var command = new NpgsqlCommand(
            @"SELECT format('%I.%I', materialization_hypertable_schema, materialization_hypertable_name)
              FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect' AND view_name = $1", c);
        command.Parameters.AddWithValue(view);
        return (string)(await command.ExecuteScalarAsync(ct))!;
    }

    /// <summary>The hypertable-level indexes on the materialization, by name, with their key and included column counts.</summary>
    private static async Task<List<(string Name, int Keys, int Total, string FirstKey)>> HypertableIndexesAsync(NpgsqlConnection c, string materialization, CancellationToken ct)
    {
        var rows = new List<(string, int, int, string)>();
        await using var command = new NpgsqlCommand(
            @"SELECT ic.relname, i.indnkeyatts::int, i.indnatts::int, a.attname
              FROM pg_index i
              JOIN pg_class ic ON ic.oid = i.indexrelid
              JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
              WHERE i.indrelid = $1::regclass
              ORDER BY ic.relname", c);
        command.Parameters.AddWithValue(materialization);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add((reader.GetString(0), reader.GetInt32(1), reader.GetInt32(2), reader.GetString(3)));
        }

        return rows;
    }

    /// <summary>The covering server index is there, once, and no plain (server_id, bucket) index is.</summary>
    private static async Task AssertEndStateAsync(NpgsqlConnection c, CancellationToken ct, string when)
    {
        var materialization = await MaterializationAsync(c, ct);
        var indexes = await HypertableIndexesAsync(c, materialization, ct);
        var covering = indexes.Where(i => i.Name == TimescaleSupport.QueryStoreCorrectedHourlyServerCoveringIndexName).ToList();
        Assert.True(covering.Count == 1, $"{when}: the covering server index must exist once, indexes are {string.Join(", ", indexes.Select(i => i.Name))}");
        Assert.True(covering[0].Total > covering[0].Keys, $"{when}: the server index must carry included columns");
        Assert.Equal("server_id", covering[0].FirstKey);
        Assert.True(
            indexes.All(i => !(i.FirstKey == "server_id" && i.Total == 2)),
            $"{when}: the plain (server_id, bucket) index must be gone, indexes are {string.Join(", ", indexes.Select(i => i.Name))}");
        Assert.Contains(indexes, i => i.FirstKey == "server_name" && i.Total == 2);
    }

    /// <summary>Every index on the materialization and its chunks with the file it lives in: a rebuilt, dropped or created index changes this.</summary>
    private static async Task<List<string>> IndexFilesAsync(NpgsqlConnection c, CancellationToken ct)
    {
        var rows = new List<string>();
        await using var command = new NpgsqlCommand(
            @"SELECT ic.relname || ':' || ic.oid || ':' || ic.relfilenode
              FROM pg_index i JOIN pg_class ic ON ic.oid = i.indexrelid JOIN pg_class t ON t.oid = i.indrelid
              WHERE t.relname LIKE '_materialized_hypertable_%' OR t.relname LIKE '_hyper_%'
              ORDER BY 1", c);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(reader.GetString(0));
        }

        return rows;
    }

    /// <summary>The state of a store before V291: the covering server index gone and V152's plain (server_id, bucket DESC) index in its place.</summary>
    private static async Task DowngradeToPlainAsync(NpgsqlConnection c, CancellationToken ct)
    {
        var materialization = await MaterializationAsync(c, ct);
        await Exec(c, $"DROP INDEX IF EXISTS {materialization.Split('.')[0]}.{TimescaleSupport.QueryStoreCorrectedHourlyServerCoveringIndexName}", ct);
        await Exec(c, $"CREATE INDEX ON {materialization} (server_id, bucket DESC)", ct);
        var indexes = await HypertableIndexesAsync(c, materialization, ct);
        Assert.DoesNotContain(indexes, i => i.Name == TimescaleSupport.QueryStoreCorrectedHourlyServerCoveringIndexName);
        Assert.Contains(indexes, i => i.FirstKey == "server_id" && i.Total == 2);
    }

    private static async Task RunInTransactionAsync(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var tx = await c.BeginTransactionAsync(ct);
        await Exec(c, sql, ct);
        await tx.CommitAsync(ct);
    }

    /// <summary>A fresh store ends with the covering server index and without the plain one, and a second convergence pass changes no index.</summary>
    [Fact]
    public async Task AFreshStore_HasTheCoveringServerIndexAndNoPlainOne_AndASecondPassChangesNothing()
    {
        var ct = TestContext.Current.CancellationToken;
        var store = await CreateStoreAsync(ct);
        await using var scratch = store.Scratch;
        await using var c = store.Connection;
        var bodySucceeded = false;
        try
        {
            await AssertEndStateAsync(c, ct, "fresh store");
            var before = await IndexFilesAsync(c, ct);

            var convergence = TimescaleSupport.QueryStoreRollupKeptIndexesSql[TimescaleSupport.QueryStoreStatsCorrectedHourlyView];
            await RunInTransactionAsync(c, convergence, ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(c, null, ct);

            await AssertEndStateAsync(c, ct, "second pass");
            Assert.Equal(before, await IndexFilesAsync(c, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>V291 on a store with the plain index: the covering index is built, the plain one dropped, and a second run changes no index. The
    /// convergence pass reaches the same state from a store that has both (an older build put the plain one back).</summary>
    [Fact]
    public async Task TheMigration_BuildsTheCoveringIndex_DropsThePlainOne_AndRunsTwice()
    {
        var ct = TestContext.Current.CancellationToken;
        var store = await CreateStoreAsync(ct);
        await using var scratch = store.Scratch;
        await using var c = store.Connection;
        var bodySucceeded = false;
        try
        {
            var v291 = PgMigrations.Scripts.Single(m => m.Version == 291);
            Assert.Equal(291, v291.Version);

            await DowngradeToPlainAsync(c, ct);
            await RunInTransactionAsync(c, v291.Sql, ct);
            await AssertEndStateAsync(c, ct, "after V291");
            var afterFirst = await IndexFilesAsync(c, ct);

            await RunInTransactionAsync(c, v291.Sql, ct);
            await AssertEndStateAsync(c, ct, "after V291 twice");
            Assert.Equal(afterFirst, await IndexFilesAsync(c, ct));

            /* An older build's convergence pass built the plain index again beside the covering one: the current pass drops it and leaves the covering index alone. */
            var materialization = await MaterializationAsync(c, ct);
            await Exec(c, $"CREATE INDEX ON {materialization} (server_id, bucket DESC)", ct);
            var coveringBefore = (await IndexFilesAsync(c, ct)).Where(i => i.Contains(TimescaleSupport.QueryStoreCorrectedHourlyServerCoveringIndexName)).ToList();
            var convergence = TimescaleSupport.QueryStoreRollupKeptIndexesSql[TimescaleSupport.QueryStoreStatsCorrectedHourlyView];
            await RunInTransactionAsync(c, convergence, ct);
            await AssertEndStateAsync(c, ct, "convergence over both indexes");
            Assert.Equal(coveringBefore, (await IndexFilesAsync(c, ct)).Where(i => i.Contains(TimescaleSupport.QueryStoreCorrectedHourlyServerCoveringIndexName)).ToList());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    private static string Utc(DateTime t) => t.ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture);

    private static async Task SeedAsync(NpgsqlConnection c, DateTime from, DateTime to, CancellationToken ct)
    {
        for (var i = 1; i <= ServerCount; i++)
        {
            await DarlingMcpTestData.RegisterServerAsync(c, (int)FirstServerId - i, "c9215-" + i, ct);
        }

        await Exec(c, $@"INSERT INTO collect.query_store_stats
              (collection_id, collection_time, server_id, server_name, database_name, module_name, query_hash, query_id, plan_id, execution_type_desc, replica_role,
               runtime_stats_interval_id, interval_start_time_utc, first_execution_time, execution_count, avg_duration_us, avg_cpu_time_us, max_duration_us, max_cpu_time_us, interval_end_time_utc)
            SELECT 900000000::bigint + row_number() OVER (), h.ts + interval '10 minutes', {FirstServerId} - s, 'c9215-' || s, 'db' || (g % {Databases}), 'dbo.P',
              '0x' || g, g, g, 'Regular', 'PRIMARY', g, h.ts, h.ts, 1 + (extract(hour FROM h.ts))::int % 5, 2000 + g, 1000 + g, 900, 400, h.ts + interval '1 hour'
            FROM generate_series(TIMESTAMP '{Utc(from)}', TIMESTAMP '{Utc(to)}', interval '1 hour') AS h(ts)
            CROSS JOIN generate_series(1, {ServerCount}) s CROSS JOIN generate_series(1, {Groups}) g", ct);
    }

    private static async Task RefreshAsync(NpgsqlConnection c, DateTime from, DateTime to, CancellationToken ct)
    {
        foreach (var view in new[] { TimescaleSupport.QueryStoreStatsIntervalHourlyView, TimescaleSupport.QueryStoreStatsCorrectedHourlyView })
        {
            await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", c);
            refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
            refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(to, DateTimeKind.Unspecified));
            await refresh.ExecuteNonQueryAsync(ct);
        }
    }

    /// <summary>Every index name an Index Scan, Index Only Scan or Bitmap Index Scan node of the plan reads, with its node type.</summary>
    private static void CollectIndexReads(JsonElement plan, List<(string NodeType, string IndexName)> reads)
    {
        if (plan.TryGetProperty("Index Name", out var name) && plan.TryGetProperty("Node Type", out var type))
        {
            reads.Add((type.GetString()!, name.GetString()!));
        }

        if (plan.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                CollectIndexReads(child, reads);
            }
        }
    }

    /// <summary>One chunk of the materialization with the pages the planner prices its index-only scans by.</summary>
    private sealed record ChunkPages(string Name, int Pages, int AllVisible);

    /// <summary>#11701: the pages and all-visible pages of every chunk of the materialization, the two numbers the planner turns into the share of an
    /// index-only scan's rows that still cost a heap fetch.</summary>
    private static async Task<List<ChunkPages>> ChunkPagesAsync(NpgsqlConnection c, string materialization, CancellationToken ct)
    {
        var rows = new List<ChunkPages>();
        await using var command = new NpgsqlCommand(
            @"SELECT ch.relname, ch.relpages, ch.relallvisible
              FROM pg_inherits i JOIN pg_class ch ON ch.oid = i.inhrelid
              WHERE i.inhparent = $1::regclass
              ORDER BY ch.relname", c);
        command.Parameters.AddWithValue(materialization);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new ChunkPages(reader.GetString(0), reader.GetInt32(1), reader.GetInt32(2)));
        }

        return rows;
    }

    /// <summary>#11701: the sessions of this database that hold a snapshot, autovacuum and TimescaleDB workers included, for the message of a failed
    /// visibility precondition.</summary>
    private static async Task<string> SnapshotHoldersAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            @"SELECT coalesce(string_agg(format('%s %s xmin %s %s', backend_type, state, backend_xmin, left(query, 40)), '; '), 'none')
              FROM pg_stat_activity
              WHERE datname = current_database() AND pid <> pg_backend_pid() AND backend_xmin IS NOT NULL", c);
        return (string)(await command.ExecuteScalarAsync(ct))!;
    }

    private const string AutovacuumOff = "autovacuum_enabled = false, toast.autovacuum_enabled = false";

    /// <summary>
    /// #11701: <c>ALTER TABLE ... SET (autovacuum_enabled = false, toast.autovacuum_enabled = false)</c> on the raw Query Store table and on the two
    /// materialization hypertables the refresh writes, before the seed, so no autovacuum worker starts over them (the shape of
    /// <c>CatchAllEstimateChecks.DisableAutovacuumOnCatchAllRelationsAsync</c>, #9707). A worker's snapshot takes the cluster's oldest running
    /// transaction id, which a test running beside this one in another database can hold back, so a worker alive when the VACUUM computes its horizon
    /// keeps the pages of the seed from being marked all-visible.
    /// </summary>
    private static async Task DisableAutovacuumOnTheSeededTablesAsync(NpgsqlConnection c, CancellationToken ct)
    {
        var tables = new[]
        {
            "collect.query_store_stats",
            await MaterializationAsync(c, ct, TimescaleSupport.QueryStoreStatsIntervalHourlyView),
            await MaterializationAsync(c, ct),
        };
        foreach (var table in tables)
        {
            await Exec(c, $"ALTER TABLE {table} SET ({AutovacuumOff})", ct);
        }
    }

    /// <summary>
    /// #11701: VACUUM marks a page all-visible only when no session of the database holds a snapshot older than the page's rows and every row carries its
    /// inserter's committed hint bit. Autovacuum is off on the seeded tables (<see cref="DisableAutovacuumOnTheSeededTablesAsync"/>), so no worker starts,
    /// and the cancel below ends a non-client backend of the database that started before that setting. The second thing the test can remove is a commit in
    /// the inserter's commit-log group (32 consecutive transaction ids) that returned before its WAL was flushed, which PostgreSQL treats as not committed
    /// for hint bits until the WAL writer flushes it: the product's own <see cref="QueryStoreIntervalFloorWarmUp.FlushWalAsync"/> flushes the WAL past
    /// the group, and then one VACUUM runs. With the pages not all-visible the planner prices the covering index's index-only scan at one heap fetch per
    /// row, so the caller checks the visibility map as its own precondition before the plan assertion, and plans the read at the store's
    /// <c>random_page_cost</c> (<see cref="DarlingManagedPostgres.RandomPageCostValue"/>, where CI's test cluster runs at the stock 4).
    /// </summary>
    private static async Task VacuumTheMaterializationAsync(ScratchPostgres scratch, NpgsqlConnection c, string materialization, CancellationToken ct)
    {
        await Exec(c, "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND backend_type <> 'client backend' AND pid <> pg_backend_pid()", ct);
        await using (var source = NpgsqlDataSource.Create(scratch.ConnectionString))
        {
            await QueryStoreIntervalFloorWarmUp.FlushWalAsync(source, null, ct);
        }

        await LiveVisibilityMap.VacuumUntilAllVisibleAsync(c, materialization, ct);
    }

    /// <summary>The 7-day duration trend's rollup arm, on a seeded store with the covering index, reads one server's rows from that index and answers from it
    /// alone (an Index Only Scan). On the plain index it went to the heap once per row, or read the whole hash index and filtered by server. The test sets the
    /// inputs the plan depends on besides the index (#11701): autovacuum is off on the seeded tables, the seed's commits are flushed and its commit-log group
    /// is closed before the VACUUM, the visibility map of every chunk is checked as a precondition apart from the plan assertion, and the session plans at
    /// the store's <c>random_page_cost</c>.</summary>
    [Fact]
    public async Task TheSevenDayTrendRollupArm_ReadsFromTheCoveringServerIndex()
    {
        var ct = TestContext.Current.CancellationToken;
        var store = await CreateStoreAsync(ct);
        await using var scratch = store.Scratch;
        await using var c = store.Connection;
        var bodySucceeded = false;
        try
        {
            await Exec(c, "SET synchronous_commit = on", ct);
            var now = LiveClock.Now();
            var end = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);
            var start = end.AddDays(-7);
            await DisableAutovacuumOnTheSeededTablesAsync(c, ct);
            await SeedAsync(c, start, end.AddHours(-1), ct);
            await RefreshAsync(c, start.Date.AddDays(-1), end, ct);
            var materialization = await MaterializationAsync(c, ct);
            await VacuumTheMaterializationAsync(scratch, c, materialization, ct);

            /* The precondition, reported on its own: every page of every chunk is all-visible, so the plan below says only whether the covering index can answer
               the arm without the heap. */
            var chunks = await ChunkPagesAsync(c, materialization, ct);
            Assert.True(chunks.Count > 0 && chunks.All(ch => ch.Pages > 0), $"precondition: the materialization must hold rows in pages, chunks are {string.Join(", ", chunks.Select(ch => ch.Name + " " + ch.Pages + " pages"))}");
            Assert.True(
                chunks.All(ch => ch.AllVisible == ch.Pages),
                $"precondition (visibility map): every materialization page must be all-visible after the VACUUM, chunks are {string.Join(", ", chunks.Select(ch => ch.Name + " " + ch.AllVisible + " of " + ch.Pages))}, sessions holding a snapshot: {await SnapshotHoldersAsync(c, ct)}");

            /* The store this read serves runs at DarlingManagedPostgres.RandomPageCostValue (the managed conf renders it), CI's test cluster at the stock 4:
               the session plans the read as the product's store does. */
            await Exec(c, $"SET random_page_cost = {DarlingManagedPostgres.RandomPageCostValue}", ct);
            await using var command = new NpgsqlCommand(
                "EXPLAIN (FORMAT JSON) " + QueryStoreTrendRouting.BuildRollupTrendSql(withDatabaseFilter: true), c);
            command.Parameters.AddWithValue(NpgsqlDbType.Integer, (int)FirstServerId - 1);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, start);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end.AddHours(-1));
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value });
            var json = (string)(await command.ExecuteScalarAsync(ct))!;

            using var document = JsonDocument.Parse(json);
            var reads = new List<(string NodeType, string IndexName)>();
            CollectIndexReads(document.RootElement[0].GetProperty("Plan"), reads);
            TestContext.Current.SendDiagnosticMessage("index reads: " + string.Join("; ", reads.Select(r => r.NodeType + " " + r.IndexName).Distinct()));
            Assert.Contains(reads, r => r.NodeType == "Index Only Scan" && r.IndexName.EndsWith(TimescaleSupport.QueryStoreCorrectedHourlyServerCoveringIndexName, StringComparison.Ordinal));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }
}
