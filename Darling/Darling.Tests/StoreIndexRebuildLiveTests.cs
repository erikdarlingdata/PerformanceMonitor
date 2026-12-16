/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every test mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */

/// <summary>
/// #11499 on a real store: the hourly host rollup's unique index, bloated by deleting most of its rows and vacuuming (the shape the builder's
/// delete and insert of an hour leaves), is rebuilt in place when the estimate clears the threshold, and an index under it is left alone. An invalid
/// <c>_ccnew</c> index a failed concurrent build left on a listed table is dropped by the next pass, and an invalid index with another name is not.
/// </summary>
public sealed class StoreIndexRebuildLiveTests
{
    private const string Table = "collect.query_stats_host_hourly";
    private const string Index = "collect.ux_query_stats_host_hourly";

    /// <summary>The test threshold: the bloat the test builds is several times this, and the unbloated index is far under it.</summary>
    private const long TestThresholdBytes = 1024 * 1024;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task ABloatedListedIndex_IsRebuiltInPlace_SmallerAndWithTheSameDefinition()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the index rebuild live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            await BloatTheIndexAsync(connection, ct);

            var sizeBefore = await SizeAsync(connection, ct);
            var oidBefore = await ScalarAsync(connection, $"SELECT '{Index}'::regclass::oid::bigint", ct);
            var definitionBefore = await ScalarAsync(connection, $"SELECT pg_get_indexdef('{Index}'::regclass)", ct);
            Assert.True(sizeBefore > 4 * TestThresholdBytes, $"the loop should leave a bloated index, it holds {sizeBefore} bytes");

            var result = await StoreIndexRebuild.RunAsync(dataSource, NullLogger.Instance, TestThresholdBytes, ct);

            Assert.Equal(1, result.Rebuilt);
            Assert.Equal(0, result.Failed);
            var sizeAfter = await SizeAsync(connection, ct);
            Assert.True(sizeAfter < sizeBefore / 2, $"the rebuild should return the dead space: {sizeBefore} bytes before, {sizeAfter} after");
            Assert.Equal(sizeBefore, result.BytesBefore);
            Assert.Equal(sizeAfter, result.BytesAfter);
            Assert.NotEqual(oidBefore, await ScalarAsync(connection, $"SELECT '{Index}'::regclass::oid::bigint", ct));
            Assert.Equal(definitionBefore, await ScalarAsync(connection, $"SELECT pg_get_indexdef('{Index}'::regclass)", ct));
            Assert.Equal("0", await ScalarAsync(connection, $"SELECT count(*) FROM pg_index WHERE indrelid = '{Table}'::regclass AND NOT indisvalid", ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task ABloatedListedIndex_UnderTheThreshold_IsLeftAlone()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the index rebuild live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            await BloatTheIndexAsync(connection, ct);

            var sizeBefore = await SizeAsync(connection, ct);
            var oidBefore = await ScalarAsync(connection, $"SELECT '{Index}'::regclass::oid::bigint", ct);

            var result = await StoreIndexRebuild.RunAsync(dataSource, NullLogger.Instance, StoreIndexRebuild.RebuildThresholdBytes, ct);

            Assert.Equal(0, result.Rebuilt);
            Assert.Equal(0, result.Failed);
            Assert.Equal(sizeBefore, await SizeAsync(connection, ct));
            Assert.Equal(oidBefore, await ScalarAsync(connection, $"SELECT '{Index}'::regclass::oid::bigint", ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* #11499: REINDEX CONCURRENTLY waits for older transactions (a lock on the table, then an older snapshot) before and after its build. A
       lock_timeout shorter than such a transaction fails the statement with 55P03 after the new index is built, so the rebuild never swaps on a store
       that always has a transaction a few seconds old. The holder here keeps both waits busy for longer than the old five second bound, and the rebuild
       has to wait it out and finish. */
    [Fact]
    public async Task ABloatedListedIndex_IsRebuilt_WhenAnOlderTransactionHoldsTheTableForLongerThanFiveSeconds()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the index rebuild live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var holder = new NpgsqlConnection(scratch.ConnectionString);
        await holder.OpenAsync(ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            await BloatTheIndexAsync(connection, ct);
            var oidBefore = await ScalarAsync(connection, $"SELECT '{Index}'::regclass::oid::bigint", ct);

            await using var older = await holder.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
            await ExecAsync(holder, $"LOCK TABLE {Table} IN ROW EXCLUSIVE MODE", ct);
            await ExecAsync(holder, $"SELECT count(*) FROM {Table}", ct);

            var rebuild = Task.Run(() => StoreIndexRebuild.RunAsync(dataSource, NullLogger.Instance, TestThresholdBytes, ct), ct);
            await Task.Delay(TimeSpan.FromSeconds(8), ct);
            Assert.False(rebuild.IsCompleted, "the rebuild should still be waiting for the older transaction");
            await older.CommitAsync(ct);
            var result = await rebuild;

            Assert.Equal(1, result.Rebuilt);
            Assert.Equal(0, result.Failed);
            Assert.NotEqual(oidBefore, await ScalarAsync(connection, $"SELECT '{Index}'::regclass::oid::bigint", ct));
            Assert.Equal("0", await ScalarAsync(connection, $"SELECT count(*) FROM pg_index WHERE indrelid = '{Table}'::regclass AND NOT indisvalid", ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AnInvalidCcnewOrCcoldIndexOnAListedTable_IsDroppedByTheNextPass_AndAnotherInvalidIndexIsNot()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the index rebuild live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            await ExecAsync(connection,
                $"INSERT INTO {Table} (server_id, bucket, database_name, query_hash, host_object_name) VALUES (1, '2026-11-01 10:00', 'a', '0x1', NULL), (1, '2026-11-01 11:00', 'a', '0x2', NULL)", ct);

            /* A unique concurrent build over a column that repeats fails, and the failed build leaves its index behind, invalid. */
            await LeaveAnInvalidIndexAsync(connection, "ux_query_stats_host_hourly_ccnew", ct);
            /* A rebuild that fails after the swap leaves the original index behind under this name, invalid. */
            await LeaveAnInvalidIndexAsync(connection, "ux_query_stats_host_hourly_ccold", ct);
            await LeaveAnInvalidIndexAsync(connection, "ux_query_stats_host_hourly_wide", ct);
            Assert.Equal("1", await ScalarAsync(connection, "SELECT count(*) FROM pg_index WHERE NOT indisvalid AND indexrelid = 'collect.ux_query_stats_host_hourly_ccnew'::regclass", ct));
            Assert.Equal("1", await ScalarAsync(connection, "SELECT count(*) FROM pg_index WHERE NOT indisvalid AND indexrelid = 'collect.ux_query_stats_host_hourly_ccold'::regclass", ct));

            var result = await StoreIndexRebuild.RunAsync(dataSource, NullLogger.Instance, StoreIndexRebuild.RebuildThresholdBytes, ct);

            Assert.Equal(2, result.Dropped);
            Assert.Null(await ScalarOrNullAsync(connection, "SELECT to_regclass('collect.ux_query_stats_host_hourly_ccnew')::text", ct));
            Assert.Null(await ScalarOrNullAsync(connection, "SELECT to_regclass('collect.ux_query_stats_host_hourly_ccold')::text", ct));
            Assert.NotNull(await ScalarOrNullAsync(connection, "SELECT to_regclass('collect.ux_query_stats_host_hourly_wide')::text", ct));
            Assert.Equal("1", await ScalarAsync(connection, $"SELECT count(*) FROM pg_index WHERE indexrelid = '{Index}'::regclass AND indisvalid", ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #11499 field check: the clutter plan rollup, the slicer rollup and the plan map were bloated by their writers and no list named them. Each one,
    /// bloated the way its writes bloat it (rows inserted, most deleted, vacuumed), is rebuilt in place by a pass that is given no target list.
    /// </summary>
    [Theory]
    [InlineData("query_store_clutter_plan_hourly", "ux_query_store_clutter_plan_hourly")]
    [InlineData("query_store_slicer_hourly", "ux_query_store_slicer_hourly")]
    [InlineData("query_store_plan_map", "query_store_plan_map_pkey")]
    public async Task ABloatedIndexOfTheQueryStoreRollupsAndThePlanMap_IsRebuiltByTheDefaultList(string table, string index)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the index rebuild live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            var qualifiedTable = "collect." + table;
            var qualifiedIndex = "collect." + index;
            await ExecAsync(connection, SeedSql(table), ct);
            await ExecAsync(connection, $"DELETE FROM {qualifiedTable} WHERE substr(md5(" + (table == "query_store_plan_map" ? "plan_id" : "query_id") + "::text), 1, 1) <> '0'", ct);
            await ExecAsync(connection, $"VACUUM {qualifiedTable}", ct);
            await ExecAsync(connection, $"ANALYZE {qualifiedTable}", ct);

            var sizeBefore = Convert.ToInt64(await ScalarAsync(connection, $"SELECT pg_relation_size('{qualifiedIndex}'::regclass)", ct), CultureInfo.InvariantCulture);
            var definitionBefore = await ScalarAsync(connection, $"SELECT pg_get_indexdef('{qualifiedIndex}'::regclass)", ct);
            Assert.True(sizeBefore > 4 * TestThresholdBytes, $"the loop should leave a bloated index, it holds {sizeBefore} bytes");

            var result = await StoreIndexRebuild.RunAsync(dataSource, NullLogger.Instance, TestThresholdBytes, ct);

            Assert.Equal(1, result.Rebuilt);
            Assert.Equal(0, result.Failed);
            var sizeAfter = Convert.ToInt64(await ScalarAsync(connection, $"SELECT pg_relation_size('{qualifiedIndex}'::regclass)", ct), CultureInfo.InvariantCulture);
            Assert.True(sizeAfter < sizeBefore / 2, $"the rebuild should return the dead space: {sizeBefore} bytes before, {sizeAfter} after");
            Assert.Equal(definitionBefore, await ScalarAsync(connection, $"SELECT pg_get_indexdef('{qualifiedIndex}'::regclass)", ct));
            Assert.Equal("0", await ScalarAsync(connection, $"SELECT count(*) FROM pg_index WHERE indrelid = '{qualifiedTable}'::regclass AND NOT indisvalid", ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #11499 field check: the step row's detail names the rebuilt index with its bytes before and after, the leftover the pass dropped, and a failure,
    /// and stays under the length the step row keeps.
    /// </summary>
    [Fact]
    public async Task ThePassResult_NamesTheRebuiltIndexWithItsBytes_TheDroppedLeftover_AndTheFailure()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the index rebuild live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            await BloatTheIndexAsync(connection, ct);
            await LeaveAnInvalidIndexAsync(connection, "ux_query_stats_host_hourly_ccnew", ct);
            var sizeBefore = await SizeAsync(connection, ct);

            var result = await StoreIndexRebuild.RunAsync(dataSource, NullLogger.Instance, TestThresholdBytes, ct);
            var sizeAfter = await SizeAsync(connection, ct);

            Assert.Equal(1, result.Rebuilt);
            Assert.Equal(1, result.Dropped);
            Assert.NotNull(result.Detail);
            Assert.Contains($"rebuilt ux_query_stats_host_hourly {sizeBefore}->{sizeAfter}", result.Detail, StringComparison.Ordinal);
            Assert.Contains("dropped ux_query_stats_host_hourly_ccnew", result.Detail, StringComparison.Ordinal);
            Assert.DoesNotContain("failed", result.Detail, StringComparison.Ordinal);
            Assert.True(result.Detail.Length <= StorePassSteps.MaxDetailLength, $"the detail is {result.Detail.Length} characters");
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #11499: a partitioned listed index (plan_regression_daily's unique index) is rebuilt leaf by leaf. Two day partitions with a bloated leaf index
    /// each are rebuilt one at a time, the detail names each leaf, and the parent index (which REINDEX CONCURRENTLY refuses) never fails the pass.
    /// </summary>
    [Fact]
    public async Task ABloatedLeafIndexOfThePartitionedDailyTable_IsRebuiltLeafByLeaf_AndTheParentIsNotSentToReindex()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the index rebuild live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            await MakeTwoBloatedDayLeavesAsync(connection, 200000, 200000, ct);
            var leaves = await LeafIndexesAsync(connection, ct);
            Assert.Equal(2, leaves.Count);
            var sizesBefore = new System.Collections.Generic.Dictionary<string, long>();
            foreach (var leaf in leaves)
            {
                sizesBefore[leaf] = await LeafSizeAsync(connection, leaf, ct);
                Assert.True(sizesBefore[leaf] > 4 * TestThresholdBytes, $"the loop should leave a bloated leaf index, {leaf} holds {sizesBefore[leaf]} bytes");
            }

            var result = await StoreIndexRebuild.RunAsync(dataSource, NullLogger.Instance, TestThresholdBytes, ct);

            Assert.Equal(2, result.Rebuilt);
            Assert.Equal(0, result.Failed);
            Assert.NotNull(result.Detail);
            foreach (var leaf in leaves)
            {
                var after = await LeafSizeAsync(connection, leaf, ct);
                Assert.True(after < sizesBefore[leaf] / 2, $"{leaf} should give the dead space back: {sizesBefore[leaf]} bytes before, {after} after");
                Assert.Contains($"{leaf} {sizesBefore[leaf]}->{after}", result.Detail, StringComparison.Ordinal);
            }

            /* The rebuilt leaves are still the parent index's leaves, valid. */
            Assert.Equal(leaves, await LeafIndexesAsync(connection, ct));
            Assert.Equal("0", await ScalarAsync(connection, "SELECT count(*) FROM pg_index WHERE indrelid IN (SELECT relid FROM pg_partition_tree('collect.plan_regression_daily'::regclass)) AND NOT indisvalid", ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #11499: retention drops an expired day partition on its own clock. A leaf dropped after the pass resolved its leaves is logged and skipped,
    /// the other leaf is still rebuilt and the pass counts no failure. The drop lands while the pass waits on an older transaction in the first leaf's
    /// rebuild, so the second leaf is gone by the time its turn comes.
    /// </summary>
    [Fact]
    public async Task ALeafDroppedAfterTheResolve_IsLoggedAndSkipped_AndThePassRebuildsTheOtherLeaf()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the index rebuild live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var holder = new NpgsqlConnection(scratch.ConnectionString);
        await holder.OpenAsync(ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var logger = new CapturingTestLogger();

        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            /* The first day holds more rows, so its leaf has the larger estimate and is rebuilt first. */
            await MakeTwoBloatedDayLeavesAsync(connection, 200000, 100000, ct);
            Assert.Equal(2, (await LeafIndexesAsync(connection, ct)).Count);

            await using var older = await holder.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
            await ExecAsync(holder, "LOCK TABLE collect.plan_regression_daily_d1 IN ROW EXCLUSIVE MODE", ct);
            await ExecAsync(holder, "SELECT count(*) FROM collect.plan_regression_daily_d1", ct);

            var rebuild = Task.Run(() => StoreIndexRebuild.RunAsync(dataSource, logger, TestThresholdBytes, ct), ct);
            while (await ScalarAsync(connection, "SELECT count(*) FROM pg_stat_activity WHERE query LIKE 'REINDEX INDEX CONCURRENTLY%' AND wait_event_type = 'Lock'", ct) == "0")
            {
                Assert.False(rebuild.IsCompleted, "the rebuild should be waiting on the older transaction in the first leaf");
                await Task.Delay(100, ct);
            }

            await ExecAsync(connection, "DROP TABLE collect.plan_regression_daily_d2", ct);
            await older.CommitAsync(ct);
            var result = await rebuild;

            Assert.Equal(1, result.Rebuilt);
            Assert.Equal(0, result.Failed);
            Assert.Contains("no longer exists", logger.Joined, StringComparison.Ordinal);
            Assert.DoesNotContain("could not be rebuilt", logger.Joined, StringComparison.Ordinal);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>The detail is cut to its budget with the count of what it left out, and is null when the pass did nothing.</summary>
    [Fact]
    public void TheDetail_IsNullWhenThePassDidNothing_AndIsBoundedWithAMoreCountWhenThereAreManyItems()
    {
        Assert.Null(StoreIndexRebuild.FormatDetail([], [], []));

        var many = Enumerable.Range(0, 40).Select(i => $"ux_query_store_clutter_plan_hourly_{i:D3} 1234567890->1234567").ToArray();
        var detail = StoreIndexRebuild.FormatDetail(["ix_failed"], ["ux_dropped_ccnew"], many);

        Assert.NotNull(detail);
        Assert.True(detail.Length <= StorePassSteps.MaxDetailLength, $"the detail is {detail.Length} characters");
        Assert.StartsWith("failed ix_failed; dropped ux_dropped_ccnew; rebuilt ux_query_store_clutter_plan_hourly_000 1234567890->1234567", detail, StringComparison.Ordinal);
        Assert.Matches(@"\(\+\d+ more\)$", detail);
    }

    /// <summary>
    /// #11499: an index whose last recorded rebuild left it at a size it has not grown past by the threshold is not rebuilt again, though the
    /// estimate still says the threshold would come back. The step row's detail is where the pass reads that size.
    /// </summary>
    [Fact]
    public async Task AnIndexRebuiltBeforeAndNotGrownPastItsFloorByTheThreshold_IsNotRebuiltAgain()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the index rebuild live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            await BloatTheIndexAsync(connection, ct);
            var size = await SizeAsync(connection, ct);
            var oidBefore = await ScalarAsync(connection, $"SELECT '{Index}'::regclass::oid::bigint", ct);
            Assert.True(size > 4 * TestThresholdBytes, $"the loop should leave a bloated index, it holds {size} bytes");

            /* The last rebuild left the index 100 KB under today's size: it has grown by less than the threshold since. The older row's floor would
               rebuild it, so the newest row has to win. */
            await RecordARebuildAsync(connection, $"rebuilt ux_query_stats_host_hourly {size * 3}->{size / 4}", DateTime.UtcNow.AddHours(-10), ct);
            await RecordARebuildAsync(connection, $"rebuilt ux_query_stats_host_hourly {size * 3}->{size - 100 * 1024}", DateTime.UtcNow.AddHours(-5), ct);

            var result = await StoreIndexRebuild.RunAsync(dataSource, NullLogger.Instance, TestThresholdBytes, ct);

            Assert.Equal(0, result.Rebuilt);
            Assert.Equal(0, result.Failed);
            Assert.Equal(size, await SizeAsync(connection, ct));
            Assert.Equal(oidBefore, await ScalarAsync(connection, $"SELECT '{Index}'::regclass::oid::bigint", ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #11499: a floor does not hide real growth, and it does not block for good an index dropped and created again under the same name. A quarter
    /// of today's size as the floor is an index that grew several thresholds since its rebuild. Twice today's size is an index now under its floor:
    /// its name was reused by a new index, so the floor is not its own. Both are rebuilt.
    /// </summary>
    [Theory]
    [InlineData(0.25)]
    [InlineData(2.0)]
    public async Task AnIndexThatGrewPastItsFloorByTheThreshold_OrFellUnderIt_IsRebuilt(double floorShareOfToday)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the index rebuild live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            await BloatTheIndexAsync(connection, ct);
            var size = await SizeAsync(connection, ct);
            Assert.True(size > 4 * TestThresholdBytes, $"the loop should leave a bloated index, it holds {size} bytes");
            var floor = (long)(size * floorShareOfToday);
            await RecordARebuildAsync(connection, $"rebuilt ux_query_stats_host_hourly {size * 3}->{floor}", DateTime.UtcNow.AddHours(-5), ct);

            var result = await StoreIndexRebuild.RunAsync(dataSource, NullLogger.Instance, TestThresholdBytes, ct);

            Assert.Equal(1, result.Rebuilt);
            Assert.Equal(0, result.Failed);
            Assert.True(await SizeAsync(connection, ct) < size / 2);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #11499: the floor is read from the newest step detail that names the index, through a detail whose rebuilt section the budget cut short, and
    /// from no other section.
    /// </summary>
    [Fact]
    public void TheFloor_IsTheNewestRebuiltSizeOfAnIndex_ReadThroughACutTail_AndOnlyFromTheRebuiltSection()
    {
        var floors = StoreIndexRebuild.ParseFloors(
        [
            "failed ix_a 1->2; dropped ix_b_ccnew; rebuilt ix_c 900->500, ix_d 800->300 (+3 more)",
            "rebuilt ix_c 700->650",
            "rebuilt ix_c 99->98, ix_e 40->30",
        ]);

        Assert.Equal(500L, floors["ix_c"]);
        Assert.Equal(300L, floors["ix_d"]);
        Assert.Equal(30L, floors["ix_e"]);
        Assert.False(floors.ContainsKey("ix_a"));
        Assert.False(floors.ContainsKey("ix_b_ccnew"));
        Assert.Equal(3, floors.Count);
    }

    private static async Task RecordARebuildAsync(NpgsqlConnection connection, string detail, DateTime startedUtc, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(StorePassSteps.InsertSql, connection);
        command.Parameters.AddWithValue(StorePassSteps.StoreMaintenancePass);
        command.Parameters.AddWithValue(StoreIndexRebuild.StepName);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startedUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startedUtc.AddMinutes(1), DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(StorePassSteps.OutcomeOk);
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue(0L);
        command.Parameters.AddWithValue(detail);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static string SeedSql(string table) => table switch
    {
        "query_store_clutter_plan_hourly" =>
            "INSERT INTO collect.query_store_clutter_plan_hourly (server_id, hour_utc, database_name, query_id, plan_id, first_seen, last_seen) "
            + "SELECT 1, timestamp '2026-01-01' + (g % 500) * interval '1 hour', 'Sales', g, g, timestamp '2026-01-01', timestamp '2026-01-01' FROM generate_series(1, 200000) AS g",
        "query_store_slicer_hourly" =>
            "INSERT INTO collect.query_store_slicer_hourly (server_id, hour_utc, database_name, query_id) "
            + "SELECT 1, timestamp '2026-01-01' + (g % 500) * interval '1 hour', 'Sales', g FROM generate_series(1, 200000) AS g",
        "query_store_plan_map" =>
            "INSERT INTO collect.query_store_plan_map (server_id, database_name, plan_id, digest, plan_hash, last_seen) "
            + "SELECT 1, 'Sales', g, decode(md5(g::text), 'hex'), NULL, timestamp '2026-01-01' FROM generate_series(1, 200000) AS g",
        _ => throw new ArgumentOutOfRangeException(nameof(table), table, null),
    };

    /* Inserts rows spread over many hours, deletes fifteen sixteenths of them by hash (the hash is random, so every leaf page keeps a few), vacuums so the
       dead entries are reusable, and analyzes so the estimate sees the new row count. The index file keeps its size: that is the bloat. */
    private static async Task BloatTheIndexAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await ExecAsync(connection,
            $"INSERT INTO {Table} (server_id, bucket, database_name, query_hash, host_object_name) "
            + "SELECT 1, timestamp '2026-01-01' + (g % 500) * interval '1 hour', 'Sales', md5(g::text), 'dbo.Proc' || (g % 7) FROM generate_series(1, 200000) AS g", ct);
        await ExecAsync(connection, $"DELETE FROM {Table} WHERE substr(query_hash, 1, 1) <> '0'", ct);
        await ExecAsync(connection, $"VACUUM {Table}", ct);
        await ExecAsync(connection, $"ANALYZE {Table}", ct);
    }

    /* Detaches the legacy partition the migration attached, makes two day partitions (their leaf indexes are cloned from the parent's) and bloats each
       leaf index the way the builder's delete and insert of a day does: rows inserted, fifteen sixteenths deleted by hash, vacuumed, analyzed. */
    private static async Task MakeTwoBloatedDayLeavesAsync(NpgsqlConnection connection, int firstRows, int secondRows, CancellationToken ct)
    {
        await ExecAsync(connection, "ALTER TABLE collect.plan_regression_daily DETACH PARTITION collect.plan_regression_daily_legacy", ct);
        var days = new[] { ("d1", "2026-01-01", firstRows), ("d2", "2026-01-02", secondRows) };
        foreach (var (name, day, rows) in days)
        {
            var leaf = "collect.plan_regression_daily_" + name;
            await ExecAsync(connection, $"CREATE TABLE {leaf} PARTITION OF collect.plan_regression_daily FOR VALUES FROM ('{day}') TO (date '{day}' + 1)", ct);
            await ExecAsync(connection,
                $"INSERT INTO {leaf} (server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash) "
                + $"SELECT 1, date '{day}', 'Sales', g, g, 'primary', md5(g::text) FROM generate_series(1, {rows}) AS g", ct);
            await ExecAsync(connection, $"DELETE FROM {leaf} WHERE substr(query_plan_hash, 1, 1) <> '0'", ct);
            await ExecAsync(connection, $"VACUUM {leaf}", ct);
            await ExecAsync(connection, $"ANALYZE {leaf}", ct);
        }
    }

    private static async Task<System.Collections.Generic.List<string>> LeafIndexesAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var leaves = new System.Collections.Generic.List<string>();
        await using var command = new NpgsqlCommand(
            "SELECT c.relname FROM pg_partition_tree('collect.ux_plan_regression_daily'::regclass) AS t JOIN pg_class AS c ON c.oid = t.relid WHERE t.isleaf ORDER BY c.relname", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            leaves.Add(reader.GetString(0));
        }

        return leaves;
    }

    private static async Task<long> LeafSizeAsync(NpgsqlConnection connection, string leaf, CancellationToken ct) =>
        Convert.ToInt64(await ScalarAsync(connection, $"SELECT pg_relation_size('collect.{leaf}'::regclass)", ct), CultureInfo.InvariantCulture);

    private static async Task LeaveAnInvalidIndexAsync(NpgsqlConnection connection, string name, CancellationToken ct)
    {
        var ex = await Assert.ThrowsAsync<PostgresException>(() =>
            ExecAsync(connection, $"CREATE UNIQUE INDEX CONCURRENTLY {name} ON {Table} (server_id)", ct));
        Assert.Equal(PostgresErrorCodes.UniqueViolation, ex.SqlState);
    }

    private static async Task<long> SizeAsync(NpgsqlConnection connection, CancellationToken ct) =>
        Convert.ToInt64(await ScalarAsync(connection, $"SELECT pg_relation_size('{Index}'::regclass)", ct), CultureInfo.InvariantCulture);

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<string?> ScalarOrNullAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        var value = await command.ExecuteScalarAsync(ct);
        return value is null or DBNull ? null : Convert.ToString(value, CultureInfo.InvariantCulture);
    }

    private static async Task<string> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct) =>
        await ScalarOrNullAsync(connection, sql, ct) ?? string.Empty;
}
