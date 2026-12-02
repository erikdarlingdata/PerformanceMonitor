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
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10222: the retention of the day-partitioned hourly rollups (the clutter pair, the heatmap cells and the host rollup) through each writer's own
/// prune. One prune at a floor below the legacy table's bound removes the rows below it by row from the legacy table only, and counts them as deletes
/// there (the control). A prune whose floor sits inside the third day drops the legacy table and the two days wholly below the floor, keeps the day that
/// holds the floor whole, removes every ledger row below the floor, and never deletes a row of a day partition.
/// </summary>
/* #1776 own-store: every test mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */
public sealed class HourlyRollupRetentionLiveTests
{
    private const string SkipReason = "Set DARLING_TEST_PG to run the #10222 hourly rollup retention live facts (each test mints its own scratch database).";

    private const int RetentionDays = 3;

    /// <summary>Hours a prune transaction removes: more than the span of the rows below, so each prune drains in a few slices.</summary>
    private const int SliceHours = 24 * 30;

    private static readonly DateTime T0 = new(2026, 12, 10, 10, 30, 0, DateTimeKind.Unspecified);

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static string At(DateTime value) => ComposeStampLiveSupport.At(value);

    private static Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct) => ComposeStampLiveSupport.ExecAsync(connection, sql, ct);

    private static Task<long> CountAsync(NpgsqlConnection connection, string sql, CancellationToken ct) => ComposeStampLiveSupport.CountAsync(connection, sql, ct);

    private static Task<string> TextAsync(NpgsqlConnection connection, string sql, CancellationToken ct) => ComposeStampLiveSupport.TextAsync(connection, sql, ct);

    /// <summary>One writer's side of the fact: the tables of its group, the ledger its prune trims, and the prune itself.</summary>
    private sealed record Writer(
        QueryStoreRollupPartitions.RollupGroup Group,
        string Ledger,
        string LedgerTime,
        Func<DateTime, string> LedgerInsertSql,
        Func<NpgsqlConnection, DateTime, int, CancellationToken, Task<long>> Prune,
        Func<NpgsqlConnection, DateTime, int, CancellationToken, Task<string>> PruneReport);

    private static readonly Writer Clutter = new(
        QueryStoreRollupPartitions.RollupGroup.Clutter,
        "collect.query_store_clutter_hour_built",
        "hour_utc",
        hour => $"INSERT INTO collect.query_store_clutter_hour_built (server_id, hour_utc, built_at) VALUES (1, TIMESTAMP '{At(hour)}', TIMESTAMP '{At(hour)}')",
        (connection, now, days, ct) => QueryStoreClutterHourly.PruneAsync(connection, now, days, SliceHours, () => TimeSpan.Zero, null, NullLogger.Instance, ct),
        async (connection, now, days, ct) =>
        {
            var report = string.Empty;
            await QueryStoreClutterHourly.PruneAsync(connection, now, days, SliceHours, () => TimeSpan.Zero, null, NullLogger.Instance, ct, failure => report = failure);
            return report;
        });

    private static readonly Writer Heatmap = new(
        QueryStoreRollupPartitions.RollupGroup.Heatmap,
        "collect.query_heatmap_hourly_built",
        "bucket",
        hour => $"INSERT INTO collect.query_heatmap_hourly_built (server_id, bucket, built_at, raw_rows, ledger_rows) VALUES (1, TIMESTAMP '{At(hour)}', TIMESTAMP '{At(hour)}', 1, 1)",
        (connection, now, days, ct) => QueryHeatmapHourly.PruneBeforeAsync(connection, QueryStoreRollupPartitions.HorizonFloor(now, days), () => TimeSpan.Zero, ct),
        async (connection, now, days, ct) =>
        {
            try
            {
                await QueryHeatmapHourly.PruneBeforeAsync(connection, QueryStoreRollupPartitions.HorizonFloor(now, days), () => TimeSpan.Zero, ct);
                return string.Empty;
            }
            catch (InvalidOperationException ex)
            {
                return ex.Message;
            }
        });

    private static readonly Writer Host = new(
        QueryStoreRollupPartitions.RollupGroup.Host,
        "collect.query_stats_host_hourly_built",
        "bucket",
        hour => $"INSERT INTO collect.query_stats_host_hourly_built (server_id, bucket, built_at, raw_rows, ledger_rows) VALUES (1, TIMESTAMP '{At(hour)}', TIMESTAMP '{At(hour)}', 1, 1)",
        (connection, now, days, ct) => QueryStatsHostHourly.PruneAsync(connection, now, days, SliceHours, () => TimeSpan.Zero, null, ct),
        async (connection, now, days, ct) =>
        {
            var report = string.Empty;
            await QueryStatsHostHourly.PruneAsync(connection, now, days, SliceHours, () => TimeSpan.Zero, null, ct, (_, ex) => report = ex.Message);
            return report;
        });

    [Fact]
    public Task TheClutterPrune_EndsOnItsOwn_WhenTheStampDeleteRemovesNothing() => HeldDeleteAsync(Clutter);

    [Fact]
    public Task TheHeatmapPrune_EndsOnItsOwn_WhenTheBuiltDeleteRemovesNothing() => HeldDeleteAsync(Heatmap);

    [Fact]
    public Task TheHostPrune_EndsOnItsOwn_WhenTheBuiltDeleteRemovesNothing() => HeldDeleteAsync(Host);

    /// <summary>
    /// The ledger delete of every slice removes nothing (a row trigger that skips each delete holds it), so the next pass finds the same oldest hour.
    /// The clock the prune is given never reaches its cap, so only the no-progress check can end the loop, and a thirty second token ends the test if the
    /// loop does not end: without the check the prune runs until that token cancels it. With it the prune ends after the second pass, reports the slice that
    /// made no progress, drops no day, and leaves the ledger as it was.
    /// </summary>
    private static async Task HeldDeleteAsync(Writer writer)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var bodySucceeded = false;
        try
        {
            var tables = QueryStoreRollupPartitions.InGroup(writer.Group);
            foreach (var hour in new[] { new DateTime(2026, 11, 1, 10, 0, 0), new DateTime(2026, 12, 5, 10, 0, 0) })
            {
                var unspecified = DateTime.SpecifyKind(hour, DateTimeKind.Unspecified);
                await ExecAsync(connection, writer.LedgerInsertSql(unspecified), ct);
                foreach (var table in tables)
                {
                    await ExecAsync(connection, QueryStoreRollupPartitionsLiveTests.InsertSql(table, unspecified), ct);
                }
            }

            await ExecAsync(connection, "CREATE FUNCTION collect.hold_ledger_delete() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$", ct);
            await ExecAsync(connection, $"CREATE TRIGGER hold_ledger_delete BEFORE DELETE ON {writer.Ledger} FOR EACH ROW EXECUTE FUNCTION collect.hold_ledger_delete()", ct);

            using var bounded = CancellationTokenSource.CreateLinkedTokenSource(ct);
            bounded.CancelAfter(TimeSpan.FromSeconds(30));
            var report = await writer.PruneReport(connection, T0, RetentionDays, bounded.Token);

            Assert.False(bounded.IsCancellationRequested, "the prune kept going until the test timeout cancelled it");
            Assert.Contains("made no progress", report, StringComparison.Ordinal);
            Assert.Equal(2L, await CountAsync(connection, $"SELECT count(*) FROM {writer.Ledger}", ct));
            foreach (var table in tables)
            {
                Assert.Equal(1, await CountAsync(connection, $"SELECT count(*) FROM pg_class WHERE oid = to_regclass('{table.Legacy}')", ct));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public Task TheClutterPrune_RemovesLedgerRowsAndLegacyRowsByRow_AndDropsWholeDays() => RetentionAsync(Clutter);

    [Fact]
    public Task TheHeatmapPrune_RemovesLedgerRowsAndLegacyRowsByRow_AndDropsWholeDays() => RetentionAsync(Heatmap);

    [Fact]
    public Task TheHostPrune_RemovesLedgerRowsAndLegacyRowsByRow_AndDropsWholeDays() => RetentionAsync(Host);

    private static async Task RetentionAsync(Writer writer)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var bodySucceeded = false;
        try
        {
            var log = NullLogger.Instance;
            var tables = QueryStoreRollupPartitions.InGroup(writer.Group);
            var names = string.Join("|", tables.Select(t => t.Name));
            var legacyNames = $"^({names})_legacy$";
            var dayNames = $"^({names})_p[0-9]{{8}}$";

            async Task AddHourAsync(DateTime hour)
            {
                await ExecAsync(connection, writer.LedgerInsertSql(hour), ct);
                foreach (var table in tables)
                {
                    await ExecAsync(connection, QueryStoreRollupPartitionsLiveTests.InsertSql(table, hour), ct);
                }
            }

            /* The legacy table holds three built hours: one far below any floor, one below the first floor, and one that survives it. */
            foreach (var hour in new[] { new DateTime(2026, 11, 1, 10, 0, 0), new DateTime(2026, 12, 5, 10, 0, 0), new DateTime(2026, 12, 9, 10, 0, 0) })
            {
                await AddHourAsync(DateTime.SpecifyKind(hour, DateTimeKind.Unspecified));
            }

            foreach (var table in tables)
            {
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: true, log, ct)).Outcome);
            }

            /* Three days later the days ahead exist, and each of the four takes one built hour at 05:00. */
            var s0 = QueryStoreRollupPartitions.ArmBound(T0);
            var tA = T0.AddDays(3);
            foreach (var table in tables)
            {
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.CreateAheadAsync(connection, table, tA, RetentionDays, log, ct)).Outcome);
            }

            var dayHours = Enumerable.Range(0, 4).Select(day => s0.AddDays(day).AddHours(5)).ToArray();
            foreach (var hour in dayHours)
            {
                await AddHourAsync(hour);
            }

            /* Pass one, floor 12-06 11:00: the two legacy hours below it go by row from the legacy table, which is the only table that counts a delete. */
            var floorOne = QueryStoreRollupPartitions.HorizonFloor(tA, 7);
            Assert.Equal(new DateTime(2026, 12, 6, 11, 0, 0, DateTimeKind.Unspecified), floorOne);
            Assert.Equal(2L * tables.Count, await writer.Prune(connection, tA, 7, ct));
            Assert.Equal(2L * tables.Count, await DeletedRowsAsync(connection, legacyNames, ct));
            Assert.Equal(0L, await DeletedRowsAsync(connection, dayNames, ct));
            Assert.Equal(0, await CountAsync(connection, $"SELECT count(*) FROM {writer.Ledger} WHERE {writer.LedgerTime} < TIMESTAMP '{At(floorOne)}'", ct));
            Assert.Equal(1L + dayHours.Length, await CountAsync(connection, $"SELECT count(*) FROM {writer.Ledger}", ct));
            foreach (var table in tables)
            {
                Assert.Equal(1, await CountAsync(connection, $"SELECT count(*) FROM pg_class WHERE oid = to_regclass('{table.Legacy}')", ct));
                Assert.Equal(1L + dayHours.Length, await CountAsync(connection, $"SELECT count(*) FROM {table.Parent}", ct));
            }

            /* Pass two, five days later, floor 12-15 11:00 inside the third day. The legacy table and the two days wholly below it go with a DROP. */
            var tB = T0.AddDays(8);
            var floorTwo = QueryStoreRollupPartitions.HorizonFloor(tB, 3);
            Assert.Equal(new DateTime(2026, 12, 15, 11, 0, 0, DateTimeKind.Unspecified), floorTwo);
            var dayOfFloor = floorTwo.Date;
            var ledgerAtOrAbove = await CountAsync(connection, $"SELECT count(*) FROM {writer.Ledger} WHERE {writer.LedgerTime} >= TIMESTAMP '{At(floorTwo)}'", ct);
            var rowsAtOrAbove = new System.Collections.Generic.Dictionary<string, long>();
            foreach (var table in tables)
            {
                rowsAtOrAbove[table.Name] = await CountAsync(connection, $"SELECT count(*) FROM {table.Parent} WHERE {table.TimeColumn} >= TIMESTAMP '{At(floorTwo)}'", ct);
            }

            Assert.Equal(1L * tables.Count, await writer.Prune(connection, tB, 3, ct));
            Assert.Equal(0, await CountAsync(connection, $"SELECT count(*) FROM {writer.Ledger} WHERE {writer.LedgerTime} < TIMESTAMP '{At(floorTwo)}'", ct));
            Assert.Equal(ledgerAtOrAbove, await CountAsync(connection, $"SELECT count(*) FROM {writer.Ledger}", ct));
            foreach (var table in tables)
            {
                Assert.Equal(0, await CountAsync(connection, $"SELECT count(*) FROM pg_class WHERE oid = to_regclass('{table.Legacy}')", ct));
                var left = await QueryStoreRollupPartitions.ReadPartitionsAsync(connection, table, ct);
                Assert.All(left.Where(p => !p.IsDefault), p => Assert.True(p.Upper > floorTwo, $"{p.Name} is wholly below the floor but exists"));
                Assert.Contains(left, p => !p.IsDefault && p.Lower == dayOfFloor);
                Assert.DoesNotContain(left, p => !p.IsDefault && p.Lower == dayOfFloor.AddDays(-1));

                /* Every row at or above the floor is still there, and the only row below it sits in the day that holds the floor. */
                Assert.Equal(rowsAtOrAbove[table.Name], await CountAsync(connection, $"SELECT count(*) FROM {table.Parent} WHERE {table.TimeColumn} >= TIMESTAMP '{At(floorTwo)}'", ct));
                Assert.Equal(1, await CountAsync(connection, $"SELECT count(*) FROM {table.Parent} WHERE {table.TimeColumn} < TIMESTAMP '{At(floorTwo)}'", ct));
                Assert.Equal(
                    table.DayPartition(dayOfFloor),
                    "collect." + await TextAsync(connection, $"SELECT c.relname FROM {table.Parent} AS t JOIN pg_class AS c ON c.oid = t.tableoid WHERE t.{table.TimeColumn} < TIMESTAMP '{At(floorTwo)}'", ct));
            }

            /* No day partition took a row delete in either pass, and a ledger row names no hour whose rows are gone. */
            Assert.Equal(0L, await DeletedRowsAsync(connection, dayNames, ct));
            Assert.Equal(
                0,
                await CountAsync(connection, $"SELECT count(*) FROM {writer.Ledger} AS l WHERE NOT EXISTS (SELECT 1 FROM {tables[0].Parent} AS t WHERE t.{tables[0].TimeColumn} >= l.{writer.LedgerTime} AND t.{tables[0].TimeColumn} < l.{writer.LedgerTime} + interval '1 hour')", ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public Task TheClutterPlanRows_AReaderGetsAfterThePrune_EqualThePlainTablesRows() => ReadsEqualAsync(Clutter, "query_store_clutter_plan_hourly");

    [Fact]
    public Task TheClutterCollectionsRows_AReaderGetsAfterThePrune_EqualThePlainTablesRows() => ReadsEqualAsync(Clutter, "query_store_clutter_collections_hourly");

    [Fact]
    public Task TheHeatmapRows_AReaderGetsAfterThePrune_EqualThePlainTablesRows() => ReadsEqualAsync(Heatmap, "query_heatmap_hourly");

    [Fact]
    public Task TheHostRows_AReaderGetsAfterThePrune_EqualThePlainTablesRows() => ReadsEqualAsync(Host, "query_stats_host_hourly");

    /// <summary>
    /// A reader takes an hour's rows from the table only when the writer's ledger names the hour, so the rows it gets are the table's rows joined to the
    /// ledger. The same rows go into a partitioned store and into a plain store (the store one rung behind, as dev has it). The partitioned store is
    /// pruned twice by the writer's own prune, the plain store by the row delete dev's retention ran (every row and ledger row below the floor), and the
    /// read over a window that spans the dropped days is the same on both. The day that holds the floor keeps its one row below the floor on the
    /// partitioned side, and the ledger keeps the read from returning it.
    /// </summary>
    private static async Task ReadsEqualAsync(Writer writer, string tableName)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var table = QueryStoreRollupPartitions.All.Single(t => t.Name == tableName);
        var (partitionedRows, partitionedBelow) = await RowsAfterThePrunesAsync(writer, table, plain: false, ct);
        var (plainRows, plainBelow) = await RowsAfterThePrunesAsync(writer, table, plain: true, ct);
        Assert.Equal(4, plainRows.Count);
        Assert.Equal(plainRows, partitionedRows);
        Assert.Equal(0L, plainBelow);
        Assert.Equal(1L, partitionedBelow);
    }

    private static async Task<(List<string> Rows, long BelowTheFloor)> RowsAfterThePrunesAsync(Writer writer, QueryStoreRollupPartitions.RollupTable table, bool plain, CancellationToken ct)
    {
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var bodySucceeded = false;
        try
        {
            if (plain)
            {
                await RungRewindArtifacts.DropSentinelsAboveAsync(connection, QueryStoreRollupPartitions.Version - 1, ct);
                await ExecAsync(connection, "DELETE FROM darling_schema_version WHERE version >= " + QueryStoreRollupPartitions.Version, ct);
            }

            var log = NullLogger.Instance;
            async Task AddHourAsync(DateTime hour)
            {
                await ExecAsync(connection, writer.LedgerInsertSql(hour), ct);
                await ExecAsync(connection, QueryStoreRollupPartitionsLiveTests.InsertSql(table, hour), ct);
            }

            foreach (var hour in new[] { new DateTime(2026, 11, 1, 10, 0, 0), new DateTime(2026, 12, 5, 10, 0, 0), new DateTime(2026, 12, 9, 10, 0, 0) })
            {
                await AddHourAsync(DateTime.SpecifyKind(hour, DateTimeKind.Unspecified));
            }

            var tA = T0.AddDays(3);
            var tB = T0.AddDays(8);
            if (!plain)
            {
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: true, log, ct)).Outcome);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.CreateAheadAsync(connection, table, tA, RetentionDays, log, ct)).Outcome);
            }

            /* Four days of built hours at 05:00, plus three more hours of the third day and the fourth, so the rows at or above the second floor are four. */
            var s0 = QueryStoreRollupPartitions.ArmBound(T0);
            foreach (var hour in Enumerable.Range(0, 4).Select(day => s0.AddDays(day).AddHours(5)).Concat(new[] { s0.AddDays(2).AddHours(12), s0.AddDays(2).AddHours(22), s0.AddDays(3).AddHours(17) }))
            {
                await AddHourAsync(hour);
            }

            var floorOne = QueryStoreRollupPartitions.HorizonFloor(tA, 7);
            var floorTwo = QueryStoreRollupPartitions.HorizonFloor(tB, 3);
            if (plain)
            {
                foreach (var floor in new[] { floorOne, floorTwo })
                {
                    await ExecAsync(connection, $"DELETE FROM {table.Parent} WHERE {table.TimeColumn} < TIMESTAMP '{At(floor)}'", ct);
                    await ExecAsync(connection, $"DELETE FROM {writer.Ledger} WHERE {writer.LedgerTime} < TIMESTAMP '{At(floor)}'", ct);
                }
            }
            else
            {
                await writer.Prune(connection, tA, 7, ct);
                await writer.Prune(connection, tB, 3, ct);
            }

            var rows = new List<string>();
            await using (var command = new NpgsqlCommand(
                $"SELECT t::text FROM {table.Parent} AS t WHERE t.{table.TimeColumn} >= TIMESTAMP '2026-11-01' AND t.{table.TimeColumn} < TIMESTAMP '2027-01-01' "
                + $"AND EXISTS (SELECT 1 FROM {writer.Ledger} AS l WHERE l.server_id = t.server_id AND l.{writer.LedgerTime} = date_trunc('hour', t.{table.TimeColumn})) ORDER BY t::text", connection))
            await using (var reader = await command.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    rows.Add(reader.GetString(0));
                }
            }

            var below = await CountAsync(connection, $"SELECT count(*) FROM {table.Parent} WHERE {table.TimeColumn} < TIMESTAMP '{At(floorTwo)}'", ct);
            bodySucceeded = true;
            return (rows, below);
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// <c>HostHourlyHashIndexDrop</c> against a partitioned parent that has day partitions: the hash index created on the parent exists on the parent and on
    /// every partition, the re-assert drops it from all of them, and the unique index stays.
    /// </summary>
    [Fact]
    public async Task TheHostHashIndexDrop_RemovesTheIndexFromTheParentAndEveryPartition()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var bodySucceeded = false;
        try
        {
            var log = NullLogger.Instance;
            var table = QueryStoreRollupPartitions.All.Single(t => t.Name == "query_stats_host_hourly");
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: true, log, ct)).Outcome);
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.CreateAheadAsync(connection, table, T0.AddDays(3), RetentionDays, log, ct)).Outcome);
            await ExecAsync(connection, "CREATE INDEX idx_query_stats_host_hourly_hash ON collect.query_stats_host_hourly (server_id, query_hash, bucket)", ct);

            var children = await CountAsync(connection, "SELECT count(*) FROM pg_inherits WHERE inhparent = 'collect.query_stats_host_hourly'::regclass", ct);
            Assert.True(children >= 4, "the legacy table, the default partition and the day partitions are children of the parent");
            const string HashIndexes = "SELECT count(*) FROM pg_index AS i JOIN pg_class AS c ON c.oid = i.indrelid WHERE c.relname ~ '^query_stats_host_hourly(_p[0-9]{8}|_legacy|_default)?$' AND pg_get_indexdef(i.indexrelid) LIKE '%(server_id, query_hash, bucket)%'";
            Assert.Equal(1L + children, await CountAsync(connection, HashIndexes, ct));

            Assert.True(await HostHourlyHashIndexDrop.ReassertAsync(connection, log, ct));
            Assert.Equal(0L, await CountAsync(connection, HashIndexes, ct));
            Assert.Equal(1L, await CountAsync(connection, "SELECT count(*) FROM pg_class WHERE oid = to_regclass('collect.ux_query_stats_host_hourly')", ct));
            Assert.False(await HostHourlyHashIndexDrop.ReassertAsync(connection, log, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* Pending counters are flushed by this session at the end of the next statement, so the delete counts are current. */
    private static async Task<long> DeletedRowsAsync(NpgsqlConnection connection, string relationPattern, CancellationToken ct)
    {
        await ExecAsync(connection, "SELECT pg_stat_force_next_flush()", ct);
        await ExecAsync(connection, "SELECT 1", ct);
        return await CountAsync(connection, $"SELECT COALESCE(sum(n_tup_del), 0)::bigint FROM pg_stat_user_tables WHERE schemaname = 'collect' AND relname ~ '{relationPattern}'", ct);
    }
}
