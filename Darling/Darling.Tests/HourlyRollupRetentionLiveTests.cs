/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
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
        Func<NpgsqlConnection, DateTime, int, CancellationToken, Task<long>> Prune);

    private static readonly Writer Clutter = new(
        QueryStoreRollupPartitions.RollupGroup.Clutter,
        "collect.query_store_clutter_hour_built",
        "hour_utc",
        hour => $"INSERT INTO collect.query_store_clutter_hour_built (server_id, hour_utc, built_at) VALUES (1, TIMESTAMP '{At(hour)}', TIMESTAMP '{At(hour)}')",
        (connection, now, days, ct) => QueryStoreClutterHourly.PruneAsync(connection, now, days, SliceHours, () => TimeSpan.Zero, null, NullLogger.Instance, ct));

    private static readonly Writer Heatmap = new(
        QueryStoreRollupPartitions.RollupGroup.Heatmap,
        "collect.query_heatmap_hourly_built",
        "bucket",
        hour => $"INSERT INTO collect.query_heatmap_hourly_built (server_id, bucket, built_at, raw_rows, ledger_rows) VALUES (1, TIMESTAMP '{At(hour)}', TIMESTAMP '{At(hour)}', 1, 1)",
        (connection, now, days, ct) => QueryHeatmapHourly.PruneBeforeAsync(connection, QueryStoreRollupPartitions.HorizonFloor(now, days), () => TimeSpan.Zero, ct));

    private static readonly Writer Host = new(
        QueryStoreRollupPartitions.RollupGroup.Host,
        "collect.query_stats_host_hourly_built",
        "bucket",
        hour => $"INSERT INTO collect.query_stats_host_hourly_built (server_id, bucket, built_at, raw_rows, ledger_rows) VALUES (1, TIMESTAMP '{At(hour)}', TIMESTAMP '{At(hour)}', 1, 1)",
        (connection, now, days, ct) => QueryStatsHostHourly.PruneAsync(connection, now, days, SliceHours, () => TimeSpan.Zero, null, ct));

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

    /* Pending counters are flushed by this session at the end of the next statement, so the delete counts are current. */
    private static async Task<long> DeletedRowsAsync(NpgsqlConnection connection, string relationPattern, CancellationToken ct)
    {
        await ExecAsync(connection, "SELECT pg_stat_force_next_flush()", ct);
        await ExecAsync(connection, "SELECT 1", ct);
        return await CountAsync(connection, $"SELECT COALESCE(sum(n_tup_del), 0)::bigint FROM pg_stat_user_tables WHERE schemaname = 'collect' AND relname ~ '{relationPattern}'", ct);
    }
}
