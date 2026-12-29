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
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints a scratch database, because it materializes continuous aggregates. */

/// <summary>
/// #11247, rung V358: the stored per-day unique-query count of the io daily (<see cref="QueryStatsIoDailyCount"/>). The oracle is the day's own
/// <c>count(DISTINCT query_hash)</c> over the io daily, read live. The io daily's rows are seeded into its materialization or refreshed from seeded io hourly rows
/// through <see cref="RollupBackfill.RepairAsync"/>, the product's manual refresh path, so the facts run the same code a hand-run refresh runs.
/// </summary>
public sealed class QueryStatsIoDailyCountLiveTests
{
    private const int ServerA = -1124701;
    private const int ServerB = -1124702;
    private const string IoDaily = TimescaleSupport.QueryStatsIoDailyView;
    private const string IoHourly = TimescaleSupport.QueryStatsIoHourlyView;

    internal sealed record Stored(int Server, DateTime Day, int Count);

    internal const int ServerOne = ServerA;
    internal const int ServerTwo = ServerB;

    /// <summary>The writer's rules, over one seed: a count for every server and closed day, NULL hashes skipped (a day of only NULL hashes stores 0), the same hash in two
    /// databases counted once, nothing stored at or after the boundary, a count row at or after it deleted, and a second pass changing nothing.</summary>
    [Fact]
    public Task TheWriter_StoresEachClosedDaysDistinctHashes_PerServer_AndNothingAtOrAfterTheBoundary_AndARerunChangesNothing() =>
        WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            var d1 = today.AddDays(-20);
            var d2 = today.AddDays(-15);
            var closed = today.AddDays(-QueryStatsIoDailyCount.BoundaryDays - 1);
            var atBoundary = today.AddDays(-QueryStatsIoDailyCount.BoundaryDays);
            var recent = today.AddDays(-1);

            await SeedIoDailyAsync(connection, ServerA, d1, "0xH1", "Sales", ct);
            await SeedIoDailyAsync(connection, ServerA, d1, "0xH2", "Sales", ct);
            await SeedIoDailyAsync(connection, ServerA, d1, "0xH2", "Orders", ct);
            await SeedIoDailyAsync(connection, ServerA, d1, null, "Sales", ct);
            await SeedIoDailyAsync(connection, ServerB, d1, "0xH1", "Sales", ct);
            await SeedIoDailyAsync(connection, ServerA, d2, null, "Sales", ct);
            await SeedIoDailyAsync(connection, ServerA, closed, "0xH3", "Sales", ct);
            await SeedIoDailyAsync(connection, ServerA, atBoundary, "0xH4", "Sales", ct);
            await SeedIoDailyAsync(connection, ServerA, recent, "0xH5", "Sales", ct);
            await InsertCountAsync(connection, ServerA, atBoundary, 99, ct);
            await InsertCountAsync(connection, ServerA, recent, 99, ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var pass = await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);

            Assert.False(pass.Skipped, pass.Detail);
            Assert.Equal(2L, pass.Removed);
            var stored = await ReadStoredAsync(connection, ct);
            Assert.Equal(
                new[] { new Stored(ServerA, d1, 2), new Stored(ServerB, d1, 1), new Stored(ServerA, d2, 0), new Stored(ServerA, closed, 1) }
                    .OrderBy(r => r.Day).ThenBy(r => r.Server).ToList(),
                stored);
            Assert.Equal(await ReadLiveAsync(connection, d1, d2, closed, ct), stored);

            var again = await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
            Assert.False(again.Skipped, again.Detail);
            Assert.Equal(0, again.CaughtUp);
            Assert.Equal(0L, again.Removed);
            Assert.Equal(stored, await ReadStoredAsync(connection, ct));
        });

    /// <summary>A first pass over a long history counts the newest thirty days with no row (the recent days the 7 and 30 day reads cover), and the next pass the rest, so a lag never leaves a hole in the middle.</summary>
    [Fact]
    public Task ThePass_CountsAtMostThirtyUncountedDays_NewestFirst_AndTheNextPassTheRest() =>
        WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            var days = Enumerable.Range(0, 35).Select(i => today.AddDays(-60 + i)).ToList();
            foreach (var day in days)
            {
                await SeedIoDailyAsync(connection, ServerA, day, "0xH1", "Sales", ct);
            }

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var first = await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
            Assert.Equal(QueryStatsIoDailyCount.CatchUpDays, first.CaughtUp);
            Assert.Equal(days.Skip(35 - QueryStatsIoDailyCount.CatchUpDays).ToList(), (await ReadStoredAsync(connection, ct)).Select(r => r.Day).ToList());

            var second = await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
            Assert.Equal(35 - QueryStatsIoDailyCount.CatchUpDays, second.CaughtUp);
            Assert.Equal(days, (await ReadStoredAsync(connection, ct)).Select(r => r.Day).ToList());
        });

    /// <summary>A manual refresh holds the lock exclusively, and the writer writes nothing and says it skipped, then counts once the lock is free.</summary>
    [Fact]
    public Task ThePass_WhileAManualRefreshHoldsTheLock_WritesNothing_AndSaysSkipped() =>
        WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            await SeedIoDailyAsync(connection, ServerA, today.AddDays(-20), "0xH1", "Sales", ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

            await using (var holder = new NpgsqlConnection(scratch.ConnectionString))
            {
                await holder.OpenAsync(ct);
                await QueryStatsIoDailyCount.AcquireLockAsync(holder, ct);
                var held = await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
                Assert.True(held.Skipped);
                Assert.Equal(0, held.Counted);
                Assert.Empty(await ReadStoredAsync(connection, ct));
                await QueryStatsIoDailyCount.ReleaseLockAsync(holder);
            }

            var free = await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
            Assert.False(free.Skipped, free.Detail);
            Assert.Single(await ReadStoredAsync(connection, ct));
        });

    /// <summary>
    /// The worst writer: a manual refresh through the product's repair path rewrites a stored day. Its count rows are gone right after the refresh, and the next pass
    /// stores the day's live count, with the new hash in it.
    /// </summary>
    [Fact]
    public Task AManualRefreshOfAStoredDay_ThroughTheRepairPath_DeletesItsCounts_AndTheNextPassStoresTheLiveCount() =>
        WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            var day = today.AddDays(-20);
            await SeedIoHourlyAsync(connection, ServerA, day.AddHours(3), "0xH1", ct);
            await SeedIoHourlyAsync(connection, ServerA, day.AddHours(4), "0xH2", ct);
            await RepairAsync(connection, day, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
            Assert.Equal(new[] { new Stored(ServerA, day, 2) }, await ReadStoredAsync(connection, ct));

            await SeedIoHourlyAsync(connection, ServerA, day.AddHours(5), "0xH3", ct);
            await RepairAsync(connection, day, ct);
            Assert.Empty(await ReadStoredAsync(connection, ct));

            await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
            Assert.Equal(new[] { new Stored(ServerA, day, 3) }, await ReadStoredAsync(connection, ct));
            Assert.Equal(await ReadLiveAsync(connection, day, ct), await ReadStoredAsync(connection, ct));
        });

    /// <summary>A refresh that throws still leaves no count row for its range: the rows go before the CALL and again after it.</summary>
    [Fact]
    public Task AManualRefreshThatThrows_StillLeavesNoCountRowsForItsRange_AndReleasesTheLock() =>
        WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            var day = today.AddDays(-20);
            await SeedIoHourlyAsync(connection, ServerA, day.AddHours(3), "0xH1", ct);
            await RepairAsync(connection, day, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
            Assert.Single(await ReadStoredAsync(connection, ct));

            /* A second session holds the io daily's materialization against writers, so the refresh's CALL waits on it and gives up on the lock timeout. */
            var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, IoDaily, ct);
            Assert.NotNull(materialization);
            await using var blocker = new NpgsqlConnection(scratch.ConnectionString);
            await blocker.OpenAsync(ct);
            await using var blockerTransaction = await blocker.BeginTransactionAsync(ct);
            await using (var hold = new NpgsqlCommand($"LOCK TABLE \"{materialization.Value.Schema}\".\"{materialization.Value.Name}\" IN SHARE ROW EXCLUSIVE MODE", blocker, blockerTransaction))
            {
                await hold.ExecuteNonQueryAsync(ct);
            }

            await using (var timeout = new NpgsqlCommand("SET lock_timeout = '500ms'", connection))
            {
                await timeout.ExecuteNonQueryAsync(ct);
            }

            var thrown = await Assert.ThrowsAnyAsync<PostgresException>(() => RollupBackfill.RunSliceResultAtAsync(
                connection, IoDaily, day, day.AddDays(1), new RefreshDisclosure(_ => { }), LiveClock.Now(), ct, concurrentRefreshAttempts: 1, force: true));
            Assert.Equal(RollupBackfill.ConcurrentRefreshSqlState, thrown.SqlState);

            await blockerTransaction.RollbackAsync(ct);
            Assert.Empty(await ReadStoredAsync(connection, ct));

            /* The lock is free again: a pass counts the day. */
            var pass = await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
            Assert.False(pass.Skipped, pass.Detail);
            Assert.Single(await ReadStoredAsync(connection, ct));
        });

    /// <summary>The io daily's oldest chunk goes (what a future retention does) and the retention step removes every count row older than the new oldest chunk, and only those.</summary>
    [Fact]
    public Task WhenTheIoDailysOldestChunkIsDropped_TheRetentionStepDeletesTheCountsOlderThanTheNewOldestChunk() =>
        WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            var old = today.AddDays(-400);
            var kept = today.AddDays(-20);
            await SeedIoDailyAsync(connection, ServerA, old, "0xH1", "Sales", ct);
            await SeedIoDailyAsync(connection, ServerA, kept, "0xH1", "Sales", ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
            Assert.Equal(new[] { old, kept }, (await ReadStoredAsync(connection, ct)).Select(r => r.Day).ToArray());

            var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, IoDaily, ct);
            Assert.NotNull(materialization);
            await using (var drop = new NpgsqlCommand(
                $@"SELECT drop_chunks('collect.{IoDaily}'::regclass,
                       older_than => (SELECT min(c.range_end) FROM timescaledb_information.chunks AS c
                                      WHERE c.hypertable_schema = $1 AND c.hypertable_name = $2) AT TIME ZONE 'UTC')", connection))
            {
                drop.Parameters.AddWithValue(materialization.Value.Schema);
                drop.Parameters.AddWithValue(materialization.Value.Name);
                await drop.ExecuteNonQueryAsync(ct);
            }

            var removed = await QueryStatsIoDailyCount.PruneAsync(source, null, ct);
            Assert.Equal(1L, removed);
            Assert.Equal(new[] { kept }, (await ReadStoredAsync(connection, ct)).Select(r => r.Day).ToArray());
        });

    /// <summary>
    /// A policy set to refresh from the beginning (<c>start_offset</c> NULL) can rewrite any day: one pass deletes every stored count, stores none, and says why.
    /// </summary>
    [Fact]
    public Task WhenThePolicyRefreshesFromTheBeginning_OnePassDeletesEveryStoredCount_AndStoresNone() =>
        WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            await SeedIoDailyAsync(connection, ServerA, today.AddDays(-20), "0xH1", "Sales", ct);
            await SeedIoDailyAsync(connection, ServerA, today.AddDays(-40), "0xH1", "Sales", ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
            Assert.Equal(2, (await ReadStoredAsync(connection, ct)).Count);

            await QueryStatsIoDailyCountBoundaryLiveTests.SetPolicyStartOffsetNullAsync(connection, ct);
            var pass = await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);

            Assert.False(pass.Skipped, pass.Detail);
            Assert.Equal(2L, pass.Removed);
            Assert.Equal(0, pass.Counted);
            Assert.Contains("start_offset", pass.Detail, StringComparison.Ordinal);
            Assert.Empty(await ReadStoredAsync(connection, ct));

            var again = await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
            Assert.Equal(0L, again.Removed);
            Assert.Empty(await ReadStoredAsync(connection, ct));
        });

    /// <summary>With the io daily dropped, the retention step deletes every count row.</summary>
    [Fact]
    public Task WhenTheIoDailyIsDropped_TheRetentionStepEmptiesTheCountTable() =>
        WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            await SeedIoDailyAsync(connection, ServerA, today.AddDays(-20), "0xH1", "Sales", ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
            Assert.Single(await ReadStoredAsync(connection, ct));

            await using (var drop = new NpgsqlCommand($"DROP MATERIALIZED VIEW collect.{IoDaily} CASCADE", connection))
            {
                await drop.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(1L, await QueryStatsIoDailyCount.PruneAsync(source, null, ct));
            Assert.Empty(await ReadStoredAsync(connection, ct));
        });

    /// <summary>
    /// The io daily has rows and the chunk metadata read answers null (the seam names a read that does): the retention step deletes no count, logs one Warning that
    /// names the null read and the rows, and no Information line.
    /// </summary>
    [Fact]
    public Task WhenTheChunkMetadataReadsNullAndTheIoDailyHasRows_TheRetentionStepDeletesNothingAndWarnsOnce() =>
        WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            await SeedIoDailyAsync(connection, ServerA, today.AddDays(-20), "0xH1", "Sales", ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
            Assert.Single(await ReadStoredAsync(connection, ct));

            var logger = new CapturingTestLogger();
            var removed = await QueryStatsIoDailyCount.PruneAsync(source, logger, "SELECT NULL::timestamp", ct);

            Assert.Equal(0L, removed);
            Assert.Single(await ReadStoredAsync(connection, ct));
            Assert.True(1 == logger.CountAtLevel(LogLevel.Warning), "expected one Warning, the log held: " + logger.Joined);
            Assert.Equal(0, logger.CountAtLevel(LogLevel.Information));
            Assert.Contains("the io daily has rows", logger.Joined, StringComparison.Ordinal);
            Assert.Contains("the chunk metadata read null", logger.Joined, StringComparison.Ordinal);
        });

    /// <summary>The io daily exists and has no row: the retention step deletes every count and logs one Information line with the reason and the rows deleted.</summary>
    [Fact]
    public Task WhenTheIoDailyIsEmpty_TheRetentionStepDeletesEveryCountAndLogsWhy() =>
        WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            await InsertCountAsync(connection, ServerA, today.AddDays(-20), 3, ct);
            await InsertCountAsync(connection, ServerA, today.AddDays(-19), 4, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

            var logger = new CapturingTestLogger();
            var removed = await QueryStatsIoDailyCount.PruneAsync(source, logger, ct);

            Assert.Equal(2L, removed);
            Assert.Empty(await ReadStoredAsync(connection, ct));
            Assert.True(1 == logger.CountAtLevel(LogLevel.Information), "expected one Information line, the log held: " + logger.Joined);
            Assert.Equal(0, logger.CountAtLevel(LogLevel.Warning));
            Assert.Contains("the io daily is empty", logger.Joined, StringComparison.Ordinal);
            Assert.Contains("(2 rows)", logger.Joined, StringComparison.Ordinal);
        });

    /// <summary>
    /// Rollback and re-upgrade: a manual refresh run on an older build changes a day behind the hook's back (a refresh with no count handling), leaving a stale count.
    /// Passes run until the verify sweep reaches the day, and the stored count then equals the live count. The sweep recounts twelve days a pass, so a day stored
    /// among fourteen waits for the second pass when the first takes the days with older stamps.
    /// </summary>
    [Fact]
    public Task AStaleCount_LeftByARefreshThatBypassedTheHook_IsCorrectedByTheVerifySweep() =>
        WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            var days = Enumerable.Range(0, 14).Select(i => today.AddDays(-40 + i)).ToList();
            foreach (var day in days)
            {
                await SeedIoHourlyAsync(connection, ServerA, day.AddHours(3), "0xH1", ct);
            }

            await RefreshWithoutTheHookAsync(connection, days[0], days[^1].AddDays(1), ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
            Assert.Equal(14, (await ReadStoredAsync(connection, ct)).Count);

            /* The setup pass counted the fourteen days newest first and then recounted the twelve with the oldest stamps, days 13 down to 2. The sweep's next pass takes
               the two it did not recount (days 1 and 0, stamped before the recount) and the ten oldest recounts, days 13 down to 4. Day 3 waits for the pass after. */
            var changed = days[3];
            await SeedIoHourlyAsync(connection, ServerA, changed.AddHours(5), "0xH2", ct);
            await RefreshWithoutTheHookAsync(connection, changed, changed.AddDays(1), ct);
            Assert.Equal(1, (await ReadStoredAsync(connection, ct)).Single(r => r.Day == changed).Count);

            await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
            Assert.Equal(1, (await ReadStoredAsync(connection, ct)).Single(r => r.Day == changed).Count);

            await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
            Assert.Equal(await ReadLiveAsync(connection, days.ToArray(), ct), await ReadStoredAsync(connection, ct));
        });

    /// <summary>#12962: with 60 days of 3,001 rows in compressed io daily chunks and one day left to count, the catch-up's day list finds that day
    /// and takes at most one io daily row for each day it asks about.</summary>
    [Fact]
    public Task TheCatchUpDayList_OverCompressedChunks_TakesAtMostOneIoDailyRowADay() =>
        WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            const int asked = 60;
            var newest = today.AddDays(-QueryStatsIoDailyCount.BoundaryDays - 1);
            var oldest = newest.AddDays(1 - asked);
            var uncounted = newest.AddDays(-30);
            for (var day = oldest; day <= newest; day = day.AddDays(1))
            {
                await SeedIoDailyAsync(connection, ServerA, day, "0xH", "Sales", ct);
                if (day != uncounted)
                {
                    await InsertCountAsync(connection, ServerA, day, 1, ct);
                }
            }

            var resolved = await TimescaleSupport.ResolveMaterializationAsync(connection, IoDaily, ct);
            Assert.NotNull(resolved);
            var materialization = $"\"{resolved.Value.Schema}\".\"{resolved.Value.Name}\"";
            await using (var fill = new NpgsqlCommand($@"
INSERT INTO {materialization}
SELECT (jsonb_populate_record(m, jsonb_build_object('query_hash', '0x' || lpad(to_hex(n), 16, '0')))).*
FROM {materialization} AS m
CROSS JOIN generate_series(1, 3000) AS n;
{TimescaleSupport.EnableAggregateCompressionSql(IoDaily)};
SELECT compress_chunk(c) FROM show_chunks('{materialization}'::regclass) AS c;
ANALYZE {materialization};
ANALYZE collect.{QueryStatsIoDailyCount.Table};", connection)
            {
                /* Fills and compresses 180,000 rows, which takes over the default 30 seconds on a busy machine. The read under test keeps the default. */
                CommandTimeout = 180,
            })
            {
                await fill.ExecuteNonQueryAsync(ct);
            }

            var chunks = new HashSet<string>(StringComparer.Ordinal);
            await using (var names = new NpgsqlCommand(
                $"SELECT relname::text FROM pg_class WHERE oid IN (SELECT show_chunks('{materialization}'::regclass))", connection))
            {
                await using var reader = await names.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    chunks.Add(reader.GetString(0));
                }
            }

            Assert.True(chunks.Count > 4, $"The io daily needs several chunks, it has {chunks.Count}.");

            await using (var list = DayList(string.Empty))
            {
                Assert.Equal(uncounted, await list.ExecuteScalarAsync(ct));
            }

            await using var explain = DayList("EXPLAIN (ANALYZE, FORMAT JSON) ");
            var json = Convert.ToString(await explain.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture)!;
            using var plan = JsonDocument.Parse(json);
            var rows = LegacyQueryStoreDailyCopyDayListTests.RowsScanned(plan.RootElement[0].GetProperty("Plan"), chunks, withRemoved: false);
            Assert.True(rows is > 0 and <= asked, $"{asked} days took {rows} rows of the io daily: {json}");

            NpgsqlCommand DayList(string prefix)
            {
                var command = new NpgsqlCommand(prefix + QueryStatsIoDailyCount.CatchUpDaysSql(QueryStatsIoDailyCount.BoundarySql(QueryStatsIoDailyCount.BoundaryDays)), connection);
                command.Parameters.AddWithValue(oldest);
                command.Parameters.AddWithValue(QueryStatsIoDailyCount.CatchUpDays);
                return command;
            }
        });

    internal static async Task RepairAsync(NpgsqlConnection connection, DateTime day, CancellationToken ct) =>
        await RollupBackfill.RepairAsync(connection, IoDaily, day, day.AddDays(1), new RefreshDisclosure(_ => { }), ct);

    /// <summary>TimescaleDB's own forced refresh, the call an older build or an operator makes without the product's count handling.</summary>
    internal static async Task RefreshWithoutTheHookAsync(NpgsqlConnection connection, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{IoDaily}'::regclass, $1::timestamp, $2::timestamp, force => true)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    private static async Task InsertCountAsync(NpgsqlConnection connection, int server, DateTime day, int count, CancellationToken ct)
    {
        await using var insert = new NpgsqlCommand("INSERT INTO collect.query_stats_io_daily_cnt (server_id, bucket, unique_hashes) VALUES ($1, $2, $3)", connection);
        insert.Parameters.AddWithValue(server);
        insert.Parameters.AddWithValue(day);
        insert.Parameters.AddWithValue(count);
        await insert.ExecuteNonQueryAsync(ct);
    }

    internal static async Task<List<Stored>> ReadStoredAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT server_id, bucket, unique_hashes FROM collect.query_stats_io_daily_cnt ORDER BY bucket, server_id", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<Stored>();
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new Stored(reader.GetInt32(0), reader.GetDateTime(1), reader.GetInt32(2)));
        }

        return rows;
    }

    private static Task<List<Stored>> ReadLiveAsync(NpgsqlConnection connection, DateTime day, CancellationToken ct) => ReadLiveAsync(connection, new[] { day }, ct);

    private static Task<List<Stored>> ReadLiveAsync(NpgsqlConnection connection, DateTime a, DateTime b, DateTime c, CancellationToken ct) =>
        ReadLiveAsync(connection, new[] { a, b, c }, ct);

    /// <summary>The oracle: each server's distinct non-NULL hashes of each given day, counted from the io daily itself.</summary>
    private static async Task<List<Stored>> ReadLiveAsync(NpgsqlConnection connection, DateTime[] days, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            $"SELECT server_id, bucket, count(DISTINCT query_hash)::int FROM collect.{IoDaily} WHERE bucket = ANY($1) GROUP BY server_id, bucket ORDER BY bucket, server_id", connection);
        command.Parameters.AddWithValue(days.Select(d => DateTime.SpecifyKind(d, DateTimeKind.Unspecified)).ToArray());
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<Stored>();
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new Stored(reader.GetInt32(0), reader.GetDateTime(1), reader.GetInt32(2)));
        }

        return rows;
    }

    internal static Task SeedIoDailyAsync(NpgsqlConnection connection, int server, DateTime day, string? hash, string database, CancellationToken ct) =>
        SeedMaterializationAsync(connection, IoDaily, server, day, hash, database, ct);

    internal static Task SeedIoHourlyAsync(NpgsqlConnection connection, int server, DateTime hour, string? hash, CancellationToken ct) =>
        SeedMaterializationAsync(connection, IoHourly, server, hour, hash, "Sales", ct);

    /// <summary>The store's coverage with the io daily's invalidation log as its own refresh leaves it: only today and later are open. The seeds write the
    /// materializations past the refresh, so without this every seeded day reads as not built yet.</summary>
    internal static async Task<RollupCoverage> SettledCoverageAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        await using (var settle = source.CreateCommand($@"
DELETE FROM _timescaledb_catalog.continuous_aggs_hypertable_invalidation_log AS g USING _timescaledb_catalog.continuous_agg AS ca
WHERE ca.user_view_name = '{IoDaily}' AND g.hypertable_id = ca.raw_hypertable_id;
DELETE FROM _timescaledb_catalog.continuous_aggs_materialization_invalidation_log AS g USING _timescaledb_catalog.continuous_agg AS ca
WHERE ca.user_view_name = '{IoDaily}' AND g.materialization_id = ca.mat_hypertable_id;
INSERT INTO _timescaledb_catalog.continuous_aggs_materialization_invalidation_log (materialization_id, lowest_modified_value, greatest_modified_value)
SELECT ca.mat_hypertable_id, _timescaledb_functions.to_unix_microseconds(date_trunc('day', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'), 9223372036854775807
FROM _timescaledb_catalog.continuous_agg AS ca WHERE ca.user_view_name = '{IoDaily}'"))
        {
            await settle.ExecuteNonQueryAsync(ct);
        }

        return await TimescaleSupport.DetectRollupCoverageAsync(source, await TimescaleSupport.DetectRollupsAsync(source, ct), ct);
    }

    /// <summary>One row of a rollup's materialization: every column filled from its type, the key columns from the arguments.</summary>
    internal static async Task SeedMaterializationAsync(
        NpgsqlConnection connection, string view, int server, DateTime bucket, string? hash, string database, CancellationToken ct)
    {
        var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, view, ct);
        Assert.NotNull(materialization);
        var columns = new List<string>();
        var values = new List<string>();
        await using (var command = new NpgsqlCommand(
            "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position", connection))
        {
            command.Parameters.AddWithValue(materialization.Value.Schema);
            command.Parameters.AddWithValue(materialization.Value.Name);
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var column = reader.GetString(0);
                var type = reader.GetString(1);
                columns.Add("\"" + column + "\"");
                values.Add(column switch
                {
                    "server_id" => server.ToString(CultureInfo.InvariantCulture),
                    "server_name" => "'a11247'",
                    "database_name" => "$3",
                    "bucket" => "$1::timestamp",
                    "query_hash" => "$2::text",
                    _ when type is "bytea" => "'\\x01'::bytea",
                    _ when type is "text" or "character varying" => "'0x01'",
                    _ when type is "integer" or "bigint" or "smallint" or "numeric" or "double precision" or "real" => "1",
                    _ => "NULL",
                });
            }
        }

        await using var seed = new NpgsqlCommand(
            $"INSERT INTO \"{materialization.Value.Schema}\".\"{materialization.Value.Name}\" ({string.Join(", ", columns)}) VALUES ({string.Join(", ", values)})", connection);
        seed.Parameters.Add(new NpgsqlParameter { Value = DateTime.SpecifyKind(bucket, DateTimeKind.Unspecified), NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp });
        seed.Parameters.Add(new NpgsqlParameter { Value = (object?)hash ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
        seed.Parameters.Add(new NpgsqlParameter { Value = database, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
        Assert.Equal(1, await seed.ExecuteNonQueryAsync(ct));
    }

    /// <summary>
    /// Mints a scratch TimescaleDB store with the continuous aggregates, and runs the body with today's UTC date. The product reads the store's own <c>now()</c>
    /// for its boundary, so a body seeded at the boundary day fails when 00:00 UTC passes between its seed and the product's read (#10403). The body that fails with
    /// the store's UTC date changed since it started runs once more on a fresh store with fresh seeds, and midnight cannot pass twice in one body. A body that fails
    /// on the same date fails once.
    /// </summary>
    internal static async Task WithStoreAsync(
        Func<ScratchPostgres, NpgsqlConnection, DateTime, CancellationToken, Task> body, Func<NpgsqlConnection, CancellationToken, Task>? cleanup = null)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #11247 io daily count tests.");

        var midnight = new MidnightWatch();
        try
        {
            await RunOnceAsync(baseConnectionString!, body, midnight, cleanup);
        }
        catch when (midnight.Crossed)
        {
            midnight.Crossed = false;
            await RunOnceAsync(baseConnectionString!, body, midnight, cleanup);
        }
    }

    private sealed class MidnightWatch
    {
        public bool Crossed { get; set; }
    }

    private static async Task RunOnceAsync(
        string baseConnectionString, Func<ScratchPostgres, NpgsqlConnection, DateTime, CancellationToken, Task> body, MidnightWatch midnight,
        Func<NpgsqlConnection, CancellationToken, Task>? cleanup)
    {
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await PreparedStore.Aggregates.CloneAsync(baseConnectionString, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerA, "a11247-a", ct);

        DateTime today;
        await using (var clock = new NpgsqlCommand("SELECT (now() AT TIME ZONE 'UTC')::date::timestamp", connection))
        {
            today = (DateTime)(await clock.ExecuteScalarAsync(ct))!;
        }

        var bodySucceeded = false;
        try
        {
            await body(scratch, connection, today, ct);
            bodySucceeded = true;
        }
        catch
        {
            try
            {
                await using var clock = new NpgsqlCommand("SELECT (now() AT TIME ZONE 'UTC')::date::timestamp", connection);
                midnight.Crossed = (DateTime)(await clock.ExecuteScalarAsync(CancellationToken.None))! != today;
            }
            catch (Exception)
            {
                /* The body's exception is the one reported: a connection it broke cannot say whether midnight passed. */
            }

            throw;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, cleanup ?? (static (_, _) => Task.CompletedTask));
        }
    }
}
