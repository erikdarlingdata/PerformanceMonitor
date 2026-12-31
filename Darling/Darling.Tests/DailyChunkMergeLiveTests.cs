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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints a scratch database, because it materializes continuous aggregates. */

/// <summary>
/// #11750: the merge of a daily rollup's compressed 1-day chunks into one 7-day chunk per week, run against a TimescaleDB store. The rollups are filled through
/// the product's own path (raw rows, the io hourly, the continuous aggregate refresh) so a read through the view returns the seeded rows, and each fact
/// reads the same rows before and after the pass.
/// </summary>
public sealed class DailyChunkMergeLiveTests
{
    private const int ServerId = -1175001;
    private const string ServerName = "a11750";
    private const string Database = "Sales";
    private const string IoDaily = TimescaleSupport.QueryStatsIoDailyView;
    private const string IoHourly = TimescaleSupport.QueryStatsIoHourlyView;
    private const string WaitDaily = TimescaleSupport.WaitStatsDailyView;

    /// <summary>A Monday on the week grid, so day offsets 0 and 7 open a week.</summary>
    private static readonly DateTime D0 = new(2026, 2, 2, 0, 0, 0, DateTimeKind.Unspecified);

    private sealed record ChunkState(string Name, DateTime Start, DateTime End, bool Compressed);

    /// <summary>Two weeks of compressed 1-day chunks merge into two 7-day compressed chunks, a read of the range returns the same rows before and after, and a second pass finds nothing to do.</summary>
    [Fact]
    public Task TwoCompressedWeeks_MergeIntoTwoWeekChunks_AndTheRangeReadsTheSame_AndARerunChangesNothing() =>
        WithStoreAsync(async (connection, connectionString, ct) =>
        {
            await SeedIoDaysAsync(connection, Enumerable.Range(0, 14).Select(i => D0.AddDays(i)), ct);
            await CompressAllAsync(connection, IoDaily, ct);

            var before = await ReadWeekChunksAsync(connection, IoDaily, ct);
            Assert.Equal(14, before.Count);
            Assert.All(before, c => Assert.True(c.Compressed && c.End - c.Start == TimeSpan.FromDays(1)));
            var rowsBefore = await ReadRowsAsync(connection, IoDaily, D0, D0.AddDays(14), ct);
            Assert.True(rowsBefore.Count > 0);

            var first = await MergeWeeksAsync(connectionString, D0.AddDays(40), () => false, ct);
            Assert.False(first.Skipped);
            Assert.Equal(2, first.Merged);
            Assert.Equal(0, first.Failed);
            Assert.Equal(0, first.LockSkipped);

            var after = await ReadWeekChunksAsync(connection, IoDaily, ct);
            Assert.Equal(2, after.Count);
            Assert.Equal(D0, after[0].Start);
            Assert.Equal(D0.AddDays(7), after[0].End);
            Assert.Equal(D0.AddDays(7), after[1].Start);
            Assert.Equal(D0.AddDays(14), after[1].End);
            Assert.All(after, c => Assert.True(c.Compressed));
            Assert.Subset(before.Select(c => c.Name).ToHashSet(), after.Select(c => c.Name).ToHashSet());

            var rowsAfter = await ReadRowsAsync(connection, IoDaily, D0, D0.AddDays(14), ct);
            Assert.Equal(rowsBefore, rowsAfter);

            var second = await MergeWeeksAsync(connectionString, D0.AddDays(40), () => false, ct);
            Assert.Equal(0, second.Merged);
            Assert.Equal(0, second.Failed);
            Assert.Equal(after, await ReadWeekChunksAsync(connection, IoDaily, ct));
        });

    /// <summary>A lock held on one chunk of the group gives a lock timeout for that group, its seven chunks stay as they were, and the pass after the lock is released merges them.</summary>
    [Fact]
    public Task AHeldChunkLock_SkipsTheGroupWithItsChunksIntact_AndTheNextPassMergesIt() =>
        WithStoreAsync(async (connection, connectionString, ct) =>
        {
            await SeedIoDaysAsync(connection, Enumerable.Range(0, 7).Select(i => D0.AddDays(i)), ct);
            await CompressAllAsync(connection, IoDaily, ct);

            var before = await ReadWeekChunksAsync(connection, IoDaily, ct);
            Assert.Equal(7, before.Count);
            var rowsBefore = await ReadRowsAsync(connection, IoDaily, D0, D0.AddDays(7), ct);
            Assert.True(rowsBefore.Count > 0);

            await using (var holder = new NpgsqlConnection(connectionString))
            {
                await holder.OpenAsync(ct);
                await using var transaction = await holder.BeginTransactionAsync(ct);
                await using (var hold = new NpgsqlCommand($"LOCK TABLE {before[3].Name} IN ACCESS SHARE MODE", holder, transaction))
                {
                    await hold.ExecuteNonQueryAsync(ct);
                }

                var held = await MergeWeeksAsync(connectionString, D0.AddDays(40), () => false, ct);
                Assert.False(held.Skipped);
                Assert.Equal(0, held.Merged);
                Assert.Equal(0, held.Failed);
                Assert.Equal(1, held.LockSkipped);
                Assert.Equal(before, await ReadWeekChunksAsync(connection, IoDaily, ct));

                await transaction.RollbackAsync(ct);
            }

            var released = await MergeWeeksAsync(connectionString, D0.AddDays(40), () => false, ct);
            Assert.Equal(1, released.Merged);
            Assert.Equal(0, released.LockSkipped);

            var after = await ReadWeekChunksAsync(connection, IoDaily, ct);
            var merged = Assert.Single(after);
            Assert.Equal(D0, merged.Start);
            Assert.Equal(D0.AddDays(7), merged.End);
            Assert.True(merged.Compressed);
            Assert.Equal(rowsBefore, await ReadRowsAsync(connection, IoDaily, D0, D0.AddDays(7), ct));
        });

    /// <summary>A week whose merge fails goes behind the weeks that have not failed, so a pass with time for one group reaches the newer week, and a merge that succeeds takes it off that list.</summary>
    [Fact]
    public Task AFailedWeek_GoesBehindTheOthersInTheNextPass() =>
        WithStoreAsync(async (connection, connectionString, ct) =>
        {
            await SeedIoDaysAsync(connection, Enumerable.Range(0, 14).Select(i => D0.AddDays(i)), ct);
            await CompressAllAsync(connection, IoDaily, ct);
            var older = (await ReadWeekChunksAsync(connection, IoDaily, ct))[0].Name;

            static Func<bool> OneGroup()
            {
                var asked = 0;
                return () => asked++ > 0;
            }

            await using (var freeze = new NpgsqlCommand($"SELECT _timescaledb_functions.freeze_chunk('{older}'::regclass)", connection))
            {
                await freeze.ExecuteNonQueryAsync(ct);
            }

            var first = await MergeWeeksAsync(connectionString, D0.AddDays(40), OneGroup(), ct);
            Assert.Equal((0, 1, 1), (first.Merged, first.Failed, first.Deferred));

            var second = await MergeWeeksAsync(connectionString, D0.AddDays(40), OneGroup(), ct);
            Assert.Equal((1, 0, 1), (second.Merged, second.Failed, second.Deferred));

            await using (var unfreeze = new NpgsqlCommand($"SELECT _timescaledb_functions.unfreeze_chunk('{older}'::regclass)", connection))
            {
                await unfreeze.ExecuteNonQueryAsync(ct);
            }

            var third = await MergeWeeksAsync(connectionString, D0.AddDays(40), OneGroup(), ct);
            Assert.Equal((1, 0, 0), (third.Merged, third.Failed, third.Deferred));
        });

    /// <summary>A week with an uncompressed chunk, a week with a day missing and a week still inside the quiet span are left alone, and once the first is compressed and time has passed, only the whole weeks merge.</summary>
    [Fact]
    public Task APartialWeek_AnUncompressedWeek_AndAYoungWeek_AreLeftAlone_AndOnlyTheWholeOnesMergeLater() =>
        WithStoreAsync(async (connection, connectionString, ct) =>
        {
            var holeDay = D0.AddDays(11);
            var days = Enumerable.Range(0, 21).Select(i => D0.AddDays(i)).Where(d => d != holeDay).ToList();
            await SeedIoDaysAsync(connection, days, ct);

            var all = await ReadWeekChunksAsync(connection, IoDaily, ct);
            Assert.Equal(20, all.Count);
            var lastOfFirstWeek = all.Single(c => c.Start == D0.AddDays(6));
            foreach (var chunk in all.Where(c => c.Start != lastOfFirstWeek.Start))
            {
                await CompressChunkAsync(connection, chunk.Name, ct);
            }

            var before = await ReadWeekChunksAsync(connection, IoDaily, ct);
            var rowsBefore = await ReadRowsAsync(connection, IoDaily, D0, D0.AddDays(21), ct);
            Assert.True(rowsBefore.Count > 0);

            var early = await MergeWeeksAsync(connectionString, D0.AddDays(24), () => false, ct);
            Assert.False(early.Skipped);
            Assert.Equal(0, early.Merged);
            Assert.Equal(0, early.Failed);
            Assert.Equal(before, await ReadWeekChunksAsync(connection, IoDaily, ct));

            await CompressChunkAsync(connection, lastOfFirstWeek.Name, ct);
            var later = await MergeWeeksAsync(connectionString, D0.AddDays(40), () => false, ct);
            Assert.Equal(2, later.Merged);
            Assert.Equal(0, later.Failed);

            var after = await ReadWeekChunksAsync(connection, IoDaily, ct);
            Assert.Equal(8, after.Count);
            Assert.Equal((D0, D0.AddDays(7)), (after[0].Start, after[0].End));
            Assert.All(after.Skip(1).Take(6), c => Assert.Equal(TimeSpan.FromDays(1), c.End - c.Start));
            Assert.DoesNotContain(after, c => c.Start == holeDay);
            Assert.Equal((D0.AddDays(14), D0.AddDays(21)), (after[7].Start, after[7].End));
            Assert.Equal(rowsBefore, await ReadRowsAsync(connection, IoDaily, D0, D0.AddDays(21), ct));
        });

    /// <summary>The wait totals daily does not compress: its week merges only once the whole week is past the daily refresh window, and reads the same after.</summary>
    [Fact]
    public Task TheWaitTotalsDaily_MergesItsWeek_OnlyOncePastTheRefreshWindow_AndReadsTheSame() =>
        WithStoreAsync(async (connection, connectionString, ct) =>
        {
            await SeedWaitDaysAsync(connection, Enumerable.Range(0, 7).Select(i => D0.AddDays(i)), ct);

            var before = await ReadWeekChunksAsync(connection, WaitDaily, ct);
            Assert.Equal(7, before.Count);
            Assert.All(before, c => Assert.False(c.Compressed));
            var rowsBefore = await ReadRowsAsync(connection, WaitDaily, D0, D0.AddDays(7), ct);
            Assert.True(rowsBefore.Count > 0);

            var inside = await MergeWeeksAsync(connectionString, D0.AddDays(7).AddDays(4), () => false, ct);
            Assert.False(inside.Skipped);
            Assert.Equal(0, inside.Merged);
            Assert.Equal(before, await ReadWeekChunksAsync(connection, WaitDaily, ct));

            var past = await MergeWeeksAsync(connectionString, D0.AddDays(13), () => false, ct);
            Assert.Equal(1, past.Merged);
            Assert.Equal(0, past.Failed);

            var merged = Assert.Single(await ReadWeekChunksAsync(connection, WaitDaily, ct));
            Assert.Equal((D0, D0.AddDays(7)), (merged.Start, merged.End));
            Assert.False(merged.Compressed);
            Assert.Equal(rowsBefore, await ReadRowsAsync(connection, WaitDaily, D0, D0.AddDays(7), ct));
        });

    /// <summary>A spent time share stops the pass after the oldest group, the rest is counted as left for the next pass, and the next pass merges it.</summary>
    [Fact]
    public Task ASpentTimeShare_StopsAfterTheOldestGroup_AndTheNextPassTakesTheRest() =>
        WithStoreAsync(async (connection, connectionString, ct) =>
        {
            await SeedIoDaysAsync(connection, Enumerable.Range(0, 14).Select(i => D0.AddDays(i)), ct);
            await CompressAllAsync(connection, IoDaily, ct);

            var asked = 0;
            var first = await MergeWeeksAsync(connectionString, D0.AddDays(40), () => asked++ >= 1, ct);
            Assert.Equal(1, first.Merged);
            Assert.Equal(1, first.Deferred);

            var middle = await ReadWeekChunksAsync(connection, IoDaily, ct);
            Assert.Equal(8, middle.Count);
            Assert.Equal((D0, D0.AddDays(7)), (middle[0].Start, middle[0].End));
            Assert.All(middle.Skip(1), c => Assert.Equal(TimeSpan.FromDays(1), c.End - c.Start));

            var second = await MergeWeeksAsync(connectionString, D0.AddDays(40), () => false, ct);
            Assert.Equal(1, second.Merged);
            Assert.Equal(0, second.Deferred);
            Assert.Equal(2, (await ReadWeekChunksAsync(connection, IoDaily, ct)).Count);
        });

    private static async Task<DailyChunkMerge.MergePassResult> MergeWeeksAsync(string connectionString, DateTime nowUtc, Func<bool> budgetSpent, CancellationToken ct)
    {
        await using var dataSource = NpgsqlDataSource.Create(connectionString);
        return await DailyChunkMerge.MergeWeeksAsync(dataSource, null, nowUtc, budgetSpent, ct);
    }

    /// <summary>Raw rows for each day (two queries, so a day carries more than one rollup row), then the io hourly and the io daily refreshed over the span.</summary>
    private static async Task SeedIoDaysAsync(NpgsqlConnection connection, IEnumerable<DateTime> days, CancellationToken ct)
    {
        var list = days.OrderBy(d => d).ToList();
        for (var i = 0; i < list.Count; i++)
        {
            await InsertQueryStatsAsync(connection, list[i].AddHours(12), $"h{i:D4}a", 1000 + i, 5 + i, ct);
            await InsertQueryStatsAsync(connection, list[i].AddHours(13), $"h{i:D4}b", 2000 + i, 7 + i, ct);
        }

        await RefreshAsync(connection, IoHourly, list[0], list[^1].AddDays(1), ct);
        await RefreshAsync(connection, IoDaily, list[0], list[^1].AddDays(1), ct);
    }

    private static async Task SeedWaitDaysAsync(NpgsqlConnection connection, IEnumerable<DateTime> days, CancellationToken ct)
    {
        var list = days.OrderBy(d => d).ToList();
        for (var i = 0; i < list.Count; i++)
        {
            await using var insert = new NpgsqlCommand(@"
INSERT INTO collect.wait_stats
    (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, sample_interval_seconds)
VALUES ($1, $2, $3, $4, $5, $6, $7, 60)", connection);
            insert.Parameters.AddWithValue(CollectionIdGenerator.Next());
            insert.Parameters.AddWithValue(DarlingMcpTestData.TruncateToSeconds(list[i].AddHours(12)));
            insert.Parameters.AddWithValue(ServerId);
            insert.Parameters.AddWithValue(ServerName);
            insert.Parameters.AddWithValue("PAGEIOLATCH_SH");
            insert.Parameters.AddWithValue(10L + i);
            insert.Parameters.AddWithValue(100L + i);
            await insert.ExecuteNonQueryAsync(ct);
        }

        await RefreshAsync(connection, WaitDaily, list[0], list[^1].AddDays(1), ct);
    }

    private static async Task InsertQueryStatsAsync(NpgsqlConnection connection, DateTime at, string hash, long workerUs, long executions, CancellationToken ct)
    {
        await using var insert = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8, $9, 60)", connection);
        insert.Parameters.AddWithValue(CollectionIdGenerator.Next());
        insert.Parameters.AddWithValue(DarlingMcpTestData.TruncateToSeconds(at));
        insert.Parameters.AddWithValue(ServerId);
        insert.Parameters.AddWithValue(ServerName);
        insert.Parameters.AddWithValue(Database);
        insert.Parameters.AddWithValue(hash);
        insert.Parameters.AddWithValue("0x" + hash);
        insert.Parameters.AddWithValue(workerUs);
        insert.Parameters.AddWithValue(executions);
        await insert.ExecuteNonQueryAsync(ct);
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    /// <summary>The rows of <paramref name="view"/> over the range, each as its text, in a fixed order: equal lists read the same rows.</summary>
    private static async Task<List<string>> ReadRowsAsync(NpgsqlConnection connection, string view, DateTime start, DateTime end, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand(
            $"SELECT t::text FROM (SELECT * FROM collect.{view} WHERE bucket >= $1 AND bucket < $2) AS t ORDER BY t::text", connection);
        read.Parameters.AddWithValue(start);
        read.Parameters.AddWithValue(end);
        var rows = new List<string>();
        await using var reader = await read.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(reader.GetString(0));
        }

        return rows;
    }

    private static async Task<List<ChunkState>> ReadWeekChunksAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand($@"
SELECT format('%I.%I', c.chunk_schema, c.chunk_name), (c.range_start AT TIME ZONE 'UTC'), (c.range_end AT TIME ZONE 'UTC'), c.is_compressed
FROM timescaledb_information.continuous_aggregates AS ca
JOIN timescaledb_information.chunks AS c
  ON  c.hypertable_schema = ca.materialization_hypertable_schema
  AND c.hypertable_name = ca.materialization_hypertable_name
WHERE ca.view_schema = 'collect' AND ca.view_name = '{view}'
ORDER BY c.range_start", connection);
        var chunks = new List<ChunkState>();
        await using var reader = await read.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            chunks.Add(new ChunkState(reader.GetString(0), reader.GetDateTime(1), reader.GetDateTime(2), reader.GetBoolean(3)));
        }

        return chunks;
    }

    private static async Task CompressAllAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        foreach (var chunk in await ReadWeekChunksAsync(connection, view, ct))
        {
            await CompressChunkAsync(connection, chunk.Name, ct);
        }
    }

    private static async Task CompressChunkAsync(NpgsqlConnection connection, string chunk, CancellationToken ct)
    {
        await using var compress = new NpgsqlCommand($"SELECT compress_chunk('{chunk}'::regclass, if_not_compressed => true)", connection);
        await compress.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Sets one aggregate's materialization chunk width. It governs only chunks created after the call, so it runs before the first refresh.</summary>
    private static async Task SetChunkIntervalAsync(NpgsqlConnection connection, string view, string interval, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($@"
SELECT set_chunk_time_interval(format('%I.%I', ca.materialization_hypertable_schema, ca.materialization_hypertable_name)::regclass, INTERVAL '{interval}')
FROM timescaledb_information.continuous_aggregates AS ca
WHERE ca.view_schema = 'collect' AND ca.view_name = '{view}'", connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task WithStoreAsync(Func<NpgsqlConnection, string, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #11750 daily chunk merge tests.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #11750 daily chunk merge tests need TimescaleDB.");

        await using (var version = new NpgsqlCommand(DailyChunkMerge.ExtensionVersionSql, connection))
        {
            var installed = await version.ExecuteScalarAsync(ct) as string;
            Assert.SkipWhen(!DailyChunkMerge.IsMergeSupported(installed), "The live #11750 daily chunk merge tests need TimescaleDB 2.19.0 or later.");
        }

        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await ScratchPostgres.StopSchedulerAsync(connection, ct);

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        await TimescaleSupport.EnsureAggregateCompressionAsync(connection, null, ct);
        await SetChunkIntervalAsync(connection, IoDaily, "1 day", ct);
        await SetChunkIntervalAsync(connection, WaitDaily, "1 day", ct);

        var bodySucceeded = false;
        try
        {
            await body(connection, scratch.ConnectionString, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
