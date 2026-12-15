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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints a scratch database, because it converts the collector tables to hypertables and sets a chunk width. */

/// <summary>
/// #11751: the merge of a raw event table's compressed chunks into one chunk per 7-day bucket, run against a TimescaleDB store. The table is
/// <c>cpu_utilization_stats</c>, one of the five (<see cref="DailyChunkMerge.EventMergeTables"/>), cut at the width each fact sets. Each fact reads an md5 over the
/// rows before and after the pass, and reads every chunk's name, range and compressed state, so a group left alone is shown unchanged.
/// </summary>
public sealed class EventChunkMergeLiveTests
{
    private const int ServerId = -1175101;
    private const string ServerName = "a11751";
    private const string Table = "cpu_utilization_stats";

    /// <summary>A Monday on the 7-day grid.</summary>
    private static readonly DateTime D0 = new(2026, 2, 2, 0, 0, 0, DateTimeKind.Unspecified);

    private sealed record ChunkState(string Name, DateTime Start, DateTime End, bool Compressed);

    /// <summary>Two weeks of compressed 12-hour chunks: the first week merges once the second is still inside the table's compress_after, then the second merges. Each merged chunk is 14 chunks wide, and the rows read the same throughout.</summary>
    [Fact]
    public Task TheTwelveHourTable_MergesFourteenChunkGroups_OnlyOnceClosed_AndTheRowsReadTheSame() =>
        WithStoreAsync("12 hours", async (connection, connectionString, ct) =>
        {
            await SeedAsync(connection, Slots(D0, 28, TimeSpan.FromHours(12)), ct);
            await CompressAllAsync(connection, ct);

            var before = await ReadChunksAsync(connection, ct);
            Assert.Equal(28, before.Count);
            Assert.All(before, c => Assert.True(c.Compressed && c.End - c.Start == TimeSpan.FromHours(12)));
            var rowsBefore = await Md5Async(connection, D0, D0.AddDays(14), ct);

            var early = await MergeAsync(connectionString, D0.AddDays(14).AddHours(6), ct);
            Assert.False(early.Skipped);
            Assert.Equal(1, early.Merged);
            Assert.Equal(0, early.Failed);
            Assert.Equal(0, early.LockSkipped);

            var middle = await ReadChunksAsync(connection, ct);
            Assert.Equal(15, middle.Count);
            Assert.Equal((D0, D0.AddDays(7)), (middle[0].Start, middle[0].End));
            Assert.All(middle.Skip(1), c => Assert.Equal(TimeSpan.FromHours(12), c.End - c.Start));
            Assert.All(middle, c => Assert.True(c.Compressed));
            Assert.Equal(rowsBefore, await Md5Async(connection, D0, D0.AddDays(14), ct));

            var late = await MergeAsync(connectionString, D0.AddDays(40), ct);
            Assert.Equal(1, late.Merged);
            Assert.Equal(0, late.Failed);

            var after = await ReadChunksAsync(connection, ct);
            Assert.Equal(2, after.Count);
            Assert.Equal((D0, D0.AddDays(7)), (after[0].Start, after[0].End));
            Assert.Equal((D0.AddDays(7), D0.AddDays(14)), (after[1].Start, after[1].End));
            Assert.All(after, c => Assert.True(c.Compressed));
            Assert.Equal(rowsBefore, await Md5Async(connection, D0, D0.AddDays(14), ct));

            var again = await MergeAsync(connectionString, D0.AddDays(40), ct);
            Assert.Equal(0, again.Merged);
            Assert.Equal(after, await ReadChunksAsync(connection, ct));
        });

    /// <summary>The group size follows the table's own width: a 6-hour table merges 28-chunk groups.</summary>
    [Fact]
    public Task TheSixHourTable_MergesTwentyEightChunkGroups_AndTheRowsReadTheSame() =>
        WithStoreAsync("6 hours", async (connection, connectionString, ct) =>
        {
            await SeedAsync(connection, Slots(D0, 28, TimeSpan.FromHours(6)), ct);
            await CompressAllAsync(connection, ct);

            var before = await ReadChunksAsync(connection, ct);
            Assert.Equal(28, before.Count);
            Assert.All(before, c => Assert.True(c.Compressed && c.End - c.Start == TimeSpan.FromHours(6)));
            var rowsBefore = await Md5Async(connection, D0, D0.AddDays(7), ct);

            var pass = await MergeAsync(connectionString, D0.AddDays(40), ct);
            Assert.False(pass.Skipped);
            Assert.Equal(1, pass.Merged);
            Assert.Equal(0, pass.Failed);

            var merged = Assert.Single(await ReadChunksAsync(connection, ct));
            Assert.Equal((D0, D0.AddDays(7)), (merged.Start, merged.End));
            Assert.True(merged.Compressed);
            Assert.Equal(rowsBefore, await Md5Async(connection, D0, D0.AddDays(7), ct));
        });

    /// <summary>A width that does not tile 7 days (5 hours) is never merged: every chunk keeps its name, range and state.</summary>
    [Fact]
    public Task AFiveHourTable_IsNotMerged_ItsChunksStayAsTheyWere() =>
        WithStoreAsync("5 hours", async (connection, connectionString, ct) =>
        {
            var instants = Enumerable.Range(0, 40).Select(i => D0.AddHours((5 * i) + 1)).ToList();
            await SeedAsync(connection, instants, ct);
            await CompressAllAsync(connection, ct);

            var before = await ReadChunksAsync(connection, ct);
            Assert.True(before.Count >= 36);
            Assert.All(before, c => Assert.True(c.Compressed && c.End - c.Start == TimeSpan.FromHours(5)));

            var pass = await MergeAsync(connectionString, D0.AddDays(60), ct);
            Assert.False(pass.Skipped);
            Assert.Equal(0, pass.Merged);
            Assert.Equal(0, pass.Failed);
            Assert.Equal(before, await ReadChunksAsync(connection, ct));
        });

    /// <summary>A lock held on one chunk of a 14-chunk group by a second session gives a lock timeout for that group, every chunk stays as it was, and the pass after the lock is released merges it.</summary>
    [Fact]
    public Task AHeldChunkLock_SkipsTheGroupWithItsChunksIntact_AndTheNextPassMergesIt() =>
        WithStoreAsync("12 hours", async (connection, connectionString, ct) =>
        {
            await SeedAsync(connection, Slots(D0, 14, TimeSpan.FromHours(12)), ct);
            await CompressAllAsync(connection, ct);

            var before = await ReadChunksAsync(connection, ct);
            Assert.Equal(14, before.Count);
            var rowsBefore = await Md5Async(connection, D0, D0.AddDays(7), ct);

            await using (var holder = new NpgsqlConnection(connectionString))
            {
                await holder.OpenAsync(ct);
                await using var transaction = await holder.BeginTransactionAsync(ct);
                await using (var hold = new NpgsqlCommand($"LOCK TABLE {before[7].Name} IN ACCESS SHARE MODE", holder, transaction))
                {
                    await hold.ExecuteNonQueryAsync(ct);
                }

                var held = await MergeAsync(connectionString, D0.AddDays(40), ct);
                Assert.False(held.Skipped);
                Assert.Equal(0, held.Merged);
                Assert.Equal(0, held.Failed);
                Assert.Equal(1, held.LockSkipped);
                Assert.Equal(before, await ReadChunksAsync(connection, ct));

                await transaction.RollbackAsync(ct);
            }

            var released = await MergeAsync(connectionString, D0.AddDays(40), ct);
            Assert.Equal(1, released.Merged);
            Assert.Equal(0, released.LockSkipped);

            var merged = Assert.Single(await ReadChunksAsync(connection, ct));
            Assert.Equal((D0, D0.AddDays(7)), (merged.Start, merged.End));
            Assert.True(merged.Compressed);
            Assert.Equal(rowsBefore, await Md5Async(connection, D0, D0.AddDays(7), ct));
        });

    /// <summary>
    /// A week with a chunk missing, a week with one uncompressed chunk and a week that holds a chunk of another width are left alone, every chunk as it was.
    /// Once the uncompressed chunk is compressed, only that whole week merges.
    /// </summary>
    [Fact]
    public Task APartialWeek_AnUncompressedWeek_AndAWeekWithAWiderChunk_AreLeftAlone_AndOnlyTheWholeOneMergesLater() =>
        WithStoreAsync("12 hours", async (connection, connectionString, ct) =>
        {
            var width = TimeSpan.FromHours(12);
            var weekA = Slots(D0, 14, width).Where((_, i) => i != 5);
            var weekB = Slots(D0.AddDays(7), 14, width);
            var weekC = Slots(D0.AddDays(14), 14, width).Skip(2);
            await SeedAsync(connection, weekA.Concat(weekB).Concat(weekC).ToList(), ct);

            /* Week C's first day is one 24-hour chunk, cut while the table's width is a day. */
            await SetChunkIntervalAsync(connection, "1 day", ct);
            await SeedAsync(connection, new[] { D0.AddDays(14).AddHours(6) }, ct);
            await SetChunkIntervalAsync(connection, "12 hours", ct);

            var chunks = await ReadChunksAsync(connection, ct);
            Assert.Equal(13 + 14 + 13, chunks.Count);
            Assert.Contains(chunks, c => c.Start == D0.AddDays(14) && c.End == D0.AddDays(15));

            var lastOfWeekB = chunks.Single(c => c.Start == D0.AddDays(13).AddHours(12));
            foreach (var chunk in chunks.Where(c => c.Name != lastOfWeekB.Name))
            {
                await CompressChunkAsync(connection, chunk.Name, ct);
            }

            var before = await ReadChunksAsync(connection, ct);
            var rowsBefore = await Md5Async(connection, D0, D0.AddDays(21), ct);

            var early = await MergeAsync(connectionString, D0.AddDays(60), ct);
            Assert.False(early.Skipped);
            Assert.Equal(0, early.Merged);
            Assert.Equal(0, early.Failed);
            Assert.Equal(0, early.LockSkipped);
            Assert.Equal(before, await ReadChunksAsync(connection, ct));

            await CompressChunkAsync(connection, lastOfWeekB.Name, ct);
            var later = await MergeAsync(connectionString, D0.AddDays(60), ct);
            Assert.Equal(1, later.Merged);
            Assert.Equal(0, later.Failed);

            var after = await ReadChunksAsync(connection, ct);
            Assert.Equal(13 + 1 + 13, after.Count);
            Assert.Single(after, c => c.Start == D0.AddDays(7) && c.End == D0.AddDays(14) && c.Compressed);
            Assert.Equal(13, after.Count(c => c.Start < D0.AddDays(7) && c.End - c.Start == width));
            Assert.Equal(12, after.Count(c => c.Start >= D0.AddDays(15) && c.End - c.Start == width));
            Assert.Equal(rowsBefore, await Md5Async(connection, D0, D0.AddDays(21), ct));
        });

    private static async Task<DailyChunkMerge.MergePassResult> MergeAsync(string connectionString, DateTime nowUtc, CancellationToken ct)
    {
        await using var dataSource = NpgsqlDataSource.Create(connectionString);
        return await DailyChunkMerge.MergeWeeksAsync(dataSource, null, nowUtc, () => false, ct);
    }

    /// <summary>One instant an hour into each of <paramref name="count"/> slots of <paramref name="width"/> from <paramref name="first"/>.</summary>
    private static List<DateTime> Slots(DateTime first, int count, TimeSpan width) =>
        Enumerable.Range(0, count).Select(i => first.AddTicks(width.Ticks * i).AddHours(1)).ToList();

    private static async Task SeedAsync(NpgsqlConnection connection, IReadOnlyList<DateTime> instants, CancellationToken ct)
    {
        foreach (var at in instants)
        {
            await using var insert = new NpgsqlCommand(@"
INSERT INTO collect.cpu_utilization_stats
    (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
VALUES ($1, $2, $3, $4, $2, 40, 5)", connection);
            insert.Parameters.AddWithValue(CollectionIdGenerator.Next());
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(at, DateTimeKind.Unspecified) });
            insert.Parameters.AddWithValue(ServerId);
            insert.Parameters.AddWithValue(ServerName);
            await insert.ExecuteNonQueryAsync(ct);
        }
    }

    /// <summary>An md5 over the text of every row in the range, in a fixed order, with the row count: equal values read the same rows. The range holds rows.</summary>
    private static async Task<(string Hash, long Rows)> Md5Async(NpgsqlConnection connection, DateTime start, DateTime end, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand(@"
SELECT md5(COALESCE(string_agg(t::text, E'\n' ORDER BY t::text), '')), count(*)
FROM collect.cpu_utilization_stats AS t
WHERE t.collection_time >= $1 AND t.collection_time < $2", connection);
        read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = start });
        read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = end });
        await using var reader = await read.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        var result = (reader.GetString(0), reader.GetInt64(1));
        Assert.True(result.Item2 > 0);
        return result;
    }

    private static async Task<List<ChunkState>> ReadChunksAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand($@"
SELECT format('%I.%I', c.chunk_schema, c.chunk_name), (c.range_start AT TIME ZONE 'UTC'), (c.range_end AT TIME ZONE 'UTC'), c.is_compressed
FROM timescaledb_information.chunks AS c
WHERE c.hypertable_schema = 'collect' AND c.hypertable_name = '{Table}'
ORDER BY c.range_start", connection);
        var chunks = new List<ChunkState>();
        await using var reader = await read.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            chunks.Add(new ChunkState(reader.GetString(0), reader.GetDateTime(1), reader.GetDateTime(2), reader.GetBoolean(3)));
        }

        return chunks;
    }

    private static async Task CompressAllAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var chunk in await ReadChunksAsync(connection, ct))
        {
            await CompressChunkAsync(connection, chunk.Name, ct);
        }
    }

    private static async Task CompressChunkAsync(NpgsqlConnection connection, string chunk, CancellationToken ct)
    {
        await using var compress = new NpgsqlCommand($"SELECT compress_chunk('{chunk}'::regclass, if_not_compressed => true)", connection);
        await compress.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Sets the table's chunk width. It governs only chunks created after the call.</summary>
    private static async Task SetChunkIntervalAsync(NpgsqlConnection connection, string interval, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($"SELECT set_chunk_time_interval('collect.{Table}'::regclass, INTERVAL '{interval}')", connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task WithStoreAsync(string interval, Func<NpgsqlConnection, string, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #11751 event chunk merge tests.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #11751 event chunk merge tests need TimescaleDB.");

        await using (var version = new NpgsqlCommand(DailyChunkMerge.ExtensionVersionSql, connection))
        {
            var installed = await version.ExecuteScalarAsync(ct) as string;
            Assert.SkipWhen(!DailyChunkMerge.IsMergeSupported(installed), "The live #11751 event chunk merge tests need TimescaleDB 2.19.0 or later.");
        }

        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        Assert.True(await TimescaleSupport.ApplyCompressionPolicyAsync(connection, null, ct) > 0);

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        await SetChunkIntervalAsync(connection, interval, ct);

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
