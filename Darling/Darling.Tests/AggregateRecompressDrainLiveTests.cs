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
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres, so none is [Collection("live-postgres")]. */

/// <summary>
/// #10007: an aggregate whose compression order changed (V279, V294, V324) keeps every chunk compressed before the change in the old order,
/// because the change is catalog-only. The drain that serves perfmon_stats (#5574) also recompresses those chunks in the hypertable's current
/// settings, one at a time, newest first. These facts run it on a real TimescaleDB store: chunks compressed in <c>bucket DESC</c> converge to the
/// hypertable's order with every row kept, a second run has nothing left, and an aggregate with no <c>applied</c> history row is not touched.
/// </summary>
public sealed class AggregateRecompressDrainLiveTests
{
    /* #10226: the query io daily is the live plan cache daily, on the compression band in V324's order. The frozen interval daily has no compression
       policy on a fresh store, so the drain leaves it out. */
    private const string View = TimescaleSupport.QueryStatsIoDailyView;
    private const string UntouchedView = TimescaleSupport.QueryStatsDailyView;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const string Hash = "7e6f6c4b2f0e4d6e8f1a2b3c4d5e6f70";

    [Fact]
    public async Task ChunksCompressedInTheOldOrder_ConvergeToTheHypertablesOrder_KeepEveryRow_ASecondRunHasNothingLeft_AndAnAggregateWithNoAppliedRowIsUntouched()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the #10007 recompress pins (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "The recompress moves a continuous aggregate's chunks, which needs TimescaleDB.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            await TimescaleSupport.EnsureAggregateCompressionAsync(connection, null, ct);
            await ExecAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);

            /* Both plan cache dailies are put back to what a store from before V324 has: compressed in the bucket order. */
            foreach (var view in new[] { View, UntouchedView })
            {
                await ExecAsync(connection, AlterSql(view, "bucket DESC"), ct);
            }

            var relations = new Dictionary<string, string>();
            foreach (var view in new[] { View, UntouchedView })
            {
                var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, view, ct);
                Assert.NotNull(materialization);
                var relation = $"\"{materialization.Value.Schema}\".\"{materialization.Value.Name}\"";
                relations[view] = relation;
                var seed = await SeedSqlAsync(connection, materialization.Value.Schema, materialization.Value.Name, relation, ct);

                /* Three daily buckets in each of two seeds, a month apart, so the rollup holds more than one chunk. */
                await ExecSeedAsync(connection, seed, LiveClock.Now().Date.AddDays(-20), ct);
                await ExecSeedAsync(connection, seed, LiveClock.Now().Date.AddDays(-50), ct);
                await CompressAllAsync(connection, relation, ct);
            }

            /* V324's move: the plan cache daily gets the hash order and an applied row. The other daily keeps the old order and has no row. */
            await ExecAsync(connection, AlterSql(View, PlanCacheDailyCompressionOrder.OrderBy), ct);
            await ExecAsync(connection,
                $"INSERT INTO collect.aggregate_compression_order_history (changed_at, view_name, compress_orderby, outcome) VALUES (now() AT TIME ZONE 'UTC', '{View}', '{PlanCacheDailyCompressionOrder.OrderBy}', 'applied')", ct);

            var chunksBefore = await ChunkSettingsAsync(connection, View, ct);
            Assert.True(chunksBefore.Count >= 2, "the seed has to fill more than one chunk");
            var wanted = await HypertableSettingsAsync(connection, View, ct);
            Assert.All(chunksBefore, chunk => Assert.NotEqual(wanted, chunk.Settings));
            var untouchedBefore = await ChunkSettingsAsync(connection, UntouchedView, ct);

            await ExecAsync(connection, $"CREATE TEMP TABLE snapshot_view AS SELECT * FROM {relations[View]}", ct);
            await ExecAsync(connection, $"CREATE TEMP TABLE snapshot_untouched AS SELECT * FROM {relations[UntouchedView]}", ct);

            var logger = new CapturingTestLogger();
            var pauses = new List<TimeSpan>();
            var drain = new PerfmonRegroupDrain(
                async token =>
                {
                    var drainConnection = new NpgsqlConnection(scratch.ConnectionString);
                    await drainConnection.OpenAsync(token);
                    return drainConnection;
                },
                logger, TimescaleSupport.PerfmonRegroupReachDays, TimeSpan.Zero,
                (pause, _) =>
                {
                    pauses.Add(pause);
                    return Task.CompletedTask;
                });

            var first = await drain.RunAggregatesDetailedAsync(ct);
            Assert.Equal(chunksBefore.Count, first.Done);
            Assert.Equal(PerfmonRegroupRunEnd.NothingLeft, first.End);

            /* (a) every chunk carries the hypertable's settings, and they are still the hash order. */
            var chunksAfter = await ChunkSettingsAsync(connection, View, ct);
            Assert.Equal(chunksBefore.Select(c => c.Chunk).OrderBy(c => c, StringComparer.Ordinal), chunksAfter.Select(c => c.Chunk).OrderBy(c => c, StringComparer.Ordinal));
            Assert.All(chunksAfter, chunk => Assert.Equal(wanted, chunk.Settings));
            Assert.Equal(wanted, await HypertableSettingsAsync(connection, View, ct));
            Assert.Contains("query_hash", wanted, StringComparison.Ordinal);

            /* (b) the rows are the rows from before, both ways. */
            Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM (SELECT * FROM {relations[View]} EXCEPT ALL SELECT * FROM snapshot_view) AS x", ct));
            Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM (SELECT * FROM snapshot_view EXCEPT ALL SELECT * FROM {relations[View]}) AS x", ct));

            /* (c) a second run finds nothing, and pauses only between chunks. */
            var second = await drain.RunAggregatesDetailedAsync(ct);
            Assert.Equal(0, second.Done);
            Assert.Equal(PerfmonRegroupRunEnd.NothingLeft, second.End);
            Assert.Equal(chunksBefore.Count - 1, pauses.Count);

            /* (d) an aggregate with no applied row keeps its chunks as they were, and its rows. */
            Assert.Equal(untouchedBefore, await ChunkSettingsAsync(connection, UntouchedView, ct));
            Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM (SELECT * FROM {relations[UntouchedView]} EXCEPT ALL SELECT * FROM snapshot_untouched) AS x", ct));

            /* One Information line per chunk rewritten, which names the view. */
            Assert.Equal(chunksBefore.Count, logger.Lines.Count(line => line.StartsWith("Information:", StringComparison.Ordinal)
                && line.Contains($"re-grouped {View} chunk", StringComparison.Ordinal)));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* ---------------- candidate read and busy chunks (#10007) ---------------- */

    /// <summary>
    /// The candidate read leaves out what the drain must not rewrite: a chunk past the reach, a chunk retention drops within the margin, and an
    /// aggregate with no compression policy job. Both jobs are found by the aggregate's VIEW name, because that is where
    /// <c>timescaledb_information.jobs</c> lists them, so a retention policy on the aggregate clamps the reach and a removed compression
    /// policy leaves the aggregate out and names it. The expected set comes from the chunk catalog's own range_end, so the facts do not
    /// depend on the chunk interval the store picked.
    /// </summary>
    [Fact]
    public async Task TheCandidateRead_LeavesOutAChunkPastTheReach_AChunkRetentionIsAboutToDrop_AndAnAggregateWithNoCompressionPolicyOrAPausedOne()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the #10007 recompress pins (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            if (await PrepareOldOrderAsync(connection, scratch.ConnectionString, ct) is null)
            {
                Assert.Skip("The recompress moves a continuous aggregate's chunks, which needs TimescaleDB.");
            }

            var all = await ChunksEndingAfterAsync(connection, View, 3650, ct);
            Assert.True(all.Count >= 2, "the seed has to fill more than one chunk");
            Assert.Equal(1L, await ScalarAsync(connection,
                $"SELECT count(*) FROM timescaledb_information.jobs WHERE proc_name = 'policy_compression' AND hypertable_schema = 'collect' AND hypertable_name = '{View}'", ct));

            /* A chunk outside the reach: 30 days leaves the seed from 50 days ago out and keeps the one from 20 days ago. */
            var inReach = await ChunksEndingAfterAsync(connection, View, 30, ct);
            Assert.NotEmpty(inReach);
            Assert.True(inReach.Count < all.Count, "the 50-day-old seed has to fall outside a 30-day reach");
            var outsideReach = await TimescaleSupport.ReadAggregateRecompressCandidatesAsync(connection, null, 30, ct);
            Assert.Equal(inReach.OrderBy(c => c, StringComparer.Ordinal), outsideReach.Candidates.Select(c => c.Chunk).OrderBy(c => c, StringComparer.Ordinal));

            /* A retention policy of 40 days on the aggregate leaves the reach at 40 less the 7-day margin, so the 90-day reach reads like 33 days.
               Without the job found by the view name the clamp never applies and the 50-day chunk stays a candidate. */
            await ExecAsync(connection, $"SELECT add_retention_policy('collect.{View}', drop_after => INTERVAL '40 days')", ct);
            var clamped = await ChunksEndingAfterAsync(connection, View, TimescaleSupport.AggregateRecompressReachDays, ct, retentionDays: 40 - TimescaleSupport.AggregateRecompressRetentionMarginDays);
            Assert.True(clamped.Count < all.Count);
            var withRetention = await TimescaleSupport.ReadAggregateRecompressCandidatesAsync(connection, null, TimescaleSupport.AggregateRecompressReachDays, ct);
            Assert.Equal(clamped.OrderBy(c => c, StringComparer.Ordinal), withRetention.Candidates.Select(c => c.Chunk).OrderBy(c => c, StringComparer.Ordinal));

            /* A retention policy so short that every chunk is inside the margin leaves the aggregate with no candidate. */
            await ExecAsync(connection, $"SELECT remove_retention_policy('collect.{View}')", ct);
            await ExecAsync(connection, $"SELECT add_retention_policy('collect.{View}', drop_after => INTERVAL '5 days')", ct);
            Assert.Empty((await TimescaleSupport.ReadAggregateRecompressCandidatesAsync(connection, null, TimescaleSupport.AggregateRecompressReachDays, ct)).Candidates);
            await ExecAsync(connection, $"SELECT remove_retention_policy('collect.{View}')", ct);

            /* A compression policy job that is paused (scheduled = false) compresses nothing, so it counts as none: a chunk the drain left
               uncompressed would wait for someone to arm it. Armed again, the aggregate is read as before. */
            var jobId = await ScalarAsync(connection,
                $"SELECT job_id FROM timescaledb_information.jobs WHERE proc_name = 'policy_compression' AND hypertable_schema = 'collect' AND hypertable_name = '{View}'", ct);
            await ExecAsync(connection, $"SELECT alter_job({jobId}, scheduled => false)", ct);
            var paused = await TimescaleSupport.ReadAggregateRecompressCandidatesAsync(connection, null, TimescaleSupport.AggregateRecompressReachDays, ct);
            Assert.Empty(paused.Candidates);
            Assert.Equal(new[] { View }, paused.LeftOutNoCompressionPolicy);
            await ExecAsync(connection, $"SELECT alter_job({jobId}, scheduled => true)", ct);
            Assert.NotEmpty((await TimescaleSupport.ReadAggregateRecompressCandidatesAsync(connection, null, TimescaleSupport.AggregateRecompressReachDays, ct)).Candidates);

            /* No compression policy job: left out, and named. */
            await ExecAsync(connection, $"SELECT remove_compression_policy('collect.{View}')", ct);
            var noPolicy = await TimescaleSupport.ReadAggregateRecompressCandidatesAsync(connection, null, TimescaleSupport.AggregateRecompressReachDays, ct);
            Assert.Empty(noPolicy.Candidates);
            Assert.Equal(new[] { View }, noPolicy.LeftOutNoCompressionPolicy);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// A chunk another connection holds (ACCESS SHARE in an open transaction, a reader) is skipped at the probe: the drain waits the 3 s lock
    /// timeout, runs no decompress, and the chunk is untouched with its heap the size it was. The third lost rewrite ends it: one Warning,
    /// and a fourth run does not even probe it. The chunks nobody holds are recompressed on the first run.
    /// </summary>
    [Fact]
    public async Task ABusyAggregateChunk_IsSkippedAtTheProbe_WithNoDecompress_AndGivenUpAfterThreeLostRewrites()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the #10007 recompress pins (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            if (await PrepareOldOrderAsync(connection, scratch.ConnectionString, ct) is null)
            {
                Assert.Skip("The recompress moves a continuous aggregate's chunks, which needs TimescaleDB.");
            }

            var before = await ChunkSettingsAsync(connection, View, ct);
            var held = (await TimescaleSupport.ReadAggregateRecompressCandidatesAsync(connection, null, TimescaleSupport.AggregateRecompressReachDays, ct)).Candidates[0].Chunk;
            var heapBefore = await ScalarAsync(connection, $"SELECT pg_total_relation_size('{held}'::regclass)", ct);
            await using var reader = new NpgsqlConnection(scratch.ConnectionString);
            await reader.OpenAsync(ct);
            await ExecAsync(reader, "BEGIN", ct);
            await ExecAsync(reader, $"LOCK TABLE {held} IN ACCESS SHARE MODE", ct);

            var logger = new CapturingTestLogger();
            var drain = NewDrain(scratch.ConnectionString, logger, statementTimeoutSeconds: TimescaleSupport.PerfmonRegroupStatementTimeoutSeconds, lockTimeoutOverride: null);
            var first = await drain.RunAggregatesDetailedAsync(ct);
            Assert.Equal(before.Count - 1, first.Done);
            Assert.Equal(PerfmonRegroupRunEnd.AllSkipped, first.End);
            Assert.DoesNotContain(logger.Lines, line => line.Contains("(decompress)", StringComparison.Ordinal));
            Assert.Single(logger.Lines, line => line.Contains("(probe)", StringComparison.Ordinal) && line.Contains("not changed this pass", StringComparison.Ordinal) && line.Contains(held, StringComparison.Ordinal));
            Assert.Equal(heapBefore, await ScalarAsync(connection, $"SELECT pg_total_relation_size('{held}'::regclass)", ct));
            var afterFirst = await ChunkSettingsAsync(connection, View, ct);
            Assert.Equal(before.Single(c => c.Chunk == held).Settings, afterFirst.Single(c => c.Chunk == held).Settings);
            Assert.Equal(0, logger.CountAtLevel(Microsoft.Extensions.Logging.LogLevel.Warning));

            await drain.RunAggregatesDetailedAsync(ct);
            await drain.RunAggregatesDetailedAsync(ct);
            Assert.Single(logger.Lines, line => line.StartsWith("Warning:", StringComparison.Ordinal) && line.Contains("lost its rewrite to a busy lock 3 times", StringComparison.Ordinal) && line.Contains(held, StringComparison.Ordinal));
            Assert.DoesNotContain(logger.Lines, line => line.Contains("(decompress)", StringComparison.Ordinal));

            var linesBefore = logger.Lines.Count;
            var fourth = await drain.RunAggregatesDetailedAsync(ct);
            Assert.Equal(0, fourth.Done);
            Assert.Equal(PerfmonRegroupRunEnd.AllSkipped, fourth.End);
            Assert.DoesNotContain(logger.Lines.Skip(linesBefore), line => line.Contains("(probe)", StringComparison.Ordinal));

            await ExecAsync(reader, "ROLLBACK", ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// An aggregate chunk whose decompress waits behind a held lock until its statement cap (2 s here, 30 minutes in production) is given up
    /// for the life of the process: the other chunks are recompressed, the capped one is untouched, and a second run does not try it.
    /// </summary>
    [Fact]
    public async Task AnAggregateChunkWhoseDecompressTimesOut_IsLeftAlone_AndNotTriedAgain()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the #10007 recompress pins (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            if (await PrepareOldOrderAsync(connection, scratch.ConnectionString, ct) is null)
            {
                Assert.Skip("The recompress moves a continuous aggregate's chunks, which needs TimescaleDB.");
            }

            var before = await ChunkSettingsAsync(connection, View, ct);
            var held = (await TimescaleSupport.ReadAggregateRecompressCandidatesAsync(connection, null, TimescaleSupport.AggregateRecompressReachDays, ct)).Candidates[0].Chunk;
            await using var reader = new NpgsqlConnection(scratch.ConnectionString);
            await reader.OpenAsync(ct);
            await ExecAsync(reader, "BEGIN", ct);
            await ExecAsync(reader, $"LOCK TABLE {held} IN ROW EXCLUSIVE MODE", ct);

            var logger = new CapturingTestLogger();
            var drain = NewDrain(scratch.ConnectionString, logger, statementTimeoutSeconds: 2, lockTimeoutOverride: PerfmonRegroupLiveSupport.LockTimeoutFarAboveTheCap);
            var first = await drain.RunAggregatesDetailedAsync(ct);
            Assert.Equal(before.Count - 1, first.Done);
            Assert.Single(logger.Lines, line => line.Contains("could not be decompressed within 2 s", StringComparison.Ordinal) && line.Contains(held, StringComparison.Ordinal));
            Assert.Equal(before.Single(c => c.Chunk == held).Settings, (await ChunkSettingsAsync(connection, View, ct)).Single(c => c.Chunk == held).Settings);

            var linesBefore = logger.Lines.Count;
            var second = await drain.RunAggregatesDetailedAsync(ct);
            Assert.Equal(0, second.Done);
            Assert.Equal(PerfmonRegroupRunEnd.AllSkipped, second.End);
            Assert.DoesNotContain(logger.Lines.Skip(linesBefore), line => line.Contains("(decompress)", StringComparison.Ordinal));

            await ExecAsync(reader, "ROLLBACK", ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// The decompress succeeds and another connection then holds the chunk through every compress try (the hook runs between the halves): the chunk is
    /// left uncompressed with every row, for the compression policy. It is not a lost rewrite (no probe or decompress lock was lost, and the chunk is
    /// no candidate once it is uncompressed), so no run gives it up, and once the lock is gone the next start compresses it in the hypertable's order (#10046).
    /// </summary>
    [Fact]
    public async Task AChunkThatStaysBusyThroughTheCompressHalf_IsLeftUncompressed_WithEveryRow_AndIsNotGivenUpAsALostRewrite()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the #10007 recompress pins (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            if (await PrepareOldOrderAsync(connection, scratch.ConnectionString, ct) is null)
            {
                Assert.Skip("The recompress moves a continuous aggregate's chunks, which needs TimescaleDB.");
            }

            var before = await ChunkSettingsAsync(connection, View, ct);
            var held = (await TimescaleSupport.ReadAggregateRecompressCandidatesAsync(connection, null, TimescaleSupport.AggregateRecompressReachDays, ct)).Candidates[0].Chunk;
            var rowsBefore = await ScalarAsync(connection, $"SELECT count(*) FROM {held}", ct);
            Assert.True(Convert.ToInt64(rowsBefore, System.Globalization.CultureInfo.InvariantCulture) > 0);

            await using var holder = new NpgsqlConnection(scratch.ConnectionString);
            await holder.OpenAsync(ct);
            var logger = new CapturingTestLogger();
            var decompressed = new List<string>();
            var drain = NewHoldingDrain(scratch.ConnectionString, logger, holder, held, decompressed, ct);

            var first = await drain.RunAggregatesDetailedAsync(ct);
            Assert.Equal(1, decompressed.Count(chunk => chunk == held));
            Assert.Equal(before.Count - 1, first.Done);
            Assert.Equal(PerfmonRegroupRunEnd.NothingLeft, first.End);
            Assert.Equal(1, logger.CountAtLevel(Microsoft.Extensions.Logging.LogLevel.Warning));
            Assert.Equal(false, await ScalarAsync(connection,
                $"SELECT is_compressed FROM timescaledb_information.chunks WHERE format('%I.%I', chunk_schema, chunk_name) = '{held.Replace("'", "''", StringComparison.Ordinal)}'", ct));
            Assert.Equal(rowsBefore, await ScalarAsync(connection, $"SELECT count(*) FROM {held}", ct));
            Assert.DoesNotContain((await TimescaleSupport.ReadAggregateRecompressCandidatesAsync(connection, null, TimescaleSupport.AggregateRecompressReachDays, ct)).Candidates, c => c.Chunk == held);

            /* Past the limit of lost rewrites: more runs than the limit, none gives the chunk up or decompresses it again, and the first compresses it (#10046). */
            await ExecAsync(holder, "ROLLBACK", ct);
            for (var run = 0; run < TimescaleSupport.PerfmonRegroupLostRewriteLimit; run++)
            {
                var again = await drain.RunAggregatesDetailedAsync(ct);
                Assert.Equal(0, again.Done);
                Assert.Equal(PerfmonRegroupRunEnd.NothingLeft, again.End);
            }

            Assert.Equal(1, decompressed.Count(chunk => chunk == held));
            Assert.Equal(1, logger.CountAtLevel(Microsoft.Extensions.Logging.LogLevel.Warning));
            Assert.DoesNotContain(logger.Lines, line => line.Contains("lost its rewrite", StringComparison.Ordinal));

            /* The policy's own compress finds nothing to do, and the chunk is in the hypertable's order. */
            await ExecAsync(connection, $"SELECT compress_chunk('{held}'::regclass, if_not_compressed => true)", ct);
            Assert.Equal(await HypertableSettingsAsync(connection, View, ct), (await ChunkSettingsAsync(connection, View, ct)).Single(c => c.Chunk == held).Settings);
            Assert.Equal(rowsBefore, await ScalarAsync(connection, $"SELECT count(*) FROM {held}", ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* ---------------- chunks left uncompressed by the compress half (#10046) ---------------- */

    private const string LeftUncompressedLine = "was left uncompressed by an earlier re-group and is compressed again now";

    /// <summary>
    /// A chunk the compress half left uncompressed (the hook holds it from the end of its decompress) is compressed by the next start once the lock is
    /// gone, in the hypertable's order, without waiting for the compression policy and without a second decompress: the hook, which runs after every
    /// decompress that committed, has run once per chunk of the first start and never again. The compressed chunk is no rewrite, so the start's
    /// <c>Done</c> stays 0, and a start after that has nothing to compress.
    /// </summary>
    [Fact]
    public async Task AChunkTheCompressHalfLeftUncompressed_IsCompressedAtTheNextStart_WithNoSecondDecompress()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the #10007 recompress pins (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            if (await PrepareOldOrderAsync(connection, scratch.ConnectionString, ct) is null)
            {
                Assert.Skip("The recompress moves a continuous aggregate's chunks, which needs TimescaleDB.");
            }

            var before = await ChunkSettingsAsync(connection, View, ct);
            var held = (await TimescaleSupport.ReadAggregateRecompressCandidatesAsync(connection, null, TimescaleSupport.AggregateRecompressReachDays, ct)).Candidates[0].Chunk;
            var rowsBefore = await ScalarAsync(connection, $"SELECT count(*) FROM {held}", ct);
            await using var holder = new NpgsqlConnection(scratch.ConnectionString);
            await holder.OpenAsync(ct);
            var logger = new CapturingTestLogger();
            var decompressed = new List<string>();
            var drain = NewHoldingDrain(scratch.ConnectionString, logger, holder, held, decompressed, ct);

            var first = await drain.RunAggregatesDetailedAsync(ct);
            Assert.Equal(before.Count - 1, first.Done);
            Assert.False(await IsCompressedAsync(connection, held, ct));
            Assert.Equal(before.Count, decompressed.Count);
            Assert.Equal(1, logger.CountAtLevel(Microsoft.Extensions.Logging.LogLevel.Warning));
            Assert.DoesNotContain(logger.Lines, line => line.Contains(LeftUncompressedLine, StringComparison.Ordinal));

            await ExecAsync(holder, "ROLLBACK", ct);
            var second = await drain.RunAggregatesDetailedAsync(ct);

            /* Compressed in the hypertable's order with every row, by the drain and not by the policy, and no decompress ran for it a second time. */
            Assert.Equal(0, second.Done);
            Assert.Equal(PerfmonRegroupRunEnd.NothingLeft, second.End);
            Assert.True(await IsCompressedAsync(connection, held, ct));
            Assert.Equal(await HypertableSettingsAsync(connection, View, ct), (await ChunkSettingsAsync(connection, View, ct)).Single(c => c.Chunk == held).Settings);
            Assert.Equal(rowsBefore, await ScalarAsync(connection, $"SELECT count(*) FROM {held}", ct));
            Assert.Equal(before.Count, decompressed.Count);
            Assert.Equal(1, decompressed.Count(chunk => chunk == held));
            Assert.Single(logger.Lines, line => line.StartsWith("Information:", StringComparison.Ordinal) && line.Contains(LeftUncompressedLine, StringComparison.Ordinal) && line.Contains(held, StringComparison.Ordinal));
            Assert.Equal(1, logger.CountAtLevel(Microsoft.Extensions.Logging.LogLevel.Warning));

            /* Nothing is left uncompressed now, so the next start says nothing more. */
            var linesBefore = logger.Lines.Count;
            var third = await drain.RunAggregatesDetailedAsync(ct);
            Assert.Equal(0, third.Done);
            Assert.DoesNotContain(logger.Lines.Skip(linesBefore), line => line.Contains(LeftUncompressedLine, StringComparison.Ordinal));
            Assert.Equal(before.Count, decompressed.Count);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// A chunk still held at the next start stays uncompressed: the extra try is busy, the start still ends as a start with nothing left (not on the
    /// failure limit, not skipped, not given up as a lost rewrite), and it logs no Warning of its own and no second decompress runs. The start after
    /// the lock is gone compresses it.
    /// </summary>
    [Fact]
    public async Task AChunkStillHeldAtTheNextStart_StaysUncompressed_IsNotAFailure_AndIsCompressedAtTheStartAfter()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the #10007 recompress pins (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            if (await PrepareOldOrderAsync(connection, scratch.ConnectionString, ct) is null)
            {
                Assert.Skip("The recompress moves a continuous aggregate's chunks, which needs TimescaleDB.");
            }

            var before = await ChunkSettingsAsync(connection, View, ct);
            var held = (await TimescaleSupport.ReadAggregateRecompressCandidatesAsync(connection, null, TimescaleSupport.AggregateRecompressReachDays, ct)).Candidates[0].Chunk;
            var rowsBefore = await ScalarAsync(connection, $"SELECT count(*) FROM {held}", ct);
            await using var holder = new NpgsqlConnection(scratch.ConnectionString);
            await holder.OpenAsync(ct);
            var logger = new CapturingTestLogger();
            var decompressed = new List<string>();
            var drain = NewHoldingDrain(scratch.ConnectionString, logger, holder, held, decompressed, ct);

            await drain.RunAggregatesDetailedAsync(ct);
            Assert.False(await IsCompressedAsync(connection, held, ct));
            var linesBefore = logger.Lines.Count;

            /* The second start, with the chunk still held. */
            var second = await drain.RunAggregatesDetailedAsync(ct);
            Assert.Equal(0, second.Done);
            Assert.Equal(PerfmonRegroupRunEnd.NothingLeft, second.End);
            Assert.False(await IsCompressedAsync(connection, held, ct));
            Assert.Equal(before.Count, decompressed.Count);
            Assert.DoesNotContain(logger.Lines.Skip(linesBefore), line => line.StartsWith("Warning:", StringComparison.Ordinal) || line.Contains(LeftUncompressedLine, StringComparison.Ordinal));
            Assert.Equal(1, logger.CountAtLevel(Microsoft.Extensions.Logging.LogLevel.Warning));
            Assert.DoesNotContain(logger.Lines, line => line.Contains("lost its rewrite", StringComparison.Ordinal));

            /* The third start, with the lock gone. */
            await ExecAsync(holder, "ROLLBACK", ct);
            /* TEMPORARY PROOF SEAM (#10963): a session holds the chunk the way a background analyze would, and lets go after one second. */
            var seamTaken = false;
            var startAfter = NewHoldingDrain(
                scratch.ConnectionString, logger, holder, chunk => chunk == held, decompressed, ct,
                readAggregateCandidates: async (candidateConnection, candidateLogger, reach, token) =>
                {
                    var read = await TimescaleSupport.ReadAggregateRecompressCandidatesAsync(candidateConnection, candidateLogger, reach, token);
                    if (!seamTaken)
                    {
                        seamTaken = true;
                        var blocker = new NpgsqlConnection(scratch.ConnectionString);
                        await blocker.OpenAsync(token);
                        await ExecAsync(blocker, "BEGIN", token);
                        await ExecAsync(blocker, $"LOCK TABLE {held} IN SHARE UPDATE EXCLUSIVE MODE", token);
                        _ = Task.Run(async () =>
                        {
                            await Task.Delay(1000, CancellationToken.None);
                            await ExecAsync(blocker, "ROLLBACK", CancellationToken.None);
                            await blocker.DisposeAsync();
                        }, CancellationToken.None);
                    }

                    return read;
                },
                /* #10963: the chunk the first start decompressed is a fresh heap, and a background analyze or autovacuum of it holds a lock the compress
                   waits on. PostgreSQL cancels a blocked autovacuum after deadlock_timeout (1 s), so the 300 ms the held-chunk starts use gave up first and
                   left the chunk uncompressed for the start after, at random. Five seconds outlasts the cancel, and only this start needs it, because the
                   second start waits out its timeout on the holder. */
                lockTimeout: "5s");
            var third = await startAfter.RunAggregatesDetailedAsync(ct);
            Assert.Equal(0, third.Done);
            Assert.Equal(PerfmonRegroupRunEnd.NothingLeft, third.End);
            Assert.True(await IsCompressedAsync(connection, held, ct));
            Assert.Equal(await HypertableSettingsAsync(connection, View, ct), (await ChunkSettingsAsync(connection, View, ct)).Single(c => c.Chunk == held).Settings);
            Assert.Equal(rowsBefore, await ScalarAsync(connection, $"SELECT count(*) FROM {held}", ct));
            Assert.Equal(before.Count, decompressed.Count);
            Assert.Single(logger.Lines, line => line.StartsWith("Information:", StringComparison.Ordinal) && line.Contains(LeftUncompressedLine, StringComparison.Ordinal) && line.Contains(held, StringComparison.Ordinal));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// A chunk the drain never decompressed is not the drain's to compress (#10046): after every chunk is re-grouped, one is decompressed directly
    /// with <c>decompress_chunk</c>, the way an operator would, and it is older than the compression policy's <c>compress_after</c>, so the policy would
    /// compress it. The drain's next starts leave it uncompressed, with no compressed-again line, and no marker exists for it.
    /// </summary>
    [Fact]
    public async Task AChunkAnOperatorDecompressed_PastCompressAfter_IsNotCompressedByTheDrain()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the #10007 recompress pins (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            if (await PrepareOldOrderAsync(connection, scratch.ConnectionString, ct) is null)
            {
                Assert.Skip("The recompress moves a continuous aggregate's chunks, which needs TimescaleDB.");
            }

            var before = await ChunkSettingsAsync(connection, View, ct);
            var logger = new CapturingTestLogger();
            var drain = NewDrain(scratch.ConnectionString, logger, TimescaleSupport.PerfmonRegroupStatementTimeoutSeconds, null);
            Assert.Equal(before.Count, (await drain.RunAggregatesDetailedAsync(ct)).Done);

            var operatorChunk = (await ChunkSettingsAsync(connection, View, ct))[0].Chunk;
            await ExecAsync(connection, $"SELECT decompress_chunk('{operatorChunk}')", ct);
            Assert.False(await IsCompressedAsync(connection, operatorChunk, ct));
            Assert.Equal(0L, Convert.ToInt64(await ScalarAsync(connection, MarkerCountSql, ct), System.Globalization.CultureInfo.InvariantCulture));

            /* The chunk is old enough for the policy: its range ended before now less the policy's compress_after. */
            Assert.Equal(true, await ScalarAsync(connection, $@"
SELECT c.range_end <= now() - (j.config->>'compress_after')::interval
FROM timescaledb_information.chunks AS c
JOIN timescaledb_information.continuous_aggregates AS ca ON ca.materialization_hypertable_schema = c.hypertable_schema AND ca.materialization_hypertable_name = c.hypertable_name
JOIN timescaledb_information.jobs AS j ON j.proc_name = 'policy_compression' AND j.hypertable_schema = 'collect' AND j.hypertable_name::text = ca.view_name::text
WHERE ca.view_schema = 'collect' AND ca.view_name = '{View}' AND format('%I.%I', c.chunk_schema, c.chunk_name) = '{operatorChunk.Replace("'", "''", StringComparison.Ordinal)}'", ct));

            var linesBefore = logger.Lines.Count;
            for (var start = 0; start < 2; start++)
            {
                var run = await drain.RunAggregatesDetailedAsync(ct);
                Assert.Equal(0, run.Done);
                Assert.Equal(PerfmonRegroupRunEnd.NothingLeft, run.End);
            }

            Assert.False(await IsCompressedAsync(connection, operatorChunk, ct));
            Assert.DoesNotContain(logger.Lines.Skip(linesBefore), line => line.Contains(LeftUncompressedLine, StringComparison.Ordinal) || line.Contains(operatorChunk, StringComparison.Ordinal));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// The closed gate keeps the sweep out (#10046): with chunks the drain left uncompressed and the candidate read answering "blocked" (the gate that
    /// keeps the drain from writing the old settings again), the start compresses none of them and keeps their markers. Once the gate is open, the next
    /// start compresses them. The read is the real one when open, and a stub that answers <c>Blocked</c> when closed (as the perfmon facts close it).
    /// </summary>
    [Fact]
    public async Task WhileTheGateIsClosed_TheStartDoesNotCompressTheChunksTheDrainLeft_AndTheNextStartDoes()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the #10007 recompress pins (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            if (await PrepareOldOrderAsync(connection, scratch.ConnectionString, ct) is null)
            {
                Assert.Skip("The recompress moves a continuous aggregate's chunks, which needs TimescaleDB.");
            }

            var left = await LeaveChunksUncompressedAsync(connection, scratch.ConnectionString, 2, ct);
            var logger = new CapturingTestLogger();
            var closed = true;
            var drain = NewHoldingDrain(
                scratch.ConnectionString, logger, holder: null, holds: _ => false, decompressed: new List<string>(), ct: ct,
                readAggregateCandidates: (candidateConnection, candidateLogger, reach, token) => closed
                    ? Task.FromResult(new TimescaleSupport.PerfmonRegroupRead(TimescaleSupport.PerfmonRegroupReadStatus.Blocked, Array.Empty<TimescaleSupport.PerfmonRegroupCandidate>(), "closed"))
                    : TimescaleSupport.ReadAggregateRecompressCandidatesAsync(candidateConnection, candidateLogger, reach, token),
                /* #10736: nothing in this test holds a chunk, so the only lock the compress can meet is a background autovacuum or analyze of the chunk the
                   decompress just rewrote. The compress half gives up on a busy chunk after the lock timeout and leaves it uncompressed, and 300 ms is
                   shorter than deadlock_timeout (1 s), which is how long a blocked autovacuum runs before PostgreSQL cancels it, so a collision failed
                   the compressed-again assert at random. Five seconds outlasts the cancel and stays under the statement cap. */
                lockTimeout: "5s");

            var gated = await drain.RunAggregatesDetailedAsync(ct);
            Assert.Equal(PerfmonRegroupRunEnd.Blocked, gated.End);
            Assert.Equal(0, gated.Done);
            foreach (var chunk in left)
            {
                Assert.False(await IsCompressedAsync(connection, chunk, ct), chunk);
            }

            Assert.Equal(left.Count, Convert.ToInt32(await ScalarAsync(connection, MarkerCountSql, ct), System.Globalization.CultureInfo.InvariantCulture));
            Assert.DoesNotContain(logger.Lines, line => line.Contains(LeftUncompressedLine, StringComparison.Ordinal));

            closed = false;
            var open = await drain.RunAggregatesDetailedAsync(ct);
            Assert.Equal(PerfmonRegroupRunEnd.NothingLeft, open.End);
            foreach (var chunk in left)
            {
                Assert.True(await IsCompressedAsync(connection, chunk, ct), chunk);
            }

            Assert.Equal(left.Count, CompressedAgainLines(logger));
            Assert.Equal(0L, Convert.ToInt64(await ScalarAsync(connection, MarkerCountSql, ct), System.Globalization.CultureInfo.InvariantCulture));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// A marker that outlives its chunk is deleted by the next sweep (#10046), in the statement that reads the chunks, with no failure and no
    /// line at Information or above: one whose chunk the compression policy compressed (here <c>compress_chunk</c> directly), and one whose chunk
    /// retention dropped. A third chunk with a live marker is compressed in the same sweep.
    /// </summary>
    [Fact]
    public async Task AMarkerWhoseChunkWasCompressedByThePolicyOrDropped_IsDeletedByTheNextSweep_Quietly()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the #10007 recompress pins (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            if (await PrepareOldOrderAsync(connection, scratch.ConnectionString, ct) is null)
            {
                Assert.Skip("The recompress moves a continuous aggregate's chunks, which needs TimescaleDB.");
            }

            var left = await LeaveChunksUncompressedAsync(connection, scratch.ConnectionString, 3, ct);
            var policyCompressed = left[0];
            var dropped = left[1];
            var live = left[2];
            await ExecAsync(connection, $"SELECT compress_chunk('{policyCompressed}')", ct);
            await ExecAsync(connection, $"DROP TABLE {dropped}", ct);
            Assert.Equal(3L, Convert.ToInt64(await ScalarAsync(connection, MarkerCountSql, ct), System.Globalization.CultureInfo.InvariantCulture));

            var logger = new CapturingTestLogger();
            var drain = NewDrain(scratch.ConnectionString, logger, TimescaleSupport.PerfmonRegroupStatementTimeoutSeconds, null);
            var run = await drain.RunAggregatesDetailedAsync(ct);

            Assert.Equal(0, run.Done);
            Assert.Equal(PerfmonRegroupRunEnd.NothingLeft, run.End);
            Assert.Equal(0L, Convert.ToInt64(await ScalarAsync(connection, MarkerCountSql, ct), System.Globalization.CultureInfo.InvariantCulture));
            Assert.True(await IsCompressedAsync(connection, live, ct));
            Assert.Single(logger.Lines, line => line.StartsWith("Information:", StringComparison.Ordinal) && line.Contains(LeftUncompressedLine, StringComparison.Ordinal));
            Assert.DoesNotContain(logger.Lines, line => line.Contains(policyCompressed, StringComparison.Ordinal) || line.Contains(dropped, StringComparison.Ordinal));
            Assert.Equal(0, logger.CountAtLevel(Microsoft.Extensions.Logging.LogLevel.Warning));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// A chunk the in-run retry compresses clears the failure its rewrite counted (#10046), as a rewrite that compressed does. Every rewrite here
    /// leaves its chunk uncompressed (the hook holds it through the compress half), and the lock is released in the injected wait that comes before the
    /// retry, so the retry compresses each chunk. More chunks than the failure limit then complete as one run: without the reset the third left chunk
    /// would end the run on the failure limit.
    /// </summary>
    [Fact]
    public async Task ARetryThatCompressesAChunkTheRunLeft_ClearsItsFailure_SoTheRunPastTheFailureLimitCompletes()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the #10007 recompress pins (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            if (await PrepareOldOrderAsync(connection, scratch.ConnectionString, ct) is null)
            {
                Assert.Skip("The recompress moves a continuous aggregate's chunks, which needs TimescaleDB.");
            }

            var before = await ChunkSettingsAsync(connection, View, ct);
            Assert.True(before.Count > TimescaleSupport.PerfmonRegroupFailureLimit, "the run has to reach past the failure limit");
            await using var holder = new NpgsqlConnection(scratch.ConnectionString);
            await holder.OpenAsync(ct);
            var logger = new CapturingTestLogger();
            var drain = NewHoldingDrain(
                scratch.ConnectionString, logger, holder, holds: _ => true, decompressed: new List<string>(), ct: ct,
                minPause: TimeSpan.FromSeconds(7),
                delay: async (_, _) => await ExecAsync(holder, "ROLLBACK", ct));

            var run = await drain.RunAggregatesDetailedAsync(ct);

            Assert.Equal(PerfmonRegroupRunEnd.NothingLeft, run.End);
            Assert.DoesNotContain(logger.Lines, line => line.Contains("in a row could not be re-grouped", StringComparison.Ordinal));
            Assert.Equal(before.Count, CompressedAgainLines(logger));
            foreach (var chunk in before)
            {
                Assert.True(await IsCompressedAsync(connection, chunk.Chunk, ct), chunk.Chunk);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// The sweep keeps the drain's pace (#10046): with chunks the drain left uncompressed, it waits the owed pause (at least the minimum pause)
    /// before each compress after the first, once per compress that ran and never after the last. The wait is the injected one, so the test records the
    /// pauses and the number of chunks compressed when each was asked for, and measures no time.
    /// </summary>
    [Fact]
    public async Task ASweepOfSeveralLeftChunks_WaitsTheOwedPauseBetweenThem_AndNotAfterTheLast()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the #10007 recompress pins (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            if (await PrepareOldOrderAsync(connection, scratch.ConnectionString, ct) is null)
            {
                Assert.Skip("The recompress moves a continuous aggregate's chunks, which needs TimescaleDB.");
            }

            var left = await LeaveChunksUncompressedAsync(connection, scratch.ConnectionString, 3, ct);
            var logger = new CapturingTestLogger();
            var minPause = TimeSpan.FromSeconds(7);
            var pauses = new List<(TimeSpan Pause, int Compressed)>();
            var drain = NewPacedDrain(scratch.ConnectionString, logger, minPause, (pause, _) =>
            {
                pauses.Add((pause, CompressedAgainLines(logger)));
                return Task.CompletedTask;
            });

            var result = await drain.RunAggregatesDetailedAsync(ct);

            Assert.Equal(0, result.Done);
            Assert.Equal(left.Count, CompressedAgainLines(logger));
            Assert.Equal(left.Count - 1, pauses.Count);
            for (var i = 0; i < pauses.Count; i++)
            {
                Assert.True(pauses[i].Pause >= minPause, $"pause {i} was {pauses[i].Pause}");
                Assert.Equal(i + 1, pauses[i].Compressed);
            }

            foreach (var chunk in left)
            {
                Assert.True(await IsCompressedAsync(connection, chunk, ct), chunk);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// The aggregate job's sweep waits the pause the perfmon job owes before its first compress (#10046): the perfmon job's one chunk (a stub
    /// read hands it a chunk that no longer exists, which costs the job a rewrite attempt and so owes the pause) leaves it owing, the aggregate job
    /// carries it in, and the sweep waits it before compressing anything, and then once between each pair of chunks.
    /// </summary>
    [Fact]
    public async Task TheAggregateSweep_WaitsThePerfmonJobsOwedPause_BeforeItsFirstCompress()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the #10007 recompress pins (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            if (await PrepareOldOrderAsync(connection, scratch.ConnectionString, ct) is null)
            {
                Assert.Skip("The recompress moves a continuous aggregate's chunks, which needs TimescaleDB.");
            }

            var left = await LeaveChunksUncompressedAsync(connection, scratch.ConnectionString, 2, ct);
            var logger = new CapturingTestLogger();
            var minPause = TimeSpan.FromSeconds(7);
            const string goneChunk = "_timescaledb_internal._hyper_99999_99999_chunk";
            var pauses = new List<(TimeSpan Pause, int Compressed)>();
            var drain = NewPacedDrain(
                scratch.ConnectionString, logger, minPause,
                (pause, _) =>
                {
                    pauses.Add((pause, CompressedAgainLines(logger)));
                    return Task.CompletedTask;
                },
                (_, _, _, _) => Task.FromResult(new TimescaleSupport.PerfmonRegroupRead(
                    TimescaleSupport.PerfmonRegroupReadStatus.Candidates, [new TimescaleSupport.PerfmonRegroupCandidate(goneChunk, "server_id")], null)));

            var done = await drain.RunAllAsync(ct);

            Assert.Equal(0, done);
            Assert.Contains(logger.Lines, line => line.Contains("no longer exists", StringComparison.Ordinal) && line.Contains(goneChunk, StringComparison.Ordinal));
            Assert.Equal(left.Count, CompressedAgainLines(logger));

            /* The first pause is the perfmon job's, waited before the first compress; then one between each pair of chunks and none after the last. */
            Assert.Equal(left.Count, pauses.Count);
            for (var i = 0; i < pauses.Count; i++)
            {
                Assert.True(pauses[i].Pause >= minPause, $"pause {i} was {pauses[i].Pause}");
                Assert.Equal(i, pauses[i].Compressed);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// A chunk whose extra compress fails (the statement cap fires on a lock held through the sweep, with the lock timeout above the cap, so the
    /// outcome is a failure and not a busy lock) is given up for this process (#10046): one Information line says so, the failed compress owes the store a
    /// pause (the next chunk's compress waits at least the minimum pause, which the recorded wait shows), the next start does not try the chunk and logs
    /// nothing about it, and a drain started afresh (the service restarted) compresses it once the lock is gone, because its marker is still there.
    /// </summary>
    [Fact]
    public async Task AChunkWhoseExtraCompressFails_IsGivenUpWithOneLine_NotTriedAtTheNextStart_AndCompressedAfterARestart()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the #10007 recompress pins (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            if (await PrepareOldOrderAsync(connection, scratch.ConnectionString, ct) is null)
            {
                Assert.Skip("The recompress moves a continuous aggregate's chunks, which needs TimescaleDB.");
            }

            /* Two chunks left by the drain; the one the sweep tries first (the newest) is the one held, so the other follows its failure. */
            var left = await LeaveChunksUncompressedAsync(connection, scratch.ConnectionString, 2, ct);
            var held = left[0];
            await using var holder = new NpgsqlConnection(scratch.ConnectionString);
            await holder.OpenAsync(ct);
            await ExecAsync(holder, "BEGIN", ct);
            await ExecAsync(holder, $"LOCK TABLE {held} IN ROW EXCLUSIVE MODE", ct);
            var logger = new CapturingTestLogger();
            var minPause = TimeSpan.FromSeconds(7);
            var pauses = new List<(TimeSpan Pause, int Compressed, int GivenUp)>();
            var drain = NewPacedDrain(
                scratch.ConnectionString, logger, minPause,
                (pause, _) =>
                {
                    pauses.Add((pause, CompressedAgainLines(logger), logger.Lines.Count(line => line.Contains("could not be compressed again", StringComparison.Ordinal))));
                    return Task.CompletedTask;
                },
                statementTimeoutSeconds: 2, lockTimeoutOverride: PerfmonRegroupLiveSupport.LockTimeoutFarAboveTheCap);

            var first = await drain.RunAggregatesDetailedAsync(ct);

            Assert.Equal(0, first.Done);
            Assert.False(await IsCompressedAsync(connection, held, ct));
            Assert.Single(logger.Lines, line => line.StartsWith("Information:", StringComparison.Ordinal) && line.Contains("could not be compressed again", StringComparison.Ordinal) && line.Contains(held, StringComparison.Ordinal));
            Assert.Equal(left.Count - 1, CompressedAgainLines(logger));

            /* The failed compress did store work up to the cap, so the compress after it waits at least the minimum pause: that is the first wait, asked
               for after the failure was logged and before anything was compressed. */
            Assert.Equal(left.Count - 1, pauses.Count);
            Assert.All(pauses, entry => Assert.True(entry.Pause >= minPause, $"pause {entry.Pause}"));
            Assert.Equal(1, pauses[0].GivenUp);
            Assert.Equal(0, pauses[0].Compressed);

            /* The lock is gone, and the next start of the same drain leaves the chunk alone without a word. */
            await ExecAsync(holder, "ROLLBACK", ct);
            var linesBefore = logger.Lines.Count;
            var second = await drain.RunAggregatesDetailedAsync(ct);
            Assert.Equal(0, second.Done);
            Assert.False(await IsCompressedAsync(connection, held, ct));
            Assert.DoesNotContain(logger.Lines.Skip(linesBefore), line => line.Contains(held, StringComparison.Ordinal));
            Assert.Equal(left.Count - 1, pauses.Count);

            /* A drain started afresh has no memory of the failure and compresses the chunk. */
            var afresh = NewDrain(scratch.ConnectionString, logger, 2, PerfmonRegroupLiveSupport.LockTimeoutFarAboveTheCap);
            await afresh.RunAggregatesDetailedAsync(ct);
            Assert.True(await IsCompressedAsync(connection, held, ct));
            Assert.Single(logger.Lines, line => line.StartsWith("Information:", StringComparison.Ordinal) && line.Contains(LeftUncompressedLine, StringComparison.Ordinal) && line.Contains(held, StringComparison.Ordinal));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private const string MarkerCountSql = "SELECT count(*) FROM collect.collector_state WHERE server_id = 0 AND collector_name = 'regroup_left_uncompressed'";

    private static int CompressedAgainLines(CapturingTestLogger logger)
        => logger.Lines.Count(line => line.StartsWith("Information:", StringComparison.Ordinal) && line.Contains(LeftUncompressedLine, StringComparison.Ordinal));

    /// <summary>
    /// Leaves <paramref name="count"/> chunks of the view uncompressed THROUGH THE DRAIN, so each has the marker the drain writes: every chunk but
    /// <paramref name="count"/> is compressed again directly (so only those are candidates), then a drain whose hook holds every chunk from the end of its
    /// decompress re-groups them and leaves each uncompressed. Returns the chunks the sweep finds, newest first.
    /// </summary>
    private static async Task<List<string>> LeaveChunksUncompressedAsync(NpgsqlConnection connection, string connectionString, int count, CancellationToken ct)
    {
        var all = (await ChunkSettingsAsync(connection, View, ct)).Select(c => c.Chunk).ToList();
        Assert.True(all.Count >= count, "the view needs enough chunks");
        foreach (var chunk in all.Take(all.Count - count))
        {
            await ExecAsync(connection, $"SELECT decompress_chunk('{chunk}')", ct);
            await ExecAsync(connection, $"SELECT compress_chunk('{chunk}')", ct);
        }

        await using var holder = new NpgsqlConnection(connectionString);
        await holder.OpenAsync(ct);
        var drain = NewHoldingDrain(connectionString, new CapturingTestLogger(), holder, holds: _ => true, decompressed: new List<string>(), ct: ct);
        await drain.RunAggregatesDetailedAsync(ct);
        await ExecAsync(holder, "ROLLBACK", ct);

        var left = (await TimescaleSupport.ReadLeftUncompressedChunksAsync(connection, null, true, ct)).Select(c => c.Chunk).ToList();
        Assert.Equal(count, left.Count);
        return left;
    }

    /// <summary>A drain with the given minimum pause and wait, and no hook: for a test that records the pauses it is asked for.</summary>
    private static PerfmonRegroupDrain NewPacedDrain(
        string connectionString, CapturingTestLogger logger, TimeSpan minPause, Func<TimeSpan, CancellationToken, Task> delay,
        Func<NpgsqlConnection, Microsoft.Extensions.Logging.ILogger?, int, CancellationToken, Task<TimescaleSupport.PerfmonRegroupRead>>? readCandidates = null,
        int statementTimeoutSeconds = TimescaleSupport.PerfmonRegroupStatementTimeoutSeconds, string? lockTimeoutOverride = null)
        => new(
            openConnection: async token =>
            {
                var drainConnection = new NpgsqlConnection(connectionString);
                await drainConnection.OpenAsync(token);
                return drainConnection;
            },
            logger: logger, reachDays: TimescaleSupport.PerfmonRegroupReachDays, minPause: minPause, delay: delay,
            statementTimeoutSeconds: statementTimeoutSeconds, readCandidates: readCandidates, lockTimeoutOverride: lockTimeoutOverride);

    /// <summary>A drain whose hook holds each chunk <paramref name="holds"/> picks (ROW EXCLUSIVE on <paramref name="holder"/>, in one transaction that stays
    /// open until the test rolls it back) from the end of its decompress, so the compress half finds it busy, and records every chunk whose decompress
    /// committed. The lock timeout is short and the compress retries are close together, and neither is asserted on. The constructor arguments are named so
    /// the lock timeout, the hook and the retry delay bind visibly.</summary>
    private static PerfmonRegroupDrain NewHoldingDrain(
        string connectionString, CapturingTestLogger logger, NpgsqlConnection? holder, Func<string, bool> holds, List<string> decompressed, CancellationToken ct,
        TimeSpan? minPause = null, Func<TimeSpan, CancellationToken, Task>? delay = null,
        Func<NpgsqlConnection, Microsoft.Extensions.Logging.ILogger?, int, CancellationToken, Task<TimescaleSupport.PerfmonRegroupRead>>? readAggregateCandidates = null,
        string lockTimeout = "300ms")
        => new(
            openConnection: async token =>
            {
                var drainConnection = new NpgsqlConnection(connectionString);
                await drainConnection.OpenAsync(token);
                return drainConnection;
            },
            logger: logger, reachDays: TimescaleSupport.PerfmonRegroupReachDays, minPause: minPause ?? TimeSpan.Zero, delay: delay ?? ((_, _) => Task.CompletedTask),
            statementTimeoutSeconds: TimescaleSupport.PerfmonRegroupStatementTimeoutSeconds, readCandidates: null, lostWorkThreshold: null,
            lockTimeoutOverride: lockTimeout, readAggregateCandidates: readAggregateCandidates,
            afterDecompress: async chunk =>
            {
                decompressed.Add(chunk);
                if (holder is not null && holds(chunk))
                {
                    /* A BEGIN inside the open transaction only warns, so each held chunk adds its lock to the one transaction. */
                    await ExecAsync(holder, "BEGIN", ct);
                    await ExecAsync(holder, $"LOCK TABLE {chunk} IN ROW EXCLUSIVE MODE", ct);
                }
            },
            compressRetryDelay: TimeSpan.FromMilliseconds(50));

    private static PerfmonRegroupDrain NewHoldingDrain(string connectionString, CapturingTestLogger logger, NpgsqlConnection holder, string held, List<string> decompressed, CancellationToken ct)
        => NewHoldingDrain(connectionString, logger, holder, chunk => chunk == held, decompressed, ct);

    private static async Task<bool> IsCompressedAsync(NpgsqlConnection connection, string chunk, CancellationToken ct)
        => (bool)(await ScalarAsync(connection,
            $"SELECT is_compressed FROM timescaledb_information.chunks WHERE format('%I.%I', chunk_schema, chunk_name) = '{chunk.Replace("'", "''", StringComparison.Ordinal)}'", ct))!;

    private static PerfmonRegroupDrain NewDrain(string connectionString, CapturingTestLogger logger, int statementTimeoutSeconds, string? lockTimeoutOverride)
        => new(
            async token =>
            {
                var drainConnection = new NpgsqlConnection(connectionString);
                await drainConnection.OpenAsync(token);
                return drainConnection;
            },
            logger, TimescaleSupport.PerfmonRegroupReachDays, TimeSpan.Zero, (_, _) => Task.CompletedTask,
            statementTimeoutSeconds, null, null, lockTimeoutOverride);

    /// <summary>Builds the plan cache daily in the old order with two seeds (20 and 50 days back), then moves it to the hash order with an applied row, as V324
    /// does. Null when TimescaleDB is not there. Returns the materialization relation.</summary>
    private static async Task<string?> PrepareOldOrderAsync(NpgsqlConnection connection, string connectionString, CancellationToken ct)
    {
        await PgMigrations.MigrateAsync(connection, ct);
        if (!await LiveTimescaleProbe.TryEnableAsync(connectionString, ct))
        {
            return null;
        }

        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        await TimescaleSupport.EnsureAggregateCompressionAsync(connection, null, ct);
        await ExecAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await ExecAsync(connection, AlterSql(View, "bucket DESC"), ct);
        var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, View, ct);
        Assert.NotNull(materialization);
        var relation = $"\"{materialization.Value.Schema}\".\"{materialization.Value.Name}\"";
        var seed = await SeedSqlAsync(connection, materialization.Value.Schema, materialization.Value.Name, relation, ct);
        await ExecSeedAsync(connection, seed, LiveClock.Now().Date.AddDays(-20), ct);
        await ExecSeedAsync(connection, seed, LiveClock.Now().Date.AddDays(-50), ct);
        await CompressAllAsync(connection, relation, ct);
        await ExecAsync(connection, AlterSql(View, PlanCacheDailyCompressionOrder.OrderBy), ct);
        await ExecAsync(connection,
            $"INSERT INTO collect.aggregate_compression_order_history (changed_at, view_name, compress_orderby, outcome) VALUES (now() AT TIME ZONE 'UTC', '{View}', '{PlanCacheDailyCompressionOrder.OrderBy}', 'applied')", ct);
        return relation;
    }

    /* The compressed chunks of a view whose range_end is inside the last <days> days, less retentionDays when given (the clamp, computed here from the catalog's own clock). */
    private static async Task<List<string>> ChunksEndingAfterAsync(NpgsqlConnection connection, string view, int days, CancellationToken ct, int? retentionDays = null)
    {
        var rows = new List<string>();
        await using var command = new NpgsqlCommand(@"
SELECT format('%I.%I', c.chunk_schema, c.chunk_name)
FROM timescaledb_information.continuous_aggregates AS ca
JOIN timescaledb_information.chunks AS c
  ON c.hypertable_schema = ca.materialization_hypertable_schema AND c.hypertable_name = ca.materialization_hypertable_name
WHERE ca.view_schema = 'collect' AND ca.view_name = $1 AND c.is_compressed
AND   c.range_end > $2::timestamptz - make_interval(days => least($3::int, coalesce($4::int, $3::int)))
ORDER BY 1", connection);
        command.Parameters.AddWithValue(view);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.TimestampTz, DateTime.UtcNow);
        command.Parameters.AddWithValue(days);
        command.Parameters.AddWithValue(retentionDays ?? (object)DBNull.Value);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(reader.GetString(0));
        }

        return rows;
    }

    /// <summary>Every arm of the gate closes it, and a TimescaleDB with the views and the history, or one whose version is unknown, leaves it open.</summary>
    [Fact]
    public void TheGateNamesWhyTheRecompressCannotRun_OrIsOpen()
    {
        Assert.Null(TimescaleSupport.AggregateRecompressBlockedReason(new Version(2, 14, 1), true, true, true));
        Assert.Null(TimescaleSupport.AggregateRecompressBlockedReason(null, true, true, true));
        var reasons = new[]
        {
            TimescaleSupport.AggregateRecompressBlockedReason(new Version(2, 13, 0), true, true, true),
            TimescaleSupport.AggregateRecompressBlockedReason(new Version(2, 14, 1), false, true, true),
            TimescaleSupport.AggregateRecompressBlockedReason(new Version(2, 14, 1), true, false, true),
            TimescaleSupport.AggregateRecompressBlockedReason(new Version(2, 14, 1), true, true, false),
        };
        Assert.All(reasons, reason => Assert.False(string.IsNullOrEmpty(reason)));
        Assert.Equal(reasons.Length, reasons.Distinct(StringComparer.Ordinal).Count() + 1);
    }

    private static string AlterSql(string view, string orderBy)
        => $"ALTER MATERIALIZED VIEW collect.{view} SET (timescaledb.compress, timescaledb.compress_segmentby = '{TimescaleSupport.AggregateCompressionSegmentBy}', timescaledb.compress_orderby = '{orderBy}')";

    /* Each compressed chunk's own settings, as the catalog spells them. */
    private static async Task<List<(string Chunk, string Settings)>> ChunkSettingsAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        var rows = new List<(string, string)>();
        await using var command = new NpgsqlCommand(@"
SELECT format('%I.%I', c.chunk_schema, c.chunk_name), coalesce(s.segmentby, '') || '|' || coalesce(s.orderby, '')
FROM timescaledb_information.continuous_aggregates AS ca
JOIN timescaledb_information.chunks AS c
  ON c.hypertable_schema = ca.materialization_hypertable_schema AND c.hypertable_name = ca.materialization_hypertable_name
LEFT JOIN timescaledb_information.chunk_compression_settings AS s
  ON s.chunk = to_regclass(format('%I.%I', c.chunk_schema, c.chunk_name))
WHERE ca.view_schema = 'collect' AND ca.view_name = $1 AND c.is_compressed
ORDER BY 1", connection);
        command.Parameters.AddWithValue(view);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add((reader.GetString(0), reader.GetString(1)));
        }

        return rows;
    }

    private static async Task<string> HypertableSettingsAsync(NpgsqlConnection connection, string view, CancellationToken ct)
        => (string)(await ScalarAsync(connection, @"
SELECT coalesce(hs.segmentby, '') || '|' || coalesce(hs.orderby, '')
FROM timescaledb_information.continuous_aggregates AS ca
JOIN timescaledb_information.hypertable_compression_settings AS hs
  ON hs.hypertable = to_regclass(format('%I.%I', ca.materialization_hypertable_schema, ca.materialization_hypertable_name))
WHERE ca.view_schema = 'collect' AND ca.view_name = '" + view + "'", ct))!;

    /* 30,000 rows over three days, 100 hashes, two servers. The INSERT names every column of the materialization, so it follows the rollup's shape:
       the grouping columns by name, the hashes by their type, every number 1 and anything else NULL. */
    private static async Task<string> SeedSqlAsync(NpgsqlConnection connection, string schema, string name, string relation, CancellationToken ct)
    {
        var columns = new List<string>();
        var values = new List<string>();
        await using (var command = new NpgsqlCommand(
            "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position", connection))
        {
            command.Parameters.AddWithValue(schema);
            command.Parameters.AddWithValue(name);
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var column = reader.GetString(0);
                var type = reader.GetString(1);
                columns.Add("\"" + column + "\"");
                values.Add(column switch
                {
                    "server_id" => "1 + g % 2",
                    "server_name" => "'recompress-10007-' || (1 + g % 2)",
                    "database_name" => "'db'",
                    "bucket" => "$1::timestamp + make_interval(days => g / 10000)",
                    "query_hash" => Hex(type, "CASE WHEN g % 100 < 2 THEN $2 ELSE md5((g % 100)::text) END"),
                    "sql_handle" => Hex(type, "md5('handle' || (g % 100)::text)"),
                    _ when type is "integer" or "bigint" or "smallint" or "numeric" or "double precision" or "real" => "1",
                    _ => "NULL",
                });
            }
        }

        Assert.Contains("\"query_hash\"", columns);
        return $"INSERT INTO {relation} ({string.Join(", ", columns)}) SELECT {string.Join(", ", values)} FROM generate_series(0, 29999) AS g";

        static string Hex(string type, string hex) => type == "bytea" ? $"decode({hex}, 'hex')" : hex;
    }

    private static async Task ExecSeedAsync(NpgsqlConnection connection, string sql, DateTime firstDay, CancellationToken ct)
    {
        await using var seed = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        seed.Parameters.AddWithValue(firstDay);
        seed.Parameters.AddWithValue(Hash);
        await seed.ExecuteNonQueryAsync(ct);
    }

    private static async Task CompressAllAsync(NpgsqlConnection connection, string relation, CancellationToken ct)
        => Assert.True((long)(await ScalarAsync(connection,
            $"SELECT count(compress_chunk(c, if_not_compressed => true)) FROM show_chunks('{relation}'::regclass) AS c", ct))! > 0);

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        return await command.ExecuteScalarAsync(ct);
    }
}
