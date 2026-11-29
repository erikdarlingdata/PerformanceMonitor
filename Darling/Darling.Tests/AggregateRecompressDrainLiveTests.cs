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
    private const string View = TimescaleSupport.QueryStatsIntervalDailyView;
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
            var hooked = 0;
            var drain = new PerfmonRegroupDrain(
                async token =>
                {
                    var drainConnection = new NpgsqlConnection(scratch.ConnectionString);
                    await drainConnection.OpenAsync(token);
                    return drainConnection;
                },
                logger, TimescaleSupport.PerfmonRegroupReachDays, TimeSpan.Zero, (_, _) => Task.CompletedTask,
                TimescaleSupport.PerfmonRegroupStatementTimeoutSeconds, null, null, "300ms", null,
                async chunk =>
                {
                    /* Only the chunk under test is held, and only from here: the decompress has committed, the compress has not started. */
                    if (chunk == held)
                    {
                        hooked++;
                        await ExecAsync(holder, "BEGIN", ct);
                        await ExecAsync(holder, $"LOCK TABLE {held} IN ROW EXCLUSIVE MODE", ct);
                    }
                },
                TimeSpan.FromMilliseconds(50));

            var first = await drain.RunAggregatesDetailedAsync(ct);
            Assert.Equal(1, hooked);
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

            Assert.Equal(1, hooked);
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
            var third = await drain.RunAggregatesDetailedAsync(ct);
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
    /// An uncompressed chunk the compression policy would not compress yet is not touched, and "yet" is the policy's own <c>compress_after</c>, read from
    /// its job: the policy's value is raised past the chunk's age (the chunk is "too new"), the drain starts and leaves it, the original value is put
    /// back, and the next start compresses it.
    /// </summary>
    [Fact]
    public async Task AnUncompressedChunkNewerThanThePoliciesCompressAfter_IsNotTouched_UntilItIsOldEnough()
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
            await using var holder = new NpgsqlConnection(scratch.ConnectionString);
            await holder.OpenAsync(ct);
            var logger = new CapturingTestLogger();
            var decompressed = new List<string>();
            var drain = NewHoldingDrain(scratch.ConnectionString, logger, holder, held, decompressed, ct);

            await drain.RunAggregatesDetailedAsync(ct);
            await ExecAsync(holder, "ROLLBACK", ct);
            Assert.False(await IsCompressedAsync(connection, held, ct));

            var policy = $"proc_name = 'policy_compression' AND hypertable_schema = 'collect' AND hypertable_name = '{View}'";
            var jobId = Convert.ToInt64(await ScalarAsync(connection, $"SELECT job_id FROM timescaledb_information.jobs WHERE {policy}", ct), System.Globalization.CultureInfo.InvariantCulture);
            var original = (string)(await ScalarAsync(connection, $"SELECT config->>'compress_after' FROM timescaledb_information.jobs WHERE {policy}", ct))!;
            Assert.False(string.IsNullOrEmpty(original));

            await ExecAsync(connection, SetCompressAfterSql(jobId, "3650 days"), ct);
            var linesBefore = logger.Lines.Count;
            var tooNew = await drain.RunAggregatesDetailedAsync(ct);
            Assert.Equal(0, tooNew.Done);
            Assert.False(await IsCompressedAsync(connection, held, ct));
            Assert.Equal(before.Count, decompressed.Count);
            Assert.DoesNotContain(logger.Lines.Skip(linesBefore), line => line.Contains(LeftUncompressedLine, StringComparison.Ordinal) || line.Contains("(compress)", StringComparison.Ordinal));

            await ExecAsync(connection, SetCompressAfterSql(jobId, original), ct);
            await drain.RunAggregatesDetailedAsync(ct);
            Assert.True(await IsCompressedAsync(connection, held, ct));
            Assert.Equal(before.Count, decompressed.Count);
            Assert.Single(logger.Lines, line => line.Contains(LeftUncompressedLine, StringComparison.Ordinal) && line.Contains(held, StringComparison.Ordinal));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// The sweep keeps the drain's pace (#10046): with every chunk of the view left uncompressed, it waits the owed pause (at least the minimum pause)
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

            var chunks = await DecompressAllAsync(connection, ct);
            Assert.True(chunks.Count >= 2, "the sweep needs two chunks to wait between");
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
            Assert.Equal(chunks.Count, CompressedAgainLines(logger));
            Assert.Equal(chunks.Count - 1, pauses.Count);
            for (var i = 0; i < pauses.Count; i++)
            {
                Assert.True(pauses[i].Pause >= minPause, $"pause {i} was {pauses[i].Pause}");
                Assert.Equal(i + 1, pauses[i].Compressed);
            }

            foreach (var chunk in chunks)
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

            var chunks = await DecompressAllAsync(connection, ct);
            Assert.True(chunks.Count >= 1);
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
            Assert.Equal(chunks.Count, CompressedAgainLines(logger));

            /* The first pause is the perfmon job's, waited before the first compress; then one between each pair of chunks and none after the last. */
            Assert.Equal(chunks.Count, pauses.Count);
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
    /// nothing about it, and a drain started afresh (the service restarted) compresses it once the lock is gone.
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

            /* Every chunk is left uncompressed, and the one the sweep tries first (the newest) is the one held, so the others follow its failure. */
            var chunks = await DecompressAllAsync(connection, ct);
            Assert.True(chunks.Count >= 2, "a chunk has to follow the failed one");
            var held = (await TimescaleSupport.ReadLeftUncompressedChunksAsync(connection, null, true, TimescaleSupport.AggregateRecompressReachDays, ct))[0].Chunk;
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
            Assert.Equal(chunks.Count - 1, CompressedAgainLines(logger));

            /* The failed compress did store work up to the cap, so the compress after it waits at least the minimum pause: that is the first wait, asked
               for after the failure was logged and before anything was compressed. A wait follows each later compress except the last. */
            Assert.Equal(chunks.Count - 1, pauses.Count);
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
            Assert.Equal(chunks.Count - 1, pauses.Count);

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

    private static int CompressedAgainLines(CapturingTestLogger logger)
        => logger.Lines.Count(line => line.StartsWith("Information:", StringComparison.Ordinal) && line.Contains(LeftUncompressedLine, StringComparison.Ordinal));

    /// <summary>Decompresses every compressed chunk of the view and returns their names, in the catalog's order.</summary>
    private static async Task<List<string>> DecompressAllAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var chunks = (await ChunkSettingsAsync(connection, View, ct)).Select(c => c.Chunk).ToList();
        foreach (var chunk in chunks)
        {
            await ExecAsync(connection, $"SELECT decompress_chunk('{chunk}')", ct);
        }

        return chunks;
    }

    /// <summary>A drain with the given minimum pause and wait, and no hook: for a test that records the pauses it is asked for.</summary>
    private static PerfmonRegroupDrain NewPacedDrain(
        string connectionString, CapturingTestLogger logger, TimeSpan minPause, Func<TimeSpan, CancellationToken, Task> delay,
        Func<NpgsqlConnection, Microsoft.Extensions.Logging.ILogger?, int, CancellationToken, Task<TimescaleSupport.PerfmonRegroupRead>>? readCandidates = null,
        int statementTimeoutSeconds = TimescaleSupport.PerfmonRegroupStatementTimeoutSeconds, string? lockTimeoutOverride = null)
        => new(
            async token =>
            {
                var drainConnection = new NpgsqlConnection(connectionString);
                await drainConnection.OpenAsync(token);
                return drainConnection;
            },
            logger, TimescaleSupport.PerfmonRegroupReachDays, minPause, delay,
            statementTimeoutSeconds, readCandidates, lockTimeoutOverride: lockTimeoutOverride);

    /// <summary>A drain whose hook holds <paramref name="held"/> (ROW EXCLUSIVE on <paramref name="holder"/>) from the end of its decompress, so the
    /// compress half finds it busy, and records every chunk whose decompress committed. The lock timeout is short and the compress retries are close
    /// together, and neither is asserted on.</summary>
    private static PerfmonRegroupDrain NewHoldingDrain(string connectionString, CapturingTestLogger logger, NpgsqlConnection holder, string held, List<string> decompressed, CancellationToken ct)
        => new(
            async token =>
            {
                var drainConnection = new NpgsqlConnection(connectionString);
                await drainConnection.OpenAsync(token);
                return drainConnection;
            },
            logger, TimescaleSupport.PerfmonRegroupReachDays, TimeSpan.Zero, (_, _) => Task.CompletedTask,
            TimescaleSupport.PerfmonRegroupStatementTimeoutSeconds, null, null, "300ms", null,
            async chunk =>
            {
                decompressed.Add(chunk);
                if (chunk == held)
                {
                    await ExecAsync(holder, "BEGIN", ct);
                    await ExecAsync(holder, $"LOCK TABLE {held} IN ROW EXCLUSIVE MODE", ct);
                }
            },
            TimeSpan.FromMilliseconds(50));

    /// <summary>Puts <paramref name="interval"/> in a compression policy job's <c>compress_after</c> and leaves the rest of its config as it is.</summary>
    private static string SetCompressAfterSql(long jobId, string interval)
        => $"SELECT alter_job({jobId}, config => (SELECT j.config FROM timescaledb_information.jobs AS j WHERE j.job_id = {jobId}) || jsonb_build_object('compress_after', '{interval}'::text))";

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
