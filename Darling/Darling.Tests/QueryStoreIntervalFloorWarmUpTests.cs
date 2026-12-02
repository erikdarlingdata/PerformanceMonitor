// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// This file is part of the SQL Server Performance Monitor.
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5581: after a retention drain removes the oldest rows of an interval table, the read gate's floor read
/// (<c>MIN(first_execution_time) WHERE server_id = $1</c>) walks the index from that end and makes a heap fetch for
/// every dead entry vacuum has not removed yet. <see cref="QueryStoreIntervalFloorWarmUp"/> runs the shipped
/// floor reads once per server at the end of the retention pass, so a user's first read finds the entries marked.
///
/// <para>Source pins first (the warm-up runs only the two shipped constants, and runs after the last purge), then
/// live tests on a scratch database with autovacuum off on the table: the premise (a drain with no warm-up leaves
/// the first read walking the dead entries), the fix (the same drain through the retention pass leaves the first
/// read with few heap fetches), a locked table (skipped and logged, the purge still succeeds), a server-list
/// failure and a cancel (logged, never thrown).</para>
/// </summary>
/* #1776 own-store: everything live here lives inside its own ScratchPostgres database, so it cannot race live
   collection or any other class's tables. The class is in a collection that runs alone: the commit-log group test reads the
   cluster-wide transaction id counter, which other classes' sessions move, and the failure-kind tests reset a process-wide set. */
[Collection(QueryStoreIntervalFloorWarmUpCollection.Name)]
public sealed class QueryStoreIntervalFloorWarmUpTests
{
    private const string SkipReason =
        "Set DARLING_TEST_PG to a Postgres connection string to run the #5581 interval floor warm-up live tests.";

    /// <summary>Expired rows seeded per server. Large enough that "near the deleted count" and "a handful" cannot be confused.</summary>
    private const int ExpiredPerServer = 20_000;

    private const int KeptPerServer = 200;

    private static readonly int[] ServerIds = { 1, 2 };

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    public sealed record IntervalTable(string Name, int HorizonDays, IntervalFloorTable Kind)
    {
        public string Qualified => "collect." + Name;

        /// <summary>The renamed pre-partitioning table (#5571): on a store that is not promoted yet it holds every row, and it is where the retention pass deletes row by row.</summary>
        public string Legacy => (Kind == IntervalFloorTable.Wide ? QueryStoreIntervalPartitions.Wide : QueryStoreIntervalPartitions.Latest).Legacy;

        public string FloorSql => Kind == IntervalFloorTable.Wide
            ? QueryStoreIntervalWide.PlainTableFloorSql
            : QueryStoreIntervalLatest.PlainTableFloorSql;

        public override string ToString() => Name;
    }

    private static IntervalTable WideTable => new(
        QueryStoreIntervalWide.TableName, DarlingRetention.QueryStoreIntervalWideRetentionDays, IntervalFloorTable.Wide);

    public static TheoryData<IntervalTable> Tables => new()
    {
        new IntervalTable(
            QueryStoreIntervalWide.TableName, DarlingRetention.QueryStoreIntervalWideRetentionDays, IntervalFloorTable.Wide),
        new IntervalTable(
            QueryStoreIntervalLatest.TableName, DarlingRetention.QueryStoreIntervalLatestRetentionDays, IntervalFloorTable.Latest),
    };

    /* ---- source pins ---------------------------------------------------------------------------------- */

    /// <summary>
    /// The warm-up executes the two shipped <c>PlainTableFloorSql</c> constants, and the wide gate's whole-table floor constant
    /// (<c>PlainTableFloorAllServersSql</c>, #7746), and nothing else against an interval table: it names each constant once, its
    /// <c>FloorSql</c> hands back the per-server constants themselves, and the only statements it builds against a table are the lock timeout, the
    /// registry read and the floor reads. A copy of a floor read, or a <c>SELECT DISTINCT server_id</c> on the big table, would walk
    /// a different plan from the gate's.
    /// </summary>
    [Fact]
    public void TheWarmUp_ExecutesOnlyTheShippedFloorConstants()
    {
        var source = ReadSource("Darling", "PerformanceMonitor.Darling.Service", "QueryStoreIntervalFloorWarmUp.cs");
        var code = Regex.Replace(source, @"^\s*///.*$", string.Empty, RegexOptions.Multiline);

        Assert.Single(Regex.Matches(code, @"QueryStoreIntervalWide\.PlainTableFloorSql"));
        Assert.Single(Regex.Matches(code, @"QueryStoreIntervalLatest\.PlainTableFloorSql"));
        Assert.Single(Regex.Matches(code, @"QueryStoreIntervalWide\.PlainTableFloorAllServersSql"));
        Assert.Equal(QueryStoreIntervalWide.PlainTableFloorSql, QueryStoreIntervalFloorWarmUp.FloorSql(IntervalFloorTable.Wide));
        Assert.Equal(QueryStoreIntervalLatest.PlainTableFloorSql, QueryStoreIntervalFloorWarmUp.FloorSql(IntervalFloorTable.Latest));

        var lockTimeout = "\"SET lock_timeout = \" + lockTimeoutMilliseconds.ToString(CultureInfo.InvariantCulture)";
        /* The WAL flush, its group close and its ROLLBACK (#10258) touch no table, so this pin leaves them out. That the warm-up flushes is asserted
           from what it does: the "flushed the WAL" line in the live tests below. */
        var commands = Regex.Matches(code, @"new NpgsqlCommand\(\s*([^,]+),", RegexOptions.Singleline)
            .Select(m => Regex.Replace(m.Groups[1].Value, @"\s+", " ").Trim())
            .Where(command => command != "FlushWalSql" && command != "CloseGroupSql" && command != "\"ROLLBACK\"")
            .ToArray();
        Assert.Equal(
            new[] { lockTimeout, "sql", lockTimeout, "QueryStoreIntervalWide.PlainTableFloorAllServersSql", "ServerIdsSql" },
            commands);

        /* The only table the file reads by name is the registry; no DISTINCT over a fact table. */
        Assert.DoesNotMatch(@"\bFROM\s+collect\.(?!servers\b)", code);
        Assert.DoesNotContain("DISTINCT", code, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("\"SELECT server_id FROM collect.servers ORDER BY server_id\"", code, StringComparison.Ordinal);
    }

    /// <summary>
    /// The sweep calls the warm-up exactly once, after the last <c>PurgeOneAsync</c> (so never between two purges),
    /// handing it the two interval tables' <c>PurgeIntervalTableAsync</c> results (#5573), and not through a size
    /// threshold.
    /// </summary>
    [Fact]
    public void TheSweep_CallsTheWarmUpOnce_AfterTheLastPurge_WithTheTwoIntervalPurgeResults()
    {
        var source = ReadSource("Darling", "PerformanceMonitor.Darling.Service", "DarlingRetention.cs");
        var calls = Regex.Matches(source, @"QueryStoreIntervalFloorWarmUp\.RunAfterDrainAsync\(\s*postgres, intervalWidePartitions, intervalLatestPartitions, logger, cancellationToken\)");
        Assert.Single(calls);

        /* The sweep body ends where BuildRunRecordSummary is defined; PurgeOneAsync is defined further down. */
        var sweep = source.Substring(0, source.IndexOf("internal static (string Status, string Message) BuildRunRecordSummary(", StringComparison.Ordinal));
        var lastPurge = sweep.LastIndexOf("PurgeOneAsync(", StringComparison.Ordinal);
        var lastCaveatPrune = sweep.LastIndexOf("CollectionCaveatStore.PruneAsync(", StringComparison.Ordinal);
        Assert.True(calls[0].Index > lastPurge, "the warm-up runs after the last PurgeOneAsync call");
        Assert.True(calls[0].Index > lastCaveatPrune, "the warm-up runs after the last prune");
        Assert.True(
            calls[0].Index > source.IndexOf("var (status, message) = BuildRunRecordSummary(", StringComparison.Ordinal),
            "the warm-up runs after the run-record, so its time is not counted as the purge's");
    }

    /// <summary>
    /// Which interval purge results warm (#5573): rows deleted, or a failed part (it may have committed batches before
    /// it failed). A pass that only dropped whole day partitions, or found nothing to do, does not.
    /// </summary>
    [Theory]
    [InlineData(0, 0, 0, false)]
    [InlineData(3, 0, 0, false)]
    [InlineData(1, 1, 0, true)]
    [InlineData(2, 20_000, 0, true)]
    [InlineData(0, 0, 1, true)]
    [InlineData(2, 0, 1, true)]
    public void OnlyAPurgeThatDeletedRowsOrFailed_LeavesDeadEntries(int purged, int rowsDeleted, int failed, bool expected) =>
        Assert.Equal(
            expected,
            QueryStoreIntervalFloorWarmUp.LeftDeadEntries(new DarlingRetention.IntervalPartitionPurge(purged, rowsDeleted, failed)));

    /* ---- live ----------------------------------------------------------------------------------------- */

    /// <summary>
    /// The premise: a drain that deletes the oldest rows of two servers, with nothing reading afterwards, leaves
    /// each server's first floor read walking the dead index entries. Without this the bound below could pass on a
    /// plan that never had the problem.
    /// </summary>
    [Theory]
    [MemberData(nameof(Tables))]
    public async Task ADrainWithNoWarmUp_LeavesTheFirstFloorReadWalkingTheDeadEntries(IntervalTable table)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        var bodySucceeded = false;
        try
        {
            await using var connection = await OpenSeededAsync(scratch, table, ct);

            /* The drain's effect without the sweep: delete exactly the expired rows. */
            await ExecuteAsync(
                connection,
                $"DELETE FROM {table.Qualified} WHERE first_execution_time < now() AT TIME ZONE 'UTC' - INTERVAL '{table.HorizonDays} days'",
                ct);

            /* Only the FIRST read counts: the index is ordered by first_execution_time across all servers, so the
               first server's walk passes (and marks) the second server's dead entries too. */
            var read = await FirstReadAsync(connection, table, ServerIds[0], ct);
            Assert.True(
                read.Buffers >= ExpiredPerServer,
                $"the first read after an unwarmed drain should walk about {ExpiredPerServer} dead entries ({read})");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    /// <summary>
    /// The fix: the same drain through the retention pass ends with the warm-up, so each server's first floor read
    /// after the pass fetches only a handful of heap tuples, and the pass logs one line for the table naming its
    /// servers, its time and its slowest server. Only the first read per server counts: EXPLAIN ANALYZE marks the
    /// entries it walks, too.
    /// </summary>
    [Theory]
    [MemberData(nameof(Tables))]
    public async Task TheRetentionPass_WarmsEachServersFloorRead_SoTheFirstReadAfterItIsCheap(IntervalTable table)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        var bodySucceeded = false;
        try
        {
            await using var connection = await OpenSeededAsync(scratch, table, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var log = new CapturingTestLogger();

            /* #7007: the premise of this test needs the drain's DELETEs to commit synchronously. PostgreSQL sets a heap
               tuple's XMAX_COMMITTED hint bit only once the deleter's commit record is flushed, and an index scan marks an
               entry dead only when it sees that hint (HeapTupleIsSurelyDead). On a cluster running synchronous_commit = off
               (the throwaway CI and rig clusters did, #6972) the warm-up runs inside the ~200 ms before the WAL writer
               flushes the last commit, sets no hint, marks nothing, and the test's own read pays the whole walk. The
               scratch database sets it on (OpenSeededAsync), and the drain's product connections below inherit that. */
            await using (var probe = await postgres.OpenConnectionAsync(ct))
            await using (var show = new NpgsqlCommand("SHOW synchronous_commit", probe))
            {
                var setting = (string)(await show.ExecuteScalarAsync(ct))!;
                Assert.True(
                    setting == "on",
                    $"synchronous_commit is '{setting}' on the drain's connections; with it off the warm-up cannot set the deleted rows' commit hint bits, so it marks no index entry dead (#7007)");
            }

            var horizonWait = new HorizonWaitLogger(log, scratch.ConnectionString);
            var summary = await DarlingRetention.PurgeAsync(postgres, timescaleAvailable: false, horizonWait, ct);

            Assert.True(summary.RowsDeleted >= ExpiredPerServer * ServerIds.Length, log.Joined);
            Assert.Contains(
                $"Interval floor warm-up for {table.Kind.ToString().ToLowerInvariant()}: {ServerIds.Length} server(s) warmed, 0 skipped on a lock, 0 failed",
                log.Joined, StringComparison.Ordinal);
            Assert.Contains("slowest server", log.Joined, StringComparison.Ordinal);

            /* #7007: nothing may read the table between the warm-up and the first floor read below. A SELECT COUNT(*)
               here is an index-only scan on the same idx_..._first_exec index the floor read walks (40,032 heap
               fetches on the wide table, measured with the warm-up removed), so it marks the dead entries itself:
               the first read stays cheap with or without the warm-up, and the test proved nothing. The row count is
               asserted after the reads. */
            foreach (var serverId in ServerIds)
            {
                var read = await FirstReadAsync(connection, table, serverId, ct);
                var holders = read.Buffers > 1_000 ? await HorizonHoldersAsync(connection, ct) : string.Empty;
                var holderStillOpen = !holders.EndsWith(":: none", StringComparison.Ordinal);
                if (read.Buffers > 1_000 && (holderStillOpen || horizonWait.TimedOutHolders is not null))
                {
                    /* PostgreSQL marks an index entry dead only when its row is dead to every open snapshot, and the
                       suite runs other classes against this cluster: one of them has a transaction open that predates
                       the drain, so the entries stay live and no read can mark them. That is the documented limit of
                       the warm-up (#5581), not a defect; the premise and wiring tests above still ran. The wait before
                       the warm-up gives such a holder 30 seconds to end; one that outlasts it, or that ended after the
                       warm-up ran (the read then finds the warm-up has marked nothing: measured, #7007), skips here. */
                    bodySucceeded = true;
                    Assert.Skip("A transaction open on this cluster predates the drain, so no read can mark its dead entries: "
                        + (holderStillOpen ? holders : horizonWait.TimedOutHolders));
                }

                Assert.True(
                    read.Buffers <= 1_000 && (read.HeapFetches ?? 0) <= 1_000,
                    $"server {serverId}: the first read after the warm-up should touch a handful of pages, not the {ExpiredPerServer} dead entries the drain left ({read}); horizon holders: {holders}; {string.Join(" | ", log.Lines.Where(l => l.Contains("warm-up", StringComparison.Ordinal)))}");
            }

            Assert.Equal(KeptPerServer * ServerIds.Length, await CountAsync(connection, table.Qualified, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    /// <summary>
    /// #10258: the drain's last commit is asynchronous (the run-record the sweep writes right after it is, and on a quiet
    /// store shares its commit-log group), and the warm-up runs a millisecond later with nothing in between that flushes
    /// the WAL. PostgreSQL then withholds the deleted rows' commit hint, an index scan marks no entry dead, and the warm-up
    /// logs "warmed" while the first real read pays the whole walk. The warm-up flushes the WAL itself before its first read,
    /// so the first read after it touches a handful of pages. Nothing here closes an xid group or flushes, and the cluster's WAL
    /// writer is left alone.
    ///
    /// <para>The race is only open while the drain's commit is unflushed. On a shared cluster another backend's synchronous
    /// commit, or the WAL writer, can flush it before the warm-up runs, and the run then proves nothing, so the test reads the
    /// WAL position the drain's commit reached and repeats the drain (up to five times) until the flush position is still short
    /// of it just before the warm-up. It skips only when all five tries were already flushed. After the warm-up it asserts that
    /// the warm-up's own "flushed the WAL" line was logged, so a product that never flushes fails even when another backend
    /// flushed the commit, and that the flush position has reached the drain's commit.</para>
    /// </summary>
    [Theory]
    [MemberData(nameof(Tables))]
    public async Task TheWarmUp_AfterAnAsyncCommitDrain_StillMarksTheDrainedEntries(IntervalTable table)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        var bodySucceeded = false;
        try
        {
            await using var connection = await OpenSeededAsync(scratch, table, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var log = new CapturingTestLogger();

            /* The drain, committed asynchronously like the run-record that follows it. Its commit LSN is the group's, and
               it is ahead of the flush position until something flushes the WAL. On a shared cluster another backend's
               synchronous commit, or the WAL writer, can flush it before the warm-up runs, and such a run proves nothing
               (it cannot show the flush). So the drain is repeated, from a reseeded table, until the commit is
               still unflushed at the check, and the test skips only when five tries in a row were flushed. */
            const int MaxDrainAttempts = 5;
            var drainCommitLsn = string.Empty;
            var holderOpenBeforeWarmUp = false;
            var holdersBeforeWarmUp = string.Empty;
            var unflushed = false;
            for (var attempt = 1; attempt <= MaxDrainAttempts && !unflushed; attempt++)
            {
                if (attempt > 1)
                {
                    await ExecuteAsync(connection, "SET synchronous_commit = on", ct);
                    await ExecuteAsync(connection, $"TRUNCATE {table.Legacy}", ct);
                    await SeedRowsAsync(connection, table, ct);
                }

                await ExecuteAsync(connection, "SET synchronous_commit = off", ct);
                await ExecuteAsync(
                    connection,
                    $"DELETE FROM {table.Qualified} WHERE first_execution_time < now() AT TIME ZONE 'UTC' - INTERVAL '{table.HorizonDays} days'",
                    ct);
                drainCommitLsn = await WalInsertLsnAsync(connection, ct);

                /* A snapshot that is open now and closes before the read below leaves the read with no holder to see, while the
                   warm-up (which ran with the holder open) marked nothing: the read would walk every dead entry and the check
                   after it would find "none". So the holders are read once here, before the warm-up, with no wait and no WAL
                   write (a pg_stat_activity read), and either this read or the one after the first read skips the test. The wait
                   and group close the retention-pass test uses (HorizonWaitLogger) are not used: they would hide the defect. */
                holdersBeforeWarmUp = await HorizonHoldersAsync(connection, ct);
                holderOpenBeforeWarmUp = !holdersBeforeWarmUp.EndsWith(":: none", StringComparison.Ordinal);

                /* The check is the last statement before the warm-up, so the window in which something else can flush is one round trip. */
                unflushed = !await WalFlushedPastAsync(connection, drainCommitLsn, ct);
            }

            await RunAfterDrainAsync(postgres, table, log, ct);

            /* The warm-up's own flush ran. Whatever another backend flushed, a product that never flushes fails here, before
               the skip below. */
            Assert.Contains("flushed the WAL in", log.Joined, StringComparison.Ordinal);
            Assert.True(
                await WalFlushedPastAsync(connection, drainCommitLsn, ct),
                $"the warm-up left the drain's commit (WAL position {drainCommitLsn}) unflushed; {log.Joined}");
            Assert.Equal(0, log.CountAtLevel(LogLevel.Warning));

            if (!unflushed)
            {
                bodySucceeded = true;
                Assert.Skip($"The drain's commit (last WAL position {drainCommitLsn}) was already flushed at the check in each of {MaxDrainAttempts} tries, by other backends' synchronous commits or the WAL writer, so this run cannot show whether the warm-up flushes it.");
            }

            foreach (var serverId in ServerIds)
            {
                var read = await FirstReadAsync(connection, table, serverId, ct);
                var holders = read.Buffers > 1_000 ? await HorizonHoldersAsync(connection, ct) : string.Empty;
                var holderStillOpen = !holders.EndsWith(":: none", StringComparison.Ordinal);
                if (read.Buffers > 1_000 && (holderStillOpen || holderOpenBeforeWarmUp))
                {
                    /* The same documented limit as the retention-pass test (#5581): a transaction on this shared cluster
                       that predates the drain keeps the entries live, so no read can mark them. It may have ended since
                       the warm-up ran, which is why the holders are read before it too. */
                    bodySucceeded = true;
                    Assert.Skip("A transaction open on this cluster predates the drain, so no read can mark its dead entries: "
                        + (holderStillOpen ? holders : holdersBeforeWarmUp));
                }

                Assert.True(
                    read.Buffers <= 1_000 && (read.HeapFetches ?? 0) <= 1_000,
                    $"server {serverId}: the first read after a warm-up that follows an asynchronous drain commit should touch a handful of pages, not the {ExpiredPerServer} dead entries the drain left ({read}); {log.Joined}");
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    /// <summary>
    /// #10258: the flush is only an optimisation, so when it fails the warm-up logs one warning and goes on. The scratch database
    /// has <c>pg_logical_emit_message</c> revoked from PUBLIC (the catalog is per database, so no other class sees it) and the
    /// warm-up runs as an ordinary role, so the flush fails with a permission error inside its <c>BEGIN ... COMMIT</c>. The
    /// explicit ROLLBACK the failure arm sends is not observable here: Npgsql also rolls back an open block when it resets a
    /// connection on return to the pool, so the test shows one warning and a warm-up that still warms every server, not the
    /// ROLLBACK itself.
    /// </summary>
    [Fact]
    public async Task AFailedWalFlush_IsLoggedOnce_AndTheWarmUpStillWarmsEveryServer()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var table = WideTable;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        var role = "warmup_flush_" + Guid.NewGuid().ToString("N").Substring(0, 8);
        var bodySucceeded = false;
        try
        {
            await using var connection = await OpenSeededAsync(scratch, table, ct);
            await ExecuteAsync(connection, EmitMessageRevokeSql, ct);
            await using var roleSource = await OrdinaryRoleSourceAsync(connection, scratch, role, ct);
            var log = new CapturingTestLogger();
            QueryStoreIntervalFloorWarmUp.ResetFlushFailureWarningForTests();

            /* Two warm-ups with the same permanent failure: only the first warns, so a failure that never goes away does not
               warn on every daily retention pass for the life of the process. */
            await RunAfterDrainAsync(roleSource, table, log, ct);
            await RunAfterDrainAsync(roleSource, table, log, ct);

            Assert.Equal(1, log.CountAtLevel(LogLevel.Warning));
            Assert.Equal(1, log.Lines.Count(line => line.StartsWith("Debug:", StringComparison.Ordinal)
                && line.Contains("could not flush the WAL", StringComparison.Ordinal)));
            Assert.Contains("could not flush the WAL", log.Joined, StringComparison.Ordinal);
            Assert.Equal(2, log.Lines.Count(line => line.Contains(
                $"Interval floor warm-up for wide: {ServerIds.Length} server(s) warmed, 0 skipped on a lock, 0 failed",
                StringComparison.Ordinal)));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await ExecuteAsync(cleanup, EmitMessageGrantSql, cleanupCt);
                await ExecuteAsync(cleanup, DropRoleSql(role), cleanupCt);
            });
        }
    }

    /// <summary>
    /// #10258: the warning is once per kind of failure, not once per process. A transient first failure (here a data source that
    /// was disposed, which stands in for a pool blip) must not use up the warning that a later permanent failure (the role has no
    /// EXECUTE on <c>pg_logical_emit_message</c>, SQLSTATE 42501) needs, or the operator would never see the permanent one.
    /// </summary>
    [Fact]
    public async Task ATransientFlushFailure_DoesNotUseUpTheWarning_ThatAPermanentOneNeeds()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var table = WideTable;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        var role = "warmup_flush_" + Guid.NewGuid().ToString("N").Substring(0, 8);
        var bodySucceeded = false;
        try
        {
            await using var connection = await OpenSeededAsync(scratch, table, ct);
            await ExecuteAsync(connection, EmitMessageRevokeSql, ct);
            await using var roleSource = await OrdinaryRoleSourceAsync(connection, scratch, role, ct);
            var log = new CapturingTestLogger();
            QueryStoreIntervalFloorWarmUp.ResetFlushFailureWarningForTests();

            var disposed = NpgsqlDataSource.Create(scratch.ConnectionString);
            await disposed.DisposeAsync();
            await QueryStoreIntervalFloorWarmUp.FlushWalAsync(disposed, log, ct);
            await RunAfterDrainAsync(roleSource, table, log, ct);

            Assert.Equal(2, log.Lines.Count(line => line.StartsWith("Warning:", StringComparison.Ordinal)
                && line.Contains("could not flush the WAL", StringComparison.Ordinal)));
            Assert.Equal(0, log.Lines.Count(line => line.StartsWith("Debug:", StringComparison.Ordinal)
                && line.Contains("could not flush the WAL", StringComparison.Ordinal)));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await ExecuteAsync(cleanup, EmitMessageGrantSql, cleanupCt);
                await ExecuteAsync(cleanup, DropRoleSql(role), cleanupCt);
            });
        }
    }

    /// <summary>
    /// #10258: a command timeout, a refused connect and a reset are all <see cref="NpgsqlException"/>s, and differ only in the inner
    /// exception. A pool blip first must not use up the warning a lasting timeout needs, so the two kinds each warn once and a
    /// repeat of either is a debug line.
    /// </summary>
    [Fact]
    public void FlushFailuresThatDifferOnlyInTheirInnerException_AreDifferentKinds()
    {
        QueryStoreIntervalFloorWarmUp.ResetFlushFailureWarningForTests();
        var log = new CapturingTestLogger();
        var refused = new NpgsqlException("x", new System.Net.Sockets.SocketException());
        var timeout = new NpgsqlException("x", new TimeoutException());

        QueryStoreIntervalFloorWarmUp.LogFlushFailure(log, refused, "refused");
        QueryStoreIntervalFloorWarmUp.LogFlushFailure(log, timeout, "timeout");

        Assert.Equal(2, log.CountAtLevel(LogLevel.Warning));

        QueryStoreIntervalFloorWarmUp.LogFlushFailure(log, timeout, "timeout again");

        Assert.Equal(2, log.CountAtLevel(LogLevel.Warning));
        Assert.Equal(1, log.CountAtLevel(LogLevel.Debug));
    }

    /// <summary>
    /// #10258: an exhausted pool on open and a command timeout in the flush are both an <see cref="NpgsqlException"/> with a
    /// <see cref="TimeoutException"/> inside. A pool blip on open must not use up the warning a lasting flush timeout needs, so
    /// the same exception reported for the open step and for the flush step warns twice.
    /// </summary>
    [Fact]
    public void TheSameFailure_InTheOpenStepAndTheFlushStep_WarnsOncePerStep()
    {
        QueryStoreIntervalFloorWarmUp.ResetFlushFailureWarningForTests();
        var log = new CapturingTestLogger();
        var timeout = new NpgsqlException("x", new TimeoutException());

        QueryStoreIntervalFloorWarmUp.LogFlushFailure(log, timeout, "open", QueryStoreIntervalFloorWarmUp.FlushPhaseOpen);
        QueryStoreIntervalFloorWarmUp.LogFlushFailure(log, timeout, "flush", QueryStoreIntervalFloorWarmUp.FlushPhaseFlush);

        Assert.Equal(2, log.CountAtLevel(LogLevel.Warning));

        QueryStoreIntervalFloorWarmUp.LogFlushFailure(log, timeout, "open again", QueryStoreIntervalFloorWarmUp.FlushPhaseOpen);

        Assert.Equal(2, log.CountAtLevel(LogLevel.Warning));
        Assert.Equal(1, log.CountAtLevel(LogLevel.Debug));
    }

    /// <summary>
    /// #10258: <see cref="QueryStoreIntervalFloorWarmUp.FlushWalAsync"/> keys a failure to the step that failed. A data source that
    /// cannot connect fails in the open step, so its warning takes the open kind and not the flush kind. A wrong starting phase
    /// in the method (the flush step before the connection opens) would take the flush kind instead and this test would fail on
    /// the two follow-up reports below. No PostgreSQL is needed, so the test never skips.
    /// </summary>
    [Fact]
    public async Task AFailureToConnect_IsKeyedToTheOpenStep_NotTheFlushStep()
    {
        var ct = TestContext.Current.CancellationToken;

        var listener = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0);
        listener.Start();
        var port = ((System.Net.IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();

        await using var source = NpgsqlDataSource.Create(
            "Host=127.0.0.1;Port=" + port.ToString(CultureInfo.InvariantCulture) + ";Username=x;Timeout=15;Pooling=false");

        Exception? caught = null;
        try
        {
            await using var connection = await source.OpenConnectionAsync(ct);
        }
        catch (Exception ex)
        {
            caught = ex;
        }

        Assert.NotNull(caught);

        QueryStoreIntervalFloorWarmUp.ResetFlushFailureWarningForTests();
        var log = new CapturingTestLogger();
        await QueryStoreIntervalFloorWarmUp.FlushWalAsync(source, log, ct);

        Assert.Equal(1, log.CountAtLevel(LogLevel.Warning));

        var openAgain = new CapturingTestLogger();
        QueryStoreIntervalFloorWarmUp.LogFlushFailure(
            openAgain, caught!, "x", QueryStoreIntervalFloorWarmUp.FlushPhaseOpen);

        Assert.Equal(0, openAgain.CountAtLevel(LogLevel.Warning));

        var flushFirst = new CapturingTestLogger();
        QueryStoreIntervalFloorWarmUp.LogFlushFailure(
            flushFirst, caught!, "x", QueryStoreIntervalFloorWarmUp.FlushPhaseFlush);

        Assert.Equal(1, flushFirst.CountAtLevel(LogLevel.Warning));
    }

    /// <summary>
    /// #10258: the group close and the flush each have their own kinds. Revoked plpgsql USAGE and revoked EXECUTE on
    /// <c>pg_logical_emit_message</c> both raise 42501, so without the <c>group:</c> prefix the second failure would count as a
    /// repeat of the first and the operator would see one warning for two problems. The scratch database has both revoked from
    /// PUBLIC (the catalog is per database, so no other class sees it) and the warm-up runs as an ordinary role: two warnings on
    /// the first call, none on the second, and a debug line for each failure.
    /// </summary>
    [Fact]
    public async Task AFailedGroupClose_AndAFailedFlush_WithTheSameSqlState_EachWarnOnce()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var table = WideTable;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        var role = "warmup_flush_" + Guid.NewGuid().ToString("N").Substring(0, 8);
        var bodySucceeded = false;
        try
        {
            await using var connection = await OpenSeededAsync(scratch, table, ct);
            await ExecuteAsync(connection, EmitMessageRevokeSql, ct);
            await ExecuteAsync(connection, "REVOKE USAGE ON LANGUAGE plpgsql FROM PUBLIC", ct);
            await using var roleSource = await OrdinaryRoleSourceAsync(connection, scratch, role, ct);
            var log = new CapturingTestLogger();
            QueryStoreIntervalFloorWarmUp.ResetFlushFailureWarningForTests();

            await QueryStoreIntervalFloorWarmUp.FlushWalAsync(roleSource, log, ct);

            Assert.Equal(2, log.CountAtLevel(LogLevel.Warning));
            Assert.Equal(1, log.Lines.Count(line => line.StartsWith("Warning:", StringComparison.Ordinal)
                && line.Contains("commit-log group", StringComparison.Ordinal)));
            Assert.Equal(1, log.Lines.Count(line => line.StartsWith("Warning:", StringComparison.Ordinal)
                && line.Contains("could not flush the WAL", StringComparison.Ordinal)));

            await QueryStoreIntervalFloorWarmUp.FlushWalAsync(roleSource, log, ct);

            Assert.Equal(2, log.CountAtLevel(LogLevel.Warning));
            Assert.Equal(1, log.Lines.Count(line => line.StartsWith("Debug:", StringComparison.Ordinal)
                && line.Contains("commit-log group", StringComparison.Ordinal)));
            Assert.Equal(1, log.Lines.Count(line => line.StartsWith("Debug:", StringComparison.Ordinal)
                && line.Contains("could not flush the WAL", StringComparison.Ordinal)));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await ExecuteAsync(cleanup, "GRANT USAGE ON LANGUAGE plpgsql TO PUBLIC", cleanupCt);
                await ExecuteAsync(cleanup, EmitMessageGrantSql, cleanupCt);
                await ExecuteAsync(cleanup, DropRoleSql(role), cleanupCt);
            });
        }
    }

    /// <summary>
    /// #10258: the warm-up closes the drain's commit-log group (32 consecutive transaction ids) before it flushes the WAL, so no
    /// other session's asynchronous commit can take an id in that group after the flush and raise the group's LSN again. The test
    /// spends ids in autocommit until the next id starts a group, so the "drain" (a DELETE in its own transaction) lands first in
    /// its group, then runs the real <see cref="QueryStoreIntervalFloorWarmUp.FlushWalAsync"/> and reads the next id the counter
    /// will hand out. That id is in a later group than the drain's. The counter only moves forward, so other sessions on the
    /// cluster cannot make this fail with the fix, and with the group close removed the counter stays in the drain's group.
    /// </summary>
    [Fact]
    public async Task TheWalFlush_FirstClosesTheCommitLogGroupTheDrainSitsIn()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var log = new CapturingTestLogger();
            await ExecuteAsync(connection, "CREATE TABLE group_probe (id int); INSERT INTO group_probe VALUES (1)", ct);

            /* The next id the counter hands out is xmax of a fresh snapshot (a read, it takes no id). Spend ids, one autocommit
               transaction each, until that id is the first of a group. */
            long next;
            var spent = 0;
            while ((next = await NextTransactionIdAsync(connection, ct)) % 32 != 0)
            {
                /* Other classes spend ids on the same cluster at the same time, so the counter can keep moving past a group start
                   between two reads. That is this test's premise failing, not the rule under test, so it skips. */
                Assert.SkipWhen(
                    ++spent > 64,
                    $"the transaction id counter never reached the start of a group in 64 tries (next id {next}): other sessions on the cluster keep taking ids");
                await using var take = new NpgsqlCommand("SELECT pg_catalog.pg_current_xact_id()::pg_catalog.text::pg_catalog.int8", connection);
                await take.ExecuteScalarAsync(ct);
            }

            long deleter;
            await using (var transaction = await connection.BeginTransactionAsync(ct))
            {
                await using (var delete = new NpgsqlCommand("DELETE FROM group_probe", connection, transaction))
                {
                    await delete.ExecuteNonQueryAsync(ct);
                }

                await using var read = new NpgsqlCommand("SELECT pg_catalog.pg_current_xact_id()::pg_catalog.text::pg_catalog.int8", connection, transaction);
                deleter = (long)(await read.ExecuteScalarAsync(ct))!;
                await transaction.CommitAsync(ct);
            }

            await QueryStoreIntervalFloorWarmUp.FlushWalAsync(postgres, log, ct);
            var after = await NextTransactionIdAsync(connection, ct);

            Assert.Contains("flushed the WAL in", log.Joined, StringComparison.Ordinal);
            Assert.Equal(0, log.CountAtLevel(LogLevel.Warning));
            Assert.True(
                after / 32 > deleter / 32,
                $"the warm-up left the transaction id counter (next id {after}) in the deleter's commit-log group (deleter id {deleter}), so another session's asynchronous commit can still raise that group's LSN after the flush; {log.Joined}");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    /// <summary>
    /// #10258: the group close is only an optimisation too. When the role has no USAGE on plpgsql the DO is refused (42501), and
    /// the warm-up logs exactly one warning for it (the group one) and still flushes the WAL: the success line is present. The
    /// scratch database has USAGE on plpgsql revoked from PUBLIC (the catalog is per database, so no other class sees it) and the
    /// warm-up runs as an ordinary role. The role's later commands do not need plpgsql: the flush is plain SQL.
    /// </summary>
    [Fact]
    public async Task AFailedGroupClose_IsLoggedOnce_AndTheWalFlushStillRuns()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var table = WideTable;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        var role = "warmup_flush_" + Guid.NewGuid().ToString("N").Substring(0, 8);
        var bodySucceeded = false;
        try
        {
            await using var connection = await OpenSeededAsync(scratch, table, ct);
            await ExecuteAsync(connection, "REVOKE USAGE ON LANGUAGE plpgsql FROM PUBLIC", ct);
            await using var roleSource = await OrdinaryRoleSourceAsync(connection, scratch, role, ct);
            var log = new CapturingTestLogger();
            QueryStoreIntervalFloorWarmUp.ResetFlushFailureWarningForTests();

            await QueryStoreIntervalFloorWarmUp.FlushWalAsync(roleSource, log, ct);

            Assert.Equal(1, log.CountAtLevel(LogLevel.Warning));
            Assert.Contains("commit-log group", log.Joined, StringComparison.Ordinal);
            Assert.Contains("flushed the WAL in", log.Joined, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await ExecuteAsync(cleanup, "GRANT USAGE ON LANGUAGE plpgsql TO PUBLIC", cleanupCt);
                await ExecuteAsync(cleanup, DropRoleSql(role), cleanupCt);
            });
        }
    }

    /// <summary>
    /// #10258: the suite connects as a superuser, so nothing else shows the flush runs as the store's own role. The managed store
    /// gives the service a login that is not a superuser and cannot create databases or roles; the warm-up runs as such a role
    /// here, and the flush must succeed (it logs how long it took) with no warning.
    /// </summary>
    [Fact]
    public async Task TheWalFlush_RunsAsAnOrdinaryStoreRole_WithNoWarning()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var table = WideTable;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        var role = "warmup_flush_" + Guid.NewGuid().ToString("N").Substring(0, 8);
        var bodySucceeded = false;
        try
        {
            await using var connection = await OpenSeededAsync(scratch, table, ct);
            await using var roleSource = await OrdinaryRoleSourceAsync(connection, scratch, role, ct);
            var log = new CapturingTestLogger();

            await RunAfterDrainAsync(roleSource, table, log, ct);

            Assert.Equal(0, log.CountAtLevel(LogLevel.Warning));
            Assert.Contains("flushed the WAL in", log.Joined, StringComparison.Ordinal);
            Assert.Contains(
                $"Interval floor warm-up for wide: {ServerIds.Length} server(s) warmed, 0 skipped on a lock, 0 failed",
                log.Joined, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await ExecuteAsync(cleanup, DropRoleSql(role), cleanupCt);
            });
        }
    }

    /// <summary>
    /// A table with an ACCESS EXCLUSIVE lock queued or held (a schema upgrade step, a partition step) makes each
    /// warm-up read time out on <c>lock_timeout</c>: every server is skipped and logged inside the timeout instead of
    /// waiting on the lock, and the purge that preceded it still reports success. The lock is taken the moment the
    /// sweep logs its summary, which is after the last purge and before the warm-up, so the purge's own DELETEs are
    /// not the statements that block.
    /// </summary>
    [Fact]
    public async Task ALockedTable_SkipsEachServer_LogsIt_AndThePurgeStillSucceeds()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var table = WideTable;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        var bodySucceeded = false;
        try
        {
            await using var connection = await OpenSeededAsync(scratch, table, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

            await using var locker = new NpgsqlConnection(scratch.ConnectionString);
            await locker.OpenAsync(ct);
            var inner = new CapturingTestLogger();
            var log = new LockOnSummaryLogger(inner, locker, table.Qualified);

            var summary = await DarlingRetention.PurgeAsync(postgres, timescaleAvailable: false, log, ct);

            Assert.True(log.Locked, "the test's lock was taken before the warm-up");
            Assert.True(summary.RowsDeleted >= ExpiredPerServer * ServerIds.Length, inner.Joined);
            Assert.Contains(
                $"Interval floor warm-up for wide: 0 server(s) warmed, {ServerIds.Length} skipped on a lock, 0 failed",
                inner.Joined, StringComparison.Ordinal);
            Assert.Contains("the table is locked", inner.Joined, StringComparison.Ordinal);
            Assert.Equal(0, inner.CountAtLevel(LogLevel.Error));
            /* The warm-up's own logged time (not the whole pass's, which includes the purge and varies with load):
               each skipped server costs about its lock timeout. */
            var logged = Regex.Match(inner.Joined, @"Interval floor warm-up for wide: .*?, (\d+) ms total");
            Assert.True(logged.Success, inner.Joined);
            Assert.True(
                long.Parse(logged.Groups[1].Value, CultureInfo.InvariantCulture)
                    < ServerIds.Length * (QueryStoreIntervalFloorWarmUp.LockTimeoutMilliseconds + 10_000),
                $"the warm-up took {logged.Groups[1].Value} ms; each skipped server should cost about its lock timeout");

            await using (var rollback = new NpgsqlCommand("ROLLBACK", locker))
            {
                await rollback.ExecuteNonQueryAsync(ct);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    /// <summary>
    /// A warm-up that cannot read the server list (here the registry table is gone) logs the failure and the purge
    /// around it still returns its summary with the rows it deleted.
    /// </summary>
    [Fact]
    public async Task AWarmUpFailure_IsLogged_AndDoesNotFailThePurge()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var table = WideTable;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        var bodySucceeded = false;
        try
        {
            await using var connection = await OpenSeededAsync(scratch, table, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await ExecuteAsync(connection, "ALTER TABLE collect.servers RENAME TO servers_renamed_for_test", ct);
            var log = new CapturingTestLogger();

            var summary = await DarlingRetention.PurgeAsync(postgres, timescaleAvailable: false, log, ct);

            Assert.True(summary.RowsDeleted >= ExpiredPerServer * ServerIds.Length, log.Joined);
            Assert.Contains("could not read the server list", log.Joined, StringComparison.Ordinal);
            Assert.Equal(0, log.CountAtLevel(LogLevel.Error));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    /// <summary>A cancelled token stops the warm-up quietly: it reports the cancel in its result and throws nothing.</summary>
    [Fact]
    public async Task ACancel_StopsTheWarmUp_WithoutThrowing()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var log = new CapturingTestLogger();
            using var cancelled = new CancellationTokenSource();
            await cancelled.CancelAsync();

            var result = await QueryStoreIntervalFloorWarmUp.WarmAsync(postgres, IntervalFloorTable.Wide, log, cancelled.Token);
            await QueryStoreIntervalFloorWarmUp.RunAfterDrainAsync(
                postgres, new DarlingRetention.IntervalPartitionPurge(1, 5, 0), new DarlingRetention.IntervalPartitionPurge(1, 5, 0), log, cancelled.Token);

            Assert.True(result.Cancelled);
            Assert.Equal(0, result.ServersWarmed);
            Assert.Equal(0, log.CountAtLevel(LogLevel.Error));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    /// <summary>
    /// #5573: a promoted store whose pass only DROPS a whole expired day partition (and the legacy table, whose bound
    /// has expired) deletes no row, so it leaves no dead index entry (a dropped partition takes its indexes with it)
    /// and the pass logs no warm-up line, for either table. The pass is still a real drain: the partition is gone.
    /// </summary>
    [Fact]
    public async Task APassThatOnlyDropsWholePartitions_DoesNotWarm()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var log = new CapturingTestLogger();
            /* #10251: seeded from the real clock, not LiveClock. DarlingRetention.PurgeAsync reads DateTime.UtcNow and takes no
               clock, so a pinned day ahead of the real day seeds a "whole expired day" the pass does not yet see as expired
               (the pinned-hour CI job failed this test at 00:30 UTC on the next day). */
            var utcNow = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Utc);

            var dropped = new List<string>();
            foreach (var table in QueryStoreIntervalPartitions.All)
            {
                /* Promoted far enough back that the legacy bound and the first day partitions are older than the
                   cutoff: a whole expired day exists, holding a row. */
                await QueryStoreIntervalRetentionTestKit.PromoteAsync(
                    connection, table, utcNow.AddDays(-(table.HorizonDays + 4)), log, ct);
                await QueryStoreIntervalPartitions.CreateAheadAsync(connection, table, utcNow, log, ct);
                var wholeDay = QueryStoreIntervalPartitions.DayStart(utcNow.AddDays(-table.HorizonDays)).AddDays(-1);
                Assert.True(await QueryStoreIntervalRetentionTestKit.ExistsAsync(connection, table.DayPartition(wholeDay), ct));
                await QueryStoreIntervalRetentionTestKit.InsertAsync(connection, table, wholeDay.AddHours(12), 1, ct);
                dropped.Add(table.DayPartition(wholeDay));
            }

            await DarlingRetention.PurgeAsync(postgres, timescaleAvailable: false, log, ct);

            foreach (var partition in dropped)
            {
                Assert.False(await QueryStoreIntervalRetentionTestKit.ExistsAsync(connection, partition, ct), partition + " was dropped by the pass");
            }

            Assert.DoesNotContain("Interval floor warm-up", log.Joined, StringComparison.Ordinal);
            Assert.Equal(0, log.CountAtLevel(LogLevel.Error));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    /// <summary>A drain that deleted nothing does not warm: the gate's cost is one index probe then, and the pass logs no warm-up line.</summary>
    [Fact]
    public async Task ADrainThatDeletedNothing_DoesNotWarm()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var log = new CapturingTestLogger();

            await DarlingRetention.PurgeAsync(postgres, timescaleAvailable: false, log, ct);

            Assert.DoesNotContain("Interval floor warm-up", log.Joined, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    /* ---- helpers -------------------------------------------------------------------------------------- */

    /// <summary>
    /// Migrates the scratch store, registers <see cref="ServerIds"/>, turns autovacuum off on the table, seeds each
    /// server with expired rows (older than the horizon) and kept rows (yesterday), then vacuums once by hand so the
    /// visibility map is set: that is what makes a dead entry cost a heap fetch after the drain, as on a real store.
    /// </summary>
    private static async Task<NpgsqlConnection> OpenSeededAsync(ScratchPostgres scratch, IntervalTable table, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        /* #7007: synchronous commits, whatever the cluster's default is (see the warm-up test). The database setting
           is what the drain's product connections get; the session setting is this connection's, which seeds, vacuums
           and deletes, so VACUUM finds each commit flushed and sets the visibility map the premise relies on. */
        await ExecuteAsync(connection, $"ALTER DATABASE \"{scratch.DatabaseName}\" SET synchronous_commit = on", ct);
        await ExecuteAsync(connection, "SET synchronous_commit = on", ct);

        await PgMigrations.MigrateAsync(connection, ct);

        foreach (var serverId in ServerIds)
        {
            await ExecuteAsync(
                connection,
                $"INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, created_date, modified_date) VALUES ({serverId.ToString(CultureInfo.InvariantCulture)}, 'warm-{serverId.ToString(CultureInfo.InvariantCulture)}', 'warm-{serverId.ToString(CultureInfo.InvariantCulture)}', TRUE, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC')",
                ct);
        }

        /* #5573: the table is partitioned, and a partitioned parent has no storage options. On a store that is not
           promoted, the legacy table is attached as MINVALUE..MAXVALUE, so every seeded row lands in it and the
           retention pass row-purges it by name: that is where the dead index entries are. */
        await ExecuteAsync(connection, $"ALTER TABLE {table.Legacy} SET (autovacuum_enabled = false)", ct);

        await SeedRowsAsync(connection, table, ct);
        return connection;
    }

    /// <summary>The expired and kept rows for every server, then one hand VACUUM (see <see cref="OpenSeededAsync"/>).</summary>
    private static async Task SeedRowsAsync(NpgsqlConnection connection, IntervalTable table, CancellationToken ct)
    {
        /* #5608: the rows land in the one legacy table (MINVALUE..MAXVALUE), so no chunk or day boundary is in play; the clock goes through LiveClock so a run can be proved at any hour. */
        var utcNow = LiveClock.Now();
        var expiredStart = utcNow.AddDays(-(table.HorizonDays + 5));
        var keptStart = utcNow.AddDays(-1);
        foreach (var serverId in ServerIds)
        {
            var idOffset = serverId * 1_000_000L;
            await SeedAsync(connection, table, serverId, expiredStart, ExpiredPerServer, idOffset, ct);
            await SeedAsync(connection, table, serverId, keptStart, KeptPerServer, idOffset + ExpiredPerServer, ct);
        }

        await ExecuteAsync(connection, $"VACUUM (ANALYZE) {table.Legacy}", ct);
    }

    private static async Task SeedAsync(
        NpgsqlConnection connection, IntervalTable table, int serverId, DateTime start, int count, long idOffset, CancellationToken ct)
    {
        var sql = table.Kind == IntervalFloorTable.Wide
            ? @"
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time, module_name, query_text, query_hash, execution_count, replica_role, runtime_stats_interval_id)
SELECT $1 + (g - 1) * INTERVAL '1 second' + INTERVAL '1 minute', $5, 'db', g + $4, 1, 'exec',
       $1 + (g - 1) * INTERVAL '1 second', $1 + (g - 1) * INTERVAL '1 second' + INTERVAL '1 minute',
       'mod', 'select 1', 'qh', 1, NULL, g + $4
FROM generate_series(1, $2) AS g;"
            : @"
INSERT INTO collect.query_store_interval_latest
(server_id, database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time, collection_time, query_plan_hash, query_hash, execution_count, avg_cpu_time_us, avg_duration_us, last_execution_time, is_forced_plan, force_failure_count, query_text)
SELECT $5, 'db', g + $4, 1, NULL, g + $4,
       $1 + (g - 1) * INTERVAL '1 second', $1 + (g - 1) * INTERVAL '1 second' + INTERVAL '1 minute',
       'ph', 'qh', 1, 1, 1, $1 + (g - 1) * INTERVAL '1 second' + INTERVAL '1 minute',
       false, 0, 'select 1'
FROM generate_series(1, $2) AS g;";

        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = start });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = count });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = 0 });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = idOffset });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) of the shipped floor read for one server: the plan's top node type,
    /// its "Heap Fetches" when it is an index-only scan (the only node that reports that figure), and the buffers
    /// the whole plan touched. A walk over dead entries shows up in both numbers; the buffers are what a plain index
    /// scan, which has no "Heap Fetches", still reports.
    /// </summary>
    private static async Task<FloorRead> FirstReadAsync(
        NpgsqlConnection connection, IntervalTable table, int serverId, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + table.FloorSql, connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        var json = (string)(await command.ExecuteScalarAsync(ct))!;

        using var document = JsonDocument.Parse(json);
        var plan = document.RootElement[0].GetProperty("Plan");
        var fetches = new List<long>();
        var nodes = new List<string>();
        CollectNodes(plan, fetches, nodes);
        var buffers = plan.GetProperty("Shared Hit Blocks").GetInt64() + plan.GetProperty("Shared Read Blocks").GetInt64();
        return new FloorRead(fetches.Count == 0 ? null : fetches.Sum(), buffers, string.Join(" > ", nodes));
    }

    private sealed record FloorRead(long? HeapFetches, long Buffers, string Nodes)
    {
        public override string ToString() =>
            $"{Nodes}: {(HeapFetches is null ? "no heap-fetch figure" : HeapFetches + " heap fetches")}, {Buffers} buffers";
    }

    private static void CollectNodes(JsonElement node, List<long> fetches, List<string> nodes)
    {
        nodes.Add(node.GetProperty("Node Type").GetString()!);
        if (node.TryGetProperty("Heap Fetches", out var heap) && heap.ValueKind == JsonValueKind.Number)
        {
            fetches.Add(heap.GetInt64());
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                CollectNodes(child, fetches, nodes);
            }
        }
    }
    private static async Task<string> HorizonHoldersAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT current_database() || ' :: ' || coalesce(string_agg(format('%s/%s/%s/%s/%s', datname, state, backend_xmin, now() - xact_start, left(query, 60)), ' ## '), 'none') FROM pg_stat_activity WHERE backend_xmin IS NOT NULL AND pid <> pg_backend_pid()",
            connection);
        return (string)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// Every overload of <c>pg_logical_emit_message</c> (the argument lists differ by PostgreSQL version: 17 added the <c>flush</c>
    /// argument), changed in this scratch database's own catalog.
    /// </summary>
    private static string EmitMessageAclSql(string statement) =>
        "DO $$ DECLARE f pg_catalog.regprocedure; BEGIN FOR f IN SELECT oid::pg_catalog.regprocedure FROM pg_catalog.pg_proc "
        + "WHERE proname = 'pg_logical_emit_message' AND pronamespace = 'pg_catalog'::pg_catalog.regnamespace LOOP "
        + "EXECUTE format('" + statement + "', f); END LOOP; END $$";

    private static readonly string EmitMessageRevokeSql = EmitMessageAclSql("REVOKE EXECUTE ON FUNCTION %s FROM PUBLIC");

    private static readonly string EmitMessageGrantSql = EmitMessageAclSql("GRANT EXECUTE ON FUNCTION %s TO PUBLIC");

    private const string RolePassword = "warmup-flush-role-pw";

    /// <summary>Runs the warm-up's entry for a drain that deleted rows from <paramref name="table"/> only.</summary>
    private static Task RunAfterDrainAsync(NpgsqlDataSource postgres, IntervalTable table, ILogger log, CancellationToken ct)
    {
        var drained = new DarlingRetention.IntervalPartitionPurge(0, ExpiredPerServer * ServerIds.Length, 0);
        var untouched = new DarlingRetention.IntervalPartitionPurge(0, 0, 0);
        return QueryStoreIntervalFloorWarmUp.RunAfterDrainAsync(
            postgres,
            table.Kind == IntervalFloorTable.Wide ? drained : untouched,
            table.Kind == IntervalFloorTable.Latest ? drained : untouched,
            log,
            ct);
    }

    /// <summary>
    /// A data source logged in as a new role of the shape the managed store gives the service (a login that is not a superuser and
    /// cannot create databases or roles), granted what the warm-up reads: the <c>collect</c> schema and its tables.
    /// </summary>
    private static async Task<NpgsqlDataSource> OrdinaryRoleSourceAsync(
        NpgsqlConnection owner, ScratchPostgres scratch, string role, CancellationToken ct)
    {
        await ExecuteAsync(owner, $"CREATE ROLE {role} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD '{RolePassword}'", ct);
        await ExecuteAsync(owner, $"GRANT USAGE ON SCHEMA collect TO {role}", ct);
        await ExecuteAsync(owner, $"GRANT SELECT ON ALL TABLES IN SCHEMA collect TO {role}", ct);
        var roleConnection = new NpgsqlConnectionStringBuilder(scratch.ConnectionString)
        {
            Username = role,
            Password = RolePassword,
        };
        return NpgsqlDataSource.Create(roleConnection.ConnectionString);
    }

    /// <summary>Drops <paramref name="role"/>'s grants in this database and the role itself, when it was created.</summary>
    private static string DropRoleSql(string role) =>
        $"DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') THEN DROP OWNED BY {role}; DROP ROLE {role}; END IF; END $$";

    /// <summary>The next transaction id the cluster will hand out: <c>xmax</c> of a fresh snapshot. A read, it takes no id.</summary>
    private static async Task<long> NextTransactionIdAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT pg_catalog.pg_snapshot_xmax(pg_catalog.pg_current_snapshot())::pg_catalog.text::pg_catalog.int8", connection);
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task<string> WalInsertLsnAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT pg_catalog.pg_current_wal_insert_lsn()::text", connection);
        return (string)(await command.ExecuteScalarAsync(ct))!;
    }

    /// <summary>Whether the WAL flush position has reached <paramref name="lsn"/>. A read: it writes no WAL.</summary>
    private static async Task<bool> WalFlushedPastAsync(NpgsqlConnection connection, string lsn, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT pg_catalog.pg_current_wal_flush_lsn() >= $1::pg_catalog.pg_lsn", connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = lsn });
        return (bool)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task<long> CountAsync(NpgsqlConnection connection, string table, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($"SELECT COUNT(*) FROM {table}", connection);
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    private static string ReadSource(
        string first, string second, string file,
        [System.Runtime.CompilerServices.CallerFilePath] string thisFile = "")
    {
        var relative = System.IO.Path.Combine(first, second, file);
        for (var dir = new System.IO.DirectoryInfo(System.IO.Path.GetDirectoryName(thisFile)!);
             dir is not null; dir = dir.Parent)
        {
            var candidate = System.IO.Path.Combine(dir.FullName, relative);
            if (System.IO.File.Exists(candidate))
            {
                return System.IO.File.ReadAllText(candidate);
            }
        }

        throw new System.IO.FileNotFoundException(file + " not found above " + thisFile);
    }

    /// <summary>
    /// #7007: at the sweep's summary line (after the last purge, before the warm-up) waits up to 30 seconds, on its own
    /// connection, until no open transaction or snapshot older than the drain is left, then goes on whether or not that
    /// happened. A warm-up that runs while one is open marks nothing (the entries are not yet dead to it), and the
    /// holder ending a moment later leaves the first real read to pay the whole walk. Measured on a throwaway rig: a
    /// transaction with an xid in another database, or a read-only REPEATABLE READ transaction in this one, ended
    /// right after the warm-up, gave 40,221 buffers on the first read in 3 of 3 runs on each table. Two conditions:
    /// the xmin of a fresh snapshot (running xids of every database) has reached the xmax taken at the summary line,
    /// and no other backend of this database has a snapshot xmin older than that xmax.
    ///
    /// <para>#10251, #10258: it closes the drain's xid group (<see cref="CloseTheDrainsXidGroup"/>) and does not flush the WAL. The
    /// warm-up needs each deleted row's XMAX_COMMITTED hint too, which PostgreSQL withholds while the commit-log group of the
    /// deleter's xid holds an unflushed commit LSN, and the run-record the sweep writes next commits asynchronously. The warm-up
    /// flushes the WAL itself before its first read (<see cref="QueryStoreIntervalFloorWarmUp"/>), and that flush is what this test
    /// exercises. The group close is the test's own: those groups are cluster-wide, so an asynchronous commit from another class
    /// on the same cluster, landing in the drain's group between the warm-up's flush and the read, would leave the first read
    /// walking the dead entries. Closing the group moves the run-record's xid, and any later commit, into a later group.</para>
    /// </summary>
    private sealed class HorizonWaitLogger(ILogger inner, string connectionString) : ILogger
    {
        private bool _waited;

        /// <summary>The holders seen when the wait ran out, or null when none was left in time.</summary>
        public string? TimedOutHolders { get; private set; }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => inner.BeginScope(state);

        public bool IsEnabled(LogLevel logLevel) => inner.IsEnabled(logLevel);

        public void Log<TState>(
            LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            inner.Log(logLevel, eventId, state, exception, formatter);
            if (_waited || !formatter(state, exception).Contains("table(s) purged", StringComparison.Ordinal))
            {
                return;
            }

            _waited = true;
            using var watcher = new NpgsqlConnection(connectionString);
            watcher.Open();
            using var xmax = new NpgsqlCommand("SELECT pg_snapshot_xmax(pg_current_snapshot())::text", watcher);
            var drainXmax = ulong.Parse((string)xmax.ExecuteScalar()!, CultureInfo.InvariantCulture)
                .ToString(CultureInfo.InvariantCulture);
            var settleXmax = CloseTheDrainsXidGroup(watcher, drainXmax);
            using var check = new NpgsqlCommand(
                $"SELECT pg_snapshot_xmin(pg_current_snapshot()) >= '{settleXmax}'::xid8 AND NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND backend_xmin IS NOT NULL AND age(backend_xmin) > age('{drainXmax}'::xid8::xid))",
                watcher);
            var gone = TestWait.TryWaitUntil(() => (bool)check.ExecuteScalar()!, TimeSpan.FromSeconds(30), TimeSpan.FromMilliseconds(50));
            if (!gone)
            {
                using var holders = new NpgsqlCommand(
                    "SELECT current_database() || ' :: ' || coalesce(string_agg(format('%s/%s/%s/%s/%s', datname, state, backend_xmin, now() - xact_start, left(query, 60)), ' ## '), 'none') FROM pg_stat_activity WHERE backend_xmin IS NOT NULL AND pid <> pg_backend_pid()",
                    watcher);
                TimedOutHolders = (string)holders.ExecuteScalar()! + " (still open 30 s after the drain)";
            }
        }

        /// <summary>
        /// #10251: spends transaction ids until the next one is past the end of the 32-xid commit-log group that holds the
        /// drain's last xid, and returns the xmax a snapshot must reach for every xid in that group to be finished. PostgreSQL
        /// keeps one commit LSN per group of 32 consecutive xids, the highest of any ASYNCHRONOUS commit in the group, and
        /// sets a deleted row's XMAX_COMMITTED hint (which an index scan needs before it marks the entry dead) only when
        /// that LSN is flushed. The sweep writes its SUCCESS run-record, which commits with synchronous_commit off
        /// (DarlingObservability.InsertCollectionLogSql), right after the summary line this logger waits at, so on a quiet
        /// cluster its xid sits in the drain's group. The record's xid has to land in a later group, and nothing in the
        /// drain's group may commit after the warm-up's flush: the groups are cluster-wide, so this keeps another class's
        /// asynchronous commit out of the drain's group too.
        /// </summary>
        private static string CloseTheDrainsXidGroup(NpgsqlConnection watcher, string drainXmax)
        {
            const ulong GroupSize = 32;
            var groupEnd = ((ulong.Parse(drainXmax, CultureInfo.InvariantCulture) - 1) / GroupSize + 1) * GroupSize;
            using var spend = new NpgsqlCommand("SELECT pg_current_xact_id()::text", watcher);
            var last = 0UL;
            for (var attempt = 0; attempt < (int)GroupSize + 2 && last < groupEnd; attempt++)
            {
                last = ulong.Parse((string)spend.ExecuteScalar()!, CultureInfo.InvariantCulture);
            }

            return (last + 1).ToString(CultureInfo.InvariantCulture);
        }
    }

    /// <summary>
    /// Forwards to a capturing logger, and takes an ACCESS EXCLUSIVE lock on the table inside an open transaction the
    /// first time the sweep logs its summary line, which is after every purge and before the warm-up.
    /// </summary>
    private sealed class LockOnSummaryLogger(ILogger inner, NpgsqlConnection locker, string table) : ILogger
    {
        public bool Locked { get; private set; }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => inner.BeginScope(state);

        public bool IsEnabled(LogLevel logLevel) => inner.IsEnabled(logLevel);

        public void Log<TState>(
            LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            inner.Log(logLevel, eventId, state, exception, formatter);
            if (!Locked && formatter(state, exception).Contains("table(s) purged", StringComparison.Ordinal))
            {
                using var begin = new NpgsqlCommand($"BEGIN; LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE", locker);
                begin.ExecuteNonQuery();
                Locked = true;
            }
        }
    }
}
