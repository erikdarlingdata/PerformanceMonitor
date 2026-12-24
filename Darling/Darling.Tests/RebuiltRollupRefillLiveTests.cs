/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10320: the Query Store interval hourly is dropped while raw <c>query_store_stats</c> holds ten days of rows, and the ensure sweep
/// rebuilds it and every rollup on it WITH NO DATA. The housekeeping pass's refill (<see cref="TimescaleSupport.RefillRebuiltRollupsAsync"/>)
/// then has to bring every day raw holds back into the hourly and into each rollup on it, with no operator verb and no hand refresh.
///
/// <para>A real migrated store with its real continuous aggregates. The background workers are stopped, so no refresh policy runs: every
/// bucket the rebuilt rollups hold after the passes came from the refill.</para>
///
/// <para><b>#1776 own-store</b>: deliberately NOT <c>[Collection("live-postgres")]</c>. Goes through
/// <see cref="ScratchPostgres.CreateAsync"/> and never touches the shared database's tables.</para>
/// </summary>
public sealed class RebuiltRollupRefillLiveTests
{
    private const string Raw = "query_store_stats";

    private const string Dropped = TimescaleSupport.QueryStoreStatsIntervalHourlyView;

    /// <summary>The legacy Query Store hourly, which #10227 freezes once the corrected pair takes over.</summary>
    private const string LegacyQueryStoreHourly = TimescaleSupport.QueryStoreStatsHourlyView;

    private const int SetupTimeoutSeconds = 120;

    /// <summary>One raw row an hour, this many hours back.</summary>
    private const int RawHours = 10 * 24;

    /// <summary>Passes the refill may take before the test calls it stuck: ten days of the hourly and of each rollup on it, at the
    /// product's slices per pass, need well under this.</summary>
    private const int MaxPasses = 40;

    /// <summary>The pass budget the tests hand the refill: long enough that every slice here doubles the width, so the width a test
    /// sees comes from its own cuts and never from how loaded the box is.</summary>
    private static readonly TimeSpan Budget = TimeSpan.FromHours(1);

    /// <summary>The budget of a pass whose cut the width is blamed for: the held slice runs well past a quarter of it before the cut.</summary>
    private static readonly TimeSpan CutBudget = TimeSpan.FromMilliseconds(400);

    /// <summary>A store volume with room for anything these tests materialize.</summary>
    private static Task<(long FreeBytes, string? Error)> Plenty(CancellationToken _) => Task.FromResult((200L * 1024 * 1024 * 1024, (string?)null));

    /// <summary>A store volume with no room at all.</summary>
    private static Task<(long FreeBytes, string? Error)> NoRoom(CancellationToken _) => Task.FromResult((0L, (string?)null));

    [Fact]
    public async Task NoRoomOnTheStoreVolume_TheRefillRunsNoSlice_KeepsEveryMarker_AndWarnsOncePerDay()
    {
        await RunAsync(async (connection, _) =>
        {
            await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);

            var logger = new ListLogger();
            var warnings = new RebuiltRollupRefillWarnings();
            for (var pass = 0; pass < 2; pass++)
            {
                var slices = new List<string>();
                var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                    connection, logger, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, NoRoom, Budget, default, warnings,
                    afterSlice: (view, from, to) => slices.Add($"{view} [{from:O}, {to:O})"));
                Assert.True(slices.Count == 0, $"a refill with no room must refresh nothing; it ran {string.Join("; ", slices)}");
                Assert.Equal(0, summary.Completed);
                Assert.True((await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default)).SetEquals(RebuiltChain()),
                    "a refill with no room must leave every marker");
            }

            Assert.Null(await RollupBackfill.ReadCoverageFloorAsync(connection, Dropped, default));
            var noRoom = logger.Warnings.Where(w => w.Contains("short by", StringComparison.Ordinal)).ToList();
            Assert.True(noRoom.Count == 1 && noRoom[0].Contains(Dropped, StringComparison.Ordinal) && noRoom[0].Contains("--backfill-rollups", StringComparison.Ordinal),
                $"two passes with no room must warn once, naming the rollup, the shortfall and the verb; warned: {string.Join(" | ", logger.Warnings)}");
        });
    }

    /// <summary>A store volume whose free space cannot be read: the preflight cannot pass on any pass, so the refill says plainly it is
    /// off on this store until the verb runs with <c>--free-space</c>, once per UTC day, and never tells the operator to make room.</summary>
    [Fact]
    public async Task FreeSpaceUnknown_TheRefillRunsNoSlice_AndSaysItIsOffUntilTheVerbRunsWithFreeSpace()
    {
        await RunAsync(async (connection, _) =>
        {
            await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);

            var logger = new ListLogger();
            var warnings = new RebuiltRollupRefillWarnings();
            for (var pass = 0; pass < 2; pass++)
            {
                var slices = new List<string>();
                await TimescaleSupport.RefillRebuiltRollupsAsync(
                    connection, logger, TimescaleSupport.RebuiltRollupRefillSlicesPerPass,
                    _ => Task.FromResult((0L, (string?)"the store is on another host")), Budget, default, warnings,
                    afterSlice: (view, from, to) => slices.Add($"{view} [{from:O}, {to:O})"));
                Assert.True(slices.Count == 0, $"a refill with unknown free space must refresh nothing; it ran {string.Join("; ", slices)}");
                Assert.True((await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default)).SetEquals(RebuiltChain()),
                    "a refill with unknown free space must leave every marker");
            }

            var unknown = logger.Warnings.Where(w => w.Contains(Dropped, StringComparison.Ordinal)).ToList();
            Assert.True(
                unknown.Count == 1
                && unknown[0].Contains("cannot be read (the store is on another host)", StringComparison.Ordinal)
                && unknown[0].Contains("the automatic refill is off here", StringComparison.Ordinal)
                && unknown[0].Contains("--backfill-rollups with --free-space", StringComparison.Ordinal)
                && !unknown[0].Contains("Make room", StringComparison.Ordinal),
                $"two passes with unknown free space must warn once that the refill is off until the verb runs with --free-space; warned: {string.Join(" | ", logger.Warnings)}");
        });
    }

    /// <summary>The slice runner's 55P03 wait ends at the caller's budget, not at its attempt cap. Raw is held in ACCESS EXCLUSIVE and the
    /// slice's session gives up a lock wait at once, so every attempt answers 55P03, the state the runner waits out. The budget is
    /// scripted, not a clock: 12 s left at the first 55P03 (room for one 5 s wait, so it waits), 4 s at the second (no room, so the
    /// 55P03 propagates). Without the bound the runner never asks and waits out every attempt.</summary>
    [Fact]
    public async Task AConcurrentRefreshWait_EndsAtTheBudget_NotAtTheAttemptCap()
    {
        await RunAsync(async (connection, connectionString) =>
        {
            var now = DateTime.SpecifyKind(await SeedRawAsync(connection), DateTimeKind.Unspecified);

            await using var blocker = new NpgsqlConnection(connectionString);
            await blocker.OpenAsync();
            await using var hold = await blocker.BeginTransactionAsync();
            await using (var lockRaw = new NpgsqlCommand($"LOCK TABLE collect.{Raw} IN ACCESS EXCLUSIVE MODE", blocker, hold))
            {
                await lockRaw.ExecuteNonQueryAsync();
            }

            await ExecuteAsync(connection, "SET lock_timeout = '100ms'");
            var left = new Queue<TimeSpan>([TimeSpan.FromSeconds(12), TimeSpan.FromSeconds(4)]);
            var reads = 0;
            var failure = await Assert.ThrowsAsync<PostgresException>(() => RollupBackfill.RunSliceAsync(
                connection, Dropped, now.AddHours(-2), now.AddHours(-1),
                new RefreshDisclosure(message => Assert.Fail($"the refresh degraded unexpectedly: {message}")), default,
                concurrentRefreshAttempts: 4, force: true,
                budgetLeft: () =>
                {
                    reads++;
                    return left.Count > 0 ? left.Dequeue() : TimeSpan.Zero;
                }));
            await ExecuteAsync(connection, "RESET lock_timeout");
            await hold.RollbackAsync();

            Assert.Equal(RollupBackfill.ConcurrentRefreshSqlState, failure.SqlState);
            Assert.True(reads == 2,
                $"the wait must be asked of the budget at each 55P03 and end once less than one wait is left (two asks); it asked {reads} time(s)");
        });
    }

    [Fact]
    public async Task ACutMidSlice_WithTheFloorUnmoved_HalvesTheWidth_AndThePassesStillFillEveryBucket()
    {
        await RunAsync(async (connection, connectionString) =>
        {
            var now = await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);
            Assert.Equal(TimescaleSupport.RebuiltRollupRefillInitialWidthBuckets, (await TimescaleSupport.ReadRebuiltRollupWidthsAsync(connection, default))[Dropped]);

            /* Three passes, each cut while its first slice's CALL waits on raw: 6 buckets to 3, to 1, then 1 with the stall warning. */
            var logger = new ListLogger();
            var warnings = new RebuiltRollupRefillWarnings();
            foreach (var expected in new[] { 3, 1, 1 })
            {
                await CutTheFirstSliceAsync(connection, connectionString, logger, warnings);
                Assert.Null(await RollupBackfill.ReadCoverageFloorAsync(connection, Dropped, default));
                Assert.Equal(expected, (await TimescaleSupport.ReadRebuiltRollupWidthsAsync(connection, default))[Dropped]);
            }

            var stalled = logger.Warnings.Where(w => w.Contains("made no progress", StringComparison.Ordinal)).ToList();
            Assert.True(stalled.Count == 1 && stalled[0].Contains(Dropped, StringComparison.Ordinal),
                $"a cut at one bucket with the floor unmoved must warn once per day; warned: {string.Join(" | ", logger.Warnings)}");

            /* Two slices that finish well inside the budget: the width doubles after each, and the floor moves. */
            var two = await TimescaleSupport.RefillRebuiltRollupsAsync(connection, null, maxSlices: 2, Plenty, Budget, default);
            Assert.Equal(2, two.SlicesRun);
            Assert.Equal(4, (await TimescaleSupport.ReadRebuiltRollupWidthsAsync(connection, default))[Dropped]);
            var moved = await RollupBackfill.ReadCoverageFloorAsync(connection, Dropped, default);
            Assert.True(moved is DateTime floor && floor <= now.AddHours(-2), $"two slices of one and two buckets must move the floor at least two hours below {now:O}; it reads {moved:O}");

            await RunPassesAsync(connection, TimescaleSupport.RebuiltRollupRefillSlicesPerPass);
            await AssertEveryRawHourHeldAsync(connection);
            await AssertEveryRawDayHeldAsync(connection, now);
            Assert.Empty(await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));
        });
    }

    /// <summary>A daily reached with the pass's budget all but spent: its one-bucket slice is cut at once. The width is not at fault, so
    /// the cut neither warns that the refill made no progress nor leaves the marker anywhere but at the daily's one bucket.</summary>
    [Fact]
    public async Task ADailyCutAsItStarts_NeitherWarnsOfAStall_NorMovesItsWidth()
    {
        await RunAsync(async (connection, _) =>
        {
            await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);

            var logger = new ListLogger();
            var warnings = new RebuiltRollupRefillWarnings();
            using var cut = new CancellationTokenSource();
            string? cutAt = null;
            for (var pass = 0; pass < MaxPasses && cutAt is null; pass++)
            {
                try
                {
                    await TimescaleSupport.RefillRebuiltRollupsAsync(
                        connection, logger, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, cut.Token, warnings,
                        beforeSlice: (view, _, _) =>
                        {
                            if (cutAt is null && RollupBackfill.Targets.Single(t => t.View == view).BucketWidth >= TimeSpan.FromDays(1))
                            {
                                cutAt = view;
                                cut.Cancel();
                            }
                        });
                }
                catch (OperationCanceledException) when (cutAt is not null)
                {
                }
            }

            Assert.NotNull(cutAt);
            Assert.True(logger.Warnings.All(w => !w.Contains("made no progress", StringComparison.Ordinal)),
                $"a daily cut as its slice starts must not warn of a stall; warned: {string.Join(" | ", logger.Warnings)}");
            Assert.Equal(1, (await TimescaleSupport.ReadRebuiltRollupWidthsAsync(connection, default))[cutAt]);
        });
    }

    /// <summary>The retried CALL after a 55P03 is cut while it waits, the pass's clock reading 8 s of a 12 s budget. The 55P03 attempt and
    /// the 5 s wait after it (7 s at least) are the policy's, not the slice's, so the slice ran under a quarter of the budget, the width
    /// stays at 6 and nothing warns. The clock is the test's, so how fast the host runs moves nothing.</summary>
    [Fact]
    public async Task ACutInTheRetryAfterAConcurrentRefresh_WithUnderFiveSecondsLeft_KeepsTheWidth()
    {
        await RunAsync(async (connection, connectionString) =>
        {
            await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);

            var logger = new ListLogger();
            await CutAroundAConcurrentRefreshAsync(
                connection, connectionString, logger, TimeSpan.FromSeconds(12), "2s", cutInTheRetry: true, cutAt: TimeSpan.FromSeconds(8));
            Assert.Null(await RollupBackfill.ReadCoverageFloorAsync(connection, Dropped, default));
            Assert.Equal(TimescaleSupport.RebuiltRollupRefillInitialWidthBuckets, (await TimescaleSupport.ReadRebuiltRollupWidthsAsync(connection, default))[Dropped]);
            Assert.True(logger.Warnings.Count == 0, $"a cut in the retry after a 55P03 must not warn; warned: {string.Join(" | ", logger.Warnings)}");
        });
    }

    /// <summary>A shutdown lands in the 5 s wait after a 55P03, the pass's clock reading 3.5 s, past a quarter of the 12 s budget since the
    /// slice began. The 55P03 attempt alone is 2 s of it, the policy's time, so the width stays at 6. The clock is the test's, and at either
    /// reading more than a quarter of the budget and one wait is left, so the runner waits whichever it reads.</summary>
    [Fact]
    public async Task AShutdownDuringTheWaitAfterAConcurrentRefresh_KeepsTheWidth()
    {
        await RunAsync(async (connection, connectionString) =>
        {
            await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);

            var logger = new ListLogger();
            await CutAroundAConcurrentRefreshAsync(
                connection, connectionString, logger, TimeSpan.FromSeconds(12), "2s", cutInTheRetry: false, cutAt: TimeSpan.FromMilliseconds(3500));
            Assert.Null(await RollupBackfill.ReadCoverageFloorAsync(connection, Dropped, default));
            Assert.Equal(TimescaleSupport.RebuiltRollupRefillInitialWidthBuckets, (await TimescaleSupport.ReadRebuiltRollupWidthsAsync(connection, default))[Dropped]);
            Assert.True(logger.Warnings.Count == 0, $"a shutdown during the wait after a 55P03 must not warn; warned: {string.Join(" | ", logger.Warnings)}");
        });
    }

    /// <summary>The first slice runs at once (the test's clock reads zero, so the width doubles from 6 to 12). The second meets a 55P03 with
    /// a quarter of the budget and 4 s more left: the wait after it would leave the retry under a quarter of the budget to run, so it is
    /// not started. The rollup defers on the 55P03 and keeps the width the pass learned, nothing is cut, and the clock is read twice for
    /// the first slice and twice for the second (as it starts and at its one 55P03). The raw lock is held to the end. Five lock
    /// deferrals stand before the pass: its slice starts the count again, so its own deferral counts one and does not warn.</summary>
    [Fact]
    public async Task A55P03WithUnderAQuarterOfTheBudgetAndOneWaitLeft_DefersTheRollup_WithoutWaiting_AtTheWidthItLearned()
    {
        await RunAsync(async (connection, connectionString) =>
        {
            await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);

            var budget = TimeSpan.FromSeconds(40);
            var stillAt = budget - (budget / 4) - TimeSpan.FromSeconds(4);
            var reads = 0;
            var slices = 0;
            await using var blocker = new NpgsqlConnection(connectionString);
            await blocker.OpenAsync();
            NpgsqlTransaction? hold = null;
            var logger = new ListLogger();
            /* Five lock deferrals in a row before this pass, counted the way the refill counts them: the pass's slice ends the run, so
               its own deferral after that slice counts one, and neither it nor the next deferral warns. */
            var warnings = new RebuiltRollupRefillWarnings(() => new DateTime(2026, 12, 3, 12, 0, 0, DateTimeKind.Utc));
            for (var n = 1; n < TimescaleSupport.RebuiltRollupRefillLockDeferralsBeforeWarning; n++)
            {
                warnings.DeferredOnALock(Dropped);
            }

            await ExecuteAsync(connection, "SET lock_timeout = '2s'");
            try
            {
                var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                    connection, logger, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, budget, default, warnings,
                    clock: () =>
                    {
                        Interlocked.Increment(ref reads);
                        return Volatile.Read(ref slices) < 2 ? TimeSpan.Zero : stillAt;
                    },
                    beforeSlice: (_, _, _) =>
                    {
                        if (Interlocked.Increment(ref slices) == 2)
                        {
                            hold = blocker.BeginTransaction();
                            using var lockRaw = new NpgsqlCommand($"LOCK TABLE collect.{Raw} IN ACCESS EXCLUSIVE MODE", blocker, hold);
                            lockRaw.ExecuteNonQuery();
                        }
                    });

                Assert.Equal(1, summary.SlicesRun);
                Assert.True(summary.Deferred >= 1, $"the 55P03 must defer the rollup; the pass deferred {summary.Deferred}");
                var next = warnings.DeferredOnALock(Dropped);
                Assert.True(next == 2,
                    $"a pass that runs a slice and then defers on a 55P03 must start the count again and count that deferral as one, so the next is two; the next is {next}; warned: {string.Join(" | ", logger.Warnings)}");
                Assert.True(reads == 4,
                    $"the 55P03 wait must stop while a quarter of the budget and one wait are left: two reads for the first slice, one as the second starts and one at its 55P03; the clock was read {reads} time(s)");
            }
            finally
            {
                if (hold is not null)
                {
                    await hold.RollbackAsync();
                }

                await ExecuteAsync(connection, "RESET lock_timeout");
            }

            Assert.True(await RollupBackfill.ReadCoverageFloorAsync(connection, Dropped, default) is not null, "the first slice must have committed");
            Assert.Equal(TimescaleSupport.RebuiltRollupRefillInitialWidthBuckets * 2, (await TimescaleSupport.ReadRebuiltRollupWidthsAsync(connection, default))[Dropped]);
            Assert.True(logger.Warnings.Count == 0, $"a deferral on a 55P03 must not warn; warned: {string.Join(" | ", logger.Warnings)}");
        });
    }

    /// <summary>A lock held on raw past each pass's lock wait defers the hourly on a 55P03 pass after pass. The pass that makes it six in a
    /// row warns, once that UTC day, and the passes before and after it do not. The day is the test's: no host clock is read.</summary>
    [Fact]
    public async Task ARollupDeferredOnALockSixPassesInARow_WarnsOnce_OnTheSixth()
    {
        await RunAsync(async (connection, connectionString) =>
        {
            await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);

            var warnings = new RebuiltRollupRefillWarnings(() => new DateTime(2026, 12, 3, 12, 0, 0, DateTimeKind.Utc));
            await using var blocker = new NpgsqlConnection(connectionString);
            await blocker.OpenAsync();
            await using var hold = await blocker.BeginTransactionAsync();
            await using (var lockRaw = new NpgsqlCommand($"LOCK TABLE collect.{Raw} IN ACCESS EXCLUSIVE MODE", blocker, hold))
            {
                await lockRaw.ExecuteNonQueryAsync();
            }

            await ExecuteAsync(connection, "SET lock_timeout = '200ms'");
            try
            {
                for (var pass = 1; pass <= TimescaleSupport.RebuiltRollupRefillLockDeferralsBeforeWarning + 1; pass++)
                {
                    var logger = new ListLogger();
                    var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                        connection, logger, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default, warnings);
                    Assert.Equal(0, summary.SlicesRun);
                    var said = logger.Warnings.Where(w => w.Contains("passes since a pass last ran one of its slices", StringComparison.Ordinal)).ToList();
                    var expected = pass == TimescaleSupport.RebuiltRollupRefillLockDeferralsBeforeWarning ? 1 : 0;
                    /* The probe's read of raw gives up at the session's lock_timeout, not at the pass's budget: the text says so for both. */
                    Assert.True(said.Count == expected && said.All(w => w.Contains(Dropped, StringComparison.Ordinal) && w.Contains("before its wait for that lock ended", StringComparison.Ordinal)),
                        $"pass {pass} of lock deferrals in a row must warn {expected} time(s), saying the wait for the lock ended; warned: {string.Join(" | ", logger.Warnings)}");
                }
            }
            finally
            {
                await ExecuteAsync(connection, "RESET lock_timeout");
            }

            Assert.Contains(Dropped, await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));
        });
    }

    /// <summary>The probe each pass runs reads no more rows over the hourly the refill filled than over the empty one the sweep rebuilt,
    /// plus its fixed sample window (one row a bucket here): its plan, run, is counted row by row, not timed. Its calibration divides by
    /// the distinct buckets of that window.</summary>
    [Fact]
    public async Task TheRefillProbe_ReadsAtMostItsSampleWindow_HoweverFullTheRollup()
    {
        await RunAsync(async (connection, _) =>
        {
            await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);
            var target = RollupBackfill.Targets.Single(t => t.View == Dropped);
            var empty = await ProbeRowsReadAsync(connection, target);

            await RunPassesAsync(connection, TimescaleSupport.RebuiltRollupRefillSlicesPerPass);
            var buckets = (await DistinctAsync(connection, $"SELECT DISTINCT bucket FROM collect.{Dropped}")).Count;
            Assert.True(buckets >= RawHours - 1, $"the refill must fill the hourly before the probe is read again; it holds {buckets} bucket(s)");
            var window = (long)(TimescaleSupport.RebuiltRollupRefillSampleWindow / target.BucketWidth);
            Assert.True(buckets > window + 20, $"the hourly must hold more than the sample window for the bound to mean anything; it holds {buckets}");
            var filled = await ProbeRowsReadAsync(connection, target);
            Assert.True(filled <= empty + window + 20,
                $"the refill's probe must read at most its sample window more as the rollup fills: {empty} over the empty hourly, {filled} over {buckets} buckets, window {window}");

            var inWindow = (await DistinctAsync(connection,
                $"SELECT DISTINCT bucket FROM collect.{Dropped} WHERE bucket > (SELECT max(bucket) FROM collect.{Dropped}) - INTERVAL '{(int)TimescaleSupport.RebuiltRollupRefillSampleWindow.TotalDays} days'")).Count;
            var probe = await TimescaleSupport.RebuiltRollupRefillProbeAsync(connection, target, default);
            Assert.True(probe.MaterializedBuckets == inWindow, $"the calibration must divide by the window's distinct buckets; it counts {probe.MaterializedBuckets} of {inWindow}");
        });
    }

    /// <summary>The hourly in one-day chunks (the product's), refilled, then raw's chunks three days below its newest row and the hourly's
    /// chunks a day or more below the sample window compressed with the product's settings. The probe answers what the same reads
    /// answer with no planner setting at all. Only its sample runs without sequential scans: the rest runs at the session's own
    /// setting. And the sample, planned with its start bound, holds only the hourly's chunks that reach above that start: the one
    /// plain chunk just below the window is excluded when it is planned, counted from the plan, never timed. After the probe the
    /// session's own setting is back.</summary>
    [Fact]
    public async Task TheRefillProbe_OverCompressedChunks_AnswersAsWithNoSetting_AndOnlyItsSamplePlansWithoutSeqScans()
    {
        await RunAsync(async (connection, _) =>
        {
            /* The hourly's chunks a day or more below the sample window compressed: no compressed chunk reaches the window. */
            var store = await CompressedProbeStoreAsync(connection, (_, start) => start.AddDays(-1));
            var all = await ChunkNamesAsync(connection, store.Mat);
            var below = await ChunkNamesAsync(connection, store.Mat, store.Start);
            Assert.True(below.Count > store.RollupCompressed, $"a plain hourly chunk must lie wholly below the window; {below.Count} below it, {store.RollupCompressed} compressed");
            var inWindow = all.Except(below).ToHashSet(StringComparer.Ordinal);

            var seen = await ObserveTheProbeAsync(connection, store);
            Assert.True(seen.Settings.Count == 2 && seen.Settings[0] == ("rest", store.Session) && seen.Settings[1] == ("sample", "off"),
                $"only the probe's sample may plan without sequential scans, the rest at the session's {store.Session}; it ran {string.Join(", ", seen.Settings.Select(s => $"{s.Statement} at {s.Setting}"))}");
            await AssertTheProbeAnswersAsWithNoSettingAsync(connection, store, seen);

            var sampleRelations = new HashSet<string>(StringComparer.Ordinal);
            RelationsNamed(seen.SamplePlan.RootElement[0].GetProperty("Plan"), sampleRelations);
            var sampled = sampleRelations.Where(all.Contains).ToHashSet(StringComparer.Ordinal);
            Assert.True(sampled.SetEquals(inWindow),
                $"the sample, planned with its start bound, must hold only the hourly's chunks above {store.Start:o}: it holds {sampled.Count} ({string.Join(", ", sampled.Order())}) of {all.Count}, the window's are {inWindow.Count} ({string.Join(", ", inWindow.Order())})");
        });
    }

    /// <summary>The hourly in one-day chunks, refilled, then compressed the way its compression policy compresses it: every chunk older
    /// than its newest bucket minus the hourly's <c>compress_after</c>, so most of the sample window's days are compressed. The sample
    /// then runs at the session's own setting, and its plan, counted from <c>EXPLAIN (FORMAT JSON)</c> of the product's own statement
    /// and never timed, reads no compressed chunk's table by an index scan (the read <c>enable_seqscan = off</c> pushes it to). The
    /// probe answers what the same reads answer with no setting at all, and leaves the session's setting as it was.</summary>
    [Fact]
    public async Task TheRefillProbe_OverTheHourlyCompressedAsItsPolicyDoes_SamplesAtTheSessionsSetting_AndAnswersAsWithNoSetting()
    {
        await RunAsync(async (connection, _) =>
        {
            var store = await CompressedProbeStoreAsync(connection, (newest, _) => newest - TimescaleSupport.HourlyAggregateCompressAfterSpan);
            var below = await ChunkNamesAsync(connection, store.Mat, store.Start);
            Assert.True(store.RollupCompressed > below.Count,
                $"the policy's shape must leave compressed chunks inside the sample window; {store.RollupCompressed} compressed, {below.Count} wholly below the window");

            var seen = await ObserveTheProbeAsync(connection, store);
            /* The hourly's own relations: the hypertable and its chunks. Any other relation the sample reads is a compressed chunk's table. */
            var own = await ChunkNamesAsync(connection, store.Mat);
            own.Add(store.Mat.Split('.')[1]);
            var indexReads = new List<string>();
            IndexScansOutside(seen.SamplePlan.RootElement[0].GetProperty("Plan"), own, indexReads);
            Assert.True(indexReads.Count == 0,
                $"the sample must read no compressed chunk's table by an index scan; its plan holds {indexReads.Count}: {string.Join(", ", indexReads)}");
            Assert.True(seen.Settings.Count == 2 && seen.Settings[0] == ("rest", store.Session) && seen.Settings[1] == ("sample", store.Session),
                $"a sample whose window holds a compressed chunk must run at the session's {store.Session}; it ran {string.Join(", ", seen.Settings.Select(s => $"{s.Statement} at {s.Setting}"))}");
            await AssertTheProbeAnswersAsWithNoSettingAsync(connection, store, seen);
        });
    }

    /// <summary>A store for the probe's planner tests: the hourly in one-day chunks (the product's width), refilled, raw's chunks three
    /// days below its newest row compressed, and the hourly's chunks older than <paramref name="rollupOlderThan"/> (given the newest
    /// bucket and the window's start) compressed with the product's settings, then vacuumed and analyzed.</summary>
    private static async Task<CompressedProbeStore> CompressedProbeStoreAsync(NpgsqlConnection connection, Func<DateTime, DateTime, DateTime> rollupOlderThan)
    {
        /* Read before any refill pass runs a probe on this session, so a setting a probe leaves behind cannot pass as the session's. */
        var session = (string)(await ScalarAsync(connection, "SELECT current_setting('enable_seqscan')"))!;
        await SeedRawAsync(connection);
        await DropAndSweepAsync(connection);
        var target = RollupBackfill.Targets.Single(t => t.View == Dropped);
        var mat = (string)(await ScalarAsync(connection,
            $"SELECT format('%I.%I', materialization_hypertable_schema, materialization_hypertable_name) FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect' AND view_name = '{Dropped}'"))!;
        await ExecuteAsync(connection, $"SELECT set_chunk_time_interval('{mat}', INTERVAL '1 day')");
        await RunPassesAsync(connection, TimescaleSupport.RebuiltRollupRefillSlicesPerPass);

        var newest = (DateTime)(await ScalarAsync(connection, $"SELECT max(bucket) FROM collect.{Dropped}"))!;
        var start = newest - TimescaleSupport.RebuiltRollupRefillSampleWindow;
        string Literal(DateTime t) => "'" + t.ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture) + "'::timestamp";
        await ExecuteAsync(connection, TimescaleSupport.EnableCompressionSql($"collect.{Raw}"));
        var rawCompressed = Convert.ToInt64(await ScalarAsync(connection,
            $"SELECT count(compress_chunk(c, true)) FROM show_chunks('collect.{Raw}', older_than => {Literal(newest.AddDays(-3))}) AS c"), System.Globalization.CultureInfo.InvariantCulture);
        await ExecuteAsync(connection, TimescaleSupport.EnableAggregateCompressionSql(Dropped));
        var rollupCompressed = Convert.ToInt64(await ScalarAsync(connection,
            $"SELECT count(compress_chunk(c, true)) FROM show_chunks('{mat}', older_than => {Literal(rollupOlderThan(newest, start))}) AS c"), System.Globalization.CultureInfo.InvariantCulture);
        /* Vacuumed as well as analyzed, so no autovacuum adds a fork to a chunk (and bytes to the sizes) between the reads below. */
        await ExecuteAsync(connection, "VACUUM ANALYZE");
        Assert.True(rawCompressed > 0 && rollupCompressed > 0, $"raw and the hourly must both hold compressed chunks; raw {rawCompressed}, hourly {rollupCompressed}");
        return new CompressedProbeStore(target, mat, newest, start, rollupCompressed, session);
    }

    private sealed record CompressedProbeStore(RollupBackfillTarget Target, string Mat, DateTime Newest, DateTime Start, long RollupCompressed, string Session);

    private sealed record ProbeSeen(RollupBackfillProbe Probe, List<(string Statement, string Setting)> Settings, List<object?> RestRow, List<object?> SampleRow, JsonDocument SamplePlan);

    /// <summary>Runs the product's probe and, in its hook, reads for each of its two read statements the <c>enable_seqscan</c> it runs
    /// at and the values it answers (restated in the probe's transaction), and the sample's plan from <c>EXPLAIN (FORMAT JSON)</c>.</summary>
    private static async Task<ProbeSeen> ObserveTheProbeAsync(NpgsqlConnection connection, CompressedProbeStore store)
    {
        var settings = new List<(string Statement, string Setting)>();
        var restRow = new List<object?>();
        var sampleRow = new List<object?>();
        JsonDocument? samplePlan = null;
        var probe = await TimescaleSupport.RebuiltRollupRefillProbeAsync(connection, store.Target, default, async (statement, token) =>
        {
            var isSample = statement.CommandText == TimescaleSupport.RebuiltRollupRefillSampleSql(store.Mat);
            settings.Add((isSample ? "sample" : "rest", (string)(await ScalarAsync(statement.Connection!, "SELECT current_setting('enable_seqscan')", statement.Transaction))!));
            using (var values = Restated(statement, ""))
            {
                await using var reader = await values.ExecuteReaderAsync(token);
                Assert.True(await reader.ReadAsync(token));
                for (var i = 0; i < reader.FieldCount; i++)
                {
                    (isSample ? sampleRow : restRow).Add(reader.IsDBNull(i) ? null : reader.GetValue(i));
                }
            }

            if (isSample)
            {
                using var explain = Restated(statement, "EXPLAIN (FORMAT JSON, COSTS OFF) ");
                samplePlan = JsonDocument.Parse((string)(await explain.ExecuteScalarAsync(token))!);
            }
        });

        var after = (string)(await ScalarAsync(connection, "SELECT current_setting('enable_seqscan')"))!;
        Assert.True(after == store.Session, $"the probe must leave the session's enable_seqscan as it found it, {store.Session}; it reads {after} after the probe");
        Assert.True(samplePlan is not null, "the probe's hook must see its sample statement");
        return new ProbeSeen(probe, settings, restRow, sampleRow, samplePlan!);
    }

    /// <summary>The probe's values equal the same reads, one statement each, with no setting at all, and its calibration is
    /// <see cref="TimescaleSupport.RebuiltRollupRefillCalibrate"/> of them.</summary>
    private static async Task AssertTheProbeAnswersAsWithNoSettingAsync(NpgsqlConnection connection, CompressedProbeStore store, ProbeSeen seen)
    {
        var plainSourceOldest = (DateTime)(await ScalarAsync(connection, $"SELECT min(collection_time) FROM collect.{Raw}"))!;
        var plainCoverageOldest = (DateTime)(await ScalarAsync(connection, $"SELECT min(bucket) FROM collect.{Dropped}"))!;
        var cutoff = $"(SELECT max(bucket) FROM collect.{Dropped}) - INTERVAL '{(int)TimescaleSupport.RebuiltRollupRefillSampleWindow.TotalDays} days'";
        var plainSampleBuckets = (long)(await ScalarAsync(connection, $"SELECT count(DISTINCT bucket) FROM collect.{Dropped} WHERE bucket > {cutoff}"))!;
        var plainSampleRows = (long)(await ScalarAsync(connection, $"SELECT count(*) FROM collect.{Dropped} WHERE bucket > {cutoff}"))!;
        var plainRows = Convert.ToInt64(await ScalarAsync(connection, $"SELECT approximate_row_count('{store.Mat}')"), System.Globalization.CultureInfo.InvariantCulture);
        var plainBytes = Convert.ToInt64(await ScalarAsync(connection, $"SELECT hypertable_size('{store.Mat}')"), System.Globalization.CultureInfo.InvariantCulture);

        Assert.Equal(new object?[] { plainSourceOldest, plainCoverageOldest, store.Newest, plainRows, plainBytes },
            seen.RestRow.Select(v => v is DateTime ? v : (object?)Convert.ToInt64(v, System.Globalization.CultureInfo.InvariantCulture)).ToArray());
        Assert.Equal(new object?[] { plainSampleBuckets, plainSampleRows }, seen.SampleRow.ToArray());
        var expected = TimescaleSupport.RebuiltRollupRefillCalibrate(
            plainSourceOldest, plainCoverageOldest, plainSampleBuckets, plainSampleRows, plainRows, plainBytes, store.Newest, store.Target.BucketWidth);
        Assert.Equal(expected, seen.Probe);
    }

    /// <summary>Every index-driven scan node of a plan (an index scan, an index only scan, or a bitmap heap scan) whose relation is not
    /// one of <paramref name="own"/>, by that relation. Over a hypertable's own relations (it and its chunks) every other relation is a
    /// compressed chunk's table, whatever this TimescaleDB names it. How the planner reads the plain chunks is its own choice and is
    /// not counted.</summary>
    private static void IndexScansOutside(JsonElement node, HashSet<string> own, List<string> found)
    {
        var type = node.GetProperty("Node Type").GetString();
        if (type is "Index Scan" or "Index Only Scan" or "Bitmap Heap Scan"
            && node.TryGetProperty("Relation Name", out var name) && !own.Contains(name.GetString()!))
        {
            found.Add(name.GetString()!);
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                IndexScansOutside(child, own, found);
            }
        }
    }

    /// <summary>A lock on raw taken as each slice starts, after the probe read raw, defers the hourly on the slice runner's own 55P03 (the
    /// pass's clock leaves no room for a wait), and those deferrals count toward the warning. A cancelled pass between them leaves the
    /// count as it is, so the sixth deferral warns. A pass that runs a slice ends the run: the next day the deferrals count from one again
    /// and warn on the sixth, not the first. The days and the pass's clock are the test's.</summary>
    [Fact]
    public async Task SliceRunnerLockDeferrals_CountAcrossACancel_AndAPassThatRunsASliceStartsTheCountAgain()
    {
        await RunAsync(async (connection, connectionString) =>
        {
            await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);

            var day = new DateTime(2026, 12, 3, 12, 0, 0, DateTimeKind.Utc);
            var warnings = new RebuiltRollupRefillWarnings(() => day);
            var budget = TimeSpan.FromSeconds(40);
            var stillAt = budget - (budget / 4) - TimeSpan.FromSeconds(4);
            await using var blocker = new NpgsqlConnection(connectionString);
            await blocker.OpenAsync();

            async Task DeferredPassAsync(string what, int expected)
            {
                var logger = new ListLogger();
                var started = 0;
                NpgsqlTransaction? hold = null;
                try
                {
                    var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                        connection, logger, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, budget, default, warnings,
                        beforeSlice: (_, _, _) =>
                        {
                            started++;
                            hold = blocker.BeginTransaction();
                            using var lockRaw = new NpgsqlCommand($"LOCK TABLE collect.{Raw} IN ACCESS EXCLUSIVE MODE", blocker, hold);
                            lockRaw.ExecuteNonQuery();
                        },
                        clock: () => stillAt);
                    Assert.True(started == 1 && summary.SlicesRun == 0 && summary.Deferred >= 1,
                        $"{what}: the probe must pass and the slice runner's 55P03 defer the hourly; {started} slice(s) started, {summary.SlicesRun} ran, {summary.Deferred} deferred");
                }
                finally
                {
                    if (hold is not null)
                    {
                        await hold.RollbackAsync();
                    }
                }

                var said = logger.Warnings.Where(w => w.Contains("passes since a pass last ran one of its slices", StringComparison.Ordinal)).ToList();
                Assert.True(said.Count == expected && said.All(w => w.Contains(Dropped, StringComparison.Ordinal) && w.Contains("could not take a lock it needs", StringComparison.Ordinal)),
                    $"{what} must warn {expected} time(s) that the hourly could not take a lock it needs; warned: {string.Join(" | ", logger.Warnings)}");
            }

            await ExecuteAsync(connection, "SET lock_timeout = '200ms'");
            try
            {
                for (var n = 1; n <= 3; n++)
                {
                    await DeferredPassAsync($"deferral {n}", 0);
                }

                using (var cut = new CancellationTokenSource())
                {
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(() => TimescaleSupport.RefillRebuiltRollupsAsync(
                        connection, null, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, budget, cut.Token, warnings,
                        beforeSlice: (_, _, _) => cut.Cancel(), clock: () => stillAt));
                }

                for (var n = 4; n <= TimescaleSupport.RebuiltRollupRefillLockDeferralsBeforeWarning; n++)
                {
                    await DeferredPassAsync($"deferral {n}, after a cancelled pass", n == TimescaleSupport.RebuiltRollupRefillLockDeferralsBeforeWarning ? 1 : 0);
                }

                var ran = await TimescaleSupport.RefillRebuiltRollupsAsync(
                    connection, null, 1, Plenty, budget, default, warnings, clock: () => TimeSpan.Zero);
                Assert.Equal(1, ran.SlicesRun);
                day = day.AddDays(1);
                for (var n = 1; n <= TimescaleSupport.RebuiltRollupRefillLockDeferralsBeforeWarning; n++)
                {
                    await DeferredPassAsync($"deferral {n} after a pass that ran a slice", n == TimescaleSupport.RebuiltRollupRefillLockDeferralsBeforeWarning ? 1 : 0);
                }
            }
            finally
            {
                await ExecuteAsync(connection, "RESET lock_timeout");
            }

            Assert.Contains(Dropped, await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));
        });
    }

    /// <summary>Five lock deferrals of the hourly, then its marker is deleted by a pass that runs none of its slices (a hand refresh
    /// filled it, as the operator verb would), then the view is dropped and rebuilt in the same process. The new marker's deferrals
    /// count from zero: none of the next five warns. The day is the test's.</summary>
    [Fact]
    public async Task ADeletedMarker_EndsTheRunOfLockDeferrals_SoARebuildOfTheViewCountsFromZero()
    {
        await RunAsync(async (connection, connectionString) =>
        {
            await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);

            var warnings = new RebuiltRollupRefillWarnings(() => new DateTime(2026, 12, 3, 12, 0, 0, DateTimeKind.Utc));
            await using var blocker = new NpgsqlConnection(connectionString);
            await blocker.OpenAsync();

            async Task DeferredPassesAsync(string what)
            {
                await using var hold = await blocker.BeginTransactionAsync();
                await using (var lockRaw = new NpgsqlCommand($"LOCK TABLE collect.{Raw} IN ACCESS EXCLUSIVE MODE", blocker, hold))
                {
                    await lockRaw.ExecuteNonQueryAsync();
                }

                await ExecuteAsync(connection, "SET lock_timeout = '200ms'");
                try
                {
                    for (var n = 1; n < TimescaleSupport.RebuiltRollupRefillLockDeferralsBeforeWarning; n++)
                    {
                        var logger = new ListLogger();
                        var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                            connection, logger, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default, warnings);
                        Assert.Equal(0, summary.SlicesRun);
                        var said = logger.Warnings.Where(w => w.Contains("passes since a pass last ran one of its slices", StringComparison.Ordinal)).ToList();
                        Assert.True(said.Count == 0, $"{what}, deferral {n} must not warn; warned: {string.Join(" | ", logger.Warnings)}");
                        Assert.True(logger.Informations.Any(i => i.Contains($"{Dropped} could not take a lock it needs this pass", StringComparison.Ordinal)),
                            $"{what}, deferral {n} must say the hourly could not take its lock; said: {string.Join(" | ", logger.Informations)}");
                    }
                }
                finally
                {
                    await ExecuteAsync(connection, "RESET lock_timeout");
                    await hold.RollbackAsync();
                }
            }

            await DeferredPassesAsync("before the marker is deleted");

            await ExecuteAsync(connection, $"CALL refresh_continuous_aggregate('collect.{Dropped}', NULL, NULL)");
            var sliced = new List<string>();
            await TimescaleSupport.RefillRebuiltRollupsAsync(
                connection, null, 1, Plenty, Budget, default, warnings, afterSlice: (view, _, _) => sliced.Add(view));
            Assert.True(!sliced.Contains(Dropped), $"the hand-refreshed hourly must complete with no slice; slices ran for {string.Join(", ", sliced)}");
            Assert.DoesNotContain(Dropped, await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));

            await DropAndSweepAsync(connection);
            Assert.Contains(Dropped, await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));
            await DeferredPassesAsync("after the marker was deleted and the view rebuilt");
        });
    }

    /// <summary>The rebuilt hourly made real-time (<c>materialized_only = false</c>, the default of a TimescaleDB older than 2.13): the
    /// view shows its whole source while nothing is materialized. One pass, before any refresh, at one slice: the probe reads the
    /// materialization, not the view, so the hourly is planned from its source's oldest row, runs its slice, and keeps its marker.</summary>
    [Fact]
    public async Task ARealTimeRebuiltRollup_IsProbedByItsMaterialization_SoItsFirstPassKeepsTheMarker()
    {
        await RunAsync(async (connection, _) =>
        {
            await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);
            await ExecuteAsync(connection, $"ALTER MATERIALIZED VIEW collect.{Dropped} SET (timescaledb.materialized_only = false)");
            Assert.NotNull(await ScalarAsync(connection, $"SELECT min(bucket) FROM collect.{Dropped}"));

            var logger = new ListLogger();
            var sliced = new List<string>();
            var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                connection, logger, 1, Plenty, Budget, default, afterSlice: (view, _, _) => sliced.Add(view));
            Assert.True(sliced.Count == 1 && sliced[0] == Dropped,
                $"the first pass must run the empty real-time hourly's first slice; slices ran for {string.Join(", ", sliced)}; said: {string.Join(" | ", logger.Informations)}");
            Assert.Contains(Dropped, await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));
            Assert.True(logger.Informations.All(i => !i.Contains("holds its source's history again", StringComparison.Ordinal)),
                $"an empty real-time hourly must not read as refilled; said: {string.Join(" | ", logger.Informations)}");
            Assert.Equal(0, summary.Completed);
        });
    }

    /// <summary>The rebuilt hourly made real-time with nothing materialized, and its first slice cut mid-run with the width to blame: the
    /// floor after the cut is read from the materialization, as the probe's was, so it reads unmoved (none) and the width halves. Read
    /// through the view it would be raw's oldest row, a floor that looks moved, and the width would stay.</summary>
    [Fact]
    public async Task ARealTimeRebuiltRollup_CutOnItsFirstSlice_HalvesTheWidth()
    {
        await RunAsync(async (connection, connectionString) =>
        {
            await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);
            await ExecuteAsync(connection, $"ALTER MATERIALIZED VIEW collect.{Dropped} SET (timescaledb.materialized_only = false)");
            Assert.NotNull(await ScalarAsync(connection, $"SELECT min(bucket) FROM collect.{Dropped}"));
            Assert.Equal(TimescaleSupport.RebuiltRollupRefillInitialWidthBuckets, (await TimescaleSupport.ReadRebuiltRollupWidthsAsync(connection, default))[Dropped]);

            await CutTheFirstSliceAsync(connection, connectionString, new ListLogger(), new RebuiltRollupRefillWarnings());
            Assert.Null(await TimescaleSupport.RebuiltRollupRefillFloorAsync(connection, Dropped, default));
            var width = (await TimescaleSupport.ReadRebuiltRollupWidthsAsync(connection, default))[Dropped];
            Assert.True(width == TimescaleSupport.RebuiltRollupRefillInitialWidthBuckets / 2,
                $"a blamed cut of the empty real-time hourly's first slice must halve its width from {TimescaleSupport.RebuiltRollupRefillInitialWidthBuckets}; it reads {width}");
        });
    }

    /// <summary>Two rollups that each fit the store volume alone but not together: the first is worked and stays standing (its slice
    /// fails), so the second's preflight counts what the first still has to write, refuses, and runs no slice.</summary>
    [Fact]
    public async Task TwoRollupsThatEachFitAlone_ButNotTogether_TheSecondCountsTheFirstsRemainder()
    {
        await RunAsync(async (connection, _) =>
        {
            await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);

            /* The hourly alone: the pass is cut as the first rollup on it starts. */
            using (var cut = new CancellationTokenSource())
            {
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => TimescaleSupport.RefillRebuiltRollupsAsync(
                    connection, null, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, cut.Token,
                    beforeSlice: (view, _, _) =>
                    {
                        if (view != Dropped)
                        {
                            cut.Cancel();
                        }
                    }));
            }

            Assert.DoesNotContain(Dropped, await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));

            const string First = TimescaleSupport.QueryStoreStatsCorrectedHourlyView;
            const string Second = TimescaleSupport.QueryStoreStatsCorrectedDailyView;
            var first = await EstimateAsync(connection, First);
            var second = await EstimateAsync(connection, Second);
            var free = RollupBackfill.RequiredBytes(Math.Max(first, second));
            Assert.True(RollupBackfill.HasRoom(first, free) && RollupBackfill.HasRoom(second, free) && !RollupBackfill.HasRoom(first + second, free),
                $"the stub must fit each alone and not both: {first} and {second} bytes against {free} free");

            var logger = new ListLogger();
            var sliced = new List<string>();
            await TimescaleSupport.RefillRebuiltRollupsAsync(
                connection, logger, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, _ => Task.FromResult((free, (string?)null)), Budget, default,
                beforeSlice: (view, _, _) =>
                {
                    sliced.Add(view);
                    if (view == First)
                    {
                        throw new InvalidOperationException("the first rollup's slice fails");
                    }
                });

            Assert.True(!sliced.Contains(Second), $"the second rollup must not run a slice past the first's remainder; slices ran for {string.Join(", ", sliced)}");
            Assert.True(logger.Warnings.Any(w => w.Contains(Second, StringComparison.Ordinal) && w.Contains("still have to write", StringComparison.Ordinal)),
                $"the second rollup's refusal must name the first's remainder; warned: {string.Join(" | ", logger.Warnings)}");
        });
    }

    /// <summary>A rollup refused for room writes nothing, so a later rollup that fits alone runs: the first preflight is answered with
    /// one byte under what the first rollup needs, every later one with exactly what the second needs alone.</summary>
    [Fact]
    public async Task ARollupRefusedForRoom_AddsNothing_AndTheNextRollupThatFitsAloneRuns()
    {
        await RunAsync(async (connection, _) =>
        {
            await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);

            /* The hourly alone: the pass is cut as the first rollup on it starts. */
            using (var cut = new CancellationTokenSource())
            {
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => TimescaleSupport.RefillRebuiltRollupsAsync(
                    connection, null, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, cut.Token,
                    beforeSlice: (view, _, _) =>
                    {
                        if (view != Dropped)
                        {
                            cut.Cancel();
                        }
                    }));
            }

            const string First = TimescaleSupport.QueryStoreStatsCorrectedHourlyView;
            const string Second = TimescaleSupport.QueryStoreStatsCorrectedDailyView;
            var first = await EstimateAsync(connection, First);
            var second = await EstimateAsync(connection, Second);
            var asks = 0;
            var logger = new ListLogger();
            var sliced = new List<string>();
            await TimescaleSupport.RefillRebuiltRollupsAsync(
                connection, logger, TimescaleSupport.RebuiltRollupRefillSlicesPerPass,
                _ => Task.FromResult((++asks == 1 ? RollupBackfill.RequiredBytes(first) - 1 : RollupBackfill.RequiredBytes(second), (string?)null)),
                Budget, default,
                beforeSlice: (view, _, _) => sliced.Add(view));

            Assert.True(!sliced.Contains(First), $"the first rollup must be refused for room; slices ran for {string.Join(", ", sliced)}");
            Assert.True(logger.Warnings.Any(w => w.Contains(First, StringComparison.Ordinal) && w.Contains("is not refilled this pass", StringComparison.Ordinal)),
                $"the first rollup's refusal must be said; warned: {string.Join(" | ", logger.Warnings)}");
            Assert.True(sliced.Contains(Second),
                $"a rollup refused for room adds nothing to the next one's preflight, so the second, which fits alone, must run; slices ran for {string.Join(", ", sliced)}; warned: {string.Join(" | ", logger.Warnings)}");
            Assert.True(logger.Warnings.All(w => !w.Contains("still have to write", StringComparison.Ordinal)),
                $"no refusal may count the remainder of a rollup that wrote nothing; warned: {string.Join(" | ", logger.Warnings)}");
        });
    }

    [Fact]
    public async Task ACorruptRawTimestamp_RefusesTheHourly_TheRollupsOnItWait_AndTheRefusalWarnsOncePerDay()
    {
        await RunAsync(async (connection, _) =>
        {
            await SeedRawAsync(connection);
            await InsertRawRowAsync(connection, new DateTime(1990, 1, 1, 0, 0, 0), 900_001);
            await DropAndSweepAsync(connection);

            var logger = new ListLogger();
            var warnings = new RebuiltRollupRefillWarnings();
            for (var pass = 0; pass < 2; pass++)
            {
                var slices = new List<string>();
                var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                    connection, logger, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default, warnings,
                    afterSlice: (view, from, to) => slices.Add($"{view} [{from:O}, {to:O})"));
                Assert.True(slices.Count == 0, $"a refused hourly and the rollups waiting on it must refresh nothing; ran {string.Join("; ", slices)}");
                Assert.Equal(1, summary.Failures);
                Assert.True((await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default)).SetEquals(RebuiltChain()),
                    "the refused hourly and every rollup waiting on it must keep their markers");
            }

            var refused = logger.Warnings.Where(w => w.Contains("its plan is refused", StringComparison.Ordinal)).ToList();
            Assert.True(refused.Count == 1 && refused[0].Contains(Dropped, StringComparison.Ordinal),
                $"two passes over a refused plan must warn once; warned: {string.Join(" | ", logger.Warnings)}");
        });
    }

    /// <summary>After the plan is made, raw gains a row two days below its oldest: the pass stops at the plan's start with that row still
    /// to refill, so the marker stands, nothing claims every slice ran, and the next pass plans again from the new oldest row and reaches
    /// that row's hour.</summary>
    [Fact]
    public async Task ASourceRowOlderThanThePlan_KeepsTheMarker_AndTheNextPassReachesIt()
    {
        await RunAsync(async (connection, _) =>
        {
            var now = await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);

            var older = now.AddHours(-RawHours - 48);
            var inserted = false;
            var logger = new ListLogger();
            await TimescaleSupport.RefillRebuiltRollupsAsync(
                connection, logger, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default,
                afterSlice: (_, _, _) =>
                {
                    if (!inserted)
                    {
                        inserted = true;
                        using var insert = RawRowCommand(connection, older, 900_002);
                        insert.ExecuteNonQuery();
                    }
                });

            Assert.True(inserted);
            Assert.True(logger.Informations.Count(i => i.Contains(Dropped, StringComparison.Ordinal) && i.Contains("stops at its plan's start", StringComparison.Ordinal)) == 1,
                $"a pass that stops at the plan's start with a row below it must say so once at Information, naming the rollup; said: {string.Join(" | ", logger.Informations)}");
            Assert.True(logger.Warnings.All(w => !w.Contains("after every slice", StringComparison.Ordinal)),
                $"a pass that stopped at the plan's start with a row below it must not say every slice ran; warned: {string.Join(" | ", logger.Warnings)}");
            Assert.Contains(Dropped, await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));

            await RunPassesAsync(connection, TimescaleSupport.RebuiltRollupRefillSlicesPerPass);
            Assert.Contains(older, await DistinctAsync(connection, $"SELECT DISTINCT bucket FROM collect.{Dropped}"));
        });
    }

    /// <summary>#10809: the hourly's oldest day is lost from its materialization as the last slice of the plan completes, so every slice ran and
    /// the measured floor still stops short of the source's oldest row. The pass warns of the shortfall and does not also say the rollup holds
    /// its source's history again.</summary>
    [Fact]
    public async Task ARollupThatEndsShortAfterEverySlice_WarnsOfTheShortfall_AndDoesNotSayItHoldsItsSourcesHistory()
    {
        await RunAsync(async (connection, _) =>
        {
            var now = await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);

            var oldest = now.AddHours(-RawHours);
            var inserted = false;
            var logger = new ListLogger();
            for (var pass = 1; pass <= 20; pass++)
            {
                var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                    connection, logger, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default,
                    afterSlice: (view, from, _) =>
                    {
                        if (!inserted && string.Equals(view, Dropped, StringComparison.Ordinal) && from <= oldest)
                        {
                            /* The slice that reaches raw's oldest row has run: the hourly's oldest day is then lost from its materialization
                               (what a retention drop or a rollback of the last batch leaves), so the measured floor stops above raw's oldest row. */
                            inserted = true;
                            using var drop = new NpgsqlCommand($@"
DO $$
DECLARE mat text;
BEGIN
    SELECT format('%I.%I', h.schema_name, h.table_name) INTO mat
    FROM _timescaledb_catalog.continuous_agg AS ca
    JOIN _timescaledb_catalog.hypertable AS h ON h.id = ca.mat_hypertable_id
    WHERE ca.user_view_name = '{Dropped}';
    EXECUTE format('DELETE FROM %s WHERE bucket < %L::timestamp + INTERVAL ''1 day''', mat, '{oldest:yyyy-MM-dd HH:mm:ss}');
END $$", connection) { CommandTimeout = SetupTimeoutSeconds };
                            drop.ExecuteNonQuery();
                        }
                    });
                if (summary.MarkersLeft == 0)
                {
                    break;
                }
            }

            Assert.True(inserted, "the last slice of the hourly's plan must have run");
            Assert.True(logger.Warnings.Any(w => w.Contains(Dropped, StringComparison.Ordinal) && w.Contains("after every slice", StringComparison.Ordinal)),
                $"a rollup that ends short must warn of it; warned: {string.Join(" | ", logger.Warnings)}");
            Assert.True(logger.Informations.All(i => !(i.Contains(Dropped, StringComparison.Ordinal) && i.Contains("holds its source's history again", StringComparison.Ordinal))),
                $"a rollup that ends short must not read as refilled; said: {string.Join(" | ", logger.Informations)}");
        });
    }

    /// <summary>#11622: a store only minutes old holds every raw row in the open hour, so the refill has no closed bucket to write and the
    /// hourly stays empty. That is not a gap the verb could fill either, so the pass says nothing at Warning and still clears the marker.
    /// From 00:00 to 00:59 UTC the plan's range, from the source's oldest day to the start of the open hour, is under one bucket, so the plan
    /// is complete and the floor check, which sits inside the refill's <c>if (!plan.IsComplete)</c> block, never runs: the old code passes then too, and no seed can change that, because a row from an earlier
    /// day sits in a closed bucket the slices write and the floor reaches. The test separates old code from new at every other hour.</summary>
    [Fact]
    public async Task ASourceWhoseRowsAreAllInTheOpenHour_RefillsWithoutAWarning_AndClearsTheMarker()
    {
        await RunAsync(async (connection, _) =>
        {
            var hourStart = TimescaleSupport.AlignDown(DateTime.UtcNow, TimeSpan.FromHours(1));
            await InsertRawRowAsync(connection, hourStart.AddSeconds(1), 900_001);
            await InsertRawRowAsync(connection, hourStart.AddSeconds(2), 900_002);
            await DropAndSweepAsync(connection);

            var logger = new ListLogger();
            var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(connection, logger, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default);

            Assert.Equal(0, summary.Failures);
            Assert.Equal(0, summary.MarkersLeft);
            Assert.True(logger.Warnings.Count == 0, $"a source with no closed bucket must not warn; warned: {string.Join(" | ", logger.Warnings)}");
        });
    }

    /// <summary>#11622: a real gap (the source's oldest row sits in a closed bucket the rollup does not hold after every slice ran) still
    /// warns, and a rollup left with no rows at all says so instead of printing a null where the floor belongs.</summary>
    [Fact]
    public async Task ARollupLeftWithNoRowsAfterEverySlice_WarnsThatItHasNoRows_NotANull()
    {
        await RunAsync(async (connection, _) =>
        {
            var now = await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);

            var oldest = now.AddHours(-RawHours);
            var emptied = false;
            var logger = new ListLogger();
            for (var pass = 1; pass <= 20; pass++)
            {
                var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                    connection, logger, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default,
                    afterSlice: (view, from, _) =>
                    {
                        if (!emptied && string.Equals(view, Dropped, StringComparison.Ordinal) && from <= oldest)
                        {
                            /* The slice that reaches raw's oldest row has run, then the hourly's whole materialization is lost. */
                            emptied = true;
                            using var drop = new NpgsqlCommand($@"
DO $$
DECLARE mat text;
BEGIN
    SELECT format('%I.%I', h.schema_name, h.table_name) INTO mat
    FROM _timescaledb_catalog.continuous_agg AS ca
    JOIN _timescaledb_catalog.hypertable AS h ON h.id = ca.mat_hypertable_id
    WHERE ca.user_view_name = '{Dropped}';
    EXECUTE format('DELETE FROM %s', mat);
END $$", connection) { CommandTimeout = SetupTimeoutSeconds };
                            drop.ExecuteNonQuery();
                        }
                    });
                if (summary.MarkersLeft == 0)
                {
                    break;
                }
            }

            Assert.True(emptied, "the last slice of the hourly's plan must have run");
            var said = logger.Warnings.Where(w => w.Contains(Dropped, StringComparison.Ordinal) && w.Contains("after every slice", StringComparison.Ordinal)).ToList();
            Assert.True(said.Count == 1 && said[0].Contains("has no rows yet", StringComparison.Ordinal) && !said[0].Contains("null", StringComparison.OrdinalIgnoreCase),
                $"a rollup left with no rows must warn once that it has none; warned: {string.Join(" | ", logger.Warnings)}");
        });
    }

    [Fact]
    public async Task OneRollupFailing_TheOthersStillRefill()
    {
        await RunAsync(async (connection, _) =>
        {
            var now = await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);

            /* A marker whose rollup is gone: its probe fails on every pass. */
            const string Failing = TimescaleSupport.QueryStoreStatsCorrectedHourlyView;
            await ExecuteAsync(connection, $"DROP MATERIALIZED VIEW collect.{Failing} CASCADE");

            var passes = 0;
            IReadOnlySet<string> left;
            do
            {
                await TimescaleSupport.RefillRebuiltRollupsAsync(connection, null, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default);
                left = await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default);
                passes++;
            }
            while (left.Count > 1 && passes < MaxPasses);

            Assert.True(left.SetEquals(new[] { Failing }), $"only the failing rollup may keep its marker; left [{string.Join(", ", left)}]");
            await AssertEveryRawDayHeldAsync(connection, now, except: Failing);
        });
    }

    [Fact]
    public async Task AMarkerForAViewOffThePlan_IsDeleted()
    {
        await RunAsync(async (connection, _) =>
        {
            await ExecuteAsync(connection, "INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES (0, 'rebuilt_rollup_refill', 'query_stats_hourly', '6', now() AT TIME ZONE 'UTC')");
            Assert.Single(await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));

            var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(connection, null, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default);

            Assert.Equal(0, summary.SlicesRun);
            Assert.Empty(await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));
        });
    }

    /// <summary>#10335: a marker standing on the legacy Query Store hourly of a store that froze it (#10227). The pass runs no slice on
    /// the frozen view, deletes the marker, and the view stays as empty as it was.</summary>
    [Fact]
    public async Task AMarkerOnTheFrozenLegacyQueryStoreHourly_RunsNoSlice_AndIsDeleted()
    {
        await RunAsync(async (connection, _) =>
        {
            var now = await MarkTheLegacyQueryStoreHourlyAsync(connection);
            await FreezeTheLegacyQueryStoreHourlyAsync(connection, now);

            var sliced = new List<string>();
            var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                connection, null, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default,
                beforeSlice: (view, _, _) => sliced.Add(view), utcNow: now);

            Assert.True(sliced.Count == 0 && summary.SlicesRun == 0,
                $"a pass must run no slice on the frozen legacy Query Store hourly; it ran {summary.SlicesRun}, on [{string.Join(", ", sliced.Distinct())}]");
            Assert.DoesNotContain(LegacyQueryStoreHourly, await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));
            Assert.Null(await TimescaleSupport.RebuiltRollupRefillFloorAsync(connection, LegacyQueryStoreHourly, default));
        });
    }

    /// <summary>#10335: the same marker on a store that has not frozen the legacy Query Store hourly is refilled, down to raw's oldest
    /// row, and then deleted.</summary>
    [Fact]
    public async Task AMarkerOnTheLegacyQueryStoreHourly_OfAStoreNotFrozen_IsRefilledToRawsOldestRow()
    {
        await RunAsync(async (connection, _) =>
        {
            var now = await MarkTheLegacyQueryStoreHourlyAsync(connection);
            Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, now, default));

            var sliced = 0;
            for (var pass = 1; pass <= MaxPasses && (await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default)).Count > 0; pass++)
            {
                var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                    connection, null, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default,
                    beforeSlice: (view, _, _) => sliced += view == LegacyQueryStoreHourly ? 1 : 0, utcNow: now);
                Assert.Equal(0, summary.Failures);
            }

            Assert.True(sliced > 0, "a store that has not frozen the legacy Query Store hourly must refill it");
            Assert.Empty(await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));
            Assert.Equal(now.AddHours(-RawHours), await TimescaleSupport.RebuiltRollupRefillFloorAsync(connection, LegacyQueryStoreHourly, default));
        });
    }

    /// <summary>#10338: the same marker on a store whose freeze reads Unknown (the latch written and the policy detached, with no copy
    /// marker and the corrected hourly short of the hourly tier's horizon). The pass runs no slice on the legacy hourly and keeps its
    /// marker for a pass that can read the freeze.</summary>
    [Fact]
    public async Task AMarkerOnTheLegacyQueryStoreHourly_OfAStoreWhoseFreezeReadsUnknown_RunsNoSlice_AndStays()
    {
        await RunAsync(async (connection, _) =>
        {
            var now = await MarkTheLegacyQueryStoreHourlyAsync(connection);
            await ExecuteAsync(connection, TimescaleSupport.RemoveFrozenRollupRefreshPolicySql(LegacyQueryStoreHourly));
            await using (var latch = new NpgsqlCommand(
                "INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES (0, $1, $2, $3, now() AT TIME ZONE 'UTC')",
                connection))
            {
                latch.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyOwner);
                latch.Parameters.AddWithValue(TimescaleSupport.LegacyQueryStoreFreezeLatchKey);
                latch.Parameters.AddWithValue(now.ToString("o"));
                await latch.ExecuteNonQueryAsync();
            }

            Assert.Null(await ScalarAsync(connection,
                $"SELECT state_value FROM collect.collector_state WHERE server_id = 0 AND collector_name = '{TimescaleSupport.QueryStoreDailyCopyOwner}' AND state_key = '{TimescaleSupport.QueryStoreDailyCopyKey}'"));
            Assert.False(TimescaleSupport.LegacyQueryStoreHourlyFreezes(
                await ScalarAsync(connection, $"SELECT min(bucket) FROM collect.{TimescaleSupport.QueryStoreStatsCorrectedHourlyView}") as DateTime?, now));
            Assert.Equal(LegacyQueryStoreFreeze.Unknown, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, now, default));

            var sliced = new List<string>();
            var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                connection, null, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default,
                beforeSlice: (view, _, _) => sliced.Add(view), utcNow: now);

            Assert.True(!sliced.Contains(LegacyQueryStoreHourly) && summary.SlicesRun == 0,
                $"a pass whose freeze reads Unknown must run no slice on the legacy Query Store hourly; it ran {summary.SlicesRun}, on [{string.Join(", ", sliced.Distinct())}]");
            Assert.True((await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default)).SetEquals(new[] { LegacyQueryStoreHourly }),
                "a pass whose freeze reads Unknown must keep the legacy Query Store hourly's marker");
            Assert.Equal(new RebuiltRollupRefillSummary(0, 0, 1, 0, 1), summary);
            Assert.Null(await TimescaleSupport.RebuiltRollupRefillFloorAsync(connection, LegacyQueryStoreHourly, default));
        });
    }

    /// <summary>#10347: with both legacy views marked and the freeze reading Unknown, the legacy daily waits with the hourly it is built on:
    /// the pass runs no slice, counts two deferrals, keeps both markers, and warns once for each view, naming --backfill-rollups.</summary>
    [Fact]
    public async Task BothLegacyMarkers_OfAStoreWhoseFreezeReadsUnknown_AreDeferred_AndEachViewWarns()
    {
        await RunAsync(async (connection, _) =>
        {
            var now = await MarkTheLegacyQueryStoreHourlyAsync(connection);
            await TimescaleSupport.MarkRebuiltRollupAsync(connection, TimescaleSupport.QueryStoreStatsDailyView, default);
            await MakeTheFreezeReadUnknownAsync(connection, now);

            var logger = new ListLogger();
            var summary = await UnknownPassAsync(connection, logger, new RebuiltRollupRefillWarnings(() => now), now);

            Assert.Equal(new RebuiltRollupRefillSummary(0, 0, 2, 0, 2), summary);
            Assert.True((await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default))
                .SetEquals(new[] { LegacyQueryStoreHourly, TimescaleSupport.QueryStoreStatsDailyView }),
                "a pass whose freeze reads Unknown must keep both legacy markers");
            foreach (var view in new[] { LegacyQueryStoreHourly, TimescaleSupport.QueryStoreStatsDailyView })
            {
                Assert.True(UnknownFreezeWarnings(logger, view) == 1,
                    $"a refill that defers {view} on an Unknown freeze must warn once and name --backfill-rollups; warned: {string.Join(" | ", logger.Warnings)}");
            }
        });
    }

    /// <summary>#10347: an Unknown pass, then a pass whose freeze reads NotReached (the latch gone, so the store was never frozen) works
    /// the legacy hourly's marker as an ordinary refill.</summary>
    [Fact]
    public async Task AnUnknownPass_ThenANotReachedPass_WorksTheLegacyHourlyMarker()
    {
        await RunAsync(async (connection, _) =>
        {
            var now = await MarkTheLegacyQueryStoreHourlyAsync(connection);
            await MakeTheFreezeReadUnknownAsync(connection, now);

            var logger = new ListLogger();
            var first = await UnknownPassAsync(connection, logger, new RebuiltRollupRefillWarnings(() => now), now);
            Assert.Equal(new RebuiltRollupRefillSummary(0, 0, 1, 0, 1), first);
            Assert.True(UnknownFreezeWarnings(logger, LegacyQueryStoreHourly) == 1,
                $"the Unknown pass must warn once for {LegacyQueryStoreHourly}; warned: {string.Join(" | ", logger.Warnings)}");

            await ExecuteAsync(connection,
                $"DELETE FROM collect.collector_state WHERE server_id = 0 AND collector_name = '{TimescaleSupport.QueryStoreDailyCopyOwner}' AND state_key = '{TimescaleSupport.LegacyQueryStoreFreezeLatchKey}'");
            Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, now, default));

            var sliced = 0;
            for (var pass = 1; pass <= MaxPasses && (await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default)).Count > 0; pass++)
            {
                var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                    connection, null, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default,
                    beforeSlice: (view, _, _) => sliced += view == LegacyQueryStoreHourly ? 1 : 0, utcNow: now);
                Assert.Equal(0, summary.Failures);
            }

            Assert.True(sliced > 0, "a pass that reads NotReached after an Unknown one must work the legacy Query Store hourly");
            Assert.Empty(await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));
        });
    }

    /// <summary>#10347: an Unknown pass, then a pass whose freeze reads Frozen (the daily copy whole) runs no slice and deletes both
    /// legacy markers.</summary>
    [Fact]
    public async Task AnUnknownPass_ThenAFrozenPass_DeletesBothLegacyMarkers()
    {
        await RunAsync(async (connection, _) =>
        {
            var now = await MarkTheLegacyQueryStoreHourlyAsync(connection);
            await TimescaleSupport.MarkRebuiltRollupAsync(connection, TimescaleSupport.QueryStoreStatsDailyView, default);
            await MakeTheFreezeReadUnknownAsync(connection, now);

            var logger = new ListLogger();
            var first = await UnknownPassAsync(connection, logger, new RebuiltRollupRefillWarnings(() => now), now);
            Assert.Equal(new RebuiltRollupRefillSummary(0, 0, 2, 0, 2), first);
            Assert.True(UnknownFreezeWarnings(logger, LegacyQueryStoreHourly) == 1,
                $"the Unknown pass must warn once for {LegacyQueryStoreHourly}; warned: {string.Join(" | ", logger.Warnings)}");

            await ExecuteAsync(connection,
                $"DELETE FROM collect.collector_state WHERE server_id = 0 AND collector_name = '{TimescaleSupport.QueryStoreDailyCopyOwner}' AND state_key = '{TimescaleSupport.QueryStoreDailyCopyKey}'");
            await FreezeTheLegacyQueryStoreHourlyAsync(connection, now);

            var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                connection, null, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default, utcNow: now);
            Assert.Equal(0, summary.SlicesRun);
            Assert.Empty(await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));
        });
    }

    /// <summary>#10347: the long-standing Unknown state (the latch written, the policy detached, the copy marker not done, the corrected
    /// hourly short of the milestone) holds both legacy markers across passes, and warns once a UTC day per view: the second pass of a
    /// day is silent at Warning, and the next day's pass says it again. The day is the warnings' clock, never a wait.</summary>
    [Fact]
    public async Task ThePersistentUnknownState_HoldsBothMarkers_AndWarnsOncePerDayPerView()
    {
        await RunAsync(async (connection, _) =>
        {
            var now = await MarkTheLegacyQueryStoreHourlyAsync(connection);
            await TimescaleSupport.MarkRebuiltRollupAsync(connection, TimescaleSupport.QueryStoreStatsDailyView, default);
            await MakeTheFreezeReadUnknownAsync(connection, now);

            var day = new DateTime(2026, 12, 3, 12, 0, 0, DateTimeKind.Utc);
            var warnings = new RebuiltRollupRefillWarnings(() => day);
            var views = new[] { LegacyQueryStoreHourly, TimescaleSupport.QueryStoreStatsDailyView };
            foreach (var (pass, dayOffset, expected) in new[] { (1, 0, 1), (2, 0, 0), (3, 1, 1) })
            {
                day = new DateTime(2026, 12, 3, 12, 0, 0, DateTimeKind.Utc).AddDays(dayOffset);
                var logger = new ListLogger();
                var summary = await UnknownPassAsync(connection, logger, warnings, now);

                Assert.Equal(new RebuiltRollupRefillSummary(0, 0, 2, 0, 2), summary);
                Assert.True((await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default)).SetEquals(views),
                    $"pass {pass}: both legacy markers must stay");
                foreach (var view in views)
                {
                    Assert.True(UnknownFreezeWarnings(logger, view) == expected,
                        $"pass {pass}: {view} must warn {expected} time(s) on its Unknown deferral; warned: {string.Join(" | ", logger.Warnings)}");
                }
            }
        });
    }

    /// <summary>#10347: in the persistent Unknown state the backfill verb's refresh of the two legacy views (it keeps both on Unknown,
    /// <see cref="RollupBackfill.TargetsFor"/>) neither reads nor deletes a refill marker, so the next pass still defers both views, keeps
    /// both markers and warns naming each view, and the warning says the marker stays until a pass reads the freeze.</summary>
    [Fact]
    public async Task AfterTheBackfillVerbRefreshesTheLegacyViews_TheUnknownStateStillHoldsBothMarkers_AndTheWarningNamesTheView()
    {
        await RunAsync(async (connection, _) =>
        {
            var now = await MarkTheLegacyQueryStoreHourlyAsync(connection);
            await TimescaleSupport.MarkRebuiltRollupAsync(connection, TimescaleSupport.QueryStoreStatsDailyView, default);
            await MakeTheFreezeReadUnknownAsync(connection, now);

            var views = new[] { LegacyQueryStoreHourly, TimescaleSupport.QueryStoreStatsDailyView };
            var verbViews = DarlingCliCommands.BackfillRollupsTargets(LegacyQueryStoreFreeze.Unknown).Select(t => t.View).ToHashSet(StringComparer.Ordinal);
            Assert.True(views.All(verbViews.Contains), "the backfill verb must keep both legacy views on an Unknown freeze");

            /* The verb's refresh of the hourly, then the daily built on it, through its own slice runner. */
            var disclosure = new RefreshDisclosure(message => Assert.Fail($"the refresh degraded unexpectedly: {message}"));
            await RollupBackfill.RunSliceAsync(connection, LegacyQueryStoreHourly, now.AddHours(-3), now.AddHours(-1), disclosure, default, force: true);
            await RollupBackfill.RunSliceAsync(connection, TimescaleSupport.QueryStoreStatsDailyView, now.Date.AddDays(-1), now.Date.AddDays(1), disclosure, default, force: true);
            Assert.True(await ScalarAsync(connection, $"SELECT count(*) FROM collect.{LegacyQueryStoreHourly}") is long refreshed && refreshed > 0,
                "the verb's refresh must have materialized rows in the legacy hourly");

            var logger = new ListLogger();
            var summary = await UnknownPassAsync(connection, logger, new RebuiltRollupRefillWarnings(() => now), now);

            Assert.Equal(new RebuiltRollupRefillSummary(0, 0, 2, 0, 2), summary);
            Assert.True((await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default)).SetEquals(views),
                "the verb's refresh must leave both markers, and the pass must keep them");
            foreach (var view in views)
            {
                Assert.True(UnknownFreezeWarnings(logger, view) == 1,
                    $"{view} must still warn once after the verb's refresh; warned: {string.Join(" | ", logger.Warnings)}");
            }
        });
    }

    /// <summary>The store the issue describes: the latch written, the legacy hourly's policy detached, the daily copy's marker standing
    /// but not done, and the corrected hourly short of the milestone. The freeze reads Unknown at any instant.</summary>
    private static async Task MakeTheFreezeReadUnknownAsync(NpgsqlConnection connection, DateTime now)
    {
        await ExecuteAsync(connection, TimescaleSupport.RemoveFrozenRollupRefreshPolicySql(LegacyQueryStoreHourly));
        foreach (var (key, value) in new[]
        {
            (TimescaleSupport.LegacyQueryStoreFreezeLatchKey, now.ToString("o")),
            (TimescaleSupport.QueryStoreDailyCopyKey, new QueryStoreDailyCopyMarker(now.Date, now.Date, now.Date, QueryStoreDailyCopyMarker.Copying).Serialize()),
        })
        {
            await using var insert = new NpgsqlCommand(
                "INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES (0, $1, $2, $3, now() AT TIME ZONE 'UTC')",
                connection);
            insert.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyOwner);
            insert.Parameters.AddWithValue(key);
            insert.Parameters.AddWithValue(value);
            await insert.ExecuteNonQueryAsync();
        }

        Assert.False(TimescaleSupport.LegacyQueryStoreHourlyFreezes(
            await ScalarAsync(connection, $"SELECT min(bucket) FROM collect.{TimescaleSupport.QueryStoreStatsCorrectedHourlyView}") as DateTime?, now));
        Assert.Equal(LegacyQueryStoreFreeze.Unknown, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, now, default));
    }

    private static Task<RebuiltRollupRefillSummary> UnknownPassAsync(
        NpgsqlConnection connection, ListLogger logger, RebuiltRollupRefillWarnings warnings, DateTime now)
        => TimescaleSupport.RefillRebuiltRollupsAsync(
            connection, logger, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default, warnings, utcNow: now);

    /// <summary>The Warning lines of a pass that name <paramref name="view"/> as deferred on an Unknown freeze, say the marker stays, and name --backfill-rollups.</summary>
    private static int UnknownFreezeWarnings(ListLogger logger, string view)
        => logger.Warnings.Count(w => w.Contains($" {view} ", StringComparison.Ordinal)
            && w.Contains("Unknown", StringComparison.Ordinal) && w.Contains("marker stays", StringComparison.Ordinal)
            && w.Contains("Frozen or NotReached", StringComparison.Ordinal) && w.Contains("--backfill-rollups", StringComparison.Ordinal)
            && !w.Contains("missing-not-zero", StringComparison.Ordinal));

    /// <summary>#10335: on a store that froze the legacy Query Store hourly, a sweep that recreates the dropped view while raw holds rows
    /// writes it no marker, and the pass after it runs no slice on it.</summary>
    [Fact]
    public async Task TheSweepRecreatingTheFrozenLegacyQueryStoreHourly_WritesItNoMarker_AndAPassRunsNoSliceOnIt()
    {
        await RunAsync(async (connection, _) =>
        {
            var now = await SeedRawAsync(connection);
            await FreezeTheLegacyQueryStoreHourlyAsync(connection, now);

            await ExecuteAsync(connection, $"DROP MATERIALIZED VIEW collect.{LegacyQueryStoreHourly} CASCADE");
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, default);
            Assert.True(await ScalarAsync(connection, $"SELECT to_regclass('collect.{LegacyQueryStoreHourly}') IS NOT NULL") is true, "the sweep must recreate the dropped legacy Query Store hourly");

            var markers = await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default);
            Assert.False(markers.Contains(LegacyQueryStoreHourly),
                $"the sweep must write no marker for the frozen legacy Query Store hourly it recreated; markers [{string.Join(", ", markers.OrderBy(v => v, StringComparer.Ordinal))}]");

            var sliced = 0;
            await TimescaleSupport.RefillRebuiltRollupsAsync(
                connection, null, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default,
                beforeSlice: (view, _, _) => sliced += view == LegacyQueryStoreHourly ? 1 : 0, utcNow: now);
            Assert.Equal(0, sliced);
            Assert.Null(await TimescaleSupport.RebuiltRollupRefillFloorAsync(connection, LegacyQueryStoreHourly, default));
        });
    }

    /// <summary>#10338: on a store that has not frozen the legacy Query Store hourly, a sweep that recreates the dropped view while raw holds
    /// rows still writes its marker, and a pass slices the view.</summary>
    [Fact]
    public async Task TheSweepRecreatingTheLegacyQueryStoreHourly_OfAStoreNotFrozen_WritesItsMarker_AndAPassSlicesIt()
    {
        await RunAsync(async (connection, _) =>
        {
            var now = await SeedRawAsync(connection);
            Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, now, default));

            await ExecuteAsync(connection, $"DROP MATERIALIZED VIEW collect.{LegacyQueryStoreHourly} CASCADE");
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, default);
            Assert.True(await ScalarAsync(connection, $"SELECT to_regclass('collect.{LegacyQueryStoreHourly}') IS NOT NULL") is true, "the sweep must recreate the dropped legacy Query Store hourly");

            var markers = await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default);
            Assert.True(markers.Contains(LegacyQueryStoreHourly),
                $"the sweep must write a marker for the legacy Query Store hourly it recreated on a store not frozen; markers [{string.Join(", ", markers.OrderBy(v => v, StringComparer.Ordinal))}]");

            var sliced = 0;
            var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                connection, null, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default,
                beforeSlice: (view, _, _) => sliced += view == LegacyQueryStoreHourly ? 1 : 0, utcNow: now);
            Assert.Equal(0, summary.Failures);
            Assert.True(sliced > 0, "a pass must slice the legacy Query Store hourly the sweep recreated on a store not frozen");
        });
    }

    /// <summary>#10338: on a store that froze the legacy Query Store hourly, a marker on the legacy daily built on it runs no slice (its
    /// source holds no rows) and is deleted, and the pass does not say the daily holds its source's history again.</summary>
    [Fact]
    public async Task AMarkerOnTheLegacyDaily_OfAFrozenLegacyHourly_IsDeleted_AndIsNotSaidToHoldItsSourcesHistory()
    {
        await RunAsync(async (connection, _) =>
        {
            var now = await MarkTheLegacyQueryStoreHourlyAsync(connection);
            await TimescaleSupport.MarkRebuiltRollupAsync(connection, TimescaleSupport.QueryStoreStatsDailyView, default);
            await FreezeTheLegacyQueryStoreHourlyAsync(connection, now);

            var logger = new ListLogger();
            var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                connection, logger, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default, utcNow: now);

            Assert.Equal(0, summary.SlicesRun);
            Assert.Empty(await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));
            Assert.True(logger.Informations.All(i => !i.Contains("holds its source's history again", StringComparison.Ordinal)),
                $"a legacy daily whose frozen source holds no rows must not read as refilled; said: {string.Join(" | ", logger.Informations)}");
            Assert.Contains(logger.Informations, i => i.Contains(TimescaleSupport.QueryStoreStatsDailyView, StringComparison.Ordinal)
                && i.Contains("holds no rows, so there is nothing to refill", StringComparison.Ordinal));
        });
    }

    /// <summary>#10335: a corrected daily slice that finds the corrected daily copy's lock held (#10227) is a lock deferral, not a failure:
    /// the marker stays, and only the sixth such pass in a row warns, as for a 55P03. The day is the test's.</summary>
    [Fact]
    public async Task ACorrectedDailySliceThatFindsTheCopysLockHeld_IsALockDeferral_AndOnlyTheSixthPassWarns()
    {
        await RunAsync(async (connection, connectionString) =>
        {
            const string Daily = TimescaleSupport.QueryStoreStatsCorrectedDailyView;
            await SeedRawAsync(connection);
            await ExecuteAsync(connection, $"CALL refresh_continuous_aggregate('collect.{Dropped}', NULL, NULL)");
            await TimescaleSupport.MarkRebuiltRollupAsync(connection, Daily, default);

            await using var copy = new NpgsqlConnection(connectionString);
            await copy.OpenAsync();
            await using (var take = new NpgsqlCommand("SELECT pg_advisory_lock($1)", copy))
            {
                take.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyLockKey);
                await take.ExecuteNonQueryAsync();
            }

            var warnings = new RebuiltRollupRefillWarnings(() => new DateTime(2026, 12, 3, 12, 0, 0, DateTimeKind.Utc));
            for (var n = 1; n <= TimescaleSupport.RebuiltRollupRefillLockDeferralsBeforeWarning; n++)
            {
                var logger = new ListLogger();
                var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                    connection, logger, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default, warnings);
                Assert.True(summary.Failures == 0 && summary.Deferred == 1 && summary.SlicesRun == 0,
                    $"pass {n}: a held copy lock must defer the corrected daily, not fail it; slices {summary.SlicesRun}, deferred {summary.Deferred}, failures {summary.Failures}; warned: {string.Join(" | ", logger.Warnings)}");
                var said = logger.Warnings.Count(w => w.Contains($"{Daily} has been deferred on a lock by {n} passes", StringComparison.Ordinal));
                Assert.True(said == (n == TimescaleSupport.RebuiltRollupRefillLockDeferralsBeforeWarning ? 1 : 0),
                    $"pass {n} must warn of the lock deferrals only on pass {TimescaleSupport.RebuiltRollupRefillLockDeferralsBeforeWarning}; warned: {string.Join(" | ", logger.Warnings)}");
            }

            Assert.Contains(Daily, await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));
        });
    }

    /// <summary>The freeze as #10227 leaves a store: the legacy Query Store hourly's refresh policy detached and the corrected daily copy
    /// whole, so the freeze reads Frozen at any instant.</summary>
    private static async Task FreezeTheLegacyQueryStoreHourlyAsync(NpgsqlConnection connection, DateTime now)
    {
        await ExecuteAsync(connection, TimescaleSupport.RemoveFrozenRollupRefreshPolicySql(LegacyQueryStoreHourly));
        await using (var copy = new NpgsqlCommand(
            "INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES (0, $1, $2, $3, now() AT TIME ZONE 'UTC')",
            connection))
        {
            copy.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyOwner);
            copy.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyKey);
            copy.Parameters.AddWithValue(new QueryStoreDailyCopyMarker(now.Date, now.Date, now.Date, QueryStoreDailyCopyMarker.Done).Serialize());
            await copy.ExecuteNonQueryAsync();
        }

        Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, now, default));
    }

    /// <summary>Raw rows over <see cref="RawHours"/> hours and a refill marker, at the starting width, on the empty legacy Query Store
    /// hourly, as the ensure sweep writes one for a view it recreates while raw holds rows. Returns the rows' anchor.</summary>
    private static async Task<DateTime> MarkTheLegacyQueryStoreHourlyAsync(NpgsqlConnection connection)
    {
        var now = await SeedRawAsync(connection);
        Assert.Null(await TimescaleSupport.RebuiltRollupRefillFloorAsync(connection, LegacyQueryStoreHourly, default));
        await TimescaleSupport.MarkRebuiltRollupAsync(connection, LegacyQueryStoreHourly, default);
        Assert.True((await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default)).SetEquals(new[] { LegacyQueryStoreHourly }));
        return now;
    }

    /// <summary>A marker an earlier build wrote holds the raw table's name, not a width: it reads as the starting width, and the passes
    /// still refill every day raw holds.</summary>
    [Fact]
    public async Task AMarkerHoldingTheRawTableName_ReadsAsTheStartingWidth_AndTheRefillFinishes()
    {
        await RunAsync(async (connection, _) =>
        {
            var now = await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);
            await ExecuteAsync(connection, $"UPDATE collect.collector_state SET state_value = '{Raw}' WHERE server_id = 0 AND collector_name = 'rebuilt_rollup_refill'");

            var widths = await TimescaleSupport.ReadRebuiltRollupWidthsAsync(connection, default);
            Assert.True(widths.Count == RebuiltChain().Count && widths.Values.All(w => w == TimescaleSupport.RebuiltRollupRefillInitialWidthBuckets),
                $"a marker holding '{Raw}' must read as width {TimescaleSupport.RebuiltRollupRefillInitialWidthBuckets}; read {string.Join(", ", widths.Select(w => $"{w.Key}={w.Value}"))}");

            await RunPassesAsync(connection, TimescaleSupport.RebuiltRollupRefillSlicesPerPass);
            await AssertEveryRawDayHeldAsync(connection, now);
            Assert.Empty(await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));
        });
    }

    /// <summary>A day of raw seventy days back, sixty days below the rest: wider than a pass's slice cap of day-wide slices. The refill
    /// steps over the stretch raw holds no row in, says so, and every rollup reaches the old day.</summary>
    [Fact]
    public async Task ARawGapWiderThanAPassOfSlices_IsSteppedOver_AndTheOldDayIsRefilled()
    {
        await RunAsync(async (connection, _) =>
        {
            var now = await SeedRawAsync(connection);
            await SeedRawHoursAsync(connection, now, 70 * 24, 24);
            await DropAndSweepAsync(connection);

            var logger = new ListLogger();
            var warnings = new RebuiltRollupRefillWarnings();
            var hourlySlices = 0;
            for (var pass = 1; pass <= MaxPasses; pass++)
            {
                var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                    connection, logger, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default, warnings,
                    afterSlice: (view, _, _) =>
                    {
                        if (view == Dropped)
                        {
                            hourlySlices++;
                        }
                    });
                if (summary.MarkersLeft == 0)
                {
                    break;
                }
            }

            var left = await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default);
            Assert.True(left.Count == 0, $"the refill must step over the gap and finish inside {MaxPasses} passes; markers left: {string.Join(", ", left)}");

            /* Ten days and one day of raw at up to a day a slice is under 20 slices. Walking the 60-day gap a day a slice would add 60. */
            Assert.True(hourlySlices <= 30, $"the hourly's slices must not walk the gap: {hourlySlices} slice(s) for eleven days of raw");
            var floor = await RollupBackfill.ReadCoverageFloorAsync(connection, Dropped, default);
            Assert.True(floor is DateTime reached && reached <= now.AddHours(-70 * 24), $"the hourly must reach the day seventy days back; its floor is {floor:O}");
            Assert.True(logger.Warnings.Any(w => w.Contains(Dropped, StringComparison.Ordinal) && w.Contains("steps over", StringComparison.Ordinal)),
                $"the step over the gap must be said; warned: {string.Join(" | ", logger.Warnings)}");
        });
    }

    [Fact]
    public async Task BucketsBuiltThenDroppedBelowTheFloor_AreRebuiltByAForcedSlice()
    {
        await RunAsync(async (connection, _) =>
        {
            await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);
            await RunPassesAsync(connection, TimescaleSupport.RebuiltRollupRefillSlicesPerPass);

            /* The oldest two days leave the hourly's materialization with no invalidation written back, as retention drops them: the
               engine counts them as built, so only a forced slice rebuilds them. */
            var floor = await RollupBackfill.ReadCoverageFloorAsync(connection, Dropped, default);
            Assert.NotNull(floor);
            await using (var mat = new NpgsqlCommand($@"
SELECT format('%I.%I', materialization_hypertable_schema, materialization_hypertable_name)
FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect' AND view_name = '{Dropped}'", connection))
            {
                var table = (string)(await mat.ExecuteScalarAsync())!;
                await using var drop = new NpgsqlCommand($"DELETE FROM {table} WHERE bucket < $1", connection) { CommandTimeout = SetupTimeoutSeconds };
                drop.Parameters.AddWithValue(DateTime.SpecifyKind(floor.Value.AddDays(2), DateTimeKind.Unspecified));
                Assert.True(await drop.ExecuteNonQueryAsync() > 0);
            }

            await ExecuteAsync(connection, $"INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES (0, 'rebuilt_rollup_refill', '{Dropped}', '24', now() AT TIME ZONE 'UTC')");
            var pass = await TimescaleSupport.RefillRebuiltRollupsAsync(connection, null, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default);

            Assert.True(pass.SlicesRun > 0);
            Assert.Empty(await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));
            await AssertEveryRawHourHeldAsync(connection);
        });
    }

    private static async Task InsertRawRowAsync(NpgsqlConnection connection, DateTime at, int collectionId)
    {
        await using var insert = RawRowCommand(connection, at, collectionId);
        await insert.ExecuteNonQueryAsync();
    }

    /// <summary>One raw row at <paramref name="at"/>, as <see cref="SeedRawAsync"/> writes them.</summary>
    private static NpgsqlCommand RawRowCommand(NpgsqlConnection connection, DateTime at, int collectionId)
    {
        var insert = new NpgsqlCommand($@"
INSERT INTO collect.{Raw}
    (collection_id, collection_time, server_id, server_name, database_name, module_name, query_hash,
     query_id, plan_id, execution_type_desc, replica_role,
     runtime_stats_interval_id, interval_start_time_utc, first_execution_time,
     execution_count, avg_duration_us, avg_cpu_time_us, max_duration_us, max_cpu_time_us)
VALUES ($2, $1, 1, 'SQL01', 'RefillDb', 'dbo.RefillProc', '0xABCD', 7, 9, 'Regular', 'PRIMARY', $2, $1, $1, 10, 1000, 500, 900, 400)", connection) { CommandTimeout = SetupTimeoutSeconds };
        insert.Parameters.AddWithValue(DateTime.SpecifyKind(at, DateTimeKind.Unspecified));
        insert.Parameters.AddWithValue(collectionId);
        return insert;
    }

    /// <summary>One refill pass cut mid-slice, with no timer: the hook holds raw in ACCESS EXCLUSIVE before the first slice, so its
    /// CALL waits on the lock and cannot commit a batch, and a watcher cancels the pass's token once <c>pg_stat_activity</c> shows that
    /// CALL waiting.</summary>
    private static async Task CutTheFirstSliceAsync(NpgsqlConnection connection, string connectionString, ListLogger logger, RebuiltRollupRefillWarnings warnings)
    {
        await using var blocker = new NpgsqlConnection(connectionString);
        await blocker.OpenAsync();
        await using var watcher = new NpgsqlConnection(connectionString);
        await watcher.OpenAsync();
        var refillPid = connection.ProcessID;
        using var cut = new CancellationTokenSource();
        NpgsqlTransaction? hold = null;
        Task? watch = null;
        var slices = 0;
        try
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => TimescaleSupport.RefillRebuiltRollupsAsync(
                connection, logger, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, CutBudget, cut.Token, warnings,
                beforeSlice: (_, _, _) =>
                {
                    slices++;
                    hold = blocker.BeginTransaction();
                    using var lockRaw = new NpgsqlCommand($"LOCK TABLE collect.{Raw} IN ACCESS EXCLUSIVE MODE", blocker, hold);
                    lockRaw.ExecuteNonQuery();
                    watch = CancelOnceTheCallWaitsAsync(watcher, refillPid, cut, holdFor: CutBudget);
                }));
            Assert.Equal(1, slices);
            Assert.NotNull(watch);
            await watch;
        }
        finally
        {
            if (hold is not null)
            {
                await hold.RollbackAsync();
            }
        }
    }

    /// <summary>Cancels <paramref name="cut"/> once the refill's CALL shows waiting on the raw lock, after <paramref name="holdFor"/> more,
    /// so the slice has run at least that long when the cut lands (a lower bound, the CALL waits until the lock is let go).</summary>
    private static async Task CancelOnceTheCallWaitsAsync(NpgsqlConnection watcher, int refillPid, CancellationTokenSource cut, TimeSpan holdFor = default)
    {
        await WaitForTheCallAsync(watcher, refillPid, waiting: true);
        if (holdFor > TimeSpan.Zero)
        {
            await Task.Delay(holdFor);
        }

        await cut.CancelAsync();
    }

    /// <summary>Returns once the refill's CALL shows (<paramref name="waiting"/>) or no longer shows waiting on the raw lock. One look
    /// that finds no Lock wait is not the end of a wait: the deadlock check clears the wait event for a moment (#10381).</summary>
    private static async Task WaitForTheCallAsync(NpgsqlConnection watcher, int refillPid, bool waiting)
    {
        for (var look = 0; look < 30_000; look++)
        {
            await using var seen = new NpgsqlCommand(@"
SELECT count(*) FROM pg_stat_activity
WHERE pid = $1 AND state = 'active' AND wait_event_type = 'Lock' AND query LIKE 'CALL refresh_continuous_aggregate%'", watcher);
            seen.Parameters.AddWithValue(refillPid);
            if ((await seen.ExecuteScalarAsync() is long count && count > 0) == waiting)
            {
                return;
            }

            await Task.Delay(10);
        }

        Assert.Fail($"the slice's CALL never {(waiting ? "showed" : "stopped showing")} in pg_stat_activity as waiting on the raw lock");
    }

    /// <summary>One pass of the dropped hourly's first slice under a raw lock its session gives up after <paramref name="lockTimeout"/>, so
    /// the CALL answers 55P03 and the runner waits 5 s before it tries again. The pass's clock is the test's: it reads zero until the cut,
    /// then <paramref name="cutAt"/>, so the budget never runs out under a slow host. The runner reads the first 55P03 at its second clock
    /// read in the slice (the wait's budget check), and the cut never lands before it. Without <paramref name="cutInTheRetry"/> the cut
    /// comes right then, in the 5 s wait after it (a shutdown mid-wait). With it the cut waits for that read and then for the retried CALL
    /// to show waiting on the raw lock. A waiting, not waiting, waiting look at the CALL could read the deadlock-check moment of the first
    /// CALL (a lock sleep clears its wait event for it, at deadlock_timeout) as the end of its wait, and cut about 1 s into the first
    /// attempt, before the runner heard the 55P03 (#10381). After the runner has the 55P03 the first CALL is over, so a Lock wait seen then is the retry.</summary>
    private static async Task CutAroundAConcurrentRefreshAsync(
        NpgsqlConnection connection, string connectionString, ListLogger logger, TimeSpan budget, string lockTimeout, bool cutInTheRetry, TimeSpan cutAt)
    {
        var clockTicks = 0L;
        var clockReads = 0;
        var read55P03 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var blocker = new NpgsqlConnection(connectionString);
        await blocker.OpenAsync();
        await using var watcher = new NpgsqlConnection(connectionString);
        await watcher.OpenAsync();
        var refillPid = connection.ProcessID;
        using var cut = new CancellationTokenSource();
        NpgsqlTransaction? hold = null;
        Task? watch = null;
        var slices = 0;
        await ExecuteAsync(connection, $"SET lock_timeout = '{lockTimeout}'");
        try
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => TimescaleSupport.RefillRebuiltRollupsAsync(
                connection, logger, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, budget, cut.Token, new RebuiltRollupRefillWarnings(),
                clock: () =>
                {
                    if (Interlocked.Increment(ref clockReads) == 2)
                    {
                        read55P03.TrySetResult();
                    }

                    return TimeSpan.FromTicks(Interlocked.Read(ref clockTicks));
                },
                beforeSlice: (_, _, _) =>
                {
                    slices++;
                    Interlocked.Exchange(ref clockReads, 0);
                    hold = blocker.BeginTransaction();
                    using var lockRaw = new NpgsqlCommand($"LOCK TABLE collect.{Raw} IN ACCESS EXCLUSIVE MODE", blocker, hold);
                    lockRaw.ExecuteNonQuery();
                    watch = Task.Run(async () =>
                    {
                        await WaitForTheCallAsync(watcher, refillPid, waiting: true);
                        if (cutInTheRetry)
                        {
                            await read55P03.Task.WaitAsync(TimeSpan.FromSeconds(60));
                            await WaitForTheCallAsync(watcher, refillPid, waiting: true);
                        }
                        else
                        {
                            await read55P03.Task.WaitAsync(TimeSpan.FromSeconds(60));
                        }

                        Interlocked.Exchange(ref clockTicks, cutAt.Ticks);
                        await cut.CancelAsync();
                    });
                }));
            Assert.Equal(1, slices);
            Assert.NotNull(watch);
            await watch;
        }
        finally
        {
            if (hold is not null)
            {
                await hold.RollbackAsync();
            }

            await ExecuteAsync(connection, "RESET lock_timeout");
        }
    }

    /// <summary>The rows the refill's probe reads for <paramref name="target"/>: both its statements, each restated as EXPLAIN in the
    /// probe's own transaction just before it runs (<see cref="TimescaleSupport.RebuiltRollupRefillProbeAsync"/>, the sample's start
    /// bound), counted by <see cref="RowsRead"/> over its plan, run.</summary>
    private static async Task<long> ProbeRowsReadAsync(NpgsqlConnection connection, RollupBackfillTarget target)
    {
        long read = 0;
        await TimescaleSupport.RebuiltRollupRefillProbeAsync(connection, target, default, async (statement, token) =>
        {
            using var explain = Restated(statement, "EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF, COSTS OFF) ");
            using var plan = JsonDocument.Parse((string)(await explain.ExecuteScalarAsync(token))!);
            read += RowsRead(plan.RootElement[0].GetProperty("Plan"));
        });
        return read;
    }

    /// <summary><paramref name="statement"/> with <paramref name="prefix"/> before its text, its parameters, on its connection and in its
    /// transaction, so it is planned in the state the refill plans it in.</summary>
    private static NpgsqlCommand Restated(NpgsqlCommand statement, string prefix)
    {
        var restated = new NpgsqlCommand(prefix + statement.CommandText, statement.Connection, statement.Transaction) { CommandTimeout = SetupTimeoutSeconds };
        foreach (NpgsqlParameter parameter in statement.Parameters)
        {
            restated.Parameters.Add(parameter.Clone());
        }

        return restated;
    }

    /// <summary>Every relation a plan node names, the node and the nodes under it.</summary>
    private static void RelationsNamed(JsonElement node, HashSet<string> names)
    {
        if (node.TryGetProperty("Relation Name", out var name))
        {
            names.Add(name.GetString()!);
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                RelationsNamed(child, names);
            }
        }
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, NpgsqlTransaction? transaction = null)
    {
        using var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = SetupTimeoutSeconds };
        return await command.ExecuteScalarAsync();
    }

    /// <summary>The names of <paramref name="hypertable"/>'s chunks, every one or (with <paramref name="olderThan"/>) only those wholly
    /// below that instant.</summary>
    private static async Task<HashSet<string>> ChunkNamesAsync(NpgsqlConnection connection, string hypertable, DateTime? olderThan = null)
    {
        var older = olderThan is DateTime t ? ", older_than => '" + t.ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture) + "'::timestamp" : "";
        var names = new HashSet<string>(StringComparer.Ordinal);
        using var read = new NpgsqlCommand($"SELECT c.relname::text FROM show_chunks('{hypertable}'{older}) AS s(chunk) JOIN pg_class AS c ON c.oid = s.chunk", connection)
        {
            CommandTimeout = SetupTimeoutSeconds,
        };
        await using var reader = await read.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            names.Add(reader.GetString(0));
        }

        return names;
    }

    /// <summary>The rows the plan's scans read: each leaf node's rows over its loops, plus what its filter removed. Inner nodes are not
    /// counted, so a row passing up through an append or a subquery is read once, whatever plan shape the host's planner picks.</summary>
    private static long RowsRead(JsonElement node)
    {
        if (node.TryGetProperty("Plans", out var children))
        {
            long read = 0;
            foreach (var child in children.EnumerateArray())
            {
                read += RowsRead(child);
            }

            return read;
        }

        var loops = node.GetProperty("Actual Loops").GetDouble();
        var removed = node.TryGetProperty("Rows Removed by Filter", out var filtered) ? filtered.GetDouble() : 0;
        return (long)Math.Ceiling((node.GetProperty("Actual Rows").GetDouble() + removed) * loops);
    }

    /// <summary>The refill's own estimate for <paramref name="view"/>: its probe and the verb's plan.</summary>
    private static async Task<long> EstimateAsync(NpgsqlConnection connection, string view)
    {
        var target = RollupBackfill.Targets.Single(t => t.View == view);
        var probe = await TimescaleSupport.RebuiltRollupRefillProbeAsync(connection, target, default);
        var raw = await RollupBackfill.RawBytesAsync(connection, target.RawTable, default);
        var plan = RollupBackfill.Plan(view, probe.SourceOldestUtc, probe.CoverageOldestUtc, probe.MaterializedBuckets, probe.MaterializedBytes, raw, target.BucketWidth);
        Assert.False(plan.IsComplete, $"{view} must still have a plan to refill");
        return plan.EstimatedBytes;
    }

    /// <summary>Every hour raw holds is a bucket of each hourly-grain rollup in the rebuilt chain, bucket by bucket.</summary>
    private static async Task AssertEveryRawHourHeldAsync(NpgsqlConnection connection)
    {
        var rawHours = (await DistinctAsync(connection, $"SELECT DISTINCT date_trunc('hour', collection_time) FROM collect.{Raw}")).ToHashSet();
        Assert.Equal(RawHours, rawHours.Count);
        var chain = RebuiltChain();
        foreach (var target in RollupBackfill.Targets.Where(t => chain.Contains(t.View) && t.BucketWidth == TimeSpan.FromHours(1)))
        {
            var held = (await DistinctAsync(connection, $"SELECT DISTINCT bucket FROM collect.{target.View}")).ToHashSet();
            var missing = rawHours.Where(h => !held.Contains(h)).OrderBy(h => h).ToList();
            Assert.True(missing.Count == 0,
                $"{target.View} must hold every hour raw holds; it misses {missing.Count} of {rawHours.Count}: {string.Join(", ", missing.Take(12).Select(h => h.ToString("yyyy-MM-dd HH:mm", System.Globalization.CultureInfo.InvariantCulture)))}");
        }
    }

    private static async Task<List<DateTime>> DistinctAsync(NpgsqlConnection connection, string sql)
    {
        var values = new List<DateTime>();
        await using var read = new NpgsqlCommand(sql, connection) { CommandTimeout = SetupTimeoutSeconds };
        await using var reader = await read.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            values.Add(reader.GetDateTime(0));
        }

        return values;
    }

    /// <summary>Keeps every WARNING the refill logs, formatted.</summary>
    private sealed class ListLogger : Microsoft.Extensions.Logging.ILogger
    {
        private readonly List<string> _warnings = new();

        public IReadOnlyList<string> Warnings
        {
            get
            {
                lock (_warnings)
                {
                    return _warnings.ToList();
                }
            }
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => true;

        public void Log<TState>(Microsoft.Extensions.Logging.LogLevel logLevel, Microsoft.Extensions.Logging.EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel == Microsoft.Extensions.Logging.LogLevel.Warning)
            {
                lock (_warnings)
                {
                    _warnings.Add(formatter(state, exception));
                }
            }
            else if (logLevel == Microsoft.Extensions.Logging.LogLevel.Information)
            {
                lock (_informations)
                {
                    _informations.Add(formatter(state, exception));
                }
            }
        }

        private readonly List<string> _informations = new();

        public IReadOnlyList<string> Informations
        {
            get
            {
                lock (_informations)
                {
                    return _informations.ToList();
                }
            }
        }
    }

    [Fact]
    public async Task DroppedIntervalHourly_TheSweepRebuilds_ThePassesRefillEveryDayRawHolds()
    {
        await RunAsync(async (connection, _) =>
        {
            var now = await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);

            var marked = await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default);
            Assert.True(marked.SetEquals(RebuiltChain()),
                $"the sweep must mark the dropped hourly and every rollup on it; marked [{string.Join(", ", marked.OrderBy(v => v))}], expected [{string.Join(", ", RebuiltChain().OrderBy(v => v))}]");

            var passes = await RunPassesAsync(connection, TimescaleSupport.RebuiltRollupRefillSlicesPerPass);
            Assert.True(passes <= MaxPasses, $"the refill must finish within {MaxPasses} passes");

            await AssertEveryRawDayHeldAsync(connection, now);
            Assert.Empty(await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));
        });
    }

    [Fact]
    public async Task ARefillCutOffAfterOneSlice_ResumesOnTheNextPass_AndFinishes()
    {
        await RunAsync(async (connection, _) =>
        {
            var now = await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);

            /* A pass whose slice cap is one: it refreshes the top slice of the hourly and leaves every marker. */
            var first = await TimescaleSupport.RefillRebuiltRollupsAsync(connection, null, maxSlices: 1, Plenty, Budget, default);
            Assert.Equal(1, first.SlicesRun);
            Assert.Equal(0, first.Completed);
            Assert.True((await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default)).SetEquals(RebuiltChain()),
                "a pass cut at its slice cap must leave every marker");

            /* A pass cut by its budget right after its first slice: the hook cancels the pass's token. */
            using (var budget = new CancellationTokenSource())
            {
                var slices = 0;
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => TimescaleSupport.RefillRebuiltRollupsAsync(
                    connection, null, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, budget.Token,
                    afterSlice: (_, _, _) =>
                    {
                        slices++;
                        budget.Cancel();
                    }));
                Assert.Equal(1, slices);
            }

            Assert.True((await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default)).SetEquals(RebuiltChain()),
                "a pass cut by its budget must leave every marker");

            await RunPassesAsync(connection, TimescaleSupport.RebuiltRollupRefillSlicesPerPass);
            await AssertEveryRawDayHeldAsync(connection, now);
            Assert.Empty(await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));
        });
    }

    [Fact]
    public async Task ARebuildOverAnEmptyRaw_WritesNoMarker()
    {
        await RunAsync(async (connection, _) =>
        {
            await DropAndSweepAsync(connection);
            Assert.Empty(await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));
        });
    }

    [Fact]
    public async Task AfterTheOperatorVerbRefilled_TheNextPass_RunsNoSlice_AndClearsTheMarkers()
    {
        await RunAsync(async (connection, connectionString) =>
        {
            var now = await SeedRawAsync(connection);
            await DropAndSweepAsync(connection);

            var configPath = Path.Combine(Path.GetTempPath(), $"darling-10320-{Guid.NewGuid():N}.json");
            await File.WriteAllTextAsync(
                configPath,
                $$"""{"postgres":{"managed":false,"connectionString":{{System.Text.Json.JsonSerializer.Serialize(connectionString)}}},"servers":[]}""");
            try
            {
                var output = new StringWriter();
                var error = new StringWriter();
                var exit = await DarlingCliCommands.BackfillRollupsAsync(configPath, dryRun: false, output, error, default, freeSpaceBytes: 200L * 1024 * 1024 * 1024);
                Assert.True(exit == 0, $"the verb reported failure.\nSTDOUT:\n{output}\nSTDERR:\n{error}");
            }
            finally
            {
                if (File.Exists(configPath))
                {
                    File.Delete(configPath);
                }
            }

            var slices = new List<string>();
            var pass = await TimescaleSupport.RefillRebuiltRollupsAsync(
                connection, null, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default,
                afterSlice: (view, from, to) => slices.Add($"{view} [{from:O}, {to:O})"));
            Assert.True(slices.Count == 0, $"the refill must refresh nothing the verb already filled; it ran {string.Join("; ", slices)}");
            Assert.Equal(RebuiltChain().Count, pass.Completed);
            Assert.Empty(await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));
            await AssertEveryRawDayHeldAsync(connection, now);
        });
    }

    /// <summary>The dropped hourly and every backfill target whose source chain reaches it.</summary>
    private static HashSet<string> RebuiltChain()
    {
        var chain = new HashSet<string>(StringComparer.Ordinal) { Dropped };
        foreach (var target in RollupBackfill.Targets)
        {
            var source = target.Source;
            for (var hop = 0; hop < TimescaleSupport.RollupViews.Length; hop++)
            {
                if (chain.Contains(source))
                {
                    chain.Add(target.View);
                    break;
                }

                var current = source;
                var parent = Array.FindIndex(TimescaleSupport.RollupViews, r => string.Equals(r.View, current, StringComparison.Ordinal));
                if (parent < 0)
                {
                    break;
                }

                source = TimescaleSupport.RollupViews[parent].Source;
            }
        }

        return chain;
    }

    /// <summary>Only the refill, pass after pass, until no marker is left. Returns the passes it took.</summary>
    private static async Task<int> RunPassesAsync(NpgsqlConnection connection, int slicesPerPass)
    {
        for (var pass = 1; pass <= MaxPasses; pass++)
        {
            var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(connection, null, slicesPerPass, Plenty, Budget, default);
            Assert.Equal(0, summary.Failures);
            if (summary.MarkersLeft == 0)
            {
                return pass;
            }
        }

        Assert.Fail($"the refill still had markers after {MaxPasses} passes: {string.Join(", ", await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default))}");
        return MaxPasses;
    }

    /// <summary>Every day raw holds before today's (the open day is the refresh policy's) is held by the rebuilt hourly and by
    /// each rollup on it.</summary>
    private static async Task AssertEveryRawDayHeldAsync(NpgsqlConnection connection, DateTime now, string? except = null)
    {
        var today = now.Date;
        var rawDays = (await DaysAsync(connection, Raw, "collection_time")).Where(d => d < today && d >= now.AddHours(-RawHours).Date).ToHashSet();
        Assert.True(rawDays.Count >= 9, $"raw must hold at least nine whole days before today; it holds {rawDays.Count}");

        foreach (var view in RebuiltChain().Where(v => v != except).OrderBy(v => v, StringComparer.Ordinal))
        {
            var held = (await DaysAsync(connection, view, "bucket")).ToHashSet();
            var missing = rawDays.Where(d => !held.Contains(d)).OrderBy(d => d).ToList();
            Assert.True(missing.Count == 0,
                $"{view} must hold every day raw holds; it misses {missing.Count} of {rawDays.Count}: {string.Join(", ", missing.Select(d => d.ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture)))}");
        }
    }

    private static async Task<List<DateTime>> DaysAsync(NpgsqlConnection connection, string relation, string column)
    {
        var days = new List<DateTime>();
        await using var read = new NpgsqlCommand($"SELECT DISTINCT date_trunc('day', {column}) FROM collect.{relation}", connection) { CommandTimeout = SetupTimeoutSeconds };
        await using var reader = await read.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            days.Add(reader.GetDateTime(0));
        }

        return days;
    }

    /// <summary>The issue's drop: the interval hourly and every rollup on it, deepest first (TimescaleDB refuses a CASCADE through a
    /// continuous aggregate that has another one on it), then the ensure sweep the next start runs.</summary>
    private static async Task DropAndSweepAsync(NpgsqlConnection connection)
    {
        var chain = RebuiltChain();
        foreach (var view in RollupBackfill.Targets.Select(t => t.View).Where(chain.Contains).Reverse())
        {
            await ExecuteAsync(connection, $"DROP MATERIALIZED VIEW collect.{view} CASCADE");
        }

        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, default);
        Assert.True(await RollupBackfill.ReadCoverageFloorAsync(connection, Dropped, default) is null,
            "the sweep must rebuild the dropped hourly WITH NO DATA");
    }

    /// <summary>One raw row an hour over <see cref="RawHours"/> hours. Returns the hour-aligned "now" the rows were placed against:
    /// <see cref="LiveClock.AnchoredEndNotAfterNow"/>, which the product's own clock has passed. The refill plans an empty rollup up to
    /// the service's clock, so a row seeded after it (a test clock pinned ahead of the real one) is the refresh policy's live edge, never
    /// the refill's. The anchor is the same hour of the day at any clock, so the slices land on the same buckets every run.</summary>
    private static async Task<DateTime> SeedRawAsync(NpgsqlConnection connection)
    {
        var now = LiveClock.AnchoredEndNotAfterNow();
        await SeedRawHoursAsync(connection, now, 1, RawHours);
        return now;
    }

    /// <summary>One raw row an hour, <paramref name="hours"/> of them, the newest <paramref name="firstHour"/> hours before <paramref name="now"/>.</summary>
    private static async Task SeedRawHoursAsync(NpgsqlConnection connection, DateTime now, int firstHour, int hours)
    {
        await using var seed = new NpgsqlCommand($@"
INSERT INTO collect.{Raw}
    (collection_id, collection_time, server_id, server_name, database_name, module_name, query_hash,
     query_id, plan_id, execution_type_desc, replica_role,
     runtime_stats_interval_id, interval_start_time_utc, first_execution_time,
     execution_count, avg_duration_us, avg_cpu_time_us, max_duration_us, max_cpu_time_us)
SELECT
    n, $1::timestamp - (n * INTERVAL '1 hour'), 1, 'SQL01', 'RefillDb', 'dbo.RefillProc', '0xABCD',
    7, 9, 'Regular', 'PRIMARY',
    100000 - n, $1::timestamp - (n * INTERVAL '1 hour'), $1::timestamp - (n * INTERVAL '1 hour'),
    10, 1000, 500, 900, 400
FROM generate_series($3, $3 + $2 - 1) AS n", connection) { CommandTimeout = SetupTimeoutSeconds };
        seed.Parameters.AddWithValue(DateTime.SpecifyKind(now, DateTimeKind.Unspecified));
        seed.Parameters.AddWithValue(hours);
        seed.Parameters.AddWithValue(firstHour);
        await seed.ExecuteNonQueryAsync();
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = SetupTimeoutSeconds };
        await command.ExecuteNonQueryAsync();
    }

    private static async Task RunAsync(Func<NpgsqlConnection, string, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10320 rebuilt rollup refill tests.");

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, default, emptyStore: true);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync();
            await PgMigrations.MigrateAsync(connection, default);

            var enabled = await TimescaleSupport.TryEnableAsync(connection, null, default);
            Assert.SkipWhen(!enabled, "The live #10320 rebuilt rollup refill tests need TimescaleDB.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, default);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, default);
            await TimescaleSupport.EnsureMaterializationChunkIntervalAsync(connection, null, default);
            await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()");

            /* A fresh store's sweep runs over an empty raw table, so it marks nothing. */
            Assert.Empty(await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));

            await body(connection, scratch.ConnectionString);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }
}
