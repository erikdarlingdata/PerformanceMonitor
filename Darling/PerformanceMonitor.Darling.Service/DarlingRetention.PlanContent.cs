/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service;

public static partial class DarlingRetention
{
    /// <summary>What <see cref="RunRoutedStampGcAsync"/> did: the stamps it deleted, whether the pass emptied what was due, and whether it failed.</summary>
    /// <param name="Deleted">The stamps deleted.</param>
    /// <param name="Finished">True when the last batch returned fewer stamps than its cap. False when the pass stopped on a full
    /// batch (its wall budget, or a batch limit) or failed. The partition expiry step waits for it (#11516).</param>
    /// <param name="Failed">True when a batch failed. The stamps of earlier batches stay deleted.</param>
    internal readonly record struct RoutedStampGcResult(int Deleted, bool Finished, bool Failed);

    /// <summary>The name the retention pass's wall budget and logs give the routed stamp GC (the statement after the plan dimension's legacy GC).</summary>
    internal const string RoutedStampGcName = "collect.query_plan_dim_seen (routed)";

    /// <summary>
    /// The routed stamp GC of the plan dimension (#11516): runs <see cref="PayloadDimensions.RoutedStampDeleteSql"/> in keyset
    /// batches of <paramref name="cap"/> stamps behind <paramref name="cutoff"/>. A batch that passes the command timeout is retried
    /// at half its cap from the same cursor. <paramref name="maxBatches"/> is a test seam that stops the drain after that many
    /// batches. Otherwise the wall budget of <paramref name="pacer"/> bounds the pass.
    /// </summary>
    internal static async Task<RoutedStampGcResult> RunRoutedStampGcAsync(
        NpgsqlDataSource postgres,
        DateTime cutoff,
        ILogger? logger,
        CancellationToken cancellationToken,
        RetentionWalPacer? pacer = null,
        int cap = PlanDimDeleteRowCap,
        int maxBatches = int.MaxValue)
    {
        const string name = RoutedStampGcName;
        if (pacer?.Yield is { } yieldGate && yieldGate.SkipTableOnBudget(name))
        {
            return new RoutedStampGcResult(0, false, false);
        }

        var deleted = 0;
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
            DateTime? cursor = null;
            var batches = 0;
            var lastRows = 0;
            var lastCap = 0;
            var drained = await DrainBatchesAsync(
                async ct =>
                {
                    if (batches >= maxBatches)
                    {
                        return (0, cap, 0L);
                    }

                    var walBefore = pacer is null ? null : await pacer.ReadWalPositionAsync(connection, ct);
                    var (rows, usedCap, _) = await RunPlanDimBatchAsync(
                        async (attemptCap, attemptCt) =>
                        {
                            batches++;
                            var (affected, maxDeleted) = await ExecuteCursoredBatchAsync(
                                connection, PayloadDimensionSeen.TableName(PayloadDimensions.QueryPlanDimTable), PayloadDimensions.LastSeenColumn,
                                attemptCap, cutoff, cursor, attemptCt,
                                (batchCap, hasCursor) => PayloadDimensions.RoutedStampDeleteSql(batchCap, hasCursor));
                            deleted += affected;
                            if (maxDeleted is not null)
                            {
                                cursor = maxDeleted;
                            }

                            return affected;
                        },
                        cap,
                        Math.Min(PlanDimDeleteRowFloor, cap),
                        name,
                        ct,
                        logger);
                    lastRows = rows;
                    lastCap = usedCap;
                    var walBytes = pacer is null ? 0 : await pacer.WalWrittenSinceAsync(connection, walBefore, ct);
                    return (rows, usedCap, walBytes);
                },
                pacer,
                cancellationToken);

            pacer?.Yield?.FinishTable(name, drained);
            var finished = lastCap > 0 && lastRows < lastCap;
            return new RoutedStampGcResult(drained, finished, false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "Retention purge failed for {Table} after removing {Rows} row(s): {Failure}",
                name, deleted, DescribePurgeFailure(ex));
            return new RoutedStampGcResult(deleted, false, true);
        }
    }

    /// <summary>What <see cref="RunPlanContentLifecycleAsync"/> did: the expiry's result, the stamps the sweep deleted (null when it did not run), and whether a step failed.</summary>
    internal readonly record struct PlanContentLifecycleResult(
        PlanContentPartitions.ExpiryResult Expiry, int? DanglingDeleted, bool Failed);

    /// <summary>
    /// The plan content lifecycle of the retention pass (#11516), after <see cref="RunRoutedStampGcAsync"/>: the gated partition
    /// expiry (<see cref="PlanContentPartitions.ExpireAsync"/>, which keeps every partition while the routed GC did not finish,
    /// except one two or more days behind the edge), then, once a day after the DROPs, the dangling-stamp sweep. Counts go to the
    /// self-alerts through <see cref="PlanContentLifecycleReadings"/>. A failure is logged and reported, never thrown.
    /// </summary>
    internal static async Task<PlanContentLifecycleResult> RunPlanContentLifecycleAsync(
        NpgsqlDataSource postgres,
        DateTime utcNow,
        int planContentRetentionDays,
        RoutedStampGcResult routed,
        ILogger? logger,
        CancellationToken cancellationToken,
        PlanContentPartitions.DanglingStampSweepGate? sweepGate = null,
        TimeSpan? dropLockTimeout = null,
        Func<DateOnly, Task>? beforeDrop = null)
    {
        var gate = sweepGate ?? PlanContentPartitions.SweepGate;
        var expiry = default(PlanContentPartitions.ExpiryResult);
        int? dangling = null;
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
            expiry = await PlanContentPartitions.ExpireAsync(
                connection, utcNow, planContentRetentionDays, routed.Finished && !routed.Failed, logger, cancellationToken, dropLockTimeout, beforeDrop);
            /* A walk that stopped on a lock timeout counted only the days before the one that timed out, so its held count is partial and
               is not published: the last complete reading, and the alert that reads it, stand until a full walk replaces it. */
            if (!expiry.RetryLater)
            {
                PlanContentLifecycleReadings.NoteExpiryHeld(expiry.Held);
                if (expiry.Held > 0)
                {
                    logger?.LogWarning(
                        "Plan content expiry held {Held} partition(s) past their edge: the routed stamp GC did not finish. Each is expired anyway once it is {Days} days behind the edge.",
                        expiry.Held, PlanContentPartitions.HeldPassOverrideDays);
                }
            }

            if (!expiry.RetryLater && gate.IsDue())
            {
                dangling = await PlanContentPartitions.SweepDanglingStampsAsync(connection, logger, cancellationToken);
                gate.MarkRan();
                PlanContentLifecycleReadings.NoteDanglingDeleted(dangling.Value);
            }

            return new PlanContentLifecycleResult(expiry, dangling, false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning("Plan content lifecycle failed: {Failure}", DescribePurgeFailure(ex));
            return new PlanContentLifecycleResult(expiry, dangling, true);
        }
    }

    /// <summary>
    /// Repeatedly runs <paramref name="executeBatch"/> (one capped batched-DELETE, returning its rows and the cap it used) and sums
    /// the rows, stopping when a batch clears fewer rows than its own cap.
    /// <para>The cap is read back from each execution (#4130): the plan-dim purge resizes its cap between batches, so a full take
    /// at a smaller cap must not be compared against the starting cap, which would stop the drain early.</para>
    /// </summary>
    internal static Task<int> DrainBatchesAsync(
        Func<CancellationToken, Task<(int Deleted, int Cap)>> executeBatch, CancellationToken cancellationToken)
    {
        return DrainBatchesAsync(
            async ct =>
            {
                var (deleted, cap) = await executeBatch(ct);
                return (deleted, cap, 0L);
            },
            pacer: null,
            cancellationToken);
    }

    /// <summary>
    /// The drain loop with pacing (#4823): the executor also reports the batch's WAL, and <paramref name="pacer"/> waits after every
    /// batch, the last of a table included, so a table's final debt is paid before the next table writes. A null pacer never waits.
    /// <para>#5592: with a <see cref="RetentionCollectionYield"/> on the pacer, every batch waits for collection before it runs and
    /// pauses for its own run time after it, and a pass whose wall budget is spent stops at the batch boundary. The pause comes
    /// before the WAL wait because the WAL bucket refills by elapsed time, so the two overlap.</para>
    /// </summary>
    internal static async Task<int> DrainBatchesAsync(
        Func<CancellationToken, Task<(int Deleted, int Cap, long WalBytes)>> executeBatch,
        RetentionWalPacer? pacer,
        CancellationToken cancellationToken)
    {
        var totalDeleted = 0;
        var yield = pacer?.Yield;
        while (true)
        {
            var batchStarted = 0.0;
            if (yield is not null)
            {
                if (!await yield.BeforeBatchAsync(cancellationToken))
                {
                    yield.NoteBudgetStop();
                    break;
                }

                batchStarted = yield.NowSeconds;
            }

            int deleted, cap;
            long walBytes;
            try
            {
                (deleted, cap, walBytes) = await executeBatch(cancellationToken);
            }
            catch (Exception) when (yield is not null && !cancellationToken.IsCancellationRequested)
            {
                /* #5595: a batch that throws (a timeout under heavy I/O) was the heaviest one of all. Give the pause
                   its turn before the error reaches the caller, whose next table would otherwise start at once. */
                await yield.AfterBatchAsync(batchStarted, cancellationToken);
                throw;
            }

            totalDeleted += deleted;

            if (yield is not null)
            {
                await yield.AfterBatchAsync(batchStarted, cancellationToken);
            }

            if (pacer is not null)
            {
                await pacer.AfterBatchAsync(walBytes, cancellationToken);
            }

            if (deleted < cap)
            {
                break;
            }
        }

        return totalDeleted;
    }

    /// <summary>
    /// Floor for the plan dimension's adaptive batch cap (#4130): a batch that still times out at it fails the table for the day.
    /// This many rows are far inside <see cref="DeleteTimeoutSeconds"/>, so a table that cannot clear it is not a batch-sizing problem.
    /// </summary>
    internal const int PlanDimDeleteRowFloor = 1_000;

    /// <summary>
    /// What the plan-dim adaptive sizing (#4130) aims each batch's duration at: well inside <see cref="DeleteTimeoutSeconds"/>, and
    /// short enough that a timed-out batch's retry at half cap converges in a couple of rounds.
    /// </summary>
    internal const double PlanDimBatchTargetSeconds = 60;

    /// <summary>
    /// The plan-dim purge's next batch cap (#4130): a batch slower than <see cref="PlanDimBatchTargetSeconds"/> halves (floored at
    /// <paramref name="floorCap"/>), one faster than half that target doubles (ceilinged at <paramref name="ceilingCap"/>), and one
    /// in between holds. Nothing persists between runs, because throughput depends on that night's load.
    /// <para>#4823: the next cap is also at most <c>lastCap * walTargetBytes / lastBatchWalBytes</c>, where
    /// <paramref name="walTargetBytes"/> is 30 s of the pacer's rate (<paramref name="lastBatchWalBytes"/>). Zero for either
    /// leaves the time rule alone.</para>
    /// </summary>
    internal static int NextPlanDimBatchCap(
        int lastCap, double lastBatchSeconds, int floorCap, int ceilingCap,
        long lastBatchWalBytes = 0, long walTargetBytes = 0)
    {
        int timeCap;
        if (lastBatchSeconds > PlanDimBatchTargetSeconds)
        {
            timeCap = Math.Clamp(lastCap / 2, floorCap, ceilingCap);
        }
        else if (lastBatchSeconds < PlanDimBatchTargetSeconds / 2.0)
        {
            timeCap = Math.Clamp(lastCap * 2, floorCap, ceilingCap);
        }
        else
        {
            timeCap = Math.Clamp(lastCap, floorCap, ceilingCap);
        }

        /* #4823: one statement's WAL cannot be paced from inside it, so the batch size bounds the burst the
           checkpoint sees. A batch that wrote WAL scales the cap to what would have written exactly the
           target (the pacer's rate times RetentionWalPacer.BatchTargetSeconds), so a batch over the target
           shrinks the next one in proportion and a batch under it can grow only up to the target. The time
           rule above still applies; the smaller of the two wins. No measured WAL (an unpaced run, or a
           batch that wrote none) leaves the time rule alone. */
        if (lastBatchWalBytes > 0 && walTargetBytes > 0)
        {
            var walCap = (int)Math.Clamp(lastCap * (double)walTargetBytes / lastBatchWalBytes, floorCap, ceilingCap);
            return Math.Min(timeCap, walCap);
        }

        return timeCap;
    }

    /// <summary>
    /// True when <paramref name="exception"/> is the plan-dim batch's own command timeout expiring (#4130), not a shutdown cancel or
    /// another fault. Two arms: a <see cref="NpgsqlException"/> wrapping a <see cref="TimeoutException"/> (Npgsql gave up on the
    /// socket read first), and a <see cref="PostgresException"/> at SQLSTATE 57014 when the server's cancel acknowledgement arrives
    /// first. The second counts only when <paramref name="cancellationToken"/> was not the reason: a shutdown cancels the same
    /// statement the same way and must propagate. An <see cref="OperationCanceledException"/> is never a timeout here.
    /// </summary>
    internal static bool IsPlanDimBatchTimeout(Exception exception, CancellationToken cancellationToken)
    {
        if (exception is OperationCanceledException)
        {
            return false;
        }

        if (exception is NpgsqlException { InnerException: TimeoutException })
        {
            return true;
        }

        return exception is PostgresException { SqlState: CollectorFaultCancelOrigin.QueryCanceled }
            && !cancellationToken.IsCancellationRequested;
    }

    /// <summary>
    /// Outer type and message plus the inner exception's (#4130): Npgsql's wrapper message for a command-timeout read abort looks
    /// like a dropped connection, and the inner <see cref="TimeoutException"/> says what happened.
    /// </summary>
    private static string DescribePurgeFailure(Exception ex)
    {
        var description = $"{ex.GetType().Name}: {ex.Message}";
        return ex.InnerException is { } inner
            ? $"{description} ({inner.GetType().Name}: {inner.Message})"
            : description;
    }

    /// <summary>
    /// One row-capped purge batch (#4130, #5569): runs <paramref name="executeAttempt"/> at <paramref name="cap"/>, and on a command
    /// timeout (<see cref="IsPlanDimBatchTimeout"/>) retries the same slice at half the cap, floored at <paramref name="floorCap"/>.
    /// A batch that still times out at the floor propagates, and <see cref="PurgeOneAsync"/> fails the table.
    /// <paramref name="tableName"/> labels the timeout warning.
    /// <para>Returns the cap and elapsed time of the successful attempt only, or one slow stretch would shrink the next batch twice.</para>
    /// </summary>
    internal static async Task<(int Deleted, int Cap, TimeSpan Elapsed)> RunPlanDimBatchAsync(
        Func<int, CancellationToken, Task<int>> executeAttempt,
        int cap,
        int floorCap,
        string tableName,
        CancellationToken cancellationToken,
        ILogger? logger = null)
    {
        while (true)
        {
            var stopwatch = Stopwatch.StartNew();
            try
            {
                var rows = await executeAttempt(cap, cancellationToken);
                return (rows, cap, stopwatch.Elapsed);
            }
            catch (Exception ex) when (cap > floorCap && IsPlanDimBatchTimeout(ex, cancellationToken))
            {
                var retryCap = Math.Max(floorCap, cap / 2);
                logger?.LogWarning(
                    "Purge batch of {Table} at cap {Cap} hit the command timeout after {Elapsed:F0}s ({Failure}); retrying at {RetryCap}",
                    tableName, cap, stopwatch.Elapsed.TotalSeconds, DescribePurgeFailure(ex), retryCap);
                cap = retryCap;
            }
        }
    }
}
