/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// What one store write did (#3099). One value rather than a row count plus an out-parameter, so a caller
/// cannot take the rows and drop the fact that they arrived on the second try — which is the whole signal.
/// </summary>
internal readonly record struct StoreWriteOutcome(int RowsWritten, bool Reattempted);

/// <summary>
/// The once-only re-attempt policy for a collector's store write (#3099), a pure function of two attempt delegates: the host supplies
/// the COPY, this decides whether a failure gets a second one.
/// <para>Once, not a loop: the next scheduled cycle is the second retry. The immediate re-attempt saves the sample that would otherwise be
/// lost on collectors whose <c>WatermarkColumn</c> is the base <c>null</c>.</para>
/// <para>Both attempts run on the caller's token, and a cancelled token suppresses the re-attempt, so one cannot outlive an orderly stop
/// while holding a sweep permit and a store connection. The suppression is in the filter, so a write that fails during a stop still
/// reports its own transport fault.</para>
/// </summary>
internal static class StoreWriteReattempt
{
    /// <summary>
    /// Whether re-running the batch is sound. Both must hold.
    /// <para>A transport fault (<see cref="PostgresTransportFault.IsTransportFault"/>) means the connection failed rather than the backend
    /// replying. A <see cref="Npgsql.PostgresException"/> in the chain would get an identical answer again.</para>
    /// <para>The COPY's start phase (#3095, <see cref="StoreCopyPhase.Start"/>) means <c>BeginBinaryImportAsync</c> itself faulted, so no row
    /// started and no <c>CollectorDeltaCalculator</c> baseline moved. Once the row loop begins, a re-run could duplicate the batch and commit a
    /// fabricated zero delta, which reads as an idle interval and never self-corrects.</para>
    /// <para>The stamping site is <see cref="DarlingCollectorRunner"/>'s COPY block, pinned by <c>TheCopyWriteStampsTheStartPhaseUntilBeginReturns</c>
    /// (no site hard-stamps <c>Start</c>). Widening that <c>try</c> or adding a stamp changes what this gate authorises.</para>
    /// <para><see cref="StoreCopyPhase.Unknown"/> declines (an unstamped exception, and the dimension flush and commit after the COPY, #1767), so a
    /// missing stamp costs a sample instead of authorising a duplicate.</para>
    /// </summary>
    internal static bool IsSafeToReattempt(Exception fault) =>
        PostgresTransportFault.IsTransportFault(fault)
        && CollectorFaultCopyPhase.For(fault) == StoreCopyPhase.Start;

    /// <summary>
    /// Runs <paramref name="write"/>. On a fault <see cref="IsSafeToReattempt"/> accepts, calls <paramref name="onReattempt"/> with the first
    /// exception, then runs <paramref name="rewrite"/> once.
    /// <para>A failure on the second attempt propagates, so a store that refuses writes stays loud. The first exception is not chained onto it:
    /// it already went to <paramref name="onReattempt"/>, and an inner exception would put two faults in one message column.</para>
    /// </summary>
    internal static async Task<StoreWriteOutcome> RunAsync(
        Func<CancellationToken, Task<int>> write,
        Func<CancellationToken, Task<int>> rewrite,
        Action<Exception> onReattempt,
        CancellationToken cancellationToken)
    {
        try
        {
            return new StoreWriteOutcome(await write(cancellationToken), Reattempted: false);
        }
        /* Ahead of the filter rather than relying on it to answer false. A cancellation must never be
           reclassified as a re-attemptable fault, and an arm whose correctness rests on a predicate NOT
           matching is one predicate edit away from re-attempting through a shutdown. */
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception firstAttempt) when (
            !cancellationToken.IsCancellationRequested && IsSafeToReattempt(firstAttempt))
        {
            onReattempt(firstAttempt);
            return new StoreWriteOutcome(await rewrite(cancellationToken), Reattempted: true);
        }
    }
}
