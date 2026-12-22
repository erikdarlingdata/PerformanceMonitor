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
/// The once-only re-attempt policy for a collector's store write (#3099). Once, not a loop: the next cycle is the second retry,
/// and the immediate one saves a sample on collectors with no <c>WatermarkColumn</c>. A cancelled token suppresses it, in the
/// filter, so a write failing during a stop still reports its own fault.
/// </summary>
internal static class StoreWriteReattempt
{
    /// <summary>
    /// Both must hold: a transport fault (a <see cref="Npgsql.PostgresException"/> would answer the same again), and the COPY's start
    /// phase (#3095, <see cref="StoreCopyPhase.Start"/>), where no row started and no <c>CollectorDeltaCalculator</c> baseline moved.
    /// Once the row loop begins, a re-run could duplicate the batch and commit a fabricated zero delta.
    /// <para><see cref="DarlingCollectorRunner"/>'s COPY block stamps the phase (pinned by
    /// <c>TheCopyWriteStampsTheStartPhaseUntilBeginReturns</c>): widening that <c>try</c> changes what this authorises.
    /// <see cref="StoreCopyPhase.Unknown"/> declines, including the flush and commit after the COPY (#1767).</para>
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
