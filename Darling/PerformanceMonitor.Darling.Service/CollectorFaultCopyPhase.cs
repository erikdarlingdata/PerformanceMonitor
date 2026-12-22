/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Which phase of a collector's binary COPY into the store a fault was raised in (#3095).
/// </summary>
internal enum StoreCopyPhase
{
    /// <summary>
    /// No phase recorded: a store-write fault outside the COPY (dimension flush, commit, #1767) or a failed stamp. Zero, so an
    /// unstamped exception reads as this. Never treat it as <see cref="Start"/>: a re-attempt requires <see cref="Start"/>
    /// positively.
    /// </summary>
    Unknown = 0,

    /// <summary>
    /// Raised by <c>BeginBinaryImportAsync</c> itself, which sends the <c>COPY</c> and awaits <c>CopyInResponse</c>. No row was
    /// started and no payload byte sent, so nothing committed and <c>CollectorDeltaCalculator</c>'s baseline has not moved.
    /// <para><see cref="StoreWriteReattempt.IsSafeToReattempt"/> requires this value before re-running a batch, else it could
    /// duplicate or commit a fabricated zero delta. Widening when it is produced (a wider <c>try</c>, a new stamp site,
    /// relabelling <see cref="Data"/>) widens what a retry may do, and the consumer's tests will not catch it.</para>
    /// </summary>
    Start = 1,

    /// <summary>
    /// Raised from the importer being returned through <c>CompleteAsync</c> (bounded by
    /// <c>ServiceCommandDeadlines.CollectionSweepSeconds</c>). Rows may have been sent, the server may have committed, and delta
    /// baselines have advanced.
    /// </summary>
    Data = 2,
}

/// <summary>
/// Carries the <see cref="StoreCopyPhase"/> of a collector store-write fault ON the exception (#3095).
/// <para><c>NpgsqlBinaryImporter.Timeout</c> cannot reach <c>BeginBinaryImportAsync</c> (Npgsql 10.0.3), so
/// <see cref="StoreCopyStartDeadline"/> bounds that through the token. Both phases surface as the same exception text, and the
/// start phase is where a lock wait stalls.</para>
/// <para>It rides in <see cref="Exception.Data"/>, not a wrapper: fault classification and retry predicates key on the
/// exception's type and SQLSTATE (<c>PostgresTargetProvider.Classify</c>, <c>DarlingWorker</c>).</para>
/// <para>A re-attempt requires <c>For(ex) == StoreCopyPhase.Start</c>.</para>
/// <para>Every COPY the service performs stamps a phase: <c>DarlingCollectorRunner.CopyBatchOnceAsync</c> and the AWS-API
/// ingestors (<see cref="Targets.RdsPlanIngestor"/>, <see cref="Targets.RdsCpuIngestor"/>,
/// <see cref="Targets.RdsDeadlockIngestor"/>). <see cref="IsProvenStoreWrite"/> is sound only while that holds.</para>
/// <para>An unstamped or foreign payload reads as <see cref="StoreCopyPhase.Unknown"/>.</para>
/// </summary>
internal static class CollectorFaultCopyPhase
{
    /// <summary>The <see cref="Exception.Data"/> key. Named, so a test asserts the same identity the
    /// producer uses rather than retyping the string and proving only its own transcription.</summary>
    internal const string DataKey = "PerformanceMonitor.FaultedCopyPhase";

    /// <summary>
    /// The message label for <see cref="StoreCopyPhase.Start"/>: the awaited protocol message and that no rows were sent.
    /// </summary>
    /// <remarks>"store-write" leads because these arms also report reads of the monitored server, and the remedy differs by
    /// side.</remarks>
    internal const string StartPhaseLabel =
        "store-write COPY start phase (awaiting CopyInResponse under the collection-sweep store deadline, "
        + "no rows sent)";

    /// <summary>
    /// How <see cref="StoreCopyPhase.Data"/> is named in a message. It names the deadline that bounds it, so the reader can tell
    /// a data-phase failure from the start phase by the budget it ran out of.
    /// </summary>
    /// <remarks>Leads with "store-write" for <see cref="StartPhaseLabel"/>'s reason.</remarks>
    internal const string DataPhaseLabel =
        "store-write COPY data phase (rows in flight under the collection-sweep deadline)";

    /// <summary>
    /// Records <paramref name="phase"/> on <paramref name="exception"/>, best-effort (<see cref="CollectorFaultDatabase.Stamp"/>).
    /// <para>An existing stamp is kept: a wider frame must not relabel <see cref="StoreCopyPhase.Data"/> as
    /// <see cref="StoreCopyPhase.Start"/>, or <see cref="StoreWriteReattempt.IsSafeToReattempt"/> duplicates the write and
    /// zeroes a delta column.</para>
    /// </summary>
    internal static void Stamp(Exception? exception, StoreCopyPhase phase)
    {
        if (exception is null || phase == StoreCopyPhase.Unknown)
        {
            return;
        }

        try
        {
            if (exception.Data[DataKey] is StoreCopyPhase)
            {
                return;
            }

            exception.Data[DataKey] = phase;
        }
        catch
        {
            /* Intentionally empty - see the summary. A read-only or fixed-size Data bag costs the fault its
               phase and nothing else; throwing here would replace a classified fault with an unclassified
               one, which is the opposite of what this exists to do. */
        }
    }

    /// <summary>
    /// The stamped phase, or <see cref="StoreCopyPhase.Unknown"/> when the exception carries none — which
    /// is the normal case for every fault that is not a collector store write.
    /// </summary>
    internal static StoreCopyPhase For(Exception? exception)
    {
        try
        {
            if (exception?.Data[DataKey] is StoreCopyPhase phase)
            {
                return phase;
            }
        }
        catch
        {
            /* Same reasoning as Stamp: fall back rather than fault while reporting a fault. */
        }

        return StoreCopyPhase.Unknown;
    }

    /// <summary>
    /// True when the fault is PROVABLY a store write: only the binary COPYs stamp a phase. False means "not proven"
    /// (<see cref="StoreCopyPhase.Unknown"/> covers the flush and commit, #1767).
    /// <para><see cref="DarlingWorker"/>'s PostgreSQL-target timeout arm tells an operator to shrink a read's work, which is wrong
    /// advice for a store write.</para>
    /// </summary>
    internal static bool IsProvenStoreWrite(Exception? exception) => For(exception) != StoreCopyPhase.Unknown;

    /// <summary>
    /// The exception's message with its COPY phase named, or unchanged.
    /// <para>With no phase it returns the same string without allocating, because the general fault handler also catches
    /// <see cref="OutOfMemoryException"/>.</para>
    /// </summary>
    internal static string Describe(Exception? exception)
    {
        var message = exception?.Message ?? string.Empty;

        return For(exception) switch
        {
            StoreCopyPhase.Start => $"{StartPhaseLabel}: {message}",
            StoreCopyPhase.Data => $"{DataPhaseLabel}: {message}",
            _ => message,
        };
    }
}
