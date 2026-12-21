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
    /// No phase was recorded: every store-write fault that is not the COPY itself (the dimension flush and the commit after the
    /// COPY, #1767), and any fault whose stamp could not be written.
    ///
    /// <para>Zero, so an unstamped exception reads as this. It must never be treated as <see cref="Start"/>: a consumer asking
    /// whether a re-attempt is safe must require <see cref="Start"/> positively.</para>
    /// </summary>
    Unknown = 0,

    /// <summary>
    /// Raised by <c>BeginBinaryImportAsync</c> itself, which sends the <c>COPY</c> and awaits <c>CopyInResponse</c>. The importer
    /// never returned, so no row was started and no payload byte was sent.
    ///
    /// <para>So a <c>COPY ... FROM STDIN</c> cannot have committed, the store is byte-identical, and
    /// <c>CollectorDeltaCalculator</c> (which advances its baseline inside <c>WritePayload</c>, in the row loop) has not moved.
    /// <see cref="StoreWriteReattempt.IsSafeToReattempt"/> requires this value positively before re-running a batch: without the
    /// first property the batch could duplicate, and without the second a delta would be re-derived against an advanced baseline
    /// and commit a fabricated zero. Anything that widens when this value is produced (a wider <c>try</c> around the COPY, a new
    /// stamping site, a frame relabelling <see cref="Data"/> as this) changes what a retry is authorised to do, and the consumer's
    /// tests stamp their own faults and will not catch it.</para>
    /// </summary>
    Start = 1,

    /// <summary>
    /// Raised anywhere from the importer being returned through <c>CompleteAsync</c> (the row loop, bounded by
    /// <c>ServiceCommandDeadlines.CollectionSweepSeconds</c>).
    ///
    /// <para>Neither of <see cref="Start"/>'s properties holds: rows may have been sent, a fault while the commit acknowledgment
    /// is in flight can leave the server committed, and every delta baseline the loop reached has advanced.</para>
    /// </summary>
    Data = 2,
}

/// <summary>
/// Carries the <see cref="StoreCopyPhase"/> a collector store-write fault happened in, ON the exception, so a handler upstream
/// can tell the two phases apart (#3095).
///
/// <para>The phases take separate deadlines: <c>NpgsqlBinaryImporter.Timeout</c> bounds the row loop but cannot reach the
/// <c>BeginBinaryImportAsync</c> that returns the importer, which runs under the connection's read-only <c>CommandTimeout</c>
/// (Npgsql 10.0.3), so <see cref="StoreCopyStartDeadline"/> bounds it through the token. Both surface as the same text
/// (an <c>NpgsqlException</c> wrapping a <c>TimeoutException</c>, or an <c>IOException</c> for a lost connection), so neither the
/// message nor the outermost type separates them. The start phase is where a lock wait stalls, which a duration alone cannot
/// identify.</para>
///
/// <para>It rides in <see cref="Exception.Data"/> and not a wrapper exception, because fault classification keys on the
/// exception's TYPE and SQLSTATE (<c>PostgresTargetProvider.Classify</c>, the reconnect decision in <c>DarlingWorker</c>), and a
/// wrapper would change the type those checks see and re-route the fault, and break retry predicates that walk the inner chain.
/// The phase is an independent axis from "is this a transport fault".</para>
///
/// <para><see cref="For"/> returns the phase and <see cref="Describe"/> renders it into the operator's message. A consumer gating
/// a re-attempt requires <c>For(ex) == StoreCopyPhase.Start</c>, and <see cref="StoreCopyPhase.Unknown"/> and
/// <see cref="StoreCopyPhase.Data"/> both decline. <see cref="IsProvenStoreWrite"/> asks which SIDE of the service the fault came
/// from.</para>
///
/// <para>Every COPY the service performs stamps a phase: <c>DarlingCollectorRunner.CopyBatchOnceAsync</c> and the three AWS-API
/// ingestors (<see cref="Targets.RdsPlanIngestor"/>, <see cref="Targets.RdsCpuIngestor"/>, <see cref="Targets.RdsDeadlockIngestor"/>).
/// <see cref="IsProvenStoreWrite"/> is sound only while that holds.</para>
///
/// <para>Reading is total: an unstamped exception, or one whose payload is not a <see cref="StoreCopyPhase"/>, reads as
/// <see cref="StoreCopyPhase.Unknown"/> and <see cref="Describe"/> returns the message unchanged.</para>
/// </summary>
internal static class CollectorFaultCopyPhase
{
    /// <summary>The <see cref="Exception.Data"/> key. Named, so a test asserts the same identity the
    /// producer uses rather than retyping the string and proving only its own transcription.</summary>
    internal const string DataKey = "PerformanceMonitor.FaultedCopyPhase";

    /// <summary>
    /// How <see cref="StoreCopyPhase.Start"/> is named in a message: the awaited protocol message and the consequence (no rows
    /// sent), which tell the reader why this failure is the recoverable one.
    /// </summary>
    /// <remarks>
    /// "store-write" leads because every arm this label can reach also reports faults from READING the monitored server, and a
    /// bare "COPY" only names the store to someone who knows this product performs no COPY against a target. An operator needs to
    /// know which SIDE failed first, since the remedy for a store write under contention differs from a target read overrun.
    /// </remarks>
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
    /// Records <paramref name="phase"/> on <paramref name="exception"/>. Best-effort (<see cref="CollectorFaultDatabase.Stamp"/>):
    /// losing a diagnostic phase must not become a second fault on the failure path.
    ///
    /// <para>An existing stamp is kept: the innermost frame knows which phase raised the fault, and a wider frame must not relabel
    /// a <see cref="StoreCopyPhase.Data"/> fault as <see cref="StoreCopyPhase.Start"/>.
    /// <see cref="StoreWriteReattempt.IsSafeToReattempt"/> re-runs the batch on <see cref="StoreCopyPhase.Start"/>, so a
    /// relabelled fault buys a duplicated write and a delta column of zeros.</para>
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
    /// True when the fault is PROVABLY a write to the store rather than a read of the monitored server: only the four binary
    /// COPYs into the store stamp a phase, and nothing that touches a target can reach them.
    ///
    /// <para>False means "not proven", never "not a store write": <see cref="StoreCopyPhase.Unknown"/> is also what the dimension
    /// flush and the commit after the COPY (#1767) read as. A caller may only act on the certain side.</para>
    ///
    /// <para>The consumer is <see cref="DarlingWorker"/>'s PostgreSQL-target timeout arm, whose sentence tells an operator to
    /// shrink the work a read asked for. Applied to a store write that is confidently wrong advice, while a withheld one only
    /// leaves a less specific message, so a missing stamp loses a routing decision rather than making one.</para>
    /// </summary>
    internal static bool IsProvenStoreWrite(Exception? exception) => For(exception) != StoreCopyPhase.Unknown;

    /// <summary>
    /// The exception's message with its COPY phase named, or the message unchanged when there is no phase to name.
    ///
    /// <para>This is the half a human reads and <see cref="For"/> is the half a caller acts on, so the sentence can be rewritten
    /// without breaking a consumer.</para>
    ///
    /// <para>The no-phase path returns the very string it was given, allocating nothing, because the general fault handler this
    /// feeds is also the landing pad for an <see cref="OutOfMemoryException"/>.</para>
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
