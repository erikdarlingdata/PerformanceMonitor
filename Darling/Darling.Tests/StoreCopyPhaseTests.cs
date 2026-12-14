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
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins that a collector store-write fault raised in the COPY's START phase is reported distinguishably
/// from one raised in its DATA phase (#3095).
///
/// <para><b>The defect.</b> The COPY's two phases take separate deadlines, because Npgsql gives them
/// separate mechanisms: <c>NpgsqlBinaryImporter.Timeout</c> bounds the row loop and cannot reach the
/// <c>BeginBinaryImportAsync</c> that returns the importer, whose await runs under the connection's
/// <c>CommandTimeout</c> — read-only in Npgsql 10.0.3, with no per-call overload — so
/// <c>StoreCopyStartDeadline</c> bounds it through the token. Both surface as
/// <c>Exception while reading from stream</c>, so neither the message nor the outermost type separated
/// them, and the start phase is where a lock wait stalls.</para>
///
/// <para><b>What makes this more than a log improvement.</b> A start-phase fault has started no row, so a
/// <c>COPY ... FROM STDIN</c> cannot have committed and no <c>CollectorDeltaCalculator</c> baseline has
/// moved — <c>WritePayload</c> runs in the row loop below Begin. Data-phase faults have neither property.
/// So the phase is what lets a consumer scope a re-attempt to the population where one is safe, and it has
/// to be readable programmatically rather than only out of a sentence.</para>
/// </summary>
public class StoreCopyPhaseTests
{
    /// <summary>
    /// The message BOTH phases produce. Every discrimination test here uses it for both exceptions, so a
    /// test that passes cannot be passing on a difference in text.
    /// </summary>
    private const string SharedMessage = "Exception while reading from stream";

    /// <summary>A start-phase fault as it really arrives: an Npgsql exception wrapping a client-side deadline.</summary>
    private static NpgsqlException StartFault()
    {
        var fault = new NpgsqlException(SharedMessage, new TimeoutException());
        CollectorFaultCopyPhase.Stamp(fault, StoreCopyPhase.Start);
        return fault;
    }

    /// <summary>A data-phase fault, textually identical to <see cref="StartFault"/>.</summary>
    private static NpgsqlException DataFault()
    {
        var fault = new NpgsqlException(SharedMessage, new TimeoutException());
        CollectorFaultCopyPhase.Stamp(fault, StoreCopyPhase.Data);
        return fault;
    }

    /// <summary>
    /// The headline claim, and the assertion this change exists to make true: two faults whose messages
    /// are byte-identical are told apart, by a caller and by a reader.
    ///
    /// <para>The unstamped pair is the control. It establishes that the two exceptions really are
    /// indistinguishable without the stamp — so the discrimination above is coming from the phase and not
    /// from anything incidental to how the fixtures were built. Without that control this test would pass
    /// just as happily against two exceptions that differed for some other reason.</para>
    /// </summary>
    [Fact]
    public void AStartPhaseFaultIsDistinguishableFromADataPhaseFaultWithTheSameMessage()
    {
        var start = StartFault();
        var data = DataFault();

        /* The premise: nothing about the exceptions themselves separates them. */
        Assert.Equal(start.Message, data.Message);
        Assert.Equal(start.GetType(), data.GetType());

        /* Programmatically — this is the half a consumer gates on. */
        Assert.Equal(StoreCopyPhase.Start, CollectorFaultCopyPhase.For(start));
        Assert.Equal(StoreCopyPhase.Data, CollectorFaultCopyPhase.For(data));
        Assert.NotEqual(CollectorFaultCopyPhase.For(start), CollectorFaultCopyPhase.For(data));

        /* And in the reported text — the half an operator reads, in the app log and in collection_log. */
        Assert.NotEqual(CollectorFaultCopyPhase.Describe(start), CollectorFaultCopyPhase.Describe(data));
        Assert.Contains(CollectorFaultCopyPhase.StartPhaseLabel, CollectorFaultCopyPhase.Describe(start), StringComparison.Ordinal);
        Assert.Contains(CollectorFaultCopyPhase.DataPhaseLabel, CollectorFaultCopyPhase.Describe(data), StringComparison.Ordinal);

        /* Neither loses the original message, which is still the thing that says what went wrong. */
        Assert.Contains(SharedMessage, CollectorFaultCopyPhase.Describe(start), StringComparison.Ordinal);
        Assert.Contains(SharedMessage, CollectorFaultCopyPhase.Describe(data), StringComparison.Ordinal);

        /* THE CONTROL: unstamped, the same two exceptions are indistinguishable by every route above. */
        var unstampedStart = new NpgsqlException(SharedMessage, new TimeoutException());
        var unstampedData = new NpgsqlException(SharedMessage, new TimeoutException());

        Assert.Equal(
            CollectorFaultCopyPhase.For(unstampedStart), CollectorFaultCopyPhase.For(unstampedData));
        Assert.Equal(
            CollectorFaultCopyPhase.Describe(unstampedStart), CollectorFaultCopyPhase.Describe(unstampedData));
        Assert.Equal(SharedMessage, CollectorFaultCopyPhase.Describe(unstampedStart));
    }

    /// <summary>
    /// The absence of a stamp is <see cref="StoreCopyPhase.Unknown"/> and must never read as
    /// <see cref="StoreCopyPhase.Start"/>.
    ///
    /// <para>This is the direction that matters, because <c>Start</c> is the value that authorises
    /// something: a consumer scoping a re-attempt to it relies on "no rows sent", and a fault whose phase
    /// was never recorded establishes nothing of the kind. Reading total is what keeps a missing stamp —
    /// a read-only <c>Data</c> bag, a fault from a path with no stamping arm, the post-COPY dimension
    /// flush — costing a diagnostic rather than granting a guarantee.</para>
    /// </summary>
    [Fact]
    public void AnUnstampedFaultReadsAsUnknownAndNeverAsStart()
    {
        Assert.Equal(StoreCopyPhase.Unknown, CollectorFaultCopyPhase.For(new InvalidOperationException()));
        Assert.Equal(StoreCopyPhase.Unknown, CollectorFaultCopyPhase.For(null));

        /* A payload of the wrong type is not a phase. */
        var wrongType = new InvalidOperationException(SharedMessage);
        wrongType.Data[CollectorFaultCopyPhase.DataKey] = "Start";
        Assert.Equal(StoreCopyPhase.Unknown, CollectorFaultCopyPhase.For(wrongType));

        /* Stamping Unknown records nothing rather than recording "Unknown" as a finding. */
        var unknownStamp = new InvalidOperationException(SharedMessage);
        CollectorFaultCopyPhase.Stamp(unknownStamp, StoreCopyPhase.Unknown);
        Assert.Equal(StoreCopyPhase.Unknown, CollectorFaultCopyPhase.For(unknownStamp));

        /* And the message of an unphased fault is returned unchanged — the same instance, so the
           OutOfMemoryException landing pad this feeds allocates nothing on that path. */
        var plain = new InvalidOperationException(SharedMessage);
        Assert.Same(plain.Message, CollectorFaultCopyPhase.Describe(plain));
        Assert.Equal(string.Empty, CollectorFaultCopyPhase.Describe(null));

        /* Zero, so the default of the enum is the one that grants nothing. */
        Assert.Equal(StoreCopyPhase.Unknown, default(StoreCopyPhase));
    }

    /// <summary>
    /// A stamp already present is kept. The innermost frame to catch a fault is the one that knows which
    /// phase raised it, so a wider frame must not be able to relabel a <c>Data</c> fault as <c>Start</c> —
    /// which is the single relabel that would turn an unsafe re-attempt into an authorised one.
    /// </summary>
    [Fact]
    public void AnExistingPhaseIsNotOverwrittenByAWiderFrame()
    {
        var fault = DataFault();

        CollectorFaultCopyPhase.Stamp(fault, StoreCopyPhase.Start);

        Assert.Equal(StoreCopyPhase.Data, CollectorFaultCopyPhase.For(fault));
    }

    /// <summary>
    /// The phase rides on <see cref="Exception.Data"/> and therefore cannot change what the classifier
    /// sees — the same reason <see cref="CollectorFaultDatabase"/> is not a wrapper either.
    ///
    /// <para>Load-bearing beyond tidiness: fault classification on this path keys on the exception's TYPE
    /// and its inner chain, and so does any predicate asking whether a fault is a retryable transport
    /// fault. Wrapping would re-route every one of those in order to improve a sentence. The phase has to
    /// be an INDEPENDENT axis, so that "is this a transport fault" and "was it the start phase" can be
    /// asked of the same exception without either disturbing the other.</para>
    /// </summary>
    [Fact]
    public void StampingThePhaseDoesNotChangeHowTheFaultClassifies()
    {
        var fault = new NpgsqlException(SharedMessage, new TimeoutException());
        var before = PostgresTargetProvider.Instance.Classify(fault, yieldsOnLockTimeout: false);

        CollectorFaultCopyPhase.Stamp(fault, StoreCopyPhase.Start);

        Assert.Equal(before, PostgresTargetProvider.Instance.Classify(fault, yieldsOnLockTimeout: false));
        Assert.Equal(CollectorTargetFault.CommandTimeout, before);
        Assert.IsType<NpgsqlException>(fault);

        /* The type, message and inner chain are all untouched, which is what the arms upstream read. */
        Assert.Equal(SharedMessage, fault.Message);
        Assert.IsType<TimeoutException>(fault.InnerException);
    }




    /* ══ #3111: the axis covers EVERY store COPY, and one consumer routes on that ══════════════════════ */


    /// <summary>
    /// A proven store write is EXACTLY a fault carrying a phase, and the predicate declines in the
    /// direction that costs least (#3111).
    ///
    /// <para>The <see cref="StoreCopyPhase.Unknown"/> case is the one that matters and it is an
    /// under-claim on purpose: the dimension flush and the transaction commit after the COPY (#1767) are
    /// genuine store writes that carry no stamp, and they read false here. The predicate therefore
    /// separates a population it is CERTAIN about from everything else — which is the direction that leaves
    /// an unproven store write with a vaguer message rather than handing a target-read remedy to something
    /// that never touched the target.</para>
    /// </summary>
    [Fact]
    public void AProvenStoreWriteIsExactlyAFaultCarryingACopyPhase()
    {
        Assert.True(CollectorFaultCopyPhase.IsProvenStoreWrite(StartFault()));
        Assert.True(CollectorFaultCopyPhase.IsProvenStoreWrite(DataFault()));

        /* Unstamped: the post-COPY flush and commit, and every target read. */
        Assert.False(CollectorFaultCopyPhase.IsProvenStoreWrite(
            new NpgsqlException(SharedMessage, new TimeoutException())));
        Assert.False(CollectorFaultCopyPhase.IsProvenStoreWrite(new InvalidOperationException()));
        Assert.False(CollectorFaultCopyPhase.IsProvenStoreWrite(null));

        /* A payload of the wrong type is not a phase, so it cannot buy the routing decision either. */
        var wrongType = new InvalidOperationException(SharedMessage);
        wrongType.Data[CollectorFaultCopyPhase.DataKey] = "Start";
        Assert.False(CollectorFaultCopyPhase.IsProvenStoreWrite(wrongType));
    }

    /// <summary>
    /// The two sentences a PostgreSQL-target <c>CommandTimeout</c> can now receive are DIFFERENT, and the
    /// store-write one carries none of the target-read remedy (#3111).
    ///
    /// <para><b>The defect this asserts against.</b> A store write is Npgsql whatever the monitored
    /// target's engine is, so a COPY timeout on a PostgreSQL target satisfied every term of the
    /// target-timeout arm's filter and received its client-side sentence — whose remedy is
    /// read-specific: <c>Npgsql cancelled the read mid-stream ... shrinking the work is the right one</c>.
    /// Shrinking a read is not the remedy for a COPY blocked on a store-side lock, and an operator acts on
    /// a confident instruction.</para>
    ///
    /// <para>Both halves are asserted, because only the pair is evidence. That the store-write message
    /// omits the read remedy proves nothing on its own — an empty string would satisfy it — so the
    /// target-read sentence is asserted to CONTAIN the phrases the other must not, which is what
    /// establishes that the two populations genuinely diverge rather than that one of them is missing.</para>
    /// </summary>
    [Fact]
    public void AStoreWriteTimeoutIsDescribedAsAStoreWriteAndCarriesNoTargetReadRemedy()
    {
        var storeWrite = CollectorFaultCopyPhase.Describe(StartFault());

        /* Which SIDE failed, first — the thing an operator needs before the rest is actionable. */
        Assert.Contains("store-write", storeWrite, StringComparison.Ordinal);
        Assert.Contains("no rows sent", storeWrite, StringComparison.Ordinal);

        /* And none of the target-read remedy. */
        Assert.DoesNotContain("shrinking the work", storeWrite, StringComparison.Ordinal);
        Assert.DoesNotContain("cancelled the read", storeWrite, StringComparison.Ordinal);

        /* The control: those phrases are real and they are what this fault no longer receives. Without
           this half the assertions above would pass against any string that happened not to say them. */
        var targetRead = DarlingWorker.PostgresTimeoutExplanation(
            "pg_index_bloat", "appdb", elapsedMs: 30_000,
            origin: new CollectorFaultCancelOrigin(PostgresCancelSource.OurCommandDeadline, null));

        Assert.Contains("shrinking the work", targetRead, StringComparison.Ordinal);
        Assert.Contains("cancelled the read", targetRead, StringComparison.Ordinal);
        Assert.DoesNotContain("store-write", targetRead, StringComparison.Ordinal);
    }

}
