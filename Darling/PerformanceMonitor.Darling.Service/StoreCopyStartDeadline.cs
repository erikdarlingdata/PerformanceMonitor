/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Text;
using System.Threading;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The deadline on a store COPY's start phase, <c>BeginBinaryImportAsync</c>, which sends the <c>COPY</c> and awaits the
/// server's <c>CopyInResponse</c> before any row is written.
/// <para>It needs its own deadline because <c>NpgsqlBinaryImporter.Timeout</c> bounds only <c>StartRowAsync</c>,
/// <c>Write</c> and <c>CompleteAsync</c>, and Npgsql 10.0.3 exposes the connection's <c>CommandTimeout</c> read-only and
/// gives <c>BeginBinaryImportAsync</c> one overload, <c>(string, CancellationToken)</c>. The token is the only per-call
/// bound the API offers.</para>
/// <para>This is the phase a lock wait stalls in: the backend takes its table locks while executing the <c>COPY</c> and
/// sends <c>CopyInResponse</c> only afterwards. With a conflicting <c>ACCESS EXCLUSIVE</c> held on PostgreSQL 17, the
/// unbounded start phase blocked past six seconds and a two-second token deadline failed at 2.01 s.</para>
/// <para>A token deadline is used rather than a data source with its own <c>CommandTimeout</c>, which would be a
/// default inherited by every command on a borrowed connection and would add a second pool against the bundled store.
/// This deadline and the row loop's come from one constant.</para>
/// <para>A breach is re-raised as a <see cref="TimeoutException"/> (see <see cref="Breach"/>). Npgsql surfaces a
/// cancelled <c>Begin</c> as an <see cref="OperationCanceledException"/>, which on this path means the service is
/// stopping: the COPY's fault arm excludes it from the phase stamp and <see cref="StoreWriteReattempt.RunAsync"/>
/// refuses to re-attempt through one, so a breach in that shape would be a stall reported as an orderly stop. A
/// <see cref="TimeoutException"/> is read as a transport fault by <see cref="PostgresTransportFault.IsTransportFault"/>,
/// is not an <see cref="Npgsql.NpgsqlException"/> so it skips <c>DarlingWorker</c>'s PostgreSQL-target timeout arm, and
/// has no SQLSTATE so it skips the <c>PostgresException</c> arm. It lands in the general arm, which renders the stamped
/// phase into the app log and the <c>collection_log</c> row.</para>
/// <para>The COPY's existing arm stamps it <see cref="StoreCopyPhase.Start"/> and
/// <see cref="StoreWriteReattempt.IsSafeToReattempt"/> accepts it. That is sound because no row was started, so the COPY
/// cannot have committed, and <c>WritePayload</c> never ran, so no delta baseline moved.</para>
/// </summary>
internal sealed class StoreCopyStartDeadline : IDisposable
{
    /// <summary>
    /// The start phase's budget, the same constant as the row loop's <c>NpgsqlBinaryImporter.Timeout</c>: one regime,
    /// with one sweep permit and one borrowed store connection held and nothing enclosing it. Two phases of one write do
    /// not get two budgets.
    /// </summary>
    internal static readonly TimeSpan Deadline =
        TimeSpan.FromSeconds(ServiceCommandDeadlines.CollectionSweepSeconds);

    /// <summary>
    /// What a breached start phase says, with <c>{0}</c> = the deadline in seconds. It names the awaited protocol message
    /// and the mechanism, so a reader knows the COPY never began: the two phases of a COPY have different remedies and
    /// Npgsql gives both the same <c>Exception while reading from stream</c> text.
    /// </summary>
    internal const string BreachMessageFormat =
        "the store-write COPY was not acknowledged within {0}s: BeginBinaryImportAsync sends the COPY and "
        + "awaits CopyInResponse, which the collection-sweep deadline bounds through its cancellation token "
        + "because Npgsql exposes the connection's CommandTimeout read-only and offers no per-call "
        + "overload. No rows were sent.";

    /// <summary><see cref="BreachMessageFormat"/> parsed once (CA1863).</summary>
    private static readonly CompositeFormat s_breachMessage = CompositeFormat.Parse(BreachMessageFormat);

    /// <summary>
    /// <see cref="BreachMessageFormat"/> rendered with <see cref="Deadline"/>, the deadline this type applies, so the
    /// sentence cannot name a number the code does not use.
    /// </summary>
    internal static readonly string BreachMessage = string.Format(
        CultureInfo.InvariantCulture, s_breachMessage, Deadline.TotalSeconds);

    private readonly CancellationTokenSource _deadline;

    /// <summary>
    /// The caller's own token, kept so <see cref="Breached"/> can tell this deadline's cancellation from the service
    /// stopping, and so a call site cannot hand the predicate a different token.
    /// </summary>
    private readonly CancellationToken _caller;

    private StoreCopyStartDeadline(TimeSpan deadline, CancellationToken cancellationToken)
    {
        _caller = cancellationToken;
        _deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        _deadline.CancelAfter(deadline);
    }

    /// <summary>
    /// Starts the clock on one COPY's start phase, linked to <paramref name="cancellationToken"/> so a stopping service
    /// still cancels the await.
    /// <para><paramref name="deadline"/> exists so a test can construct one that has already elapsed. A production call
    /// site passing its own value would decouple the busiest write from the regime's number, and a pin asserts none
    /// does.</para>
    /// </summary>
    internal static StoreCopyStartDeadline Start(
        CancellationToken cancellationToken, TimeSpan? deadline = null) =>
        new(deadline ?? Deadline, cancellationToken);

    /// <summary>
    /// The token to hand <c>BeginBinaryImportAsync</c>. It governs the start phase only: Npgsql does not retain it, so
    /// the row loop runs on the caller's token under the importer's own <c>Timeout</c> (verified against Npgsql 10.0.3,
    /// where a COPY completed normally after this object was disposed and after its deadline elapsed mid-loop).
    /// </summary>
    internal CancellationToken Token => _deadline.Token;

    /// <summary>
    /// True when this deadline cancelled the await rather than the service stopping. It requires the caller's token to
    /// be un-cancelled, so a stop alongside an elapsed deadline reads as a stop: a real stop reported as a stop loses
    /// nothing, whereas a stop re-raised as a store timeout would produce a fabricated ERROR row and a re-attempt
    /// against a store the process is shutting down.
    /// </summary>
    internal bool Breached() =>
        _deadline.IsCancellationRequested && !_caller.IsCancellationRequested;

    /// <summary>
    /// The fault a breached start phase is re-raised as — see the type summary for why it is a
    /// <see cref="TimeoutException"/> and not the <see cref="OperationCanceledException"/> Npgsql threw.
    /// The cancellation is kept as the inner exception: nothing on this path walks the chain for one, and
    /// it is what says which await ran out.
    /// </summary>
    internal static TimeoutException Breach(OperationCanceledException cancellation) =>
        new(BreachMessage, cancellation);

    public void Dispose() => _deadline.Dispose();
}
