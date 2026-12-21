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
/// The deadline on a store COPY's start phase, <c>BeginBinaryImportAsync</c>, which awaits the server's
/// <c>CopyInResponse</c> before any row is written (#3142).
/// <para>The backend takes its table locks while executing the COPY, so a lock wait stalls here.
/// <c>NpgsqlBinaryImporter.Timeout</c> does not cover this phase and Npgsql 10.0.3 offers no per-call timeout, so the
/// cancellation token is the only bound.</para>
/// <para>A breach is re-raised as a <see cref="TimeoutException"/> (see <see cref="Breach"/>). Npgsql's own
/// <see cref="OperationCanceledException"/> reads as a service stop: the COPY's fault arm does not stamp it and
/// <see cref="StoreWriteReattempt.RunAsync"/> refuses to re-attempt through one. A <see cref="TimeoutException"/> is a
/// transport fault (<see cref="PostgresTransportFault.IsTransportFault"/>), skips the <c>DarlingWorker</c>
/// PostgreSQL-target timeout arm and the <c>PostgresException</c> arm, and lands in the general arm that renders the
/// stamped phase.</para>
/// <para>The arm stamps it <see cref="StoreCopyPhase.Start"/> and <see cref="StoreWriteReattempt.IsSafeToReattempt"/>
/// accepts it: no row was started, so the COPY cannot have committed and no delta baseline moved.</para>
/// </summary>
internal sealed class StoreCopyStartDeadline : IDisposable
{
    /// <summary>The start phase's budget, the same constant as the row loop's: two phases of one write share one budget.</summary>
    internal static readonly TimeSpan Deadline =
        TimeSpan.FromSeconds(ServiceCommandDeadlines.CollectionSweepSeconds);

    /// <summary>
    /// What a breached start phase says, with <c>{0}</c> = the deadline in seconds. It names the awaited message so a
    /// reader knows the COPY never began: Npgsql gives both COPY phases the same <c>Exception while reading from stream</c> text.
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
    /// Starts the clock on one COPY's start phase, linked to <paramref name="cancellationToken"/> so a service stop
    /// still cancels the await. <paramref name="deadline"/> is for tests that need one already elapsed.
    /// </summary>
    internal static StoreCopyStartDeadline Start(
        CancellationToken cancellationToken, TimeSpan? deadline = null) =>
        new(deadline ?? Deadline, cancellationToken);

    /// <summary>
    /// The token for <c>BeginBinaryImportAsync</c>. Npgsql does not retain it, so it bounds the start phase only
    /// (checked on Npgsql 10.0.3: a COPY completed after this object was disposed and its deadline elapsed mid-loop).
    /// </summary>
    internal CancellationToken Token => _deadline.Token;

    /// <summary>
    /// True when this deadline cancelled the await rather than a service stop. A stop alongside an elapsed deadline
    /// reads as a stop, so it is not re-raised as a store timeout against a store that is shutting down.
    /// </summary>
    internal bool Breached() =>
        _deadline.IsCancellationRequested && !_caller.IsCancellationRequested;

    /// <summary>
    /// The fault a breached start phase is re-raised as (see the type summary). The cancellation stays as the inner
    /// exception because it says which await ran out.
    /// </summary>
    internal static TimeoutException Breach(OperationCanceledException cancellation) =>
        new(BreachMessage, cancellation);

    public void Dispose() => _deadline.Dispose();
}
