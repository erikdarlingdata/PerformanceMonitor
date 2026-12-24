/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using Npgsql;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// Why an analysis pass stopped early, when it did (#2430).
/// </summary>
public enum AnalysisAbandonKind
{
    /// <summary>Not an abandonment at all — a genuine fault, which keeps its ERROR.</summary>
    None,

    /// <summary>The host is stopping. Expected, costs one Information line, and the next start recomputes.</summary>
    Shutdown,

    /// <summary>The pass outran its per-run budget on a service that is otherwise fine. A warning, not Information: the server loses a cycle of findings.</summary>
    Timeout
}

/// <summary>
/// Classifies whether an analysis-pass failure is the residue of an abandonment we asked for (#2299, #2430), so the catch
/// sites can tell unfinished-because-called-off from unfinished-because-broken. A clean <c>Stop-Service</c> disposes the
/// loop's data source and stops the postmaster, so in-flight reads throw <see cref="ObjectDisposedException"/> or 57P01.
/// </summary>
public static class AnalysisShutdown
{
    /// <summary>
    /// True when this failure should be abandoned quietly: the pass's token has fired AND the exception is a shape an
    /// abandonment produces. Both halves matter: the same exceptions with the token NOT signalled mean a data source was
    /// disposed mid-pass, a real bug that must stay an ERROR. Catch sites use it in a <c>when</c> filter so the residue
    /// propagates to the one line <see cref="Classify"/> chooses (#2430).
    /// </summary>
    public static bool IsExpectedAbandon(Exception ex, CancellationToken passToken) =>
        passToken.IsCancellationRequested && IsShutdownResidue(ex);

    /// <summary>
    /// Which kind of abandonment this failure is, or <see cref="AnalysisAbandonKind.None"/> for a genuine fault (#2430).
    /// Asked once at the top of the pass, where both tokens are in scope. Shutdown is tested first and wins a tie.
    /// The timeout arm is deliberately narrower: an expired budget produces only the properly observed token, whereas a
    /// disposed data source or 57P0x means the store went away, which a timeout does not cause and which stays a fault (#2299).
    /// </summary>
    public static AnalysisAbandonKind Classify(
        Exception ex, CancellationToken shutdownToken, CancellationToken passToken)
    {
        if (shutdownToken.IsCancellationRequested && IsShutdownResidue(ex))
        {
            return AnalysisAbandonKind.Shutdown;
        }

        if (passToken.IsCancellationRequested && ex is OperationCanceledException)
        {
            return AnalysisAbandonKind.Timeout;
        }

        return AnalysisAbandonKind.None;
    }

    /// <summary>
    /// The exception shapes a stop produces, detected structurally (the <see cref="PgBaselineProvider.IsCommandTimeout"/>
    /// discipline), never by message: <see cref="OperationCanceledException"/>, <see cref="ObjectDisposedException"/> (bare
    /// or wrapped one level) and SQLSTATE 57P01/57P02/57P03. A <see cref="TimeoutException"/> is deliberately NOT residue:
    /// a command timeout during shutdown still means the query outgrew its deadline (#2294).
    /// </summary>
    internal static bool IsShutdownResidue(Exception ex) =>
        ex is OperationCanceledException
        || ex is ObjectDisposedException
        || ex.InnerException is ObjectDisposedException
        || ex is PostgresException { SqlState: "57P01" or "57P02" or "57P03" };
}
