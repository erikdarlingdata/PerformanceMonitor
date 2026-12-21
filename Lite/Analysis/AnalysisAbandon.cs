using System;
using System.Threading;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// Classifies whether an analysis-pass failure is the residue of an abandonment we asked for, as opposed to something
/// breaking (#2443). Lite's counterpart to Darling's <c>AnalysisShutdown.IsExpectedAbandon</c>, and narrower than it.
///
/// <para>Both halves of the predicate matter, especially the type half. The pass token also fires on an ordinary
/// timeout (#2419), so a filter that asked only "has the token fired?" would relabel a real fault after the
/// budget elapsed as an abandonment and swallow its one line of evidence.</para>
///
/// <para>The shape list has one entry because DuckDB.NET 1.5.5 surfaces a pre-cancelled token and a token fired mid-query
/// (via <c>DuckDBCommand.Cancel()</c> to <c>duckdb_interrupt</c>) as <see cref="OperationCanceledException"/>, and both
/// the interrupted and a fresh connection stay usable. Darling's classifier names more shapes because its store is a
/// separate postmaster that can go away mid-read. Widening this one would cost fault evidence.</para>
/// </summary>
public static class AnalysisAbandon
{
    /// <summary>
    /// True when the pass's token has fired AND the exception is an <see cref="OperationCanceledException"/>. Catch sites use
    /// it in a <c>when</c> filter so the residue propagates to the one line <c>AnalysisService</c> logs, instead of
    /// being swallowed per collector.
    /// </summary>
    public static bool IsExpected(Exception ex, CancellationToken passToken) =>
        passToken.IsCancellationRequested && ex is OperationCanceledException;
}
