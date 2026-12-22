using System;
using System.Threading;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// Tells an abandonment we asked for from a real failure in an analysis pass (#2443). Lite's narrower counterpart to Darling's
/// <c>AnalysisShutdown.IsExpectedAbandon</c>.
/// <para>The exception type matters: the pass token also fires on an ordinary timeout (#2419), so a token-only filter would swallow a
/// real fault's only evidence.</para>
/// <para>One shape because DuckDB.NET 1.5.5 surfaces pre-cancelled and mid-query (<c>duckdb_interrupt</c>) tokens as
/// <see cref="OperationCanceledException"/> and the connections stay usable. Darling names more because its store can go away
/// mid-read.</para>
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
