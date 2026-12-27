using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Fetches execution plan XML from SQL Server on demand. Platform-agnostic: Lite implements it via
/// RemoteCollectorService's SQL connection and Dashboard via DatabaseService's. DrillDownCollector uses it so plan XML
/// is not stored in DuckDB or SQL Server tables.
/// </summary>
public interface IPlanFetcher
{
    /// <summary>
    /// Fetches the execution plan XML for a given plan_handle. Returns null if the plan has left the cache.
    ///
    /// <para>#2443: the token is required, not defaulted. This is the one call on the analysis pass that opens a session
    /// on a monitored server, so it is the one an abandoned pass most needs to let go of.</para>
    /// </summary>
    Task<string?> FetchPlanXmlAsync(int serverId, string planHandle, CancellationToken cancellationToken);

    /// <summary>
    /// Fetches the execution plan XML of one statement of the batch a plan_handle names (#9195), located by the byte
    /// offsets <paramref name="statementStartOffset"/> and <paramref name="statementEndOffset"/> in the batch text
    /// (<c>sys.dm_exec_query_stats</c>'s own columns). An end offset of -1 means "to the end of the batch" and is passed
    /// as it is. A batch plan can carry megabytes of XML, so a caller that knows the statement asks for its plan alone.
    /// Returns null if the plan has left the cache.
    /// </summary>
    Task<string?> FetchStatementPlanXmlAsync(
        int serverId, string planHandle, int statementStartOffset, int statementEndOffset, CancellationToken cancellationToken);

    /// <summary>
    /// <see cref="FetchPlanXmlAsync(int, string, CancellationToken)"/> for a plan of <paramref name="databaseName"/> (#13652). An Azure SQL
    /// Database shows only the connected database's plans, so a fetcher that opens the connection reads there. Null or blank is not known.
    /// </summary>
    Task<string?> FetchPlanXmlAsync(int serverId, string? databaseName, string planHandle, CancellationToken cancellationToken) =>
        FetchPlanXmlAsync(serverId, planHandle, cancellationToken);

    /// <summary>The statement twin of <see cref="FetchPlanXmlAsync(int, string?, string, CancellationToken)"/> (#13652).</summary>
    Task<string?> FetchStatementPlanXmlAsync(
        int serverId, string? databaseName, string planHandle, int statementStartOffset, int statementEndOffset, CancellationToken cancellationToken) =>
        FetchStatementPlanXmlAsync(serverId, planHandle, statementStartOffset, statementEndOffset, cancellationToken);
}
