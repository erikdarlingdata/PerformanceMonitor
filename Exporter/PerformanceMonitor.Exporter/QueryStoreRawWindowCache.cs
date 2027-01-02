using Npgsql;

namespace PerformanceMonitor.Exporter;

/// <summary>
/// Run-scoped cache around one Query Store raw-window DuckDB temp file (<see cref="QueryStoreWindow.BuildRawWindowFileAsync"/>).
/// Built lazily at most once per <see cref="ExportRunner.RunAsync"/> by the first consumer that needs it (`query_store_stats`,
/// or plan_shape/query_text when `--dimension-origin` is `query_store` or `both`), so a run needing none never reads Query Store.
/// The temp file is deleted once, in the caller's `finally`, by <see cref="RawWindowFileCache.Dispose"/>, never per consumer.
/// </summary>
public sealed class QueryStoreRawWindowCache : RawWindowFileCache
{
    private readonly QueryStoreSourceReport? _sourceReport;

    public QueryStoreRawWindowCache(Func<CancellationToken, Task<string>> buildRawWindow)
        : this(buildRawWindow, null)
    {
    }

    /// <param name="buildRawWindow">Builds the window file.</param>
    /// <param name="sourceReport">What the build did (`--query-store-source wide|compare`), filled in by the build. Null in raw mode.</param>
    public QueryStoreRawWindowCache(Func<CancellationToken, Task<string>> buildRawWindow, QueryStoreSourceReport? sourceReport)
        : base(buildRawWindow)
    {
        _sourceReport = sourceReport;
    }

    /// <summary>
    /// What the window build did when `--query-store-source` is `wide` or `compare`; null in raw mode and before the build ran.
    /// Read by <see cref="QueryStoreStatsExporter"/> for the manifest.
    /// </summary>
    public QueryStoreSourceReport? SourceReport => _sourceReport;

    /// <summary>
    /// Builds the production cache: one window read per (connectionStringBuilder, options). In raw mode (the default) that is the
    /// raw read with no extra store query. For wide/compare mode see <see cref="QueryStoreWindow.BuildWindowFileAsync"/>.
    /// </summary>
    public static QueryStoreRawWindowCache Create(NpgsqlConnectionStringBuilder connectionStringBuilder, ExportOptions options) =>
        Create(connectionStringBuilder, options, () => DateTime.UtcNow);

    /// <summary>Same as <see cref="Create(NpgsqlConnectionStringBuilder, ExportOptions)"/> with the clock the wide gate's 8-day rule reads (a test injects it).</summary>
    public static QueryStoreRawWindowCache Create(NpgsqlConnectionStringBuilder connectionStringBuilder, ExportOptions options, Func<DateTime> utcNow)
    {
        if (options.QueryStoreSource == QueryStoreSourceMode.Raw)
        {
            return new(ct => QueryStoreWindow.BuildRawWindowFileAsync(connectionStringBuilder, options, ct));
        }

        var report = new QueryStoreSourceReport { Mode = options.QueryStoreSource };
        return new(ct => QueryStoreWindow.BuildWindowFileAsync(connectionStringBuilder, options, report, utcNow, ct), report);
    }
}
