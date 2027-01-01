using Npgsql;

namespace PerformanceMonitor.Exporter;

/// <summary>
/// Run-scoped cache around one query_stats raw-window DuckDB temp file (<see cref="QueryStatsWindow.BuildRawWindowFileAsync"/>).
/// Built lazily at most once per <see cref="ExportRunner.RunAsync"/> by whichever of `query_stats_hourly`, plan_shape or
/// query_text (under `--dimension-origin` `query_stats` or `both`) needs it, so a run that needs none never reads
/// `collect.query_stats`. The temp file is deleted once, in the caller's `finally`, by
/// <see cref="RawWindowFileCache.Dispose"/>, never per consumer. Mirrors <see cref="QueryStoreRawWindowCache"/>.
/// </summary>
public sealed class QueryStatsWindowCache : RawWindowFileCache
{
    public QueryStatsWindowCache(Func<CancellationToken, Task<string>> buildRawWindow)
        : base(buildRawWindow)
    {
    }

    /// <summary>Builds the standard production cache: one raw window read per (connectionStringBuilder, options).</summary>
    public static QueryStatsWindowCache Create(NpgsqlConnectionStringBuilder connectionStringBuilder, ExportOptions options) =>
        new(ct => QueryStatsWindow.BuildRawWindowFileAsync(connectionStringBuilder, options, ct));
}
