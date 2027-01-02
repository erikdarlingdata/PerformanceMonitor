using Npgsql;

namespace PerformanceMonitor.Exporter;

/// <summary>
/// Run-scoped cache around one procedure_stats raw-window DuckDB temp file
/// (<see cref="ProcedureStatsWindow.BuildRawWindowFileAsync"/>). Built lazily at most once per <see cref="ExportRunner.RunAsync"/>
/// by whichever of `procedure_stats_hourly` or `procedure_plan` needs it, so a run that needs neither never reads
/// `collect.procedure_stats`. The temp file is deleted once, in the caller's `finally`, by
/// <see cref="RawWindowFileCache.Dispose"/>, never per consumer. Mirrors <see cref="QueryStatsWindowCache"/>.
/// </summary>
public sealed class ProcedureStatsWindowCache : RawWindowFileCache
{
    public ProcedureStatsWindowCache(Func<CancellationToken, Task<string>> buildRawWindow)
        : base(buildRawWindow)
    {
    }

    /// <summary>Builds the standard production cache: one raw window read per (connectionStringBuilder, options).</summary>
    public static ProcedureStatsWindowCache Create(NpgsqlConnectionStringBuilder connectionStringBuilder, ExportOptions options) =>
        new(ct => ProcedureStatsWindow.BuildRawWindowFileAsync(connectionStringBuilder, options, ct));
}
