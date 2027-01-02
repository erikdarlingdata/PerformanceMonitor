namespace PerformanceMonitor.Exporter;

/// <summary>
/// The store statements a real run sends for its hourly, Query Store and dimension tables, in the order it sends them, for
/// <c>--dry-run</c>. A line starting with <c>--</c> says when a statement is sent, if that depends on the store. One instance
/// covers one run, because tables that read the same window share one store read.
/// </summary>
internal sealed class DryRunSql
{
    private const string OnlyWithKeys = "-- sent in batches, only for keys with no exported content yet:";

    // The run's own cache classes decide when a window is read. Here a build prints the statements and returns the name of
    // the table that caused it in place of a file path, so these caches are never disposed: there is no file to delete.
    private readonly QueryStatsWindowCache _queryStatsWindow;
    private readonly ProcedureStatsWindowCache _procedureStatsWindow;
    private readonly QueryStoreRawWindowCache _queryStoreWindow;

    private readonly ExportOptions _options;
    private List<string> _lines = [];
    private string _table = "";

    public DryRunSql(ExportOptions options, DateTime nowUtc)
    {
        _options = options;
        _queryStatsWindow = new(_ => PrintWindow([SqlBuilder.DatabaseCollationCheckSql, SqlBuilder.QueryStatsWindowSql]));
        _procedureStatsWindow = new(_ => PrintWindow([SqlBuilder.ProcedureStatsWindowSql]));
        _queryStoreWindow = new(_ => PrintWindow(QueryStoreWindowLines(options, nowUtc)));
    }

    /// <summary>The lines for the run's next table. Call it once per table, in the order the run exports them.</summary>
    public async Task<IReadOnlyList<string>> LinesAsync(string table, CancellationToken ct)
    {
        _table = table;
        _lines = [];

        switch (table)
        {
            case HourlyTables.QueryStatsHourly:
                await AddWindowAsync("query_stats", _queryStatsWindow.GetOrBuildAsync, ct).ConfigureAwait(false);
                break;

            case HourlyTables.ProcedureStatsHourly:
                await AddWindowAsync("procedure_stats", _procedureStatsWindow.GetOrBuildAsync, ct).ConfigureAwait(false);
                break;

            case QueryStoreTables.QueryStoreStats:
                await AddWindowAsync("query_store_stats", _queryStoreWindow.GetOrBuildAsync, ct).ConfigureAwait(false);
                break;

            case DimensionTables.ProcedurePlan:
                await AddWindowAsync("procedure_stats", _procedureStatsWindow.GetOrBuildAsync, ct).ConfigureAwait(false);
                _lines.AddRange(PlanContentLines);
                break;

            case DimensionTables.PlanShape:
                await AddDimensionKeyReadsAsync(SqlBuilder.QueryStorePlanMapBatchSql, ct).ConfigureAwait(false);
                _lines.AddRange(PlanContentLines);
                break;

            case DimensionTables.QueryText:
                await AddDimensionKeyReadsAsync(SqlBuilder.QueryStoreTextBatchSql, ct).ConfigureAwait(false);
                if (_options.DimensionOrigin is DimensionOrigins.QueryStats or DimensionOrigins.Both)
                {
                    _lines.AddRange([OnlyWithKeys, SqlBuilder.QueryTextDimBatchSql]);
                }

                break;

            default:
                throw new ArgumentException($"'{table}' is not an hourly, Query Store or dimension table.", nameof(table));
        }

        return _lines;
    }

    private async Task AddDimensionKeyReadsAsync(string queryStoreBatchSql, CancellationToken ct)
    {
        if (_options.DimensionOrigin is DimensionOrigins.QueryStats or DimensionOrigins.Both)
        {
            await AddWindowAsync("query_stats", _queryStatsWindow.GetOrBuildAsync, ct).ConfigureAwait(false);
        }

        if (_options.DimensionOrigin is DimensionOrigins.QueryStore or DimensionOrigins.Both)
        {
            _lines.Add(StoreCapabilities.HasQueryStoreStatsSql);
            _lines.Add("-- the Query Store reads, sent only when collect.query_store_stats exists:");
            await AddWindowAsync("query_store_stats", _queryStoreWindow.GetOrBuildAsync, ct).ConfigureAwait(false);
            _lines.AddRange([OnlyWithKeys, queryStoreBatchSql, "-- end of the Query Store reads"]);
        }
    }

    private async Task AddWindowAsync(string source, Func<CancellationToken, Task<string>> getOrBuild, CancellationToken ct)
    {
        var linesBefore = _lines.Count;
        var readFor = await getOrBuild(ct).ConfigureAwait(false);
        if (_lines.Count == linesBefore)
        {
            _lines.Add($"-- the {source} window is not read again, the run shares the read printed under {readFor}");
        }
    }

    private Task<string> PrintWindow(string[] statements)
    {
        _lines.AddRange(statements);
        return Task.FromResult(_table);
    }

    private static string[] PlanContentLines =>
    [
        OnlyWithKeys,
        SqlBuilder.PlanContentRoutedProbeSql,
        "-- when the store keeps plan content by day:",
        SqlBuilder.PlanDimRoutedBatchSql,
        "-- otherwise:",
        SqlBuilder.PlanDimBatchSql,
    ];

    private static string[] QueryStoreWindowLines(ExportOptions options, DateTime nowUtc)
    {
        if (options.QueryStoreSource == QueryStoreSourceMode.Raw
            || QueryStoreWideGate.PreCheck(options.FromUtc, options.ToUtc, nowUtc) is not null)
        {
            return [SqlBuilder.DatabaseCollationCheckSql, SqlBuilder.QueryStoreStatsRawSql];
        }

        return
        [
            SqlBuilder.DatabaseCollationCheckSql,
            SqlBuilder.QueryStoreWideTablesExistSql,
            "-- when those tables exist:",
            SqlBuilder.QueryStoreWideCoverageSql,
            SqlBuilder.QueryStoreWidePendingSql,
            "-- when they cover the window:",
            SqlBuilder.QueryStoreWideReadSetupSql,
            SqlBuilder.QueryStoreStatsWideSql,
            SqlBuilder.QueryStoreWideNamesSetupSql,
            SqlBuilder.QueryStoreWideNamesSql,
            options.QueryStoreSource == QueryStoreSourceMode.Compare ? "-- always:" : "-- when the wide read is not used:",
            SqlBuilder.QueryStoreStatsRawSql,
        ];
    }
}
