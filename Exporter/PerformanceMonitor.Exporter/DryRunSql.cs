namespace PerformanceMonitor.Exporter;

/// <summary>
/// The store statements a real run sends for one hourly, Query Store or dimension table, in the order it sends them, for
/// <c>--dry-run</c>. A line starting with <c>--</c> says when a statement is sent, if that depends on the store.
/// </summary>
internal static class DryRunSql
{
    private const string OnlyWithKeys = "-- sent in batches, only for keys with no exported content yet:";

    public static IReadOnlyList<string> Lines(string table, ExportOptions options, DateTime nowUtc)
    {
        var fromQueryStats = options.DimensionOrigin is DimensionOrigins.QueryStats or DimensionOrigins.Both;
        var fromQueryStore = options.DimensionOrigin is DimensionOrigins.QueryStore or DimensionOrigins.Both;

        switch (table)
        {
            case HourlyTables.QueryStatsHourly:
                return [SqlBuilder.DatabaseCollationCheckSql, SqlBuilder.QueryStatsWindowSql];

            case HourlyTables.ProcedureStatsHourly:
                return [SqlBuilder.ProcedureStatsWindowSql];

            case QueryStoreTables.QueryStoreStats:
                return [SqlBuilder.DatabaseCollationCheckSql, .. QueryStoreWindowLines(options, nowUtc)];

            case DimensionTables.ProcedurePlan:
                return [SqlBuilder.ProcedureStatsWindowSql, .. PlanContentLines];

            case DimensionTables.PlanShape:
                return
                [
                    SqlBuilder.DatabaseCollationCheckSql,
                    .. fromQueryStats ? [SqlBuilder.QueryStatsWindowSql] : Array.Empty<string>(),
                    .. fromQueryStore ? [.. QueryStoreWindowLines(options, nowUtc), OnlyWithKeys, SqlBuilder.QueryStorePlanMapBatchSql] : Array.Empty<string>(),
                    .. PlanContentLines,
                ];

            case DimensionTables.QueryText:
                return
                [
                    SqlBuilder.DatabaseCollationCheckSql,
                    .. fromQueryStats ? [SqlBuilder.QueryStatsWindowSql] : Array.Empty<string>(),
                    .. fromQueryStore ? [.. QueryStoreWindowLines(options, nowUtc), OnlyWithKeys, SqlBuilder.QueryStoreTextBatchSql] : Array.Empty<string>(),
                    .. fromQueryStats ? [OnlyWithKeys, SqlBuilder.QueryTextDimBatchSql] : Array.Empty<string>(),
                ];

            default:
                throw new ArgumentException($"'{table}' is not an hourly, Query Store or dimension table.", nameof(table));
        }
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
            return [SqlBuilder.QueryStoreStatsRawSql];
        }

        return
        [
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
