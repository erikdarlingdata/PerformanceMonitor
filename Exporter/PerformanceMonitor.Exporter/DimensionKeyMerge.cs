namespace PerformanceMonitor.Exporter;

/// <summary>
/// One row destined for a content dimension table (`plan_shape` or `query_text`), tagged with its raw table. The key is a
/// caller-supplied string built from the row's own key columns, so the merge never needs the concrete key shape.
/// </summary>
public sealed record OriginRow(string Key, string Origin, object?[] Values);

/// <summary>The name recorded in a dimension row's `origin` column.</summary>
public static class DimensionOrigin
{
    public const string QueryStats = "query_stats";
    public const string QueryStore = "query_store";
}

/// <summary>
/// The values `--dimension-origin` accepts. `Both` reads and merges both key sources in one call. `QueryStats` and `QueryStore`
/// each read only their own source, for the split hourly calls, so each big table is still read once per window.
/// </summary>
public static class DimensionOrigins
{
    public const string QueryStats = "query_stats";
    public const string QueryStore = "query_store";
    public const string Both = "both";

    public static readonly string[] All = [QueryStats, QueryStore, Both];

    /// <summary>
    /// The file-name `part` suffix (OutputPaths.ParquetFilePath's `part` parameter) for this origin. Only the Query Store-only
    /// origin gets one (`"qs"`), because a `both` run and a `query_stats`-only run never write the same window.
    /// </summary>
    public static string? PartFor(string dimensionOrigin) => dimensionOrigin == QueryStore ? "qs" : null;
}

/// <summary>
/// Pure merge of a dimension table's rows from query_stats and Query Store into the single file the run writes. When both
/// sources have the same key, the query_stats row wins.
/// </summary>
public static class DimensionKeyMerge
{
    public static List<OriginRow> Merge(IEnumerable<OriginRow> queryStatsRows, IEnumerable<OriginRow> queryStoreRows)
    {
        var byKey = new Dictionary<string, OriginRow>();

        foreach (var row in queryStatsRows)
        {
            byKey[row.Key] = row;
        }

        foreach (var row in queryStoreRows)
        {
            if (!byKey.ContainsKey(row.Key))
            {
                byKey[row.Key] = row;
            }
        }

        return [.. byKey.Values];
    }
}
