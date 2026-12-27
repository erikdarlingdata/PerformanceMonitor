using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Mcp;

/// <summary>The wait drill-down answer of get_active_queries (#12805).</summary>
public sealed partial class McpSessionTools
{
    /// <summary>The newest rows of a window the wait drill-down reads, Darling's twin's cap.</summary>
    private const int DrillDownRowCap = 1000;

    private sealed record WaitView(
        string Kind, string Description, string? SortedBy, string Order, long Total,
        List<QuerySnapshotRow> Rows,
        Dictionary<(DateTime, int, string), WaitDrillDownHelper.HeadBlockerInfo> Heads);

    /// <summary>
    /// #12805: the rows of the apps' wait drill-down, from <paramref name="pageRows"/> (every query of the window for a brief wait, else the
    /// waiters). Lock waits walk the blocking chains over every row of the window, the monitor's included, and answer the head blockers.
    /// Darling's twin.
    /// </summary>
    private static async Task<WaitView> WaitViewAsync(
        LocalDataService dataService, int serverId, int hoursBack, DateTime windowEnd, WaitDrillDownHelper.WaitClassification waitClass,
        List<QuerySnapshotRow> pageRows, long population)
    {
        var description = waitClass.Description.Replace(" \u2014 showing ", ": ").Replace(" \u2014 ", ": ") + ".";
        var capNote = pageRows.Count < population
            ? string.Create(System.Globalization.CultureInfo.InvariantCulture, $" Showing the newest {pageRows.Count:N0} of {population:N0}.")
            : "";
        var noHeads = new Dictionary<(DateTime, int, string), WaitDrillDownHelper.HeadBlockerInfo>();

        if (waitClass.Category == WaitDrillDownHelper.WaitCategory.Chain)
        {
            var (all, allCount) = await dataService.GetActiveQueriesPageAsync(
                serverId, hoursBack, DrillDownRowCap, asOfUtc: windowEnd, includeMonitor: true);
            if (all.Count < allCount)
                capNote = string.Create(System.Globalization.CultureInfo.InvariantCulture, $" Blocking chains read from the newest {all.Count:N0} of {allCount:N0} snapshots.");

            var chains = WaitDrillDownHelper.WalkBlockingChains(pageRows.Select(ToSnapshotInfo), all.Select(ToSnapshotInfo),
                sessionIdsPerDatabase: await dataService.GetSqlEngineEditionAsync(serverId) == PerformanceMonitor.Collectors.CollectorEngineCapability.AzureSqlDatabaseEngineEdition);
            var byKey = all.GroupBy(r => (r.CollectionTime, r.SessionId, r.DatabaseName ?? "")).ToDictionary(g => g.Key, g => g.First());
            var headRows = chains.Where(h => byKey.ContainsKey((h.CollectionTime, h.SessionId, h.DatabaseName))).Select(h => byKey[(h.CollectionTime, h.SessionId, h.DatabaseName)]).ToList();
            if (headRows.Count == 0)
                return new WaitView("head_blockers", description + " No blocking chains found, showing waiters." + capNote, null, "collection_time_desc", population, pageRows, noHeads);

            return new WaitView("head_blockers", description + capNote, null, "blocked_session_count_desc", headRows.Count, headRows,
                chains.ToDictionary(h => (h.CollectionTime, h.SessionId, h.DatabaseName)));
        }

        var (sortedBy, key) = waitClass.SortProperty switch
        {
            "CpuTimeMs" => ("cpu_time_ms", (Func<QuerySnapshotRow, double>)(r => r.CpuTimeMs)),
            "Reads" => ("reads", r => r.Reads),
            "Writes" => ("writes", r => r.Writes),
            "Dop" => ("dop", r => r.Dop),
            "GrantedQueryMemoryGb" => ("granted_query_memory_gb", r => r.GrantedQueryMemoryGb),
            _ => ("wait_time_ms", r => r.WaitTimeMs),
        };
        var kind = waitClass.Category switch
        {
            WaitDrillDownHelper.WaitCategory.Uncapturable => "uncapturable",
            WaitDrillDownHelper.WaitCategory.Correlated => "related",
            _ => "filtered",
        };
        return new WaitView(kind, description + capNote, sortedBy, sortedBy + "_desc", population, pageRows.OrderByDescending(key).ToList(), noHeads);
    }

    private static WaitDrillDownHelper.SnapshotInfo ToSnapshotInfo(QuerySnapshotRow row) => new()
    {
        SessionId = row.SessionId,
        BlockingSessionId = row.BlockingSessionId,
        CollectionTime = row.CollectionTime,
        DatabaseName = row.DatabaseName ?? "",
    };
}
