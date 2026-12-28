using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Mcp;

/// <summary>The wait drill-down answer of get_active_queries (#12805).</summary>
public sealed partial class McpSessionTools
{
    /// <summary>The rows of a window the wait drill-down reads, Darling's twin's cap.</summary>
    private const int DrillDownRowCap = 1000;

    private sealed record WaitView(
        string Kind, string Description, string? SortedBy, string Order, long Total,
        List<QuerySnapshotRow> Rows,
        Dictionary<(DateTime, int, string), WaitDrillDownHelper.HeadBlockerInfo> Heads);

    /// <summary>The classification's sentence, without the dash the apps' windows show.</summary>
    private static string WaitDescription(WaitDrillDownHelper.WaitClassification waitClass) =>
        WaitDrillDownHelper.AnswerText(waitClass.Description, waitClass.Category);

    /// <summary>The page can be shorter than the rows it is taken from, so its cut names what it was ranked from.</summary>
    private const string RankedFrom = "ranked from";

    /// <summary>A cut text as a sentence of its own after the description.</summary>
    private static string CutSentence(string cut) => cut.Length == 0 ? "" : " " + char.ToUpperInvariant(cut[0]) + cut[1..] + ".";

    /// <summary>
    /// #12805, #13459: a lock wait's head blockers. The filters narrow the waiters, the chain above them is walked over every session of their
    /// snapshots, the monitor's included. Without a chain the view is null, the caller shows the waiters
    /// and says which snapshots were read (Cut). Darling's twin.
    /// </summary>
    private static async Task<(WaitView? View, string Cut)> HeadBlockerViewAsync(
        LocalDataService dataService, int serverId, int hoursBack, DateTime windowEnd, WaitDrillDownHelper.WaitClassification waitClass, string waitType,
        string? databaseName, QueryTagReadScope tags, bool includeMonitor)
    {
        var (chains, rows) = await dataService.GetHeadBlockersAsync(
            serverId, waitType, hoursBack, asOfUtc: windowEnd, databaseName: databaseName, tags: tags, includeMonitor: includeMonitor);
        var cut = CutSentence(chains.CutText(RankedFrom));
        return rows.Count == 0 ? (null, cut)
            : (new WaitView("head_blockers", WaitDescription(waitClass) + cut, null, "blocked_session_count_desc", chains.Heads.Count, rows,
                chains.ShownHeads.Zip(rows).ToDictionary(p => (p.Second.CollectionTime, p.Second.SessionId, p.Second.DatabaseName), p => p.First)), cut);
    }

    /// <summary>
    /// #12805: the rows of the apps' wait drill-down, from <paramref name="pageRows"/>: every query of the window for a brief wait, else the
    /// waiters, cut by the figure the view sorts by. For a lock wait it is the waiters of a window with no blocking chain. Darling's twin.
    /// </summary>
    private static WaitView PageView(WaitDrillDownHelper.WaitClassification waitClass, List<QuerySnapshotRow> pageRows, long population, string chainCut)
    {
        var description = WaitDescription(waitClass);
        var noHeads = new Dictionary<(DateTime, int, string), WaitDrillDownHelper.HeadBlockerInfo>();
        if (waitClass.Category == WaitDrillDownHelper.WaitCategory.Chain)
        {
            var newest = pageRows.Count < population
                ? string.Create(System.Globalization.CultureInfo.InvariantCulture, $" Showing the newest {pageRows.Count:N0} of {population:N0}.")
                : "";
            description = WaitDrillDownHelper.AnswerText(WaitDrillDownHelper.NoChainDescription, waitClass.Category);
            return new WaitView("head_blockers", description + " No blocking chains found, showing waiters." + chainCut + newest, null, "collection_time_desc", population, pageRows, noHeads);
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
        var cut = CutSentence(WaitDrillDownHelper.RankedCutText(waitClass.SortProperty, pageRows.Count, population, RankedFrom));
        return new WaitView(kind, description + cut, sortedBy, sortedBy + "_desc", population, pageRows.OrderByDescending(key).ToList(), noHeads);
    }
}
