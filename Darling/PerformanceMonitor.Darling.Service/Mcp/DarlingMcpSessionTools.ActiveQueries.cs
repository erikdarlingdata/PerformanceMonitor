using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>The two other answers of get_active_queries: the wait drill-down (#12805) and the snapshot list (#6302).</summary>
public sealed partial class DarlingMcpSessionTools
{
    /// <summary>The newest rows of a window the wait drill-down reads, the Viewer's Active Queries cap.</summary>
    private const int DrillDownRowCap = 1000;

    private sealed record WaitView(
        string Kind, string Description, string? SortedBy, string Order, long Total,
        List<DarlingSessionReader.ActiveQueryRow> Rows,
        Dictionary<(DateTime, int, string), WaitDrillDownHelper.HeadBlockerInfo> Heads);

    /// <summary>
    /// #12805: the rows of the apps' wait drill-down, from <paramref name="page"/> (every query of the window for a brief wait, else the
    /// waiters). Lock waits walk the blocking chains over every row of the window, the monitor's included, and answer the head blockers.
    /// </summary>
    private static async Task<WaitView> WaitViewAsync(
        NpgsqlDataSource postgres, int serverId, DateTime from, DateTime to, WaitDrillDownHelper.WaitClassification waitClass,
        DarlingSessionReader.ActiveQueriesPage page, CancellationToken cancellationToken)
    {
        var description = waitClass.Description.Replace(" \u2014 showing ", ": ").Replace(" \u2014 ", ": ") + ".";
        var capNote = page.Rows.Count < page.PopulationCount
            ? string.Create(System.Globalization.CultureInfo.InvariantCulture, $" Showing the newest {page.Rows.Count:N0} of {page.PopulationCount:N0}.")
            : "";
        var noHeads = new Dictionary<(DateTime, int, string), WaitDrillDownHelper.HeadBlockerInfo>();

        if (waitClass.Category == WaitDrillDownHelper.WaitCategory.Chain)
        {
            var all = await DarlingSessionReader.GetActiveQueriesAsync(
                postgres, serverId, from, to, DrillDownRowCap, DatabaseFilter.All, blockingOnly: false, waitType: null, cancellationToken, includeMonitor: true);
            if (all.Rows.Count < all.PopulationCount)
                capNote = string.Create(System.Globalization.CultureInfo.InvariantCulture, $" Blocking chains read from the newest {all.Rows.Count:N0} of {all.PopulationCount:N0} snapshots.");

            var chains = WaitDrillDownHelper.WalkBlockingChains(page.Rows.Select(ToSnapshotInfo), all.Rows.Select(ToSnapshotInfo),
                sessionIdsPerDatabase: await DarlingEngineCapability.EngineEditionAsync(postgres, serverId, cancellationToken) == PerformanceMonitor.Collectors.CollectorEngineCapability.AzureSqlDatabaseEngineEdition);
            var byKey = all.Rows.GroupBy(r => (r.CollectionTime, r.SessionId, r.DatabaseName ?? "")).ToDictionary(g => g.Key, g => g.First());
            var headRows = chains.Where(h => byKey.ContainsKey((h.CollectionTime, h.SessionId, h.DatabaseName))).Select(h => byKey[(h.CollectionTime, h.SessionId, h.DatabaseName)]).ToList();
            if (headRows.Count == 0)
                return new WaitView("head_blockers", description + " No blocking chains found, showing waiters." + capNote, null, "collection_time_desc", page.PopulationCount, page.Rows, noHeads);

            return new WaitView("head_blockers", description + capNote, null, "blocked_session_count_desc", headRows.Count, headRows,
                chains.ToDictionary(h => (h.CollectionTime, h.SessionId, h.DatabaseName)));
        }

        var (sortedBy, key) = waitClass.SortProperty switch
        {
            "CpuTimeMs" => ("cpu_time_ms", (Func<DarlingSessionReader.ActiveQueryRow, double>)(r => r.CpuTimeMs)),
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
        return new WaitView(kind, description + capNote, sortedBy, sortedBy + "_desc", page.PopulationCount, page.Rows.OrderByDescending(key).ToList(), noHeads);
    }

    private static WaitDrillDownHelper.SnapshotInfo ToSnapshotInfo(DarlingSessionReader.ActiveQueryRow row) => new()
    {
        SessionId = row.SessionId,
        BlockingSessionId = row.BlockingSessionId,
        CollectionTime = row.CollectionTime,
        DatabaseName = row.DatabaseName ?? "",
    };

    /// <summary>
    /// get_active_queries with snapshots_only (#6302): the distinct capture instants in the window, newest first, each with the rows it
    /// holds under the filters. <paramref name="limit"/> caps the snapshots, asked for one past so truncation is observed.
    /// </summary>
    private static async Task<string> SnapshotListAsync(
        NpgsqlDataSource postgres, (int ServerId, string ServerName, string DisplayName) resolved, int hoursBack, DateTime now, int limit, DatabaseFilter databases,
        bool blockingOnly, string? waitFilter, QueryTagFilter? tags, string? databaseEcho, bool includeMonitor, CancellationToken cancellationToken)
    {
        var page = await DarlingSessionReader.GetActiveQuerySnapshotsAsync(
            postgres, resolved.ServerId, now.AddHours(-hoursBack), now, limit + 1, databases, blockingOnly, waitFilter, tags, includeMonitor, cancellationToken);
        if (page.Snapshots.Count == 0)
        {
            if (!databases.IsAll || blockingOnly || waitFilter != null)
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, McpHelpers.Status(
                    "empty",
                    $"No active query snapshots on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))} matched "
                    + DescribeActiveQueryFilters(databases, blockingOnly, waitFilter) + "." + MonitorLeftOutNote(includeMonitor)), cancellationToken, now.AddHours(-hoursBack), snapshotCollector: "query_snapshots");
            return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_snapshots", cancellationToken)
                /* #10204: the snapshots_only list answers as the rows read does. */
                ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_snapshots", cancellationToken)
                ?? await DarlingRuntimePrecondition.NeverRanAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_snapshots",
                    await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, McpHelpers.Status("empty", "No active query snapshots found in the requested time range." + MonitorLeftOutNote(includeMonitor)), cancellationToken, now.AddHours(-hoursBack), snapshotCollector: "query_snapshots"), cancellationToken);
        }

        var truncated = page.Snapshots.Count > limit;
        var shown = truncated ? page.Snapshots.GetRange(0, limit) : page.Snapshots;
        return JsonSerializer.Serialize(new
        {
            server = resolved.DisplayName,
            hours_back = hoursBack,
            filters_applied = new { database_name = databaseEcho, blocking_only = blockingOnly, wait_type = waitFilter },
            /* The filtered population's snapshot count, from the same statement as the list. */
            total_snapshot_times = page.SnapshotCount,
            truncated,
            order = "collection_time_desc",
            snapshots = shown.Select(x => new { collection_time = McpHelpers.FormatUtcInstant(x.CollectionTime), row_count = x.RowCount }).ToList()
        }, McpHelpers.JsonOptions);
    }
}
