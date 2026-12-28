using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>The two other answers of get_active_queries: the wait drill-down (#12805) and the snapshot list (#6302).</summary>
public sealed partial class DarlingMcpSessionTools
{
    /// <summary>The rows of a window the wait drill-down reads, the Viewer's cap.</summary>
    private const int DrillDownRowCap = 1000;

    private sealed record WaitView(
        string Kind, string Description, string? SortedBy, string Order, long Total,
        List<DarlingSessionReader.ActiveQueryRow> Rows,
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
    /// and says which snapshots were read (Cut).
    /// </summary>
    private static async Task<(WaitView? View, string Cut)> HeadBlockerViewAsync(
        NpgsqlDataSource postgres, int serverId, DateTime from, DateTime to, WaitDrillDownHelper.WaitClassification waitClass, string waitType,
        DatabaseFilter databases, QueryTagFilter? tags, bool includeMonitor, CancellationToken cancellationToken)
    {
        var chains = await BlockingChainReader.ReadAsync(postgres, serverId, from, to, waitType, databases, tags, includeMonitor, McpCommandDeadlines.ReadSeconds, cancellationToken);
        var cut = CutSentence(chains.CutText(RankedFrom));
        if (chains.Heads.Count == 0) return (null, cut);

        var heads = chains.ShownHeads;
        var byKey = (await DarlingSessionReader.GetHeadBlockerRowsAsync(postgres, serverId, chains, cancellationToken))
            .GroupBy(r => chains.Key(r.CollectionTime, r.SessionId, r.DatabaseName)).ToDictionary(g => g.Key, g => g.First());
        var rows = heads.Select(h => byKey.TryGetValue(chains.Key(h.CollectionTime, h.SessionId, h.DatabaseName), out var row) ? row : HeadWithoutRequest(h)).ToList();
        return (new WaitView("head_blockers", WaitDescription(waitClass) + cut, null, "blocked_session_count_desc", chains.Heads.Count, rows,
            heads.Zip(rows).ToDictionary(p => (p.Second.CollectionTime, p.Second.SessionId, p.Second.DatabaseName ?? ""), p => p.First)), cut);
    }

    private static DarlingSessionReader.ActiveQueryRow HeadWithoutRequest(WaitDrillDownHelper.HeadBlockerInfo head) =>
        new(head.CollectionTime, head.SessionId, head.DatabaseName.Length == 0 ? null : head.DatabaseName, head.StatusWithoutRequest, 0, 0, null, 0, 0, 0, null, 0, 0, 0, 0, 0, null, 0, null, null, null, null)
        {
            IsHeadBlocker = true,
        };

    /// <summary>
    /// #12805: the rows of the apps' wait drill-down, from <paramref name="page"/>: every query of the window for a brief wait, else the
    /// waiters, cut by the figure the view sorts by. For a lock wait it is the waiters of a window with no blocking chain.
    /// </summary>
    private static WaitView PageView(WaitDrillDownHelper.WaitClassification waitClass, DarlingSessionReader.ActiveQueriesPage page, string chainCut)
    {
        var description = WaitDescription(waitClass);
        var noHeads = new Dictionary<(DateTime, int, string), WaitDrillDownHelper.HeadBlockerInfo>();
        if (waitClass.Category == WaitDrillDownHelper.WaitCategory.Chain)
        {
            var newest = page.Rows.Count < page.PopulationCount
                ? string.Create(System.Globalization.CultureInfo.InvariantCulture, $" Showing the newest {page.Rows.Count:N0} of {page.PopulationCount:N0}.")
                : "";
            description = WaitDrillDownHelper.AnswerText(WaitDrillDownHelper.NoChainDescription, waitClass.Category);
            return new WaitView("head_blockers", description + " No blocking chains found, showing waiters." + chainCut + newest, null, "collection_time_desc", page.PopulationCount, page.Rows, noHeads);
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
        var cut = CutSentence(WaitDrillDownHelper.RankedCutText(waitClass.SortProperty, page.Rows.Count, page.PopulationCount, RankedFrom));
        return new WaitView(kind, description + cut, sortedBy, sortedBy + "_desc", page.PopulationCount, page.Rows.OrderByDescending(key).ToList(), noHeads);
    }

    /// <summary>
    /// get_active_queries with snapshots_only (#6302): the distinct capture instants in the window, newest first, each with the rows it
    /// holds under the filters. <paramref name="limit"/> caps the snapshots, asked for one past so truncation is observed.
    /// </summary>
    private static async Task<string> SnapshotListAsync(
        NpgsqlDataSource postgres, (int ServerId, string ServerName, string DisplayName) resolved, int hoursBack, DateTime now, int limit, DatabaseFilter databases,
        bool blockingOnly, string? waitFilter, QueryTagFilter? tags, string? databaseEcho, bool includeMonitor, ILogger? logger, CancellationToken cancellationToken)
    {
        /* #13703: a picked database that the newest run did not read is not in that snapshot, so the list opens on an older one. */
        var incomplete = await SnapshotIncompleteAsync(postgres, resolved.ServerId, null, now.AddHours(-hoursBack), now, databases, includeMonitor, logger, cancellationToken);
        var page = await DarlingSessionReader.GetActiveQuerySnapshotsAsync(
            postgres, resolved.ServerId, now.AddHours(-hoursBack), now, limit + 1, databases, blockingOnly, waitFilter, tags, includeMonitor, cancellationToken);
        if (page.Snapshots.Count == 0)
        {
            /* #13720: every run of the range decides, since one that read the picked database and found nothing makes the answer empty. The newest
               capture speaks for the range only when the runs told nothing. */
            var range = await SnapshotRangeAsync(postgres, resolved.ServerId, now.AddHours(-hoursBack), now, databases, logger, cancellationToken);
            if (incomplete != null && range.Text is null)
                return McpHelpers.Status(
                    "unavailable",
                    $"{incomplete} No active query snapshots on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}"
                    + (!databases.IsAll || blockingOnly || waitFilter != null ? " matched " + DescribeActiveQueryFilters(databases, blockingOnly, waitFilter) : " held a row to show")
                    + "." + MonitorLeftOutNote(includeMonitor),
                    new { snapshot_incomplete = incomplete });
            if (!databases.IsAll || blockingOnly || waitFilter != null)
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, range.EmptyAnswer(
                    $"No active query snapshots on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))} matched "
                    + DescribeActiveQueryFilters(databases, blockingOnly, waitFilter) + "." + MonitorLeftOutNote(includeMonitor)), cancellationToken, now.AddHours(-hoursBack), snapshotCollector: "query_snapshots");
            return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_snapshots", cancellationToken)
                /* #10204: the snapshots_only list answers as the rows read does. */
                ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_snapshots", (now.AddHours(-hoursBack), now), cancellationToken)
                ?? await DarlingRuntimePrecondition.NeverRanAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_snapshots",
                    await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, range.EmptyAnswer("No active query snapshots found in the requested time range." + MonitorLeftOutNote(includeMonitor)), cancellationToken, now.AddHours(-hoursBack), snapshotCollector: "query_snapshots"), cancellationToken);
        }

        var truncated = page.Snapshots.Count > limit;
        var shown = truncated ? page.Snapshots.GetRange(0, limit) : page.Snapshots;
        var node = JsonSerializer.SerializeToNode(new
        {
            server = resolved.DisplayName,
            hours_back = hoursBack,
            filters_applied = new { database_name = databaseEcho, blocking_only = blockingOnly, wait_type = waitFilter },
            /* The filtered population's snapshot count, from the same statement as the list. */
            total_snapshot_times = page.SnapshotCount,
            truncated,
            order = "collection_time_desc",
            snapshots = shown.Select(x => new { collection_time = McpHelpers.FormatUtcInstant(x.CollectionTime), row_count = x.RowCount }).ToList()
        }, McpHelpers.JsonOptions)!.AsObject();
        if (incomplete != null) node["snapshot_incomplete"] = incomplete;
        return node.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>#13720: what the snapshot runs of the range did not read. Only an Azure SQL Database server is read database by database.</summary>
    private static Task<SnapshotRangeReach> SnapshotRangeAsync(
        NpgsqlDataSource postgres, int serverId, DateTime from, DateTime to, DatabaseFilter databases, ILogger? logger, CancellationToken cancellationToken) =>
        ExplainingRead.OrElseAsync(
            async ct => await DarlingEngineCapability.EngineEditionAsync(postgres, serverId, ct) == CollectorEngineCapability.AzureSqlDatabaseEngineEdition
                ? await SnapshotRunNotes.ReadRangeAsync(postgres, serverId, from, to, databases.Names, McpCommandDeadlines.ReadSeconds, ct)
                : SnapshotRangeReach.Complete,
            SnapshotRangeReach.Complete,
            ex => logger?.LogWarning(ex, "The runs behind a range of query snapshots could not be read, so {Tool} answers without what they left out.", "get_active_queries"),
            cancellationToken);

    /// <summary>
    /// #13703: the sentence for a snapshot whose run did not read every database that was asked for, or null. <paramref name="snapshotAt"/> is
    /// the snapshot, or null for the newest one in the window. Only an Azure SQL Database server is read database by database.
    /// </summary>
    private static Task<string?> SnapshotIncompleteAsync(
        NpgsqlDataSource postgres, int serverId, DateTime? snapshotAt, DateTime from, DateTime to, DatabaseFilter databases, bool includeMonitor,
        ILogger? logger, CancellationToken cancellationToken) =>
        ExplainingRead.OrElseAsync<string?>(
            async ct =>
            {
                if (await DarlingEngineCapability.EngineEditionAsync(postgres, serverId, ct) != PerformanceMonitor.Collectors.CollectorEngineCapability.AzureSqlDatabaseEngineEdition
                    || (snapshotAt ?? await SnapshotRunNotes.NewestCaptureAsync(postgres, serverId, from, to, includeMonitor, McpCommandDeadlines.ReadSeconds, ct)) is not { } captured)
                {
                    return null;
                }

                var reach = await SnapshotRunNotes.ReadAsync(postgres, serverId, captured, McpCommandDeadlines.ReadSeconds, ct);
                return reach?.MissingText(databases.Names) is { } missing
                    ? $"{(snapshotAt is null ? $"The newest snapshot ({McpHelpers.FormatUtcInstant(captured)})" : "This snapshot")} is not complete: {missing}."
                    : null;
            },
            null,
            ex => logger?.LogWarning(ex, "The run behind a query snapshot could not be read, so {Tool} answers without what it left out.", "get_active_queries"),
            cancellationToken);
}
