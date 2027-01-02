/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>What both products' <see cref="WatchedRange"/> reads take from the collector definitions (#12948).</summary>
public static class CollectorWatchRules
{
    /// <summary>
    /// The feed a collector belongs to: collectors of which any one can show what a read looks for (<see cref="WatchVerdict.Either"/>) share
    /// one, and every other collector is its own (#14517).
    /// </summary>
    public static string FeedOf(string collectorName) =>
        CollectorScheduleDefaults.BlockingCollectors.Contains(collectorName) ? CollectorScheduleDefaults.BlockingCollectors[0] : collectorName;

    /// <summary>
    /// Collectors a read asks to qualify what another collector stored: the engine, the databases in scope, a setting, a restart, a label.
    /// The order matters, because one that only supports one read holds the data of another: what supports the most reads comes first (#14517).
    /// </summary>
    private static readonly string[][] s_supportingCollectors =
    [
        ["server_properties"],
        ["ag_replica_states", "ag_database_replica_states", "dag_link_states", "dag_link_db_states"],
        ["database_states"], ["agent_status"], ["server_config"], ["database_config"], ["database_size_stats"],
        ["query_store_health"], ["query_store_forced_plans"], ["object_dependencies"], ["wait_stats"], ["memory_clerks"],
        ["instance_cloud_state", "instance_cloud_metrics"],
        ["pg_extension_availability"], ["pg_server_config"], ["pg_write_stats"], ["pg_database_size_stats"], ["pg_table_bloat_stats"],
        ["pg_index_usage_stats"], ["pg_plan_capture_readiness"], ["pg_statement_stats"], ["pg_instance_cluster", "pg_instance_metrics"],
    ];

    /// <summary>The collectors whose data a tool's empty answer is about, for the tools <see cref="s_supportingCollectors"/> gets wrong (#14590).</summary>
    private static readonly Dictionary<string, string[]> s_dataCollectorsByTool = new(StringComparer.Ordinal)
    {
        ["get_pg_query_detail"] = ["pg_statement_stats"],
        ["get_query_store_clutter"] = ["query_store", "query_store_health"],
        ["get_pg_index_gaps"] = ["pg_index_gaps"],
        ["get_pg_index_candidates"] = ["pg_predicate_stats", "pg_index_gaps"],
        ["get_pg_top_functions"] = ["pg_function_stats"],
        ["get_top_queries_by_cpu"] = ["query_stats"],
        ["get_cpu_by_database"] = ["query_stats"],
    };

    /// <summary>Takes out of <paramref name="collectors"/> the ones that only support the read of <paramref name="toolName"/>. A supporting
    /// collector that is all the read asked holds its data and stays, so a set is never emptied.</summary>
    public static void KeepDataCollectors(HashSet<string> collectors, string? toolName)
    {
        ArgumentNullException.ThrowIfNull(collectors);
        if (toolName is not null && s_dataCollectorsByTool.TryGetValue(toolName, out var own) && collectors.Overlaps(own))
        {
            collectors.IntersectWith(own);
            return;
        }

        foreach (var supporting in s_supportingCollectors)
        {
            if (!collectors.IsSubsetOf(supporting))
            {
                collectors.ExceptWith(supporting);
            }
        }
    }

    /// <summary>
    /// The time up to which an answer is complete (#14517), from the newest good run of each collector it read: the oldest feed among those
    /// that ran at or after <paramref name="windowStart"/>, where a feed is as new as the newest of its collectors. With none there, or no
    /// start, the newest of all. Null for no runs.
    /// </summary>
    public static DateTime? CompleteTo(IReadOnlyDictionary<string, DateTime> newestRuns, DateTime? windowStart)
    {
        ArgumentNullException.ThrowIfNull(newestRuns);
        if (newestRuns.Count == 0)
        {
            return null;
        }

        var feeds = newestRuns.GroupBy(run => FeedOf(run.Key), run => run.Value).Select(feed => feed.Max()).ToList();
        var inWindow = feeds.Where(newest => newest >= windowStart).ToList();
        return inWindow.Count > 0 ? inWindow.Min() : feeds.Max();
    }

    /// <summary>
    /// A run that looked: SUCCESS, and neither one that gave up at its time budget nor a blocked process report run on a server whose
    /// threshold is 0, which raises no report to read, nor one whose note says that it did not ask its source and that stored nothing (#13242). Reads <c>status</c>, <c>rows_collected</c> and <c>error_message</c>.
    /// </summary>
    public const string GoodRunPredicateSql =
        "(status = 'SUCCESS' AND NOT COALESCE(" + EnumeratedCollectorDriver.AbandonedByNotePredicateSql + ", false)"
        + " AND NOT " + ThresholdOffPredicateSql + " AND NOT " + DidNotLookPredicateSql + ")";

    private const string PartReadMark = "cloud_events_part_read=1";

    /// <summary>The run note of a cloud events read that left a part of its window unread (#13386), or null for a null <paramref name="note"/>.</summary>
    public static string? PartReadNote(string? note) => note is null ? null : $"[{PartReadMark}] {note}";

    /// <summary>A good run with a <see cref="PartReadNote"/>: it looked and its rows count, but it does not prove its range quiet (#13386).
    /// Reads <c>status</c> and <c>error_message</c>.</summary>
    public const string PartReadRunPredicateSql =
        "(status = 'SUCCESS' AND COALESCE(error_message, '') LIKE '%[" + PartReadMark + "]%')";

    /// <summary>A good run after which its source still holds events that no run has read (#14164). A later good run without the mark has read
    /// them all. Reads <c>status</c> and <c>error_message</c>.</summary>
    public const string BehindRunPredicateSql =
        "(status = 'SUCCESS' AND COALESCE(error_message, '') LIKE '%" + AgentActivityCollector.HasMoreMeasurement + "=1%')";

    /// <summary>How Lite's logged message starts when a capture session could not be created or started, before the session's kind.
    /// A run that could not connect starts in another way, because its session can still be recording (#14254).</summary>
    public const string SessionEnsureFailed = "Failed to ensure ";

    /// <summary>How Lite's logged message starts when a capture session's read was refused, before the session's kind.</summary>
    public const string SessionReadFailed = "Failed to read ";

    /// <summary>What follows the session's kind in both messages, before the server's own text.</summary>
    public const string SessionFailedSubject = " XE session: ";

    /// <summary>A run after which nothing was recorded for a later run to catch up on: the capture session is missing, or the blocked
    /// process threshold is 0 (#12948). Reads <c>status</c> and <c>error_message</c>.</summary>
    public const string LostRunPredicateSql =
        "(status = 'SESSION_MISSING' OR " + ThresholdOffPredicateSql + " OR " + SessionUnavailablePredicateSql + ")";

    /// <summary>A run whose capture session was created or restarted since the run before (#13020), or whose SQL Server restarted and emptied
    /// the ring buffer it reads (#13026), so it caught up on nothing older than that. Reads <c>error_message</c>. LIKE takes each underscore as
    /// any character, and no other label fits any of these patterns.</summary>
    public const string RestartedRunPredicateSql =
        "(COALESCE(error_message, '') LIKE '%" + RingBufferLossAccounting.UnknownMeasurement + "=%'"
        + " OR COALESCE(error_message, '') LIKE '%" + XeShredGate.SessionRestartedMeasurement + "=%'"
        + " OR COALESCE(error_message, '') LIKE '%" + MemoryPressureEventsCollector.ServerRestartedMeasurement + "=%')";

    /// <summary>Both products log a session they could not create as PERMISSIONS, and Lite also as ERROR, so the message tells. A refused
    /// read counts only when the session is not running: a session the login cannot read still records (#12948).</summary>
    private const string SessionUnavailablePredicateSql =
        "(status IN ('PERMISSIONS', 'ERROR') AND (COALESCE(error_message, '') LIKE '" + SessionEnsureFailed + "%" + SessionFailedSubject + "%'"
        + " OR COALESCE(error_message, '') LIKE '" + SessionReadFailed + "%" + SessionFailedSubject + "XE session [%] is not running%'"
        + " OR COALESCE(error_message, '') LIKE '%XE session%could not be created%because the monitoring login lacks%'))";

    /// <summary>A run that stored rows did look, even when a part of it was refused.</summary>
    private const string DidNotLookPredicateSql =
        "(COALESCE(rows_collected, 0) = 0 AND COALESCE(error_message, '') LIKE '%" + CollectorHealthClassifier.DidNotLookNoteWords + "%')";

    private const string ThresholdOffPredicateSql =
        "(COALESCE(error_message, '') LIKE '%" + BlockedProcessReportCollector.ThresholdOffMeasurement + "=1%')";

    /// <summary>True when the collector's next run stores what happened since its last one, so a hole between runs hides nothing.</summary>
    public static bool CatchesUp(string collectorName) =>
        CollectorCatalog.Find(collectorName) is { WatermarkColumn: not null } or { ResumesFromStoredPosition: true };

    /// <summary>How far back that run reads at most, or null for no limit. query_store clamps its watermark, and AWS keeps
    /// 14 days of RDS events, less an hour so that a read never asks for what has just aged out (#13242). The Azure and Google event reads stop there too.
    /// <para>AWS: https://docs.aws.amazon.com/AmazonRDS/latest/APIReference/API_DescribeEvents.html. Azure keeps 90 days, so the read is the limit:
    /// https://learn.microsoft.com/en-us/azure/azure-monitor/platform/activity-log#retention-period. Google documents no limit, so the read counts there too (#13524).</para>
    /// <para>cpu_utilization: SQL Server's ring buffer holds 256 one-minute records (#14261). An Azure SQL Database is read from
    /// sys.dm_db_resource_stats, which holds about an hour (#14611). <paramref name="azureSqlDatabase"/> changes no other collector.</para></summary>
    public static TimeSpan? MaxCatchup(string collectorName, bool azureSqlDatabase) =>
        string.Equals(collectorName, QueryStoreCollector.Instance.Name, StringComparison.OrdinalIgnoreCase) ? WatermarkPolicy.MaxCatchup
        : string.Equals(collectorName, InstanceCloudEventsCollector.Instance.Name, StringComparison.OrdinalIgnoreCase)
            || string.Equals(collectorName, PgInstanceEventsCollector.Instance.Name, StringComparison.OrdinalIgnoreCase) ? TimeSpan.FromDays(14) - TimeSpan.FromHours(1)
        : string.Equals(collectorName, CpuUtilizationCollector.Instance.Name, StringComparison.OrdinalIgnoreCase) ? TimeSpan.FromHours(azureSqlDatabase ? 1 : 4)
        : null;
}
