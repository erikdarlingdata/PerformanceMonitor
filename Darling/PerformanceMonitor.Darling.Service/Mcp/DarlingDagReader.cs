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
using System.Text.Json;
using System.Text.Json.Serialization;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Shapes the distributed availability group (DAG) link rows (#12342) into the <c>distributed_ags</c> section of the AG health
/// answer, the one <c>/api/ag</c> and <c>get_ag_health</c> share. Pure, so the grouping and the bands test over fixture rows.
///
/// <para>One view per (reporting server, DAG), the AG read's own "one server's view" grain: the global primary lists the DAG's two
/// member groups (itself and the forwarder), the forwarder lists its own side. A DAG's member is an availability GROUP, so
/// <c>member_ag_name</c> is a group name. The link row of a view is the SECONDARY member's row when there is one (the global
/// primary's row for the forwarder is the link as the primary sees it, the forwarder's own row is the link as the forwarder sees
/// it), else the first remote member, else the first row. Its connected state and synchronization health are the link's.</para>
///
/// <para>The band, the stale flag and the worst lag come from <see cref="DagLinkTopology"/>, the rule the Viewer and Lite apply to the
/// same rows (#12377): a DISCONNECTED or NOT_HEALTHY link reads Critical, a view older than <see cref="ServerHealthThresholds.OfflineThreshold"/>
/// reads Stale and at least Warning (a Critical band stays Critical), and the worst lag leaves suspended databases out. Databases are
/// listed worst first and capped when a byte budget applies, with the full count and the worst lag over every database kept.</para>
/// </summary>
internal static class DarlingDagReader
{
    /// <summary>The MCP answer keeps its DAG section inside this many bytes (a quarter of <see cref="McpResponseBudget.DefaultBytes"/>), so the section cannot crowd the ordinary groups out.</summary>
    public const int SectionByteBudget = McpResponseBudget.DefaultBytes / 4;

    /// <summary>Databases listed per view when a byte budget applies. The view still carries the database count, the worst lag and the newest commit over all of them.</summary>
    public const int BudgetedDatabasesPerView = 8;

    public static async System.Threading.Tasks.Task<DagSection> ReadAsync(
        Npgsql.NpgsqlDataSource postgres, int? serverIdFilter, DateTime nowUtc, int? sectionByteBudget, System.Threading.CancellationToken cancellationToken)
    {
        var links = await DarlingDagLinkReader.GetLinkStatesAsync(postgres, serverIdFilter, nowUtc, cancellationToken);
        if (links.Count == 0)
        {
            return DagSection.Empty;
        }

        var databases = await DarlingDagLinkReader.GetLinkDatabaseStatesAsync(postgres, serverIdFilter, nowUtc, cancellationToken);
        return Build(links, databases, nowUtc, sectionByteBudget);
    }

    internal static DagSection Build(
        IReadOnlyList<DarlingDagLinkReader.LinkStateRow> links,
        IReadOnlyList<DarlingDagLinkReader.LinkDatabaseStateRow> databases,
        DateTime nowUtc,
        int? sectionByteBudget)
    {
        var databasesByView = databases
            .GroupBy(d => (d.ServerId, Key(d.DagName)))
            .ToDictionary(g => g.Key, g => g.ToList());

        var views = new List<DistributedAgView>();
        foreach (var group in links.GroupBy(l => (l.ServerId, Key(l.DagName))))
        {
            var rows = group.ToList();
            databasesByView.TryGetValue(group.Key, out var dbRows);
            views.Add(BuildView(rows, dbRows ?? new List<DarlingDagLinkReader.LinkDatabaseStateRow>(), nowUtc, sectionByteBudget is not null));
        }

        views.Sort(CompareViews);
        var total = views.Count;
        if (sectionByteBudget is not int budget)
        {
            return new DagSection(views, total, false);
        }

        var kept = new List<DistributedAgView>();
        var running = 2; // the array brackets
        foreach (var view in views)
        {
            var bytes = System.Text.Encoding.UTF8.GetByteCount(JsonSerializer.Serialize(view, DarlingAgReader.JsonOptions)) + (kept.Count == 0 ? 0 : 1);
            if (kept.Count > 0 && running + bytes > budget)
            {
                continue;
            }

            running += bytes;
            kept.Add(view);
        }

        return new DagSection(kept, total, kept.Count < total);
    }

    private static DistributedAgView BuildView(
        List<DarlingDagLinkReader.LinkStateRow> rows, List<DarlingDagLinkReader.LinkDatabaseStateRow> dbRows, DateTime nowUtc, bool capDatabases)
    {
        var first = rows[0];
        var members = rows.Select(ToMember).ToList();
        var linkIndex = rows.FindIndex(r => string.Equals(r.RoleDesc, "SECONDARY", StringComparison.OrdinalIgnoreCase));
        if (linkIndex < 0)
        {
            linkIndex = Math.Max(0, rows.FindIndex(r => r.IsLocal != true));
        }

        var local = members.FirstOrDefault(m => m.IsLocal == true);
        var remote = members.FirstOrDefault(m => m.IsLocal != true);
        var link = members[linkIndex];

        var modeByMember = rows
            .GroupBy(r => r.MemberAgName ?? "")
            .ToDictionary(g => g.Key, g => g.First().AvailabilityModeDesc, StringComparer.Ordinal);
        var dbViews = dbRows
            .Select(d => ToDatabaseView(d, modeByMember.TryGetValue(d.MemberAgName ?? "", out var mode) ? mode : null))
            .OrderByDescending(d => d.SynchronizationStateSeverity)
            .ThenByDescending(d => d.SecondaryLagSeconds ?? -1)
            .ThenBy(d => d.DatabaseName, StringComparer.Ordinal)
            .ThenBy(d => d.MemberAgName, StringComparer.Ordinal)
            .ToList();

        /* #12377: the band, the stale flag and the worst lag are the shared DagLinkTopology rule, the one the Viewer and Lite apply to the
           same rows: a stale view keeps its Critical band and suspended databases are left out of the worst lag. */
        var shared = DagLinkTopology.BuildLinks(rows.Select(ToSharedLink).ToList(), dbRows.Select(ToSharedDatabase).ToList(), nowUtc).Single();
        var worst = shared.Severity;
        var isStale = shared.IsStale;

        var listed = capDatabases && dbViews.Count > BudgetedDatabasesPerView ? dbViews.Take(BudgetedDatabasesPerView).ToList() : dbViews;
        return new DistributedAgView
        {
            ServerId = first.ServerId,
            ServerName = first.ServerName,
            DagName = first.DagName,
            GroupId = rows.Select(r => r.GroupId).FirstOrDefault(g => !string.IsNullOrWhiteSpace(g)),
            CollectionTime = first.CollectionTime,
            DatabaseCollectionTime = dbRows.Count > 0 ? dbRows[0].CollectionTime : null,
            LocalGroup = local?.MemberAgName,
            RemoteGroup = remote?.MemberAgName,
            LinkConnectedState = link.ConnectedStateDesc,
            LinkConnectedStateSeverity = link.ConnectedStateSeverity,
            LinkSynchronizationHealth = link.SynchronizationHealthDesc,
            LinkSynchronizationHealthSeverity = link.SynchronizationHealthSeverity,
            Severity = worst,
            SeverityLabel = isStale ? "Stale" : DarlingAgReader.SeverityLabel(worst),
            IsStale = isStale,
            Members = members,
            DatabaseCount = dbViews.Count,
            WorstSecondaryLagSeconds = shared.WorstLagSeconds,
            LatestCommitTime = dbViews.Max(d => d.LastCommitTime),
            DatabasesTruncated = listed.Count < dbViews.Count,
            Databases = listed,
        };
    }

    private static DagLinkRow ToSharedLink(DarlingDagLinkReader.LinkStateRow row) => new()
    {
        ServerId = row.ServerId,
        ServerName = row.ServerName,
        CollectionTime = row.CollectionTime,
        DagName = row.DagName,
        MemberAgName = row.MemberAgName,
        RoleDesc = row.RoleDesc,
        OperationalStateDesc = row.OperationalStateDesc,
        ConnectedStateDesc = row.ConnectedStateDesc,
        SynchronizationHealthDesc = row.SynchronizationHealthDesc,
        AvailabilityModeDesc = row.AvailabilityModeDesc,
        IsLocal = row.IsLocal,
        LastConnectErrorNumber = row.LastConnectErrorNumber is { } n ? (int)n : null,
        LastConnectErrorDescription = row.LastConnectErrorDescription,
        LastConnectErrorTime = row.LastConnectErrorTime,
    };

    private static DagLinkDatabaseRow ToSharedDatabase(DarlingDagLinkReader.LinkDatabaseStateRow row) => new()
    {
        ServerId = row.ServerId,
        ServerName = row.ServerName,
        CollectionTime = row.CollectionTime,
        DagName = row.DagName,
        MemberAgName = row.MemberAgName,
        DatabaseName = row.DatabaseName,
        IsLocal = row.IsLocal,
        SynchronizationStateDesc = row.SynchronizationStateDesc,
        SynchronizationHealthDesc = row.SynchronizationHealthDesc,
        IsSuspended = row.IsSuspended,
        SuspendReasonDesc = row.SuspendReasonDesc,
        LogSendQueueKb = row.LogSendQueueSize,
        LogSendRateKbPerSec = row.LogSendRate,
        RedoQueueKb = row.RedoQueueSize,
        RedoRateKbPerSec = row.RedoRate,
        SecondaryLagSeconds = row.SecondaryLagSeconds,
        LastCommitTime = row.LastCommitTime,
        LastHardenedTime = row.LastHardenedTime,
    };

    private static DagMemberView ToMember(DarlingDagLinkReader.LinkStateRow row)
    {
        var syncHealth = AgTopology.SynchronizationHealthSeverity(row.SynchronizationHealthDesc);
        var connected = AgTopology.ConnectedStateSeverity(row.ConnectedStateDesc);
        var operational = AgTopology.OperationalStateSeverity(row.OperationalStateDesc);
        var role = AgTopology.RoleSeverity(row.RoleDesc);
        var worst = new[] { syncHealth, connected, operational, role }.Max();
        return new DagMemberView
        {
            MemberAgName = row.MemberAgName,
            RoleDesc = row.RoleDesc,
            IsLocal = row.IsLocal,
            ConnectedStateDesc = row.ConnectedStateDesc,
            ConnectedStateSeverity = connected,
            SynchronizationHealthDesc = row.SynchronizationHealthDesc,
            SynchronizationHealthSeverity = syncHealth,
            OperationalStateDesc = row.OperationalStateDesc,
            OperationalStateSeverity = operational,
            Severity = worst,
            AvailabilityModeDesc = row.AvailabilityModeDesc,
            FailoverModeDesc = row.FailoverModeDesc,
            SeedingModeDesc = row.SeedingModeDesc,
            EndpointUrl = row.EndpointUrl,
            /* #12342: error number 0 is a link with no error (a real DAG reads 0, not NULL), so none of the three fields is reported for it. */
            LastConnectErrorNumber = row.LastConnectErrorNumber == 0 ? null : row.LastConnectErrorNumber,
            LastConnectErrorDescription = row.LastConnectErrorNumber == 0 ? null : row.LastConnectErrorDescription,
            LastConnectErrorTime = row.LastConnectErrorNumber == 0 ? null : row.LastConnectErrorTime,
        };
    }

    private static DagDatabaseView ToDatabaseView(DarlingDagLinkReader.LinkDatabaseStateRow row, string? availabilityMode) => new()
    {
        MemberAgName = row.MemberAgName,
        DatabaseName = row.DatabaseName,
        IsLocal = row.IsLocal,
        SynchronizationStateDesc = row.SynchronizationStateDesc,
        SynchronizationStateSeverity = AgTopology.DatabaseSyncSeverity(row.SynchronizationStateDesc, availabilityMode, row.IsSuspended),
        SynchronizationHealthDesc = row.SynchronizationHealthDesc,
        IsSuspended = row.IsSuspended,
        SuspendReasonDesc = row.SuspendReasonDesc,
        LogSendQueueKb = row.LogSendQueueSize,
        LogSendRateKbPerSec = row.LogSendRate,
        RedoQueueKb = row.RedoQueueSize,
        RedoRateKbPerSec = row.RedoRate,
        SecondaryLagSeconds = row.SecondaryLagSeconds,
        LastCommitTime = row.LastCommitTime,
        LastHardenedTime = row.LastHardenedTime,
    };

    /// <summary>Worst severity first, then the largest lag, then DAG name, then reporting server.</summary>
    private static int CompareViews(DistributedAgView a, DistributedAgView b)
    {
        var bySeverity = b.Severity.CompareTo(a.Severity);
        if (bySeverity != 0)
        {
            return bySeverity;
        }

        var byLag = (b.WorstSecondaryLagSeconds ?? -1).CompareTo(a.WorstSecondaryLagSeconds ?? -1);
        if (byLag != 0)
        {
            return byLag;
        }

        var byName = string.Compare(a.DagName ?? "", b.DagName ?? "", StringComparison.OrdinalIgnoreCase);
        return byName != 0 ? byName : string.Compare(a.ServerName, b.ServerName, StringComparison.OrdinalIgnoreCase);
    }

    private static string Key(string? name) => (name ?? "").ToUpperInvariant();
}

/// <summary>The built <c>distributed_ags</c> section: the views kept, how many the scope held, and whether the byte budget cut any.</summary>
internal sealed record DagSection(IReadOnlyList<DistributedAgView> Views, int Total, bool Truncated)
{
    public static DagSection Empty { get; } = new(Array.Empty<DistributedAgView>(), 0, false);
}

/// <summary>One reporting server's view of one distributed availability group (#12342): its two member groups, the link's state and the lag of each database.</summary>
public sealed class DistributedAgView
{
    [JsonPropertyName("server_name")] public string ServerName { get; init; } = "";
    [JsonPropertyName("server_id")] public int ServerId { get; init; }
    [JsonPropertyName("dag_name")] public string? DagName { get; init; }
    [JsonPropertyName("group_id")] public string? GroupId { get; init; }

    /// <summary>When the reporting server's newest link snapshot was taken (naive UTC).</summary>
    [JsonPropertyName("collection_time")] [JsonConverter(typeof(UtcInstantJsonConverter))] public DateTime CollectionTime { get; init; }

    /// <summary>When the newest database snapshot was taken, null when the link has no database rows.</summary>
    [JsonPropertyName("database_collection_time")] [JsonConverter(typeof(NullableUtcInstantJsonConverter))] public DateTime? DatabaseCollectionTime { get; init; }

    /// <summary>The member group this server hosts (the member row marked local), null when none is.</summary>
    [JsonPropertyName("local_group")] public string? LocalGroup { get; init; }

    /// <summary>The other member group, null when this view lists only the local one.</summary>
    [JsonPropertyName("remote_group")] public string? RemoteGroup { get; init; }

    /// <summary>The link's connected state: the SECONDARY member's row, as this server sees it.</summary>
    [JsonPropertyName("link_connected_state")] public string? LinkConnectedState { get; init; }
    [JsonPropertyName("link_connected_state_severity")] public HealthSeverity LinkConnectedStateSeverity { get; init; }
    [JsonPropertyName("link_synchronization_health")] public string? LinkSynchronizationHealth { get; init; }
    [JsonPropertyName("link_synchronization_health_severity")] public HealthSeverity LinkSynchronizationHealthSeverity { get; init; }

    [JsonPropertyName("severity")] public HealthSeverity Severity { get; init; }
    [JsonPropertyName("severity_label")] public string SeverityLabel { get; init; } = "";
    [JsonPropertyName("is_stale")] public bool IsStale { get; init; }

    [JsonPropertyName("members")] public IReadOnlyList<DagMemberView> Members { get; init; } = Array.Empty<DagMemberView>();

    /// <summary>How many database rows the link has, before any cap on the list below.</summary>
    [JsonPropertyName("database_count")] public int DatabaseCount { get; init; }

    /// <summary>The largest secondary lag over the link's databases that are not suspended, null when none reports one. A suspended database is reported as suspended, not as lag, so it is left out.</summary>
    [JsonPropertyName("worst_secondary_lag_seconds")] public long? WorstSecondaryLagSeconds { get; init; }

    /// <summary>The newest last_commit_time over every database of the link. It is the monitored server's own clock, serialized with no zone, not a UTC instant like collection_time.</summary>
    [JsonPropertyName("latest_commit_time")] public DateTime? LatestCommitTime { get; init; }

    [JsonPropertyName("databases_truncated")] public bool DatabasesTruncated { get; init; }

    /// <summary>The link's databases, worst first.</summary>
    [JsonPropertyName("databases")] public IReadOnlyList<DagDatabaseView> Databases { get; init; } = Array.Empty<DagDatabaseView>();
}

/// <summary>One member group of a distributed AG, as the reporting server sees it. Every <c>*_severity</c> is derived server-side.</summary>
public sealed class DagMemberView
{
    [JsonPropertyName("member_ag_name")] public string? MemberAgName { get; init; }
    [JsonPropertyName("role")] public string? RoleDesc { get; init; }
    [JsonPropertyName("is_local")] public bool? IsLocal { get; init; }
    [JsonPropertyName("connected_state")] public string? ConnectedStateDesc { get; init; }
    [JsonPropertyName("connected_state_severity")] public HealthSeverity ConnectedStateSeverity { get; init; }
    [JsonPropertyName("synchronization_health")] public string? SynchronizationHealthDesc { get; init; }
    [JsonPropertyName("synchronization_health_severity")] public HealthSeverity SynchronizationHealthSeverity { get; init; }
    [JsonPropertyName("operational_state")] public string? OperationalStateDesc { get; init; }
    [JsonPropertyName("operational_state_severity")] public HealthSeverity OperationalStateSeverity { get; init; }
    [JsonPropertyName("severity")] public HealthSeverity Severity { get; init; }
    [JsonPropertyName("availability_mode")] public string? AvailabilityModeDesc { get; init; }
    [JsonPropertyName("failover_mode")] public string? FailoverModeDesc { get; init; }
    [JsonPropertyName("seeding_mode")] public string? SeedingModeDesc { get; init; }
    [JsonPropertyName("endpoint_url")] public string? EndpointUrl { get; init; }
    [JsonPropertyName("last_connect_error_number")] public long? LastConnectErrorNumber { get; init; }
    [JsonPropertyName("last_connect_error_description")] public string? LastConnectErrorDescription { get; init; }
    [JsonPropertyName("last_connect_error_time")] public DateTime? LastConnectErrorTime { get; init; }
}

/// <summary>One database of a distributed AG link. Queue sizes are KB and rates KB/s.</summary>
public sealed class DagDatabaseView
{
    [JsonPropertyName("member_ag_name")] public string? MemberAgName { get; init; }
    [JsonPropertyName("database_name")] public string? DatabaseName { get; init; }
    [JsonPropertyName("is_local")] public bool? IsLocal { get; init; }
    [JsonPropertyName("synchronization_state")] public string? SynchronizationStateDesc { get; init; }
    [JsonPropertyName("synchronization_state_severity")] public HealthSeverity SynchronizationStateSeverity { get; init; }
    [JsonPropertyName("synchronization_health")] public string? SynchronizationHealthDesc { get; init; }
    [JsonPropertyName("is_suspended")] public bool? IsSuspended { get; init; }
    [JsonPropertyName("suspend_reason")] public string? SuspendReasonDesc { get; init; }
    [JsonPropertyName("log_send_queue_kb")] public long? LogSendQueueKb { get; init; }
    [JsonPropertyName("log_send_rate_kb_sec")] public long? LogSendRateKbPerSec { get; init; }
    [JsonPropertyName("redo_queue_kb")] public long? RedoQueueKb { get; init; }
    [JsonPropertyName("redo_rate_kb_sec")] public long? RedoRateKbPerSec { get; init; }
    [JsonPropertyName("secondary_lag_seconds")] public long? SecondaryLagSeconds { get; init; }
    [JsonPropertyName("last_commit_time")] public DateTime? LastCommitTime { get; init; }
    [JsonPropertyName("last_hardened_time")] public DateTime? LastHardenedTime { get; init; }
}
