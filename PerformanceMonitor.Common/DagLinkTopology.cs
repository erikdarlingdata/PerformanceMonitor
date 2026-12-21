/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;

namespace PerformanceMonitor.Common;

/// <summary>
/// The distributed availability group (DAG) link projection for the AG tab of the Darling viewer and of Lite (#12342). Both apps read
/// the same two collector tables (<c>dag_link_states</c>, one row per DAG and member AG as one reporting server sees it, and
/// <c>dag_link_db_states</c>, one row per DAG, member AG and database) and hand the rows here, so the two grids cannot reach different
/// verdicts about the same link. Pure: no store, no clock beyond the one passed in.
///
/// <para>One <see cref="DagLinkView"/> per (reporting server, DAG). The link-state grain defines the set: a database row whose
/// (server, DAG) has no link row is dropped, as <see cref="AgTopology.BuildCards"/> does for an ordinary AG, because the two collectors
/// sweep separately and their newest snapshots can straddle a DAG being created or dropped.</para>
///
/// <para><b>Which side is which.</b> <c>is_local</c> marks the row describing the replica the collector is connected to. The member
/// with <c>is_local = true</c> is the LOCAL group, the other is the REMOTE group. A row whose <c>is_local</c> is NULL (quorum loss) is
/// neither: it shows as the remote side only when no row is known remote, flagged as side unknown. The connection state and the
/// synchronization health shown for the link are the REMOTE row's when there is one (on the global primary that is the forwarder's
/// row, the state of the link itself), else the side-unknown row's, and the local row's only when neither exists (a forwarder sees only
/// its own side of the link). See <see cref="JudgedRowIndex"/>.</para>
///
/// <para><b>Worst database lag</b> is the largest <c>secondary_lag_seconds</c> among databases whose data movement is not suspended:
/// the DMV measures staleness, not volume at risk, while a database is suspended. Suspended databases are counted beside it and
/// band the link Critical. <b>Last commit time</b> is the newest <c>last_commit_time</c> over the link's databases.</para>
/// </summary>
public static class DagLinkTopology
{
    /// <summary>
    /// Shapes raw rows into one view per (reporting server, DAG), worst first, then DAG name, then reporting server.
    /// <paramref name="nowUtc"/> marks a link whose newest snapshot is older than the fleet's offline mark (<see cref="ServerHealthThresholds.OfflineThreshold"/>)
    /// Stale and at least Warning, as <see cref="AgTopology.BuildCards"/> does.
    /// </summary>
    public static List<DagLinkView> BuildLinks(
        IReadOnlyList<DagLinkRow> links,
        IReadOnlyList<DagLinkDatabaseRow> databases,
        DateTime? nowUtc = null)
    {
        ArgumentNullException.ThrowIfNull(links);
        ArgumentNullException.ThrowIfNull(databases);

        var databasesByLink = databases
            .GroupBy(d => (d.ServerId, Key(d.DagName)))
            .ToDictionary(g => g.Key, g => g.ToList());

        var views = new List<DagLinkView>();
        foreach (var group in links.GroupBy(l => (l.ServerId, Key(l.DagName))))
        {
            var rows = group.ToList();
            var first = rows[0];
            databasesByLink.TryGetValue(group.Key, out var dbRows);
            dbRows ??= new List<DagLinkDatabaseRow>();

            var local = rows.FirstOrDefault(r => r.IsLocal == true);
            var remote = rows.FirstOrDefault(r => r.IsLocal == false);
            var unknownSide = rows.FirstOrDefault(r => r.IsLocal is null);
            var judged = rows[JudgedRowIndex(rows)];

            var modeByMember = rows
                .Where(r => !string.IsNullOrWhiteSpace(r.MemberAgName))
                .GroupBy(r => Key(r.MemberAgName))
                .ToDictionary(g => g.Key, g => g.First().AvailabilityModeDesc);

            var databaseItems = dbRows
                .OrderBy(d => d.MemberAgName, StringComparer.OrdinalIgnoreCase)
                .ThenBy(d => d.DatabaseName, StringComparer.OrdinalIgnoreCase)
                .Select(d => new DagLinkDatabase
                {
                    MemberAgName = d.MemberAgName,
                    DatabaseName = d.DatabaseName,
                    IsLocal = d.IsLocal,
                    SynchronizationStateDesc = d.SynchronizationStateDesc,
                    SynchronizationHealthDesc = d.SynchronizationHealthDesc,
                    IsSuspended = d.IsSuspended,
                    SuspendReasonDesc = d.SuspendReasonDesc,
                    LogSendQueueKb = d.LogSendQueueKb,
                    LogSendRateKbPerSec = d.LogSendRateKbPerSec,
                    RedoQueueKb = d.RedoQueueKb,
                    RedoRateKbPerSec = d.RedoRateKbPerSec,
                    SecondaryLagSeconds = d.SecondaryLagSeconds,
                    LastCommitTime = d.LastCommitTime,
                    LastHardenedTime = d.LastHardenedTime,
                    Severity = AgTopology.DatabaseSyncSeverity(
                        d.SynchronizationStateDesc,
                        d.MemberAgName is not null && modeByMember.TryGetValue(Key(d.MemberAgName), out var mode) ? mode : null,
                        d.IsSuspended),
                })
                .ToList();

            var worstLag = databaseItems
                .Where(d => d.IsSuspended != true && d.SecondaryLagSeconds is not null)
                .Select(d => d.SecondaryLagSeconds)
                .DefaultIfEmpty(null)
                .Max();

            var severity = Worse(
                AgTopology.ConnectedStateSeverity(judged.ConnectedStateDesc),
                AgTopology.SynchronizationHealthSeverity(judged.SynchronizationHealthDesc));
            foreach (var database in databaseItems)
            {
                severity = Worse(severity, database.Severity);
            }

            var isStale = nowUtc.HasValue && nowUtc.Value - first.CollectionTime > ServerHealthThresholds.OfflineThreshold;
            if (isStale && severity < HealthSeverity.Warning)
            {
                severity = HealthSeverity.Warning;
            }

            /* #12342: a link with no connection error reads error number 0 on a real DAG, not NULL. Zero is no error, so it carries no
               number, description or time and the grid shows no error text for it. */
            var noError = judged.LastConnectErrorNumber == 0;
            views.Add(new DagLinkView
            {
                ServerId = first.ServerId,
                ServerName = first.ServerName,
                CollectionTime = first.CollectionTime,
                DagName = first.DagName,
                LocalGroup = local?.MemberAgName,
                RemoteGroup = remote?.MemberAgName,
                SideUnknownGroup = remote is null ? unknownSide?.MemberAgName : null,
                ConnectedStateDesc = judged.ConnectedStateDesc,
                SynchronizationHealthDesc = judged.SynchronizationHealthDesc,
                LastConnectErrorNumber = noError ? null : judged.LastConnectErrorNumber,
                LastConnectErrorDescription = noError ? null : judged.LastConnectErrorDescription,
                LastConnectErrorTime = noError ? null : judged.LastConnectErrorTime,
                WorstLagSeconds = worstLag,
                LastCommitTime = databaseItems.Select(d => d.LastCommitTime).DefaultIfEmpty(null).Max(),
                DatabaseCount = databaseItems.Count,
                SuspendedDatabaseCount = databaseItems.Count(d => d.IsSuspended == true),
                IsStale = isStale,
                Severity = severity,
                Databases = databaseItems,
            });
        }

        views.Sort(static (a, b) =>
        {
            var bySeverity = b.Severity.CompareTo(a.Severity);
            if (bySeverity != 0)
            {
                return bySeverity;
            }

            var byName = string.Compare(a.DagName ?? "", b.DagName ?? "", StringComparison.OrdinalIgnoreCase);
            return byName != 0 ? byName : string.Compare(a.ServerName, b.ServerName, StringComparison.OrdinalIgnoreCase);
        });

        return views;
    }

    /// <summary>
    /// The index of the row whose connection state and synchronization health judge a link (#12377): the remote row, else a row whose side is
    /// unknown, else the local row, else the first. A NULL-side row (quorum loss) is never outranked by the local row: the local row's state
    /// says nothing about a link whose far side cannot be told. Darling's MCP read takes its link fields from this same row, so the band and
    /// the fields always describe one row.
    /// </summary>
    public static int JudgedRowIndex(IReadOnlyList<DagLinkRow> rows)
    {
        ArgumentNullException.ThrowIfNull(rows);
        for (var i = 0; i < rows.Count; i++)
        {
            if (rows[i].IsLocal == false)
            {
                return i;
            }
        }

        for (var i = 0; i < rows.Count; i++)
        {
            if (rows[i].IsLocal is null)
            {
                return i;
            }
        }

        for (var i = 0; i < rows.Count; i++)
        {
            if (rows[i].IsLocal == true)
            {
                return i;
            }
        }

        return 0;
    }

    /// <summary>The section header's counts: the links, and how many band Critical or Warning. Shared so Lite's header and Darling's cannot drift.</summary>
    public static string BuildSummary(IReadOnlyList<DagLinkView> views)
    {
        if (views.Count == 0)
        {
            return "none observed";
        }

        var text = $"{views.Count} link{(views.Count == 1 ? "" : "s")}";
        var critical = views.Count(v => v.Severity == HealthSeverity.Critical);
        var warning = views.Count(v => v.Severity == HealthSeverity.Warning);
        if (critical > 0)
        {
            text += $" · {critical} critical";
        }

        if (warning > 0)
        {
            text += $" · {warning} warning";
        }

        return text;
    }

    /// <summary>A fingerprint of everything a view shows, so a refresh whose rows read the same skips rebinding the grid.</summary>
    public static int ComputeDigest(IReadOnlyList<DagLinkView> views)
    {
        var hash = new HashCode();
        foreach (var view in views)
        {
            hash.Add(view.ServerId);
            hash.Add(view.DagName);
            hash.Add(view.LinkSummary);
            hash.Add(view.IsStale);
            hash.Add(view.Severity);
            hash.Add(view.CollectionTime);
            foreach (var database in view.Databases)
            {
                hash.Add(database.Summary);
            }
        }

        return hash.ToHashCode();
    }

    private static string Key(string? name) => (name ?? "").ToUpperInvariant();

    private static HealthSeverity Worse(HealthSeverity a, HealthSeverity b) => a > b ? a : b;
}

/// <summary>One raw <c>dag_link_states</c> row of a reporting server's newest snapshot.</summary>
public sealed class DagLinkRow
{
    public int ServerId { get; init; }
    public string ServerName { get; init; } = "";
    public DateTime CollectionTime { get; init; }
    public string? DagName { get; init; }
    public string? MemberAgName { get; init; }
    public string? RoleDesc { get; init; }
    public string? OperationalStateDesc { get; init; }
    public string? ConnectedStateDesc { get; init; }
    public string? SynchronizationHealthDesc { get; init; }
    public string? AvailabilityModeDesc { get; init; }
    public bool? IsLocal { get; init; }
    public int? LastConnectErrorNumber { get; init; }
    public string? LastConnectErrorDescription { get; init; }
    public DateTime? LastConnectErrorTime { get; init; }
}

/// <summary>One raw <c>dag_link_db_states</c> row of a reporting server's newest snapshot.</summary>
public sealed class DagLinkDatabaseRow
{
    public int ServerId { get; init; }
    public string ServerName { get; init; } = "";
    public DateTime CollectionTime { get; init; }
    public string? DagName { get; init; }
    public string? MemberAgName { get; init; }
    public string? DatabaseName { get; init; }
    public bool? IsLocal { get; init; }
    public string? SynchronizationStateDesc { get; init; }
    public string? SynchronizationHealthDesc { get; init; }
    public bool? IsSuspended { get; init; }
    public string? SuspendReasonDesc { get; init; }
    public long? LogSendQueueKb { get; init; }
    public long? LogSendRateKbPerSec { get; init; }
    public long? RedoQueueKb { get; init; }
    public long? RedoRateKbPerSec { get; init; }
    public long? SecondaryLagSeconds { get; init; }
    public DateTime? LastCommitTime { get; init; }
    public DateTime? LastHardenedTime { get; init; }
}

/// <summary>One grid row: a distributed AG as one reporting server sees it, with its per-database detail.</summary>
public sealed class DagLinkView
{
    public int ServerId { get; set; }
    public string ServerName { get; set; } = "";
    public DateTime CollectionTime { get; set; }
    public string? DagName { get; set; }
    public string? LocalGroup { get; set; }
    public string? RemoteGroup { get; set; }
    public string? SideUnknownGroup { get; set; }
    public string? ConnectedStateDesc { get; set; }
    public string? SynchronizationHealthDesc { get; set; }
    public int? LastConnectErrorNumber { get; set; }
    public string? LastConnectErrorDescription { get; set; }
    public DateTime? LastConnectErrorTime { get; set; }
    public long? WorstLagSeconds { get; set; }
    public DateTime? LastCommitTime { get; set; }
    public int DatabaseCount { get; set; }
    public int SuspendedDatabaseCount { get; set; }
    public bool IsStale { get; set; }
    public HealthSeverity Severity { get; set; }
    public List<DagLinkDatabase> Databases { get; set; } = new();

    private static string N(long value) => value.ToString("N0", CultureInfo.InvariantCulture);

    public string DagNameDisplay => string.IsNullOrWhiteSpace(DagName) ? "—" : DagName!;
    public string LocalGroupDisplay => string.IsNullOrWhiteSpace(LocalGroup) ? "—" : LocalGroup!;

    /// <summary>The other member's group. Empty, not a dash, on a forwarder's view: the forwarder reads only its own side of the link (the other member's
    /// row has no DMV row there, #12342), so the DAG name and the local group are all the row has to say and a dash would read as a lost remote.</summary>
    public string RemoteGroupDisplay =>
        !string.IsNullOrWhiteSpace(RemoteGroup) ? RemoteGroup!
        : !string.IsNullOrWhiteSpace(SideUnknownGroup) ? SideUnknownGroup + " (side unknown)"
        : "";

    public string ConnectedDisplay => string.IsNullOrWhiteSpace(ConnectedStateDesc) ? "—" : ConnectedStateDesc!;
    public string SynchronizationHealthDisplay => string.IsNullOrWhiteSpace(SynchronizationHealthDesc) ? "—" : SynchronizationHealthDesc!;
    public HealthSeverity ConnectedSeverity => AgTopology.ConnectedStateSeverity(ConnectedStateDesc);
    public HealthSeverity SynchronizationHealthSeverity => AgTopology.SynchronizationHealthSeverity(SynchronizationHealthDesc);
    public string SeverityLabel => IsStale ? "Stale" : AgTopology.SeverityLabel(Severity);

    /// <summary>The worst lag among moving databases, or a dash when none reports one. A lag of 0 on a disconnected link is an idle link's staleness (#12342), so it says the link is down rather than reading as caught up.</summary>
    public string WorstLagDisplay => WorstLagSeconds is null ? "—"
        : WorstLagSeconds == 0 && ConnectedSeverity == HealthSeverity.Critical ? "0 s (link down)"
        : $"{N(WorstLagSeconds.Value)} s";

    public string LastCommitDisplay => LastCommitTime is null ? "—" : LastCommitTime.Value.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

    public string DatabasesDisplay => DatabaseCount == 0
        ? "none collected"
        : SuspendedDatabaseCount > 0 ? $"{N(DatabaseCount)} ({N(SuspendedDatabaseCount)} suspended)" : N(DatabaseCount);

    /// <summary>A disconnected link's last connection error, for the row's tooltip. Empty when there is none.</summary>
    public string ErrorDisplay => (LastConnectErrorNumber is null || LastConnectErrorNumber == 0) && string.IsNullOrWhiteSpace(LastConnectErrorDescription)
        ? ""
        : $"Last connection error {LastConnectErrorNumber?.ToString(CultureInfo.InvariantCulture) ?? "?"}: {LastConnectErrorDescription}"
          + (LastConnectErrorTime is null ? "" : $" ({LastConnectErrorTime.Value:yyyy-MM-dd HH:mm:ss})");

    /// <summary>One line that carries every displayed field, for the digest and the accessible name.</summary>
    public string LinkSummary =>
        $"{ServerName}|{DagNameDisplay}|{LocalGroupDisplay}|{RemoteGroupDisplay}|{ConnectedDisplay}|{SynchronizationHealthDisplay}|{WorstLagDisplay}|{LastCommitDisplay}|{DatabasesDisplay}|{ErrorDisplay}";

    /// <summary>The row's accessible name: the DAG, its state and its groups.</summary>
    public string AutomationName => RemoteGroupDisplay.Length == 0
        ? $"{DagNameDisplay}, {SeverityLabel}, {LocalGroupDisplay}, {ConnectedDisplay}"
        : $"{DagNameDisplay}, {SeverityLabel}, {LocalGroupDisplay} to {RemoteGroupDisplay}, {ConnectedDisplay}";
}

/// <summary>One per-database detail row under a link.</summary>
public sealed class DagLinkDatabase
{
    public string? MemberAgName { get; set; }
    public string? DatabaseName { get; set; }
    public bool? IsLocal { get; set; }
    public string? SynchronizationStateDesc { get; set; }
    public string? SynchronizationHealthDesc { get; set; }
    public bool? IsSuspended { get; set; }
    public string? SuspendReasonDesc { get; set; }
    public long? LogSendQueueKb { get; set; }
    public long? LogSendRateKbPerSec { get; set; }
    public long? RedoQueueKb { get; set; }
    public long? RedoRateKbPerSec { get; set; }
    public long? SecondaryLagSeconds { get; set; }
    public DateTime? LastCommitTime { get; set; }
    public DateTime? LastHardenedTime { get; set; }
    public HealthSeverity Severity { get; set; }

    private static string N(long value) => value.ToString("N0", CultureInfo.InvariantCulture);

    public string DatabaseDisplay => DatabaseName ?? "—";
    public string GroupDisplay => MemberAgName ?? "—";
    public string SyncStateDisplay => SynchronizationStateDesc ?? "—";
    public string SyncHealthDisplay => SynchronizationHealthDesc ?? "—";
    public string SendQueueDisplay => LogSendQueueKb?.ToString("N0", CultureInfo.InvariantCulture) ?? "—";
    public string SendRateDisplay => LogSendRateKbPerSec?.ToString("N0", CultureInfo.InvariantCulture) ?? "—";
    public string RedoQueueDisplay => RedoQueueKb?.ToString("N0", CultureInfo.InvariantCulture) ?? "—";
    public string RedoRateDisplay => RedoRateKbPerSec?.ToString("N0", CultureInfo.InvariantCulture) ?? "—";

    /// <summary>Lag with its suspension context inline: while data movement is suspended the number measures staleness (the same rule as <see cref="AgTopologyDatabase.LagDisplay"/>).</summary>
    public string LagDisplay => SecondaryLagSeconds is null
        ? "—"
        : IsSuspended == true ? $"{N(SecondaryLagSeconds.Value)} s (suspended)" : $"{N(SecondaryLagSeconds.Value)} s";

    public string LastCommitDisplay => LastCommitTime?.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) ?? "—";
    public string LastHardenedDisplay => LastHardenedTime?.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) ?? "—";

    public string DataMovementDisplay => IsSuspended == true
        ? (string.IsNullOrWhiteSpace(SuspendReasonDesc) ? "Suspended" : "Suspended: " + SuspendReasonDesc)
        : IsSuspended == false ? "Moving" : "—";

    public HealthSeverity DataMovementSeverity => IsSuspended == true ? HealthSeverity.Critical : HealthSeverity.Unknown;

    public string Summary =>
        $"{GroupDisplay}|{DatabaseDisplay}|{SyncStateDisplay}|{SyncHealthDisplay}|{SendQueueDisplay}|{SendRateDisplay}|{RedoQueueDisplay}|{RedoRateDisplay}|{LagDisplay}|{LastCommitDisplay}|{LastHardenedDisplay}|{DataMovementDisplay}";
}
