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
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The store read for the viewer's AG tab (#991). Banding and card projection are in <see cref="AgTopology"/>, shared with the web
/// dashboard and Lite so all three agree. This maps <see cref="DarlingAgStatesReader"/> rows (#4228) and decides nothing.
/// The reader is shared with the Service.
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>
    /// Reads the fleet's AG topology into per-(reporting server, AG) cards. An AG-less fleet — the common case —
    /// costs exactly one indexed read that returns nothing, because the database-grain read is skipped entirely
    /// when there are no replicas. This runs on the viewer's refresh timer, so that short-circuit matters.
    /// </summary>
    public Task<List<AgTopologyCard>> GetAvailabilityGroupsAsync(CancellationToken cancellationToken = default) =>
        GetAvailabilityGroupsAsync(() => GetServersAsync(cancellationToken), cancellationToken);

    /// <summary>The same read with the server list, wanted only for display names, from <paramref name="servers"/>. It is asked only when
    /// there are groups, so the tab shares one list between this read and the links' read.</summary>
    internal async Task<List<AgTopologyCard>> GetAvailabilityGroupsAsync(Func<Task<List<DarlingServer>>> servers, CancellationToken cancellationToken = default)
    {
        var nowUtc = DateTime.UtcNow;
        var replicas = await ReadAgReplicasAsync(nowUtc, cancellationToken);
        if (replicas.Count == 0)
        {
            return new List<AgTopologyCard>();
        }

        /* #6159: a primary learned from the stored column shows its plain display name, without the address of a shared name:
           AgTopology counts distinct groups by that name together with the replicas' names. */
        var listed = await servers();
        var byId = listed.GroupBy(s => s.ServerId).ToDictionary(g => g.Key, g => (string?)g.First().DisplayName);
        Func<int, string?> displayNameOf = id => byId.TryGetValue(id, out var name) ? name : null;
        var cards = AgTopology.BuildCards(replicas, await ReadAgDatabasesAsync(nowUtc, cancellationToken), nowUtc, displayNameOf);
        ApplyDisplayNames(cards, listed);
        return cards;
    }

    /// <summary>
    /// The fleet's distributed availability group links (#12342), one per (reporting server, DAG), from each server's newest
    /// <c>dag_link_states</c> and <c>dag_link_db_states</c> snapshots. A fleet with no distributed AG, the common case, costs one indexed
    /// read that returns nothing, and the database read is skipped. The reporting server shows by its display name, as the cards do.
    /// </summary>
    public Task<List<DagLinkView>> GetDagLinksAsync(CancellationToken cancellationToken = default) =>
        GetDagLinksAsync(() => GetServersAsync(cancellationToken), cancellationToken);

    /// <summary>The same read with the server list from <paramref name="servers"/>, asked only when there are links.</summary>
    internal async Task<List<DagLinkView>> GetDagLinksAsync(Func<Task<List<DarlingServer>>> servers, CancellationToken cancellationToken = default)
    {
        var nowUtc = DateTime.UtcNow;
        var rawLinks = await DarlingDagLinkReader.GetLinkStatesAsync(_dataSource, null, nowUtc, cancellationToken);
        if (rawLinks.Count == 0)
        {
            return new List<DagLinkView>();
        }

        var rawDatabases = await DarlingDagLinkReader.GetLinkDatabaseStatesAsync(_dataSource, null, nowUtc, cancellationToken);
        var byId = LabelsByServerId(await servers());
        var views = DagLinkTopology.BuildLinks(MapDagLinks(rawLinks), MapDagDatabases(rawDatabases), nowUtc);
        foreach (var view in views)
        {
            if (byId.TryGetValue(view.ServerId, out var name) && !string.IsNullOrWhiteSpace(name))
            {
                view.ServerName = name;
            }
        }

        return views;
    }

    /// <summary>Maps the store reader's rows into the shared projection's, field for field. <c>internal</c> so a test drives the mapping.</summary>
    internal static List<DagLinkRow> MapDagLinks(IEnumerable<DarlingDagLinkReader.LinkStateRow> raw) =>
        raw.Select(row => new DagLinkRow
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
        }).ToList();

    internal static List<DagLinkDatabaseRow> MapDagDatabases(IEnumerable<DarlingDagLinkReader.LinkDatabaseStateRow> raw) =>
        raw.Select(row => new DagLinkDatabaseRow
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
        }).ToList();

    /// <summary>Each server's display name, with its address when another server has that name (#14157).</summary>
    private static Dictionary<int, string> LabelsByServerId(IReadOnlyCollection<DarlingServer> servers)
    {
        var names = SharedServerNames.Of(servers.Select(s => (s.ServerId, s.DisplayName, s.ServerName)));
        return servers.GroupBy(s => s.ServerId).ToDictionary(g => g.Key, g => names.LabelOf(g.Key, g.First().DisplayName));
    }

    /// <summary>#6157: the card's "As reported by" line names the reporting server the way the server list does, by display name,
    /// not by the connection key the store rows carry. A server with no display name keeps the key (GetServersAsync already
    /// falls back to it), and a card whose server is not in the list is left alone.</summary>
    internal static void ApplyDisplayNames(IEnumerable<AgTopologyCard> cards, IReadOnlyCollection<DarlingServer> servers)
    {
        var byId = LabelsByServerId(servers);
        foreach (var card in cards)
        {
            if (byId.TryGetValue(card.ServerId, out var name) && !string.IsNullOrWhiteSpace(name))
            {
                card.ServerName = name;
            }
        }
    }

    /// <summary>Maps <see cref="DarlingAgStatesReader"/>'s raw rows into <see cref="AgTopologyReplicaRow"/>,
    /// field for field, so <see cref="AgTopology.BuildCards"/> needed no change when the read moved (#4228).
    /// No server filter — the viewer always reads the whole fleet.</summary>
    private async Task<List<AgTopologyReplicaRow>> ReadAgReplicasAsync(DateTime nowUtc, CancellationToken cancellationToken)
    {
        var raw = await DarlingAgStatesReader.GetReplicaStatesAsync(_dataSource, null, nowUtc, cancellationToken);
        var rows = new List<AgTopologyReplicaRow>(raw.Count);
        foreach (var row in raw)
        {
            rows.Add(new AgTopologyReplicaRow
            {
                ServerId = row.ServerId,
                ServerName = row.ServerName,
                CollectionTime = row.CollectionTime,
                AgName = row.AgName,
                ReplicaServerName = row.ReplicaServerName,
                RoleDesc = row.RoleDesc,
                IsLocal = row.IsLocal,
                OperationalStateDesc = row.OperationalStateDesc,
                ConnectedStateDesc = row.ConnectedStateDesc,
                RecoveryHealthDesc = row.RecoveryHealthDesc,
                SynchronizationHealthDesc = row.SynchronizationHealthDesc,
                AvailabilityModeDesc = row.AvailabilityModeDesc,
                FailoverModeDesc = row.FailoverModeDesc,
                EndpointUrl = row.EndpointUrl,
                GroupId = row.GroupId,
                PrimaryReplica = row.PrimaryReplica,
            });
        }

        return rows;
    }

    /// <summary>Same mapping as <see cref="ReadAgReplicasAsync"/>, for the database grain. The shared reader's
    /// row also carries <c>LastHardenedLsn</c> / <c>LastCommitLsn</c> (the Service's columns); the viewer's card
    /// does not surface them today, so they are simply not read here, same as before the move.</summary>
    private async Task<List<AgTopologyDatabaseRow>> ReadAgDatabasesAsync(DateTime nowUtc, CancellationToken cancellationToken)
    {
        var raw = await DarlingAgStatesReader.GetDatabaseReplicaStatesAsync(_dataSource, null, nowUtc, cancellationToken);
        var rows = new List<AgTopologyDatabaseRow>(raw.Count);
        foreach (var row in raw)
        {
            rows.Add(new AgTopologyDatabaseRow
            {
                ServerId = row.ServerId,
                ServerName = row.ServerName,
                CollectionTime = row.CollectionTime,
                AgName = row.AgName,
                DatabaseName = row.DatabaseName,
                ReplicaServerName = row.ReplicaServerName,
                IsLocal = row.IsLocal,
                SynchronizationStateDesc = row.SynchronizationStateDesc,
                LogSendQueueKb = row.LogSendQueueSize,
                RedoQueueKb = row.RedoQueueSize,
                LogSendRateKbPerSec = row.LogSendRate,
                RedoRateKbPerSec = row.RedoRate,
                IsSuspended = row.IsSuspended,
                SuspendReasonDesc = row.SuspendReasonDesc,
                AvailabilityModeDesc = row.AvailabilityModeDesc,
                SecondaryLagSeconds = row.SecondaryLagSeconds,
                GroupId = row.GroupId,
            });
        }

        return rows;
    }
}
