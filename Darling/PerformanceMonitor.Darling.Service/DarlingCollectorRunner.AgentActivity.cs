/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingCollectorRunner
{
    /* One gate per instance. Two registrations that swap the session at once drop each other's, and two that look for each other's
       rows before either commits both store them (#14144). */
    private readonly ConcurrentDictionary<string, SemaphoreSlim> _agentActivityGates = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>Another registration of the same instance (#14086). It is the same start of the instance when <paramref name="IsSameStart"/>.</summary>
    private sealed record AgentActivitySibling(int ServerId, bool IsReadOnlyIntent, bool IsSameStart, string? LastFilter, IReadOnlyList<AgentLoginPeriod> Periods);

    /// <summary>A registration that collects or collected agent activity, with every instance stamp its collectors stored (#14115).</summary>
    private sealed record AgentActivityRegistration(int ServerId)
    {
        /// <summary>False when it is disabled or removed, or its collector is off. Its rows stay in the store (#14144).</summary>
        public bool IsCollecting { get; set; } = true;

        public bool IsMarked { get; set; }

        /// <summary>Read-only routing can send each of its connections to another replica (#14134).</summary>
        public bool IsReadOnlyIntent { get; set; }

        public string? LastFilter { get; set; }

        public List<ServerEpoch.Stamp> Stamps { get; } = [];

        /// <summary>The stamp of its last agent activity run, which is where that run read the session's files.</summary>
        public ServerEpoch.Stamp? OwnStamp { get; set; }

        /// <summary>The instance its last ensure left the session on, by the name a run reads.</summary>
        public string? SessionInstance { get; set; }

        public AgentActivityReplicas Replicas { get; private set; } = AgentActivityReplicas.None;

        /// <summary>One stored state value of this registration: a stamp, the session's filter or instance, or the instances its runs reached.</summary>
        public void Take(string key, string value)
        {
            if (key == AgentActivityCollector.FilterStateKey)
            {
                LastFilter = value;
            }
            else if (key == AgentActivityCollector.InstanceStateKey)
            {
                SessionInstance = value;
            }
            else if (key == AgentActivityCollector.ReplicasStateKey)
            {
                Replicas = AgentActivityReplicas.Parse(value);
            }
            else if (ServerEpoch.TryParse(value, out var stamp) && !string.IsNullOrWhiteSpace(stamp.Name))
            {
                Stamps.Add(stamp);
                OwnStamp = key == AgentActivityCollector.StampStateKey ? stamp : OwnStamp;
            }
        }

        /// <summary>
        /// Any stamp of the name counts, because the collectors of a listener registration can each have reached another replica. After a rename
        /// the other collectors keep the old name, so without a stamp of its own run the session's record counts too (#14134).
        /// </summary>
        public bool IsOn(string? instance) =>
            !string.IsNullOrWhiteSpace(instance)
            && (Stamps.Any(s => string.Equals(s.Name, instance, StringComparison.OrdinalIgnoreCase))
                || (OwnStamp is null && string.Equals(SessionInstance, instance, StringComparison.OrdinalIgnoreCase)));
    }

    /// <summary>The registrations that share the session of the instance this run reached.</summary>
    /// <param name="Name">The instance's name, null when it reported none.</param>
    /// <param name="Siblings">The other registrations with a stamp of that name.</param>
    /// <param name="MayShareUnknown">True when another registration has a marked login, and its name or this one's is not known.</param>
    private sealed record AgentActivityInstance(string? Name, IReadOnlyList<AgentActivitySibling> Siblings, bool MayShareUnknown);

    /// <summary>
    /// Brings the agent activity session in line before the read and returns the run's note (#14086). What it found is stored at once, so the
    /// self-alert sees it when this run fails. <paramref name="connection"/> is the one the read runs on, because a listener can route each
    /// connection to another replica, and the stamp says where this run reads (#14115).
    /// </summary>
    private async Task<string?> EnsureAgentActivityAsync(
        ServerRuntime server, DbConnection connection, CollectorContext context, CancellationToken cancellationToken)
    {
        var own = await ReadAgentLoginsAsync(connection, server.ServerId, cancellationToken);
        context.StoreTransactionWrite = (store, transaction, token) => SaveAgentActivityBookmarkAsync(
            (NpgsqlConnection)store, (NpgsqlTransaction)transaction, server.ServerId, context, token);

        if (own.Count == 0)
        {
            /* The session can go now, and a later mark must neither find it missing nor raise what an earlier mark's runs found. */
            await SaveAgentActivityStateAsync(
                server.ServerId, context,
                new() { [AgentActivityCollector.FilterStateKey] = string.Empty, [AgentActivityCollector.FindingStateKey] = string.Empty }, cancellationToken);
        }

        IReadOnlyCollection<AgentActivityRegistration> registrations;
        await using (var store = await _postgres.OpenConnectionAsync(StoreSessionNames.CollectorState, cancellationToken))
        {
            registrations = await ReadAgentActivityRegistrationsAsync(store, server.ServerId, cancellationToken);
        }

        if (!registrations.Any(static r => r.IsCollecting && r.IsMarked))
        {
            /* No instance needs the session, so the read drops it. The entries say whether events are left unread (#14167). */
            context.AgentActivityReplicas = AgentActivityReplicas.Parse(context.State.GetValueOrDefault(AgentActivityCollector.ReplicasStateKey));
            return null;
        }

        var self = registrations.First(r => r.ServerId == server.ServerId);
        var stamp = await DarlingAgentActivitySession.InstanceStampAsync(connection, cancellationToken);
        context.AgentActivityStamp = stamp;
        context.AgentActivityReplicas = AgentActivityReplicas.Parse(context.State.GetValueOrDefault(AgentActivityCollector.ReplicasStateKey)).Reach(stamp.Name);
        var state = new Dictionary<string, string>(StringComparer.Ordinal) { [AgentActivityCollector.ReplicasStateKey] = context.AgentActivityReplicas.Serialize() };
        if (stamp.Name is not null)
        {
            state[AgentActivityCollector.StampStateKey] = ServerEpoch.Serialize(stamp);
        }

        /* Other registrations leave rows to this one by its stamp, so a run that cannot save it stores nothing (#14144). */
        await SaveRequiredCollectorStateRowsAsync(server.ServerId, ChangedAgentActivityState(context, state), cancellationToken);

        var instance = InstanceOf(server.ServerId, stamp, registrations);
        context.AgentLogins = await UnionOfAgentLoginsAsync(connection, self, own, instance.Siblings, cancellationToken);
        context.AgentActivitySiblings = AgentActivitySiblingsOf(server.ServerId, instance, registrations);
        context.AgentActivityOtherPeriods = instance.Siblings.Where(static s => s.IsSameStart).Select(static s => s.Periods).ToList();
        context.AgentActivityReaders = instance.Siblings.Where(static s => s.IsSameStart).Select(static s => s.ServerId).ToList();
        context.AgentActivityReplicas = context.AgentActivityReplicas.WithCurrent(context.AgentActivityReplicas.Current.Resume(
            id => registrations.FirstOrDefault(r => r.ServerId == id)?.Replicas.Find(stamp.Name)?.Bookmark, context.AgentActivityReaders));

        if (own.Count == 0)
        {
            if (context.AgentLogins.Count == 0)
            {
                /* The read drops the session. With no session name it drops nothing. */
                context.AlwaysOnSessionName = instance.MayShareUnknown ? null : context.AlwaysOnSessionName;
                return null;
            }

            /* The registration that has the mark repairs the session. This one passes its files, so a later mark here stores no old rows. */
            if (!await SaveAgentLoginPeriodsAsync(connection, server.ServerId, context, cancellationToken))
            {
                context.AgentLogins = [];
                context.AlwaysOnSessionName = null;
            }

            return null;
        }

        var gate = instance is { Name: { } name, Siblings.Count: > 0 } ? _agentActivityGates.GetOrAdd(name, static _ => new SemaphoreSlim(1, 1)) : null;
        if (gate is not null)
        {
            await gate.WaitAsync(cancellationToken);
        }

        AgentActivityEnsure ensure;
        try
        {
            ensure = await DarlingAgentActivitySession.EnsureAsync(
                connection, stamp.Name, server.Config.DisplayName, context.AlwaysOnSessionName, context.AgentLogins,
                [context.State.GetValueOrDefault(AgentActivityCollector.FilterStateKey), .. instance.Siblings.Select(static s => s.LastFilter)],
                server.Target.IsAwsRds, _logger, cancellationToken);
            await SaveAgentActivityStateAsync(server.ServerId, context, StateAfter(ensure, context, DateTime.UtcNow), cancellationToken);
        }
        finally
        {
            gate?.Release();
        }

        if (ensure.Fault is { } fault)
        {
            ExceptionDispatchInfo.Throw(fault);
        }

        await SaveAgentLoginPeriodsAsync(connection, server.ServerId, context, cancellationToken);
        if (ensure.DroppedEvents is { } dropped)
        {
            context.Measure(AgentActivityCollector.DroppedEventsMeasurement, dropped);
        }

        return ensure.Note;
    }

    /// <summary>
    /// The logins of every registration of the instance, which the one session captures. The registration that has the mark stores the rows.
    /// When several have it, one without read-only intent goes first, because a listener can leave the instance (#14134), then the lowest server_id.
    /// </summary>
    private async Task<IReadOnlyList<AgentLogin>> UnionOfAgentLoginsAsync(
        DbConnection connection, AgentActivityRegistration self, IReadOnlyList<AgentLogin> own, IReadOnlyList<AgentActivitySibling> siblings, CancellationToken cancellationToken)
    {
        var ownNames = own.Select(static l => l.LoginName).ToHashSet(StringComparer.Ordinal);
        var logins = new List<AgentLogin>();
        foreach (var sibling in siblings
            .Append(new AgentActivitySibling(self.ServerId, self.IsReadOnlyIntent, IsSameStart: true, LastFilter: null, Periods: []))
            .OrderBy(static s => s.IsReadOnlyIntent).ThenBy(static s => s.ServerId))
        {
            if (sibling.ServerId == self.ServerId)
            {
                logins.AddRange(own);
                continue;
            }

            /* Two servers can report one name. Only the same start is surely the same instance, and rows are left to that one alone. */
            var others = await ReadAgentLoginsAsync(connection, sibling.ServerId, cancellationToken);
            logins.AddRange(others
                .Where(l => sibling.IsSameStart || !ownNames.Contains(l.LoginName))
                .Select(static l => l with { StoredElsewhere = true }));
        }

        return logins.DistinctBy(static l => l.LoginName, StringComparer.Ordinal).ToList();
    }

    /// <summary>The logins marked for one registration of the instance. A sid the newest capture did not find is looked up on the instance.</summary>
    private Task<IReadOnlyList<AgentLogin>> ReadAgentLoginsAsync(DbConnection connection, int serverId, CancellationToken cancellationToken) =>
        AgentIdentityStore.ReadLoginsForServerAsync(
            _postgres, serverId, (sid, token) => DarlingAgentActivitySession.LoginNameAsync(connection, sid, token), CommandTimeoutSeconds, cancellationToken);

    private async Task<IReadOnlyCollection<AgentActivityRegistration>> ReadAgentActivityRegistrationsAsync(
        NpgsqlConnection connection, int serverId, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(@"
SELECT r.server_id,
       cs.state_key,
       cs.state_value,
       EXISTS
       (
           SELECT 1
           FROM config.agent_identities AS ai
           WHERE ai.kind = $5
           AND   (ai.server_id = r.server_id OR ai.server_id IS NULL)
       ) AS is_marked,
       coalesce(own.read_only_intent, false) AS read_only_intent,
       coalesce(own.is_enabled, false) AS is_enabled
FROM
(
    SELECT ms.server_id
    FROM config.config_monitored_servers AS ms
    WHERE ms.is_enabled

    UNION

    SELECT ran.server_id
    FROM collect.collector_state AS ran
    WHERE ran.collector_name = $4
    AND   ran.state_key = $7

    UNION

    SELECT $1
) AS r
LEFT JOIN config.config_monitored_servers AS own
  ON own.server_id = r.server_id
LEFT JOIN collect.collector_state AS cs
  ON  cs.server_id = r.server_id
  AND ((cs.collector_name = ANY ($2) AND cs.state_key = $3) OR (cs.collector_name = $4 AND cs.state_key IN ($6, $7, $8, $9)))
WHERE EXISTS (SELECT 1 FROM config.agent_identities AS ai WHERE ai.kind = $5)", connection);
        command.CommandTimeout = CommandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(ServerEpoch.IdentityCarrierCollectors.ToArray());
        command.Parameters.AddWithValue(ServerEpoch.IdentityStateKey);
        command.Parameters.AddWithValue(AgentActivityCollector.Instance.Name);
        command.Parameters.AddWithValue(AgentIdentity.Login);
        command.Parameters.AddWithValue(AgentActivityCollector.FilterStateKey);
        command.Parameters.AddWithValue(AgentActivityCollector.StampStateKey);
        command.Parameters.AddWithValue(AgentActivityCollector.InstanceStateKey);
        command.Parameters.AddWithValue(AgentActivityCollector.ReplicasStateKey);

        var registrations = new Dictionary<int, AgentActivityRegistration>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var id = reader.GetInt32(0);
            var registration = registrations.TryGetValue(id, out var found) ? found : registrations[id] = new(id);
            registration.IsCollecting = id == serverId || (reader.GetBoolean(5) && _collectorEnabled(AgentActivityCollector.Instance.Name, id));
            registration.IsMarked = reader.GetBoolean(3);
            registration.IsReadOnlyIntent = reader.GetBoolean(4);
            if (!reader.IsDBNull(1) && !reader.IsDBNull(2))
            {
                registration.Take(reader.GetString(1), reader.GetString(2));
            }
        }

        return registrations.Values;
    }

    /// <summary>
    /// The instance names that keep the session for each of these registrations, against the instance a drop reached (#14115). A null name is a
    /// registration that is not known. It throws when the store cannot be read, because a missing name would read as another instance (#14134).
    /// </summary>
    internal async Task<IReadOnlyList<string?>> AgentActivityInstanceNamesAsync(
        IReadOnlyCollection<int> serverIds, string? reached, CancellationToken cancellationToken)
    {
        await using var command = _postgres.CreateCommand(@"
SELECT cs.server_id, cs.state_key, cs.state_value
FROM collect.collector_state AS cs
WHERE cs.server_id = ANY ($1)
AND   ((cs.collector_name = ANY ($2) AND cs.state_key = $3) OR (cs.collector_name = $4 AND cs.state_key IN ($5, $6)))
AND   cs.state_value IS NOT NULL");
        command.CommandTimeout = CommandTimeoutSeconds;
        command.Parameters.AddWithValue(serverIds.ToArray());
        command.Parameters.AddWithValue(ServerEpoch.IdentityCarrierCollectors.ToArray());
        command.Parameters.AddWithValue(ServerEpoch.IdentityStateKey);
        command.Parameters.AddWithValue(AgentActivityCollector.Instance.Name);
        command.Parameters.AddWithValue(AgentActivityCollector.StampStateKey);
        command.Parameters.AddWithValue(AgentActivityCollector.InstanceStateKey);

        var registrations = serverIds.Distinct().ToDictionary(static id => id, static id => new AgentActivityRegistration(id));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            registrations[reader.GetInt32(0)].Take(reader.GetString(1), reader.GetString(2));
        }

        return registrations.Values
            .Select(r => r.IsOn(reached) ? reached : r.Stamps.Count > 0 ? r.Stamps[0].Name : null)
            .ToList();
    }

    /// <summary>The registrations of the instance a run reached.</summary>
    private static AgentActivityInstance InstanceOf(int serverId, ServerEpoch.Stamp reached, IReadOnlyCollection<AgentActivityRegistration> registrations)
    {
        bool IsSameStart(ServerEpoch.Stamp stamp) =>
            string.Equals(stamp.Name, reached.Name, StringComparison.OrdinalIgnoreCase) && stamp.StartTime == reached.StartTime;
        var siblings = new List<AgentActivitySibling>();
        var mayShareUnknown = false;
        foreach (var other in registrations.Where(r => r.IsCollecting && r.ServerId != serverId))
        {
            if (other.IsOn(reached.Name))
            {
                /* Rows are left to a registration only where its own run reads them. */
                var isSameStart = other.OwnStamp is { } own ? IsSameStart(own) : other.Stamps.Any(IsSameStart);
                siblings.Add(new AgentActivitySibling(other.ServerId, other.IsReadOnlyIntent, isSameStart, other.LastFilter, other.Replicas.Find(reached.Name)?.Periods ?? []));
            }

            mayShareUnknown |= other.IsMarked && (reached.Name is null || other.Stamps.Count == 0);
        }

        return new AgentActivityInstance(reached.Name, siblings, mayShareUnknown);
    }

    /// <summary>
    /// The registrations that can have stored this run's events. A listener can have stored rows of this instance and be on another replica now,
    /// so its stamp does not limit this. Nor does the stamp of a direct registration that has not run since the instance restarted (#14134).
    /// One that reached the instance and is on another now counts (#14164), and so does one that stopped collecting (#14144).
    /// </summary>
    private static List<int> AgentActivitySiblingsOf(int serverId, AgentActivityInstance instance, IReadOnlyCollection<AgentActivityRegistration> registrations)
    {
        var isReadOnlyIntent = registrations.Any(r => r.ServerId == serverId && r.IsReadOnlyIntent);
        return instance.Siblings.Where(s => s.IsSameStart || (isReadOnlyIntent && !s.IsReadOnlyIntent)).Select(static s => s.ServerId)
            .Union(registrations.Where(r => r.IsReadOnlyIntent && !isReadOnlyIntent && r.ServerId != serverId).Select(static r => r.ServerId))
            .Union(registrations
                .Where(r => r.ServerId != serverId && (r.Replicas.Find(instance.Name) is not null || (!r.IsCollecting && r.IsOn(instance.Name))))
                .Select(static r => r.ServerId))
            .ToList();
    }

    /// <summary>Waits for the write of another registration of the instance. The caller holds the result until its own write commits (#14144).</summary>
    private async Task<IDisposable> EnterAgentActivityWriteAsync(CollectorContext context, CancellationToken cancellationToken)
    {
        /* Registrations of an instance that reports no name share one gate. */
        var gate = _agentActivityGates.GetOrAdd(context.AgentActivityStamp?.Name ?? string.Empty, static _ => new SemaphoreSlim(1, 1));
        await gate.WaitAsync(cancellationToken);
        return new AgentActivityWrite(gate);
    }

    private sealed class AgentActivityWrite(SemaphoreSlim gate) : IDisposable
    {
        public void Dispose() => gate.Release();
    }

    /// <summary>Records which logins are in force from now on, when they changed. False when the session does not run.</summary>
    private async Task<bool> SaveAgentLoginPeriodsAsync(
        DbConnection connection, int serverId, CollectorContext context, CancellationToken cancellationToken)
    {
        var replica = context.AgentActivityReplicas.Current;
        var isDue = AgentLoginPeriod.NeedsPeriod(replica.Periods, context.AgentLogins);
        var isOwnSession = context.AgentLogins.Any(static l => !l.StoredElsewhere);
        if (!isDue && isOwnSession)
        {
            return true;
        }

        var position = context.AlwaysOnSessionName is { } session
            ? await DarlingAgentActivitySession.CurrentPositionAsync(connection, session, cancellationToken)
            : null;
        if (isDue && (position is not null || isOwnSession))
        {
            context.AgentActivityReplicas = context.AgentActivityReplicas.WithCurrent(
                replica with { Periods = AgentLoginPeriod.With(replica.Periods, context.AgentLogins, position) });
            await SaveRequiredCollectorStateRowsAsync(
                serverId, [(AgentActivityCollector.Instance.Name, AgentActivityCollector.ReplicasStateKey, context.AgentActivityReplicas.Serialize())], cancellationToken);
        }

        return position is not null;
    }

    /// <summary>Adds the newest of the rows this run stores to what it stages, so it is saved with the position that passes them (#14144).</summary>
    private static void StageNewestAgentActivity(CollectorContext context, List<AgentActivityCollector.Row> rows)
    {
        var replica = context.AgentActivityReplicas.Current;
        var newest = rows.Max(static r => r.EventTime);
        if (replica.NewestEvent is not { } known || newest > known)
        {
            AgentActivityCollector.StageReplica(context, replica with { NewestEvent = newest });
        }
    }

    /// <summary>The rows without the events that another registration of the instance has stored.</summary>
    private async Task<List<AgentActivityCollector.Row>> DropAgentActivityOfSiblingsAsync(
        NpgsqlConnection connection, List<AgentActivityCollector.Row> rows, int serverId, CollectorContext context, CancellationToken cancellationToken)
    {
        /* A registration can have reached the instance and stored rows since this run read the registrations (#14144). */
        var siblings = context.AgentActivitySiblings;
        if (context.AgentActivityStamp is { } stamp)
        {
            var registrations = await ReadAgentActivityRegistrationsAsync(connection, serverId, cancellationToken);
            siblings = siblings.Union(AgentActivitySiblingsOf(serverId, InstanceOf(serverId, stamp, registrations), registrations)).ToList();
        }

        if (context.AgentActivityReplicas.Current is { NewestEvent: null } or { RereadTo: not null })
        {
            /* This registration can have stored rows of the instance before its entry was dropped, or under the instance's earlier name (#14144),
               or in the first read of what it reads again (#14164, #14167). */
            siblings = [.. siblings, serverId];
        }

        if (siblings.Count == 0)
        {
            return rows;
        }

        await using var command = new NpgsqlCommand(@"
SELECT aa.event_time, aa.event_type, aa.session_id, aa.statement_text
FROM collect.agent_activity AS aa
WHERE aa.server_id = ANY ($1)
AND   aa.event_time BETWEEN $2 AND $3", connection);
        command.CommandTimeout = CommandTimeoutSeconds;
        command.Parameters.AddWithValue(siblings.ToArray());
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, rows.Min(static r => r.EventTime));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, rows.Max(static r => r.EventTime));
        var stored = new HashSet<(DateTime, string, int?, string?)>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            stored.Add((reader.GetDateTime(0), reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetInt32(2), reader.IsDBNull(3) ? null : reader.GetString(3)));
        }

        /* The store keeps microseconds. */
        return stored.Count == 0 ? rows
            : rows.Where(r => !stored.Contains((JobHistoryCollector.ToMicroseconds(r.EventTime), r.EventType, r.SessionId, r.StatementText))).ToList();
    }

    /// <summary>The read's position, in the transaction of its rows, so a run that ends between the two stores no row twice.</summary>
    private static async Task SaveAgentActivityBookmarkAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, CollectorContext context, CancellationToken cancellationToken)
    {
        if (context.StagedItemState.Count == 0)
        {
            return;
        }

        var rows = context.StagedItemState.Select(static s => (AgentActivityCollector.Instance.Name, s.Key, s.Value)).ToList();
        await using var command = new NpgsqlCommand(SaveCollectorStateRowsSql, connection, transaction);
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        BindCollectorStateRows(command, serverId, rows);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>The filter an ensure left the session with, the instance it ran on, and the finding when it has news.</summary>
    internal static Dictionary<string, string> StateAfter(AgentActivityEnsure ensure, CollectorContext context, DateTime nowUtc)
    {
        var state = new Dictionary<string, string>(StringComparer.Ordinal);
        if (ensure.Fault is null)
        {
            state[AgentActivityCollector.FilterStateKey] = AgentActivityXeSession.BuildPredicate(context.AgentLogins.Select(static l => l.LoginName));
        }

        if (ensure.Instance is { } instance)
        {
            state[AgentActivityCollector.InstanceStateKey] = instance;
        }

        var stored = AgentActivityFinding.Parse(context.State.GetValueOrDefault(AgentActivityCollector.FindingStateKey));
        if (AgentActivityFinding.After(stored, ensure.Finding, ensure.Fault is not null, nowUtc) is { } finding)
        {
            state[AgentActivityCollector.FindingStateKey] = finding.ToString();
        }

        return state;
    }

    private Task SaveAgentActivityStateAsync(int serverId, CollectorContext context, Dictionary<string, string> state, CancellationToken cancellationToken) =>
        SaveCollectorStateRowsAsync(serverId, ChangedAgentActivityState(context, state), cancellationToken);

    /// <summary>The values that differ from the ones the run started with. Nearly every run leaves the state as it is, and then writes none.</summary>
    private static List<(string CollectorName, string Key, string Value)> ChangedAgentActivityState(CollectorContext context, Dictionary<string, string> state) =>
        state.Where(s => (context.State.GetValueOrDefault(s.Key) ?? string.Empty) != s.Value)
            .Select(static s => (AgentActivityCollector.Instance.Name, s.Key, s.Value)).ToList();
}
