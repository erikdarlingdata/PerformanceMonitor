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
using System.Linq;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingCollectorRunner
{
    /* One gate per instance that several registrations share: two that swap the session at once drop each other's. */
    private readonly ConcurrentDictionary<string, SemaphoreSlim> _agentActivityGates = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>Another registration of the same instance (#14086). It is the same start of the instance when <paramref name="IsSameStart"/>.</summary>
    private sealed record AgentActivitySibling(int ServerId, bool IsSameStart, string? LastFilter);

    /// <summary>An enabled registration that collects agent activity, with every instance stamp its collectors stored (#14115).</summary>
    private sealed record AgentActivityRegistration(int ServerId)
    {
        public bool IsMarked { get; set; }

        public string? LastFilter { get; set; }

        public List<ServerEpoch.Stamp> Stamps { get; } = [];

        /// <summary>The stamp of its last agent activity run, which is where that run read the session's files.</summary>
        public ServerEpoch.Stamp? OwnStamp { get; set; }
    }

    /// <summary>The registrations that share the session of the instance this run reached.</summary>
    /// <param name="Name">The instance's name, null when it reported none.</param>
    /// <param name="Siblings">The other registrations with a stamp of that name.</param>
    /// <param name="MayShareUnknown">True when another registration has a marked login, and its name or this one's is not known.</param>
    private sealed record AgentActivityInstance(string? Name, IReadOnlyList<AgentActivitySibling> Siblings, bool MayShareUnknown);

    /// <summary>
    /// Brings the agent activity session in line before the read and returns the run's note (#14086). What it found is stored at once, so the
    /// self-alert sees it when this run fails.
    /// </summary>
    private async Task<string?> EnsureAgentActivityAsync(ServerRuntime server, CollectorContext context, CancellationToken cancellationToken)
    {
        var own = await ReadAgentLoginsAsync(server, server.ServerId, cancellationToken);
        context.AgentLoginPeriods = AgentLoginPeriod.Parse(context.State.GetValueOrDefault(AgentActivityCollector.PeriodsStateKey));
        context.StoreTransactionWrite = (store, transaction, token) => SaveAgentActivityBookmarkAsync(
            (NpgsqlConnection)store, (NpgsqlTransaction)transaction, server.ServerId, context, token);

        if (own.Count == 0)
        {
            /* The session can go now, and a later mark must neither find it missing nor raise what an earlier mark's runs found. */
            await SaveAgentActivityStateAsync(
                server.ServerId, context,
                new() { [AgentActivityCollector.FilterStateKey] = string.Empty, [AgentActivityCollector.FindingStateKey] = string.Empty }, cancellationToken);
        }

        var registrations = await ReadAgentActivityRegistrationsAsync(server.ServerId, cancellationToken);
        if (!registrations.Any(static r => r.IsMarked))
        {
            /* No instance needs the session, so the read drops it wherever it connects. */
            return null;
        }

        /* A listener can route each connection to another replica, so the name and the change to the session take one connection (#14115). */
        await using var connection = new SqlConnection(server.ConnectionString);
        await connection.OpenAsync(cancellationToken);
        var stamp = await DarlingAgentActivitySession.InstanceStampAsync(connection, cancellationToken);
        if (stamp.Name is not null)
        {
            await SaveAgentActivityStateAsync(
                server.ServerId, context, new() { [AgentActivityCollector.StampStateKey] = ServerEpoch.Serialize(stamp) }, cancellationToken);
        }

        var instance = InstanceOf(server.ServerId, stamp, registrations);
        context.AgentLogins = await UnionOfAgentLoginsAsync(server, own, instance.Siblings, cancellationToken);
        context.AgentActivitySiblings = instance.Siblings.Where(static s => s.IsSameStart).Select(static s => s.ServerId).ToList();

        if (own.Count == 0)
        {
            if (context.AgentLogins.Count == 0)
            {
                if (!instance.MayShareUnknown && context.AlwaysOnSessionName is { } session)
                {
                    await DarlingAgentActivitySession.DropAsync(connection, session, cancellationToken);
                }

                /* With no session name the read drops nothing. Its connection can reach another replica. */
                context.AlwaysOnSessionName = null;
                return null;
            }

            /* The registration that has the mark repairs the session. This one passes its files, so a later mark here stores no old rows. */
            if (!await SaveAgentLoginPeriodsAsync(server, context, cancellationToken))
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

        await SaveAgentLoginPeriodsAsync(server, context, cancellationToken);
        if (ensure.DroppedEvents is { } dropped)
        {
            context.Measure(AgentActivityCollector.DroppedEventsMeasurement, dropped);
        }

        return ensure.Note;
    }

    /// <summary>
    /// The logins of every registration of the instance, which the one session captures. The registration that has the mark stores the rows,
    /// and the one with the lowest server_id does when several have it.
    /// </summary>
    private async Task<IReadOnlyList<AgentLogin>> UnionOfAgentLoginsAsync(
        ServerRuntime server, IReadOnlyList<AgentLogin> own, IReadOnlyList<AgentActivitySibling> siblings, CancellationToken cancellationToken)
    {
        var ownNames = own.Select(static l => l.LoginName).ToHashSet(StringComparer.Ordinal);
        var logins = new List<AgentLogin>();
        foreach (var sibling in siblings.Append(new AgentActivitySibling(server.ServerId, IsSameStart: true, LastFilter: null)).OrderBy(static s => s.ServerId))
        {
            if (sibling.ServerId == server.ServerId)
            {
                logins.AddRange(own);
                continue;
            }

            /* Two servers can report one name. Only the same start is surely the same instance, and rows are left to that one alone. */
            var others = await ReadAgentLoginsAsync(server, sibling.ServerId, cancellationToken);
            logins.AddRange(others
                .Where(l => sibling.IsSameStart || !ownNames.Contains(l.LoginName))
                .Select(static l => l with { StoredElsewhere = true }));
        }

        return logins.DistinctBy(static l => l.LoginName, StringComparer.Ordinal).ToList();
    }

    /// <summary>The logins marked for one registration of the instance. A sid the newest capture did not find is looked up on the instance.</summary>
    private Task<IReadOnlyList<AgentLogin>> ReadAgentLoginsAsync(ServerRuntime server, int serverId, CancellationToken cancellationToken) =>
        AgentIdentityStore.ReadLoginsForServerAsync(
            _postgres, serverId, (sid, token) => DarlingAgentActivitySession.LoginNameAsync(server.ConnectionString, sid, token), CommandTimeoutSeconds, cancellationToken);

    private async Task<IReadOnlyCollection<AgentActivityRegistration>> ReadAgentActivityRegistrationsAsync(int serverId, CancellationToken cancellationToken)
    {
        await using var command = _postgres.CreateCommand(@"
SELECT r.server_id,
       cs.state_key,
       cs.state_value,
       EXISTS
       (
           SELECT 1
           FROM config.agent_identities AS ai
           WHERE ai.kind = $5
           AND   (ai.server_id = r.server_id OR ai.server_id IS NULL)
       ) AS is_marked
FROM
(
    SELECT ms.server_id
    FROM config.config_monitored_servers AS ms
    WHERE ms.is_enabled

    UNION

    SELECT $1
) AS r
LEFT JOIN collect.collector_state AS cs
  ON  cs.server_id = r.server_id
  AND ((cs.collector_name = ANY ($2) AND cs.state_key = $3) OR (cs.collector_name = $4 AND cs.state_key IN ($6, $7)))
WHERE EXISTS (SELECT 1 FROM config.agent_identities AS ai WHERE ai.kind = $5)");
        command.CommandTimeout = CommandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(ServerEpoch.IdentityCarrierCollectors.ToArray());
        command.Parameters.AddWithValue(ServerEpoch.IdentityStateKey);
        command.Parameters.AddWithValue(AgentActivityCollector.Instance.Name);
        command.Parameters.AddWithValue(AgentIdentity.Login);
        command.Parameters.AddWithValue(AgentActivityCollector.FilterStateKey);
        command.Parameters.AddWithValue(AgentActivityCollector.StampStateKey);

        var registrations = new Dictionary<int, AgentActivityRegistration>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var id = reader.GetInt32(0);
            if (id != serverId && !_collectorEnabled(AgentActivityCollector.Instance.Name, id))
            {
                continue;
            }

            var registration = registrations.TryGetValue(id, out var found) ? found : registrations[id] = new(id);
            registration.IsMarked = reader.GetBoolean(3);
            if (reader.IsDBNull(1) || reader.IsDBNull(2))
            {
                continue;
            }

            if (reader.GetString(1) == AgentActivityCollector.FilterStateKey)
            {
                registration.LastFilter = reader.GetString(2);
            }
            else if (ServerEpoch.TryParse(reader.GetString(2), out var stamp) && !string.IsNullOrWhiteSpace(stamp.Name))
            {
                registration.Stamps.Add(stamp);
                registration.OwnStamp = reader.GetString(1) == AgentActivityCollector.StampStateKey ? stamp : registration.OwnStamp;
            }
        }

        return registrations.Values;
    }

    /// <summary>
    /// The registrations of the instance a run reached. Any stamp of its name counts: the collectors of a listener registration can each have
    /// reached another replica.
    /// </summary>
    private static AgentActivityInstance InstanceOf(int serverId, ServerEpoch.Stamp reached, IReadOnlyCollection<AgentActivityRegistration> registrations)
    {
        bool IsReached(ServerEpoch.Stamp stamp) => string.Equals(stamp.Name, reached.Name, StringComparison.OrdinalIgnoreCase);
        bool IsSameStart(ServerEpoch.Stamp stamp) => IsReached(stamp) && stamp.StartTime == reached.StartTime;
        var siblings = new List<AgentActivitySibling>();
        var mayShareUnknown = false;
        foreach (var other in registrations.Where(r => r.ServerId != serverId))
        {
            if (other.Stamps.Any(IsReached))
            {
                /* Rows are left to a registration only where its own run reads them. */
                var isSameStart = other.OwnStamp is { } own ? IsSameStart(own) : other.Stamps.Any(IsSameStart);
                siblings.Add(new AgentActivitySibling(other.ServerId, isSameStart, other.LastFilter));
            }

            mayShareUnknown |= other.IsMarked && (reached.Name is null || other.Stamps.Count == 0);
        }

        return new AgentActivityInstance(reached.Name, siblings, mayShareUnknown);
    }

    /// <summary>Records which logins are in force from now on, when they changed. False when the session does not run.</summary>
    private async Task<bool> SaveAgentLoginPeriodsAsync(ServerRuntime server, CollectorContext context, CancellationToken cancellationToken)
    {
        var isDue = AgentLoginPeriod.NeedsPeriod(context.AgentLoginPeriods, context.AgentLogins);
        var isOwnSession = context.AgentLogins.Any(static l => !l.StoredElsewhere);
        if (!isDue && isOwnSession)
        {
            return true;
        }

        var position = context.AlwaysOnSessionName is { } session
            ? await DarlingAgentActivitySession.CurrentPositionAsync(server.ConnectionString, session, cancellationToken)
            : null;
        if (isDue && (position is not null || isOwnSession))
        {
            context.AgentLoginPeriods = AgentLoginPeriod.With(context.AgentLoginPeriods, context.AgentLogins, position);
            await SaveAgentActivityStateAsync(
                server.ServerId, context, new() { [AgentActivityCollector.PeriodsStateKey] = AgentLoginPeriod.Serialize(context.AgentLoginPeriods) }, cancellationToken);
        }

        return position is not null;
    }

    /// <summary>The rows without the events that another registration of the instance has stored.</summary>
    private async Task<List<AgentActivityCollector.Row>> DropAgentActivityOfSiblingsAsync(
        NpgsqlConnection connection, List<AgentActivityCollector.Row> rows, IReadOnlyList<int> siblings, CancellationToken cancellationToken)
    {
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

    private Task SaveAgentActivityStateAsync(int serverId, CollectorContext context, Dictionary<string, string> state, CancellationToken cancellationToken)
    {
        /* Nearly every run leaves the state as it is, and then writes none. */
        foreach (var (key, value) in state)
        {
            if ((context.State.GetValueOrDefault(key) ?? string.Empty) == value)
            {
                state.Remove(key);
            }
        }

        return SaveCollectorStateAsync(serverId, AgentActivityCollector.Instance.Name, state, cancellationToken);
    }
}
