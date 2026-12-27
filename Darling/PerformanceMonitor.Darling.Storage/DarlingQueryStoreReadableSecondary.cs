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
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage.FinOps;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #6554: the readable-secondary question for a Query Store read, asked of the store. Lives here (#7376) because the viewer's
/// "Resource use by query tag" window has no route to the service assembly and must say the same words as the MCP tools. The
/// judgment and wording are <see cref="CollectorRuntimePrecondition.QueryStoreReadableSecondaryMessage"/>.
/// </summary>
public static class DarlingQueryStoreReadableSecondary
{
    /// <summary>
    /// The facts <see cref="CollectorRuntimePrecondition.QueryStoreReadableSecondaryMessage"/> judges, in one round trip ($1 server_id).
    /// The newest capture time is read once and every part uses that value (#8570). The role is the one FinOps shows
    /// (<see cref="DarlingFinOpsInventoryReader.NewestAgRoleJoin"/>, #13684). With no properties row there is no role.
    /// </summary>
    public const string FactsSql = @"
WITH newest AS (
    SELECT MAX(h.capture_time) AS capture_time FROM v_query_store_health AS h WHERE h.server_id = $1),
counts AS (
    SELECT COUNT(*) AS health_databases,
           COUNT(*) FILTER (WHERE (h.readonly_reason & 8) <> 0) AS health_secondary_databases
    FROM v_query_store_health AS h
    WHERE h.server_id = $1 AND h.capture_time = (SELECT n.capture_time FROM newest AS n) AND h.database_name <> 'tempdb' AND UPPER(COALESCE(h.actual_state, '')) <> 'OFF')
SELECT
    (SELECT COALESCE(ag_role.ag_replica_role, props.ag_replica_role)
     FROM (
        SELECT sp.server_id, sp.collection_time, sp.ag_replica_role
        FROM server_properties AS sp
        WHERE sp.server_id = $1
        ORDER BY sp.collection_time DESC
        LIMIT 1) AS props
" + DarlingFinOpsInventoryReader.NewestAgRoleJoin + @"),
    (SELECT COALESCE(NULLIF(btrim(c.query_store_replica), ''), NULL) FROM config.config_monitored_servers AS c WHERE c.server_id = $1),
    counts.health_databases,
    counts.health_secondary_databases,
    run.fanout_item_count::bigint,
    run.log_id IS NOT NULL,
    hints.rows_collected::bigint,
    hints.age_seconds,
    hints.note
FROM newest
CROSS JOIN counts
LEFT JOIN LATERAL (
    SELECT cl.log_id, cl.fanout_item_count
    FROM collection_log AS cl
    WHERE cl.server_id = $1 AND cl.collector_name = 'query_store' AND cl.status = 'SUCCESS'
      AND cl.collection_time > COALESCE(newest.capture_time, '-infinity'::timestamp)
    ORDER BY cl.collection_time DESC
    LIMIT 1) AS run ON TRUE
LEFT JOIN LATERAL (
    SELECT cl.rows_collected, EXTRACT(EPOCH FROM ((now() AT TIME ZONE 'UTC') - cl.collection_time))::double precision AS age_seconds, cl.error_message AS note
    FROM collection_log AS cl
    WHERE cl.server_id = $1 AND cl.collector_name = 'query_store_hints' AND cl.status = 'SUCCESS'
      AND cl.collection_time > COALESCE(newest.capture_time, '-infinity'::timestamp)
    ORDER BY cl.collection_time DESC
    LIMIT 1) AS hints ON TRUE";

    /// <summary>
    /// #8541: how long a <c>query_store_hints</c> run that captured no database keeps the scheduler's gate closed over a frozen
    /// capture: one hour, the <c>query_store_health</c> refresh cadence. After it one run goes through, and its own read of each
    /// database's <c>readonly_reason</c> decides the next hour.
    /// </summary>
    public static readonly TimeSpan OwnRunProbeInterval = TimeSpan.FromHours(1);

    /// <summary>
    /// The judgment with the newest capture counted as one the <c>query_store_health</c> collector refreshes, for a caller that has not
    /// resolved that collector's schedule. Callers that resolve it use
    /// <see cref="MessageAsync(NpgsqlDataSource, int, string, bool, int, CancellationToken)"/>.
    /// </summary>
    public static Task<string?> MessageAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, int commandTimeoutSeconds, CancellationToken cancellationToken = default) =>
        MessageAsync(postgres, serverId, serverName, healthCaptureRefreshes: true, commandTimeoutSeconds, cancellationToken);

    /// <summary>
    /// #6554, #8361: the one-line reason a Query Store read on this server is empty because it is a readable secondary with
    /// <c>query_store_replica</c> off, or <c>null</c> when it is not or the read fails (it runs on a path that already found nothing).
    /// Built from <see cref="FactsSql"/> by <see cref="Message"/>. <paramref name="healthCaptureRefreshes"/> is whether the
    /// <c>query_store_health</c> collector's effective schedule lets it refresh the capture on this server.
    /// </summary>
    public static async Task<string?> MessageAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, bool healthCaptureRefreshes, int commandTimeoutSeconds, CancellationToken cancellationToken = default) =>
        (await JudgeAsync(postgres, serverId, serverName, healthCaptureRefreshes, ownRunMaxAge: null, commandTimeoutSeconds, cancellationToken)).Message;

    /// <summary>
    /// #8541: whether the scheduler's <c>query_store_hints</c> gate stands down for a slot: the server is judged a readable secondary, or
    /// the collector's own run within <see cref="OwnRunProbeInterval"/> stored no row, even after the capture ages out of retention.
    /// Past the interval the gate opens for one run, so a server that stopped being a secondary is found. The reads keep
    /// <see cref="MessageAsync(NpgsqlDataSource, int, string, bool, int, CancellationToken)"/>: a run with no row does not say why.
    /// </summary>
    public static async Task<bool> GateStandsDownAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, bool healthCaptureRefreshes, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        var (message, ownRunCapturedNothing) = await JudgeAsync(
            postgres, serverId, serverName, healthCaptureRefreshes, OwnRunProbeInterval, commandTimeoutSeconds, cancellationToken);
        return message is not null || ownRunCapturedNothing;
    }

    private static async Task<(string? Message, bool OwnRunCapturedNothing)> JudgeAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, bool healthCaptureRefreshes, TimeSpan? ownRunMaxAge, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        try
        {
            await using var command = postgres.CreateCommand(FactsSql);
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return (null, false);
            }

            var ownRunNote = reader.IsDBNull(8) ? null : reader.GetString(8);
            var ownRun = OwnRunCapturedNothing(
                reader.IsDBNull(6) ? null : reader.GetInt64(6),
                reader.IsDBNull(7) ? null : reader.GetDouble(7),
                ownRunMaxAge,
                ownRunNote);
            return (Message(
                serverName,
                reader.IsDBNull(0) ? null : reader.GetString(0),
                (int)reader.GetInt64(2),
                (int)reader.GetInt64(3),
                replicaConfigured: !reader.IsDBNull(1),
                healthCaptureRefreshes,
                reader.IsDBNull(4) ? null : reader.GetInt64(4),
                reader.GetBoolean(5),
                ownRun,
                ownRun && OwnRunSaysSecondary(ownRunNote)), ownRun);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return (null, false);
        }
    }

    /// <summary>
    /// #8402: the shared judgment of the scheduler's gate, <c>get_collection_health</c> and the Query Store reads. Null when the server is
    /// not a readable secondary or has a <c>query_store_replica</c>. The newest <c>query_store_health</c> capture counts while that
    /// collector can refresh it (<paramref name="healthCaptureRefreshes"/>). A frozen one is overruled only by an Availability Group role
    /// (<see cref="RoleAnswers"/>), as under PRIMARY it is a failover. A null, Standalone or other role answers nothing (Standalone covers
    /// a readable standby and a promoted primary), so the newest successful <c>query_store</c> run after the capture decides: it skips
    /// secondaries, so databases found drop the capture and none found corroborates it. With no later run the role decides.
    /// This form ignores the <c>query_store_hints</c> run.
    /// </summary>
    /// <param name="healthDatabases">Databases in the newest capture, without tempdb and any with Query Store OFF.</param>
    /// <param name="healthSecondaryDatabases">Of those, how many carry the readable-secondary bit.</param>
    /// <param name="newerRunFanout">Databases the newest successful <c>query_store</c> run after the capture found
    /// (<c>fanout_item_count</c>), null when none or no run.</param>
    /// <param name="newerRunExists">Whether a successful <c>query_store</c> run after the capture is logged at all.</param>
    public static string? Message(
        string serverName, string? agReplicaRole, int healthDatabases, int healthSecondaryDatabases, bool replicaConfigured, bool healthCaptureRefreshes,
        long? newerRunFanout, bool newerRunExists) =>
        Message(
            serverName, agReplicaRole, healthDatabases, healthSecondaryDatabases, replicaConfigured, healthCaptureRefreshes,
            newerRunFanout, newerRunExists, ownRunCapturedNothing: false);

    /// <summary>
    /// #8541: <see cref="Message(string, string?, int, int, bool, bool, long?, bool)"/> plus the <c>query_store_hints</c> collector's
    /// newest run. That collector skips secondaries, so a successful run after the capture with no row
    /// (<paramref name="ownRunCapturedNothing"/>) keeps a frozen capture counting whatever the role: a distributed AG
    /// forwarder (such as a cross-region read replica) reports PRIMARY while every database's Query Store is a
    /// secondary's. A newer <c>query_store</c> run that found databases overrules it, and a run that stored a marker
    /// row leaves it to the role and that run.
    /// </summary>
    public static string? Message(
        string serverName, string? agReplicaRole, int healthDatabases, int healthSecondaryDatabases, bool replicaConfigured, bool healthCaptureRefreshes,
        long? newerRunFanout, bool newerRunExists, bool ownRunCapturedNothing, bool ownRunSaysSecondary = false)
    {
        /* A live primary's run stores zero rows most slots (closed intervals only), so its rows say nothing; the enumeration does. */
        var queryStoreRunFoundDatabases = newerRunExists && (newerRunFanout ?? 0) > 0;
        if (ownRunSaysSecondary && !queryStoreRunFoundDatabases)
        {
            /* #8541: the collector's own run read each database's readonly_reason and logged that every one was a secondary
               (ownRunSaysSecondary). That needs no capture, so it answers once the capture has aged out of retention. */
            return CollectorRuntimePrecondition.QueryStoreReadableSecondaryMessage(serverName, agReplicaRole, 1, 1, replicaConfigured, SettingClause);
        }

        var captureCounts = healthCaptureRefreshes
            || (ownRunCapturedNothing && !queryStoreRunFoundDatabases)
            || (!RoleAnswers(agReplicaRole) && newerRunExists && (newerRunFanout ?? 0) == 0);
        return CollectorRuntimePrecondition.QueryStoreReadableSecondaryMessage(
            serverName,
            agReplicaRole,
            captureCounts ? healthDatabases : 0,
            captureCounts ? healthSecondaryDatabases : 0,
            replicaConfigured,
            SettingClause);
    }

    /// <summary>
    /// Whether the newest successful <c>query_store_hints</c> run after the capture stored no row (<paramref name="rowsCollected"/> 0,
    /// null when no such run), within <paramref name="maxAge"/> when given (<paramref name="ageSeconds"/> on the store's clock).
    /// </summary>
    /// <paramref name="note"/> is the run's <c>error_message</c>: any note but
    /// <see cref="CollectorRuntimePrecondition.QueryStoreAllSecondaryRunNote"/> means not every database was read, so the run is no answer.
    public static bool OwnRunCapturedNothing(long? rowsCollected, double? ageSeconds, TimeSpan? maxAge, string? note) =>
        rowsCollected == 0
        && (string.IsNullOrWhiteSpace(note) || OwnRunSaysSecondary(note))
        && (maxAge is null || (ageSeconds ?? double.MaxValue) <= maxAge.Value.TotalSeconds);

    /// <summary>Whether a run's note is the one a <c>query_store_hints</c> run logs when every database it read was a readable secondary.</summary>
    public static bool OwnRunSaysSecondary(string? note) =>
        note is not null && note.Contains(CollectorRuntimePrecondition.QueryStoreAllSecondaryRunNote, StringComparison.Ordinal);

    /// <summary>
    /// Whether a collected <c>ag_replica_role</c> names an Availability Group role, PRIMARY or SECONDARY. Standalone (a readable
    /// standby among them), RESOLVING, blank and null do not, and say nothing about whether the server's Query Store is the primary's.
    /// </summary>
    public static bool RoleAnswers(string? agReplicaRole)
    {
        var role = agReplicaRole?.Trim();
        return string.Equals(role, "Primary", StringComparison.OrdinalIgnoreCase)
            || string.Equals(role, "Secondary", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// #8361: <see cref="FactsSql"/> for a set of servers in one statement, $1 an integer array of server ids: one row per id, with
    /// the replica role by the rule of <see cref="FactsSql"/>, whether a <c>query_store_replica</c> is named, and the newest capture's counts (0 and 0 for
    /// a server with no capture). One command for the whole fleet because the fleet form of <c>get_collection_health</c> answers outside
    /// admission. #8570: each server's newest capture is one index probe, not a grouping of every capture.
    /// </summary>
    public const string FleetFactsSql = @"
WITH ids AS (SELECT unnest($1::integer[]) AS server_id),
role AS (
    SELECT props.server_id, COALESCE(ag_role.ag_replica_role, props.ag_replica_role) AS ag_replica_role
    FROM ids
    CROSS JOIN LATERAL (
        SELECT sp.server_id, sp.collection_time, sp.ag_replica_role
        FROM server_properties AS sp
        WHERE sp.server_id = ids.server_id
        ORDER BY sp.collection_time DESC
        LIMIT 1) AS props
" + DarlingFinOpsInventoryReader.NewestAgRoleJoin + @"),
newest AS (
    SELECT ids.server_id, nw.capture_time
    FROM ids
    CROSS JOIN LATERAL (
        SELECT MAX(h.capture_time) AS capture_time FROM v_query_store_health AS h WHERE h.server_id = ids.server_id) AS nw),
counts AS (
    SELECT n.server_id, c.health_databases, c.health_secondary_databases
    FROM newest AS n
    CROSS JOIN LATERAL (
        SELECT COUNT(*) AS health_databases,
               COUNT(*) FILTER (WHERE (h.readonly_reason & 8) <> 0) AS health_secondary_databases
        FROM v_query_store_health AS h
        WHERE h.server_id = n.server_id AND h.capture_time = n.capture_time
          AND h.database_name <> 'tempdb' AND UPPER(COALESCE(h.actual_state, '')) <> 'OFF') AS c)
SELECT ids.server_id,
       role.ag_replica_role,
       EXISTS (SELECT 1 FROM config.config_monitored_servers AS c WHERE c.server_id = ids.server_id AND NULLIF(btrim(c.query_store_replica), '') IS NOT NULL) AS replica_configured,
       COALESCE(counts.health_databases, 0),
       COALESCE(counts.health_secondary_databases, 0),
       run.fanout_item_count::bigint,
       run.log_id IS NOT NULL,
       hints.rows_collected::bigint,
       hints.age_seconds,
       hints.note
FROM ids
LEFT JOIN role ON role.server_id = ids.server_id
LEFT JOIN newest AS n ON n.server_id = ids.server_id
LEFT JOIN counts ON counts.server_id = ids.server_id
LEFT JOIN LATERAL (
    SELECT cl.log_id, cl.fanout_item_count
    FROM collection_log AS cl
    WHERE cl.server_id = ids.server_id AND cl.collector_name = 'query_store' AND cl.status = 'SUCCESS'
      AND cl.collection_time > COALESCE(n.capture_time, '-infinity'::timestamp)
    ORDER BY cl.collection_time DESC
    LIMIT 1) AS run ON TRUE
LEFT JOIN LATERAL (
    SELECT cl.rows_collected, EXTRACT(EPOCH FROM ((now() AT TIME ZONE 'UTC') - cl.collection_time))::double precision AS age_seconds, cl.error_message AS note
    FROM collection_log AS cl
    WHERE cl.server_id = ids.server_id AND cl.collector_name = 'query_store_hints' AND cl.status = 'SUCCESS'
      AND cl.collection_time > COALESCE(n.capture_time, '-infinity'::timestamp)
    ORDER BY cl.collection_time DESC
    LIMIT 1) AS hints ON TRUE";

    /// <summary>One server the fleet form asks about: its id, the name the sentence carries, and whether its <c>query_store_health</c> capture can refresh.</summary>
    public readonly record struct FleetServer(int ServerId, string ServerName, bool HealthCaptureRefreshes);

    /// <summary>
    /// #8361: the readable-secondary sentence for each of <paramref name="servers"/> that is one, under the gate's judgment
    /// (<see cref="MessageAsync(NpgsqlDataSource, int, string, bool, int, CancellationToken)"/>), from one <see cref="FleetFactsSql"/>
    /// round trip. A server that is not one has no entry. Empty when the read fails or there is no server to ask about.
    /// </summary>
    public static async Task<IReadOnlyDictionary<int, string>> MessagesAsync(
        NpgsqlDataSource postgres, IReadOnlyList<FleetServer> servers, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        var messages = new Dictionary<int, string>();
        if (servers.Count == 0)
        {
            return messages;
        }

        try
        {
            var byId = servers.ToDictionary(s => s.ServerId);
            await using var command = postgres.CreateCommand(FleetFactsSql);
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = servers.Select(s => s.ServerId).Distinct().ToArray() });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                if (!byId.TryGetValue(reader.GetInt32(0), out var server))
                {
                    continue;
                }

                var fleetNote = reader.IsDBNull(9) ? null : reader.GetString(9);
                var fleetOwnRun = OwnRunCapturedNothing(
                    reader.IsDBNull(7) ? null : reader.GetInt64(7),
                    reader.IsDBNull(8) ? null : reader.GetDouble(8),
                    maxAge: null,
                    fleetNote);
                var message = Message(
                    server.ServerName,
                    reader.IsDBNull(1) ? null : reader.GetString(1),
                    (int)reader.GetInt64(3),
                    (int)reader.GetInt64(4),
                    replicaConfigured: reader.GetBoolean(2),
                    server.HealthCaptureRefreshes,
                    reader.IsDBNull(5) ? null : reader.GetInt64(5),
                    reader.GetBoolean(6),
                    fleetOwnRun,
                    fleetOwnRun && OwnRunSaysSecondary(fleetNote));
                if (message is not null)
                {
                    messages[server.ServerId] = message;
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            messages.Clear();
        }

        return messages;
    }

    /// <summary>Why the product does not read Query Store on a readable secondary, and the setting that changes that.</summary>
    private const string SettingClause =
        "Darling collects Query Store from a registered server only when that server is not a readable secondary, and query_store_replica is off for it. " +
        "Register the primary, or set query_store_replica on the primary to read Query Store from a readable secondary (edit_server).";
}
