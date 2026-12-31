/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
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
            var facts = (await ReadFactsAsync(postgres, [serverId], commandTimeoutSeconds, cancellationToken))[0];
            var ownRun = OwnRunCapturedNothing(facts.HintsRows, facts.HintsAgeSeconds, ownRunMaxAge, facts.HintsNote);
            return (Judge(facts, serverName, healthCaptureRefreshes, ownRun), ownRun);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return (null, false);
        }
    }

    private static string? Judge(ServerFacts facts, string serverName, bool healthCaptureRefreshes, bool ownRun) =>
        Message(
            serverName, facts.Role, (int)facts.HealthDatabases, (int)facts.HealthSecondaryDatabases, facts.ReplicaConfigured, healthCaptureRefreshes,
            facts.RunFanout, facts.RunExists, ownRun, ownRun && OwnRunSaysSecondary(facts.HintsNote));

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

    /// <summary>How far back the first look for a newest row goes. Only a server it finds none for is asked again without that bound.</summary>
    private static readonly TimeSpan NewestSpan = TimeSpan.FromDays(2);

    /// <summary>
    /// The rows <see cref="FactsSql"/> starts from: each server's newest health capture, and the time and role of its newest properties row.
    /// $1 server ids, $2 and $3 the oldest capture and properties row looked at.
    /// </summary>
    internal const string StartSql = @"
SELECT ids.server_id,
    (SELECT MAX(h.capture_time) FROM v_query_store_health AS h WHERE h.server_id = ids.server_id AND h.capture_time >= $2),
    props.collection_time,
    props.ag_replica_role::text
FROM unnest($1::integer[]) AS ids (server_id)
LEFT JOIN LATERAL (
    SELECT sp.collection_time, sp.ag_replica_role
    FROM server_properties AS sp
    WHERE sp.server_id = ids.server_id AND sp.collection_time >= $3
    ORDER BY sp.collection_time DESC
    LIMIT 1) AS props ON true";

    /// <summary>
    /// One row per server with the facts <see cref="Message(string, string?, int, int, bool, bool, long?, bool, bool, bool)"/> judges. $1 server
    /// ids, and for each $2 its newest capture (-infinity for none), $3 and $4 the time (infinity for none) and role of its newest properties row.
    /// $5 and $6 are the smallest of $2 and $3 that were found, $7 the oldest run looked at. They stand beside the exact conditions because the
    /// planner takes every chunk for a bound that comes from another row. The role follows <see cref="DarlingFinOpsInventoryReader.NewestAgRoleJoin"/>.
    /// </summary>
    internal const string FactsSql = @"
SELECT s.server_id,
       COALESCE(ag_role.ag_replica_role, s.ag_replica_role),
       EXISTS (SELECT 1 FROM config.config_monitored_servers AS c WHERE c.server_id = s.server_id AND NULLIF(btrim(c.query_store_replica), '') IS NOT NULL),
       counts.health_databases,
       counts.health_secondary_databases,
       run.fanout_item_count::bigint,
       run.log_id IS NOT NULL,
       hints.rows_collected::bigint,
       hints.age_seconds,
       hints.note
FROM unnest($1::integer[], $2::timestamp[], $3::timestamp[], $4::text[]) AS s (server_id, capture_time, properties_time, ag_replica_role)
LEFT JOIN LATERAL (
    SELECT CASE a.role_desc WHEN 'PRIMARY' THEN 'Primary' ELSE 'Secondary' END AS ag_replica_role
    FROM ag_replica_states AS a
    WHERE a.server_id = s.server_id AND a.collection_time >= s.properties_time AND a.collection_time >= $6
      AND a.is_local AND a.role_desc IN ('PRIMARY', 'SECONDARY')
    ORDER BY a.collection_time DESC, a.role_desc
    LIMIT 1) AS ag_role ON true
CROSS JOIN LATERAL (
    SELECT COUNT(*) AS health_databases,
           COUNT(*) FILTER (WHERE (h.readonly_reason & 8) <> 0) AS health_secondary_databases
    FROM v_query_store_health AS h
    WHERE h.server_id = s.server_id AND h.capture_time = s.capture_time AND h.capture_time >= $5
      AND h.database_name <> 'tempdb' AND UPPER(COALESCE(h.actual_state, '')) <> 'OFF') AS counts
LEFT JOIN LATERAL (
    SELECT cl.log_id, cl.fanout_item_count
    FROM collection_log AS cl
    WHERE cl.server_id = s.server_id AND cl.collector_name = 'query_store' AND cl.status = 'SUCCESS'
      AND cl.collection_time > s.capture_time AND cl.collection_time >= $7
    ORDER BY cl.collection_time DESC
    LIMIT 1) AS run ON true
LEFT JOIN LATERAL (
    SELECT cl.rows_collected, EXTRACT(EPOCH FROM ((now() AT TIME ZONE 'UTC') - cl.collection_time))::double precision AS age_seconds, cl.error_message AS note
    FROM collection_log AS cl
    WHERE cl.server_id = s.server_id AND cl.collector_name = 'query_store_hints' AND cl.status = 'SUCCESS'
      AND cl.collection_time > s.capture_time AND cl.collection_time >= $7
    ORDER BY cl.collection_time DESC
    LIMIT 1) AS hints ON true";

    /// <summary>One server's facts. The hints values are null when no such run is logged after the capture.</summary>
    internal sealed record ServerFacts(
        int ServerId, string? Role, bool ReplicaConfigured, long HealthDatabases, long HealthSecondaryDatabases,
        long? RunFanout, bool RunExists, long? HintsRows, double? HintsAgeSeconds, string? HintsNote);

    private static async Task<IReadOnlyList<ServerFacts>> ReadFactsAsync(
        NpgsqlDataSource postgres, int[] serverIds, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        /* A capture or run that lands between two statements must not be in one and missing in the other. */
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);
        return await ReadFactsAsync(connection, serverIds, DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified), commandTimeoutSeconds, cancellationToken);
    }

    /// <summary>One entry for each of <paramref name="serverIds"/> (distinct), at <paramref name="now"/> (naive UTC), on an open connection.</summary>
    internal static async Task<IReadOnlyList<ServerFacts>> ReadFactsAsync(
        NpgsqlConnection connection, int[] serverIds, DateTime now, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        /* All statements share the one time limit, so the caller waits no longer than it asked for. */
        var clock = Stopwatch.StartNew();
        int SecondsLeft() => commandTimeoutSeconds <= 0 ? 0 : Math.Max(1, commandTimeoutSeconds - (int)clock.Elapsed.TotalSeconds);

        var recent = now - NewestSpan;
        var starts = await ReadStartsAsync(connection, serverIds, recent, recent, SecondsLeft(), cancellationToken);
        var incomplete = starts.Values.Where(s => s.Capture is null || s.Properties is null).ToList();
        if (incomplete.Count > 0)
        {
            var again = await ReadStartsAsync(
                connection,
                incomplete.Select(s => s.ServerId).ToArray(),
                incomplete.Any(s => s.Capture is null) ? DateTime.MinValue : recent,
                incomplete.Any(s => s.Properties is null) ? DateTime.MinValue : recent,
                SecondsLeft(),
                cancellationToken);
            foreach (var start in again.Values)
            {
                starts[start.ServerId] = start;
            }
        }

        var oldestCapture = starts.Values.Min(s => s.RunsAfter);
        var runsFrom = oldestCapture > recent ? oldestCapture : recent;
        var facts = await ReadFactsAsync(connection, [.. starts.Values], runsFrom, SecondsLeft(), cancellationToken);

        /* A run between an old capture and the first look back counts too. */
        var unread = starts.Values.Where(s => s.RunsAfter < runsFrom && facts[s.ServerId] is not { RunExists: true, HintsAgeSeconds: not null }).ToList();
        if (unread.Count > 0)
        {
            foreach (var (serverId, read) in await ReadFactsAsync(connection, unread, unread.Min(s => s.RunsAfter), SecondsLeft(), cancellationToken))
            {
                facts[serverId] = read;
            }
        }

        return [.. facts.Values];
    }

    /// <summary>A server's newest health capture and newest properties row, each null when the look back found none.</summary>
    private sealed record Start(int ServerId, DateTime? Capture, DateTime? Properties, string? Role)
    {
        /// <summary>Runs after this time count: any run when there is no capture.</summary>
        public DateTime RunsAfter => Capture ?? DateTime.MinValue;
    }

    private static async Task<Dictionary<int, Start>> ReadStartsAsync(
        NpgsqlConnection connection, int[] serverIds, DateTime capturesFrom, DateTime propertiesFrom, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(StartSql, connection) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = serverIds });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = capturesFrom });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = propertiesFrom });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var starts = new Dictionary<int, Start>();
        while (await reader.ReadAsync(cancellationToken))
        {
            var serverId = reader.GetInt32(0);
            starts[serverId] = new Start(
                serverId,
                reader.IsDBNull(1) ? null : reader.GetDateTime(1),
                reader.IsDBNull(2) ? null : reader.GetDateTime(2),
                reader.IsDBNull(3) ? null : reader.GetString(3));
        }

        return starts;
    }

    private static async Task<Dictionary<int, ServerFacts>> ReadFactsAsync(
        NpgsqlConnection connection, List<Start> starts, DateTime runsFrom, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        /* Npgsql sends MinValue and MaxValue as -infinity and infinity. A table no server has a start in is read from infinity on: no chunk. */
        await using var command = new NpgsqlCommand(FactsSql, connection) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = starts.Select(s => s.ServerId).ToArray() });
        command.Parameters.Add(new NpgsqlParameter<DateTime[]> { TypedValue = starts.Select(s => s.RunsAfter).ToArray() });
        command.Parameters.Add(new NpgsqlParameter<DateTime[]> { TypedValue = starts.Select(s => s.Properties ?? DateTime.MaxValue).ToArray() });
        command.Parameters.Add(new NpgsqlParameter<string?[]> { TypedValue = starts.Select(s => s.Role).ToArray() });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = starts.Min(s => s.Capture) ?? DateTime.MaxValue });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = starts.Min(s => s.Properties) ?? DateTime.MaxValue });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = runsFrom });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var facts = new Dictionary<int, ServerFacts>();
        while (await reader.ReadAsync(cancellationToken))
        {
            var read = Facts(reader);
            facts[read.ServerId] = read;
        }

        return facts;
    }

    private static ServerFacts Facts(NpgsqlDataReader reader) => new(
        reader.GetInt32(0),
        reader.IsDBNull(1) ? null : reader.GetString(1),
        reader.GetBoolean(2),
        reader.GetInt64(3),
        reader.GetInt64(4),
        reader.IsDBNull(5) ? null : reader.GetInt64(5),
        reader.GetBoolean(6),
        reader.IsDBNull(7) ? null : reader.GetInt64(7),
        reader.IsDBNull(8) ? null : reader.GetDouble(8),
        reader.IsDBNull(9) ? null : reader.GetString(9));

    /// <summary>One server the fleet form asks about: its id, the name the sentence carries, and whether its <c>query_store_health</c> capture can refresh.</summary>
    public readonly record struct FleetServer(int ServerId, string ServerName, bool HealthCaptureRefreshes);

    /// <summary>
    /// #8361: the readable-secondary sentence for each of <paramref name="servers"/> that is one, under the gate's judgment
    /// (<see cref="MessageAsync(NpgsqlDataSource, int, string, bool, int, CancellationToken)"/>), from one read of <see cref="FactsSql"/>. A server that is not one has no entry. Empty when the read fails or there is no server to ask about.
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
            foreach (var facts in await ReadFactsAsync(postgres, [.. byId.Keys], commandTimeoutSeconds, cancellationToken))
            {
                var server = byId[facts.ServerId];
                var ownRun = OwnRunCapturedNothing(facts.HintsRows, facts.HintsAgeSeconds, maxAge: null, facts.HintsNote);
                if (Judge(facts, server.ServerName, server.HealthCaptureRefreshes, ownRun) is { } message)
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
