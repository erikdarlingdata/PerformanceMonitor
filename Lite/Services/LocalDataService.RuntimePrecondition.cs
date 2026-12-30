/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// The most recent run of one collector for one server, the evidence behind the #2546 runtime-precondition answer. Ordered by <c>log_id</c>,
    /// not <c>collection_time</c>, because two runs inside one cycle can share a timestamp. Lite stamps <c>collection_time</c> with the run's START
    /// but takes the id when the run is logged, so the id order is the completion order (Darling's <c>DarlingRuntimePrecondition</c> orders by time, #4974).
    /// <para>Over a <paramref name="range"/> that ends in the past, the newest run inside it (#13447). The archived runs count there, since the
    /// hot table can start after the range. A daily collector the hot table does not name is looked up there too, as far back as its
    /// last run counts (#14072): a size reset empties the hot table, and its next run can be a day away.</para>
    /// </summary>
    public async Task<(string? Status, string? ErrorMessage, DateTime? ObservedUtc)> GetLatestCollectorOutcomeAsync(
        int serverId, string collectorName, (DateTime StartUtc, DateTime EndUtc)? range = null)
    {
        var past = WatchedRange.IsPast(range) ? range : null;
        var outcome = await ReadCollectorOutcomeAsync(serverId, collectorName, past);
        if (past is null && outcome.ObservedUtc is null && CollectorScheduleDefaults.All.ContainsKey(collectorName))
        {
            var intervalMinutes = CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(CollectorScheduleDefaults.ResolveFrequencyMinutes(
                collectorName, CollectorFrequencyMinutes?.Invoke(serverId, collectorName), fleetOverride: null));
            if (ScheduleManager.IsDailyOrLonger(intervalMinutes))
            {
                var nowUtc = DateTime.UtcNow;
                outcome = await ReadCollectorOutcomeAsync(serverId, collectorName, (nowUtc - ScheduleManager.LastRunFloor(intervalMinutes), nowUtc));
            }
        }

        /* One refused run does not explain a past range that was watched in part or read back later. The caller's own watch verdict does. */
        return past is { } judged && CollectorRuntimePrecondition.IsNamedSkip(outcome.Status)
            && (await JudgeWatchedRangeAsync(serverId, collectorName, judged.StartUtc, judged.EndUtc)).OutweighsRefusal
            ? (null, null, null)
            : outcome;
    }

    private async Task<(string? Status, string? ErrorMessage, DateTime? ObservedUtc)> ReadCollectorOutcomeAsync(
        int serverId, string collectorName, (DateTime StartUtc, DateTime EndUtc)? past)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        command.CommandText = past is null
            ? @"
SELECT status, error_message, collection_time
FROM collection_log
WHERE server_id = $1
AND   collector_name = $2
ORDER BY log_id DESC
LIMIT 1"
            : @"
SELECT status, error_message, collection_time
FROM v_collection_log
WHERE server_id = $1
AND   collector_name = $2
AND   collection_time > $3
AND   collection_time <= $4
ORDER BY collection_time DESC, log_id DESC
LIMIT 1";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = collectorName });
        if (past is { } bounds)
        {
            command.Parameters.Add(new DuckDBParameter { Value = bounds.StartUtc });
            command.Parameters.Add(new DuckDBParameter { Value = bounds.EndUtc });
        }

        using var reader = await command.ExecuteReaderAsync();
        if (!await reader.ReadAsync())
        {
            return (null, null, null);
        }

        return (
            reader.IsDBNull(0) ? null : reader.GetString(0),
            reader.IsDBNull(1) ? null : reader.GetString(1),
            reader.IsDBNull(2) ? null : DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc));
    }

    /// <summary>
    /// One round trip for when a collector last ran and when the server last and first collected, so all three describe one instant:
    /// a collector dark while the server collects is gated off by <c>AppliesTo</c>, a server collecting nothing is an outage, and
    /// the first collection feeds the first-run grace. Mirrors Darling's <c>CollectorLastRunSql</c> (#2559).
    /// <para>All three read the bare <c>collection_log</c>, not <c>v_collection_log</c>. Move all three or none.</para>
    /// <para>The first collection is a <c>MIN</c>: Darling's chunk-ordered form relies on TimescaleDB.</para>
    /// <para>The collector half reads the latest run's <c>collection_time</c>, not mere presence: a <c>collection_log</c> row is not
    /// proof of a run (<c>CollectorRuntimePrecondition.GatedOffMessage</c>).</para>
    /// </summary>
    public async Task<(DateTime? CollectorLastRunUtc, DateTime? ServerLastCollectedUtc, DateTime? ServerFirstCollectedUtc)> GetCollectorLastRunAsync(
        int serverId, string collectorName)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        /* All three halves read the bare collection_log together, on purpose (see the summary). */
        command.CommandText = $@"
SELECT (
           SELECT collection_time
           FROM collection_log
           WHERE server_id = $1
           AND   collector_name = $2
           ORDER BY log_id DESC
           LIMIT 1
       ) AS collector_last_run,
       (
           SELECT MAX(collection_time)
           FROM collection_log
           WHERE server_id = $1
           AND   collector_name <> '{CollectionCycleSkip.CollectorName}'
       ) AS server_last_collected,
       (
           SELECT MIN(collection_time)
           FROM collection_log
           WHERE server_id = $1
           AND   collector_name <> '{CollectionCycleSkip.CollectorName}'
       ) AS server_first_collected";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = collectorName });

        using var reader = await command.ExecuteReaderAsync();
        if (!await reader.ReadAsync())
        {
            /* Impossible for this shape (all three are scalar subqueries), but answering "the server has
               collected nothing" keeps the caller on its existing miss rather than asserting a gate from a
               read that told us nothing. */
            return (null, null, null);
        }

        return CollectorRuntimePrecondition.CollectorLastRunFrom(reader);
    }

    /// <summary>
    /// The latest per-database Query Store configuration snapshot, optionally narrowed to the databases a read was scoped to. Reads
    /// <c>v_query_store_health</c>, the relation the grid and <c>get_query_store_health</c> answer from, so it never claims a state they would not confirm.
    /// <para>The database filter is evidence: a caller who scoped a read to one database needs THAT database's configuration, since a
    /// server-wide answer would hide an off database behind a healthy one. A picked database answers from the newest capture that holds it
    /// (#13645), up to <see cref="CollectorRuntimePrecondition.QueryStoreStateLookbackMinutes"/> before the server's newest.</para>
    /// </summary>
    public async Task<(List<CollectorRuntimePrecondition.QueryStoreDatabaseState> States, DateTime? ObservedUtc)>
        GetQueryStoreStatesAsync(int serverId, IReadOnlyList<string>? databaseNames = null, DateTime? endUtc = null)
    {
        var pastEnd = endUtc is { } end && WatchedRange.EndsInThePast(end, DateTime.UtcNow) ? endUtc : null;
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        var dbClause = BuildDbInClause(databaseNames, "database_name", 2, out var dbValues);

        var lookbackMinutes = dbValues.Count == 0
            ? 0
            : CollectorRuntimePrecondition.QueryStoreStateLookbackMinutes(CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(
                CollectorScheduleDefaults.ResolveFrequencyMinutes(
                    "query_store_health", CollectorFrequencyMinutes?.Invoke(serverId, "query_store_health"), fleetOverride: null)));
        var untilEnd = pastEnd is null ? "" : $" AND capture_time <= ${dbValues.Count + 2}";

        command.CommandText = $@"
SELECT database_name, actual_state, capture_time, interval_length_minutes, readonly_reason
FROM v_query_store_health
WHERE server_id = $1{untilEnd}
AND   capture_time >= (SELECT MAX(capture_time) FROM v_query_store_health WHERE server_id = $1{untilEnd}) - to_minutes({lookbackMinutes.ToString(System.Globalization.CultureInfo.InvariantCulture)}){dbClause}
QUALIFY row_number() OVER (PARTITION BY database_name ORDER BY capture_time DESC) = 1
ORDER BY lower(database_name), database_name";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        if (pastEnd is { } bound)
            command.Parameters.Add(new DuckDBParameter { Value = bound });

        var states = new List<CollectorRuntimePrecondition.QueryStoreDatabaseState>();

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            states.Add(new CollectorRuntimePrecondition.QueryStoreDatabaseState(
                reader.IsDBNull(0) ? string.Empty : reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(3) ? null : Convert.ToInt64(reader.GetValue(3), System.Globalization.CultureInfo.InvariantCulture),
                reader.IsDBNull(4) ? null : Convert.ToInt32(reader.GetValue(4), System.Globalization.CultureInfo.InvariantCulture),
                reader.IsDBNull(2) ? null : DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc)));
        }

        return CollectorRuntimePrecondition.NewestCapture(states);
    }

    /// <summary>
    /// #6554: what <see cref="CollectorRuntimePrecondition.QueryStoreReadableSecondaryMessage"/> judges: the stored replica role
    /// (<see cref="NewestAgRoleSql"/>, #13684; none without a properties row) and how many databases in the newest <c>query_store_health</c> capture carry the readable-secondary bit, of how many (leaving out tempdb,
    /// which the on-prem capture always holds, and databases whose Query Store is OFF).
    /// </summary>
    public async Task<(string? AgReplicaRole, int HealthDatabases, int HealthSecondaryDatabases)> GetReadableSecondaryFactsAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();
        var agRelation = await HotFirstRelationAsync(connection, [serverId], "ag_replica_states", "v_ag_replica_states",
            "server_id, collection_time, is_local, role_desc");
        using var command = connection.CreateCommand();
        /* #8570: the newest capture time is read once, and both counts read that one value. */
        command.CommandText = @"
WITH newest AS (
    SELECT MAX(h.capture_time) AS capture_time FROM v_query_store_health AS h WHERE h.server_id = $1),
counts AS (
    SELECT COUNT(*) AS health_databases,
           COUNT(*) FILTER (WHERE (h.readonly_reason & 8) <> 0) AS health_secondary_databases
    FROM v_query_store_health AS h
    WHERE h.server_id = $1 AND h.capture_time = (SELECT n.capture_time FROM newest AS n)
      AND h.database_name <> 'tempdb' AND UPPER(COALESCE(h.actual_state, '')) <> 'OFF'),
props AS (
    SELECT sp.collection_time, sp.ag_replica_role FROM v_server_properties AS sp WHERE sp.server_id = $1 ORDER BY sp.collection_time DESC LIMIT 1),
ag_role AS (
    " + NewestAgRoleSql("(SELECT * FROM " + agRelation + " WHERE server_id = $1)") + @"
)
SELECT
    (SELECT COALESCE(ag_role.role, props.ag_replica_role) FROM props LEFT JOIN ag_role ON ag_role.collection_time >= props.collection_time),
    counts.health_databases,
    counts.health_secondary_databases
FROM counts";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });

        using var reader = await command.ExecuteReaderAsync();
        if (!await reader.ReadAsync())
        {
            return (null, 0, 0);
        }

        return (
            reader.IsDBNull(0) ? null : reader.GetString(0),
            Convert.ToInt32(reader.GetValue(1), System.Globalization.CultureInfo.InvariantCulture),
            Convert.ToInt32(reader.GetValue(2), System.Globalization.CultureInfo.InvariantCulture));
    }

    /// <summary>
    /// #13735: the databases among <paramref name="snapshots"/> (a name and the UTC time of its index snapshot, null for a live read) whose
    /// index usage is a readable secondary's: by their own group's role or standby state now, or that role at that time
    /// (<see cref="LocalReplicaRoles"/>). A database that is none but was one in the <see cref="ReadableSecondaryIndexUsage.RecentDays"/> days
    /// before its counters were read is reported apart (#13760). Darling's twin is <c>DarlingReadableSecondaryDatabases</c>.
    /// </summary>
    public async Task<SecondaryCopies> GetReadableSecondaryDatabasesAsync(int serverId, IEnumerable<(string? Database, DateTime? TakenUtc)> snapshots)
    {
        var asked = snapshots.Where(s => s.Database is not null).Select(s => (Database: s.Database!, s.TakenUtc)).Distinct().ToList();
        if (asked.Count == 0)
        {
            return SecondaryCopies.None;
        }

        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var times = asked.Where(a => a.TakenUtc is not null).Select(a => a.TakenUtc!.Value).Distinct().ToList();
        var since = $"(CAST(${times.Count + 2} AS TIMESTAMP) - INTERVAL 15 DAY)";
        string daysBack(string alias) => $"date_diff('second', {alias}.collection_time, CAST(${times.Count + 2} AS TIMESTAMP)) // 86400";
        using var connection = await OpenConnectionAsync();
        var agRelation = await HotFirstRelationAsync(connection, [serverId], "ag_replica_states", "v_ag_replica_states",
            "server_id, collection_time, is_local, role_desc, ag_name");
        var memberRelation = await HotFirstRelationAsync(connection, [serverId], "ag_database_replica_states", "v_ag_database_replica_states",
            "server_id, collection_time, is_local, database_name, ag_name");
        var linkRelation = await HotFirstRelationAsync(connection, [serverId], "dag_link_states", "v_dag_link_states",
            "server_id, collection_time, is_local, role_desc, member_ag_name");
        var stateRelation = await HotFirstRelationAsync(connection, [serverId], "database_states", "v_database_states",
            "server_id, collection_time, database_name, is_in_standby");
        var logRelation = await HotFirstRelationAsync(connection, [serverId], "collection_log", "v_collection_log",
            "server_id, collection_time, collector_name, status, rows_collected");
        using var command = connection.CreateCommand();
        /* One row per fact. at_index 0 is now, the others are the index snapshots. The newest group snapshot at or before each time
           counts, from one hour before the properties row of that time on, a link snapshot only until a later link run finds no
           distributed group. 'recent' is a last secondary moment in the last 15 days, by the
           databases the group held on each day it was secondary: a database can leave a group that stays secondary. It reads
           the archive views, because the hot tables can hold less. */
        string Newest(string relation) => @"(
    SELECT p.at_index, MAX(n.collection_time) AS taken
    FROM props_at AS p
    JOIN " + relation + @" AS n
      ON n.server_id = $1 AND n.collection_time <= p.at_time AND n.collection_time >= COALESCE(p.taken - INTERVAL 1 HOUR, '-infinity'::TIMESTAMP)
    GROUP BY p.at_index)";
        command.CommandText = @"
WITH times AS (
    SELECT 0 AS at_index, 'infinity'::TIMESTAMP AS at_time" + string.Concat(times.Select((_, i) => $" UNION ALL SELECT {i + 1}, CAST(${i + 2} AS TIMESTAMP)")) + @"),
props_at AS (
    SELECT t.at_index, t.at_time, MAX(sp.collection_time) AS taken, arg_max(struct_pack(role := sp.ag_replica_role), sp.collection_time) AS newest
    FROM times AS t
    LEFT JOIN v_server_properties AS sp ON sp.server_id = $1 AND sp.collection_time <= t.at_time
    GROUP BY t.at_index, t.at_time),
secondary_groups AS (
    SELECT upper(r.ag_name) AS group_name, " + daysBack("r") + @" AS days_back, MAX(r.collection_time) AS at_time
    FROM v_ag_replica_states AS r
    WHERE r.server_id = $1 AND r.collection_time >= " + since + @" AND r.is_local AND upper(r.role_desc) = 'SECONDARY'
    GROUP BY upper(r.ag_name), " + daysBack("r") + @"
    UNION ALL
    SELECT upper(l.member_ag_name), " + daysBack("l") + @", MAX(l.collection_time)
    FROM v_dag_link_states AS l
    WHERE l.server_id = $1 AND l.collection_time >= " + since + @" AND l.is_local AND upper(l.role_desc) = 'SECONDARY'
    GROUP BY upper(l.member_ag_name), " + daysBack("l") + @"),
group_members AS (
    SELECT upper(n.ag_name) AS group_name, " + daysBack("n") + @" AS days_back, n.database_name, MAX(n.collection_time) AS at_time
    FROM v_ag_database_replica_states AS n
    WHERE n.server_id = $1 AND n.collection_time >= " + since + @" AND n.is_local
    GROUP BY upper(n.ag_name), " + daysBack("n") + @", n.database_name)
SELECT p.at_index, 'properties' AS kind, NULL AS group_name, p.newest.role AS fact, NULL::TIMESTAMP AS last_at
FROM props_at AS p
UNION ALL
SELECT a.at_index, 'replica', r.ag_name, r.role_desc, NULL
FROM " + Newest(agRelation) + @" AS a JOIN " + agRelation + @" AS r ON r.server_id = $1 AND r.collection_time = a.taken AND r.is_local
UNION ALL
SELECT a.at_index, 'member', m.ag_name, m.database_name, NULL
FROM " + Newest(memberRelation) + @" AS a JOIN " + memberRelation + @" AS m ON m.server_id = $1 AND m.collection_time = a.taken AND m.is_local
UNION ALL
SELECT a.at_index, 'forwarder', l.member_ag_name, NULL, NULL
FROM " + Newest(linkRelation) + @" AS a JOIN " + linkRelation + @" AS l ON l.server_id = $1 AND l.collection_time = a.taken AND l.is_local AND upper(l.role_desc) = 'SECONDARY'
JOIN times AS t ON t.at_index = a.at_index
WHERE NOT EXISTS (
    SELECT 1 FROM " + logRelation + @" AS g
    WHERE g.server_id = $1 AND g.collection_time > a.taken AND g.collection_time <= t.at_time AND g.collector_name = 'dag_link_states' AND " + DistributedGroupRole.EmptyRunSql + @")
UNION ALL
SELECT 0, 'standby', NULL, s.database_name, NULL
FROM " + stateRelation + @" AS s
WHERE s.server_id = $1 AND s.is_in_standby AND s.collection_time = (SELECT MAX(n.collection_time) FROM " + stateRelation + @" AS n WHERE n.server_id = $1)
UNION ALL
SELECT 0, 'recent', NULL, m.database_name, MAX(LEAST(m.at_time, g.at_time))
FROM secondary_groups AS g
JOIN group_members AS m ON m.group_name = g.group_name AND m.days_back = g.days_back
GROUP BY m.database_name
UNION ALL
SELECT 0, 'recent', NULL, s.database_name, MAX(s.collection_time)
FROM v_database_states AS s
WHERE s.server_id = $1 AND s.is_in_standby AND s.collection_time >= " + since + @"
GROUP BY s.database_name
UNION ALL
SELECT 0, 'recent', NULL, NULL, MAX(sp.collection_time)
FROM v_server_properties AS sp
WHERE sp.server_id = $1 AND sp.collection_time >= " + since + @" AND upper(sp.ag_replica_role) = 'SECONDARY'
AND   NOT EXISTS (SELECT 1 FROM v_ag_replica_states AS n WHERE n.server_id = $1 AND n.collection_time >= " + since + @")
HAVING COUNT(*) > 0";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        foreach (var taken in times)
        {
            command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(taken, DateTimeKind.Unspecified) });
        }

        command.Parameters.Add(new DuckDBParameter { Value = now });

        var roles = Enumerable.Range(0, times.Count + 1).Select(_ => new LocalReplicaRoles()).ToArray();
        var lastSecondary = new List<(string? Database, DateTime LastUtc)>();
        using (var reader = await command.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
            {
                if (reader.GetString(1) == LocalReplicaRoles.RecentKind)
                {
                    lastSecondary.Add((reader.IsDBNull(3) ? null : reader.GetString(3), reader.GetDateTime(4)));
                    continue;
                }

                roles[Convert.ToInt32(reader.GetValue(0), System.Globalization.CultureInfo.InvariantCulture)].Add(
                    reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetString(2), reader.IsDBNull(3) ? null : reader.GetString(3));
            }
        }

        return SecondaryCopies.Of(
            asked.Select(a => (a.Database, a.TakenUtc ?? now,
                ReadableSecondaryIndexUsage.IsSecondaryCopy(a.Database, roles[0], a.TakenUtc is { } at ? roles[times.IndexOf(at) + 1] : null))),
            lastSecondary);
    }
}
