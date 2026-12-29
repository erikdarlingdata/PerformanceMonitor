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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>
/// #13735: which databases are a readable secondary on a server, for the reads that judge an index by its usage counters. Each database's
/// own group decides, now and at the time of the index snapshot. Where no group row answers, the test of
/// <see cref="DarlingQueryStoreReadableSecondary"/> does. #13760: a database that is none now but was one shortly before is reported apart.
/// </summary>
public static class DarlingReadableSecondaryDatabases
{
    /// <summary>
    /// One row per role fact. $1 server_id, $2 the index snapshot times. <c>at_index</c> 0 is now, 1 the first of $2. A server without group
    /// members also gets <see cref="DarlingQueryStoreReadableSecondary.FactsSql"/>, repeated on each row. With members that part does not run.
    /// The newest group snapshot at or before each time counts, from one hour before the properties row of that time on. A link snapshot
    /// counts only until a later link run finds no distributed group.
    /// $3 is the current time. Kind <c>recent</c> is a database's last secondary moment in the 15 days before it, by the databases its group held
    /// at the group's last secondary moment of each day: a database can leave a group that stays secondary. Members and standby are read at one
    /// snapshot a day, because both tables hold a row per database and minute.
    /// #14004: a table is read at a snapshot's time in a lateral subquery, where OFFSET 0 keeps the planner from making it a join. A join on that
    /// time reads the whole kept history of the server.
    /// </summary>
    public const string FactsSql = @"
WITH asof AS (
    SELECT t.at_index, props.role, r.taken AS replicas_at, m.taken AS members_at,
        CASE WHEN NOT EXISTS (
            SELECT 1 FROM collection_log AS g
            WHERE g.server_id = $1 AND g.collection_time > l.taken AND g.collection_time <= t.at
            AND   g.collector_name = 'dag_link_states' AND " + DistributedGroupRole.EmptyRunSql + @") THEN l.taken END AS links_at
    FROM (
        SELECT 0 AS at_index, 'infinity'::timestamp AS at
        UNION ALL
        SELECT u.i, u.at FROM unnest($2::timestamp[]) WITH ORDINALITY AS u (at, i)) AS t
    LEFT JOIN LATERAL (
        SELECT sp.ag_replica_role AS role, sp.collection_time - INTERVAL '1 hour' AS since
        FROM server_properties AS sp
        WHERE sp.server_id = $1 AND sp.collection_time <= t.at
        ORDER BY sp.collection_time DESC
        LIMIT 1) AS props ON true
    CROSS JOIN LATERAL (
        SELECT MAX(n.collection_time) AS taken FROM ag_replica_states AS n
        WHERE n.server_id = $1 AND n.collection_time <= t.at AND n.collection_time >= COALESCE(props.since, '-infinity')) AS r
    CROSS JOIN LATERAL (
        SELECT MAX(n.collection_time) AS taken FROM ag_database_replica_states AS n
        WHERE n.server_id = $1 AND n.collection_time <= t.at AND n.collection_time >= COALESCE(props.since, '-infinity')) AS m
    CROSS JOIN LATERAL (
        SELECT MAX(n.collection_time) AS taken FROM dag_link_states AS n
        WHERE n.server_id = $1 AND n.collection_time <= t.at AND n.collection_time >= COALESCE(props.since, '-infinity')) AS l),
role_facts AS (
    SELECT a.at_index, 'properties' AS kind, NULL::text AS group_name, a.role::text AS value FROM asof AS a
    UNION ALL
    SELECT a.at_index, 'replica', x.ag_name::text, x.role_desc::text
    FROM asof AS a
    CROSS JOIN LATERAL (
        SELECT n.ag_name, n.role_desc FROM ag_replica_states AS n
        WHERE n.server_id = $1 AND n.collection_time = a.replicas_at AND n.is_local
        OFFSET 0) AS x
    UNION ALL
    SELECT a.at_index, 'member', x.ag_name::text, x.database_name::text
    FROM asof AS a
    CROSS JOIN LATERAL (
        SELECT n.ag_name, n.database_name FROM ag_database_replica_states AS n
        WHERE n.server_id = $1 AND n.collection_time = a.members_at AND n.is_local
        OFFSET 0) AS x
    UNION ALL
    SELECT a.at_index, 'forwarder', x.member_ag_name::text, NULL
    FROM asof AS a
    CROSS JOIN LATERAL (
        SELECT n.member_ag_name FROM dag_link_states AS n
        WHERE n.server_id = $1 AND n.collection_time = a.links_at AND n.is_local AND upper(n.role_desc) = 'SECONDARY'
        OFFSET 0) AS x
    UNION ALL
    SELECT 0, 'standby', NULL, s.database_name::text
    FROM database_states AS s
    WHERE s.server_id = $1 AND s.is_in_standby
    AND   s.collection_time = (SELECT MAX(n.collection_time) FROM database_states AS n WHERE n.server_id = $1)),
secondary_groups AS (
    SELECT upper(r.ag_name) AS group_name, MAX(r.collection_time) AS at_time
    FROM ag_replica_states AS r
    WHERE r.server_id = $1 AND r.collection_time >= $3 - INTERVAL '15 days' AND r.is_local AND upper(r.role_desc) = 'SECONDARY'
    GROUP BY upper(r.ag_name), floor(EXTRACT(EPOCH FROM $3 - r.collection_time) / 86400)
    UNION ALL
    SELECT upper(l.member_ag_name), MAX(l.collection_time)
    FROM dag_link_states AS l
    WHERE l.server_id = $1 AND l.collection_time >= $3 - INTERVAL '15 days' AND l.is_local AND upper(l.role_desc) = 'SECONDARY'
    GROUP BY upper(l.member_ag_name), floor(EXTRACT(EPOCH FROM $3 - l.collection_time) / 86400)),
recent_facts AS (
    SELECT x.database_name::text AS value, MAX(g.at_time) AS last_at
    FROM secondary_groups AS g
    CROSS JOIN LATERAL (
        SELECT MAX(n.collection_time) AS taken FROM ag_database_replica_states AS n
        WHERE n.server_id = $1 AND n.collection_time <= g.at_time AND n.collection_time >= g.at_time - INTERVAL '1 hour') AS m
    CROSS JOIN LATERAL (
        SELECT n.database_name FROM ag_database_replica_states AS n
        WHERE n.server_id = $1 AND n.collection_time = m.taken AND n.is_local AND upper(n.ag_name) = g.group_name
        OFFSET 0) AS x
    GROUP BY x.database_name
    UNION ALL
    SELECT s.database_name::text, p.taken
    FROM generate_series(0, 14) AS d (days_back)
    CROSS JOIN LATERAL (
        SELECT n.collection_time AS taken FROM database_states AS n
        WHERE n.server_id = $1
        AND   n.collection_time <= $3 - d.days_back * INTERVAL '1 day'
        AND   n.collection_time > $3 - (d.days_back + 1) * INTERVAL '1 day'
        ORDER BY n.collection_time DESC
        LIMIT 1) AS p
    CROSS JOIN LATERAL (
        SELECT n.database_name FROM database_states AS n
        WHERE n.server_id = $1 AND n.collection_time = p.taken AND n.is_in_standby
        OFFSET 0) AS s
    UNION ALL
    SELECT NULL, MAX(sp.collection_time)
    FROM server_properties AS sp
    WHERE sp.server_id = $1 AND sp.collection_time >= $3 - INTERVAL '15 days' AND upper(sp.ag_replica_role) = 'SECONDARY'
    AND   NOT EXISTS (SELECT 1 FROM ag_replica_states AS n WHERE n.server_id = $1 AND n.collection_time >= $3 - INTERVAL '15 days')
    HAVING COUNT(*) > 0),
facts AS MATERIALIZED (
    SELECT f.*
    FROM (" + DarlingQueryStoreReadableSecondary.FactsSql + @"
    ) AS f (role, replica, health_databases, health_secondary_databases, fanout, run_exists, hints_rows, hints_age, hints_note)
    WHERE (SELECT COUNT(*) FROM role_facts AS m WHERE m.at_index = 0 AND m.kind = 'member') = 0)
SELECT
    facts.role,
    facts.fanout,
    facts.run_exists,
    facts.hints_rows,
    facts.hints_age,
    facts.hints_note,
    every_fact.at_index::integer,
    every_fact.kind,
    every_fact.group_name,
    every_fact.value,
    every_fact.last_at
FROM (
    SELECT rf.at_index, rf.kind, rf.group_name, rf.value, NULL::timestamp AS last_at FROM role_facts AS rf
    UNION ALL
    SELECT 0, 'recent', NULL, rc.value, rc.last_at FROM recent_facts AS rc) AS every_fact
LEFT JOIN facts ON true";

    /// <summary>
    /// The databases among <paramref name="snapshots"/> (a name and the naive UTC time of its index snapshot) whose index usage is a
    /// readable secondary's, and those that were one shortly before that time. One read, none without a name to ask about.
    /// </summary>
    public static async Task<SecondaryCopies> ReadAsync(
        NpgsqlDataSource dataSource, int serverId, IEnumerable<(string? Database, DateTime TakenUtc)> snapshots, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        var asked = snapshots.Where(s => s.Database is not null)
            .Select(s => (Database: s.Database!, TakenUtc: DateTime.SpecifyKind(s.TakenUtc, DateTimeKind.Unspecified))).Distinct().ToList();
        if (asked.Count == 0)
        {
            return SecondaryCopies.None;
        }

        var times = asked.Select(a => a.TakenUtc).Distinct().ToArray();
        await using var command = dataSource.CreateCommand(FactsSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime[]> { TypedValue = times });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified) });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return SecondaryCopies.None;
        }

        var role = reader.IsDBNull(0) ? null : reader.GetString(0);
        long? fanout = reader.IsDBNull(1) ? null : reader.GetInt64(1);
        var runExists = !reader.IsDBNull(2) && reader.GetBoolean(2);
        var hintsNote = reader.IsDBNull(5) ? null : reader.GetString(5);
        var ownRun = DarlingQueryStoreReadableSecondary.OwnRunCapturedNothing(
            reader.IsDBNull(3) ? null : reader.GetInt64(3), reader.IsDBNull(4) ? null : reader.GetDouble(4), maxAge: null, hintsNote);
        var ownRunSaysSecondary = ownRun && DarlingQueryStoreReadableSecondary.OwnRunSaysSecondary(hintsNote);
        /* The per-database Query Store rows are not asked: their collector stores none for a secondary, so an old row is from days as a
           primary. A configured query_store_replica changes what is collected, not what the server is. */
        var queryStoreSaysSecondary = DarlingQueryStoreReadableSecondary.Message(
            "", role, 0, 0, replicaConfigured: false, healthCaptureRefreshes: true, fanout, runExists, ownRun, ownRunSaysSecondary) is not null;

        var roles = Enumerable.Range(0, times.Length + 1).Select(_ => new LocalReplicaRoles()).ToArray();
        var lastSecondary = new List<(string? Database, DateTime LastUtc)>();
        do
        {
            if (reader.GetString(7) == LocalReplicaRoles.RecentKind)
            {
                lastSecondary.Add((reader.IsDBNull(9) ? null : reader.GetString(9), reader.GetDateTime(10)));
                continue;
            }

            roles[reader.GetInt32(6)].Add(
                reader.GetString(7), reader.IsDBNull(8) ? null : reader.GetString(8), reader.IsDBNull(9) ? null : reader.GetString(9));
        }
        while (await reader.ReadAsync(cancellationToken));

        return SecondaryCopies.Of(
            asked.Select(a => (a.Database, a.TakenUtc,
                ReadableSecondaryIndexUsage.IsSecondaryCopy(a.Database, roles[0], roles[Array.IndexOf(times, a.TakenUtc) + 1], queryStoreSaysSecondary))),
            lastSecondary);
    }
}
