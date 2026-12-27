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
/// <see cref="DarlingQueryStoreReadableSecondary"/> does.
/// </summary>
public static class DarlingReadableSecondaryDatabases
{
    /// <summary>
    /// One row per role fact. $1 server_id, $2 the index snapshot times. <c>at_index</c> 0 is now, 1 the first of $2. A server without group
    /// members also gets <see cref="DarlingQueryStoreReadableSecondary.FactsSql"/>, repeated on each row. With members that part does not run.
    /// The newest group snapshot at or before each time counts, from one hour before the properties row of that time on.
    /// </summary>
    public const string FactsSql = @"
WITH asof AS (
    SELECT t.at_index, props.role, r.taken AS replicas_at, m.taken AS members_at, l.taken AS links_at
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
    FROM asof AS a JOIN ag_replica_states AS x ON x.server_id = $1 AND x.collection_time = a.replicas_at AND x.is_local
    UNION ALL
    SELECT a.at_index, 'member', x.ag_name::text, x.database_name::text
    FROM asof AS a JOIN ag_database_replica_states AS x ON x.server_id = $1 AND x.collection_time = a.members_at AND x.is_local
    UNION ALL
    SELECT a.at_index, 'forwarder', x.member_ag_name::text, NULL
    FROM asof AS a JOIN dag_link_states AS x ON x.server_id = $1 AND x.collection_time = a.links_at AND x.is_local AND upper(x.role_desc) = 'SECONDARY'
    UNION ALL
    SELECT 0, 'standby', NULL, s.database_name::text
    FROM database_states AS s
    WHERE s.server_id = $1 AND s.is_in_standby
    AND   s.collection_time = (SELECT MAX(n.collection_time) FROM database_states AS n WHERE n.server_id = $1)),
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
    role_facts.at_index::integer,
    role_facts.kind,
    role_facts.group_name,
    role_facts.value
FROM role_facts
LEFT JOIN facts ON true";

    /// <summary>
    /// The databases among <paramref name="snapshots"/> (a name and the naive UTC time of its index snapshot) whose index usage is a
    /// readable secondary's. One read, none without a name to ask about.
    /// </summary>
    public static async Task<IReadOnlySet<string>> ReadAsync(
        NpgsqlDataSource dataSource, int serverId, IEnumerable<(string? Database, DateTime TakenUtc)> snapshots, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        var secondary = new HashSet<string>(StringComparer.Ordinal);
        var asked = snapshots.Where(s => s.Database is not null)
            .Select(s => (Database: s.Database!, TakenUtc: DateTime.SpecifyKind(s.TakenUtc, DateTimeKind.Unspecified))).Distinct().ToList();
        if (asked.Count == 0)
        {
            return secondary;
        }

        var times = asked.Select(a => a.TakenUtc).Distinct().ToArray();
        await using var command = dataSource.CreateCommand(FactsSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime[]> { TypedValue = times });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return secondary;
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
        do
        {
            roles[reader.GetInt32(6)].Add(
                reader.GetString(7), reader.IsDBNull(8) ? null : reader.GetString(8), reader.IsDBNull(9) ? null : reader.GetString(9));
        }
        while (await reader.ReadAsync(cancellationToken));

        foreach (var (name, takenUtc) in asked)
        {
            if (ReadableSecondaryIndexUsage.IsSecondaryCopy(name, roles[0], roles[Array.IndexOf(times, takenUtc) + 1], queryStoreSaysSecondary))
            {
                secondary.Add(name);
            }
        }

        return secondary;
    }
}
