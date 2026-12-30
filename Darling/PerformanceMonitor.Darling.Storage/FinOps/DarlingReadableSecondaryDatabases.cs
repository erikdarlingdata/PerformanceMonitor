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
using NpgsqlTypes;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>
/// #13735: which databases are a readable secondary on a server, for the reads that judge an index by its usage counters. Each database's
/// own group decides, now and at the time of the index snapshot. Where no group row answers, the test of
/// <see cref="DarlingQueryStoreReadableSecondary"/> does. #13760: a database that is none now but was one shortly before is reported apart.
/// </summary>
public static class DarlingReadableSecondaryDatabases
{
    /// <summary>How far back the first look for a newest row goes. Only a look that finds none runs without that bound.</summary>
    private static readonly TimeSpan NewestSpan = TimeSpan.FromDays(2);

    /// <summary>How far back a database's last secondary moment is looked for.</summary>
    private static readonly TimeSpan RecentSpan = TimeSpan.FromDays(15);

    /// <summary>
    /// The rows the other reads start from: for each time of $2 the newest properties row at or before it, and the server's newest database
    /// state time. $1 server_id. $3 and $4 are the oldest properties and state time looked at.
    /// </summary>
    internal const string StartSql = @"
SELECT t.at_index::integer - 1, props.collection_time, props.ag_replica_role::text,
    (SELECT MAX(n.collection_time) FROM database_states AS n WHERE n.server_id = $1 AND n.collection_time >= $4)
FROM unnest($2::timestamp[]) WITH ORDINALITY AS t (at, at_index)
LEFT JOIN LATERAL (
    SELECT sp.collection_time, sp.ag_replica_role
    FROM server_properties AS sp
    WHERE sp.server_id = $1 AND sp.collection_time <= t.at AND sp.collection_time >= $3
    ORDER BY sp.collection_time DESC
    LIMIT 1) AS props ON true";

    /// <summary>
    /// One row per role fact. $1 server_id, $2 the times asked for, $3 for each the oldest group snapshot that counts, one hour before its
    /// properties row. <c>at_index</c> is the place in $2. The newest group snapshot at or before each time counts. A link snapshot counts only
    /// until a later link run finds no distributed group. $4 is the smallest of $3, $5 the newest database state time.
    /// $6 is 15 days before $7, the current time. Kind <c>group</c> is a group's last secondary moment of each day between them. Kind
    /// <c>recent</c> is a database in standby at one snapshot a day, or the server by its properties row where no group row answers.
    /// #14004: a table is read at a snapshot's time in a lateral subquery, where OFFSET 0 keeps the planner from making it a join. A join on that
    /// time reads the whole kept history of the server.
    /// #14044: each table also has a plain bound ($4 to $7), because the planner takes every chunk for a bound that comes from another row.
    /// </summary>
    internal const string RolesSql = @"
WITH asof AS (
    SELECT t.at_index::integer - 1 AS at_index, r.taken AS replicas_at, m.taken AS members_at,
        CASE WHEN NOT EXISTS (
            SELECT 1 FROM collection_log AS g
            WHERE g.server_id = $1 AND g.collection_time > l.taken AND g.collection_time <= t.at AND g.collection_time >= $4
            AND   g.collector_name = 'dag_link_states' AND " + DistributedGroupRole.EmptyRunSql + @") THEN l.taken END AS links_at
    FROM unnest($2::timestamp[], $3::timestamp[]) WITH ORDINALITY AS t (at, since, at_index)
    CROSS JOIN LATERAL (
        SELECT MAX(n.collection_time) AS taken FROM ag_replica_states AS n
        WHERE n.server_id = $1 AND n.collection_time <= t.at AND n.collection_time >= t.since AND n.collection_time >= $4) AS r
    CROSS JOIN LATERAL (
        SELECT MAX(n.collection_time) AS taken FROM ag_database_replica_states AS n
        WHERE n.server_id = $1 AND n.collection_time <= t.at AND n.collection_time >= t.since AND n.collection_time >= $4) AS m
    CROSS JOIN LATERAL (
        SELECT MAX(n.collection_time) AS taken FROM dag_link_states AS n
        WHERE n.server_id = $1 AND n.collection_time <= t.at AND n.collection_time >= t.since AND n.collection_time >= $4) AS l)
SELECT a.at_index, 'replica' AS kind, x.ag_name::text AS group_name, x.role_desc::text AS value, NULL::timestamp AS last_at
FROM asof AS a
CROSS JOIN LATERAL (
    SELECT n.ag_name, n.role_desc FROM ag_replica_states AS n
    WHERE n.server_id = $1 AND n.collection_time = a.replicas_at AND n.collection_time >= $4 AND n.is_local
    OFFSET 0) AS x
UNION ALL
SELECT a.at_index, 'member', x.ag_name::text, x.database_name::text, NULL
FROM asof AS a
CROSS JOIN LATERAL (
    SELECT n.ag_name, n.database_name FROM ag_database_replica_states AS n
    WHERE n.server_id = $1 AND n.collection_time = a.members_at AND n.collection_time >= $4 AND n.is_local
    OFFSET 0) AS x
UNION ALL
SELECT a.at_index, 'forwarder', x.member_ag_name::text, NULL, NULL
FROM asof AS a
CROSS JOIN LATERAL (
    SELECT n.member_ag_name FROM dag_link_states AS n
    WHERE n.server_id = $1 AND n.collection_time = a.links_at AND n.collection_time >= $4 AND n.is_local AND upper(n.role_desc) = 'SECONDARY'
    OFFSET 0) AS x
UNION ALL
SELECT 0, 'standby', NULL, s.database_name::text, NULL
FROM database_states AS s
WHERE s.server_id = $1 AND s.is_in_standby AND s.collection_time = $5
UNION ALL
SELECT 0, 'group', upper(r.ag_name), NULL, MAX(r.collection_time)
FROM ag_replica_states AS r
WHERE r.server_id = $1 AND r.collection_time >= $6 AND r.is_local AND upper(r.role_desc) = 'SECONDARY'
GROUP BY upper(r.ag_name), floor(EXTRACT(EPOCH FROM $7 - r.collection_time) / 86400)
UNION ALL
SELECT 0, 'group', upper(l.member_ag_name), NULL, MAX(l.collection_time)
FROM dag_link_states AS l
WHERE l.server_id = $1 AND l.collection_time >= $6 AND l.is_local AND upper(l.role_desc) = 'SECONDARY'
GROUP BY upper(l.member_ag_name), floor(EXTRACT(EPOCH FROM $7 - l.collection_time) / 86400)
UNION ALL
SELECT 0, 'recent', NULL, s.database_name::text, p.taken
FROM generate_series(0, 14) AS d (days_back)
CROSS JOIN LATERAL (
    SELECT n.collection_time AS taken FROM database_states AS n
    WHERE n.server_id = $1 AND n.collection_time >= $6
    AND   n.collection_time <= $7 - d.days_back * INTERVAL '1 day'
    AND   n.collection_time > $7 - (d.days_back + 1) * INTERVAL '1 day'
    ORDER BY n.collection_time DESC
    LIMIT 1) AS p
CROSS JOIN LATERAL (
    SELECT n.database_name FROM database_states AS n
    WHERE n.server_id = $1 AND n.collection_time = p.taken AND n.collection_time >= $6 AND n.is_in_standby
    OFFSET 0) AS s
UNION ALL
SELECT 0, 'recent', NULL, NULL, MAX(sp.collection_time)
FROM server_properties AS sp
WHERE sp.server_id = $1 AND sp.collection_time >= $6 AND upper(sp.ag_replica_role) = 'SECONDARY'
AND   NOT EXISTS (SELECT 1 FROM ag_replica_states AS n WHERE n.server_id = $1 AND n.collection_time >= $6)
HAVING COUNT(*) > 0";

    /// <summary>
    /// The last secondary moment of each database, by the databases its group held then: a database can leave a group that stays secondary.
    /// $1 server_id, $2 and $3 the names and times of the <c>group</c> rows of <see cref="RolesSql"/>, $4 one hour before the first of $3.
    /// Members are read at one snapshot a day, because the table holds a row per database and minute.
    /// </summary>
    internal const string RecentMembersSql = @"
SELECT x.database_name::text, MAX(g.at_time)
FROM unnest($2::text[], $3::timestamp[]) AS g (group_name, at_time)
CROSS JOIN LATERAL (
    SELECT MAX(n.collection_time) AS taken FROM ag_database_replica_states AS n
    WHERE n.server_id = $1 AND n.collection_time <= g.at_time AND n.collection_time >= g.at_time - INTERVAL '1 hour' AND n.collection_time >= $4) AS m
CROSS JOIN LATERAL (
    SELECT n.database_name FROM ag_database_replica_states AS n
    WHERE n.server_id = $1 AND n.collection_time = m.taken AND n.collection_time >= $4 AND n.is_local AND upper(n.ag_name) = g.group_name
    OFFSET 0) AS x
GROUP BY x.database_name";

    /// <summary>The server's newest Query Store health capture from $2 on. $1 server_id.</summary>
    internal const string NewestCaptureSql =
        "SELECT MAX(h.capture_time) FROM v_query_store_health AS h WHERE h.server_id = $1 AND h.capture_time >= $2";

    /// <summary>
    /// The role and the newest runs of <see cref="DarlingQueryStoreReadableSecondary.FactsSql"/>, without the counts of the capture. $1 server_id,
    /// $2 and $3 the time and role of the newest properties row, $4 the newest capture, $5 the oldest run looked at.
    /// </summary>
    internal const string QueryStoreRunsSql = @"
SELECT COALESCE(ag_role.ag_replica_role, props.ag_replica_role), run.fanout_item_count::bigint, run.log_id IS NOT NULL,
    hints.log_id IS NOT NULL, hints.rows_collected::bigint, hints.error_message
FROM (SELECT $1::integer AS server_id, $2::timestamp AS collection_time, $3::text AS ag_replica_role) AS props
" + DarlingFinOpsInventoryReader.NewestAgRoleJoin + @"
LEFT JOIN LATERAL (
    SELECT cl.log_id, cl.fanout_item_count
    FROM collection_log AS cl
    WHERE cl.server_id = $1 AND cl.collector_name = 'query_store' AND cl.status = 'SUCCESS'
    AND   cl.collection_time > $4 AND cl.collection_time >= $5
    ORDER BY cl.collection_time DESC
    LIMIT 1) AS run ON true
LEFT JOIN LATERAL (
    SELECT cl.log_id, cl.rows_collected, cl.error_message
    FROM collection_log AS cl
    WHERE cl.server_id = $1 AND cl.collector_name = 'query_store_hints' AND cl.status = 'SUCCESS'
    AND   cl.collection_time > $4 AND cl.collection_time >= $5
    ORDER BY cl.collection_time DESC
    LIMIT 1) AS hints ON true";

    /// <summary>
    /// The databases among <paramref name="snapshots"/> (a name and the naive UTC time of its index snapshot) whose index usage is a
    /// readable secondary's, and those that were one shortly before that time. No read without a name to ask about.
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

        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        /* The statements judge one moment only when all see the same rows: a state row that lands between two of them is in one and not in the other. */
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);
        return await ReadAsync(connection, serverId, asked, DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified), commandTimeoutSeconds, cancellationToken);
    }

    /// <summary>The read on an open connection, at <paramref name="now"/> (naive UTC).</summary>
    internal static async Task<SecondaryCopies> ReadAsync(
        NpgsqlConnection connection, int serverId, IReadOnlyList<(string Database, DateTime TakenUtc)> asked, DateTime now, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        /* All statements share the one time limit, so the caller waits no longer than it asked for. */
        var clock = Stopwatch.StartNew();
        int SecondsLeft() => commandTimeoutSeconds <= 0 ? 0 : Math.Max(1, commandTimeoutSeconds - (int)clock.Elapsed.TotalSeconds);

        /* Place 0 is now, and has no upper end. */
        DateTime[] times = [DateTime.MaxValue, .. asked.Select(a => a.TakenUtc).Distinct()];
        var newest = now - NewestSpan;
        var firstAsked = times.Min();
        var (properties, statesAt) = await ReadStartAsync(connection, serverId, times, (firstAsked < now ? firstAsked : now) - NewestSpan, newest, SecondsLeft, cancellationToken);

        var roles = properties.Select(_ => new LocalReplicaRoles()).ToArray();
        for (var i = 0; i < roles.Length; i++)
        {
            roles[i].Add(LocalReplicaRoles.PropertiesKind, null, properties[i].Role);
        }

        var since = properties.Select(p => p.Taken is { } taken ? taken.AddHours(-1) : DateTime.MinValue).ToArray();
        var groups = new List<(string? Name, DateTime LastUtc)>();
        var lastSecondary = new List<(string? Database, DateTime LastUtc)>();
        var hasMembers = false;
        await using (var command = Command(connection, RolesSql, serverId, SecondsLeft()))
        {
            command.Parameters.Add(new NpgsqlParameter<DateTime[]> { TypedValue = times });
            command.Parameters.Add(new NpgsqlParameter<DateTime[]> { TypedValue = since });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = since.Min() });
            command.Parameters.Add(new NpgsqlParameter { Value = (object?)statesAt ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.Timestamp });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = now - RecentSpan });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = now });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var (at, kind, group, value) = (reader.GetInt32(0), reader.GetString(1), Text(reader, 2), Text(reader, 3));
                switch (kind)
                {
                    case "group":
                        groups.Add((group, reader.GetDateTime(4)));
                        break;
                    case LocalReplicaRoles.RecentKind:
                        lastSecondary.Add((value, reader.GetDateTime(4)));
                        break;
                    default:
                        roles[at].Add(kind, group, value);
                        hasMembers |= at == 0 && kind == LocalReplicaRoles.MemberKind;
                        break;
                }
            }
        }

        if (groups.Count > 0)
        {
            await using var command = Command(connection, RecentMembersSql, serverId, SecondsLeft());
            command.Parameters.Add(new NpgsqlParameter<string?[]> { TypedValue = groups.Select(g => g.Name).ToArray() });
            command.Parameters.Add(new NpgsqlParameter<DateTime[]> { TypedValue = groups.Select(g => g.LastUtc).ToArray() });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = groups.Min(g => g.LastUtc).AddHours(-1) });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                lastSecondary.Add((Text(reader, 0), reader.GetDateTime(1)));
            }
        }

        /* A server with group members is judged by them alone. */
        var queryStoreSaysSecondary = !hasMembers
            && await QueryStoreSaysSecondaryAsync(connection, serverId, properties[0], newest, SecondsLeft, cancellationToken);

        return SecondaryCopies.Of(
            asked.Select(a => (a.Database, a.TakenUtc,
                ReadableSecondaryIndexUsage.IsSecondaryCopy(a.Database, roles[0], roles[Array.IndexOf(times, a.TakenUtc)], queryStoreSaysSecondary))),
            lastSecondary);
    }

    /// <summary><see cref="StartSql"/> from the two bounds on. A row it does not find is looked for once more without its bound.</summary>
    private static async Task<((DateTime? Taken, string? Role)[] Properties, DateTime? StatesAt)> ReadStartAsync(
        NpgsqlConnection connection, int serverId, DateTime[] times, DateTime propertiesFrom, DateTime statesFrom, Func<int> secondsLeft, CancellationToken cancellationToken)
    {
        while (true)
        {
            var properties = new (DateTime? Taken, string? Role)[times.Length];
            DateTime? statesAt = null;
            await using (var command = Command(connection, StartSql, serverId, secondsLeft()))
            {
                command.Parameters.Add(new NpgsqlParameter<DateTime[]> { TypedValue = times });
                command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = propertiesFrom });
                command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = statesFrom });
                await using var reader = await command.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    properties[reader.GetInt32(0)] = (Time(reader, 1), Text(reader, 2));
                    statesAt = Time(reader, 3);
                }
            }

            var openProperties = propertiesFrom > DateTime.MinValue && properties.Any(p => p.Taken is null);
            var openStates = statesFrom > DateTime.MinValue && statesAt is null;
            if (!openProperties && !openStates)
            {
                return (properties, statesAt);
            }

            propertiesFrom = openProperties ? DateTime.MinValue : propertiesFrom;
            statesFrom = openStates ? DateTime.MinValue : statesFrom;
        }
    }

    /// <summary>
    /// Whether the Query Store tools' test calls the server a readable secondary. The per-database Query Store rows are not asked: their
    /// collector stores none for a secondary, so an old row is from days as a primary. A configured query_store_replica changes what is
    /// collected, not what the server is.
    /// </summary>
    private static async Task<bool> QueryStoreSaysSecondaryAsync(
        NpgsqlConnection connection, int serverId, (DateTime? Taken, string? Role) properties, DateTime newest, Func<int> secondsLeft, CancellationToken cancellationToken)
    {
        var capture = await NewestCaptureAsync(newest) ?? await NewestCaptureAsync(DateTime.MinValue) ?? DateTime.MinValue;
        var from = capture > newest ? capture : newest;
        while (true)
        {
            await using var command = Command(connection, QueryStoreRunsSql, serverId, secondsLeft());
            command.Parameters.Add(new NpgsqlParameter { Value = (object?)properties.Taken ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.Timestamp });
            command.Parameters.Add(new NpgsqlParameter { Value = (object?)properties.Role ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.Text });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = capture });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = from });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            await reader.ReadAsync(cancellationToken);
            var (runExists, hintsExist) = (reader.GetBoolean(2), reader.GetBoolean(3));
            if (from > capture && !(runExists && hintsExist))
            {
                from = capture;
                continue;
            }

            var hintsNote = Text(reader, 5);
            var ownRun = DarlingQueryStoreReadableSecondary.OwnRunCapturedNothing(reader.IsDBNull(4) ? null : reader.GetInt64(4), ageSeconds: null, maxAge: null, hintsNote);
            return DarlingQueryStoreReadableSecondary.Message(
                "", Text(reader, 0), 0, 0, replicaConfigured: false, healthCaptureRefreshes: true, reader.IsDBNull(1) ? null : reader.GetInt64(1), runExists,
                ownRun, ownRun && DarlingQueryStoreReadableSecondary.OwnRunSaysSecondary(hintsNote)) is not null;
        }

        async Task<DateTime?> NewestCaptureAsync(DateTime since)
        {
            await using var command = Command(connection, NewestCaptureSql, serverId, secondsLeft());
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = since });
            return await command.ExecuteScalarAsync(cancellationToken) as DateTime?;
        }
    }

    private static NpgsqlCommand Command(NpgsqlConnection connection, string sql, int serverId, int commandTimeoutSeconds)
    {
        var command = new NpgsqlCommand(sql, connection) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        return command;
    }

    private static string? Text(NpgsqlDataReader reader, int column) => reader.IsDBNull(column) ? null : reader.GetString(column);

    private static DateTime? Time(NpgsqlDataReader reader, int column) => reader.IsDBNull(column) ? null : reader.GetDateTime(column);
}
