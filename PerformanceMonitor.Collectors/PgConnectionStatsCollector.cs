/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Who holds the server's connections, from <c>pg_stat_activity</c> (#12769): one row per state, database, user, application and client
/// address, the largest <see cref="MaxGroups"/> of them, plus one "others" row per state for the rest.
/// <para>Every capture also has one totals row (<c>is_total</c>), so a server with no groups still has a capture. The totals row is told
/// apart by that column only, since a hidden login or a local socket also gives null keys.</para>
/// <para>Every client connection counts, this service's own and the collecting session included, because each uses a slot.</para>
/// <para>Without <c>pg_read_all_stats</c> another login's session reads state <c>(hidden)</c> and a null client.</para>
/// </summary>
public sealed class PgConnectionStatsCollector : PostgresCollectorDefinitionBase<PgConnectionStatsCollector.Row>
{
    /// <summary>The groups a capture keeps by name. The rest fold into one "others" row per state.</summary>
    public const int MaxGroups = 50;

    /// <summary>The state of a session this login may not see.</summary>
    public const string HiddenState = "(hidden)";

    public static PgConnectionStatsCollector Instance { get; } = new();

    private PgConnectionStatsCollector()
    {
    }

    public readonly record struct Row(
        bool IsTotal,
        bool IsOther,
        string? State,
        string? DatabaseName,
        string? Username,
        string? ApplicationName,
        string? ClientAddr,
        long? Connections,
        long? NewConnections,
        long? LongIdleConnections,
        long? MaxStateSeconds,
        long? TotalConnections,
        long? GroupsTotal,
        long? SessionsEstablished,
        bool? StateIsRedacted);

    internal static string BuildQueryText(int postgresMajorVersion, int maxGroups = MaxGroups)
    {
        /* pg_stat_database.sessions arrived in PostgreSQL 14. Major 0 (not probed) reads as the newest. */
        var sessions = postgresMajorVersion is 0 or >= 14
            ? "(SELECT sum(d.sessions)::bigint FROM pg_catalog.pg_stat_database AS d)"
            : "NULL::bigint";
        var cap = maxGroups.ToString(CultureInfo.InvariantCulture);

        /* A login without pg_read_all_stats sees '<insufficient privilege>' as the query text of another login's session, with its state,
           backend_type and client_addr null. That literal is the tell, since a null state alone can happen to a visible session.
           The second half of the WHERE keeps those hidden sessions. Most background processes have no database and user pair, but parallel
           workers and logical replication processes do, and with backend_type null nothing tells them from a client: they are counted too. */
        return @"
WITH activity AS
(
    SELECT
        CASE WHEN coalesce(a.query, '') = '<insufficient privilege>' THEN '" + HiddenState + @"'
             ELSE coalesce(a.state, 'unknown') END               AS state,
        a.datname::text                                          AS database_name,
        a.usename::text                                          AS username,
        a.application_name::text                                 AS application_name,
        host(a.client_addr)                                      AS client_addr,
        coalesce(a.query, '') = '<insufficient privilege>'       AS is_hidden,
        a.backend_start > clock_timestamp() - interval '60 seconds' AS is_new,
        coalesce(a.state, '') LIKE 'idle%'                       AS is_idle,
        EXTRACT(EPOCH FROM (clock_timestamp() - a.state_change)) AS state_seconds
    FROM pg_catalog.pg_stat_activity AS a
    WHERE a.backend_type = 'client backend'
    OR   (a.backend_type IS NULL AND a.datid IS NOT NULL AND a.usesysid IS NOT NULL)
),
grouped AS
(
    SELECT
        state, database_name, username, application_name, client_addr,
        count(*)::bigint                                                      AS connections,
        (count(*) FILTER (WHERE is_new))::bigint                              AS new_connections,
        (count(*) FILTER (WHERE is_idle AND state_seconds >= 600))::bigint    AS long_idle_connections,
        floor(max(state_seconds))::bigint                                     AS max_state_seconds
    FROM activity
    GROUP BY state, database_name, username, application_name, client_addr
),
ranked AS
(
    SELECT
        g.*,
        row_number() OVER (ORDER BY connections DESC, state, database_name, username, application_name, client_addr) AS position
    FROM grouped AS g
)
SELECT
    false AS is_total, false AS is_other, state, database_name, username, application_name, client_addr,
    connections, new_connections, long_idle_connections, max_state_seconds,
    NULL::bigint AS total_connections, NULL::bigint AS groups_total, NULL::bigint AS sessions_established,
    NULL::boolean AS state_is_redacted
FROM ranked
WHERE position <= " + cap + @"
UNION ALL
SELECT
    false, true, state, NULL::text, NULL::text, NULL::text, NULL::text,
    sum(connections)::bigint, sum(new_connections)::bigint, sum(long_idle_connections)::bigint, max(max_state_seconds),
    NULL::bigint, NULL::bigint, NULL::bigint, NULL::boolean
FROM ranked
WHERE position > " + cap + @"
GROUP BY state
UNION ALL
SELECT
    true, false, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text,
    NULL::bigint, NULL::bigint, NULL::bigint, NULL::bigint,
    (SELECT count(*) FROM activity)::bigint,
    (SELECT count(*) FROM grouped)::bigint,
    " + sessions + @",
    (SELECT coalesce(bool_or(is_hidden), false) FROM activity)";
    }

    public override string Name => "pg_connection_stats";

    public override string TargetTable => "pg_connection_stats";

    /// <summary>Every PostgreSQL target, a standby included: its sessions use its own slots.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) => true;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(BuildQueryText(context.Target.PostgresMajorVersion));

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("is_total", CollectorColumnType.Boolean),
        new CollectorColumn("is_other", CollectorColumnType.Boolean),
        new CollectorColumn("state", CollectorColumnType.Varchar),
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("username", CollectorColumnType.Varchar),
        new CollectorColumn("application_name", CollectorColumnType.Varchar),
        new CollectorColumn("client_addr", CollectorColumnType.Varchar),
        new CollectorColumn("connections", CollectorColumnType.BigInt),
        new CollectorColumn("new_connections", CollectorColumnType.BigInt),
        new CollectorColumn("long_idle_connections", CollectorColumnType.BigInt),
        new CollectorColumn("max_state_seconds", CollectorColumnType.BigInt),
        new CollectorColumn("total_connections", CollectorColumnType.BigInt),
        new CollectorColumn("groups_total", CollectorColumnType.BigInt),
        new CollectorColumn("sessions_established", CollectorColumnType.BigInt),
        new CollectorColumn("state_is_redacted", CollectorColumnType.Boolean),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        string? Text(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
        long? Number(int i) => reader.IsDBNull(i) ? null : reader.GetInt64(i);

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                IsTotal: reader.GetBoolean(0),
                IsOther: reader.GetBoolean(1),
                State: Text(2),
                DatabaseName: Text(3),
                Username: Text(4),
                ApplicationName: Text(5),
                ClientAddr: Text(6),
                Connections: Number(7),
                NewConnections: Number(8),
                LongIdleConnections: Number(9),
                MaxStateSeconds: Number(10),
                TotalConnections: Number(11),
                GroupsTotal: Number(12),
                SessionsEstablished: Number(13),
                StateIsRedacted: reader.IsDBNull(14) ? null : reader.GetBoolean(14)));
        }

        return rows;
    }

    /* No deltas: sessions_established is stored as the raw counter and rated in the reader. */
    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.IsTotal)
            .Value(row.IsOther)
            .Value(row.State)
            .Value(row.DatabaseName)
            .Value(row.Username)
            .Value(row.ApplicationName)
            .Value(row.ClientAddr)
            .Value(row.Connections)
            .Value(row.NewConnections)
            .Value(row.LongIdleConnections)
            .Value(row.MaxStateSeconds)
            .Value(row.TotalConnections)
            .Value(row.GroupsTotal)
            .Value(row.SessionsEstablished)
            .Value(row.StateIsRedacted);
    }
}
