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
using NpgsqlTypes;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>A scope of the newest capture that could not be read. An empty <see cref="DatabaseName"/> is the server's own permissions.</summary>
public sealed record AgentUnreadScope(string DatabaseName, bool Carried);

/// <summary>One marked identity on one server with its newest capture there. A null <see cref="CaptureTimeUtc"/> is no capture yet.</summary>
public sealed record AgentIdentityPermissions(
    AgentIdentity Identity, bool EveryServer, string MarkedBy, DateTime MarkedAtUtc, string? Note,
    int ServerId, string ServerName, DateTime? CaptureTimeUtc, string? GrantSetHash, bool Absent, long GrantCount, long RowCount,
    IReadOnlyList<AgentUnreadScope> Unread, IReadOnlyList<AgentGrant> Grants)
{
    /// <summary>True when the limit left out a grant. <see cref="Grants"/> also lists rows that <see cref="GrantCount"/> does not count.</summary>
    public bool GrantsTruncated => GrantCount > Grants.Count(static g => g.IsRoleOrPermission);

    /// <summary>True when the limit left out any row of <see cref="Grants"/>, a login or database user row included (#14135).</summary>
    public bool RowsTruncated => RowCount > Grants.Count;
}

/// <summary>The marks and captures of one server or the fleet. The totals, and <see cref="Captured"/>, also cover what the limits left out.</summary>
public sealed record AgentPermissionsRead(long MarkCount, long IdentityCount, bool Captured, IReadOnlyList<AgentIdentityPermissions> Identities);

/// <summary>The marks of a scope, its first known capture (null when no capture is stored), and since when it is watched, which also counts
/// the mark time of an identity that has a capture.</summary>
public sealed record AgentCaptureCoverage(long MarkCount, DateTime? FirstCaptureUtc, DateTime? WatchedFromUtc);

/// <summary>The last change of a page. The next page starts after it: many changes share one capture time, so the time alone cannot say where.</summary>
public sealed record AgentChangeCursor(DateTime CaptureTimeUtc, long ChangeId);

/// <summary>
/// One stored grant change. The change happened after <see cref="PreviousCaptureTimeUtc"/> and at or before <see cref="CaptureTimeUtc"/>.
/// <see cref="WidensAccess"/> is false when the same capture shows the grant only lost its grant option.
/// </summary>
public sealed record AgentPermissionChangeRow(
    long ChangeId, int ServerId, string ServerName, long IdentityId, string PrincipalName, string IdentityKind,
    AgentGrantChange Change, bool WidensAccess, DateTime? PreviousCaptureTimeUtc, DateTime CaptureTimeUtc);

/// <summary>One firing of an agent identity alert.</summary>
public sealed record AgentAlertRow(DateTime AlertTimeUtc, int ServerId, string ServerName, string MetricName, string? DetailText, bool Sent, bool Muted);

/// <summary>A server that agent identities can cover.</summary>
public sealed record AgentIdentityServer(int ServerId, string ServerName, string Address = "")
{
    /// <summary>A screen reader announces a picker item by this text (#14135).</summary>
    public override string ToString() => ServerName;
}

/// <summary>Reads what the marked agent identities hold and how it changed (#14040), for the MCP tools, the web page and the Viewer.</summary>
public static class DarlingAgentPermissionReader
{
    public const string EscalationMetric = "Agent Permission Escalation";
    public const string AdministrativeGrantMetric = "Agent Administrative Grant";
    public const string IdentityChangedMetric = "Agent Identity Changed";

    /// <summary>The change rows' own retention, so the longest window.</summary>
    public const int MaxHoursBack = 365 * 24;

    /// <summary>Change rows captured before this instant may be deleted, whatever window a read asks for.</summary>
    public static DateTime ChangesRetainedFromUtc() => DateTime.UtcNow.AddHours(-MaxHoursBack);

    private static readonly string[] s_metrics = [EscalationMetric, AdministrativeGrantMetric, IdentityChangedMetric];

    /* The collector does not run on PostgreSQL or Azure SQL Database, so a mark for every server does not cover them. */
    private const string CoveredServers =
        "sv.is_enabled AND (sv.engine_kind IS NULL OR sv.engine_kind = 'sqlserver') AND sv.sql_engine_edition IS DISTINCT FROM 5";

    /* The rows that say how a scope was read, or that the catalog does not have the identity. The grant list leaves them out. */
    private const string NotListed = "'" + AgentGrant.Absent + "', '" + AgentGrant.Unread + "', '" + AgentGrant.NoDatabaseUser + "'";

    /* The rows AgentGrant.IsRoleOrPermission is true for (#14135). */
    private const string RolesAndPermissions =
        "'" + AgentGrant.ServerRole + "', '" + AgentGrant.ServerPermission + "', '" + AgentGrant.DatabaseRole + "', '" + AgentGrant.DatabasePermission + "'";

    /* A mark for the server wins over a mark for every server of the same principal, as AgentIdentityStore.ReadForServerAsync picks. */
    private const string PairsCte = @"
WITH pairs AS
(
    SELECT ai.identity_id, ai.principal_name, ai.kind, ai.sid, ai.server_id IS NULL AS every_server, ai.marked_by, ai.marked_at, ai.note,
           sv.server_id, COALESCE(sv.display_name, sv.server_name) AS server_name
    FROM config.agent_identities AS ai
    JOIN collect.servers AS sv
      ON  (ai.server_id = sv.server_id OR ai.server_id IS NULL)
    WHERE " + CoveredServers + @"
    AND   ($1::integer IS NULL OR sv.server_id = $1)
    AND   NOT EXISTS
          (
              SELECT 1
              FROM config.agent_identities AS own
              WHERE ai.server_id IS NULL
              AND   own.server_id = sv.server_id
              AND   own.kind = ai.kind
              AND   own.principal_name = ai.principal_name
              AND   (own.kind = 'login' OR own.sid = ai.sid)
          )
)";

    /* The page is cut before the capture lookups, so an identity outside it costs none. */
    private const string IdentitiesSql = PairsCte + @",
page AS
(
    SELECT pairs.*, count(*) OVER () AS total
    FROM pairs
    ORDER BY server_name, server_id, principal_name, identity_id
    LIMIT $2
)
SELECT p.identity_id, p.principal_name, p.kind, p.sid, p.every_server, p.marked_by, p.marked_at, p.note, p.server_id, p.server_name,
       newest.collection_time, held.grant_set_hash, COALESCE(held.absent, false), COALESCE(held.grant_count, 0), held.unread_names, held.unread_states,
       p.total, COALESCE(held.row_count, 0)
FROM page AS p
LEFT JOIN LATERAL
(
    SELECT s.collection_time
    FROM collect.agent_permission_snapshots AS s
    WHERE s.server_id = p.server_id
    AND   s.identity_id = p.identity_id
    ORDER BY s.collection_time DESC
    LIMIT 1
) AS newest ON true
LEFT JOIN LATERAL
(
    SELECT max(s.grant_set_hash) AS grant_set_hash,
           bool_or(s.row_type = 'absent') AS absent,
           count(*) FILTER (WHERE s.row_type IN (" + RolesAndPermissions + @")) AS grant_count,
           count(*) FILTER (WHERE s.row_type NOT IN (" + NotListed + @")) AS row_count,
           array_agg(s.database_name ORDER BY s.database_name) FILTER (WHERE s.row_type = 'unread') AS unread_names,
           array_agg(s.permission_state ORDER BY s.database_name) FILTER (WHERE s.row_type = 'unread') AS unread_states
    FROM collect.agent_permission_snapshots AS s
    WHERE s.server_id = p.server_id
    AND   s.identity_id = p.identity_id
    AND   s.collection_time = newest.collection_time
) AS held ON true
ORDER BY p.server_name, p.server_id, p.principal_name, p.identity_id";

    private const string AnyCaptureSql = PairsCte + @"
SELECT EXISTS
(
    SELECT 1
    FROM pairs AS p
    JOIN collect.agent_permission_snapshots AS s
      ON  s.server_id = p.server_id
      AND s.identity_id = p.identity_id
)";

    /* #14112: a scope is watched from the earliest of its first stored capture, its first change row and its mark time. The captures have
       the shortest retention, so the first one stored alone would call an old window unwatched after a purge. */
    private const string WatchedSql = @"
SELECT min(LEAST(captured.seen_at, changed.seen_at)), min(LEAST(captured.seen_at, changed.seen_at, p.marked_at AT TIME ZONE 'UTC'))
FROM pairs AS p
CROSS JOIN LATERAL
(
    SELECT min(s.collection_time) AS seen_at
    FROM collect.agent_permission_snapshots AS s
    WHERE s.server_id = p.server_id
    AND   s.identity_id = p.identity_id
) AS captured
LEFT JOIN
(
    SELECT c.server_id, c.identity_id, min(COALESCE(c.previous_capture_time, c.capture_time)) AS seen_at
    FROM collect.agent_permission_changes AS c
    WHERE (c.server_id, c.identity_id) IN (SELECT pair.server_id, pair.identity_id FROM pairs AS pair)
    GROUP BY c.server_id, c.identity_id
) AS changed
  ON  changed.server_id = p.server_id
  AND changed.identity_id = p.identity_id
WHERE captured.seen_at IS NOT NULL";

    private const string ScopeWatchedSql = PairsCte + WatchedSql;

    /* The servers come from the captures, because they outlive the mark. */
    private const string IdentityWatchedSql = @"
WITH pairs AS
(
    SELECT DISTINCT s.server_id, s.identity_id, ai.marked_at
    FROM collect.agent_permission_snapshots AS s
    LEFT JOIN config.agent_identities AS ai
      ON ai.identity_id = s.identity_id
    WHERE ($1::integer IS NULL OR s.server_id = $1)
    AND   s.identity_id = $2
)" + WatchedSql;

    /* The grants that matter most come first, so the limit cuts single object grants before roles. */
    private const string GrantsSql = @"
SELECT s.server_id, s.identity_id, s.row_type, s.database_name, s.permission_name, s.permission_state, s.class_desc, s.schema_name, s.object_name,
       s.column_name, s.major_id, s.minor_id
FROM unnest($1::integer[], $2::bigint[], $3::timestamp[]) AS n(server_id, identity_id, collection_time)
JOIN collect.agent_permission_snapshots AS s
  ON  s.server_id = n.server_id
  AND s.identity_id = n.identity_id
  AND s.collection_time = n.collection_time
WHERE s.row_type NOT IN (" + NotListed + @")
ORDER BY (s.object_name IN ('sysadmin', 'db_owner') OR s.permission_name = 'CONTROL SERVER') DESC,
         CASE s.row_type
             WHEN 'principal' THEN 0 WHEN 'login_name' THEN 0 WHEN 'login_enabled' THEN 0 WHEN 'server_role' THEN 1 WHEN 'server_permission' THEN 2
             WHEN 'database_role' THEN 3 WHEN 'database_user' THEN 4 ELSE 5
         END,
         s.server_id, s.identity_id, s.database_name, s.schema_name, s.object_name, s.column_name, s.permission_name, s.permission_state
LIMIT $4";

    private const string ChangesSql = @"
SELECT c.change_id, c.server_id, COALESCE(sv.display_name, c.server_name), c.identity_id, c.principal_name, c.identity_kind,
       c.change_kind = 'appeared', c.previous_capture_time, c.capture_time,
       c.row_type, c.database_name, c.permission_name, c.permission_state, c.class_desc, c.schema_name, c.object_name, c.column_name, 0, 0,
       c.permission_state = 'GRANT' AND EXISTS
       (
           SELECT 1
           FROM collect.agent_permission_changes AS lost
           WHERE lost.server_id = c.server_id
           AND   lost.capture_time = c.capture_time
           AND   lost.identity_id = c.identity_id
           AND   lost.change_kind = 'vanished'
           AND   lost.permission_state = 'GRANT_WITH_GRANT_OPTION'
           AND   (lost.row_type, lost.database_name, lost.permission_name, lost.class_desc, lost.schema_name, lost.object_name, lost.column_name)
               = (c.row_type, c.database_name, c.permission_name, c.class_desc, c.schema_name, c.object_name, c.column_name)
       )
FROM collect.agent_permission_changes AS c
LEFT JOIN collect.servers AS sv
  ON sv.server_id = c.server_id
WHERE ($1::integer IS NULL OR c.server_id = $1)
AND   ($2::bigint IS NULL OR c.identity_id = $2)
AND   c.capture_time > $3
AND   c.capture_time <= $4
AND   ($6::timestamp IS NULL OR (c.capture_time, c.change_id) < ($6, $7::bigint))
ORDER BY c.capture_time DESC, c.change_id DESC
LIMIT $5";

    private const string AlertsSql = @"
SELECT a.alert_time, a.server_id, COALESCE(sv.display_name, a.server_name), a.metric_name, a.detail_text, a.alert_sent, a.muted
FROM config.config_alert_log AS a
LEFT JOIN collect.servers AS sv
  ON sv.server_id = a.server_id
WHERE ($1::integer IS NULL OR a.server_id = $1)
AND   a.metric_name = ANY ($2)
AND   a.alert_time > $3
AND   a.alert_time <= $4
AND   NOT a.dismissed
ORDER BY a.alert_time DESC
LIMIT $5";

    /// <summary>The marked identities on one server, or on every server when <paramref name="serverId"/> is null, each with its newest capture.</summary>
    public static async Task<AgentPermissionsRead> ReadPermissionsAsync(
        NpgsqlDataSource store, int? serverId, int identityLimit, int grantLimit, int timeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(store);

        var markCount = await CountMarksAsync(store, serverId, null, timeoutSeconds, cancellationToken);
        if (markCount == 0)
        {
            return new AgentPermissionsRead(0, 0, false, []);
        }

        long total = 0;
        var identities = new List<AgentIdentityPermissions>();
        await using (var command = store.CreateCommand(IdentitiesSql))
        {
            command.CommandTimeout = timeoutSeconds;
            command.Parameters.Add(Nullable(serverId, NpgsqlDbType.Integer));
            command.Parameters.AddWithValue(identityLimit);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var unread = reader.IsDBNull(14)
                    ? []
                    : reader.GetFieldValue<string[]>(14).Zip(reader.GetFieldValue<string[]>(15), static (name, state) => new AgentUnreadScope(name, state == AgentGrant.Carried)).ToList();
                identities.Add(new AgentIdentityPermissions(
                    new AgentIdentity(reader.GetInt64(0), reader.GetString(1), reader.GetString(2), reader.IsDBNull(3) ? null : reader.GetFieldValue<byte[]>(3)),
                    reader.GetBoolean(4), reader.GetString(5), reader.GetDateTime(6), reader.IsDBNull(7) ? null : reader.GetString(7),
                    reader.GetInt32(8), reader.GetString(9), reader.IsDBNull(10) ? null : Utc(reader.GetDateTime(10)),
                    reader.IsDBNull(11) ? null : reader.GetString(11), reader.GetBoolean(12), reader.GetInt64(13), reader.GetInt64(17), unread, []));
                total = reader.GetInt64(16);
            }
        }

        var captured = identities.Where(static i => i.CaptureTimeUtc is not null).ToList();
        if (captured.Count == 0)
        {
            var elsewhere = total > identities.Count && await AnyCaptureAsync(store, serverId, timeoutSeconds, cancellationToken);
            return new AgentPermissionsRead(markCount, total, elsewhere, identities);
        }

        var grants = new Dictionary<(int, long), List<AgentGrant>>();
        await using (var command = store.CreateCommand(GrantsSql))
        {
            command.CommandTimeout = timeoutSeconds;
            command.Parameters.AddWithValue(captured.Select(static i => i.ServerId).ToArray());
            command.Parameters.AddWithValue(captured.Select(static i => i.Identity.IdentityId).ToArray());
            command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Timestamp, captured.Select(static i => Naive(i.CaptureTimeUtc!.Value)).ToArray());
            command.Parameters.AddWithValue(grantLimit);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var key = (reader.GetInt32(0), reader.GetInt64(1));
                if (!grants.TryGetValue(key, out var held))
                {
                    grants[key] = held = [];
                }

                held.Add(ReadGrant(reader, 2));
            }
        }

        return new AgentPermissionsRead(markCount, total, true,
            identities.Select(i => grants.TryGetValue((i.ServerId, i.Identity.IdentityId), out var held) ? i with { Grants = held } : i).ToList());
    }

    /// <summary>The scope's marks and since when it is watched, for a read that found no change in it.</summary>
    public static async Task<AgentCaptureCoverage> ReadCoverageAsync(
        NpgsqlDataSource store, int? serverId, long? identityId, int timeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(store);
        var markCount = await CountMarksAsync(store, serverId, identityId, timeoutSeconds, cancellationToken);
        await using var command = store.CreateCommand(identityId is null ? ScopeWatchedSql : IdentityWatchedSql);
        command.CommandTimeout = timeoutSeconds;
        command.Parameters.Add(Nullable(serverId, NpgsqlDbType.Integer));
        if (identityId is { } id)
        {
            command.Parameters.AddWithValue(id);
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return new AgentCaptureCoverage(
            markCount, reader.IsDBNull(0) ? null : Utc(reader.GetDateTime(0)), reader.IsDBNull(1) ? null : Utc(reader.GetDateTime(1)));
    }

    /// <summary>How many marks a scope has.</summary>
    public static async Task<long> CountMarksAsync(NpgsqlDataSource store, int? serverId, long? identityId, int timeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = store.CreateCommand(@"
SELECT count(*)
FROM config.agent_identities
WHERE ($1::integer IS NULL OR server_id = $1 OR server_id IS NULL)
AND   ($2::bigint IS NULL OR identity_id = $2)");
        command.CommandTimeout = timeoutSeconds;
        command.Parameters.Add(Nullable(serverId, NpgsqlDbType.Integer));
        command.Parameters.Add(Nullable(identityId, NpgsqlDbType.Bigint));
        return (long)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    private static async Task<bool> AnyCaptureAsync(NpgsqlDataSource store, int? serverId, int timeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = store.CreateCommand(AnyCaptureSql);
        command.CommandTimeout = timeoutSeconds;
        command.Parameters.Add(Nullable(serverId, NpgsqlDbType.Integer));
        return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    /// <summary>
    /// The grant changes captured after <paramref name="startUtc"/> and up to <paramref name="endUtc"/>, newest first. With
    /// <paramref name="before"/>, only the ones that come after it in that order.
    /// </summary>
    public static async Task<IReadOnlyList<AgentPermissionChangeRow>> ReadChangesAsync(
        NpgsqlDataSource store, int? serverId, long? identityId, DateTime startUtc, DateTime endUtc, AgentChangeCursor? before, int limit, int timeoutSeconds,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(store);
        await using var command = store.CreateCommand(ChangesSql);
        command.CommandTimeout = timeoutSeconds;
        command.Parameters.Add(Nullable(serverId, NpgsqlDbType.Integer));
        command.Parameters.Add(Nullable(identityId, NpgsqlDbType.Bigint));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Naive(startUtc));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Naive(endUtc));
        command.Parameters.AddWithValue(limit);
        command.Parameters.Add(Nullable(before is null ? null : Naive(before.CaptureTimeUtc), NpgsqlDbType.Timestamp));
        command.Parameters.Add(Nullable(before?.ChangeId, NpgsqlDbType.Bigint));
        var changes = new List<AgentPermissionChangeRow>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var change = new AgentGrantChange(reader.GetBoolean(6), ReadGrant(reader, 9));
            changes.Add(new AgentPermissionChangeRow(
                reader.GetInt64(0), reader.GetInt32(1), reader.GetString(2), reader.GetInt64(3), reader.GetString(4), reader.GetString(5),
                change, change.Appeared && change.Grant.WidensAccess && !reader.GetBoolean(19), reader.IsDBNull(7) ? null : Utc(reader.GetDateTime(7)), Utc(reader.GetDateTime(8))));
        }

        return changes;
    }

    /// <summary>The firings of the three agent identity alerts, newest first, without the dismissed ones.</summary>
    public static async Task<IReadOnlyList<AgentAlertRow>> ReadAlertsAsync(
        NpgsqlDataSource store, int? serverId, DateTime startUtc, DateTime endUtc, int limit, int timeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(store);
        await using var command = store.CreateCommand(AlertsSql);
        command.CommandTimeout = timeoutSeconds;
        command.Parameters.Add(Nullable(serverId, NpgsqlDbType.Integer));
        command.Parameters.AddWithValue(s_metrics);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Naive(startUtc));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Naive(endUtc));
        command.Parameters.AddWithValue(limit);
        var alerts = new List<AgentAlertRow>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            alerts.Add(new AgentAlertRow(
                Utc(reader.GetDateTime(0)), reader.GetInt32(1), reader.GetString(2), reader.GetString(3), reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.GetBoolean(5), reader.GetBoolean(6)));
        }

        return alerts;
    }

    /// <summary>The servers the collector covers, for a page's server list.</summary>
    public static async Task<IReadOnlyList<AgentIdentityServer>> ReadServersAsync(NpgsqlDataSource store, int timeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(store);
        await using var command = store.CreateCommand(
            "SELECT sv.server_id, COALESCE(sv.display_name, sv.server_name), sv.server_name FROM collect.servers AS sv WHERE " + CoveredServers + " ORDER BY 2, 1");
        command.CommandTimeout = timeoutSeconds;
        var servers = new List<AgentIdentityServer>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            servers.Add(new AgentIdentityServer(reader.GetInt32(0), reader.GetString(1), reader.GetString(2)));
        }

        return servers;
    }

    private static AgentGrant ReadGrant(NpgsqlDataReader reader, int first) => new(
        reader.GetString(first), reader.GetString(first + 1), reader.GetString(first + 2), reader.GetString(first + 3), reader.GetString(first + 4),
        reader.GetString(first + 5), reader.GetString(first + 6), reader.GetString(first + 7), reader.GetInt32(first + 8), reader.GetInt32(first + 9));

    private static NpgsqlParameter Nullable(object? value, NpgsqlDbType type) => new() { Value = value ?? DBNull.Value, NpgsqlDbType = type };

    private static DateTime Utc(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Utc);

    private static DateTime Naive(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);
}
