/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Database;

/// <summary>A server that agent identities can cover.</summary>
public sealed record AgentIdentityServer(int ServerId, string ServerName)
{
    /// <summary>A screen reader announces a picker item by this text (#14135).</summary>
    public override string ToString() => ServerName;
}

/// <summary>A scope of the newest capture that could not be read. An empty <see cref="DatabaseName"/> is the server's own permissions.</summary>
public sealed record AgentUnreadScope(string DatabaseName, bool Carried);

/// <summary>One marked identity on one server with its newest capture there. A null <see cref="CaptureTimeUtc"/> is no capture yet.</summary>
public sealed record AgentIdentityPermissions(
    MarkedAgentIdentity Mark, int ServerId, string ServerName, DateTime? CaptureTimeUtc, string? GrantSetHash, bool Absent, int GrantCount, int RowCount,
    IReadOnlyList<AgentUnreadScope> Unread, IReadOnlyList<AgentGrant> Grants)
{
    /// <summary>True when the limit left out a grant. <see cref="Grants"/> also lists rows that <see cref="GrantCount"/> does not count.</summary>
    public bool GrantsTruncated => GrantCount > Grants.Count(static g => g.IsRoleOrPermission);

    /// <summary>True when the limit left out any row of <see cref="Grants"/>, a login or database user row included (#14135).</summary>
    public bool RowsTruncated => RowCount > Grants.Count;
}

/// <summary>The marks and captures of a scope. The totals, and <see cref="Captured"/>, also cover what the limits left out.</summary>
public sealed record AgentPermissionsRead(int MarkCount, int IdentityCount, bool Captured, IReadOnlyList<AgentIdentityPermissions> Identities);

/// <summary>The marks of a scope, its first known capture (null when no capture is stored), and since when it is watched, which also counts
/// the mark time of an identity that has a capture.</summary>
internal sealed record AgentCaptureCoverage(int MarkCount, DateTime? FirstCaptureUtc, DateTime? WatchedFromUtc);

/// <summary>The last change of a page. Many changes share one capture time, so the time alone cannot say where the next page starts.</summary>
public sealed record AgentChangeCursor(DateTime CaptureTimeUtc, long ChangeId);

/// <summary>
/// One stored grant change, seen between <see cref="PreviousCaptureTimeUtc"/> and <see cref="CaptureTimeUtc"/>.
/// <see cref="WidensAccess"/> is false when the same capture shows the grant only lost its grant option.
/// </summary>
public sealed record AgentPermissionChangeRow(
    long ChangeId, int ServerId, string ServerName, long IdentityId, string PrincipalName, string IdentityKind,
    AgentGrantChange Change, bool WidensAccess, DateTime? PreviousCaptureTimeUtc, DateTime CaptureTimeUtc);

/// <summary>One firing of an agent identity alert.</summary>
public sealed record AgentAlertRow(DateTime AlertTimeUtc, int ServerId, string ServerName, string MetricName, string? DetailText, bool Sent, bool Muted);

/// <summary>What the marked identities hold and how it changed (#14085), the twin of Darling's <c>DarlingAgentPermissionReader</c>.</summary>
internal sealed partial class AgentIdentityStore
{
    /// <summary>The change rows' own retention, so the longest window.</summary>
    internal const int MaxHoursBack = ChangeRetentionDays * 24;

    /// <summary>Change rows captured before this instant may be deleted, whatever window a read asks for.</summary>
    internal static DateTime ChangesRetainedFromUtc() => DateTime.UtcNow.AddHours(-MaxHoursBack);

    /* These rows say how a scope was read, or that the catalog does not have the identity. The grant list leaves them out. */
    private static readonly string[] s_notListed = [AgentGrant.Absent, AgentGrant.Unread, AgentGrant.NoDatabaseUser];

    /// <summary>
    /// The marks that apply to <paramref name="servers"/>, each with its newest capture. <paramref name="serverId"/> is the one server the
    /// caller asked for, which <paramref name="servers"/> leaves out when the collector does not cover it.
    /// </summary>
    internal Task<AgentPermissionsRead> ReadPermissionsAsync(IReadOnlyList<AgentIdentityServer> servers, int? serverId, int identityLimit, int grantLimit) =>
        WithReadLockAsync(async connection =>
        {
            var marks = await ReadMarksAsync(connection, MarkColumns);
            var pairs = Pairs(marks, servers);
            var identities = new List<AgentIdentityPermissions>();
            foreach (var server in pairs.Take(identityLimit).GroupBy(static p => p.Server))
            {
                var captures = AgentPermissionGate.ReadNewest(connection, server.Key.ServerId, server.Select(static p => p.Mark.Identity.IdentityId));
                identities.AddRange(server.Select(p => Permissions(p.Mark, server.Key, captures.GetValueOrDefault(p.Mark.Identity.IdentityId))));
            }

            var captured = identities.Any(static i => i.CaptureTimeUtc is not null)
                || (pairs.Count > identities.Count && await AnyCaptureAsync(connection, pairs));
            return new AgentPermissionsRead(CountMarks(marks, serverId, null), pairs.Count, captured, CutGrants(identities, grantLimit));
        });

    /// <summary>The scope's marks and since when it is watched, for a read that found no change in it. A named identity's captures outlive its mark.</summary>
    internal Task<AgentCaptureCoverage> ReadCoverageAsync(IReadOnlyList<AgentIdentityServer> servers, int? serverId, long? identityId) =>
        WithReadLockAsync(async connection =>
        {
            var marks = await ReadMarksAsync(connection, MarkColumns);
            var pairs = identityId is null ? Pairs(marks, servers) : [];
            var where = identityId is { } id
                ? $"identity_id = {IdList([id])}" + (serverId is { } s ? $" AND server_id = {IdList([s])}" : "")
                : PairFilter(pairs);
            var markedAt = marks.ToDictionary(static m => m.Identity.IdentityId, static m => m.MarkedAtUtc);
            DateTime? first = null;
            DateTime? watched = null;
            using var command = Command(connection, WatchedSql(where));
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                var seen = Utc(reader.GetDateTime(1));
                var from = markedAt.TryGetValue(reader.GetInt64(0), out var marked) && marked < seen ? marked : seen;
                first = first < seen ? first : seen;
                watched = watched < from ? watched : from;
            }

            return new AgentCaptureCoverage(CountMarks(marks, serverId, identityId), first, watched);
        });

    /* #14112: a scope is watched from the earliest of its first stored capture, its first change row and its mark time. The captures have
       the shortest retention, so the first one stored alone would call an old window unwatched after a purge. */
    private static string WatchedSql(string where) => $@"
SELECT seen.identity_id, min(seen.seen_at)
FROM
(
    SELECT server_id, identity_id, collection_time AS seen_at, true AS captured
    FROM v_agent_permission_snapshots
    WHERE {where}
    UNION ALL
    SELECT server_id, identity_id, coalesce(previous_capture_time, capture_time), false
    FROM agent_permission_changes
    WHERE {where}
) AS seen
GROUP BY seen.server_id, seen.identity_id
HAVING bool_or(seen.captured)";

    /// <summary>
    /// The grant changes captured after <paramref name="startUtc"/> and up to <paramref name="endUtc"/>, newest first. With
    /// <paramref name="before"/>, only the ones that come after it in that order.
    /// </summary>
    internal Task<List<AgentPermissionChangeRow>> ReadChangesAsync(
        IReadOnlyDictionary<int, string> serverNames, int? serverId, long? identityId, DateTime startUtc, DateTime endUtc, AgentChangeCursor? before, int limit) =>
        WithReadLockAsync(async connection =>
        {
            var values = new List<object?> { Unspecified(startUtc), Unspecified(endUtc) };
            var filter = (serverId is { } server ? $"AND   c.server_id = {IdList([server])}\n" : "")
                + (identityId is { } identity ? $"AND   c.identity_id = {IdList([identity])}\n" : "");
            if (before is not null)
            {
                values.Add(Unspecified(before.CaptureTimeUtc));
                filter += $"AND   (c.capture_time < $3 OR (c.capture_time = $3 AND c.change_id < {IdList([before.ChangeId])}))\n";
            }

            using var command = Command(connection, $@"
SELECT c.change_id, c.server_id, c.server_name, c.identity_id, c.principal_name, c.identity_kind,
       c.change_kind = 'appeared', c.previous_capture_time, c.capture_time,
       c.row_type, c.database_name, c.permission_name, c.permission_state, c.class_desc, c.schema_name, c.object_name, c.column_name, 0, 0,
       c.permission_state = 'GRANT' AND EXISTS
       (
           SELECT 1
           FROM agent_permission_changes AS lost
           WHERE lost.server_id = c.server_id
           AND   lost.capture_time = c.capture_time
           AND   lost.identity_id = c.identity_id
           AND   lost.change_kind = 'vanished'
           AND   lost.permission_state = 'GRANT_WITH_GRANT_OPTION'
           AND   lost.row_type = c.row_type
           AND   lost.database_name = c.database_name
           AND   lost.permission_name = c.permission_name
           AND   lost.class_desc = c.class_desc
           AND   lost.schema_name = c.schema_name
           AND   lost.object_name = c.object_name
           AND   lost.column_name = c.column_name
       )
FROM agent_permission_changes AS c
WHERE c.capture_time > $1
AND   c.capture_time <= $2
{filter}ORDER BY c.capture_time DESC, c.change_id DESC
LIMIT {limit.ToString(CultureInfo.InvariantCulture)}", [.. values]);
            var changes = new List<AgentPermissionChangeRow>();
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                var change = new AgentGrantChange(reader.GetBoolean(6), AgentPermissionGate.ReadGrant(reader, 9));
                changes.Add(new AgentPermissionChangeRow(
                    reader.GetInt64(0), reader.GetInt32(1), serverNames.GetValueOrDefault(reader.GetInt32(1)) ?? reader.GetString(2), reader.GetInt64(3),
                    reader.GetString(4), reader.GetString(5), change, change.Appeared && change.Grant.WidensAccess && !reader.GetBoolean(19),
                    reader.IsDBNull(7) ? null : Utc(reader.GetDateTime(7)), Utc(reader.GetDateTime(8))));
            }

            return changes;
        });

    /// <summary>The firings of the three agent identity alerts, newest first, without the dismissed ones.</summary>
    internal Task<List<AgentAlertRow>> ReadAlertsAsync(IReadOnlyDictionary<int, string> serverNames, int? serverId, DateTime startUtc, DateTime endUtc, int limit) =>
        WithReadLockAsync(async connection =>
        {
            using var command = Command(connection, $@"
SELECT a.alert_time, a.server_id, a.server_name, a.metric_name, a.detail_text, a.alert_sent, coalesce(a.muted, false)
FROM v_config_alert_log AS a
WHERE a.metric_name IN ('{AgentIdentityAlertEvaluator.EscalationMetric}', '{AgentIdentityAlertEvaluator.AdministrativeGrantMetric}', '{AgentIdentityAlertEvaluator.IdentityChangedMetric}')
AND   a.alert_time > $1
AND   a.alert_time <= $2
AND   a.dismissed IS NOT TRUE
{(serverId is { } server ? $"AND   a.server_id = {IdList([server])}" : "")}
ORDER BY a.alert_time DESC
LIMIT {limit.ToString(CultureInfo.InvariantCulture)}", Unspecified(startUtc), Unspecified(endUtc));
            var alerts = new List<AgentAlertRow>();
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                alerts.Add(new AgentAlertRow(
                    Utc(reader.GetDateTime(0)), reader.GetInt32(1), serverNames.GetValueOrDefault(reader.GetInt32(1)) ?? reader.GetString(2), reader.GetString(3),
                    reader.IsDBNull(4) ? null : reader.GetString(4), reader.GetBoolean(5), reader.GetBoolean(6)));
            }

            return alerts;
        });

    private sealed record Pair(MarkedAgentIdentity Mark, AgentIdentityServer Server);

    /// <summary>One entry per mark and server. A mark for the server wins over a mark for every server, as <see cref="ReadForServerAsync"/> picks.</summary>
    private static List<Pair> Pairs(List<MarkedAgentIdentity> marks, IReadOnlyList<AgentIdentityServer> servers) => servers
        .SelectMany(server => marks
            .Where(m => m.ServerId is null || m.ServerId == server.ServerId)
            .OrderBy(static m => m.ServerId is null)
            .DistinctBy(static m => PrincipalKey(m.Identity))
            .Select(m => new Pair(m, server)))
        .OrderBy(static p => p.Server.ServerName, StringComparer.Ordinal).ThenBy(static p => p.Server.ServerId)
        .ThenBy(static p => p.Mark.Identity.PrincipalName, StringComparer.Ordinal).ThenBy(static p => p.Mark.Identity.IdentityId)
        .ToList();

    private static (string Kind, string Name, string Sid) PrincipalKey(AgentIdentity i) =>
        (i.Kind, i.PrincipalName, i.Kind == AgentIdentity.Login ? "" : Convert.ToHexString(i.Sid ?? []));

    private static int CountMarks(List<MarkedAgentIdentity> marks, int? serverId, long? identityId) => marks.Count(m =>
        (serverId is null || m.ServerId is null || m.ServerId == serverId) && (identityId is null || m.Identity.IdentityId == identityId));

    private static string PairFilter(List<Pair> pairs) => pairs.Count == 0
        ? "false"
        : string.Join(" OR ", pairs.GroupBy(static p => p.Server.ServerId).Select(static g =>
            $"(server_id = {IdList([g.Key])} AND identity_id IN ({IdList(g.Select(static p => p.Mark.Identity.IdentityId))}))"));

    private static async Task<bool> AnyCaptureAsync(DuckDB.NET.Data.DuckDBConnection connection, List<Pair> pairs)
    {
        using var command = Command(connection, $"SELECT 1 FROM v_agent_permission_snapshots WHERE {PairFilter(pairs)} LIMIT 1");
        return await command.ExecuteScalarAsync() is not null;
    }

    private static AgentIdentityPermissions Permissions(MarkedAgentIdentity mark, AgentIdentityServer server, AgentPermissionGate.Capture? capture)
    {
        var rows = capture?.Grants ?? [];
        var grants = rows.Where(static g => !s_notListed.Contains(g.RowType)).ToList();
        return new AgentIdentityPermissions(
            mark, server.ServerId, server.ServerName, capture is null ? null : Utc(capture.Time), capture?.Hash,
            rows.Any(static g => g.RowType == AgentGrant.Absent), grants.Count(static g => g.IsRoleOrPermission), grants.Count,
            rows.Where(static g => g.RowType == AgentGrant.Unread).OrderBy(static g => g.DatabaseName, StringComparer.Ordinal)
                .Select(static g => new AgentUnreadScope(g.DatabaseName, g.PermissionState == AgentGrant.Carried)).ToList(),
            grants);
    }

    /// <summary>Cuts the grants of the whole answer. The ones that matter most come first, so the limit cuts single object grants before roles.</summary>
    private static List<AgentIdentityPermissions> CutGrants(List<AgentIdentityPermissions> identities, int limit)
    {
        var kept = identities
            .SelectMany(static (identity, index) => identity.Grants.Select(grant => (index, grant)))
            .OrderByDescending(static g => g.grant.IsAdministrative)
            .ThenBy(static g => Rank(g.grant.RowType))
            .ThenBy(static g => g.index)
            .ThenBy(static g => g.grant.DatabaseName, StringComparer.Ordinal)
            .ThenBy(static g => g.grant.SchemaName, StringComparer.Ordinal)
            .ThenBy(static g => g.grant.ObjectName, StringComparer.Ordinal)
            .ThenBy(static g => g.grant.ColumnName, StringComparer.Ordinal)
            .ThenBy(static g => g.grant.PermissionName, StringComparer.Ordinal)
            .ThenBy(static g => g.grant.PermissionState, StringComparer.Ordinal)
            .Take(limit)
            .ToLookup(static g => g.index, static g => g.grant);
        return identities.Select((identity, index) => identity with { Grants = kept[index].ToList() }).ToList();
    }

    private static int Rank(string rowType) => rowType switch
    {
        AgentGrant.Principal or AgentGrant.LoginName or AgentGrant.LoginEnabled => 0,
        AgentGrant.ServerRole => 1,
        AgentGrant.ServerPermission => 2,
        AgentGrant.DatabaseRole => 3,
        AgentGrant.DatabaseUser => 4,
        _ => 5,
    };

    private static string IdList(int[] ids) => IdList(ids.Select(static i => (long)i));

    private static DateTime Utc(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Utc);
}
