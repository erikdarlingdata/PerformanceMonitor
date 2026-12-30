/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;
using DuckDB.NET.Data;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Database;

/// <summary>
/// Picks the agent identities whose captures are stored, and the change rows that go with them (#14085), the twin of Darling's
/// <c>AgentPermissionGate</c>. It compares against the store, never memory, so a restart compares correctly.
/// </summary>
internal static class AgentPermissionGate
{
    /// <summary>Longest time between two stored captures of an unchanged grant set.</summary>
    internal static readonly TimeSpan FullCaptureInterval = TimeSpan.FromMinutes(CollectorScheduleDefaults.OnLoadRecaptureMinutes);

    internal sealed record Capture(DateTime Time, string Hash, List<AgentGrant> Grants);

    private sealed record Change(AgentIdentity Identity, DateTime? PreviousCaptureTime, AgentGrantChange Difference);

    /// <summary>Stores one read's captures and their changes in one transaction, so neither is stored without the other. Returns the capture rows.</summary>
    internal static int Store(
        DuckDBConnection connection, IReadOnlyList<AgentPermissionSnapshotsCollector.Row> read, int serverId, string serverName, DateTime captureTime,
        CollectorContext context)
    {
        var identities = read.GroupBy(static r => r.Identity.IdentityId).ToList();
        var stored = ReadNewest(connection, serverId, identities.Select(static i => i.Key));
        var rows = new List<AgentPermissionSnapshotsCollector.Row>();
        var changes = new List<Change>();
        foreach (var group in identities)
        {
            var identity = group.First().Identity;
            var previous = stored.GetValueOrDefault(group.Key);
            var grants = AgentPermissionDiff.CarryForward(previous?.Grants, group.Select(static r => r.Grant).ToList());
            var hash = AgentPermissionDiff.Hash(grants);
            if (previous is not null && previous.Hash == hash && captureTime - previous.Time < FullCaptureInterval)
            {
                continue;
            }

            rows.AddRange(grants.Select(g => new AgentPermissionSnapshotsCollector.Row(identity, g, hash)));

            /* A mark for every server covers servers that never had the identity, so only a mark that names a server reports that. */
            changes.AddRange(AgentPermissionDiff.Compare(previous?.Grants, grants)
                .Where(d => !identity.EveryServer || d.Grant.PermissionState != AgentGrant.NeverFound)
                .Select(d => new Change(identity, previous?.Time, d)));
        }

        if (rows.Count == 0)
        {
            return 0;
        }

        var written = 0;
        using var transaction = connection.BeginTransaction();
        using (var appender = connection.CreateAppender(AgentPermissionSnapshotsCollector.Instance.TargetTable))
        {
            RemoteCollectorService.AppendRows(
                appender, AgentPermissionSnapshotsCollector.Instance, rows, serverId, serverName, captureTime, context, false, ref written);
        }

        foreach (var (identity, previous, difference) in changes)
        {
            var g = difference.Grant;
            using var command = AgentIdentityStore.Command(connection, @"
INSERT INTO agent_permission_changes
    (change_id, server_id, server_name, identity_id, principal_name, identity_kind, change_kind, row_type, database_name, permission_name,
     permission_state, class_desc, schema_name, object_name, column_name, previous_capture_time, capture_time)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)",
                CollectionIdGenerator.Next(), serverId, serverName, identity.IdentityId, identity.PrincipalName, identity.Kind,
                difference.Appeared ? "appeared" : "vanished", g.RowType, g.DatabaseName, g.PermissionName, g.PermissionState, g.ClassDesc,
                g.SchemaName, g.ObjectName, g.ColumnName, previous is { } p ? AgentIdentityStore.Unspecified(p) : null, AgentIdentityStore.Unspecified(captureTime));
            command.ExecuteNonQuery();
        }

        transaction.Commit();
        return written;
    }

    /// <summary>The newest capture of each identity on one server. It reads the archive too: a server that was away for a week has no hot capture.</summary>
    internal static Dictionary<long, Capture> ReadNewest(DuckDBConnection connection, int serverId, IEnumerable<long> identityIds)
    {
        var captures = new Dictionary<long, Capture>();
        var ids = AgentIdentityStore.IdList(identityIds);
        if (ids.Length == 0)
        {
            return captures;
        }

        using var command = AgentIdentityStore.Command(connection, $@"
WITH stored AS MATERIALIZED
(
    SELECT s.identity_id, s.collection_time, s.grant_set_hash, s.row_type, s.database_name, s.permission_name, s.permission_state,
           s.class_desc, s.schema_name, s.object_name, s.column_name, s.major_id, s.minor_id
    FROM v_agent_permission_snapshots AS s
    WHERE s.server_id = $1
    AND   s.identity_id IN ({ids})
),
newest AS
(
    SELECT n.identity_id, max(n.collection_time) AS collection_time
    FROM stored AS n
    GROUP BY n.identity_id
)
SELECT s.*
FROM stored AS s
JOIN newest AS n
  ON  n.identity_id = s.identity_id
  AND n.collection_time = s.collection_time", serverId);
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            var id = reader.GetInt64(0);
            if (!captures.TryGetValue(id, out var capture))
            {
                captures[id] = capture = new Capture(reader.GetDateTime(1), reader.GetString(2), []);
            }

            capture.Grants.Add(ReadGrant(reader, 3));
        }

        return captures;
    }

    internal static AgentGrant ReadGrant(DbDataReader reader, int first) => new(
        reader.GetString(first), reader.GetString(first + 1), reader.GetString(first + 2), reader.GetString(first + 3), reader.GetString(first + 4),
        reader.GetString(first + 5), reader.GetString(first + 6), reader.GetString(first + 7), reader.GetInt32(first + 8), reader.GetInt32(first + 9));
}
