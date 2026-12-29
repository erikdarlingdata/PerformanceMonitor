/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */
using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #14039: picks the agent identities whose captures are stored, and the change rows that go with them. It compares against the
/// store, never memory, so a restart compares correctly.
/// </summary>
internal static class AgentPermissionGate
{
    /// <summary>How long the change rows are kept.</summary>
    internal const int ChangeRetentionDays = 365;

    internal const string GrantColumns =
        "s.row_type, s.database_name, s.permission_name, s.permission_state, s.class_desc, s.schema_name, s.object_name, s.column_name, s.major_id, s.minor_id";

    /// <summary>The newest capture of each identity on one server.</summary>
    internal const string NewestCapturesSql =
        "SELECT s.identity_id, s.collection_time, s.grant_set_hash, " + GrantColumns + @"
FROM collect.agent_permission_snapshots AS s
JOIN
(
    SELECT n.identity_id, max(n.collection_time) AS collection_time
    FROM collect.agent_permission_snapshots AS n
    WHERE n.server_id = $1
    AND   n.identity_id = ANY ($2)
    GROUP BY n.identity_id
) AS newest
  ON  newest.identity_id = s.identity_id
  AND newest.collection_time = s.collection_time
WHERE s.server_id = $1";

    internal sealed record Capture(DateTime Time, string Hash, List<AgentGrant> Grants);

    internal sealed record Change(AgentIdentity Identity, DateTime? PreviousCaptureTime, AgentGrantChange Difference);

    internal sealed record Batch(int ServerId, string ServerName, DateTime CaptureTime, List<AgentPermissionSnapshotsCollector.Row> Rows, List<Change> Changes)
    {
        /// <summary>Writes the change rows on the capture's own transaction, so neither is stored without the other.</summary>
        internal async Task WriteChangesAsync(DbConnection connection, DbTransaction transaction, CancellationToken cancellationToken)
        {
            await using var command = new NpgsqlCommand { Connection = (NpgsqlConnection)connection, Transaction = (NpgsqlTransaction)transaction };
            command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
            command.CommandText = "DELETE FROM collect.agent_permission_changes WHERE server_id = $1 AND capture_time < $2";
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Unspecified(CaptureTime.AddDays(-ChangeRetentionDays)));
            await command.ExecuteNonQueryAsync(cancellationToken);

            command.CommandText = @"
INSERT INTO collect.agent_permission_changes
    (server_id, server_name, identity_id, principal_name, identity_kind, change_kind, row_type, database_name, permission_name,
     permission_state, class_desc, schema_name, object_name, column_name, previous_capture_time, capture_time)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)";
            foreach (var (identity, previous, difference) in Changes)
            {
                var g = difference.Grant;
                command.Parameters.Clear();
                command.Parameters.AddWithValue(ServerId);
                command.Parameters.AddWithValue(ServerName);
                command.Parameters.AddWithValue(identity.IdentityId);
                command.Parameters.AddWithValue(identity.PrincipalName);
                command.Parameters.AddWithValue(identity.Kind);
                command.Parameters.AddWithValue(difference.Appeared ? "appeared" : "vanished");
                command.Parameters.AddWithValue(g.RowType);
                command.Parameters.AddWithValue(g.DatabaseName);
                command.Parameters.AddWithValue(g.PermissionName);
                command.Parameters.AddWithValue(g.PermissionState);
                command.Parameters.AddWithValue(g.ClassDesc);
                command.Parameters.AddWithValue(g.SchemaName);
                command.Parameters.AddWithValue(g.ObjectName);
                command.Parameters.AddWithValue(g.ColumnName);
                command.Parameters.Add(new NpgsqlParameter { Value = previous is { } p ? Unspecified(p) : DBNull.Value, NpgsqlDbType = NpgsqlDbType.Timestamp });
                command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Unspecified(CaptureTime));
                await command.ExecuteNonQueryAsync(cancellationToken);
            }
        }
    }

    internal static async Task<Batch> PrepareAsync(
        NpgsqlConnection connection, int serverId, string serverName, IReadOnlyList<AgentPermissionSnapshotsCollector.Row> read, DateTime captureTime,
        int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var identities = read.GroupBy(static r => r.Identity.IdentityId).ToList();
        var stored = await ReadNewestAsync(connection, serverId, identities.Select(static i => i.Key).ToArray(), commandTimeoutSeconds, cancellationToken);
        var batch = new Batch(serverId, serverName, captureTime, [], []);
        foreach (var group in identities)
        {
            var identity = group.First().Identity;
            var previous = stored.GetValueOrDefault(group.Key);
            var grants = AgentPermissionDiff.CarryForward(previous?.Grants, group.Select(static r => r.Grant).ToList());
            var hash = AgentPermissionDiff.Hash(grants);
            if (previous is not null && previous.Hash == hash && captureTime - previous.Time < ServerConfigChangeGate.FullCaptureInterval)
            {
                continue;
            }

            batch.Rows.AddRange(grants.Select(g => new AgentPermissionSnapshotsCollector.Row(identity, g, hash)));
            batch.Changes.AddRange(AgentPermissionDiff.Compare(previous?.Grants, grants).Select(d => new Change(identity, previous?.Time, d)));
        }

        return batch;
    }

    internal static async Task<Dictionary<long, Capture>> ReadNewestAsync(
        NpgsqlConnection connection, int serverId, long[] identityIds, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(NewestCapturesSql, connection) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(identityIds);
        var captures = new Dictionary<long, Capture>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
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

    internal static DateTime Unspecified(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);
}
