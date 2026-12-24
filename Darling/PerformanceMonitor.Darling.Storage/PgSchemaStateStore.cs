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

/// <summary>#12809: the reads and writes of <c>pg_schema_object_state</c> and <c>pg_schema_capture_state</c>. Every write is one set-based statement.</summary>
public static class PgSchemaStateStore
{
    /// <summary>One database's capture state. The empty database name holds the roles and databases.</summary>
    public sealed record Capture(string DatabaseName, long? DatabaseOid, int? ServerMajor, DateTime? LastCompleteReadAt);

    /// <summary>A table that grew between two autovacuum samples. <paramref name="Oid"/> is 0 when the state has no such table.</summary>
    public sealed record SizeJump(string DatabaseName, string SchemaName, string TableName, long Oid, long BytesBefore, long BytesAfter);

    public static async Task<Dictionary<string, Capture>> LoadCapturesAsync(NpgsqlConnection store, int serverId, CancellationToken ct)
    {
        await using var command = Command(store,
            "SELECT database_name, database_oid, server_major, last_complete_read_at FROM pg_schema_capture_state WHERE server_id = $1", serverId);
        var captures = new Dictionary<string, Capture>(StringComparer.Ordinal);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var capture = new Capture(
                reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetInt64(1), reader.IsDBNull(2) ? null : reader.GetInt32(2),
                reader.IsDBNull(3) ? null : reader.GetDateTime(3));
            captures[capture.DatabaseName] = capture;
        }

        return captures;
    }

    /// <summary>One database's stored objects, without their definitions.</summary>
    public static async Task<List<PgSchemaObject>> LoadObjectsAsync(NpgsqlConnection store, int serverId, string databaseName, CancellationToken ct)
    {
        await using var command = Command(store, """
            SELECT object_kind, object_oid, schema_name, object_name, parent_oid, parent_name, definition_hash
            FROM pg_schema_object_state
            WHERE server_id = $1 AND database_name = $2
            """, serverId, databaseName);
        var objects = new List<PgSchemaObject>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            objects.Add(new PgSchemaObject(
                reader.GetString(0), reader.GetInt64(1), reader.GetString(2), reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetInt64(4), reader.IsDBNull(5) ? null : reader.GetString(5), reader.GetString(6), null));
        }

        return objects;
    }

    public static async Task<Dictionary<PgSchemaObjectKey, string?>> LoadDefinitionsAsync(
        NpgsqlConnection store, int serverId, string databaseName, IReadOnlyList<PgSchemaObjectKey> keys, CancellationToken ct)
    {
        var definitions = new Dictionary<PgSchemaObjectKey, string?>();
        if (keys.Count == 0)
        {
            return definitions;
        }

        await using var command = Command(store, """
            SELECT s.object_kind, s.object_oid, s.definition
            FROM pg_schema_object_state AS s
            JOIN unnest($3::text[], $4::bigint[]) AS k(kind, oid) ON k.kind = s.object_kind AND k.oid = s.object_oid
            WHERE s.server_id = $1 AND s.database_name = $2
            """, serverId, databaseName, keys.Select(k => k.Kind).ToArray(), keys.Select(k => k.Oid).ToArray());
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            definitions[new PgSchemaObjectKey(reader.GetString(0), reader.GetInt64(1))] = reader.IsDBNull(2) ? null : reader.GetString(2);
        }

        return definitions;
    }

    /// <summary>Deletes then upserts, so a re-created object's old row is gone first.</summary>
    public static async Task WriteObjectsAsync(
        NpgsqlConnection store, int serverId, string databaseName, IReadOnlyList<PgSchemaObjectKey> deletes,
        IReadOnlyList<PgSchemaObject> upserts, DateTime at, CancellationToken ct)
    {
        if (deletes.Count > 0)
        {
            await using var delete = Command(store, """
                DELETE FROM pg_schema_object_state AS s
                USING unnest($3::text[], $4::bigint[]) AS k(kind, oid)
                WHERE s.server_id = $1 AND s.database_name = $2 AND s.object_kind = k.kind AND s.object_oid = k.oid
                """, serverId, databaseName, deletes.Select(k => k.Kind).ToArray(), deletes.Select(k => k.Oid).ToArray());
            await delete.ExecuteNonQueryAsync(ct);
        }

        if (upserts.Count == 0)
        {
            return;
        }

        await using var upsert = Command(store, """
            INSERT INTO pg_schema_object_state
                (server_id, database_name, object_kind, object_oid, schema_name, object_name, parent_oid, parent_name, definition, definition_hash, first_seen_at, changed_at)
            SELECT $1, $2, u.kind, u.oid, u.schema, u.name, u.parent_oid, u.parent_name, u.definition, u.hash, $3, $3
            FROM unnest($4::text[], $5::bigint[], $6::text[], $7::text[], $8::bigint[], $9::text[], $10::text[], $11::text[])
                AS u(kind, oid, schema, name, parent_oid, parent_name, definition, hash)
            ON CONFLICT (server_id, database_name, object_kind, object_oid) DO UPDATE SET
                schema_name = EXCLUDED.schema_name, object_name = EXCLUDED.object_name, parent_oid = EXCLUDED.parent_oid,
                parent_name = EXCLUDED.parent_name, definition = EXCLUDED.definition, definition_hash = EXCLUDED.definition_hash,
                changed_at = EXCLUDED.changed_at
            """, serverId, databaseName, at,
            upserts.Select(o => o.Kind).ToArray(), upserts.Select(o => o.Oid).ToArray(), upserts.Select(o => o.Schema).ToArray(),
            upserts.Select(o => o.Name).ToArray(), upserts.Select(o => o.ParentOid).ToArray(), upserts.Select(o => o.ParentName).ToArray(),
            upserts.Select(o => o.Definition).ToArray(), upserts.Select(o => o.Hash).ToArray());
        await upsert.ExecuteNonQueryAsync(ct);
    }

    /// <summary>A new baseline moves <c>baseline_at</c>. Every call is a complete read.</summary>
    public static async Task SaveCaptureAsync(
        NpgsqlConnection store, int serverId, string databaseName, long? databaseOid, int serverMajor, bool baseline, DateTime at, CancellationToken ct)
    {
        await using var command = Command(store, """
            INSERT INTO pg_schema_capture_state AS s (server_id, database_name, database_oid, server_major, baseline_at, last_complete_read_at)
            VALUES ($1, $2, $3, $4, $5, $5)
            ON CONFLICT (server_id, database_name) DO UPDATE SET
                database_oid = EXCLUDED.database_oid, server_major = EXCLUDED.server_major, last_complete_read_at = EXCLUDED.last_complete_read_at,
                baseline_at = CASE WHEN $6 THEN EXCLUDED.baseline_at ELSE s.baseline_at END
            """, serverId, databaseName, (object?)databaseOid ?? DBNull.Value, serverMajor, at, baseline);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Gives each planned part without a state row one with no read time, so a part that no pass has finished is still known.</summary>
    public static async Task SavePlannedAsync(NpgsqlConnection store, int serverId, string[] databaseNames, CancellationToken ct)
    {
        await using var command = Command(store, """
            INSERT INTO pg_schema_capture_state (server_id, database_name)
            SELECT $1, n FROM unnest($2::text[]) AS n
            ON CONFLICT (server_id, database_name) DO NOTHING
            """, serverId, databaseNames);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Removes one database's stored objects, and with <paramref name="captureToo"/> its capture state.</summary>
    public static async Task ForgetAsync(NpgsqlConnection store, int serverId, string databaseName, bool captureToo, CancellationToken ct)
    {
        await using var objects = Command(store, "DELETE FROM pg_schema_object_state WHERE server_id = $1 AND database_name = $2", serverId, databaseName);
        await objects.ExecuteNonQueryAsync(ct);
        if (captureToo)
        {
            await using var capture = Command(store, "DELETE FROM pg_schema_capture_state WHERE server_id = $1 AND database_name = $2", serverId, databaseName);
            await capture.ExecuteNonQueryAsync(ct);
        }
    }

    /// <summary>Drops the state of a server that was removed. A disabled server is still registered and keeps its state.</summary>
    public static async Task PruneAsync(NpgsqlDataSource postgres, CancellationToken ct)
    {
        await using var command = postgres.CreateCommand("""
            DELETE FROM collect.pg_schema_object_state WHERE server_id NOT IN (SELECT server_id FROM collect.servers);
            DELETE FROM collect.pg_schema_capture_state WHERE server_id NOT IN (SELECT server_id FROM collect.servers)
            """);
        command.CommandTimeout = 30;
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// Tables whose newest autovacuum sample is at least 1 GB and 50 percent above the newest sample 50 minutes or more before it, and
    /// that have no size_jump row written since that newest sample.
    /// </summary>
    public static async Task<List<SizeJump>> ReadSizeJumpsAsync(NpgsqlConnection store, int serverId, DateTime at, CancellationToken ct)
    {
        await using var command = Command(store, """
            WITH samples AS
            (
                SELECT database_name, schema_name, table_name, collection_time, total_bytes
                FROM pg_autovacuum_stats
                WHERE server_id = $1 AND collection_time >= $2 AND total_bytes IS NOT NULL
            ),
            newest AS
            (
                SELECT DISTINCT ON (database_name, schema_name, table_name) *
                FROM samples
                ORDER BY database_name, schema_name, table_name, collection_time DESC
            ),
            pairs AS
            (
                /* One join for every table: the newest sample 50 minutes or more before its newest one. */
                SELECT DISTINCT ON (n.database_name, n.schema_name, n.table_name)
                    n.database_name, n.schema_name, n.table_name, n.collection_time, s.total_bytes AS bytes_before, n.total_bytes AS bytes_after
                FROM newest AS n
                JOIN samples AS s
                  ON  s.database_name = n.database_name AND s.schema_name = n.schema_name AND s.table_name = n.table_name
                  AND s.collection_time <= n.collection_time - interval '50 minutes'
                ORDER BY n.database_name, n.schema_name, n.table_name, s.collection_time DESC
            )
            SELECT n.database_name, n.schema_name, n.table_name, COALESCE(o.object_oid, 0), n.bytes_before, n.bytes_after
            FROM pairs AS n
            LEFT JOIN pg_schema_object_state AS o
              ON  o.server_id = $1 AND o.database_name = n.database_name AND o.schema_name = n.schema_name AND o.object_name = n.table_name
              AND o.object_kind IN ('table', 'materialized_view')
            WHERE n.bytes_after - n.bytes_before >= 1073741824
            AND   n.bytes_after >= n.bytes_before * 1.5
            AND   NOT EXISTS
            (
                SELECT 1 FROM pg_schema_changes AS c
                WHERE c.server_id = $1 AND c.collection_time >= n.collection_time AND c.change_kind = 'size_jump'
                AND   c.database_name = n.database_name AND c.schema_name = n.schema_name AND c.object_name = n.table_name
            )
            """, serverId, at.AddHours(-6));
        var jumps = new List<SizeJump>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            jumps.Add(new SizeJump(
                reader.GetString(0), reader.GetString(1), reader.GetString(2), reader.GetInt64(3), reader.GetInt64(4), reader.GetInt64(5)));
        }

        return jumps;
    }

    private static NpgsqlCommand Command(NpgsqlConnection store, string sql, params object[] values)
    {
        var command = new NpgsqlCommand(sql, store) { CommandTimeout = 60 };
        foreach (var value in values)
        {
            command.Parameters.Add(value is DateTime time
                ? new NpgsqlParameter { Value = DateTime.SpecifyKind(time, DateTimeKind.Unspecified), NpgsqlDbType = NpgsqlDbType.Timestamp }
                : new NpgsqlParameter { Value = value });
        }

        return command;
    }
}
