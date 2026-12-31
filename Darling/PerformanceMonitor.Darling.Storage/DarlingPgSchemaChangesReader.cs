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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>#12809: reads the stored <c>pg_schema_changes</c> rows for <c>get_schema_changes</c> on a PostgreSQL target.</summary>
public static class DarlingPgSchemaChangesReader
{
    public sealed record PgSchemaChangeRow(
        string DatabaseName, string ObjectKind, string SchemaName, string ObjectName, string? ParentName, string ChangeKind,
        string? PreviousName, string? Detail, DateTime DetectedAt);

    /* $1 server_id, $2/$3 window (naive UTC), $4 database or NULL, $5 schema or NULL, $6 name or NULL, $7 row cap, $8 offset.
       A name matches the object, the name it had before a rename, or the table it belongs to. previous_name and parent_name are 'schema.name'.
       A function is stored as 'name(arguments)', so it also matches by the part before the parenthesis.
       A role or database has no schema and its name can hold a dot, so it is compared with the whole filter text.
       collection_id is unique per row, so pages never repeat one. */
    public const string ChangesSql = """
        SELECT database_name, object_kind, schema_name, object_name, parent_name, change_kind, previous_name, detail, collection_time
        FROM pg_schema_changes
        WHERE server_id = $1
        AND   collection_time >= $2
        AND   collection_time <= $3
        AND   ($4::text IS NULL OR database_name = $4)
        AND   ($6::text IS NULL
               OR ((object_name = $6 OR (object_kind = 'function' AND split_part(object_name, '(', 1) = $6)) AND ($5::text IS NULL OR schema_name = $5))
               OR (object_kind = 'function'
                   AND CASE WHEN $5::text IS NULL THEN right(split_part(previous_name, '(', 1), length($6) + 1) = '.' || $6
                            ELSE split_part(previous_name, '(', 1) = $5 || '.' || $6 END)
               OR CASE WHEN $5::text IS NULL THEN schema_name IS DISTINCT FROM '' AND right(previous_name, length($6) + 1) = '.' || $6 ELSE previous_name = $5 || '.' || $6 END
               OR CASE WHEN $5::text IS NULL THEN schema_name IS DISTINCT FROM '' AND right(parent_name, length($6) + 1) = '.' || $6 ELSE parent_name = $5 || '.' || $6 END
               OR (schema_name = '' AND concat_ws('.', $5, $6) IN (object_name, previous_name)))
        ORDER BY collection_time DESC, collection_id DESC
        LIMIT $7
        OFFSET $8
        """;

    /// <summary>What a pass has read of a server. <c>Captured</c> is false when no pass has read it. <c>SinceUtc</c> is the earliest baseline,
    /// where the history starts. <c>Unread</c> names each database (or <see cref="ServerPart"/>) whose last complete read is missing or leaves the end of the window unread.</summary>
    public sealed record PgSchemaCoverage(bool Captured, DateTime? SinceUtc, IReadOnlyList<string> Unread);

    /// <summary>What the empty database name stands for in the capture state.</summary>
    public const string ServerPart = "roles and databases";

    /// <summary>$1 server_id, $2 database or NULL, $3 the oldest last complete read that covers the window (naive UTC), $4 the words for the empty database name.</summary>
    public const string CoverageSql = """
        SELECT count(last_complete_read_at) > 0, min(baseline_at),
               coalesce(array_agg(coalesce(nullif(database_name, ''), $4) ORDER BY database_name)
                   FILTER (WHERE last_complete_read_at IS NULL OR last_complete_read_at < $3), ARRAY[]::text[])
        FROM pg_schema_capture_state
        WHERE server_id = $1
        AND   ($2::text IS NULL OR database_name = $2)
        """;

    public static async Task<List<PgSchemaChangeRow>> GetChangesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, string? databaseName, string? schema, string? name,
        int limit, int offset, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(ChangesSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.Add(new NpgsqlParameter { Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)databaseName ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)schema ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)name ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { Value = limit });
        command.Parameters.Add(new NpgsqlParameter { Value = offset });

        var rows = new List<PgSchemaChangeRow>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PgSchemaChangeRow(
                Text(reader, 0) ?? "", Text(reader, 1) ?? "", Text(reader, 2) ?? "", Text(reader, 3) ?? "", Text(reader, 4),
                Text(reader, 5) ?? "", Text(reader, 6), Text(reader, 7), DateTime.SpecifyKind(reader.GetDateTime(8), DateTimeKind.Utc)));
        }

        return rows;
    }

    /// <summary>One sentence naming what was not read, the first <paramref name="named"/> by name and the rest as a count.</summary>
    public static string UnreadNote(IReadOnlyList<string> unread, int named = int.MaxValue) =>
        "Not fully read in this window: " + string.Join(", ", unread.Take(named))
        + (unread.Count > named ? $" and {unread.Count - named} more" : string.Empty) + ".";

    /// <summary>A complete read shows every change up to its time, so the last one must be in the window and within 3 collector intervals of its end.
    /// An end in the future counts as now.</summary>
    public static async Task<PgSchemaCoverage> GetCoverageAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, string? databaseName, CancellationToken cancellationToken = default)
    {
        const string collector = PgSchemaChangesTable.TableName;
        var interval = await CollectorWatchReader.EffectiveIntervalMinutesAsync(postgres, serverId, collector, cancellationToken)
            ?? CollectorScheduleDefaults.All[collector].FrequencyMinutes;
        var readBy = WatchedRange.ClipEnd(endUtc, DateTime.UtcNow).AddMinutes(-3 * interval);
        if (readBy < startUtc) readBy = startUtc;

        await using var command = postgres.CreateCommand(CoverageSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.Add(new NpgsqlParameter { Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)databaseName ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(readBy, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = ServerPart });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return new PgSchemaCoverage(
            reader.GetBoolean(0), reader.IsDBNull(1) ? null : DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc),
            reader.GetFieldValue<string[]>(2));
    }

    private static string? Text(NpgsqlDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetString(ordinal);
}
