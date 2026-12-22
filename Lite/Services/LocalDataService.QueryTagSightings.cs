/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using DuckDB.NET.Data;

namespace PerformanceMonitorLite.Services;

/// <summary>One row of <c>query_tag_sightings</c>, as <c>test_query_tag_rule</c> reads it.</summary>
public sealed record QueryTagSightingRow(
    int ServerId, string KeyKind, string Key, string? DatabaseName, string? ObjectName,
    string? ApplicationName, string? LoginName, string? HostName, string? TextSample, DateTime LastSeen);

public partial class LocalDataService
{
    /// <summary>
    /// The sightings seen within the last <paramref name="windowHours"/> hours (one server, or every server when <paramref name="serverId"/>
    /// is null), capped at <paramref name="maxRows"/>. Read-only: the map pass writes them (#5990).
    /// #12706: the key seen most recently comes first and a key's rows are together, so a cut lands in one key only.
    /// </summary>
    public async Task<List<QueryTagSightingRow>> GetQueryTagSightingsAsync(int? serverId, int windowHours, int maxRows)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = @"
SELECT server_id, key_kind, key, database_name, object_name, application_name, login_name, host_name, text_sample, last_seen
FROM query_tag_sightings
WHERE last_seen >= $1
AND   ($2 IS NULL OR server_id = $2)
ORDER BY max(last_seen) OVER (PARTITION BY server_id, key_kind, key) DESC, server_id, key_kind, key, last_seen DESC
LIMIT $3";
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow.AddHours(-windowHours) });
        command.Parameters.Add(new DuckDBParameter { Value = (object?)serverId ?? DBNull.Value });
        command.Parameters.Add(new DuckDBParameter { Value = (long)maxRows });

        var rows = new List<QueryTagSightingRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            /* The caller fields are stored NOT NULL DEFAULT '' (and database_name too from schema v71, #5990): '' means
               "none", so it reads back as null before and after that step. */
            string? Text(int i) => reader.IsDBNull(i) || reader.GetString(i).Length == 0 ? null : reader.GetString(i);
            rows.Add(new QueryTagSightingRow(
                reader.GetInt32(0), reader.GetString(1), reader.GetString(2),
                Text(3), Text(4), Text(5), Text(6), Text(7), Text(8), reader.GetDateTime(9)));
        }

        return rows;
    }
}
