/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>A fixed drive that holds no database files, with its free space. Its total size is not known.</summary>
public sealed record FixedDriveFreeSpace(string DrivePath, decimal FreeMb, DateTime CollectionTimeUtc);

/// <summary>The one read of <c>collect.fixed_drive_stats</c> (#13309), shared by the alert, the web page, the Viewer and MCP.</summary>
public static class FixedDriveReader
{
    /// <summary>
    /// The drives of server $1's newest run, without a drive that its newest database_size_stats collection lists as a volume. The volume
    /// filter is the volume free space read's own, so a drive that read leaves out is not lost here.
    /// </summary>
    public const string NewestSql = @"
WITH volumes AS MATERIALIZED
(
    SELECT DISTINCT
        lower(rtrim(" + VolumeKey.Sql + @", '\')) AS drive_key
    FROM collect.database_size_stats
    WHERE server_id = $1
    AND   collection_time =
    (
        SELECT MAX(collection_time)
        FROM collect.database_size_stats
        WHERE server_id = $1
    )
    AND   " + VolumeKey.Sql + @" IS NOT NULL
    AND   volume_total_mb > 0
)
SELECT
    d.drive_path,
    d.free_mb,
    d.collection_time
FROM collect.fixed_drive_stats AS d
WHERE d.server_id = $1
AND   d.collection_time =
(
    SELECT MAX(collection_time)
    FROM collect.fixed_drive_stats
    WHERE server_id = $1
)
AND   d.free_mb IS NOT NULL
AND   NOT EXISTS
(
    SELECT 1
    FROM volumes AS v
    WHERE v.drive_key = lower(rtrim(d.drive_path, '\'))
)
ORDER BY
    d.free_mb,
    d.drive_path";

    /// <summary>The server's fixed drives that hold no database files, least free space first. Empty when none was collected.</summary>
    public static async Task<IReadOnlyList<FixedDriveFreeSpace>> ReadNewestAsync(
        NpgsqlConnection connection, int serverId, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var drives = new List<FixedDriveFreeSpace>();
        await using var command = new NpgsqlCommand(NewestSql, connection) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            drives.Add(new FixedDriveFreeSpace(
                reader.GetString(0),
                reader.GetDecimal(1),
                DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc)));
        }

        return drives;
    }
}
