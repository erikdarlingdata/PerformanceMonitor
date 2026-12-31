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
using DuckDB.NET.Data;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Lite's file-growth read (#2349), the DuckDB twin of <c>DarlingAlertReadAdapter.DatabaseFileGrowthSql</c>.
/// <para>Growth is the newest row per (database, file) minus the earlier row nearest to one lookback before it (#13788), so one
/// sample reads as 0.</para>
/// <para>The newest <c>collection_time</c> is appended last as <c>observed_at</c> (#3636), so bound ordinals do not move and
/// the rise gate fires once per collection. Darling's twin carries it at the same position (pinned in Lite.Tests).</para>
/// </summary>
public partial class LocalDataService
{
    /// <summary>The file-growth read's text, exposed like <see cref="ForcePlanFailuresSql"/> so tests can pin it against
    /// Darling's twin. $1 server_id, $2 oldest earlier size, $3 oldest newest size, $4 lookback minutes.
    /// <para>Older-shape Azure SQL Database rows hold a sibling's USED space as total, not ALLOCATED
    /// (<see cref="AzureSiblingDatabaseSize"/>), and would read as a rise of the whole allocation. The read leaves them out:
    /// growth 0 until there are two new-shape samples, and no row while there are only old ones.</para></summary>
    public const string DatabaseFileGrowthSql = @"
WITH sized AS (
    SELECT
        database_name, file_name, physical_name, file_type_desc, collection_time,
        total_size_mb, auto_growth_mb, is_percent_growth, growth_pct, max_size_mb,
        " + VolumeKey.Sql + @" AS volume_mount_point, volume_total_mb, volume_free_mb,
        ROW_NUMBER() OVER (PARTITION BY database_name, file_name ORDER BY collection_time DESC) AS newest_rank,
        MAX(collection_time) OVER (PARTITION BY database_name, file_name) AS newest_time
    FROM v_database_size_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   " + AzureSiblingDatabaseSize.ExcludePreFixRows + @"
),
paired AS (
    SELECT
        sized.*,
        LEAD(total_size_mb) OVER nearest AS earlier_size_mb,
        LEAD(collection_time) OVER nearest AS earlier_time
    FROM sized
    WINDOW nearest AS (
        PARTITION BY database_name, file_name
        ORDER BY
            CASE WHEN newest_rank = 1 THEN 0 ELSE 1 END,
            ABS(date_diff('microsecond', collection_time, newest_time) - CAST($4 AS BIGINT) * 60000000),
            collection_time
    )
)
SELECT
    database_name,
    file_name,
    COALESCE(physical_name, '') AS physical_name,
    COALESCE(file_type_desc, '') AS file_type_desc,
    COALESCE(total_size_mb, 0) AS total_size_mb,
    COALESCE(total_size_mb, 0) - COALESCE(earlier_size_mb, total_size_mb, 0) AS growth_mb,
    COALESCE(date_diff('second', earlier_time, collection_time) / 60.0, 0) AS growth_window_minutes,
    volume_mount_point,
    volume_total_mb,
    volume_free_mb,
    auto_growth_mb,
    COALESCE(is_percent_growth, false) AS is_percent_growth,
    growth_pct,
    max_size_mb,
    collection_time AS observed_at
FROM paired
WHERE newest_rank = 1
AND   collection_time >= $3
AND   total_size_mb IS NOT NULL
ORDER BY database_name, file_name";

    /* #7256: reads the hot table alone when the Parquet archive of database_size_stats holds nothing the read can reach,
       instead of opening every archive file on each alert tick. */
    public async Task<List<DatabaseFileGrowthInfo>> GetDatabaseFileGrowthAsync(int serverId, int lookbackMinutes)
    {
        using var _q = TimeQuery("GetDatabaseFileGrowthAsync", "v_database_size_stats file growth");
        var lookback = Math.Max(1, lookbackMinutes);
        var reach = FileGrowthWindow.ReachMinutes(lookback);
        var now = DateTime.UtcNow;
        var earliest = now.AddMinutes(-FileGrowthWindow.EarlierSizeReachMinutes(lookback));
        return await ReadWindowSkippingEmptyArchiveAsync("database_size_stats", "collection_time", earliest,
            view => ReadDatabaseFileGrowthAsync(DatabaseFileGrowthSql.Replace("v_database_size_stats", view, StringComparison.Ordinal),
                serverId, earliest, now.AddMinutes(-reach), lookback),
            CancellationToken.None);
    }

    /// <summary>
    /// #8882: the tempdb files (database_id 2) of the newest database_size_stats collection, with each file's growth settings and the volume's
    /// free space from the same collection, for the TempDB Growth Won't Fit alert. The hot table holds the newest collection of any server still
    /// being collected, so the view is read only for a server with no hot row.
    /// </summary>
    public async Task<List<TempDbFileInfo>> GetTempDbFilesAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var sizeRelation = await HotTableHasServerAsync(connection, "database_size_stats", serverId) ? "database_size_stats" : "v_database_size_stats";

        command.CommandText = $@"
SELECT
    file_id,
    file_name,
    COALESCE(file_type_desc, '') AS file_type_desc,
    total_size_mb,
    auto_growth_mb,
    COALESCE(is_percent_growth, false) AS is_percent_growth,
    growth_pct,
    max_size_mb,
    {VolumeKey.Sql} AS volume_mount_point,
    volume_total_mb,
    volume_free_mb,
    is_autogrow_all_files,
    collection_time
FROM {sizeRelation}
WHERE server_id = $1
AND   database_id = 2
AND   collection_time = (
    SELECT MAX(collection_time)
    FROM {sizeRelation}
    WHERE server_id = $1
    AND   database_id = 2
)
ORDER BY file_id";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });

        var items = new List<TempDbFileInfo>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new TempDbFileInfo
            {
                FileId = reader.IsDBNull(0) ? 0 : Convert.ToInt32(reader.GetValue(0), System.Globalization.CultureInfo.InvariantCulture),
                FileName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                FileTypeDesc = reader.IsDBNull(2) ? "" : reader.GetString(2),
                TotalSizeMb = reader.IsDBNull(3) ? null : ToDouble(reader.GetValue(3)),
                AutoGrowthMb = reader.IsDBNull(4) ? null : ToDouble(reader.GetValue(4)),
                IsPercentGrowth = !reader.IsDBNull(5) && Convert.ToBoolean(reader.GetValue(5)),
                GrowthPct = reader.IsDBNull(6) ? null : ToDouble(reader.GetValue(6)),
                MaxSizeMb = reader.IsDBNull(7) ? null : ToDouble(reader.GetValue(7)),
                VolumeMountPoint = reader.IsDBNull(8) ? null : reader.GetString(8),
                VolumeTotalMb = reader.IsDBNull(9) ? null : ToDouble(reader.GetValue(9)),
                VolumeFreeMb = reader.IsDBNull(10) ? null : ToDouble(reader.GetValue(10)),
                IsAutogrowAllFiles = reader.IsDBNull(11) ? null : Convert.ToBoolean(reader.GetValue(11)),
                CollectionTimeUtc = reader.IsDBNull(12) ? null : DateTime.SpecifyKind(reader.GetDateTime(12), DateTimeKind.Utc),
            });
        }

        return items;
    }

    private async Task<List<DatabaseFileGrowthInfo>> ReadDatabaseFileGrowthAsync(
        string sql, int serverId, DateTime earliest, DateTime newestFloor, int lookbackMinutes)
    {
        using var connection = await OpenConnectionAsync(timer: null, CancellationToken.None, holderMember: nameof(GetDatabaseFileGrowthAsync));
        using var command = connection.CreateCommand();

        command.CommandText = sql;

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = earliest });
        command.Parameters.Add(new DuckDBParameter { Value = newestFloor });
        command.Parameters.Add(new DuckDBParameter { Value = lookbackMinutes });

        var items = new List<DatabaseFileGrowthInfo>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new DatabaseFileGrowthInfo
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                FileName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                PhysicalName = reader.IsDBNull(2) ? "" : reader.GetString(2),
                FileTypeDesc = reader.IsDBNull(3) ? "" : reader.GetString(3),
                TotalSizeMb = reader.IsDBNull(4) ? 0 : ToDouble(reader.GetValue(4)),
                GrowthMb = reader.IsDBNull(5) ? 0 : ToDouble(reader.GetValue(5)),
                GrowthWindowMinutes = reader.IsDBNull(6) ? 0 : ToDouble(reader.GetValue(6)),
                VolumeMountPoint = reader.IsDBNull(7) ? null : reader.GetString(7),
                VolumeTotalMb = reader.IsDBNull(8) ? null : ToDouble(reader.GetValue(8)),
                VolumeFreeMb = reader.IsDBNull(9) ? null : ToDouble(reader.GetValue(9)),
                AutoGrowthMb = reader.IsDBNull(10) ? null : ToDouble(reader.GetValue(10)),
                IsPercentGrowth = !reader.IsDBNull(11) && Convert.ToBoolean(reader.GetValue(11)),
                GrowthPct = reader.IsDBNull(12) ? null : ToDouble(reader.GetValue(12)),
                MaxSizeMb = reader.IsDBNull(13) ? null : ToDouble(reader.GetValue(13)),
                /* #3636: a naive-UTC TIMESTAMP read back Kind-Unspecified, stamped Utc because that is what it
                   is. The engine compares one file's stamps only with each other. */
                ObservedAtUtc = reader.IsDBNull(14) ? null : DateTime.SpecifyKind(reader.GetDateTime(14), DateTimeKind.Utc),
            });
        }

        return items;
    }
}
