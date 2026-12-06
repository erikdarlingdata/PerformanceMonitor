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
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>
/// The store read behind PerfCast's storage projection (#10525). It reads the same <c>v_database_size_stats</c> history
/// the FinOps Storage Growth reads do (<see cref="DarlingFinOpsStorageGrowthReader"/>), per file rather than summed per
/// database, and hands it to the pure <see cref="StorageHeadroomProjection"/> engine. The clock reading is the caller's.
/// </summary>
public static class DarlingPerfCastStorageReader
{
    /// <summary>
    /// The last sample of each UTC day for each database file of one server, over the window the 60-day line needs.
    /// $1 server_id, $2 the window start (exclusive), $3 the as-of instant (inclusive), $4 one database or NULL for every
    /// database. A row with no file id is the whole-database row an Azure SQL Database sibling had before the collector
    /// read each database on its own connection (<c>AzureSiblingDatabaseSize</c>), not a file, so it is left out. Both
    /// bounds on <c>collection_time</c> let the planner exclude every chunk outside the window.
    ///
    /// <para><c>collection_time</c> is <c>timestamp</c> without a time zone holding UTC, so the day bucket is a UTC day
    /// whatever the session's time zone. Within a day a row with a used size sorts before a row whose used-space probe
    /// failed, so the day keeps its last measured reading, and a file that never reports a used size (FILESTREAM, full
    /// text) still comes back for the engine to name.</para>
    /// </summary>
    public const string FileDailySamplesSql = @"
SELECT DISTINCT ON (s.database_name, s.file_id, date_trunc('day', s.collection_time))
    s.database_name,
    s.file_id,
    s.file_name,
    s.file_type_desc,
    " + VolumeKey.Sql + @" AS volume_mount_point,
    s.collection_time,
    s.used_size_mb,
    s.total_size_mb,
    s.max_size_mb,
    s.volume_free_mb,
    s.auto_growth_mb,
    s.growth_pct
FROM v_database_size_stats AS s
WHERE s.server_id = $1
AND   s.collection_time > $2
AND   s.collection_time <= $3
AND   s.file_id IS NOT NULL
AND   ($4::text IS NULL OR s.database_name = $4)
ORDER BY s.database_name, s.file_id, date_trunc('day', s.collection_time), (s.used_size_mb IS NULL), s.collection_time DESC";

    /// <summary>Each file's daily samples over the last <see cref="StorageHeadroomProjection.LongLineDays"/> days up to
    /// <paramref name="asOfUtc"/>, for one server or one of its databases. Files come back in database and file id
    /// order, samples oldest first.</summary>
    public static async Task<List<StorageFileSeries>> GetFileSeriesAsync(
        NpgsqlDataSource dataSource, int serverId, string? databaseName, DateTime asOfUtc, int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        var asOf = DateTime.SpecifyKind(asOfUtc, DateTimeKind.Unspecified);
        var windowStart = asOf.AddDays(-StorageHeadroomProjection.LongLineDays);

        await using var command = dataSource.CreateCommand(FileDailySamplesSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = windowStart });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = asOf });
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)databaseName ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });

        var series = new List<StorageFileSeries>();
        string? currentDb = null;
        int currentFile = 0;
        List<StorageFileSample>? samples = null;

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var db = reader.IsDBNull(0) ? "" : reader.GetString(0);
            var fileId = reader.GetInt32(1);
            if (samples is null || db != currentDb || fileId != currentFile)
            {
                samples = new List<StorageFileSample>();
                series.Add(new StorageFileSeries(
                    DatabaseName: db,
                    FileId: fileId,
                    FileName: reader.IsDBNull(2) ? "" : reader.GetString(2),
                    FileTypeDesc: reader.IsDBNull(3) ? "" : reader.GetString(3),
                    VolumeMountPoint: reader.IsDBNull(4) ? null : reader.GetString(4),
                    Samples: samples));
                currentDb = db;
                currentFile = fileId;
            }
            samples.Add(new StorageFileSample(
                CollectionTimeUtc: DateTime.SpecifyKind(reader.GetDateTime(5), DateTimeKind.Utc),
                UsedSizeMb: DecimalOrNull(reader, 6),
                TotalSizeMb: DecimalOrNull(reader, 7),
                MaxSizeMb: DecimalOrNull(reader, 8),
                VolumeFreeMb: DecimalOrNull(reader, 9),
                AutoGrowthMb: DecimalOrNull(reader, 10),
                GrowthPct: reader.IsDBNull(11) ? null : Convert.ToInt32(reader.GetValue(11), System.Globalization.CultureInfo.InvariantCulture)));
        }
        return series;
    }

    /// <summary>Reads the series and projects them: the storage headroom for one server or one database.</summary>
    public static async Task<StorageHeadroomResult> ProjectAsync(
        NpgsqlDataSource dataSource, int serverId, string? databaseName, DateTime asOfUtc, int lookaheadDays,
        decimal dataMultiplier, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var series = await GetFileSeriesAsync(dataSource, serverId, databaseName, asOfUtc, commandTimeoutSeconds, cancellationToken);
        return StorageHeadroomProjection.Project(series, DateTime.SpecifyKind(asOfUtc, DateTimeKind.Utc), lookaheadDays, dataMultiplier);
    }

    private static decimal? DecimalOrNull(NpgsqlDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? null : Convert.ToDecimal(reader.GetValue(ordinal), System.Globalization.CultureInfo.InvariantCulture);
}
