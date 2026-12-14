/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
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
    /// <summary>The UTC day a row falls in, the bucket that keeps one sample a day.</summary>
    private const string DayBucket = "date_trunc('day', s.collection_time)";

    /// <summary>The filter that picks the files the engine projects: ROWS files (any case) outside tempdb, named exactly as the
    /// engine names it (<see cref="SystemDatabase.IsTempdb"/>), so a user database Tempdb on a case-sensitive instance is read with its
    /// samples. <see cref="OtherFilesSql"/> takes its exact complement, NULLs included.</summary>
    private const string ProjectedFileFilter = "(upper(s.file_type_desc) = 'ROWS' AND s.database_name <> 'tempdb')";

    /// <summary>
    /// The last sample of each UTC day for each data file of one server, over the window the 60-day line needs.
    /// $1 server_id, $2 the window start (exclusive), $3 the as-of instant (inclusive), $4 one database or NULL for every
    /// database. Only ROWS files outside tempdb are read, so log and tempdb history is never sorted. A row with no file
    /// id is the whole-database row an Azure SQL Database sibling had before the collector read each database on its own
    /// connection (<c>AzureSiblingDatabaseSize</c>), not a file, so it is left out. Both bounds on
    /// <c>collection_time</c> let the planner exclude every chunk outside the window.
    ///
    /// <para><c>collection_time</c> is <c>timestamp</c> without a time zone holding UTC, so the day bucket is a UTC day
    /// whatever the session's time zone. Within a day a row with a used size sorts before a row whose used-space probe
    /// failed, so the day keeps its last measured reading. <c>last_seen</c> is the file's newest row in the window, with
    /// or without a used size, and <c>database_latest</c> its database's newest data file row, the latest size collection
    /// of that database. Both come from the same statement as the samples, so they share one snapshot: an Azure SQL
    /// Database size run commits each database on its own under one shared stamp, and a second read could see a stamp
    /// newer than every file it was compared with.</para>
    ///
    /// <para>The <c>newest_*</c> columns are the size and growth settings, file name and volume of the file's newest row in
    /// the window, with or without a used size, so a probe that failed after the day's last measured reading still sets the
    /// file's limits and names the volume whose free space it read (#10630). Rows with the same stamp are ordered by
    /// <c>collection_id</c>, newest first, so the newest row and the day's reading are the same on every read.</para>
    /// </summary>
    public const string FileDailySamplesSql = @"
SELECT DISTINCT ON (s.database_name, s.file_id, " + DayBucket + @")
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
    s.growth_pct,
    MAX(s.collection_time) OVER (PARTITION BY s.database_name, s.file_id) AS last_seen,
    MAX(s.collection_time) OVER (PARTITION BY s.database_name) AS database_latest,
    FIRST_VALUE(s.total_size_mb) OVER newest AS newest_total_size_mb,
    FIRST_VALUE(s.max_size_mb) OVER newest AS newest_max_size_mb,
    FIRST_VALUE(s.volume_free_mb) OVER newest AS newest_volume_free_mb,
    FIRST_VALUE(s.auto_growth_mb) OVER newest AS newest_auto_growth_mb,
    FIRST_VALUE(s.growth_pct) OVER newest AS newest_growth_pct,
    FIRST_VALUE(s.file_name) OVER newest AS newest_file_name,
    FIRST_VALUE(" + VolumeKey.Sql + @") OVER newest AS newest_volume_mount_point
FROM v_database_size_stats AS s
WHERE s.server_id = $1
AND   s.collection_time > $2
AND   s.collection_time <= $3
AND   s.file_id IS NOT NULL
AND   ($4::text IS NULL OR s.database_name = $4)
AND   " + ProjectedFileFilter + @"
WINDOW newest AS (PARTITION BY s.database_name, s.file_id ORDER BY s.collection_time DESC, s.collection_id DESC)
ORDER BY s.database_name, s.file_id, " + DayBucket + @", (s.used_size_mb IS NULL), s.collection_time DESC, s.collection_id DESC";

    /// <summary>The latest row of every other file (log, tempdb, FILESTREAM, full text, a blank type) over the recent
    /// window, so the engine can name them as left out and the tenant read can size a database's log from its allocated
    /// size. $1 server_id, $2 the recent window start (exclusive), $3 the as-of instant (inclusive), $4 one database or
    /// NULL.</summary>
    public const string OtherFilesSql = @"
SELECT DISTINCT ON (s.database_name, s.file_id)
    s.database_name,
    s.file_id,
    s.file_name,
    s.file_type_desc,
    " + VolumeKey.Sql + @" AS volume_mount_point,
    s.collection_time,
    s.total_size_mb
FROM v_database_size_stats AS s
WHERE s.server_id = $1
AND   s.collection_time > $2 AND s.collection_time <= $3
AND   s.file_id IS NOT NULL
AND   ($4::text IS NULL OR s.database_name = $4)
AND   " + ProjectedFileFilter + @" IS NOT TRUE
ORDER BY s.database_name, s.file_id, s.collection_time DESC";

    /// <summary>Each data file's daily samples over the last <see cref="StorageHeadroomProjection.LongLineDays"/> days
    /// up to <paramref name="asOfUtc"/>, for one server or one of its databases, plus every other file seen in the last
    /// <see cref="StorageHeadroomProjection.RecentSampleDays"/> days with no samples and a newest row holding only its
    /// latest stamp and allocated size, for the engine to name, less every file of a database the newest database states
    /// snapshot no longer lists and none of whose rows is newer than it (#10651). A file's name, type and volume are from
    /// its latest row. Files come back in database and file id order, samples oldest first. <paramref name="logger"/> takes
    /// the warning when the snapshot read fails open.</summary>
    public static async Task<List<StorageFileSeries>> GetFileSeriesAsync(
        NpgsqlDataSource dataSource, int serverId, string? databaseName, DateTime asOfUtc, int commandTimeoutSeconds,
        CancellationToken cancellationToken, ILogger? logger = null) =>
        (await ReadFileSeriesAsync(dataSource, serverId, databaseName, asOfUtc, commandTimeoutSeconds, cancellationToken, logger)).Series;

    /// <summary>The files <see cref="GetFileSeriesAsync"/> reads, and the databases the snapshot rule left out (#10651).</summary>
    /// <param name="Series">The files kept, in database and file id order.</param>
    /// <param name="DroppedDatabases">Every database with rows in the windows that the newest database states snapshot no longer
    /// lists and none of whose rows is newer than it, in name order. Empty with no snapshot.</param>
    public sealed record FileSeriesRead(List<StorageFileSeries> Series, IReadOnlyList<string> DroppedDatabases);

    /// <summary><see cref="GetFileSeriesAsync"/> with the databases its snapshot rule left out, so a caller whose series is empty
    /// because of that rule can say so rather than say no rows were collected (#10651). With <paramref name="keepSamplesBeforeDrop"/>
    /// (the saved projection check, #10793) a database the snapshot does not list keeps its files and its samples not newer than the
    /// snapshot, the days before the drop, and loses every sample newer than it. It is still named in
    /// <see cref="FileSeriesRead.DroppedDatabases"/> when the default rule would leave it out.</summary>
    public static async Task<FileSeriesRead> ReadFileSeriesAsync(
        NpgsqlDataSource dataSource, int serverId, string? databaseName, DateTime asOfUtc, int commandTimeoutSeconds,
        CancellationToken cancellationToken, ILogger? logger = null, bool keepSamplesBeforeDrop = false)
    {
        var asOf = DateTime.SpecifyKind(asOfUtc, DateTimeKind.Unspecified);
        var windowStart = asOf.AddDays(-StorageHeadroomProjection.LongLineDays);

        var series = new List<StorageFileSeries>();
        await using (var command = CreateCommand(dataSource, FileDailySamplesSql, serverId, windowStart, asOf, databaseName, commandTimeoutSeconds))
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            string? currentDb = null;
            int currentFile = 0;
            StorageFileSeries? latestMeta = null;
            List<StorageFileSample>? samples = null;
            while (await reader.ReadAsync(cancellationToken))
            {
                var db = reader.IsDBNull(0) ? "" : reader.GetString(0);
                var fileId = reader.GetInt32(1);
                if (samples is null || db != currentDb || fileId != currentFile)
                {
                    if (latestMeta is not null)
                    {
                        series.Add(latestMeta);
                    }
                    samples = new List<StorageFileSample>();
                    currentDb = db;
                    currentFile = fileId;
                }
                /* Rows come oldest first, so the file's type ends as its latest day's. */
                var lastSeen = DateTime.SpecifyKind(reader.GetDateTime(12), DateTimeKind.Utc);
                var file = ReadFile(reader, db, fileId, samples);
                var newestFree = DecimalOrNull(reader, 16);
                latestMeta = file with
                {
                    /* The file's name is its newest row's, and so is its volume when that row read the volume's free space,
                       the free space the engine reads the limit from, so a file that moved names the volume it is judged on. */
                    FileName = reader.IsDBNull(19) ? file.FileName : reader.GetString(19),
                    VolumeMountPoint = newestFree is not null && !reader.IsDBNull(20) ? reader.GetString(20) : file.VolumeMountPoint,
                    LastSeenUtc = lastSeen,
                    DatabaseLatestUtc = DateTime.SpecifyKind(reader.GetDateTime(13), DateTimeKind.Utc),
                    /* #10630: the day bucket keeps a day's last measured reading, so a probe that failed after it the same
                       day is dropped. Its size and growth settings are the file's current ones, and the engine reads the
                       limits from them. */
                    NewestRow = new StorageFileSample(
                        CollectionTimeUtc: lastSeen,
                        UsedSizeMb: null,
                        TotalSizeMb: DecimalOrNull(reader, 14),
                        MaxSizeMb: DecimalOrNull(reader, 15),
                        VolumeFreeMb: newestFree,
                        AutoGrowthMb: DecimalOrNull(reader, 17),
                        GrowthPct: reader.IsDBNull(18) ? null : Convert.ToInt32(reader.GetValue(18), CultureInfo.InvariantCulture)),
                };
                samples.Add(new StorageFileSample(
                    CollectionTimeUtc: DateTime.SpecifyKind(reader.GetDateTime(5), DateTimeKind.Utc),
                    UsedSizeMb: DecimalOrNull(reader, 6),
                    TotalSizeMb: DecimalOrNull(reader, 7),
                    MaxSizeMb: DecimalOrNull(reader, 8),
                    VolumeFreeMb: DecimalOrNull(reader, 9),
                    AutoGrowthMb: DecimalOrNull(reader, 10),
                    GrowthPct: reader.IsDBNull(11) ? null : Convert.ToInt32(reader.GetValue(11), CultureInfo.InvariantCulture)));
            }
            if (latestMeta is not null)
            {
                series.Add(latestMeta);
            }
        }

        var recentStart = asOf.AddDays(-StorageHeadroomProjection.RecentSampleDays);
        await using (var command = CreateCommand(dataSource, OtherFilesSql, serverId, recentStart, asOf, databaseName, commandTimeoutSeconds))
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                var db = reader.IsDBNull(0) ? "" : reader.GetString(0);
                var seen = DateTime.SpecifyKind(reader.GetDateTime(5), DateTimeKind.Utc);
                /* The engine leaves every other file out before it reads a sample or newest row, so the newest row carries only
                   the allocated size the tenant read sizes a log from (#10787). */
                series.Add(ReadFile(reader, db, reader.GetInt32(1), Array.Empty<StorageFileSample>()) with
                {
                    LastSeenUtc = seen,
                    NewestRow = new StorageFileSample(seen, UsedSizeMb: null, TotalSizeMb: DecimalOrNull(reader, 6), MaxSizeMb: null, VolumeFreeMb: null),
                });
            }
        }

        /* #10651: a database the newest database_states snapshot at or before as_of does not list, whose newest file row is not newer
           than that snapshot, was dropped, so none of its files is projected or named. The limits read leaves it out by the same rule
           (CurrentDatabaseScope.DroppedBeforeSnapshot). With no snapshot (none stored, older than its horizon, or an Azure SQL
           Database, where database_states is not collected) every database stays, as in the limits read. */
        var inventory = await CurrentDatabaseScope.ReadSnapshotAsync(dataSource, serverId, asOfUtc: asOf, logger: logger, cancellationToken: cancellationToken);
        var dropped = new List<string>();
        if (inventory is not null)
        {
            var newest = series
                .GroupBy(s => s.DatabaseName, StringComparer.Ordinal)
                .ToDictionary(g => g.Key, g => g.Max(s => s.DatabaseLatestUtc ?? s.LastSeenUtc ?? DateTime.MinValue), StringComparer.Ordinal);
            dropped.AddRange(newest
                .Where(n => CurrentDatabaseScope.DroppedBeforeSnapshot(inventory, SnapshotName(n.Key), n.Value))
                .Select(n => n.Key)
                .OrderBy(n => n, StringComparer.Ordinal));
            // The drop is judged by name against the newest snapshot only, so a database the snapshot lists keeps every sample.
            series = keepSamplesBeforeDrop
                ? series.ConvertAll(s => CurrentDatabaseScope.IsDropped(inventory.Databases, SnapshotName(s.DatabaseName))
                    ? s with { Samples = s.Samples.Where(x => !(x.CollectionTimeUtc > inventory.TakenAt)).ToList() }
                    : s)
                : series.FindAll(s => !CurrentDatabaseScope.DroppedBeforeSnapshot(inventory, SnapshotName(s.DatabaseName), newest[s.DatabaseName]));
        }

        return new(series
            .OrderBy(s => s.DatabaseName, StringComparer.Ordinal)
            .ThenBy(s => s.FileId)
            .ToList(), dropped);
    }

    /// <summary>Reads the series and projects it: the storage headroom for one server or one database. A file missing
    /// from its own database's latest size collection is left out. <paramref name="logger"/> takes the warning when the
    /// database states snapshot read fails open.</summary>
    public static async Task<StorageHeadroomResult> ProjectAsync(
        NpgsqlDataSource dataSource, int serverId, string? databaseName, DateTime asOfUtc, int lookaheadDays,
        decimal dataMultiplier, int commandTimeoutSeconds, CancellationToken cancellationToken, ILogger? logger = null)
    {
        var series = await GetFileSeriesAsync(dataSource, serverId, databaseName, asOfUtc, commandTimeoutSeconds, cancellationToken, logger);
        return StorageHeadroomProjection.Project(
            series, DateTime.SpecifyKind(asOfUtc, DateTimeKind.Utc), lookaheadDays, dataMultiplier);
    }

    /// <summary>The name the snapshot rule judges a file's database by. A row collected with no database name is read as "" and keeps that
    /// label: no snapshot can list it, so it is never taken for a dropped database (#10793).</summary>
    private static string? SnapshotName(string databaseName) => databaseName.Length == 0 ? null : databaseName;

    private static NpgsqlCommand CreateCommand(
        NpgsqlDataSource dataSource, string sql, int serverId, DateTime windowStart, DateTime asOf, string? databaseName,
        int commandTimeoutSeconds)
    {
        var command = dataSource.CreateCommand(sql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = windowStart });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = asOf });
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)databaseName ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
        return command;
    }

    private static StorageFileSeries ReadFile(NpgsqlDataReader reader, string db, int fileId, IReadOnlyList<StorageFileSample> samples) =>
        new(
            DatabaseName: db,
            FileId: fileId,
            FileName: reader.IsDBNull(2) ? "" : reader.GetString(2),
            FileTypeDesc: reader.IsDBNull(3) ? "" : reader.GetString(3),
            VolumeMountPoint: reader.IsDBNull(4) ? null : reader.GetString(4),
            Samples: samples);

    private static decimal? DecimalOrNull(NpgsqlDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? null : Convert.ToDecimal(reader.GetValue(ordinal), CultureInfo.InvariantCulture);
}
