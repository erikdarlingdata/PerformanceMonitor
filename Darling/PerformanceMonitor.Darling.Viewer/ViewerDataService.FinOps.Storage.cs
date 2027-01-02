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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// FinOps Database Sizes, Storage Growth and Optimization reads, ported from Lite's <c>LocalDataService.FinOps.*</c> storage
/// halves. SQL is <c>public const</c> so tests pin it.
/// <para>#4245: the single-server latest-snapshot reads avoid a correlated <c>collection_time = (SELECT MAX(...))</c>, which
/// plans one subplan per retained chunk on a hypertable. They use
/// <see cref="DarlingFinOpsStorageGrowthReader.GetLatestDatabaseSizeSnapshotAsync"/> (result binds as a literal), and the 7- and
/// 30-day points use <see cref="DarlingFinOpsStorageGrowthReader.GetDatabaseSizeSnapshotNearestAsync"/> (bounded on both sides). A
/// latest read must not have an upper bound, or a collector clock ahead of the reader's hides a snapshot.</para>
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>The windowed half of the at-or-before snapshot probe; lives in <see cref="DarlingFinOpsStorageGrowthReader"/>.</summary>
    public const string DatabaseSizeSnapshotWindowedProbeSql = DarlingFinOpsStorageGrowthReader.DatabaseSizeSnapshotWindowedProbeSql;

    /// <summary>The unbounded fallback half of the at-or-before snapshot probe; lives in <see cref="DarlingFinOpsStorageGrowthReader"/>.</summary>
    public const string DatabaseSizeSnapshotFallbackProbeSql = DarlingFinOpsStorageGrowthReader.DatabaseSizeSnapshotFallbackProbeSql;

    /// <summary>The windowed half of the latest snapshot probe; lives in <see cref="DarlingFinOpsStorageGrowthReader"/>.</summary>
    public const string DatabaseSizeLatestSnapshotWindowedProbeSql = DarlingFinOpsStorageGrowthReader.DatabaseSizeLatestSnapshotWindowedProbeSql;

    /// <summary>The unbounded fallback half of the latest snapshot probe; lives in <see cref="DarlingFinOpsStorageGrowthReader"/>.</summary>
    public const string DatabaseSizeLatestSnapshotFallbackProbeSql = DarlingFinOpsStorageGrowthReader.DatabaseSizeLatestSnapshotFallbackProbeSql;

    /// <summary>Latest database size snapshot per file for one server, biggest files first (a capacity view, so files can
    /// interleave across databases). The <c>total_size_mb DESC</c> lead is display-only: the other callers only <c>Sum</c> the rows.
    /// $1 server_id, $2 collection_time (resolved by <see cref="DarlingFinOpsStorageGrowthReader.GetLatestDatabaseSizeSnapshotAsync"/>, #4245),
    /// $3 the saved database filter (a text[], NULL = every database, #5312).</summary>
    public const string DatabaseSizeLatestSql = @"
SELECT
    database_name,
    file_type_desc,
    file_name,
    total_size_mb,
    used_size_mb,
    " + VolumeKey.Sql + @" AS volume_mount_point,
    volume_total_mb,
    volume_free_mb,
    recovery_model_desc,
    auto_growth_mb,
    is_percent_growth,
    growth_pct,
    vlf_count,
    file_id
FROM v_database_size_stats
WHERE server_id = $1
AND   collection_time = $2
AND   ($3::text[] IS NULL OR database_name = ANY($3))
ORDER BY total_size_mb DESC NULLS LAST, database_name, file_type_desc, file_name";

    /// <summary>The Database Sizes rows for <paramref name="databaseNames"/> (null or empty = every database, #7174), each with its
    /// <see cref="DatabaseSizeRow.MonthlyCostShare"/> as its share of the SERVER's allocated size times the monthly cost. The total comes from
    /// the unfiltered snapshot, because dividing by the filtered total made one picked database cost 100% of the server.
    /// A file with no allocated size takes no share, and a cost of 0 or less leaves every share null. The snapshot is resolved once so both
    /// reads share it. <paramref name="betweenReads"/> is a test seam that runs after the rows are read and before the server total.</summary>
    public async Task<List<DatabaseSizeRow>> GetDatabaseSizeLatestWithCostShareAsync(
        int serverId, IReadOnlyList<string>? databaseNames, decimal monthlyCostUsd, Func<Task>? betweenReads = null,
        CancellationToken cancellationToken = default)
    {
        var snapshotTime = await DarlingFinOpsStorageGrowthReader.GetLatestDatabaseSizeSnapshotAsync(
            _dataSource, serverId, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        if (snapshotTime is null) return new List<DatabaseSizeRow>();

        var rows = await GetDatabaseSizeAtAsync(serverId, snapshotTime.Value, databaseNames, cancellationToken);
        if (betweenReads is not null) await betweenReads();
        if (monthlyCostUsd <= 0m || rows.Count == 0) return rows;

        var serverRows = databaseNames is { Count: > 0 }
            ? await GetDatabaseSizeAtAsync(serverId, snapshotTime.Value, null, cancellationToken)
            : rows;
        var totalMb = DatabaseSizeRow.AllocatedTotalMb(serverRows);
        if (totalMb > 0m)
        {
            foreach (var d in rows)
                d.MonthlyCostShare = d.TotalSizeMb is { } sizeMb ? FinOpsCost.StorageShare(sizeMb, totalMb, monthlyCostUsd) : null;
        }
        return rows;
    }

    public async Task<List<DatabaseSizeRow>> GetDatabaseSizeLatestAsync(int serverId, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default)
    {
        var snapshotTime = await DarlingFinOpsStorageGrowthReader.GetLatestDatabaseSizeSnapshotAsync(
            _dataSource, serverId, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        return snapshotTime is null
            ? new List<DatabaseSizeRow>()
            : await GetDatabaseSizeAtAsync(serverId, snapshotTime.Value, databaseNames, cancellationToken);
    }

    /// <summary>The server's fixed drives that hold no database files (#13309), least free space first.</summary>
    public async Task<List<FixedDriveRow>> GetFixedDrivesAsync(int serverId, CancellationToken cancellationToken = default)
    {
        var token = ViewerReadScope.Effective(cancellationToken);
        await using var connection = await _dataSource.OpenConnectionAsync(token);
        var drives = await FixedDriveReader.ReadNewestAsync(connection, serverId, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, token);
        return drives.Select(d => new FixedDriveRow(d.DrivePath, d.FreeMb, d.CollectionTimeUtc)).ToList();
    }

    private async Task<List<DatabaseSizeRow>> GetDatabaseSizeAtAsync(int serverId, DateTime snapshotTime, IReadOnlyList<string>? databaseNames, CancellationToken cancellationToken)
    {
        var items = new List<DatabaseSizeRow>();
        await using var command = _dataSource.CreateCommand(DatabaseSizeLatestSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = snapshotTime });
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new DatabaseSizeRow
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                FileTypeDesc = reader.IsDBNull(1) ? "" : reader.GetString(1),
                FileName = reader.IsDBNull(2) ? "" : reader.GetString(2),
                /* NULL is the Hyperscale log file (the log service): it stays null, never 0, so the grid shows
                   n/a (log service) instead of a size and the allocated totals leave it out. */
                TotalSizeMb = reader.IsDBNull(3) ? null : Convert.ToDecimal(reader.GetValue(3)),
                UsedSizeMb = reader.IsDBNull(4) ? null : Convert.ToDecimal(reader.GetValue(4)),
                VolumeMountPoint = reader.IsDBNull(5) ? null : reader.GetString(5),
                VolumeTotalMb = reader.IsDBNull(6) ? null : Convert.ToDecimal(reader.GetValue(6)),
                VolumeFreeMb = reader.IsDBNull(7) ? null : Convert.ToDecimal(reader.GetValue(7)),
                RecoveryModel = reader.IsDBNull(8) ? null : reader.GetString(8),
                AutoGrowthMb = reader.IsDBNull(9) ? null : Convert.ToDecimal(reader.GetValue(9)),
                IsPercentGrowth = reader.IsDBNull(10) ? null : reader.GetBoolean(10),
                GrowthPct = reader.IsDBNull(11) ? null : Convert.ToInt32(reader.GetValue(11)),
                VlfCount = reader.IsDBNull(12) ? null : Convert.ToInt32(reader.GetValue(12)),
                /* NULL is the one row another database on an Azure SQL Database server gets: it has no file id. */
                FileId = reader.IsDBNull(13) ? null : Convert.ToInt32(reader.GetValue(13))
            });
        }
        return items;
    }

    /// <summary>Per-database allocated + used space for the Utilization size chart. $1 server_id,
    /// $2 collection_time (resolved by <see cref="DarlingFinOpsStorageGrowthReader.GetLatestDatabaseSizeSnapshotAsync"/> — see #4245 on
    /// the type doc), $3 topN, $4 the saved database filter (#5312, a text[], NULL = every database).</summary>
    public const string DatabaseSizeSummarySql = @"
SELECT
    database_name,
    SUM(total_size_mb) AS total_mb,
    /* Used is summed only over the files whose size counts, so used and allocated stay on one footing: the
       Hyperscale log file (NULL size, the log service) is in neither. */
    SUM(CASE WHEN total_size_mb IS NOT NULL THEN used_size_mb END) AS used_mb
FROM v_database_size_stats
WHERE server_id = $1
AND   collection_time = $2
AND   ($4::text[] IS NULL OR database_name = ANY($4))
GROUP BY database_name
ORDER BY total_mb DESC
LIMIT $3";

    public async Task<List<DatabaseSizeSummaryRow>> GetDatabaseSizeSummaryAsync(int serverId, int topN = 10, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default)
    {
        var items = new List<DatabaseSizeSummaryRow>();
        var snapshotTime = await DarlingFinOpsStorageGrowthReader.GetLatestDatabaseSizeSnapshotAsync(
            _dataSource, serverId, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        if (snapshotTime is null)
        {
            return items;
        }

        await using var command = _dataSource.CreateCommand(DatabaseSizeSummarySql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = snapshotTime.Value });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = topN });
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new DatabaseSizeSummaryRow
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                TotalMb = reader.IsDBNull(1) ? 0m : Convert.ToDecimal(reader.GetValue(1)),
                UsedMb = reader.IsDBNull(2) ? null : Convert.ToDecimal(reader.GetValue(2))
            });
        }
        return items;
    }

    /// <summary>The idle-database read's SQL; lives in <see cref="DarlingFinOpsOptimizationReader"/>.</summary>
    public const string IdleDatabasesSql = DarlingFinOpsOptimizationReader.IdleDatabasesSql;

    public async Task<List<IdleDatabaseRow>> GetIdleDatabasesAsync(int serverId, int daysBack = 7, CancellationToken cancellationToken = default) =>
        (await GetIdleDatabaseReadAsync(serverId, daysBack, cancellationToken)).Rows;

    /// <summary>The Idle Databases grid's read: the rows, and whether query stats cover each of the last 7 UTC days. Without that coverage
    /// there are no rows (a database is idle only when the days were watched), and the grid says why instead of "No idle databases detected".</summary>
    public async Task<(bool Covered, List<IdleDatabaseRow> Rows)> GetIdleDatabaseReadAsync(int serverId, int daysBack = 7, CancellationToken cancellationToken = default)
    {
        var cutoff = DateTime.UtcNow.AddDays(-daysBack);

        var read = await DarlingFinOpsOptimizationReader.GetIdleDatabaseReadAsync(
            _dataSource, serverId, cutoff, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        return (read.Covered, read.Rows.Select(IdleDatabaseRow.From).ToList());
    }

    /// <summary>The tempdb summary's SQL; lives in <see cref="DarlingFinOpsOptimizationReader"/>.</summary>
    public const string TempdbSummarySql = DarlingFinOpsOptimizationReader.TempdbSummarySql;

    public async Task<List<TempdbSummaryRow>> GetTempdbSummaryAsync(int serverId, CancellationToken cancellationToken = default)
    {
        var cutoff = DateTime.UtcNow.AddHours(-24);

        var rows = await DarlingFinOpsOptimizationReader.GetTempdbSummaryAsync(
            _dataSource, serverId, cutoff, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        return rows.Select(TempdbSummaryRow.From).ToList();
    }

    /// <summary>The storage-growth read's SQL; lives in <see cref="DarlingFinOpsStorageGrowthReader"/>.</summary>
    public const string StorageGrowthSql = DarlingFinOpsStorageGrowthReader.StorageGrowthSql;

    /// <summary>
    /// One row per database (the Storage Growth grid, which also feeds the heatmap's database picker).
    /// <paramref name="databaseNames"/> is the saved database filter (#5312), null or empty for every database. Rows are narrowed
    /// after the read by the same exact-name rule as <c>database_name = ANY(filter)</c>, so a NULL database never matches.
    /// </summary>
    public async Task<List<StorageGrowthRow>> GetStorageGrowthAsync(int serverId, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default)
    {
        var rows = await DarlingFinOpsStorageGrowthReader.GetStorageGrowthAsync(
            _dataSource, serverId, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        var mapped = rows.Select(StorageGrowthRow.From);
        if (databaseNames is { Count: > 0 })
        {
            var chosen = new HashSet<string>(databaseNames, StringComparer.Ordinal);
            mapped = mapped.Where(r => chosen.Contains(r.DatabaseName));
        }

        return mapped.ToList();
    }

    /// <summary>The object-growth bounds SQL; lives in <see cref="DarlingFinOpsStorageGrowthReader"/>.</summary>
    public const string ObjectGrowthBoundsSql = DarlingFinOpsStorageGrowthReader.ObjectGrowthBoundsSql;

    /// <summary>The object-growth summary SQL; lives in <see cref="DarlingFinOpsStorageGrowthReader"/>.</summary>
    public const string ObjectGrowthSummarySql = DarlingFinOpsStorageGrowthReader.ObjectGrowthSummarySql;

    /// <summary>The object-growth series SQL; lives in <see cref="DarlingFinOpsStorageGrowthReader"/>.</summary>
    public const string ObjectGrowthSeriesSql = DarlingFinOpsStorageGrowthReader.ObjectGrowthSeriesSql;

    /// <summary>
    /// Object-growth heatmap data for one database (#1138): the ranked top-N summary rows and the long-form daily reserved-MB samples.
    /// Each sample's Day is one calendar day of <paramref name="dayZone"/> (<see cref="DisplayDayZoneAsync"/>), the clock the rest of the page uses.
    /// </summary>
    public async Task<ObjectGrowthHeatmap<ObjectSizeGrowthRow>> GetObjectGrowthHeatmapDataAsync(
        int serverId, string databaseName, TimeZoneInfo dayZone, int daysBack = 30, int topN = ObjectGrowthText.TopObjects, CancellationToken cancellationToken = default)
    {
        var nowUtc = DateTime.UtcNow;
        var windowStart = DateTime.SpecifyKind(nowUtc.AddDays(-daysBack), DateTimeKind.Unspecified);

        var read = await DarlingFinOpsStorageGrowthReader.GetObjectGrowthHeatmapDataAsync(
            _dataSource, serverId, databaseName, windowStart, daysBack, DisplayDays(windowStart, nowUtc, dayZone), topN,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        return new(read.Objects.Select(o => ObjectSizeGrowthRow.From(o, databaseName)).ToList(), read.Samples, read.GrowthFrom, read.GrowthTo, read.ObjectCount);
    }

    /// <summary>The index-detail SQL; lives in <see cref="DarlingFinOpsStorageGrowthReader"/>.</summary>
    public const string ObjectIndexDetailSql = DarlingFinOpsStorageGrowthReader.ObjectIndexDetailSql;

    public async Task<List<IndexUsageRow>> GetObjectIndexDetailAsync(int serverId, string databaseName, string schemaName, string tableName, CancellationToken cancellationToken = default)
    {
        var rows = await DarlingFinOpsStorageGrowthReader.GetObjectIndexDetailAsync(
            _dataSource, serverId, databaseName, schemaName, tableName,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        return rows.Select(IndexUsageRow.From).ToList();
    }

    /// <summary>The index drill's rows and the readable-secondary sentence for their database, null when it is not one here and was not recently (#13735, #13760).
    /// A role that cannot be read keeps the rows and has its own sentence (#13879).</summary>
    public async Task<(List<IndexUsageRow> Rows, string? SecondaryNote)> GetObjectIndexDetailWithNoteAsync(int serverId, string databaseName, string schemaName, string tableName, CancellationToken cancellationToken = default)
    {
        var rows = await GetObjectIndexDetailAsync(serverId, databaseName, schemaName, tableName, cancellationToken);
        var secondary = await ExplainingRead.OrElseAsync(
            ct => DarlingReadableSecondaryDatabases.ReadAsync(
                _dataSource, serverId, rows.Select(r => ((string?)r.DatabaseName, r.CollectionTimeUtc)), ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ct),
            SecondaryCopies.NotKnown,
            ex => ViewerLogger.Warn("FinOps", $"The readable-secondary role could not be read, so the index detail says that it is not known: {ex.Message}"), cancellationToken);
        return (rows, secondary.NoteFor(rows.Select(r => r.DatabaseName)));
    }
}
