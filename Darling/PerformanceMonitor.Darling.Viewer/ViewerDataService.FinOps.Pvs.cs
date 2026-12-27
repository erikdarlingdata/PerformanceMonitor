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
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

public sealed partial class ViewerDataService
{
    /// <summary>
    /// Latest ADR persistent version store snapshot, one row per database (#1951). $2 is the saved database filter (a text[],
    /// NULL = every database, #5312), applied after the newest-collection anchor, which stays the server's. Twin of Lite's <c>GetPvsStatsLatestAsync</c>.
    /// </summary>
    public const string PvsStatsLatestSql = @"
SELECT
    database_name,
    is_accelerated_database_recovery_on,
    persistent_version_store_size_mb,
    online_index_version_store_size_mb,
    database_data_size_mb,
    current_aborted_transaction_count,
    oldest_active_transaction_id,
    oldest_aborted_transaction_id,
    aborted_version_cleaner_start_time,
    aborted_version_cleaner_end_time,
    offrow_version_cleaner_start_time,
    offrow_version_cleaner_end_time,
    pvs_off_row_page_skipped_low_water_mark,
    pvs_off_row_page_skipped_min_useful_xts,
    pvs_off_row_page_skipped_oldest_aborted_xdesid,
    collection_time
FROM v_pvs_stats
WHERE server_id = $1
AND   collection_time = (
    SELECT MAX(collection_time)
    FROM v_pvs_stats
    WHERE server_id = $1
)
AND   ($2::text[] IS NULL OR database_name = ANY($2))
ORDER BY persistent_version_store_size_mb DESC NULLS LAST, lower(database_name), database_name";

    /// <summary>
    /// The PVS trend behind the FinOps chart (#1984): every stored point over the window for the top 5 databases by PVS size at the
    /// newest collection. Percent-of-database uses the same row's data file size, as the grid does. Mirrors Lite's <c>GetPvsTrendAsync</c>.
    /// $3 is the saved database filter (a text[], NULL = every database, #5312), and the top five are chosen after it.
    /// </summary>
    public const string PvsTrendSql = @"
WITH top_dbs AS (
    SELECT database_name
    FROM v_pvs_stats
    WHERE server_id = $1
    AND   collection_time = (
        SELECT MAX(collection_time)
        FROM v_pvs_stats
        WHERE server_id = $1
    )
    AND   ($3::text[] IS NULL OR database_name = ANY($3))
    ORDER BY persistent_version_store_size_mb DESC NULLS LAST, lower(database_name), database_name
    LIMIT 5
)
SELECT
    p.database_name,
    p.collection_time,
    p.persistent_version_store_size_mb,
    CASE WHEN p.database_data_size_mb > 0
         THEN p.persistent_version_store_size_mb / p.database_data_size_mb * 100.0
    END AS pct_of_database
FROM v_pvs_stats p
JOIN top_dbs t ON t.database_name = p.database_name
WHERE p.server_id = $1
AND   p.collection_time >= $2
ORDER BY lower(p.database_name), p.database_name, p.collection_time";

    public async Task<List<PvsTrendPoint>> GetPvsTrendAsync(
        int serverId, DateTime sinceUtc, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(PvsTrendSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(sinceUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));

        var items = new List<PvsTrendPoint>();
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            /* #3653: a NULL size is an UNMEASURED point (the collector could not read the version store that
               pass), not an empty one — the same class as the trend rates' fabricated first-point 0 (#3642).
               It is skipped rather than plotted as 0 MB, which would draw a cliff into a series that has none
               and drag the legend's max toward it. Twinned with Lite's reader. */
            if (reader.IsDBNull(2))
            {
                continue;
            }

            items.Add(new PvsTrendPoint(
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.GetDateTime(1),
                Convert.ToDouble(reader.GetValue(2)),
                reader.IsDBNull(3) ? null : Convert.ToDouble(reader.GetValue(3))));
        }

        return items;
    }

    /// <summary>
    /// The latest PVS rows plus the note for a database this node holds only as an availability group secondary copy (#7706,
    /// <see cref="PvsSecondaryNote"/>). The note is built for an empty row set too, which is the case it explains. It is judged at the
    /// snapshot's time and fails open: stale or missing snapshots, a standalone server and Azure SQL Database give no note.
    /// </summary>
    public async Task<(List<PvsStatsRow> Rows, string? SecondaryNote)> GetPvsStatsLatestWithNoteAsync(
        DarlingServer server, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default)
    {
        var serverId = server.ServerId;
        var rows = await GetPvsStatsLatestAsync(serverId, databaseNames, cancellationToken);

        /* The anchor is the snapshot the rows came from. A filter that matched none of the newest snapshot has no row to read it from, so
           the unfiltered newest snapshot supplies it. */
        DateTime? snapshot = rows.Count > 0 ? rows[0].CollectionTime : null;
        if (snapshot is null && databaseNames is { Count: > 0 })
        {
            var all = await GetPvsStatsLatestAsync(serverId, null, cancellationToken);
            if (all.Count > 0)
            {
                snapshot = all[0].CollectionTime;
            }
        }

        /* #7822: the note only for a server whose SQL Server version has a persistent version store, judged from the registry entry the tab
           already holds (the same AppliesTo gate get_pvs_stats uses). Before 2019 no database has a row and the primary has none either. */
        var target = new CollectorTargetInfo
        {
            IsAzureSqlDb = server.EngineEdition == CollectorEngineCapability.AzureSqlDatabaseEngineEdition,
            IsAzureManagedInstance = server.EngineEdition == CollectorEngineCapability.AzureManagedInstanceEngineEdition,
            SqlMajorVersion = server.SqlMajorVersion ?? 0,
        };
        if (!PvsStatsCollector.Instance.AppliesTo(target)) return (rows, null);

        var at = PvsSecondaryNote.ScopeTimeUtc(snapshot);
        var secondary = await PgSecondaryReplicaScope.ReadAsync(_dataSource, serverId, at, withForwarders: false, logger: null, cancellationToken);
        var forwarder = await PgPvsMissingRowReads.ForwarderDatabasesAsync(
            _dataSource, serverId, at, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ViewerReadScope.Effective(cancellationToken));
        return (rows, PvsSecondaryNote.WithoutRow(secondary, rows.Select(r => r.DatabaseName), databaseNames, forwarderDatabases: forwarder));
    }

    public async Task<List<PvsStatsRow>> GetPvsStatsLatestAsync(int serverId, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(PvsStatsLatestSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));

        var items = new List<PvsStatsRow>();
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new PvsStatsRow
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                IsAdrOn = reader.IsDBNull(1) ? null : reader.GetBoolean(1),
                PvsSizeMb = reader.IsDBNull(2) ? null : Convert.ToDecimal(reader.GetValue(2)),
                OnlineIndexVersionStoreMb = reader.IsDBNull(3) ? null : Convert.ToDecimal(reader.GetValue(3)),
                DatabaseDataSizeMb = reader.IsDBNull(4) ? null : Convert.ToDecimal(reader.GetValue(4)),
                AbortedTransactionCount = reader.IsDBNull(5) ? null : Convert.ToInt64(reader.GetValue(5)),
                OldestActiveTransactionId = reader.IsDBNull(6) ? null : Convert.ToInt64(reader.GetValue(6)),
                OldestAbortedTransactionId = reader.IsDBNull(7) ? null : Convert.ToInt64(reader.GetValue(7)),
                AbortedCleanerStartTime = reader.IsDBNull(8) ? null : reader.GetDateTime(8),
                AbortedCleanerEndTime = reader.IsDBNull(9) ? null : reader.GetDateTime(9),
                OffrowCleanerStartTime = reader.IsDBNull(10) ? null : reader.GetDateTime(10),
                OffrowCleanerEndTime = reader.IsDBNull(11) ? null : reader.GetDateTime(11),
                SkippedLowWaterMark = reader.IsDBNull(12) ? null : Convert.ToInt64(reader.GetValue(12)),
                SkippedMinUsefulXts = reader.IsDBNull(13) ? null : Convert.ToInt64(reader.GetValue(13)),
                SkippedOldestAborted = reader.IsDBNull(14) ? null : Convert.ToInt64(reader.GetValue(14)),
                CollectionTime = reader.GetDateTime(15)
            });
        }

        return items;
    }
}

/// <summary>
/// One database's ADR persistent version store state (#1951), the twin of Lite's <c>PvsStatsRow</c> because both grids bind the same
/// paths. Sizes are megabytes converted from the DMV's kilobytes, and PVS sizes are off-row only.
/// </summary>
public sealed class PvsStatsRow
{
    public string DatabaseName { get; set; } = "";
    public bool? IsAdrOn { get; set; }
    public decimal? PvsSizeMb { get; set; }
    public decimal? OnlineIndexVersionStoreMb { get; set; }
    public decimal? DatabaseDataSizeMb { get; set; }
    public long? AbortedTransactionCount { get; set; }
    public long? OldestActiveTransactionId { get; set; }
    public long? OldestAbortedTransactionId { get; set; }
    public DateTime? AbortedCleanerStartTime { get; set; }
    public DateTime? AbortedCleanerEndTime { get; set; }
    public DateTime? OffrowCleanerStartTime { get; set; }
    public DateTime? OffrowCleanerEndTime { get; set; }
    public long? SkippedLowWaterMark { get; set; }
    public long? SkippedMinUsefulXts { get; set; }
    public long? SkippedOldestAborted { get; set; }

    /// <summary>When the snapshot these rows belong to was collected (UTC), the instant a note about it judges the replica roles at (#7706).</summary>
    public DateTime CollectionTime { get; set; }

    public string AdrDisplay => IsAdrOn switch
    {
        true => "On",
        false => "Off",
        null => "-"
    };

    /// <summary>
    /// PVS as a share of the database's online data files. Microsoft's guide treats PVS close to 50% of the database as large.
    /// Guarded because a database with no online data files would divide by zero.
    /// </summary>
    public decimal? PvsPercentOfDatabase =>
        PvsSizeMb.HasValue && DatabaseDataSizeMb > 0
            ? Math.Round(PvsSizeMb.Value * 100m / DatabaseDataSizeMb.Value, 1)
            : null;

    /// <summary>
    /// How far the oldest ABORTED transaction lags the oldest ACTIVE one, in the DMV's sequence numbers. Shown as the gap, not a
    /// verdict: Microsoft documents no thresholds for "much lower" and the scale is workload-specific.
    /// Null unless both ids are non-zero, because zero means "none tracked" and subtracting through it would fake a huge gap.
    /// </summary>
    public long? AbortedTransactionLag =>
        OldestAbortedTransactionId > 0 && OldestActiveTransactionId > 0
            ? OldestActiveTransactionId - OldestAbortedTransactionId
            : null;

    /// <summary>
    /// Cleanup state from the cleaner timestamp pair: a start time with no end time means PVS cleanup is ongoing.
    /// Both cleaners fold into one column.
    /// </summary>
    public string CleanupState
    {
        get
        {
            bool abortedRunning = AbortedCleanerStartTime.HasValue && !AbortedCleanerEndTime.HasValue;
            bool offrowRunning = OffrowCleanerStartTime.HasValue && !OffrowCleanerEndTime.HasValue;

            if (abortedRunning || offrowRunning)
            {
                return "Running";
            }

            if (AbortedCleanerEndTime.HasValue || OffrowCleanerEndTime.HasValue)
            {
                return "Idle";
            }

            return "Never run";
        }
    }

    /// <summary>Most recent completed cleanup across both cleaners; null until one has finished.</summary>
    public DateTime? LastCleanupEnd =>
        AbortedCleanerEndTime.HasValue && OffrowCleanerEndTime.HasValue
            ? (AbortedCleanerEndTime.Value > OffrowCleanerEndTime.Value ? AbortedCleanerEndTime : OffrowCleanerEndTime)
            : AbortedCleanerEndTime ?? OffrowCleanerEndTime;
}

/// <summary>One PVS trend point (#1984 stage 2): a database's off-row PVS size at one collection,
/// with the same %-of-database ratio the grid computes (null when the denominator was zero).</summary>
public sealed record PvsTrendPoint(string DatabaseName, DateTime CollectionTime, double PvsSizeMb, double? PctOfDatabase);
