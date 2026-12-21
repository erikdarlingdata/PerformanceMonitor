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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The ADR persistent version store reads for the MCP/web surface (#2029): the Viewer's <c>ViewerDataService.FinOps.Pvs.cs</c> reads,
/// mirrored service-side as <see cref="DarlingPlanCorrectionReader"/> does. The latest read is the FinOps grid's newest-collection
/// snapshot, one row per database. The trend read is the #2018 chart's window: every stored point for the TOP-5 databases by PVS size
/// at the newest collection, with percent-of-database computed per POINT from the same row's data-file denominator, so no surface
/// tells a different story.
///
/// <para>The four cleaner times are LOCAL wall clock as stored (<c>PvsStatsCollector</c> ships them verbatim off
/// <c>sys.dm_tran_persistent_version_store_stats</c>) while <c>collection_time</c> and the derived <c>as_of</c> are naive UTC, so
/// left raw the payload says the cleaner last ran a whole offset ago (a phantom four-hour stall, on the "ADR cleanup looks stuck"
/// question). The trend read returns only <c>collection_time</c>.</para>
///
/// <para>Converted per row with the server's clock (#4793): <see cref="MapPvsStatsRow"/> converts each time through the server's
/// <see cref="ServerClock"/> (<see cref="DarlingServerClockReader"/>), its time zone where SQL Server reports one, else the newest
/// collected offset. <c>aborted_version_cleaner_*</c> can reach back weeks on a quiet database and cross a daylight saving change,
/// which one subtracted offset puts an hour off.</para>
/// </summary>
internal static class DarlingPvsReader
{
    /// <summary>Latest PVS snapshot, one row per database, biggest version store first, with the four cleaner times as stored (the
    /// server's local clock, converted to naive UTC by <see cref="MapPvsStatsRow"/>). The snapshot self-subquery and the ordering stay
    /// off the cleaner columns, so neither depends on the clock. $1 server_id, $2 database filter (#5244: a text[], NULL = every
    /// database; <see cref="DatabaseFilter.Clause"/>), applied AFTER the newest-collection anchor, which stays the server's.</summary>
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
    collection_time,
    pvs_off_row_page_skipped_low_water_mark,
    pvs_off_row_page_skipped_min_useful_xts,
    pvs_off_row_page_skipped_oldest_aborted_xdesid
FROM v_pvs_stats
WHERE server_id = $1
AND   collection_time = (
    SELECT MAX(collection_time)
    FROM v_pvs_stats
    WHERE server_id = $1
)
AND   ($2::text[] IS NULL OR database_name = ANY($2))
ORDER BY persistent_version_store_size_mb DESC NULLS LAST, lower(database_name), database_name";

    /// <summary>The #2018 trend window for the TOP-5 databases by newest PVS size, per-point
    /// percent-of-database. $1 server_id, $2 window start (naive UTC), $3 database filter (#5244: a text[], NULL = every
    /// database): the top five are the top five of the CHOSEN databases.</summary>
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

    /// <summary>One database's newest PVS snapshot row.</summary>
    public sealed record PvsStatsRow(
        string DatabaseName,
        bool? IsAdrOn,
        double? PvsSizeMb,
        double? OnlineIndexVersionStoreMb,
        double? DatabaseDataSizeMb,
        long? AbortedTransactionCount,
        long? OldestActiveTransactionId,
        long? OldestAbortedTransactionId,
        DateTime? AbortedCleanerStartTimeUtc,
        DateTime? AbortedCleanerEndTimeUtc,
        DateTime? OffrowCleanerStartTimeUtc,
        DateTime? OffrowCleanerEndTimeUtc,
        DateTime CollectionTime,
        long? SkippedLowWaterMark,
        long? SkippedMinUsefulXts,
        long? SkippedOldestAborted);

    /// <summary>One trend point (per database, per collection). <see cref="PvsSizeMb"/> is null for an UNMEASURED collection (#3653):
    /// the DMV reported no size that pass, so it is never coerced to 0, which plotted as a cliff in a series that had none. Lite's
    /// shared reader (<c>LocalDataService.FinOps.Pvs.cs</c>) carries the same nullable (#3666), and this Darling twin keeps its field
    /// name so the cross-SKU payload pins hold.</summary>
    public sealed record PvsTrendPoint(
        string DatabaseName,
        DateTime CollectionTime,
        double? PvsSizeMb,
        double? PctOfDatabase);

    public static Task<List<PvsStatsRow>> GetPvsStatsLatestAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default) =>
        GetPvsStatsLatestAsync(postgres, serverId, DatabaseFilter.All, cancellationToken);

    /// <summary>#5244: <see cref="GetPvsStatsLatestAsync(NpgsqlDataSource,int,CancellationToken)"/> over a SET of databases
    /// (<see cref="DatabaseFilter.All"/> = every database): the chosen databases' rows at the server's newest snapshot.</summary>
    public static async Task<List<PvsStatsRow>> GetPvsStatsLatestAsync(
        NpgsqlDataSource postgres, int serverId, DatabaseFilter databases, CancellationToken cancellationToken = default)
    {
        var rows = new List<PvsStatsRow>();
        var clock = await DarlingServerClockReader.ReadAsync(postgres, serverId, cancellationToken);
        await using var command = postgres.CreateCommand(PvsStatsLatestSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.Add(databases.Parameter());

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(MapPvsStatsRow(reader, clock));
        }

        return rows;
    }

    /// <summary>Maps one row of <see cref="PvsStatsLatestSql"/> (16 columns, in the SELECT's order).</summary>
    internal static PvsStatsRow MapPvsStatsRow(DbDataReader reader, ServerClock clock) =>
        new(
            reader.IsDBNull(0) ? "" : reader.GetString(0),
            reader.IsDBNull(1) ? null : reader.GetBoolean(1),
            reader.IsDBNull(2) ? null : Convert.ToDouble(reader.GetValue(2)),
            reader.IsDBNull(3) ? null : Convert.ToDouble(reader.GetValue(3)),
            reader.IsDBNull(4) ? null : Convert.ToDouble(reader.GetValue(4)),
            reader.IsDBNull(5) ? null : reader.GetInt64(5),
            reader.IsDBNull(6) ? null : reader.GetInt64(6),
            reader.IsDBNull(7) ? null : reader.GetInt64(7),
            DarlingServerClockReader.ToUtc(clock, reader, 8),
            DarlingServerClockReader.ToUtc(clock, reader, 9),
            DarlingServerClockReader.ToUtc(clock, reader, 10),
            DarlingServerClockReader.ToUtc(clock, reader, 11),
            reader.GetDateTime(12),
            reader.IsDBNull(13) ? null : reader.GetInt64(13),
            reader.IsDBNull(14) ? null : reader.GetInt64(14),
            reader.IsDBNull(15) ? null : reader.GetInt64(15));

    public static Task<List<PvsTrendPoint>> GetPvsTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime sinceUtc, CancellationToken cancellationToken = default) =>
        GetPvsTrendAsync(postgres, serverId, sinceUtc, DatabaseFilter.All, cancellationToken);

    /// <summary>#5244: <see cref="GetPvsTrendAsync(NpgsqlDataSource,int,DateTime,CancellationToken)"/> over a SET of databases:
    /// the top five databases by newest PVS size AMONG THE CHOSEN ones (the cap applies after the filter).</summary>
    public static async Task<List<PvsTrendPoint>> GetPvsTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime sinceUtc, DatabaseFilter databases, CancellationToken cancellationToken = default)
    {
        var rows = new List<PvsTrendPoint>();
        await using var command = postgres.CreateCommand(PvsTrendSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(sinceUtc, DateTimeKind.Unspecified));
        command.Parameters.Add(databases.Parameter());

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PvsTrendPoint(
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.GetDateTime(1),
                /* #3653: null stays null. A measured 0 MB is a measurement (the healthy, fully-cleaned state)
                   and travels as 0; an unmeasured pass has no size and must not borrow one. */
                reader.IsDBNull(2) ? null : Convert.ToDouble(reader.GetValue(2)),
                reader.IsDBNull(3) ? null : Convert.ToDouble(reader.GetValue(3))));
        }

        return rows;
    }
}
