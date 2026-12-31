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
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    // ============================================
    // FinOps — Object/Index stats (sizes+growth, usage, locking).
    // Reads index_object_stats (hot DuckDB), or v_index_object_stats (hot UNION archived parquet).
    // ============================================

    /// <summary>
    /// Per-table size and growth: the latest snapshot beside those nearest 7 and 30 days before it
    /// (<see cref="GrowthBaselineCtes"/>) and the earliest, projected RAW (#3541). Growth is derived on
    /// <see cref="ObjectSizeGrowthBaselineRow"/>, which can refuse: a <c>COALESCE</c> fallback would label nearer growth as
    /// 30-day growth and report 0 for a new table. Twin: Darling's <c>DarlingObjectStatsReader.ObjectSizeGrowthSql</c>.
    /// <para>#5244: <paramref name="databaseNames"/> (null or empty = all) filters the snapshot CTEs, NOT <c>boundaries</c>,
    /// so filtered and unfiltered calls use the same snapshots. <paramref name="topN"/> applies after the filter.</para>
    /// </summary>
    public async Task<List<ObjectSizeGrowthBaselineRow>> GetObjectSizeGrowthAsync(
        int serverId, int topN = 100, IReadOnlyList<string>? databaseNames = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        var dbClause = BuildDbInClause(databaseNames, "database_name", 2, out var dbValues);

        command.CommandText = $@"
WITH {GrowthBaselineCtes("v_index_object_stats")},
boundaries AS (
    SELECT
        MAX(t) AS latest_time,
        MIN(t) AS earliest_time,
        CAST(MAX(t) AS DATE) - CAST(MIN(t) AS DATE) AS days_of_data,
        (SELECT t FROM base_7d) AS snapshot_7d_time,
        (SELECT t FROM base_30d) AS snapshot_30d_time
    FROM snaps
),
latest AS (
    SELECT database_name, schema_name, table_name,
        SUM(reserved_mb) AS current_reserved_mb,
        SUM(used_mb) AS current_used_mb,
        MAX(total_rows) AS total_rows,
        COUNT(*) AS index_count
    FROM v_index_object_stats
    WHERE server_id = $1 AND collection_time = (SELECT latest_time FROM boundaries){dbClause}
    AND   LEFT(table_name, 1) IS DISTINCT FROM '#'
    GROUP BY database_name, schema_name, table_name
),
past_7d AS (
    SELECT database_name, schema_name, table_name, SUM(reserved_mb) AS reserved_mb
    FROM v_index_object_stats
    WHERE server_id = $1 AND collection_time = (SELECT snapshot_7d_time FROM boundaries){dbClause}
    GROUP BY database_name, schema_name, table_name
),
past_30d AS (
    SELECT database_name, schema_name, table_name, SUM(reserved_mb) AS reserved_mb
    FROM v_index_object_stats
    WHERE server_id = $1 AND collection_time = (SELECT snapshot_30d_time FROM boundaries){dbClause}
    GROUP BY database_name, schema_name, table_name
),
oldest AS (
    SELECT database_name, schema_name, table_name, SUM(reserved_mb) AS reserved_mb
    FROM v_index_object_stats
    WHERE server_id = $1 AND collection_time = (SELECT earliest_time FROM boundaries){dbClause}
    GROUP BY database_name, schema_name, table_name
)
SELECT
    l.database_name,
    l.schema_name,
    l.table_name,
    l.current_reserved_mb,
    l.current_used_mb,
    l.total_rows,
    l.index_count,
    p7.reserved_mb AS reserved_mb_7d_ago,
    p30.reserved_mb AS reserved_mb_30d_ago,
    o.reserved_mb AS reserved_mb_oldest,
    b.snapshot_7d_time,
    b.snapshot_30d_time,
    b.earliest_time,
    b.latest_time,
    b.days_of_data
FROM latest l
CROSS JOIN boundaries b
LEFT JOIN past_7d p7 ON p7.database_name = l.database_name AND p7.schema_name = l.schema_name AND p7.table_name = l.table_name
LEFT JOIN past_30d p30 ON p30.database_name = l.database_name AND p30.schema_name = l.schema_name AND p30.table_name = l.table_name
LEFT JOIN oldest o ON o.database_name = l.database_name AND o.schema_name = l.schema_name AND o.table_name = l.table_name
ORDER BY l.current_reserved_mb DESC NULLS LAST, l.database_name, l.schema_name, l.table_name
LIMIT {topN}";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });

        var items = new List<ObjectSizeGrowthBaselineRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new ObjectSizeGrowthBaselineRow
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                SchemaName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                TableName = reader.IsDBNull(2) ? "" : reader.GetString(2),
                /* #5633 item 15: a table with no measured size stays null, never 0. */
                CurrentReservedMb = reader.IsDBNull(3) ? null : Convert.ToDecimal(reader.GetValue(3)),
                CurrentUsedMb = reader.IsDBNull(4) ? null : Convert.ToDecimal(reader.GetValue(4)),
                TotalRows = reader.IsDBNull(5) ? 0L : Convert.ToInt64(reader.GetValue(5)),
                IndexCount = reader.IsDBNull(6) ? 0 : Convert.ToInt32(reader.GetValue(6)),
                /* The baselines stay NULL when the store has none — a missing baseline is not a 0 baseline. */
                ReservedMb7dAgo = reader.IsDBNull(7) ? null : Convert.ToDecimal(reader.GetValue(7)),
                ReservedMb30dAgo = reader.IsDBNull(8) ? null : Convert.ToDecimal(reader.GetValue(8)),
                ReservedMbOldest = reader.IsDBNull(9) ? null : Convert.ToDecimal(reader.GetValue(9)),
                Snapshot7dTime = reader.IsDBNull(10) ? null : reader.GetDateTime(10),
                Snapshot30dTime = reader.IsDBNull(11) ? null : reader.GetDateTime(11),
                EarliestSnapshotTime = reader.GetDateTime(12),
                LatestSnapshotTime = reader.GetDateTime(13),
                DaysOfData = Convert.ToInt32(reader.GetValue(14)),
            });
        }
        return items;
    }

    /// <summary>Per-index usage from the latest snapshot for a server, surfacing unused and write-only indexes. <paramref name="databaseName"/>
    /// null means every database. Mirrors Darling's <c>DarlingObjectStatsReader.GetIndexUsageAsync</c> (#2636), with the optional filter as
    /// literal SQL like <see cref="GetIndexLockingAsync"/> for DuckDB's parameter typing.</summary>
    public async Task<List<IndexUsageRow>> GetIndexUsageAsync(int serverId, int topN = 200, string? databaseName = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var dbFilter = databaseName == null ? "" : " AND database_name = $2";
        /* #7216: the newest-snapshot lookup has no time bound, so through the v_ view it read every archived row of index_object_stats.
           The hot table holds the newest snapshot of any server still being collected; the view is read only for a server with no
           hot row (collection stopped and archival moved every row out), which still shows the last values it had. */
        var indexRelation = await HotTableHasServerAsync(connection, "index_object_stats", serverId) ? "index_object_stats" : "v_index_object_stats";

        command.CommandText = $@"
SELECT
    database_name,
    schema_name,
    table_name,
    index_name,
    index_type_desc,
    index_id,
    reserved_mb,
    total_rows,
    COALESCE(user_seeks, 0) AS user_seeks,
    COALESCE(user_scans, 0) AS user_scans,
    COALESCE(user_lookups, 0) AS user_lookups,
    COALESCE(user_seeks, 0) + COALESCE(user_scans, 0) + COALESCE(user_lookups, 0) AS total_reads,
    COALESCE(user_updates, 0) AS user_updates,
    GREATEST(last_user_seek, last_user_scan, last_user_lookup, last_user_update) AS last_user_access,
    CASE
        /* #5633 item 16: a heap or a clustered index IS the table, not a drop candidate: with no reads it is
           'Table not read' whatever its update count, and with reads it falls through to 'Active'. */
        WHEN (index_type_desc = 'HEAP' OR index_type_desc LIKE 'CLUSTERED%')
             AND COALESCE(user_seeks, 0) + COALESCE(user_scans, 0) + COALESCE(user_lookups, 0) = 0 THEN 'Table not read'
        WHEN COALESCE(user_seeks, 0) + COALESCE(user_scans, 0) + COALESCE(user_lookups, 0) = 0
             AND COALESCE(user_updates, 0) = 0 THEN 'Unused'
        WHEN COALESCE(user_seeks, 0) + COALESCE(user_scans, 0) + COALESCE(user_lookups, 0) = 0
             AND COALESCE(user_updates, 0) > 0 THEN 'Write-only'
        ELSE 'Active'
    END AS classification,
    collection_time
FROM {indexRelation}
WHERE server_id = $1
AND   collection_time = (SELECT MAX(collection_time) FROM {indexRelation} WHERE server_id = $1){dbFilter}
ORDER BY
    CASE WHEN COALESCE(user_seeks, 0) + COALESCE(user_scans, 0) + COALESCE(user_lookups, 0) = 0
         AND index_type_desc IS DISTINCT FROM 'HEAP' AND COALESCE(index_type_desc, '') NOT LIKE 'CLUSTERED%' THEN 0 ELSE 1 END,
    reserved_mb DESC NULLS LAST,
    database_name,
    schema_name,
    table_name,
    index_name NULLS LAST
LIMIT {topN}";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        if (databaseName != null)
            command.Parameters.Add(new DuckDBParameter { Value = databaseName });

        var items = new List<IndexUsageRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new IndexUsageRow
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                SchemaName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                TableName = reader.IsDBNull(2) ? "" : reader.GetString(2),
                IndexName = reader.IsDBNull(3) ? "(heap)" : reader.GetString(3),
                IndexTypeDesc = reader.IsDBNull(4) ? "" : reader.GetString(4),
                IndexId = reader.IsDBNull(5) ? 0 : Convert.ToInt32(reader.GetValue(5)),
                ReservedMb = reader.IsDBNull(6) ? 0m : Convert.ToDecimal(reader.GetValue(6)),
                TotalRows = reader.IsDBNull(7) ? 0L : Convert.ToInt64(reader.GetValue(7)),
                UserSeeks = reader.IsDBNull(8) ? 0L : Convert.ToInt64(reader.GetValue(8)),
                UserScans = reader.IsDBNull(9) ? 0L : Convert.ToInt64(reader.GetValue(9)),
                UserLookups = reader.IsDBNull(10) ? 0L : Convert.ToInt64(reader.GetValue(10)),
                TotalReads = reader.IsDBNull(11) ? 0L : Convert.ToInt64(reader.GetValue(11)),
                UserUpdates = reader.IsDBNull(12) ? 0L : Convert.ToInt64(reader.GetValue(12)),
                LastUserAccess = reader.IsDBNull(13) ? null : reader.GetDateTime(13),
                Classification = reader.IsDBNull(14) ? "" : reader.GetString(14),
                CollectionTime = reader.GetDateTime(15)
            });
        }
        return items;
    }

    /// <summary>How many index rows the same server and database filter match at the latest snapshot, ignoring the cap (#2636), so
    /// <c>get_index_usage</c> can report <c>matching_index_count</c> and <c>truncated</c>. A separate query because a count over the LIMITed
    /// rows counts the page.</summary>
    public async Task<long> GetIndexUsageMatchCountAsync(int serverId, string? databaseName = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var dbFilter = databaseName == null ? "" : " AND database_name = $2";
        /* #7216: the newest-snapshot lookup has no time bound, so through the v_ view it read every archived row of index_object_stats.
           The hot table holds the newest snapshot of any server still being collected; the view is read only for a server with no
           hot row (collection stopped and archival moved every row out), which still shows the last values it had. */
        var indexRelation = await HotTableHasServerAsync(connection, "index_object_stats", serverId) ? "index_object_stats" : "v_index_object_stats";

        command.CommandText = $@"
SELECT count(*)
FROM {indexRelation}
WHERE server_id = $1
AND   collection_time = (SELECT MAX(collection_time) FROM {indexRelation} WHERE server_id = $1){dbFilter}";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        if (databaseName != null)
            command.Parameters.Add(new DuckDBParameter { Value = databaseName });

        return Convert.ToInt64(await command.ExecuteScalarAsync());
    }

    /// <summary>The server's newest capture in <paramref name="table"/> (one database's with <paramref name="databaseName"/>) and the
    /// relation to read it from: the live table when it has one, else the archive view (#13973). Null when neither has one. Archival moves
    /// only older rows out. The caller gives the time to its statement as a value, so DuckDB skips the row data of archive files outside it.</summary>
    private static async Task<(string Relation, DateTime? Newest)> NewestCaptureAsync(
        LockedConnection connection, string table, string timeColumn, int serverId, string? databaseName = null)
    {
        async Task<DateTime?> MaxAsync(string relation)
        {
            using var command = connection.CreateCommand();
            command.CommandText = $"SELECT MAX({timeColumn}) FROM {relation} WHERE server_id = $1"
                + (databaseName == null ? "" : " AND database_name = $2");
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            if (databaseName != null)
                command.Parameters.Add(new DuckDBParameter { Value = databaseName });
            return await command.ExecuteScalarAsync() is DateTime newest ? newest : null;
        }

        if (await MaxAsync(table) is DateTime live) return (table, live);
        var view = "v_" + table;
        return (view, await MaxAsync(view));
    }

    /// <summary>
    /// Per-index lock and latch contention at the server's latest snapshot, top objects by wait. Cumulative, no delta (#1138).
    /// <para>#3876: "latest" is the server's, never per <c>database_name</c>, or a renamed database's old name lives on.
    /// One run stamps every database with one <c>collection_time</c>, so the anchor matches <see cref="GetIndexUsageAsync"/>.</para>
    /// <para>#3880: <c>collection_time</c> is projected on the row statement for <c>captured_at</c>. Never read a second
    /// <c>MAX(collection_time)</c> for it: that can resolve to the next capture.</para>
    /// <para>#5312: <paramref name="databaseNames"/> ANDs with <paramref name="databaseName"/>. Null or empty = no filter.</para>
    /// </summary>
    public async Task<List<IndexLockingRow>> GetIndexLockingAsync(int serverId, int topN = 200, string? databaseName = null, IReadOnlyList<string>? databaseNames = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        // Build the optional DB filter as literal SQL so a NULL parameter never has to be typed by DuckDB.
        var dbFilter = databaseName == null ? "" : " AND ios.database_name = $2";
        /* #5312: the saved filter's list follows the box's parameter, so it starts at $3 when the box is set, else $2. */
        dbFilter += BuildDbInClause(databaseNames, "ios.database_name", databaseName == null ? 2 : 3, out var filterValues);

        var (relation, newest) = await NewestCaptureAsync(connection, "index_object_stats", "collection_time", serverId);
        if (newest is not DateTime capture) return new List<IndexLockingRow>();
        var captureParameter = 2 + (databaseName == null ? 0 : 1) + filterValues.Count;

        /* #5372 L1: the ORDER BY ends in a total order (promotions, then the four-part name, as get_index_usage does), so
           two runs over a set that ties at the cap return the same rows; the rows listed only for a lock promotion all
           sum to 0 and tie. */

        command.CommandText = $@"
SELECT
    ios.collection_time,
    ios.database_name,
    ios.schema_name,
    ios.table_name,
    ios.index_name,
    ios.index_type_desc,
    ios.reserved_mb,
    ios.total_rows,
    COALESCE(ios.row_lock_count, 0) AS row_lock_count,
    COALESCE(ios.row_lock_wait_count, 0) AS row_lock_wait_count,
    COALESCE(ios.row_lock_wait_in_ms, 0) AS row_lock_wait_in_ms,
    COALESCE(ios.page_lock_count, 0) AS page_lock_count,
    COALESCE(ios.page_lock_wait_count, 0) AS page_lock_wait_count,
    COALESCE(ios.page_lock_wait_in_ms, 0) AS page_lock_wait_in_ms,
    COALESCE(ios.index_lock_promotion_count, 0) AS index_lock_promotion_count,
    COALESCE(ios.page_latch_wait_in_ms, 0) AS page_latch_wait_in_ms,
    COALESCE(ios.page_io_latch_wait_in_ms, 0) AS page_io_latch_wait_in_ms,
    COALESCE(ios.page_latch_wait_count, 0) AS page_latch_wait_count,
    COALESCE(ios.page_io_latch_wait_count, 0) AS page_io_latch_wait_count
FROM {relation} ios
WHERE ios.server_id = $1
AND   ios.collection_time = ${captureParameter}{dbFilter}
AND (
    COALESCE(ios.row_lock_wait_in_ms, 0) > 0
    OR COALESCE(ios.page_lock_wait_in_ms, 0) > 0
    OR COALESCE(ios.page_latch_wait_in_ms, 0) > 0
    OR COALESCE(ios.page_io_latch_wait_in_ms, 0) > 0
    OR COALESCE(ios.index_lock_promotion_count, 0) > 0
)
ORDER BY
    COALESCE(ios.row_lock_wait_in_ms, 0) + COALESCE(ios.page_lock_wait_in_ms, 0)
    + COALESCE(ios.page_latch_wait_in_ms, 0) + COALESCE(ios.page_io_latch_wait_in_ms, 0) DESC,
    COALESCE(ios.index_lock_promotion_count, 0) DESC,
    ios.database_name, ios.schema_name, ios.table_name, ios.index_name NULLS LAST
LIMIT {topN}";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        if (databaseName != null)
            command.Parameters.Add(new DuckDBParameter { Value = databaseName });
        foreach (var db in filterValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        command.Parameters.Add(new DuckDBParameter { Value = capture });

        var items = new List<IndexLockingRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new IndexLockingRow
            {
                /* #3880: ordinal 0 is the read's own anchor column, the snapshot's stamp. */
                CollectionTime = reader.GetDateTime(0),
                DatabaseName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                SchemaName = reader.IsDBNull(2) ? "" : reader.GetString(2),
                TableName = reader.IsDBNull(3) ? "" : reader.GetString(3),
                IndexName = reader.IsDBNull(4) ? "(heap)" : reader.GetString(4),
                IndexTypeDesc = reader.IsDBNull(5) ? "" : reader.GetString(5),
                ReservedMb = reader.IsDBNull(6) ? 0m : Convert.ToDecimal(reader.GetValue(6)),
                TotalRows = reader.IsDBNull(7) ? 0L : Convert.ToInt64(reader.GetValue(7)),
                RowLockCount = reader.IsDBNull(8) ? 0L : Convert.ToInt64(reader.GetValue(8)),
                RowLockWaitCount = reader.IsDBNull(9) ? 0L : Convert.ToInt64(reader.GetValue(9)),
                RowLockWaitInMs = reader.IsDBNull(10) ? 0L : Convert.ToInt64(reader.GetValue(10)),
                PageLockCount = reader.IsDBNull(11) ? 0L : Convert.ToInt64(reader.GetValue(11)),
                PageLockWaitCount = reader.IsDBNull(12) ? 0L : Convert.ToInt64(reader.GetValue(12)),
                PageLockWaitInMs = reader.IsDBNull(13) ? 0L : Convert.ToInt64(reader.GetValue(13)),
                IndexLockPromotionCount = reader.IsDBNull(14) ? 0L : Convert.ToInt64(reader.GetValue(14)),
                PageLatchWaitInMs = reader.IsDBNull(15) ? 0L : Convert.ToInt64(reader.GetValue(15)),
                PageIoLatchWaitInMs = reader.IsDBNull(16) ? 0L : Convert.ToInt64(reader.GetValue(16)),
                PageLatchWaitCount = reader.IsDBNull(17) ? 0L : Convert.ToInt64(reader.GetValue(17)),
                PageIoLatchWaitCount = reader.IsDBNull(18) ? 0L : Convert.ToInt64(reader.GetValue(18))
            });
        }
        return items;
    }

    /// <summary>
    /// The shared optimized-locking note when any database's newest stored <c>is_optimized_locking_on</c> is true;
    /// null otherwise (false and unknown both show no note).
    /// </summary>
    public async Task<string?> GetOptimizedLockingNoteAsync(int serverId, string? databaseName = null, IReadOnlyList<string>? databaseNames = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        /* #5372 M2: with a database chosen only that database's flag counts, so the note never warns about a database
           the page does not show (Darling's twin does the same). The anchor stays the server's newest capture. Literal
           SQL, the way GetIndexLockingAsync builds its filter, so a NULL parameter is never typed. */
        var dbFilter = databaseName == null ? "" : " AND database_name = $2";
        /* #5312: the saved database filter narrows the flags too, so the note never warns about a database the grid hides. */
        dbFilter += BuildDbInClause(databaseNames, "database_name", databaseName == null ? 2 : 3, out var filterValues);

        var (relation, newest) = await NewestCaptureAsync(connection, "database_config", "capture_time", serverId);
        if (newest is not DateTime capture) return null;
        var captureParameter = 2 + (databaseName == null ? 0 : 1) + filterValues.Count;

        command.CommandText = $@"
SELECT is_optimized_locking_on
FROM {relation}
WHERE server_id = $1
AND   capture_time = ${captureParameter}{dbFilter}";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        if (databaseName != null)
            command.Parameters.Add(new DuckDBParameter { Value = databaseName });
        foreach (var db in filterValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        command.Parameters.Add(new DuckDBParameter { Value = capture });

        var flags = new List<bool?>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
            flags.Add(reader.IsDBNull(0) ? null : reader.GetBoolean(0));
        return OptimizedLockingNote.For(flags);
    }

    /// <summary>Distinct databases with any lock/latch contention at the server's latest snapshot, the source for the Locking grid's database
    /// selector (#1138 §3B). Anchored on the same server-latest capture as <see cref="GetIndexLockingAsync"/> (#3876), so the selector and the
    /// grid agree on which databases exist.</summary>
    public async Task<List<string>> GetIndexLockingDatabasesAsync(int serverId, IReadOnlyList<string>? databaseNames = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        /* #5312: only databases inside the saved filter are offered, so the box cannot pick a database the filter hides. */
        var dbClause = BuildDbInClause(databaseNames, "ios.database_name", 2, out var dbValues);
        var (relation, newest) = await NewestCaptureAsync(connection, "index_object_stats", "collection_time", serverId);
        if (newest is not DateTime capture) return new List<string>();
        command.CommandText = $@"
SELECT * FROM (
SELECT DISTINCT ios.database_name
FROM {relation} ios
WHERE ios.server_id = $1
AND   ios.collection_time = ${2 + dbValues.Count}{dbClause}
AND (
    COALESCE(ios.row_lock_wait_in_ms, 0) > 0
    OR COALESCE(ios.page_lock_wait_in_ms, 0) > 0
    OR COALESCE(ios.page_latch_wait_in_ms, 0) > 0
    OR COALESCE(ios.page_io_latch_wait_in_ms, 0) > 0
    OR COALESCE(ios.index_lock_promotion_count, 0) > 0
)
) AS d
ORDER BY lower(database_name), database_name";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        command.Parameters.Add(new DuckDBParameter { Value = capture });

        var items = new List<string>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            if (!reader.IsDBNull(0)) items.Add(reader.GetString(0));
        }
        return items;
    }

    // ============================================
    // #1138 — Object-growth heatmap drill (per-DB)
    // ============================================

    /// <summary>
    /// The object-growth heatmap drill (#1138): top-N objects in one database by reserved-MB growth, then size, and the daily series
    /// for those only. A day shows its last snapshot, so a table missing from that one has no value that day (#13332). Days are counted in <paramref name="dayZone"/> (<see cref="DisplayDays"/>, UTC when null) so the
    /// columns match the page's clock. The growth runs from the snapshot nearest <paramref name="daysBack"/> days before the database's newest
    /// one, which can lie before the first day, or from the earliest inside the window when none is within reach.
    /// </summary>
    public async Task<ObjectGrowthHeatmap<ObjectSizeGrowthRow>> GetObjectGrowthHeatmapDataAsync(
        int serverId, string databaseName, int daysBack = 30, int topN = ObjectGrowthText.TopObjects, TimeZoneInfo? dayZone = null)
    {
        using var connection = await OpenConnectionAsync();

        var nowUtc = DateTime.UtcNow;
        var windowStart = nowUtc.AddDays(-daysBack);

        var objects = new List<ObjectSizeGrowthRow>();
        var samples = new List<FinOpsObjectDaySample>();
        var objectCount = 0;

        /* One row per snapshot and table. Each use of the view opens every archive file again (#13831), so one read covers the window and
           the baseline of a database collected in the last day. Only a database whose newest snapshot is older needs a second one. */
        async Task LoadSnapshotsAsync(string into, DateTime from, DateTime? before)
        {
            using var snapshotsCommand = connection.CreateCommand();
            snapshotsCommand.CommandText = into + @"
SELECT collection_time, schema_name, table_name,
    SUM(reserved_mb) AS reserved_mb,
    SUM(used_mb) AS used_mb,
    MAX(total_rows) AS total_rows,
    COUNT(*) AS index_count
FROM v_index_object_stats
WHERE server_id = $1 AND database_name = $2 AND collection_time >= $3" + (before is null ? "" : " AND collection_time < $4") + @"
GROUP BY collection_time, schema_name, table_name";
            snapshotsCommand.Parameters.Add(new DuckDBParameter { Value = serverId });
            snapshotsCommand.Parameters.Add(new DuckDBParameter { Value = databaseName });
            snapshotsCommand.Parameters.Add(new DuckDBParameter { Value = from });
            if (before is DateTime end) snapshotsCommand.Parameters.Add(new DuckDBParameter { Value = end });
            await snapshotsCommand.ExecuteNonQueryAsync();
        }

        var loadedFrom = windowStart - GrowthBaselineReach.SearchTolerance - GrowthBaselineReach.SearchTolerance;
        await LoadSnapshotsAsync("CREATE OR REPLACE TEMP TABLE object_growth_snapshots AS", loadedFrom, null);

        /* The days table runs through the newest snapshot, because the collector can stamp one after this read took its clock.
           A trailing day with no sample adds no column. */
        DateTime? latestTime = null;
        DateTime? earliestTime = null;
        using (var boundsCommand = connection.CreateCommand())
        {
            boundsCommand.CommandText = "SELECT MAX(collection_time), MIN(collection_time) FROM object_growth_snapshots WHERE collection_time >= $1";
            boundsCommand.Parameters.Add(new DuckDBParameter { Value = windowStart });
            using var reader = await boundsCommand.ExecuteReaderAsync();
            if (await reader.ReadAsync() && !reader.IsDBNull(0))
            {
                latestTime = reader.GetDateTime(0);
                earliestTime = reader.GetDateTime(1);
            }
        }

        /* No row in the window: both reads below would match nothing. */
        if (latestTime is not DateTime newest || earliestTime is not DateTime baseline)
        {
            return new(objects, samples, null, null, objectCount);
        }

        /* The rule of the table sizes read: the snapshot nearest the mark, the later one on a tie. */
        var mark = newest.AddDays(-daysBack);
        var oldestBaseline = mark - GrowthBaselineReach.SearchTolerance;
        if (oldestBaseline < loadedFrom) await LoadSnapshotsAsync("INSERT INTO object_growth_snapshots", oldestBaseline, loadedFrom);

        using (var baselineCommand = connection.CreateCommand())
        {
            baselineCommand.CommandText = @"
SELECT collection_time
FROM object_growth_snapshots
WHERE collection_time >= $2 AND collection_time <= $3 AND collection_time < $4
ORDER BY abs(epoch_us(collection_time) - epoch_us($1::TIMESTAMP)), collection_time DESC
LIMIT 1";
            baselineCommand.Parameters.Add(new DuckDBParameter { Value = mark });
            baselineCommand.Parameters.Add(new DuckDBParameter { Value = oldestBaseline });
            baselineCommand.Parameters.Add(new DuckDBParameter { Value = mark + GrowthBaselineReach.SearchTolerance });
            baselineCommand.Parameters.Add(new DuckDBParameter { Value = newest });
            if (await baselineCommand.ExecuteScalarAsync() is DateTime nearest) baseline = nearest;
        }

        DateTime? growthFrom = baseline == newest ? null : baseline;
        var daysEnd = newest > nowUtc ? newest : nowUtc;

        // Query 1 — ranked top-N summary (drives the companion grid).
        using (var command = connection.CreateCommand())
        {
            command.CommandText = $@"
WITH latest AS (
    SELECT schema_name, table_name, reserved_mb AS cur_reserved_mb, used_mb AS cur_used_mb, total_rows AS cur_rows, index_count
    FROM object_growth_snapshots
    WHERE collection_time = $1
),
earliest AS (
    SELECT schema_name, table_name, reserved_mb AS e_reserved_mb
    FROM object_growth_snapshots
    WHERE collection_time = $2
)
SELECT
    l.schema_name,
    l.table_name,
    l.cur_reserved_mb,
    l.cur_used_mb,
    l.cur_rows,
    l.index_count,
    CASE
        WHEN $1 = $2 THEN NULL
        ELSE l.cur_reserved_mb - COALESCE(e.e_reserved_mb, 0)
    END AS growth_mb,
    COUNT(*) OVER () AS object_count
FROM latest l
LEFT JOIN earliest e ON e.schema_name = l.schema_name AND e.table_name = l.table_name
ORDER BY growth_mb DESC NULLS LAST, l.cur_reserved_mb DESC NULLS LAST, l.schema_name, l.table_name
LIMIT {topN}";
            command.Parameters.Add(new DuckDBParameter { Value = newest });
            command.Parameters.Add(new DuckDBParameter { Value = baseline });

            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                objectCount = Convert.ToInt32(reader.GetValue(7));
                var current = reader.IsDBNull(2) ? 0m : Convert.ToDecimal(reader.GetValue(2));
                /* One snapshot only: null, not 0. A table missing from the baseline snapshot was created since and counts its whole size (its percent stays null: it grew from nothing); an existing table whose baseline size is NULL also counts its whole current size, because COALESCE treats it like a new table, and that is rare. */
                decimal? growth = reader.IsDBNull(6) ? null : Convert.ToDecimal(reader.GetValue(6));
                objects.Add(new ObjectSizeGrowthRow
                {
                    DatabaseName = databaseName,
                    SchemaName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                    TableName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                    CurrentReservedMb = current,
                    CurrentUsedMb = reader.IsDBNull(3) ? 0m : Convert.ToDecimal(reader.GetValue(3)),
                    TotalRows = reader.IsDBNull(4) ? 0L : Convert.ToInt64(reader.GetValue(4)),
                    IndexCount = reader.IsDBNull(5) ? 0 : Convert.ToInt32(reader.GetValue(5)),
                    Growth30dMb = growth,
                    DailyGrowthRateMb = SnapshotGrowthRate.PerDay(growth, baseline, newest),
                    GrowthPct30d = growth is decimal g2 && current - g2 > 0 ? g2 * 100m / (current - g2) : null
                });
            }
        }

        if (objects.Count == 0)
        {
            return new(objects, samples, growthFrom, newest, objectCount);
        }

        // Query 2: the daily reserved-MB series of the tables Query 1 found.
        using (var command = connection.CreateCommand())
        {
            var ranked = string.Join(", ", objects.Select((_, i) => $"(${1 + i * 2}, ${2 + i * 2})"));
            command.CommandText = $@"
WITH ranked(schema_name, table_name) AS (
    VALUES {ranked}
),
days(day, start_utc, end_utc) AS (
    VALUES {DayBucketValues(DisplayDays(windowStart, daysEnd, dayZone))}
),
/* One row per snapshot and ranked table, and one row (NULL names) for all other tables, which keeps every snapshot of the database visible in one pass (#13332). */
per_snapshot AS (
    SELECT s.collection_time, r.schema_name, r.table_name, SUM(s.reserved_mb) AS reserved_mb
    FROM object_growth_snapshots s
    LEFT JOIN ranked r ON r.schema_name = s.schema_name AND r.table_name = s.table_name
    WHERE s.collection_time >= ${1 + objects.Count * 2}
    GROUP BY s.collection_time, r.schema_name, r.table_name
),
/* A size is a stock, so a day shows its last snapshot and never a sum over snapshots. */
per_day AS (
    SELECT d.day, p.collection_time, p.schema_name, p.table_name, p.reserved_mb,
        MAX(p.collection_time) OVER (PARTITION BY d.day) AS last_time
    FROM per_snapshot p
    JOIN days d
      ON p.collection_time >= d.start_utc
     AND p.collection_time < d.end_utc
)
SELECT
    schema_name,
    table_name,
    day AS the_day,
    reserved_mb
FROM per_day
WHERE collection_time = last_time AND table_name IS NOT NULL
ORDER BY schema_name, table_name, the_day";
            foreach (var o in objects)
            {
                command.Parameters.Add(new DuckDBParameter { Value = o.SchemaName });
                command.Parameters.Add(new DuckDBParameter { Value = o.TableName });
            }
            command.Parameters.Add(new DuckDBParameter { Value = windowStart });

            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                var schema = reader.IsDBNull(0) ? "" : reader.GetString(0);
                var table = reader.IsDBNull(1) ? "" : reader.GetString(1);
                var day = reader.IsDBNull(2) ? DateTime.MinValue : reader.GetDateTime(2);
                var reservedMb = reader.IsDBNull(3) ? 0d : Convert.ToDouble(reader.GetValue(3));
                samples.Add(new FinOpsObjectDaySample(FinOpsHeatmapBuilder.ObjectKey(schema, table), day, reservedMb));
            }
        }

        return new(objects, samples, growthFrom, newest, objectCount);
    }

    /// <summary>The index drill's rows and the readable-secondary sentence for their database, null when it is not one here and was not recently (#13735, #13760).
    /// A role that cannot be read keeps the rows and has its own sentence (#13879).</summary>
    public async Task<(List<IndexUsageRow> Rows, string? SecondaryNote)> GetObjectIndexDetailWithNoteAsync(int serverId, string databaseName, string schemaName, string tableName)
    {
        var rows = await GetObjectIndexDetailAsync(serverId, databaseName, schemaName, tableName);
        var secondary = await ExplainingRead.OrElseAsync(
            _ => GetReadableSecondaryDatabasesAsync(serverId, rows.Select(r => ((string?)r.DatabaseName, (DateTime?)r.CollectionTime))),
            SecondaryCopies.NotKnown,
            ex => AppLogger.Warn("FinOps", $"The readable-secondary role could not be read, so the index detail says that it is not known: {ex.Message}"),
            ReadScope.Current);
        return (rows, secondary.NoteFor(rows.Select(r => r.DatabaseName)));
    }

    /// <summary>Per-index detail for a single object at its database's latest snapshot (#1138 §3C): the leaf of the Storage Growth,
    /// object, index drill. Reuses <see cref="IndexUsageRow"/>.</summary>
    public async Task<List<IndexUsageRow>> GetObjectIndexDetailAsync(int serverId, string databaseName, string schemaName, string tableName)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        /* The database's own newest capture: the live table can hold the server and not a renamed or dropped database. */
        var (relation, newest) = await NewestCaptureAsync(connection, "index_object_stats", "collection_time", serverId, databaseName);
        if (newest is not DateTime capture) return new List<IndexUsageRow>();

        command.CommandText = $@"
SELECT
    database_name,
    schema_name,
    table_name,
    index_name,
    index_type_desc,
    index_id,
    reserved_mb,
    total_rows,
    COALESCE(user_seeks, 0) AS user_seeks,
    COALESCE(user_scans, 0) AS user_scans,
    COALESCE(user_lookups, 0) AS user_lookups,
    COALESCE(user_seeks, 0) + COALESCE(user_scans, 0) + COALESCE(user_lookups, 0) AS total_reads,
    COALESCE(user_updates, 0) AS user_updates,
    GREATEST(last_user_seek, last_user_scan, last_user_lookup, last_user_update) AS last_user_access,
    CASE
        /* #5633 item 16: a heap or a clustered index IS the table, not a drop candidate: with no reads it is
           'Table not read' whatever its update count, and with reads it falls through to 'Active'. */
        WHEN (index_type_desc = 'HEAP' OR index_type_desc LIKE 'CLUSTERED%')
             AND COALESCE(user_seeks, 0) + COALESCE(user_scans, 0) + COALESCE(user_lookups, 0) = 0 THEN 'Table not read'
        WHEN COALESCE(user_seeks, 0) + COALESCE(user_scans, 0) + COALESCE(user_lookups, 0) = 0
             AND COALESCE(user_updates, 0) = 0 THEN 'Unused'
        WHEN COALESCE(user_seeks, 0) + COALESCE(user_scans, 0) + COALESCE(user_lookups, 0) = 0
             AND COALESCE(user_updates, 0) > 0 THEN 'Write-only'
        ELSE 'Active'
    END AS classification,
    collection_time
FROM {relation}
WHERE server_id = $1
AND   database_name = $2
AND   schema_name = $3
AND   table_name = $4
AND   collection_time = $5
ORDER BY index_id";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = databaseName });
        command.Parameters.Add(new DuckDBParameter { Value = schemaName });
        command.Parameters.Add(new DuckDBParameter { Value = tableName });
        command.Parameters.Add(new DuckDBParameter { Value = capture });

        var items = new List<IndexUsageRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new IndexUsageRow
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                SchemaName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                TableName = reader.IsDBNull(2) ? "" : reader.GetString(2),
                IndexName = reader.IsDBNull(3) ? "(heap)" : reader.GetString(3),
                IndexTypeDesc = reader.IsDBNull(4) ? "" : reader.GetString(4),
                IndexId = reader.IsDBNull(5) ? 0 : Convert.ToInt32(reader.GetValue(5)),
                ReservedMb = reader.IsDBNull(6) ? 0m : Convert.ToDecimal(reader.GetValue(6)),
                TotalRows = reader.IsDBNull(7) ? 0L : Convert.ToInt64(reader.GetValue(7)),
                UserSeeks = reader.IsDBNull(8) ? 0L : Convert.ToInt64(reader.GetValue(8)),
                UserScans = reader.IsDBNull(9) ? 0L : Convert.ToInt64(reader.GetValue(9)),
                UserLookups = reader.IsDBNull(10) ? 0L : Convert.ToInt64(reader.GetValue(10)),
                TotalReads = reader.IsDBNull(11) ? 0L : Convert.ToInt64(reader.GetValue(11)),
                UserUpdates = reader.IsDBNull(12) ? 0L : Convert.ToInt64(reader.GetValue(12)),
                LastUserAccess = reader.IsDBNull(13) ? null : reader.GetDateTime(13),
                Classification = reader.IsDBNull(14) ? "" : reader.GetString(14),
                CollectionTime = reader.GetDateTime(15)
            });
        }
        return items;
    }
}

/// <summary>Per-table size + growth (indexes rolled up).</summary>
public class ObjectSizeGrowthRow
{
    public string DatabaseName { get; set; } = "";
    public string SchemaName { get; set; } = "";
    public string TableName { get; set; } = "";
    public decimal CurrentReservedMb { get; set; }
    public decimal CurrentUsedMb { get; set; }
    public long TotalRows { get; set; }
    public int IndexCount { get; set; }
    public decimal Growth7dMb { get; set; }
    public decimal? Growth30dMb { get; set; }
    public decimal? DailyGrowthRateMb { get; set; }
    public decimal? GrowthPct30d { get; set; }
}

/// <summary>
/// One per-table size and growth row for the MCP read, carrying the raw baselines the growth figures derive from (#3541 A12). A nominal
/// window the store cannot reach is no measurement, so each derived property refuses (null) rather than substituting a nearer baseline or a 0.
/// Separate from <see cref="ObjectSizeGrowthRow"/>, the FinOps heatmap drill's grid row (#1138), whose growth is a single window it sets
/// directly. Darling's <c>DarlingObjectStatsReader.ObjectSizeGrowthRow</c> derives the same figures by the same rules.
/// </summary>
public class ObjectSizeGrowthBaselineRow
{
    public string DatabaseName { get; set; } = "";
    public string SchemaName { get; set; } = "";
    public string TableName { get; set; } = "";
    /// <summary>Null when the store holds no size for the table; it is not 0 MB.</summary>
    public decimal? CurrentReservedMb { get; set; }
    public decimal? CurrentUsedMb { get; set; }
    public long TotalRows { get; set; }
    public int IndexCount { get; set; }

    /// <summary>Reserved MB at the 7-day baseline snapshot; null when no such snapshot exists or the table was not in it.</summary>
    public decimal? ReservedMb7dAgo { get; set; }
    /// <summary>Same for the 30-day baseline.</summary>
    public decimal? ReservedMb30dAgo { get; set; }
    /// <summary>Reserved MB at the store's EARLIEST snapshot; null when the table was not in it (created since).</summary>
    public decimal? ReservedMbOldest { get; set; }
    /// <summary>The snapshot the 7-day baseline was read from; null when the store holds nothing that old.</summary>
    public DateTime? Snapshot7dTime { get; set; }
    /// <summary>Same for 30 days.</summary>
    public DateTime? Snapshot30dTime { get; set; }
    public DateTime EarliestSnapshotTime { get; set; }
    public DateTime LatestSnapshotTime { get; set; }
    /// <summary>Whole calendar days between the earliest and latest snapshots. 0 means one day of snapshots: no growth is knowable.</summary>
    public int DaysOfData { get; set; }

    /// <summary>Whether the 7-day baseline snapshot exists and sits within reach of its window (<see cref="GrowthBaselineReach"/>):
    /// the span from it to the latest snapshot is 6 to 8 days to the nearest day. The read only returns such a baseline, or none.</summary>
    public bool Covers7d => GrowthBaselineReach.Covers(Snapshot7dTime, LatestSnapshotTime, GrowthBaselineReach.ShortWindowDays);

    /// <summary>Same for the 30-day baseline: the span is 29 to 31 days.</summary>
    public bool Covers30d => GrowthBaselineReach.Covers(Snapshot30dTime, LatestSnapshotTime, GrowthBaselineReach.LongWindowDays);

    /// <summary>Growth since the 7-day baseline; null when there is no such baseline for this table, or the baseline
    /// snapshot is out of reach of the window.</summary>
    public decimal? Growth7dMb => Covers7d && ReservedMb7dAgo is { } b ? CurrentReservedMb - b : null;

    /// <summary>Growth since the 30-day baseline; null when there is no such baseline for this table, or the baseline
    /// snapshot is out of reach of the window.</summary>
    public decimal? Growth30dMb => Covers30d && ReservedMb30dAgo is { } b ? CurrentReservedMb - b : null;

    /// <summary>Percent growth over the 30-day baseline; null without a baseline, and null on a 0 baseline
    /// (no denominator — a table that was empty then has no ratio, not an infinite one).</summary>
    public decimal? GrowthPct30d => Covers30d && ReservedMb30dAgo is > 0 ? (CurrentReservedMb - ReservedMb30dAgo.Value) * 100m / ReservedMb30dAgo.Value : null;

    /// <summary>Growth since the store's earliest snapshot — the honest figure when the nominal windows are out
    /// of reach. Null when the store holds a single day (no span) or the table was not in the earliest snapshot.</summary>
    public decimal? GrowthOverAvailableHistoryMb => DaysOfData >= 1 && ReservedMbOldest is { } o ? CurrentReservedMb - o : null;

    /// <summary>Percent form of <see cref="GrowthOverAvailableHistoryMb"/>; null on a 0 baseline.</summary>
    public decimal? GrowthOverAvailableHistoryPct =>
        DaysOfData >= 1 && ReservedMbOldest is > 0 ? (CurrentReservedMb - ReservedMbOldest.Value) * 100m / ReservedMbOldest.Value : null;

    /// <summary>MB per day of the time between the earliest and latest snapshots (<see cref="SnapshotGrowthRate"/>); null when they are under half a day apart.</summary>
    public decimal? DailyGrowthRateMb => SnapshotGrowthRate.PerDay(GrowthOverAvailableHistoryMb, EarliestSnapshotTime, LatestSnapshotTime);
}

/// <summary>Per-index usage with unused/write-only classification.</summary>
public class IndexUsageRow
{
    public string DatabaseName { get; set; } = "";
    public string SchemaName { get; set; } = "";
    public string TableName { get; set; } = "";
    public string IndexName { get; set; } = "";
    public string IndexTypeDesc { get; set; } = "";
    public int IndexId { get; set; }
    public decimal ReservedMb { get; set; }
    public long TotalRows { get; set; }
    public long UserSeeks { get; set; }
    public long UserScans { get; set; }
    public long UserLookups { get; set; }
    public long TotalReads { get; set; }
    public long UserUpdates { get; set; }
    public DateTime? LastUserAccess { get; set; }
    public string Classification { get; set; } = "";

    /// <summary>The snapshot the row came from, UTC.</summary>
    public DateTime CollectionTime { get; set; }

    /// <summary>When that snapshot was collected, to the second, in the display zone: the index drill's Collected column,
    /// which sorts by <see cref="CollectionTime"/>. The drill reads the database's latest snapshot with no time bound,
    /// so this is how old the figures can be. <c>collection_time</c> is the collector's own UTC stamp, so it is worded
    /// from the instant like the other Collected columns.</summary>
    public string CollectionTimeLocal => CollectionTime == DateTime.MinValue ? "" : ServerTimeHelper.FormatServerTime(CollectionTime);
}

/// <summary>Per-index locking/latch contention.</summary>
public class IndexLockingRow
{
    /// <summary>The capture this row came from — the anchor <see cref="LocalDataService.GetIndexLockingAsync"/>
    /// resolves the read on, projected since #3880 so <c>get_object_locking</c> can publish the snapshot's
    /// <c>captured_at</c>. The grid does not bind it.</summary>
    public DateTime CollectionTime { get; set; }

    public string DatabaseName { get; set; } = "";
    public string SchemaName { get; set; } = "";
    public string TableName { get; set; } = "";
    public string IndexName { get; set; } = "";
    public string IndexTypeDesc { get; set; } = "";

    /// <summary><c>schema.table</c> for the Locking &amp; Contention grid's Table column (#3576): two schemas can hold a table of the same
    /// name (routine on Azure SQL DB). One computed string so the column sorts, filters and CSV-exports on the qualified name as a unit.
    /// Falls back to the bare name when the schema is empty, like <c>ProcedureStatsRow.FullName</c>.</summary>
    public string FullName => string.IsNullOrEmpty(SchemaName) ? TableName : $"{SchemaName}.{TableName}";

    public decimal ReservedMb { get; set; }
    public long TotalRows { get; set; }
    public long RowLockCount { get; set; }
    public long RowLockWaitCount { get; set; }
    public long RowLockWaitInMs { get; set; }
    public long PageLockCount { get; set; }
    public long PageLockWaitCount { get; set; }
    public long PageLockWaitInMs { get; set; }
    public long IndexLockPromotionCount { get; set; }
    public long PageLatchWaitInMs { get; set; }
    public long PageIoLatchWaitInMs { get; set; }
    public long PageLatchWaitCount { get; set; }
    public long PageIoLatchWaitCount { get; set; }

    /// <summary>Per-column 0..1 log color-scale intensities for the four *_wait_in_ms cells (#1138 §3B), set by the loader (see
    /// <see cref="PerformanceMonitor.Common.FinOpsHeatmapBuilder.ColumnLogIntensities"/>) and bound through HeatIntensityToBrushConverter.
    /// Not from the database.</summary>
    public double RowLockHeat { get; set; }
    public double PageLockHeat { get; set; }
    public double PageLatchHeat { get; set; }
    public double PageIoLatchHeat { get; set; }
}
