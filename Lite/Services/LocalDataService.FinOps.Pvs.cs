/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Mcp;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// The newest pvs_stats snapshot's ADR databases for the PVS-pressure alert (#1984), the alert-read twin of
    /// <see cref="GetPvsStatsLatestAsync"/>: ADR-ON rows only (a database without ADR cannot have a PVS), highest PVS share first, mapped
    /// to <see cref="PvsPressureInfo"/>. Threshold evaluation stays engine-side.
    /// </summary>
    public async Task<List<PvsPressureInfo>> GetPvsPressureAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        /* #7216: the newest-row lookups below have no time bound, so through the v_ view they read every archived row of
           pvs_stats. The hot table holds the newest row of any server that is still being collected, so the view is read
           only for a server with no hot row (collection stopped and archival moved every row out), which still shows the
           last values it had (the same shape as #7000's memory and properties reads). */
        var pvsRelation = await HotTableHasServerAsync(connection, "pvs_stats", serverId) ? "pvs_stats" : "v_pvs_stats";
        command.CommandText = $@"
SELECT
    database_name,
    persistent_version_store_size_mb,
    database_data_size_mb,
    current_aborted_transaction_count,
    oldest_active_transaction_id,
    oldest_aborted_transaction_id,
    aborted_version_cleaner_start_time,
    aborted_version_cleaner_end_time,
    collection_time
FROM {pvsRelation}
WHERE server_id = $1
AND   collection_time = (
    SELECT MAX(collection_time)
    FROM {pvsRelation}
    WHERE server_id = $1
)
AND   is_accelerated_database_recovery_on
ORDER BY
    CASE WHEN database_data_size_mb > 0
         THEN persistent_version_store_size_mb / database_data_size_mb
         ELSE 0 END DESC";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });

        var items = new List<PvsPressureInfo>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new PvsPressureInfo
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                PvsSizeMb = reader.IsDBNull(1) ? 0 : Convert.ToDouble(reader.GetValue(1)),
                DatabaseDataSizeMb = reader.IsDBNull(2) ? 0 : Convert.ToDouble(reader.GetValue(2)),
                CurrentAbortedTransactionCount = reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                OldestActiveTransactionId = reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                OldestAbortedTransactionId = reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                /* MS's documented shape for "cleanup is ongoing": a start time with no end time. */
                AbortedCleanupOngoing = !reader.IsDBNull(6) && reader.IsDBNull(7),
                /* #5642: the snapshot's own collection_time (naive UTC), for the alert's newest-sample age line. */
                NewestSampleUtc = reader.IsDBNull(8) ? null : DateTime.SpecifyKind(reader.GetDateTime(8), DateTimeKind.Utc)
            });
        }

        return items;
    }

    /// <summary>
    /// #1984: the PVS trend behind the FinOps chart: every stored point in the window for the top 5 databases by PVS size at the newest
    /// collection, percent-of-database computed per point. Darling's <c>GetPvsTrendAsync</c> is the twin (same columns, pin and order).
    /// <para>#5312: <paramref name="databaseNames"/> is the saved database filter (null or empty = all). The top 5 rank among the
    /// chosen.</para>
    /// </summary>
    public async Task<List<PvsTrendPoint>> GetPvsTrendAsync(int serverId, DateTime sinceUtc, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        /* $1 server, $2 since, then the two as-of bounds when given, then the optional database list. */
        var dbClause = BuildDbInClause(databaseNames, "database_name", asOfUtc is null ? 3 : 5, out var dbValues);
        /* #7216: the newest-row lookup below has no time bound, so through the v_ view it read every archived row of
           pvs_stats. The hot table holds the newest row of any server that is still being collected, so the view is read
           only for a server with no hot row (collection stopped and archival moved every row out), which still shows the
           last values it had (the same shape as #7000's memory and properties reads). */
        var pvsRelation = asOfUtc is null && await HotTableHasServerAsync(connection, "pvs_stats", serverId) ? "pvs_stats" : "v_pvs_stats";
        /* The chart's own points stay on the view: they are bounded by the window ($2), so the archive is pruned. */
        command.CommandText = $@"
WITH top_dbs AS (
    SELECT database_name
    FROM {pvsRelation}
    WHERE server_id = $1
    AND   {NewestSnapshotClause(pvsRelation, asOfUtc, 3)}{dbClause}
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
AND   p.collection_time >= $2{(asOfUtc is null ? "" : " AND p.collection_time <= $4")}
ORDER BY lower(p.database_name), p.database_name, p.collection_time";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(sinceUtc, DateTimeKind.Unspecified) });
        AddAsOf(command, asOfUtc, PerformanceMonitor.Common.AsOfSnapshot.HourlyLookback);
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });

        var items = new List<PvsTrendPoint>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            /* #3653: a NULL size is an UNMEASURED point (the collector could not read the version store that
               pass), not an empty one — the same class as the trend rates' fabricated first-point 0 (#3642).
               It is carried as null: the get_pvs_trend payload publishes it as such (a collection happened; its
               size is unknown — contract rule 5, zero is a measurement), and the FinOps chart leaves it out
               rather than drawing a cliff into a series that has none. The Darling viewer's reader, which has
               no payload consumer, skips the row outright. */
            items.Add(new PvsTrendPoint(
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.GetDateTime(1),
                reader.IsDBNull(2) ? null : ToDouble(reader.GetValue(2)),
                reader.IsDBNull(3) ? null : ToDouble(reader.GetValue(3))));
        }

        return items;
    }

    /// <summary>
    /// #7706: the latest PVS rows plus the note for a database held only as an AG secondary with no row here
    /// (<see cref="PvsSecondaryNote"/>, shared with Darling's tool and grid). Also built for an empty row set, such as a filter that picks
    /// only secondaries. Judged at the snapshot's own time (the rows', else the server's newest, else now),
    /// not against today's replica roles. Fails open: stale or missing snapshots, a standalone server and
    /// Azure SQL Database give no note.
    /// </summary>
    public async Task<(List<PvsStatsRow> Rows, string? SecondaryNote)> GetPvsStatsLatestWithNoteAsync(
        int serverId, ServerManager serverManager, IReadOnlyList<string>? databaseNames = null)
    {
        var read = await ReadPvsStatsLatestAsync(serverId, serverManager, databaseNames);
        return (read.Rows, read.SecondaryNote);
    }

    /// <summary>
    /// #7822: <see cref="GetPvsStatsLatestWithNoteAsync"/> plus the unfiltered newest snapshot, so the MCP tool's "other databases" probe
    /// does not read it twice. A version before 2019 (judged from <paramref name="serverManager"/>) has no PVS, so no note is read.
    /// </summary>
    /// <returns><c>UnfilteredRows</c> is the newest snapshot with every database, read only when a filter matched nothing in it
    /// (null otherwise).</returns>
    public async Task<PvsLatestRead> ReadPvsStatsLatestAsync(
        int serverId, ServerManager serverManager, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null)
    {
        var rows = await GetPvsStatsLatestAsync(serverId, databaseNames, asOfUtc);

        /* The anchor is the snapshot the rows came from. A filter that matched none of the newest snapshot has no row to read it from, so
           the unfiltered newest snapshot supplies it (and the tool's "other databases" probe reuses it). */
        DateTime? snapshot = rows.Count > 0 ? rows[0].CollectionTime : null;
        List<PvsStatsRow>? unfiltered = null;
        if (snapshot is null && databaseNames is { Count: > 0 })
        {
            unfiltered = await GetPvsStatsLatestAsync(serverId, asOfUtc: asOfUtc);
            if (unfiltered.Count > 0) snapshot = unfiltered[0].CollectionTime;
        }

        /* #7822: the note only for a server whose SQL Server version has a persistent version store. Before 2019 no database has a row and the
           primary has none either, so "check the primary replica" is wrong there. The gate lives here, where the note is built, so the MCP tool
           and the desktop grid both get it. The replica scope is not read for a server it does not apply to. */
        if (!McpEngineCapability.PvsVersionHasStore(serverManager, serverId)) return new PvsLatestRead(rows, null, unfiltered, []);

        /* #13738: a distributed availability group's forwarder reports PRIMARY, so its databases come from a read of their own. */
        var at = PvsSecondaryNote.ScopeTimeUtc(snapshot);
        var secondary = await SecondaryReplicaScope.ReadAsync(_duckDb, serverId, at, withForwarders: false, System.Threading.CancellationToken.None);
        var forwarder = await GetPvsForwarderDatabasesAsync(serverId, at);
        return new PvsLatestRead(
            rows, PvsSecondaryNote.WithoutRow(secondary, rows.Select(r => r.DatabaseName), databaseNames, forwarderDatabases: forwarder), unfiltered,
            secondary.Concat(forwarder).ToHashSet(StringComparer.Ordinal));
    }

    /// <summary>
    /// #13738: the local databases of each group that is the SECONDARY member of a distributed availability group, from the newest snapshots at
    /// or before <paramref name="asOfUtc"/>, unless a later link run found no distributed group.
    /// Darling's twin is <c>PgPvsMissingRowReads.ForwarderDatabasesSql</c>. A failed read names none.
    /// </summary>
    private async Task<List<string>> GetPvsForwarderDatabasesAsync(int serverId, DateTime asOfUtc)
    {
        try
        {
            using var connection = await OpenConnectionAsync();
            using var command = connection.CreateCommand();
            command.CommandText = @"
SELECT DISTINCT d.database_name
FROM v_dag_link_states AS l
JOIN v_ag_database_replica_states AS d
  ON lower(d.ag_name) = lower(l.member_ag_name)
WHERE l.server_id = $1
AND   l.collection_time <= $2 AND l.collection_time >= $3
AND   l.collection_time = (SELECT MAX(x.collection_time) FROM v_dag_link_states AS x WHERE x.server_id = $1 AND x.collection_time <= $2 AND x.collection_time >= $3)
AND   l.is_local
AND   upper(l.role_desc) = 'SECONDARY'
AND   NOT EXISTS (
    SELECT 1 FROM v_collection_log AS g
    WHERE g.server_id = $1 AND g.collection_time > l.collection_time AND g.collection_time <= $2 AND g.collection_time >= $3
    AND   g.collector_name = 'dag_link_states' AND " + DistributedGroupRole.EmptyRunSql + @")
AND   d.server_id = $1
AND   d.collection_time <= $2 AND d.collection_time >= $3
AND   d.collection_time = (SELECT MAX(x.collection_time) FROM v_ag_database_replica_states AS x WHERE x.server_id = $1 AND x.collection_time <= $2 AND x.collection_time >= $3)
AND   d.is_local
AND   d.database_name IS NOT NULL";
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(asOfUtc, DateTimeKind.Unspecified) });
            command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(asOfUtc - AgReplicaScope.SnapshotFreshness, DateTimeKind.Unspecified) });

            var names = new List<string>();
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync()) names.Add(reader.GetString(0));
            return names;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Warn("LocalDataService", $"Distributed availability group lookup failed for server {serverId}; the version store note leaves its databases out: {ex.Message}");
            return [];
        }
    }

    /// <summary>
    /// #13738: the rows of <paramref name="names"/> on the server's newest list of databases, at or before <paramref name="asOfUtc"/> when given.
    /// Darling's twin is <c>PgPvsMissingRowReads.ListedDatabasesSql</c>. A failed read lists none.
    /// </summary>
    internal async Task<IReadOnlyList<PvsListedDatabase>> GetPvsListedDatabasesAsync(int serverId, IReadOnlyList<string> names, DateTime? asOfUtc)
    {
        try
        {
            using var connection = await OpenConnectionAsync();
            using var command = connection.CreateCommand();
            var dbClause = BuildDbInClause(names, "database_name", asOfUtc is null ? 2 : 3, out var dbValues);
            command.CommandText = $@"
SELECT database_name, is_accelerated_database_recovery_on, state_desc, capture_time
FROM v_database_config
WHERE server_id = $1
AND   capture_time = (SELECT MAX(x.capture_time) FROM v_database_config AS x WHERE x.server_id = $1{(asOfUtc is null ? "" : " AND x.capture_time <= $2")}){dbClause}";
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            if (asOfUtc is { } at) command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(at, DateTimeKind.Unspecified) });
            foreach (var db in dbValues) command.Parameters.Add(new DuckDBParameter { Value = db });

            var listed = new List<PvsListedDatabase>();
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                listed.Add(new PvsListedDatabase(
                    reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetBoolean(1),
                    reader.IsDBNull(2) ? null : reader.GetString(2), DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc)));
            }

            return listed;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Warn("LocalDataService", $"Database list lookup failed for server {serverId}: {ex.Message}");
            return [];
        }
    }

    /// <summary>
    /// The latest PVS snapshot, one row per database (#1951). Reads the hot table, and the archive view only for a server with no hot row
    /// (#7216). Pins to the newest collection_time, like the database-size read.
    /// <para>#5312: <paramref name="databaseNames"/> is the saved database filter (null or empty = all). It narrows the outer rows only,
    /// so the newest snapshot is still the server's.</para>
    /// </summary>
    public async Task<List<PvsStatsRow>> GetPvsStatsLatestAsync(int serverId, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        var dbClause = BuildDbInClause(databaseNames, "database_name", asOfUtc is null ? 2 : 4, out var dbValues);
        /* #7216: the newest-row lookups below have no time bound, so through the v_ view they read every archived row of
           pvs_stats. The hot table holds the newest row of any server that is still being collected, so the view is read
           only for a server with no hot row (collection stopped and archival moved every row out), which still shows the
           last values it had (the same shape as #7000's memory and properties reads). */
        var pvsRelation = asOfUtc is null && await HotTableHasServerAsync(connection, "pvs_stats", serverId) ? "pvs_stats" : "v_pvs_stats";
        command.CommandText = $@"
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
FROM {pvsRelation}
WHERE server_id = $1
AND   {NewestSnapshotClause(pvsRelation, asOfUtc)}{dbClause}
ORDER BY persistent_version_store_size_mb DESC NULLS LAST, lower(database_name), database_name";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        AddAsOf(command, asOfUtc, PerformanceMonitor.Common.AsOfSnapshot.HourlyLookback);
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });

        var items = new List<PvsStatsRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new PvsStatsRow
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                IsAdrOn = reader.IsDBNull(1) ? null : (bool?)(Convert.ToInt32(reader.GetValue(1)) == 1),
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
/// One database's ADR persistent version store state (#1951). Every size is MEGABYTES converted from the DMV's kilobytes, and every PVS size
/// is OFF-ROW only: Microsoft documents <c>persistent_version_store_size_kb</c> as excluding in-row versions, so a database can read a small
/// PVS and still carry version overhead. The grid header says so.
/// </summary>
public class PvsStatsRow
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
    public DateTime CollectionTime { get; set; }

    public string AdrDisplay => IsAdrOn switch
    {
        true => "On",
        false => "Off",
        null => "-"
    };

    /// <summary>
    /// PVS as a share of the database's online data files, the ratio Microsoft's troubleshooting guide reads first ("PVS is considered large
    /// if it's significantly larger than the baseline or if it's close to 50% of the database size"). Guarded because Microsoft's own query
    /// divides by this denominator unguarded and fails on a database with no online data files.
    /// </summary>
    public decimal? PvsPercentOfDatabase =>
        PvsSizeMb.HasValue && DatabaseDataSizeMb > 0
            ? Math.Round(PvsSizeMb.Value * 100m / DatabaseDataSizeMb.Value, 1)
            : null;

    /// <summary>
    /// The oldest ACTIVE minus the oldest ABORTED transaction id: Microsoft documents that a much lower aborted id with a large aborted
    /// count likely means an old aborted transaction is preventing PVS cleanup.
    /// <para>Not a boolean: "much lower" and "large" have no documented thresholds.</para>
    /// <para>Null unless both ids are non-zero: zero is the DMV's "none tracked" value and would fake a huge gap.</para>
    /// </summary>
    public long? AbortedTransactionLag =>
        OldestAbortedTransactionId > 0 && OldestActiveTransactionId > 0
            ? OldestActiveTransactionId - OldestAbortedTransactionId
            : null;

    /// <summary>
    /// Cleanup state from the pair of cleaner timestamps. Microsoft: "If start time has value but the end time doesn't, it means PVS cleanup
    /// is ongoing on this database." Both cleaners fold into one column because an operator asks "is cleanup running or stuck", not which cleaner.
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
/// with the same %-of-database ratio the grid computes (null when the denominator was zero).
/// <see cref="PvsSizeMb"/> is null for an UNMEASURED collection (#3653) — the DMV reported no size that
/// pass — never coerced to 0.</summary>
public sealed record PvsTrendPoint(string DatabaseName, DateTime CollectionTime, double? PvsSizeMb, double? PctOfDatabase);

/// <summary>#7822: the latest PVS rows, the secondary replica note, and the server's unfiltered newest snapshot when a filter matched nothing in it (else null).</summary>
public sealed record PvsLatestRead(List<PvsStatsRow> Rows, string? SecondaryNote, List<PvsStatsRow>? UnfilteredRows, IReadOnlyCollection<string> SecondaryCopies);
