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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// The CTEs <c>snaps</c> (every snapshot time <c>t</c> of server $1 in <paramref name="view"/>), <c>base_7d</c> and <c>base_30d</c>
    /// (the snapshot nearest 7 and 30 days before the newest one, within <see cref="GrowthBaselineReach.SearchTolerance"/>, the later on a
    /// tie, no row when none is that near). The marks count back from the newest snapshot, so growth spans 7 or 30 days however old
    /// that snapshot is (#13890). The view is read once.
    /// </summary>
    private static string GrowthBaselineCtes(string view) => $@"snaps AS MATERIALIZED (
    SELECT DISTINCT collection_time AS t
    FROM {view}
    WHERE server_id = $1
),
{GrowthBaselineCte("base_7d", GrowthBaselineReach.ShortWindowDays)},
{GrowthBaselineCte("base_30d", GrowthBaselineReach.LongWindowDays)}";

    private static string GrowthBaselineCte(string name, int windowDays) => $@"{name} AS (
    SELECT s.t
    FROM snaps AS s
    CROSS JOIN (SELECT MAX(t) - INTERVAL {windowDays} DAY AS mark FROM snaps) AS m
    WHERE abs(epoch_us(s.t) - epoch_us(m.mark)) <= {GrowthBaselineReach.SearchTolerance.Ticks / TimeSpan.TicksPerMicrosecond}
    ORDER BY abs(epoch_us(s.t) - epoch_us(m.mark)), s.t DESC
    LIMIT 1
)";

    /// <summary>Whether a size snapshot is older than the server's collection should leave it (#13906). A collector that is off gets the
    /// floor alone. Twin of Darling's <c>DarlingFinOpsStorageGrowthReader.SnapshotIsOldSql</c>.</summary>
    private bool SizeSnapshotIsOld(int serverId, DateTime snapshot, DateTime nowUtc)
    {
        const string collector = "database_size_stats";
        var minutes = SizeSnapshotAge.FloorMinutes;
        if (CollectorEnabled?.Invoke(serverId, collector) != false)
        {
            var interval = CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(
                CollectorScheduleDefaults.ResolveFrequencyMinutes(collector, CollectorFrequencyMinutes?.Invoke(serverId, collector), fleetOverride: null));
            minutes = Math.Max(minutes, SizeSnapshotAge.IntervalMultiplier * interval);
        }

        return nowUtc - snapshot > TimeSpan.FromMinutes(minutes);
    }

    /// <summary>The newest snapshot and the 7-day and 30-day baselines of server $1, NULL where there is none (n/a in the grid).</summary>
    private static readonly string StorageGrowthSnapshotsSql = $@"
WITH {GrowthBaselineCtes("v_database_size_stats")}
SELECT (SELECT MAX(t) FROM snaps), (SELECT t FROM base_7d), (SELECT t FROM base_30d)";

    /// <summary>
    /// Per-database size at the newest snapshot, and 7 and 30 days before it. $1 server_id, $2 the newest snapshot, $3 the 7-day baseline, $4 the 30-day
    /// baseline (<see cref="StorageGrowthSnapshotsSql"/>, either may be NULL).
    ///
    /// <para>A file with no size in the latest snapshot is left out of all three sums (the <c>NOT EXISTS</c> against
    /// <c>log_service_files</c>): the Azure SQL Database Hyperscale log
    /// (<see cref="PerformanceMonitor.Common.HyperscaleLogSize"/>), whose older rows can hold a size and would read as a -99%
    /// drop. A file gone from the latest snapshot still counts on the past side.</para>
    ///
    /// <para>#5498: an older "(whole database)" row for another database on an Azure SQL Database server is data space only.
    /// The past sums leave out every such row (<c>ExcludeAllSiblingRows</c>) so the log does not read as growth. The latest
    /// sum leaves out only the shape with no used space (<c>ExcludePreFixRows</c>), so an older snapshot still lists the
    /// database. With no comparable older row the past size is blank and growth n/a.</para>
    ///
    /// <para><c>latest</c> flags <c>has_sibling_row</c> (<see cref="PerformanceMonitor.Common.AzureSiblingDatabaseSize.RowPredicate"/>)
    /// and <c>has_log_service_file</c> from the latest snapshot only, and the row's <c>Note</c> says which.</para>
    /// </summary>
    internal const string StorageGrowthSql = @"
WITH log_service_files AS (
    SELECT
        database_name,
        file_id
    FROM v_database_size_stats
    WHERE server_id = $1
    AND   collection_time = CAST($2 AS TIMESTAMP)
    AND   total_size_mb IS NULL
),
latest AS (
    SELECT
        s.database_name,
        SUM(s.total_size_mb) AS current_size_mb,
        bool_or(" + AzureSiblingDatabaseSize.RowPredicate + @") AS has_sibling_row,
        EXISTS (
            SELECT 1
            FROM log_service_files AS ls
            WHERE ls.database_name = s.database_name
        ) AS has_log_service_file
    FROM v_database_size_stats AS s
    WHERE s.server_id = $1
    AND   s.collection_time = CAST($2 AS TIMESTAMP)
    AND   NOT EXISTS (
        SELECT 1
        FROM log_service_files AS ls
        WHERE ls.database_name = s.database_name
        AND   ls.file_id = s.file_id
    )
    AND   " + AzureSiblingDatabaseSize.ExcludePreFixRows + @"
    GROUP BY s.database_name
),
past_7d AS (
    SELECT
        s.database_name,
        SUM(s.total_size_mb) AS size_mb
    FROM v_database_size_stats AS s
    WHERE s.server_id = $1
    AND   s.collection_time = CAST($3 AS TIMESTAMP)
    AND   NOT EXISTS (
        SELECT 1
        FROM log_service_files AS ls
        WHERE ls.database_name = s.database_name
        AND   ls.file_id = s.file_id
    )
    AND   " + AzureSiblingDatabaseSize.ExcludeAllSiblingRows + @"
    GROUP BY s.database_name
),
past_30d AS (
    SELECT
        s.database_name,
        SUM(s.total_size_mb) AS size_mb
    FROM v_database_size_stats AS s
    WHERE s.server_id = $1
    AND   s.collection_time = CAST($4 AS TIMESTAMP)
    AND   NOT EXISTS (
        SELECT 1
        FROM log_service_files AS ls
        WHERE ls.database_name = s.database_name
        AND   ls.file_id = s.file_id
    )
    AND   " + AzureSiblingDatabaseSize.ExcludeAllSiblingRows + @"
    GROUP BY s.database_name
)
SELECT
    l.database_name,
    l.current_size_mb,
    p7.size_mb,
    p30.size_mb,
    l.current_size_mb - p7.size_mb AS growth_7d_mb,
    l.current_size_mb - p30.size_mb AS growth_30d_mb,
    CASE
        WHEN p30.size_mb IS NOT NULL AND p30.size_mb > 0
        THEN (l.current_size_mb - p30.size_mb) * 100.0 / p30.size_mb
        ELSE NULL
    END AS growth_pct_30d,
    l.has_sibling_row,
    l.has_log_service_file
FROM latest l
LEFT JOIN past_7d p7 ON p7.database_name = l.database_name
LEFT JOIN past_30d p30 ON p30.database_name = l.database_name
ORDER BY growth_30d_mb DESC NULLS LAST, growth_7d_mb DESC NULLS LAST, l.current_size_mb DESC NULLS LAST, l.database_name";

    /// <summary>
    /// Gets per-database storage growth trends comparing current size to 7d and 30d ago. #5312: <paramref name="databaseNames"/> is the saved
    /// database filter (null or empty is every database). Rows are narrowed after the read by exact (ordinal) name, the same rule as the
    /// viewer's twin. The statement has no row cap, so the narrowing cannot lose a chosen database. A row with a NULL name reads as "" and
    /// never matches a chosen name.
    /// </summary>
    public async Task<List<StorageGrowthRow>> GetStorageGrowthAsync(int serverId, IReadOnlyList<string>? databaseNames = null)
    {
        using var connection = await OpenConnectionAsync();
        var items = new List<StorageGrowthRow>();

        DateTime latest;
        DateTime? past7d;
        DateTime? past30d;
        using (var snapshotsCommand = connection.CreateCommand())
        {
            snapshotsCommand.CommandText = StorageGrowthSnapshotsSql;
            snapshotsCommand.Parameters.Add(new DuckDBParameter { Value = serverId });
            using var snapshots = await snapshotsCommand.ExecuteReaderAsync();
            if (!await snapshots.ReadAsync() || snapshots.IsDBNull(0))
            {
                return items;
            }

            latest = snapshots.GetDateTime(0);
            past7d = snapshots.IsDBNull(1) ? null : snapshots.GetDateTime(1);
            past30d = snapshots.IsDBNull(2) ? null : snapshots.GetDateTime(2);
        }

        DateTime? oldSnapshot = SizeSnapshotIsOld(serverId, latest, DateTime.UtcNow) ? latest : null;

        using var command = connection.CreateCommand();
        command.CommandText = StorageGrowthSql;
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = latest });
        command.Parameters.Add(new DuckDBParameter { Value = past7d is DateTime p7 ? p7 : DBNull.Value });
        command.Parameters.Add(new DuckDBParameter { Value = past30d is DateTime p30 ? p30 : DBNull.Value });

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            decimal? growth7d = reader.IsDBNull(4) ? null : Convert.ToDecimal(reader.GetValue(4));
            decimal? growth30d = reader.IsDBNull(5) ? null : Convert.ToDecimal(reader.GetValue(5));
            items.Add(new StorageGrowthRow
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                CurrentSizeMb = reader.IsDBNull(1) ? 0m : Convert.ToDecimal(reader.GetValue(1)),
                Size7dAgoMb = reader.IsDBNull(2) ? null : Convert.ToDecimal(reader.GetValue(2)),
                Size30dAgoMb = reader.IsDBNull(3) ? null : Convert.ToDecimal(reader.GetValue(3)),
                Growth7dMb = growth7d,
                Growth30dMb = growth30d,
                DailyGrowthRateMb = growth30d is not null && past30d is DateTime from30d ? SnapshotGrowthRate.PerDay(growth30d, from30d, latest)
                    : past7d is DateTime from7d ? SnapshotGrowthRate.PerDay(growth7d, from7d, latest) : null,
                GrowthPct30d = reader.IsDBNull(6) ? null : Convert.ToDecimal(reader.GetValue(6)),
                HasSiblingRow = !reader.IsDBNull(7) && reader.GetBoolean(7),
                HasLogServiceFile = !reader.IsDBNull(8) && reader.GetBoolean(8),
                OldSnapshotUtc = oldSnapshot
            });
        }
        if (databaseNames is { Count: > 0 })
        {
            var chosen = new HashSet<string>(databaseNames, StringComparer.Ordinal);
            items = items.Where(r => chosen.Contains(r.DatabaseName)).ToList();
        }

        return items;
    }
}
