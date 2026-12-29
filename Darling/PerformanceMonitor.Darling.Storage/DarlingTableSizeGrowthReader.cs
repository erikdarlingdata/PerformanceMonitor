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

/// <summary>
/// One table's size and growth row, indexes rolled up, with raw baselines (#3541 A12). A window the store cannot reach is no
/// measurement, not a smaller one, so a baseline is null with no old enough snapshot or no table in it.
/// </summary>
/// <param name="ReservedMb7dAgo">Reserved MB at the snapshot nearest 7 days before the latest one, within
/// <see cref="GrowthBaselineReach.SearchTolerance"/>, else null.</param>
/// <param name="ReservedMb30dAgo">Same for 30 days.</param>
/// <param name="ReservedMbOldest">Reserved MB at the earliest snapshot, null when the table was not in it.</param>
/// <param name="Snapshot7dTime">The 7-day baseline's snapshot, null when none is in tolerance.</param>
/// <param name="Snapshot30dTime">Same for 30 days.</param>
/// <param name="EarliestSnapshotTime">The oldest index_object_stats capture for this server.</param>
/// <param name="LatestSnapshotTime">The newest, which every current_* figure is read from.</param>
/// <param name="DaysOfData">Whole calendar days between earliest and latest. 0 means one day: no growth is knowable.</param>
public sealed record TableSizeGrowthRow(
    string DatabaseName, string SchemaName, string TableName, double? CurrentReservedMb, double? CurrentUsedMb,
    long TotalRows, int IndexCount,
    double? ReservedMb7dAgo, double? ReservedMb30dAgo, double? ReservedMbOldest,
    DateTime? Snapshot7dTime, DateTime? Snapshot30dTime, DateTime EarliestSnapshotTime, DateTime LatestSnapshotTime, int DaysOfData)
{
    /// <summary>Whether the 7-day baseline snapshot exists and sits within reach of its window (<see cref="GrowthBaselineReach"/>):
    /// the span from it to the latest snapshot is 6 to 8 days to the nearest day. <see cref="DarlingTableSizeGrowthReader"/> only
    /// returns such a baseline, or none.</summary>
    public bool Covers7d => GrowthBaselineReach.Covers(Snapshot7dTime, LatestSnapshotTime, GrowthBaselineReach.ShortWindowDays);

    /// <summary>Same for the 30-day baseline: the span is 29 to 31 days.</summary>
    public bool Covers30d => GrowthBaselineReach.Covers(Snapshot30dTime, LatestSnapshotTime, GrowthBaselineReach.LongWindowDays);

    /// <summary>Growth since the 7-day baseline; null when there is no such baseline for this table, or the baseline
    /// snapshot is out of reach of the window.</summary>
    public double? Growth7dMb => Covers7d && ReservedMb7dAgo is { } b ? CurrentReservedMb - b : null;

    /// <summary>Growth since the 30-day baseline; null when there is no such baseline for this table, or the baseline
    /// snapshot is out of reach of the window.</summary>
    public double? Growth30dMb => Covers30d && ReservedMb30dAgo is { } b ? CurrentReservedMb - b : null;

    /// <summary>Percent growth over the 30-day baseline; null without a baseline, and null when the baseline
    /// is 0 (no denominator — a table that was empty then has no ratio, not an infinite one).</summary>
    public double? GrowthPct30d => Covers30d && ReservedMb30dAgo is > 0 ? (CurrentReservedMb - ReservedMb30dAgo.Value) * 100.0 / ReservedMb30dAgo.Value : null;

    /// <summary>Growth since the store's earliest snapshot — the honest figure when the nominal windows
    /// are out of reach. Null when the store holds a single day (no span) or the table was not in the
    /// earliest snapshot.</summary>
    public double? GrowthOverAvailableHistoryMb => DaysOfData >= 1 && ReservedMbOldest is { } o ? CurrentReservedMb - o : null;

    /// <summary>Percent form of <see cref="GrowthOverAvailableHistoryMb"/>; null on a 0 baseline.</summary>
    public double? GrowthOverAvailableHistoryPct =>
        DaysOfData >= 1 && ReservedMbOldest is > 0 ? (CurrentReservedMb - ReservedMbOldest.Value) * 100.0 / ReservedMbOldest.Value : null;

    /// <summary>MB per day of the time between the earliest and latest snapshots (<see cref="SnapshotGrowthRate"/>); null when they are under half a day apart.</summary>
    public double? DailyGrowthRateMb => SnapshotGrowthRate.PerDay(GrowthOverAvailableHistoryMb, EarliestSnapshotTime, LatestSnapshotTime);
}

public static class DarlingTableSizeGrowthReader
{
    /// <summary>The page the web tool and the Viewer grid show: the largest tables by reserved size. Callers ask for one more row to observe truncation.</summary>
    public const int TopTables = 100;

    /// <summary>The server's newest snapshot, an index probe. $1 server_id. No row when the server has none.</summary>
    public const string LatestSnapshotSql = """
        SELECT collection_time
        FROM v_index_object_stats
        WHERE server_id = $1
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    /// <summary>
    /// Per-table size and growth over the daily snapshots, indexes rolled up at the latest. $1 server_id, $2/$3 the 7 and 30-day
    /// marks, $4 cap, $6 tolerance seconds (<see cref="GrowthBaselineReach.SearchTolerance"/>, later on a tie), $7 the latest snapshot
    /// (<see cref="LatestSnapshotSql"/>). Ranked by reserved size.
    /// <para>#13890: the marks count back from $7, so the figures stand however old it is. They are bound as values because the
    /// planner leaves out chunks only for a bound it knows, not for one worked out inside the statement.</para>
    /// <para>#5244: $5 is the database filter (text[], NULL = all, <see cref="DatabaseFilter.Clause"/>), on the snapshot CTEs not
    /// <c>boundaries</c>, so anchors and baselines stay the server's. The cap applies after it.</para>
    /// <para>Baselines are never folded through COALESCE, which would label a nearer baseline with a farther window's name (#3541
    /// A12). Baseline snapshots resolve once so CTEs and times agree. #8570: each snapshot time is an index probe on
    /// <c>idx_index_object_stats_server_time</c>, not MIN/MAX. <c>collection_time</c> is never NULL, so DESC puts none first.</para>
    /// </summary>
    public const string Sql = """
        WITH span AS (
            SELECT
            $7::timestamp AS latest_time,
            (
                SELECT collection_time
                FROM v_index_object_stats
                WHERE server_id = $1
                ORDER BY collection_time ASC
                LIMIT 1
            ) AS earliest_time,
            (
                SELECT collection_time
                FROM v_index_object_stats
                WHERE server_id = $1
                AND   collection_time <= $2::timestamp
                AND   collection_time >= $2::timestamp - make_interval(secs => $6)
                ORDER BY collection_time DESC
                LIMIT 1
            ) AS before_7d,
            (
                SELECT collection_time
                FROM v_index_object_stats
                WHERE server_id = $1
                AND   collection_time > $2::timestamp
                AND   collection_time <= $2::timestamp + make_interval(secs => $6)
                ORDER BY collection_time ASC
                LIMIT 1
            ) AS after_7d,
            (
                SELECT collection_time
                FROM v_index_object_stats
                WHERE server_id = $1
                AND   collection_time <= $3::timestamp
                AND   collection_time >= $3::timestamp - make_interval(secs => $6)
                ORDER BY collection_time DESC
                LIMIT 1
            ) AS before_30d,
            (
                SELECT collection_time
                FROM v_index_object_stats
                WHERE server_id = $1
                AND   collection_time > $3::timestamp
                AND   collection_time <= $3::timestamp + make_interval(secs => $6)
                ORDER BY collection_time ASC
                LIMIT 1
            ) AS after_30d
        ),
        boundaries AS (
            SELECT
                latest_time,
                earliest_time,
                CAST(latest_time AS date) - CAST(earliest_time AS date) AS days_of_data,
                CASE WHEN before_7d IS NULL THEN after_7d
                     WHEN after_7d IS NULL THEN before_7d
                     WHEN after_7d - $2::timestamp <= $2::timestamp - before_7d THEN after_7d
                     ELSE before_7d END AS snapshot_7d_time,
                CASE WHEN before_30d IS NULL THEN after_30d
                     WHEN after_30d IS NULL THEN before_30d
                     WHEN after_30d - $3::timestamp <= $3::timestamp - before_30d THEN after_30d
                     ELSE before_30d END AS snapshot_30d_time
            FROM span
        ),
        latest AS (
            SELECT database_name, schema_name, table_name,
                SUM(reserved_mb) AS current_reserved_mb,
                SUM(used_mb) AS current_used_mb,
                MAX(total_rows) AS total_rows,
                COUNT(*) AS index_count
            FROM v_index_object_stats
            WHERE server_id = $1 AND collection_time = (SELECT latest_time FROM boundaries)
            AND ($5::text[] IS NULL OR database_name = ANY($5))
            AND LEFT(table_name, 1) IS DISTINCT FROM '#'
            GROUP BY database_name, schema_name, table_name
        ),
        past_7d AS (
            SELECT database_name, schema_name, table_name, SUM(reserved_mb) AS reserved_mb
            FROM v_index_object_stats
            WHERE server_id = $1 AND collection_time = (SELECT snapshot_7d_time FROM boundaries)
            AND ($5::text[] IS NULL OR database_name = ANY($5))
            GROUP BY database_name, schema_name, table_name
        ),
        past_30d AS (
            SELECT database_name, schema_name, table_name, SUM(reserved_mb) AS reserved_mb
            FROM v_index_object_stats
            WHERE server_id = $1 AND collection_time = (SELECT snapshot_30d_time FROM boundaries)
            AND ($5::text[] IS NULL OR database_name = ANY($5))
            GROUP BY database_name, schema_name, table_name
        ),
        oldest AS (
            SELECT database_name, schema_name, table_name, SUM(reserved_mb) AS reserved_mb
            FROM v_index_object_stats
            WHERE server_id = $1 AND collection_time = (SELECT earliest_time FROM boundaries)
            AND ($5::text[] IS NULL OR database_name = ANY($5))
            GROUP BY database_name, schema_name, table_name
        )
        SELECT
            l.database_name,
            l.schema_name,
            l.table_name,
            CAST(l.current_reserved_mb AS double precision) AS current_reserved_mb,
            CAST(l.current_used_mb AS double precision) AS current_used_mb,
            l.total_rows,
            l.index_count,
            CAST(p7.reserved_mb AS double precision) AS reserved_mb_7d_ago,
            CAST(p30.reserved_mb AS double precision) AS reserved_mb_30d_ago,
            CAST(o.reserved_mb AS double precision) AS reserved_mb_oldest,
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
        LIMIT $4
        """;

    /// <summary>
    /// The read shared by <c>get_table_index_sizes</c> and the Viewer's Table &amp; Index Sizes grid (#6388). Rows of the chosen
    /// databases only, capped after the filter; the snapshot anchors stay the server's.
    /// </summary>
    public static async Task<List<TableSizeGrowthRow>> GetAsync(
        NpgsqlDataSource postgres, int serverId, int top, DatabaseFilter databases,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        var rows = new List<TableSizeGrowthRow>();
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var latestCommand = new NpgsqlCommand(LatestSnapshotSql, connection) { CommandTimeout = commandTimeoutSeconds };
        latestCommand.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        if (await latestCommand.ExecuteScalarAsync(cancellationToken) is not DateTime latest) return rows;

        await using var command = new NpgsqlCommand(Sql, connection) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = latest.AddDays(-GrowthBaselineReach.ShortWindowDays) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = latest.AddDays(-GrowthBaselineReach.LongWindowDays) });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = top });
        command.Parameters.Add(databases.Parameter());
        command.Parameters.Add(new NpgsqlParameter<double> { TypedValue = GrowthBaselineReach.SearchTolerance.TotalSeconds });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = latest });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new TableSizeGrowthRow(
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? "" : reader.GetString(2),
                /* #5633 item 15: a table with no measured size stays null, never 0 (the sort puts it last, below). */
                reader.IsDBNull(3) ? null : reader.GetDouble(3),
                reader.IsDBNull(4) ? null : reader.GetDouble(4),
                reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                reader.IsDBNull(6) ? 0 : Convert.ToInt32(reader.GetValue(6)),
                /* The baselines stay NULL when the store has none — a missing baseline is not a 0 baseline. */
                reader.IsDBNull(7) ? null : reader.GetDouble(7),
                reader.IsDBNull(8) ? null : reader.GetDouble(8),
                reader.IsDBNull(9) ? null : reader.GetDouble(9),
                reader.IsDBNull(10) ? null : reader.GetDateTime(10),
                reader.IsDBNull(11) ? null : reader.GetDateTime(11),
                reader.GetDateTime(12),
                reader.GetDateTime(13),
                Convert.ToInt32(reader.GetValue(14))));
        }

        return rows;
    }
}
