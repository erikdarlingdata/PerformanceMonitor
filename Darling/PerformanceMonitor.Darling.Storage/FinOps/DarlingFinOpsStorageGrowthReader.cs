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
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>One database's size at the server's newest snapshot against 7 and 30 days before it. The past sizes, growth, daily rate and percent are
/// null when the database has no past snapshot to compare with, never 0. The rate is over the 30-day baseline, or the 7-day one
/// without it (<see cref="SnapshotGrowthRate"/>).</summary>
public sealed record StorageGrowthDto(
    string DatabaseName, decimal CurrentSizeMb, decimal? Size7dAgoMb, decimal? Size30dAgoMb, decimal? Growth7dMb,
    decimal? Growth30dMb, decimal? DailyGrowthRateMb, decimal? GrowthPct30d, bool HasSiblingRow, bool HasLogServiceFile)
{
    /// <summary>The newest snapshot of the server, naive UTC: every row's current size is from it.</summary>
    public DateTime? SnapshotTime { get; init; }

    /// <summary>True when that snapshot is older than the collection should leave it (<see cref="DarlingFinOpsStorageGrowthReader.SnapshotIsOldSql"/>).</summary>
    public bool SnapshotIsOld { get; init; }
}

/// <summary>One table in the ranked object-growth summary. The growth figures are null when the database has only one
/// snapshot in the window, so there is nothing to compare with. A table missing from the earliest snapshot was created
/// since, and counts its whole current size as growth (its percent stays null, because it grew from nothing). The daily rate
/// is over the time between the two snapshots (<see cref="SnapshotGrowthRate"/>).</summary>
public sealed record ObjectSizeGrowthDto(
    string SchemaName, string TableName, decimal CurrentReservedMb, decimal CurrentUsedMb, long TotalRows, int IndexCount,
    decimal? Growth30dMb, decimal? DailyGrowthRateMb, decimal? GrowthPct30d);

/// <summary>One index of one table at its database's latest snapshot. <see cref="LastUserAccess"/> is the monitored
/// server's own wall clock, read verbatim. <see cref="CollectionTime"/> is the snapshot's own stamp, naive UTC: the
/// anchor the read resolved on, projected on the row statement so it names the instant the rows came from.</summary>
public sealed record IndexUsageDto(
    string DatabaseName, string SchemaName, string TableName, string IndexName, string IndexTypeDesc, int IndexId,
    decimal ReservedMb, long TotalRows, long UserSeeks, long UserScans, long UserLookups, long TotalReads, long UserUpdates,
    DateTime? LastUserAccess, string Classification, DateTime CollectionTime);

/// <summary>
/// The FinOps Storage Growth reads and the database-size snapshot probes they share with the viewer's database-size reads.
/// Every method takes the clock reading from the caller.
/// </summary>
public static class DarlingFinOpsStorageGrowthReader
{
    /// <summary>The newest <c>database_size_stats</c> snapshot at or before <paramref name="asOf"/> for one server (#4245).
    /// A windowed probe first, with <c>collection_time</c> between <paramref name="asOf"/> minus two days and <paramref name="asOf"/>, so the planner
    /// excludes every chunk outside that span. It falls back to an unbounded "at or before" probe only when the window is empty (collection stopped
    /// more than two days before <paramref name="asOf"/>). The windowed MAX, when it finds a row, is the true unbounded MAX, so the fallback is never
    /// an approximation. Returns null when no row exists at or before <paramref name="asOf"/>.</summary>
    public static async Task<DateTime?> GetDatabaseSizeSnapshotAtOrBeforeAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime asOf, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var asOfBound = DateTime.SpecifyKind(asOf, DateTimeKind.Unspecified);
        var windowStart = DateTime.SpecifyKind(asOf.AddDays(-2), DateTimeKind.Unspecified);

        await using (var probe = dataSource.CreateCommand(DatabaseSizeSnapshotWindowedProbeSql))
        {
            probe.CommandTimeout = commandTimeoutSeconds;
            probe.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            probe.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = windowStart });
            probe.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = asOfBound });
            var windowed = await probe.ExecuteScalarAsync(cancellationToken);
            if (windowed is DateTime windowedStamp)
            {
                return windowedStamp;
            }
        }

        await using var fallback = dataSource.CreateCommand(DatabaseSizeSnapshotFallbackProbeSql);
        fallback.CommandTimeout = commandTimeoutSeconds;
        fallback.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        fallback.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = asOfBound });
        var unbounded = await fallback.ExecuteScalarAsync(cancellationToken);
        return unbounded is DateTime unboundedStamp ? unboundedStamp : null;
    }

    /// <summary>The words for a blank baseline cell (shown as n/a): no snapshot within a day of <paramref name="days"/> days before the newest one. Null when there is a baseline.</summary>
    public static string? NoBaselineNote(int days, decimal? baselineSizeMb) =>
        baselineSizeMb == null ? $"No sample from {days} days before the newest" : null;

    /// <summary>The note for a database row's blank baselines: "No sample from 7 days before the newest", "No sample from 30 days before the newest", both joined by a semicolon, or null when both exist.</summary>
    public static string? BaselineNote(decimal? size7dAgoMb, decimal? size30dAgoMb)
    {
        var parts = new[] { NoBaselineNote(7, size7dAgoMb), NoBaselineNote(30, size30dAgoMb) }.Where(n => n != null);
        var joined = string.Join("; ", parts);
        return joined.Length == 0 ? null : joined;
    }

    /// <summary>How far from its mark (7 or 30 days before the newest snapshot) a baseline snapshot may be: one day either side. Beyond that (and
    /// an hour of run drift) the grid says there is no sample from that many days before the newest. The table-size read judges its baselines by
    /// the same day (<see cref="GrowthBaselineReach"/>), so a database's 7 days and a table's are one span.</summary>
    public static readonly TimeSpan BaselineTolerance = GrowthBaselineReach.Tolerance;

    /// <summary>
    /// The snapshot NEAREST <paramref name="mark"/> (7 or 30 days before the latest snapshot), only when it is within <see cref="GrowthBaselineReach.SearchTolerance"/>
    /// of the mark and strictly older than <paramref name="latestSnapshot"/>, otherwise null, so Growth % is never measured against a sample far from the mark.
    /// With no snapshot near the mark the grid shows n/a with "No sample from N days before the newest".
    /// </summary>
    public static async Task<DateTime?> GetDatabaseSizeSnapshotNearestAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime mark, DateTime latestSnapshot, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand(DatabaseSizeSnapshotNearestSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(mark, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(latestSnapshot, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<double> { TypedValue = GrowthBaselineReach.SearchTolerance.TotalSeconds });
        return await command.ExecuteScalarAsync(cancellationToken) is DateTime nearest ? nearest : null;
    }

    /// <summary>The nearest-to-the-mark baseline probe. $1 server_id, $2 the mark, $3 the latest snapshot (the baseline must be strictly
    /// older), $4 the tolerance in seconds. The two bounds on <c>collection_time</c> let the planner exclude every chunk outside the
    /// tolerance window before it builds a subplan.</summary>
    public const string DatabaseSizeSnapshotNearestSql = @"
SELECT t
FROM (
    SELECT DISTINCT collection_time AS t
    FROM v_database_size_stats
    WHERE server_id = $1
    AND   collection_time >= $2::timestamp - make_interval(secs => $4)
    AND   collection_time <= $2::timestamp + make_interval(secs => $4)
    AND   collection_time < $3
) AS candidates
ORDER BY abs(EXTRACT(EPOCH FROM (t - $2::timestamp))), t DESC
LIMIT 1";

    /// <summary>The windowed half of <see cref="GetDatabaseSizeSnapshotAtOrBeforeAsync"/>. $1 server_id,
    /// $2 window start, $3 asOf.</summary>
    public const string DatabaseSizeSnapshotWindowedProbeSql = @"
SELECT MAX(collection_time)
FROM v_database_size_stats
WHERE server_id = $1
AND   collection_time > $2
AND   collection_time <= $3";

    /// <summary>The unbounded fallback half of <see cref="GetDatabaseSizeSnapshotAtOrBeforeAsync"/>, reached
    /// only when the windowed probe finds nothing. $1 server_id, $2 asOf.</summary>
    public const string DatabaseSizeSnapshotFallbackProbeSql = @"
SELECT MAX(collection_time)
FROM v_database_size_stats
WHERE server_id = $1
AND   collection_time <= $2";


    /// <summary>The newest <c>database_size_stats</c> snapshot for one server with no upper bound (#4245).
    /// A windowed probe first (<c>collection_time &gt;= now minus two days</c>) so the planner excludes chunks outside it, falling back to an unbounded probe
    /// only when the window is empty. Unlike <see cref="GetDatabaseSizeSnapshotAtOrBeforeAsync"/>, no probe here bounds above by <c>DateTime.UtcNow</c>:
    /// the reader's clock and the collector host's differ, and a snapshot stamped a few minutes ahead of "now" is still the latest.
    /// The windowed MAX, when it finds a row, is the true MAX. Null when the server has no database-size history.</summary>
    public static async Task<DateTime?> GetLatestDatabaseSizeSnapshotAsync(
        NpgsqlDataSource dataSource, int serverId, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var windowStart = DateTime.SpecifyKind(DateTime.UtcNow.AddDays(-2), DateTimeKind.Unspecified);

        await using (var probe = dataSource.CreateCommand(DatabaseSizeLatestSnapshotWindowedProbeSql))
        {
            probe.CommandTimeout = commandTimeoutSeconds;
            probe.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            probe.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = windowStart });
            var windowed = await probe.ExecuteScalarAsync(cancellationToken);
            if (windowed is DateTime windowedStamp)
            {
                return windowedStamp;
            }
        }

        await using var fallback = dataSource.CreateCommand(DatabaseSizeLatestSnapshotFallbackProbeSql);
        fallback.CommandTimeout = commandTimeoutSeconds;
        fallback.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        var unbounded = await fallback.ExecuteScalarAsync(cancellationToken);
        return unbounded is DateTime unboundedStamp ? unboundedStamp : null;
    }

    /// <summary>Binds a nullable snapshot time: SQL NULL when there is none, which every caller here uses to
    /// mean "no snapshot in range" (an equality against NULL matches no row, same as the old correlated
    /// subquery returning no row).</summary>
    private static NpgsqlParameter TimestampOrNull(DateTime? value) =>
        new() { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = value.HasValue ? DateTime.SpecifyKind(value.Value, DateTimeKind.Unspecified) : DBNull.Value };

    /// <summary>The windowed half of <see cref="GetLatestDatabaseSizeSnapshotAsync"/>. $1 server_id, $2 window
    /// start. No upper bound — see the method doc for why a latest read must not have one.</summary>
    public const string DatabaseSizeLatestSnapshotWindowedProbeSql = @"
SELECT MAX(collection_time)
FROM v_database_size_stats
WHERE server_id = $1
AND   collection_time >= $2";

    /// <summary>The fully unbounded fallback half of <see cref="GetLatestDatabaseSizeSnapshotAsync"/>, reached
    /// only when the windowed probe finds nothing. $1 server_id. No <c>asOf</c> bound at all: this IS the old
    /// pre-#4245 statement's semantics (an unqualified <c>MAX(collection_time)</c>), reached only for the rare
    /// stale-or-empty-server case.</summary>
    public const string DatabaseSizeLatestSnapshotFallbackProbeSql = @"
SELECT MAX(collection_time)
FROM v_database_size_stats
WHERE server_id = $1";


    /// <summary>Per-database storage growth vs 7d/30d ago (Storage Growth parent grid). #4245: the three snapshot times are resolved
    /// first (<see cref="GetLatestDatabaseSizeSnapshotAsync"/>, <see cref="GetDatabaseSizeSnapshotNearestAsync"/>) and bound as
    /// literal <c>collection_time</c> values, so no chunk scan is bound-free. A mark with no snapshot binds NULL: "no prior snapshot".
    /// $1 server_id, $2 latest collection_time, $3 the 7-day baseline, $4 the 30-day baseline (either may be null).
    /// <para>A file with no size in the latest snapshot is left out of all three sums (<c>NOT EXISTS</c> against
    /// <c>log_service_files</c>, which binds the same <c>$2</c>). That is the log of an Azure SQL Database Hyperscale database
    /// (<see cref="HyperscaleLogSize"/>), whose older rows can hold a bogus size. A file gone from the latest snapshot still counts on
    /// the past side, as shrinkage. Lite's <c>LocalDataService.StorageGrowthSql</c> is the twin.</para>
    /// <para>Older rows for another database on an Azure SQL Database server hold its USED space as total, later rows the ALLOCATED
    /// size (<see cref="AzureSiblingDatabaseSize"/>).</para>
    /// <para>#5498: a "(whole database)" row for such a database holds data only, where the newest snapshot holds data and log. The
    /// 7-day and 30-day sums leave EVERY such row out (<c>ExcludeAllSiblingRows</c>). The latest sum leaves out only the old shape with
    /// no used space (<c>ExcludePreFixRows</c>). With no comparable older row the past size is blank and growth n/a (null).</para>
    /// <para>The <c>latest</c> CTE flags databases whose size leaves the log out: <c>has_sibling_row</c>
    /// (<see cref="AzureSiblingDatabaseSize.RowPredicate"/>) and <c>has_log_service_file</c>. The row's <c>Note</c> says
    /// which.</para></summary>
    public const string StorageGrowthSql = @"
WITH log_service_files AS (
    SELECT
        database_name,
        file_id
    FROM v_database_size_stats
    WHERE server_id = $1
    AND   collection_time = $2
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
    AND   s.collection_time = $2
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
    AND   s.collection_time = $3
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
    AND   s.collection_time = $4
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

    /// <summary>Whether a <c>database_size_stats</c> snapshot is older than the server's collection should leave it (#13906).
    /// $1 server_id, $2 the snapshot, $3 now, both naive UTC.</summary>
    public static readonly string SnapshotIsOldSql =
        "SELECT $2::timestamp < " + CollectorFreshnessSql.Cutoff(
            "database_size_stats", SizeSnapshotAge.IntervalMultiplier, "$1", "$3::timestamp", SizeSnapshotAge.FloorMinutes.ToString(CultureInfo.InvariantCulture));

    private static async Task<bool> SnapshotIsOldAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime snapshot, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        /* The bound is never shorter than the floor, so a snapshot inside it needs no schedule read. */
        if (now - snapshot <= TimeSpan.FromMinutes(SizeSnapshotAge.FloorMinutes)) return false;

        await using var command = dataSource.CreateCommand(SnapshotIsOldSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(snapshot, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = now });
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    public static async Task<List<StorageGrowthDto>> GetStorageGrowthAsync(
        NpgsqlDataSource dataSource, int serverId, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var items = new List<StorageGrowthDto>();

        var latestSnapshot = await GetLatestDatabaseSizeSnapshotAsync(dataSource, serverId, commandTimeoutSeconds, cancellationToken);
        if (latestSnapshot is null)
        {
            return items;
        }

        /* The marks count back from the latest snapshot, not from now, so growth spans 7 or 30 days however old that snapshot is
           (#13890). Each baseline is the snapshot nearest its mark and within a day of it. With none that near it is null (n/a, "No
           sample from N days before the newest"). */
        var past7Snapshot = await GetDatabaseSizeSnapshotNearestAsync(dataSource, serverId, latestSnapshot.Value.AddDays(-GrowthBaselineReach.ShortWindowDays), latestSnapshot.Value, commandTimeoutSeconds, cancellationToken);
        var past30Snapshot = await GetDatabaseSizeSnapshotNearestAsync(dataSource, serverId, latestSnapshot.Value.AddDays(-GrowthBaselineReach.LongWindowDays), latestSnapshot.Value, commandTimeoutSeconds, cancellationToken);

        var snapshotIsOld = await SnapshotIsOldAsync(dataSource, serverId, latestSnapshot.Value, commandTimeoutSeconds, cancellationToken);

        await using var command = dataSource.CreateCommand(StorageGrowthSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = latestSnapshot.Value });
        command.Parameters.Add(TimestampOrNull(past7Snapshot));
        command.Parameters.Add(TimestampOrNull(past30Snapshot));

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            decimal? growth7d = reader.IsDBNull(4) ? null : Convert.ToDecimal(reader.GetValue(4));
            decimal? growth30d = reader.IsDBNull(5) ? null : Convert.ToDecimal(reader.GetValue(5));
            items.Add(new StorageGrowthDto(
                DatabaseName: reader.IsDBNull(0) ? "" : reader.GetString(0),
                CurrentSizeMb: reader.IsDBNull(1) ? 0m : Convert.ToDecimal(reader.GetValue(1)),
                Size7dAgoMb: reader.IsDBNull(2) ? null : Convert.ToDecimal(reader.GetValue(2)),
                Size30dAgoMb: reader.IsDBNull(3) ? null : Convert.ToDecimal(reader.GetValue(3)),
                Growth7dMb: growth7d,
                Growth30dMb: growth30d,
                DailyGrowthRateMb: growth30d is not null && past30Snapshot is DateTime from30d ? SnapshotGrowthRate.PerDay(growth30d, from30d, latestSnapshot.Value)
                    : past7Snapshot is DateTime from7d ? SnapshotGrowthRate.PerDay(growth7d, from7d, latestSnapshot.Value) : null,
                GrowthPct30d: reader.IsDBNull(6) ? null : Convert.ToDecimal(reader.GetValue(6)),
                HasSiblingRow: !reader.IsDBNull(7) && reader.GetBoolean(7),
                HasLogServiceFile: !reader.IsDBNull(8) && reader.GetBoolean(8))
            {
                SnapshotTime = latestSnapshot.Value,
                SnapshotIsOld = snapshotIsOld,
            });
        }
        return items;
    }

    /// <summary>
    /// The latest and earliest collection_time in the window for a server and database, computed once (#4227) and passed as exact instants to the
    /// reads below. The earliest is the growth's start only when <see cref="ObjectGrowthBaselineSql"/> finds none. $1 server_id, $2 database, $3 window start.
    /// NULL/NULL when nothing in v_index_object_stats matches, and the caller short-circuits to empty.
    /// </summary>
    public const string ObjectGrowthBoundsSql = @"
SELECT MAX(collection_time) AS latest_time, MIN(collection_time) AS earliest_time
FROM v_index_object_stats
WHERE server_id = $1 AND database_name = $2 AND collection_time >= $3";

    /// <summary>
    /// The database's snapshot nearest the window's mark, the later one on a tie: the rule of <see cref="DarlingTableSizeGrowthReader.Sql"/>.
    /// $1 server_id, $2 database, $3 the mark, $4 and $5 the ends of the search, $6 the latest instant. The ends are bound as values so the
    /// planner leaves out every other chunk.
    /// </summary>
    public const string ObjectGrowthBaselineSql = @"
SELECT collection_time
FROM v_index_object_stats
WHERE server_id = $1 AND database_name = $2 AND collection_time >= $4 AND collection_time <= $5 AND collection_time < $6
ORDER BY GREATEST(collection_time - $3, $3 - collection_time), collection_time DESC
LIMIT 1";

    /// <summary>Ranked top-N object growth summary for the object drill (#1138 §3A). $1 server_id, $2 database, $3 latest instant, $4 baseline instant, $5 topN. The baseline comes from <see cref="ObjectGrowthBaselineSql"/>, else <see cref="ObjectGrowthBoundsSql"/>. Every row's object_count is the number of tables ranked, before the LIMIT (#13954).</summary>
    public const string ObjectGrowthSummarySql = @"
WITH latest AS (
    SELECT schema_name, table_name,
        SUM(reserved_mb) AS cur_reserved_mb,
        SUM(used_mb) AS cur_used_mb,
        MAX(total_rows) AS cur_rows,
        COUNT(*) AS index_count
    FROM v_index_object_stats
    WHERE server_id = $1 AND database_name = $2 AND collection_time = $3
    GROUP BY schema_name, table_name
),
earliest AS (
    SELECT schema_name, table_name, SUM(reserved_mb) AS e_reserved_mb
    FROM v_index_object_stats
    WHERE server_id = $1 AND database_name = $2 AND collection_time = $4
    GROUP BY schema_name, table_name
)
SELECT
    l.schema_name,
    l.table_name,
    l.cur_reserved_mb,
    l.cur_used_mb,
    l.cur_rows,
    l.index_count,
    l.cur_reserved_mb - COALESCE(e.e_reserved_mb, 0) AS growth_mb,
    COUNT(*) OVER () AS object_count
FROM latest l
LEFT JOIN earliest e ON e.schema_name = l.schema_name AND e.table_name = l.table_name
ORDER BY growth_mb DESC NULLS LAST, l.cur_reserved_mb DESC NULLS LAST, l.schema_name, l.table_name
LIMIT $5";

    /// <summary>Daily reserved-MB series for the ranked top-N objects (heatmap). $1 server_id, $2 database, $3 window start, $4 latest instant, $5 baseline instant, $6 topN (the instants of <see cref="ObjectGrowthSummarySql"/>), $7 the days' labels (date[]), $8 their starts and $9 their ends (timestamp[], naive UTC, half-open): one element per <see cref="DayBucket"/>. Each snapshot lands in the day whose range holds it, and a day shows its last snapshot of the database, so a table missing from that one has no value that day (#13332). A column is a day of the caller's calendar: UTC, or the selected time display's.</summary>
    public const string ObjectGrowthSeriesSql = @"
WITH latest AS (
    SELECT schema_name, table_name, SUM(reserved_mb) AS cur_reserved_mb
    FROM v_index_object_stats
    WHERE server_id = $1 AND database_name = $2 AND collection_time = $4
    GROUP BY schema_name, table_name
),
earliest AS (
    SELECT schema_name, table_name, SUM(reserved_mb) AS e_reserved_mb
    FROM v_index_object_stats
    WHERE server_id = $1 AND database_name = $2 AND collection_time = $5
    GROUP BY schema_name, table_name
),
ranked AS (
    SELECT l.schema_name, l.table_name,
        l.cur_reserved_mb - COALESCE(e.e_reserved_mb, 0) AS growth_mb
    FROM latest l
    LEFT JOIN earliest e ON e.schema_name = l.schema_name AND e.table_name = l.table_name
    ORDER BY growth_mb DESC NULLS LAST, l.cur_reserved_mb DESC NULLS LAST, l.schema_name, l.table_name
    LIMIT $6
),
days AS (
    SELECT day, start_utc, end_utc
    FROM unnest($7::date[], $8::timestamp[], $9::timestamp[]) AS d(day, start_utc, end_utc)
),
/* One row per snapshot and ranked table, and one row (NULL names) for all other tables, which keeps every snapshot of the database visible in one pass (#13332). */
per_snapshot AS (
    SELECT ios.collection_time, r.schema_name, r.table_name, SUM(ios.reserved_mb) AS reserved_mb
    FROM v_index_object_stats ios
    LEFT JOIN ranked r ON r.schema_name = ios.schema_name AND r.table_name = ios.table_name
    WHERE ios.server_id = $1 AND ios.database_name = $2 AND ios.collection_time >= $3
    GROUP BY ios.collection_time, r.schema_name, r.table_name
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

    /// <summary>
    /// Object-growth heatmap data for one database (#1138 §3A), with samples bucketed by UTC day, the day a caller with no display (such as the MCP tools) names:
    /// the UTC days of the window, from <paramref name="windowStart"/> to <paramref name="daysBack"/> days after it.
    /// </summary>
    public static Task<ObjectGrowthHeatmap<ObjectSizeGrowthDto>> GetObjectGrowthHeatmapDataAsync(
        NpgsqlDataSource dataSource, int serverId, string databaseName, DateTime windowStart, int daysBack, int topN,
        int commandTimeoutSeconds, CancellationToken cancellationToken) =>
        GetObjectGrowthHeatmapDataAsync(
            dataSource, serverId, databaseName, windowStart, daysBack,
            DarlingFinOpsUtilizationReader.UtcDays(windowStart, windowStart.AddDays(daysBack)), topN, commandTimeoutSeconds, cancellationToken);

    /// <summary>
    /// Object-growth heatmap data for one database (#1138 §3A): the ranked top-N summary rows and the long-form daily reserved-MB samples (pivoted
    /// by FinOpsHeatmapBuilder). Two pooled commands, as Lite splits them for DuckDB's one-result-set-per-command limit.
    /// <paramref name="windowStart"/> is the naive-UTC window start. The growth runs from the snapshot nearest <paramref name="daysBack"/> days before
    /// the database's newest one, which can lie before the first day, or from the earliest inside the window when none is within reach.
    /// <paramref name="days"/> are the days the samples are bucketed by (<see cref="DayBucket"/>): UTC days for a caller with no display, the selected time display's days for the Viewer.
    /// </summary>
    public static async Task<ObjectGrowthHeatmap<ObjectSizeGrowthDto>> GetObjectGrowthHeatmapDataAsync(
        NpgsqlDataSource dataSource, int serverId, string databaseName, DateTime windowStart, int daysBack, IReadOnlyList<DayBucket> days, int topN,
        int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var objects = new List<ObjectSizeGrowthDto>();
        var samples = new List<FinOpsObjectDaySample>();
        var objectCount = 0;

        /* #4227: bounds computed once, then handed to both statements below as exact instants instead of
           each re-deriving them via its own `bounds` CTE. */
        DateTime? latestTime;
        DateTime? earliestTime;

        await using (var boundsCommand = dataSource.CreateCommand(ObjectGrowthBoundsSql))
        {
            boundsCommand.CommandTimeout = commandTimeoutSeconds;
            boundsCommand.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            boundsCommand.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName });
            boundsCommand.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = windowStart });

            await using var reader = await boundsCommand.ExecuteReaderAsync(cancellationToken);
            await reader.ReadAsync(cancellationToken); /* MAX/MIN with no GROUP BY always returns one row. */
            latestTime = reader.IsDBNull(0) ? null : reader.GetDateTime(0);
            earliestTime = reader.IsDBNull(1) ? null : reader.GetDateTime(1);
        }

        /* No v_index_object_stats row in the window (collection hasn't started, or stopped before the window
           started) — both old statements' `collection_time = (SELECT ... FROM bounds)` matched nothing in
           that case, so this is the same empty result without issuing either statement. */
        if (latestTime is not DateTime latest || earliestTime is not DateTime baseline)
        {
            return new(objects, samples, null, null, objectCount);
        }

        var mark = latest.AddDays(-daysBack);
        await using (var baselineCommand = dataSource.CreateCommand(ObjectGrowthBaselineSql))
        {
            baselineCommand.CommandTimeout = commandTimeoutSeconds;
            baselineCommand.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            baselineCommand.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName });
            baselineCommand.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = mark });
            baselineCommand.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = mark - GrowthBaselineReach.SearchTolerance });
            baselineCommand.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = mark + GrowthBaselineReach.SearchTolerance });
            baselineCommand.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = latest });
            if (await baselineCommand.ExecuteScalarAsync(cancellationToken) is DateTime nearest) baseline = nearest;
        }

        days = DarlingFinOpsUtilizationReader.DaysThrough(days, latest);

        await using (var command = dataSource.CreateCommand(ObjectGrowthSummarySql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = latest });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = baseline });
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = topN });

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                objectCount = Convert.ToInt32(reader.GetValue(7), CultureInfo.InvariantCulture);
                var current = reader.IsDBNull(2) ? 0m : Convert.ToDecimal(reader.GetValue(2));
                /* One snapshot only: null, not 0. A table missing from the baseline snapshot was created since and counts its whole size (its percent stays null: it grew from nothing); an existing table whose baseline size is NULL also counts its whole current size, because COALESCE treats it like a new table, and that is rare. */
                decimal? growth = reader.IsDBNull(6) || latest == baseline ? null : Convert.ToDecimal(reader.GetValue(6));
                objects.Add(new ObjectSizeGrowthDto(
                    SchemaName: reader.IsDBNull(0) ? "" : reader.GetString(0),
                    TableName: reader.IsDBNull(1) ? "" : reader.GetString(1),
                    CurrentReservedMb: current,
                    CurrentUsedMb: reader.IsDBNull(3) ? 0m : Convert.ToDecimal(reader.GetValue(3)),
                    TotalRows: reader.IsDBNull(4) ? 0L : Convert.ToInt64(reader.GetValue(4)),
                    IndexCount: reader.IsDBNull(5) ? 0 : Convert.ToInt32(reader.GetValue(5)),
                    Growth30dMb: growth,
                    DailyGrowthRateMb: SnapshotGrowthRate.PerDay(growth, baseline, latest),
                    GrowthPct30d: growth is decimal g2 && current - g2 > 0 ? g2 * 100m / (current - g2) : null));
            }
        }

        await using (var command = dataSource.CreateCommand(ObjectGrowthSeriesSql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = windowStart });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = latest });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = baseline });
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = topN });
            DarlingFinOpsUtilizationReader.AddDayBuckets(command, days);

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var schema = reader.IsDBNull(0) ? "" : reader.GetString(0);
                var table = reader.IsDBNull(1) ? "" : reader.GetString(1);
                var day = reader.IsDBNull(2) ? DateTime.MinValue : reader.GetDateTime(2);
                var reservedMb = reader.IsDBNull(3) ? 0d : Convert.ToDouble(reader.GetValue(3));
                samples.Add(new FinOpsObjectDaySample(FinOpsHeatmapBuilder.ObjectKey(schema, table), day, reservedMb));
            }
        }

        return new(objects, samples, baseline == latest ? null : baseline, latest, objectCount);
    }

    /// <summary>Per-index size + usage for one object at its database's latest snapshot (Storage Growth index drill).
    /// $1 server_id, $2 database, $3 schema, $4 table, $5 collection_time: the database's newest snapshot
    /// <see cref="GetLatestObjectIndexSnapshotAsync"/> resolved first, bound as a literal so the planner excludes every
    /// other chunk at plan time (#8013).</summary>
    public const string ObjectIndexDetailSql = @"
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
FROM v_index_object_stats
WHERE server_id = $1
AND   database_name = $2
AND   schema_name = $3
AND   table_name = $4
AND   collection_time = $5
ORDER BY index_id";

    /// <summary>The windowed half of <see cref="GetLatestObjectIndexSnapshotAsync"/>: $1 server_id, $2 database, $3 window
    /// start. No upper bound, for the reason <see cref="DatabaseSizeLatestSnapshotWindowedProbeSql"/> has none.</summary>
    public const string ObjectIndexSnapshotWindowedProbeSql = @"
SELECT MAX(collection_time)
FROM v_index_object_stats
WHERE server_id = $1
AND   database_name = $2
AND   collection_time >= $3";

    /// <summary>The unbounded fallback half of <see cref="GetLatestObjectIndexSnapshotAsync"/>, reached only when the windowed
    /// probe finds nothing. $1 server_id, $2 database.</summary>
    public const string ObjectIndexSnapshotFallbackProbeSql = @"
SELECT MAX(collection_time)
FROM v_index_object_stats
WHERE server_id = $1
AND   database_name = $2";

    /// <summary>#8013: one database's newest <c>index_object_stats</c> snapshot, the anchor <see cref="ObjectIndexDetailSql"/>
    /// binds. A windowed probe first (three days, one missed daily run still inside it), falling back to an unbounded probe
    /// only when the window is empty, so the result equals an unbounded <c>MAX(collection_time)</c> in every case. Null when
    /// the database has no index history.</summary>
    public static async Task<DateTime?> GetLatestObjectIndexSnapshotAsync(
        NpgsqlDataSource dataSource, int serverId, string databaseName, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var windowStart = DateTime.SpecifyKind(DateTime.UtcNow.AddDays(-3), DateTimeKind.Unspecified);

        await using (var probe = dataSource.CreateCommand(ObjectIndexSnapshotWindowedProbeSql))
        {
            probe.CommandTimeout = commandTimeoutSeconds;
            probe.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            probe.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName });
            probe.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = windowStart });
            if (await probe.ExecuteScalarAsync(cancellationToken) is DateTime windowedStamp)
            {
                return windowedStamp;
            }
        }

        await using var fallback = dataSource.CreateCommand(ObjectIndexSnapshotFallbackProbeSql);
        fallback.CommandTimeout = commandTimeoutSeconds;
        fallback.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        fallback.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName });
        return await fallback.ExecuteScalarAsync(cancellationToken) is DateTime unboundedStamp ? unboundedStamp : null;
    }

    public static async Task<List<IndexUsageDto>> GetObjectIndexDetailAsync(
        NpgsqlDataSource dataSource, int serverId, string databaseName, string schemaName, string tableName,
        int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var items = new List<IndexUsageDto>();
        var snapshotTime = await GetLatestObjectIndexSnapshotAsync(dataSource, serverId, databaseName, commandTimeoutSeconds, cancellationToken);
        if (snapshotTime is null)
        {
            return items;
        }

        await using var command = dataSource.CreateCommand(ObjectIndexDetailSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = schemaName });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = tableName });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(snapshotTime.Value, DateTimeKind.Unspecified) });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new IndexUsageDto(
                DatabaseName: reader.IsDBNull(0) ? "" : reader.GetString(0),
                SchemaName: reader.IsDBNull(1) ? "" : reader.GetString(1),
                TableName: reader.IsDBNull(2) ? "" : reader.GetString(2),
                IndexName: reader.IsDBNull(3) ? "(heap)" : reader.GetString(3),
                IndexTypeDesc: reader.IsDBNull(4) ? "" : reader.GetString(4),
                IndexId: reader.IsDBNull(5) ? 0 : Convert.ToInt32(reader.GetValue(5)),
                ReservedMb: reader.IsDBNull(6) ? 0m : Convert.ToDecimal(reader.GetValue(6)),
                TotalRows: reader.IsDBNull(7) ? 0L : Convert.ToInt64(reader.GetValue(7)),
                UserSeeks: reader.IsDBNull(8) ? 0L : Convert.ToInt64(reader.GetValue(8)),
                UserScans: reader.IsDBNull(9) ? 0L : Convert.ToInt64(reader.GetValue(9)),
                UserLookups: reader.IsDBNull(10) ? 0L : Convert.ToInt64(reader.GetValue(10)),
                TotalReads: reader.IsDBNull(11) ? 0L : Convert.ToInt64(reader.GetValue(11)),
                UserUpdates: reader.IsDBNull(12) ? 0L : Convert.ToInt64(reader.GetValue(12)),
                /* last_user_seek/scan/lookup/update (sys.dm_db_index_usage_stats) are SERVER-LOCAL in the
                   store, not naive UTC, so this GREATEST is read verbatim like Lite — NOT through
                   ViewerTimeHelper.ForDisplay (which assumes naive UTC and, in Local/Server mode, would shift it). */
                LastUserAccess: reader.IsDBNull(13) ? null : reader.GetDateTime(13),
                Classification: reader.IsDBNull(14) ? "" : reader.GetString(14),
                /* collection_time is the store's naive UTC stamp; the anchor equality makes it non-null. */
                CollectionTime: DateTime.SpecifyKind(reader.GetDateTime(15), DateTimeKind.Utc)));
        }
        return items;
    }
}
