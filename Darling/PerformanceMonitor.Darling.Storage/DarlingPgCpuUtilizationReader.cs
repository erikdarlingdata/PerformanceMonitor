/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The High CPU alert's read (#2719): the latest <c>pg_cpu_utilization</c> reading within a freshness bound, like
/// <see cref="DarlingPostgresAlertReadAdapter"/>.
/// <para>Raw CPU is percent of allocated capacity and the alert uses percent of the ceiling (#3281), both off one row.</para>
/// </summary>
public static class DarlingPgCpuUtilizationReader
{
    /// <summary>
    /// How old a reading may be and still count. Tolerates one missed collector cycle, and is narrower than
    /// <see cref="DarlingPostgresAlertReadAdapter.Freshness"/> because CPU moves fast.
    /// <para>Public because <c>DarlingFleetReader</c> shares it (#3267), so alert and fleet card agree (#2473).</para>
    /// </summary>
    public static readonly TimeSpan Freshness = TimeSpan.FromMinutes(CollectorScheduleDefaults.CpuReadingFreshnessFloorMinutes);

    internal const string LatestCpuSql = """
        SELECT cpu_percent, sample_time, acu_utilization_percent, serverless_capacity_acu, max_configured_acu
        FROM pg_cpu_utilization
        WHERE server_id = $1
        AND   sample_time >= $2
        AND   cpu_percent IS NOT NULL
        ORDER BY sample_time DESC
        LIMIT 1
        """;

    /// <summary>
    /// How far back the "has this target ever published a capacity figure" read looks (#7082). A serverless instance publishes ACU
    /// on nearly every minute, so a week with none of the three capacity columns is a provisioned instance. Bounded so the read
    /// stays an index range on <c>(server_id, collection_time)</c>.
    /// </summary>
    public static readonly TimeSpan CapacityHistoryLookback = TimeSpan.FromDays(7);

    /// <summary>
    /// How much stored history a target needs before "no capacity figure in it" means anything (#7082). A serverless target added
    /// an hour ago has no ACU point yet and would page on percent of allocated CPU (#3281).
    /// </summary>
    public static readonly TimeSpan MinimumHistoryForProvisioned = TimeSpan.FromMinutes(60);

    /// <summary>The fleet card's own columns at the target's newest reading, so the alert and the card judge the hour at the same instant (#13481).</summary>
    internal const string CapacityHistorySql = "SELECT " + CapacityHistoryColumns + """

        FROM pg_cpu_utilization c
        WHERE c.server_id = $1
        AND   c.collection_time >= $2
        AND   c.cpu_percent IS NOT NULL
        ORDER BY c.collection_time DESC, c.sample_time DESC
        LIMIT 1
        """;

    /// <summary>
    /// True when samples in <see cref="CapacityHistoryLookback"/> carry no capacity figure at all (#7082), how provisioned
    /// RDS or Aurora PostgreSQL looks. One serverless minute missing a point is not this, and history shorter than
    /// <see cref="MinimumHistoryForProvisioned"/> is unknown, so false.
    /// </summary>
    /// <param name="waiveHistoryFloor">For a target already believed plain RDS (#12274): skips the history floor. Stored
    /// samples stay the authority, since the Aurora probe treats any error as "not Aurora".</param>
    public static async Task<bool> IsKnownProvisionedAsync(
        NpgsqlDataSource postgres, int serverId, DateTime nowUtc, bool waiveHistoryFloor = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(CapacityHistorySql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(nowUtc - CapacityHistoryLookback, DateTimeKind.Unspecified));

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return false;
        }

        return FleetCpuProvenance.IsKnownProvisioned(
            isAurora: !waiveHistoryFloor, hasCapacityHistory: reader.GetBoolean(0), hasHourOfHistory: reader.GetBoolean(1));
    }

    /// <summary>
    /// The two SELECT-list columns for a card read over <c>pg_cpu_utilization c</c> (#12274, #13481), the inputs of
    /// <see cref="FleetCpuProvenance.IsKnownProvisioned"/> before the card's own row: whether a row of this server in the
    /// <see cref="CapacityHistoryLookback"/> carries a capacity figure, and whether one is at least
    /// <see cref="MinimumHistoryForProvisioned"/> old. The outer table must be aliased <c>c</c>.
    /// </summary>
    public const string CapacityHistoryColumns = """
        EXISTS (SELECT 1
                FROM pg_cpu_utilization h
                WHERE h.server_id = c.server_id
                AND   h.collection_time >= c.collection_time - interval '7 days'
                AND   (h.acu_utilization_percent IS NOT NULL
                       OR h.serverless_capacity_acu IS NOT NULL
                       OR h.max_configured_acu IS NOT NULL)) AS has_capacity_history,
        EXISTS (SELECT 1
                FROM pg_cpu_utilization o
                WHERE o.server_id = c.server_id
                AND   o.collection_time >= c.collection_time - interval '7 days'
                AND   o.collection_time <= c.collection_time - interval '60 minutes') AS has_hour_of_history
        """;

    /// <param name="CpuPercent">Percent of the currently allocated capacity, not saturation on serverless (#3281).</param>
    /// <param name="AcuUtilizationPercent">Percent of the configured ceiling, which the High CPU alert thresholds. A null must
    /// not fall back to <paramref name="CpuPercent"/>.</param>
    /// <param name="ServerlessCapacityAcu">ACU allocated at this sample.</param>
    /// <param name="MaxConfiguredAcu">The configured ACU ceiling at this sample.</param>
    /// <remarks>The capacity members have no default: absent means "not measured" and must not be reachable by omission.</remarks>
    public sealed record CpuReading(
        double CpuPercent,
        DateTime SampleTimeUtc,
        double? AcuUtilizationPercent,
        double? ServerlessCapacityAcu,
        double? MaxConfiguredAcu);

    public static async Task<CpuReading?> GetLatestAsync(
        NpgsqlDataSource postgres, int serverId, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(LatestCpuSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* Naive UTC at the bind, matching every other PG store comparison against the naive `timestamp`
           columns — see DarlingPgSessionStatesReader's identical comment for why Kind=Utc would silently
           shift this. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(nowUtc - Freshness, DateTimeKind.Unspecified));

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new CpuReading(
            reader.GetDouble(0),
            DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc),
            /* Each capacity column independently nullable: Performance Insights returns a data point with
               a null value for a period it has no sample for, and the ingestor stores that as NULL rather
               than 0 (a 0 here would read as measured headroom). */
            reader.IsDBNull(2) ? null : reader.GetDouble(2),
            reader.IsDBNull(3) ? null : reader.GetDouble(3),
            reader.IsDBNull(4) ? null : reader.GetDouble(4));
    }

    /// <summary>
    /// The most samples one persistence-gate pass will consume (#3282). Performance Insights is queried at a 60-second period and
    /// <c>pg_cpu_utilization</c> is collected every five minutes, so a batch is about five samples. This caps how many rows a pass
    /// carries after a longer gap. The gate's counters saturate at their thresholds, so a larger batch cannot change the outcome.
    /// </summary>
    public const int GateBatchLimit = 32;

    internal const string SamplesSinceSql = """
        SELECT sample_time, cpu_percent, acu_utilization_percent, serverless_capacity_acu, max_configured_acu,
               memory_total_bytes, memory_free_bytes, memory_cached_bytes, memory_buffers_bytes, memory_active_bytes,
               configured_memory_bytes
        FROM pg_cpu_utilization
        WHERE server_id = $1
        AND   sample_time > $2
        AND   cpu_percent IS NOT NULL
        ORDER BY sample_time
        LIMIT $3
        """;

    /// <summary>
    /// Every reading newer than <paramref name="afterUtc"/>, oldest first, for the High CPU persistence gate (#3282).
    /// <para>The batch, not the latest: several samples land per collection, and counting only one would stretch the
    /// consecutive-breach test. Same as SQL Server (#5642).</para>
    /// <para>Floored at <c>nowUtc - <see cref="Freshness"/></c>, as in <see cref="GetLatestAsync"/>.</para>
    /// </summary>
    public static async Task<System.Collections.Generic.List<CpuSample>> GetSamplesSinceAsync(
        NpgsqlDataSource postgres, int serverId, DateTime? afterUtc, DateTime nowUtc,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var floor = nowUtc - Freshness;
        var after = afterUtc.HasValue && afterUtc.Value > floor ? afterUtc.Value : floor;

        var samples = new System.Collections.Generic.List<CpuSample>();
        await using var command = postgres.CreateCommand(SamplesSinceSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* Naive UTC at the bind, like every other comparison against the naive `timestamp` columns. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(after, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(GateBatchLimit);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            samples.Add(new CpuSample(
                DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                reader.GetDouble(1),
                reader.IsDBNull(2) ? null : reader.GetDouble(2),
                reader.IsDBNull(3) ? null : reader.GetDouble(3),
                reader.IsDBNull(4) ? null : reader.GetDouble(4),
                /* #9501: the "Capacity at ceiling" alert reports free plus cached memory at the start and end of a held run, so
                   this read carries the host-memory columns the way the served read does. */
                ReadHostMemory(reader)));
        }

        return samples;
    }

    /// <summary>The oldest sample a late ingestor run stores, so a sample's <c>collection_time</c> is at most this far after its
    /// <c>sample_time</c>. The windowed reads bound <c>collection_time</c> by it to skip chunks (#13389).</summary>
    public static readonly TimeSpan LongestCatchup = TimeSpan.FromHours(24);

    /// <summary>The rows of a composed panel (#13879): every server's samples in <c>[start, end]</c>, a sample stored twice read once, with
    /// the time each was measured at as <c>collection_time</c>. <c>sample_time</c> is the platform's own UTC, so it needs no correction.</summary>
    /// <param name="start">The window start's placeholder.</param>
    /// <param name="end">The window end's placeholder.</param>
    /// <param name="serverScope">A predicate on the stored row under the alias <c>f</c>, or null for every server.</param>
    public static string PanelRows(string start, string end, string? serverScope) => $"""
        (
            SELECT DISTINCT ON (f.server_id, f.sample_time) f.server_id, f.server_name, f.sample_time AS collection_time,
                f.cpu_percent, f.acu_utilization_percent, f.serverless_capacity_acu, f.max_configured_acu
            FROM collect.pg_cpu_utilization AS f
            WHERE f.sample_time >= {start}
            AND   f.sample_time <= {end}
            AND   f.collection_time >= {start}
            AND   f.collection_time <= {end}::timestamp + {LongestCatchupSql}{(serverScope is null ? "" : $"\n            AND   {serverScope}")}
            ORDER BY f.server_id, f.sample_time, f.collection_time
        )
        """;

    private static readonly string LongestCatchupSql =
        string.Create(System.Globalization.CultureInfo.InvariantCulture, $"INTERVAL '{LongestCatchup.TotalHours} hours'");

    /// <summary>
    /// The served read carries the V136 host-memory columns beside the CPU row (#3809), so an operator sent to
    /// <c>get_pg_cpu_utilization</c> by the memory facts finds memory on it. The gate batch read (<see cref="SamplesSinceSql"/>)
    /// carries them too (#9501), for the "Capacity at ceiling" alert's detail. The single-latest read (<see cref="LatestCpuSql"/>)
    /// leaves them out: it only answers "is the condition still standing".
    /// </summary>
    internal static readonly string HistorySql = $"""
        SELECT sample_time, cpu_percent, acu_utilization_percent, serverless_capacity_acu, max_configured_acu,
               memory_total_bytes, memory_free_bytes, memory_cached_bytes, memory_buffers_bytes, memory_active_bytes,
               configured_memory_bytes, memory_percent
        FROM pg_cpu_utilization
        WHERE server_id = $1
        AND   sample_time > $2
        AND   sample_time <= $3
        AND   collection_time > $2
        AND   collection_time <= $3 + {LongestCatchupSql}
        AND   cpu_percent IS NOT NULL
        ORDER BY sample_time
        """;

    /// <summary>
    /// One row's V136 host-memory columns, every member nullable: a pre-V136 row, or a Performance Insights endpoint without
    /// <c>os.memory.*</c>, has them NULL, which means "not measured" and not 0. Bytes, as stored. The collector's
    /// <c>HostMemorySample</c> is the same six in the analysis project, which cannot see this type.
    /// </summary>
    public sealed record HostMemory(
        long? TotalBytes,
        long? FreeBytes,
        long? CachedBytes,
        long? BuffersBytes,
        long? ActiveBytes,
        long? ConfiguredBytes);

    /// <param name="CpuPercent">Percent of the capacity currently allocated (#3281).</param>
    /// <param name="AcuUtilizationPercent">Percent of the configured ceiling, null without a capacity sample.</param>
    /// <param name="ServerlessCapacityAcu">ACU allocated at this minute, or null.</param>
    /// <param name="MaxConfiguredAcu">The configured ACU ceiling at this minute, or null.</param>
    /// <param name="Memory">V136 host memory on <see cref="GetHistoryAsync"/> and <see cref="GetSamplesSinceAsync"/> (#9501).
    /// Null means the read does not carry memory, unlike a record with null members. Not defaulted.</param>
    /// <param name="MemoryPercent">Percent of memory in use, which Azure Monitor reports in place of bytes (#12299). Only <see cref="GetHistoryAsync"/> reads it.</param>
    public sealed record CpuSample(
        DateTime SampleTimeUtc,
        double CpuPercent,
        double? AcuUtilizationPercent,
        double? ServerlessCapacityAcu,
        double? MaxConfiguredAcu,
        HostMemory? Memory,
        double? MemoryPercent = null);

    private static HostMemory ReadHostMemory(NpgsqlDataReader reader) => new(
        TotalBytes: reader.IsDBNull(5) ? null : reader.GetInt64(5),
        FreeBytes: reader.IsDBNull(6) ? null : reader.GetInt64(6),
        CachedBytes: reader.IsDBNull(7) ? null : reader.GetInt64(7),
        BuffersBytes: reader.IsDBNull(8) ? null : reader.GetInt64(8),
        ActiveBytes: reader.IsDBNull(9) ? null : reader.GetInt64(9),
        ConfiguredBytes: reader.IsDBNull(10) ? null : reader.GetInt64(10));

    /// <summary>The served read (#2629, #2719): every reading taken in a window, by <c>sample_time</c>, for
    /// <c>get_pg_cpu_utilization</c>. A run after an outage stores hours of samples under one <c>collection_time</c> (#13389).</summary>
    public static async Task<System.Collections.Generic.List<CpuSample>> GetHistoryAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var samples = new System.Collections.Generic.List<CpuSample>();
        await using var command = postgres.CreateCommand(HistorySql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            samples.Add(new CpuSample(
                DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                reader.GetDouble(1),
                reader.IsDBNull(2) ? null : reader.GetDouble(2),
                reader.IsDBNull(3) ? null : reader.GetDouble(3),
                reader.IsDBNull(4) ? null : reader.GetDouble(4),
                ReadHostMemory(reader),
                reader.IsDBNull(11) ? null : reader.GetDouble(11)));
        }

        return samples;
    }

    /// <summary>One bucketed point (#4193, the TrendBuckets contract #3897). CPU and ACU are averaged with each bucket's peak kept
    /// beside it so a saturation minute survives a wide bucket, and the capacity trio stays averaged. The memory pressure pair
    /// (<see cref="Memory"/>'s <c>FreeBytes</c>/<c>ActiveBytes</c>) takes the bucket's worst sample (minimum free, maximum active) so
    /// a brief spike is not smoothed away. The other four memory columns stay averaged. <see cref="MemoryPercent"/>, Azure's figure, is the
    /// bucket's highest sample.</summary>
    public sealed record CpuBucketPoint(
        DateTime BucketStartUtc,
        double CpuPercent,
        double? PeakCpuPercent,
        double? AcuUtilizationPercent,
        double? PeakAcuUtilizationPercent,
        double? ServerlessCapacityAcu,
        double? MaxConfiguredAcu,
        long Samples,
        long CapacitySamples,
        HostMemory? Memory,
        long MemorySamples,
        double? MemoryPercent);

    /// <summary>date_bin buckets on <c>sample_time</c>, windowed on it like <see cref="HistorySql"/>. The first
    /// bucket is clamped to the window's start (#11218), as in every bucketed trend read including
    /// <c>DarlingDataReader.CpuUtilizationBucketedSql</c>. $1 server_id, $2/$3 window (naive UTC), $4 bucket width in minutes.</summary>
    internal static readonly string HistoryBucketedSql = $"""
        SELECT
            GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', sample_time, {TrendBucketSql.OriginSql}), $2) AS bucket_start,
            AVG(cpu_percent) AS cpu_percent,
            MAX(cpu_percent) AS peak_cpu_percent,
            AVG(acu_utilization_percent) AS acu_utilization_percent,
            MAX(acu_utilization_percent) AS peak_acu_utilization_percent,
            AVG(serverless_capacity_acu) AS serverless_capacity_acu,
            AVG(max_configured_acu) AS max_configured_acu,
            COUNT(*) AS samples,
            COUNT(acu_utilization_percent) AS capacity_samples,
            AVG(memory_total_bytes)::double precision AS memory_total_bytes,
            MIN(memory_free_bytes) AS memory_free_bytes,
            AVG(memory_cached_bytes)::double precision AS memory_cached_bytes,
            AVG(memory_buffers_bytes)::double precision AS memory_buffers_bytes,
            MAX(memory_active_bytes) AS memory_active_bytes,
            AVG(configured_memory_bytes)::double precision AS configured_memory_bytes,
            COUNT(*) FILTER (WHERE memory_total_bytes IS NOT NULL OR memory_percent IS NOT NULL) AS memory_samples,
            MAX(memory_percent) AS memory_percent
        FROM pg_cpu_utilization
        WHERE server_id = $1
        AND   sample_time > $2
        AND   sample_time <= $3
        AND   collection_time > $2
        AND   collection_time <= $3 + {LongestCatchupSql}
        AND   cpu_percent IS NOT NULL
        GROUP BY 1
        ORDER BY 1
        """;

    /// <summary>Runs <see cref="HistoryBucketedSql"/> - the served read behind <c>get_pg_cpu_utilization</c>.</summary>
    public static async Task<System.Collections.Generic.List<CpuBucketPoint>> GetBucketedHistoryAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int bucketMinutes, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var points = new System.Collections.Generic.List<CpuBucketPoint>();
        await using var command = postgres.CreateCommand(HistoryBucketedSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(bucketMinutes);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            points.Add(new CpuBucketPoint(
                DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                reader.GetDouble(1),
                reader.IsDBNull(2) ? null : reader.GetDouble(2),
                reader.IsDBNull(3) ? null : reader.GetDouble(3),
                reader.IsDBNull(4) ? null : reader.GetDouble(4),
                reader.IsDBNull(5) ? null : reader.GetDouble(5),
                reader.IsDBNull(6) ? null : reader.GetDouble(6),
                reader.GetInt64(7),
                reader.GetInt64(8),
                new HostMemory(
                    TotalBytes: reader.IsDBNull(9) ? null : (long)Math.Round(reader.GetDouble(9)),
                    FreeBytes: reader.IsDBNull(10) ? null : reader.GetInt64(10),
                    CachedBytes: reader.IsDBNull(11) ? null : (long)Math.Round(reader.GetDouble(11)),
                    BuffersBytes: reader.IsDBNull(12) ? null : (long)Math.Round(reader.GetDouble(12)),
                    ActiveBytes: reader.IsDBNull(13) ? null : reader.GetInt64(13),
                    ConfiguredBytes: reader.IsDBNull(14) ? null : (long)Math.Round(reader.GetDouble(14))),
                reader.GetInt64(15),
                reader.IsDBNull(16) ? null : reader.GetDouble(16)));
        }

        return points;
    }
}
