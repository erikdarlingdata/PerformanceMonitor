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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The High CPU alert's read side (#2719): the latest <c>pg_cpu_utilization</c> reading for a server, within a freshness bound,
/// matching <see cref="DarlingPostgresAlertReadAdapter"/>'s "latest reading per subject" convention.
///
/// <para>The reading carries the capacity gauge beside the raw CPU (#3281): raw CPU is percent of the capacity currently
/// allocated and the alert thresholds percent of the configured ceiling. Both come off one row so they are from the same minute.</para>
/// </summary>
public static class DarlingPgCpuUtilizationReader
{
    /// <summary>
    /// How far back a reading may be and still count as current. Wider than the collector's 5-minute cadence
    /// (<c>CollectorScheduleDefaults["pg_cpu_utilization"]</c>) to tolerate one missed cycle, narrower than
    /// <see cref="DarlingPostgresAlertReadAdapter.Freshness"/> because CPU moves in seconds.
    ///
    /// <para>Public because <c>DarlingFleetReader</c>'s fleet card shares it (#3267): two staleness windows for "where does CPU
    /// stand now" would let the alert evaluate a reading the card had dropped (the #2473 kind of drift).</para>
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

    /// <summary>The target's oldest stored row in the lookback, and whether any row in it carries a capacity figure.</summary>
    internal const string CapacityHistorySql = """
        SELECT (SELECT MIN(collection_time)
                FROM pg_cpu_utilization
                WHERE server_id = $1
                AND   collection_time >= $2),
               EXISTS (
                SELECT 1
                FROM pg_cpu_utilization
                WHERE server_id = $1
                AND   collection_time >= $2
                AND   (acu_utilization_percent IS NOT NULL
                       OR serverless_capacity_acu IS NOT NULL
                       OR max_configured_acu IS NOT NULL))
        """;

    /// <summary>
    /// True when this target's samples of the last <see cref="CapacityHistoryLookback"/> carry no capacity figure at all (#7082):
    /// no ACU utilisation, no allocated ACU, no configured ceiling on any row. That is how a provisioned RDS or Aurora PostgreSQL
    /// instance looks, and the only signal the store holds for it (the instance class is not stored). A serverless instance with
    /// one minute missing an ACU point is not this, since its other minutes carry the figure. A target whose oldest row is under
    /// <see cref="MinimumHistoryForProvisioned"/> old is also false: too little history is unknown, not provisioned.
    /// </summary>
    /// <param name="waiveHistoryFloor">True for a target the caller already believes is plain RDS (#12274): the 60-minute history floor is
    /// skipped, but no row in the lookback may carry a capacity figure, so the stored samples stay the authority when the Aurora
    /// probe answered "not Aurora" wrongly (it treats any error as no).</param>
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
        if (!await reader.ReadAsync(cancellationToken) || reader.IsDBNull(0))
        {
            return false;
        }

        /* The column is the naive-UTC `timestamp` the writers stamp, so the comparison is in the same clock as nowUtc. */
        var oldest = DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc);
        return (waiveHistoryFloor || nowUtc - oldest >= MinimumHistoryForProvisioned) && !reader.GetBoolean(1);
    }

    /// <summary>
    /// A SELECT-list column for a card read over <c>pg_cpu_utilization c</c> (#12274): whether any row of this server in the
    /// <see cref="CapacityHistoryLookback"/> before the card's own row carries a capacity figure, the test
    /// <see cref="CapacityHistorySql"/> makes for the High CPU alert. A card with no ACU figure bands on instance CPU only when this
    /// is false, so a Serverless v2 target the Aurora probe missed is not banded as plain RDS. The outer table must be aliased <c>c</c>.
    /// </summary>
    public const string HasCapacityHistoryColumn = """
        EXISTS (SELECT 1
                FROM pg_cpu_utilization h
                WHERE h.server_id = c.server_id
                AND   h.collection_time >= c.collection_time - interval '7 days'
                AND   (h.acu_utilization_percent IS NOT NULL
                       OR h.serverless_capacity_acu IS NOT NULL
                       OR h.max_configured_acu IS NOT NULL)) AS has_capacity_history
        """;

    /// <param name="CpuPercent"><c>os.cpuUtilization.total.avg</c>, percent of the capacity currently allocated, which is not the
    /// saturation figure on a serverless instance class (#3281).</param>
    /// <param name="AcuUtilizationPercent">Percent of the configured capacity ceiling in use, the figure the High CPU alert
    /// thresholds. A null must not fall back to <paramref name="CpuPercent"/>, a fraction of an allocation that moves.</param>
    /// <param name="ServerlessCapacityAcu">ACU allocated at this sample.</param>
    /// <param name="MaxConfiguredAcu">The configured ACU ceiling at this sample.</param>
    /// <remarks>The three capacity members have no default, so every construction site states them: absent capacity means "not
    /// measured" to the alert and must not be reachable by omission.</remarks>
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
    ///
    /// <para>The gate reads the batch, not the latest row: <c>pg_cpu_utilization</c> is a five-minute collector ingesting 60-second
    /// points, so five samples land at once and four of five would never be counted. Requiring three consecutive breaching samples
    /// would take three batches, about fifteen minutes. Reading the batch makes three samples mean three minutes on both engines
    /// (the SQL Server side does the same since #5642).</para>
    ///
    /// <para><paramref name="afterUtc"/> is floored at <c>nowUtc - <see cref="Freshness"/></c>, the bound
    /// <see cref="GetLatestAsync"/> applies, so the gate and the single-reading path agree on what is current.</para>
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

    /// <summary>
    /// The served read carries the V136 host-memory columns beside the CPU row (#3809), so an operator sent to
    /// <c>get_pg_cpu_utilization</c> by the memory facts finds memory on it. The gate batch read (<see cref="SamplesSinceSql"/>)
    /// carries them too (#9501), for the "Capacity at ceiling" alert's detail. The single-latest read (<see cref="LatestCpuSql"/>)
    /// leaves them out: it only answers "is the condition still standing".
    /// </summary>
    internal const string HistorySql = """
        SELECT sample_time, cpu_percent, acu_utilization_percent, serverless_capacity_acu, max_configured_acu,
               memory_total_bytes, memory_free_bytes, memory_cached_bytes, memory_buffers_bytes, memory_active_bytes,
               configured_memory_bytes
        FROM pg_cpu_utilization
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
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
    /// <param name="AcuUtilizationPercent">Percent of the configured ceiling in use, or null where Performance Insights had no
    /// capacity sample for this minute.</param>
    /// <param name="ServerlessCapacityAcu">ACU allocated at this minute, or null.</param>
    /// <param name="MaxConfiguredAcu">The configured ACU ceiling at this minute, or null.</param>
    /// <param name="Memory">The row's V136 host-memory columns on the served read (<see cref="GetHistoryAsync"/>) and the gate batch
    /// read (<see cref="GetSamplesSinceAsync"/>, #9501), null on the single-latest read, whose SQL does not select them. Not
    /// defaulted, so null means "this read does not carry memory", distinct from a non-null record with null members.</param>
    public sealed record CpuSample(
        DateTime SampleTimeUtc,
        double CpuPercent,
        double? AcuUtilizationPercent,
        double? ServerlessCapacityAcu,
        double? MaxConfiguredAcu,
        HostMemory? Memory);

    private static HostMemory ReadHostMemory(NpgsqlDataReader reader) => new(
        TotalBytes: reader.IsDBNull(5) ? null : reader.GetInt64(5),
        FreeBytes: reader.IsDBNull(6) ? null : reader.GetInt64(6),
        CachedBytes: reader.IsDBNull(7) ? null : reader.GetInt64(7),
        BuffersBytes: reader.IsDBNull(8) ? null : reader.GetInt64(8),
        ActiveBytes: reader.IsDBNull(9) ? null : reader.GetInt64(9),
        ConfiguredBytes: reader.IsDBNull(10) ? null : reader.GetInt64(10));

    /// <summary>The served read (#2629, #2719): every reading in a window, for <c>get_pg_cpu_utilization</c>. Windowed on
    /// <c>collection_time</c> (the ingestor's cycle time) rather than <c>sample_time</c> (PI's data-point time), matching
    /// <see cref="DarlingDataReader.GetCpuUtilizationAsync"/>, because PI's points arrive time-ordered with no ring-buffer clock skew.</summary>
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
                ReadHostMemory(reader)));
        }

        return samples;
    }

    /// <summary>One bucketed point (#4193, the TrendBuckets contract #3897). CPU and ACU are averaged with each bucket's peak kept
    /// beside it so a saturation minute survives a wide bucket, and the capacity trio stays averaged. The memory pressure pair
    /// (<see cref="Memory"/>'s <c>FreeBytes</c>/<c>ActiveBytes</c>) takes the bucket's worst sample (minimum free, maximum active) so
    /// a brief spike is not smoothed away. The other four memory columns stay averaged.</summary>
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
        long MemorySamples);

    /// <summary>date_bin buckets on <c>sample_time</c>, windowed on <c>collection_time</c> like <see cref="HistorySql"/>. The first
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
            COUNT(memory_total_bytes) AS memory_samples
        FROM pg_cpu_utilization
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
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
                reader.GetInt64(15)));
        }

        return points;
    }
}
