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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #12100: reads the stored host facts (<c>pg_host_stats</c>, the optional <c>system_stats</c> extension's CPU, memory, load and disk) for <c>get_pg_host_stats</c>: every snapshot of
/// the window, newest first, capped at <see cref="MaxRows"/>. The collector writes one row per server per <c>frequency_minutes</c> (5 by default, as low as 1), so a week is
/// about two thousand rows at the default and about ten thousand at one minute: the cap is a page of the newest rows, never the window. The window's own figures come from
/// <see cref="ReadSummaryAsync"/>, one aggregate over every row, so a short page never understates them (#12100 review).
/// </summary>
public static class DarlingPgHostStatsReader
{
    /// <summary>The most snapshots one read returns: seven days of five-minute snapshots, rounded up. A window collected faster holds more, and the caller says so.</summary>
    public const int MaxRows = 2100;

    /// <param name="Disks">The JSON array of every mount the extension listed, null when the row has none.</param>
    public sealed record PgHostStatsRow(
        DateTime CollectionTime,
        double? CpuBusyPercent, double? CpuUserPercent, double? CpuSystemPercent, double? CpuIowaitPercent,
        int? CpuCount, int? CpuCores,
        long? MemoryTotalBytes, long? MemoryUsedBytes, long? MemoryFreeBytes, long? MemoryCacheBytes,
        long? SwapTotalBytes, long? SwapUsedBytes,
        double? LoadAvg1M, double? LoadAvg5M, double? LoadAvg15M,
        string? DataDirMount, long? DataDirTotalBytes, long? DataDirUsedBytes, long? DataDirFreeBytes,
        string? Disks);

    /// <summary>$1 server_id, $2 window start (exclusive), $3 window end (inclusive), $4 the most rows to return.</summary>
    public const string HostSql = """
        SELECT collection_time,
               cpu_busy_percent, cpu_user_percent, cpu_system_percent, cpu_iowait_percent, cpu_count, cpu_cores,
               memory_total_bytes, memory_used_bytes, memory_free_bytes, memory_cache_bytes, swap_total_bytes, swap_used_bytes,
               load_avg_1m, load_avg_5m, load_avg_15m,
               data_dir_mount, data_dir_total_bytes, data_dir_used_bytes, data_dir_free_bytes, disks
        FROM pg_host_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        ORDER BY collection_time DESC
        LIMIT $4
        """;

    /// <summary>
    /// The window's figures over EVERY row in it, not the fetched page (#12100 review): at a one-minute cadence a week holds about ten thousand rows and the page keeps
    /// the newest <see cref="MaxRows"/>. <paramref name="Samples"/> is 0 when the window has no row, and every other figure is then null.
    /// </summary>
    public sealed record PgHostStatsSummary(
        long Samples, DateTime? FirstSampleAt, DateTime? LastSampleAt,
        double? CpuBusyAvgPercent, double? CpuBusyMaxPercent, double? LoadPerCpuMax, double? MemoryUsedMaxPercent,
        long? DataDirFreeMinBytes, long? DataDirFreeMinTotalBytes, DateTime? DataDirFreeMinAt);

    /// <summary>$1 server_id, $2 window start (exclusive), $3 window end (inclusive). One row: the aggregate figures, then the window's lowest data-directory free row (newest on a tie).</summary>
    public const string SummarySql = """
        WITH win AS (
            SELECT collection_time, cpu_busy_percent, load_avg_1m, cpu_count, memory_used_bytes, memory_total_bytes,
                   data_dir_free_bytes, data_dir_total_bytes
            FROM pg_host_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
        ),
        worst AS (
            SELECT collection_time, data_dir_free_bytes, data_dir_total_bytes
            FROM win
            WHERE data_dir_free_bytes IS NOT NULL
            ORDER BY data_dir_free_bytes, collection_time DESC
            LIMIT 1
        )
        SELECT a.samples, a.first_at, a.last_at, a.cpu_avg, a.cpu_max, a.load_max, a.mem_max,
               w.data_dir_free_bytes, w.data_dir_total_bytes, w.collection_time
        FROM (
            SELECT count(*) AS samples,
                   min(collection_time) AS first_at,
                   max(collection_time) AS last_at,
                   avg(cpu_busy_percent)::float8 AS cpu_avg,
                   max(cpu_busy_percent)::float8 AS cpu_max,
                   max(load_avg_1m / cpu_count) FILTER (WHERE load_avg_1m IS NOT NULL AND cpu_count > 0)::float8 AS load_max,
                   max(memory_used_bytes * 100.0 / memory_total_bytes) FILTER (WHERE memory_used_bytes IS NOT NULL AND memory_total_bytes > 0)::float8 AS mem_max
            FROM win
        ) a
        LEFT JOIN worst w ON true
        """;

    public static async Task<PgHostStatsSummary> ReadSummaryAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(SummarySql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        DateTime? T(int i) => reader.IsDBNull(i) ? null : DateTime.SpecifyKind(reader.GetDateTime(i), DateTimeKind.Utc);
        double? D(int i) => reader.IsDBNull(i) ? null : reader.GetDouble(i);
        long? L(int i) => reader.IsDBNull(i) ? null : reader.GetInt64(i);
        return new PgHostStatsSummary(reader.GetInt64(0), T(1), T(2), D(3), D(4), D(5), D(6), L(7), L(8), T(9));
    }

    public static async Task<List<PgHostStatsRow>> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int maxRows = MaxRows,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgHostStatsRow>();
        await using var command = postgres.CreateCommand(HostSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* Unspecified at the bind, as every read of a naive timestamp column here does: a Utc kind infers timestamptz and slides the window east of UTC. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(maxRows);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            string? S(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
            long? L(int i) => reader.IsDBNull(i) ? null : reader.GetInt64(i);
            int? I(int i) => reader.IsDBNull(i) ? null : reader.GetInt32(i);
            double? D(int i) => reader.IsDBNull(i) ? null : reader.GetDouble(i);
            rows.Add(new PgHostStatsRow(
                DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                D(1), D(2), D(3), D(4), I(5), I(6),
                L(7), L(8), L(9), L(10), L(11), L(12),
                D(13), D(14), D(15),
                S(16), L(17), L(18), L(19), S(20)));
        }

        return rows;
    }

    /// <summary>$1 server_id, $2 after (exclusive), $3 the most rows. The High CPU alert's batch read of host CPU for a self-hosted target (#12100).</summary>
    internal const string CpuSamplesSinceSql = """
        SELECT collection_time, cpu_busy_percent
        FROM pg_host_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   cpu_busy_percent IS NOT NULL
        ORDER BY collection_time
        LIMIT $3
        """;

    /// <summary>$1 server_id, $2 the oldest collection_time that still counts as current. The newest host CPU reading, for the alert's standing-condition check.</summary>
    internal const string LatestCpuSql = """
        SELECT collection_time, cpu_busy_percent
        FROM pg_host_stats
        WHERE server_id = $1
        AND   collection_time >= $2
        AND   cpu_busy_percent IS NOT NULL
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    /// <summary>
    /// Host CPU readings newer than <paramref name="afterUtc"/>, oldest first, in the shape the PostgreSQL High CPU gate reads (#12100). The host's
    /// busy percent is a share of every processor the host has, so it is both the raw and the capacity figure: it goes in both columns and the
    /// gate thresholds it as it does a capacity percent. Floored at <see cref="DarlingPgCpuUtilizationReader.Freshness"/>, as the Aurora read is.
    /// </summary>
    public static async Task<List<DarlingPgCpuUtilizationReader.CpuSample>> GetCpuSamplesSinceAsync(
        NpgsqlDataSource postgres, int serverId, DateTime? afterUtc, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var floor = nowUtc - DarlingPgCpuUtilizationReader.Freshness;
        var after = afterUtc.HasValue && afterUtc.Value > floor ? afterUtc.Value : floor;

        var samples = new List<DarlingPgCpuUtilizationReader.CpuSample>();
        await using var command = postgres.CreateCommand(CpuSamplesSinceSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(after, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DarlingPgCpuUtilizationReader.GateBatchLimit);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var busy = reader.GetDouble(1);
            samples.Add(new DarlingPgCpuUtilizationReader.CpuSample(
                DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc), busy, busy, null, null, Memory: null));
        }

        return samples;
    }

    /// <summary>$1 server_id, $2 the oldest collection_time that still counts as current. The newest host CPU row with its total memory, for the
    /// Viewer's fleet card (#12100): the same row and bound the service's <c>FleetPgHostSql</c> reads for every server, so the two cards agree.</summary>
    internal const string LatestHostSql = """
        SELECT cpu_busy_percent, memory_total_bytes
        FROM pg_host_stats
        WHERE server_id = $1
        AND   collection_time >= $2
        AND   cpu_busy_percent IS NOT NULL
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    /// <summary>A self-hosted target's newest host CPU busy percent and total host memory in MB (null when the row carries none).</summary>
    public readonly record struct LatestHost(double CpuBusyPercent, double? MemoryTotalMb);

    /// <summary>The newest host row no older than <see cref="DarlingPgCpuUtilizationReader.Freshness"/>, or null (#12100). The Viewer card's read: a
    /// target with no row stays on <c>NoSourceForEngine</c>.</summary>
    public static async Task<LatestHost?> GetLatestHostAsync(
        NpgsqlDataSource postgres, int serverId, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(LatestHostSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(nowUtc - DarlingPgCpuUtilizationReader.Freshness, DateTimeKind.Unspecified));

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken)) return null;

        return new LatestHost(
            reader.GetDouble(0),
            reader.IsDBNull(1) ? null : reader.GetInt64(1) / (1024.0 * 1024.0));
    }

    /// <summary>The newest host CPU reading no older than <see cref="DarlingPgCpuUtilizationReader.Freshness"/>, or null (#12100).</summary>
    public static async Task<DarlingPgCpuUtilizationReader.CpuSample?> GetLatestCpuAsync(
        NpgsqlDataSource postgres, int serverId, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(LatestCpuSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(nowUtc - DarlingPgCpuUtilizationReader.Freshness, DateTimeKind.Unspecified));

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken)) return null;

        var busy = reader.GetDouble(1);
        return new DarlingPgCpuUtilizationReader.CpuSample(
            DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc), busy, busy, null, null, Memory: null);
    }
}
