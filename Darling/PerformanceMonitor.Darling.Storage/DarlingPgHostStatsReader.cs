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
/// the window, newest first. The collector writes one row per server per five minutes, so a week is about two thousand rows, which is the fetch cap.
/// </summary>
public static class DarlingPgHostStatsReader
{
    /// <summary>The most snapshots one read returns: seven days of five-minute snapshots, rounded up.</summary>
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
}
