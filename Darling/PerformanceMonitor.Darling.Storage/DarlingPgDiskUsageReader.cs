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
/// #12096, #12097: reads the stored <c>pg_disk_usage</c> snapshots for <c>get_pg_disk_usage</c>, the archiver alert and the WAL growth fact. One call returns up to
/// three rows of a window, oldest first: the oldest row (the baseline a growth is measured from), the one before the newest (the baseline the archiver's failures
/// since the last snapshot are counted from) and the newest. Two rows when the window holds two, one when it holds one.
/// </summary>
public static class DarlingPgDiskUsageReader
{
    public sealed record PgDiskUsageRow(
        DateTime CapturedAt,
        string? ArchiveMode, long? ArchivedCount, long? FailedCount, DateTime? LastArchivedTime, string? LastFailedWal, DateTime? LastFailedTime,
        DateTime? ArchiverStatsReset, long? ArchiveReadyFiles, bool? ArchiveStatusReadable,
        long? WalDirBytes, long? WalDirFiles, bool? WalReadable,
        long? TempDirBytes, long? TempDirFiles, bool? TempReadable,
        long? LogDirBytes, long? LogDirFiles, bool? LogReadable, bool? LoggingCollector,
        string? Tablespaces, bool? TablespacesReadable, DateTime? TablespaceMeasuredAt);

    /* $1 server_id, $2 window start (exclusive), $3 window end (inclusive). The row numbers run over the window's rows of the server: newest first picks the
       newest two, oldest first picks the baseline. A window holds at most the collector's retention of five-minute rows, so no row cap is needed. */
    public const string SnapshotSql = """
        SELECT collection_time,
               archive_mode, archived_count, failed_count, last_archived_time, last_failed_wal, last_failed_time,
               archiver_stats_reset, archive_ready_files, archive_status_readable,
               wal_dir_bytes, wal_dir_files, wal_readable,
               temp_dir_bytes, temp_dir_files, temp_readable,
               log_dir_bytes, log_dir_files, log_readable, logging_collector,
               tablespaces, tablespaces_readable, tablespace_measured_at
        FROM (
            SELECT d.*,
                   row_number() OVER (ORDER BY collection_time DESC) AS rn_newest,
                   row_number() OVER (ORDER BY collection_time ASC) AS rn_oldest
            FROM pg_disk_usage AS d
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
        ) AS ranked
        WHERE rn_newest <= 2 OR rn_oldest = 1
        ORDER BY collection_time
        """;

    public static async Task<List<PgDiskUsageRow>> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgDiskUsageRow>();
        await using var command = postgres.CreateCommand(SnapshotSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* Unspecified at the bind, as every read of a naive timestamp column here does: a Utc kind infers timestamptz and slides the window east of UTC. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            string? S(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
            long? L(int i) => reader.IsDBNull(i) ? null : reader.GetInt64(i);
            bool? B(int i) => reader.IsDBNull(i) ? null : reader.GetBoolean(i);
            DateTime? T(int i) => reader.IsDBNull(i) ? null : DateTime.SpecifyKind(reader.GetDateTime(i), DateTimeKind.Utc);
            rows.Add(new PgDiskUsageRow(
                T(0)!.Value,
                S(1), L(2), L(3), T(4), S(5), T(6),
                T(7), L(8), B(9),
                L(10), L(11), B(12),
                L(13), L(14), B(15),
                L(16), L(17), B(18), B(19),
                S(20), B(21), T(22)));
        }

        return rows;
    }

    /// <summary>
    /// The archiver failures between two snapshots, or null when they cannot be stated: no earlier snapshot, either count unread, or the statistics reset between
    /// them (the reset stamp moved or the cumulative count fell), where a difference would be a count of nothing.
    /// </summary>
    public static long? FailuresBetween(PgDiskUsageRow? earlier, PgDiskUsageRow newer)
    {
        ArgumentNullException.ThrowIfNull(newer);
        if (earlier is null || earlier.FailedCount is not long before || newer.FailedCount is not long after)
        {
            return null;
        }

        if (earlier.ArchiverStatsReset != newer.ArchiverStatsReset || after < before)
        {
            return null;
        }

        return after - before;
    }

    /// <summary>True when the server archives WAL: <c>archive_mode</c> is <c>on</c> or <c>always</c>.</summary>
    public static bool ArchivingOn(string? archiveMode) =>
        string.Equals(archiveMode, "on", StringComparison.OrdinalIgnoreCase) || string.Equals(archiveMode, "always", StringComparison.OrdinalIgnoreCase);
}
