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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #12190: the <c>base_backup_seen</c> section <c>get_pg_server_config</c> attaches. Kept out of the tool file because it reads the wall clock for its one-day window, and the anchored
/// tools of that file are held to name no <c>UtcNow</c>.
/// </summary>
internal static class PgBaseBackupSeenSection
{
    /// <summary>#12190: the newest <c>pg_disk_usage</c> row of the last day, or null when there is none.</summary>
    internal static async Task<DarlingPgDiskUsageReader.PgDiskUsageRow?> ReadNewestRowAsync(NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        var end = DateTime.UtcNow;
        var rows = await DarlingPgDiskUsageReader.ReadAsync(postgres, serverId, end.AddDays(-1), end, cancellationToken);
        return rows.Count > 0 ? rows[^1] : null;
    }

    /// <summary>
    /// #12190: the <c>base_backup_seen</c> section of <c>get_pg_server_config</c>. Null for no snapshot. Otherwise a status word, the time of the disk-usage row it came from (observed_at), the file and its time when one was seen, and the text:
    /// "seen at T (lower bound)", the unmeasured caveat that names the role when pg_wal could not be listed, or "not collected yet" for a stored row from before this read. It is
    /// information only: nothing fires or scores from it, and the text says a missing file proves nothing.
    /// </summary>
    internal static object? Node(DarlingPgDiskUsageReader.PgDiskUsageRow? newest)
    {
        if (newest is null)
        {
            return null;
        }

        var reading = PgBaseBackupSeen.Read(newest.Tablespaces);
        return new
        {
            status = reading.Kind switch
            {
                PgBaseBackupSeen.Kind.Seen => "seen",
                PgBaseBackupSeen.Kind.NoneSeen => "none_seen",
                PgBaseBackupSeen.Kind.Unreadable => "precondition",
                _ => "not_collected_yet",
            },
            /* The disk-usage row this status was read from: its own collection_time, not the pg_server_config snapshot's captured_at beside it (#12190 review). */
            observed_at = McpHelpers.FormatUtcInstant(newest.CapturedAt),
            file = reading.FileName,
            seen_at = reading.ModifiedUtc is { } at ? McpHelpers.FormatUtcInstant(at) : null,
            lower_bound = reading.Kind == PgBaseBackupSeen.Kind.Seen ? true : (bool?)null,
            message = PgBaseBackupSeen.Describe(reading),
        };
    }
}
