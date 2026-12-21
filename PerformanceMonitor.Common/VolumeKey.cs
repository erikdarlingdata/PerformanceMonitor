/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>
/// How a read names the disk volume a database file sits on, shared by Lite (DuckDB) and Darling (PostgreSQL) (#7704).
/// SQL Server on Linux returns NULL for <c>volume_mount_point</c> in <c>sys.dm_os_volume_stats</c> though total and free
/// bytes are reported, and the collector stores it as it comes. Reads that group by volume (the Volume Free Space alert, the
/// DISK_SPACE fact, the Daily Health Report, the Database Sizes <c>Volume</c> column) would drop such rows.
/// <para>The key is the stored name, or for a row with no name and a volume total, the directory of the file's
/// <c>physical_name</c> (<c>/var/opt/mssql/data</c>). The directory names the disk better than its total size does, and two
/// disks of one size stay apart. Two directories on one disk show as two volumes with the same free figure, which is
/// accepted. A row with no name and no volume total (Azure SQL Database) has no key, so a read filtering on
/// <c>volume_total_mb &gt; 0</c> or a not-null key leaves it out. It reads stored rows and the collector is unchanged.</para>
/// </summary>
public static class VolumeKey
{
    /// <summary>The key as a SQL expression over the bare columns <c>volume_mount_point</c>, <c>volume_total_mb</c> and
    /// <c>physical_name</c>: put it in the select list (<c>... AS volume_mount_point</c>), a group-by or a window, in a query
    /// whose <c>FROM</c> holds one table of the size history. The pattern has no escapes, so the same text is a valid
    /// PostgreSQL and DuckDB string literal.</summary>
    public const string Sql =
        "COALESCE(volume_mount_point, CASE WHEN volume_total_mb > 0 THEN regexp_replace(physical_name, '[/\\\\][^/\\\\]*$', '') END)";
}
