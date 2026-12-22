/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>
/// How a read names a database file's disk volume, shared by Lite (DuckDB) and Darling (PostgreSQL) (#7704). SQL Server on
/// Linux returns NULL for <c>volume_mount_point</c> with totals reported, so grouping by volume would drop those rows.
/// <para>The key is the stored name, else (with a volume total) the directory of <c>physical_name</c>, which keeps two disks of
/// one size apart. Two directories on one disk show as two volumes with the same free figure, which is accepted. A row with
/// neither (Azure SQL Database) has no key, so reads filtering on <c>volume_total_mb &gt; 0</c> or a key skip it.</para>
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
