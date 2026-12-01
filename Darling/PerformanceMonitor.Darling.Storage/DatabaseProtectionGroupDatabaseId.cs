/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V328 (#10163): <c>collect.database_protection</c> gains <c>group_database_id</c>, the Availability Group database identity
/// (<c>sys.databases.group_database_id</c>), the same value on every replica of one group's database. A backup is recorded only in the msdb
/// of the instance that took it, so judging an AG database's backups across its replicas needs a key that matches the same database on
/// each of them. The column is a nullable <c>uuid</c> with no default: a database outside a group, a platform-managed target, and a row
/// stored before this rung all read NULL, and NULL says "no group" where a made-up value would not.
///
/// <para><b>An older build ignores the column.</b> Its writer names its own column list and its reads name theirs, so it neither fills
/// nor reads it. A row it writes has NULL, which every reader of the column treats as "not in a group", so nothing a build reads changes
/// and the rollback list needs no line for this rung.</para>
/// </summary>
public static class DatabaseProtectionGroupDatabaseId
{
    /// <summary>
    /// The store schema version that adds the column. The one place the number is written: the migration, the schema version
    /// constant and the viewer's version map read it, so renumbering the rung is a change to this line.
    /// </summary>
    public const int Version = 328;

    /// <summary>The DDL of the rung. The table is plain (one row per database per hour), so <c>ADD COLUMN</c> holds its lock for an instant. Idempotent.</summary>
    public const string AddColumnSql = """
ALTER TABLE collect.database_protection ADD COLUMN IF NOT EXISTS group_database_id uuid;
""";
}
