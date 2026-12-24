/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V329 (#10163): <c>collect.database_protection.group_database_id</c>, the same on every replica: a backup is recorded
/// only in the msdb of the instance that took it. NULL means no group, including older rows and older builds' writes.
/// The rollback list needs no line for this rung.
/// </summary>
public static class DatabaseProtectionGroupDatabaseId
{
    /// <summary>
    /// The store schema version that adds the column. The one place the number is written: the migration, the schema version
    /// constant and the viewer's version map read it, so renumbering the rung is a change to this line.
    /// </summary>
    public const int Version = 329;

    /// <summary>The DDL of the rung. The table is plain (one row per database per hour), so <c>ADD COLUMN</c> holds its lock for an instant. Idempotent.</summary>
    public const string AddColumnSql = """
ALTER TABLE collect.database_protection ADD COLUMN IF NOT EXISTS group_database_id uuid;
""";
}
