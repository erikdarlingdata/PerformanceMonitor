/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V333 (#10354): <c>collect.database_states</c> gains <c>log_reuse_wait_desc</c> (<c>sys.databases.log_reuse_wait_desc</c>),
/// captured every minute with <c>state_desc</c> at no extra DMV scan, so short-lived log truncation holdups leave a per-minute
/// trail. Nullable <c>text</c>, no default: older rows read NULL.
///
/// <para>An older build's writer and reads name their own columns, so a row it writes has NULL, which readers treat as unknown.
/// The rollback list needs no line for this rung.</para>
/// </summary>
public static class DatabaseStateLogReuseWait
{
    /// <summary>
    /// The store schema version that adds the column. The migration, the schema version constant and the viewer's version map
    /// read it, so renumbering the rung is a change to this line.
    /// </summary>
    public const int Version = 333;

    /// <summary>The column added to <c>collect.database_states</c>.</summary>
    public const string ColumnName = "log_reuse_wait_desc";

    /// <summary>The DDL of the rung. Nullable <c>text</c> with no default — metadata-only in PostgreSQL. Idempotent.</summary>
    public const string AddColumnSql = """
ALTER TABLE collect.database_states ADD COLUMN IF NOT EXISTS log_reuse_wait_desc text;
""";
}
