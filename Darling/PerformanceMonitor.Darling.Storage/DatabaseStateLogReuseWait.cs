/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V333 (#10354): <c>collect.database_states</c> gains <c>log_reuse_wait_desc</c>
/// (<c>sys.databases.log_reuse_wait_desc</c>), captured every minute alongside <c>state_desc</c> with
/// zero extra DMV scans on the target server. Previously <c>log_reuse_wait_desc</c> was only captured
/// in the load-time / daily <c>database_config</c> snapshot, so short-lived user-database log
/// truncation holdups left no per-minute trail. The column is nullable <c>text</c> with no default:
/// rows stored before this rung read NULL.
///
/// <para><b>An older build ignores the column.</b> Its writer names its own column list and its reads
/// name theirs, so it neither fills nor reads it. A row it writes has NULL, which every reader treats
/// as unknown / not yet captured, so the rollback list needs no line for this rung.</para>
/// </summary>
public static class DatabaseStateLogReuseWait
{
    /// <summary>
    /// The store schema version that adds the column. The one place the number is written: the
    /// migration, the schema version constant and the viewer's version map read it, so renumbering
    /// the rung is a change to this line.
    /// </summary>
    public const int Version = 333;

    /// <summary>The column added to <c>collect.database_states</c>.</summary>
    public const string ColumnName = "log_reuse_wait_desc";

    /// <summary>The DDL of the rung. Nullable <c>text</c> with no default — metadata-only in PostgreSQL. Idempotent.</summary>
    public const string AddColumnSql = """
ALTER TABLE collect.database_states ADD COLUMN IF NOT EXISTS log_reuse_wait_desc text;
""";
}
