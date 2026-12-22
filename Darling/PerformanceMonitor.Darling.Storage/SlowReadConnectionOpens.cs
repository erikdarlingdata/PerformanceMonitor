/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V321 (#9923): <c>collect.slow_reads</c> gains <c>connection_opens</c> (physical opens the read's statements waited on) and
/// <c>connection_open_ms</c>. Opens are not statements, so they are counted beside <c>statement_count</c>. Both are nullable with no
/// default, because NULL (no statements captured, or a row from before the rung) is not 0 opens.
/// <para>An older build names its own column list, so it neither fills nor reads them. Its <c>statement_count</c> includes opens.</para>
/// </summary>
public static class SlowReadConnectionOpens
{
    /// <summary>
    /// The store schema version that adds the two columns. The one place the number is written: the migration, the schema version
    /// constant and the viewer's version map read it, so renumbering the rung is a change to this line.
    /// </summary>
    public const int Version = 321;

    /// <summary>The DDL of the rung. The table is plain and small, so <c>ADD COLUMN</c> holds its lock for an instant. Every statement is idempotent.</summary>
    public const string AddColumnsSql = """
ALTER TABLE collect.slow_reads
    ADD COLUMN IF NOT EXISTS connection_opens integer,
    ADD COLUMN IF NOT EXISTS connection_open_ms integer;
""";
}
