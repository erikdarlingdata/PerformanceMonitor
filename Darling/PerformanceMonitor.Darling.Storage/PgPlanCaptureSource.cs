/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V393 (#12361): where each stored PostgreSQL plan came from, on <c>collect.pg_plan_capture</c>. <c>auto_explain</c> is a plan the server ran and logged,
/// with its real row counts and timings. <c>generic</c> is an estimated plan from <c>EXPLAIN (GENERIC_PLAN)</c>, which never ran the statement, so it has no
/// duration and no actual rows. One column, NOT NULL with a constant default and a CHECK: PostgreSQL 11 and later add such a column without rewriting the table,
/// and every row stored before the rung (and every row the <c>pg_plan_capture</c> writer stores, which does not name the column) reads <c>auto_explain</c>, which is
/// what it is. No backfill. An older build never names the column, so a rollback keeps working, but it would show a <c>generic</c> row as if auto_explain captured it.
/// </summary>
public static class PgPlanCaptureSource
{
    /// <summary>The store schema version that has the column.</summary>
    public const int Version = 393;

    /// <summary>The value of a plan the server ran and logged.</summary>
    public const string AutoExplain = "auto_explain";

    /// <summary>The value of an estimated plan from <c>EXPLAIN (GENERIC_PLAN)</c>.</summary>
    public const string Generic = "generic";

    /// <summary>The rung's script. The CHECK is part of the column clause, so a store that already has the column skips the whole clause and the rung stays idempotent.</summary>
    public const string MigrationSql = """
/* V393 (#12361): where the plan came from, auto_explain or an estimated generic plan. */
ALTER TABLE collect.pg_plan_capture
    ADD COLUMN IF NOT EXISTS plan_source text NOT NULL DEFAULT 'auto_explain' CHECK (plan_source IN ('auto_explain', 'generic'));
""";
}
