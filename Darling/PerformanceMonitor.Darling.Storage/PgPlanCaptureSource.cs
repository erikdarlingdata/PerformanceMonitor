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
///
/// <para>The rung also adds <c>config.config_monitored_servers.estimated_plans_enabled</c> (boolean NOT NULL DEFAULT false), the per-server opt-in of the estimated-plan phase.
/// Planning a statement text a database user chose can run that user's STABLE or IMMUTABLE functions as the hypothetical-index login, so the phase runs only where an
/// operator turned it on. An older build ignores the column, so a rollback needs nothing.</para>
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
/* The per-server switch for the estimated-plan phase, off until an operator turns it on: planning a statement the database's users wrote can run their functions. */
ALTER TABLE config.config_monitored_servers
    ADD COLUMN IF NOT EXISTS estimated_plans_enabled boolean NOT NULL DEFAULT false;
""";
}
