/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V393 (#12361): where each plan in <c>collect.pg_plan_capture</c> came from: <c>auto_explain</c> (ran and logged) or
/// <c>generic</c> (<c>EXPLAIN (GENERIC_PLAN)</c>, never ran). The constant default avoids a rewrite on PostgreSQL 11+, and
/// unnamed rows read <c>auto_explain</c>. A rolled-back build shows a <c>generic</c> row as auto_explain's.
/// <para>The rung also allows the <c>estimated_plans</c> server action (no row means off). Planning a database user's
/// statement text can run their STABLE or IMMUTABLE functions as the hypothetical-index login, so it runs only where an
/// operator enabled it. Rollback needs only the delete in the admin note.</para>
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
/* The per-server switch for the estimated-plan phase is a server action, off until an operator turns it on: planning a statement the database's users wrote can run their functions.
   The CHECK is replaced in place under its own name only when the stored definition does not yet name the action (V218's guard shape), so a second run replaces nothing. No row is inserted: the action starts off. */
DO $do$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_constraint
               WHERE conname = 'ck_config_server_actions_action'
                 AND conrelid = 'config.config_server_actions'::regclass
                 AND pg_get_constraintdef(oid) !~ 'estimated_plans') THEN
        ALTER TABLE config.config_server_actions DROP CONSTRAINT ck_config_server_actions_action;
        ALTER TABLE config.config_server_actions
            ADD CONSTRAINT ck_config_server_actions_action CHECK (action IN ('force_plan', 'evict_plan', 'kill_session', 'recompile_module', 'create_plan_guide', 'drop_plan_guide', 'estimated_plans'));
    END IF;
END $do$;
""";
}
