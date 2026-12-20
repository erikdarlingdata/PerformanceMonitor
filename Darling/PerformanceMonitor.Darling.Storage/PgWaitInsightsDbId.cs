/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V388 (#12055): <c>collect.pg_wait_insights.sql_db_id</c>, Performance Insights' <c>db.sql_tokenized.db_id</c> stored as text exactly as returned, beside the
/// <c>sql_id</c> that is Performance Insights' own id and cannot join to a <c>pg_stat_statements</c> queryid. AWS documents the dimension as either the engine's
/// native statement id or a synthetic <c>pi-</c> id when the engine has none, so a later read joins <c>sql_db_id = query_id::text</c> and a synthetic value simply
/// never matches. One nullable text column, no default and no backfill: a catalog-only ADD COLUMN, so nothing is rewritten, and NULL is what a row written before the
/// rung holds. An older build never names the column, so a rollback reads nothing differently.
/// </summary>
public static class PgWaitInsightsDbId
{
    /// <summary>The store schema version that has this column.</summary>
    public const int Version = 388;

    /// <summary>The rung's script: a catalog-only column addition. A store that applied V384 from this build already has the column, so the rung changes nothing there.</summary>
    public const string MigrationSql = """
/* V388 (#12055): Performance Insights' db.sql_tokenized.db_id, verbatim. */
ALTER TABLE collect.pg_wait_insights
    ADD COLUMN IF NOT EXISTS sql_db_id text;
""";
}
