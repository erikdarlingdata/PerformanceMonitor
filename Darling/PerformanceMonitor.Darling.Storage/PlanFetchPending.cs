/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V356 (#11334): the Query Store plan fetch's pending set on <c>collect.collection_log</c>, so collection health shows whether the fetch keeps up and how
/// many plans the fetch rule leaves out.
///
/// <para>Three nullable <c>integer</c> columns, no default and no backfill (V110's shape). <c>plan_fetch_pending</c> is the plans that qualify for a fetch
/// and were not fetched in the run. <c>plan_fetch_pending_oldest_s</c> is the age in seconds of the oldest, from when it became owed (#11365).
/// <c>plan_fetch_left_out</c> is the unranked, unmapped plans that do not yet qualify. NULL means no figure was recorded and the read keeps it null.</para>
///
/// <para>The view refresh follows the columns as in V110: Postgres freezes a view's <c>SELECT *</c> list at CREATE, so without it
/// <c>collect.v_collection_log</c> would serve the old columns on an upgraded store. An older build never names the columns.</para>
/// </summary>
public static class PlanFetchPending
{
    /// <summary>The store schema version of the rung that adds the columns.</summary>
    public const int Version = 356;

    /// <summary>The rung's SQL.</summary>
    public const string MigrationSql = @"
ALTER TABLE collect.collection_log
    ADD COLUMN IF NOT EXISTS plan_fetch_pending integer,
    ADD COLUMN IF NOT EXISTS plan_fetch_pending_oldest_s integer,
    ADD COLUMN IF NOT EXISTS plan_fetch_left_out integer;

/* Postgres FREEZES a view's SELECT * column list at CREATE, so without this refresh the passthrough every
   read goes through would keep serving the pre-V356 column list forever - invisible on an UPGRADED store
   while working fine on a fresh one. The V14 lesson, V80's, V108's, V109's and V110's. */
CREATE OR REPLACE VIEW collect.v_collection_log AS SELECT * FROM collect.collection_log;";
}
