/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V330 (#10262): the statement hash (<c>query_hash</c>) on the PLAN_REGRESSION per-day totals (<c>collect.plan_regression_daily</c>) and on
/// their blocks (<c>collect.plan_regression_block</c>), so the daily read keys its compare by (database, query_id, query_hash, replica) as the
/// raw and interval table reads do. Query Store numbers its query ids from 1 again after a clear, a restore or a drop and recreate of a
/// same-named database, so one query_id can hold two statements in the window, and only the statement hash tells them apart.
///
/// <para><b>No rows move.</b> Each table gains one nullable text column with no default, which PostgreSQL records in the catalog only, so the
/// rung costs the same on a store with years of days as on an empty one. A day or block built before the rung keeps a NULL
/// <c>query_hash</c>, and the daily read takes NULL as a key of its own: its rows are compared with each other only, never with a
/// statement whose hash is known. The builder writes the hash on every day it builds from the rung on, so the window holds only days
/// built with the hash once the window's length has passed. The unique keys do not change: the hash is the statement of the row's
/// (query_id, plan_id, plan hash), and the builder writes the largest one when a day holds two.</para>
/// </summary>
public static class PlanRegressionDailyQueryHash
{
    /// <summary>
    /// The store schema version that adds the columns. The one place the number is written: the migration, the schema version
    /// constant and the viewer's version map read it, so renumbering the rung is a change to this line.
    /// </summary>
    public const int Version = 330;

    /// <summary>The DDL of the rung. Catalog-only <c>ADD COLUMN</c>s, each holding its lock for an instant. Idempotent.</summary>
    public const string AddColumnsSql = """
ALTER TABLE collect.plan_regression_daily ADD COLUMN IF NOT EXISTS query_hash text;
ALTER TABLE collect.plan_regression_block ADD COLUMN IF NOT EXISTS query_hash text;
""";
}
