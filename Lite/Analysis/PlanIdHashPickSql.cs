/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// The one definition of the <c>query_plan_hash</c> a plan_id takes in the plan regression reads (#10200). One plan_id can carry two hashes:
/// Query Store renumbers its ids from the start after a clear, a restore or a drop and recreate of a same-named database, so rows of two
/// generations share a (database, query_id, plan_id), and a plan can change its content under its id. The reads group plan_ids by this
/// hash, so the pick has to be one value for the same rows on every run.
///
/// <para>The pick is the hash of the plan_id's newest row by <c>last_execution_time</c>, ties on the hash (the largest). A NULL hash never
/// wins: <c>arg_max</c> skips a row whose argument is NULL. A NULL time ranks below every dated row, as Darling's
/// <c>ORDER BY last_execution_time DESC NULLS LAST</c> ranks it; the struct key maps it to <c>-infinity</c> because DuckDB compares a NULL
/// struct field as larger than every value (#9195).</para>
/// </summary>
internal static class PlanIdHashPickSql
{
    /// <summary>An aggregate over rows that carry <c>query_plan_hash</c> and <c>last_execution_time</c>.</summary>
    internal const string Expression =
        "arg_max(query_plan_hash, (COALESCE(last_execution_time, '-infinity'::TIMESTAMP), query_plan_hash))";
}
