/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

// Window contract tests for get_query_store_top.
using System;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #2364: <c>get_query_store_top</c> reports the window it actually served.
///
/// <para><b>The defect.</b> It reads raw <c>query_store_stats</c>, and on a store with the rollups armed that
/// table is dropped at four days — measured: a 4d 13h span over 17,162,516 rows under a
/// <c>policy_retention {"drop_after": "4 days"}</c>. A caller asking for 30 days therefore got at most four,
/// with <c>hours_back: 720</c> echoed back unchanged and nothing marking the difference.</para>
///
/// <para><b>Why this could not be fixed the way #2353 was.</b> That one routed to the hourly rollup. Here there
/// is no route: <c>QueryStoreTopSql</c> groups by <c>database_name, query_id, plan_id, query_hash,
/// replica_role</c> and the corrected CAGG groups by <c>database_name, module_name, query_hash</c> — no
/// <c>query_id</c>, no <c>plan_id</c>. Plan identity is the entire purpose of this tool, and a rollup grained to
/// it would approach the size of the raw data. So the fix is honesty, not routing.</para>
/// </summary>
public class QueryStoreTopWindowTests
{
    /// <summary>
    /// The floor probe walks the table's <c>(server_id, collection_time)</c> index in time order and stops at the
    /// first row, so it reads one row, not the retention window, while being bounded only by the window's end. A
    /// floor bounded below by the window's start called a quiet start a cut. The start bounds only the existence
    /// check that keeps an empty window null.
    /// </summary>
    [Fact]
    public void TheWindowFloorProbe_WalksTheIndexFromTheOldestRow_AndChecksTheWindowApart()
    {
        var sql = DarlingDataReader.QueryStoreWindowFloorSql;

        Assert.Contains("FROM collect.query_store_stats AS f", sql, StringComparison.Ordinal);
        Assert.Contains("AND   f.collection_time <= $3", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("f.collection_time >=", sql, StringComparison.Ordinal);
        Assert.Contains("ORDER BY f.collection_time", sql, StringComparison.Ordinal);
        Assert.Contains("LIMIT 1", sql, StringComparison.Ordinal);
    }





    /// <summary>
    /// The tool still reads RAW, and that is deliberate rather than an oversight — pinned so a well-meaning
    /// "route it to the rollup like #2353" edit has to confront why it cannot.
    /// </summary>
    [Fact]
    public void TheTool_StillReadsRaw_BecauseTheRollupCannotCarryPlanIdentity()
    {
        Assert.Contains("FROM query_store_stats", DarlingDataReader.QueryStoreTopSql, StringComparison.Ordinal);
        Assert.DoesNotContain("query_store_stats_corrected", DarlingDataReader.QueryStoreTopSql, StringComparison.Ordinal);
        Assert.DoesNotContain("query_store_stats_hourly", DarlingDataReader.QueryStoreTopSql, StringComparison.Ordinal);

        /* plan_id is the reason: it is a grouping key here and absent from every rollup. */
        Assert.Contains("plan_id", DarlingDataReader.QueryStoreTopSql, StringComparison.Ordinal);
    }
}
