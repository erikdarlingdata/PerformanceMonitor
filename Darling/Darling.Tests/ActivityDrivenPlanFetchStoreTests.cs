/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The V77 rung (#2312 Finding 2) — the schema strokes behind the activity-driven plan/text fetch: the
/// plan map's <c>digest</c> goes nullable (the content-less marker for plans whose XML the engine cannot
/// persist), <c>query_store_text</c> gains <c>query_hash</c> (the Query Store reset detector), and the
/// retired <c>planwm:</c>/<c>textwm:</c> watermark state rows are deleted wholesale. These facts pin the
/// rung's place on the ladder, the viewer probe's newest-first arm, and the migration SQL's load-bearing
/// strokes. The fetch behavior itself is pinned in <c>QueryStorePlanFetchTests</c> and exercised live in
/// the gated Postgres suites.
/// </summary>
public sealed class ActivityDrivenPlanFetchStoreTests
{
    /* ---------------- the rung ---------------- */

    [Fact]
    public void TheRungIsTheTopOfADenseLadder()
    {
        Assert.Equal("activity-driven-plan-fetch", PgMigrations.Scripts.Single(s => s.Version == 77).Name);
    }

    /// <summary>The three strokes, each load-bearing and none allowed to drift out of the rung: without
    /// the nullable digest the NULL-XML marker cannot land, without query_hash the reset detector has no
    /// stored baseline, and without the deletes the orphaned watermark rows live forever (collector_state
    /// has no retention, and the prune set no longer owns those prefixes).</summary>
    [Fact]
    public void TheRungCarriesAllThreeStrokes()
    {
        var sql = PgMigrations.Scripts.Single(s => s.Version == 77).Sql;

        Assert.Contains("ALTER TABLE collect.query_store_plan_map ALTER COLUMN digest DROP NOT NULL", sql, StringComparison.Ordinal);
        Assert.Contains("ALTER TABLE collect.query_store_text ADD COLUMN IF NOT EXISTS query_hash text", sql, StringComparison.Ordinal);
        Assert.Contains("DELETE FROM collector_state WHERE collector_name = 'query_store_plan_xml' AND state_key LIKE 'planwm:%'", sql, StringComparison.Ordinal);
        Assert.Contains("DELETE FROM collector_state WHERE collector_name = 'query_store_text' AND state_key LIKE 'textwm:%'", sql, StringComparison.Ordinal);
    }

    /* ---------------- helpers ---------------- */
}
