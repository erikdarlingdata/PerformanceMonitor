/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.RegularExpressions;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #8470: the <c>bad_actor_query</c> drill-down read is written once, as
/// <c>PerformanceMonitor.Common.DrillDownSql.BadActorDetail</c>, and Darling runs it with the "C" collation on its text pick
/// (#11246 and #11897 gave each app its own top CPU read, which print the same rows and text). Darling's
/// <see cref="PgDrillDownCollector.BadActorDetailSql"/> is that constant under the name the drill-down tests
/// use; Lite's <c>CollectBadActorDetail</c> assigns it to its command, which its
/// half of <c>DrillDownDopProvenanceParityTests</c> resolves. The rules the text carries, the #3648 per-plan
/// <c>max_dop</c> provenance and the #8317 <c>$5</c> database filter, are pinned here on the one text.
/// </summary>
public sealed class DrillDownSqlTests
{
    private static string CommonText(string name) => name switch
    {
        "BadActorDetail" => DrillDownSql.BadActorDetail,
        _ => throw new ArgumentOutOfRangeException(nameof(name), name, "not a DrillDownSql constant"),
    };

    [Fact]
    public void Darling_RunsTheCommonText_UnderItsOwnNames()
    {
        /* #11735: the one change Darling makes to the bad actor text is the "C" collation on its text pick, which DuckDB has no name for. */
        Assert.Equal(PgDrillDownCollector.BadActorDetailSql.Replace(" END COLLATE \"C\")", " END)", StringComparison.Ordinal), CommonText("BadActorDetail"));
    }

    [Theory]
    [InlineData("BadActorDetail")]
    public void TheCommonText_CarriesThePerPlanProvenanceShape_NotTheHashFoldedMaximum(string name)
    {
        var sql = CommonText(name);

        /* #3648: the headline is the NEWEST plan's reading, picked by a newest-first ranking with the tie-breakers
           spelled out (compile time, then CPU spent) and their null placement made explicit, because DuckDB and
           Postgres default DESC null placement differently. */
        Assert.Matches(
            new Regex(@"ROW_NUMBER\(\)\s+OVER\s*\(\s*PARTITION BY database_name, query_hash\s+ORDER BY collection_time DESC, creation_time DESC NULLS LAST, delta_worker_time DESC NULLS LAST\s*\)\s+AS newest_rn", RegexOptions.Singleline),
            sql);
        Assert.Contains("MAX(CASE WHEN newest_rn = 1 THEN max_dop END) AS max_dop", sql, StringComparison.Ordinal);

        /* The history: how many plans the group spans, the cross-plan maximum, and when it was last seen. */
        Assert.Contains("COUNT(DISTINCT query_plan_hash) AS plan_count", sql, StringComparison.Ordinal);
        Assert.Contains("MAX(max_dop) OVER (PARTITION BY database_name, query_hash) AS max_dop_any_plan", sql, StringComparison.Ordinal);
        Assert.Contains("MAX(max_dop_any_plan) AS max_dop_any_plan", sql, StringComparison.Ordinal);
        Assert.Contains("MAX(CASE WHEN max_dop = max_dop_any_plan THEN collection_time END) AS max_dop_any_plan_last_seen", sql, StringComparison.Ordinal);

        /* No bare hash-folded MAX(max_dop) projected as max_dop. */
        Assert.DoesNotContain("MAX(max_dop) AS max_dop", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void TheBadActorText_NarrowsToTheFindingsDatabase()
    {
        /* #8317: $4 is the hash and $5 the finding's database; an empty $5 keeps every database the hash ran in. */
        var badActor = CommonText("BadActorDetail");
        Assert.Contains("AND   query_hash = $4", badActor, StringComparison.Ordinal);
        Assert.Contains("AND   ($5 = '' OR database_name = $5)", badActor, StringComparison.Ordinal);
    }
}
