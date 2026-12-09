/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.RegularExpressions;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11061: <see cref="ViewerDataService.WithPerKeyIntervalArms"/> reads every interval-table arm of a by-keys statement per key, or throws. An
/// arm it missed would read its rows with no key filter and still give the right page, so a miss has to be loud.
/// </summary>
public sealed class QueryStoreGridPerKeyArmsTests
{
    /// <summary>Two interval arms and the closed-day rollup's arm, each with its by-keys slot, as the grid's prefixes write them.</summary>
    private const string TwoArms =
        "WITH deduped AS NOT MATERIALIZED (\n"
        + "    SELECT *\n"
        + "    FROM query_store_interval_wide\n"
        + "    WHERE server_id = $1\n"
        + "    /*BYKEYS*/\n"
        + "    UNION ALL\n"
        + "    SELECT *\n"
        + "    FROM query_store_interval_wide\n"
        + "    WHERE server_id = $1\n"
        + "    AND   query_id > 0\n"
        + "    /*BYKEYS*/\n"
        + "    UNION ALL\n"
        + "    SELECT *\n"
        + "    FROM query_store_grid_daily\n"
        + "    WHERE server_id = $1\n"
        + "    /*BYKEYS*/\n"
        + "),\n";

    private static int PerKeyArms(string sql) => Regex.Matches(sql, @"\) AS fk\r?\n").Count;

    private static int Count(string sql, string literal) => Regex.Matches(sql, Regex.Escape(literal)).Count;

    /// <summary>
    /// Each of the four per-key texts reads every interval arm of its statement per key: the table text 1, the table split 2, the rollup 2 and
    /// the rollup split 4. Each keeps every <see cref="QueryStoreIntervalWide.PurgeEdgeMarginSql"/> of its by-keys text, so the edge-margin
    /// rewrite (<see cref="QueryStoreIntervalWide.WithEdgeMargin"/>) reaches the same floors in both. A well-formed prefix keeps the rollup arm's slot.
    /// </summary>
    [Fact]
    public void EveryPerKeyText_ReadsEachIntervalArmPerKey_AndKeepsItsByKeysTextsEdgeMargins()
    {
        var texts = new (string Label, string ByKeys, ViewerDataService.PerKeyStatement PerKey, int Arms)[]
        {
            ("table", ViewerDataService.QueryStoreTopTableByKeysSql, ViewerDataService.QueryStoreTopTablePerKeySql, 1),
            ("table split", ViewerDataService.QueryStoreTopTableSplitByKeysSql, ViewerDataService.QueryStoreTopTableSplitPerKeySql, 2),
            ("rollup", ViewerDataService.QueryStoreTopRollupStatements(false, TimeSpan.FromHours(1)).Item2, ViewerDataService.QueryStoreTopRollupPerKeyStatement(false, TimeSpan.FromHours(1)), 2),
            ("rollup split", ViewerDataService.QueryStoreTopRollupStatements(true, TimeSpan.FromHours(1)).Item2, ViewerDataService.QueryStoreTopRollupPerKeyStatement(true, TimeSpan.FromHours(1)), 4),
        };

        foreach (var (label, byKeys, perKey, arms) in texts)
        {
            Assert.True(PerKeyArms(perKey.Sql) == arms, $"{label}: {PerKeyArms(perKey.Sql)} interval arms read per key, expected {arms}");
            var margins = Count(byKeys, QueryStoreIntervalWide.PurgeEdgeMarginSql);
            Assert.True(margins > 0, $"{label}: the by-keys text has no edge margin to rewrite");
            Assert.True(Count(perKey.Sql, QueryStoreIntervalWide.PurgeEdgeMarginSql) == margins,
                $"{label}: the per-key text has {Count(perKey.Sql, QueryStoreIntervalWide.PurgeEdgeMarginSql)} edge margins, its by-keys text {margins}");
        }

        var rewritten = ViewerDataService.WithPerKeyIntervalArms(TwoArms);
        Assert.Equal(2, PerKeyArms(rewritten));
        Assert.Equal(1, Count(rewritten, "/*BYKEYS*/"));
    }

    /// <summary>An interval arm the rewrite cannot read per key, one whose slot is gone or whose <c>FROM</c> carries an alias, throws.</summary>
    [Theory]
    [InlineData("the second arm has no slot", "    AND   query_id > 0\n    /*BYKEYS*/\n", "    AND   query_id > 0\n")]
    [InlineData("the second arm's FROM is aliased", "    SELECT *\n    FROM query_store_interval_wide\n    WHERE server_id = $1\n    AND", "    SELECT *\n    FROM query_store_interval_wide AS w\n    WHERE server_id = $1\n    AND")]
    public void WithPerKeyIntervalArms_Throws_WhenAnIntervalArmIsMissed(string because, string find, string replace)
    {
        var prefix = TwoArms.Replace(find, replace, StringComparison.Ordinal);
        Assert.NotEqual(TwoArms, prefix);
        var thrown = Assert.Throws<InvalidOperationException>(() => ViewerDataService.WithPerKeyIntervalArms(prefix));
        Assert.True(thrown.Message.Contains("2 query_store_interval_wide arms", StringComparison.Ordinal), $"{because}: {thrown.Message}");
    }
}
