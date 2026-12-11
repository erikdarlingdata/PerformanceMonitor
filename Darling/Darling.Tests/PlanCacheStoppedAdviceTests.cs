/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11371: the plan-cache source of <c>find_queries_by_text</c> blames a long pattern's common pieces only when its text index is Ready and the
/// match read was still running at the stop. Any other stop says the search reached its time budget and names the opt-in index.
/// </summary>
public sealed class PlanCacheStoppedAdviceTests
{
    private static readonly string LongPattern = new('x', DarlingMcpFindQueriesByTextTools.LongPatternLength + 14);

    private static QueryTextTrigramIndexTracker.Snapshot Snapshot(bool? enabled)
    {
        var tracker = new QueryTextTrigramIndexTracker();
        if (enabled is { } value)
        {
            tracker.Configure(value);
        }

        return tracker.Read();
    }

    [Fact]
    public void ALongPattern_WithTheIndexOff_NamesNoCommonPieces_AndNamesTheOption()
    {
        var advice = DarlingMcpFindQueriesByTextTools.PlanCacheStoppedAdvice("db_1", LongPattern, Snapshot(false), false);

        Assert.DoesNotContain("common pieces", advice, StringComparison.Ordinal);
        Assert.DoesNotContain("longer", advice, StringComparison.Ordinal);
        Assert.Contains("time budget", advice, StringComparison.Ordinal);
        Assert.Contains("update_service_flags query_text_trigram_index_enabled", advice, StringComparison.Ordinal);
        Assert.Contains("queryTextTrigramIndexEnabled", advice, StringComparison.Ordinal);
    }

    [Fact]
    public void ALongPattern_WithTheIndexOn_ButNoMatchReadRunning_NamesNoCommonPieces_AndWhereTheStateIs()
    {
        var advice = DarlingMcpFindQueriesByTextTools.PlanCacheStoppedAdvice("db_1", LongPattern, Snapshot(true), false);

        Assert.DoesNotContain("common pieces", advice, StringComparison.Ordinal);
        Assert.Contains("get_store_metrics query_text_index", advice, StringComparison.Ordinal);
        Assert.DoesNotContain("update_service_flags", advice, StringComparison.Ordinal);
    }

    [Fact]
    public void ALongPattern_WithTheIndexReady_AndTheMatchReadStillRunning_SaysCommonPieces()
    {
        var advice = DarlingMcpFindQueriesByTextTools.PlanCacheStoppedAdvice("db_1", LongPattern, Snapshot(true), true);

        Assert.Contains("common pieces", advice, StringComparison.Ordinal);
        Assert.DoesNotContain("longer", advice, StringComparison.Ordinal);
    }

    [Fact]
    public void AShortPattern_KeepsTheLongerPatternAdvice_AndNoDatabaseKeepsTheDatabaseAdvice()
    {
        var shortPattern = LongPattern[..(DarlingMcpFindQueriesByTextTools.LongPatternLength - 1)];

        Assert.Contains("longer, more specific pattern", DarlingMcpFindQueriesByTextTools.PlanCacheStoppedAdvice("db_1", shortPattern, Snapshot(false), false), StringComparison.Ordinal);
        Assert.Contains("longer, more specific pattern", DarlingMcpFindQueriesByTextTools.PlanCacheStoppedAdvice("db_1", shortPattern, Snapshot(true), true), StringComparison.Ordinal);
        Assert.Contains("database_name", DarlingMcpFindQueriesByTextTools.PlanCacheStoppedAdvice(null, LongPattern, Snapshot(false), false), StringComparison.Ordinal);
    }
}
