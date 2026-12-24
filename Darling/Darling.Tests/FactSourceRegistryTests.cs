/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #3541 A13: <c>get_analysis_facts</c>' <c>source</c> filter documented four of the engine's fifteen sources
/// and applied an unknown one as an equality filter, so a caller who typed any of the other eleven read
/// <c>[]</c> as "no facts of that kind" for a value that could never have matched. The accepted set is now
/// <see cref="FactScorer.KnownSources"/>, published in both SKUs' descriptions and enforced by refusal.
///
/// </summary>
public sealed class FactSourceRegistryTests
{
    [Fact]
    public void TheRegistry_IsSorted_AndLowercaseSnakeCase()
    {
        Assert.Equal(FactScorer.KnownSources.Order(StringComparer.Ordinal).ToArray(), FactScorer.KnownSources.ToArray());
        Assert.Equal(FactScorer.KnownSources.Distinct(StringComparer.Ordinal).Count(), FactScorer.KnownSources.Count);
        Assert.All(FactScorer.KnownSources, s => Assert.Matches("^[a-z_]+$", s));
        /* The count the campaign wrote down was fourteen; coverage (#3538) made fifteen; the eleven pg_
           sources of the PostgreSQL-target vocabulary (#3542 D2) made twenty-six; the three v2 families (#3691:
           pg_io, pg_replication, pg_bloat) made twenty-nine; the wave-3 blocking family's stub source (#3691
           between waves: pg_blocking) made thirty; the three v3 families' stub sources (#3691 v3 plumbing:
           pg_plans, pg_kernel, pg_memory) made thirty-three; lane 38's object-growth source (pg_growth, declared with its
           family — no stub) made thirty-four. A moved count is a moved contract, and the description on both SKUs spells
           the list out. */
        Assert.Equal(34, FactScorer.KnownSources.Count);

        /* And the pg_ members are exactly PgTargetSources.All — declared once, registered once. */
        Assert.Equal(
            PgTargetSources.All.ToArray(),
            FactScorer.KnownSources.Where(PgTargetSources.IsPgSource).ToArray());
    }

    [Fact]
    public void AnUnknownSource_IsRefusedWithTheWholeSet_AndAKnownOneInAnyCasePasses()
    {
        var refusal = McpHelpers.ValidateChoice("perfmon", FactScorer.KnownSources, "source");
        Assert.NotNull(refusal);
        Assert.StartsWith("Invalid source value 'perfmon'", McpHelpers.ErrorMessageOf(refusal!), StringComparison.Ordinal);
        Assert.Contains(string.Join(", ", FactScorer.KnownSources), refusal, StringComparison.Ordinal);

        Assert.Null(McpHelpers.ValidateChoice("waits", FactScorer.KnownSources, "source"));
        Assert.Null(McpHelpers.ValidateChoice("Bad_Actor", FactScorer.KnownSources, "source"));
        Assert.Null(McpHelpers.ValidateChoice(null, FactScorer.KnownSources, "source"));
        Assert.Null(McpHelpers.ValidateChoice("  ", FactScorer.KnownSources, "source"));
    }
}
