/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Common;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #3898 D3 head pins for <c>get_latch_stats</c>'s Lite twin (wave E, lane e4). Darling's twin is
/// <c>Darling.Tests/McpToolGuideHeadsLatchTests</c>, which also holds the cross-SKU lockstep pin.
/// </summary>
public sealed class McpToolGuideHeadsLatchTests
{
    private static readonly string[] HeadFacts =
    [
        "Darling sums waits over the whole hours_back window and returns the top classes by that total",
        "Lite: LATEST IS A TIME, only the newest snapshot within hours_back, paged to limit, heaviest last-interval wait first",
        "interval_seconds, both per-second rates and (on Darling) severity come from the LATEST interval only",
        "they are null, never 0 or LOW",
        "Zero rows: not_collected on a non-SQL Server target, else unavailable, never empty",
    ];

    [Fact]
    public void GetLatchStatsHead_CarriesEveryGuardrailFact_AndThePointer()
    {
        var served = McpToolGuideTests.Served("get_latch_stats");
        Assert.NotNull(served.Tail);
        Assert.EndsWith(McpToolGuide.GuidePointer, served.Served, StringComparison.Ordinal);
        Assert.True(served.Served.Length <= 620, $"get_latch_stats: served head {served.Served.Length} is over the 620 target");
        Assert.All(served.ParameterDescriptionLengths, p => Assert.True(p.Length <= 200, $"get_latch_stats.{p.Parameter}: {p.Length} > 200"));

        foreach (var fact in HeadFacts)
        {
            Assert.Contains(fact, served.Served, StringComparison.Ordinal);
        }
    }

    /// <summary>D6: the shared head names neither product's exclusive field. Lite's own paging fields
    /// (truncated, captured_at) stay off the shared head and live only in Lite's tail; Darling's severity
    /// block never appears here at all.</summary>
    [Fact]
    public void SharedHead_KeepsPerProductFieldsOffIt_AndLiteTailKeepsItsOwn()
    {
        var served = McpToolGuideTests.Served("get_latch_stats");
        Assert.DoesNotContain("truncated", served.Served, StringComparison.Ordinal);
        Assert.DoesNotContain("captured_at", served.Served, StringComparison.Ordinal);
        Assert.DoesNotContain("severity_banded_from", served.Served, StringComparison.Ordinal);
        Assert.Contains("truncated", served.Tail!, StringComparison.Ordinal);
        Assert.Contains("captured_at", served.Tail!, StringComparison.Ordinal);
        Assert.DoesNotContain("severity_banded_from", served.Tail!, StringComparison.Ordinal);
    }

    /// <summary>Nothing dropped from Lite's original: the LATEST-IS-A-TIME sentence, the page-bounded-by-limit
    /// rule and the restart null list all ride verbatim in the tail get_tool_guide serves.
    /// <c>dropcheck.py</c> is the formal check; this pins the sentences most likely to be paraphrased by a
    /// future edit.</summary>
    [Fact]
    public void LiteTail_KeepsEveryOriginalSentence()
    {
        var tail = McpToolGuideTests.Served("get_latch_stats").Tail!;
        Assert.Contains("Gets the latest latch-contention snapshot by latch class", tail, StringComparison.Ordinal);
        Assert.Contains("LATEST IS A TIME: this is the newest snapshot found within hours_back of as_of, not an aggregate over those hours", tail, StringComparison.Ordinal);
        Assert.Contains("THE PAGE IS BOUNDED BY limit: latches_returned is how many latch classes you got, heaviest last-interval wait first", tail, StringComparison.Ordinal);
        Assert.Contains("null, never 0, so a restart cannot read as a quiet latch; interval_seconds is also null, with the deltas standing, on a row collected before the interval was stored.", tail, StringComparison.Ordinal);
    }

    /// <summary>#10489: the latch-class sentences both SKUs' tails carry word for word. Darling's
    /// <c>McpToolGuideHeadsLatchTests</c> holds the same text.</summary>
    internal const string LatchClassMeanings =
        "ACCESS_METHODS_DATASET_PARENT synchronizes child dataset access to the parent dataset during parallel operations, " +
        "and FGCB_ADD_REMOVE synchronizes filegroup add, drop, grow and shrink file operations. " +
        "Every page latch reports under the one BUFFER class, where contention can mean hot pages or slow I/O.";

    /// <summary>The latch classes keep Microsoft's meaning (sys.dm_os_latch_stats): ACCESS_METHODS_DATASET_PARENT
    /// synchronizes parallel operations, FGCB_ADD_REMOVE covers file add, drop, grow and shrink, and every page
    /// latch reports under BUFFER. The old reading of them as allocation contention "(often TempDB)" must not come
    /// back, in the head or the tail.</summary>
    [Fact]
    public void LatchClasses_KeepMicrosoftsMeaning_NotATempDbReading()
    {
        var served = McpToolGuideTests.Served("get_latch_stats");
        var whole = served.Served + " " + served.Tail;
        Assert.DoesNotContain("TempDB allocation contention", whole, StringComparison.Ordinal);
        Assert.DoesNotContain("(often TempDB)", whole, StringComparison.Ordinal);
        Assert.Contains(LatchClassMeanings, served.Tail!, StringComparison.Ordinal);
    }
}
