/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the Darling performance monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5633 items 10, 12 and 23, each pinned on the shape that was wrong:
/// audit_config called a Developer Edition server "Enterprise" (it mapped engine edition 3); compare_analysis
/// accepted overlapping windows (it only checked baseline_hours_back &gt; hours_back, and defaulted to 28 whatever
/// hours_back was); get_read_latency reported percentiles (bucket upper bounds) above max_ms.
/// </summary>
public sealed class McpToolAudit5633L3Tests
{
    /* The call site: audit_config passes the stored properties row (or null) and the fact, and no SERVER_EDITION fact is involved, so a
       properties row for an Azure SQL Database keeps its own memory figure even when that fact is missing (#7552 item 7). */
    [Theory]
    [InlineData(1023, 1022, 3, 1022)]
    [InlineData(1023, 1022, 2, 1022)]
    [InlineData(1023, 0, 3, 1023)]
    [InlineData(1023, 1022, 5, 1023)]
    public void AuditPhysicalMemoryMb_QuotesTheServerProperty_SoTheConfigurationTabPrintsOneNumber(double fact, long property, int engineEdition, double expected)
        => Assert.Equal(expected, DarlingMcpTools.AuditPhysicalMemoryMb(fact, PropertiesRow(engineEdition, property)));

    [Fact]
    public void AuditPhysicalMemoryMb_KeepsTheFact_WhenTheStoreHoldsNoPropertiesRow()
        => Assert.Equal(1023, DarlingMcpTools.AuditPhysicalMemoryMb(1023, null));

    private static DarlingDataReader.ServerPropertiesReadRow PropertiesRow(int engineEdition, long physicalMemoryMb)
        => new(DateTime.UtcNow, "Developer Edition (64-bit)", "16.0.1000.6", "RTM", null, engineEdition, 8, 1, physicalMemoryMb, 1, 8,
            false, false, null, null);

    [Theory]
    [InlineData("Developer Edition (64-bit)", 3)]
    [InlineData("Enterprise Evaluation Edition (64-bit)", 3)]
    [InlineData("Standard Edition (64-bit)", 2)]
    public void AuditEditionLabel_ReportsTheStoredEditionString_NotTheEngineEditionWord(string stored, int engineEdition)
    {
        var (name, note) = DarlingMcpTools.AuditEditionLabel(stored, engineEdition);

        Assert.Equal(stored, name);
        Assert.Null(note);
    }

    [Fact]
    public void AuditEditionLabel_FallsBackToTheEngineLabel_AndSaysSo_WhenTheStoreHoldsNoEditionString()
    {
        var (name, note) = DarlingMcpTools.AuditEditionLabel("  ", 3);

        Assert.Equal("Enterprise", name);
        Assert.NotNull(note);
        Assert.Contains("engine edition", note, StringComparison.Ordinal);
        Assert.Contains("Developer", note, StringComparison.Ordinal);

        var (unknownName, unknownNote) = DarlingMcpTools.AuditEditionLabel(null, 0);
        Assert.Equal("Unknown", unknownName);
        Assert.NotNull(unknownNote);
    }

    [Theory]
    [InlineData(4, null, 28)]
    [InlineData(1, null, 25)]
    [InlineData(24, null, 48)]
    [InlineData(48, null, 96)]
    [InlineData(4, 8, 8)]
    [InlineData(4, 100, 100)]
    public void ValidateBaselineWindow_AcceptsDisjointWindows_AndDefaultsFromHoursBack(int hoursBack, int? baseline, int expected)
    {
        Assert.Null(McpHelpers.ValidateBaselineWindow(hoursBack, baseline, out var resolved));
        Assert.Equal(expected, resolved);
    }

    [Theory]
    [InlineData(4, 5)]
    [InlineData(4, 7)]
    [InlineData(24, 30)]
    public void ValidateBaselineWindow_RefusesOverlappingWindows_NamingBoth(int hoursBack, int baseline)
    {
        var refusal = McpHelpers.ValidateBaselineWindow(hoursBack, baseline, out _);

        Assert.NotNull(refusal);
        var message = McpHelpers.ErrorMessageOf(refusal);
        Assert.Contains("overlap", message, StringComparison.Ordinal);
        Assert.Contains($"last {hoursBack} hours", message, StringComparison.Ordinal);
        Assert.Contains($"baseline_hours_back {baseline}", message, StringComparison.Ordinal);
        Assert.Contains($"{2 * hoursBack}", message, StringComparison.Ordinal);
    }

    /// <summary>#11911: a baseline past the 168-hour limit is refused under its own name, with its own value and the pair's limit, and an hours_back past the limit still names hours_back.</summary>
    [Theory]
    [InlineData(168, 336)]
    [InlineData(4, 169)]
    [InlineData(4, 0)]
    public void ValidateBaselineWindow_ABaselineOutsideTheLimit_NamesBaselineHoursBack(int hoursBack, int baseline)
    {
        var refusal = McpHelpers.ValidateBaselineWindow(hoursBack, baseline, out _);

        Assert.NotNull(refusal);
        var message = McpHelpers.ErrorMessageOf(refusal);
        Assert.Equal("baseline_hours_back", System.Text.Json.JsonDocument.Parse(refusal).RootElement.GetProperty("hints").GetProperty("parameter").GetString());
        Assert.Contains($"baseline_hours_back value '{baseline}'", message.Replace("Invalid baseline_hours_back value", "baseline_hours_back value"), StringComparison.Ordinal);
        Assert.DoesNotContain("hours_back value", message.Replace("baseline_hours_back value", string.Empty), StringComparison.Ordinal);
        Assert.Contains("168", message, StringComparison.Ordinal);
        if (baseline > 168)
            Assert.Contains("84", message, StringComparison.Ordinal);

        var hoursBackRefusal = McpHelpers.ValidateHoursBack(200);
        Assert.Equal("hours_back", System.Text.Json.JsonDocument.Parse(hoursBackRefusal!).RootElement.GetProperty("hints").GetProperty("parameter").GetString());
    }

    [Fact]
    public void ValidateBaselineWindow_OmittedBaseline_PastHalfTheCeiling_IsRefusedWithTheRealReason()
    {
        var refusal = McpHelpers.ValidateBaselineWindow(100, null, out _);

        Assert.NotNull(refusal);
        Assert.Contains("no room", McpHelpers.ErrorMessageOf(refusal), StringComparison.Ordinal);
    }

    /// <summary>The values an overlap refusal's closing advice tells the caller to send next, as (parameter, value) pairs.</summary>
    private static System.Collections.Generic.List<(string Parameter, int Value)> AdvisedValues(string refusal)
    {
        var message = McpHelpers.ErrorMessageOf(refusal);
        var at = message.LastIndexOf("Pass ", StringComparison.Ordinal);
        Assert.True(at >= 0, "the refusal closes with advice");

        var advised = new System.Collections.Generic.List<(string Parameter, int Value)>();
        foreach (System.Text.RegularExpressions.Match match in System.Text.RegularExpressions.Regex.Matches(message[at..], @"(?<![A-Za-z0-9_])(baseline_hours_back|hours_back)\D*?(\d+)"))
        {
            advised.Add((match.Groups[1].Value, int.Parse(match.Groups[2].Value, System.Globalization.CultureInfo.InvariantCulture)));
        }

        return advised;
    }

    /// <summary>#12397: past half the 168-hour limit no baseline_hours_back can clear 2 x hours_back, so the overlap refusal advises only values the next call accepts.</summary>
    [Theory]
    [InlineData(85, 168)]
    [InlineData(100, 168)]
    [InlineData(100, 150)]
    [InlineData(168, 168)]
    public void ValidateBaselineWindow_OverlapPastHalfTheLimit_AdvisesOnlyValuesTheNextCallAccepts(int hoursBack, int baseline)
    {
        var refusal = McpHelpers.ValidateBaselineWindow(hoursBack, baseline, out _);

        Assert.NotNull(refusal);
        var advised = AdvisedValues(refusal);
        Assert.NotEmpty(advised);
        foreach (var (parameter, value) in advised)
        {
            Assert.InRange(value, 1, McpHelpers.MaxHoursBack);
            if (parameter == "hours_back")
            {
                Assert.Null(McpHelpers.ValidateBaselineWindow(value, McpHelpers.MaxHoursBack, out _));
                Assert.Null(McpHelpers.ValidateBaselineWindow(value, null, out _));
                Assert.NotNull(McpHelpers.ValidateBaselineWindow(value + 1, McpHelpers.MaxHoursBack, out _));
            }
            else
            {
                Assert.Null(McpHelpers.ValidateBaselineWindow(hoursBack, value, out _));
            }
        }
    }

    /// <summary>#12397: while 2 x hours_back fits inside the limit the overlap refusal still advises a baseline_hours_back of 2 x hours_back, and the next call accepts it.</summary>
    [Theory]
    [InlineData(4, 5)]
    [InlineData(60, 100)]
    [InlineData(84, 100)]
    public void ValidateBaselineWindow_OverlapWithinTheLimit_AdvisesABaselineOfTwiceHoursBack(int hoursBack, int baseline)
    {
        var refusal = McpHelpers.ValidateBaselineWindow(hoursBack, baseline, out _);

        Assert.NotNull(refusal);
        var advised = Assert.Single(AdvisedValues(refusal), a => a.Parameter == "baseline_hours_back");
        Assert.Equal(2 * hoursBack, advised.Value);
        Assert.Null(McpHelpers.ValidateBaselineWindow(hoursBack, advised.Value, out _));
    }

    [Fact]
    public void FromBuckets_CapsEachPercentileAtMax_SoNoneExceedsTheSlowestReadSeen()
    {
        var bounds = ReadLatencyAccumulator.BucketUpperBoundsMs;
        var counts = new long[bounds.Length + 1];
        /* The issue's field shape: every sample landed in the bucket past 3,568 ms, the slowest took 3,568. */
        counts[ReadLatencyAccumulator.BucketIndexFor(3_568)] = 100;

        foreach (var p in new[] { 0.50, 0.95, 0.99 })
        {
            var uncapped = ReadLatencyPercentiles.FromBuckets(counts, bounds, p);
            var capped = ReadLatencyPercentiles.FromBuckets(counts, bounds, p, maxMs: 3_568);

            Assert.True(uncapped!.Value.UpperBoundMs > 3_568, "the old shape: the bucket bound is above max");
            Assert.Equal(3_568, capped!.Value.UpperBoundMs);
            Assert.False(capped.Value.IsAtLeast);
        }
    }

    [Fact]
    public void FromBuckets_LeavesABoundAlone_WhenItIsAtOrBelowMax_AndKeepsTheOverflowFloor()
    {
        var bounds = ReadLatencyAccumulator.BucketUpperBoundsMs;
        var counts = new long[bounds.Length + 1];
        counts[ReadLatencyAccumulator.BucketIndexFor(50)] = 10;

        var low = ReadLatencyPercentiles.FromBuckets(counts, bounds, 0.5, maxMs: 90_000);
        Assert.Equal(bounds[ReadLatencyAccumulator.BucketIndexFor(50)], low!.Value.UpperBoundMs);

        var overflow = new long[bounds.Length + 1];
        overflow[^1] = 5;
        var floor = ReadLatencyPercentiles.FromBuckets(overflow, bounds, 0.5, maxMs: 300_000);
        Assert.Equal(bounds[^1], floor!.Value.UpperBoundMs);
        Assert.True(floor.Value.IsAtLeast);
    }
}
