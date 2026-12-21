/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the Darling performance monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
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

    /// <summary>
    /// The routes a refusal's closing sentence offers, each an hours_back with the baseline it goes with (null is an omitted baseline). A route that names
    /// no baseline number keeps the caller's own baseline, and one that names no hours_back number keeps the caller's own hours_back.
    /// </summary>
    private static System.Collections.Generic.List<(int HoursBack, int? Baseline)> AdvisedRoutes(string refusal, int hoursBack, int? baseline)
        => AdvisedRoutesIn(McpHelpers.ErrorMessageOf(refusal), hoursBack, baseline, "hours_back");

    /// <summary>The routes of a refusal's message, reading the hours parameter under <paramref name="hoursName"/> (the web read calls it hours).</summary>
    internal static System.Collections.Generic.List<(int HoursBack, int? Baseline)> AdvisedRoutesIn(string text, int hoursBack, int? baseline, string hoursName)
    {
        var routes = new System.Collections.Generic.List<(int HoursBack, int? Baseline)>();
        foreach (var clause in AdviceClausesOf(text))
        {
            var hours = System.Text.RegularExpressions.Regex.Match(clause, @"(?<![A-Za-z0-9_])" + hoursName + @"(?![A-Za-z0-9_])\D*?(\d+)");
            var named = System.Text.RegularExpressions.Regex.Match(clause, @"(?<![A-Za-z0-9_])baseline_hours_back(?![A-Za-z0-9_])\D*?(\d+)");
            if (!hours.Success && !named.Success)
            {
                continue;
            }

            routes.Add((
                hours.Success ? int.Parse(hours.Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture) : hoursBack,
                named.Success ? int.Parse(named.Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture) : baseline));
        }

        return routes;
    }

    /// <summary>The clauses of a refusal's closing sentence, one per advised route.</summary>
    private static string[] AdviceClausesOf(string text)
    {
        var message = text.TrimEnd('.');
        return message[(message.LastIndexOf(". ", StringComparison.Ordinal) + 1)..].Split(", or ");
    }

    /// <summary>The advice clauses that point at hours_back (under <paramref name="hoursName"/>) or baseline_hours_back without a figure: a route the caller cannot follow.</summary>
    internal static System.Collections.Generic.List<string> AdviceClausesWithoutAFigure(string text, string hoursName)
        => AdviceClausesOf(text)
            .Where(clause => !clause.Any(char.IsDigit)
                && System.Text.RegularExpressions.Regex.IsMatch(clause, @"(?<![A-Za-z0-9_])(?:baseline_hours_back|" + hoursName + @")(?![A-Za-z0-9_])"))
            .ToList();

    /// <summary>The next call a route stands for: the hours_back validation, then the baseline window validation, both accepting it.</summary>
    internal static bool NextCallAccepts(int hoursBack, int? baseline)
        => McpHelpers.ValidateHoursBack(hoursBack) is null && McpHelpers.ValidateBaselineWindow(hoursBack, baseline, out _) is null;

    /// <summary>
    /// #12397: past half the 168-hour limit no baseline_hours_back can clear 2 x hours_back, so the refusal advises only routes (an hours_back with its baseline) the next call accepts as sent, each the largest hours_back its baseline admits.
    /// #12425: a baseline of 1 admits no hours_back, so a refusal within the limit then advises only a longer baseline, and every advised clause that names a parameter names its figure.
    /// </summary>
    [Theory]
    [InlineData(85, 150)]
    [InlineData(100, 150)]
    [InlineData(85, 151)]
    [InlineData(85, 168)]
    [InlineData(100, 2)]
    [InlineData(100, 167)]
    [InlineData(100, 168)]
    [InlineData(168, 1)]
    [InlineData(168, 168)]
    [InlineData(85, null)]
    [InlineData(1, 1)]
    [InlineData(4, 1)]
    public void ValidateBaselineWindow_Refusal_AdvisesOnlyRoutesTheNextCallAccepts(int hoursBack, int? baseline)
    {
        var refusal = McpHelpers.ValidateBaselineWindow(hoursBack, baseline, out _);

        Assert.NotNull(refusal);
        Assert.Empty(AdviceClausesWithoutAFigure(McpHelpers.ErrorMessageOf(refusal), "hours_back"));
        var routes = AdvisedRoutes(refusal, hoursBack, baseline);
        Assert.NotEmpty(routes);
        foreach (var (advisedHoursBack, advisedBaseline) in routes)
        {
            Assert.True(NextCallAccepts(advisedHoursBack, advisedBaseline), $"route {advisedHoursBack}/{advisedBaseline} is refused");
            Assert.False(NextCallAccepts(advisedHoursBack + 1, advisedBaseline), $"route {advisedHoursBack}/{advisedBaseline} is not the largest hours_back");
        }

        if (2 * hoursBack > McpHelpers.MaxHoursBack)
        {
            Assert.Contains(routes, r => r.HoursBack == McpHelpers.MaxHoursBack / 2 && (r.Baseline is null || r.Baseline == McpHelpers.MaxHoursBack));
            if (baseline is { } sent && sent / 2 < 1)
            {
                Assert.All(routes, r => Assert.Equal(McpHelpers.MaxHoursBack, r.Baseline));
            }
        }
        else if (baseline is { } tooShort && tooShort / 2 < 1)
        {
            Assert.All(routes, r => Assert.Equal(hoursBack, r.HoursBack));
        }

        if (baseline is { } own && own < McpHelpers.MaxHoursBack && own / 2 >= 1)
        {
            Assert.Contains(routes, r => r.HoursBack == own / 2 && r.Baseline == own);
        }
    }

    /// <summary>The whole numbers a message carries, a minus sign counted when it starts a number.</summary>
    internal static System.Collections.Generic.List<int> NumbersIn(string text)
    {
        var numbers = new System.Collections.Generic.List<int>();
        foreach (System.Text.RegularExpressions.Match m in System.Text.RegularExpressions.Regex.Matches(text, @"(?<![A-Za-z0-9_])-?\d+"))
        {
            numbers.Add(int.Parse(m.Value, System.Globalization.CultureInfo.InvariantCulture));
        }

        return numbers;
    }

    /// <summary>
    /// #12425: a baseline shorter than hours_back leaves the baseline window running past the comparison's end. The refusal names no number below zero, and each figure appears at least as often as the description and the advice give it:
    /// hours_back twice (the comparison window, the baseline window's length) and the baseline twice (the baseline window's start, the baseline_hours_back echoed), plus the advice's own.
    /// </summary>
    [Theory]
    [InlineData(4, 1)]
    [InlineData(4, 3)]
    [InlineData(24, 5)]
    [InlineData(100, 3)]
    [InlineData(100, 99)]
    [InlineData(168, 1)]
    [InlineData(168, 167)]
    public void ValidateBaselineWindow_ABaselineShorterThanHoursBack_NamesNoNegativeHour(int hoursBack, int baseline)
    {
        var refusal = McpHelpers.ValidateBaselineWindow(hoursBack, baseline, out _);

        Assert.NotNull(refusal);
        var message = McpHelpers.ErrorMessageOf(refusal);
        var numbers = NumbersIn(message);
        Assert.DoesNotContain(numbers, n => n < 0);

        var advice = NumbersIn(message[(message.IndexOf(". ", StringComparison.Ordinal) + 1)..]);
        var described = new[] { hoursBack, baseline };
        foreach (var figure in described.Distinct())
        {
            var given = 2 * described.Count(n => n == figure) + advice.Count(n => n == figure);
            var seen = numbers.Count(n => n == figure);
            Assert.True(seen >= given, $"{figure} appears {seen} times, the description and the advice give it {given}");
        }
    }

    /// <summary>#12397: while 2 x hours_back fits inside the limit the overlap refusal advises a baseline_hours_back of 2 x hours_back and, #12425, the hours_back the baseline sent admits (half of it), and the next call accepts each.</summary>
    [Theory]
    [InlineData(4, 5)]
    [InlineData(60, 100)]
    [InlineData(84, 100)]
    [InlineData(2, 3)]
    [InlineData(84, 167)]
    public void ValidateBaselineWindow_OverlapWithinTheLimit_AdvisesABaselineOfTwiceHoursBack(int hoursBack, int baseline)
    {
        var refusal = McpHelpers.ValidateBaselineWindow(hoursBack, baseline, out _);

        Assert.NotNull(refusal);
        Assert.Empty(AdviceClausesWithoutAFigure(McpHelpers.ErrorMessageOf(refusal), "hours_back"));
        var routes = AdvisedRoutes(refusal, hoursBack, baseline);
        Assert.Contains(routes, r => r.HoursBack == hoursBack && r.Baseline == 2 * hoursBack);
        Assert.Contains(routes, r => r.HoursBack == baseline / 2 && r.Baseline == baseline);
        foreach (var (advisedHoursBack, advisedBaseline) in routes)
        {
            Assert.True(NextCallAccepts(advisedHoursBack, advisedBaseline), $"route {advisedHoursBack}/{advisedBaseline} is refused");
            Assert.False(NextCallAccepts(advisedHoursBack + 1, advisedBaseline), $"route {advisedHoursBack}/{advisedBaseline} is not the largest hours_back");
        }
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
