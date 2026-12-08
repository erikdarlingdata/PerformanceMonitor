/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10535: the plan risk engine on fixed candidates. Each grant's figures are chosen so a boundary falls on an exact tenth, and the
/// fixed-grant candidates come from parsed plan fixtures (<see cref="PlanRiskPlanXml"/>), so the extractor's consumer rule is in the path.
/// </summary>
public sealed class PerfCastPlanRiskEngineTests
{
    private static readonly DateTime AsOf = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);

    /// <summary>A scaling grant: a Sort over a growing scan.</summary>
    private static PlanRiskPlanFacts Grant(long requiredKb, long desiredKb, long? availableKb = null) =>
        new(requiredKb, desiredKb, true, availableKb, false, ["Sort"]);

    private static PlanRiskCandidate Candidate(string hash, PlanRiskPlanFacts? plan, double cpuMs = 1000, int rank = 1, long spills = 0) =>
        new(hash, "db", cpuMs, rank, plan, false, spills, spills > 0 ? AsOf.AddHours(-2) : null);

    private static PlanRiskResult Compute(long? lineKb, params PlanRiskCandidate[] candidates) =>
        PlanRiskEngine.Compute(new PlanRiskRequest(candidates, lineKb));

    [Fact]
    public void FixedGrant_IsNeverFlagged_AtAnyMultiplier()
    {
        var scan = PlanRiskPlanXml.Scan(100000, 100000);
        var noRowPart = PlanRiskPlanXml.Facts(PlanRiskPlanXml.Plan(PlanRiskPlanXml.Statement(40960, 40960, PlanRiskPlanXml.Sort(scan))));
        var topNOnly = PlanRiskPlanXml.Facts(PlanRiskPlanXml.Plan(PlanRiskPlanXml.Statement(1024, 40960, PlanRiskPlanXml.TopNSort(PlanRiskPlanXml.Scan(100000, 100000)))));
        var pointSeekBuild = PlanRiskPlanXml.Facts(PlanRiskPlanXml.Plan(PlanRiskPlanXml.Statement(1024, 40960,
            PlanRiskPlanXml.Hash(PlanRiskPlanXml.Seek(3, 100000), PlanRiskPlanXml.Seek(2, 100000)))));

        /* The line is below every grant at 1x: a grant that scaled would be capped_today. */
        var result = Compute(1000, Candidate("0xA", noRowPart), Candidate("0xB", topNOnly), Candidate("0xC", pointSeekBuild));

        Assert.Empty(result.Queries);
        Assert.Equal(0, result.QueriesLeftOff);
        Assert.Equal(3, result.QueriesChecked);
        Assert.Equal(3, result.PlansParsed);
        Assert.Equal(PlanRiskEngine.StateNothingFlagged, result.State);
    }

    [Fact]
    public void CrossingMultiplier_IsTheSmallestStepThatCrosses()
    {
        /* 1,000 + 10,000 x 1.9 = 20,000: equal to the line at 1.9x is not over it, so the crossing is 2.0x. */
        var atLine = Assert.Single(Compute(20000, Candidate("0xA", Grant(1000, 11000))).Queries);
        Assert.Equal(2.0m, atLine.CrossingMultiplier);
        Assert.Equal(PlanRiskEngine.EntryCrossesWithGrowth, atLine.State);
        Assert.Equal(PlanRiskEngine.SignalGrant, atLine.Signal);
        Assert.Equal(20000, atLine.LineKb);
        Assert.Equal(PlanRiskEngine.LineSourceSemaphore, atLine.LineSource);
        Assert.Equal(11000, atLine.TodayKb);
        Assert.Equal(21000, atLine.ProjectedKb);

        Assert.Equal(2.0m, Assert.Single(Compute(20001, Candidate("0xA", Grant(1000, 11000))).Queries).CrossingMultiplier);
        Assert.Equal(1.9m, Assert.Single(Compute(19999, Candidate("0xA", Grant(1000, 11000))).Queries).CrossingMultiplier);
    }

    [Fact]
    public void QueryCrossingAtNoMultiplierInRange_IsNotListed()
    {
        /* 1,000 + 1,100 x 10 = 12,000: equal at 10.0x, the top of the range, so it crosses at none. */
        var equal = Compute(12000, Candidate("0xA", Grant(1000, 2100)));
        Assert.Empty(equal.Queries);
        Assert.Equal(PlanRiskEngine.StateNothingFlagged, equal.State);
        Assert.Equal(1, equal.QueriesChecked);

        var under = Assert.Single(Compute(11999, Candidate("0xA", Grant(1000, 2100))).Queries);
        Assert.Equal(10.0m, under.CrossingMultiplier);
    }

    [Fact]
    public void GrantOverTheLineToday_IsCappedToday()
    {
        var result = Compute(20000,
            Candidate("0xGROW", Grant(1000, 11000), cpuMs: 9000, rank: 1),
            Candidate("0xCAP", Grant(1000, 25000), cpuMs: 10, rank: 2));

        Assert.Equal(["0xCAP", "0xGROW"], result.Queries.Select(q => q.QueryHash));
        var capped = result.Queries[0];
        Assert.Equal(PlanRiskEngine.EntryCappedToday, capped.State);
        Assert.Equal(1.0m, capped.CrossingMultiplier);
        Assert.Equal(25000, capped.TodayKb);
        Assert.Equal(PlanRiskEngine.StatePlanRisk, result.State);
    }

    [Fact]
    public void SpillToday_IsListedAtOneX()
    {
        var fixedGrant = new PlanRiskPlanFacts(5000, 5000, false, 52428, false, ["Hash Match"]);
        var result = Compute(1_000_000,
            Candidate("0xSPILL", fixedGrant, spills: 3),
            Candidate("0xQUIET", fixedGrant, spills: 0),
            Candidate("0xNOPLAN", null, spills: 2),
            Candidate("0xNOSORT", new PlanRiskPlanFacts(0, 0, false, null, false, []), spills: 1));

        Assert.Equal(["0xNOPLAN", "0xNOSORT", "0xSPILL"], result.Queries.Select(q => q.QueryHash).OrderBy(h => h, StringComparer.Ordinal));
        foreach (var q in result.Queries)
        {
            Assert.Equal(PlanRiskEngine.EntrySpillsToday, q.State);
            Assert.Equal(PlanRiskEngine.SignalSpills, q.Signal);
            Assert.Equal(1.0m, q.CrossingMultiplier);
            Assert.Equal(PlanRiskEngine.LineItsOwnGrant, q.LineKind);
            Assert.Equal(AsOf.AddHours(-2), q.LastSpillUtc);
        }

        Assert.Equal(3, result.Queries.Single(q => q.QueryHash == "0xSPILL").SpillExecutions);
        Assert.Contains("A sort or hash in this query spills", result.Queries.Single(q => q.QueryHash == "0xSPILL").Sentence, StringComparison.Ordinal);
        Assert.Contains("no stored plan of it was read", result.Queries.Single(q => q.QueryHash == "0xNOPLAN").Sentence, StringComparison.Ordinal);
        Assert.Contains("no sort or hash was found", result.Queries.Single(q => q.QueryHash == "0xNOSORT").Sentence, StringComparison.Ordinal);
        Assert.Equal(1, result.PlansMissing);
    }

    [Fact]
    public void Listing_OrdersAndCapsAtFive()
    {
        var result = Compute(20000,
            Candidate("0x01", Grant(1000, 11000), cpuMs: 500, rank: 4),   // 2.0x
            Candidate("0x02", Grant(1000, 11000), cpuMs: 900, rank: 2),   // 2.0x, more CPU
            Candidate("0x03", Grant(1000, 3000), cpuMs: 9999, rank: 1),   // 9.6x... (1,000 + 2,000 x 9.6 = 20,200)
            Candidate("0x04", Grant(1000, 21000), cpuMs: 1, rank: 7),     // capped today
            Candidate("0x05", Grant(1000, 15000), cpuMs: 100, rank: 5),   // 1.4x (1,000 + 14,000 x 1.4 = 20,600)
            Candidate("0x06", new PlanRiskPlanFacts(10, 10, false, null, false, []), cpuMs: 2, rank: 6, spills: 1),
            Candidate("0x07", Grant(1000, 6000), cpuMs: 800, rank: 3));   // 3.9x (1,000 + 5,000 x 3.9 = 20,500)

        Assert.Equal(["0x06", "0x04", "0x05", "0x02", "0x01"], result.Queries.Select(q => q.QueryHash));
        Assert.Equal(2, result.QueriesLeftOff);
        Assert.Equal(7, result.QueriesChecked);
        Assert.Equal(1.4m, result.Queries[2].CrossingMultiplier);
    }

    [Fact]
    public void SeekNearTheTable_IsNeverFlagged_AndLeftOutSaysWhy()
    {
        var seek = PlanRiskPlanXml.Facts(PlanRiskPlanXml.Plan(PlanRiskPlanXml.Statement(null, 0,
            PlanRiskPlanXml.NestedLoops(PlanRiskPlanXml.Seek(30000, 100000), PlanRiskPlanXml.KeyLookup(100000)))));
        var judged = Compute(1, Candidate("0xSEEK", seek));
        Assert.Empty(judged.Queries);

        var results = new[]
        {
            judged,
            Compute(20000, Candidate("0xA", Grant(1000, 11000))),
            Compute(20000, Candidate("0xA", null)),
            Compute(20000),
        };
        Assert.Equal(
            [PlanRiskEngine.StateNothingFlagged, PlanRiskEngine.StatePlanRisk, PlanRiskEngine.StateUnavailable, PlanRiskEngine.StateUnavailable],
            results.Select(r => r.State));
        foreach (var r in results)
        {
            var left = Assert.Single(r.LeftOut);
            Assert.Equal("seek_tipping_point", left.Signal);
            Assert.False(string.IsNullOrWhiteSpace(left.Reason));
        }

        /* The states the engine does not answer carry it too. */
        foreach (var node in new[] { DarlingMcpHeadroomPlanRisk.Status(DarlingMcpHeadroomPlanRisk.StateFailed, "x"), DarlingMcpHeadroomPlanRisk.Status(DarlingMcpHeadroomPlanRisk.StateNotCollected, "y") })
        {
            using var doc = JsonDocument.Parse(JsonSerializer.Serialize(node, McpHelpers.JsonOptions));
            Assert.Equal("seek_tipping_point", Assert.Single(doc.RootElement.GetProperty("left_out").EnumerateArray()).GetProperty("signal").GetString());
        }
    }

    [Fact]
    public void EverySentence_IsARiskNotAForecast()
    {
        var result = Compute(20000,
            Candidate("0x01", Grant(1000, 11000)),
            Candidate("0x02", Grant(1000, 25000)),
            Candidate("0x03", new PlanRiskPlanFacts(10, 10, false, null, false, ["Sort"]), spills: 1),
            Candidate("0x04", null, spills: 1));
        Assert.Equal(4, result.Queries.Count);
        Assert.Equal(
            new[] { PlanRiskEngine.EntryCappedToday, PlanRiskEngine.EntryCrossesWithGrowth, PlanRiskEngine.EntrySpillsToday },
            result.Queries.Select(q => q.State).Distinct().OrderBy(s => s, StringComparer.Ordinal));
        foreach (var q in result.Queries)
        {
            Assert.EndsWith(PlanRiskEngine.NotAForecastClause, q.Sentence, StringComparison.Ordinal);
            string before = q.Sentence[..^PlanRiskEngine.NotAForecastClause.Length];
            foreach (var word in new[] { "will", "expected", "forecast" })
            {
                Assert.DoesNotContain(word, before, StringComparison.OrdinalIgnoreCase);
            }
        }
    }

    [Fact]
    public void LineFallsBackToThePlansEstimatedAvailableGrant()
    {
        var q = Assert.Single(Compute(null, Candidate("0xA", Grant(1000, 11000, availableKb: 20000))).Queries);
        Assert.Equal(PlanRiskEngine.LineSourcePlan, q.LineSource);
        Assert.Equal(2.0m, q.CrossingMultiplier);
        Assert.Contains(PlanRiskEngine.Compute(new PlanRiskRequest([Candidate("0xA", Grant(1000, 11000, availableKb: 20000))], null)).Assumptions,
            a => a.Key == "grant_cap_from_plan");

        /* No store line and no plan line: the grant is not judged, is not counted as parsed, and the state says no plan was judged. */
        var noLine = Compute(null, Candidate("0xA", Grant(1000, 11000)));
        Assert.Empty(noLine.Queries);
        Assert.Equal(0, noLine.PlansParsed);
        Assert.Equal(1, noLine.PlansWithoutLine);
        Assert.Equal(PlanRiskEngine.StateUnavailable, noLine.State);
        Assert.Contains("1 parsed with no line to judge against", noLine.Sentence, StringComparison.Ordinal);
        Assert.Contains("no resource semaphore snapshot in the window", noLine.Sentence, StringComparison.Ordinal);

        /* Beside a judged plan, nothing_flagged names only the judged plans and says the other went unjudged. */
        var mixed = Compute(null, Candidate("0xA", Grant(1000, 1100, availableKb: 20000)), Candidate("0xB", Grant(1000, 11000)));
        Assert.Equal(PlanRiskEngine.StateNothingFlagged, mixed.State);
        Assert.Equal(1, mixed.PlansParsed);
        Assert.Equal(1, mixed.PlansWithoutLine);
        Assert.Contains("None of the 1 queries whose plan was judged", mixed.Sentence, StringComparison.Ordinal);
        Assert.Contains("1 parsed with no line to judge against", mixed.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void NoLineSentence_SaysWhichCaseItIs_AndNamesThePlansThatCouldNotBeRead()
    {
        /* #10978: a snapshot was read but held no usable default pool row. The sentence and the assumption say so, not that no snapshot was
           in the window. */
        var snapshot = PlanRiskEngine.Compute(new PlanRiskRequest([Candidate("0xA", Grant(1000, 11000))], null, StoreSnapshotRead: true));
        Assert.Equal(PlanRiskEngine.StateUnavailable, snapshot.State);
        Assert.Contains("no default pool regular semaphore with a target above 0 in the newest resource semaphore snapshot", snapshot.Sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("no resource semaphore snapshot in the window", snapshot.Sentence, StringComparison.Ordinal);
        Assert.Contains("no default pool regular semaphore", Assert.Single(snapshot.Assumptions, a => a.Key == "grant_cap_from_plan").Sentence, StringComparison.Ordinal);

        var none = PlanRiskEngine.Compute(new PlanRiskRequest([Candidate("0xA", Grant(1000, 11000))], null));
        Assert.Contains("no resource semaphore snapshot", Assert.Single(none.Assumptions, a => a.Key == "grant_cap_from_plan").Sentence, StringComparison.Ordinal);

        /* Mixed: one plan parsed with no line, one with no stored plan, one too large. All three are named. */
        var mixed = PlanRiskEngine.Compute(new PlanRiskRequest([
            Candidate("0xA", Grant(1000, 11000)),
            Candidate("0xB", null, rank: 2),
            new PlanRiskCandidate("0xC", "db", 1000, 3, null, true, 0, null),
        ], null));
        Assert.Equal(PlanRiskEngine.StateUnavailable, mixed.State);
        Assert.Contains("1 parsed with no line to judge against", mixed.Sentence, StringComparison.Ordinal);
        Assert.Contains("2 had no stored plan the section could read (1 too large to read", mixed.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void SpillsNotRead_NoSentenceSaysAQueryHasNoSpills_AndTheAssumptionNamesTheDeadline()
    {
        /* #11039: the spills read passed its own deadline, so every candidate's spill fields are null. */
        var fixedPlan = PlanRiskPlanXml.Facts(PlanRiskPlanXml.Plan(PlanRiskPlanXml.Statement(40960, 40960, PlanRiskPlanXml.Sort(PlanRiskPlanXml.Scan(100000, 100000)))));
        static PlanRiskCandidate Unread(string hash, PlanRiskPlanFacts? plan, int rank) => new(hash, "db", 1000, rank, plan, false, null, null, null);
        const string NotRead = "The spill read did not finish within its 5 s, so no query's spills are shown and no query is judged on its spills.";

        /* Judged and not listed: nothing_flagged, with no claim that none spills. */
        var quiet = PlanRiskEngine.Compute(new PlanRiskRequest([Unread("0xA", fixedPlan, 1), Unread("0xB", null, 2)], 1000,
            SpillsRead: false, SpillsReadSeconds: 5));
        Assert.Equal(PlanRiskEngine.StateNothingFlagged, quiet.State);
        Assert.False(quiet.SpillsRead);
        Assert.Empty(quiet.Queries);
        Assert.DoesNotContain("spills in reach", quiet.Sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("only their spills are judged", quiet.Sentence, StringComparison.Ordinal);
        Assert.Contains("1 of them had no stored plan the section could read (0 too large to read, see get_oversized_plan_backlog), and their spills were not read, so they are not judged.", quiet.Sentence, StringComparison.Ordinal);
        Assert.EndsWith(NotRead, quiet.Sentence, StringComparison.Ordinal);
        Assert.Equal(NotRead, Assert.Single(quiet.Assumptions, a => a.Key == "spills_not_read").Sentence);

        /* No line to judge against: unavailable, its spills named as not read. */
        var noLine = PlanRiskEngine.Compute(new PlanRiskRequest([Unread("0xA", Grant(1000, 11000), 1)], null, SpillsRead: false, SpillsReadSeconds: 5));
        Assert.Equal(PlanRiskEngine.StateUnavailable, noLine.State);
        Assert.Contains("and their spills were not read, so no plan risk is judged.", noLine.Sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("none spills", noLine.Sentence, StringComparison.Ordinal);

        /* A grant still listed keeps its judgement and has no spill fields. */
        var listed = PlanRiskEngine.Compute(new PlanRiskRequest([Unread("0xA", Grant(1000, 11000), 1)], 20000, SpillsRead: false, SpillsReadSeconds: 5));
        var entry = Assert.Single(listed.Queries);
        Assert.Equal(PlanRiskEngine.EntryCrossesWithGrowth, entry.State);
        Assert.Null(entry.Spills);
        Assert.Null(entry.SpillExecutions);
        Assert.Null(entry.LastSpillUtc);

        /* Spills read: no spills_not_read assumption, and the result says they were read. */
        var read = Compute(1000, Candidate("0xA", fixedPlan));
        Assert.True(read.SpillsRead);
        Assert.DoesNotContain(read.Assumptions, a => a.Key == "spills_not_read");
        Assert.Contains("spills in reach", read.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void StoreLineAssumption_SaysNoStoredGroupSettingIsInTheWindow_NotThatWorkloadGroupsAreNotCollected()
    {
        /* #11042: the group's setting is read from resource_governor_stats, and this fallback is used when no valid stored row is in the
           window, so the store line's assumption says that. */
        var result = Compute(20000, Candidate("0xA", Grant(1000, 11000)));
        var sentence = Assert.Single(result.Assumptions, a => a.Key == "grant_cap_default_percent").Sentence;
        Assert.Equal("No stored default workload group setting is in the window, so the line is 25% of the default pool's regular resource semaphore target, the Resource Governor default request_max_memory_grant_percent. "
            + "A server that lowered it crosses sooner, and a query classified into another workload group is held to that group's own cap.", sentence);
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "grant_cap_from_plan");
    }

    [Fact]
    public void LineKb_IsAQuarterOfTheDefaultPoolsRegularSemaphoreTarget()
    {
        var rows = new List<PerformanceMonitor.Darling.Storage.ResourceSemaphoreRow>
        {
            new(AsOf, 1, 2, 999, null, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, null),
            new(AsOf, 0, 1, 777, null, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, null),
            new(AsOf, 0, 2, 4000, null, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, null),
        };
        Assert.Equal(1_024_000, DarlingMcpHeadroomPlanRisk.LineKb(rows));
        Assert.Null(DarlingMcpHeadroomPlanRisk.LineKb(rows.Take(2).ToList()));
    }

    [Fact]
    public void ADefaultGroupCapOf12Point5_MovesTheLineAndTheFlaggedSet_ComparedWithThe25PercentDefault()
    {
        /* #11042: the default pool's regular semaphore target is 80 MB. 25% of it is 20,480 KB and 12.5% is 10,240 KB. */
        var rows = new List<PerformanceMonitor.Darling.Storage.ResourceSemaphoreRow>
        {
            new(AsOf, 0, 2, 80, null, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, null),
        };
        PlanRiskCandidate[] candidates =
        [
            Candidate("0xA", Grant(1000, 11000), rank: 1),
            Candidate("0xB", Grant(1000, 2100), rank: 2),
        ];

        long? defaultLine = DarlingMcpHeadroomPlanRisk.LineKb(rows);
        long? cappedLine = PerformanceMonitor.Darling.Storage.DarlingPlanRiskRead.LineKb(rows, 12.5);
        Assert.Equal(20480, defaultLine);
        Assert.Equal(10240, cappedLine);

        var atDefault = PlanRiskEngine.Compute(new PlanRiskRequest(candidates, defaultLine));
        var atCap = PlanRiskEngine.Compute(new PlanRiskRequest(candidates, cappedLine, GrantCapPercent: 12.5, GrantCapSnapshotUtc: AsOf));

        /* At 25% only 0xA crosses (at 2.0x), and 0xB would need over 10x. At 12.5% 0xA's own 11,000 KB is over the line today and 0xB crosses at 8.5x. */
        var onlyA = Assert.Single(atDefault.Queries);
        Assert.Equal("0xA", onlyA.QueryHash);
        Assert.Equal(PlanRiskEngine.EntryCrossesWithGrowth, onlyA.State);
        Assert.Equal(2, atCap.Queries.Count);
        Assert.Equal(PlanRiskEngine.EntryCappedToday, atCap.Queries.Single(q => q.QueryHash == "0xA").State);
        Assert.Equal(8.5m, atCap.Queries.Single(q => q.QueryHash == "0xB").CrossingMultiplier);

        /* The assumption names the group and the percent, and the 25% one is gone. */
        var sentence = Assert.Single(atCap.Assumptions, a => a.Key == "grant_cap_default_group_percent").Sentence;
        Assert.Contains("default workload group", sentence, StringComparison.Ordinal);
        Assert.Contains("(12.5%)", sentence, StringComparison.Ordinal);
        Assert.EndsWith("The line is the default workload group's setting, and a query classified into another workload group is held to that group's own cap.", sentence, StringComparison.Ordinal);
        Assert.DoesNotContain(atCap.Assumptions, a => a.Key == "grant_cap_default_percent");
        Assert.DoesNotContain(atDefault.Assumptions, a => a.Key == "grant_cap_default_group_percent");
    }

    [Fact]
    public void AStoredZeroCap_JudgesNoGrantAgainstAnyLine_ButStillJudgesSpills()
    {
        /* #11042: 0xA's grant crosses a 25% line (20,480 KB) at 2.0x, but a default group set to 0 runs each query at the memory it requires, so
           no grant is judged against the store's line or the plan's own. Spills are not grants and stay judged. */
        PlanRiskCandidate[] candidates = [Candidate("0xA", Grant(1000, 11000, availableKb: 5000))];
        var request = new PlanRiskRequest(candidates, 20480, StoreSnapshotRead: true, GrantCapZeroSnapshotUtc: AsOf);

        var result = PlanRiskEngine.Compute(request);
        Assert.Empty(result.Queries);
        Assert.Equal(PlanRiskEngine.StateUnavailable, result.State);
        var zero = Assert.Single(result.Assumptions, a => a.Key == "grant_cap_default_group_zero").Sentence;
        Assert.Contains($"snapshot at {AsOf:o},", zero, StringComparison.Ordinal);
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "grant_cap_default_percent");
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "grant_cap_default_group_percent");
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "grant_cap_from_plan");

        var spilling = PlanRiskEngine.Compute(request with { Candidates = [Candidate("0xA", Grant(1000, 11000), spills: 3)] });
        var entry = Assert.Single(spilling.Queries);
        Assert.Equal(PlanRiskEngine.SignalSpills, entry.Signal);
        Assert.Equal(PlanRiskEngine.StatePlanRisk, spilling.State);
    }

    [Theory]
    [InlineData(null)]
    [InlineData(0.0)]
    [InlineData(-5.0)]
    [InlineData(150.0)]
    [InlineData(double.NaN)]
    public void ACapOutsideTheSettingsRange_IsNotRead(double? percent) => Assert.Null(PlanRiskEngine.ValidGrantCapPercent(percent));

    [Theory]
    [InlineData(0.5)]
    [InlineData(12.5)]
    [InlineData(100.0)]
    public void ACapInsideTheSettingsRange_IsRead(double percent) => Assert.Equal(percent, PlanRiskEngine.ValidGrantCapPercent(percent));
}
