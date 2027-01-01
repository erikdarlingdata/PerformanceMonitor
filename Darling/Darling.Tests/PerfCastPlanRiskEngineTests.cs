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
    public void TheOtherDatabasesSentence_NamesCpuOnly_AndAgreesInNumber()
    {
        /* #11116: the count is of databases with CPU in the rank's hours, and the spills come from another window and every database, so the sentence leaves them out. */
        Assert.Equal("Its CPU is summed across this database and 1 other database.", PlanRiskEngine.OtherDatabasesSentence(1));
        Assert.Equal("Its CPU is summed across this database and 3 other databases.", PlanRiskEngine.OtherDatabasesSentence(3));

        var result = Compute(20000, Candidate("0x04", null, spills: 1) with { OtherDatabases = 2 });
        Assert.DoesNotContain("spills are summed", Assert.Single(result.Queries).Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void AHashWhoseMostCpuIsInRowsWithNoName_SaysItsCpuIsSummedAcrossThoseRowsAndTheOtherDatabases()
    {
        /* #11150: a null database name is the rows, not a database, so "this database" would name nothing. */
        var result = Compute(20000,
            Candidate("0x06", Grant(1000, 25000)) with { DatabaseName = null, OtherDatabases = 2, UnnamedCpu = true },
            Candidate("0x07", Grant(1000, 25000)) with { DatabaseName = null, OtherDatabases = 1, UnnamedCpu = true });
        Assert.EndsWith(" Its CPU is summed across rows with no database name and 2 other databases. " + PlanRiskEngine.NotAForecastClause,
            Assert.Single(result.Queries, q => q.QueryHash == "0x06").Sentence, StringComparison.Ordinal);
        Assert.EndsWith(" Its CPU is summed across rows with no database name and 1 other database. " + PlanRiskEngine.NotAForecastClause,
            Assert.Single(result.Queries, q => q.QueryHash == "0x07").Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void ANamedDatabaseWhoseCpuIncludesRowsWithNoName_SaysSo_WithOrWithoutOtherNamedDatabases()
    {
        var result = Compute(20000,
            Candidate("0x08", Grant(1000, 25000)) with { OtherDatabases = 2, UnnamedCpu = true },
            Candidate("0x09", Grant(1000, 25000)) with { OtherDatabases = 0, UnnamedCpu = true });
        Assert.EndsWith(" Its CPU is summed across this database, 2 other databases and rows with no database name. " + PlanRiskEngine.NotAForecastClause,
            Assert.Single(result.Queries, q => q.QueryHash == "0x08").Sentence, StringComparison.Ordinal);
        var alone = Assert.Single(result.Queries, q => q.QueryHash == "0x09");
        Assert.EndsWith(" Its CPU also includes rows with no database name. " + PlanRiskEngine.NotAForecastClause, alone.Sentence, StringComparison.Ordinal);
        Assert.Equal(0, alone.OtherDatabases);
    }

    [Fact]
    public void AHashWithNoRowsWithNoNameHoldingCpu_KeepsTheSentenceItHadBefore()
    {
        var result = Compute(20000,
            Candidate("0x0A", Grant(1000, 25000)),
            Candidate("0x0B", Grant(1000, 25000)) with { OtherDatabases = 1 },
            Candidate("0x0C", Grant(1000, 25000)) with { DatabaseName = null });
        Assert.DoesNotContain("summed across", Assert.Single(result.Queries, q => q.QueryHash == "0x0A").Sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("no database name", Assert.Single(result.Queries, q => q.QueryHash == "0x0C").Sentence, StringComparison.Ordinal);
        Assert.EndsWith(" " + PlanRiskEngine.OtherDatabasesSentence(1) + " " + PlanRiskEngine.NotAForecastClause,
            Assert.Single(result.Queries, q => q.QueryHash == "0x0B").Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void EverySentence_IsARiskNotAForecast()
    {
        var result = Compute(20000,
            Candidate("0x01", Grant(1000, 11000)),
            Candidate("0x02", Grant(1000, 25000)),
            Candidate("0x03", new PlanRiskPlanFacts(10, 10, false, null, false, ["Sort"]), spills: 1),
            /* #11115: hashes run in other databases carry the database sentence, before the clause, on the spills and grant signals. */
            Candidate("0x04", null, spills: 1) with { OtherDatabases = 3 },
            Candidate("0x05", Grant(1000, 25000)) with { OtherDatabases = 1 });
        Assert.Equal(5, result.Queries.Count);
        foreach (var (hash, others) in new[] { ("0x04", 3), ("0x05", 1) })
        {
            var q = Assert.Single(result.Queries, q => q.QueryHash == hash);
            Assert.Equal(others, q.OtherDatabases);
            Assert.EndsWith(PlanRiskEngine.OtherDatabasesSentence(others) + " " + PlanRiskEngine.NotAForecastClause, q.Sentence, StringComparison.Ordinal);
        }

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
        var mixed = Compute(null, Candidate("0xA", Grant(1000, 2100, availableKb: 20000)), Candidate("0xB", Grant(1000, 11000)));
        Assert.Equal(PlanRiskEngine.StateNothingFlagged, mixed.State);
        Assert.Equal(1, mixed.PlansParsed);
        Assert.Equal(1, mixed.PlansWithoutLine);
        Assert.Contains("The 1 query whose plan was judged against a line does not pass", mixed.Sentence, StringComparison.Ordinal);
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

    /// <summary>#13191: the page prints the section's sentence, so it holds no tool, field or plan attribute name, and next_call names the
    /// tool that lists the plans too large to read only when there is one.</summary>
    [Fact]
    public void TheSectionSentenceHoldsNoCodeName_AndNextCallNamesTheOversizedPlanTool()
    {
        var noLine = Candidate("0xA", Grant(1000, 11000));
        var missing = Candidate("0xB", null, rank: 2);
        var tooLarge = new PlanRiskCandidate("0xC", "db", 1000, 3, null, true, 0, null);
        (PlanRiskRequest Request, bool Names)[] cases =
        [
            (new([noLine, missing, tooLarge], null), true),
            (new([tooLarge], null), true),
            (new([noLine, tooLarge], 1_000_000), true),
            (new([missing], null), false),
            (new([noLine], 1_000_000, SpillsRead: false, SpillsOutOfReach: true), false),
        ];

        foreach (var (request, names) in cases)
        {
            var result = PlanRiskEngine.Compute(request);
            Assert.DoesNotMatch("[a-z]_[a-z]|as_of|[a-z][A-Z]", result.Sentence);
            using var node = System.Text.Json.JsonDocument.Parse(System.Text.Json.JsonSerializer.Serialize(DarlingMcpHeadroomPlanRisk.Node(result, result.Queries.Count)));
            var next = node.RootElement.GetProperty("next_call").GetString();
            Assert.Equal(names, next?.Contains("get_oversized_plan_backlog", StringComparison.Ordinal) ?? false);
            Assert.Equal(names, next is not null);
        }
    }

    [Fact]
    public void SpillsNotRead_NoSentenceSaysAQueryHasNoSpills_AndTheAssumptionNamesTheDeadline()
    {
        /* #11039: the spills read passed its own deadline, so every candidate's spill fields are null. */
        var fixedPlan = PlanRiskPlanXml.Facts(PlanRiskPlanXml.Plan(PlanRiskPlanXml.Statement(40960, 40960, PlanRiskPlanXml.Sort(PlanRiskPlanXml.Scan(100000, 100000)))));
        static PlanRiskCandidate Unread(string hash, PlanRiskPlanFacts? plan, int rank) => new(hash, "db", 1000, rank, plan, false, null, null, null);
        const string NotRead = "The spill read did not finish within its 5 s, so no query's spills are shown and no query is judged on its spills.";

        /* #11072: judged and not listed on a grant, spills not read: spills_not_read, never nothing_flagged, with no claim that none
           spills. */
        var quiet = PlanRiskEngine.Compute(new PlanRiskRequest([Unread("0xA", fixedPlan, 1), Unread("0xB", null, 2)], 1000,
            SpillsRead: false, SpillsReadSeconds: 5));
        Assert.Equal(PlanRiskEngine.StateSpillsNotRead, quiet.State);
        Assert.Equal("spills_not_read", quiet.State);
        Assert.False(quiet.SpillsRead);
        Assert.Empty(quiet.Queries);
        Assert.DoesNotContain("spills in reach", quiet.Sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("spill in reach", quiet.Sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("only their spills are judged", quiet.Sentence, StringComparison.Ordinal);
        Assert.Contains("1 of them had no stored plan the section could read (0 too large to read), and its spills were not read, so it is not judged.", quiet.Sentence, StringComparison.Ordinal);
        Assert.EndsWith(NotRead, quiet.Sentence, StringComparison.Ordinal);
        Assert.Equal(NotRead, Assert.Single(quiet.Assumptions, a => a.Key == "spills_not_read").Sentence);

        /* No line to judge against: unavailable, its spills named as not read. */
        var noLine = PlanRiskEngine.Compute(new PlanRiskRequest([Unread("0xA", Grant(1000, 11000), 1)], null, SpillsRead: false, SpillsReadSeconds: 5));
        Assert.Equal(PlanRiskEngine.StateUnavailable, noLine.State);
        Assert.Contains("and its spills were not read, so no plan risk is judged.", noLine.Sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("none spills", noLine.Sentence, StringComparison.Ordinal);

        /* A grant still listed keeps its judgement, the state stays plan_risk, and the entry has no spill fields. */
        var listed = PlanRiskEngine.Compute(new PlanRiskRequest([Unread("0xA", Grant(1000, 11000), 1)], 20000, SpillsRead: false, SpillsReadSeconds: 5));
        Assert.Equal(PlanRiskEngine.StatePlanRisk, listed.State);
        Assert.EndsWith(NotRead, listed.Sentence, StringComparison.Ordinal);
        var entry = Assert.Single(listed.Queries);
        Assert.Equal(PlanRiskEngine.EntryCrossesWithGrowth, entry.State);
        Assert.Null(entry.Spills);
        Assert.Null(entry.SpillExecutions);
        Assert.Null(entry.LastSpillUtc);

        /* Spills read with nothing flagged: nothing_flagged, no spills_not_read assumption, and the result says they were read. */
        var read = Compute(1000, Candidate("0xA", fixedPlan));
        Assert.Equal(PlanRiskEngine.StateNothingFlagged, read.State);
        Assert.True(read.SpillsRead);
        Assert.DoesNotContain(read.Assumptions, a => a.Key == "spills_not_read");
        Assert.Contains(", and the 1 query with the most CPU has no spill in reach.", read.Sentence, StringComparison.Ordinal);
    }

    /// <summary>#14461: an answer ranked over part of the lookback names where that part starts.</summary>
    [Fact]
    public void TheRankingStart_IsNamedOnlyWhenItIsLaterThanTheLookbackStart()
    {
        var from = new DateTime(2026, 11, 26, 7, 0, 0, DateTimeKind.Utc);
        var moment = PlanRiskEngine.Moment(from);
        PlanRiskCandidate[] candidates = [Candidate("0xA", Grant(1000, 11000))];

        foreach (var whole in new[] { new PlanRiskRequest(candidates, 20000), new PlanRiskRequest([], null) })
        {
            var read = PlanRiskEngine.Compute(whole);
            Assert.DoesNotContain(moment, read.Sentence, StringComparison.Ordinal);
            Assert.DoesNotContain(read.Assumptions, a => a.Sentence.Contains(moment, StringComparison.Ordinal));

            var part = PlanRiskEngine.Compute(whole with { RankedFromUtc = from });
            Assert.Equal(read.State, part.State);
            Assert.Contains(moment, part.Sentence, StringComparison.Ordinal);
            Assert.Contains(moment, Assert.Single(part.Assumptions, a => a.Key == "newest_plan").Sentence, StringComparison.Ordinal);
            Assert.Equal(whole.Candidates.Count, part.Assumptions.Count(a => a.Key == "top_queries_only" && a.Sentence.Contains(moment, StringComparison.Ordinal)));
        }
    }

    [Fact]
    public void QueryCountSentences_ReadInTheSingularAtOne_AndThePluralAboveIt()
    {
        /* #11072: each count names its own noun and verb. */
        var fixedPlan = PlanRiskPlanXml.Facts(PlanRiskPlanXml.Plan(PlanRiskPlanXml.Statement(40960, 40960, PlanRiskPlanXml.Sort(PlanRiskPlanXml.Scan(100000, 100000)))));
        const string Tail = "Not a forecast of the plans SQL Server picks.";

        Assert.StartsWith("Of the 1 query with the most CPU in the lookback, 1 carries a plan risk: ",
            Compute(20000, Candidate("0xA", Grant(1000, 11000))).Sentence, StringComparison.Ordinal);
        Assert.StartsWith("Of the 2 queries with the most CPU in the lookback, 2 carry a plan risk: ",
            Compute(20000, Candidate("0xA", Grant(1000, 11000)), Candidate("0xB", Grant(1000, 11000), rank: 2)).Sentence, StringComparison.Ordinal);
        Assert.StartsWith("Of the 2 queries with the most CPU in the lookback, 1 carries a plan risk: ",
            Compute(20000, Candidate("0xA", Grant(1000, 11000)), Candidate("0xB", fixedPlan, rank: 2)).Sentence, StringComparison.Ordinal);

        /* 1,000 + 1,100 x 10 = 12,000 is under the 20,000 KB line: compared and not listed. */
        Assert.Equal("The 1 query whose plan was judged against a line does not pass the most one query can be granted by 10x data, and the 1 query with the most CPU has no spill in reach. " + Tail,
            Compute(20000, Candidate("0xA", Grant(1000, 2100))).Sentence);
        Assert.Equal("None of the 2 queries whose plan was judged against a line passes the most one query can be granted by 10x data, and none of the 2 queries with the most CPU spills in reach. " + Tail,
            Compute(20000, Candidate("0xA", Grant(1000, 2100)), Candidate("0xB", Grant(1000, 2100), rank: 2)).Sentence);
        static PlanRiskCandidate Unread(string hash, int rank) => new(hash, "db", 1000, rank, Grant(1000, 2100), false, null, null, null);
        Assert.StartsWith("The 1 query whose plan was judged against a line does not pass the most one query can be granted by 10x data. " + Tail,
            PlanRiskEngine.Compute(new PlanRiskRequest([Unread("0xA", 1)], 20000, SpillsRead: false, SpillsReadSeconds: 5)).Sentence, StringComparison.Ordinal);
        Assert.StartsWith("None of the 2 queries whose plan was judged against a line passes the most one query can be granted by 10x data. " + Tail,
            PlanRiskEngine.Compute(new PlanRiskRequest([Unread("0xA", 1), Unread("0xB", 2)], 20000, SpillsRead: false, SpillsReadSeconds: 5)).Sentence, StringComparison.Ordinal);

        var noPlan = Compute(1000, Candidate("0xA", null));
        Assert.StartsWith("The 1 query with the most CPU has no stored plan the section could read in its newest 100 samples up to the end of the window, so no plan risk is judged.", noPlan.Sentence, StringComparison.Ordinal);
        Assert.StartsWith("None of the 2 queries with the most CPU has a stored plan the section could read in its newest 100 samples up to the end of the window, so no plan risk is judged.",
            Compute(1000, Candidate("0xA", null), Candidate("0xB", null, rank: 2)).Sentence, StringComparison.Ordinal);
        /* #11073: the retention is named in words, never by its setting key. */
        Assert.EndsWith(" so no plan risk is judged. The store keeps a plan only for the plan content retention period after it was last seen, so an older plan may have been purged.",
            noPlan.Sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("plan_content_retention_days", noPlan.Sentence, StringComparison.Ordinal);

        Assert.Equal("Only the 1 query with the most CPU in the lookback is checked.", Assert.Single(noPlan.Assumptions, a => a.Key == "top_queries_only").Sentence);
        Assert.Equal("Only the 2 queries with the most CPU in the lookback are checked.",
            Assert.Single(Compute(1000, Candidate("0xA", null), Candidate("0xB", null, rank: 2)).Assumptions, a => a.Key == "top_queries_only").Sentence);

        Assert.StartsWith("No plan of the 1 query with the most CPU could be judged: ", Compute(null, Candidate("0xA", Grant(1000, 11000))).Sentence, StringComparison.Ordinal);
        Assert.Contains(", and it has no spill in reach, so no plan risk is judged.", Compute(null, Candidate("0xA", Grant(1000, 11000))).Sentence, StringComparison.Ordinal);
        Assert.StartsWith("No plan of the 2 queries with the most CPU could be judged: ",
            Compute(null, Candidate("0xA", Grant(1000, 11000)), Candidate("0xB", Grant(1000, 11000), rank: 2)).Sentence, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void UnjudgedPlanClauses_ReadInTheSingularAtOne_AndThePluralAboveIt(bool spillsRead)
    {
        /* #11072: one judged plan beside one with no stored plan and one with no line, then two of each. */
        var judged = Grant(1000, 2100, availableKb: 20000);
        var noLine = Grant(1000, 11000);
        PlanRiskCandidate C(string hash, PlanRiskPlanFacts? plan, int rank) =>
            new(hash, "db", 1000, rank, plan, false, spillsRead ? 0 : null, null, null);
        PlanRiskResult Run(params PlanRiskCandidate[] cs) =>
            PlanRiskEngine.Compute(new PlanRiskRequest(cs, null, SpillsRead: spillsRead, SpillsReadSeconds: 5));

        var one = Run(C("0xA", judged, 1), C("0xB", null, 2), C("0xC", noLine, 3));
        var two = Run(C("0xA", judged, 1), C("0xB", null, 2), C("0xD", null, 3), C("0xC", noLine, 4), C("0xE", noLine, 5));

        string singular = spillsRead ? "so only its spills are judged." : "and its spills were not read, so it is not judged.";
        string plural = spillsRead ? "so only their spills are judged." : "and their spills were not read, so they are not judged.";
        Assert.Contains(" 1 of them had no stored plan the section could read (0 too large to read), " + singular, one.Sentence, StringComparison.Ordinal);
        Assert.Contains(" 1 parsed with no line to judge against, " + singular, one.Sentence, StringComparison.Ordinal);
        Assert.Contains(" 2 of them had no stored plan the section could read (0 too large to read), " + plural, two.Sentence, StringComparison.Ordinal);
        Assert.Contains(" 2 parsed with no line to judge against, " + plural, two.Sentence, StringComparison.Ordinal);
        string expectedState = spillsRead ? PlanRiskEngine.StateNothingFlagged : PlanRiskEngine.StateSpillsNotRead;
        Assert.Equal(expectedState, one.State);
        Assert.Equal(expectedState, two.State);
    }

    [Fact]
    public void FixedGrant_IsNamedApart_AndNotCountedAsJudgedAgainstTheLine()
    {
        /* #11072: a fixed 40,960 KB grant over a 1,000 KB line is never compared with the line, so no sentence says it was judged and does
           not pass. The state stays nothing_flagged, and plans_parsed still counts it. */
        var fixedPlan = PlanRiskPlanXml.Facts(PlanRiskPlanXml.Plan(PlanRiskPlanXml.Statement(40960, 40960, PlanRiskPlanXml.Sort(PlanRiskPlanXml.Scan(100000, 100000)))));
        const string Tail = "Not a forecast of the plans SQL Server picks.";

        var alone = Compute(1000, Candidate("0xA", fixedPlan));
        Assert.Equal(PlanRiskEngine.StateNothingFlagged, alone.State);
        Assert.Equal(1, alone.PlansParsed);
        Assert.Equal("No query's grant was judged against a line, and the 1 query with the most CPU has no spill in reach. " + Tail
            + " It has a fixed grant that does not scale with rows, so it is not judged on its grant.", alone.Sentence);

        /* Beside a scaling grant under its 20,000 KB line: only that one is counted as judged. */
        var beside = Compute(20000, Candidate("0xA", Grant(1000, 2100)), Candidate("0xB", fixedPlan, rank: 2));
        Assert.Equal(PlanRiskEngine.StateNothingFlagged, beside.State);
        Assert.Equal(2, beside.PlansParsed);
        Assert.Equal("The 1 query whose plan was judged against a line does not pass the most one query can be granted by 10x data, and none of the 2 queries with the most CPU spills in reach. " + Tail
            + " 1 of the ranked queries has a fixed grant that does not scale with rows, so it is not judged on its grant.", beside.Sentence);

        var two = Compute(20000, Candidate("0xA", Grant(1000, 2100)), Candidate("0xB", fixedPlan, rank: 2), Candidate("0xC", fixedPlan, rank: 3));
        Assert.EndsWith(" 2 of the ranked queries have a fixed grant that does not scale with rows, so they are not judged on their grants.", two.Sentence, StringComparison.Ordinal);
        Assert.StartsWith("The 1 query whose plan was judged against a line does not pass", two.Sentence, StringComparison.Ordinal);

        /* With the spills unread the state is spills_not_read, and the fixed grant is still named apart. */
        var unread = PlanRiskEngine.Compute(new PlanRiskRequest([new PlanRiskCandidate("0xA", "db", 1000, 1, fixedPlan, false, null, null, null)], 1000,
            SpillsRead: false, SpillsReadSeconds: 5));
        Assert.Equal(PlanRiskEngine.StateSpillsNotRead, unread.State);
        Assert.StartsWith("No query's grant was judged against a line. " + Tail + " It has a fixed grant that does not scale with rows, so it is not judged on its grant. ",
            unread.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void PlanThatAsksForNoGrant_IsNamedApart_NotCalledAFixedGrant()
    {
        /* #11072: a plan with no MemoryGrantInfo parses with a serial desired grant of 0 KB. With a store line it has a line, and it does
           not scale, but it asks for no grant, so the sentence says that and never calls it a fixed grant. */
        var noGrant = new PlanRiskPlanFacts(0, 0, false, null, false, []);
        const string Tail = "Not a forecast of the plans SQL Server picks.";

        var alone = Compute(1000, Candidate("0xA", noGrant));
        Assert.Equal(PlanRiskEngine.StateNothingFlagged, alone.State);
        Assert.Equal(1, alone.PlansParsed);
        Assert.Equal("No query's grant was judged against a line, and the 1 query with the most CPU has no spill in reach. " + Tail
            + " It asks for no memory grant, so it is not judged on a grant.", alone.Sentence);

        var beside = Compute(20000, Candidate("0xA", Grant(1000, 2100)), Candidate("0xB", noGrant, rank: 2));
        Assert.Equal("The 1 query whose plan was judged against a line does not pass the most one query can be granted by 10x data, and none of the 2 queries with the most CPU spills in reach. " + Tail
            + " 1 of the ranked queries asks for no memory grant, so it is not judged on a grant.", beside.Sentence);

        var two = Compute(20000, Candidate("0xA", Grant(1000, 2100)), Candidate("0xB", noGrant, rank: 2), Candidate("0xC", noGrant, rank: 3));
        Assert.EndsWith(" 2 of the ranked queries ask for no memory grant, so they are not judged on a grant.", two.Sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("fixed grant", two.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void OneRankedQuery_UnjudgedPlanClauses_SayIt_NotOfThem()
    {
        /* #11072: with one ranked query, a clause about its unread plan or its missing line names it, not "1 of them". */
        var noPlan = Compute(1000, Candidate("0xA", null, spills: 3));
        Assert.Equal(PlanRiskEngine.StatePlanRisk, noPlan.State);
        Assert.StartsWith("Of the 1 query with the most CPU in the lookback, 1 carries a plan risk: ", noPlan.Sentence, StringComparison.Ordinal);
        Assert.EndsWith(" It had no stored plan the section could read (0 too large to read), so only its spills are judged.",
            noPlan.Sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("of them", noPlan.Sentence, StringComparison.Ordinal);

        var noLine = Compute(null, Candidate("0xA", Grant(1000, 11000), spills: 3));
        Assert.Equal(PlanRiskEngine.StatePlanRisk, noLine.State);
        Assert.EndsWith(" It parsed with no line to judge against, so only its spills are judged.", noLine.Sentence, StringComparison.Ordinal);
        Assert.DoesNotContain(" 1 parsed", noLine.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void StoreLineAssumption_SaysNoStoredGroupSettingIsInTheWindow_NotThatWorkloadGroupsAreNotCollected()
    {
        /* #11042: the group's setting is read from resource_governor_stats, and this fallback is used when no valid stored row is in the
           window, so the store line's assumption says that. */
        var result = Compute(20000, Candidate("0xA", Grant(1000, 11000)));
        var sentence = Assert.Single(result.Assumptions, a => a.Key == "grant_cap_default_percent").Sentence;
        Assert.Equal("No usable stored default workload group setting is in the window, so the line is 25% of the default pool's regular resource semaphore target, the Resource Governor default request_max_memory_grant_percent. "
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
        Assert.Contains("12.5%", sentence, StringComparison.Ordinal);
        Assert.EndsWith("a query classified into another workload group is held to that group's own cap.", sentence, StringComparison.Ordinal);
        /* #11116: the stored time reads like the rest of the reply (month-day and minute in UTC), the setting is named in words, and the line is said once. */
        Assert.Contains(", as stored at 11-30 00:00 UTC.", sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("request_max_memory_grant_percent", sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("query_stats", sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("2026-11-30T", sentence, StringComparison.Ordinal);
        Assert.Equal(1, sentence.Split("The line is", StringSplitOptions.None).Length - 1);
        Assert.Equal(1, sentence.Split("default workload group's", StringSplitOptions.None).Length - 1);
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
        Assert.Equal("The default workload group's maximum memory grant percent setting is 0 in the snapshot at 11-30 00:00 UTC, so SQL Server runs each query in that group at the memory it requires. "
            + "SQL Server's query statistics do not record a query's workload group, so no query's grant is judged against a line. "
            + "A query classified into another workload group is held to that group's own cap, which is not checked here.", zero);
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
