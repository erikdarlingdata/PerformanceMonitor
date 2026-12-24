/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #3154: a <c>pg_column_stats</c> row count must say WHICH of its outcomes produced it.
///
/// <para><b>The property, in one sentence.</b> Whenever a surface reports a <c>pg_column_stats</c> result,
/// the answer names which cause produced it — nothing clears the collector's page floor, the monitoring login
/// cannot see <c>pg_stats</c>, coverage is partial, or neither legitimate cause applies and it is a fault —
/// or states that it cannot tell and why; and it never presents those as one undifferentiated list.</para>
///
/// <para><b>Derived from the property's violation routes, not from reading the code.</b> Enumerating the ways
/// a zero can arise is the work here, because the population of causes IS what the guard has to discriminate:</para>
///
/// <list type="number">
/// <item>A zero with NO cause named. Shipped state: 553 SUCCESS runs across 50 targets, zero rows ever, a
/// NULL note on 99 of the last 100. Guarded by <see cref="EveryOutcomeSelectsAnArm"/>.</item>
/// <item>A cause named as PROSE that recites every arm and selects none. Also the shipped state — the read's
/// own message listed the floor and the privilege filter in one sentence, which tells a reader what it MIGHT
/// be. Guarded by <see cref="NeitherSurfaceAuthorsItsOwnMultiCauseProse"/>, which scans the two member
/// BODIES rather than their files, so the tool's own <c>[Description]</c> attribute — which legitimately
/// describes both — cannot satisfy it.</item>
/// <item>The floor arm and the privilege arm rendering the SAME thing. Guarded by
/// <see cref="NoTwoDifferentArmsRenderTheSameCause"/> — and by
/// <see cref="TheCauseCarriesNoneOfTheInputFigures"/>, without which that check would pass on the counts
/// differing rather than on the verdicts differing, since the two arms can never hold the same counts.</item>
/// <item>A COLLECTION FAULT reporting as one of the legitimate arms, which is false innocence and the route
/// by which a wrong query would never be noticed. Guarded by
/// <see cref="AReadableTableWithNothingStoredIsAFaultAndSaysSo"/>.</item>
/// <item>Insufficient evidence reported AS a diagnosis — "nothing is big enough" asserted where nothing was
/// measured. Guarded by <see cref="NoEvidenceIsNotTheSameAsNothingAboveTheFloor"/>, the pair the live store
/// confirms: the evidence collector ran 168 times and found no qualifying table on one target, and ran zero
/// times for an unknown one, and those two must not answer alike.</item>
/// <item>The verdict computed and NOT reaching the surface where the zero is seen — captured and unread, the
/// invariant #3017 turned into a rule. Guarded by <see cref="BothSurfacesPrintTheSharedVerdict"/>.</item>
/// <item>A NON-empty result hiding a partial view, so a ranking over four visible tables of twenty reads as
/// a ranking of the server. Guarded by <see cref="BothSurfacesPrintTheVerdictOnThePopulatedPathToo"/> and by
/// <see cref="PartialCoverageIsItsOwnArm"/>.</item>
/// <item>The floor an operator is TOLD about drifting from the floor the query filters on. Guarded by
/// <see cref="TheQuotedFloorIsTheOneTheShippedQueriesFilterOn"/>.</item>
/// </list>
///
/// <para><b>Which cause actually applies, measured.</b> The privilege filter, on the whole fleet. One
/// read-only pass against a live store at 2026-09-07 21:37 UTC: <c>estimate_unavailable</c> TRUE on
/// 332,611 of 332,611 <c>pg_table_bloat_stats</c> rows in every era, and independently that collector's own
/// width arithmetic at its empty-input residue on 60,202 of 60,202 rows in 48 hours — two readings that
/// fail differently and agree. The floor is demonstrably NOT the explanation: 1,263 of 1,264 distinct
/// tables past the byte floor also clear the page floor, on all 49 targets that report, and the busiest
/// holds 361 of them, which is the figure the collector's own comment cites.</para>
/// </summary>
public sealed class PgColumnStatsCoverageTests
{
    /// <summary>
    /// Every arm, reached from the counts that produce it. Named cases rather than a loop so a failure says
    /// which situation regressed.
    /// </summary>
    private static readonly (string Name, PgColumnStatsCoverageVerdict Verdict, PgColumnStatsCoverageArm Expected)[] s_cases =
    {
        ("evidence collector never ran, nothing stored",
            PgColumnStatsCoverage.Classify(evidenceCollectorRan: false, 0, 0, 0),
            PgColumnStatsCoverageArm.Undetermined),
        ("evidence collector never ran, rows stored anyway",
            PgColumnStatsCoverage.Classify(false, 361, 0, 1_000), PgColumnStatsCoverageArm.Undetermined),
        ("evidence read itself failed",
            PgColumnStatsCoverage.EvidenceUnreadable(0), PgColumnStatsCoverageArm.Undetermined),
        ("measured, and nothing clears the floor",
            PgColumnStatsCoverage.Classify(true, 0, 0, 0), PgColumnStatsCoverageArm.BelowSizeFloor),
        ("361 candidates, none readable - the fleet's answer",
            PgColumnStatsCoverage.Classify(true, 361, 0, 0), PgColumnStatsCoverageArm.StatisticsNotVisible),
        ("one candidate, not readable",
            PgColumnStatsCoverage.Classify(true, 1, 0, 0), PgColumnStatsCoverageArm.StatisticsNotVisible),
        ("candidates readable and nothing stored",
            PgColumnStatsCoverage.Classify(true, 361, 361, 0), PgColumnStatsCoverageArm.CollectionFault),
        ("stored, covering some of the candidates",
            PgColumnStatsCoverage.Classify(true, 361, 12, 5_000), PgColumnStatsCoverageArm.PartialVisibility),
        ("stored, covering all of them",
            PgColumnStatsCoverage.Classify(true, 361, 361, 5_000), PgColumnStatsCoverageArm.FullyMeasured),
        ("stored, but the evidence says nothing clears the floor",
            PgColumnStatsCoverage.Classify(true, 0, 0, 5_000), PgColumnStatsCoverageArm.EvidenceStale),
    };

    /// <summary>R1: no outcome may arrive without an arm, and every arm must be reachable.</summary>
    [Fact]
    public void EveryOutcomeSelectsAnArm()
    {
        foreach (var (name, verdict, expected) in s_cases)
        {
            Assert.Equal(expected, verdict.Arm);
            Assert.False(string.IsNullOrWhiteSpace(verdict.Cause), name + " produced no cause");
            Assert.False(string.IsNullOrWhiteSpace(verdict.Census), name + " produced no census");
        }

        /* Both directions. A classifier that had collapsed to one arm would satisfy the loop above for
           whichever arm survived, and an arm nothing can reach is a branch no test covers. */
        Assert.Equal(
            Enum.GetValues<PgColumnStatsCoverageArm>().OrderBy(a => a).ToArray(),
            s_cases.Select(c => c.Verdict.Arm).Distinct().OrderBy(a => a).ToArray());
    }

    /// <summary>
    /// R3: different arm, different verdict. Pairwise over DIFFERING arms rather than a distinctness check
    /// over every case, because two inputs reaching the same arm are REQUIRED to render the same cause — that
    /// is what makes the text a function of the arm rather than of the numbers.
    /// </summary>
    [Fact]
    public void NoTwoDifferentArmsRenderTheSameCause()
    {
        var collisions =
            (from a in s_cases
             from b in s_cases
             where a.Verdict.Arm != b.Verdict.Arm
             && string.Equals(a.Verdict.Cause, b.Verdict.Cause, StringComparison.Ordinal)
             select a.Name + " reads the same as " + b.Name).ToList();

        Assert.Empty(collisions);

        /* Named rather than counted: two inputs whose only difference is the candidate count reach the same
           arm, and the cause has to be identical - otherwise the text is a function of the numbers. */
        Assert.Equal(
            Named("361 candidates, none readable - the fleet's answer").Cause,
            Named("one candidate, not readable").Cause);

        /* The two Undetermined situations are deliberately NOT one sentence: "the evidence collector does not
           run here" is the design working on a replica, and "the store read failed" is a monitoring fault. */
        Assert.NotEqual(s_cases[0].Verdict.Cause, s_cases[2].Verdict.Cause);
    }

    /// <summary>
    /// R3's falsifier. Without this, <see cref="NoTwoDifferentArmsRenderTheSameCause"/> is satisfied by a
    /// classifier that had stopped selecting anything and merely echoed its inputs — the arms can never hold
    /// identical counts, so their composed messages differ whatever the verdict says.
    ///
    /// <para><b>Every arm, not one.</b> The first draft of this used a single input, which landed on
    /// <see cref="PgColumnStatsCoverageArm.PartialVisibility"/>; a mutation that echoed the counts into the
    /// <see cref="PgColumnStatsCoverageArm.CollectionFault"/> cause went GREEN under it. A falsifier has to
    /// discriminate the thing being claimed, and the claim is about all of them.</para>
    /// </summary>
    [Fact]
    public void TheCauseCarriesNoneOfTheInputFigures()
    {
        var probes = new[]
        {
            PgColumnStatsCoverage.Classify(false, 424_242, 31_337, 90_210),
            PgColumnStatsCoverage.Classify(true, 0, 0, 0),
            PgColumnStatsCoverage.Classify(true, 424_242, 0, 0),
            PgColumnStatsCoverage.Classify(true, 424_242, 31_337, 0),
            PgColumnStatsCoverage.Classify(true, 424_242, 31_337, 90_210),
            PgColumnStatsCoverage.Classify(true, 424_242, 424_242, 90_210),
            PgColumnStatsCoverage.Classify(true, 0, 0, 90_210),
            PgColumnStatsCoverage.EvidenceUnreadable(90_210),
        };

        /* And the probe set really does visit every arm, or "no arm echoes its inputs" would be a claim
           about however many arms this list happens to reach. */
        Assert.Equal(
            Enum.GetValues<PgColumnStatsCoverageArm>().OrderBy(a => a).ToArray(),
            probes.Select(p => p.Arm).Distinct().OrderBy(a => a).ToArray());

        foreach (var probe in probes)
        {
            foreach (var figure in new[]
                { "8675309", "8,675,309", "424242", "424,242", "31337", "31,337", "90210", "90,210" })
            {
                Assert.DoesNotContain(figure, probe.Cause, StringComparison.Ordinal);
            }
        }

        /* And the counts are not merely absent from the cause - they are PRESENT in the census, or the
           checks above would be satisfied by a class that had stopped reporting them at all. */
        Assert.Contains("424,242", probes[4].Census, StringComparison.Ordinal);
        Assert.Contains("31,337", probes[4].Census, StringComparison.Ordinal);
        Assert.Contains("90,210", probes[4].Census, StringComparison.Ordinal);
    }

    /// <summary>R3, on the specific pair the issue is about: the two LEGITIMATE zero-causes.</summary>
    [Fact]
    public void TheTwoLegitimateZeroCausesNameThemselvesAndRuleTheOtherOut()
    {
        var floor = Case(PgColumnStatsCoverageArm.BelowSizeFloor).Cause;
        var privilege = Case(PgColumnStatsCoverageArm.StatisticsNotVisible).Cause;

        Assert.NotEqual(floor, privilege);

        Assert.Contains("size floor", floor, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("has_column_privilege", floor, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("GRANT", floor, StringComparison.Ordinal);

        Assert.Contains("not the size floor", privilege, StringComparison.Ordinal);
        Assert.Contains("has_column_privilege", privilege, StringComparison.Ordinal);
        /* The remedy is the difference between naming a cause and being actionable about it. */
        Assert.Contains("GRANT pg_read_all_data", privilege, StringComparison.Ordinal);
    }

    /// <summary>R4: a readable table plus a stored nothing is a fault and must not read as either innocent arm.</summary>
    [Fact]
    public void AReadableTableWithNothingStoredIsAFaultAndSaysSo()
    {
        var fault = PgColumnStatsCoverage.Classify(true, 361, 1, 0);

        Assert.Equal(PgColumnStatsCoverageArm.CollectionFault, fault.Arm);
        Assert.Contains("COLLECTION FAULT", fault.Cause, StringComparison.Ordinal);
        Assert.Contains("neither legitimate", fault.Cause, StringComparison.OrdinalIgnoreCase);
        /* Both innocent explanations refused BY NAME, so the sentence cannot be skimmed as either. */
        Assert.Contains("floor does not explain it", fault.Cause, StringComparison.Ordinal);
        Assert.Contains("privilege filter does not explain it", fault.Cause, StringComparison.Ordinal);
    }

    /// <summary>
    /// R5: the pair that has to differ, and the one the live store confirms — one target's evidence collector
    /// ran 168 times and found no qualifying table, and an unknown target's ran zero times. Identical counts,
    /// different answers, and the RUN count is the only thing that separates them.
    /// </summary>
    [Fact]
    public void NoEvidenceIsNotTheSameAsNothingAboveTheFloor()
    {
        var measured = PgColumnStatsCoverage.Classify(true, 0, 0, 0);
        var unmeasured = PgColumnStatsCoverage.Classify(false, 0, 0, 0);

        Assert.Equal(PgColumnStatsCoverageArm.BelowSizeFloor, measured.Arm);
        Assert.Equal(PgColumnStatsCoverageArm.Undetermined, unmeasured.Arm);
        Assert.NotEqual(measured.Cause, unmeasured.Cause);

        /* A measured zero prints as a figure; an unmeasured one prints as a WORD. Rendering both as 0 is
           how "we looked and everything is small" became indistinguishable from "we never looked". */
        var floorLabel = "floor (" + PgColumnStatsCoverage.EvidenceHoursDescription + "): ";

        Assert.Contains(floorLabel + "0.", measured.Census, StringComparison.Ordinal);
        Assert.DoesNotContain(PgColumnStatsCoverage.NotMeasured, measured.Census, StringComparison.Ordinal);
        Assert.Contains(
            floorLabel + PgColumnStatsCoverage.NotMeasured, unmeasured.Census, StringComparison.Ordinal);

        /* And the census SAYS the two figures are measured over different spans, because that is what makes
           EvidenceStale intelligible rather than a contradiction. A reader drawing a ratio from a
           24h candidate count and a 168h row count has to be told before doing it, not after. */
        Assert.Contains(
            PgColumnStatsCoverage.EvidenceHoursDescription, measured.Census, StringComparison.Ordinal);
        Assert.Contains("over the window you asked for", measured.Census, StringComparison.Ordinal);

        /* And the Undetermined arm must not smuggle a verdict in. */
        Assert.DoesNotContain("CAUSE:", unmeasured.Cause, StringComparison.Ordinal);
        Assert.Contains("cannot be established", unmeasured.Cause, StringComparison.Ordinal);
    }

    /// <summary>
    /// R5's other half: the evidence lookback is a FIXED span ending where the read ends, not the caller's
    /// window — which would be wrong in both directions.
    ///
    /// <para>Too narrow manufactures <see cref="PgColumnStatsCoverageArm.Undetermined"/>: the evidence
    /// collector is hourly, so a one-hour panel window straddles zero or one of its runs and would report
    /// "no evidence" for a target measured 167 times in the past week. Too wide just costs — the MCP tool
    /// defaults to 168 hours, where the census measured 242 ms against 41 ms over a day, on a diagnostic
    /// that runs on every call. And it is not a question about history at all: <c>CollectorRuntimePrecondition</c>
    /// consults the LATEST run for exactly this reason.</para>
    /// </summary>
    [Fact]
    public void TheEvidenceLookbackIsFixedRatherThanTakenFromTheCallersWindow()
    {
        var end = new DateTime(2026, 9, 7, 20, 0, 0, DateTimeKind.Utc);
        var hours = PgColumnStatsCoverage.EvidenceHours;

        Assert.Equal(end.AddHours(-hours), DarlingPgColumnStatsReader.EvidenceStart(end));

        /* Anchored on the END, so an as_of read gets evidence contemporary with the data it explains
           rather than today's. */
        var earlier = end.AddDays(-10);
        Assert.Equal(earlier.AddHours(-hours), DarlingPgColumnStatsReader.EvidenceStart(earlier));

        /* At least the SUBJECT collector's cadence: pg_column_stats runs daily, so evidence over a shorter
           span than one of its own cycles cannot describe the run being explained. */
        Assert.True(
            hours >= 24,
            $"the evidence lookback is {hours}h, shorter than pg_column_stats' own daily cadence");

        /* And the LABEL the census prints describes the span the query actually used. The two are one
           figure by construction, but "by construction" is what a retyped literal quietly ends - and this
           label is the only thing telling a reader that the candidate count and the row count span
           different intervals, which is what makes EvidenceStale intelligible rather than a contradiction.
           A label saying 168h over a 24h query would misexplain every stale verdict on the surface. */
        Assert.Contains(
            hours.ToString(CultureInfo.InvariantCulture) + "h",
            PgColumnStatsCoverage.EvidenceHoursDescription,
            StringComparison.Ordinal);
    }

    /// <summary>
    /// The invariant, swept over the whole input space: <b>the verdict never contradicts the row set printed
    /// beside it.</b>
    ///
    /// <para>This is the check that would have caught the defect review found, and the arm-by-arm cases
    /// above would not have. They enumerate ARMS; this enumerates INPUT REGIONS. The two counts are measured
    /// over different spans — a fixed <see cref="PgColumnStatsCoverage.EvidenceHours"/> lookback for the
    /// evidence, the caller's own window for the rows — so <c>candidateTables == 0</c> alongside
    /// <c>storedColumnRows &gt; 0</c> is reachable, and it took the size-floor arm: "no table is large
    /// enough … nothing to fix", printed next to real statistics. Reading the branches finds a wrong
    /// assertion; only enumerating the regions finds a missing one.</para>
    ///
    /// <para>Two directions, because the contradiction has two: a non-empty result must never be told
    /// nothing was collectable, and an empty one must never be told coverage is whole or partial — partial
    /// coverage of nothing is not a thing an operator can act on.</para>
    /// </summary>
    [Fact]
    public void NoVerdictContradictsTheRowSetPrintedBesideIt()
    {
        var seen = new HashSet<PgColumnStatsCoverageArm>();
        var regions = 0;

        foreach (var ran in new[] { false, true })
        foreach (var candidates in new[] { 0, 1, 12, 361 })
        foreach (var visible in new[] { 0, 1, 12, 361 })
        foreach (var stored in new[] { 0, 1, 5_000 })
        {
            /* visible can never exceed candidates - the census counts a SUBSET - so those combinations are
               not reachable and asserting over them would guard arithmetic the query cannot produce. */
            if (visible > candidates) continue;

            regions++;
            var verdict = PgColumnStatsCoverage.Classify(ran, candidates, visible, stored);
            seen.Add(verdict.Arm);

            var inputs = $"ran={ran} candidates={candidates} visible={visible} stored={stored} "
                + $"-> {verdict.Arm}";

            Assert.False(string.IsNullOrWhiteSpace(verdict.Cause), "unclassified region: " + inputs);

            if (stored > 0)
            {
                Assert.NotEqual(PgColumnStatsCoverageArm.BelowSizeFloor, verdict.Arm);
                Assert.DoesNotContain("nothing to fix", verdict.Cause, StringComparison.OrdinalIgnoreCase);
                Assert.DoesNotContain("nothing to collect", verdict.Cause, StringComparison.OrdinalIgnoreCase);
                Assert.DoesNotContain("nothing was stored", verdict.Cause, StringComparison.OrdinalIgnoreCase);
            }
            else
            {
                Assert.NotEqual(PgColumnStatsCoverageArm.FullyMeasured, verdict.Arm);
                Assert.NotEqual(PgColumnStatsCoverageArm.PartialVisibility, verdict.Arm);
                Assert.DoesNotContain("FULL COVERAGE", verdict.Cause, StringComparison.Ordinal);
                Assert.DoesNotContain("PARTIAL COVERAGE", verdict.Cause, StringComparison.Ordinal);
            }
        }

        /* The sweep is only worth its assertions if it actually reaches everything. Both halves: enough
           regions to be a sweep rather than a handful, and every arm visited - an arm the grid cannot
           reach is an arm this invariant says nothing about. */
        Assert.True(regions >= 60, $"the sweep covered only {regions} region(s)");
        Assert.Equal(
            Enum.GetValues<PgColumnStatsCoverageArm>().OrderBy(a => a).ToArray(),
            seen.OrderBy(a => a).ToArray());
    }

    /// <summary>R7: a populated result that covers part of the target is its own answer, not the clean one.</summary>
    [Fact]
    public void PartialCoverageIsItsOwnArm()
    {
        var partial = PgColumnStatsCoverage.Classify(true, 20, 4, 900);
        var whole = PgColumnStatsCoverage.Classify(true, 20, 20, 900);

        Assert.Equal(PgColumnStatsCoverageArm.PartialVisibility, partial.Arm);
        Assert.Equal(PgColumnStatsCoverageArm.FullyMeasured, whole.Arm);
        Assert.NotEqual(partial.Cause, whole.Cause);
        Assert.Contains("PARTIAL COVERAGE", partial.Cause, StringComparison.Ordinal);
        Assert.Contains("GRANT pg_read_all_data", partial.Cause, StringComparison.Ordinal);
        Assert.DoesNotContain("GRANT", whole.Cause, StringComparison.Ordinal);
    }

    /// <summary>
    /// R8: the floor quoted at an operator is the floor the queries filter on. Read from the SHIPPED query
    /// text and the SHIPPED census SQL, not from a retyped 128 — a message promising "128 pages" over a
    /// query filtering on something else is a lie no arithmetic test would see.
    /// </summary>
    [Fact]
    public void TheQuotedFloorIsTheOneTheShippedQueriesFilterOn()
    {
        var collectorSql = PgColumnStatsCollector.Instance.BuildQuery(new CollectorContext
        {
            ServerId = 1,
            ServerName = "server",
            CollectionTime = DateTime.UtcNow,
            Deltas = null!,
        }).Text;

        var floor = PgColumnStatsCollector.MinimumRelPages.ToString(CultureInfo.InvariantCulture);

        Assert.Contains("c.relpages >= " + floor, collectorSql, StringComparison.Ordinal);

        /* Twice in the census: the candidate count and the visible count are the same predicate, and a
           census that filtered the two halves differently would report a visible count over a different
           population than the candidate count it is reported against. */
        var floorFiltersInCensus = DarlingPgColumnStatsReader.CoverageEvidenceSql
            .Split("heap_pages >= " + floor, StringSplitOptions.None).Length - 1;

        Assert.Equal(2, floorFiltersInCensus);

        /* And every arm's census quotes it, so the number an operator reads came from the same place. */
        foreach (var (name, verdict, _) in s_cases)
        {
            Assert.Contains(floor + " page floor", verdict.Census, StringComparison.Ordinal);
        }
    }

    private static PgColumnStatsCoverageVerdict Case(PgColumnStatsCoverageArm arm) =>
        s_cases.First(c => c.Verdict.Arm == arm).Verdict;

    private static PgColumnStatsCoverageVerdict Named(string name) =>
        s_cases.First(c => string.Equals(c.Name, name, StringComparison.Ordinal)).Verdict;
}
