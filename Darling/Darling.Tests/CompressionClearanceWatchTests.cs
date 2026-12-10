/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The #3112 compression-clearance watch: a compression run's duration against the space the minute it
/// started on had before the next hourly refresh.
///
/// <para><b>What this covers that nothing else did.</b> #3174's grid derives the compression band's WIDTH
/// from a count and asserts the band is clear of every refresh START. Neither of those is a statement about
/// how long a compression RUN takes, and the daily chunk close is a runtime event: every hypertable's newest
/// chunk becomes eligible at the same UTC midnight, so one tick a day carries a full day's rewrite. The two
/// instruments that look as though they cover it do not — #2136's cadence knob judges the run against the
/// hour, and #1778's activity line reports only runs still in progress — so the assertions here are the
/// first over that geometry.</para>
///
/// <para><b>Derive, don't restate.</b> No expected minute, clearance, watch line or percentage below is
/// written down. Each comes from <see cref="TimescaleSupport.CompressionPhaseMinutes"/>,
/// <see cref="TimescaleSupport.HourlyRefreshPhaseOrder"/> or the shipped classifier, so a re-derived grid
/// moves every expectation with it instead of leaving a literal that used to be right. The only literals
/// are the three QUOTED chunk-close readings, which derive from nothing here and are named as
/// measurements.</para>
/// </summary>
public sealed class CompressionClearanceWatchTests
{
    /// <summary>
    /// The three compression runtimes read in the <c>2026-09-08 00:00Z</c> hour on ONE store, from
    /// <c>collect.store_metrics</c>' hourly <c>background_job</c> snapshot — a last-run reading, so no
    /// maximum question is answered by them (#3119).
    ///
    /// <para>Quoted evidence, not a derived quantity: nothing in the product can know them, so they carry no
    /// derivation and are used only as inputs. What is asserted about them is what the SHIPPED classifier
    /// says when it is handed them at the minutes the shipped grid puts those hypertables on.</para>
    /// </summary>
    private static readonly (string Hypertable, double Seconds)[] ChunkCloseReadings =
    {
        ("query_store_stats", 552d),
        ("query_stats", 360d),
        ("query_snapshots", 198d),
    };

    private static int[] RefreshStartMinutes() =>
        TimescaleSupport.HourlyRefreshPhaseOrder.Select(TimescaleSupport.RefreshPhaseMinutesFor).ToArray();

    /// <summary>
    /// The clearance is the distance forward round the hour to the NEAREST refresh start, and it is
    /// established as a property rather than by re-running the same loop: no refresh start is closer than
    /// the reported clearance, one refresh start is at EXACTLY it, and no refresh start falls strictly
    /// inside the span it claims to be clear.
    ///
    /// <para>The third clause is what a re-implementation of the rule would not add. A function returning
    /// the distance to the FURTHEST refresh start satisfies "some start is at exactly this distance" and
    /// fails only here.</para>
    /// </summary>
    [Fact]
    public void TheClearance_IsTheDistanceToTheNearestRefreshStart_AndNothingStartsInsideIt()
    {
        var cadence = TimescaleSupport.MinutesInHourlyCadence;
        var starts = RefreshStartMinutes();

        Assert.NotEmpty(starts);
        Assert.NotEmpty(TimescaleSupport.CompressionPhaseMinutes);

        foreach (var minute in TimescaleSupport.CompressionPhaseMinutes)
        {
            var clearance = TimescaleSupport.CompressionMinuteClearanceMinutes(minute);

            Assert.True(
                clearance > 0,
                $"compression minute :{minute:00} reports {clearance} minutes of clearance, so a refresh "
                + "starts on the same minute a compression policy does — CompressionPhaseMinutes and this "
                + "function disagree about the grid");

            var distances = starts.Select(start => (start - minute + cadence) % cadence).ToArray();

            Assert.All(
                distances,
                distance => Assert.True(
                    distance >= clearance,
                    $"a refresh starts {distance} minutes after :{minute:00}, closer than the {clearance} "
                    + "minutes of clearance reported for it"));

            Assert.Contains(clearance, distances);

            /* The span is CLEAR, not merely bounded: nothing starts strictly inside it. */
            Assert.DoesNotContain(distances, distance => distance > 0 && distance < clearance);
        }
    }

    /// <summary>
    /// The band's clearance falls one minute per minute across it, from its widest first minute to exactly
    /// one <see cref="TimescaleSupport.LightRefreshStepMinutes"/> step on its last — and that last minute is
    /// OCCUPIED, which is what makes the one-step clearance a permanent feature of the grid rather than an
    /// arrangement that happens to be tight.
    /// </summary>
    [Fact]
    public void TheBand_NarrowsToOneLightRefreshStep_AndItsTightestMinuteCarriesAPolicy()
    {
        var minutes = TimescaleSupport.CompressionPhaseMinutes;
        var widest = TimescaleSupport.CompressionMinuteClearanceSeconds(minutes[0]);
        var narrowest = TimescaleSupport.CompressionMinuteClearanceSeconds(minutes[^1]);

        Assert.Equal(TimescaleSupport.LightRefreshStepMinutes * 60, narrowest);
        Assert.True(
            widest > narrowest,
            $"the band's first minute has {widest}s of clearance and its last has {narrowest}s — a band that "
            + "does not narrow is not the contiguous tail band this watch is written over");

        /* Strictly monotonic, which is the property that makes "the last minute is the tightest" true rather
           than merely observed at today's widths. */
        for (var index = 1; index < minutes.Count; index++)
        {
            Assert.True(
                TimescaleSupport.CompressionMinuteClearanceSeconds(minutes[index])
                    < TimescaleSupport.CompressionMinuteClearanceSeconds(minutes[index - 1]),
                $"clearance did not fall from :{minutes[index - 1]:00} to :{minutes[index]:00}");
        }

        var onTheTightestMinute = TimescaleSupport.CompressionPhaseOrder
            .Where(table => TimescaleSupport.TryCompressionPhaseMinutesFor(table, out var assigned)
                && assigned == minutes[^1])
            .ToArray();

        Assert.NotEmpty(onTheTightestMinute);
    }

    /// <summary>
    /// Both classifier boundaries are inclusive, and the middle band is non-empty at EVERY minute in the
    /// band — a watch fraction of one would collapse it and leave the approaching case green while it had
    /// stopped existing.
    /// </summary>
    [Fact]
    public void TheClassifier_IsInclusiveAtBothWalls_AndTheApproachingBandIsNeverEmpty()
    {
        foreach (var minute in TimescaleSupport.CompressionPhaseMinutes)
        {
            var clearance = TimescaleSupport.CompressionMinuteClearanceSeconds(minute);
            var watch = TimescaleSupport.CompressionClearanceWatchSeconds(minute);

            Assert.True(
                watch < clearance,
                $"the watch line for :{minute:00} is {watch}s against {clearance}s of clearance, so the "
                + "approaching band is empty and every reading is either routine or an overrun");
            Assert.True(watch > 0, $"the watch line for :{minute:00} is {watch}s, so it cannot be reached");

            Assert.Equal(
                TimescaleSupport.CompressionClearanceBand.RefreshOverrun,
                TimescaleSupport.ClassifyCompressionClearance(clearance, minute));
            Assert.Equal(
                TimescaleSupport.CompressionClearanceBand.ApproachingRefresh,
                TimescaleSupport.ClassifyCompressionClearance(watch, minute));
            Assert.Equal(
                TimescaleSupport.CompressionClearanceBand.InsideClearance,
                TimescaleSupport.ClassifyCompressionClearance(watch - 1, minute));
        }
    }

    /// <summary>
    /// An impossible reading costs the LINE and never the sweep that carries it — the same posture
    /// <see cref="TimescaleSupport.ClassifyRefreshSlotHeadroom"/> takes — and the minute is modular, because
    /// minute-of-hour arithmetic is.
    /// </summary>
    [Fact]
    public void TheClassifier_TreatsImpossibleReadingsAsRoutine_AndTheMinuteIsModular()
    {
        var minute = TimescaleSupport.CompressionPhaseMinutes[^1];

        Assert.Equal(
            TimescaleSupport.CompressionClearanceBand.InsideClearance,
            TimescaleSupport.ClassifyCompressionClearance(double.NaN, minute));
        Assert.Equal(
            TimescaleSupport.CompressionClearanceBand.InsideClearance,
            TimescaleSupport.ClassifyCompressionClearance(-1d, minute));

        var cadence = TimescaleSupport.MinutesInHourlyCadence;
        Assert.Equal(
            TimescaleSupport.CompressionMinuteClearanceSeconds(minute),
            TimescaleSupport.CompressionMinuteClearanceSeconds(minute + cadence));
        Assert.Equal(
            TimescaleSupport.CompressionMinuteClearanceSeconds(minute),
            TimescaleSupport.CompressionMinuteClearanceSeconds(minute - cadence));

        /* A minute that IS a refresh start has ZERO clearance, so any positive run on it is already an
           overrun. That is not a band-minute case — it is the drifted-policy case, where a job the converge
           could not put on a fixed schedule discovers eligibility wherever its own runtime carried it. */
        var refreshStart = TimescaleSupport.RefreshPhaseMinutesFor(TimescaleSupport.HourlyRefreshPhaseOrder[0]);
        Assert.Equal(0, TimescaleSupport.CompressionMinuteClearanceSeconds(refreshStart));
        Assert.Equal(
            TimescaleSupport.CompressionClearanceBand.RefreshOverrun,
            TimescaleSupport.ClassifyCompressionClearance(1d, refreshStart));
    }

    /// <summary>
    /// The one lead-time fraction, applied to two different widths. Both watch lines are re-derived over
    /// <see cref="TimescaleSupport.WindowWatchLeadNumerator"/> — the failure a shared fraction exists to prevent
    /// is the two lines drifting apart, which two independent literals produce silently.
    /// </summary>
    [Fact]
    public void TheWatchFraction_IsSharedByBothWatches()
    {
        var numerator = TimescaleSupport.WindowWatchLeadNumerator;
        var denominator = TimescaleSupport.WindowWatchLeadDenominator;

        Assert.True(
            numerator > 0 && numerator < denominator,
            $"the watch fraction is {numerator}/{denominator}, which is not a lead time inside a window");

        Assert.Equal(
            TimescaleSupport.RefreshPhaseSlotSeconds * numerator / denominator,
            TimescaleSupport.RefreshSlotWarningSeconds);

        foreach (var minute in TimescaleSupport.CompressionPhaseMinutes)
        {
            Assert.Equal(
                TimescaleSupport.CompressionMinuteClearanceSeconds(minute) * numerator / denominator,
                TimescaleSupport.CompressionClearanceWatchSeconds(minute));
        }
    }

    /// <summary>
    /// The measured chunk-close readings against the grid this file ships: each is inside the clearance of
    /// the minute its hypertable holds, and by how much is derived rather than stated.
    ///
    /// <para><b>Non-vacuous by assertion.</b> A grid that put every policy an hour from the next refresh
    /// would make "inside the clearance" true of any reading at all, so the case requires each reading to be
    /// a real fraction of its clearance before the verdict means anything.</para>
    /// </summary>
    [Fact]
    public void TheMeasuredChunkCloseReadings_AreInsideTheClearanceTheShippedGridGivesThem()
    {
        foreach (var (hypertable, seconds) in ChunkCloseReadings)
        {
            Assert.True(
                TimescaleSupport.TryCompressionPhaseMinutesFor(hypertable, out var minute),
                $"{hypertable} is not on the compression phase grid, so this reading cannot be placed — it "
                + "left the collector catalog, and the paragraph quoting it has to move with it");

            var clearance = TimescaleSupport.CompressionMinuteClearanceSeconds(minute);
            var share = 100.0 * seconds / clearance;

            Assert.InRange(share, 1d, 99d);

            Assert.Equal(
                TimescaleSupport.CompressionClearanceBand.InsideClearance,
                TimescaleSupport.ClassifyCompressionClearance(seconds, minute));
        }
    }

    /// <summary>
    /// The clearance is measured from where the run ACTUALLY started, not from where the grid puts the
    /// policy — the two differ on exactly the store state the converge documents as its degraded path, and
    /// on that store the assigned minute is a fiction.
    /// </summary>
    [Fact]
    public void TheClearance_IsMeasuredFromTheObservedStart_NotFromTheAssignedMinute()
    {
        var hypertable = ChunkCloseReadings[0].Hypertable;
        Assert.True(TimescaleSupport.TryCompressionPhaseMinutesFor(hypertable, out var assigned));

        var tightest = TimescaleSupport.CompressionPhaseMinutes[^1];
        Assert.NotEqual(assigned, tightest);

        var drifted = Reading(hypertable, startMinute: tightest, seconds: ChunkCloseReadings[0].Seconds);

        Assert.Equal(assigned, drifted.AssignedPhaseMinute);
        Assert.Equal(tightest, drifted.ObservedStartMinute);
        Assert.Equal(tightest, drifted.ClearanceMinute);
        Assert.Equal(TimescaleSupport.CompressionMinuteClearanceSeconds(tightest), drifted.ClearanceSeconds);
        Assert.True(drifted.OffAssignedPhase);

        /* The verdict follows the observed minute too, and it INVERTS against the assigned one — which is
           what says the choice of minute is load-bearing rather than cosmetic. */
        Assert.Equal(TimescaleSupport.CompressionClearanceBand.RefreshOverrun, drifted.ClearanceBand);
        Assert.Equal(
            TimescaleSupport.CompressionClearanceBand.InsideClearance,
            TimescaleSupport.ClassifyCompressionClearance(ChunkCloseReadings[0].Seconds, assigned));

        var onPhase = Reading(hypertable, startMinute: assigned, seconds: ChunkCloseReadings[0].Seconds);
        Assert.False(onPhase.OffAssignedPhase);
        Assert.Equal(assigned, onPhase.ClearanceMinute);
        Assert.Equal(TimescaleSupport.CompressionClearanceBand.InsideClearance, onPhase.ClearanceBand);
    }

    /// <summary>
    /// A reading this product has no standing to judge produces NO verdict — never a synthesized
    /// <see cref="TimescaleSupport.CompressionClearanceBand.InsideClearance"/>, which reads as "measured and
    /// fine" for something not measured at all. Three ways to have no standing: a foreign hypertable, no
    /// completed run, and the never-ran sentinel start.
    /// </summary>
    [Fact]
    public void AReadingWithoutStanding_ProducesNoVerdictRatherThanAPassingOne()
    {
        var foreign = Reading("a_table_this_product_does_not_own", startMinute: 59, seconds: 5_000d);
        Assert.Null(foreign.AssignedPhaseMinute);
        Assert.Null(foreign.ClearanceMinute);
        Assert.Null(foreign.ClearanceSeconds);
        Assert.Null(foreign.ClearanceBand);
        Assert.Null(foreign.ClearOfRefreshSeconds);
        Assert.False(foreign.OffAssignedPhase);

        var hypertable = ChunkCloseReadings[0].Hypertable;
        Assert.True(TimescaleSupport.TryCompressionPhaseMinutesFor(hypertable, out var assigned));

        var noRun = new CompressionActivity(hypertable, "Scheduled", null, null, 0L);
        Assert.Null(noRun.ObservedStartMinute);
        Assert.Equal(assigned, noRun.ClearanceMinute);
        Assert.Null(noRun.ClearanceBand);
        Assert.False(noRun.OffAssignedPhase);

        /* #1760's sentinel: TimescaleDB's never-ran marker maps to DateTime.MinValue, whose MINUTE is 0 —
           a perfectly plausible minute, which is exactly why it has to be rejected by identity rather than
           by range. Minute 0 is a refresh start, so a sentinel read as a start would report zero clearance
           and call every first run an overrun. */
        var sentinel = new CompressionActivity(
            hypertable, "Running", DateTime.MinValue, TimeSpan.FromSeconds(1d), 0L);
        Assert.Null(sentinel.ObservedStartMinute);
        Assert.Equal(assigned, sentinel.ClearanceMinute);
        Assert.Equal(
            TimescaleSupport.CompressionClearanceBand.InsideClearance, sentinel.ClearanceBand);
    }

    /// <summary>
    /// Clearance left over goes NEGATIVE past the wall rather than clamping, and the percentage is over the
    /// clearance rather than over the hour — clamping would report every overrun as a dead heat, and the
    /// hour is the denominator #2136 already uses and the one that misses this by a factor.
    /// </summary>
    [Fact]
    public void TheOverrunIsReportedAsNegativeClearance_AndTheShareIsOverTheClearance()
    {
        var hypertable = ChunkCloseReadings[0].Hypertable;
        var tightest = TimescaleSupport.CompressionPhaseMinutes[^1];
        var clearance = TimescaleSupport.CompressionMinuteClearanceSeconds(tightest);
        var overrunBy = clearance / TimescaleSupport.WindowWatchLeadDenominator;

        Assert.True(
            overrunBy > 0,
            "the derived overrun is zero, so this case is vacuous — the tightest clearance has collapsed "
            + "below the watch fraction's own denominator");

        var through = Reading(hypertable, startMinute: tightest, seconds: clearance + overrunBy);

        Assert.Equal(TimescaleSupport.CompressionClearanceBand.RefreshOverrun, through.ClearanceBand);
        Assert.Equal(-overrunBy, through.ClearOfRefreshSeconds);
        Assert.True(
            through.ClearOfRefreshSeconds < 0,
            "clearance past the wall is not negative, so the overrun clamps instead of reporting how far "
            + "through the next refresh's start the run went");

        Assert.Equal(
            100.0 * (clearance + overrunBy) / clearance,
            through.PercentOfClearance!.Value,
            3);
        Assert.True(
            through.PercentOfClearance > 100d,
            "an overrun reports at or under 100% of its clearance, so the share is being taken over "
            + "something wider than the wall");
    }

    /// <summary>
    /// The line is leveled by band, and the routine band costs ONE line for the whole store rather than one
    /// per policy — the discipline #1778's own summary states, which seventy hourly Debug lines would
    /// break.
    /// </summary>
    [Fact]
    public void TheClearanceLine_IsLeveledByBand_AndTheRoutineBandIsOneLineForTheWholeStore()
    {
        var routine = new CapturingTestLogger();
        var everyPolicy = TimescaleSupport.CompressionPhaseOrder
            .Select(table =>
            {
                TimescaleSupport.TryCompressionPhaseMinutesFor(table, out var minute);
                return Reading(table, minute, seconds: 0.5d);
            })
            .ToArray();

        Assert.True(everyPolicy.Length > 1, "the catalog has one hypertable, so 'one line not N' is vacuous");
        TimescaleSupport.LogCompressionActivity(everyPolicy, DateTime.UtcNow, routine);

        var clearanceLines = routine.Joined
            .Split(" | ", StringSplitOptions.None)
            .Where(line => line.Contains("clearance", StringComparison.Ordinal))
            .ToArray();

        Assert.Single(clearanceLines);
        Assert.StartsWith("Debug:", clearanceLines[0], StringComparison.Ordinal);

        var hypertable = ChunkCloseReadings[0].Hypertable;
        var tightest = TimescaleSupport.CompressionPhaseMinutes[^1];
        var clearance = TimescaleSupport.CompressionMinuteClearanceSeconds(tightest);

        var overrun = new CapturingTestLogger();
        TimescaleSupport.LogCompressionActivity(
            new[] { Reading(hypertable, tightest, clearance) }, DateTime.UtcNow, overrun);
        Assert.Contains("Warning:", overrun.Joined, StringComparison.Ordinal);
        Assert.Contains(hypertable, overrun.Joined, StringComparison.Ordinal);
        Assert.Contains("AccessExclusiveLock", overrun.Joined, StringComparison.Ordinal);
        Assert.Contains("#3112", overrun.Joined, StringComparison.Ordinal);

        var approaching = new CapturingTestLogger();
        TimescaleSupport.LogCompressionActivity(
            new[] { Reading(hypertable, tightest, TimescaleSupport.CompressionClearanceWatchSeconds(tightest)) },
            DateTime.UtcNow,
            approaching);
        Assert.Contains("Information:", approaching.Joined, StringComparison.Ordinal);
        Assert.DoesNotContain("Warning:", approaching.Joined, StringComparison.Ordinal);

        /* A store of nothing but FOREIGN hypertables says nothing about clearance at all — not a routine
           all-clear over tables whose minutes this code did not choose. */
        var foreignOnly = new CapturingTestLogger();
        TimescaleSupport.LogCompressionActivity(
            new[] { Reading("a_table_this_product_does_not_own", 59, 5_000d) }, DateTime.UtcNow, foreignOnly);
        Assert.DoesNotContain("clearance", foreignOnly.Joined, StringComparison.Ordinal);

        /* THE OFF-PHASE REPORT IS ONE LINE FOR THE STORE, and the case that establishes it is the one the
           condition actually produces: a job catalog too old to expose fixed_schedule/initial_start fails the
           phased read on every start, so EVERY policy is off phase at once and stays that way. Per-hypertable
           this branch was one Information line per hypertable per hour, indefinitely, on exactly that store.
           Raised by review. */
        var everyPolicyDrifted = TimescaleSupport.CompressionPhaseOrder
            .Where(table => TimescaleSupport.TryCompressionPhaseMinutesFor(table, out var assignedMinute)
                && assignedMinute != tightest)
            .Select(table => Reading(table, tightest, seconds: 0.5d))
            .ToArray();

        Assert.True(
            everyPolicyDrifted.Length > 1,
            "fewer than two policies are off their assigned minute in this arrangement, so 'one line not N' "
            + "is vacuous");

        var drifted = new CapturingTestLogger();
        TimescaleSupport.LogCompressionActivity(everyPolicyDrifted, DateTime.UtcNow, drifted);

        var driftLines = drifted.Joined
            .Split(" | ", StringSplitOptions.None)
            .Where(line => line.Contains("other than the one the phase grid assigns", StringComparison.Ordinal))
            .ToArray();

        Assert.Single(driftLines);
        Assert.StartsWith("Information:", driftLines[0], StringComparison.Ordinal);

        /* It carries the COUNT out of the on-grid total, plus one worked example's two minutes - "off its
           slot" without the numbers cannot be acted on. */
        Assert.Contains(
            string.Create(CultureInfo.InvariantCulture, $"{everyPolicyDrifted.Length} of {everyPolicyDrifted.Length}"),
            driftLines[0],
            StringComparison.Ordinal);
        Assert.Contains(
            string.Create(CultureInfo.InvariantCulture, $":{tightest:00}"), driftLines[0], StringComparison.Ordinal);

        /* And it is SILENT when every policy is on its assigned minute, so a healthy store pays nothing. */
        var onPhaseTick = TimescaleSupport.CompressionPhaseOrder
            .Select(table =>
            {
                TimescaleSupport.TryCompressionPhaseMinutesFor(table, out var assignedMinute);
                return Reading(table, assignedMinute, seconds: 0.5d);
            })
            .ToArray();

        var quietDrift = new CapturingTestLogger();
        TimescaleSupport.LogCompressionActivity(onPhaseTick, DateTime.UtcNow, quietDrift);
        Assert.DoesNotContain(
            "other than the one the phase grid assigns", quietDrift.Joined, StringComparison.Ordinal);
    }

    /// <summary>
    /// The property the per-tick summary's single ranking key rests on: both classifier boundaries fall at
    /// the same SHARE of clearance on every minute in the band, so ranking by share is ranking by band.
    ///
    /// <para><b>Integer division is the thing that would break it</b>, which is why this is asserted as
    /// exactness rather than as an inequality: <see cref="TimescaleSupport.CompressionClearanceWatchSeconds"/>
    /// truncates, so a clearance that was not a multiple of the watch fraction's denominator would round the
    /// line down and put that one minute's boundary at a different share from every other minute's. The
    /// consequence would be silent — a summary naming a reading whose band is milder than one it passed
    /// over.</para>
    /// </summary>
    [Fact]
    public void BothClassifierBoundaries_FallAtTheSameShareOfClearanceOnEveryMinute()
    {
        var numerator = TimescaleSupport.WindowWatchLeadNumerator;
        var denominator = TimescaleSupport.WindowWatchLeadDenominator;

        foreach (var minute in TimescaleSupport.CompressionPhaseMinutes)
        {
            var clearance = TimescaleSupport.CompressionMinuteClearanceSeconds(minute);
            var watch = TimescaleSupport.CompressionClearanceWatchSeconds(minute);

            Assert.Equal(clearance * numerator, watch * denominator);
        }
    }

    /// <summary>
    /// The per-tick summary names the WORST reading, and the case that proves it is the one whose share of
    /// its clearance cannot be computed at all: a drifted policy on a minute an hourly refresh also starts
    /// on has ZERO clearance, so <see cref="CompressionActivity.PercentOfClearance"/> is null there.
    ///
    /// <para><b>Why this case and not a merely-large one.</b> Ranking by the share with a missing value
    /// defaulted to zero ranks that policy BELOW a routine reading — the worst geometry the grid can produce,
    /// passed over by the line documented as carrying the tightest reading. A large-but-finite overrun would
    /// rank correctly under either rule, so it cannot tell the two apart. Raised by review.</para>
    /// </summary>
    [Fact]
    public void ThePerTickSummary_NamesAZeroClearanceOverrun_OverAnyRoutineReading()
    {
        var refreshStart = TimescaleSupport.RefreshPhaseMinutesFor(TimescaleSupport.HourlyRefreshPhaseOrder[0]);
        Assert.Equal(0, TimescaleSupport.CompressionMinuteClearanceSeconds(refreshStart));

        var worst = ChunkCloseReadings[0].Hypertable;
        var drifted = Reading(worst, refreshStart, seconds: 5d);

        /* The premise: its share really is unavailable, so the two ranking rules genuinely differ here. */
        Assert.Null(drifted.PercentOfClearance);
        Assert.Equal(TimescaleSupport.CompressionClearanceBand.RefreshOverrun, drifted.ClearanceBand);

        /* A routine companion with a REAL and non-trivial share, so a rule that defaults the missing one to
           zero would pick this one. */
        var routine = ChunkCloseReadings[2].Hypertable;
        Assert.True(TimescaleSupport.TryCompressionPhaseMinutesFor(routine, out var routineMinute));
        var companion = Reading(
            routine,
            routineMinute,
            seconds: TimescaleSupport.CompressionMinuteClearanceSeconds(routineMinute) / 2d);

        Assert.NotNull(companion.PercentOfClearance);
        Assert.True(
            companion.PercentOfClearance > 0d,
            "the routine companion's share is not positive, so it cannot out-rank a zero defaulted from null "
            + "and this case cannot tell the two rules apart");
        Assert.Equal(TimescaleSupport.CompressionClearanceBand.InsideClearance, companion.ClearanceBand);

        /* Both orders of arrival, because a comparator can be right in one and wrong in the other. */
        foreach (var tick in new[]
                 {
                     new[] { companion, drifted },
                     new[] { drifted, companion },
                 })
        {
            var logger = new CapturingTestLogger();
            TimescaleSupport.LogCompressionActivity(tick, DateTime.UtcNow, logger);

            var summary = logger.Joined
                .Split(" | ", StringSplitOptions.None)
                .Single(line => line.Contains("tightest compression clearance", StringComparison.Ordinal));

            Assert.Contains(worst, summary, StringComparison.Ordinal);
            Assert.DoesNotContain(routine, summary, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// The RENDERED line for a zero-clearance reading cannot read as a low percentage, and cannot be confused
    /// with a near-instant run that had the whole band to spare.
    ///
    /// <para><b>Why the pin is on the output and not on the selection.</b> The selection was already right —
    /// <c>IsTighter</c> treats a missing share as maximally tight, and a test asserting it picks the
    /// zero-clearance policy passes with the defect present. The defect was in the REPORTING: the share was
    /// then printed with a zero default, so the one case with no room at all rendered "0.0%", byte-identical
    /// to a 0.1 s run with eighteen minutes spare. Every other reading in this watch gets more alarming as it
    /// gets worse; that one wrapped around to look best, and an operator scanning the share would skip it.
    /// A pin on the selection cannot see any of that. Raised by review.</para>
    ///
    /// <para>The comparison is made on the SHARES extracted from each rendering rather than on the whole
    /// text, because the two lines differ in their clearance figure anyway — under the defect they differed
    /// there while agreeing on the number a reader actually scans.</para>
    /// </summary>
    [Fact]
    public void AZeroClearanceReading_CannotRenderAsALowPercentage_AndDiffersFromANearInstantRun()
    {
        var refreshStart = TimescaleSupport.RefreshPhaseMinutesFor(TimescaleSupport.HourlyRefreshPhaseOrder[0]);
        Assert.Equal(0, TimescaleSupport.CompressionMinuteClearanceSeconds(refreshStart));

        var hypertable = ChunkCloseReadings[0].Hypertable;
        Assert.True(TimescaleSupport.TryCompressionPhaseMinutesFor(hypertable, out var assigned));

        var roomy = TimescaleSupport.CompressionMinuteClearanceSeconds(assigned);
        Assert.True(roomy > 0, "the comparison minute has no clearance either, so this case cannot contrast");

        /* THE PREMISE, asserted before anything is rendered: the share really is unavailable in one and
           available in the other, so the two rendering rules genuinely differ here. */
        var sinkReading = Reading(hypertable, refreshStart, seconds: 5d);
        var nearInstantReading = Reading(hypertable, assigned, seconds: 0.1d);
        Assert.Null(sinkReading.PercentOfClearance);
        Assert.NotNull(nearInstantReading.PercentOfClearance);

        var sink = Render(sinkReading);
        var nearInstant = Render(nearInstantReading);

        var sinkShares = Percentages(sink);
        var nearInstantShares = Percentages(nearInstant);

        /* The near-instant run DOES render a share. Without this the comparison below could pass because
           neither side rendered one. */
        Assert.NotEmpty(nearInstantShares);

        /* No share the sink case renders may read as low. Vacuous on its own when the case renders none at
           all, which is why the distinct token is required next. */
        Assert.All(
            sinkShares,
            share => Assert.True(
                share >= 100d,
                $"a zero-clearance reading rendered {share}% — the one case with no room at all must not "
                + "render as a low percentage, because that is the most reassuring thing the format can say"));

        Assert.Contains("NO CLEARANCE", sink, StringComparison.Ordinal);
        Assert.Contains("UNDEFINED rather than low", sink, StringComparison.Ordinal);

        /* THE DISCRIMINATOR. Under the defect both renderings carried the same "0.0%" and this is what saw
           it; the two clauses above would also have fired, so the pin is covered three ways. */
        Assert.NotEqual(nearInstantShares, sinkShares);

        /* It is a DIFFERENT FINDING, not the same one with an awkward number: a policy on a refresh's own
           minute means the phase grid was never applied to it, so the chunk-close reasoning would point at
           the wrong lever. */
        Assert.Contains("Warning:", sink, StringComparison.Ordinal);
        Assert.Contains("the phase grid was never applied", sink, StringComparison.Ordinal);
        Assert.DoesNotContain("chunk close", sink, StringComparison.Ordinal);

        /* And the ordinary overrun keeps that finding, so the two cases are not merged into one message. */
        var ordinary = Render(Reading(hypertable, assigned, seconds: roomy + 1d));
        Assert.Contains("chunk close", ordinary, StringComparison.Ordinal);
        Assert.NotEmpty(Percentages(ordinary));
    }

    private static string Render(params CompressionActivity[] tick)
    {
        var logger = new CapturingTestLogger();
        TimescaleSupport.LogCompressionActivity(tick, DateTime.UtcNow, logger);
        return logger.Joined;
    }

    /// <summary>
    /// A ONE-OFF late run (#10264): the last run started on a refresh's own minute because the scheduler caught
    /// up right after the store started again, and the job's NEXT start is back on its assigned minute. The
    /// clearance is judged on the assigned minute, so neither the overrun nor the sink-case warning fires, and
    /// the run is still named by the drift line at Information.
    /// </summary>
    [Fact]
    public void ALateCatchUpRun_WithTheNextStartBackOnTheAssignedMinute_RaisesNoClearanceWarning_ButIsNamedInTheDriftLine()
    {
        var refreshStart = TimescaleSupport.RefreshPhaseMinutesFor(TimescaleSupport.HourlyRefreshPhaseOrder[0]);
        Assert.Equal(0, TimescaleSupport.CompressionMinuteClearanceSeconds(refreshStart));

        var hypertable = ChunkCloseReadings[0].Hypertable;
        Assert.True(TimescaleSupport.TryCompressionPhaseMinutesFor(hypertable, out var assigned));
        Assert.NotEqual(refreshStart, assigned);

        var catchUp = Reading(hypertable, refreshStart, seconds: 5d, nextStartMinute: assigned, jobOnFixedSchedule: true);

        Assert.True(catchUp.OffAssignedPhase);
        Assert.True(catchUp.NextStartOnAssignedMinute);
        Assert.Equal(assigned, catchUp.ClearanceMinute);
        Assert.Equal(TimescaleSupport.CompressionClearanceBand.InsideClearance, catchUp.ClearanceBand);

        var logger = new CapturingTestLogger();
        TimescaleSupport.LogCompressionActivity(new[] { catchUp }, DateTime.UtcNow, logger);

        Assert.DoesNotContain("Warning:", logger.Joined, StringComparison.Ordinal);
        Assert.DoesNotContain("ALSO starts on", logger.Joined, StringComparison.Ordinal);
        Assert.DoesNotContain("AccessExclusiveLock", logger.Joined, StringComparison.Ordinal);

        var driftLines = logger.Joined
            .Split(" | ", StringSplitOptions.None)
            .Where(line => line.Contains("other than the one the phase grid assigns", StringComparison.Ordinal))
            .ToArray();

        Assert.Single(driftLines);
        Assert.StartsWith("Information:", driftLines[0], StringComparison.Ordinal);
        Assert.Contains(hypertable, driftLines[0], StringComparison.Ordinal);
    }

    /// <summary>
    /// The same last run with the next start ALSO on the refresh's minute (the grid was never applied, or the
    /// #3112 store drifts) is the real sink case and still warns exactly as before. An overrun on a drifted
    /// minute that has some clearance still takes the observed minute too.
    /// </summary>
    [Fact]
    public void ALateRun_WithTheNextStartOffTheAssignedMinute_StillRaisesTheSinkCaseWarning()
    {
        var refreshStart = TimescaleSupport.RefreshPhaseMinutesFor(TimescaleSupport.HourlyRefreshPhaseOrder[0]);
        var hypertable = ChunkCloseReadings[0].Hypertable;
        Assert.True(TimescaleSupport.TryCompressionPhaseMinutesFor(hypertable, out var assigned));

        var notApplied = Reading(hypertable, refreshStart, seconds: 5d, nextStartMinute: refreshStart);

        Assert.True(notApplied.OffAssignedPhase);
        Assert.False(notApplied.NextStartOnAssignedMinute);
        Assert.Equal(refreshStart, notApplied.ClearanceMinute);

        var logger = new CapturingTestLogger();
        TimescaleSupport.LogCompressionActivity(new[] { notApplied }, DateTime.UtcNow, logger);
        Assert.Contains("Warning:", logger.Joined, StringComparison.Ordinal);
        Assert.Contains("ALSO starts on", logger.Joined, StringComparison.Ordinal);

        /* A next start that is on some OTHER minute than the assigned one is the drifting store as well. */
        var otherMinute = (assigned + 7) % 60;
        var drifting = Reading(hypertable, refreshStart, seconds: 5d, nextStartMinute: otherMinute);
        Assert.Equal(refreshStart, drifting.ClearanceMinute);
    }

    /// <summary>
    /// The #3112 store (finish-to-start scheduling, so <c>next_start</c> is the last FINISH plus the interval): a
    /// drifted run that started on a refresh's minute and ran a while finishes on the assigned minute, so its next
    /// start's minute is the assigned one even though the grid was never applied. The sink-case warning must still
    /// fire, with the clearance measured from the observed minute, whether the job reports no fixed schedule or
    /// the catalog does not carry the column at all (null). The next start has non-zero seconds because a
    /// finish-based next start is never on a whole minute.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(null)]
    public void ADriftedRun_WhoseFinishLandsOnTheAssignedMinute_OnAJobNotOnAFixedSchedule_StillRaisesTheSinkCaseWarning(bool? onFixedSchedule)
    {
        var refreshStart = TimescaleSupport.RefreshPhaseMinutesFor(TimescaleSupport.HourlyRefreshPhaseOrder[0]);
        var hypertable = ChunkCloseReadings[0].Hypertable;
        Assert.True(TimescaleSupport.TryCompressionPhaseMinutesFor(hypertable, out var assigned));

        var drifted = Reading(
            hypertable, refreshStart, seconds: 5d, nextStartMinute: assigned,
            jobOnFixedSchedule: onFixedSchedule, nextStartSecond: 37);

        Assert.True(drifted.OffAssignedPhase);
        Assert.True(drifted.NextStartOnAssignedMinute);
        Assert.Equal(refreshStart, drifted.ClearanceMinute);

        var logger = new CapturingTestLogger();
        TimescaleSupport.LogCompressionActivity(new[] { drifted }, DateTime.UtcNow, logger);
        Assert.Contains("Warning:", logger.Joined, StringComparison.Ordinal);
        Assert.Contains("ALSO starts on", logger.Joined, StringComparison.Ordinal);
    }

    /// <summary>
    /// No known next start (a paused job, an infinity sentinel, an unreadable value) keeps today's
    /// observed-first behaviour, so the sink case warns.
    /// </summary>
    [Fact]
    public void ALateRun_WithNoKnownNextStart_KeepsTheObservedFirstBehaviour()
    {
        var refreshStart = TimescaleSupport.RefreshPhaseMinutesFor(TimescaleSupport.HourlyRefreshPhaseOrder[0]);
        var hypertable = ChunkCloseReadings[0].Hypertable;

        var unknown = Reading(hypertable, refreshStart, seconds: 5d);

        Assert.Null(unknown.NextStartUtc);
        Assert.False(unknown.NextStartOnAssignedMinute);
        Assert.Equal(refreshStart, unknown.ClearanceMinute);

        var logger = new CapturingTestLogger();
        TimescaleSupport.LogCompressionActivity(new[] { unknown }, DateTime.UtcNow, logger);
        Assert.Contains("Warning:", logger.Joined, StringComparison.Ordinal);
        Assert.Contains("ALSO starts on", logger.Joined, StringComparison.Ordinal);
    }

    /// <summary>Every percentage the rendering states, as numbers — the figure a reader actually scans.</summary>
    private static double[] Percentages(string rendered) =>
        Regex.Matches(rendered, @"([0-9]+(?:\.[0-9]+)?)%")
            .Select(match => double.Parse(match.Groups[1].Value, CultureInfo.InvariantCulture))
            .ToArray();

    private static CompressionActivity Reading(
        string hypertable, int startMinute, double seconds, int? nextStartMinute = null,
        bool? jobOnFixedSchedule = null, int nextStartSecond = 0) =>
        new(
            hypertable,
            "Scheduled",
            new DateTime(2026, 9, 8, 0, startMinute, 0, DateTimeKind.Utc),
            TimeSpan.FromSeconds(seconds),
            0L,
            NextStartUtc: nextStartMinute is int next
                ? new DateTime(2026, 9, 8, 0, next, nextStartSecond, DateTimeKind.Utc)
                : null,
            JobOnFixedSchedule: jobOnFixedSchedule);
}
