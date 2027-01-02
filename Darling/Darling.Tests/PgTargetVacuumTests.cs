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
using System.Text.RegularExpressions;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The vacuum family of the PostgreSQL-target analysis pass (#3542 lane 4): <c>PG_AUTOVACUUM_BACKLOG</c>,
/// <c>PG_WRAPAROUND_TREND</c>, <c>PG_XMIN_HOLD</c> — scoring, amplifiers, chain and advice, ungated. The live
/// half (the collector's reads against a planted store, driven through the real <c>analyze_server</c>) is
/// <c>PgTargetVacuumLiveTests</c>.
///
/// <para><b>The D9 pin.</b> The wraparound and xmin bars are ONE definition (<see cref="PostgresOutagePredictorThresholds"/>)
/// that both the alert evaluator and the analysis scorer reference. Two pins hold it: a value pin that every
/// evaluator alias equals its shared symbol, and a SOURCE pin that neither <c>PostgresAlertEvaluator.cs</c>
/// nor <c>PgTargetScorer.Vacuum.cs</c> carries any of the literals in code — the aliasing is only worth
/// having if a future edit cannot quietly reintroduce a second copy of 0.745. A third pin walks a grid of
/// (age, setting, keeping-up) through BOTH graders and asserts the verdicts agree, so the two walks cannot
/// drift even if the constants stay shared.</para>
/// </summary>
public sealed class PgTargetVacuumTests
{
    /* ── D9: shared constants ── */

    [Fact]
    public void TheEvaluatorsOutagePredictorConstants_AreAliasesOfTheSharedDefinitions()
    {
        Assert.Equal(PostgresOutagePredictorThresholds.WraparoundWarningFractionOfFreezeMaxAge, PostgresAlertEvaluator.WraparoundWarningFractionOfFreezeMaxAge);
        Assert.Equal(PostgresOutagePredictorThresholds.WraparoundWarningSustainedMinutes, PostgresAlertEvaluator.WraparoundWarningSustainedMinutes);
        Assert.Equal(PostgresOutagePredictorThresholds.WraparoundCriticalMultipleOfFreezeMaxAge, PostgresAlertEvaluator.WraparoundCriticalMultipleOfFreezeMaxAge);
        Assert.Equal(PostgresOutagePredictorThresholds.WraparoundCeiling, PostgresAlertEvaluator.WraparoundCeiling);
        Assert.Equal(PostgresOutagePredictorThresholds.WraparoundCriticalFractionOfCeiling, PostgresAlertEvaluator.WraparoundCriticalFractionOfCeiling);
        Assert.Equal(PostgresOutagePredictorThresholds.WraparoundWarningFractionOfCeiling, PostgresAlertEvaluator.WraparoundWarningFractionOfCeiling);
        Assert.Equal(PostgresOutagePredictorThresholds.XminAgeWarningThreshold, PostgresAlertEvaluator.XminAgeWarningThreshold);
        Assert.Equal(PostgresOutagePredictorThresholds.XminPersistenceFraction, PostgresAlertEvaluator.XminPersistenceFraction);
        Assert.Equal(PostgresOutagePredictorThresholds.XminMinimumObservations, PostgresAlertEvaluator.XminMinimumObservations);
        Assert.Equal(PostgresOutagePredictorThresholds.SlotRetainedWalWarningBytes, PostgresAlertEvaluator.SlotRetainedWalWarningBytes);
    }

    /// <summary>
    /// The two graders walk the same four arms in the same order. Every point on the grid — below the setting,
    /// at it with and without recovery, between the relative arms, past 2×, past half the ceiling on a cluster
    /// tuned so the relative arms sit beyond it, past <c>vacuum_failsafe_age</c> — yields the same verdict:
    /// the evaluator's null ↔ 0, Warning ↔ [0.5, 1), Critical ↔ 1.0. XID only (MultiXact setting 0 = not
    /// judgeable), because <see cref="PgTargetScorer.GradeWraparoundCounter"/> grades one counter and the
    /// evaluator's per-counter Grade is private — the public entry is how it is reached.
    /// </summary>
    [Theory]
    [InlineData(150_000_000L, 200_000_000L, true)]
    [InlineData(150_000_000L, 200_000_000L, false)]
    [InlineData(200_000_000L, 200_000_000L, true)]
    [InlineData(200_000_000L, 200_000_000L, false)]
    [InlineData(300_000_000L, 200_000_000L, true)]
    [InlineData(300_000_000L, 200_000_000L, false)]
    [InlineData(399_999_999L, 200_000_000L, false)]
    [InlineData(400_000_000L, 200_000_000L, true)]
    [InlineData(1_000_000_000L, 200_000_000L, true)]
    [InlineData(1_100_000_000L, 1_900_000_000L, true)]
    [InlineData(1_500_000_000L, 1_900_000_000L, true)]
    [InlineData(1_600_000_000L, 1_900_000_000L, true)]
    [InlineData(1_700_000_000L, 2_000_000_000L, true)]
    [InlineData(1L, 0L, false)]
    public void TheScorersWraparoundGrade_AgreesWithTheAlertEvaluatorsVerdict(long age, long setting, bool keepingUp)
    {
        /* keeping up = latest below the window peak (PostgresAlertInfo.XidFreezingIsKeepingUp). */
        var peak = keepingUp ? age + 1 : age;
        var newest = new DateTime(2026, 11, 30, 12, 0, 0, DateTimeKind.Utc);
        var alert = PostgresAlertEvaluator.EvaluateWraparound(
            new PostgresWraparoundAlertInfo(
                "appdb", age, MultiXactAge: 0, setting, AutovacuumMultixactFreezeMaxAge: 0, WindowPeakXidAge: peak,
                NewestSampleUtc: newest, XidOverLineSinceUtc: newest.AddMinutes(-SustainedRunMinutes)));

        var (severity, arm) = PgTargetScorer.GradeWraparoundCounter(age, setting, keepingUp, SustainedRunMinutes);

        if (alert is null)
        {
            Assert.Equal(0.0, severity);
            Assert.Equal(0, arm);
        }
        else if (alert.Severity == AlertSeverityLevel.Critical)
        {
            Assert.Equal(1.0, severity);
            Assert.True(arm is 3 or 4, $"arm {arm}");
        }
        else
        {
            Assert.Equal(AlertSeverityLevel.Warning, alert.Severity);
            Assert.True(severity >= 0.5 && severity < 1.0, $"severity {severity}");
            Assert.True(arm is 1 or 2, $"arm {arm}");
        }
    }

    [Fact]
    public void TheWarningRamp_OrdersTwoWarningDatabasesTheWayTheAlertMessageReadsThem()
    {
        var (nearer, _) = PgTargetScorer.GradeWraparoundCounter(390_000_000, 200_000_000, freezingIsKeepingUp: false, SustainedRunMinutes);
        var (justOver, _) = PgTargetScorer.GradeWraparoundCounter(201_000_000, 200_000_000, freezingIsKeepingUp: false, SustainedRunMinutes);
        Assert.True(nearer > justOver);
        Assert.Equal(0.5, PgTargetScorer.GradeWraparoundCounter(200_000_000, 200_000_000, false, SustainedRunMinutes).Severity, precision: 9);
    }

    /* ── PG_AUTOVACUUM_BACKLOG: the persistence gate and the engine-defined ratio ── */

    [Theory]
    [InlineData(2, 5.0, 0.0)]
    [InlineData(3, 1.0, 0.5)]
    [InlineData(3, 5.5, 0.75)]
    [InlineData(4, 10.0, 1.0)]
    [InlineData(5, 40.0, 1.0)]
    public void TheBacklogBase_IsZeroUnderThePersistenceGate_AndRampsFromTheEnginesOwnLine(int trailing, double ratio, double expected)
    {
        var fact = Backlog(ratio, trailing);
        Assert.Equal(expected, PgTargetScorer.ScoreBase(fact), precision: 9);
        Assert.Equal(3, PgTargetScorer.BacklogPersistenceSamples);
        /* The persistence gate and the critical multiple are fleet-measured (#3691, 2026-09-19); the concerning
           line is the engine's own — so a graded fact says every bar that decided is measured or engine-defined. */
        if (expected > 0)
            Assert.Equal(1, fact.Metadata["threshold_lineage"]);
    }

    [Fact]
    public void TheBacklogAmplifiers_ReadTheSlopeTheRunCountTheReloptionAndTheHold()
    {
        var losing = Backlog(5.0, 4, (PgTargetScorer.BacklogSlopePerHourKey, 1083), (PgTargetScorer.BacklogAutovacuumRunsKey, 2));
        var idle = Backlog(5.0, 4, (PgTargetScorer.BacklogSlopePerHourKey, 1083), (PgTargetScorer.BacklogAutovacuumRunsKey, 0));
        var disabled = Backlog(20.0, 5, (PgTargetScorer.BacklogTableAutovacuumDisabledKey, 1));

        new FactScorer().ScoreAll([losing]);
        new FactScorer().ScoreAll([idle]);
        new FactScorer().ScoreAll([disabled]);

        Assert.Contains(losing.AmplifierResults, a => a.Matched && a.Description.Contains("running and losing", StringComparison.Ordinal));
        Assert.DoesNotContain(idle.AmplifierResults, a => a.Matched && a.Description.Contains("running and losing", StringComparison.Ordinal));
        Assert.Contains(disabled.AmplifierResults, a => a.Matched && a.Description.Contains("autovacuum_enabled is OFF", StringComparison.Ordinal));
        Assert.True(disabled.Severity > disabled.BaseSeverity);

        var withHold = Backlog(5.0, 4);
        var hold = Xmin(60_000_000, held: 31, total: 41);
        new FactScorer().ScoreAll([withHold, hold]);
        Assert.Contains(withHold.AmplifierResults, a => a.Matched && a.Description.Contains("PG_XMIN_HOLD co-fired", StringComparison.Ordinal));
        Assert.Contains(hold.AmplifierResults, a => a.Matched && a.Description.Contains("PG_AUTOVACUUM_BACKLOG co-fired", StringComparison.Ordinal));
    }

    /* ── PG_XMIN_HOLD: the HORIZON's persistence, on the shared bars (#3691 step 40) ── */

    /// <summary>
    /// The grading pins of v1 (#3674), unchanged in value and in expectation — with a single persistent holder
    /// the horizon's run IS that holder's win count, so the shift from identity to age cannot move this path.
    /// That is the byte-identity claim, executed rather than asserted in prose.
    /// </summary>
    [Theory]
    [InlineData(60_000_000L, 31, 41, 0.5)]   /* majority over ≥ 5 captures, at the bar: the alert's Warning */
    [InlineData(60_000_000L, 20, 41, 0.0)]   /* under the majority: transient */
    [InlineData(60_000_000L, 3, 4, 0.0)]     /* 75% of four observations: under the floor (#3537's false fire) */
    [InlineData(49_999_999L, 31, 41, 0.0)]   /* under the age bar */
    [InlineData(60_000_000L, 0, 0, 0.0)]     /* no observations */
    public void TheXminBase_IsTheHorizonsPersistenceArm(long age, int held, int total, double expected)
    {
        var fact = Xmin(age, held, total);
        Assert.Equal(expected, PgTargetScorer.ScoreBase(fact), precision: 9);
        Assert.Equal(expected > 0 ? 1 : 0, fact.Metadata[PgTargetScorer.XminPersistenceArmKey]);
    }

    /// <summary>
    /// The defect #3691 step 40 names: the lane-36 stock storm, five equally-old transactions alternating as
    /// the capture's winner on a horizon that never came back. v1's identity arm saw each identity win once
    /// and graded 0; the horizon arm grades it as held, and grades it IDENTICALLY to the one-holder shape —
    /// attribution does not touch the score.
    /// </summary>
    [Fact]
    public void FiveAlternatingHolders_OnAPinnedHorizon_GradeAsHeld_AndIdenticallyToOneHolder()
    {
        /* Lane 36's shape at the shared bar's scale: pinned for 24 of 25 captures, five holders taking turns. */
        var pinned = XminAlternating(60_000_000, held: 24, total: 25, holders: 5);
        var single = Xmin(60_000_000, held: 24, total: 25);

        Assert.Equal(0.5, PgTargetScorer.ScoreBase(pinned), precision: 9);
        Assert.Equal(PgTargetScorer.ScoreBase(single), PgTargetScorer.ScoreBase(pinned), precision: 9);
        Assert.Equal(1, pinned.Metadata[PgTargetScorer.XminPersistenceArmKey]);
        Assert.Equal(5, pinned.Metadata[PgTargetScorer.XminDistinctHoldersKey]);
        Assert.Equal(0, pinned.Metadata[PgTargetScorer.XminHolderAttributedKey]);

        /* The ramp, too: attribution is invisible to it. */
        var rampedAlternating = XminAlternating(125_000_000, held: 24, total: 25, holders: 5);
        rampedAlternating.Metadata[PgTargetScorer.XminHorizonFloorAgeKey] = 125_000_000;
        rampedAlternating.Metadata[PgTargetScorer.XminFreezeMaxAgeKey] = 200_000_000;
        Assert.Equal(0.75, PgTargetScorer.ScoreBase(rampedAlternating), precision: 9);
    }

    /// <summary>
    /// The graded age is the run's FLOOR, not its peak: a horizon that touched 4 M for one capture of a run
    /// otherwise below the bar is not a pinned horizon, and a run whose floor is at the bar is.
    /// </summary>
    [Fact]
    public void TheGradedAge_IsTheRunsFloor_NotItsPeak()
    {
        var spike = Xmin(300_000_000, held: 31, total: 41,
            (PgTargetScorer.XminHorizonFloorAgeKey, 10_000_000),
            (PgTargetScorer.XminHorizonRunPeakAgeKey, 300_000_000));
        Assert.Equal(0.0, PgTargetScorer.ScoreBase(spike), precision: 9);

        var floored = Xmin(300_000_000, held: 31, total: 41,
            (PgTargetScorer.XminHorizonFloorAgeKey, 50_000_000),
            (PgTargetScorer.XminHorizonRunPeakAgeKey, 300_000_000));
        Assert.Equal(0.5, PgTargetScorer.ScoreBase(floored), precision: 9);
    }

    /// <summary>
    /// Attribution's two questions and the dominance line between them: one holder at or over the share is
    /// named and its kind keys the consumers that read a kind (the idle-in-transaction leaf, the slot-xmin
    /// amplifier, the remedy arms); a run split across KINDS names nobody and leaves
    /// <c>holder_source</c> at "unknown", which is what closes those edges.
    /// </summary>
    [Fact]
    public void Dominance_AttributesTheHolder_AndSourceAlternationClosesTheKindKeyedConsumers()
    {
        var dominated = XminAlternating(60_000_000, held: 20, total: 25, holders: 2);   /* 10 of 20 = the share */
        Assert.Equal(0.5, dominated.Metadata[PgTargetScorer.XminModalHolderShareKey], precision: 9);
        Assert.Equal(PgTargetAdvice.HolderSourceCode("session"), dominated.Metadata[PgTargetScorer.XminHolderSourceKey]);

        var mixed = XminAlternating(60_000_000, held: 24, total: 25, holders: 5, backendShare: 0.4, slotShare: 0.35);
        Assert.Equal(PgTargetAdvice.HolderSourceCode(null), mixed.Metadata[PgTargetScorer.XminHolderSourceKey]);
        Assert.Equal("unknown", PgTargetAdvice.HolderSourceName(mixed.Metadata[PgTargetScorer.XminHolderSourceKey]));

        /* Graded all the same — the horizon was pinned either way. */
        Assert.Equal(0.5, PgTargetScorer.ScoreBase(mixed), precision: 9);
    }

    /// <summary>The four kind shares partition the held run, so they sum to 1 over any run the collector wrote.</summary>
    [Fact]
    public void TheWinnerSourceShares_SumToOne_OverAHeldRun()
    {
        foreach (var fact in new[]
        {
            Xmin(60_000_000, 31, 41),
            XminAlternating(60_000_000, held: 24, total: 25, holders: 5),
            XminAlternating(60_000_000, held: 24, total: 25, holders: 5, backendShare: 0.5, slotShare: 0.5),
            XminAlternating(60_000_000, held: 24, total: 25, holders: 4, backendShare: 0.25, slotShare: 0.75),
        })
        {
            var sum = fact.Metadata[PgTargetScorer.XminWinnerBackendShareKey]
                + fact.Metadata[PgTargetScorer.XminWinnerSlotShareKey]
                + fact.Metadata[PgTargetScorer.XminWinnerStandbyShareKey]
                + fact.Metadata[PgTargetScorer.XminWinnerPreparedShareKey];
            Assert.Equal(1.0, sum, precision: 9);
        }
    }

    [Fact]
    public void TheXminRamp_TopsOutAtTheServersOwnFreezeMaxAge_AndStaysFlatWithoutOne()
    {
        var flat = Xmin(150_000_000, 31, 41);
        Assert.Equal(0.5, PgTargetScorer.ScoreBase(flat), precision: 9);

        var halfway = Xmin(125_000_000, 31, 41, (PgTargetScorer.XminFreezeMaxAgeKey, 200_000_000));
        Assert.Equal(0.75, PgTargetScorer.ScoreBase(halfway), precision: 9);

        var atFreeze = Xmin(200_000_000, 31, 41, (PgTargetScorer.XminFreezeMaxAgeKey, 200_000_000));
        Assert.Equal(1.0, PgTargetScorer.ScoreBase(atFreeze), precision: 9);

        /* A setting at or under the warning bar cannot be a top — flat, not a division by a tiny span. */
        var degenerate = Xmin(60_000_000, 31, 41, (PgTargetScorer.XminFreezeMaxAgeKey, 40_000_000));
        Assert.Equal(0.5, PgTargetScorer.ScoreBase(degenerate), precision: 9);
    }

    [Theory]
    [InlineData("session", 1)]
    [InlineData("replication_slot", 2)]
    [InlineData("replication_slot_catalog", 3)]
    [InlineData("standby_feedback", 4)]
    [InlineData("prepared_transaction", 5)]
    [InlineData("Session", 1)]
    [InlineData("something_new", 0)]
    [InlineData(null, 0)]
    public void TheHolderSourceEncoding_RoundTrips(string? source, int code)
    {
        Assert.Equal(code, PgTargetAdvice.HolderSourceCode(source));
        Assert.Equal(code == 0 ? "unknown" : source!.ToLowerInvariant(), PgTargetAdvice.HolderSourceName(code));
        Assert.Equal("unknown", PgTargetAdvice.HolderSourceName(99));
    }

    /* ── the chain: one incident when all three fire ── */

    /// <summary>
    /// The mesh, walked by the engine: the highest amplified severity roots, and the walk reaches both others.
    /// Arranged so the wraparound leads (0.55 × (1 + 0.5 hold + 0.3 backlog) = 0.99) over the backlog (0.72 ×
    /// 1.3 = 0.94) over the hold (0.5 × 1.8 = 0.90) — the canonical symptom-first order. The live e2e arranges
    /// the backlog to lead instead and pins THAT order, so both facts about the mesh are held: one story, and
    /// a path order that follows severity.
    /// </summary>
    [Fact]
    public void AllThreeFacts_WalkOneStory_AndTheWalkFollowsSeverity()
    {
        var wraparound = Wraparound(220_000_000, 200_000_000, keepingUp: false);
        var backlog = Backlog(5.0, 4);
        var hold = Xmin(60_000_000, 31, 41);
        var facts = new List<Fact> { wraparound, backlog, hold };
        new FactScorer().ScoreAll(facts);
        Assert.All(facts, f => Assert.True(f.Severity >= 0.5, $"{f.Key} {f.Severity}"));
        Assert.Equal(0.99, wraparound.Severity, precision: 6);
        Assert.True(wraparound.Severity > backlog.Severity && backlog.Severity > hold.Severity);

        var stories = new InferenceEngine(new PgTargetRelationshipGraph()).BuildStories(facts);

        var story = Assert.Single(stories);
        Assert.Equal(PgTargetFactKeys.WraparoundTrend, story.RootFactKey);
        Assert.Equal(
            new[] { PgTargetFactKeys.WraparoundTrend, PgTargetFactKeys.AutovacuumBacklog, PgTargetFactKeys.XminHold },
            story.Path);
    }

    /// <summary>
    /// The failure the mesh exists to prevent, kept as a pin: when the HOLD leads (a backlog with a rising
    /// slope lifts it, and nothing lifts the wraparound), a one-directional chain rooted at the wraparound
    /// would leave the hold a story of its own. Here the hold roots and still walks the other two.
    /// </summary>
    [Fact]
    public void WhenTheHoldLeads_ItRootsTheOneStory_AndStillReachesTheOtherTwo()
    {
        var wraparound = Wraparound(200_000_000, 200_000_000, keepingUp: false);   /* exactly at the bar: 0.5 */
        var backlog = Backlog(1.0, 3);                                             /* exactly at its line: 0.5 */
        var hold = Xmin(190_000_000, 31, 41, (PgTargetScorer.XminFreezeMaxAgeKey, 200_000_000));
        var facts = new List<Fact> { wraparound, backlog, hold };
        new FactScorer().ScoreAll(facts);
        Assert.True(hold.Severity > wraparound.Severity && hold.Severity > backlog.Severity, $"{hold.Severity} {wraparound.Severity} {backlog.Severity}");

        var story = Assert.Single(new InferenceEngine(new PgTargetRelationshipGraph()).BuildStories(facts));
        Assert.Equal(PgTargetFactKeys.XminHold, story.RootFactKey);
        Assert.Equal(3, story.Path.Count);
        Assert.Contains(PgTargetFactKeys.WraparoundTrend, story.Path);
        Assert.Contains(PgTargetFactKeys.AutovacuumBacklog, story.Path);
    }

    [Fact]
    public void WithoutABacklog_TheWraparoundStillReachesTheHold_AndABacklogAloneRootsItsOwnStory()
    {
        var wraparound = Wraparound(220_000_000, 200_000_000, keepingUp: false);
        var hold = Xmin(60_000_000, 31, 41);
        var two = new List<Fact> { wraparound, hold };
        new FactScorer().ScoreAll(two);
        var story = Assert.Single(new InferenceEngine(new PgTargetRelationshipGraph()).BuildStories(two));
        Assert.Equal(new[] { PgTargetFactKeys.WraparoundTrend, PgTargetFactKeys.XminHold }, story.Path);

        var alone = new List<Fact> { Backlog(5.0, 4) };
        new FactScorer().ScoreAll(alone);
        var solo = Assert.Single(new InferenceEngine(new PgTargetRelationshipGraph()).BuildStories(alone));
        Assert.Equal(new[] { PgTargetFactKeys.AutovacuumBacklog }, solo.Path);
    }

    [Fact]
    public void AHealthySawtoothAndATransientHolder_ScoreZero_AndBuildNoStory()
    {
        var facts = new List<Fact>
        {
            Wraparound(150_000_000, 200_000_000, keepingUp: true),
            Xmin(60_000_000, held: 2, total: 41),
        };
        new FactScorer().ScoreAll(facts);
        Assert.All(facts, f => Assert.Equal(0.0, f.Severity));
        var stories = new InferenceEngine(new PgTargetRelationshipGraph()).BuildStories(facts);
        Assert.Equal("server_health", Assert.Single(stories).RootFactKey);
    }

    /* ── advice: value-stated, counter-objective, never "disable autovacuum", holder named per source ── */

    /// <summary>#3691 lane 43 (M3): the backlog read returns three rows now, so the card NAMES the next two
    /// backlogged tables (with each one's own ratio, run span and slope) where it used only to count them. The
    /// population sentence keeps its own count and its own pointer to <c>get_pg_autovacuum_health</c>, because the gate's
    /// population can exceed the three rows the read returns.</summary>
    [Fact]
    public void TheBacklogAdvice_StatesTheTablesOwnNumbers_TheSlope_TheRunCount_AndNamesTheNextTwoTables_AndNeverSuggestsSwitchingAutovacuumOff()
    {
        var fact = Backlog(5.0, 4,
            (PgTargetScorer.BacklogDeadTuplesKey, 5250), (PgTargetScorer.BacklogVacuumThresholdKey, 1050),
            (PgTargetScorer.BacklogLiveTuplesKey, 10_000), (PgTargetScorer.BacklogHoursKey, 3),
            (PgTargetScorer.BacklogSlopePerHourKey, 1083.3), (PgTargetScorer.BacklogSlopeComputableKey, 1),
            (PgTargetScorer.BacklogAutovacuumRunsKey, 2), (PgTargetScorer.BacklogRunsComputableKey, 1),
            (PgTargetScorer.BacklogTablesKey, 3), (PgTargetScorer.BacklogHoursSinceLastAutovacuumKey, 0.33));
        fact.ObjectName = "public.hot";
        fact.DatabaseName = "appdb";
        /* The collector's shape: [0] IS the subject (same name, same ratio), then the read's next two rows. */
        RankBacklog(fact, "public.hot", 5.0, hours: 3, slope: 1083.3);
        RankBacklog(fact, "public.orders", 3.1, hours: 5, slope: 400);
        RankBacklog(fact, "sales.ledger", 1.4, hours: 2, slope: null);
        new FactScorer().ScoreAll([fact]);

        var advice = FactAdvice.Compose(PgTargetFactKeys.AutovacuumBacklog, Lookup(fact))!;

        Assert.Contains("public.hot in appdb", advice.Headline, StringComparison.Ordinal);
        Assert.Contains("5,250 dead tuples, 5× its own autovacuum trigger line, for 4 consecutive samples", advice.Headline, StringComparison.Ordinal);
        Assert.Contains("trigger line of 1,050", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains("rose at 1,083 per hour", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains("autovacuum ran on the table 2 times", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains("running and LOSING", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains(
            "The table has been past its line for 4 consecutive samples spanning 3 h; and two more: public.orders (3.1× for 5 hours, 400/h and rising), sales.ledger (1.4× for 2 hours). ",
            advice.Investigation,
            StringComparison.Ordinal);
        Assert.Contains("2 other tables are persistently past their line", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains("ALTER TABLE public.hot SET (autovacuum_vacuum_cost_delay = 0)", advice.Remediation, StringComparison.Ordinal);
        Assert.Contains("ALTER TABLE public.hot SET (autovacuum_vacuum_scale_factor = 0.05)", advice.Remediation, StringComparison.Ordinal);
        Assert.Contains("Counter-objective", advice.Remediation, StringComparison.Ordinal);
        Assert.Contains("Never switch autovacuum off", advice.Remediation, StringComparison.Ordinal);
        AssertNeverDisablesAutovacuum(advice);
        Assert.Null(advice.RemediationTsql);
    }

    /// <summary>#12135 review: the suggested scale factor is half of the table's own factor worked out from the line
    /// less its fixed base, and a small table whose line is mostly that base gets no scale-factor sentence. The old
    /// <c>threshold / live / 2</c> suggested 0.183 at 300 rows (the real factor is 0.2) and 0.103 at 10,000.
    /// #12154: the server's own <c>autovacuum_vacuum_threshold</c> replaces the 50-row default. The last row is a line of
    /// 1,500 that the default base would halve to 0.073 and a server base of 500 leaves alone, so an arm that reads the
    /// wrong key fails. The backlog card and the disabled-table card carry the same sentence, so both are held to it.</summary>
    [Theory]
    [InlineData(300, 110, null, null)]
    [InlineData(500, 150, null, null)]
    [InlineData(10_000, 2_050, null, "0.1")]
    [InlineData(10_000, 1_500, 500.0, null)]
    public void TheBacklogAdvice_SuggestsHalfTheRealScaleFactor_AndNothingWhenTheBaseIsMostOfTheLine(long live, long threshold, double? serverBase, string? expected)
    {
        var fact = Backlog(5.0, 4,
            (PgTargetScorer.BacklogDeadTuplesKey, threshold * 5), (PgTargetScorer.BacklogVacuumThresholdKey, threshold),
            (PgTargetScorer.BacklogLiveTuplesKey, live), (PgTargetScorer.BacklogHoursKey, 3),
            (PgTargetScorer.BacklogAutovacuumRunsKey, 2), (PgTargetScorer.BacklogRunsComputableKey, 1));
        fact.ObjectName = "public.hot";
        var disabled = Disabled(5.0, 4, hours: 3,
            (PgTargetScorer.BacklogDeadTuplesKey, threshold * 5), (PgTargetScorer.BacklogVacuumThresholdKey, threshold),
            (PgTargetScorer.BacklogLiveTuplesKey, live));
        if (serverBase is { } configured)
        {
            fact.Metadata[PgTargetScorer.AutovacuumVacuumBaseKey] = configured;
            disabled.Metadata[PgTargetScorer.AutovacuumVacuumBaseKey] = configured;
        }

        new FactScorer().ScoreAll([fact]);
        new FactScorer().ScoreAll([disabled]);

        var backlogRemediation = FactAdvice.Compose(PgTargetFactKeys.AutovacuumBacklog, Lookup(fact))!.Remediation;
        var disabledRemediation = FactAdvice.Compose(PgTargetFactKeys.ConfigAutovacuumDisabled, Lookup(disabled))!.Remediation;

        foreach (var remediation in new[] { backlogRemediation, disabledRemediation })
        {
            if (expected is null)
                Assert.DoesNotContain("autovacuum_vacuum_scale_factor =", remediation, StringComparison.Ordinal);
            else
                Assert.Contains($"autovacuum_vacuum_scale_factor = {expected});", remediation, StringComparison.Ordinal);
        }
    }

    /// <summary>The insert arm's base is 1,000 rows, so 10,000 rows (line 3,000) gets no sentence and 100,000 rows
    /// (line 21,000) is halved from 0.2 to 0.1 (the old code said 0.105). #12154: the last row is a line of 1,500 that the
    /// default base swallows and a server <c>autovacuum_vacuum_insert_threshold</c> of 100 halves from 0.14 to 0.07.</summary>
    [Theory]
    [InlineData(10_000, 3_000, null, null)]
    [InlineData(100_000, 21_000, null, "0.1")]
    [InlineData(10_000, 1_500, 100.0, "0.07")]
    public void TheBacklogAdvice_InsertArm_SuggestsHalfTheRealInsertScaleFactor(long live, long insertThreshold, double? serverBase, string? expected)
    {
        var fact = Backlog(2.38, 3,
            (PgTargetScorer.BacklogArmIsInsertKey, 1), (PgTargetScorer.BacklogInsertsSinceVacuumKey, insertThreshold * 2),
            (PgTargetScorer.BacklogInsertThresholdKey, insertThreshold), (PgTargetScorer.BacklogLiveTuplesKey, live),
            (PgTargetScorer.BacklogSlopeComputableKey, 0), (PgTargetScorer.BacklogRunsComputableKey, 0));
        fact.ObjectName = "public.appendonly";
        if (serverBase is { } configured)
            fact.Metadata[PgTargetScorer.AutovacuumInsertBaseKey] = configured;

        var advice = FactAdvice.Compose(PgTargetFactKeys.AutovacuumBacklog, Lookup(fact))!;

        if (expected is null)
            Assert.DoesNotContain("autovacuum_vacuum_insert_scale_factor =", advice.Remediation, StringComparison.Ordinal);
        else
            Assert.Contains($"autovacuum_vacuum_insert_scale_factor = {expected});", advice.Remediation, StringComparison.Ordinal);
    }

    /// <summary>A transaction in the same database that held for at least the run and was seen near the window's end is the first
    /// thing to end, and no tuning is offered (#14508). Each row changes one of those conditions, and the tuning stays.</summary>
    [Theory]
    [InlineData("otherdb", 4.0, 300)]
    [InlineData("appdb", 2.0, 300)]
    [InlineData("appdb", 4.0, 3_600)]
    [InlineData("appdb", null, 0)]
    public void TheBacklogAdvice_EndsTheOpenTransactionFirst_OnlyWhenItCanKeepTheRows(string database, double? heldHours, double lastSeenSeconds)
    {
        foreach (var runs in new double[] { 0, 2 })
        {
            var held = BacklogBeside(runs, IdleHolder("appdb", 4, 300));
            Assert.Contains("billing-worker", held.Investigation, StringComparison.Ordinal);
            Assert.Contains("4 h", held.Investigation, StringComparison.Ordinal);
            Assert.DoesNotContain("9 h", held.Investigation, StringComparison.Ordinal);
            /* Confirm that it is the same transaction and that it holds something, then end it. */
            Assert.Contains("backend_xmin", held.Remediation, StringComparison.Ordinal);
            Assert.InRange(held.Remediation.IndexOf("xact_start", StringComparison.Ordinal), 0,
                held.Remediation.IndexOf("pg_terminate_backend", StringComparison.Ordinal));
            Assert.Contains("Never switch autovacuum off", held.Remediation, StringComparison.Ordinal);
            Assert.DoesNotContain("ALTER TABLE", held.Remediation, StringComparison.Ordinal);
            Assert.DoesNotContain("autovacuum_max_workers", held.Remediation, StringComparison.Ordinal);
            AssertNeverDisablesAutovacuum(held);

            var notHeld = BacklogBeside(runs, IdleHolder(database, heldHours, lastSeenSeconds));
            Assert.DoesNotContain("pg_terminate_backend", notHeld.Remediation, StringComparison.Ordinal);
            Assert.Contains("ALTER TABLE", notHeld.Remediation, StringComparison.Ordinal);
        }

        /* A table whose own autovacuum is off still needs it back on. */
        var disabled = BacklogBeside(0, IdleHolder("appdb", 4, 300), (PgTargetScorer.BacklogTableAutovacuumDisabledKey, 1)).Remediation;
        Assert.InRange(disabled.IndexOf("pg_terminate_backend", StringComparison.Ordinal), 0,
            disabled.IndexOf("autovacuum_enabled = true", StringComparison.Ordinal));
    }

    /// <summary>Many finished runs over a count that does not rise point at the horizon before the speed (#14508). Few runs, or a
    /// rising count, keep the tuning alone.</summary>
    [Theory]
    [InlineData(2, 0)]
    [InlineData(119, 500)]
    public void TheBacklogAdvice_LooksForAHolderFirst_WhenManyRunsDidNotLowerTheCount(double runs, double slope)
    {
        var stuck = BacklogBeside(119, null).Remediation;
        Assert.Contains("119", stuck, StringComparison.Ordinal);
        Assert.InRange(stuck.IndexOf("get_pg_xmin_horizon", StringComparison.Ordinal), 0,
            stuck.IndexOf("ALTER TABLE", StringComparison.Ordinal));

        var tuning = BacklogBeside(runs, null, (PgTargetScorer.BacklogSlopePerHourKey, slope)).Remediation;
        Assert.DoesNotContain("get_pg_xmin_horizon", tuning, StringComparison.Ordinal);
        Assert.Contains("ALTER TABLE public.hot SET (autovacuum_vacuum_cost_delay = 0)", tuning, StringComparison.Ordinal);
    }

    /// <summary>A flat backlog of three samples over three hours, scored and composed beside the given session fact.</summary>
    private static AdviceBlock BacklogBeside(double runs, Fact? session, params (string Key, double Value)[] extra)
    {
        var backlog = Backlog(5.0, 3,
            (PgTargetScorer.BacklogDeadTuplesKey, 5250), (PgTargetScorer.BacklogVacuumThresholdKey, 1050),
            (PgTargetScorer.BacklogLiveTuplesKey, 10_000), (PgTargetScorer.BacklogHoursKey, 3),
            (PgTargetScorer.BacklogSlopePerHourKey, 0), (PgTargetScorer.BacklogSlopeComputableKey, 1),
            (PgTargetScorer.BacklogAutovacuumRunsKey, runs), (PgTargetScorer.BacklogRunsComputableKey, 1));
        backlog.ObjectName = "public.hot";
        backlog.DatabaseName = "appdb";
        foreach (var (key, value) in extra) backlog.Metadata[key] = value;
        Fact[] facts = session is null ? [backlog] : [backlog, session];
        new FactScorer().ScoreAll([.. facts]);
        return FactAdvice.Compose(PgTargetFactKeys.AutovacuumBacklog, Lookup(facts))!;
    }

    /// <summary>An identity whose longest transaction is 9 hours and whose horizon age is 200, with its newest hold given apart.</summary>
    private static Fact IdleHolder(string database, double? heldHours, double lastSeenSeconds)
    {
        var fact = new Fact
        {
            Source = PgTargetSources.SessionsSource,
            Key = PgTargetFactKeys.IdleInTransaction,
            Value = 9 * 3_600,
            ServerId = 1,
            DatabaseName = database,
            ObjectName = "billing-worker as billing",
            Metadata =
            {
                [PgTargetScorer.IdleInTransactionDurationMsKey] = 9 * 3_600_000,
                [PgTargetScorer.IdleInTransactionHolderHorizonAgeKey] = 200,
            },
        };
        if (heldHours is { } held)
        {
            fact.Metadata[PgTargetScorer.IdleInTransactionHorizonHoldMsKey] = held * 3_600_000;
            fact.Metadata[PgTargetScorer.IdleInTransactionHorizonHoldLastSeenAgeKey] = lastSeenSeconds;
        }

        return fact;
    }

    /// <summary>A fact that carries <c>autovacuum_vacuum_max_threshold</c> comes from PostgreSQL 18, where the stored line is not
    /// base + scale x rows: the insert arm gets a fixed line at half, and a dead row line at the cap gets half the cap (#12636).</summary>
    [Fact]
    public void TheAutovacuumAdvice_OnVersion18_GivesAFixedInsertLine_AndLowersTheCapWhenTheLineIsTheCap()
    {
        const double cap = 100_000_000;

        /* Mostly frozen: a line of 3,000 on 100,000 rows says nothing about the scale factor. -1 (cap off) is still version 18. */
        var insert = Backlog(2.38, 3,
            (PgTargetScorer.BacklogArmIsInsertKey, 1), (PgTargetScorer.BacklogInsertsSinceVacuumKey, 7_000),
            (PgTargetScorer.BacklogInsertThresholdKey, 3_000), (PgTargetScorer.BacklogLiveTuplesKey, 100_000),
            (PgTargetScorer.AutovacuumVacuumMaxKey, -1));
        insert.ObjectName = "public.appendonly";
        var fixedLine = FactAdvice.Compose(PgTargetFactKeys.AutovacuumBacklog, Lookup(insert))!.Remediation;
        Assert.Contains("SET (autovacuum_vacuum_insert_scale_factor = 0, autovacuum_vacuum_insert_threshold = 1500);", fixedLine, StringComparison.Ordinal);

        (string, double)[] atTheCap =
        [
            (PgTargetScorer.BacklogDeadTuplesKey, cap * 2), (PgTargetScorer.BacklogVacuumThresholdKey, cap),
            (PgTargetScorer.BacklogLiveTuplesKey, 900_000_000), (PgTargetScorer.AutovacuumVacuumMaxKey, cap),
            (PgTargetScorer.BacklogAutovacuumRunsKey, 2), (PgTargetScorer.BacklogRunsComputableKey, 1),
        ];
        var backlog = Backlog(2.0, 4, atTheCap);
        var disabled = Disabled(2.0, 4, hours: 3, atTheCap);
        new FactScorer().ScoreAll([backlog]);
        new FactScorer().ScoreAll([disabled]);
        foreach (var (key, fact) in new[] { (PgTargetFactKeys.AutovacuumBacklog, backlog), (PgTargetFactKeys.ConfigAutovacuumDisabled, disabled) })
        {
            var remediation = FactAdvice.Compose(key, Lookup(fact))!.Remediation;
            Assert.Contains("SET (autovacuum_vacuum_max_threshold = 50000000);", remediation, StringComparison.Ordinal);
            Assert.DoesNotContain("autovacuum_vacuum_scale_factor =", remediation, StringComparison.Ordinal);
        }

        /* A table autovacuum did not reach (#12680): the lever is the cap when the line is the cap, else the scale factor as before. */
        string NotReached(double serverCap)
        {
            var missed = Backlog(2.0, 4,
                (PgTargetScorer.BacklogDeadTuplesKey, cap * 2), (PgTargetScorer.BacklogVacuumThresholdKey, cap),
                (PgTargetScorer.BacklogLiveTuplesKey, 900_000_000), (PgTargetScorer.AutovacuumVacuumMaxKey, serverCap),
                (PgTargetScorer.BacklogAutovacuumRunsKey, 0), (PgTargetScorer.BacklogRunsComputableKey, 1));
            new FactScorer().ScoreAll([missed]);
            return FactAdvice.Compose(PgTargetFactKeys.AutovacuumBacklog, Lookup(missed))!.Remediation;
        }

        var atCap = NotReached(cap);
        Assert.Contains("SET (autovacuum_vacuum_max_threshold = 50000000);", atCap, StringComparison.Ordinal);
        Assert.DoesNotContain("autovacuum_vacuum_scale_factor", atCap, StringComparison.Ordinal);
        var belowCap = NotReached(cap * 2);
        Assert.Contains("SET (autovacuum_vacuum_scale_factor = …)", belowCap, StringComparison.Ordinal);
        Assert.DoesNotContain("SET (autovacuum_vacuum_max_threshold", belowCap, StringComparison.Ordinal);
    }

    /// <summary>A table's own cap is not stored, so on PostgreSQL 18 the scale factor advice for a line that is not the server cap names it (#12680).</summary>
    [Fact]
    public void TheScaleFactorAdvice_OnVersion18_NamesTheTablesOwnCap_AndNotBefore()
    {
        foreach (var version18 in new[] { true, false })
        {
            foreach (var runs in new[] { 2, 0 })
            {
                List<(string, double)> figures =
                [
                    (PgTargetScorer.BacklogDeadTuplesKey, 80_000_000), (PgTargetScorer.BacklogVacuumThresholdKey, 40_000_000),
                    (PgTargetScorer.BacklogLiveTuplesKey, 200_000_000),
                    (PgTargetScorer.BacklogAutovacuumRunsKey, runs), (PgTargetScorer.BacklogRunsComputableKey, 1),
                ];
                if (version18)
                    figures.Add((PgTargetScorer.AutovacuumVacuumMaxKey, 100_000_000));
                var backlog = Backlog(2.0, 4, [.. figures]);
                var disabled = Disabled(2.0, 4, hours: 3, [.. figures]);
                new FactScorer().ScoreAll([backlog]);
                new FactScorer().ScoreAll([disabled]);
                foreach (var (key, fact) in new[] { (PgTargetFactKeys.AutovacuumBacklog, backlog), (PgTargetFactKeys.ConfigAutovacuumDisabled, disabled) })
                {
                    var remediation = FactAdvice.Compose(key, Lookup(fact))!.Remediation;
                    Assert.Contains("autovacuum_vacuum_scale_factor", remediation, StringComparison.Ordinal);
                    Assert.Equal(version18, remediation.Contains("its own autovacuum_vacuum_max_threshold", StringComparison.Ordinal));
                }
            }
        }
    }

    [Fact]
    public void TheBacklogAdvice_SaysWhenTheSlopeAndTheRunCountAreNotComputable_AndNamesTheInsertArm()
    {
        var fact = Backlog(2.38, 3,
            (PgTargetScorer.BacklogArmIsInsertKey, 1), (PgTargetScorer.BacklogInsertsSinceVacuumKey, 50_000),
            (PgTargetScorer.BacklogInsertThresholdKey, 21_000), (PgTargetScorer.BacklogLiveTuplesKey, 100_000),
            (PgTargetScorer.BacklogSlopeComputableKey, 0), (PgTargetScorer.BacklogRunsComputableKey, 0));
        fact.ObjectName = "public.appendonly";
        var advice = FactAdvice.Compose(PgTargetFactKeys.AutovacuumBacklog, Lookup(fact))!;

        Assert.Contains("50,000 inserts since its last vacuum, 2.4× its insert-vacuum threshold", advice.Headline, StringComparison.Ordinal);
        Assert.Contains("slope across the run is not computable", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains("statistics reset", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains("never vacuumed is never frozen", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains("autovacuum_vacuum_insert_scale_factor", advice.Remediation, StringComparison.Ordinal);
        AssertNeverDisablesAutovacuum(advice);
    }

    [Fact]
    public void TheWraparoundAdvice_DistinguishesRoutineFromEmergency_AndStatesTimeToWallOrThatItIsNotComputable()
    {
        var routine = Wraparound(220_000_000, 200_000_000, keepingUp: false,
            (PgTargetScorer.WraparoundSlopePerHourKey, 5_000_000), (PgTargetScorer.WraparoundHoursToWallKey, 385.5),
            (PgTargetScorer.WraparoundTimeToWallComputableKey, 1), (PgTargetScorer.WraparoundXidsRemainingKey, 1_927_483_648));
        routine.DatabaseName = "appdb";
        new FactScorer().ScoreAll([routine]);
        var r = FactAdvice.Compose(PgTargetFactKeys.WraparoundTrend, Lookup(routine))!;
        Assert.Contains("XID age 220,000,000 in appdb has reached autovacuum_freeze_max_age (200,000,000) and has not come back down", r.Headline, StringComparison.Ordinal);
        Assert.Contains("ROUTINE crossing", r.Remediation, StringComparison.Ordinal);
        Assert.DoesNotContain("EMERGENCY", r.Headline, StringComparison.Ordinal);
        Assert.Contains("5,000,000 per hour the wall is roughly 16.1 days away", r.Investigation, StringComparison.Ordinal);
        Assert.Contains("Do NOT raise autovacuum_freeze_max_age", r.Remediation, StringComparison.Ordinal);
        Assert.Contains("Never disable autovacuum", r.Remediation, StringComparison.Ordinal);
        AssertNeverDisablesAutovacuum(r);

        var emergency = Wraparound(1_700_000_000, 200_000_000, keepingUp: false,
            (PgTargetScorer.WraparoundSlopePerHourKey, -1000), (PgTargetScorer.WraparoundTimeToWallComputableKey, 0));
        emergency.DatabaseName = "appdb";
        new FactScorer().ScoreAll([emergency]);
        var e = FactAdvice.Compose(PgTargetFactKeys.WraparoundTrend, Lookup(emergency))!;
        Assert.Contains("past vacuum_failsafe_age; EMERGENCY", e.Headline, StringComparison.Ordinal);
        Assert.Contains("EMERGENCY, not routine", e.Remediation, StringComparison.Ordinal);
        Assert.Contains("VACUUM (FREEZE", e.Remediation, StringComparison.Ordinal);
        Assert.Contains("Time-to-wall is not computable: the age fell or held", e.Investigation, StringComparison.Ordinal);
        AssertNeverDisablesAutovacuum(e);

        var multi = Wraparound(220_000_000, 200_000_000, keepingUp: false);
        multi.Metadata[PgTargetScorer.WraparoundCounterIsMultiXactKey] = 1;
        multi.Metadata[PgTargetScorer.WraparoundMultiXactAgeKey] = 900_000_000;
        multi.Metadata[PgTargetScorer.WraparoundMultiXactFreezeMaxAgeKey] = 400_000_000;
        multi.Metadata[PgTargetScorer.WraparoundMultiXactPeakKey] = 900_000_000;
        multi.Metadata[PgTargetScorer.WraparoundArmKey] = 3;
        var m = FactAdvice.Compose(PgTargetFactKeys.WraparoundTrend, Lookup(multi))!;
        Assert.Contains("MultiXact age 900,000,000", m.Headline, StringComparison.Ordinal);
        Assert.Contains("autovacuum_multixact_freeze_max_age", m.Headline, StringComparison.Ordinal);
    }

    /* #4761: the advice for a database the collector stopped reporting. Three grades of the same counter (the
       emergency, the routine crossing, the healthy sawtooth), because each takes its own remediation branch. */
    [Theory]
    [InlineData(1_700_000_000L, false, "1,700,000,000")]
    [InlineData(220_000_000L, false, "220,000,000")]
    [InlineData(90_000_000L, true, "90,000,000")]
    public void TheWraparoundAdvice_ForADatabaseThatStoppedBeingReported_SaysWhenItWasLastSeen_AndPutsItsFiguresInThePastTense(long xidAge, bool keepingUp, string ageText)
    {
        var gone = Wraparound(xidAge, 200_000_000, keepingUp,
            (PgTargetScorer.WraparoundSlopePerHourKey, 5_000_000), (PgTargetScorer.WraparoundHoursToWallKey, 385.5),
            (PgTargetScorer.WraparoundTimeToWallComputableKey, 1), (PgTargetScorer.WraparoundXidsRemainingKey, 1_927_483_648),
            (PgTargetScorer.WraparoundDatabaseGoneKey, 1), (PgTargetScorer.WraparoundMinutesSinceLastSeenKey, 150));
        gone.DatabaseName = "appdb";
        new FactScorer().ScoreAll([gone]);
        var advice = FactAdvice.Compose(PgTargetFactKeys.WraparoundTrend, Lookup(gone))!;

        /* The headline says the database is no longer reported and when it was last seen, in the slot advice's words. */
        Assert.Contains($"age in appdb was {ageText} when last seen 2.5 hours before the window ended", advice.Headline, StringComparison.Ordinal);
        Assert.Contains("no longer reported (dropped?); not graded", advice.Headline, StringComparison.Ordinal);
        Assert.DoesNotContain("EMERGENCY", advice.Headline, StringComparison.Ordinal);

        /* The investigation leads with the gap, and every figure after it is in the past tense. */
        Assert.StartsWith("This database stopped being reported 2.5 hours before the window ended (dropped, or the collector stopped reading it), so these figures are the state it was last seen in", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains($"appdb: XID age was {ageText}", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains("remained before the wall", advice.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("remain before the wall", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains(keepingUp ? "had come DOWN" : "The last reading WAS the window peak", advice.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("has come DOWN", advice.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("IS the window peak", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains("the wall was roughly 16.1 days away at the last reading", advice.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("the wall is roughly", advice.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("The other counter is graded", advice.Investigation, StringComparison.Ordinal);

        /* No VACUUM is recommended for a database that may not exist: the first one comes after the condition. */
        var exists = advice.Remediation.IndexOf("still exists", StringComparison.Ordinal);
        Assert.True(exists >= 0, advice.Remediation);
        var vacuum = advice.Remediation.IndexOf("VACUUM", StringComparison.Ordinal);
        Assert.True(vacuum < 0 || vacuum > exists, advice.Remediation);
        Assert.StartsWith("Confirm the database still exists before acting", advice.Remediation, StringComparison.Ordinal);
        Assert.Contains("if it was dropped there is nothing to vacuum", advice.Remediation, StringComparison.Ordinal);
        AssertNeverDisablesAutovacuum(advice);
    }

    /* #4761: a live database's text is what it was before the fact carried a gone flag. The fact below carries the
       flag at 0 and a last-seen age, and none of it may reach the words. */
    [Fact]
    public void TheWraparoundAdvice_ForALiveDatabase_IsWordForWordTheSameWhenTheGoneFlagIsZero()
    {
        var routine = Wraparound(220_000_000, 200_000_000, keepingUp: false,
            (PgTargetScorer.WraparoundSlopePerHourKey, 5_000_000), (PgTargetScorer.WraparoundHoursToWallKey, 385.5),
            (PgTargetScorer.WraparoundTimeToWallComputableKey, 1), (PgTargetScorer.WraparoundXidsRemainingKey, 1_927_483_648),
            (PgTargetScorer.WraparoundDatabaseGoneKey, 0), (PgTargetScorer.WraparoundMinutesSinceLastSeenKey, 150));
        var emergency = Wraparound(1_700_000_000, 200_000_000, keepingUp: false,
            (PgTargetScorer.WraparoundSlopePerHourKey, -1000), (PgTargetScorer.WraparoundTimeToWallComputableKey, 0),
            (PgTargetScorer.WraparoundXidsRemainingKey, 447_483_648),
            (PgTargetScorer.WraparoundDatabaseGoneKey, 0), (PgTargetScorer.WraparoundMinutesSinceLastSeenKey, 150));
        var healthy = Wraparound(90_000_000, 200_000_000, keepingUp: true,
            (PgTargetScorer.WraparoundSlopePerHourKey, 0), (PgTargetScorer.WraparoundTimeToWallComputableKey, 0),
            (PgTargetScorer.WraparoundXidsRemainingKey, 2_057_483_648),
            (PgTargetScorer.WraparoundDatabaseGoneKey, 0), (PgTargetScorer.WraparoundMinutesSinceLastSeenKey, 150));

        var cases = new (Fact Fact, string Headline, string Investigation, string Remediation)[]
        {
            (routine,
                """XID age 220,000,000 in appdb has reached autovacuum_freeze_max_age (200,000,000) and has not come back down""",
                """appdb: XID age 220,000,000, 110% of its own autovacuum_freeze_max_age (200,000,000) and 10.2% of the 2^31 space; 1,927,483,648 transactions remain before the wall. The latest reading IS the window peak (220,000,000): the counter has never been lower inside the window, so the forced anti-wraparound vacuum is not (yet) winning. At the window's slope of 5,000,000 per hour the wall is roughly 16.1 days away; the estimate is a straight line through the window, and a workload change moves it. The other counter is graded against its own setting separately and rides in the fact's metadata; the two are never collapsed.""",
                """ROUTINE crossing that has not resolved. autovacuum force-started a wraparound-prevention vacuum when the age reached autovacuum_freeze_max_age; confirm it is running (pg_stat_progress_vacuum) and that the age falls at the next collections. If it is running and the age still climbs, the oldest tables are large enough that the forced vacuum cannot outrun the workload: raise autovacuum_vacuum_cost_limit (reload) or run VACUUM (FREEZE) on them by hand off-peak. Counter-objective: more autovacuum I/O. Do NOT raise autovacuum_freeze_max_age to make the crossing go away: it only moves the line closer to the wall. Never disable autovacuum to stop the forced vacuum: it is the only thing between the counter and the wall."""),
            (emergency,
                """XID age 1,700,000,000 in appdb is 79.2% of the wraparound space: past vacuum_failsafe_age; EMERGENCY""",
                """appdb: XID age 1,700,000,000, 850% of its own autovacuum_freeze_max_age (200,000,000) and 79.2% of the 2^31 space; 447,483,648 transactions remain before the wall. The latest reading IS the window peak (1,700,000,000): the counter has never been lower inside the window, so the forced anti-wraparound vacuum is not (yet) winning. Time-to-wall is not computable: the age fell or held across the window, so a straight line never reaches it. The other counter is graded against its own setting separately and rides in the fact's metadata; the two are never collapsed.""",
                """EMERGENCY, not routine. Find the oldest tables in appdb (SELECT relname, age(relfrozenxid) FROM pg_class WHERE relkind IN ('r','m','t') ORDER BY 2 DESC) and run VACUUM (FREEZE, VERBOSE) on them now from a session with vacuum_cost_delay = 0: do not wait for autovacuum, whose per-run cost limits are why it fell behind. The engine is already past vacuum_failsafe_age and vacuuming without cost limits or index cleanup; that is the last automatic defence. If a manual VACUUM cannot advance the age, something holds the horizon: an idle transaction, a replication slot, a prepared transaction (PG_XMIN_HOLD names it), and that must be released first. Counter-objective: a freeze vacuum reads every page of the table and is I/O-heavy while it runs; at the wall the alternative is a write-refusing server and hours in single-user mode. Never disable autovacuum to stop the forced vacuum: it is the only thing between the counter and the wall."""),
            (healthy,
                """XID age 90,000,000 in appdb is 45% of autovacuum_freeze_max_age, under the engine's freeze line""",
                """appdb: XID age 90,000,000, 45% of its own autovacuum_freeze_max_age (200,000,000) and 4.2% of the 2^31 space; 2,057,483,648 transactions remain before the wall. The counter has come DOWN from its window peak of 90,000,001: autovacuum's freeze cycle is winning (the routine sawtooth). Time-to-wall is not computable: the age fell or held across the window, so a straight line never reaches it. The other counter is graded against its own setting separately and rides in the fact's metadata; the two are never collapsed.""",
                """Nothing to do: the age is under autovacuum_freeze_max_age and the freeze cycle is behaving. This fact is context for the vacuum chain. Never disable autovacuum to stop the forced vacuum: it is the only thing between the counter and the wall."""),
        };

        foreach (var (fact, headline, investigation, remediation) in cases)
        {
            fact.DatabaseName = "appdb";
            new FactScorer().ScoreAll([fact]);
            var advice = FactAdvice.Compose(PgTargetFactKeys.WraparoundTrend, Lookup(fact))!;
            Assert.Equal(headline, advice.Headline);
            Assert.Equal(investigation, advice.Investigation);
            Assert.Equal(remediation, advice.Remediation);
        }
    }

    [Theory]
    [InlineData("session", "pg_terminate_backend")]
    [InlineData("replication_slot", "pg_drop_replication_slot")]
    [InlineData("replication_slot_catalog", "catalog_xmin")]
    [InlineData("standby_feedback", "hot_standby_feedback = off")]
    [InlineData("prepared_transaction", "COMMIT PREPARED or ROLLBACK PREPARED")]
    [InlineData("unknown", "pg_prepared_xacts directly")]
    public void TheXminAdvice_NamesTheFixForTheHolderKind(string source, string expectedRemedy)
    {
        var fact = Xmin(60_000_000, 31, 41);
        fact.Metadata[PgTargetScorer.XminHolderSourceKey] = PgTargetAdvice.HolderSourceCode(source);
        fact.ObjectName = source == "unknown" ? "mystery:42" : $"{source}:4242";
        new FactScorer().ScoreAll([fact]);

        var advice = FactAdvice.Compose(PgTargetFactKeys.XminHold, Lookup(fact))!;

        Assert.Contains("The xmin horizon sat at least 60,000,000 transactions back for 31 of 41 consecutive captures, held by", advice.Headline, StringComparison.Ordinal);
        Assert.Contains(expectedRemedy, advice.Remediation, StringComparison.Ordinal);
        Assert.Contains("Counter-objective", advice.Remediation, StringComparison.Ordinal);
        Assert.Contains("the alert's majority standard is 50% over at least 5 observations", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains("won 100% of the run, at or past the 50% share", advice.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("No action on this evidence alone", advice.Remediation, StringComparison.Ordinal);
        Assert.DoesNotContain("took turns", advice.Remediation, StringComparison.Ordinal);
    }

    [Fact]
    public void ATransientHold_IsNamedAsContext_NotAsAFinding()
    {
        var fact = Xmin(60_000_000, held: 2, total: 41);
        fact.ObjectName = "session:4242";
        new FactScorer().ScoreAll([fact]);
        var advice = FactAdvice.Compose(PgTargetFactKeys.XminHold, Lookup(fact))!;
        Assert.Contains("transient hold", advice.Headline, StringComparison.Ordinal);
        Assert.Contains("No action", advice.Remediation, StringComparison.Ordinal);
    }

    /// <summary>
    /// The value-stated sentence the brief asks for: the horizon's own figures, the number of holders that took
    /// turns, and the statement that resolving one moves the horizon to the next rather than releasing it. The
    /// kind's remedy survives a SAME-kind rotation (five backends are still backends); a rotation across kinds
    /// replaces it with the set.
    /// </summary>
    [Fact]
    public void TheAlternationAdvice_NamesTheSetRatherThanTheLatestWinner()
    {
        var sameKind = XminAlternating(60_000_000, held: 24, total: 25, holders: 5);
        new FactScorer().ScoreAll([sameKind]);
        var a = FactAdvice.Compose(PgTargetFactKeys.XminHold, Lookup(sameKind))!;

        Assert.Contains("The xmin horizon sat at least 60,000,000 transactions back for 24 of 25 consecutive captures: 5 holders took turns holding it", a.Headline, StringComparison.Ordinal);
        Assert.Contains("5 distinct holders won captures of the run, client backends 100%", a.Investigation, StringComparison.Ordinal);
        Assert.Contains("No holder reached the 50% share", a.Investigation, StringComparison.Ordinal);
        Assert.StartsWith("5 equally old holders took turns holding the horizon: resolving one moves the horizon to the next", a.Remediation, StringComparison.Ordinal);
        Assert.Contains("pg_terminate_backend", a.Remediation, StringComparison.Ordinal);
        AssertNeverDisablesAutovacuum(a);

        var mixedKinds = XminAlternating(60_000_000, held: 24, total: 25, holders: 5, backendShare: 0.4, slotShare: 0.35);
        new FactScorer().ScoreAll([mixedKinds]);
        var b = FactAdvice.Compose(PgTargetFactKeys.XminHold, Lookup(mixedKinds))!;
        Assert.Contains("Holders of SEVERAL KINDS took turns pinning the horizon", b.Remediation, StringComparison.Ordinal);
        Assert.DoesNotContain("pg_terminate_backend(pid)", b.Remediation, StringComparison.Ordinal);
        Assert.Contains("Counter-objective", b.Remediation, StringComparison.Ordinal);
    }

    /// <summary>#14608: a parked session below the horizon bar is a finding of its own beside PG_XMIN_HOLD. At the bar it joins that story.</summary>
    [Theory]
    [InlineData(200, false)]
    [InlineData(60_000_000, true)]
    public void AParkedSession_JoinsTheXminHoldStory_OnlyAtTheHorizonBar(double horizonAge, bool joins)
    {
        var parked = new Fact
        {
            Source = PgTargetSources.SessionsSource,
            Key = PgTargetFactKeys.IdleInTransaction,
            Value = PgTargetScorer.IdleInTransactionCriticalMs / 1_000.0,
            ServerId = 1,
            Metadata =
            {
                [PgTargetScorer.IdleInTransactionDurationMsKey] = PgTargetScorer.IdleInTransactionCriticalMs,
                [PgTargetScorer.IdleInTransactionHolderHorizonAgeKey] = horizonAge,
            },
        };
        /* The backlog lifts the hold over the session, and the session grades over the backlog: the hold leads and looks at the session first. */
        var hold = Xmin(200_000_000, 24, 25, (PgTargetScorer.XminFreezeMaxAgeKey, 200_000_000));
        var facts = new List<Fact> { Backlog(1.0, 3), hold, parked };
        new FactScorer().ScoreAll(facts);
        Assert.True(hold.Severity > parked.Severity && parked.Severity > facts[0].Severity, $"{hold.Severity} / {parked.Severity} / {facts[0].Severity}");

        var stories = new InferenceEngine(new PgTargetRelationshipGraph()).BuildStories(facts);
        var story = Assert.Single(stories, s => s.Path.Contains(PgTargetFactKeys.IdleInTransaction));
        Assert.Equal(joins ? PgTargetFactKeys.XminHold : PgTargetFactKeys.IdleInTransaction, story.RootFactKey);
        Assert.Equal(joins, story.Path.Contains(PgTargetFactKeys.XminHold));
        Assert.Contains(stories, s => s.RootFactKey == PgTargetFactKeys.XminHold);
    }

    /// <summary>
    /// The edge that must close under kind alternation: the idle-in-transaction leaf (lane 15's, keyed on
    /// <c>holder_source</c> = session) opens when backends dominate the run and closes when no kind does —
    /// without the leaf's own file knowing anything about alternation, because the dominant source IS what the
    /// metadata key now carries.
    /// </summary>
    [Fact]
    public void TheKindKeyedLeaf_OpensOnADominantSource_AndClosesOnAlternationAcrossKinds()
    {
        var parked = new Fact
        {
            Source = PgTargetSources.SessionsSource,
            Key = PgTargetFactKeys.IdleInTransaction,
            Value = 1,
            ServerId = 1,
            Metadata = { [PgTargetScorer.IdleInTransactionHolderHorizonAgeKey] = 60_000_000 },
        };
        parked.BaseSeverity = 0.6;
        parked.Severity = 0.6;

        var dominant = XminAlternating(60_000_000, held: 24, total: 25, holders: 5);
        var graph = new PgTargetRelationshipGraph();
        Assert.Single(
            graph.GetActiveEdges(PgTargetFactKeys.XminHold, Lookup(dominant, parked)),
            e => e.Destination == PgTargetFactKeys.IdleInTransaction);

        var mixed = XminAlternating(60_000_000, held: 24, total: 25, holders: 5, backendShare: 0.4, slotShare: 0.35);
        Assert.DoesNotContain(
            graph.GetActiveEdges(PgTargetFactKeys.XminHold, Lookup(mixed, parked)),
            e => e.Destination == PgTargetFactKeys.IdleInTransaction);
    }

    [Fact]
    public void TheStaticBlocks_ExistForEveryVacuumKey_AndCarryNoDdlAndNoDisableAdvice()
    {
        foreach (var key in new[]
        {
            PgTargetFactKeys.AutovacuumBacklog, PgTargetFactKeys.WraparoundTrend, PgTargetFactKeys.XminHold,
            PgTargetFactKeys.ConfigAutovacuumOff, PgTargetFactKeys.ConfigMaintWorkMem,
            PgTargetFactKeys.ConfigAutovacuumDisabled,   /* #3691 step 22 */
        })
        {
            var block = PgTargetAdvice.Static(key);
            Assert.NotNull(block);
            Assert.False(string.IsNullOrWhiteSpace(block!.Headline));
            Assert.DoesNotContain("CREATE INDEX", block.Investigation + block.Remediation, StringComparison.OrdinalIgnoreCase);
            AssertNeverDisablesAutovacuum(block);
            Assert.Null(block.RemediationTsql);
        }
    }

    [Fact]
    public void TheConfigCoFireBlocks_NameTheBacklogTable_WhenItFired()
    {
        var backlog = Backlog(5.0, 4, (PgTargetScorer.BacklogDeadTuplesKey, 5250));
        backlog.ObjectName = "public.hot";
        var off = new Fact { Source = PgTargetSources.ConfigSource, Key = PgTargetFactKeys.ConfigAutovacuumOff, Value = 1, ServerId = 1 };
        var maint = new Fact { Source = PgTargetSources.ConfigSource, Key = PgTargetFactKeys.ConfigMaintWorkMem, Value = 64, ServerId = 1 };
        new FactScorer().ScoreAll([backlog, off, maint]);

        var offAdvice = FactAdvice.Compose(PgTargetFactKeys.ConfigAutovacuumOff, Lookup(backlog, off, maint))!;
        Assert.Contains("public.hot is 5× past its own trigger line because of it", offAdvice.Headline, StringComparison.Ordinal);
        var maintAdvice = FactAdvice.Compose(PgTargetFactKeys.ConfigMaintWorkMem, Lookup(backlog, off, maint))!;
        Assert.Contains("public.hot's 5,250 dead tuples", maintAdvice.Headline, StringComparison.Ordinal);
        Assert.Contains("30.8 kB", maintAdvice.Investigation, StringComparison.Ordinal);
    }

    /// <summary>
    /// #4730: the advice to turn autovacuum back on is given in three places — the backlog card when
    /// <c>CONFIG_PG_AUTOVACUUM_OFF</c> co-fired, the off card itself, and the per-table disabled card when the
    /// server-wide switch is off too — and none of them may send a managed-platform reader to a postgresql.conf
    /// they cannot edit. On RDS, Aurora, Azure and Cloud SQL the setting lives in the parameter group or the
    /// server parameters; the engine kind is <c>postgres</c> on all of them but Aurora, so the wording is neutral
    /// rather than chosen per platform. The reload belongs to the postgresql.conf path only: on a managed service
    /// the provider applies a parameter-group or server-parameter change itself (a dynamic RDS parameter takes
    /// effect at once, with no reboot), and a managed login usually cannot run <c>pg_reload_conf()</c>, so no
    /// sentence may close its managed clause with a reload step.
    /// </summary>
    [Fact]
    public void TheTurnAutovacuumBackOnAdvice_NamesTheProvidersParameterGroup_InAllThreePlaces()
    {
        const string fileClause = "autovacuum = on in postgresql.conf";
        const string managedClause = "on a managed service, set it " + PgTargetAdvice.ManagedSettings;

        var backlog = Backlog(5.0, 4, (PgTargetScorer.BacklogDeadTuplesKey, 5250));
        backlog.ObjectName = "public.hot";
        var off = new Fact { Source = PgTargetSources.ConfigSource, Key = PgTargetFactKeys.ConfigAutovacuumOff, Value = 1, ServerId = 1 };
        new FactScorer().ScoreAll([backlog, off]);
        var backlogCard = FactAdvice.Compose(PgTargetFactKeys.AutovacuumBacklog, Lookup(backlog, off))!;
        var offCard = FactAdvice.Compose(PgTargetFactKeys.ConfigAutovacuumOff, Lookup(backlog, off))!;

        var tableBacklog = Backlog(4.2, 6, (PgTargetScorer.BacklogTableAutovacuumDisabledKey, 1));
        tableBacklog.ObjectName = "public.hot";
        var disabled = Disabled(4.2, 6, hours: 6, (PgTargetScorer.AutovacuumDisabledServerOffKey, 1));
        var tableOff = new Fact { Source = PgTargetSources.ConfigSource, Key = PgTargetFactKeys.ConfigAutovacuumOff, Value = 1, ServerId = 1 };
        new FactScorer().ScoreAll([tableBacklog, disabled, tableOff]);
        var disabledCard = FactAdvice.Compose(PgTargetFactKeys.ConfigAutovacuumDisabled, Lookup(tableBacklog, disabled, tableOff))!;

        foreach (var (card, remediation) in new[]
        {
            ("backlog", backlogCard.Remediation),
            ("off", offCard.Remediation),
            ("off (static)", PgTargetAdvice.Static(PgTargetFactKeys.ConfigAutovacuumOff)!.Remediation),
            ("disabled", disabledCard.Remediation),
        })
        {
            var managed = remediation.IndexOf(managedClause, StringComparison.Ordinal);
            var file = remediation.IndexOf(fileClause, StringComparison.Ordinal);
            var reload = remediation.IndexOf("pg_reload_conf()", StringComparison.Ordinal);
            Assert.True(managed >= 0, $"{card} names the provider's parameter group and server parameters: {remediation}");
            Assert.True(file >= 0 && file < reload && reload < managed, $"{card} keeps the reload on the postgresql.conf path, before the managed clause: {remediation}");
            Assert.True(remediation.IndexOf("pg_reload_conf", managed, StringComparison.Ordinal) < 0, $"{card} has no reload after the managed clause: {remediation}");
        }
    }

    /// <summary>
    /// #11520: the card suggests a 2 ms delay to throttle one table, which a Windows server sleeps a whole timer tick. The card has no
    /// platform among its facts, so it names the tick under its own condition and gives the table's pair for a Windows server.
    /// </summary>
    [Fact]
    public void TheDisabledCard_NamesTheWindowsTickAndThePairToSetOnAWindowsTarget()
    {
        var disabled = Disabled(4.2, 6, hours: 6);
        new FactScorer().ScoreAll([disabled]);

        var card = FactAdvice.Compose(PgTargetFactKeys.ConfigAutovacuumDisabled, Lookup(disabled))!;

        Assert.Contains("SET (autovacuum_vacuum_cost_delay = 2);", card.Remediation, StringComparison.Ordinal);
        Assert.Contains("On a Windows server a delay below the timer tick (about 16 ms) sleeps one whole tick", card.Remediation, StringComparison.Ordinal);
        Assert.Contains("ALTER TABLE public.hot SET (autovacuum_vacuum_cost_delay = 20, autovacuum_vacuum_cost_limit = 2000);", card.Remediation, StringComparison.Ordinal);
    }

    /* ── CONFIG_PG_AUTOVACUUM_DISABLED (#3691 step 22, design §3.1) ── */

    /// <summary>
    /// The card's two gates are the backlog's own: under the persistence gate it is 0 (a hand-built fact, or a
    /// window too short to hold three samples), under the table's own line it is 0, and past both it is the
    /// flat 0.9 band with <c>threshold_lineage = 1</c> — the engine's line and the measured gate, by name.
    /// "Disabled but quiet" and "enabled but backlogged" never reach the scorer at all: the read's WHERE is
    /// what excludes them, pinned by text below.
    /// </summary>
    [Theory]
    [InlineData(2, 4.2, 0.0)]
    [InlineData(3, 0.8, 0.0)]
    [InlineData(3, 1.0, 0.9)]
    [InlineData(6, 4.2, 0.9)]
    [InlineData(6, 350.0, 0.9)]
    public void TheDisabledCard_IsTheFlatBand_PastThePersistenceGateAndTheTablesOwnLine_AndZeroUnderEither(int trailing, double ratio, double expected)
    {
        var fact = Disabled(ratio, trailing, hours: trailing - 1);
        Assert.Equal(expected, PgTargetScorer.ScoreBase(fact), precision: 9);
        Assert.Equal(0.9, PgTargetScorer.AutovacuumDisabledBaseSeverity);
        if (expected > 0)
            Assert.Equal(1, fact.Metadata["threshold_lineage"]);
        else
            Assert.False(fact.Metadata.ContainsKey("threshold_lineage"));

        /* No amplifier arm: the shared dispatcher's CONFIG_PG_ prefix carries the key to ConfigAmplifiers' empty
           list, and the backlog fact already carries the reloption boost for the same table. */
        new FactScorer().ScoreAll([fact]);
        Assert.Equal(fact.BaseSeverity, fact.Severity);
        Assert.Empty(fact.AmplifierResults);
    }

    /// <summary>
    /// The disabled read is the backlog read's CTE chain and projection with a different tail: the SAME
    /// persistence parameter (<c>$4</c>), a <c>WHERE</c> that adds only the reloption, no disabled-first ORDER
    /// (every row is disabled). The backlog read keeps its shape byte-for-byte (its live pins depend on it)
    /// and stays reloption-agnostic — an ENABLED backlogged table is that fact's business, not this one's.
    /// </summary>
    [Fact]
    public void TheDisabledRead_SharesTheBacklogReadsRuns_AndAddsOnlyTheReloptionFilter()
    {
        /* The source file is CRLF, so the verbatim literals carry \r\n; compare on one line-ending shape. */
        var backlog = PgTargetFactCollector.PgTargetAutovacuumBacklogSql.Replace("\r\n", "\n", StringComparison.Ordinal);
        var disabled = PgTargetFactCollector.PgTargetAutovacuumDisabledSql.Replace("\r\n", "\n", StringComparison.Ordinal);

        var backlogTail = backlog.LastIndexOf("\nWHERE ", StringComparison.Ordinal);
        var disabledTail = disabled.LastIndexOf("\nWHERE ", StringComparison.Ordinal);
        Assert.True(backlogTail > 0 && disabledTail > 0);
        Assert.Equal(backlog[..backlogTail], disabled[..disabledTail]);

        Assert.Contains("WHERE l.autovacuum_disabled\nAND   l.trailing_samples_past_line >= $4", disabled, StringComparison.Ordinal);
        Assert.DoesNotContain("WHERE l.autovacuum_disabled", backlog, StringComparison.Ordinal);
        Assert.Contains("WHERE l.trailing_samples_past_line >= $4", backlog, StringComparison.Ordinal);
        Assert.Contains("l.autovacuum_disabled DESC", backlog, StringComparison.Ordinal);
        Assert.DoesNotContain("l.autovacuum_disabled DESC", disabled, StringComparison.Ordinal);
        Assert.EndsWith("LIMIT $5", disabled, StringComparison.Ordinal);
        Assert.Contains(PgTargetFactCollector.PgTargetAutovacuumDisabledSql, PgTargetFactCollector.AllSql);
    }

    /// <summary>
    /// The edge is gated on the two facts naming the SAME table. Same table: one story, backlog-led (its
    /// reloption amplifier lifts it to the cap) with the disabled card as the named cause. A different table:
    /// two findings — a disabled table and an unrelated backlog share no hop, and the 0.9 card roots on its own.
    /// </summary>
    [Fact]
    public void TheDisabledCard_JoinsTheBacklogsStory_OnlyWhenBothNameTheSameTable()
    {
        var backlog = Backlog(4.2, 6, (PgTargetScorer.BacklogTableAutovacuumDisabledKey, 1));
        backlog.DatabaseName = "appdb";
        backlog.ObjectName = "public.hot";
        var same = Disabled(4.2, 6, hours: 6);
        var facts = new List<Fact> { backlog, same };
        new FactScorer().ScoreAll(facts);
        /* 4.2× grades 0.68, the reloption boost (+0.5) lifts it past the card's flat 0.9: the backlog leads. */
        Assert.True(backlog.Severity > same.Severity, $"{backlog.Severity} {same.Severity}");
        Assert.Equal(0.9, same.Severity);

        var story = Assert.Single(new InferenceEngine(new PgTargetRelationshipGraph()).BuildStories(facts));
        Assert.Equal(new[] { PgTargetFactKeys.AutovacuumBacklog, PgTargetFactKeys.ConfigAutovacuumDisabled }, story.Path);
        Assert.Equal("vacuum_starvation", Assert.Single(new PgTargetRelationshipGraph().GetActiveEdges(PgTargetFactKeys.AutovacuumBacklog, Lookup(backlog, same))).Category);

        var elsewhere = Disabled(4.2, 6, hours: 6);
        elsewhere.ObjectName = "public.other";
        var split = new List<Fact> { Backlog(4.2, 6, (PgTargetScorer.BacklogTableAutovacuumDisabledKey, 1)), elsewhere };
        split[0].DatabaseName = "appdb";
        split[0].ObjectName = "public.hot";
        new FactScorer().ScoreAll(split);
        var stories = new InferenceEngine(new PgTargetRelationshipGraph()).BuildStories(split);
        Assert.Equal(2, stories.Count);
        Assert.Contains(stories, s => s.Path.SequenceEqual([PgTargetFactKeys.AutovacuumBacklog]));
        Assert.Contains(stories, s => s.Path.SequenceEqual([PgTargetFactKeys.ConfigAutovacuumDisabled]));

        /* Same schema.table in a different database is a different table. */
        var otherDb = Disabled(4.2, 6, hours: 6);
        otherDb.DatabaseName = "otherdb";
        Assert.Empty(new PgTargetRelationshipGraph().GetActiveEdges(PgTargetFactKeys.ConfigAutovacuumDisabled, Lookup(backlog, otherDb)));
    }

    /// <summary>The server-wide switch and the reloption ride in ONE story with the backlog. Severities after
    /// amplification: the backlog 0.68 × (1 + 0.5 reloption + 0.5 server-off co-fire) = 1.356 leads by a hair
    /// over <c>autovacuum = off</c> at its 0.9 posture band × 1.5 backlog co-fire = 1.35, then the flat card at
    /// 0.9 — so the walk is backlog → off → disabled, the last hop being the off → disabled edge this step
    /// added. Pinned as an order because the mesh's promise is that the PATH follows severity; a different
    /// leader (the executed pins found the off setting a whisker behind) would still reach all three.</summary>
    [Fact]
    public void WhenAutovacuumIsOffServerWideToo_TheWalkCarriesBothSettingsIntoOneStory()
    {
        var backlog = Backlog(4.2, 6, (PgTargetScorer.BacklogTableAutovacuumDisabledKey, 1));
        backlog.DatabaseName = "appdb";
        backlog.ObjectName = "public.hot";
        var disabled = Disabled(4.2, 6, hours: 6, (PgTargetScorer.AutovacuumDisabledServerOffKey, 1));
        var off = new Fact { Source = PgTargetSources.ConfigSource, Key = PgTargetFactKeys.ConfigAutovacuumOff, Value = 1, ServerId = 1 };
        var facts = new List<Fact> { backlog, disabled, off };
        new FactScorer().ScoreAll(facts);
        Assert.Equal(1.35, off.Severity, precision: 6);
        Assert.True(backlog.Severity > off.Severity && off.Severity > disabled.Severity, $"{backlog.Severity} {off.Severity} {disabled.Severity}");

        var story = Assert.Single(new InferenceEngine(new PgTargetRelationshipGraph()).BuildStories(facts));
        Assert.Equal(
            new[] { PgTargetFactKeys.AutovacuumBacklog, PgTargetFactKeys.ConfigAutovacuumOff, PgTargetFactKeys.ConfigAutovacuumDisabled },
            story.Path);

        var advice = FactAdvice.Compose(PgTargetFactKeys.ConfigAutovacuumDisabled, Lookup(backlog, disabled, off))!;
        Assert.Contains("CONFIG_PG_AUTOVACUUM_OFF also fired", advice.Investigation, StringComparison.Ordinal);
        Assert.StartsWith("Turn autovacuum back on server-wide first", advice.Remediation, StringComparison.Ordinal);
    }

    /// <summary>#3691 lane 43: the others are NAMED now. They used to ride as
    /// <c>disabled_rank_{n}_ratio</c> / <c>_hours</c> — doubles without names, so this pin asserted
    /// "2 more disabled tables have met the same gate (3.1× for 5 hours, 1.4× for 2 hours)". The same two
    /// figures now travel on <c>Fact.Ranked</c> entries that carry their table names, and the clause reads
    /// "; and two more: public.orders (3.1× for 5 hours), public.events (1.4× for 2 hours)" through the shared
    /// <c>FactAdvice.NameTheRest</c>. The population count in front of it is unchanged.</summary>
    [Fact]
    public void TheDisabledAdvice_StatesTheTableTheRatioTheHoursAndNamesTheOthers_AndOffersBothLeversWithTheirCosts()
    {
        var disabled = Disabled(4.2, 7, hours: 6,
            (PgTargetScorer.BacklogDeadTuplesKey, 4_410), (PgTargetScorer.BacklogVacuumThresholdKey, 1_050), (PgTargetScorer.BacklogLiveTuplesKey, 10_000),
            (PgTargetScorer.BacklogTotalBytesKey, 8_192_000), (PgTargetScorer.BacklogHoursSinceLastAutovacuumKey, 30),
            (PgTargetScorer.AutovacuumDisabledTablesKey, 3));
        Rank(disabled, "public.orders", 3.1, 5);
        Rank(disabled, "public.events", 1.4, 2);
        var backlog = Backlog(4.2, 7, (PgTargetScorer.BacklogTableAutovacuumDisabledKey, 1));
        backlog.DatabaseName = "appdb";
        backlog.ObjectName = "public.hot";
        new FactScorer().ScoreAll([backlog, disabled]);

        var block = FactAdvice.Compose(PgTargetFactKeys.ConfigAutovacuumDisabled, Lookup(backlog, disabled))!;
        Assert.Equal("public.hot in appdb has autovacuum_enabled = off and sits at 4.2× its own autovacuum trigger line for 6 hours", block.Headline);
        Assert.Contains("4,410 dead tuples against its own trigger line of 1,050", block.Investigation, StringComparison.Ordinal);
        /* The ranked clause rides on the SUBJECT's sentence, because Ranked[0] is the subject — so "two more"
           can only mean "besides public.hot". Executed on macOS against the real composer, 2026-09-22. */
        Assert.Contains(
            "for 7 consecutive samples spanning 6 hours; and two more: public.orders (3.1× for 5 hours), public.events (1.4× for 2 hours). ",
            block.Investigation,
            StringComparison.Ordinal);
        Assert.Contains("autovacuum last ran on this table 30 hours before the window end", block.Investigation, StringComparison.Ordinal);
        Assert.Contains("7.8 MB on disk", block.Investigation, StringComparison.Ordinal);
        /* The POPULATION sentence keeps its own count and its own pointer: the gate's population can exceed the
           three rows the read returns, so the named clause above is deliberately a subset of this number. */
        Assert.Contains(
            "2 more disabled tables have met the same gate: get_pg_autovacuum_health names them all, disabled tables first. ",
            block.Investigation,
            StringComparison.Ordinal);
        Assert.Contains("PG_AUTOVACUUM_BACKLOG carries the grade", block.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("CONFIG_PG_AUTOVACUUM_OFF also fired", block.Investigation, StringComparison.Ordinal);

        Assert.Contains("ALTER TABLE public.hot SET (autovacuum_enabled = true);", block.Remediation, StringComparison.Ordinal);
        Assert.Contains("VACUUM (ANALYZE) public.hot;", block.Remediation, StringComparison.Ordinal);
        Assert.Contains("Never VACUUM FULL as the first lever", block.Remediation, StringComparison.Ordinal);
        Assert.Contains("autovacuum_vacuum_scale_factor = 0.05)", block.Remediation, StringComparison.Ordinal);
        /* Every lever names its cost: re-enable, manual schedule, and the lower-line variant. */
        Assert.Equal(3, Regex.Matches(block.Remediation, "Counter-objective").Count);
        Assert.DoesNotContain("CREATE INDEX", block.Investigation + block.Remediation, StringComparison.OrdinalIgnoreCase);
        AssertNeverDisablesAutovacuum(block);
        Assert.Null(block.RemediationTsql);

        /* The insert arm names its own line and no scale-factor statement for the dead-tuple line. */
        var appendOnly = Disabled(2.5, 3, hours: 2, (PgTargetScorer.BacklogArmIsInsertKey, 1),
            (PgTargetScorer.BacklogInsertsSinceVacuumKey, 52_500), (PgTargetScorer.BacklogInsertThresholdKey, 21_000), (PgTargetScorer.BacklogLiveTuplesKey, 100_000));
        var insert = FactAdvice.Compose(PgTargetFactKeys.ConfigAutovacuumDisabled, Lookup(appendOnly))!;
        Assert.Contains("2.5× its own insert-vacuum line for 2 hours", insert.Headline, StringComparison.Ordinal);
        Assert.Contains("52,500 inserts since its last vacuum against its own insert line of 21,000", insert.Investigation, StringComparison.Ordinal);
        Assert.Contains("never run on this table", insert.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("autovacuum_vacuum_scale_factor", insert.Remediation, StringComparison.Ordinal);

        /* Next reads: the per-table list and what it cost, get_pg_ only. */
        var tools = PerformanceMonitor.Darling.Service.Mcp.PgTargetToolRecommendations.GetForKey(PgTargetFactKeys.ConfigAutovacuumDisabled)!;
        Assert.Equal(new[] { "get_pg_autovacuum_health", "get_pg_table_bloat" }, tools.Select(t => t.Tool));
    }

    /* ── helpers ── */

    private static IReadOnlyDictionary<string, Fact> Lookup(params Fact[] facts) => facts.ToFactLookup();

    private static Fact Disabled(double ratio, int trailing, double hours, params (string Key, double Value)[] extra)
    {
        var fact = new Fact
        {
            Source = PgTargetSources.VacuumSource,
            Key = PgTargetFactKeys.ConfigAutovacuumDisabled,
            Value = ratio,
            ServerId = 1,
            DatabaseName = "appdb",
            ObjectName = "public.hot",
            Metadata =
            {
                [PgTargetScorer.BacklogRatioKey] = ratio,
                [PgTargetScorer.BacklogTrailingSamplesKey] = trailing,
                [PgTargetScorer.BacklogSamplesInWindowKey] = trailing + 1,
                [PgTargetScorer.BacklogHoursKey] = hours,
                [PgTargetScorer.BacklogTableAutovacuumDisabledKey] = 1,
                [PgTargetScorer.AutovacuumDisabledTablesKey] = 1,
                [PgTargetScorer.AutovacuumDisabledServerOffKey] = 0,
            },
        };
        foreach (var (k, v) in extra) fact.Metadata[k] = v;
        /* #3691 lane 43: the collector's Ranked[0] IS the subject, so a hand-built fact that ranks anything has
           to start with its own name and value or FactRankedTests' invariant would (rightly) fail on it. Built
           here rather than in each caller so every Disabled() fact that ranks is well-formed by construction. */
        Rank(fact, "public.hot", ratio, hours);
        return fact;
    }

    /// <summary>Appends one <c>Fact.Ranked</c> entry in the disabled read's own shape — the ratio and the run's
    /// hours under the same metadata names the subject's figures ride under (#3691 lane 43).</summary>
    private static void Rank(Fact fact, string objectName, double ratio, double hours)
    {
        fact.Ranked.Add(new RankedObject(
            objectName,
            fact.DatabaseName,
            ratio,
            new Dictionary<string, double>(StringComparer.Ordinal)
            {
                [PgTargetScorer.BacklogRatioKey] = ratio,
                [PgTargetScorer.BacklogHoursKey] = hours,
            }));
        /* #3691 lane 43, the invariant census — see FactRankedTests.AssertInvariant. Block-bodied so the census
           call is a statement beside the add rather than a comma operator smuggled into an expression. */
        FactRankedTests.AssertInvariant(fact);
    }

    /// <summary>The backlog read's ranked shape (#3691 lane 43, M3): the disabled read's two figures plus the
    /// run's slope per hour, which is ABSENT — not zero — when the run has no span to divide by, the way the
    /// subject's <c>BacklogSlopeComputableKey</c> says so for the fact itself.</summary>
    private static void RankBacklog(Fact fact, string objectName, double ratio, double hours, double? slope)
    {
        var figures = new Dictionary<string, double>(StringComparer.Ordinal)
        {
            [PgTargetScorer.BacklogRatioKey] = ratio,
            [PgTargetScorer.BacklogHoursKey] = hours,
        };
        if (slope.HasValue)
            figures[PgTargetScorer.BacklogSlopePerHourKey] = slope.Value;
        fact.Ranked.Add(new RankedObject(objectName, fact.DatabaseName, ratio, figures));
        /* #3691 lane 43, the invariant census — see the note on FactRankedTests.AssertInvariant. Both of this
           class's ranking funnels call it, so every planted vacuum-family fixture is checked as it is built. */
        FactRankedTests.AssertInvariant(fact);
    }

    private static void AssertNeverDisablesAutovacuum(AdviceBlock block)
    {
        /* The prohibition, as a pin: no block ever RECOMMENDS disabling autovacuum — per table (the reloption
           set false) or server-wide (set / turn / switch it off) — while "never switch autovacuum off" and the
           descriptive "autovacuum = off in pg_settings" are allowed to appear, because saying so is the point. */
        var text = block.Investigation + " " + block.Remediation;
        Assert.DoesNotContain("autovacuum_enabled = false", text, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotMatch(new Regex(@"(?<!\b(?:never|not)\s)\b(?:set|turn|switch)\s+autovacuum\s*(?:=\s*)?off\b", RegexOptions.IgnoreCase), text);
    }

    private static Fact Backlog(double ratio, int trailing, params (string Key, double Value)[] extra)
    {
        var fact = new Fact
        {
            Source = PgTargetSources.VacuumSource,
            Key = PgTargetFactKeys.AutovacuumBacklog,
            Value = ratio,
            ServerId = 1,
            Metadata =
            {
                [PgTargetScorer.BacklogRatioKey] = ratio,
                [PgTargetScorer.BacklogTrailingSamplesKey] = trailing,
                [PgTargetScorer.BacklogSamplesInWindowKey] = 5,
                [PgTargetScorer.BacklogTablesKey] = 1,
            },
        };
        foreach (var (k, v) in extra) fact.Metadata[k] = v;
        return fact;
    }

    /// <summary>A run over the setting that has lasted well past the sustained time.</summary>
    private const double SustainedRunMinutes = 4 * PostgresOutagePredictorThresholds.WraparoundWarningSustainedMinutes;

    private static Fact Wraparound(long xidAge, long setting, bool keepingUp, params (string Key, double Value)[] extra)
    {
        var fact = new Fact
        {
            Source = PgTargetSources.VacuumSource,
            Key = PgTargetFactKeys.WraparoundTrend,
            Value = xidAge,
            ServerId = 1,
            Metadata =
            {
                [PgTargetScorer.WraparoundXidAgeKey] = xidAge,
                [PgTargetScorer.WraparoundFreezeMaxAgeKey] = setting,
                [PgTargetScorer.WraparoundXidPeakKey] = keepingUp ? xidAge + 1 : xidAge,
                [PgTargetScorer.WraparoundXidKeepingUpKey] = keepingUp ? 1 : 0,
                [PgTargetScorer.WraparoundMultiXactAgeKey] = 1000,
                [PgTargetScorer.WraparoundMultiXactFreezeMaxAgeKey] = 400_000_000,
                [PgTargetScorer.WraparoundMultiXactPeakKey] = 1000,
                [PgTargetScorer.WraparoundMultiXactKeepingUpKey] = 0,
                /* A run over the line long past the sustained time, so these facts grade on the other arms' terms. */
                [PgTargetScorer.WraparoundXidOverLineMinutesKey] = SustainedRunMinutes,
                [PgTargetScorer.WraparoundMultiXactOverLineMinutesKey] = 0,
                [PgTargetScorer.WraparoundArmKey] = PgTargetScorer.GradeWraparoundCounter(xidAge, setting, keepingUp, SustainedRunMinutes).Arm,
            },
        };
        foreach (var (k, v) in extra) fact.Metadata[k] = v;
        return fact;
    }

    /// <summary>
    /// A hold fact in the #3691 step-40 vocabulary: <paramref name="held"/> is the horizon's run of consecutive
    /// above-bar captures out of <paramref name="total"/> holder-bearing captures, and ONE session holds all of
    /// it (the v1 shape, so the grading pins above are the v1 pins unchanged).
    /// </summary>
    private static Fact Xmin(long age, int held, int total, params (string Key, double Value)[] extra)
    {
        var fact = new Fact
        {
            Source = PgTargetSources.VacuumSource,
            Key = PgTargetFactKeys.XminHold,
            Value = age,
            ServerId = 1,
            ObjectName = "session:4242",
            Metadata =
            {
                [PgTargetScorer.XminAgeKey] = age,
                [PgTargetScorer.XminHolderSourceKey] = 1,
                [PgTargetScorer.XminLatestHolderSourceKey] = 1,
                [PgTargetScorer.XminObservationsTotalKey] = total,
                [PgTargetScorer.XminHeldCapturesKey] = held,
                [PgTargetScorer.XminHeldFractionKey] = total > 0 ? (double)held / total : 0.0,
                [PgTargetScorer.XminHorizonFloorAgeKey] = age,
                [PgTargetScorer.XminHorizonRunPeakAgeKey] = age,
                [PgTargetScorer.XminPeakWinningAgeKey] = age,
                [PgTargetScorer.XminDistinctHoldersKey] = held > 0 ? 1 : 0,
                [PgTargetScorer.XminWinnerBackendShareKey] = held > 0 ? 1.0 : 0.0,
                [PgTargetScorer.XminWinnerSlotShareKey] = 0.0,
                [PgTargetScorer.XminWinnerStandbyShareKey] = 0.0,
                [PgTargetScorer.XminWinnerPreparedShareKey] = 0.0,
                [PgTargetScorer.XminModalHolderCapturesKey] = held,
                [PgTargetScorer.XminModalHolderShareKey] = held > 0 ? 1.0 : 0.0,
                [PgTargetScorer.XminDominantSourceShareKey] = held > 0 ? 1.0 : 0.0,
                [PgTargetScorer.XminHolderAttributedKey] = held > 0 ? 1 : 0,
                [PgTargetScorer.XminMinutesSinceLastHolderKey] = 0,
            },
        };
        foreach (var (k, v) in extra) fact.Metadata[k] = v;
        return fact;
    }

    /// <summary>
    /// The lane-36 shape: one pinned horizon, <paramref name="holders"/> equally-old holders of the SAME kind
    /// rotating as <c>is_winner</c> across the run, so no identity wins twice in a row and none reaches the
    /// dominance share. <paramref name="backendShare"/> under 1.0 splits the run across KINDS as well, which is
    /// the case that closes the kind-keyed graph edges.
    /// </summary>
    private static Fact XminAlternating(long age, int held, int total, int holders, double backendShare = 1.0, double slotShare = 0.0)
    {
        var fact = Xmin(age, held, total);
        /* A rotation of five over twenty-four captures gives the busiest holder five wins, not 4.8. */
        var modalCaptures = holders > 0 ? Math.Ceiling((double)held / holders) : 0;
        var modalShare = held > 0 ? modalCaptures / held : 0.0;
        var attributed = modalShare >= PgTargetScorer.XminHolderDominanceShare;
        fact.ObjectName = attributed ? "session:4242" : null;
        fact.Metadata[PgTargetScorer.XminDistinctHoldersKey] = holders;
        fact.Metadata[PgTargetScorer.XminModalHolderCapturesKey] = modalCaptures;
        fact.Metadata[PgTargetScorer.XminModalHolderShareKey] = modalShare;
        fact.Metadata[PgTargetScorer.XminHolderAttributedKey] = attributed ? 1 : 0;
        fact.Metadata[PgTargetScorer.XminWinnerBackendShareKey] = backendShare;
        fact.Metadata[PgTargetScorer.XminWinnerSlotShareKey] = slotShare;
        fact.Metadata[PgTargetScorer.XminDominantSourceShareKey] = Math.Max(backendShare, slotShare);
        fact.Metadata[PgTargetScorer.XminHolderSourceKey] =
            Math.Max(backendShare, slotShare) >= PgTargetScorer.XminHolderDominanceShare
                ? PgTargetAdvice.HolderSourceCode(backendShare >= slotShare ? "session" : "replication_slot")
                : PgTargetAdvice.HolderSourceCode(null);
        return fact;
    }
}
