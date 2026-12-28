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
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The Wait Pile-up alert (#10153) in the shared engine: at least the Warning bar (10) of active requests on one wait type in every
/// <c>query_snapshots</c> collection of the window (5 minutes, at least 3 collections), Critical at the Critical bar (20). Lock waits are
/// the Blocking alert's. The DuckDB read is pinned in Lite's <c>WaitPileupAlertReadTests</c>, the Postgres read in
/// <c>WaitPileupAlertLiveTests</c>.
/// </summary>
public sealed class WaitPileupAlertTests
{
    /// <summary>The harness clock's default evaluation time.</summary>
    private static readonly DateTime T0 = new(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);

    private const string Clr = "CLR_MANUAL_EVENT";

    /// <summary>
    /// <paramref name="runs"/> collector runs <paramref name="cadenceMinutes"/> apart, the newest at <paramref name="newestRun"/>, each with
    /// <paramref name="requests"/> requests on <paramref name="wait"/> stored <paramref name="skewSeconds"/> after the run time the adapter hands back
    /// (negative: before it, Darling's log-at-the-end case).
    /// </summary>
    private static WaitPileupWindow Steady(
        DateTime newestRun, int requests, string wait = Clr, int runs = 5, double skewSeconds = -2, double cadenceMinutes = 1, string? database = "Billing")
    {
        var times = Enumerable.Range(0, runs).Select(i => newestRun.AddMinutes(-i * cadenceMinutes)).ToList();
        var counts = times.Select(t => new WaitPileupCount(t.AddSeconds(skewSeconds), wait, database, requests)).ToList();
        return new WaitPileupWindow(times, counts);
    }

    /// <summary>Runs one minute apart, the newest at <paramref name="newestRun"/>; run i holds <paramref name="perRun"/>[i] requests on <paramref name="wait"/>
    /// (newest first). A negative count stores no collection for that run at all.</summary>
    private static WaitPileupWindow PerRun(DateTime newestRun, string wait, params int[] perRun)
    {
        var times = Enumerable.Range(0, perRun.Length).Select(i => newestRun.AddMinutes(-i)).ToList();
        var counts = perRun
            .Select((n, i) => (n, i))
            .Where(x => x.n >= 0)
            .Select(x => new WaitPileupCount(times[x.i].AddSeconds(-2), wait, "Billing", x.n))
            .ToList();
        return new WaitPileupWindow(times, counts);
    }

    private static WaitPileupReading? ReadAt(WaitPileupWindow window, int windowMinutes = 5, IReadOnlyList<string>? excluded = null) =>
        WaitPileupEvaluator.Read(window, T0, windowMinutes, excluded);

    private static IReadOnlyList<WaitPileupEvaluator.Finding> Grade(WaitPileupWindow window, int windowMinutes = 5, IReadOnlyList<string>? excluded = null) =>
        WaitPileupEvaluator.Evaluate(ReadAt(window, windowMinutes, excluded), 10, 20);

    private static AlertEngineTests.Harness Armed()
    {
        var h = new AlertEngineTests.Harness();
        h.Settings.WaitPileupEnabled = true;
        return h;
    }

    private static AlertDelivery FailedByWebhook() => AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.NotAttempted, SendError: null,
            WebhookOutcome: AlertChannelOutcome.Failed, WebhookSendError: "Slack: 429 Too Many Requests", AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);

    private static AlertDelivery DeliveredByWebhook() => AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.NotAttempted, SendError: null,
            WebhookOutcome: AlertChannelOutcome.Delivered, WebhookSendError: null, AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);

    /* ---------------- the grading, without an engine ---------------- */

    [Theory]
    [InlineData(0, null)]
    [InlineData(9, null)]
    [InlineData(10, AlertSeverityLevel.Warning)]
    [InlineData(19, AlertSeverityLevel.Warning)]
    [InlineData(20, AlertSeverityLevel.Critical)]
    [InlineData(57, AlertSeverityLevel.Critical)]
    public void Evaluate_GradesTheFewestRequestsAgainstTheDefaultBars(int requests, AlertSeverityLevel? expected)
    {
        var findings = Grade(Steady(T0.AddSeconds(-10), requests));

        Assert.Equal(expected, findings.SingleOrDefault()?.Severity);
    }

    [Fact]
    public void TheShippedDefaults_AreTenTwentyAndFiveMinutes_AndTheSettingIsOff()
    {
        Assert.Equal(10, WaitPileupEvaluator.DefaultWarningRequests);
        Assert.Equal(20, WaitPileupEvaluator.DefaultCriticalRequests);
        Assert.Equal(5, WaitPileupEvaluator.DefaultWindowMinutes);

        /* Darling's config and the store migration's column defaults say the same. */
        var config = new PerformanceMonitor.Darling.Service.AlertsConfig();
        Assert.False(config.WaitPileupEnabled);
        Assert.Equal((10, 20, 5), (config.WaitPileupWarningRequests, config.WaitPileupCriticalRequests, config.WaitPileupWindowMinutes));
        Assert.Contains("wait_pileup_enabled boolean NOT NULL DEFAULT FALSE", PerformanceMonitor.Darling.Storage.WaitPileupAlertSettings.MigrationSql, StringComparison.Ordinal);
    }

    /// <summary>Runs on a 5-minute cadence, then two off-cadence runs (a tab opened 20 and 60 seconds after the last scheduled run, #10751), with the
    /// collections of <paramref name="collectionAts"/> each holding 12 requests on <see cref="Clr"/>. A run that finds nothing waiting stores nothing.</summary>
    private static WaitPileupWindow OffCadence(DateTime scheduledRun, params DateTime[] collectionAts)
    {
        var times = new List<DateTime>
        {
            scheduledRun.AddMinutes(-20), scheduledRun.AddMinutes(-15), scheduledRun.AddMinutes(-10), scheduledRun.AddMinutes(-5),
            scheduledRun, scheduledRun.AddSeconds(20), scheduledRun.AddSeconds(60),
        };
        return new WaitPileupWindow(times, collectionAts.Select(at => new WaitPileupCount(at, Clr, "Billing", 12)).ToList());
    }

    [Fact]
    public void Read_OneBusyCollection_IsMatchedByOneRunOnly_SoCloseRunsThatStoredNothingCountZero()
    {
        /* #10751: the scheduled run at T stored 12 requests. The tab-open runs at T+20s and T+60s found nothing waiting, so they stored no
           collection. The tolerance is 2.5 minutes (half the 5-minute median gap), so all three runs once took the one collection at T. */
        var scheduled = T0.AddSeconds(-70);
        var window = OffCadence(scheduled, scheduled);

        var reading = ReadAt(window)!;

        Assert.Equal(3, reading.RunCount);
        Assert.Empty(Grade(window));
        Assert.DoesNotContain(Clr, reading.FewestRequests.Keys);
    }

    [Fact]
    public void Read_CloseRunsThatEachStoredTheirOwnCollection_StayFiring_EvenWhenStampedBeforeTheirRun()
    {
        /* Each run, the off-cadence ones included, has its own busy collection, stamped 2 seconds before its run (Darling's log-at-the-end case).
           A collection belongs to its nearest run, so none of the three is left without one. */
        var scheduled = T0.AddSeconds(-70);
        var window = OffCadence(scheduled, scheduled.AddSeconds(-2), scheduled.AddSeconds(18), scheduled.AddSeconds(58));

        var finding = Assert.Single(Grade(window));

        Assert.Equal(12, finding.FewestRequests);
        Assert.Equal(3, finding.RunCount);
    }

    [Fact]
    public void Read_ARunWhoseNearestCollectionBelongsToItsNeighbour_TakesItsOwnNextNearestOne()
    {
        /* #10751: runs at T and T+200 ms (a tab opened beside a scheduled run), busy collections at T+20 ms and T+450 ms. T+20 ms is nearer to
           T+200 ms (180 ms) than T+450 ms is (250 ms), but it belongs to T, its own nearest run. Run T+200 ms must still take T+450 ms, not
           count zero, because a wait type has to be in every judged run. */
        var scheduled = T0.AddSeconds(-70);
        var times = new List<DateTime>
        {
            scheduled.AddMinutes(-10), scheduled.AddMinutes(-5), scheduled, scheduled.AddMilliseconds(200),
        };
        var counts = new List<WaitPileupCount>
        {
            new(scheduled.AddMinutes(-10), Clr, "Billing", 12),
            new(scheduled.AddMinutes(-5), Clr, "Billing", 12),
            new(scheduled.AddMilliseconds(20), Clr, "Billing", 12),
            new(scheduled.AddMilliseconds(450), Clr, "Billing", 12),
        };
        var window = new WaitPileupWindow(times, counts);

        var finding = Assert.Single(Grade(window, windowMinutes: 15));

        Assert.Equal(4, finding.RunCount);
        Assert.Equal(12, finding.FewestRequests);
    }

    [Fact]
    public void Read_ACollectionStampedBeforeItsRun_IsThatRuns_NotTheRunBeforeIt()
    {
        /* Runs a minute apart, each collection stamped 2 seconds before its run: the newest run's collection is nearer to it than to the run
           a minute before, so the newest run keeps it and the run before it keeps its own. */
        var window = Steady(T0.AddSeconds(-10), 12, runs: 5, skewSeconds: -2);

        var finding = Assert.Single(Grade(window));

        Assert.Equal(5, finding.RunCount);
        Assert.Equal(12, finding.FewestRequests);
    }

    [Theory]
    [InlineData(5, 5)]
    [InlineData(60, 60)]
    public void CountsFloor_IsTheOldestJudgedRunLessTheTolerance_AndTheCollectionsFromItGradeAsTheWholeLookback(int windowMinutes, int judgedRuns)
    {
        /* 60 runs a minute apart over the lookback, each with its rows stored 2 seconds before the run time the adapter hands back (Darling's
           log-at-the-end case). The oldest run sits half a second inside the window, so its rows sit 1.5 seconds outside it. */
        var newest = T0.AddSeconds(-59.5);
        var full = Steady(newest, 12, runs: 60);
        var oldestJudged = newest.AddMinutes(-(judgedRuns - 1));

        var floor = WaitPileupEvaluator.CountsFloor(full.RunTimes, T0, windowMinutes);

        Assert.NotNull(floor);
        Assert.Equal(oldestJudged - WaitPileupEvaluator.MatchTolerance(full.RunTimes), floor.Value);

        /* The counts from the floor on grade exactly as the whole lookback's: the oldest judged run still finds its rows, so it does not count 0. */
        var trimmed = new WaitPileupWindow(full.RunTimes, full.Counts.Where(c => c.CollectionTime >= floor.Value).ToList());
        Assert.Equal(judgedRuns, trimmed.Counts.Select(c => c.CollectionTime).Distinct().Count());
        var whole = ReadAt(full, windowMinutes)!;
        var part = ReadAt(trimmed, windowMinutes)!;
        Assert.Equal(judgedRuns, part.RunCount);
        Assert.Equal(12, part.FewestRequests[Clr]);
        Assert.Equal(whole.FewestRequests, part.FewestRequests);
    }

    [Fact]
    public void CountsFloor_ReachesTheFallbacksOldestRun_AndIsNullWithoutAnEvaluation()
    {
        /* Runs 3 minutes apart: 2 inside the 5-minute window, so the newest 3 are judged, the oldest 6m10s back, less half the cadence. */
        var slow = Steady(T0.AddSeconds(-10), 12, runs: 4, cadenceMinutes: 3);
        Assert.Equal<DateTime?>(T0.AddSeconds(-10).AddMinutes(-6).AddSeconds(-90), WaitPileupEvaluator.CountsFloor(slow.RunTimes, T0, 5));

        /* Two runs make no evaluation, so the counts need not be read. */
        Assert.Null(WaitPileupEvaluator.CountsFloor(Steady(T0.AddSeconds(-10), 12, runs: 2).RunTimes, T0, 5));
        Assert.Null(WaitPileupEvaluator.CountsFloor(Array.Empty<DateTime>(), T0, 5));
    }

    [Fact]
    public async Task TheWindowRead_IsHandedThePassTime_AndTheServersWindow()
    {
        var overrides = new AlertThresholdOverrideTests.MapOverrides();
        var server = AlertEngineTests.Harness.Snapshot().ServerKey;
        overrides.Values[(AlertThresholdKey.WaitPileupWindowMinutes, server, null)] = 10;
        var h = new AlertEngineTests.Harness { Overrides = overrides };
        h.Settings.WaitPileupEnabled = true;
        h.Adapter.WaitPileup = Steady(h.Now.AddSeconds(-10), 12, runs: 12);

        await h.Build().EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());

        /* The read floors its counts on the runs the evaluator judges at this time and window, so it is handed the same two. */
        Assert.Equal<DateTime?>(h.Now, h.Adapter.LastWaitPileupNow);
        Assert.Equal<int?>(10, h.Adapter.LastWaitPileupWindowMinutes);
        Assert.Equal<int?>(WaitPileupEvaluator.ReadLookbackMinutes, h.Adapter.LastWaitPileupLookbackMinutes);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public void Read_TheFewestRunIsGraded_NotTheNewestOrTheAverage()
    {
        /* 30 now, but 9 two minutes ago: the pile-up did not hold the bar the whole window. */
        var reading = ReadAt(PerRun(T0.AddSeconds(-10), Clr, 30, 30, 9, 30, 30))!;

        Assert.Equal(9, reading.FewestRequests[Clr]);
        Assert.Equal(30, reading.NewestRequests[Clr]);
        Assert.Empty(WaitPileupEvaluator.Evaluate(reading, 10, 20));
    }

    [Fact]
    public void Read_AWaitMissingFromOneRun_IsNotACandidate()
    {
        var times = Enumerable.Range(0, 5).Select(i => T0.AddSeconds(-10).AddMinutes(-i)).ToList();
        var counts = times
            .Where((_, i) => i != 2)
            .Select(t => new WaitPileupCount(t.AddSeconds(-2), Clr, "Billing", 40))
            /* the run without CLR stored another wait, so its collection exists */
            .Append(new WaitPileupCount(times[2].AddSeconds(-2), "PAGEIOLATCH_SH", "Billing", 1))
            .ToList();

        var reading = ReadAt(new WaitPileupWindow(times, counts))!;

        Assert.False(reading.FewestRequests.ContainsKey(Clr));
        Assert.Empty(WaitPileupEvaluator.Evaluate(reading, 10, 20));
    }

    [Fact]
    public void Read_ARunThatStoredNoWaitingRequest_CountsZero_AndNeverBorrowsANeighboursCollection()
    {
        /* The third run stored nothing (-1): it must not take the 40 of the run a minute before or after it. */
        var findings = Grade(PerRun(T0.AddSeconds(-10), Clr, 40, 40, -1, 40, 40));

        Assert.Empty(findings);
    }

    [Theory]
    [InlineData(-3)]   /* the rows a little before the run time the adapter hands back (Darling's start is the log time less the measured duration) */
    [InlineData(25)]   /* any distance under half the cadence */
    [InlineData(0)]
    public void Read_EachRunTakesItsNearestCollection_OnEitherSideOfTheRunTime(double skewSeconds)
    {
        var reading = ReadAt(Steady(T0.AddSeconds(-35), 12, skewSeconds: skewSeconds))!;

        Assert.Equal(12, reading.FewestRequests[Clr]);
        Assert.Equal(T0.AddSeconds(-35).AddSeconds(skewSeconds), reading.NewestCollectionTime);
        Assert.Single(WaitPileupEvaluator.Evaluate(reading, 10, 20));
    }

    [Fact]
    public void Read_RunTimesMoreThanHalfACadenceAfterTheirRows_LeaveTheNewestRunWithNothing_WhichIsWhyTheAdaptersHandBackTheStart()
    {
        /* A Darling run logged when it ends, 35 seconds after its rows at a 1-minute cadence: each run is nearer the NEXT run's rows, and the newest run
           has none, so it counts 0 and a standing pile-up would read as cleared. The evaluator cannot tell this from a quiet run; the adapters prevent it
           by handing back the run's start (DarlingAlertReadAdapter.WaitPileupRunsSql takes duration_ms off the log time). */
        var reading = ReadAt(Steady(T0.AddSeconds(-10), 40, runs: 8, skewSeconds: -35))!;

        Assert.Empty(WaitPileupEvaluator.Evaluate(reading, 10, 20));
    }

    [Fact]
    public void Read_ACollectionOfARunNotLoggedYet_IsIgnored()
    {
        /* Darling logs at the end, so the newest rows can be in the store before their run is: they belong to no judged run. */
        var window = Steady(T0.AddSeconds(-50), 5);
        window = window with { Counts = window.Counts.Append(new WaitPileupCount(T0.AddSeconds(5), Clr, "Billing", 500)).ToList() };

        var reading = ReadAt(window)!;

        Assert.Equal(5, reading.FewestRequests[Clr]);
        Assert.Equal(5, reading.NewestRequests[Clr]);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    public void Read_FewerThanThreeRuns_IsNotAnObservation_EvenOnAHugePileUp(int runs)
    {
        Assert.Null(ReadAt(Steady(T0.AddSeconds(-10), 500, runs: runs)));
        Assert.Null(WaitPileupEvaluator.Read(null, T0, 5, null));
        Assert.Empty(WaitPileupEvaluator.Evaluate(null, 10, 20));
    }

    [Fact]
    public void Read_RunsOutsideTheWindow_AreNotJudged()
    {
        /* Five runs inside the 5 minutes at 12, three older ones at 0: the old quiet does not hold the pile-up back. */
        var reading = ReadAt(PerRun(T0.AddSeconds(-10), Clr, 12, 12, 12, 12, 12, 0, 0, 0))!;

        Assert.Equal(5, reading.RunCount);
        Assert.Equal(12, reading.FewestRequests[Clr]);
        Assert.Equal(4, reading.SpanMinutes);
        Assert.Equal(T0.AddSeconds(-10), reading.NewestRunTime);
    }

    [Fact]
    public void Read_TheWindowSettingDecidesHowManyRunsAreJudged()
    {
        /* A dip to 3 seven minutes ago: outside the 5-minute window, inside a 10-minute one. */
        var window = PerRun(T0.AddSeconds(-10), Clr, 12, 12, 12, 12, 12, 12, 12, 3, 12, 12, 12);

        Assert.Single(Grade(window, windowMinutes: 5));
        Assert.Empty(Grade(window, windowMinutes: 10));
        Assert.Equal(10, ReadAt(window, windowMinutes: 10)!.RunCount);
    }

    [Fact]
    public void Read_ASparseCollector_FallsBackToTheNewestThree()
    {
        var reading = ReadAt(Steady(T0.AddSeconds(-10), 15, runs: 4, cadenceMinutes: 3.5))!;

        Assert.Equal(3, reading.RunCount);
        Assert.Equal(7, reading.SpanMinutes);
        Assert.Single(WaitPileupEvaluator.Evaluate(reading, 10, 20));
    }

    [Fact]
    public void Read_TheNewestThreeNotAllInsideTheFallbackWindow_IsNotAnObservation()
    {
        var times = new[] { T0.AddSeconds(-20), T0.AddMinutes(-2), T0.AddMinutes(-11), T0.AddMinutes(-12) };
        var window = new WaitPileupWindow(times, times.Select(t => new WaitPileupCount(t, Clr, "Billing", 50)).ToList());

        Assert.Null(ReadAt(window));
    }

    [Theory]
    [InlineData("LCK_M_X")]
    [InlineData("LCK_M_S")]
    [InlineData("lck_m_ix")]
    [InlineData("WAITFOR")]
    [InlineData("BROKER_RECEIVE_WAITFOR")]
    [InlineData("SP_SERVER_DIAGNOSTICS_SLEEP")]
    [InlineData("BACKUPIO")]
    public void Read_ExcludedWaits_AreNotCounted(string wait)
    {
        Assert.True(WaitPileupEvaluator.IsExcludedWait(wait));
        Assert.Empty(Grade(Steady(T0.AddSeconds(-10), 200, wait: wait)));
    }

    [Fact]
    public void LockWaits_AreLeftOutByOnePrefixEntry_SoTurningThemBackOnIsOneLine()
    {
        Assert.Contains("LCK_M_", WaitPileupEvaluator.ExcludedWaitTypePrefixes);
        Assert.Single(WaitPileupEvaluator.ExcludedWaitTypePrefixes);
        Assert.False(WaitPileupEvaluator.IsExcludedWait(Clr));
        Assert.False(WaitPileupEvaluator.IsExcludedWait("PAGEIOLATCH_SH"));
        Assert.True(WaitPileupEvaluator.IsExcludedWait(null));
        Assert.True(WaitPileupEvaluator.IsExcludedWait("  "));
    }

    [Fact]
    public void Read_ATrailingSpaceOrOtherCase_IsTheSameWait()
    {
        var times = Enumerable.Range(0, 5).Select(i => T0.AddSeconds(-10).AddMinutes(-i)).ToList();
        var counts = times
            .SelectMany(t => new[]
            {
                new WaitPileupCount(t, Clr + " ", "Billing", 6),
                new WaitPileupCount(t, "clr_manual_event", "Archive", 6),
            })
            .ToList();

        var finding = Assert.Single(Grade(new WaitPileupWindow(times, counts)));

        Assert.Equal(12, finding.FewestRequests);
    }

    [Fact]
    public void Read_RequestsInAnExcludedDatabase_AreNotCounted()
    {
        var times = Enumerable.Range(0, 5).Select(i => T0.AddSeconds(-10).AddMinutes(-i)).ToList();
        var counts = times
            .SelectMany(t => new[]
            {
                new WaitPileupCount(t, Clr, "Billing", 8),
                new WaitPileupCount(t, Clr, "Archive", 8),
            })
            .ToList();
        var window = new WaitPileupWindow(times, counts);

        Assert.Equal(16, Assert.Single(Grade(window)).FewestRequests);
        Assert.Empty(Grade(window, excluded: new[] { "Archive" }));
    }

    [Fact]
    public void Read_ARunWhoseEveryRowIsExcluded_CountsZero()
    {
        /* The third run stored only lock waits: its collection exists, so it is that run's, and it holds no counted request. */
        var times = Enumerable.Range(0, 5).Select(i => T0.AddSeconds(-10).AddMinutes(-i)).ToList();
        var counts = times
            .Select((t, i) => i == 2 ? new WaitPileupCount(t, "LCK_M_X", "Billing", 30) : new WaitPileupCount(t, Clr, "Billing", 30))
            .ToList();

        Assert.Empty(Grade(new WaitPileupWindow(times, counts)));
    }

    [Fact]
    public void TheIncident_NineteenSessionsOnClrManualEvent_SomeMomentarilyNotWaiting_FiresWarning()
    {
        /* 2026-12-01: 19 sessions of one procedure on CLR_MANUAL_EVENT for 13 to 21 minutes. In a snapshot a few of them sit between
           two waits (no wait type, or a scheduler yield), so a collection shows fewer than 19. The fewest is still over the bar of 10. */
        var times = Enumerable.Range(0, 5).Select(i => T0.AddSeconds(-10).AddMinutes(-i)).ToList();
        var onClr = new[] { 19, 17, 18, 16, 19 };
        var counts = times
            .SelectMany((t, i) => new[]
            {
                new WaitPileupCount(t.AddSeconds(-2), Clr, "Billing", onClr[i]),
                new WaitPileupCount(t.AddSeconds(-2), "SOS_SCHEDULER_YIELD", "Billing", 19 - onClr[i]),
            })
            .Where(c => c.Requests > 0)
            .ToList();

        var finding = Assert.Single(Grade(new WaitPileupWindow(times, counts)));

        Assert.Equal(Clr, finding.WaitType);
        Assert.Equal(AlertSeverityLevel.Warning, finding.Severity);
        Assert.Equal(16, finding.FewestRequests);
        Assert.Equal(19, finding.NewestRequests);
        Assert.Equal("16 or more active requests waiting on CLR_MANUAL_EVENT in each of the last 5 collections (4 minutes).", finding.Summary);
        Assert.Equal("16 requests on CLR_MANUAL_EVENT", finding.CurrentValueText);
        Assert.Equal("10 requests", finding.ThresholdText);
    }

    [Fact]
    public void Evaluate_OrdersCriticalFirst_ThenMostRequests_ThenName()
    {
        var times = Enumerable.Range(0, 5).Select(i => T0.AddSeconds(-10).AddMinutes(-i)).ToList();
        var counts = times
            .SelectMany(t => new[]
            {
                new WaitPileupCount(t, "PAGEIOLATCH_SH", "Billing", 12),
                new WaitPileupCount(t, Clr, "Billing", 25),
                new WaitPileupCount(t, "ASYNC_NETWORK_IO", "Billing", 15),
                new WaitPileupCount(t, "WRITELOG", "Billing", 12),
            })
            .ToList();

        var findings = Grade(new WaitPileupWindow(times, counts));

        Assert.Equal(new[] { Clr, "ASYNC_NETWORK_IO", "PAGEIOLATCH_SH", "WRITELOG" }, findings.Select(f => f.WaitType));
        Assert.Equal(AlertSeverityLevel.Critical, findings[0].Severity);
        Assert.Equal(20, findings[0].BarCrossed);
        Assert.Equal(10, findings[1].BarCrossed);
    }

    [Fact]
    public void ClampBarsAndWindow_AreTheEnginesRules()
    {
        Assert.Equal((10, 20), WaitPileupEvaluator.ClampBars(10, 20));
        Assert.Equal((10, 10), WaitPileupEvaluator.ClampBars(10, 3));
        Assert.Equal((1, 20), WaitPileupEvaluator.ClampBars(0, 20));
        Assert.Equal(3, WaitPileupEvaluator.ClampWindow(1));
        Assert.Equal(60, WaitPileupEvaluator.ClampWindow(500));
        Assert.Equal(5, WaitPileupEvaluator.ClampWindow(5));
    }

    [Fact]
    public void BuildDetail_GroupsTheRequestsOnTheWait_ByHashThenText_AndLeavesOutExcludedDatabases()
    {
        var requests = new List<WaitPileupRequest>
        {
            new(Clr, "Billing", "app_user", "BillingService", "0xAA", "EXEC dbo.usp_Calc @Id = 1", 900_000),
            new(Clr, "Billing", "app_user", "BillingService", "0xAA", "EXEC dbo.usp_Calc @Id = 2", 1_200_000),
            new(Clr, "Billing", "app_user", "BillingService", "0xAA", "EXEC dbo.usp_Calc @Id = 3", 800_000),
            new(Clr, "Billing", "report_user", "Reports", null, "SELECT 1", 60_000),
            new(Clr, "Archive", "app_user", "BillingService", "0xBB", "SELECT 2", 5_000_000),
            new("PAGEIOLATCH_SH", "Billing", "app_user", "BillingService", "0xCC", "SELECT 3", 7_000_000),
        };

        var detail = WaitPileupEvaluator.BuildDetail(Clr, requests, new[] { "Archive" })!;

        Assert.Equal(4, detail.Requests);
        Assert.Equal(1_200_000, detail.LongestElapsedMs);
        Assert.Equal(("0xAA", 3, (string?)"EXEC dbo.usp_Calc @Id = 1"), detail.TopStatements[0]);
        Assert.Equal(("SELECT 1", 1, (string?)"SELECT 1"), detail.TopStatements[1]);
        Assert.Equal(new[] { ("Billing", 4) }, detail.TopDatabases);
        Assert.Equal(new[] { ("app_user", 3), ("report_user", 1) }, detail.TopLogins);
        Assert.Equal(new[] { ("BillingService", 3), ("Reports", 1) }, detail.TopPrograms);
        Assert.Null(WaitPileupEvaluator.BuildDetail("WRITELOG", requests, null));
    }

    /* ---------------- the engine ---------------- */

    [Fact]
    public async Task Disabled_ReadsNothingAndFiresNothing()
    {
        var h = new AlertEngineTests.Harness();
        h.Adapter.WaitPileup = Steady(h.Now.AddSeconds(-10), 50);

        await h.Build().EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());

        Assert.Equal(0, h.Adapter.WaitPileupReads);
        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task BelowTheWarningBar_StaysSilent_AndAsksForTheSixtyMinuteLookback()
    {
        var h = Armed();
        h.Adapter.WaitPileup = Steady(h.Now.AddSeconds(-10), 9);

        await h.Build().EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());

        Assert.Equal(1, h.Adapter.WaitPileupReads);
        Assert.Equal(60, h.Adapter.LastWaitPileupLookbackMinutes);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Null(h.Adapter.LastWaitPileupRequestsCollection);
    }

    [Fact]
    public async Task AtTheWarningBar_FiresWarning_WithTheTextsAndTheCard()
    {
        var h = Armed();
        var newestRun = h.Now.AddSeconds(-10);
        h.Settings.ExcludedDatabasesList.Add("Reporting");
        h.Adapter.WaitPileup = Steady(newestRun, 12);
        h.Adapter.WaitPileupRequests = Enumerable.Range(1, 12)
            .Select(i => new WaitPileupRequest(Clr, "Billing", "app_user", "BillingService", "0xAA", "EXEC dbo.usp_Calc", i * 60_000L))
            .ToList();

        await h.Build().EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Wait Pile-up", fired.MetricName);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Severity);
        Assert.Equal(12.0, fired.NumericCurrentValue);
        Assert.Equal(10.0, fired.NumericThresholdValue);
        Assert.Equal("12 requests on CLR_MANUAL_EVENT", fired.CurrentValue);
        Assert.Equal("10 requests", fired.ThresholdValue);
        Assert.Equal("12 or more active requests waiting on CLR_MANUAL_EVENT in each of the last 5 collections (4 minutes).", fired.ShortMessage);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Context!.SeverityOverride);
        Assert.Equal(Clr, fired.Context.WaitType);
        Assert.False(fired.Muted);

        /* The card's requests come from exactly the collection matched to the newest run. */
        Assert.Equal(newestRun.AddSeconds(-2), h.Adapter.LastWaitPileupRequestsCollection);
        Assert.Equal(new[] { Clr }, h.Adapter.LastWaitPileupRequestsWaitTypes);
        /* #10752: the alert's excluded databases go to the read, which applies them ahead of its cap. */
        Assert.Equal(new[] { "Reporting" }, h.Adapter.LastWaitPileupRequestsExcludedDatabases);

        var item = Assert.Single(fired.Context.Details, d => d.Heading == Clr);
        Assert.Contains(("Active requests", "12 now, at least 12 in each of the last 5 collections (4 min)"), item.Fields);
        Assert.Contains(("Severity", "WARNING"), item.Fields);
        Assert.Contains(("Longest elapsed", "12m 0s"), item.Fields);
        Assert.Contains(("Statement 1", "12 requests: EXEC dbo.usp_Calc"), item.Fields);
        Assert.Contains(("Databases", "Billing (12)"), item.Fields);
        Assert.Contains(("Logins", "app_user (12)"), item.Fields);
        Assert.Contains(("Programs", "BillingService (12)"), item.Fields);
    }

    [Fact]
    public async Task AtTheCriticalBar_FiresCritical_AgainstTheCriticalBar()
    {
        var h = Armed();
        h.Adapter.WaitPileup = Steady(h.Now.AddSeconds(-10), 20);

        await h.Build().EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Context!.SeverityOverride);
        Assert.Equal(20.0, fired.NumericThresholdValue);
        Assert.Equal("20 requests", fired.ThresholdValue);
    }

    [Fact]
    public async Task TwoWaitsOverTheBar_AreOneAlert_WithOneItemEach_TheWorstFirst()
    {
        var h = Armed();
        var times = Enumerable.Range(0, 5).Select(i => h.Now.AddSeconds(-10).AddMinutes(-i)).ToList();
        h.Adapter.WaitPileup = new WaitPileupWindow(times, times
            .SelectMany(t => new[] { new WaitPileupCount(t, "PAGEIOLATCH_SH", "Billing", 11), new WaitPileupCount(t, Clr, "Billing", 22) })
            .ToList());

        await h.Build().EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.Equal("22 requests on CLR_MANUAL_EVENT, 11 requests on PAGEIOLATCH_SH", fired.CurrentValue);
        Assert.Equal(Clr, fired.Context!.WaitType);
        Assert.Equal(new[] { Clr, "PAGEIOLATCH_SH" },
            fired.Context.Details.Where(d => d.Heading is Clr or "PAGEIOLATCH_SH").Select(d => d.Heading));
        Assert.Equal(new[] { Clr, "PAGEIOLATCH_SH" }, h.Adapter.LastWaitPileupRequestsWaitTypes);
    }

    /// <summary>
    /// #13698: a run that did not read a database says nothing about it. <paramref name="billing"/> is what each run, newest first and a minute
    /// apart, found in Billing: a request count, or x for a run that did not read it. Every run read the quiet Crm.
    /// </summary>
    [Theory]
    [InlineData("12 x 12 12 12", 12)]
    [InlineData("x 14 12 13 12", 12)]
    [InlineData("x x 12 12 x 12", 12)]                      /* An older run gives the third capture. */
    [InlineData("x x 12 12 x 0", null)]                     /* And counts when it was quiet. */
    [InlineData("x 0 12 12 12", null)]                      /* Read and quiet, though it was busy before. */
    [InlineData("0 x 12 12 12", null)]
    [InlineData("x x 12 x x", null)]                        /* One busy capture does not page by standing for other runs. */
    [InlineData("x x x x x x x x x x 12 12 12", 12)]        /* The last capture is 10 minutes old. */
    [InlineData("x x x x x x x x x x x 12 12 12", null)]    /* 11 minutes. */
    public void Read_ARunThatDidNotReadADatabase_IsLeftOutForIt(string billing, int? expected)
    {
        const int server = 1;
        var reach = new SnapshotPassReach();
        for (var pass = 300; pass > 0; pass--)
        {
            reach.PassEnded(server, ["Billing", "Crm"], ["Crm"], T0.AddMinutes(-20).AddSeconds(-10 * pass), storedRows: false);
        }

        Assert.InRange(reach.PartialPasses(server).Count, 0, 120);

        var found = billing.Split(' ');
        var times = found.Select((_, i) => T0.AddMinutes(-i)).ToList();
        var counts = new List<WaitPileupCount>();
        for (var i = found.Length - 1; i >= 0; i--)
        {
            var collected = times[i].AddSeconds(2);
            var requests = found[i] == "x" ? 0 : int.Parse(found[i], System.Globalization.CultureInfo.InvariantCulture);
            if (requests > 0)
            {
                counts.Add(new WaitPileupCount(collected, Clr, "Billing", requests));
            }

            reach.PassEnded(server, ["Billing", "Crm"], found[i] == "x" ? ["Crm"] : ["Billing", "Crm"], collected, storedRows: requests > 0);
        }

        Assert.Equal(expected, Grade(new WaitPileupWindow(times, counts, reach.PartialPasses(server))).SingleOrDefault()?.FewestRequests);

        /* A server whose passes stopped leaves the record when another one's pass ends. */
        reach.PassEnded(server + 1, ["Crm"], ["Crm"], T0.AddHours(3), storedRows: false);
        Assert.Empty(reach.PartialPasses(server));
    }

    /// <summary>#13667: the read before a database's newest one stays its own when other runs pass the database by.</summary>
    [Fact]
    public void TheReach_KeepsTheLastTwoReadsOfEachDatabase()
    {
        var reach = new SnapshotPassReach();
        string[][] runs = [["Billing", "Crm"], ["Crm"], ["Billing"], ["Crm"]];
        for (var i = 0; i < runs.Length; i++)
        {
            reach.PassEnded(1, ["Billing", "Crm", "Hr"], runs[i], T0.AddMinutes(i), storedRows: false);
        }

        var (newest, before) = reach.LastTwoReads(1)!.Value;
        Assert.Equal<(DateTime?, DateTime?)>((T0.AddMinutes(2), T0), (newest["Billing"], before["billing"]));
        Assert.Equal<(DateTime?, DateTime?)>((T0.AddMinutes(3), T0.AddMinutes(1)), (newest["Crm"], before["Crm"]));
        Assert.Equal<(DateTime?, DateTime?)>((null, null), (newest["Hr"], before["Hr"]));
    }

    [Fact]
    public async Task TheCard_WhenTheNewestRunDidNotReadTheBusyDatabase_ListsItsLastCapture()
    {
        var h = Armed();
        var newestRun = h.Now.AddSeconds(-10);
        var times = Enumerable.Range(0, 5).Select(i => newestRun.AddMinutes(-i)).ToList();
        var counts = times.Select(t => new WaitPileupCount(t, Clr, "Crm", 3)).ToList();
        counts.AddRange(times.Skip(1).Select((t, i) => new WaitPileupCount(t, Clr, "Billing", i == 0 ? 14 : 12)));
        /* #13775: a second wait piles up in Crm alone. Billing's last capture holds two requests on it that no other run saw. */
        counts.AddRange(times.Select(t => new WaitPileupCount(t, "PAGEIOLATCH_SH", "Crm", 11)));
        counts.Add(new WaitPileupCount(times[1], "PAGEIOLATCH_SH", "Billing", 2));
        var reach = new SnapshotPassReach();
        reach.PassEnded(1, ["Billing", "Crm"], ["Crm"], newestRun, storedRows: true);
        h.Adapter.WaitPileup = new WaitPileupWindow(times, counts, reach.PartialPasses(1));

        static IEnumerable<WaitPileupRequest> Requests(string database, int count, string wait = Clr) =>
            Enumerable.Range(1, count).Select(i => new WaitPileupRequest(wait, database, "app_user", "BillingService", "0xAA", "EXEC dbo.usp_Calc", i * 60_000L));
        h.Adapter.WaitPileupRequestsByCollection = new()
        {
            [times[0]] = [.. Requests("Crm", 3), .. Requests("Crm", 11, "PAGEIOLATCH_SH")],
            [times[1]] = [.. Requests("Billing", 14), .. Requests("Crm", 3), .. Requests("Billing", 2, "PAGEIOLATCH_SH"), .. Requests("Crm", 11, "PAGEIOLATCH_SH")],
        };

        await h.Build().EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());

        var details = Assert.Single(h.Deliverer.Outcomes).Context!.Details;
        var item = Assert.Single(details, d => d.Heading == Clr);
        Assert.Contains(("Active requests", "17 now, at least 15 in each of the last 5 collections (4 min)"), item.Fields);
        Assert.Contains(("Databases", "Billing (14), Crm (3)"), item.Fields);
        Assert.Contains(("Databases", "Crm (11)"), Assert.Single(details, d => d.Heading == "PAGEIOLATCH_SH").Fields);
    }

    [Fact]
    public async Task AFailedRequestsRead_StillFires_WithoutTheLists_AndIsCounted()
    {
        var counter = new AlertReadFailureCounter(() => new DateTime(2026, 9, 5, 8, 0, 0, DateTimeKind.Utc));
        var h = new AlertEngineTests.Harness { ReadFailures = counter };
        h.Settings.WaitPileupEnabled = true;
        h.Adapter.WaitPileup = Steady(h.Now.AddSeconds(-10), 12);
        h.Adapter.ThrowOnWaitPileupRequests = true;

        await h.Build().EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        var item = Assert.Single(fired.Context!.Details, d => d.Heading == Clr);
        Assert.DoesNotContain(item.Fields, f => f.Item1 == "Longest elapsed");
        var reading = counter.ReadFor(AlertEngineTests.Harness.Snapshot().ServerKey);
        Assert.Equal(1, reading.ServerReadFailures);
        Assert.Equal("wait pile-up requests", reading.LastFailureRead);
    }

    [Fact]
    public async Task AFailedWindowRead_FiresNothing_AndIsCounted()
    {
        var counter = new AlertReadFailureCounter(() => new DateTime(2026, 9, 5, 8, 0, 0, DateTimeKind.Utc));
        var h = new AlertEngineTests.Harness { ReadFailures = counter };
        h.Settings.WaitPileupEnabled = true;
        h.Adapter.ThrowOnWaitPileup = true;

        await h.Build().EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Equal("wait pile-up", counter.ReadFor(AlertEngineTests.Harness.Snapshot().ServerKey).LastFailureRead);
    }

    [Fact]
    public async Task ConfiguredBarsAndWindow_GovernTheGrade()
    {
        var h = Armed();
        h.Settings.WaitPileupWarningRequests = 3;
        h.Settings.WaitPileupCriticalRequests = 5;
        h.Adapter.WaitPileup = Steady(h.Now.AddSeconds(-10), 4);

        await h.Build().EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Severity);
        Assert.Equal(3.0, fired.NumericThresholdValue);
    }

    [Fact]
    public async Task APerServerOverride_GovernsTheGrade_AndTheWindow()
    {
        var overrides = new AlertThresholdOverrideTests.MapOverrides();
        var server = AlertEngineTests.Harness.Snapshot().ServerKey;
        overrides.Values[(AlertThresholdKey.WaitPileupWarningRequests, server, null)] = 5;
        overrides.Values[(AlertThresholdKey.WaitPileupCriticalRequests, server, null)] = 7;
        overrides.Values[(AlertThresholdKey.WaitPileupWindowMinutes, server, null)] = 10;
        var h = new AlertEngineTests.Harness { Overrides = overrides };
        h.Settings.WaitPileupEnabled = true;
        h.Adapter.WaitPileup = Steady(h.Now.AddSeconds(-10), 6, runs: 12);

        await h.Build().EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Severity);
        Assert.Equal(5.0, fired.NumericThresholdValue);
        Assert.Equal("6 or more active requests waiting on CLR_MANUAL_EVENT in each of the last 10 collections (9 minutes).", fired.ShortMessage);
    }

    [Fact]
    public async Task Cooldown_HoldsARepeat_AndTheSameNewestRunNeverFiresTwice()
    {
        var h = Armed();
        var engine = h.Build();
        var first = h.Now.AddSeconds(-10);

        h.Adapter.WaitPileup = Steady(first, 15);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* Inside the cooldown, even with a newer run. */
        h.Now = h.Now.AddMinutes(1);
        h.Adapter.WaitPileup = Steady(h.Now.AddSeconds(-10), 15);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* Cooldown elapsed, but the store hands back the SAME newest run (the fallback still judges it): not a fresh observation. */
        h.Now = h.Now.AddMinutes(6);
        h.Adapter.WaitPileup = Steady(first, 15);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* Cooldown elapsed and a newer run: fires again. */
        h.Now = h.Now.AddMinutes(1);
        h.Adapter.WaitPileup = Steady(h.Now.AddSeconds(-10), 15);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task EveryChannelFailed_IsTriedAgainOnTheSameRun_AfterAMinute()
    {
        /* #4752 / the #10179 lesson: a fire nobody received forgets the run marker, so the retry does not wait for a newer run. */
        var h = Armed();
        h.Deliverer.Report = _ => FailedByWebhook();
        var engine = h.Build();
        h.Adapter.WaitPileup = Steady(h.Now.AddSeconds(-10), 15);

        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddSeconds(30);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddSeconds(31);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        /* Delivered on a later try: from here the same run is reported, so it stays quiet. */
        h.Deliverer.Report = _ => DeliveredByWebhook();
        h.Now = h.Now.AddSeconds(121);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Equal(3, h.Deliverer.Outcomes.Count);

        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task AnObservedQuietWindow_ClearsAStandingAlert_Once()
    {
        var h = Armed();
        var engine = h.Build();
        h.Adapter.WaitPileup = Steady(h.Now.AddSeconds(-10), 15);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* Two runs is not an observation: nothing cleared. */
        h.Now = h.Now.AddMinutes(6);
        h.Adapter.WaitPileup = Steady(h.Now.AddSeconds(-10), 0, runs: 2);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Empty(h.Resolutions);

        h.Now = h.Now.AddMinutes(1);
        h.Adapter.WaitPileup = Steady(h.Now.AddSeconds(-10), 3);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        var resolution = Assert.Single(h.Resolutions);
        Assert.Equal("Wait Pile-up Cleared", resolution.Title);
        Assert.Equal("SRV-A: No wait type held the Wait Pile-up bar in every one of the last 5 collections", resolution.Message);

        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Single(h.Resolutions);
    }

    [Fact]
    public async Task AStandingAlert_UnevaluatedForThirtyMinutes_ResolvesWithTheReason()
    {
        var h = Armed();
        var engine = h.Build();
        h.Adapter.WaitPileup = Steady(h.Now.AddSeconds(-10), 15);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Adapter.WaitPileup = WaitPileupWindow.Empty;
        h.Now = h.Now.AddMinutes(29);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Empty(h.Resolutions);

        h.Now = h.Now.AddMinutes(1);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        var resolution = Assert.Single(h.Resolutions);
        Assert.Equal("Wait Pile-up Cleared", resolution.Title);
        Assert.StartsWith("SRV-A: Wait Pile-up alert resolved - no fresh active query snapshots for 30 minutes", resolution.Message, StringComparison.Ordinal);

        h.Now = h.Now.AddMinutes(30);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Single(h.Resolutions);
    }

    /// <summary>
    /// #13775: runs of an Azure SQL Database server a minute apart, newest first. <paramref name="billing"/> is what each found on
    /// CLR_MANUAL_EVENT in Billing, or x when it did not read Billing. <paramref name="crm"/> is the same in every run.
    /// </summary>
    private static WaitPileupWindow PerDatabase(DateTime newestRun, string billing, string crm = "0", string crmWait = Clr)
    {
        var found = billing.Split(' ');
        var times = found.Select((_, i) => newestRun.AddMinutes(-i)).ToList();
        var counts = new List<WaitPileupCount>();
        var partial = new List<SnapshotPassReach.PartialPass>();
        for (var i = 0; i < found.Length; i++)
        {
            var missed = new List<string>();
            foreach (var (database, wait, requests) in new[] { ("Billing", Clr, found[i]), ("Crm", crmWait, crm) })
            {
                if (requests == "x")
                {
                    missed.Add(database);
                }
                else if (requests != "0")
                {
                    counts.Add(new WaitPileupCount(times[i], wait, database, int.Parse(requests, System.Globalization.CultureInfo.InvariantCulture)));
                }
            }

            if (missed.Count > 0)
            {
                partial.Add(new SnapshotPassReach.PartialPass(times[i], missed));
            }
        }

        return new WaitPileupWindow(times, counts, partial);
    }

    /// <summary>
    /// #13775: each pair is Billing and Crm (see <see cref="PerDatabase"/>) when the alert fires, 6 minutes later, and from 29 minutes on.
    /// <paramref name="named"/> is the one database unread for the whole limit, if any.
    /// </summary>
    [Theory]
    [InlineData("30 30 30 30 30", "0", "x x 30 x 30", "0", "x x 30 x 30", "0", "Billing")]     /* Two runs read it. */
    [InlineData("30 30 30 30 30", "0", "x x x x x x x x x x x 30 30 30", "0", "x x x x x x x x x x x 30 30 30", "0", "Billing")]   /* Too long ago. */
    [InlineData("30 30 30 30 30", "0", "x x x x x x x x x x x x x x x x", "0", "x x x x x x x x x x x x x x x x", "0", "Billing")] /* None: no row at all. */
    [InlineData("30 30 30 30 30", "0", "x x 30 x 30", "0", "x x", "0", "Billing")]             /* Then too few runs for an evaluation. */
    [InlineData("6 6 6 6 6", "6", "x x x x x", "6", "x x x x x", "x", "Billing")]              /* Both hold the bar together and go unread in turn. */
    [InlineData("12 12 12 12 12", "0", "x x 6 x 6", "5", "x x 6 x 6", "x", "Billing")]         /* The second one piled up while the first was unread. */
    [InlineData("6 6 6 6 6", "6", "x x x x x", "6", "6 6 6 6 6", "x", null)]                   /* They took turns. */
    public async Task AStandingAlert_WhoseDatabaseTheRunsCouldNotRead_StaysOpen_AndResolvesWithTheReasonAtTheLimit(
        string billing, string crm, string billingThen, string crmThen, string billingLast, string crmLast, string? named)
    {
        var h = Armed();
        var engine = h.Build();
        h.Adapter.WaitPileup = PerDatabase(h.Now.AddSeconds(-10), billing, crm);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        foreach (var (minutes, b, c) in new[] { (6, billingThen, crmThen), (23, billingLast, crmLast) })
        {
            h.Now = h.Now.AddMinutes(minutes);
            h.Adapter.WaitPileup = PerDatabase(h.Now.AddSeconds(-10), b, c);
            await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
            Assert.Empty(h.Resolutions);
        }

        for (var i = 0; i < 2; i++)
        {
            h.Now = h.Now.AddMinutes(1);
            h.Adapter.WaitPileup = PerDatabase(h.Now.AddSeconds(-10), billingLast, crmLast);
            await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
            var resolution = Assert.Single(h.Resolutions);
            Assert.Equal("Wait Pile-up Cleared", resolution.Title);
            Assert.Equal(named, new[] { "Billing", "Crm" }.SingleOrDefault(d => resolution.Message.Contains(d, StringComparison.Ordinal)));
            Assert.Contains(Clr, resolution.Message, StringComparison.Ordinal);
        }

        Assert.Single(h.Deliverer.Outcomes);
    }

    /// <summary>#13775: the held alert clears as ever once a run finds the database under the bar (a dropped one looks quiet), or once it is
    /// excluded or the bar is raised over it.</summary>
    [Theory]
    [InlineData("0 0 0 x x", false, 10)]
    [InlineData("x 0 0 x x", false, 10)]
    [InlineData("x x x x x x x x x x x 3 3 3", false, 10)]
    [InlineData("x x 30 x 30", true, 10)]
    [InlineData("x x 30 x 30", false, 40)]
    public async Task AStandingAlert_HeldForAnUnreadDatabase_ClearsWhenItIsReadAndQuiet_OrExcluded(string then, bool excluded, int warningBar)
    {
        var h = Armed();
        var engine = h.Build();
        h.Adapter.WaitPileup = PerDatabase(h.Now.AddSeconds(-10), "30 30 30 30 30");
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());

        h.Now = h.Now.AddMinutes(6);
        h.Adapter.WaitPileup = PerDatabase(h.Now.AddSeconds(-10), "x x 30 x 30");
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Empty(h.Resolutions);

        if (excluded)
        {
            h.Settings.ExcludedDatabasesList.Add("Billing");
        }

        h.Settings.WaitPileupWarningRequests = warningBar;
        h.Now = h.Now.AddMinutes(3);
        h.Adapter.WaitPileup = PerDatabase(h.Now.AddSeconds(-10), then);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Equal(
            "SRV-A: No wait type held the Wait Pile-up bar in every one of the last 5 collections", Assert.Single(h.Resolutions).Message);
    }

    /// <summary>#13775: a pile-up in another database fires while the first one is unread, and its end does not clear the first.</summary>
    [Theory]
    [InlineData(Clr)]
    [InlineData("PAGEIOLATCH_SH")]
    public async Task APileupElsewhere_StillFires_AndItsEndLeavesTheUnreadDatabasesAlertOpen(string crmWait)
    {
        var h = Armed();
        var engine = h.Build();
        h.Adapter.WaitPileup = PerDatabase(h.Now.AddSeconds(-10), "30 30 30 30 30");
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());

        h.Now = h.Now.AddMinutes(6);
        h.Adapter.WaitPileup = PerDatabase(h.Now.AddSeconds(-10), "x x 30 x 30", "12", crmWait);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal($"12 requests on {crmWait}", h.Deliverer.Outcomes[1].CurrentValue);

        h.Now = h.Now.AddMinutes(6);
        h.Adapter.WaitPileup = PerDatabase(h.Now.AddSeconds(-10), "x x 30 x 30", "2", crmWait);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Empty(h.Resolutions);

        h.Now = h.Now.AddMinutes(1);
        h.Adapter.WaitPileup = PerDatabase(h.Now.AddSeconds(-10), "0 0 0 x 30", "2", crmWait);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Single(h.Resolutions);
    }

    [Fact]
    public async Task TurningTheAlertOff_ForgetsTheIncident_SoTurningItOnNeverAnnouncesAClear()
    {
        var h = Armed();
        var engine = h.Build();
        h.Adapter.WaitPileup = Steady(h.Now.AddSeconds(-10), 15);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Settings.WaitPileupEnabled = false;
        h.Now = h.Now.AddMinutes(10);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());

        h.Settings.WaitPileupEnabled = true;
        h.Now = h.Now.AddMinutes(1);
        h.Adapter.WaitPileup = Steady(h.Now.AddSeconds(-10), 2);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());

        Assert.Empty(h.Resolutions);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task AMutedAlert_IsStillRecorded_FlaggedMuted_AndTheMuteAsksAboutTheWorstWait()
    {
        var h = Armed();
        AlertMuteContext? asked = null;
        h.IsMuted = ctx => { asked = ctx; return true; };
        var times = Enumerable.Range(0, 5).Select(i => h.Now.AddSeconds(-10).AddMinutes(-i)).ToList();
        h.Adapter.WaitPileup = new WaitPileupWindow(times, times
            .SelectMany(t => new[] { new WaitPileupCount(t, "PAGEIOLATCH_SH", "Billing", 30), new WaitPileupCount(t, Clr, "Billing", 12) })
            .ToList());

        await h.Build().EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.True(fired.Muted);
        Assert.Equal("Wait Pile-up", asked!.MetricName);
        Assert.Equal("SRV-A", asked.ServerName);
        Assert.Equal("PAGEIOLATCH_SH", asked.WaitType);
    }

    [Fact]
    public async Task ASuppressedSweep_FiresNothing_AndClearsNothing()
    {
        var h = Armed();
        var engine = h.Build();
        h.Adapter.WaitPileup = Steady(h.Now.AddSeconds(-10), 15);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot(suppressed: true));
        Assert.Empty(h.Deliverer.Outcomes);

        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddMinutes(6);
        h.Adapter.WaitPileup = Steady(h.Now.AddSeconds(-10), 1);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot(suppressed: true));
        Assert.Empty(h.Resolutions);
    }

    [Fact]
    public void TheHistoryGrid_RendersTheValueWithItsUnit_AndTheMetricIsAPerformanceAlert()
    {
        Assert.Equal("12 requests", AlertMetricClassifier.FormatHistoryValue("Wait Pile-up", 12));
        Assert.Equal(AlertFamily.Performance, AlertFamily.MetricFamilies["Wait Pile-up"]);
        Assert.False(AlertMetricClassifier.IsResolution("Wait Pile-up"));
        Assert.True(AlertMetricClassifier.IsResolution("Wait Pile-up Cleared"));
    }
}
