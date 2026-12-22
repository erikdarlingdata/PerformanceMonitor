using System;
using System.Globalization;
using PerformanceMonitor.Collectors;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>
/// #12625: query_stats and procedure_stats are read through a recent-activity window, so a plan is absent from the read
/// while it is idle. Its age says nothing about the collector, whose own gap is what decides whether a delta is knowable.
/// </summary>
public sealed class DeltaIdleBaselineTests
{
    private const int Server = 1;
    private const string Group = "query_stats_exec";
    private const int Gap = CollectorDeltaCalculator.DefaultMaxGapSeconds;
    private static readonly DateTime T0 = new(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);

    private static long Delta(CollectorDeltaCalculator deltas, string key, long value, DateTime at, out int interval)
        => deltas.CalculateDeltaWithInterval(Server, Group, key, value, out interval, at, Gap);

    /// <summary>Passes of an otherwise busy server, one every <paramref name="minutes"/>, from the first to the last.</summary>
    private static void Passes(CollectorDeltaCalculator deltas, int fromMinute, int toMinute, int minutes = 5)
    {
        for (var m = fromMinute; m <= toMinute; m += minutes)
        {
            /* As a collector run does: every group of the family is noted, then the rows that came back. */
            deltas.NoteWindowedRead(Server, new[] { Group, "query_stats_series" }, database: null, capped: false, T0.AddMinutes(m));
            Delta(deltas, "busy", m, T0.AddMinutes(m), out _);
        }
    }

    [Theory]
    [InlineData(2)]
    [InlineData(24)]
    public void APlanThatRunsEveryFewHours_GetsItsDelta_OverTheSpanSinceThePreviousPass(int hours)
    {
        var deltas = new CollectorDeltaCalculator();
        Passes(deltas, 0, 0);
        Delta(deltas, "nightly", 10, T0, out _);
        Passes(deltas, 5, (hours * 60) - 5);

        Assert.Equal(7, Delta(deltas, "nightly", 17, T0.AddHours(hours), out var interval));
        Assert.Equal(300, interval);
    }

    [Fact]
    public void ARealCollectorGap_StillGivesNoDelta_EvenForAKeyFirstReadWellAfterIt()
    {
        var deltas = new CollectorDeltaCalculator();
        Delta(deltas, "read at once", 10, T0, out _);
        Delta(deltas, "read later", 10, T0, out _);
        Delta(deltas, "busy", 1, T0, out _);

        /* The server is unreachable for two hours. */
        Assert.Equal(0, Delta(deltas, "read at once", 30, T0.AddHours(2), out var first));
        Assert.Equal(0, first);
        Delta(deltas, "busy", 2, T0.AddHours(2).AddMinutes(1), out _);
        Assert.Equal(0, Delta(deltas, "read later", 30, T0.AddHours(2).AddMinutes(2), out var later));
        Assert.Equal(0, later);
    }

    [Fact]
    public void ACappedRead_ReportsAnIdleKeysOwnSpan_NotTheSpanSinceThePreviousPass()
    {
        var deltas = new CollectorDeltaCalculator();
        Passes(deltas, 0, 0);
        Delta(deltas, "cut", 10, T0, out _);
        Passes(deltas, 1, 9, 1);
        deltas.NoteWindowedRead(Server, new[] { Group }, database: null, capped: true, T0.AddMinutes(10));
        Delta(deltas, "busy", 100, T0.AddMinutes(10), out _);

        Assert.Equal(5, Delta(deltas, "cut", 15, T0.AddMinutes(20), out var interval));
        Assert.Equal(1200, interval);
    }

    private sealed class SeedingCalculator : CollectorDeltaCalculator
    {
        public void SeedKey(string key, long value, DateTime at)
        {
            Seed(Server, Group, key, value, at);
            SeedPass(Server, Group, at);
        }
    }

    [Fact]
    public void AfterARestart_AKeyTheFirstReadLeftOut_ReportsItsOwnSpan()
    {
        /* Stored by the last pass before the stop, ran while the service was down, idle at the first read after it. */
        var deltas = new SeedingCalculator();
        deltas.SeedKey("idle", 10, T0);
        Passes(deltas, 20, 20);

        deltas.NoteWindowedRead(Server, new[] { Group }, database: null, capped: false, T0.AddMinutes(25));
        Assert.Equal(6, Delta(deltas, "idle", 16, T0.AddMinutes(25), out var interval));
        Assert.Equal(1500, interval);
    }

    [Fact]
    public void AnUncappedReadPastTheReadWindow_ReportsAnIdleKeysOwnSpan()
    {
        /* Twelve minutes between reads leave two that no read covers. */
        var deltas = new CollectorDeltaCalculator();
        Passes(deltas, 0, 0);
        Delta(deltas, "idle", 10, T0, out _);
        Passes(deltas, 5, 10);
        Passes(deltas, 22, 22);

        Assert.Equal(4, Delta(deltas, "idle", 14, T0.AddMinutes(27), out var interval));
        Assert.Equal(1620, interval);
    }

    [Fact]
    public void APlanCachedAgainWithHigherCounters_IsCreditedFromZero_NotSubtractedFromTheOldPlan()
    {
        var deltas = new CollectorDeltaCalculator();
        var groups = new[] { Group };
        deltas.NoteSeries(Server, groups, "query_stats_series", "k", T0.AddHours(-1), T0);
        Passes(deltas, 0, 0);
        Delta(deltas, "k", 100, T0, out _);
        Passes(deltas, 5, 1435);

        /* A new plan under the same key: it ran once and its counter is already past the old one. */
        var next = T0.AddDays(1);
        deltas.NoteSeries(Server, groups, "query_stats_series", "k", next.AddSeconds(-30), next);

        Assert.Equal(105, Delta(deltas, "k", 105, next, out var interval));
        Assert.Equal(300, interval);
    }

    [Fact]
    public void IdleBaselinesPastTheCap_AreDroppedOldestFirst()
    {
        var deltas = new CollectorDeltaCalculator();
        Delta(deltas, "oldest", 1, T0, out _);
        Delta(deltas, "older", 1, T0.AddMinutes(1), out _);
        for (var i = 0; i < CollectorDeltaCalculator.MaxIdleBaselinesPerGroup; i++)
        {
            Delta(deltas, i.ToString(CultureInfo.InvariantCulture), 1, T0.AddMinutes(2), out _);
        }

        Delta(deltas, "p3", 1, T0.AddMinutes(3), out _);
        Delta(deltas, "p4", 1, T0.AddMinutes(4), out _);

        var kept = deltas.PeekBaselines(Server, Group);
        Assert.False(kept.ContainsKey("oldest"));
        Assert.False(kept.ContainsKey("older"));
        Assert.True(kept.ContainsKey("0"));
    }
}
