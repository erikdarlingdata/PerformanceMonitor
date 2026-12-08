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
using PerformanceMonitor.Analysis.PerfCast;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10536: the PerfCast applied-change effect engine on seeded hours. The change is applied at <see cref="Applied"/> (on the hour) unless a
/// test says otherwise. Every server's hours run from the before window's start to the after window's end with a weekly shape, CPU count
/// samples are hourly at 8 CPUs, and the answer is read at the settle edge. Every series is deterministic.
/// </summary>
public sealed class PerfCastAppliedEffectEngineTests
{
    private static readonly DateTime Applied = new(2026, 11, 16, 12, 0, 0, DateTimeKind.Utc);
    private const int Cpus = 8;

    /// <summary>A weekly cycle, the same for every server, scaled by its size.</summary>
    private static double Shape(DateTime hour) => 1.0 + 0.5 * (hour.Hour / 23.0) + 0.1 * (int)hour.DayOfWeek;

    /// <summary>A SQL Server of <paramref name="cores"/> mean cores (times the weekly shape unless <paramref name="flat"/>) whose after-window
    /// hours are scaled by <paramref name="afterScale"/>.</summary>
    private static AppliedChangeServer Server(int id, double cores, double afterScale = 1.0, DateTime? applied = null, bool flat = false)
    {
        var w = AppliedChangeEffectEngine.Window(applied ?? Applied);
        var hours = new List<AppliedChangeHour>();
        for (DateTime h = w.BeforeStartUtc; h < w.AfterEndUtc; h = h.AddHours(1))
        {
            double v = cores * (flat ? 1.0 : Shape(h)) * (w.InAfter(h) ? afterScale : 1.0);
            hours.Add(new AppliedChangeHour(h, v, Cpus));
        }

        var counts = new List<CpuCountSample>();
        for (DateTime t = w.BeforeStartUtc.AddHours(-1); t < w.SettledAtUtc; t = t.AddHours(1))
        {
            counts.Add(new CpuCountSample(t, Cpus));
        }

        return new AppliedChangeServer(id, "sqlserver", false, true, hours, counts, [], []);
    }

    /// <summary><paramref name="server"/> with each hour passed through <paramref name="edit"/>: a null value leaves the hour without one.</summary>
    private static AppliedChangeServer EditHours(AppliedChangeServer server, Func<DateTime, double, double?> edit) =>
        server with { Hours = server.Hours.Select(h => h with { MeanCoresUsed = edit(h.HourUtc, h.MeanCoresUsed!.Value) }).ToList() };

    /// <summary><paramref name="server"/> resized to <paramref name="to"/> CPUs at <paramref name="at"/>: its samples from then on, and its
    /// hours from the next whole hour on, hold the new count with the cores scaled to it.</summary>
    private static AppliedChangeServer Resized(AppliedChangeServer server, DateTime at, int to) => server with
    {
        CpuCounts = server.CpuCounts.Select(c => c.SampleTimeUtc >= at ? c with { CpuCount = to } : c).ToList(),
        Hours = server.Hours.Select(h => h.HourUtc >= at ? new AppliedChangeHour(h.HourUtc, h.MeanCoresUsed * to / Cpus, to) : h).ToList(),
    };

    /// <summary>Controls with ids from <paramref name="firstId"/>, of sizes 0.5 to 6 cores, each scaled by <paramref name="afterScale"/>.</summary>
    private static List<AppliedChangeServer> Controls(int count, int firstId = 2, double afterScale = 1.0, DateTime? applied = null) =>
        Enumerable.Range(0, count).Select(i => Server(firstId + i, 0.5 + 0.5 * (i % 12), afterScale, applied)).ToList();

    /// <summary>The set chosen at start from <paramref name="candidates"/>, then the answer at <paramref name="now"/> (the settle edge by
    /// default) over <paramref name="atMeasure"/> as read then (the candidates by default).</summary>
    private static (AppliedChangeControlSet Set, AppliedChangeEffect Effect) Run(
        AppliedChangeServer changed, IReadOnlyList<AppliedChangeServer> candidates, DateTime? applied = null, DateTime? now = null,
        IReadOnlyList<AppliedChangeServer>? atMeasure = null)
    {
        DateTime a = applied ?? Applied;
        var set = AppliedChangeEffectEngine.SelectControls(changed, candidates, a);
        var effect = AppliedChangeEffectEngine.Measure(
            changed, set.Members, atMeasure ?? candidates, a, now ?? AppliedChangeEffectEngine.Window(a).SettledAtUtc, set.SameEngineCandidates);
        return (set, effect);
    }

    private static double Value(double? value)
    {
        Assert.NotNull(value);
        return value.Value;
    }

    private static void Near(double expected, double? actual) => Assert.InRange(Value(actual), expected - 1e-9, expected + 1e-9);

    private static void NoNumbers(AppliedChangeEffect effect)
    {
        Assert.Null(effect.BeforeMeanCores);
        Assert.Null(effect.AfterMeanCores);
        Assert.Null(effect.MedianRatio);
        Assert.Null(effect.EffectCores);
        Assert.Null(effect.EffectPercent);
        Assert.Null(effect.EffectPercentOfBox);
        Assert.Null(effect.BandLowCores);
        Assert.Null(effect.BandHighCores);
    }

    // 1. A ratio cancels a fleet-wide shift on servers of every size.
    [Fact]
    public void FleetWideShiftOnChangeDayCancelsOut()
    {
        var controls = Controls(12, afterScale: 0.7);

        var (_, flat) = Run(Server(1, 3.3, 0.7), controls);

        Assert.Equal(AppliedChangeRules.StateMeasured, flat.State);
        Assert.Equal(12, flat.ControlCount);
        Near(0.7, flat.MedianRatio);
        Near(0.0, flat.EffectCores);
        Near(0.0, flat.EffectPercent);
        Assert.True(Value(flat.BandLowCores) <= 1e-9, $"band low {flat.BandLowCores}");
        Assert.True(Value(flat.BandHighCores) >= -1e-9, $"band high {flat.BandHighCores}");

        var (_, real) = Run(Server(1, 3.3, 0.7 * 0.8), controls);

        Assert.Equal(AppliedChangeRules.StateMeasured, real.State);
        Near(-0.20, real.EffectPercent);
        double before = Value(real.BeforeMeanCores);
        Near(before * 0.7 * 0.8 - before * 0.7, real.EffectCores);
        Near(Value(real.EffectCores) / Cpus * 100, real.EffectPercentOfBox);
        Assert.False(real.WithinNoise);
    }

    // 2. A box change in either window keeps a server out of m.
    [Fact]
    public void ResizedServerIsNeverInTheControlSet()
    {
        var w = AppliedChangeEffectEngine.Window(Applied);
        var plain = Controls(11);
        AppliedChangeServer BeforeResize(double scale) => Resized(Server(20, 2.0, scale), w.BeforeStartUtc.AddHours(50), 16);
        AppliedChangeServer AfterResize(double scale) => Resized(Server(21, 2.0, scale), w.AfterStartUtc.AddHours(50), 16);
        var changed = Server(1, 3.0, 0.9);

        var (set, effect) = Run(changed, [.. plain, BeforeResize(1.0), AfterResize(1.0)]);

        Assert.Contains(new AppliedChangeExclusion(20, AppliedChangeRules.ExcludedBoxChanged), set.Excluded);
        Assert.DoesNotContain(20, set.Members!);
        Assert.Contains(21, set.Members!);
        Assert.Equal(AppliedChangeRules.StateMeasured, effect.State);
        Assert.Contains(new AppliedChangeExclusion(21, AppliedChangeRules.ExcludedBoxChanged), effect.Dropped);
        Assert.DoesNotContain(20, effect.Members);
        Assert.DoesNotContain(21, effect.Members);
        Assert.Equal(11, effect.ControlCount);

        var (_, wild) = Run(changed, [.. plain, BeforeResize(5.0), AfterResize(5.0)]);

        Assert.Equal(effect.MedianRatio, wild.MedianRatio);
        Assert.Equal(effect.EffectCores, wild.EffectCores);
        Assert.Equal(effect.BandLowCores, wild.BandLowCores);
        Assert.Equal(effect.BandHighCores, wild.BandHighCores);
    }

    // 3. Fewer than 9 controls, at start or after drops, is unmeasured, with the store's same-engine count and the count it needs.
    [Fact]
    public void BelowMinimumControlSetIsUnmeasured()
    {
        var changed = Server(1, 3.0, 0.9);
        var postgres = Server(30, 2.0) with { EngineKind = "postgresql" };
        var idle = Server(31, 0.05, flat: true);

        var (set8, eight) = Run(changed, [.. Controls(8), postgres, idle]);

        Assert.Equal(8, set8.Members!.Count);
        Assert.Equal(AppliedChangeRules.StateUnmeasured, eight.State);
        Assert.Equal(AppliedChangeRules.ReasonTooFewControls, eight.NotMeasuredReason);
        Assert.Equal(8, eight.ControlCount);
        Assert.Equal(9, eight.SameEngineCandidates);
        Assert.Equal(10, eight.ServersNeeded);
        NoNumbers(eight);

        var (_, nine) = Run(changed, Controls(9));

        Assert.Equal(AppliedChangeRules.StateMeasured, nine.State);
        Assert.Equal(9, nine.ControlCount);
        Assert.NotNull(nine.EffectCores);

        var ten = Controls(10);
        var later = ten.Select(c => c.ServerId is 3 or 7 ? c with { AppliedChangesUtc = [Applied.AddHours(24)] } : c).ToList();
        var (set10, dropped) = Run(changed, ten, atMeasure: later);

        Assert.Equal(10, set10.Members!.Count);
        Assert.Equal(AppliedChangeRules.StateUnmeasured, dropped.State);
        Assert.Equal(AppliedChangeRules.ReasonTooFewControls, dropped.NotMeasuredReason);
        Assert.Equal(10, dropped.ControlsChosen);
        Assert.Equal(8, dropped.ControlCount);
        Assert.Equal(new[] { 3, 7 }, dropped.Dropped.Select(d => d.ServerId).ToArray());
        Assert.All(dropped.Dropped, d => Assert.Equal(AppliedChangeRules.ExcludedOwnAppliedChange, d.Reason));
        NoNumbers(dropped);
    }

    // 4. The changed server's own reasons.
    [Fact]
    public void ChangedServerResizedIsUnmeasured()
    {
        var w = AppliedChangeEffectEngine.Window(Applied);
        var controls = Controls(12);

        var (_, after) = Run(Resized(Server(1, 3.0), w.AfterStartUtc.AddHours(30), 16), controls);

        Assert.Equal(AppliedChangeRules.StateUnmeasured, after.State);
        Assert.Equal(AppliedChangeRules.ReasonChangedServerBoxChanged, after.NotMeasuredReason);
        NoNumbers(after);

        var (atStart, before) = Run(Resized(Server(1, 3.0), w.BeforeStartUtc.AddHours(30), 16), controls);

        Assert.Equal(AppliedChangeRules.ReasonChangedServerBoxChanged, atStart.NotMeasuredReason);
        Assert.Null(atStart.Members);
        Assert.Equal(AppliedChangeRules.ReasonChangedServerBoxChanged, before.NotMeasuredReason);
        NoNumbers(before);
    }

    [Fact]
    public void TooFewPairedHoursIsUnmeasured()
    {
        var w = AppliedChangeEffectEngine.Window(Applied);
        var controls = Controls(12);
        AppliedChangeServer Missing(int hours) => EditHours(Server(1, 3.0), (h, v) => h >= w.AfterStartUtc && h < w.AfterStartUtc.AddHours(hours) ? null : v);

        var (_, short151) = Run(Missing(17), controls);

        Assert.Equal(AppliedChangeRules.StateUnmeasured, short151.State);
        Assert.Equal(AppliedChangeRules.ReasonChangedServerTooFewHours, short151.NotMeasuredReason);
        Assert.Equal(151, short151.PairedHours);
        NoNumbers(short151);

        var (_, full152) = Run(Missing(16), controls);

        Assert.Equal(AppliedChangeRules.StateMeasured, full152.State);
        Assert.Equal(152, full152.PairedHours);
    }

    [Fact]
    public void IdleServerBelowFloorLeftOut()
    {
        var controls = Controls(12);

        var set = AppliedChangeEffectEngine.SelectControls(Server(1, 3.0), [.. controls, Server(40, 0.09, flat: true), Server(41, 0.1, flat: true)], Applied);

        Assert.Contains(new AppliedChangeExclusion(40, AppliedChangeRules.ExcludedTooIdle), set.Excluded);
        Assert.Contains(41, set.Members!);

        var (_, idle) = Run(Server(1, 0.09, flat: true), controls);

        Assert.Equal(AppliedChangeRules.ReasonChangedServerTooIdle, idle.NotMeasuredReason);
        NoNumbers(idle);

        var (_, floor) = Run(Server(1, 0.1, flat: true), controls);

        Assert.Equal(AppliedChangeRules.StateMeasured, floor.State);
    }

    [Fact]
    public void PostgresChangedServerIsNotMeasured()
    {
        var (set, effect) = Run(Server(1, 3.0) with { EngineKind = "postgresql" }, Controls(12));

        Assert.Equal(AppliedChangeRules.ReasonEngineNotMeasured, set.NotMeasuredReason);
        Assert.Null(set.Members);
        Assert.Equal(AppliedChangeRules.ReasonEngineNotMeasured, effect.NotMeasuredReason);
        NoNumbers(effect);
    }

    // 5. Window edges.
    [Fact]
    public void AppliedOnTheHourStartsAfterThere()
    {
        var w = AppliedChangeEffectEngine.Window(Applied);
        var controls = Controls(12);

        Assert.Equal(Applied, w.BeforeEndUtc);
        Assert.Equal(Applied, w.AfterStartUtc);
        Assert.Equal(Applied.AddHours(-168), w.BeforeStartUtc);
        Assert.Equal(Applied.AddHours(168), w.AfterEndUtc);

        var (_, plain) = Run(Server(1, 3.0), controls);
        var (_, spikeAt) = Run(EditHours(Server(1, 3.0), (h, v) => h == Applied ? v * 10 : v), controls);
        var (_, spikeBefore) = Run(EditHours(Server(1, 3.0), (h, v) => h == Applied.AddHours(-1) ? v * 10 : v), controls);

        Assert.Equal(plain.BeforeMeanCores, spikeAt.BeforeMeanCores);
        Assert.True(Value(spikeAt.AfterMeanCores) > Value(plain.AfterMeanCores));
        Assert.True(Value(spikeAt.EffectCores) > Value(plain.EffectCores));
        Assert.True(Value(spikeBefore.BeforeMeanCores) > Value(plain.BeforeMeanCores));
        Assert.Equal(plain.AfterMeanCores, spikeBefore.AfterMeanCores);
    }

    [Fact]
    public void MidHourChangeHourBelongsToNeither()
    {
        DateTime applied = Applied.AddMinutes(30);
        var w = AppliedChangeEffectEngine.Window(applied);
        var controls = Controls(12, applied: applied);

        Assert.Equal(Applied, w.BeforeEndUtc);
        Assert.Equal(Applied.AddHours(1), w.AfterStartUtc);
        Assert.False(w.InBefore(Applied));
        Assert.False(w.InAfter(Applied));

        var (_, plain) = Run(Server(1, 3.0, 0.9, applied), controls, applied);
        var (_, spike) = Run(EditHours(Server(1, 3.0, 0.9, applied), (h, v) => h == Applied ? v * 10 : v), controls, applied);

        Assert.Equal(AppliedChangeRules.StateMeasured, spike.State);
        Assert.Equal(168, spike.PairedHours);
        Assert.Equal(plain.BeforeMeanCores, spike.BeforeMeanCores);
        Assert.Equal(plain.AfterMeanCores, spike.AfterMeanCores);
        Assert.Equal(plain.EffectCores, spike.EffectCores);
    }

    // 6. No number until the after window has settled.
    [Fact]
    public void MeasuringUntilSettled()
    {
        var w = AppliedChangeEffectEngine.Window(Applied);
        var controls = Controls(12);
        var changed = Server(1, 3.0, 0.9);

        var (_, midway) = Run(changed, controls, now: w.AfterStartUtc.AddHours(50));

        Assert.Equal(AppliedChangeRules.StateMeasuring, midway.State);
        Assert.Equal(50, midway.CountedAfterHours);
        NoNumbers(midway);

        var (_, justBefore) = Run(changed, controls, now: w.SettledAtUtc.AddMinutes(-1));

        Assert.Equal(AppliedChangeRules.StateMeasuring, justBefore.State);
        Assert.Equal(168, justBefore.CountedAfterHours);
        NoNumbers(justBefore);

        var (_, settled) = Run(changed, controls, now: w.AfterEndUtc.AddHours(6));

        Assert.Equal(AppliedChangeRules.StateMeasured, settled.State);
        Assert.NotNull(settled.EffectCores);
    }

    // 7. The band is the type-7 q10 and q90 of the control ratios.
    [Fact]
    public void BandFromControlSpread()
    {
        // Ratios 0.98 down to 0.80 by 0.02, so ascending they are 0.80 + 0.02 i: q10 at rank 0.9 is 0.818, q90 at rank 8.1 is 0.962,
        // and the median at rank 4.5 is 0.89.
        var controls = Enumerable.Range(0, 10).Select(i => Server(2 + i, 2.0, 0.98 - 0.02 * i, flat: true)).ToList();

        var (_, none) = Run(Server(1, 4.0, 0.89, flat: true), controls);

        Near(0.89, none.MedianRatio);
        Near(0.0, none.EffectCores);
        Near(4.0 * 0.89 - 4.0 * 0.962, none.BandLowCores);
        Near(4.0 * 0.89 - 4.0 * 0.818, none.BandHighCores);
        Assert.True(none.WithinNoise);

        var (_, halved) = Run(Server(1, 4.0, 0.5, flat: true), controls);

        Near(2.0 - 4.0 * 0.89, halved.EffectCores);
        Near(2.0 - 4.0 * 0.962, halved.BandLowCores);
        Near(2.0 - 4.0 * 0.818, halved.BandHighCores);
        Assert.False(halved.WithinNoise);
    }

    // The median holds when one control carries an unrelated change of its own.
    [Fact]
    public void OneControlWithItsOwnChangeDoesNotMoveTheEffect()
    {
        var controls = Enumerable.Range(0, 10).Select(i => Server(2 + i, 2.0, flat: true)).Append(Server(50, 2.0, 10.0, flat: true)).ToList();

        var (_, effect) = Run(Server(1, 4.0, flat: true), controls);

        Assert.Equal(11, effect.ControlCount);
        Near(1.0, effect.MedianRatio);
        Near(0.0, effect.EffectCores);
    }

    // 8. At most 40 controls, the lowest server ids, whatever order the candidates come in.
    [Fact]
    public void ControlCapIsFortyInServerIdOrder()
    {
        var candidates = Enumerable.Range(101, 50).Reverse().Select(id => Server(id, 1.0 + id % 7)).ToList();

        var set = AppliedChangeEffectEngine.SelectControls(Server(1, 3.0), candidates, Applied);

        Assert.Equal(Enumerable.Range(101, 40).ToArray(), set.Members!.ToArray());
        Assert.Equal(Enumerable.Range(141, 10).ToArray(), set.Excluded.Select(e => e.ServerId).ToArray());
        Assert.All(set.Excluded, e => Assert.Equal(AppliedChangeRules.ExcludedCap, e.Reason));
        Assert.Equal(50, set.SameEngineCandidates);
    }

    // Rules 1 to 8: each excluded candidate carries the first rule it fails, and the window edges are [start, end).
    [Fact]
    public void EachExcludedCandidateCarriesItsRule()
    {
        var w = AppliedChangeEffectEngine.Window(Applied);
        var changed = Server(1, 3.0);
        var candidates = new List<AppliedChangeServer>
        {
            changed,
            Server(60, 2.0) with { EngineKind = "postgresql" },
            Server(61, 2.0) with { AzureSqlDatabase = true },
            Server(62, 2.0) with { Enabled = false },
            EditHours(Server(63, 2.0), (h, v) => h < w.BeforeStartUtc.AddHours(17) ? null : v),
            Server(64, 2.0) with { AppliedChangesUtc = [w.BeforeStartUtc] },
            Server(65, 2.0) with { ChangeWindows = [new AppliedChangeSpan(w.AfterEndUtc.AddHours(-1), w.AfterEndUtc.AddHours(2))] },
            Server(66, 2.0) with { AppliedChangesUtc = [w.AfterEndUtc, w.BeforeStartUtc.AddHours(-1)] },
            Server(67, 2.0) with { ChangeWindows = [new AppliedChangeSpan(w.BeforeStartUtc.AddHours(-5), w.BeforeStartUtc), new AppliedChangeSpan(w.AfterEndUtc, w.AfterEndUtc.AddHours(3))] },
            EditHours(Server(68, 2.0), (h, v) => h < w.BeforeStartUtc.AddHours(16) ? null : v),
        };

        var set = AppliedChangeEffectEngine.SelectControls(changed, candidates, Applied);

        Assert.Equal(
            new[]
            {
                new AppliedChangeExclusion(1, AppliedChangeRules.ExcludedChangedServer),
                new AppliedChangeExclusion(60, AppliedChangeRules.ExcludedEngine),
                new AppliedChangeExclusion(61, AppliedChangeRules.ExcludedAzureSqlDatabase),
                new AppliedChangeExclusion(62, AppliedChangeRules.ExcludedDisabled),
                new AppliedChangeExclusion(63, AppliedChangeRules.ExcludedTooFewHours),
                new AppliedChangeExclusion(64, AppliedChangeRules.ExcludedOwnAppliedChange),
                new AppliedChangeExclusion(65, AppliedChangeRules.ExcludedChangeWindow),
            },
            set.Excluded.ToArray());
        Assert.Equal(new[] { 66, 67, 68 }, set.Members!.ToArray());
        Assert.Equal(7, set.SameEngineCandidates);
    }
}
