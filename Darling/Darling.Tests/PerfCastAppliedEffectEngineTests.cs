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
        // The store has the 10 same-engine servers it needs (9 candidates and the changed one), but only 8 controls qualify of the 9 needed.
        Assert.Equal(9, eight.SameEngineCandidates);
        Assert.Equal(10, eight.ServersNeeded);
        Assert.Equal(eight.ServersNeeded, eight.SameEngineCandidates + 1);
        Assert.Equal(8, eight.ControlCount);
        Assert.Equal(9, AppliedChangeRules.MinimumControls);
        Assert.True(eight.ControlCount < AppliedChangeRules.MinimumControls);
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

    // The percent is null when the median ratio is 0, and the effect in cores and the band stand.
    [Fact]
    public void EffectPercentIsNullWhenTheMedianRatioIsZero()
    {
        // Five of nine controls report 0.0 cores every after hour, so the sorted ratios are 0, 0, 0, 0, 0, 1, 1, 1, 1 and m is 0.
        var controls = Enumerable.Range(0, 9).Select(i => Server(2 + i, 2.0, i < 5 ? 0.0 : 1.0)).ToList();

        var (_, effect) = Run(Server(1, 3.0, 0.9), controls);

        Assert.Equal(AppliedChangeRules.StateMeasured, effect.State);
        Assert.Equal(9, effect.ControlCount);
        Assert.Equal(0.0, Value(effect.MedianRatio));
        Assert.Null(effect.EffectPercent);
        Assert.True(double.IsFinite(Value(effect.EffectCores)), $"effect {effect.EffectCores}");
        Near(Value(effect.AfterMeanCores), effect.EffectCores);
        Assert.True(double.IsFinite(Value(effect.BandLowCores)), $"band low {effect.BandLowCores}");
        Assert.True(double.IsFinite(Value(effect.BandHighCores)), $"band high {effect.BandHighCores}");
        Assert.True(double.IsFinite(Value(effect.EffectPercentOfBox)), $"percent of box {effect.EffectPercentOfBox}");
    }

    public static TheoryData<int> FloorCounts
    {
        get
        {
            var data = new TheoryData<int>();
            for (int n = AppliedChangeRules.CoverageHours; n <= AppliedChangeRules.WindowHours; n++)
            {
                data.Add(n);
            }

            return data;
        }
    }

    // A flat series at exactly the 0.1-core floor holds it, and 0.09 does not, at every hour count from 152 to 168 and at every floor site.
    [Theory]
    [MemberData(nameof(FloorCounts))]
    public void FlatSeriesAtTheFloorHoldsItAtEveryHourCount(int n)
    {
        var w = AppliedChangeEffectEngine.Window(Applied);
        var controls = Controls(12);
        // The first 168 - n hours of the window have no value, so n hours count.
        AppliedChangeServer BeforeHours(AppliedChangeServer s) => EditHours(s, (h, v) => h < w.BeforeStartUtc.AddHours(168 - n) ? null : v);
        AppliedChangeServer AfterHours(AppliedChangeServer s) => EditHours(s, (h, v) => w.InAfter(h) && h < w.AfterStartUtc.AddHours(168 - n) ? null : v);

        // The changed server (changed_server_too_idle), over n paired hours.
        var (_, atFloor) = Run(AfterHours(Server(1, 0.1, flat: true)), controls);

        Assert.Equal(AppliedChangeRules.StateMeasured, atFloor.State);
        Assert.Equal(n, atFloor.PairedHours);

        var (_, below) = Run(AfterHours(Server(1, 0.09, flat: true)), controls);

        Assert.Equal(AppliedChangeRules.ReasonChangedServerTooIdle, below.NotMeasuredReason);

        // At start (rule 6), over n before hours.
        var set = AppliedChangeEffectEngine.SelectControls(
            Server(1, 3.0), [.. controls, BeforeHours(Server(40, 0.1, flat: true)), BeforeHours(Server(41, 0.09, flat: true))], Applied);

        Assert.Contains(40, set.Members!);
        Assert.Contains(new AppliedChangeExclusion(41, AppliedChangeRules.ExcludedTooIdle), set.Excluded);

        // At measurement (the paired before mean drop), over n paired hours as the hours read then.
        var (_, drop) = Run(
            Server(1, 3.0, 0.9), [.. controls, Server(40, 2.0), Server(41, 2.0)],
            atMeasure: [.. controls, AfterHours(Server(40, 0.1, flat: true)), AfterHours(Server(41, 0.09, flat: true))]);

        Assert.Contains(40, drop.Members);
        Assert.Equal(new[] { new AppliedChangeExclusion(41, AppliedChangeRules.ExcludedTooIdle) }, drop.Dropped.ToArray());
    }

    // An effect of rounding size on equal ratios is within noise: 2.1 - 3 * 0.7 is 4.4e-16 in doubles, not 0.
    [Fact]
    public void ZeroEffectFromRoundingIsWithinNoise()
    {
        var w = AppliedChangeEffectEngine.Window(Applied);
        var controls = Enumerable.Range(0, 9).Select(i => EditHours(Server(2 + i, 1.0, flat: true), (h, v) => w.InAfter(h) ? 0.7 : v)).ToList();
        var changed = EditHours(Server(1, 3.0, flat: true), (h, v) => w.InAfter(h) ? 2.1 : v);

        var (_, effect) = Run(changed, controls);

        Assert.Equal(AppliedChangeRules.StateMeasured, effect.State);
        Near(0.7, effect.MedianRatio);
        Near(0.0, effect.EffectCores);
        Assert.Equal(effect.BandLowCores, effect.BandHighCores);
        Assert.True(effect.WithinNoise, $"band {effect.BandLowCores} to {effect.BandHighCores}");
    }

    // The band holds 0 within ZeroTolerance of the before mean, 4e-9 cores at 4 cores, on both sides: a band at 2e-9 above or below 0
    // is within noise, and one at 8e-9 above or below it is not. The controls' ratios are all 1, so the band is the effect itself.
    [Theory]
    [InlineData(2e-9, true)]
    [InlineData(-2e-9, true)]
    [InlineData(8e-9, false)]
    [InlineData(-8e-9, false)]
    public void ABandWithinTheZeroToleranceOfZeroIsWithinNoise(double offset, bool withinNoise)
    {
        var w = AppliedChangeEffectEngine.Window(Applied);
        var controls = Enumerable.Range(0, 9).Select(i => Server(2 + i, 1.0 + i, flat: true)).ToList();
        var changed = EditHours(Server(1, 4.0, flat: true), (h, v) => w.InAfter(h) ? 4.0 + offset : v);

        var (_, effect) = Run(changed, controls);

        Assert.Equal(AppliedChangeRules.StateMeasured, effect.State);
        Assert.Equal(4.0, Value(effect.BeforeMeanCores));
        Assert.Equal(1.0, Value(effect.MedianRatio));
        Assert.InRange(Value(effect.BandLowCores), offset - 1e-12, offset + 1e-12);
        Assert.InRange(Value(effect.BandHighCores), offset - 1e-12, offset + 1e-12);
        Assert.Equal(withinNoise, effect.WithinNoise);
    }

    // Reason 5: another applied change on the changed server inside [before start, after end).
    [Fact]
    public void ChangedServerWithAnotherChangeInsideItsWindowIsUnmeasured()
    {
        var w = AppliedChangeEffectEngine.Window(Applied);
        var controls = Controls(12);

        var (_, inside) = Run(Server(1, 3.0, 0.9) with { AppliedChangesUtc = [w.AfterStartUtc.AddHours(40)] }, controls);

        Assert.Equal(AppliedChangeRules.StateUnmeasured, inside.State);
        Assert.Equal(AppliedChangeRules.ReasonOverlappingChange, inside.NotMeasuredReason);
        NoNumbers(inside);

        var (_, first) = Run(Server(1, 3.0, 0.9) with { AppliedChangesUtc = [w.BeforeStartUtc] }, controls);

        Assert.Equal(AppliedChangeRules.ReasonOverlappingChange, first.NotMeasuredReason);

        var (_, outside) = Run(Server(1, 3.0, 0.9) with { AppliedChangesUtc = [w.AfterEndUtc, w.BeforeStartUtc.AddMinutes(-1)] }, controls);

        Assert.Equal(AppliedChangeRules.StateMeasured, outside.State);
    }

    // The counted hours' CPU count alone, with no sample change, is a box change at start, at measurement and for the changed server.
    [Fact]
    public void BoxChangeSeenOnlyInTheHourlyCountIsABoxChange()
    {
        var w = AppliedChangeEffectEngine.Window(Applied);
        var controls = Controls(11);
        AppliedChangeServer HourCount(AppliedChangeServer s, DateTime from) =>
            s with { Hours = s.Hours.Select(h => h.HourUtc >= from && h.HourUtc < from.AddHours(3) ? h with { CpuCount = 16 } : h).ToList() };
        var startCount = HourCount(Server(20, 2.0), w.BeforeStartUtc.AddHours(30));
        var laterCount = HourCount(Server(21, 2.0), w.AfterStartUtc.AddHours(30));

        Assert.All(startCount.CpuCounts.Concat(laterCount.CpuCounts), c => Assert.Equal(Cpus, c.CpuCount));

        var (set, effect) = Run(Server(1, 3.0, 0.9), [.. controls, startCount, laterCount]);

        Assert.Contains(new AppliedChangeExclusion(20, AppliedChangeRules.ExcludedBoxChanged), set.Excluded);
        Assert.Contains(21, set.Members!);
        Assert.Equal(AppliedChangeRules.StateMeasured, effect.State);
        Assert.Contains(new AppliedChangeExclusion(21, AppliedChangeRules.ExcludedBoxChanged), effect.Dropped);

        var (_, changedCount) = Run(HourCount(Server(1, 3.0, 0.9), w.AfterStartUtc.AddHours(30)), controls);

        Assert.Equal(AppliedChangeRules.ReasonChangedServerBoxChanged, changedCount.NotMeasuredReason);
        NoNumbers(changedCount);
    }

    // A different CPU count in a row before the before window is no box change, and the box count is the windows' count.
    [Fact]
    public void ACountInARowBeforeTheWindowsIsNotABoxChange()
    {
        var w = AppliedChangeEffectEngine.Window(Applied);
        var controls = Controls(12);
        AppliedChangeServer EarlyRow(AppliedChangeServer s) =>
            s with { Hours = [new AppliedChangeHour(w.BeforeStartUtc.AddHours(-1), s.Hours[0].MeanCoresUsed * 2, 16), .. s.Hours] };

        var (set, effect) = Run(EarlyRow(Server(1, 3.0, 0.8)), [.. controls, EarlyRow(Server(20, 2.0))]);

        Assert.Contains(20, set.Members!);
        Assert.Contains(20, effect.Members);
        Assert.Equal(AppliedChangeRules.StateMeasured, effect.State);
        Assert.True(Value(effect.EffectCores) < 0, $"effect {effect.EffectCores}");
        Near(Value(effect.EffectCores) / Cpus * 100, effect.EffectPercentOfBox);
    }

    // Each dropped member carries its drop rule, and the members left are measured.
    [Fact]
    public void EachDroppedMemberCarriesItsRule()
    {
        var w = AppliedChangeEffectEngine.Window(Applied);
        var start = Controls(14);
        var later = start.Where(c => c.ServerId != 2).Select(c => c.ServerId switch
        {
            // 151 after hours.
            3 => EditHours(c, (h, v) => w.InAfter(h) && h < w.AfterStartUtc.AddHours(17) ? null : v),
            // 152 before hours and 152 after hours, on different hours of the week, so 136 paired.
            4 => EditHours(c, (h, v) => h < w.BeforeStartUtc.AddHours(16) || h >= w.AfterEndUtc.AddHours(-16) ? null : v),
            // The before hours as read now are 0.05 cores.
            5 => EditHours(c, (h, v) => w.InBefore(h) ? 0.05 : v),
            6 => c with { ChangeWindows = [new AppliedChangeSpan(w.AfterStartUtc.AddHours(10), w.AfterStartUtc.AddHours(12))] },
            _ => c,
        }).ToList();

        var (set, effect) = Run(Server(1, 3.0, 0.9), start, atMeasure: later);

        Assert.Equal(14, set.Members!.Count);
        Assert.Equal(
            new[]
            {
                new AppliedChangeExclusion(2, AppliedChangeRules.ExcludedRemoved),
                new AppliedChangeExclusion(3, AppliedChangeRules.ExcludedTooFewHours),
                new AppliedChangeExclusion(4, AppliedChangeRules.ExcludedTooFewPairedHours),
                new AppliedChangeExclusion(5, AppliedChangeRules.ExcludedTooIdle),
                new AppliedChangeExclusion(6, AppliedChangeRules.ExcludedChangeWindow),
            },
            effect.Dropped.ToArray());
        Assert.Equal(AppliedChangeRules.StateMeasured, effect.State);
        Assert.Equal(14, effect.ControlsChosen);
        Assert.Equal(9, effect.ControlCount);
    }

    // When two rules apply, the first in order wins: at start, at measurement for a member, and for the changed server.
    [Fact]
    public void TheFirstFailingRuleWins()
    {
        var w = AppliedChangeEffectEngine.Window(Applied);
        var controls = Controls(12);
        var changed = Server(1, 3.0, 0.9);

        // At start: resized and idle is box_changed (rule 5 before 6), idle with its own change is too_idle (rule 6 before 7).
        var set = AppliedChangeEffectEngine.SelectControls(
            changed,
            [.. controls, Resized(Server(70, 0.05, flat: true), w.BeforeStartUtc.AddHours(50), 16), Server(71, 0.05, flat: true) with { AppliedChangesUtc = [Applied.AddHours(5)] }],
            Applied);

        Assert.Contains(new AppliedChangeExclusion(70, AppliedChangeRules.ExcludedBoxChanged), set.Excluded);
        Assert.Contains(new AppliedChangeExclusion(71, AppliedChangeRules.ExcludedTooIdle), set.Excluded);

        // At measurement, a member with 151 after hours and a change window of its own: too_few_hours.
        var later = controls.Select(c => c.ServerId == 2
            ? EditHours(c, (h, v) => w.InAfter(h) && h < w.AfterStartUtc.AddHours(17) ? null : v) with { ChangeWindows = [new AppliedChangeSpan(Applied.AddHours(30), Applied.AddHours(31))] }
            : c).ToList();

        var (_, member) = Run(changed, controls, atMeasure: later);

        Assert.Equal(new[] { new AppliedChangeExclusion(2, AppliedChangeRules.ExcludedTooFewHours) }, member.Dropped.ToArray());

        // The changed server with too few paired hours and an overlapping change: changed_server_too_few_hours. Idle with one: too idle.
        var (_, fewAndOverlap) = Run(
            EditHours(changed, (h, v) => w.InAfter(h) && h < w.AfterStartUtc.AddHours(17) ? null : v) with { AppliedChangesUtc = [Applied.AddHours(30)] }, controls);

        Assert.Equal(AppliedChangeRules.ReasonChangedServerTooFewHours, fewAndOverlap.NotMeasuredReason);

        var (_, idleAndOverlap) = Run(Server(1, 0.05, flat: true) with { AppliedChangesUtc = [Applied.AddHours(30)] }, controls);

        Assert.Equal(AppliedChangeRules.ReasonChangedServerTooIdle, idleAndOverlap.NotMeasuredReason);
    }

    // A resize and revert inside the hour holding a 12:30 change: the samples rule is over time, so 12:05 and 12:20 is a box change at
    // start and 12:40 and 12:55 one at measurement, though that hour is in neither window.
    [Fact]
    public void ResizeAndRevertInsideTheChangeHourIsABoxChange()
    {
        DateTime applied = Applied.AddMinutes(30);
        var controls = Controls(11, applied: applied);
        AppliedChangeServer Flip(AppliedChangeServer s, int minute) => s with
        {
            CpuCounts = [.. s.CpuCounts, new CpuCountSample(Applied.AddMinutes(minute), 16), new CpuCountSample(Applied.AddMinutes(minute + 15), Cpus)],
        };

        var (set, effect) = Run(
            Server(1, 3.0, 0.9, applied), [.. controls, Flip(Server(20, 2.0, applied: applied), 5), Flip(Server(21, 2.0, applied: applied), 40)], applied);

        Assert.Contains(new AppliedChangeExclusion(20, AppliedChangeRules.ExcludedBoxChanged), set.Excluded);
        Assert.Contains(21, set.Members!);
        Assert.Equal(AppliedChangeRules.StateMeasured, effect.State);
        Assert.Contains(new AppliedChangeExclusion(21, AppliedChangeRules.ExcludedBoxChanged), effect.Dropped);

        var (atStart, _) = Run(Flip(Server(1, 3.0, 0.9, applied), 5), controls, applied);

        Assert.Equal(AppliedChangeRules.ReasonChangedServerBoxChanged, atStart.NotMeasuredReason);
        Assert.Null(atStart.Members);

        var (_, atMeasure) = Run(Flip(Server(1, 3.0, 0.9, applied), 40), controls, applied);

        Assert.Equal(AppliedChangeRules.ReasonChangedServerBoxChanged, atMeasure.NotMeasuredReason);
        NoNumbers(atMeasure);
    }

    // A Local time is converted and an Unspecified one is taken as UTC, so both give the UTC answer.
    [Fact]
    public void LocalAndUnspecifiedTimesGiveTheUtcAnswer()
    {
        var w = AppliedChangeEffectEngine.Window(Applied);
        var controls = Controls(12);
        var changed = Server(1, 3.0, 0.8);
        var (_, utc) = Run(changed, controls);
        AppliedChangeServer ToLocal(AppliedChangeServer s) => s with
        {
            Hours = s.Hours.Select(h => h with { HourUtc = h.HourUtc.ToLocalTime() }).ToList(),
            CpuCounts = s.CpuCounts.Select(c => c with { SampleTimeUtc = c.SampleTimeUtc.ToLocalTime() }).ToList(),
        };
        DateTime Unspecified(DateTime t) => DateTime.SpecifyKind(t, DateTimeKind.Unspecified);

        Assert.Equal(w, AppliedChangeEffectEngine.Window(Applied.ToLocalTime()));
        Assert.Equal(w, AppliedChangeEffectEngine.Window(Unspecified(Applied)));

        var (_, local) = Run(ToLocal(changed), controls.Select(ToLocal).ToList(), Applied.ToLocalTime(), w.SettledAtUtc.ToLocalTime());

        Assert.Equal(AppliedChangeRules.StateMeasured, local.State);
        Assert.Equal(utc.PairedHours, local.PairedHours);
        Assert.Equal(utc.EffectCores, local.EffectCores);

        var (_, unspecified) = Run(changed, controls, Unspecified(Applied), Unspecified(w.SettledAtUtc));

        Assert.Equal(AppliedChangeRules.StateMeasured, unspecified.State);
        Assert.Equal(utc.EffectCores, unspecified.EffectCores);
    }
}
