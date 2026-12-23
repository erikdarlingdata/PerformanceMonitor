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
using CsCheck;
using PerformanceMonitor.Collectors;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>
/// Property tests for the counter difference code: generated sample sequences run through the real calculator.
/// </summary>
public sealed class CounterDeltaPropertyTests
{
    private const int Iterations = 2000;
    private const int MaxGap = CollectorDeltaCalculator.DefaultMaxGapSeconds;
    private static readonly DateTime T0 = new(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);

    /* ---- 1: first sighting, fall, gap, rise, and no cross-talk between keys, groups and servers ---- */

    private sealed record Row(int Server, int Group, int Key, int Change);

    private static readonly Gen<Row> Rows = Gen.Select(Gen.Int[1, 2], Gen.Int[0, 1], Gen.Int[0, 2], Gen.Int[-50, 100],
        (s, g, k, c) => new Row(s, g, k, c));

    private static readonly Gen<(int Step, int Clear, List<Row> Rows)> PlainPass = Gen.Select(
        Gen.Frequency((6, Gen.Int[1, 600]), (1, Gen.Int[MaxGap - 1, MaxGap + 1]), (1, Gen.Int[MaxGap, 3 * MaxGap])),
        Gen.Int[0, 20],
        Rows.List[0, 8],
        (step, clear, rows) => (step, clear, rows));

    [Fact]
    public void ADelta_IsTheRiseSinceTheKeysLastSample_OrUnknown()
    {
        PlainPass.List[1, 30].Sample(passes =>
        {
            var deltas = new CollectorDeltaCalculator();
            var last = new Dictionary<(int, int, int), (long Value, DateTime At)>();
            var at = T0;
            foreach (var pass in passes)
            {
                at = at.AddSeconds(pass.Step);
                if (pass.Clear is 1 or 2)
                {
                    deltas.ClearServer(pass.Clear);
                    foreach (var id in last.Keys.Where(k => k.Item1 == pass.Clear).ToList())
                    {
                        last.Remove(id);
                    }
                }

                foreach (var row in pass.Rows.DistinctBy(r => (r.Server, r.Group, r.Key)))
                {
                    var id = (row.Server, row.Group, row.Key);
                    var seen = last.TryGetValue(id, out var before);
                    var value = Math.Max(0, (seen ? before.Value : 1000) + row.Change);
                    var delta = deltas.CalculateDeltaWithInterval(row.Server, "group" + row.Group, "key" + row.Key, value,
                        out var interval, at, MaxGap);

                    var seconds = seen ? (int)(at - before.At).TotalSeconds : 0;
                    var knowable = seen && seconds <= MaxGap && value >= before.Value;
                    Assert.Equal((knowable ? value - before.Value : 0L, knowable ? seconds : 0), (delta, interval));
                    last[id] = (value, at);
                }
            }
        }, iter: Iterations);
    }

    /* ---- 2: a series that began since the last pass counts whole; only a newer start restarts one ---- */

    private sealed record Plan(int Key, int Change, int Age, int Start);

    private static readonly Gen<(int Step, List<Plan> Rows)> PlanPass = Gen.Select(
        Gen.Int[1, 600],
        Gen.Select(Gen.Int[0, 2], Gen.Int[-50, 100], Gen.Int[0, 900], Gen.Int[0, 4], (k, c, a, s) => new Plan(k, c, a, s)).List[0, 4],
        (step, rows) => (step, rows));

    [Fact]
    public void ANewSeries_CountsWhole_WhenItBeganSinceTheLastPass()
    {
        PlanPass.List[1, 6].Sample(passes =>
        {
            var deltas = new CollectorDeltaCalculator();
            var last = new Dictionary<int, (long Value, DateTime At)>();
            var starts = new Dictionary<int, (int Start, DateTime At)>();
            var at = T0;
            DateTime? previousPass = null;
            foreach (var pass in passes)
            {
                at = at.AddSeconds(pass.Step);
                var rows = pass.Rows.DistinctBy(r => r.Key).ToList();
                foreach (var row in rows)
                {
                    var key = "key" + row.Key;
                    var seen = last.TryGetValue(row.Key, out var before);

                    deltas.NoteSeries(1, new[] { "counter", "series" }, "series", key, T0.AddDays(row.Start), at);
                    var marked = starts.TryGetValue(row.Key, out var marker) && (at - marker.At).TotalSeconds <= MaxGap;
                    var restarted = marked && row.Start > marker.Start;
                    starts[row.Key] = (marked && !restarted ? marker.Start : row.Start, at);

                    var value = Math.Max(0, (seen ? before.Value : 1000) + row.Change);
                    var delta = deltas.CalculateDeltaWithSeriesAge(1, "counter", key, value, row.Age, out var interval, at, MaxGap);

                    var sinceSeen = seen ? (int)(at - before.At).TotalSeconds : 0;
                    var sincePass = previousPass is { } p ? (int)(at - p).TotalSeconds : 0;
                    (long, int) expected = (0L, 0);
                    if (seen && sinceSeen <= MaxGap)
                    {
                        var from = restarted ? 0 : before.Value;
                        if (value >= from)
                        {
                            expected = (value - from, sinceSeen);
                        }
                    }
                    else if (!seen && previousPass.HasValue && sincePass <= MaxGap && row.Age <= sincePass)
                    {
                        expected = (value, sincePass);
                    }

                    Assert.Equal(expected, (delta, interval));
                    last[row.Key] = (value, at);
                }

                if (rows.Count > 0)
                {
                    previousPass = at;
                }
            }
        }, iter: Iterations);
    }

    /* ---- 3: query_stats keys that go idle, across collector gaps, capped reads and restarts ---- */

    private const string Windowed = "query_stats_exec";

    private sealed class SeedingCalculator : CollectorDeltaCalculator
    {
        public void SeedKey(string key, long value, DateTime at) => Seed(1, Windowed, key, value, at);

        public void SeedWindow(DateTime current) => SeedPass(1, Windowed, current);
    }

    private static readonly Gen<(int Step, bool Capped, bool Restart, List<(int Key, int Change)> Rows)> WindowPass = Gen.Select(
        Gen.Frequency((6, Gen.Int[1, 600]), (2, Gen.Int[601, MaxGap]), (1, Gen.Int[MaxGap + 1, 2 * MaxGap])),
        Gen.Int[0, 9].Select(i => i == 0),
        Gen.Int[0, 7].Select(i => i == 0),
        Gen.Select(Gen.Int[0, 3], Gen.Int[-20, 100]).List[0, 3],
        (step, capped, restart, rows) => (step, capped, restart, rows));

    [Fact]
    public void AnIdleKey_ReportsItsWholeRise_UnlessTheCollectorStopped()
    {
        WindowPass.List[1, 30].Sample(passes =>
        {
            var deltas = new SeedingCalculator();
            var last = new Dictionary<int, (long Value, DateTime At)>();
            var at = T0;
            DateTime? previousPass = null;
            DateTime gapAt = DateTime.MinValue, incompleteAt = DateTime.MinValue;
            foreach (var pass in passes)
            {
                at = at.AddSeconds(pass.Step);
                var firstRead = previousPass is null;
                if (pass.Restart && previousPass is { } stored)
                {
                    deltas = new SeedingCalculator();
                    /* A host seeds only rows inside the gap policy. */
                    foreach (var (k, v) in last.ToList())
                    {
                        if ((at - v.At).TotalSeconds > MaxGap)
                        {
                            last.Remove(k);
                        }
                        else
                        {
                            deltas.SeedKey("key" + k, v.Value, v.At);
                        }
                    }

                    deltas.SeedWindow(stored);
                    incompleteAt = stored;
                    firstRead = true;
                }

                var sincePass = previousPass is { } p ? (at - p).TotalSeconds : 0;
                if (sincePass > MaxGap)
                {
                    gapAt = at;
                }

                deltas.NoteWindowedRead(1, new[] { Windowed }, database: null, pass.Capped, at);
                if (firstRead || pass.Capped || sincePass > CollectorDeltaCalculator.MaxReadWatermarkGapSeconds)
                {
                    incompleteAt = at;
                }

                foreach (var (k, change) in pass.Rows.DistinctBy(r => r.Key))
                {
                    var seen = last.TryGetValue(k, out var before);
                    var value = Math.Max(0, (seen ? before.Value : 1000) + change);
                    var delta = deltas.CalculateDeltaWithInterval(1, Windowed, "key" + k, value, out var interval, at, MaxGap);

                    (long, int) expected = (0L, 0);
                    if (seen && before.At >= gapAt && value >= before.Value)
                    {
                        var from = before.At < incompleteAt ? before.At : previousPass!.Value;
                        expected = (value - before.Value, (int)(at - from).TotalSeconds);
                    }

                    Assert.Equal(expected, (delta, interval));
                    last[k] = (value, at);
                }

                previousPass = at;
            }
        }, iter: Iterations);
    }

    /* ---- 4: a pass whose store write failed is neither lost nor counted twice ---- */

    private static readonly Gen<(int Step, bool Failed, List<(int Key, int Rise)> Rows)> StorePass = Gen.Select(
        Gen.Int[1, 100], Gen.Bool, Gen.Select(Gen.Int[0, 2], Gen.Int[0, 100]).List[0, 3],
        (step, failed, rows) => (step, failed, rows));

    [Fact]
    public void StoredDeltas_AddUpToLastMinusFirstStored_WhenSomeWritesFail()
    {
        StorePass.List[1, 30].Sample(passes =>
        {
            var deltas = new CollectorDeltaCalculator();
            var counters = new long[] { 1000, 1000, 1000 };
            var first = new Dictionary<int, long>();
            var last = new Dictionary<int, long>();
            var sum = new Dictionary<int, long>();
            var at = T0;
            foreach (var pass in passes)
            {
                at = at.AddSeconds(pass.Step);
                var rows = pass.Rows.DistinctBy(r => r.Key).ToList();
                var snapshot = deltas.CaptureBaselines(1, new[] { "counter" }, rows.Select(r => "key" + r.Key).ToList(), at);
                foreach (var (k, rise) in rows)
                {
                    counters[k] += rise;
                    var delta = deltas.CalculateDeltaWithInterval(1, "counter", "key" + k, counters[k], out _, at, MaxGap);
                    if (!pass.Failed)
                    {
                        first.TryAdd(k, counters[k]);
                        last[k] = counters[k];
                        sum[k] = sum.GetValueOrDefault(k) + delta;
                    }
                }

                if (pass.Failed)
                {
                    snapshot!.Restore();
                }
            }

            foreach (var k in first.Keys)
            {
                Assert.Equal(last[k] - first[k], sum[k]);
            }
        }, iter: Iterations);
    }

    /* ---- 5: interval 0 means no delta is knowable, also when one time is read twice ---- */

    [Fact]
    public void ADeltaAboveZero_ComesWithAnInterval()
    {
        Gen.Select(Gen.Frequency((1, Gen.Const(0)), (4, Gen.Int[1, 600])), Gen.Int[0, 100]).List[1, 20].Sample(samples =>
        {
            var deltas = new CollectorDeltaCalculator();
            var at = T0;
            long value = 1000;
            foreach (var (step, rise) in samples)
            {
                at = at.AddSeconds(step);
                value += rise;
                var delta = deltas.CalculateDeltaWithInterval(1, "counter", "key", value, out var interval, at, MaxGap);
                Assert.True(delta == 0 || interval > 0, $"delta {delta} with interval {interval}");
            }
        }, iter: Iterations);
    }
}
