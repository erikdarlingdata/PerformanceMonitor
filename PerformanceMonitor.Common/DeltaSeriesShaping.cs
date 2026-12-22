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

namespace PerformanceMonitor.Common;

/// <summary>What a plotted perfmon point's number IS (#3653 A7).</summary>
public enum DeltaBasis
{
    /// <summary>The per-interval delta divided by the stored <c>sample_interval_seconds</c> — the value an
    /// operator expects from a rate counter (<c>PERF_COUNTER_BULK_COUNT</c>; under the name proxy, a counter
    /// whose name says <c>/sec</c>).</summary>
    PerSecond,

    /// <summary>The per-interval delta as stored. Honest only when the axis says so.</summary>
    PerInterval,

    /// <summary>The raw counter value as stored — a GAUGE's reading (<c>PERF_COUNTER_LARGE_RAWCOUNT</c>: a level
    /// such as <c>Total Server Memory (KB)</c>), which has no delta and plots as itself. Only a stored
    /// <c>cntr_type</c> can produce this basis; the name proxy never does (V132 / v62).</summary>
    Level,
}

/// <summary>
/// One point of a perfmon series. <paramref name="IntervalSeconds"/> is three-state (#2234, #3540): positive is the
/// measured gap, <c>0</c> means no delta is knowable (the <c>Delta</c> is a fabricated zero), <c>null</c> none stored.
/// </summary>
/// <param name="Time">Collection time, in the caller's X-axis clock.</param>
/// <param name="Delta">Stored per-interval delta, null on a gauge row.</param>
/// <param name="IntervalSeconds">The stored interval.</param>
/// <param name="Value">Raw <c>cntr_value</c>, plotted by a <see cref="DeltaBasis.Level"/> series (null plots NaN).</param>
public readonly record struct DeltaSample(DateTime Time, long? Delta, long? IntervalSeconds, long? Value = null);

/// <summary>
/// Shaping for charts of differenced series (#3653, #3540), free of <c>System.Windows</c> and ScottPlot so mactest can pin
/// it. The unknowable point is <see cref="double.NaN"/>, which draws as a line break.
/// <para>The basis comes from the stored counter type (<see cref="PerfmonCounterTypes"/>). A NULL type falls back to the
/// name (<see cref="BasisFor(string?)"/>), which misreads bulk counts without a <c>/sec</c> suffix. The
/// <c>Lock waits</c> and <c>Page latch waits</c> family mixes kinds, so it stays on the name.</para>
/// <para>Not for series already rated in SQL, not the cadence gap rule (<c>TimeSeriesGaps</c>, #1944), and no
/// <c>PERF_AVERAGE_BULK</c> division, since the store has no join to the base row.</para>
/// </summary>
public static class DeltaSeriesShaping
{
    /// <summary>The name suffix the proxy reads as "a rate counter" (ordinal, case-insensitive, trimmed).</summary>
    public const string RateSuffix = "/sec";

    /// <summary>The second spelling the fleet's collected set uses: <c>Version Cleanup rate (KB/s)</c> and
    /// <c>Version Generation rate (KB/s)</c> are <c>PERF_COUNTER_BULK_COUNT</c> and end in <c>/s)</c>.</summary>
    public const string RateSuffixParenthesised = "/s)";

    /// <summary>Appended to a non-rate counter's legend entry so the reader knows the plotted number is the
    /// stored delta, not a per-second value. Short, because it rides in a 12-entry legend.</summary>
    public const string PerIntervalLegendSuffix = " (Δ/interval)";

    /// <summary>The Y label when every plotted series is a rate.</summary>
    public const string PerSecondAxisLabel = "per second";

    /// <summary>The Y label when every plotted series is a raw per-interval delta.</summary>
    public const string PerIntervalAxisLabel = "Δ per interval";

    /// <summary>The Y label when every plotted series is a gauge's level (V132 / v62).</summary>
    public const string LevelAxisLabel = "value (gauge)";

    /// <summary>The Y label when the picker mixes bases: the parts present, in this order, joined by
    /// <see cref="MixedAxisSeparator"/>. Short because the rotated label is shrunk and cut when long (#8224). Composed by
    /// <see cref="YAxisLabel"/>, never read as a whole.</summary>
    public static readonly IReadOnlyDictionary<DeltaBasis, string> MixedAxisParts = new Dictionary<DeltaBasis, string>
    {
        [DeltaBasis.PerSecond] = "per second",
        [DeltaBasis.PerInterval] = "Δ per interval",
        [DeltaBasis.Level] = "value",
    };

    /// <summary>What separates the parts of a mixed axis label.</summary>
    public const string MixedAxisSeparator = " · ";

    /// <summary>The Y label when nothing is plotted (every selected counter's trend came back empty) — the
    /// label the chart carried before #3653, kept so an empty chart looks like it always did.</summary>
    public const string EmptyAxisLabel = "Value";

    /// <summary>How a grid spells a stored interval of 0 — the calculator's marker, in the words #3540's
    /// documentation and #3595's rung use for it. Not "0": a zero here would be read as "zero seconds".</summary>
    public const string UnknowableIntervalDisplay = "restart / first sample";

    /// <summary>How a grid spells a NULL interval — a row from before the family stored one (pre-V127 /
    /// pre-v60 for latch and spinlock stats). Its deltas are real; only the denominator was never recorded.</summary>
    public const string UnrecordedIntervalDisplay = "not stored";

    /// <summary>
    /// The stored type when present, else the name proxy. A counter's type does not change, so any point's non-null type
    /// classifies the whole series.
    /// </summary>
    public static DeltaBasis BasisFor(string? counterName, int? cntrType) => PerfmonCounterTypes.Kind(cntrType) switch
    {
        PerfmonCounterKind.Rate => DeltaBasis.PerSecond,
        PerfmonCounterKind.Gauge => DeltaBasis.Level,
        PerfmonCounterKind.Other => DeltaBasis.PerInterval,
        _ => BasisFor(counterName),
    };

    /// <summary>
    /// The NULL-type fallback: <see cref="DeltaBasis.PerSecond"/> when the trimmed name ends in <see cref="RateSuffix"/> or
    /// <see cref="RateSuffixParenthesised"/>, else <see cref="DeltaBasis.PerInterval"/>. Never <see cref="DeltaBasis.Level"/>,
    /// since a name is no evidence of a gauge.
    /// </summary>
    public static DeltaBasis BasisFor(string? counterName)
    {
        if (string.IsNullOrWhiteSpace(counterName))
        {
            return DeltaBasis.PerInterval;
        }

        var name = counterName.Trim();
        return name.EndsWith(RateSuffix, StringComparison.OrdinalIgnoreCase)
            || name.EndsWith(RateSuffixParenthesised, StringComparison.OrdinalIgnoreCase)
            ? DeltaBasis.PerSecond
            : DeltaBasis.PerInterval;
    }

    /// <summary>
    /// The plotted Y per sample. <see cref="DeltaBasis.Level"/> plots <see cref="DeltaSample.Value"/>. For delta bases:
    /// a null delta or interval <c>0</c> is NaN, <c>n &gt; 0</c> is <c>delta / n</c> (per second) or <c>delta</c>.
    /// A null interval (pre-column row) is the raw delta per interval, and per second is delta over the gap to the previous
    /// sample, NaN for the first (#3642) or a non-positive spacing.
    /// Samples must be in ascending time order.
    /// </summary>
    public static double[] Shape(IReadOnlyList<DeltaSample> samples, DeltaBasis basis)
    {
        ArgumentNullException.ThrowIfNull(samples);

        var ys = new double[samples.Count];
        for (var i = 0; i < samples.Count; i++)
        {
            var s = samples[i];
            if (basis == DeltaBasis.Level)
            {
                ys[i] = s.Value is long level ? level : double.NaN;
                continue;
            }

            if (s.Delta is not long delta || s.IntervalSeconds == 0)
            {
                ys[i] = double.NaN;
                continue;
            }

            if (basis == DeltaBasis.PerInterval)
            {
                ys[i] = delta;
                continue;
            }

            double seconds;
            if (s.IntervalSeconds is long stored)
            {
                /* A negative stored interval is not a state the calculator produces; treat it as unrated rather
                   than flip the sign of a rate. */
                if (stored < 0)
                {
                    ys[i] = double.NaN;
                    continue;
                }

                seconds = stored;
            }
            else if (i == 0)
            {
                ys[i] = double.NaN;
                continue;
            }
            else
            {
                seconds = (s.Time - samples[i - 1].Time).TotalSeconds;
            }

            ys[i] = PerSecond(delta, seconds) ?? double.NaN;
        }

        return ys;
    }

    /// <summary>
    /// The one per-second division: a delta over the seconds it covers when that span is positive, else <c>null</c>.
    /// <see cref="Shape"/> and the snapshot surfaces (latest-snapshot perfmon tools, bucketed trend points) all use it, so a
    /// snapshot and a chart cannot disagree on a rate. An interval of 0, a NULL one or a missing delta gives <c>null</c>.
    /// </summary>
    public static double? PerSecond(long? delta, double? intervalSeconds) =>
        delta is long d && intervalSeconds is > 0 ? d / intervalSeconds.Value : null;

    /// <summary>The legend entry: the counter's own name for a rate (its name already says <c>/sec</c>) and for
    /// a gauge (its name is its unit: <c>Total Server Memory (KB)</c>), the name plus
    /// <see cref="PerIntervalLegendSuffix"/> for a per-interval delta.</summary>
    public static string LegendLabel(string counterName, DeltaBasis basis) =>
        basis == DeltaBasis.PerInterval ? counterName + PerIntervalLegendSuffix : counterName;

    /// <summary>
    /// The one Y-axis label for the given bases: the per-second, per-interval or level label when all agree, the
    /// <see cref="MixedAxisParts"/> present joined by <see cref="MixedAxisSeparator"/> for a mix, <see cref="EmptyAxisLabel"/>
    /// when nothing was plotted.
    /// </summary>
    public static string YAxisLabel(IEnumerable<DeltaBasis> plottedBases)
    {
        ArgumentNullException.ThrowIfNull(plottedBases);

        var present = new HashSet<DeltaBasis>(plottedBases);
        if (present.Count == 0) return EmptyAxisLabel;
        if (present.Count == 1)
        {
            return present.Contains(DeltaBasis.PerSecond) ? PerSecondAxisLabel
                : present.Contains(DeltaBasis.Level) ? LevelAxisLabel
                : PerIntervalAxisLabel;
        }

        var parts = new List<string>(3);
        foreach (var basis in new[] { DeltaBasis.PerSecond, DeltaBasis.PerInterval, DeltaBasis.Level })
        {
            if (present.Contains(basis)) parts.Add(MixedAxisParts[basis]);
        }

        return string.Join(MixedAxisSeparator, parts);
    }

    /// <summary>
    /// The largest finite value in a shaped series, or <paramref name="fallback"/> when there is none, for the chart's Y ceiling.
    /// Not <c>Enumerable.Max</c>, whose NaN ordering is an implementation detail, and an all-NaN series must still give a number.
    /// </summary>
    public static double MaxFinite(IEnumerable<double> values, double fallback)
    {
        ArgumentNullException.ThrowIfNull(values);

        double? max = null;
        foreach (var v in values)
        {
            if (double.IsNaN(v) || double.IsInfinity(v)) continue;
            if (max is null || v > max.Value) max = v;
        }

        return max ?? fallback;
    }

    /// <summary>
    /// A snapshot grid's delta cell: <c>null</c> when the stored interval is the 0 marker (the delta is fabricated), the
    /// stored delta otherwise, including for a NULL interval.
    /// </summary>
    public static long? ReadableDelta(long delta, int? intervalSeconds) =>
        intervalSeconds == 0 ? null : delta;

    /// <summary>
    /// A snapshot grid's interval cell: <see cref="UnknowableIntervalDisplay"/> for the 0 marker,
    /// <see cref="UnrecordedIntervalDisplay"/> for NULL, the seconds (invariant, no grouping) otherwise.
    /// </summary>
    public static string IntervalDisplay(int? intervalSeconds) => intervalSeconds switch
    {
        null => UnrecordedIntervalDisplay,
        0 => UnknowableIntervalDisplay,
        var seconds => seconds.Value.ToString(CultureInfo.InvariantCulture),
    };
}
