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
/// One collected point of a perfmon series: when it was collected, the delta stored for the interval ending there (NULL on a
/// gauge row), and the seconds that interval covered under the three-state rule (#2234 / #3540). A positive
/// <paramref name="IntervalSeconds"/> is the measured sweep gap. <c>0</c> means "no delta knowable" (first sighting, counter
/// reset, a gap past the 3600 s policy) and the <c>Delta</c> beside it is a fabricated zero. <c>null</c> is a row with no
/// stored interval.
/// </summary>
/// <param name="Time">The collection time, in whatever clock the caller's X axis uses.</param>
/// <param name="Delta">The stored per-interval delta (summed across instances where the read does that), null on a gauge row.</param>
/// <param name="IntervalSeconds">The stored interval under the three-state rule.</param>
/// <param name="Value">The stored raw <c>cntr_value</c>, which a <see cref="DeltaBasis.Level"/> series plots. Optional because the
/// latch/spinlock grids that reuse these rules have no such column. A Level series handed null plots NaN.</param>
public readonly record struct DeltaSample(DateTime Time, long? Delta, long? IntervalSeconds, long? Value = null);

/// <summary>
/// The shaping every chart of a differenced series does before handing arrays to ScottPlot (#3653 A7, #3540). Both viewers
/// call it, and it has no <c>System.Windows</c> or ScottPlot dependency so the mactest harness can run its pins.
/// <see cref="Shape"/> divides a rate counter's delta by the stored interval and renders the unknowable point as
/// <see cref="double.NaN"/>, which ScottPlot 5 draws as a line break, so a restart reads as absence rather than zero.
///
/// <para>The classification is the stored counter type (Darling V132 / Lite v62). <see cref="BasisFor(string?, int?)"/> reads
/// <c>cntr_type</c> through <see cref="PerfmonCounterTypes"/>: <c>PERF_COUNTER_BULK_COUNT</c> is
/// <see cref="DeltaBasis.PerSecond"/>, <c>PERF_COUNTER_LARGE_RAWCOUNT</c> is <see cref="DeltaBasis.Level"/>, and any other
/// id is <see cref="DeltaBasis.PerInterval"/>. Only a NULL type (a pre-V132 row, or a point whose instance rows disagree on
/// type) falls back to <see cref="BasisFor(string?)"/>, which reads the name: a suffix of <c>/sec</c> or <c>/s)</c> is a
/// rate and everything else plots per interval. The name proxy misclassifies <c>Temp Tables Creation Rate</c> and
/// <c>Lock Wait Time (ms)</c>, which are bulk counts without the suffix. The wait-statistics <c>Lock waits</c> and
/// <c>Page latch waits</c> family mixes rate, gauge and average across instances, so it stays on the proxy.</para>
///
/// <para>It does not touch series already rated in SQL (the wait, latch, spinlock, file-I/O and query trends drop the
/// unknowable row, #3540/#3595), does not decide the cadence gap rule (<c>TimeSeriesGaps</c>, #1944), and does not divide a
/// <c>PERF_AVERAGE_BULK</c> numerator by its base because the store holds no join to the base row.</para>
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
    /// The classification a chart uses: the stored type when the row has one, the name proxy when it does not.
    /// <see cref="PerfmonCounterKind.Rate"/> is <see cref="DeltaBasis.PerSecond"/>, <see cref="PerfmonCounterKind.Gauge"/> is
    /// <see cref="DeltaBasis.Level"/>, <see cref="PerfmonCounterKind.Other"/> is <see cref="DeltaBasis.PerInterval"/>, a NULL type
    /// is <see cref="BasisFor(string?)"/>. Callers hand the series' type: a counter's type does not change, so any point's
    /// non-null type classifies the whole history.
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
    /// The plotted Y for every sample, parallel to the input. A <see cref="DeltaBasis.Level"/> series plots each
    /// <see cref="DeltaSample.Value"/> (null plots NaN) and reads neither delta nor interval. The delta bases follow the
    /// three-state interval rule:
    /// <list type="bullet">
    /// <item>delta <c>null</c> is <see cref="double.NaN"/>, there is nothing to plot.</item>
    /// <item>interval <c>0</c> is <see cref="double.NaN"/> for both bases, the delta beside it is a fabricated zero.</item>
    /// <item>interval <c>n &gt; 0</c> is <c>delta / n</c> for <see cref="DeltaBasis.PerSecond"/>, <c>delta</c>
    /// for <see cref="DeltaBasis.PerInterval"/>.</item>
    /// <item>interval <c>null</c> (a pre-column row) is the raw delta for <see cref="DeltaBasis.PerInterval"/>. For
    /// <see cref="DeltaBasis.PerSecond"/> it is the delta over the seconds to the previous sample, the LAG fallback the SQL
    /// readers use, and NaN for the first sample (a fabricated first-point rate is #3642's class) or a non-positive spacing.</item>
    /// </list>
    /// Callers hand samples in ascending time order.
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
