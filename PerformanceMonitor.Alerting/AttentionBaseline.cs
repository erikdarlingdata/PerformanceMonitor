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
using System.Linq;

namespace PerformanceMonitor.Alerting;

/// <summary>One calendar minute in which the attention collector had a successful run, with the attentions its count rows hold
/// (zero when the run counted nothing). The bucket of <c>tools/attention-rate-measure.sql</c> (#5736).</summary>
/// <param name="Minute">The minute (naive UTC, seconds zero).</param>
/// <param name="Attentions">The sum of the minute's <c>count</c> rows.</param>
public sealed record AttentionMinute(DateTime Minute, long Attentions);

/// <summary>One server's normal attention rate (#5736): the p99.9 of its 3-minute average attention rate over the trailing
/// <see cref="AttentionBaselineMath.LookbackDays"/> days, the <c>p999_3min_avg</c> column of <c>tools/attention-rate-measure.sql</c>.</summary>
/// <param name="P999ThreeMinuteAverage">The baseline, attentions per minute.</param>
/// <param name="MinutesObserved">Minutes of capture the figure rests on: the run minutes on a one-minute schedule, otherwise the time between
/// runs with no hole in it.</param>
/// <param name="CapturedFrom">The first bucket's minute.</param>
/// <param name="CapturedTo">The last bucket's minute.</param>
public sealed record AttentionBaseline(double P999ThreeMinuteAverage, int MinutesObserved, DateTime CapturedFrom, DateTime CapturedTo)
{
    /// <summary>Why the server has no baseline, or null when <see cref="P999ThreeMinuteAverage"/> is one.</summary>
    public string? NoBaselineReason { get; init; }

    /// <summary>The baseline, or null when there is none.</summary>
    public double? Rate => NoBaselineReason is null ? P999ThreeMinuteAverage : null;
}

/// <summary>The relative bars the Client Timeouts alert grades with (#5736). The floors are the settings' own Warning and Critical bars.</summary>
/// <param name="Baseline">The server's p99.9 3-minute average, or null while it has under a day of capture.</param>
/// <param name="WarningMultiple">Warning is at least this many times the baseline.</param>
/// <param name="CriticalMultiple">Critical is at least this many times the baseline.</param>
public sealed record AttentionRelativeBars(double? Baseline, int WarningMultiple, int CriticalMultiple)
{
    /// <summary>Why <see cref="Baseline"/> is null, for the alert text.</summary>
    public string? NoBaselineReason { get; init; }
}

/// <summary>
/// The baseline rule of the relative Client Timeouts bars (#5736), shared by both stores: the p99.9 of the rolling
/// average over at least 3 minutes of the per-minute buckets (<see cref="AttentionMinute"/>). On a one-minute schedule a
/// window is three CONSECUTIVE run minutes, as <c>p999_3min_avg</c> in <c>tools/attention-rate-measure.sql</c>. On a
/// slower one it is the runs since the newest run at least 3 minutes older, divided by the real time between them. A hole
/// breaks a window on both, and the percentile is continuous (linear interpolation).
/// </summary>
public static class AttentionBaselineMath
{
    /// <summary>How far back the baseline reads, in days.</summary>
    public const int LookbackDays = 7;

    /// <summary>The capture a server needs before it has a baseline: the first bucket to the last must span this many days.</summary>
    public const int MinimumCaptureDays = 1;

    /// <summary>The minutes with a successful run a server needs before it has a baseline, on top of the first-to-last span: half a day. One stray run
    /// two days ago plus an hour of recent capture spans a day but observes almost nothing, and is not a baseline.</summary>
    public const int MinimumObservedMinutes = 720;

    /// <summary>How long a computed baseline is kept before it is read again, in hours.</summary>
    public const int RefreshHours = 24;

    /// <summary>How long a "no baseline yet" answer is kept before it is read again, in minutes. Short, so a server that crosses the capture
    /// minimum is graded on its baseline within the hour and not a day later.</summary>
    public const int NoBaselineRefreshMinutes = 60;

    /// <summary>How long a failed baseline read waits before it is tried again, in minutes. Until then the floors alone grade.</summary>
    public const int RetryAfterFailureMinutes = 30;

    /// <summary>The percentile of the baseline.</summary>
    public const double Percentile = 0.999;

    /// <summary>Warning bar multiple, shipped default.</summary>
    public const int DefaultWarningMultiple = 3;

    /// <summary>Critical bar multiple, shipped default.</summary>
    public const int DefaultCriticalMultiple = 10;

    /// <summary>Both stores apply this on read: each multiple is at least 1 and Critical is never below Warning.</summary>
    public static (int Warning, int Critical) ClampMultiples(int warning, int critical)
    {
        var w = Math.Max(1, warning);
        return (w, Math.Max(w, critical));
    }

    /// <summary>The length a rolling window covers at least, in minutes.</summary>
    private const int WindowMinutes = 3;

    /// <summary>
    /// The baseline of <paramref name="minutes"/>, or null when the server has under <see cref="MinimumCaptureDays"/> day of capture
    /// (first bucket to last), under <see cref="MinimumObservedMinutes"/> observed minutes, or no window exists.
    /// </summary>
    public static AttentionBaseline? Compute(IReadOnlyList<AttentionMinute> minutes) =>
        ComputeOrExplain(minutes) is { NoBaselineReason: null } baseline ? baseline : null;

    /// <summary><see cref="Compute"/>, but a server with no baseline gets an answer that carries the reason
    /// (<see cref="AttentionBaseline.NoBaselineReason"/>), for the alert text.</summary>
    public static AttentionBaseline ComputeOrExplain(IReadOnlyList<AttentionMinute> minutes)
    {
        if (minutes.Count == 0)
        {
            return Missing(0, default, default, $"the last {LookbackDays} days hold no successful collection");
        }

        var ordered = minutes.OrderBy(m => m.Minute).ToList();
        var from = ordered[0].Minute;
        var to = ordered[^1].Minute;
        var gaps = ordered.Zip(ordered.Skip(1), (a, b) => (b.Minute - a.Minute).TotalMinutes).OrderBy(g => g).ToList();
        var cadence = gaps.Count == 0 ? 1d : (gaps[(gaps.Count - 1) / 2] + gaps[gaps.Count / 2]) / 2d;

        /* A gap of two runs' length is a missed run: no window crosses it, and it is not observed time. */
        var hole = 2 * cadence;
        var observed = cadence <= 1 ? ordered.Count : (int)gaps.Where(g => g < hole).Sum();

        if (to - from < TimeSpan.FromDays(MinimumCaptureDays))
        {
            return Missing(observed, from, to, $"it has under {MinimumCaptureDays} day of capture");
        }

        if (observed < MinimumObservedMinutes)
        {
            return Missing(observed, from, to, string.Create(CultureInfo.InvariantCulture,
                $"the last {LookbackDays} days hold only {observed} minutes of capture and it needs {MinimumObservedMinutes}"));
        }

        var averages = cadence <= 1 ? ConsecutiveMinuteAverages(ordered) : SpanAverages(ordered, hole);
        if (averages.Count == 0)
        {
            return Missing(observed, from, to, $"no stretch of the last {LookbackDays} days has collections close enough together to average");
        }

        averages.Sort();
        var position = (averages.Count - 1) * Percentile;
        var low = (int)Math.Floor(position);
        var high = Math.Min(low + 1, averages.Count - 1);
        var value = averages[low] + ((averages[high] - averages[low]) * (position - low));
        return new AttentionBaseline(value, observed, from, to);
    }

    private static AttentionBaseline Missing(int observed, DateTime from, DateTime to, string reason) =>
        new(0, observed, from, to) { NoBaselineReason = reason };

    private static List<double> ConsecutiveMinuteAverages(List<AttentionMinute> ordered)
    {
        var averages = new List<double>(ordered.Count);
        for (var i = 2; i < ordered.Count; i++)
        {
            if (ordered[i].Minute - ordered[i - 2].Minute == TimeSpan.FromMinutes(2))
            {
                averages.Add((ordered[i - 2].Attentions + ordered[i - 1].Attentions + ordered[i].Attentions) / 3d);
            }
        }

        return averages;
    }

    /// <summary>The evaluator's rule for any schedule: runs are taken newest first until the run before the oldest taken one is
    /// <see cref="WindowMinutes"/> or more back, and their counts are divided by that time.</summary>
    private static List<double> SpanAverages(List<AttentionMinute> ordered, double hole)
    {
        var averages = new List<double>(ordered.Count);
        for (var i = 1; i < ordered.Count; i++)
        {
            long total = 0;
            for (var j = i - 1; j >= 0 && (ordered[j + 1].Minute - ordered[j].Minute).TotalMinutes < hole; j--)
            {
                total += ordered[j + 1].Attentions;
                var covered = (ordered[i].Minute - ordered[j].Minute).TotalMinutes;
                if (covered >= WindowMinutes)
                {
                    averages.Add(total / covered);
                    break;
                }
            }
        }

        return averages;
    }
}
