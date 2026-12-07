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

namespace PerformanceMonitor.Analysis.PerfCast;

/// <summary>One lookback hour the resize engine reads (#10534): its UTC hour, the CPU count it ran on (null when no count applies, for
/// example <see cref="CpuHeadroomEngine.CpuCountForHour"/> with no count collected), its sampled CPU minutes and the mean and 95th
/// percentile of SQL Server CPU percent of that hour's box, and the query CPU seconds and executions in the hour, each null when it was
/// not collected for the hour. A value of 0 is a measured zero. A negative or non-finite query CPU or execution value is read as not
/// collected.</summary>
public sealed record ResizeLookbackHour(
    DateTime HourUtc,
    int? CpuCount,
    int SampledMinutes,
    double MeanPercent,
    double P95Percent,
    double? QueryCpuSeconds = null,
    double? Executions = null);

/// <summary>What the resize engine is asked for (#10534). <paramref name="Hours"/> are the lookback's UTC hours.
/// <paramref name="TodayCpuCount"/> is the projection's count at the as-of time (<see cref="CpuProjection.TodayCpuCount"/>).
/// <paramref name="ProjectedHours"/> are the projection's hours at <paramref name="QueriesMultiplier"/>, the multiplier it applied, in
/// percent of today's CPUs, against <paramref name="LimitPercent"/>. <paramref name="LoadCheckPassed"/> is v1's per-server load check, the
/// queries multiplier check (<see cref="QueriesMultiplierCheck.Passed"/>).</summary>
public sealed record ResizeRequest(
    IReadOnlyList<ResizeLookbackHour> Hours,
    int? TodayCpuCount,
    IReadOnlyList<CpuProjectionHour> ProjectedHours,
    double QueriesMultiplier,
    double LimitPercent,
    bool LoadCheckPassed,
    int LookaheadDays = CpuHeadroomEngine.MaxLookaheadDays);

/// <summary>
/// One side of a CPU count change (#10534), from its own counted hours only. <paramref name="FirstHourUtc"/> and
/// <paramref name="LastHourUtc"/> are the starts of its first and last counted hours, so the window runs through the end of the last.
/// <paramref name="P95Percent"/> is the continuous 95th percentile of the side's hourly 95th percentiles and <paramref name="MeanPercent"/>
/// the mean over its sampled minutes, both in percent of the side's own box. <paramref name="QueryCpuHours"/> and
/// <paramref name="ExecutionHours"/> count the hours with query CPU and with executions collected, and the per-hour figures are over those
/// hours only. A figure with no hour collected is null, never 0. <paramref name="CpuMsPerExecution"/> is the query CPU over the executions
/// in the hours that collected both, null with no such hour or no execution.
/// </summary>
public sealed record ResizeSide(
    int CpuCount,
    DateTime FirstHourUtc,
    DateTime LastHourUtc,
    int Hours,
    double P95Percent,
    double MeanPercent,
    int QueryCpuHours,
    double? QueryCpuSecondsPerHour,
    int ExecutionHours,
    double? ExecutionsPerHour,
    double? CpuMsPerExecution);

/// <summary>The newest CPU count change in the lookback, measured (#10534). <paramref name="ChangedAtUtc"/> is the first counted hour on
/// the new count. <paramref name="OlderChanges"/> are the earlier changes, oldest first, which are not compared.</summary>
public sealed record ResizeComparison(
    DateTime ChangedAtUtc,
    ResizeSide Before,
    ResizeSide After,
    IReadOnlyList<CpuCountChange> OlderChanges);

/// <summary>The capacity gap in cores at the projected load (#10534), a best case. <paramref name="CoresNeeded"/> is the fewest whole cores
/// at which <paramref name="ProjectedPeakPercent"/>, the highest projected hourly 95th percentile in percent of today's CPUs, stays at or
/// under the limit at today's CPU per batch. <paramref name="GapCores"/> is that less today's count, never below 0.</summary>
public sealed record CoresGap(
    int TodayCpuCount,
    double QueriesMultiplier,
    double ProjectedPeakPercent,
    int CoresNeeded,
    int GapCores);

/// <summary>The resize answer (#10534). <paramref name="State"/> is one of the <c>State*</c> constants on <see cref="ResizeEngine"/>.
/// <paramref name="Resize"/> is set on <see cref="ResizeEngine.StateResizeMeasured"/> only, <paramref name="Gap"/> on
/// <see cref="ResizeEngine.StateCoresGap"/> and <see cref="ResizeEngine.StateNoGap"/> only. <paramref name="HoursLeftOut"/> counts the
/// lookback hours left out: too few sampled minutes, a non-finite CPU value, or no CPU count.</summary>
public sealed record ResizeResult(
    string State,
    string Sentence,
    ResizeComparison? Resize,
    CoresGap? Gap,
    int HoursLeftOut);

/// <summary>
/// PerfCast v2 resize (#10534): what a past CPU count change bought, and with none in the lookback, the capacity gap in cores at the
/// projected load. Capacity only, never cost. Pure: the caller reads the store and runs the projection.
/// <para>Lookback hours are taken the way <see cref="CpuHeadroomEngine"/> takes them: an hour counts with at least
/// <see cref="CpuHeadroomEngine.MinimumSampledMinutes"/> sampled minutes and a finite mean and 95th percentile, a time not on the hour
/// falls in the UTC hour that holds it, and of two rows for one hour the first is kept. An hour with no CPU count is left out too, since
/// it cannot be placed on a side.</para>
/// </summary>
public static class ResizeEngine
{
    /// <summary>The counted lookback hours ran on two or more CPU counts, and the newest change is measured.</summary>
    public const string StateResizeMeasured = "resize_measured";

    /// <summary>No CPU count change in the lookback (one count, or no counted hour), and the projected peak needs more cores than today's.</summary>
    public const string StateCoresGap = "cores_gap";

    /// <summary>No CPU count change in the lookback (one count, or no counted hour), and the projected peak stays at or under the limit on today's cores.</summary>
    public const string StateNoGap = "no_gap";

    /// <summary>No CPU count change in the lookback (one count, or no counted hour), and the gap cannot be sized: the load check failed, or no CPU count was collected.</summary>
    public const string StateCannotBeSized = "cannot_be_sized";

    /// <summary>No CPU count change in the lookback (one count, or no counted hour), and no projected hour, a non-finite one, or no usable limit.</summary>
    public const string StateProjectionUnavailable = "projection_unavailable";

    /// <summary>The resize answer for one server.</summary>
    public static ResizeResult Compute(ResizeRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        var countable = request.Hours.Where(Countable).ToList();
        var counted = countable
            .GroupBy(h => CpuHeadroomEngine.HourOf(h.HourUtc))
            .Select(g => g.First() with { HourUtc = g.Key })
            .OrderBy(h => h.HourUtc)
            .ToList();
        int leftOut = request.Hours.Count - countable.Count;

        // Runs of one CPU count, oldest first. A change starts a new run.
        var runs = new List<List<ResizeLookbackHour>>();
        foreach (var hour in counted)
        {
            if (runs.Count == 0 || runs[^1][0].CpuCount != hour.CpuCount)
            {
                runs.Add(new List<ResizeLookbackHour>());
            }

            runs[^1].Add(hour);
        }

        if (runs.Count >= 2)
        {
            return Measured(runs, leftOut);
        }

        return Gap(request, leftOut);
    }

    /// <summary>An hour counts with enough sampled minutes, a finite mean and 95th percentile, and a CPU count. A second row for an hour
    /// is not left out: it folds into the hour, which keeps the first.</summary>
    private static bool Countable(ResizeLookbackHour h) =>
        h.SampledMinutes >= CpuHeadroomEngine.MinimumSampledMinutes
        && double.IsFinite(h.MeanPercent) && double.IsFinite(h.P95Percent)
        && h.CpuCount is > 0;

    private static ResizeResult Measured(List<List<ResizeLookbackHour>> runs, int leftOut)
    {
        // Only the newest change is compared: the run before it and the run after it, each from its own hours.
        var beforeRun = runs[^2];
        var afterRun = runs[^1];
        var before = Side(beforeRun);
        var after = Side(afterRun);
        var older = new List<CpuCountChange>();
        for (int i = 1; i < runs.Count - 1; i++)
        {
            older.Add(new CpuCountChange(runs[i][0].HourUtc, runs[i - 1][0].CpuCount!.Value, runs[i][0].CpuCount!.Value));
        }

        DateTime changedAt = afterRun[0].HourUtc;
        string sentence = string.Create(CultureInfo.InvariantCulture,
            $"CPU count went from {before.CpuCount} to {after.CpuCount} at {changedAt:MM-dd HH:mm} UTC. {SideSentence(before)} {SideSentence(after)} The two windows' workloads can differ, so each side's figures are shown at its own load.");
        if (older.Count > 0)
        {
            string counts = string.Join(", ", older.Select(c => string.Create(CultureInfo.InvariantCulture, $"{c.From} to {c.To} at {c.ChangedAtUtc:MM-dd HH:mm} UTC")));
            sentence += string.Create(CultureInfo.InvariantCulture,
                $" {older.Count} older CPU count change{(older.Count == 1 ? "" : "s")} ({counts}) {(older.Count == 1 ? "is" : "are")} not compared: only the newest is.");
        }

        return new ResizeResult(StateResizeMeasured, sentence, new ResizeComparison(changedAt, before, after, older), null, leftOut);
    }

    private static ResizeSide Side(List<ResizeLookbackHour> run)
    {
        var p95s = run.Select(h => h.P95Percent).OrderBy(v => v).ToArray();
        double minutes = run.Sum(h => (double)h.SampledMinutes);
        double mean = run.Sum(h => h.MeanPercent * h.SampledMinutes) / minutes;

        var cpuHours = run.Where(h => h.QueryCpuSeconds is double s && double.IsFinite(s) && s >= 0).ToList();
        var execHours = run.Where(h => h.Executions is double e && double.IsFinite(e) && e >= 0).ToList();
        var bothHours = cpuHours.Where(h => h.Executions is double e && double.IsFinite(e) && e >= 0).ToList();
        double? cpuPerHour = cpuHours.Count == 0 ? null : Round(cpuHours.Sum(h => h.QueryCpuSeconds!.Value) / cpuHours.Count);
        double? execPerHour = execHours.Count == 0 ? null : Round(execHours.Sum(h => h.Executions!.Value) / execHours.Count);
        double bothExecutions = bothHours.Sum(h => h.Executions!.Value);
        double? msPerExecution = bothHours.Count == 0 || !(bothExecutions > 0)
            ? null
            : Round(bothHours.Sum(h => h.QueryCpuSeconds!.Value) * 1000.0 / bothExecutions);

        return new ResizeSide(
            run[0].CpuCount!.Value,
            run[0].HourUtc,
            run[^1].HourUtc,
            run.Count,
            Round(CpuHeadroomEngine.PercentileSorted(p95s, 0.95)),
            Round(mean),
            cpuHours.Count,
            cpuPerHour,
            execHours.Count,
            execPerHour,
            msPerExecution);
    }

    private static string SideSentence(ResizeSide side)
    {
        string load = side.ExecutionsPerHour is double e
            ? string.Create(CultureInfo.InvariantCulture, $"at {e:0.#} executions per hour")
            : "at a load not measured (no executions collected)";
        string window = string.Create(CultureInfo.InvariantCulture,
            $"{side.FirstHourUtc:MM-dd HH:mm} to {side.LastHourUtc.AddHours(1):MM-dd HH:mm} UTC, {side.Hours} hour{(side.Hours == 1 ? "" : "s")}");
        string cpu = string.Create(CultureInfo.InvariantCulture,
            $"SQL Server CPU was {side.P95Percent:0.#}% of the box at the 95th percentile and {side.MeanPercent:0.#}% on average");
        string query = side.QueryCpuSecondsPerHour is double q
            ? side.CpuMsPerExecution is double m
                ? string.Create(CultureInfo.InvariantCulture, $", and query CPU {q:0.#} seconds per hour and {m:0.##} ms per execution")
                : string.Create(CultureInfo.InvariantCulture, $", and query CPU {q:0.#} seconds per hour with no CPU per execution measured")
            : ", and query CPU was not collected";
        return string.Create(CultureInfo.InvariantCulture, $"On {side.CpuCount} CPUs ({window}), {load}, {cpu}{query}.");
    }

    private static ResizeResult Gap(ResizeRequest request, int leftOut)
    {
        double limit = request.LimitPercent;
        if (request.ProjectedHours.Count == 0 || !double.IsFinite(limit) || limit <= 0
            || request.ProjectedHours.Any(h => !double.IsFinite(h.ProjectedP95)))
        {
            return new ResizeResult(StateProjectionUnavailable,
                "No CPU count change is in the lookback, and the CPU projection is unavailable, so the capacity gap in cores is not sized.", null, null, leftOut);
        }

        if (!request.LoadCheckPassed)
        {
            return new ResizeResult(StateCannotBeSized,
                "No CPU count change is in the lookback, and the capacity gap in cores cannot be sized from this data: the server did not pass the per-server load check, so CPU is not known to scale with its load.", null, null, leftOut);
        }

        if (request.TodayCpuCount is not int today || today <= 0)
        {
            return new ResizeResult(StateCannotBeSized,
                "The capacity gap in cores cannot be sized from this data: no CPU count was collected for the server.", null, null, leftOut);
        }

        double multiplier = request.QueriesMultiplier;
        double peak = request.ProjectedHours.Max(h => h.ProjectedP95);
        string atLoad = multiplier == 1.0 ? "at today's queries" : string.Create(CultureInfo.InvariantCulture, $"at {multiplier:0.0#}x queries");
        string atLoadLead = multiplier == 1.0 ? "At today's queries" : string.Create(CultureInfo.InvariantCulture, $"At {multiplier:0.0#}x queries");
        string within = CeilingsEngine.LookaheadWords(Math.Clamp(request.LookaheadDays, 1, CpuHeadroomEngine.MaxLookaheadDays));
        if (peak < limit)
        {
            var none = new CoresGap(today, multiplier, Round(peak), today, 0);
            return new ResizeResult(StateNoGap, string.Create(CultureInfo.InvariantCulture,
                $"No more cores are needed {atLoad}: the projected CPU peak within {within} is {peak:0.##}% of today's {today} CPUs, under the {limit:0.#}% limit."), null, none, leftOut);
        }

        // Cores used at the peak stay the same at today's CPU per batch, so the share of the box falls as one over the core count. The
        // fewest whole cores at or under the limit is that ratio rounded up, less a hair so a whole ratio is not lifted by float error.
        int needed = (int)Math.Ceiling(peak * today / limit - 1e-9);
        int gap = Math.Max(0, needed - today);
        var gapNode = new CoresGap(today, multiplier, Round(peak), Math.Max(needed, today), gap);
        if (gap == 0)
        {
            return new ResizeResult(StateNoGap, string.Create(CultureInfo.InvariantCulture,
                $"No more cores are needed {atLoad}: the projected CPU peak within {within} is {peak:0.##}% of today's {today} CPUs, at the {limit:0.#}% limit and not over it."), null, gapNode, leftOut);
        }

        return new ResizeResult(StateCoresGap, string.Create(CultureInfo.InvariantCulture,
            $"{atLoadLead}, CPU needs about {gap} more core{(gap == 1 ? "" : "s")}, {needed} in all against today's {today}, to keep the projected CPU peak within {within} ({peak:0.##}% of today's box) at or under the {limit:0.#}% limit at today's CPU per batch. This is a best case: CPU rarely scales linearly with cores, because of parallelism and memory."),
            null, gapNode, leftOut);
    }

    private static double Round(double value) => Math.Round(value, 2, MidpointRounding.AwayFromZero);
}
