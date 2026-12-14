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
using PerformanceMonitor.Darling.Storage.FinOps;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The resize engine's inputs (#10534), built from v1's CPU projection and the resize store read. Pure: the caller reads the store and
/// runs the projection, with <see cref="CpuProjectionRequest.AllowQuiet"/> false as the save path runs it, and nothing read here is
/// removed by a quiet answer.
/// </summary>
internal static class DarlingMcpHeadroomResize
{
    private const int MinutesPerHour = 60;

    /// <summary>
    /// The <see cref="ResizeRequest"/> for one server. <paramref name="projectionRequest"/> is the request <paramref name="projection"/>
    /// was run on, and <paramref name="read"/> the resize read over the same window
    /// (<see cref="DarlingPerfCastResizeReader.ReadAsync"/>).
    /// <para>The lookback hours are the projection's CPU hours, each in percent of its own hour's box, with the query CPU seconds,
    /// executions, collected minutes and covered start of the same UTC hour from the read. A CPU hour with no query hour, or a query hour with null
    /// figures, is not collected, never 0. The CPU count readings are the projection request's, the one count snapshot today's count,
    /// both peaks and the hours' scale come from, so the engine places each hour on a count from the same samples the projection scales
    /// by, never from a later read that a new count sample could split from it, and an hour that holds a change is left out and counted
    /// under <see cref="ResizeHoursLeftOut.CpuCountChange"/>. Each side's figures then come from its own hours only.</para>
    /// <para>From the projection: today's CPU count, the unrounded peak at the multiplier applied and at today's queries, the load
    /// check, the 95th percentile fit and the part of its check that failed, the low-confidence flag and the limit, and the lookahead from its request. The gap is asked at
    /// the multiplier the projection applied when the load check passed, else at the multiplier asked for: the projection is then at
    /// 1x, so the engine withholds that multiplier's gap and sizes today's beside it. The load label is the request's, so a fit against
    /// the CPU tied to databases is named so.</para>
    /// </summary>
    internal static ResizeRequest BuildRequest(CpuProjectionRequest projectionRequest, CpuProjection projection, PerfCastResizeRead read)
    {
        ArgumentNullException.ThrowIfNull(projectionRequest);
        ArgumentNullException.ThrowIfNull(projection);
        ArgumentNullException.ThrowIfNull(read);

        var queryByHour = read.QueryHours
            .GroupBy(q => CpuHeadroomEngine.HourOf(q.HourUtc))
            .ToDictionary(g => g.Key, g => g.First());
        var hours = projectionRequest.CpuHours
            .Select(h =>
            {
                queryByHour.TryGetValue(CpuHeadroomEngine.HourOf(h.HourUtc), out var q);
                return new ResizeLookbackHour(
                    h.HourUtc, h.SampledMinutes, h.MeanPercent, h.P95Percent, q?.QueryCpuSeconds, q?.Executions, CollectedMinutes(q?.CollectedMinutes), q?.CoveredFromUtc);
            })
            .ToList();

        bool passed = projection.Multiplier?.Passed ?? false;
        double asked = double.IsFinite(projectionRequest.QueriesMultiplier) ? projectionRequest.QueriesMultiplier : 1.0;
        return new ResizeRequest(
            hours,
            projectionRequest.CpuCounts,
            projection.TodayCpuCount,
            projection.UnroundedPeakPercent,
            passed ? projection.QueriesMultiplierApplied : asked,
            projection.Summary.Limit.Value,
            passed,
            projection.Multiplier?.P95FitHolds ?? false,
            projection.Summary.LowConfidence,
            projectionRequest.LookaheadDays,
            projection.UnroundedTodayPeakPercent,
            projectionRequest.LoadLabel,
            projection.Multiplier?.P95FitFailure ?? P95FitFailure.None);
    }

    /// <summary>The read's collected minutes, at most 60, part minutes kept so an hour of 90 seconds is 1.5 minutes, never 0 or 2:
    /// null stays null (not measured).</summary>
    private static double? CollectedMinutes(double? minutes) =>
        minutes is double m && double.IsFinite(m) ? Math.Clamp(m, 0, MinutesPerHour) : null;
}
