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

namespace PerformanceMonitor.Analysis.PerfCast;

/// <summary>
/// One hour of sampled CPU (#10524): how many of its minutes were sampled, and the mean and 95th percentile of the
/// sampled minutes' CPU percent. The percentile is the continuous one (linear between ranks), the same as PostgreSQL's
/// percentile_cont, so an hour aggregated in the store and one built here by <see cref="FromMinutes"/> agree. A feeder
/// with no mean or 95th percentile for an hour (a rollup row with a null P95, #10546) passes NaN: the engine leaves an
/// hour with a non-finite value out and counts it in the non_finite_hours assumption.
/// </summary>
public sealed record CpuHourSample(DateTime HourUtc, int SampledMinutes, double MeanPercent, double P95Percent)
{
    /// <summary>Aggregates samples into hours, one row per UTC hour that holds a sample. Its sampled minutes are the distinct
    /// minutes sampled, as the store reader counts them, so rows finer than a minute (Azure SQL Database's 15 second rows)
    /// count once per minute. The mean and 95th percentile are over every sample.</summary>
    public static IReadOnlyList<CpuHourSample> FromMinutes(IEnumerable<(DateTime SampleTimeUtc, double CpuPercent)> minutes)
    {
        ArgumentNullException.ThrowIfNull(minutes);
        return minutes
            .GroupBy(m => CpuHeadroomEngine.HourOf(m.SampleTimeUtc))
            .OrderBy(g => g.Key)
            .Select(g =>
            {
                var values = g.Select(m => m.CpuPercent).OrderBy(v => v).ToArray();
                int sampledMinutes = g.Select(m => m.SampleTimeUtc.Ticks / TimeSpan.TicksPerMinute).Distinct().Count();
                return new CpuHourSample(g.Key, sampledMinutes, values.Average(), CpuHeadroomEngine.PercentileSorted(values, 0.95));
            })
            .ToList();
    }
}

/// <summary>A CPU count reading (#10524): the number of CPUs the server had at that time.</summary>
public sealed record CpuCountSample(DateTime SampleTimeUtc, int CpuCount);

/// <summary>A capture of the server's clock (#10588): its UTC offset in minutes and its time zone id at that time, from
/// <c>collect.server_properties</c>. Either may be null on a capture that did not record it.</summary>
public sealed record ServerClockCapture(DateTime CapturedAtUtc, int? UtcOffsetMinutes, string? TimeZoneId);

/// <summary>One hour of load (#10524): Batch Requests/sec over the hour.</summary>
public sealed record LoadHourSample(DateTime HourUtc, double BatchRequestsPerSecond);

/// <summary>How a level step in the lookback is treated (#10524).</summary>
public enum LevelShiftChoice
{
    /// <summary>Use every week and mark the projection low confidence while the step is unresolved.</summary>
    Unresolved = 0,

    /// <summary>Refit from the step's start.</summary>
    SinceStep = 1,

    /// <summary>Leave the step's window out.</summary>
    Exclude = 2,

    /// <summary>Use every week, and widen the band to cover both levels.</summary>
    KeepBoth = 3,
}

/// <summary>What the CPU projection is asked for (#10524). The clock is passed in as <paramref name="AsOfUtc"/>.
/// <paramref name="LookbackDays"/> is the length of the window the history was read over, ending at the as-of time: the
/// lookback weeks are its whole weeks, so a partial hour at either edge of the window falls in the adjacent week.
/// <paramref name="ClockCaptures"/> are the server's clock captures over the window (the newest before it and every one
/// inside it, #10588). With an offset among them the hours are keyed on the server's local clock, and with none (or null)
/// they are keyed on UTC.
/// <paramref name="AllowQuiet"/> false turns the quiet answer off (#10531): the projection is never quiet and keeps every hour, as a saved
/// projection needs its hours to be checked and a tripped guardrail needs its hours to show the 95% band.</summary>
public sealed record CpuProjectionRequest(
    IReadOnlyList<CpuHourSample> CpuHours,
    IReadOnlyList<CpuCountSample> CpuCounts,
    IReadOnlyList<LoadHourSample> LoadHours,
    DateTime AsOfUtc,
    int LookaheadDays = CpuHeadroomEngine.MaxLookaheadDays,
    double QueriesMultiplier = 1.0,
    LevelShiftChoice LevelShift = LevelShiftChoice.Unresolved,
    double LimitPercent = CpuHeadroomEngine.DefaultLimitPercent,
    string SubjectName = "",
    int LookbackDays = CpuHeadroomEngine.MaxLookbackDays,
    IReadOnlyList<ServerClockCapture>? ClockCaptures = null,
    bool AllowQuiet = true,
    CpuLoadLabel? LoadLabel = null);

/// <summary>
/// How the queries multiplier's sentences name the load in <see cref="CpuProjectionRequest.LoadHours"/> (#10528). <paramref name="Load"/>
/// names it in a sentence ("batch requests"), <paramref name="Unit"/> names a value of it ("batch requests/sec") and
/// <paramref name="PerUnit"/> one unit of it ("batch request/sec"). A request with no label is read as <see cref="BatchRequests"/>.
/// </summary>
public sealed record CpuLoadLabel(string Load, string Unit, string PerUnit)
{
    /// <summary>The hourly Batch Requests/sec, the load every request carries unless it says otherwise.</summary>
    public static CpuLoadLabel BatchRequests { get; } = new("batch requests", "batch requests/sec", "batch request/sec");

    /// <summary>The hourly CPU tied to databases, in percent of today's CPUs: the load the tenant unit passes (#10528).</summary>
    public static CpuLoadLabel DatabaseCpu { get; } = new("the CPU tied to databases", "percent of today's CPUs tied to databases", "point of CPU tied to databases");

    /// <summary>#10539: the hourly CPU tied to schemas, in percent of today's CPUs: the load the schema tenant unit passes.</summary>
    public static CpuLoadLabel SchemaCpu { get; } = new("the CPU tied to schemas", "percent of today's CPUs tied to schemas", "point of CPU tied to schemas");

    /// <summary>#10539: the hourly CPU tied to Resource Governor workload groups, in percent of today's CPUs: the load the workload group
    /// tenant unit passes.</summary>
    public static CpuLoadLabel WorkloadGroupCpu { get; } = new("the CPU tied to workload groups", "percent of today's CPUs tied to workload groups", "point of CPU tied to workload groups");
}

/// <summary>
/// One projected hour (#10524), in percent of today's CPUs at the queries multiplier applied. The band is around the
/// hourly 95th percentile projection.
/// </summary>
public sealed record CpuProjectionHour(
    DateTime HourUtc,
    double ProjectedP95,
    double ProjectedMean,
    double Lower80,
    double Upper80,
    double Lower95,
    double Upper95);

/// <summary>A CPU count change inside the lookback (#10524).</summary>
public sealed record CpuCountChange(DateTime ChangedAtUtc, int From, int To);

/// <summary>
/// A step in the daily level inside the lookback with no CPU count change (#10524). <paramref name="EndUtc"/> is null
/// while the step runs to the end of the lookback. <paramref name="LevelOutside"/> and <paramref name="LevelInside"/> are
/// the mean daily CPU level of the counted days outside and inside the step, as measured.
/// </summary>
public sealed record CpuLevelStep(
    DateTime StartUtc,
    DateTime? EndUtc,
    double LevelOutside,
    double LevelInside,
    LevelShiftChoice Treatment,
    string Sentence);

/// <summary>
/// The per-server queries multiplier check (#10524): the hourly mean CPU fitted against Batch Requests/sec on the quieter
/// 80% of hours by load, judged on the busiest 20%. <paramref name="Slope"/> moves the projected mean, which is held at or
/// under the projected 95th percentile. <paramref name="P95Slope"/> moves the projected 95th percentile and its band: the
/// 95th percentile's own slope when its fit passes the same check (<paramref name="P95FitHolds"/>), else the larger of that
/// slope and <paramref name="Slope"/>. With <paramref name="P95FitHolds"/> false there is no reach with growth, no date
/// from growth and no quiet answer past today's queries, and below 1x the 95th percentile and its band do not move (#10796).
/// <paramref name="P95FitFailure"/> names which part of that fit's check failed (#10852), and is None when it holds or the check did
/// not run.
/// </summary>
public sealed record QueriesMultiplierCheck(
    bool Passed,
    int Hours,
    double Slope,
    double Intercept,
    double InSampleError,
    double BusyHourError,
    double HighestLoad,
    double HighestMultiplier,
    string Sentence,
    double P95Slope,
    bool P95FitHolds,
    P95FitFailure P95FitFailure = P95FitFailure.None);

/// <summary>
/// Which part of the hourly 95th percentile's own fit check failed (#10852): <see cref="Slope"/> when its slope against the load is not
/// above 0, <see cref="BusiestHours"/> when its error on the busiest 20% passes the limit times its floored in-sample error, <see cref="Both"/>
/// when both fail. <see cref="P95FitFailureWords.Words"/> gives the reason phrase every weak fit sentence uses.
/// </summary>
public enum P95FitFailure
{
    None,
    Slope,
    BusiestHours,
    Both,
}

/// <summary>The reason phrase for a weak hourly 95th percentile fit (#10852), shared by the headroom and resize sentences so they name
/// the same reason.</summary>
public static class P95FitFailureWords
{
    /// <summary>The phrase for <paramref name="failure"/> against <paramref name="label"/>'s load. None gives the busiest hours'
    /// words, so a caller that does not carry the reason keeps them.</summary>
    public static string Words(P95FitFailure failure, CpuLoadLabel label) => failure switch
    {
        P95FitFailure.Slope => $"the hourly 95th percentile does not rise with {label.Load}",
        P95FitFailure.Both => $"the hourly 95th percentile does not rise with {label.Load}, and its own fit misses the busiest 20%",
        _ => $"the hourly 95th percentile's own fit against {label.Load} misses the busiest 20%",
    };

    /// <summary>The failure of a fit whose slope rises or not and whose busiest hours pass or not.</summary>
    public static P95FitFailure Of(bool slopeRises, bool busiestHoursHold) => (slopeRises, busiestHoursHold) switch
    {
        (true, true) => P95FitFailure.None,
        (false, true) => P95FitFailure.Slope,
        (true, false) => P95FitFailure.BusiestHours,
        _ => P95FitFailure.Both,
    };
}

/// <summary>
/// The CPU headroom projection (#10524). <paramref name="NoProjectionReason"/> is set, and the rest is empty apart from
/// <paramref name="Summary"/> (state NoData), when the history holds no hour to project from. The summary's today's use
/// is the highest hourly 95th percentile in the 24 hours before the request's as-of time, in percent of today's CPUs,
/// null with a today_use assumption when those hours hold no counted hour. <paramref name="Hours"/> is empty on a quiet
/// answer, which carries only its sentence. <paramref name="QueriesMultiplierApplied"/> is the requested multiplier
/// clamped to the highest offered when the check passes, else 1. <paramref name="ProjectedWeeklyPeak"/> is the highest
/// projected hourly 95th percentile over the lookahead's hours at it, to 2 places, the same multiplier as <paramref name="Hours"/> and the
/// peak in the headroom sentence. <see cref="UnroundedPeakPercent"/> and <see cref="UnroundedTodayPeakPercent"/> are the same peak unrounded,
/// at that multiplier and at today's queries.
/// <paramref name="BandMeasured"/> is false when the history is too thin for a band (or there is no projection): the
/// band fields of <paramref name="Hours"/> then equal the projection and carry no measured spread, so a consumer shows
/// no band.
/// <paramref name="CpuCountChanges"/> lists at most <see cref="CpuHeadroomEngine.MaxCpuCountChangesListed"/> changes, the first and
/// the newest, and <see cref="CpuCountChangesLeftOut"/> counts the rest (#10640).
/// </summary>
public sealed record CpuProjection(
    string? NoProjectionReason,
    int? TodayCpuCount,
    int LookbackWeeksUsed,
    double QueriesMultiplierApplied,
    double ProjectedWeeklyPeak,
    IReadOnlyList<CpuProjectionHour> Hours,
    IReadOnlyList<CpuCountChange> CpuCountChanges,
    string? CpuCountSentence,
    CpuLevelStep? LevelStep,
    QueriesMultiplierCheck? Multiplier,
    PerfCastSummary Summary,
    bool BandMeasured)
{
    /// <summary>
    /// The lookahead hours the headroom was judged on (#10533), unrounded, so the first at or over the limit is the headroom's
    /// reached_at_utc: at today's queries on ReachedAtToday, at the multiplier applied when a reach with growth carries a date, and at
    /// today's queries otherwise, where no hour reaches the limit. Every hour, also on a quiet answer. Empty with no projection.
    /// </summary>
    public IReadOnlyList<CeilingHour> HeadroomHours { get; init; } = [];

    /// <summary>The queries multiplier <see cref="HeadroomHours"/> are at (#10533): the one applied when a reach with growth carries a date,
    /// else 1.</summary>
    public double HeadroomMultiplier { get; init; } = 1.0;

    /// <summary>The hour of the week the projection keys a UTC hour on (#10533): the server's local clock when its UTC offset was captured,
    /// else UTC.</summary>
    public Func<DateTime, int> HourOfWeek { get; init; } = CpuHeadroomEngine.HourOfWeek;

    /// <summary>The lookback's UTC hours the fit used (#10686): with level_shift since_step the hours from the step, with exclude every hour
    /// outside the step's window, else every counted hour. Null when the projection did not say, which reads as every hour.</summary>
    public IReadOnlySet<DateTime>? FitHoursUtc { get; init; }

    /// <summary>The CPU count changes inside the lookback that <see cref="CpuCountChanges"/> leaves out, between its first and its newest
    /// (#10640). 0 when every change is listed.</summary>
    public int CpuCountChangesLeftOut { get; init; }

    /// <summary>The highest projected hourly 95th percentile over the lookahead's hours at <see cref="QueriesMultiplierApplied"/>, unrounded,
    /// in percent of today's CPUs (#10534): <see cref="ProjectedWeeklyPeak"/> before its rounding, so a peak a hair over a limit is over it.
    /// Set on a quiet answer too, and null with no projection.</summary>
    public double? UnroundedPeakPercent { get; init; }

    /// <summary>The same peak at today's queries (1x), unrounded, over the same hours (#10534). Null with no projection.</summary>
    public double? UnroundedTodayPeakPercent { get; init; }
}
