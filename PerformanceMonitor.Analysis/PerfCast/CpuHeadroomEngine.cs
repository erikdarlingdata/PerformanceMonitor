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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Analysis.PerfCast;

/// <summary>
/// The PerfCast CPU headroom projection (#10524, part of #10523). Pure: hourly CPU, CPU counts and hourly load in, the
/// projection out, with no store access. Only Darling feeds it, from its store reader: PerfCast is a Darling feature.
/// <list type="bullet">
/// <item>CPU is cores used: each hour's CPU percent times that hour's CPU count, shown as a percent of today's CPU count,
/// the last count sampled before the as-of time. A CPU count change is applied and stated, never read as a workload
/// change.</item>
/// <item>Each hour of the week is projected as the median of that hour over the lookback weeks, for the hourly 95th
/// percentile and the hourly mean. Hours of the week and of the day, and days, are on the server's local clock when its
/// UTC offset was captured (#10588), so a daylight saving change does not split a local peak over two hours, and on UTC
/// when it was not. Hours are whole UTC hours, so an offset change by part of an hour (Lord Howe Island's 30 minutes) can
/// split one, which an assumption states (#10629).</item>
/// <item>The band comes from predicting each lookback week from the others with the same model: the residuals' 10th and
/// 90th percentiles (80%) and 2.5th and 97.5th (95%), widened for week k ahead of n lookback weeks by sqrt(1 + k/n).</item>
/// <item>A level step is a window of days whose weekday-adjusted level differs from the rest by at least
/// <see cref="StepMinimumPoints"/> points and <see cref="StepMinimumFraction"/> of the rest's level.</item>
/// <item>The queries multiplier is offered only where CPU fitted against load on the quieter 80% of hours predicts the
/// busiest 20% within <see cref="BusyErrorRatioLimit"/> times its in-sample error, and only up to the highest load
/// shown. No hour is projected past measured load.</item>
/// <item>History whose last counted hour ends more than <see cref="StaleHistoryDays"/> before the as-of time is low
/// confidence.</item>
/// </list>
/// </summary>
public static class CpuHeadroomEngine
{
    /// <summary>The longest lookahead, and the default.</summary>
    public const int MaxLookaheadDays = 28;

    /// <summary>The longest lookback, and the default: the raw minute CPU the store keeps.</summary>
    public const int MaxLookbackDays = 28;

    /// <summary>The highest queries multiplier a caller may ask for (<c>get_headroom_projection</c> and the Viewer's PerfCast tab refuse
    /// a larger one, a non-finite one and one at or under 0). The engine applies at most what the server offers.</summary>
    public const double MaxQueriesMultiplier = 10.0;

    /// <summary>#11073: a queries multiplier as the answers and sentences show it: to the hundredth, or, for a positive one that would
    /// show as 0, to its first two significant digits (0.004 shows as 0.004), so a load that is applied never reads as 0.</summary>
    public static double ShownMultiplier(double multiplier)
    {
        double hundredth = Math.Round(multiplier, 2, MidpointRounding.AwayFromZero);
        if (hundredth != 0 || !(multiplier > 0) || !double.IsFinite(multiplier))
            return hundredth;
        return double.Parse(SmallMultiplierText(multiplier), CultureInfo.InvariantCulture);
    }

    /// <summary>#11073: <see cref="ShownMultiplier"/> as the sentences write it, with at least <paramref name="minDecimals"/> decimals (0 to
    /// 2) and never in exponent notation, so the sentence and the reply's number agree and a positive multiplier never reads as 0x, however
    /// small (1e-16 shows as 0.0000000000000001).</summary>
    public static string ShownMultiplierText(double multiplier, int minDecimals = 0)
    {
        double hundredth = Math.Round(multiplier, 2, MidpointRounding.AwayFromZero);
        if (hundredth != 0 || !(multiplier > 0) || !double.IsFinite(multiplier))
            return hundredth.ToString(minDecimals switch { >= 2 => "0.00", 1 => "0.0#", _ => "0.##" }, CultureInfo.InvariantCulture);
        return SmallMultiplierText(multiplier);
    }

    /// <summary>A positive multiplier under 0.005 to its first two significant digits, written out with no exponent: the digits of its
    /// one-decimal scientific form, after the zeros its exponent places before them, with a trailing zero digit dropped.</summary>
    private static string SmallMultiplierText(double multiplier)
    {
        string scientific = multiplier.ToString("E1", CultureInfo.InvariantCulture);
        int exponent = int.Parse(scientific.AsSpan(scientific.IndexOf('E') + 1), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture);
        string digits = scientific[2] == '0' ? scientific[..1] : scientific[..1] + scientific[2];
        return "0." + new string('0', -exponent - 1) + digits;
    }

    /// <summary>The CPU limit by default, in percent of today's CPUs.</summary>
    public const double DefaultLimitPercent = 80.0;

    /// <summary>An hour counts with at least this many sampled minutes.</summary>
    public const int MinimumSampledMinutes = 30;

    /// <summary>A day counts toward the level step search with at least this many counted hours.</summary>
    public const int StepMinimumHoursPerDay = 12;

    /// <summary>A level step's window and the rest of the lookback each hold at least this many days.</summary>
    public const int StepMinimumDays = 5;

    /// <summary>A level step moves the level by at least this many points of today's CPUs.</summary>
    public const double StepMinimumPoints = 5.0;

    /// <summary>A level step moves the level by at least this fraction of the level outside it.</summary>
    public const double StepMinimumFraction = 0.25;

    /// <summary>The multiplier check needs at least this many hours with both CPU and load.</summary>
    public const int MultiplierMinimumHours = 24;

    /// <summary>The busy-hour error may be at most this many times the in-sample error.</summary>
    public const double BusyErrorRatioLimit = 1.5;

    /// <summary>The in-sample error is floored at this many points, so a near-perfect fit is not judged on noise.</summary>
    public const double InSampleErrorFloor = 0.25;

    /// <summary>A projection is quiet when its outer band at the highest multiplier offered stays at or under this
    /// fraction of the limit.</summary>
    public const double QuietFraction = 0.5;

    /// <summary>History used is thin, with no band, when it covers fewer than this many days of at least
    /// <see cref="StepMinimumHoursPerDay"/> counted hours.</summary>
    public const int ThinCoveredDays = 14;

    /// <summary>History used is thin, with no band, when its counted hours fall in fewer than this many of the 24 hours of
    /// the day (local when the server's offset was captured, else UTC), so hours never observed are not projected with a
    /// confident band from the other hours.</summary>
    public const int ThinHoursOfDay = 20;

    /// <summary>History is stale, and the projection low confidence, when its last counted hour ends more than this many
    /// days before the as-of time (a collector that stopped).</summary>
    public const double StaleHistoryDays = 1.0;

    /// <summary>The most CPU count changes a projection lists (#10640): the first change in the lookback and the newest ones
    /// after it. The changes between them are counted in <see cref="CpuProjection.CpuCountChangesLeftOut"/> and named at the end
    /// of the CPU count sentence, so a server whose sampled CPU count keeps changing keeps a saved projection's detail and the
    /// <c>get_headroom_projection</c> answer inside the answer budget. The level step search still reads every change.</summary>
    public const int MaxCpuCountChangesListed = 20;

    private const int HoursPerWeek = 168;

    private const int MinutesPerHour = 60;

    /// <summary>Projects CPU headroom from the history in <paramref name="request"/>.</summary>
    public static CpuProjection Project(CpuProjectionRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        int lookaheadDays = Math.Clamp(request.LookaheadDays, 1, MaxLookaheadDays);
        double limitPercent = request.LimitPercent > 0 && double.IsFinite(request.LimitPercent) ? request.LimitPercent : DefaultLimitPercent;
        double requestedMultiplier = double.IsFinite(request.QueriesMultiplier) ? request.QueriesMultiplier : 1.0;
        // #10528: how the sentences name the load the multiplier rides on.
        var label = request.LoadLabel ?? CpuLoadLabel.BatchRequests;

        // An hour with a non-finite mean or 95th percentile (a feeder with no 95th percentile for an hour passes NaN) is
        // left out and counted, never read as a value.
        int nonFiniteHours = request.CpuHours.Count(h => !IsFinite(h));
        var counted = request.CpuHours
            .Where(h => h.SampledMinutes >= MinimumSampledMinutes)
            .Where(IsFinite)
            .GroupBy(h => HourOf(h.HourUtc))
            .Select(g => g.First() with { HourUtc = g.Key })
            .OrderBy(h => h.HourUtc)
            .ToList();
        var subject = new PerfCastSubject("server", request.SubjectName ?? "");
        PerfCastAssumption? nonFiniteAssumption = nonFiniteHours == 0
            ? null
            : new PerfCastAssumption("non_finite_hours", string.Create(
                CultureInfo.InvariantCulture,
                $"{nonFiniteHours} CPU hour{(nonFiniteHours == 1 ? " has" : "s have")} no finite mean or 95th percentile and {(nonFiniteHours == 1 ? "is" : "are")} left out."));
        if (counted.Count == 0)
        {
            string reason = string.Create(CultureInfo.InvariantCulture, $"No hour in the lookback has {MinimumSampledMinutes} or more sampled CPU minutes, so there is nothing to project from.");
            var noDataAssumptions = new List<PerfCastAssumption> { new("counted_hours", string.Create(CultureInfo.InvariantCulture, $"An hour counts when at least {MinimumSampledMinutes} of its minutes were sampled.")) };
            if (nonFiniteAssumption is not null)
            {
                noDataAssumptions.Add(nonFiniteAssumption);
            }

            var noData = new PerfCastSummary(
                subject,
                null,
                new PerfCastLimit("cpu", limitPercent, "percent of today's CPUs", string.Create(CultureInfo.InvariantCulture, $"{limitPercent:0.#}% CPU")),
                new PerfCastHeadroom(PerfCastHeadroomState.NoData, "queries", null, 1.0, null, reason),
                noDataAssumptions,
                true,
                null);
            return new CpuProjection(reason, null, 0, 1.0, 0, Array.Empty<CpuProjectionHour>(), Array.Empty<CpuCountChange>(), null, null, null, noData, false);
        }

        // Count samples are compared in UTC, a Local time converted first as HourOf does, so the hour each count applies to
        // and each change's time are UTC.
        var counts = request.CpuCounts
            .Where(c => c.CpuCount > 0)
            .Select(c => c with { SampleTimeUtc = ToUtc(c.SampleTimeUtc) })
            .OrderBy(c => c.SampleTimeUtc)
            .ToList();
        DateTime lookbackEnd = counted[^1].HourUtc.AddHours(1);
        // Today's CPU count is the count at the as-of time, so a change after the last counted hour still sets it.
        DateTime asOf = ToUtc(request.AsOfUtc);
        int? todayCount = counts.Count == 0 ? null : CountBefore(counts, asOf);

        // Cores used, in today's box.
        var hours = counted.Select(h =>
        {
            double scale = todayCount is int today && CountAt(counts, h.HourUtc) is int then ? (double)then / today : 1.0;
            return new ScaledHour(h.HourUtc, h.MeanPercent * scale, h.P95Percent * scale, h.SampledMinutes);
        }).ToList();

        var changes = CountChanges(counts, counted[0].HourUtc, asOf > lookbackEnd ? asOf : lookbackEnd);
        var (listedChanges, changesLeftOut) = ListedCountChanges(changes);
        string? countSentence = changes.Count == 0 || todayCount is null ? null : DescribeCountChanges(listedChanges, changesLeftOut, todayCount.Value);

        // The clock the hours of the week and of the day, and the days, are keyed on (#10588).
        var clock = HeadroomClock.From(request.ClockCaptures);
        string clockWord = clock.IsLocal ? "local" : "UTC";
        // The counted hours' clock sources are told apart (#10629): a zone that resolves on the newest capture does not make the
        // hours under older offset-only captures zone-aware.
        int zonedHours = clock.IsLocal ? counted.Count(h => clock.ZoneAt(h.HourUtc)) : 0;
        int offsetOnlyHours = clock.IsLocal ? counted.Count - zonedHours : 0;
        // The projected hours run from the as-of time's hour for the lookahead, the window the part-hour check and the lookahead's
        // clock source are judged on.
        DateTime projectedStart = HourOf(request.AsOfUtc);
        DateTime projectedEnd = projectedStart.AddDays(lookaheadDays);
        var assumptions = new List<PerfCastAssumption>
        {
            new("counted_hours", string.Create(CultureInfo.InvariantCulture, $"An hour counts when at least {MinimumSampledMinutes} of its minutes were sampled.")),
            !clock.IsLocal
                ? new PerfCastAssumption("utc_hours", "Hours are UTC, because no UTC offset was captured for the server. A daylight saving change inside the lookback moves local-time peaks by an hour, so it can flatten a daily peak by up to half its height.")
                : new PerfCastAssumption("local_hours", LocalHoursSentence(clock, counted.Count, zonedHours, offsetOnlyHours, projectedStart, projectedEnd)),
            todayCount is int c
                ? new PerfCastAssumption("cores_used", string.Create(CultureInfo.InvariantCulture, $"CPU is cores used, each hour's CPU percent times that hour's CPU count, shown as a percent of today's {c} CPUs."))
                : new PerfCastAssumption("cores_used", "No CPU count was collected, so CPU percent is used as it was sampled."),
        };
        if (nonFiniteAssumption is not null)
        {
            assumptions.Add(nonFiniteAssumption);
        }

        // Hour buckets are UTC hours, so an offset that moves by part of an hour (#10629) leaves them on different local spans
        // on either side of the change. It is stated, not corrected.
        // The check ends where the projected hours end, so a change after the last projected hour is not stated.
        if (clock.PartHourShiftBetween(counted[0].HourUtc, projectedEnd > lookbackEnd ? projectedEnd : lookbackEnd))
        {
            assumptions.Add(new("part_hour_offset_change", "The server's UTC offset changes by part of an hour inside the lookback or the lookahead (a 30-minute daylight saving change, as on Lord Howe Island). Hours are whole UTC hours, so on one side of the change each hour spans parts of two consecutive local hours, and a local peak can split over two hours."));
        }

        // Level step.
        var step = FindLevelStep(hours, changes, clock);
        var choice = request.LevelShift;
        var used = hours;
        IReadOnlyList<ScaledHour>? keepBothInside = null;
        IReadOnlyList<ScaledHour>? keepBothOutside = null;
        bool lowConfidence = false;
        CpuLevelStep? levelStep = null;

        // Stale history: the last counted hour ends well before the as-of time (a collector that stopped), so the projection
        // repeats a level the server may have left, and it is low confidence with no quiet claim.
        double staleDays = (asOf - lookbackEnd).TotalDays;
        if (staleDays > StaleHistoryDays)
        {
            lowConfidence = true;
            assumptions.Add(new("stale_history", string.Create(
                CultureInfo.InvariantCulture,
                $"The last counted CPU hour ends {staleDays:0.#} days before the as-of time, more than {StaleHistoryDays:0.#} day, so the projection is low confidence.")));
        }

        if (step is not null)
        {
            DateTime stepEnd = step.Value.End ?? lookbackEnd;
            bool InWindow(ScaledHour h) => h.HourUtc >= step.Value.Start && h.HourUtc < stepEnd;
            switch (choice)
            {
                case LevelShiftChoice.SinceStep:
                    // A step that has ended is an event the level came back from, so the refit starts at its end and
                    // uses the level after it, not a mix of the event's level and the level after.
                    DateTime refitFrom = step.Value.End ?? step.Value.Start;
                    used = hours.Where(h => h.HourUtc >= refitFrom).ToList();
                    break;
                case LevelShiftChoice.Exclude:
                    used = hours.Where(h => !InWindow(h)).ToList();
                    break;
                case LevelShiftChoice.KeepBoth:
                    keepBothInside = hours.Where(InWindow).ToList();
                    keepBothOutside = hours.Where(h => !InWindow(h)).ToList();
                    break;
                default:
                    lowConfidence = true;
                    break;
            }

            // The window's days are the server's days, so their dates are read on its clock.
            string window = step.Value.End is DateTime end
                ? string.Create(CultureInfo.InvariantCulture, $"from {clock.Local(step.Value.Start):MM-dd} to {clock.Local(end):MM-dd}")
                : string.Create(CultureInfo.InvariantCulture, $"from {clock.Local(step.Value.Start):MM-dd} to the end of the lookback");
            string treated = choice switch
            {
                LevelShiftChoice.SinceStep => step.Value.End is null
                    ? "The projection is refit from the step's start (since_step)."
                    : "The step has ended, so the projection is refit from its end (since_step).",
                LevelShiftChoice.Exclude => "The step's window is left out (exclude).",
                LevelShiftChoice.KeepBoth => "Every week is used and the band covers both levels (keep_both).",
                _ => "Every week is used and the projection is low confidence until a choice is passed: since_step, exclude or keep_both.",
            };
            string sentence = string.Create(
                CultureInfo.InvariantCulture,
                $"The daily CPU level was {step.Value.Inside:0.#}% {window} against {step.Value.Outside:0.#}% outside it, with no CPU count change. {treated}");
            levelStep = new CpuLevelStep(step.Value.Start, step.Value.End, Math.Round(step.Value.Outside, 2), Math.Round(step.Value.Inside, 2), choice, sentence);
            assumptions.Add(new("level_step", sentence));
        }
        else if (choice != LevelShiftChoice.Unresolved)
        {
            assumptions.Add(new("level_step", "No level step was found in the lookback, so the level_shift choice changes nothing."));
        }

        // Model and band.
        // Weeks count back from the last counted hour, and the window read holds ceil(lookback_days / 7) of them. An as-of
        // time at half past the hour counts both partial edge hours (30 minutes each), so the counted span is one hour
        // longer than the window's whole weeks: the oldest week's index is the last one the window holds, and that hour
        // folds into it instead of standing as a week of its own.
        int lastWeek = (Math.Clamp(request.LookbackDays, 1, MaxLookbackDays) + 6) / 7 - 1;
        int WeekOf(DateTime hour) => WeekIndex(hour, lookbackEnd, lastWeek);
        // The two edge halves share one hour of the week, so the fits take them as one vote (OneVoteForEdgeHalves).
        var fit = OneVoteForEdgeHalves(used, lookbackEnd, lastWeek, clock);
        if (fit.Count < used.Count)
        {
            assumptions.Add(new("edge_hours", string.Create(
                CultureInfo.InvariantCulture,
                $"The partial hours at both edges of the lookback ({used[0].SampledMinutes} and {used[^1].SampledMinutes} sampled minutes) fall in the same hour of the week, so they are one sample in the CPU fits and in the load medians: their mean, 95th percentile and {label.Unit} averaged, weighted by sampled CPU minutes (one hour's {label.Unit} when only one has a load row). The weighted 95th percentile is an approximation of the whole hour's.")));
        }

        var p95Model = HourOfWeekModel.Fit(fit, clock, h => h.P95);
        var meanModel = HourOfWeekModel.Fit(fit, clock, h => h.Mean);
        var weeks = fit.Select(h => WeekOf(h.HourUtc)).Distinct().OrderBy(w => w).ToList();
        int n = weeks.Count;

        // Thin history: fewer than 2 week blocks, or the hours used covering fewer than ThinCoveredDays days with at least
        // StepMinimumHoursPerDay counted hours (a since_step near the end, an exclude that leaves little, or gaps). It gets
        // no band and no quiet claim, and is low confidence.
        // It is also thin when the hours used fall in fewer than ThinHoursOfDay hours of the day (a collector that misses
        // the same hours every day), so the hours never observed get no confident band or quiet claim.
        // Days and hours of the day are the server's, on the clock the medians are keyed on (#10588).
        int coveredDays = used.GroupBy(h => clock.Local(h.HourUtc).Date).Count(g => g.Count() >= StepMinimumHoursPerDay);
        int hoursOfDay = used.Select(h => clock.Local(h.HourUtc).Hour).Distinct().Count();
        bool thin = n < 2 || coveredDays < ThinCoveredDays || hoursOfDay < ThinHoursOfDay;
        if (thin)
        {
            lowConfidence = true;
        }

        // Each fold splits the hours used, not the fit's one vote, so neither edge half is on both sides of a fold: the
        // held-out week's hours are predicted as they are, and the other weeks take the two halves as one vote only when
        // both are among them (a fold that holds out neither edge week). The folds are the weeks of the hours used, so an
        // oldest week whose only counted hour is the older edge half, which the fit's one vote moves to the newest hour, is
        // held out like the weeks it trains (#10628). The model, the thin check and the widening count the fit's weeks.
        var foldWeeks = used.Select(h => WeekOf(h.HourUtc)).Distinct().OrderBy(w => w).ToList();
        var residuals = new List<double>();
        if (!thin)
        {
            foreach (int w in foldWeeks)
            {
                var others = OneVoteForEdgeHalves(used.Where(h => WeekOf(h.HourUtc) != w).ToList(), lookbackEnd, lastWeek, clock);
                var model = HourOfWeekModel.Fit(others, clock, h => h.P95);
                residuals.AddRange(used.Where(h => WeekOf(h.HourUtc) == w).Select(h => h.P95 - model.Predict(h.HourUtc)));
            }
        }

        residuals.Sort();
        var sortedResiduals = residuals.ToArray();
        double r025 = sortedResiduals.Length == 0 ? 0 : PercentileSorted(sortedResiduals, 0.025);
        double r10 = sortedResiduals.Length == 0 ? 0 : PercentileSorted(sortedResiduals, 0.10);
        double r90 = sortedResiduals.Length == 0 ? 0 : PercentileSorted(sortedResiduals, 0.90);
        double r975 = sortedResiduals.Length == 0 ? 0 : PercentileSorted(sortedResiduals, 0.975);
        HourOfWeekModel? insideModel = !thin && keepBothInside is { Count: > 0 } ? HourOfWeekModel.Fit(OneVoteForEdgeHalves(keepBothInside, lookbackEnd, lastWeek, clock), clock, h => h.P95) : null;
        HourOfWeekModel? outsideModel = !thin && keepBothOutside is { Count: > 0 } ? HourOfWeekModel.Fit(OneVoteForEdgeHalves(keepBothOutside, lookbackEnd, lastWeek, clock), clock, h => h.P95) : null;

        assumptions.Add(new("model", string.Create(CultureInfo.InvariantCulture, $"Each hour of the week is projected as the median of that hour over the {n} lookback weeks used, for the hourly 95th percentile and the hourly mean.")));
        assumptions.Add(!thin
            ? new PerfCastAssumption("band", string.Create(CultureInfo.InvariantCulture, $"The band comes from predicting each lookback week from the others. It widens for week k ahead of n lookback weeks by the square root of 1 + k/n, a starting rule not yet checked against later data. A band needs at least {ThinCoveredDays} {clockWord} days of at least {StepMinimumHoursPerDay} counted hours in at least 2 weeks, with counted hours in at least {ThinHoursOfDay} of the 24 {clockWord} hours of the day."))
            : new PerfCastAssumption("band", string.Create(CultureInfo.InvariantCulture, $"The history used covers fewer than {ThinCoveredDays} {clockWord} days of at least {StepMinimumHoursPerDay} counted hours, or fewer than 2 weeks, or has counted hours in fewer than {ThinHoursOfDay} of the 24 {clockWord} hours of the day ({hoursOfDay} here), so there is too little history for a band. No band is measured and the projection is low confidence.")));
        assumptions.Add(new("no_trend", "No CPU trend line is drawn. A trend needs 8 weeks of history and this read uses at most 4."));

        // Queries multiplier.
        // A load hour with a non-finite batch requests/sec is left out and counted, never fitted: an infinite load would make
        // the fit NaN and fail the check with no reason given.
        int nonFiniteLoadHours = request.LoadHours.Count(l => !double.IsFinite(l.BatchRequestsPerSecond));
        if (nonFiniteLoadHours > 0)
        {
            assumptions.Add(new("non_finite_load_hours", string.Create(
                CultureInfo.InvariantCulture,
                $"{nonFiniteLoadHours} load hour{(nonFiniteLoadHours == 1 ? " has" : "s have")} no finite {label.Unit} and {(nonFiniteLoadHours == 1 ? "is" : "are")} left out.")));
        }

        var loadByHour = request.LoadHours
            .Where(l => double.IsFinite(l.BatchRequestsPerSecond) && l.BatchRequestsPerSecond >= 0)
            .GroupBy(l => HourOf(l.HourUtc))
            .ToDictionary(g => g.Key, g => g.First().BatchRequestsPerSecond);
        // The load medians take the two edge halves as one vote when the CPU fits do (LoadVotes).
        var loadVotes = LoadVotes(used, loadByHour, fit.Count < used.Count);
        var check = CheckMultiplier(used, loadByHour, loadVotes, clock, label);
        var loadModel = HourOfWeekModel.Fit(loadVotes, clock);
        // The multiplier applied: the requested one when the check passes, clamped to the highest offered, else 1. State,
        // date and sentence are all judged at it.
        double highestOffered = check.Passed ? check.HighestMultiplier : 1.0;
        double multiplier = check.Passed ? Math.Min(Math.Max(0, requestedMultiplier), highestOffered) : 1.0;
        bool clamped = check.Passed && requestedMultiplier > highestOffered;
        // A tenant load (any label but batch requests) comes from tenants_to_add, not from a queries multiplier the caller set (#11073).
        // #11116: on a tenant load the tenants answer's own tenants_clamped says the clamp, to the hundredth, so the engine says it only for a
        // queries ask: the same clamp told twice, as 1.5x and 1.50x, read as two facts.
        bool tenantLoad = !ReferenceEquals(label, CpuLoadLabel.BatchRequests);
        string? clampSentence = !clamped || tenantLoad
            ? null
            : string.Create(CultureInfo.InvariantCulture, $"The queries multiplier {ShownMultiplierText(requestedMultiplier, 1)}x is past the highest the server offers, so the projection is at {ShownMultiplierText(highestOffered, 1)}x.");
        assumptions.Add(new("queries_multiplier", check.Sentence));
        if (!check.Passed && requestedMultiplier != 1.0)
        {
            assumptions.Add(new("queries_multiplier_ignored", string.Create(CultureInfo.InvariantCulture, $"The queries multiplier {ShownMultiplierText(requestedMultiplier)}x was not applied, because the multiplier is not offered for this server.")));
        }

        if (clampSentence is not null)
        {
            assumptions.Add(new("queries_multiplier_clamped", clampSentence));
        }

        if (check.Passed)
        {
            assumptions.Add(new("measured_load_only", string.Create(CultureInfo.InvariantCulture, $"The queries multiplier stops at the highest load the server has shown ({check.HighestLoad:0.#} {label.Unit}), so no hour is projected past measured load.")));
        }

        // The projected hours.
        DateTime start = projectedStart;
        int lookaheadHours = lookaheadDays * 24;
        var projected = new List<CpuProjectionHour>(lookaheadHours);
        for (int i = 0; i < lookaheadHours; i++)
        {
            DateTime hour = start.AddHours(i);
            projected.Add(ProjectHour(hour, multiplier));
        }

        CpuProjectionHour ProjectHour(DateTime hour, double m)
        {
            double p95 = p95Model.Predict(hour);
            double mean = meanModel.Predict(hour);
            // Week k ahead counts from the last counted hour, the same end the lookback weeks count back from.
            int k = Math.Max(1, (int)Math.Floor((hour - lookbackEnd).TotalDays / 7.0) + 1);
            double widen = n >= 1 ? Math.Sqrt(1.0 + (double)k / n) : 1.0;
            double lo95 = p95 + r025 * widen, lo80 = p95 + r10 * widen, hi80 = p95 + r90 * widen, hi95 = p95 + r975 * widen;
            if (insideModel is not null && outsideModel is not null)
            {
                double a = insideModel.Predict(hour), b = outsideModel.Predict(hour);
                lo95 = Math.Min(lo95, Math.Min(a, b));
                lo80 = Math.Min(lo80, Math.Min(a, b));
                hi80 = Math.Max(hi80, Math.Max(a, b));
                hi95 = Math.Max(hi95, Math.Max(a, b));
            }

            if (check.Passed && m != 1.0)
            {
                // The 95th percentile and its band move along its own slope against load (P95Shift, none below 1x on a weak 95th
                // percentile fit) and the mean along the mean's, whose fit passed the check. The multiplier is clamped to the highest
                // load shown, so no hour asks past measured load.
                double load = loadModel.Predict(hour);
                double delta = P95Shift(hour, m);
                bool meanAtOrUnderP95 = mean <= p95;
                lo95 += delta;
                lo80 += delta;
                hi80 += delta;
                hi95 += delta;
                p95 += delta;
                mean += check.Slope * (m - 1.0) * load;

                // The two move along separate slopes, so at a multiplier the mean's line can cross the 95th percentile's (a
                // steeper mean above 1x, a steeper 95th percentile below it), and the mean is then held at the 95th percentile.
                // An hour whose own mean is over its 95th percentile (brief spikes above it) keeps its mean, and at 1x every
                // hour keeps its own. Headroom is judged on the 95th percentile, so it does not change.
                if (meanAtOrUnderP95)
                {
                    mean = Math.Min(mean, p95);
                }
            }

            return new CpuProjectionHour(
                hour,
                Round(Math.Max(0, p95)),
                Round(Math.Max(0, mean)),
                Round(Math.Max(0, lo80)),
                Round(Math.Max(0, hi80)),
                Round(Math.Max(0, lo95)),
                Round(Math.Max(0, hi95)));
        }

        // The unrounded move of the hourly 95th percentile at multiplier m. With a weak 95th percentile fit, above 1x the larger slope
        // gives an upper estimate, while below 1x it would give the largest drop from a slope the check rejected, so the 95th
        // percentile and its band stay at today's (#10796).
        double P95Shift(DateTime hour, double m) =>
            check.Passed && m != 1.0 && (check.P95FitHolds || m > 1.0) ? check.P95Slope * (m - 1.0) * loadModel.Predict(hour) : 0.0;
        // Below 1x with a weak 95th percentile fit the drop is not known.
        bool dropNotKnown = check.Passed && !check.P95FitHolds && multiplier < 1.0;
        // The weak fit's reason, its slope, its busiest hours or both, in the words the resize sentence uses too (#10852).
        string p95Reason = P95FitFailureWords.Words(check.P95FitFailure, label);

        // Headroom: the multiplier at which the projected peak of the hourly 95th percentile over the lookahead reaches the
        // limit, up to the highest offered. The projected 95th percentile of an hour and its move at a multiplier depend only
        // on its local hour of the week (week k ahead widens only the band), so the peak over the lookahead is the weekly
        // peak. It is taken over every lookahead hour, not the first 168: on the local clock a daylight saving change in the
        // first week leaves one local hour of the week out of its 168 UTC hours (the hour skipped at a spring-forward, the
        // hour before the as-of hour at a fall-back), and a weekly peak in that hour would be missed by the peak, the state
        // and the reach while later weeks' hours show it (#10588). With no change, and always on UTC, the first 168 hours
        // hold every hour of the week, so the peak is the same. State, date and quiet are judged on the requested lookahead
        // only, so no date falls past it. State, date and sentence agree: a peak at or over the limit at today's queries is
        // ReachedAtToday with the first hour over at 1x, a reach with growth carries the first hour over at the multiplier
        // applied (none while the applied multiplier stays under it), and a limit not reached has no date. The peak and the
        // first hour over compare the same unrounded value with the limit. The sentence's peak is the peak at the multiplier
        // applied, the same as ProjectedWeeklyPeak.
        var peakHours = Enumerable.Range(0, lookaheadHours).Select(i => start.AddHours(i)).ToList();
        double peakToday = peakHours.Max(h => p95Model.Predict(h));
        double peakAtMultiplier = peakHours.Max(h => ProjectHour(h, multiplier).ProjectedP95);
        // The same two peaks unrounded (#10534), as each projected hour's 95th percentile is before its rounding, so a consumer that
        // judges the peak against a limit is not moved across it by the 2 places shown.
        double unroundedPeak = peakHours.Max(h => Math.Max(0, p95Model.Predict(h) + P95Shift(h, multiplier)));
        double unroundedTodayPeak = peakHours.Max(h => Math.Max(0, p95Model.Predict(h)));
        int dateHours = lookaheadHours;
        DateTime? FirstHourOver(double m)
        {
            for (int i = 0; i < dateHours; i++)
            {
                DateTime hour = start.AddHours(i);
                if (p95Model.Predict(hour) + P95Shift(hour, m) >= limitPercent)
                {
                    return hour;
                }
            }

            return null;
        }

        string lookaheadWords = lookaheadDays % 7 == 0
            ? string.Create(CultureInfo.InvariantCulture, $"{lookaheadDays / 7} week{(lookaheadDays == 7 ? "" : "s")}")
            : string.Create(CultureInfo.InvariantCulture, $"{lookaheadDays} day{(lookaheadDays == 1 ? "" : "s")}");
        // A lookahead under a week has no weekly peak: its peak is over the days asked.
        string peakName = lookaheadDays >= 7 ? "projected weekly CPU peak" : string.Create(CultureInfo.InvariantCulture, $"projected CPU peak within {lookaheadWords}");
        // #11116: a multiplier in words. A tenants ask speaks of the load the tenants add, as the tenants notes do, not of queries the caller
        // never multiplied. With tenants the load is the label's own (the CPU tied to databases), whose multiplier is the tenants' share of it.
        string LoadWords(string shown) => tenantLoad ? shown + "x " + label.Load : shown + "x queries";
        string AtLoad(string shown) => tenantLoad ? "at the tenants' added load, " + LoadWords(shown) : "at " + LoadWords(shown);
        string atApplied = multiplier == 1.0 ? "at today's queries" : AtLoad(ShownMultiplierText(multiplier, 1));
        // The multiplier whose drop is not known, in full when 2 places show 1.0 (0.999x), so it never reads as today's queries.
        string dropAt = ShownMultiplierText(multiplier, 1) == "1.0"
            ? AtLoad(multiplier.ToString("R", CultureInfo.InvariantCulture))
            : atApplied;
        double? reachedAt = null;
        DateTime? reachedAtUtc = null;
        // A reach with growth, its date and a quiet past today's queries need both fits to hold, the mean's and the 95th
        // percentile's, the same way a failed mean fit gives none of them.
        bool growthHolds = check.Passed && check.P95FitHolds;
        string headroomSentence;
        if (peakToday >= limitPercent)
        {
            reachedAt = 1.0;
            reachedAtUtc = FirstHourOver(1.0);
            string first = reachedAtUtc is DateTime r ? string.Create(CultureInfo.InvariantCulture, $", first at {r:MM-dd HH:mm} UTC") : "";
            headroomSentence = multiplier == 1.0
                ? string.Create(CultureInfo.InvariantCulture, $"The {peakName} ({peakAtMultiplier:0.#}%) already reaches the {limitPercent:0.#}% limit at today's queries{first}.")
                : dropNotKnown
                    ? string.Create(CultureInfo.InvariantCulture, $"The {peakName} ({peakToday:0.#}%) already reaches the {limitPercent:0.#}% limit at today's queries{first}. Its drop {dropAt} is not known, because {p95Reason}, so today's peak is shown.")
                    : string.Create(CultureInfo.InvariantCulture, $"The {peakName} is {peakAtMultiplier:0.#}% {atApplied}. It already reaches the {limitPercent:0.#}% limit at today's queries{first}.");
        }
        else if (growthHolds)
        {
            double best = double.MaxValue;
            foreach (var h in peakHours)
            {
                double load = loadModel.Predict(h);
                if (load <= 0)
                {
                    continue;
                }

                best = Math.Min(best, 1.0 + (limitPercent - p95Model.Predict(h)) / (check.P95Slope * load));
            }

            if (best <= highestOffered)
            {
                // The peak is under the limit at 1x, so the reach is over 1x: it never answers 1.0x, which means
                // ReachedAtToday. It rounds up, so the multiplier given reaches the limit, and it never passes the highest
                // offered, which is floored to the hundredth.
                double reach = Math.Max(1.01, Math.Ceiling(best * 100 - 1e-9) / 100);
                reachedAt = reach;
                // The date comes with the reach given: a multiplier under it (1.205x under a 1.21x reach) has none.
                reachedAtUtc = multiplier >= reach ? FirstHourOver(multiplier) : null;
                headroomSentence = reachedAtUtc is DateTime r
                    ? string.Create(CultureInfo.InvariantCulture, $"The {peakName} reaches the {limitPercent:0.#}% limit at {LoadWords(reach.ToString("0.0#", CultureInfo.InvariantCulture))}. It is {peakAtMultiplier:0.#}% {atApplied}, first over the limit at {r:MM-dd HH:mm} UTC.")
                    : string.Create(CultureInfo.InvariantCulture, $"The {peakName} reaches the {limitPercent:0.#}% limit at {LoadWords(reach.ToString("0.0#", CultureInfo.InvariantCulture))}. It is {peakAtMultiplier:0.#}% {atApplied}.");
            }
            else
            {
                headroomSentence = thin
                    ? string.Create(CultureInfo.InvariantCulture, $"The {peakName} is {peakAtMultiplier:0.#}% {atApplied}. It stays under the {limitPercent:0.#}% limit at up to {LoadWords(ShownMultiplierText(highestOffered, 1))}, the highest load the server has shown.")
                    : string.Create(CultureInfo.InvariantCulture, $"The {peakName} is {peakAtMultiplier:0.#}% {atApplied}. The CPU limit ({limitPercent:0.#}%) is not reached within {lookaheadWords} at up to {LoadWords(ShownMultiplierText(highestOffered, 1))}, the highest load the server has shown.");
            }
        }
        else if (check.Passed)
        {
            // Above 1x the hours move by the larger slope, an upper estimate, and below 1x the 95th percentile stays at today's (#10796).
            // A reach with growth, its date, a drop below 1x and a quiet past today's queries would come from a 95th percentile fit
            // that failed its own check, so none is given, and the sentence names the part that failed.
            headroomSentence = multiplier == 1.0
                ? string.Create(CultureInfo.InvariantCulture, $"The {peakName} is {peakToday:0.#}%, under the {limitPercent:0.#}% limit at today's queries. No reach with growth is given, because {p95Reason}.")
                : dropNotKnown
                    ? string.Create(CultureInfo.InvariantCulture, $"The {peakName} is {peakToday:0.#}%, under the {limitPercent:0.#}% limit at today's queries. Its drop {dropAt} is not known, so today's peak is shown, and no reach with growth is given, because {p95Reason}.")
                    : string.Create(CultureInfo.InvariantCulture, $"The {peakName} is {peakToday:0.#}%, under the {limitPercent:0.#}% limit at today's queries, and {peakAtMultiplier:0.#}% {atApplied} on the larger of the two slopes. No reach with growth or date is given, because {p95Reason}.");
        }
        else
        {
            headroomSentence = string.Create(CultureInfo.InvariantCulture, $"The {peakName} is {peakAtMultiplier:0.#}%, under the {limitPercent:0.#}% limit at today's queries. The queries multiplier is not offered for this server.");
        }

        if (clampSentence is not null)
        {
            headroomSentence += " " + clampSentence;
        }

        if (thin)
        {
            headroomSentence += " There is too little history for a band, so the projection is low confidence.";
        }

        // Quiet: the outer band at the highest multiplier offered stays far under the limit, on a confident answer (a
        // measured band and no unresolved level step). A low-confidence answer keeps its hours. With a weak 95th
        // percentile fit, quiet is judged at today's queries only, and not at all while the applied multiplier is over 1x,
        // so its hours past today's queries are shown. A request with AllowQuiet false is never quiet and keeps every hour.
        string? quietSentence = null;
        double quietAt = growthHolds ? highestOffered : 1.0;
        bool quietAllowed = request.AllowQuiet && (growthHolds || multiplier <= 1.0);
        var atHighest = projected.Select(h => ProjectHour(h.HourUtc, quietAt)).ToList();
        if (quietAllowed && !lowConfidence && reachedAt is null && atHighest.Count > 0 && atHighest.Max(h => h.Upper95) <= limitPercent * QuietFraction)
        {
            // Below 1x on a weak fit the quiet is judged at today's queries, and the sentence keeps the caveat that the drop is not known.
            quietSentence = growthHolds
                ? string.Create(CultureInfo.InvariantCulture, $"No CPU limit within {lookaheadWords} at up to {LoadWords(ShownMultiplierText(highestOffered, 1))}.")
                : dropNotKnown
                    ? string.Create(CultureInfo.InvariantCulture, $"No CPU limit within {lookaheadWords} at today's queries. The CPU drop {dropAt} is not known, because {p95Reason}.")
                    : string.Create(CultureInfo.InvariantCulture, $"No CPU limit within {lookaheadWords} at today's queries.");
            headroomSentence = quietSentence;
        }

        var limit = new PerfCastLimit(
            "cpu",
            limitPercent,
            "percent of today's CPUs",
            todayCount is int tc
                ? string.Create(CultureInfo.InvariantCulture, $"{limitPercent:0.#}% of today's {tc} CPUs")
                : string.Create(CultureInfo.InvariantCulture, $"{limitPercent:0.#}% CPU"));
        PerfCastHeadroomState state = quietSentence is not null ? PerfCastHeadroomState.Quiet
            : peakToday >= limitPercent ? PerfCastHeadroomState.ReachedAtToday
            : reachedAt is not null ? PerfCastHeadroomState.ReachedWithGrowth
            : PerfCastHeadroomState.NotReached;

        // Today's use: the highest hourly 95th percentile in the 24 hours before the as-of time, in today's CPUs.
        var lastDay = hours.Where(h => h.HourUtc >= asOf.AddHours(-24) && h.HourUtc < asOf).ToList();
        double? todayUse = lastDay.Count == 0 ? null : Round(lastDay.Max(h => h.P95));
        if (todayUse is null)
        {
            assumptions.Add(new("today_use", "No CPU hour was counted in the 24 hours before the as-of time, so today's use is not shown."));
        }

        /* The headroom hours are judged at the multiplier the date was judged at, so the ceilings' crossing is reached_at_utc (#10686). A
           multiplier under the rounded-up reach has no date, though at or past the unrounded reach its hours cross: there they are judged
           at the hundredth under the reach, which is under the unrounded reach, so no hour crosses, as no date is given. */
        double headroomMultiplier = peakToday >= limitPercent || !growthHolds ? 1.0
            : reachedAt is double given && reachedAtUtc is null && multiplier < given && FirstHourOver(multiplier) is not null ? Math.Round(given - 0.01, 2)
            : multiplier;
        var headroom = new PerfCastHeadroom(state, "queries", reachedAt, Math.Round(highestOffered, 2), reachedAtUtc, headroomSentence);
        var summary = new PerfCastSummary(subject, todayUse, limit, headroom, assumptions, lowConfidence, quietSentence);

        return new CpuProjection(
            null,
            todayCount,
            n,
            multiplier,
            Round(peakAtMultiplier),
            quietSentence is null ? projected : Array.Empty<CpuProjectionHour>(),
            listedChanges,
            countSentence,
            levelStep,
            check,
            summary,
            !thin)
        {
            // #10533: the hours FirstHourOver judged reached_at_utc on, unrounded, and the clock the hours of the week are keyed on. Under the
            // limit today with growth holding, the hours are at the multiplier applied, so a quiet answer is judged at the queries asked
            // for, except under the rounded-up reach with no date, where they are at the hundredth under the reach and do not cross.
            HeadroomMultiplier = headroomMultiplier,
            HeadroomHours = peakHours.Select(h => new CeilingHour(h, p95Model.Predict(h) + P95Shift(h, headroomMultiplier))).ToList(),
            HourOfWeek = h => HourOfWeek(clock.Local(h)),
            CpuCountChangesLeftOut = changesLeftOut,
            UnroundedPeakPercent = unroundedPeak,
            UnroundedTodayPeakPercent = unroundedTodayPeak,
            // #10686: the hours the fit used, so the ceilings attribute a crossing over the hours the projection was fit on.
            FitHoursUtc = used.Select(h => h.HourUtc).ToHashSet(),
        };
    }

    /// <summary>The UTC hour that holds <paramref name="time"/>.</summary>
    public static DateTime HourOf(DateTime time)
    {
        DateTime utc = ToUtc(time);
        return new(utc.Year, utc.Month, utc.Day, utc.Hour, 0, 0, DateTimeKind.Utc);
    }

    private static DateTime ToUtc(DateTime time) => time.Kind == DateTimeKind.Local ? time.ToUniversalTime() : time;

    private static bool IsFinite(CpuHourSample hour) => double.IsFinite(hour.MeanPercent) && double.IsFinite(hour.P95Percent);

    /// <summary>The continuous percentile of an ascending array (linear between ranks, as percentile_cont).</summary>
    public static double PercentileSorted(IReadOnlyList<double> sorted, double fraction)
    {
        ArgumentNullException.ThrowIfNull(sorted);
        if (sorted.Count == 0)
        {
            return 0;
        }

        double rank = fraction * (sorted.Count - 1);
        int lo = (int)Math.Floor(rank);
        int hi = (int)Math.Ceiling(rank);
        return sorted[lo] + (sorted[hi] - sorted[lo]) * (rank - lo);
    }

    private static double Round(double value) => Math.Round(value, 2);

    private static int WeekIndex(DateTime hour, DateTime lookbackEnd, int lastWeek) =>
        Math.Min((int)Math.Floor((lookbackEnd - hour).TotalHours - 1e-9) / HoursPerWeek, lastWeek);

    /// <summary>The hours a fit takes, with the two partial edge hours of the lookback as one sample when they share an
    /// hour of the week (#10524). At an as-of time at half past the hour both edges count (30 minutes each), and the
    /// oldest is past the window's whole weeks and folds into the oldest week, so that hour of the week would hold one more
    /// input than it has lookback weeks. The two halves become one sample at the newest hour, its mean and 95th percentile
    /// the averages of the two weighted by sampled minutes. The mean is exact, the mean over both halves' minutes. The 95th
    /// percentile is the minute-weighted average of the two halves' continuous 95th percentiles (percentile_cont, as the
    /// store reader and <see cref="CpuHourSample.FromMinutes"/> compute them), an approximation of the whole hour's.
    /// <paramref name="hours"/> is in time order, and any other list is returned as it is.</summary>
    private static IReadOnlyList<ScaledHour> OneVoteForEdgeHalves(IReadOnlyList<ScaledHour> hours, DateTime lookbackEnd, int lastWeek, HeadroomClock clock)
    {
        if (hours.Count < 2)
        {
            return hours;
        }

        ScaledHour oldest = hours[0], newest = hours[^1];
        bool edgeHalves = newest.HourUtc == lookbackEnd.AddHours(-1)
            && oldest.SampledMinutes < MinutesPerHour
            && newest.SampledMinutes < MinutesPerHour
            && HourOfWeek(clock.Local(oldest.HourUtc)) == HourOfWeek(clock.Local(newest.HourUtc))
            && WeekIndex(oldest.HourUtc, lookbackEnd, int.MaxValue) > lastWeek;
        if (!edgeHalves)
        {
            return hours;
        }

        double minutes = oldest.SampledMinutes + newest.SampledMinutes;
        double Weighted(double older, double newer) => (older * oldest.SampledMinutes + newer * newest.SampledMinutes) / minutes;
        var oneVote = new List<ScaledHour>(hours.Count - 1);
        for (int i = 1; i < hours.Count - 1; i++)
        {
            oneVote.Add(hours[i]);
        }

        oneVote.Add(new ScaledHour(newest.HourUtc, Weighted(oldest.Mean, newest.Mean), Weighted(oldest.P95, newest.P95), (int)minutes));
        return oneVote;
    }

    /// <summary>The load samples the hour-of-the-week load medians take, the load fit and the multiplier check's typical peak:
    /// one per hour in <paramref name="hours"/> with a load row, and when the CPU fits take the two partial edge hours as one
    /// vote (<paramref name="edgeVote"/>, <see cref="OneVoteForEdgeHalves"/>), those two as one vote too (#10524). The store
    /// reads each load hour over the collections inside the window, so an edge hour's batch requests/sec is the rate over the
    /// part of the hour the window holds, the part its CPU minutes were sampled in. A load row carries no minutes of its own,
    /// so the vote is the two rates averaged, weighted by their hours' sampled CPU minutes, which stand for the time each rate
    /// covers. When only one of the two has a load row, its rate is the vote. <paramref name="hours"/> is in time order.</summary>
    private static List<(DateTime HourUtc, double Value)> LoadVotes(IReadOnlyList<ScaledHour> hours, Dictionary<DateTime, double> loadByHour, bool edgeVote)
    {
        var votes = hours
            .Where(h => loadByHour.ContainsKey(h.HourUtc))
            .Select(h => (h.HourUtc, loadByHour[h.HourUtc]))
            .ToList();
        if (!edgeVote
            || !loadByHour.TryGetValue(hours[0].HourUtc, out double older)
            || !loadByHour.TryGetValue(hours[^1].HourUtc, out double newer))
        {
            return votes;
        }

        ScaledHour oldest = hours[0], newest = hours[^1];
        double minutes = oldest.SampledMinutes + newest.SampledMinutes;
        votes.RemoveAt(0);
        votes[^1] = (newest.HourUtc, (older * oldest.SampledMinutes + newer * newest.SampledMinutes) / minutes);
        return votes;
    }

    private static int? CountAt(List<CpuCountSample> counts, DateTime hour) => CountBefore(counts, hour.AddHours(1));

    /// <summary>The CPU count the projection gives the hour starting <paramref name="hourUtc"/>: the last count sampled before the hour ends,
    /// else the first, or null with no count. <paramref name="counts"/> are oldest first, as <c>ApplyCountRule</c> returns them. The saved
    /// projection checks (#10531) convert an actual hour with it, so an actual and its projection count the hour the same way.</summary>
    public static int? CpuCountForHour(IReadOnlyList<CpuCountSample> counts, DateTime hourUtc)
    {
        ArgumentNullException.ThrowIfNull(counts);
        return CountBefore(counts as List<CpuCountSample> ?? counts.ToList(), hourUtc.AddHours(1));
    }

    /// <summary>The CPU count <see cref="Project"/> converts each hour at, from the request's <paramref name="counts"/> as it reads them
    /// (counts above 0, in UTC, oldest first): the hour holding a time takes the last count sampled before it ends, else the first, and null
    /// with no count. The ceilings' SQL Server CPU time bound takes each lookback hour's count from it (#10677).</summary>
    public static Func<DateTime, int?> CpuCountOfHour(IReadOnlyList<CpuCountSample> counts)
    {
        ArgumentNullException.ThrowIfNull(counts);
        var ordered = counts
            .Where(c => c.CpuCount > 0)
            .Select(c => c with { SampleTimeUtc = ToUtc(c.SampleTimeUtc) })
            .OrderBy(c => c.SampleTimeUtc)
            .ToList();
        return hour => CountAt(ordered, HourOf(hour));
    }

    /// <summary>The newest CPU count sampled before <paramref name="end"/>, else the oldest sampled.</summary>
    private static int? CountBefore(List<CpuCountSample> counts, DateTime end)
    {
        if (counts.Count == 0)
        {
            return null;
        }

        CpuCountSample? last = null;
        foreach (var c in counts)
        {
            if (c.SampleTimeUtc < end)
            {
                last = c;
            }
            else
            {
                break;
            }
        }

        return (last ?? counts[0]).CpuCount;
    }

    internal static List<CpuCountChange> CountChanges(List<CpuCountSample> counts, DateTime from, DateTime to)
    {
        var changes = new List<CpuCountChange>();
        for (int i = 1; i < counts.Count; i++)
        {
            if (counts[i].CpuCount != counts[i - 1].CpuCount && counts[i].SampleTimeUtc >= from && counts[i].SampleTimeUtc < to)
            {
                changes.Add(new CpuCountChange(counts[i].SampleTimeUtc, counts[i - 1].CpuCount, counts[i].CpuCount));
            }
        }

        return changes;
    }

    /// <summary>The changes a projection lists, oldest first, and how many it leaves out (#10640): every change when there are at most
    /// <see cref="MaxCpuCountChangesListed"/>, else the first and the newest <see cref="MaxCpuCountChangesListed"/> - 1.</summary>
    private static (List<CpuCountChange> Listed, int LeftOut) ListedCountChanges(List<CpuCountChange> changes)
    {
        if (changes.Count <= MaxCpuCountChangesListed)
        {
            return (changes, 0);
        }

        var listed = new List<CpuCountChange>(MaxCpuCountChangesListed) { changes[0] };
        listed.AddRange(changes.Skip(changes.Count - (MaxCpuCountChangesListed - 1)));
        return (listed, changes.Count - MaxCpuCountChangesListed);
    }

    /// <summary>The CPU count sentence over the listed changes. With changes left out, the second listed change follows a gap, so it
    /// names its from count instead of reading as "and back", and the sentence ends with how many changes it leaves out.</summary>
    private static string DescribeCountChanges(List<CpuCountChange> changes, int leftOut, int today)
    {
        var text = new System.Text.StringBuilder();
        text.Append(CultureInfo.InvariantCulture, $"CPU count went from {changes[0].From} to {changes[0].To} on {changes[0].ChangedAtUtc:MM-dd HH:mm}");
        for (int i = 1; i < changes.Count; i++)
        {
            if (leftOut > 0 && i == 1)
            {
                text.Append(CultureInfo.InvariantCulture, $", then from {changes[i].From} to {changes[i].To} on {changes[i].ChangedAtUtc:MM-dd HH:mm}");
                continue;
            }

            if (changes[i].To != changes[i - 1].From)
            {
                text.Append(CultureInfo.InvariantCulture, $", then to {changes[i].To} on {changes[i].ChangedAtUtc:MM-dd HH:mm}");
                continue;
            }

            // #11073: a run of changes that each go back to the count before reads as one clause with its times listed, not as
            // "and back on" repeated.
            int last = i;
            while (last + 1 < changes.Count && changes[last + 1].To == changes[last].From)
            {
                last++;
            }

            if (last == i)
            {
                text.Append(CultureInfo.InvariantCulture, $" and back on {changes[i].ChangedAtUtc:MM-dd HH:mm}");
                continue;
            }

            var times = changes.Skip(i).Take(last - i + 1).Select(c => c.ChangedAtUtc.ToString("MM-dd HH:mm", CultureInfo.InvariantCulture)).ToList();
            text.Append(CultureInfo.InvariantCulture,
                $", then switched between {changes[i].From} and {changes[i].To} CPUs on {string.Join(", ", times.Take(times.Count - 1))} and {times[^1]}");
            i = last;
        }

        text.Append(CultureInfo.InvariantCulture, $". History is shown in today's {today} CPUs.");
        if (leftOut > 0)
        {
            text.Append(CultureInfo.InvariantCulture, $" {leftOut} CPU count change{(leftOut == 1 ? "" : "s")} between the first and the newest {changes.Count - 1} {(leftOut == 1 ? "is" : "are")} left out.");
        }

        return text.ToString();
    }

    private readonly record struct StepWindow(DateTime Start, DateTime? End, double Inside, double Outside);

    /// <summary>
    /// The level step rule: the daily level is the mean of a day's counted hours (days with at least
    /// <see cref="StepMinimumHoursPerDay"/>), adjusted for its weekday by subtracting that weekday's median level and adding
    /// back the overall median, so a weekly pattern is not a step. The window of at least <see cref="StepMinimumDays"/>
    /// days, starting after at least as many baseline days, whose two-level fit leaves the least squared error is the
    /// candidate. It runs to the end of the lookback (a new level) or ends earlier (an event the level came back from).
    /// It is a step when the inside and outside means differ by at least <see cref="StepMinimumPoints"/> points and
    /// <see cref="StepMinimumFraction"/> of the outside mean. A window edge within a day of a CPU count change is skipped.
    /// The adjusted levels only choose and judge the window: the step reports the mean daily level of the counted days
    /// inside and outside it, as measured.
    /// Days and weekdays are the server's on <paramref name="clock"/> (#10588), and each day's <c>Day</c> is the UTC time
    /// its midnight falls at, so the window's bounds compare with UTC hours.
    /// </summary>
    private static StepWindow? FindLevelStep(List<ScaledHour> hours, List<CpuCountChange> changes, HeadroomClock clock)
    {
        var days = hours
            .GroupBy(h => clock.Local(h.HourUtc).Date)
            .Where(g => g.Count() >= StepMinimumHoursPerDay)
            .Select(g => (Day: clock.MidnightUtc(g.Key), Weekday: g.Key.DayOfWeek, Level: g.Average(h => h.Mean)))
            .OrderBy(d => d.Day)
            .ToList();
        int count = days.Count;
        if (count < StepMinimumDays * 2)
        {
            return null;
        }

        double overall = Median(days.Select(d => d.Level));
        var weekdayMedian = days.GroupBy(d => d.Weekday).ToDictionary(g => g.Key, g => Median(g.Select(d => d.Level)));
        var levels = days.Select(d => d.Level - weekdayMedian[d.Weekday] + overall).ToArray();

        bool NearChange(DateTime day) => changes.Any(c => Math.Abs((c.ChangedAtUtc - day).TotalHours) <= 24);

        StepWindow? best = null;
        int bestA = 0, bestB = 0;
        double bestSse = double.MaxValue;
        // The window starts after at least StepMinimumDays of baseline, so the earlier level is the one a step moves from.
        for (int a = StepMinimumDays; a < count; a++)
        {
            for (int b = a + StepMinimumDays; b <= count; b++)
            {
                int inside = b - a;
                if (count - inside < StepMinimumDays)
                {
                    continue;
                }

                if (NearChange(days[a].Day) || (b < count && NearChange(days[b].Day)))
                {
                    continue;
                }

                double mi = 0, mo = 0;
                for (int i = 0; i < count; i++)
                {
                    if (i >= a && i < b)
                    {
                        mi += levels[i];
                    }
                    else
                    {
                        mo += levels[i];
                    }
                }

                mi /= inside;
                mo /= count - inside;
                double sse = 0;
                for (int i = 0; i < count; i++)
                {
                    double d = levels[i] - (i >= a && i < b ? mi : mo);
                    sse += d * d;
                }

                if (sse < bestSse)
                {
                    bestSse = sse;
                    bestA = a;
                    bestB = b;
                    best = new StepWindow(days[a].Day, b < count ? days[b].Day : null, mi, mo);
                }
            }
        }

        if (best is not StepWindow w)
        {
            return null;
        }

        double diff = Math.Abs(w.Inside - w.Outside);
        if (diff < StepMinimumPoints || diff < StepMinimumFraction * Math.Abs(w.Outside))
        {
            return null;
        }

        double rawInside = days.Where((_, i) => i >= bestA && i < bestB).Average(d => d.Level);
        double rawOutside = days.Where((_, i) => i < bestA || i >= bestB).Average(d => d.Level);
        return w with { Inside = rawInside, Outside = rawOutside };
    }

    /// <summary>The (load, CPU) regression takes one pair per hour from <paramref name="hours"/>. The typical peak, the
    /// highest hour-of-the-week median load, takes <paramref name="loadVotes"/>, which hold the two partial edge hours as one
    /// vote (<see cref="LoadVotes"/>).</summary>
    private static QueriesMultiplierCheck CheckMultiplier(List<ScaledHour> hours, Dictionary<DateTime, double> loadByHour, IReadOnlyList<(DateTime HourUtc, double Value)> loadVotes, HeadroomClock clock, CpuLoadLabel label)
    {
        var pairs = hours
            .Where(h => loadByHour.ContainsKey(h.HourUtc))
            .Select(h => (Load: loadByHour[h.HourUtc], Cpu: h.Mean, P95: h.P95))
            .OrderBy(p => p.Load)
            .ToList();
        if (pairs.Count < MultiplierMinimumHours)
        {
            return new QueriesMultiplierCheck(
                false, pairs.Count, 0, 0, 0, 0, pairs.Count == 0 ? 0 : pairs.Max(p => p.Load), 1.0,
                string.Create(CultureInfo.InvariantCulture, $"The queries multiplier is not offered: only {CountText.Plural(pairs.Count, "hour")} {(pairs.Count == 1 ? "has" : "have")} both CPU and {label.Load}, and the check needs {MultiplierMinimumHours}."),
                0,
                false);
        }

        var meanLine = FitQuieterJudgeBusiest(pairs, p => p.Load, p => p.Cpu);
        var p95Line = FitQuieterJudgeBusiest(pairs, p => p.Load, p => p.P95);
        double slope = meanLine.Slope, intercept = meanLine.Intercept, inError = meanLine.InError, busyError = meanLine.BusyError;
        // The 95th percentile moves along its own fit when that fit passes the same check, else along the larger of its
        // slope and the mean's, so a weak 95th percentile fit never moves less than the mean.
        bool p95Holds = p95Line.PassesCheck;
        double p95Slope = p95Holds ? p95Line.Slope : Math.Max(slope, p95Line.Slope);
        double highestLoad = pairs[^1].Load;

        var byHourOfWeek = loadVotes
            .GroupBy(v => HourOfWeek(clock.Local(v.HourUtc)))
            .Select(g => Median(g.Select(v => v.Value)))
            .ToList();
        double typicalPeak = byHourOfWeek.Count == 0 ? 0 : byHourOfWeek.Max();
        double highestMultiplier = typicalPeak > 0 ? Math.Max(1.0, Math.Floor(highestLoad / typicalPeak * 100 + 1e-9) / 100) : 1.0;

        bool passed = meanLine.PassesCheck;
        // A weak fit names the half of its check that failed, in the headroom and resize sentences' words (#10852), and gives the
        // busiest hours' miss only when that half failed.
        string p95Figures = p95Line.Failure == P95FitFailure.Slope
            ? string.Create(CultureInfo.InvariantCulture, $"slope {p95Line.Slope:0.###}")
            : string.Create(CultureInfo.InvariantCulture, $"slope {p95Line.Slope:0.###}, busiest 20% missed by {p95Line.BusyError:0.##} points against {p95Line.InError:0.##} in sample");
        string p95Words = p95Holds
            ? string.Create(CultureInfo.InvariantCulture, $" The hourly 95th percentile moves along its own fit, {p95Slope:0.###} points per {label.PerUnit} against {slope:0.###} for the mean.")
            : string.Create(CultureInfo.InvariantCulture, $" The hourly 95th percentile does not move along its own fit, because {P95FitFailureWords.Words(p95Line.Failure, label)} ({p95Figures}). Above today's queries it moves by the larger of its slope and the mean's, {p95Slope:0.###} points per {label.PerUnit}, and below them it stays at today's.");
        string sentence = passed
            ? string.Create(CultureInfo.InvariantCulture, $"CPU fitted against {label.Load} on the quieter 80% of hours predicts the busiest 20% within {BusyErrorRatioLimit:0.#} times its in-sample error ({busyError:0.##} against {inError:0.##} points), so the queries multiplier scales CPU along that line up to {ShownMultiplierText(highestMultiplier, 1)}x, the highest load the server has shown.{p95Words}")
            : slope <= 0
                ? $"The queries multiplier is not offered: CPU does not rise with {label.Load} on this server."
                : string.Create(CultureInfo.InvariantCulture, $"The queries multiplier is not offered: CPU fitted against {label.Load} on the quieter 80% of hours misses the busiest 20% by {busyError:0.##} points against {inError:0.##} in sample, more than {BusyErrorRatioLimit:0.#} times.");
        return new QueriesMultiplierCheck(passed, pairs.Count, slope, intercept, inError, busyError, highestLoad, passed ? highestMultiplier : 1.0, sentence, p95Slope, p95Holds, p95Line.Failure);
    }

    /// <summary>One line of a multiplier check: CPU fitted against a load by least squares, its mean absolute error on the fitted hours
    /// (<c>InError</c>) and on the judged hours (<c>BusyError</c>). <c>PassesCheck</c> is the check's rule: a rising
    /// line whose busy-hour error is at most <see cref="BusyErrorRatioLimit"/> times the in-sample error, floored at
    /// <see cref="InSampleErrorFloor"/>.</summary>
    internal readonly record struct MultiplierLine(double Slope, double Intercept, double InError, double BusyError)
    {
        public bool PassesCheck => SlopeRises && BusiestHoursHold;

        /// <summary>The slope half of the check: the line rises with the load.</summary>
        public bool SlopeRises => Slope > 0;

        /// <summary>The busy-hour half of the check: the busiest 20% are predicted within the limit times the floored in-sample error.</summary>
        public bool BusiestHoursHold => BusyError <= BusyErrorRatioLimit * Math.Max(InError, InSampleErrorFloor);

        /// <summary>Which half of the check failed (#10852), None when it passes.</summary>
        public P95FitFailure Failure => P95FitFailureWords.Of(SlopeRises, BusiestHoursHold);
    }

    /// <summary>The multiplier check's line on <paramref name="pairsByLoad"/>, ordered by load ascending: fitted on the quieter 80% of
    /// pairs (the floor of 80% of the count) and judged on the busiest 20%. The queries multiplier passes batch requests/sec as the
    /// load, and the tenant unit (#10528) the CPU tied to databases. The caller checks <see cref="MultiplierMinimumHours"/>.</summary>
    internal static MultiplierLine FitQuieterJudgeBusiest<T>(IReadOnlyList<T> pairsByLoad, Func<T, double> load, Func<T, double> y)
    {
        int fitCount = (int)Math.Floor(pairsByLoad.Count * 0.8);
        var fit = pairsByLoad.Take(fitCount).ToList();
        var busy = pairsByLoad.Skip(fitCount).ToList();
        double meanX = fit.Average(load), meanY = fit.Average(y);
        double sxx = fit.Sum(p => (load(p) - meanX) * (load(p) - meanX));
        double sxy = fit.Sum(p => (load(p) - meanX) * (y(p) - meanY));
        double s = sxx > 0 ? sxy / sxx : 0;
        double b = meanY - s * meanX;
        return new MultiplierLine(s, b, fit.Average(p => Math.Abs(y(p) - (b + s * load(p)))), busy.Average(p => Math.Abs(y(p) - (b + s * load(p)))));
    }

    internal static int HourOfWeek(DateTime hour) => (int)hour.DayOfWeek * 24 + hour.Hour;

    /// <summary>The server's wall-clock time at each UTC time, on the clock <see cref="Project"/> keys its hours and days on
    /// (#10588): local when a UTC offset was captured, else the UTC time itself. <c>get_headroom_projection</c> groups its days
    /// at the server's local midnight with it (#10629).</summary>
    public static Func<DateTime, DateTime> ServerClock(IReadOnlyList<ServerClockCapture>? captures) => HeadroomClock.From(captures).Local;

    // The local_hours sentence (#10588, #10629): the counted hours' clock sources, then the lookahead's, which is the newest
    // capture's. A projected hour that starts before the newest capture (one taken between the as-of hour's start and as_of)
    // falls under an older capture, and when that capture's source differs from the newest's the sentence names those hours.
    private static string LocalHoursSentence(HeadroomClock clock, int countedHours, int zonedHours, int offsetOnlyHours, DateTime projectedStart, DateTime projectedEnd)
    {
        const string lookaheadZone = "The lookahead takes the newest capture's time zone, so a daylight saving change inside it keeps a daily peak in its local hour.";
        const string lookaheadOffset = "The lookahead takes the newest capture's offset, so an offset change after the newest capture is not projected.";
        string sentence = clock.ZoneResolved && offsetOnlyHours == 0
            ? "Hours are the server's local clock: each hour takes the UTC offset its time zone has at that hour, so a daylight saving change inside the lookback or the lookahead keeps a daily peak in its local hour."
            : !clock.ZoneResolved && zonedHours == 0
                ? "Hours are the server's local clock: each hour takes the UTC offset of the clock capture in effect at it. The newest capture names no time zone that resolves here to its captured offset, so an offset change after the newest capture is not projected, and a change between two captures is applied from the later one."
                : zonedHours == 0
                    ? "Hours are the server's local clock. Every counted hour falls under a clock capture that names no time zone resolving here to its captured offset and takes that capture's offset, so a daylight saving change among them is applied only from the next capture. " + lookaheadZone
                    : offsetOnlyHours == 0
                        ? "Hours are the server's local clock. Every counted hour falls under a clock capture whose time zone resolves here and takes the UTC offset that zone has at that hour, so a daylight saving change inside the lookback keeps a daily peak in its local hour. " + lookaheadOffset
                        : string.Create(
                            CultureInfo.InvariantCulture,
                            $"Hours are the server's local clock, from two sources. {zonedHours} of the {countedHours} counted hours fall under a clock capture whose time zone resolves here and take the UTC offset that zone has at each hour. The other {offsetOnlyHours} fall under a capture that names no time zone resolving here to its captured offset and take that capture's offset, so a daylight saving change among them is applied only from the next capture. {(clock.ZoneResolved ? lookaheadZone : lookaheadOffset)}");

        var olderSource = new List<DateTime>();
        for (DateTime h = projectedStart; h < projectedEnd; h = h.AddHours(1))
        {
            if (clock.ZoneAt(h) != clock.ZoneResolved)
            {
                olderSource.Add(h);
            }
        }

        if (olderSource.Count == 0)
        {
            return sentence;
        }

        int n = olderSource.Count;
        return sentence + string.Create(
            CultureInfo.InvariantCulture,
            $" {n} projected hour{(n == 1 ? "" : "s")} from {olderSource[0]:MM-dd HH:mm} UTC fall{(n == 1 ? "s" : "")} under an older clock capture {(clock.ZoneResolved ? "that names no time zone resolving here" : "whose time zone resolves here")} and take{(n == 1 ? "s" : "")} {(clock.ZoneResolved ? "that capture's offset" : "the UTC offset that zone has")}, not the newest capture's.");
    }

    private static double Median(IEnumerable<double> values)
    {
        var sorted = values.OrderBy(v => v).ToArray();
        return PercentileSorted(sorted, 0.5);
    }

    private readonly record struct ScaledHour(DateTime HourUtc, double Mean, double P95, int SampledMinutes);

    /// <summary>The median of each hour of the week, falling back to the hour of the day and then to every hour. Hours
    /// are keyed on <see cref="HeadroomClock"/>: each UTC hour, past or projected, falls in the local hour it had (#10588).</summary>
    private sealed class HourOfWeekModel
    {
        private readonly Dictionary<int, double> _byHourOfWeek;
        private readonly Dictionary<int, double> _byHourOfDay;
        private readonly double _overall;
        private readonly HeadroomClock _clock;

        private HourOfWeekModel(Dictionary<int, double> byHourOfWeek, Dictionary<int, double> byHourOfDay, double overall, HeadroomClock clock)
        {
            _byHourOfWeek = byHourOfWeek;
            _byHourOfDay = byHourOfDay;
            _overall = overall;
            _clock = clock;
        }

        public static HourOfWeekModel Fit(IReadOnlyList<ScaledHour> hours, HeadroomClock clock, Func<ScaledHour, double> value) =>
            Fit(hours.Select(h => (h.HourUtc, value(h))).ToList(), clock);

        public static HourOfWeekModel Fit(IReadOnlyList<(DateTime HourUtc, double Value)> samples, HeadroomClock clock) =>
            new(
                samples.GroupBy(s => HourOfWeek(clock.Local(s.HourUtc))).ToDictionary(g => g.Key, g => Median(g.Select(s => s.Value))),
                samples.GroupBy(s => clock.Local(s.HourUtc).Hour).ToDictionary(g => g.Key, g => Median(g.Select(s => s.Value))),
                samples.Count == 0 ? 0 : Median(samples.Select(s => s.Value)),
                clock);

        public double Predict(DateTime hour)
        {
            DateTime local = _clock.Local(hour);
            return _byHourOfWeek.TryGetValue(HourOfWeek(local), out double v) ? v
                : _byHourOfDay.TryGetValue(local.Hour, out double d) ? d
                : _overall;
        }
    }

    /// <summary>
    /// The server's clock (#10588), from its <see cref="ServerClockCapture"/>s. With no captured UTC offset it is UTC and
    /// <see cref="Local"/> returns the UTC time. Otherwise each UTC time takes the offset of the capture in effect at it (the
    /// newest at or before it, else the oldest), and when that capture's time zone id resolves on this host and gives the
    /// captured offset at the capture's own time, the offset that zone has at that time: so a daylight saving change between
    /// two captures or after the newest one (inside the lookahead) is applied where it falls. A zone id that resolves to a
    /// different offset than the one captured is not the server's zone here, and the captured offset stands.
    /// </summary>
    private sealed class HeadroomClock
    {
        private readonly List<(DateTime At, int Offset, TimeZoneInfo? Zone)> _captures;
        private readonly Dictionary<DateTime, int> _offsets = new();

        private HeadroomClock(List<(DateTime At, int Offset, TimeZoneInfo? Zone)> captures) => _captures = captures;

        public static HeadroomClock From(IReadOnlyList<ServerClockCapture>? captures)
        {
            var zones = new Dictionary<string, TimeZoneInfo?>(StringComparer.Ordinal);
            var list = new List<(DateTime At, int Offset, TimeZoneInfo? Zone)>();
            foreach (var c in captures ?? Array.Empty<ServerClockCapture>())
            {
                if (c.UtcOffsetMinutes is not int offset)
                {
                    continue;
                }

                DateTime at = AsUtc(c.CapturedAtUtc);
                TimeZoneInfo? zone = null;
                if (!string.IsNullOrWhiteSpace(c.TimeZoneId))
                {
                    string id = c.TimeZoneId.Trim();
                    if (!zones.TryGetValue(id, out zone))
                    {
                        // The id is collected text, so any id this host cannot load leaves the captured offsets to stand.
                        zone = PerformanceMonitor.Analysis.Baselines.BaselineLocalClock.TryFindZone(id);
                        zones[id] = zone;
                    }
                }

                if (zone is not null && (int)zone.GetUtcOffset(at).TotalMinutes != offset)
                {
                    zone = null;
                }

                list.Add((at, offset, zone));
            }

            list.Sort((a, b) => a.At.CompareTo(b.At));
            return new HeadroomClock(list);
        }

        /// <summary>True when a UTC offset was captured, so hours are keyed on the server's local clock.</summary>
        public bool IsLocal => _captures.Count > 0;

        /// <summary>True when the newest capture's time zone resolves here, so offset changes in the lookahead are applied.</summary>
        public bool ZoneResolved => _captures.Count > 0 && _captures[^1].Zone is not null;

        /// <summary>True when the capture in effect at <paramref name="utc"/> has a time zone that resolves here, so that hour
        /// takes the zone's offset, not the captured one (#10629).</summary>
        public bool ZoneAt(DateTime utc) => IsLocal && CaptureAt(AsUtc(utc)).Zone is not null;

        /// <summary>True when the minutes past the hour of the server's offset take more than one value over the whole UTC hours
        /// from <paramref name="fromUtc"/> to <paramref name="toUtc"/> (a 30-minute daylight saving change, as on Lord Howe
        /// Island), so the UTC hour buckets cover different local spans on either side of the change (#10629). An offset
        /// that is always a whole hour, or always the same part of one (+05:30), keeps every bucket on the same local span.</summary>
        public bool PartHourShiftBetween(DateTime fromUtc, DateTime toUtc)
        {
            if (!IsLocal)
            {
                return false;
            }

            int? first = null;
            for (DateTime h = AsUtc(fromUtc); h < AsUtc(toUtc); h = h.AddHours(1))
            {
                int part = ((OffsetAt(h) % MinutesPerHour) + MinutesPerHour) % MinutesPerHour;
                if (first is null)
                {
                    first = part;
                }
                else if (part != first)
                {
                    return true;
                }
            }

            return false;
        }

        /// <summary>The server's wall-clock time at <paramref name="utc"/>, or <paramref name="utc"/> itself on UTC.</summary>
        public DateTime Local(DateTime utc)
        {
            if (!IsLocal)
            {
                return utc;
            }

            DateTime at = AsUtc(utc);
            return DateTime.SpecifyKind(at.AddMinutes(OffsetAt(at)), DateTimeKind.Unspecified);
        }

        /// <summary>The first UTC time at which the server's clock reads <paramref name="localDay"/>: its midnight, or on a day
        /// whose clock skips midnight (a spring-forward at 00:00, as in Cuba or Paraguay) the end of the skipped span. On a
        /// day whose clock falls back across midnight, so midnight is read twice, it is the first of the two. The offsets 15
        /// hours either side of the day's UTC midnight bound where any offset puts local midnight, and at most one offset
        /// change falls between them.</summary>
        public DateTime MidnightUtc(DateTime localDay)
        {
            DateTime guess = DateTime.SpecifyKind(localDay.Date, DateTimeKind.Utc);
            if (!IsLocal)
            {
                return guess;
            }

            int before = OffsetAt(guess.AddHours(-15)), after = OffsetAt(guess.AddHours(15));
            DateTime earlier = guess.AddMinutes(-Math.Max(before, after));
            DateTime later = guess.AddMinutes(-Math.Min(before, after));
            // Midnight on the larger offset, unless the clock has already changed to the smaller one there.
            if (Local(earlier).Date == localDay.Date)
            {
                return earlier;
            }

            // The clock reads the day before at earlier and the day at later (midnight on the smaller offset), and turns over
            // once between them, so the first minute it reads the day is found by halving.
            while (later - earlier > TimeSpan.FromMinutes(1))
            {
                DateTime mid = earlier.AddMinutes(Math.Floor((later - earlier).TotalMinutes / 2));
                if (Local(mid).Date >= localDay.Date)
                {
                    later = mid;
                }
                else
                {
                    earlier = mid;
                }
            }

            return later;
        }

        private int OffsetAt(DateTime utc)
        {
            if (_offsets.TryGetValue(utc, out int known))
            {
                return known;
            }

            var capture = CaptureAt(utc);
            int offset = capture.Zone is TimeZoneInfo zone ? (int)zone.GetUtcOffset(utc).TotalMinutes : capture.Offset;
            _offsets[utc] = offset;
            return offset;
        }

        // The capture in effect at utc: the newest at or before it, else the oldest.
        private (DateTime At, int Offset, TimeZoneInfo? Zone) CaptureAt(DateTime utc)
        {
            var capture = _captures[0];
            foreach (var c in _captures)
            {
                if (c.At > utc)
                {
                    break;
                }

                capture = c;
            }

            return capture;
        }

        // A time that is not Local is UTC: an Unspecified one is read as UTC, never as the zone's own wall clock.
        private static DateTime AsUtc(DateTime time) => DateTime.SpecifyKind(ToUtc(time), DateTimeKind.Utc);
    }
}
