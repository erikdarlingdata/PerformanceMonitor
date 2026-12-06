/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #10524 (PerfCast v1, #10523): <c>get_headroom_projection</c>, how much CPU headroom a server has over the lookahead. A STORED read
/// of one server's minute CPU, CPU counts and hourly Batch Requests/sec through <see cref="DarlingHeadroomReader"/>, projected by the
/// pure <see cref="CpuHeadroomEngine"/>. The storage and limits sections are placeholders the #10525 and #10526 slices fill.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpHeadroomTools
{
    /// <summary>The longest lookback in days, and the default: the raw minute CPU the store keeps.</summary>
    internal const int MaxLookbackDays = CpuHeadroomEngine.MaxLookbackDays;

    /// <summary>The longest lookahead in days, and the default.</summary>
    internal const int MaxLookaheadDays = CpuHeadroomEngine.MaxLookaheadDays;

    /// <summary>The highest queries multiplier a caller may ask for. The engine applies at most what the server offers.</summary>
    internal const double MaxQueriesMultiplier = 10.0;

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture) : null;

    private static string Snake(string name) => JsonNamingPolicy.SnakeCaseLower.ConvertName(name);

    /// <summary>A headroom state as the answers spell it, e.g. reached_at_today.</summary>
    internal static string StateWord(PerfCastHeadroomState state) => Snake(state.ToString());

    /// <summary>The CPU headroom as <c>get_headroom_projection</c> answers it in cpu.headroom, and <c>save_perfcast_projection</c> with it.</summary>
    internal static object HeadroomNode(PerfCastHeadroom headroom) => new
    {
        state = StateWord(headroom.State),
        growth_unit = headroom.GrowthUnit,
        reached_at_multiplier = headroom.ReachedAtMultiplier,
        highest_multiplier_offered = headroom.HighestMultiplierOffered,
        reached_at_utc = Format(headroom.ReachedAtUtc),
        sentence = headroom.Sentence,
    };

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_headroom_projection"), Description(
        "CPU headroom over the coming weeks: the hourly CPU projection with its band, the CPU limit, and the queries multiplier at which the projected weekly peak reaches it. <<GUIDE>> " +
        "A projection, not a forecast of plan changes: it assumes the workload keeps its weekly shape and scales only by the queries multiplier asked. " +
        "Reads the cpu_utilization_stats minute samples, the cpu_scheduler_stats CPU counts and the hourly Batch Requests/sec of perfmon_stats over lookback_days (default and most 28) ending at as_of, never a monitored server. " +
        "An hour counts when at least 30 distinct minutes of it were sampled, each sample placed by its sample time (sample_time_utc, else collection time on rows written before it), so a ring-buffer catch-up lands in the hours it sampled and Azure SQL Database 15 second rows count once per minute. Only rows collected before as_of are read. A window that does not start on the hour has a partial first and last hour, which hold only the minutes inside the window and count by the same 30-minute rule. Each hour's CPU percent is turned into cores used with that hour's CPU count (the last count sampled before the hour ends, else the first) and shown as a percent of today's CPU count, the last count sampled before as_of, so a count change after the last counted hour still sets it and is listed in cpu.cpu_count_changes. A CPU count change is applied and stated in cpu.cpu_count_sentence, never read as a workload change. " +
        "The CPU count is the stored cpu_count, one value per collection. On an Azure SQL Database it is the vcore_count its service objective gives it, because the stored cpu_count is the schedulers it can see and overstates the box, and a DTU-model objective or an elastic pool has no count, so CPU percent is used as sampled. There the server_properties captures are the count samples, so a vCore scale is a CPU count change whenever it was captured, and when the newest capture names no vCores (a switch to DTU or an elastic pool) no count applies. On every other engine with no cpu_scheduler_stats row in the window (that collector off or failing), the server_properties cpu_count captures are the samples. cpu.cpu_count_source says which: cpu_count, vcore_count, server_properties, or null. " +
        "The projection for each hour of the week is the median of that hour over the lookback weeks, for the hourly 95th percentile and the hourly mean, falling back to the hour of the day and then to every hour. No trend line is drawn, because a trend needs 8 weeks and this read uses at most 4. Hours are UTC. " +
        "The band is around the hourly 95th percentile: each lookback week is predicted from the others, and the residuals' 10th and 90th percentiles give the 80% band and the 2.5th and 97.5th the 95% band, widened for week k ahead of n lookback weeks by the square root of 1 + k/n, a starting rule. With fewer than 2 lookback weeks, or fewer than 14 UTC days holding 12 or more used hours, or used hours in fewer than 20 of the 24 UTC hours of the day (a collector that misses the same hours every day), there is no band: cpu.band_measured is false, the band fields are null, the answer is low confidence and no quiet sentence is given. History whose last counted hour ends more than 1 day before as_of (a collector that stopped) is low confidence with no quiet sentence, and the stale_history assumption names the gap. Hours are UTC, so a daylight saving change inside the lookback can flatten a daily peak by up to half its height, which the utc_hours assumption states. " +
        "A level step is a window of at least 5 days, after at least 5 baseline days, whose weekday-adjusted daily level differs from the rest by at least 5 points and 25% of the rest's level, with no CPU count change within a day of its edges. By default every week is used and the answer is low confidence while a step is unresolved, so it keeps its hours and gets no quiet sentence. level_shift since_step refits from the step's start, or from its end when the step has ended, exclude leaves the step's window out, keep_both uses every week and widens the band to cover both levels. " +
        "The queries multiplier is checked per server on hours with both CPU and Batch Requests/sec (at least 24): CPU fitted against load on the quieter 80% of hours by load must predict the busiest 20% within 1.5 times its in-sample error (floored at 0.25 points). A passing server is offered the multiplier up to the highest hourly load it has shown over its typical weekly peak load, and an asked multiplier above that is clamped to it, which an assumption states. The hourly mean moves along that fit and the hourly 95th percentile along its own fit against load, or along the larger of the two slopes when its own fit fails the same check, which the queries_multiplier assumption states. multiplier_check carries slope (the mean's), p95_slope (the slope the 95th percentile, its band and headroom move by) and p95_fit_holds. When p95_fit_holds is false the hours still move by p95_slope, but no reach with growth, no reached_at_utc from growth and no quiet answer past today's queries is given, and the sentence says why. At a multiplier where the mean's line crosses the 95th percentile's, the mean is held at it, and an hour whose own mean is over its 95th percentile keeps it. The multiplier stops at the highest load the server has shown, which the measured_load_only assumption states, and no hour is projected past it. multiplier_check carries in_sample_fit_error_points and busy_hour_fit_error_points, the fit's mean miss in CPU points on the quieter 80% and on the busiest 20%. A failing server is not offered the multiplier and the answer says why. Load is read from the collections inside the window, so an as_of replay reads no load collected after as_of. Load hours whose collections carry no sample interval are skipped and counted in an assumption. A load hour with no finite Batch Requests/sec is left out and counted in the non_finite_load_hours assumption. " +
        "The limit is 80% of today's CPUs. With lookahead_days under 7 the peak, the state, reached_at_multiplier, reached_at_utc and the quiet answer are judged on the days asked only, so no date falls past the lookahead, and the sentence names the peak within those days, not a weekly peak. cpu.headroom.state, reached_at_utc and the sentence agree. reached_at_today: the projected weekly peak at today's queries is at or over the limit, and reached_at_utc is the first such hour at today's queries. reached_with_growth: the peak reaches the limit at reached_at_multiplier, within what the server offers, and reached_at_utc is the first hour over the limit at the multiplier applied, null while the multiplier applied is under reached_at_multiplier. reached_at_multiplier is 1.0 only on reached_at_today. A reach with growth is at least 1.01, and the state and reached_at_utc compare the same unrounded projection with the limit. not_reached and quiet carry no date. The sentence gives the date as MM-dd HH:mm UTC, and any peak it names is at the multiplier applied, the same as projected_weekly_peak_percent. A quiet server, whose outer band stays under half the limit at every multiplier offered (at today's queries, with no multiplier over 1x applied, when p95_fit_holds is false) on an answer that is not low confidence, gets one plain sentence and no hours. " +
        "today_use_percent is the highest hourly 95th percentile of the counted hours in the 24 hours before as_of, null with an assumption when there are none. " +
        "cpu.days lists each projected day's peak hour. include_hours true adds every projected hour. days, then hours, are one sequence cut to the response budget: cpu.days_total and cpu.hours_total count them, offset is where the page starts, and when truncated is true next_offset and budget_note give the call that reads the rest. storage and limits are null until their sections are read. " +
        "Status words: unavailable (no counted CPU hour in the window), not_collected (the engine has no such data, as on a PostgreSQL target).")]
    public static async Task<string> GetHeadroomProjection(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Database name. CPU headroom is server-wide, so it does not narrow the CPU section.")] string? database_name = null,
        [Description("Days of history ending at as_of (default and most 28).")] int lookback_days = MaxLookbackDays,
        [Description("Days to project ahead (default and most 28).")] int lookahead_days = MaxLookaheadDays,
        [Description("Queries multiplier (default 1). Applied only on a server whose check passes, and at most the highest it offers.")] double queries_multiplier = 1.0,
        [Description("How a level step is treated: since_step, exclude or keep_both. Omit to use every week and flag low confidence.")] string? level_shift = null,
        [Description("Include every projected hour, not only each day's peak hour. Default false.")] bool include_hours = false,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Where the page of days, then hours, starts (default 0). A cut answer gives next_offset.")] int offset = 0,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        if (offset < 0)
            return McpHelpers.Refusal("offset", $"Invalid offset value '{offset}'. Must be 0 or more: where the page of days, then hours, starts.");

        try
        {
            var (computed, refusal) = await ComputeAsync(postgres, server_name, lookback_days, lookahead_days, queries_multiplier, level_shift, as_of, NameClash.StoredNameWins, cancellationToken);
            if (computed is null) return refusal!;
            var (resolved, windowEnd, read, projection) = computed;

            var assumptions = AssumptionsOf(computed).Select(a => new { key = a.Key, sentence = a.Sentence }).ToList();
            bool band = projection.BandMeasured;
            object HourNode(CpuProjectionHour h) => new
            {
                hour_utc = Format(h.HourUtc),
                projected_p95 = h.ProjectedP95,
                projected_mean = h.ProjectedMean,
                lower_80 = band ? h.Lower80 : (double?)null,
                upper_80 = band ? h.Upper80 : (double?)null,
                lower_95 = band ? h.Lower95 : (double?)null,
                upper_95 = band ? h.Upper95 : (double?)null,
            };

            var days = projection.Hours
                .GroupBy(h => h.HourUtc.Date)
                .Select(g =>
                {
                    var peak = g.OrderByDescending(h => h.ProjectedP95).ThenBy(h => h.HourUtc).First();
                    return new
                    {
                        day = g.Key.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
                        peak = HourNode(peak),
                    };
                })
                .ToList();
            var hourNodes = include_hours ? projection.Hours.Select(HourNode).ToList() : null;

            /* days[], then hours[] when include_hours is true, are one sequence cut to the response budget from offset. */
            int daysTotal = days.Count;
            int hoursTotal = hourNodes?.Count ?? 0;
            int first = Math.Min(offset, daysTotal + hoursTotal);
            int left = daysTotal + hoursTotal - first;

            var summary = projection.Summary;
            var headroom = summary.Headroom;
            var check = projection.Multiplier;
            var step = projection.LevelStep;
            string Reply(int n)
            {
                int end = first + n;
                int dayFrom = Math.Min(first, daysTotal);
                int dayTo = Math.Min(end, daysTotal);
                int hourFrom = Math.Max(first - daysTotal, 0);
                int hourTo = Math.Max(end - daysTotal, 0);
                bool cut = n < left;
                return JsonSerializer.Serialize(new
                {
                    server = resolved.DisplayName,
                    database = string.IsNullOrWhiteSpace(database_name) ? null : database_name,
                    as_of = Format(windowEnd),
                    lookback_days,
                    lookahead_days,
                    cpu = new
                    {
                        state = Snake(headroom.State.ToString()),
                        sentence = headroom.Sentence,
                        quiet_sentence = summary.QuietSentence,
                        low_confidence = summary.LowConfidence,
                        band_measured = band,
                        today_use_percent = summary.TodayUse,
                        today_cpu_count = projection.TodayCpuCount,
                        cpu_count_source = read.CpuCountSource,
                        limit = new { resource = summary.Limit.Resource, value = summary.Limit.Value, unit = summary.Limit.Unit, basis = summary.Limit.Basis },
                        headroom = HeadroomNode(headroom),
                        queries_multiplier_requested = queries_multiplier,
                        queries_multiplier_applied = projection.QueriesMultiplierApplied,
                        projected_weekly_peak_percent = projection.ProjectedWeeklyPeak,
                        lookback_weeks_used = projection.LookbackWeeksUsed,
                        counted_hours = read.CpuHours.Count(h => h.SampledMinutes >= CpuHeadroomEngine.MinimumSampledMinutes),
                        cpu_count_changes = projection.CpuCountChanges.Select(c => new { changed_at_utc = Format(c.ChangedAtUtc), from = c.From, to = c.To }),
                        cpu_count_sentence = projection.CpuCountSentence,
                        level_step = step is null ? null : new
                        {
                            start_utc = Format(step.StartUtc),
                            end_utc = Format(step.EndUtc),
                            level_outside = step.LevelOutside,
                            level_inside = step.LevelInside,
                            treatment = step.Treatment == LevelShiftChoice.Unresolved ? "unresolved" : Snake(step.Treatment.ToString()),
                            sentence = step.Sentence,
                            choices = new[] { "since_step", "exclude", "keep_both" },
                        },
                        multiplier_check = check is null ? null : new
                        {
                            passed = check.Passed,
                            hours = check.Hours,
                            slope = Math.Round(check.Slope, 4),
                            // The slope that moves the projected 95th percentile and headroom, and whether its own fit holds.
                            p95_slope = Math.Round(check.P95Slope, 4),
                            p95_fit_holds = check.P95FitHolds,
                            // The fit's mean miss in CPU points, numbers and never error text.
                            in_sample_fit_error_points = Math.Round(check.InSampleError, 2),
                            busy_hour_fit_error_points = Math.Round(check.BusyHourError, 2),
                            highest_load = Math.Round(check.HighestLoad, 1),
                            highest_multiplier = check.HighestMultiplier,
                            sentence = check.Sentence,
                        },
                        assumptions,
                        days_total = daysTotal,
                        hours_total = include_hours ? hoursTotal : (int?)null,
                        days = days.Skip(dayFrom).Take(dayTo - dayFrom).ToList(),
                        hours = hourNodes?.Skip(hourFrom).Take(hourTo - hourFrom).ToList(),
                    },
                    storage = (object?)null,
                    storage_note = "Storage headroom is not read yet.",
                    limits = (object?)null,
                    limits_note = "Memory, IO and worker thread limits are not read yet.",
                    offset = first,
                    truncated = cut,
                    next_offset = cut ? end : (int?)null,
                    budget_note = cut
                        ? McpResponseBudget.PageCutNote(left, n, "days by date, then hours by hour", "days and hours",
                            string.Create(CultureInfo.InvariantCulture,
                                $"Call get_headroom_projection with the same arguments, as_of {Format(windowEnd)} and offset {end} to read the rest."))
                        : null,
                    note = "A projection, not a forecast of plan changes. Times are UTC. CPU figures are percent of today's CPU count. days[] lists each projected day's peak hour, and include_hours true adds every hour. Band fields are null when band_measured is false.",
                }, McpHelpers.JsonOptions);
            }

            return McpResponseBudget.FitPrefix(left, Reply).Json;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_headroom_projection", ex);
        }
    }

    /// <summary>One CPU projection as <c>get_headroom_projection</c> computes it (#10531): the server, the window's end, the store read and
    /// the engine's projection. <c>save_perfcast_projection</c> saves the same one.</summary>
    internal sealed record HeadroomComputation(
        (int ServerId, string ServerName, string DisplayName) Server, DateTime WindowEnd, HeadroomCpuRead Read, CpuProjection Projection);

    /// <summary>A computation, or null with the refusal or status the tool answers instead.</summary>
    internal sealed record HeadroomComputeAnswer(HeadroomComputation? Computation, string? Refusal);

    /// <summary>The computation <c>save_perfcast_projection</c> saves (#10531): <see cref="ComputeAsync"/>, the path
    /// <c>get_headroom_projection</c> answers from.</summary>
    internal static Task<HeadroomComputeAnswer> ComputeProjectionAsync(
        NpgsqlDataSource postgres, string? server_name, int lookback_days, int lookahead_days, double queries_multiplier, string? level_shift,
        string? as_of, NameClash nameClash, CancellationToken cancellationToken) =>
        ComputeAsync(postgres, server_name, lookback_days, lookahead_days, queries_multiplier, level_shift, as_of, nameClash, cancellationToken);

    /// <summary>The arguments' checks, the server, the store read and the projection both <c>get_headroom_projection</c> and
    /// <c>save_perfcast_projection</c> answer from (#10531).
    /// <paramref name="nameClash"/> is how a name that fits more than one server is treated: a write refuses it.</summary>
    private static async Task<HeadroomComputeAnswer> ComputeAsync(
        NpgsqlDataSource postgres, string? server_name, int lookback_days, int lookahead_days, double queries_multiplier, string? level_shift,
        string? as_of, NameClash nameClash, CancellationToken cancellationToken)
    {
        if (lookback_days < 1 || lookback_days > MaxLookbackDays)
            return new(null, McpHelpers.Refusal("lookback_days", $"Invalid lookback_days value '{lookback_days}'. Must be 1-{MaxLookbackDays}."));
        if (lookahead_days < 1 || lookahead_days > MaxLookaheadDays)
            return new(null, McpHelpers.Refusal("lookahead_days", $"Invalid lookahead_days value '{lookahead_days}'. Must be 1-{MaxLookaheadDays}."));
        if (!double.IsFinite(queries_multiplier) || queries_multiplier <= 0 || queries_multiplier > MaxQueriesMultiplier)
            return new(null, McpHelpers.Refusal("queries_multiplier", string.Create(CultureInfo.InvariantCulture, $"Invalid queries_multiplier value '{queries_multiplier}'. Must be above 0 and at most {MaxQueriesMultiplier:0}.")));
        LevelShiftChoice choice;
        switch (level_shift?.Trim().ToLowerInvariant())
        {
            case null or "":
                choice = LevelShiftChoice.Unresolved;
                break;
            case "since_step":
                choice = LevelShiftChoice.SinceStep;
                break;
            case "exclude":
                choice = LevelShiftChoice.Exclude;
                break;
            case "keep_both":
                choice = LevelShiftChoice.KeepBoth;
                break;
            default:
                return new(null, McpHelpers.Refusal("level_shift", $"Invalid level_shift value '{level_shift}'. Must be since_step, exclude or keep_both."));
        }

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken, nameClash);
        if (error != null) return new(null, error);

        var validation = DarlingReadWindow.Validate(lookback_days * 24, as_of, MaxLookbackDays * 24, out var windowEnd);
        if (validation != null) return new(null, validation);
        var start = windowEnd.AddDays(-lookback_days);

        var read = await DarlingHeadroomReader.ReadAsync(postgres, resolved.ServerId, start, windowEnd, McpCommandDeadlines.ReadSeconds, cancellationToken);
        ReadScope.NoteSource(ReadScope.SourceRaw);

        if (!read.CpuHours.Any(h => h.SampledMinutes >= CpuHeadroomEngine.MinimumSampledMinutes))
        {
            var unmet = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "cpu_utilization", cancellationToken);
            if (unmet is not null) return new(null, unmet);
            return new(null, McpHelpers.Status("unavailable", read.CpuHours.Count == 0
                ? $"No CPU sample in the {lookback_days}-day window ending {Format(windowEnd)}, so there is nothing to project from. The cpu_utilization collector has not run in it."
                : string.Create(CultureInfo.InvariantCulture, $"No counted CPU hour in the {lookback_days}-day window ending {Format(windowEnd)}: {read.CpuHours.Count} hours hold CPU samples, but none has {CpuHeadroomEngine.MinimumSampledMinutes} sampled minutes, so there is nothing to project from.")));
        }

        var projection = CpuHeadroomEngine.Project(new CpuProjectionRequest(
            read.CpuHours, read.CpuCounts, read.LoadHours, windowEnd, lookahead_days, queries_multiplier, choice,
            CpuHeadroomEngine.DefaultLimitPercent, resolved.DisplayName, lookback_days));
        return new(new HeadroomComputation(resolved, windowEnd, read, projection), null);
    }

    /// <summary>The assumptions a computation states: the engine's, then the store read's (the CPU count source, load collections with no
    /// interval, no load source).</summary>
    internal static List<PerfCastAssumption> AssumptionsOf(HeadroomComputation computed)
    {
        var (_, _, read, projection) = computed;
        var assumptions = projection.Summary.Assumptions.ToList();
        if (read.CpuCountSource == "vcore_count")
            assumptions.Add(new("cpu_count_source", "On an Azure SQL Database the CPU count is the vcore_count its service objective gives it, not the schedulers it can see."));
        else if (read.CpuCountSource is null && ServerHardwareScope.HardwareIsTheHosts(read.EngineEdition))
            assumptions.Add(new("cpu_count_source", "The service objective names no vCores (a DTU-model objective or an elastic pool), so no CPU count applies."));
        if (read.LoadCollectionsWithoutInterval > 0)
            assumptions.Add(new("load_without_interval", string.Create(CultureInfo.InvariantCulture, $"{read.LoadCollectionsWithoutInterval} load collections carry no sample interval and are left out of Batch Requests/sec.")));
        if (read.LoadSourceMissing)
            assumptions.Add(new("load_source_missing", "The store has no hourly Batch Requests/sec, so the queries multiplier is not offered."));
        return assumptions;
    }
}
