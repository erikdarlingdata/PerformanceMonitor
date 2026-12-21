/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Models;

namespace PerformanceMonitorLite.Helpers;

/// <summary>
/// The Lite side of the shared time range picker (#5562): how a picker value becomes the (hoursBack, fromUtc, toUtc) triple the tab consumers take,
/// how it is stored in settings.json, and where its notes get their data. Pure, so tests drive it without a window.
/// </summary>
internal static class LiteTimeRange
{
    /// <summary>
    /// A FinOps picker (#5562 R5): compact and rolling only, in whole <paramref name="unit"/>s (<see cref="RollingUnitRule.Hour"/> for a list,
    /// <see cref="RollingUnitRule.Day"/> for the heatmap), through the shared control's <c>RollingUnit</c>, since the read behind it is
    /// "N units back from now" and cannot honor a finished range.
    /// </summary>
    internal static void ConfigureFinOpsPicker(TimeRangePicker picker, TimeSpan unit)
    {
        picker.Compact = true;
        picker.RollingUnit = unit;
        picker.ZoneProvider = () => ServerTimeHelper.CurrentDisplayZone; /* #5562 M1: the tooltip words the range in the zone the grid beside it uses */
    }

    /// <summary>The range a fresh install opens on: the old default of four hours.</summary>
    internal static TimeRangeSpec Default => TimeRangeSpec.Relative(TimeSpan.FromHours(4));

    /// <summary>
    /// The window a refresh reads. A rolling range of whole hours stays (hours, null, null) and charts fall back to now - hoursBack.
    /// Anything else (a sub-hour span, 'Today', a typed range, 'since') carries its two instants, and <c>hoursBack</c> is the whole hours
    /// from the start to now rounded UP (at least 1), so a reader that only takes hours back still covers the range.
    /// </summary>
    internal static (int hoursBack, DateTime? fromUtc, DateTime? toUtc) WindowFor(ResolvedTimeRange range)
    {
        if (range.Spec.WholeHours is { } hours && hours > 0)
        {
            return (hours, null, null);
        }

        return (HoursBackFor(range), range.StartUtc, range.EndUtc);
    }

    /// <summary>Whole hours from the range's start to the moment it was resolved, rounded up, at least 1.</summary>
    internal static int HoursBackFor(ResolvedTimeRange range)
    {
        var hours = Math.Ceiling((range.NowUtc - range.StartUtc).TotalHours);
        return hours < 1 ? 1 : hours > int.MaxValue ? int.MaxValue : (int)hours;
    }

    /// <summary>
    /// Hours back for a reader that only takes hours (the Alert and Job History reads, the FinOps lists): the picker's range through <see cref="WindowFor"/>.
    /// A calendar period or typed range is covered from its start to now, so a read can return rows newer than a range that ended earlier.
    /// <paramref name="fallbackHours"/> when the held range cannot be used ('Today' in the first minutes after midnight).
    /// </summary>
    internal static int HoursBackOf(TimeRangePicker picker, int fallbackHours)
    {
        var range = picker.Resolve();
        return range != null ? WindowFor(range).hoursBack : fallbackHours;
    }

    /// <summary>
    /// The window a history read takes: the picker's start and, for a finished range, its exclusive end (#5562).
    /// A rolling or live range has no end bound (<c>null</c>), so rows collected after <paramref name="nowUtc"/> are never cut.
    /// <paramref name="fallbackHours"/> when the held range cannot be used.
    /// </summary>
    internal static (DateTime startUtc, DateTime? endUtc) BoundsOf(TimeRangePicker picker, int fallbackHours, DateTime nowUtc)
    {
        var range = picker.Resolve();
        if (range == null)
        {
            return (nowUtc.AddHours(-fallbackHours), null);
        }

        return BoundsOf(range, nowUtc);
    }

    /// <summary>The Job History tab's choices key for the picked window (<see cref="PerformanceMonitor.Common.JobHistoryChoicesKey"/>):
    /// a relative preset (and the 24-hour fallback) slides its start with now, so it is keyed by its length, taken from the spec because
    /// the resolved instants' span differs by milliseconds between resolves. A calendar period or "since X" window has a fixed start
    /// and is keyed by it, and by its end only once that has passed.</summary>
    internal static PerformanceMonitor.Common.JobHistoryChoicesKey ChoicesKeyOf(
        TimeRangePicker picker, DateTime startUtc, DateTime? endUtc, DateTime nowUtc, int? serverId) =>
        ChoicesKeyOf(picker.Resolve(), startUtc, endUtc, nowUtc, serverId);

    /// <inheritdoc cref="ChoicesKeyOf(TimeRangePicker, DateTime, DateTime?, DateTime, int?)"/>
    internal static PerformanceMonitor.Common.JobHistoryChoicesKey ChoicesKeyOf(
        ResolvedTimeRange? range, DateTime startUtc, DateTime? endUtc, DateTime nowUtc, int? serverId)
    {
        return range is null || range.Spec.Kind == TimeRangeKind.Relative
            ? new PerformanceMonitor.Common.JobHistoryChoicesKey(null, range?.Spec.Span ?? TimeSpan.FromHours(24), null, serverId)
            : PerformanceMonitor.Common.JobHistoryChoicesKey.For(false, startUtc, endUtc ?? nowUtc, endUtc is null, serverId);
    }

    /// <summary><see cref="BoundsOf(TimeRangePicker, int, DateTime)"/> for a range already resolved.</summary>
    internal static (DateTime startUtc, DateTime? endUtc) BoundsOf(ResolvedTimeRange range, DateTime nowUtc)
    {
        if (range.Spec.WholeHours is { } hours && hours > 0)
        {
            return (nowUtc.AddHours(-hours), null);
        }

        return (range.StartUtc, range.IsLive ? null : range.EndUtc);
    }

    /// <summary>
    /// The longest span Alert History offers (#5562 R8): 365 days. It covers everything Lite keeps: archive files are deleted by whole month
    /// (<see cref="RetentionService.ArchiveRetentionMonths"/>), so older rows survive until their month's file goes.
    /// The parser has no year unit, so "1y" cannot be typed and this choice is the way to it.
    /// </summary>
    internal static TimeSpan AlertHistoryLongest { get; } = TimeSpan.FromDays(365);

    /// <summary>The longest choice as the shared control's extra rolling choice (<c>SetLongestChoice</c>), the Viewer's "All" at Lite's reach.</summary>
    internal static TimeRangeSpec AlertHistoryLongestChoice { get; } = TimeRangeSpec.Relative(AlertHistoryLongest);

    /// <summary>
    /// The longest span Job History offers (#5562 R8): 365 days, the old "Last Year", on both desktops. The parser has no year
    /// unit, so this choice is the only way to a year.
    /// </summary>
    internal static TimeRangeSpec JobHistoryLongestChoice { get; } = TimeRangeSpec.Relative(TimeSpan.FromDays(365));

    /// <summary>True when <paramref name="range"/> carries its own instants rather than 'the last N hours'.</summary>
    internal static bool HasExplicitInstants(ResolvedTimeRange range) => range.Spec.WholeHours is not > 0;

    /// <summary>
    /// The range settings.json holds: the <c>default_time_range</c> text when it names a preset or calendar period, else the legacy
    /// <c>default_time_range_hours</c> via <see cref="TimeRangePresets.FromLegacyHours"/>, else a default. A typed range is never persisted.
    /// </summary>
    internal static TimeRangeSpec FromSettings(string? rangeId, int legacyHours)
    {
        if (TimeRangeSpec.TryFromId(rangeId, out var spec) && spec is { } s && IsPersistable(s))
        {
            return s;
        }

        return TimeRangePresets.FromLegacyHours(legacyHours) is { } legacy ? legacy : Default;
    }

    /// <summary>A preset or calendar period persists; a typed fixed or 'since' range does not (a window that ended two days ago is worse than none).</summary>
    internal static bool IsPersistable(TimeRangeSpec spec) =>
        spec.Kind is TimeRangeKind.Relative or TimeRangeKind.Calendar && (spec.Kind != TimeRangeKind.Relative || spec.Span >= TimeRangeSpec.MinimumSpan);

    /// <summary>
    /// What to write for <paramref name="spec"/>: a whole-hour rolling range goes to the legacy hours key (older builds read
    /// it) and clears the new key; any other persistable range goes to the new key. <c>(null, null)</c> for a range that is not persisted.
    /// </summary>
    internal static (string? rangeId, int? hours) SettingsFor(TimeRangeSpec spec)
    {
        if (!IsPersistable(spec))
        {
            return (null, null);
        }

        return spec.WholeHours is { } h && h > 0 ? (null, h) : (spec.Id, null);
    }

    /// <summary>
    /// Where the picker's 'Data starts' note takes its start: the oldest instant the store holds for the server
    /// (<see cref="LocalDataService.GetOldestRetainedAsync"/>) when known, else the oldest the archive keeps (<see cref="RetentionService.OldestRetainedInstant"/>).
    /// </summary>
    internal static DateTime DataStartFor(DateTime? oldestRetainedUtc, DateTime utcNow) =>
        oldestRetainedUtc ?? RetentionService.OldestRetainedInstant(utcNow);

    /// <summary>
    /// The collector behind the data a server-tab page shows (#5562 R3): the page's MAIN collector, by the header of the top tab and the sub-tab on screen.
    /// <c>null</c> for a page with no single sampled source (Overview, Plan Viewer, the on-load configuration pages, Daily Summary, Collection Health), so the picker shows no sample note.
    /// </summary>
    internal static string? MainCollectorFor(string? tab, string? subTab) => tab switch
    {
        "Wait Stats" => "wait_stats",
        "Queries" => subTab switch
        {
            "Performance Trends" => "query_stats",
            "Active Queries" => "query_snapshots",
            "Top Queries by Duration" => "query_stats",
            "Top Procedures by Duration" => "procedure_stats",
            "Query Store by Duration" => "query_store",
            "Plan Corrections" => "plan_correction",
            "Query Heatmap" => "query_stats",
            _ => null
        },
        "CPU" => subTab == "CPU Scheduler" ? "cpu_scheduler_stats" : "cpu_utilization",
        "Memory" => subTab switch
        {
            "Overview" => "memory_stats",
            "Memory Clerks" => "memory_clerks",
            "Memory Grants" => "memory_grant_stats",
            "Memory Pressure Events" => "memory_pressure_events",
            "Plan Cache" => "plan_cache_stats",
            _ => null
        },
        "File I/O" => "file_io_stats",
        "tempdb" => "tempdb_stats",
        "Blocking" => subTab switch
        {
            "Trends" => "blocked_process_report",
            "Current Waits" => "waiting_tasks",
            "Blocked Process Reports" => "blocked_process_report",
            "Deadlocks" => "deadlocks",
            "Blocking Stats" => "deadlocks",
            _ => null
        },
        "Perfmon" => "perfmon_stats",
        "Running Jobs" => "running_jobs",
        "Latches & Spinlocks" => "latch_stats",
        "Session Stats" => "session_stats",
        "System Events" => subTab == "Default Trace" ? "default_trace_events" : "system_health_events",
        _ => null
    };

    /// <summary>The collector a floor probe's relation measures (#5562 R7), the key a banner site feeds the picker's data start under; null for a relation with no scheduled collector.</summary>
    internal static string? CollectorOfRelation(QueryWindowRelation relation) => relation switch
    {
        QueryWindowRelation.QueryStats => "query_stats",
        QueryWindowRelation.ProcedureStats => "procedure_stats",
        QueryWindowRelation.QueryStoreStats => "query_store",
        QueryWindowRelation.PlanCorrection => "plan_correction",
        QueryWindowRelation.BlockedProcessReports => "blocked_process_report",
        QueryWindowRelation.Deadlocks => "deadlocks",
        QueryWindowRelation.DmvBlockingSnapshots => "dmv_blocking_snapshot",
        QueryWindowRelation.QuerySnapshots => "query_snapshots",
        QueryWindowRelation.SystemHealthEvents => "system_health_events",
        QueryWindowRelation.DefaultTraceEvents => "default_trace_events",
        QueryWindowRelation.LongQueryCompletions => "long_query_completions",
        QueryWindowRelation.WaitingTasks => "waiting_tasks",
        QueryWindowRelation.MemoryPressureEvents => "memory_pressure_events",
        QueryWindowRelation.JobHistory => "job_history",
        QueryWindowRelation.WaitStats => "wait_stats",
        _ => null
    };

    /// <summary>
    /// A collector's cadence for the sample note: its schedule on this server when it has one (a disabled collector samples nothing, so no note),
    /// else the shipped default (<see cref="CollectorScheduleDefaults"/>). <c>null</c> for no collector, an on-load one, or one that ships off and was never scheduled.
    /// </summary>
    internal static TimeSpan? SampleIntervalForCollector(string? collector, CollectorSchedule? schedule)
    {
        if (collector is null)
        {
            return null;
        }

        if (schedule is not null)
        {
            return schedule.Enabled ? SampleIntervalFor(schedule.FrequencyMinutes) : null;
        }

        return CollectorScheduleDefaults.All.TryGetValue(collector, out var entry) && entry.DefaultEnabled
            ? SampleIntervalFor(entry.FrequencyMinutes)
            : null;
    }

    /// <summary>A collector's actual cadence as the picker's sample interval; null for a collector that does not run on a schedule (0 = on load).</summary>
    internal static TimeSpan? SampleIntervalFor(int? frequencyMinutes) =>
        frequencyMinutes is > 0 ? TimeSpan.FromMinutes(frequencyMinutes.Value) : null;
}
