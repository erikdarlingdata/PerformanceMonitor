/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Globalization;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// #4938: what <c>get_collection_health</c> shows for a collector that has a run time. <see cref="RunAt"/> is 24-hour
/// <c>HH:MM</c> on the monitored server's clock. <see cref="NextRunUtc"/> is null when the collector is disabled.
/// <see cref="SkippedDayNote"/> is set only when a day was skipped (see <see cref="McpCollectorRunTimes.SkippedDayNoteFor"/>).
/// Darling's twin is the same record.
/// </summary>
internal sealed record CollectorRunTimeReading(string RunAt, DateTime? NextRunUtc, string? SkippedDayNote = null)
{
    /// <summary>The next due time as the round-trip text every other stamp on the health payload uses, or null.</summary>
    public string? NextRunUtcText => NextRunUtc?.ToString("o");
}

/// <summary>
/// #4938: which collectors on a server have a run time and when each is next due, for the health tool. The due time is
/// <see cref="CollectorRunTime.NextDue"/>, the sweep's rule, on the server's clock (UTC while none is stored).
/// <para>Last run is the newest collection_log row that is not CANCELLED (#14060), as the sweep counts it. One older than
/// <see cref="ScheduleManager.LastRunFloor"/> reads as never run. Nothing here is banded. Registered by
/// <see cref="McpHostService.RegisterCollectorRunTimes"/>.</para>
/// </summary>
public sealed class McpCollectorRunTimes
{
    private static readonly IReadOnlyDictionary<string, CollectorRunTimeReading> s_none =
        new Dictionary<string, CollectorRunTimeReading>(StringComparer.OrdinalIgnoreCase);

    private readonly ScheduleManager? _schedules;
    private readonly ServerManager _servers;

    /// <param name="schedules">The collector schedules, or null when the host has none: no collector has a run time then.</param>
    /// <param name="servers">The server list the storage id is looked up in.</param>
    public McpCollectorRunTimes(ScheduleManager? schedules, ServerManager servers)
    {
        _schedules = schedules;
        _servers = servers;
    }

    /// <summary>
    /// #7684 item 1: whether one collector is switched on for the server, or null when the schedules are not available or the
    /// server or collector is not in them. The long-query tool prints "opt-in, enable it" only for a collector that is off.
    /// </summary>
    internal bool? IsCollectorEnabled(int storageServerId, string collectorName) =>
        _schedules?.IsCollectorEnabledForStorageServer(_servers, storageServerId, collectorName);

    /// <summary>
    /// #8541: the interval in minutes one collector is scheduled at on the server, or null when the schedules are not available,
    /// the collector is not in them, or it has no recurring interval.
    /// </summary>
    internal int? CollectorIntervalMinutes(int storageServerId, string collectorName) =>
        _schedules?.GetFrequencyForStorageServer(_servers, storageServerId, collectorName) is int minutes and > 0 ? minutes : null;

    /// <summary>
    /// The run time and next due time of every collector in <paramref name="rows"/> that has a run time on this server.
    /// The server's clock is read only when a run time exists, so a server with none costs no store read.
    /// </summary>
    internal async Task<IReadOnlyDictionary<string, CollectorRunTimeReading>> ReadAsync(
        LocalDataService dataService, int storageServerId, IReadOnlyCollection<CollectorHealthRow> rows, DateTime nowUtc)
    {
        if (_schedules is null)
        {
            return s_none;
        }

        var settings = _schedules.GetRunTimeSettingsForStorageServer(_servers, storageServerId, rows.Select(r => r.CollectorName));
        if (settings.Count == 0)
        {
            return s_none;
        }

        var clock = await dataService.GetServerClockAsync(storageServerId);

        /* #14060: a health row carries only its newest run. When that one was cancelled, or its status is not on the row, and the
           sweep holds no run yet, the last finished run comes from the log. */
        var unheld = settings.Where(s => s.Enabled && s.ScheduledLastRun is null).Select(s => s.Collector).ToHashSet(StringComparer.OrdinalIgnoreCase);
        var cutOff = rows
            .Where(r => unheld.Contains(r.CollectorName) && r.LastRunTime is not null
                && (r.NoRunInWindow || r.CurrentStatus == RemoteCollectorService.CancelledStatus))
            .Select(r => r.CollectorName)
            .ToList();
        var logged = cutOff.Count == 0 ? null : await dataService.GetCollectorLastRunsAsync(storageServerId, cutOff);
        return Compute(storageServerId, settings, rows, clock, nowUtc, logged?.ToDictionary(e => e.Key, e => e.Value.LastFinished, StringComparer.OrdinalIgnoreCase));
    }

    /// <summary>
    /// #13491: a row for every enabled collector with a run time that <paramref name="rows"/> does not hold, with its last
    /// run of any age. The caller drops the ones this server's engine does not run.
    /// </summary>
    internal async Task<List<CollectorHealthRow>> MissingRowsAsync(
        LocalDataService dataService, int storageServerId, IReadOnlyCollection<CollectorHealthRow> rows,
        CancellationToken cancellationToken = default)
    {
        if (_schedules is null)
        {
            return [];
        }

        var listed = rows.Select(r => r.CollectorName).ToHashSet(StringComparer.OrdinalIgnoreCase);
        var missing = _schedules.GetRunTimeSettingsForStorageServer(_servers, storageServerId, CollectorScheduleDefaults.All.Keys)
            .Where(s => s.Enabled && !listed.Contains(s.Collector))
            .OrderBy(s => s.Collector, StringComparer.Ordinal)
            .ToList();
        if (missing.Count == 0)
        {
            return [];
        }

        var lastRuns = await dataService.GetCollectorLastRunsAsync(storageServerId, missing.Select(s => s.Collector).ToList(), cancellationToken);
        /* A run newer than the health rows is inside the window: the next read of those rows lists it. */
        var windowStart = DateTime.UtcNow.AddDays(-CollectionHealthWindow.Days);
        missing.RemoveAll(s => lastRuns.TryGetValue(s.Collector, out var newest) && newest.LastRun >= windowStart);
        return missing.Select(s =>
        {
            var row = new CollectorHealthRow { CollectorName = s.Collector, NoRunInWindow = true, EffectiveFrequencyMinutes = s.IntervalMinutes };
            if (lastRuns.TryGetValue(s.Collector, out var last))
            {
                row.LastRunTime = last.LastRun;
                row.LastSuccessTime = last.LastSuccess;
            }

            return row;
        }).ToList();
    }

    /// <summary>#12805: puts each collector's reading on its Collection Health row. A row with no reading is left blank.</summary>
    internal static void Apply(
        IEnumerable<CollectorHealthRow> rows, IReadOnlyDictionary<string, CollectorRunTimeReading> readings)
    {
        foreach (var row in rows)
        {
            readings.TryGetValue(row.CollectorName, out var reading);
            row.RunAt = reading?.RunAt;
            row.NextRunUtc = reading?.NextRunUtc;
            row.SkippedDayNote = reading?.SkippedDayNote;
        }
    }

    /// <summary>
    /// Pure: the readings for the collectors in <paramref name="settings"/>. <paramref name="rows"/> are the health rows. A setting
    /// with no row has never run in the window and carries no note. A null <paramref name="clock"/> reads the run time as UTC.
    /// <paramref name="lastFinished"/> replaces a row's last run for the collectors it names, null meaning none finished (#14060).
    /// </summary>
    internal static IReadOnlyDictionary<string, CollectorRunTimeReading> Compute(
        int storageServerId,
        IReadOnlyList<ScheduleManager.RunTimeSetting> settings,
        IEnumerable<CollectorHealthRow> rows,
        ServerClock? clock,
        DateTime nowUtc,
        IReadOnlyDictionary<string, DateTime?>? lastFinished = null)
    {
        Func<DateTime, DateTime> localToUtc = clock is null ? CollectorRunTime.LocalIsUtc : clock.ToUtc;
        var byCollector = rows.ToDictionary(r => r.CollectorName, StringComparer.OrdinalIgnoreCase);
        var result = new Dictionary<string, CollectorRunTimeReading>(StringComparer.OrdinalIgnoreCase);
        foreach (var setting in settings)
        {
            DateTime? next = null;
            string? note = null;
            if (setting.Enabled)
            {
                byCollector.TryGetValue(setting.Collector, out var row);

                /* The run the sweep holds wins. With none, the health row's naive UTC stamp is floored (interval plus a day),
                   as the sweep's start-up read floors it, so both name the same next run. */
                var counted = lastFinished is not null && lastFinished.TryGetValue(setting.Collector, out var finished) ? finished
                    : row?.CurrentStatus == RemoteCollectorService.CancelledStatus ? setting.ScheduledLastRun
                    : row?.LastRunTime;
                DateTime? last = setting.ScheduledLastRun ?? ScheduleManager.LastRunWithinFloor(
                    counted is { } ran ? DateTime.SpecifyKind(ran, DateTimeKind.Utc) : null, nowUtc, setting.IntervalMinutes);
                next = CollectorRunTime.NextDue(nowUtc, last, setting.RunAtMinute, setting.IntervalMinutes, storageServerId, localToUtc);
                if (row is not null)
                {
                    note = SkippedDayNoteFor(row, counted, setting.RunAtMinute, setting.IntervalMinutes, next.Value, nowUtc);
                }
            }

            result[setting.Collector] = new CollectorRunTimeReading(CollectorRunTime.Format(setting.RunAtMinute), next, note);
        }

        return result;
    }

    /// <summary>
    /// The note for a skipped day (#4938). Lite collects only while open and never replays a missed slot, so a collector
    /// can go stale before its next one. Needs a last finished run older than both the stale line and the longest
    /// on-time gap (interval, grace and an hour for daylight saving) and a next run still ahead. Never a band input.
    /// Darling's twin applies the same rule. Names the slot as <c>HH:MM</c> server time, like <c>run_at</c>.
    /// </summary>
    internal static string? SkippedDayNoteFor(
        CollectorHealthRow row, DateTime? lastFinished, int runAtMinute, int intervalMinutes, DateTime nextRunUtc, DateTime nowUtc)
    {
        if (lastFinished is not DateTime lastRun || nextRunUtc <= nowUtc)
        {
            return null;
        }

        var hoursSinceLastRun = (nowUtc - DateTime.SpecifyKind(lastRun, DateTimeKind.Utc)).TotalHours;
        var staleLineHours = CollectorHealthClassifier.StaleThresholdHours(row.FrequencyMinutes);
        var longestOnTimeGapHours = (intervalMinutes + CollectorRunTime.GraceMinutes + 60) / 60.0;
        if (hoursSinceLastRun <= staleLineHours || hoursSinceLastRun <= longestOnTimeGapHours)
        {
            return null;
        }

        return string.Create(CultureInfo.InvariantCulture,
            $"Skipped day: no finished run for {hoursSinceLastRun:0.#} hours, past this collector's {staleLineHours:0.#}-hour stale line, and its next run is not due until {nextRunUtc:u}. Lite collects only while it is open: with a run time, a day is skipped, not replayed, when Lite could not start its {CollectorRunTime.Format(runAtMinute)} slot (the monitored server's clock) within {CollectorRunTime.GraceMinutes} minutes of it, or was closed while it ran.");
    }
}
