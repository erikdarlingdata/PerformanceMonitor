/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Models;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Manages collector schedules and determines when each collector should run.
/// Supports per-server schedule overrides (v2 config format).
/// </summary>
public class ScheduleManager
{
    private static readonly JsonSerializerOptions s_jsonOptions = new()
    {
        WriteIndented = true,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull
    };

    // Single source of truth for the schedule-editor presets. Exposed (internal) so
    // CollectorScheduleEditorWindow reads/applies these instead of holding its own copy — the two
    // preset tables previously drifted (the editor's fell ~8 collectors behind). See
    // SharedCollectorDefaultsPinTests for the integrity guard.
    internal static readonly Dictionary<string, Dictionary<string, int>> s_presets = new(StringComparer.OrdinalIgnoreCase)
    {
        ["Aggressive"] = new(StringComparer.OrdinalIgnoreCase)
        {
            ["wait_stats"] = 1, ["latch_stats"] = 1, ["spinlock_stats"] = 1,
            ["cpu_scheduler_stats"] = 1, ["plan_cache_stats"] = 2,
            ["query_stats"] = 1, ["procedure_stats"] = 1,
            ["query_store"] = 2, ["query_snapshots"] = 1, ["cpu_utilization"] = 1,
            ["file_io_stats"] = 1, ["memory_stats"] = 1, ["memory_clerks"] = 2,
            ["memory_pressure_events"] = 5,
            ["tempdb_stats"] = 1, ["perfmon_stats"] = 1, ["deadlocks"] = 2,
            ["memory_grant_stats"] = 1, ["waiting_tasks"] = 1,
            ["dmv_blocking_snapshot"] = 1,
            ["blocked_process_report"] = 1, ["running_jobs"] = 2,
            ["session_summary_stats"] = 2, ["system_health_events"] = 2,
            ["default_trace_events"] = 2, ["job_history"] = 2, ["agent_status"] = 2,
            ["ag_replica_states"] = 1, ["ag_database_replica_states"] = 1,
            ["dag_link_states"] = 1, ["dag_link_database_states"] = 1,
            /* plan_correction tracks query_store across the presets: same per-database enumeration
               shape, same default tier, so an operator backing one off wants the other to follow. */
            ["plan_correction"] = 2,
            ["database_states"] = 1
        },
        ["Balanced"] = new(StringComparer.OrdinalIgnoreCase)
        {
            ["wait_stats"] = 1, ["latch_stats"] = 1, ["spinlock_stats"] = 1,
            ["cpu_scheduler_stats"] = 1, ["plan_cache_stats"] = 5,
            ["query_stats"] = 1, ["procedure_stats"] = 1,
            ["query_store"] = 5, ["query_snapshots"] = 1, ["cpu_utilization"] = 1,
            ["file_io_stats"] = 1, ["memory_stats"] = 1, ["memory_clerks"] = 5,
            ["memory_pressure_events"] = 5,
            /* deadlocks follows its new 5-minute default tier (#1963) - Balanced mirrors the defaults. */
            ["tempdb_stats"] = 1, ["perfmon_stats"] = 1, ["deadlocks"] = 5,
            ["memory_grant_stats"] = 1, ["waiting_tasks"] = 1,
            ["dmv_blocking_snapshot"] = 1,
            ["blocked_process_report"] = 1, ["running_jobs"] = 5,
            ["session_summary_stats"] = 5, ["system_health_events"] = 5,
            ["default_trace_events"] = 5, ["job_history"] = 5, ["agent_status"] = 5,
            ["ag_replica_states"] = 1, ["ag_database_replica_states"] = 1,
            ["dag_link_states"] = 1, ["dag_link_database_states"] = 1,
            ["plan_correction"] = 5,
            ["database_states"] = 1
        },
        ["Low-Impact"] = new(StringComparer.OrdinalIgnoreCase)
        {
            ["wait_stats"] = 5, ["latch_stats"] = 5, ["spinlock_stats"] = 5,
            ["cpu_scheduler_stats"] = 5, ["plan_cache_stats"] = 15,
            ["query_stats"] = 10, ["procedure_stats"] = 10,
            ["query_store"] = 30, ["query_snapshots"] = 5, ["cpu_utilization"] = 5,
            ["file_io_stats"] = 10, ["memory_stats"] = 10, ["memory_clerks"] = 30,
            ["memory_pressure_events"] = 15,
            ["tempdb_stats"] = 5, ["perfmon_stats"] = 5, ["deadlocks"] = 15,
            ["memory_grant_stats"] = 5, ["waiting_tasks"] = 5,
            ["dmv_blocking_snapshot"] = 5,
            ["blocked_process_report"] = 5, ["running_jobs"] = 30,
            ["session_summary_stats"] = 15, ["system_health_events"] = 15,
            ["default_trace_events"] = 15, ["job_history"] = 15, ["agent_status"] = 15,
            ["ag_replica_states"] = 5, ["ag_database_replica_states"] = 5,
            ["dag_link_states"] = 5, ["dag_link_database_states"] = 5,
            ["plan_correction"] = 30,
            ["database_states"] = 5
        }
    };

    private readonly string _schedulePath;
    private readonly ILogger<ScheduleManager>? _logger;
    private readonly object _lock = new();

    private List<CollectorSchedule> _defaultSchedule;
    private Dictionary<string, ServerScheduleOverride> _serverOverrides;

    /// <summary>#10999: the schedule_version of the file the schedules were read from (0 when it has none, and for a v1 file).
    /// Only the load reads it. A save always writes <see cref="CurrentScheduleVersion"/>.</summary>
    private int _loadedScheduleVersion;

    /// <summary>#10999: version 2 is the first that moves a saved server_config of 0 to hourly. A file below it is moved once on
    /// load and saved at this version, and a file already at it is never moved again, so an operator who sets 0 afterwards keeps it.</summary>
    internal const int CurrentScheduleVersion = 2;

    /// <summary>
    /// Per-server runtime state: serverId → (collectorName → lastRunTime).
    /// Kept separate from config because runtime state is not persisted to JSON.
    /// </summary>
    private readonly Dictionary<string, Dictionary<string, DateTime>> _serverRunState = new();

    /// <summary>#4938: what a run time needs to know about each server: the stable id its spread is taken from, the
    /// name a warning shows, and the server's clock (null until a server_properties row has been read, when the run
    /// time reads as UTC). Set by RemoteCollectorService.</summary>
    private readonly Dictionary<string, RunTimeServer> _runTimeServers = new();

    /// <summary>#4938: the ignored run times already warned about, so a bad value logs once, not every cycle.</summary>
    private readonly HashSet<string> _warnedRunTimes = new();

    private sealed record RunTimeServer(int StorageId, string Name, ServerClock? Clock);

    public ScheduleManager(string configDirectory, ILogger<ScheduleManager>? logger = null)
    {
        _schedulePath = Path.Combine(configDirectory, "collection_schedule.json");
        _logger = logger;
        _defaultSchedule = new List<CollectorSchedule>();
        _serverOverrides = new Dictionary<string, ServerScheduleOverride>();

        LoadSchedules();
    }

    // ──────────────────────────────────────────────────────────────────
    //  Default-schedule public API.
    // ──────────────────────────────────────────────────────────────────

    /// <summary>
    /// Updates a collector's schedule settings (default schedule).
    /// </summary>
    public void UpdateSchedule(string collectorName, bool? enabled = null, int? frequencyMinutes = null, int? retentionDays = null,
        string? runAt = null, bool changeRunAt = false)
    {
        lock (_lock)
        {
            var schedule = _defaultSchedule.FirstOrDefault(s =>
                s.Name.Equals(collectorName, StringComparison.OrdinalIgnoreCase));

            if (schedule == null)
            {
                throw new InvalidOperationException($"Collector '{collectorName}' not found");
            }

            /* Refuse before mutating anything, so a bad frequency can't leave a half-applied update. */
            if (frequencyMinutes.HasValue
                && FrequencyError(collectorName, frequencyMinutes.Value) is string frequencyError)
            {
                throw new InvalidOperationException(frequencyError);
            }

            /* #4938: the run time that will stand after this update (the one passed, null clearing it, or the one already
               set) must fit the frequency that will stand, so changing a daily collector to hourly while it has a run
               time is refused with the editor's text instead of leaving a run time that is then ignored. */
            var standingRunAt = changeRunAt ? NormalizeRunAt(runAt) : schedule.RunAt;
            if (RunAtError(collectorName, frequencyMinutes ?? schedule.FrequencyMinutes, standingRunAt) is string runAtError)
            {
                throw new InvalidOperationException(runAtError);
            }

            if (enabled.HasValue)
            {
                schedule.Enabled = enabled.Value;
            }

            if (frequencyMinutes.HasValue)
            {
                schedule.FrequencyMinutes = frequencyMinutes.Value;
            }

            if (retentionDays.HasValue)
            {
                schedule.RetentionDays = retentionDays.Value;
            }

            if (changeRunAt)
            {
                schedule.RunAt = standingRunAt;
            }

            SaveSchedules();

            _logger?.LogInformation("Updated schedule for collector '{Name}': Enabled={Enabled}, Frequency={Frequency}m, Retention={Retention}d",
                collectorName, schedule.Enabled, schedule.FrequencyMinutes, schedule.RetentionDays);
        }
    }

    /// <summary>
    /// #9640: puts the default schedule back to the shipped defaults and saves it (the MCP <c>reset_collector_schedules</c> with no server).
    /// A server's own schedule is not touched. The list is replaced under the lock, the way a load replaces it.
    /// </summary>
    public void ResetDefaultSchedule()
    {
        lock (_lock)
        {
            _defaultSchedule = GetDefaultSchedules();
            SaveSchedules();
            _logger?.LogInformation("Reset the default schedule to the shipped defaults");
        }
    }

    /// <summary>
    /// Detects which preset matches the current default schedule intervals, or returns "Custom".
    /// </summary>
    public string GetActivePreset()
    {
        lock (_lock)
        {
            return DetectPreset(_defaultSchedule);
        }
    }

    // ──────────────────────────────────────────────────────────────────
    //  New per-server API (v2)
    // ──────────────────────────────────────────────────────────────────

    /// <summary>
    /// Returns the default schedule list.
    /// </summary>
    public IReadOnlyList<CollectorSchedule> GetDefaultSchedule()
    {
        lock (_lock)
        {
            return _defaultSchedule.ToList();
        }
    }

    /// <summary>
    /// Returns the schedule for a specific server.
    /// If the server has an override, returns those collectors; otherwise returns a copy of the default.
    /// </summary>
    public IReadOnlyList<CollectorSchedule> GetSchedulesForServer(string serverId)
    {
        lock (_lock)
        {
            if (_serverOverrides.TryGetValue(serverId, out var over))
            {
                return over.Collectors.ToList();
            }

            return CloneScheduleList(_defaultSchedule);
        }
    }

    /// <summary>
    /// Gets collectors that are due to run for a specific server, using per-server run state.
    ///
    /// <para>#3929/#3930: an on-load collector (<c>!IsScheduled</c>, FrequencyMinutes 0) is no longer excluded
    /// here — it becomes due on <see cref="CollectorScheduleDefaults.OnLoadRecaptureMinutes"/> too, the same
    /// substitution Darling's worker makes, so a server tab left open for weeks still re-captures its config
    /// snapshot (#3930) and a trace flag turned off since the last connect eventually clears (#3929) instead of
    /// only on the next reconnect. The tab-open path (<see cref="RemoteCollectorService.RunAllCollectorsForServerAsync"/>)
    /// still runs every on-load collector (the on-connect capture is unchanged), but since #4938 it takes its other
    /// collectors from <see cref="GetCollectorsForTabOpen"/> instead of running them all.</para>
    ///
    /// <para>#4938: a collector with a run time (<see cref="CollectorSchedule.RunAt"/>) is due once a day inside the
    /// 60-minute grace that follows its slot, by <see cref="CollectorRunTime.NextDue"/>, and a daily collector's last
    /// run is the one <see cref="SeedLastRunsForServer"/> read from collection_log at start-up.</para>
    /// </summary>
    public IReadOnlyList<CollectorSchedule> GetDueCollectorsForServer(string serverId)
        => GetDueCollectorsForServer(serverId, DateTime.UtcNow);

    /// <summary>The collectors due at <paramref name="atUtc"/>, with the real clock taken as <paramref name="atUtc"/> too.
    /// See <see cref="GetDueCollectorsForServer(string, DateTime, DateTime)"/>: a run recorded after
    /// <paramref name="atUtc"/> can only be a wall clock that stepped backwards, so it is due now (#4732).</summary>
    public IReadOnlyList<CollectorSchedule> GetDueCollectorsForServer(string serverId, DateTime atUtc)
        => GetDueCollectorsForServer(serverId, atUtc, atUtc);

    /// <summary>The collectors due at <paramref name="atUtc"/>: the same rule as the one-argument overload, evaluated
    /// at the caller's logical cycle time (#4640), where <paramref name="nowUtc"/> is the wall clock when the caller
    /// reads the list. A collector whose recorded run is later than <paramref name="nowUtc"/> is due now (#4732,
    /// <see cref="CollectorCadence.ClampDue"/>): that is a wall clock that stepped backwards since the run was recorded.
    /// A run recorded after <paramref name="atUtc"/> but not after <paramref name="nowUtc"/> happened since the cycle's
    /// time was taken (a tab-open or refresh run, <see cref="RemoteCollectorService.RunAllCollectorsForServerAsync"/>,
    /// that took its turn first) and is not due again (#7269). A run at or before <paramref name="atUtc"/> keeps the
    /// interval rule. The sweep passes the time it got the server's turn, so the window is as long as the wait for that
    /// turn: a wall clock that steps back by less than the wait leaves stamps inside the window, and those read as a
    /// run since the cycle time, not as a step (the collector then waits out the step plus one interval).</summary>
    public IReadOnlyList<CollectorSchedule> GetDueCollectorsForServer(string serverId, DateTime atUtc, DateTime nowUtc)
    {
        lock (_lock)
        {
            var schedules = _serverOverrides.TryGetValue(serverId, out var over)
                ? over.Collectors
                : _defaultSchedule;

            _serverRunState.TryGetValue(serverId, out var runState);

            var due = new List<CollectorSchedule>();
            foreach (var s in schedules)
            {
                if (!s.Enabled)
                    continue;

                if (IsDue(serverId, s, runState, atUtc, nowUtc))
                {
                    due.Add(s);
                }
            }

            return due;
        }
    }

    /// <summary>
    /// #4938: whether one collector is due. A collector with a run time (a valid <c>run_at</c> on an interval of whole
    /// days) asks <see cref="CollectorRunTime.NextDue"/> and is due when the answer is at or before
    /// <paramref name="atUtc"/>: from the day's time to the end of the 60-minute grace, once a day. A never-run
    /// collector, or one that missed its day, waits for the next day's time. Every other collector keeps the interval rule.
    /// </summary>
    private bool IsDue(string serverId, CollectorSchedule s, Dictionary<string, DateTime>? runState, DateTime atUtc, DateTime nowUtc)
    {
        var intervalMinutes = CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(s.FrequencyMinutes);
        DateTime? lastRun = runState != null && runState.TryGetValue(s.Name, out var last) ? last : null;

        if (ResolveRunAtMinute(serverId, s, intervalMinutes) is int runAtMinute)
        {
            var (spreadId, localToUtc, _) = RunTimeBasis(serverId);
            var next = CollectorRunTime.NextDue(atUtc, lastRun, runAtMinute, intervalMinutes, spreadId, localToUtc);

            /* The clock-step check with the room a run-time stamp needs (an interval, the spread, a 25-hour day). */
            return CollectorCadence.ClampDue(next, atUtc, CollectorRunTime.MaxStampAhead(intervalMinutes)) <= atUtc;
        }

        if (lastRun is not { } ran)
        {
            return true; // never run — due immediately
        }

        /* #7269: a run recorded after atUtc but not after nowUtc happened since this cycle's time was taken: a
           tab-open or refresh run (RemoteCollectorService, only the collectors it ran) that took its turn first.
           It is not due again. */
        var interval = TimeSpan.FromMinutes(intervalMinutes);
        if (ran > atUtc && ran <= nowUtc)
        {
            return false;
        }

        /* #4732: otherwise due when lastRun plus the interval has come, decided through the shared clamp. A run
           recorded after nowUtc is what a wall clock that stepped backwards leaves behind for every collector (the
           plain elapsed check would hold each one back for as long as the step); the clamp counts it as due now.
           A run one interval or more before atUtc is due and one less than an interval before is not. */
        return CollectorCadence.ClampDue(ran + interval, atUtc, interval) <= atUtc;
    }

    /// <summary>
    /// #4938: the collector's run time in minutes after midnight on the server's clock, or null when it has none that
    /// applies. A value that is not a 24-hour HH:MM time, or that sits on an interval that is not a whole number of
    /// days, is ignored with one warning that names the collector and the server.
    /// </summary>
    private int? ResolveRunAtMinute(string serverId, CollectorSchedule s, int intervalMinutes)
    {
        if (string.IsNullOrWhiteSpace(s.RunAt))
        {
            return null;
        }

        var serverName = _runTimeServers.TryGetValue(serverId, out var server) ? server.Name : serverId;
        if (!CollectorRunTime.TryParse(s.RunAt, out var minute))
        {
            if (_warnedRunTimes.Add($"{serverId}|{s.Name}|{s.RunAt}|format"))
            {
                _logger?.LogWarning("Collector '{Name}' on server '{Server}' has run_at '{RunAt}'. {Message} The run time is ignored.",
                    s.Name, serverName, s.RunAt, CollectorRunTime.InvalidRunAtMessage);
            }

            return null;
        }

        if (!CollectorRunTime.AllowsRunAt(intervalMinutes))
        {
            if (_warnedRunTimes.Add($"{serverId}|{s.Name}|{s.RunAt}|{intervalMinutes}"))
            {
                _logger?.LogWarning("{Message} The run time {RunAt} on server '{Server}' is ignored.",
                    CollectorRunTime.IntervalRefusalMessage(s.Name, intervalMinutes), s.RunAt, serverName);
            }

            return null;
        }

        return minute;
    }

    /// <summary>
    /// #4938: what a run time on this server is computed from. The spread takes an int id: the stable id Lite stores
    /// for the server (the deterministic hash of its storage name), registered by RemoteCollectorService; before one is
    /// registered, a hash of the connection id. The conversion is the server's clock, or UTC until one is known (the
    /// third value says which). Called with the lock held.
    /// </summary>
    private (int SpreadId, Func<DateTime, DateTime> LocalToUtc, ServerClock? Clock) RunTimeBasis(string serverId)
    {
        _runTimeServers.TryGetValue(serverId, out var server);
        var spreadId = server?.StorageId ?? PerformanceMonitor.Common.ServerIdHelper.GetDeterministicHashCode(serverId);
        Func<DateTime, DateTime> localToUtc = server?.Clock is { } clock ? clock.ToUtc : CollectorRunTime.LocalIsUtc;
        return (spreadId, localToUtc, server?.Clock);
    }

    /// <summary>
    /// #4938: one line per enabled collector that has a valid run time, for the schedule editor, so a collector that
    /// waits for its time shows when. With a <paramref name="serverId"/> a line gives the exact next run, in the server's
    /// clock and in UTC; with none (the default schedule, which every server without a custom schedule uses) it gives the
    /// hour the servers spread across. A server Lite has not collected from yet has no clock or run history, and its
    /// line says so. A collector whose time falls inside today's hour and has not run yet shows as due now.
    /// </summary>
    internal IReadOnlyList<string> DescribeRunTimes(string? serverId, IEnumerable<CollectorSchedule> schedules, DateTime atUtc)
    {
        var lines = new List<string>();
        lock (_lock)
        {
            foreach (var s in schedules)
            {
                if (!s.Enabled
                    || RunAtError(s.Name, s.FrequencyMinutes, s.RunAt) is not null
                    || !CollectorRunTime.TryParse(s.RunAt, out var runAtMinute))
                {
                    continue;
                }

                if (serverId is null)
                {
                    var end = CollectorRunTime.Format((runAtMinute + CollectorRunTime.GraceMinutes) % 1440);
                    lines.Add(string.Create(CultureInfo.InvariantCulture,
                        $"{s.Name}: runs between {CollectorRunTime.Format(runAtMinute)} and {end} on each server's clock, each server at its own minute."));
                    continue;
                }

                if (!_runTimeServers.ContainsKey(serverId))
                {
                    lines.Add($"{s.Name}: the next run shows once Lite has collected from this server.");
                    continue;
                }

                var intervalMinutes = CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(s.FrequencyMinutes);
                _serverRunState.TryGetValue(serverId, out var runState);
                DateTime? lastRun = runState != null && runState.TryGetValue(s.Name, out var last) ? last : null;
                var (spreadId, localToUtc, clock) = RunTimeBasis(serverId);
                var next = CollectorRunTime.NextDue(atUtc, lastRun, runAtMinute, intervalMinutes, spreadId, localToUtc);

                if (next <= atUtc)
                {
                    lines.Add($"{s.Name}: due now, inside today's hour.");
                    continue;
                }

                lines.Add(clock is null
                    ? string.Create(CultureInfo.InvariantCulture,
                        $"{s.Name}: next run {next:yyyy-MM-dd HH:mm} UTC (the server's clock is not known yet, so the run time is read as UTC).")
                    : string.Create(CultureInfo.InvariantCulture,
                        $"{s.Name}: next run {clock.ToServerLocal(next):yyyy-MM-dd HH:mm} server time ({next:yyyy-MM-dd HH:mm} UTC)."));
            }
        }

        return lines;
    }

    /// <summary>One collector's run time on one server: the minutes after midnight on the server's clock, the interval
    /// the run time is judged on (a whole number of days), and whether the collector is enabled.</summary>
    internal readonly record struct RunTimeSetting(string Collector, int RunAtMinute, int IntervalMinutes, bool Enabled);

    /// <summary>
    /// #4938: which of <paramref name="collectors"/> have a run time that applies on one server, read from the schedule
    /// the sweep reads (the server's own schedule when it has one, else the default), through the same check
    /// (<see cref="ResolveRunAtMinute"/>): a value that is not an HH:MM time, or that sits on an interval that is not a
    /// whole number of days, is none. The server is the stable storage id the health reads are keyed by
    /// (<see cref="RemoteCollectorService.GetServerId"/>), looked up in <paramref name="servers"/> the way
    /// <see cref="GetFrequencyForStorageServer"/> does; a server the list no longer holds has none. A disabled collector
    /// is listed, so a reader can tell "no run time" from "disabled".
    /// </summary>
    internal IReadOnlyList<RunTimeSetting> GetRunTimeSettingsForStorageServer(
        ServerManager servers, int storageServerId, IEnumerable<string> collectors)
    {
        var settings = new List<RunTimeSetting>();
        var server = servers.GetAllServers().FirstOrDefault(s =>
            RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(s)) == storageServerId);
        if (server is null)
        {
            return settings;
        }

        lock (_lock)
        {
            foreach (var name in collectors)
            {
                if (GetScheduleForServer(server.Id, name) is not { } schedule)
                {
                    continue;
                }

                var intervalMinutes = CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(schedule.FrequencyMinutes);
                if (ResolveRunAtMinute(server.Id, schedule, intervalMinutes) is int minute)
                {
                    settings.Add(new RunTimeSetting(schedule.Name, minute, intervalMinutes, schedule.Enabled));
                }
            }
        }

        return settings;
    }

    /// <summary>
    /// #4938: tells the scheduler what a run time needs about a server: the stable id the spread is taken from
    /// (<c>RemoteCollectorService.GetServerId</c>, the deterministic hash of the storage name), the name warnings show,
    /// and the server's clock from its newest server_properties row. A null clock reads the run time as UTC until one
    /// arrives; every due check uses the clock set last, so a new clock moves the next slot with no other step.
    /// </summary>
    public void SetServerRunContext(string serverId, int storageServerId, string serverName, ServerClock? clock)
    {
        lock (_lock)
        {
            _runTimeServers[serverId] = new RunTimeServer(storageServerId, serverName, clock);
        }
    }

    /// <summary>
    /// #4938: the collectors the tab-open run starts, in schedule order. An on-load collector (frequency 0) always
    /// runs: that is its connect capture, and a run time moves only its daily re-capture. A collector with a run time
    /// does not run, because its time owns it. A collector that runs once a day or less often and is not due does not
    /// run either, so opening a tab no longer re-runs it. Every other enabled collector runs, as before.
    /// </summary>
    public IReadOnlyList<CollectorSchedule> GetCollectorsForTabOpen(string serverId, DateTime atUtc)
    {
        lock (_lock)
        {
            var schedules = _serverOverrides.TryGetValue(serverId, out var over)
                ? over.Collectors
                : _defaultSchedule;

            _serverRunState.TryGetValue(serverId, out var runState);

            var run = new List<CollectorSchedule>();
            foreach (var s in schedules)
            {
                if (!s.Enabled)
                    continue;

                if (s.IsScheduled)
                {
                    var intervalMinutes = CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(s.FrequencyMinutes);
                    if (ResolveRunAtMinute(serverId, s, intervalMinutes) is not null)
                        continue;

                    if (IsDailyOrLonger(intervalMinutes) && !IsDue(serverId, s, runState, atUtc, atUtc))
                        continue;
                }

                run.Add(s);
            }

            return run;
        }
    }

    private const int DailyIntervalMinutes = 1440;

    /// <summary>
    /// #4938: the one rule for a daily-or-longer collector: an effective interval of a day or more, whole days or not.
    /// The tab-open selection, the start-up read of last runs and a failed attempt all ask it, so a collector one of
    /// them counts is a collector all of them count. It is not <see cref="CollectorRunTime.AllowsRunAt"/>, which is
    /// narrower on purpose: a run time needs a whole number of days, and a 2000-minute collector has none to set.
    /// </summary>
    internal static bool IsDailyOrLonger(int effectiveIntervalMinutes) => effectiveIntervalMinutes >= DailyIntervalMinutes;

    /// <summary>
    /// #4938: how far back a daily-or-longer collector's last run still counts: its interval plus a day. A run older than
    /// that reads as never run, so the collector waits for its next daily slot instead of following a grid of whole
    /// intervals from a run it is already a day late on. The start-up read of last runs
    /// (<see cref="RemoteCollectorService"/>) and get_collection_health (<see cref="Mcp.McpCollectorRunTimes"/>) both apply
    /// it, each collector against its own interval, so the two name the same next run.
    /// </summary>
    internal static TimeSpan LastRunFloor(int effectiveIntervalMinutes) =>
        TimeSpan.FromMinutes(effectiveIntervalMinutes) + TimeSpan.FromDays(1);

    /// <summary>The last run when it is inside <see cref="LastRunFloor"/>, else null: never run.</summary>
    internal static DateTime? LastRunWithinFloor(DateTime? lastRunUtc, DateTime nowUtc, int effectiveIntervalMinutes)
    {
        if (lastRunUtc is null)
        {
            return null;
        }

        return lastRunUtc.Value >= nowUtc - LastRunFloor(effectiveIntervalMinutes) ? lastRunUtc : null;
    }

    /// <summary>
    /// #4938: the enabled collectors whose effective interval is a day or more (the on-load ones recur daily), with
    /// that interval. These are the ones whose last run is read from collection_log at start-up.
    /// </summary>
    public IReadOnlyDictionary<string, int> GetDailyCollectorIntervalsForServer(string serverId)
    {
        lock (_lock)
        {
            var schedules = _serverOverrides.TryGetValue(serverId, out var over)
                ? over.Collectors
                : _defaultSchedule;

            var daily = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
            foreach (var s in schedules.Where(s => s.Enabled))
            {
                var intervalMinutes = CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(s.FrequencyMinutes);
                if (IsDailyOrLonger(intervalMinutes))
                {
                    daily[s.Name] = intervalMinutes;
                }
            }

            return daily;
        }
    }

    /// <summary>
    /// #4938: fills in the last run of collectors from the local collection_log at start-up. The run state lives in
    /// memory, so without this every collector is "never run, due now" after a launch. A run already on record
    /// stays when it is the later of the two.
    /// </summary>
    public void SeedLastRunsForServer(string serverId, IReadOnlyDictionary<string, DateTime> lastRuns)
    {
        lock (_lock)
        {
            if (!_serverRunState.TryGetValue(serverId, out var runState))
            {
                runState = new Dictionary<string, DateTime>(StringComparer.OrdinalIgnoreCase);
                _serverRunState[serverId] = runState;
            }

            foreach (var (name, ran) in lastRuns)
            {
                if (!runState.TryGetValue(name, out var existing) || existing < ran)
                {
                    runState[name] = ran;
                }
            }
        }
    }

    /// <summary>
    /// #10999: server_config is scheduled hourly in Lite's default row but is still re-collected by the server tab's manual
    /// Refresh, as it was while it was on-load only. Without this it would leave the Refresh set, and a setting someone just
    /// changed would take up to an hour to show.
    /// </summary>
    private const string RefreshedWhileScheduledCollector = "server_config";

    /// <summary>
    /// Gets the collectors the server tab's manual Refresh re-runs: the enabled on-load only collectors, plus server_config
    /// while enabled even though it is now scheduled hourly (#10999). A disabled collector stays out. The tab-open sweep reads
    /// <see cref="GetCollectorsForTabOpen"/> instead, which already runs every enabled non-daily scheduled collector, so
    /// server_config is not run twice there.
    /// </summary>
    public IReadOnlyList<CollectorSchedule> GetOnLoadCollectorsForServer(string serverId)
    {
        lock (_lock)
        {
            var schedules = _serverOverrides.TryGetValue(serverId, out var over)
                ? over.Collectors
                : _defaultSchedule;

            return schedules.Where(s => s.Enabled
                && (!s.IsScheduled || s.Name.Equals(RefreshedWhileScheduledCollector, StringComparison.OrdinalIgnoreCase))).ToList();
        }
    }

    /// <summary>
    /// Gets a specific collector schedule by name for a server.
    /// </summary>
    public CollectorSchedule? GetScheduleForServer(string serverId, string collectorName)
    {
        lock (_lock)
        {
            var schedules = _serverOverrides.TryGetValue(serverId, out var over)
                ? over.Collectors
                : _defaultSchedule;

            return schedules.FirstOrDefault(s =>
                s.Name.Equals(collectorName, StringComparison.OrdinalIgnoreCase));
        }
    }

    /// <summary>
    /// A server's EFFECTIVE cadence for one collector, keyed the way the analysis pipeline and the alert read
    /// adapter key servers — the deterministic storage-name hash — where this class keys them by connection
    /// GUID. Null for a server the list no longer holds or a collector the schedule does not know, which
    /// every caller reads as "use the shipped default". #3896's analysis lookback and the alert adapter's
    /// snapshot-freshness bounds (#1812/#1839) both resolve through here.
    /// </summary>
    public int? GetFrequencyForStorageServer(ServerManager servers, int serverId, string collectorName)
    {
        var server = servers.GetAllServers().FirstOrDefault(s =>
            RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(s)) == serverId);
        return server is null ? null : GetScheduleForServer(server.Id, collectorName)?.FrequencyMinutes;
    }

    /// <summary>
    /// #7684 item 1: whether a collector is switched on for one server, keyed by the storage id like
    /// <see cref="GetFrequencyForStorageServer"/>. Null for a server the list no longer holds or a collector the schedule does
    /// not know, which the caller reads as "cannot tell".
    /// </summary>
    internal bool? IsCollectorEnabledForStorageServer(ServerManager servers, int serverId, string collectorName)
    {
        var server = servers.GetAllServers().FirstOrDefault(s =>
            RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(s)) == serverId);
        return server is null ? null : GetScheduleForServer(server.Id, collectorName)?.Enabled;
    }

    /// <summary>
    /// Records a collector run for a specific server.
    /// </summary>
    public void MarkCollectorRunForServer(string serverId, string collectorName, DateTime runTime)
    {
        lock (_lock)
        {
            if (!_serverRunState.TryGetValue(serverId, out var runState))
            {
                runState = new Dictionary<string, DateTime>(StringComparer.OrdinalIgnoreCase);
                _serverRunState[serverId] = runState;
            }

            runState[collectorName] = runTime;

            _logger?.LogDebug("Marked collector '{Name}' as run for server {ServerId} at {Time}",
                collectorName, serverId, runTime);
        }
    }

    /// <summary>
    /// #9270: a <c>database_config</c> capture that holds a database in a transitional state (RESTORING, RECOVERING or RECOVERY_PENDING)
    /// holds that database's engine defaults, and the collector's next capture is a day away. With <paramref name="recaptureDue"/> true
    /// (<see cref="TransitionalDatabaseRuns.RecaptureIsDue"/> over the stored captures, which hold the count of repeats, so nothing is kept here)
    /// the collector is made due again in <see cref="CollectorScheduleDefaults.TransitionalRecaptureMinutes"/> minutes (its last run is
    /// recorded as that much of an interval ago). A collector with a run time keeps its time of day, and one that is switched off or not
    /// listed is left alone. Returns whether the collector was made due early.
    /// </summary>
    public bool ScheduleTransitionalRecaptureForServer(string serverId, string collectorName, bool recaptureDue, DateTime nowUtc)
    {
        if (!recaptureDue)
        {
            return false;
        }

        lock (_lock)
        {
            var schedules = _serverOverrides.TryGetValue(serverId, out var over)
                ? over.Collectors
                : _defaultSchedule;
            var schedule = schedules.FirstOrDefault(s => s.Name.Equals(collectorName, StringComparison.OrdinalIgnoreCase));
            if (schedule is null || !schedule.Enabled)
            {
                return false;
            }

            var intervalMinutes = CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(schedule.FrequencyMinutes);
            if (intervalMinutes <= CollectorScheduleDefaults.TransitionalRecaptureMinutes
                || ResolveRunAtMinute(serverId, schedule, intervalMinutes) is not null)
            {
                return false;
            }

            if (!_serverRunState.TryGetValue(serverId, out var runState))
            {
                runState = new Dictionary<string, DateTime>(StringComparer.OrdinalIgnoreCase);
                _serverRunState[serverId] = runState;
            }

            runState[collectorName] = nowUtc.AddMinutes(CollectorScheduleDefaults.TransitionalRecaptureMinutes - intervalMinutes);
            return true;
        }
    }

    /// <summary>The on-load collectors whose rows describe the instance's build and settings, and so go stale across a restart (#10166).</summary>
    private static readonly string[] s_instanceSnapshotCollectors = ["server_properties", "server_config", "trace_flags"];

    /// <summary>
    /// #10166: a restart that no collector run fails on leaves the on-load snapshots of the instance (build, CU, cores, memory, settings,
    /// trace flags) as the last capture until their daily recapture. Called when a run saw the instance's identity move
    /// (<see cref="ServerEpoch.IdentityChangesMeasurement"/>, never set on the first sight of a server, where the connect capture has just
    /// run them), it makes the three due on the next sweep (each one's last run is recorded as a full interval ago). A collector whose
    /// frequency is above 0 is on an operator's fixed schedule and keeps it, and so does one with a run time or one that is switched off
    /// or not listed. Returns how many it made due.
    /// </summary>
    public int ScheduleInstanceSnapshotsAfterRestartForServer(string serverId, DateTime nowUtc)
    {
        lock (_lock)
        {
            var schedules = _serverOverrides.TryGetValue(serverId, out var over)
                ? over.Collectors
                : _defaultSchedule;

            if (!_serverRunState.TryGetValue(serverId, out var runState))
            {
                runState = new Dictionary<string, DateTime>(StringComparer.OrdinalIgnoreCase);
                _serverRunState[serverId] = runState;
            }

            var shipped = GetDefaultSchedules().ToDictionary(d => d.Name, d => d.FrequencyMinutes, StringComparer.OrdinalIgnoreCase);
            var made = 0;
            foreach (var name in s_instanceSnapshotCollectors)
            {
                var schedule = schedules.FirstOrDefault(s => s.Name.Equals(name, StringComparison.OrdinalIgnoreCase));
                /* #10999: server_config ships hourly in Lite's own default row (Darling's shared catalog entry stays at 0), so a
                   collector at 0 or at Lite's shipped frequency is on an unset schedule. */
                if (schedule is null || !schedule.Enabled || (schedule.FrequencyMinutes != 0 && schedule.FrequencyMinutes != shipped[name]))
                {
                    continue;
                }

                var intervalMinutes = CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(schedule.FrequencyMinutes);
                if (ResolveRunAtMinute(serverId, schedule, intervalMinutes) is not null)
                {
                    continue;
                }

                runState[name] = nowUtc.AddMinutes(-intervalMinutes);
                made++;
            }

            return made;
        }
    }

    /// <summary>
    /// #4938: records an attempt that did not succeed (an error, a denied permission, a declined sign-in, a lock yield)
    /// as the run of a daily-or-longer collector (an effective interval of a day or more, whole days or not, by
    /// <see cref="IsDailyOrLonger"/>: the rule the start-up read uses), with or without a run time. The attempt wrote its
    /// collection_log row, and the start-up read counts every row as the last run whatever its status, so the session
    /// counts it too: a collector that keeps failing runs once, not on every sweep, and is due again an interval after
    /// the attempt (with a run time, inside the 60-minute hour that follows its next time). A collector that runs more
    /// often than that, one the schedule does not list, and one that is switched off are left alone: they stay due on
    /// the next sweep, as before.
    /// </summary>
    public void MarkCollectorAttemptForServer(string serverId, string collectorName, DateTime attemptTime)
    {
        lock (_lock)
        {
            var schedules = _serverOverrides.TryGetValue(serverId, out var over)
                ? over.Collectors
                : _defaultSchedule;

            var schedule = schedules.FirstOrDefault(s =>
                s.Name.Equals(collectorName, StringComparison.OrdinalIgnoreCase));
            if (schedule is null
                || !schedule.Enabled
                || !IsDailyOrLonger(CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(schedule.FrequencyMinutes)))
            {
                return;
            }

            if (!_serverRunState.TryGetValue(serverId, out var runState))
            {
                runState = new Dictionary<string, DateTime>(StringComparer.OrdinalIgnoreCase);
                _serverRunState[serverId] = runState;
            }

            runState[collectorName] = attemptTime;

            _logger?.LogDebug("Marked collector '{Name}' as attempted for server {ServerId} at {Time}; the attempt ends its period's run",
                collectorName, serverId, attemptTime);
        }
    }

    /// <summary>
    /// Creates or updates a per-server schedule override.
    /// </summary>
    public void SetScheduleForServer(string serverId, List<CollectorSchedule> schedules)
    {
        lock (_lock)
        {
            foreach (var schedule in schedules)
            {
                if (FrequencyError(schedule.Name, schedule.FrequencyMinutes) is string frequencyError)
                {
                    throw new InvalidOperationException(frequencyError);
                }

                /* #4938: a blank run time is none; it is stored as null, so the file carries run_at only where one is set. */
                schedule.RunAt = NormalizeRunAt(schedule.RunAt);
                if (RunAtError(schedule.Name, schedule.FrequencyMinutes, schedule.RunAt) is string runAtError)
                {
                    throw new InvalidOperationException(runAtError);
                }
            }

            _serverOverrides[serverId] = new ServerScheduleOverride { Collectors = schedules };
            SaveSchedules();

            _logger?.LogInformation("Set schedule override for server {ServerId} ({Count} collectors)",
                serverId, schedules.Count);
        }
    }

    /// <summary>
    /// Removes a server's schedule override, reverting it to the default.
    /// </summary>
    public void RemoveServerOverride(string serverId)
    {
        lock (_lock)
        {
            if (_serverOverrides.Remove(serverId))
            {
                SaveSchedules();
                _logger?.LogInformation("Removed schedule override for server {ServerId}", serverId);
            }
        }
    }

    /// <summary>
    /// Returns true if the server has a custom schedule override.
    /// </summary>
    public bool HasServerOverride(string serverId)
    {
        lock (_lock)
        {
            return _serverOverrides.ContainsKey(serverId);
        }
    }

    /// <summary>One Settings > Collector Schedules row: what the server's schedule matches, whose schedule it is, and
    /// why the match is "Custom" when it is.</summary>
    internal sealed record ServerScheduleSummary(string Preset, string Status, string PresetDetail);

    /// <summary>Status text for a server that follows the default schedule.</summary>
    internal const string StatusUsesDefault = "Uses default";

    /// <summary>Status text for a server with its own schedule.</summary>
    internal const string StatusOwnSchedule = "Own schedule";

    /// <summary>
    /// The Preset, Status and Preset tooltip of one Settings row, all read from the one schedule list the server runs
    /// on (its own, or the default). Preset says which preset's intervals that list matches; Status says whose list it
    /// is. They are different questions, so "Custom" next to "Uses default" is a true pair: the default schedule has
    /// been edited, or kept an interval an older version shipped (deadlocks was 1 minute before #1963 made it 5).
    /// The tooltip names the intervals that differ, so the reader can see why.
    /// </summary>
    internal ServerScheduleSummary GetServerScheduleSummary(string serverId)
    {
        lock (_lock)
        {
            var hasOverride = _serverOverrides.TryGetValue(serverId, out var over);
            var schedules = hasOverride ? over!.Collectors : _defaultSchedule;
            return new ServerScheduleSummary(
                DetectPreset(schedules),
                hasOverride ? StatusOwnSchedule : StatusUsesDefault,
                DescribePresetMatch(schedules));
        }
    }

    /// <summary>
    /// One sentence on how a schedule list relates to the presets: that it matches one, or which preset is closest and
    /// which collector intervals differ from it (first five).
    /// </summary>
    internal static string DescribePresetMatch(List<CollectorSchedule> schedules)
    {
        var matched = DetectPreset(schedules);
        if (matched == PresetOff)
        {
            /* #9569: Off has no interval table, so "every interval matches the Off preset" would say nothing true. */
            return "Every collector is off.";
        }

        if (matched != "Custom")
        {
            return $"Every collector interval matches the {matched} preset.";
        }

        string? closest = null;
        List<string>? closestDiffs = null;
        foreach (var (presetName, intervals) in s_presets)
        {
            var diffs = new List<string>();
            foreach (var (collector, freq) in intervals)
            {
                var schedule = schedules.FirstOrDefault(s =>
                    s.Name.Equals(collector, StringComparison.OrdinalIgnoreCase));
                if (schedule != null && schedule.FrequencyMinutes != freq)
                {
                    diffs.Add($"{collector} {schedule.FrequencyMinutes}m ({presetName} {freq}m)");
                }
            }
            if (closestDiffs == null || diffs.Count < closestDiffs.Count)
            {
                closest = presetName;
                closestDiffs = diffs;
            }
        }

        var shown = string.Join(", ", closestDiffs!.Take(5));
        var more = closestDiffs!.Count > 5 ? $" and {closestDiffs.Count - 5} more" : "";
        return $"Custom: no preset matches. Closest is {closest}; these intervals differ: {shown}{more}.";
    }

    // ──────────────────────────────────────────────────────────────────
    //  Persistence
    // ──────────────────────────────────────────────────────────────────

    /// <summary>
    /// Saves schedules to the JSON config file (v2 format).
    /// </summary>
    public void SaveSchedules()
    {
        lock (_lock)
        {
            try
            {
                var config = new ScheduleConfigV2
                {
                    Version = 2,
                    ScheduleVersion = CurrentScheduleVersion,
                    DefaultSchedule = _defaultSchedule,
                    ServerOverrides = _serverOverrides
                };
                string json = JsonSerializer.Serialize(config, s_jsonOptions);
                File.WriteAllText(_schedulePath, json);
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "Failed to save collection_schedule.json");
                throw;
            }
        }
    }

    /// <summary>
    /// Loads schedules from the JSON config file, handling v1→v2 migration.
    /// </summary>
    private void LoadSchedules()
    {
        if (!File.Exists(_schedulePath))
        {
            _logger?.LogInformation("Schedule file not found, using defaults");
            _defaultSchedule = GetDefaultSchedules();
            _serverOverrides = new Dictionary<string, ServerScheduleOverride>();
            SaveSchedules();
            return;
        }

        try
        {
            string json = File.ReadAllText(_schedulePath);

            if (TryLoadV2(json))
            {
                /* Create backup of valid config */
                try { File.Copy(_schedulePath, _schedulePath + ".bak", overwrite: true); }
                catch { /* best effort */ }

                /* #10999: the file is backed up as it was read, then moved once and stamped with the schedule version. */
                if (_loadedScheduleVersion < CurrentScheduleVersion)
                {
                    ApplyScheduleVersionMoves();
                    SaveMovedSchedules();
                }

                _logger?.LogInformation(
                    "Loaded v2 schedule config: {DefaultCount} default collectors, {OverrideCount} server override(s)",
                    _defaultSchedule.Count, _serverOverrides.Count);
            }
            else
            {
                /* v1 format — migrate */
                var v1Config = JsonSerializer.Deserialize<ScheduleConfigV1>(json);
                _defaultSchedule = v1Config?.Collectors ?? GetDefaultSchedules();
                _serverOverrides = new Dictionary<string, ServerScheduleOverride>();

                /* Backup the v1 file before overwriting */
                try { File.Copy(_schedulePath, _schedulePath + ".v1.bak", overwrite: true); }
                catch { /* best effort */ }

                /* #10999: a v1 file has no schedule version, so it is moved before the save stamps it. */
                ApplyScheduleVersionMoves();
                SaveSchedules();

                _logger?.LogInformation(
                    "Migrated v1 schedule config to v2: {Count} collectors moved to default_schedule",
                    _defaultSchedule.Count);
            }

            MergeNewDefaults();
            SanitizeDeltaFrequencies();
        }
        catch (Exception ex)
        {
            /* #9772: the file exists and could not be read as a schedule config. The user's copy is kept before anything can
               write collection_schedule.json: the next save writes the schedules Lite is running on over it, and a fresh start
               with no usable backup runs on the default schedules. collection_schedule.json itself is never written here (not
               by the load, and not by the delta-cadence clamp on a restored backup), so a file the user can still fix by hand
               is not replaced by the defaults. A successful read that upgrades a v1 file is not a rejected read and is saved
               in the try block above. */
            var keptCopy = RejectedConfigCopy.Keep(_schedulePath);

            _defaultSchedule = GetDefaultSchedules();
            _serverOverrides = new Dictionary<string, ServerScheduleOverride>();
            var runningOn = "the default schedules (there is no collection_schedule.json.bak)";
            var bakPath = _schedulePath + ".bak";
            if (File.Exists(bakPath))
            {
                try
                {
                    string bakJson = File.ReadAllText(bakPath);
                    if (TryLoadV2(bakJson))
                    {
                        runningOn = $"the {_defaultSchedule.Count} default collectors and {_serverOverrides.Count} server override(s) in collection_schedule.json.bak";
                    }
                    else
                    {
                        var bakConfig = JsonSerializer.Deserialize<ScheduleConfigV1>(bakJson);
                        _defaultSchedule = bakConfig?.Collectors ?? GetDefaultSchedules();
                        _serverOverrides = new Dictionary<string, ServerScheduleOverride>();
                        runningOn = $"the {_defaultSchedule.Count} collectors in collection_schedule.json.bak (v1 format)";
                    }

                    /* #10999: the backup is moved in memory only. collection_schedule.json is not written here, and the file's own
                       schedule version stays as it was until the next save, so a bak with no version is not stamped unmoved. */
                    ApplyScheduleVersionMoves();
                    SanitizeDeltaFrequencies(save: false);
                }
                catch (Exception bakEx)
                {
                    _defaultSchedule = GetDefaultSchedules();
                    _serverOverrides = new Dictionary<string, ServerScheduleOverride>();
                    runningOn = $"the default schedules (collection_schedule.json.bak could not be read either: {bakEx.GetType().Name})";
                }
            }

            _logger?.LogWarning(
                "Lite could not read {File}: {Error} (JSON path {JsonPath}). Lite is running on {RunningOn}. The rejected file is kept as {KeptCopy}, and collection_schedule.json is left as it is until the next save.",
                _schedulePath, $"{ex.GetType().Name}: {ex.Message}", (ex as JsonException)?.Path ?? "none", runningOn, keptCopy);
        }
    }

    /// <summary>
    /// Attempts to load JSON as v2 format. Returns true if successful.
    /// </summary>
    private bool TryLoadV2(string json)
    {
        using var doc = JsonDocument.Parse(json);
        if (!doc.RootElement.TryGetProperty("version", out var versionProp) || versionProp.GetInt32() < 2)
            return false;

        var config = JsonSerializer.Deserialize<ScheduleConfigV2>(json);
        if (config == null)
            return false;

        _defaultSchedule = config.DefaultSchedule ?? GetDefaultSchedules();
        _serverOverrides = config.ServerOverrides ?? new Dictionary<string, ServerScheduleOverride>();
        _loadedScheduleVersion = config.ScheduleVersion;
        return true;
    }

    /// <summary>
    /// #10999: moves a saved default that the shipped defaults have since changed, once, for a file below
    /// <see cref="CurrentScheduleVersion"/>. server_config shipped on-load only (frequency 0), and an existing install kept
    /// that 0 because nothing moves a saved default to a new one, so a setting changed outside the monitor took up to a
    /// day to show. A server_config at exactly 0 becomes 60, in the default schedule and in every server override.
    /// Enabled, any other frequency (an operator's 15 or 1440) and every other collector stay as they are. The caller saves.
    /// </summary>
    private void ApplyScheduleVersionMoves()
    {
        if (_loadedScheduleVersion >= CurrentScheduleVersion)
            return;

        MoveServerConfigToHourly("the default schedule", _defaultSchedule);
        foreach (var (serverId, serverOverride) in _serverOverrides)
            MoveServerConfigToHourly($"the override for server {serverId}", serverOverride?.Collectors);

        /* The moves are done: a later save in this load, or in the bak fallback, must not run them again. */
        _loadedScheduleVersion = CurrentScheduleVersion;
    }

    /// <summary>
    /// #10999: saves the file after the one-time move, on its own. A read-only file or a full disk is not a rejected read: the
    /// load keeps the moved schedule (and every per-server override) in memory instead of falling to the #9772 catch. The file is
    /// left as it was, still below <see cref="CurrentScheduleVersion"/>, so the next load moves it and tries the save again.
    /// </summary>
    private void SaveMovedSchedules()
    {
        try
        {
            SaveSchedules();
        }
        catch (Exception ex)
        {
            _logger?.LogWarning(ex,
                "Could not save collection_schedule.json after the schedule version move (#10999). The moved schedule is used for this run, and the move is tried again on the next load.");
        }
    }

    private void MoveServerConfigToHourly(string where, List<CollectorSchedule>? collectors)
    {
        const string collector = "server_config";
        const int hourly = 60;
        const string oldStockDescription = "Server configuration (on-load only)";
        var row = collectors?.FirstOrDefault(c => string.Equals(c.Name, collector, StringComparison.OrdinalIgnoreCase));
        if (row == null || row.FrequencyMinutes != 0)
            return;

        /* A row at 0 with a valid run time is a daily run at that time. At 60 the run time would be ignored (an hourly interval takes
           none) and UpdateSchedule would refuse every edit that keeps it, so such a row stays as the operator set it. */
        if (!string.IsNullOrWhiteSpace(row.RunAt) && RunAtError(collector, row.FrequencyMinutes, row.RunAt) is null)
            return;

        row.FrequencyMinutes = hourly;
        /* Only the old stock text moves to the new one. An operator's own description stays. */
        if (string.Equals(row.Description, oldStockDescription, StringComparison.Ordinal))
            row.Description = "Server configuration (at connect and hourly)";
        _logger?.LogInformation(
            "Moved collector '{Name}' in {Where} from {Old} to {New} minutes (schedule version {Version}, #10999)",
            collector, where, 0, hourly, CurrentScheduleVersion);
    }

    /// <summary>
    /// Merges any new default collectors into the default schedule and all server overrides.
    /// Also removes obsolete collectors that no longer have a dispatch case.
    /// </summary>
    private void MergeNewDefaults()
    {
        var defaults = GetDefaultSchedules();
        var defaultNames = new HashSet<string>(defaults.Select(s => s.Name), StringComparer.OrdinalIgnoreCase);
        var changed = false;

        /* Merge into default schedule */
        changed |= MergeIntoList(_defaultSchedule, defaults, defaultNames);

        /* Merge into each server override */
        foreach (var over in _serverOverrides.Values)
        {
            changed |= MergeIntoList(over.Collectors, defaults, defaultNames);
        }

        if (changed)
        {
            SaveSchedules();
        }
    }

    /// <summary>
    /// Merges new defaults into a collector list. Removes obsolete, adds missing.
    /// Returns true if any changes were made.
    /// </summary>
    private bool MergeIntoList(List<CollectorSchedule> list, List<CollectorSchedule> defaults, HashSet<string> defaultNames)
    {
        var loadedNames = new HashSet<string>(list.Select(s => s.Name), StringComparer.OrdinalIgnoreCase);
        var changed = false;

        /* Remove obsolete collectors */
        var removed = list.RemoveAll(s => !defaultNames.Contains(s.Name));
        if (removed > 0)
        {
            _logger?.LogInformation("Removed {Count} obsolete collector(s) from schedule", removed);
            changed = true;
        }

        /* Add missing collectors */
        foreach (var defaultSchedule in defaults)
        {
            if (!loadedNames.Contains(defaultSchedule.Name))
            {
                list.Add(CloneSchedule(defaultSchedule));
                _logger?.LogInformation("Added missing collector '{Name}' from defaults", defaultSchedule.Name);
                changed = true;
            }
        }

        return changed;
    }

    // ──────────────────────────────────────────────────────────────────
    //  Helpers
    // ──────────────────────────────────────────────────────────────────

    /// <summary>
    /// Why a frequency can't be honored for this collector, or null when it can (#3532). Negative is
    /// nonsense on any collector (0 = on-load only), and a delta-family collector past
    /// <see cref="CollectorDeltaCalculator.MaxDeltaFrequencyMinutes"/> would exceed the shared delta gap
    /// policy every cycle and record permanent zeros. The editor shows this message before saving; the
    /// write APIs throw it as a backstop.
    /// </summary>
    internal static string? FrequencyError(string collectorName, int frequencyMinutes)
    {
        if (frequencyMinutes < 0)
        {
            return $"'{collectorName}': frequency (minutes) can't be negative. Use 0 to collect once on server load.";
        }

        return CollectorDeltaCalculator.DeltaFrequencyError(collectorName, frequencyMinutes);
    }

    /// <summary>
    /// #11263: why a Look back can't be honored, or null when it can. The editor's column is named Look back (days)
    /// and deletes nothing, so the refusal names Look back. A Look back under a day
    /// is refused. The editor shows this message before saving.
    /// </summary>
    internal static string? LookBackError(string collectorName, int lookBackDays)
    {
        return lookBackDays < 1
            ? $"'{collectorName}': Look back (days) must be at least 1."
            : null;
    }

    /// <summary>The note the editor shows beside the run time: Lite collects only while it is open (#4938).</summary>
    internal const string RunAtLiteClosedNote =
        "Lite collects only while it is open. If Lite is closed at this time, that day's run is skipped.";

    /// <summary>
    /// #4938: why a run time can't be honored for this collector, or null when it can. A blank run time is none, and
    /// always fine. Otherwise it must be a 24-hour HH:MM time, and the collector must run once a day or less often:
    /// judged on the effective interval, so an on-load collector's daily re-run counts and an hourly collector is
    /// refused. The texts are the shared ones (<see cref="CollectorRunTime"/>), so the editors and the CLI agree. The
    /// editor shows this message before saving; the write APIs throw it as a backstop.
    /// </summary>
    internal static string? RunAtError(string collectorName, int frequencyMinutes, string? runAt)
    {
        if (string.IsNullOrWhiteSpace(runAt))
        {
            return null;
        }

        if (!CollectorRunTime.TryParse(runAt, out _))
        {
            return CollectorRunTime.InvalidRunAtMessage;
        }

        var intervalMinutes = CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(frequencyMinutes);
        return CollectorRunTime.AllowsRunAt(intervalMinutes)
            ? null
            : CollectorRunTime.IntervalRefusalMessage(collectorName, intervalMinutes);
    }

    /// <summary>#4938: a blank run time is none (null); anything else loses its surrounding spaces.</summary>
    internal static string? NormalizeRunAt(string? runAt) => string.IsNullOrWhiteSpace(runAt) ? null : runAt.Trim();

    /// <summary>
    /// Clamps any loaded delta-family frequency above the gap-policy cap back to the cap (#3532) — the
    /// write APIs refuse such a cadence, but a hand-edited or pre-fix collection_schedule.json can still
    /// carry one, and honoring it would fabricate permanent quiet (every cycle past the gap policy
    /// re-baselines and stores a zero delta). Load-time has no user to bounce the value back to, so it
    /// clamps and logs instead of refusing. Saves when anything changed and <paramref name="save"/> is set; the load of a
    /// rejected file clamps the backup in memory without saving, so the user's file is not written (#9772).
    /// </summary>
    private void SanitizeDeltaFrequencies(bool save = true)
    {
        var changed = false;

        var lists = new List<List<CollectorSchedule>> { _defaultSchedule };
        foreach (var over in _serverOverrides.Values)
        {
            lists.Add(over.Collectors);
        }

        foreach (var list in lists)
        {
            foreach (var schedule in list)
            {
                if (schedule.FrequencyMinutes > CollectorDeltaCalculator.MaxDeltaFrequencyMinutes
                    && CollectorDeltaCalculator.IsDeltaFamily(schedule.Name))
                {
                    _logger?.LogWarning(
                        "Collector '{Name}' was scheduled every {Bad}m, above the {Max}m cap for delta collectors — past the {Policy}s delta gap policy every reading would be discarded and recorded as zero. Clamped to {Max}m.",
                        schedule.Name, schedule.FrequencyMinutes, CollectorDeltaCalculator.MaxDeltaFrequencyMinutes,
                        CollectorDeltaCalculator.DefaultMaxGapSeconds, CollectorDeltaCalculator.MaxDeltaFrequencyMinutes);
                    schedule.FrequencyMinutes = CollectorDeltaCalculator.MaxDeltaFrequencyMinutes;
                    changed = true;
                }
            }
        }

        if (changed && save)
        {
            SaveSchedules();
        }
    }

    /// <summary>The preset that turns every collector in scope off (#9569). Not a key of <c>s_presets</c>.</summary>
    internal const string PresetOff = "Off";

    /// <summary>True when the list has at least one row and every row is off (#9569).</summary>
    private static bool AllCollectorsOff(List<CollectorSchedule> schedules) =>
        schedules.Count > 0 && schedules.All(s => !s.Enabled);

    /// <summary>
    /// Detects which preset matches a list of collector schedules, or "Custom". This is the single
    /// source of preset logic; <see cref="ApplyPreset"/> and the collector-schedule editor window both
    /// call these static methods rather than keeping a second preset table, so the two cannot drift.
    /// "Off" (every row off, at least one row) is checked first, so the combo can pick a named preset
    /// again and raise SelectionChanged (#9569). An empty list is never Off.
    /// </summary>
    internal static string DetectPreset(List<CollectorSchedule> schedules)
    {
        if (AllCollectorsOff(schedules))
        {
            return PresetOff;
        }

        foreach (var (presetName, intervals) in s_presets)
        {
            bool matches = true;
            foreach (var (collector, freq) in intervals)
            {
                var schedule = schedules.FirstOrDefault(s =>
                    s.Name.Equals(collector, StringComparison.OrdinalIgnoreCase));
                if (schedule != null && schedule.FrequencyMinutes != freq)
                {
                    matches = false;
                    break;
                }
            }
            if (matches) return presetName;
        }
        return "Custom";
    }

    /// <summary>
    /// Applies a preset to a schedule list in place. "Off" clears Enabled on every row and touches nothing
    /// else (#9569). A named preset sets the intervals, and when every row was off also returns each row to its
    /// collector's shipped default (so the opt-in long_query_completions stays off, and a collector turned off on
    /// purpose among running ones stays off). A row with no shipped default is left as it is. Retention is never
    /// changed. An unknown preset name is a no-op. Shared with the editor window so the preset table
    /// lives exactly once.
    /// </summary>
    internal static void ApplyPreset(List<CollectorSchedule> schedules, string presetName)
    {
        if (string.Equals(presetName, PresetOff, StringComparison.OrdinalIgnoreCase))
        {
            foreach (var schedule in schedules)
            {
                schedule.Enabled = false;
            }
            return;
        }

        if (!s_presets.TryGetValue(presetName, out var intervals))
        {
            return;
        }

        if (AllCollectorsOff(schedules))
        {
            var shipped = GetDefaultSchedules().ToDictionary(d => d.Name, d => d.Enabled, StringComparer.OrdinalIgnoreCase);
            foreach (var schedule in schedules)
            {
                if (shipped.TryGetValue(schedule.Name, out var shippedEnabled))
                {
                    schedule.Enabled = shippedEnabled;
                }
            }
        }

        foreach (var (collector, freq) in intervals)
        {
            var schedule = schedules.FirstOrDefault(s =>
                s.Name.Equals(collector, StringComparison.OrdinalIgnoreCase));
            if (schedule != null)
            {
                schedule.FrequencyMinutes = freq;
            }
        }
    }

    /// <summary>
    /// Deep-clones a schedule list (for creating overrides from defaults).
    /// </summary>
    private static List<CollectorSchedule> CloneScheduleList(List<CollectorSchedule> source)
    {
        return source.Select(CloneSchedule).ToList();
    }

    /// <summary>
    /// Deep-clones a single CollectorSchedule (config properties only, not runtime state).
    /// </summary>
    private static CollectorSchedule CloneSchedule(CollectorSchedule s)
    {
        return new CollectorSchedule
        {
            Name = s.Name,
            Enabled = s.Enabled,
            FrequencyMinutes = s.FrequencyMinutes,
            RetentionDays = s.RetentionDays,
            Description = s.Description,
            RunAt = s.RunAt
        };
    }

    /// <summary>
    /// Gets the default collector schedules. Internal so the identity-pin test can assert this
    /// table matches the shared <see cref="PerformanceMonitor.Collectors.CollectorScheduleDefaults"/>
    /// (which the Darling service schedules by) — the two cannot drift.
    /// </summary>
    internal static List<CollectorSchedule> GetDefaultSchedules()
    {
        return new List<CollectorSchedule>
        {
            new() { Name = "wait_stats", Enabled = true, FrequencyMinutes = 1, RetentionDays = 30, Description = "Wait statistics from sys.dm_os_wait_stats" },
            new() { Name = "latch_stats", Enabled = true, FrequencyMinutes = 1, RetentionDays = 30, Description = "Latch statistics from sys.dm_os_latch_stats" },
            new() { Name = "spinlock_stats", Enabled = true, FrequencyMinutes = 1, RetentionDays = 30, Description = "Spinlock statistics from sys.dm_os_spinlock_stats" },
            new() { Name = "cpu_scheduler_stats", Enabled = true, FrequencyMinutes = 1, RetentionDays = 30, Description = "CPU scheduler, workload group, NUMA, and OS memory pressure snapshot (not collected on Azure SQL DB)" },
            new() { Name = "plan_cache_stats", Enabled = true, FrequencyMinutes = 5, RetentionDays = 30, Description = "Plan cache composition (single-use vs multi-use bloat) from sys.dm_exec_cached_plans" },
            new() { Name = "query_stats", Enabled = true, FrequencyMinutes = 1, RetentionDays = 30, Description = "Query statistics from sys.dm_exec_query_stats" },
            new() { Name = "procedure_stats", Enabled = true, FrequencyMinutes = 1, RetentionDays = 30, Description = "Stored procedure statistics from sys.dm_exec_procedure_stats" },
            new() { Name = "query_store", Enabled = true, FrequencyMinutes = 5, RetentionDays = 30, Description = "Query Store data (top 100 queries per database)" },
            new() { Name = "query_snapshots", Enabled = true, FrequencyMinutes = 1, RetentionDays = 7, Description = "Currently running queries snapshot" },
            new() { Name = "cpu_utilization", Enabled = true, FrequencyMinutes = 1, RetentionDays = 30, Description = "CPU utilization from ring buffer" },
            new() { Name = "file_io_stats", Enabled = true, FrequencyMinutes = 1, RetentionDays = 30, Description = "File I/O statistics from sys.dm_io_virtual_file_stats" },
            new() { Name = "memory_stats", Enabled = true, FrequencyMinutes = 1, RetentionDays = 30, Description = "Memory statistics from sys.dm_os_sys_memory and performance counters" },
            new() { Name = "memory_clerks", Enabled = true, FrequencyMinutes = 5, RetentionDays = 30, Description = "Memory clerk allocations from sys.dm_os_memory_clerks" },
            new() { Name = "memory_pressure_events", Enabled = true, FrequencyMinutes = 5, RetentionDays = 30, Description = "Memory pressure notifications from RING_BUFFER_RESOURCE_MONITOR" },
            new() { Name = "tempdb_stats", Enabled = true, FrequencyMinutes = 1, RetentionDays = 30, Description = "tempdb space usage from sys.dm_db_file_space_usage" },
            new() { Name = "perfmon_stats", Enabled = true, FrequencyMinutes = 1, RetentionDays = 30, Description = "Key performance counters from sys.dm_os_performance_counters" },
            new() { Name = "deadlocks", Enabled = true, FrequencyMinutes = 5, RetentionDays = 30, Description = "Deadlocks from a dedicated PerformanceMonitor_Deadlock XE session (xml_deadlock_report)" },
            /* #10999: hourly in Lite only. Darling follows the shared catalog entry, which stays on-load. */
            new() { Name = "server_config", Enabled = true, FrequencyMinutes = 60, RetentionDays = 30, Description = "Server configuration (at connect and hourly)" },
            new() { Name = "database_config", Enabled = true, FrequencyMinutes = 0, RetentionDays = 30, Description = "Database configuration (on-load only)" },
            new() { Name = "database_states", Enabled = true, FrequencyMinutes = 1, RetentionDays = 30, Description = "Per-database state (sys.databases.state_desc) time series; feeds the baseline-deviation database-state alert (not collected on Azure SQL DB)" },
            new() { Name = "memory_grant_stats", Enabled = true, FrequencyMinutes = 1, RetentionDays = 30, Description = "Memory grant statistics from sys.dm_exec_query_memory_grants" },
            new() { Name = "waiting_tasks", Enabled = true, FrequencyMinutes = 1, RetentionDays = 7, Description = "Point-in-time waiting tasks from sys.dm_os_waiting_tasks" },
            new() { Name = "dmv_blocking_snapshot", Enabled = true, FrequencyMinutes = 1, RetentionDays = 30, Description = "Always-on point-in-time blocking snapshot from DMVs (BPR-independent fallback; works when blocked process threshold is unset, e.g. AWS RDS)" },
            new() { Name = "blocked_process_report", Enabled = true, FrequencyMinutes = 1, RetentionDays = 30, Description = "Blocked process reports from XE ring buffer session (opt-out)" },
            new() { Name = "attention", Enabled = true, FrequencyMinutes = 1, RetentionDays = 30, Description = "Client attentions (queries a client cancelled or timed out) from this install's own XE session, PerformanceMonitor_Lite_<id>_Attention; feeds the Client Timeouts alert (#5640)" },
            new() { Name = "long_query_completions", Enabled = false, FrequencyMinutes = 1, RetentionDays = 30, Description = "Long-running query completions (rpc_completed/sql_batch_completed >= threshold, plus attention/cancels) from this install's own XE ring buffer session. OPT-IN, default OFF: enabling creates the session on monitored servers, disabling drops it unless another registration of this install keeps it (#1496). On Azure SQL Database the session is created in each monitored database." },
            new() { Name = "database_scoped_config", Enabled = true, FrequencyMinutes = 0, RetentionDays = 30, Description = "Database-scoped configurations (on-load only)" },
            new() { Name = "trace_flags", Enabled = true, FrequencyMinutes = 0, RetentionDays = 30, Description = "Active trace flags via DBCC TRACESTATUS (on-load only)" },
            new() { Name = "running_jobs", Enabled = true, FrequencyMinutes = 5, RetentionDays = 7, Description = "Currently running SQL Agent jobs with duration comparison" },
            new() { Name = "database_size_stats", Enabled = true, FrequencyMinutes = 60, RetentionDays = 90, Description = "Database file sizes for growth trending and capacity planning" },
            new() { Name = "index_object_stats", Enabled = true, FrequencyMinutes = 1440, RetentionDays = 90, Description = "Per-object table/index size, usage, and locking stats for growth, unused-index, and contention analysis (daily collection)" },
            new() { Name = "server_properties", Enabled = true, FrequencyMinutes = 0, RetentionDays = 396, Description = "Server edition, licensing, CPU/memory hardware metadata (on-load only)" },
            new() { Name = "session_stats", Enabled = true, FrequencyMinutes = 5, RetentionDays = 30, Description = "Per-application session counts from sys.dm_exec_sessions" },
            new() { Name = "session_summary_stats", Enabled = true, FrequencyMinutes = 5, RetentionDays = 30, Description = "Server-wide session summary (idle/leak signal): total/running/sleeping/idle-over-30min counts, memory waits, top app/host from sys.dm_exec_sessions + sys.dm_exec_requests" },
            new() { Name = "system_health_events", Enabled = true, FrequencyMinutes = 5, RetentionDays = 30, Description = "Raw system_health Extended Events (memory broker/OOM, scheduler monitor, sp_server_diagnostics, severe errors, significant waits) captured as XML for health-parser analysis (not collected on Azure SQL DB)" },
            new() { Name = "default_trace_events", Enabled = true, FrequencyMinutes = 5, RetentionDays = 30, Description = "Built-in Default Trace events via sys.fn_trace_gettable: file auto-grow/shrink stalls, severe ErrorLog writes, schema DDL, security audits, and Server Memory Change (not collected on Azure SQL DB)" },
            new() { Name = "job_history", Enabled = true, FrequencyMinutes = 5, RetentionDays = 365, Description = "Retained SQL Agent job-run history from msdb.dbo.sysjobhistory (per-step results, retries, durations, failures) deduped on the instance_id high-water mark; up to a year retained for the Job History tab (not collected on Azure SQL DB)" },
            new() { Name = "agent_status", Enabled = true, FrequencyMinutes = 5, RetentionDays = 7, Description = "SQL Agent service status (Running/Stopped from sys.dm_server_services) and next scheduled run from msdb; drives the Job History tab header (not collected on Azure SQL DB)" },
            new() { Name = "ag_replica_states", Enabled = true, FrequencyMinutes = 1, RetentionDays = 30, Description = "Availability Group replica health (role, operational/connected state, recovery and synchronization health) from sys.dm_hadr_availability_replica_states; zero rows on a server with no AGs (not collected on Azure SQL DB)" },
            new() { Name = "ag_database_replica_states", Enabled = true, FrequencyMinutes = 1, RetentionDays = 30, Description = "Availability Group per-database replica health (synchronization state, send/redo queue sizes and rates, secondary lag) from sys.dm_hadr_database_replica_states; zero rows on a server with no AGs (not collected on Azure SQL DB)" },
            new() { Name = "dag_link_states", Enabled = true, FrequencyMinutes = 1, RetentionDays = 30, Description = "Distributed availability group link state (connected state, synchronization health, last connection error between the two member groups) from sys.dm_hadr_availability_replica_states; zero rows on a server with no distributed AG (not collected on Azure SQL DB)" },
            new() { Name = "dag_link_database_states", Enabled = true, FrequencyMinutes = 1, RetentionDays = 30, Description = "Distributed availability group link per-database health (synchronization state, send/redo queue sizes and rates, secondary lag) from sys.dm_hadr_database_replica_states; zero rows on a server with no distributed AG (not collected on Azure SQL DB)" },
            new() { Name = "plan_correction", Enabled = true, FrequencyMinutes = 5, RetentionDays = 30, Description = "Automatic plan correction: per-database FORCE_LAST_GOOD_PLAN enablement from sys.database_automatic_tuning_options plus the engine's live recommendation set from sys.dm_db_tuning_recommendations, with the regressed query's text resolved through Query Store (SQL Server 2017+ and Azure; Enterprise/Developer edition)" },
            new() { Name = "pvs_stats", Enabled = true, FrequencyMinutes = 60, RetentionDays = 90, Description = "Accelerated Database Recovery persistent version store size and cleanup state per database from sys.dm_tran_persistent_version_store_stats, with the aborted-transaction count and the skipped-page counters that say why cleanup is not reclaiming; SQL Server 2019+ only, always collected on Azure SQL DB (ADR is always on there)" },
            new() { Name = "query_store_health", Enabled = true, FrequencyMinutes = 60, RetentionDays = 30, Description = "Per-database Query Store health from sys.database_query_store_options: actual vs desired state (the cap-hit READ_ONLY transition and its readonly_reason), current vs max storage, cleanup mode and thresholds, and the runtime-stats interval length; one row per database, OFF recorded explicitly" }
        };
    }

    // ──────────────────────────────────────────────────────────────────
    //  JSON config models
    // ──────────────────────────────────────────────────────────────────

    /// <summary>
    /// v1 JSON format: { "collectors": [...] }
    /// </summary>
    private class ScheduleConfigV1
    {
        [JsonPropertyName("collectors")]
        public List<CollectorSchedule> Collectors { get; set; } = new();
    }

    /// <summary>
    /// v2 JSON format: { "version": 2, "default_schedule": [...], "server_overrides": { "guid": { "collectors": [...] } } }
    /// </summary>
    private class ScheduleConfigV2
    {
        [JsonPropertyName("version")]
        public int Version { get; set; } = 2;

        /// <summary>#10999: absent in a file saved before it, which reads as 0.</summary>
        [JsonPropertyName("schedule_version")]
        public int ScheduleVersion { get; set; }

        [JsonPropertyName("default_schedule")]
        public List<CollectorSchedule> DefaultSchedule { get; set; } = new();

        [JsonPropertyName("server_overrides")]
        public Dictionary<string, ServerScheduleOverride> ServerOverrides { get; set; } = new();
    }
}
