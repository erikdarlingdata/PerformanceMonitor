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
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// One editable collector row in the viewer's Collector Schedule editor — the effective (override-resolved)
/// schedule for a collector, mutated in place by the grid and the presets. Plain mutable class (matching
/// Lite's <c>CollectorSchedule</c>) so the WPF DataGrid two-way-binds its cells; the editor re-binds the grid
/// after a preset apply. <see cref="FrequencyMinutes"/> 0 = collect once on server load only.
/// </summary>
public sealed class CollectorScheduleEditItem
{
    public string Name { get; set; } = "";
    public string Description { get; set; } = "";
    private bool _enabled = true;

    /// <summary>The effective enabled state. Changing it in the grid is an explicit choice, so it clears
    /// <see cref="EnabledInherited"/>.</summary>
    public bool Enabled
    {
        get => _enabled;
        set
        {
            if (_enabled != value)
            {
                _enabled = value;
                EnabledInherited = false;
            }
        }
    }

    /// <summary>True when the edited scope's own row holds NULL for enabled (V206, #6227: "inherit the fleet row, then the
    /// shipped default"), as the MCP tools write it. <see cref="Enabled"/> then shows the value it inherits, and a Save writes
    /// NULL back until the cell is changed, so a Save that never touched the cell does not freeze the inherited state.</summary>
    public bool EnabledInherited { get; set; }
    public int FrequencyMinutes { get; set; }
    public int RetentionDays { get; set; }

    /// <summary>
    /// The per-collector database scope (#3477): comma-separated names, in the Settings window's excluded-databases
    /// format. Blank means every database the server enumerates. Presets never touch it.
    /// <see cref="CollectorScheduleOverlay"/> owns parse and format.
    /// </summary>
    public string DatabasesText { get; set; } = "";

    /// <summary>
    /// The #4938 run time: <c>HH:MM</c> (24-hour) on the monitored server's clock,
    /// <see cref="CollectorScheduleOverlay.UseDefaultRunAtText"/> (falls through to the fleet row, else no fixed time),
    /// or on a server row <see cref="CollectorScheduleOverlay.NoRunAtText"/> (stops a fleet-wide time here).
    /// Presets never touch it. <see cref="CollectorScheduleOverlay"/> owns parse and format.
    /// </summary>
    public string RunAtText { get; set; } = CollectorScheduleOverlay.UseDefaultRunAtText;
}

/// <summary>
/// The viewer's port of Lite's collection-cadence presets, the one source of preset logic for the Darling editor.
/// The tables duplicate Lite's (no shared library), and a Darling.Tests pin holds the intervals to Lite's.
/// A named preset changes frequencies, and re-enables default-on collectors only when every row in scope is off
/// (opt-in ones and ones turned off among running ones stay off). Retention is untouched.
/// <see cref="Off"/> clears Enabled on every row, clears
/// <see cref="CollectorScheduleEditItem.EnabledInherited"/>, and leaves frequencies, run times and retention (#9569).
/// Off is not in <see cref="Presets"/>. Lite's <c>ScheduleManager</c> follows the same rules.
/// </summary>
public static class CollectorSchedulePresets
{
    public const string Custom = "Custom";

    /// <summary>The preset that turns every collector in scope off (#9569). Not a key of <see cref="Presets"/>.</summary>
    public const string Off = "Off";

    /// <summary>The preset names offered in the editor combo (plus the <see cref="Custom"/> sentinel). Only the
    /// first three have a frequency table in <see cref="Presets"/>.</summary>
    public static readonly string[] Names = { "Aggressive", "Balanced", "Low-Impact", Off };

    /// <summary>Per-preset collector→frequency (minutes) tables — duplicated from Lite's ScheduleManager.s_presets.</summary>
    public static readonly IReadOnlyDictionary<string, IReadOnlyDictionary<string, int>> Presets =
        new Dictionary<string, IReadOnlyDictionary<string, int>>(StringComparer.OrdinalIgnoreCase)
        {
            ["Aggressive"] = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase)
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
                ["dag_link_states"] = 1, ["dag_link_db_states"] = 1,
                /* plan_correction tracks query_store across the presets: same per-database enumeration
                   shape, same default tier, so an operator backing one off wants the other to follow. */
                ["plan_correction"] = 2,
                ["database_states"] = 1,
            },
            ["Balanced"] = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase)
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
                ["dag_link_states"] = 1, ["dag_link_db_states"] = 1,
                ["plan_correction"] = 5,
                ["database_states"] = 1,
            },
            ["Low-Impact"] = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase)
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
                ["dag_link_states"] = 5, ["dag_link_db_states"] = 5,
                ["plan_correction"] = 30,
                ["database_states"] = 5,
            },
        };

    /// <summary>
    /// The full editable schedule seeded from the shared <see cref="CollectorScheduleDefaults"/> (every
    /// collector, at its code-default frequency/retention and code-default ENABLED state) — the baseline the editor overlays store
    /// overrides onto. Ordered by collector name for a stable grid.
    /// </summary>
    public static List<CollectorScheduleEditItem> BuildDefaultSchedule() =>
        CollectorScheduleDefaults.All
            .OrderBy(kv => kv.Key, StringComparer.OrdinalIgnoreCase)
            .Select(kv => new CollectorScheduleEditItem
            {
                Name = kv.Key,
                /* #2064: the collector's OWN shipped enabled state, not a blanket true. Hardcoding
                   true made the editor show a default-OFF collector (long_query_completions) as
                   CHECKED at default scope — it read as "already enabled" while the store held
                   nothing and the feature was off, which is exactly how #2061 was reported. */
                Enabled = kv.Value.DefaultEnabled,
                FrequencyMinutes = kv.Value.FrequencyMinutes,
                RetentionDays = kv.Value.RetentionDays,
            })
            .ToList();

    /// <summary>Detects which preset a schedule matches, or <see cref="Custom"/>: <see cref="Off"/> when the list
    /// has at least one row and every row is off (checked first, so the combo can name a named preset again and
    /// raise SelectionChanged), otherwise the frequency-only comparison (mirrors Lite's
    /// <c>ScheduleManager.DetectPreset</c>). An empty list is never Off.</summary>
    public static string DetectPreset(IReadOnlyList<CollectorScheduleEditItem> schedules)
    {
        ArgumentNullException.ThrowIfNull(schedules);

        if (AllOff(schedules))
        {
            return Off;
        }

        foreach (var (presetName, intervals) in Presets)
        {
            var matches = true;
            foreach (var (collector, freq) in intervals)
            {
                var schedule = schedules.FirstOrDefault(s => s.Name.Equals(collector, StringComparison.OrdinalIgnoreCase));
                if (schedule is not null && schedule.FrequencyMinutes != freq)
                {
                    matches = false;
                    break;
                }
            }

            if (matches)
            {
                return presetName;
            }
        }

        return Custom;
    }

    /// <summary>True when the list has at least one row and every row is off (#9569).</summary>
    public static bool AllOff(IReadOnlyList<CollectorScheduleEditItem> schedules)
    {
        ArgumentNullException.ThrowIfNull(schedules);
        return schedules.Count > 0 && schedules.All(s => !s.Enabled);
    }

    /// <summary>Applies a preset in place. An unknown name is a no-op, as in Lite's <c>ScheduleManager.ApplyPreset</c>.
    /// <see cref="Off"/> clears Enabled and EnabledInherited, so a Save writes an explicit false that a later
    /// fleet-wide enable cannot override, and touches nothing else. A named preset sets frequencies, and when every
    /// row was off returns each to <see cref="CollectorScheduleDefaults.Entry.DefaultEnabled"/>. A row with no
    /// shipped default is left as it is. Retention never changes (#9569).</summary>
    public static void ApplyPreset(IReadOnlyList<CollectorScheduleEditItem> schedules, string presetName)
    {
        ArgumentNullException.ThrowIfNull(schedules);

        if (string.Equals(presetName, Off, StringComparison.OrdinalIgnoreCase))
        {
            foreach (var schedule in schedules)
            {
                schedule.Enabled = false;
                schedule.EnabledInherited = false;
            }

            return;
        }

        if (!Presets.TryGetValue(presetName, out var intervals))
        {
            return;
        }

        if (AllOff(schedules))
        {
            foreach (var schedule in schedules)
            {
                if (CollectorScheduleDefaults.All.TryGetValue(schedule.Name, out var shipped))
                {
                    schedule.Enabled = shipped.DefaultEnabled;
                }
            }
        }

        foreach (var (collector, freq) in intervals)
        {
            var schedule = schedules.FirstOrDefault(s => s.Name.Equals(collector, StringComparison.OrdinalIgnoreCase));
            if (schedule is not null)
            {
                schedule.FrequencyMinutes = freq;
            }
        }
    }
}
