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
    /// The V125 per-collector database scope (#3477) as the grid edits it: comma-separated names,
    /// the same entry format the Settings window's excluded-databases box uses, so the two
    /// instruments agree on how a name is typed as well as how it is matched. Blank = no scope =
    /// every database the server enumerates. <see cref="CollectorScheduleOverlay"/> owns the
    /// parse/format round trip; presets never touch it (they change frequencies only).
    /// </summary>
    public string DatabasesText { get; set; } = "";

    /// <summary>
    /// The #4938 run time as the grid edits it: a 24-hour <c>HH:MM</c> time on the monitored server's own clock,
    /// <see cref="CollectorScheduleOverlay.UseDefaultRunAtText"/> (no value at this level: it falls through to the
    /// fleet row, or to no fixed time), or on a server row <see cref="CollectorScheduleOverlay.NoRunAtText"/> (no
    /// fixed time on this server, which stops a fleet-wide time). <see cref="CollectorScheduleOverlay"/> owns the
    /// parse/format round trip; presets never touch it (they change frequencies only).
    /// </summary>
    public string RunAtText { get; set; } = CollectorScheduleOverlay.UseDefaultRunAtText;
}

/// <summary>
/// The viewer's port of Lite's collection-cadence presets (<c>ScheduleManager.s_presets</c> +
/// <c>DetectPreset</c>/<c>ApplyPreset</c>) — the SINGLE source of preset logic for the Darling schedule
/// editor. The three tables (Aggressive / Balanced / Low-Impact) are duplicated byte-for-byte from Lite's
/// (the projects don't share a schedule library); a Darling.Tests pin asserts they cannot drift from Lite's
/// intervals. A named preset changes FREQUENCIES, and turns the collectors that are on by default back on only when
/// every row in scope is off (so a collector someone turned off on purpose stays off, and an opt-in collector stays
/// off); retention is untouched. <see cref="Off"/> clears Enabled on every row, pins it at that scope (clears
/// <see cref="CollectorScheduleEditItem.EnabledInherited"/>), and leaves frequencies, run times and retention as they are (#9569). Off is
/// not in <see cref="Presets"/> (it has no frequency table), and Lite's <c>ScheduleManager</c> follows the same rules.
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
                ["dag_link_states"] = 1, ["dag_link_database_states"] = 1,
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
                ["dag_link_states"] = 1, ["dag_link_database_states"] = 1,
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
                ["dag_link_states"] = 5, ["dag_link_database_states"] = 5,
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

    /// <summary>Applies a preset to a schedule list IN PLACE; an unknown name is a no-op (mirrors Lite's
    /// <c>ScheduleManager.ApplyPreset</c>). <see cref="Off"/> clears Enabled on every row, pins it (EnabledInherited false, so a Save writes
    /// an explicit false and a later fleet-wide enable cannot turn the collector on here), and touches nothing
    /// else. A named preset sets frequencies, and when every row was off also returns each row to its collector's
    /// shipped default (<see cref="CollectorScheduleDefaults.Entry.DefaultEnabled"/>), so an opt-in collector stays off
    /// and a collector turned off on purpose among running ones stays off. A row with no shipped default is left as it is.
    /// Retention is never changed (#9569).</summary>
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
