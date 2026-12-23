/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>One sparse <c>config_collector_schedules</c> row, NULL <c>ServerId</c> = fleet-wide.
/// <see cref="Databases"/> (#3477): null falls through, an empty list stops the fall-through.
/// <see cref="RunAtMinute"/> (#4938): minutes after midnight on the server's clock, -1 = no fixed time.
/// <see cref="Enabled"/> is null only on the entry a run time makes when there is no schedule row.</summary>
public sealed record ScheduleOverride(int? ServerId, string CollectorName, int? FrequencyMinutes, int? RetentionDays, bool? Enabled, IReadOnlyList<string>? Databases = null, int? RunAtMinute = null) : IScheduleFrequencyOverride;

/// <summary>One row of <c>config_collector_run_times</c> (#4938): a run time for a collector, fleet-wide when
/// <see cref="ServerId"/> is null. <see cref="RunAtMinute"/> is minutes after midnight on the server's clock, or -1 on a
/// server's row for "no fixed time on this server".</summary>
public sealed record RunTimeOverride(int? ServerId, string CollectorName, int RunAtMinute);

/// <summary>The resolved per-collector schedule (override layered on <see cref="CollectorScheduleDefaults"/>).
/// <see cref="RunAtMinute"/> is the collector's run time in minutes after midnight on the server's clock, or null when it
/// has none (#4938); a value is present only where the effective interval is a whole number of days.</summary>
public sealed record EffectiveSchedule(int FrequencyMinutes, int RetentionDays, bool Enabled, int? RunAtMinute = null);

/// <summary>#4938, #12805: how a collector's schedule rows resolve for one server, shared by the service and the viewer.</summary>
public static class CollectorScheduleResolver
{
    /// <summary>The value of a run time that means "no fixed time on this server": it stops a fleet-wide time.</summary>
    private const int NoFixedRunTime = -1;

    /// <summary>The last minute of the day, the top of the run-time table's CHECK.</summary>
    private const int LastRunAtMinute = 1439;

    /// <summary>A stored run time, or null when there is none at that level or it holds a value the table's CHECK would
    /// refuse (a store whose CHECK was dropped by hand): either way it counts as not set at that level and falls through.
    /// This runs every sweep and stays silent; the service's load names such a value once per load.</summary>
    public static int? ValidRunAt(int? minute) =>
        minute is >= NoFixedRunTime and <= LastRunAtMinute ? minute : null;

    /// <summary>
    /// Layers the run-time rows onto the schedule rows (#4938), one entry per scope and collector. A run time without a
    /// schedule row gets an entry with a null <see cref="ScheduleOverride.Enabled"/>, so it cannot switch a collector on or
    /// off. Collector names match case-insensitively, as the resolver does.
    /// </summary>
    public static IReadOnlyList<ScheduleOverride> MergeRunTimes(IReadOnlyList<ScheduleOverride> schedules, IReadOnlyList<RunTimeOverride> runTimes)
    {
        if (runTimes is null || runTimes.Count == 0)
        {
            return schedules;
        }

        var merged = new List<ScheduleOverride>(schedules);
        foreach (var runTime in runTimes)
        {
            var carried = false;
            for (var i = 0; i < merged.Count; i++)
            {
                if (merged[i].ServerId == runTime.ServerId
                    && string.Equals(merged[i].CollectorName, runTime.CollectorName, StringComparison.OrdinalIgnoreCase))
                {
                    merged[i] = merged[i] with { RunAtMinute = runTime.RunAtMinute };
                    carried = true;
                }
            }

            if (!carried)
            {
                merged.Add(new ScheduleOverride(runTime.ServerId, runTime.CollectorName, null, null, null, null, runTime.RunAtMinute));
            }
        }

        return merged;
    }

    /// <summary>
    /// One collector's effective schedule on one server, per column: per-server, then fleet (<c>server_id</c> NULL), then
    /// <see cref="CollectorScheduleDefaults"/>.
    /// <para>#4938: a run time layers the same way, with -1 meaning "no fixed time". It applies only to a whole-day
    /// interval. A dropped one is silent here and the service's load warns once per load.</para>
    /// </summary>
    public static EffectiveSchedule ResolveSchedule(string collectorName, int serverId, IReadOnlyList<ScheduleOverride> overrides) =>
        ResolveScheduleCore(collectorName, serverId, overrides, out _, out _);

    /// <summary><see cref="ResolveSchedule"/> that also names a run time it dropped, for the service's once-per-load warning.</summary>
    public static EffectiveSchedule ResolveScheduleCore(
        string collectorName, int serverId, IReadOnlyList<ScheduleOverride>? overrides, out int? droppedRunAt, out bool droppedFromServerRow)
    {
        var def = CollectorScheduleDefaults.All[collectorName];

        /* #4999: the rows are picked where every collection-health surface picks them, so a surface that judges a
           collector against its interval cannot pick a different row than the one this schedules it by. */
        var (perServer, fleet) = CollectorScheduleDefaults.SelectScheduleOverrides(collectorName, serverId, overrides);

        /* Sanitize operator-supplied overrides before they drive scheduling / a destructive purge: a
           negative frequency, a retention < 1 (0 would invert the purge cutoff and wipe the table), or a
           delta-family cadence past the gap-policy cap (#3532 — every cycle would exceed
           CollectorDeltaCalculator.DefaultMaxGapSeconds, re-baseline, and store a zero delta forever) is
           treated as "no override" and falls through to the next level. Defense in depth with the
           V17 CHECK constraints, the viewer editor's ValidateSchedule, and the DarlingRetention sink clamp. */
        /* #3896: the frequency rule lives in CollectorScheduleDefaults so the analysis pass bounds its
           latest-value reads by exactly the cadence this schedules the collector at. */
        /* #11009: a server_config row that sets a run time and no frequency resolves to on-load (daily), as it did before the
           default became hourly, so its run time is not dropped below. */
        var frequency = CollectorScheduleDefaults.ResolveScheduledFrequencyMinutes(collectorName, perServer, fleet);
        var retention = ValidRetention(perServer?.RetentionDays) ?? ValidRetention(fleet?.RetentionDays) ?? def.RetentionDays;
        /* No override row falls back to the collector's shared default enabled state — true for nearly
           every collector, but false for an opt-in one like long_query_completions (#1496). Falling back
           to def.DefaultEnabled (not a bare true) is what makes "reset to defaults" — which DELETES the
           override rows — return a default-off collector to OFF instead of silently re-enabling it. */
        var enabled = perServer?.Enabled ?? fleet?.Enabled ?? def.DefaultEnabled;

        var layered = ValidRunAt(perServer?.RunAtMinute);
        var fromServerRow = layered is not null;
        layered ??= ValidRunAt(fleet?.RunAtMinute);
        int? runAt = layered is >= 0 ? layered : null;
        droppedRunAt = null;
        droppedFromServerRow = false;
        if (runAt is not null && !CollectorRunTime.AllowsRunAt(CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(frequency)))
        {
            droppedRunAt = runAt;
            droppedFromServerRow = fromServerRow;
            runAt = null;
        }

        return new EffectiveSchedule(frequency, retention, enabled, runAt);
    }

    /// <summary>A retention override is honored only when &gt;= 1 day; 0/negative would invert the purge
    /// cutoff and delete everything, so it degrades to "no override" (fall through to the default).</summary>
    private static int? ValidRetention(int? days) => days is int v && v >= 1 ? Math.Min(v, CollectorScheduleDefaults.MaxRetentionDays) : null;
}
