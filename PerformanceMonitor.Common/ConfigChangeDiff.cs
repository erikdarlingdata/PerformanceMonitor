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

namespace PerformanceMonitor.Common;

/// <summary>
/// The ONE shared source for the Configuration Changes histories — server-config / database-config /
/// trace-flag DRIFT over time, COMPUTED by diffing the store's APPEND-ONLY config SNAPSHOT tables in pure C#
/// (there is no persisted change table — the Dashboard's <c>report.*_changes</c> views LAG over a config
/// history the headless editions do not materialize). Authored once here in <c>PerformanceMonitor.Common</c>
/// (pure, dependency-free, unit-testable) precisely because three consumers need it and none may reference
/// another: the Darling <b>viewer</b>'s Configuration Changes tab, the headless <b>MCP host</b>'s
/// <c>get_*_config_changes</c> tools, and <b>Lite</b>'s Configuration Changes tab. This was previously a
/// hand-mirrored twin (the viewer's <c>Diff*</c> and the service's <c>Compute*</c>); a Lite port would have
/// made it a third copy, so — exactly like <see cref="SystemHealthSignificance"/> — the algorithm is hoisted
/// and every side delegates. The diff runs in C# (not SQL) so it is unit-testable without a live store and so
/// trace-flag enable/disable (a flag row appearing / disappearing between snapshots) is handled by set-diff.
///
/// <para>
/// WINDOWING — every diff takes BOTH window edges (<paramref name="startUtc"/>, <paramref name="endUtc"/>) and
/// applies them to the computed <c>change_time</c>, NOT to the snapshot read. Callers deliberately keep the
/// snapshot immediately BEFORE the window as the diff baseline (the reads upper-bound at the window end but
/// never lower-bound), so a change landing on the first in-window snapshot is still detected. A change belongs to
/// the window when its <c>change_time</c> is after the start and at or before the end, so two windows that meet
/// at an instant report a change at that instant once, in the earlier one. The headless MCP tools, which read the full
/// unbounded history and only lower-bound, pass <see cref="DateTime.MaxValue"/> as the upper edge (a no-op)
/// so this both-edges algorithm reproduces their prior lower-bound-only behavior exactly.
/// </para>
///
/// <para>
/// SHAPE CAVEATS (surfaced by the consumers, never silently dropped): the config collectors run ON CONNECT
/// only (<c>FrequencyMinutes = 0</c>), so change granularity equals the connect/restart cadence and a fresh /
/// stably-connected server may hold a single snapshot — then there is no change yet (the diff needs &gt;= 2
/// snapshots). The change records carry ONLY collected values plus PURE-DERIVED columns (requires_restart,
/// change_description, scope, status text) that the Dashboard grids show; the Dashboard enrichment the headless
/// editions do not collect is OMITTED (not fabricated): server-config <c>description</c> and database-config
/// <c>setting_type</c> (the store is WIDE — <c>setting_name</c> is the literal column name). <c>requires_restart</c>
/// is NOT one of the gaps: it is derivable from collected columns (<c>is_dynamic = false AND
/// value_configured != value_in_use</c>, the Dashboard view's own definition), so it is kept. Timezone /
/// display formatting of <c>change_time</c> stays per-app (each app renders through its own time helper).
/// </para>
/// </summary>
public static class ConfigChangeDiff
{
    /* ─────────────────────────── snapshot input records (the diff's raw input) ─────────────────────────── */

    /// <summary>One sys.configurations snapshot capture for a single configuration_name.</summary>
    public sealed record ServerConfigSnapshot(
        DateTime CaptureTime, string ConfigurationName, long? ValueConfigured, long? ValueInUse, bool? IsDynamic, bool? IsAdvanced);

    /// <summary>One sys.databases snapshot capture for a single database — the WIDE row's 27 settings CAST to
    /// text (in <see cref="DatabaseConfigChangeSettingNames"/> order) so the diff walks them positionally.</summary>
    public sealed record DatabaseConfigSnapshot(
        DateTime CaptureTime, string DatabaseName, IReadOnlyList<string?> Values);

    /// <summary>One trace-flag snapshot row (a row exists only while a flag is enabled at that capture).</summary>
    public sealed record TraceFlagSnapshot(
        DateTime CaptureTime, int TraceFlag, bool? Status, bool? IsGlobal, bool? IsSession);

    /* ─────────────────────────── change output records (raw data + PURE-DERIVED display props) ─────────────────────────── */

    /// <summary>One server-configuration change. <see cref="RequiresRestart"/> and <see cref="ChangeDescription"/>
    /// are DERIVED from the collected values, matching the Dashboard's <c>report.server_configuration_changes</c>
    /// view definitions. Timezone rendering of <see cref="ChangeTime"/> is per-app (not here). <see cref="ChangeTime"/> is the first
    /// capture that holds the new value (#3740), not when the setting changed; <see cref="PreviousCaptureTime"/> is the capture
    /// before it, so the change happened between the two (#7662).</summary>
    public sealed record ServerConfigChange(
        DateTime ChangeTime, string ConfigurationName, long? OldValueConfigured, long? NewValueConfigured,
        long? OldValueInUse, long? NewValueInUse, bool? IsDynamic, bool? IsAdvanced, DateTime? PreviousCaptureTime = null)
    {
        public string DynamicDisplay => IsDynamic == true ? "Yes" : "No";
        public string AdvancedDisplay => IsAdvanced == true ? "Yes" : "No";

        /* requires_restart = a non-dynamic setting whose configured value differs from the in-use value (the
           Dashboard view's exact definition: is_dynamic = 0 AND value_configured != value_in_use). Derivable
           from collected columns, so it is kept — NOT a collection gap. */
        public bool RequiresRestart => IsDynamic == false && NewValueConfigured != NewValueInUse;
        public string RequiresRestartDisplay => RequiresRestart ? "Yes" : "No";

        /* Derived narrative matching report.server_configuration_changes.change_description wording. */
        public string ChangeDescription =>
            OldValueConfigured != NewValueConfigured
                ? $"Configured value changed from {OldValueConfigured} to {NewValueConfigured}"
                : OldValueInUse != NewValueInUse
                    ? $"In-use value changed from {OldValueInUse} to {NewValueInUse}"
                    : "Value unchanged";
    }

    /// <summary>One database-configuration change. The Dashboard's <c>setting_type</c> column is OMITTED (the
    /// WIDE store has no setting_type — <see cref="SettingName"/> is the literal column name);
    /// <see cref="ChangeDescription"/> is DERIVED, matching the Dashboard view.</summary>
    public sealed record DatabaseConfigChange(
        DateTime ChangeTime, string DatabaseName, string SettingName, string? OldValue, string? NewValue, DateTime? PreviousCaptureTime = null)
    {
        /* Derived narrative matching report.database_configuration_changes.change_description wording. */
        public string ChangeDescription =>
            OldValue is null && NewValue is not null ? $"Set to: {NewValue}"
            : OldValue is not null && NewValue is null ? $"Cleared (was: {OldValue})"
            : $"Changed from {OldValue} to {NewValue}";
    }

    /// <summary>One trace-flag change. <see cref="Scope"/> and <see cref="ChangeDescription"/> are DERIVED,
    /// matching the Dashboard's <c>report.trace_flag_changes</c> view. <see cref="ChangeType"/> is the set-diff
    /// outcome (enabled / disabled / modified). <see cref="ChangeTime"/> is the first capture that shows the new state and
    /// <see cref="PreviousCaptureTime"/> is the capture the diff compared it with, so the change happened between the two
    /// (#11187). The diff always has a previous capture (the first one yields no change), so it is never null from here.</summary>
    public sealed record TraceFlagChange(
        DateTime ChangeTime, int TraceFlag, bool? PreviousStatus, bool? NewStatus, bool? IsGlobal, bool? IsSession, string ChangeType, DateTime? PreviousCaptureTime = null)
    {
        public string PreviousStatusDisplay => StatusText(PreviousStatus);
        public string NewStatusDisplay => StatusText(NewStatus);
        public string GlobalDisplay => IsGlobal == true ? "Yes" : "No";
        public string SessionDisplay => IsSession == true ? "Yes" : "No";

        /* Matches report.trace_flag_changes.scope (GLOBAL / SESSION / UNKNOWN). */
        public string Scope => IsGlobal == true ? "GLOBAL" : IsSession == true ? "SESSION" : "UNKNOWN";

        /* Derived narrative matching report.trace_flag_changes.change_description wording. */
        public string ChangeDescription => ChangeType switch
        {
            "enabled" => $"Trace flag {TraceFlag} ENABLED",
            "disabled" => $"Trace flag {TraceFlag} DISABLED",
            "modified" => $"Trace flag {TraceFlag} scope changed",
            _ => "Status unchanged",
        };

        private static string StatusText(bool? status) => status is null ? "" : status.Value ? "ON" : "OFF";
    }

    /// <summary>The 27 database-config setting names, in the collector's exact column order — the WIDE store
    /// row is UNPIVOTed to a change row per changed setting, with this literal column name as the setting_name.
    /// Load-bearing: every consumer's snapshot read SELECTs the 27 setting columns in THIS order and hands them
    /// as <see cref="DatabaseConfigSnapshot.Values"/>, which the diff walks positionally.</summary>
    public static readonly IReadOnlyList<string> DatabaseConfigChangeSettingNames = new[]
    {
        "state_desc", "compatibility_level", "collation_name", "recovery_model", "is_read_only",
        "is_auto_close_on", "is_auto_shrink_on", "is_auto_create_stats_on", "is_auto_update_stats_on",
        "is_auto_update_stats_async_on", "is_read_committed_snapshot_on", "snapshot_isolation_state",
        "is_parameterization_forced", "is_query_store_on", "is_encrypted", "is_trustworthy_on",
        "is_db_chaining_on", "is_broker_enabled", "is_cdc_enabled", "is_mixed_page_allocation_on",
        "log_reuse_wait_desc", "page_verify_option", "target_recovery_time_seconds", "delayed_durability",
        "is_accelerated_database_recovery_on", "is_memory_optimized_enabled", "is_optimized_locking_on",
    };

    /// <summary>
    /// #9270: the <c>state_desc</c> values of a database that is not settled. A capture taken while a database is in one of these
    /// holds engine defaults for most of its settings (a restoring database reads snapshot isolation OFF, for one), so the capture is
    /// never a side of a settings comparison.
    /// </summary>
    public static readonly IReadOnlyList<string> TransitionalDatabaseStates = new[] { "RESTORING", "RECOVERING", "RECOVERY_PENDING" };

    /// <summary>#9270: whether <paramref name="stateDesc"/> is one of <see cref="TransitionalDatabaseStates"/> (any letter case; null is settled).</summary>
    public static bool IsTransitionalDatabaseState(string? stateDesc)
    {
        if (stateDesc is null)
        {
            return false;
        }

        foreach (var transitional in TransitionalDatabaseStates)
        {
            if (string.Equals(stateDesc, transitional, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>#9270: where <c>state_desc</c> sits in <see cref="DatabaseConfigChangeSettingNames"/> and so in a snapshot's values, found by name so a reorder of the list cannot turn the transitional skip off.</summary>
    private const string StateSettingName = "state_desc";

    private static readonly int StateIndex = IndexOfSetting(StateSettingName);

    private static string? StateOf(DatabaseConfigSnapshot snapshot) => StateIndex < snapshot.Values.Count ? snapshot.Values[StateIndex] : null;

    private static int IndexOfSetting(string name)
    {
        for (var i = 0; i < DatabaseConfigChangeSettingNames.Count; i++)
        {
            if (string.Equals(DatabaseConfigChangeSettingNames[i], name, StringComparison.Ordinal))
            {
                return i;
            }
        }

        return int.MaxValue;
    }

    /* ─────────────────────────── C# snapshot diffs (pure, unit-testable, no live store) ─────────────────────────── */

    /// <summary>
    /// Diffs the sys.configurations snapshots into a change per (configuration_name) whose configured or in-use
    /// value moved between two consecutive captures (every config row is present in every snapshot, so a
    /// per-name walk is the whole story). Emits changes whose newer capture falls in (<paramref name="startUtc"/>,
    /// <paramref name="endUtc"/>], newest first.
    /// </summary>
    public static List<ServerConfigChange> DiffServerConfigChanges(
        IReadOnlyList<ServerConfigSnapshot> snapshots, DateTime startUtc, DateTime endUtc) =>
        DiffServerConfigChanges(snapshots, [], startUtc, endUtc);

    /// <summary>
    /// #11030: <paramref name="noChangeRunTimes"/> are the times of successful <c>server_config</c> runs that stored nothing because
    /// the values matched the newest stored capture (Darling checks hourly and stores on change or once a day). Each one is an
    /// observation of the old value, so a change's <see cref="ServerConfigChange.PreviousCaptureTime"/> is the newest such run
    /// between the two captures when one is newer than the previous capture: the setting changed after it, not after the previous
    /// stored capture. They are never snapshots, so they add no change. Lite stores every check and passes none.
    /// </summary>
    public static List<ServerConfigChange> DiffServerConfigChanges(
        IReadOnlyList<ServerConfigSnapshot> snapshots, IEnumerable<DateTime> noChangeRunTimes, DateTime startUtc, DateTime endUtc)
    {
        var runs = noChangeRunTimes.Distinct().OrderBy(t => t).ToList();
        var changes = new List<ServerConfigChange>();
        foreach (var group in snapshots.GroupBy(s => s.ConfigurationName))
        {
            ServerConfigSnapshot? prev = null;
            foreach (var cur in group.OrderBy(s => s.CaptureTime))
            {
                if (prev is not null
                    && (prev.ValueConfigured != cur.ValueConfigured || prev.ValueInUse != cur.ValueInUse)
                    && cur.CaptureTime > startUtc && cur.CaptureTime <= endUtc)
                {
                    changes.Add(new ServerConfigChange(
                        cur.CaptureTime, cur.ConfigurationName, prev.ValueConfigured, cur.ValueConfigured,
                        prev.ValueInUse, cur.ValueInUse, cur.IsDynamic, cur.IsAdvanced,
                        runs.Where(t => t > prev.CaptureTime && t < cur.CaptureTime).DefaultIfEmpty(prev.CaptureTime).Max()));
                }

                prev = cur;
            }
        }

        return changes.OrderByDescending(c => c.ChangeTime).ThenBy(c => c.ConfigurationName, StringComparer.Ordinal).ToList();
    }

    /// <summary>
    /// Diffs the sys.databases snapshots into a change per (database, setting) whose value moved between two
    /// consecutive captures — the WIDE row is UNPIVOTed against <see cref="DatabaseConfigChangeSettingNames"/> so
    /// the setting_name is the literal column name. Emits changes in (<paramref name="startUtc"/>,
    /// <paramref name="endUtc"/>], newest first.
    /// <para>#9270: a capture of a database in a transitional state (<see cref="IsTransitionalDatabaseState"/>) holds engine defaults for
    /// its other settings, so it never supplies them: every setting but <c>state_desc</c> compares a settled capture with the newest settled
    /// one before it, and a setting changed across a restoring capture still shows. A run of transitional captures (consecutive, after a
    /// settled one) that ends before it is stuck (<see cref="TransitionalDatabaseRuns.StuckAfter"/> after its first capture), such as the
    /// minutes after a restart or failover, gives no row. A stuck run gives a <c>state_desc</c> row from the settled state to the
    /// transitional one, stamped at the capture that made it stuck, and a settled capture that ends it gives one from the run's last
    /// transitional state to the settled state. A database transitional since it was first seen gives no row.</para>
    /// </summary>
    public static List<DatabaseConfigChange> DiffDatabaseConfigChanges(
        IReadOnlyList<DatabaseConfigSnapshot> snapshots, DateTime startUtc, DateTime endUtc)
    {
        var changes = new List<DatabaseConfigChange>();
        foreach (var dbGroup in snapshots.GroupBy(s => s.DatabaseName))
        {
            DatabaseConfigSnapshot? prev = null;
            DatabaseConfigSnapshot? runFirst = null;
            DatabaseConfigSnapshot? runLast = null;
            var stuck = false;
            foreach (var cur in dbGroup.OrderBy(s => s.CaptureTime))
            {
                if (StateIndex < cur.Values.Count && IsTransitionalDatabaseState(cur.Values[StateIndex]))
                {
                    if (prev is null)
                    {
                        continue;
                    }

                    runFirst ??= cur;
                    runLast = cur;
                    if (!stuck && cur.CaptureTime - runFirst.CaptureTime >= TransitionalDatabaseRuns.StuckAfter)
                    {
                        stuck = true;
                        if (cur.CaptureTime > startUtc && cur.CaptureTime <= endUtc)
                        {
                            changes.Add(new DatabaseConfigChange(
                                cur.CaptureTime, cur.DatabaseName, StateSettingName, StateOf(prev), StateOf(cur), prev.CaptureTime));
                        }
                    }

                    continue;
                }

                if (stuck && runLast is not null && cur.CaptureTime > startUtc && cur.CaptureTime <= endUtc)
                {
                    changes.Add(new DatabaseConfigChange(
                        cur.CaptureTime, cur.DatabaseName, StateSettingName, StateOf(runLast), StateOf(cur), runLast.CaptureTime));
                }

                if (prev is not null && cur.CaptureTime > startUtc && cur.CaptureTime <= endUtc)
                {
                    for (var i = 0; i < DatabaseConfigChangeSettingNames.Count; i++)
                    {
                        /* A stuck run's two state rows were emitted above; the settled states themselves are not compared again. */
                        if (stuck && i == StateIndex)
                            continue;

                        var oldVal = i < prev.Values.Count ? prev.Values[i] : null;
                        var newVal = i < cur.Values.Count ? cur.Values[i] : null;
                        if (!string.Equals(oldVal, newVal, StringComparison.Ordinal))
                        {
                            /* A column the engine did not report before (NULL) and reports now is a first read,
                               not a change. Only this column: Azure SQL Database starts reporting it after an
                               upgrade of the collector. */
                            if (oldVal is null
                                && string.Equals(DatabaseConfigChangeSettingNames[i], "is_optimized_locking_on", StringComparison.Ordinal))
                                continue;

                            changes.Add(new DatabaseConfigChange(
                                cur.CaptureTime, cur.DatabaseName, DatabaseConfigChangeSettingNames[i], oldVal, newVal, prev.CaptureTime));
                        }
                    }
                }

                prev = cur;
                runFirst = null;
                runLast = null;
                stuck = false;
            }
        }

        return changes
            .OrderByDescending(c => c.ChangeTime)
            .ThenBy(c => c.DatabaseName, StringComparer.Ordinal)
            .ThenBy(c => c.SettingName, StringComparer.Ordinal)
            .ToList();
    }

    /// <summary>One database_states reading: the database was in <paramref name="State"/> at <paramref name="Time"/>.</summary>
    public sealed record DatabaseStateObservation(DateTime Time, string DatabaseName, string? State);

    /// <summary>
    /// #7662: a <c>state_desc</c> change is stamped with the config snapshot that first held the new state, which can be a day after
    /// the state moved (the config snapshots run on connect and once a day). database_states is collected every minute, so the
    /// first reading of the new state after the previous snapshot is the time the state was seen. A <c>state_desc</c> row with
    /// such a reading takes that time and loses its span (the minute is already exact); every other row, and a state row with no
    /// reading to match, stays as it was. The diff kept a row for its snapshot's time, so a re-dated row is judged again on its
    /// final time: one that now falls before <paramref name="startUtc"/> is dropped, since the state moved before the window.
    /// Newest first, as the diff returns them.
    /// </summary>
    public static List<DatabaseConfigChange> ApplyDatabaseStateTimes(
        IReadOnlyList<DatabaseConfigChange> changes, IReadOnlyList<DatabaseStateObservation> observations,
        DateTime startUtc, DateTime endUtc)
    {
        if (observations.Count == 0)
        {
            return changes.ToList();
        }

        var byDatabase = observations
            .Where(o => o.State is not null)
            .GroupBy(o => o.DatabaseName, StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => g.OrderBy(o => o.Time).ToList(), StringComparer.Ordinal);
        var result = new List<DatabaseConfigChange>(changes.Count);
        foreach (var change in changes)
        {
            if (string.Equals(change.SettingName, "state_desc", StringComparison.Ordinal)
                && change.NewValue is not null
                && byDatabase.TryGetValue(change.DatabaseName, out var seen))
            {
                var after = change.PreviousCaptureTime ?? DateTime.MinValue;
                var first = seen.FirstOrDefault(o =>
                    o.Time > after && o.Time <= change.ChangeTime && string.Equals(o.State, change.NewValue, StringComparison.Ordinal));
                if (first is not null)
                {
                    result.Add(change with { ChangeTime = first.Time, PreviousCaptureTime = null });
                    continue;
                }
            }

            result.Add(change);
        }

        return result
            .Where(c => c.ChangeTime > startUtc && c.ChangeTime <= endUtc)
            .OrderByDescending(c => c.ChangeTime)
            .ThenBy(c => c.DatabaseName, StringComparer.Ordinal)
            .ThenBy(c => c.SettingName, StringComparer.Ordinal)
            .ToList();
    }

    /// <summary>
    /// Set-diffs consecutive full trace-flag snapshots: a flag present in the newer capture but not the older =
    /// <c>enabled</c>; present in the older but not the newer = <c>disabled</c>; present in both with a changed
    /// status/scope = <c>modified</c>. Emits changes in (<paramref name="startUtc"/>, <paramref name="endUtc"/>],
    /// newest first.
    /// </summary>
    public static List<TraceFlagChange> DiffTraceFlagChanges(
        IReadOnlyList<TraceFlagSnapshot> snapshots, DateTime startUtc, DateTime endUtc) =>
        DiffTraceFlagChanges(snapshots, [], startUtc, endUtc);

    /// <summary>
    /// The same diff, with the collector's EMPTY runs as snapshots (#5633 item 19). A trace_flags run that finds no flag
    /// enabled stores no rows, so the rows alone never show the last flag being turned off. Each time in
    /// <paramref name="emptyRunTimes"/> is a SUCCESSFUL run that stored zero rows: it is a capture with no flags, so flags on
    /// followed by an empty run read as <c>disabled</c> at that run's time, and an empty run followed by a flag reads as
    /// <c>enabled</c>. A failed or missing run is never passed here (the caller reads only SUCCESS rows with
    /// <c>rows_collected = 0</c>), and a time that already holds flag rows is ignored: the rows are the better evidence.
    /// </summary>
    public static List<TraceFlagChange> DiffTraceFlagChanges(
        IReadOnlyList<TraceFlagSnapshot> snapshots, IEnumerable<DateTime> emptyRunTimes, DateTime startUtc, DateTime endUtc)
    {
        var changes = new List<TraceFlagChange>();
        var groups = snapshots.GroupBy(s => s.CaptureTime).ToDictionary(g => g.Key, g => g.ToList());
        foreach (var emptyAt in emptyRunTimes)
        {
            groups.TryAdd(emptyAt, []);
        }

        var byCapture = groups.OrderBy(g => g.Key).ToList();

        for (var i = 1; i < byCapture.Count; i++)
        {
            var changeTime = byCapture[i].Key;
            var previousCaptureTime = byCapture[i - 1].Key;
            if (changeTime <= startUtc || changeTime > endUtc)
            {
                continue;
            }

            var prevSnap = byCapture[i - 1].Value.GroupBy(s => s.TraceFlag).ToDictionary(g => g.Key, g => g.First());
            var curSnap = byCapture[i].Value.GroupBy(s => s.TraceFlag).ToDictionary(g => g.Key, g => g.First());

            foreach (var (flag, c) in curSnap)
            {
                if (!prevSnap.TryGetValue(flag, out var p))
                {
                    changes.Add(new TraceFlagChange(changeTime, flag, null, c.Status, c.IsGlobal, c.IsSession, "enabled", previousCaptureTime));
                }
                else if (p.Status != c.Status || p.IsGlobal != c.IsGlobal || p.IsSession != c.IsSession)
                {
                    changes.Add(new TraceFlagChange(changeTime, flag, p.Status, c.Status, c.IsGlobal, c.IsSession, "modified", previousCaptureTime));
                }
            }

            foreach (var (flag, p) in prevSnap)
            {
                if (!curSnap.ContainsKey(flag))
                {
                    changes.Add(new TraceFlagChange(changeTime, flag, p.Status, null, p.IsGlobal, p.IsSession, "disabled", previousCaptureTime));
                }
            }
        }

        return changes.OrderByDescending(c => c.ChangeTime).ThenBy(c => c.TraceFlag).ToList();
    }
}
