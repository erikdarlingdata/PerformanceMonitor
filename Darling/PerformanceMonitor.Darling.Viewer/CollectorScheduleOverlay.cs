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
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Pure store↔editor resolution for the Collector Schedule editor — builds the EFFECTIVE editable schedule
/// the grid shows (the same per-column layering the service's
/// <c>StoreConfigProvider.ResolveSchedule</c> applies: per-server override &gt; fleet override &gt; the shared
/// <see cref="CollectorScheduleDefaults"/> code default) and turns an edited schedule back into the sparse
/// override rows to persist. No WPF or I/O, so Darling.Tests exercise the round-trip without a live store.
/// </summary>
public static class CollectorScheduleOverlay
{
    /// <summary>What the Run at cell shows for a scope with no run-time row of its own: the scope falls through to the
    /// fleet row, or to no fixed time (#4938).</summary>
    public const string UseDefaultRunAtText = "Use default";

    /// <summary>What a server row's Run at cell shows for -1: no fixed time on this server, which stops a fleet-wide
    /// time (#4938). On the fleet row it is read as clearing the time, because the fleet has nothing to stop.</summary>
    public const string NoRunAtText = "None";

    /// <summary>The stored value for "no fixed time on this server", the V160 table's -1 (a server row only).</summary>
    private const int NoFixedRunTime = -1;

    /// <summary>
    /// The text the Run at cell holds for a stored value: none (and a value the V160 CHECK would refuse, which the
    /// service also reads as not set) is <see cref="UseDefaultRunAtText"/>, -1 is <see cref="NoRunAtText"/>, and a
    /// minute after midnight is <c>HH:MM</c> through the shared <see cref="CollectorRunTime.Format"/>.
    /// </summary>
    public static string FormatRunAt(int? runAtMinute) => runAtMinute switch
    {
        NoFixedRunTime => NoRunAtText,
        >= 0 and < 1440 => CollectorRunTime.Format(runAtMinute.Value),
        _ => UseDefaultRunAtText,
    };

    /// <summary>
    /// Reads what the Run at cell holds (#4938): blank, "Use default" or "default" is null (no value at this level),
    /// "None" is -1 (no fixed time), and a 24-hour <c>HH:MM</c> is its minutes after midnight, parsed by the shared
    /// <see cref="CollectorRunTime.TryParse"/>. Anything else is refused with the shared
    /// <see cref="CollectorRunTime.InvalidRunAtMessage"/> and a null minute. Surrounding spaces and letter case are
    /// ignored. Pure.
    /// </summary>
    public static bool TryParseRunAt(string? text, out int? minuteOfDay, out string error)
    {
        minuteOfDay = null;
        error = "";

        var trimmed = (text ?? "").Trim();
        if (trimmed.Length == 0
            || trimmed.Equals(UseDefaultRunAtText, StringComparison.OrdinalIgnoreCase)
            || trimmed.Equals("default", StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        if (trimmed.Equals(NoRunAtText, StringComparison.OrdinalIgnoreCase))
        {
            minuteOfDay = NoFixedRunTime;
            return true;
        }

        if (CollectorRunTime.TryParse(trimmed, out var minute))
        {
            minuteOfDay = minute;
            return true;
        }

        error = CollectorRunTime.InvalidRunAtMessage;
        return false;
    }

    /// <summary>
    /// The effective editable schedule for a scope: start from the code defaults, apply the fleet overrides
    /// (<c>server_id</c> NULL), then — when <paramref name="serverId"/> is a server — apply that server's
    /// overrides on top (each override's non-null column wins; a NULL column falls through). Editing the fleet
    /// scope (<paramref name="serverId"/> null) shows code-default-over-fleet; editing a server shows the full
    /// effective schedule it currently collects on.
    ///
    /// <para>The Run at cell (#4938) comes from the run-time table (<paramref name="runTimes"/>), not from the schedule
    /// rows, and is the one column that does NOT layer: it holds the edited scope's OWN stored value, so a server with no
    /// run-time row shows "Use default" and not the fleet's time. If the cell took the fleet's value, a save would write
    /// it into every server's run-time rows and "Use default" could never survive a save. A run time needs no schedule
    /// row: a collector at its default cadence with a run time of its own has a run-time row and no schedule row.</para>
    /// </summary>
    public static List<CollectorScheduleEditItem> BuildEffectiveSchedule(
        IReadOnlyList<CollectorScheduleRow> allOverrides, IReadOnlyList<CollectorRunTimeRow> runTimes, int? serverId)
    {
        ArgumentNullException.ThrowIfNull(allOverrides);
        ArgumentNullException.ThrowIfNull(runTimes);

        var schedule = CollectorSchedulePresets.BuildDefaultSchedule();

        ApplyScope(schedule, allOverrides.Where(o => o.ServerId is null), serverId is null);
        if (serverId is int sid)
        {
            ApplyScope(schedule, allOverrides.Where(o => o.ServerId == sid), true);
        }

        ApplyRunTimes(schedule, runTimes.Where(r => r.ServerId == serverId));

        return schedule;
    }

    /// <summary>The schedule rows alone, with no run times: every Run at cell reads "Use default". The shape released viewers
    /// have, kept so a caller that has no run-time rows (the schedule overlay's own tests, a store below V160) need not
    /// invent an empty list. The editor window passes the run times it read, through the overload above.</summary>
    public static List<CollectorScheduleEditItem> BuildEffectiveSchedule(
        IReadOnlyList<CollectorScheduleRow> allOverrides, int? serverId) =>
        BuildEffectiveSchedule(allOverrides, Array.Empty<CollectorRunTimeRow>(), serverId);

    /// <summary>Puts the edited scope's own run times on the grid items (#4938): a collector with a row in the scope shows
    /// it (<see cref="FormatRunAt"/>), and every other collector keeps "Use default". A row for a collector this build no
    /// longer defines is ignored, the way a schedule row for one is.</summary>
    private static void ApplyRunTimes(List<CollectorScheduleEditItem> schedule, IEnumerable<CollectorRunTimeRow> scopeRunTimes)
    {
        foreach (var runTime in scopeRunTimes)
        {
            var item = schedule.FirstOrDefault(s => s.Name.Equals(runTime.CollectorName, StringComparison.OrdinalIgnoreCase));
            if (item is not null)
            {
                item.RunAtText = FormatRunAt(runTime.RunAtMinute);
            }
        }
    }

    private static void ApplyScope(List<CollectorScheduleEditItem> schedule, IEnumerable<CollectorScheduleRow> scopeRows, bool editedScope)
    {
        foreach (var row in scopeRows)
        {
            var item = schedule.FirstOrDefault(s => s.Name.Equals(row.CollectorName, StringComparison.OrdinalIgnoreCase));
            if (item is null)
            {
                continue; /* An override for a collector this build no longer defines — ignore it. */
            }

            if (row.FrequencyMinutes is int freq)
            {
                item.FrequencyMinutes = freq;
            }

            if (row.RetentionDays is int retention)
            {
                /* #11043: a stored retention under the baseline window, for a collector the anomaly baselines read raw, is what the
                   purge raises to the window, so the grid shows the days the store keeps and a Save writes them. Leaving the stored 7 on
                   the grid would show a setting that is not in force and ValidateSchedule would refuse every unrelated Save. A row stored
                   above the ten-year cap (the store's cap constraint is NOT VALID) loads as the cap for the same reason. */
                item.RetentionDays = Math.Min(
                    Math.Max(retention, CollectorScheduleBounds.RetentionFloorDays(item.Name)),
                    CollectorScheduleDefaults.MaxRetentionDays);
            }

            /* V125 (#3477): the scope layers the way its column resolves — NULL falls through (the
               fleet value already applied stays), a non-null value (INCLUDING empty, the explicit
               "no scope") overwrites. Same reading as StoreConfigProvider.ResolveDatabaseScope. */
            if (row.Databases is not null)
            {
                item.DatabasesText = FormatDatabases(row.Databases);
            }

            /* V206 (#6227): a NULL enabled is "inherit", so it leaves the value the lower layer set. On the scope being edited it
               is remembered, so the Save writes NULL back instead of freezing what it inherits. */
            if (row.Enabled is bool enabled)
            {
                item.Enabled = enabled;
            }
            else if (editedScope)
            {
                item.EnabledInherited = true;
            }
        }
    }

    /// <summary>Comma-joined for the grid — the Settings window's excluded-databases format.</summary>
    public static string FormatDatabases(IReadOnlyList<string> databases) => string.Join(", ", databases);

    /// <summary>Parses the grid's comma-separated scope exactly the way the Settings window parses
    /// excluded databases (split on comma, trim, drop blanks) — one entry discipline for the two
    /// instruments that must agree on what a name is.</summary>
    public static List<string> ParseDatabases(string? text) => CollectorDatabaseScope.Parse(text);

    /// <summary>
    /// Enforces what the store and the collection pipeline can honor before the write, so a bad value
    /// surfaces as a friendly message rather than a raw Postgres error or silent bad data: the V17 CHECK
    /// constraints (frequency &gt;= 0, retention &gt;= 1) plus the delta gap-policy cadence cap (#3532) —
    /// a delta-family collector past <see cref="CollectorDeltaCalculator.MaxDeltaFrequencyMinutes"/> would
    /// exceed <see cref="CollectorDeltaCalculator.DefaultMaxGapSeconds"/> every cycle and record permanent
    /// zeros (the service's <c>StoreConfigProvider.ResolveSchedule</c> refuses such a row too, by falling
    /// through to the default). Pure, so Darling.Tests exercise it without a Window.
    /// </summary>
    public static bool ValidateSchedule(IReadOnlyList<CollectorScheduleEditItem> edited, out string error) =>
        ValidateSchedule(edited, null, Array.Empty<CollectorScheduleRow>(), out error);

    /// <summary>
    /// <see cref="ValidateSchedule(IReadOnlyList{CollectorScheduleEditItem}, out string)"/> for one scope of the Save: a typed run time
    /// is judged on the frequency the Save writes for that scope (#11037). At a server scope a collector the fleet row gives a
    /// frequency keeps the grid's frequency as an explicit value (<see cref="ToServerOverrideRows"/>), so a <c>server_config</c> row
    /// held at 60 under a fleet frequency is hourly and its run time is refused. <paramref name="scheduleRows"/> is every schedule
    /// row the editor read. A fleet scope (<paramref name="serverId"/> null) has no fleet layer under it.
    /// </summary>
    public static bool ValidateSchedule(
        IReadOnlyList<CollectorScheduleEditItem> edited, int? serverId, IReadOnlyList<CollectorScheduleRow> scheduleRows, out string error)
    {
        ArgumentNullException.ThrowIfNull(edited);
        ArgumentNullException.ThrowIfNull(scheduleRows);
        var fleetFrequency = serverId is null ? new HashSet<string>() : FleetFrequencyCollectors(scheduleRows);

        foreach (var item in edited)
        {
            /* #6227: the bounds are CollectorScheduleBounds', the ones the service's collector-schedule commands (and so the MCP tools)
               refuse by, so a value this window accepts is a value they accept and the reverse. */
            if (CollectorScheduleBounds.FrequencyError(item.Name, item.FrequencyMinutes) is string frequencyError)
            {
                error = frequencyError;
                return false;
            }

            if (CollectorScheduleBounds.RetentionError(item.Name, item.RetentionDays) is string retentionError)
            {
                error = retentionError;
                return false;
            }

            /* #4938: the run time. The text is the shared one, so the viewer, the CLI and the service's warning
               say one thing. "None" and "Use default" are never refused, because clearing is the remedy the
               whole-day refusal names; a time is refused only when the collector's interval is not whole days
               (an on-load collector re-runs daily, so it is judged as a daily one). */
            if (!TryParseRunAt(item.RunAtText, out var runAt, out var runAtError))
            {
                error = $"'{item.Name}': {runAtError}";
                return false;
            }

            if (runAt is >= 0)
            {
                var interval = RunAtIntervalMinutes(item.Name, item.FrequencyMinutes, fleetFrequency.Contains(item.Name));
                if (!CollectorRunTime.AllowsRunAt(interval))
                {
                    error = CollectorRunTime.IntervalRefusalMessage(item.Name, interval);
                    return false;
                }
            }
        }

        error = "";
        return true;
    }

    /// <summary>
    /// #11009: the interval a typed run time is judged on. The editor holds effective values, so a frequency equal to the
    /// collector's shipped default is a row that sets none (the fleet Save writes no frequency for it). That row resolves through
    /// <see cref="CollectorScheduleDefaults.ResolveFrequencyMinutes(string, int?, int?, bool)"/> with the run time counted as set, so
    /// a <c>server_config</c> row left at the hourly default is daily at that time, as the CLI, the MCP tool and the store read it.
    /// A frequency that differs from the default is explicit and is judged as it is.
    /// </summary>
    public static int RunAtIntervalMinutes(string collector, int frequencyMinutes) =>
        RunAtIntervalMinutes(collector, frequencyMinutes, fleetSetsFrequency: false);

    /// <summary>
    /// #11037: the interval a run time is judged on, from the frequency the Save writes (<see cref="WritesNoFrequency"/>, the
    /// rule <see cref="FrequencyToWrite"/> writes by). A row that writes no frequency resolves through the shipped default with
    /// the run time counted as set. A row that writes its frequency is judged on it, so a server's <c>server_config</c> row at
    /// 60 under a fleet row that sets a frequency (<paramref name="fleetSetsFrequency"/>) is judged hourly.
    /// </summary>
    public static int RunAtIntervalMinutes(string collector, int frequencyMinutes, bool fleetSetsFrequency) =>
        CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(
            WritesNoFrequency(collector, frequencyMinutes, fleetSetsFrequency)
                ? CollectorScheduleDefaults.ResolveFrequencyMinutes(collector, null, null, runAtSet: true)
                : frequencyMinutes);

    /// <summary>#11037: true when the fleet row in <paramref name="scheduleRows"/> sets a frequency for
    /// <paramref name="collector"/> and <paramref name="serverId"/> names a server, the case where the server's interval is an
    /// explicit value: a server's row keeps its frequency (<see cref="ToServerOverrideRows"/>), and a server on "Use default
    /// schedule" runs at the fleet's.</summary>
    public static bool FleetSetsFrequency(string collector, int? serverId, IReadOnlyList<CollectorScheduleRow> scheduleRows)
    {
        ArgumentNullException.ThrowIfNull(scheduleRows);
        return serverId is not null && FleetFrequencyCollectors(scheduleRows).Contains(collector);
    }

    /// <summary>
    /// #11009: the schedule rows with each row's run time of day laid on it, for the reads that resolve a collector's interval
    /// (<see cref="CollectorScheduleDefaults.ResolveEffectiveIntervalMinutes{T}"/>). A run time lives in its own table, so a
    /// <c>server_config</c> row that sets only a run time has no schedule row, and the interval read has to see it or it reads
    /// the hourly default for a collector that runs daily. A run time with no schedule row of its scope becomes a row that
    /// sets no frequency.
    /// </summary>
    public static IReadOnlyList<CollectorScheduleRow> WithRunTimes(
        IReadOnlyList<CollectorScheduleRow> schedules, IReadOnlyList<CollectorRunTimeRow> runTimes)
    {
        ArgumentNullException.ThrowIfNull(schedules);
        ArgumentNullException.ThrowIfNull(runTimes);
        if (runTimes.Count == 0)
        {
            return schedules;
        }

        var byScope = runTimes
            .GroupBy(r => (r.ServerId, Name: r.CollectorName.ToUpperInvariant()))
            .ToDictionary(g => g.Key, g => g.Last().RunAtMinute);
        var merged = new List<CollectorScheduleRow>(schedules.Count);
        var used = new HashSet<(int? ServerId, string Name)>();
        foreach (var row in schedules)
        {
            var key = (row.ServerId, Name: row.CollectorName.ToUpperInvariant());
            if (byScope.TryGetValue(key, out var runAt))
            {
                used.Add(key);
                merged.Add(row with { RunAtMinute = runAt });
            }
            else
            {
                merged.Add(row);
            }
        }

        foreach (var (key, runAt) in byScope)
        {
            if (!used.Contains(key))
            {
                merged.Add(new CollectorScheduleRow(key.ServerId, key.Name.ToLowerInvariant(), null, null, null, null, runAt));
            }
        }

        return merged;
    }

    /// <summary>True when the store holds any schedule row for this server (the released rule, with no run-time rows to count).</summary>
    public static bool ServerHasOverride(IReadOnlyList<CollectorScheduleRow> allOverrides, int serverId) =>
        ServerHasOverride(allOverrides, Array.Empty<CollectorRunTimeRow>(), serverId);

    /// <summary>True when the store holds any override row for this server, a schedule row or a run-time row (the editor's
    /// "custom vs. use default" initial state). A server that has only a run time of its own (set from the command line, say,
    /// which writes no schedule row) is custom, so the editor shows that run time instead of the fleet's (#4938).</summary>
    public static bool ServerHasOverride(
        IReadOnlyList<CollectorScheduleRow> allOverrides, IReadOnlyList<CollectorRunTimeRow> runTimes, int serverId)
    {
        ArgumentNullException.ThrowIfNull(allOverrides);
        ArgumentNullException.ThrowIfNull(runTimes);
        return allOverrides.Any(o => o.ServerId == serverId) || runTimes.Any(r => r.ServerId == serverId);
    }

    /// <summary>
    /// The SPARSE fleet override rows to persist: one explicit row per collector that differs from its code
    /// default (frequency, retention, or disabled) — collectors matching the default emit no row, so the fleet
    /// scope stays sparse and un-set collectors fall through to the code default.
    /// </summary>
    public static List<CollectorScheduleRow> ToFleetOverrideRows(IReadOnlyList<CollectorScheduleEditItem> edited)
    {
        ArgumentNullException.ThrowIfNull(edited);

        var rows = new List<CollectorScheduleRow>();
        foreach (var item in edited)
        {
            if (!CollectorScheduleDefaults.All.TryGetValue(item.Name, out var def))
            {
                continue; /* Not a known collector — never persist an override for it. */
            }

            /* #2064: compare Enabled to the collector's DEFAULT, not to bare true. The old test
               skipped the row whenever the item was enabled at default frequency/retention — so
               ENABLING a default-OFF collector (long_query_completions) at fleet scope wrote
               NOTHING and silently never took effect, while the same edit at SERVER scope (which
               writes every row unconditionally) did. That asymmetry is the #2061 report. */
            var databases = ParseDatabases(item.DatabasesText);

            /* #3477: a non-empty scope is an override in its own right — a collector at default
               cadence scoped to one database must still write its fleet row, or the scope silently
               never takes effect (the #2064/#2061 skipped-row failure, one column over). */
            /* #4938: a run time is not an override of THIS table. It has its own table (ToRunTimeChanges), so a
               collector left at its default cadence with a fleet run time writes no schedule row. */
            if (item.FrequencyMinutes == def.FrequencyMinutes
                && item.RetentionDays == def.RetentionDays
                && item.Enabled == def.DefaultEnabled
                && databases.Count == 0)
            {
                continue; /* Matches the code default — no override row (keeps the table sparse). */
            }

            /* A blank scope on a fleet row writes NULL, not an empty array: at fleet level there is
               no lower layer to opt back out of, and NULL is this table's "column not overridden". */
            rows.Add(new CollectorScheduleRow(
                null, item.Name, FrequencyToWrite(item, lowerLayerSetsFrequency: false), item.RetentionDays, item.EnabledInherited ? null : item.Enabled,
                databases.Count > 0 ? databases : null));
        }

        return rows;
    }

    /// <summary>
    /// #11009: the frequency a row writes. A collector whose shipped cadence a run time turns daily (<c>server_config</c>), left at
    /// that shipped cadence, writes no frequency when no layer under the row sets one: an explicit 60 would be hourly with a run
    /// time, which the service refuses (it drops the run time), though <see cref="ValidateSchedule"/> accepted it. NULL falls through
    /// to the shipped default, which resolves daily when a run time is in effect (typed on the row, or inherited from the fleet)
    /// and hourly when none is (no run time anywhere, or a server cell of "None", which stops the fleet's), the same as the grid
    /// shows, so the write needs no knowledge of the run time. A lower layer that sets a frequency keeps the explicit value, so
    /// a server held at 60 under a fleet row of 120 stays at 60, and <see cref="ValidateSchedule(IReadOnlyList{CollectorScheduleEditItem}, int?, IReadOnlyList{CollectorScheduleRow}, out string)"/>
    /// refuses a run time typed on it (#11037). Every other row writes the grid's value.
    /// </summary>
    /// <param name="lowerLayerSetsFrequency">The fleet row sets a frequency for this collector (always false at fleet scope,
    /// which has no layer under it but the shipped default).</param>
    private static int? FrequencyToWrite(CollectorScheduleEditItem item, bool lowerLayerSetsFrequency) =>
        WritesNoFrequency(item.Name, item.FrequencyMinutes, lowerLayerSetsFrequency) ? null : item.FrequencyMinutes;

    /// <summary>#11009: the row writes no frequency (<see cref="FrequencyToWrite"/>), and <see cref="RunAtIntervalMinutes(string, int, bool)"/>
    /// judges its run time by the same test (#11037).</summary>
    private static bool WritesNoFrequency(string collector, int frequencyMinutes, bool lowerLayerSetsFrequency) =>
        !lowerLayerSetsFrequency
        && CollectorScheduleDefaults.All.TryGetValue(collector, out var def)
        && frequencyMinutes == def.FrequencyMinutes
        && CollectorScheduleDefaults.ResolveFrequencyMinutes(collector, null, null, runAtSet: true) != def.FrequencyMinutes;

    /// <summary>The collectors for which the fleet row in <paramref name="scheduleRows"/> sets a frequency (#11009).</summary>
    private static HashSet<string> FleetFrequencyCollectors(IReadOnlyList<CollectorScheduleRow> scheduleRows) =>
        scheduleRows
            .Where(r => r.ServerId is null && r.FrequencyMinutes is not null)
            .Select(r => r.CollectorName)
            .ToHashSet(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// The full PER-SERVER override rows to persist: one explicit row per known collector (a full snapshot,
    /// matching Lite's per-server schedule model) so the server collects on EXACTLY the shown schedule
    /// regardless of the fleet layer — WYSIWYG. Used only when the server is "custom" (not using defaults).
    /// <paramref name="scheduleRows"/> is every schedule row the editor read: its fleet rows say which collectors the fleet gives
    /// a frequency (#11009, <see cref="FrequencyToWrite"/>).
    /// </summary>
    public static List<CollectorScheduleRow> ToServerOverrideRows(
        IReadOnlyList<CollectorScheduleEditItem> edited, int serverId, IReadOnlyList<CollectorScheduleRow> scheduleRows)
    {
        ArgumentNullException.ThrowIfNull(edited);
        ArgumentNullException.ThrowIfNull(scheduleRows);
        var fleetFrequency = FleetFrequencyCollectors(scheduleRows);

        return edited
            .Where(item => CollectorScheduleDefaults.All.ContainsKey(item.Name))
            /* #3477: WYSIWYG holds for the scope column too — a blank box writes the EXPLICIT empty
               array (not NULL), so a customizing server collects exactly the shown scope and a
               fleet-level scope cannot bleed through a server whose grid shows none. The empty/NULL
               distinction is the resolver's documented contract. */
            /* #4938: the run time does not ride these rows (ToRunTimeChanges writes it to its own table), so this Save
               carries no run time and leaves every one as it was. */
            /* Retention is a fleet setting: the purge and the resolver read it from the fleet row, and the Keep (days) cell is
               read-only at a server scope, so a per-server row carries NULL here (the MCP tools and CLI refuse a per-server
               retention for the same reason). Writing the grid's value would store today's fleet retention on every row. A
               load of such a row leaves the fleet value on the grid (ApplyScope skips a NULL retention). */
            .Select(item => new CollectorScheduleRow(
                serverId, item.Name, FrequencyToWrite(item, fleetFrequency.Contains(item.Name)), null, item.EnabledInherited ? null : item.Enabled,
                ParseDatabases(item.DatabasesText)))
            .ToList();
    }

    /// <summary>
    /// The run-time table changes that make the store match the edited grid for one scope (#4938), each of them a statement
    /// of its own, written in the Save's transaction (<see cref="ViewerDataService.SaveCollectorScheduleAsync"/>): only the collectors whose time differs from
    /// what <paramref name="runTimes"/> holds for the scope, so a Save that did not touch a run time writes none and does not
    /// reload the service for it.
    ///
    /// <para>A cell that is "Use default" means no row at this level (a delete, when there is one); a time is an upsert; "None"
    /// is -1 on a server row, which stops a fleet-wide time for that server only, and on the fleet scope it is read as no row
    /// because the fleet has nothing to stop (the CHECK refuses -1 there). A server scope that "uses the default schedule"
    /// (<paramref name="usesDefault"/>) deletes every run-time row the server has, so the server follows the fleet again; a cell
    /// that does not parse is left to <see cref="ValidateSchedule"/> and changes nothing. A collector this build does not
    /// define is never written. A stored row is deleted by the name it is stored under, so a row an older writer left in a
    /// different letter case is removed too. Pure.</para>
    /// </summary>
    public static List<CollectorRunTimeChange> ToRunTimeChanges(
        IReadOnlyList<CollectorScheduleEditItem> edited, IReadOnlyList<CollectorRunTimeRow> runTimes, int? serverId, bool usesDefault) =>
        ToRunTimeChanges(edited, runTimes, serverId, usesDefault, clearScope: false);

    /// <summary>
    /// The same changes for a Save that is also a schedule Reset (<paramref name="clearScope"/>, #4938): the Save deletes every
    /// run-time row of the scope itself, ahead of these changes (<see cref="ViewerDataService.SaveCollectorScheduleAsync(int?, IEnumerable{CollectorScheduleRow}, IReadOnlyList{CollectorRunTimeChange}, bool, CancellationToken)"/>),
    /// so nothing is stored for the scope by the time they run: no delete is needed for a "Use default" cell, and every time the
    /// grid holds is an insert, including one the window showed before the Reset and the grid still holds. Pure.
    /// </summary>
    public static List<CollectorRunTimeChange> ToRunTimeChanges(
        IReadOnlyList<CollectorScheduleEditItem> edited, IReadOnlyList<CollectorRunTimeRow> runTimes, int? serverId, bool usesDefault, bool clearScope)
    {
        ArgumentNullException.ThrowIfNull(edited);
        ArgumentNullException.ThrowIfNull(runTimes);

        var changes = new List<CollectorRunTimeChange>();
        var stored = clearScope ? new List<CollectorRunTimeRow>() : runTimes.Where(r => r.ServerId == serverId).ToList();

        foreach (var item in edited)
        {
            if (!CollectorScheduleDefaults.All.ContainsKey(item.Name))
            {
                continue; /* Not a known collector — never persist a run time for it. */
            }

            int? wanted;
            if (usesDefault)
            {
                wanted = null;
            }
            else if (!TryParseRunAt(item.RunAtText, out wanted, out _))
            {
                continue;
            }
            else if (serverId is null && wanted == NoFixedRunTime)
            {
                wanted = null;
            }

            var current = stored.Where(r => r.CollectorName.Equals(item.Name, StringComparison.OrdinalIgnoreCase)).ToList();
            if (wanted is int minute)
            {
                if (current.Count == 0 || current.Any(r => r.RunAtMinute != minute))
                {
                    changes.Add(new CollectorRunTimeChange(serverId, item.Name, minute));
                }
            }
            else
            {
                foreach (var row in current)
                {
                    changes.Add(new CollectorRunTimeChange(serverId, row.CollectorName, null));
                }
            }
        }

        return changes;
    }

    /// <summary>Why a Save is refused when the schedule read failed (#4938): the window then shows the code defaults for the scope,
    /// and the Save replaces the scope's stored rows with what it shows.</summary>
    public const string SchedulesUnreadRefusal =
        "The collector schedules could not be read, so this window cannot tell what is stored, and a Save would replace it with what is shown. " +
        "Nothing was saved. Close this window and open it again to read them.";

    /// <summary>Why a Save is refused when the run-time read failed and the Save would have to write a run time (#4938): a time typed
    /// into a Run at cell, or a Reset to Defaults, which also clears every run time.</summary>
    public const string RunTimesUnreadRefusal =
        "The run times could not be read, so none can be saved or cleared now (a time typed into a Run at cell, or Reset to Defaults, which clears them). " +
        "Nothing was saved. Close this window and open it again to read them, then try again.";

    /// <summary>
    /// What one Save sends for a scope (#4938), worked out from what the window holds and from which of its reads worked: no
    /// successful read, no write of what it would have shown. The schedule rows are a replace of the whole scope, so after a failed
    /// schedule read the Save is refused (<see cref="SchedulesUnreadRefusal"/>), because it would delete the rows it never showed.
    /// After a failed run-time read the schedule is saved as usual and the Save sends NO run-time change: no upsert, no delete, and
    /// not the clear that a Reset or a server on "Use default schedule" otherwise sends. That matters most for a server whose only
    /// override is a run-time row, which the failed read shows as a server on the default. A Save that would have to write a run time
    /// the user asked for (a time typed into a cell, or a Reset) is refused instead of dropping it silently
    /// (<see cref="RunTimesUnreadRefusal"/>). <paramref name="scheduleRows"/> is every schedule row the window read, for the fleet
    /// frequencies a per-server row must not undo (#11009). Pure.
    /// </summary>
    public static CollectorScheduleSavePlan BuildSavePlan(
        IReadOnlyList<CollectorScheduleEditItem> edited, IReadOnlyList<CollectorRunTimeRow> runTimes, int? serverId,
        bool usesDefault, bool resetToDefaults, bool schedulesRead, bool runTimesRead, IReadOnlyList<CollectorScheduleRow> scheduleRows)
    {
        ArgumentNullException.ThrowIfNull(edited);
        ArgumentNullException.ThrowIfNull(runTimes);
        ArgumentNullException.ThrowIfNull(scheduleRows);

        if (!schedulesRead)
        {
            return CollectorScheduleSavePlan.Refused(SchedulesUnreadRefusal);
        }

        if (!runTimesRead && (resetToDefaults || (!usesDefault && edited.Any(HoldsARunTime))))
        {
            return CollectorScheduleSavePlan.Refused(RunTimesUnreadRefusal);
        }

        var clearRunTimes = runTimesRead && (resetToDefaults || usesDefault);
        var runTimeChanges = runTimesRead
            ? ToRunTimeChanges(edited, runTimes, serverId, usesDefault, clearRunTimes)
            : new List<CollectorRunTimeChange>();
        var rows = serverId is int server
            ? (usesDefault ? new List<CollectorScheduleRow>() : ToServerOverrideRows(edited, server, scheduleRows))
            : ToFleetOverrideRows(edited);

        return new CollectorScheduleSavePlan(null, rows, runTimeChanges, clearRunTimes);
    }

    /// <summary>Why a Save is refused when rows it writes, or the fleet rows it is checked against, changed after the window read them
    /// (#11044, #11130): the schedule rows of the scope, the fleet rows under a server's own rows (which that Save does not write),
    /// and the run-time rows the Save writes. A Save judged on the old rows would overwrite another session's change, or store a time
    /// the service then drops.</summary>
    public const string FleetRowsChangedRefusal =
        "The schedule or run times this Save writes, or the fleet-wide default schedule it is checked against, were changed after this window read them (by another session or tool). " +
        "Nothing was saved. Close this window and open it again to read the current schedules.";

    /// <summary>
    /// The Save's decision (#11044, #11130): the stored schedule rows are read again at Save, and the Save is refused
    /// (<see cref="FleetRowsChangedRefusal"/>) when the rows of <see cref="ScheduleScope"/> differ from <paramref name="scheduleRows"/>,
    /// the ones the window read and shows. Then the edited rows are checked
    /// (<see cref="ValidateSchedule(IReadOnlyList{CollectorScheduleEditItem}, int?, IReadOnlyList{CollectorScheduleRow}, out string)"/>,
    /// skipped for a server on "Use default schedule", which inserts no row) and the plan is <see cref="BuildSavePlan"/>'s. A plan that
    /// writes a run-time change, or clears the scope's run times, reads the run times again too, and is refused in the same words
    /// when a run-time row it writes (<see cref="WrittenRunTimes"/>) differs from <paramref name="runTimes"/>. A re-read that fails,
    /// does not finish within <paramref name="readBound"/> or is cancelled through <paramref name="cancellationToken"/> refuses too:
    /// no successful read, no write.
    /// </summary>
    public static async Task<CollectorScheduleSavePlan> PlanSaveAsync(
        IReadOnlyList<CollectorScheduleEditItem> edited, IReadOnlyList<CollectorRunTimeRow> runTimes, int? serverId,
        bool usesDefault, bool resetToDefaults, bool schedulesRead, bool runTimesRead, IReadOnlyList<CollectorScheduleRow> scheduleRows,
        Func<CancellationToken, Task<List<CollectorScheduleRow>>> readSchedules,
        Func<CancellationToken, Task<List<CollectorRunTimeRow>>> readRunTimes, TimeSpan readBound, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(edited);
        ArgumentNullException.ThrowIfNull(runTimes);
        ArgumentNullException.ThrowIfNull(scheduleRows);
        ArgumentNullException.ThrowIfNull(readSchedules);
        ArgumentNullException.ThrowIfNull(readRunTimes);

        if (schedulesRead)
        {
            List<CollectorScheduleRow> stored;
            try
            {
                stored = await readSchedules(cancellationToken).WaitAsync(readBound, cancellationToken).ConfigureAwait(true);
            }
            catch (Exception ex)
            {
                return CollectorScheduleSavePlan.Refused(ReReadRefusal(ex, readBound));
            }

            if (!SameRows(scheduleRows, stored, ScheduleScope(serverId, usesDefault)))
            {
                return CollectorScheduleSavePlan.Refused(FleetRowsChangedRefusal);
            }

            if (!usesDefault && !ValidateSchedule(edited, serverId, scheduleRows, out var error))
            {
                return CollectorScheduleSavePlan.Refused(error);
            }
        }

        var plan = BuildSavePlan(edited, runTimes, serverId, usesDefault, resetToDefaults, schedulesRead, runTimesRead, scheduleRows);
        if (plan.Refusal is not null || (plan.RunTimeChanges.Count == 0 && !plan.ClearRunTimes))
        {
            return plan;
        }

        List<CollectorRunTimeRow> storedRunTimes;
        try
        {
            storedRunTimes = await readRunTimes(cancellationToken).WaitAsync(readBound, cancellationToken).ConfigureAwait(true);
        }
        catch (Exception ex)
        {
            return CollectorScheduleSavePlan.Refused(ReReadRefusal(ex, readBound));
        }

        if (!SameRunTimes(runTimes, storedRunTimes, WrittenRunTimes(plan, serverId)))
        {
            return CollectorScheduleSavePlan.Refused(FleetRowsChangedRefusal);
        }

        return plan;
    }

    /// <summary>The refusal of a Save whose re-read failed. A hung read (the bound) and a cancelled one refuse in the same words as a
    /// failed one, and the window re-enables Save.</summary>
    private static string ReReadRefusal(Exception ex, TimeSpan readBound)
    {
        var reason = ex switch
        {
            TimeoutException => $"the read did not finish within {readBound.TotalSeconds.ToString("0.###", CultureInfo.InvariantCulture)} seconds.",
            OperationCanceledException => "the read was cancelled.",
            _ => ex.Message,
        };
        return $"Could not read the schedules again before saving: {reason} Nothing was saved.";
    }

    /// <summary>
    /// The schedule rows a Save compares at its re-read (#11130), by their <c>server_id</c>. A fleet Save writes the fleet rows. A
    /// server's own Save writes that server's rows, and its rows and its run-time check read the fleet rows under them (#11044,
    /// <see cref="ToServerOverrideRows"/>), so both are compared. A server on "Use default schedule" checks no row, but its Save
    /// replaces that server's scope with no rows, which deletes every schedule row the server has, so that server's rows are
    /// compared and a fleet row never refuses it.
    /// </summary>
    internal static Func<int?, bool> ScheduleScope(int? serverId, bool usesDefault)
    {
        if (serverId is not int server)
        {
            return id => id is null;
        }

        if (usesDefault)
        {
            return id => id == server;
        }

        return id => id is null || id == server;
    }

    /// <summary>The run-time rows a plan writes (#11130): every row of the scope when it clears them, else the rows of the scope
    /// for each collector it changes, collector names ignoring case.</summary>
    internal static Func<CollectorRunTimeRow, bool> WrittenRunTimes(CollectorScheduleSavePlan plan, int? serverId)
    {
        ArgumentNullException.ThrowIfNull(plan);
        var changed = plan.RunTimeChanges.Select(c => c.CollectorName).ToHashSet(StringComparer.OrdinalIgnoreCase);
        return r => r.ServerId == serverId && (plan.ClearRunTimes || changed.Contains(r.CollectorName));
    }

    /// <summary>True when both lists hold the same run-time rows that <paramref name="inScope"/> takes, in any order, collector
    /// names ignoring case.</summary>
    internal static bool SameRunTimes(
        IReadOnlyList<CollectorRunTimeRow> read, IReadOnlyList<CollectorRunTimeRow> stored, Func<CollectorRunTimeRow, bool> inScope)
    {
        List<string> Keys(IReadOnlyList<CollectorRunTimeRow> rows) => rows
            .Where(inScope)
            .Select(r => string.Join("|",
                r.ServerId?.ToString(CultureInfo.InvariantCulture) ?? "-",
                r.CollectorName.ToUpperInvariant(),
                r.RunAtMinute.ToString(CultureInfo.InvariantCulture)))
            .OrderBy(k => k, StringComparer.Ordinal)
            .ToList();

        return Keys(read).SequenceEqual(Keys(stored), StringComparer.Ordinal);
    }

    /// <summary>True when both lists hold the same schedule rows whose <c>server_id</c> <paramref name="inScope"/> takes, in any
    /// order, collector names ignoring case.</summary>
    internal static bool SameRows(
        IReadOnlyList<CollectorScheduleRow> read, IReadOnlyList<CollectorScheduleRow> stored, Func<int?, bool> inScope)
    {
        List<string> Keys(IReadOnlyList<CollectorScheduleRow> rows) => rows
            .Where(r => inScope(r.ServerId))
            .Select(r => string.Join("|",
                r.ServerId?.ToString(CultureInfo.InvariantCulture) ?? "-",
                r.CollectorName.ToUpperInvariant(),
                r.FrequencyMinutes?.ToString(CultureInfo.InvariantCulture) ?? "-",
                r.RetentionDays?.ToString(CultureInfo.InvariantCulture) ?? "-",
                r.Enabled is bool enabled ? (enabled ? "1" : "0") : "-",
                r.Databases is null ? "-" : string.Join("\u001f", r.Databases),
                r.RunAtMinute?.ToString(CultureInfo.InvariantCulture) ?? "-"))
            .OrderBy(k => k, StringComparer.Ordinal)
            .ToList();

        return Keys(read).SequenceEqual(Keys(stored), StringComparer.Ordinal);
    }

    /// <summary>True when the Run at cell holds a time or "None", that is anything but "Use default" (a cell that does not parse is
    /// left to <see cref="ValidateSchedule"/>).</summary>
    private static bool HoldsARunTime(CollectorScheduleEditItem item) =>
        TryParseRunAt(item.RunAtText, out var minute, out _) && minute is not null;

    /// <summary>
    /// The status line after "Apply Default to All Servers" (#4938), with the per-server schedule overrides and the per-server run
    /// times it removed counted apart and each named, singular or plural: "Reset 2 per-server run times", or "Reset 1 per-server
    /// schedule override and 2 per-server run times". Two run times are never reported as two schedule overrides. Pure.
    /// </summary>
    public static string FormatResetStatus(CollectorScheduleResetCounts removed)
    {
        ArgumentNullException.ThrowIfNull(removed);

        var parts = new List<string>();
        if (removed.ScheduleOverrides > 0)
        {
            parts.Add(string.Create(CultureInfo.InvariantCulture,
                $"{removed.ScheduleOverrides} per-server schedule {(removed.ScheduleOverrides == 1 ? "override" : "overrides")}"));
        }

        if (removed.RunTimes > 0)
        {
            parts.Add(string.Create(CultureInfo.InvariantCulture,
                $"{removed.RunTimes} per-server run {(removed.RunTimes == 1 ? "time" : "times")}"));
        }

        return parts.Count == 0
            ? "No per-server overrides to reset: every server already follows the fleet default."
            : $"Reset {string.Join(" and ", parts)}: every server now follows the fleet default.";
    }
}

/// <summary>
/// What one Save of the Collector Schedules window sends (#4938), from <see cref="CollectorScheduleOverlay.BuildSavePlan"/>: the
/// scope's schedule rows, the run-time changes, and whether the Save also clears the scope's run-time rows. A non-null
/// <see cref="Refusal"/> means the Save is refused with that text and nothing at all is sent.
/// </summary>
public sealed record CollectorScheduleSavePlan(
    string? Refusal,
    IReadOnlyList<CollectorScheduleRow> Rows,
    IReadOnlyList<CollectorRunTimeChange> RunTimeChanges,
    bool ClearRunTimes)
{
    /// <summary>A Save that is refused: nothing to write.</summary>
    internal static CollectorScheduleSavePlan Refused(string refusal) =>
        new(refusal, Array.Empty<CollectorScheduleRow>(), Array.Empty<CollectorRunTimeChange>(), false);
}
