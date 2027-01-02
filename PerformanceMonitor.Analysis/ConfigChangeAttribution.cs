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
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The <c>CONFIG_CHANGED</c> finding (#3653), shared by both SKUs: when configuration changed inside the pass window, compare
/// the hours before with the hours after and say what moved, or that nothing did. Not a causal test.
/// <para>There is no change table: a change is derived from consecutive <c>server_config</c> snapshots (#11009), so its time is
/// the capture that first observed it (#11030), unless the default trace dates it (<see cref="ResolveTraceAnchor"/>, #3740).
/// Settings changed between the same two captures share one compare.</para>
/// <para>One fact keyed <see cref="FactKey"/>, because the engine keeps the first fact per key. It is appended after scoring,
/// or <c>ScoreAll</c> would zero it. <see cref="InformationSeverity"/> attributes without accusing and never e-mails.</para>
/// <para>Server, database and trace-flag changes observed at one connect are one event (<see cref="MergeSameConnectEvents"/>).
/// Only server changes have a trace anchor: the collector drops or cannot read the trace events of the other two.</para>
/// <para><c>log_reuse_wait_desc</c> is excluded as not a configuration (<see cref="IsAttributableDatabaseSetting"/>). The trace
/// flags collector writes no row for zero flags, so callers pass its empty successful runs as snapshots (#5633).</para>
/// </summary>
public static class ConfigChangeAttribution
{
    /// <summary>The fact key and the finding's root key. Named by the Q2 ruling.</summary>
    public const string FactKey = "CONFIG_CHANGED";

    /// <summary>The existing <c>"config"</c> source — <c>FactScorer.KnownSources</c> is a census of every
    /// <c>Source = "..."</c> literal in the three analysis assemblies, and a new spelling would fail it.</summary>
    public const string FactSource = "config";

    /// <summary>The Information root: inside the readers' INFO band, below every standing-misconfiguration advisory base, above 0 so the story roots and survives the mute filter.</summary>
    public const double InformationSeverity = 0.25;

    /// <summary>Hours on each side of the observed change. The ruling's ±4 h, and the pass's own window length.</summary>
    public const int CompareWindowHours = 4;

    /// <summary>
    /// The shortest after half whose presence-only rows the card reads (#4729): a metric not yet seen in a fresh half reads
    /// "better" on presence alone. Below it they count in <see cref="MetaNotYetComparable"/>. A judgment, not a measurement.
    /// </summary>
    public const double MinComparableAfterHours = 1.0;

    /// <summary>
    /// The error-log message <c>sp_configure</c> writes (default trace <c>ErrorLog</c> event). Reads key on the number because
    /// the text changes with the instance's language. The collector keeps this row outside its database predicates (#3740).
    /// </summary>
    public const int ReconfigureMessageNumber = 15457;

    /// <summary>
    /// <see cref="MetaAnchorClock"/> value: the fact's change time is the config capture that first observed
    /// the new value, with every observation disclosure in force.
    /// </summary>
    public const double AnchorSourceObservation = 0;

    /// <summary>
    /// <see cref="MetaAnchorClock"/> value: the fact's change time is the default trace's <c>StartTime</c> for
    /// the sp_configure line that made the change — the moment it happened, to the trace's millisecond.
    /// </summary>
    public const double AnchorSourceDefaultTrace = 1;

    /// <summary>
    /// Joins the changed settings' segments (<see cref="EncodeSegment"/>) into <see cref="Fact.ObjectName"/>, the one
    /// string slot a fact has. A database name containing "; " mis-splits only the card's change list.
    /// </summary>
    public const string SettingSeparator = "; ";

    /// <summary>
    /// Captures from different families this close together are one connect (<see cref="MergeSameConnectEvents"/>).
    /// Same-family captures are never merged.
    /// </summary>
    public const int SameConnectToleranceMinutes = 5;

    /// <summary>
    /// The configuration families the fact can name, a bit each because <see cref="MetaChangeFamily"/> is a double.
    /// The values are the wire contract: 1 server, 2 database, 4 trace flags. A multi-family event carries the sum.
    /// </summary>
    [Flags]
    public enum ChangeFamily
    {
        /// <summary>A <c>sys.configurations</c> option (slice one).</summary>
        ServerConfig = 1,
        /// <summary>A <c>sys.databases</c> option on one database (slice two).</summary>
        DatabaseConfig = 2,
        /// <summary>A trace flag enabled, disabled or re-scoped (slice two).</summary>
        TraceFlags = 4,
    }

    /// <summary>
    /// The <c>database_config</c> column the diff tracks that is not a configuration: the engine's live log-reuse
    /// reason, which flips with no operator action. Excluded from attribution.
    /// </summary>
    public static readonly IReadOnlySet<string> DatabaseStatusColumns = new HashSet<string>(StringComparer.Ordinal)
    {
        "log_reuse_wait_desc",
    };

    /// <summary>True for a <c>database_config</c> setting the attribution treats as a configuration change.</summary>
    public static bool IsAttributableDatabaseSetting(string? settingName) =>
        !string.IsNullOrEmpty(settingName) && !DatabaseStatusColumns.Contains(settingName);

    /// <summary>
    /// Per-key metadata beyond this many moved rows is dropped and counted in <see cref="MetaMovedKeysOmitted"/>.
    /// The banding orders rows worst-first, so what survives is the head of the verdict list.
    /// </summary>
    public const int MaxMovedKeysInMetadata = 12;

    /* ── Metadata keys (doubles). Shared with the composer and the tests so the spelling lives once. ── */

    /// <summary>How many settings changed at this event, across families (also the fact's Value).</summary>
    public const string MetaChangedSettings = "changed_settings";
    /// <summary>The <see cref="ChangeFamily"/> bits of the event's changes, summed. One key so the readers' band and mute by key stay per fact. Per-change family is in the <see cref="Changes"/> ObjectName segments.</summary>
    public const string MetaChangeFamily = "change_family";
    /// <summary>The change time the compare is ANCHORED on, as Unix seconds — a DateTime cannot ride in a
    /// double map. The trace's <c>StartTime</c> when <see cref="MetaAnchorClock"/> is
    /// <see cref="AnchorSourceDefaultTrace"/>, the observing capture's time otherwise (#3740). Readers that
    /// want the capture regardless of anchor take <see cref="MetaObservedAtUnix"/>.</summary>
    public const string MetaChangeTimeUnix = "change_time_unix";
    /// <summary>Which clock <see cref="MetaChangeTimeUnix"/> is in: <see cref="AnchorSourceObservation"/> (0) or
    /// <see cref="AnchorSourceDefaultTrace"/> (1). The constant is not named after the wire key <c>anchor_source</c>:
    /// <c>FactSourceRegistryTests</c> reads any constant ending in <c>Source</c> as a fact-source stamp.</summary>
    public const string MetaAnchorClock = "anchor_source";
    /// <summary>The config capture that first observed the new value, as Unix seconds — always present, and
    /// equal to <see cref="MetaChangeTimeUnix"/> on the observation anchor.</summary>
    public const string MetaObservedAtUnix = "observed_at_unix";
    /// <summary>On the trace anchor only: hours from the trace's change time to the capture that first observed
    /// it — how late the snapshot was, which is a disclosure about this CARD's timing, not about the compare's
    /// windows (those are anchored on the trace).</summary>
    public const string MetaObservedLagHours = "observed_lag_hours";
    /// <summary>Hours from the previous config capture to the one that observed the change: the span the
    /// real change landed in. 0 on the trace anchor (#3740) — the trace stamps the change to the
    /// millisecond, and a span of a few milliseconds is not a disclosure; the composer's span sentences
    /// are gated on this being positive, so they fall silent by construction.</summary>
    public const string MetaObservationGapHours = "observation_gap_hours";
    /// <summary>Nominal hours in the before half (always <see cref="CompareWindowHours"/>).</summary>
    public const string MetaBeforeHours = "before_hours";
    /// <summary>Hours of the after half that exist yet: <c>min(4, observedThrough − changeTime)</c>.</summary>
    public const string MetaAfterHoursObserved = "after_hours_observed";
    /// <summary>1 when the after half was clamped to the pass end — the change is still less than 4 h old.</summary>
    public const string MetaAfterWindowClamped = "after_window_clamped";
    /// <summary>The collector's observed fraction of the before half (<see cref="WindowCoverage.Fraction"/>).</summary>
    public const string MetaBeforeCoverageFraction = "before_coverage_fraction";
    /// <summary>The collector's observed fraction of the after half as it exists so far.</summary>
    public const string MetaAfterCoverageFraction = "after_coverage_fraction";
    /// <summary>Other change events inside the pass window that this fact does NOT compare (see the class remarks).</summary>
    public const string MetaEarlierEventsInWindow = "earlier_change_events_in_window";
    /// <summary>1 when the compare could not run (both collections threw); the fact still records the change.</summary>
    public const string MetaCompareUnavailable = "compare_unavailable";
    /// <summary>1 when the pass stopped the compare because its time budget ended (#9879), beside
    /// <see cref="MetaCompareUnavailable"/>. Absent on every other fact.</summary>
    public const string MetaCompareLeftOutForTime = "compare_left_out_for_time";
    /// <summary>Keys the compare banded (present on either side), settings left out (<see cref="IsSettingKey"/>).</summary>
    public const string MetaComparedKeys = "compared_keys";
    public const string MetaWorse = "worse";
    public const string MetaBetter = "better";
    public const string MetaStable = "stable";
    /// <summary>Moved rows beyond <see cref="MaxMovedKeysInMetadata"/> that carry no per-key entry.</summary>
    public const string MetaMovedKeysOmitted = "moved_keys_omitted";
    /// <summary>Presence-only rows that would have moved (appeared in or vanished from the compare) but were left
    /// out because the after half is shorter than <see cref="MinComparableAfterHours"/> (#4729): no per-key entry,
    /// no share of <see cref="MetaWorse"/> / <see cref="MetaBetter"/>, no share of <see cref="MetaMovedKeysOmitted"/>.
    /// 0 at or above the floor; absent when the compare could not run.</summary>
    public const string MetaNotYetComparable = "not_yet_comparable";

    /// <summary>Per-setting old/new values. <c>|</c> separates the setting from the field; no setting name contains it.</summary>
    public static string OldInUseKey(string setting) => $"{setting}|old_value_in_use";
    public static string NewInUseKey(string setting) => $"{setting}|new_value_in_use";
    public static string OldConfiguredKey(string setting) => $"{setting}|old_value_configured";
    public static string NewConfiguredKey(string setting) => $"{setting}|new_value_configured";
    /// <summary>1 when the setting is non-dynamic and its configured value has not yet reached in-use
    /// (<c>ConfigChangeDiff.ServerConfigChange.RequiresRestart</c>) — the change has not happened to the
    /// engine yet, and nothing SHOULD have moved.</summary>
    public static string RequiresRestartKey(string setting) => $"{setting}|requires_restart";
    /// <summary>The default trace's change time for this setting as Unix seconds — present only for a setting
    /// the trace anchor matched (#3740). On a multi-setting event the fact's anchor is the LATEST of these;
    /// a setting without this key had no matching trace line in the span and rides the event's anchor.</summary>
    public static string TraceChangeTimeUnixKey(string setting) => $"{setting}|trace_change_time_unix";

    /// <summary>Per-moved-key verdict: +1 worse, −1 better. Only non-stable rows get entries.</summary>
    public static string StatusKey(string factKey) => $"{factKey}|status";
    /// <summary>The value delta in the bucket's robust sigma — present only for baseline-banded rows.</summary>
    public static string DeltaSigmaKey(string factKey) => $"{factKey}|delta_sigma";
    /// <summary>|after − before| over the larger side, 0..1 (1 for a one-sided row).</summary>
    public static string RelativeMoveKey(string factKey) => $"{factKey}|relative_move";
    /// <summary>after − before in the key's own unit — present only when both sides had the key.</summary>
    public static string ValueDeltaKey(string factKey) => $"{factKey}|value_delta";
    /// <summary>The value before the change in the key's own unit, present only when both sides had the key.</summary>
    public static string ValueBeforeKey(string factKey) => $"{factKey}|value_before";

    private const string StatusSuffix = "|status";

    /// <summary>A key that states a setting. A setting's move is the change itself, never a metric that moved after it (#14477).</summary>
    private static bool IsSettingKey(string factKey) =>
        factKey.StartsWith("CONFIG_", StringComparison.Ordinal) || factKey == "DB_CONFIG";

    /// <summary>
    /// One setting's move between two consecutive captures. <see cref="RequiresRestart"/> means the configured value moved but
    /// the engine still runs the old one.
    /// <para><see cref="Name"/> is the change's identity on the fact. A database option is <c>{database}.{setting}</c> and a flag
    /// <c>trace flag {n}</c>, so keys in a mixed event cannot collide.</para>
    /// </summary>
    public sealed record SettingChange(
        string Name,
        long? OldValueConfigured,
        long? NewValueConfigured,
        long? OldValueInUse,
        long? NewValueInUse,
        bool RequiresRestart,
        ChangeFamily Family = ChangeFamily.ServerConfig,
        string? DatabaseName = null,
        string? Setting = null,
        string? OldText = null,
        string? NewText = null,
        string? Scope = null,
        string? ChangeType = null)
    {
        /// <summary>True when the value the engine actually runs on moved — the case a compare can speak to.</summary>
        public bool InUseMoved => OldValueInUse != NewValueInUse;

        /// <summary>
        /// A <c>sys.databases</c> option. Text values ride as <see cref="OldText"/> / <see cref="NewText"/>, and as in-use numbers
        /// when both parse. Never requires a restart.
        /// </summary>
        public static SettingChange ForDatabase(string databaseName, string setting, string? oldText, string? newText)
        {
            ArgumentNullException.ThrowIfNull(databaseName);
            ArgumentNullException.ThrowIfNull(setting);
            return new SettingChange(
                $"{databaseName}.{setting}",
                OldValueConfigured: null, NewValueConfigured: null,
                OldValueInUse: TryNumeric(oldText), NewValueInUse: TryNumeric(newText),
                RequiresRestart: false,
                Family: ChangeFamily.DatabaseConfig,
                DatabaseName: databaseName,
                Setting: setting,
                OldText: oldText,
                NewText: newText);
        }

        /// <summary>
        /// A trace flag's set-diff outcome. <paramref name="scope"/> is the flag's current scope (its last for disabled).
        /// Statuses ride in the in-use slots as 0 / 1, a flag absent from a capture being off.
        /// </summary>
        public static SettingChange ForTraceFlag(int traceFlag, string changeType, string scope, bool? previousStatus, bool? newStatus) =>
            new(
                $"trace flag {traceFlag}",
                OldValueConfigured: null, NewValueConfigured: null,
                OldValueInUse: previousStatus == true ? 1 : 0, NewValueInUse: newStatus == true ? 1 : 0,
                RequiresRestart: false,
                Family: ChangeFamily.TraceFlags,
                Setting: traceFlag.ToString(CultureInfo.InvariantCulture),
                OldText: previousStatus == true ? "ON" : "OFF",
                NewText: newStatus == true ? "ON" : "OFF",
                Scope: scope,
                ChangeType: changeType);

        /// <summary>A collected text value as a number when it is one: an integer, or a boolean (the casts on both
        /// stores spell <c>true</c> / <c>false</c>) as 1 / 0. Null for anything else, including null.</summary>
        internal static long? TryNumeric(string? text)
        {
            if (string.IsNullOrWhiteSpace(text))
                return null;
            var t = text.Trim();
            if (long.TryParse(t, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var n))
                return n;
            if (string.Equals(t, "true", StringComparison.OrdinalIgnoreCase)) return 1;
            if (string.Equals(t, "false", StringComparison.OrdinalIgnoreCase)) return 0;
            return null;
        }
    }

    /// <summary>
    /// One connect at which settings were first seen with a new value. For an event folded across families
    /// (<see cref="MergeSameConnectEvents"/>) <see cref="PreviousCaptureTime"/> is the earliest previous capture.
    /// </summary>
    public sealed record ChangeEvent(
        DateTime ChangeTime,
        DateTime PreviousCaptureTime,
        IReadOnlyList<SettingChange> Changes)
    {
        public TimeSpan ObservationGap => ChangeTime - PreviousCaptureTime;

        /// <summary>The families this event's changes belong to, as the summed bits <see cref="MetaChangeFamily"/> carries.</summary>
        public ChangeFamily Families => Changes.Aggregate((ChangeFamily)0, (acc, c) => acc | c.Family);
    }

    /// <summary>
    /// One stored default-trace row. <see cref="EventTimeUtc"/> is already de-skewed to UTC (the stored time is the
    /// monitored server's local clock, see <c>ServerLocalReadFrameDisciplineTests</c>).
    /// </summary>
    public sealed record TraceLine(DateTime EventTimeUtc, string? TextData);

    /// <summary>
    /// One trace line read as a change. <see cref="ResolveTraceAnchor"/> joins against this record, not the message
    /// text, so each family supplies its own parser and reuses the join.
    /// </summary>
    public sealed record TraceChange(string Subject, long? OldValue, long? NewValue, DateTime ChangedAtUtc);

    /// <summary>
    /// The trace's answer to when: <see cref="ChangedAtUtc"/> is the latest matched line and <see cref="Matched"/>
    /// is one line per setting the join dated, keyed by the diff's spelling of the name.
    /// </summary>
    public sealed record TraceAnchor(DateTime ChangedAtUtc, IReadOnlyDictionary<string, TraceChange> Matched);

    /// <summary>The two halves of the compare, in the order <c>ComparePeriodsAsync</c> takes them.</summary>
    public sealed record CompareWindows(
        DateTime BeforeStart, DateTime BeforeEnd, DateTime AfterStart, DateTime AfterEnd, bool AfterClamped)
    {
        public double AfterHoursObserved => Math.Max(0, (AfterEnd - AfterStart).TotalHours);
    }

    /// <summary>
    /// Groups diffed changes into change events, newest first. The snapshot read behind the diff must include the last capture
    /// before the window, or a change on the first in-window capture is invisible.
    /// </summary>
    public static List<ChangeEvent> GroupIntoEvents(
        IEnumerable<(DateTime ChangeTime, SettingChange Change)> changes, IEnumerable<DateTime> captureTimes)
    {
        ArgumentNullException.ThrowIfNull(changes);
        ArgumentNullException.ThrowIfNull(captureTimes);

        var changeList = changes.ToList();
        if (changeList.Count == 0)
            return [];

        var captures = captureTimes.Distinct().OrderBy(t => t).ToList();

        return changeList
            .GroupBy(c => c.ChangeTime)
            .Select(g =>
            {
                var previous = captures.LastOrDefault(t => t < g.Key);
                /* A change record exists only because a previous capture existed, so this arm cannot fire on
                   the diff's own output; it guards a caller that hands a change list from elsewhere. A gap of
                   zero then reads as "unknown", and the composer says nothing about the span. */
                if (previous == default)
                    previous = g.Key;
                return new ChangeEvent(
                    g.Key,
                    previous,
                    g.Select(c => c.Change).OrderBy(c => c.Name, StringComparer.Ordinal).ToList());
            })
            .OrderByDescending(e => e.ChangeTime)
            .ToList();
    }

    /// <summary>
    /// Folds events of different families within <see cref="SameConnectToleranceMinutes"/> into one, newest first, so collector run
    /// order does not pick the subject. The fold keeps the latest change time and the earliest previous capture (the widest
    /// honest span). Same-family events are never merged.
    /// </summary>
    public static List<ChangeEvent> MergeSameConnectEvents(IEnumerable<ChangeEvent> events)
    {
        ArgumentNullException.ThrowIfNull(events);

        var ordered = events.OrderByDescending(e => e.ChangeTime).ToList();
        var merged = new List<ChangeEvent>(ordered.Count);
        var tolerance = TimeSpan.FromMinutes(SameConnectToleranceMinutes);

        foreach (var evt in ordered)
        {
            if (merged.Count > 0)
            {
                var open = merged[^1];
                var sameConnect = open.ChangeTime - evt.ChangeTime <= tolerance;
                var newFamily = (open.Families & evt.Families) == 0;
                if (sameConnect && newFamily)
                {
                    merged[^1] = new ChangeEvent(
                        open.ChangeTime,
                        open.PreviousCaptureTime < evt.PreviousCaptureTime ? open.PreviousCaptureTime : evt.PreviousCaptureTime,
                        open.Changes.Concat(evt.Changes)
                            .OrderBy(c => c.Family)
                            .ThenBy(c => c.Name, StringComparer.Ordinal)
                            .ToList());
                    continue;
                }
            }

            merged.Add(evt);
        }

        return merged;
    }

    /// <summary>
    /// The ±<see cref="CompareWindowHours"/> h halves around <paramref name="changeTime"/>, the after half clamped to
    /// <paramref name="observedThrough"/> (#2506). Both halves share the boundary instant.
    /// </summary>
    public static CompareWindows WindowsFor(DateTime changeTime, DateTime observedThrough)
    {
        var nominalAfterEnd = changeTime.AddHours(CompareWindowHours);
        var clamped = observedThrough < nominalAfterEnd;
        var afterEnd = clamped ? observedThrough : nominalAfterEnd;
        if (afterEnd < changeTime)
            afterEnd = changeTime;
        return new CompareWindows(
            changeTime.AddHours(-CompareWindowHours), changeTime,
            changeTime, afterEnd,
            clamped);
    }

    /* ── the trace anchor (#3740) ── */

    /// <summary>
    /// Msg 15457 as the default trace stores it: <c>TextData</c> is the raw error-log line with a timestamp and spid prefix, so
    /// the pattern is anchored on the fixed words. A non-English line does not parse and keeps the observation anchor.
    /// </summary>
    private static readonly Regex ReconfigureLine = new(
        @"Configuration option '(?<name>[^']+)' changed from (?<old>-?\d+) to (?<new>-?\d+)\.",
        RegexOptions.CultureInvariant | RegexOptions.Compiled);

    /// <summary>
    /// Reads one stored trace line as a server-configuration change, or null when the text is not msg 15457's shape.
    /// The subject is the option name as the message spells it.
    /// </summary>
    public static TraceChange? ParseReconfigureLine(TraceLine line)
    {
        ArgumentNullException.ThrowIfNull(line);
        if (string.IsNullOrEmpty(line.TextData))
            return null;

        var m = ReconfigureLine.Match(line.TextData);
        if (!m.Success)
            return null;

        return new TraceChange(
            m.Groups["name"].Value.Trim(),
            long.TryParse(m.Groups["old"].Value, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var oldValue) ? oldValue : null,
            long.TryParse(m.Groups["new"].Value, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var newValue) ? newValue : null,
            line.EventTimeUtc);
    }

    /// <summary>
    /// Finds, for each changed server setting, the trace line that made it, and anchors the event on the latest. A line
    /// qualifies when its time is in <c>(previous capture, this capture]</c> (unpadded, or a later change could anchor this one),
    /// it names the setting, <c>old ≠ new</c> (<c>sp_configure</c> logs a re-run at the same value too) and <c>new</c> matches the
    /// diff. The last match wins. Returns null when no setting matched. Unmatched settings ride the anchor
    /// (<see cref="TraceChangeTimeUnixKey"/> discloses which).
    /// </summary>
    public static TraceAnchor? ResolveTraceAnchor(
        ChangeEvent change, IEnumerable<TraceLine> lines, Func<TraceLine, TraceChange?> parse)
    {
        ArgumentNullException.ThrowIfNull(change);
        ArgumentNullException.ThrowIfNull(lines);
        ArgumentNullException.ThrowIfNull(parse);

        var inSpan = lines
            .Where(l => l.EventTimeUtc > change.PreviousCaptureTime && l.EventTimeUtc <= change.ChangeTime)
            .Select(parse)
            .Where(c => c is not null)
            .Select(c => c!)
            .ToList();
        if (inSpan.Count == 0)
            return null;

        var matched = new Dictionary<string, TraceChange>(StringComparer.Ordinal);
        foreach (var setting in change.Changes.Where(c => c.Family == ChangeFamily.ServerConfig))
        {
            var observedNew = setting.NewValueConfigured ?? setting.NewValueInUse;
            if (observedNew is null)
                continue;

            var line = inSpan
                .Where(c => string.Equals(c.Subject, setting.Name.Trim(), StringComparison.OrdinalIgnoreCase))
                .Where(c => c.OldValue is not null && c.NewValue is not null && c.OldValue != c.NewValue && c.NewValue == observedNew)
                .OrderByDescending(c => c.ChangedAtUtc)
                .FirstOrDefault();
            if (line is not null)
                matched[setting.Name] = line;
        }

        return matched.Count == 0
            ? null
            : new TraceAnchor(matched.Values.Max(c => c.ChangedAtUtc), matched);
    }

    /// <summary>The server_config slice's join: <see cref="ResolveTraceAnchor"/> over <see cref="ParseReconfigureLine"/>.</summary>
    public static TraceAnchor? ResolveServerConfigTraceAnchor(ChangeEvent change, IEnumerable<TraceLine> lines) =>
        ResolveTraceAnchor(change, lines, ParseReconfigureLine);

    /// <summary>The instant the compare and the fact anchor on: the trace's when there is one, the observing capture's otherwise.</summary>
    public static DateTime AnchorTime(ChangeEvent change, TraceAnchor? anchor)
    {
        ArgumentNullException.ThrowIfNull(change);
        return anchor?.ChangedAtUtc ?? change.ChangeTime;
    }

    /// <summary>
    /// The coverage caveat, the same rule <c>compare_analysis</c> applies on both SKUs: a partly observed or unobserved
    /// side flags every verdict row. Null coverage (collection threw) is <see cref="MetaCompareUnavailable"/>, not a caveat.
    /// </summary>
    public static bool CoverageCaveatFor(WindowCoverage? before, WindowCoverage? after) =>
        (before is not null && (before.IsPartial || !before.IsObserved))
        || (after is not null && (after.IsPartial || !after.IsObserved));

    /// <summary>
    /// Builds the fact. <paramref name="compare"/> is null when the compare could not run, and an empty compare means nothing
    /// moved. <paramref name="anchor"/> is the trace time (#3740) or null, and <paramref name="windows"/> must be computed over
    /// <see cref="AnchorTime"/> of the same pair. <paramref name="compareLeftOutForTime"/>: the time budget stopped it (#9879).
    /// </summary>
    public static Fact BuildFact(
        int serverId,
        ChangeEvent change,
        int earlierEventsInWindow,
        CompareWindows windows,
        ComparisonResult? compare,
        WindowCoverage? beforeCoverage,
        WindowCoverage? afterCoverage,
        TraceAnchor? anchor = null,
        bool compareLeftOutForTime = false)
    {
        ArgumentNullException.ThrowIfNull(change);
        ArgumentNullException.ThrowIfNull(windows);

        var anchorTime = AnchorTime(change, anchor);
        var metadata = new Dictionary<string, double>(StringComparer.Ordinal)
        {
            [MetaChangedSettings] = change.Changes.Count,
            [MetaChangeFamily] = (double)(int)change.Families,
            [MetaChangeTimeUnix] = Unix(anchorTime),
            [MetaAnchorClock] = anchor is null ? AnchorSourceObservation : AnchorSourceDefaultTrace,
            [MetaObservedAtUnix] = Unix(change.ChangeTime),
            /* The span disclosure belongs to the observation anchor alone: with the trace's time in hand the
               "somewhere in the N h since the previous snapshot" sentence would be false, and the composer
               gates it on this value. */
            [MetaObservationGapHours] = anchor is null ? Math.Max(0, change.ObservationGap.TotalHours) : 0,
            [MetaBeforeHours] = CompareWindowHours,
            [MetaAfterHoursObserved] = windows.AfterHoursObserved,
            [MetaAfterWindowClamped] = windows.AfterClamped ? 1 : 0,
            [MetaEarlierEventsInWindow] = Math.Max(0, earlierEventsInWindow),
            [MetaCompareUnavailable] = compare is null ? 1 : 0,
        };

        if (compareLeftOutForTime && compare is null)
            metadata[MetaCompareLeftOutForTime] = 1;
        if (beforeCoverage is not null)
            metadata[MetaBeforeCoverageFraction] = beforeCoverage.Fraction;
        if (afterCoverage is not null)
            metadata[MetaAfterCoverageFraction] = afterCoverage.Fraction;
        if (anchor is not null)
            metadata[MetaObservedLagHours] = Math.Max(0, (change.ChangeTime - anchor.ChangedAtUtc).TotalHours);

        foreach (var c in change.Changes)
        {
            if (c.OldValueInUse is { } oldInUse) metadata[OldInUseKey(c.Name)] = oldInUse;
            if (c.NewValueInUse is { } newInUse) metadata[NewInUseKey(c.Name)] = newInUse;
            if (c.OldValueConfigured is { } oldCfg) metadata[OldConfiguredKey(c.Name)] = oldCfg;
            if (c.NewValueConfigured is { } newCfg) metadata[NewConfiguredKey(c.Name)] = newCfg;
            /* requires_restart is a sys.configurations concept (is_dynamic); a database option and a flag take
               effect when set, so the key is the server family's alone rather than a 0 on every row. */
            if (c.Family == ChangeFamily.ServerConfig)
                metadata[RequiresRestartKey(c.Name)] = c.RequiresRestart ? 1 : 0;
            if (anchor is not null && anchor.Matched.TryGetValue(c.Name, out var traced))
                metadata[TraceChangeTimeUnixKey(c.Name)] = Unix(traced.ChangedAtUtc);
        }

        if (compare is not null)
        {
            /* Rows arrive worse → better → stable, larger move first (ComparisonBanding.Compare). Below
               MinComparableAfterHours the presence-only rows are not moved metrics (#4729): a rate metric the
               before half held and a few minutes of "after" lacks is banded a whole "better" move on presence
               alone, and the card would call it resolved. They get no per-key entry and no share of the
               worse / better tallies or the omitted count, and MetaNotYetComparable carries how many there were.
               A real banded move (a sigma or an absolute band) is measured on both sides and stays. */
            var afterTooYoung = windows.AfterHoursObserved < MinComparableAfterHours;
            var moved = new List<ComparisonRow>();
            var rows = compare.Rows.Where(r => !IsSettingKey(r.Key)).ToList();
            int notYetComparable = 0, deferredWorse = 0, deferredBetter = 0;
            foreach (var row in rows)
            {
                if (row.Status == ComparisonBanding.StatusStable)
                    continue;
                if (afterTooYoung && row.BandSource == ComparisonBanding.BandSourcePresence)
                {
                    notYetComparable++;
                    if (row.Status == ComparisonBanding.StatusWorse) deferredWorse++;
                    else if (row.Status == ComparisonBanding.StatusBetter) deferredBetter++;
                    continue;
                }
                moved.Add(row);
            }

            metadata[MetaComparedKeys] = rows.Count;
            metadata[MetaWorse] = rows.Count(r => r.Status == ComparisonBanding.StatusWorse) - deferredWorse;
            metadata[MetaBetter] = rows.Count(r => r.Status == ComparisonBanding.StatusBetter) - deferredBetter;
            metadata[MetaStable] = rows.Count(r => r.Status == ComparisonBanding.StatusStable);
            metadata[MetaNotYetComparable] = notYetComparable;

            foreach (var row in moved.Take(MaxMovedKeysInMetadata))
            {
                metadata[StatusKey(row.Key)] = row.Status == ComparisonBanding.StatusWorse ? 1 : -1;
                if (row.RelativeMove is { } rel) metadata[RelativeMoveKey(row.Key)] = rel;
                if (row.DeltaSigma is { } sigma) metadata[DeltaSigmaKey(row.Key)] = sigma;
                if (row.ValueDelta is { } delta)
                {
                    metadata[ValueDeltaKey(row.Key)] = delta;
                    if (row.BaselineValue is { } before) metadata[ValueBeforeKey(row.Key)] = before;
                }
            }
            metadata[MetaMovedKeysOmitted] = Math.Max(0, moved.Count - MaxMovedKeysInMetadata);
        }

        /* The finding's database seam (persisted, shown on cards): filled only when EVERY change is a
           database option on ONE database. A mixed event has a server-scoped member, and a two-database
           event has no single database to claim; both stay server-scoped, and the prose names each database. */
        var databases = change.Changes.Select(c => c.Family == ChangeFamily.DatabaseConfig ? c.DatabaseName : null).Distinct().ToList();
        var databaseName = databases.Count == 1 && databases[0] is not null ? databases[0] : null;

        return new Fact
        {
            Source = FactSource,
            Key = FactKey,
            Value = change.Changes.Count,
            ServerId = serverId,
            DatabaseName = databaseName,
            ObjectName = string.Join(SettingSeparator, change.Changes.Select(EncodeSegment)),
            /* Preset, never scored: see the class remarks. Both fields, because the mute filter and the
               story reader read Severity while ComparisonBanding's ladder reads BaseSeverity. */
            BaseSeverity = InformationSeverity,
            Severity = InformationSeverity,
            Metadata = metadata
        };
    }

    /// <summary>Naive UTC to Unix seconds. The store's timestamps are naive UTC (Kind Unspecified off both
    /// readers), so the kind is stamped rather than converted.</summary>
    private static double Unix(DateTime utc) =>
        new DateTimeOffset(DateTime.SpecifyKind(utc, DateTimeKind.Utc)).ToUnixTimeSeconds();

    /* ── the ObjectName segment grammar (slice two) ── */

    /// <summary>Prefix of a database-option segment: <c>db|{setting}|{old}|{new}|{database}</c>. The database name
    /// is LAST so a name containing the field separator survives a bounded split (a column name and a collected
    /// option value never contain one).</summary>
    public const string DatabaseSegmentPrefix = "db|";
    /// <summary>Prefix of a trace-flag segment: <c>tf|{flag}|{changeType}|{scope}</c>.</summary>
    public const string TraceFlagSegmentPrefix = "tf|";
    private const char SegmentFieldSeparator = '|';

    /// <summary>
    /// One change as its ObjectName segment. Database options and flags carry the text the doubles-only metadata cannot.
    /// A null value is an empty field, which <see cref="DecodeSegment"/> reads back as null.
    /// </summary>
    public static string EncodeSegment(SettingChange change)
    {
        ArgumentNullException.ThrowIfNull(change);
        return change.Family switch
        {
            ChangeFamily.DatabaseConfig =>
                $"{DatabaseSegmentPrefix}{change.Setting}{SegmentFieldSeparator}{change.OldText}{SegmentFieldSeparator}{change.NewText}{SegmentFieldSeparator}{change.DatabaseName}",
            ChangeFamily.TraceFlags =>
                $"{TraceFlagSegmentPrefix}{change.Setting}{SegmentFieldSeparator}{change.ChangeType}{SegmentFieldSeparator}{change.Scope}",
            _ => change.Name,
        };
    }

    /// <summary>
    /// A segment read back as its change. A server setting returns its name with null values (the composer reads those off the
    /// metadata). A malformed prefixed segment reads as a server setting rather than throwing.
    /// </summary>
    public static SettingChange DecodeSegment(string segment)
    {
        ArgumentNullException.ThrowIfNull(segment);
        if (segment.StartsWith(DatabaseSegmentPrefix, StringComparison.Ordinal))
        {
            var parts = segment[DatabaseSegmentPrefix.Length..].Split(SegmentFieldSeparator, 4);
            if (parts.Length == 4)
                return SettingChange.ForDatabase(parts[3], parts[0], NullIfEmpty(parts[1]), NullIfEmpty(parts[2]));
        }
        else if (segment.StartsWith(TraceFlagSegmentPrefix, StringComparison.Ordinal))
        {
            var parts = segment[TraceFlagSegmentPrefix.Length..].Split(SegmentFieldSeparator, 3);
            if (parts.Length == 3 && int.TryParse(parts[0], NumberStyles.None, CultureInfo.InvariantCulture, out var flag))
            {
                var enabled = string.Equals(parts[1], "enabled", StringComparison.Ordinal);
                var disabled = string.Equals(parts[1], "disabled", StringComparison.Ordinal);
                return SettingChange.ForTraceFlag(flag, parts[1], parts[2], previousStatus: !enabled, newStatus: !disabled);
            }
        }

        return new SettingChange(segment, null, null, null, null, false);
    }

    private static string? NullIfEmpty(string s) => s.Length == 0 ? null : s;

    /// <summary>The changes a fact's ObjectName carries, decoded, in the order they were joined.</summary>
    public static IReadOnlyList<SettingChange> Changes(Fact fact) =>
        SettingNames(fact).Select(DecodeSegment).ToList();

    /// <summary>The segments a fact's ObjectName carries, in the order they were joined — for a server-family
    /// fact, the setting names (slice one's contract); for the other families, the encoded segments
    /// <see cref="Changes"/> decodes.</summary>
    public static IReadOnlyList<string> SettingNames(Fact fact) =>
        string.IsNullOrEmpty(fact?.ObjectName)
            ? []
            : fact.ObjectName.Split(SettingSeparator, StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

    /// <summary>The compared keys that moved, read back from the fact's metadata. The banding's own row order
    /// is not recoverable from a dictionary, so this re-derives the same rule: worse first, then better, the
    /// larger relative move first within each, then by key.</summary>
    public static IReadOnlyList<string> MovedKeys(Fact fact)
    {
        if (fact?.Metadata is null)
            return [];
        return fact.Metadata.Keys
            .Where(k => k.EndsWith(StatusSuffix, StringComparison.Ordinal))
            .Select(k => k[..^StatusSuffix.Length])
            .OrderBy(k => fact.Metadata[StatusKey(k)] > 0 ? 0 : 1)
            .ThenByDescending(k => fact.Metadata.GetValueOrDefault(RelativeMoveKey(k)))
            .ThenBy(k => k, StringComparer.Ordinal)
            .ToList();
    }
}
