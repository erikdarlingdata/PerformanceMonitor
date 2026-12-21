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
/// The <c>CONFIG_CHANGED</c> analysis finding (#3653 A10): when a server configuration setting changed inside the pass
/// window, compare the four hours before the change with the four hours after it and say what moved (in the server's own
/// dispersion units where a baseline exists, on the scorer's ladder otherwise) or say that nothing did. Shared by both SKUs.
/// Each service reads its own store's <c>server_config</c> snapshots, diffs them through <c>ConfigChangeDiff</c>, calls its
/// own <c>ComparePeriodsAsync</c> and hands the results here. This assembly stays a leaf (no project references), so the
/// diff's records are mapped onto <see cref="SettingChange"/> at the call site.
///
/// <para>There is no change table. <c>server_config</c> is an append-only snapshot table the config collector checks hourly
/// by default (#11009) and writes only when a setting changed or the newest capture is a day old. A "change" is what
/// <c>ConfigChangeDiff.DiffServerConfigChanges</c> derives from two consecutive snapshots. Two consequences are disclosed on
/// the fact.</para>
/// <list type="bullet">
///   <item><description>The change time the snapshot gives is the capture that first observed the new value, not when
///   <c>RECONFIGURE</c> ran. The real change landed between the previous capture and this one
///   (<see cref="MetaObservationGapHours"/> is that span). On Darling the previous capture is the newest observation of the
///   old value, including a successful hourly check that stored nothing (#11030), and the services pass those check times in.
///   Lite stores every check. When the span exceeds the before-window the "before" half may already include the new value, so
///   the finding says "first observed at", never "changed at". The default trace records the error-log line
///   <c>sp_configure</c> writes at the instant of the change (msg 15457, an <c>ErrorLog</c> event with the real
///   <c>StartTime</c>), and <see cref="ResolveTraceAnchor"/> joins the diffed change to that row (#3740). When one exists for
///   the same option in <c>(previous capture, this capture]</c>, the compare anchors on the trace time, the span collapses,
///   and the prose says "changed at … (default trace)". <see cref="MetaAnchorClock"/> says which clock was used. When none
///   exists (trace off, Azure SQL Database, the row aged out of the rollover files, or a non-English instance whose message
///   text the parser does not read) the observation anchor and its disclosures stand. The snapshot diff stays the source of
///   what changed and the trace only the source of when.</description></item>
///   <item><description>Every setting that changed between the same two captures shares one change time and one compare,
///   because the data cannot attribute an outcome to one of two settings observed together. One fact per change event
///   (capture), naming every setting that moved at it.</description></item>
/// </list>
///
/// <para>One fact, keyed exactly <see cref="FactKey"/>. The engine is one-fact-per-key: <see cref="FactCollectionExtensions.ToFactLookup"/>
/// keeps the first fact per key, <c>InferenceEngine.BuildStories</c> marks a key consumed after its first story, and
/// <c>FactAdvice.PopulateStoryText</c> composes from the same lookup, so a second same-key fact would be lost. When several
/// events fall inside one pass window the most recent is the fact's subject and the earlier ones are counted in
/// <see cref="MetaEarlierEventsInWindow"/>.</para>
///
/// <para>It never meets the scorer. <c>FactScorer.ScoreConfigFact</c> returns 0 for a <c>"config"</c> key it does not know,
/// and <c>ScoreAll</c> zeroes the severity of every base-0 fact, so a fact appended before scoring would be dropped. The
/// services append it after <c>_scorer.ScoreAll(facts)</c> with <see cref="Fact.BaseSeverity"/> and
/// <see cref="Fact.Severity"/> already set to <see cref="InformationSeverity"/>, and
/// <c>InferenceEngine.ConfigAdvisoryRootKeys</c> lists the key so a sub-0.5 fact roots its own story.</para>
///
/// <para>Rooted at Information, which attributes and does not accuse. Both SKUs' readers band severity identically
/// (<c>LiteRecommendationsReader.SeverityBand</c>, <c>ViewerDataService.SeverityBand</c>): <c>&gt;= 1.5</c> CRITICAL,
/// <c>&gt;= 0.75</c> WARNING, else INFO. <see cref="InformationSeverity"/> sits inside INFO and below every
/// standing-misconfiguration advisory (the 0.4 <c>CONFIG_*</c> base, the 0.3 <c>FILE_AUTOGROWTH_PERCENT</c> base), so a
/// change with no effect sorts under a setting that is wrong today, and above 0 so it roots, persists, recurs and mutes.
/// <c>AnalysisNotificationService</c> filters <c>Severity &gt;= AnalysisNotifySeverity</c> before grouping, so this finding
/// never e-mails.</para>
///
/// <para>It is not a causal test: one window against one window cannot show that a change caused anything, and the remediation
/// prose says so. It does not fold into an incident (a configuration change is context, not a symptom), and
/// <c>AnomalyIncidentReconciler</c> is untouched. It does not reach <c>get_analysis_facts</c>, which runs the fenced
/// <c>CollectAndScoreFactsAsync</c> and not the pass.</para>
///
/// <para>The other two configuration families use the same fact (#3653 A10). The store keeps three on-connect snapshot
/// families: <c>server_config</c>, <c>database_config</c> (<c>sys.databases</c>, one wide row per database, 27 option
/// columns) and <c>trace_flags</c> (<c>DBCC TRACESTATUS(-1)</c>, a row per enabled flag). The last two use the same compare
/// and prose grammar, keyed exactly <see cref="FactKey"/> so the one-fact-per-key rule holds across families. Each
/// <see cref="SettingChange"/> carries its <see cref="ChangeFamily"/> and the fact carries the event's families as
/// <see cref="MetaChangeFamily"/> (a bit per family, since the metadata map is doubles-only). Text values (a recovery model, a
/// collation, a flag's scope) ride in <see cref="Fact.ObjectName"/> under the grammar <see cref="EncodeSegment"/> spells, and
/// a database option whose text parses as a number or boolean also lands in the numeric keys. A fact whose changes all
/// belong to one database carries it in <see cref="Fact.DatabaseName"/>.</para>
///
/// <para>Changes observed at one connect are one event whatever their family. The three config collectors run serially on
/// every connect, each stamping its own <c>capture_time</c>, so a MAXDOP change and a trace-flag change from one maintenance
/// window surface as two captures seconds apart. Treating them as two events would make the later collector's family the
/// subject by run order. <see cref="MergeSameConnectEvents"/> folds events of different families whose captures fall within
/// <see cref="SameConnectToleranceMinutes"/> into one event anchored on the latest capture with the earliest previous
/// capture (the widest honest span). Same-family events are never merged, because the span between two connects is real
/// information.</para>
///
/// <para>The #3740 trace anchor is the server_config slice's alone, and <see cref="ResolveTraceAnchor"/> joins only
/// server-family changes. On SQL Server 2022, <c>DBCC TRACEON</c> / <c>TRACEOFF</c> write an <c>ErrorLog</c> trace event (msgs
/// 17550 / 17551) stamped with the session's database (1 from master), so the <c>DefaultTraceEventsCollector</c> ErrorLog arm,
/// inside the master/model/msdb exclusion with 15457 as its only exemption, drops it. The line also carries no old/new state,
/// so a re-run on an already-enabled flag would mis-date the change. <c>ALTER DATABASE SET &lt;option&gt;</c> writes msg 5084 to
/// the ERRORLOG file but the default trace records only <c>Object:Altered</c> pairs with NULL ObjectName and TextData, which
/// do not say which option. Both families anchor on the observation, with every observation disclosure in force.</para>
///
/// <para>Two blind spots inherited from the snapshots. (1) <c>log_reuse_wait_desc</c> is one of the 27 <c>database_config</c>
/// columns but not a configuration: it is the engine's live reason the log cannot truncate and flips with no operator action.
/// A compare on it would attribute an outcome to weather, and since the most recent event is the subject it would displace a
/// real change from the card. <see cref="IsAttributableDatabaseSetting"/> excludes it. (2) <c>TraceFlagsCollector</c> writes
/// no row when <c>DBCC TRACESTATUS(-1)</c> returns none, so a capture with zero enabled flags is invisible to the rows alone
/// (#5633). The callers also read the collector's successful runs that stored zero rows and hand them to
/// <c>ConfigChangeDiff.DiffTraceFlagChanges</c> as empty snapshots, so the last flag disabled and the first flag enabled are
/// detected, and the empty run times join the capture times given to <see cref="GroupIntoEvents"/>.</para>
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
    /// The shortest after half whose presence-only rows the card reads (#4729). Below it <see cref="BuildFact"/> counts
    /// those rows in <see cref="MetaNotYetComparable"/> instead of the moved set, because a metric that has not yet
    /// appeared in a fresh half reads "better" on presence alone and coverage 1.0 cannot tell. A judgment, not a measurement.
    /// </summary>
    public const double MinComparableAfterHours = 1.0;

    /// <summary>
    /// The error-log message <c>sp_configure</c> writes when a server setting changes (default trace <c>ErrorLog</c>
    /// event). Reads key on the number, not the text: the text changes with the instance's language. The collector
    /// keeps this row outside its database predicates for the same reason (<c>DefaultTraceEventsCollector</c>, #3740).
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
    /// <summary>Keys the compare banded (present on either side).</summary>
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

    private const string StatusSuffix = "|status";

    /// <summary>
    /// One setting's move between two consecutive captures, in any of the three families. <see cref="RequiresRestart"/>
    /// means the configured value moved but the engine still runs the old one. The trailing optional fields are filled by
    /// <see cref="ForDatabase"/> and <see cref="ForTraceFlag"/>.
    ///
    /// <para><see cref="Name"/> is the change's identity on the fact: the metadata key stem and what
    /// <see cref="SettingNames"/> returns. A database option is <c>{database}.{setting}</c>, a flag <c>trace flag {n}</c>,
    /// so per-change keys of a mixed event cannot collide.</para>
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
        /// A <c>sys.databases</c> option on one database. The values are text (null = NULL at that capture) and ride
        /// as <see cref="OldText"/> / <see cref="NewText"/>. When both parse as a number or boolean they also land in the
        /// numeric in-use slots so the fact's doubles carry them. Never requires a restart.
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
    /// (<see cref="MergeSameConnectEvents"/>) <see cref="PreviousCaptureTime"/> is the earliest previous capture,
    /// the widest honest span.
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
    /// Groups already-diffed changes into change events, newest first. The snapshot read behind the diff must include
    /// the last capture before the window, or a change on the first in-window capture is invisible.
    ///
    /// <para><paramref name="captureTimes"/> are every capture the snapshots held (duplicates fine). The previous
    /// capture is derived from them because every configuration row is present in every capture.</para>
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
    /// Folds events of different families observed at one connect into one event, newest first. An event joins the open
    /// group when its capture is within <see cref="SameConnectToleranceMinutes"/> of the group's latest capture and the
    /// group holds none of its families yet. The folded <see cref="ChangeEvent.ChangeTime"/> is the latest member's,
    /// <see cref="ChangeEvent.PreviousCaptureTime"/> the earliest member's (the narrowest span would be false for the
    /// family that last captured earlier), and changes order by family, then name. A single-family input returns unchanged.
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
    /// <paramref name="observedThrough"/> (the pass's window end, #2506). <see cref="CompareWindows.AfterClamped"/> is
    /// true when the clamp bit, and the fact says the after half is partial.
    ///
    /// <para>Both halves share the boundary instant. The collectors read <c>collection_time &gt;= start AND
    /// &lt;= end</c>, so a row stamped at exactly the change time lands in both, a coincidence not worth a tick offset.</para>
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
    /// Msg 15457 as the default trace stores it. <c>TextData</c> is the raw error-log line, for example
    /// <c>2026-09-20 01:32:16.91 spid95  Configuration option 'max degree of parallelism' changed from 0 to 8. Run the
    /// RECONFIGURE statement to install.</c>, so the pattern is anchored on the fixed words, not the start of the text.
    /// The name is the <c>sys.configurations</c> name, so the join needs no alias table. Values are signed integers.
    /// A non-English line does not parse, which leaves that setting on the observation anchor.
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
    /// The join, written once for every config slice: for each setting the diff says changed, find the trace line that
    /// made that change and anchor the event on the latest of them. A line qualifies when:
    /// <list type="bullet">
    ///   <item><description>Its time is in <c>(previous capture, this capture]</c>. The edges are not padded: the stored
    ///   time is de-skewed by a whole-minute offset, and padding the upper edge would let a change made after the
    ///   capture anchor the compare of a different change.</description></item>
    ///   <item><description>Its subject is the setting's name (ordinal, case-insensitive, trimmed).</description></item>
    ///   <item><description><c>old ≠ new</c> and <c>new</c> equals the diff's new configured value (in-use when none).
    ///   <c>sp_configure</c> re-run with the current value still writes a line ("changed from 50 to 50"), and a span can
    ///   hold several real moves, so the one that produced the observed value is the last whose <c>new</c> matches.
    ///   A line whose values do not parse is not used.</description></item>
    /// </list>
    /// Among qualifying lines the latest wins. The event's anchor is the latest matched setting's time, and a setting no
    /// line matched rides that anchor, disclosed per setting through <see cref="TraceChangeTimeUnixKey"/>. Returns null
    /// when no setting matched, and the caller keeps the observation anchor.
    ///
    /// <para><paramref name="parse"/> reads a line. Only <see cref="ChangeFamily.ServerConfig"/> changes are joined, since
    /// the other families have no trace subject (see the class remarks). The services select <c>error_number = 15457</c>
    /// in SQL, so the parser is the second filter.</para>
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
    /// Builds the fact. <paramref name="compare"/> is null when the compare could not run, and an empty compare over
    /// observed windows is the "nothing moved" answer. <paramref name="anchor"/> is the trace's answer to when (#3740) or
    /// null for the observation anchor, and <paramref name="windows"/> must be computed over <see cref="AnchorTime"/> of
    /// the same pair. <paramref name="compareLeftOutForTime"/> says a null compare was stopped by the pass's time budget
    /// (#9879), not failed.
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
            int notYetComparable = 0, deferredWorse = 0, deferredBetter = 0;
            foreach (var row in compare.Rows)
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

            metadata[MetaComparedKeys] = compare.Rows.Count;
            metadata[MetaWorse] = compare.Worse - deferredWorse;
            metadata[MetaBetter] = compare.Better - deferredBetter;
            metadata[MetaStable] = compare.Stable;
            metadata[MetaNotYetComparable] = notYetComparable;

            foreach (var row in moved.Take(MaxMovedKeysInMetadata))
            {
                metadata[StatusKey(row.Key)] = row.Status == ComparisonBanding.StatusWorse ? 1 : -1;
                if (row.RelativeMove is { } rel) metadata[RelativeMoveKey(row.Key)] = rel;
                if (row.DeltaSigma is { } sigma) metadata[DeltaSigmaKey(row.Key)] = sigma;
                if (row.ValueDelta is { } delta) metadata[ValueDeltaKey(row.Key)] = delta;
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
    /// One change as its ObjectName segment. A server setting is its bare option name. A database option and a flag
    /// carry the text the doubles-only metadata cannot. A null collected value is an empty field, which
    /// <see cref="DecodeSegment"/> reads back as null.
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
    /// A segment read back as the change it encodes. A server setting returns its name with null values (the composer
    /// reads those off the metadata). A malformed prefixed segment is read as a server setting named by the whole
    /// segment rather than thrown on.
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
