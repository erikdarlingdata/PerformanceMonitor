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
using System.Text;
using System.Text.RegularExpressions;
using PerformanceMonitor.Analysis;

namespace PerformanceMonitor.Notifications;

/// <summary>What a mute rule does to an alert it matches (#7083): <see cref="Mute"/> records the alert as muted and sends nothing,
/// <see cref="Digest"/> records it as a digest row and sends nothing, so it reaches the daily digest instead of a page. Stored as text.</summary>
public static class MuteRuleActions
{
    public const string Mute = "mute";
    public const string Digest = "digest";

    /// <summary>The stored word for <paramref name="action"/>: <see cref="Digest"/> when it says so (any case), else <see cref="Mute"/>.
    /// A value no build knows reads as a mute, the effect every rule had before the action existed.</summary>
    public static string Normalize(string? action) =>
        string.Equals(action?.Trim(), Digest, StringComparison.OrdinalIgnoreCase) ? Digest : Mute;

    /// <summary>Whether <paramref name="action"/> is one of the two words a write may carry (blank counts as the default, a mute).</summary>
    public static bool IsValid(string? action) =>
        string.IsNullOrWhiteSpace(action)
        || string.Equals(action.Trim(), Mute, StringComparison.OrdinalIgnoreCase)
        || string.Equals(action.Trim(), Digest, StringComparison.OrdinalIgnoreCase);

    public const string InvalidActionMessage = "action must be 'mute' or 'digest'.";
}

public class MuteRule
{
    public string Id { get; set; } = Guid.NewGuid().ToString();
    public bool Enabled { get; set; } = true;
    public DateTime CreatedAtUtc { get; set; } = DateTime.UtcNow;
    public DateTime? ExpiresAtUtc { get; set; }

    /// <summary>The moment the rule begins to apply (#6231), or null for a rule that applies from the moment it exists, which is
    /// every rule stored before this field. A quiet window for planned work is a rule with a start in the future and an end: until
    /// the start passes, <see cref="MatchesAt"/> declines every alert, so the rule is stored and listed but mutes nothing. Lite's
    /// store does not persist it, so a Lite rule never carries one.</summary>
    public DateTime? StartsAtUtc { get; set; }

    /// <summary>What the rule does to a matching alert (#7083): <c>mute</c> (the default, and every rule stored before this field) or
    /// <c>digest</c>, which holds the alert back from paging and records it as a digest row. A digest rule is meant for a scheduled
    /// window (a nightly delete job), so it normally carries a recurring schedule. Darling only; Lite never sets it. See <see cref="MuteRuleActions"/>.</summary>
    public string Action { get; set; } = MuteRuleActions.Mute;

    /// <summary>Whether the rule sends a matching alert to the digest rather than muting it.</summary>
    public bool IsDigestAction => string.Equals(Action, MuteRuleActions.Digest, StringComparison.OrdinalIgnoreCase);

    /// <summary>The days of the week a recurring schedule (#7040) runs on, as a bit mask (bit n = <see cref="DayOfWeek"/> value n,
    /// Sunday = bit 0), or null for every day. Meaningful only with <see cref="RecurStartTime"/> and <see cref="RecurEndTime"/>.
    /// Darling only; Lite never sets any of the four recurrence fields, so a Lite rule is never recurring.</summary>
    public int? RecurDays { get; set; }

    /// <summary>The daily time the recurring window opens, in <see cref="RecurTimeZone"/>, or null for a rule with no schedule.
    /// Set together with <see cref="RecurEndTime"/>; a window that crosses midnight has the end earlier than the start.</summary>
    public TimeOnly? RecurStartTime { get; set; }

    /// <summary>The daily time the recurring window closes (exclusive); see <see cref="RecurStartTime"/>.</summary>
    public TimeOnly? RecurEndTime { get; set; }

    /// <summary>The IANA id of the zone the recurring times are read in. Set whenever the times are.</summary>
    public string? RecurTimeZone { get; set; }

    /// <summary>Whether the rule carries a recurring schedule.</summary>
    public bool IsRecurring => RecurStartTime.HasValue;

    /// <summary>Checks the rule's recurrence fields and normalises <see cref="RecurTimeZone"/> to an IANA id (the host's own zone
    /// when times are given with none). The one check every write path (MCP, web, Viewer) runs; see <see cref="MuteRecurrence.TryNormalize"/>.</summary>
    public bool TryNormalizeRecurrence(out string? error)
    {
        var zone = RecurTimeZone;
        if (!MuteRecurrence.TryNormalize(RecurDays, RecurStartTime, RecurEndTime, ref zone, out error)) return false;
        RecurTimeZone = zone;
        return true;
    }

    /// <summary>Whether the recurring schedule is inside a window at <paramref name="nowUtc"/>; always true for a rule with none.
    /// This is the schedule alone: the rule's start, expiry and enabled flag are separate (see <see cref="IsInEffectAt"/>).</summary>
    public bool IsInWindowAt(DateTime nowUtc) =>
        MuteRecurrence.IsInWindowAt(RecurDays, RecurStartTime, RecurEndTime, RecurTimeZone, nowUtc);

    /// <summary>The UTC start of the next recurring window after <paramref name="nowUtc"/> that falls inside the rule's span, or
    /// null for a rule with no schedule or no later window. A rule that has not started yet is searched from its
    /// <see cref="StartsAtUtc"/>: it reports the first window after it begins, or the start itself when a window is already open then.</summary>
    public DateTime? NextWindowStartUtc(DateTime nowUtc)
    {
        DateTime? next;
        if (StartsAtUtc.HasValue && StartsAtUtc.Value > nowUtc)
        {
            /* The rule mutes nothing before it starts. If a window is open at that moment (it opened before the start, or opens exactly then),
               the rule begins muting at the start; otherwise the first window after the start is the next one. */
            next = IsRecurring && IsInWindowAt(StartsAtUtc.Value)
                ? StartsAtUtc.Value
                : MuteRecurrence.NextWindowStartUtc(RecurDays, RecurStartTime, RecurEndTime, RecurTimeZone, StartsAtUtc.Value);
        }
        else
        {
            next = MuteRecurrence.NextWindowStartUtc(RecurDays, RecurStartTime, RecurEndTime, RecurTimeZone, nowUtc);
        }

        if (next is null) return null;
        if (ExpiresAtUtc.HasValue && next.Value >= ExpiresAtUtc.Value) return null;
        return next;
    }

    /// <summary>Whether a repeating rule expires before any of its windows opens, so it would never apply (#13395). An edit passes the
    /// <paramref name="stored"/> rule: it is judged only when it moves the start, the expiry or the schedule, and an expiry in the past
    /// ends a rule on purpose. Call it after <see cref="TryNormalizeRecurrence"/>.</summary>
    public bool ExpiresBeforeAnyWindow(DateTime nowUtc, MuteRule? stored = null)
    {
        if (!IsRecurring || ExpiresAtUtc is not { } expires) return false;
        if (stored is not null
            && (expires <= nowUtc || (expires == stored.ExpiresAtUtc && StartsAtUtc == stored.StartsAtUtc && HasSameSchedule(stored))))
        {
            return false;
        }

        var from = StartsAtUtc is { } starts && starts > nowUtc ? starts : nowUtc;
        return !IsInWindowAt(from) && NextWindowStartUtc(nowUtc) is null;
    }

    /// <summary>Whether both rules carry the same schedule: the same days, times and zone (the zone compared ignoring case), or neither has one.</summary>
    public bool HasSameSchedule(MuteRule other) =>
        RecurDays == other.RecurDays
        && RecurStartTime == other.RecurStartTime
        && RecurEndTime == other.RecurEndTime
        && string.Equals(RecurTimeZone, other.RecurTimeZone, StringComparison.OrdinalIgnoreCase);

    /// <summary>The schedule as one line (<c>Mon,Tue 22:00-02:00 America/New_York</c>), or null for a rule with none.</summary>
    public string? ScheduleText => MuteRecurrence.Describe(RecurDays, RecurStartTime, RecurEndTime, RecurTimeZone);

    /// <summary>Whether the rule applies at <paramref name="nowUtc"/>: enabled, past its start, before its expiry, and (for a
    /// recurring rule) inside a window. The single "is this rule active now" check, so every path that mutes uses the schedule.
    /// Match fields are separate (see <see cref="MatchesAt"/>).</summary>
    public bool IsInEffectAt(DateTime nowUtc) =>
        Enabled && !IsExpiredAt(nowUtc) && !IsUpcomingAt(nowUtc) && IsInWindowAt(nowUtc);

    public string? Reason { get; set; }

    public string? ServerName { get; set; }

    /// <summary>The store id of the one server this rule covers, or null for a rule scoped by <see cref="ServerName"/> alone. A
    /// display name is not an identity: a blank name falls back to the host, so two databases on one Azure SQL Database logical
    /// server share it. A rule that carries an id is keyed on the id, and <see cref="ServerName"/> is only its label. Null keeps the
    /// name-keyed match.</summary>
    public int? ServerId { get; set; }

    /// <summary>The name of the one external alert source this rule covers (#5654), or null for a rule not limited to a source. A
    /// source is a service that raises alerts through Darling's channels with its own login. The name is the lower-case registry
    /// name, compared ignoring case. A rule that carries one matches only an alert from that source. Null still mutes an external
    /// alert when the other dimensions (server, metric, patterns) match. Lite never sets it.</summary>
    public string? ExternalSource { get; set; }

    /// <summary>Whether <paramref name="name"/> is a well-formed external source name (#5654): <c>^[a-z][a-z0-9_]{1,30}$</c>, the
    /// shape the source registry's check constraint holds every name to. The one check the MCP create and update tools and the web
    /// mute routes run, so none can store a name the registry could never hold (such a rule would mute nothing). Upper case is
    /// refused, not folded, and the refusal says so.</summary>
    public static bool IsValidExternalSource(string? name)
    {
        if (name is null || name.Length < 2 || name.Length > 31) return false;
        if (name[0] < 'a' || name[0] > 'z') return false;
        for (var i = 1; i < name.Length; i++)
        {
            var c = name[i];
            if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_')) return false;
        }
        return true;
    }

    /// <summary>The refusal text for a source name <see cref="IsValidExternalSource"/> rejects.</summary>
    public static string InvalidExternalSourceMessage(string? name) =>
        $"'external_source' is not a valid source name (got '{name}'). A source name is 2 to 31 characters, lower case: a letter, then letters, digits or underscores (e.g. 'nagios').";

    public string? MetricName { get; set; }
    public string? DatabasePattern { get; set; }
    public string? QueryTextPattern { get; set; }
    public string? WaitTypePattern { get; set; }
    public string? JobNamePattern { get; set; }

    /// <summary>Case-insensitive substring the alert's client application name must contain (#5640: mute
    /// SSMS cancels while still alerting on an application's own timeouts). A rule with this pattern never
    /// matches an alert that carries no client application, the same as every other text pattern.</summary>
    public string? ClientAppPattern { get; set; }

    /// <summary>Whether the rule's bound has passed as of <paramref name="nowUtc"/>. The clock-taking form,
    /// so a caller that already holds an injected clock judges expiry on the SAME instant it judges
    /// everything else — a rule read as unexpired by one clock and expired by another is a rule whose
    /// suppression decision depends on which line of the caller asked.</summary>
    public bool IsExpiredAt(DateTime nowUtc) => ExpiresAtUtc.HasValue && nowUtc >= ExpiresAtUtc.Value;

    public bool IsExpired => IsExpiredAt(DateTime.UtcNow);

    /// <summary>Whether the rule's start (#6231) is still ahead of <paramref name="nowUtc"/>: the rule exists but does not apply yet.</summary>
    public bool IsUpcomingAt(DateTime nowUtc) => StartsAtUtc.HasValue && nowUtc < StartsAtUtc.Value;

    /// <summary>The rule's state at <paramref name="nowUtc"/> as one word: <c>disabled</c> (paused by hand, whatever its times),
    /// <c>expired</c>, <c>upcoming</c> (its start is ahead) or <c>active</c>. The single place the word is decided, so the MCP read,
    /// the web list and the Viewer cannot disagree about which a rule is.</summary>
    public string StateAt(DateTime nowUtc) =>
        IsExpiredAt(nowUtc) ? "expired"
        : !Enabled ? "disabled"
        : IsUpcomingAt(nowUtc) ? "upcoming"
        : "active";

    public MuteRule Clone() => new()
    {
        Id = Id,
        Action = Action,
        Enabled = Enabled,
        CreatedAtUtc = CreatedAtUtc,
        ExpiresAtUtc = ExpiresAtUtc,
        StartsAtUtc = StartsAtUtc,
        RecurDays = RecurDays,
        RecurStartTime = RecurStartTime,
        RecurEndTime = RecurEndTime,
        RecurTimeZone = RecurTimeZone,
        Reason = Reason,
        ServerName = ServerName,
        ServerId = ServerId,
        ExternalSource = ExternalSource,
        MetricName = MetricName,
        DatabasePattern = DatabasePattern,
        QueryTextPattern = QueryTextPattern,
        WaitTypePattern = WaitTypePattern,
        JobNamePattern = JobNamePattern,
        ClientAppPattern = ClientAppPattern
    };

    /// <summary>The Action column (#7122): what the rule does with a matching alert, in the Viewer's own label. (The web list has no Action column: it marks a digest rule with "(to the daily digest)" on its scope cell and shows nothing for a mute rule.)</summary>
    public string ActionDisplay => IsDigestAction ? "Daily digest" : "Mute";

    /// <summary>The Starts column (#6231): "At once" for a rule with no start, the local start time otherwise, marked while it is still ahead.</summary>
    public string StartsDisplay => StartsAtUtc.HasValue
        ? StartsAtUtc.Value.ToLocalTime().ToString("g") + (IsUpcomingAt(DateTime.UtcNow) ? " (not started)" : "")
        : "At once";

    public string ExpiresDisplay => ExpiresAtUtc.HasValue
        ? (IsExpired ? "Expired" : ExpiresAtUtc.Value.ToLocalTime().ToString("g"))
        : "Never";

    public string CreatedDisplay => CreatedAtUtc.ToLocalTime().ToString("g");

    /// <summary>The Status column (#12805), in the web list's words: <see cref="StateAt"/> with <c>active</c> and
    /// <c>disabled</c> worded as Enabled and Paused. Both desktop apps bind it.</summary>
    public string StatusDisplay => StateAt(DateTime.UtcNow) switch
    {
        "expired" => "Expired",
        "disabled" => "Paused",
        "upcoming" => "Upcoming",
        _ => "Enabled",
    };

    /// <summary>The text of the button that flips <see cref="Enabled"/> (#12805), as the web's rows word it.</summary>
    public string ToggleVerb => Enabled ? "Pause" : "Enable";

    /// <summary>The match dimensions this rule constrains, one per entry, naming the fields <see cref="MatchesAt"/> tests.
    /// <see cref="Summary"/> and <see cref="MatchesEveryAlert"/> share it: a dimension missed here would make a rule
    /// narrowed only by it read as matching every alert.</summary>
    private List<string> MatchDescriptions(string? serverName)
    {
        var parts = new List<string>();
        if (MetricName != null) parts.Add(MetricName);
        if (ExternalSource != null) parts.Add($"from {ExternalSource}");
        if (serverName != null)
            parts.Add($"on {serverName}");
        else if (ServerId.HasValue)
            parts.Add($"on server #{ServerId.Value}");
        if (DatabasePattern != null) parts.Add($"db≈{DatabasePattern}");
        if (QueryTextPattern != null) parts.Add($"query≈{QueryTextPattern}");
        if (WaitTypePattern != null) parts.Add($"wait≈{WaitTypePattern}");
        if (JobNamePattern != null) parts.Add($"job≈{JobNamePattern}");
        if (ClientAppPattern != null) parts.Add($"app≈{ClientAppPattern}");
        return parts;
    }

    public string Summary => SummaryNaming(ServerName);

    /// <summary><see cref="Summary"/> with <paramref name="serverName"/> as the name of the rule's server, for a list that shows a shared
    /// name with its address (#14157).</summary>
    public string SummaryNaming(string? serverName)
    {
        var parts = MatchDescriptions(serverName);
        return parts.Count > 0 ? string.Join(", ", parts) : "(matches all alerts)";
    }

    /// <summary>
    /// True when the rule constrains nothing (no server, no metric, none of its patterns), so <see cref="Matches"/> accepts every
    /// alert on the store. The blast radius, not the age: a blanket rule makes a whole fleet read quiet, so it is severity-bearing
    /// wherever a mute is reported.
    /// </summary>
    public bool MatchesEveryAlert => MatchDescriptions(ServerName).Count == 0;

    /// <summary>
    /// True when the rule's <see cref="MetricName"/> names <paramref name="metricName"/>, rather than
    /// reaching it because the metric dimension is unconstrained (#3348). The metric dimension is exact
    /// (<see cref="StringComparison.OrdinalIgnoreCase"/> full-string equality, no substring or glob form),
    /// and <see cref="MatchesAt"/> routes its metric arm through here so the two cannot disagree.
    /// </summary>
    public bool NamesMetric(string? metricName) =>
        MetricName != null
        && string.Equals(MetricName, metricName, StringComparison.OrdinalIgnoreCase);

    public bool Matches(AlertMuteContext context) => MatchesAt(context, DateTime.UtcNow);

    /// <summary>Whether this is a digest rule (#7083) that applies to <paramref name="context"/> at <paramref name="nowUtc"/>:
    /// <see cref="MatchesAt"/>'s test, for the rules <see cref="MatchesAt"/> declines because they send to the digest instead of muting.</summary>
    public bool MatchesDigestAt(AlertMuteContext context, DateTime nowUtc) => IsDigestAction && MatchesDimensions(context, nowUtc);

    /// <summary>The line a held fire's history row carries as its reason: which digest rule held it, and the window it was in.</summary>
    public string DigestHoldReason()
    {
        var name = string.IsNullOrWhiteSpace(Reason) ? Summary : HoldReasonName(Reason);
        var window = ScheduleText;
        return window is null
            ? $"Held for the daily digest by a digest rule ({name})"
            : $"Held for the daily digest by a digest rule ({name}) inside its window {window}";
    }

    /// <summary>#7414: how many characters of an operator's rule reason a hold line carries.</summary>
    public const int HoldReasonOperatorChars = 200;

    /// <summary>#7414: how many characters of an agent-written rule reason a hold line carries. The hold line goes into the daily digest
    /// notification and the alert history, so an agent's text is kept short and labelled as the agent's.</summary>
    public const int HoldReasonAgentChars = 100;

    /// <summary>The suffix an agent's write appends to a rule reason: <c>[agent:&lt;id&gt;]</c>, or <c>[agent:&lt;id&gt; request &lt;uuid&gt;]</c> for a claimed write.</summary>
    private static readonly Regex s_agentSuffix = new(
        @"(\s*\[agent:[^\]\s]+( request [0-9a-fA-F-]{36})?\])+\s*$", RegexOptions.CultureInvariant, TimeSpan.FromSeconds(1));

    /// <summary>The rule reason as a hold line names it: one line (line breaks, control and invisible characters become a space or are dropped, so the
    /// text cannot start a line of its own in a notification body), cut to a fixed length, and labelled when an agent wrote it.</summary>
    internal static string HoldReasonName(string reason)
    {
        var trimmed = reason.Trim();
        var agent = s_agentSuffix.IsMatch(trimmed);
        var text = OneLine(agent ? s_agentSuffix.Replace(trimmed, string.Empty) : trimmed, agent ? HoldReasonAgentChars : HoldReasonOperatorChars);
        return agent ? "agent-written reason: " + text : text;
    }

    private static string OneLine(string value, int maxChars)
    {
        var builder = new StringBuilder(Math.Min(value.Length, maxChars));
        var pendingSpace = false;
        var cut = false;
        foreach (var rune in value.EnumerateRunes())
        {
            var category = Rune.GetUnicodeCategory(rune);
            if (category == UnicodeCategory.Format)
                continue;
            if (Rune.IsControl(rune) || Rune.IsWhiteSpace(rune) || category is UnicodeCategory.LineSeparator or UnicodeCategory.ParagraphSeparator)
            {
                pendingSpace = builder.Length > 0;
                continue;
            }

            var needed = (pendingSpace ? 1 : 0) + rune.Utf16SequenceLength;
            if (builder.Length + needed > maxChars)
            {
                cut = true;
                break;
            }

            if (pendingSpace)
                builder.Append(' ');
            pendingSpace = false;
            builder.Append(rune.ToString());
        }

        return cut ? builder.ToString() + "..." : builder.ToString();
    }

    /// <summary>
    /// <see cref="Matches"/> judged against a caller-supplied instant rather than the ambient clock, so a
    /// caller that already holds one decides the whole question on a single "now". Pure: no clock, no I/O.
    /// </summary>
    public bool MatchesAt(AlertMuteContext context, DateTime nowUtc) => !IsDigestAction && MatchesDimensions(context, nowUtc);

    /* The rule's own test, whatever its action: in effect now, and every dimension it constrains matches. A digest rule (#7083) is
       judged by MatchesDigestAt and never by MatchesAt, so the one check that mutes cannot be reached by a rule that does not mute. */
    private bool MatchesDimensions(AlertMuteContext context, DateTime nowUtc)
    {
        if (!IsInEffectAt(nowUtc)) return false;

        /* An id-keyed rule is decided on the id ALONE: the name is only the label the rule lists under, so a
           same-named sibling does not match and a renamed server does not escape. A context with no id never
           matches it. A rule without an id keeps the name test every stored rule was written against. */
        if (ServerId.HasValue)
        {
            if (context.ServerId != ServerId) return false;
        }
        else if (ServerName != null &&
            !string.Equals(ServerName, context.ServerName, StringComparison.OrdinalIgnoreCase))
            return false;

        /* A source rule is decided on the source ALONE for this dimension: a context with no source (every
           built-in alert, and Lite's) never matches it. A rule without a source skips the test, so it keeps
           muting an external alert on its other dimensions. */
        if (ExternalSource != null &&
            !string.Equals(ExternalSource, context.ExternalSource, StringComparison.OrdinalIgnoreCase))
            return false;

        if (MetricName != null && !NamesMetric(context.MetricName))
            return false;

        /* An alert that names several applications is muted only when the rule covers every one of them. */
        if (context.ClientApps is { Count: > 0 } apps)
        {
            foreach (var app in apps)
            {
                if (!Covers(ClientAppPattern, app))
                    return false;
            }
        }
        else if (!Covers(ClientAppPattern, context.ClientAppName))
            return false;

        /* #12626: an alert that covers several events is muted only when the rule covers every one of them. */
        if (context.Events is { Count: > 0 } events)
        {
            foreach (var e in events)
            {
                if (!CoversEvent(e.DatabaseName, e.QueryTexts, e.WaitType, e.JobName))
                    return false;
            }

            return true;
        }

        return CoversEvent(context.DatabaseName, new[] { context.QueryText }, context.WaitType, context.JobName);
    }

    private bool CoversEvent(string? database, IReadOnlyList<string?> queryTexts, string? waitType, string? jobName) =>
        Covers(DatabasePattern, database)
        && (QueryTextPattern == null || CoversQuery(queryTexts))
        && Covers(WaitTypePattern, waitType)
        && Covers(JobNamePattern, jobName);

    private static bool Covers(string? pattern, string? value) =>
        pattern == null || (value != null && value.Contains(pattern, StringComparison.OrdinalIgnoreCase));

    /* #12626: alert text holds a statement with its line breaks turned into spaces, so both sides are compared that way. */
    private bool CoversQuery(IReadOnlyList<string?> queryTexts)
    {
        var pattern = CollapseWhitespace(QueryTextPattern!);
        foreach (var text in queryTexts)
        {
            if (text != null && CollapseWhitespace(text).Contains(pattern, StringComparison.OrdinalIgnoreCase))
                return true;
        }

        return false;
    }

    private static string CollapseWhitespace(string value)
    {
        var builder = new StringBuilder(value.Length);
        var inRun = false;
        foreach (var c in value)
        {
            if (char.IsWhiteSpace(c))
            {
                if (!inRun)
                    builder.Append(' ');
                inRun = true;
                continue;
            }

            builder.Append(c);
            inRun = false;
        }

        return builder.ToString();
    }
}

/// <summary>One event of an alert that covers several (#12626): a blocked session, a deadlock, a long-running statement, a job.
/// An event with no values is one the alert cannot describe, so no rule that names a dimension covers it.</summary>
public sealed record AlertMuteEvent(
    string? DatabaseName = null, IReadOnlyList<string?>? Queries = null, string? WaitType = null, string? JobName = null)
{
    public IReadOnlyList<string?> QueryTexts => Queries ?? Array.Empty<string?>();
}

public class AlertMuteContext
{
    public string ServerName { get; set; } = "";

    /// <summary>The store id of the server the alert is about, when the producer knows it. A rule with a
    /// <see cref="MuteRule.ServerId"/> matches only a context carrying that id; a null here never matches an
    /// id-keyed rule.</summary>
    public int? ServerId { get; set; }

    /// <summary>The external alert source the alert came from (#5654), or null for an alert that did not come
    /// from one. A rule with a <see cref="MuteRule.ExternalSource"/> matches only a context carrying that
    /// source; a null here never matches it. Lite never sets it.</summary>
    public string? ExternalSource { get; set; }

    public string MetricName { get; set; } = "";
    public string? DatabaseName { get; set; }
    public string? QueryText { get; set; }
    public string? WaitType { get; set; }
    public string? JobName { get; set; }

    /// <summary>The events the alert covers (#12626). When set, a rule's database, query, wait type and job patterns must
    /// match every one of them, and the single values above are only what a mute dialog pre-fills.</summary>
    public IReadOnlyList<AlertMuteEvent>? Events { get; set; }

    /// <summary>The source name inside an external alert's metric name (<c>External:&lt;source&gt;:&lt;key&gt;</c>,
    /// #5654), or null for any other metric name. For a surface that holds the stored metric name and not the
    /// drain's own record of the source (the viewer's alert rows). A source name holds no colon, so the first
    /// colon after the prefix ends it.</summary>
    public static string? ExternalSourceOf(string? metricName)
    {
        if (metricName is null || !metricName.StartsWith(AlertFamily.ExternalMetricPrefix, StringComparison.Ordinal))
            return null;
        var rest = metricName.AsSpan(AlertFamily.ExternalMetricPrefix.Length);
        var colon = rest.IndexOf(':');
        return colon > 0 ? rest[..colon].ToString() : null;
    }
    /// <summary>The client application the alert is about (the attention events' client_app_name), or null
    /// when the alert has none. A rule with a <see cref="MuteRule.ClientAppPattern"/> never matches a null here (#5640).</summary>
    public string? ClientAppName { get; set; }

    /// <summary>Every client application the alert's text names, null for a top pair without one. When set, a
    /// <see cref="MuteRule.ClientAppPattern"/> must match all of them, and <see cref="ClientAppName"/> is only what a mute dialog pre-fills.</summary>
    public IReadOnlyList<string?>? ClientApps { get; set; }

    /// <summary>The heading of the Client Timeouts item that holds the top database and client application pair.</summary>
    public const string TopPairHeading = "Top database and client application pair (sampled events)";

    /// <summary>The longest query-text pattern a mute dialog pre-fills from an alert.</summary>
    public const int SeedQueryTextMax = 200;

    /// <summary>The query-text pattern a mute dialog pre-fills, or null. A withheld statement seeds nothing (#4348).
    /// Stored text may predate the statement filter, so the whole text goes through <paramref name="judgeStatement"/>
    /// before the cut to <see cref="SeedQueryTextMax"/> (#5320). Dialogs pass <c>SensitiveStatements.Text</c>.</summary>
    /// <param name="judgeStatement">The shared statement judge: returns clean text unchanged, else the withheld marker
    /// or null. Required, there is no unjudged overload.</param>
    public string? SeedQueryTextPattern(Func<string?, string?> judgeStatement)
    {
        ArgumentNullException.ThrowIfNull(judgeStatement);
        if (string.IsNullOrEmpty(QueryText))
        {
            return null;
        }

        var judged = judgeStatement(QueryText);
        if (string.IsNullOrWhiteSpace(judged) || WithheldStatementMarker.IsMarker(judged))
        {
            return null;
        }

        if (judged.Length <= SeedQueryTextMax)
        {
            return judged;
        }

        /* Do not cut between the halves of a surrogate pair. */
        var cut = char.IsHighSurrogate(judged[SeedQueryTextMax - 1]) ? SeedQueryTextMax - 1 : SeedQueryTextMax;
        return judged.Substring(0, cut);
    }

    /// <summary>The wait type pattern a mute dialog pre-fills, or null. A running query's wait type is what it waited on at that
    /// moment, so it is left out when the query text names the query.</summary>
    /// <param name="seededQueryText">What <see cref="SeedQueryTextPattern"/> returned for this alert.</param>
    public string? SeedWaitTypePattern(string? seededQueryText) =>
        string.IsNullOrEmpty(WaitType) || (MetricName == "Long-Running Query" && !string.IsNullOrWhiteSpace(seededQueryText))
            ? null
            : WaitType;

    /// <summary>Extracts Database, Query, Wait Type and Job Name from the two-space-indented label/value pairs of
    /// detail_text. Query values may span lines and use variant labels (Blocked Query, Blocking Query, Victim SQL).
    /// The single values all come from the first item that has any of them.</summary>
    /// <param name="metricName">The alert's metric name, when known. A custom alert rule (<c>"Custom:&lt;id&gt;"</c>)
    /// has no such dimensions, so its detail_text is not parsed (#3309).</param>
    public void PopulateFromDetailText(string? detailText, string? metricName = null)
    {
        if (string.IsNullOrEmpty(detailText)) return;

        /* #3309: a custom alert rule ("Custom:<id>") carries NO Database/Wait Type/Job/Query dimension. Its
           detail_text is the user-authored rule name/description, so DMV-label parsing it for a mute-context
           pre-fill is meaningless AND is the vector by which a crafted single-line name (e.g. "Database: master")
           could forge a label line. Skip it for custom alerts; their mute context is ServerName + MetricName. */
        if (metricName is not null && metricName.StartsWith("Custom:", StringComparison.Ordinal)) return;

        /* #5654: an external alert's text is another service's. Its title is one sanitized line and its detail may carry
           line breaks (#9576), so a title or a detail line that begins "Database: x" would read as a label line, so no dimension is pre-filled for it either. */
        if (metricName is not null && metricName.StartsWith(AlertFamily.ExternalMetricPrefix, StringComparison.Ordinal)) return;

        var events = new List<AlertMuteEvent>();
        var clientApps = new List<string?>();
        var block = new List<string>();
        var blankBefore = false;
        var seeded = false;
        int namedIncidents = 0, bareIncidents = 0;

        void EndBlock()
        {
            var isIncident = block.Count > 0 && s_incidentHeading.IsMatch(block[0].Trim());
            var named = ParseItem(block, metricName, events, clientApps, ref seeded);
            if (isIncident && named) namedIncidents++;
            else if (isIncident) bareIncidents++;
        }

        foreach (var raw in detailText.Split('\n'))
        {
            var line = raw.TrimEnd('\r');
            if (string.IsNullOrWhiteSpace(line))
            {
                blankBefore = true;
            }
            else if (blankBefore && !line.StartsWith("  ", StringComparison.Ordinal))
            {
                EndBlock();
                block.Clear();
                blankBefore = false;
            }

            block.Add(line);
        }

        EndBlock();
        /* #14637: where other incidents name their values, one that names none is an event the text cannot describe. On a
           summary row no incident names any, because its own items do. */
        if (namedIncidents > 0)
        {
            for (var i = 0; i < bareIncidents; i++) events.Add(new AlertMuteEvent());
        }

        Events = events.Count > 0 ? events : null;
        ClientApps = clientApps.Count > 0 ? clientApps : null;
    }

    /* The headings of AlertIncidentRenderer, whole: a database or a job can have a name that begins with "Incident". */
    private static readonly Regex s_incidentHeading = new(@"^Incident( \d+ of \d+)?$", RegexOptions.CultureInvariant, TimeSpan.FromSeconds(1));

    /* A client application line of the top pair or of the top list, which numbers its lines from the second on. */
    private static readonly Regex s_clientAppLine = new(@"^  Client Application(?: \d+)?: (.*)$", RegexOptions.CultureInvariant, TimeSpan.FromSeconds(1));

    /* #12626: one item of the flattened detail, a heading line and its "  Label: Value" lines. True when it names a value. */
    private bool ParseItem(List<string> lines, string? metricName, List<AlertMuteEvent> events, List<string?> clientApps, ref bool seeded)
    {
        if (lines.Count == 0) return false;

        var heading = lines[0].Trim();
        string? database = null, waitType = null, jobName = null, clientApp = null;
        var queries = new List<string?>();
        System.Text.StringBuilder? queryBuilder = null;
        var showsOneOfSeveral = heading.StartsWith("Blocking chain (x", StringComparison.Ordinal);

        foreach (var line in lines)
        {
            var trimmed = line.TrimStart();
            if (s_clientAppLine.Match(line) is { Success: true } appLine)
                clientApps.Add(appLine.Groups[1].Value.Trim());

            if (database == null && trimmed.StartsWith("Database: ", StringComparison.Ordinal))
            {
                FlushQuery(ref queryBuilder, queries);
                database = trimmed.Substring("Database: ".Length).Trim();
            }
            else if (database == null && trimmed.StartsWith("Subject: ", StringComparison.Ordinal)
                && metricName is "PostgreSQL Replication Slot Retention" or "PostgreSQL Vacuum Horizon Blocked" or "PostgreSQL pg_cron Job Failed")
            {
                /* #14637: the mute check of these alerts holds the slot, holder or job as the database. */
                FlushQuery(ref queryBuilder, queries);
                database = trimmed.Substring("Subject: ".Length).Trim();
            }
            else if (waitType == null && trimmed.StartsWith("Wait Type: ", StringComparison.Ordinal))
            {
                FlushQuery(ref queryBuilder, queries);
                waitType = trimmed.Substring("Wait Type: ".Length).Trim();
            }
            else if (jobName == null && TryExtractJobName(trimmed, out var job))
            {
                FlushQuery(ref queryBuilder, queries);
                jobName = job;
            }
            else if (jobName == null && metricName is null or "Long-Running Job"
                && trimmed.StartsWith("Current Duration: ", StringComparison.Ordinal))
            {
                /* The Long-Running Job item names its job in the heading only. */
                FlushQuery(ref queryBuilder, queries);
                jobName = heading;
            }
            else if (clientApp == null && trimmed.StartsWith("Client Application: ", StringComparison.Ordinal))
            {
                FlushQuery(ref queryBuilder, queries);
                clientApp = trimmed.Substring("Client Application: ".Length).Trim();
            }
            else if (trimmed.StartsWith(AlertIncidentRenderer.OccurrencesFactName + ": ", StringComparison.Ordinal)
                || trimmed.StartsWith(BlockingIncidentGrouper.BlockersLabel + ": ", StringComparison.Ordinal))
            {
                FlushQuery(ref queryBuilder, queries);
                showsOneOfSeveral = true;
            }
            else if (TryExtractQueryValue(trimmed, out var qv))
            {
                FlushQuery(ref queryBuilder, queries);
                queryBuilder = new System.Text.StringBuilder(qv);
            }
            else if (queryBuilder != null)
            {
                // Continuation lines from multi-line query values don't start
                // with the two-space indent used by ContextToDetailText fields.
                if (string.IsNullOrWhiteSpace(trimmed) || line.StartsWith("  ", StringComparison.Ordinal))
                {
                    FlushQuery(ref queryBuilder, queries);
                }
                else
                {
                    queryBuilder.Append(' ').Append(trimmed.Trim());
                }
            }
        }

        FlushQuery(ref queryBuilder, queries);
        if (clientApp == null && heading == TopPairHeading)
            clientApps.Add(null);

        if (!seeded && (database != null || waitType != null || jobName != null || clientApp != null || queries.Count > 0))
        {
            seeded = true;
            DatabaseName ??= database;
            WaitType ??= waitType;
            JobName ??= jobName;
            ClientAppName ??= clientApp;
            QueryText ??= queries.Count > 0 ? queries[0] : null;
        }

        /* "+N more ..." and a chain or session with no named values are events the text cannot describe. */
        var named = database != null || waitType != null || jobName != null || queries.Count > 0;
        if (named
            || heading.StartsWith('+')
            || heading.StartsWith("Blocking chain", StringComparison.Ordinal)
            || heading.StartsWith("Session ", StringComparison.Ordinal)
            || heading.StartsWith("Deadlock Victim", StringComparison.Ordinal))
        {
            events.Add(new AlertMuteEvent(database, queries, waitType, jobName));

            /* #14663: the item shows one sample of several events. The text cannot describe the others, except that the
               waits of one blocking incident share its database (BlockingIncidentGrouper.IdentityKey). */
            if (showsOneOfSeveral)
            {
                var isBlocking = metricName is OpenEngineAlerts.BlockingDetectedMetric or OpenEngineAlerts.BlockingWaitTimeMetric;
                events.Add(new AlertMuteEvent(isBlocking ? database : null));
            }
        }

        return named;
    }

    private static void FlushQuery(ref System.Text.StringBuilder? builder, List<string?> queries)
    {
        if (builder != null)
            queries.Add(builder.ToString());
        builder = null;
    }

    private static bool TryExtractJobName(string trimmed, out string value)
    {
        foreach (var prefix in new[] { "Job: ", "Job Name: " })
        {
            if (trimmed.StartsWith(prefix, StringComparison.Ordinal))
            {
                value = trimmed.Substring(prefix.Length).Trim();
                return true;
            }
        }
        value = "";
        return false;
    }

    private static bool TryExtractQueryValue(string trimmed, out string value)
    {
        foreach (var prefix in new[] { "Query: ", "Blocked Query: ", "Blocking Query: ", "Victim SQL: " })
        {
            if (trimmed.StartsWith(prefix, StringComparison.Ordinal))
            {
                value = trimmed.Substring(prefix.Length).Trim();
                return true;
            }
        }
        value = "";
        return false;
    }
}
