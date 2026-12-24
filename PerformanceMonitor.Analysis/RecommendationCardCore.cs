/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text;
using PerformanceMonitor.Analysis.Baselines;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The three severity bands a Recommendations card shows (#10486). Ordinals match Lite's <c>LiteRecommendationSeverity</c> and
/// the Viewer's <c>RecommendationSeverity</c> (Info &lt; Warning &lt; Critical), so a descending sort on either is a
/// descending sort on severity.
/// </summary>
public enum RecommendationSeverityBand
{
    Info = 0,
    Warning = 1,
    Critical = 2
}

/// <summary>
/// What a Recommendations card shows, for Lite's card and the Darling Viewer's card alike (#10486). Pure: no WPF, no store, no
/// clock. The static members are the parts both apps compute the same way before a card exists: the severity band, advice
/// composition, co-fired line, incident header and the two default state messages.
/// </summary>
public sealed class RecommendationCardCore
{
    /// <summary>The prefix of the not-paged line, so the line reads as a delivery status rather than as more advice.</summary>
    public const string NotPagedPrefix = "Not paged: ";

    /// <summary>
    /// #10486: the prefix when the reader did not know the uncorroborated route and took the shipped default, so the line says the
    /// hold it reports rests on that assumption (a route set only in darling.json may have paged the finding).
    /// </summary>
    public const string NotPagedAssumedRoutePrefix = "Not paged (assuming the default digest route): ";

    /// <summary>The text shown when the engine has not yet collected its minimum history and supplied no message of its own.</summary>
    public const string DefaultInsufficientDataMessage =
        "Still collecting: recommendations appear once the engine has at least 24 hours of history. " +
        "Keep the collector running and check back later.";

    /// <summary>
    /// The text shown when the analysis window collected nothing and the engine supplied no message of its own (#3524/#3551): a
    /// dead collector or an unreachable target, never the all-clear.
    /// </summary>
    public const string DefaultWindowEmptyMessage =
        "Nothing was collected in this analysis window, so nothing was measured. This is not an all-clear.";

    /// <summary>
    /// Appended to every window-empty message so the reader lands on the surface that diagnoses a dead collector, the in-app
    /// rendering of the pointer the MCP <c>analyze_server</c> tool appends.
    /// </summary>
    public const string WindowEmptyCollectionHealthPointer =
        "Check the Collection Health tab to see when collectors last succeeded.";

    private readonly ServerClock _serverClock;

    /// <param name="severity">The finding's band.</param>
    /// <param name="title">The card heading, as the app shows it.</param>
    /// <param name="database">The affected database, or null or empty if server-scoped.</param>
    /// <param name="adviceText">The advice prose, or null.</param>
    /// <param name="copyPasteSql">The copy-paste fix, or null.</param>
    /// <param name="notPagedReason">#3712: why routing kept this off email, webhooks and tray, or null.</param>
    /// <param name="serverName">The monitored server's name, for the Ask-AI prompt.</param>
    /// <param name="windowStartUtc">UTC start of the finding's window, or null.</param>
    /// <param name="windowEndUtc">UTC end of the finding's window, or null.</param>
    /// <param name="serverClock">The server's clock (#4766) for the Ask-AI window. Null reads it in UTC.</param>
    /// <param name="notPagedRouteAssumed">#10486: the route behind <paramref name="notPagedReason"/> was the shipped default, not
    /// read.</param>
    public RecommendationCardCore(
        RecommendationSeverityBand severity, string title, string? database, string? adviceText, string? copyPasteSql,
        string? notPagedReason, string serverName, DateTime? windowStartUtc, DateTime? windowEndUtc, ServerClock? serverClock = null,
        bool notPagedRouteAssumed = false)
    {
        NotPagedRouteAssumed = notPagedRouteAssumed;
        Severity = severity;
        Title = title ?? string.Empty;
        Database = string.IsNullOrEmpty(database) ? null : database;
        AdviceText = adviceText;
        CopyPasteSql = copyPasteSql;
        NotPagedReason = string.IsNullOrWhiteSpace(notPagedReason) ? null : notPagedReason.Trim();
        ServerName = serverName ?? string.Empty;
        WindowStartUtc = windowStartUtc;
        WindowEndUtc = windowEndUtc;
        _serverClock = serverClock ?? ServerClock.Utc;
    }

    /// <summary>The finding's band (drives the badge glyph and colour).</summary>
    public RecommendationSeverityBand Severity { get; }

    /// <summary>The card heading.</summary>
    public string Title { get; }

    /// <summary>The affected database, or null for a server-scoped finding.</summary>
    public string? Database { get; }

    /// <summary>The advice prose, or null.</summary>
    public string? AdviceText { get; }

    /// <summary>The copy-paste fix, or null.</summary>
    public string? CopyPasteSql { get; }

    /// <summary>Why the finding did not page, or null.</summary>
    public string? NotPagedReason { get; }

    /// <summary>Whether the route behind <see cref="NotPagedReason"/> was assumed rather than read (#10486).</summary>
    public bool NotPagedRouteAssumed { get; }

    /// <summary>The monitored server's name.</summary>
    public string ServerName { get; }

    /// <summary>UTC start of the finding's window, or null.</summary>
    public DateTime? WindowStartUtc { get; }

    /// <summary>UTC end of the finding's window, or null.</summary>
    public DateTime? WindowEndUtc { get; }

    /// <summary>Short uppercase severity label for the badge, e.g. "CRITICAL".</summary>
    public string SeverityLabel => LabelFor(Severity);

    /// <summary>A glyph for the badge (Segoe MDL2 Assets code point) per severity.</summary>
    public string SeverityGlyph => Severity switch
    {
        RecommendationSeverityBand.Critical => "", // error / critical
        RecommendationSeverityBand.Warning => "",  // warning triangle
        _ => ""                                     // info
    };

    /// <summary>The affected database wrapped in brackets, or empty for a server-scoped finding (so the line collapses).</summary>
    public string DatabaseBracketed => Database is null ? string.Empty : $"[{Database}]";

    /// <summary>Whether a database line is shown at all.</summary>
    public bool HasDatabase => Database is not null;

    /// <summary>Whether there is advice prose to show.</summary>
    public bool HasAdvice => !string.IsNullOrEmpty(AdviceText);

    /// <summary>Whether "Copy fix" is shown: only when a copy-paste statement exists.</summary>
    public bool ShowCopyFix => !string.IsNullOrEmpty(CopyPasteSql);

    /// <summary>#3712: the "Not paged" line, the gate's reason with its prefix, or empty when there is none.</summary>
    public string NotPagedText => NotPagedReason is null
        ? string.Empty
        : (NotPagedRouteAssumed ? NotPagedAssumedRoutePrefix : NotPagedPrefix) + NotPagedReason;

    /// <summary>Whether the not-paged line is shown (a delivered finding, or one below the notify floor, has nothing to say here).</summary>
    public bool ShowNotPaged => NotPagedReason is not null;

    /// <summary>
    /// The MCP investigation prompt "Ask AI" copies. The window is in the monitored server's local time, each end converted with
    /// the offset the server's clock had at that instant (#4766), so a finding from before a daylight saving change reads right.
    /// </summary>
    public string AskAiPrompt
    {
        get
        {
            var (from, to) = ServerLocalWindow(DateTime.UtcNow);
            return RecommendationAskAiPrompt.Build(ServerName, Title, from, to);
        }
    }

    /// <summary>
    /// The finding's window in the monitored server's local time, each end on its own instant's offset, or the shared fallback (the
    /// two hours before <paramref name="utcNow"/>) when the finding carried no window.
    /// </summary>
    public (DateTime From, DateTime To) ServerLocalWindow(DateTime utcNow)
    {
        if (WindowStartUtc is { } su && WindowEndUtc is { } eu)
            return (_serverClock.ToServerLocal(su), _serverClock.ToServerLocal(eu));

        return RecommendationAskAiPrompt.FallbackWindow(_serverClock, utcNow);
    }

    /// <summary>Short uppercase label for a band, e.g. "CRITICAL", shared by the badge and the incident header.</summary>
    public static string LabelFor(RecommendationSeverityBand band) => band switch
    {
        RecommendationSeverityBand.Critical => "CRITICAL",
        RecommendationSeverityBand.Warning => "WARNING",
        _ => "INFO"
    };

    /// <summary>
    /// The engine's severity (0 to about 2.0) on the three bands, with the cutoffs every recommendation reader uses: 1.5 and above
    /// Critical, 0.75 and above Warning, else Info.
    /// </summary>
    public static RecommendationSeverityBand Band(double severity)
    {
        if (severity >= 1.5)
            return RecommendationSeverityBand.Critical;
        if (severity >= 0.75)
            return RecommendationSeverityBand.Warning;
        return RecommendationSeverityBand.Info;
    }

    /// <summary>
    /// The card heading for a finding: the advice headline, else the root fact key. A per-query finding adds its query hash and
    /// database (#13056), because several of them share one headline. The headline itself stays without them: notifications print it.
    /// </summary>
    public static string TitleFor(AnalysisFinding finding)
    {
        ArgumentNullException.ThrowIfNull(finding);
        var advice = FactAdvice.GetComposedForFinding(finding);
        if (string.IsNullOrEmpty(advice?.Headline))
            return finding.RootFactKey;

        return advice.Headline + QueryLabel(finding);
    }

    /// <summary>
    /// The title without the query <see cref="TitleFor"/> added, for <see cref="AppendCoFired"/>: findings about several queries count once there,
    /// so they do not push the other findings out of its three names.
    /// </summary>
    public static string CoFiredTitleFor(AnalysisFinding finding, string title)
    {
        ArgumentNullException.ThrowIfNull(finding);
        ArgumentNullException.ThrowIfNull(title);
        var label = QueryLabel(finding);
        return label.Length > 0 && title.EndsWith(label, StringComparison.Ordinal) ? title[..^label.Length] : title;
    }

    private static string QueryLabel(AnalysisFinding finding)
    {
        var key = finding.RootFactKey ?? string.Empty;
        if (!key.StartsWith(FactIdentity.SqlServerBadActorPrefix, StringComparison.Ordinal) || key.Length == FactIdentity.SqlServerBadActorPrefix.Length)
            return string.Empty;

        var query = $": query {key[FactIdentity.SqlServerBadActorPrefix.Length..]}";
        return string.IsNullOrEmpty(finding.DatabaseName) ? query : $"{query} in {finding.DatabaseName}";
    }

    /// <summary>
    /// The advice prose from an <see cref="AdviceBlock"/>: the remediation line, with the investigation line after it when present.
    /// Null when no advice matched the root fact key or both lines are empty.
    /// </summary>
    public static string? ComposeAdvice(AdviceBlock? advice)
    {
        if (advice is null)
            return null;

        var sb = new StringBuilder();
        if (!string.IsNullOrEmpty(advice.Remediation))
            sb.Append(advice.Remediation);
        if (!string.IsNullOrEmpty(advice.Investigation))
        {
            if (sb.Length > 0)
                sb.Append(' ');
            sb.Append(advice.Investigation);
        }

        return sb.Length == 0 ? null : sb.ToString();
    }

    /// <summary>
    /// Appends the "what else fired in this analysis window" line (<see cref="CoFiredSummary"/>) to each item's advice, so related
    /// findings point at each other. No-op for one item. The accessors let each app keep its own item type.
    /// </summary>
    public static void AppendCoFired<T>(
        IReadOnlyList<T> items, Func<T, string> title, Func<T, double> severity, Func<T, string?> getAdvice, Action<T, string> setAdvice)
    {
        ArgumentNullException.ThrowIfNull(items);
        if (items.Count <= 1)
            return;

        var windowTitles = new List<(string Title, double Severity)>(items.Count);
        foreach (var it in items)
            windowTitles.Add((title(it), severity(it)));

        foreach (var it in items)
        {
            var line = CoFiredSummary.Line(CoFiredSummary.OtherTitles(title(it), windowTitles));
            if (line is null)
                continue;
            var advice = getAdvice(it);
            setAdvice(it, string.IsNullOrEmpty(advice) ? line : advice + " " + line);
        }
    }

    /// <summary>The incident section's header: the primary finding's title, the finding count when more than one, and the band.</summary>
    public static string IncidentHeader(string primaryTitle, int count, RecommendationSeverityBand band) =>
        count > 1
            ? $"{primaryTitle}, {count} findings, {LabelFor(band).ToLowerInvariant()}"
            : $"{primaryTitle}, {LabelFor(band).ToLowerInvariant()}";

    /// <summary>The insufficient-data text: the engine's own message, or <see cref="DefaultInsufficientDataMessage"/> when it is blank.</summary>
    public static string InsufficientDataText(string? engineMessage) =>
        string.IsNullOrWhiteSpace(engineMessage) ? DefaultInsufficientDataMessage : engineMessage;

    /// <summary>
    /// The window-empty text: the engine's own message, or <see cref="DefaultWindowEmptyMessage"/> when it is blank, always followed
    /// by <see cref="WindowEmptyCollectionHealthPointer"/>.
    /// </summary>
    public static string WindowEmptyText(string? engineMessage) =>
        (string.IsNullOrWhiteSpace(engineMessage) ? DefaultWindowEmptyMessage : engineMessage) + " " + WindowEmptyCollectionHealthPointer;
}
