/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using PerformanceMonitor.Analysis;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// The channel an analysis finding is routed to (#3712).
/// </summary>
public enum FindingRoute
{
    /// <summary>The paging channels — email, Teams, Slack, PagerDuty, the generic webhook — and Lite's tray.
    /// Earned by corroboration; see <see cref="FindingRouting.Classify"/>.</summary>
    Page = 0,

    /// <summary>The daily digest and the web/MCP surfaces only. Nothing interrupts; nothing is suppressed —
    /// the finding is persisted, visible on every read surface the instant it fires, and recorded in the
    /// alert-history ledger with this route and the reason, so "why didn't this page" is answerable from the
    /// row.</summary>
    Digest = 1,
}

/// <summary>
/// The one routing decision for a finding: where it goes and why. <see cref="Reason"/> is one sentence naming the corroboration
/// components the decision read, so a re-weighting of the confidence formula cannot change what the row says happened.
/// </summary>
/// <param name="Route">Where the finding goes.</param>
/// <param name="Reason">Why, naming the components, never the confidence scalar.</param>
public sealed record FindingRouteDecision(FindingRoute Route, string Reason)
{
    /// <summary>The persisted spelling of <see cref="Route"/> (<c>page</c> / <c>digest</c>): the enum's name
    /// lower-cased, spelled through one method so the ledger, the MCP read and the digest reader agree on the
    /// text without each holding a copy. A NAME rather than an ordinal for the reason <c>Severity</c> is
    /// persisted by name — the column outlives any build.</summary>
    public string RouteText => FindingRouting.RouteText(Route);
}

/// <summary>
/// The read side of the routing gate (#3712), for a surface that marks persisted findings it kept off the paging
/// channels. Below <see cref="NotifySeverity"/> gets no marker, else
/// <see cref="FindingRouting.ClassifyPersisted"/> classifies.
/// </summary>
/// <param name="NotifySeverity">The notify floor the write path applied (<c>IAlertSettings.AnalysisNotifySeverity</c>).</param>
/// <param name="UncorroboratedRoute">The knob the write path applied (<c>IAlertSettings.UncorroboratedFindingRoute</c>).</param>
public sealed record FindingRoutingLens(double NotifySeverity, FindingRoute UncorroboratedRoute)
{
    /// <summary>
    /// #10486: true when <see cref="UncorroboratedRoute"/> is the shipped default the reader took, not a value it read. The Darling
    /// Viewer cannot read darling.json's knob. Lite reads its own setting and never sets it.
    /// </summary>
    public bool RouteAssumed { get; init; }

    /// <summary>
    /// The reason a persisted finding did not page, or null when it paged or was never a paging candidate. Built from the persisted
    /// fields only (root key, confidence, chain length) through <see cref="FindingRouting.ClassifyPersisted"/>.
    /// </summary>
    public string? NotPagedReason(AnalysisFinding finding)
    {
        if (finding is null)
            throw new ArgumentNullException(nameof(finding));

        if (finding.Severity < NotifySeverity)
            return null;

        var decision = FindingRouting.ClassifyPersisted(
            finding.RootFactKey, finding.Confidence, finding.FactCount, UncorroboratedRoute,
            finding.Severity, NotifySeverity, RecurrenceLabeler.TryReadLabel(finding.StoryText)?.RecurrenceWeeks);
        return decision.Route == FindingRoute.Digest ? decision.Reason : null;
    }
}

/// <summary>
/// The pure routing gate both SKUs consult before a finding reaches a paging channel (#3712). A finding pages on a
/// chain of two or more facts, a matched co-fire check, the absolution or same-statement-pileup story, or a
/// PostgreSQL corruption root (#12203, no corroboration needed).
/// <para>#7084: a recurrence-labelled story goes to the digest, as does a one-fact story under the notify bar plus
/// <see cref="OneFactPageMargin"/> even with a match. The absolution, pileup and corruption arms are exempt.</para>
/// <para>Everything else goes to the digest, including an extreme single (#3526), since no marker records it.</para>
/// <para>It reads the components, not the confidence scalar, so a formula constant cannot move the paging bar.
/// <see cref="ClassifyPersisted"/> inverts the scalar for stored rows, which lack components.</para>
/// <para><see cref="UncorroboratedFindingRoute"/> <c>digest</c> (shipped) or <c>page</c>. Corroborated findings always
/// page.</para>
/// </summary>
public static class FindingRouting
{
    /// <summary>
    /// #7084: how far above the notify bar a one-fact story's severity must sit before its matched amplifier check earns a page
    /// (1.5 + 0.25 = 1.75 at the shipped bar). A second fact in the chain pages at any severity.
    /// </summary>
    public const double OneFactPageMargin = 0.25;

    /// <summary>The persisted spelling of <see cref="FindingRoute.Page"/>.</summary>
    public const string PageText = "page";

    /// <summary>The persisted spelling of <see cref="FindingRoute.Digest"/>.</summary>
    public const string DigestText = "digest";

    /// <summary>The persisted / wire spelling of a route — see <see cref="FindingRouteDecision.RouteText"/>.</summary>
    public static string RouteText(FindingRoute route) => route == FindingRoute.Digest ? DigestText : PageText;

    /// <summary>The persisted / wire spelling as an extension, so a settings writer reads as
    /// <c>root["…"] = App.X.…</c>, the conversion hanging off the value rather than wrapping it.</summary>
    public static string ToWireText(this FindingRoute route) => RouteText(route);

    /// <summary>
    /// Parses a route's persisted or configured spelling (<c>page</c> / <c>digest</c>, case-insensitive,
    /// trimmed). Null for anything else, so a hand-edited value neither throws nor silently becomes a page.
    /// </summary>
    public static FindingRoute? TryParseRoute(string? text)
    {
        if (string.IsNullOrWhiteSpace(text))
            return null;

        var trimmed = text.Trim();
        if (string.Equals(trimmed, PageText, StringComparison.OrdinalIgnoreCase))
            return FindingRoute.Page;
        if (string.Equals(trimmed, DigestText, StringComparison.OrdinalIgnoreCase))
            return FindingRoute.Digest;
        return null;
    }

    /// <summary>
    /// Routes a finding from this run. Pure: no clock, I/O or settings beyond <paramref name="uncorroboratedRoute"/>.
    /// </summary>
    /// <param name="finding">The finding, with the write-path components populated.</param>
    /// <param name="uncorroboratedRoute">Where a lone uncorroborated fact goes.</param>
    /// <param name="notifySeverity">The notify bar for the one-fact rule (#7084). The recurrence label is read off the
    /// story text.</param>
    public static FindingRouteDecision Classify(AnalysisFinding finding, FindingRoute uncorroboratedRoute, double notifySeverity)
    {
        if (finding is null)
            throw new ArgumentNullException(nameof(finding));

        return Classify(
            finding.RootFactKey, finding.FactCount, finding.MatchedAmplifiers, finding.DefinedAmplifiers,
            uncorroboratedRoute, finding.Severity, notifySeverity,
            RecurrenceLabeler.TryReadLabel(finding.StoryText)?.RecurrenceWeeks);
    }

    /// <summary>
    /// The arithmetic behind <see cref="Classify(AnalysisFinding, FindingRoute, double)"/>, exposed for tests. The first
    /// arm that holds names the reason.
    /// </summary>
    /// <param name="severity">The story's severity. At the default (infinity) the one-fact rule never fires.</param>
    /// <param name="notifySeverity">The notify bar the one-fact rule measures against.</param>
    /// <param name="recurringWeeks">Consecutive weeks on the recurrence label, or null. A labelled story goes to the
    /// digest (#7084).</param>
    public static FindingRouteDecision Classify(
        string? rootFactKey, int factCount, int matchedAmplifiers, int definedAmplifiers,
        FindingRoute uncorroboratedRoute,
        double severity = double.PositiveInfinity, double notifySeverity = 0.0, int? recurringWeeks = null)
    {
        if (string.Equals(rootFactKey, StoryConfidence.AbsolutionRootKey, StringComparison.Ordinal))
            return new FindingRouteDecision(FindingRoute.Page,
                "absolution: every fact was scored and none rooted a finding, 1.0 by construction, not a lone fact.");

        if (string.Equals(rootFactKey, StoryConfidence.PileupRootKey, StringComparison.Ordinal))
            return new FindingRouteDecision(FindingRoute.Page,
                "detector-measured: the same-statement pileup is a directly observed convoy against its own baseline: 1.0 by construction, not a lone fact.");

        if (IsPageBlockingCertificate(rootFactKey, severity))
            return new FindingRouteDecision(FindingRoute.Page, CertificateReason);
        if (IsPageBlockingCorruption(rootFactKey, severity))
            return new FindingRouteDecision(FindingRoute.Page,
                string.Equals(rootFactKey, PgTargetFactKeys.ChecksumFailures, StringComparison.Ordinal) ? ChecksumFailureReason : CorruptionLogReason);

        if (recurringWeeks is { } weeks)
            return HeldBy(uncorroboratedRoute, RecurringReason(weeks));

        if (factCount >= 2)
            return new FindingRouteDecision(FindingRoute.Page,
                $"corroborated: {factCount.ToString(CultureInfo.InvariantCulture)} facts in the chain, each traversed edge is a fired predicate onto a fact that itself scored.");

        if (matchedAmplifiers >= 1 && IsOneFactAtTheBar(severity, notifySeverity))
            return HeldBy(uncorroboratedRoute, OneFactReason(severity, notifySeverity));

        if (matchedAmplifiers >= 1)
            return new FindingRouteDecision(FindingRoute.Page,
                $"corroborated: a co-fire check matched ({matchedAmplifiers.ToString(CultureInfo.InvariantCulture)} of {definedAmplifiers.ToString(CultureInfo.InvariantCulture)} amplifier checks on the root fact): another fact the engine went looking for was there.");

        /* A story has at least its root; a factCount below 1 is a caller that never set it, and the sentence
           should still be true of a lone fact rather than claim "0 facts". */
        var chain = Math.Max(1, factCount).ToString(CultureInfo.InvariantCulture);
        var uncorroborated = definedAmplifiers > 0
            ? $"uncorroborated: a lone fact, {chain} fact in the chain and 0 of {definedAmplifiers.ToString(CultureInfo.InvariantCulture)} co-fire checks matched."
            : $"uncorroborated: a lone fact, {chain} fact in the chain and no co-fire checks defined for its root.";

        return uncorroboratedRoute == FindingRoute.Page
            ? new FindingRouteDecision(FindingRoute.Page, uncorroborated + " Paged because analysis.uncorroborated_route is 'page'.")
            : new FindingRouteDecision(FindingRoute.Digest, uncorroborated);
    }

    /// <summary>
    /// Routes a stored finding, whose components were not persisted. Chain length and root key answer three arms, and
    /// the matched check is inferred from confidence above <see cref="StoryConfidence.Floor"/> in a one-fact story. A
    /// legacy lone symptom at 1.0 is uncorroborated (<see cref="StoryConfidence.DescribeBasis"/>).
    /// <para>For display only, never for paging, which <see cref="Classify(AnalysisFinding, FindingRoute, double)"/>
    /// decides.</para>
    /// </summary>
    /// <param name="severity">The row's severity (#7084).</param>
    /// <param name="notifySeverity">The notify bar the write path applied.</param>
    /// <param name="recurringWeeks">From the story text (<see cref="RecurrenceLabeler.TryReadLabel"/>), or null.</param>
    public static FindingRouteDecision ClassifyPersisted(
        string? rootFactKey, double confidence, int factCount, FindingRoute uncorroboratedRoute,
        double severity, double notifySeverity, int? recurringWeeks)
    {
        if (string.Equals(rootFactKey, StoryConfidence.AbsolutionRootKey, StringComparison.Ordinal)
            || string.Equals(rootFactKey, StoryConfidence.PileupRootKey, StringComparison.Ordinal)
            || IsPageBlockingCertificate(rootFactKey, severity)
            || IsPageBlockingCorruption(rootFactKey, severity)
            || recurringWeeks is not null
            || factCount >= 2)
        {
            /* The arms the persisted row answers exactly; the components are the same ones Classify reads. */
            return Classify(rootFactKey, factCount, matchedAmplifiers: 0, definedAmplifiers: 0, uncorroboratedRoute,
                severity, notifySeverity, recurringWeeks);
        }

        if (StoryConfidence.IsLegacyPathShape(confidence, factCount))
        {
            return uncorroboratedRoute == FindingRoute.Page
                ? new FindingRouteDecision(FindingRoute.Page, "uncorroborated: a lone symptom persisted at the path-shape 1.0 of the older confidence formula, which is not an evidence score. Paged because analysis.uncorroborated_route is 'page'.")
                : new FindingRouteDecision(FindingRoute.Digest, "uncorroborated: a lone symptom persisted at the path-shape 1.0 of the older confidence formula, which is not an evidence score.");
        }

        /* The one re-derived arm. A one-fact story's path-depth term is exactly 0, so anything above the
           floor came from the amplifier share, i.e. from at least one matched check. 1e-9 is the same
           tolerance StoryConfidence uses for its own exact comparisons. */
        if (confidence > StoryConfidence.Floor + 1e-9)
        {
            if (IsOneFactAtTheBar(severity, notifySeverity))
                return HeldBy(uncorroboratedRoute, OneFactReason(severity, notifySeverity));

            return new FindingRouteDecision(FindingRoute.Page,
                "corroborated: a co-fire check matched, re-derived from the persisted confidence, which a one-fact story earns above the 0.20 floor only through the amplifier share.");
        }

        return uncorroboratedRoute == FindingRoute.Page
            ? new FindingRouteDecision(FindingRoute.Page, "uncorroborated: a lone fact at the 0.20 floor, no co-fire check matched. Paged because analysis.uncorroborated_route is 'page'.")
            : new FindingRouteDecision(FindingRoute.Digest, "uncorroborated: a lone fact at the 0.20 floor, no co-fire check matched.");
    }

    private const string CertificateReason =
        "certificate: a monitored PostgreSQL server's TLS certificate is expired, not yet valid or within 7 days of expiry, so client connections fail. A lone fact here is a full outage, not noise.";

    /// <summary>
    /// #12189: the PostgreSQL TLS certificate fact pages on its own. An expired or not-yet-valid certificate, or one within
    /// <see cref="PgTargetScorer.TlsCertCriticalDays"/> of expiry, fails every verifying client and nothing else corroborates it.
    /// Gated on the score so the 30-day warning (under <see cref="PgTargetScorer.TlsCertCriticalScore"/>) stays a lone fact for the digest.
    /// </summary>
    private static bool IsPageBlockingCertificate(string? rootFactKey, double severity)
        => string.Equals(rootFactKey, PgTargetFactKeys.TlsCertificateExpiry, StringComparison.Ordinal)
           && severity >= PgTargetScorer.TlsCertCriticalScore;

    private const string ChecksumFailureReason =
        "checksum: a monitored PostgreSQL server reported data page checksum failures, so its storage returned a damaged page. A lone fact here is silent corruption, not noise.";

    private const string CorruptionLogReason =
        "corruption log: a monitored PostgreSQL server logged damaged page or invalid block errors, the same signal as a checksum failure. A lone fact here is silent corruption, not noise.";

    /// <summary>
    /// #12203: the PostgreSQL checksum-failure and corruption-log facts page on their own, because nothing else corroborates a bad
    /// page and waiting for the digest leaves corruption unreported. Gated on the score
    /// (<see cref="PgTargetScorer.ChecksumFailuresBand"/>, <see cref="PgTargetScorer.CorruptionLogEventsBand"/>).
    /// </summary>
    private static bool IsPageBlockingCorruption(string? rootFactKey, double severity)
        => (string.Equals(rootFactKey, PgTargetFactKeys.ChecksumFailures, StringComparison.Ordinal) && severity >= PgTargetScorer.ChecksumFailuresBand)
           || (string.Equals(rootFactKey, PgTargetFactKeys.CorruptionLogEvents, StringComparison.Ordinal) && severity >= PgTargetScorer.CorruptionLogEventsBand);

    private static bool IsOneFactAtTheBar(double severity, double notifySeverity)
        => severity < notifySeverity + OneFactPageMargin;

    private static string RecurringReason(int weeks)
        => $"recurring: this weekday and hour for {weeks.ToString(CultureInfo.InvariantCulture)} weeks, the story keeps a weekly schedule, so it goes to the digest with its severity and label unchanged.";

    private static string OneFactReason(double severity, double notifySeverity)
        => $"one fact at the bar: severity {severity.ToString("F2", CultureInfo.InvariantCulture)} is under {(notifySeverity + OneFactPageMargin).ToString("F2", CultureInfo.InvariantCulture)} (notify bar {notifySeverity.ToString("F2", CultureInfo.InvariantCulture)} + {OneFactPageMargin.ToString("F2", CultureInfo.InvariantCulture)}) and no second fact corroborates it. A co-fire check matched, but that alone does not page this close to the bar.";

    /// <summary>A rule that holds a finding off the page: the digest, unless the operator's knob restores paging.</summary>
    private static FindingRouteDecision HeldBy(FindingRoute uncorroboratedRoute, string reason)
        => uncorroboratedRoute == FindingRoute.Page
            ? new FindingRouteDecision(FindingRoute.Page, reason + " Paged because analysis.uncorroborated_route is 'page'.")
            : new FindingRouteDecision(FindingRoute.Digest, reason);
}
