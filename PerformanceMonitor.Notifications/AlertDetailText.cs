/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// The alert's flat detail block and the one rule every channel applies before rendering it. <see cref="AlertContext.Details"/>
/// is structured, <c>DetailText</c> is prose (what happened, cost, remedy). Self-alerts carry only prose with
/// <c>context: null</c>, so a structured-only channel would drop the remedy (#3296).
/// <para>The webhook T-SQL redaction (<c>WebhookAlertService.RedactForWebhook</c>) targets generated
/// <see cref="AlertDetailItem.IsCodeBlock"/> bodies and <see cref="AlertDetailItem.Remediation"/> actions. A command the
/// prose names (#2109) is the recovery action and is not redacted. A generated command never reaches this text, pinned by
/// <c>Lite.Tests.AnalysisNotificationTests.TheGeneratedRemediationCommand_RidesOnlyInTheCodeBlockItem_NeverInTheProseDetailText</c>.
/// </para>
/// </summary>
public static class AlertDetailText
{
    /// <summary>
    /// Flattens an <see cref="AlertContext"/> into the plain-text detail block persisted in alert history
    /// and rendered in plain-text notification bodies. Null when there is nothing to render.
    /// <para>Lives here because <see cref="ProseForDelivery"/> compares against it and this project cannot see
    /// the Alerting project. <c>AlertContextBuilders.ContextToDetailText</c> forwards to it.</para>
    /// </summary>
    public static string? Flatten(AlertContext? context)
    {
        if (context == null || context.Details.Count == 0)
        {
            return null;
        }

        var sb = new System.Text.StringBuilder();
        foreach (var detail in context.Details)
        {
            if (sb.Length > 0)
            {
                sb.AppendLine();
            }

            sb.AppendLine(detail.Heading);
            foreach (var (label, value) in detail.Fields)
            {
                sb.AppendLine($"  {label}: {value}");
            }
        }

        /* #5642: the persisted detail text carries the sample-age line, once, as its last line. A context
           with no Details still flattens to null (CPU's context has none by design, #3653 A8e): its hand-built
           text carries the line itself, built with SampleAgeLine, and the channel renderers print the typed
           field only when the prose does not already carry it. */
        var ageLine = SampleAgeLine(context.NewestSample);
        if (ageLine is not null)
        {
            sb.AppendLine();
            sb.AppendLine(ageLine);
        }

        return sb.ToString().TrimEnd();
    }

    /// <summary>
    /// The one-line sample age (#5642): <c>Newest Query Store sample: 15:43:29 UTC, 5m 20s old</c>, or for a
    /// source that ends in " reading" <c>CPU reading: 15:43:29 UTC, 5m 20s old</c>. Built from the age the
    /// engine computed once at fire time and persisted, never from the render-time clock. Null when there is
    /// no sample to describe.
    /// </summary>
    public static string? SampleAgeLine(AlertNewestSample? sample) =>
        SampleAgeLine(sample, static utc => utc.ToString("HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture) + " UTC");

    /// <summary>The same line with the time as <paramref name="clock"/> words it, for a column whose heading names the time zone (#13802).</summary>
    public static string? SampleAgeLine(AlertNewestSample? sample, Func<DateTime, string> clock)
    {
        if (sample is null || string.IsNullOrWhiteSpace(sample.Source))
        {
            return null;
        }

        ArgumentNullException.ThrowIfNull(clock);
        return string.Create(
            System.Globalization.CultureInfo.InvariantCulture,
            $"{LineLead(sample.Source)}: {clock(sample.InstantUtc)}, {FormatAge(sample.Age)} old");
    }

    /// <summary>
    /// The sample-age line a channel renderer should print for <paramref name="context"/>, or null when it has
    /// none or <paramref name="prose"/> already carries it (#5642). CPU's hand-built detail text carries the
    /// line while its context holds no Details, so printing both would say it twice.
    /// </summary>
    public static string? SampleAgeLineFor(AlertContext? context, string? prose)
    {
        var line = SampleAgeLine(context?.NewestSample);
        if (line is null)
        {
            return null;
        }

        return prose is not null && s_ageLine.IsMatch(prose) ? null : line;
    }

    /// <summary>
    /// The sample-age line for a surface that holds only a persisted row (<c>context_json</c> and
    /// <c>detail_text</c>), or null when the row carries no age or <paramref name="prose"/> already has the
    /// line (#5642). Never measures against the clock.
    /// </summary>
    public static string? SampleAgeLineFromJson(string? contextJson, string? prose)
    {
        var line = SampleAgeLine(AlertContextSerializer.TryReadNewestSample(contextJson));
        if (line is null)
        {
            return null;
        }

        return prose is not null && s_ageLine.IsMatch(prose) ? null : line;
    }

    /// <summary>
    /// The one-sentence reason the alert was routed as it was (#7124): why a held row went to the Daily Digest,
    /// or why a finding paged. Read through the same reader as the MCP history <c>routing_reason</c>. Null when
    /// there is no routing, no context or an empty reason.
    /// </summary>
    public static string? RoutingReasonFromJson(string? contextJson)
    {
        var reason = AlertContextSerializer.TryReadRouting(contextJson)?.Reason;
        return string.IsNullOrWhiteSpace(reason) ? null : reason.Trim();
    }

    /// <summary>
    /// The detail text to persist and deliver for an alert whose context carries a sample age (#5642): the text
    /// unchanged when it already carries the line or the context has none, the line appended once when it does
    /// not, and the line alone when the text is empty. One choke point per deliverer, so the history row's
    /// <c>detail_text</c> matches what the notification said.
    /// </summary>
    public static string? WithSampleAge(string? detailText, AlertContext? context)
    {
        var line = SampleAgeLine(context?.NewestSample);
        if (line is null)
        {
            return detailText;
        }

        if (string.IsNullOrWhiteSpace(detailText))
        {
            return line;
        }

        return s_ageLine.IsMatch(detailText) ? detailText : detailText.TrimEnd() + "\n\n" + line;
    }

    /// <summary>
    /// <paramref name="text"/> without any sample-age line (#5642), so two texts that differ only by that line
    /// compare equal.
    /// </summary>
    public static string StripSampleAge(string text) => s_ageLine.Replace(text, string.Empty).Trim();

    /// <summary>The words before the time: "Newest {source} sample", or the source itself when it names a
    /// reading ("CPU reading"). alerts.js keeps the same rule.</summary>
    private static string LineLead(string source) =>
        source.EndsWith(" reading", StringComparison.Ordinal) ? source : $"Newest {source} sample";

    private static readonly System.Text.RegularExpressions.Regex s_ageLine = new(
        @"(?m)^[ \t]*(?:Newest [^\r\n:]+ sample|[^\r\n:]+ reading): \d\d:\d\d:\d\d UTC, [^\r\n]+ old[ \t]*(\r?\n|$)",
        System.Text.RegularExpressions.RegexOptions.CultureInvariant | System.Text.RegularExpressions.RegexOptions.Compiled,
        TimeSpan.FromSeconds(1));

    private static string FormatAge(TimeSpan age)
    {
        if (age < TimeSpan.Zero)
        {
            age = TimeSpan.Zero;
        }

        if (age.TotalMinutes < 1)
        {
            return string.Create(System.Globalization.CultureInfo.InvariantCulture, $"{(int)age.TotalSeconds}s");
        }

        if (age.TotalHours < 1)
        {
            return string.Create(System.Globalization.CultureInfo.InvariantCulture, $"{(int)age.TotalMinutes}m {age.Seconds}s");
        }

        if (age.TotalDays < 1)
        {
            return string.Create(System.Globalization.CultureInfo.InvariantCulture, $"{(int)age.TotalHours}h {age.Minutes}m");
        }

        return string.Create(System.Globalization.CultureInfo.InvariantCulture, $"{(int)age.TotalDays}d {age.Hours}h");
    }

    /// <summary>
    /// The prose a channel should render, or null when there is none to add.
    /// <para>Engine alerts' detail text is <see cref="Flatten"/> of their context, so it is suppressed on equality only, not
    /// whenever a context exists: #2109 AG alerts carry both, with the <c>SET HADR RESUME</c> remedy in the prose.
    /// A mismatch delivers twice, which beats dropping a remedy.</para>
    /// <para>A producer wording the same facts differently (<c>FindingMessageFormatter</c>) declares it on
    /// <c>FindingAlert.DeliverDetailText</c>. Widening this comparison would drop the #2109 remedy.</para>
    /// </summary>
    public static string? ProseForDelivery(string? detailText, AlertContext? context)
    {
        if (string.IsNullOrWhiteSpace(detailText))
        {
            return null;
        }

        var trimmed = detailText.Trim();
        var flattened = Flatten(context);

        if (string.Equals(trimmed, flattened?.Trim(), StringComparison.Ordinal))
        {
            return null;
        }

        /* #5642: the same restatement when the two texts differ only by the sample-age line (a text built
           before the age was stamped, or a context rebuilt without it). The channel prints the line from
           the typed field, so nothing is lost by suppressing the prose. */
        if (flattened is not null &&
            string.Equals(StripSampleAge(trimmed), StripSampleAge(flattened), StringComparison.Ordinal))
        {
            return null;
        }

        return trimmed;
    }
}
