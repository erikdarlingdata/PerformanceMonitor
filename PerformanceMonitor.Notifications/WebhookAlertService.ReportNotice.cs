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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// #6979: the report notice, an agent's report on an investigation request posted to a Slack or Teams destination with the
/// changes the agent made and links to the request and the Admin agent-changes tab. It has its own payloads because a report
/// needs more rows than the alert card's title, server, one value and one detail.
/// </summary>
public partial class WebhookAlertService : IReportNoticeSends
{
    /// <summary>The most changes a notice lists; the rest are counted in one line.</summary>
    internal const int ReportNoticeChangeLimit = 10;

    /* Each part of a change line is cut before it is escaped, so ten lines stay inside Slack's 3000-character section text. */
    private const int ReportNoticeToolLimit = 50;
    private const int ReportNoticeObjectLimit = 100;
    private const int ReportNoticeResultLimit = 100;
    private const int ReportNoticeRootCauseLimit = 1500;

    /// <summary>The web route of one request; the id rides in the hash query, like the triage link.</summary>
    private const string ReportNoticeRequestRoute = "/#/investigations?request=";

    /// <summary>The web route of the Admin agent-changes tab (<c>#/admin/{tab}</c>).</summary>
    private const string ReportNoticeChangesRoute = "/#/admin/agent-changes";

    /// <inheritdoc />
    public Task<string?> TrySendReportNoticeAsync(
        string channel, string destination, ReportNoticeContent content, CancellationToken cancellationToken = default) =>
        SendReportNoticePayloadAsync(channel, destination,
            slack => slack ? BuildReportNoticeSlackPayload(content, _branding) : BuildReportNoticeTeamsPayload(content), cancellationToken);

    /// <inheritdoc />
    public Task<string?> TrySendReportCorrectionNoticeAsync(
        string channel, string destination, ReportCorrectionNoticeContent content, CancellationToken cancellationToken = default) =>
        SendReportNoticePayloadAsync(channel, destination,
            slack => slack ? BuildReportCorrectionSlackPayload(content, _branding) : BuildReportCorrectionTeamsPayload(content), cancellationToken);

    /* The one send path of a report notice and a correction notice (#10345): the same channels, pacing, proxy and health bookkeeping. */
    private async Task<string?> SendReportNoticePayloadAsync(
        string channel, string destination, Func<bool, string> buildPayload, CancellationToken cancellationToken)
    {
        if (channel != NotificationRouter.SlackChannel && channel != NotificationRouter.TeamsChannel)
        {
            return $"{channel} does not carry a report notice";
        }

        var entries = new List<int?>();
        try
        {
            var settings = _settings.SnapshotForDelivery();
            entries = EntriesNaming(settings, channel, destination);
            var slack = channel == NotificationRouter.SlackChannel;
            var payload = buildPayload(slack);
            var error = await PostPacedAsync(
                channel, destination, destination, payload, slack ? settings.SlackProxyAddress : settings.TeamsProxyAddress,
                headers: null, signing: null, spacing: TimeSpan.Zero, cancellationToken);
            if (error is null)
            {
                /* A delivered notice clears every entry that names the destination, as a delivered alert does. Not logged:
                   a notice's health is silent either way, see RecordReportNoticeFailure. */
                ClearDestination(channel, entries);
            }
            else
            {
                RecordReportNoticeFailure(channel, entries, error);
            }

            return error;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            RecordReportNoticeFailure(channel, entries, ex.Message);
            return ex.Message;
        }
    }

    /// <summary>
    /// #6979: a failed notice counts toward its destination's health as a failed alert send does (the failure count and last error
    /// of every entry that names the destination, read by <see cref="GetChannelFailureCounts"/> and the "Notification Channel
    /// Failing" self-alert). A destination no channel names has no entry. It logs nothing: the caller logs a failed notice once.
    /// </summary>
    private void RecordReportNoticeFailure(string channel, List<int?> entries, string error)
    {
        foreach (var routeId in entries)
        {
            var health = HealthOf(channel, routeId);
            Interlocked.Increment(ref health.Failures);
            health.LastError = error;
        }
    }

    /// <summary>
    /// PURE: the request link and the agent-changes link for a base URL, each null when the base is empty or not an absolute
    /// http or https URL, as <see cref="TriageLink.Build"/> decides. The changes link is also null when the notice lists no change.
    /// </summary>
    internal static (string? Request, string? Changes) ReportNoticeLinks(ReportNoticeContent content)
    {
        var trimmed = content.BaseUrl?.Trim().TrimEnd('/');
        if (string.IsNullOrEmpty(trimmed)
            || !Uri.TryCreate(trimmed, UriKind.Absolute, out var uri)
            || (!string.Equals(uri.Scheme, "http", StringComparison.OrdinalIgnoreCase)
                && !string.Equals(uri.Scheme, "https", StringComparison.OrdinalIgnoreCase)))
        {
            return (null, null);
        }

        var request = trimmed + ReportNoticeRequestRoute + Uri.EscapeDataString(content.RequestId.ToString("D", CultureInfo.InvariantCulture));
        return (request, content.Changes.Count > 0 ? trimmed + ReportNoticeChangesRoute : null);
    }

    private static string ReportNoticeClip(string? text, int limit)
    {
        if (string.IsNullOrEmpty(text))
        {
            return string.Empty;
        }

        return text.Length <= limit ? text : text[..SlackCutLength(text, limit)] + "...";
    }

    private static string ReportNoticeMoreLine(int count) =>
        count == 1 ? "and 1 more change" : $"and {count} more changes";

    private static string ReportNoticeTitle(ReportNoticeContent content) =>
        $"Agent report: {content.Verdict}";

    /// <summary>The Slack payload of a report notice: a header, the lead fields, the root cause's first line when there is one,
    /// the changes (at most <see cref="ReportNoticeChangeLimit"/>, then a count of the rest) and the links.</summary>
    internal static string BuildReportNoticeSlackPayload(ReportNoticeContent content, AlertBranding branding)
    {
        var title = ReportNoticeClip(ReportNoticeTitle(content), SlackHeaderTextLimit - 3);
        var blocks = new List<object>
        {
            new { type = "header", text = new { type = "plain_text", text = title, emoji = true } },
            new
            {
                type = "section",
                fields = new object[]
                {
                    new { type = "mrkdwn", text = $"*Server:*\n{SlackEscapedBounded(content.ServerName, SlackFieldTextLimit - 12)}" },
                    new { type = "mrkdwn", text = $"*Metric:*\n{SlackEscapedBounded(content.Metric, SlackFieldTextLimit - 12)}" },
                    new { type = "mrkdwn", text = $"*Verdict:*\n{SlackEscapedBounded(content.Verdict, SlackFieldTextLimit - 12)}" },
                },
            },
        };

        blocks.AddRange(ReportNoticeSlackBodyBlocks(content));

        var (requestUrl, changesUrl) = ReportNoticeLinks(content);
        var links = new List<object>();
        if (requestUrl is not null)
        {
            links.Add(new { type = "mrkdwn", text = $"<{SlackLinkTarget(requestUrl)}|Open the request>" });
        }

        if (changesUrl is not null)
        {
            links.Add(new { type = "mrkdwn", text = $"<{SlackLinkTarget(changesUrl)}|Open the agent changes>" });
        }

        if (links.Count > 0)
        {
            blocks.Add(new { type = "context", elements = links.ToArray() });
        }

        blocks.Add(new { type = "context", elements = new object[] { new { type = "mrkdwn", text = $"Sent by {branding.EditionName}" } } });
        var color = content.Verdict == "needs_person" ? "#D13438" : "#0078D4";
        var fallback = SlackEscape($"{ReportNoticeTitle(content)} on {content.ServerName}");
        return JsonSerializer.Serialize(new { attachments = new object[] { new { color, fallback, blocks } } }, s_jsonOptions);
    }

    /// <summary>
    /// The body of a report notice as Slack blocks: the root cause's first line in its own section, bounded after escaping to
    /// <see cref="ReportNoticeRootCauseLimit"/>, and the changes in a second section, each part of a line bounded after escaping
    /// (at most <see cref="ReportNoticeChangeLimit"/> lines, then a count of the rest). Each section stays inside
    /// <see cref="SlackTextObjectLimit"/>. Empty when the content carries neither. The webhook notice and the bot's thread post
    /// both build from here.
    /// </summary>
    internal static List<object> ReportNoticeSlackBodyBlocks(ReportNoticeContent content)
    {
        ArgumentNullException.ThrowIfNull(content);
        var blocks = new List<object>();
        if (!string.IsNullOrWhiteSpace(content.RootCauseFirstLine))
        {
            blocks.Add(new
            {
                type = "section",
                text = new { type = "mrkdwn", text = "*Root cause:*\n" + SlackEscapedBounded(content.RootCauseFirstLine, ReportNoticeRootCauseLimit) },
            });
        }

        if (content.Changes.Count > 0)
        {
            var lines = new List<string> { $"*Changes ({content.Changes.Count}):*" };
            foreach (var change in content.Changes.Take(ReportNoticeChangeLimit))
            {
                var tool = SlackEscapedBounded(change.Tool?.Replace('`', '\''), ReportNoticeToolLimit);
                var target = SlackEscapedBounded(change.Object, ReportNoticeObjectLimit);
                var result = SlackEscapedBounded(change.Result, ReportNoticeResultLimit);
                lines.Add($"• `{tool}`" + (target.Length > 0 ? $" {target}" : "") + (result.Length > 0 ? $": {result}" : ""));
            }

            if (content.Changes.Count > ReportNoticeChangeLimit)
            {
                lines.Add("_" + ReportNoticeMoreLine(content.Changes.Count - ReportNoticeChangeLimit) + "_");
            }

            blocks.Add(new { type = "section", text = new { type = "mrkdwn", text = string.Join("\n", lines) } });
        }

        return blocks;
    }

    private const string CorrectionNoticeNoText = "A correction was added. The data detail setting leaves its text out.";

    private static string CorrectionNoticeTitle(ReportCorrectionNoticeContent content) => $"Agent report corrected: {content.Verdict}";

    private static string CorrectionNoticeTime(ReportCorrectionNoticeContent content) =>
        DateTime.SpecifyKind(content.CorrectedAtUtc, DateTimeKind.Utc).ToString("yyyy-MM-dd HH:mm 'UTC'", CultureInfo.InvariantCulture);

    private static string? CorrectionNoticeRequestLink(ReportCorrectionNoticeContent content) =>
        ReportNoticeLinks(new ReportNoticeContent(content.RequestId, content.Verdict, content.ServerName, content.Metric, null, [], content.BaseUrl)).Request;

    /// <summary>The Slack payload of a report correction notice (#10345): a header, the server, the metric and the verdict of the report it
    /// corrects, the correction's time and text (bounded as a root cause is) and the link to the request.</summary>
    internal static string BuildReportCorrectionSlackPayload(ReportCorrectionNoticeContent content, AlertBranding branding)
    {
        var title = ReportNoticeClip(CorrectionNoticeTitle(content), SlackHeaderTextLimit - 3);
        var blocks = new List<object>
        {
            new { type = "header", text = new { type = "plain_text", text = title, emoji = true } },
            new
            {
                type = "section",
                fields = new object[]
                {
                    new { type = "mrkdwn", text = $"*Server:*\n{SlackEscapedBounded(content.ServerName, SlackFieldTextLimit - 12)}" },
                    new { type = "mrkdwn", text = $"*Metric:*\n{SlackEscapedBounded(content.Metric, SlackFieldTextLimit - 12)}" },
                    new { type = "mrkdwn", text = $"*Corrected report's verdict:*\n{SlackEscapedBounded(content.Verdict, SlackFieldTextLimit - 12)}" },
                },
            },
            new
            {
                type = "section",
                text = new
                {
                    type = "mrkdwn",
                    text = $"*Correction, {CorrectionNoticeTime(content)}:*\n"
                        + (string.IsNullOrWhiteSpace(content.Text) ? CorrectionNoticeNoText : SlackEscapedBounded(content.Text, ReportNoticeRootCauseLimit)),
                },
            },
        };

        var requestUrl = CorrectionNoticeRequestLink(content);
        if (requestUrl is not null)
        {
            blocks.Add(new { type = "context", elements = new object[] { new { type = "mrkdwn", text = $"<{SlackLinkTarget(requestUrl)}|Open the request>" } } });
        }

        blocks.Add(new { type = "context", elements = new object[] { new { type = "mrkdwn", text = $"Sent by {branding.EditionName}" } } });
        var fallback = SlackEscape($"{CorrectionNoticeTitle(content)} on {content.ServerName}");
        return JsonSerializer.Serialize(new { attachments = new object[] { new { color = "#F7630C", fallback, blocks } } }, s_jsonOptions);
    }

    /// <summary>The Teams MessageCard of a report correction notice (#10345), with the link as markdown in the text as the report notice has it.</summary>
    internal static string BuildReportCorrectionTeamsPayload(ReportCorrectionNoticeContent content)
    {
        var facts = new List<object>
        {
            new { name = "Server", value = TeamsEscape(ReportNoticeClip(content.ServerName, 200)) },
            new { name = "Metric", value = TeamsEscape(ReportNoticeClip(content.Metric, 200)) },
            new { name = "Corrected report's verdict", value = TeamsEscape(ReportNoticeClip(content.Verdict, 200)) },
        };
        var sections = new List<object>
        {
            new { activityTitle = TeamsEscape(CorrectionNoticeTitle(content)), facts, markdown = true },
            new
            {
                activityTitle = $"Correction, {CorrectionNoticeTime(content)}",
                text = TeamsEscape(string.IsNullOrWhiteSpace(content.Text) ? CorrectionNoticeNoText : ReportNoticeClip(content.Text, ReportNoticeRootCauseLimit)),
                markdown = true,
            },
        };

        var requestUrl = CorrectionNoticeRequestLink(content);
        if (requestUrl is not null)
        {
            sections.Add(new { text = $"[Open the request]({requestUrl})", markdown = true });
        }

        return SerializeMessageCard("F7630C", $"[SQL Monitor] {CorrectionNoticeTitle(content)} on {content.ServerName}", sections);
    }

    /// <summary>A link target inside a mrkdwn <c>&lt;url|label&gt;</c>: escaped, and a pipe percent-encoded so it cannot end the target early.</summary>
    private static string SlackLinkTarget(string url) => SlackEscape(url).Replace("|", "%7C", StringComparison.Ordinal);

    /// <summary>The Teams MessageCard of a report notice. The links are markdown in the text, not <c>potentialAction</c> buttons:
    /// Microsoft says MessageCard buttons do not work through a Workflows webhook.</summary>
    internal static string BuildReportNoticeTeamsPayload(ReportNoticeContent content)
    {
        var facts = new List<object>
        {
            new { name = "Server", value = TeamsEscape(ReportNoticeClip(content.ServerName, 200)) },
            new { name = "Metric", value = TeamsEscape(ReportNoticeClip(content.Metric, 200)) },
            new { name = "Verdict", value = TeamsEscape(ReportNoticeClip(content.Verdict, 200)) },
        };
        var sections = new List<object>
        {
            new { activityTitle = TeamsEscape(ReportNoticeTitle(content)), facts, markdown = true },
        };

        if (!string.IsNullOrWhiteSpace(content.RootCauseFirstLine))
        {
            sections.Add(new
            {
                activityTitle = "Root cause",
                text = TeamsEscape(ReportNoticeClip(content.RootCauseFirstLine, ReportNoticeRootCauseLimit)),
                markdown = true,
            });
        }

        if (content.Changes.Count > 0)
        {
            var lines = new List<string>();
            foreach (var change in content.Changes.Take(ReportNoticeChangeLimit))
            {
                var tool = TeamsEscape(ReportNoticeClip(change.Tool, ReportNoticeToolLimit));
                var target = TeamsEscape(ReportNoticeClip(change.Object, ReportNoticeObjectLimit));
                var result = TeamsEscape(ReportNoticeClip(change.Result, ReportNoticeResultLimit));
                lines.Add($"- {tool}" + (target.Length > 0 ? $" {target}" : "") + (result.Length > 0 ? $": {result}" : ""));
            }

            if (content.Changes.Count > ReportNoticeChangeLimit)
            {
                lines.Add("- " + ReportNoticeMoreLine(content.Changes.Count - ReportNoticeChangeLimit));
            }

            sections.Add(new { activityTitle = $"Changes ({content.Changes.Count})", text = string.Join("\n\n", lines), markdown = true });
        }

        var (requestUrl, changesUrl) = ReportNoticeLinks(content);
        var links = new List<string>();
        if (requestUrl is not null)
        {
            links.Add($"[Open the request]({requestUrl})");
        }

        if (changesUrl is not null)
        {
            links.Add($"[Open the agent changes]({changesUrl})");
        }

        if (links.Count > 0)
        {
            sections.Add(new { text = string.Join(" | ", links), markdown = true });
        }

        return SerializeMessageCard(
            content.Verdict == "needs_person" ? "D13438" : "0078D4", $"[SQL Monitor] {ReportNoticeTitle(content)} on {content.ServerName}", sections);
    }

    /// <summary>A Teams MessageCard. A dictionary, because the card's marker keys are <c>@type</c> and <c>@context</c>: on a C#
    /// member the <c>@</c> is not part of the name, so an anonymous type writes <c>type</c> and <c>context</c> (#12629).</summary>
    private static string SerializeMessageCard(string themeColor, string summary, List<object> sections) =>
        JsonSerializer.Serialize(
            new Dictionary<string, object>
            {
                ["@type"] = "MessageCard",
                ["@context"] = "http://schema.org/extensions",
                ["themeColor"] = themeColor,
                ["summary"] = summary,
                ["sections"] = sections,
            },
            s_jsonOptions);
}
