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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The custom-alert rule teardown (#3305): force-resolve a rule's open incidents, then delete the rule, and the name sanitizing its
/// recovery rows use. In Storage so the Viewer's delete runs the web's logic (#6390 S2b-B). Every deadline is a parameter.
/// </summary>
public static class CustomAlertTeardown
{
    /// <summary>The reason a firing (rule, server) subject is force-resolved when its rule has passed its expiry (#6235).</summary>
    public const string ReasonExpired = "the rule expired";

    /// <summary>The reason a firing (rule, server) subject is force-resolved when the rule is deleted (#3305).</summary>
    public const string ReasonDeleted = "the rule was deleted";

    /// <summary>The prefix of a custom rule's metric name, before its id.</summary>
    public const string MetricPrefix = "Custom:";

    /// <summary>The delete's reason with the rule's metric name at its end. The rule is gone when the service sends the resolution, so
    /// <see cref="TeardownResolutionStore"/> reads which alert the row closes from this text.</summary>
    public static string DeletedReasonFor(long ruleId) =>
        string.Create(CultureInfo.InvariantCulture, $"{ReasonDeleted} ({MetricPrefix}{ruleId})");

    /// <summary>
    /// Makes a user-authored rule name or description safe for a notification title and for <c>detail_text</c>, which
    /// <see cref="AlertMuteContext.PopulateFromDetailText"/> parses: a line starting <c>"Database: "</c> or similar becomes a mute
    /// pattern, so a name could spoof the pre-fill. Line breaks and control characters (Unicode separators too) collapse to a
    /// space, and the result is trimmed and capped. Returns "" for null or blank, so the caller falls back to the metric name.
    /// </summary>
    public static string SanitizeDisplayText(string? value, int maxLength)
    {
        if (string.IsNullOrWhiteSpace(value) || maxLength <= 0)
        {
            return string.Empty;
        }

        var builder = new StringBuilder(Math.Min(value.Length, maxLength));
        var pendingSpace = false;
        foreach (var rune in value.EnumerateRunes())
        {
            /* Characters that reorder or hide text are dropped outright: a right-to-left override or an invisible
               character in a title would show a subject or card line other than the one stored (#5654). The test
               runs on code points, so a character outside the Basic Multilingual Plane (the tag characters) is seen. */
            if (IsInvisibleOrReordering(rune))
            {
                continue;
            }

            var code = rune.Value;
            var isBreakOrControl =
                code < ' ' || code == 0x7F || code == 0x85 || code == 0x2028 || code == 0x2029;

            if (isBreakOrControl || code == ' ')
            {
                // Defer whitespace: emitted only before the next real char (drops leading + trailing runs).
                pendingSpace = builder.Length > 0;
                continue;
            }

            if (pendingSpace)
            {
                if (builder.Length >= maxLength)
                {
                    break;
                }

                builder.Append(' ');
                pendingSpace = false;
            }

            /* A surrogate pair goes in whole or not at all, so the cap never leaves half of one. */
            if (builder.Length + rune.Utf16SequenceLength > maxLength)
            {
                break;
            }

            builder.Append(rune.ToString());
        }

        return builder.ToString();
    }

    /// <summary>Every code point of the Unicode Format category (bidirectional controls, zero-width and mark characters, tag characters,
    /// and the rest) except the zero-width non-joiner U+200C and joiner U+200D, which Persian, Indic and emoji sequences need, and the C1
    /// controls (U+0080-009F except U+0085, which the sanitizer treats as a line break).</summary>
    public static bool IsInvisibleOrReordering(Rune rune)
    {
        var code = rune.Value;
        if (code >= 0x80 && code <= 0x9F)
        {
            return code != 0x85;
        }

        if (code == 0x200C || code == 0x200D)
        {
            return false;
        }

        return Rune.GetUnicodeCategory(rune) == UnicodeCategory.Format;
    }

    /// <summary>
    /// A rule's operator-typed name, judged by the statement filter (#5320, L4 of #5360). The name rides a resolution row's title and, on the
    /// teardown row, its message, both of which go to the history store, so it is judged like a fired alert's display name. The " Resolved"
    /// suffix is added after the judgment, so a withheld name still reads as a resolution.
    /// </summary>
    public static string JudgedRuleName(string safeName) => SensitiveStatements.Text(safeName) ?? safeName;

    /// <summary>
    /// Writes one recovery row for a teardown (#3305), the resolve idiom <see cref="DeliverResolveAsync"/> uses
    /// (<c>BuildResolutionRecord</c> + <c>AlertFiringLog.Resolved</c>), keyed off a known (rule, server) and stating why (deleted,
    /// disabled, out of scope). The rule name is sanitized before it reaches <c>detail_text</c>, so a crafted name cannot re-open the
    /// mute-from-history spoof. Failure-isolated: an audit-row write must never break a delete or a sweep.
    /// </summary>
    public static async Task WriteTeardownResolutionAsync(
        PgAlertHistoryStore historyStore, ILogger? logger,
        long ruleId, string ruleName, int serverId, string serverName, string reason)
    {
        var safeName = SanitizeDisplayText(ruleName, CustomAlertRuleStore.MaxNameLength);
        var title = JudgedRuleName(safeName) + " Resolved";
        var message = string.Create(CultureInfo.InvariantCulture, $"{serverName}: {JudgedRuleName(safeName)} resolved because {reason}");

        logger?.LogInformation("{Line}", AlertFiringLog.Resolved(serverName, safeName + " Resolved", string.Create(CultureInfo.InvariantCulture, $"{serverName}: {safeName} resolved because {reason}")));

        try
        {
            // #3334: the recovery row goes through the SECURITY DEFINER config.record_custom_alert_resolution, so it succeeds on the
            // least-privilege delete pools that may not INSERT config_alert_log (#3305). The row is pinned to a no-channel row
            // (alert_sent false, notification_type 'none'), unlike the natural-clear resolve's 'tray': this call notifies nobody, and the
            // definer function must never let a grantee write a row claiming a delivery. Nothing pairs open and resolved on those columns.
            await historyStore.RecordCustomAlertResolutionAsync(serverId, serverName, title, message);
        }
        catch (Exception ex)
        {
            logger?.LogWarning("Could not record custom alert teardown resolution for rule {Rule} on {Server}: {Message}",
                ruleId, serverName, ex.Message);
        }
    }

    /// <summary>
    /// Force-resolves any open incident of a rule, then deletes the rule (#3305). Recovery rows are written BEFORE
    /// <see cref="CustomAlertRuleStore.DeleteAsync"/>, whose FK cascade drops the <c>custom_alert_state</c> rows naming the firing
    /// pairs. The service sends each row's resolution later (<see cref="TeardownResolutionStore"/>). Static, since the MCP delete tool holds only the owner pool. The resolve is best-effort and never blocks the delete.
    /// <paramref name="commandTimeoutSeconds"/> covers the rule and state reads and the delete,
    /// <paramref name="historyCommandTimeoutSeconds"/> the recovery-row writes.
    /// </summary>
    public static Task<CustomAlertRuleResult> ResolveAndDeleteRuleAsync(
        NpgsqlDataSource postgres, long ruleId, ILogger? logger,
        int commandTimeoutSeconds, int historyCommandTimeoutSeconds, CancellationToken cancellationToken) =>
        ResolveAndDeleteRuleAsync(
            postgres, new CustomAlertRuleStore(postgres, commandTimeoutSeconds), ruleId, logger,
            commandTimeoutSeconds, historyCommandTimeoutSeconds, cancellationToken);

    /// <summary>
    /// The same resolve-then-delete over <paramref name="ruleStore"/> (#5915): a Level 2 agent delete passes a store bound to the gate's
    /// transaction, so the delete commits with the journal row. The resolution rows are written on their own connections before the
    /// delete, so they stand if that transaction is abandoned.
    /// </summary>
    public static async Task<CustomAlertRuleResult> ResolveAndDeleteRuleAsync(
        NpgsqlDataSource postgres, CustomAlertRuleStore ruleStore, long ruleId, ILogger? logger,
        int commandTimeoutSeconds, int historyCommandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var current = await ruleStore.GetAsync(ruleId, cancellationToken);
        if (current is CustomAlertRuleResult.Ok ok && ok.Rule is not null)
        {
            var stateStore = new CustomAlertStateStore(postgres, commandTimeoutSeconds);
            try
            {
                var historyStore = new PgAlertHistoryStore(postgres, historyCommandTimeoutSeconds, logger);
                var closed = new HashSet<int>();
                int before;
                do
                {
                    /* Read again after the writes: the rule can start to fire on one more server meanwhile. */
                    before = closed.Count;
                    foreach (var (serverId, serverName) in await stateStore.ListFiringWithNamesAsync(ruleId, cancellationToken))
                    {
                        if (closed.Add(serverId))
                        {
                            await WriteTeardownResolutionAsync(historyStore, logger, ruleId, ok.Rule.Name, serverId, serverName, DeletedReasonFor(ruleId));
                        }
                    }
                }
                while (closed.Count > before);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning("Could not read the firing servers of custom alert rule {Rule}, deleting it without recovery rows: {Message}",
                    ruleId, ex.Message);
            }
        }

        return await ruleStore.DeleteAsync(ruleId, cancellationToken);
    }
}
