/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The three agent identity alerts (#14085), the twin of Darling's <c>DarlingSelfAlertEvaluator.CheckAgentIdentitiesAsync</c>. What was
/// announced is stamped in the store, so a restart repeats nothing and an alert that reached no channel goes out again.
/// </summary>
internal sealed class AgentIdentityAlertEvaluator(
    AgentIdentityStore store, IAlertDeliverer deliverer, Func<AlertMuteContext, bool> isAlertMuted, Func<TimeSpan> cooldown, ILogger? logger = null,
    Func<DateTime>? utcNow = null)
{
    internal const string EscalationMetric = "Agent Permission Escalation";
    internal const string AdministrativeGrantMetric = "Agent Administrative Grant";
    internal const string IdentityChangedMetric = "Agent Identity Changed";

    /// <summary>How often a standing administrative grant is repeated.</summary>
    internal static readonly TimeSpan AdministrativeRepeat = TimeSpan.FromDays(7);

    /// <summary>For this long after a server's first pass, matching logins are recorded and not announced: they are not new.</summary>
    internal static readonly TimeSpan LoginBaseline = TimeSpan.FromDays(1);

    /// <summary>Longer than the 2 hours that the alert and delivery cooldowns can last, so a login seen once is still found when they end.</summary>
    private static readonly TimeSpan s_loginLookback = TimeSpan.FromHours(3);

    private static readonly TimeSpan s_passInterval = TimeSpan.FromMinutes(5);
    private const string LoginBaselineMark = "baseline";
    private const int MaxItems = 20;
    private const int DisplayMaxLength = 200;

    private readonly ConcurrentDictionary<int, DateTime> _lastPass = new();
    private readonly ConcurrentDictionary<int, bool> _running = new();
    private readonly ConcurrentDictionary<(string Metric, int ServerId), DateTime> _lastFired = new();
    private readonly FailedSendBackoff _failedSends = new();
    private readonly Func<DateTime> _utcNow = utcNow ?? (static () => DateTime.UtcNow);

    private sealed record AlertLine(string PrincipalName, string Text);

    private sealed record NewLogins(List<AlertLine> Lines, List<string> MarkKeys);

    /// <summary>One pass from the alert sweep. It never throws, because nothing awaits it, and a pass still sending skips the next one.</summary>
    internal async Task RunAsync(int serverId, string serverName)
    {
        if (!_running.TryAdd(serverId, true))
        {
            return;
        }

        try
        {
            await CheckAsync(serverId, serverName);
        }
        catch (Exception ex)
        {
            logger?.LogError(ex, "[{Server}] Agent-identity alert failed: {Message}", serverName, ex.Message);
        }
        finally
        {
            _running.TryRemove(serverId, out _);
        }
    }

    internal void Forget(int serverId)
    {
        _lastPass.TryRemove(serverId, out _);
        foreach (var key in _lastFired.Keys.Where(k => k.ServerId == serverId))
        {
            _lastFired.TryRemove(key, out _);
        }
    }

    internal async Task CheckAsync(int serverId, string serverName)
    {
        var now = _utcNow();
        if (_lastPass.TryGetValue(serverId, out var last) && now - last < s_passInterval && now >= last)
        {
            return;
        }

        _lastPass[serverId] = now;
        var marks = await store.ReadAlertMarksAsync(serverId);
        var identities = await store.ReadForServerAsync(serverId);

        /* The stored changes do not depend on this read, so they go out before the last line reports its failure. */
        var loginRead = ReadNewLoginsAsync(serverId, marks, now);
        await ((Task)loginRead).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        var newLogins = loginRead.IsCompletedSuccessfully ? await loginRead : new NewLogins([], []);

        await AnnounceNewsAsync(serverId, serverName, identities, newLogins, now);
        if (identities.Count > 0)
        {
            await AnnounceAdministrativeGrantsAsync(serverId, serverName, identities, marks, now);
        }

        await loginRead;
    }

    /// <summary>
    /// Announces the stored changes and the new logins. Identity changes and new logins share a metric and its cooldown, so they go in one message.
    /// </summary>
    private async Task AnnounceNewsAsync(int serverId, string serverName, List<AgentIdentity> identities, NewLogins newLogins, DateTime now)
    {
        var changes = await store.ReadUnannouncedChangesAsync(serverId, identities.Select(static i => i.IdentityId));
        var escalations = new List<AlertLine>();
        var identityLines = new List<AlertLine>();
        var escalationIds = new HashSet<long>();
        var identityIds = new HashSet<long>();
        var administrative = false;

        /* One comparison at a time: a grant that vanished in one capture says nothing about a grant that appeared in another. */
        foreach (var identity in changes.GroupBy(static c => (c.CaptureTime, c.IdentityId)))
        {
            var name = identity.First().PrincipalName;
            var widened = new HashSet<(string, string, string, string, string, string, string, string)>();
            foreach (var grant in AgentPermissionDiff.Escalations(identity.Select(static c => c.Difference).ToList()))
            {
                administrative |= grant.IsAdministrative;
                escalations.Add(new(name, "New: " + grant.Describe()));
                widened.Add(grant.Key);
            }

            escalationIds.UnionWith(identity.Where(c => c.Difference.Appeared && widened.Contains(c.Difference.Grant.Key)).Select(static c => c.ChangeId));

            var lostSids = identity.Where(static c => c.Difference is { Appeared: false, Grant.RowType: AgentGrant.Principal }).Select(static c => c.ChangeId).ToList();

            /* A user is found by its sid, so one that appeared in the same database is the same user under a new name. */
            var foundUsers = identity.Where(static c => c.Difference is { Appeared: true, Grant.RowType: AgentGrant.DatabaseUser })
                .Select(static c => c.Difference.Grant.DatabaseName).ToHashSet(StringComparer.Ordinal);
            foreach (var change in identity)
            {
                var recreated = lostSids.Count > 0 && change.Difference is { Appeared: true, Grant.RowType: AgentGrant.Principal };
                var text = (change.Difference.Grant.RowType, change.Difference.Appeared) switch
                {
                    (AgentGrant.Absent, true) when change.Difference.Grant.PermissionState == AgentGrant.NeverFound =>
                        "Not found: the catalog does not have the identity",
                    (AgentGrant.Absent, true) => "Vanished: the catalog does not have the identity",
                    (AgentGrant.Absent, false) => "Appeared: the catalog has the identity",
                    (AgentGrant.Principal, true) when recreated => "Recreated: the login has a new sid",
                    (AgentGrant.DatabaseUser, false) when change.Kind != AgentIdentity.Login && !foundUsers.Contains(change.Difference.Grant.DatabaseName) =>
                        "Vanished: " + change.Difference.Grant.Describe(),
                    _ => null,
                };
                if (text is not null)
                {
                    identityLines.Add(new(name, text));
                    identityIds.Add(change.ChangeId);
                    if (recreated)
                    {
                        /* A retry needs both halves to tell a recreated login from a new one. */
                        identityIds.UnionWith(lostSids);
                    }
                }
            }
        }

        var sentEscalations = await FireAsync(
            EscalationMetric, serverId, serverName, escalations, "No new grant",
            administrative ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning, "new grant(s)", now);
        var (threshold, noun) = (identityLines.Count, newLogins.Lines.Count) switch
        {
            (_, 0) => ("Every marked identity in the catalog", "identity change(s)"),
            (0, _) => ("No new agent-like login", "new agent-like login(s)"),
            _ => ("Every marked identity in the catalog and no new agent-like login", "identity change(s) and new agent-like login(s)"),
        };

        /* The message lists a limited number of lines, so each kind keeps up to half of them. */
        var listedChanges = MaxItems - Math.Min(newLogins.Lines.Count, MaxItems / 2);
        var sentIdentities = await FireAsync(
            IdentityChangedMetric, serverId, serverName,
            [.. identityLines.Take(listedChanges), .. newLogins.Lines, .. identityLines.Skip(listedChanges)], threshold,
            AlertSeverityLevel.Warning, noun, now);
        if (sentIdentities && newLogins.MarkKeys.Count > 0)
        {
            await store.StampAlertMarksAsync(serverId, newLogins.MarkKeys, now);
        }

        await store.StampAnnouncedAsync(changes
            .Where(c => (sentEscalations || !escalationIds.Contains(c.ChangeId)) && (sentIdentities || !identityIds.Contains(c.ChangeId)))
            .Select(static c => c.ChangeId).ToList(), now);
    }

    private async Task AnnounceAdministrativeGrantsAsync(
        int serverId, string serverName, List<AgentIdentity> identities, Dictionary<string, DateTime> marks, DateTime now)
    {
        var captures = await store.ReadNewestCapturesAsync(serverId, identities.Select(static i => i.IdentityId));
        var lines = new List<AlertLine>();
        var due = new List<string>();
        foreach (var identity in identities)
        {
            var mark = $"admin:{identity.IdentityId}";
            var held = captures.GetValueOrDefault(identity.IdentityId)?.Grants.Where(static g => g.IsAdministrative).ToList() ?? [];
            if (held.Count == 0)
            {
                if (marks.ContainsKey(mark))
                {
                    await store.ClearAlertMarkAsync(serverId, mark);
                }
            }
            else if (!marks.TryGetValue(mark, out var alerted) || now - alerted >= AdministrativeRepeat)
            {
                lines.AddRange(held.Select(g => new AlertLine(identity.PrincipalName, "Holds: " + g.Describe())));
                due.Add(mark);
            }
        }

        if (await FireAsync(
            AdministrativeGrantMetric, serverId, serverName, lines, "No administrative grant", AlertSeverityLevel.Warning,
            "administrative grant(s) held", now))
        {
            await store.StampAlertMarksAsync(serverId, due, now);
        }
    }

    /// <summary>The logins to announce. In a server's first day the matching logins are recorded here and none is returned.</summary>
    private async Task<NewLogins> ReadNewLoginsAsync(int serverId, Dictionary<string, DateTime> marks, DateTime now)
    {
        var logins = await store.SuggestAsync(serverId, now - s_loginLookback, unrecordedOnly: true);
        var keys = logins.Select(static l => AgentIdentityStore.LoginMarkPrefix + l.LoginName).ToList();
        var hasBaseline = marks.TryGetValue(LoginBaselineMark, out var started);
        if (!hasBaseline)
        {
            keys.Add(LoginBaselineMark);
        }

        if (!hasBaseline || now - started < LoginBaseline)
        {
            await store.StampAlertMarksAsync(serverId, keys, now);
            return new([], []);
        }

        return new(logins.Select(static l => new AlertLine(
                l.LoginName,
                $"New login{(l.DatabaseName is null ? "" : $" in database {Display(l.DatabaseName)}")} with an agent-like program name: {Display(l.ProgramName)}. It is not marked."))
            .ToList(), keys);
    }

    /// <summary>
    /// One message for one server. False when nothing reached a reader (the alert cooldown held it, or every channel failed, throttled
    /// or folded it), so the caller keeps the news. A muted send, or one with no channel configured, counts as announced.
    /// </summary>
    private async Task<bool> FireAsync(
        string metric, int serverId, string serverName, IReadOnlyList<AlertLine> lines, string threshold, AlertSeverityLevel severity, string noun, DateTime now)
    {
        var key = (metric, serverId);
        var wait = cooldown();
        if (lines.Count == 0 || (LastFiredStamp.TryGet(_lastFired, key, now, out var last) && now - last < wait))
        {
            return false;
        }

        var context = new AlertContext { SeverityOverride = severity };
        foreach (var line in lines.Take(MaxItems))
        {
            context.Details.Add(new AlertDetailItem { Heading = Display(line.PrincipalName), Fields = { ("Finding", Display(line.Text, 400)) } });
        }

        if (lines.Count > MaxItems)
        {
            context.Details.Add(new AlertDetailItem { Heading = $"{lines.Count - MaxItems} more", Fields = { ("Finding", "Not listed here") } });
        }

        var names = string.Join(", ", lines.Select(static l => Display(l.PrincipalName)).Distinct(StringComparer.Ordinal).Take(3));
        var current = $"{lines.Count} {noun}: {names}";
        var muted = isAlertMuted(new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = metric });
        _lastFired[key] = now;
        logger?.LogWarning("{Line}", AlertFiringLine.For(serverName, metric, severity.ToString(), current, muted, false).Line);
        var serverKey = serverId.ToString(System.Globalization.CultureInfo.InvariantCulture);
        var delivery = await deliverer.DeliverAndReportAsync(new AlertOutcome(
            serverKey, serverName, metric, current, threshold, context, AlertContextBuilders.ContextToDetailText(context) ?? current,
            NumericCurrentValue: lines.Count, NumericThresholdValue: null, Muted: muted, Severity: severity, ShortMessage: current));
        if (FailedSendBackoff.EveryChannelFailed(delivery))
        {
            _lastFired[key] = now - wait + _failedSends.RecordFailure(metric, serverKey, now, wait);
            return false;
        }

        _failedSends.RecordDelivered(metric, serverKey);
        if (delivery is not { Sent: false, Channel: AlertDelivery.ChannelFailed or AlertDelivery.ChannelThrottled or AlertDelivery.ChannelFolded })
        {
            return true;
        }

        /* The delivery cooldown sets the wait here, so the alert cooldown opens again at the next pass. */
        if (wait > s_passInterval)
        {
            _lastFired[key] = now - wait + s_passInterval;
        }

        return false;
    }

    /// <summary>A name from the monitored server as one line of limited length.</summary>
    private static string Display(string text, int maxLength = DisplayMaxLength)
    {
        var line = string.Concat(text.Select(static c => char.IsControl(c) || c is '\u2028' or '\u2029' ? ' ' : c)).Trim();
        if (line.Length <= maxLength)
        {
            return line;
        }

        return line[..(char.IsHighSurrogate(line[maxLength - 1]) ? maxLength - 1 : maxLength)] + "...";
    }
}
