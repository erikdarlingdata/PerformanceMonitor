/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The three agent identity alerts (#14039). What was announced is stamped in the store, so a restart repeats nothing and an
/// alert that reached no channel goes out again. They have no switch of their own: the first two need a marked identity.
/// </summary>
internal sealed partial class DarlingSelfAlertEvaluator
{
    internal const string AgentEscalationMetric = DarlingAgentPermissionReader.EscalationMetric;
    internal const string AgentAdministrativeGrantMetric = DarlingAgentPermissionReader.AdministrativeGrantMetric;
    internal const string AgentIdentityChangedMetric = DarlingAgentPermissionReader.IdentityChangedMetric;
    internal const string AgentIdentityReadName = "agent-identity self-alert";

    /// <summary>How often a standing administrative grant is repeated.</summary>
    internal static readonly TimeSpan AgentAdministrativeRepeat = TimeSpan.FromDays(7);

    /// <summary>For this long after a server's first pass, matching logins are recorded and not announced: they are not new.</summary>
    internal static readonly TimeSpan AgentLoginBaseline = TimeSpan.FromDays(1);

    /// <summary>
    /// Longer than the 2 hours that the alert and delivery cooldowns can last, so a login seen once is still found when they end.
    /// </summary>
    private static readonly TimeSpan s_agentLoginLookback = TimeSpan.FromHours(3);

    private const string LoginBaselineMark = "baseline";
    private const int AgentAlertMaxItems = 20;
    private static readonly TimeSpan s_agentPassInterval = TimeSpan.FromMinutes(5);

    private readonly ConcurrentDictionary<string, DateTime> _lastAgentPass = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastAgentEscalation = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastAgentAdministrative = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastAgentIdentityChanged = new();

    private sealed record StoredAgentChange(long ChangeId, long IdentityId, string PrincipalName, string Kind, DateTime CaptureTime, AgentGrantChange Difference);

    private sealed record AgentAlertLine(string PrincipalName, string Text);

    private sealed record NewAgentLogins(List<AgentAlertLine> Lines, List<string> MarkKeys);

    internal async Task CheckAgentIdentitiesAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, CancellationToken cancellationToken, int? sweepGeneration = null)
    {
        var key = Key(serverId);
        var now = _utcNow();
        if (!_settings.AlertsEnabled || IsStaleSweep(serverId, sweepGeneration)
            || (_lastAgentPass.TryGetValue(key, out var last) && now - last < s_agentPassInterval && now >= last))
        {
            return;
        }

        _lastAgentPass[key] = now;
        /* No connection is held across the pass: every read and the alert delivery take their own from the same pool (#14182). */
        var marks = await ReadAgentMarksAsync(postgres, serverId, cancellationToken);
        var identities = await AgentIdentityStore.ReadForServerAsync(postgres, serverId, ServiceCommandDeadlines.CollectionSweepSeconds, cancellationToken);
        /* The stored changes do not depend on this read, so they go out before the last line reports its failure. */
        var loginRead = ReadNewAgentLoginsAsync(postgres, serverId, marks, now, cancellationToken);
        await ((Task)loginRead).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        var newLogins = loginRead.IsCompletedSuccessfully ? await loginRead : new NewAgentLogins([], []);

        await AnnounceAgentNewsAsync(postgres, serverId, serverName, identities, newLogins, now, cancellationToken);
        if (identities.Count > 0)
        {
            await AnnounceAdministrativeGrantsAsync(postgres, serverId, serverName, identities, marks, now, cancellationToken);
        }

        await loginRead;
    }

    /// <summary>
    /// Announces the stored changes and the new logins. Identity changes and new logins share a metric and its cooldown, so they go in one message.
    /// </summary>
    private async Task AnnounceAgentNewsAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, IReadOnlyList<AgentIdentity> identities, NewAgentLogins newLogins, DateTime now,
        CancellationToken cancellationToken)
    {
        var changes = identities.Count > 0 ? await ReadUnannouncedAgentChangesAsync(postgres, serverId, identities, cancellationToken) : [];
        var key = Key(serverId);
        var escalations = new List<AgentAlertLine>();
        var identityLines = new List<AgentAlertLine>();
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

        var sentEscalations = await FireAgentAlertAsync(
            AgentEscalationMetric, _lastAgentEscalation, key, serverName, escalations, "No new grant",
            administrative ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning, "new grant(s)", now, cancellationToken);
        var (threshold, noun) = (identityLines.Count, newLogins.Lines.Count) switch
        {
            (_, 0) => ("Every marked identity in the catalog", "identity change(s)"),
            (0, _) => ("No new agent-like login", "new agent-like login(s)"),
            _ => ("Every marked identity in the catalog and no new agent-like login", "identity change(s) and new agent-like login(s)"),
        };

        /* The message lists a limited number of lines, so each kind keeps up to half of them. */
        var listedChanges = AgentAlertMaxItems - Math.Min(newLogins.Lines.Count, AgentAlertMaxItems / 2);
        var sentIdentities = await FireAgentAlertAsync(
            AgentIdentityChangedMetric, _lastAgentIdentityChanged, key, serverName,
            [.. identityLines.Take(listedChanges), .. newLogins.Lines, .. identityLines.Skip(listedChanges)], threshold,
            AlertSeverityLevel.Warning, noun, now, cancellationToken);
        if (sentIdentities && newLogins.MarkKeys.Count > 0)
        {
            await StampAgentMarksAsync(postgres, serverId, newLogins.MarkKeys, now, cancellationToken);
        }

        if (changes.Count == 0)
        {
            return;
        }

        var announced = changes
            .Where(c => (sentEscalations || !escalationIds.Contains(c.ChangeId)) && (sentIdentities || !identityIds.Contains(c.ChangeId)))
            .Select(static c => c.ChangeId).ToArray();
        await using var command = postgres.CreateCommand("UPDATE collect.agent_permission_changes SET announced_at = $1 WHERE change_id = ANY ($2)");
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, AgentPermissionGate.Unspecified(now));
        command.Parameters.AddWithValue(announced);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private async Task AnnounceAdministrativeGrantsAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, IReadOnlyList<AgentIdentity> identities, Dictionary<string, DateTime> marks, DateTime now,
        CancellationToken cancellationToken)
    {
        var captures = await ReadNewestAgentCapturesAsync(postgres, serverId, identities, cancellationToken);
        var lines = new List<AgentAlertLine>();
        var due = new List<string>();
        foreach (var identity in identities)
        {
            var mark = $"admin:{identity.IdentityId}";
            var held = captures.GetValueOrDefault(identity.IdentityId)?.Grants.Where(static g => g.IsAdministrative).ToList() ?? [];
            if (held.Count == 0)
            {
                if (marks.ContainsKey(mark))
                {
                    await using var clear = postgres.CreateCommand("DELETE FROM collect.agent_alert_marks WHERE server_id = $1 AND mark_key = $2");
                    clear.Parameters.AddWithValue(serverId);
                    clear.Parameters.AddWithValue(mark);
                    await clear.ExecuteNonQueryAsync(cancellationToken);
                }
            }
            else if (!marks.TryGetValue(mark, out var alerted) || now - alerted >= AgentAdministrativeRepeat)
            {
                lines.AddRange(held.Select(g => new AgentAlertLine(identity.PrincipalName, $"Holds {g.Describe()}.")));
                due.Add(mark);
            }
        }

        if (await FireAgentAlertAsync(
            AgentAdministrativeGrantMetric, _lastAgentAdministrative, Key(serverId), serverName, lines, "No administrative grant",
            AlertSeverityLevel.Warning, "administrative grant(s) held", now, cancellationToken))
        {
            await StampAgentMarksAsync(postgres, serverId, due, now, cancellationToken);
        }
    }

    private static async Task<Dictionary<long, AgentPermissionGate.Capture>> ReadNewestAgentCapturesAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyList<AgentIdentity> identities, CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        return await AgentPermissionGate.ReadNewestAsync(
            connection, serverId, identities.Select(static i => i.IdentityId).ToArray(), ServiceCommandDeadlines.CollectionSweepSeconds, cancellationToken);
    }

    /// <summary>The logins to announce. In a server's first day the matching logins are recorded here and none is returned.</summary>
    private static async Task<NewAgentLogins> ReadNewAgentLoginsAsync(
        NpgsqlDataSource postgres, int serverId, Dictionary<string, DateTime> marks, DateTime now, CancellationToken cancellationToken)
    {
        var logins = await AgentIdentityStore.SuggestAsync(
            postgres, serverId, now - s_agentLoginLookback, ServiceCommandDeadlines.CollectionSweepSeconds, cancellationToken, unrecordedOnly: true);
        var keys = logins.Select(static l => AgentIdentityStore.LoginMarkPrefix + l.LoginName).ToList();
        var hasBaseline = marks.TryGetValue(LoginBaselineMark, out var started);
        if (!hasBaseline)
        {
            keys.Add(LoginBaselineMark);
        }

        if (!hasBaseline || now - started < AgentLoginBaseline)
        {
            await StampAgentMarksAsync(postgres, serverId, keys, now, cancellationToken);
            return new([], []);
        }

        var lines = logins.Select(static l => new AgentAlertLine(
                l.LoginName,
                $"New login{(l.DatabaseName is null ? "" : $" in database {ReportFailureAlert.Display(l.DatabaseName)}")} with an agent-like program name: {ReportFailureAlert.Display(l.ProgramName)}. It is not marked."))
            .ToList();
        return new(lines, keys);
    }

    /// <summary>
    /// One message for one server. False when nothing reached a reader (the alert cooldown held it, or every channel failed, throttled
    /// or folded it), so the caller keeps the news. A muted send, or one with no channel configured, counts as announced.
    /// </summary>
    private async Task<bool> FireAgentAlertAsync(
        string metric, ConcurrentDictionary<string, DateTime> stamps, string key, string serverName, IReadOnlyList<AgentAlertLine> lines, string threshold,
        AlertSeverityLevel severity, string noun, DateTime now, CancellationToken cancellationToken)
    {
        if (lines.Count == 0 || !CooldownElapsed(stamps, key, now))
        {
            return false;
        }

        var context = new AlertContext();
        foreach (var line in lines.Take(AgentAlertMaxItems))
        {
            context.Details.Add(new AlertDetailItem
            {
                Heading = ReportFailureAlert.Display(line.PrincipalName),
                Fields = { ("Finding", ReportFailureAlert.Display(line.Text, 400)) },
            });
        }

        if (lines.Count > AgentAlertMaxItems)
        {
            context.Details.Add(new AlertDetailItem { Heading = $"{lines.Count - AgentAlertMaxItems} more", Fields = { ("Finding", "Not listed here") } });
        }

        var names = string.Join(", ", lines.Select(static l => ReportFailureAlert.Display(l.PrincipalName)).Distinct(StringComparer.Ordinal).Take(3));
        var current = $"{lines.Count} {noun}: {names}";
        stamps[key] = now;
        var delivery = await FireAsync(
            key, serverName, metric, current, threshold,
            detail: AlertContextBuilders.ContextToDetailText(context) ?? current,
            severity: severity,
            shortMessage: current,
            numericCurrentValue: lines.Count,
            numericThresholdValue: null,
            cancellationToken,
            context: context);
        if (AfterSelfFire(metric, stamps, key, now, SharedCooldown, delivery))
        {
            return false;
        }

        if (delivery is not { Sent: false, Channel: AlertDelivery.ChannelFailed or AlertDelivery.ChannelThrottled or AlertDelivery.ChannelFolded })
        {
            return true;
        }

        /* The delivery cooldown sets the wait here, so the alert cooldown opens again at the next pass. */
        if (SharedCooldown > s_agentPassInterval)
        {
            stamps[key] = now - SharedCooldown + s_agentPassInterval;
        }

        return false;
    }

    /// <summary>The oldest unannounced changes of the marked identities, in whole captures: the ties keep the row cap from splitting one.</summary>
    private static async Task<List<StoredAgentChange>> ReadUnannouncedAgentChangesAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyList<AgentIdentity> identities, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(@"
SELECT s.change_id, s.identity_id, s.principal_name, s.identity_kind, s.change_kind = 'appeared', s.row_type, s.database_name, s.permission_name,
       s.permission_state, s.class_desc, s.schema_name, s.object_name, s.column_name, 0, 0, s.capture_time
FROM collect.agent_permission_changes AS s
WHERE s.server_id = $1
AND   s.identity_id = ANY ($2)
AND   s.announced_at IS NULL
ORDER BY s.capture_time
FETCH FIRST 5000 ROWS WITH TIES");
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(identities.Select(static i => i.IdentityId).ToArray());
        var changes = new List<StoredAgentChange>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            changes.Add(new StoredAgentChange(
                reader.GetInt64(0), reader.GetInt64(1), reader.GetString(2), reader.GetString(3), reader.GetDateTime(15),
                new AgentGrantChange(reader.GetBoolean(4), AgentPermissionGate.ReadGrant(reader, 5))));
        }

        return changes.OrderBy(static c => c.CaptureTime).ThenBy(static c => c.ChangeId).ToList();
    }

    private static async Task<Dictionary<string, DateTime>> ReadAgentMarksAsync(NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand("SELECT mark_key, alerted_at FROM collect.agent_alert_marks WHERE server_id = $1");
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(serverId);
        var marks = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            marks[reader.GetString(0)] = reader.GetDateTime(1);
        }

        return marks;
    }

    private static async Task StampAgentMarksAsync(NpgsqlDataSource postgres, int serverId, List<string> keys, DateTime now, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(@"
INSERT INTO collect.agent_alert_marks (server_id, mark_key, alerted_at)
SELECT $1, k, $3 FROM unnest($2) AS k
ON CONFLICT (server_id, mark_key) DO UPDATE SET alerted_at = EXCLUDED.alerted_at");
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(keys.ToArray());
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, AgentPermissionGate.Unspecified(now));
        await command.ExecuteNonQueryAsync(cancellationToken);
    }
}
