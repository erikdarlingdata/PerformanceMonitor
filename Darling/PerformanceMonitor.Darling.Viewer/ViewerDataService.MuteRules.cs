/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The viewer's writes to <c>config_mute_rules</c>. The service re-reads them on its next load.
///
/// <para>The SQL mirrors the service's <c>PgMuteRuleStore</c> statement for statement (the viewer cannot reference it),
/// pinned by <c>ViewerMuteRuleSqlTests</c>. Timestamps are naive UTC: Npgsql 6+ rejects Kind=Utc against
/// <c>timestamp</c>.</para>
///
/// <para>A rule with <c>server_id</c> (V157) matches only that id and <see cref="MuteRule.ServerName"/> is a label. Without
/// it, the legacy rule is scoped by <c>server_name</c> (null = all). In <c>analysis_muted</c>, NULL <c>server_id</c> means
/// all servers and legacy 0 rows are global.</para>
/// </summary>
public sealed partial class ViewerDataService
{
    /* Exposed const so Darling.Tests can pin the dialect and column parity with PgMuteRuleStore
       without a live Postgres (the DarlingAlertReadAdapter/ViewerWave2 pattern). */

    private const string NewestMuteRuleFirstSql = @"
ORDER BY created_at_utc DESC";

    private const string MuteRuleRowsSql = @"
SELECT id, enabled, created_at_utc, expires_at_utc, reason,
       server_name, metric_name, database_pattern,
       query_text_pattern, wait_type_pattern, job_name_pattern, server_id, client_app_pattern, external_source, starts_at_utc
FROM config_mute_rules";

    public const string MuteRulesSelectSql = MuteRuleRowsSql + NewestMuteRuleFirstSql;

    public const string MuteRuleInsertSql = @"
INSERT INTO config_mute_rules
    (id, enabled, created_at_utc, expires_at_utc, reason,
     server_name, metric_name, database_pattern,
     query_text_pattern, wait_type_pattern, job_name_pattern, server_id, client_app_pattern, external_source, starts_at_utc)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)";

    /// <summary>The id an edit stores: an id-keyed rule whose server name changed takes the id <see cref="MuteRuleServerId.ForTypedNameSql"/> gives.
    /// Any other edit keeps the id the caller sent. The unqualified columns are the row before the edit.</summary>
    private const string EditedServerIdSql = "CASE WHEN server_id IS NULL OR lower(server_name) IS NOT DISTINCT FROM lower($4) THEN $10 "
        + "ELSE (SELECT (" + MuteRuleServerId.ForTypedNameSql + ") FROM (SELECT $4::text AS name, config_mute_rules.server_id) AS n) END";

    /// <summary>The edit's write. It leaves <c>enabled</c> out: only <see cref="MuteRuleSetEnabledSql"/> writes it.</summary>
    public const string MuteRuleUpdateSql = @"
UPDATE config_mute_rules SET
    expires_at_utc = $2, reason = $3,
    server_name = $4, metric_name = $5, database_pattern = $6,
    query_text_pattern = $7, wait_type_pattern = $8, job_name_pattern = $9, server_id = " + EditedServerIdSql + @", client_app_pattern = $11,
    external_source = $12, starts_at_utc = $13
WHERE id = $1";

    /// <summary>The store version that added the recurring schedule columns on <c>config_mute_rules</c> (V231, #7040). A store below it
    /// has none, so the viewer reads and writes the statements without them and hides the schedule fields.</summary>
    internal const int RecurringMuteStoreSchemaVersion = 231;

    private const string MuteRuleRowsWithRecurrenceSql = @"
SELECT id, enabled, created_at_utc, expires_at_utc, reason,
       server_name, metric_name, database_pattern,
       query_text_pattern, wait_type_pattern, job_name_pattern, server_id, client_app_pattern, external_source, starts_at_utc,
       recur_days, recur_start_time, recur_end_time, recur_time_zone
FROM config_mute_rules";

    /// <summary>The list read for a store that has the schedule (V231, #7040): the columns above plus the four recurrence columns.</summary>
    public const string MuteRulesSelectWithRecurrenceSql = MuteRuleRowsWithRecurrenceSql + NewestMuteRuleFirstSql;

    public const string MuteRuleInsertWithRecurrenceSql = @"
INSERT INTO config_mute_rules
    (id, enabled, created_at_utc, expires_at_utc, reason,
     server_name, metric_name, database_pattern,
     query_text_pattern, wait_type_pattern, job_name_pattern, server_id, client_app_pattern, external_source, starts_at_utc,
     recur_days, recur_start_time, recur_end_time, recur_time_zone)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)";

    public const string MuteRuleUpdateWithRecurrenceSql = @"
UPDATE config_mute_rules SET
    expires_at_utc = $2, reason = $3,
    server_name = $4, metric_name = $5, database_pattern = $6,
    query_text_pattern = $7, wait_type_pattern = $8, job_name_pattern = $9, server_id = " + EditedServerIdSql + @", client_app_pattern = $11,
    external_source = $12, starts_at_utc = $13,
    recur_days = $14, recur_start_time = $15, recur_end_time = $16, recur_time_zone = $17
WHERE id = $1";

    /// <summary>The store version that added the rule's action on <c>config_mute_rules</c> (V236, #7083). A store below it has no action column,
    /// so the viewer reads and writes the older statements and every rule is a mute.</summary>
    internal const int MuteActionStoreSchemaVersion = 236;

    private const string MuteRuleRowsWithActionSql = @"
SELECT id, enabled, created_at_utc, expires_at_utc, reason,
       server_name, metric_name, database_pattern,
       query_text_pattern, wait_type_pattern, job_name_pattern, server_id, client_app_pattern, external_source, starts_at_utc,
       recur_days, recur_start_time, recur_end_time, recur_time_zone, action
FROM config_mute_rules";

    /// <summary>The list read for a store that has the action (V236, #7083): the recurrence read plus the action column.</summary>
    public const string MuteRulesSelectWithActionSql = MuteRuleRowsWithActionSql + NewestMuteRuleFirstSql;

    public const string MuteRuleInsertWithActionSql = @"
INSERT INTO config_mute_rules
    (id, enabled, created_at_utc, expires_at_utc, reason,
     server_name, metric_name, database_pattern,
     query_text_pattern, wait_type_pattern, job_name_pattern, server_id, client_app_pattern, external_source, starts_at_utc,
     recur_days, recur_start_time, recur_end_time, recur_time_zone, action)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20)";

    public const string MuteRuleUpdateWithActionSql = @"
UPDATE config_mute_rules SET
    expires_at_utc = $2, reason = $3,
    server_name = $4, metric_name = $5, database_pattern = $6,
    query_text_pattern = $7, wait_type_pattern = $8, job_name_pattern = $9, server_id = " + EditedServerIdSql + @", client_app_pattern = $11,
    external_source = $12, starts_at_utc = $13,
    recur_days = $14, recur_start_time = $15, recur_end_time = $16, recur_time_zone = $17, action = $18
WHERE id = $1";

    public const string MuteRuleSetEnabledSql = "UPDATE config_mute_rules SET enabled = $2 WHERE id = $1";

    public const string MuteRuleDeleteSql = MuteRulePurge.DeleteByIdSql;

    /// <summary>The <see cref="MuteRule.Reason"/> stamped on a whole-server silence created from the sidebar's
    /// "Silence This Server" one-click, so it reads clearly in the Manage Mute Rules list.</summary>
    public const string ServerSilenceReason = "Silenced from server list";

    /// <summary>
    /// The "Silence This Server" rule: every pattern null, no expiry. Keyed on <paramref name="serverId"/> because the display
    /// name is not unique (two Azure SQL Database registrations on one logical server share one).
    /// </summary>
    public static MuteRule BuildServerSilenceRule(int serverId, string displayName) => new()
    {
        ServerId = serverId,
        ServerName = displayName,
        Reason = ServerSilenceReason,
        Enabled = true,
        ExpiresAtUtc = null,
        /* MetricName/DatabasePattern/QueryTextPattern/WaitTypePattern/JobNamePattern/ClientAppPattern stay null → matches all. */
    };

    /// <summary>The <see cref="MuteRule.Reason"/> prefix a tray-toast Snooze stamps ("Snoozed from tray (4h)"), so
    /// the Manage Mute Rules list says where the rule came from. Lite's balloon writes "Snoozed from popup (…)".</summary>
    public const string TraySnoozeReasonPrefix = "Snoozed from tray";

    /// <summary>
    /// A tray toast's Snooze rule (#3570): the alert's server and metric, expiring after <paramref name="duration"/>.
    ///
    /// <para><paramref name="serverName"/> is the row's stored <c>server_name</c>, not the display name: alert rows spell a
    /// server two ways, and the producer's mute context carries the same string. Empty becomes null (every server).</para>
    /// </summary>
    public static MuteRule BuildTraySnoozeRule(string? serverName, string metricName, TimeSpan duration, DateTime nowUtc, int? serverId = null) => new()
    {
        ServerId = serverId is { } id && id != 0 ? id : null,
        ServerName = string.IsNullOrEmpty(serverName) ? null : serverName,
        MetricName = metricName,
        Enabled = true,
        CreatedAtUtc = nowUtc,
        ExpiresAtUtc = nowUtc + duration,
        Reason = $"{TraySnoozeReasonPrefix} ({FormatSnoozeDuration(duration)})",
        /* DatabasePattern/QueryTextPattern/WaitTypePattern/JobNamePattern stay null — a snooze is "this
           alert on this server", not a narrower shape. */
    };

    /// <summary>"4h" / "1h" / "15m" — the snooze duration as the buttons label it (Lite's FormatDuration).</summary>
    public static string FormatSnoozeDuration(TimeSpan d) =>
        d.TotalHours >= 1 ? $"{(int)d.TotalHours}h" : $"{(int)d.TotalMinutes}m";

    /// <summary>
    /// True when <paramref name="rule"/> is a whole-server silence for this server with no narrowing pattern. A rule with a
    /// <see cref="MuteRule.ServerId"/> applies iff it equals <paramref name="serverId"/>, and a legacy rule without one matches
    /// <paramref name="displayName"/> case-insensitively. This is the shape <see cref="BuildServerSilenceRule"/> writes, so
    /// "Unsilence" never touches a metric, query or db mute. Enabled and expiry are not part of the match.
    /// </summary>
    public static bool IsWholeServerSilence(MuteRule rule, int serverId, string displayName) =>
        rule is not null
        && (rule.ServerId is { } ruleServerId
            ? ruleServerId == serverId
            : string.Equals(rule.ServerName, displayName, StringComparison.OrdinalIgnoreCase))
        && rule.MetricName is null
        && rule.DatabasePattern is null
        && rule.QueryTextPattern is null
        && rule.WaitTypePattern is null
        && rule.JobNamePattern is null
        /* A rule limited to one external source is narrower than a whole-server silence (#5654). */
        && rule.ClientAppPattern is null
        && rule.ExternalSource is null
        /* A rule that repeats on a schedule mutes only inside its windows, so it is not a whole-server silence (#7040). */
        && !rule.IsRecurring
        /* A digest rule holds alerts for the daily digest and mutes none, so it is not a silence either (#7083). */
        && !rule.IsDigestAction;

    /// <summary>What "Unsilence" does for one server: the silence rules to delete, and the id-keyed silences to
    /// create BEFORE deleting, for the other servers a deleted legacy rule used to cover.
    /// <see cref="ServerListIncomplete"/> is true when a legacy rule was KEPT because the server list did not
    /// hold this server, so it could not be trusted to name the others the rule covers.</summary>
    public sealed record UnsilencePlan(IReadOnlyList<string> DeleteRuleIds, IReadOnlyList<MuteRule> CreateRules,
        bool ServerListIncomplete = false);

    /// <summary>
    /// Plans "Unsilence" for one server: every whole-server silence for it is deleted. A legacy name-keyed rule also silenced
    /// every other server with the same display name, so for each such server one id-keyed silence is created, copying Reason,
    /// Enabled and expiry.
    /// </summary>
    public static UnsilencePlan PlanUnsilence(IReadOnlyList<MuteRule> rules, int serverId, string displayName,
        IReadOnlyList<(int ServerId, string DisplayName)> servers, DateTime? nowUtc = null)
    {
        /* Only an enabled, unexpired id-keyed silence stands in for a replacement: a disabled or expired one mutes
           nothing, so skipping the replacement for it would unsilence that server when the legacy rule goes. */
        var now = nowUtc ?? DateTime.UtcNow;
        var delete = new List<string>();
        var create = new List<MuteRule>();
        var incomplete = false;
        foreach (var rule in rules)
        {
            if (!IsWholeServerSilence(rule, serverId, displayName))
            {
                continue;
            }

            if (rule.ServerId is not null)
            {
                delete.Add(rule.Id);
                continue;
            }

            /* A legacy rule's replacements come from the server list. A list that does not even hold the server
               being unsilenced (the window's list while it loads, or after a failed refresh) cannot be trusted to
               name the others, and deleting the rule on it would unsilence them with no replacement. So the rule
               is kept and the caller says so; a retry once the list is loaded splits it. */
            if (!servers.Any(s => s.ServerId == serverId))
            {
                incomplete = true;
                continue;
            }

            delete.Add(rule.Id);

            foreach (var other in servers)
            {
                /* A retry after a partial failure finds the replacements already written (the legacy rule is
                   deleted last): skip a server that already has its own id-keyed silence, here or planned. */
                if (other.ServerId != serverId
                    && !rules.Any(r => r.ServerId == other.ServerId && IsWholeServerSilence(r, other.ServerId, other.DisplayName)
                                       && r.Enabled && !r.IsExpiredAt(now))
                    && !create.Any(c => c.ServerId == other.ServerId)
                    && string.Equals(other.DisplayName, rule.ServerName, StringComparison.OrdinalIgnoreCase))
                {
                    create.Add(new MuteRule
                    {
                        ServerId = other.ServerId,
                        ServerName = other.DisplayName,
                        Reason = rule.Reason,
                        Enabled = rule.Enabled,
                        ExpiresAtUtc = rule.ExpiresAtUtc,
                        StartsAtUtc = rule.StartsAtUtc,
                    });
                }
            }
        }

        return new UnsilencePlan(delete, create, incomplete);
    }

    /// <summary>All mute rules, newest first — the "Manage Mute Rules" list. Timestamps come back
    /// tagged Utc (stored naive), so <see cref="MuteRule.ExpiresDisplay"/> converts correctly.</summary>
    public async Task<List<MuteRule>> GetMuteRulesAsync(CancellationToken cancellationToken = default)
    {
        var rules = new List<MuteRule>();

        /* V231 (#7040): a store below it has no schedule columns, so the list reads the older statement and every rule is a one-off. */
        var hasRecurrence = await SupportsMuteRecurrenceAsync(cancellationToken);
        var hasAction = await SupportsMuteActionAsync(cancellationToken);
        await using var command = _dataSource.CreateCommand(hasAction ? MuteRulesSelectWithActionSql : hasRecurrence ? MuteRulesSelectWithRecurrenceSql : MuteRulesSelectSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            rules.Add(ReadMuteRule(reader, hasRecurrence, hasAction));
        }

        return rules;
    }

    private static MuteRule ReadMuteRule(NpgsqlDataReader reader, bool hasRecurrence, bool hasAction) => new()
    {
        Id = reader.GetString(0),
        Enabled = reader.GetBoolean(1),
        CreatedAtUtc = DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc),
        ExpiresAtUtc = reader.IsDBNull(3) ? null : DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc),
        Reason = reader.IsDBNull(4) ? null : reader.GetString(4),
        ServerName = reader.IsDBNull(5) ? null : reader.GetString(5),
        MetricName = reader.IsDBNull(6) ? null : reader.GetString(6),
        DatabasePattern = reader.IsDBNull(7) ? null : reader.GetString(7),
        QueryTextPattern = reader.IsDBNull(8) ? null : reader.GetString(8),
        WaitTypePattern = reader.IsDBNull(9) ? null : reader.GetString(9),
        JobNamePattern = reader.IsDBNull(10) ? null : reader.GetString(10),
        ServerId = reader.IsDBNull(11) ? null : reader.GetInt32(11),
        ClientAppPattern = reader.IsDBNull(12) ? null : reader.GetString(12),
        ExternalSource = reader.IsDBNull(13) ? null : reader.GetString(13),
        StartsAtUtc = reader.IsDBNull(14) ? null : DateTime.SpecifyKind(reader.GetDateTime(14), DateTimeKind.Utc),
        RecurDays = hasRecurrence && !reader.IsDBNull(15) ? reader.GetInt16(15) : null,
        RecurStartTime = hasRecurrence && !reader.IsDBNull(16) ? reader.GetFieldValue<TimeOnly>(16) : null,
        RecurEndTime = hasRecurrence && !reader.IsDBNull(17) ? reader.GetFieldValue<TimeOnly>(17) : null,
        RecurTimeZone = hasRecurrence && !reader.IsDBNull(18) ? reader.GetString(18) : null,
        Action = hasAction ? MuteRuleActions.Normalize(reader.GetString(19)) : MuteRuleActions.Mute,
    };

    /// <summary>Whether the store has the recurring schedule columns (V231, #7040). The dialog hides the schedule fields when it does not. A probe
    /// that cannot tell reads as "no", so an unreachable probe never makes the viewer write a column an older store lacks.</summary>
    public async Task<bool> SupportsMuteRecurrenceAsync(CancellationToken cancellationToken = default)
    {
        var version = _cachedStoreSchemaVersion ??= await GetStoreSchemaVersionAsync(cancellationToken);
        return version is int known && known >= RecurringMuteStoreSchemaVersion;
    }

    /// <summary>Whether the store has the rule action (V236, #7083). The dialog still offers the Action choice (it sits with the schedule fields), and a digest rule on a store without it is refused at save with an upgrade message. A probe that cannot
    /// tell reads as "no", so an unreachable probe never makes the viewer write a column an older store lacks.</summary>
    public async Task<bool> SupportsMuteActionAsync(CancellationToken cancellationToken = default)
    {
        var version = _cachedStoreSchemaVersion ??= await GetStoreSchemaVersionAsync(cancellationToken);
        return version is int known && known >= MuteActionStoreSchemaVersion;
    }

    private const string ActionNeedsNewerStore = "This store is below the version that keeps a mute rule's action. Upgrade the Darling service first.";

    /// <summary>The check every write runs: the action is one of the two words, and a digest rule needs a store that keeps it.</summary>
    private async Task<bool> ResolveActionSupportAsync(MuteRule rule, CancellationToken cancellationToken)
    {
        if (!MuteRuleActions.IsValid(rule.Action))
        {
            throw new ArgumentException(MuteRuleActions.InvalidActionMessage, nameof(rule));
        }

        var hasAction = await SupportsMuteActionAsync(cancellationToken);
        if (!hasAction && rule.IsDigestAction)
        {
            throw new InvalidOperationException(ActionNeedsNewerStore);
        }

        return hasAction;
    }

    /// <summary>The check every write runs (the dialog runs it first to show the text): the schedule is whole and the zone is an IANA id.</summary>
    private static void ThrowIfRecurrenceInvalid(MuteRule rule)
    {
        if (!rule.TryNormalizeRecurrence(out var error))
        {
            throw new ArgumentException(error, nameof(rule));
        }
    }

    /// <summary>A repeating rule's zone must be one the store's PostgreSQL resolves (#7040): the fleet read treats any other as outside the
    /// window, so a rule saved with one would mute nothing and say nothing. The host check above cannot see the store's tzdata.</summary>
    private async Task ThrowIfZoneUnknownAsync(MuteRule rule, CancellationToken cancellationToken)
    {
        if (!rule.IsRecurring) return;
        await using var command = _dataSource.CreateCommand();
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        if (await MuteRuleRecurrenceSql.RefusalAsync(command, rule.RecurTimeZone, cancellationToken) is { } refusal)
        {
            throw new ArgumentException(refusal);
        }
    }

    private const string RecurrenceNeedsNewerStore = "This store is below the version that keeps recurring mute rules. Upgrade the Darling service first.";

    private static void AddNullableSmallInt(NpgsqlCommand command, int? value) =>
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Smallint,
            Value = value.HasValue ? (short)value.Value : DBNull.Value,
        });

    private static void AddNullableTime(NpgsqlCommand command, TimeOnly? value) =>
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Time,
            Value = value.HasValue ? value.Value : DBNull.Value,
        });

    private static void AddRecurrence(NpgsqlCommand command, MuteRule rule)
    {
        AddNullableSmallInt(command, rule.RecurDays);
        AddNullableTime(command, rule.RecurStartTime);
        AddNullableTime(command, rule.RecurEndTime);
        AddNullableText(command, rule.RecurTimeZone);
    }

    /// <summary>
    /// The Add dialog's Save (#12952): inserts <paramref name="rule"/> unless an enabled, unexpired rule already holds the same scope,
    /// patterns and expiry. Returns that rule and inserts nothing, or null once it has inserted.
    /// </summary>
    public async Task<MuteRule?> InsertMuteRuleUnlessDuplicateAsync(MuteRule rule, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rule);
        var existing = MuteRuleDuplicates.Find(await GetMuteRulesAsync(cancellationToken), rule, DateTime.UtcNow);
        if (existing is null)
        {
            await InsertMuteRuleAsync(rule, cancellationToken);
        }

        return existing;
    }

    /// <summary>Inserts a new mute rule.</summary>
    public async Task InsertMuteRuleAsync(MuteRule rule, CancellationToken cancellationToken = default)
    {
        if (rule is null)
        {
            throw new ArgumentNullException(nameof(rule));
        }

        ThrowIfRecurrenceInvalid(rule);
        var hasRecurrence = await SupportsMuteRecurrenceAsync(cancellationToken);
        if (!hasRecurrence && rule.IsRecurring)
        {
            throw new InvalidOperationException(RecurrenceNeedsNewerStore);
        }

        var hasAction = await ResolveActionSupportAsync(rule, cancellationToken);
        await ThrowIfZoneUnknownAsync(rule, cancellationToken);

        await using var command = _dataSource.CreateCommand(hasAction ? MuteRuleInsertWithActionSql : hasRecurrence ? MuteRuleInsertWithRecurrenceSql : MuteRuleInsertSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = rule.Id });
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = rule.Enabled });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = Naive(rule.CreatedAtUtc) });
        AddNullableTimestamp(command, rule.ExpiresAtUtc);
        AddNullableText(command, rule.Reason);
        AddNullableText(command, rule.ServerName);
        AddNullableText(command, rule.MetricName);
        AddNullableText(command, rule.DatabasePattern);
        AddNullableText(command, rule.QueryTextPattern);
        AddNullableText(command, rule.WaitTypePattern);
        AddNullableText(command, rule.JobNamePattern);
        AddNullableInt(command, rule.ServerId);
        AddNullableText(command, rule.ClientAppPattern);
        AddNullableText(command, rule.ExternalSource);
        AddNullableTimestamp(command, rule.StartsAtUtc);
        if (hasRecurrence)
        {
            AddRecurrence(command, rule);
        }

        if (hasAction)
        {
            AddNullableText(command, MuteRuleActions.Normalize(rule.Action));
        }

        await ExecuteWriteAsync(command, cancellationToken);
        await SignalConfigReloadAsync(cancellationToken);
    }

    /// <summary>Updates an existing mute rule (the Edit dialog's Save). <paramref name="opened"/> is the rule as the dialog opened it: a stored
    /// rule that no longer matches it, or is gone, throws <see cref="MuteRuleChangedException"/> and nothing is written.</summary>
    public async Task UpdateMuteRuleAsync(MuteRule rule, MuteRule opened, CancellationToken cancellationToken = default)
    {
        if (rule is null)
        {
            throw new ArgumentNullException(nameof(rule));
        }

        ArgumentNullException.ThrowIfNull(opened);

        ThrowIfRecurrenceInvalid(rule);
        var hasRecurrence = await SupportsMuteRecurrenceAsync(cancellationToken);
        if (!hasRecurrence && rule.IsRecurring)
        {
            throw new InvalidOperationException(RecurrenceNeedsNewerStore);
        }

        var hasAction = await ResolveActionSupportAsync(rule, cancellationToken);
        await ThrowIfZoneUnknownAsync(rule, cancellationToken);

        /* #13139: the write's connection is back in the pool before the reload signal takes its own. */
        {
            await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
            await RefuseMuteRuleChangedSinceOpenedAsync(connection, transaction, opened, hasRecurrence, hasAction, cancellationToken);

            await using var command = new NpgsqlCommand(
                hasAction ? MuteRuleUpdateWithActionSql : hasRecurrence ? MuteRuleUpdateWithRecurrenceSql : MuteRuleUpdateSql, connection, transaction);
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = rule.Id });
            AddNullableTimestamp(command, rule.ExpiresAtUtc);
            AddNullableText(command, rule.Reason);
            AddNullableText(command, rule.ServerName);
            AddNullableText(command, rule.MetricName);
            AddNullableText(command, rule.DatabasePattern);
            AddNullableText(command, rule.QueryTextPattern);
            AddNullableText(command, rule.WaitTypePattern);
            AddNullableText(command, rule.JobNamePattern);
            AddNullableInt(command, rule.ServerId);
            AddNullableText(command, rule.ClientAppPattern);
            AddNullableText(command, rule.ExternalSource);
            AddNullableTimestamp(command, rule.StartsAtUtc);
            if (hasRecurrence)
            {
                AddRecurrence(command, rule);
            }

            if (hasAction)
            {
                AddNullableText(command, MuteRuleActions.Normalize(rule.Action));
            }

            await ExecuteWriteAsync(command, cancellationToken);
            await transaction.CommitAsync(cancellationToken);
        }

        await SignalConfigReloadAsync(cancellationToken);
    }

    /// <summary>Refuses an edit of a rule that was changed or removed after it was opened. The row stays locked until the write commits.</summary>
    private static async Task RefuseMuteRuleChangedSinceOpenedAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, MuteRule opened, bool hasRecurrence, bool hasAction, CancellationToken cancellationToken)
    {
        try
        {
            await using var command = new NpgsqlCommand(
                (hasAction ? MuteRuleRowsWithActionSql : hasRecurrence ? MuteRuleRowsWithRecurrenceSql : MuteRuleRowsSql) + " WHERE id = $1 FOR UPDATE",
                connection, transaction);
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = opened.Id });
            await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            if (!await reader.ReadAsync(cancellationToken)
                || !EditedFields(ReadMuteRule(reader, hasRecurrence, hasAction)).Equals(EditedFields(opened)))
            {
                throw new MuteRuleChangedException();
            }
        }
        catch (PostgresException ex) when (ex.SqlState == InsufficientPrivilegeSqlState)
        {
            throw new ViewerReadOnlyException(ex);
        }
    }

    /// <summary>What an edit writes, comparable by value. <see cref="MuteRule.Enabled"/> is left out: a pause does not make an open edit stale.</summary>
    private static object EditedFields(MuteRule rule) => new
    {
        Expires = Microseconds(rule.ExpiresAtUtc),
        Starts = Microseconds(rule.StartsAtUtc),
        rule.Reason,
        rule.ServerName,
        rule.ServerId,
        rule.MetricName,
        rule.DatabasePattern,
        rule.QueryTextPattern,
        rule.WaitTypePattern,
        rule.JobNamePattern,
        rule.ClientAppPattern,
        rule.ExternalSource,
        rule.RecurDays,
        rule.RecurStartTime,
        rule.RecurEndTime,
        rule.RecurTimeZone,
        Action = MuteRuleActions.Normalize(rule.Action),
    };

    /// <summary>PostgreSQL keeps microseconds, a <see cref="DateTime"/> tenths of one.</summary>
    private static long? Microseconds(DateTime? value) => value?.Ticks / TimeSpan.TicksPerMicrosecond;

    /// <summary>Toggles a rule's enabled flag without rewriting its other columns.</summary>
    public async Task SetMuteRuleEnabledAsync(string ruleId, bool enabled, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(MuteRuleSetEnabledSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = ruleId });
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = enabled });
        await ExecuteWriteAsync(command, cancellationToken);
        await SignalConfigReloadAsync(cancellationToken);
    }

    /// <summary>Deletes a mute rule by id (the Delete action).</summary>
    public async Task DeleteMuteRuleAsync(string ruleId, CancellationToken cancellationToken = default)
    {
        await DeleteMuteRuleRawAsync(ruleId, cancellationToken);
        await SignalConfigReloadAsync(cancellationToken);
    }

    /// <summary>The bare delete without the reload signal — shared by the single delete and the purge so the
    /// purge signals the beacon ONCE for the whole batch rather than per row.</summary>
    private async Task DeleteMuteRuleRawAsync(string ruleId, CancellationToken cancellationToken)
    {
        await using var command = _dataSource.CreateCommand(MuteRuleDeleteSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = ruleId });
        await ExecuteWriteAsync(command, cancellationToken);
    }

    /// <summary>
    /// Deletes every expired rule (the "Purge Expired" action) and returns the count. Expiry is evaluated in memory from the
    /// read. Signals the reload beacon once if anything was removed so the service drops the rules live (F16).
    /// </summary>
    public async Task<int> PurgeExpiredMuteRulesAsync(CancellationToken cancellationToken = default)
    {
        var rules = await GetMuteRulesAsync(cancellationToken);
        var removed = 0;
        /* #6399: the expiry test is the one the MCP purge_expired_mute_rules tool runs (MuteRulePurge.SelectExpired). */
        foreach (var rule in MuteRulePurge.SelectExpired(rules, DateTime.UtcNow))
        {
            await DeleteMuteRuleRawAsync(rule.Id, cancellationToken);
            removed++;
        }

        if (removed > 0)
        {
            await SignalConfigReloadAsync(cancellationToken);
        }

        return removed;
    }

    /// <summary>Npgsql 6+ rejects Kind=Utc against `timestamp`; the values are UTC by contract.</summary>
    private static DateTime Naive(DateTime value) =>
        DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    private static void AddNullableTimestamp(NpgsqlCommand command, DateTime? value) =>
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Timestamp,
            Value = value.HasValue ? Naive(value.Value) : DBNull.Value,
        });

    private static void AddNullableText(NpgsqlCommand command, string? value) =>
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Text,
            Value = (object?)value ?? DBNull.Value,
        });
}

/// <summary><see cref="ViewerDataService.UpdateMuteRuleAsync"/> refused an edit: the rule changed or was removed after it was opened.
/// Nothing was written.</summary>
public sealed class MuteRuleChangedException : InvalidOperationException
{
    public MuteRuleChangedException()
        : base("Someone else changed or removed this rule, so nothing was saved. Close and reopen it.")
    {
    }
}
