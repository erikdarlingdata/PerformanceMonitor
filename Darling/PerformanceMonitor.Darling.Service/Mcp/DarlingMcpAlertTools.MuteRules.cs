/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.Darling.Service.FrontDoor;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

public sealed partial class DarlingMcpAlertTools
{
    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "create_mute_rule"), Description(
        "Agent arm: agent_action = request's server only; else direct (guide). Creates an alert mute rule: matching alerts are still logged, just not delivered. Changes shared alert configuration the service delivers on. Provide any combination of scope/pattern fields; a field left out does not narrow the rule, so a rule with NO fields set matches and mutes EVERY alert across the whole fleet. No confirm step: the rule takes effect on the running service's next collection sweep. Returns the stored rule with its generated id, for delete_mute_rule or set_mute_rule_enabled." +
        "<<GUIDE>>" +
        "Creates an alert mute rule that suppresses matching alerts (they are still logged, just not delivered): " +
        "the same rules get_mute_rules lists and the Viewer's Manage Mute Rules surface writes. Provide any " +
        "combination of the scope/pattern fields; a field left out does not narrow the rule, so a rule with NO " +
        "fields set matches (and mutes) EVERY alert (a whole-fleet silence). server_name and metric_name match " +
        "the alert's exact values (see get_alert_history / get_alert_settings for the names in use); the *_pattern " +
        "fields are case-insensitive substring matches. external_source (optional, lower case, e.g. nagios) limits " +
        "the rule to alerts that one external source raised through Darling's alert intake: it never mutes a " +
        "built-in alert or another source's alert, and a rule without it still mutes an external alert whose other " +
        "fields match; a name that is not a valid source name is refused. starts_at is an optional ISO-8601 UTC timestamp before which the rule is stored but mutes nothing (a window set ahead of planned work; it must be before expires_at, and for a window with no other scope use set_quiet_window); expires_at is an optional ISO-8601 UTC timestamp after " +
        "which the rule stops applying; omit it for a permanent rule. Returns the stored rule, including its " +
        "generated id (for delete_mute_rule), with previous null and undo (the delete_mute_rule call that removes it). Repeating a call is safe: when an enabled, unexpired rule already " +
        "holds the same seven scope and pattern fields, the same external_source and the same expires_at, nothing is created and the answer is " +
        "status already_exists with that rule's id (a disabled or expired rule does not count; a different " +
        "expires_at is a different rule). The running service applies the rule on its next collection " +
        "sweep, when the write's config_version bump makes it reload its mute cache, so a matching alert " +
        "already mid-flight can still be delivered once. server_id keys the rule on that server's store id: it " +
        "then matches only that server, whatever its name, and server_name only labels it: the registered name " +
        "is stored, and another server's name is refused. Two servers can share a display name (a blank name falls back to the host), so " +
        "server_id is the way to silence one of them. An id that is not a monitored server is refused. " +
        "REPEAT SCHEDULE (optional): recur_start and recur_end (24-hour HH:mm, both or neither, different) make the rule apply only inside a " +
        "daily window, read in recur_time_zone (an IANA id such as America/New_York, or a Windows id; omitted, the service host's own zone), " +
        "and recur_days (day names such as [\"Mon\",\"Tue\"] or [\"Saturday\",\"Sunday\"], any case; omitted, every day) limits it to those days. " +
        "A window may cross midnight (22:00 to 02:00); it belongs to the day it starts on, so Friday 22:00-02:00 runs into Saturday morning. " +
        "The schedule combines with everything else: the rule mutes only inside the window AND between starts_at and expires_at AND when its " +
        "scope matches. Times are wall-clock times in the zone, so the window follows daylight saving. Days or a zone without times are refused. " +
        "Both shapes work: one metric on one or more servers (one rule per server, with server_name or server_id), or every alert on one server " +
        "(server_name or server_id alone). get_mute_rules shows the schedule, in_window_now and the next window's start. With a claim (Level 2, agent_action) " +
        "a mute is a one-off: the schedule and the action are refused. An agent token WITHOUT agent_action may create any mute or digest rule, one server or all servers and any metric (action 'digest' allowed), " +
        "but reason and expires_at are required, expires_at must be in the future and at most 7 days ahead, and the schedule and starts_at are refused; each write adds one agent change journal row. " +
        "That path needs a metric (a rule with no metric is an operator's), and a mute there also needs server_id and may not name one of the service's own alerts (a digest may name any server or metric); " +
        "it refuses a rule with the same metric, server and action as one an agent made in the last 14 days even if it was deleted or expired, " +
        "limits each text field to 256 characters and allows each agent 20 writes an hour; an operator can turn it off with mcp.allowAgentMuteRules. " +
        "ACTION (optional): 'mute' (the default) records a matching alert as muted and sends nothing. 'digest' holds a matching alert back from " +
        "paging inside the rule's window and records it as a digest row for the daily digest, such as blocking from a nightly delete job; outside the " +
        "window it pages as usual, and a mute rule that also matches wins.")]
    public static Task<string> CreateMuteRule(
        NpgsqlDataSource postgres,
        [Description("Scope the rule to this server (its display name, as get_alert_history reports). Omit for all servers.")] string? server_name = null,
        [Description("Scope to this alert metric (e.g. 'High CPU', 'Blocking Detected', 'Deadlocks Detected'). Omit for all metrics.")] string? metric_name = null,
        [Description("Case-insensitive substring the alert's database name must contain. Omit for any database.")] string? database_pattern = null,
        [Description("Case-insensitive substring the alert's query text must contain. Omit for any query.")] string? query_text_pattern = null,
        [Description("Case-insensitive substring the alert's wait type must contain. Omit for any wait type.")] string? wait_type_pattern = null,
        [Description("Case-insensitive substring the alert's job name must contain. Omit for any job.")] string? job_name_pattern = null,
        [Description("Optional human-readable reason, shown in the mute-rule list. Required for an agent token without agent_action; it is kept in the agent change journal.")] string? reason = null,
        [Description("Optional ISO-8601 UTC expiry (e.g. 2027-08-01T00:00:00Z), which must be in the future; after this the rule no longer mutes. Omit for a permanent rule. Required for an agent token without agent_action: at most 7 days ahead.")] string? expires_at = null,
        [Description("Optional server_id (from get_fleet_overview) to key the rule on that one server.")] int? server_id = null,
        [Description("Case-insensitive substring of the alert's client application name (e.g. 'Management Studio'). Omit for any.")] string? client_app_pattern = null,
        [Description("Optional external alert source name (lower case, e.g. 'nagios'): mute only that source's alerts. Omit for any source.")] string? external_source = null,
        [Description("Agent tokens only: send agent_action (request_id, claim_id, agent_id, reason, evidence) to act under a claim, or omit it to act directly with a reason. See the tool guide. Ignored when the write tools are served.")] string? agent_action = null,
        DarlingAgentActionSeat? agentSeat = null,
        ILogger? logger = null,
        [Description("Optional ISO-8601 UTC start (e.g. 2027-08-01T00:00:00Z): the rule is stored now but mutes nothing until this moment. Must be before expires_at. Omit for a rule that applies at once.")] string? starts_at = null,
        [Description("Optional repeat schedule: the days of the week the rule applies on, as day names (Mon..Sun or Monday..Sunday, any case). Omit for every day. Needs recur_start and recur_end.")] string[]? recur_days = null,
        [Description("Optional daily start time of the repeating window, 24-hour HH:mm in recur_time_zone (e.g. 22:00). Set with recur_end. A window may cross midnight (22:00 to 02:00).")] string? recur_start = null,
        [Description("Optional daily end time of the repeating window, 24-hour HH:mm in recur_time_zone (exclusive). Set with recur_start; it must differ from recur_start.")] string? recur_end = null,
        [Description("Optional time zone for recur_start and recur_end: an IANA id (America/New_York) or a Windows id. Omit for the service host's own zone.")] string? recur_time_zone = null,
        [Description("Optional action: 'mute' (the default) mutes a matching alert, 'digest' sends it to the daily digest instead of paging.")] string? action = null) =>
        DarlingMcpAgentMuteDirect.Applies(agentSeat, agent_action)
            ? WithCreateGateAsync(() => DarlingMcpAgentMuteDirect.CreateAsync(agentSeat!, postgres, server_name, metric_name, database_pattern, query_text_pattern, wait_type_pattern,
                job_name_pattern, reason, expires_at, server_id, client_app_pattern, external_source, starts_at,
                recur_days is not null || recur_start is not null || recur_end is not null || recur_time_zone is not null, action))
        : DarlingAgentActionSeat.IsGated(agentSeat)
            ? (recur_days is not null || recur_start is not null || recur_end is not null || recur_time_zone is not null || action is not null)
                ? Task.FromResult(Outcome("invalid", recur_days is not null || recur_start is not null || recur_end is not null || recur_time_zone is not null
                    ? DarlingMcpAgentActions.RecurrenceRefusal
                    : DarlingMcpAgentActions.ActionRefusal))
                : WithCreateGateAsync(() => DarlingMcpAgentActions.CreateMuteAsync(agentSeat!, postgres, logger, agent_action, server_name, metric_name, database_pattern,
                query_text_pattern, wait_type_pattern, job_name_pattern, reason, expires_at, server_id, client_app_pattern, external_source, starts_at))
            : CreateMuteRuleOver(new PgMuteRuleStore(postgres), server_name, metric_name, database_pattern, query_text_pattern,
            wait_type_pattern, job_name_pattern, reason, expires_at, server_id, id => MonitoredServerDisplayNameAsync(postgres, id), client_app_pattern, external_source, starts_at, recur_days: recur_days, recur_start: recur_start, recur_end: recur_end, recur_time_zone: recur_time_zone, action: action,
            serverIdLookup: (name, ruleServerId) => ServerIdForTypedNameAsync(postgres, name, ruleServerId));

    /// <summary>The refusal for a <c>server_id</c> no registered server has: a rule keyed on it would mute
    /// nothing while reading as if it muted something.</summary>
    private static string UnknownServerIdOutcome(int serverId) =>
        Outcome("invalid", $"server_id {serverId} is not a monitored server. Use a server_id from get_fleet_overview, or omit it to scope by server_name.");

    /// <summary>The registered name of <paramref name="serverId"/>, the one a rule with that id stores: null when no server has the id,
    /// or with no lookup to check it. <c>Refusal</c> is set when <paramref name="sentName"/> is another server's name.</summary>
    private static async Task<(string? Name, string? Refusal)> RegisteredServerNameAsync(
        int serverId, string? sentName, Func<int, Task<string?>>? serverNameLookup, Func<string, int, Task<int?>>? serverIdLookup)
    {
        if (!string.IsNullOrWhiteSpace(sentName) && serverIdLookup is not null
            && await serverIdLookup(sentName.Trim(), serverId) is { } owner && owner != serverId)
        {
            return (null, Outcome("invalid",
                $"server_name '{sentName.Trim()}' is the name of server_id {owner}, not of server_id {serverId}. Send the one you mean, or only one of the two fields. Nothing was written."));
        }

        return (serverNameLookup is null ? null : await serverNameLookup(serverId), null);
    }

    /// <summary>The display name of the monitored server with this store id, or null when there is none. Reads the
    /// registry the fleet cards read (<c>servers</c>), disabled servers included: a silence for a server an operator
    /// has disabled is still a silence on a real registration.</summary>
    internal static async Task<string?> MonitoredServerDisplayNameAsync(NpgsqlDataSource postgres, int serverId)
    {
        await using var command = postgres.CreateCommand(
            "SELECT COALESCE(display_name, server_name) AS display_name FROM servers WHERE server_id = $1");
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        return await command.ExecuteScalarAsync() as string;
    }

    /// <summary>The id a rule that holds <paramref name="ruleServerId"/> takes for a new name: see <see cref="MuteRuleServerId.ForTypedNameSql"/>.</summary>
    internal static async Task<int?> ServerIdForTypedNameAsync(NpgsqlDataSource postgres, string name, int ruleServerId)
    {
        await using var command = postgres.CreateCommand("SELECT (" + MuteRuleServerId.ForTypedNameSql + ") FROM (SELECT $1::text AS name, $2::integer AS server_id) AS n");
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = name });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ruleServerId });
        return await command.ExecuteScalarAsync() as int?;
    }

    /// <summary>
    /// #13493: an id-keyed rule matches on its id alone, so a changed <c>server_name</c> sent without a <c>server_id</c> adds the id
    /// <paramref name="serverIdLookup"/> gives for that name and the rule's id to <paramref name="body"/>, so an undo carries the id too. True when it added one.
    /// The agent paths call it before they judge the rule's scope.
    /// </summary>
    internal static async Task<bool> AddServerIdForNewNameAsync(MuteRule before, JsonObject body, Func<string, int, Task<int?>>? serverIdLookup)
    {
        if (before.ServerId is not { } ruleServerId || body.ContainsKey("server_id") || !body.TryGetPropertyValue("server_name", out var sent))
        {
            return false;
        }

        string? name = null;
        if (sent is not null && (sent is not JsonValue value || !value.TryGetValue(out name)))
        {
            return false;
        }

        if (string.Equals(name?.Trim(), before.ServerName, StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        int? serverId = string.IsNullOrWhiteSpace(name) || serverIdLookup is null ? null : await serverIdLookup(name.Trim(), ruleServerId);
        body["server_id"] = serverId;
        return true;
    }

    /// <summary>
    /// The web dashboard's create half (#3450) over the <see cref="IMuteRuleStore"/> seam: create_mute_rule with the fields in
    /// ONE JSON object. <see cref="BuildMuteRuleUpdate"/> parses it, so create and update cannot disagree about a field name,
    /// a bad expiry or the refused keys. A blank string is refused and an explicit null is a no-op. An empty object is legal
    /// and mutes every alert, and that warning belongs on the surface's description.
    /// <para>Safe to repeat (#4734): <see cref="InsertUnlessDuplicateAsync"/> answers <c>already_exists</c> and writes nothing
    /// for a body that repeats an enabled, unexpired rule's scope, pattern and expiry fields, which the web route maps to 409
    /// (<see cref="DarlingWebEndpoints.MuteRuleEnvelopeStatus"/>). The rule is born enabled and re-read after the insert, so
    /// <c>created_at_utc</c> (the #3306 clock) is the stored value.</para>
    /// </summary>
    internal static async Task<string> CreateMuteRuleCore(IMuteRuleStore store, string fieldsJson,
        Func<int, Task<string?>>? serverNameLookup = null, Func<string, int, Task<int?>>? serverIdLookup = null)
    {
        try
        {
            JsonNode? root;
            try
            {
                root = JsonNode.Parse(fieldsJson);
            }
            catch (JsonException ex)
            {
                return Outcome("invalid", JsonParseError.Describe("the request body", ex));
            }

            if (root is not JsonObject body)
            {
                return Outcome("invalid",
                    "the request body must be a JSON object of mute-rule fields (see get_mute_rules for the shape). An empty object creates a rule that mutes EVERY alert.");
            }

            var (changes, error) = BuildMuteRuleUpdate(body);
            if (error != null)
            {
                return Outcome("invalid", error);
            }

            /* A new MuteRule defaults Id to a fresh GUID and Enabled to true — the SAME id-generation and
               born-enabled default the Viewer's create dialog and the MCP create tool use. The parsed appliers
               write the caller's fields over the blank rule; a null-clear applier is a no-op on a field that
               starts null, which is what lets create and update share one parser without sharing a merge base. */
            var rule = new MuteRule { CreatedAtUtc = DateTime.UtcNow };
            foreach (var change in changes)
            {
                change.Apply(rule);
            }

            if (WindowRefusal(rule) is { } coreWindowProblem)
            {
                return Outcome("invalid", coreWindowProblem);
            }

            if (PatternRefusal(rule) is { } coreScopeProblem)
            {
                return Outcome("invalid", coreScopeProblem);
            }

            /* #7198: the web create holds a new rule to the create tool's rule, so an expiry already past is refused here too. */
            if (PastExpiryRefusal(rule.ExpiresAtUtc, rule.CreatedAtUtc, "expires_at_utc") is { } corePastExpiry)
            {
                return Outcome("invalid", corePastExpiry);
            }

            if (!rule.TryNormalizeRecurrence(out var coreRecurrenceProblem))
            {
                return Outcome("invalid", coreRecurrenceProblem + " Nothing was written.");
            }

            if (NoWindowRefusal(rule, rule.CreatedAtUtc, "expires_at_utc") is { } coreNoWindow)
            {
                return Outcome("invalid", coreNoWindow);
            }

            /* #7040: the store's own zone check, on top of the host's: a zone its tzdata lacks reads as outside the window, so it is refused here. */
            if (await store.RecurrenceRefusalAsync(rule) is { } coreZoneProblem)
            {
                return Outcome("invalid", coreZoneProblem);
            }

            /* The web route creates through here, so a server_id in its body is held to the create tool's rule:
               it must be a registered server's, and the stored name is the registered one. */
            if (rule.ServerId.HasValue)
            {
                var (label, otherServer) = await RegisteredServerNameAsync(rule.ServerId.Value, rule.ServerName, serverNameLookup, serverIdLookup);
                if (otherServer is not null)
                {
                    return otherServer;
                }

                if (label is null)
                {
                    return UnknownServerIdOutcome(rule.ServerId.Value);
                }

                rule.ServerName = label;
            }

            var existing = await InsertUnlessDuplicateAsync(store, rule);
            if (existing != null)
            {
                return AlreadyExists(existing);
            }

            var stored = await FindRuleAsync(store, rule.Id);
            if (stored is null)
            {
                /* The insert landed and the rule is gone: a concurrent delete (or the expiry purge, on a rule
                   created already-expired) took the row between the write and the read back. Both facts are
                   named because 'not_found' alone would read as a call that wrote nothing. */
                return Outcome("not_found",
                    $"Mute rule '{rule.Id}' was created but is no longer in the store: it was deleted concurrently.");
            }

            return JsonSerializer.Serialize(
                new { status = "created", mute_rule = BuildMuteRulePayload(stored) },
                McpHelpers.JsonOptions);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("create_mute_rule", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "delete_mute_rule"), Description(
        "Agent arm: with agent_action (a live claim) it deletes a rule on the request's server only. Without agent_action an agent token may delete any mute or digest rule if it sends reason (kept in the agent change journal). Deletes an alert mute rule by its id (from get_mute_rules or create_mute_rule). Returns " +
        "{status:\"deleted\", rule_id, previous {mute_rule}, undo} on success (undo is the create_mute_rule call carrying the deleted rule's fields; the re-created rule is a NEW rule with a new id and creation date, and is enabled), or {status:\"not_found\"} when no rule has that id. " +
        "The running service stops honoring the rule on its next collection sweep, when the delete's " +
        "config_version bump makes it reload its mute cache. An agent token without agent_action must send reason; the delete adds one agent change journal row with the rule as it was.")]
    public static Task<string> DeleteMuteRule(
        NpgsqlDataSource postgres,
        [Description("The id of the mute rule to delete (from get_mute_rules or create_mute_rule).")] string rule_id,
        [Description("Agent tokens only: send agent_action (request_id, claim_id, agent_id, reason, evidence) to act under a claim, or omit it to act directly with a reason. See the tool guide. Ignored when the write tools are served.")] string? agent_action = null,
        DarlingAgentActionSeat? agentSeat = null,
        ILogger? logger = null,
        [Description("Agent token without agent_action: required, 1 to 2000 characters saying why the rule is deleted. It is kept in the agent change journal. Ignored otherwise.")] string? reason = null) =>
        DarlingMcpAgentMuteDirect.Applies(agentSeat, agent_action)
            ? DarlingMcpAgentMuteDirect.DeleteAsync(agentSeat!, postgres, rule_id, reason)
        : DarlingAgentActionSeat.IsGated(agentSeat)
            ? DarlingMcpAgentActions.DeleteMuteAsync(agentSeat!, postgres, logger, agent_action, rule_id)
            : DeleteMuteRuleCore(new PgMuteRuleStore(postgres), rule_id);

    /// <summary>
    /// delete_mute_rule's body over the <see cref="IMuteRuleStore"/> seam (#3450), so the web dashboard's DELETE endpoint runs the same
    /// decisions on its own pool. The existence check uses the read get_mute_rules uses, so 'deleted' vs 'not_found' is honest
    /// (<see cref="IMuteRuleStore.DeleteAsync"/> is a bare DELETE that reports no row count).
    /// </summary>
    internal static async Task<string> DeleteMuteRuleCore(IMuteRuleStore store, string ruleId)
    {
        try
        {
            if (string.IsNullOrWhiteSpace(ruleId))
            {
                return Outcome("invalid", "rule_id is required.");
            }

            var rules = await store.LoadAllAsync();
            if (!rules.Any(r => string.Equals(r.Id, ruleId, StringComparison.Ordinal)))
            {
                return Outcome("not_found", $"No mute rule with id '{ruleId}'.");
            }

            var deleted = rules.First(r => string.Equals(r.Id, ruleId, StringComparison.Ordinal));
            await store.DeleteAsync(ruleId);
            return JsonSerializer.Serialize(new
            {
                status = "deleted",
                rule_id = ruleId,
                previous = new { mute_rule = BuildMuteRulePayload(deleted) },
                undo = UndoCall("create_mute_rule", MuteRuleCreateArguments(deleted)),
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("delete_mute_rule", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "purge_expired_mute_rules"), Description(
        "Deletes every EXPIRED alert mute rule (an end time at or before now), the Viewer's Purge Expired button. Expired rules already suppress nothing, so this only tidies the list; active, upcoming, disabled-but-unexpired and no-end-time rules are left alone. Permanent. Returns each rule it deleted as it was, a count, and undo null.<<GUIDE>>" +
        "Takes no arguments. Expired means the rule's expires_at is at or before now, the same test the Viewer's Purge Expired uses; " +
        "every other rule is untouched. Answer: {status:\"purged\", count, previous:[each deleted rule as get_mute_rules shows it], " +
        "undo:null, undo_note}, or {status:\"none_expired\", count:0} when nothing had expired. There is no undo because an expired rule " +
        "had no effect; call create_mute_rule with a fresh expiry if one is wanted again. Needs mcp.allowWrites or a named operator token; an agent " +
        "investigation arm can never call it.")]
    public static async Task<string> PurgeExpiredMuteRules(
        NpgsqlDataSource postgres,
        ILogger? logger = null)
    {
        var answer = await PurgeExpiredMuteRulesCore(new PgMuteRuleStore(postgres), DateTime.UtcNow);
        if (logger is not null && logger.IsEnabled(LogLevel.Information))
        {
            logger.LogInformation("MCP write purge_expired_mute_rules: {Answer}", answer.Length > 200 ? answer[..200] : answer);
        }

        return answer;
    }

    /// <summary>
    /// purge_expired_mute_rules' body over the <see cref="IMuteRuleStore"/> seam (#6399), with the Viewer's Purge Expired selection
    /// (<see cref="MuteRulePurge.SelectExpired"/>). It reports only the picked rules that the store no longer holds.
    /// </summary>
    internal static async Task<string> PurgeExpiredMuteRulesCore(IMuteRuleStore store, DateTime nowUtc)
    {
        try
        {
            var expired = MuteRulePurge.SelectExpired(await store.LoadAllAsync(), nowUtc);
            if (expired.Count == 0)
            {
                return JsonSerializer.Serialize(new
                {
                    status = "none_expired",
                    count = 0,
                    message = "No mute rule has expired, so nothing was deleted.",
                }, McpHelpers.JsonOptions);
            }

            await store.DeleteExpiredAsync(expired.Select(r => r.Id).ToList());
            /* The store keeps a rule that was extended since it was picked. */
            var kept = (await store.LoadAllAsync()).Select(r => r.Id).ToHashSet(StringComparer.Ordinal);
            expired = expired.Where(r => !kept.Contains(r.Id)).ToList();
            return JsonSerializer.Serialize(new
            {
                status = "purged",
                count = expired.Count,
                previous = expired.Select(r => BuildMuteRuleWithState(r, nowUtc)).ToList(),
                undo = (object?)null,
                undo_note = "None needed: an expired rule had no effect, so deleting it changes nothing the service delivers; create_mute_rule makes a new rule with a fresh expiry if one is wanted again.",
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("purge_expired_mute_rules", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "set_mute_rule_enabled"), Description(
        "Agent arm: agent_action = request's server only; else direct (guide). Enables or disables an existing mute rule by id, WITHOUT deleting it. Changes shared alert configuration the service delivers on. A disabled rule suppresses nothing but keeps its id, scope, reason and creation date, so silencing and restoring later is one reversible change, unlike delete+create, which loses those and resets the Stale Mute Rules age clock. Returns updated (rule as stored), unchanged (already that value, safe to retry), or not_found." +
        "<<GUIDE>>" +
        "Enables or disables an existing alert mute rule by its id (from get_mute_rules or create_mute_rule) " +
        "WITHOUT deleting it. A disabled rule suppresses nothing while keeping its id, its scope, its reason " +
        "and its creation date, so silencing a signal for a window and restoring it afterwards is one " +
        "reversible change to one rule. USE THIS rather than delete_mute_rule followed by create_mute_rule " +
        "for a temporary or reversible change, for two reasons. A re-created rule is a NEW rule: it carries a " +
        "new id (anything citing the old one now points at nothing) and a new creation date, and the Stale " +
        "Mute Rules self-alert ages a rule from its creation date, so a rule re-created every few days never " +
        "becomes stale and is never reported, while a disabled-and-re-enabled one is reported on the age it " +
        "actually has. And between the delete taking effect and the create taking effect, every alert the " +
        "rule was suppressing is delivered. NEITHER direction changes created_at_utc. Returns " +
        "{status:\"updated\", mute_rule:{...}} with the rule AS STORED, {status:\"unchanged\", mute_rule:{...}} " +
        "when the rule already holds that value (so a retry is safe and costs no write); both carry previous {enabled} and undo (the call that sets the previous value back), or " +
        "{status:\"not_found\"} when no rule has that id. The running service applies the change on its next " +
        "collection sweep, when the write's config_version bump makes it reload its mute cache, so a " +
        "matching alert already mid-flight can still be delivered once after a disable, and one can still be " +
        "suppressed once after an enable. An agent token without agent_action must send reason (kept in the agent change journal), and may enable a rule only if its expires_at is in the future and at most 7 days ahead.")]
    public static Task<string> SetMuteRuleEnabled(
        NpgsqlDataSource postgres,
        [Description("The id of the mute rule to enable or disable (from get_mute_rules or create_mute_rule).")] string rule_id,
        [Description("true to put the rule back in force, false to stop it suppressing while keeping the rule.")] bool enabled,
        [Description("Agent tokens only: send agent_action (request_id, claim_id, agent_id, reason, evidence) to act under a claim, or omit it to act directly with a reason. See the tool guide. Ignored when the write tools are served.")] string? agent_action = null,
        DarlingAgentActionSeat? agentSeat = null,
        ILogger? logger = null,
        [Description("Agent token without agent_action: required, 1 to 2000 characters saying why the rule is turned on or off. It is kept in the agent change journal. Ignored otherwise.")] string? reason = null) =>
        DarlingMcpAgentMuteDirect.Applies(agentSeat, agent_action)
            ? DarlingMcpAgentMuteDirect.SetEnabledAsync(agentSeat!, postgres, rule_id, enabled, reason)
        : DarlingAgentActionSeat.IsGated(agentSeat)
            ? DarlingMcpAgentActions.SetMuteEnabledAsync(agentSeat!, postgres, logger, agent_action, rule_id, enabled)
            : SetMuteRuleEnabledCore(new PgMuteRuleStore(postgres), rule_id, enabled);

    /// <summary>
    /// set_mute_rule_enabled's body over the <see cref="IMuteRuleStore"/> seam, so it runs without a store. It writes only the
    /// flag (<see cref="IMuteRuleStore.SetEnabledAsync"/>): the Stale Mute Rules self-alert (#3306) ages a rule from
    /// <c>created_at_utc</c>, so a disable and re-enable must not reset it. The rule is re-read after the write. Setting the
    /// value it already holds writes nothing and reports <c>unchanged</c>, so a retry is safe.
    /// </summary>
    internal static async Task<string> SetMuteRuleEnabledCore(IMuteRuleStore store, string ruleId, bool enabled)
    {
        try
        {
            if (string.IsNullOrWhiteSpace(ruleId))
            {
                return Outcome("invalid", "rule_id is required.");
            }

            /* Existence check through the SAME store get_mute_rules reads, so 'updated' vs 'not_found' is
               honest (SetEnabledAsync is a bare UPDATE that reports no row count). */
            var existing = await FindRuleAsync(store, ruleId);
            if (existing is null)
            {
                return Outcome("not_found", $"No mute rule with id '{ruleId}'.");
            }

            if (existing.Enabled == enabled)
            {
                return JsonSerializer.Serialize(
                    new
                    {
                        status = "unchanged",
                        mute_rule = BuildMuteRulePayload(existing),
                        previous = new { enabled = existing.Enabled },
                        undo = UndoCall("set_mute_rule_enabled", new { rule_id = ruleId, enabled = existing.Enabled }),
                    },
                    McpHelpers.JsonOptions);
            }

            await store.SetEnabledAsync(ruleId, enabled);

            var stored = await FindRuleAsync(store, ruleId);
            if (stored is null)
            {
                /* The flag landed and the rule is gone, so the state to report is the absence: a concurrent
                   delete_mute_rule (or an expiry purge) took the row between the write and the read back.
                   Both facts are named because 'not_found' alone would read as a call that wrote nothing. */
                return Outcome("not_found",
                    $"Mute rule '{ruleId}' was set enabled={(enabled ? "true" : "false")} but is no longer in the store: it was deleted concurrently.");
            }

            return JsonSerializer.Serialize(
                new
                {
                    status = "updated",
                    mute_rule = BuildMuteRulePayload(stored),
                    previous = new { enabled = existing.Enabled },
                    undo = UndoCall("set_mute_rule_enabled", new { rule_id = ruleId, enabled = existing.Enabled }),
                },
                McpHelpers.JsonOptions);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("set_mute_rule_enabled", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "update_mute_rule"), Description(
        "Agent arm: agent_action = request's server only; else direct (guide). Edits an existing alert mute rule IN PLACE by its id: changes shared alert configuration. PARTIAL " +
        "update: send only the fields to change, in the same shape get_mute_rules returns; a field you do NOT " +
        "send stays exactly as stored, and an EXPLICIT JSON null CLEARS that field. enabled is NOT editable " +
        "here: use set_mute_rule_enabled instead. created_at_utc never moves. Clearing " +
        "scope fields WIDENS the rule: one left with none mutes EVERY alert. Returns updated, unchanged, " +
        "not_found, or invalid (nothing written)." +
        "<<GUIDE>>" +
        "Edits an existing alert mute rule IN PLACE by its id (from get_mute_rules or create_mute_rule), the " +
        "changes the enabled flag cannot express: narrowing or correcting a pattern, rewording a reason, adding " +
        "an expires_at_utc to a rule that should stop being permanent, or clearing one so it stays. A PARTIAL " +
        "update: pass ONLY the fields to change as JSON in the SAME shape get_mute_rules returns (e.g. " +
        "{\"reason\":\"root cause found\",\"expires_at_utc\":\"2027-08-01T00:00:00Z\"}); a field you do NOT " +
        "send is left exactly as stored, and an EXPLICIT JSON null clears a field, the same clearing the " +
        "Viewer's edit dialog performs by blanking it, so {\"expires_at_utc\":null} makes a rule permanent and " +
        "{\"job_name_pattern\":null} stops constraining that dimension (external_source clears the same way: null " +
        "makes the rule stop being limited to one source, and a blank string is refused). On a rule keyed by server_id, a new server_name sent without server_id also sets the id of that server, or clears it when no one monitored server has the name. With a server_id the registered name is stored, and another server's name is refused. Editable fields: server_name, server_id, " +
        "metric_name, external_source, database_pattern, query_text_pattern, wait_type_pattern, job_name_pattern, client_app_pattern, reason, " +
        "starts_at_utc (null clears it; it must stay before expires_at_utc), expires_at_utc (create_mute_rule's expires_at spelling is accepted as a write-only alias; send only " +
        "one), and the repeat schedule: recur_days (a list of day names such as [\"Mon\",\"Fri\"]; null means every day), recur_start and recur_end " +
        "(24-hour HH:mm; the read spells them recur_start_time and recur_end_time, accepted too) and recur_time_zone (IANA or Windows id), and action ('mute' or 'digest'; null resets it to mute). The schedule is " +
        "checked as a whole after your changes: start and end go together and differ, and days or a zone need times. " +
        "{\"recur_start\":null,\"recur_end\":null} clears the whole schedule (days and zone with it); the rule then applies at all times again. " +
        "Changing a schedule moves the rule to a different window, so a rule that repeated on weekdays stops muting on weekends. With a claim or without one (Level 2) " +
        "the schedule and starts_at cannot be set or changed. An agent token WITHOUT agent_action may edit any mute or digest rule, but the changes must carry reason and an expires_at_utc in the future and at most 7 days ahead (action 'digest' allowed), and the rule it leaves behind must satisfy that bound and must name a metric; an expiry can be shortened but never moved later than 7 days after the rule was created (an operator can extend it); each write adds one agent change journal row. enabled is NOT editable here: use set_mute_rule_enabled, the dedicated reversible verb. USE THIS " +
        "rather than delete_mute_rule followed by create_mute_rule: a re-created rule is a NEW rule with a new " +
        "id and a new creation date, and the Stale Mute Rules self-alert ages a rule from its creation date, so " +
        "a rule re-created on every edit never becomes stale and is never reported, while an edited one is " +
        "reported on the age it actually has. Editing NEVER moves created_at_utc, whatever fields change; that " +
        "preservation is the reason this verb exists. Two cautions: clearing scope fields WIDENS the rule (one " +
        "with no constraining fields left mutes EVERY alert, a whole-fleet silence), and an edited server_name " +
        "must match the alert rows' spelling EXACTLY as get_alert_history reports it (the monitor's own " +
        "self-alert family and the engine alerts can spell the same server differently, display-short vs " +
        "registry name, so copy the spelling off the alert rows being muted rather than retyping it), or the " +
        "rule stays in force while matching nothing. Returns {status:\"updated\", updated_fields:[...], " +
        "mute_rule:{...}} with the rule AS STORED (re-read after the write), {status:\"unchanged\", " +
        "mute_rule:{...}} when every provided field already holds that value (so a retry is safe and costs no " +
        "write); both carry previous (the sent fields as they were; an empty one is null) and undo (the update_mute_rule call that sets them back), {status:\"not_found\"} when no rule has that id, or {status:\"invalid\", ...} on a bad field " +
        "or value with NOTHING written. The running service applies the edit on its next collection sweep, when " +
        "the write's config_version bump makes it reload its mute cache.")]
    public static Task<string> UpdateMuteRule(
        NpgsqlDataSource postgres,
        [Description("The id of the mute rule to edit (from get_mute_rules or create_mute_rule).")] string rule_id,
        [Description("A JSON object with ONLY the mute-rule fields to change, in the shape get_mute_rules returns (e.g. {\"reason\":\"root cause found\"}). An explicit null clears a field; a field not sent does not change.")] string changes_json,
        [Description("Agent tokens only: send agent_action (request_id, claim_id, agent_id, reason, evidence) to act under a claim, or omit it to act directly with a reason. See the tool guide. Ignored when the write tools are served.")] string? agent_action = null,
        DarlingAgentActionSeat? agentSeat = null,
        ILogger? logger = null) =>
        DarlingMcpAgentMuteDirect.Applies(agentSeat, agent_action)
            ? DarlingMcpAgentMuteDirect.UpdateAsync(agentSeat!, postgres, rule_id, changes_json)
        : DarlingAgentActionSeat.IsGated(agentSeat)
            ? DarlingMcpAgentActions.UpdateMuteAsync(agentSeat!, postgres, logger, agent_action, rule_id, changes_json)
            : UpdateMuteRuleCore(new PgMuteRuleStore(postgres), rule_id, changes_json, id => MonitoredServerDisplayNameAsync(postgres, id),
                (name, ruleServerId) => ServerIdForTypedNameAsync(postgres, name, ruleServerId));

    /// <summary>What a save answers when the rule changed after its form opened: the Viewer's words.</summary>
    private const string MuteRuleChangedText = "Someone else changed or removed this rule, so nothing was saved. Close and reopen it.";

    /// <summary>
    /// The web page's edit: an update_mute_rule body that can also carry <c>opened</c>, the rule as the form opened it. With it, the stored
    /// row is locked, compared and written in one transaction, so of two saves from the same opened rule the second is refused as <c>conflict</c>.
    /// </summary>
    internal static async Task<string> UpdateOpenedMuteRuleAsync(NpgsqlDataSource postgres, string ruleId, string requestJson)
    {
        Func<int, Task<string?>> serverNameLookup = id => MonitoredServerDisplayNameAsync(postgres, id);
        Func<string, int, Task<int?>> serverIdLookup = (name, ruleServerId) => ServerIdForTypedNameAsync(postgres, name, ruleServerId);
        try
        {
            JsonObject? body = null;
            try
            {
                body = JsonNode.Parse(requestJson) as JsonObject;
            }
            catch (JsonException)
            {
                /* The core below answers a body that does not parse. */
            }

            if (body is null || !body.TryGetPropertyValue("opened", out var sent))
            {
                return await UpdateMuteRuleCore(new PgMuteRuleStore(postgres), ruleId, requestJson, serverNameLookup, serverIdLookup);
            }

            if (sent is not JsonObject opened)
            {
                return Outcome("invalid", "'opened' must be the mute rule as it was read (see get_mute_rules for the shape). Nothing was written.");
            }

            body.Remove("opened");
            await using var connection = await postgres.OpenConnectionAsync();
            await using var transaction = await connection.BeginTransactionAsync();
            var store = new PgMuteRuleStore(connection, transaction);
            await store.LockServerAndMetricAsync(ruleId);
            var answer = await UpdateMuteRuleCore(store, ruleId, body.ToJsonString(), serverNameLookup, serverIdLookup, opened);
            if (DarlingWebEndpoints.MuteRuleEnvelopeStatus(answer) == 200)
            {
                await transaction.CommitAsync();
            }

            return answer;
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("update_mute_rule", ex);
        }
    }

    /// <summary>Gives each field the statement filter withheld from the browser its stored value, so it compares as equal:
    /// nobody saw the text, and the page does not send a field that was not edited. A stored text that the filter lets
    /// through is not the one that was withheld, so that field stays different.</summary>
    private static void TakeWithheldFields(JsonObject opened, JsonObject stored)
    {
        foreach (var field in s_settingFields)
        {
            if (IsWithheld(opened[field]) && stored[field] is JsonValue value && value.TryGetValue(out string? text)
                && SensitiveStatements.Text(text) == SensitiveStatements.PlaceholderText)
            {
                opened[field] = value.DeepClone();
            }
        }

        static bool IsWithheld(JsonNode? shown) =>
            shown is JsonValue value && value.TryGetValue(out string? text) && text == SensitiveStatements.PlaceholderText;
    }

    /// <summary>The settings in a rule's wire shape, read by the update's own parser. A blank or missing field is an unset one.</summary>
    private static MuteRule? SettingsOf(JsonObject image, out string? error)
    {
        var settings = new JsonObject();
        foreach (var field in s_settingFields)
        {
            if (image.TryGetPropertyValue(field, out var value) && value is not null
                && !(value is JsonValue text && text.TryGetValue(out string? s) && string.IsNullOrWhiteSpace(s)))
            {
                settings[field] = value.DeepClone();
            }
        }

        return MuteRuleAfterUpdate(new MuteRule(), settings, out error);
    }

    private static readonly string[] s_settingFields =
        ((JsonObject)JsonSerializer.SerializeToNode(BuildMuteRulePayload(new MuteRule()), McpHelpers.JsonOptions)!)
        .Select(field => field.Key).Except(["id", "enabled", "created_at_utc", "match_summary"]).ToArray();

    /// <summary>
    /// update_mute_rule's body over the <see cref="IMuteRuleStore"/> seam. The partial update is merged onto the stored rule
    /// and written by <see cref="IMuteRuleStore.UpdateAsync"/>, a full-row write, so a field not sent is restated at the value
    /// just read and an explicit null clears it. UpdateAsync's SET list does not name <c>created_at_utc</c> (pinned by
    /// <c>TheShippedMuteRuleUpdates_NeverSetTheCreationDate</c>), so no edit resets the #3306 clock.
    /// <para><c>enabled</c> is never written, so a concurrent set_mute_rule_enabled stands.
    /// An edit that changes nothing writes nothing and reports <c>unchanged</c> (ordinal, so a case-only edit
    /// counts). A rule deleted before the re-read reports the absence.</para>
    /// <para>With <paramref name="opened"/>, a stored rule whose settings differ from it is a <c>conflict</c>. The caller holds the row lock.</para>
    /// </summary>
    internal static async Task<string> UpdateMuteRuleCore(IMuteRuleStore store, string ruleId, string changesJson,
        Func<int, Task<string?>>? serverNameLookup = null, Func<string, int, Task<int?>>? serverIdLookup = null, JsonObject? opened = null)
    {
        try
        {
            if (string.IsNullOrWhiteSpace(ruleId))
            {
                return Outcome("invalid", "rule_id is required.");
            }

            /* Validation runs BEFORE persistence, mirroring update_alert_settings: a bad field or value
               returns 'invalid' without the store ever being read or written. */
            JsonNode? root;
            try
            {
                root = JsonNode.Parse(changesJson);
            }
            catch (JsonException ex)
            {
                return Outcome("invalid", JsonParseError.Describe("changes_json", ex));
            }

            if (root is not JsonObject body)
            {
                return Outcome("invalid", "changes_json must be a JSON object of the mute-rule fields to change (see get_mute_rules for the shape).");
            }

            var (changes, error) = BuildMuteRuleUpdate(body);
            if (error != null)
            {
                return Outcome("invalid", error);
            }

            if (changes.Count == 0)
            {
                return Outcome("invalid", "No editable mute-rule fields were provided. Send only the fields to change (e.g. {\"reason\":\"...\"}); pass null to clear one.");
            }

            /* Existence check through the SAME store get_mute_rules reads, so 'updated' vs 'not_found' is
               honest (UpdateAsync is a bare UPDATE that reports no row count) — and the row it returns is
               the merge base the partial semantics need. */
            var existing = await FindRuleAsync(store, ruleId);
            if (existing is null)
            {
                return Outcome("not_found", $"No mute rule with id '{ruleId}'.");
            }

            if (opened is not null)
            {
                /* The stored rule goes through its wire shape too, so both sides have the same precision. */
                var storedImage = (JsonObject)JsonSerializer.SerializeToNode(BuildMuteRulePayload(existing), McpHelpers.JsonOptions)!;
                TakeWithheldFields(opened, storedImage);
                var openedRule = SettingsOf(opened, out var openedError);
                if (openedRule is null)
                {
                    return Outcome("invalid", openedError!);
                }

                if (SettingsOf(storedImage, out _) is not { } storedRule || !MuteRuleService.SameSettings(storedRule, openedRule))
                {
                    return Outcome("conflict", MuteRuleChangedText);
                }
            }

            if (await AddServerIdForNewNameAsync(existing, body, serverIdLookup))
            {
                (changes, _) = BuildMuteRuleUpdate(body);
            }

            var merged = existing.Clone();
            foreach (var change in changes)
            {
                change.Apply(merged);
            }

            if (WindowRefusal(merged) is { } windowProblem)
            {
                return Outcome("invalid", windowProblem);
            }

            if (PatternRefusal(merged, existing) is { } scopeProblem)
            {
                return Outcome("invalid", scopeProblem);
            }

            if (!merged.TryNormalizeRecurrence(out var mergedRecurrenceProblem))
            {
                return Outcome("invalid", mergedRecurrenceProblem + " Nothing was written.");
            }

            if (NoWindowRefusal(merged, DateTime.UtcNow, "expires_at_utc", existing) is { } mergedNoWindow)
            {
                return Outcome("invalid", mergedNoWindow);
            }

            /* #7040: the store's own zone check, on top of the host's: a zone its tzdata lacks reads as outside the window, so it is refused here. */
            if (await store.RecurrenceRefusalAsync(merged) is { } mergedZoneProblem)
            {
                return Outcome("invalid", mergedZoneProblem);
            }

            var nameSent = changes.Any(c => c.Field == "server_name");
            if (merged.ServerId is { } mergedId && (nameSent || changes.Any(c => c.Field == "server_id")))
            {
                var (registeredName, otherServer) = await RegisteredServerNameAsync(mergedId, nameSent ? merged.ServerName : null, serverNameLookup, serverIdLookup);
                if (otherServer is not null)
                {
                    return otherServer;
                }

                if (registeredName is null && mergedId != existing.ServerId)
                {
                    return UnknownServerIdOutcome(mergedId);
                }

                merged.ServerName = registeredName ?? merged.ServerName;
                /* The name moved with the id, so the undo carries it too. */
                if (!nameSent && !string.Equals(merged.ServerName, existing.ServerName, StringComparison.Ordinal))
                {
                    changes.Add(new MuteRuleFieldChange("server_name", r => r.ServerName = registeredName));
                }
            }

            if (SameEditableFields(existing, merged))
            {
                return JsonSerializer.Serialize(
                    new
                    {
                        status = "unchanged",
                        mute_rule = BuildMuteRulePayload(existing),
                        previous = MuteRulePreviousFields(existing, changes),
                        undo = MuteRuleUpdateUndo(existing, changes),
                    },
                    McpHelpers.JsonOptions);
            }

            await store.UpdateAsync(merged);

            var stored = await FindRuleAsync(store, ruleId);
            if (stored is null)
            {
                /* The edit landed and the rule is gone, so the state to report is the absence: a concurrent
                   delete_mute_rule (or an expiry purge) took the row between the write and the read back.
                   Both facts are named because 'not_found' alone would read as a call that wrote nothing. */
                return Outcome("not_found",
                    $"Mute rule '{ruleId}' was updated but is no longer in the store: it was deleted concurrently.");
            }

            return JsonSerializer.Serialize(new
            {
                status = "updated",
                /* The canonical wire names the call took charge of (the expires_at alias reports as
                   expires_at_utc) — what was SENT, not what differed: the write restates the whole editable
                   row either way, and 'unchanged' above is the no-difference answer. */
                updated_fields = changes.Select(c => c.Field).ToArray(),
                mute_rule = BuildMuteRulePayload(stored),
                previous = MuteRulePreviousFields(existing, changes),
                undo = MuteRuleUpdateUndo(existing, changes),
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("update_mute_rule", ex);
        }
    }

    /// <summary>One validated field of a partial mute-rule update: the CANONICAL wire name it lands under
    /// (the expires_at alias normalizes to expires_at_utc, which is also what makes sending both spellings
    /// detectable as a duplicate) and the applier that writes it onto the merged rule.</summary>
    private sealed record MuteRuleFieldChange(string Field, Action<MuteRule> Apply);

    /// <summary>The fields an update_mute_rule call took charge of, as the rule held them BEFORE it (#6403): the wire spelling of
    /// get_mute_rules, a field that was empty as an explicit JSON null (which clears it again), so the object is the whole of what
    /// the undo has to send.</summary>
    private static JsonObject MuteRulePreviousFields(MuteRule before, IEnumerable<MuteRuleFieldChange> changes)
    {
        var image = (JsonObject)JsonSerializer.SerializeToNode(BuildMuteRulePayload(before), McpHelpers.JsonOptions)!;
        var previous = new JsonObject();
        foreach (var change in changes)
        {
            previous[change.Field] = image[change.Field]?.DeepClone();
        }

        return previous;
    }

    /// <summary>The undo of update_mute_rule: the same tool with the previous values of the fields it changed.</summary>
    private static object MuteRuleUpdateUndo(MuteRule before, IEnumerable<MuteRuleFieldChange> changes) =>
        UndoCall("update_mute_rule", new { rule_id = before.Id, changes_json = MuteRulePreviousFields(before, changes).ToJsonString() });

    /// <summary>The arguments that create a rule like <paramref name="rule"/> (#6403): the undo of delete_mute_rule. Empty fields are
    /// left out, since an omitted field is what create reads as "any". The re-created rule is a new rule (a new id and creation date,
    /// and enabled), which the tool description says.</summary>
    private static Dictionary<string, object> MuteRuleCreateArguments(MuteRule rule)
    {
        var arguments = new Dictionary<string, object>();
        void Add(string name, object? value)
        {
            if (value is not null)
            {
                arguments[name] = value;
            }
        }

        Add("server_name", rule.ServerName);
        Add("server_id", rule.ServerId);
        Add("metric_name", rule.MetricName);
        Add("database_pattern", rule.DatabasePattern);
        Add("query_text_pattern", rule.QueryTextPattern);
        Add("wait_type_pattern", rule.WaitTypePattern);
        Add("job_name_pattern", rule.JobNamePattern);
        Add("client_app_pattern", rule.ClientAppPattern);
        Add("external_source", rule.ExternalSource);
        Add("reason", rule.Reason);
        Add("starts_at", McpHelpers.FormatUtcInstant(rule.StartsAtUtc));
        Add("expires_at", McpHelpers.FormatUtcInstant(rule.ExpiresAtUtc));
        if (rule.IsDigestAction)
        {
            Add("action", MuteRuleActions.Digest);
        }

        if (rule.IsRecurring)
        {
            Add("recur_days", rule.RecurDays is null ? null : MuteRecurrence.DayNames(rule.RecurDays).ToArray());
            Add("recur_start", MuteRecurrence.FormatTime(rule.RecurStartTime!.Value));
            Add("recur_end", MuteRecurrence.FormatTime(rule.RecurEndTime!.Value));
            Add("recur_time_zone", rule.RecurTimeZone);
        }

        return arguments;
    }

    /// <summary>
    /// The mute rule an <c>update_mute_rule</c> body would leave stored: <paramref name="before"/> cloned with the body's changes
    /// applied, through the tool's own parser (#5915). Null with an <paramref name="error"/> when the body is invalid.
    /// </summary>
    internal static MuteRule? MuteRuleAfterUpdate(MuteRule before, JsonObject body, out string? error)
    {
        var (changes, problem) = BuildMuteRuleUpdate(body);
        error = problem;
        if (problem is not null)
            return null;
        var after = before.Clone();
        foreach (var change in changes)
            change.Apply(after);
        return after;
    }

    /// <summary>The refusal for a NEW rule whose expiry is not after <paramref name="nowUtc"/> (#7198), or null. Such a rule is born
    /// expired and mutes nothing, yet a create would answer "created" and the caller (an agent with a stale clock, say) would believe
    /// the alerts were silenced. Create only: an update may set a past expiry to end a rule on purpose, so it does not run this.</summary>
    internal static string? PastExpiryRefusal(DateTime? expiresAtUtc, DateTime nowUtc, string field) =>
        expiresAtUtc is { } e && e <= nowUtc
            ? $"'{field}' ({e.ToString("o", CultureInfo.InvariantCulture)}) is already in the past, so the rule would be born expired and mute nothing. Send a future instant, or omit it for a permanent rule. Nothing was written."
            : null;

    /// <summary>The refusal for a pattern the rule's metric never carries (#12952), or null. An update passes the stored rule.</summary>
    internal static string? PatternRefusal(MuteRule rule, MuteRule? stored = null) =>
        MuteRulePatternFields.Unusable(rule, stored) is { } field
            ? $"{MuteRulePatternFields.WireName(field)} does not apply to the metric '{rule.MetricName}', whose alerts carry no such value, so clear it or change metric_name. Nothing was written."
            : null;

    /// <summary>The refusal for a rule whose end is not after its start (#6231), or null. A window that ends before it starts would
    /// never apply and would read as if it did, so every write that can set either bound runs this on the rule it is about to
    /// store. A rule with only one bound, or none, is never refused here.</summary>
    internal static string? WindowRefusal(MuteRule rule) => WindowRefusal(rule.StartsAtUtc, rule.ExpiresAtUtc);

    /// <summary>The same refusal for a window that is not a rule yet: create_mute_rule checks its parsed bounds before it builds the rule, so a
    /// bad window still wins over the recurrence and zone errors it was always reported ahead of.</summary>
    internal static string? WindowRefusal(DateTime? startsAtUtc, DateTime? expiresAtUtc) =>
        startsAtUtc.HasValue && expiresAtUtc.HasValue && expiresAtUtc.Value <= startsAtUtc.Value
            ? $"The end ({expiresAtUtc.Value.ToString("o", CultureInfo.InvariantCulture)}) must be after the start ({startsAtUtc.Value.ToString("o", CultureInfo.InvariantCulture)}). Nothing was written."
            : null;

    /// <summary>The refusal for a repeating rule that expires before a window opens (#13395), or null. An update passes the stored rule.</summary>
    internal static string? NoWindowRefusal(MuteRule rule, DateTime nowUtc, string field, MuteRule? stored = null) =>
        rule.ExpiresBeforeAnyWindow(nowUtc, stored)
            ? $"'{field}' comes before the next repeat window opens, so the rule would never apply. Set a later time, or none for a rule that does not expire. Nothing was written."
            : null;

    /// <summary>Whether two rules agree on every field update_mute_rule can move — the 'unchanged'
    /// comparison. ORDINAL on the text fields (see the core's doc for why a case-only edit counts);
    /// <c>Enabled</c> and <c>CreatedAtUtc</c> are excluded because the verb cannot move them, so including
    /// them could only ever mask a difference the caller did not ask about.</summary>
    private static bool SameEditableFields(MuteRule a, MuteRule b) =>
        string.Equals(a.ServerName, b.ServerName, StringComparison.Ordinal)
        && a.ServerId == b.ServerId
        && string.Equals(a.MetricName, b.MetricName, StringComparison.Ordinal)
        && string.Equals(a.ExternalSource, b.ExternalSource, StringComparison.Ordinal)
        && string.Equals(a.DatabasePattern, b.DatabasePattern, StringComparison.Ordinal)
        && string.Equals(a.QueryTextPattern, b.QueryTextPattern, StringComparison.Ordinal)
        && string.Equals(a.WaitTypePattern, b.WaitTypePattern, StringComparison.Ordinal)
        && string.Equals(a.JobNamePattern, b.JobNamePattern, StringComparison.Ordinal)
        && string.Equals(a.ClientAppPattern, b.ClientAppPattern, StringComparison.Ordinal)
        && string.Equals(a.Reason, b.Reason, StringComparison.Ordinal)
        && string.Equals(MuteRuleActions.Normalize(a.Action), MuteRuleActions.Normalize(b.Action), StringComparison.Ordinal)
        && a.ExpiresAtUtc == b.ExpiresAtUtc
        && a.StartsAtUtc == b.StartsAtUtc
        && a.HasSameSchedule(b);

    /// <summary>One rule by id, or null — an ordinal id match over the store's full read, which is the only
    /// read <see cref="IMuteRuleStore"/> offers.</summary>
    internal static async Task<MuteRule?> FindRuleAsync(IMuteRuleStore store, string ruleId) =>
        (await store.LoadAllAsync())
            .FirstOrDefault(r => r is not null && string.Equals(r.Id, ruleId, StringComparison.Ordinal));

    /// <summary>
    /// The one insert both create paths run, the MCP tool (<see cref="CreateMuteRuleOver"/>) and the web route
    /// (<see cref="CreateMuteRuleCore"/>), so neither can create what the other refuses (#4734). Inserts <paramref name="rule"/> only when
    /// the store holds no enabled, unexpired rule with the same seven scope and pattern fields and expiry (<see cref="MuteRuleDuplicates.Find"/>).
    /// Returns that existing rule and inserts nothing, or null once it has inserted.
    /// </summary>
    internal static async Task<MuteRule?> InsertUnlessDuplicateAsync(IMuteRuleStore store, MuteRule rule, DateTime? nowUtc = null)
    {
        /* #7414: a caller that took the gate before it locked the agent switch row (WithCreateGateAsync) already holds it. */
        var held = s_createGateHeld.Value;
        if (!held)
            await s_createGate.WaitAsync();
        try
        {
            var existing = MuteRuleDuplicates.Find(await store.LoadAllAsync(), rule, nowUtc ?? DateTime.UtcNow);
            if (existing != null)
            {
                return existing;
            }

            await store.InsertAsync(rule);
            return null;
        }
        finally
        {
            if (!held)
                s_createGate.Release();
        }
    }

    /// <summary>
    /// #7414: takes <see cref="s_createGate"/> before an agent's mute create locks the agent switch row. An operator's create
    /// takes the gate first and its insert then waits on that row (a trigger reads it), so the opposite order here would
    /// deadlock where PostgreSQL cannot see it, until the operator's timeout. Gate first, row second, on both sides.
    /// <see cref="InsertUnlessDuplicateAsync"/> skips its own wait while this holds the gate.
    /// </summary>
    internal static async Task<string> WithCreateGateAsync(Func<Task<string>> body)
    {
        await s_createGate.WaitAsync();
        s_createGateHeld.Value = true;
        try
        {
            return await body();
        }
        finally
        {
            s_createGateHeld.Value = false;
            s_createGate.Release();
        }
    }

    /// <summary>The answer to a create that repeats a rule already in force: the existing rule, whole, and its id
    /// on its own key. Nothing was written. The web route reads the status word as a conflict (HTTP 409).</summary>
    private static string AlreadyExists(MuteRule existing) =>
        JsonSerializer.Serialize(new
        {
            status = "already_exists",
            message = "An enabled mute rule with the same scope, patterns and expiry is already in force, so nothing was created. " +
                      "Use its rule_id with set_mute_rule_enabled, update_mute_rule or delete_mute_rule; a different expires_at makes a different rule.",
            rule_id = existing.Id,
            mute_rule = BuildMuteRulePayload(existing),
        }, McpHelpers.JsonOptions);
}
