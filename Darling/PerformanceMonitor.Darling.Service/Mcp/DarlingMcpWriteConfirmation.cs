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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.DependencyInjection;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using static PerformanceMonitor.Common.McpWriteConfirmation;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Asks the user to confirm Darling's destructive write tools before they run (#9562), through the SDK's multi round-trip flow
/// (2026-07-28 revision, SEP-2322): the call answers "input required" with one yes or no question, and the client sends the call
/// again with the answer. Nothing is held between the calls. The flow is <see cref="McpWriteConfirmation"/> in
/// <c>PerformanceMonitor.Common</c>, shared with Lite.
///
/// <para>One <see cref="Filter"/> covers every tool in <see cref="ToolNames"/>. It sits after the unknown-argument guard and outside
/// the latency record.</para>
///
/// <para>It asks only when the tool is served, the client negotiated the flow (<see cref="McpServer.IsMrtrSupported"/>) and declares
/// elicitation, the call carries no answer yet, and it is not an agent's (<c>agent_action</c>, or the investigations arm's token).
/// Every other call runs without a question.</para>
///
/// <para>Decline, cancel, or an accept with the box cleared answers <c>status: declined</c>, not an error. A yes counts only when
/// the call echoes the question's <c>requestState</c> for this tool and these arguments, once. For <c>purge_now</c> the state is the
/// confirm value (#6230) issued for the plan shown, so a changed plan is refused as <c>confirm_mismatch</c>.</para>
/// </summary>
internal static class DarlingMcpWriteConfirmation
{
    /// <summary>The key of the one input request, and of its answer when the client sends the call again.</summary>
    internal const string InputKey = McpWriteConfirmation.InputKey;

    /// <summary>
    /// The listed tools, each with the sentence naming what the call would change, read from the call's own arguments. A describer
    /// returns null when the call changes nothing (<c>drop_plan_guide</c> with its default dry run), and the call runs without a question.
    /// </summary>
    private static readonly IReadOnlyDictionary<string, Func<IDictionary<string, JsonElement>, string?>> Describers =
        new Dictionary<string, Func<IDictionary<string, JsonElement>, string?>>(StringComparer.Ordinal)
        {
            ["remove_server"] = a => $"Remove the monitored server {Q(a, "server_name")} from the central store's server list? The service stops collecting from it within one sweep.",
            ["remove_webhook_signing_key"] = a => Has(a, "route_id")
                ? $"Remove the webhook signing key of notification route {Q(a, "route_id")}, and its previous key?"
                : "Remove the default webhook destination's signing key, and its previous key?",
            ["delete_custom_alert_rule"] = a => $"Delete custom alert rule {Q(a, "rule_id")}? This is permanent.",
            ["delete_custom_view"] = a => $"Delete custom view {Q(a, "view_id")}? This is permanent.",
            ["delete_known_pattern"] = a => $"Delete known pattern {Q(a, "id")}?",
            ["delete_mute_rule"] = a => $"Delete mute rule {Q(a, "rule_id")}? Alerts it held back are delivered again.",
            ["delete_notification_route"] = a => $"Delete notification route {Q(a, "route_id")}? Its alerts fall to the next matching route or the parent channels.",
            ["delete_query_tag"] = a => $"Delete query tag {Q(a, "tag_id")} and its child tags?",
            ["delete_query_tag_rule"] = a => $"Delete query tag rule {Q(a, "rule_id")}? Queries it tagged lose that tag at the next collector pass.",
            ["delete_server_tag"] = a => $"Delete server tag {Q(a, "tag_id")} and its child tags?",
            ["drop_plan_guide"] = a => IsFalse(a, "dry_run")
                ? $"Drop plan guide {Q(a, "name")} in database {Q(a, "database_name")}{(Has(a, "server_name") ? " on server " + Q(a, "server_name") : string.Empty)}?"
                : null,
            ["purge_expired_mute_rules"] = _ => "Delete every mute rule that has already expired?",
            ["reset_collector_schedules"] = a => Has(a, "server_name")
                ? $"Reset the collector schedules of server {Q(a, "server_name")} back to the defaults?"
                : "Reset the fleet-wide collector schedules back to the defaults?",
            ["clear_change_window"] = a => $"Clear change window {Q(a, "window_id")} now? Every request it still holds is released at once.",
            ["clear_quiet_window"] = a => $"End the quiet window of rule {Q(a, "rule_id")} now? Alerts it held back are delivered again.",

            /* These six carry their own confirm step: the call without confirm: true only says what it would do and changes nothing, so
               it asks nothing. The call that acts (confirm: true) is the one that asks. revoke_personal_token has no confirm step, so it
               always asks. */
            ["delete_web_access_group"] = a => IsTrue(a, "confirm")
                ? $"Delete web access group {Q(a, "group")}? Its token and its existing sessions stop working at once, and this cannot be undone."
                : null,
            ["remove_alert_source"] = a => IsTrue(a, "confirm")
                ? $"Remove external alert source {Q(a, "name")}? Its database login is dropped and its sessions end, so it can no longer send alerts."
                : null,
            ["reset_password_key"] = a => IsTrue(a, "confirm")
                ? "Reset the password key? Every saved password sealed with the old key can no longer be opened and has to be entered again, and a reset has no undo."
                : null,
            ["revoke_personal_token"] = a => $"Revoke personal token {Q(a, "token_id")}? Whatever uses it stops working at once.",
            ["rotate_alert_source"] = a => IsTrue(a, "confirm")
                ? $"Give external alert source {Q(a, "name")} a new password? The old password stops working for a new connection at once."
                : null,
            ["rotate_web_access_group_token"] = a => IsTrue(a, "confirm")
                ? $"Replace the token of web access group {Q(a, "group")}? The old token and the group's existing sessions stop working at once."
                : null,
        };

    /// <summary>The tools that ask, by name. <c>purge_now</c> is listed here and described separately, because its question reads the store.</summary>
    internal static IReadOnlyCollection<string> ToolNames { get; } =
        Describers.Keys.Append("purge_now").OrderBy(n => n, StringComparer.Ordinal).ToArray();

    /// <summary>
    /// The call-tool filter: <see cref="McpWriteConfirmation"/> with this host's tools, questions and agent rule.
    /// <paramref name="frontDoor"/> is true on a front door, which holds no store: <c>purge_now</c> has no plan to read there, so it
    /// asks the generic question, only on the call that carries <c>confirm</c>.
    /// </summary>
    internal static McpRequestFilter<CallToolRequestParams, CallToolResult> FilterFor(bool frontDoor, McpConfirmationStates? states = null) => McpWriteConfirmation.Create(
        ToolNames,
        (request, arguments, cancellationToken) => request.Params!.Name == "purge_now"
            ? PurgeQuestionAsync(request, arguments, frontDoor, cancellationToken)
            : Task.FromResult<Question?>(Describers[request.Params.Name](arguments) is { } text ? new Question(text) : null),
        IsAgentCall,
        (request, name, _, _) => name == "purge_now" && !frontDoor ? SeatPurgeConfirm(request) : Task.CompletedTask,
        frontDoor ? null : (tool, state) => tool == "purge_now" && McpConfirmTokens.Shared.IsAsked(state, DarlingMcpIncidentActionTools.PurgeScope),
        frontDoor ? null : (_, state) => McpConfirmTokens.Shared.Revoke(state),
        states);

    /// <summary>An agent has no user to ask: the investigations arm's token (a gated seat), and any call that carries an <c>agent_action</c>.</summary>
    private static bool IsAgentCall(RequestContext<CallToolRequestParams> request)
    {
        if (request.Params?.Arguments is { } arguments
            && arguments.TryGetValue("agent_action", out var action)
            && action.ValueKind is not (JsonValueKind.Null or JsonValueKind.Undefined))
        {
            return true;
        }

        return DarlingAgentActionSeat.IsGated(request.Services?.GetService<DarlingAgentActionSeat>());
    }

    private static async Task<Question?> PurgeQuestionAsync(
        RequestContext<CallToolRequestParams> request, IDictionary<string, JsonElement> arguments, bool frontDoor, CancellationToken cancellationToken)
    {
        var retention = IntOf(arguments, "retention_days");
        if (frontDoor && !Has(arguments, "confirm"))
        {
            return null;
        }

        /* A front door registers a data source that is never opened (its host does not exist), so the plan cannot be read there. */
        var postgres = frontDoor ? null : request.Services?.GetService<NpgsqlDataSource>();
        if (postgres is null)
        {
            return new Question(retention is int days
                ? $"Purge the whole store's collected history to {days.ToString(CultureInfo.InvariantCulture)} days now? Deleted rows cannot be brought back."
                : "Purge the whole store's collected history to each collector's configured retention now? Deleted rows cannot be brought back.");
        }

        var preview = await DarlingMcpIncidentActionTools.PreviewPurgeAsync(postgres, retention, cancellationToken).ConfigureAwait(false);
        var groups = preview.Groups
            .Select(g => $"{(int)g!["retention_days"]!} days for {(int)g["collector_count"]!} collectors")
            .ToList();
        /* The confirm value for the plan this question shows is the question's state: the client echoes it, and a yes redeems it. */
        var confirm = McpConfirmTokens.Shared.Issue("purge", DarlingMcpIncidentActionTools.PurgeScope, preview.Plan, asked: true);
        return new Question(
            "Purge the whole store's collected history now? It deletes rows older than the retention that applies to each collector ("
                + string.Join(", ", groups) + "), for every server, and the deleted rows cannot be brought back.",
            confirm);
    }

    /// <summary>
    /// A yes to <c>purge_now</c> confirms the plan the question showed, and its state is the confirm value issued for that plan (#6230).
    /// <c>purge_now</c> redeems it itself, so a retention that changed meanwhile is refused as <c>confirm_mismatch</c>.
    /// </summary>
    private static Task SeatPurgeConfirm(RequestContext<CallToolRequestParams> request)
    {
        if (request.Services?.GetService<NpgsqlDataSource>() is null)
        {
            return Task.CompletedTask;
        }

        request.Params!.Arguments = new Dictionary<string, JsonElement>(request.Params.Arguments ?? new Dictionary<string, JsonElement>())
        {
            ["confirm"] = JsonSerializer.SerializeToElement(request.Params.RequestState),
        };
        return Task.CompletedTask;
    }

    private static int? IntOf(IDictionary<string, JsonElement> arguments, string key) =>
        arguments.TryGetValue(key, out var value) && value.ValueKind == JsonValueKind.Number && value.TryGetInt32(out var number) ? number : null;
}
