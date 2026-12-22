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
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

namespace PerformanceMonitor.Common;

/// <summary>
/// The confirmation both products' destructive write tools share (#9562): the call answers "input required" with one yes or
/// no question, and the tool runs only after the client sends the call again with a yes (SDK multi round-trip flow,
/// SEP-2322, so stateless endpoints stay stateless).
/// <para>Each host passes its asking tools, their questions and the agent test: <c>DarlingMcpWriteConfirmation</c> and
/// <c>McpWriteConfirmationLite</c>.</para>
/// <para>It asks when the tool is listed and served to this caller, the client negotiated the flow
/// (<see cref="McpServer.IsMrtrSupported"/>) and declares elicitation, the call carries no answer and is not an agent's.
/// Decline, cancel or a cleared box answers <c>status: declined</c>, a normal result.</para>
/// <para>A yes counts once, only with a <c>requestState</c> this process issued for the same tool and arguments, unexpired
/// and unused (<see cref="McpConfirmationStates"/>). Otherwise it asks again and nothing runs. A host may issue its own
/// state, as Darling's <c>purge_now</c> does.</para>
/// </summary>
public static class McpWriteConfirmation
{
    /// <summary>The key of the one input request, and of its answer when the client sends the call again.</summary>
    public const string InputKey = "confirm_write";

    private const string AnswerField = "confirm";

    /// <summary>One question: its text, and the <c>requestState</c> the host issued for it (null for a state <see cref="McpConfirmationStates"/> issues).</summary>
    public sealed record Question(string Text, string? State = null);

    /// <summary>The question for a listed call, or null when this call changes nothing, so it runs without one.</summary>
    public delegate Task<Question?> QuestionOf(
        RequestContext<CallToolRequestParams> request, IDictionary<string, JsonElement> arguments, CancellationToken cancellationToken);

    /// <summary>Builds the call-tool filter.</summary>
    /// <param name="toolNames">The tools that ask.</param>
    /// <param name="question">The question for a listed call.</param>
    /// <param name="isAgentCall">Whether the call is an agent's, which runs without asking.</param>
    /// <param name="onYes">Runs after a yes and before the tool, or null.</param>
    /// <param name="hostState">Whether the host issued a state itself, which its own flow spends. Null when it issues none.</param>
    /// <param name="hostDeclined">Spends a host-issued state on a no. Null when the host issues no state.</param>
    /// <param name="states">The states this class issues, or null for <see cref="McpConfirmationStates.Shared"/>.</param>
    public static McpRequestFilter<CallToolRequestParams, CallToolResult> Create(
        IReadOnlyCollection<string> toolNames,
        QuestionOf question,
        Func<RequestContext<CallToolRequestParams>, bool> isAgentCall,
        Func<RequestContext<CallToolRequestParams>, string, IDictionary<string, JsonElement>, CancellationToken, Task>? onYes = null,
        Func<string, string, bool>? hostState = null,
        Action<string, string>? hostDeclined = null,
        McpConfirmationStates? states = null) =>
        next => async (request, cancellationToken) =>
        {
            var name = request.Params?.Name;
            if (name is null || !toolNames.Contains(name) || !ClientCanBeAsked(request) || isAgentCall(request))
            {
                return await next(request, cancellationToken).ConfigureAwait(false);
            }

            var arguments = request.Params!.Arguments ?? new Dictionary<string, JsonElement>();
            var issuer = states ?? McpConfirmationStates.Shared;
            if (request.Params.InputResponses is { } responses && responses.TryGetValue(InputKey, out var response)
                && !string.IsNullOrEmpty(request.Params.RequestState))
            {
                var state = request.Params.RequestState;
                var hostIssued = hostState is not null && hostState(name, state);
                var ticket = hostIssued ? null : issuer.Check(name, arguments, state);

                /* The first answer to a state spends it, a no included, so a no cannot be followed by a yes on the same state. */
                if (hostIssued || (ticket is { } valid && issuer.TrySpend(valid)))
                {
                    if (!IsYes(response))
                    {
                        if (hostIssued)
                        {
                            hostDeclined?.Invoke(name, state);
                        }

                        return Declined(name);
                    }

                    if (onYes is not null)
                    {
                        await onYes(request, name, arguments, cancellationToken).ConfigureAwait(false);
                    }

                    return await next(request, cancellationToken).ConfigureAwait(false);
                }
            }

            /* No answer yet, or an answer that is not for a question this process asked of this call, or one already used: ask (again). */
            var asked = await question(request, arguments, cancellationToken).ConfigureAwait(false);
            if (asked is null)
            {
                return await next(request, cancellationToken).ConfigureAwait(false);
            }

            throw new InputRequiredException(
                new Dictionary<string, InputRequest> { [InputKey] = InputRequest.ForElicitation(Ask(asked.Text)) },
                requestState: asked.State ?? issuer.Issue(name, arguments));
        };

    /// <summary>The question as an elicitation form: one box, on, that Accept leaves on and Decline never sends.</summary>
    public static ElicitRequestParams Ask(string question) => new()
    {
        Message = question,
        RequestedSchema = new ElicitRequestParams.RequestSchema
        {
            Properties = new Dictionary<string, ElicitRequestParams.PrimitiveSchemaDefinition>
            {
                [AnswerField] = new ElicitRequestParams.BooleanSchema { Title = "Go ahead", Default = true },
            },
            Required = [AnswerField],
        },
    };

    /// <summary>What a call answers when the user said no: a normal result that says nothing was changed.</summary>
    public static CallToolResult Declined(string tool) => new()
    {
        Content =
        [
            new TextContentBlock
            {
                Text = new JsonObject
                {
                    ["status"] = "declined",
                    ["tool"] = tool,
                    ["changed"] = false,
                    ["message"] = "The user declined, so nothing was changed.",
                }.ToJsonString(),
            },
        ],
    };

    private static bool ClientCanBeAsked(RequestContext<CallToolRequestParams> request)
    {
        var server = request.Server;
        if (server is null || !server.IsMrtrSupported || server.ClientCapabilities?.Elicitation is null)
        {
            return false;
        }

        // A tool this caller is not served is unknown to it, and asking about it would only end in the unknown-tool error.
        return server.ServerOptions?.ToolCollection is { } tools && tools.TryGetPrimitive(request.Params!.Name, out _);
    }

    private static bool IsYes(InputResponse response)
    {
        var raw = response.RawValue;
        if (raw.ValueKind != JsonValueKind.Object
            || !raw.TryGetProperty("action", out var action)
            || !string.Equals(action.GetString(), "accept", StringComparison.Ordinal))
        {
            return false;
        }

        return !(raw.TryGetProperty("content", out var content)
            && content.ValueKind == JsonValueKind.Object
            && content.TryGetProperty(AnswerField, out var box)
            && box.ValueKind == JsonValueKind.False);
    }

    /// <summary>Whether the call carries <paramref name="key"/> with a value.</summary>
    public static bool Has(IDictionary<string, JsonElement> arguments, string key) =>
        arguments.TryGetValue(key, out var value) && value.ValueKind is not (JsonValueKind.Null or JsonValueKind.Undefined);

    /// <summary>Whether the call carries <paramref name="key"/> as the literal <c>false</c>.</summary>
    public static bool IsFalse(IDictionary<string, JsonElement> arguments, string key) =>
        arguments.TryGetValue(key, out var value) && value.ValueKind == JsonValueKind.False;

    /// <summary>Whether the call carries <paramref name="key"/> as the literal <c>true</c>.</summary>
    public static bool IsTrue(IDictionary<string, JsonElement> arguments, string key) =>
        arguments.TryGetValue(key, out var value) && value.ValueKind == JsonValueKind.True;

    /// <summary>An argument's value as a question quotes it: a string in single quotes, anything else as written, capped at 80 characters.</summary>
    public static string Q(IDictionary<string, JsonElement> arguments, string key)
    {
        if (!arguments.TryGetValue(key, out var value))
        {
            return "(not given)";
        }

        var text = value.ValueKind == JsonValueKind.String ? value.GetString() ?? string.Empty : value.ToString();
        if (text.Length > 80)
        {
            text = text[..80] + "...";
        }

        return value.ValueKind == JsonValueKind.String ? "'" + text + "'" : text;
    }
}
