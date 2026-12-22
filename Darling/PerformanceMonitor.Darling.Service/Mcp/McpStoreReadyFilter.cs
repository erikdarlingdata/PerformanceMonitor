/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Holds every MCP tool call until the store's migrations are done (#9577): a read naming a column not yet added would
/// fail. It refuses (<c>status</c> refused, <c>reason</c> store_not_ready) without calling the tool.
///
/// <para>Registered right after the <c>/lean</c> filter, so <c>call_tool</c> is held by its inner name, and outside the
/// argument guard, latency record and database-name filter (which reads the store).</para>
///
/// <para>The signal is <see cref="StoreHealthWarmGate"/>. <see cref="StoreReadyFor"/> names the processes that never wait:
/// a front door, a host without the process services, and one whose worker stood down
/// (<see cref="CollectorRuntimeState.CollectorPhase.Stopped"/>).</para>
///
/// <para><c>find_tools</c> and <c>get_tool_guide</c> read no store and answer during an upgrade.</para>
/// </summary>
internal static class McpStoreReadyFilter
{
    /// <summary>The refusal's <c>reason</c>, the word <see cref="DarlingMcpCommandQueue"/> already uses for a store that cannot take the call yet.</summary>
    internal const string Reason = "store_not_ready";

    /// <summary>
    /// The two discovery tools, which never open a store connection. The list is limited to them: another tool that could
    /// run without the store (<c>analyze_plan_xml</c> reads only the caller's XML) waits out the migration, so a tool that
    /// later gains a store read cannot pass the hold unnoticed.
    /// </summary>
    internal static readonly IReadOnlySet<string> StorelessTools = new HashSet<string>(StringComparer.Ordinal) { "find_tools", "get_tool_guide" };

    /// <summary>Whether this process's MCP calls may reach the store now. Read on every call, so a start that finishes its migrations opens the gate at once.</summary>
    internal static Func<bool> StoreReadyFor(bool isFrontDoor, CollectorRuntimeState? collector, StoreHealthWarmGate gate)
    {
        ArgumentNullException.ThrowIfNull(gate);
        if (isFrontDoor || collector is null)
        {
            return static () => true;
        }

        return () => gate.IsStoreReady || collector.Read() is { Phase: CollectorRuntimeState.CollectorPhase.Stopped };
    }

    /// <summary>The filter over <paramref name="storeReady"/>: a call passes when it is true or the tool reads no store, and is refused otherwise.</summary>
    internal static McpRequestFilter<CallToolRequestParams, CallToolResult> Over(Func<bool> storeReady)
    {
        ArgumentNullException.ThrowIfNull(storeReady);
        return next => async (request, cancellationToken) =>
        {
            var name = request.Params?.Name;
            if (name is null || StorelessTools.Contains(name) || storeReady())
            {
                return await next(request, cancellationToken).ConfigureAwait(false);
            }

            return NotReady(name);
        };
    }

    /// <summary>The answer for a call held back. A tool that writes is held too, so the message says nothing was run.</summary>
    internal static CallToolResult NotReady(string tool) => new()
    {
        IsError = true,
        Content = [new TextContentBlock { Text = NotReadyJson(tool) }],
    };

    internal static string NotReadyJson(string tool) =>
        new JsonObject
        {
            ["status"] = "refused",
            ["tool"] = tool,
            ["reason"] = Reason,
            ["message"] = "The service has not finished starting its store (reaching it and applying any schema upgrade), so this call was not run. Nothing was changed. Retry in a few seconds. If this answer persists, the service log says what the start is waiting on.",
            ["changed"] = false,
        }.ToJsonString();
}
