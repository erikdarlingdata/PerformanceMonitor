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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using ModelContextProtocol;
using ModelContextProtocol.Extensions.Tasks;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

namespace PerformanceMonitor.Common;

/// <summary>
/// Which task and who made it (#9563). The SDK's task store is one dictionary shared by every caller: its <c>tasks/get</c>,
/// <c>tasks/update</c> and <c>tasks/cancel</c> handlers take only an id, so a caller that learns another's id reads that
/// result, and <c>tasks/cancel</c> on any id answers success. This map holds the owner of each id this host handed out. An id that is
/// unknown, expired or another caller's is answered as an unknown task.
/// </summary>
internal sealed class McpTaskOwners(TimeSpan lifetime)
{
    private readonly ConcurrentDictionary<string, (string Caller, DateTimeOffset Created)> _owners = new(StringComparer.Ordinal);
    private long _lastSweepTicks = DateTimeOffset.UtcNow.UtcTicks;
    private static readonly long s_sweepIntervalTicks = TimeSpan.FromSeconds(30).Ticks;

    internal void Register(string taskId, string caller)
    {
        var now = DateTimeOffset.UtcNow;
        Sweep(now);
        _owners[taskId] = (caller, now);
    }

    /// <summary>True only when <paramref name="taskId"/> was handed to <paramref name="caller"/> and has not outlived the store's lifetime.</summary>
    internal bool Owns(string taskId, string caller)
    {
        if (!_owners.TryGetValue(taskId, out var owner) || DateTimeOffset.UtcNow - owner.Created >= lifetime)
        {
            return false;
        }

        return string.Equals(owner.Caller, caller, StringComparison.Ordinal);
    }

    /// <summary>Drops owners whose store entry has expired, at most once per interval, so the map follows the store's own sweep.</summary>
    private void Sweep(DateTimeOffset now)
    {
        var last = Interlocked.Read(ref _lastSweepTicks);
        if (now.UtcTicks - last < s_sweepIntervalTicks || Interlocked.CompareExchange(ref _lastSweepTicks, now.UtcTicks, last) != last)
        {
            return;
        }

        foreach (var entry in _owners)
        {
            if (now - entry.Value.Created >= lifetime)
            {
                _owners.TryRemove(entry.Key, out _);
            }
        }
    }
}

/// <summary>
/// Serves chosen long tools as MCP Tasks on both SKUs (#9563). A client that sends the Tasks extension gets a task handle and reads
/// the result with <c>tasks/get</c>. Any other client gets the result in the call. The tool runs through the same call-tool filters.
/// </summary>
public static class McpTasks
{
    /// <summary>
    /// How long a task and its finished result stay in the in-memory store. A client polls for minutes, not hours, and an unread
    /// result (tens of kilobytes) should not live for the process. The store drops an expired task on its next create or read.
    /// </summary>
    public static readonly TimeSpan FinishedResultLifetime = TimeSpan.FromHours(1);

    /// <summary>The poll interval every task handle tells a client: 250 ms. A poll is a dictionary read plus the owner check.</summary>
    public static readonly TimeSpan PollInterval = TimeSpan.FromMilliseconds(250);

    private const string PinnedItemKey = "pm.mcp.tasks.pinned-context";

    /// <summary>
    /// Registers MCP Tasks for <paramref name="taskTools"/>, each in the optional task mode, with three guards.
    /// <list type="bullet">
    /// <item>Callers (#9563): <c>tasks/get</c>, <c>tasks/update</c> and <c>tasks/cancel</c> answer an unknown task unless the id was handed to
    /// <paramref name="callerOf"/>'s caller (the SDK's store does not scope by caller).</item>
    /// <item>Shutdown (#9563, SDK issue 1707): the SDK runs a task detached and does not cancel it when the host stops. The tool's token is
    /// linked to <see cref="IHostApplicationLifetime.ApplicationStopping"/>, so a task started after the stop begins cancelled.</item>
    /// <item>Caller context: a task runs after its request ended and <c>HttpContext</c> is gone. <paramref name="captureContext"/> runs
    /// in the request and <paramref name="pinContext"/> restores what it captured around the tool.</item>
    /// </list>
    /// Register this before the host's own call-tool filters: the first filter added is the outermost.
    /// </summary>
    internal static IMcpServerBuilder WithOwnedTasks(
        this IMcpServerBuilder builder,
        IReadOnlySet<string> taskTools,
        Func<MessageContext, string> callerOf,
        Func<RequestContext<CallToolRequestParams>, object?>? captureContext = null,
        Func<RequestContext<CallToolRequestParams>, object, IDisposable?>? pinContext = null)
    {
        var owners = new McpTaskOwners(FinishedResultLifetime);
        var store = new InMemoryMcpTaskStore
        {
            DefaultTimeToLive = FinishedResultLifetime,
            DefaultPollIntervalMs = (int)PollInterval.TotalMilliseconds,
        };

        /* Registered ahead of WithTasks below: alternate-result filters registered before the Tasks filter run before the task is created
           and wrap it, which is how this one sees the CreateTaskResult and the id in it. */
        builder.Services.Configure<McpServerOptions>(options =>
        {
            options.Filters.Message.IncomingFilters.Add(next => async (context, cancellationToken) =>
            {
                if (context.JsonRpcMessage is JsonRpcRequest request
                    && request.Method is TasksProtocol.MethodTasksGet or TasksProtocol.MethodTasksUpdate or TasksProtocol.MethodTasksCancel
                    && request.Params?["taskId"] is JsonValue idValue
                    && idValue.TryGetValue<string>(out var taskId)
                    && !owners.Owns(taskId, callerOf(context)))
                {
                    /* The SDK's own sentence for an id its store does not hold, so a task that is another caller's reads as one that does not exist. */
                    throw new McpProtocolException($"Unknown task: '{taskId}'", McpErrorCode.InvalidParams);
                }

                await next(context, cancellationToken).ConfigureAwait(false);
            });

#pragma warning disable MCPEXP002 // CallToolWithAlternateFilters and ResultOrAlternate are the SDK's experimental alternate-result seam, the one the Tasks extension uses
            options.Filters.Request.CallToolWithAlternateFilters.Add(async (request, next, cancellationToken) =>
            {
                if (request.Params?.Name is not { } name || !taskTools.Contains(name))
                {
                    return await next(request, cancellationToken).ConfigureAwait(false);
                }

                if (captureContext is not null && captureContext(request) is { } captured)
                {
                    request.Items[PinnedItemKey] = captured;
                }

                var result = await next(request, cancellationToken).ConfigureAwait(false);
                if (result.IsAlternate && result.Alternate is CreateTaskResult created)
                {
                    owners.Register(created.TaskId, callerOf(request));
                }

                return result;
            });
#pragma warning restore MCPEXP002
        });

        builder.WithTasks(store, tasks => tasks.ExecutionModeSelector =
            request => request.Params?.Name is { } name && taskTools.Contains(name) ? McpTaskExecutionMode.Optional : McpTaskExecutionMode.Synchronous);

        builder.Services.Configure<McpServerOptions>(options =>
            options.Filters.Request.CallToolFilters.Add(next => async (request, cancellationToken) =>
            {
                if (request.Params?.Name is not { } name || !taskTools.Contains(name))
                {
                    return await next(request, cancellationToken).ConfigureAwait(false);
                }

                var stopping = request.Services?.GetService<IHostApplicationLifetime>()?.ApplicationStopping ?? CancellationToken.None;
                using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, stopping);
                using var pin = request.Items.TryGetValue(PinnedItemKey, out var captured) && captured is not null
                    ? pinContext?.Invoke(request, captured)
                    : null;
                return await next(request, linked.Token).ConfigureAwait(false);
            }));

        return builder;
    }
}
