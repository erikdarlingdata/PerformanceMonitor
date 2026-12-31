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
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Keeps a task's caller the caller who made it (#9563). A task runs after its HTTP request ended and the request's <c>HttpContext</c>
/// is recycled. Darling reads the caller's token, data detail level and front door header through <see cref="IHttpContextAccessor"/>,
/// so a task with no context would be served at the service's level: a metadata-only token would read a full-detail result.
/// </summary>
internal static class DarlingMcpTaskContext
{
    /// <summary>
    /// The tools served as tasks (#9563): the three that run long. <c>wait_for_investigation_requests</c> is a long poll, not one piece of work, so it is not here.
    /// </summary>
    internal static readonly IReadOnlySet<string> TaskTools = new HashSet<string>(StringComparer.Ordinal)
    {
        "analyze_server",
        "compare_analysis",
        "analyze_procedure_plan",
    };

    /// <summary>The caller a task belongs to: the named token that made the call (names are unique among served tokens), or one shared
    /// identity for the legacy token and for a host serving no token, each with the data detail level the request is served at.
    /// The level is part of the key because a front door narrows it per request (<see cref="DarlingMcpTokenSet.DataDetailHeader"/>), and a
    /// task made at full detail must not be read back at metadata only (#9563). A request at another level reads the id as unknown.</summary>
    internal static string CallerOf(MessageContext context)
    {
        var level = context.Services?.GetService<McpDataDetailSetting>()?.Mode;
        return (DarlingMcpTokenSet.CallerOf(context.Services?.GetService<IHttpContextAccessor>()) is { Name: { Length: > 0 } name }
            ? "named:" + name
            : "unnamed") + "@" + (level is { } l ? McpDataDetailModes.Word(l) : "unset");
    }

    /// <summary>What <see cref="Capture"/> takes from a request: the copied context, and the request's own services, which tell a call inside its request from a task.</summary>
    private sealed record CapturedRequest(HttpContext Snapshot, IServiceProvider? Services);

    /// <summary>A copy of what the request holds that a tool call reads: the caller the bearer gate stored, the headers and the path. Taken
    /// in the request, because the live context is recycled when it ends.</summary>
    internal static object? Capture(RequestContext<CallToolRequestParams> request)
    {
        var live = request.Services?.GetService<IHttpContextAccessor>()?.HttpContext;
        if (live is null)
        {
            return null;
        }

        var copy = new DefaultHttpContext();
        foreach (var item in live.Items)
        {
            copy.Items[item.Key] = item.Value;
        }

        foreach (var header in live.Request.Headers)
        {
            copy.Request.Headers[header.Key] = header.Value;
        }

        copy.Request.Path = live.Request.Path;
        copy.Request.Method = live.Request.Method;
        copy.Request.Scheme = live.Request.Scheme;
        copy.Request.Host = live.Request.Host;
        copy.Connection.RemoteIpAddress = live.Connection.RemoteIpAddress;
        copy.User = live.User;
        return new CapturedRequest(copy, live.RequestServices);
    }

    /// <summary>Makes the copy the context a service resolved under <paramref name="request"/> sees, until the result is disposed. A call that is
    /// still inside its own live request (a synchronous call) keeps the live one.</summary>
    internal static IDisposable? Pin(RequestContext<CallToolRequestParams> request, object captured)
    {
        if (captured is not CapturedRequest taken || request.Services?.GetService<IHttpContextAccessor>() is not PinnableHttpContextAccessor)
        {
            return null;
        }

        /* A task's services are a scope of their own. When the request's services ARE the call's, the call is synchronous and keeps the live
           context. Never read the live context here: its request can end at any moment, and a cleared context throws (#13300). */
        if (ReferenceEquals(taken.Services, request.Services))
        {
            return null;
        }

        return PinnableHttpContextAccessor.Pin(taken.Snapshot);
    }

    /// <summary>
    /// The host's one <see cref="IHttpContextAccessor"/>: the framework's, plus a context pinned for the async flow of a running task.
    /// Outside a task nothing is pinned and this reads exactly as the framework's does.
    /// </summary>
    internal sealed class PinnableHttpContextAccessor : IHttpContextAccessor
    {
        private static readonly AsyncLocal<HttpContext?> s_pinned = new();
        private readonly HttpContextAccessor _inner = new();

        public HttpContext? HttpContext
        {
            get => s_pinned.Value ?? _inner.HttpContext;
            set => _inner.HttpContext = value;
        }

        internal static IDisposable Pin(HttpContext snapshot)
        {
            var previous = s_pinned.Value;
            s_pinned.Value = snapshot;
            return new Unpin(previous);
        }

        private sealed class Unpin(HttpContext? previous) : IDisposable
        {
            public void Dispose() => s_pinned.Value = previous;
        }
    }
}
