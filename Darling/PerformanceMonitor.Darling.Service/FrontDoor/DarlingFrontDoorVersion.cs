/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Http;

namespace PerformanceMonitor.Darling.Service.FrontDoor;

/// <summary>
/// #9431: which build is serving, and how many of its stores the front door can use right now. It carries the build line, the
/// commit, the process start and the store counts, and nothing else (no store name, address, token or error text), because it
/// is read with no sign-in.
///
/// <para>It is served by <c>GET /version</c> on the web listener, answered ahead of the sign-in gate (after the Host guard and
/// the network test), and by the health port's <c>/readyz</c> when that port is on. A probe must read the body (JSON with a
/// <c>build</c> key): the web listener answers 200 with the sign-in page for any other path.</para>
///
/// <para>A store counts as up when its last refresh succeeded, so a request here sends nothing to any store.</para>
/// </summary>
internal static class DarlingFrontDoorVersion
{
    /// <summary>The web listener's path.</summary>
    internal const string RoutePath = "/version";

    /// <summary>When this process started, read once.</summary>
    internal static readonly DateTimeOffset ProcessStartUtc = ReadProcessStart();

    private static DateTimeOffset ReadProcessStart()
    {
        using var process = Process.GetCurrentProcess();
        return new DateTimeOffset(process.StartTime.ToUniversalTime(), TimeSpan.Zero);
    }

    /// <summary>The object both places serve.</summary>
    internal static JsonObject Describe(IReadOnlyList<FrontDoorStoreState> stores, DateTimeOffset startedUtc)
    {
        var up = 0;
        foreach (var state in stores)
        {
            if (state.Health == FrontDoorStoreHealth.Ok)
            {
                up++;
            }
        }

        return new JsonObject
        {
            ["build"] = DarlingCliCommands.BuildText(),
            ["commit"] = DarlingCliCommands.CommitText(),
            ["started_utc"] = startedUtc.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture),
            ["upstreams_total"] = stores.Count,
            ["upstreams_up"] = up,
        };
    }

    /// <summary>Whether this request is <c>GET /version</c>. Any other method or path goes on down the pipeline.</summary>
    internal static bool IsVersionRequest(HttpRequest request)
        => HttpMethods.IsGet(request.Method) && request.Path.Equals(RoutePath, StringComparison.OrdinalIgnoreCase);

    internal static Task WriteAsync(HttpContext context, IReadOnlyList<FrontDoorStoreState> stores, DateTimeOffset startedUtc)
    {
        context.Response.StatusCode = StatusCodes.Status200OK;
        context.Response.ContentType = "application/json; charset=utf-8";
        context.Response.Headers.CacheControl = "no-store";
        return context.Response.WriteAsync(Describe(stores, startedUtc).ToJsonString(), context.RequestAborted);
    }
}
