/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The FILE half of the #3712 route knob for the static MCP tools. Since V137 the store column wins when set, else
/// darling.json's <c>analysis.uncorroboratedRoute</c> (<c>DarlingAlertSettings.ResolveUncorroboratedRoute</c>).
/// <para>The worker and MCP host both publish, as either may load config first, and the file value survives the store swap.
/// Null until then ("no file route") resolves to <c>default</c>.</para>
/// </summary>
internal static class DarlingFileLevelAlertSettings
{
    private static volatile string? s_uncorroboratedRoute;

    /// <summary>The published <c>analysis.uncorroboratedRoute</c> as its wire spelling (<c>page</c> /
    /// <c>digest</c>), or null when nothing has published or the file held a value that parses to neither
    /// — in which case the file half contributes nothing to the resolution, and a NULL store column falls
    /// through to the shipped default under the name <c>default</c> rather than under the file's.</summary>
    internal static string? UncorroboratedRoute => s_uncorroboratedRoute;

    /// <summary>Installs the file's value — <see cref="AnalysisConfig.UncorroboratedRoute"/> alone, never the
    /// store half beside it. The parse is <see cref="FindingRouting.TryParseRoute"/>, the same one the resolver
    /// applies to the file arm, so what this reports is what the gate falls through to.</summary>
    internal static void Publish(AnalysisConfig? analysis)
    {
        var route = FindingRouting.TryParseRoute(analysis?.UncorroboratedRoute);
        s_uncorroboratedRoute = route is { } r ? FindingRouting.RouteText(r) : null;
    }

    /// <summary>Resets the snapshot — for tests, which must not leak one fixture's file value into another.</summary>
    internal static void ResetForTests() => s_uncorroboratedRoute = null;
}
