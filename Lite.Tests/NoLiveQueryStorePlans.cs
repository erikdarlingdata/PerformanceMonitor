/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using PerformanceMonitorLite.Mcp;

namespace Lite.Tests;

/// <summary>
/// #10842: <c>get_query_store_regressions</c> fetches a row's recent plan live from the monitored instance when the store holds no plan
/// text, and every regression row Lite collects has none. A test host has no monitored instance, so no test that reads the tool may
/// open a connection: every live fetch here answers that there is no server. A class whose subject is the live fetch passes its own
/// fetch to <c>McpQueryTools.GetQueryStoreRegressionsAsync</c>.
/// </summary>
internal static class NoLiveQueryStorePlans
{
    [ModuleInitializer]
    internal static void Apply() =>
        McpQueryStoreLivePlans.Override = (_, _, _) =>
            Task.FromException<LiveQueryStorePlans>(new InvalidOperationException("no monitored instance in a test host"));
}
