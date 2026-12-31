/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitorLite.Models;

namespace PerformanceMonitorLite.Services;

public partial class RemoteCollectorService
{
    /// <summary>
    /// The part of a pass over one server that runs whether or not any collector is due: this install's own Extended Events
    /// sessions follow the server's definition and its collectors' settings.
    /// </summary>
    internal async Task ReconcileOwnXeSessionsAsync(ServerConnection server, CancellationToken cancellationToken = default)
    {
        await ReconcileLongQueryCompletionsXeSessionAsync(server, cancellationToken);
    }
}
