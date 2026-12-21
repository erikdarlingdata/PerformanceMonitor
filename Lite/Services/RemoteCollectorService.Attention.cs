/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Models;

namespace PerformanceMonitorLite.Services;

public partial class RemoteCollectorService
{
    /// <summary>
    /// Collects client attentions (#5640) via the shared <see cref="AttentionCollector"/> definition, the same cross-SKU parity
    /// contract as <see cref="CollectBlockedProcessReportsAsync"/>. A missing session is not tolerated as zero rows:
    /// <see cref="ReadXeSessionAsync"/> turns the definition's "XE session ... is not running" into
    /// <see cref="XeSessionEnsureException"/>, so the run never records a SUCCESS over a source it could not read.
    /// </summary>
    private async Task<int> CollectAttentionAsync(ServerConnection server, CancellationToken cancellationToken)
    {
        var rows = await ReadXeSessionAsync(
            "attention",
            () => RunCollectorDefinitionAsync(AttentionCollector.Instance, server, cancellationToken));

        /* #7639: some databases were refused their session while others were ensured: the run's note says which and why. */
        ApplyXeEnsurePartialNote(server, XeSessionEnsureWarnedKey(server, AttentionXeSessionName));
        return rows;
    }
}
