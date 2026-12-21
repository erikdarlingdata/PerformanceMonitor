/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #4957: runs one rollup-coverage probe in the background shortly after a process opens its store, so the first reader finds every
/// rollup's floor measured. On a store with a long Query Store history a cold
/// <see cref="TimescaleSupport.DetectRollupCoverageAsync(NpgsqlDataSource, RollupAvailability, CancellationToken)"/> takes about ten
/// seconds (each rollup's <c>min(bucket)</c> decompresses and sorts its oldest compressed chunk). The floors are cached per store
/// (see <see cref="TimescaleSupport"/>), so one probe covers every data source the process opens on it.
///
/// <para>It makes the two calls both production callers make, <see cref="TimescaleSupport.DetectRollupsAsync"/> then
/// <c>DetectRollupCoverageAsync</c>. It avoids the service's and the Viewer's cached availability answer, because a failed probe
/// there is cached as "no rollups" for five minutes and a failed warm must change nothing else.</para>
///
/// <para>The delay follows <see cref="QueryStoreIntervalWideBrinIndex.RunDelayedAsync"/>: wait, one attempt on the process's own data
/// source, never throw. It is shorter because the probe is read-only and bounded, and a first call arriving earlier measures inline.</para>
/// </summary>
public static class RollupCoverageWarmup
{
    /// <summary>How long the service waits after start before warming the rollup floors: past the start-up
    /// collection burst, early enough that the first call from an agent or the web UI usually finds them measured.</summary>
    public static readonly TimeSpan ServiceStartDelay = TimeSpan.FromSeconds(30);

    /// <summary>How long the Viewer waits after opening its store before warming the rollup floors: enough for its
    /// open-time reachability, schema and seat reads to clear the pool, short enough to beat the first tab load.</summary>
    public static readonly TimeSpan ViewerStartDelay = TimeSpan.FromSeconds(3);

    /// <summary>
    /// Waits <paramref name="delay"/>, then probes the store's rollup coverage once, and never throws. A cancel and any failure alike
    /// log once at Debug and change nothing else. A null <paramref name="logger"/> logs nothing (the Viewer has no
    /// <see cref="ILogger"/> and no Debug level).
    /// </summary>
    public static async Task RunDelayedAsync(
        NpgsqlDataSource postgres, ILogger? logger, TimeSpan delay, CancellationToken cancellationToken)
    {
        /* #5808: the store's floor measures log through the caller's logger, registered BEFORE the delay so a caller
           that reaches the store during it (and starts the store's first measures) is logged too. */
        TimescaleSupport.UseRollupFloorLogger(postgres, logger);

        try
        {
            if (delay > TimeSpan.Zero)
            {
                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
            }

            var rollups = await TimescaleSupport.DetectRollupsAsync(postgres, cancellationToken).ConfigureAwait(false);
            await TimescaleSupport.DetectRollupCoverageAsync(postgres, rollups, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger?.LogDebug(
                "Rollup coverage warm-up did not complete, so the first caller measures the floors itself: {ExceptionType}: {Message}",
                ex.GetType().Name, ex.Message);
        }
    }
}
