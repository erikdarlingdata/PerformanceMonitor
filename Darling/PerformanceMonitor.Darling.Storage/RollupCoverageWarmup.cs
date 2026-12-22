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
/// #4957: probes rollup coverage in the background after a process opens its store, because a cold
/// <see cref="TimescaleSupport.DetectRollupCoverageAsync(NpgsqlDataSource, RollupAvailability, CancellationToken)"/> is slow
/// on long Query Store history. Floors are cached per store, so one probe covers every data source.
/// <para>It calls <see cref="TimescaleSupport.DetectRollupsAsync"/> then <c>DetectRollupCoverageAsync</c>, not the cached availability
/// answer, where a failed probe is cached as "no rollups": a failed warm must change nothing else.</para>
/// <para>Like <see cref="QueryStoreIntervalWideBrinIndex.RunDelayedAsync"/>: wait, one attempt, never throw. An earlier call measures
/// inline.</para>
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
