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
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #9374: keeps <c>collect.store_relation_sizes_latest</c> (<see cref="StoreRelationSizesStore"/>) in step with the store, so the Viewer's
/// Store Health tab opens on the last measured sizes. The worker's own <see cref="DarlingStoreTableHealthCache"/> takes the pass (the cache stays the one place a
/// pass happens) and its <see cref="DarlingStoreTableHealthCache.OnSizesMeasured"/> writes it. This loop only asks the cache for a pass when it holds
/// none newer than the cadence (<see cref="DarlingConfig.StoreHealthSizesIntervalMinutes"/>): once soon after the store is ready, then once each cadence.
/// A pass any other read takes through the same cache is written too. Never throws.
/// <para>#10112: the Viewer's first open sizes nothing live when this measurement is under two hours old, so the cadence (60 minutes by default)
/// keeps it so. A check that finds a store retention pass or a store policy job (retention, compression, continuous aggregate refresh) running
/// (<see cref="StoreMaintenanceBusy"/>) takes no pass and looks again a minute later, for at most <see cref="MaxDeferral"/>.</para>
/// </summary>
internal static class StoreRelationSizesWriter
{
    /// <summary>How long after the store is ready the first pass waits, so it does not start with the MCP and web hosts' own first passes.</summary>
    internal static readonly TimeSpan FirstPassDelay = TimeSpan.FromMinutes(2);

    /// <summary>How often the loop asks whether a pass is due. The check is a lock and a clock read, so the cadence is kept to within this.</summary>
    internal static readonly TimeSpan CheckInterval = TimeSpan.FromMinutes(1);

    /// <summary>Wires <paramref name="cache"/> to write each pass it takes to <paramref name="postgres"/>, with the log lines for it.</summary>
    internal static void Attach(DarlingStoreTableHealthCache cache, ILogger logger)
    {
        ArgumentNullException.ThrowIfNull(cache);
        ArgumentNullException.ThrowIfNull(logger);
        cache.OnReadFailed = (part, ex) => logger.LogWarning(
            ex, "Store relation sizes: the read of {Part} failed ({Reason}); the next cadence tries again", part, ex.GetType().Name);
        cache.OnSizesMeasured = async (store, measured, token) =>
        {
            var write = await StoreRelationSizesStore.WriteAsync(store, measured, token).ConfigureAwait(false);
            logger.LogInformation(
                "Store relation sizes: wrote the pass of {Relations} relation(s) measured {MeasuredAtUtc:O} ({Deleted} removed, {Upserted} added or changed)",
                measured.Pass.Oids.Length, measured.MeasuredAtUtc, write.Deleted, write.Upserted);
        };
    }

    /// <summary>#10112: the longest the loop defers a pass for a busy store, counted from the first check that found it busy. After this a pass that is
    /// due is taken anyway, so a long or constant job cannot starve the measurement.</summary>
    internal static readonly TimeSpan MaxDeferral = TimeSpan.FromMinutes(30);

    /// <summary>The cadence loop. Ends at shutdown.</summary>
    internal static async Task RunAsync(
        NpgsqlDataSource postgres, DarlingStoreTableHealthCache cache, Func<TimeSpan> cadence, ILogger logger, CancellationToken stoppingToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(cache);
        ArgumentNullException.ThrowIfNull(cadence);
        ArgumentNullException.ThrowIfNull(logger);
        Attach(cache, logger);
        await RunLoopAsync(
            () => cache.IsSizePassDue(cadence()),
            (token) => cache.RunDueSizePassAsync(postgres, cadence(), token),
            async (token) => StoreMaintenanceBusy.IsBusy || await StoreMaintenanceBusy.PolicyJobRunningAsync(postgres, token).ConfigureAwait(false),
            MaxDeferral, FirstPassDelay, CheckInterval, logger, stoppingToken, TimeProvider.System).ConfigureAwait(false);
    }

    /// <summary>The loop over <paramref name="runDuePass"/> (a test hands in a pass it counts and the delays it needs). One pass at a time: each
    /// is awaited before the next check. #10112: a check that finds <paramref name="busy"/> (a store retention pass or a store policy job is running)
    /// takes no pass and looks again a check later, so the measurement never sizes every relation beside one. A busy streak that has lasted
    /// <paramref name="maxDeferral"/> lets the pass through, and the loop logs that once. A busy check that throws is logged once until it answers
    /// again and counts as not busy, so a store that cannot answer it still gets its measurement. <paramref name="isDue"/> is the in-memory
    /// held-read against cadence comparison: <paramref name="busy"/> (a store round-trip) is asked only on a check where a pass is due, and a
    /// check where none is due ends the busy streak, so the 30-minute cap counts from the first busy check of a due pass. The cap is measured on
    /// <paramref name="time"/> (a test hands in a clock it moves; <see langword="null"/> is the real one), never on a delay of the test's own.</summary>
    internal static async Task RunLoopAsync(
        Func<bool> isDue, Func<CancellationToken, Task<bool>> runDuePass, Func<CancellationToken, Task<bool>> busy, TimeSpan maxDeferral,
        TimeSpan firstPassDelay, TimeSpan checkInterval, ILogger logger, CancellationToken stoppingToken, TimeProvider? time = null)
    {
        time ??= TimeProvider.System;
        try
        {
            await Task.Delay(firstPassDelay, stoppingToken).ConfigureAwait(false);
            long? deferredSince = null;
            var busyCheckFailed = false;
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    if (!isDue())
                    {
                        deferredSince = null;
                        await Task.Delay(checkInterval, stoppingToken).ConfigureAwait(false);
                        continue;
                    }

                    var isBusy = false;
                    try
                    {
                        isBusy = await busy(stoppingToken).ConfigureAwait(false);
                        busyCheckFailed = false;
                    }
#pragma warning disable CA1031 // A busy check that cannot answer must not stop the measurement: the pass goes ahead.
                    catch (Exception ex) when (ex is not OperationCanceledException)
#pragma warning restore CA1031
                    {
                        if (!busyCheckFailed)
                        {
                            logger.LogWarning(
                                ex, "Store relation sizes: the check for a running store job failed ({Reason}); the pass goes ahead without it", ex.GetType().Name);
                        }

                        busyCheckFailed = true;
                    }

                    var runPass = !isBusy;
                    if (isBusy)
                    {
                        deferredSince ??= time.GetTimestamp();
                        runPass = time.GetElapsedTime(deferredSince.Value) >= maxDeferral;
                    }
                    else
                    {
                        deferredSince = null;
                    }

                    var ran = runPass && await runDuePass(stoppingToken).ConfigureAwait(false);
                    if (isBusy && runPass)
                    {
                        /* The streak reached the cap. A pass that was due ran beside the job, once. When none was due the count starts again, so
                           a pass that falls due later still waits up to the cap for the job to end. */
                        if (ran)
                        {
                            logger.LogWarning(
                                "Store relation sizes: the store stayed busy with retention or a policy job for {Minutes:N0} minute(s), so the pass ran beside it",
                                time.GetElapsedTime(deferredSince!.Value).TotalMinutes);
                        }

                        deferredSince = ran ? null : time.GetTimestamp();
                    }
                }
#pragma warning disable CA1031 // A failed pass is logged and tried again a check later: the loop never stops the worker.
                catch (Exception ex) when (ex is not OperationCanceledException)
#pragma warning restore CA1031
                {
                    logger.LogWarning(
                        ex, "Store relation sizes: the size pass failed ({Reason}); the next check tries again", ex.GetType().Name);
                }

                await Task.Delay(checkInterval, stoppingToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            /* Shutdown. */
        }
    }
}
