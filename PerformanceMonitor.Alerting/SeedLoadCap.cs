/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// Bounds how long a failing restart-seed read can hold an alert family back (#7295).
/// <para>A seed step is done only once its load worked, a row or no row. A failed load leaves the step open and the
/// dependent check skips the sweep, so a briefly unreadable store is not mistaken for an empty one (which would
/// restart the watermark at 0 and resend a page that already went out). A store that STAYS unreadable while the
/// collected data is readable (a revoked grant, a missing Lite table) would hold the check back indefinitely, so
/// the cap is <see cref="MaxFailedLoads"/> failed loads in a row for one server key and step. The load that reaches
/// it seeds the step as if no row had been found: at worst one duplicate page. Once seeded the step is done for
/// the life of the process. A success also ends the step, so the counted failures are always consecutive.</para>
/// <para>One cap per host (the engine and the worker each hold one). It holds a count per key and step and no
/// clock, so engine tests that drive sweeps, not time, behave as a live worker does.</para>
/// <para>A rethrown failure is counted in <c>alert_read_health</c> by the caller's catch, and the engine counts
/// every failed seed read in <c>SeedStepAsync</c>. The one failure the cap swallows is counted here, when the caller
/// hands in the read name.</para>
/// </summary>
public sealed class SeedLoadCap
{
    private readonly AlertReadFailureCounter? _readFailures;

    /// <param name="readFailures">Where the swallowed failure is counted when a caller passes a read name; null counts nothing.</param>
    public SeedLoadCap(AlertReadFailureCounter? readFailures = null)
    {
        _readFailures = readFailures;
    }

    /// <summary>
    /// Failed loads in a row, for one key and step, after which the step seeds empty. Three tells a fault specific
    /// to the state table (every sweep fails) from a blip (a dropped connection, a statement cancelled for a lock).
    /// At the 30-second Darling sweep the wait is about a minute, against hours without the cap. A duplicate page is
    /// the safe side and silence is not.
    /// </summary>
    public const int MaxFailedLoads = 3;

    private readonly ConcurrentDictionary<(string Key, string Step), int> _failedLoads = new();

    /// <summary>
    /// Counts one failed load for <paramref name="key"/> and <paramref name="step"/>. Returns true when it is the
    /// <see cref="MaxFailedLoads"/>th in a row: the caller then marks the step done and carries on with an empty seed.
    /// Logs one warning when it returns true, which happens once per key and step.
    /// </summary>
    /// <param name="logger">Where the warning goes; null logs nothing.</param>
    /// <param name="store">The state store the read went to, named in the warning.</param>
    /// <param name="key">The server key.</param>
    /// <param name="step">The seed step, named in the warning.</param>
    /// <param name="error">The exception of the load that just failed.</param>
    /// <param name="readName">The name this failure is counted under in <c>alert_read_health</c> when it reaches the cap.
    /// Null counts nothing, for a caller that counts every failure itself.</param>
    /// <param name="elapsedMilliseconds">How long the failed load ran, for that count.</param>
    public bool RecordFailedLoad(
        ILogger? logger, string store, string key, string step, Exception error, string? readName = null, long elapsedMilliseconds = 0)
    {
        var failed = _failedLoads.AddOrUpdate((key, step), 1, static (_, count) => count + 1);
        if (failed < MaxFailedLoads)
        {
            return false;
        }

        if (failed > MaxFailedLoads)
        {
            return true;
        }

        logger?.LogWarning(
            "The {Step} for {ServerKey} could not be read from {Store} on {Failed} sweeps in a row, so it is seeded empty now and the alert it holds back resumes. " +
            "A page that went out before the restart may be sent once more. Last error: {Message}",
            step, key, store, failed, error.Message);
        if (readName is not null)
        {
            _readFailures?.RecordReadFailure(key, readName, elapsedMilliseconds);
        }

        return true;
    }

    /// <summary>
    /// Runs a seed load for a caller that lets a failure propagate to its own catch (the worker's PostgreSQL passes).
    /// A failed load rethrows until it is the <see cref="MaxFailedLoads"/>th in a row: that one is counted under
    /// <paramref name="readName"/> and swallowed, and the answer is <c>default</c>, so <typeparamref name="T"/> is a
    /// nullable value type. Cancellation always propagates.
    /// </summary>
    /// <param name="load">The load.</param>
    /// <param name="logger">Where the warning goes.</param>
    /// <param name="store">The state store the read goes to, named in the warning.</param>
    /// <param name="key">The server key.</param>
    /// <param name="step">The seed step.</param>
    /// <param name="readName">The name the swallowed failure is counted under in <c>alert_read_health</c>.</param>
    public async Task<T> LoadOrSeedEmptyAsync<T>(
        Func<Task<T>> load, ILogger? logger, string store, string key, string step, string readName)
    {
        var clock = Stopwatch.StartNew();
        try
        {
            return await load();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            if (!RecordFailedLoad(logger, store, key, step, ex, readName, clock.ElapsedMilliseconds))
            {
                throw;
            }

            return default!;
        }
    }
}
