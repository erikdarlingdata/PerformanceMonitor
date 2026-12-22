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
/// <para>A seed step is done once its load works, row or no row; until then the check skips the sweep, so an unreadable
/// store is not taken as empty (which would resend a page). A store that stays unreadable would hold it forever, so after
/// <see cref="MaxFailedLoads"/> consecutive failures for one key and step it seeds as empty (at worst one duplicate page)
/// and the step stays done for the life of the process.</para>
/// <para>One cap per host, a count per key and step and no clock. The one failure it swallows is counted in
/// <c>alert_read_health</c> when the caller gives a read name; rethrown ones are counted by the caller.</para>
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
    /// Counts one failed load. Returns true on the <see cref="MaxFailedLoads"/>th in a row, logging once: the caller then
    /// marks the step done with an empty seed.
    /// </summary>
    /// <param name="logger">Where the warning goes; null logs nothing.</param>
    /// <param name="store">The state store the read went to, named in the warning.</param>
    /// <param name="key">The server key.</param>
    /// <param name="step">The seed step, named in the warning.</param>
    /// <param name="error">The exception of the load that just failed.</param>
    /// <param name="readName">The <c>alert_read_health</c> name counted at the cap; null counts nothing.</param>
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
    /// Runs a seed load for a caller whose own catch takes failures. Rethrows until the <see cref="MaxFailedLoads"/>th in a
    /// row, which is counted and swallowed, returning <c>default</c> (so <typeparamref name="T"/> is nullable).
    /// Cancellation always propagates.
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
