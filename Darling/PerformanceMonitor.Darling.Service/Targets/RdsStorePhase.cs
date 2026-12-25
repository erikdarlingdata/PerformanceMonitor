/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.Threading.Tasks;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// The time one AWS-API ingest spends in the monitoring store (#9523): position restore, watermark read, COPY and position
/// save, each run through <see cref="TimeAsync(Func{Task})"/>. The sum goes out on <see cref="RdsIngestOutcome.StoreMs"/>.
/// AWS calls are not timed: the runner books <c>storage_duration_ms</c> as this sum and <c>sql_duration_ms</c> as the run
/// less it, so no term is measured twice. One instance serves one ingest call, and the timed calls run sequentially, so it
/// needs no lock.
/// </summary>
public sealed class RdsStorePhase
{
    private readonly Func<long> _timestamp;

    private long _ticks;

    private bool _cut;

    /// <param name="timestamp">The tick source, in <see cref="Stopwatch.Frequency"/> ticks a second. Null is
    /// <see cref="Stopwatch.GetTimestamp"/>. A test passes its own so a duration is a stated number.</param>
    public RdsStorePhase(Func<long>? timestamp = null)
    {
        _timestamp = timestamp ?? Stopwatch.GetTimestamp;
    }

    /// <summary>Milliseconds spent inside the timed store calls so far.</summary>
    public long ElapsedMs => (long)(_ticks * 1000.0 / Stopwatch.Frequency);

    /// <summary>True once the metrics read has gone on from RDS to CloudWatch (#13242).</summary>
    public bool AskedCloudWatch { get; set; }

    /// <summary>True when the store is why a run ran out of time (#13242): a store call was cut off, or the store calls took more than half of the run.</summary>
    public bool HeldTheRun(TimeSpan run) => _cut || ElapsedMs * 2 > run.TotalMilliseconds;

    /// <summary>Runs one store call and adds its duration, whether it returns or throws.</summary>
    public async Task TimeAsync(Func<Task> storeCall)
    {
        ArgumentNullException.ThrowIfNull(storeCall);

        var started = _timestamp();

        try
        {
            await storeCall();
        }
        catch (OperationCanceledException)
        {
            _cut = true;
            throw;
        }
        finally
        {
            _ticks += _timestamp() - started;
        }
    }

    /// <summary>Runs one store call that returns a value and adds its duration, whether it returns or throws.</summary>
    public async Task<T> TimeAsync<T>(Func<Task<T>> storeCall)
    {
        ArgumentNullException.ThrowIfNull(storeCall);

        var started = _timestamp();

        try
        {
            return await storeCall();
        }
        catch (OperationCanceledException)
        {
            _cut = true;
            throw;
        }
        finally
        {
            _ticks += _timestamp() - started;
        }
    }
}
