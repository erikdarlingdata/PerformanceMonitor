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

namespace PerformanceMonitor.Common;

/// <summary>
/// A single-flight, time-boxed memo for one async fetch shared by every caller that races a cold cache (#4477).
/// <para>The fetch starts with <see cref="Task.Run(Func{Task})"/>, never inline under the lock. An inline fetch can
/// finish before <c>_inFlight</c> is assigned, so its <c>finally</c> clears nothing and the finished (possibly
/// faulted) task is then stored until the TTL.</para>
/// <para>The shared fetch runs with <see cref="CancellationToken.None"/>. Only each caller's wait on it is
/// cancellable, so one caller's token cannot cancel the fetch for the others.</para>
/// </summary>
public sealed class SingleFlightTtlCache<T>
{
    private readonly object _gate = new();
    private readonly TimeSpan _ttl;
    private readonly Func<DateTime> _clock;

    private T _value = default!;
    private bool _hasValue;
    private DateTime _valueAtUtc;
    private Task<T>? _inFlight;

    public SingleFlightTtlCache(TimeSpan ttl)
        : this(ttl, static () => DateTime.UtcNow)
    {
    }

    /// <summary>The same cache judging its TTL against <paramref name="clock"/>, a UTC reading. Production builds the
    /// cache with the one-argument constructor and the wall clock; a test hands in a clock it steps across the TTL
    /// instead of waiting the TTL out.</summary>
    public SingleFlightTtlCache(TimeSpan ttl, Func<DateTime> clock)
    {
        ArgumentNullException.ThrowIfNull(clock);
        _ttl = ttl;
        _clock = clock;
    }

    /// <summary>
    /// Returns the cached value inside the TTL, otherwise starts one fetch (or joins the running one).
    /// <paramref name="fetch"/> runs without any caller's token, and <paramref name="cancellationToken"/>
    /// cancels only this caller's wait.
    /// </summary>
    public Task<T> GetOrStartAsync(Func<Task<T>> fetch, CancellationToken cancellationToken = default)
        => GetOrStartAsync(fetch, shouldCache: null, cancellationToken);

    /// <summary>Same as <see cref="GetOrStartAsync(Func{Task{T}}, CancellationToken)"/>, with
    /// <paramref name="shouldCache"/> deciding whether a completed fetch's result is worth caching — the
    /// store-size read uses this to skip caching a null reading (a transient read failure) so the very
    /// next call retries instead of serving null for the rest of the TTL.</summary>
    public Task<T> GetOrStartAsync(Func<Task<T>> fetch, Func<T, bool>? shouldCache, CancellationToken cancellationToken = default)
    {
        Task<T> sharedTask;

        lock (_gate)
        {
            if (_hasValue && _clock() - _valueAtUtc < _ttl)
            {
                return Task.FromResult(_value);
            }

            if (_inFlight is not null)
            {
                sharedTask = _inFlight;
            }
            else
            {
                /* Task.Run, not an inline call: the delegate cannot finish (successfully, by fault, or by a
                   synchronous throw before its first await) before this method has finished assigning
                   _inFlight below — closing defect (a). The delegate's own finally clears _inFlight and
                   writes the cache under _gate, so it can only run AFTER the assignment, never race ahead
                   of it. */
                /* The clear and the cache write run INSIDE the task callers wait on (the lock below cannot be
                   taken until this block has assigned _inFlight), so a caller that sees the fetch fault and
                   calls again at once finds _inFlight already cleared and starts a fresh fetch. A separate
                   ContinueWith could run after the caller's own continuation and hand it the faulted task. */
                Task<T>? started = null;
                started = Task.Run(async () =>
                {
                    var succeeded = false;
                    T result = default!;
                    try
                    {
                        result = await fetch().ConfigureAwait(false);
                        succeeded = true;
                        return result;
                    }
                    finally
                    {
                        lock (_gate)
                        {
                            if (ReferenceEquals(_inFlight, started))
                            {
                                _inFlight = null;
                            }

                            if (succeeded && (shouldCache is null || shouldCache(result)))
                            {
                                _value = result;
                                _hasValue = true;
                                _valueAtUtc = _clock();
                            }
                        }
                    }
                });
                _inFlight = started;
                sharedTask = started;
            }
        }

        /* Defect (b): one caller's own token only cancels ITS wait on the shared task, never the shared
           fetch itself — the other racers still get the result when it lands. */
        return sharedTask.WaitAsync(cancellationToken);
    }
}
