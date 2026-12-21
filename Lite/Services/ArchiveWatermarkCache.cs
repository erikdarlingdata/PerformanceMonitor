/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// A thread-safe cache of what the <c>v_{table}</c> archive views return for a watermark read. The caller reads the live table every cycle
/// and combines it with the cached archive value (the greater maximum, the lesser minimum), so rows moved into Parquet still count.
/// Parquet files only change when <see cref="Database.DuckDbInitializer"/> rebuilds the views, so without the cache every cycle would
/// scan them.
///
/// <para>Bounded: a key names the read (table, column), never a moving bound, so each entry is overwritten in place. A read that depends
/// on a slowly moving bound (the per-database floored read) carries that bound's bucket as the entry's <c>variant</c>, not in the key.</para>
///
/// <para>Generation rule: each entry stores the <see cref="Database.DuckDbInitializer.ArchiveViewGeneration"/> it was read in and is
/// reused only while it equals the current one. The generation is sampled BEFORE the view is queried, so a rebuild landing mid-read
/// leaves a stale-tagged entry that the next call re-reads. A null value is a valid cached answer. A read that finishes after a newer
/// generation's entry landed never overwrites it.</para>
///
/// <para>Single flight (#5377): concurrent first callers for one key (one generation, one variant) share ONE read, so a cold generation
/// does not start a whole-archive scan per caller. A joiner leaves on its own token without disturbing the read. If the read is
/// abandoned because ITS caller was cancelled, each remaining joiner retries rather than inheriting that cancellation. Any other failure
/// fails every joiner with the same exception and stores nothing. A caller that finds an OLDER generation's read in flight takes the
/// flight over, so a bumped generation costs one read.</para>
///
/// <para>One instance lives on each <c>RemoteCollectorService</c>, which the app creates once.</para>
/// </summary>
internal sealed class ArchiveWatermarkCache
{
    private readonly ConcurrentDictionary<string, (long Generation, long Variant, object? Value)> _entries =
        new(StringComparer.Ordinal);

    private readonly ConcurrentDictionary<string, Flight> _flights = new(StringComparer.Ordinal);

    private sealed class Flight(long generation, long variant)
    {
        public long Generation { get; } = generation;
        public long Variant { get; } = variant;
        public TaskCompletionSource<object?> Done { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    /// <summary>
    /// Returns the cached view result for <paramref name="key"/> when it was read in <paramref name="generation"/> (and with
    /// <paramref name="variant"/>), otherwise runs <paramref name="readView"/> once however many callers ask at once, stores its result and
    /// returns it. An exception from <paramref name="readView"/> propagates and stores nothing. <paramref name="cancellationToken"/> bounds
    /// only this caller's wait for another caller's read, and <paramref name="readView"/> carries whatever token the running caller wants.
    /// </summary>
    internal async Task<object?> GetOrReadAsync(
        string key, long generation, Func<Task<object?>> readView,
        long variant = 0, CancellationToken cancellationToken = default)
    {
        /* #11847: the leader's read answers every joiner, so it never runs inside a refresh pass's scope: a pass superseded while it
           leads must not interrupt a read the others wait on, and a stop that is not a cancellation would fail every joiner. The
           change stays inside this async method. */
        ReadScope.Clear();
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (_entries.TryGetValue(key, out var entry) && entry.Generation == generation && entry.Variant == variant)
                return entry.Value;

            var mine = new Flight(generation, variant);
            var flight = _flights.GetOrAdd(key, mine);
            if (ReferenceEquals(flight, mine))
                return await RunFlightAsync(key, generation, variant, mine, readView);

            if (flight.Generation < generation)
            {
                /* The running read belongs to an OLDER generation (its leader sampled before an archive pass bumped
                   it and may still be queued for a slot). Its answer is useless to this caller, and leaving it
                   registered would send every caller of the new generation to a whole-archive read of its own, the
                   per-database herd back right after each archive pass. Take the flight over: the first caller of
                   the new generation wins the swap and runs one read, the rest join it. The old leader keeps its
                   own joiners and removes only its own flight when it finishes. A lost swap goes round again. */
                if (_flights.TryUpdate(key, mine, flight))
                    return await RunFlightAsync(key, generation, variant, mine, readView);
                continue;
            }

            if (flight.Generation != generation || flight.Variant != variant)
            {
                /* A read for a newer generation or a different bucket is running for this key. It would answer a
                   different question, so this caller reads for itself and shares nothing. */
                var own = await readView();
                Store(key, generation, variant, own);
                return own;
            }

            try
            {
                return await flight.Done.Task.WaitAsync(cancellationToken);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                /* The running caller was cancelled, not this one: go round again and read, or join whoever
                   does. */
            }
        }
    }

    /// <summary>
    /// Whether <paramref name="key"/> holds a value read in <paramref name="generation"/> with <paramref name="variant"/>, so
    /// <see cref="GetOrReadAsync"/> would answer it without a read (#12229).
    /// </summary>
    internal bool IsCurrent(string key, long generation, long variant = 0) =>
        _entries.TryGetValue(key, out var entry) && entry.Generation == generation && entry.Variant == variant;

    private async Task<object?> RunFlightAsync(
        string key, long generation, long variant, Flight flight, Func<Task<object?>> readView)
    {
        try
        {
            var value = await readView();
            Store(key, generation, variant, value);
            _flights.TryRemove(new System.Collections.Generic.KeyValuePair<string, Flight>(key, flight));
            flight.Done.TrySetResult(value);
            return value;
        }
        catch (OperationCanceledException)
        {
            _flights.TryRemove(new System.Collections.Generic.KeyValuePair<string, Flight>(key, flight));
            flight.Done.TrySetCanceled();
            throw;
        }
        catch (Exception ex)
        {
            _flights.TryRemove(new System.Collections.Generic.KeyValuePair<string, Flight>(key, flight));
            flight.Done.TrySetException(ex);
            _ = flight.Done.Task.Exception; // observed here, so a flight nobody joined never reports unobserved
            throw;
        }
    }

    private void Store(string key, long generation, long variant, object? value) =>
        _entries.AddOrUpdate(
            key,
            (generation, variant, value),
            (_, old) => old.Generation > generation ? old : (generation, variant, value));
}
