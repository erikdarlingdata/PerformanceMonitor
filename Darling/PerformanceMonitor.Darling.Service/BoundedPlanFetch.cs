/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #9535: the bounds on a deferred plan fetch (query_stats and procedure_stats). <c>sys.dm_exec_text_query_plan</c>
/// waits on the schema lock of an object its plan references, so one plan behind a schema modification lock holds a
/// whole fetch command until the command timeout.
///
/// <para>Keys go out in chunks of <see cref="ChunkKeys"/> under <see cref="LockTimeoutMilliseconds"/>. A chunk that ends
/// in a timeout is retried one key at a time and a key that fails alone is skipped. Skipped keys and keys the budget did
/// not reach are not cached.</para>
///
/// <para>A skipped key goes to the back of every later run (<see cref="PlanFetchLaterKeys{TId}"/>), asked alone after every
/// other key while budget remains, so a slow render never holds up the keys in front of it.</para>
/// </summary>
internal static class BoundedPlanFetch
{
    /// <summary>
    /// The most keys in one fetch command. A waiting plan costs its chunk one lock timeout and then at most this many
    /// single-key commands, which must fit the budget.
    /// </summary>
    internal const int ChunkKeys = 20;

    /// <summary>How long one fetch command waits on a lock before the engine raises error 1222.</summary>
    internal const int LockTimeoutMilliseconds = 1000;

    /// <summary>
    /// The command timeout of one fetch command. Above the lock timeout so error 1222 comes first, and well under
    /// <see cref="Budget"/> so a timed-out chunk leaves room for its single-key asks.
    /// </summary>
    internal const int CommandTimeoutSeconds = 2;

    /// <summary>The wall clock the fetch phase may spend before it stops asking for more keys.</summary>
    internal static readonly TimeSpan Budget = TimeSpan.FromSeconds(5);

    /// <summary>Sets the session's lock timeout for the fetch commands that follow on the connection.</summary>
    internal static readonly CollectorQuery SetLockTimeout =
        new("SET LOCK_TIMEOUT " + LockTimeoutMilliseconds.ToString(CultureInfo.InvariantCulture) + ";");

    /// <summary>Puts the session's lock timeout back to the engine default (wait without limit) after the phase.</summary>
    internal static readonly CollectorQuery RestoreLockTimeout = new("SET LOCK_TIMEOUT -1;");

    /// <summary>What one bounded phase did, in keys.</summary>
    internal sealed class Outcome
    {
        /// <summary>Keys a fetch command answered for (with a plan or without one).</summary>
        internal int Answered { get; set; }

        /// <summary>Keys whose single-key command ended in a lock timeout or a command timeout. They go last next run.</summary>
        internal int Skipped { get; set; }

        /// <summary>Keys the phase did not ask for because the budget was spent.</summary>
        internal int NotAttempted { get; set; }

        /// <summary>Chunks of which at least one key was asked again on its own (a single-key command was sent).</summary>
        internal int ChunkRetries { get; set; }
    }

    /// <summary>
    /// Fetches <paramref name="keys"/> in chunks and hands each answer to <paramref name="apply"/> under the key's position
    /// in <paramref name="keys"/>. <paramref name="fetch"/> answers by position in the list it is given.
    /// <paramref name="isBoundedFault"/> says which exceptions are a lock or command timeout. Any other exception, or any
    /// once <paramref name="cancellationToken"/> is cancelled, propagates with the answers applied so far kept.
    /// <paramref name="elapsed"/> is the phase's clock. With a <paramref name="stallWatch"/>, every fetch command runs under
    /// it, so a stalled command is sampled once.
    ///
    /// <para>Keys in <paramref name="later"/> (identified by <paramref name="identify"/>) are not chunked: each is asked
    /// alone after every other key, while budget remains. A key that fails alone is added to it, and a key a command
    /// answers is dropped from it.</para>
    /// </summary>
    internal static async Task<Outcome> RunAsync<TKey, TResult, TId>(
        IReadOnlyList<TKey> keys,
        Func<IReadOnlyList<TKey>, CancellationToken, Task<Dictionary<int, TResult>>> fetch,
        Action<int, TResult> apply,
        Func<Exception, bool> isBoundedFault,
        TimeSpan budget,
        Func<TimeSpan> elapsed,
        PlanFetchLaterKeys<TId> later,
        Func<TKey, TId> identify,
        CancellationToken cancellationToken,
        PlanFetchStallWatch? stallWatch = null)
        where TId : notnull
    {
        ArgumentNullException.ThrowIfNull(keys);
        ArgumentNullException.ThrowIfNull(fetch);
        ArgumentNullException.ThrowIfNull(apply);
        ArgumentNullException.ThrowIfNull(isBoundedFault);
        ArgumentNullException.ThrowIfNull(elapsed);
        ArgumentNullException.ThrowIfNull(later);
        ArgumentNullException.ThrowIfNull(identify);

        var outcome = new Outcome();

        Task<Dictionary<int, TResult>> Ask(List<TKey> slice) =>
            stallWatch is null
                ? fetch(slice, cancellationToken)
                : stallWatch.WatchAsync(
                    () => fetch(slice, cancellationToken),
                    () => new StallProbeObservation((long)elapsed().TotalMilliseconds, outcome.Answered, -1, -1),
                    cancellationToken);

        /* The asking order: the keys no run has skipped first, in list order, then the skipped ones. A position in this
           order maps back to the key's position in keys, which is what the caller's apply is given. */
        var order = new List<int>(keys.Count);
        var back = new List<int>();
        for (var index = 0; index < keys.Count; index++)
        {
            (later.Contains(identify(keys[index])) ? back : order).Add(index);
        }

        var front = order.Count;
        order.AddRange(back);

        void Apply(Dictionary<int, TResult> answers, int offset)
        {
            foreach (var (ord, answer) in answers)
            {
                var position = order[offset + ord];
                apply(position, answer);
                later.Forget(identify(keys[position]));
                outcome.Answered++;
            }
        }

        for (var offset = 0; offset < front; offset += ChunkKeys)
        {
            if (elapsed() >= budget)
            {
                outcome.NotAttempted += keys.Count - offset;
                return outcome;
            }

            var count = Math.Min(ChunkKeys, front - offset);
            Dictionary<int, TResult>? answers = null;
            try
            {
                answers = await Ask(Slice(keys, order, offset, count));
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested && isBoundedFault(ex))
            {
                /* The chunk is asked again below, one key at a time. */
            }

            if (answers is not null)
            {
                Apply(answers, offset);
                continue;
            }

            if (count == 1)
            {
                /* A chunk of one key is already the single-key command. */
                outcome.Skipped++;
                later.Remember(identify(keys[order[offset]]));
                continue;
            }

            var retried = false;
            for (var index = offset; index < offset + count; index++)
            {
                if (elapsed() >= budget)
                {
                    outcome.NotAttempted += keys.Count - index;
                    return outcome;
                }

                if (!retried)
                {
                    retried = true;
                    outcome.ChunkRetries++;
                }

                try
                {
                    Apply(await Ask(Slice(keys, order, index, 1)), index);
                }
                catch (Exception ex) when (!cancellationToken.IsCancellationRequested && isBoundedFault(ex))
                {
                    outcome.Skipped++;
                    later.Remember(identify(keys[order[index]]));
                }
            }
        }

        /* The keys an earlier run skipped, last and alone: one that waits again costs one lock timeout or command
           timeout, and only out of the budget the other keys left. */
        for (var index = front; index < order.Count; index++)
        {
            if (elapsed() >= budget)
            {
                outcome.NotAttempted += order.Count - index;
                return outcome;
            }

            try
            {
                Apply(await Ask(Slice(keys, order, index, 1)), index);
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested && isBoundedFault(ex))
            {
                outcome.Skipped++;
                later.Remember(identify(keys[order[index]]));
            }
        }

        return outcome;
    }

    private static List<TKey> Slice<TKey>(IReadOnlyList<TKey> keys, List<int> order, int offset, int count)
    {
        var slice = new List<TKey>(count);
        for (var index = offset; index < offset + count; index++)
        {
            slice.Add(keys[order[index]]);
        }

        return slice;
    }
}
