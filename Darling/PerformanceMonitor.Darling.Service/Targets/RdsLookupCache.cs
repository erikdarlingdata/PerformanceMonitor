/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// The AWS answers the four RDS readers of one runner share for a short time (#9522): a cluster's writer, an instance's log
/// file listing, one log file portion, and an instance's <c>DbiResourceId</c>. The collectors of one cycle ask the same
/// questions of the same instance seconds apart, so the first asks and the others read its answer.
///
/// <para>A portion is kept under the file, marker and line count the request carried. A reader whose own position is that
/// marker gets the kept answer, and a reader at any other position asks AWS. Each <see cref="RdsLogSource"/> keeps its own
/// position and moves it only after its own rows are stored, so no reader consumes a window for another.</para>
///
/// <para>A writer is kept for <see cref="WriterLifetime"/> and dropped at once when a call addressed to it fails
/// (<see cref="ForgetWriter"/>). The lifetime is short because a failover can leave the old writer up as a reader, where
/// every call still succeeds and nothing fails to say the writer moved.</para>
///
/// <para>An entry holds the call in flight, so readers that ask together wait on one AWS call. A call that fails or is
/// cancelled is not kept, and a waiting reader makes its own call. Answers are keyed by AWS role, region and id, so a
/// server never gets an answer fetched under another role.</para>
/// </summary>
public sealed class RdsLookupCache
{
    /// <summary>
    /// How long a resolved writer, a log file listing and a log file portion are kept. Long enough for the collectors of one
    /// cycle to share them, and half the shortest collector interval (one minute), so a reader's next run never gets the
    /// answer its own last run fetched, where the file has grown. A failover no call fails on is followed within it.
    /// </summary>
    public static readonly TimeSpan WriterLifetime = TimeSpan.FromSeconds(30);

    /// <summary>The same lifetime, for a listing: a rotation is seen by the next cycle.</summary>
    public static readonly TimeSpan ListingLifetime = WriterLifetime;

    /// <summary>
    /// The same lifetime, for a downloaded portion. One reader makes at most <see cref="RdsLogSource.MaxPassesPerCycle"/>
    /// reads of a file per cycle and AWS returns at most 1 MB a read, which bounds the text held.
    /// </summary>
    public static readonly TimeSpan PortionLifetime = WriterLifetime;

    /// <summary>
    /// How long an instance's <c>DbiResourceId</c> is kept. AWS never changes it, except for an instance deleted and created
    /// again under the same identifier, which an hour bounds when no call fails first.
    /// </summary>
    public static readonly TimeSpan ResourceIdLifetime = TimeSpan.FromHours(1);

    private enum Slot
    {
        Writer,
        Listing,
        Portion,
        ResourceId,
    }

    private readonly record struct Key(Slot Slot, AwsRoleKey? Role, string Region, string Id);

    private sealed record Entry(Task Call, DateTime ExpiresUtc);

    private readonly object _lock = new();

    private readonly Dictionary<Key, Entry> _entries = new();

    private readonly Func<DateTime> _clock;

    private readonly Func<TimeSpan, Task> _wait;

    /// <param name="clock">The time an answer's lifetime is measured on. Null is the wall clock.</param>
    /// <param name="wait">How the cache waits out a lifetime before it drops what has ended. Null is
    /// <see cref="Task.Delay(TimeSpan)"/>. A test passes its own so the drop happens when the test says.</param>
    public RdsLookupCache(Func<DateTime>? clock = null, Func<TimeSpan, Task>? wait = null)
    {
        _clock = clock ?? (() => DateTime.UtcNow);
        _wait = wait ?? Task.Delay;
    }

    /// <summary>How many answers are held, ended or not.</summary>
    internal int HeldCount
    {
        get
        {
            lock (_lock)
            {
                return _entries.Count;
            }
        }
    }

    /// <summary>The writer of <paramref name="clusterId"/>, from <paramref name="resolve"/> when none is held.</summary>
    public Task<string> WriterAsync(
        AwsRoleKey? role, string region, string clusterId, Func<Task<string>> resolve, CancellationToken cancellationToken)
        => GetAsync(new Key(Slot.Writer, role, region, clusterId), WriterLifetime, resolve, cancellationToken);

    /// <summary>The <c>DbiResourceId</c> of <paramref name="instanceId"/>, from <paramref name="resolve"/> when none is held.</summary>
    public Task<string> ResourceIdAsync(
        AwsRoleKey? role, string region, string instanceId, Func<Task<string>> resolve, CancellationToken cancellationToken)
        => GetAsync(new Key(Slot.ResourceId, role, region, instanceId), ResourceIdLifetime, resolve, cancellationToken);

    /// <summary>The whole log file listing of <paramref name="instanceId"/>, from <paramref name="list"/> when none is held.</summary>
    public Task<T> ListingAsync<T>(
        AwsRoleKey? role, string region, string instanceId, Func<Task<T>> list, CancellationToken cancellationToken)
        => GetAsync(new Key(Slot.Listing, role, region, instanceId), ListingLifetime, list, cancellationToken);

    /// <summary>
    /// One portion of <paramref name="fileName"/> on <paramref name="instanceId"/>. <paramref name="request"/> is the marker
    /// and line count asked for: a held portion answers only the request that fetched it, and any other request calls
    /// <paramref name="download"/> and is held beside it. A second reader that starts where the first started follows every
    /// read the first made.
    /// </summary>
    public Task<T> PortionAsync<T>(
        AwsRoleKey? role, string region, string instanceId, string fileName, string request, Func<Task<T>> download,
        CancellationToken cancellationToken)
        => GetAsync(
            new Key(Slot.Portion, role, region, instanceId + "|" + fileName + "|" + request), PortionLifetime, download,
            cancellationToken);

    /// <summary>Drops the writer held for <paramref name="clusterId"/>: a call addressed to it failed.</summary>
    public void ForgetWriter(AwsRoleKey? role, string region, string clusterId)
    {
        lock (_lock)
        {
            _entries.Remove(new Key(Slot.Writer, role, region, clusterId));
        }
    }

    /// <summary>
    /// Drops the resource id held for <paramref name="instanceId"/> and nothing else (#11768). Performance Insights answered
    /// that it is off, which says nothing about the listing or portions the log readers share. The next run asks
    /// <c>DescribeDBInstances</c> again.
    /// </summary>
    public void ForgetResourceId(AwsRoleKey? role, string region, string instanceId)
    {
        lock (_lock)
        {
            _entries.Remove(new Key(Slot.ResourceId, role, region, instanceId));
        }
    }

    /// <summary>
    /// Drops everything held for <paramref name="instanceId"/> (its listing, its portions and its resource id): a
    /// call addressed to it failed, so the next run asks AWS again.
    /// </summary>
    public void ForgetInstance(AwsRoleKey? role, string region, string instanceId)
    {
        var portionPrefix = instanceId + "|";

        lock (_lock)
        {
            var stale = _entries.Keys
                .Where(k => k.Role == role
                    && string.Equals(k.Region, region, StringComparison.Ordinal)
                    && k.Slot switch
                    {
                        Slot.Listing or Slot.ResourceId => string.Equals(k.Id, instanceId, StringComparison.Ordinal),
                        Slot.Portion => k.Id.StartsWith(portionPrefix, StringComparison.Ordinal),
                        _ => false,
                    })
                .ToList();

            foreach (var key in stale)
            {
                _entries.Remove(key);
            }
        }
    }

    /// <summary>
    /// Drops the answers whose lifetime has ended, once <paramref name="lifetime"/> has passed. A held portion is up to 1 MB of
    /// log text and the next request that would replace it can be a whole collector interval away. Ended is read from the
    /// cache's clock, so this removes only what no request would be given.
    /// </summary>
    private async Task DropEndedAfterAsync(TimeSpan lifetime)
    {
        await _wait(lifetime).ConfigureAwait(false);

        var now = _clock();

        lock (_lock)
        {
            foreach (var ended in _entries.Where(e => e.Value.ExpiresUtc <= now).Select(e => e.Key).ToList())
            {
                _entries.Remove(ended);
            }
        }
    }

    private async Task<T> GetAsync<T>(
        Key key, TimeSpan lifetime, Func<Task<T>> fetch, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fetch);

        var now = _clock();
        Task<T>? shared = null;
        TaskCompletionSource<T>? mine = null;

        /* Nothing awaits or calls out while the lock is held: a caller that finds no answer leaves a pending task
           in the table and runs its call after the lock is released. */
        lock (_lock)
        {
            if (_entries.TryGetValue(key, out var held)
                && held.ExpiresUtc > now
                && held.Call is Task<T> call
                && !call.IsCanceled)
            {
                shared = call;
            }
            else
            {
                foreach (var expired in _entries.Where(e => e.Value.ExpiresUtc <= now).Select(e => e.Key).ToList())
                {
                    _entries.Remove(expired);
                }

                mine = new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);
                _entries[key] = new Entry(mine.Task, now + lifetime);
            }
        }

        if (mine is not null)
        {
            _ = DropEndedAfterAsync(lifetime);
        }

        if (shared is not null)
        {
            try
            {
                return await shared.WaitAsync(cancellationToken);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                /* The call this one was waiting on failed or was cancelled, and this caller was not. It makes its
                   own call, as a reader with no cache does. */
                return await fetch();
            }
        }

        try
        {
            var value = await fetch();
            mine!.SetResult(value);
            return value;
        }
        catch
        {
            /* A failed call is not an answer. The entry goes, and the waiters see a cancelled task rather than this
               caller's exception, so each makes its own call. */
            lock (_lock)
            {
                if (_entries.TryGetValue(key, out var current) && ReferenceEquals(current.Call, mine!.Task))
                {
                    _entries.Remove(key);
                }
            }

            mine!.TrySetCanceled(CancellationToken.None);
            throw;
        }
    }
}
