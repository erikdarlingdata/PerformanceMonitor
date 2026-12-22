/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;

namespace PerformanceMonitor.Common;

/// <summary>
/// The sequencing of one Job History load (#5703), shared by the Darling viewer and Lite. Pure, so tests can drive it.
/// <para>Rows bind with no await after the last supersede check, or a superseded load binds older rows over newer ones
/// (<see cref="BindWhenCurrentAsync{T}"/>).</para>
/// <para>The grid never waits on the choices: it binds first, and <see cref="ApplyWhenCurrentAsync{T}"/> applies them only
/// if the load is still current.</para>
/// </summary>
public static class JobHistoryLoadSteps
{
    /// <summary>
    /// Waits for the load's read, then, if no newer load has claimed the tab, runs <paramref name="bind"/> in the same
    /// synchronous run. Returns false (and does not bind) for a superseded load.
    /// </summary>
    public static async Task<bool> BindWhenCurrentAsync<T>(Task<T> read, Func<bool> superseded, Action<T> bind)
    {
        ArgumentNullException.ThrowIfNull(read);
        ArgumentNullException.ThrowIfNull(superseded);
        ArgumentNullException.ThrowIfNull(bind);

        var rows = await read;
        if (superseded())
        {
            return false;
        }

        bind(rows);
        return true;
    }

    /// <summary>
    /// Waits for the choices read (null when this load did not start one) and applies it only if no newer load has claimed the
    /// tab by then. Call it after the grid has bound and do not await it before the rest of the load. Returns whether
    /// <paramref name="apply"/> ran.
    /// </summary>
    public static async Task<bool> ApplyWhenCurrentAsync<T>(Task<T>? choices, Func<bool> superseded, Action<T> apply)
    {
        ArgumentNullException.ThrowIfNull(superseded);
        ArgumentNullException.ThrowIfNull(apply);

        if (choices is null)
        {
            return false;
        }

        var read = await choices;
        if (superseded())
        {
            return false;
        }

        apply(read);
        return true;
    }
}

/// <summary>
/// Says when a failed choices read is written to the log (#5703): once for a window, not on every refresh, because the tab
/// retries a failed read on every load. A success clears the source, so a failure after it logs again.
/// </summary>
public sealed class ChoicesFailureLogGate<TKey> where TKey : notnull
{
    private readonly Dictionary<string, TKey> _logged = [];

    /// <summary>True the first time <paramref name="source"/> fails for <paramref name="key"/> since it last succeeded.</summary>
    public bool ShouldLog(string source, TKey key)
    {
        lock (_logged)
        {
            if (_logged.TryGetValue(source, out var last) && EqualityComparer<TKey>.Default.Equals(last, key))
            {
                return false;
            }

            _logged[source] = key;
            return true;
        }
    }

    /// <summary>Records that <paramref name="source"/> read successfully, so its next failure is logged.</summary>
    public void Succeeded(string source)
    {
        lock (_logged)
        {
            _logged.Remove(source);
        }
    }
}

/// <summary>
/// The window and server the Job History choices were read for (#5703), so the uncapped fleet DISTINCT runs once per window.
/// A relative preset is identified by its length, since its start slides. A fixed start is identified by that start, plus the
/// end only once the window has ended (a live end changes every load). The server is in the key: the Category read is its.
/// </summary>
/// <param name="StartUtc">The fixed start; null for a relative preset.</param>
/// <param name="Span">A relative preset's length; null otherwise.</param>
/// <param name="FixedEndUtc">The end of a window that has ended; null when live.</param>
/// <param name="ServerId">The picked server, or null at All Servers.</param>
public readonly record struct JobHistoryChoicesKey(DateTime? StartUtc, TimeSpan? Span, DateTime? FixedEndUtc, int? ServerId)
{
    /// <summary>The key for one load's window.</summary>
    /// <param name="startSlides">True when the start moves with now (a relative preset), false when it is fixed.</param>
    /// <param name="startUtc">The window's start for this load.</param>
    /// <param name="endUtc">The window's end for this load (now, for a live window).</param>
    /// <param name="endIsLive">True when the window's end is now.</param>
    /// <param name="serverId">The picked server, or null at All Servers.</param>
    public static JobHistoryChoicesKey For(bool startSlides, DateTime startUtc, DateTime endUtc, bool endIsLive, int? serverId) =>
        startSlides
            ? new JobHistoryChoicesKey(null, endUtc - startUtc, null, serverId)
            : new JobHistoryChoicesKey(startUtc, null, endIsLive ? null : endUtc, serverId);
}

/// <summary>
/// When the Job History choices are read again (#5703): when the window or server changed (a different
/// <see cref="JobHistoryChoicesKey"/>) or after <c>lifetime</c> since the last read that fully succeeded. The clock is passed in.
/// </summary>
public sealed class JobHistoryChoicesFreshness
{
    private readonly TimeSpan _lifetime;
    private JobHistoryChoicesKey? _key;
    private DateTime _readAtUtc = DateTime.MinValue;

    /// <param name="lifetime">How long a read stays current for an unchanged key.</param>
    public JobHistoryChoicesFreshness(TimeSpan lifetime) => _lifetime = lifetime;

    /// <summary>True when this load should start the choices reads.</summary>
    public bool NeedsRead(JobHistoryChoicesKey key, DateTime nowUtc) =>
        _key != key || nowUtc - _readAtUtc > _lifetime;

    /// <summary>Records that every half of the choices was read for <paramref name="key"/> at <paramref name="nowUtc"/>.</summary>
    public void Record(JobHistoryChoicesKey key, DateTime nowUtc)
    {
        _key = key;
        _readAtUtc = nowUtc;
    }
}

/// <summary>
/// The Job History category list, cached per window and server with one read in flight per key (#8549): the read is slow and
/// a superseded load would otherwise start it again. Later categories still reach the drop-down through
/// <see cref="JobHistoryFilterChoices.MergeCategories"/>. A cached one with no runs left in the window gives an empty grid.
/// A failed read is never kept.
/// </summary>
public sealed class JobHistoryCategoryCache
{
    private sealed class Entry(Task<List<string>> task, DateTime startedUtc)
    {
        public Task<List<string>> Task { get; } = task;

        public DateTime StartedUtc { get; } = startedUtc;
    }

    private readonly TimeSpan _lifetime;
    private readonly int _capacity;
    private readonly object _gate = new();
    private readonly Dictionary<JobHistoryChoicesKey, Entry> _entries = [];

    /// <param name="lifetime">How long a finished read answers for its key.</param>
    /// <param name="capacity">How many keys are remembered; the oldest finished read goes first.</param>
    public JobHistoryCategoryCache(TimeSpan lifetime, int capacity = 16)
    {
        _lifetime = lifetime;
        _capacity = capacity < 1 ? 1 : capacity;
    }

    /// <summary>How many reads <see cref="GetAsync"/> has started (not counting the callers it answered from memory).</summary>
    public int ReadsStarted { get; private set; }

    /// <summary>
    /// The categories for <paramref name="key"/>: the finished answer if younger than the lifetime, the read already running for
    /// the key, else a new read through <paramref name="read"/>. The caller must not change the returned list.
    /// A read that throws faults the returned task for every caller waiting on it and is forgotten.
    /// </summary>
    public Task<List<string>> GetAsync(JobHistoryChoicesKey key, DateTime nowUtc, Func<Task<List<string>>> read)
    {
        ArgumentNullException.ThrowIfNull(read);

        Entry entry;
        TaskCompletionSource<List<string>> source;
        lock (_gate)
        {
            if (_entries.TryGetValue(key, out var existing))
            {
                if (!existing.Task.IsCompleted
                    || (existing.Task.IsCompletedSuccessfully && nowUtc - existing.StartedUtc <= _lifetime))
                {
                    return existing.Task;
                }

                _entries.Remove(key);
            }

            source = new TaskCompletionSource<List<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
            entry = new Entry(source.Task, nowUtc);
            _entries[key] = entry;
            ReadsStarted++;
            Trim(key);
        }

        _ = RunAsync(key, entry, source, read);
        return source.Task;
    }

    private async Task RunAsync(JobHistoryChoicesKey key, Entry entry, TaskCompletionSource<List<string>> source, Func<Task<List<string>>> read)
    {
        try
        {
            source.SetResult(await read().ConfigureAwait(false));
        }
        catch (Exception ex)
        {
            lock (_gate)
            {
                if (_entries.TryGetValue(key, out var current) && ReferenceEquals(current, entry))
                {
                    _entries.Remove(key);
                }
            }

            source.SetException(ex);
        }
    }

    /// <summary>Drops the oldest finished reads past the capacity, never the one just started and never one still running.</summary>
    private void Trim(JobHistoryChoicesKey keep)
    {
        while (_entries.Count > _capacity)
        {
            JobHistoryChoicesKey? oldest = null;
            var oldestAt = DateTime.MaxValue;
            foreach (var (key, entry) in _entries)
            {
                if (key.Equals(keep) || !entry.Task.IsCompleted || entry.StartedUtc >= oldestAt)
                {
                    continue;
                }

                oldest = key;
                oldestAt = entry.StartedUtc;
            }

            if (oldest is null)
            {
                return;
            }

            _entries.Remove(oldest.Value);
        }
    }
}
