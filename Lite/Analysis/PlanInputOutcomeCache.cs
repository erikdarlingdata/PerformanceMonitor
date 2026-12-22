/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// #9195: what the PLAN_REGRESSION inputs check decided about a pair of Query Store plans, kept across passes so the pair is not
/// fetched live from the monitored server every pass. Only the outcome is cached, never plan XML, which is customer text.
/// <para>Stored as outcomes: a conclusive compare (a drop, or a keep with a reason such as
/// <see cref="PlanInputOutcome.KeepSameValues"/>), and through <see cref="StoreUncomparable"/> a
/// <see cref="PlanInputOutcome.KeepUnverified"/> pair where neither plan had withheld text. A spent budget, a timeout, a missing
/// plan, a fault, a thrown compare and withheld text are never stored: the filter withholds what it cannot judge in time, so a plan
/// read at a busy moment compares unverified. <see cref="Store"/> refuses <see cref="PlanInputOutcome.KeepUnverified"/>.</para>
/// <para>A plan is written once and the filter is fixed in the build, but <c>plan_id</c> restarts when a database is recreated or
/// restored and Query Store can be cleared, so entries expire after <see cref="Lifetime"/>. Capped at <see cref="MaxEntries"/>,
/// oldest evicted.</para>
/// <para>Skip entries: a fetch that timed out, returned no plan or faulted, and an unverified pair with withheld text, are
/// remembered for <see cref="SkipLifetime"/> so they do not eat each pass's fetch budget. A live one means "do not try yet", never
/// "unverified", so a conclusive lookup never reads it. Cancellation and a spent budget make none. Capped at
/// <see cref="MaxSkipEntries"/> per kind, oldest evicted.</para>
/// <para>One instance per <see cref="DuckDbInitializer"/>, never a process static (like <see cref="BaselineCache"/>): the scheduler
/// builds a new analysis service per pass.</para>
/// </summary>
public sealed class PlanInputOutcomeCache
{
    /// <summary>Entries kept. A pair is three numbers and a name, so this is a few tens of kilobytes at most.</summary>
    internal const int MaxEntries = 512;

    /// <summary>How long an entry answers for its pair, see the class remarks on a reused plan_id.</summary>
    internal static readonly TimeSpan Lifetime = TimeSpan.FromHours(6);

    /// <summary>#9195: how long a failed fetch, or a compare a time-limited filter may have cut short, is not tried again.</summary>
    internal static readonly TimeSpan SkipLifetime = TimeSpan.FromHours(1);

    /// <summary>#9195: skip entries kept per kind (plans, pairs).</summary>
    internal const int MaxSkipEntries = 512;

    private static readonly ConditionalWeakTable<DuckDbInitializer, PlanInputOutcomeCache> s_byStore = new();

    /// <summary>The cache that belongs to <paramref name="duckDb"/>'s store.</summary>
    internal static PlanInputOutcomeCache For(DuckDbInitializer duckDb) => s_byStore.GetValue(duckDb, _ => new PlanInputOutcomeCache());

    /// <summary>
    /// A pair of plans: the two plan_ids and the two plan hashes the read costed them under (#10260). The hashes are part of the
    /// key because Query Store renumbers ids after a clear, a restore or a drop and recreate, so one plan_id can stand for two
    /// plans. Null when the read names no hash.
    /// </summary>
    internal readonly record struct Key(int ServerId, string Database, long LatestPlanId, long BestPlanId, string? LatestHash = null, string? BestHash = null);

    /// <summary>One plan whose fetch failed, on the same server and database as its pairs.</summary>
    internal readonly record struct PlanKey(int ServerId, string Database, long PlanId);

    private readonly record struct Entry(PlanInputOutcome Outcome, DateTime StoredUtc, long Sequence);

    private readonly record struct SkipEntry(DateTime StoredUtc, long Sequence);

    private readonly object _gate = new();
    private readonly Dictionary<Key, Entry> _entries = [];
    private readonly Dictionary<PlanKey, SkipEntry> _skippedPlans = [];
    private readonly Dictionary<Key, SkipEntry> _skippedPairs = [];
    private readonly TimeProvider _time;
    private long _sequence;

    internal PlanInputOutcomeCache(TimeProvider? time = null)
    {
        _time = time ?? TimeProvider.System;
    }

    /// <summary>A test seam: forgets every outcome and every skip, so two reads a test compares start from the same state (#9994).</summary>
    internal void Clear()
    {
        lock (_gate)
        {
            _entries.Clear();
            _skippedPlans.Clear();
            _skippedPairs.Clear();
        }
    }

    /// <summary>Entries held, including any that expired and have not been asked for since.</summary>
    internal int Count
    {
        get { lock (_gate) return _entries.Count; }
    }

    /// <summary>The stored outcome of the pair, or false when there is none or it has expired.</summary>
    internal bool TryGet(Key key, out PlanInputOutcome outcome)
    {
        lock (_gate)
        {
            if (_entries.TryGetValue(key, out var entry))
            {
                if (_time.GetUtcNow().UtcDateTime - entry.StoredUtc < Lifetime)
                {
                    outcome = entry.Outcome;
                    return true;
                }

                _entries.Remove(key);
            }
        }

        outcome = PlanInputOutcome.KeepUnverified;
        return false;
    }

    /// <summary>Stores a conclusive outcome; anything else is ignored, so a caller cannot remember "unknown".</summary>
    internal void Store(Key key, PlanInputOutcome outcome)
    {
        if (outcome is PlanInputOutcome.NeedsPlans or PlanInputOutcome.KeepUnverified) return;

        lock (_gate) AddEntry(key, outcome);
    }

    /// <summary>
    /// #9195: remembers for <see cref="Lifetime"/> a pair that compared <see cref="PlanInputOutcome.KeepUnverified"/> with nothing
    /// withheld in either plan, so the answer comes from the plans' content alone. <see cref="TryGet"/> then answers
    /// <see cref="PlanInputOutcome.KeepUnverified"/> for the pair. A caller never passes a pair whose plan carried withheld text.
    /// </summary>
    internal void StoreUncomparable(Key key)
    {
        lock (_gate) AddEntry(key, PlanInputOutcome.KeepUnverified);
    }

    private void AddEntry(Key key, PlanInputOutcome outcome)
    {
        _entries[key] = new Entry(outcome, _time.GetUtcNow().UtcDateTime, ++_sequence);

        /* Past the cap the oldest store goes. A scan of at most MaxEntries + 1 entries, run only on the store that
           overflows, which is one per new pair once the cache is full. */
        if (_entries.Count <= MaxEntries) return;

        var oldest = default(Key);
        var oldestSequence = long.MaxValue;
        foreach (var (key2, entry) in _entries)
        {
            if (entry.Sequence < oldestSequence)
            {
                oldestSequence = entry.Sequence;
                oldest = key2;
            }
        }

        _entries.Remove(oldest);
    }

    /// <summary>Skip entries held (plans and pairs), including any that expired and have not been asked for since.</summary>
    internal int SkipCount
    {
        get { lock (_gate) return _skippedPlans.Count + _skippedPairs.Count; }
    }

    /// <summary>True while the plan's last failed fetch is under <see cref="SkipLifetime"/> old.</summary>
    internal bool IsSkipped(PlanKey plan)
    {
        lock (_gate) return IsLive(_skippedPlans, plan);
    }

    /// <summary>True while the pair's last unverified compare (withheld text, or a compare that threw) is under <see cref="SkipLifetime"/> old.</summary>
    internal bool IsSkipped(Key pair)
    {
        lock (_gate) return IsLive(_skippedPairs, pair);
    }

    /// <summary>Remembers that the plan's fetch timed out, found no plan or faulted.</summary>
    internal void Skip(PlanKey plan)
    {
        lock (_gate) AddSkip(_skippedPlans, plan);
    }

    /// <summary>Remembers that the pair compared unverified with withheld text in a plan, or that its compare threw.</summary>
    internal void Skip(Key pair)
    {
        lock (_gate) AddSkip(_skippedPairs, pair);
    }

    private bool IsLive<TKey>(Dictionary<TKey, SkipEntry> entries, TKey key) where TKey : notnull
    {
        if (!entries.TryGetValue(key, out var entry)) return false;
        if (_time.GetUtcNow().UtcDateTime - entry.StoredUtc < SkipLifetime) return true;

        entries.Remove(key);
        return false;
    }

    private void AddSkip<TKey>(Dictionary<TKey, SkipEntry> entries, TKey key) where TKey : notnull
    {
        entries[key] = new SkipEntry(_time.GetUtcNow().UtcDateTime, ++_sequence);
        if (entries.Count <= MaxSkipEntries) return;

        /* The same scan as the outcomes: run only on the add that overflows. */
        var oldest = key;
        var oldestSequence = long.MaxValue;
        foreach (var (key2, entry) in entries)
        {
            if (entry.Sequence < oldestSequence)
            {
                oldestSequence = entry.Sequence;
                oldest = key2;
            }
        }

        entries.Remove(oldest);
    }
}
