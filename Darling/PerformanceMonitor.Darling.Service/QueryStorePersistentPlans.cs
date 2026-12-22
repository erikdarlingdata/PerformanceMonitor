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
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #11334: per (server, database), remembers plans that never rank in the top N but keep showing up, so the fetch takes
/// them (#6211 fetches only ranked plans). A plan seen in <see cref="QueryStoreFetchSelection.PersistentMinIntervals"/>
/// distinct runtime-stats intervals within <see cref="QueryStoreFetchSelection.PersistentWindow"/> joins the fetch set.
///
/// <para>In memory. #11365: the first Query Store run per server after a start seeds the trackers from
/// <c>collect.query_store_interval_wide</c> (<see cref="Seed"/>), in the background. The seed merges into entries runs built
/// meanwhile: earliest start per interval wins, and a plan marked done since the read began stays done.</para>
///
/// <para>#11365: pending age starts at the interval that made the plan qualify, not its first, or a steady plan reads hours
/// old on joining and looks like a fetch that cannot keep up. The fetch takes the oldest qualification first.</para>
///
/// <para>#11365: a seeded plan may be in no batch (idle since the restart), so <see cref="Qualifying"/> reports which plans
/// the store lacks and the selection offers those without the batch. A dropped plan is forgotten when a fetch proves it
/// gone.</para>
///
/// <para>Bounded: an entry is dropped once its newest interval is older than the window. A fetched or marked plan stays as
/// a tombstone until then, so the next run does not count it again.</para>
/// </summary>
internal sealed class QueryStorePersistentPlans
{
    private readonly object _gate = new();
    private readonly Dictionary<long, Entry> _plans = new();

    /// <summary>#11365: the plans <see cref="Forget"/> was called for since <see cref="BeginSeedRead"/>, or null when no seed read is in flight.</summary>
    private HashSet<long>? _doneSinceSeedRead;

    private sealed class Entry
    {
        public Dictionary<long, DateTime> Intervals { get; } = new();
        public long QueryId { get; set; }
        public DateTime Newest { get; set; }
        public bool Done { get; set; }

        /// <summary>The probe has reported the plan missing from the store (#11334), so a qualifying plan with this set owes a fetch. Only <see cref="Summarize"/> reads it.</summary>
        public bool ProbedMissing { get; set; }
    }

    /// <summary>How many plans the tracker holds (live and tombstoned), for tests and the debug line.</summary>
    internal int Count
    {
        get
        {
            lock (_gate)
            {
                return _plans.Count;
            }
        }
    }

    /// <summary>
    /// Counts this run's rows of the plans that did not rank. Intervals that started before the window do not count, and entries whose
    /// newest interval left the window are dropped.
    /// </summary>
    internal void Observe(IEnumerable<QueryStoreCollector.Row> unrankedRows, DateTime nowUtc)
    {
        var floor = nowUtc - QueryStoreFetchSelection.PersistentWindow;
        lock (_gate)
        {
            foreach (var row in unrankedRows)
            {
                if (row.PlanId <= 0)
                {
                    continue;
                }

                var start = row.IntervalStartTimeUtc ?? row.LastExecutionTime ?? nowUtc;
                if (start < floor)
                {
                    continue;
                }

                if (!_plans.TryGetValue(row.PlanId, out var entry))
                {
                    entry = new Entry();
                    _plans[row.PlanId] = entry;
                }

                if (entry.Done)
                {
                    entry.Newest = start > entry.Newest ? start : entry.Newest;
                    continue;
                }

                var interval = QueryStoreFetchSelection.IntervalOf(row);
                if (!entry.Intervals.TryGetValue(interval, out var known) || start < known)
                {
                    entry.Intervals[interval] = start;
                }

                if (row.QueryId > 0)
                {
                    entry.QueryId = row.QueryId;
                }

                if (start > entry.Newest)
                {
                    entry.Newest = start;
                }
            }

            Prune(floor);
        }
    }

    /// <summary>
    /// Plans seen in enough distinct intervals, oldest qualification first, then first sighting, then plan id. The fetch may
    /// take <c>ProbedMissing</c> plans (the store is known to lack them) without a probe when in no batch (#11365).
    /// </summary>
    internal (IReadOnlyList<long> PlanIds, IReadOnlyDictionary<long, long> QueryIds, IReadOnlySet<long> ProbedMissing) Qualifying(DateTime nowUtc)
    {
        var floor = nowUtc - QueryStoreFetchSelection.PersistentWindow;
        var qualified = new List<(long PlanId, DateTime QualifiedAt, DateTime FirstSeen, long QueryId, bool ProbedMissing)>();
        lock (_gate)
        {
            foreach (var (planId, entry) in _plans)
            {
                if (entry.Done)
                {
                    continue;
                }

                var starts = entry.Intervals.Values.Where(start => start >= floor).OrderBy(start => start).ToList();
                if (starts.Count >= QueryStoreFetchSelection.PersistentMinIntervals)
                {
                    qualified.Add((planId, starts[QueryStoreFetchSelection.PersistentMinIntervals - 1], starts[0], entry.QueryId, entry.ProbedMissing));
                }
            }
        }

        var ordered = qualified.OrderBy(q => q.QualifiedAt).ThenBy(q => q.FirstSeen).ThenBy(q => q.PlanId).ToList();
        return (
            ordered.Select(q => q.PlanId).ToList(),
            ordered.ToDictionary(q => q.PlanId, q => q.QueryId),
            ordered.Where(q => q.ProbedMissing).Select(q => q.PlanId).ToHashSet());
    }

    /// <summary>
    /// #11334: the probe reported this plan missing from the store. Until then a qualifying entry is not known to owe a fetch: it may already have a map row, and the
    /// pending count must not include it.
    /// </summary>
    internal void MarkProbedMissing(long planId)
    {
        lock (_gate)
        {
            if (_plans.TryGetValue(planId, out var entry) && !entry.Done)
            {
                entry.ProbedMissing = true;
            }
        }
    }

    /// <summary>
    /// #11334: the pending set. <c>Qualifying</c> counts live qualifying plans the probe reported missing and not in
    /// <paramref name="debt"/> (ranked debt is counted on its own). <c>LeftOut</c> counts live plans not yet qualifying. Age
    /// counts from the start of the interval that made the plan qualify (#11365).
    /// </summary>
    internal (int Qualifying, DateTime? OldestQualifiedAt, int LeftOut) Summarize(DateTime nowUtc, IReadOnlySet<long>? debt = null)
    {
        var floor = nowUtc - QueryStoreFetchSelection.PersistentWindow;
        var qualifying = 0;
        var leftOut = 0;
        DateTime? oldest = null;
        lock (_gate)
        {
            foreach (var (planId, entry) in _plans)
            {
                if (entry.Done)
                {
                    continue;
                }

                var inWindow = 0;
                foreach (var start in entry.Intervals.Values)
                {
                    if (start >= floor)
                    {
                        inWindow++;
                    }
                }

                if (inWindow >= QueryStoreFetchSelection.PersistentMinIntervals)
                {
                    if (entry.ProbedMissing && debt?.Contains(planId) != true)
                    {
                        qualifying++;
                        var qualifiedAt = entry.Intervals.Values
                            .Where(start => start >= floor)
                            .OrderBy(start => start)
                            .ElementAt(QueryStoreFetchSelection.PersistentMinIntervals - 1);
                        if (oldest is null || qualifiedAt < oldest)
                        {
                            oldest = qualifiedAt;
                        }
                    }
                }
                else if (inWindow > 0)
                {
                    leftOut++;
                }
            }
        }

        return (qualifying, oldest, leftOut);
    }

    /// <summary>One plan of the restart seed (#11365): a plan the store holds in at least two distinct intervals and has no map row or marker for.</summary>
    internal sealed record SeedPlan(string Database, long PlanId, long QueryId, IReadOnlyList<(long IntervalId, DateTime StartUtc)> Intervals);

    /// <summary>
    /// #11365: from here until <see cref="Seed"/> or <see cref="EndSeedRead"/>, <see cref="Forget"/> also notes plans the tracker
    /// holds no entry for. The seed's read began before passes that ran since, so a plan one fetched or marked may be in the read
    /// and must not count again. An existing entry is already a tombstone. Idempotent.
    /// </summary>
    internal void BeginSeedRead()
    {
        lock (_gate)
        {
            _doneSinceSeedRead ??= new HashSet<long>();
        }
    }

    /// <summary>#11365: stops the note <see cref="BeginSeedRead"/> started, when the seed will not land (it failed, timed out or the service is stopping) or has. Idempotent.</summary>
    internal void EndSeedRead()
    {
        lock (_gate)
        {
            _doneSinceSeedRead = null;
        }
    }

    /// <summary>
    /// #11365: loads the seed through <see cref="Observe"/> and marks each plan missing: the store read proves no map row or
    /// marker exists, so <see cref="Summarize"/> counts a qualifying one as pending without a probe. A plan marked done since
    /// <see cref="BeginSeedRead"/> is left out, since the read predates the mark.
    /// </summary>
    internal void Seed(IEnumerable<SeedPlan> plans, DateTime nowUtc)
    {
        /* One hold of the gate from the done set to the last mark (it is reentrant for Observe and MarkProbedMissing), so a Forget cannot land between the check and the load. */
        lock (_gate)
        {
            SeedLocked(plans, nowUtc);
        }
    }

    private void SeedLocked(IEnumerable<SeedPlan> plans, DateTime nowUtc)
    {
        var done = _doneSinceSeedRead;
        _doneSinceSeedRead = null;

        var rows = new List<QueryStoreCollector.Row>();
        var ids = new List<long>();
        foreach (var plan in plans)
        {
            if (done?.Contains(plan.PlanId) == true)
            {
                continue;
            }

            ids.Add(plan.PlanId);
            foreach (var (intervalId, start) in plan.Intervals)
            {
                rows.Add(new QueryStoreCollector.Row
                {
                    DatabaseName = plan.Database,
                    PlanId = plan.PlanId,
                    QueryId = plan.QueryId,
                    RuntimeStatsIntervalId = intervalId,
                    IntervalStartTimeUtc = start,
                });
            }
        }

        Observe(rows, nowUtc);
        foreach (var id in ids)
        {
            MarkProbedMissing(id);
        }
    }

    /// <summary>The plan is fetched, marked or already stored: it stops counting, and a later row of it does not start a new count.</summary>
    internal void Forget(long planId)
    {
        lock (_gate)
        {
            _doneSinceSeedRead?.Add(planId);
            if (_plans.TryGetValue(planId, out var entry))
            {
                entry.Done = true;
                entry.Intervals.Clear();
            }
        }
    }

    private void Prune(DateTime floor)
    {
        List<long>? gone = null;
        foreach (var (planId, entry) in _plans)
        {
            if (entry.Newest < floor)
            {
                (gone ??= new List<long>()).Add(planId);
                continue;
            }

            if (!entry.Done && entry.Intervals.Count > 0)
            {
                List<long>? old = null;
                foreach (var (interval, start) in entry.Intervals)
                {
                    if (start < floor)
                    {
                        (old ??= new List<long>()).Add(interval);
                    }
                }

                if (old is not null)
                {
                    foreach (var interval in old)
                    {
                        entry.Intervals.Remove(interval);
                    }
                }
            }
        }

        if (gone is not null)
        {
            foreach (var planId in gone)
            {
                _plans.Remove(planId);
            }
        }
    }
}
