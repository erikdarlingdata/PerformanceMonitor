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
/// #11334: remembers, for one (server, database), the plans that never ranked in the top N but keep showing up, so the fetch can take them.
///
/// <para><b>Why.</b> Since #6211 a plan is fetched only when it ranks in the top N of its database-hour on one of seven metrics. A cheap plan
/// that runs every hour on a busy database never ranks (its best rank can be far past N against thousands of peers), so it never gets a
/// <c>query_store_plan_map</c> row or a NULL-digest marker, and a reader sees "not ranked" for a plan that is on screen every day. A plan seen
/// in <see cref="QueryStoreFetchSelection.PersistentMinIntervals"/> distinct runtime-stats intervals within
/// <see cref="QueryStoreFetchSelection.PersistentWindow"/> joins the fetch set.</para>
///
/// <para><b>In memory, no store read.</b> The collector already holds each run's interval rows, so the count is kept here and costs no
/// statement. A service restart empties it, so a steady plan qualifies again about
/// <see cref="QueryStoreFetchSelection.PersistentMinIntervals"/> hours after the restart. That delay is accepted: durable state would need a
/// store table for a plan the next few hours of rows recover anyway.</para>
///
/// <para><b>Bounded.</b> An entry holds at most one start time per interval in the window, and is dropped once its newest interval is older than
/// the window. A plan that was fetched or marked is kept as a tombstone with no intervals (so the next run does not count it again) until the
/// same prune drops it.</para>
/// </summary>
internal sealed class QueryStorePersistentPlans
{
    private readonly object _gate = new();
    private readonly Dictionary<long, Entry> _plans = new();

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

    /// <summary>The plans seen in enough distinct intervals in the window, oldest first-seen first (ties on the lower plan id), with the query of each.</summary>
    internal (IReadOnlyList<long> PlanIds, IReadOnlyDictionary<long, long> QueryIds) Qualifying(DateTime nowUtc)
    {
        var floor = nowUtc - QueryStoreFetchSelection.PersistentWindow;
        var qualified = new List<(long PlanId, DateTime FirstSeen, long QueryId)>();
        lock (_gate)
        {
            foreach (var (planId, entry) in _plans)
            {
                if (entry.Done)
                {
                    continue;
                }

                var inWindow = 0;
                var first = DateTime.MaxValue;
                foreach (var start in entry.Intervals.Values)
                {
                    if (start >= floor)
                    {
                        inWindow++;
                        if (start < first)
                        {
                            first = start;
                        }
                    }
                }

                if (inWindow >= QueryStoreFetchSelection.PersistentMinIntervals)
                {
                    qualified.Add((planId, first, entry.QueryId));
                }
            }
        }

        var ordered = qualified.OrderBy(q => q.FirstSeen).ThenBy(q => q.PlanId).ToList();
        return (ordered.Select(q => q.PlanId).ToList(), ordered.ToDictionary(q => q.PlanId, q => q.QueryId));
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
    /// #11334: the pending set at <paramref name="nowUtc"/>. <c>Qualifying</c> counts the live plans seen in enough distinct intervals that the probe has reported missing
    /// and that are not in <paramref name="debt"/> (the carried ranked debt is counted on its own, so a plan in both counts once), <c>OldestFirstSeen</c> is the earliest
    /// first-seen among them (null when none), and <c>LeftOut</c> counts the live plans that do not qualify yet (they may, as more intervals are seen, or age out of the window).
    /// </summary>
    internal (int Qualifying, DateTime? OldestFirstSeen, int LeftOut) Summarize(DateTime nowUtc, IReadOnlySet<long>? debt = null)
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
                var first = DateTime.MaxValue;
                foreach (var start in entry.Intervals.Values)
                {
                    if (start >= floor)
                    {
                        inWindow++;
                        if (start < first)
                        {
                            first = start;
                        }
                    }
                }

                if (inWindow >= QueryStoreFetchSelection.PersistentMinIntervals)
                {
                    if (entry.ProbedMissing && debt?.Contains(planId) != true)
                    {
                        qualifying++;
                        if (oldest is null || first < oldest)
                        {
                            oldest = first;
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

    /// <summary>The plan is fetched, marked or already stored: it stops counting, and a later row of it does not start a new count.</summary>
    internal void Forget(long planId)
    {
        lock (_gate)
        {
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
