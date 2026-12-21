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
/// #6211: which of one database's Query Store plans get their XML and statement text fetched this run: in each database
/// and Query Store interval (hour), the top N plans on each of seven metrics. Fetching every new plan spent 80-87% of the
/// cost on plans nobody opens (#4875).
///
/// <para><b>Metrics.</b> CPU, duration, physical reads and writes as totals (average times executions, summed over the
/// plan's slices and execution types), memory grant and tempdb as the max, and executions as the count. Logical reads
/// are not a metric. A plan with zero on a metric is not ranked on it. Ties break on the lower plan id.</para>
///
/// <para>It ranks the runtime-stats rows the run already read, so it adds no statement on the monitored server and reads no
/// <c>sys.query_store_*</c> view, which keeps the rule that no statement joins two of them (#2673, #2764, #6221).</para>
///
/// <para>Always fetched, whatever the rank: a forced plan (<c>is_forced_plan</c>, or named by the forced-plans collector),
/// every other plan of a query with a forced plan (#6221), and the plans plan-correction names. The two store-side sets
/// arrive as arguments.</para>
///
/// <para>A plan that does not rank stays "not stored yet", so it is fetched when it ranks later. Only selected plans
/// enter the fetch's debt, so the candidate list is bounded by 7 x N plans per database-hour plus the always-fetched sets.</para>
///
/// <para><b>Persistent plans (#11334).</b> A cheap plan that runs every hour never ranks among thousands of peers. A plan
/// seen in <see cref="PersistentMinIntervals"/> distinct intervals within <see cref="PersistentWindow"/> is offered
/// anyway (<see cref="QueryStorePersistentPlans"/> counts them in memory), a few per run
/// (<see cref="MaxPersistentPerRun"/>).</para>
/// </summary>
internal static class QueryStoreFetchSelection
{
    /// <summary>The setting's default: top 100 per database-hour on each metric (the measured knee: 86% of new plans' CPU for about a third of the fetches).</summary>
    internal const int DefaultTopN = 100;

    /// <summary>The largest N the service honours; a larger value reads as this one. Anything at or below zero means "fetch every new plan".</summary>
    internal const int MaxTopN = PerformanceMonitor.Darling.Storage.ServiceFlagLimits.FetchTopNMax;

    /// <summary>The seven metrics, in the order the reasons name them.</summary>
    internal static readonly IReadOnlyList<string> MetricNames = new[]
    {
        "CPU", "duration", "physical reads", "writes", "memory grant", "tempdb", "executions",
    };

    /// <summary>#11334: a plan seen in at least this many distinct runtime-stats intervals within <see cref="PersistentWindow"/> joins the fetch set though it never ranks.</summary>
    internal const int PersistentMinIntervals = 6;

    /// <summary>#11334: the look-back the persistent count runs over.</summary>
    internal static readonly TimeSpan PersistentWindow = TimeSpan.FromHours(24);

    /// <summary>
    /// #11334: the most persistent plans one run adds, and only into the room the fetch cap has left after the owed and ranked
    /// plans. One busy target qualifies about 3,500 plans on its first day, so an uncapped add would pile them into one run.
    /// </summary>
    internal const int MaxPersistentPerRun = 10;

    /// <summary>
    /// What a run selected: the plan ids to fetch the XML of, and the query ids to fetch the text of.
    /// <paramref name="PersistentPlanIds"/> (#11334) are the unranked plans that qualify as persistent (this batch's, and
    /// #11365 the ones the store is known to lack that no batch holds), oldest qualification first. They are NOT in
    /// <paramref name="PlanIds"/>: the fetch admits them under <see cref="MaxPersistentPerRun"/> (<see cref="OrderForFetch"/>).
    /// <paramref name="PersistentQueryIds"/> maps each to its query so its text is fetched with it.
    /// <paramref name="PersistentIdlePlanIds"/> (#11365) are the members of <paramref name="PersistentPlanIds"/> this batch does
    /// not hold and the store is known to lack: no probe reports on them, so the fetch owes them on the tracker's word
    /// (<see cref="OwedPersistent"/>).
    /// </summary>
    internal sealed record Selection(
        HashSet<long> PlanIds,
        HashSet<long> QueryIds,
        int RankedPlans,
        int ConsideredPlans,
        IReadOnlyList<long>? PersistentPlanIds = null,
        IReadOnlyDictionary<long, long>? PersistentQueryIds = null,
        IReadOnlySet<long>? PersistentIdlePlanIds = null);

    /// <summary>
    /// #11365: the persistent plans a pass owes, in offer order: a batch plan only when the probe reported it missing
    /// (<paramref name="probedMissing"/>), a plan the batch lacks when the tracker knows the store lacks it. Counted pending
    /// and offered by one rule, so the head of the pending set is a plan the fetch can take.
    /// </summary>
    internal static List<long> OwedPersistent(Selection selection, IReadOnlySet<long> probedMissing) =>
        selection.PersistentPlanIds is not { } offered
            ? []
            : offered.Where(id => probedMissing.Contains(id) || selection.PersistentIdlePlanIds?.Contains(id) == true).ToList();

    /// <summary>The order one run fetches in (<c>Attempt</c>), the persistent plans it admitted, and the whole owed set in priority order (<c>Owed</c>, which is what is carried on).</summary>
    internal sealed record FetchOrder(List<long> Attempt, List<long> PersistentAdmitted, List<long> Owed);

    /// <summary>
    /// #11334: the order a plan fetch takes its ids in, cut at <paramref name="cap"/>: carried debt first (in carried order),
    /// then this run's ranked plans (ascending plan id), then the persistent adds, which take only the room the cap has left
    /// and never more than <see cref="MaxPersistentPerRun"/>. <paramref name="owed"/> is the carried debt plus this run's ranked plans.
    /// </summary>
    internal static FetchOrder OrderForFetch(
        IReadOnlyList<long> carried, IReadOnlySet<long> owed, IReadOnlyList<long> persistent, int cap)
    {
        var head = new List<long>(owed.Count);
        var carriedSet = new HashSet<long>();
        foreach (var id in carried)
        {
            if (owed.Contains(id) && carriedSet.Add(id))
            {
                head.Add(id);
            }
        }

        foreach (var id in owed.Where(id => !carriedSet.Contains(id)).OrderBy(id => id))
        {
            head.Add(id);
        }

        var attempt = head.Take(Math.Max(0, cap)).ToList();
        var room = Math.Max(0, cap - head.Count);
        var admitted = persistent.Take(Math.Min(MaxPersistentPerRun, room)).ToList();
        attempt.AddRange(admitted);
        return new FetchOrder(attempt, admitted, head);
    }

    /// <summary>
    /// Picks the plans of <paramref name="rows"/> (one database's batch) to fetch. <paramref name="topN"/> at or below zero selects every plan.
    /// <paramref name="alwaysQueryIds"/> are the queries with a forced plan (every plan of each is selected);
    /// <paramref name="alwaysPlanIds"/> are plan ids named by plan correction.
    /// </summary>
    internal static Selection Select(
        IReadOnlyList<QueryStoreCollector.Row> rows,
        int topN,
        IReadOnlySet<long>? alwaysPlanIds = null,
        IReadOnlySet<long>? alwaysQueryIds = null,
        IReadOnlyList<QueryStoreCollector.Row>? alreadyStored = null,
        QueryStorePersistentPlans? persistentPlans = null,
        DateTime? nowUtc = null)
    {
        var plans = new HashSet<long>();
        var queries = new HashSet<long>();
        var considered = new HashSet<long>();

        /* The rank is over the whole hour, not over this run's batch. A run reads only the plans active since the last one, so a batch of a few dozen
           plans would put every one of them in the top N and select everything. The hour's rows an earlier run already stored (alreadyStored) are
           merged in under the same key, and this run's row wins: it is the newer cumulative snapshot of the same (plan, interval, execution type,
           replica). Plans that appear only in the stored rows rank (they can push a batch plan out of the top N) but are never fetched here: they are
           not in the batch, and a later run that reads them ranks them again. */
        var merged = new Dictionary<(string Database, long Interval, long PlanId, string ExecutionType, string Replica), QueryStoreCollector.Row>();
        if (alreadyStored is not null)
        {
            foreach (var row in alreadyStored)
            {
                if (row.PlanId > 0)
                {
                    merged[KeyOf(row)] = row;
                }
            }
        }

        foreach (var row in rows)
        {
            if (row.PlanId > 0)
            {
                merged[KeyOf(row)] = row;
                considered.Add(row.PlanId);
            }
        }

        /* One total per (database, interval, plan): the slices and execution types of one plan in one interval are rows of ONE plan's hour. */
        var perPlanHour = new Dictionary<(string Database, long Interval, long PlanId), Totals>();
        foreach (var row in merged.Values)
        {
            var key = (row.DatabaseName ?? "", IntervalOf(row), row.PlanId);
            perPlanHour.TryGetValue(key, out var totals);
            totals ??= new Totals(row.QueryId);
            totals.Add(row);
            perPlanHour[key] = totals;
        }

        /* A forced plan on a row names its query too: a force placed after the newest forced-plans capture is not in alwaysQueryIds yet, and
           its other plans would otherwise have to rank to be fetched (#6221 would then call them UNKNOWN_PLAN_NOT_COLLECTED). */
        var forcedQueries = new HashSet<long>();
        foreach (var row in rows)
        {
            if (row.PlanId > 0 && row.QueryId > 0 && row.IsForcedPlan)
            {
                forcedQueries.Add(row.QueryId);
            }
        }

        var always = new HashSet<long>();
        foreach (var row in rows)
        {
            if (row.PlanId <= 0)
            {
                continue;
            }

            if (row.IsForcedPlan
                || (alwaysPlanIds is not null && alwaysPlanIds.Contains(row.PlanId))
                || (alwaysQueryIds is not null && alwaysQueryIds.Contains(row.QueryId))
                || forcedQueries.Contains(row.QueryId))
            {
                always.Add(row.PlanId);
            }
        }

        var ranked = new HashSet<long>();
        if (topN <= 0)
        {
            foreach (var plan in considered)
            {
                ranked.Add(plan);
            }
        }
        else
        {
            foreach (var hour in perPlanHour.GroupBy(kv => (kv.Key.Database, kv.Key.Interval)))
            {
                var members = hour.Select(kv => (PlanId: kv.Key.PlanId, Totals: kv.Value)).ToList();
                RankInto(ranked, members, topN, t => t.Cpu);
                RankInto(ranked, members, topN, t => t.Duration);
                RankInto(ranked, members, topN, t => t.PhysicalReads);
                RankInto(ranked, members, topN, t => t.Writes);
                RankInto(ranked, members, topN, t => t.MemoryGrant);
                RankInto(ranked, members, topN, t => t.Tempdb);
                RankInto(ranked, members, topN, t => t.Executions);
            }
        }

        /* Only plans this run read can be fetched by it. */
        foreach (var plan in ranked)
        {
            if (considered.Contains(plan))
            {
                plans.Add(plan);
            }
        }

        foreach (var plan in always)
        {
            plans.Add(plan);
        }

        foreach (var row in rows)
        {
            if (row.PlanId > 0 && row.QueryId > 0 && plans.Contains(row.PlanId))
            {
                queries.Add(row.QueryId);
            }
        }

        /* #11334: the plans that did not rank are counted per interval, and one seen in enough intervals is offered to the fetch. The
           candidates stay out of PlanIds: the plan fetch knows the carried debt and the cap, so it decides how many it takes. */
        IReadOnlyList<long>? persistentIds = null;
        IReadOnlyDictionary<long, long>? persistentQueries = null;
        HashSet<long>? idle = null;
        if (persistentPlans is not null)
        {
            var now = nowUtc ?? DateTime.UtcNow;

            /* A plan that ranks now is the ranked fetch's: its owed state is the carried debt, so the tracker stops counting it. Left in, a ranked plan that the
               budget cut would be counted as pending twice, once in the debt and once as a qualifying persistent plan. */
            foreach (var plan in plans)
            {
                persistentPlans.Forget(plan);
            }

            persistentPlans.Observe(rows.Where(r => r.PlanId > 0 && !plans.Contains(r.PlanId)), now);
            var (qualifying, queryOf, knownMissing) = persistentPlans.Qualifying(now);

            /* #11365: a qualifying plan the batch does not hold is still offered when the store is known to lack it (the seed's read, or an earlier probe). The batch is the
               rows of the plans that ran since the last run, so a plan idle since before a restart is in no batch, and offering only the batch's plans left it counted pending
               while nothing could take it. */
            persistentIds = qualifying.Where(id => !plans.Contains(id) && (considered.Contains(id) || knownMissing.Contains(id))).ToList();
            idle = persistentIds.Where(id => !considered.Contains(id)).ToHashSet();
            persistentQueries = queryOf;
        }

        return new Selection(plans, queries, plans.Count, considered.Count, persistentIds, persistentQueries, idle);
    }

    private static (string Database, long Interval, long PlanId, string ExecutionType, string Replica) KeyOf(QueryStoreCollector.Row row) =>
        (row.DatabaseName ?? "", IntervalOf(row), row.PlanId, row.ExecutionTypeDesc ?? "", row.ReplicaRole ?? "");

    private static void RankInto(
        HashSet<long> into, List<(long PlanId, Totals Totals)> members, int topN, Func<Totals, double> metric)
    {
        foreach (var member in members
            .Select(m => (m.PlanId, Value: metric(m.Totals)))
            .Where(m => m.Value > 0)
            .OrderByDescending(m => m.Value)
            .ThenBy(m => m.PlanId)
            .Take(topN))
        {
            into.Add(member.PlanId);
        }
    }

    /// <summary>
    /// The Query Store interval a row belongs to: its runtime-stats interval id, else its interval start, else the hour of its last execution.
    /// </summary>
    internal static long IntervalOf(QueryStoreCollector.Row row)
    {
        if (row.RuntimeStatsIntervalId is long id)
        {
            return id;
        }

        var instant = row.IntervalStartTimeUtc ?? row.LastExecutionTime ?? DateTime.MinValue;
        return -(instant.Ticks / TimeSpan.TicksPerHour) - 1;
    }

    private sealed class Totals
    {
        public Totals(long queryId) => QueryId = queryId;

        public long QueryId { get; }
        public double Cpu { get; private set; }
        public double Duration { get; private set; }
        public double PhysicalReads { get; private set; }
        public double Writes { get; private set; }
        public double MemoryGrant { get; private set; }
        public double Tempdb { get; private set; }
        public double Executions { get; private set; }

        public void Add(QueryStoreCollector.Row row)
        {
            double executions = Math.Max(0, row.ExecutionCount);
            Cpu += row.AvgCpuTimeUs * executions;
            Duration += row.AvgDurationUs * executions;
            PhysicalReads += row.AvgPhysicalIoReads * executions;
            Writes += row.AvgLogicalIoWrites * executions;
            MemoryGrant = Math.Max(MemoryGrant, row.MaxQueryMaxUsedMemory);
            Tempdb = Math.Max(Tempdb, row.MaxTempdbSpaceUsed);
            Executions += executions;
        }
    }
}
