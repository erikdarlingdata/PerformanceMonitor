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
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11334: a plan that never ranks in the top N but runs in many intervals is fetched anyway, a few per run, behind the debt already owed.
/// Pure selection and ordering (no store, no SQL Server): the live behaviour is in <see cref="QueryStoreTopNFetchLiveTests"/>.
/// </summary>
public sealed class QueryStorePersistentPlansTests
{
    private static readonly DateTime s_now = new(2026, 12, 9, 12, 0, 0, DateTimeKind.Utc);

    /// <summary>One row of <paramref name="plan"/> in the interval that started <paramref name="hoursAgo"/> hours before <see cref="s_now"/> (interval id = hours since the epoch of the test).</summary>
    private static QueryStoreCollector.Row Row(long plan, int hoursAgo, long executions = 1) => new()
    {
        DatabaseName = "db",
        PlanId = plan,
        QueryId = plan + 1000,
        RuntimeStatsIntervalId = 100_000 - hoursAgo,
        IntervalStartTimeUtc = s_now.AddHours(-hoursAgo),
        ExecutionTypeDesc = "Regular",
        ExecutionCount = executions,
        AvgCpuTimeUs = executions,
        AvgDurationUs = executions,
    };

    /// <summary>One run: a heavy plan that always ranks (plan 9999) plus the given cheap plans, all in the interval <paramref name="hoursAgo"/>.</summary>
    private static QueryStoreFetchSelection.Selection Run(QueryStorePersistentPlans tracker, int hoursAgo, DateTime now, params long[] cheapPlans)
    {
        var rows = new List<QueryStoreCollector.Row> { Row(9999, hoursAgo, executions: 1_000_000) };
        rows.AddRange(cheapPlans.Select(p => Row(p, hoursAgo)));
        return QueryStoreFetchSelection.Select(rows, topN: 1, persistentPlans: tracker, nowUtc: now);
    }

    [Fact]
    public void APlanBelowTopNOnEveryMetric_SeenInSixIntervals_IsOffered_AndOneSeenInFiveIsNot()
    {
        var tracker = new QueryStorePersistentPlans();
        QueryStoreFetchSelection.Selection last = null!;
        for (var hoursAgo = 5; hoursAgo >= 0; hoursAgo--)
        {
            /* Plan 1 runs in all six intervals, plan 2 in the newest five. Plan 9999 outranks both on every metric. */
            last = hoursAgo == 5 ? Run(tracker, hoursAgo, s_now, 1) : Run(tracker, hoursAgo, s_now, 1, 2);
            if (hoursAgo > 0)
            {
                Assert.Empty(last.PersistentPlanIds!);
            }
        }

        Assert.Equal(new long[] { 9999 }, last.PlanIds.ToArray());
        Assert.Equal(new long[] { 1 }, last.PersistentPlanIds!.ToArray());
        Assert.DoesNotContain(2L, last.PersistentPlanIds!);
    }

    [Fact]
    public void IntervalsOlderThan24Hours_DoNotCount()
    {
        var tracker = new QueryStorePersistentPlans();

        /* Three intervals inside the day and three that started 25 to 27 hours ago: six in all, three in the window. */
        foreach (var hoursAgo in new[] { 27, 26, 25, 2, 1, 0 })
        {
            Run(tracker, hoursAgo, s_now, 1);
        }

        var selection = Run(tracker, 0, s_now, 1);
        Assert.Empty(selection.PersistentPlanIds!);

        /* Six intervals that were all in the window an hour ago leave it as the clock moves on: the next run counts only the newest. */
        var other = new QueryStorePersistentPlans();
        foreach (var hoursAgo in new[] { 23, 22, 21, 20, 19, 18 })
        {
            Run(other, hoursAgo, s_now.AddHours(-18), 1);
        }

        Assert.Equal(new long[] { 1 }, Run(other, 18, s_now.AddHours(-18), 1).PersistentPlanIds!.ToArray());
        Assert.Empty(Run(other, 0, s_now.AddHours(7), 1).PersistentPlanIds!);
    }

    [Fact]
    public void ANewRunTakesAtMostTenPersistentPlans_OldestFirstSeenFirst()
    {
        var tracker = new QueryStorePersistentPlans();

        /* 25 cheap plans, each seen in six consecutive intervals. Plans 21 to 25 were first seen 18 hours ago, plans 11 to 20 twelve hours ago and
           plans 1 to 10 six hours ago, so first-seen order is not plan id order. */
        static int FirstSeenHoursAgo(long plan) => plan >= 21 ? 18 : plan >= 11 ? 12 : 6;
        for (var hoursAgo = 18; hoursAgo >= 0; hoursAgo--)
        {
            var plans = Enumerable.Range(1, 25).Select(p => (long)p)
                .Where(p => hoursAgo <= FirstSeenHoursAgo(p) && hoursAgo >= FirstSeenHoursAgo(p) - 5)
                .ToArray();
            if (plans.Length > 0)
            {
                Run(tracker, hoursAgo, s_now, plans);
            }
        }

        var persistent = tracker.Qualifying(s_now).PlanIds;
        Assert.Equal(25, persistent.Count);
        Assert.Equal(Enumerable.Range(21, 5).Concat(Enumerable.Range(11, 10)).Concat(Enumerable.Range(1, 10)).Select(p => (long)p).ToArray(), persistent.ToArray());

        var order = QueryStoreFetchSelection.OrderForFetch([], new SortedSet<long>(), persistent, cap: 100);
        Assert.Equal(QueryStoreFetchSelection.MaxPersistentPerRun, order.PersistentAdmitted.Count);
        Assert.Equal(new long[] { 21, 22, 23, 24, 25, 11, 12, 13, 14, 15 }, order.PersistentAdmitted.ToArray());
        Assert.Equal(order.PersistentAdmitted.ToArray(), order.Attempt.ToArray());
    }

    [Fact]
    public void CarriedDebtIsFetchedFirst_ThenThisRunsRankedPlans_ThenThePersistentAdds_WithinTheCap()
    {
        /* Debt carried in the order it was owed (50 before 40, which is not id order), this run's ranked plans 3 and 7 (and 40, already owed). */
        var carried = new long[] { 50, 40, 11 };
        var owed = new SortedSet<long> { 3, 7, 11, 40, 50 };
        var persistent = new long[] { 900, 800, 700 };

        var wide = QueryStoreFetchSelection.OrderForFetch(carried, owed, persistent, cap: 100);
        Assert.Equal(new long[] { 50, 40, 11, 3, 7, 900, 800, 700 }, wide.Attempt.ToArray());
        Assert.Equal(new long[] { 900, 800, 700 }, wide.PersistentAdmitted.ToArray());
        Assert.Equal(new long[] { 50, 40, 11, 3, 7 }, wide.Owed.ToArray());

        /* The cap leaves room for one persistent plan after the five owed: the debt and the ranked plans are never pushed out for them. */
        var tight = QueryStoreFetchSelection.OrderForFetch(carried, owed, persistent, cap: 6);
        Assert.Equal(new long[] { 50, 40, 11, 3, 7, 900 }, tight.Attempt.ToArray());

        /* A cap the owed set already fills takes none, and a cap below it cuts the ranked plans from the end, never the debt. */
        var full = QueryStoreFetchSelection.OrderForFetch(carried, owed, persistent, cap: 5);
        Assert.Equal(new long[] { 50, 40, 11, 3, 7 }, full.Attempt.ToArray());
        Assert.Empty(full.PersistentAdmitted);
        Assert.Equal(new long[] { 50, 40, 11, 3 }, QueryStoreFetchSelection.OrderForFetch(carried, owed, persistent, cap: 4).Attempt.ToArray());
    }

    /// <summary>#11365: the pending age starts at the interval that made the plan qualify (its sixth), not its first, so a steady plan does not read hours old on the run it joins the pending set.</summary>
    [Fact]
    public void APlanThatQualifiesOnThisRun_ReportsItsAgeFromTheSixthInterval_NotTheFirst()
    {
        var tracker = new QueryStorePersistentPlans();
        var hour0 = s_now.AddHours(-5);

        /* Intervals starting at hours 0 to 5; the run at hour 5 is the one that makes the sixth. */
        for (var hour = 0; hour <= 5; hour++)
        {
            Run(tracker, 5 - hour, hour0.AddHours(hour), 1);
        }

        tracker.MarkProbedMissing(1);
        var summary = tracker.Summarize(s_now);
        Assert.Equal(1, summary.Qualifying);
        Assert.Equal(s_now, summary.OldestQualifiedAt);

        /* A seventh interval does not move it: the age stays at the interval that made the plan qualify, not the newest. */
        var later = s_now.AddHours(1);
        Run(tracker, -1, later, 1);
        Assert.Equal(s_now, tracker.Summarize(later).OldestQualifiedAt);

        /* Plans that qualify at the same instant keep the first-sighting order (#11365 orders by qualification first): plan 2 was first seen at 8 hours back and plan 1 at 5, and both qualify at hour 0. */
        var order = new QueryStorePersistentPlans();
        foreach (var (plan, hoursAgo) in new[] { (1L, new[] { 5, 4, 3, 2, 1, 0 }), (2L, new[] { 8, 7, 6, 5, 4, 0 }) })
        {
            foreach (var hour in hoursAgo)
            {
                order.Observe(new[] { Row(plan, hour) }, s_now);
            }
        }

        Assert.Equal(new long[] { 2, 1 }, order.Qualifying(s_now).PlanIds.ToArray());
    }

    /// <summary>#11365: a backlog of 37 qualifying plans drains in four runs of at most ten, oldest first-seen first, and no plan that landed is offered again.</summary>
    [Fact]
    public void AnOversizedBacklog_DrainsInCeilingOfNOverTenRuns_OldestFirst_WithNoPlanOfferedAfterItLanded()
    {
        const int plans = 37;
        var tracker = new QueryStorePersistentPlans();

        /* Plan p was first seen 20 - (p % 15) hours back, so plans 1, 16 and 31 tie and the first-seen order is not plan id order (ties go to the lower plan id).
           The assertions compare against the order the tracker reports, not a hand-written one. Each plan is in six consecutive intervals. */
        for (var plan = 1; plan <= plans; plan++)
        {
            for (var i = 0; i < QueryStoreFetchSelection.PersistentMinIntervals; i++)
            {
                tracker.Observe(new[] { Row(plan, 20 - (plan % 15) - i) }, s_now);
            }

            tracker.MarkProbedMissing(plan);
        }

        var firstOrder = tracker.Qualifying(s_now).PlanIds.ToArray();
        Assert.Equal(plans, firstOrder.Length);

        var landed = new List<long>();
        var runs = 0;
        while (true)
        {
            var offered = tracker.Qualifying(s_now).PlanIds;
            if (offered.Count == 0)
            {
                break;
            }

            var admitted = QueryStoreFetchSelection.OrderForFetch([], new SortedSet<long>(), offered, cap: 100).PersistentAdmitted;
            Assert.InRange(admitted.Count, 1, QueryStoreFetchSelection.MaxPersistentPerRun);
            Assert.Empty(admitted.Intersect(landed));
            foreach (var id in admitted)
            {
                tracker.Forget(id);
                landed.Add(id);
            }

            runs++;
            Assert.True(runs <= 10, "the backlog must drain");
        }

        Assert.Equal((int)Math.Ceiling(plans / (double)QueryStoreFetchSelection.MaxPersistentPerRun), runs);
        Assert.Equal(firstOrder, landed.ToArray());
        Assert.Equal(0, tracker.Summarize(s_now).Qualifying);
    }

    /// <summary>
    /// #11365: a restart seed marks plans missing that no batch carries any more (they ran in six or more intervals before the restart and are idle now).
    /// The fetch offered a plan only when the run's batch held it, so such a head stayed pending, aging with the clock, while plans that did run drained.
    /// The runs here carry only a heavy plan, never one of the seeded plans: every seeded plan must still be offered and fetched, the head first, in
    /// ceiling(N / MaxPersistentPerRun) runs.
    /// </summary>
    [Fact]
    public void ASeededPlanThatNoBatchHoldsAnyMore_IsStillOffered_AndTheHeadIsFetchedOnTheFirstRun()
    {
        const int plans = 183;
        var tracker = new QueryStorePersistentPlans();

        /* Plan p is in six consecutive intervals that started 2 to 20 hours before the newest, so qualification times differ and are not in plan id order. */
        tracker.Seed(Enumerable.Range(1, plans).Select(p => SeedOf(p, Enumerable.Range(0, 6).Select(i => 2 + (p % 14) + i).ToArray())).ToList(), s_now);

        var summary = tracker.Summarize(s_now);
        Assert.Equal(plans, summary.Qualifying);
        var head = tracker.Qualifying(s_now).PlanIds[0];
        var headAge = summary.OldestQualifiedAt;
        Assert.NotNull(headAge);

        var landed = new List<long>();
        var runs = 0;
        while (tracker.Summarize(s_now).Qualifying > 0)
        {
            runs++;
            Assert.True(runs <= (int)Math.Ceiling(plans / (double)QueryStoreFetchSelection.MaxPersistentPerRun), "the backlog must drain in a bounded number of runs");

            /* The run's batch holds the heavy plan only: no seeded plan ran. Nothing is probed, so the probe reports no candidate. */
            var selection = Run(tracker, 0, s_now, Array.Empty<long>());
            var owed = QueryStoreFetchSelection.OwedPersistent(selection, new HashSet<long>());
            var admitted = QueryStoreFetchSelection.OrderForFetch([], new SortedSet<long>(), owed, cap: 100).PersistentAdmitted;
            Assert.InRange(admitted.Count, 1, QueryStoreFetchSelection.MaxPersistentPerRun);
            foreach (var id in admitted)
            {
                tracker.Forget(id);
                landed.Add(id);
            }

            if (runs == 1)
            {
                Assert.Equal(head, admitted[0]);
            }
        }

        Assert.Equal(plans, landed.Distinct().Count());
        Assert.Equal((int)Math.Ceiling(plans / (double)QueryStoreFetchSelection.MaxPersistentPerRun), runs);
    }

    /// <summary>#11365: the seeded plan's query reaches the fetch with it, so the text of an idle plan is fetched too.</summary>
    [Fact]
    public void ASeededPlanNoBatchHolds_CarriesItsQueryToTheFetch()
    {
        var tracker = new QueryStorePersistentPlans();
        tracker.Seed(new[] { SeedOf(7, 8, 7, 6, 5, 4, 3) }, s_now);

        var selection = Run(tracker, 0, s_now, Array.Empty<long>());
        Assert.Equal(new long[] { 7 }, QueryStoreFetchSelection.OwedPersistent(selection, new HashSet<long>()).ToArray());
        Assert.Equal(1007L, selection.PersistentQueryIds![7]);
    }

    /// <summary>#11365: a plan the store is not known to lack, and that is in no batch, is not offered: only the probe (or the seed's read) can say it is owed.</summary>
    [Fact]
    public void AnObservedPlanNoBatchHoldsAndNoProbeMarkedMissing_IsNotOffered()
    {
        var tracker = new QueryStorePersistentPlans();
        foreach (var hoursAgo in new[] { 8, 7, 6, 5, 4, 3 })
        {
            tracker.Observe(new[] { Row(7, hoursAgo) }, s_now);
        }

        var selection = Run(tracker, 0, s_now, Array.Empty<long>());
        Assert.Empty(QueryStoreFetchSelection.OwedPersistent(selection, new HashSet<long>()));
    }

    /// <summary>
    /// #11365: the pending age and the fetch order name the same plan. Plan 1 was first seen 20 hours back with a gap and qualified 3 hours back, plan 2 was first seen 10 hours
    /// back and qualified 5 hours back: counted from the first sighting plan 1 is the head, and the age (which counts from qualification) describes plan 2.
    /// </summary>
    [Fact]
    public void TheHeadOfTheFetchOrder_IsThePlanThePendingAgeDescribes()
    {
        var tracker = new QueryStorePersistentPlans();
        tracker.Seed(new[] { SeedOf(1, 20, 19, 18, 17, 16, 3), SeedOf(2, 10, 9, 8, 7, 6, 5) }, s_now);

        Assert.Equal(new long[] { 2, 1 }, tracker.Qualifying(s_now).PlanIds.ToArray());
        Assert.Equal(s_now.AddHours(-5), tracker.Summarize(s_now).OldestQualifiedAt);
    }

    /// <summary>#11365: a run whose batch is empty still offers the plans the store is known to lack, through the runner's selection, and owes nothing when there are none.</summary>
    [Fact]
    public async System.Threading.Tasks.Task ARunWithAnEmptyBatch_OffersASeededPlan_AndSelectsNothingWhenNoneIsOwed()
    {
        await using var postgres = Npgsql.NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=x;Password=x;Database=x");
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator(), queryStoreFetchTopN: () => 3);
        var server = new ServerRuntime { Config = new MonitoredServer { Name = "h", Host = "h" }, ConnectionString = "Server=h", Target = new CollectorTargetInfo { SqlMajorVersion = 16 }, StorageName = "h", ServerId = 1 };
        var context = new CollectorContext { ServerId = 1, ServerName = "h", CollectionTime = s_now, Deltas = new CollectorDeltaCalculator() };
        using var store = new Npgsql.NpgsqlConnection();

        Assert.Null(await runner.SelectQueryStoreFetchAsync(store, server, "db", context, new List<QueryStoreCollector.Row>(), default, default));

        runner.PersistentPlansFor(1, "db").Seed(new[] { SeedOf(7, 8, 7, 6, 5, 4, 3) }, s_now);
        var selection = await runner.SelectQueryStoreFetchAsync(store, server, "db", context, new List<QueryStoreCollector.Row>(), default, default);
        Assert.NotNull(selection);
        Assert.Equal(new long[] { 7 }, QueryStoreFetchSelection.OwedPersistent(selection, new HashSet<long>()).ToArray());
        Assert.Equal(new long[] { 7 }, selection.PersistentIdlePlanIds!.ToArray());
    }

    [Fact]
    public void AForgottenPlan_StopsCounting_AndAPlanThatRanksIsNeverTracked()
    {
        var tracker = new QueryStorePersistentPlans();
        for (var hoursAgo = 5; hoursAgo >= 0; hoursAgo--)
        {
            Run(tracker, hoursAgo, s_now, 1);
        }

        Assert.Equal(new long[] { 1 }, tracker.Qualifying(s_now).PlanIds.ToArray());
        tracker.Forget(1);
        Assert.Empty(tracker.Qualifying(s_now).PlanIds);

        /* Seen again in later intervals, it does not start a new count. Plan 9999 ranks every run, so it is not in the tracker at all. */
        for (var hoursAgo = 5; hoursAgo >= 0; hoursAgo--)
        {
            Run(tracker, hoursAgo, s_now, 1);
        }

        Assert.Empty(tracker.Qualifying(s_now).PlanIds);
    }

    private static QueryStorePersistentPlans.SeedPlan SeedOf(long plan, params int[] hoursAgo) =>
        new("db", plan, plan + 1000, hoursAgo.Select(h => ((long)(100_000 - h), s_now.AddHours(-h))).ToList());

    /* #11365: the seed lands after passes have already observed rows, so it merges into a live entry. */
    [Fact]
    public void ASeedThatLandsAfterAPassObservedAPlan_MergesTheIntervals_AndKeepsTheEarliestStartOfEach()
    {
        var tracker = new QueryStorePersistentPlans();
        Run(tracker, 1, s_now, 1);

        /* The seed holds the intervals 6 to 2 hours back, and its start for the interval 1 hour back is 20 minutes later than the pass's. That interval is the sixth
           distinct one, so it is the one that decides when the plan qualified. */
        var seedIntervals = new List<(long IntervalId, DateTime StartUtc)>(SeedOf(1, 6, 5, 4, 3, 2).Intervals)
        {
            (100_000 - 1, s_now.AddHours(-1).AddMinutes(20)),
        };
        tracker.Seed(new[] { new QueryStorePersistentPlans.SeedPlan("db", 1, 1001, seedIntervals) }, s_now);

        Assert.Equal(new long[] { 1 }, tracker.Qualifying(s_now).PlanIds.ToArray());
        var summary = tracker.Summarize(s_now);
        Assert.Equal(1, summary.Qualifying);
        Assert.Equal(s_now.AddHours(-1), summary.OldestQualifiedAt);
    }

    [Fact]
    public void ASeedThatLandsAfterAPlanWasForgotten_DoesNotReviveIt_WhetherOrNotTheTrackerHeldIt()
    {
        var tracker = new QueryStorePersistentPlans();
        Run(tracker, 1, s_now, 1);
        tracker.BeginSeedRead();

        /* Plan 1 had an entry and plan 2 had none: both were fetched or marked after the seed read began. Plan 3 was not touched. */
        tracker.Forget(1);
        tracker.Forget(2);

        tracker.Seed(new[] { SeedOf(1, 5, 4, 3, 2, 1, 0), SeedOf(2, 5, 4, 3, 2, 1, 0), SeedOf(3, 5, 4, 3, 2, 1, 0) }, s_now);

        Assert.Equal(new long[] { 3 }, tracker.Qualifying(s_now).PlanIds.ToArray());
        Assert.Equal(1, tracker.Summarize(s_now).Qualifying);
    }

    [Fact]
    public void AForgetBeforeTheSeedRead_OrAfterTheSeedEnded_IsNotRemembered()
    {
        var tracker = new QueryStorePersistentPlans();

        /* Before BeginSeedRead nothing is noted: a plan the tracker never held, forgotten then, leaves no tombstone, as before the seed. */
        tracker.Forget(2);
        tracker.BeginSeedRead();
        tracker.Seed(new[] { SeedOf(2, 5, 4, 3, 2, 1, 0) }, s_now);
        Assert.Equal(new long[] { 2 }, tracker.Qualifying(s_now).PlanIds.ToArray());

        /* After the seed read ended (a failed seed ends it) the note is off, so the set does not grow with every fetched plan. */
        tracker.BeginSeedRead();
        tracker.EndSeedRead();
        tracker.Forget(4);
        tracker.Seed(new[] { SeedOf(4, 5, 4, 3, 2, 1, 0) }, s_now);
        Assert.Equal(new long[] { 2, 4 }, tracker.Qualifying(s_now).PlanIds.OrderBy(p => p).ToArray());
    }
}
