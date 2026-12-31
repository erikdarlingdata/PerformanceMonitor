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
using System.Linq;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// One group of the Wait Pile-up read (#10153): active requests in one <c>query_snapshots</c> collection on one wait
/// type and database, grouped by database so excluded databases need no second read.
/// </summary>
/// <param name="CollectionTime">The snapshot's <c>collection_time</c> (naive UTC), the run's start.</param>
/// <param name="WaitType">The trimmed wait type, never null: requests not waiting are not read.</param>
/// <param name="DatabaseName">The database, or null when the snapshot had none.</param>
/// <param name="Requests">Active requests in the group.</param>
public sealed record WaitPileupCount(DateTime CollectionTime, string WaitType, string? DatabaseName, int Requests);

/// <summary>
/// The Wait Pile-up alert's whole read (#10153), with no judgment (<see cref="IAlertReadAdapter.GetWaitPileupWindowAsync"/>).
/// </summary>
/// <param name="RunTimes">Every successful <c>query_snapshots</c> run in the lookback, from the collection log: the
/// only proof a run with no active request happened.</param>
/// <param name="Counts">Waiting rows from <see cref="WaitPileupEvaluator.CountsFloor"/> on, grouped per
/// (collection_time, wait_type, database_name).</param>
/// <param name="PartialPasses">The runs that did not read every database (#13698), by their collection time. Null or empty: every run is
/// the whole server.</param>
public sealed record WaitPileupWindow(
    IReadOnlyList<DateTime> RunTimes, IReadOnlyList<WaitPileupCount> Counts, IReadOnlyList<SnapshotPassReach.PartialPass>? PartialPasses = null)
{
    /// <summary>A read that found no run and no row.</summary>
    public static WaitPileupWindow Empty { get; } = new(Array.Empty<DateTime>(), Array.Empty<WaitPileupCount>());
}

/// <summary>
/// One active request on a piled-up wait, for the card's detail (#10153): the requests of the newest judged collection on the
/// firing wait types. Read only when the alert fires.
/// </summary>
public sealed record WaitPileupRequest(
    string WaitType,
    string? DatabaseName,
    string? LoginName,
    string? ProgramName,
    string? QueryHash,
    string? QueryText,
    long ElapsedMs);

/// <summary>
/// The last capture of a database the newest judged run did not read (#13698), when it takes part in the newest counts.
/// </summary>
/// <param name="CollectionTime">The capture's <c>collection_time</c>.</param>
/// <param name="DatabaseName">The database.</param>
/// <param name="WaitTypes">The wait types it adds requests to.</param>
public sealed record WaitPileupLastCapture(DateTime CollectionTime, string DatabaseName, IReadOnlyCollection<string> WaitTypes);

/// <summary>One wait type in one database, for the card's read of an older capture (#13775).</summary>
public sealed record WaitPileupPair(string WaitType, string DatabaseName);

/// <summary>
/// A database a judged run did not read and no other capture can stand for (#13775): the reading alone cannot judge its waits.
/// </summary>
/// <param name="DatabaseName">The database.</param>
/// <param name="FewestRequests">Per wait type, its fewest requests in the runs in reach that did read it. Null when none did.</param>
public sealed record WaitPileupUnreadDatabase(string DatabaseName, IReadOnlyDictionary<string, int>? FewestRequests);

/// <summary>One database's share of an open Wait Pile-up alert (#13775).</summary>
/// <param name="WaitType">The wait type that held the bar.</param>
/// <param name="DatabaseName">The database, empty when the snapshot had none.</param>
/// <param name="Requests">Its requests as last seen, the fewest of the runs that read it when only some did.</param>
/// <param name="JudgedAt">The last evaluation in which the wait type held the bar with this database judged. The stale limit starts there.</param>
/// <param name="ReadAt">The last evaluation that could judge the database.</param>
public sealed record WaitPileupShare(string WaitType, string DatabaseName, int Requests, DateTime JudgedAt, DateTime ReadAt);

/// <summary>
/// The runs <see cref="WaitPileupEvaluator.Read"/> judged and the requests per wait type in each.
/// </summary>
/// <param name="RunCount">Runs covered.</param>
/// <param name="SpanMinutes">Whole minutes from the oldest run to the evaluation, at least 1.</param>
/// <param name="NewestRunTime">The newest run (naive UTC, log time), the fresh-sample guard.</param>
/// <param name="NewestCollectionTime">That run's snapshot <c>collection_time</c>, or null when it stored no waiting
/// request. The detail read takes this collection, and <paramref name="LastCaptures"/> for the databases it lacks.</param>
/// <param name="FewestRequests">Per wait type, the fewest requests in any run (absent counts 0). The bars compare
/// with this.</param>
/// <param name="NewestRequests">Per wait type, the requests in the newest run, with those of <paramref name="LastCaptures"/>.</param>
/// <param name="LastCaptures">The databases the newest run did not read, each at its own last capture.</param>
/// <param name="NewestByDatabase">The parts of <paramref name="NewestRequests"/>, per wait type and database.</param>
/// <param name="UnreadDatabases">The databases this reading cannot judge, excluded ones left out.</param>
public sealed record WaitPileupReading(
    int RunCount,
    int SpanMinutes,
    DateTime NewestRunTime,
    DateTime? NewestCollectionTime,
    IReadOnlyDictionary<string, int> FewestRequests,
    IReadOnlyDictionary<string, int> NewestRequests,
    IReadOnlyList<WaitPileupLastCapture> LastCaptures,
    IReadOnlyList<(string WaitType, string DatabaseName, int Requests)> NewestByDatabase,
    IReadOnlyList<WaitPileupUnreadDatabase> UnreadDatabases);

/// <summary>
/// Grades the Wait Pile-up alert (#10153): many active requests on one server waiting on the same wait type in every
/// <c>query_snapshots</c> collection over the window.
/// <para>If <see cref="MinimumRuns"/> or more runs fall in the window those are judged, else the newest 3 when all
/// fall inside <see cref="RunnableQueueEvaluator.FallbackWindowOfTimes"/>. Otherwise there is no evaluation: no fire
/// and no clear.</para>
/// <para>Lite logs a run at start and Darling at end, so each run takes the snapshot collection nearest to it within
/// <see cref="MatchTolerance"/>. No match counts 0. A wait fires on its fewest requests across the runs.</para>
/// <para>A run that did not read a database (#13698) is left out for that database: it counts there the fewest requests of the runs that did
/// read it. See <see cref="AddMissedDatabases"/>.</para>
/// <para>Not counted: <see cref="ExcludedWaitTypes"/>, <see cref="ExcludedWaitTypePrefixes"/>, excluded databases,
/// the monitor's own sessions.</para>
/// </summary>
public static class WaitPileupEvaluator
{
    /// <summary>The metric name on the alert row, the mute rule, the cooldown and the history grids.</summary>
    public const string MetricName = "Wait Pile-up";

    /// <summary>The resolution row's title.</summary>
    public const string ClearedTitle = "Wait Pile-up Cleared";

    /// <summary>The collector the read takes the runs of.</summary>
    public const string CollectorName = "query_snapshots";

    /// <summary>Shipped Warning bar: active requests on one wait type, in every judged run.</summary>
    public const int DefaultWarningRequests = 10;

    /// <summary>Shipped Critical bar: twice the Warning bar.</summary>
    public const int DefaultCriticalRequests = 20;

    /// <summary>Shipped window, in minutes. At the 1-minute default cadence it holds 5 runs.</summary>
    public const int DefaultWindowMinutes = 5;

    /// <summary>The bounds of the window setting. The bottom keeps 3 runs at the 1-minute cadence; the top is the read lookback.</summary>
    public const int MinWindowMinutes = 3;
    public const int MaxWindowMinutes = ReadLookbackMinutes;

    /// <summary>The fewest runs that make an evaluation: one busy snapshot must not page.</summary>
    public const int MinimumRuns = 3;

    /// <summary>How far back the read looks, in minutes: Runnable Queue's lookback, which holds the widest fallback window and shows the cadence.</summary>
    public const int ReadLookbackMinutes = RunnableQueueEvaluator.ReadLookbackMinutes;

    /// <summary>A standing alert with no evaluation for this many minutes is resolved, with the reason stated (Runnable Queue's rule).</summary>
    public const int StaleIncidentMinutes = RunnableQueueEvaluator.StaleIncidentMinutes;

    /// <summary>How many requests the detail read returns at most. The counts on the card come from the window read, so a cap only shortens the lists, as long as the read leaves out the alert's excluded databases inside the query and caps each wait type on its own (#10752): the cap then counts only rows the card can show.</summary>
    public const int DetailMaxRows = 500;

    /// <summary>How many entries each detail list (statements, databases, logins, programs) shows.</summary>
    public const int DetailTopCount = 3;

    /// <summary>
    /// Waits that are normal for a request to sit on, matched exactly. The same names the Long-Running Query noise filters drop, plus the
    /// sleeps of the system sessions that can carry a user session id.
    /// </summary>
    public static IReadOnlyList<string> ExcludedWaitTypes { get; } =
    [
        "WAITFOR",
        "BROKER_RECEIVE_WAITFOR",
        "SP_SERVER_DIAGNOSTICS_SLEEP",
        "XE_LIVE_TARGET_TVF",
        "BACKUPTHREAD",
        "BACKUPIO",
    ];

    /// <summary>Waits left out by prefix.</summary>
    public static IReadOnlyList<string> ExcludedWaitTypePrefixes { get; } =
    [
        /* Lock waits are the Blocking alert's: counting them here would page twice for one blocking chain.
           Remove this line to count lock waits as well. */
        "LCK_M_",
    ];

    /// <summary>True when a request on <paramref name="waitType"/> is not counted.</summary>
    public static bool IsExcludedWait(string? waitType)
    {
        var wait = waitType?.Trim();
        if (string.IsNullOrEmpty(wait))
        {
            return true;
        }

        foreach (var excluded in ExcludedWaitTypes)
        {
            if (string.Equals(wait, excluded, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        foreach (var prefix in ExcludedWaitTypePrefixes)
        {
            if (wait.StartsWith(prefix, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>The clamp both stores apply on read: the Warning bar is at least 1 and the Critical bar never below it.</summary>
    public static (int Warning, int Critical) ClampBars(int warning, int critical) => RunnableQueueEvaluator.ClampBars(warning, critical);

    /// <summary>The window setting clamped to <see cref="MinWindowMinutes"/>..<see cref="MaxWindowMinutes"/>.</summary>
    public static int ClampWindow(int windowMinutes) => Math.Clamp(windowMinutes, MinWindowMinutes, MaxWindowMinutes);

    /// <summary>
    /// Applies the window rule to <paramref name="window"/> at evaluation time <paramref name="now"/> (naive UTC, the clock of the stored times). Null is
    /// "not observed": the engine then neither fires nor clears. <paramref name="excludedDatabases"/> is the shared excluded-database list.
    /// </summary>
    public static WaitPileupReading? Read(WaitPileupWindow? window, DateTime now, int windowMinutes, IReadOnlyList<string>? excludedDatabases)
    {
        if (window is null || window.RunTimes.Count < MinimumRuns)
        {
            return null;
        }

        var runs = window.RunTimes.Distinct().OrderByDescending(t => t).ToList();
        var used = JudgedRuns(runs, now, windowMinutes);
        if (used is null)
        {
            return null;
        }

        /* The counts of each snapshot collection, after the exclusions. A collection whose every row is excluded still exists: it was
           stored, so its run is matched to it and counts 0, rather than left to match a neighbour's collection. */
        var perCollection = new Dictionary<DateTime, Dictionary<string, int>>();
        foreach (var count in window.Counts)
        {
            if (!perCollection.TryGetValue(count.CollectionTime, out var waits))
            {
                waits = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
                perCollection[count.CollectionTime] = waits;
            }

            if (!IsCounted(count, excludedDatabases))
            {
                continue;
            }

            var wait = count.WaitType.Trim();
            waits[wait] = waits.TryGetValue(wait, out var sum) ? sum + count.Requests : count.Requests;
        }

        /* A run that read only quiet databases stored no row, and its record is what says which ones it read. */
        foreach (var pass in window.PartialPasses ?? [])
        {
            perCollection.TryAdd(pass.CollectionTime, new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase));
        }

        /* Each judged run takes its nearest collection inside the tolerance; a run with none stored no waiting request. A collection
           newer than the newest run by more than the tolerance belongs to a run not logged yet, and is matched by no run. A collection
           matches one run only, the run nearest to it (#10751): Lite starts an extra run each time a server tab opens, and a run that
           finds nothing waiting stores no collection, so a close run must not reuse its neighbour's busy collection. */
        var tolerance = MatchTolerance(runs);
        var collections = perCollection.Keys.OrderBy(t => t).ToList();
        var runsAscending = runs.OrderBy(t => t).ToList();
        var empty = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
        /* Each collection goes to its nearest run first, then each judged run takes the nearest collection it owns. A run whose nearest
           collection belongs to a neighbour still finds its own next-nearest one (#10751): runs at T and T+200 ms with collections at
           T+20 ms and T+450 ms give T+20 to the first run and T+450 to the second, rather than leaving the second with nothing. */
        var owned = new Dictionary<DateTime, List<DateTime>>();
        foreach (var collection in collections)
        {
            var owner = NearestRun(runsAscending, collection);
            if (!owned.TryGetValue(owner, out var list))
            {
                list = [];
                owned[owner] = list;
            }

            list.Add(collection);
        }

        DateTime? CollectionOf(DateTime run) => owned.TryGetValue(run, out var own) ? NearestCollection(own, run, tolerance) : null;
        var matched = used.Select(CollectionOf).ToList();
        var usedCounts = matched.Select(c => c is { } t ? perCollection[t] : empty).ToList();
        var newestRequests = new Dictionary<string, int>(usedCounts[0], StringComparer.OrdinalIgnoreCase);
        var newestByDatabase = window.Counts
            .Where(c => c.CollectionTime == matched[0] && IsCounted(c, excludedDatabases))
            .Select(c => (WaitType: c.WaitType.Trim(), DatabaseName: c.DatabaseName ?? "", c.Requests))
            .ToList();
        var unread = new List<WaitPileupUnreadDatabase>();
        var lastCaptures = window.PartialPasses is { Count: > 0 }
            ? AddMissedDatabases(window, excludedDatabases, runs, used, CollectionOf, usedCounts, newestRequests, newestByDatabase, unread)
            : [];

        /* A wait type has to be in every judged run, so the candidates are the newest run's wait types. */
        var fewest = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
        foreach (var (wait, newestCount) in usedCounts[0])
        {
            var min = newestCount;
            foreach (var runCounts in usedCounts.Skip(1))
            {
                min = Math.Min(min, runCounts.TryGetValue(wait, out var c) ? c : 0);
            }

            if (min > 0)
            {
                fewest[wait] = min;
            }
        }

        var span = (int)Math.Round((now - used[^1]).TotalMinutes, MidpointRounding.AwayFromZero);

        return new WaitPileupReading(
            used.Count,
            Math.Max(1, span),
            used[0],
            matched[0],
            fewest,
            newestRequests,
            lastCaptures,
            newestByDatabase,
            unread);
    }

    private static bool IsCounted(WaitPileupCount count, IReadOnlyList<string>? excludedDatabases) =>
        count.Requests > 0 && !IsExcludedWait(count.WaitType)
        && !IsExcludedDatabase(count.DatabaseName, excludedDatabases);

    private static bool IsExcludedDatabase(string? database, IReadOnlyList<string>? excludedDatabases) =>
        excludedDatabases is { Count: > 0 } && DatabaseNamePattern.MatchesAnyTrimmed(excludedDatabases, database);

    /// <summary>
    /// Adds to each judged run the databases it did not read (#13698), each with its fewest requests in <see cref="MinimumRuns"/> or more runs that
    /// did, older ones included, one at most <see cref="SnapshotPassReach.LastCaptureMinutes"/> away: a copy of one busy snapshot never pages.
    /// Any other counts nothing and goes to <paramref name="unread"/> (#13775), so its absence is not taken for the end of its waits.
    /// </summary>
    private static List<WaitPileupLastCapture> AddMissedDatabases(
        WaitPileupWindow window, IReadOnlyList<string>? excludedDatabases, List<DateTime> runs, List<DateTime> used,
        Func<DateTime, DateTime?> collectionOf, List<Dictionary<string, int>> usedCounts, Dictionary<string, int> newestRequests,
        List<(string WaitType, string DatabaseName, int Requests)> newestByDatabase, List<WaitPileupUnreadDatabase> unread)
    {
        var lastCaptures = new List<WaitPileupLastCapture>();
        var missedAt = window.PartialPasses!
            .GroupBy(p => p.CollectionTime)
            .ToDictionary(g => g.Key, g => g.SelectMany(p => p.Missed).ToHashSet(StringComparer.OrdinalIgnoreCase));
        bool Missed(DateTime run, string database) =>
            collectionOf(run) is { } at && missedAt.TryGetValue(at, out var missed) && missed.Contains(database);

        var databases = used
            .SelectMany(r => collectionOf(r) is { } at && missedAt.TryGetValue(at, out var missed) ? missed : [])
            .ToHashSet(StringComparer.OrdinalIgnoreCase);
        if (databases.Count == 0)
        {
            return lastCaptures;
        }

        var limit = TimeSpan.FromMinutes(SnapshotPassReach.LastCaptureMinutes);
        var older = runs.Where(r => r < used[^1] && r >= used[^1] - limit).ToList();
        var rowsOf = window.Counts
            .Where(c => c.DatabaseName is not null && databases.Contains(c.DatabaseName) && IsCounted(c, excludedDatabases))
            .ToLookup(c => c.DatabaseName!, StringComparer.OrdinalIgnoreCase);
        /* A database without a row is visited too: it was quiet, or no run in reach read it. */
        foreach (var name in databases.Where(d => !IsExcludedDatabase(d, excludedDatabases)))
        {
            var rows = rowsOf[name];
            /* The stored spelling, which the card's read compares with. */
            var database = rows.FirstOrDefault()?.DatabaseName ?? name;
            /* Newest first. */
            var readBy = used.Where(r => !Missed(r, database)).ToList();
            readBy.AddRange(older.Where(r => !Missed(r, database)).Take(Math.Max(0, MinimumRuns - readBy.Count)));
            if (readBy.Count == 0)
            {
                unread.Add(new WaitPileupUnreadDatabase(database, null));
                continue;
            }

            var byCollection = rows.ToLookup(c => c.CollectionTime);
            Dictionary<string, int> WaitsOf(DateTime run) => (collectionOf(run) is { } at ? byCollection[at] : [])
                .GroupBy(c => c.WaitType.Trim(), StringComparer.OrdinalIgnoreCase)
                .ToDictionary(g => g.Key, g => g.Sum(c => c.Requests), StringComparer.OrdinalIgnoreCase);

            var newest = WaitsOf(readBy[0]);
            var fewest = new Dictionary<string, int>(newest, StringComparer.OrdinalIgnoreCase);
            foreach (var waits in readBy.Skip(1).Select(WaitsOf))
            {
                foreach (var wait in fewest.Keys.ToList())
                {
                    fewest[wait] = Math.Min(fewest[wait], waits.GetValueOrDefault(wait));
                }
            }

            if (readBy.Count < MinimumRuns)
            {
                unread.Add(new WaitPileupUnreadDatabase(database, fewest));
                continue;
            }

            var piled = fewest.Where(f => f.Value > 0).ToList();
            if (piled.Count == 0)
            {
                continue;
            }

            var outOfReach = false;
            for (var i = 0; i < used.Count; i++)
            {
                if (!Missed(used[i], database))
                {
                    continue;
                }

                if (!readBy.Any(r => (r - used[i]).Duration() <= limit))
                {
                    outOfReach = true;
                    continue;
                }

                var counts = new Dictionary<string, int>(usedCounts[i], StringComparer.OrdinalIgnoreCase);
                foreach (var (wait, requests) in piled)
                {
                    counts[wait] = counts.GetValueOrDefault(wait) + requests;
                }

                usedCounts[i] = counts;
                if (i == 0)
                {
                    foreach (var (wait, _) in piled)
                    {
                        newestRequests[wait] = newestRequests.GetValueOrDefault(wait) + newest[wait];
                        newestByDatabase.Add((wait, database, newest[wait]));
                    }

                    lastCaptures.Add(new WaitPileupLastCapture(collectionOf(readBy[0])!.Value, database, piled.Select(p => p.Key).ToList()));
                }
            }

            if (outOfReach)
            {
                unread.Add(new WaitPileupUnreadDatabase(database, fewest));
            }
        }

        return lastCaptures;
    }

    /// <summary>
    /// The oldest <c>collection_time</c> <see cref="Read"/> can match at <paramref name="now"/>, where the adapters floor the counts read
    /// (#10153): the oldest judged run less <see cref="MatchTolerance"/>, and <see cref="SnapshotPassReach.LastCaptureMinutes"/> earlier
    /// when a judged run is in <paramref name="partialPasses"/> (#13698). Null when <see cref="Read"/> makes no evaluation.
    /// </summary>
    public static DateTime? CountsFloor(
        IReadOnlyList<DateTime> runTimes, DateTime now, int windowMinutes, IReadOnlyList<SnapshotPassReach.PartialPass>? partialPasses = null)
    {
        var runs = runTimes.Distinct().OrderByDescending(t => t).ToList();
        var used = JudgedRuns(runs, now, windowMinutes);
        if (used is null)
        {
            return null;
        }

        var floor = used[^1] - MatchTolerance(runs);
        return partialPasses?.Any(p => p.CollectionTime >= floor) == true ? floor.AddMinutes(-SnapshotPassReach.LastCaptureMinutes) : floor;
    }

    /* The runs the window rule judges at now, newest first, or null when there is no evaluation. runs is distinct and newest first. */
    private static List<DateTime>? JudgedRuns(List<DateTime> runs, DateTime now, int windowMinutes)
    {
        if (runs.Count < MinimumRuns)
        {
            return null;
        }

        var primaryFloor = now.AddMinutes(-ClampWindow(windowMinutes));
        var used = runs.Where(r => r >= primaryFloor).ToList();
        if (used.Count < MinimumRuns)
        {
            used = runs.Take(MinimumRuns).ToList();
            if (used[^1] < now.AddMinutes(-RunnableQueueEvaluator.FallbackWindowOfTimes(runs)))
            {
                return null;
            }
        }

        return used;
    }

    /// <summary>
    /// How far a snapshot collection may sit from its run's start and still be that run's: half the cadence (the median
    /// run gap, <see cref="RunnableQueueEvaluator.MedianGapOfTimes"/>), so a run does not reach its neighbour's collection.
    /// 30 seconds when the runs show no cadence.
    /// </summary>
    public static TimeSpan MatchTolerance(IReadOnlyList<DateTime> runTimes)
    {
        var gap = RunnableQueueEvaluator.MedianGapOfTimes(runTimes);
        return gap is > 0 ? TimeSpan.FromMinutes(gap.Value / 2) : TimeSpan.FromSeconds(30);
    }

    /* The run nearest to the collection. Runs are ascending and distinct; a tie goes to the run stamped at or after the collection, so a
       collection stamped a moment before its own run stays that run's. */
    private static DateTime NearestRun(List<DateTime> runsAscending, DateTime collection)
    {
        var index = runsAscending.BinarySearch(collection);
        if (index >= 0)
        {
            return runsAscending[index];
        }

        index = ~index;
        if (index >= runsAscending.Count)
        {
            return runsAscending[^1];
        }

        if (index == 0)
        {
            return runsAscending[0];
        }

        var before = runsAscending[index - 1];
        var after = runsAscending[index];
        return collection - before < after - collection ? before : after;
    }

    /* The collection nearest to the run within the tolerance, or null. Collections are ascending. */
    private static DateTime? NearestCollection(List<DateTime> collections, DateTime run, TimeSpan tolerance)
    {
        DateTime? best = null;
        var bestDistance = TimeSpan.MaxValue;
        var index = collections.BinarySearch(run);
        if (index < 0)
        {
            index = ~index;
        }

        foreach (var candidate in new[] { index - 1, index })
        {
            if (candidate < 0 || candidate >= collections.Count)
            {
                continue;
            }

            var distance = (collections[candidate] - run).Duration();
            if (distance <= tolerance && distance < bestDistance)
            {
                best = collections[candidate];
                bestDistance = distance;
            }
        }

        return best;
    }

    /// <summary>
    /// Grades every wait type of <paramref name="reading"/> against the bars, worst first (Critical before Warning, then the most requests, then the
    /// name). Empty when no wait type reached the Warning bar or there is no reading.
    /// </summary>
    public static IReadOnlyList<Finding> Evaluate(WaitPileupReading? reading, int warningRequests, int criticalRequests)
    {
        if (reading is null)
        {
            return Array.Empty<Finding>();
        }

        var (warning, critical) = ClampBars(warningRequests, criticalRequests);
        var findings = new List<Finding>();
        foreach (var (wait, fewest) in reading.FewestRequests)
        {
            if (fewest < warning)
            {
                continue;
            }

            var severity = fewest >= critical ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning;
            findings.Add(new Finding(
                wait,
                severity,
                fewest,
                reading.NewestRequests.TryGetValue(wait, out var newest) ? newest : fewest,
                severity == AlertSeverityLevel.Critical ? critical : warning,
                reading.RunCount,
                reading.SpanMinutes,
                reading.NewestRunTime));
        }

        return findings
            .OrderByDescending(f => f.Severity == AlertSeverityLevel.Critical)
            .ThenByDescending(f => f.FewestRequests)
            .ThenBy(f => f.WaitType, StringComparer.OrdinalIgnoreCase)
            .ToList();
    }

    /// <summary>
    /// The shares of an open alert after <paramref name="reading"/> (#13775): those of <paramref name="findings"/>, and those of a wait type in
    /// <paramref name="open"/> that could hold <paramref name="warningRequests"/> with its share in the databases the reading cannot judge.
    /// Empty when no wait type holds the bar.
    /// </summary>
    public static IReadOnlyList<WaitPileupShare> OpenShares(
        IReadOnlyList<WaitPileupShare> open, WaitPileupReading reading, IReadOnlyList<Finding> findings, int warningRequests, DateTime now)
    {
        var firing = findings.Select(f => f.WaitType).ToHashSet(StringComparer.OrdinalIgnoreCase);
        var seen = reading.NewestByDatabase
            .GroupBy(n => (Wait: n.WaitType.ToUpperInvariant(), Database: n.DatabaseName.ToUpperInvariant()))
            .Select(g => new WaitPileupShare(g.First().WaitType, g.First().DatabaseName, g.Sum(n => n.Requests), now, now))
            .ToList();
        var shares = seen.Where(s => firing.Contains(s.WaitType)).ToList();
        if (open.Count == 0 || reading.UnreadDatabases.Count == 0)
        {
            return shares;
        }

        var unread = reading.UnreadDatabases.ToDictionary(u => u.DatabaseName, StringComparer.OrdinalIgnoreCase);
        var kept = open
            .Where(o => unread.ContainsKey(o.DatabaseName) && !shares.Any(s => SameShare(s, o)))
            .Select(o => unread[o.DatabaseName].FewestRequests is { } fewest ? o with { Requests = fewest.GetValueOrDefault(o.WaitType) } : o)
            .Where(o => o.Requests > 0)
            .GroupBy(o => o.WaitType, StringComparer.OrdinalIgnoreCase)
            .Where(g => firing.Contains(g.Key) || HoldsBar(g, reading, warningRequests))
            .ToList();
        foreach (var wait in kept)
        {
            shares.AddRange(wait);
            if (!firing.Contains(wait.Key))
            {
                /* The databases it did read may be the next ones to go unread. Their limit runs from the last time the wait type held the bar. */
                var judgedAt = wait.Max(o => o.JudgedAt);
                shares.AddRange(seen
                    .Where(s => string.Equals(s.WaitType, wait.Key, StringComparison.OrdinalIgnoreCase) && !unread.ContainsKey(s.DatabaseName))
                    .Select(s => s with { JudgedAt = open.FirstOrDefault(o => SameShare(o, s))?.JudgedAt ?? judgedAt }));
            }
        }

        return shares;
    }

    /// <summary>
    /// True when a wait type of <paramref name="shares"/> could still hold the bar without the shares unjudged for
    /// <see cref="StaleIncidentMinutes"/>. A null <paramref name="reading"/> asks only whether a share is younger than that.
    /// </summary>
    public static bool StaysOpen(IReadOnlyList<WaitPileupShare> shares, WaitPileupReading? reading, int warningRequests, DateTime now)
    {
        var unread = reading?.UnreadDatabases.Select(u => u.DatabaseName).ToHashSet(StringComparer.OrdinalIgnoreCase);
        return shares
            .Where(s => now - s.JudgedAt < TimeSpan.FromMinutes(StaleIncidentMinutes) && unread?.Contains(s.DatabaseName) != false)
            .GroupBy(s => s.WaitType, StringComparer.OrdinalIgnoreCase)
            .Any(g => reading is null || HoldsBar(g, reading, warningRequests));
    }

    /* The shares are those of unread databases, the reading's own figure holds the others. Runs that read different ones of them can count
       requests twice: the alert then stays open longer, at most to the stale limit. */
    private static bool HoldsBar(IGrouping<string, WaitPileupShare> shares, WaitPileupReading reading, int warningRequests) =>
        shares.Sum(s => s.Requests) + reading.FewestRequests.GetValueOrDefault(shares.Key) >= ClampBars(warningRequests, warningRequests).Warning;

    private static bool SameShare(WaitPileupShare a, WaitPileupShare b) =>
        string.Equals(a.WaitType, b.WaitType, StringComparison.OrdinalIgnoreCase)
        && string.Equals(a.DatabaseName, b.DatabaseName, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// The summary sentence: "19 or more active requests waiting on CLR_MANUAL_EVENT in each of the last 5 collections (5 minutes)."
    /// </summary>
    public static string Summary(string waitType, int fewestRequests, int runCount, int spanMinutes) =>
        string.Create(CultureInfo.InvariantCulture,
            $"{fewestRequests} or more active requests waiting on {waitType} in each of the last {runCount} collections ({spanMinutes} minute{(spanMinutes == 1 ? "" : "s")}).");

    /// <summary>One wait type over a bar.</summary>
    /// <param name="WaitType">The wait type.</param>
    /// <param name="Severity">Warning, or Critical at the Critical bar.</param>
    /// <param name="FewestRequests">The fewest requests in any judged run, the figure graded.</param>
    /// <param name="NewestRequests">Requests in the newest judged run.</param>
    /// <param name="BarCrossed">The bar of <paramref name="Severity"/>.</param>
    /// <param name="RunCount">Runs judged.</param>
    /// <param name="SpanMinutes">Whole minutes from the oldest judged run to the evaluation.</param>
    /// <param name="NewestRunTime">The newest judged run (naive UTC).</param>
    public sealed record Finding(
        string WaitType,
        AlertSeverityLevel Severity,
        int FewestRequests,
        int NewestRequests,
        int BarCrossed,
        int RunCount,
        int SpanMinutes,
        DateTime NewestRunTime)
    {
        /// <summary>The summary sentence for the alert.</summary>
        public string Summary => WaitPileupEvaluator.Summary(WaitType, FewestRequests, RunCount, SpanMinutes);

        /// <summary>The "current value" text the alert row shows.</summary>
        public string CurrentValueText =>
            string.Create(CultureInfo.InvariantCulture, $"{FewestRequests} requests on {WaitType}");

        /// <summary>The "threshold" text the alert row shows.</summary>
        public string ThresholdText =>
            string.Create(CultureInfo.InvariantCulture, $"{BarCrossed} requests");
    }

    /// <summary>The card's detail for one firing wait type, from the newest run's requests.</summary>
    /// <param name="WaitType">The wait type.</param>
    /// <param name="Requests">Requests the detail read returned.</param>
    /// <param name="LongestElapsedMs">The longest elapsed time among them.</param>
    /// <param name="TopStatements">By request count: query hash (or text), count and one sample.</param>
    /// <param name="TopDatabases">Databases by request count.</param>
    /// <param name="TopLogins">Logins by request count.</param>
    /// <param name="TopPrograms">Client programs by request count.</param>
    public sealed record Detail(
        string WaitType,
        int Requests,
        long LongestElapsedMs,
        IReadOnlyList<(string Name, int Count, string? SampleText)> TopStatements,
        IReadOnlyList<(string Name, int Count)> TopDatabases,
        IReadOnlyList<(string Name, int Count)> TopLogins,
        IReadOnlyList<(string Name, int Count)> TopPrograms);

    /// <summary>
    /// Groups the detail read's requests on <paramref name="waitType"/> into the card's lists (<see cref="DetailTopCount"/> each, most requests first,
    /// then the name). Requests in an excluded database are left out, as in the count. Null when none of the requests is on the wait.
    /// </summary>
    public static Detail? BuildDetail(string waitType, IReadOnlyList<WaitPileupRequest> requests, IReadOnlyList<string>? excludedDatabases)
    {
        var mine = requests
            .Where(r => string.Equals(r.WaitType?.Trim(), waitType, StringComparison.OrdinalIgnoreCase))
            .Where(r => excludedDatabases is not { Count: > 0 } || !DatabaseNamePattern.MatchesAnyTrimmed(excludedDatabases, r.DatabaseName))
            .ToList();
        if (mine.Count == 0)
        {
            return null;
        }

        static List<(string Name, int Count)> Top(IEnumerable<string?> names) =>
            names
                .Select(n => string.IsNullOrWhiteSpace(n) ? "(none)" : n.Trim())
                .GroupBy(n => n, StringComparer.OrdinalIgnoreCase)
                .Select(g => (g.Key, g.Count()))
                .OrderByDescending(g => g.Item2)
                .ThenBy(g => g.Key, StringComparer.OrdinalIgnoreCase)
                .Take(DetailTopCount)
                .ToList();

        var statements = mine
            .GroupBy(r => !string.IsNullOrWhiteSpace(r.QueryHash) ? r.QueryHash!.Trim() : (r.QueryText ?? "").Trim(), StringComparer.OrdinalIgnoreCase)
            .Select(g => (Name: g.Key.Length == 0 ? "(no text)" : g.Key, Count: g.Count(), SampleText: g.Select(r => r.QueryText).FirstOrDefault(t => !string.IsNullOrWhiteSpace(t))))
            .OrderByDescending(g => g.Count)
            .ThenBy(g => g.Name, StringComparer.OrdinalIgnoreCase)
            .Take(DetailTopCount)
            .ToList();

        return new Detail(
            waitType,
            mine.Count,
            mine.Max(r => r.ElapsedMs),
            statements,
            Top(mine.Select(r => r.DatabaseName)),
            Top(mine.Select(r => r.LoginName)),
            Top(mine.Select(r => r.ProgramName)));
    }
}
