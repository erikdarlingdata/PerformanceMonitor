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
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// One group of the Wait Pile-up alert's read (#10153): how many active requests one <c>query_snapshots</c> collection held on one
/// wait type in one database. The read groups by (collection_time, wait_type, database_name) so the engine can apply the excluded
/// database list without a second read.
/// </summary>
/// <param name="CollectionTime">The snapshot's <c>collection_time</c> (naive UTC), stamped when the collector run started.</param>
/// <param name="WaitType">The request's wait type at the snapshot, trimmed. Never null: requests that were not waiting are not read.</param>
/// <param name="DatabaseName">The request's database, or null when the snapshot carried none.</param>
/// <param name="Requests">Active requests in the group.</param>
public sealed record WaitPileupCount(DateTime CollectionTime, string WaitType, string? DatabaseName, int Requests);

/// <summary>
/// The Wait Pile-up alert's whole read (#10153), plain data with no judgment (<see cref="IAlertReadAdapter.GetWaitPileupWindowAsync"/>).
/// </summary>
/// <param name="RunTimes">Every SUCCESSFUL <c>query_snapshots</c> collector run in the lookback, from the collection log. A run that found
/// no active request writes no snapshot row, so the log is the only proof the collector ran and the server had nothing waiting.</param>
/// <param name="Counts">The snapshot rows from <see cref="WaitPileupEvaluator.CountsFloor"/> on that were waiting, grouped per (collection_time, wait_type,
/// database_name): the collections the judged runs can match, not the whole lookback.</param>
public sealed record WaitPileupWindow(IReadOnlyList<DateTime> RunTimes, IReadOnlyList<WaitPileupCount> Counts)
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
/// The collector runs <see cref="WaitPileupEvaluator.Read"/> judged, and the requests per wait type in each of them.
/// </summary>
/// <param name="RunCount">How many collector runs the reading covers.</param>
/// <param name="SpanMinutes">Whole minutes from the oldest covered run to the evaluation (at least 1).</param>
/// <param name="NewestRunTime">The newest covered run (naive UTC, the collection log's time): the fresh-sample guard of the engine.</param>
/// <param name="NewestCollectionTime">The snapshot <c>collection_time</c> of the newest covered run, or null when that run stored no waiting
/// request. The detail read takes the requests of exactly this collection.</param>
/// <param name="FewestRequests">Per wait type, the FEWEST requests it held in any covered run (a run without it counts 0, so a wait type
/// that is missing from one run is not listed). This is the figure the bars are compared with: the pile-up lasted the whole window.</param>
/// <param name="NewestRequests">Per wait type, the requests it held in the newest covered run.</param>
public sealed record WaitPileupReading(
    int RunCount,
    int SpanMinutes,
    DateTime NewestRunTime,
    DateTime? NewestCollectionTime,
    IReadOnlyDictionary<string, int> FewestRequests,
    IReadOnlyDictionary<string, int> NewestRequests);

/// <summary>
/// Grades the Wait Pile-up alert (#10153): many active requests on one server waiting on the same wait type, in every
/// <c>query_snapshots</c> collection over the window.
///
/// <para><b>Why.</b> On 2026-12-01 about 20 sessions of one procedure waited 13 to 21 minutes on <c>CLR_MANUAL_EVENT</c> and no alert fired:
/// that wait is on the cumulative wait stats' ignore list, Poison Wait watches only <c>THREADPOOL</c> and <c>RESOURCE_SEMAPHORE*</c>,
/// Long-Running Query fires per query at 30 minutes, and nobody held a lock. The snapshots held every request with its wait type the whole time.</para>
///
/// <para><b>The rule, at evaluation time t.</b> The collector runs come from the collection log. If <see cref="MinimumRuns"/> (3) or more runs fall
/// at or after t - window minutes (default 5), those runs are judged; otherwise the newest 3 are judged when all of them fall inside Runnable Queue's
/// cadence-scaled fallback window (<see cref="RunnableQueueEvaluator.FallbackWindowOfTimes"/>); otherwise there is no evaluation and the alert neither fires
/// nor clears. A run stamps all its snapshot rows with one <c>collection_time</c>, taken when the run starts; the adapters hand back each run's START
/// (Lite logs a run when it starts; Darling logs it when it ends, so its adapter takes the duration off), and the two sit milliseconds apart, not exactly
/// equal. So each judged run takes the snapshot collection NEAREST to it, when that collection is within <see cref="MatchTolerance"/> (half the cadence);
/// a run with no collection that near stored no waiting request and counts 0 for every wait type. A wait type fires when its FEWEST requests across the
/// judged runs reach the Warning bar (default 10), Critical at the Critical bar (default 20).</para>
///
/// <para><b>Not counted.</b> Requests that were not waiting, waits in <see cref="ExcludedWaitTypes"/> or starting with one of
/// <see cref="ExcludedWaitTypePrefixes"/>, and requests in an excluded database. The monitor's own sessions are left out by the read.</para>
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

            if (count.Requests <= 0 || IsExcludedWait(count.WaitType)
                || (excludedDatabases is { Count: > 0 } && DatabaseNamePattern.MatchesAnyTrimmed(excludedDatabases, count.DatabaseName)))
            {
                continue;
            }

            var wait = count.WaitType.Trim();
            waits[wait] = waits.TryGetValue(wait, out var sum) ? sum + count.Requests : count.Requests;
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

        var matched = used
            .Select(r => owned.TryGetValue(r, out var own) ? NearestCollection(own, r, tolerance) : null)
            .ToList();
        var usedCounts = matched.Select(c => c is { } t ? perCollection[t] : empty).ToList();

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
            new Dictionary<string, int>(usedCounts[0], StringComparer.OrdinalIgnoreCase));
    }

    /// <summary>
    /// The oldest snapshot <c>collection_time</c> that <see cref="Read"/> can match at <paramref name="now"/>: the oldest run it judges (the window's,
    /// or the fallback's newest 3) less <see cref="MatchTolerance"/>, so a judged run whose collection was stamped a moment before the run's start
    /// still finds it. Null when <see cref="Read"/> makes no evaluation, and the counts need not be read at all. The adapters floor the counts read
    /// here, so it takes only the collections the rule judges rather than the whole lookback (#10153).
    /// </summary>
    public static DateTime? CountsFloor(IReadOnlyList<DateTime> runTimes, DateTime now, int windowMinutes)
    {
        var runs = runTimes.Distinct().OrderByDescending(t => t).ToList();
        var used = JudgedRuns(runs, now, windowMinutes);
        return used is null ? null : used[^1] - MatchTolerance(runs);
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
    /// How far a snapshot collection may sit from its run's start and still be that run's: half the cadence (the median of the newest run gaps,
    /// <see cref="RunnableQueueEvaluator.MedianGapOfTimes"/>), so on a regular cadence a run does not reach its neighbour's collection. 30 seconds when
    /// the runs show no cadence, the 1-minute default's half.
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
    /// The summary sentence: "19 or more active requests waiting on CLR_MANUAL_EVENT in each of the last 5 collections (5 minutes)."
    /// </summary>
    public static string Summary(string waitType, int fewestRequests, int runCount, int spanMinutes) =>
        string.Create(CultureInfo.InvariantCulture,
            $"{fewestRequests} or more active requests waiting on {waitType} in each of the last {runCount} collections ({spanMinutes} minute{(spanMinutes == 1 ? "" : "s")}).");

    /// <summary>One wait type over a bar.</summary>
    /// <param name="WaitType">The wait type.</param>
    /// <param name="Severity">Warning, or Critical at the Critical bar.</param>
    /// <param name="FewestRequests">The fewest requests the wait held in any judged run: the figure graded.</param>
    /// <param name="NewestRequests">The requests it held in the newest judged run.</param>
    /// <param name="BarCrossed">The bar of <paramref name="Severity"/>.</param>
    /// <param name="RunCount">How many runs were judged.</param>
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

    /// <summary>The card's detail for one firing wait type, built from the newest run's requests on it.</summary>
    /// <param name="WaitType">The wait type.</param>
    /// <param name="Requests">How many requests the detail read returned for it.</param>
    /// <param name="LongestElapsedMs">The longest elapsed time among them.</param>
    /// <param name="TopStatements">Statements by request count: the query hash (or the text when there is none), the count and one sample text.</param>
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
