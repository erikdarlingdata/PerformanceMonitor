/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Calculates deltas for cumulative metrics between collections, caching previous values in memory.
/// Shared by Lite and Darling so baseline, counter-reset and gap-policy semantics cannot drift.
/// A host that re-seeds baselines from its own store calls the protected <see cref="Seed"/> for every key
/// and <see cref="SeedPass"/> for every delta group.
///
/// <para>A host seeds every family in <see cref="DeltaFamilyCollectors"/> that it monitors, keys and pass
/// window both (#3540 A4). An unseeded family fabricates a quiet interval per restart and leaves the #2235
/// series-age rescue inert. query_stats keys on
/// <c>sql_handle:statement_start_offset:statement_end_offset:plan_handle</c>, so a row with NULL offsets
/// seeds the pass window only, never a key.</para>
/// </summary>
public class CollectorDeltaCalculator : ICollectorDeltaCalculator
{
    /// <summary>
    /// The gap past which a cached baseline is too stale to subtract from, shared by every delta call site.
    /// A rejected gap returns 0, which reads as an idle interval, so a limit inside ordinary sweep gaps
    /// fabricates quiet (#2233, #2234). An hour clears them and still catches a server unreachable for hours.
    /// </summary>
    public const int DefaultMaxGapSeconds = 3600;

    /// <summary>
    /// The slowest cadence (minutes) a schedule may give a delta-family collector: half of
    /// <see cref="DefaultMaxGapSeconds"/> (#3532). A cadence at the policy makes every gap exceed it, so every
    /// cycle re-baselines and every delta is zero. Half the policy still yields a real delta after a missed cycle.
    /// </summary>
    public const int MaxDeltaFrequencyMinutes = DefaultMaxGapSeconds / 60 / 2;

    /// <summary>
    /// Collectors whose stored values are deltas of cumulative counters. Every schedule surface caps their
    /// cadence at <see cref="MaxDeltaFrequencyMinutes"/> (#3532). Snapshot collectors are absent: a long
    /// cadence loses them nothing.
    /// </summary>
    public static readonly IReadOnlySet<string> DeltaFamilyCollectors = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
    {
        "wait_stats",
        "latch_stats",
        "spinlock_stats",
        "query_stats",
        "procedure_stats",
        "file_io_stats",
        "memory_grant_stats",
        "perfmon_stats",
        "pg_wait_stats",
        "pg_statement_stats",
        "resource_governor_stats",
    };

    /// <summary>True when the named collector stores deltas of cumulative counters and so must stay
    /// inside <see cref="MaxDeltaFrequencyMinutes"/>.</summary>
    public static bool IsDeltaFamily(string collectorName) =>
        collectorName is not null && DeltaFamilyCollectors.Contains(collectorName);

    /// <summary>
    /// The refusal for a delta-family collector scheduled past <see cref="MaxDeltaFrequencyMinutes"/>, or null
    /// when the cadence is fine. Shared by both SKUs' schedule editors and Lite's ScheduleManager.
    /// </summary>
    public static string? DeltaFrequencyError(string collectorName, int frequencyMinutes)
    {
        if (frequencyMinutes <= MaxDeltaFrequencyMinutes || !IsDeltaFamily(collectorName))
        {
            return null;
        }

        return $"'{collectorName}': frequency (minutes) can't exceed {MaxDeltaFrequencyMinutes} for this collector. " +
            $"It reads cumulative counters and stores the change between consecutive runs; past the " +
            $"{DefaultMaxGapSeconds / 60}-minute delta gap policy every reading is discarded as too stale to subtract from, " +
            "so the collector would record zero activity forever. The cap is half the policy so a slow or missed cycle still lands inside it.";
    }

    /// <summary>
    /// How far back a restart re-seed reads when restoring baselines from a host's own store.
    /// The slowest allowed cadence plus five minutes of slack, so a collector on any allowed schedule is seeded
    /// (#12625). The bound stays short, so TimescaleDB excludes all but the newest chunks (#1772).
    /// </summary>
    public static readonly TimeSpan SeedLookback = TimeSpan.FromMinutes(MaxDeltaFrequencyMinutes + 5);

    /// <summary>
    /// The cutoff a seed read binds to its <c>collection_time &gt;= $1</c> bound. Naive UTC because Npgsql 6+
    /// rejects a <c>Kind=Utc</c> value against a <c>timestamp</c> column.
    /// </summary>
    public static DateTime SeedCutoff()
        => DateTime.SpecifyKind(DateTime.UtcNow - SeedLookback, DateTimeKind.Unspecified);

    /// <summary>
    /// How far back a restart re-seed reads for a family that writes only keys whose counters moved: the gap
    /// policy, <see cref="DefaultMaxGapSeconds"/>, not <see cref="SeedLookback"/>. query_stats (#7156),
    /// pg_statement_stats and pg_wait_stats (#7252) use it, so a key idle across the restart is not a first
    /// sighting. The single <c>collection_time &gt;= $1</c> bound still excludes chunks outside the window.
    /// </summary>
    public static readonly TimeSpan GapPolicySeedLookback = TimeSpan.FromSeconds(DefaultMaxGapSeconds);

    /// <summary>The <c>collection_time &gt;= $1</c> bound for the gap-policy seed reads; see <see cref="GapPolicySeedLookback"/>.</summary>
    public static DateTime GapPolicySeedCutoff()
        => DateTime.SpecifyKind(DateTime.UtcNow - GapPolicySeedLookback, DateTimeKind.Unspecified);

    /// <summary>The query_stats window (#7156): <see cref="GapPolicySeedLookback"/>.</summary>
    public static readonly TimeSpan QueryStatsSeedLookback = GapPolicySeedLookback;

    /// <summary>The <c>collection_time &gt;= $1</c> bound for the query_stats seed read; see <see cref="GapPolicySeedLookback"/>.</summary>
    public static DateTime QueryStatsSeedCutoff() => GapPolicySeedCutoff();

    /// <summary>
    /// #12625: how long a windowed family keeps the baseline of a key that is not being read. A day plus slack, so
    /// a nightly statement still has one at its next run.
    /// </summary>
    public static readonly TimeSpan IdleBaselineRetention = TimeSpan.FromHours(26);

    /// <summary>
    /// #12625: the most idle baselines one windowed delta group keeps per server, oldest dropped first. A key is
    /// about 1 KB across a family's groups (a key string of two hex handles, held once, plus one dictionary entry per
    /// group), so the worst case is about 20 MB per family per server.
    /// </summary>
    public const int MaxIdleBaselinesPerGroup = 20_000;

    /// <summary>
    /// #12625: true for the groups of the families read through a recent-activity window (query_stats and
    /// procedure_stats). A key absent from their read is idle, not lost, so their gap policy measures from the
    /// group's previous successful pass instead of the key's last sighting.
    /// </summary>
    private static bool IsWindowed(string group)
        => group.StartsWith("query_stats_", StringComparison.Ordinal)
           || group.StartsWith("proc_stats_", StringComparison.Ordinal);

    /// <summary>#12625: what a windowed group remembers about the passes themselves.</summary>
    private sealed class WindowState
    {
        /// <summary>The first pass after the latest collector gap over the limit. A baseline older than it is dead.</summary>
        public DateTime? GapAt;

        /// <summary>The latest pass at which work could have gone unread (a capped read, a database not read for longer
        /// than the read window, a restart, a rolled-back write). A baseline older than it reports its own whole span.</summary>
        public DateTime? IncompleteAt;
    }

    private readonly ConcurrentDictionary<int, ConcurrentDictionary<string, WindowState>> _windows = new();

    private WindowState Window(int serverId, string group)
        => _windows.GetOrAdd(serverId, _ => new ConcurrentDictionary<string, WindowState>())
            .GetOrAdd(group, _ => new WindowState());

    private void MarkIncomplete(int serverId, string group, DateTime at)
    {
        if (IsWindowed(group))
        {
            var window = Window(serverId, group);
            if (window.IncompleteAt is not { } marked || at > marked)
            {
                window.IncompleteAt = at;
            }
        }
    }

    /// <inheritdoc />
    public void NoteWindowedRead(int serverId, IReadOnlyList<string> groups, string? database, bool capped, DateTime collectionTime)
    {
        if (groups is null || groups.Count == 0)
        {
            return;
        }

        /* Per database, because an Azure SQL Database pass succeeds when its siblings do while one database is not read.
           The first read has no earlier one: after a restart, work done while the service was down can be older than its window. */
        var lastRead = PreviousPass(serverId, groups[0] + "|read|" + database, (DateTime?)collectionTime);
        var hole = lastRead is not { } last || (collectionTime - last).TotalSeconds > MaxReadWatermarkGapSeconds;

        foreach (var group in groups)
        {
            /* A read that returned no rows is still a successful pass. */
            PreviousPass(serverId, group, (DateTime?)collectionTime);
            if (capped || hole)
            {
                MarkIncomplete(serverId, group, collectionTime);
            }
        }
    }

    /// <inheritdoc />
    public void NoteSeries(int serverId, IReadOnlyList<string> groups, string seriesGroup, string key, DateTime seriesStart,
        DateTime collectionTime)
    {
        PreviousPass(serverId, seriesGroup, (DateTime?)collectionTime);
        var serverCache = _cache.GetOrAdd(serverId, _ => new ConcurrentDictionary<string, ConcurrentDictionary<string, (long Value, DateTime? Timestamp)>>());
        var markers = serverCache.GetOrAdd(seriesGroup, _ => new ConcurrentDictionary<string, (long Value, DateTime? Timestamp)>());
        SweepIfDue(serverId, seriesGroup, markers, collectionTime, DefaultMaxGapSeconds);

        /* Strictly newer: two rows that share a key would otherwise restart each other on every pass. */
        var seen = markers.TryGetValue(key, out var marker);
        var restarted = seen && seriesStart.Ticks > marker.Value;
        markers[key] = (seen && !restarted ? marker.Value : seriesStart.Ticks, collectionTime);
        if (!restarted)
        {
            return;
        }

        /* The plan was cached or compiled again: its counters restarted from zero after the baseline was taken. */
        foreach (var group in groups)
        {
            if (group != seriesGroup && serverCache.TryGetValue(group, out var groupCache)
                && groupCache.TryGetValue(key, out var baseline))
            {
                groupCache[key] = (0L, baseline.Timestamp);
            }
        }
    }

    /// <summary>
    /// Cache structure: serverId -> collectorName -> key -> (previousValue, timestamp)
    /// </summary>
    private readonly ConcurrentDictionary<int, ConcurrentDictionary<string, ConcurrentDictionary<string, (long Value, DateTime? Timestamp)>>> _cache = new();

    /// <summary>
    /// serverId -> collectorName -> (current pass, previous pass). <see cref="CalculateDeltaWithSeriesAge"/>
    /// uses the previous pass to tell whether a series began since the last look. Advanced only when the
    /// collection time changes, so every row of one pass compares against the same window.
    /// </summary>
    private readonly ConcurrentDictionary<int, ConcurrentDictionary<string, (DateTime Current, DateTime? Previous)>> _passes = new();

    /// <summary>
    /// #7649: sweep bookkeeping per (server, delta group): serverId -> collectorName -> state. Kept apart from
    /// <see cref="_passes"/> because <see cref="BaselineSnapshot"/> copies and <see cref="SeedPass"/> writes that
    /// tuple. Removed with the group's baselines by <see cref="ClearServer"/> and <see cref="ClearGroups"/>.
    /// </summary>
    private readonly ConcurrentDictionary<int, ConcurrentDictionary<string, SweepState>> _sweeps = new();

    /// <summary>
    /// #7649: what the sweep needs to know about one (server, delta group). One lock per group, held for a few
    /// field reads and writes, never across the sweep itself and never shared by two servers.
    /// </summary>
    private sealed class SweepState
    {
        public readonly object Gate = new();

        /// <summary>The longest gap any caller of this group has passed. A baseline older than it, measured from
        /// a pass's collection time, can no longer yield a delta for any caller seen so far.</summary>
        public int MaxGapSeconds;

        /// <summary>True once any caller passed no limit (<c>maxGapSeconds &lt;= 0</c>): such a caller reads a
        /// baseline of any age, so the group is never swept by age.</summary>
        public bool Unlimited;

        /// <summary>The collection time of the last pass that considered a sweep, so a pass is considered once.</summary>
        public DateTime LastPass;

        /// <summary>How many entries the group held when the last pass considered a sweep (after the sweep, when
        /// one ran). A pass sweeps only when the group has grown past this.</summary>
        public int CountAfterLastSweep;
    }

    /// <summary>
    /// #7649: removes the baselines of <paramref name="collectorName"/> that no caller can use any more, at most
    /// once per pass of the group and only when the group has grown since the last sweep.
    ///
    /// <para>Dead means the entry has a timestamp more than the group's longest gap before this pass's collection
    /// time, which the update branch of <see cref="Core"/> would discard. A call with a series age and no entry
    /// takes the first-sighting branch and can report (current, pass gap) where the discarded entry gave (0, 0).
    /// That is intended: a statement-level recompile keeps the plan handle and restarts the counters. An entry
    /// with no timestamp is never swept (<see cref="RebaseFamiliesToZero"/> and a seed without a time write
    /// them). A group any caller has called with no limit is never swept by age.</para>
    ///
    /// <para>#12625: a windowed family (<see cref="IsWindowed"/>) keeps an idle key instead, for
    /// <see cref="IdleBaselineRetention"/> and at most <see cref="MaxIdleBaselinesPerGroup"/> of them, because its read
    /// omits idle keys. Only a collector gap makes such a baseline dead early.</para>
    ///
    /// <para>Measured from the pass's collection time, not the wall clock. The removal compares the value it
    /// saw, so an entry a concurrent call just updated is kept.</para>
    /// </summary>
    private void SweepIfDue(int serverId, string collectorName,
        ConcurrentDictionary<string, (long Value, DateTime? Timestamp)> collectorCache,
        DateTime? collectionTime, int maxGapSeconds)
    {
        var states = _sweeps.GetOrAdd(serverId, _ => new ConcurrentDictionary<string, SweepState>());
        var state = states.GetOrAdd(collectorName, _ => new SweepState());

        int gap;
        lock (state.Gate)
        {
            if (maxGapSeconds <= 0)
            {
                state.Unlimited = true;
            }
            else if (maxGapSeconds > state.MaxGapSeconds)
            {
                state.MaxGapSeconds = maxGapSeconds;
            }

            if (state.Unlimited || !collectionTime.HasValue || collectionTime.Value <= state.LastPass)
            {
                return;
            }

            state.LastPass = collectionTime.Value;
            var count = collectorCache.Count;
            if (count <= state.CountAfterLastSweep)
            {
                return;
            }

            state.CountAfterLastSweep = count;
            gap = state.MaxGapSeconds;
        }

        var passTime = collectionTime.Value;
        var windowed = IsWindowed(collectorName);
        DateTime? gapAt = windowed ? Window(serverId, collectorName).GapAt : null;
        var previousPass = windowed && _passes.TryGetValue(serverId, out var passes) && passes.TryGetValue(collectorName, out var pass)
            ? pass.Previous
            : null;
        var idle = new List<KeyValuePair<string, (long Value, DateTime? Timestamp)>>();
        foreach (var entry in collectorCache)
        {
            if (entry.Value.Timestamp is not { } stamp)
            {
                continue;
            }

            var dead = windowed
                ? passTime - stamp > IdleBaselineRetention || stamp < gapAt
                : (passTime - stamp).TotalSeconds > gap;
            if (dead)
            {
                collectorCache.TryRemove(entry);
            }
            else if (stamp < previousPass)
            {
                idle.Add(entry);
            }
        }

        if (idle.Count > MaxIdleBaselinesPerGroup)
        {
            /* The key breaks ties, so every group of a family drops the same keys. */
            idle.Sort(static (a, b) =>
            {
                var byTime = Nullable.Compare(a.Value.Timestamp, b.Value.Timestamp);
                return byTime != 0 ? byTime : string.CompareOrdinal(a.Key, b.Key);
            });
            for (var i = 0; i < idle.Count - MaxIdleBaselinesPerGroup; i++)
            {
                collectorCache.TryRemove(idle[i]);
            }
        }

        lock (state.Gate)
        {
            state.CountAfterLastSweep = collectorCache.Count;
        }
    }

    /// <summary>
    /// Rolls the (server, collector) pass window forward when <paramref name="collectionTime"/> is a new
    /// pass, and returns the previous pass — the boundary a series age is measured against.
    /// </summary>
    private DateTime? PreviousPass(int serverId, string collectorName, DateTime? collectionTime)
    {
        if (!collectionTime.HasValue)
        {
            return null;
        }

        var byCollector = _passes.GetOrAdd(serverId, _ => new ConcurrentDictionary<string, (DateTime, DateTime?)>());
        if (IsWindowed(collectorName) && byCollector.TryGetValue(collectorName, out var last)
            && (collectionTime.Value - last.Current).TotalSeconds > DefaultMaxGapSeconds)
        {
            Window(serverId, collectorName).GapAt = collectionTime.Value;
        }

        var updated = byCollector.AddOrUpdate(
            collectorName,
            _ => (collectionTime.Value, null),
            (_, existing) => existing.Current == collectionTime.Value
                ? existing
                : (collectionTime.Value, existing.Current));

        return updated.Previous;
    }

    /// <inheritdoc />
    ///
    /// <para>#4428: exposes the private window machinery <see cref="PreviousPass(int, string, DateTime?)"/> for a
    /// caller that tracks a different clock. <paramref name="group"/> shares its dictionary, which is safe because
    /// a group name never collides with a <c>collectorName</c> an ordinary delta call passes.</para>
    public DateTime? PreviousPass(int serverId, string group, DateTime observedTime)
        => PreviousPass(serverId, group, (DateTime?)observedTime);

    /// <summary>
    /// #9533: the oldest a read watermark may be, measured on the host from the run that armed it. A longer gap
    /// reads the collector's whole fallback window (10 minutes for query_stats).
    /// </summary>
    public const int MaxReadWatermarkGapSeconds = 600;

    /// <summary>#9533: the margin added to the measured gap, for the connect and queue time the host does not measure.</summary>
    public const int ReadWatermarkGapMarginSeconds = 30;

    private sealed record ArmedWatermark(DateTime ChangedSince, DateTime ArmedAt);

    /// <summary>#9533: serverId -> scope -> the watermark the last successful read armed. Memory only, so a restart reads whole.</summary>
    private readonly ConcurrentDictionary<int, ConcurrentDictionary<string, ArmedWatermark>> _readWatermarks = new();

    /// <summary>
    /// #9533: serverId -> scope -> key -> the <c>last_execution_time</c> of the key the last time a read returned it. What
    /// <see cref="AdvanceUnreturnedBaselines"/> needs to know which keys an idle read would have returned.
    /// </summary>
    private readonly ConcurrentDictionary<int, ConcurrentDictionary<string, ConcurrentDictionary<string, DateTime>>> _lastActive = new();

    /// <inheritdoc />
    public ReadWatermark? TakeReadWatermark(int serverId, string scope, DateTime collectionTime)
    {
        if (!_readWatermarks.TryGetValue(serverId, out var byScope) || !byScope.TryRemove(scope, out var armed))
        {
            return null;
        }

        var gap = (collectionTime - armed.ArmedAt).TotalSeconds;
        if (gap < 0 || gap > MaxReadWatermarkGapSeconds)
        {
            return null;
        }

        var maxAge = (int)Math.Min(MaxReadWatermarkGapSeconds, Math.Ceiling(gap) + ReadWatermarkGapMarginSeconds);
        return new ReadWatermark(armed.ChangedSince, maxAge, armed.ArmedAt);
    }

    /// <inheritdoc />
    public void ArmReadWatermark(int serverId, string scope, DateTime changedSince, DateTime collectionTime)
        => _readWatermarks.GetOrAdd(serverId, _ => new ConcurrentDictionary<string, ArmedWatermark>())[scope]
            = new ArmedWatermark(changedSince, collectionTime);

    /// <inheritdoc />
    public void ClearReadWatermark(int serverId, string scope, DateTime collectionTime)
    {
        if (_readWatermarks.TryGetValue(serverId, out var byScope)
            && byScope.TryGetValue(scope, out var armed)
            && armed.ArmedAt == collectionTime)
        {
            byScope.TryRemove(new KeyValuePair<string, ArmedWatermark>(scope, armed));
        }
    }

    /// <inheritdoc />
    public void AdvanceUnreturnedBaselines(int serverId, string scope, IReadOnlyList<string> groups,
        IReadOnlyDictionary<string, DateTime> returned, DateTime? windowStart, bool advance, DateTime time)
    {
        var active = _lastActive
            .GetOrAdd(serverId, _ => new ConcurrentDictionary<string, ConcurrentDictionary<string, DateTime>>())
            .GetOrAdd(scope, _ => new ConcurrentDictionary<string, DateTime>());
        foreach (var (key, lastExecution) in returned)
        {
            active[key] = lastExecution;
        }

        if (!windowStart.HasValue)
        {
            return;
        }

        _cache.TryGetValue(serverId, out var serverCache);
        foreach (var entry in active)
        {
            if (entry.Value < windowStart.Value)
            {
                active.TryRemove(entry);
                continue;
            }

            if (!advance || serverCache is null || returned.ContainsKey(entry.Key))
            {
                continue;
            }

            foreach (var group in groups)
            {
                if (serverCache.TryGetValue(group, out var groupCache)
                    && groupCache.TryGetValue(entry.Key, out var baseline)
                    && baseline.Timestamp is { } stamp && stamp < time)
                {
                    groupCache.TryUpdate(entry.Key, (baseline.Value, time), baseline);
                }
            }
        }

        if (advance)
        {
            /* An idle read rolled every group's pass window on the first key it met. A read that returned nothing,
               or nothing that moved, rolls them here, so the series-age credit measures the same gap it always did. */
            foreach (var group in groups)
            {
                PreviousPass(serverId, group, (DateTime?)time);
            }
        }
    }

    /// <summary>#9533: true when <paramref name="scope"/> is <paramref name="group"/> or one of its per-database scopes (<c>group|database</c>).</summary>
    private static bool ScopeIsOfGroup(string scope, string group)
        => scope.Equals(group, StringComparison.Ordinal)
           || (scope.Length > group.Length && scope[group.Length] == '|' && scope.StartsWith(group, StringComparison.Ordinal));

    /// <summary>
    /// #3653 A5: discontinuity accounts handed to <see cref="ClearServer"/> or <see cref="ClearGroups"/> and not
    /// yet logged: serverId -> lines in the order given. See <see cref="DrainDiscontinuities"/>.
    /// </summary>
    private readonly ConcurrentDictionary<int, ConcurrentQueue<string>> _discontinuities = new();

    /// <summary>
    /// Removes all cached entries for a server (for example when its tab closes). The next collection
    /// re-seeds from the database if needed.
    ///
    /// <para>A definition also calls this when the counters behind <paramref name="serverId"/> belong to a
    /// different instance than the baselines (a new <c>sqlserver_start_time</c> or <c>@@SERVERNAME</c> against
    /// <c>collector_state</c>, <see cref="ServerEpoch"/>, #3653 A5), and Darling's reconcile calls it when a
    /// registration reconnects with a changed connection. <paramref name="discontinuity"/> is the one-line
    /// account queued for the host to log, null from the remove paths.</para>
    /// </summary>
    public void ClearServer(int serverId, string? discontinuity = null)
    {
        _cache.TryRemove(serverId, out _);
        /* The pass window goes with the baselines it is interpreted against. Left behind, a re-added
           server's first pass would measure a series age against a look from before it was removed and
           credit a full counter to an interval that never happened. */
        _passes.TryRemove(serverId, out _);
        _sweeps.TryRemove(serverId, out _);
        _windows.TryRemove(serverId, out _);
        /* #9533: a read watermark and the activity record belong to the baselines they were measured against. */
        _readWatermarks.TryRemove(serverId, out _);
        _lastActive.TryRemove(serverId, out _);
        NoteDiscontinuity(serverId, discontinuity);
    }

    /// <summary>
    /// Forgets the baselines and the pass window of the named delta groups for one server, leaving its other
    /// groups (#3653 A5). For an epoch that is one family's alone, such as <c>pg_stat_statements_info.stats_reset</c>.
    /// Both go together for the reason <see cref="ClearServer"/> gives.
    /// </summary>
    public void ClearGroups(int serverId, string? discontinuity, params string[] groups)
    {
        if (groups is null || groups.Length == 0)
        {
            return;
        }

        if (_cache.TryGetValue(serverId, out var serverCache))
        {
            foreach (var group in groups)
            {
                serverCache.TryRemove(group, out _);
            }
        }

        if (_passes.TryGetValue(serverId, out var serverPasses))
        {
            foreach (var group in groups)
            {
                serverPasses.TryRemove(group, out _);
            }
        }

        if (_sweeps.TryGetValue(serverId, out var serverSweeps))
        {
            foreach (var group in groups)
            {
                serverSweeps.TryRemove(group, out _);
            }
        }

        if (_windows.TryGetValue(serverId, out var serverWindows))
        {
            foreach (var group in groups)
            {
                serverWindows.TryRemove(group, out _);
            }
        }

        /* #9533: the watermark and the activity record of a forgotten group go with its baselines, per-database scopes included. */
        if (_readWatermarks.TryGetValue(serverId, out var serverWatermarks))
        {
            foreach (var scope in serverWatermarks.Keys)
            {
                if (Array.Exists(groups, group => ScopeIsOfGroup(scope, group)))
                {
                    serverWatermarks.TryRemove(scope, out _);
                }
            }
        }

        if (_lastActive.TryGetValue(serverId, out var serverActive))
        {
            foreach (var scope in serverActive.Keys)
            {
                if (Array.Exists(groups, group => ScopeIsOfGroup(scope, group)))
                {
                    serverActive.TryRemove(scope, out _);
                }
            }
        }

        NoteDiscontinuity(serverId, discontinuity);
    }

    /// <summary>
    /// Returns and forgets every discontinuity account queued for <paramref name="serverId"/> since the last
    /// drain, oldest first. A host calls it once per collector run and logs each line at Information.
    /// </summary>
    public IReadOnlyList<string> DrainDiscontinuities(int serverId)
    {
        if (!_discontinuities.TryRemove(serverId, out var queue) || queue.IsEmpty)
        {
            return System.Array.Empty<string>();
        }

        var lines = new List<string>(queue.Count);
        while (queue.TryDequeue(out var line))
        {
            lines.Add(line);
        }

        return lines;
    }

    private void NoteDiscontinuity(int serverId, string? discontinuity)
    {
        if (string.IsNullOrWhiteSpace(discontinuity))
        {
            return;
        }

        _discontinuities.GetOrAdd(serverId, _ => new ConcurrentQueue<string>()).Enqueue(discontinuity);
    }

    /// <summary>
    /// #4428: the calendar UTC day a server's wait-stats-clear warning last queued, so
    /// <see cref="NoteWaitStatsClear"/> warns at most once per server per day. In memory, so a restart warns once more.
    /// </summary>
    private readonly ConcurrentDictionary<int, DateOnly> _waitStatsClearWarnedDate = new();

    /// <summary>The queued, ready-to-log wait-stats-clear sentences — see <see cref="NoteWaitStatsClear"/>
    /// and <see cref="DrainWaitStatsClearWarnings"/>.</summary>
    private readonly ConcurrentDictionary<int, ConcurrentQueue<string>> _waitStatsClearWarnings = new();

    /// <inheritdoc />
    public IDeltaBaselineSnapshot? CaptureBaselines(int serverId, IReadOnlyList<string> groups, IReadOnlyCollection<string> keys, DateTime collectionTime, bool keepNewKeys = false)
        => new BaselineSnapshot(this, serverId, groups, keys, collectionTime, keepNewKeys);

    /// <summary>
    /// Captures one pass window of <paramref name="group"/> on <paramref name="serverId"/> before a run rolls it forward to
    /// <paramref name="observedTime"/>, for a window on a clock other than the collection time (pg_statement_stats' target
    /// clock). The restore applies only while the window still holds <paramref name="observedTime"/>.
    /// </summary>
    public IDeltaBaselineSnapshot? CapturePass(int serverId, string group, DateTime observedTime)
        => new PassSnapshot(this, serverId, group, observedTime);

    private sealed class PassSnapshot : IDeltaBaselineSnapshot
    {
        private readonly CollectorDeltaCalculator _owner;
        private readonly int _serverId;
        private readonly string _group;
        private readonly DateTime _observed;
        private readonly bool _existed;
        private readonly DateTime _current;
        private readonly DateTime? _previous;
        private bool _restored;

        public PassSnapshot(CollectorDeltaCalculator owner, int serverId, string group, DateTime observed)
        {
            _owner = owner;
            _serverId = serverId;
            _group = group;
            _observed = observed;
            if (owner._passes.TryGetValue(serverId, out var serverPasses) && serverPasses.TryGetValue(group, out var pass))
            {
                _existed = true;
                _current = pass.Current;
                _previous = pass.Previous;
            }
        }

        public void Restore()
        {
            if (_restored)
            {
                return;
            }

            _restored = true;
            if (_existed
                && _owner._passes.TryGetValue(_serverId, out var serverPasses)
                && serverPasses.TryGetValue(_group, out var now)
                && now.Current == _observed)
            {
                serverPasses[_group] = (_current, _previous);
            }
        }
    }

    /// <summary>#7419: see <see cref="IDeltaBaselineSnapshot"/>. Restores only what still carries the run's own collection
    /// time, so a baseline cleared or replaced by anyone else after the capture is never overwritten.</summary>
    private sealed class BaselineSnapshot : IDeltaBaselineSnapshot
    {
        private readonly CollectorDeltaCalculator _owner;
        private readonly int _serverId;
        private readonly DateTime _time;
        private readonly bool _keepNewKeys;
        private List<(string Group, string Key, bool Existed, long Value, DateTime? Timestamp)>? _entries = new();
        private List<(string Group, bool Existed, DateTime Current, DateTime? Previous)>? _passes = new();

        public BaselineSnapshot(CollectorDeltaCalculator owner, int serverId, IReadOnlyList<string> groups,
            IReadOnlyCollection<string> keys, DateTime time, bool keepNewKeys = false)
        {
            _owner = owner;
            _serverId = serverId;
            _time = time;
            _keepNewKeys = keepNewKeys;
            owner._cache.TryGetValue(serverId, out var serverCache);
            owner._passes.TryGetValue(serverId, out var serverPasses);
            foreach (var group in groups)
            {
                ConcurrentDictionary<string, (long Value, DateTime? Timestamp)>? groupCache = null;
                serverCache?.TryGetValue(group, out groupCache);
                foreach (var key in keys)
                {
                    if (groupCache is not null && groupCache.TryGetValue(key, out var existing))
                    {
                        _entries.Add((group, key, true, existing.Value, existing.Timestamp));
                    }
                    else
                    {
                        _entries.Add((group, key, false, 0L, null));
                    }
                }

                if (serverPasses is not null && serverPasses.TryGetValue(group, out var pass))
                {
                    _passes.Add((group, true, pass.Current, pass.Previous));
                }
                else
                {
                    _passes.Add((group, false, default, null));
                }
            }
        }

        public void Restore()
        {
            var entries = _entries;
            var passes = _passes;
            _entries = null;
            _passes = null;
            if (entries is null || passes is null)
            {
                return;
            }

            if (_owner._cache.TryGetValue(_serverId, out var serverCache))
            {
                foreach (var (group, key, existed, value, timestamp) in entries)
                {
                    if (!serverCache.TryGetValue(group, out var groupCache)
                        || !groupCache.TryGetValue(key, out var now)
                        || now.Timestamp != _time)
                    {
                        continue; /* not written by this run, or cleared since */
                    }

                    if (existed)
                    {
                        groupCache[key] = (value, timestamp);
                    }
                    else if (!_keepNewKeys)
                    {
                        groupCache.TryRemove(key, out _);
                    }
                }
            }

            if (_owner._passes.TryGetValue(_serverId, out var serverPasses))
            {
                foreach (var (group, existed, current, previous) in passes)
                {
                    _owner.MarkIncomplete(_serverId, group, _time);
                    if (!serverPasses.TryGetValue(group, out var now) || now.Current != _time)
                    {
                        continue;
                    }

                    if (existed)
                    {
                        serverPasses[group] = (current, previous);
                    }
                    else if (!_keepNewKeys)
                    {
                        serverPasses.TryRemove(group, out _);
                    }
                }
            }
        }
    }

    /// <inheritdoc />
    public IReadOnlyDictionary<string, long> PeekBaselines(int serverId, string collectorName)
    {
        if (!_cache.TryGetValue(serverId, out var serverCache)
            || !serverCache.TryGetValue(collectorName, out var collectorCache))
        {
            return new Dictionary<string, long>(0);
        }

        var snapshot = new Dictionary<string, long>(collectorCache.Count);
        foreach (var entry in collectorCache)
        {
            snapshot[entry.Key] = entry.Value.Value;
        }

        return snapshot;
    }

    /// <inheritdoc />
    ///
    /// <para>#4428: rebases the value half of every cached (Value, Timestamp) pair of the named groups to zero on this
    /// server, keeping the timestamp. The next delta is then "current minus zero" over the real interval, instead of a
    /// negative "current minus the pre-clear baseline" read as a counter reset, the (0, 0) unknowable pair.</para>
    public void RebaseFamiliesToZero(int serverId, IEnumerable<string> collectorNames)
    {
        if (collectorNames is null || !_cache.TryGetValue(serverId, out var serverCache))
        {
            return;
        }

        foreach (var collectorName in collectorNames)
        {
            if (!serverCache.TryGetValue(collectorName, out var collectorCache))
            {
                continue;
            }

            foreach (var key in collectorCache.Keys)
            {
                collectorCache.AddOrUpdate(
                    key,
                    static _ => (0L, (DateTime?)null),
                    static (_, existing) => (0L, existing.Timestamp));
            }
        }
    }

    /// <inheritdoc />
    public void NoteWaitStatsClear(int serverId, string serverName, DateTime nowUtc)
    {
        var today = DateOnly.FromDateTime(nowUtc);

        var alreadyWarnedToday = _waitStatsClearWarnedDate.TryGetValue(serverId, out var last) && last == today;

        if (alreadyWarnedToday)
        {
            return;
        }

        _waitStatsClearWarnedDate[serverId] = today;

        var line = $"Wait statistics on {serverName} were cleared between collections, as a DBCC " +
            "SQLPERF(..., CLEAR) job does. This collection's wait figures cover only the time since the " +
            "clear. Frequent clears also reset the wait history any other tool reads from this server.";

        _waitStatsClearWarnings.GetOrAdd(serverId, _ => new ConcurrentQueue<string>()).Enqueue(line);
    }

    /// <inheritdoc />
    public IReadOnlyList<string> DrainWaitStatsClearWarnings(int serverId)
    {
        if (!_waitStatsClearWarnings.TryRemove(serverId, out var queue) || queue.IsEmpty)
        {
            return Array.Empty<string>();
        }

        var lines = new List<string>(queue.Count);
        while (queue.TryDequeue(out var line))
        {
            lines.Add(line);
        }

        return lines;
    }

    /// <inheritdoc />
    ///
    /// <para>#4428: peeks every family's cached (Value, Timestamp) for <paramref name="key"/> without updating anything.
    /// A family with no cached entry cannot have restarted, so it is skipped rather than counted as a reset.</para>
    public RowResetDecision DecideRow(int serverId, IReadOnlyList<(string Family, long Current)> counters, string key,
        int? seriesAgeSeconds, DateTime? collectionTime, int maxGapSeconds)
    {
        if (counters is null || counters.Count == 0)
        {
            return default;
        }

        if (!_cache.TryGetValue(serverId, out var serverCache))
        {
            return default;
        }

        var anyReset = false;

        foreach (var (family, current) in counters)
        {
            if (!serverCache.TryGetValue(family, out var collectorCache)
                || !collectorCache.TryGetValue(key, out var previous))
            {
                /* No cached baseline for this family under this key yet — a genuine first sighting, which
                   is not a restart and takes its own per-family path (including the #2235 rescue). */
                continue;
            }

            if (current < previous.Value)
            {
                anyReset = true;
                break;
            }
        }

        if (!anyReset)
        {
            return default;
        }

        /* Same #2235 test a per-family reset already uses to place a restart inside the gap: read the
           PREVIOUS pass without rolling it forward (PreviousPass only rolls when collectionTime is a NEW
           pass for this (server, collector), and this call passes the family name of the first counter
           purely as the collector key that pass window is stored under — every family sharing this row
           already shares one pass window because they are called in the same WritePayload for the same
           collectorName-per-family scheme, so any one of them reads the same previous pass). */
        if (seriesAgeSeconds.HasValue && seriesAgeSeconds.Value >= 0 && collectionTime.HasValue)
        {
            var previousPass = PreviousPass(serverId, counters[0].Family, collectionTime);

            if (previousPass.HasValue)
            {
                var gap = (collectionTime.Value - previousPass.Value).TotalSeconds;

                if (gap > 0 && (maxGapSeconds <= 0 || gap <= maxGapSeconds) && seriesAgeSeconds.Value <= gap)
                {
                    return new RowResetDecision(AnyReset: true, CreditedInGap: true, IntervalSeconds: (int)gap);
                }
            }
        }

        return new RowResetDecision(AnyReset: true, CreditedInGap: false, IntervalSeconds: 0);
    }

    /// <summary>
    /// Calculates the delta between the current value and the previous cached value. Thread-safe via atomic AddOrUpdate.
    /// Returns 0 on a first sighting (the value becomes the baseline), on a counter reset (avoids inflated deltas from
    /// plan cache churn), and when the gap since the last cached value exceeds <paramref name="maxGapSeconds"/>.
    /// <para>All three zeros mean "no delta is knowable", which a <c>long</c> cannot say apart from an idle interval.
    /// Use <see cref="CalculateDeltaWithInterval"/> to tell them apart: its interval is 0 in exactly these cases, so a
    /// stored (delta, interval) of (0, 0) reads as unknown and (0, n) as idle (#2234).</para>
    /// </summary>
    public long CalculateDelta(int serverId, string collectorName, string key, long currentValue,
        DateTime? collectionTime = null, int maxGapSeconds = 0)
        => CalculateDeltaWithInterval(serverId, collectorName, key, currentValue, out _, collectionTime, maxGapSeconds);

    /// <summary>
    /// Same as <see cref="CalculateDelta"/>, and reports the seconds between the previous cached collection and this
    /// one via <paramref name="intervalSeconds"/>. The interval is 0 on a first sighting or after a gap reset.
    /// Divide the delta by it for a per-second rate. Thread-safe via atomic AddOrUpdate.
    /// </summary>
    public long CalculateDeltaWithInterval(int serverId, string collectorName, string key, long currentValue,
        out int intervalSeconds, DateTime? collectionTime = null, int maxGapSeconds = 0)
        => Core(serverId, collectorName, key, currentValue, seriesAgeSeconds: null, out intervalSeconds,
            collectionTime, maxGapSeconds);

    /// <inheritdoc />
    public long CalculateDeltaWithSeriesAge(int serverId, string collectorName, string key, long currentValue,
        int? seriesAgeSeconds, out int intervalSeconds, DateTime? collectionTime = null, int maxGapSeconds = 0)
        => Core(serverId, collectorName, key, currentValue, seriesAgeSeconds, out intervalSeconds,
            collectionTime, maxGapSeconds);

    private long Core(int serverId, string collectorName, string key, long currentValue,
        int? seriesAgeSeconds, out int intervalSeconds, DateTime? collectionTime, int maxGapSeconds)
    {
        /* Read (and roll) the pass window BEFORE touching the key cache: the Add path below needs the
           previous pass, and a key that is new has no timestamp of its own to supply it. Always called,
           even when no series age was passed, so the window advances on every pass rather than only on
           the passes that happen to use the hint. */
        var previousPass = PreviousPass(serverId, collectorName, collectionTime);

        var serverCache = _cache.GetOrAdd(serverId, _ => new ConcurrentDictionary<string, ConcurrentDictionary<string, (long Value, DateTime? Timestamp)>>());
        var collectorCache = serverCache.GetOrAdd(collectorName, _ => new ConcurrentDictionary<string, (long Value, DateTime? Timestamp)>());

        /* #7649: before this call's own key is written, drop the baselines the gap policy would discard anyway. */
        SweepIfDue(serverId, collectorName, collectorCache, collectionTime, maxGapSeconds);

        long delta = 0;
        int interval = 0;

        collectorCache.AddOrUpdate(
            key,
            /* Add: first time seeing this key — store the baseline only and return 0.
               All callers track cumulative counters (perfmon, wait stats, file IO, etc.).

               #2235 exception, and the ONLY case where a first sighting can report real work: when the
               caller supplies a series age younger than the gap since our previous pass, the counter
               demonstrably STARTED inside that gap, so its whole value accrued there and its baseline
               was 0 rather than currentValue. Without this a recompiling plan reports 0 forever — it
               presents a new plan_handle, hence a new key, on nearly every sighting. A real interval is
               reported alongside it because this delta IS knowable; the (0, 0) pairing stays reserved
               for the cases that genuinely are not. */
            _ =>
            {
                delta = 0;
                interval = 0;

                if (seriesAgeSeconds.HasValue && seriesAgeSeconds.Value >= 0
                    && collectionTime.HasValue && previousPass.HasValue)
                {
                    var gap = (collectionTime.Value - previousPass.Value).TotalSeconds;

                    /* Bounded by the same gap policy as the reset branch: past it, attributing a whole
                       cumulative counter to one interval is the inflated spike that guard exists to
                       prevent — a plan compiled during an hour-long outage is not an hour of work in
                       the next minute. */
                    if (gap > 0 && (maxGapSeconds <= 0 || gap <= maxGapSeconds) && seriesAgeSeconds.Value <= gap)
                    {
                        delta = currentValue;
                        interval = (int)gap;
                    }
                }

                return (currentValue, collectionTime);
            },
            /* Update: compute delta atomically */
            (_, previous) =>
            {
                /* #12625: a windowed family's key is absent from the read while it is idle, so its age says nothing
                   about the collector. The gap is the collector's own, and the span is since its previous pass. */
                DateTime? spanStart = previous.Timestamp;
                var gapped = false;
                if (IsWindowed(collectorName) && previousPass is { } passed && previous.Timestamp is { } seen
                    && collectionTime.HasValue)
                {
                    var window = Window(serverId, collectorName);
                    gapped = maxGapSeconds > 0 && seen < window.GapAt;
                    spanStart = seen < window.IncompleteAt || seen > passed ? seen : passed;
                }
                else if (maxGapSeconds > 0 && collectionTime.HasValue && previous.Timestamp.HasValue)
                {
                    gapped = (collectionTime.Value - previous.Timestamp.Value).TotalSeconds > maxGapSeconds;
                }

                /* Gap detection: if too much time has passed since the last cached value,
                   treat this as a new baseline to avoid inflated deltas after app restarts */
                if (gapped)
                {
                    delta = 0;
                    interval = 0;
                    return (currentValue, collectionTime);
                }

                /* Seconds between the previous and current collection, when both timestamps exist —
                   the wall-clock span this delta accrued over. */
                interval = (collectionTime.HasValue && spanStart.HasValue)
                    ? (int)(collectionTime.Value - spanStart.Value).TotalSeconds
                    : 0;

                if (currentValue < previous.Value)
                {
                    /* Counter reset (plan cache eviction/re-entry): the work between the two readings
                       is unknowable, not zero. Report no interval either, so the pair stays honest —
                       a 0 delta over a REAL interval is a claim that nothing happened for that long,
                       and this is the one case where that claim would be false. That invariant
                       (interval 0 <=> no delta knowable) is what lets a reader tell a fabricated zero
                       from an idle one — and since Darling V128 / Lite v61 the interval REACHES the store
                       for EVERY delta family: all eleven members of DeltaFamilyCollectors persist a
                       sample_interval_seconds column beside their deltas (perfmon_stats and query_stats
                       from the start; wait_stats, file_io_stats,
                       latch_stats and spinlock_stats since Darling V127 / Lite v60, #3540;
                       resource_governor_stats, Darling only, since Darling V344, #10539;
                       procedure_stats, memory_grant_stats, pg_wait_stats and pg_statement_stats since
                       Darling V128 / Lite v61, #3540), and every per-second reader maps the 0 to NULL
                       via NULLIF(sample_interval_seconds, 0) or filters it out of an aggregate with
                       sample_interval_seconds IS DISTINCT FROM 0. Before #3540 this comment
                       claimed "every consumer" while four of six SQL Server families discarded the
                       interval at the write, so the fabricated zero survived as a measured one and their
                       readers LAG-divided it into a confident 0.00 at exactly the moments it was
                       unknowable; two more took the bare long and the PostgreSQL pair asked for the
                       interval only to skip idle rows. The claim is pinned rather than trusted:
                       Lite.Tests' DeltaFamilyIntervalColumnTests is the census that asserts every member
                       of DeltaFamilyCollectors carries the column, so an eleventh family cannot ship
                       naked and this sentence cannot silently go false again. */
                    delta = 0;
                    interval = 0;
                }
                else
                {
                    delta = currentValue - previous.Value;
                }

                return (currentValue, collectionTime);
            });

        intervalSeconds = interval;
        return delta;
    }

    /// <summary>
    /// Seeds a single value into the cache without computing a delta — the restart-survival hook
    /// hosts use to restore baselines from their own store.
    /// </summary>
    protected void Seed(int serverId, string collectorName, string key, long value, DateTime? timestamp = null)
    {
        var serverCache = _cache.GetOrAdd(serverId, _ => new ConcurrentDictionary<string, ConcurrentDictionary<string, (long Value, DateTime? Timestamp)>>());
        var collectorCache = serverCache.GetOrAdd(collectorName, _ => new ConcurrentDictionary<string, (long Value, DateTime? Timestamp)>());
        collectorCache[key] = (value, timestamp);
    }

    /// <summary>
    /// Seeds the (server, delta group) pass window, the restart-survival hook for the #2235 series-age rescue.
    ///
    /// <para><see cref="Seed"/> restores per-key baselines, but the rescue asks <see cref="PreviousPass"/> for the pass
    /// before the current one. Without this seed the first post-restart pass sees <c>previousPass == null</c> and
    /// baselines every new key without credit, on the cycle where the most plans have recompiled.</para>
    ///
    /// <para><paramref name="current"/> is the latest collection_time the store holds for the server in the seed
    /// window. On the first post-restart pass <see cref="PreviousPass"/> rolls it into the previous slot, so
    /// <paramref name="current"/> alone arms the rescue. <paramref name="previous"/> is read only if that pass carries a
    /// collection time equal to the last pre-restart one, which a restart makes impossible, so a seeder may pass null.
    /// Seed from the family table, not <c>collection_log</c>: the family row's collection_time is the value the delta
    /// calls used, and a run that failed at the target logs a row without making a delta call.</para>
    ///
    /// <para>Keyed by the delta group name (<c>query_stats_worker</c>, <c>wait_stats_time</c>), the name the collector's
    /// <c>CalculateDelta*</c> call passes as <c>collectorName</c>, because that is how <see cref="_passes"/> is keyed.
    /// A seeder seeds every group of a family.</para>
    /// </summary>
    protected void SeedPass(int serverId, string collectorName, DateTime current, DateTime? previous = null)
    {
        var byCollector = _passes.GetOrAdd(serverId, _ => new ConcurrentDictionary<string, (DateTime, DateTime?)>());
        byCollector[collectorName] = (current, previous);
        /* #12625: the store holds only the rows a run wrote, so a baseline older than the last stored pass keeps its own span. */
        MarkIncomplete(serverId, collectorName, current);
    }

    /// <summary>
    /// <see cref="SeedPass"/> for every delta group of one family, from the collection times a seed read observed.
    /// The window comes from the same rows the key seed streams, so there is no second read per family.
    /// </summary>
    protected void SeedPasses(SeedPassTracker passes, params string[] groups)
    {
        foreach (var (serverId, latest, before) in passes.Servers)
        {
            foreach (var group in groups)
            {
                SeedPass(serverId, group, latest, before);
            }
        }
    }

    /// <summary>
    /// Per server, the latest and second-latest distinct collection times a seed read has streamed past. A
    /// latest-per-server read (wait_stats) yields <c>Before = null</c>, a latest-per-key read (procedure_stats) can yield
    /// two. Either suffices for <see cref="SeedPass"/>, since Current alone arms the rescue.
    /// </summary>
    protected sealed class SeedPassTracker
    {
        private readonly Dictionary<int, (DateTime Latest, DateTime? Before)> _byServer = new();

        /// <summary>Records one row's collection time. A null time (a row that never recorded one) is
        /// ignored rather than treated as "now", because a pass window built from a guess is exactly the
        /// fabricated evidence the rescue's gap bound exists to refuse.</summary>
        public void Observe(int serverId, DateTime? collectionTime)
        {
            if (!collectionTime.HasValue)
            {
                return;
            }

            var t = collectionTime.Value;
            if (!_byServer.TryGetValue(serverId, out var window))
            {
                _byServer[serverId] = (t, null);
            }
            else if (t > window.Latest)
            {
                _byServer[serverId] = (t, window.Latest);
            }
            else if (t < window.Latest && (!window.Before.HasValue || t > window.Before.Value))
            {
                _byServer[serverId] = (window.Latest, t);
            }
        }

        /// <summary>Every server observed, with its window.</summary>
        public IEnumerable<(int ServerId, DateTime Latest, DateTime? Before)> Servers
        {
            get
            {
                foreach (var entry in _byServer)
                {
                    yield return (entry.Key, entry.Value.Latest, entry.Value.Before);
                }
            }
        }

        /// <summary>How many servers have been observed — for the seeders' debug line.</summary>
        public int Count => _byServer.Count;
    }
}
