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
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The service's cached answer to which retention rollups the store has and how far each has materialized (#1665,
/// #1664, #3905), plus the "partial window" notices. Re-probed at most every <see cref="ReprobeInterval"/>. A failed
/// probe answers <see cref="RollupAvailability.None"/> (raw always exists). Keyed per data source so tests with
/// several stores never share a shape.
/// </summary>
internal static class ComposeStoreAvailability
{
    /// <summary>One probe's answer, and whether it is a measurement or the fallback a failed probe left
    /// (#3905): the compose panels read both alike, the daily summary may not.</summary>
    private readonly record struct ProbeAnswer(RollupAvailability Rollups, RollupCoverage Coverage, bool Failed);

    private sealed class Entry
    {
        public ProbeAnswer Answer = new(RollupAvailability.None, RollupCoverage.Unknown, Failed: false);
        public bool Probed;
        public DateTime ProbedAtUtc;

        /// <summary>#11841: when the cached <see cref="Answer"/> was measured by a probe that did not fail. The age a stale answer is
        /// held to (<see cref="RoutedStaleServeLimit"/>) is counted from here.</summary>
        public DateTime MeasuredAtUtc;

        /// <summary>The probe the current callers share (#3905): non-null and incomplete while one is running.
        /// A completed task here is history, and the next caller who finds the cache stale starts a new one.</summary>
        public Task<ProbeAnswer>? InFlight;

        /// <summary>Probes started for this data source over its whole life. Diagnostic; see
        /// <see cref="ProbesStartedFor"/>.</summary>
        public int ProbesStarted;
    }

    private static readonly ConditionalWeakTable<NpgsqlDataSource, Entry> s_entries = new();

    /// <summary>While the store reports no (or partial) rollups, re-probe at most this often — the same
    /// convergence interval the viewer uses. Since #1759 this ALSO bounds how stale a coverage floor can
    /// get, which is what lets a backfill be picked up without restarting the service.</summary>
    internal static readonly TimeSpan ReprobeInterval = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Rollup availability and coverage floors, probed lazily and cached per data source.
    /// <para>Coverage expires even when availability does not (#1759): backfill and retention move floors.</para>
    /// <para>One probe in flight per data source (#3905, shaped like #3735): the probe is slow on large stores. It runs
    /// on <see cref="CancellationToken.None"/>, so a caller's token releases only its own wait. A failure is the cached
    /// raw fallback. A reader that must not route on it calls
    /// <see cref="GetMeasuredRollupsAsync(NpgsqlDataSource, CancellationToken)"/>.</para>
    /// </summary>
    internal static ValueTask<(RollupAvailability Rollups, RollupCoverage Coverage)> GetRollupsAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken)
        => GetRollupsAsync(postgres, ProbeAsync, cancellationToken);

    /// <summary>
    /// <see cref="GetRollupsAsync(NpgsqlDataSource, CancellationToken)"/> with the probe substitutable, so a test can count and pace
    /// executions. <paramref name="probe"/> gets <see cref="CancellationToken.None"/>: the cache decides the probe's lifetime.
    /// </summary>
    internal static ValueTask<(RollupAvailability Rollups, RollupCoverage Coverage)> GetRollupsAsync(
        NpgsqlDataSource postgres,
        Func<NpgsqlDataSource, CancellationToken, Task<(RollupAvailability Rollups, RollupCoverage Coverage)>> probe,
        CancellationToken cancellationToken)
        => GetRollupsAsync(postgres, probe, null, null, cancellationToken);

    /// <summary>
    /// #11841: the floors of <paramref name="scope"/> only. Those views are measured inline, and the answer is cached
    /// apart from the all-views one, so a floor outside the scope never reads as measured. Pass every view the routing
    /// reads, floors and ceilings both.
    /// </summary>
    internal static ValueTask<(RollupAvailability Rollups, RollupCoverage Coverage)> GetRollupsAsync(
        NpgsqlDataSource postgres, IReadOnlyCollection<string> scope, CancellationToken cancellationToken)
        => GetRollupsAsync(postgres, ScopedProbeAsync(scope), scope, null, cancellationToken);

    /// <summary>
    /// The probe and the clock substitutable (<paramref name="clock"/> null is the wall clock), <paramref name="scope"/> null for every
    /// view. A probe measured within <see cref="RoutedStaleServeLimit"/> is served at once after <see cref="ReprobeInterval"/> while one
    /// background probe replaces it (#11841). A failed probe never is: see <see cref="GetAnswerAsync"/>.
    /// </summary>
    internal static async ValueTask<(RollupAvailability Rollups, RollupCoverage Coverage)> GetRollupsAsync(
        NpgsqlDataSource postgres,
        Func<NpgsqlDataSource, CancellationToken, Task<(RollupAvailability Rollups, RollupCoverage Coverage)>> probe,
        IReadOnlyCollection<string>? scope,
        Func<DateTime>? clock,
        CancellationToken cancellationToken)
    {
        var answer = await GetAnswerAsync(postgres, probe, scope, cancellationToken, allowStale: true, clock);
        return (answer.Rollups, answer.Coverage);
    }

    /// <summary>#11841: how long after it was measured an answer may still be served at once to a
    /// <see cref="GetRollupsAsync(NpgsqlDataSource, CancellationToken)"/> caller past <see cref="ReprobeInterval"/>, while one background
    /// probe replaces it. Twice the interval. A floor moves later when retention drops the chunk under it, and a stale answer claims
    /// coverage one chunk too early at the window's old edge until the probe lands, so this age bounds that exposure. It is tighter
    /// than the daily summary's <see cref="StaleServeLimit"/>, which never changes a count where these readers do. An older answer waits
    /// for the probe.</summary>
    internal static readonly TimeSpan RoutedStaleServeLimit = TimeSpan.FromMinutes(10);

    /// <summary>#11841: the all-views probe (<see cref="ProbeAsync"/>) for a scope of null, else the probe that measures the floors of
    /// <paramref name="scope"/> inline.</summary>
    private static Func<NpgsqlDataSource, CancellationToken, Task<(RollupAvailability Rollups, RollupCoverage Coverage)>> ScopedProbeAsync(
        IReadOnlyCollection<string> scope)
        => async (postgres, cancellationToken) =>
        {
            var rollups = await TimescaleSupport.DetectRollupsAsync(postgres, cancellationToken);
            var coverage = await TimescaleSupport.DetectRollupCoverageAsync(postgres, rollups, scope, cancellationToken);
            return (rollups, coverage);
        };

    /// <summary>
    /// The cached gate for a reader the failure fallback would falsify (#3905: the daily summary).
    /// <para>The <see cref="RollupAvailability.None"/> fallback routes to raw. With raw purges armed, raw
    /// <c>query_stats</c> holds only days, so a routed month prints <c>unique_queries = 0</c> for older days (#3653). So a
    /// cached failure is re-probed on this caller's token, a second failure is its error, and a success is not written
    /// back.</para>
    /// </summary>
    internal static ValueTask<(RollupAvailability Rollups, RollupCoverage Coverage)> GetMeasuredRollupsAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken)
        => GetMeasuredRollupsAsync(postgres, ProbeAsync, cancellationToken);

    /// <summary><see cref="GetMeasuredRollupsAsync(NpgsqlDataSource, CancellationToken)"/> with the probe
    /// substitutable. The shared probe gets <see cref="CancellationToken.None"/>; the direct re-probe after a
    /// cached failure gets <paramref name="cancellationToken"/>, since it is this caller's alone.</summary>
    internal static ValueTask<(RollupAvailability Rollups, RollupCoverage Coverage)> GetMeasuredRollupsAsync(
        NpgsqlDataSource postgres,
        Func<NpgsqlDataSource, CancellationToken, Task<(RollupAvailability Rollups, RollupCoverage Coverage)>> probe,
        CancellationToken cancellationToken)
        => GetMeasuredRollupsAsync(postgres, probe, null, cancellationToken);

    /// <summary>
    /// #10098: the overload above for a probe that measures the floors of <paramref name="scope"/> only (null is every view). The answer
    /// for a scope is cached apart from the all-views one. It counts as measured, and is served for the interval, when no view of the scope
    /// is pending, whatever the views outside it are doing. A shared entry is never handed a scoped answer, because a floor outside the
    /// scope is missing from it. A fresh all-views answer in the shared entry is served to a scoped caller, since it holds every floor.
    /// </summary>
    internal static async ValueTask<(RollupAvailability Rollups, RollupCoverage Coverage)> GetMeasuredRollupsAsync(
        NpgsqlDataSource postgres,
        Func<NpgsqlDataSource, CancellationToken, Task<(RollupAvailability Rollups, RollupCoverage Coverage)>> probe,
        IReadOnlyCollection<string>? scope,
        CancellationToken cancellationToken)
    {
        var answer = await GetAnswerAsync(postgres, probe, scope, cancellationToken);
        return answer.Failed
            ? await probe(postgres, cancellationToken)
            : (answer.Rollups, answer.Coverage);
    }

    /// <summary>#8824: how long the daily-summary reader may use a store's measured gate after its own <see cref="ReprobeInterval"/>
    /// ran out, while one background probe replaces it. It spans the warm pass's refresh interval with room to spare, so a visitor
    /// who comes any time after a pass has the pass's answer to route on and waits for no probe.</summary>
    internal static readonly TimeSpan StaleServeLimit = TimeSpan.FromHours(1);

    internal sealed class StoreEntry
    {
        public (RollupAvailability Rollups, RollupCoverage Coverage) Answer;
        public bool Has;
        public DateTime AtUtc;
        public Task? Refresh;
    }

    /// <summary>The store-keyed gates a set of reads share. The service has one, <see cref="s_sharedGates"/>. A test that counts probes
    /// over a store key of its own passes a set of its own, so a <see cref="ResetStoreGatesForTests"/> from another class running
    /// beside it cannot forget the gate it is counting on.</summary>
    internal sealed class StoreGates
    {
        private readonly System.Collections.Concurrent.ConcurrentDictionary<object, StoreEntry> _entries = new();

        internal StoreEntry For(object storeKey) => _entries.GetOrAdd(storeKey, static _ => new StoreEntry());

        internal void Clear() => _entries.Clear();
    }

    private static readonly StoreGates s_sharedGates = new();

    /// <summary>Test-only. Forgets every store's shared gate, so a test that changed a store's shape reads it fresh. Gates a test
    /// owns (<see cref="StoreGates"/>) are not reached.</summary>
    internal static void ResetStoreGatesForTests() => s_sharedGates.Clear();

    /// <summary>
    /// #8824: the measured rollups for the daily-summary reader, cached per STORE (<paramref name="storeKey"/>, from
    /// <see cref="DailySummaryRangeCache.StoreKeyFor"/>), since the service reads one store through several pools. An
    /// answer between <see cref="ReprobeInterval"/> and <see cref="StaleServeLimit"/> old is returned while one
    /// background probe (no caller's token) replaces it: a stale floor changes the tier, never a count. Older or missing
    /// is awaited, and a failed probe is never cached or served.
    /// </summary>
    internal static async ValueTask<(RollupAvailability Rollups, RollupCoverage Coverage)> GetMeasuredRollupsForStoreAsync(
        object storeKey, NpgsqlDataSource postgres, CancellationToken cancellationToken)
        => await GetMeasuredRollupsForStoreAsync(storeKey, postgres, DailySummaryProbeAsync, cancellationToken, scope: TimescaleSupport.DailySummaryFloorViews);

    /// <summary><see cref="GetMeasuredRollupsForStoreAsync(object, NpgsqlDataSource, CancellationToken)"/> with the probe, the clock and
    /// the gates substitutable (<paramref name="gates"/> null is the service's shared set). <paramref name="scope"/> names the views
    /// the probe measures inline (#10098), null for a probe that measures every view. The scoped overload of
    /// <c>GetMeasuredRollupsAsync</c> says how a scoped answer is cached.</summary>
    internal static async ValueTask<(RollupAvailability Rollups, RollupCoverage Coverage)> GetMeasuredRollupsForStoreAsync(
        object storeKey,
        NpgsqlDataSource postgres,
        Func<NpgsqlDataSource, CancellationToken, Task<(RollupAvailability Rollups, RollupCoverage Coverage)>> probe,
        CancellationToken cancellationToken,
        Func<DateTime>? clock = null,
        StoreGates? gates = null,
        IReadOnlyCollection<string>? scope = null)
    {
        ArgumentNullException.ThrowIfNull(storeKey);
        clock ??= static () => DateTime.UtcNow;
        var entry = (gates ?? s_sharedGates).For(storeKey);
        var now = clock();

        lock (entry)
        {
            if (entry.Has)
            {
                var age = now - entry.AtUtc;
                if (age < ReprobeInterval)
                {
                    return entry.Answer;
                }

                if (age < StaleServeLimit)
                {
                    if (entry.Refresh is not { IsCompleted: false })
                    {
                        entry.Refresh = RefreshStoreAsync(entry, postgres, probe, scope, clock);
                    }

                    return entry.Answer;
                }
            }
        }

        var measured = await GetMeasuredRollupsAsync(postgres, probe, scope, cancellationToken);
        lock (entry)
        {
            entry.Answer = measured;
            entry.Has = true;
            entry.AtUtc = now;
        }

        return measured;
    }

    private static async Task RefreshStoreAsync(
        StoreEntry entry,
        NpgsqlDataSource postgres,
        Func<NpgsqlDataSource, CancellationToken, Task<(RollupAvailability Rollups, RollupCoverage Coverage)>> probe,
        IReadOnlyCollection<string>? scope,
        Func<DateTime> clock)
    {
        try
        {
            await Task.Yield();
            var measured = await GetMeasuredRollupsAsync(postgres, probe, scope, CancellationToken.None);
            var at = clock();
            lock (entry)
            {
                entry.Answer = measured;
                entry.AtUtc = at;
            }
        }
        catch (Exception)
        {
            /* The stale answer keeps serving until it passes the limit; the next call that finds it old starts another refresh. */
        }
    }

    /// <summary>
    /// The shared answer for <paramref name="postgres"/> and <paramref name="scope"/>. With <paramref name="allowStale"/>
    /// (#11841) an answer up to <see cref="RoutedStaleServeLimit"/> old is returned while one probe replaces it. A failed,
    /// over-age or floor-missing answer is awaited. Measured readers always wait.
    /// </summary>
    private static async ValueTask<ProbeAnswer> GetAnswerAsync(
        NpgsqlDataSource postgres,
        Func<NpgsqlDataSource, CancellationToken, Task<(RollupAvailability Rollups, RollupCoverage Coverage)>> probe,
        IReadOnlyCollection<string>? scope,
        CancellationToken cancellationToken,
        bool allowStale = false,
        Func<DateTime>? clock = null)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(probe);

        clock ??= static () => DateTime.UtcNow;
        var now = clock();
        var entry = EntryFor(postgres, scope);

        /* #10098: a scoped caller takes the data source's all-views answer while it is fresh: it holds every floor the scope needs. */
        if (scope is not null)
        {
            var all = s_entries.GetOrCreateValue(postgres);
            lock (all)
            {
                if (all.Probed && !CollectorCadence.IntervalElapsed(all.ProbedAtUtc, FreshNow(now, all.ProbedAtUtc, clock), ReprobeInterval))
                {
                    return all.Answer;
                }
            }
        }

        Task<ProbeAnswer> shared;
        TaskCompletionSource<ProbeAnswer>? lead = null;
        ProbeAnswer? stale = null;
        lock (entry)
        {
            now = FreshNow(now, entry.ProbedAtUtc, clock);
            if (entry.Probed && !CollectorCadence.IntervalElapsed(entry.ProbedAtUtc, now, ReprobeInterval))
            {
                return entry.Answer;
            }

            if (entry.InFlight is not { IsCompleted: false })
            {
                /* RunContinuationsAsynchronously: the waiters' continuations (the rest of each panel or daily
                   read) must not run inline on whichever thread completes the probe. */
                lead = new TaskCompletionSource<ProbeAnswer>(TaskCreationOptions.RunContinuationsAsynchronously);
                entry.InFlight = lead.Task;
                entry.ProbesStarted++;
            }

            shared = entry.InFlight;

            if (allowStale
                && entry.Probed
                && !entry.Answer.Failed
                && !CollectorCadence.IntervalElapsed(entry.MeasuredAtUtc, now, RoutedStaleServeLimit))
            {
                stale = entry.Answer;
            }
        }

        if (lead is not null)
        {
            /* Started outside the lock, and not awaited here: this caller is one waiter among any number, and
               its own cancellation below must not be the probe's. RunProbeAsync completes the source on every
               path and never throws, so the discarded task cannot fault. */
            _ = RunProbeAsync(entry, lead, postgres, probe, scope, clock);
        }

        if (stale is { } served)
        {
            return served;
        }

        return await shared.WaitAsync(cancellationToken);
    }

    /// <summary>#12477: probes stamp under the entry's lock, so a stamp ahead of a <paramref name="now"/> read before the lock was
    /// written after it; reread the clock so the answer's age is its true one. A stamp still ahead is a backwards step (#4732).</summary>
    private static DateTime FreshNow(DateTime now, DateTime stampedAtUtc, Func<DateTime> clock)
        => stampedAtUtc > now ? clock() : now;

    /// <summary>#10098: the entries a data source keeps for probes that measure a subset of the views, one per subset, apart from
    /// <see cref="s_entries"/> so a probe that left other floors unmeasured never shares a flight or a cached answer with a caller that reads them.</summary>
    private static readonly ConditionalWeakTable<NpgsqlDataSource, System.Collections.Concurrent.ConcurrentDictionary<string, Entry>> s_scopedEntries = new();

    private static Entry EntryFor(NpgsqlDataSource postgres, IReadOnlyCollection<string>? scope)
        => scope is null
            ? s_entries.GetOrCreateValue(postgres)
            : s_scopedEntries.GetOrCreateValue(postgres).GetOrAdd(
                string.Join('|', scope.OrderBy(view => view, StringComparer.Ordinal)),
                static _ => new Entry());

    /// <summary>#10098: whether <paramref name="coverage"/> still lacks a floor the caller reads. A scoped caller reads the views of
    /// <paramref name="scope"/>, so a view outside it that is still cold does not make the answer pending for that caller.</summary>
    private static bool IsPendingFor(RollupCoverage coverage, IReadOnlyCollection<string>? scope)
        => scope is null ? coverage.FloorsPending : coverage.FloorsPendingFor(scope);

    /// <summary>How many probes the gate has started for <paramref name="postgres"/>, the all-views entry and every scoped
    /// entry together — the figure a live test compares against the number of reads it raced
    /// (#3905). Diagnostic; nothing reads it in production.</summary>
    internal static int ProbesStartedFor(NpgsqlDataSource postgres)
    {
        var started = 0;
        var entry = s_entries.GetOrCreateValue(postgres);
        lock (entry)
        {
            started += entry.ProbesStarted;
        }

        foreach (var scoped in s_scopedEntries.GetOrCreateValue(postgres).Values)
        {
            lock (scoped)
            {
                started += scoped.ProbesStarted;
            }
        }

        return started;
    }

    private static async Task<(RollupAvailability Rollups, RollupCoverage Coverage)> ProbeAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        var rollups = await TimescaleSupport.DetectRollupsAsync(postgres, cancellationToken);
        var coverage = await TimescaleSupport.DetectRollupCoverageAsync(postgres, rollups, cancellationToken);
        return (rollups, coverage);
    }

    /// <summary>
    /// #10098: the probe behind the daily-summary reader's store gate. It measures only the floors the statement reads
    /// (<see cref="TimescaleSupport.DailySummaryFloorViews"/>) and leaves every other cold view unmeasured, reported as
    /// <see cref="RollupCoverage.FloorsPending"/>, so a first read waits on six sorts, not on every rollup's.
    /// </summary>
    private static async Task<(RollupAvailability Rollups, RollupCoverage Coverage)> DailySummaryProbeAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        var rollups = await TimescaleSupport.DetectRollupsAsync(postgres, cancellationToken);
        var coverage = await TimescaleSupport.DetectRollupCoverageAsync(postgres, rollups, TimescaleSupport.DailySummaryFloorViews, cancellationToken);
        return (rollups, coverage);
    }

    private static async Task RunProbeAsync(
        Entry entry,
        TaskCompletionSource<ProbeAnswer> lead,
        NpgsqlDataSource postgres,
        Func<NpgsqlDataSource, CancellationToken, Task<(RollupAvailability Rollups, RollupCoverage Coverage)>> probe,
        IReadOnlyCollection<string>? scope,
        Func<DateTime> clock)
    {
        ProbeAnswer answer;
        try
        {
            var (rollups, coverage) = await probe(postgres, CancellationToken.None);
            answer = new ProbeAnswer(rollups, coverage, Failed: false);
        }
        catch (Exception ex)
        {
            /* A store hiccup mid-probe must not fail the panel — raw is the safe answer for availability,
               and "no coverage evidence" leaves the age ladder in charge. The re-probe interval retries soon.
               Every exception, cancellation included: the probe runs on no caller's token, so nothing here
               is a caller asking to stop, and the shared task must complete for every waiter. Marked Failed
               so GetMeasuredRollupsAsync can refuse to route on it. */
            answer = new ProbeAnswer(RollupAvailability.None, RollupCoverage.Unknown, Failed: true);
            _ = ex;
        }

        lock (entry)
        {
            entry.Answer = answer;

            /* #5808: an answer with a floor still pending (the background drain is measuring a view that has no last
               floor) is served to this probe's waiters and not cached, so the next call re-probes, a catalog read,
               and routes on the measured floor once it lands instead of the null one for the whole interval. A view
               outside a scoped probe's views (#10098) is not a floor that caller reads, so it does not hold the answer back. */
            entry.Probed = !IsPendingFor(answer.Coverage, scope);
            entry.ProbedAtUtc = clock();
            if (!answer.Failed)
            {
                entry.MeasuredAtUtc = entry.ProbedAtUtc;
            }
        }

        lead.SetResult(answer);
    }

    /// <summary>
    /// The "partial window" notice for a compiled panel, or null. It fires when the routed tier's retention cannot reach
    /// the window's start, and states only that older points are missing, since several causes truncate alike.
    /// <see cref="RollupAvailability.None"/> gives no notice because nothing drops raw (#1665). Only tiered tables
    /// (<see cref="ComposeCaggCatalog"/>). On null the runner calls <see cref="BuildDataStartNoticeAsync"/>.
    /// <para>Measured beats assumed (#1759): with raw purges paused (#1680) raw holds months, so a real
    /// <paramref name="coverage"/> floor decides and the retention span is only the fallback.</para>
    /// </summary>
    internal static string? BuildRetentionNotice(
        string sourceTable, ComposeRoute route, DateTime windowStartUtc, DateTime nowUtc,
        RollupAvailability rollups, RollupCoverage coverage)
    {
        var cagg = ComposeCaggCatalog.For(sourceTable);
        /* #8549: wait_stats_daily is a plain view on a store without TimescaleDB, and the probe finds it there, so that flag alone
           does not make a rollup tier: a plain store has no tier to fall back from and gets no retention notice. */
        if ((rollups with { WaitStatsDaily = false, WaitStatsHourly = false }) == RollupAvailability.None || cagg is null)
        {
            return null;
        }

        ArgumentNullException.ThrowIfNull(coverage);

        TimeSpan retained;
        string tierName;
        DateTime? measuredOldest;
        switch (route.Tier)
        {
            case ComposeSourceTier.Raw:
            case ComposeSourceTier.HourlyRawEdges:
                retained = TimescaleSupport.RawRetentionSpan;
                tierName = "raw";
                measuredOldest = RollupCoverage.RawTableFor(cagg.HourlyView) is string rawTable
                    ? coverage.RawOldestOf(rawTable)
                    : null;
                break;
            case ComposeSourceTier.Hourly:
                retained = TimescaleSupport.HourlyRetentionSpan;
                tierName = "hourly rollup";
                measuredOldest = coverage.FloorOf(cagg.HourlyView);
                break;
            default:
                /* Daily is kept indefinitely, so its RETENTION always fits — but its COVERAGE need not, and
                   a daily rollup only reached by the router because nothing below it was measurably deeper
                   can still start after the window does (#1759). Measured only: with no floor there is
                   nothing to report, which is the pre-#1759 behaviour. */
                retained = TimeSpan.MaxValue;
                tierName = "daily rollup";
                measuredOldest = cagg.DailyView is null ? null : coverage.FloorOf(cagg.DailyView);
                if (measuredOldest is null)
                {
                    return null;
                }

                break;
        }

        var oldestHeld = measuredOldest ?? nowUtc - retained;
        if (windowStartUtc >= oldestHeld)
        {
            return null;
        }

        var windowDays = (nowUtc - windowStartUtc).TotalDays;
        var heldDays = (nowUtc - oldestHeld).TotalDays;
        /* Pluralise on the RENDERED number, not the raw double: heldDays formats as a whole number and windowDays
           to one decimal, so "1" is singular ("1 day") while "1.5" and "30" are plural — a one-day store no
           longer reads "reaches back about 1 days". */
        var heldText = heldDays.ToString("0", CultureInfo.InvariantCulture);
        var windowText = windowDays.ToString("0.#", CultureInfo.InvariantCulture);
        return string.Create(
            CultureInfo.InvariantCulture,
            $"partial window: this panel read the {tierName} tier, which on this store reaches back about {heldText} day{(heldText == "1" ? "" : "s")}, but the requested window starts {windowText} day{(windowText == "1" ? "" : "s")} back — older points are not included.");
    }

    /// <summary>
    /// The "partial window" notice for a panel whose data starts after its window, else null. Also null when no server
    /// in scope has a row or a logged run in the window, when the window lies wholly before coverage (the run log outlives
    /// the table), or when the probe fails. Coverage is per server over <see cref="DataStartSources"/>: the later of first
    /// collection and the retention edge, moved earlier by any row in the window. With no scheduled edge it is the oldest
    /// row (<see cref="DataWindowFloor"/>). Cut by <see cref="RawWindowFloor.IsTruncated"/>, as the Queries tab banner.
    /// <para>A failed probe logs at Debug, since this runs on every panel refresh.</para>
    /// </summary>
    internal static async Task<string?> BuildDataStartNoticeAsync(
        NpgsqlDataSource postgres, string sourceTable, ComposeRoute route, IReadOnlyList<string>? servers,
        DateTime windowStartUtc, DateTime windowEndUtc, int commandTimeoutSeconds, CancellationToken cancellationToken,
        ILogger? logger = null) =>
        (await FindDataStartNoticeAsync(
            postgres, sourceTable, route, servers, windowStartUtc, windowEndUtc, commandTimeoutSeconds, cancellationToken, logger))?.Text;

    /// <summary>
    /// The notice <see cref="BuildDataStartNoticeAsync"/> builds, with the instant it names (#4966), so the page can write the sentence
    /// again in the browser's zone. Null exactly when <see cref="BuildDataStartNoticeAsync"/> is.
    /// </summary>
    internal readonly record struct DataStartNotice(string Text, DateTime DataStartUtc);

    /// <summary><see cref="BuildDataStartNoticeAsync"/>, answering the instant the notice names as well as its text.</summary>
    internal static async Task<DataStartNotice?> FindDataStartNoticeAsync(
        NpgsqlDataSource postgres, string sourceTable, ComposeRoute route, IReadOnlyList<string>? servers,
        DateTime windowStartUtc, DateTime windowEndUtc, int commandTimeoutSeconds, CancellationToken cancellationToken,
        ILogger? logger = null) =>
        (await FindDataStartAsync(
            postgres, sourceTable, route, servers, windowStartUtc, windowEndUtc, commandTimeoutSeconds, cancellationToken, logger)).Notice;

    /// <summary><see cref="FindDataStartNoticeAsync"/> with the data's own start, which is also known when it lies too close to the window's start for a notice.</summary>
    internal static async Task<(DateTime? DataStartUtc, DataStartNotice? Notice)> FindDataStartAsync(
        NpgsqlDataSource postgres, string sourceTable, ComposeRoute route, IReadOnlyList<string>? servers,
        DateTime windowStartUtc, DateTime windowEndUtc, int commandTimeoutSeconds, CancellationToken cancellationToken,
        ILogger? logger = null)
    {
        var sources = DataStartSources(sourceTable, route);
        if (sources.Count == 0)
        {
            return (null, null);
        }

        DateTime? dataStart;
        try
        {
            dataStart = await DataWindowFloor.GetAsync(postgres, sources, servers, windowStartUtc, windowEndUtc, commandTimeoutSeconds, cancellationToken);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            logger?.LogDebug(ex, "The data-start probe for a composed panel over {SourceTable} failed; the panel is answered without a partial-window notice.", sourceTable);
            return (null, null);
        }

        return (dataStart, RawWindowFloor.IsTruncated(dataStart, windowStartUtc)
            ? new DataStartNotice(BuildDataStartNotice(dataStart!.Value, windowStartUtc, windowEndUtc), dataStart.Value)
            : null);
    }

    /// <summary>The text of <see cref="BuildDataStartNoticeAsync"/>'s notice: where the data starts, where the
    /// window started, and the window the panel really covers, all in UTC.</summary>
    internal static string BuildDataStartNotice(DateTime dataStartUtc, DateTime windowStartUtc, DateTime windowEndUtc) =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"partial window: this panel's data starts at {dataStartUtc:yyyy-MM-dd HH:mm} UTC, after the window's start at {windowStartUtc:yyyy-MM-dd HH:mm} UTC. The panel covers {dataStartUtc:yyyy-MM-dd HH:mm} to {windowEndUtc:yyyy-MM-dd HH:mm} UTC.");

    /* A quiet range and an unwatched one both answer 0 or no row from these, so a panel over them is judged even when it has rows (#13018). */
    private static readonly HashSet<string> s_eventTables = new(StringComparer.Ordinal)
    {
        "deadlocks", "blocked_process_reports", "dmv_blocking_snapshots", "default_trace_events", "long_query_completions",
        "system_health_events", "job_history", "plan_correction",
    };

    /* The panel's rows are already read, so a slow notice must not hold them back: past this the panel is answered without it (#13018). */
    private const int UnwatchedReadSeconds = 5;

    /// <summary>
    /// The notice for a panel whose source collector did not watch the whole window on every server in scope (#13018), else null. Null too for
    /// a snapshot source that returned values, a source with no collector, a server whose engine does not run it, and a failed read.
    /// </summary>
    /// <param name="authorizedServerIds">The only servers the caller may be told about, or null for all.</param>
    /// <param name="heldElsewhere">A rollup or an interval table served the panel, so the runs alone decide.</param>
    internal static async Task<string?> FindUnwatchedNoticeAsync(
        NpgsqlDataSource postgres, string sourceTable, bool rowsHoldNothing, bool heldElsewhere, IReadOnlyList<string>? servers,
        IReadOnlyList<int>? authorizedServerIds, DateTime windowStartUtc, DateTime windowEndUtc, int commandTimeoutSeconds,
        CancellationToken cancellationToken, ILogger? logger = null)
    {
        if ((!rowsHoldNothing && !s_eventTables.Contains(sourceTable))
            || !DataWindowFloor.Source.TryForCollectorTable(sourceTable, out var source)
            || (source.LogCollectorName ?? source.CollectorName)?.ToLowerInvariant() is not { } collector)
        {
            return null;
        }

        void Failed(Exception ex) =>
            logger?.LogDebug(ex, "The watched range of a composed panel over {SourceTable} could not be read; the panel is answered without its notice.", sourceTable);

        var readSeconds = Math.Min(commandTimeoutSeconds, UnwatchedReadSeconds);
        /* One server's verdict comes from reads with their own longer timeout, so the token holds those to the cap. */
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(TimeSpan.FromSeconds(UnwatchedReadSeconds));

        try
        {
            var names = new Dictionary<int, string>();
            await using (var command = postgres.CreateCommand(
                "SELECT server_id, server_name FROM collect.servers WHERE CASE WHEN $1::text[] IS NULL THEN is_enabled ELSE server_name = ANY($1) END AND ($2::integer[] IS NULL OR server_id = ANY($2))"))
            {
                command.CommandTimeout = readSeconds;
                command.Parameters.Add(new NpgsqlParameter
                {
                    NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text,
                    Value = servers is { Count: > 0 } ? servers.ToArray() : DBNull.Value,
                });
                command.Parameters.Add(new NpgsqlParameter
                {
                    NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Integer,
                    Value = authorizedServerIds is null ? DBNull.Value : authorizedServerIds.ToArray(),
                });
                await using var reader = await command.ExecuteReaderAsync(deadline.Token);
                while (await reader.ReadAsync(deadline.Token))
                {
                    names[reader.GetInt32(0)] = reader.GetString(1);
                }
            }

            var gated = await FleetEngineGatedCollectors.ReadAsync(postgres, readSeconds, deadline.Token);
            var pairs = names.Keys.Where(id => gated.GetValueOrDefault(id)?.Contains(collector) != true).Select(id => (id, collector)).ToList();
            if (pairs.Count == 0)
            {
                return null;
            }

            /* Several servers are judged on their runs alone, so a fleet panel costs no read per server. */
            var verdicts = await CardWatchReader.JudgePairsAsync(
                postgres, pairs, (_, _) => heldElsewhere || pairs.Count > 1, windowStartUtc, windowEndUtc, readSeconds,
                onFailure: Failed, overRows: true, cancellationToken: deadline.Token);
            if (WatchVerdict.NoticeFor(verdicts.Select(v => (names[v.Key.ServerId], v.Value)).ToList()) is { } notice)
            {
                return notice;
            }

            /* The run log outlives most tables, so good runs do not show that the rows of an old range are still held. A table with no purge
               edge has only its oldest row to go by, which a quiet table does not have, so it is not asked. No verdict is a failed read. */
            if (pairs.Count == 1 || verdicts.Count == 0 || heldElsewhere || source.RetentionDefaultDays is null || windowEndUtc >= DateTime.UtcNow.AddDays(-1))
            {
                return null;
            }

            /* Read up to now: with the window's end, a start after it and no run at all both answer null. */
            var floor = await DataWindowFloor.GetAsync(
                postgres, [source], pairs.Select(p => names[p.id]).ToList(), windowStartUtc, DateTime.UtcNow, readSeconds, deadline.Token);
            return floor >= windowEndUtc
                ? "The store no longer holds the rows from the time of this range, so it cannot show whether anything happened."
                : null;
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            Failed(ex);
            return null;
        }
    }

    /// <summary>The notice for a newest-first list that hit its row cap (#4966): the grid shows the newest rows back to
    /// <paramref name="oldestShownUtc"/> and stops at its row limit, whatever the store holds before it. Times are UTC like
    /// <see cref="BuildDataStartNotice"/>'s and the sentence keeps its "partial window:" opening so the page draws both alike. It makes
    /// no claim about the store.</summary>
    internal static string BuildCappedListNotice(DateTime oldestShownUtc, DateTime windowStartUtc, DateTime windowEndUtc) =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"partial window: this grid shows only the newest rows, back to {oldestShownUtc:yyyy-MM-dd HH:mm} UTC, because it stops at its row limit. The window started at {windowStartUtc:yyyy-MM-dd HH:mm} UTC. The grid covers {oldestShownUtc:yyyy-MM-dd HH:mm} to {windowEndUtc:yyyy-MM-dd HH:mm} UTC.");

    /// <summary>
    /// The relations a compiled panel read, as data-start probe sources: the raw table (none when it has no index to
    /// probe), or each rollup in <see cref="ComposeRoute.CaggFromClause"/>, checked against the registry before it is
    /// spliced. A superseded rollup is probed whole. Its successor is probed from
    /// <see cref="ComposeRoute.StitchBoundaryUtc"/> up, since earlier buckets cannot move the start. A rollup route with
    /// no FROM clause is a router defect and throws.
    /// </summary>
    internal static IReadOnlyList<DataWindowFloor.Source> DataStartSources(string sourceTable, ComposeRoute route)
    {
        if (!route.IsCagg)
        {
            return DataWindowFloor.Source.TryForCollectorTable(sourceTable, out var raw) ? [raw] : [];
        }

        var fromClause = route.CaggFromClause
            ?? throw new ArgumentException("a rollup route carries the FROM clause the router built; the data-start probe reads the relations it names off that clause.", nameof(route));
        var relations = s_collectRelation.Matches(fromClause).Select(m => m.Groups[1].Value).Distinct(StringComparer.Ordinal).ToList();
        var sources = new List<DataWindowFloor.Source>();
        foreach (var relation in relations)
        {
            DateTime? lowerBound = route.StitchBoundaryUtc is { } boundary && IsSuccessorOfAnother(relation, relations) ? boundary : null;
            if (DataWindowFloor.Source.TryForRollup(relation, out var rollup, lowerBound))
            {
                sources.Add(rollup);
            }
        }

        return sources;
    }

    /* The registry's pairs: an hourly legacy and its successor (TimescaleSupport.SuccessorOf), the successor's io hourly
       (TimescaleSupport.IoSuccessorOf, which serves in the successor's place and so takes the same bound), a daily legacy and
       its successor daily (TimescaleSupport.SupersededDailyRollups). */
    private static bool IsSuccessorOfAnother(string relation, IReadOnlyList<string> clauseRelations) =>
        clauseRelations.Any(other =>
            string.Equals(TimescaleSupport.SuccessorOf(other), relation, StringComparison.Ordinal)
            || (TimescaleSupport.SuccessorOf(other) is { } successor
                && string.Equals(TimescaleSupport.IoSuccessorOf(successor), relation, StringComparison.Ordinal))
            || TimescaleSupport.SupersededDailyRollups.Any(p =>
                string.Equals(p.LegacyDaily, other, StringComparison.Ordinal) && string.Equals(p.SuccessorDaily, relation, StringComparison.Ordinal)));

    private static readonly Regex s_collectRelation =
        new(@"\b" + Regex.Escape(PgSchemaGenerator.CollectSchema) + @"\.([a-z_][a-z0-9_]*)\b", RegexOptions.CultureInvariant);

    /// <summary>
    /// The row-cap sibling of <see cref="BuildRetentionNotice"/> (#1687): a time-series panel over
    /// <see cref="ComposeLimits.HardRowCap"/> is cut by the compiler's LIMIT, so the numbers are right and the window is
    /// wrong. <paramref name="rowCount"/> landing exactly on the cap is the only signal, so an exact fit reports too.
    /// <para>Time-series shapes only: a server-chosen Ranked limit has <see cref="BuildDefaultTopNNotice"/>.</para>
    /// <para>#7729: <paramref name="firstBucketUtc"/>, the earliest bucket held, says where the data starts.</para>
    /// </summary>
    internal static string? BuildRowCapNotice(PanelMode mode, int rowCount, DateTime? firstBucketUtc = null)
    {
        if (mode is not (PanelMode.TimeSeries or PanelMode.RankedTimeSeries) || rowCount < ComposeLimits.HardRowCap)
        {
            return null;
        }

        var from = firstBucketUtc is { } first ? string.Create(CultureInfo.InvariantCulture, $", from {first:yyyy-MM-dd HH:mm} UTC") : string.Empty;
        return string.Create(
            CultureInfo.InvariantCulture,
            $"Row cap reached. This panel shows the most recent {ComposeLimits.HardRowCap:N0} buckets of the window{from}, not the whole of it. Coarsen the time bucket or narrow the group-by to fit the window into fewer rows.");
    }

    /// <summary>The notice for a grouped table cut at the limit the server chose (#12833).</summary>
    internal static string BuildDefaultTopNNotice(int topN) =>
        string.Create(CultureInfo.InvariantCulture, $"The result stops at the highest {topN:N0} groups, highest first, and more groups exist. Add a filter or set topN to narrow it.");

    /// <summary>
    /// Joins the notices that apply into the single <c>notice</c> string the payload carries, or null when none do. Separate so the
    /// all-of-them behavior is testable: retention and the row cap truncate from opposite ends and a panel can hit both, and showing one
    /// would under-report the worst-off panel.
    /// </summary>
    internal static string? CombineNotices(params string?[] notices)
    {
        var present = notices.Where(n => !string.IsNullOrWhiteSpace(n)).ToArray();
        return present.Length == 0 ? null : string.Join(" ", present);
    }
}
