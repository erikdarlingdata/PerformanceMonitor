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
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The service's cached answer to "which retention rollups does this store have, and how far back has each
/// materialized?" (#1665 — the composer's arm of the #1664 availability guard; since #3905 also the gate the
/// daily-summary reader routes on), plus the "partial window, and says so" notice for the routes that
/// availability (or the value-remap/dimension-coverage gates) forced below what the window's age wanted.
/// Caching follows the viewer's <c>GetRollupAvailabilityAsync</c>: the answer is re-probed at most every
/// <see cref="ReprobeInterval"/>, unconditionally since #1759 (see <see cref="GetRollupsAsync(NpgsqlDataSource, CancellationToken)"/>),
/// so an ensure sweep or a backfill finishing mid-session converges without a restart; a failed probe answers
/// <see cref="RollupAvailability.None"/> — raw always exists, so "route everything to raw" is the never-wrong
/// fallback. Keyed per data source (not a bare static) so gated-live tests spinning several stores in one
/// process can never bleed one store's shape into another's.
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
    /// The store's rollup availability AND each rollup's materialized-coverage floor, probed lazily and
    /// cached per data source.
    ///
    /// <para><b>Coverage expires even when availability does not (#1759).</b> Availability is permanent once
    /// complete — a created aggregate is never dropped outside the service's own reshape sweep — but a
    /// coverage floor MOVES: a <c>--backfill-rollups</c> run pushes it backwards, a retention drop pushes it
    /// forwards. Caching the pair on availability's permanent terms would pin a pre-backfill floor for the
    /// life of the process, so an operator who just backfilled would keep getting raw fallbacks until a
    /// restart. The <see cref="ReprobeInterval"/> TTL therefore applies unconditionally, and the
    /// <c>AllPresent</c> shortcut is deliberately gone.</para>
    ///
    /// <para><b>One probe in flight per data source (#3905).</b> This used to be "benignly racy": concurrent
    /// callers that found the cache stale each ran the probe, on the argument that it was two small lookups.
    /// Neither half held. The daily-summary reader now reads coverage through here too, agents race their
    /// daily reads, the compose panels, trend tools and custom alerts read the same gate, and on the largest
    /// production store the coverage probe is >= 1.7 s on a quiet minute, not a small lookup. So a stale cache
    /// is refreshed by exactly one probe and every caller that arrives while it runs awaits that one: the
    /// single-flight shape of <c>DarlingFleetReader.CollectionHealthMemo</c> (#3735), for its reasons. The
    /// shared probe runs on <see cref="CancellationToken.None"/>, so a caller's token releases only that
    /// caller's wait, and the probe cannot fault the shared task: a failure is the cached raw fallback below,
    /// as before. A reader that must not route on that fallback reads
    /// <see cref="GetMeasuredRollupsAsync(NpgsqlDataSource, CancellationToken)"/> instead.</para>
    /// </summary>
    internal static ValueTask<(RollupAvailability Rollups, RollupCoverage Coverage)> GetRollupsAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken)
        => GetRollupsAsync(postgres, ProbeAsync, cancellationToken);

    /// <summary>
    /// <see cref="GetRollupsAsync(NpgsqlDataSource, CancellationToken)"/> with the probe substitutable, so a
    /// test can count and pace executions without a store. <paramref name="probe"/> is called with
    /// <see cref="CancellationToken.None"/>: the cache, not the caller, decides the probe's lifetime.
    /// </summary>
    internal static ValueTask<(RollupAvailability Rollups, RollupCoverage Coverage)> GetRollupsAsync(
        NpgsqlDataSource postgres,
        Func<NpgsqlDataSource, CancellationToken, Task<(RollupAvailability Rollups, RollupCoverage Coverage)>> probe,
        CancellationToken cancellationToken)
        => GetRollupsAsync(postgres, probe, null, null, cancellationToken);

    /// <summary>
    /// #11841: <see cref="GetRollupsAsync(NpgsqlDataSource, CancellationToken)"/> for a reader of the floors of <paramref name="scope"/>
    /// only. The probe measures those views inline and leaves every other cold view to the caller that reads it, so a first read waits
    /// on the floors it needs and not on every rollup's. The answer is kept apart from the all-views one (see
    /// <see cref="GetMeasuredRollupsAsync(NpgsqlDataSource, Func{NpgsqlDataSource, CancellationToken, Task{ValueTuple{RollupAvailability, RollupCoverage}}}, IReadOnlyCollection{string}, CancellationToken)"/>),
    /// so a floor outside the scope never reaches a caller that reads it as a measured one. Pass only the views the caller's routing
    /// reads, floors and ceilings both, and name them where the reads are made.
    /// </summary>
    internal static ValueTask<(RollupAvailability Rollups, RollupCoverage Coverage)> GetRollupsAsync(
        NpgsqlDataSource postgres, IReadOnlyCollection<string> scope, CancellationToken cancellationToken)
        => GetRollupsAsync(postgres, ScopedProbeAsync(scope), scope, null, cancellationToken);

    /// <summary>
    /// The probe and the clock substitutable (<paramref name="clock"/> null is the wall clock), <paramref name="scope"/> null for every
    /// view. A probe that measured the answer within <see cref="RoutedStaleServeLimit"/> is served at once after
    /// <see cref="ReprobeInterval"/> while one background probe replaces it (#11841), and a failed probe never is: see
    /// <see cref="GetAnswerAsync"/>.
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

    /// <summary>#11841: how long after it was measured a store's answer may still be served at once to a <see cref="GetRollupsAsync(NpgsqlDataSource, CancellationToken)"/>
    /// caller that finds <see cref="ReprobeInterval"/> run out, while one background probe replaces it. It is twice the interval: the
    /// time between two probes, once. A floor, a rollup's or a raw table's, moves later when retention drops the chunk under it, and an answer that still holds the
    /// floor from before the drop claims coverage one chunk too early at the window's old edge until the probe lands. That exposure
    /// is bounded by this age. It is tighter than the daily summary's <see cref="StaleServeLimit"/>, since the daily summary never
    /// changes a count and these readers do. A caller that finds only an older answer waits for the probe.</summary>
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
    /// The same cached gate, for a reader whose numbers the failure fallback would falsify (#3905: the daily
    /// summary).
    ///
    /// <para>The fallback is <see cref="RollupAvailability.None"/>, and <see cref="RetentionTierRouter"/> sends
    /// None to raw for any window. The compose panels accept that: raw is complete on a plain-PostgreSQL store,
    /// and on a TimescaleDB one a panel without its rollup reads as a partial window. The daily summary cannot.
    /// On a TimescaleDB store whose raw purges are armed, raw <c>query_stats</c> holds four days, so a month
    /// routed to raw prints <c>unique_queries = 0</c> for every older day. That is not NULL and not in
    /// <c>days_missing</c>: it is the #3653 A6 lie, told for as long as the failure stays cached. Before #3905
    /// a failed probe failed this reader's call instead, because it probed per call and let the exception
    /// through. So a cached failure is not an answer here. This reader probes again itself, on its own token,
    /// exactly as it did per call before, and a probe that fails again surfaces as the caller's error. A
    /// success is used and not written back: the failure fallback and its interval are the compose panels'
    /// contract. Every measured answer, which is every answer on a healthy store, is the cached one.</para>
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
    /// #10098: the overload above for a probe that measures the floors of <paramref name="scope"/> only (null is every view,
    /// the overload above). The data
    /// source's answer for that scope is cached and shared apart from the all-views one: it counts as measured, and is served
    /// for the interval, when no view of the scope is pending, whatever the views outside it are doing, which is the
    /// answer a probe that measured every view inline would have cached. Another caller's shared entry is never handed a
    /// scoped answer, because a floor outside the scope is missing from it. An all-views answer fresh in the shared entry is
    /// served to a scoped caller, since it holds every floor the scope needs.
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
    /// #8824: <see cref="GetMeasuredRollupsAsync(NpgsqlDataSource, CancellationToken)"/> for the daily-summary reader, kept per
    /// STORE (<paramref name="storeKey"/>, from <see cref="DailySummaryRangeCache.StoreKeyFor"/>) instead of per data source.
    /// The service reads one store through three pools, and the warm pass runs through the worker's: a probe it made never served
    /// the web host's first read of a server, and the coverage probe is the longest statement of that read on a large store
    /// (#3905: 1.7 s and more). It also ages differently from the per-data-source gate. A measured answer older than
    /// <see cref="ReprobeInterval"/> and younger than <see cref="StaleServeLimit"/> is returned at once and one background probe
    /// (through the pool of the call that found it old, on no caller's token) replaces it, so a first visit after a warm pass waits
    /// for no probe. The reader's own argument covers it: a cached floor moves a window to another tier for at most the age of the
    /// answer and never changes a count. An answer older than the limit, or none, is awaited as before, and a failed probe is
    /// never cached or served (<see cref="GetMeasuredRollupsAsync(NpgsqlDataSource, CancellationToken)"/> probes again).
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
    /// The shared answer for <paramref name="postgres"/> and <paramref name="scope"/>. <paramref name="allowStale"/> (#11841, only the
    /// <see cref="GetRollupsAsync(NpgsqlDataSource, CancellationToken)"/> callers): an answer older than <see cref="ReprobeInterval"/> and
    /// measured within <see cref="RoutedStaleServeLimit"/> is returned at once, and one probe replaces it in the background. Only a
    /// measured answer is served that way: a failed one, one still missing a floor the caller reads, and one past the limit are awaited
    /// from a fresh probe, so the age of what a reader routes on never passes the limit. The measured readers
    /// (<see cref="GetMeasuredRollupsAsync(NpgsqlDataSource, CancellationToken)"/>) keep waiting.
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
                if (all.Probed && !CollectorCadence.IntervalElapsed(all.ProbedAtUtc, now, ReprobeInterval))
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
    /// #10098: the probe behind the daily-summary reader's store gate. It measures on the calling thread only the floors the
    /// daily summary statement reads (<see cref="TimescaleSupport.DailySummaryFloorViews"/>) and leaves every other cold view
    /// unmeasured and unqueued, which the answer reports as <see cref="RollupCoverage.FloorsPending"/>. The statement names no
    /// floor of those views, so a first read waits on six sorts, not on every rollup's.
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
    /// The caller-facing "partial window" notice for a compiled panel, or null when the route can honestly
    /// serve the whole window. Fires when the route landed on a tier whose RETENTION cannot reach the
    /// window's start on a retention-active store: raw keeps ~<see cref="TimescaleSupport.RawRetentionInterval"/>,
    /// the hourly CAGG ~<see cref="TimescaleSupport.HourlyRetentionInterval"/>, the daily CAGG everything.
    /// Deliberately states the FACT (older points are missing) without guessing the cause — the same raw
    /// route is reached by a missing rollup, a value expression the CAGG can't remap, or an uncovered
    /// dimension, and all of them truncate identically. On a store with no rollups at all
    /// (<see cref="RollupAvailability.None"/> — plain PostgreSQL, or a failed probe) there is no notice:
    /// without the extension no retention policy ever drops raw, so raw holds the complete answer (#1665).
    /// Scoped to the TIERED tables (<see cref="ComposeCaggCatalog"/>): every other source reaches Raw via
    /// the no-CAGG early return and lives on the 30-day collector purge, not the 4-day tier — a 7-day
    /// wait_stats panel is complete on raw, and a notice there would be a false alarm. When this returns null,
    /// the runner asks where the panel's own rows start instead (<see cref="BuildDataStartNoticeAsync"/>), which
    /// covers those sources, a store with no rollups, and one server whose rows start later than the rest.
    ///
    /// <para><b>MEASURED beats assumed (#1759).</b> The retention SPAN is only a proxy for how far a tier
    /// reaches, and on the stores #1759 is about it is the wrong proxy in the dangerous direction: their raw
    /// purges are HELD PAUSED by the #1680 arming gate, so raw holds months rather than the ~4 days its
    /// policy nominally keeps. Left assuming, this would stamp "older points are not included" on precisely
    /// the coverage-fallback panels that are in fact COMPLETE — a false alarm introduced by the fix. So when
    /// <paramref name="coverage"/> carries a real floor for the routed tier, that floor decides; the span is
    /// the fallback for an unmeasured store, which reproduces the pre-#1759 text exactly.</para>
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
    /// The "partial window" notice for a panel whose coverage starts after its window does, or null when coverage
    /// reaches the window's start (whether or not the window holds rows), when no server in scope holds a row or
    /// logged a run in the window, when the window lies wholly before the coverage (the run log outlives the table,
    /// so a logged run makes a server count in a window whose rows are purged; its coverage then starts after the
    /// window ends and there is none to report), or when the probe fails (a failed probe costs the panel its notice,
    /// never its chart; a caller that cancelled still sees the cancellation). Coverage is read per server for the relations
    /// the panel read (<see cref="DataStartSources"/>): the later of the server's first collection and the table's
    /// retention edge, moved earlier by any row it holds in the window; for a source the schedule gives no edge
    /// (a rollup, the raw relations the gated purge owns, a baseline-floored collector) the oldest row the server
    /// holds at or before the window's end (<see cref="DataWindowFloor"/>). It names no cause: retention and a
    /// server added last week truncate the same way.
    /// The same <see cref="RawWindowFloor.IsTruncated"/> slack the Queries tab's "Showing since" banner uses
    /// decides, so the two surfaces call the same window cut.
    ///
    /// <para>A probe that fails is reported through <paramref name="logger"/> at Debug, with the exception: the panel
    /// is still answered (only its notice is lost), and this runs once per panel run, so a standing fault at Warning
    /// would put a line in the service log on every refresh of every panel. That is also the level, and the logger,
    /// the runner's read-latency recording uses for a failure that never fails the request. Null reports nothing.</para>
    /// </summary>
    internal static async Task<string?> BuildDataStartNoticeAsync(
        NpgsqlDataSource postgres, string sourceTable, ComposeRoute route, IReadOnlyList<string>? servers,
        DateTime windowStartUtc, DateTime windowEndUtc, int commandTimeoutSeconds, CancellationToken cancellationToken,
        ILogger? logger = null) =>
        (await FindDataStartNoticeAsync(
            postgres, sourceTable, route, servers, windowStartUtc, windowEndUtc, commandTimeoutSeconds, cancellationToken, logger))?.Text;

    /// <summary>
    /// The notice <see cref="BuildDataStartNoticeAsync"/> builds, with the instant it names (#4966): the run's answer
    /// carries that instant beside the sentence, so the page can write the sentence again in the browser's zone. Null
    /// exactly when <see cref="BuildDataStartNoticeAsync"/> is.
    /// </summary>
    internal readonly record struct DataStartNotice(string Text, DateTime DataStartUtc);

    /// <summary><see cref="BuildDataStartNoticeAsync"/>, answering the instant the notice names as well as its text.</summary>
    internal static async Task<DataStartNotice?> FindDataStartNoticeAsync(
        NpgsqlDataSource postgres, string sourceTable, ComposeRoute route, IReadOnlyList<string>? servers,
        DateTime windowStartUtc, DateTime windowEndUtc, int commandTimeoutSeconds, CancellationToken cancellationToken,
        ILogger? logger = null)
    {
        var sources = DataStartSources(sourceTable, route);
        if (sources.Count == 0)
        {
            return null;
        }

        DateTime? dataStart;
        try
        {
            dataStart = await DataWindowFloor.GetAsync(postgres, sources, servers, windowStartUtc, windowEndUtc, commandTimeoutSeconds, cancellationToken);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            logger?.LogDebug(ex, "The data-start probe for a composed panel over {SourceTable} failed; the panel is answered without a partial-window notice.", sourceTable);
            return null;
        }

        return RawWindowFloor.IsTruncated(dataStart, windowStartUtc)
            ? new DataStartNotice(BuildDataStartNotice(dataStart!.Value, windowStartUtc, windowEndUtc), dataStart.Value)
            : null;
    }

    /// <summary>The text of <see cref="BuildDataStartNoticeAsync"/>'s notice: where the data starts, where the
    /// window started, and the window the panel really covers, all in UTC.</summary>
    internal static string BuildDataStartNotice(DateTime dataStartUtc, DateTime windowStartUtc, DateTime windowEndUtc) =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"partial window: this panel's data starts at {dataStartUtc:yyyy-MM-dd HH:mm} UTC, after the window's start at {windowStartUtc:yyyy-MM-dd HH:mm} UTC. The panel covers {dataStartUtc:yyyy-MM-dd HH:mm} to {windowEndUtc:yyyy-MM-dd HH:mm} UTC.");

    /// <summary>The notice for a newest-first list that hit its row cap (#4966): the grid shows the newest rows back to
    /// <paramref name="oldestShownUtc"/> and stops there because of its row limit, whatever the store holds before it.
    /// The window's start and end are in UTC like <see cref="BuildDataStartNotice"/>'s, and the sentence keeps its
    /// "partial window:" opening, so the page draws both the same way. It makes no claim about the store: the
    /// rows before that time may exist, and the grid does not show them.</summary>
    internal static string BuildCappedListNotice(DateTime oldestShownUtc, DateTime windowStartUtc, DateTime windowEndUtc) =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"partial window: this grid shows only the newest rows, back to {oldestShownUtc:yyyy-MM-dd HH:mm} UTC, because it stops at its row limit. The window started at {windowStartUtc:yyyy-MM-dd HH:mm} UTC. The grid covers {oldestShownUtc:yyyy-MM-dd HH:mm} to {windowEndUtc:yyyy-MM-dd HH:mm} UTC.");

    /// <summary>
    /// The relations a compiled panel read, as data-start probe sources: the raw table on a raw route (none when
    /// the probe cannot read it by index, <see cref="DataWindowFloor.Source.TryForCollectorTable"/>), or each rollup
    /// a rollup route's FROM clause names, both halves when the route stitches a superseded rollup to its
    /// successor. Read off the FROM clause the router built (<see cref="ComposeRoute.CaggFromClause"/>, set on every
    /// rollup route, the day-grain daily included), so the probe asks about exactly what the panel read, and each
    /// name is checked against the rollup registry (<see cref="DataWindowFloor.Source.TryForRollup"/>) before the
    /// probe splices it. Each half is probed within the bounds the route reads it. The superseded half is probed
    /// whole: the route reads it below the stitch boundary, and its oldest bucket is where the stitched read starts.
    /// The successor is probed from the boundary up (<see cref="ComposeRoute.StitchBoundaryUtc"/>, the value the
    /// router carried, never read out of the clause text), because that is all the route reads of it: a bucket it
    /// holds below the boundary (a wide refresh after the boundary was measured) cannot move the start earlier.
    /// The successor is the clause's relation the registry names as another one's successor, so the bound does not
    /// depend on the order the clause lists them in. A rollup route without a FROM clause is a router defect, and
    /// throws: there is no relation name to fall back to that is known to be the one the panel read.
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
    /// The row-cap sibling of <see cref="BuildRetentionNotice"/> (#1687): a time-series panel whose
    /// (buckets × groups) product exceeds <see cref="ComposeLimits.HardRowCap"/> is truncated by the
    /// compiler's LIMIT, and the caller must be told — the same silent-truncation class as the retention
    /// gaps, where the numbers are right and the WINDOW is wrong.
    ///
    /// <para>Detected by <paramref name="rowCount"/> landing EXACTLY on the cap, which is the only signal
    /// available: the compiler cannot know the product ahead of time (it depends on the data's group
    /// cardinality, not the spec). That means a panel producing exactly 10,000 rows on its own is
    /// reported as capped — a false positive, deliberately accepted. Erring toward an unnecessary notice
    /// beats erring toward a truncated chart that looks complete, and the reverse mistake is the bug this
    /// exists to fix.</para>
    ///
    /// <para>TIME-SERIES SHAPES ONLY — plain and the #2734 rank-then-bucket alike, whose row count is
    /// series × buckets (the bound topN LIMIT lives in its rank CTE, not on the rows). A Ranked panel's
    /// LIMIT is the user's own topN — hitting it is the request being honored, not truncation — and
    /// Scalar is a single row.</para>
    ///
    /// <para>#7729: <paramref name="firstBucketUtc"/> is the earliest bucket the capped rows hold, so the sentence says where the data starts: the chart's axis
    /// still runs over the whole window, and a reader cannot tell from it that its left part was cut. Null when the rows carry no readable bucket.</para>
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

    /// <summary>
    /// Joins the notices that apply into the single <c>notice</c> string the payload carries, or null when
    /// none do. Kept as its own function so the ALL-of-them behavior is testable: retention and the row cap
    /// truncate a panel from opposite ends and a panel can hit both at once, so showing one and dropping
    /// the other would under-report precisely the worst-off panel — the same silent-truncation failure
    /// these notices exist to end.
    /// </summary>
    internal static string? CombineNotices(params string?[] notices)
    {
        var present = notices.Where(n => !string.IsNullOrWhiteSpace(n)).ToArray();
        return present.Length == 0 ? null : string.Join(" ", present);
    }
}
