/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Darling.Service.Hosting;

/// <summary>
/// A per-source delay that grows after failed credential checks, for the surfaces reachable before a credential: the web
/// dashboard's token sign-in and the MCP host's bearer check. Without it a token can be tried at line rate from inside
/// <c>allowFrom</c> (on the MCP loopback bind, from any local process). The cost of the Nth attempt from one source doubles from
/// the <see cref="FreeFailures"/>th on, up to <see cref="MaxDelay"/>.
///
/// <para><see cref="BeginAttemptAsync"/> is one atomic step: under a single lock it checks the source's wait and the total budget
/// and, when the attempt may run, reserves it before any token is compared. A held attempt answers 429 with <c>Retry-After</c> and
/// compares nothing, so a correct credential inside the wait is refused too (otherwise the wait would reveal which attempt was
/// right). A reservation is in flight until the caller reports the comparison: <see cref="Accepted"/> gives it back,
/// <see cref="Missed"/> records a miss. Both count against the free allowance, so at most <see cref="FreeFailures"/> + 1 tokens
/// are compared before the wait starts, whatever the concurrency. An attempt that arrives when only in-flight reservations use up
/// the allowance is not answered 429, because they may be right tokens about to be given back: it waits (bounded by
/// <see cref="InFlightWaitLimit"/>, cancellable) and is decided again. A held attempt reserves nothing, so a client retrying on a
/// timer cannot lengthen its own wait.</para>
///
/// <para>Like <see cref="DarlingHttpRefusalLog"/>, this keys on a source address a network port hands out freely, so it is
/// bounded. A source quiet for <see cref="ForgetAfter"/> is forgotten, and past <see cref="DefaultMaxTrackedSources"/> the
/// longest-quiet entry is dropped. IPv6 sources are grouped by /64 and every loopback address is one source
/// (<see cref="SourceKey"/>). A total budget of <see cref="GlobalMaxAttempts"/> reservations per <see cref="GlobalWindow"/> holds
/// across every source, so rotating addresses does not multiply the attempts. A source that presented the right token within
/// <see cref="RecentSuccessWindow"/> is not held by the total budget (its own wait still applies), so failing sources cannot lock
/// out working clients. A proxy in front of the port makes every client one source unless it is in
/// <c>web.network.trustedProxies</c> (web host only). The MCP host reads no forwarded headers.</para>
///
/// <para>The waits live in memory, so a service restart clears them. Every decision takes the time as an argument, so the policy
/// is testable without a wait. Only the bounded in-flight wait uses real time.</para>
/// </summary>
internal sealed class DarlingSignInThrottle
{
    /// <summary>Failures a source may make before the first wait. Three covers a mistyped paste twice over
    /// without punishing anyone, and finding a token by trial takes far more than three.</summary>
    internal const int FreeFailures = 3;

    /// <summary>The wait after the first failure past <see cref="FreeFailures"/>; it doubles per failure.</summary>
    internal static readonly TimeSpan BaseDelay = TimeSpan.FromSeconds(2);

    /// <summary>The longest wait a source can accrue. Five minutes bounds a legitimate operator's worst case
    /// while holding a repeated-trial caller to twelve attempts an hour.</summary>
    internal static readonly TimeSpan MaxDelay = TimeSpan.FromMinutes(5);

    /// <summary>A source with no failure for this long is forgotten (its next failure is a first one).</summary>
    internal static readonly TimeSpan ForgetAfter = TimeSpan.FromMinutes(15);

    /// <summary>Distinct sources tracked at once before the longest-quiet one is dropped.</summary>
    internal const int DefaultMaxTrackedSources = 1024;

    /// <summary>IPv6 sources are grouped by this many leading bits. A /64 is the smallest block a provider
    /// or a LAN hands to one subscriber, and every host in it can choose any of 2^64 addresses, so grouping
    /// by the whole address would give one client a fresh allowance per request.</summary>
    internal const int Ipv6GroupPrefixBits = 64;

    /// <summary>The window the total budget is counted over. One hour is the unit the per-source limit is
    /// documented in (twelve attempts an hour at the longest wait).</summary>
    internal static readonly TimeSpan GlobalWindow = TimeSpan.FromHours(1);

    /// <summary>The most wrong tokens compared across all sources that have not recently shown the right one, in one
    /// <see cref="GlobalWindow"/>. It bounds comparisons when sources are many (rotating addresses). It is far below what finding a
    /// token takes (the floor is 16 characters) and above honest mistakes: fifteen sources in one hour, each using its three free
    /// misses and the one that starts its wait, make exactly sixty. A source that presented the right token recently is not held by
    /// it (<see cref="RecentSuccessWindow"/>).</summary>
    internal const int GlobalMaxAttempts = 60;

    /// <summary>How long a source counts as having presented the right token recently, which lifts the total-budget hold for it (its
    /// own wait still applies). It equals <see cref="GlobalWindow"/> because the hold is built from reservations made inside that
    /// window. Every success renews it. Only a matching token earns it, so a source cannot enter this map by failing.</summary>
    internal static readonly TimeSpan RecentSuccessWindow = GlobalWindow;

    /// <summary>Sources remembered as having presented the right token; the oldest is dropped past this.
    /// A LAN of operators and MCP clients is a few dozen sources at most.</summary>
    internal const int MaxRecentSuccessSources = 256;

    /// <summary>The longest an attempt waits for in-flight reservations to finish before it is answered 429.
    /// A reservation is in flight only for the token comparison (microseconds), so the normal wait is a
    /// few milliseconds; five seconds covers a stalled thread pool without holding a connection for long,
    /// and it is the same order as the first wait (<see cref="BaseDelay"/>).</summary>
    internal static readonly TimeSpan InFlightWaitLimit = TimeSpan.FromSeconds(5);

    /// <summary>The key every loopback address is throttled under (127.0.0.0/8, ::1 and the IPv4-mapped forms).
    /// A process on this host can pick any of them as its source address, so they are one source.</summary>
    internal const string LoopbackKey = "127.0.0.1";

    private readonly int _maxTrackedSources;
    private readonly int _globalMaxAttempts;
    private readonly TimeSpan _inFlightWaitLimit;
    private readonly object _sync = new();
    private readonly Dictionary<string, Entry> _perSource = new(StringComparer.Ordinal);
    private readonly Dictionary<string, DateTime> _recentSuccess = new(StringComparer.Ordinal);
    private readonly List<DateTime> _global = new();
    private TaskCompletionSource? _changed;

    public DarlingSignInThrottle(int? maxTrackedSources = null, int? globalMaxAttempts = null, TimeSpan? inFlightWaitLimit = null)
    {
        _maxTrackedSources = maxTrackedSources ?? DefaultMaxTrackedSources;
        _globalMaxAttempts = globalMaxAttempts ?? GlobalMaxAttempts;
        _inFlightWaitLimit = inFlightWaitLimit ?? InFlightWaitLimit;
    }

    /// <summary>PURE: the wait that follows <paramref name="failures"/> consecutive failures.</summary>
    internal static TimeSpan DelayAfter(int failures)
    {
        if (failures <= FreeFailures)
        {
            return TimeSpan.Zero;
        }

        var doublings = Math.Min(failures - FreeFailures - 1, 30);
        var ticks = BaseDelay.Ticks * (1L << doublings);
        return ticks >= MaxDelay.Ticks ? MaxDelay : TimeSpan.FromTicks(ticks);
    }

    /// <summary>PURE: the key a remote address is throttled under. An IPv4-mapped IPv6 address is the IPv4
    /// address; every loopback address is <see cref="LoopbackKey"/>; any other IPv6 address is its /64
    /// (<see cref="Ipv6GroupPrefixBits"/>); a missing address is one shared "unknown" source.</summary>
    internal static string SourceKey(IPAddress? remote)
    {
        if (remote is null)
        {
            return DarlingHttpRefusalLog.DescribeSource(null);
        }

        var ip = remote.IsIPv4MappedToIPv6 ? remote.MapToIPv4() : remote;
        if (IPAddress.IsLoopback(ip))
        {
            return LoopbackKey;
        }

        if (ip.AddressFamily != AddressFamily.InterNetworkV6)
        {
            return ip.ToString();
        }

        var bytes = ip.GetAddressBytes();
        Array.Clear(bytes, Ipv6GroupPrefixBits / 8, bytes.Length - Ipv6GroupPrefixBits / 8);
        return new IPAddress(bytes) + "/" + Ipv6GroupPrefixBits.ToString(CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// The one atomic step in front of every credential comparison, for a caller that can wait. It repeats <see cref="BeginAttempt"/>
    /// while the answer is pending: when only in-flight reservations (which may be right tokens about to be given back) use up the
    /// allowance, the attempt waits for one to finish, at most <see cref="InFlightWaitLimit"/> of real time, and is decided again. If
    /// the limit passes with them unresolved, the attempt is held for the delay <see cref="DelayAfter"/> gives the recorded misses
    /// plus those in-flight reservations, so its <c>Retry-After</c> is the real hold. Cancelling <paramref name="cancellationToken"/>
    /// throws <see cref="OperationCanceledException"/> and a waiting attempt holds no reservation. The returned attempt is reserved
    /// (compare once, then report <see cref="Accepted"/> or <see cref="Missed"/>) or held (answer 429, compare nothing).
    /// </summary>
    public async Task<SignInAttempt> BeginAttemptAsync(string source, Func<DateTime> clock, CancellationToken cancellationToken)
    {
        var started = Stopwatch.GetTimestamp();
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var attempt = Decide(source, clock(), out var changed);
            if (!attempt.IsPending)
            {
                return attempt;
            }

            var remaining = _inFlightWaitLimit - Stopwatch.GetElapsedTime(started);
            if (remaining <= TimeSpan.Zero)
            {
                return SignInAttempt.Held(attempt.RetryAfter, SignInHold.Source);
            }

            using var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            await Task.WhenAny(changed!, Task.Delay(remaining, stop.Token)).ConfigureAwait(false);
            stop.Cancel();
        }
    }

    /// <summary>
    /// The synchronous form of the atomic step: decides now, never waits. When the source is inside its wait, or the total budget is
    /// spent and the source has no recent success, the attempt is held and nothing is reserved. When only in-flight reservations use
    /// up the allowance the answer is pending (<see cref="SignInAttempt.IsPending"/>), nothing is reserved and
    /// <see cref="BeginAttemptAsync"/> waits and asks again. Otherwise the attempt is reserved and the caller compares once, then
    /// reports <see cref="Accepted"/> or <see cref="Missed"/>.
    /// </summary>
    public SignInAttempt BeginAttempt(string source, DateTime nowUtc) => Decide(source, nowUtc, out _);

    private SignInAttempt Decide(string source, DateTime nowUtc, out Task? changed)
    {
        changed = null;
        lock (_sync)
        {
            Forget(nowUtc);
            ForgetGlobal(nowUtc);
            ForgetSuccesses(nowUtc);

            /* The source's own wait comes from its RECORDED misses only. */
            var sourceWait = TimeSpan.Zero;
            _perSource.TryGetValue(source, out var entry);
            if (entry is not null && entry.Misses > 0)
            {
                var until = entry.LastMissUtc + DelayAfter(entry.Misses);
                if (until > nowUtc)
                {
                    sourceWait = until - nowUtc;
                }
            }

            /* The total hold does not apply to a source that presented the right token recently; the source's
               own wait above still does. */
            var totalWait = TimeSpan.Zero;
            if (_global.Count >= _globalMaxAttempts && !_recentSuccess.ContainsKey(source))
            {
                var freesAt = _global[0] + GlobalWindow;
                totalWait = freesAt > nowUtc ? freesAt - nowUtc : TimeSpan.Zero;
            }

            if (sourceWait > TimeSpan.Zero || totalWait > TimeSpan.Zero)
            {
                return totalWait > sourceWait
                    ? SignInAttempt.Held(totalWait, SignInHold.Total)
                    : SignInAttempt.Held(sourceWait, SignInHold.Source);
            }

            /* In-flight reservations count against the allowance exactly as recorded misses do (so the number
               compared stays exact), but they are not yet failures: if the wait would be in force only because
               of them, this attempt waits for one to finish instead of being refused. */
            if (entry is not null && entry.InFlight > 0)
            {
                var until = entry.LastReservedUtc + DelayAfter(entry.Misses + entry.InFlight);
                if (until > nowUtc)
                {
                    _changed ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    changed = _changed.Task;
                    return SignInAttempt.Pending(DelayAfter(entry.Misses + entry.InFlight));
                }
            }

            if (entry is null)
            {
                entry = AddEntry(source);
            }

            entry.InFlight++;
            entry.LastReservedUtc = nowUtc;
            _global.Add(nowUtc);
            return SignInAttempt.Reserved(source, nowUtc);
        }
    }

    /// <summary>The reserved attempt matched: its reservation is given back (the source's count and the total budget each drop by
    /// one) and the source is remembered as having presented the right token (<see cref="RecentSuccessWindow"/>). Other attempts'
    /// reservations and recorded misses stay, so one client's success never clears what another client behind the same source
    /// accumulated. A held attempt reserved nothing, so this does nothing for it.</summary>
    public void Accepted(SignInAttempt attempt)
    {
        if (!attempt.IsReserved)
        {
            return;
        }

        lock (_sync)
        {
            if (_perSource.TryGetValue(attempt.Source!, out var entry))
            {
                if (entry.InFlight > 0)
                {
                    entry.InFlight--;
                }

                if (entry.InFlight == 0 && entry.Misses == 0)
                {
                    _perSource.Remove(attempt.Source!);
                }
            }

            var index = _global.LastIndexOf(attempt.ReservedAtUtc);
            if (index >= 0)
            {
                _global.RemoveAt(index);
            }

            RememberSuccess(attempt.Source!, attempt.ReservedAtUtc);
            Signal();
        }
    }

    /// <summary>The reserved attempt was neither a match nor a miss (the credential was not one this check judges, or the check could not
    /// be made): its reservation is given back like <see cref="Accepted"/>, but the source is NOT remembered as having presented a right
    /// token (so it earns no exemption from the total budget) and no miss is recorded. A held attempt reserved nothing, so this does
    /// nothing for it.</summary>
    public void Released(SignInAttempt attempt)
    {
        if (!attempt.IsReserved)
        {
            return;
        }

        lock (_sync)
        {
            if (_perSource.TryGetValue(attempt.Source!, out var entry))
            {
                if (entry.InFlight > 0)
                {
                    entry.InFlight--;
                }

                if (entry.InFlight == 0 && entry.Misses == 0)
                {
                    _perSource.Remove(attempt.Source!);
                }
            }

            var index = _global.LastIndexOf(attempt.ReservedAtUtc);
            if (index >= 0)
            {
                _global.RemoveAt(index);
            }

            Signal();
        }
    }

    /// <summary>The reserved attempt did not match: it becomes a recorded miss, and the wait is computed from
    /// the recorded misses. The reservation stays counted in the total budget. Attempts waiting on in-flight
    /// reservations are woken to be decided again. A held attempt reserved nothing, so this does nothing for
    /// it.</summary>
    public void Missed(SignInAttempt attempt)
    {
        if (!attempt.IsReserved)
        {
            return;
        }

        lock (_sync)
        {
            /* The entry can have been dropped for being quiet or to make room; a miss is still recorded. */
            if (!_perSource.TryGetValue(attempt.Source!, out var entry))
            {
                entry = AddEntry(attempt.Source!);
                entry.LastReservedUtc = attempt.ReservedAtUtc;
            }

            if (entry.InFlight > 0)
            {
                entry.InFlight--;
            }

            entry.Misses++;
            if (attempt.ReservedAtUtc > entry.LastMissUtc)
            {
                entry.LastMissUtc = attempt.ReservedAtUtc;
            }

            Signal();
        }
    }

    /// <summary>Sources tracked right now — for the tests that assert the bound holds.</summary>
    internal int TrackedCount
    {
        get { lock (_sync) { return _perSource.Count; } }
    }

    /// <summary>Reservations counted against the total budget right now — for the tests.</summary>
    internal int GlobalCount
    {
        get { lock (_sync) { return _global.Count; } }
    }

    /// <summary>Sources remembered as having presented the right token — for the tests.</summary>
    internal int RecentSuccessCount
    {
        get { lock (_sync) { return _recentSuccess.Count; } }
    }

    /* Wakes the attempts waiting on in-flight reservations. Called under _sync; the continuations run
       asynchronously, so none of them runs inside the lock. */
    private void Signal()
    {
        var waiters = _changed;
        _changed = null;
        waiters?.TrySetResult();
    }

    private Entry AddEntry(string source)
    {
        if (_perSource.Count >= _maxTrackedSources)
        {
            DropLongestQuiet();
        }

        var entry = new Entry();
        _perSource[source] = entry;
        return entry;
    }

    private void RememberSuccess(string source, DateTime nowUtc)
    {
        if (!_recentSuccess.ContainsKey(source) && _recentSuccess.Count >= MaxRecentSuccessSources)
        {
            string? oldestKey = null;
            var oldest = DateTime.MaxValue;
            foreach (var pair in _recentSuccess)
            {
                if (pair.Value < oldest)
                {
                    oldest = pair.Value;
                    oldestKey = pair.Key;
                }
            }

            if (oldestKey is not null)
            {
                _recentSuccess.Remove(oldestKey);
            }
        }

        _recentSuccess[source] = nowUtc;
    }

    private void ForgetSuccesses(DateTime nowUtc)
    {
        if (_recentSuccess.Count == 0)
        {
            return;
        }

        List<string>? stale = null;
        foreach (var pair in _recentSuccess)
        {
            if (nowUtc - pair.Value >= RecentSuccessWindow)
            {
                (stale ??= new List<string>()).Add(pair.Key);
            }
        }

        if (stale is not null)
        {
            foreach (var key in stale)
            {
                _recentSuccess.Remove(key);
            }
        }
    }

    private void ForgetGlobal(DateTime nowUtc)
    {
        var expired = 0;
        while (expired < _global.Count && nowUtc - _global[expired] >= GlobalWindow)
        {
            expired++;
        }

        if (expired > 0)
        {
            _global.RemoveRange(0, expired);
        }
    }

    private void Forget(DateTime nowUtc)
    {
        List<string>? stale = null;
        foreach (var pair in _perSource)
        {
            if (nowUtc - pair.Value.LastActivityUtc >= ForgetAfter)
            {
                (stale ??= new List<string>()).Add(pair.Key);
            }
        }

        if (stale is not null)
        {
            foreach (var key in stale)
            {
                _perSource.Remove(key);
            }
        }
    }

    private void DropLongestQuiet()
    {
        string? victim = null;
        var oldest = DateTime.MaxValue;
        foreach (var pair in _perSource)
        {
            if (pair.Value.LastActivityUtc < oldest)
            {
                oldest = pair.Value.LastActivityUtc;
                victim = pair.Key;
            }
        }

        if (victim is not null)
        {
            _perSource.Remove(victim);
        }
    }

    /* Mutable, and only ever touched under _sync. Misses are recorded failures; InFlight counts reservations
       whose comparison has not been reported yet. Both count against the free allowance. */
    private sealed class Entry
    {
        public int Misses;
        public DateTime LastMissUtc;
        public int InFlight;
        public DateTime LastReservedUtc;

        public DateTime LastActivityUtc => LastMissUtc > LastReservedUtc ? LastMissUtc : LastReservedUtc;
    }
}

/// <summary>Why an attempt was held: the source's own wait (its recorded misses), or the total budget across
/// every source.</summary>
internal enum SignInHold
{
    None = 0,
    Source = 1,
    Total = 2,
}

/// <summary>What <see cref="DarlingSignInThrottle"/> decided: held for <see cref="RetryAfter"/> (nothing reserved,
/// nothing may be compared), pending (nothing reserved yet; only the asynchronous form waits and asks again),
/// or reserved (the caller may compare once and then reports the result).</summary>
internal readonly struct SignInAttempt
{
    private SignInAttempt(bool isHeld, bool isPending, TimeSpan retryAfter, SignInHold hold, string? source, DateTime reservedAtUtc)
    {
        IsHeld = isHeld;
        IsPending = isPending;
        RetryAfter = retryAfter;
        Hold = hold;
        Source = source;
        ReservedAtUtc = reservedAtUtc;
    }

    /// <summary>True when the attempt must be answered 429 without comparing a token.</summary>
    public bool IsHeld { get; }

    /// <summary>True when the attempt is waiting on in-flight reservations (only the synchronous form returns
    /// this; <see cref="DarlingSignInThrottle.BeginAttemptAsync"/> waits it out).</summary>
    public bool IsPending { get; }

    /// <summary>How long until the source may try again; zero when the attempt is reserved. For a pending
    /// attempt it is the delay the source would be held for if the wait on in-flight reservations ran out.</summary>
    public TimeSpan RetryAfter { get; }

    /// <summary>What caused the hold; <see cref="SignInHold.None"/> when the attempt is not held.</summary>
    public SignInHold Hold { get; }

    /// <summary>True when this attempt holds a reservation.</summary>
    public bool IsReserved => Source is not null;

    internal string? Source { get; }

    internal DateTime ReservedAtUtc { get; }

    internal static SignInAttempt Held(TimeSpan retryAfter, SignInHold hold) => new(true, false, retryAfter, hold, null, default);

    internal static SignInAttempt Pending(TimeSpan holdIfTimedOut) => new(false, true, holdIfTimedOut, SignInHold.None, null, default);

    internal static SignInAttempt Reserved(string source, DateTime reservedAtUtc)
        => new(false, false, TimeSpan.Zero, SignInHold.None, source, reservedAtUtc);
}
