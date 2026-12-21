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
using System.Net;
using System.Text;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Hosting;

/// <summary>Which gate turned a request away. Naming it is the whole point (#2479, item 5).</summary>
internal enum DarlingRefusalGate
{
    /// <summary>The Host-header allowlist / DNS-rebinding guard. 400, both bind modes.</summary>
    HostAllowlist,

    /// <summary>The access token — the MCP bearer header, or the web dashboard's sign-in form field.</summary>
    Token,

    /// <summary>The in-app source-address allowlist built from <c>network.allowFrom</c>. 403.</summary>
    SourceCidr,

    /// <summary>The read-only seat's write gate (#2550): an authenticated OIDC viewer sent a mutating
    /// request. 403. Its own gate (not <see cref="Token"/>) because the fix is a ROLE change at the IdP /
    /// role mapping, not a credential — and the (gate, source) fold key should not let a viewer's blocked
    /// writes hide a genuine token refusal from the same address.</summary>
    ReadOnlySeat,

    /// <summary>The OIDC sign-in flow (#2550) refused or could not complete a sign-in: a stale or forged transaction, a failed
    /// code exchange, an invalid ID token, a missing subject claim or an unreachable IdP. It is rate-limited here because the flow
    /// endpoints are reachable before any credential, so a scanner can drive them. A refusal that names a successfully
    /// authenticated subject (the role-mapping denial) stays a direct log line as the audit trail.</summary>
    SignIn,

    /// <summary>A throw from response compression, the Host guard or the auth gate itself, before the request was let through
    /// (round 2, L1). Not a refusal: the failure observer uses this key to throttle the failure line it writes for a caller nobody
    /// has authenticated, so a request that makes a gate throw repeatedly cannot fill the log with stack traces.</summary>
    PreAuthFailure,

    /// <summary>The JSON-only POST check on the MCP listener: a POST whose Content-Type is not JSON. 415. Its own
    /// gate because the fix is on the client (send <c>application/json</c>), not a credential or an address.</summary>
    JsonContentType,

    /// <summary>The same-site check on the shared-token sign-in form post (<c>/auth/login</c>): a post whose Sec-Fetch-Site says
    /// cross-site, or whose Origin or Referer does not name the host the dashboard serves. 403. It applies with or without OIDC, so
    /// it is not <see cref="SignIn"/>. It has its own gate because the fix is usually <c>web.publicBaseUrl</c> behind a proxy that
    /// rewrites Host, and its fold key must not share a budget with <see cref="SignIn"/> or <see cref="Token"/>.</summary>
    TokenSignInSite,

    /// <summary>A dashboard that serves reads only refused a change. 403. Two starts serve reads only:
    /// <c>web.allowTokenlessLoopback</c> with no token, and a token under the length floor. The fix is a token
    /// (a longer one), not a role, so it is not <see cref="ReadOnlySeat"/>.</summary>
    ReadsOnlyDashboard,
}

/// <summary>
/// One rate-limited WARN per refused request, saying which gate refused it (#2479). Without it a 401, 403 or 400 left nothing in
/// the service log, and the client sees one opaque status code.
///
/// <para>The listeners are LAN-exposed on purpose, so an unthrottled line per refusal would let a scanner fill the log. A refusal
/// is logged at most once per <see cref="DefaultWindow"/> per (gate, source address), and the number suppressed since the last
/// line rides on the next one.</para>
///
/// <para>The key is per source because per-gate alone would let one scanner's line hide the tester's own refusal. The tester's
/// first refusal is always logged at once and only repeats are folded.</para>
///
/// <para>Past <see cref="DefaultMaxTrackedSources"/> distinct sources in a window, further sources fold into one per-gate
/// aggregate bucket, which bounds memory and log volume. A tester arriving mid-scan lands in the aggregate, and the line says the
/// per-source budget is full.</para>
///
/// <para>The token, any prefix of it and its length are never logged: a refusal reports only whether a credential was presented.
/// Attacker-controlled text that reaches the log (the Host header) goes through <see cref="Sanitize"/> first, because CR/LF would
/// forge log lines.</para>
/// </summary>
internal sealed class DarlingHttpRefusalLog
{
    /// <summary>
    /// How long one (gate, source) stays folded after a line is written. The first sighting is always logged at once, so the window
    /// only governs repeats. A tester who fixes their token and then fails the CIDR check trips a different gate, a different key,
    /// which logs at once.
    /// </summary>
    internal static readonly TimeSpan DefaultWindow = TimeSpan.FromMinutes(10);

    /// <summary>Distinct sources tracked before new ones fold into the per-gate aggregate.</summary>
    internal const int DefaultMaxTrackedSources = 16;

    /// <summary>Longest a Host header is echoed into the log.</summary>
    internal const int MaxEchoedLength = 64;

    /// <summary>Stands in for a remote address ASP.NET Core could not give us. It is a real state (a
    /// Unix-socket or in-process transport) and the CIDR gate fails closed on it, so it needs a key.</summary>
    internal const string UnknownSource = "unknown";

    private readonly TimeSpan _window;
    private readonly int _maxTrackedSources;

    /* A plain Dictionary under a lock rather than a ConcurrentDictionary: the decision reads AND writes
       several fields together (last-logged, last-seen, the suppressed counter) and has to consult Count
       against the cap in the same breath, which a concurrent map cannot make atomic without a lock anyway.
       Contention is a non-issue because this is only ever reached on a REFUSED request. */
    private readonly object _sync = new();
    private readonly Dictionary<string, Entry> _perSource = new(StringComparer.Ordinal);
    private readonly Dictionary<DarlingRefusalGate, Entry> _perGate = new();

    public DarlingHttpRefusalLog(TimeSpan? window = null, int? maxTrackedSources = null)
    {
        _window = window ?? DefaultWindow;
        _maxTrackedSources = maxTrackedSources ?? DefaultMaxTrackedSources;
    }

    /// <summary>Whether this refusal should be written, and what the line owes the reader.</summary>
    /// <param name="Log">Write a line for this refusal.</param>
    /// <param name="SuppressedSinceLastLog">Refusals folded into silence since the last line for this key, reported on the next line.</param>
    /// <param name="Aggregated">This line speaks for the per-gate aggregate rather than one source, because the per-source
    /// budget was full.</param>
    internal readonly record struct Decision(bool Log, int SuppressedSinceLastLog, bool Aggregated);

    /// <summary>
    /// Records one refusal and decides whether it earns a log line. Pure with respect to the clock: the caller passes
    /// <paramref name="nowUtc"/>.
    /// </summary>
    public Decision Observe(DarlingRefusalGate gate, string? source, DateTime nowUtc, string? state = null)
    {
        /* #8611: a gate with more than one refusal state names it (the token gate: no header, not a Bearer, a Bearer that misses,
           held). Each state has its own slot, so a "no header" line never hides the first wrong-token line from the same source. The
           state is one of a few fixed strings the caller picks, never client text. */
        var key = string.Concat(
            gate.ToString(),
            "|",
            string.IsNullOrWhiteSpace(source) ? UnknownSource : source,
            state is null ? string.Empty : "|" + state);

        lock (_sync)
        {
            Evict(nowUtc);

            if (_perSource.TryGetValue(key, out var tracked))
            {
                return Fold(tracked, nowUtc, aggregated: false);
            }

            if (_perSource.Count < _maxTrackedSources)
            {
                /* First sighting: logged immediately and unconditionally. This is the line the operator is
                   waiting for, and making it wait for a window would be the whole feature failing. */
                _perSource[key] = new Entry { LastLoggedUtc = nowUtc, LastSeenUtc = nowUtc, Suppressed = 0 };
                return new Decision(Log: true, SuppressedSinceLastLog: 0, Aggregated: false);
            }

            if (!_perGate.TryGetValue(gate, out var aggregate))
            {
                _perGate[gate] = new Entry { LastLoggedUtc = nowUtc, LastSeenUtc = nowUtc, Suppressed = 0 };
                return new Decision(Log: true, SuppressedSinceLastLog: 0, Aggregated: true);
            }

            return Fold(aggregate, nowUtc, aggregated: true);
        }
    }

    private Decision Fold(Entry entry, DateTime nowUtc, bool aggregated)
    {
        entry.LastSeenUtc = nowUtc;

        /* #4732: a last-logged time ahead of the clock (it stepped back since the line) is replaced by this reading,
           so the source is held one window from here, not the step plus the window. */
        entry.LastLoggedUtc = PerformanceMonitor.Common.LastFiredStamp.Settle(entry.LastLoggedUtc, nowUtc);

        if (nowUtc - entry.LastLoggedUtc < _window)
        {
            entry.Suppressed++;
            return new Decision(Log: false, SuppressedSinceLastLog: 0, Aggregated: aggregated);
        }

        var suppressed = entry.Suppressed;
        entry.Suppressed = 0;
        entry.LastLoggedUtc = nowUtc;
        return new Decision(Log: true, SuppressedSinceLastLog: suppressed, Aggregated: aggregated);
    }

    /* Two windows of silence and a source is forgotten, which is what frees the per-source budget again
       after a scan stops. Keyed on LAST SEEN rather than last logged: an address still being refused every
       second must not be evicted mid-window and then re-log as a first sighting, which would turn the
       rate limit into a rate multiplier. */
    private void Evict(DateTime nowUtc)
    {
        var horizon = nowUtc - (_window + _window);

        List<string>? staleSources = null;
        foreach (var pair in _perSource)
        {
            if (pair.Value.LastSeenUtc < horizon)
            {
                (staleSources ??= new List<string>()).Add(pair.Key);
            }
        }

        if (staleSources is not null)
        {
            foreach (var stale in staleSources)
            {
                _perSource.Remove(stale);
            }
        }

        List<DarlingRefusalGate>? staleGates = null;
        foreach (var pair in _perGate)
        {
            if (pair.Value.LastSeenUtc < horizon)
            {
                (staleGates ??= new List<DarlingRefusalGate>()).Add(pair.Key);
            }
        }

        if (staleGates is not null)
        {
            foreach (var stale in staleGates)
            {
                _perGate.Remove(stale);
            }
        }
    }

    /* Mutable, and only ever touched under _sync. LastLoggedUtc drives the window; LastSeenUtc drives
       eviction; Suppressed is what the next line owes the reader. */
    private sealed class Entry
    {
        public DateTime LastLoggedUtc;
        public DateTime LastSeenUtc;
        public int Suppressed;
    }

    /// <summary>Entries tracked right now — for the tests, which assert that the cap and the eviction
    /// actually bound this rather than trusting that they do.</summary>
    internal int TrackedCount
    {
        get { lock (_sync) { return _perSource.Count + _perGate.Count; } }
    }

    /// <summary>
    /// What happened, so the verb agrees with the status code (#2479). The dashboard answers an in-CIDR request carrying a wrong
    /// token with a 200 and the login page, and "refused ... with 200" would mislead anyone filtering the log for denials.
    /// </summary>
    internal static string DescribeOutcome(int statusCode) =>
        statusCode >= 400 ? "refused" : "did not authorize";

    /// <summary>The gate, named the way an operator would have to name it to fix it.</summary>
    internal static string Describe(DarlingRefusalGate gate) => gate switch
    {
        DarlingRefusalGate.HostAllowlist => "Host header allowlist",
        DarlingRefusalGate.Token => "access token",
        DarlingRefusalGate.SourceCidr => "source address allowlist (network.allowFrom)",
        DarlingRefusalGate.ReadOnlySeat => "read-only seat (web.network.oidc viewerRoles)",
        DarlingRefusalGate.SignIn => "OIDC sign-in flow (web.network.oidc)",
        DarlingRefusalGate.PreAuthFailure => "failure before the request was authenticated",
        DarlingRefusalGate.JsonContentType => "JSON-only POST check (Content-Type)",
        DarlingRefusalGate.ReadsOnlyDashboard => $"reads-only dashboard (set web.network.encryptedToken, at least {DarlingHostBinding.MinimumTokenLength} characters with at least {DarlingHostBinding.MinimumDistinctTokenCharacters} different ones, to make changes)",
        DarlingRefusalGate.TokenSignInSite => "same-site check on the token sign-in form (set web.publicBaseUrl behind a proxy that rewrites Host)",
        _ => gate.ToString(),
    };

    /// <summary>The remote address as a log key and a log value, or <see cref="UnknownSource"/>.</summary>
    internal static string DescribeSource(IPAddress? remote)
    {
        if (remote is null)
        {
            return UnknownSource;
        }

        var ip = remote.IsIPv4MappedToIPv6 ? remote.MapToIPv4() : remote;
        return ip.ToString();
    }

    /// <summary>See <see cref="LogTextSanitizer.Sanitize"/>: the body moved to Storage with the composed-panel run (#6390 S2c).</summary>
    internal static string Sanitize(string? value, int maxLength = MaxEchoedLength) => LogTextSanitizer.Sanitize(value, maxLength);

    /// <summary>
    /// The "N more were suppressed" clause, or empty when this is the first or only line. The wording branches on
    /// <see cref="Decision.Aggregated"/>: the aggregate entry folds many different addresses through one gate, so "from this
    /// source" would be false there and would send an operator looking for one busy client during a broad scan (#2479).
    /// </summary>
    internal static string DescribeSuppression(Decision decision, TimeSpan window)
    {
        if (decision.SuppressedSinceLastLog <= 0)
        {
            return string.Empty;
        }

        return string.Format(
            CultureInfo.InvariantCulture,
            decision.Aggregated
                ? " {0} further refusal(s) through this gate, from other sources, were not logged in the {1} minute(s) after the previous line."
                : " {0} further refusal(s) from this source were not logged in the {1} minute(s) after the previous line.",
            decision.SuppressedSinceLastLog,
            (int)Math.Round(window.TotalMinutes));
    }

    /// <summary>
    /// Observes one refusal and writes the WARN if it earns one. Both hosts call this, so the wording,
    /// the rate limit and the redaction rules cannot drift between them.
    /// </summary>
    public void Report(
        ILogger logger,
        string surface,
        DarlingRefusalGate gate,
        int statusCode,
        IPAddress? remote,
        string reason,
        DateTime nowUtc,
        string? state = null)
    {
        var source = DescribeSource(remote);
        var decision = Observe(gate, source, nowUtc, state);
        if (!decision.Log)
        {
            return;
        }

        var scope = decision.Aggregated
            ? " (speaking for several sources — the per-source log budget is full, which usually means this "
                + "port is being scanned)"
            : string.Empty;

        logger.LogWarning(
            "{Surface} {Outcome} a request from {Source} (HTTP {Status}): the {Gate} gate rejected it — {Reason}.{Suppressed}{Scope}",
            surface,
            DescribeOutcome(statusCode),
            source,
            statusCode,
            Describe(gate),
            reason,
            DescribeSuppression(decision, _window),
            scope);
    }
}
