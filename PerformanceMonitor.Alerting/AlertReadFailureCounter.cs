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
using System.Globalization;
using System.Linq;
using System.Threading;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// Counts the store reads the alerting layer performed, failed, and swallowed (#3013).
///
/// <para>Every alert condition check logs and skips on a failed read, because firing or resolving on absent evidence
/// would fabricate an alert or a recovery. A swallowed read writes no <c>collection_log</c> row, so
/// <c>get_collection_health</c> stays green while the pass goes blind. The alert pass runs on
/// <c>DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds</c>, far shorter than the collection budgets, so under store
/// contention alerting fails first and collection last.</para>
///
/// <para>Every failure carries how long it waited. A read that gives up at its own command timeout was cut off
/// by this process, while one that fails far below the bound carries a store fault. The exception text cannot
/// separate them (a client deadline renders as a torn stream with no SQLSTATE, like a dropped connection), so the
/// elapsed is the only discriminator. This class's population writes no <c>collection_log</c> row, so it has no
/// other elapsed record.</para>
///
/// <para>The call sites keep the elapsed to one awaited operation: they restart the clock between consecutive awaits.
/// A clock started at the top of a multi-read block would report a sum, which misreads a client cutoff as a store fault.
/// The shared-engine-sweep entry awaits a whole alert pass, so its figure is coarse. An <c>await using</c> disposal at
/// block exit adds its own time to the last operation's. The store background-job health entry wraps five reads that
/// swallow their own faults on a 30-second budget, so its figure is only a duration for whatever faulted.</para>
///
/// <para>Only Darling sets a deadline on every store read. Lite's <c>LiteAlertReadAdapter</c> reads through
/// <c>LocalDataService</c> with none, so on Lite the elapsed only says a read became slow.</para>
///
/// <para>In memory, not persisted: a counter that had to write the store to be readable would be unavailable exactly
/// when it matters, and every consumer is in-process. The count covers this process only, from
/// <see cref="CountingSince"/>, and restarts at zero (see <see cref="WindowNote"/>).</para>
///
/// <para>Not a band. It feeds no verdict or health status (#3017): any threshold would cry wolf or say nothing is wrong,
/// the failure mode #3013 is about.</para>
///
/// <para>Keying. Per-server counts use the alert pass's own server key, verbatim and ordinal (Darling:
/// <c>serverId.ToString(CultureInfo.InvariantCulture)</c>, Lite: <c>serverId.ToString()</c>).
/// <c>AlertReadFailureSurfaceTests</c> pins the agreement from source. Fleet-scoped failures
/// (<see cref="FleetScopedReads"/>) use a null key: they count in the instance total and in no server's count, so the
/// surface reports both numbers.</para>
///
/// <para>Each count is reported with the newest-failure stamp and name that identify it (#3010): a bare count cannot
/// separate a healed episode from a live one. There is one trio per bucket (this server, the fleet bucket, the instance
/// newest). The fleet trio is needed because no <see cref="ReadFor"/> key reaches a null-key failure. Failures on other
/// servers are the total less the two parts and get no trio, because a count with nothing to date it is the defect.</para>
///
/// <para>Thread-safety. Counters are <see cref="Interlocked"/> longs and the per-server map is a
/// <see cref="ConcurrentDictionary{TKey,TValue}"/> of boxed holders so an increment never replaces an entry. The newest
/// failure's stamp, name and elapsed are one immutable value swapped as a reference, because a blend of two failures
/// would misclassify the read.</para>
///
/// <para>The counts are not atomic together, so their order matters. <see cref="RecordReadFailure"/> publishes a
/// failure's identity before its count and the instance total before either bucket. <see cref="ReadFor"/> samples every
/// count before its trio and the total last of the three. This keeps a cross-scope subtraction from reading negative.</para>
/// </summary>
public sealed class AlertReadFailureCounter
{
    /// <summary>
    /// The process's counter, which the alert pass writes and the MCP surfaces read.
    ///
    /// <para>Static because the readers (each SKU's <c>get_collection_health</c>) are static tool methods in a DI container
    /// built separately from the alert pass's. Producers still take a nullable <see cref="AlertReadFailureCounter"/> and
    /// production passes this instance, so a test constructs its own and cannot pollute this one.</para>
    /// </summary>
    public static AlertReadFailureCounter Shared { get; } = new AlertReadFailureCounter();

    /// <summary>
    /// The newest failure's three facts as one immutable value, so a reader never sees a mixture. Three separate writes
    /// can be seen part-applied, leaving one failure's elapsed beside another's name and stamp, which misclassifies the read.
    /// Several call sites share the fleet bucket with a null key, so this happens under concurrency.
    /// <c>TheNewestFailuresFactsAreNeverABlendOfTwo</c> fails when the trio is published in two steps.
    /// </summary>
    private sealed record LastFailure(long Ticks, string Read, long ElapsedMs);

    private sealed class ServerCounts
    {
        public long ReadFailures;
        public long RetriedReads;
        public long Passes;
        public LastFailure? Newest;
    }

    private readonly ConcurrentDictionary<string, ServerCounts> _byServer =
        new ConcurrentDictionary<string, ServerCounts>(StringComparer.Ordinal);

    /* Failures that belong to no server: the fleet-scoped store self-alerts. Held apart from the
       per-server map rather than under a sentinel key, so no reader can accidentally resolve a server
       named after the sentinel and be handed the fleet bucket.

       Its count and its newest-failure trio are both READ, by every per-server reading: a failure here
       belongs to no server, so no per-server bucket holds it and no ReadFor key can reach it, which left
       the instance total as the only trace it made and made the condition that went blind unnameable. Its
       Passes field is deliberately NOT read — no caller records a fleet-scoped pass, so a denominator for
       this bucket would be a permanent zero, which is the confident-zero shape this class exists to
       remove rather than add. */
    private readonly ServerCounts _fleet = new ServerCounts();

    private long _instanceReadFailures;

    /* #3848: retried reads, a SECOND population held beside the failures rather than folded into them.
       It carries no newest-failure trio and deliberately: what it counts is a read that CROSSED the
       alert pass's command deadline once and then answered on the single retry two seconds later, so
       there is no failure to date or name — the condition was judged, from evidence that arrived late.
       The three-stamps discipline above applies to counts of things that went BLIND; this one counts
       things that did not, and a stamp on it would invite the reading that a retried read is a soft
       failure. Its currency term is the same counting_since every other count on the block is read
       against.

       Incremented at most ONCE per read attempt-pair, whatever the outcome: a read that timed out and
       then succeeded lands here only, and one that timed out twice lands here AND in the failure count
       — the retry happened either way, and a retry counted only when it worked would understate the
       write band's cost by exactly the episodes where the band was worst. See
       DarlingAlertReadAdapter.ExecuteWithOneRetryAsync, which is the only producer. */
    private long _instanceRetriedReads;

    /* Same trio, same reason, one level up: the instance-wide stamp and name are exchanged together so a
       reader cannot pair one failure's time with another's name. */
    private LastFailure? _instanceNewest;

    private readonly Func<DateTime> _utcNow;

    /// <summary>
    /// One recent failed or retried read with the time it was recorded (#9549). The counts keep one stamp per bucket and a
    /// retry carries none, so they cannot say whether a read suffered inside a given minute. Darling's Store Checkpointer
    /// Pressure self-alert asks that of every checkpoint sync in the hour.
    /// </summary>
    /// <param name="AtUtc">When the failure or the retry was recorded, UTC: the moment the read (or its first attempt) ended.</param>
    /// <param name="Read">The read's short constant name, as its call site gave it.</param>
    /// <param name="ElapsedMs">How long the read ran before that moment, in milliseconds. Zero when the call site gave none.</param>
    /// <param name="Retried">True for a read that crossed its deadline and was re-asked, false for one that failed and was swallowed.</param>
    public readonly record struct RecentRead(DateTime AtUtc, string Read, long ElapsedMs, bool Retried);

    /// <summary>How many recent reads are kept, the newest: the oldest is dropped when another arrives. In memory like
    /// the counts, and for their reason.</summary>
    public const int RecentReadCapacity = 1024;

    private readonly Queue<RecentRead> _recentReads = new Queue<RecentRead>();
    private readonly object _recentReadsGate = new object();

    private void Remember(RecentRead read)
    {
        lock (_recentReadsGate)
        {
            if (_recentReads.Count == RecentReadCapacity)
            {
                _recentReads.Dequeue();
            }

            _recentReads.Enqueue(read);
        }
    }

    /// <summary>The recent failed and retried reads, oldest first, across every server and the fleet-scoped
    /// conditions. A copy, so a caller reads it without holding anything.</summary>
    public IReadOnlyList<RecentRead> RecentReads()
    {
        lock (_recentReadsGate)
        {
            return _recentReads.ToArray();
        }
    }

    /// <summary>When this counter first counted. For <see cref="Shared"/> that is the first touch of the
    /// static — early in the host's startup, not the process's first instruction, which is why the
    /// surface reports the value rather than describing it.</summary>
    public DateTime CountingSince { get; }

    public AlertReadFailureCounter(Func<DateTime>? utcNow = null)
    {
        _utcNow = utcNow ?? (() => DateTime.UtcNow);
        CountingSince = _utcNow();
    }

    /// <summary>
    /// Records one alerting-side store read that failed and was swallowed.
    /// </summary>
    /// <param name="serverKey">
    /// The alert pass's server key, or null for a condition that belongs to no server (the fleet-scoped
    /// store self-alerts). A null or blank key lands in the fleet bucket and the instance total.
    /// </param>
    /// <param name="readName">
    /// A short constant name for the read, such as "deadlocks": which condition went blind. Not the exception message,
    /// which Npgsql renders identically for a deadline and an unreachable backend and which can carry host and database
    /// names that must not reach an MCP response.
    /// </param>
    /// <param name="elapsedMilliseconds">
    /// Wall clock from the start of the read attempt to the fault. A failure whose elapsed clusters at a bound and never
    /// below it is client-side deadline expiry, while a server fault lands anywhere. No threshold is applied here, because
    /// the bound belongs to the issuing adapter and the SKUs differ (Darling sets a <c>CommandTimeout</c> on every read,
    /// Lite none). A negative value is clamped to zero.
    /// </param>
    public void RecordReadFailure(string? serverKey, string readName, long elapsedMilliseconds)
    {
        var name = string.IsNullOrWhiteSpace(readName) ? "unnamed read" : readName;
        var nowTicks = _utcNow().Ticks;
        var elapsed = elapsedMilliseconds < 0 ? 0 : elapsedMilliseconds;

        /* ONE value carrying all three facts, so a concurrent second failure in the same bucket cannot
           leave a reader with this failure's elapsed beside that one's name. Published in a single
           exchange for the same reason. */
        var newest = new LastFailure(nowTicks, name, elapsed);

        var bucket = string.IsNullOrWhiteSpace(serverKey) ? _fleet : Bucket(serverKey!);

        /* PUBLICATION ORDER, and both halves of it are load-bearing. The instance side carries the same
           trio as the bucket — every reading renders the instance stamp, read name and elapsed beside the
           instance count, so that count is dated and named exactly the way the per-server one is — and the
           value is shared with the bucket rather than recomputed, because a second construction is a second
           chance to disagree.

           IDENTITY BEFORE COUNT, per scope. A count published first is observable for as long as the next
           instruction takes with nothing beside it to date or name it, which is precisely the reading this
           block exists to make impossible. Published this way round, a reader that has seen a nonzero count
           has already had the trio available, so "every count carries its trio" holds at every instant and
           not merely once the writer has finished. The reverse pairing — a trio published with the count
           still at zero — is the harmless one: it claims no count it cannot identify.

           INSTANCE BEFORE BUCKET. The instance total is what the two parts are subtracted from to name the
           failures on OTHER servers, so it must never trail them; if a bucket were incremented first, a
           reader could see a bucket that the total had not counted yet and the subtraction would come out
           NEGATIVE, which on a health surface reads as a broken instrument rather than a small number.
           Incremented this way round the total leads by however many writes are in flight, so the
           subtraction can read transiently high and never below zero. High is a number; negative is not.
           ReadFor's own sampling order is the other half of both guarantees and says so. */
        Interlocked.Exchange(ref _instanceNewest, newest);
        Interlocked.Exchange(ref bucket.Newest, newest);
        Interlocked.Increment(ref _instanceReadFailures);
        Interlocked.Increment(ref bucket.ReadFailures);

        Remember(new RecentRead(new DateTime(nowTicks, DateTimeKind.Utc), name, elapsed, Retried: false));
    }

    /// <summary>
    /// Records one alerting-side store read that crossed its command deadline and was retried once (#3848).
    ///
    /// <para>Each such episode was a <see cref="RecordReadFailure"/> before the retry. The retry turns most into answered
    /// reads, but the cost stays visible because it is the store's write bands showing through. An operator reads the
    /// pair: retries alone is write pressure with alerting intact, retries plus failures is a store where the retry
    /// deadline was not enough.</para>
    ///
    /// <para>Counted per attempt-pair, not per success. A read that timed out and then answered increments this only. One
    /// that timed out twice increments this and <see cref="RecordReadFailure"/>. Counting only the working ones would
    /// understate the cost when the band was worst.</para>
    ///
    /// <para>No stamp, no elapsed and no newest-retry trio on the reading, unlike the counts above (time and elapsed live
    /// only in <see cref="RecentReads"/>). A retried read is not blind: the condition was judged on real evidence that
    /// arrived late, so there is no episode to date. <see cref="CountingSince"/> is its currency term.</para>
    /// </summary>
    /// <param name="serverKey">
    /// The alert pass's server key, or null for a read that belongs to no server, keyed as in
    /// <see cref="RecordReadFailure"/>.
    /// </param>
    /// <param name="readName">
    /// The same short constant name the failure call site uses. No surface renders it. It is kept, with the time, in
    /// <see cref="RecentReads"/> (#9549).
    /// </param>
    /// <param name="elapsedMilliseconds">
    /// How long the first attempt ran before it crossed its deadline (#9549), kept in <see cref="RecentReads"/>.
    /// A negative value is clamped to zero.
    /// </param>
    public void RecordRetriedRead(string? serverKey, string readName, long elapsedMilliseconds = 0)
    {
        var name = string.IsNullOrWhiteSpace(readName) ? "unnamed read" : readName;

        var bucket = string.IsNullOrWhiteSpace(serverKey) ? _fleet : Bucket(serverKey!);

        /* INSTANCE BEFORE BUCKET, the same way RecordReadFailure orders its two counts and for the same
           reason: the instance total is what a reader subtracts the parts from, so it must never trail
           them. There is no trio to publish ahead of either count here, which is why this is two
           statements rather than four. */
        Interlocked.Increment(ref _instanceRetriedReads);
        Interlocked.Increment(ref bucket.RetriedReads);

        Remember(new RecentRead(_utcNow(), name, elapsedMilliseconds < 0 ? 0 : elapsedMilliseconds, Retried: true));
    }

    /// <summary>
    /// Records one alert evaluation pass for a server, the denominator the failure count is read against. A raw count, not a
    /// rate: a Darling sweep of a connected server runs two passes where a Lite sweep runs one, and each pass issues
    /// many reads, so no quotient names anything. It tells three failures over two hundred passes from three over four.
    /// </summary>
    /// <remarks>
    /// <para>Callers: the shared engine's <c>EvaluateCoreAsync</c>, Darling's
    /// <c>DarlingSelfAlertEvaluator.EvaluateStoreAlertsAsync</c>, and the PostgreSQL predictor group
    /// <c>DarlingWorker.EvaluatePostgresAlertsAsync</c>. Each is one pass over many failure-isolated checks.</para>
    /// <para>Nullable for symmetry with <see cref="RecordReadFailure"/>, but every pass is per-server.</para>
    /// </remarks>
    public void RecordPass(string? serverKey)
    {
        var bucket = string.IsNullOrWhiteSpace(serverKey) ? _fleet : Bucket(serverKey!);
        Interlocked.Increment(ref bucket.Passes);
    }

    private ServerCounts Bucket(string serverKey) =>
        _byServer.GetOrAdd(serverKey, _ => new ServerCounts());

    /// <summary>
    /// One server's alerting-read health plus the instance totals it sits inside.
    /// </summary>
    /// <param name="ServerReadFailures">Swallowed alerting-side store reads for this server.</param>
    /// <param name="ServerAlertPasses">Alert evaluation passes for this server, the denominator.</param>
    /// <param name="InstanceReadFailures">
    /// Swallowed alerting-side store reads across every server and the fleet-scoped store self-alerts, which belong to no
    /// server. This total less <paramref name="ServerReadFailures"/> and <paramref name="FleetReadFailures"/> is what failed
    /// on other servers. That remainder is not a member, because the counter holds no newest failure to date it.
    /// The total leads its two parts by the failures in flight while the reading is taken (see the orders in
    /// <see cref="RecordReadFailure"/> and <see cref="ReadFor"/>), so the remainder can read a failure or two high and never
    /// below zero.
    /// </param>
    /// <param name="LastFailureAtUtc">
    /// When the newest failure for this server happened, or null. The currency term: a nonzero count with an old stamp is
    /// a healed episode (#3010).
    /// </param>
    /// <param name="LastFailureRead">Which read failed most recently for this server.</param>
    /// <param name="LastFailureElapsedMs">
    /// How long the newest failing read for this server ran before it faulted, or null if it has none. An elapsed at the
    /// read's own command deadline means this process stopped waiting, and one well below it means the store faulted. Read
    /// it against the deadline the SKU documents, since the record carries no threshold. Lite sets no command deadline, so
    /// there it is a plain duration. Null exactly when <paramref name="LastFailureAtUtc"/> is null, taken from the same value so
    /// the pair cannot disagree under concurrent failures.
    /// </param>
    /// <param name="CountingSinceUtc">When counting began, see <see cref="CountingSince"/>.</param>
    /// <param name="FleetReadFailures">
    /// Swallowed alerting-side store reads that belong to no server (<see cref="FleetScopedReads"/>). It makes a nonzero
    /// <paramref name="InstanceReadFailures"/> readable from a server whose own count is zero: a blind read on another
    /// server is answered by that server's block, while one on a fleet condition has no per-server block.
    /// </param>
    /// <param name="FleetLastFailureAtUtc">
    /// When the newest fleet-scoped failure happened, or null. The currency term for <paramref name="FleetReadFailures"/>.
    /// </param>
    /// <param name="FleetLastFailureRead">Which fleet-scoped read failed most recently.</param>
    /// <param name="FleetLastFailureElapsedMs">
    /// How long that newest fleet-scoped read ran before it faulted, or null. Read it against the named read, not the alert
    /// pass's deadline: the store background-job health reads swallow their own faults on their own budget.
    /// </param>
    /// <param name="InstanceLastFailureAtUtc">
    /// When the newest failure anywhere in this service happened, whatever its scope, or null. The currency term for
    /// <paramref name="InstanceReadFailures"/>. It may name a read on a server the caller did not ask about, so only
    /// <paramref name="FleetLastFailureAtUtc"/> is attributable by construction.
    /// </param>
    /// <param name="InstanceLastFailureRead">Which read failed most recently anywhere in this service.</param>
    /// <param name="InstanceLastFailureElapsedMs">
    /// How long that newest failing read anywhere ran before it faulted, or null.
    /// </param>
    /// <param name="ServerRetriedReads">
    /// Reads for this server that crossed the alert pass's deadline once and were retried (#3848), see
    /// <see cref="RecordRetriedRead"/>. Read it beside <paramref name="ServerReadFailures"/>: retries rising with failures at
    /// zero is write pressure with alerting intact, and both rising means the retry also found the band on. It has no
    /// newest-retry stamp, name or elapsed, because a retried read was judged on real evidence and is not blind.
    /// </param>
    /// <param name="InstanceRetriedReads">
    /// The same count across every server on this service, spanning populations as <paramref name="InstanceReadFailures"/>
    /// does. It has no fleet part: every read behind the retry seam (#3854) keys a server bucket, and the fleet conditions
    /// (<see cref="FleetScopedReads"/>) run their commands outside it, so a fleet part would be a structural zero. A fleet
    /// read that joins the seam would land in this total.
    /// </param>
    public sealed record Reading(
        long ServerReadFailures,
        long ServerAlertPasses,
        long InstanceReadFailures,
        DateTime? LastFailureAtUtc,
        string? LastFailureRead,
        long? LastFailureElapsedMs,
        DateTime CountingSinceUtc,
        long FleetReadFailures,
        DateTime? FleetLastFailureAtUtc,
        string? FleetLastFailureRead,
        long? FleetLastFailureElapsedMs,
        DateTime? InstanceLastFailureAtUtc,
        string? InstanceLastFailureRead,
        long? InstanceLastFailureElapsedMs,
        long ServerRetriedReads,
        long InstanceRetriedReads);

    /// <summary>
    /// Reads one server's figures. An unseen key reads as zeroes, not null, because the surface serializes this straight
    /// into JSON.
    ///
    /// <para>A null or blank key does not route to the fleet bucket as <see cref="RecordReadFailure"/> does: this is the
    /// per-server read, and a caller with no server wants <see cref="ReadInstance"/>. The fleet bucket reaches every
    /// reader through <c>FleetReadFailures</c> and its trio.</para>
    /// </summary>
    public Reading ReadFor(string? serverKey)
    {
        var bucket = string.IsNullOrWhiteSpace(serverKey) ? null : Lookup(serverKey!);

        /* SAMPLING ORDER — the mirror of RecordReadFailure's publication order, and the other half of both
           guarantees it states. Every count first, the instance total LAST of the three, and only then the
           trios.

           COUNTS BEFORE TRIOS, because identity is published before the count it identifies: a reader that
           has already seen a nonzero count is guaranteed a trio, since the trio was in place before that
           count became visible and is never cleared. Sampling a trio FIRST would allow a null trio beside a
           count read afterwards — a count with nothing to date it, which is the defect and not the fix.

           THE TOTAL LAST, because the writer increments it before the bucket: the total therefore leads the
           buckets, and sampling it after them keeps it at least their sum, so the subtraction that names the
           failures on OTHER servers cannot come out negative. Both orders are needed — reading the total
           last while the writer incremented the bucket first still reads a bucket the total has not counted.
           Not a theoretical pairing: the assertion that discriminates them found the write order wrong the
           first time it ran, at about six negative readings per thousand. */
        var serverFailures = bucket is null ? 0L : Interlocked.Read(ref bucket.ReadFailures);
        var serverPasses = bucket is null ? 0L : Interlocked.Read(ref bucket.Passes);

        /* The fleet bucket is read on EVERY reading, not only when the caller has no server: these failures
           belong to no server, so a reader who asked about one still needs them to make sense of the
           instance total standing beside their own zero. */
        var fleetFailures = Interlocked.Read(ref _fleet.ReadFailures);

        /* #3848's pair, sampled BUCKET-THEN-TOTAL like the failures beside them and for the identical
           reason: no reading subtracts these two today, but the total is the one a future fleet part would
           be taken out of, and an order that reads correctly only while nothing subtracts it is an order
           that breaks silently the day something does. Sampled before the trios below, so the
           counts-before-identity rule holds for every count on the reading rather than for most of them. */
        var serverRetries = bucket is null ? 0L : Interlocked.Read(ref bucket.RetriedReads);
        var instanceRetries = Interlocked.Read(ref _instanceRetriedReads);

        var instanceFailures = Interlocked.Read(ref _instanceReadFailures);

        /* ONE read of each trio, so the stamp, the name and the elapsed on the returned reading always
           describe the same failure. Taking them from three fields could pair one failure's elapsed with
           another's name, which would make the client-versus-server classification wrong rather than
           merely stale — and would pass every single-threaded test. */
        var newest = bucket is null ? null : Volatile.Read(ref bucket.Newest);
        var fleetNewest = Volatile.Read(ref _fleet.Newest);
        var instanceNewest = Volatile.Read(ref _instanceNewest);

        /* Named arguments, not positional. Fourteen of them repeat four shapes across three scopes, so a
           reordering compiles while pairing one scope's stamp with another scope's read name — a confident
           wrong attribution, which is the defect class this block exists to remove rather than produce. */
        return new Reading(
            ServerReadFailures: serverFailures,
            ServerAlertPasses: serverPasses,
            InstanceReadFailures: instanceFailures,
            LastFailureAtUtc: Stamp(newest),
            LastFailureRead: newest?.Read,
            /* Null exactly when the stamp above is null, from the same value rather than from a matching
               test, so the two cannot disagree even in principle: an elapsed with no stamp beside it would
               be a duration belonging to no event. A zero elapsed is a real reading — a read that faulted
               immediately — rather than an absence, which is why the absence is carried by the null. */
            LastFailureElapsedMs: newest?.ElapsedMs,
            CountingSinceUtc: CountingSince,
            /* Each of the other two counts carries the same trio, from its own single value, for the same
               reason: a count on this surface with no stamp to date it and no name to attribute it is the
               #3010 mistake one level down, and the fleet count is the one no per-server bucket can ever
               supply. */
            FleetReadFailures: fleetFailures,
            FleetLastFailureAtUtc: Stamp(fleetNewest),
            FleetLastFailureRead: fleetNewest?.Read,
            FleetLastFailureElapsedMs: fleetNewest?.ElapsedMs,
            InstanceLastFailureAtUtc: Stamp(instanceNewest),
            InstanceLastFailureRead: instanceNewest?.Read,
            InstanceLastFailureElapsedMs: instanceNewest?.ElapsedMs,
            /* #3848: the retry counts last on the record, appended rather than placed beside the failure
               counts they are read against. Both surfaces render this block field-by-field from named
               members, so position carries no meaning for a reader — while the record's ORDER is what a
               positional construction elsewhere would bind to, and the two SKUs' surface pins reflect over
               these members by name. Appended keeps every existing ordinal where it was. */
            ServerRetriedReads: serverRetries,
            InstanceRetriedReads: instanceRetries);
    }

    /// <summary>
    /// A failure's tick count as a UTC <see cref="DateTime"/>, or null for no failure. One helper so the three stamps render
    /// identically: an <c>Unspecified</c> kind would serialize without its offset.
    /// </summary>
    private static DateTime? Stamp(LastFailure? failure) =>
        failure is null ? null : new DateTime(failure.Ticks, DateTimeKind.Utc);

    private ServerCounts? Lookup(string serverKey) =>
        _byServer.TryGetValue(serverKey, out var counts) ? counts : null;

    /// <summary>
    /// The instance-wide figures, for a caller with no server in hand. Carries the whole trio, so this route and the
    /// instance fields on <see cref="Reading"/> cannot disagree about the newest failure.
    /// </summary>
    public (long ReadFailures, DateTime? LastFailureAtUtc, string? LastFailureRead, long? LastFailureElapsedMs) ReadInstance()
    {
        var newest = Volatile.Read(ref _instanceNewest);
        return (
            Interlocked.Read(ref _instanceReadFailures),
            Stamp(newest),
            newest?.Read,
            newest?.ElapsedMs);
    }

    /// <summary>Every server key that has recorded a pass or a failure — for a fleet-level reader.</summary>
    public IReadOnlyList<string> ServerKeys() =>
        _byServer.Keys.OrderBy(k => k, StringComparer.Ordinal).ToList();

    /// <summary>
    /// The sentence that names which read went blind and when, or null when nothing has failed. Display text like #3017's
    /// <c>output_finding</c>: it states a fact and recommends nothing. Composed here so the two SKUs and the web panel
    /// render it the same way.
    /// </summary>
    public static string? FormatFinding(Reading reading)
    {
        if (reading is null)
        {
            throw new ArgumentNullException(nameof(reading));
        }

        if (reading.ServerReadFailures == 0 && reading.InstanceReadFailures == 0)
        {
            return null;
        }

        /* The failures on OTHER servers, by subtraction: the instance total, less this server's, less the
           fleet-scoped ones that belong to no server. Stated as arithmetic over three figures the block
           also carries, so a reader can check it, and NOT rendered as a field of its own — this counter
           holds no newest failure for that population, and a fourth count with nothing to date or name it
           would be the same defect the three stamps here exist to close. The writer increments the total
           before either part and the reader samples it after both, so the total leads and this cannot come
           out negative; it can read a failure or two high while failures are landing concurrently, which
           is the direction chosen deliberately. */
        var otherServers =
            reading.InstanceReadFailures - reading.ServerReadFailures - reading.FleetReadFailures;

        if (reading.ServerReadFailures == 0)
        {
            return string.Format(
                CultureInfo.InvariantCulture,
                "No alerting-side store read has failed for this server, but {0} failed elsewhere in this "
                + "service since {1:yyyy-MM-dd HH:mm}Z: {2} on store self-alerts that belong to no server, "
                + "and {3} on other servers.{4} This server's alerting is reading fine; the service's is "
                + "not entirely.",
                reading.InstanceReadFailures,
                reading.CountingSinceUtc,
                reading.FleetReadFailures,
                otherServers,
                FleetSentence(reading));
        }

        var stamp = reading.LastFailureAtUtc.HasValue
            ? string.Format(CultureInfo.InvariantCulture, ", newest at {0:yyyy-MM-dd HH:mm:ss}Z", reading.LastFailureAtUtc.Value)
            : string.Empty;

        /* The elapsed rides on the same sentence as the name because the two answer one question together:
           which read went blind, and whose deadline ended it. Stated as a measurement against "its own
           command deadline" rather than against a number, because the bound is the calling SKU's constant
           and this shared formatter does not know which SKU it is rendering for.

           THREE readings, not two, and the third is here rather than only in the window note. Some entries'
           awaited operation is not one bounded read — the shared engine sweep's is a whole alert pass — so a
           sentence offering only "at the bound" and "well below it" would hand an operator a binary for a
           figure that can legitimately be neither. Stated GENERICALLY rather than keyed on the read names it
           applies to today: a list of names in a formatter is the shape this change spent its whole review
           removing, and it would be wrong for the twenty-eighth site. */
        var which = string.IsNullOrWhiteSpace(reading.LastFailureRead)
            ? string.Empty
            : string.Format(
                CultureInfo.InvariantCulture,
                " The newest was the {0} read{1}.",
                reading.LastFailureRead,
                reading.LastFailureElapsedMs.HasValue
                    ? string.Format(
                        CultureInfo.InvariantCulture,
                        ", which ran {0} ms before it failed. Where the alert pass sets a command "
                        + "deadline on its store reads, an elapsed at or about that bound means this "
                        + "process stopped waiting while the statement was still running on the store, "
                        + "and one well below it means the store returned a fault. A figure well ABOVE "
                        + "that bound means the failure was not a single bounded read at all: some "
                        + "entries cover a whole alert pass rather than one command, so read the elapsed "
                        + "against what the named read actually is",
                        reading.LastFailureElapsedMs.Value)
                    : string.Empty);

        return string.Format(
            CultureInfo.InvariantCulture,
            "{9} for this server failed and {12} logged but reached no health "
            + "surface{1}, over {10} since {3:yyyy-MM-dd HH:mm}Z. Each one is a condition this "
            + "server was not judged on for that pass, not a fired alert that was lost, and not a collector "
            + "failure.{4} Across this whole service {11} failed: {0} here, {6} on "
            + "store self-alerts that belong to no server, and {7} on other servers.{8}",
            reading.ServerReadFailures,
            stamp,
            reading.ServerAlertPasses,
            reading.CountingSinceUtc,
            which,
            reading.InstanceReadFailures,
            reading.FleetReadFailures,
            otherServers,
            FleetSentence(reading),
            CountText.Plural(reading.ServerReadFailures, "alerting-side store read"),
            CountText.Plural(reading.ServerAlertPasses, "alert pass", "alert passes"),
            CountText.Plural(reading.InstanceReadFailures, "alerting-side read"),
            reading.ServerReadFailures == 1 ? "was" : "were");
    }

    /// <summary>
    /// Names the newest fleet-scoped failure, or renders nothing when there has been none. It is its own sentence because
    /// the newest failure anywhere may be on a server the caller did not ask about, while this one belongs to the fleet
    /// bucket by construction.
    /// </summary>
    private static string FleetSentence(Reading reading)
    {
        if (reading.FleetReadFailures == 0)
        {
            return string.Empty;
        }

        var stamp = reading.FleetLastFailureAtUtc.HasValue
            ? string.Format(
                CultureInfo.InvariantCulture,
                " at {0:yyyy-MM-dd HH:mm:ss}Z",
                reading.FleetLastFailureAtUtc.Value)
            : string.Empty;

        /* The elapsed rides along for the same reason it does on the per-server sentence, and without the
           client-versus-server framing: the store background-job health reads in this set swallow their own
           faults one level down and run on their own budget rather than the alert pass's, so a bound to
           compare against is not something this formatter can name for the fleet scope. */
        var ran = reading.FleetLastFailureElapsedMs.HasValue
            ? string.Format(
                CultureInfo.InvariantCulture,
                ", which ran {0} ms before it failed",
                reading.FleetLastFailureElapsedMs.Value)
            : string.Empty;

        return string.Format(
            CultureInfo.InvariantCulture,
            " The newest of the ones belonging to no server was the {0} read{1}{2}.",
            string.IsNullOrWhiteSpace(reading.FleetLastFailureRead)
                ? "unnamed"
                : reading.FleetLastFailureRead,
            stamp,
            ran);
    }

    /// <summary>
    /// The conditions whose swallowed reads belong to no server, named once so the note, the class remarks and both SKUs'
    /// tool descriptions cannot disagree. Both <c>get_collection_health</c> descriptions concatenate this constant, which is
    /// legal because a const-string concatenation is a compile-time constant.
    ///
    /// <para>Store disk pressure is not a member: its two feed reads are exempt (a local filesystem read, and a store-size
    /// lookup that is context for the alert text), so it can never contribute a failure here. The collector-cost
    /// regression self-alert is a member, with its census read (decides paging versus digest routing) and its digest read
    /// (the daily report's movers), named apart because they blind different things (#3443).</para>
    ///
    /// <para>Only the mute-rule reload is produced by both SKUs: Lite performs it, swallows its failure, and records it here.
    /// A failed reload leaves a cache that is correct and stale, since rules already in force stay in force but a rule
    /// written or deleted during the outage is not honoured. Nothing else tells that apart from a current cache. The other
    /// members are Darling-only store self-alerts, listed as a shared inventory.</para>
    ///
    /// <para>Darling-only members added later, each counted so a fault is not folded into a quiet result:
    /// the daily documents' delivery-stamp read (#3580, a failure falls back to process memory and re-announces once per
    /// restart), the analysis singles digest read (#3712), the collection-history audit's rollup read (#5450), the
    /// external-alert delivery self-alert's count of abandoned rows (#5654, a failed read holds the standing alert), and the
    /// threshold-override reload (#5916, a failed reload keeps the overrides in force).</para>
    /// </summary>
    public const string FleetScopedReads =
        "the collector-cost regression self-alert and its two companions (the collector-cost census "
        + "read that decides paging-versus-digest routing, and the collector-cost digest read behind the "
        + "daily report), the mute-rule reload, the fleet-sweep rollup read behind the daily sweep report, "
        + "the analysis singles digest read behind the daily copy of the findings the corroboration "
        + "gate kept off the paging channels, the daily documents' delivery-stamp read that gates the "
        + "digest, the rollup and the singles digest on delivered-today, the store background-job "
        + "health reads behind compression-job health, store-job cadence and retention holds, and the two "
        + "informational store self-alerts (the plan dimension's TOAST slack read and the "
        + "store checkpointer pressure read behind the WAL levers), and the store settings self-alert's "
        + "managed-conf verdicts read, the daily collection-history audit's rollup read, and the "
        + "external-alert delivery self-alert's count of undelivered rows, and the threshold-override "
        + "reload, daily report, store autovacuum, store vacuum stalled, and the stale daily rollup self-alert's "
        + "restart seed and ended-episode close reads of the alert history";

    /// <summary>
    /// The window these figures cover. This block is the one part of <c>get_collection_health</c> that is not on the response's
    /// seven-day window, so a zero can mean only that a restart happened minutes ago. Same discipline as #3017's
    /// <c>output_note</c>.
    /// </summary>
    public const string WindowNote =
        "alert_read_health is the ONLY block here not measured over the trailing seven days. It is an in-memory count since counting_since, and a restart takes it to zero. So a zero means none since counting_since, not none in seven days: check counting_since before reading a zero as reassurance. It is not persisted. "
        + "It counts alerting-side store reads that failed and were swallowed. They are not collector runs and write no collection_log row. It does NOT count alerts that failed to DELIVER. "
        + "last_failure_elapsed_ms is null exactly when last_failure_at is null. On Darling the alert pass sets a command deadline on its store reads. An elapsed at that bound means this process stopped waiting. Well below it means the store faulted. Well above it is expected only for the shared engine sweep. The store background-job reads (30 s budget) and Lite (no deadline) report a plain duration. "
        + "retried_reads counts reads that crossed the 10 s deadline and succeeded on one retry 2 s later. Retries rising with failures at zero is write pressure with alerting intact. Both rising means look at the store's write schedule. A read that failed twice counts in both. instance_retried_reads is the same figure for the whole service. On Lite both stay zero by SKU, not because the store is quiet. "
        + "instance_read_failures spans every server plus the fleet-scoped conditions that appear in no per-server count: the collector-cost regression self-alert and its companions, the mute-rule reload, the daily reports' reads, and the store self-alerts. fleet_read_failures is the part that belongs to no server. last_failure_* is this server's, fleet_last_failure_* the fleet's, and instance_last_failure_* the newest anywhere, so it may name a read on another server. "
        + "server_alert_passes is a denominator, not a rate. Passes per sweep: a Darling SQL Server target runs two, a PostgreSQL target runs three, a Lite sweep runs one. Compare servers on the same host and engine, NOT across engines or SKUs.";
}
