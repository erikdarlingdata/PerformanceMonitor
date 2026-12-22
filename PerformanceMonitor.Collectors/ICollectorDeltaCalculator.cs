/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// #4428: the outcome of <see cref="ICollectorDeltaCalculator.DecideRow"/>.
/// </summary>
/// <param name="AnyReset">True when at least one family's current value read smaller than the calculator's cached
/// value for it. False reports no row-level restart.</param>
/// <param name="CreditedInGap">When <see cref="AnyReset"/> is true, whether the #2235 series-age test places the
/// restart inside the gap since the previous pass.</param>
/// <param name="IntervalSeconds">The interval to report when <see cref="CreditedInGap"/> is true, otherwise 0.</param>
public readonly record struct RowResetDecision(bool AnyReset = false, bool CreditedInGap = false, int IntervalSeconds = 0);

/// <summary>
/// #9533: the point a collector may read from instead of its whole fallback window, and how old that point may be.
/// The point is on the monitored server's clock. The age is the gap since the read that set it, plus a margin.
/// <paramref name="ArmedAt"/> is the collection time of the run that set it.
/// </summary>
public readonly record struct ReadWatermark(DateTime ChangedSince, int MaxAgeSeconds, DateTime ArmedAt);

/// <summary>
/// #7419: the baselines (and pass windows) of some keys as they stood before a run advanced them, so a run that
/// computed deltas but never stored them can put them back and leave the next run's delta spanning both intervals.
/// </summary>
public interface IDeltaBaselineSnapshot
{
    /// <summary>Puts back every captured baseline the run itself wrote. A baseline someone else replaced or cleared since
    /// (a server cleared on a reconnect) is left alone. Safe to call once; later calls do nothing.</summary>
    void Restore();
}

/// <summary>
/// #7419: implemented by a row list whose read already advanced the delta baselines of rows it may not store. A host that
/// ends a run before the rows are stored calls <see cref="RollBackBaselines"/>, so the next run's delta covers both intervals.
/// </summary>
public interface IBaselineRollback
{
    /// <summary>Puts the baselines back as they were before the read. Does nothing the second time.</summary>
    void RollBackBaselines();
}

/// <summary>
/// Delta computation contract for cumulative DMV counters. Definitions own which fields are delta'd, under which
/// counter-group names and keys, and with which gap policy. Hosts supply the stateful implementation. A first
/// sighting returns 0 and baselines, a counter reset (decrease) returns 0, and a gap larger than
/// <paramref name="maxGapSeconds"/> returns 0.
/// </summary>
public interface ICollectorDeltaCalculator
{
    long CalculateDelta(int serverId, string collectorName, string key, long currentValue,
        DateTime? collectionTime = null, int maxGapSeconds = 0);

    long CalculateDeltaWithInterval(int serverId, string collectorName, string key, long currentValue,
        out int intervalSeconds, DateTime? collectionTime = null, int maxGapSeconds = 0);

    /// <summary>
    /// As <see cref="CalculateDeltaWithInterval"/>, for a counter whose series can restart under a brand-new key (#2235).
    /// <c>query_stats</c> keys on <c>plan_handle</c>, which changes on every recompile, so a churning plan presents a
    /// fresh key on nearly every sighting and the first sighting reports 0. That discards most of the server's CPU and
    /// is invisible, because the reset branch reports <c>interval = 0</c> only when the same key reappears lower.
    ///
    /// <para><paramref name="seriesAgeSeconds"/> is how long ago the counter series began on the source's clock, an age
    /// and not a timestamp. A DMV <c>creation_time</c> is local server time while collection times are UTC, so
    /// <c>DATEDIFF(SECOND, qs.creation_time, GETDATE())</c> is evaluated where both clocks agree. Null behaves exactly
    /// as <see cref="CalculateDeltaWithInterval"/>.</para>
    ///
    /// <para>Default-implemented as a pass-through so existing implementers keep compiling.</para>
    /// </summary>
    long CalculateDeltaWithSeriesAge(int serverId, string collectorName, string key, long currentValue,
        int? seriesAgeSeconds, out int intervalSeconds, DateTime? collectionTime = null, int maxGapSeconds = 0)
        => CalculateDeltaWithInterval(serverId, collectorName, key, currentValue, out intervalSeconds,
            collectionTime, maxGapSeconds);

    /// <summary>
    /// #4428: peeks whether any family in <paramref name="counters"/> would restart under <paramref name="key"/>,
    /// without updating any cached baseline, so a caller with several counters on one row identity decides the reset
    /// row-coherently.
    ///
    /// <para>Per family, a counter that shrank is reported unknowable, but a sibling counter of the same row that
    /// already re-grew past its pre-restart value looks like an ordinary increase. So if any family would reset (its
    /// current value is smaller than the cached one under <paramref name="key"/>) the whole row is a reset. Then the
    /// #2235 series-age test decides: if <paramref name="seriesAgeSeconds"/> places the restart inside the gap since
    /// the previous pass, every delta is "current value since the restart", otherwise every counter is unknowable
    /// (0, 0).</para>
    ///
    /// <para>A peek: it does not advance the pass window, and the per-family <see cref="CalculateDeltaWithSeriesAge"/>
    /// calls do the real update. The default reports no reset, which the shared
    /// <see cref="CollectorDeltaCalculator"/> both SKUs run overrides.</para>
    /// </summary>
    /// <param name="counters">Every family of the row, name paired with current value, from the same pass and key.</param>
    RowResetDecision DecideRow(int serverId, IReadOnlyList<(string Family, long Current)> counters, string key,
        int? seriesAgeSeconds, DateTime? collectionTime, int maxGapSeconds)
        => default;

    /// <summary>
    /// #4428: rolls a caller-named pass window forward when <paramref name="observedTime"/> is new for
    /// (<paramref name="serverId"/>, <paramref name="group"/>) and returns the previous value. It is the bookkeeping
    /// <see cref="DecideRow"/> keeps on the collector's clock, for a definition that places a restart on a different
    /// clock (a source's own <c>now()</c>). <paramref name="group"/> must not collide with any <c>collectorName</c>
    /// an ordinary delta call passes. The default returns null.
    /// </summary>
    DateTime? PreviousPass(int serverId, string group, DateTime observedTime)
        => null;

    /// <summary>
    /// Forgets every baseline and pass window cached for <paramref name="serverId"/>, because the counters behind
    /// that id are not the ones the baselines were read from (#3653 A5, #3540). Only a definition sees a discontinuity
    /// that happens while the server stays monitored (instance restart, a listener landing on another replica,
    /// <c>pg_stat_statements_reset()</c>), and it must act before its own subtraction, so it forgets through the same
    /// handle it subtracts through (see <see cref="ServerEpoch"/>).
    ///
    /// <para><paramref name="discontinuity"/> is a one-line account of what changed for the host to log, since the
    /// definition has no logger. Null when the caller has nothing to say.</para>
    ///
    /// <para>The default is a no-op. The shared <see cref="CollectorDeltaCalculator"/> overrides it, and an
    /// implementation that caches baselines and inherits the no-op has the continuity bug.</para>
    /// </summary>
    void ClearServer(int serverId, string? discontinuity = null)
    {
    }

    /// <summary>
    /// As <see cref="ClearServer"/>, for the named delta groups only (the <c>collectorName</c> values the family's
    /// <c>CalculateDelta*</c> calls pass). For an epoch that belongs to one family, like
    /// <c>pg_stat_statements_info.stats_reset</c>, which says nothing about other counters. Same default.
    /// </summary>
    void ClearGroups(int serverId, string? discontinuity, params string[] groups)
    {
    }

    /// <summary>
    /// #4428: every value cached for <paramref name="collectorName"/> under <paramref name="serverId"/>, keyed as the
    /// <c>CalculateDelta*</c> calls key it. A peek, like <see cref="DecideRow"/>. Empty on a first pass. The caller
    /// compares every row's current value to its baseline here to decide once per pass whether the whole server's
    /// counters reset together, which no single per-key call can see. The default returns an empty map.
    /// </summary>
    IReadOnlyDictionary<string, long> PeekBaselines(int serverId, string collectorName)
        => EmptyBaselines;

    /// <summary>The empty map <see cref="PeekBaselines"/> returns when nothing is cached.</summary>
    static readonly IReadOnlyDictionary<string, long> EmptyBaselines = new Dictionary<string, long>(0);

    /// <summary>
    /// #4428: rebases every cached value for the named delta groups on <paramref name="serverId"/> to zero, keeping each
    /// key's timestamp. It follows a server-wide counter clear (<c>DBCC SQLPERF(@wait_stat_name, CLEAR)</c>), where every
    /// counter dropped to near zero at once, so the next delta reports the current value as the delta since the clear
    /// instead of the reset branch's (0, 0) for hundreds of keys.
    ///
    /// <para>The slice between the previous pass and the clear is lost, and the pass's per-second rate is slightly
    /// understated, because the interval still spans back to the old timestamp.</para>
    ///
    /// <para>The default is a no-op.</para>
    /// </summary>
    void RebaseFamiliesToZero(int serverId, IEnumerable<string> collectorNames)
    {
    }

    /// <summary>
    /// #4428: queues the account of a detected wait-stats clear (see <see cref="RebaseFamiliesToZero"/>) for a host to
    /// log, like the <see cref="ClearServer"/> discontinuity queue. Throttled to once per server per day by
    /// <paramref name="nowUtc"/>'s date, because the log line tells an operator the clear is happening and a busy clear
    /// job can fire many times an hour. A second call the same UTC day is dropped. The default is a no-op.
    /// </summary>
    void NoteWaitStatsClear(int serverId, string serverName, DateTime nowUtc)
    {
    }

    /// <summary>
    /// Hands back and forgets every wait-stats-clear account queued for <paramref name="serverId"/> by
    /// <see cref="NoteWaitStatsClear"/>. A host calls this once per collector run and logs each line at Information
    /// as given, since the sentence is complete (unlike <see cref="DrainDiscontinuities"/>'s lines, which a host wraps).
    /// </summary>
    IReadOnlyList<string> DrainWaitStatsClearWarnings(int serverId)
        => Array.Empty<string>();

    /// <summary>
    /// #7419: captures the cached baseline of every (group, key) pair on <paramref name="serverId"/> and the pass window
    /// of every group before a collector's read advances them for <paramref name="collectionTime"/>. The default returns null.
    /// </summary>
    /// <param name="keepNewKeys">True leaves a key first seen by the run in place on restore, so its next delta is one
    /// interval. False removes it, so the next run credits its whole count on its own evidence that the counters began
    /// since the previous run: query_stats (#7419) through its series age, pg_statement_stats through stats_since (#7189).</param>
    IDeltaBaselineSnapshot? CaptureBaselines(int serverId, IReadOnlyList<string> groups, IReadOnlyCollection<string> keys, DateTime collectionTime, bool keepNewKeys = false)
        => null;

    /// <summary>
    /// #7782: captures one pass window that moves on a clock other than the collection time, as it stands before the run rolls
    /// it forward to <paramref name="observedTime"/>. Default-implemented to return null, like <see cref="CaptureBaselines"/>.
    /// </summary>
    IDeltaBaselineSnapshot? CapturePass(int serverId, string group, DateTime observedTime)
        => null;

    /// <summary>
    /// #9533: hands a collector the read watermark its previous successful read left for (<paramref name="serverId"/>,
    /// <paramref name="scope"/>) and forgets it, so a run that fails before arming a new one finds none. Null when there
    /// is none, or when the gap since the arming read, measured against <paramref name="collectionTime"/>, is negative
    /// or over <see cref="CollectorDeltaCalculator.MaxReadWatermarkGapSeconds"/>. The default returns null.
    /// </summary>
    ReadWatermark? TakeReadWatermark(int serverId, string scope, DateTime collectionTime)
        => null;

    /// <summary>
    /// #9533: arms the watermark the NEXT run may read from, set by the read that has just advanced its baselines.
    /// <paramref name="collectionTime"/> is that run's, so <see cref="ClearReadWatermark"/> clears only what the same run armed.
    /// </summary>
    void ArmReadWatermark(int serverId, string scope, DateTime changedSince, DateTime collectionTime)
    {
    }

    /// <summary>
    /// #9533: forgets the watermark the run at <paramref name="collectionTime"/> armed, because the run's baselines were rolled back.
    /// Does nothing when a later run has armed its own.
    /// </summary>
    void ClearReadWatermark(int serverId, string scope, DateTime collectionTime)
    {
    }

    /// <summary>
    /// #9533: after a read that returned only the keys changed since its watermark, keeps the baselines of the keys it
    /// did not return as fresh as an idle read would. Every key in <paramref name="returned"/> (key to its
    /// <c>last_execution_time</c>) is remembered under <paramref name="scope"/>. When <paramref name="advance"/> is true,
    /// a remembered key the read did not return and not before <paramref name="windowStart"/> has its baseline timestamp
    /// in each of <paramref name="groups"/> moved to <paramref name="time"/> (value untouched) and each group's pass
    /// window rolls to <paramref name="time"/>. A remembered key before <paramref name="windowStart"/> is forgotten, and a
    /// null <paramref name="windowStart"/> forgets and advances nothing.
    /// </summary>
    void AdvanceUnreturnedBaselines(int serverId, string scope, IReadOnlyList<string> groups,
        IReadOnlyDictionary<string, DateTime> returned, DateTime? windowStart, bool advance, DateTime time)
    {
    }

    /// <summary>
    /// #12625: a windowed family's read succeeded. Rolls the groups' pass window even when it returned no rows, and
    /// notes when work could have gone unread: <paramref name="capped"/>, or <paramref name="database"/> not read for
    /// longer than the read window.
    /// </summary>
    void NoteWindowedRead(int serverId, IReadOnlyList<string> groups, string? database, bool capped, DateTime collectionTime)
    {
    }

    /// <summary>
    /// #12625: records when a key's counter series began (creation_time, cached_time). A changed start means the plan
    /// was cached or compiled again, so the key's baselines in <paramref name="groups"/> become zero.
    /// </summary>
    void NoteSeries(int serverId, IReadOnlyList<string> groups, string seriesGroup, string key, DateTime seriesStart,
        DateTime collectionTime)
    {
    }
}
