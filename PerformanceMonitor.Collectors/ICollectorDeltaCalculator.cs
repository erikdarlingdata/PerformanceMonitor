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
/// <param name="AnyReset">Some family read lower than its cached value.</param>
/// <param name="CreditedInGap">With <see cref="AnyReset"/>, the #2235 series-age test places the restart inside the
/// gap since the previous pass.</param>
/// <param name="IntervalSeconds">The interval to report when <see cref="CreditedInGap"/>, else 0.</param>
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
    /// As <see cref="CalculateDeltaWithInterval"/>, for a series that restarts under a new key (#2235): <c>query_stats</c>
    /// keys on <c>plan_handle</c>, which changes on recompile, so first sightings would report 0 and lose most CPU.
    /// <para><paramref name="seriesAgeSeconds"/> is an age, not a timestamp, taken with <c>DATEDIFF</c> against
    /// <c>GETDATE()</c> because DMV <c>creation_time</c> is local and collection times are UTC. Null behaves as
    /// <see cref="CalculateDeltaWithInterval"/>.</para>
    /// </summary>
    long CalculateDeltaWithSeriesAge(int serverId, string collectorName, string key, long currentValue,
        int? seriesAgeSeconds, out int intervalSeconds, DateTime? collectionTime = null, int maxGapSeconds = 0)
        => CalculateDeltaWithInterval(serverId, collectorName, key, currentValue, out intervalSeconds,
            collectionTime, maxGapSeconds);

    /// <summary>
    /// #4428: peeks whether any family in <paramref name="counters"/> would reset under <paramref name="key"/>, updating
    /// nothing. A sibling that already re-grew past its pre-restart value looks like an increase, so if any family resets
    /// the whole row does. <paramref name="seriesAgeSeconds"/> (#2235) then decides: restart inside the gap credits
    /// current values, else (0, 0). The default reports no reset.
    /// </summary>
    /// <param name="counters">Every family of the row, name and current value, from one pass and key.</param>
    RowResetDecision DecideRow(int serverId, IReadOnlyList<(string Family, long Current)> counters, string key,
        int? seriesAgeSeconds, DateTime? collectionTime, int maxGapSeconds)
        => default;

    /// <summary>
    /// #4428: rolls a caller-named pass window forward when <paramref name="observedTime"/> is new and returns the
    /// previous value. The time is the caller's: the collection time or a source's own clock. <paramref name="group"/> must not collide with any
    /// <c>collectorName</c>. The default returns null.
    /// </summary>
    DateTime? PreviousPass(int serverId, string group, DateTime observedTime)
        => null;

    /// <summary>
    /// Forgets every baseline and pass window for <paramref name="serverId"/> when its counters are not the ones the
    /// baselines came from (#3653, #3540): restart, listener moving replica, <c>pg_stat_statements_reset()</c>. The
    /// definition must call it before subtracting, through the same handle (see <see cref="ServerEpoch"/>).
    /// <para><paramref name="discontinuity"/> is a one-line account for the host to log.</para>
    /// <para>The default is a no-op, so an implementation that caches baselines must override it.</para>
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
    /// #4428: rebases cached values for the named groups on <paramref name="serverId"/> to zero, keeping timestamps,
    /// after <c>DBCC SQLPERF(@wait_stat_name, CLEAR)</c>, so the next delta is the value since the clear, not (0, 0).
    /// The default is a no-op.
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
    /// #7419: captures the cached baselines and pass windows on <paramref name="serverId"/> before a read advances them.
    /// The default returns null.
    /// </summary>
    /// <param name="keepNewKeys">True keeps a key first seen by the run on restore. False removes it, so the next run
    /// credits its whole count: query_stats by series age (#7419), pg_statement_stats by stats_since (#7189).</param>
    IDeltaBaselineSnapshot? CaptureBaselines(int serverId, IReadOnlyList<string> groups, IReadOnlyCollection<string> keys, DateTime collectionTime, bool keepNewKeys = false)
        => null;

    /// <summary>
    /// #7782: captures one pass window that the caller moves with <see cref="PreviousPass"/>, as it stands before the run rolls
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
    /// #9533: after a read of only the keys changed since the watermark, keeps unreturned keys' baselines as fresh as an
    /// idle read would. <paramref name="returned"/> keys (with <c>last_execution_time</c>) are remembered under
    /// <paramref name="scope"/>. With <paramref name="advance"/>, a remembered unreturned key not before
    /// <paramref name="windowStart"/> has its baseline time (not value) moved to <paramref name="time"/> in each of
    /// <paramref name="groups"/>, and each pass window rolls. Older keys are forgotten. A null
    /// <paramref name="windowStart"/> does nothing.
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
