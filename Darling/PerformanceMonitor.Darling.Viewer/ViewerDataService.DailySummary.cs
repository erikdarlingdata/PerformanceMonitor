/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Performance Calendar / Daily Summary aggregate: one row per day with any collection over a half-open
/// [fromDate, toDate) window, from the passthrough views plus <c>config_alert_log</c>. Days with none are absent (the calendar
/// renders them No-Data). The band comes from the shared <see cref="DailyHealthBandCalculator"/>, so it matches Lite.
/// <see cref="GetDailySummaryAsync"/> delegates here.
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>The daily-summary aggregate SQL, shared with the service's <c>DarlingHealthReader</c> (#1661).</summary>
    public static readonly string DailySummaryRangeSql = DailySummarySql.RangeSql;

    /// <summary>The tier-routed form. See <see cref="DailySummarySql.RangeSqlFor(RetentionTier)"/>.</summary>
    public static string DailySummaryRangeSqlFor(RetentionTier tier) => DailySummarySql.RangeSqlFor(tier);

    /// <summary>The tier-routed form over a resolved hourly relation (#3653, Q12). See
    /// <see cref="DailySummarySql.RangeSqlFor(RetentionTier, string)"/>.</summary>
    public static string DailySummaryRangeSqlFor(RetentionTier tier, string hourlyRelation) => DailySummarySql.RangeSqlFor(tier, hourlyRelation);

    /// <summary>The stitch-aware routed form (#3653 A6, lane LA-3b2). See
    /// <see cref="DailySummarySql.RangeSqlFor(RetentionTier, RollupCoverage, DateTime)"/>.</summary>
    public static string DailySummaryRangeSqlFor(RetentionTier tier, RollupCoverage coverage, DateTime windowStartUtc) => DailySummarySql.RangeSqlFor(tier, coverage, windowStartUtc);

    /// <summary>#4232: this viewer instance's own closed-day cache for the calendar's range read (ruling item 6
    /// — the WPF viewer keeps its own instance, distinct from the service's shared one). Benignly racy like
    /// <see cref="GetRollupAvailabilityAsync"/>'s cache: concurrent tab loads may miss together and compute the
    /// range twice, which is correct, just not maximally cache-efficient.</summary>
    private DailySummaryRangeCache<RawDailySummaryDay> _dailySummaryRangeCache = new();

    /// <summary>#6815: test-only. Replaces <see cref="_dailySummaryRangeCache"/> with an empty one that reads
    /// <paramref name="clock"/>, so a live test can move time past the sub-horizon bound without a sleep. The twin of
    /// <c>DarlingHealthReader.UseRangeCacheClockForTests</c>. Production never calls it and keeps the wall clock.</summary>
    internal void UseRangeCacheClockForTests(Func<DateTime> clock) => _dailySummaryRangeCache = new(clock);

    /// <summary>#8549: the most day-aligned sub-ranges a cold Daily Summary range is read as, side by side (see
    /// <see cref="ReadDailySummaryRangeAsync"/>); the pool's width caps it. Four cuts a month into reads of about a
    /// week each.</summary>
    internal const int DailySummaryMissParts = 4;

    /// <summary>Test-only: the number of sub-ranges a cold range is read as, in place of
    /// <see cref="DailySummaryMissParts"/> capped by the pool, so a live test reads one window as one statement and as
    /// a known split and compares the rows. Production never sets it.</summary>
    internal int? DailySummaryMissPartsForTests { get; set; }

    /// <summary>Test-only: called with each [start, end) the Daily Summary statement is run over, so a live test can see
    /// which reads a range took. Production never sets it.</summary>
    internal Action<DateTime, DateTime>? DailySummaryRangeReadHookForTests { get; set; }

    /// <summary>#4232: one day's worth of <see cref="DailySummarySql"/>'s raw output columns, from BEFORE any
    /// banding or retention judgment — the unit <see cref="_dailySummaryRangeCache"/> actually caches. A record
    /// with init-only properties (immutable), matching every row instance being shared across callers within
    /// the cache's lifetime.</summary>
    private sealed record RawDailySummaryDay
    {
        public DateTime Day { get; init; }
        public decimal TotalWaitTimeSec { get; init; }
        public string TopWaitType { get; init; } = "";
        public long? UniqueQueries { get; init; }
        public long DeadlockCount { get; init; }
        public long BlockingEvents { get; init; }
        public long PeakSnapshotWaitMs { get; init; }
        public long BlockingReportWaits { get; init; }
        public long HighCpuEvents { get; init; }
        public long CollectionErrors { get; init; }
        public long MemoryPressureEvents { get; init; }
        public long MemoryCriticalEvents { get; init; }
        public long AlertCount { get; init; }
        public long MaxBlockDurationMs { get; init; }
        public long CollectionRuns { get; init; }
        public int SignalSourcesPresent { get; init; }
    }

    /// <summary>
    /// One <see cref="DailySummaryRow"/> per collected day in [fromDate, toDate), for the Performance Calendar.
    /// <para>A window past raw retention reads the rollups (#1661), only when they exist: a plain-PostgreSQL store has
    /// none and keeps raw (#1664).</para>
    /// <para>Each day is judged against the retention horizon (<see cref="DailySummaryRetention.StateFor"/>, as the MCP
    /// tool does, #3653): a purged day bands <see cref="DailyHealthBand.NoData"/>, since logs outlive the band signals.
    /// <see cref="DailySummaryHorizon"/> uses the viewer's wall clock.</para>
    /// </summary>
    public async Task<List<DailySummaryRow>> GetDailySummaryRangeAsync(
        int serverId, DateTime fromDate, DateTime toDate, CancellationToken cancellationToken = default)
        => (await ReadDailySummaryRangeAsync(serverId, fromDate, toDate, cancellationToken)).Rows;

    /// <summary>The range read plus the horizon its rows were judged against, so a caller can judge an ABSENT day
    /// without reading the horizon a second time (review note on #3661).</summary>
    internal async Task<(List<DailySummaryRow> Rows, DateTime RetentionHorizon)> ReadDailySummaryRangeAsync(
        int serverId, DateTime fromDate, DateTime toDate, CancellationToken cancellationToken = default)
    {
        /* #8549: the five lookups the range read needs before it starts (rollup availability, the two banding
           tiers, the retention horizon, the separately monitored list). None reads another's answer and each runs
           on its own pooled connection, so they run side by side and the deadline each is handed is priced for five
           reads in flight. The scope ends before the range read, which is priced on its own. */
        Task<(RollupAvailability Rollups, RollupCoverage Coverage)> availabilityRead;
        Task<DeadlockRateThresholds> deadlockRatesRead;
        Task<BlockingBandThresholds> blockingBandsRead;
        Task<DateTime> horizonRead;
        Task<IReadOnlyList<string>> separatelyMonitoredRead;
        using (ViewerReadFanOut.Of(5))
        {
            availabilityRead = GetRollupAvailabilityAsync(TimescaleSupport.DailySummaryFloorViews, cancellationToken).AsTask(); // #10098: only the floors this statement reads, inline
            deadlockRatesRead = GetDeadlockRateThresholdsAsync(cancellationToken);
            blockingBandsRead = GetBlockingBandThresholdsAsync(cancellationToken);
            horizonRead = ReadRetentionHorizonAsync(cancellationToken);
            separatelyMonitoredRead = GetSeparatelyMonitoredAsync(serverId, cancellationToken);
            await Task.WhenAll(availabilityRead, deadlockRatesRead, blockingBandsRead, horizonRead, separatelyMonitoredRead);
        }

        var (rollups, coverage) = await availabilityRead;
        var tier = RetentionTierRouter.Resolve(
            DateTime.UtcNow, fromDate, rollups.QueryGrainHourly, rollups.QueryGrainDaily,
            coverage.For(TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView));

        /* #3525: the deadlock-rate tiers the day band evaluates, read ONCE per range rather than per row —
           the fleet roll-up's own hoist argument: a settings save mid-read must not band some days on the
           old pair and the rest on the new one. One read per month navigation, off the Overview's existing
           settings-row read. */
        var banding = new DailyHealthThresholds
        {
            DeadlockRates = await deadlockRatesRead,
            BlockingBands = await blockingBandsRead,
        };

        /* #3653: the horizon, read once per range like the banding tiers above — a schedule save mid-read must
           not judge some days against one horizon and the rest against another. BaselineMath.BaselineWindowDays
           is the floor the purge applies to the baseline-serving raw collectors; it is passed because the
           Analysis assembly that owns it is one Storage does not reference. */
        var horizon = await horizonRead;

        /* #3653 (Q12): tier over the legacy pair above; the hourly RELATION by the supply rule — the
           interval-honest successor where it reaches as far back as the legacy for this window, so the calendar
           and get_daily_health (DarlingHealthReader, same call) count the same queries for the same day.
           #4232: resolved ONCE for the range as a whole and reused for every sub-range RunRangeAsync below is
           asked to read (see DailySummaryRangeCache's own doc) — a sub-range resolved on its own could route to
           a different tier than the range it is part of, which would silently change what a day's
           unique_queries means between two rows of the same read. */
        /* #11482: the raw tail's floor and the stored-count boundary are bound ($9, $10), and #11722 the runs of days the daily rollups hold ($11 to $14), read in the
           transaction that holds the statement. */
        var rangeRead = DailySummarySql.RangeReadFor(tier, coverage, fromDate);
        var routedSql = rangeRead.Sql;

        async Task<List<RawDailySummaryDay>> ReadStatementAsync(
            string sql, IReadOnlyList<string>? scope, DateTime start, DateTime end, CancellationToken ct)
        {
            DailySummaryRangeReadHookForTests?.Invoke(start.Date, end.Date);
            var raws = new List<RawDailySummaryDay>();
            /* #11247: one REPEATABLE READ READ ONLY transaction holds the run read and the statement, so a writer pass between them cannot move a stored day. */
            var readToken = ViewerReadScope.Effective(ct);
            await using var connection = await _dataSource.OpenConnectionAsync(readToken);
            await using var transaction = await CollectionLogDaily.BeginReadAsync(connection, readToken);
            var run = await CollectionLogDaily.ReadRunAsync(connection, transaction, serverId, start.Date, end.Date, DateTime.UtcNow, readToken);
            var bounds = await rangeRead.ReadBoundsAsync(connection, transaction, sql, serverId, start.Date, end.Date, readToken);
            await using var command = new NpgsqlCommand(sql, connection, transaction);
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(start.Date, DateTimeKind.Unspecified) });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(end.Date, DateTimeKind.Unspecified) });
            /* $4: the floor the event-time deadlock / blocked-report CTEs carry beside their window. */
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(start.Date) });
            if (scope is not null)
            {
                /* $5: the separately monitored databases, bound on the scoped statement only (#4925). */
                command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = scope.ToArray() });
            }

            CollectionLogDaily.BindRun(command.Parameters, run, scope is not null);
            DailySummaryRangeRead.Bind(command.Parameters, sql, bounds);

            await using (var reader = await command.ExecuteReaderAsync(readToken))
            {
                while (await reader.ReadAsync(ct))
                {
                    raws.Add(ReadRawDailySummaryDay(reader));
                }
            }

            return raws;
        }

        /* #13139: the statement's connection is back in the pool before the graph read takes one. */
        async Task<List<RawDailySummaryDay>> RunRangeAsync(
            string sql, IReadOnlyList<string>? scope, DateTime start, DateTime end, CancellationToken ct)
        {
            var raws = await ReadStatementAsync(sql, scope, start, end, ct);
            if (scope is null)
            {
                return raws;
            }

            /* #4925: the deadlocks the every-process rule keeps from the rows the scoped statement leaves to the
               graph check, added to each day's count. The band is judged from these merged rows below. */
            var graphByDay = await DailySummaryAzureMasterScope.GraphDeadlocksByDayAsync(
                _dataSource, serverId, start.Date, end.Date, scope,
                ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ct);
            return graphByDay.Count == 0
                ? raws
                : raws.Select(raw => graphByDay.TryGetValue(raw.Day.Date, out var add)
                    ? raw with { DeadlockCount = raw.DeadlockCount + add }
                    : raw).ToList();
        }

        /* #14294: which part of each day was watched is read beside the month, so every deadline is priced for one more read and the month
           leaves it a pool permit. */
        var asOf = DateTime.UtcNow;
        var daysToJudge = CardWatchReader.DaysToJudge(fromDate, toDate, horizon, asOf);
        var watchReads = daysToJudge.Count > 0 ? 1 : 0;
        var missParts = DailySummaryMissPartsForTests ?? Math.Clamp(ViewerReadFanOut.MaxConcurrentReads - watchReads, 1, DailySummaryMissParts);

        /* #4232: the closed-day cache. The viewer's calendar reads are always live ("as of now"), so every
           call is cache-eligible. ToDailySummaryRow re-reads the live banding/horizon on every row, cached or
           fresh, every call — never from whatever a cached block happened to compute them as when it was built
           (ruling item 7: the statement returns no band or rank, but this post-read judgment does move between
           refreshes).
           #8549: a cache miss reads every closed day in the window, which on a month nobody has opened is the one
           long read of the tab. runMissRanges lets the cache cut that read into up to DailySummaryMissParts
           day-aligned sub-ranges, run here side by side through the same statement text, so the deadline each is
           handed is priced for that many reads in flight. Each older sub-range is read one day past its end and the
           cache keeps only its own days (DailySummaryRangeCache's doc says what that day is for). */
        Task<List<RawDailySummaryDay>> ReadRawAsync(string sql, IReadOnlyList<string>? scope) => _dailySummaryRangeCache.GetRangeAsync(
            storeKey: string.Empty,
            serverId: serverId,
            fromDate: fromDate,
            toDate: toDate,
            routedSql: sql,
            asOfNow: true,
            day: raw => raw.Day,
            runRange: async (start, end, ct) =>
            {
                using var readFanOut = ViewerReadFanOut.Of(1 + watchReads);
                return await RunRangeAsync(sql, scope, start, end, ct);
            },
            scopeKey: DailySummaryAzureMasterScope.CacheScopeKey(scope),
            cancellationToken: cancellationToken,
            trustFromUtc: DailySummaryRangeCache.TrustFloorFor(horizon), // #6809: the horizon day and older are re-read within the hour, never held for a day
            missParts: missParts,
            runMissRanges: async (ranges, ct) =>
            {
                using var readFanOut = ViewerReadFanOut.Of(ranges.Count + watchReads);
                return await Task.WhenAll(ranges.Select(range => RunRangeAsync(sql, scope, range.Start, range.End, ct)));
            });

        /* #4925: an Azure SQL Database master with separately monitored databases counts only its own blocking and
           deadlocks, as get_daily_health does. An empty list (every other target) is today's read, unchanged. A
           scoping fault is logged and the days are read unscoped, so the calendar never loses a day to it. */
        var separatelyMonitored = await separatelyMonitoredRead;
        async Task<List<RawDailySummaryDay>> ReadMonthAsync()
        {
            if (separatelyMonitored.Count == 0)
            {
                return await ReadRawAsync(routedSql, null);
            }

            try
            {
                await ScopeReadStageAsync("dailysummary");
                return await ReadRawAsync(DailySummaryAzureMasterScope.Scope(routedSql), separatelyMonitored);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                ViewerLogger.Warn("ViewerDataService", $"Daily summary for server {serverId} could not be scoped to the master's own events; reading it unscoped: {ex.Message}");
                return await ReadRawAsync(routedSql, null);
            }
        }

        async Task<List<RawDailySummaryDay>> ReadMonthWithLiveAlertsAsync()
        {
            var raws = await ReadMonthAsync();
            using var readFanOut = ViewerReadFanOut.Of(1 + watchReads);
            return DailySummaryAlertCounts.LayOver(
                raws,
                await DailySummaryAlertCounts.ReadAsync(
                    _dataSource, serverId, fromDate, toDate, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ViewerReadScope.Effective(cancellationToken)),
                day: raw => raw.Day,
                hasOtherEvidence: raw => DailySummaryAlertCounts.HasOtherEvidence(raw.CollectionRuns, raw.SignalSourcesPresent, raw.UniqueQueries, raw.BlockingEvents),
                withCount: (raw, count) => raw with { AlertCount = count },
                alertOnlyDay: (day, count) => new RawDailySummaryDay { Day = day, UniqueQueries = 0, AlertCount = count });
        }

        /* #13018: judged on every read and never cached, only for days whose rows the store still holds. */
        Task<IReadOnlyDictionary<DateTime, DailySummaryWatch>> JudgeDaysAsync(CancellationToken ct)
        {
            using var readFanOut = ViewerReadFanOut.Of(missParts + watchReads);
            return CardWatchReader.JudgeDaysAsync(
                _dataSource, serverId, daysToJudge, asOf,
                ViewerCommandDeadlines.CurrentInteractiveReadSeconds, at => ViewerTimeHelper.FormatForDisplay(at, EmptyClaimTimeFormat),
                onFailure: ex => ViewerLogger.Warn("ViewerDataService", $"Daily summary for server {serverId}: which part of each day was watched could not be read: {ex.Message}"),
                cancellationToken: ct);
        }

        var (rawResults, watches) = await CardWatchReader.JudgeBesideAsync(ReadMonthWithLiveAlertsAsync, JudgeDaysAsync, ViewerReadScope.Effective(cancellationToken));
        var results = rawResults.Select(raw => ToDailySummaryRow(raw, banding, horizon, watches.GetValueOrDefault(raw.Day.Date))).ToList();

        return (results, horizon);
    }

    /// <summary>
    /// Daily summary for one server on <paramref name="summaryDate"/> (today UTC when null), through the range query. Returns a
    /// No-Data row when the day had no collection.
    /// </summary>
    public async Task<DailySummaryRow?> GetDailySummaryAsync(int serverId, DateTime? summaryDate = null, CancellationToken cancellationToken = default)
    {
        var targetDate = summaryDate?.Date ?? DateTime.UtcNow.Date;
        var (rows, horizon) = await ReadDailySummaryRangeAsync(serverId, targetDate, targetDate.AddDays(1), cancellationToken);
        if (rows.Count > 0)
        {
            return rows[0];
        }

        /* #3653: a day the spine does not hold is not "collected" either — before the horizon it is purged
           (nothing names it any more), inside it there is simply no run record — so the absent row is judged
           too, the way the MCP single-day tool judges its absent day, against the horizon the range read
           already computed. */
        return new DailySummaryRow
        {
            SummaryDate = targetDate,
            HasData = false,
            HealthBand = DailyHealthBand.NoData,
            DataState = DailySummaryRetention.StateFor(targetDate, 0, 0, horizon),
            RetentionHorizon = horizon,
        };
    }

    /// <summary>
    /// The daily-summary retention horizon as of now (#3653): the oldest UTC day every signal source still holds
    /// (<see cref="DailySummaryHorizon"/>, as the MCP health reader computes it).
    /// </summary>
    internal async Task<DateTime> ReadRetentionHorizonAsync(CancellationToken cancellationToken)
    {
        var fleetOverrideDays = await DailySummaryHorizon.ReadFleetRetentionOverrideDaysAsync(
            _dataSource, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        var shortestRetentionDays = DailySummaryHorizon.ShortestSignalRetentionDays(fleetOverrideDays, BaselineMath.BaselineWindowDays);
        return DailySummaryRetention.HorizonFor(DateTime.UtcNow, shortestRetentionDays);
    }

    /// <summary>#4232: the parse half of the old ReadDailySummaryRow, split out so the closed-day cache
    /// (<see cref="_dailySummaryRangeCache"/>) can hold rows from BEFORE any banding/retention judgment is
    /// stamped onto them — see <see cref="ToDailySummaryRow"/>, which does the stamping, fresh, on every call.</summary>
    private static RawDailySummaryDay ReadRawDailySummaryDay(DbDataReader reader) => new()
    {
        Day = reader.IsDBNull(0) ? DateTime.MinValue : Convert.ToDateTime(reader.GetValue(0)),
        TotalWaitTimeSec = reader.IsDBNull(1) ? 0m : Convert.ToDecimal(reader.GetValue(1)),
        TopWaitType = reader.IsDBNull(2) ? "" : reader.GetString(2),
        /* #3653 A6: a NULL unique_queries is the routed statement's "not carried at this tier" (the rollup
           never materialized this server's day while its source still holds the rows) and is KEPT as null
           — the 0L this used to substitute drew a measured-zero on the day-detail panel for a day the tier
           skipped. The MCP reader (DarlingHealthReader) makes the same read at the same ordinal. */
        UniqueQueries = reader.IsDBNull(3) ? null : Convert.ToInt64(reader.GetValue(3)),
        DeadlockCount = reader.IsDBNull(4) ? 0L : Convert.ToInt64(reader.GetValue(4)),
        BlockingEvents = reader.IsDBNull(5) ? 0L : Convert.ToInt64(reader.GetValue(5)),
        HighCpuEvents = reader.IsDBNull(6) ? 0L : Convert.ToInt64(reader.GetValue(6)),
        CollectionErrors = reader.IsDBNull(7) ? 0L : Convert.ToInt64(reader.GetValue(7)),
        MemoryPressureEvents = reader.IsDBNull(8) ? 0L : Convert.ToInt64(reader.GetValue(8)),
        MemoryCriticalEvents = reader.IsDBNull(9) ? 0L : Convert.ToInt64(reader.GetValue(9)),
        AlertCount = reader.IsDBNull(10) ? 0L : Convert.ToInt64(reader.GetValue(10)),
        MaxBlockDurationMs = reader.IsDBNull(11) ? 0L : Convert.ToInt64(reader.GetValue(11)),
        /* #3539 A2: the trailing collection_runs column — the collection-error share's denominator. */
        CollectionRuns = reader.IsDBNull(12) ? 0L : Convert.ToInt64(reader.GetValue(12)),
        /* #3541 A9 / #3653: the aggregate's LAST column, how many of the seven signal sources hold a row for
           the day — the fact that tells a purged shell from a day the purge has not reached. */
        SignalSourcesPresent = reader.IsDBNull(13) ? 0 : Convert.ToInt32(reader.GetValue(13)),
        /* #7028: the blocking band's snapshot arm (ms), after signal_sources_present. */
        PeakSnapshotWaitMs = reader.IsDBNull(14) ? 0L : Convert.ToInt64(reader.GetValue(14)),
        /* #13486: the waits of blocking_events that came from blocked process reports. */
        BlockingReportWaits = reader.IsDBNull(15) ? 0L : Convert.ToInt64(reader.GetValue(15)),
    };

    /// <summary>#4232: the banding half of the old ReadDailySummaryRow — stamps a raw parsed day with the
    /// per-range banding inputs. Called fresh for every row (cached or freshly read) on every range read, never
    /// itself cached, so a settings save or a purge horizon crossing mid-cache-lifetime still repaints
    /// correctly.</summary>
    private static DailySummaryRow ToDailySummaryRow(RawDailySummaryDay raw, DailyHealthThresholds banding, DateTime retentionHorizon, DailySummaryWatch? watch)
    {
        var row = new DailySummaryRow
        {
            SummaryDate = raw.Day,
            TotalWaitTimeSec = raw.TotalWaitTimeSec,
            TopWaitType = raw.TopWaitType,
            UniqueQueries = raw.UniqueQueries,
            DeadlockCount = raw.DeadlockCount,
            BlockingEvents = raw.BlockingEvents,
            PeakSnapshotWaitMs = raw.PeakSnapshotWaitMs,
            HighCpuEvents = raw.HighCpuEvents,
            CollectionErrors = raw.CollectionErrors,
            MemoryPressureEvents = raw.MemoryPressureEvents,
            MemoryCriticalEvents = raw.MemoryCriticalEvents,
            AlertCount = raw.AlertCount,
            MaxBlockDurationMs = raw.MaxBlockDurationMs,
            CollectionRuns = raw.CollectionRuns,
            SignalSourcesPresent = raw.SignalSourcesPresent,
            HasData = true,
            RetentionHorizon = retentionHorizon,
            Watch = watch?.CountedFrom(raw.BlockingReportWaits > 0, raw.BlockingEvents > raw.BlockingReportWaits),
        };
        /* Judged AFTER the counts are read, from the same three facts the MCP reader judges on: the day, its run
           count, its signal presence — against the horizon. ToSignals folds the state into HasData, so Classify
           bands a purged day NoData without knowing why. */
        row.DataState = DailySummaryRetention.WithWatch(
            DailySummaryRetention.StateFor(row.SummaryDate, row.CollectionRuns, row.SignalSourcesPresent, retentionHorizon), watch);
        row.HealthBand = DailyHealthBandCalculator.Classify(row.ToSignals(), banding);
        return row;
    }
}

/// <summary>
/// The Daily Summary grid row, structurally identical to Lite's <c>DailySummaryRow</c>. The composite
/// <see cref="HealthBand"/> is computed by the shared <see cref="DailyHealthBandCalculator"/>.
/// </summary>
public class DailySummaryRow
{
    public DateTime SummaryDate { get; set; }

    /// <summary>The clock the still-forming day's window clamps against (#3525 review). The viewer's
    /// calendar reads are always live, so the wall-clock default is the correct reference.</summary>
    public DateTime ReferenceUtc { get; set; } = DateTime.UtcNow;
    public decimal TotalWaitTimeSec { get; set; }
    public string TopWaitType { get; set; } = "";

    /// <summary>Distinct queries seen that day, or <c>null</c> when the rollup tier that answered the window
    /// never carried this server's day (#3653 A6) — "not materialized", which the day-detail panel renders as
    /// such rather than as 0. Lite's row keeps <c>long</c>: it has no rollup tier, so raw is always the
    /// source, and a day inside retention is measured by construction.</summary>
    public long? UniqueQueries { get; set; }
    public long DeadlockCount { get; set; }
    public long BlockingEvents { get; set; }

    /// <summary>#7028: the blocking band's snapshot arm in milliseconds, the largest total blocked wait of one DMV
    /// snapshot in the day after the Blocking Wait Time alert's persistence gate. <c>null</c> on a hand-built row,
    /// which carries no snapshot arm. <see cref="BlockingEvents"/>, the count of WAITS, is what the count arm bands.</summary>
    public long? PeakSnapshotWaitMs { get; set; }
    public long HighCpuEvents { get; set; }
    public long MemoryPressureEvents { get; set; }
    public long MemoryCriticalEvents { get; set; }
    public long CollectionErrors { get; set; }

    /// <summary>Collector runs of every status that day (#3539 A2) — the denominator the collection-error
    /// share bands on, read from the shared SQL's trailing <c>collection_runs</c> column.</summary>
    public long CollectionRuns { get; set; }
    public long AlertCount { get; set; }

    /// <summary>The day's peak/max block wait in ms (0 when no blocking, or blocking from a source without a
    /// wait time). Surfaced on the day-detail panel's blocking reason, and the blocking band's wait arm
    /// (#3539 A2).</summary>
    public long MaxBlockDurationMs { get; set; }

    /// <summary>True when the spine holds the day at all. Together with <see cref="DataState"/> this decides
    /// the band's HasData: a held day that is purged or past the horizon renders the calendar cell No-Data (grey)
    /// exactly as an absent day does (#3541 A9, #3653) — Lite's <c>DailySummaryRow</c> shape.</summary>
    public bool HasData { get; set; }

    /// <summary>Whether this row's counts are a measurement or the shape retention left behind (#3541 A9) —
    /// see <see cref="DailySummaryDataState"/>. Defaults to Collected so a row built without the reader (a
    /// hand-built test row) bands as it always did.</summary>
    public DailySummaryDataState DataState { get; set; } = DailySummaryDataState.Collected;

    /// <summary>The horizon <see cref="DataState"/> was judged against; null on a row nobody judged.</summary>
    public DateTime? RetentionHorizon { get; set; }

    /// <summary>How many of the seven per-signal sources hold at least one row for the day (#3541 A9) — the
    /// aggregate's trailing <c>signal_sources_present</c> column.</summary>
    public int SignalSourcesPresent { get; set; }

    /// <summary>What the blocking and deadlock collectors watched of the day (#13018), or null when nobody asked or the read failed.</summary>
    public DailySummaryWatch? Watch { get; set; }

    /// <summary>The composite health band that colors this day's calendar cell.</summary>
    public DailyHealthBand HealthBand { get; set; } = DailyHealthBand.NoData;

    /// <summary>Human label for the band ("Healthy" / "Warning" / "Critical" / "No Data"), shown in the day detail.</summary>
    public string OverallHealth => DailyHealthBandCalculator.Label(HealthBand);

    public string SummaryDateFormatted => SummaryDate.ToString("yyyy-MM-dd");
    public string TotalWaitFormatted => TotalWaitTimeSec < 1000
        ? $"{TotalWaitTimeSec:N1} s"
        : $"{TotalWaitTimeSec / 60:N1} min";

    /// <summary>Multi-line hover text summarizing the day's signals, for the calendar cell tooltip — with the
    /// retention state spoken (#3653): a purged cell says retention took the day, not "No data collected."</summary>
    public string SignalsTooltip => DailyHealthBandCalculator.Describe(ToSignals(), DataState, RetentionHorizon, SignalSourcesPresent, Watch);

    /// <summary>Projects this row's counts into the shared banding input.</summary>
    public DailyHealthSignals ToSignals() => new()
    {
        TooLittleWatched = Watch?.TooShortForVerdict == true,
        BlockingWatched = Watch?.BlockingWatched,
        DeadlocksWatched = Watch?.DeadlocksWatched,
        /* #3541 A9 / #3653: a purged or past-horizon day is a NoData day to the band, whatever the spine still
           holds for it — its COALESCEd zeros may be absences, and measured-zero-Healthy was the lie. Inside
           retention (Collected, NoRunRecord) a zero IS a measurement and the band stands. The same fold Lite's
           row and the MCP reader's row make. */
        HasData = HasData && DataState is not (DailySummaryDataState.Purged or DailySummaryDataState.PastHorizon),
        Deadlocks = DeadlockCount,
        CollectionErrors = CollectionErrors,
        CollectionRuns = CollectionRuns,
        HighCpuEvents = HighCpuEvents,
        BlockingEvents = BlockingEvents,
        PeakSnapshotWaitMs = PeakSnapshotWaitMs,
        /* #3539 A2: the blocking band's wait arm reads the longest block, so the peak rides in the signals. */
        PeakBlockWaitMs = MaxBlockDurationMs,
        MemoryPressureEvents = MemoryPressureEvents,
        MemoryCriticalEvents = MemoryCriticalEvents,
        AlertCount = AlertCount,
        /* #3525: a finished calendar day bands over its full 24 hours; the still-forming day clamps to
           its elapsed portion so an active storm is not diluted by hours that have not happened yet
           (review finding on #3525). The viewer's reads are live, so the wall clock is the reference. */
        Window = DailyHealthBandCalculator.CalendarDayWindow(SummaryDate, ReferenceUtc),
    };
}
