/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>The marker in <see cref="DailySummaryRangeSql"/> for <see cref="CpuStampsArePlatformUtcAsync"/>'s answer, a literal
    /// because the statement's parameters after $3 belong to the master scope.</summary>
    private const string CpuPlatformUtcMarker = "/*cpu-platform-utc*/";

    /// <summary>The marker in <see cref="DailySummaryRangeSql"/> that the <c>queries</c> CTE's source text replaces (#11500).</summary>
    private const string DailyQueriesSourceMarker = "/*daily_queries_source*/";

    /// <summary>
    /// The Performance Calendar / Daily Summary aggregate, one row per day over a half-open [fromDate, toDate) window. A day appears when ANY
    /// source had a collection, and days without one are absent, which the calendar renders as <see cref="DailyHealthBand.NoData"/>.
    /// <see cref="DailyHealthBandCalculator"/> computes the band, shared with the Darling viewer. <see cref="GetDailySummaryAsync"/>
    /// delegates here so the calendar cell and the drilled-in day agree.
    /// </summary>
    private static string DailySummaryRangeSql => @"
WITH wait_per_type AS (
    SELECT date_trunc('day', collection_time) AS d, rtrim(wait_type) AS wait_type, SUM(delta_wait_time_ms) AS ms
    FROM v_wait_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3 AND delta_wait_time_ms > 0
    GROUP BY 1, 2
),
waits AS (
    SELECT d, SUM(ms) / 1000.0 AS total_wait_sec, arg_max(wait_type, ms) AS top_wait_type
    FROM wait_per_type
    GROUP BY d
),
queries AS (
    /* #11500: DISTINCT (day, hash) first, then COUNT(query_hash), which skips a NULL hash as COUNT(DISTINCT query_hash) does. */
    SELECT d, COUNT(query_hash) AS c
    FROM (
        SELECT DISTINCT date_trunc('day', collection_time) AS d, query_hash
        FROM " + DailyQueriesSourceMarker + @"
        WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
          /* #8651: unique queries counts queries with credited executions in the window. A restart row (sample_interval_seconds = 0:
             a first sighting, an uncredited counter reset or a gap, stored beside a 0 delta) does not count its hash. A NULL interval
             (a row from before the column) passes. Darling's twin is the queries CTE in DailySummarySql. */
          AND sample_interval_seconds IS DISTINCT FROM 0
    )
    GROUP BY 1
),
deadlocks AS (
    SELECT date_trunc('day', deadlock_time) AS d, " + StoredEventCopies.DeadlockDistinctCount + @" AS c
    FROM v_deadlocks AS dl
    WHERE server_id = $1 AND deadlock_time >= $2 AND deadlock_time < $3
    GROUP BY 1
),
" + BlockingWaits.WaitsCteSql(
    BlockingWaits.SqlDialect.DuckDb, "bpr_waits",
    @"SELECT /*SCOPE:ev.*/ AS session_scope, blocked_spid, blocking_spid, event_time, wait_time_ms
    FROM " + StoredEventCopies.BlockedProcessReports("server_id = $1 AND event_time >= $2 AND event_time < $3/*scope*/") + @" AS ev", new[] { "session_scope" }, reportCount: true) + "," + BlockingWaits.WaitsCteSql(
    BlockingWaits.SqlDialect.DuckDb, "dmv_waits",
    @"SELECT /*SCOPE:*/ AS session_scope, blocked_spid, blocking_spid, event_time, collection_time, wait_time_ms
    FROM v_dmv_blocking_snapshots
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3/*scope*/", new[] { "session_scope" }, reportCount: true) + "," + BlockingWaits.HourlyChosenWaitsSql(
    "blk", "bpr_waits", "dmv_waits", "TIMESTAMP '2000-01-01'", partitionColumns: new[] { "session_scope" }, dmvTimeColumn: "collection_time",
    dialect: BlockingWaits.SqlDialect.DuckDb, reportCount: true) + $@",
bpr AS (
    /* #5644: counts WAITS, not report rows (BlockingWaits.WaitsCteSql, the definition the alert, the Overview tile
       and the analysis fact share), bucketed on the day of the wait's longest report. Each hour of a session_scope takes its report waits
       when it has any, else its DMV snapshot waits (BlockingWaits.HourlyChosenWaitsSql), as Darling's summary does. */
    SELECT date_trunc('day', event_time) AS d, COUNT(*) AS c, MAX(wait_time_ms) AS max_wait_ms,
           CAST(SUM(wait_reports) AS BIGINT) AS reports, COUNT(*) FILTER (WHERE from_xe) AS xe_c
    FROM blk
    GROUP BY 1
),
dmv AS (
    /* The days that hold snapshot waits, for signal_sources_present. */
    SELECT DISTINCT date_trunc('day', collection_time) AS d
    FROM dmv_waits
),
cpu AS (
    /* Total host CPU = SQL + other-process (NULL on Linux -> 0), matching the Overview headline. The 80 is
       ServerHealthThresholds.CpuWarningPercent, the card band's Warning bar, restated as a literal because
       this is a SQL string and pinned equal by both suites (#3539 A2). Deliberately NOT the alert engine's
       configurable CPU threshold: this statement re-counts at read time, so binding it to a knob would
       recolour every past day the moment the knob moved. The count feeds a bar that scales with the window
       (DailyHealthThresholds.HighCpuCriticalSamplesFor). */
    SELECT date_trunc('day', measured_utc) AS d,
           COUNT(*) FILTER (WHERE (sqlserver_cpu_utilization + COALESCE(other_process_cpu_utilization, 0)) >= 80) AS c
    FROM ({CpuSamplesSqlFor("($2 - INTERVAL 1 MICROSECOND)", "($3 - INTERVAL 1 MICROSECOND)", CpuPlatformUtcMarker)}) AS measured
    GROUP BY 1
),
coll AS (
    /* Any run (all statuses) marks the day as collected -> it appears even if every metric is quiet
       (a quiet monitored day is Healthy/green, not No-Data/grey). runs is also the denominator the error
       SHARE bands on (#3539 A2); errs alone used to make the day Critical on presence. */
    SELECT date_trunc('day', collection_time) AS d,
           COUNT(*) AS runs,
           COUNT(*) FILTER (WHERE status = 'ERROR') AS errs
    FROM v_collection_log
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   collector_name <> '{CollectionCycleSkip.CollectorName}'
    GROUP BY 1
),
mem AS (
    SELECT date_trunc('day', collection_time) AS d,
           /* #7691: one event is one (second, notification), however many memory nodes reported it. */
           COUNT(DISTINCT concat(CAST(date_trunc('second', sample_time) AS VARCHAR), '|', memory_notification)) FILTER (WHERE memory_indicators_process >= 2 OR memory_indicators_system >= 2) AS pressure,
           COUNT(DISTINCT concat(CAST(date_trunc('second', sample_time) AS VARCHAR), '|', memory_notification)) FILTER (WHERE memory_indicators_process >= 3) AS critical
    FROM v_memory_pressure_events
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    GROUP BY 1
),
alerts AS (
    /* Actionable alerts only: exclude dismissed rows and resolution/good-news notices, mirroring
       AlertMetricClassifier.IsResolution. The suffix list must match that method exactly — it is a
       hand-maintained SQL copy, so widening one without the other silently counts recoveries
       -- Collection Resumed, Agent Restarted, AG Sync Recovered -- as actionable alerts. */
    SELECT date_trunc('day', alert_time) AS d, COUNT(*) AS c
    FROM v_config_alert_log
    WHERE server_id = $1 AND alert_time >= $2 AND alert_time < $3
      AND dismissed = false
      /* #7086: a digest row paged nobody, so it is not actionable. That covers a fire an evaluator held back and Lite's
         analysis-single digest rows (#3712), which also carry notification_type 'digest'. */
      AND notification_type <> 'digest'
      AND metric_name NOT LIKE '%Cleared%'
      AND metric_name NOT LIKE '%Resolved%'
      AND metric_name NOT LIKE '%Restored%'
      AND metric_name NOT LIKE '%Resumed%'
      AND (metric_name NOT LIKE '%Restarted%' OR metric_name = 'Instance Restarted')
      AND metric_name NOT LIKE '%Recovered%'
      AND metric_name NOT LIKE '%Reconnected%'
    GROUP BY 1
),
day_spine AS (
    SELECT d FROM waits
    UNION SELECT d FROM queries
    UNION SELECT d FROM deadlocks
    UNION SELECT d FROM bpr
    UNION SELECT d FROM dmv
    UNION SELECT d FROM cpu
    UNION SELECT d FROM coll
    UNION SELECT d FROM mem
    UNION SELECT d FROM alerts
)
SELECT
    s.d AS day,
    COALESCE(w.total_wait_sec, 0) AS total_wait_sec,
    w.top_wait_type,
    COALESCE(q.c, 0) AS unique_queries,
    COALESCE(dl.c, 0) AS deadlock_count,
    COALESCE(b.c, 0) AS blocking_events,
    COALESCE(cp.c, 0) AS high_cpu_events,
    COALESCE(cl.errs, 0) AS collection_errors,
    COALESCE(m.pressure, 0) AS memory_pressure_events,
    COALESCE(m.critical, 0) AS memory_critical_events,
    COALESCE(al.c, 0) AS alert_count,
    /* Peak block wait (ms): the longest of the waits blocking_events counts, so the day-detail blocking reason
       ('N blocking events (peak block X)') reconciles with the count. 0 when the day has none. */
    COALESCE(b.max_wait_ms, 0) AS peak_block_wait_ms,
    /* Every collector run in the window (#3539 A2): the denominator that turns collection_errors into a
       share. Appended after peak_block_wait_ms so every existing ordinal read stays where it was. */
    COALESCE(cl.runs, 0) AS collection_runs,
    /* #3541 A9: how many of the seven per-signal sources hold at least one row for the day — the retention
       arm's PRESENCE fact, Darling's DailySummarySql column of the same name (its comment carries the
       reasoning). Lite's sources share one archive horizon, so the ghost is narrower here, but the reader
       judges the day the same way from the same fact. Appended LAST, after collection_runs. */
    (CASE WHEN w.d IS NULL THEN 0 ELSE 1 END)
      + (CASE WHEN q.d IS NULL THEN 0 ELSE 1 END)
      + (CASE WHEN dl.d IS NULL THEN 0 ELSE 1 END)
      + (CASE WHEN COALESCE(b.xe_c, 0) = 0 THEN 0 ELSE 1 END)
      + (CASE WHEN dm.d IS NULL THEN 0 ELSE 1 END)
      + (CASE WHEN cp.d IS NULL THEN 0 ELSE 1 END)
      + (CASE WHEN m.d IS NULL THEN 0 ELSE 1 END) AS signal_sources_present,
    /* #5644: the day's blocked-process REPORT rows (DMV snapshot rows in the hours the snapshots give), over the same
       waits as blocking_events, which counts WAITS. The health band's count tiers were measured in reports per
       server-hour, so the band reads this column; every displayed count stays blocking_events. */
    COALESCE(b.reports, 0) AS blocking_reports,
    /* #13486: how many of blocking_events came from blocked process reports. The rest came from the snapshots. */
    COALESCE(b.xe_c, 0) AS blocking_report_waits
FROM day_spine s
LEFT JOIN waits w ON w.d = s.d
LEFT JOIN queries q ON q.d = s.d
LEFT JOIN deadlocks dl ON dl.d = s.d
LEFT JOIN bpr b ON b.d = s.d
LEFT JOIN dmv dm ON dm.d = s.d
LEFT JOIN cpu cp ON cp.d = s.d
LEFT JOIN coll cl ON cl.d = s.d
LEFT JOIN mem m ON m.d = s.d
LEFT JOIN alerts al ON al.d = s.d
ORDER BY s.d";

    /// <summary>
    /// Returns one <see cref="DailySummaryRow"/> per collected day in the half-open [fromDate, toDate)
    /// window (dates normalized to their date component). Powers the Performance Calendar month grid. <paramref name="formatTime"/> writes the
    /// times of a partly watched day's sentence (null: UTC).
    /// </summary>
    public async Task<List<DailySummaryRow>> GetDailySummaryRangeAsync(int serverId, DateTime fromDate, DateTime toDate, DateTime? asOfUtc = null,
        Func<DateTime, string>? formatTime = null)
    {
        /* An Azure SQL Database master's separately monitored databases show on their own days; master's days
           count only its own events. A null or empty list leaves today's SQL untouched. */
        var separate = AnalysisService.ResolveSeparatelyMonitoredDatabases(serverId);
        var scoped = separate is { Count: > 0 };
        using var _q = TimeQuery("GetDailySummaryRangeAsync", "daily summary range aggregation");

        /* #3525 review: the still-forming day's window clamps against the read's own clock — the anchored
           MCP read hands its resolved window end so a backdated as_of never clamps against the process
           clock; the live calendar read leaves this null. */
        var referenceUtc = asOfUtc ?? DateTime.UtcNow;

        /* #3541 A9: the retention horizon, from the READER's wall clock and never the anchor — a purge is a
           wall-clock event and a backdated as_of cannot un-purge an archive; DailySummaryRetention.HorizonFor
           says why in full. Lite has ONE horizon for every source (RetentionService.ArchiveRetentionMonths),
           so a day past it is gone from every table together and cannot ghost the way Darling's per-signal
           horizons let a day do; the state is stamped all the same so the two SKUs publish one vocabulary
           and the same day is judged the same way on both. */
        var retentionHorizon = DailySummaryRetentionHorizon(ReaderUtcNow());

        var cpuPlatformUtc = await CpuStampsArePlatformUtcAsync(serverId) ? "TRUE" : "FALSE";

        var perDatabase = await SessionIdsPerDatabaseAsync(serverId);
        async Task<List<DailySummaryRow>> ReadAsync(string queriesSource)
        {
            using var connection = await OpenConnectionAsync();
            using var command = connection.CreateCommand();

            var sql = scoped
                ? DailySummaryRangeSql.Replace("/*scope*/", SeparatelyMonitoredScope.BprFilter(separate, 4))
                : DailySummaryRangeSql;
            command.CommandText = ApplySessionScope(sql, perDatabase).Replace(DailyQueriesSourceMarker, queriesSource, StringComparison.Ordinal)
                .Replace(CpuPlatformUtcMarker, cpuPlatformUtc, StringComparison.Ordinal);
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = fromDate.Date });
            command.Parameters.Add(new DuckDBParameter { Value = toDate.Date });
            SeparatelyMonitoredScope.AddParameters(command, separate);

            /* Deadlocks per day: one row per stored identity, minus those wholly inside the separately monitored
               databases (every process considered). They replace the SQL's per-day count before the band reads it. */
            Dictionary<DateTime, long>? scopedDeadlocks = scoped
                ? await SeparatelyMonitoredScope.CountDeadlocksByDayAsync(connection, serverId, fromDate.Date, toDate.Date, separate!, System.Threading.CancellationToken.None)
                : null;

            var results = new List<DailySummaryRow>();
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                results.Add(ReadDailySummaryRow(reader, referenceUtc, retentionHorizon, scopedDeadlocks));
            }

            return results;
        }

        /* #11500: the unique-queries count reads the hot table and only the archive files that can hold a row at or after the
           window start. The v_query_stats view binds the footer of every archive file on every read, which the window never
           prunes. The generation is sampled before the listing, so an archive move that lands between the listing and the read
           sends the read to the view. A listing that fails, or a read of the cut list that fails, reads the view too. */
        var generation = _duckDb.ArchiveViewGeneration;
        string? cutSource = null;
        try
        {
            cutSource = DailyQueriesSource(_duckDb.ArchiveFilesFrom("query_stats", fromDate.Date));
            if (DailyArchiveListedForTests is { } held)
            {
                await held();
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            AppLogger.Warn("DailySummary", $"Could not list the query_stats archive ({ex.GetType().Name}: {ex.Message}); reading the archive view instead");
        }

        if (cutSource is not null)
        {
            try
            {
                var cut = await ReadAsync(cutSource);
                if (_duckDb.ArchiveViewGeneration == generation)
                {
                    return await WithWatchAsync(cut);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                AppLogger.Warn("DailySummary", $"Could not read the cut query_stats archive ({ex.GetType().Name}: {ex.Message}); reading the archive view instead");
            }
        }

        return await WithWatchAsync(await ReadAsync("v_query_stats"));

        /* #13018: a zero counts only over what was watched, so the days inside the horizon are judged together and banded again. */
        async Task<List<DailySummaryRow>> WithWatchAsync(List<DailySummaryRow> rows)
        {
            var judged = rows.Where(r => r.DataState is DailySummaryDataState.Collected or DailySummaryDataState.NoRunRecord).ToList();
            var watches = await JudgeWatchedDaysAsync(serverId, judged.ConvertAll(r => r.SummaryDate.Date), referenceUtc, formatTime);
            foreach (var row in judged)
            {
                row.Watch = watches.GetValueOrDefault(row.SummaryDate.Date)?.CountedFrom(
                    row.BlockingReportWaits > 0, row.BlockingEvents > row.BlockingReportWaits);
                row.DataState = DailySummaryRetention.WithWatch(row.DataState, row.Watch);
                row.HealthBand = DailyHealthBandCalculator.Classify(row.ToSignals());
            }

            return rows;
        }
    }

    /// <summary>The text the Daily statement's <c>queries</c> CTE reads in place of <see cref="DailyQueriesSourceMarker"/> (#11500): the hot
    /// <c>query_stats</c> table and a <c>read_parquet</c> over <paramref name="files"/>, each projecting the four columns the CTE reads.
    /// With no files it is the hot table alone. File paths are quoted by <see cref="DuckDbInitializer.ParquetSourceSql"/>, the quoting the
    /// archive views use.</summary>
    internal static string DailyQueriesSource(IReadOnlyList<ArchiveFileStamp> files)
    {
        const string columns = "server_id, collection_time, query_hash, sample_interval_seconds";
        if (files.Count == 0)
        {
            return $"(SELECT {columns} FROM query_stats)";
        }

        var source = DuckDbInitializer.ParquetSourceSql(files.Select(f => f.Path).ToList());
        return $"(SELECT {columns} FROM query_stats UNION ALL BY NAME SELECT {columns} FROM read_parquet({source}, union_by_name=true))";
    }

    /// <summary>Test-only. Runs after the archive files are listed and before the read, so a test changes the archive view generation
    /// in that gap.</summary>
    internal Func<Task>? DailyArchiveListedForTests { get; set; }

    /// <summary>#12805: the horizon as of now, for the calendar's day detail.</summary>
    public DateTime GetDailySummaryHorizon() => DailySummaryRetentionHorizon(ReaderUtcNow());

    /// <summary>
    /// The oldest UTC day every daily-summary source still holds on Lite (#3541 A9): <see cref="RetentionService.OldestRetainedInstant"/>,
    /// the first month start at or after the archive retention's cutoff. Not the cutoff day itself: cleanup deletes an archive file whole once
    /// its month falls before the cutoff, so the days up to the next month start are gone too. The Overview freshness band reads the same
    /// instant (#3967). Month arithmetic, not <see cref="DailySummaryRetention.HorizonFor"/>'s day count, because Lite's horizon is declared in months.
    /// </summary>
    internal static DateTime DailySummaryRetentionHorizon(DateTime utcNow) =>
        RetentionService.OldestRetainedInstant(utcNow);

    /// <summary>Test-only. The clock behind this reader's own wall-clock reads: the retention horizon and the default
    /// summary date. Null reads <see cref="DateTime.UtcNow"/>. A test that seeds from one instant sets this to that
    /// instant, so a midnight between its seeding and the read cannot move the horizon or today's row by a day. Per
    /// instance, so a test's pin reaches only its own service while other classes read the same store in parallel.</summary>
    internal Func<DateTime>? ClockForTests { get; set; }

    private DateTime ReaderUtcNow() => ClockForTests?.Invoke() ?? DateTime.UtcNow;

    /// <summary>Gets the daily summary for one date (today if null) through the range query, so the day and range contracts share one aggregate.
    /// Returns a No-Data row when the day had no collection.</summary>
    public async Task<DailySummaryRow?> GetDailySummaryAsync(int serverId, DateTime? summaryDate = null)
    {
        var targetDate = summaryDate?.Date ?? ReaderUtcNow().Date;
        var rows = await GetDailySummaryRangeAsync(serverId, targetDate, targetDate.AddDays(1));
        if (rows.Count > 0)
        {
            return rows[0];
        }

        /* #3541 A9: a day the spine does not hold is not "collected" either — before the horizon it is purged
           like any other, inside it simply without a run record — so the single-day tool can say which. */
        var horizon = DailySummaryRetentionHorizon(ReaderUtcNow());
        return new DailySummaryRow
        {
            SummaryDate = targetDate,
            HasData = false,
            HealthBand = DailyHealthBand.NoData,
            DataState = DailySummaryRetention.StateFor(targetDate, 0, 0, horizon),
            RetentionHorizon = horizon,
        };
    }

    private static DailySummaryRow ReadDailySummaryRow(System.Data.Common.DbDataReader reader, DateTime referenceUtc, DateTime retentionHorizon, Dictionary<DateTime, long>? scopedDeadlocks = null)
    {
        var row = new DailySummaryRow
        {
            ReferenceUtc = referenceUtc,
            RetentionHorizon = retentionHorizon,
            SummaryDate = reader.IsDBNull(0) ? DateTime.MinValue : Convert.ToDateTime(reader.GetValue(0)),
            TotalWaitTimeSec = reader.IsDBNull(1) ? 0m : Convert.ToDecimal(reader.GetValue(1)),
            TopWaitType = reader.IsDBNull(2) ? "" : reader.GetString(2),
            UniqueQueries = reader.IsDBNull(3) ? 0L : Convert.ToInt64(reader.GetValue(3)),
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
            /* #3541 A9: the signal-presence count, after collection_runs. */
            SignalSourcesPresent = reader.IsDBNull(13) ? 0 : Convert.ToInt32(reader.GetValue(13)),
            /* #5644: the report count the band reads (blocking_events counts WAITS), after signal_sources_present. */
            BlockingReports = reader.IsDBNull(14) ? 0L : Convert.ToInt64(reader.GetValue(14)),
            BlockingReportWaits = reader.IsDBNull(15) ? 0L : Convert.ToInt64(reader.GetValue(15)),
            HasData = true,
        };
        if (scopedDeadlocks != null)
        {
            row.DeadlockCount = scopedDeadlocks.TryGetValue(row.SummaryDate.Date, out var own) ? own : 0L;
        }
        /* #3541 A9: judged from the day, its run count, its signal presence and the horizon; ToSignals folds
           a non-collected state into HasData = false so the shared band reads NoData rather than
           measured-zero-Healthy. */
        row.DataState = DailySummaryRetention.StateFor(row.SummaryDate, row.CollectionRuns, row.SignalSourcesPresent, retentionHorizon);
        row.HealthBand = DailyHealthBandCalculator.Classify(row.ToSignals());
        return row;
    }
}

public class DailySummaryRow
{
    public DateTime SummaryDate { get; set; }

    /// <summary>The clock the still-forming day's window clamps against (#3525 review): the anchored
    /// MCP range read hands its resolved window end so a backdated as_of clamps against its own "now";
    /// the live calendar read leaves the wall-clock default.</summary>
    public DateTime ReferenceUtc { get; set; } = DateTime.UtcNow;
    public decimal TotalWaitTimeSec { get; set; }
    public string TopWaitType { get; set; } = "";
    public long UniqueQueries { get; set; }
    public long DeadlockCount { get; set; }
    public long BlockingEvents { get; set; }

    /// <summary>The blocked-process report rows behind <see cref="BlockingEvents"/> (#5644). The band's count tiers were
    /// measured in reports, so <see cref="ToSignals"/> carries this for the band while every display keeps
    /// <see cref="BlockingEvents"/>, the count of WAITS. <c>null</c> on a hand-built row, which bands its
    /// <see cref="BlockingEvents"/>.</summary>
    public long? BlockingReports { get; set; }

    /// <summary>How many of <see cref="BlockingEvents"/> come from blocked process reports. The rest come from the DMV snapshots (#13486).</summary>
    public long BlockingReportWaits { get; set; }
    public long HighCpuEvents { get; set; }
    public long MemoryPressureEvents { get; set; }
    public long MemoryCriticalEvents { get; set; }
    public long CollectionErrors { get; set; }

    /// <summary>Collector runs of every status that day (#3539 A2) — the denominator the collection-error
    /// share bands on, read from the daily SQL's trailing <c>collection_runs</c> column.</summary>
    public long CollectionRuns { get; set; }
    public long AlertCount { get; set; }

    /// <summary>The day's peak/max block wait in ms (0 when no blocking, or blocking from a source without a
    /// wait time). Surfaced on the day-detail panel's blocking reason, and the blocking band's wait arm
    /// (#3539 A2).</summary>
    public long MaxBlockDurationMs { get; set; }

    /// <summary>True when the spine holds the day at all. Together with <see cref="DataState"/> this decides
    /// the band's HasData: a held day that is purged or past the horizon renders the calendar cell No-Data (grey)
    /// exactly as an absent day does (#3541 A9).</summary>
    public bool HasData { get; set; }

    /// <summary>Whether this row's counts are a measurement or the shape retention left behind (#3541 A9) —
    /// see <see cref="DailySummaryDataState"/>. Defaults to Collected so a row built without the reader
    /// (the tests' hand-built rows) bands as it always did.</summary>
    public DailySummaryDataState DataState { get; set; } = DailySummaryDataState.Collected;

    /// <summary>What was watched of the day (#13018). Null on a day nobody judged, or when that read failed.</summary>
    public DailySummaryWatch? Watch { get; set; }

    /// <summary>The horizon <see cref="DataState"/> was judged against; null on a row nobody judged.</summary>
    public DateTime? RetentionHorizon { get; set; }

    /// <summary>How many of the seven per-signal sources hold at least one row for the day (#3541 A9) — the
    /// aggregate's trailing <c>signal_sources_present</c> column, the fact that tells a purged shell from a
    /// day the purge has not reached.</summary>
    public int SignalSourcesPresent { get; set; }

    /// <summary>The composite health band that colors this day's calendar cell.</summary>
    public DailyHealthBand HealthBand { get; set; } = DailyHealthBand.NoData;

    /// <summary>Human label for the band ("Healthy" / "Warning" / "Critical" / "No Data"), shown in the day detail.</summary>
    public string OverallHealth => DailyHealthBandCalculator.Label(HealthBand);

    public string SummaryDateFormatted => SummaryDate.ToString("yyyy-MM-dd");
    public string TotalWaitFormatted => TotalWaitTimeSec < 1000
        ? $"{TotalWaitTimeSec:N1} s"
        : $"{TotalWaitTimeSec / 60:N1} min";

    /// <summary>Multi-line hover text summarizing the day's signals, for the calendar cell tooltip — with the
    /// retention state spoken (#3653, twinned with the Darling viewer): a purged cell says retention took the
    /// day, not "No data collected."</summary>
    public string SignalsTooltip => DailyHealthBandCalculator.Describe(ToSignals(), DataState, RetentionHorizon, SignalSourcesPresent, Watch);

    /// <summary>Projects this row's counts into the shared banding input.</summary>
    public DailyHealthSignals ToSignals() => new()
    {
        /* #3541 A9: a purged or past-horizon day is a NoData day to the band, whatever the spine still holds
           for it — its COALESCEd zeros may be absences, and measured-zero-Healthy was the lie. Inside retention
           a zero is a measurement of the watched part, and TooLittleWatched says when that is too short (#13018). */
        HasData = HasData && DataState is not (DailySummaryDataState.Purged or DailySummaryDataState.PastHorizon),
        TooLittleWatched = Watch?.TooShortForVerdict == true,
        BlockingWatched = Watch?.BlockingWatched,
        DeadlocksWatched = Watch?.DeadlocksWatched,
        Deadlocks = DeadlockCount,
        CollectionErrors = CollectionErrors,
        CollectionRuns = CollectionRuns,
        HighCpuEvents = HighCpuEvents,
        BlockingEvents = BlockingEvents,
        BlockingReports = BlockingReports,
        /* #3539 A2: the blocking band's wait arm reads the longest block, so the peak rides in the signals. */
        PeakBlockWaitMs = MaxBlockDurationMs,
        MemoryPressureEvents = MemoryPressureEvents,
        MemoryCriticalEvents = MemoryCriticalEvents,
        AlertCount = AlertCount,
        /* #3525: a finished calendar day bands over its full 24 hours; the still-forming day clamps to
           its elapsed portion so an active storm is not diluted by hours that have not happened yet
           (review finding on #3525). Anchored MCP reads hand their window end; the calendar is live. */
        Window = DailyHealthBandCalculator.CalendarDayWindow(SummaryDate, ReferenceUtc),
    };
}
