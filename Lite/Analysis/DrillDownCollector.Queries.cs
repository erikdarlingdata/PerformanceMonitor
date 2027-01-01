using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.PlanAnalysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitorLite.Analysis;

public partial class DrillDownCollector
{
    private async Task CollectQueriesAtSpike(AnalysisFinding finding, AnalysisContext context)
    {
        // Find the peak CPU time, then get queries active within 2 minutes of it
        /* #13645: the peak goes by the time a sample was measured, and a sample can be stamped shortly after its own collection_time. */
        var data = new LocalDataService(_duckDb) { LiveEngineEditionLookup = LiveEngineEditionLookup };
        var stampsArePlatformUtc = await data.CpuStampsArePlatformUtcAsync(context.ServerId);
        var sessionScope = await data.SessionScopeAsync(context.ServerId);
        var plan = await _duckDb.PlanArchiveReadAsync(context.CancellationToken, new ArchiveWindow("cpu_utilization_stats", "collection_time", context.TimeRangeStart.AddSeconds(-LocalDataService.CpuNewestSampleToleranceSeconds - 1)), new ArchiveWindow("query_snapshots", "collection_time", context.TimeRangeStart.AddMinutes(-2)));
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);

        // Step 1: Find when the spike occurred
        using var peakCmd = connection.CreateCommand();
        peakCmd.CommandText = $@"
SELECT measured_utc, sqlserver_cpu_utilization
FROM ({LocalDataService.CpuSamplesSqlFor("($2 - INTERVAL 1 MICROSECOND)", "$3", "$4")}) AS measured
ORDER BY sqlserver_cpu_utilization DESC
LIMIT 1";

        peakCmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        peakCmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
        peakCmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
        peakCmd.Parameters.Add(new DuckDBParameter { Value = stampsArePlatformUtc });

        DateTime? peakTime = null;
        int peakCpu = 0;
        peakCmd.CommandText = plan.Apply(peakCmd.CommandText);
        using (var peakReader = await peakCmd.ExecuteReaderAsync(context.CancellationToken))
        {
            if (await peakReader.ReadAsync(context.CancellationToken))
            {
                peakTime = peakReader.GetDateTime(0);
                peakCpu = peakReader.GetInt32(1);
            }
        }

        if (peakTime == null) return;

        // Step 2: Get queries active within 2 minutes of peak
        /* #7896: one entry per request. A request alive across several snapshots in the span is sampled once per snapshot with a
           climbing cumulative CPU, so the read keeps each request once, at its longest sample, before ranking and cutting to five.
           A request is (session_id, session_scope, request_id, request_no), where request_no counts the gaps wider than
           QueriesAtSpikeRequestKey.StartGapSeconds between the session's snapshots ordered by their computed start, collection_time
           minus total_elapsed_time_ms; that class says why neither (session_id, request_id) nor a start truncated to a bucket is
           the key. A NULL computed start (an older row) groups as one key per (session_id, request_id), and a NULL request_id
           partitions as one key. Darling's twin is PgDrillDownCollector.QueriesAtSpikeSql. */
        using var queryCmd = connection.CreateCommand();
        queryCmd.CommandText = $@"
SELECT collection_time, session_id, database_name, status,
       cpu_time_ms, total_elapsed_time_ms, logical_reads,
       wait_type, dop, parallel_worker_count,
       query_text
FROM (
    SELECT *,
           SUM(new_request) OVER (PARTITION BY session_id, session_scope, request_id, (request_start IS NULL)
                                  ORDER BY request_start, collection_time
                                  ROWS UNBOUNDED PRECEDING) AS request_no
    FROM (
        SELECT *,
               CASE WHEN request_start IS NULL THEN 0
                    WHEN request_start - LAG(request_start) OVER (PARTITION BY session_id, session_scope, request_id, (request_start IS NULL)
                                                                  ORDER BY request_start, collection_time)
                         <= INTERVAL '{QueriesAtSpikeRequestKey.StartGapSeconds} seconds' THEN 0
                    ELSE 1
               END AS new_request
        FROM (
            SELECT collection_time, session_id, database_name, status,
                   cpu_time_ms, total_elapsed_time_ms, logical_reads,
                   wait_type, dop, parallel_worker_count,
                   query_text, request_id, /*SCOPE:*/ AS session_scope,
                   collection_time - total_elapsed_time_ms * INTERVAL '1 millisecond' AS request_start
            FROM v_query_snapshots
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time <= $3
            AND   (query_text IS NULL OR {PerformanceMonitor.Common.WaitForText.Before}query_text{PerformanceMonitor.Common.WaitForText.After})
            AND   {PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorProgramNamePredicate}
        ) AS spanned
    ) AS marked
) AS keyed
QUALIFY ROW_NUMBER() OVER (PARTITION BY session_id, session_scope, request_id, request_no ORDER BY cpu_time_ms DESC, collection_time DESC) = 1
ORDER BY cpu_time_ms DESC
LIMIT 5";

        queryCmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        queryCmd.Parameters.Add(new DuckDBParameter { Value = peakTime.Value.AddMinutes(-2) });
        queryCmd.Parameters.Add(new DuckDBParameter { Value = peakTime.Value.AddMinutes(2) });

        var items = new List<object>();
        queryCmd.CommandText = plan.Apply(sessionScope(queryCmd.CommandText));
        using (var reader = await queryCmd.ExecuteReaderAsync(context.CancellationToken))
        {
            while (await reader.ReadAsync(context.CancellationToken))
            {
                items.Add(new
                {
                    time = reader.IsDBNull(0) ? "" : McpHelpers.FormatUtcInstant(reader.GetDateTime(0)),
                    session_id = reader.IsDBNull(1) ? 0 : reader.GetInt32(1),
                    database = reader.IsDBNull(2) ? "" : reader.GetString(2),
                    status = reader.IsDBNull(3) ? "" : reader.GetString(3),
                    cpu_time_ms = reader.IsDBNull(4) ? 0L : Convert.ToInt64(reader.GetValue(4)),
                    elapsed_time_ms = reader.IsDBNull(5) ? 0L : Convert.ToInt64(reader.GetValue(5)),
                    logical_reads = reader.IsDBNull(6) ? 0L : Convert.ToInt64(reader.GetValue(6)),
                    wait_type = reader.IsDBNull(7) ? "" : reader.GetString(7),
                    dop = reader.IsDBNull(8) ? 0 : reader.GetInt32(8),
                    parallel_workers = reader.IsDBNull(9) ? 0 : reader.GetInt32(9),
                    query_text = reader.IsDBNull(10) ? "" : McpHelpers.StatementPreview(reader.GetString(10), 500)
                });
            }
        }

        if (items.Count > 0)
        {
            finding.DrillDown!["spike_peak"] = new
            {
                time = McpHelpers.FormatUtcInstant(peakTime.Value),
                cpu_percent = peakCpu
            };
            finding.DrillDown!["queries_at_spike"] = items;
        }
    }

    private async Task CollectTopCpuQueries(AnalysisFinding finding, AnalysisContext context)
    {
        /* #11246: every row either read below keeps is after the window start, so the plan opens only the archive files that can hold one. */
        var plan = await _duckDb.PlanArchiveReadAsync(context.CancellationToken, new ArchiveWindow("query_stats", "collection_time", context.TimeRangeStart, PruneFiles: true));
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);

        /* #3648: max_dop is sys.dm_exec_query_stats.max_dop, a per-plan high-water mark since the plan entered the cache. It is the NEWEST
           row's reading (latest collection_time, then compile time, then CPU spent), the cross-plan maximum rides beside it as
           max_dop_any_plan with max_dop_any_plan_last_seen and plan_count, and a NULL stays null, never 0. dop_note is the shared sentence
           (PerformanceMonitor.Common.QueryDopProvenance).
           #11246: two reads, where Darling runs the one text PgDrillDownCollector.TopCpuQueriesSql. TopCpuSql.Figures ranks and cuts to five from
           the numeric columns, and TopCpuSql.TextAt reads the text at the five groups' newest times alone. Both apps print the greatest
           text at the group's newest collection_time (the rule the bad actor detail has had since #11735). */
        var rows = new List<object?[]>();
        using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = plan.Apply(TopCpuSql.Figures, context.TimeRangeStart);
            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
            StatementObserver?.Invoke("top_cpu_queries", cmd.CommandText);
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                var row = new object?[reader.FieldCount];
                for (var i = 0; i < row.Length; i++) row[i] = reader.IsDBNull(i) ? null : reader.GetValue(i);
                rows.Add(row);
            }
        }

        if (rows.Count == 0) return;

        var texts = new Dictionary<(string? Database, string? Hash, DateTime At), string>();
        using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = plan.Apply(
                TopCpuSql.TextAt(rows.Select(r => (string?)r[1]), rows.Select(r => Convert.ToDateTime(r[9]))), context.TimeRangeStart);
            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            StatementObserver?.Invoke("top_cpu_text", cmd.CommandText);
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                if (reader.IsDBNull(3)) continue;
                var key = (reader.IsDBNull(0) ? null : reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1), reader.GetDateTime(2));
                var text = reader.GetString(3);
                /* The greatest in code point order, as DuckDB's MAX compares bytes. */
                if (!texts.TryGetValue(key, out var best) || BadActorBatchSql.CompareCodePoints(text, best) > 0)
                    texts[key] = text;
            }
        }

        var items = new List<object>();
        foreach (var row in rows)
        {
            var maxDop = row[4] is null ? (int?)null : Convert.ToInt32(row[4]);
            var planCount = row[6] is null ? 0L : Convert.ToInt64(row[6]);
            var maxDopAnyPlan = row[7] is null ? (int?)null : Convert.ToInt32(row[7]);
            var maxDopAnyPlanLastSeen = row[8] is null ? (DateTime?)null : Convert.ToDateTime(row[8]);
            var database = (string?)row[0];
            var hash = (string?)row[1];
            items.Add(new
            {
                database = database ?? "",
                query_hash = hash ?? "",
                total_cpu_ms = row[2] is null ? 0.0 : Convert.ToDouble(row[2]) / 1000.0,
                execution_count = row[3] is null ? 0L : Convert.ToInt64(row[3]),
                /* #3648: newest plan's reading, null when unknown, never 0. History fields follow. */
                max_dop = maxDop,
                spills = row[5] is null ? 0L : Convert.ToInt64(row[5]),
                query_text = QueryHashIdentity.TextFor(hash, texts.TryGetValue((database, hash, Convert.ToDateTime(row[9])), out var queryText) ? McpHelpers.StatementPreview(queryText, 500) ?? "" : ""),
                plan_count = planCount,
                max_dop_any_plan = maxDopAnyPlan,
                max_dop_any_plan_last_seen = McpHelpers.FormatUtcInstant(maxDopAnyPlanLastSeen),
                dop_note = QueryDopProvenance.Note(maxDop, maxDopAnyPlan, maxDopAnyPlanLastSeen, planCount)
            });
        }

        if (items.Count > 0 && !finding.DrillDown!.ContainsKey("top_cpu_queries"))
            finding.DrillDown!["top_cpu_queries"] = items;
    }

    private async Task CollectTopSpillingQueries(AnalysisFinding finding, AnalysisContext context)
    {
        /* #11246: the one read below is bounded below by the window start, so the plan opens only the archive files that can hold a row at or after it. */
        var plan = await _duckDb.PlanArchiveReadAsync(context.CancellationToken, new ArchiveWindow("query_stats", "collection_time", context.TimeRangeStart, PruneFiles: true));
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);

        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
SELECT database_name, query_hash,
       SUM(delta_spills)::BIGINT AS total_spills,
       SUM(delta_execution_count)::BIGINT AS exec_count,
       MAX(query_text) AS query_text
FROM v_query_stats
WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3
AND   delta_spills > 0
GROUP BY database_name, query_hash
ORDER BY total_spills DESC
LIMIT 5";

        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });

        var items = new List<object>();
        cmd.CommandText = plan.Apply(cmd.CommandText, context.TimeRangeStart);
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            items.Add(new
            {
                database = reader.IsDBNull(0) ? "" : reader.GetString(0),
                query_hash = reader.IsDBNull(1) ? "" : reader.GetString(1),
                total_spills = reader.IsDBNull(2) ? 0L : Convert.ToInt64(reader.GetValue(2)),
                execution_count = reader.IsDBNull(3) ? 0L : Convert.ToInt64(reader.GetValue(3)),
                query_text = QueryHashIdentity.TextFor(reader.IsDBNull(1) ? null : reader.GetString(1), reader.IsDBNull(4) ? "" : McpHelpers.StatementPreview(reader.GetString(4), 500) ?? "")
            });
        }

        if (items.Count > 0)
            finding.DrillDown!["top_spilling_queries"] = items;
    }

    /// <summary>The most parameter-sensitive plans the drill-down lists. Applied after the exact creation-time test (#4821), not in SQL.</summary>
    private const int ParameterSensitiveQueryCap = 5;

    /// <summary>
    /// Top parameter-sensitive plans behind a PARAMETER_SENSITIVITY finding.
    /// Re-runs Detector A's detection (standard analysis window) for the top 5 offenders.
    /// </summary>
    private async Task CollectParameterSensitiveQueries(AnalysisFinding finding, AnalysisContext context)
    {
        /* #11246: every query_stats read of this plan is bounded below by the window start, so it opens only the archive files that can hold a row at or after it. */
        var plan = await _duckDb.PlanArchiveReadAsync(context.CancellationToken, new ArchiveWindow("query_stats", "collection_time", context.TimeRangeStart, PruneFiles: true));
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);

        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
WITH svr AS
(
    -- Detector A's creation_time de-skew, same shape and same reason: creation_time is the monitored
    -- server's local wall clock, the window bound is naive UTC, and 0 covers a server whose
    -- server_properties has not been collected yet. The CTE returns exactly one row, so nothing is lost.
    -- #4821: the offset is only the ROUGH first filter now; the zone (time_zone_id, from the same newest
    -- row) rides beside it and the exact test runs in C# with the offset in force when each plan was
    -- compiled (PlanCreationClock).
    SELECT
        COALESCE(p.utc_offset_minutes, 0) AS offset_minutes,
        p.time_zone_id
    FROM (SELECT 1) AS one
    LEFT JOIN
    (
        SELECT utc_offset_minutes, time_zone_id
        FROM v_server_properties
        WHERE server_id = $1
        AND   utc_offset_minutes IS NOT NULL
        ORDER BY collection_time DESC
        LIMIT 1
    ) AS p
      ON 1 = 1
),
latest AS
(
    -- #9195: each plan's newest row by one hash aggregate, not ROW_NUMBER() over the window (the same change as the fact read,
    -- DuckDbFactCollector.CollectParameterSensitivityFactsAsync). The window sorted every row of the analysis window, so its time
    -- and memory grew with the window. The newest row is the largest (collection_time, collection_id), the old ORDER BY
    -- collection_time DESC, collection_id DESC, and a NULL key groups with its own kind in both. Its fields ride in the struct.
    -- #5361: no text here. The text of the plans that print is read afterwards (ParameterSensitiveTextSql); a plan whose
    -- newest row has no text prints empty text, as before.
    SELECT
        g.database_name,
        g.query_hash,
        g.query_plan_hash,
        g.w.execution_count AS execution_count,
        g.w.creation_time AS creation_time,
        g.w.creation_time - svr.offset_minutes * INTERVAL '1' MINUTE AS creation_time_utc,
        svr.offset_minutes AS server_offset_minutes,
        svr.time_zone_id AS server_time_zone_id,
        g.w.min_worker_time AS min_worker_time,
        g.w.max_worker_time AS max_worker_time,
        g.w.min_grant_kb AS min_grant_kb,
        g.w.max_grant_kb AS max_grant_kb,
        g.w.min_spills AS min_spills,
        g.w.max_spills AS max_spills
    FROM
    (
        SELECT
            database_name,
            query_hash,
            query_plan_hash,
            max(
            {
                'collection_time': collection_time,
                'collection_id': collection_id,
                'execution_count': execution_count,
                'creation_time': creation_time,
                'min_worker_time': min_worker_time,
                'max_worker_time': max_worker_time,
                'min_grant_kb': min_grant_kb,
                'max_grant_kb': max_grant_kb,
                'min_spills': min_spills,
                'max_spills': max_spills
            }) AS w
        FROM v_query_stats
        WHERE server_id = $1
        AND   collection_time >= $2
        AND   collection_time <= $3
        AND   delta_execution_count > 0
        AND   " + QueryHashIdentity.KnownSql("query_hash") + @"
        GROUP BY database_name, query_hash, query_plan_hash
    ) AS g, svr
)
SELECT
    database_name,
    query_hash,
    query_plan_hash,
    execution_count,
    min_worker_time,
    max_worker_time,
    max_worker_time::DOUBLE PRECISION / NULLIF(min_worker_time, 0) AS worker_ratio,
    max_grant_kb::DOUBLE PRECISION / NULLIF(min_grant_kb, 0) AS grant_ratio,
    CASE WHEN max_spills > 0 AND min_spills = 0 THEN 1 ELSE 0 END AS spill_divergence,
    creation_time,
    server_offset_minutes,
    server_time_zone_id
FROM latest
WHERE 1 = 1
" + ParameterSensitivitySignature.PredicateSql("creation_time_utc <= $4") + @"
ORDER BY worker_ratio DESC";

        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
        /* $4: the first filter's bound, opened by an hour (#4821). The exact test is made below, per row. */
        cmd.Parameters.Add(new DuckDBParameter { Value = PlanCreationClock.RoughBound(context.TimeRangeStart) });

        var kept = new List<ParameterSensitivePlan>();
        /* Closed before the text read below: a connection runs one reader at a time. */
        cmd.CommandText = plan.Apply(cmd.CommandText, context.TimeRangeStart);
        using (var reader = await cmd.ExecuteReaderAsync(context.CancellationToken))
        {
            while (await reader.ReadAsync(context.CancellationToken))
            {
                /* The exact compiled-before-the-window test with the offset in force when the plan was compiled
                   (#4821); the five-row cap is applied after it, not in SQL. */
                if (reader.IsDBNull(9)
                    || !PlanCreationClock.CompiledBeforeWindow(
                        PlanCreationClock.ClockFrom(reader, 10, 11), reader.GetDateTime(9), context.TimeRangeStart))
                {
                    continue;
                }

                if (kept.Count >= ParameterSensitiveQueryCap)
                {
                    break;
                }

                kept.Add(new ParameterSensitivePlan(
                    Key: new PlanKey(
                        reader.IsDBNull(0) ? null : reader.GetString(0),
                        reader.IsDBNull(1) ? null : reader.GetString(1),
                        reader.IsDBNull(2) ? null : reader.GetString(2)),
                    ExecutionCount: reader.IsDBNull(3) ? 0L : Convert.ToInt64(reader.GetValue(3)),
                    MinWorkerTimeUs: reader.IsDBNull(4) ? 0L : Convert.ToInt64(reader.GetValue(4)),
                    MaxWorkerTimeUs: reader.IsDBNull(5) ? 0L : Convert.ToInt64(reader.GetValue(5)),
                    WorkerRatio: reader.IsDBNull(6) ? 0.0 : Convert.ToDouble(reader.GetValue(6)),
                    GrantRatio: reader.IsDBNull(7) ? 0.0 : Convert.ToDouble(reader.GetValue(7)),
                    SpillsOnSomeInputs: !reader.IsDBNull(8) && Convert.ToInt32(reader.GetValue(8)) == 1));
            }
        }

        if (kept.Count == 0)
            return;

        /* #5361: the whole text of the plans that print, not of every plan the read above ranked. One read; a plan whose
           newest row has no text, or whose row is gone by now, prints empty text, as a row with no text did. */
        var text = await ReadParameterSensitiveTextAsync(connection, kept.Select(p => p.Key).Distinct().ToList(), context, plan);

        finding.DrillDown!["parameter_sensitive_queries"] = kept.Select(p => (object)new
        {
            database = p.Key.Database ?? "",
            query_hash = p.Key.QueryHash ?? "",
            query_plan_hash = p.Key.QueryPlanHash ?? "",
            execution_count = p.ExecutionCount,
            min_worker_time_us = p.MinWorkerTimeUs,
            max_worker_time_us = p.MaxWorkerTimeUs,
            worker_ratio = p.WorkerRatio,
            grant_ratio = p.GrantRatio,
            spills_on_some_inputs = p.SpillsOnSomeInputs,
            query_text = text.TryGetValue(p.Key, out var queryText)
                ? McpHelpers.StatementPreview(queryText, 500)
                : ""
        }).ToList();
    }

    /// <summary>A parameter-sensitive plan the reader kept, before its text is read (#5361).</summary>
    private sealed record ParameterSensitivePlan(
        PlanKey Key,
        long ExecutionCount,
        long MinWorkerTimeUs,
        long MaxWorkerTimeUs,
        double WorkerRatio,
        double GrantRatio,
        bool SpillsOnSomeInputs);

    /// <summary>A plan's identity in <see cref="ParameterSensitiveTextSql"/>: the three raw column values, NULL kept
    /// as NULL (the printed fields map it to empty text), compared ordinally.</summary>
    private readonly record struct PlanKey(string? Database, string? QueryHash, string? QueryPlanHash);

    /// <summary>
    /// The whole text of the parameter-sensitive plans the reader keeps (#5361): each plan's newest row of the window with
    /// <c>delta_execution_count &gt; 0</c> (the ranking read's <c>rn = 1</c>, ties to the larger collection_id).
    /// <c>$1</c> to <c>$3</c> are the server and the window. The plans follow from <c>$4</c>, three to a plan, and a NULL part matches a NULL part
    /// (as the ranking's <c>PARTITION BY</c> groups it). <c>{KEYS}</c> is replaced with that plan list.
    /// </summary>
    private const string ParameterSensitiveTextSql = @"
SELECT database_name, query_hash, query_plan_hash, query_text
FROM v_query_stats
WHERE server_id = $1
AND   collection_time >= $2
AND   collection_time <= $3
AND   delta_execution_count > 0
AND   ({KEYS})
QUALIFY ROW_NUMBER() OVER
(
    PARTITION BY database_name, query_hash, query_plan_hash
    ORDER BY collection_time DESC, collection_id DESC
) = 1";

    private async Task<Dictionary<PlanKey, string>> ReadParameterSensitiveTextAsync(
        DuckDBConnection connection, IReadOnlyList<PlanKey> plans, AnalysisContext context, ArchiveReadPlan archivePlan)
    {
        using var cmd = connection.CreateCommand();
        var keys = new List<string>();
        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
        var next = 4;
        foreach (var plan in plans)
        {
            keys.Add($"(database_name IS NOT DISTINCT FROM ${next} AND query_hash IS NOT DISTINCT FROM ${next + 1} "
                + $"AND query_plan_hash IS NOT DISTINCT FROM ${next + 2})");
            next += 3;
            cmd.Parameters.Add(new DuckDBParameter { Value = (object?)plan.Database ?? DBNull.Value });
            cmd.Parameters.Add(new DuckDBParameter { Value = (object?)plan.QueryHash ?? DBNull.Value });
            cmd.Parameters.Add(new DuckDBParameter { Value = (object?)plan.QueryPlanHash ?? DBNull.Value });
        }

        cmd.CommandText = archivePlan.Apply(ParameterSensitiveTextSql.Replace("{KEYS}", string.Join(" OR ", keys)), context.TimeRangeStart);

        var text = new Dictionary<PlanKey, string>();
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            if (!reader.IsDBNull(3))
            {
                text[new PlanKey(
                    reader.IsDBNull(0) ? null : reader.GetString(0),
                    reader.IsDBNull(1) ? null : reader.GetString(1),
                    reader.IsDBNull(2) ? null : reader.GetString(2))] = reader.GetString(3);
            }
        }

        return text;
    }

    /// <summary>
    /// Top regressed queries behind a PLAN_REGRESSION finding. Re-runs Detector B for the top 5 offenders over the same 14-day
    /// last_execution_time window as the detector, not the standard window, so the days-old best-plan baseline is present.
    /// It runs over the queries the fact reported this pass (<see cref="AnalysisContext.PlanRegressionOffenders"/>, #3902),
    /// and over every query only when the fact did not run.
    /// </summary>
    private async Task CollectRegressedQueries(AnalysisFinding finding, AnalysisContext context)
    {
        /* #11246: the fact pass hands over the window it scored and the rows it kept, so the reply shows the rows the fact scored and the
           Query Store is not read a second time. A pass with none to hand over (the family was left out at its deadline, the read faulted,
           or the fact kept nothing) reads below, over the fact's window when it resolved one, else the context's own as before. */
        var handover = PlanRegressionHandover.For(context);
        if (handover?.Kept is { Count: > 0 } kept)
        {
            var handed = await RegressedQueriesFromFactAsync(kept, context);
            if (handed.Count > 0) finding.DrillDown!["regressed_queries"] = handed;
            return;
        }

        var window = handover?.Window;
        var plan = await _duckDb.PlanArchiveReadAsync(context.CancellationToken, new ArchiveWindow("query_stats", "collection_time", context.TimeRangeStart), new ArchiveWindow("query_store_stats", "last_execution_time", (window ?? DuckDbFactCollector.PlanRegressionCostWindow.Exact(context)).ScanStart));

        /* #9353: read the databases in batches, each under its own hold of the read lock, as the PLAN_REGRESSION fact's cost read is (the same
           helper). Each batch's top five include its rows of the whole read's top five, so the five best of them in the statement's order
           are the whole read's five. A fact that named its offenders leaves the databases they are not in unread. */
        var offenders = context.PlanRegressionOffenders is { Count: > 0 } reported ? reported : null;
        var (rows, _) = await DuckDbFactCollector.ReadPlanRegressionByDatabaseAsync(
            _duckDb, context, plan,
            (connection, databases) => ReadRegressedQueriesAsync(connection, context, plan, databases, window, StatementObserver),
            AfterRegressedQueriesDatabaseReadForTests,
            offenders?.Select(o => o.DatabaseName).ToHashSet(StringComparer.Ordinal),
            RegressedQueriesHoldTargetForTests);

        var items = DuckDbFactCollector.InRankOrder(rows, r => r.Key).Take(RegressedQueriesLimit).Select(r => r.Item).ToList();

        if (items.Count > 0)
            finding.DrillDown!["regressed_queries"] = items;
    }

    /// <summary>The most regressed queries the drill-down lists.</summary>
    internal const int RegressedQueriesLimit = 5;

    /// <summary>
    /// A test seam: runs before each database's read after the first, with the store's read lock let go (#9353). Null in production.
    /// </summary>
    internal Action? AfterRegressedQueriesDatabaseReadForTests { get; set; }

    /// <summary>A test seam: the longest hold a batch of databases aims for (#9353), so a test can make every database a batch of its own (zero). Null in production.</summary>
    internal TimeSpan? RegressedQueriesHoldTargetForTests { get; set; }

    /// <summary>A drill-down row, and the key the statement ranks it by.</summary>
    internal readonly record struct RegressedQueryRow(object Item, DuckDbFactCollector.PlanRegressionRankKey Key);

    /// <summary>
    /// #10260: the best plan's force target: <c>plan_pick</c>'s plan_id for the best hash when no other hash holds it, else 0 (not forceable)
    /// with why (<c>plan_id_reused</c>, or <c>plan_id_unconfirmed</c> when the read has no group for the hash).
    /// Darling's drill-down gives the same target (<c>PgDrillDownCollector.RegressedQueriesBestPlanIdSql</c>).
    /// </summary>
    internal const string BestPlanIdSql = "COALESCE(pk.plan_id, 0)";

    internal const string BestPlanForceableSql = "(pk.plan_id IS NOT NULL)";

    internal const string BestPlanWithheldSql = "CASE WHEN pk.plan_id IS NULL THEN CASE WHEN pk.hash_groups > 0 THEN 'plan_id_reused' ELSE 'plan_id_unconfirmed' END END";

    internal const string BestPlanJoin = @"LEFT JOIN plan_pick AS pk
  ON  pk.database_name = t.database_name
  AND pk.query_id = t.query_id
  AND pk.query_hash IS NOT DISTINCT FROM t.query_hash
  AND pk.replica_role IS NOT DISTINCT FROM t.replica_role
  AND pk.query_plan_hash = t.best_plan_hash";

    /// <summary>
    /// #11246: the regressed-queries statement's first two steps, shared with the narrow parameter-sensitivity read: the server's clock
    /// (<c>svr</c>) and the (database, query_hash) set carrying the PARAMETER_SENSITIVITY firing signature (<c>psp_signature</c>).
    /// $1 is the server, $3 and $4 the standard window, $7 the rough compiled-before bound, <c>/*DB*/</c> the database scope.
    /// </summary>
    internal static readonly string PspSignatureCtesSql = @"
WITH svr AS
(
    -- Detector A's creation_time de-skew, same shape and same reason: creation_time is the monitored
    -- server's local wall clock, the window bound is naive UTC, and 0 covers a server whose
    -- server_properties has not been collected yet. The CTE returns exactly one row, so nothing is lost.
    -- #4821: the offset is only the ROUGH first filter now; the zone (time_zone_id, from the same newest
    -- row) rides beside it and the exact test runs in C# with the offset in force when each plan was
    -- compiled (PlanCreationClock).
    SELECT
        COALESCE(p.utc_offset_minutes, 0) AS offset_minutes,
        p.time_zone_id
    FROM (SELECT 1) AS one
    LEFT JOIN
    (
        SELECT utc_offset_minutes, time_zone_id
        FROM v_server_properties
        WHERE server_id = $1
        AND   utc_offset_minutes IS NOT NULL
        ORDER BY collection_time DESC
        LIMIT 1
    ) AS p
      ON 1 = 1
),
psp_signature AS
(
    -- #2138 gap 3: the PARAMETER_SENSITIVITY detector's EXACT firing signature (same floors, same
    -- ratio, same analysis window) reduced to the (database, query_hash) set it would report. Using
    -- the detector's own thresholds is what keeps the flag honest: a query flagged here IS one the
    -- detector counts when it fires, never a looser lookalike. Grant/spill divergence stay metadata
    -- on the PSP side — they do not fire the detector alone, so they do not fire this flag alone.
    -- #4821: the earliest creation_time per (database, query_hash) rides out so C# can make the exact
    -- compiled-before-the-window test; the creation_time_utc filter below is only the rough first pass.
    SELECT
        database_name,
        query_hash,
        MIN(creation_time) AS creation_time
    FROM
    (
        -- #9195: each plan's newest row by one hash aggregate, not ROW_NUMBER() over the window: the same read as the
        -- latest CTE of CollectParameterSensitivity (and the fact read), so a tie on (collection_time, collection_id) picks
        -- the same row in all three. The newest row is the largest (collection_time, collection_id), the old ORDER BY
        -- collection_time DESC, collection_id DESC. Its fields ride in the struct.
        SELECT
            g.database_name,
            g.query_hash,
            g.query_plan_hash,
            g.w.execution_count AS execution_count,
            g.w.creation_time AS creation_time,
            g.w.creation_time - svr.offset_minutes * INTERVAL '1' MINUTE AS creation_time_utc,
            g.w.min_worker_time AS min_worker_time,
            g.w.max_worker_time AS max_worker_time
        FROM
        (
            SELECT
                database_name,
                query_hash,
                query_plan_hash,
                max(
                {
                    'collection_time': collection_time,
                    'collection_id': collection_id,
                    'execution_count': execution_count,
                    'creation_time': creation_time,
                    'min_worker_time': min_worker_time,
                    'max_worker_time': max_worker_time
                }) AS w
            FROM v_query_stats
            WHERE server_id = $1
            AND   collection_time >= $3
            AND   collection_time <= $4
            AND   delta_execution_count > 0
            AND   " + QueryHashIdentity.KnownSql("query_hash") + @"
            /*DB*/
            GROUP BY database_name, query_hash, query_plan_hash
        ) AS g, svr
    ) AS latest_cache
    WHERE 1 = 1
" + ParameterSensitivitySignature.PredicateSql("creation_time_utc <= $7", "    ") + @"
    GROUP BY database_name, query_hash
),
";

    /// <summary>
    /// Runs the regressed-queries statement on the caller's open connection, which holds the store's read lock: for one
    /// <paramref name="database"/>, or for all of them when it is null (#9353).
    /// </summary>
    internal static async Task<List<RegressedQueryRow>> ReadRegressedQueriesAsync(
        DuckDBConnection connection, AnalysisContext context, ArchiveReadPlan plan, IReadOnlyList<string>? databases,
        DuckDbFactCollector.PlanRegressionCostWindow? window = null, Action<string, string>? observer = null)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = PspSignatureCtesSql + @"
deduped AS
(
    -- #1850: replica_role is part of the interval's identity, not a passenger.
    -- sys.query_store_runtime_stats is keyed by (plan_id, interval, execution_type, replica_group), and
    -- on a SQL Server 2022+ AG with Query Store for secondary replicas enabled the primary holds ONE
    -- shared Query Store carrying every replica's rows. Two rows differing only in replica_role are
    -- distinct legitimate work, so a partition without it does not de-duplicate — it DISCARDS one
    -- replica's row at the rn = 1 filter. That is an under-count, which is strictly worse than the
    -- double-count this CTE exists to fix: a double-count is visible in the number, a dropped row is
    -- silent. Same reasoning, same key as the read side (#1845). It is carried through the grouping and
    -- out into the drill-down row below, so the operator sees WHICH replica regressed.
    -- execution_type_desc is correctly absent: the WHERE pins it to 'Regular', so it is constant here.
    SELECT
        database_name,
        query_id,
        plan_id,
        replica_role,
        query_plan_hash,
        query_hash,
        execution_count,
        avg_cpu_time_us,
        avg_duration_us,
        last_execution_time,
        query_text,
        ROW_NUMBER() OVER
        (
            PARTITION BY database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time
            ORDER BY collection_time DESC, execution_count DESC, collection_id DESC
        ) AS rn
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   execution_type_desc = 'Regular'
    AND   last_execution_time >= $2
    -- $10 is the cost window's end: the rows collected by then, the same slice the PLAN_REGRESSION fact reads (#11246: the window the fact resolved, not the standard window's end $4).
    AND   collection_time <= $10
    -- #3902: the PLAN_REGRESSION fact's offenders when the fact ran this pass ($5/$6, from
    -- AnalysisContext.PlanRegressionOffenders), otherwise every query ($5 NULL). The top five this read
    -- returns are the head of the ranking the fact has already computed -- the same detection over the same
    -- window -- so deduplicating the server's whole slice again to find them was the pass's most expensive
    -- read run twice. The two reads fold plans the same way (plan_agg, then plan_dedup), pick each query's latest and best
    -- plan the same way (a tie between two hash groups breaks on the hash), and rank the same way (the CPU the regression lost, then the factor:
    -- PlanRegressionRanking, #7417), so this read's top five are among the fact's twenty. The lists are matched independently, which
    -- admits every pairing of the listed databases and query ids: a superset of the offenders, never a
    -- subset.
    AND   ($5::VARCHAR[] IS NULL
           OR (list_contains($5::VARCHAR[], database_name) AND list_contains($6::BIGINT[], query_id)))
    /*SEC*/
    /*DB*/
),
plan_agg AS
(
    -- Per-exec cost per plan_id and plan hash, per replica. Keeping replica_role in the grain all the way down is what
    -- makes the wider dedup key an improvement rather than a blend: were it dropped here, both replicas'
    -- rows would survive the dedup and then be summed into one number, and primary and secondary
    -- workload would be indistinguishable in the output.
    -- The hash is in the grain, as in the PLAN_REGRESSION fact (#10260): a plan_id can carry two hashes (Query Store renumbers its ids after a
    -- clear, a restore or a database recreate), and each hash is its own plan, costed on its own rows. plan_dedup sums the rows that share a hash.
    -- #10262: the statement's query_hash separates the statements of a renumbered query_id, as in the fact.
    -- #11408: it is not in this grain: one plan key (database, query_id, plan_id, replica, plan hash) is one row, and its hash is the one its rows
    -- carry, NULL when they carry two or more or a NULL one (a statement whose hash moves). `moving` below reads those NULLs.
    -- lookup_hash is the newest non-NULL hash of the key by last run, then the hash: the one the parameter-sensitivity lookup reads.
    SELECT
        database_name,
        query_id,
        CASE WHEN COUNT(query_hash) = COUNT(*) AND MIN(query_hash) = MAX(query_hash) THEN MIN(query_hash) END AS query_hash,
        arg_max(query_hash, (COALESCE(last_execution_time, '-infinity'), query_hash)) FILTER (WHERE query_hash IS NOT NULL) AS lookup_hash,
        plan_id,
        replica_role,
        query_plan_hash,
        any_value(query_text) AS query_text,
        SUM(execution_count) AS execs,
        SUM(avg_cpu_time_us * execution_count)::DOUBLE PRECISION / NULLIF(SUM(execution_count), 0) AS cpu_per_exec,
        SUM(avg_duration_us * execution_count)::DOUBLE PRECISION / NULLIF(SUM(execution_count), 0) AS dur_per_exec,
        MAX(last_execution_time) AS last_exec
    FROM deduped
    WHERE rn = 1
    GROUP BY database_name, query_id, plan_id, replica_role, query_plan_hash
),
moving AS
(
    -- #11408: the queries whose statement hash moves, as the fact's `moving` reads them: a plan key whose rows carry two or more hashes, or a NULL
    -- one, is one statement under a moving hash, and the query is compared as one by (database, query_id, replica). A renumbered query_id holds
    -- two statements that share no plan key, so each stays its own query (#10262).
    SELECT DISTINCT
        database_name AS mv_database_name,
        query_id AS mv_query_id,
        replica_role AS mv_replica_role
    FROM plan_agg
    WHERE query_hash IS NULL
    AND   query_plan_hash IS NOT NULL
),
plan_dedup AS
(
    -- MAX(plan_id) carries the most recently observed plan_id in the hash partition
    -- forward — newer plans are less likely evicted by Query Store retention.
    -- Functionally any plan_id sharing the hash forces the same execution shape.
    SELECT
        a.database_name,
        a.query_id,
        a.replica_role,
        a.query_plan_hash,
        MAX(a.plan_id) AS plan_id,
        CASE WHEN m.mv_query_id IS NULL THEN a.query_hash END AS query_hash,
        arg_max(a.lookup_hash, (COALESCE(a.last_exec, '-infinity'), a.lookup_hash)) FILTER (WHERE a.lookup_hash IS NOT NULL) AS lookup_hash,
        any_value(a.query_text) AS query_text,
        SUM(a.execs) AS execs,
        SUM(a.cpu_per_exec * a.execs) / NULLIF(SUM(a.execs), 0) AS cpu_per_exec,
        SUM(a.dur_per_exec * a.execs) / NULLIF(SUM(a.execs), 0) AS dur_per_exec,
        MAX(a.last_exec) AS last_exec
    FROM plan_agg AS a
    LEFT JOIN moving AS m
      ON  m.mv_database_name = a.database_name
      AND m.mv_query_id = a.query_id
      AND m.mv_replica_role IS NOT DISTINCT FROM a.replica_role
    -- A group with no hash is not a plan (#10260, as in Darling's reads): it takes no rank and makes no pair.
    WHERE a.query_plan_hash IS NOT NULL
    GROUP BY a.database_name, a.query_id, CASE WHEN m.mv_query_id IS NULL THEN a.query_hash END, a.replica_role, a.query_plan_hash
    HAVING SUM(a.execs) >= 25
),
ranked AS
(
    -- Rank WITHIN a replica: a regression means this replica's current plan is worse than the best plan
    -- this replica has run, never a cross-replica comparison of two different workloads. Within one statement too (#10262):
    -- the plans of two statements that share a renumbered query_id are ranked apart. A tie breaks on the
    -- hash as in the PLAN_REGRESSION fact (DuckDbFactCollector.PlanRegressionCost.cs), so the card names the fact's plans.
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY database_name, query_id, query_hash, replica_role ORDER BY last_exec DESC, query_plan_hash DESC) AS recency,
        ROW_NUMBER() OVER (PARTITION BY database_name, query_id, query_hash, replica_role ORDER BY cpu_per_exec ASC, query_plan_hash) AS cheapness
    FROM plan_dedup
),
compared AS
(
    -- IS NOT DISTINCT FROM, never =: replica_role is NULL on every standalone server, every non-AG
    -- server and everything below SQL Server 2022, and NULL = NULL is UNKNOWN — an equi-join here would
    -- match nothing and silently empty this drill-down for the overwhelming majority of installs. The
    -- NULL-safe operator groups those rows the same way the PARTITION BYs above do.
    SELECT
        l.database_name,
        l.query_id,
        l.query_hash,
        l.lookup_hash,
        l.query_plan_hash AS latest_plan_hash,
        l.cpu_per_exec AS latest_cpu,
        l.dur_per_exec AS latest_dur,
        b.query_plan_hash AS best_plan_hash,
        -- The best hash group's plan_id as the dedup carries it; the force target's own id is picked below, for the five rows only.
        b.plan_id AS dedup_best_plan_id,
        b.cpu_per_exec AS best_cpu,
        b.dur_per_exec AS best_dur,
        -- #3953 parity with Darling: when the best plan last ran, which the shared force-plan remediation and
        -- advice read. Lite already reads a true 14-day window, so its best plans could always be this old.
        b.last_exec AS best_plan_last_seen,
        l.last_exec AS latest_last_exec,
        l.query_text,
        -- #2138: the SAME CPU-primary scoring as the PLAN_REGRESSION fact (DuckDbFactCollector.QueryPerf.cs,
        -- where the rationale lives). The drill-down must agree with the fact that displays it: under the
        -- old GREATEST a duration-only regression could appear here that the fact never counted.
        CASE
            WHEN l.cpu_per_exec / NULLIF(b.cpu_per_exec, 0) >= 2
                THEN l.cpu_per_exec / NULLIF(b.cpu_per_exec, 0)
            WHEN l.dur_per_exec / NULLIF(b.dur_per_exec, 0) >= 4
             AND l.cpu_per_exec / NULLIF(b.cpu_per_exec, 0) >= 1.25
                THEN l.dur_per_exec / NULLIF(b.dur_per_exec, 0) / 2
        END AS regression_factor,
        l.replica_role,
        l.execs * l.cpu_per_exec AS latest_total_cpu_us,
        -- #7417: the CPU the regression lost, the PLAN_REGRESSION fact's ranking key (PlanRegressionRanking). The force
        -- statement is built from the rows of this read in order, so it must rank them the way the fact does.
        " + PerformanceMonitor.Analysis.PlanRegressionRanking.LostCpuExpressionSql + @" AS lost_cpu_us,
        -- #2138 gap 3: does this regressed query ALSO carry the parameter-sensitivity signature in the
        -- plan cache? Keyed on (database, query_hash) — the hash bridges Query Store and the cache.
        -- Steers the force-plan remediation's caution text; the future bot never auto-forces on true.
        (
            SELECT MIN(p.creation_time)
            FROM psp_signature AS p
            WHERE p.database_name = l.database_name
            -- #11408: the lookup hash, not the one the compare keys by: a moving query has a NULL one there and keeps its flag.
            AND   p.query_hash = l.lookup_hash
        ) AS psp_creation_time
    FROM ranked AS l
    JOIN ranked AS b
      ON  b.database_name = l.database_name
      AND b.query_id = l.query_id
      -- #10262: one statement's plans only. NULL-safe, as replica_role is, so a NULL query_hash pairs with itself.
      AND b.query_hash IS NOT DISTINCT FROM l.query_hash
      AND b.replica_role IS NOT DISTINCT FROM l.replica_role
      AND b.cheapness = 1
    WHERE l.recency = 1
    AND   l.query_plan_hash <> b.query_plan_hash
),
top_rows AS
(
    SELECT
        compared.*,
        svr.offset_minutes AS server_offset_minutes,
        svr.time_zone_id AS server_time_zone_id
    FROM compared
    CROSS JOIN svr
    WHERE regression_factor >= 2
    AND   latest_total_cpu_us >= 10000000
    -- #7417: the fact's lost-CPU floor on the CPU path, and its order. The first row is the fact's lead offender.
    AND   " + PerformanceMonitor.Analysis.PlanRegressionRanking.LostCpuFloorSql + @"
    -- #14459: a query whose latest plan stopped running is not a regression to act on.
    AND   " + PerformanceMonitor.Analysis.PlanRegressionRanking.LatestStillRunsSql("$2::TIMESTAMP", DuckDbFactCollector.PlanRegressionWindowDays) + @"
    -- #10262: the fact's statements only ($8/$9, PlanRegressionOffender.StatementFilter's two key lists), before the LIMIT. A row of a
    -- query every offender of names a known statement is kept only when its own statement is one of them, so a statement the input
    -- check left out never reaches the list or a force. A NULL-hash row of such a query is dropped too: the fact named no NULL-hash
    -- statement of it, so the input check judged it by its hashed statements only (its NULL-hash statement ranked below the fact's cut).
    -- Every row of a query not in $8 (one of its offenders has a NULL hash) is kept as before. The input check judged such a query
    -- whole only over its candidates inside the cost read's cut of 50: a statement of it that ranked below the cut was not judged.
    AND   ($8::VARCHAR[] IS NULL
           OR NOT list_contains($8::VARCHAR[], database_name || chr(1) || CAST(query_id AS VARCHAR))
           OR (query_hash IS NOT NULL
               AND list_contains($9::VARCHAR[], database_name || chr(1) || CAST(query_id AS VARCHAR) || chr(1) || query_hash)))
    -- #6548: SQL Server own housekeeping statements are not application code; left out before the LIMIT, as the PLAN_REGRESSION fact does.
    AND   NOT regexp_matches(lower(COALESCE(query_text, '')), '" + PerformanceMonitor.Common.InternalStatements.LowerTextPattern + @"')
    -- #9353: then the row's own key (one row per database, query, statement and replica), so ties come out in the same order every time and
    -- in the order a read that took the databases one at a time puts them in.
    ORDER BY " + PerformanceMonitor.Analysis.PlanRegressionRanking.OrderBySql + @", database_name, query_id, query_hash NULLS LAST, replica_role
    LIMIT 5
),
plan_pick AS
(
    -- #10260: the plan_id a force names for each hash group, chosen from this read's own rows (Lite has no plan map to ask), for the five rows
    -- above only: it reads the plan_agg rows of those queries, not of every query of the window. A plan_id that carries two hashes of its
    -- query on a replica names more than one plan (Query Store renumbers its ids after a clear, a restore or a database recreate), so a force
    -- by it can name the wrong plan: it is not offered for the hash. plan_id is the newest id of the hash (a NULL last_exec is the oldest)
    -- that no other hash holds, NULL when none remains; reused is true when some id of the hash is held by another hash. A group with no
    -- hash is not a plan, so it does not make an id shared. The groups are per statement (#10262), and the shared-id count is not: a
    -- stored plan is one per plan_id, so an id that both statements of a renumbered query_id hold is shared.
    SELECT
        g.database_name,
        g.query_id,
        g.query_hash,
        g.replica_role,
        g.query_plan_hash,
        COUNT(*) AS hash_groups,
        arg_max(g.plan_id, (COALESCE(g.last_exec, '-infinity'), g.plan_id)) FILTER (WHERE g.plan_hashes = 1) AS plan_id,
        COALESCE(bool_or(g.plan_hashes > 1), FALSE) AS reused
    FROM
    (
        SELECT
            a.database_name,
            a.query_id,
            CASE WHEN m.mv_query_id IS NULL THEN a.query_hash END AS query_hash,
            a.replica_role,
            a.plan_id,
            a.query_plan_hash,
            a.last_exec,
            COUNT(a.query_plan_hash) OVER (PARTITION BY a.database_name, a.query_id, a.replica_role, a.plan_id) AS plan_hashes
        FROM plan_agg AS a
        LEFT JOIN moving AS m
          ON  m.mv_database_name = a.database_name
          AND m.mv_query_id = a.query_id
          AND m.mv_replica_role IS NOT DISTINCT FROM a.replica_role
        WHERE EXISTS (SELECT 1 FROM top_rows AS t
                      WHERE t.database_name = a.database_name
                      AND   t.query_id = a.query_id
                      AND   t.replica_role IS NOT DISTINCT FROM a.replica_role)
    ) AS g
    WHERE g.query_plan_hash IS NOT NULL
    GROUP BY g.database_name, g.query_id, g.query_hash, g.replica_role, g.query_plan_hash
)
SELECT
    t.database_name,
    t.query_id,
    t.latest_plan_hash,
    t.latest_cpu,
    t.latest_dur,
    t.best_plan_hash,
    -- #10260: the best hash's own plan_id from plan_pick, 0 when every id of the hash is held by another hash or plan_pick has no group for
    -- the hash (best_plan_forceable and best_plan_withheld_reason say which), so a plan_id this read did not confirm is never offered.
    " + BestPlanIdSql + @" AS best_plan_id,
    t.best_cpu,
    t.best_dur,
    t.regression_factor,
    t.query_text,
    t.replica_role,
    t.psp_creation_time,
    t.best_plan_last_seen,
    t.server_offset_minutes,
    t.server_time_zone_id,
    -- #9353: appended, the ranking key, so a read that took the databases one at a time can put their rows in this statement's order.
    t.lost_cpu_us,
    -- #10260: appended, whether the best plan has a force target, why not, and whether its plan_id was chosen from among ids another hash also holds.
    " + BestPlanForceableSql + @" AS best_plan_forceable,
    " + BestPlanWithheldSql + @" AS best_plan_withheld_reason,
    COALESCE(pk.reused, FALSE) AS best_plan_id_shared,
    -- #10262: appended, the row's statement hash, the ranking key's tie-break after the query_id, as in the ORDER BY below.
    t.query_hash
FROM top_rows AS t
" + BestPlanJoin + @"
ORDER BY " + PerformanceMonitor.Analysis.PlanRegressionRanking.OrderBySql + @", t.database_name, t.query_id, t.query_hash NULLS LAST, t.replica_role";

        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = (window ?? DuckDbFactCollector.PlanRegressionCostWindow.Exact(context)).ScanStart });
        /* $3/$4: the STANDARD analysis window for the psp_signature CTE — deliberately not the 14-day
           comparison window above, so the flag matches what the PARAMETER_SENSITIVITY detector itself
           would report for this run. */
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });

        /* $5/$6 (#3902): the fact's offenders, or NULL when it did not run, failed, or reported none. An
           empty list is read as unrestricted rather than as "nothing": a pass whose fact found no regression
           raises no PLAN_REGRESSION finding to drill into, so a caller that drills anyway is not following a
           fact. */
        var offenders = context.PlanRegressionOffenders is { Count: > 0 } reported ? reported : null;
        cmd.Parameters.Add(new DuckDBParameter
        {
            Value = offenders is null ? DBNull.Value : offenders.Select(o => o.DatabaseName).ToList()
        });
        cmd.Parameters.Add(new DuckDBParameter
        {
            Value = offenders is null ? DBNull.Value : offenders.Select(o => o.QueryId).ToList()
        });
        /* $7 (#4821): the psp_signature filter's first-pass bound, opened by an hour. The exact
           compiled-before-the-window test for the co-fired flag is made below, per row. */
        cmd.Parameters.Add(new DuckDBParameter { Value = PlanCreationClock.RoughBound(context.TimeRangeStart) });
        /* $8/$9 (#10262): the statement filter's two key lists, NULL when the fact named no offenders. */
        string[]? statementQueries = null, statements = null;
        if (offenders is not null) (statementQueries, statements) = PlanRegressionOffender.StatementFilter(offenders);
        cmd.Parameters.Add(new DuckDBParameter { Value = statementQueries is null ? DBNull.Value : statementQueries.ToList() });
        cmd.Parameters.Add(new DuckDBParameter { Value = statements is null ? DBNull.Value : statements.ToList() });
        /* $10 (#11246): the end of the cost window, the one the fact's cost read scanned to. */
        cmd.Parameters.Add(new DuckDBParameter { Value = (window ?? DuckDbFactCollector.PlanRegressionCostWindow.Exact(context)).ScanEnd });
        /* $11 and up (#5558): the same databases the PLAN_REGRESSION fact skipped, for the pass where the fact did not
           run and the offender list above is NULL. */
        cmd.CommandText = SecondaryReplicaScope.Apply(cmd.CommandText, cmd, context, "PLAN_REGRESSION", "database_name", 11);

        var items = new List<RegressedQueryRow>();
        cmd.CommandText = plan.Apply(cmd.CommandText).Replace("/*DB*/", DuckDbFactCollector.DatabaseFilter(databases), StringComparison.Ordinal);
        observer?.Invoke("regressed_queries", cmd.CommandText);
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            items.Add(new RegressedQueryRow(
                BuildRegressedQueryItem(
                    database: reader.IsDBNull(0) ? "" : reader.GetString(0),
                    queryId: reader.IsDBNull(1) ? 0L : Convert.ToInt64(reader.GetValue(1)),
                    latestPlanHash: reader.IsDBNull(2) ? "" : reader.GetString(2),
                    latestCpu: reader.IsDBNull(3) ? 0.0 : Convert.ToDouble(reader.GetValue(3)),
                    latestDuration: reader.IsDBNull(4) ? 0.0 : Convert.ToDouble(reader.GetValue(4)),
                    bestPlanHash: reader.IsDBNull(5) ? "" : reader.GetString(5),
                    bestPlanId: reader.IsDBNull(6) ? 0L : Convert.ToInt64(reader.GetValue(6)),
                    bestCpu: reader.IsDBNull(7) ? 0.0 : Convert.ToDouble(reader.GetValue(7)),
                    bestDuration: reader.IsDBNull(8) ? 0.0 : Convert.ToDouble(reader.GetValue(8)),
                    factor: reader.IsDBNull(9) ? 0.0 : Convert.ToDouble(reader.GetValue(9)),
                    queryText: reader.IsDBNull(10) ? "" : reader.GetString(10),
                    replicaRole: reader.IsDBNull(11) ? "" : reader.GetString(11),
                    parameterSensitivityCofired: !reader.IsDBNull(12)
                        && PlanCreationClock.CompiledBeforeWindow(
                            PlanCreationClock.ClockFrom(reader, 14, 15), Convert.ToDateTime(reader.GetValue(12)), context.TimeRangeStart),
                    bestPlanLastSeen: reader.IsDBNull(13) ? (DateTime?)null : Convert.ToDateTime(reader.GetValue(13)),
                    bestPlanForceable: !reader.IsDBNull(17) && reader.GetBoolean(17),
                    bestPlanWithheldReason: reader.IsDBNull(18) ? "" : reader.GetString(18),
                    bestPlanIdShared: !reader.IsDBNull(19) && reader.GetBoolean(19)),
            new DuckDbFactCollector.PlanRegressionRankKey(
                LostCpu: reader.IsDBNull(16) ? double.NegativeInfinity : Convert.ToDouble(reader.GetValue(16)),
                Factor: reader.IsDBNull(9) ? 0.0 : Convert.ToDouble(reader.GetValue(9)),
                Database: reader.IsDBNull(0) ? "" : reader.GetString(0),
                QueryId: reader.IsDBNull(1) ? 0L : Convert.ToInt64(reader.GetValue(1)),
                QueryHash: reader.IsDBNull(20) ? null : reader.GetString(20),
                ReplicaRole: reader.IsDBNull(11) ? null : reader.GetString(11))));
        }

        return items;
    }

    /// <summary>
    /// One regressed-queries row of the reply, built the same way from a statement row and from the fact pass's kept candidate (#11246), so
    /// the two reads give one shape and one key order.
    /// </summary>
    private static object BuildRegressedQueryItem(
        string database, long queryId, string latestPlanHash, double latestCpu, double latestDuration, string bestPlanHash, long bestPlanId,
        double bestCpu, double bestDuration, double factor, string queryText, string replicaRole, bool parameterSensitivityCofired,
        DateTime? bestPlanLastSeen, bool bestPlanForceable, string bestPlanWithheldReason, bool bestPlanIdShared) => new
    {
        database,
        query_id = queryId,
        latest_plan_hash = latestPlanHash,
        latest_cpu_per_exec_us = latestCpu,
        latest_duration_per_exec_us = latestDuration,
        best_plan_hash = bestPlanHash,
        best_plan_id = bestPlanId,
        best_cpu_per_exec_us = bestCpu,
        best_duration_per_exec_us = bestDuration,
        regression_factor = factor,
        query_text = queryText.Length == 0 ? "" : McpHelpers.StatementPreview(queryText, 500),
        /* #1850: which replica this regression was measured on. NULL, rendered as "", on every standalone, non-AG or pre-2022 server. */
        replica_role = replicaRole,
        /* #2138 gap 3: the plan-cache PSP signature co-fired for this query's hash. Steers the force-plan caution text; the future bot never
           auto-forces a flagged target. */
        parameter_sensitivity_cofired = parameterSensitivityCofired,
        /* #3953 parity with Darling: when the best plan last ran. */
        best_plan_last_seen = McpHelpers.FormatUtcInstant(bestPlanLastSeen),
        /* #10260, as Darling's drill-down: whether the best plan has a force target, and when it has none why. best_plan_id is 0 when there is
           none. best_plan_id_shared is true when another plan_id of the best hash is also the id of a different plan. */
        best_plan_forceable = bestPlanForceable,
        best_plan_withheld_reason = bestPlanWithheldReason,
        best_plan_id_shared = bestPlanIdShared
    };

    /// <summary>
    /// #11246: the top <see cref="RegressedQueriesLimit"/> rows of the fact pass's kept candidates, as the regressed-queries reply. The kept
    /// candidates are already in the order this statement ranks by. The parameter sensitivity flag is one narrow read for the five
    /// (database, query_hash) pairs, since the kept rows carry no standard-window context.
    /// </summary>
    private async Task<List<object>> RegressedQueriesFromFactAsync(IReadOnlyList<DuckDbFactCollector.PlanRegressionCandidate> kept, AnalysisContext context)
    {
        var top = kept.Take(RegressedQueriesLimit).ToList();
        var psp = await ReadParameterSensitivityCofiredAsync(top, context);
        return top.ConvertAll(c =>
        {
            var forceable = c.BestForcePlanId is not null;
            return BuildRegressedQueryItem(
                database: c.DatabaseName,
                queryId: c.QueryId,
                latestPlanHash: c.LatestHash ?? "",
                latestCpu: c.LatestCpu,
                latestDuration: c.LatestDuration ?? 0.0,
                bestPlanHash: c.BestHash ?? "",
                bestPlanId: c.BestForcePlanId ?? 0L,
                bestCpu: c.BestCpu,
                bestDuration: c.BestDuration ?? 0.0,
                factor: c.RegressionFactor,
                queryText: c.QueryText ?? "",
                replicaRole: c.ReplicaRole ?? "",
                parameterSensitivityCofired: c.QueryHash is not null && psp.Contains((c.DatabaseName, c.QueryHash)),
                bestPlanLastSeen: c.BestLastExec,
                bestPlanForceable: forceable,
                bestPlanWithheldReason: forceable ? "" : "plan_id_reused",
                bestPlanIdShared: c.BestPlanShared);
        });
    }

    /// <summary>
    /// #11246: the (database, query_hash) pairs among <paramref name="top"/> that carry the PARAMETER_SENSITIVITY firing signature and were
    /// compiled before the window, read for those hashes alone through <see cref="PspSignatureCtesSql"/> over the standard window.
    /// </summary>
    private async Task<HashSet<(string Database, string QueryHash)>> ReadParameterSensitivityCofiredAsync(
        List<DuckDbFactCollector.PlanRegressionCandidate> top, AnalysisContext context)
    {
        var cofired = new HashSet<(string, string)>();
        var hashed = top.Where(c => c.QueryHash is not null).ToList();
        if (hashed.Count == 0) return cofired;

        /* #11246: every query_stats read of this plan is bounded below by the window start, so it opens only the archive files that can hold a row at or after it. */
        var plan = await _duckDb.PlanArchiveReadAsync(context.CancellationToken, new ArchiveWindow("query_stats", "collection_time", context.TimeRangeStart, PruneFiles: true));
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);

        using var cmd = connection.CreateCommand();
        /* The shared CTEs number their parameters $1, $3, $4 and $7: the narrow read binds them as $1 to $4, in order, so no number is left unbound. */
        var ctes = PspSignatureCtesSql.TrimEnd().TrimEnd(',')
            .Replace("$3", "$2", StringComparison.Ordinal).Replace("$4", "$3", StringComparison.Ordinal).Replace("$7", "$4", StringComparison.Ordinal);
        cmd.CommandText = ctes + @"
SELECT p.database_name, p.query_hash, p.creation_time, svr.offset_minutes, svr.time_zone_id
FROM psp_signature AS p
CROSS JOIN svr";
        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
        cmd.Parameters.Add(new DuckDBParameter { Value = PlanCreationClock.RoughBound(context.TimeRangeStart) });
        var scope = DuckDbFactCollector.DatabaseFilter(hashed.Select(c => c.DatabaseName).Distinct(StringComparer.Ordinal).ToList())
            + " AND query_hash IN (" + string.Join(", ", hashed.Select(c => DuckDbFactCollector.SqlStringConstant(c.QueryHash!)).Distinct()) + ")";
        cmd.CommandText = plan.Apply(cmd.CommandText, context.TimeRangeStart).Replace("/*DB*/", scope, StringComparison.Ordinal);
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            if (reader.IsDBNull(0) || reader.IsDBNull(1) || reader.IsDBNull(2)) continue;
            if (PlanCreationClock.CompiledBeforeWindow(PlanCreationClock.ClockFrom(reader, 3, 4), Convert.ToDateTime(reader.GetValue(2)), context.TimeRangeStart))
                cofired.Add((reader.GetString(0), reader.GetString(1)));
        }

        return cofired;
    }

    private async Task CollectBadActorDetail(AnalysisFinding finding, AnalysisContext context)
    {
        // Extract query_hash from the fact key (BAD_ACTOR_0x...)
        var queryHash = finding.RootFactKey.Replace("BAD_ACTOR_", "");
        if (string.IsNullOrEmpty(queryHash)) return;

        /* #11246: the pass reads every bad actor's detail in one scan of the window (BadActorBatchSql, the shared text without its single
           hash and its LIMIT), and each finding takes its own row from it: its database's, or the database with the most CPU when it has none.
           A hash the pass did not read, or a batch that failed, reads for itself below. */
        var batch = await BadActorBatchOncePerPassAsync(context);
        var row = batch is not null && batch.Requested.Contains(queryHash)
            ? batch.DetailFor(queryHash, finding.DatabaseName ?? "")
            : await ReadOneBadActorDetailAsync(finding, context, queryHash);
        if (row is null) return;

        var maxDop = row[10] is null ? (int?)null : Convert.ToInt32(row[10]);
        var planCount = row[11] is null ? 0L : Convert.ToInt64(row[11]);
        var maxDopAnyPlan = row[12] is null ? (int?)null : Convert.ToInt32(row[12]);
        var maxDopAnyPlanLastSeen = row[13] is null ? (DateTime?)null : Convert.ToDateTime(row[13]);
        finding.DrillDown!["bad_actor_query"] = new
        {
            database = row[0] is null ? "" : (string)row[0]!,
            query_hash = row[1] is null ? "" : (string)row[1]!,
            query_text = row[2] is null ? "" : McpHelpers.StatementPreview((string)row[2]!, 500),
            execution_count = row[3] is null ? 0L : Convert.ToInt64(row[3]),
            avg_cpu_ms = row[4] is null ? 0.0 : Math.Round(Convert.ToDouble(row[4]), 2),
            avg_elapsed_ms = row[5] is null ? 0.0 : Math.Round(Convert.ToDouble(row[5]), 2),
            avg_reads = row[6] is null ? 0.0 : TrendPayloads.RoundRate(Convert.ToDouble(row[6]), 2),
            total_cpu_ms = row[7] is null ? 0.0 : Convert.ToDouble(row[7]) / 1000.0,
            total_reads = row[8] is null ? 0L : Convert.ToInt64(row[8]),
            total_spills = row[9] is null ? 0L : Convert.ToInt64(row[9]),
            /* #3648: newest plan's reading, null when unknown — never 0. History fields follow. */
            max_dop = maxDop,
            plan_count = planCount,
            max_dop_any_plan = maxDopAnyPlan,
            max_dop_any_plan_last_seen = McpHelpers.FormatUtcInstant(maxDopAnyPlanLastSeen),
            dop_note = QueryDopProvenance.Note(maxDop, maxDopAnyPlan, maxDopAnyPlanLastSeen, planCount)
        };
    }

    /// <summary>One hash's <see cref="DrillDownSql.BadActorDetail"/> row (the 14 columns), or null when it has none in the window.</summary>
    private async Task<object?[]?> ReadOneBadActorDetailAsync(AnalysisFinding finding, AnalysisContext context, string queryHash)
    {
        /* #11246: every query_stats read of this plan is bounded below by the window start, so it opens only the archive files that can hold a row at or after it. */
        var plan = await _duckDb.PlanArchiveReadAsync(context.CancellationToken, new ArchiveWindow("query_stats", "collection_time", context.TimeRangeStart, PruneFiles: true));
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);

        /* #3648: the same per-plan max_dop provenance as CollectTopCpuQueries — see the essay there. This
           read is one hash, unfiltered by CPU spent, so the newest-plan tie-break (compile time, then CPU
           spent) is what separates a stale parallel plan still sitting in the cache from the serial one
           doing the work at the same collection_time. The text is DrillDownSql.BadActorDetail, in
           PerformanceMonitor.Common, the one read both apps run, whose text is taken from the pair's newest rows, the same rows the batch read takes it from (#11246, #11735).
           #8317: $5 is the finding's database, so when one hash runs in several databases the row described
           is the one the fact was scored on. A finding that carries no database sends an empty $5 and gets
           the database that spent the most CPU on the hash. */
        using var cmd = connection.CreateCommand();
        cmd.CommandText = DrillDownSql.BadActorDetail;

        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
        cmd.Parameters.Add(new DuckDBParameter { Value = queryHash });
        cmd.Parameters.Add(new DuckDBParameter { Value = finding.DatabaseName ?? "" });

        cmd.CommandText = plan.Apply(cmd.CommandText, context.TimeRangeStart);
        StatementObserver?.Invoke("bad_actor_query", cmd.CommandText);
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        return await reader.ReadAsync(context.CancellationToken) ? BadActorBatchRows.DetailColumns(reader) : null;
    }

    private async Task CollectPendingGrants(AnalysisFinding finding, AnalysisContext context)
    {
        var plan = await _duckDb.PlanArchiveReadAsync("memory_grant_stats", "collection_time", context.TimeRangeStart, context.CancellationToken);
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);

        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
SELECT collection_time,
       target_memory_mb, total_memory_mb, available_memory_mb,
       granted_memory_mb, used_memory_mb,
       grantee_count, waiter_count,
       timeout_error_count_delta, forced_grant_count_delta
FROM v_memory_grant_stats
WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3
AND   COALESCE(resource_semaphore_id, 0) = 0 /* #7676: regular semaphore only, as before the small-query row (id 1) was collected */
AND   waiter_count > 0
ORDER BY waiter_count DESC
LIMIT 5";

        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });

        var items = new List<object>();
        cmd.CommandText = plan.Apply(cmd.CommandText);
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            items.Add(new
            {
                time = reader.IsDBNull(0) ? "" : McpHelpers.FormatUtcInstant(reader.GetDateTime(0)),
                target_memory_mb = reader.IsDBNull(1) ? 0.0 : Convert.ToDouble(reader.GetValue(1)),
                total_memory_mb = reader.IsDBNull(2) ? 0.0 : Convert.ToDouble(reader.GetValue(2)),
                available_memory_mb = reader.IsDBNull(3) ? 0.0 : Convert.ToDouble(reader.GetValue(3)),
                granted_memory_mb = reader.IsDBNull(4) ? 0.0 : Convert.ToDouble(reader.GetValue(4)),
                used_memory_mb = reader.IsDBNull(5) ? 0.0 : Convert.ToDouble(reader.GetValue(5)),
                grantee_count = reader.IsDBNull(6) ? 0 : reader.GetInt32(6),
                waiter_count = reader.IsDBNull(7) ? 0 : reader.GetInt32(7),
                timeout_errors = reader.IsDBNull(8) ? 0L : Convert.ToInt64(reader.GetValue(8)),
                forced_grants = reader.IsDBNull(9) ? 0L : Convert.ToInt64(reader.GetValue(9))
            });
        }

        if (items.Count > 0)
            finding.DrillDown!["pending_grants"] = items;
    }
}
