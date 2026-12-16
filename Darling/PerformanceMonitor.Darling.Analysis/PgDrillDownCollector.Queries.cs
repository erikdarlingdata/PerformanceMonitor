/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgDrillDownCollector
{
    /// <summary>
    /// Per-command timeout for every drill-down query. These run inside the shared DarlingWorker sweep
    /// loop whose watchdog warns at 60s ("collection body has not completed after 60s" -> stale-status
    /// flapping), so no single drill-down query may run unbounded: even an optimized one must fail fast on
    /// a cold cache / index bloat / a much busier server rather than eat the whole budget. Npgsql defaults
    /// to 30s already, but pinning it here makes the bound explicit and independent of any global default.
    /// </summary>
    private const int DrillDownCommandTimeoutSeconds = 30;

    /// <summary>The characters of a statement a drill-down prints. The reads return the WHOLE text, the statement
    /// filter judges it, and the cut to this length comes after (#5320): a cut made in SQL first leaves the filter a
    /// prefix, which can hold a value whose naming text sits past the cut.</summary>
    internal const int StatementPreviewLength = 500;

    /// <summary>A statement read whole, judged, then cut to <see cref="StatementPreviewLength"/> characters.</summary>
    internal static string StatementPreview(string? raw) =>
        AnalysisStatementText.Preview(raw, StatementPreviewLength) ?? "";

    public const string SpikePeakSql = @"
SELECT collection_time, sqlserver_cpu_utilization
FROM v_cpu_utilization_stats
WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3
ORDER BY sqlserver_cpu_utilization DESC
LIMIT 1";

    /// <summary>#7896: one entry per request. A request alive across several snapshots in the span is sampled once per snapshot with
    /// a climbing cumulative CPU, so the read keeps each request once, at its longest sample, before ranking and cutting to five. A
    /// request is (session_id, request_id, request_no), where request_no counts the gaps wider than
    /// <see cref="PerformanceMonitor.Analysis.QueriesAtSpikeRequestKey.StartGapSeconds"/> between the session's snapshots ordered by
    /// their computed start, collection_time minus total_elapsed_time_ms; that class says why neither (session_id, request_id) nor a
    /// start truncated to a bucket is the key. A NULL computed start (an older row) groups as one key per (session_id, request_id), and
    /// DISTINCT ON treats a NULL request_id as one key. Lite's twin is DrillDownCollector.CollectQueriesAtSpike.</summary>
    public const string QueriesAtSpikeSql = $@"
SELECT collection_time, session_id, database_name, status,
       cpu_time_ms, total_elapsed_time_ms, logical_reads,
       wait_type, dop, parallel_worker_count,
       query_text
FROM (
    SELECT DISTINCT ON (session_id, request_id, request_no)
           collection_time, session_id, database_name, status,
           cpu_time_ms, total_elapsed_time_ms, logical_reads,
           wait_type, dop, parallel_worker_count,
           query_text
    FROM (
        SELECT *,
               SUM(new_request) OVER (PARTITION BY session_id, request_id, (request_start IS NULL)
                                      ORDER BY request_start, collection_time
                                      ROWS UNBOUNDED PRECEDING) AS request_no
        FROM (
            SELECT *,
                   CASE WHEN request_start IS NULL THEN 0
                        WHEN request_start - LAG(request_start) OVER (PARTITION BY session_id, request_id, (request_start IS NULL)
                                                                      ORDER BY request_start, collection_time)
                             <= INTERVAL '{PerformanceMonitor.Analysis.QueriesAtSpikeRequestKey.StartGapSeconds} seconds' THEN 0
                        ELSE 1
                   END AS new_request
            FROM (
                SELECT collection_time, session_id, database_name, status,
                       cpu_time_ms, total_elapsed_time_ms, logical_reads,
                       wait_type, dop, parallel_worker_count,
                       query_text, request_id,
                       collection_time - total_elapsed_time_ms * INTERVAL '1 millisecond' AS request_start
                FROM v_query_snapshots
                WHERE server_id = $1
                AND   collection_time >= $2
                AND   collection_time <= $3
                AND   query_text NOT LIKE 'WAITFOR%'
                AND   {PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorProgramNamePredicate}
            ) AS spanned
        ) AS marked
    ) AS keyed
    ORDER BY session_id, request_id, request_no, cpu_time_ms DESC, collection_time DESC
) AS per_request
ORDER BY cpu_time_ms DESC
LIMIT 5";

    private async Task CollectQueriesAtSpike(AnalysisFinding finding, AnalysisContext context)
    {
        // Find the peak CPU time, then get queries active within 2 minutes of it
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisDrillDown, context.CancellationToken);

        // Step 1: Find when the spike occurred
        using var peakCmd = new NpgsqlCommand(SpikePeakSql, connection);
        peakCmd.CommandTimeout = DrillDownCommandTimeoutSeconds;
        peakCmd.Parameters.AddWithValue(context.ServerId);
        peakCmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        peakCmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

        DateTime? peakTime = null;
        int peakCpu = 0;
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
        using var queryCmd = new NpgsqlCommand(QueriesAtSpikeSql, connection);
        queryCmd.CommandTimeout = DrillDownCommandTimeoutSeconds;
        queryCmd.Parameters.AddWithValue(context.ServerId);
        queryCmd.Parameters.AddWithValue(AsNaive(peakTime.Value.AddMinutes(-2)));
        queryCmd.Parameters.AddWithValue(AsNaive(peakTime.Value.AddMinutes(2)));

        var items = new List<object>();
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
                    query_text = reader.IsDBNull(10) ? "" : StatementPreview(reader.GetString(10))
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

    /// <summary>
    /// #3648: <c>max_dop</c> here is <c>sys.dm_exec_query_stats.max_dop</c> — a PER-PLAN high-water mark since
    /// the plan entered the cache, not a per-execution reading and not a per-statement one. This read groups
    /// by (database, query_hash), so the old <c>MAX(max_dop)</c> folded every plan the statement text had
    /// inside the window into one number and kept the largest: the highest DOP ANY plan for the hash ever ran
    /// at, with nothing saying which plan, when, or whether that plan still exists. Live consequence: a High
    /// CPU card read 16 for the #1 query on an instance whose MAXDOP had been 1 across its whole 14-day config
    /// history and whose stored plan for that hash was serial (<c>NonParallelPlanReason="MaxDOPSetToOne"</c>)
    /// — a plan compiled before the pin, still cached with its old counter. A reader recommended a MAXDOP 1
    /// Query Store hint from the field and had to retract it after reading the plan. The same card's row #3
    /// said 1, honestly, for a hash with one serial plan — so the field was self-consistent and wrong.
    ///
    /// <para>Now: <c>max_dop</c> is the NEWEST plan's reading (the row with the latest <c>collection_time</c>
    /// among the rows that spent CPU in the window; ties broken by compile time, then by CPU spent), because
    /// the card's question is what the query is doing to the CPU at this moment. The cross-plan maximum
    /// survives as <c>max_dop_any_plan</c> with <c>max_dop_any_plan_last_seen</c> and <c>plan_count</c>
    /// beside it — a history with provenance — and the reader coerces NULL to null, not 0: the DMV never
    /// reports 0, so 0 was "no reading" rendered as a degree of parallelism. <c>dop_note</c> is the shared
    /// sentence (<c>PerformanceMonitor.Common.QueryDopProvenance</c>) a renderer prints verbatim when the
    /// history disagrees with the headline. New columns are appended after the old ones so the existing
    /// ordinals are untouched. #11246: Lite reads the same figures in two statements of its own (<c>TopCpuSql</c>), and both apps print the
    /// text at the group's newest <c>collection_time</c>, with ties going to the greatest text in code point order (this text's pick carries <c>COLLATE "C"</c>,
    /// which DuckDB has no name for, so Lite cannot share it).</para>
    ///
    /// <para>#3959: the ranking and the cut to five happen without the statement text, and <c>query_text</c> is
    /// read afterwards for the five that print. <c>v_query_stats</c> resolves text from the fleet-wide
    /// <c>query_text_dim</c> for every row it returns, so projecting it inside the window resolved and sorted
    /// the whole window's text to keep five. The printed value is <c>MAX(query_text)</c> over the group's rows at its newest <c>collection_time</c> (#11246), judged whole
    /// and then cut to 500 (#5320). The window's range predicates stay beside every per-group read so TimescaleDB still drops chunks at plan time.</para>
    ///
    /// <para>#11897: the ranking is <c>SUM(delta_worker_time)</c> by (database_name, query_hash) and nothing else. It used to carry two window
    /// functions (the newest row, the hash-wide maximum DOP) and a <c>COUNT(DISTINCT)</c> over every row of the window, to keep five groups. Every other figure
    /// is now read for the five alone, each group by the (server_id, query_hash, collection_time) index: the sums, <c>plan_count</c>, the hash-wide maximum DOP and
    /// the newest time in one lateral, the newest row's <c>max_dop</c> from an ordered pick, <c>max_dop_any_plan_last_seen</c> and the text beside them.
    /// The ordered pick (newest <c>collection_time</c>, then compile time, then CPU spent, nulls last) returns its row's <c>max_dop</c> as it is, so a
    /// newest row with no reading prints null and never falls through to an older row's.</para>
    ///
    /// <para>NULL keys: GROUP BY puts a NULL database or hash in one group that <c>=</c> cannot match. Each per-group read is one row source of two
    /// <c>UNION ALL</c> arms. The first is equality, which the index serves. The second is <c>IS NOT DISTINCT FROM</c> behind a test that the group's
    /// database or hash is NULL, which PostgreSQL turns into a one-time filter, so a keyed group never runs it (and never counts a row twice, because a NULL
    /// key matches no row in the first arm). An <c>OR</c> in one predicate would give up the index.</para>
    /// </summary>
    public const string TopCpuQueriesSql = @"
WITH ranked AS
(
    -- #11897: rank and cut on the one figure that decides the order, over the numeric columns only. Ties at
    -- the fifth place fall where they fell before, on total_cpu_us alone.
    SELECT database_name, query_hash, SUM(delta_worker_time)::BIGINT AS total_cpu_us
    FROM v_query_stats
    WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3
    AND   delta_worker_time > 0
    GROUP BY database_name, query_hash
    ORDER BY total_cpu_us DESC
    LIMIT 5
),
top_queries AS
(
    -- Every figure that is a sum, a count, a maximum or a newest time, for the five groups only.
    SELECT r.database_name, r.query_hash, r.total_cpu_us,
           a.exec_count, a.spills, a.plan_count, a.max_dop_any_plan, a.newest_time
    FROM ranked AS r
    CROSS JOIN LATERAL
    (
        SELECT SUM(g.delta_execution_count)::BIGINT AS exec_count,
               SUM(g.delta_spills)::BIGINT AS spills,
               COUNT(DISTINCT g.query_plan_hash) AS plan_count,
               MAX(g.max_dop) AS max_dop_any_plan,
               MAX(g.collection_time) AS newest_time
        FROM
        (
            SELECT v.delta_execution_count, v.delta_spills, v.query_plan_hash, v.max_dop, v.collection_time
            FROM v_query_stats AS v
            WHERE v.server_id = $1 AND v.collection_time > $2 AND v.collection_time <= $3
            AND   v.delta_worker_time > 0
            AND   v.database_name = r.database_name
            AND   v.query_hash = r.query_hash
            UNION ALL
            SELECT v.delta_execution_count, v.delta_spills, v.query_plan_hash, v.max_dop, v.collection_time
            FROM v_query_stats AS v
            WHERE (r.database_name IS NULL OR r.query_hash IS NULL)
            AND   v.server_id = $1 AND v.collection_time > $2 AND v.collection_time <= $3
            AND   v.delta_worker_time > 0
            AND   v.database_name IS NOT DISTINCT FROM r.database_name
            AND   v.query_hash IS NOT DISTINCT FROM r.query_hash
        ) AS g
    ) AS a
)
SELECT t.database_name, t.query_hash,
       t.total_cpu_us,
       t.exec_count,
       -- #3648: the newest plan's reading. Newest collection_time, then compile time, then CPU spent, nulls last.
       -- The row picked is the row printed, so a NULL max_dop on it stays NULL.
       (
           SELECT p.max_dop
           FROM
           (
               SELECT v.max_dop, v.collection_time, v.creation_time, v.delta_worker_time
               FROM v_query_stats AS v
               WHERE v.server_id = $1 AND v.collection_time > $2 AND v.collection_time <= $3
               AND   v.delta_worker_time > 0
               AND   v.database_name = t.database_name
               AND   v.query_hash = t.query_hash
               UNION ALL
               SELECT v.max_dop, v.collection_time, v.creation_time, v.delta_worker_time
               FROM v_query_stats AS v
               WHERE (t.database_name IS NULL OR t.query_hash IS NULL)
               AND   v.server_id = $1 AND v.collection_time > $2 AND v.collection_time <= $3
               AND   v.delta_worker_time > 0
               AND   v.database_name IS NOT DISTINCT FROM t.database_name
               AND   v.query_hash IS NOT DISTINCT FROM t.query_hash
           ) AS p
           ORDER BY p.collection_time DESC, p.creation_time DESC NULLS LAST, p.delta_worker_time DESC NULLS LAST
           LIMIT 1
       ) AS max_dop,
       t.spills,
       -- #3959: read for the five that print. #11246: only the rows at the group's newest collection_time, so a newest
       -- row with no text prints none and never reaches an older row's. The text is not read by the ranking or the lateral.
       -- Code point order for a tie at that time, as Lite's bytes compare.
       (
           SELECT MAX(x.query_text COLLATE ""C"")
           FROM
           (
               SELECT v.query_text
               FROM v_query_stats AS v
               WHERE v.server_id = $1 AND v.collection_time > $2 AND v.collection_time <= $3
               AND   v.delta_worker_time > 0
               AND   v.database_name = t.database_name
               AND   v.query_hash = t.query_hash
               AND   v.collection_time = t.newest_time
               UNION ALL
               SELECT v.query_text
               FROM v_query_stats AS v
               WHERE (t.database_name IS NULL OR t.query_hash IS NULL)
               AND   v.server_id = $1 AND v.collection_time > $2 AND v.collection_time <= $3
               AND   v.delta_worker_time > 0
               AND   v.database_name IS NOT DISTINCT FROM t.database_name
               AND   v.query_hash IS NOT DISTINCT FROM t.query_hash
               AND   v.collection_time = t.newest_time
           ) AS x
       ) AS query_text,
       t.plan_count,
       t.max_dop_any_plan,
       -- #3648: when the hash-wide maximum DOP was last seen. No reading at all (a NULL maximum) matches no row.
       (
           SELECT MAX(m.collection_time)
           FROM
           (
               SELECT v.collection_time
               FROM v_query_stats AS v
               WHERE v.server_id = $1 AND v.collection_time > $2 AND v.collection_time <= $3
               AND   v.delta_worker_time > 0
               AND   v.database_name = t.database_name
               AND   v.query_hash = t.query_hash
               AND   v.max_dop = t.max_dop_any_plan
               UNION ALL
               SELECT v.collection_time
               FROM v_query_stats AS v
               WHERE (t.database_name IS NULL OR t.query_hash IS NULL)
               AND   v.server_id = $1 AND v.collection_time > $2 AND v.collection_time <= $3
               AND   v.delta_worker_time > 0
               AND   v.database_name IS NOT DISTINCT FROM t.database_name
               AND   v.query_hash IS NOT DISTINCT FROM t.query_hash
               AND   v.max_dop = t.max_dop_any_plan
           ) AS m
       ) AS max_dop_any_plan_last_seen
FROM top_queries AS t
ORDER BY t.total_cpu_us DESC";

    private async Task CollectTopCpuQueries(AnalysisFinding finding, AnalysisContext context)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisDrillDown, context.CancellationToken);

        using var cmd = new NpgsqlCommand(TopCpuQueriesSql, connection);
        cmd.CommandTimeout = DrillDownCommandTimeoutSeconds;
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

        var items = new List<object>();
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            var maxDop = reader.IsDBNull(4) ? (int?)null : Convert.ToInt32(reader.GetValue(4));
            var planCount = reader.IsDBNull(7) ? 0L : Convert.ToInt64(reader.GetValue(7));
            var maxDopAnyPlan = reader.IsDBNull(8) ? (int?)null : Convert.ToInt32(reader.GetValue(8));
            var maxDopAnyPlanLastSeen = reader.IsDBNull(9) ? (DateTime?)null : reader.GetDateTime(9);
            items.Add(new
            {
                database = reader.IsDBNull(0) ? "" : reader.GetString(0),
                query_hash = reader.IsDBNull(1) ? "" : reader.GetString(1),
                total_cpu_ms = reader.IsDBNull(2) ? 0.0 : Convert.ToDouble(reader.GetValue(2)) / 1000.0,
                execution_count = reader.IsDBNull(3) ? 0L : Convert.ToInt64(reader.GetValue(3)),
                /* #3648: newest plan's reading, null when unknown — never 0. History fields follow. */
                max_dop = maxDop,
                spills = reader.IsDBNull(5) ? 0L : Convert.ToInt64(reader.GetValue(5)),
                query_text = reader.IsDBNull(6) ? "" : StatementPreview(reader.GetString(6)),
                plan_count = planCount,
                max_dop_any_plan = maxDopAnyPlan,
                max_dop_any_plan_last_seen = McpHelpers.FormatUtcInstant(maxDopAnyPlanLastSeen),
                dop_note = QueryDopProvenance.Note(maxDop, maxDopAnyPlan, maxDopAnyPlanLastSeen, planCount)
            });
        }

        if (items.Count > 0 && !finding.DrillDown!.ContainsKey("top_cpu_queries"))
            finding.DrillDown!["top_cpu_queries"] = items;
    }

    public const string TopSpillingQueriesSql = @"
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

    private async Task CollectTopSpillingQueries(AnalysisFinding finding, AnalysisContext context)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisDrillDown, context.CancellationToken);

        using var cmd = new NpgsqlCommand(TopSpillingQueriesSql, connection);
        cmd.CommandTimeout = DrillDownCommandTimeoutSeconds;
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

        var items = new List<object>();
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            items.Add(new
            {
                database = reader.IsDBNull(0) ? "" : reader.GetString(0),
                query_hash = reader.IsDBNull(1) ? "" : reader.GetString(1),
                total_spills = reader.IsDBNull(2) ? 0L : Convert.ToInt64(reader.GetValue(2)),
                execution_count = reader.IsDBNull(3) ? 0L : Convert.ToInt64(reader.GetValue(3)),
                query_text = reader.IsDBNull(4) ? "" : StatementPreview(reader.GetString(4))
            });
        }

        if (items.Count > 0)
            finding.DrillDown!["top_spilling_queries"] = items;
    }

    /// <summary>
    /// How many parameter-sensitive plans the drill-down reports: the <c>LIMIT</c> this statement carried until the
    /// compiled-before-the-window test moved to the reader (#4821), which has to run BEFORE the cap for the cap to
    /// keep the same plans.
    /// </summary>
    internal const int ParameterSensitiveMaxOffenders = 5;

    public static string ParameterSensitiveSql => @"
WITH newest AS
(
    -- Detector A's creation_time clock (#4821): creation_time is the monitored server's local wall clock and
    -- the window bound is naive UTC, so the reader converts each plan's creation_time through the server's
    -- ServerClock -- the zone where the newest snapshot reports one, its fixed offset otherwise -- instead of
    -- subtracting one offset in SQL, which put a plan compiled before the zone's last daylight saving change
    -- an hour off. This CTE is that newest snapshot's zone id and offset from the SAME server_properties row,
    -- handed back on every output row. The SQL keeps the newest offset only as a rough filter an hour wider
    -- than the window bound; the reader applies the exact test and the cap. svr below is exactly one row even
    -- when server_properties has not been collected yet: offset 0 and no zone, UTC.
    SELECT sp.utc_offset_minutes, sp.time_zone_id
    FROM server_properties AS sp
    WHERE sp.server_id = $1
    AND   sp.utc_offset_minutes IS NOT NULL
    ORDER BY sp.collection_time DESC
    LIMIT 1
),
svr AS
(
    SELECT
        COALESCE((SELECT utc_offset_minutes FROM newest), 0) AS offset_minutes,
        (SELECT time_zone_id FROM newest) AS time_zone_id
),
latest AS
(
    -- #3902: the base table, not v_query_stats. The view resolves statement text for EVERY row it returns
    -- by joining query_text_dim -- the whole fleet's text dimension -- so this read paid for the window's
    -- worth of text to print five. The two halves the view would have COALESCEd (the inline legacy text and
    -- the digest) are read below for the plans that survive the rough filter only. This read resolves
    -- neither against the dimension: the reader keeps the first five plans that pass its exact test, and
    -- ParameterSensitiveInlineTextSql then reads the inline text of those plans only and
    -- ParameterSensitiveTextSql resolves the digests of those plans only.
    --
    -- #9492: each plan's newest row by an aggregate, not by numbering every row of the window. ROW_NUMBER over
    -- the window sorted each chunk's rows, held every chunk's sort until the merge ended, and so cost memory in
    -- step with the window; max over an array whose leading elements are the row's time and id keeps one array
    -- per plan. Arrays compare element by element, so the largest array is the newest row, and on two rows at
    -- the newest time the larger collection_id (the pair is unique, so a NULL field after it never decides the
    -- winner and comes back NULL). Every field here is a bigint or a timestamp, which rides as epoch
    -- microseconds and is read back exactly: the column is timestamp without time zone, which holds
    -- microseconds. The boolean and the bytea cannot ride in a bigint[], so offenders looks them up.
    SELECT
        database_name,
        query_hash,
        query_plan_hash,
        max(ARRAY[
            (extract(epoch FROM collection_time) * 1000000)::bigint,
            collection_id,
            execution_count,
            (extract(epoch FROM creation_time) * 1000000)::bigint,
            min_worker_time,
            max_worker_time,
            min_grant_kb,
            max_grant_kb,
            min_spills,
            max_spills
        ]) AS w
    FROM query_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   delta_execution_count > 0
    GROUP BY database_name, query_hash, query_plan_hash
),
newest_rows AS
(
    SELECT
        database_name,
        query_hash,
        query_plan_hash,
        timestamp 'epoch' + w[1] * interval '1 microsecond' AS newest_time,
        w[2] AS newest_id,
        w[3] AS execution_count,
        timestamp 'epoch' + w[4] * interval '1 microsecond' AS creation_time,
        w[5] AS min_worker_time,
        w[6] AS max_worker_time,
        w[7] AS min_grant_kb,
        w[8] AS max_grant_kb,
        w[9] AS min_spills,
        w[10] AS max_spills
    FROM latest
),
offenders AS
(
    SELECT
        n.database_name,
        n.query_hash,
        n.query_plan_hash,
        n.execution_count,
        n.min_worker_time,
        n.max_worker_time,
        n.max_worker_time::DOUBLE PRECISION / NULLIF(n.min_worker_time, 0) AS worker_ratio,
        n.max_grant_kb::DOUBLE PRECISION / NULLIF(n.min_grant_kb, 0) AS grant_ratio,
        CASE WHEN n.max_spills > 0 AND n.min_spills = 0 THEN 1 ELSE 0 END AS spill_divergence,
        n.creation_time,
        -- #5361: whether the row has inline text, never the text: the text is read afterwards for the plans
        -- that print. The winning row is looked up by time and id for the plans that pass the rough filter only.
        t.has_inline_text,
        t.query_text_digest,
        svr.offset_minutes,
        svr.time_zone_id
    FROM newest_rows AS n
    CROSS JOIN svr
    LEFT JOIN LATERAL
    (
        SELECT
            q.query_text IS NOT NULL AS has_inline_text,
            q.query_text_digest
        FROM query_stats AS q
        WHERE q.server_id = $1
        AND   q.collection_time = n.newest_time
        AND   q.collection_id = n.newest_id
        LIMIT 1
    ) AS t ON TRUE
    -- The creation_time predicate is a rough filter only (#4821): the newest offset, an hour wider than the bound.
    -- The reader makes the exact compiled-before-the-window test on the converted time and keeps the first five,
    -- so this read has no LIMIT.
    WHERE TRUE
" + ParameterSensitivitySignature.PredicateSql("creation_time - make_interval(mins => svr.offset_minutes) <= $2 + interval '1 hour'", "    ") + @"
)
SELECT
    o.database_name,
    o.query_hash,
    o.query_plan_hash,
    o.execution_count,
    o.min_worker_time,
    o.max_worker_time,
    o.worker_ratio,
    o.grant_ratio,
    o.spill_divergence,
    -- Whether the row carries inline legacy text, false for a row that carries just a digest (#5361). This read
    -- runs before the reader's cap, so it comes back with every plan that passes the rough filter: neither the
    -- inline text nor a join to the text dimension may be resolved here for all of them to print five (#3902).
    -- The inline text of the plans that print is read by ParameterSensitiveInlineTextSql, and the dimension's
    -- text by digest (ParameterSensitiveTextSql), for those plans only; the reader takes the inline text first
    -- and the dimension's text otherwise, as the view's COALESCE did.
    o.has_inline_text,
    -- Appended after the older columns so their ordinals are untouched (#4821): the plan's local creation time
    -- and the newest snapshot's offset and zone, for the reader's conversion, then the text digest for the
    -- second read.
    o.creation_time AS creation_time_local,
    o.offset_minutes,
    o.time_zone_id,
    o.query_text_digest
FROM offenders AS o
ORDER BY o.worker_ratio DESC";

    /// <summary>
    /// The inline statement text of the parameter-sensitive plans the reader keeps (#5361), whole: the text
    /// <see cref="ParameterSensitiveSql"/> flags with <c>has_inline_text</c> but does not carry, because it runs
    /// before the reader's cap. Each plan's row is the one that read ranked: the newest row of the window with
    /// <c>delta_execution_count &gt; 0</c>, the newest by (collection_time, collection_id), the same row the ranking keeps,
    /// so a kept plan prints the text of the row it was ranked on, also when two rows share the newest time. <c>$1</c> to <c>$3</c> are the server and the window, <c>$4</c> to <c>$6</c> the kept plans'
    /// database, query hash and plan hash as three parallel arrays; a NULL part matches a NULL part, as the ranking's
    /// <c>PARTITION BY</c> groups it. The hash comparison also states <c>= ANY</c> so the (server_id, query_hash,
    /// collection_time) index serves the read. The text is the view's own <c>COALESCE</c> (#1767): the row's inline text, else
    /// the text dimension's for the row's digest, so a row whose text lives only in the dimension still returns it.
    /// <see cref="StatementPreview"/> judges and cuts the text (#5320).
    /// </summary>
    public const string ParameterSensitiveInlineTextSql = @"
SELECT DISTINCT ON (q.database_name, q.query_hash, q.query_plan_hash)
    q.database_name,
    q.query_hash,
    q.query_plan_hash,
    COALESCE(q.query_text, d.query_text) AS query_text
FROM query_stats AS q
LEFT JOIN query_text_dim AS d ON d.digest = q.query_text_digest
JOIN unnest($4::text[], $5::text[], $6::text[]) AS k(database_name, query_hash, query_plan_hash)
  ON  q.database_name  IS NOT DISTINCT FROM k.database_name
  AND q.query_hash      IS NOT DISTINCT FROM k.query_hash
  AND q.query_plan_hash IS NOT DISTINCT FROM k.query_plan_hash
WHERE q.server_id = $1
AND   q.collection_time >= $2
AND   q.collection_time <= $3
AND   q.delta_execution_count > 0
AND   (q.query_hash = ANY($5::text[]) OR q.query_hash IS NULL)
ORDER BY q.database_name, q.query_hash, q.query_plan_hash, q.collection_time DESC, q.collection_id DESC";

    /// <summary>
    /// The statement text of the parameter-sensitive plans the reader keeps, by digest (#3902, #4821): one
    /// dimension row per digest by primary key, so the read touches the digests it is given and nothing else.
    /// <see cref="ParameterSensitiveSql"/> runs before the reader's cap and so cannot resolve text itself
    /// without resolving it for every plan that passes its rough filter. <c>$1</c> is ONE <c>bytea[]</c> (the
    /// dimension's digest type): the digests <see cref="DigestsToResolve"/> picks. The text comes back whole and
    /// <see cref="StatementPreview"/> judges and cuts it (#5320): the reader takes the inline text when the row has it
    /// and this read's text otherwise, as the view's own <c>COALESCE</c> did.
    /// </summary>
    public const string ParameterSensitiveTextSql = @"
SELECT digest, query_text
FROM query_text_dim
WHERE digest = ANY($1)";

    /// <summary>
    /// The digests <see cref="ParameterSensitiveTextSql"/> is asked for (#4821): those of the kept rows whose inline
    /// text is NULL, each once. Inline text wins over the dimension's when it is not NULL, even when it is empty,
    /// exactly as the view's <c>COALESCE</c> did, so a row that has it needs no lookup; a row with neither inline
    /// text nor a digest has nothing to look up and reads as empty text. Two plans of one statement share a digest, and
    /// the reader hands over a new array for every row, so digests are compared by content.
    /// </summary>
    internal static IReadOnlyList<byte[]> DigestsToResolve(IEnumerable<(string? InlineText, byte[]? Digest)> keptRows)
    {
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var digests = new List<byte[]>();
        foreach (var (inlineText, digest) in keptRows)
        {
            if (inlineText is null && digest is not null && seen.Add(DigestKey(digest)))
                digests.Add(digest);
        }

        return digests;
    }

    /// <summary>
    /// A parameter-sensitive plan the reader kept, before its statement text is settled (#4821): the columns of
    /// <see cref="ParameterSensitiveSql"/> the drill-down prints, plus whether it has inline legacy text (the text
    /// itself is read after the cap, #5361) and the digest that <see cref="ParameterSensitiveTextSql"/> resolves for
    /// a row with no inline text.
    /// </summary>
    private sealed record ParameterSensitivePlan(
        string Database,
        string QueryHash,
        string QueryPlanHash,
        long ExecutionCount,
        long MinWorkerTimeUs,
        long MaxWorkerTimeUs,
        double WorkerRatio,
        double GrantRatio,
        bool SpillsOnSomeInputs,
        bool HasInlineText,
        byte[]? TextDigest,
        PlanKey Key,
        string? InlineText = null);

    /// <summary>
    /// A plan's identity in <see cref="ParameterSensitiveInlineTextSql"/> (#5361): the three raw column values, NULL
    /// kept as NULL (the printed record fields map NULL to empty text), compared ordinally.
    /// </summary>
    private readonly record struct PlanKey(string? Database, string? QueryHash, string? QueryPlanHash);

    /// <summary>
    /// Top parameter-sensitive plans behind a PARAMETER_SENSITIVITY finding.
    /// Re-runs Detector A's detection (standard analysis window) for the top 5 offenders.
    /// </summary>
    private async Task CollectParameterSensitiveQueries(AnalysisFinding finding, AnalysisContext context)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisDrillDown, context.CancellationToken);

        var windowStart = AsNaive(context.TimeRangeStart);
        using var cmd = new NpgsqlCommand(ParameterSensitiveSql, connection);
        cmd.CommandTimeout = DrillDownCommandTimeoutSeconds;
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(windowStart);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

        ServerClock? clock = null;
        var kept = new List<ParameterSensitivePlan>();
        /* Closed before the text read below: a connection runs one reader at a time. */
        await using (var reader = await cmd.ExecuteReaderAsync(context.CancellationToken))
        {
            while (await reader.ReadAsync(context.CancellationToken))
            {
                /* #4821: the compiled-before-the-window test on each plan's own converted creation time, then the cap.
                   Every row carries the same newest-snapshot zone and offset, so the clock is built once. */
                clock ??= ServerLocalTimes.ClockFrom(
                    reader.IsDBNull(12) ? null : reader.GetString(12),
                    reader.IsDBNull(11) ? null : reader.GetInt32(11));
                if (!ServerLocalTimes.CreatedByWindowStart(clock, reader.IsDBNull(10) ? null : reader.GetDateTime(10), windowStart))
                    continue;

                kept.Add(new ParameterSensitivePlan(
                    Database: reader.IsDBNull(0) ? "" : reader.GetString(0),
                    QueryHash: reader.IsDBNull(1) ? "" : reader.GetString(1),
                    QueryPlanHash: reader.IsDBNull(2) ? "" : reader.GetString(2),
                    ExecutionCount: reader.IsDBNull(3) ? 0L : Convert.ToInt64(reader.GetValue(3)),
                    MinWorkerTimeUs: reader.IsDBNull(4) ? 0L : Convert.ToInt64(reader.GetValue(4)),
                    MaxWorkerTimeUs: reader.IsDBNull(5) ? 0L : Convert.ToInt64(reader.GetValue(5)),
                    WorkerRatio: reader.IsDBNull(6) ? 0.0 : Convert.ToDouble(reader.GetValue(6)),
                    GrantRatio: reader.IsDBNull(7) ? 0.0 : Convert.ToDouble(reader.GetValue(7)),
                    SpillsOnSomeInputs: !reader.IsDBNull(8) && Convert.ToInt32(reader.GetValue(8)) == 1,
                    HasInlineText: !reader.IsDBNull(9) && reader.GetBoolean(9),
                    TextDigest: reader.IsDBNull(13) ? null : reader.GetFieldValue<byte[]>(13),
                    Key: new PlanKey(
                        reader.IsDBNull(0) ? null : reader.GetString(0),
                        reader.IsDBNull(1) ? null : reader.GetString(1),
                        reader.IsDBNull(2) ? null : reader.GetString(2))));
                if (kept.Count >= ParameterSensitiveMaxOffenders)
                    break;
            }
        }

        if (kept.Count == 0)
            return;

        /* #5361: the whole inline text of the plans that print, not of every plan the read above ranked (its window
           sort would have carried each row's text, up to 64 KB, to keep five). One read, only when a kept plan has
           inline text, on the same connection. A plan whose row is gone by now reads as having none and falls through
           to the digest below, as a row without inline text does. */
        var inlineText = kept.Any(p => p.HasInlineText)
            ? await ReadParameterSensitiveInlineTextAsync(
                connection, kept.Where(p => p.HasInlineText).Select(p => p.Key).Distinct().ToList(),
                windowStart, AsNaive(context.TimeRangeEnd), context.ServerId, context.CancellationToken)
            : new Dictionary<PlanKey, string>();
        kept = kept
            .Select(p => p with { InlineText = p.HasInlineText && inlineText.TryGetValue(p.Key, out var inline) ? inline : null })
            .ToList();

        /* #3902, #4821: statement text for the plans that print, not for every plan the read above returned. One
           read by digest, only when a kept row has a digest and no inline text, on the same connection. */
        var digests = DigestsToResolve(kept.Select(p => (InlineText: p.InlineText, Digest: p.TextDigest)));
        var dimensionText = digests.Count == 0
            ? new Dictionary<string, string>(StringComparer.Ordinal)
            : await ReadParameterSensitiveTextAsync(connection, digests, context.CancellationToken);

        finding.DrillDown!["parameter_sensitive_queries"] = kept.Select(p => (object)new
        {
            database = p.Database,
            query_hash = p.QueryHash,
            query_plan_hash = p.QueryPlanHash,
            execution_count = p.ExecutionCount,
            min_worker_time_us = p.MinWorkerTimeUs,
            max_worker_time_us = p.MaxWorkerTimeUs,
            worker_ratio = p.WorkerRatio,
            grant_ratio = p.GrantRatio,
            spills_on_some_inputs = p.SpillsOnSomeInputs,
            query_text = StatementPreview(SettledQueryText(p.InlineText, p.TextDigest, dimensionText))
        }).ToList();
    }

    /// <summary>
    /// Runs <see cref="ParameterSensitiveInlineTextSql"/> once for the kept plans, on the connection they were read on
    /// (#5361), and returns each plan's whole inline text. The plans travel as three parallel arrays, however many
    /// print; a NULL text (a row that lost its text since) is left out.
    /// </summary>
    private static async Task<Dictionary<PlanKey, string>> ReadParameterSensitiveInlineTextAsync(
        NpgsqlConnection connection, IReadOnlyList<PlanKey> plans, DateTime windowStart, DateTime windowEnd,
        int serverId, CancellationToken cancellationToken)
    {
        using var cmd = new NpgsqlCommand(ParameterSensitiveInlineTextSql, connection);
        cmd.CommandTimeout = DrillDownCommandTimeoutSeconds;
        cmd.Parameters.AddWithValue(serverId);
        cmd.Parameters.AddWithValue(windowStart);
        cmd.Parameters.AddWithValue(windowEnd);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = plans.Select(p => p.Database).ToArray() });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = plans.Select(p => p.QueryHash).ToArray() });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = plans.Select(p => p.QueryPlanHash).ToArray() });

        var text = new Dictionary<PlanKey, string>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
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
    /// The text the drill-down prints for a kept plan: the view's own <c>COALESCE</c>. Inline text wins when it is
    /// not NULL, even when empty; otherwise the dimension's text for the plan's digest; a digest with no dimension
    /// row yet, or no digest at all, reads as empty text rather than dropping the offender.
    /// </summary>
    internal static string SettledQueryText(string? inlineText, byte[]? digest, IReadOnlyDictionary<string, string> dimensionText) =>
        inlineText
        ?? (digest is not null && dimensionText.TryGetValue(DigestKey(digest), out var text) ? text : "");

    /// <summary>
    /// A digest's key in the text <see cref="ReadParameterSensitiveTextAsync"/> returns: its content, since the reader
    /// hands over a new array for every row.
    /// </summary>
    internal static string DigestKey(byte[] digest) => Convert.ToHexString(digest);

    /// <summary>
    /// Runs <see cref="ParameterSensitiveTextSql"/> once for <paramref name="digests"/>, on the connection the plans
    /// were read on (#4821), and returns each digest's text keyed by its hex form. The digests travel as ONE
    /// <c>bytea[]</c> parameter, however many plans print.
    /// </summary>
    private static async Task<Dictionary<string, string>> ReadParameterSensitiveTextAsync(
        NpgsqlConnection connection, IReadOnlyList<byte[]> digests, CancellationToken cancellationToken)
    {
        using var cmd = new NpgsqlCommand(ParameterSensitiveTextSql, connection);
        cmd.CommandTimeout = DrillDownCommandTimeoutSeconds;
        cmd.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea,
            Value = digests.ToArray()
        });

        var text = new Dictionary<string, string>(StringComparer.Ordinal);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            if (!reader.IsDBNull(1))
                text[DigestKey(reader.GetFieldValue<byte[]>(0))] = reader.GetString(1);
        }

        return text;
    }

    public static string RegressedQueriesSql => RegressedQueriesHead + RegressedQueriesRawMiddle + RegressedQueriesTail;

    /// <summary>
    /// A regressed-queries statement for a pass anchored at an instant (<c>AnalysisContext.AsOfUtc</c>): each read of Query
    /// Store snapshots also ends at <c>$4</c>, the window's end, which every variant already binds, so no snapshot stored
    /// after that instant is read. Throws when the statement carries none of the snapshot filters this ends.
    /// </summary>
    internal static string EndingAtTheWindow(string sql)
    {
        var bounded = sql
            .Replace("AND   collection_time >= $2 - interval '1 day'", "AND   collection_time >= $2 - interval '1 day' AND collection_time <= $4", StringComparison.Ordinal)
            .Replace("AND   collection_time >= $7", "AND   collection_time >= $7 AND collection_time <= $4", StringComparison.Ordinal)
            .Replace("AND   q.collection_time >= $7::timestamp", "AND   q.collection_time >= $7::timestamp AND q.collection_time <= $4::timestamp", StringComparison.Ordinal);
        return bounded.Length == sql.Length
            ? throw new InvalidOperationException("The regressed-queries statement has no snapshot filter to end at the window.")
            : bounded;
    }

    /// <summary>The columns the anchored table reads take from the late set (#11347): what the table twin's <c>plan_pairs</c> and the daily twin's live half read.</summary>
    private static readonly string[] s_regressedLateColumns =
    [
        "database_name", "query_id", "replica_role", "query_plan_hash", "plan_id", "query_hash", "query_text", "execution_count",
        "avg_cpu_time_us", "avg_duration_us", "last_execution_time", "first_execution_time"
    ];

    /// <summary>
    /// #11347: <paramref name="sql"/> (<see cref="RegressedQueriesTableSql"/>, or <see cref="RegressedQueriesDailySql"/> when
    /// <paramref name="days"/>) for a pass anchored at an instant, with the interval table's rows stored after the window's end
    /// ($4) read as raw's newest snapshot of the interval at or before it (<see cref="QueryStoreAsOfSplit"/>), as the fact it follows
    /// reads them (<c>PgFactCollector.PlanRegressionTableAsOfSql</c>). The rows stored at or before the end are bounded by
    /// <see cref="EndingAtTheWindow"/>, which the caller applies after this. Throws when the statement has no interval table half to split.
    /// </summary>
    internal static string SplittingAtTheWindow(string sql, bool days) =>
        days ? WithLateLookups(SplitTableHalves(sql, true)) : SplitTableHalves(sql, false);

    /// <summary>
    /// The daily twin's text and statement-hash lookups of the output rows read the interval table for the latest plan's group (the table twin's
    /// tail reads the text table instead, so it has none and is not passed here). A group whose rows were all
    /// stored after the end reads as raw's snapshot at the end (the late set), presented as stored at the end, so the bound that ends those
    /// lookups at the window keeps it. Throws when no lookup matches, as <see cref="SplitTableHalves"/> does for a missing anchor: a lookup that
    /// stopped matching would leave the late rows out of the text and the statement hash without a sign.
    /// </summary>
    private static string WithLateLookups(string sql)
    {
        var late = string.Join(", ", s_regressedLateColumns.Select(c => "l." + c));
        var table = string.Join(", ", s_regressedLateColumns.Select(c => "q0." + c));
        var withLookups = System.Text.RegularExpressions.Regex.Replace(
            sql,
            @"FROM query_store_interval_latest AS q(\r?\n\s+WHERE q\.server_id = \$1::integer\r?\n\s+AND   q\.database_name = t\.database_name)",
            m => "FROM (SELECT " + table + ", q0.server_id, q0.collection_time FROM query_store_interval_latest AS q0 UNION ALL SELECT " + late + ", $1::integer, $4::timestamp FROM late AS l) AS q" + m.Groups[1].Value,
            System.Text.RegularExpressions.RegexOptions.CultureInvariant);
        return string.Equals(withLookups, sql, StringComparison.Ordinal)
            ? throw new InvalidOperationException("The regressed-queries statement has no text or statement-hash lookup to read the late set.")
            : withLookups;
    }

    private static string SplitTableHalves(string sql, bool days)
    {
        var cols = s_regressedLateColumns;
        var text = sql.Replace("\r\n", "\n", StringComparison.Ordinal);

        static string Required(string statement, string old, string replacement)
        {
            var next = statement.Replace(old, replacement, StringComparison.Ordinal);
            return next == statement
                ? throw new InvalidOperationException("The regressed-queries statement has no interval table half to split at the window.")
                : next;
        }

        string Branch(string alias, string indent, string where) =>
            "SELECT " + string.Join(", ", cols.Select(c => alias + "." + c)) + "\n" + indent + "FROM query_store_interval_latest AS " + alias + "\n" + where;

        if (!days)
        {
            var late = QueryStoreAsOfSplit.LateCte(
                "v_query_store_stats", "query_store_interval_latest", cols, false, "$1", "$4",
                "last_execution_time >= $2 AND first_execution_time >= $7 AND ($5::text[] IS NULL OR (database_name = ANY($5::text[]) AND query_id = ANY($6::bigint[])))",
                "s.execution_type_desc = 'Regular' AND s.last_execution_time >= $2 AND s.collection_time >= $7");
            var withLate = Required(text, "plan_pairs AS\n(\n    -- #3953: the table twin.", late + ",\nplan_pairs AS\n(\n    -- #3953: the table twin.");
            return Required(withLate,
                "    FROM query_store_interval_latest\n    WHERE server_id = $1\n    AND   last_execution_time >= $2\n    AND   collection_time >= $7\n    AND   first_execution_time >= $7\n",
                "    FROM\n    (\n        " + Branch("t", "        ",
                    "        WHERE server_id = $1\n        AND   last_execution_time >= $2\n        AND   collection_time >= $7\n        AND   first_execution_time >= $7\n")
                + "        UNION ALL\n        SELECT " + string.Join(", ", cols) + "\n        FROM late\n    ) AS q\n    WHERE TRUE\n");
        }

        var lateDays = QueryStoreAsOfSplit.LateCte(
            "v_query_store_stats", "query_store_interval_latest", cols, false, "$1", "$4",
            "last_execution_time >= $2::timestamp AND first_execution_time >= $9::timestamp AND (database_name, query_id) IN (SELECT database_name, query_id FROM offender)",
            "s.execution_type_desc = 'Regular' AND s.last_execution_time >= $2::timestamp AND s.collection_time >= $7::timestamp");
        var daysWithLate = Required(text, "plan_pairs AS\n(\n    -- #5794: built days", lateDays + ",\nplan_pairs AS\n(\n    -- #5794: built days");
        return Required(daysWithLate,
            "            SELECT q.*\n            FROM query_store_interval_latest AS q\n            WHERE q.server_id = $1::integer\n            AND   q.database_name = o.database_name\n            AND   q.query_id = o.query_id\n            AND   q.last_execution_time >= $2::timestamp\n            AND   q.collection_time >= $7::timestamp\n            AND   q.first_execution_time >= $9::timestamp\n",
            "            SELECT q.*\n            FROM\n            (\n                " + Branch("q", "                ",
                "                WHERE q.server_id = $1::integer\n                AND   q.database_name = o.database_name\n                AND   q.query_id = o.query_id\n                AND   q.last_execution_time >= $2::timestamp\n                AND   q.collection_time >= $7::timestamp\n                AND   q.first_execution_time >= $9::timestamp\n")
            + "                UNION ALL\n                SELECT " + string.Join(", ", cols.Select(c => "l." + c)) + "\n                FROM late AS l\n                WHERE l.database_name = o.database_name\n                AND   l.query_id = o.query_id\n            ) AS q\n");
    }

    /// <summary>
    /// The regressed-queries read over the latest-snapshot interval table (#3953): <see cref="RegressedQueriesSql"/>
    /// with its <c>deduped</c> CTE, <c>ROW_NUMBER</c> and <c>rn = 1</c> gone and <c>plan_dedup</c> reading
    /// <c>query_store_interval_latest</c>. The head (the de-skew and PSP signature) and the tail (<c>latest</c> down)
    /// are shared constants, so the two cannot drift. It runs when the fact read the table this pass
    /// (<see cref="AnalysisContext.PlanRegressionReadsIntervalTable"/>), so it reproduces what the fact reported.
    /// </summary>
    public static string RegressedQueriesTableSql => RegressedQueriesHead + RegressedQueriesTableMiddle + RegressedQueriesTail;

    /// <summary>The de-skew and PSP-signature CTEs, shared by both regressed-queries reads (#3953 split).</summary>
    private static string RegressedQueriesHead => @"
WITH newest AS
(
    -- The newest snapshot's zone id and offset from the SAME server_properties row (#4821), handed back on every
    -- output row. Detector A's creation_time is the monitored server's local wall clock and the window bound is
    -- naive UTC, so the reader converts the plan-cache signature's creation time through the server's ServerClock --
    -- the zone where the snapshot reports one, its fixed offset otherwise -- rather than subtracting one offset in
    -- SQL, which put a plan compiled before the zone's last daylight saving change an hour off. svr below is
    -- exactly one row even when server_properties has not been collected yet: offset 0 and no zone, which is UTC.
    SELECT sp.utc_offset_minutes, sp.time_zone_id
    FROM server_properties AS sp
    WHERE sp.server_id = $1
    AND   sp.utc_offset_minutes IS NOT NULL
    ORDER BY sp.collection_time DESC
    LIMIT 1
),
svr AS
(
    SELECT
        COALESCE((SELECT utc_offset_minutes FROM newest), 0) AS offset_minutes,
        (SELECT time_zone_id FROM newest) AS time_zone_id
),
psp_signature AS
(
    -- #2138 gap 3: the PARAMETER_SENSITIVITY detector's EXACT firing signature (same floors, same
    -- ratio, same analysis window) reduced to the (database, query_hash) set it would report. Using
    -- the detector's own thresholds is what keeps the flag honest: a query flagged here IS one the
    -- detector counts when it fires, never a looser lookalike. Grant/spill divergence stay metadata
    -- on the PSP side — they do not fire the detector alone, so they do not fire this flag alone.
    -- #4821: the detector's compiled-before-the-window test is the reader's, on a converted time. The SQL keeps
    -- the newest offset as a rough filter an hour wider than the bound and hands back the EARLIEST creation_time
    -- (the server's local wall clock) among the plans that carry the signature: a plan compiled before the
    -- window exists exactly when the earliest one was.
    SELECT
        database_name,
        query_hash,
        MIN(creation_time) AS creation_time_local
    FROM
    (
        SELECT
            database_name,
            query_hash,
            query_plan_hash,
            execution_count,
            creation_time,
            min_worker_time,
            max_worker_time,
            ROW_NUMBER() OVER
            (
                PARTITION BY database_name, query_hash, query_plan_hash
                ORDER BY collection_time DESC
            ) AS rn
        FROM v_query_stats
        WHERE server_id = $1
        AND   collection_time >= $3
        AND   collection_time <= $4
        AND   delta_execution_count > 0
    ) AS latest_cache, svr
    WHERE rn = 1
" + ParameterSensitivitySignature.PredicateSql("creation_time - make_interval(mins => svr.offset_minutes) <= $3 + interval '1 hour'", "    ") + @"
    GROUP BY database_name, query_hash
),
";

    /// <summary>The raw read's dedup and <c>plan_dedup</c> over it, byte-identical to the pre-#3953 text.</summary>
    private const string RegressedQueriesRawMiddle = @"deduped AS
(
    -- LOAD-BEARING (correctness, not just perf): query_store_stats rows are CUMULATIVE per-Query-Store-
    -- interval snapshots. The QueryStoreCollector is incremental and re-fetches the OPEN interval every
    -- cycle as its last_execution_time advances (WHERE last_execution_time > watermark), so the SAME
    -- interval (same first_execution_time) is collected repeatedly with a GROWING execution_count. Keep
    -- only the LATEST snapshot per interval; summing the accumulating snapshots would multiply-count
    -- executions and corrupt the execution_count-weighted cpu/duration averages.
    --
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
            ORDER BY collection_time DESC, execution_count DESC
        ) AS rn
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   execution_type_desc = 'Regular'
    AND   last_execution_time >= $2
    -- Chunk-exclusion bound. collection_time >= last_execution_time ALWAYS (a row is collected AFTER the
    -- interval's last execution), so last_execution_time >= $2 provably implies this; the 1-day slack is
    -- safety. query_store_stats is a hypertable partitioned on collection_time, so this lets TimescaleDB
    -- exclude whole chunks instead of decompress-then-filter as retained history grows.
    AND   collection_time >= $2 - interval '1 day'
    -- #3902: the PLAN_REGRESSION fact's offenders when the fact ran this pass ($5/$6, from
    -- AnalysisContext.PlanRegressionOffenders), otherwise every query ($5 NULL). The top five this read
    -- returns are the head of the ranking the fact has already computed -- the same detection over the same
    -- window -- so deduplicating the server's whole slice again to find them was the pass's most expensive
    -- read run twice. The fact groups its rows by (plan_id, query_plan_hash) and sums the plan_ids of a hash,
    -- and this read sums the rows of a hash, so both cost the same hash groups, a plan_id that carries two
    -- hashes included (#10260). The arrays are
    -- matched independently, which admits every pairing of the listed databases and query ids: a superset
    -- of the offenders, never a subset.
    AND   ($5::text[] IS NULL OR (database_name = ANY($5::text[]) AND query_id = ANY($6::bigint[])))
    /*SEC*/
),
plan_pairs AS
(
    -- The DISTINCT intervals (rn = 1) summed per (query_id, plan_id, plan hash): the only read of the source below the dedup. plan_dedup recombines it per hash, and the
    -- best plan's force target is picked from it (plan_pick), so the source is read once for both. The sums are exact (bigint products summed as numeric), so recombining
    -- them gives the figures a direct sum per hash gives.
    -- #10260: a NULL hash is not a plan to compare, as in the fact's plan_dedup (PgFactCollector.QueryPerf.cs).
    SELECT
        database_name,
        query_id,
        replica_role,
        query_plan_hash,
        plan_id,
        -- #11408: query_hash is not in the grain, so a plan key (database, query_id, plan_id, replica, plan hash) is one row, as the fact's plan_agg
        -- takes it: the one hash its rows carry, NULL when they carry two or more or a NULL one. The moving CTE below keys such a query by
        -- (database, query_id, replica) alone.
        CASE WHEN COUNT(query_hash) = COUNT(*) AND MIN(query_hash) = MAX(query_hash) THEN MIN(query_hash) END AS query_hash,
        any_value(query_text) AS query_text,
        SUM(execution_count) AS execs,
        SUM(avg_cpu_time_us * execution_count) AS cpu_us_sum,
        SUM(avg_duration_us * execution_count) AS dur_us_sum,
        MAX(last_execution_time) AS last_exec,
        -- #11408: the hash the parameter-sensitivity lookup reads, apart from the one the compare keys by (a moving query has a NULL one there):
        -- the newest non-NULL hash of the pair by last run, then the hash as the tie-break, as the daily read takes it from the newest stored row.
        (array_agg(query_hash ORDER BY last_execution_time DESC NULLS LAST, query_hash DESC) FILTER (WHERE query_hash IS NOT NULL))[1] AS lookup_hash
    FROM deduped
    WHERE rn = 1
    AND   query_plan_hash IS NOT NULL
    GROUP BY database_name, query_id, replica_role, query_plan_hash, plan_id
),
moving AS
(
    -- #11408: the queries whose statement hash moves, as the fact's moving CTE reads them (PgFactCollector.QueryPerf.cs says why).
    SELECT DISTINCT
        database_name AS mv_database_name,
        query_id AS mv_query_id,
        replica_role AS mv_replica_role
    FROM plan_pairs
    WHERE query_hash IS NULL
),
plan_dedup AS
(
    -- Per (query_id, plan hash), the weighted average of the pairs above, which is the direct execution_count-weighted average. MAX(plan_id) carries
    -- the most recently observed plan_id in the hash forward (newer plans are less likely evicted by
    -- Query Store retention; any plan_id sharing the hash forces the same execution shape).
    -- #11408: a moving query has a NULL hash on every row, so it is one query. The join is an equality on database and query_id with the replica
    -- NULL-safe as a filter, as in the fact's plan_dedup.
    SELECT
        p.database_name,
        p.query_id,
        p.replica_role,
        p.query_plan_hash,
        MAX(p.plan_id) AS plan_id,
        CASE WHEN m.mv_query_id IS NULL THEN p.query_hash END AS query_hash,
        any_value(p.query_text) AS query_text,
        SUM(p.execs) AS execs,
        SUM(p.cpu_us_sum)::DOUBLE PRECISION / NULLIF(SUM(p.execs), 0) AS cpu_per_exec,
        SUM(p.dur_us_sum)::DOUBLE PRECISION / NULLIF(SUM(p.execs), 0) AS dur_per_exec,
        MAX(p.last_exec) AS last_exec,
        -- #11408: the newest non-NULL lookup hash of the group's pairs by last run, then the hash as the tie-break: the hash the parameter-sensitivity
        -- lookup reads for the plan the group stands for. A group of a hashed query carries its one hash.
        (array_agg(p.lookup_hash ORDER BY p.last_exec DESC NULLS LAST, p.lookup_hash DESC) FILTER (WHERE p.lookup_hash IS NOT NULL))[1] AS lookup_hash
    FROM plan_pairs AS p
    LEFT JOIN moving AS m
      ON  m.mv_database_name = p.database_name
      AND m.mv_query_id = p.query_id
      AND m.mv_replica_role IS NOT DISTINCT FROM p.replica_role
    GROUP BY p.database_name, p.query_id, CASE WHEN m.mv_query_id IS NULL THEN p.query_hash END, p.replica_role, p.query_plan_hash
    HAVING SUM(p.execs) >= 25
),
";

    /// <summary>The table twin's <c>plan_dedup</c>.</summary>
    private const string RegressedQueriesTableMiddle = @"plan_pairs AS
(
    -- #3953: the table twin. query_store_interval_latest already holds each interval's latest snapshot (the raw
    -- twin's deduped CTE and its rn = 1), so this aggregates it directly, with the same predicates and #3902's
    -- offender filter moved over unchanged. $7 is the raw twin's $2 - interval '1 day', bound bare (#2387), on
    -- collection_time as there and on the table's partitioning column, which last_execution_time >= $2 implies
    -- because one Query Store interval spans at most a day.
    -- The intervals summed per (query_id, plan_id, plan hash): the only read of the table. plan_dedup recombines it per hash, and the
    -- best plan's force target is picked from it (plan_pick), so the table is read once for both. The sums are exact (bigint products
    -- summed as numeric), so recombining them gives the figures a direct sum per hash gives.
    SELECT
        database_name,
        query_id,
        replica_role,
        query_plan_hash,
        plan_id,
        -- #11408: query_hash is not in the grain, so a plan key (database, query_id, plan_id, replica, plan hash) is one row, as the fact's plan_agg
        -- takes it: the one hash its rows carry, NULL when they carry two or more or a NULL one. The moving CTE below keys such a query by
        -- (database, query_id, replica) alone.
        CASE WHEN COUNT(query_hash) = COUNT(*) AND MIN(query_hash) = MAX(query_hash) THEN MIN(query_hash) END AS query_hash,
        any_value(query_text) AS query_text,
        SUM(execution_count) AS execs,
        SUM(avg_cpu_time_us * execution_count) AS cpu_us_sum,
        SUM(avg_duration_us * execution_count) AS dur_us_sum,
        MAX(last_execution_time) AS last_exec,
        -- #11408: the hash the parameter-sensitivity lookup reads, as in the raw twin's plan_pairs.
        (array_agg(query_hash ORDER BY last_execution_time DESC NULLS LAST, query_hash DESC) FILTER (WHERE query_hash IS NOT NULL))[1] AS lookup_hash
    FROM query_store_interval_latest
    WHERE server_id = $1
    AND   last_execution_time >= $2
    AND   collection_time >= $7
    AND   first_execution_time >= $7
    AND   ($5::text[] IS NULL OR (database_name = ANY($5::text[]) AND query_id = ANY($6::bigint[])))
    -- #10260: a NULL hash is not a plan to compare, as in the fact's plan_dedup (PgFactCollector.QueryPerf.cs).
    AND   query_plan_hash IS NOT NULL
    /*SEC*/
    GROUP BY database_name, query_id, replica_role, query_plan_hash, plan_id
),
moving AS
(
    -- #11408: the queries whose statement hash moves, as the fact's moving CTE reads them (PgFactCollector.QueryPerf.cs says why).
    SELECT DISTINCT
        database_name AS mv_database_name,
        query_id AS mv_query_id,
        replica_role AS mv_replica_role
    FROM plan_pairs
    WHERE query_hash IS NULL
),
plan_dedup AS
(
    -- Per (query_id, plan hash), the weighted average of the pairs above, which is the direct execution_count-weighted average. MAX(plan_id) carries
    -- the most recently observed plan_id in the hash forward (newer plans are less likely evicted by
    -- Query Store retention; any plan_id sharing the hash forces the same execution shape).
    -- #11408: a moving query has a NULL hash on every row, so it is one query. The join is an equality on database and query_id with the replica
    -- NULL-safe as a filter, as in the fact's plan_dedup.
    SELECT
        p.database_name,
        p.query_id,
        p.replica_role,
        p.query_plan_hash,
        MAX(p.plan_id) AS plan_id,
        CASE WHEN m.mv_query_id IS NULL THEN p.query_hash END AS query_hash,
        any_value(p.query_text) AS query_text,
        SUM(p.execs) AS execs,
        SUM(p.cpu_us_sum)::DOUBLE PRECISION / NULLIF(SUM(p.execs), 0) AS cpu_per_exec,
        SUM(p.dur_us_sum)::DOUBLE PRECISION / NULLIF(SUM(p.execs), 0) AS dur_per_exec,
        MAX(p.last_exec) AS last_exec,
        -- #11408: the newest non-NULL lookup hash of the group's pairs by last run, then the hash as the tie-break: the hash the parameter-sensitivity
        -- lookup reads for the plan the group stands for. A group of a hashed query carries its one hash.
        (array_agg(p.lookup_hash ORDER BY p.last_exec DESC NULLS LAST, p.lookup_hash DESC) FILTER (WHERE p.lookup_hash IS NOT NULL))[1] AS lookup_hash
    FROM plan_pairs AS p
    LEFT JOIN moving AS m
      ON  m.mv_database_name = p.database_name
      AND m.mv_query_id = p.query_id
      AND m.mv_replica_role IS NOT DISTINCT FROM p.replica_role
    GROUP BY p.database_name, p.query_id, CASE WHEN m.mv_query_id IS NULL THEN p.query_hash END, p.replica_role, p.query_plan_hash
    HAVING SUM(p.execs) >= 25
),
";

    /// <summary>Everything from <c>latest</c> down, shared by both regressed-queries reads.</summary>
    private const string RegressedQueriesTail = @"latest AS
(
    -- The most recently executed plan per query. DISTINCT ON instead of the old self-referential rank,
    -- so plan_dedup is materialized ONCE rather than the whole pipeline running twice (once per side).
    -- Per REPLICA as well as per query: a regression means this replica's current plan is worse than the
    -- best plan this replica has run, never a cross-replica comparison of two different workloads.
    -- DISTINCT ON groups NULL replica_role rows together (it is a grouping, not an equality test), so
    -- non-AG servers behave exactly as before. A plan with no time is the oldest (NULLS LAST), and a tie breaks on the hash, as in the fact read.
    SELECT DISTINCT ON (database_name, query_id, query_hash, replica_role) *
    FROM plan_dedup
    ORDER BY database_name, query_id, query_hash, replica_role, last_exec DESC NULLS LAST, query_plan_hash DESC
),
cheapest AS
(
    -- The cheapest (best) plan per query by cpu-per-exec, on the same replica, a tie broken on the hash as in the fact read.
    SELECT DISTINCT ON (database_name, query_id, query_hash, replica_role) *
    FROM plan_dedup
    ORDER BY database_name, query_id, query_hash, replica_role, cpu_per_exec ASC, query_plan_hash
),
scored AS
(
    SELECT
        l.database_name,
        l.query_id,
        l.query_plan_hash AS latest_plan_hash,
        l.cpu_per_exec AS latest_cpu,
        l.dur_per_exec AS latest_dur,
        b.query_plan_hash AS best_plan_hash,
        b.plan_id AS best_plan_id,
        b.cpu_per_exec AS best_cpu,
        b.dur_per_exec AS best_dur,
        -- #3953: when the best plan last ran. With the interval table the window really reaches 14 days, so a
        -- best plan can be up to two weeks old; the operator text states its age and the unattended force bot
        -- gates on it (ForcePlanBotPolicy.MaxBestPlanAgeDays).
        b.last_exec AS best_plan_last_seen,
        -- #2138: the SAME CPU-primary scoring as the PLAN_REGRESSION fact (PgFactCollector.QueryPerf.cs,
        -- where the rationale lives). The drill-down must agree with the fact that displays it: under the
        -- old GREATEST a duration-only regression could appear here that the fact never counted.
        CASE
            WHEN l.cpu_per_exec / NULLIF(b.cpu_per_exec, 0) >= 2
                THEN l.cpu_per_exec / NULLIF(b.cpu_per_exec, 0)
            WHEN l.dur_per_exec / NULLIF(b.dur_per_exec, 0) >= 4
             AND l.cpu_per_exec / NULLIF(b.cpu_per_exec, 0) >= 1.25
                THEN l.dur_per_exec / NULLIF(b.dur_per_exec, 0) / 2
        END AS regression_factor,
        -- #2150: text lives in collect.query_store_text now, keyed on (server, database, query_id) — the
        -- grain `latest` is already at — so it resolves with the keyed join below rather than being carried
        -- up through any_value(). l.query_text stays as the fallback: it is where text lived before the
        -- cutover, so history collected earlier still shows a statement instead of an empty drill-down.
        COALESCE(x.query_sql_text, l.query_text) AS query_text,
        l.replica_role,
        l.query_hash,
        l.execs * l.cpu_per_exec AS latest_total_cpu_us,
        -- #7417: the CPU the regression lost, the PLAN_REGRESSION fact's ranking key (PlanRegressionRanking). The force
        -- statement is built from the rows of this read in order, so it must rank them the way the fact does.
        " + PerformanceMonitor.Analysis.PlanRegressionRanking.LostCpuExpressionSql + @" AS lost_cpu_us,
        -- #2138 gap 3: does this regressed query ALSO carry the parameter-sensitivity signature in the
        -- plan cache? Keyed on (database, query_hash) — the hash bridges Query Store and the cache.
        -- Steers the force-plan remediation's caution text; the future bot never auto-forces on true.
        -- #4821: this hands back the signature's earliest creation_time (NULL when the query carries no
        -- signature) and the reader decides compiled-before-the-window on the converted time, so the flag
        -- is the reader's. psp_signature has one row per key, so the subquery returns at most one.
        (
            SELECT p.creation_time_local
            FROM psp_signature AS p
            WHERE p.database_name = l.database_name
            -- #11408: the lookup hash, not the one the compare keys by: a moving query has a NULL one there and keeps its flag.
            AND   p.query_hash = l.lookup_hash
        ) AS parameter_sensitivity_creation_time_local
    FROM latest AS l
    JOIN cheapest AS b
      ON  b.database_name = l.database_name
      AND b.query_id = l.query_id
      -- IS NOT DISTINCT FROM, never = (and never USING, which is an equi-join): replica_role is NULL on
      -- every standalone server, every non-AG server and everything below SQL Server 2022, and NULL = NULL
      -- is UNKNOWN — matching on it with = would join nothing and silently empty this drill-down for the
      -- overwhelming majority of installs. The NULL-safe operator groups those rows as DISTINCT ON does.
      AND b.replica_role IS NOT DISTINCT FROM l.replica_role
      -- #10262: and the same statement, NULL-safe for the same reason. A query_id renumbered after a Query Store clear holds two.
      AND b.query_hash IS NOT DISTINCT FROM l.query_hash
    -- #2150 text resolution (see the projection). LEFT, so a query whose text has not been fetched yet
    -- still reports its regression; one row per key by primary key, so no fan-out and none of the
    -- aggregates above are affected.
    LEFT JOIN query_store_text AS x
      ON  x.server_id = $1
      AND x.database_name = l.database_name
      AND x.query_id = l.query_id
      -- #10262: as the fact's text join. After a renumbering the text row holds the newer statement, so a row of another known statement
      -- hash takes no text from it.
      AND (x.query_hash IS NULL OR l.query_hash IS NULL OR x.query_hash = l.query_hash)
    WHERE l.query_plan_hash <> b.query_plan_hash
),
top_five AS
(
SELECT *
FROM scored
WHERE regression_factor >= 2
AND   latest_total_cpu_us >= 10000000
-- #7417: the fact's lost-CPU floor on the CPU path, and its order. The first row is the fact's lead offender.
AND   " + PerformanceMonitor.Analysis.PlanRegressionRanking.LostCpuFloorSql + @"
-- #10262: the fact's statements only (RegressedQueriesStatementFilterSql, bound by the reader), before the LIMIT.
AND   " + StatementFilterPlaceholder + @"
-- #6548: SQL Server own housekeeping statements are not application code; left out before the LIMIT, as the PLAN_REGRESSION fact does.
AND   NOT EXISTS (SELECT 1 FROM query_store_text AS x
                      WHERE x.server_id = $1
                        AND x.database_name = scored.database_name
                        AND x.query_id = scored.query_id
                        AND (lower(x.query_sql_text) ~ '" + PerformanceMonitor.Common.InternalStatements.LowerTextPattern + @"'
                          -- #6665: or the monitor's own statement (its collector-side drop never fires on Darling)
                          OR " + PerformanceMonitor.Darling.Storage.QueryStoreSelfStatement.SelfOfStoredText + @"))
-- #9353: then the row's own key, as the fact's statement ends, so rows that tie on both keys come out in one order and the same five stay.
ORDER BY " + PerformanceMonitor.Analysis.PlanRegressionRanking.OrderBySql + @", database_name, query_id, query_hash NULLS LAST, replica_role NULLS LAST
LIMIT 5
),
" + RegressedQueriesPlanPick + @"
SELECT
    t.database_name,
    t.query_id,
    t.latest_plan_hash,
    t.latest_cpu,
    t.latest_dur,
    t.best_plan_hash,
    " + RegressedQueriesBestPlanIdSql + @" AS best_plan_id,
    t.best_cpu,
    t.best_dur,
    t.regression_factor,
    t.query_text,
    t.replica_role,
    t.parameter_sensitivity_creation_time_local,
    t.best_plan_last_seen,
    (SELECT offset_minutes FROM svr) AS offset_minutes,
    (SELECT time_zone_id FROM svr) AS time_zone_id,
    " + RegressedQueriesBestPlanForceableSql + @" AS best_plan_forceable,
    " + RegressedQueriesBestPlanWithheldSql + @" AS best_plan_withheld_reason,
    COALESCE(pick.reused, FALSE) AS best_plan_id_shared
FROM top_five AS t
" + RegressedQueriesBestPlanJoin + @"
-- #9353: the top five's tail again, so the rows leave in the order the five were cut by.
ORDER BY " + PerformanceMonitor.Analysis.PlanRegressionRanking.OrderBySql + @", t.database_name, t.query_id, t.query_hash NULLS LAST, t.replica_role NULLS LAST";

    /// <summary>
    /// The force target of the best plan, picked for the five output rows only, from the pairs the route's own source was already read into
    /// (#10260). plan_dedup keeps one plan_id per hash group (the newest id, <c>MAX(plan_id)</c>), which is a wrong target when that id is
    /// also the id of another hash group of the query: Query Store renumbers its ids from the start after a clear, a restore or a drop and
    /// recreate of a same-named database, so one plan_id can stand for two plans in the window, and a force by that id names the plan the id
    /// holds now, not the best plan. <c>plan_pick</c> takes the (plan_id, hash) pairs of the five rows' queries on the replica each row was
    /// measured on from <c>plan_pairs</c>, one grouped read joined once for the five (the source is not read again, so the lookup costs
    /// nothing at the source), and takes a plan_id of the best hash that no other hash group holds, the one whose hash group was seen
    /// newest first (ids restart from 1, so the live generation is the newest), and not one whose plan map hash is known and differs from
    /// the best hash (the map holds the hash the id has now). When none remains there is no force target: <c>best_plan_id</c> is 0,
    /// <c>best_plan_forceable</c> false, and <c>best_plan_withheld_reason</c> says whether the id is held by another hash group
    /// (<c>plan_id_reused</c>) or the map names another hash for it (<c>plan_hash_moved</c>). A best hash with no <c>plan_pick</c> row has no
    /// confirmed id either: <c>best_plan_id</c> is 0, not forceable, reason <c>plan_id_unconfirmed</c>, as in Lite's drill-down. plan_dedup and
    /// plan_pick read the same <c>plan_pairs</c>, which a statement computes once, so that case is a guard, not a path rows reach.
    /// </summary>
    private const string RegressedQueriesPlanPick = @"plan_pick AS
(
    SELECT
        g.database_name,
        g.query_id,
        g.row_query_hash,
        g.replica_role,
        COUNT(*) AS hash_groups,
        (array_agg(g.plan_id ORDER BY g.last_seen DESC NULLS LAST, g.plan_id DESC) FILTER (WHERE g.plan_hashes = 1 AND NOT g.moved))[1] AS plan_id,
        COALESCE(bool_or(g.plan_hashes > 1), FALSE) AS reused
    FROM
    (
        -- #10262: a row is one statement (query_hash) of its query_id, so its candidates are that statement's pairs. The shared-id count
        -- is over every statement of the query_id, per output row: the stored plan is one per plan_id, and a renumbered plan_id can stand
        -- for both statements.
        SELECT
            p.database_name,
            p.query_id,
            t.query_hash AS row_query_hash,
            p.query_hash,
            p.replica_role,
            p.plan_id,
            p.query_plan_hash,
            p.last_exec AS last_seen,
            t.best_plan_hash,
            COUNT(p.query_plan_hash) OVER (PARTITION BY t.query_hash, p.database_name, p.query_id, p.replica_role, p.plan_id) AS plan_hashes,
            (m.plan_hash IS NOT NULL AND upper(m.plan_hash) <> upper(p.query_plan_hash)) AS moved
        FROM top_five AS t
        JOIN plan_pairs AS p
          ON  p.database_name = t.database_name
          AND p.query_id = t.query_id
          AND p.replica_role IS NOT DISTINCT FROM t.replica_role
        LEFT JOIN query_store_plan_map AS m
          ON  m.server_id = $1
          AND m.database_name = p.database_name
          AND m.plan_id = p.plan_id
    ) AS g
    WHERE g.query_plan_hash = g.best_plan_hash
    -- #11408: a row with a NULL hash is a moving query, which takes every pair of its (database, query, replica).
    AND   (g.row_query_hash IS NULL OR g.query_hash = g.row_query_hash)
    GROUP BY g.database_name, g.query_id, g.row_query_hash, g.replica_role
)";

    internal const string RegressedQueriesBestPlanJoin = @"LEFT JOIN plan_pick AS pick
  ON  pick.database_name = t.database_name
  AND pick.query_id = t.query_id
  AND pick.row_query_hash IS NOT DISTINCT FROM t.query_hash
  AND pick.replica_role IS NOT DISTINCT FROM t.replica_role";

    internal const string RegressedQueriesBestPlanIdSql = "COALESCE(pick.plan_id, 0)";

    internal const string RegressedQueriesBestPlanForceableSql = "(pick.plan_id IS NOT NULL)";

    internal const string RegressedQueriesBestPlanWithheldSql =
        "CASE WHEN pick.plan_id IS NULL THEN CASE WHEN COALESCE(pick.hash_groups, 0) = 0 THEN 'plan_id_unconfirmed' WHEN pick.reused THEN 'plan_id_reused' ELSE 'plan_hash_moved' END END";

    /// <summary>
    /// The regressed-queries read over the per-day totals for the closed days and the interval table for the rest (#5794):
    /// <see cref="RegressedQueriesTableSql"/> with its <c>plan_dedup</c> split the way <c>PgFactCollector.PlanRegressionDailySql</c>
    /// splits the fact's read (#5448, #5812). $1 to $7 as in <see cref="RegressedQueriesTableSql"/>, then $8 the built days
    /// (<see cref="PlanRegressionDaily.BuiltDaysSql"/>, date[]), $9 the live floor
    /// (<c>PgFactCollector.PlanRegressionLiveFloorWithWatermarks</c>) and $10 each built day's watermark (timestamp[], aligned
    /// with $8). $8 to $10 come from the same REPEATABLE READ snapshot as this read (see <see cref="CollectRegressedQueries"/>).
    ///
    /// <para><b>Why.</b> The table twin's <c>plan_dedup</c> reads every row of every offender from every daily partition of
    /// <c>query_store_interval_latest</c> in the 14-day window, plus the legacy partition: about 5,300 rows for 20 offenders on
    /// one production server, each one a random heap read. When those pages are cold (the statement runs once per pass per
    /// server, 30 minutes apart, so it mostly is) that read took 0.8 s to 1.8 s on its own, and its hourly mean ran 1.5 s at the
    /// median server and 5.8 s at p90. A built day holds about one row per plan per day instead of about 24 interval rows, and
    /// its unique key leads (server_id, day, database_name, query_id), so the closed days cost about 700 rows by key and only
    /// the open part of the window is read from the interval table. Measured on the same server: 807 ms to 68 ms cold, and
    /// about equal warm (58 ms to 68 ms, mostly planning).</para>
    ///
    /// <para><b>The same rows.</b> Sums recombine exactly (the totals are exact integer sums, numeric), so the per-exec
    /// averages, MAX(plan_id) and MAX(last_exec) of each plan-hash group are the table twin's. The two routes can part only for
    /// a snapshot collected more than a day before its interval's last execution, the case the fact's daily read already
    /// accepts. <c>query_hash</c> and the fallback <c>query_text</c> are not in the totals, so they are looked up for the five
    /// output rows only, in the latest plan's group over the table twin's bounds: the hash from that group's newest row, the
    /// text from any row of it. The table twin takes <c>any_value()</c> of each over the group. They can differ only where one
    /// group's rows carry two hashes or two texts, and a Query Store query_id has one statement and one hash, so within
    /// one (query_id, plan hash) group they agree; a NULL on some rows is skipped by both.</para>
    ///
    /// <para><b>One real difference: pairs, not two lists.</b> The table twin matches an offender as
    /// <c>database_name = ANY($5) AND query_id = ANY($6)</c>, two lists tested separately, so with (dbA, 7) and (dbB, 9) on the
    /// list it also admits the cross pairs (dbA, 9) and (dbB, 7). Query ids are numbered per database, so on a server with
    /// many similar databases those collisions are real. This read matches exact (database, query_id) pairs, so it returns
    /// the offenders and never a cross pair, and it can return fewer rows than the table twin for the same list. The pairs
    /// are the right set: an offender the fact excluded must not reach a force (#5630), and a cross pair would bypass that
    /// rule. The table twin keeps its old match (it is the fallback, and its plan depends on it, #5957), so a pass that falls
    /// back can still show a cross pair. <c>PlanRegressionDrillDownDailyParityLiveTests</c> seeds one and pins both.</para>
    ///
    /// <para><b>The offender pairs.</b> The live half drives the interval table per (database, query_id) pair through an
    /// explicit LATERAL, so each pair is one seek of <see cref="QueryStoreBackgroundIndexes.LatestDatabaseQueryFirstExec"/>.
    /// Do not write it as <c>(database_name, query_id) IN (SELECT ... FROM unnest(...))</c>: over the partitioned table
    /// that semi-join lost the seek and timed out at 60 s on a production store. The same IN form is fine against the per-day
    /// table, where it drives a nested loop into <c>ux_plan_regression_daily</c>. NULL offenders are not supported (an empty
    /// list would read nothing): the caller runs <see cref="RegressedQueriesTableSql"/> then.</para>
    /// </summary>
    public static string RegressedQueriesDailySql => RegressedQueriesHead + RegressedQueriesDailyMiddle + RegressedQueriesDailyTail;

    /// <summary>The daily twin's offender pairs and <c>plan_dedup</c> (#5794).</summary>
    private const string RegressedQueriesDailyMiddle = @"statement_split AS
(
    -- #10262: whether the read keys by statement, as the fact's daily read decides it (PgFactCollector.PlanRegressionDailySql): not while any
    -- built day it takes ($8) still awaits its rebuild with the statement hash (rehash_due, set by V330).
    SELECT NOT EXISTS
    (
        SELECT 1
        FROM plan_regression_daily_built AS h
        WHERE h.server_id = $1::integer
        AND   h.day = ANY($8::date[])
        AND   h.rehash_due
    ) AS split
),
offender AS
(
    -- #5794: the fact's offenders as (database, query_id) PAIRS, not two arrays matched independently. DISTINCT, because the
    -- fact can list one pair once per replica role, and the LATERAL below would read its rows once per copy.
    SELECT DISTINCT o.database_name, o.query_id
    FROM unnest($5::text[], $6::bigint[]) AS o (database_name, query_id)
),
plan_pairs AS
(
    -- #5794: built days from collect.plan_regression_daily, every other row from the interval table, split exactly as
    -- PlanRegressionDailySql splits the fact's read: a row is in exactly one half by its day (last_execution_time::date). A
    -- day not built is all live, and a built day keeps only its rows at or above its watermark ($10) live. Summed per
    -- (query_id, plan_id, plan hash), the only read of either source: plan_dedup recombines it per hash (sums recombine exactly),
    -- and the best plan's force target is picked from it (plan_pick), so the sources are read once for both.
    -- #10262: per statement (query_hash), as the fact's plan_dedup keys it, once statement_split allows it, and #11408: the hash is the pick over a
    -- plan key's rows, as the fact's plan_agg takes it, and a query whose key carries two hashes or a NULL one is one query (the moving CTE below). A
    -- day built before the totals held the column and left unmarked by V330 carries a NULL query_hash.
    SELECT
        u.database_name,
        u.query_id,
        CASE WHEN ss.split AND COUNT(u.query_hash) = COUNT(*) AND MIN(u.query_hash) = MAX(u.query_hash) THEN MIN(u.query_hash) END AS query_hash,
        u.replica_role,
        u.query_plan_hash,
        u.plan_id,
        SUM(u.execs) AS execs,
        SUM(u.cpu_us_sum) AS cpu_us_sum,
        SUM(u.dur_us_sum) AS dur_us_sum,
        MAX(u.last_exec) AS last_exec
    FROM
    (
        SELECT
            d.database_name, d.query_id, d.query_hash, d.replica_role, d.query_plan_hash, d.plan_id,
            d.execs, d.cpu_us_sum, d.dur_us_sum, d.last_exec
        FROM plan_regression_daily AS d
        WHERE d.server_id = $1::integer
        AND   d.day = ANY($8::date[])
        AND   (d.database_name, d.query_id) IN (SELECT database_name, query_id FROM offender)

        UNION ALL

        SELECT
            l.database_name, l.query_id, l.query_hash, l.replica_role, l.query_plan_hash, l.plan_id,
            l.execution_count::numeric,
            l.avg_cpu_time_us::numeric * l.execution_count,
            l.avg_duration_us::numeric * l.execution_count,
            l.last_execution_time
        FROM offender AS o
        CROSS JOIN LATERAL
        (
            -- One seek per pair. $9 bounds first_execution_time to the open part of the window, which also prunes the
            -- partitions below it; the table twin's bounds stay, so a live row is one the table twin reads.
            SELECT q.*
            FROM query_store_interval_latest AS q
            WHERE q.server_id = $1::integer
            AND   q.database_name = o.database_name
            AND   q.query_id = o.query_id
            AND   q.last_execution_time >= $2::timestamp
            AND   q.collection_time >= $7::timestamp
            AND   q.first_execution_time >= $9::timestamp
        ) AS l
        -- #5812: a row is in the totals when its day is built and its first execution is below that day's watermark, so the
        -- live half is the rest. A scalar lookup ($10 is aligned with $8; a day not built finds no watermark and keeps
        -- every row), as in the fact's read.
        WHERE l.first_execution_time >= COALESCE(($10::timestamp[])[array_position($8::date[], l.last_execution_time::date)], '-infinity'::timestamp)
    ) AS u
    CROSS JOIN statement_split AS ss
    -- #10260: a NULL hash is not a plan to compare, as in the fact's plan_dedup (PgFactCollector.QueryPerf.cs).
    WHERE u.query_plan_hash IS NOT NULL
    /*SEC*/
    GROUP BY u.database_name, u.query_id, u.replica_role, u.query_plan_hash, u.plan_id, ss.split
),
moving AS
(
    -- #11408: the queries whose statement hash moves, as the fact's moving CTE reads them (PgFactCollector.QueryPerf.cs says why).
    SELECT DISTINCT
        database_name AS mv_database_name,
        query_id AS mv_query_id,
        replica_role AS mv_replica_role
    FROM plan_pairs
    WHERE query_hash IS NULL
),
plan_dedup AS
(
    -- Per (query_id, statement hash, plan hash), the sum of the pairs above: MAX(plan_id) and MAX(last_exec) are unchanged. A moving query has a
    -- NULL hash on every row (#11408), as in the fact's plan_dedup.
    SELECT
        p.database_name,
        p.query_id,
        CASE WHEN m.mv_query_id IS NULL THEN p.query_hash END AS query_hash,
        p.replica_role,
        p.query_plan_hash,
        MAX(p.plan_id) AS plan_id,
        SUM(p.execs) AS execs,
        SUM(p.cpu_us_sum)::DOUBLE PRECISION / NULLIF(SUM(p.execs), 0) AS cpu_per_exec,
        SUM(p.dur_us_sum)::DOUBLE PRECISION / NULLIF(SUM(p.execs), 0) AS dur_per_exec,
        MAX(p.last_exec) AS last_exec
    FROM plan_pairs AS p
    LEFT JOIN moving AS m
      ON  m.mv_database_name = p.database_name
      AND m.mv_query_id = p.query_id
      AND m.mv_replica_role IS NOT DISTINCT FROM p.replica_role
    GROUP BY p.database_name, p.query_id, CASE WHEN m.mv_query_id IS NULL THEN p.query_hash END, p.replica_role, p.query_plan_hash
    HAVING SUM(p.execs) >= 25
),
";

    /// <summary>The daily twin from <c>latest</c> down (#5794): the shared tail's ranking, with the hash and the fallback
    /// text looked up for the five output rows, since the totals carry neither.</summary>
    private const string RegressedQueriesDailyTail = @"latest AS
(
    -- As in the shared tail: the most recently executed plan per query and replica, a plan with no time the oldest, a tie broken on the hash.
    SELECT DISTINCT ON (database_name, query_id, query_hash, replica_role) *
    FROM plan_dedup
    ORDER BY database_name, query_id, query_hash, replica_role, last_exec DESC NULLS LAST, query_plan_hash DESC
),
cheapest AS
(
    -- The cheapest (best) plan per query by cpu-per-exec, on the same replica, a tie broken on the hash as in the fact read.
    SELECT DISTINCT ON (database_name, query_id, query_hash, replica_role) *
    FROM plan_dedup
    ORDER BY database_name, query_id, query_hash, replica_role, cpu_per_exec ASC, query_plan_hash
),
scored AS
(
    -- The shared tail's scoring (#2138, the PLAN_REGRESSION fact's CPU-primary rule) and join, NULL-safe on replica_role.
    SELECT
        l.database_name,
        l.query_id,
        l.query_plan_hash AS latest_plan_hash,
        l.cpu_per_exec AS latest_cpu,
        l.dur_per_exec AS latest_dur,
        b.query_plan_hash AS best_plan_hash,
        b.plan_id AS best_plan_id,
        b.cpu_per_exec AS best_cpu,
        b.dur_per_exec AS best_dur,
        b.last_exec AS best_plan_last_seen,
        CASE
            WHEN l.cpu_per_exec / NULLIF(b.cpu_per_exec, 0) >= 2
                THEN l.cpu_per_exec / NULLIF(b.cpu_per_exec, 0)
            WHEN l.dur_per_exec / NULLIF(b.dur_per_exec, 0) >= 4
             AND l.cpu_per_exec / NULLIF(b.cpu_per_exec, 0) >= 1.25
                THEN l.dur_per_exec / NULLIF(b.dur_per_exec, 0) / 2
        END AS regression_factor,
        l.replica_role,
        l.query_hash,
        l.execs * l.cpu_per_exec AS latest_total_cpu_us,
        -- #7417: as in the table read above.
        " + PerformanceMonitor.Analysis.PlanRegressionRanking.LostCpuExpressionSql + @" AS lost_cpu_us
    FROM latest AS l
    JOIN cheapest AS b
      ON  b.database_name = l.database_name
      AND b.query_id = l.query_id
      AND b.replica_role IS NOT DISTINCT FROM l.replica_role
      AND b.query_hash IS NOT DISTINCT FROM l.query_hash
    WHERE l.query_plan_hash <> b.query_plan_hash
),
top_five AS
(
    SELECT *
    FROM scored
    WHERE regression_factor >= 2
    AND   latest_total_cpu_us >= 10000000
    -- #7417: as in the table read above.
    AND   " + PerformanceMonitor.Analysis.PlanRegressionRanking.LostCpuFloorSql + @"
    -- #10262: as in the table read above.
    AND   " + StatementFilterPlaceholder + @"
    -- #6548: as in the table read above.
    AND   NOT EXISTS (SELECT 1 FROM query_store_text AS x
                          WHERE x.server_id = $1
                            AND x.database_name = scored.database_name
                            AND x.query_id = scored.query_id
                            AND (lower(x.query_sql_text) ~ '" + PerformanceMonitor.Common.InternalStatements.LowerTextPattern + @"'
                          -- #6665: or the monitor's own statement (its collector-side drop never fires on Darling)
                          OR " + PerformanceMonitor.Darling.Storage.QueryStoreSelfStatement.SelfOfStoredText + @"))
    -- #9353: the row's own key last, as above.
    ORDER BY " + PerformanceMonitor.Analysis.PlanRegressionRanking.OrderBySql + @", database_name, query_id, query_hash NULLS LAST, replica_role NULLS LAST
    LIMIT 5
),
" + RegressedQueriesPlanPick + @"
SELECT
    t.database_name,
    t.query_id,
    t.latest_plan_hash,
    t.latest_cpu,
    t.latest_dur,
    t.best_plan_hash,
    " + RegressedQueriesBestPlanIdSql + @" AS best_plan_id,
    t.best_cpu,
    t.best_dur,
    t.regression_factor,
    -- Text: query_store_text first (#2150), then any non-NULL text of the latest plan's group over the table twin's bounds,
    -- the text the table read took from that group. COALESCE runs the subquery only for a row with no query_store_text row.
    COALESCE
    (
        x.query_sql_text,
        (
            SELECT q.query_text
            FROM query_store_interval_latest AS q
            WHERE q.server_id = $1::integer
            AND   q.database_name = t.database_name
            AND   q.query_id = t.query_id
            AND   q.first_execution_time >= $7::timestamp
            AND   q.collection_time >= $7::timestamp
            AND   q.last_execution_time >= $2::timestamp
            AND   q.query_plan_hash = t.latest_plan_hash
            AND   q.replica_role IS NOT DISTINCT FROM t.replica_role
            AND   q.query_text IS NOT NULL
            -- Newest first, so the row is the same on every run (and the hash lookup below picks the same way). The group
            -- is one plan's rows for one query, a few dozen at most, and only the output rows without a text row get here.
            ORDER BY q.first_execution_time DESC
            LIMIT 1
        )
    ) AS query_text,
    t.replica_role,
    -- #2138 gap 3 and #4821, as in the shared tail, keyed on the hash looked up below.
    (
        SELECT p.creation_time_local
        FROM psp_signature AS p
        WHERE p.database_name = t.database_name
        AND   p.query_hash = h.query_hash
    ) AS parameter_sensitivity_creation_time_local,
    t.best_plan_last_seen,
    (SELECT offset_minutes FROM svr) AS offset_minutes,
    (SELECT time_zone_id FROM svr) AS time_zone_id,
    " + RegressedQueriesBestPlanForceableSql + @" AS best_plan_forceable,
    " + RegressedQueriesBestPlanWithheldSql + @" AS best_plan_withheld_reason,
    COALESCE(pick.reused, FALSE) AS best_plan_id_shared
FROM top_five AS t
-- #10260: the best plan's force target, from the pairs of the route's own source (RegressedQueriesPlanPick says how it is picked).
" + RegressedQueriesBestPlanJoin + @"
-- query_hash for the five output rows only: the newest row of the latest plan's group over the table twin's bounds, one
-- seek of the (server_id, database_name, query_id, first_execution_time) index per row.
LEFT JOIN LATERAL
(
    SELECT q.query_hash
    FROM query_store_interval_latest AS q
    WHERE q.server_id = $1::integer
    AND   q.database_name = t.database_name
    AND   q.query_id = t.query_id
    AND   q.first_execution_time >= $7::timestamp
    AND   q.collection_time >= $7::timestamp
    AND   q.last_execution_time >= $2::timestamp
    AND   q.query_plan_hash = t.latest_plan_hash
    AND   q.replica_role IS NOT DISTINCT FROM t.replica_role
    AND   q.query_hash IS NOT NULL
    ORDER BY q.first_execution_time DESC
    LIMIT 1
) AS h ON TRUE
-- #2150 text resolution, one row per key by primary key.
LEFT JOIN query_store_text AS x
  ON  x.server_id = $1
  AND x.database_name = t.database_name
  AND x.query_id = t.query_id
  -- #10262: as the fact's text join, on the row's statement hash (NULL while a built day it reads is marked, as the fact's is).
  AND (x.query_hash IS NULL OR t.query_hash IS NULL OR x.query_hash = t.query_hash)
-- #9353: the top five's tail again, so the rows leave in the order the five were cut by.
ORDER BY " + PerformanceMonitor.Analysis.PlanRegressionRanking.OrderBySql + @", t.database_name, t.query_id, t.query_hash NULLS LAST, t.replica_role NULLS LAST";

    /// <summary>
    /// #10262: where each regressed-queries statement keeps only the fact's statements. A bare TRUE, so the statement runs as written
    /// until the reader binds the filter in its place.
    /// </summary>
    internal const string StatementFilterPlaceholder = "TRUE /*STMT*/";

    /// <summary>
    /// #10262: the fact's statements only, by <see cref="PlanRegressionOffender.StatementFilter"/>'s two key lists at
    /// <paramref name="queriesParameter"/> and the one after it. A row whose query every offender of names a known statement is kept
    /// only when its own statement is one of them, so a statement the input check left out never reaches the list or a force. A
    /// NULL-hash row of such a query is dropped too: the fact reported no NULL-hash statement of it, so the input check judged it
    /// by its hashed statements only (its NULL-hash statement ranked below the fact's cut of 100, or below the 20 it reports).
    /// Every row of a query not in the list (one of its offenders has a NULL hash) is kept as before. The check judged such a query
    /// whole only over its candidates inside the fact's cut of 100: a statement of it that ranked below the cut was not judged.
    /// </summary>
    internal static string RegressedQueriesStatementFilterSql(int queriesParameter) =>
        "($" + queriesParameter + "::text[] IS NULL"
        + " OR NOT ((database_name || chr(1) || query_id::text) = ANY($" + queriesParameter + "::text[]))"
        + " OR (query_hash IS NOT NULL AND (database_name || chr(1) || query_id::text || chr(1) || query_hash) = ANY($" + (queriesParameter + 1) + "::text[])))";

    /// <summary>
    /// Top regressed queries behind a PLAN_REGRESSION finding.
    /// Re-runs Detector B's detection for the top 5 offenders. Uses the same 14-day
    /// last_execution_time comparison window as the detector — NOT the standard analysis
    /// window — so the days-old "best plan" baseline is present. Since #3902 it re-runs it over
    /// the queries the fact reported this pass (<see cref="AnalysisContext.PlanRegressionOffenders"/>),
    /// and over every query only when the fact did not run.
    ///
    /// <para><b>#5794: the closed days come from the per-day totals.</b> When the fact read per-day totals this pass
    /// (<see cref="AnalysisContext.PlanRegressionWindowStart"/> is set) and listed offenders, the drill-down runs
    /// <see cref="RegressedQueriesDailySql"/>: the table read's per-partition offender rows were random heap reads, cold on
    /// almost every pass, and they were most of its cost. The built days and their watermarks are read again here, with
    /// <see cref="PlanRegressionDaily.BuiltDaysSql"/>, in one REPEATABLE READ READ ONLY transaction with the read, exactly as
    /// the fact does. They are not taken from the fact: the builder can rebuild a day (a partial day with a later watermark)
    /// and the trigger can mark one late between the fact's snapshot and this one, and a built set from another snapshot
    /// would then count a day's rows twice or not at all. With no offenders, no built day, or a failed built-days read, the
    /// table read runs as before.</para>
    /// </summary>
    private async Task CollectRegressedQueries(AnalysisFinding finding, AnalysisContext context)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisDrillDown, context.CancellationToken);

        /* #3953: the source the fact read this pass, so the drill-down can reproduce it; when the fact did not
           decide, the same decision the fact makes, over the same bound. */
        /* #5448: when the fact read per-day totals its window edge was moved to the start of the day, so the drill-down
           starts there too and its best plan is one the fact saw; otherwise the exact edge, as before. */
        var windowStart = context.PlanRegressionWindowStart ?? AsNaive(context.TimeRangeStart.AddDays(-14));
        var readsTable = context.PlanRegressionReadsIntervalTable
            ?? await QueryStoreIntervalLatest.ReadsTableAsync(
                connection, context.ServerId, windowStart.AddDays(-1), DrillDownCommandTimeoutSeconds, null, context.CancellationToken);

        /* #5794: the per-day route needs the fact's offenders (an empty list would read nothing) and a day-aligned edge, which
           PlanRegressionWindowStart is only when the fact read per-day totals. The built days are read in this read's own
           REPEATABLE READ snapshot (see the summary); no built day, or a failed read, leaves the table read, outside it. */
        var offenders = context.PlanRegressionOffenders is { Count: > 0 } reported ? reported : null;
        await using var snapshot = readsTable && offenders is not null && context.PlanRegressionWindowStart is not null
            ? await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, context.CancellationToken)
            : null;
        var builtDays = new List<PlanRegressionDaily.BuiltDay>();
        /* A pass anchored at an instant reads nothing stored after its window's end, as the fact it follows does. */
        var anchored = context.AsOfUtc is not null;
        TimeSpan? lateFloorMargin = null;
        if (snapshot is not null)
        {
            await using (var readOnly = new NpgsqlCommand("SET TRANSACTION READ ONLY", connection, snapshot) { CommandTimeout = DrillDownCommandTimeoutSeconds })
            {
                await readOnly.ExecuteNonQueryAsync(context.CancellationToken);
            }

            if (anchored)
            {
                /* #11408: the fact's own measurement, once, in this snapshot and before the built-days read (a failed built-days read
                   aborts the transaction). It cuts the whole days below and floors the late set's table half further down. */
                lateFloorMargin = await QueryStoreAsOfSplit.MeasureLateFloorMarginAsync(
                    connection, context.ServerId, AsNaive(context.TimeRangeEnd), DateTime.UtcNow, DrillDownCommandTimeoutSeconds, context.CancellationToken);
            }

            builtDays = await QueryStoreIntervalLatest.ReadBuiltDaysAsync(
                connection, snapshot, context.ServerId, windowStart, DrillDownCommandTimeoutSeconds, _logger,
                ex => AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken), context.CancellationToken);
            if (lateFloorMargin is { } measuredMargin)
            {
                /* The fact's own rule: only the days that were whole by the window's end less the measured margin are read from
                   their totals (#11416, #11408). */
                var wholeBy = AsNaive(context.TimeRangeEnd) - QueryStoreRegressionBaseline.WholeMarginFor(measuredMargin);
                builtDays = builtDays.Where(b => b.ThroughOrDayEnd <= wholeBy).ToList();
            }
        }

        var readsDays = builtDays.Count > 0;
        if (!readsDays && snapshot is not null)
        {
            /* Disposed, as the fact does at the same point, rather than rolled back: disposing rolls back an active
               transaction and swallows the error when the connection is already broken, so a dead connection cannot lose the
               drill-down here (the table read below would then fail on its own, and be reported as its own failure). The
               `await using` above disposes it again, which is a no-op. #7730: before the key-table gate below, which asks on the
               connection and would otherwise meet the aborted transaction. */
            await snapshot.DisposeAsync();
        }

        /* #7730: the key table's test in place of the marker-only text test once its backfill has run (as the fact's read does). */
        var regressedSql = await QueryStoreSelfKeys.WithStoredTextKeyTestWhenReadyAsync(
            connection, readsDays ? snapshot : null, DrillDownCommandTimeoutSeconds,
            readsDays ? RegressedQueriesDailySql : readsTable ? RegressedQueriesTableSql : RegressedQueriesSql, context.CancellationToken);
        if (anchored)
        {
            /* #11347: the table halves first (the split reads the statement as written), then the bound on the rows stored at or before the end. */
            regressedSql = EndingAtTheWindow(readsTable ? SplittingAtTheWindow(regressedSql, readsDays) : regressedSql);
            if (readsTable)
            {
                /* #11358: the late set's table half starts at the measured edge margin below the end, as the fact's does: the margin
                   measured above when this read holds a snapshot, else measured here (no day is read from totals then). */
                lateFloorMargin ??= await QueryStoreAsOfSplit.MeasureLateFloorMarginAsync(
                    connection, context.ServerId, AsNaive(context.TimeRangeEnd), DateTime.UtcNow, DrillDownCommandTimeoutSeconds, context.CancellationToken);
                regressedSql = QueryStoreAsOfSplit.WithLateFloorMargin(regressedSql, lateFloorMargin.Value);
            }
        }

        using var cmd = new NpgsqlCommand(
            regressedSql,
            connection,
            /* A failed built-days read leaves the snapshot aborted, so the table read runs without it. */
            readsDays ? snapshot : null) { CommandTimeout = DrillDownCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(windowStart);
        /* $3/$4: the STANDARD analysis window for the psp_signature CTE — deliberately not the 14-day
           comparison window above, so the flag matches what the PARAMETER_SENSITIVITY detector itself
           would report for this run. The start is also the bound of the reader's exact compiled-before-the-window
           test on each row (#4821). */
        var pspWindowStart = AsNaive(context.TimeRangeStart);
        cmd.Parameters.AddWithValue(pspWindowStart);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

        /* $5/$6 (#3902): the fact's offenders, or NULL when it did not run, failed, or reported none — typed
           explicitly, because a NULL carries no array type for the server to infer. An empty list is read as
           unrestricted rather than as "nothing": a pass whose fact found no regression raises no
           PLAN_REGRESSION finding to drill into, so a caller that drills anyway is not following a fact.
           #5957: on the table route these two arrays and the first_execution_time bound are what
           QueryStoreBackgroundIndexes.LatestDatabaseQueryFirstExec seeks on, so the read takes the offenders' rows only
           rather than every row the server has in the window. The command is not prepared, so each run gets a custom plan
           with these values known and the "$5 IS NULL OR" arm folded away; a store without that index keeps its old plan. */
        cmd.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text,
            Value = offenders is null ? DBNull.Value : offenders.Select(o => o.DatabaseName).ToArray()
        });
        cmd.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint,
            Value = offenders is null ? DBNull.Value : offenders.Select(o => o.QueryId).ToArray()
        });
        if (readsTable)
        {
            /* $7 (#3953): the raw twin's "$2 - interval '1 day'", bound bare so both the collection_time bound and
               the table's partitioning column are compared against a parameter (#2387). */
            cmd.Parameters.AddWithValue(windowStart.AddDays(-1));
        }

        if (readsDays)
        {
            /* #5794: $8 the built days, $9 the live floor worked out from them (bound, so the planner prunes the partitions
               below it), $10 each built day's watermark, aligned with $8: the fact's own binding of the same three. */
            cmd.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Date,
                Value = builtDays.Select(b => b.Day).ToArray()
            });
            cmd.Parameters.AddWithValue(NpgsqlDbType.Timestamp, PgFactCollector.PlanRegressionLiveFloorWithWatermarks(windowStart, builtDays));
            cmd.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp,
                Value = builtDays.Select(b => b.ThroughOrDayEnd).ToArray()
            });
        }

        /* #10262: the statement filter's two key lists, bound after the route's own parameters (so their numbers are the next
           free ones on every route), NULL when the fact named no offenders. */
        string[]? statementQueries = null, statements = null;
        if (offenders is not null) (statementQueries, statements) = PlanRegressionOffender.StatementFilter(offenders);
        cmd.CommandText = cmd.CommandText.Replace(
            StatementFilterPlaceholder, RegressedQueriesStatementFilterSql(cmd.Parameters.Count + 1), StringComparison.Ordinal);
        cmd.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text,
            Value = (object?)statementQueries ?? DBNull.Value
        });
        cmd.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text,
            Value = (object?)statements ?? DBNull.Value
        });

        /* #5558: the same databases the PLAN_REGRESSION fact skipped, for the pass where the fact did not run and the
           offender list above is NULL. The predicate sits in the source CTE, ahead of the LIMIT 5, so the five rows are
           the worst five of the databases this node reports (Lite's twin does the same); a filter after the LIMIT could
           leave fewer. Bound last, so its parameter number follows every parameter above. */
        PgSecondaryReplicaScope.Apply(cmd, context, "PLAN_REGRESSION", "database_name");

        ServerClock? clock = null;
        var items = new List<object>();
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            /* #4821: the newest snapshot's zone and offset ride on every row (columns 15 and 14), so the clock is built once. */
            clock ??= ServerLocalTimes.ClockFrom(
                reader.IsDBNull(15) ? null : reader.GetString(15),
                reader.IsDBNull(14) ? null : reader.GetInt32(14));
            items.Add(new
            {
                database = reader.IsDBNull(0) ? "" : reader.GetString(0),
                query_id = reader.IsDBNull(1) ? 0L : Convert.ToInt64(reader.GetValue(1)),
                latest_plan_hash = reader.IsDBNull(2) ? "" : reader.GetString(2),
                latest_cpu_per_exec_us = reader.IsDBNull(3) ? 0.0 : Convert.ToDouble(reader.GetValue(3)),
                latest_duration_per_exec_us = reader.IsDBNull(4) ? 0.0 : Convert.ToDouble(reader.GetValue(4)),
                best_plan_hash = reader.IsDBNull(5) ? "" : reader.GetString(5),
                best_plan_id = reader.IsDBNull(6) ? 0L : Convert.ToInt64(reader.GetValue(6)),
                best_cpu_per_exec_us = reader.IsDBNull(7) ? 0.0 : Convert.ToDouble(reader.GetValue(7)),
                best_duration_per_exec_us = reader.IsDBNull(8) ? 0.0 : Convert.ToDouble(reader.GetValue(8)),
                regression_factor = reader.IsDBNull(9) ? 0.0 : Convert.ToDouble(reader.GetValue(9)),
                query_text = reader.IsDBNull(10) ? "" : StatementPreview(reader.GetString(10)),
                /* #1850: which replica this regression was measured on. NULL — rendered as "" — on every
                   standalone/non-AG/pre-2022 server, which is the overwhelming majority; it is only
                   populated on an AG primary with Query Store for secondary replicas enabled, where two
                   rows for the same query are now legitimately distinct rather than one silently dropped.
                   Appended after the older columns so the existing reader ordinals are untouched. */
                replica_role = reader.IsDBNull(11) ? "" : reader.GetString(11),
                /* #2138 gap 3: the plan-cache PSP signature co-fired for this query's hash. Steers the
                   force-plan caution text; the future bot never auto-forces a flagged target. */
                parameter_sensitivity_cofired = ServerLocalTimes.CreatedByWindowStart(
                    clock, reader.IsDBNull(12) ? null : reader.GetDateTime(12), pspWindowStart),
                /* #3953: when the best plan last ran (naive UTC), appended so the ordinals above are untouched.
                   The force-plan bot's age gate and the advice's age read it. */
                best_plan_last_seen = reader.IsDBNull(13) ? (DateTime?)null : reader.GetDateTime(13),
                /* #10260: whether the best plan has a force target, and when it has none why (plan_id_reused, plan_hash_moved or
                   plan_id_unconfirmed), appended so the ordinals above are untouched. best_plan_id is 0 when there is none. best_plan_id_shared
                   is true when another plan_id of the best hash is also the id of a different plan, so the card can say the id it names was
                   picked from among them. A NULL is not a force target, as in Lite's drill-down. */
                best_plan_forceable = !reader.IsDBNull(16) && reader.GetBoolean(16),
                best_plan_withheld_reason = reader.IsDBNull(17) ? "" : reader.GetString(17),
                best_plan_id_shared = !reader.IsDBNull(18) && reader.GetBoolean(18)
            });
        }

        if (items.Count > 0)
            finding.DrillDown!["regressed_queries"] = items;
    }

    private async Task CollectBadActorDetail(AnalysisFinding finding, AnalysisContext context)
    {
        // Extract query_hash from the fact key (BAD_ACTOR_0x...)
        var queryHash = finding.RootFactKey.Replace("BAD_ACTOR_", "");
        if (string.IsNullOrEmpty(queryHash)) return;

        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisDrillDown, context.CancellationToken);

        using var cmd = new NpgsqlCommand(BadActorDetailSql, connection);
        cmd.CommandTimeout = DrillDownCommandTimeoutSeconds;
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        cmd.Parameters.AddWithValue(queryHash);
        cmd.Parameters.AddWithValue(finding.DatabaseName ?? "");

        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        if (await reader.ReadAsync(context.CancellationToken))
        {
            var maxDop = reader.IsDBNull(10) ? (int?)null : Convert.ToInt32(reader.GetValue(10));
            var planCount = reader.IsDBNull(11) ? 0L : Convert.ToInt64(reader.GetValue(11));
            var maxDopAnyPlan = reader.IsDBNull(12) ? (int?)null : Convert.ToInt32(reader.GetValue(12));
            var maxDopAnyPlanLastSeen = reader.IsDBNull(13) ? (DateTime?)null : reader.GetDateTime(13);
            finding.DrillDown!["bad_actor_query"] = new
            {
                database = reader.IsDBNull(0) ? "" : reader.GetString(0),
                query_hash = reader.IsDBNull(1) ? "" : reader.GetString(1),
                query_text = reader.IsDBNull(2) ? "" : StatementPreview(reader.GetString(2)),
                execution_count = reader.IsDBNull(3) ? 0L : Convert.ToInt64(reader.GetValue(3)),
                avg_cpu_ms = reader.IsDBNull(4) ? 0.0 : Math.Round(Convert.ToDouble(reader.GetValue(4)), 2),
                avg_elapsed_ms = reader.IsDBNull(5) ? 0.0 : Math.Round(Convert.ToDouble(reader.GetValue(5)), 2),
                avg_reads = reader.IsDBNull(6) ? 0.0 : Math.Round(Convert.ToDouble(reader.GetValue(6)), 0),
                total_cpu_ms = reader.IsDBNull(7) ? 0.0 : Convert.ToDouble(reader.GetValue(7)) / 1000.0,
                total_reads = reader.IsDBNull(8) ? 0L : Convert.ToInt64(reader.GetValue(8)),
                total_spills = reader.IsDBNull(9) ? 0L : Convert.ToInt64(reader.GetValue(9)),
                /* #3648: newest plan's reading, null when unknown — never 0. History fields follow. */
                max_dop = maxDop,
                plan_count = planCount,
                max_dop_any_plan = maxDopAnyPlan,
                max_dop_any_plan_last_seen = McpHelpers.FormatUtcInstant(maxDopAnyPlanLastSeen),
                dop_note = QueryDopProvenance.Note(maxDop, maxDopAnyPlan, maxDopAnyPlanLastSeen, planCount)
            };
        }
    }

    public const string PendingGrantsSql = @"
SELECT collection_time,
       target_memory_mb, total_memory_mb, available_memory_mb,
       granted_memory_mb, used_memory_mb,
       grantee_count, waiter_count,
       timeout_error_count_delta, forced_grant_count_delta
FROM v_memory_grant_stats
WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3
AND   COALESCE(resource_semaphore_id, 0) = 0 /* #7676: regular semaphore only, as before id 1 was collected */
AND   waiter_count > 0
ORDER BY waiter_count DESC
LIMIT 5";

    private async Task CollectPendingGrants(AnalysisFinding finding, AnalysisContext context)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisDrillDown, context.CancellationToken);

        using var cmd = new NpgsqlCommand(PendingGrantsSql, connection);
        cmd.CommandTimeout = DrillDownCommandTimeoutSeconds;
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

        var items = new List<object>();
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
