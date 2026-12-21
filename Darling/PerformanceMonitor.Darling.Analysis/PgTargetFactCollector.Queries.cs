/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// Page size, not a threshold: bounds how many <c>PG_BAD_ACTOR_*</c> facts a pass emits, and the share bar in <c>PgTargetScorer.Queries.cs</c> decides which fire.
    /// Five matches <see cref="PgFactCollector.BadActorSql"/>. A story needs one query-shaped leaf, and more would turn findings into a top-queries report.
    /// </summary>
    internal const int TopStatementCount = 5;

    /// <summary>
    /// The name a reply gives this family when the on-demand time budget leaves it out (#9966): <c>queries</c>, the
    /// label its collection failures carry.
    /// </summary>
    internal static readonly string QueriesFamily = FamilyOfThisFile();

    /// <summary>
    /// Top statements of the window from <c>pg_statement_stats</c>, the read behind <c>PG_BAD_ACTOR_&lt;queryid&gt;</c>. <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC),
    /// <c>$4</c> row cap (<see cref="TopStatementCount"/>), <c>$5</c> <see cref="CollectorDeltaCalculator.DefaultMaxGapSeconds"/> (bound: a const string cannot interpolate an int).
    /// Deltas are read, not re-derived: <c>delta_calls</c> and <c>delta_total_exec_time_ms</c> were classified by <c>CollectorDeltaCalculator</c> at collection, and a LAG here
    /// would span gaps in the stored rows that the collector's delta does not (as <c>DarlingPgTrendReader.QueryDurationTrendSql</c> and <c>DarlingPgStatementReader.PgTopQueriesSql</c>).
    /// <c>temp_blks_written</c> keeps no stored delta and is differenced here with <c>GREATEST(x − LAG(x), 0)</c> over <c>(queryid, database_id, user_id, toplevel)</c>.
    /// The scorer reads it only as a yes/no spill signal, so it is not seeded from the row before the window.
    /// <c>database_id</c> stays the collector's key (#3540): it is the <c>datid</c> OID, reused after <c>DROP DATABASE</c>/<c>CREATE DATABASE</c>, so a series can splice
    /// two databases. A different partition would difference series the collector never did. The fact rolls up to <c>queryid</c> and carries <c>database_count</c>.
    /// The rate's denominator is the seconds the collector's runs covered (#7566), as <c>QueryDurationTrendBucketedSql</c>. The collector skips idle rows, so dividing by
    /// only the snapshots the statement appeared in reads a batch every 5 minutes at 0.48 per second instead of 0.097. The denominator is every SUCCESS run's seconds, less
    /// runs rated out for this statement (an outage gap, or interval 0). A snapshot no run claims is rated on its stored interval, else the <c>LAG</c> over unclaimed snapshots.
    /// The rate is NULL when none is rated, with no <c>ELSE 0</c>. <c>sample_interval_seconds</c> (V128) is the span a delta accrued over, MAX over the queryid's rows:
    /// 0 is unknowable (first sighting or reset), NULL is pre-V128.
    /// The share's denominator is the window's: <c>SUM(SUM(total_exec_ms)) OVER ()</c> runs after <c>GROUP BY</c>/<c>HAVING</c> and before <c>LIMIT</c>, so a share over
    /// the returned rows would sum to 100% by construction (#3541, #3613).
    /// <c>total_exec_time_ms</c> is ms on every row because the collector selects the PostgreSQL 13+ column, so a pre-13 target never populates the table.
    /// Text is read only to leave out the service's own statements (#7567), through <c>PgOwnStatement.NotOwnOnStats</c>, an anti-join on the service's marker comment.
    /// No text or <c>hashtext()</c> is selected here (that is the drill-down's, <c>PgTargetDrillDownCollector.Queries.cs</c>).
    /// </summary>
    public const string PgTargetTopStatementsSql = @"
WITH stmt_series AS (
    SELECT
        queryid,
        database_id,
        collection_time,
        delta_calls,
        delta_total_exec_time_ms,
        max_exec_time_ms,
        max_exec_peakmem_bytes,
        sample_interval_seconds,
        GREATEST(temp_blks_written - LAG(temp_blks_written) OVER identity, 0) AS d_temp_blks_written
    FROM pg_statement_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    /* #7567: the service's own statements (PgOwnStatement.Marker) are no bad actor and no part of the window's total. */
    AND   " + PerformanceMonitor.Collectors.PgOwnStatement.NotOwnOnStats + @"
    WINDOW identity AS (
        PARTITION BY queryid, database_id, user_id, toplevel
        ORDER BY collection_time
    )
),
per_snapshot AS (
    SELECT
        queryid,
        collection_time,
        SUM(delta_calls)              AS calls,
        SUM(delta_total_exec_time_ms) AS total_exec_ms,
        MAX(max_exec_time_ms)         AS max_exec_ms,
        MAX(max_exec_peakmem_bytes)   AS max_exec_peakmem_bytes,
        SUM(d_temp_blks_written)      AS temp_blks_written,
        MAX(sample_interval_seconds)  AS stored_interval
    FROM stmt_series
    GROUP BY queryid, collection_time
),
databases AS (
    SELECT queryid, COUNT(DISTINCT database_id) AS database_count
    FROM stmt_series
    GROUP BY queryid
),
runs AS (
    /* The calls-per-second denominator (#7566): the seconds the collector's RUNS covered, the rule
       DarlingPgTrendReader.QueryDurationTrendBucketedSql settled on, so the advice and the chart agree. This
       collector skips idle rows at the write, so a statement that runs a batch every 5 minutes has a row in one
       run of five, and the seconds of only those runs overstate its rate fivefold. A run is an axis point, not a
       statement's: each SUCCESS run of the collector is a point, a snapshot belongs to the nearest run logged at or
       after it (within ten minutes), and a run's seconds are the gap to the previous run point. A gap past
       DefaultMaxGapSeconds ($5) is an outage and is unrated, and a run whose rows for the statement carry interval 0 (a
       restart) is unrated for that statement alone, its calls out with its seconds. A snapshot no run claims (a store
       without the log) keeps the stored interval, else the LAG, on its own. */
    SELECT collection_time AS logged_at, COALESCE(duration_ms, 0)::bigint AS duration_ms
    FROM collection_log
    WHERE server_id = $1
    AND   collector_name = 'pg_statement_stats'
    AND   status = 'SUCCESS'
    AND   collection_time >= $2 - $5 * INTERVAL '1 second'
    AND   collection_time <= $3 + $5 * INTERVAL '1 second'
),
snapshot_events AS (
    SELECT DISTINCT collection_time AS event_time, 0 AS is_run, CAST(NULL AS timestamp) AS logged_at
    FROM stmt_series
    UNION ALL
    SELECT logged_at, 1, logged_at
    FROM runs
),
claimed AS (
    SELECT event_time, is_run,
           MIN(logged_at) OVER (ORDER BY event_time DESC, is_run DESC) AS next_run
    FROM snapshot_events
),
owned AS (
    SELECT event_time AS collection_time, next_run AS run_logged_at
    FROM claimed
    WHERE is_run = 0
    AND   next_run IS NOT NULL
    AND   next_run - event_time <= INTERVAL '600 seconds'
),
run_points AS (
    SELECT r.logged_at,
           COALESCE(MIN(o.collection_time), r.logged_at - r.duration_ms * INTERVAL '1 millisecond') AS point_time
    FROM runs AS r
    LEFT JOIN owned AS o ON o.run_logged_at = r.logged_at
    GROUP BY r.logged_at, r.duration_ms
),
run_gaps AS (
    SELECT logged_at, point_time,
           extract(epoch FROM (date_trunc('second', point_time) - date_trunc('second', LAG(point_time) OVER (ORDER BY point_time)))) AS gap_seconds
    FROM run_points
),
run_rates AS (
    SELECT logged_at, gap_seconds,
           CASE WHEN gap_seconds <= $5 THEN gap_seconds END AS run_seconds
    FROM run_gaps
    WHERE point_time >= $2
    AND   point_time <= $3
),
run_total AS (
    SELECT COALESCE(SUM(run_seconds) FILTER (WHERE run_seconds > 0), 0) AS seconds
    FROM run_rates
),
statement_runs AS (
    SELECT s.queryid, o.run_logged_at, SUM(s.calls) AS calls, MAX(s.stored_interval) AS stored_interval
    FROM per_snapshot AS s
    JOIN owned AS o ON o.collection_time = s.collection_time
    GROUP BY s.queryid, o.run_logged_at
),
statement_run_rates AS (
    SELECT q.queryid, q.calls, r.run_seconds AS global_seconds,
           CASE WHEN q.stored_interval = 0 THEN NULL
                WHEN r.gap_seconds IS NOT NULL THEN r.run_seconds
                ELSE NULLIF(q.stored_interval, 0)
           END AS seconds
    FROM statement_runs AS q
    JOIN run_rates AS r ON r.logged_at = q.run_logged_at
),
loose AS (
    SELECT p.queryid, p.calls,
           CASE WHEN p.stored_interval IS NULL
                THEN extract(epoch FROM (p.collection_time - LAG(p.collection_time) OVER (PARTITION BY p.queryid ORDER BY p.collection_time)))
                ELSE NULLIF(p.stored_interval, 0)
           END AS seconds
    FROM per_snapshot AS p
    WHERE NOT EXISTS (SELECT 1 FROM owned AS o WHERE o.collection_time = p.collection_time)
),
rate_points AS (
    SELECT queryid,
           CASE WHEN seconds > 0 THEN calls ELSE 0 END AS calls,
           CASE WHEN seconds > 0 THEN 1 ELSE 0 END AS rated,
           (CASE WHEN seconds > 0 THEN seconds ELSE 0 END) - (CASE WHEN global_seconds > 0 THEN global_seconds ELSE 0 END) AS extra_seconds
    FROM statement_run_rates
    UNION ALL
    SELECT queryid,
           CASE WHEN seconds > 0 THEN calls ELSE 0 END,
           CASE WHEN seconds > 0 THEN 1 ELSE 0 END,
           CASE WHEN seconds > 0 THEN seconds ELSE 0 END
    FROM loose
),
statement_rates AS (
    SELECT queryid, SUM(calls) AS rated_calls, SUM(rated) AS rated_snapshots, SUM(extra_seconds) AS extra_seconds
    FROM rate_points
    GROUP BY queryid
)
SELECT
    p.queryid,
    CAST(COALESCE(SUM(p.calls), 0) AS bigint)             AS calls,
    CAST(COALESCE(SUM(p.total_exec_ms), 0) AS bigint)     AS total_exec_ms,
    MAX(p.max_exec_ms)                                    AS max_exec_ms,
    MAX(p.max_exec_peakmem_bytes)                         AS max_exec_peakmem_bytes,
    CAST(COALESCE(SUM(p.temp_blks_written), 0) AS bigint) AS temp_blks_written,
    CASE WHEN MAX(r.rated_snapshots) > 0 AND MAX(t.seconds) + MAX(r.extra_seconds) > 0
         THEN CAST(MAX(r.rated_calls) AS double precision) / (MAX(t.seconds) + MAX(r.extra_seconds))
    END                                                   AS calls_per_sec,
    MAX(d.database_count)                                 AS database_count,
    CAST(SUM(SUM(p.total_exec_ms)) OVER () AS bigint)     AS window_total_exec_ms
    -- max_exec_peakmem_bytes: Aurora's aurora_stat_statements() only (#3691) - NULL, never 0, off Aurora.
FROM per_snapshot AS p
JOIN databases AS d
  ON d.queryid = p.queryid
LEFT JOIN statement_rates AS r
  ON r.queryid = p.queryid
CROSS JOIN run_total AS t
GROUP BY p.queryid
HAVING SUM(p.total_exec_ms) > 0
ORDER BY SUM(p.total_exec_ms) DESC
LIMIT $4";

    /// <summary>
    /// Emits one <c>PG_BAD_ACTOR_&lt;queryid&gt;</c> fact per top statement (at most <see cref="TopStatementCount"/>), keyed by <see cref="PgTargetFactKeys.BadActorKey"/>,
    /// from <see cref="PgTargetTopStatementsSql"/>. The SQL Server sibling is <see cref="PgFactCollector.BadActorSql"/>: its shape transfers and its numbers do not.
    /// <see cref="Fact.Value"/> is the statement's share of the window's total execution time. <c>window_busy_fraction</c> (that total over
    /// <see cref="AnalysisContext.ObservedDurationMs"/>) stops 60% of nothing on an idle box rooting a card. <c>mean_exec_ms</c> is absent when calls is 0.
    /// <c>calls_per_sec</c> is over the seconds the collector's runs covered (#7566), absent when no snapshot is rated.
    /// <c>max_exec_peakmem_bytes</c> (#3691) is Aurora's peak executor memory, absent (never zero) elsewhere, context only, graded by nothing.
    /// The <c>queryid</c> is in the key only: metadata is doubles, a 64-bit id is exact only to 2^53, and a lossy copy would match nothing in <c>get_pg_top_queries</c>.
    /// No fact when <c>ObservedDurationMs</c> is 0 (#3538): the busy gate is undefined and an unobserved window would root a card on share alone.
    /// <see cref="Fact.DatabaseName"/> stays null: the table carries the OID and the rollup spans databases.
    /// </summary>
    private async partial Task CollectQueryFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        var observedMs = context.ObservedDurationMs;
        if (observedMs <= 0)
            return;

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(PgTargetTopStatementsSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            cmd.Parameters.AddWithValue(TopStatementCount);
            cmd.Parameters.AddWithValue(CollectorDeltaCalculator.DefaultMaxGapSeconds);

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                if (reader.IsDBNull(0)) continue;
                var queryId = ToInt64(reader.GetValue(0));
                var calls = reader.IsDBNull(1) ? 0L : ToInt64(reader.GetValue(1));
                var totalExecMs = reader.IsDBNull(2) ? 0L : ToInt64(reader.GetValue(2));
                var maxExecMs = reader.IsDBNull(3) ? (double?)null : Convert.ToDouble(reader.GetValue(3));
                var maxExecPeakmemBytes = reader.IsDBNull(4) ? (long?)null : ToInt64(reader.GetValue(4));
                var tempBlksWritten = reader.IsDBNull(5) ? 0L : ToInt64(reader.GetValue(5));
                var callsPerSec = reader.IsDBNull(6) ? (double?)null : Convert.ToDouble(reader.GetValue(6));
                var databaseCount = reader.IsDBNull(7) ? 0L : ToInt64(reader.GetValue(7));
                var windowTotalExecMs = reader.IsDBNull(8) ? 0L : ToInt64(reader.GetValue(8));

                /* HAVING admits only shapes with time > 0, and the window total is at least this row's, so
                   the share is defined; the guard is against a store that answers the projection differently. */
                if (windowTotalExecMs <= 0 || totalExecMs <= 0) continue;
                var share = (double)totalExecMs / windowTotalExecMs;

                var fact = new Fact
                {
                    Source = PgTargetSources.QueriesSource,
                    Key = PgTargetFactKeys.BadActorKey(queryId),
                    Value = share,
                    ServerId = context.ServerId,
                    Metadata =
                    {
                        ["share_of_window_time"] = share,
                        ["window_total_exec_ms"] = windowTotalExecMs,
                        ["window_busy_fraction"] = windowTotalExecMs / observedMs,
                        ["calls"] = calls,
                        ["total_exec_ms"] = totalExecMs,
                        ["temp_blks_written"] = tempBlksWritten,
                        ["database_count"] = databaseCount,
                    },
                };

                /* Absent rather than zero, each for its own reason: a mean over no calls is not 0 ms; a
                   high-water mark the source never reported is not 0 ms; a rate over an unknowable span is
                   not 0/s. */
                if (calls > 0) fact.Metadata["mean_exec_ms"] = (double)totalExecMs / calls;
                if (maxExecMs is { } max) fact.Metadata["max_exec_ms"] = max;
                if (callsPerSec is { } rate) fact.Metadata["calls_per_sec"] = rate;
                /* #3691: NULL off Aurora (stock PostgreSQL never populates the column), never 0 — a context
                   fact only, no bar, no threshold; nothing here reads it to grade a finding. */
                if (maxExecPeakmemBytes is { } peakMem) fact.Metadata["max_exec_peakmem_bytes"] = peakMem;

                facts.Add(fact);
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* pg_statement_stats needs pg_stat_statements on the target and pg_statement_text arrived in V73;
               a store without either raises 42P01 here, which the reporter classifies quiet. Degrades to "no
               facts" so one unavailable input cannot cost this server its other facts, and WHY is reported,
               not assumed (#2826). An abandonment is NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }
}
