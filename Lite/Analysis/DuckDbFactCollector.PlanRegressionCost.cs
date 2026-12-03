using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// The cost half of the PLAN_REGRESSION fact: the statement that finds the queries whose newest plan costs 2x or more of the best
/// plan, and the read that runs it. Split out of <c>CollectPlanRegressionFactsAsync</c> so a test can run the statement beside a
/// reference copy of it (#9195).
/// </summary>
public partial class DuckDbFactCollector
{
    internal static readonly string PlanRegressionCostSql = BuildPlanRegressionCostSql(pair: false);

    /// <summary>
    /// The cost statement for two windows in one scan (#9994): the same steps as <see cref="PlanRegressionCostSql"/> with the window a row
    /// belongs to (<c>win</c>, 0 or 1) in every grouping, partition and join key, so each window's rows are the rows its own statement
    /// returns. $2 and $3 bound the scan to the two windows together (the earlier <c>last_execution_time</c> start, the later
    /// <c>collection_time</c> end), $4 and $5 are window 0's start and end, $6 and $7 window 1's. Each interval keeps one newest row per
    /// window from the same pass over the rows, and each window keeps its own first <see cref="PlanRegressionCandidateLimit"/> rows.
    /// The last column is <c>win</c>.
    /// </summary>
    internal static readonly string PlanRegressionCostPairSql = BuildPlanRegressionCostSql(pair: true, overlapPass: true);

    /// <summary>
    /// <see cref="PlanRegressionCostPairSql"/> with the per-interval aggregate over every row, the statement the overlap pass stands in
    /// for. It returns the same rows, column for column, and is the reference a test holds the overlap pass to.
    /// </summary>
    internal static readonly string PlanRegressionCostPairFullDedupeSql = BuildPlanRegressionCostSql(pair: true, overlapPass: false);

    /// <summary>
    /// <see cref="PlanRegressionCostPairSql"/> for a source that reads some derived files from their partials (#9994): the same rows, column
    /// for column. It reads the plan aggregate rows of those files beside the raw path and adds them in the per-plan step. A source without
    /// a surviving partial runs <see cref="PlanRegressionCostPairSql"/> as it is.
    /// </summary>
    internal static readonly string PlanRegressionCostPairPartialsSql = BuildPlanRegressionCostSql(pair: true, overlapPass: true, partials: true);

    /// <summary>A row's test for window 0 of <see cref="PlanRegressionCostPairSql"/>.</summary>
    private const string PairFirstWindowSql = "last_execution_time >= $4 AND collection_time <= $5";

    /// <summary>A row's test for window 1 of <see cref="PlanRegressionCostPairSql"/>.</summary>
    private const string PairSecondWindowSql = "last_execution_time >= $6 AND collection_time <= $7";

    /// <summary>
    /// The cost statement's text. <paramref name="pair"/> false is the one-window statement. True adds what the two-window statement
    /// needs and nothing else, so the two cannot drift apart: the per-window tests in the first two steps and <c>win</c> in every key after.
    /// <para>
    /// <paramref name="overlapPass"/> (two-window statement only, #9994) runs the per-interval aggregate for the intervals that more than
    /// one row of the scan holds, and passes every other interval's one row straight through. The aggregate hashes every row's whole
    /// struct, which is most of the statement's time, and a derived file is one source's aggregate, so an interval's key repeats only
    /// where it was open at an archive cut or still has a hot or pending row, about one key in fifty. The repeated keys come from the key
    /// columns alone, over every row the aggregate reads, whichever source it comes from. A key held once has one row to aggregate, and
    /// that row is what the aggregate returns for it, so the rows are the full aggregate's, column for column. False reads every row
    /// through the aggregate.
    /// </para>
    /// <para>
    /// <paramref name="partials"/> (the two-window statement with the overlap pass only, #9994) reads the plan aggregate rows of the derived
    /// files that the reader takes from their partials (<c>/*QSP*/partials</c>), beside the raw path: the per-plan step adds the two. The
    /// reader proves, per statement, that the claimed slots of a partial appear in no row the raw path reads, so the raw path and the
    /// partial rows are disjoint sets of the deduplicated intervals.
    /// </para>
    /// </summary>
    private static string BuildPlanRegressionCostSql(bool pair, bool overlapPass = false, bool partials = false)
    {
        if (partials && !(pair && overlapPass)) throw new ArgumentException("The partials statement is the two-window statement with the overlap pass.", nameof(partials));
        string Pair(string text) => pair ? text : "";
        string Overlap(string text) => pair && overlapPass ? text : "";
        const string order = PerformanceMonitor.Analysis.PlanRegressionRanking.OrderBySql + ", c.database_name, c.query_id, c.replica_role";
        const string intervalKey = "database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time";
        const string multiPlanJoin = @"SEMI JOIN multi_plan AS m
            ON  m.database_name = q.database_name
            AND m.query_id = q.query_id
            AND m.replica_role IS NOT DISTINCT FROM q.replica_role";
        /* The rows the per-interval aggregate reads. $3 is the window's end. A row collected after it was not in the store at that
           instant, so a pass as of a past instant ranks the plans that instant had; the dedup keeps each interval's newest row collected
           by then. #9353: one database at a time when the pass reads its databases in turn: the marker is gone from the statement otherwise. */
        const string intervalRows = @"WHERE server_id = $1
        AND   execution_type_desc = 'Regular'
        AND   last_execution_time >= $2
        AND   collection_time <= $3
        /*SEC*/
        /*DB*/";
        var repeatedKey = string.Join(" AND ", intervalKey.Split(", ").Select(c => $"q.{c} IS NOT DISTINCT FROM d.{c}"));
        var newest = QueryStoreIntervalNewestSql.NewestIntervalRowSql;
        /* #9994 partials statement. partial_rows is the plan aggregate of each derived file read from its partial, with the windows the
           file lies wholly inside as in_w0 and in_w1. The secondary-replica and database markers sit in its text, because the reader
           writes the partials marker after the first of them is replaced and the second is replaced after the reader runs. multi_plan
           takes the min and max hash of the raw rows and of those rows together, per window. */
        var partialsHead = @"WITH partial_rows AS
(
    -- #9994: the plan aggregates of the derived files the reader takes from their partials, one row per plan and replica.
    SELECT p.*
    FROM /*QSP*/partials AS p
    WHERE true
    /*SEC*/
    /*DB*/
),
multi_plan AS
(
    SELECT database_name, query_id, replica_role
    FROM
    (
        SELECT database_name, query_id, replica_role,
               query_plan_hash AS min_h, query_plan_hash AS max_h,
               " + PairFirstWindowSql + " AS in_w0, " + PairSecondWindowSql + @" AS in_w1
        FROM /*QSS*/v_query_store_stats
        WHERE server_id = $1
        AND   execution_type_desc = 'Regular'
        AND   last_execution_time >= $2
        AND   collection_time <= $3
        /*SEC*/
        /*DB*/
        UNION ALL
        SELECT database_name, query_id, replica_role, min_h, max_h, in_w0, in_w1
        FROM partial_rows
    )
    GROUP BY database_name, query_id, replica_role
    HAVING min(min_h) FILTER (WHERE in_w0) <> max(max_h) FILTER (WHERE in_w0)
        OR min(min_h) FILTER (WHERE in_w1) <> max(max_h) FILTER (WHERE in_w1)
),
";
        /* The per-plan step of the partials statement: the raw path's aggregate and the partial rows in one form that adds up, then the
           same columns plan_agg returns. A sum of products is an exact integer (a sum of BIGINT products), so the sum of the parts is the
           sum of the rows. rows_per_exec is NULL when any interval has no avg_rowcount. The hash is the arg_max over (time, hash) pairs,
           which the best of the parts' bests gives. */
        var partialsPlanAgg = @"plan_parts AS
(
    -- #9994: one row per plan and window from the raw path, one row per plan and window from each partial, each in the form that adds up.
    SELECT
        database_name,
        query_id,
        plan_id,
        replica_role,
        win,
        SUM(execution_count) AS s_exec,
        SUM(avg_cpu_time_us * execution_count) AS s_cpu,
        SUM(avg_duration_us * execution_count) AS s_dur,
        SUM(avg_rowcount * execution_count) AS s_rows,
        COUNT(*) AS n,
        COUNT(avg_rowcount) AS n_rc,
        MAX(last_execution_time) AS max_let,
        bool_or(is_forced_plan) AS is_forced,
        MAX(force_failure_count) AS max_fail,
        MAX(collection_id) AS max_cid,
        max(COALESCE(last_execution_time, '-infinity'::TIMESTAMP)) FILTER (WHERE query_plan_hash IS NOT NULL) AS pt,
        " + PlanIdHashPickSql.Expression + @" AS ph
    FROM deduped
    GROUP BY win, database_name, query_id, plan_id, replica_role
    UNION ALL
    SELECT
        q.database_name,
        q.query_id,
        q.plan_id,
        q.replica_role,
        v.win,
        q.s_exec,
        q.s_cpu,
        q.s_dur,
        q.s_rows,
        q.n,
        q.n_rc,
        q.max_let,
        q.is_forced,
        q.max_fail,
        q.max_cid,
        q.pt,
        q.ph
    FROM partial_rows AS q
    " + multiPlanJoin + @"
    CROSS JOIN (VALUES (0), (1)) AS v(win)
    WHERE CASE WHEN v.win = 0 THEN q.in_w0 ELSE q.in_w1 END
),
plan_agg AS
(
    SELECT
        database_name,
        query_id,
        plan_id,
        replica_role,
        win,
        arg_max(ph, (COALESCE(pt, '-infinity'::TIMESTAMP), ph)) AS query_plan_hash,
        SUM(s_exec) AS execs,
        SUM(s_cpu)::DOUBLE PRECISION / NULLIF(SUM(s_exec), 0) AS cpu_per_exec,
        SUM(s_dur)::DOUBLE PRECISION / NULLIF(SUM(s_exec), 0) AS dur_per_exec,
        MAX(max_let) AS last_exec,
        bool_or(is_forced) AS is_forced_plan,
        MAX(max_fail) AS force_failure_count,
        MAX(max_cid) AS text_collection_id,
        CASE WHEN SUM(n_rc) < SUM(n) THEN NULL
             ELSE SUM(s_rows)::DOUBLE PRECISION / NULLIF(SUM(s_exec), 0)
        END AS rows_per_exec
    FROM plan_parts
    GROUP BY win, database_name, query_id, plan_id, replica_role
),
";
        return @"
-- #9681: a query yields a regression row only when its rows hold two distinct non-NULL plan hashes, because `compared` needs
-- l.query_plan_hash <> b.query_plan_hash. So the per-interval dedup below, the largest share of the statement's CPU, only needs those
-- queries' rows. A query that passes here keeps all its rows, NULL-hash rows included, so every later step sees what it saw before.
-- min and max skip NULL, so they differ exactly when there are two non-NULL hashes.
" + (partials ? partialsHead : @"WITH multi_plan AS
(
    SELECT database_name, query_id, replica_role
    FROM /*QSS*/v_query_store_stats
    WHERE server_id = $1
    AND   execution_type_desc = 'Regular'
    AND   last_execution_time >= $2
    AND   collection_time <= $3
    /*SEC*/
    /*DB*/
    GROUP BY database_name, query_id, replica_role
    HAVING " + (pair
            /* A query with two plans in either window keeps its rows. In the window where it has one, it yields no row, as in that window's own statement. */
            ? "min(query_plan_hash) FILTER (WHERE " + PairFirstWindowSql + ") <> max(query_plan_hash) FILTER (WHERE " + PairFirstWindowSql + @")
        OR min(query_plan_hash) FILTER (WHERE " + PairSecondWindowSql + ") <> max(query_plan_hash) FILTER (WHERE " + PairSecondWindowSql + ")"
            : "min(query_plan_hash) <> max(query_plan_hash)") + @"
),
") + Overlap(@"overlap_keys AS
(
    -- #9994: the intervals the aggregate below must collapse, found from the key columns alone: those held by more than one row of
    -- the scan (a derived file, the hot table, the pending rows or a straddling raw file each hold their own row of an interval
    -- that spans them). Every other interval has one row.
    SELECT " + intervalKey + @"
    FROM /*QSS*/v_query_store_stats AS q
    " + multiPlanJoin + @"
    " + intervalRows + @"
    GROUP BY " + intervalKey + @"
    HAVING count(*) > 1
),
") + @"deduped AS
(
    -- Collapse incremental re-collections of the same open runtime-stats interval:
    -- keep only the latest collection_time row per logical interval.
    --
    -- #1850: replica_role is part of the interval's identity, not a passenger.
    -- sys.query_store_runtime_stats is keyed by (plan_id, interval, execution_type, replica_group), and
    -- on a SQL Server 2022+ AG with Query Store for secondary replicas enabled the primary holds ONE
    -- shared Query Store carrying every replica's rows. Two rows differing only in replica_role are
    -- distinct legitimate work, so a partition without it does not de-duplicate — it DISCARDS one
    -- replica's row at the rn = 1 filter. That is an under-count, which is strictly worse than the
    -- double-count this CTE exists to fix: a double-count is visible in the number, a dropped row is
    -- silent. Same reasoning, same key as the read side (#1845).
    -- execution_type_desc is correctly absent: the WHERE pins it to 'Regular', so it is constant here.
    -- #9195: no query_text here, or in the two grouping steps below: it is read once, for the candidates, in `texts`.
    -- #9195: one aggregate per interval, not ROW_NUMBER() OVER the same key. The window sorted every row of the 14-day window with
    -- its whole payload (most of the statement's time, whether or not any query regressed) to keep one row in a dozen. The newest
    -- row of an interval is the largest (collection_time, execution_count, collection_id), which is the old ORDER BY
    -- (collection_time DESC, execution_count DESC, collection_id DESC): a NULL execution_count sorted last there, so it is -1 here,
    -- below every count. The winner's fields ride in the struct, so they are the winner row's, as rn = 1 gave. collection_id is
    -- unique per row, so the key picks one row (a row held by both the hot table and the archive is the same row twice).
    SELECT
        database_name,
        query_id,
        plan_id,
        replica_role," + Pair(@"
        win,") + @"
        w.query_plan_hash AS query_plan_hash,
        w.execution_count AS execution_count,
        w.avg_cpu_time_us AS avg_cpu_time_us,
        w.avg_duration_us AS avg_duration_us,
        -- #5631: appended to the dedup's columns; feeds rows per call below.
        w.avg_rowcount AS avg_rowcount,
        w.last_execution_time AS last_execution_time,
        w.is_forced_plan AS is_forced_plan,
        w.force_failure_count AS force_failure_count,
        -- #9195: the row's key, carried so the candidates' text is read by it after the gates (`texts` below).
        w.collection_id AS collection_id
    FROM
    (" + Pair(@"
        -- #9994: one row per interval and window that holds a row of it. The aggregate below reads the rows once and keeps each window's newest.
        SELECT g.database_name, g.query_id, g.plan_id, g.replica_role, v.win AS win, CASE WHEN v.win = 0 THEN g.w ELSE g.w2 END AS w
        FROM
        (") + @"
        SELECT
            database_name,
            query_id,
            plan_id,
            replica_role,
            max(" + newest + ")" + (pair
            ? " FILTER (WHERE " + PairFirstWindowSql + @") AS w,
            max(" + newest + ") FILTER (WHERE " + PairSecondWindowSql + ") AS w2"
            : " AS w") + @"
        FROM /*QSS*/v_query_store_stats AS q
        " + multiPlanJoin + Overlap(@"
        SEMI JOIN overlap_keys AS d
            ON  " + repeatedKey) + @"
        " + intervalRows + @"
        GROUP BY " + intervalKey + Overlap(@"
        UNION ALL
        -- #9994: an interval no other row of the scan holds has the one row, which is its newest row in each window it passes.
        SELECT
            database_name,
            query_id,
            plan_id,
            replica_role,
            CASE WHEN " + PairFirstWindowSql + " THEN " + newest + @" END AS w,
            CASE WHEN " + PairSecondWindowSql + " THEN " + newest + @" END AS w2
        FROM /*QSS*/v_query_store_stats AS q
        " + multiPlanJoin + @"
        ANTI JOIN overlap_keys AS d
            ON  " + repeatedKey + @"
        " + intervalRows) + Pair(@"
        ) AS g
        CROSS JOIN (VALUES (0), (1)) AS v(win)
        WHERE CASE WHEN v.win = 0 THEN g.w ELSE g.w2 END IS NOT NULL") + @"
    )
),
" + (partials ? partialsPlanAgg : @"plan_agg AS
(
    -- Execution-weighted per-exec cost per plan_id, per replica. Keeping replica_role in the grain all
    -- the way down is what makes the wider dedup key an improvement rather than a blend: were it dropped
    -- here, both replicas' rows would survive the dedup and then be summed into one number, and primary
    -- and secondary workload would be indistinguishable in the output.
    SELECT
        database_name,
        query_id,
        plan_id,
        replica_role," + Pair(@"
        win,") + @"
        -- The hash of the plan_id's newest row, ties on the hash (the same pick as Darling's reads), so a NULL time ranks last and a NULL hash is
        -- skipped (PlanIdHashPickSql). One plan_id can carry two hashes: Query Store renumbers its ids from the start after a clear, a restore or
        -- a drop and recreate of a same-named database, so rows of two generations share a (database, query_id, plan_id), and a plan can change
        -- its content under its id (the plan fetch's hash_stale case). plan_dedup groups by this value, so an arbitrary pick would move the
        -- plan's executions between its hash groups from run to run (#10200).
        " + PlanIdHashPickSql.Expression + @" AS query_plan_hash,
        SUM(execution_count) AS execs,
        SUM(avg_cpu_time_us * execution_count)::DOUBLE PRECISION / NULLIF(SUM(execution_count), 0) AS cpu_per_exec,
        SUM(avg_duration_us * execution_count)::DOUBLE PRECISION / NULLIF(SUM(execution_count), 0) AS dur_per_exec,
        MAX(last_execution_time) AS last_exec,
        bool_or(is_forced_plan) AS is_forced_plan,
        MAX(force_failure_count) AS force_failure_count,
        MAX(collection_id) AS text_collection_id,
        -- #5631: rows returned per call, weighted by executions over the same deduplicated intervals as
        -- cpu_per_exec. NULL when any interval has no avg_rowcount: a partial average would understate the
        -- output, and the output rule must not fire on it.
        CASE WHEN COUNT(avg_rowcount) < COUNT(*) THEN NULL
             ELSE SUM(avg_rowcount * execution_count)::DOUBLE PRECISION / NULLIF(SUM(execution_count), 0)
        END AS rows_per_exec
    FROM deduped
    GROUP BY " + Pair("win, ") + @"database_name, query_id, plan_id, replica_role
),
") + @"plan_dedup AS
(
    -- Collapse plan_ids that share a query_plan_hash (a recompile can produce an
    -- identical plan under a new plan_id); keep only plans with enough executions.
    SELECT
        database_name,
        query_id,
        replica_role," + Pair(@"
        win,") + @"
        query_plan_hash,
        SUM(execs) AS execs,
        SUM(cpu_per_exec * execs) / NULLIF(SUM(execs), 0) AS cpu_per_exec,
        SUM(dur_per_exec * execs) / NULLIF(SUM(execs), 0) AS dur_per_exec,
        MAX(last_exec) AS last_exec,
        bool_or(is_forced_plan) AS is_forced_plan,
        MAX(force_failure_count) AS force_failure_count,
        -- #9195: the group's newest deduplicated row, whose text `texts` reads for a candidate.
        MAX(text_collection_id) AS text_collection_id,
        -- #5630: one representative plan_id per plan group, for the compiled-inputs check. The latest group's is
        -- the plan that ran last; the best group's is the one that ran most. Their XML is fetched live, for
        -- candidates only.
        -- Ties break on plan_id (the struct orders by its second field), as Darling's read does, so the pick is the
        -- same on every pass and in both products.
        arg_max(plan_id, (last_exec, plan_id)) AS newest_plan_id,
        arg_max(plan_id, (execs, plan_id)) AS busiest_plan_id,
        -- #5631: NULL when any plan_id of the group has none.
        CASE WHEN COUNT(rows_per_exec) < COUNT(*) THEN NULL
             ELSE SUM(rows_per_exec * execs) / NULLIF(SUM(execs), 0)
        END AS rows_per_exec
    FROM plan_agg
    GROUP BY " + Pair("win, ") + @"database_name, query_id, replica_role, query_plan_hash
    HAVING SUM(execs) >= 25
),
ranked AS
(
    -- Rank WITHIN a replica: a regression means this replica's current plan is worse than the best plan
    -- this replica has run, never a cross-replica comparison of two different workloads.
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY " + Pair("win, ") + @"database_name, query_id, replica_role ORDER BY last_exec DESC) AS recency,
        ROW_NUMBER() OVER (PARTITION BY " + Pair("win, ") + @"database_name, query_id, replica_role ORDER BY cpu_per_exec ASC) AS cheapness
    FROM plan_dedup
),
compared AS
(
    -- Latest active plan vs the best-performing plan for the same query on the same replica.
    -- IS NOT DISTINCT FROM, never =: replica_role is NULL on every standalone server, every non-AG
    -- server and everything below SQL Server 2022, and NULL = NULL is UNKNOWN — an equi-join here would
    -- match nothing and silently disable plan-regression detection for the overwhelming majority of
    -- installs. The NULL-safe operator groups those rows the same way the PARTITION BYs above do.
    SELECT
        l.query_id," + Pair(@"
        l.win AS win,") + @"
        -- #9195: the latest plan's group, so the statement text is read from that group's rows, as it was when it rode through the steps above.
        l.replica_role AS replica_role,
        l.query_plan_hash AS latest_plan_hash,
        l.cpu_per_exec AS latest_cpu,
        l.dur_per_exec AS latest_dur,
        l.is_forced_plan AS latest_is_forced,
        l.force_failure_count AS force_failure_count,
        b.cpu_per_exec AS best_cpu,
        b.dur_per_exec AS best_dur,
        -- #2138: CPU is the PRIMARY signal — duration alone is confounded by blocking, IO waits, and
        -- machine contention that no plan choice caused, so it must not fire a plan-regression verdict
        -- by itself. A CPU regression scores at its own ratio; a duration-dominant one fires only when
        -- EXTREME (>= 4x) AND corroborated by at least mild CPU worsening (>= 1.25x), scored at half
        -- the duration ratio so it competes honestly with CPU-detected rows. NULL when neither path
        -- fires — the >= 2 gate below drops it.
        CASE
            WHEN l.cpu_per_exec / NULLIF(b.cpu_per_exec, 0) >= 2
                THEN l.cpu_per_exec / NULLIF(b.cpu_per_exec, 0)
            WHEN l.dur_per_exec / NULLIF(b.dur_per_exec, 0) >= 4
             AND l.cpu_per_exec / NULLIF(b.cpu_per_exec, 0) >= 1.25
                THEN l.dur_per_exec / NULLIF(b.dur_per_exec, 0) / 2
        END AS regression_factor,
        -- The resource-expenditure half of the importance gate (#2138): total CPU the LATEST plan burned
        -- over the window. The exec-count floor above only counts; this weighs.
        l.execs * l.cpu_per_exec AS latest_total_cpu_us,
        -- #7417: the CPU the regression lost in the window, the ranking key and a floor (PlanRegressionRanking): the
        -- per-execution difference times the latest plan's executions. A factor alone ranked a 455 us statement over a
        -- 1.2 s one. NULL cpu figures give NULL, which the floor drops.
        " + PerformanceMonitor.Analysis.PlanRegressionRanking.LostCpuExpressionSql + @" AS lost_cpu_us,
        l.database_name,
        -- #3953: when the best plan last ran, so the advice can state its age. The window reaches a full 14 days
        -- on both SKUs, so a best plan can be two weeks old.
        b.last_exec AS best_last_exec,
        -- #5630: the two groups' representative plans, for the OPTION (RECOMPILE) and compiled-inputs checks the C# side
        -- makes before it reports. The statement text comes after the ranking (#9195), see `texts` below.
        l.newest_plan_id AS latest_plan_id,
        b.busiest_plan_id AS best_plan_id,
        -- #5631: rows per call of the two plans, for the output rule (a newer plan that returns far more rows).
        l.rows_per_exec AS latest_rows,
        b.rows_per_exec AS best_rows,
        l.text_collection_id
    FROM ranked AS l
    JOIN ranked AS b
      ON  b.database_name = l.database_name
      AND b.query_id = l.query_id
      AND b.replica_role IS NOT DISTINCT FROM l.replica_role" + Pair(@"
      AND b.win = l.win") + @"
      AND b.cheapness = 1
    WHERE l.recency = 1
    AND   l.query_plan_hash <> b.query_plan_hash
),
candidates AS
(
    -- The numeric gates, ahead of the text (#9195): the rows that can be offenders are a handful of the window's queries, so the
    -- statement text is read for those only.
    SELECT *
    FROM compared
    WHERE regression_factor >= 2
    -- 10 CPU-seconds across the window: a NOISE floor, not an importance ranking — it exists to exclude
    -- near-zero-cost queries whose ratios are all sampling jitter. Magnitude ranking is the ORDER BY below (#7417).
    AND   latest_total_cpu_us >= 10000000
    -- #7417: and a CPU-path regression must have LOST that much of it (PlanRegressionRanking). A duration-path row keeps the
    -- bar above: it got slower through waits more than CPU, so its CPU loss is small by construction.
    AND   " + PerformanceMonitor.Analysis.PlanRegressionRanking.LostCpuFloorSql + @"
),
texts AS
(
    /* #9195: the statement text of the candidates only, one row each: the newest deduplicated row of the plan group the
       candidate's latest plan belongs to (text_collection_id). The text rides through none of the steps above, and the read
       below fetches the candidates' rows by key, so it decodes the text of those rows and no others. The text of one query_id
       is the same on every row of it (Query Store keeps it once per query), so one row of the group gives the group's text.
       collection_id is unique per row (CollectionIdGenerator). The GROUP BY keeps one row per key if the hot table and the
       archive both hold a row, as they can between an archival's copy and its delete. That row passed the window, Regular and
       replica filters in `deduped`, so they are not repeated here. */
    SELECT s.collection_id, any_value(s.query_text) AS query_text
    FROM v_query_store_stats AS s
    WHERE s.server_id = $1
    AND   s.collection_id IN (SELECT text_collection_id FROM candidates)
    GROUP BY s.collection_id
)
SELECT
    c.query_id,
    c.latest_cpu,
    c.latest_dur,
    c.latest_is_forced,
    c.force_failure_count,
    c.best_cpu,
    c.best_dur,
    c.regression_factor,
    -- #3902: appended, so the ordinals above are untouched. With query_id it names each offender for the
    -- regressed-queries drill-down (AnalysisContext.PlanRegressionOffenders).
    c.database_name,
    -- #3953: appended for the same reason.
    c.best_last_exec,
    -- #5630: appended for the same reason.
    t.query_text,
    c.latest_plan_id,
    c.best_plan_id,
    -- #5631: appended for the same reason.
    c.latest_rows,
    c.best_rows,
    -- #9353: appended, the ranking key, so a read that took the databases one at a time can put their rows in this statement's order.
    c.lost_cpu_us,
    -- #9353: appended, the last part of that order's unique key (below).
    c.replica_role" + Pair(@",
    -- #9994: appended, the window the row belongs to.
    c.win") + @"
FROM candidates AS c
LEFT JOIN texts AS t
  ON  t.collection_id = c.text_collection_id
-- #6548: SQL Server own housekeeping statements (change tracking cleanup and the like) are not application code. Left out
-- BEFORE the LIMIT below, so they cannot use up its rows or lead the fact.
WHERE NOT regexp_matches(lower(COALESCE(t.query_text, '')), '" + PerformanceMonitor.Common.InternalStatements.LowerTextPattern + @"')
-- #7417: by the CPU the regression lost, the factor second. The first row leads the card and its force statement.
-- #9353: then the row's own key, so two rows that tie on both come out in the same order every time, and a read that took the
-- databases one at a time (PlanRegressionRankKey) can put its rows in exactly this order. One row per (database, query, replica).
-- #5630: more rows than the fact keeps (the limit). The C# side drops the rows the shared input rule rules out and keeps
-- the first MaxPlanRegressionOffenders (20) of what is left, so a dropped row does not leave the fact one
-- offender short.
" + (pair
            /* The limit counts inside a window, so each window keeps the rows its own statement keeps. */
            ? "QUALIFY ROW_NUMBER() OVER (PARTITION BY c.win ORDER BY " + order + ") <= 100\nORDER BY c.win, " + order
            : "ORDER BY " + order + "\nLIMIT 100");
    }


    /// <summary>
    /// Runs <paramref name="sql"/> (the cost statement: $1 server, $2 the 14-day window start, $3 the window end, $4 and up the
    /// secondary-replica databases) on the caller's open connection, which holds the store's read lock.
    /// </summary>
    internal static async Task<List<PlanRegressionCandidate>> ReadPlanRegressionCandidatesAsync(
        DuckDBConnection connection, AnalysisContext context, ArchiveReadPlan plan, string sql)
        => (await ReadRankedPlanRegressionCandidatesAsync(connection, context, plan, sql, databases: null)).ConvertAll(r => r.Candidate);

    /// <summary>
    /// The cost statement's rows with the CPU each lost, the key the statement ranks by. <paramref name="databases"/> limits the read to
    /// those databases (#9353): every comparison in the statement stays inside one database, so its rows are those databases' rows of
    /// the whole read, and a pass that reads its databases in batches lets go of the store's lock between them.
    /// </summary>
    internal static async Task<List<RankedPlanRegression>> ReadRankedPlanRegressionCandidatesAsync(
        DuckDBConnection connection, AnalysisContext context, ArchiveReadPlan plan, string sql, IReadOnlyList<string>? databases,
        PlanRegressionCostWindow? window = null, QueryStoreReducedSource? source = null)
    {
        var scan = window ?? PlanRegressionCostWindow.Exact(context);
        var candidates = new List<RankedPlanRegression>();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = scan.ScanStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = scan.ScanEnd });
        /* #5558: Query Store on a secondary copy is the primary's content, and rows from the days this node was
           primary stay in the window, so the read skips those databases. */
        cmd.CommandText = SecondaryReplicaScope.Apply(cmd.CommandText, cmd, context, "PLAN_REGRESSION", "database_name", 4);
        if (source is not null) cmd.CommandText = source.Apply(cmd, cmd.CommandText);
        cmd.CommandText = plan.Apply(cmd.CommandText).Replace("/*DB*/", DatabaseFilter(databases), StringComparison.Ordinal);
        using var reader = await cmd.ExecuteProfiledReaderAsync("plan-regression-cost", context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            candidates.Add(ReadRankedRow(reader));
        }
        return candidates;
    }

    /// <summary>One row of the cost statement, in the column order both the one-window and the two-window statement return.</summary>
    private static RankedPlanRegression ReadRankedRow(System.Data.Common.DbDataReader reader)
    {
        var candidate = new PlanRegressionCandidate(
            QueryId: reader.IsDBNull(0) ? 0L : ToInt64(reader.GetValue(0)),
            LatestCpu: reader.IsDBNull(1) ? 0.0 : Convert.ToDouble(reader.GetValue(1)),
            LatestIsForced: (!reader.IsDBNull(3) && Convert.ToBoolean(reader.GetValue(3))) ? 1 : 0,
            ForceFailureCount: reader.IsDBNull(4) ? 0L : ToInt64(reader.GetValue(4)),
            BestCpu: reader.IsDBNull(5) ? 0.0 : Convert.ToDouble(reader.GetValue(5)),
            RegressionFactor: reader.IsDBNull(7) ? 0.0 : Convert.ToDouble(reader.GetValue(7)),
            DatabaseName: reader.GetString(8),
            BestLastExec: reader.IsDBNull(9) ? null : Convert.ToDateTime(reader.GetValue(9)),
            QueryText: reader.IsDBNull(10) ? null : reader.GetString(10),
            LatestPlanId: reader.IsDBNull(11) ? null : ToInt64(reader.GetValue(11)),
            BestPlanId: reader.IsDBNull(12) ? null : ToInt64(reader.GetValue(12)),
            LatestRows: reader.IsDBNull(13) ? null : Convert.ToDouble(reader.GetValue(13)),
            BestRows: reader.IsDBNull(14) ? null : Convert.ToDouble(reader.GetValue(14)));
        /* NULL sorts last in the statement's ORDER BY, so a row with no lost CPU ranks below every other. */
        var lostCpu = reader.FieldCount > 15 && !reader.IsDBNull(15) ? Convert.ToDouble(reader.GetValue(15)) : double.NegativeInfinity;
        return new RankedPlanRegression(candidate, lostCpu, reader.FieldCount > 16 && !reader.IsDBNull(16) ? reader.GetString(16) : null);
    }

    /// <summary>A row of the two-window statement: the window it belongs to (0 the first, 1 the second) and the row.</summary>
    internal readonly record struct WindowedPlanRegression(int Window, RankedPlanRegression Row);

    /// <summary>
    /// Runs <see cref="PlanRegressionCostPairSql"/> on the caller's open connection (#9994): one scan of <paramref name="both"/>, the two
    /// windows together, that returns the rows of <paramref name="first"/> and of <paramref name="second"/>, each marked with its window.
    /// The two windows share <paramref name="context"/>'s server and secondary-replica scope. <paramref name="sql"/> is the statement to run
    /// (a test runs <see cref="PlanRegressionCostPairFullDedupeSql"/> beside it); null is <see cref="PlanRegressionCostPairSql"/>, or
    /// <see cref="PlanRegressionCostPairPartialsSql"/> when <paramref name="source"/> reads some derived file from its partial (#9994).
    /// </summary>
    internal static async Task<List<WindowedPlanRegression>> ReadRankedPlanRegressionPairAsync(
        DuckDBConnection connection, AnalysisContext context, ArchiveReadPlan plan, IReadOnlyList<string>? databases,
        PlanRegressionCostWindow both, PlanRegressionCostWindow first, PlanRegressionCostWindow second,
        QueryStoreReducedSource? source = null, string? sql = null)
    {
        var rows = new List<WindowedPlanRegression>();
        var usePartials = sql is null && source is { UsesPartials: true };
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql ?? (usePartials ? PlanRegressionCostPairPartialsSql : PlanRegressionCostPairSql);
        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = both.ScanStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = both.ScanEnd });
        cmd.Parameters.Add(new DuckDBParameter { Value = first.ScanStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = first.ScanEnd });
        cmd.Parameters.Add(new DuckDBParameter { Value = second.ScanStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = second.ScanEnd });
        cmd.CommandText = SecondaryReplicaScope.Apply(cmd.CommandText, cmd, context, "PLAN_REGRESSION", "database_name", 8);
        if (source is not null) cmd.CommandText = usePartials ? source.ApplyCost(cmd, cmd.CommandText) : source.Apply(cmd, cmd.CommandText);
        cmd.CommandText = plan.Apply(cmd.CommandText).Replace("/*DB*/", DatabaseFilter(databases), StringComparison.Ordinal);
        using var reader = await cmd.ExecuteProfiledReaderAsync("plan-regression-cost", context.CancellationToken);
        var windowColumn = reader.FieldCount - 1;
        while (await reader.ReadAsync(context.CancellationToken))
        {
            rows.Add(new WindowedPlanRegression(Convert.ToInt32(reader.GetValue(windowColumn)), ReadRankedRow(reader)));
        }
        return rows;
    }

    /// <summary>A cost statement row with the two things its order needs besides the candidate's own fields.</summary>
    internal readonly record struct RankedPlanRegression(PlanRegressionCandidate Candidate, double LostCpu, string? ReplicaRole)
    {
        internal PlanRegressionRankKey Key => new(LostCpu, Candidate.RegressionFactor, Candidate.DatabaseName, Candidate.QueryId, ReplicaRole);
    }

    /// <summary>
    /// What the plan regression statements order by (#9353): the CPU the regression lost, the factor, then (database, query, replica),
    /// which is unique to a row. A pass that reads its databases in turn puts their rows through <see cref="InRankOrder"/>, and the
    /// result is the one statement's order, ties included. NULL sorts last in the statement, as -infinity does here.
    /// </summary>
    internal readonly record struct PlanRegressionRankKey(double LostCpu, double Factor, string Database, long QueryId, string? ReplicaRole);

    /// <summary>
    /// The statement's database predicate for its <c>/*DB*/</c> marker (#9353), the names written into it as string constants
    /// (<see cref="SqlStringConstant"/>). A constant, not a parameter (#9994): with the names bound as parameters, a batch does not read
    /// exactly its own databases' rows for every name the store holds. The names are collected text, so the callers write the
    /// predicate after every other rewrite of the statement's text: <see cref="ArchiveReadPlan.Apply"/> replaces view names wherever they
    /// appear, inside a constant too.
    /// No databases: no predicate, every database. A NULL database_name cannot reach the Query Store table (its column is NOT NULL), and a
    /// row with one would not reach a result anyway, because the statements pair a plan with the best plan of the same database
    /// (<c>b.database_name = l.database_name</c>), which a NULL never matches. So the rows never depend on how many databases the store has.
    /// </summary>
    internal static string DatabaseFilter(IReadOnlyList<string>? databases)
    {
        if (databases is null) return "";
        return $"AND database_name IN ({string.Join(", ", databases.Select(SqlStringConstant))})";
    }

    /// <summary>
    /// <paramref name="value"/> as a DuckDB string constant: between single quotes, each single quote doubled. Every other character
    /// stands for itself there, a backslash included. A NUL is written as <c>chr(0)</c> joined to the quoted parts with <c>||</c>, because
    /// the statement's text reaches DuckDB as a NUL-terminated string, where a NUL would end the text inside the quotes.
    /// </summary>
    internal static string SqlStringConstant(string value)
    {
        var parts = value.Split('\0').Select(p => "'" + p.Replace("'", "''", StringComparison.Ordinal) + "'").ToList();
        return parts.Count == 1 ? parts[0] : "(" + string.Join(" || chr(0) || ", parts) + ")";
    }

    /// <summary>A database of the plan regression window and the rows it holds there, the measure of how long its read takes.</summary>
    internal readonly record struct PlanRegressionDatabase(string Name, long Rows);

    /// <summary>
    /// The longest hold of the store's read lock one batch of databases aims for (#9353): a fifth of the 5 s the housekeeping writers wait.
    /// </summary>
    internal static readonly TimeSpan PlanRegressionHoldTarget = TimeSpan.FromSeconds(1);

    /// <summary>
    /// The longest hold of the store's read lock one batch of databases aims for in a compare's two-window read (#9994). Longer than
    /// <see cref="PlanRegressionHoldTarget"/>, because each batch is a statement of its own and the compare's first call waits for all of
    /// them. 1.3 s, so that the largest first hold the read takes whole, <see cref="PlanRegressionOneHoldTolerance"/> times the target
    /// priced at 1.95 s, ends inside the 4 s a budgeted writer's park tail can follow even when its rows cost twice their price. The tail
    /// is 1.25 times the longest recent read hold, and a hold counts toward it only up to 0.8 of the writer's budget (#9196), 4 s of the
    /// 5 s the housekeeping writers wait; a hold past that is outwaited only by a writer that arrives while it runs. Twice the price is
    /// the slowest lab regime (one DuckDB thread, the lab process sharing its core with a busy loop) with every derived file removed
    /// and the failures read beside the statement.
    /// </summary>
    internal static readonly TimeSpan PlanRegressionComparePairHoldTarget = TimeSpan.FromMilliseconds(1300);

    /// <summary>
    /// How many rows the next batch may read: the rows the last batch read, scaled by how far its hold was from <paramref name="target"/>.
    /// The rate is taken from the whole hold, so a batch whose hold was mostly the fixed cost of decoding the window (every read of
    /// the Parquet files decodes the same columns of every row group, whichever database it keeps) over-states the cost of a row, and
    /// the next batch is smaller than it could be, never larger.
    /// </summary>
    internal static long NextBatchRows(long rowsRead, TimeSpan held, TimeSpan target)
    {
        if (held <= TimeSpan.Zero) return long.MaxValue;
        var rows = rowsRead * (target.TotalSeconds / held.TotalSeconds);
        return rows >= long.MaxValue ? long.MaxValue : (long)rows;
    }

    /// <summary>
    /// How many rows the next batch may read when the hold that just ended is priced in two parts (#10263): what it spent before its
    /// statement started (<paramref name="beforeStatement"/>: the connection, the source build, any check and the database list), which the
    /// next hold spends again as <paramref name="nextBeforeStatement"/> (the same without a check the stamp spares it and without the
    /// list), and the statement. The statement's time less its fixed cost (<see cref="PlanRegressionStatementFixedCost"/>) over the rows
    /// it read is the cost of a row, so the next batch is the rows that fill what is left of <paramref name="target"/> after the fixed cost of a hold:
    /// a hold the estimate says fits does fit, where the rate of the whole hold (<see cref="NextBatchRows(long, TimeSpan, TimeSpan)"/>) charged
    /// every row for a fixed cost that does not shrink with the batch and shrank each hold's batch until the read ran in a hold per database.
    /// A cost of a row below a quarter of the price (<see cref="PlanRegressionStatementRowMicroseconds"/>) is not believed, and a
    /// statement with no time left over its fixed cost is priced at the price. Zero when the fixed cost alone fills the target: the batch is then one
    /// database, as <see cref="FirstBatchRows"/> gives. A hold with nothing to split is sized by the rate of the whole hold.
    /// </summary>
    internal static long NextBatchRows(long rowsRead, TimeSpan held, TimeSpan beforeStatement, TimeSpan nextBeforeStatement, TimeSpan target)
    {
        if (rowsRead <= 0 || held <= beforeStatement) return NextBatchRows(rowsRead, held, target);
        var measured = ((held - beforeStatement) - PlanRegressionStatementFixedCost).TotalMicroseconds / rowsRead;
        var perRow = measured > 0 ? Math.Max(measured, PlanRegressionStatementRowMicroseconds / 4) : PlanRegressionStatementRowMicroseconds;
        var room = (target - nextBeforeStatement - PlanRegressionStatementFixedCost).TotalMicroseconds;
        if (!(room > 0)) return 0;
        var rows = room / perRow;
        return rows >= long.MaxValue ? long.MaxValue : (long)rows;
    }

    /// <summary>
    /// The next batch after one hold of <see cref="ReadPlanRegressionByDatabaseAsync"/> (#10263). A hold that read partials is priced in two
    /// parts, after the next hold's own fixed cost (<see cref="NextBatchRows(long, TimeSpan, TimeSpan, TimeSpan, TimeSpan)"/>): its partial
    /// statements and checks are a cost of the hold that does not shrink with the batch. A hold that read none (the call has no partials
    /// to read, or too few pairs stand to pay for them) spent no such cost and is priced by the rate of the whole hold
    /// (<see cref="NextBatchRows(long, TimeSpan, TimeSpan)"/>), so the call reads and sizes its holds as it does without partials.
    /// </summary>
    private static long NextBatchRowsOfHold(
        bool hasStamp, bool readPartials, long rowsRead, TimeSpan held, TimeSpan beforeStatement, TimeSpan nextBeforeStatement, TimeSpan target)
    {
        var afterFixedCost = hasStamp && readPartials;
        if (hasStamp) QueryStoreReducedSource.CountPricing(afterFixedCost);
        return afterFixedCost
            ? NextBatchRows(rowsRead, held, beforeStatement, nextBeforeStatement, target)
            : NextBatchRows(rowsRead, held, target);
    }

    /// <summary>
    /// The fixed cost of one cost statement's hold: the source build and the decode of the columns every statement reads whichever
    /// databases it keeps. 250 ms, measured on the Windows build box with the statement over the two smallest databases of a lab store.
    /// </summary>
    internal static readonly TimeSpan PlanRegressionStatementFixedCost = TimeSpan.FromMilliseconds(250);

    /// <summary>
    /// What one row of the window is priced at for the cost statement, in microseconds (#9994). A row costs the lab's build box about a
    /// quarter of that. The slow-host lab regime (one DuckDB thread, the lab process sharing its core with a busy loop) is the slowest
    /// host the lab has measured: its rows cost up to 2 microseconds with the derived files in use and up to 2.5 with every one removed,
    /// once the fixed cost (<see cref="PlanRegressionStatementFixedCost"/>) is taken out. The price is the same on every host because it
    /// comes from the rows the list returns, not from the list's time, which moves by a factor of several from one run to the next on
    /// the same store; the target and <see cref="PlanRegressionOneHoldTolerance"/> are chosen so that a read priced at its limit still
    /// ends inside the 4 s a writer's park tail can follow when its rows cost twice the price, and on a faster host the price errs long
    /// and a read splits a little early.
    /// </summary>
    internal const double PlanRegressionStatementRowMicroseconds = 1.25;

    /// <summary>
    /// How far past the target a read that nearly fits is let run in one hold (#9994): 1.5 times the target, 1.95 s for a compare's 1.3 s
    /// target. A read estimated within it is one statement, because splitting it costs more than the hold does (every statement decodes
    /// the window's columns again). A hold that runs past the target logs its estimate and its actual time
    /// (<see cref="DescribeHoldPastTarget"/>).
    /// </summary>
    internal const double PlanRegressionOneHoldTolerance = 1.5;

    /// <summary>The time the cost statement is estimated to take over <paramref name="rows"/> source rows: the fixed cost and a cost for every row.</summary>
    internal static TimeSpan EstimatedStatement(long rows)
    {
        var micros = Math.Max(0, rows) * PlanRegressionStatementRowMicroseconds;
        return PlanRegressionStatementFixedCost + (micros >= TimeSpan.MaxValue.TotalMicroseconds / 2 ? TimeSpan.MaxValue / 2 : TimeSpan.FromMicroseconds(micros));
    }

    /// <summary>
    /// Whether a read of <paramref name="rows"/> source rows, started after the hold had run for <paramref name="heldSoFar"/>, is
    /// expected to end within <see cref="PlanRegressionOneHoldTolerance"/> times <paramref name="target"/>: every database goes into
    /// the first hold, as one statement.
    /// </summary>
    internal static bool FitsOneHold(long rows, TimeSpan heldSoFar, TimeSpan target) =>
        heldSoFar + EstimatedStatement(rows) <= target * PlanRegressionOneHoldTolerance;

    /// <summary>
    /// How many rows the first batch may read when it runs under the hold that listed the databases (#9994). Every listed row when the
    /// whole read <see cref="FitsOneHold"/>. Otherwise the rows whose statement is expected to end inside <paramref name="target"/>,
    /// counted from the start of the hold. Zero when even the fixed cost does not fit: the batch is then the largest database alone.
    /// </summary>
    internal static long FirstBatchRows(long listedRows, TimeSpan heldSoFar, TimeSpan target)
    {
        if (FitsOneHold(listedRows, heldSoFar, target)) return long.MaxValue;
        var room = (target - heldSoFar - PlanRegressionStatementFixedCost).TotalMicroseconds;
        if (!(room > 0)) return 0;
        var rows = room / PlanRegressionStatementRowMicroseconds;
        return rows >= long.MaxValue ? long.MaxValue : (long)rows;
    }

    /// <summary>
    /// Whether what is left of a read after its first hold goes in one final hold (#9994): its rows are within
    /// <see cref="PlanRegressionOneHoldTolerance"/> times what <paramref name="budget"/> says one target can read. Without it a
    /// remainder a little over the budget is a hold for each database, and every one of them decodes the window's columns again.
    /// </summary>
    internal static bool RemainderFitsOneHold(long remainderRows, long budget) =>
        budget >= long.MaxValue || remainderRows <= budget * PlanRegressionOneHoldTolerance;

    /// <summary>
    /// Takes the next batch off <paramref name="pending"/> (largest database first): databases while their rows fit
    /// <paramref name="budget"/>, and always at least one. With <paramref name="foldRemainder"/> every database that is left when they
    /// all <see cref="RemainderFitsOneHold"/>, so what is left of a read that split is one final hold.
    /// </summary>
    internal static (List<string> Databases, long Rows) TakeBatch(List<PlanRegressionDatabase> pending, long budget, bool foldRemainder)
    {
        var batch = new List<string>();
        long batchRows = 0;
        var everything = foldRemainder && RemainderFitsOneHold(pending.Sum(d => d.Rows), budget);
        do
        {
            batch.Add(pending[0].Name);
            batchRows += pending[0].Rows;
            pending.RemoveAt(0);
        }
        while (pending.Count > 0 && (everything || batchRows + pending[0].Rows <= budget));
        return (batch, batchRows);
    }

    /// <summary>
    /// The log line for a hold of the two-window read that ran past its target (#9994): the rows it read, the time it was estimated to
    /// take and the time it took, so the writers' park tail and a trip of the housekeeping guard can be read against the estimate.
    /// </summary>
    internal static string DescribeHoldPastTarget(string serverName, int serverId, int hold, long rows, TimeSpan estimated, TimeSpan actual, TimeSpan target)
    {
        static long Ms(TimeSpan t) => (long)t.TotalMilliseconds;
        return string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $"Plan regression cost read hold {hold} for {serverName} (server {serverId}) ran past its target of {Ms(target)} ms: {rows} source rows, estimated {Ms(estimated)} ms, actual {Ms(actual)} ms");
    }

    private static readonly AsyncLocal<List<string>?> s_holdLines = new();

    /// <summary>A test seam, per async flow: collects the lines <see cref="DescribeHoldPastTarget"/> wrote on this flow from here on.</summary>
    internal static List<string> CaptureHoldLinesForTests()
    {
        var lines = new List<string>();
        s_holdLines.Value = lines;
        return lines;
    }

    internal static IOrderedEnumerable<T> InRankOrder<T>(IEnumerable<T> rows, Func<T, PlanRegressionRankKey> key) =>
        rows.OrderByDescending(r => key(r).LostCpu)
            .ThenByDescending(r => key(r).Factor)
            .ThenBy(r => key(r).Database, StringComparer.Ordinal)
            .ThenBy(r => key(r).QueryId)
            .ThenBy(r => key(r).ReplicaRole is null ? 1 : 0)
            .ThenBy(r => key(r).ReplicaRole, StringComparer.Ordinal);

    /// <summary>
    /// Runs a plan regression read (<paramref name="readOne"/>: its statement, on an open connection, for the listed databases, or for all
    /// of them when the list is null) over batches of databases, each batch under its own hold of the store's read lock, and returns every
    /// row. Every comparison in these statements stays inside one database, so a database's rows are its rows of the whole read, and a
    /// housekeeping writer waiting on its 5 s budget gets in between the reads (#9353). The databases are listed with their row counts
    /// first, under a hold of their own. One database, or none, is read as one statement. <paramref name="onlyDatabases"/> drops the
    /// databases a read cannot return a row for. The caller puts the rows in order and cuts them (<see cref="InRankOrder"/>).
    /// <para>
    /// Every read decodes the same columns of the window's Parquet row groups whichever databases it keeps, because rows are written in
    /// collection order and a row group holds several databases. A read per database multiplied the pass's time by the number of databases
    /// (20 databases took 4.7 times as long as one statement, 50 took 10.6 times), so the databases go in batches. The first batch is the
    /// largest database alone. Each next batch takes databases, largest first, while their rows fit what the last batch's hold says one
    /// <paramref name="holdTarget"/> can read (<see cref="NextBatchRows"/>), and always at least one. A database is never split, so one
    /// that holds longer than the target alone is a batch of its own.
    /// </para>
    /// <paramref name="betweenReads"/> is a test seam, run with the lock let go before each read after the first. The plan is taken once, before
    /// the first hold: a store reset between two holds moves the archive generation, and the plan then reads the views, which hold every row.
    /// </summary>
    internal static Task<(List<T> Rows, PlanRegressionStatementTime Time)> ReadPlanRegressionByDatabaseAsync<T>(
        DuckDbInitializer duckDb, AnalysisContext context, ArchiveReadPlan plan,
        Func<DuckDBConnection, IReadOnlyList<string>?, Task<List<T>>> readOne, Action? betweenReads, ISet<string>? onlyDatabases = null,
        TimeSpan? holdTarget = null, PlanRegressionCostWindow? window = null) =>
        ReadPlanRegressionByDatabaseAsync(duckDb, context, plan, (connection, databases, _) => readOne(connection, databases),
            betweenReads, onlyDatabases, holdTarget, window, reducedWindows: null);

    /// <summary>
    /// The same read, and when <paramref name="reducedWindows"/> is set (#9994) each hold's statements read a
    /// <see cref="QueryStoreReducedSource"/> built for those windows, in one read transaction per hold, instead of every raw row.
    /// The database list is built for <paramref name="window"/>, and each batch's statement for the windows the statement filters on.
    /// <para>
    /// With <paramref name="firstBatchInListHold"/> (#9994) the list and the first batch share one hold, one read transaction and one
    /// source, built for the windows the statement filters on: a row the statement can return is a row of that source inside
    /// <paramref name="window"/>, so the list names its database. The first hold is priced from the rows the list returns and a cost
    /// for each row (<see cref="EstimatedStatement"/>), not from the list's time: every database goes into it, as one statement with no
    /// database predicate, when the read is expected to end within <see cref="PlanRegressionOneHoldTolerance"/> times the target
    /// (<see cref="FitsOneHold"/>). A read that does not fit takes databases, largest first, while their rows fit
    /// <see cref="FirstBatchRows"/>, and always at least one. What is left goes in one final hold when its rows are within that
    /// tolerance of what the first hold's rate says one target reads (<see cref="RemainderFitsOneHold"/>), and otherwise in batches,
    /// each under a hold of its own with a source of its own, sized by <see cref="NextBatchRows"/> from the whole hold before it. A
    /// hold that runs past the target logs its estimate and its actual time (<see cref="DescribeHoldPastTarget"/>).
    /// </para>
    /// </summary>
    internal static async Task<(List<T> Rows, PlanRegressionStatementTime Time)> ReadPlanRegressionByDatabaseAsync<T>(
        DuckDbInitializer duckDb, AnalysisContext context, ArchiveReadPlan plan,
        Func<DuckDBConnection, IReadOnlyList<string>?, QueryStoreReducedSource?, Task<List<T>>> readOne, Action? betweenReads, ISet<string>? onlyDatabases,
        TimeSpan? holdTarget, PlanRegressionCostWindow? window, IReadOnlyList<QueryStoreReducedSource.Window>? reducedWindows,
        bool firstBatchInListHold = false)
    {
        var time = default(PlanRegressionStatementTime);
        var rows = new List<T>();
        var target = holdTarget ?? PlanRegressionHoldTarget;
        var pending = new List<PlanRegressionDatabase>();
        var readBatches = false;
        var budget = 0L;
        var first = true;
        var listedRows = 0L;
        var firstEstimatedHold = TimeSpan.Zero;
        var firstPriced = false;
        var holds = 0;
        /* #9994: a compare's two-window read takes the derived files that have a partial from it, where the reader proves that exact. The
           proof is made in the call's first hold and every later hold takes it while its stamp holds (#10263). */
        var stamp = firstBatchInListHold && reducedWindows is { Count: 2 } ? new QueryStoreReducedSource.ClaimStamp() : null;

        void Listed(List<PlanRegressionDatabase> databases)
        {
            if (onlyDatabases is not null) databases = databases.Where(d => onlyDatabases.Contains(d.Name)).ToList();
            listedRows = databases.Sum(d => d.Rows);
            readBatches = databases.Count > 1;
            /* Largest first, name second, so the order is the same every time. */
            if (readBatches) pending = databases.OrderByDescending(d => d.Rows).ThenBy(d => d.Name, StringComparer.Ordinal).ToList();
        }

        /* The next batch: databases while their rows fit the budget, and always at least one. Null, for every database, when the read
           is not in batches. */
        (List<string>? Databases, long Rows) NextBatch()
        {
            if (!readBatches) return (null, 0);
            /* #9994: what is left of a compare's read goes in one final hold when it nearly fits the budget. */
            return TakeBatch(pending, budget, foldRemainder: firstBatchInListHold && !first);
        }

        /* #9994: a hold of a compare's read that ran past its target says so, with the time it was estimated to take. */
        void ReportHold(long rows, TimeSpan estimated, TimeSpan actual)
        {
            holds++;
            if (!firstBatchInListHold || actual <= target) return;
            var line = DescribeHoldPastTarget(context.ServerName, context.ServerId, holds, rows, estimated, actual, target);
            AppLogger.Info("DuckDbFactCollector", line);
            s_holdLines.Value?.Add(line);
        }

        /* #10263: the partials-only check of partials this call has not seen runs here, before the read lock, so a first hold that reads as it
           does without partials (below the share floor) holds the lock for what that read holds it for. */
        if (stamp is not null)
        {
            var checkFrom = Stopwatch.GetTimestamp();
            var madeAStep = await QueryStoreReducedSource.PrepareVerdictsAsync(stamp, duckDb, plan, context.ServerId, reducedWindows!, context.CancellationToken);
            if (madeAStep) time = AddCheck(time, Stopwatch.GetElapsedTime(checkFrom));
        }

        {
            var waitStarted = Stopwatch.GetTimestamp();
            using var readLock = duckDb.AcquireReadLock(context.CancellationToken);
            var heldFrom = Stopwatch.GetTimestamp();
            time.Wait += Stopwatch.GetElapsedTime(waitStarted, heldFrom);
            using var connection = duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);

            var statementFrom = Stopwatch.GetTimestamp();
            var firstBatchRows = 0L;
            var firstCovered = 0L;
            var firstBeforeStatement = TimeSpan.Zero;
            var firstNextBefore = TimeSpan.Zero;
            var firstReadPartials = false;
            if (reducedWindows is null)
            {
                Listed(await ReadPlanRegressionDatabasesAsync(connection, context, plan, window));
            }
            else if (!firstBatchInListHold)
            {
                var scan = window ?? PlanRegressionCostWindow.Exact(context);
                Listed(await QueryStoreReducedSource.RunAsync(
                    connection, duckDb, plan, context.ServerId, [new QueryStoreReducedSource.Window(scan.ScanStart, scan.ScanEnd)],
                    source => ReadPlanRegressionDatabasesAsync(connection, context, plan, window, source), context.CancellationToken));
            }
            else
            {
                rows.AddRange(await QueryStoreReducedSource.RunAsync(
                    connection, duckDb, plan, context.ServerId, reducedWindows, stamp,
                    async source =>
                    {
                        /* The next hold builds its source as this one did, and takes the proof this hold made (#10263): it spends this hold's
                           build less its check, and not the list. */
                        firstNextBefore = Stopwatch.GetElapsedTime(heldFrom) - (stamp?.TakeCheckSpent() ?? TimeSpan.Zero);
                        firstReadPartials = source.UsesPartials;
                        Listed(await ReadPlanRegressionDatabasesAsync(connection, context, plan, window, source));
                        var heldBefore = Stopwatch.GetElapsedTime(heldFrom);
                        firstBeforeStatement = heldBefore;
                        firstPriced = true;
                        budget = FirstBatchRows(listedRows, heldBefore, target);
                        var (batch, batchRows) = NextBatch();
                        firstBatchRows = batchRows;
                        /* Every listed database: the statement with no database predicate is the same read, and plans as one. */
                        if (pending.Count == 0 && onlyDatabases is null) batch = null;
                        var covered = batch is null ? listedRows : batchRows;
                        firstEstimatedHold = heldBefore + EstimatedStatement(covered);
                        firstCovered = covered;
                        return await readOne(connection, batch, source);
                    },
                    context.CancellationToken));
                first = false;
            }
            time.Statement += Stopwatch.GetElapsedTime(statementFrom);
            time.Held = Stopwatch.GetElapsedTime(heldFrom);
            if (firstPriced)
            {
                time.FirstBatch = new FirstBatchPricing(listedRows, firstEstimatedHold, time.Held);
                ReportHold(firstCovered, firstEstimatedHold, time.Held);
            }
            if (!first)
            {
                budget = NextBatchRowsOfHold(stamp is not null, firstReadPartials, firstBatchRows, time.Held, firstBeforeStatement, firstNextBefore, target);
            }
        }

        while (first || pending.Count > 0)
        {
            /* With a hold of its own for the list, the first batch is the largest database alone: nothing is known yet of how fast a
               row reads. */
            var (batch, batchRows) = NextBatch();

            if (!first) betweenReads?.Invoke();
            first = false;

            var waitStarted = Stopwatch.GetTimestamp();
            using var readLock = duckDb.AcquireReadLock(context.CancellationToken);
            var heldFrom = Stopwatch.GetTimestamp();
            time.Wait += Stopwatch.GetElapsedTime(waitStarted, heldFrom);
            using var connection = duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);

            var statementFrom = Stopwatch.GetTimestamp();
            /* What the hold has spent when its statement starts: the connection open and, for a reduced read, the source build. The
               estimate adds it to the statement's, so the estimate and the actual measure the same span, from the lock to the end of the
               statement, as the first hold's do. */
            var heldBefore = Stopwatch.GetElapsedTime(heldFrom);
            var nextBefore = heldBefore;
            var readPartials = false;
            rows.AddRange(reducedWindows is null
                ? await readOne(connection, batch, null)
                : await QueryStoreReducedSource.RunAsync(
                    connection, duckDb, plan, context.ServerId, reducedWindows, stamp,
                    source =>
                    {
                        readPartials = source.UsesPartials;
                        heldBefore = Stopwatch.GetElapsedTime(heldFrom);
                        /* The next hold spends this hold's build, and a check only when the stamp no longer holds (#10263). */
                        nextBefore = heldBefore - (stamp?.TakeCheckSpent() ?? TimeSpan.Zero);
                        return readOne(connection, batch, source);
                    },
                    context.CancellationToken));
            time.Statement += Stopwatch.GetElapsedTime(statementFrom);
            var held = Stopwatch.GetElapsedTime(heldFrom);
            if (held > time.Held) time.Held = held;
            ReportHold(batchRows, heldBefore + EstimatedStatement(batchRows), held);
            budget = NextBatchRowsOfHold(stamp is not null, readPartials, batchRows, held, heldBefore, nextBefore, target);
        }

        return (rows, time);
    }

    /// <summary>
    /// The window the cost statement scans, and what keys the keep for it (#9957). <c>ScanStart</c> is the lower bound on
    /// <c>last_execution_time</c> (the window start less 14 days) and <c>ScanEnd</c> the upper bound on <c>collection_time</c>.
    /// </summary>
    internal readonly record struct PlanRegressionCostWindow(DateTime ScanStart, DateTime ScanEnd)
    {
        /// <summary>The context's own window: an anchored read, or a read whose store held no recent row to clamp to.</summary>
        internal static PlanRegressionCostWindow Exact(AnalysisContext context) =>
            new(context.TimeRangeStart.AddDays(-14), context.TimeRangeEnd);
    }

    /// <summary>How far before a clock window's end the newest row is looked for. A server with no row that recent keeps its exact window.</summary>
    internal static readonly TimeSpan PlanRegressionCostNewestRowLookback = TimeSpan.FromDays(1);

    /// <summary>
    /// The window the cost statement runs over for <paramref name="context"/> (#9957). An anchored read, or any read whose end is not the
    /// clock, keeps its exact window. A read whose end is the clock ends at the newest <c>collection_time</c> the store holds for the server
    /// at or before it: the statement cannot see a row after that, so the rows are the same, and the end no longer moves from one read to the
    /// next, so the reads between two collections share one scan. The start follows from that end and the window's length. The newest row is
    /// read through the archive view, looking back <see cref="PlanRegressionCostNewestRowLookback"/> so the read prunes the archive; a store
    /// with no row that recent for the server, or a read that fails, keeps the exact window. The key does not see rows stored below the newest
    /// <c>collection_time</c> (the backfill worker's, a repair's deletes), so those reach a read once the keep's lifetime ends.
    /// </summary>
    internal async Task<PlanRegressionCostWindow> ResolvePlanRegressionCostWindowAsync(AnalysisContext context)
    {
        var exact = PlanRegressionCostWindow.Exact(context);
        if (!context.WindowEndsAtClock) return exact;
        try
        {
            using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);
            using var cmd = connection.CreateCommand();
            cmd.CommandText = "SELECT max(collection_time) FROM v_query_store_stats WHERE server_id = $1 AND collection_time <= $2 AND collection_time >= $3";
            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd - PlanRegressionCostNewestRowLookback });
            var value = await cmd.ExecuteScalarAsync(context.CancellationToken);
            if (value is not DateTime at) return exact;
            var newest = DateTime.SpecifyKind(at, DateTimeKind.Utc);
            return new PlanRegressionCostWindow(newest - (context.TimeRangeEnd - context.TimeRangeStart) - TimeSpan.FromDays(14), newest);
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            /* record: false logs the failure without marking the family unread: the read keeps its exact window, so its rows are whole. */
            ReportCollectionFailure(ex, context, record: false);
            return exact;
        }
    }

    /// <summary>
    /// The cost statement's candidates in its own order and cut (#9353): the CPU lost, the factor second, the row's key last, the first
    /// <see cref="PlanRegressionCostCap"/> (#9888). Read in batches of databases (<see cref="ReadPlanRegressionByDatabaseAsync{T}"/>), and the
    /// same rows in the same order as one statement over every database gives, ties included. The rows the statement returned beyond the cap
    /// are counted in <see cref="PlanRegressionStatementTime.LeftOut"/>. A read for a server, scan window and secondary-database scope that
    /// was made under <see cref="PlanRegressionCostKeep.KeepFor"/> ago is answered from the rows it returned, without the statement
    /// (#9888): the periodic pass, a user's read and a repeated compare share one scan. The keep belongs to the store, so every collector
    /// on it shares it (#9957). The kept rows are the statement's whole result, so the cap is applied to them on every read.
    /// <paramref name="window"/> is the window <see cref="ResolvePlanRegressionCostWindowAsync"/> returned, with <paramref name="plan"/> planned
    /// for its start; null resolves it here.
    /// </summary>
    internal async Task<(List<PlanRegressionCandidate> Candidates, PlanRegressionStatementTime Time)> ReadPlanRegressionCostAsync(
        AnalysisContext context, ArchiveReadPlan plan, PlanRegressionCostWindow? window = null)
    {
        var cap = PlanRegressionCostCapForTests ?? PlanRegressionCostCap;
        var scan = window ?? await ResolvePlanRegressionCostWindowAsync(context);
        var key = CostKeepKey(context, scan);
        var keep = CostKeep;
        var ranked = keep.TryGet(key);

        var time = default(PlanRegressionStatementTime);
        if (ranked is null)
        {
            Interlocked.Increment(ref _planRegressionCostStatementRuns);
            (ranked, time) = await ReadPlanRegressionByDatabaseAsync(
                _duckDb, context, plan,
                (connection, databases, source) => ReadRankedPlanRegressionCandidatesAsync(connection, context, plan, PlanRegressionCostSql, databases, scan, source),
                AfterPlanRegressionDatabaseReadForTests, null, PlanRegressionHoldTargetForTests, scan,
                [new QueryStoreReducedSource.Window(scan.ScanStart, scan.ScanEnd)]);
            time.KeepHitsSincePreviousStatement = keep.Store(key, ranked);
        }
        else
        {
            time.FromKeep = true;
        }

        var ordered = InRankOrder(ranked, r => r.Key).ToList();
        time.LeftOut = Math.Max(0, ordered.Count - cap);
        return (ordered.Take(cap).Select(r => r.Candidate).ToList(), time);
    }

    /// <summary>What keys the keep for a cost read of <paramref name="context"/> over <paramref name="scan"/>.</summary>
    private static PlanRegressionCostKeep.Key CostKeepKey(AnalysisContext context, PlanRegressionCostWindow scan)
    {
        var secondaries = context.SecondaryReplicaDatabases is { Count: > 0 } set ? string.Join('\u001f', set.OrderBy(d => d, StringComparer.Ordinal)) : "";
        return new PlanRegressionCostKeep.Key(context.ServerId, scan.ScanStart, scan.ScanEnd, secondaries);
    }

    /// <summary>
    /// #9994: reads the cost statement's rows for two windows of one server in one scan and keeps each window's rows under its own key, so
    /// the two fact passes that follow (a compare's baseline and comparison) are answered from the keep and the archive is read once, not
    /// once per window. Each window's kept rows are the rows its own statement returns (<see cref="PlanRegressionCostPairSql"/>). The scan
    /// lists the databases and reads as many as <see cref="PlanRegressionComparePairHoldTarget"/> is expected to allow under one hold,
    /// with one <see cref="QueryStoreReducedSource"/>: every database, as one statement, when they all fit. The databases that do not
    /// fit are read in batches, each under a hold of its own that aims for the same target.
    /// Returns false, and reads nothing, when the keep already holds either window (the other then costs one statement on its own),
    /// or when the two cannot share a statement: different servers, different secondary-replica scopes (a failover between the windows),
    /// or one window. A read that fails is reported and returns false: each fact pass then runs its own statement.
    /// </summary>
    internal async Task<bool> ReadPlanRegressionCostForBothAsync(AnalysisContext first, AnalysisContext second, CompareOverlap? overlap = null)
    {
        try
        {
            return await ReadPlanRegressionCostForBothCoreAsync(first, second, overlap);
        }
        finally
        {
            /* A read that ends before it has read the failures leaves each window to read its own. */
            overlap?.NoFailuresRead();
        }
    }

    /// <summary>
    /// #9994: the failures of both windows of a compare, read in one scan on a connection and a hold of the read lock of their own, at
    /// the same time as the cost read (as each window's own read would run beside it, but one read and one lock instead of two). The
    /// rows go to <paramref name="overlap"/> as soon as they are read, and it hands each window its own. A read that fails is reported
    /// and leaves each window to read its own. Returns the time the read took.
    /// </summary>
    private async Task<TimeSpan> ReadPlanRegressionFailuresBesideAsync(AnalysisContext first, AnalysisContext second, ArchiveReadPlan plan, CompareOverlap overlap)
    {
        var started = Stopwatch.GetTimestamp();
        try
        {
            BeforePlanRegressionFailuresPairHoldForTests?.Invoke();
            using var readLock = _duckDb.AcquireReadLock(first.CancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(first.CancellationToken);
            InPlanRegressionFailuresPairHoldForTests?.Invoke();
            var (firstRows, secondRows) = await ReadPlanRegressionFailuresForBothAsync(connection, first, second, plan);
            Interlocked.Increment(ref _planRegressionFailurePairReads);
            overlap.FailuresRead(firstRows, secondRows);
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, first.CancellationToken))
        {
            /* record: false logs the failure without marking the family unread: each window's own read still runs. */
            ReportCollectionFailure(ex, first, record: false);
            overlap.NoFailuresRead();
        }

        return Stopwatch.GetElapsedTime(started);
    }

    /// <summary>
    /// A test seam: runs inside the hold of the read lock of a compare's one read of both windows' failures, before its statement
    /// (#9994), so a test can keep that hold open while the cost read's hold is open too. Null in production.
    /// </summary>
    internal Action? InPlanRegressionFailuresPairHoldForTests { get; set; }

    /// <summary>
    /// A test seam: runs in a compare's one read of both windows' failures before it asks for the read lock (#9994), holding none, so
    /// a test can let the cost read end first. A read that holds the lock while it waits for a read that still needs it is a cycle
    /// as soon as a writer from another test class queues between them, and the lock is one for the whole process. Null in production.
    /// </summary>
    internal Action? BeforePlanRegressionFailuresPairHoldForTests { get; set; }

    private async Task<bool> ReadPlanRegressionCostForBothCoreAsync(AnalysisContext first, AnalysisContext second, CompareOverlap? overlap)
    {
        Task<TimeSpan>? failuresRead = null;
        try
        {
            var readStarted = Stopwatch.GetTimestamp();
            var firstScan = await ResolvePlanRegressionCostWindowAsync(first);
            var secondScan = await ResolvePlanRegressionCostWindowAsync(second);
            var firstKey = CostKeepKey(first, firstScan);
            var secondKey = CostKeepKey(second, secondScan);
            if (first.ServerId != second.ServerId || firstKey.Secondaries != secondKey.Secondaries || firstKey == secondKey) return false;

            var keep = CostKeep;
            if (keep.Holds(firstKey) || keep.Holds(secondKey)) return false;

            var both = new PlanRegressionCostWindow(
                firstScan.ScanStart < secondScan.ScanStart ? firstScan.ScanStart : secondScan.ScanStart,
                firstScan.ScanEnd > secondScan.ScanEnd ? firstScan.ScanEnd : secondScan.ScanEnd);
            var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", both.ScanStart, first.CancellationToken);

            /* The failures read starts on a thread of its own, before the cost read asks for the lock, and ends when its one statement does. */
            if (overlap is { } handOver)
            {
                failuresRead = Task.Run(() => ReadPlanRegressionFailuresBesideAsync(first, second, plan, handOver));
                /* A call that ends under a fired token does not wait for the read, which ends at its next cancellation point: this marks its
                   abandonment observed, so it is never an unobserved task exception. */
                _ = failuresRead.ContinueWith(
                    static read => read.Exception, CancellationToken.None, TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
            }

            Interlocked.Increment(ref _planRegressionCostStatementRuns);
            ComparePairReadInFlightForTests?.Invoke();
            var (rows, time) = await ReadPlanRegressionByDatabaseAsync(
                _duckDb, first, plan,
                (connection, databases, source) =>
                {
                    InPlanRegressionComparePairHoldForTests?.Invoke();
                    return ReadRankedPlanRegressionPairAsync(connection, first, plan, databases, both, firstScan, secondScan, source);
                },
                AfterPlanRegressionDatabaseReadForTests, null, PlanRegressionHoldTargetForTests ?? PlanRegressionComparePairHoldTarget, both,
                [new QueryStoreReducedSource.Window(firstScan.ScanStart, firstScan.ScanEnd), new QueryStoreReducedSource.Window(secondScan.ScanStart, secondScan.ScanEnd)],
                firstBatchInListHold: true);
            var firstRows = rows.Where(r => r.Window == 0).Select(r => r.Row).ToList();
            var secondRows = rows.Where(r => r.Window == 1).Select(r => r.Row).ToList();
            keep.Store(firstKey, firstRows, secondKey, secondRows);

            var failuresTime = failuresRead is null ? TimeSpan.Zero : await failuresRead.WaitAsync(first.CancellationToken);
            var total = Stopwatch.GetElapsedTime(readStarted);
            if (total > ReadLockWaitTally.SlowReadThreshold)
            {
                static long Ms(TimeSpan t) => (long)t.TotalMilliseconds;
                AppLogger.Info("DuckDbFactCollector",
                    string.Create(System.Globalization.CultureInfo.InvariantCulture,
                        $"Plan regression cost read for two windows took {Ms(total)} ms for {first.ServerName} (server {first.ServerId}): one scan, " +
                        $"{(overlap is null ? "" : "failures read for both windows " + Ms(failuresTime) + " ms, ")}statement {Ms(time.Statement)} ms{DescribeCheck(time)} for {firstRows.Count} and {secondRows.Count} rows (read lock wait {Ms(time.Wait)} ms), " +
                        $"longest single read lock hold {Ms(time.Held)} ms{DescribeFirstBatch(time.FirstBatch)}"));
            }

            return true;
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, first.CancellationToken))
        {
            /* record: false logs the failure without marking the family unread: each window's own read still runs. */
            ReportCollectionFailure(ex, first, record: false);
            return false;
        }
        finally
        {
            /* No read of this call outlives a call that is not abandoned, a failed cost read included: the failures read has let go of its
               hold when this returns. A fired token ends the wait at once, and the call ends with that abandonment whatever the cost read
               ended with: the read does not hold the call up, because its statement is interrupted by the same token (DuckDB.NET aborts a
               running statement when the token passed to it fires) and its lock wait gives way to it. That read reports every fault but
               the abandonment of the call's token, so what the wait throws is that abandonment and nothing else. */
            if (failuresRead is not null) await failuresRead.WaitAsync(first.CancellationToken);
        }
    }

    /// <summary>
    /// <paramref name="time"/> with the time of the step a compare's read makes before its first hold (#10263) added to the statement time
    /// the slow-read line gives, and kept apart as <see cref="PlanRegressionStatementTime.Check"/>: the step takes no read lock, so it is
    /// none of the hold's time.
    /// </summary>
    internal static PlanRegressionStatementTime AddCheck(PlanRegressionStatementTime time, TimeSpan check)
    {
        time.Check += check;
        time.Statement += check;
        return time;
    }

    /// <summary>
    /// The log line's account of the step a compare's read makes before its first hold (#10263): its time is part of the statement time the
    /// line gives, so the line says how much of that time it took. Empty when the read made no such step.
    /// </summary>
    internal static string DescribeCheck(PlanRegressionStatementTime time) =>
        time.Check > TimeSpan.Zero
            ? string.Create(System.Globalization.CultureInfo.InvariantCulture, $" (of which the partials check before the first hold {(long)time.Check.TotalMilliseconds} ms)")
            : "";

    /// <summary>
    /// The log line's account of how the first hold was priced (#9994), so a slow hold can be read without a replica: the rows the
    /// database list returned, the cost for each row the estimate used, the estimated hold and the first hold's actual time. Empty when
    /// the read priced no hold.
    /// </summary>
    internal static string DescribeFirstBatch(FirstBatchPricing? pricing)
    {
        if (pricing is not { } p) return "";
        static long Ms(TimeSpan t) => (long)t.TotalMilliseconds;
        return string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $", first hold priced from {p.ListedRows} listed rows at {PlanRegressionStatementRowMicroseconds:0.00} microseconds a row plus {Ms(PlanRegressionStatementFixedCost)} ms: " +
            $"estimated hold {Ms(p.EstimatedHold)} ms, actual hold {Ms(p.ActualHold)} ms");
    }

    /// <summary>
    /// #9888: the most candidates one cost read prices. The fact keeps <see cref="MaxPlanRegressionOffenders"/> (20) and the plan check
    /// fetches at most <see cref="MaxPlanInputFetches"/> (20) plans, so a candidate past the first 50 by lost CPU is never read. The
    /// rows past it are counted in the reply and the log line, as the plan check names the candidates its fetch budget did not reach.
    /// </summary>
    internal const int PlanRegressionCostCap = 50;

    /// <summary>A test seam: the cap, so a test can set it below the candidates it seeds. Null in production.</summary>
    internal int? PlanRegressionCostCapForTests { get; set; }

    private PlanRegressionCostKeep? _costKeep;

    /// <summary>
    /// The keep this collector reads and fills. A collector built on its own holds a private keep; <see cref="AnalysisService"/> sets the
    /// store's keep (<see cref="PlanRegressionCostKeep.For"/>) on the collector it builds, so the pass and every MCP call share one (#9957).
    /// </summary>
    internal PlanRegressionCostKeep CostKeep
    {
        /* A compare's cost read and its fact passes run on threads of their own (#9994), so a collector built on its own makes one keep, whoever asks first. */
        get => _costKeep ?? Interlocked.CompareExchange(ref _costKeep, new PlanRegressionCostKeep(), null) ?? _costKeep;
        set => _costKeep = value;
    }

    private int _planRegressionCostStatementRuns;

    /// <summary>A test seam: how many times the cost statement ran for this collector, a read answered from the keep not counted (#9888).</summary>
    internal int PlanRegressionCostStatementRunsForTests => Volatile.Read(ref _planRegressionCostStatementRuns);

    private int _planRegressionFailurePairReads;
    private int _planRegressionFailureOwnReads;

    /// <summary>A test seam: how many reads of both windows' failures in one scan this collector made (#9994).</summary>
    internal int PlanRegressionFailurePairReadsForTests => Volatile.Read(ref _planRegressionFailurePairReads);

    /// <summary>A test seam: how many reads of one window's own failures this collector made (#9994).</summary>
    internal int PlanRegressionFailureOwnReadsForTests => Volatile.Read(ref _planRegressionFailureOwnReads);

    /// <summary>The most rows the cost statement returns, and so the most a pass that reads its databases in turn keeps of all of them.</summary>
    internal const int PlanRegressionCandidateLimit = 100;

    /// <summary>The databases of the cost statement's window and the rows each holds there, counted over the whole source.</summary>
    private const string PlanRegressionDatabasesSql = @"
SELECT database_name, count(*)
FROM /*QSS*/v_query_store_stats
WHERE server_id = $1
AND   execution_type_desc = 'Regular'
AND   last_execution_time >= $2
AND   collection_time <= $3
AND   database_name IS NOT NULL
GROUP BY database_name
ORDER BY database_name";

    /// <summary>
    /// <see cref="PlanRegressionDatabasesSql"/> for a source that reads some derived files from their partials (#9994): the rows of a database
    /// are the rows of the raw path the cost statement reads (the same filter, over the source as <see cref="QueryStoreReducedSource.ApplyCost"/>
    /// builds it) and the plan aggregate rows of the partials, so a read the partials make cheap is priced at the rows it reads, not at every
    /// row of the files it takes from their partials.
    /// </summary>
    private const string PlanRegressionDatabasesPartialsSql = @"
SELECT database_name, sum(read_rows)::BIGINT
FROM
(
    SELECT database_name, count(*) AS read_rows
    FROM /*QSS*/v_query_store_stats
    WHERE server_id = $1
    AND   execution_type_desc = 'Regular'
    AND   last_execution_time >= $2
    AND   collection_time <= $3
    AND   database_name IS NOT NULL
    GROUP BY database_name
    UNION ALL
    SELECT database_name, count(*) AS read_rows
    FROM /*QSP*/partials AS p
    WHERE database_name IS NOT NULL
    GROUP BY database_name
)
GROUP BY database_name
ORDER BY database_name";

    /// <summary>
    /// The databases that hold Regular runs inside the cost statement's window, for the pass that reads them in turn (#9353). It is
    /// read under its own short hold of the store's read lock. With a <paramref name="source"/> that reads some derived files from their
    /// partials (#9994) the rows of a database are the rows the cost statement reads (<see cref="PlanRegressionDatabasesPartialsSql"/>).
    /// </summary>
    internal static async Task<List<PlanRegressionDatabase>> ReadPlanRegressionDatabasesAsync(
        DuckDBConnection connection, AnalysisContext context, ArchiveReadPlan plan, PlanRegressionCostWindow? window = null,
        QueryStoreReducedSource? source = null)
    {
        var scan = window ?? PlanRegressionCostWindow.Exact(context);
        var databases = new List<PlanRegressionDatabase>();
        var usePartials = source is { UsesPartials: true };
        using var cmd = connection.CreateCommand();
        cmd.CommandText = usePartials ? PlanRegressionDatabasesPartialsSql : PlanRegressionDatabasesSql;
        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = scan.ScanStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = scan.ScanEnd });
        if (source is not null) cmd.CommandText = usePartials ? source.ApplyCost(cmd, cmd.CommandText) : source.Apply(cmd, cmd.CommandText);
        cmd.CommandText = plan.Apply(cmd.CommandText);
        using var reader = await cmd.ExecuteProfiledReaderAsync("plan-regression-databases", context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            databases.Add(new PlanRegressionDatabase(reader.GetString(0), Convert.ToInt64(reader.GetValue(1))));
        }
        return databases;
    }
}
