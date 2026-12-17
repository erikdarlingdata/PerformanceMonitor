using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Runtime.CompilerServices;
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
    /// <see cref="PlanRegressionCostPairSql"/> with its first step, the queries with two plans, taken from the keys a compare's key pass
    /// read in the read's first hold (<see cref="PlanRegressionKeyPass"/>, #9994) instead of from an aggregate over the rows. The keys are
    /// written into the statement where its <c>/*KEYS*/</c> marker is, each batch its own databases' keys. Every later step is the
    /// statement's own, so a batch returns the rows <see cref="PlanRegressionCostPairSql"/> returns for those databases. Its three scan
    /// sites read one materialized step of the filtered store rows (#11484), so the store's relation is scanned once a statement.
    /// </summary>
    internal static readonly string PlanRegressionCostPairKeyedSql = BuildPlanRegressionCostSql(pair: true, overlapPass: true, keyed: true);

    /// <summary>A row's test for window 0 of <see cref="PlanRegressionCostPairSql"/>.</summary>
    private const string PairFirstWindowSql = "last_execution_time >= $4 AND collection_time <= $5";

    /// <summary>A row's test for window 1 of <see cref="PlanRegressionCostPairSql"/>.</summary>
    private const string PairSecondWindowSql = "last_execution_time >= $6 AND collection_time <= $7";

    /// <summary>
    /// The two-window test of a query with two plans, over its rows: two distinct non-NULL plan hashes in either window. The two-window
    /// statement's first step and the compare's key pass (<see cref="PlanRegressionKeyPass"/>) both apply it, so they keep the same queries.
    /// </summary>
    private const string PairTwoPlansSql =
        "min(query_plan_hash) FILTER (WHERE " + PairFirstWindowSql + ") <> max(query_plan_hash) FILTER (WHERE " + PairFirstWindowSql + @")
        OR min(query_plan_hash) FILTER (WHERE " + PairSecondWindowSql + ") <> max(query_plan_hash) FILTER (WHERE " + PairSecondWindowSql + ")";

    /// <summary>The marker <see cref="PlanRegressionCostPairKeyedSql"/> holds where the batch's two-plan keys go.</summary>
    private const string KeysMarker = "/*KEYS*/";

    /// <summary>
    /// The step of <see cref="PlanRegressionCostPairKeyedSql"/> after <c>multi_plan</c> (#11484): the store's rows of the scan, filtered
    /// once to the batch's two-plan queries, which the statement's three scan sites read in place of the store's relation. It holds no
    /// <c>v_</c> view name, so the archive plan's rewrite of view names leaves it alone.
    /// </summary>
    private const string KeyedRowsStep = "source_rows";

    /// <summary>
    /// Where the statement's <c>candidates</c> step ends and its <c>texts</c> step begins (#11672): the text of a compare's candidates can be
    /// read by id in a second statement over a temp table of the candidates (<see cref="SplitAtTexts"/>), and a marker found before any
    /// database name or file path is written into the text cannot be a part of one.
    /// </summary>
    private const string TextsMarker = "/*TEXTS*/";

    /// <summary>The relation the <c>texts</c> step reads, which the archive plan rewrites and a text read by id replaces.</summary>
    private const string TextsSource = "/*TEXTSRC*/v_query_store_stats";

    /// <summary>The <c>texts</c> step's filter on the candidates' ids, which a text read by id replaces with the ids as literals.</summary>
    private const string TextsIdFilter = "s.collection_id IN (SELECT text_collection_id FROM candidates)";

    /// <summary>The archive table <c>texts</c> reads.</summary>
    private const string TextsTable = "query_store_stats";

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
    /// <paramref name="keyed"/> (two-window statement only, #9994) reads the queries with two plans from the <c>/*KEYS*/</c> marker, the
    /// keys the compare's key pass read (<see cref="PlanRegressionKeyPass"/>), and leaves every later step as it is, except that its three
    /// scan sites read <see cref="KeyedRowsStep"/>, the store's rows filtered once (#11484).
    /// </para>
    /// </summary>
    private static string BuildPlanRegressionCostSql(bool pair, bool overlapPass = false, bool keyed = false)
    {
        string Pair(string text) => pair ? text : "";
        string Overlap(string text) => pair && overlapPass ? text : "";
        const string order = PerformanceMonitor.Analysis.PlanRegressionRanking.OrderBySql + ", c.database_name, c.query_id, c.query_hash NULLS LAST, c.replica_role";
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
        /* #11484: the keyed statement filters the store's rows once, in its source_rows step after multi_plan, and its three scan sites
           read that step. Every other form reads the store's relation at each site. */
        var scanSource = pair && keyed ? KeyedRowsStep : "/*QSS*/v_query_store_stats";
        var sourceRows = pair && keyed
            ? KeyedRowsStep + @" AS MATERIALIZED
(
    -- #11484: the rows the three scan sites (overlap_keys and the two branches of deduped) read, filtered once by what every site
    -- applies: the batch's two-plan queries (the join on multi_plan, which reads only the keys), the server, Regular rows, the scan's
    -- window, the secondary-replica scope and the batch's databases. Each site keeps its own WHERE and joins over this step, so it
    -- reads the rows it would read from the store's relation, and the relation (the hot table beside the archive files, or a reduced
    -- source) is scanned once a statement, not once a site. The columns are the ones the sites read: the interval's key, its execution
    -- type and the newest-row payload.
    SELECT " + string.Join(", ", QueryStoreIntervalNewestSql.KeyColumns.Concat(["execution_type_desc"]).Concat(QueryStoreIntervalNewestSql.PayloadColumns)) + @"
    FROM /*QSS*/v_query_store_stats AS q
    " + multiPlanJoin + @"
    " + intervalRows + @"
),
"
            : "";
        var multiPlan = pair && keyed
            ? @"
    -- #9994: the keys the compare's key pass read in the read's first hold, the queries this step keeps, one row each.
    SELECT database_name, query_id, replica_role
    FROM (" + KeysMarker + @") AS k(database_name, query_id, replica_role)"
            : @"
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
            ? PairTwoPlansSql
            : "min(query_plan_hash) <> max(query_plan_hash)");
        return @"
-- #9681: a query yields a regression row only when its rows hold two distinct non-NULL plan hashes, because `compared` needs
-- l.query_plan_hash <> b.query_plan_hash. So the per-interval dedup below, the largest share of the statement's CPU, only needs those
-- queries' rows. A query that passes here keeps all its rows, NULL-hash rows included, so every later step sees what it saw before.
-- min and max skip NULL, so they differ exactly when there are two non-NULL hashes.
WITH multi_plan AS
(" + multiPlan + @"
),
" + sourceRows + Overlap(@"overlap_keys AS
(
    -- #9994: the intervals the aggregate below must collapse, found from the key columns alone: those held by more than one row of
    -- the scan (a derived file, the hot table, the pending rows or a straddling raw file each hold their own row of an interval
    -- that spans them). Every other interval has one row.
    SELECT " + intervalKey + @"
    FROM " + scanSource + @" AS q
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
        -- #10262: the statement's hash, the compare key below.
        w.query_hash AS query_hash,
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
        FROM " + scanSource + @" AS q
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
        FROM " + scanSource + @" AS q
        " + multiPlanJoin + @"
        ANTI JOIN overlap_keys AS d
            ON  " + repeatedKey + @"
        " + intervalRows) + Pair(@"
        ) AS g
        CROSS JOIN (VALUES (0), (1)) AS v(win)
        WHERE CASE WHEN v.win = 0 THEN g.w ELSE g.w2 END IS NOT NULL") + @"
    )
),
plan_agg AS
(
    -- Execution-weighted per-exec cost per plan_id and plan hash, per replica. Keeping replica_role in the grain all
    -- the way down is what makes the wider dedup key an improvement rather than a blend: were it dropped
    -- here, both replicas' rows would survive the dedup and then be summed into one number, and primary
    -- and secondary workload would be indistinguishable in the output.
    -- The hash is in the grain too (#10260, as in Darling's reads): one plan_id can carry two hashes, because Query Store renumbers its ids
    -- from the start after a clear, a restore or a drop and recreate of a same-named database, so rows of two generations share a
    -- (database, query_id, plan_id), and a plan can change its content under its id (the plan fetch's hash_stale case). Each hash is then
    -- its own plan, costed on its own executions, where one cost over the plan_id would blend a cheap plan and an expensive one. plan_dedup
    -- sums the rows that share a hash. A NULL hash is a row of its own.
    -- #10262: the statement's query_hash separates the statements of a renumbered query_id, as in Darling's reads and Lite's drill-down.
    -- #11408: it is not in this grain: one plan key (database, query_id, plan_id, replica, plan hash) is one row, and its hash is the one its rows
    -- carry, NULL when they carry two or more or a NULL one (a statement whose hash moves). `moving` below reads those NULLs.
    SELECT
        database_name,
        query_id,
        CASE WHEN COUNT(query_hash) = COUNT(*) AND MIN(query_hash) = MAX(query_hash) THEN MIN(query_hash) END AS query_hash,
        plan_id,
        replica_role," + Pair(@"
        win,") + @"
        query_plan_hash,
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
    GROUP BY " + Pair("win, ") + @"database_name, query_id, plan_id, replica_role, query_plan_hash
),
moving AS
(
    -- #11408: the queries whose statement hash moves. A plan key belongs to one query in a Query Store generation, so a key whose rows carry two
    -- or more hashes, or a NULL one, is one statement under a moving hash, and the query is compared as one by (database, query_id, replica) alone.
    -- A renumbered query_id holds two statements that share no plan key, so each stays its own query (#10262). The plan hash is not NULL, as in plan_dedup.
    SELECT DISTINCT" + Pair(@"
        win AS mv_win,") + @"
        database_name AS mv_database_name,
        query_id AS mv_query_id,
        replica_role AS mv_replica_role
    FROM plan_agg
    WHERE query_hash IS NULL
    AND   query_plan_hash IS NOT NULL
),
plan_dedup AS
(
    -- Collapse plan_ids that share a query_plan_hash (a recompile can produce an
    -- identical plan under a new plan_id); keep only plans with enough executions.
    -- A moving query has a NULL hash on every row (#11408), so its plans form one query.
    SELECT
        hashed.database_name,
        hashed.query_id,
        CASE WHEN m.mv_query_id IS NULL THEN hashed.query_hash END AS query_hash,
        hashed.replica_role," + Pair(@"
        hashed.win,") + @"
        hashed.query_plan_hash,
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
        -- #10260: a plan_id that no other hash group of the query holds comes first (plan_hashes = 1), as in Darling's reads: the
        -- input check fetches the one plan stored under an id, which is the plan of one hash only. Then the newest (a NULL last_exec
        -- is the oldest) or the most executed, and ties break on plan_id (the struct orders by its later fields), as Darling's read
        -- does, so the pick is the same on every pass and in both products.
        arg_max(plan_id, (plan_hashes = 1, COALESCE(last_exec, '-infinity'), plan_id)) AS newest_plan_id,
        arg_max(plan_id, (plan_hashes = 1, execs, plan_id)) AS busiest_plan_id,
        -- #11246: the group's force target, as the drill-down's plan_pick gives it (one read for the fact and its drill-down): the newest plan_id (a NULL
        -- last_exec is the oldest, ties on plan_id) that no other hash group of the query and replica holds, NULL when every id of the group is
        -- shared, and whether any id of the group is. The drill-down names the best group's pair.
        arg_max(plan_id, (COALESCE(last_exec, '-infinity'), plan_id)) FILTER (WHERE plan_hashes = 1) AS force_plan_id,
        COALESCE(bool_or(plan_hashes > 1), FALSE) AS plan_id_shared,
        -- #5631: NULL when any plan_id of the group has none.
        CASE WHEN COUNT(rows_per_exec) < COUNT(*) THEN NULL
             ELSE SUM(rows_per_exec * execs) / NULLIF(SUM(execs), 0)
        END AS rows_per_exec
    FROM
    (
        -- A group with no hash is not a plan (#10260, as in Darling's reads): it takes no rank and makes no pair, and it does not make
        -- its plan_id shared. plan_hashes is the number of hash groups the plan_id appears in within its query and replica, over every
        -- statement of the query_id (#10262), as in Darling's reads: a stored plan is one per plan_id, and a renumbered id can stand for both.
        SELECT
            *,
            COUNT(*) OVER (PARTITION BY " + Pair("win, ") + @"database_name, query_id, replica_role, plan_id) AS plan_hashes
        FROM plan_agg
        WHERE query_plan_hash IS NOT NULL
    ) AS hashed
    LEFT JOIN moving AS m
      ON  m.mv_database_name = hashed.database_name
      AND m.mv_query_id = hashed.query_id
      AND m.mv_replica_role IS NOT DISTINCT FROM hashed.replica_role" + Pair(@"
      AND m.mv_win = hashed.win") + @"
    GROUP BY " + Pair("hashed.win, ") + @"hashed.database_name, hashed.query_id, CASE WHEN m.mv_query_id IS NULL THEN hashed.query_hash END, hashed.replica_role, hashed.query_plan_hash
    HAVING SUM(execs) >= 25
),
ranked AS
(
    -- Rank WITHIN a replica: a regression means this replica's current plan is worse than the best plan
    -- this replica has run, never a cross-replica comparison of two different workloads. And within a statement (#10262).
    -- A tie breaks on the hash, as the evidence read's does, so both apps pick the same plan from the same rows.
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY " + Pair("win, ") + @"database_name, query_id, query_hash, replica_role ORDER BY last_exec DESC, query_plan_hash DESC) AS recency,
        ROW_NUMBER() OVER (PARTITION BY " + Pair("win, ") + @"database_name, query_id, query_hash, replica_role ORDER BY cpu_per_exec ASC, query_plan_hash) AS cheapness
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
        l.query_id,
        l.query_hash," + Pair(@"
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
        l.text_collection_id,
        -- #10260: the two groups' hashes, with their plan_ids the key of the compiled-inputs check: one plan_id can stand for two plans.
        b.query_plan_hash AS best_plan_hash,
        -- #11246: the best group's force target and whether one of its plan_ids is shared, for the drill-down.
        b.force_plan_id AS best_force_plan_id,
        b.plan_id_shared AS best_plan_id_shared
    FROM ranked AS l
    JOIN ranked AS b
      ON  b.database_name = l.database_name
      AND b.query_id = l.query_id
      -- #10262: one statement's plans only, NULL-safe as replica_role is, so a NULL query_hash pairs with itself.
      AND b.query_hash IS NOT DISTINCT FROM l.query_hash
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
)" + TextsMarker + @",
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
    FROM " + TextsSource + @" AS s
    WHERE s.server_id = $1
    AND   " + TextsIdFilter + @"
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
    c.replica_role,
    -- #10260: appended, the two groups' plan hashes.
    c.latest_plan_hash,
    c.best_plan_hash,
    -- #10262: appended, the row's statement, which keys the input check's exclusion and the offender.
    c.query_hash,
    -- #11246: appended, the best plan's force target and whether it is shared, the drill-down's reply (before the pair statement's window).
    c.best_force_plan_id,
    c.best_plan_id_shared" + Pair(@",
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
-- databases one at a time (PlanRegressionRankKey) can put its rows in exactly this order. One row per (database, query, statement hash,
-- replica), a NULL query_hash last (#10262).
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
        cmd.CommandText = plan.Apply(cmd.CommandText, scan.ScanStart).Replace("/*DB*/", DatabaseFilter(databases), StringComparison.Ordinal);
        using var reader = await cmd.ExecuteProfiledReaderAsync(PlanRegressionCostReadName, context.CancellationToken);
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
            BestRows: reader.IsDBNull(14) ? null : Convert.ToDouble(reader.GetValue(14)),
            /* #10260: the two groups' hashes, the compiled-inputs check's key beside the plan ids. */
            LatestHash: reader.FieldCount > 17 && !reader.IsDBNull(17) ? reader.GetString(17) : null,
            BestHash: reader.FieldCount > 18 && !reader.IsDBNull(18) ? reader.GetString(18) : null,
            /* #10262: the row's statement. Column 19 is the statement hash in both statements (the two-window one appends its window after it). */
            QueryHash: reader.FieldCount > 19 && !reader.IsDBNull(19) ? reader.GetString(19) : null,
            /* #11246: what the drill-down's reply needs beyond the fact: the two plans' duration per execution (columns 2 and 6), the replica
               (column 16), and the best plan's force target (columns 20 and 21, before the two-window statement's window). */
            LatestDuration: reader.IsDBNull(2) ? null : Convert.ToDouble(reader.GetValue(2)),
            BestDuration: reader.IsDBNull(6) ? null : Convert.ToDouble(reader.GetValue(6)),
            ReplicaRole: reader.FieldCount > 16 && !reader.IsDBNull(16) ? reader.GetString(16) : null,
            BestForcePlanId: reader.FieldCount > 21 && !reader.IsDBNull(20) ? ToInt64(reader.GetValue(20)) : null,
            BestPlanShared: reader.FieldCount > 21 && !reader.IsDBNull(21) && Convert.ToBoolean(reader.GetValue(21)));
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
    /// (a test runs <see cref="PlanRegressionCostPairFullDedupeSql"/> beside it); null is <see cref="PlanRegressionCostPairSql"/>.
    /// <para>
    /// With <paramref name="keys"/> the statement is <see cref="PlanRegressionCostPairKeyedSql"/>, its queries with two plans the keys the
    /// key pass read for <paramref name="databases"/>, and null databases are the key pass's databases. A key pass with no database
    /// runs no statement.
    /// </para>
    /// <para>
    /// With <paramref name="textLookup"/> (#11672), and a plan that reads the hot table and a list of archive files for the statement,
    /// the statement runs in two steps on this connection. The first writes its <c>candidates</c> into a temp table of a name of its own
    /// (<see cref="TempCandidatesPrefix"/>), and the ids of their texts are read from it. The second is the statement's own <c>texts</c>
    /// step and final select over that table, with <c>texts</c> reading the hot table and the listed files whose Parquet footer range of
    /// <c>collection_id</c> can hold one of the ids (<see cref="ArchiveIdBounds"/>), and the ids written as literals. The rows are the
    /// statement's own: a row holding an id lies in a file whose range holds it, and the ordering, the window cut and the limit are
    /// the final select's. The temp table is dropped before the call returns, on every exit.
    /// </para>
    /// </summary>
    internal static async Task<List<WindowedPlanRegression>> ReadRankedPlanRegressionPairAsync(
        DuckDBConnection connection, AnalysisContext context, ArchiveReadPlan plan, IReadOnlyList<string>? databases,
        PlanRegressionCostWindow both, PlanRegressionCostWindow first, PlanRegressionCostWindow second,
        QueryStoreReducedSource? source = null, string? sql = null, PlanRegressionKeyPass? keys = null,
        PlanRegressionTextLookup? textLookup = null)
    {
        var rows = new List<WindowedPlanRegression>();
        string? keysSql = null;
        if (keys is not null)
        {
            databases ??= keys.Databases;
            if (databases.Count == 0) return rows;
            keysSql = keys.KeysSql(databases);
        }

        var filter = DatabaseFilter(databases);
        /* #9994: the keyed read adds the batch's keyed query ids beside its databases, so a scan drops every other query's rows before
           it decodes the rest of them. The semi join on the keys stays, so the rows are the same. */
        if (keys is not null && databases is not null) filter += keys.QueryIdFilter(databases);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql ?? (keys is null ? PlanRegressionCostPairSql : PlanRegressionCostPairKeyedSql);
        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = both.ScanStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = both.ScanEnd });
        cmd.Parameters.Add(new DuckDBParameter { Value = first.ScanStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = first.ScanEnd });
        cmd.Parameters.Add(new DuckDBParameter { Value = second.ScanStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = second.ScanEnd });
        /* #11672: the files the statement reads beside the hot table. The plan lists them for the whole read, and this hold's read lock
           keeps the archive view generation the plan was taken at, so the list is the one Apply writes into the statement. */
        if (textLookup is not null && plan.CutFilesFor(TextsTable, both.ScanStart) is { Count: > 0 } textFiles)
        {
            return await ReadPairTextsByIdAsync(connection, context, plan, cmd, both, source, filter, keysSql, textFiles, textLookup);
        }

        cmd.CommandText = SecondaryReplicaScope.Apply(cmd.CommandText, cmd, context, "PLAN_REGRESSION", "database_name", 8);
        if (source is not null) cmd.CommandText = source.Apply(cmd, cmd.CommandText);
        cmd.CommandText = WriteDatabasesAndKeys(plan.Apply(cmd.CommandText, both.ScanStart), filter, keysSql);
        using var reader = await cmd.ExecuteProfiledReaderAsync(PlanRegressionCostReadName, context.CancellationToken);
        await ReadWindowedRows(reader, rows, context.CancellationToken);
        return rows;
    }

    /// <summary>
    /// The profile name of the statement that does the cost read's work: the whole one-step statement, or the candidates step of the
    /// two-step form (#11672).
    /// </summary>
    internal const string PlanRegressionCostReadName = "plan-regression-cost";

    /// <summary>
    /// The profile name of the two-step form's <c>texts</c> tail. It does not start with <see cref="PlanRegressionCostReadName"/> and a
    /// hyphen, so a file search for the cost read's profiles never picks it up.
    /// </summary>
    internal const string PlanRegressionTextsReadName = "plan-regression-texts";

    private static async Task ReadWindowedRows(System.Data.Common.DbDataReader reader, List<WindowedPlanRegression> rows, CancellationToken cancellationToken)
    {
        var windowColumn = reader.FieldCount - 1;
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new WindowedPlanRegression(Convert.ToInt32(reader.GetValue(windowColumn)), ReadRankedRow(reader)));
        }
    }

    /// <summary>The start of the name of the temp table <see cref="ReadPairTextsByIdAsync"/> writes the candidates into, followed by a GUID, so no other read on the connection can name it.</summary>
    private const string TempCandidatesPrefix = "plan_regression_candidates_";

    /// <summary>
    /// The two-step form of <see cref="ReadRankedPlanRegressionPairAsync"/> (#11672): <paramref name="cmd"/> holds the statement and the
    /// seven parameters of its two windows. The first step's rewrites are those of the one statement's, applied to the text before the
    /// <c>texts</c> step, which holds none of the markers they write.
    /// </summary>
    private static async Task<List<WindowedPlanRegression>> ReadPairTextsByIdAsync(
        DuckDBConnection connection, AnalysisContext context, ArchiveReadPlan plan, DuckDBCommand cmd, PlanRegressionCostWindow both,
        QueryStoreReducedSource? source, string filter, string? keysSql, IReadOnlyList<ArchiveFileStamp> keptFiles, PlanRegressionTextLookup lookup)
    {
        var (head, tail) = SplitAtTexts(cmd.CommandText);
        head = SecondaryReplicaScope.Apply(head, cmd, context, "PLAN_REGRESSION", "database_name", 8);
        if (source is not null) head = source.Apply(cmd, head);
        head = WriteDatabasesAndKeys(plan.Apply(head, both.ScanStart), filter, keysSql);
        return await ReadCandidatesThenTextsAsync(connection, context, cmd, head, tail, keptFiles, lookup);
    }

    /// <summary>
    /// The two steps of the text read by id (#11672), on one connection that holds the store's read lock: <paramref name="head"/> (the statement
    /// through <c>candidates</c>) is written into a temp table by <paramref name="cmd"/>, the ids of the candidates' texts are read from it, and
    /// <paramref name="tail"/> (the <c>texts</c> step and the final select) runs over that table with <c>texts</c> reading the hot table and the
    /// <paramref name="keptFiles"/> whose footer range can hold an id. The keyed read and the read by day (#11484) both end here, so the
    /// final statement of each reads the same files for the same ids. The temp table is dropped before the call returns, on every exit.
    /// </summary>
    internal static async Task<List<WindowedPlanRegression>> ReadCandidatesThenTextsAsync(
        DuckDBConnection connection, AnalysisContext context, DuckDBCommand cmd, string head, string tail,
        IReadOnlyList<ArchiveFileStamp> keptFiles, PlanRegressionTextLookup lookup)
    {
        var token = context.CancellationToken;
        var candidates = TempCandidatesPrefix + Guid.NewGuid().ToString("N");
        try
        {
            cmd.CommandText = $"CREATE TEMP TABLE {candidates} AS\n{head}\nSELECT * FROM candidates";
            await cmd.ExecuteProfiledNonQueryAsync(PlanRegressionCostReadName, token);
            lookup.AfterCandidatesForTests?.Invoke(connection);

            var ids = new List<long>();
            using (var idsCmd = connection.CreateCommand())
            {
                idsCmd.CommandText = $"SELECT DISTINCT text_collection_id FROM {candidates} WHERE text_collection_id IS NOT NULL ORDER BY 1";
                using var idsReader = await idsCmd.ExecuteReaderAsync(token);
                while (await idsReader.ReadAsync(token))
                {
                    ids.Add(Convert.ToInt64(idsReader.GetValue(0), System.Globalization.CultureInfo.InvariantCulture));
                }
            }

            var files = ArchiveIdBounds.FilesHoldingAny(keptFiles, ids);
            lookup.Note(ids.Count, files.Count, keptFiles.Count);
            /* No id: the filter is false and the step reads no file. The ids are numbers the store holds, written in the invariant culture. */
            var idFilter = ids.Count == 0
                ? "false"
                : "s.collection_id IN (" + string.Join(", ", ids.Select(id => id.ToString(System.Globalization.CultureInfo.InvariantCulture))) + ")";
            var texts = ReplaceOnce(ReplaceOnce(tail, TextsIdFilter, idFilter), TextsSource, DuckDbInitializer.HotWithArchiveFilesSql(TextsTable, files));

            using var tailCmd = connection.CreateCommand();
            tailCmd.CommandText = $"WITH candidates AS (SELECT * FROM {candidates}){texts}";
            tailCmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            var rows = new List<WindowedPlanRegression>();
            using var reader = await tailCmd.ExecuteProfiledReaderAsync(PlanRegressionTextsReadName, token);
            await ReadWindowedRows(reader, rows, token);
            return rows;
        }
        finally
        {
            await PlanRegressionTextLookup.DropTempTableAsync(connection, candidates, token);
        }
    }

    /// <summary>
    /// The cost statement as the text before its <c>texts</c> step (through <c>candidates</c>) and the text from there on, which opens with
    /// the comma that joins the two. The cut is of the code-owned cost statement at its marker, not of a collected query's text.
    /// </summary>
    internal static (string Head, string Tail) SplitAtTexts(string costText)
    {
        var at = costText.IndexOf(TextsMarker, StringComparison.Ordinal);
        if (at < 0 || costText.IndexOf(TextsMarker, at + TextsMarker.Length, StringComparison.Ordinal) >= 0)
        {
            throw new InvalidOperationException("The cost statement does not hold its texts marker exactly once");
        }

        return (costText[..at], costText[(at + TextsMarker.Length)..]);
    }

    private static string ReplaceOnce(string text, string find, string with)
    {
        var at = text.IndexOf(find, StringComparison.Ordinal);
        if (at < 0 || text.IndexOf(find, at + find.Length, StringComparison.Ordinal) >= 0)
        {
            throw new InvalidOperationException("The cost statement's texts step does not hold " + find + " exactly once");
        }

        return string.Concat(text.AsSpan(0, at), with, text.AsSpan(at + find.Length));
    }

    /// <summary>A cost statement row with the two things its order needs besides the candidate's own fields.</summary>
    internal readonly record struct RankedPlanRegression(PlanRegressionCandidate Candidate, double LostCpu, string? ReplicaRole)
    {
        internal PlanRegressionRankKey Key => new(LostCpu, Candidate.RegressionFactor, Candidate.DatabaseName, Candidate.QueryId, Candidate.QueryHash, ReplicaRole);
    }

    /// <summary>
    /// What the plan regression statements order by (#9353): the CPU the regression lost, the factor, then (database, query, statement
    /// hash, replica), which is unique to a row (#10262: a query_id renumbered after a Query Store clear holds two statements). A pass
    /// that reads its databases in turn puts their rows through <see cref="InRankOrder"/>, and the result is the one statement's order,
    /// ties included. NULL sorts last in the statement, as -infinity and a NULL hash or replica do here.
    /// </summary>
    internal readonly record struct PlanRegressionRankKey(double LostCpu, double Factor, string Database, long QueryId, string? QueryHash, string? ReplicaRole);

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

    /// <summary>The two markers of <see cref="PlanRegressionCostPairKeyedSql"/> written after every other rewrite, matched in one pass.</summary>
    private static readonly System.Text.RegularExpressions.Regex s_dbOrKeysMarker =
        new(@"/\*(?:DB|KEYS)\*/", System.Text.RegularExpressions.RegexOptions.CultureInvariant);

    /// <summary>
    /// <paramref name="sql"/> with its <c>/*DB*/</c> markers replaced by <paramref name="filter"/> and, when <paramref name="keysSql"/> is
    /// set, its <c>/*KEYS*/</c> marker by the keys. The keys are collected text as the names are, so both go in in one pass over the text:
    /// a database name that holds a marker is never read as one.
    /// </summary>
    private static string WriteDatabasesAndKeys(string sql, string filter, string? keysSql)
    {
        if (keysSql is null) return sql.Replace("/*DB*/", filter, StringComparison.Ordinal);
        return s_dbOrKeysMarker.Replace(sql, m => m.Value == KeysMarker ? keysSql : filter);
    }

    /// <summary>A query of the key pass with two plans in a window: the key the two-window statement's first step keeps.</summary>
    internal readonly record struct PlanRegressionKey(long QueryId, string? ReplicaRole);

    /// <summary>
    /// The queries with two plans in a compare's two windows, read once for the whole read (#9994), in its first hold, in place of the
    /// database list. A regression row needs a query whose rows hold two distinct non-NULL plan hashes in its window, and the two-window
    /// statement's first step keeps those queries (<see cref="PairTwoPlansSql"/>). That step groups every row of the batch's databases,
    /// so a read in batches ran it once a hold. The key pass runs it once, over every database, under the first hold's source, and keeps
    /// the keys in memory for this read only. Every hold's statement then reads its databases' keys from the text
    /// (<see cref="PlanRegressionCostPairKeyedSql"/>), and a later hold reads no key again. Every comparison of the statement stays inside
    /// one query of one database and replica, so a batch's keys are the keys its own first step keeps, and its rows are the same.
    /// <para>
    /// The pass lists only the databases that hold a key, each with every Regular row it holds in the window, the measure the list
    /// prices a hold by. A database with no key cannot return a row, so it takes no hold, and a read whose databases hold none runs no
    /// statement. A key with a NULL query_id matches no row of the statement's join, so it is not kept.
    /// </para>
    /// </summary>
    internal sealed class PlanRegressionKeyPass
    {
        private readonly PlanRegressionCostWindow _first;
        private readonly PlanRegressionCostWindow _second;
        private readonly Dictionary<string, List<PlanRegressionKey>> _keys = new(StringComparer.Ordinal);
        private List<string> _databases = [];

        /// <summary>A key pass of the windows <paramref name="first"/> (window 0) and <paramref name="second"/> (window 1).</summary>
        internal PlanRegressionKeyPass(PlanRegressionCostWindow first, PlanRegressionCostWindow second)
        {
            _first = first;
            _second = second;
        }

        /// <summary>The databases the pass found a key in, by name.</summary>
        internal IReadOnlyList<string> Databases => _databases;

        /// <summary>How many times the pass ran its statement: once a read.</summary>
        internal int Reads { get; private set; }

        /// <summary>
        /// Runs the pass on the caller's open connection, under the first hold's lock and <paramref name="source"/>, over
        /// <paramref name="both"/>, and returns the databases that hold a key with their rows. $1 is the server, $2 and $3 the scan of
        /// both windows, $4 to $7 the two windows as the statement has them, and the secondary-replica databases follow from $8.
        /// </summary>
        internal async Task<List<PlanRegressionDatabase>> ReadAsync(
            DuckDBConnection connection, AnalysisContext context, ArchiveReadPlan plan, PlanRegressionCostWindow both, QueryStoreReducedSource? source)
        {
            Reads++;
            _keys.Clear();
            var databases = new List<PlanRegressionDatabase>();
            using var cmd = connection.CreateCommand();
            cmd.CommandText = @"
WITH query_keys AS
(
    SELECT
        database_name,
        query_id,
        replica_role,
        count(*) AS row_count,
        coalesce(" + PairTwoPlansSql + @", false) AND query_id IS NOT NULL AS two_plans
    FROM /*QSS*/v_query_store_stats
    WHERE server_id = $1
    AND   execution_type_desc = 'Regular'
    AND   last_execution_time >= $2
    AND   collection_time <= $3
    AND   database_name IS NOT NULL
    /*SEC*/
    GROUP BY database_name, query_id, replica_role
)
SELECT 0 AS kind, database_name, query_id, replica_role, NULL::BIGINT AS row_count
FROM query_keys
WHERE two_plans
UNION ALL
SELECT 1, database_name, NULL, NULL, sum(row_count)::BIGINT
FROM query_keys
GROUP BY database_name
HAVING bool_or(two_plans)";
            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = both.ScanStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = both.ScanEnd });
            cmd.Parameters.Add(new DuckDBParameter { Value = _first.ScanStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = _first.ScanEnd });
            cmd.Parameters.Add(new DuckDBParameter { Value = _second.ScanStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = _second.ScanEnd });
            cmd.CommandText = SecondaryReplicaScope.Apply(cmd.CommandText, cmd, context, "PLAN_REGRESSION", "database_name", 8);
            if (source is not null) cmd.CommandText = source.Apply(cmd, cmd.CommandText);
            cmd.CommandText = plan.Apply(cmd.CommandText, both.ScanStart).Replace("/*DB*/", "", StringComparison.Ordinal);
            using var reader = await cmd.ExecuteProfiledReaderAsync("plan-regression-keys", context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                var name = reader.GetString(1);
                if (Convert.ToInt32(reader.GetValue(0)) == 1)
                {
                    databases.Add(new PlanRegressionDatabase(name, Convert.ToInt64(reader.GetValue(4))));
                    continue;
                }

                if (!_keys.TryGetValue(name, out var keys)) _keys[name] = keys = [];
                keys.Add(new PlanRegressionKey(ToInt64(reader.GetValue(2)), reader.IsDBNull(3) ? null : reader.GetString(3)));
            }

            databases.Sort((a, b) => StringComparer.Ordinal.Compare(a.Name, b.Name));
            _databases = databases.ConvertAll(d => d.Name);
            /* #11484: a database's keys are in key order (query id, then replica role with NULL first), so a piece of a database that a
               hold cuts is a run of this order and every key is in exactly one piece. */
            foreach (var keys in _keys.Values) keys.Sort(CompareKeys);
            _selected = null;
            return databases;
        }

        /// <summary>The order a database's keys are read in: query id, then replica role, NULL first and the rest ordinal.</summary>
        private static int CompareKeys(PlanRegressionKey a, PlanRegressionKey b)
        {
            var byQuery = a.QueryId.CompareTo(b.QueryId);
            if (byQuery != 0) return byQuery;
            if (a.ReplicaRole is null || b.ReplicaRole is null) return (a.ReplicaRole is null ? 0 : 1) - (b.ReplicaRole is null ? 0 : 1);
            return StringComparer.Ordinal.Compare(a.ReplicaRole, b.ReplicaRole);
        }

        private Dictionary<string, (int FirstKey, int KeyCount)>? _selected;

        /// <summary>How many keys the pass kept for <paramref name="database"/>.</summary>
        internal int KeyCount(string database) => _keys.TryGetValue(database, out var keys) ? keys.Count : 0;

        /// <summary>
        /// Limits the next statement to the keys of the pieces a hold cuts (#11484): each piece names a database, the number of its first
        /// key in key order and how many keys it takes. <see cref="KeysSql"/> and <see cref="QueryIdFilter"/> then give those keys for
        /// those databases and every key of any other. Null reads every key of every database again.
        /// </summary>
        internal void SelectKeys(IEnumerable<(string Database, int FirstKey, int KeyCount)>? pieces) =>
            _selected = pieces?.ToDictionary(p => p.Database, p => (p.FirstKey, p.KeyCount), StringComparer.Ordinal);

        private IEnumerable<PlanRegressionKey> KeysToRead(string database, List<PlanRegressionKey> keys) =>
            _selected is not null && _selected.TryGetValue(database, out var piece) ? keys.Skip(piece.FirstKey).Take(piece.KeyCount) : keys;

        /// <summary><c>AND query_id IN (...)</c> over the distinct query ids of <paramref name="databases"/>' keys, or nothing when they hold none.</summary>
        internal string QueryIdFilter(IReadOnlyList<string> databases)
        {
            var ids = new SortedSet<long>();
            foreach (var database in databases)
            {
                if (_keys.TryGetValue(database, out var keys)) foreach (var key in KeysToRead(database, keys)) ids.Add(key.QueryId);
            }

            return ids.Count == 0 ? "" : "AND query_id IN (" + string.Join(", ", ids.Select(i => i.ToString(System.Globalization.CultureInfo.InvariantCulture))) + ")";
        }

        /// <summary>
        /// The keys of <paramref name="databases"/> as the rows of a query, for the statement's <c>/*KEYS*/</c> marker: a VALUES list,
        /// each name a string constant (<see cref="SqlStringConstant"/>), or a query of no row when they hold none.
        /// </summary>
        internal string KeysSql(IReadOnlyList<string> databases)
        {
            var rows = new List<string>();
            foreach (var database in databases)
            {
                if (!_keys.TryGetValue(database, out var keys)) continue;
                var name = SqlStringConstant(database);
                foreach (var key in KeysToRead(database, keys))
                {
                    var role = key.ReplicaRole is null ? "NULL::VARCHAR" : SqlStringConstant(key.ReplicaRole) + "::VARCHAR";
                    rows.Add(string.Create(System.Globalization.CultureInfo.InvariantCulture, $"({name}::VARCHAR, {key.QueryId}::BIGINT, {role})"));
                }
            }

            return rows.Count == 0
                ? "SELECT NULL::VARCHAR, NULL::BIGINT, NULL::VARCHAR WHERE false"
                : "VALUES " + string.Join(", ", rows);
        }
    }

    /// <summary>
    /// The longest hold of the store's read lock one batch of databases aims for (#9353): a fifth of the 5 s the housekeeping writers wait.
    /// </summary>
    internal static readonly TimeSpan PlanRegressionHoldTarget = TimeSpan.FromSeconds(1);

    /// <summary>
    /// The longest hold of the store's read lock one batch of databases aims for in a compare's two-window read (#9994). Longer than
    /// <see cref="PlanRegressionHoldTarget"/>, because each batch is a statement of its own and the compare's first call waits for all of
    /// them. 1.3 s, so that a first hold priced at its one-hold limit, <see cref="PlanRegressionOneHoldTolerance"/> times the target
    /// (1.95 s), ends inside the 4 s a budgeted writer's park tail can follow even when its rows cost twice their price. The tail
    /// is 1.25 times the longest recent read hold, and a hold counts toward it only up to 0.8 of the writer's budget (#9196), 4 s of the
    /// 5 s the housekeeping writers wait (<see cref="PlanRegressionOneHoldCeiling"/>); a hold past that is outwaited only by a writer that
    /// arrives while it runs. Twice the price is the slowest lab regime (one DuckDB thread, the lab process sharing its core with a busy
    /// loop) with every derived file removed and the failures read beside the statement. A read priced past the limit splits, its first
    /// hold sized for this target, and what is left after a hold goes in one final hold only while that hold, at the rate the hold before
    /// it measured on this host (#10330, <see cref="RemainderCeilingEstimate"/>), is estimated inside the writers' configured park tail
    /// (<see cref="RemainderCeiling"/>), so no hold it takes whole is estimated past the time a writer that is still polling has left.
    /// </summary>
    internal static readonly TimeSpan PlanRegressionComparePairHoldTarget = TimeSpan.FromMilliseconds(1300);

    /// <summary>
    /// The most a hold of a compare's split read is ever let be estimated to take when it reads every database left (#10330): the point
    /// past which a budgeted writer's park tail stops following a read hold (#9196), <see cref="DuckDbInitializer.MaxAdaptiveTailShare"/>
    /// of the housekeeping writers' <see cref="LocalDataService.DefaultWriteLockBudget"/>, 4 s of 5 s. It is the cap only: the ceiling a
    /// final hold is set against is the configured tail, 1 s in the product (<see cref="RemainderCeiling"/>).
    /// </summary>
    internal static TimeSpan PlanRegressionOneHoldCeiling => LocalDataService.DefaultWriteLockBudget * DuckDbInitializer.MaxAdaptiveTailShare;

    /// <summary>
    /// A hold's floor and time per row on this host, fitted over the holds a one-window cost read or a compare's keyed read has taken so far (#11174, #11345): least squares
    /// of each hold's time on its rows, the first hold's database list left out of its time. The slope is never below a tenth of the cheapest hold's time per row, so holds
    /// that read about the same rows still price a row, and the floor lies within zero and the shortest hold. Null until two holds that
    /// read different row counts are known.
    /// </summary>
    internal readonly record struct PlanRegressionHoldFit(double FixedMicros, double MicrosPerRow)
    {
        internal static PlanRegressionHoldFit? From(IReadOnlyList<(long Rows, TimeSpan Held)> holds)
        {
            if (holds.Count < 2) return null;
            var meanRows = holds.Average(h => (double)h.Rows);
            var meanMicros = holds.Average(h => h.Held.TotalMicroseconds);
            var sxx = holds.Sum(h => (h.Rows - meanRows) * (h.Rows - meanRows));
            if (!(sxx > 0)) return null;
            var sxy = holds.Sum(h => (h.Rows - meanRows) * (h.Held.TotalMicroseconds - meanMicros));
            var slope = Math.Max(sxy / sxx, 0.1 * holds.Min(h => h.Held.TotalMicroseconds / Math.Max(1, h.Rows)));
            var fixedMicros = Math.Clamp(meanMicros - slope * meanRows, 0, holds.Min(h => h.Held.TotalMicroseconds));
            return new PlanRegressionHoldFit(fixedMicros, slope);
        }

        /* A fit is kept boxed and replaced whole, so a reader sees one read's fit, never half of two. Each is kept for one server and one
           kind of read (#11345): what a row costs depends on the server's rows and on the statement that reads them, so a fit sizes only
           the read that measured it, on the server it measured. */
        private static readonly ConditionalWeakTable<DuckDbInitializer, System.Collections.Concurrent.ConcurrentDictionary<(int ServerId, PlanRegressionFitRead Read), object>> s_learned = new();

        /// <summary>The fit the server's last <paramref name="read"/> measured, or null.</summary>
        internal static PlanRegressionHoldFit? Learned(DuckDbInitializer store, int serverId, PlanRegressionFitRead read) =>
            s_learned.TryGetValue(store, out var fits) && fits.TryGetValue((serverId, read), out var fit)
                ? (PlanRegressionHoldFit?)(PlanRegressionHoldFit)fit
                : null;

        internal static void Learn(DuckDbInitializer store, int serverId, PlanRegressionFitRead read, PlanRegressionHoldFit fit) =>
            s_learned.GetValue(store, static _ => new())[(serverId, read)] = fit;

        /// <summary>
        /// The server forgets its fit of <paramref name="read"/> (#11174), as a store just opened has none. A read that learns nothing
        /// and ran its first hold past the estimate the fit gave it does this, so the server's next such read sizes as one with no fit
        /// does, splits, and learns the host's fit as it is now.
        /// </summary>
        internal static void Forget(DuckDbInitializer store, int serverId, PlanRegressionFitRead read)
        {
            if (s_learned.TryGetValue(store, out var fits)) fits.TryRemove((serverId, read), out _);
        }
    }

    /// <summary>The read a <see cref="PlanRegressionHoldFit"/> was measured over and sizes (#11345).</summary>
    internal enum PlanRegressionFitRead
    {
        /// <summary>The one-window cost read (#11174).</summary>
        OneWindowCost,

        /// <summary>The compare's keyed read of both windows (#9994).</summary>
        Compare,
    }

    /// <summary>
    /// The longest one final hold of a compare's split read is let be estimated to take (#10330): the configured park tail of a
    /// housekeeping writer (<see cref="LocalDataService.DefaultWriteLockBudget"/>, <see cref="DuckDbInitializer.ConfiguredWriteLockParkTail"/>),
    /// 1 s in the product, never past <see cref="PlanRegressionOneHoldCeiling"/>. A writer that is still polling when a hold ends woke last
    /// no later than its park point, so it has at least the tail it read then left, and that tail is never less than the configured one,
    /// which no read hold moves. A final hold estimated inside the configured tail therefore ends inside the budget of every writer that
    /// arrived before it. The adaptive tail is not the bound: it rises with the hold just taken and with other readers' holds, while a
    /// writer that arrived before that rise has only what is left of its budget.
    /// </summary>
    internal static TimeSpan RemainderCeiling(DuckDbInitializer duckDb)
    {
        var tail = duckDb.ConfiguredWriteLockParkTail(LocalDataService.DefaultWriteLockBudget);
        return tail < PlanRegressionOneHoldCeiling ? tail : PlanRegressionOneHoldCeiling;
    }

    /// <summary>
    /// How many times the rate a hold measured the rows left after it are priced at when they are set against
    /// <see cref="RemainderCeiling"/> (#10330): 1.5, the share past its target a hold that nearly fits is let run
    /// (<see cref="PlanRegressionOneHoldTolerance"/>), so a final hold whose rows cost half as much again as the hold before it still
    /// ends inside the park tail.
    /// </summary>
    internal const double PlanRegressionRemainderRateMargin = 1.5;

    /// <summary>
    /// How far past the slowest time per row an earlier hold of a compare's keyed read measured a later hold's must be for the read to
    /// price every hold after it at the slowest rate inside the target, with no lift past it (#11484): 1.2, so a hold whose rows cost the
    /// same, with a few hundred milliseconds of setup the hold does not report in its time per row, is not a rise, and a hold whose rows
    /// cost 2 to 3 times the first hold's is.
    /// </summary>
    internal const double PlanRegressionRateRiseMargin = 1.2;

    /// <summary>
    /// How many times its target a single hold of a compare's read must run for the line that names its price and its rate
    /// (<see cref="DescribeHoldFarPastTarget"/>, #11484): 3.
    /// </summary>
    internal const double PlanRegressionFarPastTargetFactor = 3.0;

    /// <summary>
    /// How many times the key pass's time per row a keyed statement spends on a row (#9994): 2.5, the statement's two reads of a row
    /// (its window pair) and its join. It sizes the first statement hold of a keyed read from the key pass that ran before it.
    /// </summary>
    internal const double PlanRegressionStatementReadsPerKeyPassRow = 2.5;

    /// <summary>
    /// How many times the setup a keyed read's first hold measured the first statement hold is set against the ceiling with (#9994): a
    /// quarter more, the share the setup of a hold after it can run over.
    /// </summary>
    internal const double PlanRegressionFirstHoldSetupMargin = 1.25;

    /// <summary>
    /// The least share of a hold's time per row, less the setup it measured (#9994), that its statement's time per row is taken at
    /// (#10330): a quarter. The fixed cost
    /// of a hold is a constant, measured on one host and rounded, so a hold that took little more than it says almost nothing of a row's
    /// time: on a host whose fixed cost is lower, the hold less the constant leaves a rate near zero, which would size the next hold, and
    /// estimate the rest, as if rows cost nothing. The floor makes the rate err high there. It binds only when the fixed cost is more than
    /// three quarters of the hold, so a hold at the target, whose rows take 1,050 of its 1,300 ms on the derived path and 350 on the raw
    /// archive's, is priced at its statement's own rate, and the raw archive's later holds keep their size rather than shrink hold by hold.
    /// </summary>
    internal const double PlanRegressionStatementRateFloorShare = 0.25;

    /// <summary>
    /// A hold's time per row past <paramref name="holdFixedCost"/> (#10330), in microseconds: its time less the fixed cost over its
    /// <paramref name="rowsRead"/> rows, never below <see cref="PlanRegressionStatementRateFloorShare"/> of the time per row of the hold
    /// less <paramref name="setup"/>, what the hold was measured to spend before its statement (#9994, none when it is not known). The
    /// floor stands in for a fixed cost that is a constant, so a setup the hold measured stays out of it as it stays out of the rate:
    /// a hold that is mostly its setup and a cheap statement is priced at the statement's rate, not at a quarter of the setup a row. A
    /// hold that took no longer than its fixed cost says nothing of a row's time, so its whole time is the rate's.
    /// </summary>
    internal static double StatementMicrosPerRow(long rowsRead, TimeSpan held, TimeSpan holdFixedCost, TimeSpan setup = default)
    {
        var whole = Math.Max(0, held.TotalMicroseconds) / rowsRead;
        var statement = (held.TotalMicroseconds - Math.Max(0, holdFixedCost.TotalMicroseconds)) / rowsRead;
        var floor = Math.Max(0, held.TotalMicroseconds - Math.Max(0, setup.TotalMicroseconds)) / rowsRead * PlanRegressionStatementRateFloorShare;
        return statement > 0 ? Math.Max(statement, floor) : whole;
    }

    /// <summary>
    /// How long one final hold over the <paramref name="remainderRows"/> rows a compare's split read has left is estimated to take
    /// (#10330), from the hold before it, which read <paramref name="rowsRead"/> rows in <paramref name="held"/>: the path's fixed cost a
    /// hold and every row left at that hold's own time per row (<see cref="StatementMicrosPerRow"/>) times
    /// <see cref="PlanRegressionRemainderRateMargin"/>. A source whose fixed cost is known only to lie between
    /// <paramref name="lowestHoldFixedCost"/> and <paramref name="holdFixedCost"/> takes the longer of the two ends' estimates. A hold that
    /// read no row says nothing at all: its estimate is past any ceiling.
    /// </summary>
    internal static TimeSpan RemainderCeilingEstimate(long remainderRows, long rowsRead, TimeSpan held, TimeSpan holdFixedCost, TimeSpan lowestHoldFixedCost) =>
        RemainderEstimate(remainderRows, rowsRead, held, holdFixedCost, lowestHoldFixedCost).Estimate;

    /// <summary>
    /// <see cref="RemainderCeilingEstimate"/> with the figures it was made from: the fixed cost of the end whose estimate it is, and
    /// that end's time per row before the margin, so the log line reproduces the estimate.
    /// </summary>
    internal static (TimeSpan Estimate, TimeSpan FixedCost, double MicrosPerRow) RemainderEstimate(
        long remainderRows, long rowsRead, TimeSpan held, TimeSpan holdFixedCost, TimeSpan lowestHoldFixedCost, TimeSpan setup = default)
    {
        if (rowsRead <= 0) return (TimeSpan.MaxValue / 2, holdFixedCost, 0);

        static (double Micros, double MicrosPerRow) At(long remainderRows, long rowsRead, TimeSpan held, TimeSpan fixedCost, TimeSpan setup)
        {
            var microsPerRow = StatementMicrosPerRow(rowsRead, held, fixedCost, setup);
            return (Math.Max(0, fixedCost.TotalMicroseconds) + Math.Max(0, remainderRows) * microsPerRow * PlanRegressionRemainderRateMargin, microsPerRow);
        }

        var high = At(remainderRows, rowsRead, held, holdFixedCost, setup);
        var low = At(remainderRows, rowsRead, held, lowestHoldFixedCost, setup);
        var (micros, rate, cost) = high.Micros >= low.Micros ? (high.Micros, high.MicrosPerRow, holdFixedCost) : (low.Micros, low.MicrosPerRow, lowestHoldFixedCost);
        var estimate = micros >= TimeSpan.MaxValue.TotalMicroseconds / 2 ? TimeSpan.MaxValue / 2 : TimeSpan.FromMicroseconds(micros);
        return (estimate, cost, rate);
    }

    /// <summary>
    /// Whether the rows a compare's split read has left go in one final hold (#10330): that hold's <paramref name="estimate"/>
    /// (<see cref="RemainderCeilingEstimate"/>) is at most <paramref name="ceiling"/>, the writers' configured park tail
    /// (<see cref="RemainderCeiling"/>). A hold estimated at the tail itself is one a parked writer can outwait.
    /// </summary>
    internal static bool RemainderTakesOneHold(TimeSpan estimate, TimeSpan ceiling) => estimate <= ceiling;

    /// <summary>
    /// The log line for the rows a compare's split read has left after a hold (#10330): whether they take one final hold, split, or are one
    /// database, which no hold splits, decided by the rate the hold measured, with the figures that reproduce the estimate: the hold's
    /// rows and time, the fixed cost and time per row the estimate used (<see cref="RemainderEstimate"/>), the margin, the rows and
    /// databases left, the estimate and the writers' configured park tail (<see cref="RemainderCeiling"/>). The hold's time is the time
    /// the estimate was made from: a keyed read's first hold less its key pass (#10673), and the line then names the key pass
    /// (<paramref name="keyPassLeftOut"/>) it left out, so it is not read as the whole hold the hold lines beside it log (#10689).
    /// </summary>
    internal static string DescribeRemainder(
        string serverName, int serverId, int hold, long rowsRead, TimeSpan held, TimeSpan fixedCost, double microsPerRow,
        long remainderRows, int databasesLeft, TimeSpan estimate, TimeSpan ceiling, TimeSpan keyPassLeftOut = default)
    {
        static long Ms(TimeSpan t) => (long)t.TotalMilliseconds;
        var folds = RemainderTakesOneHold(estimate, ceiling);
        var verdict = folds ? "reads the rest in one hold" : databasesLeft == 1 ? "reads the one database left alone, as no hold splits a database," : "splits the rest";
        /* The note prints whole milliseconds, as the rest of the line does, so a key pass under 1 ms, which would read "of 0 ms", is
           left out of it. */
        var leftOut = Ms(keyPassLeftOut) >= 1
            ? string.Create(System.Globalization.CultureInfo.InvariantCulture, $" (the hold less its key pass of {Ms(keyPassLeftOut)} ms)")
            : "";
        return string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $"Plan regression cost read for {serverName} (server {serverId}) {verdict} after hold {hold}, decided by the measured rate: {microsPerRow:0.000} us a row over {rowsRead} rows in {Ms(held)} ms{leftOut} at {Ms(fixedCost)} ms a hold, times the margin of {PlanRegressionRemainderRateMargin:0.0#}, {remainderRows} rows left in {databasesLeft} {(databasesLeft == 1 ? "database" : "databases")} estimated {Ms(estimate)} ms, {(folds ? "inside" : "past")} the writers' configured park tail of {Ms(ceiling)} ms");
    }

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
    /// How many rows the next hold of a compare's split read may read (#10330), from the statement's own time per row: the last hold's
    /// time less the per-hold fixed cost of the path in use (<paramref name="holdFixedCost"/>, <see cref="HoldFixedCost"/>) over the rows
    /// it read, never below <see cref="PlanRegressionStatementRateFloorShare"/> of the whole hold's (<see cref="StatementMicrosPerRow"/>),
    /// into what <paramref name="target"/> leaves after that fixed cost. Never below <paramref name="floorRows"/>, the next
    /// database's rows, so a hold is never sized below one database. A last hold that took no longer than its fixed cost says nothing of
    /// a row's time, so the next is sized from the whole hold (<see cref="NextBatchRows(long, TimeSpan, TimeSpan)"/>), with the same floor.
    /// </summary>
    internal static long NextBatchRows(long rowsRead, TimeSpan held, TimeSpan target, TimeSpan holdFixedCost, long floorRows, TimeSpan setup = default)
    {
        var floor = Math.Max(0, floorRows);
        var statement = held - holdFixedCost;
        if (statement <= TimeSpan.Zero || rowsRead <= 0) return Math.Max(NextBatchRows(rowsRead, held, target), floor);
        var microsPerRow = StatementMicrosPerRow(rowsRead, held, holdFixedCost, setup);
        var rows = Math.Max(0, (target - holdFixedCost).TotalMicroseconds) / microsPerRow;
        if (rows >= long.MaxValue) return long.MaxValue;
        return Math.Max((long)rows, floor);
    }

    /// <summary>
    /// The same sizing when the hold's fixed cost is known only to lie between <paramref name="lowestHoldFixedCost"/> and
    /// <paramref name="holdFixedCost"/> (#10330): a source that reads some archive files whole and others through their derived files.
    /// The rows a fixed cost sizes rise with it when the last hold ended inside the target and fall with it when the hold ran past, so
    /// the fewer of the two ends' rows is never more than the hold's true fixed cost would size.
    /// </summary>
    internal static long NextBatchRows(
        long rowsRead, TimeSpan held, TimeSpan target, TimeSpan holdFixedCost, TimeSpan lowestHoldFixedCost, long floorRows, TimeSpan setup = default) =>
        Math.Min(
            NextBatchRows(rowsRead, held, target, holdFixedCost, floorRows, setup),
            NextBatchRows(rowsRead, held, target, lowestHoldFixedCost, floorRows, setup));

    /// <summary>
    /// The fixed cost of one hold of a compare's split read on the derived path (#10330): the source build, the database list, the
    /// `texts` step and the plan, whatever rows the hold reads. The #10330 probe on Windows build box 2 (2026-12-03, dev cf05ffeac,
    /// 6,062,585 listed rows over 40 databases, n 5) measured about 247 ms a hold plus 0.28 microseconds a row on the derived shape. 250 ms,
    /// the statement's own fixed cost (<see cref="PlanRegressionStatementFixedCost"/>), errs long, as the statement's row price does.
    /// </summary>
    internal static readonly TimeSpan PlanRegressionDerivedHoldFixedCost = TimeSpan.FromMilliseconds(250);

    /// <summary>
    /// The fixed cost of one hold of a compare's split read whose source reads archive files whole, with no derived file in their place
    /// (<see cref="QueryStoreReducedSource.ReadsRawArchiveFiles"/>, #10330): every hold decodes those files again. The #10330 probe on
    /// Windows build box 2 (2026-12-03, dev cf05ffeac, 6,062,585 listed rows over 40 databases, n 5) measured about 927 ms a hold plus
    /// 0.08 microseconds a row with every derived file removed. 950 ms errs long, as the statement's row price does.
    /// </summary>
    internal static readonly TimeSpan PlanRegressionRawArchiveHoldFixedCost = TimeSpan.FromMilliseconds(950);

    /// <summary>The per-hold fixed cost of the path a source reads (#10330): the raw archive's, or the derived path's for any other.</summary>
    internal static TimeSpan HoldFixedCost(QueryStoreReducedSource? source) =>
        s_holdFixedCost.Value ?? (source is { ReadsRawArchiveFiles: true } ? PlanRegressionRawArchiveHoldFixedCost : PlanRegressionDerivedHoldFixedCost);

    /// <summary>
    /// The least per-hold fixed cost a hold over <paramref name="source"/> carries (#10330): the raw archive's for a source that reads
    /// every archive file whole (<see cref="QueryStoreReducedSource.ReadsOnlyRawArchiveFiles"/>), else the derived path's. A source that
    /// reads some archive files whole and others through their derived files is priced at the raw archive's (<see cref="HoldFixedCost"/>),
    /// so the fixed cost of its holds lies between the two.
    /// </summary>
    internal static TimeSpan LowestHoldFixedCost(QueryStoreReducedSource? source) =>
        s_holdFixedCost.Value ?? (source is { ReadsOnlyRawArchiveFiles: true } ? PlanRegressionRawArchiveHoldFixedCost : PlanRegressionDerivedHoldFixedCost);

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

    /// <summary>
    /// What one key of a compare's keyed read is priced at in the cost statement, in microseconds (#11829): 150, measured on the
    /// statement over a synthetic store with the rows held fixed and the keys varied, where 50 keys over 400,000 rows took 124 ms and
    /// 7,000 keys took 1,239 ms. A key is a query with two plans: the statement joins the keys, ranks each one's plans and returns
    /// candidates, so a hold that reads many keys costs far more than its rows say. The same synthetic store with the keys held fixed
    /// and the rows varied rose by under a third as the rows grew eightfold, so the key count, not the row count, is the larger term.
    /// It is added to the row price (<see cref="PlanRegressionStatementRowMicroseconds"/>), which is not changed.
    /// </summary>
    internal const double PlanRegressionStatementKeyMicroseconds = 150.0;

    /// <summary>
    /// The rows a statement over <paramref name="rows"/> source rows and <paramref name="keys"/> keys is priced as, at the row price
    /// (#11829): its rows and, for every key, the rows that cost as much as the key does (<see cref="PlanRegressionStatementKeyMicroseconds"/>).
    /// A first batch's budget (<see cref="FirstBatchRows"/>) is counted in these rows, so a database with many keys takes more of it.
    /// </summary>
    internal static long StatementPricedRows(long rows, long keys) =>
        Math.Max(0, rows) + (long)Math.Ceiling(Math.Max(0, keys) * PlanRegressionStatementKeyMicroseconds / PlanRegressionStatementRowMicroseconds);

    /// <summary>
    /// The time the cost statement is estimated to take over <paramref name="rows"/> source rows and <paramref name="keys"/> keys: the
    /// fixed cost, a cost for every row and a cost for every key (#11829), times <paramref name="priceFactor"/>
    /// (<see cref="PlanRegressionHoldPrice"/>: 1 or more, so the estimate is never below the row price's). A read with no key has none.
    /// </summary>
    internal static TimeSpan EstimatedStatement(long rows, double priceFactor = 1.0, long keys = 0)
    {
        var micros = (PlanRegressionStatementFixedCost.TotalMicroseconds + Math.Max(0, rows) * PlanRegressionStatementRowMicroseconds
            + Math.Max(0, keys) * PlanRegressionStatementKeyMicroseconds) * Math.Max(1.0, priceFactor);
        return micros >= TimeSpan.MaxValue.TotalMicroseconds / 2 ? TimeSpan.MaxValue / 2 : TimeSpan.FromMicroseconds(micros);
    }

    /// <summary>
    /// Whether a read of <paramref name="rows"/> source rows, started after the hold had run for <paramref name="heldSoFar"/>, is
    /// expected to end within <see cref="PlanRegressionOneHoldTolerance"/> times <paramref name="target"/>: every database goes into
    /// the first hold, as one statement. The estimate is scaled by <paramref name="priceFactor"/>.
    /// </summary>
    internal static bool FitsOneHold(long rows, TimeSpan heldSoFar, TimeSpan target, double priceFactor = 1.0, long keys = 0) =>
        heldSoFar + EstimatedStatement(rows, priceFactor, keys) <= target * PlanRegressionOneHoldTolerance;

    /// <summary>
    /// How many rows the first batch may read when it runs under the hold that listed the databases (#9994). Every listed row when the
    /// whole read <see cref="FitsOneHold"/>. Otherwise the rows whose statement, scaled by <paramref name="priceFactor"/>, is expected
    /// to end inside <paramref name="target"/>, counted from the start of the hold. Zero when even the fixed cost does not fit. The
    /// batch takes the databases that fit these rows and skips the rest, or the smallest database alone when none fits
    /// (<see cref="TakeBatch"/>). A compare's keyed read passes <paramref name="listedKeys"/>, the keys of every listed database
    /// (#11829): the read is priced with them, and the rows returned are priced rows (<see cref="StatementPricedRows"/>), which a
    /// database counts as its rows and its keys' share.
    /// </summary>
    internal static long FirstBatchRows(long listedRows, TimeSpan heldSoFar, TimeSpan target, double priceFactor = 1.0, long listedKeys = 0)
    {
        if (FitsOneHold(listedRows, heldSoFar, target, priceFactor, listedKeys)) return long.MaxValue;
        var room = (target - heldSoFar).TotalMicroseconds / Math.Max(1.0, priceFactor) - PlanRegressionStatementFixedCost.TotalMicroseconds;
        if (!(room > 0)) return 0;
        var rows = room / PlanRegressionStatementRowMicroseconds;
        return rows >= long.MaxValue ? long.MaxValue : (long)rows;
    }

    private static readonly AsyncLocal<Func<long, double>?> s_rowPrice = new();

    /// <summary>
    /// A test seam, per async flow: what one row costs, in microseconds, from the rows the key pass listed, when a keyed read's later
    /// hold is sized at the row price (<see cref="PricedHoldRows"/>), in place of <see cref="PlanRegressionStatementRowMicroseconds"/>. A
    /// test whose hold times stand for a store larger than its own scales the price the same way, without timing anything. Null for
    /// the row price, as in production.
    /// </summary>
    internal static void SetRowPriceForTests(Func<long, double>? microsPerRow) => s_rowPrice.Value = microsPerRow;

    /// <summary>
    /// How many rows a later hold of a compare's keyed read takes at the row price (#9994): the rows whose statement, the path's fixed
    /// cost a hold (<paramref name="holdFixedCost"/>) and <see cref="PlanRegressionStatementRowMicroseconds"/> a row, scaled by
    /// <paramref name="priceFactor"/> (<see cref="PlanRegressionHoldPrice"/>), is priced inside <paramref name="target"/>: 840,000 for the
    /// compare's 1.3 s target on the derived path at factor 1. Zero when even the fixed cost does not fit. The row price was measured
    /// on the statement that groups every row for its two-plan queries, which the keyed statement does not, so it errs long here. A
    /// later hold takes the more rows of this and of what the rate the hold before it measured allows
    /// (<see cref="NextBatchRows(long, TimeSpan, TimeSpan, TimeSpan, TimeSpan, long, TimeSpan)"/>): on a host whose fixed cost a hold is past the
    /// constant, the rate alone sizes a hold of one database, and a read of a few million rows then pays that fixed cost once for each
    /// database. The rows this lifts a hold to are never more than that rate fits inside the one-hold ceiling
    /// (<see cref="CeilingHoldRows(long, TimeSpan, TimeSpan)"/>), and one hold's rate never lifts a hold that far alone (#10689): the
    /// second hold is lifted no further than the first hold's rate fits inside <see cref="PlanRegressionOneSampleHoldCeiling"/>, and
    /// each hold after it takes no more than the ceiling at the slower of the last two holds' rates fits, its measured rate's rows and a
    /// folded rest included. The rest is still set against the writers' configured park tail at the rate the hold measured
    /// (<see cref="RemainderCeilingEstimate"/>), and a database is never split.
    /// </summary>
    internal static long PricedHoldRows(TimeSpan target, TimeSpan holdFixedCost, double priceFactor, long listedRows = 0)
    {
        var rowMicros = s_rowPrice.Value?.Invoke(listedRows) ?? PlanRegressionStatementRowMicroseconds;
        var room = target.TotalMicroseconds / Math.Max(1.0, priceFactor) - Math.Max(0, holdFixedCost.TotalMicroseconds);
        if (!(room > 0) || !(rowMicros > 0)) return 0;
        var rows = room / rowMicros;
        return rows >= long.MaxValue ? long.MaxValue : (long)rows;
    }

    /// <summary>
    /// How many rows a later hold of a compare's keyed read may take at the rate the hold before it measured (#9994): the rows that rate
    /// (<see cref="StatementMicrosPerRow"/>, over <paramref name="rowsRead"/> rows in <paramref name="held"/>) fits inside
    /// <see cref="PlanRegressionOneHoldCeiling"/> less <paramref name="holdFixedCost"/>. It bounds the row price's lift
    /// (<see cref="PricedHoldRows"/>), so a host whose rows cost more than the price takes no hold its own rate puts past the ceiling.
    /// None when the hold read no row, and every row when its time says nothing of a row's.
    /// </summary>
    internal static long CeilingHoldRows(long rowsRead, TimeSpan held, TimeSpan holdFixedCost) =>
        CeilingHoldRows(rowsRead, held, holdFixedCost, PlanRegressionOneHoldCeiling);

    /// <summary>
    /// The same rows against <paramref name="ceiling"/> in place of <see cref="PlanRegressionOneHoldCeiling"/>: the rows the rate a hold
    /// measured fits inside <paramref name="ceiling"/> less <paramref name="holdFixedCost"/>, the rate's floor taken from the hold less
    /// <paramref name="setup"/> (<see cref="StatementMicrosPerRow"/>).
    /// </summary>
    internal static long CeilingHoldRows(long rowsRead, TimeSpan held, TimeSpan holdFixedCost, TimeSpan ceiling, TimeSpan setup = default)
    {
        if (rowsRead <= 0) return 0;
        var microsPerRow = StatementMicrosPerRow(rowsRead, held, holdFixedCost, setup);
        if (!(microsPerRow > 0)) return long.MaxValue;
        var rows = Math.Max(0, (ceiling - holdFixedCost).TotalMicroseconds) / microsPerRow;
        return rows >= long.MaxValue ? long.MaxValue : (long)rows;
    }

    /// <summary>
    /// The most the row price may lift the second hold of a compare's keyed read to (#10689), the hold sized from the first hold's
    /// rate alone: <see cref="PlanRegressionOneHoldTolerance"/> times <paramref name="target"/>, 1.95 s at the compare's 1.3 s target,
    /// never past <see cref="PlanRegressionOneHoldCeiling"/>. The first hold's databases are one sample of the read's rows, and a cheap
    /// one says little of the next databases' rows, so this hold is let run past its target no further than a first hold that nearly
    /// fits is. A hold sized at this limit ends inside the 4 s ceiling even when its rows cost twice the first hold's, as a first hold
    /// at its limit does when its rows cost twice their price (<see cref="PlanRegressionComparePairHoldTarget"/>).
    /// </summary>
    internal static TimeSpan PlanRegressionOneSampleHoldCeiling(TimeSpan target)
    {
        var limit = target * PlanRegressionOneHoldTolerance;
        return limit < PlanRegressionOneHoldCeiling ? limit : PlanRegressionOneHoldCeiling;
    }

    /// <summary>
    /// Whether what is left of a read after its first hold goes in one final hold (#9994): its rows are within
    /// <see cref="PlanRegressionOneHoldTolerance"/> times what <paramref name="budget"/> says one target can read. Without it a
    /// remainder a little over the budget is a hold for each database, and every one of them decodes the window's columns again.
    /// </summary>
    internal static bool RemainderFitsOneHold(long remainderRows, long budget) =>
        budget >= long.MaxValue || remainderRows <= budget * PlanRegressionOneHoldTolerance;

    /// <summary>
    /// Whether no database of <paramref name="pending"/> (largest first) fits <paramref name="budget"/> alone: the smallest holds more
    /// rows than the budget allows. A batch is then one database whose hold is priced past its target.
    /// </summary>
    internal static bool NoDatabaseFits(List<PlanRegressionDatabase> pending, long budget) => pending.Count > 0 && pending[^1].Rows > budget;

    /// <summary>
    /// Takes the next batch off <paramref name="pending"/> (largest database first): databases while their rows fit
    /// <paramref name="budget"/>, and always at least one. With <paramref name="foldRemainder"/> every database that is left when they
    /// all <see cref="RemainderFitsOneHold"/>, so what is left of a read that split is one final hold. With
    /// <paramref name="onlyWhatFits"/>, the compare's priced first batch (<see cref="FirstBatchRows"/>), the batch takes, largest first,
    /// every database whose rows still fit the budget and skips each one that does not, so a database larger than the budget is left
    /// for the holds after it. When none fits (<see cref="NoDatabaseFits"/>), the batch is the smallest database alone: a database is
    /// never split, so it is the least the hold can read, where the largest would hold the lock for as long as its rows take.
    /// <paramref name="foldBudget"/>, when set, is what the remainder is set against in place of <paramref name="budget"/>: a compare's
    /// later hold is never sized below the next database (#10330), and that floor raises the batch's budget, never the remainder's. A
    /// compare's remainder estimated inside the writers' configured park tail (<see cref="RemainderCeilingEstimate"/>, <see cref="RemainderCeiling"/>)
    /// has a fold budget of every row, so it is one final hold, and any other a fold budget of none, so it is never folded in past the tail.
    /// From a keyed read's third hold on, a remainder past the ceiling at the slower of the last two holds' rates has a fold budget of
    /// none however it is estimated (#10689).
    /// </summary>
    internal static (List<string> Databases, long Rows) TakeBatch(
        List<PlanRegressionDatabase> pending, long budget, bool foldRemainder, bool onlyWhatFits = false, long? foldBudget = null)
    {
        if (onlyWhatFits)
        {
            if (NoDatabaseFits(pending, budget))
            {
                var smallest = pending[^1];
                pending.RemoveAt(pending.Count - 1);
                return ([smallest.Name], smallest.Rows);
            }

            var fits = new List<string>();
            long fitRows = 0;
            for (var i = 0; i < pending.Count;)
            {
                if (pending[i].Rows <= budget - fitRows)
                {
                    fits.Add(pending[i].Name);
                    fitRows += pending[i].Rows;
                    pending.RemoveAt(i);
                }
                else
                {
                    i++;
                }
            }

            return (fits, fitRows);
        }

        var batch = new List<string>();
        long batchRows = 0;
        var everything = foldRemainder && RemainderFitsOneHold(pending.Sum(d => d.Rows), foldBudget ?? budget);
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
    /// A price scaled by <paramref name="priceFactor"/> above 1 (<see cref="PlanRegressionHoldPrice"/>) says so at the end of the line.
    /// </summary>
    internal static string DescribeHoldPastTarget(
        string serverName, int serverId, int hold, long rows, TimeSpan estimated, TimeSpan actual, TimeSpan target, double priceFactor = 1.0)
    {
        static long Ms(TimeSpan t) => (long)t.TotalMilliseconds;
        var scaled = priceFactor > 1.0 ? string.Create(System.Globalization.CultureInfo.InvariantCulture, $", price factor {priceFactor:0.00}") : "";
        return string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $"Plan regression cost read hold {hold} for {serverName} (server {serverId}) ran past its target of {Ms(target)} ms: {rows} source rows, estimated {Ms(estimated)} ms, actual {Ms(actual)} ms{scaled}");
    }

    /// <summary>
    /// The log line for a single hold of the two-window read that ran past <see cref="PlanRegressionFarPastTargetFactor"/> times its
    /// target (#11484): its number, the time it was priced at (the fixed cost and the rows at the rate it was sized with, and that
    /// rate), the time it took and the time per row it measured, so the field can see that the slicing is off. A hold that was sized
    /// from no rate (the first) names the price of its rows alone.
    /// </summary>
    internal static string DescribeHoldFarPastTarget(
        string serverName, int serverId, int hold, long rows, TimeSpan priced, double pricedMicrosPerRow, TimeSpan actual, double actualMicrosPerRow, TimeSpan target)
    {
        static long Ms(TimeSpan t) => (long)t.TotalMilliseconds;
        return string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $"Plan regression cost read hold {hold} for {serverName} (server {serverId}) ran past {PlanRegressionFarPastTargetFactor:0}" +
            $" times its target of {Ms(target)} ms: priced {Ms(priced)} ms at {pricedMicrosPerRow:0.000} us a row, actual {Ms(actual)} ms" +
            $" at {actualMicrosPerRow:0.000} us a row over {rows} source rows");
    }

    private static readonly AsyncLocal<List<string>?> s_holdLines = new();
    private static readonly AsyncLocal<List<bool>?> s_holdLinesUnderReadLock = new();

    /// <summary>A test seam, per async flow: collects the lines <see cref="DescribeHoldPastTarget"/> wrote on this flow from here on.</summary>
    internal static List<string> CaptureHoldLinesForTests()
    {
        var lines = new List<string>();
        s_holdLines.Value = lines;
        return lines;
    }

    /// <summary>
    /// The same capture, and for each line written whether the writing thread held the store's read lock at that moment, in
    /// <paramref name="underReadLock"/>: a line is written with no read lock held.
    /// </summary>
    internal static List<string> CaptureHoldLinesForTests(List<bool> underReadLock)
    {
        s_holdLinesUnderReadLock.Value = underReadLock;
        return CaptureHoldLinesForTests();
    }

    private static readonly AsyncLocal<TimeSpan?> s_firstHeldBefore = new();

    /// <summary>
    /// A test seam, per async flow: the time a compare read's first hold counts as already spent when its statement starts, in place of
    /// the time it has spent, so a test can say how much of the target a read's first hold has left without timing anything. Null
    /// for the time the hold has spent, as in production.
    /// </summary>
    internal static void SetFirstHoldSpentForTests(TimeSpan? spent) => s_firstHeldBefore.Value = spent;

    private static readonly AsyncLocal<TimeSpan?> s_holdActual = new();

    /// <summary>
    /// A test seam, per async flow: the time every hold of a compare read counts as having run when it is reported to the store's price
    /// and to the overrun log, in place of the time it ran, so a test can say that a hold ended past its target, and with
    /// <see cref="SetFirstHoldSpentForTests"/> how long its statement took, without timing anything. Null for the time the hold ran, as in
    /// production.
    /// </summary>
    internal static void SetHoldActualForTests(TimeSpan? actual) => s_holdActual.Value = actual;

    private static readonly AsyncLocal<TimeSpan?> s_holdFixedCost = new();

    /// <summary>
    /// A test seam, per async flow: the per-hold fixed cost a compare's read sizes its later holds from and sets its remainder against
    /// the park tail with (<see cref="HoldFixedCost"/>, <see cref="LowestHoldFixedCost"/>), in place of the path's, so a test can say what
    /// a hold costs without timing anything. Null for the path's, as in production.
    /// </summary>
    internal static void SetHoldFixedCostForTests(TimeSpan? holdFixedCost) => s_holdFixedCost.Value = holdFixedCost;

    private static readonly AsyncLocal<Func<long, long, TimeSpan>?> s_holdTime = new();

    /// <summary>
    /// A test seam, per async flow: the time each hold of a compare read counts as having run, from the rows it read and the rows the
    /// list returned, in place of the time it ran and of <see cref="SetHoldActualForTests"/>, when it is reported to the store's price
    /// and to the overrun log and when the next hold and the remainder are sized from it. A test says what a row costs a host without
    /// timing anything. Null for the time the hold ran, as in production.
    /// </summary>
    internal static void SetHoldTimeForTests(Func<long, long, TimeSpan>? holdTime) => s_holdTime.Value = holdTime;

    private static readonly AsyncLocal<TimeSpan?> s_keyPassTime = new();

    /// <summary>
    /// A test seam, per async flow: the time a keyed read's key pass counts as having taken inside its first hold (#10673), in place
    /// of the time it took, so a test can say how much of the first hold was the key pass without timing anything. A hold time given
    /// through <see cref="SetHoldTimeForTests"/> stands for the whole hold, so with it and no key pass time the key pass counts as none.
    /// Null for the time the key pass took, as in production.
    /// </summary>
    internal static void SetKeyPassTimeForTests(TimeSpan? keyPassTime) => s_keyPassTime.Value = keyPassTime;

    private static readonly AsyncLocal<TimeSpan?> s_listTime = new();

    /// <summary>
    /// A test seam, per async flow: the time a one-window cost read's list of databases counts as having taken inside its first hold
    /// (#11174), in place of the time it took, so a test can say how much of the first hold was the list without timing anything. A
    /// hold time given through <see cref="SetHoldTimeForTests"/> stands for the whole hold, so with it and no list time the list counts
    /// as none. Null for the time the list took, as in production.
    /// </summary>
    internal static void SetListTimeForTests(TimeSpan? listTime) => s_listTime.Value = listTime;

    private static readonly AsyncLocal<TimeSpan?> s_firstHoldSetup = new();

    /// <summary>
    /// A test seam, per async flow: what a keyed read's first hold counts as having spent before its statement less its key pass, the
    /// connection and the source build (#9994), in place of the time it spent, so a test can give the first hold a slow setup without
    /// timing anything. A hold time given through <see cref="SetHoldTimeForTests"/> stands for the whole hold, so with it and no setup
    /// time the setup counts as none. Null for the time the hold spent, as in production.
    /// </summary>
    internal static void SetFirstHoldSetupForTests(TimeSpan? setup) => s_firstHoldSetup.Value = setup;

    private static readonly AsyncLocal<TimeSpan?> s_laterHoldSetup = new();

    /// <summary>
    /// A test seam, per async flow: what each hold of a keyed read after the first counts as having spent before its statement, the
    /// connection and the source build (#9994), in place of the time it spent. A hold time given through
    /// <see cref="SetHoldTimeForTests"/> stands for the whole hold, so with it and no setup time the setup counts as none. Null for
    /// the time the hold spent, as in production.
    /// </summary>
    internal static void SetLaterHoldSetupForTests(TimeSpan? setup) => s_laterHoldSetup.Value = setup;

    private static readonly AsyncLocal<List<(TimeSpan KeyPass, TimeSpan Setup, TimeSpan Held)>?> s_firstHoldTimes = new();

    /// <summary>
    /// A test seam, per async flow: from here on, each keyed read's first hold adds its key pass time, its setup time and its whole
    /// time, as the hold after it is sized from them (#9994), to the list returned.
    /// </summary>
    internal static List<(TimeSpan KeyPass, TimeSpan Setup, TimeSpan Held)> CaptureFirstHoldTimesForTests()
    {
        var times = new List<(TimeSpan KeyPass, TimeSpan Setup, TimeSpan Held)>();
        s_firstHoldTimes.Value = times;
        return times;
    }

    /// <summary>Stops <see cref="CaptureFirstHoldTimesForTests"/> on this async flow.</summary>
    internal static void StopFirstHoldTimesForTests() => s_firstHoldTimes.Value = null;

    private static readonly AsyncLocal<TimeSpan?> s_remainderCeiling = new();

    /// <summary>
    /// A test seam, per async flow: what a compare's split read sets the one final hold over its remainder against, in place of
    /// <see cref="RemainderCeiling"/>. Zero, so no remainder is estimated inside it, and the read splits a hold a database
    /// at a zero target, as a test of the batches needs. Null for the park tail, as in production.
    /// </summary>
    internal static void SetRemainderCeilingForTests(TimeSpan? ceiling) => s_remainderCeiling.Value = ceiling;

    internal static IOrderedEnumerable<T> InRankOrder<T>(IEnumerable<T> rows, Func<T, PlanRegressionRankKey> key) =>
        rows.OrderByDescending(r => key(r).LostCpu)
            .ThenByDescending(r => key(r).Factor)
            .ThenBy(r => key(r).Database, StringComparer.Ordinal)
            .ThenBy(r => key(r).QueryId)
            .ThenBy(r => key(r).QueryHash is null ? 1 : 0)
            .ThenBy(r => key(r).QueryHash, StringComparer.Ordinal)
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
    /// (<see cref="FitsOneHold"/>). A read that does not fit splits: its first hold takes, largest first, every database whose rows
    /// still fit <see cref="FirstBatchRows"/> and skips each one that does not, or the smallest database alone when none fits. What is
    /// left after a hold goes in one final hold when that hold, at the time per row the hold before it measured on this host, is
    /// estimated inside the writers' configured park tail (<see cref="RemainderCeilingEstimate"/>, <see cref="RemainderCeiling"/>,
    /// #10330): each hold carries the fixed cost of the path in use (<see cref="HoldFixedCost"/>). Otherwise it goes in batches, each
    /// under a hold of its own with a source of its own, sized from the statement's own time per row in the hold before it, the hold's
    /// time less its fixed cost (<see cref="NextBatchRows(long, TimeSpan, TimeSpan, TimeSpan, TimeSpan, long, TimeSpan)"/>), and never below the
    /// next database. The first hold's remainder, and any later one that goes in one final hold, logs the rule that decided with its
    /// figures (<see cref="DescribeRemainder"/>). A hold that runs past the target logs its estimate and its actual time
    /// (<see cref="DescribeHoldPastTarget"/>).
    /// </para>
    /// <para>
    /// With <paramref name="keyPass"/> (#9994, a compare's read) the first hold runs the key pass in place of the list
    /// (<see cref="PlanRegressionKeyPass"/>): it lists only the databases that hold a query with two plans, so a database with none
    /// takes no hold, and the statements read their queries from its keys. A read of more than one database ends that first hold with
    /// the key pass, which holds the lock alone (#11484), and the holds after it are sized by <see cref="PlanRegressionKeyedHoldSizer"/>.
    /// The second hold takes the databases whose rows fit the first batch's price (<see cref="FirstBatchRows"/>) and, when the server
    /// holds a fit of its own compare read (<see cref="PlanRegressionHoldFit.Learned"/>, <see cref="PlanRegressionFitRead.Compare"/>,
    /// #11345), no more than that fit says fit the one-hold ceiling. Each hold after it takes whole databases, largest first, while
    /// their price at the two-part fit of the holds so far fits the hold's room, its target less the path's fixed cost a hold, and
    /// otherwise the head database's keys in key order (a piece). The room is never lifted, a piece takes at least a sixth of its
    /// database's keys (a twelfth for its first piece, priced against two thirds of the room), and a key is read in exactly one hold.
    /// The caps stay: a hold of more than one database takes no more rows than the ceiling at the rate of the holds before it fits
    /// (<see cref="CeilingHoldRows(long, TimeSpan, TimeSpan)"/>, <see cref="PlanRegressionOneSampleHoldCeiling"/>), and the rest goes
    /// in one final hold when it is estimated inside the writers' configured park tail. What each hold spent before its statement is
    /// taken out of its time before the fit is made from it (#9994, #10673). The read learns the stored fit from its own statement
    /// holds, and forgets it when its first statement hold runs past the estimate it gave. A read of one database is one hold with the
    /// key pass inside it. Every keyed statement filters on the keyed query ids of its databases.
    /// </para>
    /// <para>
    /// With <paramref name="listPriceableCpu"/> (#11174, the one-window cost read) the list names only the databases that hold a query the
    /// statement can return a row for (<see cref="ReadPlanRegressionDatabasesAsync"/>), so a database with none takes no hold, a list of
    /// one database reads that database alone, and a list of none runs no statement. With <paramref name="firstBatchInListHold"/> the
    /// first batch runs in the hold that lists them, priced as above, so a read that fits one hold builds one source and a read that
    /// does not still saves the hold the list used to take alone. The statement keeps its database predicate even when the first batch
    /// is every listed database, because the databases the list left out are not read.
    /// </para>
    /// </summary>
    internal static async Task<(List<T> Rows, PlanRegressionStatementTime Time)> ReadPlanRegressionByDatabaseAsync<T>(
        DuckDbInitializer duckDb, AnalysisContext context, ArchiveReadPlan plan,
        Func<DuckDBConnection, IReadOnlyList<string>?, QueryStoreReducedSource?, Task<List<T>>> readOne, Action? betweenReads, ISet<string>? onlyDatabases,
        TimeSpan? holdTarget, PlanRegressionCostWindow? window, IReadOnlyList<QueryStoreReducedSource.Window>? reducedWindows,
        bool firstBatchInListHold = false, PlanRegressionKeyPass? keyPass = null, double? listPriceableCpu = null,
        bool listFailures = false, Action? inFirstHold = null)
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
        var firstHeldBefore = TimeSpan.Zero;
        var firstPriceFactor = 1.0;
        var firstPriced = false;
        var firstNoRoom = false;
        /* #11484: whether the loop's next hold is the first statement hold of a keyed read whose key pass held alone, the hold priced
           from the list (FirstBatchRows), which is reported as the call's first hold. */
        var keyedFirstPriced = false;
        var holds = 0;
        var holdPrice = firstBatchInListHold ? PlanRegressionHoldPrice.For(duckDb) : null;
        var overrunLines = new List<string>();
        var holdFixedCost = TimeSpan.Zero;
        var lowestHoldFixedCost = TimeSpan.Zero;
        var foldBudget = 0L;
        long? previousCeilingRows = null;
        /* #11484: a compare's keyed read that reads in batches sizes its statement holds with this sizer, from the hold after the key pass
           on. It is made when the key pass ends, so the first batch is chosen from the rows the key pass listed. */
        PlanRegressionKeyedHoldSizer? sizer = null;
        PlanRegressionKeyedHoldSizer.Batch? keyedBatch = null;
        long? holdRowsCap = null;
        /* #11829: the most rows the first batch of a keyed read takes when the server's stored fit caps it, beside the price's budget. */
        var firstRowsCap = long.MaxValue;
        var keyedFixedMicros = 0.0;
        var keyedRateMicrosPerRow = 0.0;
        /* #11484: the slowest time per row any hold of this read has measured, the statement's own (StatementMicrosPerRow) at the lower
           end of the path's fixed cost, and whether a hold's rate ever rose past the slowest before it by PlanRegressionRateRiseMargin. */
        var slowestMicrosPerRow = 0.0;
        var rateRose = false;
        /* #11484: what the hold now being sized is priced at: its fixed cost and time per row, for the line a hold that runs far past
           its target writes (DescribeHoldFarPastTarget). Zero until a hold after the first is sized. */
        var pricedFixedMicros = 0.0;
        var pricedMicrosPerRow = 0.0;
        var fitHolds = new List<(long Rows, TimeSpan Held)>();
        var firstListTime = TimeSpan.Zero;
        double? firstFitEstimateMicros = null;
        var firstFitOverran = false;
        /* #11345: the read's fit is its own, kept per server: the one-window cost read's and the compare's keyed read's are two. A read of
           neither kind learns and reads none. */
        PlanRegressionFitRead? fitRead = listPriceableCpu is not null ? PlanRegressionFitRead.OneWindowCost
            : keyPass is not null ? PlanRegressionFitRead.Compare
            : null;
        /* The fit that sized a compare's first statement hold, until that hold ends, and what the last reported hold ran. */
        PlanRegressionHoldFit? firstHoldSizedBy = null;
        var lastReportedActual = TimeSpan.Zero;

        /* #11174: on a host whose holds cost about their floor whatever they read, the path's fixed cost (HoldFixedCost) is far under
           the floor, so the rate a hold measures carries the floor in it, and every later hold is sized as one database while the rest is
           estimated far past the park tail. On the one-window cost read (listPriceableCpu), once the call has two holds, their floor and
           time per row are fitted (PlanRegressionHoldFit), and before that the fit the server's last cost read measured stands in, and the
           next hold and the fold are sized from the fit. Any other read, the compare's keyed read among them, keeps the sizing above
           for every hold after its first (#10330, #10673, #10689). A hold whose time past the fitted floor is under a third of it is mostly
           floor: it says a row costs little next to the hold, so the next hold is sized to the one-hold ceiling at the fitted rate times
           the margin, and the rest folds when it is estimated inside the ceiling. Any other hold is sized to the target at the fitted
           rate, and the rest folds when it is estimated inside the park tail at the rate times the margin. A hold still takes at least
           the next database. The sizing it set is returned (null when the fit does not apply) so the remainder's log line describes it. */
        (TimeSpan Estimate, TimeSpan FixedCost, double MicrosPerRow, TimeSpan Ceiling)? SizeFromFit(TimeSpan held)
        {
            if (pending.Count == 0 || listPriceableCpu is null) return null;
            if ((PlanRegressionHoldFit.From(fitHolds) ?? StoredFit()) is not { } fit) return null;
            var heldMicros = held.TotalMicroseconds;
            var mostlyFloor = heldMicros - fit.FixedMicros < heldMicros / 3;
            var limit = mostlyFloor ? PlanRegressionOneHoldCeiling : target;
            var foldLimit = mostlyFloor ? PlanRegressionOneHoldCeiling : (s_remainderCeiling.Value ?? RemainderCeiling(duckDb));
            var rate = fit.MicrosPerRow * (mostlyFloor ? PlanRegressionRemainderRateMargin : 1.0);
            var room = limit.TotalMicroseconds - fit.FixedMicros;
            var rows = room > 0 && rate > 0 ? room / rate : 0;
            budget = Math.Max(rows >= long.MaxValue ? long.MaxValue : (long)rows, pending[0].Rows);
            var estimate = fit.FixedMicros + pending.Sum(d => d.Rows) * fit.MicrosPerRow * PlanRegressionRemainderRateMargin;
            foldBudget = estimate <= foldLimit.TotalMicroseconds ? long.MaxValue : 0;
            var estimateSpan = estimate >= TimeSpan.MaxValue.TotalMicroseconds / 2 ? TimeSpan.MaxValue / 2 : TimeSpan.FromMicroseconds(estimate);
            return (estimateSpan, TimeSpan.FromMicroseconds(fit.FixedMicros), fit.MicrosPerRow, foldLimit);
        }

        /* #11345: the fit this server's last read of this kind measured, which sizes this read's first hold. The one-window cost read
           and the compare's keyed read each keep their own, per server. Null for a read that learns none, and when the server has
           none. */
        PlanRegressionHoldFit? StoredFit() =>
            fitRead is { } read ? PlanRegressionHoldFit.Learned(duckDb, context.ServerId, read) : null;

        /* #9994: the rows a fit says a hold reads inside the one-hold ceiling, at the fitted rate times the margin, the floor taken from
           the ceiling (the fit's floor carries each hold's own connection and source build). */
        static long FitCeilingRows(PlanRegressionHoldFit fit)
        {
            var room = PlanRegressionOneHoldCeiling.TotalMicroseconds - fit.FixedMicros;
            var rate = fit.MicrosPerRow * PlanRegressionRemainderRateMargin;
            var rows = room > 0 && rate > 0 ? room / rate : 0;
            return rows >= long.MaxValue ? long.MaxValue : (long)rows;
        }

        /* The time a hold counts as having run: the test seams' when set, else the time it ran. */
        TimeSpan HoldActual(long holdRows, TimeSpan actual) => s_holdTime.Value?.Invoke(holdRows, listedRows) ?? s_holdActual.Value ?? actual;

        /* #10330: a compare's later holds are sized from the statement's own time per row, the hold's time less the per-hold fixed cost,
           taken at whichever end of the source's fixed cost sizes fewer rows, and never below the next database. What is left goes in one
           final hold only when that hold, at the same rate times the margin, is estimated inside the writers' configured park tail: its
           fold budget is then every row. Otherwise its fold budget is none, so no batch folds the rest in
           past the tail the rule refused. The first hold's remainder logs which, with its figures, and so does a later one that goes in
           one final hold. Any other read sizes them from the whole hold and folds against that size. */
        void SizeNextHold(long rowsRead, TimeSpan held, TimeSpan keyPassTime, TimeSpan setupTime, TimeSpan listTime = default)
        {
            if (!firstBatchInListHold)
            {
                budget = NextBatchRows(rowsRead, held, target);
                foldBudget = budget;
                return;
            }

            held = s_holdTime.Value?.Invoke(rowsRead, listedRows) ?? held;
            /* #10673: the first hold of a keyed read runs the key pass before its statement, and a later hold reads no key, so the key
               pass's own time (keyPassTime, timed apart inside the first hold, none for a later hold) is taken out of the hold's time
               before the rate, the ceiling and the remainder estimate are made from it. The rest of the hold, its fixed cost included,
               stays in, so the rate is the statement's on this host. */
            var keyPassLeftOut = keyPassTime < held ? keyPassTime : held;
            held -= keyPassLeftOut;
            if (sizer is not null)
            {
                SizeKeyedHold(rowsRead, held, setupTime);
                return;
            }

            /* #11174: the first hold of a cost read lists the databases once, and a later hold lists none, so the list's time (listTime,
               measured apart) is taken out of the hold's time before its point is fitted, as the keyed read takes out its key pass. The
               fit's slope and floor then describe a hold that lists nothing, the later holds the fit sizes. */
            var fitHeld = held - (listTime < held ? listTime : held);
            fitHolds.Add((rowsRead, fitHeld));
            /* #9994: what a hold spent before its statement (setupTime: the connection and the source build, timed apart inside each
               hold, the first hold's key pass left out) can be most of it: the first hold reads the fewest rows of the call, often the
               smallest database alone, and a small later hold is no different. Every hold spends that before its statement, so it is a
               fixed cost of the hold: the next hold is sized with a fixed cost of at least setupTime at both ends of the path's, and its
               rate is made from the hold's statement, with the rate's floor a share of the hold less setupTime (StatementMicrosPerRow).
               A setupTime past the lower end of the path's fixed cost raises that end, and one past the path's fixed cost raises both. */
            var setup = setupTime < held ? setupTime : held;
            var fixedCost = setup > holdFixedCost ? setup : holdFixedCost;
            var lowest = lowestHoldFixedCost < holdFixedCost ? lowestHoldFixedCost : holdFixedCost;
            if (setup > lowest) lowest = setup;
            budget = NextBatchRows(rowsRead, held, target, fixedCost, lowest, pending.Count > 0 ? pending[0].Rows : 0, setup);
            /* #9994: a keyed read's later hold reads no key again, so it is sized at the row price as well, and takes the more rows of
               the two. The lift never passes the rows the measured rate, the key pass taken out, fits inside the one-hold ceiling, at
               either end of the path's fixed cost, so on a host whose rows cost more than the price the row price never lifts a hold
               past the ceiling. A hold still takes at least the next database.
               #10689: one hold's rate never lifts a hold to the ceiling alone. The second hold, sized from the first hold's rate only,
               is lifted no further than that rate fits inside PlanRegressionOneSampleHoldCeiling, so a cheap first database cannot
               size it past the ceiling at the slower rate of the databases after it. Each hold after that takes no more than the
               ceiling at the slower of the last two holds' rates fits (capRows), whatever sizes it: the row price's lift, the rows the
               last hold's rate fits inside the target, or the rest folded into one final hold. A cheap hold between two slow ones
               therefore sizes the next hold at the slow rate. It still takes at least the next database. */
            long? capRows = null;
            if (keyPass is not null)
            {
                var ceilingRows = Math.Min(
                    CeilingHoldRows(rowsRead, held, fixedCost, PlanRegressionOneHoldCeiling, setup),
                    CeilingHoldRows(rowsRead, held, lowest, PlanRegressionOneHoldCeiling, setup));
                var oneSample = PlanRegressionOneSampleHoldCeiling(target);
                var liftRows = previousCeilingRows is long previous
                    ? Math.Min(ceilingRows, previous)
                    : Math.Min(CeilingHoldRows(rowsRead, held, fixedCost, oneSample, setup), CeilingHoldRows(rowsRead, held, lowest, oneSample, setup));
                /* #11484: a hold whose rows cost more than the slowest hold before it ran slow, and a read that has seen that cannot
                   trust the rate of the hold before it to hold for the next: the rows of a later hold cost 2 to 3 times the first
                   hold's on a busy server, and a hold lifted to the ceiling at the last rate ran 3.6 and 4.7 times its price. From the
                   hold after a slow one every hold is priced at the larger of the last hold's rate and the slowest so far inside the
                   target, with no lift past it, and a hold still takes at least the next database. */
                var measuredRate = rowsRead > 0
                    ? Math.Max(StatementMicrosPerRow(rowsRead, held, fixedCost, setup), StatementMicrosPerRow(rowsRead, held, lowest, setup))
                    : 0.0;
                if (slowestMicrosPerRow > 0 && measuredRate > slowestMicrosPerRow * PlanRegressionRateRiseMargin) rateRose = true;
                slowestMicrosPerRow = Math.Max(slowestMicrosPerRow, measuredRate);
                if (rateRose && slowestMicrosPerRow > 0)
                {
                    var targetRows = Math.Max(0, (target - fixedCost).TotalMicroseconds) / slowestMicrosPerRow;
                    var rowsAtSlowest = targetRows >= long.MaxValue ? long.MaxValue : (long)targetRows;
                    budget = Math.Max(Math.Min(budget, rowsAtSlowest), pending.Count > 0 ? pending[0].Rows : 0);
                    capRows = rowsAtSlowest;
                    pricedFixedMicros = fixedCost.TotalMicroseconds;
                    pricedMicrosPerRow = slowestMicrosPerRow;
                }
                else
                {
                    budget = Math.Max(budget, Math.Min(PricedHoldRows(target, fixedCost, firstPriceFactor, listedRows), liftRows));
                    if (previousCeilingRows is not null)
                    {
                        capRows = liftRows;
                        budget = Math.Max(Math.Min(budget, liftRows), pending.Count > 0 ? pending[0].Rows : 0);
                    }
                    pricedFixedMicros = fixedCost.TotalMicroseconds;
                    pricedMicrosPerRow = measuredRate;
                }
                previousCeilingRows = ceilingRows;
            }
            foldBudget = 0;
            if (pending.Count == 0) return;

            var remainder = pending.Sum(d => d.Rows);
            var ceiling = s_remainderCeiling.Value ?? RemainderCeiling(duckDb);
            var (estimate, estimateFixedCost, estimateRate) = RemainderEstimate(remainder, rowsRead, held, fixedCost, lowest, setup);
            /* #10689: a remainder past capRows is not folded, however cheap the last hold was: it splits at the capped budget. */
            var folds = RemainderTakesOneHold(estimate, ceiling) && !(capRows is long cap && remainder > cap);
            if (folds) foldBudget = long.MaxValue;

            /* #11174: when the fit sizes the next hold it replaces the sizing above, and the remainder's line is written from the
               figures the fit set, so the line describes the hold the read takes. */
            if (SizeFromFit(fitHeld) is { } sized)
            {
                if (RemainderTakesOneHold(sized.Estimate, sized.Ceiling) || holds == 1)
                {
                    overrunLines.Add(DescribeRemainder(
                        context.ServerName, context.ServerId, holds, rowsRead, fitHeld, sized.FixedCost, sized.MicrosPerRow, remainder, pending.Count,
                        sized.Estimate, sized.Ceiling));
                }
            }
            else if (folds || holds == 1)
            {
                overrunLines.Add(DescribeRemainder(
                    context.ServerName, context.ServerId, holds, rowsRead, held, estimateFixedCost, estimateRate, remainder, pending.Count, estimate, ceiling,
                    keyPassLeftOut));
            }
        }

        /* #11484: a keyed hold's measure goes to the sizer, which refits its price and sets the next hold's room to the target less the
           path's fixed cost, never lifted past it. The hold's rows and time still feed the fit the server keeps. The one-hold ceiling at
           the rate the hold measured still bounds the database rows of a hold of several databases and of the rest folded into one final
           hold: the second hold by the one-sample ceiling, each hold after it by the slower of the last two holds' ceilings (#10689). A
           hold takes at least one key. */
        void SizeKeyedHold(long rowsRead, TimeSpan held, TimeSpan setupTime)
        {
            fitHolds.Add((rowsRead, held));
            var setup = setupTime < held ? setupTime : held;
            var fixedCost = setup > holdFixedCost ? setup : holdFixedCost;
            var lowest = lowestHoldFixedCost < holdFixedCost ? lowestHoldFixedCost : holdFixedCost;
            if (setup > lowest) lowest = setup;
            /* The key pass hold reads no statement row, so it says nothing of the rate and sets no cap. */
            if (rowsRead > 0)
            {
                var ceilingRows = Math.Min(
                    CeilingHoldRows(rowsRead, held, fixedCost, PlanRegressionOneHoldCeiling, setup),
                    CeilingHoldRows(rowsRead, held, lowest, PlanRegressionOneHoldCeiling, setup));
                var oneSample = PlanRegressionOneSampleHoldCeiling(target);
                var capRows = previousCeilingRows is long previous
                    ? Math.Min(ceilingRows, previous)
                    : Math.Min(CeilingHoldRows(rowsRead, held, fixedCost, oneSample, setup), CeilingHoldRows(rowsRead, held, lowest, oneSample, setup));
                previousCeilingRows = ceilingRows;
                /* #11484: a hold whose rows cost more than the slowest hold before it by PlanRegressionRateRiseMargin ran slow, and the
                   rate of the hold before it cannot be trusted to hold for the next. From the hold after such a rise, every hold of more
                   than one database, and the rest folded into one final hold, takes no more rows than the slowest rate so far fits
                   inside the target less the fixed cost. A hold still takes at least the next database. */
                var measuredRate = Math.Max(StatementMicrosPerRow(rowsRead, held, fixedCost, setup), StatementMicrosPerRow(rowsRead, held, lowest, setup));
                if (slowestMicrosPerRow > 0 && measuredRate > slowestMicrosPerRow * PlanRegressionRateRiseMargin) rateRose = true;
                slowestMicrosPerRow = Math.Max(slowestMicrosPerRow, measuredRate);
                keyedRateMicrosPerRow = rateRose ? slowestMicrosPerRow : measuredRate;
                if (rateRose && slowestMicrosPerRow > 0)
                {
                    var targetRows = Math.Max(0, (target - fixedCost).TotalMicroseconds) / slowestMicrosPerRow;
                    capRows = Math.Min(capRows, targetRows >= long.MaxValue ? long.MaxValue : (long)targetRows);
                }

                holdRowsCap = capRows;
            }

            keyedFixedMicros = fixedCost.TotalMicroseconds;
            /* The rest folds into one final hold only when the sizer's price and the rate this hold measured both put it inside the
               writers' configured park tail (RemainderEstimate), as every read of batches has. The hold's fixed cost, its setup when
               that is past the path's (#9994), is what the sizer takes from the target for the next hold's room. */
            var ceiling = s_remainderCeiling.Value ?? RemainderCeiling(duckDb);
            var remainder = sizer!.PendingRows;
            var measuredEstimate = rowsRead > 0 && remainder > 0 ? RemainderEstimate(remainder, rowsRead, held, fixedCost, lowest, setup) : default;
            var measuredInside = rowsRead <= 0 || remainder <= 0 || RemainderTakesOneHold(measuredEstimate.Estimate, ceiling);
            sizer.Measured(held, setup, holdRowsCap, measuredInside, fixedCost);
            /* When the sizer's price puts the rest inside the park tail and the rate this hold measured puts it past, the price is
               off for this host: the next hold of more than one database takes no more rows than the more of what that rate fits
               inside the target less the fixed cost (NextBatchRows, at both ends of the path's fixed cost) and what the row price fits
               inside it (PricedHoldRows), as a split read's later hold has (#9994, #10330). The ceiling caps above still bound it, so
               each hold from the third takes no more than the ceiling at the slower of the last two holds' rates fits (#10689). */
            if (rowsRead > 0 && !measuredInside && sizer.HasPending && RemainderTakesOneHold(sizer.RemainderEstimate, ceiling))
            {
                var splitRows = Math.Max(
                    NextBatchRows(rowsRead, held, target, fixedCost, lowest, 0, setup), PricedHoldRows(target, fixedCost, firstPriceFactor, listedRows));
                holdRowsCap = Math.Min(holdRowsCap ?? long.MaxValue, splitRows);
            }

            if (!sizer.HasPending) return;

            if (sizer.Folds || holds == 1)
            {
                overrunLines.Add(DescribeRemainder(
                    context.ServerName, context.ServerId, holds, rowsRead, held, measuredEstimate.FixedCost, measuredEstimate.MicrosPerRow, remainder,
                    sizer.PendingDatabases, measuredEstimate.Estimate, ceiling));
            }
        }

        void Listed(List<PlanRegressionDatabase> databases)
        {
            if (onlyDatabases is not null) databases = databases.Where(d => onlyDatabases.Contains(d.Name)).ToList();
            listedRows = databases.Sum(d => d.Rows);
            /* #11174: a list of the databases that can return a row names a database by name even when it is the only one, because
               a statement with no database predicate would read every database the list left out. */
            readBatches = databases.Count > 1 || (listPriceableCpu is not null && databases.Count == 1);
            /* Largest first, name second, so the order is the same every time. */
            if (readBatches) pending = databases.OrderByDescending(d => d.Rows).ThenBy(d => d.Name, StringComparer.Ordinal).ToList();
        }

        /* The next batch: databases while their rows fit the budget, and always at least one. Null, for every database, when the read
           is not in batches. */
        (List<string>? Databases, long Rows) NextBatch()
        {
            if (!readBatches) return (null, 0);
            if (sizer is not null)
            {
                /* #11484: the first batch is the databases the first-batch price fits, whole, and every later one is the sizer's: whole
                   databases while they fit the hold's room, else the keys of the head database in key order. The key pass keeps only
                   the keys of a piece a hold cuts, so the statement reads them and no other key of that database. */
                var next = first ? sizer.TakeFirst(budget, firstRowsCap) : sizer.TakeNext(holdRowsCap);
                keyedBatch = next;
                keyPass!.SelectKeys(next.Pieces.Where(p => !p.Whole).Select(p => (p.Database, p.FirstKey, p.KeyCount)).ToList() is { Count: > 0 } cut ? cut : null);
                if (!first)
                {
                    /* What the hold is priced at for the far-past line: the hold's fixed cost and the larger of the sizer's price a row
                       and the rate its rows were capped at (the last hold's, or the slowest after a rise). */
                    pricedFixedMicros = keyedFixedMicros;
                    pricedMicrosPerRow = Math.Max(next.DatabaseRows > 0 ? next.PricedMicros / next.DatabaseRows : 0.0, keyedRateMicrosPerRow);
                }

                return (next.Names.ToList(), next.DatabaseRows);
            }

            /* #9994: what is left of a compare's read goes in one final hold when it nearly fits the budget, and the compare's priced
               first batch takes only the databases that fit, or the smallest alone when none does. */
            return TakeBatch(pending, budget, foldRemainder: firstBatchInListHold && !first, onlyWhatFits: firstBatchInListHold && first,
                foldBudget: firstBatchInListHold && !first ? foldBudget : null);
        }

        /* #9994: a hold of a compare's read that ran past its target says so, with the time it was estimated to take, in a line that
           WriteHoldLines writes once the hold's read lock is let go, so the log sink never runs under the lock. The hold's statement time
           against the time the row price gives it, whatever factor the hold was priced with, goes to the store's price: a hold past its
           target times the tolerance (an overrun) that ran slower than its price raises the factor when the first hold before it overran
           too, and any other first hold priced from the list moves it back toward 1. A first hold sized from the read's stored fit is
           planned longer than the price would plan it, so it only ages the price (#11314). A first hold with no room for any database
           (noRoom) reads the smallest alone, so its time says nothing of the read's rows and it only ages the price. A keyed read of more
           than one database holds its key pass alone, so its first hold is the statement hold after the key pass (#11484). A later hold of the
           call is sized from the first hold's measured rate and teaches the price nothing: the price counts only first holds priced from
           the list. A hold takes at least one database, so a
           later hold whose largest database alone is past what that rate allows runs past its target, as the hold after a first hold
           with no room does. */
        void ReportHold(long rows, TimeSpan heldBefore, TimeSpan actual, double priceFactor, bool firstHold, bool noRoom, long keys = 0)
        {
            holds++;
            if (!firstBatchInListHold) return;
            actual = HoldActual(rows, actual);
            lastReportedActual = actual;
            var pastTarget = actual > target;
            /* A hold whose read faults or is cancelled throws before it is reported: it carries no time, so it neither raises the factor
               nor ends the run of overruns. */
            holdPrice!.Note(EstimatedStatement(rows, 1.0, keys), actual - heldBefore, PlanRegressionHoldPrice.Overran(actual, target), firstHold, noRoom);
            if (!pastTarget) return;
            overrunLines.Add(DescribeHoldPastTarget(
                context.ServerName, context.ServerId, holds, rows, heldBefore + EstimatedStatement(rows, priceFactor, keys), actual, target, priceFactor));
            /* #11484: a hold that ran past three times its target says what it was priced at and what its rows cost. A target of zero (a
               test's way to put every hold past it) has no multiple to run past. */
            if (target > TimeSpan.Zero && actual > target * PlanRegressionFarPastTargetFactor)
            {
                var sized = pricedMicrosPerRow > 0;
                var priced = sized
                    ? TimeSpan.FromMicroseconds(pricedFixedMicros + rows * pricedMicrosPerRow)
                    : heldBefore + EstimatedStatement(rows, priceFactor, keys);
                var pricedRate = sized ? pricedMicrosPerRow : PlanRegressionStatementRowMicroseconds * Math.Max(1.0, priceFactor);
                var actualRate = rows > 0 ? Math.Max(0, (actual - heldBefore).TotalMicroseconds) / rows : 0.0;
                overrunLines.Add(DescribeHoldFarPastTarget(
                    context.ServerName, context.ServerId, holds, rows, priced, pricedRate, actual, actualRate, target));
            }
        }

        void WriteHoldLines()
        {
            foreach (var line in overrunLines)
            {
                AppLogger.Info("DuckDbFactCollector", line);
                s_holdLines.Value?.Add(line);
                s_holdLinesUnderReadLock.Value?.Add(DuckDbInitializer.IsReadLockHeldForTests);
            }
            overrunLines.Clear();
        }

        {
            var waitStarted = Stopwatch.GetTimestamp();
            using var readLock = duckDb.AcquireReadLock(context.CancellationToken);
            var heldFrom = Stopwatch.GetTimestamp();
            time.Wait += Stopwatch.GetElapsedTime(waitStarted, heldFrom);
            using var connection = duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);

            var keyPassOnly = false;
            var statementFrom = Stopwatch.GetTimestamp();
            var firstBatchRows = 0L;
            var firstCovered = 0L;
            var firstKeyPassTime = TimeSpan.Zero;
            var firstSetupTime = TimeSpan.Zero;
            var openAndSourceTime = TimeSpan.Zero;
            if (reducedWindows is null)
            {
                inFirstHold?.Invoke();
                Listed(await ReadPlanRegressionDatabasesAsync(connection, context, plan, window, priceableCpu: listPriceableCpu, failures: listFailures));
            }
            else if (!firstBatchInListHold)
            {
                var scan = window ?? PlanRegressionCostWindow.Exact(context);
                Listed(await QueryStoreReducedSource.RunAsync(
                    connection, duckDb, plan, context.ServerId, [new QueryStoreReducedSource.Window(scan.ScanStart, scan.ScanEnd)],
                    source => ReadPlanRegressionDatabasesAsync(connection, context, plan, window, source, listPriceableCpu), context.CancellationToken));
            }
            else
            {
                rows.AddRange(await QueryStoreReducedSource.RunAsync(
                    connection, duckDb, plan, context.ServerId, reducedWindows,
                    async source =>
                    {
                        /* #9994: a keyed read lists the databases its key pass found a two-plan query in, and keeps the keys. #10673:
                           the key pass is timed apart, so the holds after this one are sized from the hold less it (SizeNextHold). */
                        var keyPassFrom = Stopwatch.GetTimestamp();
                        /* #11314: the connection and the source build, which ran before this callback. The stored fit's floor carries each
                           hold's own, so the first hold's estimate from the fit leaves them out of what the hold has spent. */
                        if (listPriceableCpu is not null && s_holdTime.Value is null) openAndSourceTime = Stopwatch.GetElapsedTime(heldFrom, keyPassFrom);
                        Listed(keyPass is null
                            ? await ReadPlanRegressionDatabasesAsync(connection, context, plan, window, source, listPriceableCpu)
                            : await keyPass.ReadAsync(connection, context, plan, window ?? PlanRegressionCostWindow.Exact(context), source));
                        /* #11174: the cost read's list is timed apart, so the first hold's point in the fit leaves it out (SizeNextHold). */
                        if (listPriceableCpu is not null)
                        {
                            firstListTime = s_listTime.Value
                                ?? (s_holdTime.Value is null ? Stopwatch.GetElapsedTime(keyPassFrom) : TimeSpan.Zero);
                        }
                        if (keyPass is not null)
                        {
                            firstKeyPassTime = s_keyPassTime.Value
                                ?? (s_holdTime.Value is null ? Stopwatch.GetElapsedTime(keyPassFrom) : TimeSpan.Zero);
                        }
                        /* The statement reads Regular runs only, as the list does: a list with no database is a window with no row the
                           statement could return, so no statement runs (the failures read beside it reads non-Regular rows, and has its own). */
                        if (listedRows == 0) return new List<T>();
                        if (keyPass is not null)
                        {
                            /* #9994: what the hold has spent before its statement less its key pass, the connection and the source
                               build, which the holds after this one are sized with as a fixed cost a hold (SizeNextHold). */
                            firstSetupTime = s_firstHoldSetup.Value
                                ?? (s_holdTime.Value is null ? Stopwatch.GetElapsedTime(heldFrom) - firstKeyPassTime : TimeSpan.Zero);
                            /* #11484: a read of batches ends its first hold with the key pass, which is a hold of its own, so the key pass
                               and the statement's first batch never stack in one hold. The statement's first hold is the loop's, a fresh
                               hold with its own lock and connection. Its batch is priced from the list (FirstBatchRows) from what that hold
                               spends before its statement: the path's fixed cost, or the setup this hold measured when that is more (#9994),
                               never the key pass's time. A server that holds a fit of this read (#9994) bounds it further: never more rows
                               than the key pass's time per row times the
                               statement's reads of a row (about two, and the join) fits inside the one-hold ceiling after what a hold
                               spends before its statement, and never more than the stored fit says fit the ceiling (FitCeilingRows),
                               because a statement can cost more a row than the key pass's rate says. The stored fit's hold is checked
                               against it once it ends (firstHoldSizedBy). Every hold after the first is sized by the keyed sizer. */
                            if (readBatches)
                            {
                                holdFixedCost = HoldFixedCost(source);
                                lowestHoldFixedCost = LowestHoldFixedCost(source);
                                firstPriceFactor = holdPrice!.Factor;
                                firstHeldBefore = s_firstHeldBefore.Value ?? (firstSetupTime > holdFixedCost ? firstSetupTime : holdFixedCost);
                                /* #11829: the keys the key pass found are known before this hold, so the first hold is priced with them as
                                   well as with its rows: a hold of thousands of keys costs more than its rows say. */
                                budget = FirstBatchRows(listedRows, firstHeldBefore, target, firstPriceFactor, pending.Sum(d => (long)keyPass.KeyCount(d.Name)));
                                if (StoredFit() is { } storedFit)
                                {
                                    var fitCeilingRows = FitCeilingRows(storedFit);
                                    firstHoldSizedBy = storedFit;
                                    var statementMicrosPerRow = firstKeyPassTime.TotalMicroseconds / Math.Max(1, listedRows) * PlanRegressionStatementReadsPerKeyPassRow;
                                    var roomMicros = PlanRegressionOneHoldCeiling.TotalMicroseconds - firstSetupTime.TotalMicroseconds * PlanRegressionFirstHoldSetupMargin;
                                    var fitsRows = roomMicros > 0 && statementMicrosPerRow > 0 ? roomMicros / statementMicrosPerRow : 0;
                                    var keyPassRows = fitsRows >= long.MaxValue ? long.MaxValue : (long)fitsRows;
                                    /* The fit's cap counts rows alone, so it bounds the rows of the first batch beside its price. */
                                    firstRowsCap = Math.Min(keyPassRows, fitCeilingRows);
                                }

                                sizer = new PlanRegressionKeyedHoldSizer(
                                    pending.Select(d => new PlanRegressionKeyedHoldSizer.Database(d.Name, d.Rows, keyPass.KeyCount(d.Name))),
                                    target, holdFixedCost, s_remainderCeiling.Value ?? RemainderCeiling(duckDb));
                                firstNoRoom = sizer.NoDatabaseFitsFirst(budget, firstRowsCap);
                                keyPassOnly = true;
                                keyedFirstPriced = true;
                                return new List<T>();
                            }
                        }
                        var heldBefore = s_firstHeldBefore.Value ?? Stopwatch.GetElapsedTime(heldFrom);
                        firstPriced = true;
                        /* The row price scaled by what the store's earlier holds taught it: 1 until a hold ran past its target. */
                        firstPriceFactor = holdPrice!.Factor;
                        firstHeldBefore = heldBefore;
                        budget = FirstBatchRows(listedRows, heldBefore, target, firstPriceFactor);
                        /* #11174: on the one-window cost read, with the floor and time per row the store's last cost read measured,
                           the whole read takes this hold when what the hold has spent (the list), the floor and every listed row at the
                           rate times the margin are estimated inside the one-hold ceiling. Otherwise the hold leaves databases behind and
                           is sized as a later hold is (SizeFromFit): to the target at the fitted rate, or, when the fit says a hold of the
                           target's length is mostly floor, to the ceiling at the fitted rate times the margin, in each case inside what
                           the limit has left after what the hold has spent and the floor. The hold takes the databases that fit, or the
                           smallest alone when none does. The fit replaces the price's budget, so a fit that puts the whole read past the
                           ceiling also vetoes a price that would take it whole. */
                        double? fitRowMicros = null;
                        var fitFixedMicros = 0.0;
                        /* #11314: the floor the fit stores holds the connection and the source build of every hold it was fitted over, so
                           what the hold has spent is counted without them here, or the whole-read estimate counts them twice. The list
                           still counts. A read with no timed setup (a test's injected hold time) counts what the hold has spent whole. */
                        var spentBesideFloor = heldBefore - (openAndSourceTime < heldBefore ? openAndSourceTime : heldBefore);
                        if (listPriceableCpu is not null && StoredFit() is { } learned)
                        {
                            var rowMicros = learned.MicrosPerRow * PlanRegressionRemainderRateMargin;
                            fitRowMicros = rowMicros;
                            fitFixedMicros = learned.FixedMicros;
                            var whole = spentBesideFloor.TotalMicroseconds + learned.FixedMicros + listedRows * rowMicros;
                            if (whole <= PlanRegressionOneHoldCeiling.TotalMicroseconds) budget = long.MaxValue;
                            else
                            {
                                var targetMicros = target.TotalMicroseconds;
                                var mostlyFloor = targetMicros - learned.FixedMicros < targetMicros / 3;
                                var limit = mostlyFloor ? PlanRegressionOneHoldCeiling : target;
                                var rate = mostlyFloor ? rowMicros : learned.MicrosPerRow;
                                var room = (limit - spentBesideFloor).TotalMicroseconds - learned.FixedMicros;
                                var fits = room > 0 && rate > 0 ? room / rate : 0;
                                budget = fits >= long.MaxValue ? long.MaxValue : (long)fits;
                            }
                        }
                        /* #10330: the fixed cost of a hold on the path in use, and the least it can be, which the holds after this one
                           are sized from and the rest is set against the writers' configured park tail with (SizeNextHold). */
                        holdFixedCost = HoldFixedCost(source);
                        lowestHoldFixedCost = LowestHoldFixedCost(source);
                        firstNoRoom = readBatches && NoDatabaseFits(pending, budget);
                        var (batch, batchRows) = NextBatch();
                        firstBatchRows = batchRows;
                        /* Every listed database: the statement with no database predicate is the same read, and plans as one. A list of the
                           databases that can return a row (#11174) keeps its predicate: the statement would otherwise read every database
                           the list left out. */
                        if (pending.Count == 0 && onlyDatabases is null && listPriceableCpu is null) batch = null;
                        var covered = batch is null ? listedRows : batchRows;
                        firstEstimatedHold = heldBefore + EstimatedStatement(covered, firstPriceFactor);
                        firstCovered = covered;
                        /* #11174: what the stored fit estimates this hold at, what the hold has spent, the floor and its rows at the rate
                           times the margin, which a hold that ran past it says the fit has gone stale by. */
                        if (fitRowMicros is double estimatedRowMicros)
                            firstFitEstimateMicros = spentBesideFloor.TotalMicroseconds + fitFixedMicros + covered * estimatedRowMicros;
                        return await readOne(connection, batch, source);
                    },
                    context.CancellationToken));
                first = keyPassOnly;
            }
            time.Statement += Stopwatch.GetElapsedTime(statementFrom);
            time.Held = Stopwatch.GetElapsedTime(heldFrom);
            if (firstPriced)
            {
                time.FirstBatch = new FirstBatchPricing(listedRows, firstEstimatedHold, time.Held, firstPriceFactor);
                /* #11314: a first hold the stored fit sized is planned longer than the price would plan it, so it runs past the overrun mark
                   more often, and two overruns in a row raise the factor the compare's keyed read shares. It is reported as a later hold
                   is, so it teaches the price nothing. */
                ReportHold(firstCovered, firstHeldBefore, time.Held, firstPriceFactor, firstHold: firstFitEstimateMicros is null, noRoom: firstNoRoom);
                if (firstFitEstimateMicros is double fitEstimate && HoldActual(firstCovered, time.Held).TotalMicroseconds > fitEstimate) firstFitOverran = true;
            }
            if (keyPassOnly) s_firstHoldTimes.Value?.Add((firstKeyPassTime, firstSetupTime, time.Held));
            if (!first)
            {
                if (keyPass is not null) s_firstHoldTimes.Value?.Add((firstKeyPassTime, firstSetupTime, time.Held));
                SizeNextHold(firstBatchRows, time.Held, firstKeyPassTime, firstSetupTime, firstListTime);
            }
        }

        WriteHoldLines();

        /* #11174: a list of only the databases that can return a row, with none in it, leaves no statement to run. */
        if (first && listPriceableCpu is not null && pending.Count == 0) first = false;

        while (first || (sizer?.HasPending ?? pending.Count > 0))
        {
            /* With a hold of its own for the list, the first batch is the largest database alone: nothing is known yet of how fast a
               row reads. */
            var (batch, batchRows) = NextBatch();

            if (!first) betweenReads?.Invoke();
            first = false;
            /* #10673: the lock was let go at the end of the hold before, and this ask follows it by well under a millisecond, which leaves
               a writer that polls for the lock every 50 ms no gap to land in. With one polling, let it have the lock first: every hold in
               this loop follows the list's or the first hold. With none, this costs one read of a counter. */
            /* Taken above the yield so time.Wait counts the yield's wait too: it is time this read spends waiting to hold the lock, and the
               hold-wait figure left it out (#10673). SizeNextHold sizes from held, which starts at heldFrom, so it is unchanged. */
            var waitStarted = Stopwatch.GetTimestamp();
            await duckDb.YieldToPollingWriterAsync(context.CancellationToken);

            {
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
                rows.AddRange(reducedWindows is null
                    ? await readOne(connection, batch, null)
                    : await QueryStoreReducedSource.RunAsync(
                        connection, duckDb, plan, context.ServerId, reducedWindows,
                        source =>
                        {
                            heldBefore = Stopwatch.GetElapsedTime(heldFrom);
                            return readOne(connection, batch, source);
                        },
                        context.CancellationToken));
                time.Statement += Stopwatch.GetElapsedTime(statementFrom);
                var held = Stopwatch.GetElapsedTime(heldFrom);
                if (held > time.Held) time.Held = held;
                if (keyedFirstPriced)
                {
                    /* #11484: the first statement hold after a key pass that held alone is the call's first priced hold (#9994): it is
                       reported with the factor and the estimate it was sized at, and teaches the price as a first hold does. A first hold
                       the stored fit sized teaches it nothing (#11314). */
                    keyedFirstPriced = false;
                    firstEstimatedHold = firstHeldBefore + EstimatedStatement(batchRows, firstPriceFactor, keyedBatch?.Keys ?? 0);
                    time.FirstBatch = new FirstBatchPricing(listedRows, firstEstimatedHold, held, firstPriceFactor);
                    ReportHold(batchRows, heldBefore, held, firstPriceFactor, firstHold: firstHoldSizedBy is null, noRoom: firstNoRoom, keys: keyedBatch?.Keys ?? 0);
                }
                else ReportHold(batchRows, heldBefore, held, 1.0, firstHold: false, noRoom: false, keys: keyedBatch?.Keys ?? 0);
                /* #11345: the compare's first statement hold, sized from the server's fit of this read, past the time that fit gives it:
                   the host is slower than the fit says, as a cost read's first hold that overruns says of its fit. The hold's whole time
                   is compared with the floor and the rows at the rate times the margin, as the fit's own points are made. */
                if (firstHoldSizedBy is { } sizedBy)
                {
                    firstHoldSizedBy = null;
                    if (lastReportedActual.TotalMicroseconds > sizedBy.FixedMicros + batchRows * sizedBy.MicrosPerRow * PlanRegressionRemainderRateMargin)
                        firstFitOverran = true;
                }
                /* #9994: what a later hold of a keyed read spent before its statement is its setup, a fixed cost the hold after it is
                   sized with, as after the first hold (SizeNextHold). Other reads time no setup, as their first hold does not. */
                var laterSetup = keyPass is null
                    ? TimeSpan.Zero
                    : s_laterHoldSetup.Value ?? (s_holdTime.Value is null ? heldBefore : TimeSpan.Zero);
                SizeNextHold(batchRows, held, TimeSpan.Zero, laterSetup);
            }

            WriteHoldLines();
        }

        /* #11174: the fit of a read's holds is what the server's next read of the same kind sizes its first hold from (#11345). A read
           that has no fit of its own (under two holds, or holds of equal rows) learns nothing, so when its first hold was sized from the
           stored fit and ran past the estimate that fit gave it, the server forgets the fit: the host is slower than the fit says, and
           the next read, sized as a server with no fit is, splits and learns the fit the host has now. A hold inside its estimate leaves
           the fit as it is. */
        if (fitRead is { } kind)
        {
            if (PlanRegressionHoldFit.From(fitHolds) is { } measured) PlanRegressionHoldFit.Learn(duckDb, context.ServerId, kind, measured);
            else if (firstFitOverran) PlanRegressionHoldFit.Forget(duckDb, context.ServerId, kind);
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
    /// same rows in the same order as one statement over every database gives, ties included. Only the databases that hold a query with two
    /// plans whose rows reach the statement's CPU floor are read (#11174, <see cref="PlanRegressionPriceableCpuMicroseconds"/>): no other
    /// database can return a row, so a server with none runs the list and no statement. The rows the statement returned beyond the cap
    /// are counted in <see cref="PlanRegressionStatementTime.LeftOut"/>, a count that depends on how the databases were batched, because
    /// each statement keeps its own 100 rows (#11174: the first batch shares the list's hold). A read for a server, scan window and secondary-database scope that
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
        var beforeRead = TimeSpan.Zero;
        var fromKeep = ranked is not null;
        var keyedOnly = false;
        if (ranked is null && SharedPlanRegressionReadOf(context) is { } shared && shared.IsMain(context))
        {
            /* #11985: an on-demand pass's attribution reads its two windows by day, and takes this window as a third in the same read when it can. The
               rows are the ones this window's own read would return, so they are kept as that read's are. A read that did not take this window, or took
               another one (the newest collection moved between the two resolves), leaves this read to run as before. A read by day that declined or
               faulted leaves the keyed read, as this window's own read by day does. */
            var outcome = await shared.Outcome.WaitAsync(context.CancellationToken);
            if (outcome is { Kind: SharedReadKind.Answered, Rows: { } sharedRows } && outcome.Scan == scan)
            {
                ranked = sharedRows;
                time = outcome.Time;
                time.KeepHitsSincePreviousStatement = keep.Store(key, ranked);
            }
            else if (outcome.Kind == SharedReadKind.Keyed)
            {
                keyedOnly = true;
            }
        }

        if (ranked is null && !keyedOnly)
        {
            Interlocked.Increment(ref _planRegressionCostStatementRuns);
            /* #11246: one window is the two-window read with the same window twice, which reads each interval once (its win 2 rows) and answers by
               day from the day files; window 0's rows are the rows of this window's own statement. Its final ranking hold reads the texts by id,
               as the compare's does (#11484). A decline reads the keyed way below. */
            var textLookup = new PlanRegressionTextLookup { AfterCandidatesForTests = PlanRegressionTextsAfterCandidatesForTests };
            LastPlanRegressionTextLookupForTests = textLookup;
            /* The footer ranges that pick the text files and the derived files' bounds are read before any hold opens, as the compare reads them. */
            var beforeReadFrom = Stopwatch.GetTimestamp();
            if (plan.CutFilesFor(TextsTable, scan.ScanStart) is { Count: > 0 } textFiles)
            {
                await ArchiveIdBounds.ReadMissingAsync(_duckDb, textFiles, context.CancellationToken);
            }

            await WarmDerivedBoundsBeforeHoldsAsync(plan, context.CancellationToken);
            beforeRead = Stopwatch.GetElapsedTime(beforeReadFrom);
            if (await ReadPlanRegressionPairByDaysAsync(context, plan, scan, [scan, scan], textLookup) is { } byDays)
            {
                ranked = byDays.Rows.Where(r => r.Window == 0).Select(r => r.Row).ToList();
                time = byDays.Time;
                time.KeepHitsSincePreviousStatement = keep.Store(key, ranked);
            }
        }

        if (ranked is null)
        {
            (ranked, time) = await ReadPlanRegressionByDatabaseAsync(
                _duckDb, context, plan,
                (connection, databases, source) => ReadRankedPlanRegressionCandidatesAsync(connection, context, plan, PlanRegressionCostSql, databases, scan, source),
                AfterPlanRegressionDatabaseReadForTests, null, PlanRegressionHoldTargetForTests, scan,
                [new QueryStoreReducedSource.Window(scan.ScanStart, scan.ScanEnd)], firstBatchInListHold: true,
                listPriceableCpu: PlanRegressionPriceableCpuMicroseconds);
            time.KeepHitsSincePreviousStatement = keep.Store(key, ranked);
        }
        else if (fromKeep)
        {
            time.FromKeep = true;
        }

        var ordered = InRankOrder(ranked, r => r.Key).ToList();
        time.LeftOut = Math.Max(0, ordered.Count - cap);
        time.BeforeRead = beforeRead;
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
    /// reads the queries with two plans once, in its first hold (<see cref="PlanRegressionKeyPass"/>), lists the databases that hold one,
    /// and reads as many as <see cref="PlanRegressionComparePairHoldTarget"/> is expected to allow under one hold,
    /// with one <see cref="QueryStoreReducedSource"/>: every database, as one statement, when they all fit. The databases that do not
    /// fit are read in batches, each under a hold of its own that aims for the same target.
    /// Returns false, and reads no cost, when the keep already holds either window (the other then costs one statement on its own):
    /// with <paramref name="overlap"/> the failures of both windows are read once, in slices of collection time, and handed to the
    /// windows (#11656). It returns false and reads nothing when the two cannot share a statement: different servers, different
    /// secondary-replica scopes (a failover between the windows), or one window. A read that fails is reported and returns false: each
    /// fact pass then runs its own statement.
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
            /* #11985: and a read that ends before it has answered for the pass's window leaves the pass to read its own. */
            SharedPlanRegressionReadOf(first)?.NotShared();
        }
    }

    /// <summary>
    /// #9994: the failures of both windows of a compare, read in one scan in day-aligned slices of collection time (#11484), each on a
    /// connection and a hold of the read lock of its own, at the same time as the cost read (as each window's own read would run beside
    /// it, but one read instead of two). The rows go to <paramref name="overlap"/> as soon as they are read, and it hands each window its own. A read that fails is reported
    /// and leaves each window to read its own, which it does once the cost read has let go of its last hold (the call that ran the cost
    /// read tells <paramref name="overlap"/> then): the failed read's own hold has ended, so the cost read's holds and the two windows'
    /// own reads are never open together. Returns the time the read took.
    /// </summary>
    private async Task<TimeSpan> ReadPlanRegressionFailuresBesideAsync(AnalysisContext first, AnalysisContext second, ArchiveReadPlan plan, CompareOverlap overlap)
    {
        var started = Stopwatch.GetTimestamp();
        try
        {
            BeforePlanRegressionFailuresPairHoldForTests?.Invoke();
            /* #11484: read in slices of collection time, each under a hold of the read lock of its own, so no one hold lasts as long as the scan. */
            var (firstRows, secondRows, _) = await ReadPlanRegressionFailuresForBothInSlicesAsync(
                _duckDb, first, second, plan, PlanRegressionHoldTargetForTests ?? PlanRegressionComparePairHoldTarget,
                BetweenPlanRegressionFailureSlicesForTests, InPlanRegressionFailuresPairHoldForTests);
            Interlocked.Increment(ref _planRegressionFailurePairReads);
            overlap.FailuresRead(firstRows, secondRows);
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, first.CancellationToken))
        {
            /* record: false logs the failure without marking the family unread: each window's own read still runs, and the windows are
               told so when the cost read ends, not now: their own reads would otherwise open beside the cost read's hold. */
            ReportCollectionFailure(ex, first, record: false);
        }
        finally
        {
            AfterPlanRegressionFailuresPairReadForTests?.Invoke();
        }

        return Stopwatch.GetElapsedTime(started);
    }

    /// <summary>
    /// #11656: the failures of both windows of a compare whose cost is answered from the keep, read once in slices of collection time
    /// (<see cref="ReadPlanRegressionFailuresBesideAsync"/>) with no cost read beside them, and handed to <paramref name="overlap"/>, so
    /// each window takes its failures from the one read and reads none of its own. The read takes the store's gate of compare reads, as
    /// a compare that reads its cost does, so the holds of two compares are never open together. The archive is planned for the
    /// earlier of the two windows' scans, as the cost read plans it. A read that fails is reported and leaves each window to read its
    /// own, which it does when the call that ran this one tells <paramref name="overlap"/> so (<see cref="ReadPlanRegressionCostForBothAsync"/>).
    /// </summary>
    private async Task ReadPlanRegressionFailuresForKeptCompareAsync(
        AnalysisContext first, AnalysisContext second, PlanRegressionCostWindow firstScan, PlanRegressionCostWindow secondScan, CompareOverlap overlap)
    {
        var scanStart = firstScan.ScanStart < secondScan.ScanStart ? firstScan.ScanStart : secondScan.ScanStart;
        var plan = await _duckDb.PlanArchiveReadAsync(first.CancellationToken, new ArchiveWindow("query_store_stats", "last_execution_time", scanStart, PruneFiles: true));

        var gate = s_pairReadGates.GetValue(_duckDb, static _ => new SemaphoreSlim(1, 1));
        if (!gate.Wait(0))
        {
            ComparePairReadWaitsForGateForTests?.Invoke();
            await gate.WaitAsync(first.CancellationToken);
        }

        try
        {
            await ReadPlanRegressionFailuresBesideAsync(first, second, plan, overlap);
        }
        finally
        {
            gate.Release();
        }
    }

    /// <summary>
    /// A test seam: runs when a compare's one read of both windows' failures has ended, whatever it ended with, holding no store lock
    /// (#9994), so a test can look at what the compare has told its windows by then. Null in production.
    /// </summary>
    internal Action? AfterPlanRegressionFailuresPairReadForTests { get; set; }

    /// <summary>
    /// A test seam: whether <paramref name="context"/>'s compare has told its windows what became of the failures read beside its cost
    /// read, rows or a decision to read their own (#9994). False for a pass that is not part of a compare.
    /// </summary>
    internal bool CompareFailuresDecidedForTests(AnalysisContext context) =>
        _compareOverlaps.TryGetValue(context, out var overlap) && overlap.Failures.IsCompleted;

    /// <summary>
    /// A test seam: runs inside the hold of the read lock of a compare's one read of both windows' failures, before its statement
    /// (#9994), so a test can keep that hold open while the cost read's hold is open too. Null in production.
    /// </summary>
    internal Action? InPlanRegressionFailuresPairHoldForTests { get; set; }

    /// <summary>
    /// A test seam: runs in a compare's two-window cost read once both windows' rows are in the keep, holding no store lock (#9994), so
    /// a test can let a read that waits for the kept rows go on without polling the keep. Null in production.
    /// </summary>
    internal Action? AfterComparePairCostKeptForTests { get; set; }

    /// <summary>
    /// A test seam: runs inside the first hold of the read lock of a window's own failures read (#9994), before its first statement, so
    /// a test can keep that hold open and see which other holds are open at the same time. Null in production.
    /// </summary>
    internal Action? InPlanRegressionFailuresOwnHoldForTests { get; set; }

    /// <summary>
    /// A test seam: runs before each hold of a failures read (a window's own or a compare's one read of both) after its first, holding
    /// no store lock (#11484), so a test can let a writer in between two slices without waiting on a clock. Null in production.
    /// </summary>
    internal Action? BetweenPlanRegressionFailureSlicesForTests { get; set; }

    /// <summary>
    /// A test seam: whether the gate of this store's compare cost reads is free now (#9994): no compare holds it, and none has left it
    /// taken. True for a store that never made a compare read.
    /// </summary>
    internal bool ComparePairReadGateIsFreeForTests => !s_pairReadGates.TryGetValue(_duckDb, out var gate) || gate.CurrentCount == 1;

    /// <summary>
    /// A test seam: runs in a compare's one read of both windows' failures before it asks for the read lock (#9994), holding none, so
    /// a test can let the cost read end first. A read that holds the lock while it waits for a read that still needs it is a cycle
    /// as soon as a writer from another test class queues between them, and the lock is one for the whole process. Null in production.
    /// </summary>
    internal Action? BeforePlanRegressionFailuresPairHoldForTests { get; set; }

    /// <summary>
    /// One gate for each store's compare cost reads: a compare's read of both windows (its cost holds and the failures read beside them)
    /// holds it from before the failures read starts to after the last hold is let go, so a second compare at the same time waits
    /// instead of opening its own holds beside the first's. The most holds one compare's read has open is two, and two compares at
    /// once keep to that. Keyed by the store's initializer, which is one for the app, so a test's own store has a gate of its own.
    /// </summary>
    private static readonly ConditionalWeakTable<DuckDbInitializer, SemaphoreSlim> s_pairReadGates = new();

    /// <summary>
    /// A test seam: runs when a compare's read of both windows finds the store's gate taken, before it waits for it, holding no store
    /// lock (#9994). Null in production.
    /// </summary>
    internal Action? ComparePairReadWaitsForGateForTests { get; set; }

    /// <summary>
    /// The steps a compare's read of both windows passes before its cost statement is in flight (#9994), in the order it passes them.
    /// </summary>
    internal enum ComparePairReadStep
    {
        Started,
        WindowsResolved,
        KeepChecked,
        ArchiveReadStarted,
        ArchiveReadEnded,
        GateAsked,
        GateTaken,
    }

    /// <summary>
    /// A test seam: runs as a compare's read of both windows reaches each of its <see cref="ComparePairReadStep"/>s, holding no store
    /// lock (#9994), so a test that waits for the read can say which step it last reached. Null in production.
    /// </summary>
    internal Action<ComparePairReadStep>? ComparePairReadStepReachedForTests { get; set; }

    /// <summary>
    /// A test seam: how many compares hold the gate of this store's compare cost reads now (#9994), one while a compare holds it or has
    /// left it taken, else none.
    /// </summary>
    internal int ComparePairReadGateHoldersForTests => s_pairReadGates.TryGetValue(_duckDb, out var gate) ? 1 - gate.CurrentCount : 0;

    /// <summary>A test seam: what the last compare's holds looked up for their texts by id (#11672, #11484), by the keyed read or by the read by day.</summary>
    internal PlanRegressionTextLookup? LastPlanRegressionTextLookupForTests { get; private set; }

    /// <summary>A test seam: runs on a hold's connection with the read lock held, after the candidates are in their temp table and before the texts are read (#11672, #11484).</summary>
    internal Action<DuckDBConnection>? PlanRegressionTextsAfterCandidatesForTests { get; set; }

    /// <summary>A test seam: how many times the last compare's read of both windows ran its key pass (#9994), whatever its holds.</summary>
    internal int KeyPassReadsForTests { get; private set; }

    private async Task<bool> ReadPlanRegressionCostForBothCoreAsync(AnalysisContext first, AnalysisContext second, CompareOverlap? overlap)
    {
        Task<TimeSpan>? failuresRead = null;
        SemaphoreSlim? gate = null;
        var gateTaken = false;
        try
        {
            var readStarted = Stopwatch.GetTimestamp();
            ComparePairReadStepReachedForTests?.Invoke(ComparePairReadStep.Started);
            var firstScan = await ResolvePlanRegressionCostWindowAsync(first);
            var secondScan = await ResolvePlanRegressionCostWindowAsync(second);
            var firstKey = CostKeepKey(first, firstScan);
            var secondKey = CostKeepKey(second, secondScan);
            if (first.ServerId != second.ServerId || firstKey.Secondaries != secondKey.Secondaries || firstKey == secondKey) return false;
            ComparePairReadStepReachedForTests?.Invoke(ComparePairReadStep.WindowsResolved);

            var keep = CostKeep;
            if (keep.Holds(firstKey) || keep.Holds(secondKey))
            {
                /* #11656: the cost is answered from the keep, so no cost statement runs, and the failures of both windows are read once here. */
                if (overlap is { } keptHandOver) await ReadPlanRegressionFailuresForKeptCompareAsync(first, second, firstScan, secondScan, keptHandOver);
                return false;
            }

            ComparePairReadStepReachedForTests?.Invoke(ComparePairReadStep.KeepChecked);

            /* #11985: a call that also reads the pass's own window takes it as a third window of the read by day, so the archive is read once for the call. */
            var scans = new List<PlanRegressionCostWindow> { firstScan, secondScan };
            var shared = SharedPlanRegressionReadOf(first);
            PlanRegressionCostWindow? mainScan = null;
            if (shared is not null && await ResolveSharedMainWindowAsync(shared, first, firstKey) is { } resolvedMain)
            {
                mainScan = resolvedMain;
                scans.Add(resolvedMain);
            }

            var both = new PlanRegressionCostWindow(scans.Min(w => w.ScanStart), scans.Max(w => w.ScanEnd));
            ComparePairReadStepReachedForTests?.Invoke(ComparePairReadStep.ArchiveReadStarted);
            var plan = await _duckDb.PlanArchiveReadAsync(first.CancellationToken, new ArchiveWindow("query_store_stats", "last_execution_time", both.ScanStart, PruneFiles: true));
            /* #11672: the footer ranges of the files the plan kept, read once for each file stamp before any hold opens, so the holds
               choose the files their text read opens from ranges already kept. */
            var textLookup = new PlanRegressionTextLookup { AfterCandidatesForTests = PlanRegressionTextsAfterCandidatesForTests };
            LastPlanRegressionTextLookupForTests = textLookup;
            if (plan.CutFilesFor(TextsTable, both.ScanStart) is { Count: > 0 } textFiles)
            {
                await ArchiveIdBounds.ReadMissingAsync(_duckDb, textFiles, first.CancellationToken);
            }

            /* #11484: the derived files' bounds, which every hold's source build reads once for each file stamp, are read here too, on a
               connection of their own and under no store lock, so no hold pays a cold bounds read. A file the archive pass removes or
               replaces meanwhile is read by the hold that needs it. */
            await WarmDerivedBoundsBeforeHoldsAsync(plan, first.CancellationToken);

            ComparePairReadStepReachedForTests?.Invoke(ComparePairReadStep.ArchiveReadEnded);

            /* One compare's read at a time on the store, with no store lock held while it waits; the call's token ends the wait. */
            gate = s_pairReadGates.GetValue(_duckDb, static _ => new SemaphoreSlim(1, 1));
            ComparePairReadStepReachedForTests?.Invoke(ComparePairReadStep.GateAsked);
            if (!gate.Wait(0))
            {
                ComparePairReadWaitsForGateForTests?.Invoke();
                await gate.WaitAsync(first.CancellationToken);
            }

            gateTaken = true;
            ComparePairReadStepReachedForTests?.Invoke(ComparePairReadStep.GateTaken);

            /* A compare that waited for the gate may find the call ahead of it has stored one of its windows: the keep is checked again
               here, and the read then returns as the keep-hit path does, with no statement. The gate is let go in the finally. */
            if (keep.Holds(secondKey) || keep.Holds(firstKey))
            {
                /* #11656: the gate is held, so the failures of both windows are read once under it, as the read beside a cost read is. */
                if (overlap is { } keptHandOver) await ReadPlanRegressionFailuresBesideAsync(first, second, plan, keptHandOver);
                return false;
            }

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
            var answeredByDays = false;
            List<WindowedPlanRegression> rows = [];
            PlanRegressionStatementTime time = default;

            /* #11484: first the two windows are read by day of first_execution_time, a closed day from its day file and the rest as intervals, so a
               hold opens only the derived files that hold its days. A read that cannot go by day (it logs why) falls to the keyed read (#9994). */
            if (await ReadPlanRegressionPairByDaysAsync(first, plan, both, scans, textLookup) is { } byDays)
            {
                (rows, time) = byDays;
                answeredByDays = true;
            }
            else if (mainScan is { } declinedFor)
            {
                /* The pass's collector reads its own window keyed now, beside this read's keyed read of the two. */
                shared!.Keyed(declinedFor);
            }

            if (!answeredByDays)
            {
                /* The two-plan keys, read once in the first hold and kept for this read alone (PlanRegressionKeyPass). */
                var keyPass = new PlanRegressionKeyPass(firstScan, secondScan);
                (rows, time) = await ReadPlanRegressionByDatabaseAsync(
                    _duckDb, first, plan,
                    (connection, databases, source) =>
                    {
                        InPlanRegressionComparePairHoldForTests?.Invoke();
                        return ReadRankedPlanRegressionPairAsync(connection, first, plan, databases, both, firstScan, secondScan, source, keys: keyPass, textLookup: textLookup);
                    },
                    AfterPlanRegressionDatabaseReadForTests, null, PlanRegressionHoldTargetForTests ?? PlanRegressionComparePairHoldTarget, both,
                    [new QueryStoreReducedSource.Window(firstScan.ScanStart, firstScan.ScanEnd), new QueryStoreReducedSource.Window(secondScan.ScanStart, secondScan.ScanEnd)],
                    firstBatchInListHold: true, keyPass: keyPass);
                KeyPassReadsForTests = keyPass.Reads;
            }

            var firstRows = rows.Where(r => r.Window == 0).Select(r => r.Row).ToList();
            var secondRows = rows.Where(r => r.Window == 1).Select(r => r.Row).ToList();
            keep.Store(firstKey, firstRows, secondKey, secondRows);
            if (answeredByDays && mainScan is { } answeredFor)
                shared!.Answered(answeredFor, rows.Where(r => r.Window == 2).Select(r => r.Row).ToList(), time);
            AfterComparePairCostKeptForTests?.Invoke();

            var failuresTime = failuresRead is null ? TimeSpan.Zero : await failuresRead.WaitAsync(first.CancellationToken);
            var total = Stopwatch.GetElapsedTime(readStarted);
            if (total > ReadLockWaitTally.SlowReadThreshold)
            {
                static long Ms(TimeSpan t) => (long)t.TotalMilliseconds;
                /* #11664: the archive files the scan's plan kept, as the one-window line carries them (#11657). */
                var archiveFiles = plan.DescribeArchiveFiles();
                AppLogger.Info("DuckDbFactCollector",
                    string.Create(System.Globalization.CultureInfo.InvariantCulture,
                        $"Plan regression cost read for two windows took {Ms(total)} ms for {first.ServerName} (server {first.ServerId}): one scan" +
                        $"{(archiveFiles.Length == 0 ? "" : $" (archive files kept: {archiveFiles})")}, " +
                        $"{(overlap is null ? "" : "failures read for both windows " + Ms(failuresTime) + " ms, ")}statement {Ms(time.Statement)} ms for {firstRows.Count} and {secondRows.Count} rows (read lock wait {Ms(time.Wait)} ms), " +
                        $"longest single read lock hold {Ms(time.Held)} ms{DescribeFirstBatch(time.FirstBatch)}{textLookup.Describe()}"));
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
               the abandonment of the call's token, so what the wait throws is that abandonment and nothing else. The gate is let go on
               every exit, once this call's holds are over: a call that is abandoned ends while its failures read may still hold the
               store until its next cancellation point, and the gate is let go when that read ends, so a second compare's holds never open
               beside it and the most holds open at once stays at two. */
            try
            {
                if (failuresRead is not null) await failuresRead.WaitAsync(first.CancellationToken);
            }
            finally
            {
                if (gateTaken)
                {
                    if (failuresRead is { IsCompleted: false } holding)
                    {
                        _ = holding.ContinueWith(
                            static (_, taken) => ((SemaphoreSlim)taken!).Release(), gate, CancellationToken.None,
                            TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
                    }
                    else
                    {
                        gate!.Release();
                    }
                }
            }
        }
    }

    /// <summary>
    /// Keeps the bounds of every derived file the plan's source build will read (#11484), before the compare's first hold opens. The
    /// bounds are kept for each file's path, length and write time, so a build whose files are unchanged reads none. A hot-only plan
    /// reads no derived file. A file the archive pass removes or replaces under the read is skipped, and the hold that needs it reads its
    /// bounds. Any other fault ends the compare's read as a fault of the id bounds read beside it does: the compare's catch reports it,
    /// and each window's own read runs.
    /// </summary>
    private async Task WarmDerivedBoundsBeforeHoldsAsync(ArchiveReadPlan plan, CancellationToken cancellationToken)
    {
        if (plan.IsHot("query_store_stats") || string.IsNullOrEmpty(_duckDb.ArchivePath)) return;
        await QueryStoreDerivedFiles.WarmBoundsAsync(_duckDb.ArchivePath, logger: null, cancellationToken);
    }

    /// <summary>
    /// The log line's account of how the first hold was priced (#9994), so a slow hold can be read without a replica: the rows the
    /// database list returned, the cost for each row the estimate used, the estimated hold and the first hold's actual time. Empty when
    /// the read priced no hold.
    /// </summary>
    internal static string DescribeFirstBatch(FirstBatchPricing? pricing)
    {
        if (pricing is not { } p) return "";
        static long Ms(TimeSpan t) => (long)t.TotalMilliseconds;
        var scaled = p.PriceFactor > 1.0 ? string.Create(System.Globalization.CultureInfo.InvariantCulture, $" times a price factor of {p.PriceFactor:0.00}") : "";
        return string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $", first hold priced from {p.ListedRows} listed rows at {PlanRegressionStatementRowMicroseconds:0.00} microseconds a row plus {Ms(PlanRegressionStatementFixedCost)} ms{scaled}: " +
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

    /// <summary>
    /// The least CPU, in microseconds, a query's Regular rows in the window must add up to for the one-window cost read to list its
    /// database (#11174): the statement's 10 s floor on the latest plan's total CPU (<c>latest_total_cpu_us &gt;= 10000000</c> in
    /// <c>candidates</c>) less a tenth of a percent. The sum over every row of a query (each interval's re-collections included, the
    /// avg_cpu_time_us times execution_count of each) is never below the total over the newest row of each interval of any one of its
    /// plans, because no term is negative, so a query under it has no plan that reaches the floor. The tenth of a percent keeps a query
    /// the statement's own double sums put at the floor from falling under it by a rounding.
    /// </summary>
    internal const double PlanRegressionPriceableCpuMicroseconds = 9_990_000;

    /// <summary>
    /// The databases that hold Regular runs inside the cost statement's window, for the pass that reads them in turn (#9353). It is
    /// read under its own short hold of the store's read lock.
    /// <para>
    /// With <paramref name="priceableCpu"/> (#11174, the one-window cost read) it lists only the databases that hold a query the
    /// statement can return a row for: one with two distinct non-NULL plan hashes, as the statement's first step (<c>multi_plan</c>)
    /// keeps, a non-NULL query_id, as its join needs, and Regular rows whose CPU adds up to <paramref name="priceableCpu"/> or more
    /// (<see cref="PlanRegressionPriceableCpuMicroseconds"/>). Every other database returns no row, so it takes no hold. Each listed
    /// database keeps the count of every Regular row it holds in the window, as the plain list gives it.
    /// </para>
    /// </summary>
    internal static async Task<List<PlanRegressionDatabase>> ReadPlanRegressionDatabasesAsync(
        DuckDBConnection connection, AnalysisContext context, ArchiveReadPlan plan, PlanRegressionCostWindow? window = null,
        QueryStoreReducedSource? source = null, double? priceableCpu = null, bool failures = false)
    {
        var scan = window ?? PlanRegressionCostWindow.Exact(context);
        var databases = new List<PlanRegressionDatabase>();
        using var cmd = connection.CreateCommand();
        /* #11484: with failures the list counts the rows that are not Regular, the rows the failure read's statement reads. */
        var executionType = failures ? "<>" : "=";
        cmd.CommandText = priceableCpu is null
            ? $@"
SELECT database_name, count(*)
FROM /*QSS*/v_query_store_stats
WHERE server_id = $1
AND   execution_type_desc {executionType} 'Regular'
AND   last_execution_time >= $2
AND   collection_time <= $3
AND   database_name IS NOT NULL
GROUP BY database_name
ORDER BY database_name"
            : @"
WITH query_keys AS
(
    SELECT
        database_name,
        count(*) AS row_count,
        coalesce(min(query_plan_hash) <> max(query_plan_hash), false)
        AND query_id IS NOT NULL
        AND coalesce(sum(avg_cpu_time_us::DOUBLE * execution_count), 0) >= $4 AS priceable
    FROM /*QSS*/v_query_store_stats
    WHERE server_id = $1
    AND   execution_type_desc = 'Regular'
    AND   last_execution_time >= $2
    AND   collection_time <= $3
    AND   database_name IS NOT NULL
    GROUP BY database_name, query_id, replica_role
)
SELECT database_name, sum(row_count)::BIGINT
FROM query_keys
GROUP BY database_name
HAVING bool_or(priceable)
ORDER BY database_name";
        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = scan.ScanStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = scan.ScanEnd });
        if (priceableCpu is double floor) cmd.Parameters.Add(new DuckDBParameter { Value = floor });
        if (source is not null) cmd.CommandText = source.Apply(cmd, cmd.CommandText);
        cmd.CommandText = plan.Apply(cmd.CommandText, scan.ScanStart);
        using var reader = await cmd.ExecuteProfiledReaderAsync("plan-regression-databases", context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            databases.Add(new PlanRegressionDatabase(reader.GetString(0), Convert.ToInt64(reader.GetValue(1))));
        }
        return databases;
    }
}
