/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Per-day per-plan totals of <c>collect.query_store_interval_latest</c> (<c>collect.plan_regression_daily</c>, #5448, #5812),
/// which PLAN_REGRESSION reads for built days, open days included as partial builds below a watermark.
///
/// <para>A row's day is the day of <c>last_execution_time</c> (naive UTC), the column the read's window filters on.</para>
///
/// <para>A whole build is valid while <c>built_seq = late_seq</c>. A partial one covers rows with
/// <c>first_execution_time</c> below <c>built_through</c>, is valid while <c>partial_seq = late_seq</c> and leaves
/// <c>built_seq</c> NULL, so older code reads that day live. A late row moves <c>late_seq</c> and invalidates either kind.</para>
/// </summary>
public static class PlanRegressionDaily
{
    /// <summary>The per-day totals table, as its siblings spell theirs (<c>QueryStoreTextStore.TableName</c>).</summary>
    public const string TableName = "collect.plan_regression_daily";

    /// <summary>The builder's per-day stamps: one row per server and built day, with the sequences that say whether the day's
    /// build is valid and <c>rehash_due</c> (V330).</summary>
    public const string BuiltTableName = "collect.plan_regression_daily_built";

    /// <summary>The window PLAN_REGRESSION describes, in days; also how far back the builder fills closed days.</summary>
    public const int WindowDays = 14;

    /// <summary>Days of clock skew between a monitored server and the collector that the closing of a day tolerates.</summary>
    public const int PlanRegressionSkewMarginDays = 1;

    /// <summary>
    /// #11358, #11416: how far before an as-of end a built day must close for its totals to match what the store held then:
    /// the larger of the skew margin and <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/>, which covers a full-day Query
    /// Store interval. Readers never take more than this (<see cref="QueryStoreRegressionBaseline.WholeMarginFor"/>).
    /// </summary>
    public static readonly TimeSpan AsOfWholeMargin =
        TimeSpan.FromDays(PlanRegressionSkewMarginDays) > QueryStoreIntervalWide.PurgeEdgeMargin
            ? TimeSpan.FromDays(PlanRegressionSkewMarginDays)
            : QueryStoreIntervalWide.PurgeEdgeMargin;

    /// <summary>How many days back the hourly cleanup keeps built days: a day older than this can never be read, because
    /// the read's window is <see cref="WindowDays"/> and a row's day can be a day after the day of its first execution.
    /// V168's trigger clamps on the whole day 17 days back, one day wider, so it can mark every day this keeps (a late row
    /// for T-16 has its first execution on T-17).</summary>
    public const int MarkLateWindowDays = WindowDays + 2;

    /// <summary>The open days are built as partial days (#5812) up to <c>built_through</c>, this many hours before the current hour by the store's clock. It sits
    /// one hour under V185's trigger bound (<see cref="LateTriggerLagHours"/>), so a write whose transaction began up to an hour before a build still marks its
    /// day. It is three hours, not two, because the trigger compares the monitored server's clock with the store's: the interval that has just ended must stay
    /// above the watermark. A bigger skew or longer intervals fire the trigger on every apply and the open days read live, with no wrong number.</summary>
    public const int PartialWatermarkLagHours = 3;

    /// <summary>The late-row trigger's upper bound in hours before the current hour by the store's clock (V185): a write whose <c>first_execution_time</c> is
    /// below it marks its day and the next. V185's SQL interpolates this constant, and <see cref="PartialWatermarkLagHours"/> must stay at least one more (a pinned
    /// pair, #5812), or a write below the watermark could land without marking its day and be in neither the totals nor the live half. It is two hours because
    /// <c>first_execution_time</c> is the monitored server's clock: at one hour the just-ended 60-minute interval sat on the bound, so a store clock a second
    /// ahead fired the trigger on every apply.</summary>
    public const int LateTriggerLagHours = 2;

    /// <summary>The newest day the builder builds, in days after today: tomorrow, so a row of a server whose clock runs ahead,
    /// dated tomorrow with a first execution below the watermark, is in a built day and the live half of the read can start at
    /// the watermark (#5812). An interval spans at most a day, so no row dated later can start below it.</summary>
    public const int NewestBuiltDayAhead = 1;

    /// <summary>
    /// Builds one day of one server's totals, whole or partial (#5812), summed so days recombine exactly. $1 server_id, $2
    /// day D, $3 D + 1, $4 D - 1, $5 watermark (D + 1 for a whole day). The caller deletes the day's rows first, in the same
    /// transaction.
    ///
    /// <para>An interval spans at most a day, so the <c>first_execution_time &gt;= $4</c> bound is implied and kept for chunk
    /// exclusion. The sums are <c>numeric</c>, so average times count cannot overflow <c>bigint</c>.</para>
    /// </summary>
    public const string BuildDaySql = @"
WITH built AS
(
    INSERT INTO collect.plan_regression_daily
    (
        server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash,
        execs, cpu_us_sum, dur_us_sum, last_exec, is_forced_plan, force_failure_count, rowcount_sum, query_hash
    )
" + DayAggregateHead + DayAggregateTail + @"    RETURNING 1
)
SELECT count(*)::bigint FROM built;";

    /// <summary>The SELECT of <see cref="BuildDaySql"/> and <see cref="BuildSliceSql"/> up to the watermark bound, shared so the
    /// slice can never aggregate differently from the whole build (#9458). Parameters as <see cref="BuildDaySql"/>.</summary>
    private const string DayAggregateHead = @"    SELECT
        $1::integer, $2::date, l.database_name, l.query_id, l.plan_id, l.replica_role, l.query_plan_hash,
        SUM(l.execution_count),
        SUM(l.avg_cpu_time_us::numeric * l.execution_count),
        SUM(l.avg_duration_us::numeric * l.execution_count),
        MAX(l.last_execution_time),
        bool_or(l.is_forced_plan),
        MAX(l.force_failure_count),
        -- #5631: NULL when any interval of the day has no avg_rowcount, so a missing count never reads as a small one. COALESCE: a day whose execution counts are all NULL is 0, not NULL, so the daily read's COUNT(rowcount_sum) guard does not blank the whole plan.
        CASE WHEN COUNT(*) = COUNT(l.avg_rowcount) THEN COALESCE(SUM(l.avg_rowcount::numeric * l.execution_count), 0) END,
        -- #10262: the statement hash of the row's (query_id, plan_id, plan hash), the daily read's compare key (PlanRegressionDailyQueryHash). The unique
        -- key holds no statement hash, so a key that holds two (or a NULL beside one) is one row whose statement is unknown: NULL, never one of the two.
        CASE WHEN COUNT(l.query_hash) = COUNT(*) AND MIN(l.query_hash) = MAX(l.query_hash) THEN MIN(l.query_hash) END
    FROM collect.query_store_interval_latest AS l
    WHERE l.server_id = $1::integer
    AND   l.first_execution_time >= $4::timestamp
    AND   l.first_execution_time < $3::timestamp
    AND   l.first_execution_time < $5::timestamp
";

    /// <summary>The rest of the shared SELECT: the day's own bounds on <c>last_execution_time</c>, the collection bound and the
    /// grouping.</summary>
    private const string DayAggregateTail = @"    AND   l.last_execution_time >= $2::date
    AND   l.last_execution_time < $3::timestamp
    AND   l.collection_time >= $4::timestamp
    GROUP BY l.database_name, l.query_id, l.plan_id, l.replica_role, l.query_plan_hash
";

    /// <summary>
    /// Adds an advancing partial day's new rows to its stored totals (#9458) instead of rebuilding from midnight. As
    /// <see cref="BuildDaySql"/> plus <c>first_execution_time &gt;= $6</c>, the stored <c>built_through</c>.
    ///
    /// <para>Stored totals stay valid while <c>partial_seq = late_seq</c>, because V185's trigger moves <c>late_seq</c> on
    /// any write below the watermark (<see cref="PartialWatermarkLagHours"/>). The caller checks that in the same
    /// transaction.</para>
    ///
    /// <para>Sums stay NULL only when both sides are NULL, <c>rowcount_sum</c> is NULL when either is (#5631), and
    /// <c>last_exec</c> and <c>force_failure_count</c> take GREATEST.</para>
    /// </summary>
    public const string BuildSliceSql = @"
WITH merged AS
(
    INSERT INTO collect.plan_regression_daily AS t
    (
        server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash,
        execs, cpu_us_sum, dur_us_sum, last_exec, is_forced_plan, force_failure_count, rowcount_sum, query_hash
    )
" + DayAggregateHead + @"
    AND   l.first_execution_time >= $6::timestamp
" + DayAggregateTail + @"    ON CONFLICT (server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash)
    DO UPDATE SET
        execs = CASE WHEN t.execs IS NULL AND EXCLUDED.execs IS NULL THEN NULL ELSE COALESCE(t.execs, 0) + COALESCE(EXCLUDED.execs, 0) END,
        cpu_us_sum = CASE WHEN t.cpu_us_sum IS NULL AND EXCLUDED.cpu_us_sum IS NULL THEN NULL ELSE COALESCE(t.cpu_us_sum, 0) + COALESCE(EXCLUDED.cpu_us_sum, 0) END,
        dur_us_sum = CASE WHEN t.dur_us_sum IS NULL AND EXCLUDED.dur_us_sum IS NULL THEN NULL ELSE COALESCE(t.dur_us_sum, 0) + COALESCE(EXCLUDED.dur_us_sum, 0) END,
        last_exec = GREATEST(t.last_exec, EXCLUDED.last_exec),
        is_forced_plan = CASE WHEN t.is_forced_plan IS TRUE OR EXCLUDED.is_forced_plan IS TRUE THEN true
                              WHEN t.is_forced_plan IS NULL AND EXCLUDED.is_forced_plan IS NULL THEN NULL
                              ELSE false END,
        force_failure_count = GREATEST(t.force_failure_count, EXCLUDED.force_failure_count),
        rowcount_sum = t.rowcount_sum + EXCLUDED.rowcount_sum,
        -- #10262: the statement hash only when both sides hold the same one, as the whole build's pick over the union of their rows.
        query_hash = CASE WHEN t.query_hash = EXCLUDED.query_hash THEN t.query_hash END
    -- #11220: the table is partitioned by day, and RETURNING a system column (the old (t.xmax = 0)) is refused on a partitioned table. The new
    -- plans are counted by the caller as the day's row count after the upsert (DayRowCountSql), which needs no join of the written rows to the table.
    RETURNING 1
)
SELECT count(*)::bigint FROM merged;";

    /// <summary>The rows of one (server, day) in the totals, read in the transaction after a slice (#11220): the day's <c>source_rows</c>.
    /// A whole build records the rows it inserted into a day it had just emptied, and a slice only updates rows or inserts new plans, so
    /// this equals the stored count plus the new plans. $1 server_id, $2 day. An index scan on (server_id, day).</summary>
    public const string DayRowCountSql = @"
SELECT count(*)::bigint
FROM collect.plan_regression_daily
WHERE server_id = $1::integer
AND   day = $2::date;";

    /// <summary>The most builds of the plan's first queue (days never built, or whose <c>late_seq</c> moved) one tick runs. The first fill is 15 builds per
    /// server, so a store with many servers takes several ticks and a read takes unbuilt days live meanwhile. The second queue (advancing partial days) is capped
    /// separately (see <see cref="PlanSql"/>) so the open days never use up this one (#5812).</summary>
    public const int MaxBuildsPerTick = 120;

    /// <summary>The wall-clock budget of one tick: no new build starts once this much time has passed since the tick
    /// began. A build already running finishes (or hits its own timeout), so a tick can overrun by one build.</summary>
    public static readonly TimeSpan MaxTickDuration = TimeSpan.FromMinutes(10);

    /// <summary>The server-side <c>statement_timeout</c> each build's transaction runs under.</summary>
    public const int BuildStatementTimeoutSeconds = 60;

    /// <summary>The client-side deadline for each command: just above the server-side one, so the store's own cancel is the
    /// one that fires.</summary>
    private const int CommandTimeoutSeconds = BuildStatementTimeoutSeconds + 30;

    private static readonly string StatementTimeoutSql = $"SET LOCAL statement_timeout = '{BuildStatementTimeoutSeconds}s'";

    /// <summary>Makes sure the day has a built row, so the tick's transaction has a row to read <c>late_seq</c> from and to
    /// stamp. The trigger may have created it already (a late row marks its days), and then this does nothing. $1 server_id,
    /// $2 day.</summary>
    public const string EnsureBuiltSql = @"
INSERT INTO collect.plan_regression_daily_built (server_id, day)
VALUES ($1::integer, $2::date)
ON CONFLICT (server_id, day) DO NOTHING;";

    /// <summary>The day's <c>late_seq</c> read before the build and stamped after it, so a late apply during the build leaves
    /// the day invalid. Also the watermark (#5812): D + 1 day, or <see cref="PartialWatermarkLagHours"/> before the store's
    /// current hour, one clock with the trigger. $1 server_id, $2 day. Columns 3 to 5 let the build take the slice path
    /// (#9458).
    ///
    /// <para>A day marked <c>rehash_due</c> (#10262) is read without a lock and never takes the slice path, since its totals
    /// carry no statement hash.</para></summary>
    public static readonly string SeqSql = $@"
SELECT b.late_seq,
       LEAST(($2::date + 1)::timestamp, date_trunc('hour', now() AT TIME ZONE 'UTC') - interval '{PartialWatermarkLagHours} hours'),
       COALESCE(b.partial_seq = b.late_seq AND b.built_through IS NOT NULL AND b.built_seq IS DISTINCT FROM b.late_seq AND NOT b.rehash_due, false),
       b.built_through,
       COALESCE(b.source_rows, 0)
FROM collect.plan_regression_daily_built AS b
WHERE b.server_id = $1::integer
AND   b.day = $2::date;";

    /// <summary>Stamps a finished build. $1 server_id, $2 day, $3 the <c>late_seq</c> read before it, $4 built_at,
    /// $5 rows inserted, $6 watermark. A whole build stamps <c>built_seq</c>, a partial one <c>partial_seq</c> and
    /// <c>built_through</c> and clears <c>built_seq</c> (#5812), so older code reads it live.
    ///
    /// <para>On a <c>rehash_due</c> day (#10262) with no late apply past $3, the stamp moves <c>late_seq</c> so the blocks over
    /// the day are summed again with the statement hash. With a late apply, the day stays invalid and is rebuilt.</para></summary>
    public const string MarkBuiltSql = @"
UPDATE collect.plan_regression_daily_built
SET late_seq = CASE WHEN rehash_due AND late_seq = $3::bigint THEN late_seq + 1 ELSE late_seq END,
    built_seq = CASE WHEN $6::timestamp >= ($2::date + 1)::timestamp
                     THEN $3::bigint + CASE WHEN rehash_due AND late_seq = $3::bigint THEN 1 ELSE 0 END END,
    partial_seq = CASE WHEN $6::timestamp >= ($2::date + 1)::timestamp THEN NULL
                       ELSE $3::bigint + CASE WHEN rehash_due AND late_seq = $3::bigint THEN 1 ELSE 0 END END,
    built_through = CASE WHEN $6::timestamp >= ($2::date + 1)::timestamp THEN NULL ELSE $6::timestamp END,
    built_at = $4::timestamp,
    source_rows = $5::bigint,
    rehash_due = false
WHERE server_id = $1::integer
AND   day = $2::date;";

    /// <summary>Clears one (server, day) of totals before it is rebuilt: <see cref="BuildDaySql"/> inserts, and the unique
    /// index would refuse a second build. $1 server_id, $2 day.</summary>
    public const string DeleteDaySql = @"
DELETE FROM collect.plan_regression_daily
WHERE server_id = $1::integer
AND   day = $2::date;";

    /// <summary>One builder per server at a time: a transaction-scoped advisory lock keyed by the server. False means
    /// another builder (a second service, or a tick that overran) holds it, and this one skips the item. $1 server_id.</summary>
    public const string LockSql = @"
SELECT pg_try_advisory_xact_lock(hashtextextended('plan_regression_daily:' || $1::integer::text, 0));";

    /// <summary>
    /// The built days the PLAN_REGRESSION read may use (#5448). $1 server_id, $2 the window's day-aligned start. A day is
    /// valid when its build saw every late row and <c>day &gt;= filled_since::date + 1</c> (the first day may be partial).
    /// Runs in the same REPEATABLE READ transaction as the daily read. Empty or failed means the exact-bound statement. The
    /// second column is the watermark, NULL for a whole build and <c>built_through</c> for a partial one (#5812).
    /// </summary>
    public const string BuiltDaysSql = @"
SELECT b.day, CASE WHEN b.built_seq = b.late_seq THEN NULL ELSE b.built_through END
FROM collect.plan_regression_daily_built AS b
JOIN collect.query_store_interval_latest_coverage AS c
  ON c.server_id = b.server_id
WHERE b.server_id = $1::integer
AND   b.day >= $2::date
AND   (b.built_seq = b.late_seq OR (b.partial_seq = b.late_seq AND b.built_through IS NOT NULL))
AND   b.day >= c.filled_since::date + 1
ORDER BY b.day;";

    /// <summary>The servers the builder works for: the enabled ones with an interval coverage claim and no pending batch (a
    /// pending batch means some raw rows are not yet applied, so the day's totals could not be trusted). The first CTE of
    /// <see cref="PlanSql"/>, <see cref="AdvanceIdleSql"/> and <see cref="StampTomorrowSql"/>.</summary>
    private const string BuilderServersSql = @"
    SELECT c.server_id, c.filled_since
    FROM collect.query_store_interval_latest_coverage AS c
    JOIN collect.servers AS sv ON sv.server_id = c.server_id
    WHERE sv.is_enabled
    AND   NOT EXISTS (SELECT 1 FROM collect.query_store_interval_latest_pending AS p WHERE p.server_id = c.server_id)";

    /// <summary>An EXISTS over the interval rows of server <paramref name="server"/> dated <paramref name="day"/> (by
    /// <c>last_execution_time</c>) whose first execution is in [<paramref name="from"/>, <paramref name="below"/>): the rows a
    /// build of that day would add. A probe of the (server, first execution) index over that span only.</summary>
    private static string RowsInSpan(string server, string day, string from, string below) => $@"EXISTS (SELECT 1 FROM collect.query_store_interval_latest AS l
                   WHERE l.server_id = {server}
                   AND   l.first_execution_time >= {from}
                   AND   l.first_execution_time < {below}
                   AND   l.last_execution_time >= {day}
                   AND   l.last_execution_time < ({day} + 1)::timestamp)";

    /// <summary>
    /// The builds due now, in three queues (#5812). $1 now, $2 the first queue's cap.
    ///
    /// <para>Queue 1: days with no valid build, never built first, then oldest build, then newest day. Oldest build comes
    /// before newest day so constantly invalidated open days cannot keep a closed day out of the cap.</para>
    ///
    /// <para>Queue 2: valid partial days whose watermark can advance with rows to add, capped by builder servers.</para>
    ///
    /// <para>Queue 3: days marked <c>rehash_due</c> (#10262), round-robin across servers, in what queue 1 leaves and last,
    /// so the time budget cuts them first. They stay valid while waiting. A marked partial day is here and is rebuilt
    /// from midnight (<see cref="SeqSql"/>). The third column marks this queue so a failing server is skipped for the tick.</para>
    /// </summary>
    public static readonly string PlanSql = $@"
WITH s AS
(
{BuilderServersSql}
),
days AS
(
    SELECT s.server_id, d.day, b.built_at, b.built_through,
           COALESCE(b.built_seq = b.late_seq, false) AS is_whole,
           COALESCE(b.partial_seq = b.late_seq AND b.built_through IS NOT NULL, false) AS is_partial,
           COALESCE(b.rehash_due, false) AS rehash_due,
           LEAST((d.day + 1)::timestamp, date_trunc('hour', $1::timestamp) - interval '{PartialWatermarkLagHours} hours') AS through_now
    FROM s
    CROSS JOIN LATERAL
    (
        SELECT g::date AS day
        FROM generate_series(($1::timestamp::date - {WindowDays})::timestamp, ($1::timestamp::date + {NewestBuiltDayAhead})::timestamp, interval '1 day') AS g
    ) AS d
    LEFT JOIN collect.plan_regression_daily_built AS b
      ON b.server_id = s.server_id AND b.day = d.day
    WHERE d.day >= s.filled_since::date + 1
),
due AS
(
    SELECT x.server_id, x.day, 1 AS queue, row_number() OVER (ORDER BY x.built_at ASC NULLS FIRST, x.day DESC, x.server_id) AS slot
    FROM days AS x
    WHERE NOT x.is_whole
    AND   NOT x.is_partial
    AND   CASE WHEN x.day <= $1::timestamp::date THEN true
               ELSE {RowsInSpan("x.server_id", "x.day", "(x.day - 1)::timestamp", "x.through_now")} END

    UNION ALL

    SELECT x.server_id, x.day, 2 AS queue, row_number() OVER (ORDER BY x.built_at, x.server_id, x.day) AS slot
    FROM days AS x
    WHERE NOT x.is_whole
    AND   x.is_partial
    AND   NOT x.rehash_due
    AND   x.built_through < x.through_now
    AND   {RowsInSpan("x.server_id", "x.day", "x.built_through", "x.through_now")}

    UNION ALL

    SELECT r.server_id, r.day, 3 AS queue, row_number() OVER (ORDER BY r.server_rank, r.server_id) AS slot
    FROM
    (
        SELECT x.server_id, x.day, row_number() OVER (PARTITION BY x.server_id ORDER BY x.day DESC) AS server_rank
        FROM days AS x
        WHERE x.rehash_due
        AND   (x.is_whole OR x.is_partial)
    ) AS r
)
SELECT due.server_id, due.day, due.queue = 3
FROM due
WHERE due.slot <= CASE WHEN due.queue = 1 THEN $2::integer
                       WHEN due.queue = 3 THEN $2::integer - (SELECT count(*) FROM due AS q1 WHERE q1.queue = 1)
                       ELSE (SELECT count(*) FROM s) END
ORDER BY due.queue, due.slot;";

    /// <summary>
    /// Advances the watermark of valid partial days with nothing to add, without a build (#5812), so an idle server's day
    /// does not hold the read's live floor down. A day whose watermark reaches next midnight is stamped whole. A row written
    /// after this snapshot moves <c>late_seq</c>, so the day fails the recheck or is left stale. Returns the days advanced.
    /// </summary>
    public static readonly string AdvanceIdleSql = $@"
WITH s AS
(
{BuilderServersSql}
),
w AS
(
    SELECT date_trunc('hour', now() AT TIME ZONE 'UTC') - interval '{PartialWatermarkLagHours} hours' AS w
)
UPDATE collect.plan_regression_daily_built AS b
SET built_seq = CASE WHEN w.w >= (b.day + 1)::timestamp THEN b.partial_seq END,
    partial_seq = CASE WHEN w.w >= (b.day + 1)::timestamp THEN NULL ELSE b.partial_seq END,
    built_through = CASE WHEN w.w >= (b.day + 1)::timestamp THEN NULL ELSE w.w END
FROM s, w
WHERE b.server_id = s.server_id
AND   b.partial_seq = b.late_seq
AND   b.built_seq IS DISTINCT FROM b.late_seq
AND   b.built_through < LEAST((b.day + 1)::timestamp, w.w)
AND   NOT {RowsInSpan("b.server_id", "b.day", "b.built_through", "LEAST((b.day + 1)::timestamp, w.w)")};";

    /// <summary>
    /// Stamps tomorrow built with no totals through the current watermark (#5812), so the read's live floor is not today's
    /// midnight. It writes only while the row still holds the <c>late_seq</c> this snapshot saw and has no valid build, so a
    /// later write or another builder's commit is not overwritten. $1 now. Returns the days stamped.
    /// </summary>
    public static readonly string StampTomorrowSql = $@"
WITH s AS
(
{BuilderServersSql}
),
t AS
(
    SELECT ($1::timestamp::date + {NewestBuiltDayAhead}) AS day,
           LEAST(($1::timestamp::date + {NewestBuiltDayAhead} + 1)::timestamp,
                 date_trunc('hour', now() AT TIME ZONE 'UTC') - interval '{PartialWatermarkLagHours} hours') AS w
)
INSERT INTO collect.plan_regression_daily_built AS b
    (server_id, day, late_seq, built_seq, partial_seq, built_through, built_at, source_rows)
SELECT s.server_id, t.day, COALESCE(o.late_seq, 0),
       CASE WHEN t.w >= (t.day + 1)::timestamp THEN COALESCE(o.late_seq, 0) END,
       CASE WHEN t.w >= (t.day + 1)::timestamp THEN NULL ELSE COALESCE(o.late_seq, 0) END,
       CASE WHEN t.w >= (t.day + 1)::timestamp THEN NULL ELSE t.w END,
       $1::timestamp, 0
FROM s
CROSS JOIN t
LEFT JOIN collect.plan_regression_daily_built AS o
  ON o.server_id = s.server_id AND o.day = t.day
WHERE t.day >= s.filled_since::date + 1
AND   NOT COALESCE(o.built_seq = o.late_seq OR (o.partial_seq = o.late_seq AND o.built_through IS NOT NULL), false)
AND   NOT EXISTS (SELECT 1 FROM collect.plan_regression_daily AS p WHERE p.server_id = s.server_id AND p.day = t.day)
AND   NOT {RowsInSpan("s.server_id", "t.day", "(t.day - 1)::timestamp", "t.w")}
ON CONFLICT (server_id, day) DO UPDATE
SET built_seq = EXCLUDED.built_seq,
    partial_seq = EXCLUDED.partial_seq,
    built_through = EXCLUDED.built_through,
    built_at = EXCLUDED.built_at,
    source_rows = 0
WHERE b.late_seq = EXCLUDED.late_seq
AND   NOT COALESCE(b.built_seq = b.late_seq OR (b.partial_seq = b.late_seq AND b.built_through IS NOT NULL), false);";

    /// <summary>
    /// Removes the expired built rows (days older than <see cref="MarkLateWindowDays"/>, and every row of a server that is not enabled) and returns their keys.
    /// $1 now (timestamp). The first of two cleanup steps, see <see cref="GcTotalsSql"/> for the second.
    /// </summary>
    public static readonly string GcBuiltSql = $@"
DELETE FROM collect.plan_regression_daily_built
WHERE day < ($1::timestamp - interval '{MarkLateWindowDays} days')::date
   OR server_id NOT IN (SELECT server_id FROM collect.servers WHERE is_enabled)
RETURNING server_id, day;";

    /// <summary>
    /// Removes one expired (server, day) of totals by index probe: $1 server_id, $2 day. The cleanup deletes the built rows
    /// first, then each returned key, in one transaction, because a single delete or join scans every totals row. This
    /// relies on every totals day having a built row, which <see cref="BuildDayAsync"/> keeps true.
    /// </summary>
    public const string GcTotalsSql = @"
DELETE FROM collect.plan_regression_daily
WHERE server_id = $1::integer
AND   day = $2::date;";

    /// <summary>One valid built day as the read sees it (#5812): its totals cover the day's rows whose
    /// <c>first_execution_time</c> is below <paramref name="Through"/>. NULL (a build made before V185) is the whole day.</summary>
    public readonly record struct BuiltDay(DateOnly Day, DateTime? Through)
    {
        /// <summary>The watermark with NULL read as the whole day: the next midnight, above every first execution of a row
        /// of the day.</summary>
        public DateTime ThroughOrDayEnd =>
            DateTime.SpecifyKind(Through ?? Day.AddDays(1).ToDateTime(TimeOnly.MinValue), DateTimeKind.Unspecified);
    }

    /// <summary>One planned build. <paramref name="Rehash"/> is true for a day of <see cref="PlanSql"/>'s third queue, a valid day V330
    /// marked for a rebuild with the statement hash (#10262).</summary>
    public readonly record struct Build(int ServerId, DateOnly Day, bool Rehash = false);

    /// <summary>What one tick did. <paramref name="Skipped"/> counts items another builder held the server's lock for. <paramref name="Advanced"/> counts partial
    /// days whose watermark moved without a build (<see cref="AdvanceIdleSql"/>), <paramref name="Stamped"/> the tomorrows stamped with no totals
    /// (<see cref="StampTomorrowSql"/>), <paramref name="BlocksBuilt"/>, <paramref name="BlocksSkipped"/>, <paramref name="BlocksFailed"/> and
    /// <paramref name="BlocksRemoved"/> the block step's counts (<see cref="PlanRegressionBlock"/>, #9225). None changes the other counts.</summary>
    public readonly record struct TickResult(int Built, int Failed, int Skipped, long DaysRemoved, int Deferred = 0, int Advanced = 0, int Stamped = 0, int BlocksBuilt = 0, int BlocksSkipped = 0, int BlocksFailed = 0, int BlocksRemoved = 0);

    private static DateTime Unspecified(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    /// <summary>The builds due at <paramref name="nowUtc"/>: <see cref="PlanSql"/>'s first queue (at most
    /// <see cref="MaxBuildsPerTick"/>), then its second (at most the number of builder servers).</summary>
    public static async Task<IReadOnlyList<Build>> PlanBuildsAsync(
        NpgsqlConnection connection, DateTime nowUtc, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var builds = new List<Build>();
        await using var command = new NpgsqlCommand(PlanSql, connection) { CommandTimeout = CommandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(nowUtc) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = MaxBuildsPerTick });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            builds.Add(new Build(reader.GetInt32(0), reader.GetFieldValue<DateOnly>(1), reader.GetBoolean(2)));
        }

        return builds;
    }

    /// <summary>The two stamps that are not builds (#5812), in this order: <see cref="AdvanceIdleSql"/>, then
    /// <see cref="StampTomorrowSql"/>. Each is one statement in its own transaction. Returns how many days each stamped.</summary>
    public static async Task<(int Advanced, int Stamped)> StampWithoutBuildAsync(
        NpgsqlConnection connection, DateTime nowUtc, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        int advanced;
        await using (var advance = new NpgsqlCommand(AdvanceIdleSql, connection) { CommandTimeout = CommandTimeoutSeconds })
        {
            advanced = await advance.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var stamp = new NpgsqlCommand(StampTomorrowSql, connection) { CommandTimeout = CommandTimeoutSeconds };
        stamp.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(nowUtc) });
        var stamped = await stamp.ExecuteNonQueryAsync(cancellationToken);
        return (advanced, stamped);
    }

    /// <summary>Removes the expired days and the days of servers that are not enabled from both tables, in ONE transaction
    /// (the totals and their built rows never disagree about which days exist); returns how many built (server, day) rows
    /// went. The built rows go first and name the totals to remove (<see cref="GcTotalsSql"/>).</summary>
    public static async Task<long> GcAsync(NpgsqlConnection connection, DateTime nowUtc, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        var expired = new List<(int ServerId, DateOnly Day)>();
        await using (var command = new NpgsqlCommand(GcBuiltSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(nowUtc) });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                expired.Add((reader.GetInt32(0), reader.GetFieldValue<DateOnly>(1)));
            }
        }

        foreach (var (serverId, day) in expired)
        {
            await using var totals = new NpgsqlCommand(GcTotalsSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds };
            AddServerDay(totals, serverId, day);
            await totals.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
        return expired.Count;
    }

    /// <summary>
    /// Builds one (server, day) in one transaction under the server's advisory lock (null when another builder holds it):
    /// reads <c>late_seq</c>, adds a slice (#9458) or deletes and reinserts, then stamps that sequence. A late apply during
    /// the build leaves the day due again, never a wrong total. Returns the rows in the day's totals (#11220), or null.
    /// </summary>
    /// <param name="afterSeqRead">A test seam called between reading the sequence and aggregating. Null in the service.</param>
    public static async Task<long?> BuildDayAsync(
        NpgsqlConnection connection, int serverId, DateOnly day, DateTime nowUtc, CancellationToken cancellationToken,
        Func<CancellationToken, Task>? afterSeqRead = null)
    {
        ArgumentNullException.ThrowIfNull(connection);

        await using (var ensure = new NpgsqlCommand(EnsureBuiltSql, connection) { CommandTimeout = CommandTimeoutSeconds })
        {
            AddServerDay(ensure, serverId, day);
            await ensure.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        await using (var timeout = new NpgsqlCommand(StatementTimeoutSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            await timeout.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var @lock = new NpgsqlCommand(LockSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            @lock.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            if (!(bool)(await @lock.ExecuteScalarAsync(cancellationToken))!)
            {
                await transaction.RollbackAsync(cancellationToken);
                return null;
            }
        }

        long seq;
        DateTime builtThrough;
        bool validPartial;
        DateTime? storedThrough;
        await using (var read = new NpgsqlCommand(SeqSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            AddServerDay(read, serverId, day);
            await using var seqReader = await read.ExecuteReaderAsync(cancellationToken);
            if (!await seqReader.ReadAsync(cancellationToken))
            {
                throw new InvalidOperationException(
                    $"The built row for server {serverId} day {day:yyyy-MM-dd} is gone, so the build is rolled back.");
            }

            seq = seqReader.GetInt64(0);
            builtThrough = seqReader.GetDateTime(1);
            validPartial = seqReader.GetBoolean(2);
            storedThrough = seqReader.IsDBNull(3) ? null : seqReader.GetDateTime(3);
        }

        if (afterSeqRead is not null)
        {
            await afterSeqRead(cancellationToken);
        }

        long sourceRows;
        var dayStart = day.ToDateTime(TimeOnly.MinValue);

        /* #9458: a valid partial day that advances adds the rows from its stored watermark up to the new one. The stored
           totals cover every row below that watermark and no write to such a row can have landed without moving late_seq
           (BuildSliceSql), which is the equality SeqSql just read in this transaction, so a day invalidated after it was
           planned takes the whole build below. Every other day, the first build, a late-marked or closing day, is deleted and
           built from scratch. The closing tick (the watermark reaches the next midnight) is whole on purpose (#9458): the
           day's permanent totals are built from the source once, so drift from a write the trigger does not see (a DELETE)
           cannot outlive the open day. */
        if (validPartial && storedThrough is { } sliceFrom && sliceFrom < builtThrough && builtThrough < dayStart.AddDays(1))
        {
            await using var slice = new NpgsqlCommand(BuildSliceSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds };
            AddBuildBounds(slice, serverId, day, dayStart, builtThrough);
            slice.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(sliceFrom) });
            await slice.ExecuteNonQueryAsync(cancellationToken);

            /* #11220: the day's rows after the upsert, which is what the stored count plus the new plans was. The partitioned table cannot
               return the insert-or-update flag, and joining the written rows back to the day on its nullable key is rows times rows. */
            await using var count = new NpgsqlCommand(DayRowCountSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds };
            AddServerDay(count, serverId, day);
            sourceRows = Convert.ToInt64(await count.ExecuteScalarAsync(cancellationToken));
        }
        else
        {
            await using (var delete = new NpgsqlCommand(DeleteDaySql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
            {
                AddServerDay(delete, serverId, day);
                await delete.ExecuteNonQueryAsync(cancellationToken);
            }

            await using var insert = new NpgsqlCommand(BuildDaySql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds };
            AddBuildBounds(insert, serverId, day, dayStart, builtThrough);
            sourceRows = Convert.ToInt64(await insert.ExecuteScalarAsync(cancellationToken));
        }

        await using (var mark = new NpgsqlCommand(MarkBuiltSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            AddServerDay(mark, serverId, day);
            mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = seq });
            mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(nowUtc) });
            mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = sourceRows });
            mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(builtThrough) });

            /* The built row is made before the transaction (see EnsureBuiltSql), so a second service's cleanup can remove it
               in between, for a server that was just disabled. Then the stamp updates nothing, and committing would leave
               totals no built row owns, which the cleanup (driven by built rows) would never remove. Throwing rolls the
               build back; the tick logs a failed build and the next tick plans it again. */
            if (await mark.ExecuteNonQueryAsync(cancellationToken) != 1)
            {
                throw new InvalidOperationException(
                    $"The built row for server {serverId} day {day:yyyy-MM-dd} is gone, so the build is rolled back.");
            }
        }

        await transaction.CommitAsync(cancellationToken);
        return sourceRows;
    }

    /// <summary>Binds $1 to $5 of <see cref="BuildDaySql"/> and <see cref="BuildSliceSql"/>.</summary>
    private static void AddBuildBounds(NpgsqlCommand command, int serverId, DateOnly day, DateTime dayStart, DateTime watermark)
    {
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = day });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(dayStart.AddDays(1)) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(dayStart.AddDays(-1)) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(watermark) });
    }

    private static void AddServerDay(NpgsqlCommand command, int serverId, DateOnly day)
    {
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = day });
    }

    /// <summary>
    /// One maintenance tick, the hourly store-maintenance tick's seventh tenant (#5448): remove expired days, advance idle partial days and stamp tomorrow without
    /// a build (#5812, <see cref="StampWithoutBuildAsync"/>), plan, then build each item in its own transaction in the plan's order. A failed build is logged as a
    /// WARNING naming the server and day, and the day is planned again next tick. Once <see cref="MaxTickDuration"/> has passed no build starts and the rest are
    /// reported as deferred.
    /// </summary>
    public static Task<TickResult> RunTickAsync(NpgsqlDataSource dataSource, DateTime nowUtc, ILogger logger, CancellationToken cancellationToken)
    {
        var clock = Stopwatch.StartNew();
        return RunTickAsync(dataSource, nowUtc, logger, () => clock.Elapsed, cancellationToken);
    }

    /// <summary><see cref="RunTickAsync(NpgsqlDataSource, DateTime, ILogger, CancellationToken)"/> with the elapsed time since
    /// the tick began supplied by <paramref name="elapsed"/>, read before each build starts.</summary>
    public static async Task<TickResult> RunTickAsync(
        NpgsqlDataSource dataSource, DateTime nowUtc, ILogger logger, Func<TimeSpan> elapsed, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(elapsed);

        int built = 0, failed = 0, skipped = 0, started = 0;

        await using var connection = await dataSource.OpenConnectionAsync(StoreSessionNames.PlanRegression, cancellationToken);
        var removed = await GcAsync(connection, nowUtc, cancellationToken);
        var (advanced, stamped) = await StampWithoutBuildAsync(connection, nowUtc, cancellationToken);
        var plan = await PlanBuildsAsync(connection, nowUtc, cancellationToken);

        /* #10262: the servers one of whose marked days (queue 3) failed to build this tick. A server whose rebuilds keep failing would
           spend the time budget on a failure each turn of queue 3, every tick. Its other marked days wait for the next tick, as deferred,
           and the other servers' marked days are built. */
        var failedRehash = new HashSet<int>();
        foreach (var item in plan)
        {
            if (item.Rehash && failedRehash.Contains(item.ServerId))
            {
                continue;
            }

            if (elapsed() >= MaxTickDuration)
            {
                break;
            }

            started++;
            try
            {
                if (await BuildDayAsync(connection, item.ServerId, item.Day, nowUtc, cancellationToken) is null)
                {
                    skipped++;
                }
                else
                {
                    built++;
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failed++;
                if (item.Rehash)
                {
                    failedRehash.Add(item.ServerId);
                }

                logger.LogWarning(ex, "PLAN_REGRESSION daily totals: building server {ServerId} day {Day:yyyy-MM-dd} failed and is retried next tick (the day stays live for readers): {Message}",
                    item.ServerId, item.Day, ex.Message);
            }
        }

        var deferred = plan.Count - started;

        // The block pre-aggregate is a copy of the daily rows the builder just kept (#9225): a failure here costs the read its gain and nothing else,
        // so it is logged and never fails the tick or changes the day counts.
        var blockStep = new PlanRegressionBlock.BlockStepResult(0, 0, 0, 0);
        try
        {
            blockStep = await PlanRegressionBlock.RunStepAsync(connection, nowUtc, logger, elapsed, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning(ex, "PLAN_REGRESSION blocks: the block step failed and is retried next tick (the read uses the daily rows): {Message}", ex.Message);
        }

        var result = new TickResult(built, failed, skipped, removed, deferred, advanced, stamped, blockStep.Built, blockStep.Skipped, blockStep.Failed, blockStep.Removed);
        logger.LogInformation("PLAN_REGRESSION daily totals: built {Built}, failed {Failed}, skipped {Skipped}, deferred {Deferred}, advanced {Advanced} and stamped {Stamped} without a build, removed {Removed} day(s); blocks built {BlocksBuilt}, skipped {BlocksSkipped}, failed {BlocksFailed}, removed {BlocksRemoved}, {ElapsedMs} ms",
            built, failed, skipped, deferred, advanced, stamped, removed, blockStep.Built, blockStep.Skipped, blockStep.Failed, blockStep.Removed, (long)elapsed().TotalMilliseconds);
        return result;
    }
}
