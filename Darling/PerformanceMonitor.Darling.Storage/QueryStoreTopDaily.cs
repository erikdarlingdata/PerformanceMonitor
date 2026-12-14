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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Builds the per-(server, UTC day) summary of <c>collect.query_store_interval_wide</c> into
/// <c>collect.query_store_top_daily</c> (#5094), the table <c>get_query_store_top</c>'s long windows will read whole
/// days from.
///
/// <para><b>The summary is APPROXIMATE by design.</b> It stores exactly recombinable parts (row counts, sums, the
/// counts of non-NULL values behind each average, and V240's execution-weighted sums <c>sum(avg_x * execution_count)</c>),
/// so a built day reproduces the execution-weighted mean of the interval averages (#7169) and the sum of
/// <c>execution_count</c> for that day. The only approximation is staleness: a day is summarized
/// once it has ended, and a wide-table row that changes after that is missed (a backfill or a replayed batch into a
/// built day) or, for a row whose <c>collection_time</c> moves from day D to D+1 after D was built, counted in both
/// days. Rebuilding every day a second time, a day later, clears the second case, so the window in which a total can be
/// off is about one day. A build also drops a row whose <c>first_execution_time</c> is more than <see cref="SkewSlack"/>
/// past the end of its own day (see <see cref="BuildDaySql"/>), which takes a monitored server whose clock runs more than
/// an hour ahead of the collector's: one more case of the same approximation. A reader that uses this table says so in
/// its answer.</para>
///
/// <para><b>Two passes.</b> Pass 1 builds day D once D+1 00:00 plus <see cref="BuildAfter"/> has passed, so the
/// collector's catch-up has settled. Pass 2 rebuilds it once D+1 00:00 plus <see cref="FinalBuildAfter"/> has passed,
/// which is longer than any interval can span (<see cref="QueryStoreIntervalWide.IntervalSpanMargin"/>) plus the
/// longest catch-up (<see cref="WatermarkPolicy.MaxCatchup"/>), so no row can still move into or out of D by then.
/// A day first seen after that threshold has already passed (a store's first tick, or a long outage) is built once,
/// straight at pass 2: a pass 1 would only be redone a tick later.
/// <c>collect.query_store_top_daily_built</c> records which pass each day is at. A build is one transaction, so a reader never
/// sees a half-built day marked as built. Pass 1 deletes the day's rows and inserts them whole. Pass 2 of a day that has a
/// built row compares what the build would write with the stored rows and writes only the difference (<see cref="DiffDaySql"/>):
/// a day whose source did not change since pass 1 is not rewritten at all, keeps every row, and is recorded as final with its
/// <c>built_at</c> unchanged. <c>ObjectExecutionsDaily</c>, which copies from the summary rows alone and plans from <c>built_at</c>,
/// does not copy such a day again. <c>ObjectReferencesDaily</c> also plans from <c>built_at</c> and builds the day once more after
/// pass 2, because its build reads query text and object lists the summary does not hold.</para>
///
/// <para>The service is the only writer. One tick builds at most <see cref="MaxBuildsPerTick"/> (server, day) items,
/// newest day first, and stops starting new builds once <see cref="MaxTickDuration"/> has passed; what it did not reach
/// is reported as deferred and planned again next tick. A failing build is logged and skipped: the next tick plans it
/// again. Only enabled servers are planned, and only days from the day after the server's wide-table coverage claim
/// (<c>filled_since</c>), because the summary cannot speak for earlier days.</para>
/// </summary>
public static class QueryStoreTopDaily
{
    /// <summary>Pass 1 builds day D once D+1 00:00 plus this has passed.</summary>
    public static readonly TimeSpan BuildAfter = TimeSpan.FromHours(2);

    /// <summary>Pass 2 rebuilds day D once D+1 00:00 plus this has passed: the longest interval a row can span plus the
    /// longest catch-up, so nothing can still be moving into or out of D.</summary>
    public static readonly TimeSpan FinalBuildAfter = QueryStoreIntervalWide.IntervalSpanMargin + WatermarkPolicy.MaxCatchup;

    /// <summary>The most (server, day, pass) builds one tick runs.</summary>
    public const int MaxBuildsPerTick = 60;

    /// <summary>The wall-clock budget of one tick: no new build starts once this much time has passed since the tick
    /// began. A build already running finishes (or hits its own timeout), so a tick can overrun by one build.</summary>
    public static readonly TimeSpan MaxTickDuration = TimeSpan.FromMinutes(10);

    /// <summary>How far past the end of its own day a row's <c>first_execution_time</c> may sit and still be summarized
    /// into that day (see <see cref="BuildDaySql"/>).</summary>
    public static readonly TimeSpan SkewSlack = TimeSpan.FromHours(1);

    /// <summary><see cref="SkewSlack"/> as a Postgres interval literal.</summary>
    private static readonly string SkewSlackSql = $"interval '{(long)Math.Ceiling(SkewSlack.TotalMinutes)} minutes'";

    /// <summary>The server-side <c>statement_timeout</c> each build's transaction runs under.</summary>
    public const int BuildStatementTimeoutSeconds = 60;

    /// <summary>The client-side deadline for each command: just above the server-side one, so the store's own
    /// cancel is the one that fires.</summary>
    private const int CommandTimeoutSeconds = BuildStatementTimeoutSeconds + 30;

    private static readonly string StatementTimeoutSql = $"SET LOCAL statement_timeout = '{BuildStatementTimeoutSeconds}s'";

    /// <summary>Clears one (server, day) before it is rebuilt. $1 server_id, $2 day.</summary>
    public const string DeleteDaySql = @"
DELETE FROM collect.query_store_top_daily
WHERE server_id = $1
  AND day = $2;";

    /// <summary>The key columns of a summary row, in table order. A day holds one row for each distinct key (the unique index
    /// treats two NULLs as equal).</summary>
    private static readonly string[] KeyColumns =
    [
        "database_name", "query_id", "plan_id", "query_hash", "execution_type_desc", "replica_role", "module_name",
    ];

    /// <summary>The value columns of a summary row (everything but <c>server_id</c>, <c>day</c> and the key), in table order and in
    /// the order of <see cref="AggregateSelectSql"/>.</summary>
    private static readonly string[] ValueColumns =
    [
        "interval_rows", "execution_count_sum",
        "avg_duration_us_sum", "avg_duration_us_n",
        "avg_cpu_time_us_sum", "avg_cpu_time_us_n",
        "avg_logical_io_reads_sum", "avg_logical_io_reads_n",
        "avg_logical_io_writes_sum", "avg_logical_io_writes_n",
        "avg_physical_io_reads_sum", "avg_physical_io_reads_n",
        "avg_rowcount_sum", "avg_rowcount_n",
        "last_execution_time_max", "query_plan_hash_max", "first_execution_time_min",
        "avg_duration_us_wsum", "avg_cpu_time_us_wsum", "avg_logical_io_reads_wsum", "avg_logical_io_writes_wsum",
        "avg_physical_io_reads_wsum", "avg_rowcount_wsum",
    ];

    private static string Columns(string[] names, string prefix) => string.Join(", ", names.Select(name => prefix + name));

    /// <summary>The key of a row as one text, <c>ROW(key columns)::text</c>. A NULL renders as nothing and an empty string as
    /// <c>""</c>, and a value holding a comma, quote or parenthesis is quoted, so two keys give the same text exactly when every key
    /// column is equal (NULL equal to NULL). That makes the key joinable with a hash join, which an <c>IS NOT DISTINCT FROM</c>
    /// join on the nullable key columns is not.</summary>
    private static string KeyText(string prefix) => "ROW(" + Columns(KeyColumns, prefix) + ")::text";

    /// <summary>The aggregates of one day's build, one per <see cref="ValueColumns"/> entry and in the same order, each named for
    /// its column. Both the build and the difference build select this text, so the two cannot disagree about what a day holds.
    /// Every sum is over <c>numeric</c> (the averages are cast, a count is exact), so a sum does not depend on the order the rows are
    /// read in.</summary>
    private const string AggregateSelectSql = @"count(*) AS interval_rows, sum(w.execution_count) AS execution_count_sum,
        sum(w.avg_duration_us::numeric) AS avg_duration_us_sum, count(w.avg_duration_us) AS avg_duration_us_n,
        sum(w.avg_cpu_time_us::numeric) AS avg_cpu_time_us_sum, count(w.avg_cpu_time_us) AS avg_cpu_time_us_n,
        sum(w.avg_logical_io_reads::numeric) AS avg_logical_io_reads_sum, count(w.avg_logical_io_reads) AS avg_logical_io_reads_n,
        sum(w.avg_logical_io_writes::numeric) AS avg_logical_io_writes_sum, count(w.avg_logical_io_writes) AS avg_logical_io_writes_n,
        sum(w.avg_physical_io_reads::numeric) AS avg_physical_io_reads_sum, count(w.avg_physical_io_reads) AS avg_physical_io_reads_n,
        sum(w.avg_rowcount::numeric) AS avg_rowcount_sum, count(w.avg_rowcount) AS avg_rowcount_n,
        max(w.last_execution_time) AS last_execution_time_max, max(w.query_plan_hash) AS query_plan_hash_max, min(w.first_execution_time) AS first_execution_time_min,
        sum(w.avg_duration_us::numeric * w.execution_count) AS avg_duration_us_wsum, sum(w.avg_cpu_time_us::numeric * w.execution_count) AS avg_cpu_time_us_wsum,
        sum(w.avg_logical_io_reads::numeric * w.execution_count) AS avg_logical_io_reads_wsum, sum(w.avg_logical_io_writes::numeric * w.execution_count) AS avg_logical_io_writes_wsum,
        sum(w.avg_physical_io_reads::numeric * w.execution_count) AS avg_physical_io_reads_wsum, sum(w.avg_rowcount::numeric * w.execution_count) AS avg_rowcount_wsum";

    /// <summary>The rows one day's build reads and how it groups them: the wide table's rows of one server collected inside the day,
    /// bounded on <c>first_execution_time</c> (see <see cref="BuildDaySql"/>). $1 server_id, $2 day.</summary>
    private static readonly string WideSourceSql = $@"FROM collect.query_store_interval_wide AS w
    WHERE w.server_id = $1
      AND w.collection_time >= $2::timestamp
      AND w.collection_time < $2::timestamp + interval '1 day'
      AND w.first_execution_time >= $2::timestamp - {QueryStoreIntervalWide.PurgeEdgeMarginSql}
      AND w.first_execution_time < $2::timestamp + interval '1 day' + {SkewSlackSql}
    GROUP BY w.server_id, w.database_name, w.query_id, w.plan_id, w.query_hash, w.execution_type_desc, w.replica_role, w.module_name";

    /// <summary>
    /// Summarizes one (server, day) of the wide table and returns the number of wide rows it read. $1 server_id,
    /// $2 day (a <c>date</c>).
    /// <para>The <c>first_execution_time</c> range is for the <c>(server_id, first_execution_time)</c> btree and the
    /// unique key, neither of which serves <c>collection_time</c>; without it a build range-scans every row of the
    /// server from the floor up to now. The floor drops no row: every stored row has
    /// <c>first_execution_time &gt; collection_time - (IntervalSpanMargin + MaxCatchup)</c> (the argument is in
    /// <see cref="QueryStoreIntervalWide.PurgeEdgeMarginSql"/>'s summary, and the MCP read applies the same floor), so a
    /// row inside the day is inside the floor too. The upper edge, the day's end plus <see cref="SkewSlack"/>, drops only
    /// a row whose <c>first_execution_time</c> is more than that past its own <c>collection_time</c>, which needs a
    /// monitored server whose clock runs more than an hour ahead of the collector's; that is one more case of the
    /// summary's documented approximation.</para>
    /// </summary>
    public static readonly string BuildDaySql = $@"
WITH built AS
(
    INSERT INTO collect.query_store_top_daily
    (
        server_id, day, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, module_name,
        interval_rows, execution_count_sum,
        avg_duration_us_sum, avg_duration_us_n,
        avg_cpu_time_us_sum, avg_cpu_time_us_n,
        avg_logical_io_reads_sum, avg_logical_io_reads_n,
        avg_logical_io_writes_sum, avg_logical_io_writes_n,
        avg_physical_io_reads_sum, avg_physical_io_reads_n,
        avg_rowcount_sum, avg_rowcount_n,
        last_execution_time_max, query_plan_hash_max, first_execution_time_min,
        avg_duration_us_wsum, avg_cpu_time_us_wsum, avg_logical_io_reads_wsum, avg_logical_io_writes_wsum,
        avg_physical_io_reads_wsum, avg_rowcount_wsum
    )
    SELECT
        w.server_id, $2, w.database_name, w.query_id, w.plan_id, w.query_hash, w.execution_type_desc, w.replica_role, w.module_name,
        {AggregateSelectSql}
    {WideSourceSql}
    RETURNING interval_rows
)
SELECT COALESCE(sum(interval_rows), 0)::bigint, count(*)::bigint FROM built;";

    /// <summary>Records the build. $1 server_id, $2 day, $3 pass, $4 built_at, $5 source_rows.</summary>
    public const string UpsertBuiltSql = @"
INSERT INTO collect.query_store_top_daily_built (server_id, day, pass, built_at, source_rows)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (server_id, day) DO UPDATE
SET pass = EXCLUDED.pass,
    built_at = EXCLUDED.built_at,
    source_rows = EXCLUDED.source_rows;";

    /// <summary>The pass a (server, day) is recorded at, or no row when the day is not built. $1 server_id, $2 day.</summary>
    public const string ReadBuiltPassSql = @"
SELECT pass
FROM collect.query_store_top_daily_built
WHERE server_id = $1
  AND day = $2;";

    /// <summary>
    /// Records the pass of a day whose summary rows a difference build (<see cref="DiffDaySql"/>) found already equal to what a build
    /// would write. $1 server_id, $2 day, $3 pass, $4 source_rows. <c>built_at</c> stays: it is when the day's summary rows were last
    /// written. <c>ObjectExecutionsDaily</c> reads only the summary rows and copies a day again only when <c>built_at</c> is newer than
    /// the build it copied from, so an unchanged day is not copied again. <c>ObjectReferencesDaily</c> plans from <c>built_at</c> the same
    /// way and also builds a day at pass 2 once more, when its last build ran before pass 2 could have: its build reads query text and
    /// object lists the summary does not hold, so a day whose summary did not change can still have new references. <c>source_rows</c>
    /// is rewritten only when it differs from what the equal rows say.
    /// </summary>
    public const string MarkPassSql = @"
UPDATE collect.query_store_top_daily_built
SET pass = $3,
    source_rows = $4
WHERE server_id = $1
  AND day = $2
  AND (pass <> $3 OR source_rows <> $4);";

    /// <summary>
    /// The difference build: summarizes one (server, day) exactly as <see cref="BuildDaySql"/> does (the same aggregates over the same
    /// rows, <see cref="AggregateSelectSql"/> and <see cref="WideSourceSql"/>), then writes only what differs from the day's stored
    /// rows. $1 server_id, $2 day. It returns five counts: the summary rows computed, the wide rows they read, and the summary rows
    /// deleted, updated and inserted.
    ///
    /// <para><b>Why a difference and not a fingerprint.</b> A stored fingerprint of the wide rows (a count, the sum of
    /// <c>execution_count</c>, the newest <c>collection_time</c>) is not exact: the wide table's upsert takes a re-collected row whose
    /// <c>collection_time</c> is newer even when its <c>execution_count</c> is equal, so a row that is not the newest can change its
    /// averages with none of the three moving, and one row leaving the day while another with the same count enters leaves the count and
    /// the sum as they were. A hash of every column read is exact only up to a collision, costs a read of the same rows, and has to be
    /// taken in the snapshot of the build to be right. The summary the build computes is itself the exact fingerprint of the rows it read,
    /// and comparing it with the stored rows in the same statement, one snapshot, is exact by construction.</para>
    ///
    /// <para><b>How rows are matched.</b> The key has nullable columns, so a plain join would never match two NULLs and
    /// <c>IS NOT DISTINCT FROM</c> cannot be hashed. Each side carries its key as one text (<see cref="KeyText"/>), which is equal exactly
    /// when every key column is, and the two sides are joined on it with a full join. A key on one side only is a deleted or an inserted
    /// row. A key on both sides whose value columns differ (<c>IS DISTINCT FROM</c> over every one, NULLs equal) is updated in place, by the
    /// ctid the stored side carried, so a row's key never changes and an update cannot collide with an insert or a delete in the same
    /// statement: the three arms touch disjoint rows. Every summed value is <c>numeric</c> or an exact count, so equal inputs give equal
    /// sums whatever order the rows are read in, and there is no float to differ by summation order.</para>
    /// </summary>
    public static readonly string DiffDaySql = BuildDiffDaySql();

    private static string BuildDiffDaySql()
    {
        var wideKey = KeyText("w.");
        var wideKeys = Columns(KeyColumns, "w.");
        var storedKey = KeyText("t.");
        var storedValues = Columns(ValueColumns, "t.");
        var diffKeys = Columns(KeyColumns, "b.");
        var builtValues = Columns(ValueColumns, "b.");
        var storedSideValues = Columns(ValueColumns, "s.");
        var setList = string.Join(", ", ValueColumns.Select(name => name + " = d." + name));
        var insertColumns = Columns(KeyColumns, string.Empty) + ", " + Columns(ValueColumns, string.Empty);
        var insertValues = Columns(KeyColumns, "d.") + ", " + Columns(ValueColumns, "d.");

        return $@"
WITH built AS MATERIALIZED
(
    SELECT
        {wideKey} AS k, {wideKeys},
        {AggregateSelectSql}
    {WideSourceSql}
),
stored AS MATERIALIZED
(
    SELECT t.ctid AS tid, {storedKey} AS k, {storedValues}
    FROM collect.query_store_top_daily AS t
    WHERE t.server_id = $1
      AND t.day = $2
),
diff AS MATERIALIZED
(
    SELECT s.tid, b.k, {diffKeys}, {builtValues}
    FROM built AS b
    FULL JOIN stored AS s ON s.k = b.k
    WHERE b.k IS NULL
       OR s.k IS NULL
       OR ({builtValues}) IS DISTINCT FROM ({storedSideValues})
),
removed AS
(
    DELETE FROM collect.query_store_top_daily AS t
    USING diff AS d
    WHERE d.k IS NULL
      AND t.server_id = $1
      AND t.day = $2
      AND t.ctid = d.tid
    RETURNING 1
),
changed AS
(
    UPDATE collect.query_store_top_daily AS t
    SET {setList}
    FROM diff AS d
    WHERE d.k IS NOT NULL
      AND d.tid IS NOT NULL
      AND t.server_id = $1
      AND t.day = $2
      AND t.ctid = d.tid
    RETURNING 1
),
added AS
(
    INSERT INTO collect.query_store_top_daily (server_id, day, {insertColumns})
    SELECT $1, $2, {insertValues}
    FROM diff AS d
    WHERE d.tid IS NULL
    RETURNING 1
)
SELECT
    (SELECT count(*) FROM built)::bigint,
    (SELECT COALESCE(sum(interval_rows), 0) FROM built)::bigint,
    (SELECT count(*) FROM removed)::bigint,
    (SELECT count(*) FROM changed)::bigint,
    (SELECT count(*) FROM added)::bigint;";
    }

    /// <summary>
    /// A SQL predicate on an alias <c>b</c> of <c>collect.query_store_top_daily_built</c> that is true when the built (server, day)
    /// can be trusted for the execution-weighted average (#7169): it was written by a V240-or-newer builder. Only that builder fills
    /// the <c>*_wsum</c> columns, so a build written before V240, or by an older instance that still shares the store, has NULL
    /// weighted sums beside a non-NULL <c>execution_count_sum</c> (and a non-zero count behind the average). Such a day is NOT built:
    /// <c>get_query_store_top</c> reads it from the wide table, and <see cref="PlanSql"/> rebuilds it.
    ///
    /// <para><b>One probe row per day</b> (#7379). The text used to start with an <c>EXISTS</c> for any filled weighted sum, which
    /// for a day built before V240 had to read every summary row of the day before it could answer false, and that read ran past
    /// the plan's command timeout on a large store. It now reads one row. All the rows of a day come from one
    /// <see cref="BuildDayAsync"/> transaction, so one builder wrote them all. For a row with a non-NULL <c>execution_count_sum</c>
    /// and some <c>avg_x_n = interval_rows</c> (a non-NULL average in every interval), the V240 builder always writes that metric's
    /// weighted sum, because at least one interval has both a non-NULL average and a non-NULL execution count, and an older builder
    /// writes none. So the probe row's own weighted sums say which builder wrote the day. A day with no such row (no row has a
    /// count, or none has an average in every interval) falls back to the earlier text, which reads the day: any filled weighted
    /// sum means weighted, and so does a day with no row that has a count behind an average but a NULL weighted sum. A day with no
    /// summary rows has nothing to be wrong and is trusted. A row whose <c>execution_count</c> was NULL in every interval has a
    /// NULL <c>execution_count_sum</c> and a NULL weighted sum on any format, so it is never taken as old.</para>
    /// </summary>
    public const string DayIsWeightedSql = @"(
COALESCE(
    (SELECT p.avg_duration_us_wsum IS NOT NULL OR p.avg_cpu_time_us_wsum IS NOT NULL OR p.avg_logical_io_reads_wsum IS NOT NULL
         OR p.avg_logical_io_writes_wsum IS NOT NULL OR p.avg_physical_io_reads_wsum IS NOT NULL OR p.avg_rowcount_wsum IS NOT NULL
     FROM (SELECT f.avg_duration_us_wsum, f.avg_cpu_time_us_wsum, f.avg_logical_io_reads_wsum,
                  f.avg_logical_io_writes_wsum, f.avg_physical_io_reads_wsum, f.avg_rowcount_wsum
           FROM collect.query_store_top_daily AS f
           WHERE f.server_id = b.server_id AND f.day = b.day
             AND f.execution_count_sum IS NOT NULL AND f.interval_rows > 0
             AND (f.avg_duration_us_n = f.interval_rows OR f.avg_cpu_time_us_n = f.interval_rows OR f.avg_logical_io_reads_n = f.interval_rows
               OR f.avg_logical_io_writes_n = f.interval_rows OR f.avg_physical_io_reads_n = f.interval_rows OR f.avg_rowcount_n = f.interval_rows)
           LIMIT 1) AS p),
    (
    EXISTS (SELECT 1 FROM collect.query_store_top_daily AS w
            WHERE w.server_id = b.server_id AND w.day = b.day
              AND (w.avg_duration_us_wsum IS NOT NULL OR w.avg_cpu_time_us_wsum IS NOT NULL OR w.avg_logical_io_reads_wsum IS NOT NULL
                OR w.avg_logical_io_writes_wsum IS NOT NULL OR w.avg_physical_io_reads_wsum IS NOT NULL OR w.avg_rowcount_wsum IS NOT NULL))
    OR NOT EXISTS (SELECT 1 FROM collect.query_store_top_daily AS o
            WHERE o.server_id = b.server_id AND o.day = b.day AND o.execution_count_sum IS NOT NULL
              AND ((o.avg_duration_us_n > 0 AND o.avg_duration_us_wsum IS NULL) OR (o.avg_cpu_time_us_n > 0 AND o.avg_cpu_time_us_wsum IS NULL)
                OR (o.avg_logical_io_reads_n > 0 AND o.avg_logical_io_reads_wsum IS NULL) OR (o.avg_logical_io_writes_n > 0 AND o.avg_logical_io_writes_wsum IS NULL)
                OR (o.avg_physical_io_reads_n > 0 AND o.avg_physical_io_reads_wsum IS NULL) OR (o.avg_rowcount_n > 0 AND o.avg_rowcount_wsum IS NULL))))))";

    /// <summary>
    /// The builds due now, NEWEST day first. $1 now, $2 retention days, $3 <see cref="BuildAfter"/>,
    /// $4 <see cref="FinalBuildAfter"/>, $5 the cap. Servers are the enabled ones with a wide-table coverage claim, and a
    /// server's days start the day after its <c>filled_since</c>, since the summary cannot speak for earlier days. Days
    /// run from the oldest day <see cref="GcBuiltSql"/> keeps (one day before the retention horizon) through yesterday, so
    /// every built day the cleanup keeps is one the plan can rebuild (#7169): a day built by a pre-V240 builder in the
    /// last days before the horizon must not sit untrusted with no rebuild. (The purge deletes on <c>first_execution_time</c>
    /// at the horizon, and a row collected on the day after can have started up to
    /// <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/> earlier, so those last days may be rebuilt from a partly purged
    /// wide table. That is the same rows the reader's own wide-table read sees for them.) A day with no built row is due once its end plus $3 has
    /// passed, at pass 1, or straight at pass 2 when its end plus $4 has passed too (nothing more could change it); a day
    /// built at pass 1 is due for pass 2 once its end plus $4 has passed. A built day that is not
    /// <see cref="DayIsWeightedSql"/> is due again at once, at the pass its time allows. That test reads one probe row for each
    /// built day, so planning a store with many days built before V240 costs a row per day, not every row of every such day (#7379).
    /// Newest day first, so that after
    /// an upgrade (V240 leaves every old day to rebuild, <see cref="MaxBuildsPerTick"/> a tick) the short windows are back on the
    /// summary within the first ticks and the older days follow; a backlog after an outage works the same way.
    /// </summary>
    public const string PlanSql = @"
SELECT s.server_id, d.day, CASE WHEN d.day + interval '1 day' + $4 > $1 THEN 1 ELSE 2 END AS pass
FROM
(
    SELECT c.server_id, c.filled_since
    FROM collect.query_store_interval_wide_coverage AS c
    JOIN collect.servers AS sv ON sv.server_id = c.server_id
    WHERE sv.is_enabled
) AS s
CROSS JOIN LATERAL
(
    SELECT g::date AS day
    FROM generate_series((($1 - make_interval(days => $2))::date - 1)::timestamp, ($1::date - 1)::timestamp, interval '1 day') AS g
) AS d
LEFT JOIN collect.query_store_top_daily_built AS b
  ON b.server_id = s.server_id AND b.day = d.day
WHERE d.day >= s.filled_since::date + 1
  AND ((b.server_id IS NULL AND d.day + interval '1 day' + $3 <= $1)
    OR (b.pass = 1 AND d.day + interval '1 day' + $4 <= $1)
    OR (b.server_id IS NOT NULL AND NOT " + DayIsWeightedSql + @"))
ORDER BY d.day DESC, s.server_id
LIMIT $5;";

    /// <summary>
    /// Removes the expired built rows (days older than the wide table's retention, less a day, and every row of a server
    /// that is not enabled) and returns their keys. $1 now, $2 retention days. The first of the cleanup's two steps; see
    /// <see cref="GcSummarySql"/> for the second and for why the cleanup is driven from this small table.
    /// </summary>
    public const string GcBuiltSql = @"
DELETE FROM collect.query_store_top_daily_built
WHERE day < ($1 - make_interval(days => $2))::date - 1
   OR server_id NOT IN (SELECT server_id FROM collect.servers WHERE is_enabled)
RETURNING server_id, day;";

    /// <summary>
    /// Removes one expired (server, day) of summary rows: $1 server_id, $2 day. The predicate is the two leading columns of
    /// <c>ux_query_store_top_daily</c> with constants, so it is an index probe that reads nothing but that day's rows.
    ///
    /// <para><b>Why two steps, driven from the built table</b> (#5507, the shape <c>PlanRegressionDaily</c> took in #5448).
    /// The built table holds one row per server and day (a few hundred), the summary table holds every query of every
    /// day. A delete on the summary table with its own <c>day &lt; X OR server_id NOT IN (...)</c> predicate cannot use the
    /// unique index and reads every summary row on every hourly tick, even when nothing is due; the same predicate on the
    /// built table is cheap only because that table is small. Joining the summary delete to the expired built rows in ONE
    /// statement does not fix it: the planner cannot know how few rows the first delete returns and picks a hash join with
    /// a sequential scan of the summary. So the cleanup deletes the built rows first, then removes each returned key with
    /// this statement, in one transaction. When nothing has expired no summary statement runs at all. This relies on every
    /// summary day having a built row, which <see cref="BuildDayAsync"/> keeps true: it deletes and re-inserts the day's
    /// summary rows and upserts the built row in one transaction, a day with no wide rows included.</para>
    ///
    /// <para>Lock order: the cleanup locks the built row, then the summary rows; <see cref="BuildDayAsync"/> locks the
    /// summary rows, then the built row. This is the order <c>PlanRegressionDaily</c>'s cleanup has against its build, and
    /// it is kept. A cleanup and a build for the same (server, day) on two services can in principle deadlock; PostgreSQL
    /// resolves that by aborting one side, which runs again on the next hourly tick.</para>
    /// </summary>
    public const string GcSummarySql = @"
DELETE FROM collect.query_store_top_daily
WHERE server_id = $1::integer
AND   day = $2::date;";

    /// <summary>One planned build.</summary>
    public readonly record struct Build(int ServerId, DateOnly Day, int Pass);

    /// <summary>What one tick did. <see cref="Built"/> counts the days it processed. <paramref name="Unchanged"/> is how many of those a
    /// difference build found already equal to what a build writes (nothing written for them), <paramref name="RowsComputed"/> the summary
    /// rows the builds computed and <paramref name="RowsWritten"/> the summary rows they inserted, updated or deleted.</summary>
    public readonly record struct TickResult(
        int BuiltPass1, int BuiltPass2, int Failed, long DaysRemoved, int Deferred = 0, int Unchanged = 0, long RowsComputed = 0, long RowsWritten = 0)
    {
        public int Built => BuiltPass1 + BuiltPass2;
    }

    /// <summary>What one (server, day) build read and wrote. <see cref="SourceRows"/> is the wide rows read, <see cref="RowsComputed"/>
    /// the summary rows the day's rows aggregate to and <see cref="RowsWritten"/> the summary rows inserted, updated or deleted.
    /// <see cref="Diffed"/> is true when the day was compared with its stored rows (<see cref="DiffDaySql"/>) and not rebuilt whole.</summary>
    public readonly record struct DayBuild(long SourceRows, long RowsComputed, long RowsWritten, bool Diffed)
    {
        /// <summary>True when the day was compared with its stored rows and nothing needed writing.</summary>
        public bool Unchanged => Diffed && RowsWritten == 0;
    }

    private static DateTime Unspecified(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    /// <summary>The builds due at <paramref name="nowUtc"/>, newest day first, at most <see cref="MaxBuildsPerTick"/>.</summary>
    public static async Task<IReadOnlyList<Build>> PlanBuildsAsync(
        NpgsqlConnection connection, DateTime nowUtc, int retentionDays, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var builds = new List<Build>();
        await using var command = new NpgsqlCommand(PlanSql, connection) { CommandTimeout = CommandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(nowUtc) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = retentionDays });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = BuildAfter });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = FinalBuildAfter });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = MaxBuildsPerTick });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            builds.Add(new Build(reader.GetInt32(0), reader.GetFieldValue<DateOnly>(1), reader.GetInt32(2)));
        }

        return builds;
    }

    /// <summary>Removes the days below the retention horizon, and every row of a server that is not enabled, from both
    /// tables, in ONE transaction (the summary and its built rows never disagree about which days exist); returns how many
    /// built (server, day) rows went. The built rows go first and name the summary rows to remove
    /// (<see cref="GcSummarySql"/>).</summary>
    public static async Task<long> GcAsync(
        NpgsqlConnection connection, DateTime nowUtc, int retentionDays, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        var expired = new List<(int ServerId, DateOnly Day)>();
        await using (var command = new NpgsqlCommand(GcBuiltSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(nowUtc) });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = retentionDays });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                expired.Add((reader.GetInt32(0), reader.GetFieldValue<DateOnly>(1)));
            }
        }

        foreach (var (serverId, day) in expired)
        {
            await using var summary = new NpgsqlCommand(GcSummarySql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds };
            summary.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            summary.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = day });
            await summary.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
        return expired.Count;
    }

    /// <summary>
    /// Builds one (server, day) in one transaction and returns the wide rows read. A day with no wide rows still gets its built
    /// row, with <c>source_rows</c> 0. See <see cref="BuildDayWithCountsAsync"/> for what is written.
    /// </summary>
    public static async Task<long> BuildDayAsync(
        NpgsqlConnection connection, int serverId, DateOnly day, int pass, DateTime nowUtc, CancellationToken cancellationToken) =>
        (await BuildDayWithCountsAsync(connection, serverId, day, pass, nowUtc, cancellationToken)).SourceRows;

    /// <summary>
    /// Builds one (server, day) in one transaction. A pass 1 build, and a pass 2 build of a day with no built row yet (a first
    /// build), deletes the day's summary rows and inserts them again, then upserts the built row. A pass 2 build of a day that has a
    /// built row compares what a build would write with the stored rows (<see cref="DiffDaySql"/>) and writes only the difference:
    /// the rows that left the day are deleted, the rows that arrived are inserted, and a row whose values moved is updated. When
    /// nothing differs the summary rows are not touched and the built row keeps its <c>built_at</c> (<see cref="MarkPassSql"/>),
    /// so the day is recorded as final and a copy that plans from <c>built_at</c> alone sees no new build (<see cref="MarkPassSql"/>
    /// names the one that also plans a day at pass 2). When something differs the built row is upserted as a build does,
    /// <c>built_at</c> included. Either way the day's rows afterwards equal a from-scratch build's.
    /// </summary>
    public static async Task<DayBuild> BuildDayWithCountsAsync(
        NpgsqlConnection connection, int serverId, DateOnly day, int pass, DateTime nowUtc, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        await using (var timeout = new NpgsqlCommand(StatementTimeoutSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            await timeout.ExecuteNonQueryAsync(cancellationToken);
        }

        var diffed = false;
        if (pass == 2)
        {
            await using var probe = new NpgsqlCommand(ReadBuiltPassSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds };
            probe.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            probe.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = day });
            diffed = await probe.ExecuteScalarAsync(cancellationToken) is not null;
        }

        long sourceRows, computed, written;
        if (diffed)
        {
            await using var diff = new NpgsqlCommand(DiffDaySql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds };
            diff.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            diff.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = day });
            await using var reader = await diff.ExecuteReaderAsync(cancellationToken);
            await reader.ReadAsync(cancellationToken);
            computed = reader.GetInt64(0);
            sourceRows = reader.GetInt64(1);
            written = reader.GetInt64(2) + reader.GetInt64(3) + reader.GetInt64(4);
        }
        else
        {
            long deleted;
            await using (var delete = new NpgsqlCommand(DeleteDaySql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
            {
                delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
                delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = day });
                deleted = await delete.ExecuteNonQueryAsync(cancellationToken);
            }

            await using var insert = new NpgsqlCommand(BuildDaySql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds };
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = day });
            await using var reader = await insert.ExecuteReaderAsync(cancellationToken);
            await reader.ReadAsync(cancellationToken);
            sourceRows = reader.GetInt64(0);
            computed = reader.GetInt64(1);
            written = deleted + computed;
        }

        var result = new DayBuild(sourceRows, computed, written, diffed);
        if (result.Unchanged)
        {
            await using var mark = new NpgsqlCommand(MarkPassSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds };
            mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = day });
            mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Smallint, Value = (short)pass });
            mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = sourceRows });
            await mark.ExecuteNonQueryAsync(cancellationToken);
        }
        else
        {
            await using var built = new NpgsqlCommand(UpsertBuiltSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds };
            built.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            built.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = day });
            built.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Smallint, Value = (short)pass });
            built.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(nowUtc) });
            built.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = sourceRows });
            await built.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
        return result;
    }


    /// <summary>
    /// One maintenance tick: remove expired days, plan, then build each item in its own transaction. A build that
    /// fails is logged (naming the server and day) and the loop goes on; the next tick plans it again. Once
    /// <see cref="MaxTickDuration"/> has passed no further build starts, and the planned items left are reported as
    /// deferred.
    /// </summary>
    public static Task<TickResult> RunTickAsync(
        NpgsqlDataSource dataSource, DateTime nowUtc, int retentionDays, ILogger logger, CancellationToken cancellationToken)
    {
        var clock = Stopwatch.StartNew();
        return RunTickAsync(dataSource, nowUtc, retentionDays, logger, () => clock.Elapsed, cancellationToken);
    }

    /// <summary><see cref="RunTickAsync(NpgsqlDataSource, DateTime, int, ILogger, CancellationToken)"/> with the elapsed
    /// time since the tick began supplied by <paramref name="elapsed"/>, read before each build starts.</summary>
    public static async Task<TickResult> RunTickAsync(
        NpgsqlDataSource dataSource, DateTime nowUtc, int retentionDays, ILogger logger, Func<TimeSpan> elapsed, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(elapsed);

        int pass1 = 0, pass2 = 0, failed = 0, started = 0, unchanged = 0;
        long removed, computed = 0, written = 0;

        await using var connection = await dataSource.OpenConnectionAsync(StoreSessionNames.QueryStoreTopDaily, cancellationToken);
        removed = await GcAsync(connection, nowUtc, retentionDays, cancellationToken);
        var plan = await PlanBuildsAsync(connection, nowUtc, retentionDays, cancellationToken);

        foreach (var item in plan)
        {
            if (elapsed() >= MaxTickDuration)
            {
                break;
            }

            started++;
            try
            {
                var build = await BuildDayWithCountsAsync(connection, item.ServerId, item.Day, item.Pass, nowUtc, cancellationToken);
                computed += build.RowsComputed;
                written += build.RowsWritten;
                if (build.Unchanged)
                {
                    unchanged++;
                }

                if (item.Pass == 1)
                {
                    pass1++;
                }
                else
                {
                    pass2++;
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failed++;
                logger.LogWarning(ex, "Query Store top daily summary: building server {ServerId} day {Day:yyyy-MM-dd} (pass {Pass}) failed and is retried next tick: {Message}",
                    item.ServerId, item.Day, item.Pass, ex.Message);
            }
        }

        var deferred = plan.Count - started;
        var result = new TickResult(pass1, pass2, failed, removed, deferred, unchanged, computed, written);
        logger.LogInformation("Query Store top daily summary: built {Built} (pass1 {Pass1}, pass2 {Pass2}), failed {Failed}, deferred {Deferred}, removed {Removed} day(s), {Unchanged} day(s) unchanged, {Written} of {Computed} summary row(s) written, {ElapsedMs} ms",
            result.Built, pass1, pass2, failed, deferred, removed, unchanged, written, computed, (long)elapsed().TotalMilliseconds);
        return result;
    }
}
