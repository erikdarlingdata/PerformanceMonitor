/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// <c>collect.oversized_plan_backlog</c> (#3392): the cached plans <see cref="QueryPlanXmlCaptureLimits"/> declined to capture, and
/// their content once fetched later. A capped plan ships NULL every cycle, so only the cache coordinates here lead back to it.
/// The key is the full <c>dm_exec_query_stats</c> row identity, as <c>plan_handle</c> alone mixes up multi-statement plans.
/// <para>Plan cache churn outruns retention, so each pass first drops never-tried rows that no claim will serve (#8567) and counts
/// them by hour (#8691). No index names <c>last_seen_at</c>, which keeps the upsert a heap-only update.</para>
/// <para>Not a collector table, so hypertable conversion and the catalog purge never reach it. A hypertable could not carry this
/// primary key.</para>
/// </summary>
public static class OversizedPlanBacklog
{
    /// <summary>
    /// The deadline for this table's own store statements. The capture UPDATE writes megabytes of plan XML, and abandoning it
    /// discards content already paid for, so the value sits well above what the largest plan needs.
    /// </summary>
    public const int CommandTimeoutSeconds = 30;

    /// <summary>The table, schema-qualified — the migrate session's <c>search_path</c> puts <c>collect</c>
    /// first, but every site here is explicit so a read from a differently-configured session cannot land
    /// somewhere else.</summary>
    public const string TableName = "collect.oversized_plan_backlog";

    /// <summary>
    /// The two <c>collector_name</c> values this table holds: the collectors that capture cached-plan XML and so have a cap to exceed. Named so the read-surface fallbacks filter
    /// without a literal per call site and a pin can check the set against the collectors that describe observations.
    /// </summary>
    public const string QueryStatsCollectorName = "query_stats";

    /// <summary>See <see cref="QueryStatsCollectorName"/>.</summary>
    public const string ProcedureStatsCollectorName = "procedure_stats";

    /// <summary>
    /// The DDL, concatenated into its <c>PgMigrations</c> rung so the store's shape and the statements cannot drift.
    /// <para>Ranking the claim by <c>last_attempt_at</c> makes tried rows a round-robin in at most <see cref="TriedRowsPerClaim"/> slots, so
    /// an unfetchable plan cannot starve new ones. <c>attempt_count</c> grows only when a plan overran a whole budget of its own (#5367).</para>
    /// </summary>
    public const string CreateTableSql = @"
CREATE TABLE IF NOT EXISTS collect.oversized_plan_backlog
(
    server_id integer NOT NULL,
    collector_name text NOT NULL,
    plan_handle text NOT NULL,
    sql_handle text NOT NULL,
    statement_start_offset integer NOT NULL,
    statement_end_offset integer NOT NULL,
    database_name text,
    query_hash text,
    observed_bytes bigint NOT NULL,
    first_seen_at timestamp NOT NULL,
    last_seen_at timestamp NOT NULL,
    plan_xml text,
    captured_at timestamp,
    expired_at timestamp,
    last_attempt_at timestamp,
    attempt_count integer NOT NULL DEFAULT 0,
    CONSTRAINT pk_oversized_plan_backlog PRIMARY KEY
    (
        server_id,
        collector_name,
        plan_handle,
        sql_handle,
        statement_start_offset,
        statement_end_offset
    )
);";

    /// <summary>#8691: the per-hour drop counts, schema-qualified for the reason <see cref="TableName"/> is.</summary>
    public const string DropCountsTableName = "collect.oversized_plan_backlog_drops";

    /// <summary>
    /// #8691: the drop counts' DDL, concatenated by the V264 rung: one row per server, collector and UTC hour.
    /// <c>rows_first_seen</c> keeps a deleted row in the read's <c>rows_added_last_day</c>.
    /// </summary>
    public const string CreateDropCountsTableSql = @"
CREATE TABLE IF NOT EXISTS collect.oversized_plan_backlog_drops
(
    server_id integer NOT NULL,
    collector_name text NOT NULL,
    hour_start timestamp NOT NULL,
    rows_dropped bigint NOT NULL DEFAULT 0,
    rows_first_seen bigint NOT NULL DEFAULT 0,
    CONSTRAINT pk_oversized_plan_backlog_drops PRIMARY KEY
    (
        server_id,
        collector_name,
        hour_start
    )
);";

    /// <summary>
    /// #8789: the <c>collector_name</c> under which <see cref="RecordSightingsSql"/> keeps, in <c>collect.collector_state</c>, how many new rows its latest cycle left out
    /// (state key: the collector, state value: the number). No migration: the table is the store's small per-server state.
    /// </summary>
    public const string LeftOutStateOwner = "oversized_plan_backlog";

    /// <summary>
    /// #8789: moves what <see cref="RecordSightingsSql"/> recorded as left out into the drop counts. $1 server, $2 the pass's clock.
    /// One statement, so a number is never deleted without being counted.
    /// </summary>
    public const string TakeLeftOutSql = @"
WITH taken AS
(
    DELETE FROM collect.collector_state
    WHERE server_id = $1
    AND   collector_name = '" + LeftOutStateOwner + @"'
    RETURNING
        state_key,
        state_value::bigint AS n
),
counted AS
(
    INSERT INTO collect.oversized_plan_backlog_drops AS d
    (server_id, collector_name, hour_start, rows_dropped, rows_first_seen)
    SELECT
        $1,
        t.state_key,
        date_trunc('hour', $2::timestamp),
        t.n,
        t.n
    FROM taken AS t
    WHERE t.n > 0
    ON CONFLICT ON CONSTRAINT pk_oversized_plan_backlog_drops DO UPDATE SET
        rows_dropped = d.rows_dropped + EXCLUDED.rows_dropped,
        rows_first_seen = d.rows_first_seen + EXCLUDED.rows_first_seen
)
SELECT COALESCE(sum(t.n), 0)::integer
FROM taken AS t;";

    /// <summary>
    /// The primary key as a bound predicate, written once so the three statements that stamp one row's
    /// outcome address exactly the row the claim handed back.
    /// </summary>
    private const string KeyPredicate = @"
WHERE server_id = $1
AND   collector_name = $2
AND   plan_handle = $3
AND   sql_handle = $4
AND   statement_start_offset = $5
AND   statement_end_offset = $6";

    /// <summary>
    /// The pending cap's rank order, shared by <see cref="DropOverCapSql"/> and <see cref="RecordSightingsSql"/>. #8789: at equal
    /// sighting the oldest ranks first, else a dropped row returns with a fresh <c>first_seen_at</c> and pushes out a stayer every pass.
    /// </summary>
    private const string PendingRankOrder = @"last_seen_at DESC,
                first_seen_at ASC,
                observed_bytes DESC,
                collector_name, plan_handle, sql_handle, statement_start_offset, statement_end_offset";

    /// <summary>
    /// The key of an incoming row of <see cref="RecordSightingsSql"/> (alias <c>i</c>) matched to the same key on the alias
    /// <c>{0}</c>, written once.
    /// </summary>
    private const string SameKeyAs = @"{0}.plan_handle = i.plan_handle
      AND   {0}.sql_handle = i.sql_handle
      AND   {0}.statement_start_offset = i.statement_start_offset
      AND   {0}.statement_end_offset = i.statement_end_offset";

    private static string SameKey(string alias) => SameKeyAs.Replace("{0}", alias, StringComparison.Ordinal);

    /// <summary>
    /// How far a stored <c>last_seen_at</c> may lag before a re-sighting rewrites it. Keep it at or above a checkpoint interval: the
    /// first change to a page after a checkpoint writes the whole page to the WAL. Readers see stamps up to this old, so the supersede
    /// rule subtracts it (<see cref="SupersedeSql"/>) and the cap's gate reads the stored stamp (<see cref="RecentPendingFilter"/>).
    /// </summary>
    public const int SightingRefreshWidthMinutes = 60;

    /// <summary>
    /// W in words, for compile-time text that cannot format <see cref="SightingRefreshWidthMinutes"/>: the <c>get_oversized_plan_backlog</c> description.
    /// The payload note is built at run time and formats the minutes. A test holds this phrase against the constant.
    /// </summary>
    public const string SightingRefreshWidthWords = "an hour";

    /// <summary>W as a SQL interval, built from <see cref="SightingRefreshWidthMinutes"/> and written into the statements here. A
    /// constant of this class, never user input.</summary>
    private static readonly string RefreshWidth =
        "interval '" + SightingRefreshWidthMinutes.ToString(CultureInfo.InvariantCulture) + " minutes'";

    /// <summary>
    /// Which sightings are written while the gate does not rank. The rest are dropped before the INSERT, because a WHERE on
    /// <c>DO UPDATE</c> still locks and logs the row it skips.
    /// </summary>
    private static readonly string KeepSightingPredicate = @"(
        e.plan_handle IS NULL
        OR    e.expired_at IS NOT NULL
        OR    e.last_seen_at < $10::timestamp - " + RefreshWidth + @"
        OR    e.observed_bytes IS DISTINCT FROM i.observed_bytes
        OR    (i.database_name IS NOT NULL AND i.database_name IS DISTINCT FROM e.database_name)
        OR    (i.query_hash IS NOT NULL AND i.query_hash IS DISTINCT FROM e.query_hash)
    )";

    /// <summary>
    /// The pending rows seen at or after the sighting time ($10): the rows that can rank ahead of a new row. The second test of the
    /// gate of <see cref="RecordSightingsSql"/> counts them.
    /// </summary>
    public const string RecentPendingFilter = "last_seen_at >= $10";

    /// <summary>The <c>incoming</c> and <c>existing</c> CTEs of <see cref="RecordSightingsSql"/>, without the leading WITH.</summary>
    private static readonly string IncomingCtes = @"incoming AS
(
    SELECT
        u.plan_handle,
        u.sql_handle,
        u.statement_start_offset,
        u.statement_end_offset,
        (array_agg(u.database_name ORDER BY u.ord DESC) FILTER (WHERE u.database_name IS NOT NULL))[1] AS database_name,
        (array_agg(u.query_hash ORDER BY u.ord DESC) FILTER (WHERE u.query_hash IS NOT NULL))[1] AS query_hash,
        (array_agg(u.observed_bytes ORDER BY u.ord DESC))[1] AS observed_bytes
    FROM unnest($3::text[], $4::text[], $5::integer[], $6::integer[], $7::text[], $8::text[], $9::bigint[])
        WITH ORDINALITY AS u
        (plan_handle, sql_handle, statement_start_offset, statement_end_offset, database_name, query_hash, observed_bytes, ord)
    GROUP BY
        u.plan_handle,
        u.sql_handle,
        u.statement_start_offset,
        u.statement_end_offset
),
existing AS
(
    SELECT b.*
    FROM incoming AS i
    JOIN collect.oversized_plan_backlog AS b
      ON  b.server_id = $1
      AND b.collector_name = $2
      AND " + SameKey("b") + @"
)";

    /// <summary>The <c>pending_counts</c> and <c>gate</c> CTEs of <see cref="RecordSightingsSql"/>, which read <c>incoming</c> and <c>existing</c>.</summary>
    private static readonly string GateCtes = @"pending_counts AS
(
    SELECT count(*) AS pending_rows
    FROM collect.oversized_plan_backlog
    WHERE server_id = $1
    AND   " + NeverTriedPendingPredicate + @"
),
gate AS
(
    /* Over the cap, and (the second test) a new row could rank past it. A new row enters the ranking with last_seen_at = $10 and
       the order starts last_seen_at DESC, so only rows seen at or after $10 can rank ahead of it. Its rank is at most the table's
       pending rows seen at or after $10 plus every incoming row (an over-count: it can only send a cycle down the full path).
       At or under the cap no new row can be left out, so the ranking is skipped. In normal running every pending row was seen
       before this cycle, so this holds on every cycle.

       #9452: the first test reads the pending count from the partial index alone. The second test needs last_seen_at, which no index
       holds (one would end the heap-only update of a re-sighting), so it reads the heap. CASE is the one construct that evaluates its
       branches in order, so the heap is read only when the first test is already over the cap, and the decision is the AND it was.

       #10219: the second test reads stored stamps, which a re-sighting inside the refresh width leaves up to that width old. A row
       whose stamp the sighting leaves behind $10 ranks behind a new row in the trim, so it is not counted here and the count can be
       lower than the incoming-row bound assumed. Counting fewer rows can only skip the ranking: a new row the trim then drops is
       inserted first and dropped by the trim (the churn the ranking avoids), and no row is lost. The trim's own ranking, by the
       same stored stamps, decides what is dropped. */
    SELECT
        CASE
            WHEN
            (
                (
                    SELECT p.pending_rows
                    FROM pending_counts AS p
                )
                +
                (
                    SELECT count(*)
                    FROM incoming AS i
                    WHERE NOT EXISTS (SELECT 1 FROM existing AS e WHERE " + SameKey("e") + @")
                )
            ) > $11
            THEN
            (
                (
                    SELECT count(*)
                    FROM collect.oversized_plan_backlog
                    WHERE server_id = $1
                    AND   " + NeverTriedPendingPredicate + @"
                    AND   " + RecentPendingFilter + @"
                )
                +
                (SELECT count(*) FROM incoming)
            ) > $11
            ELSE false
        END AS over_cap
)";

    /// <summary>
    /// #9452: the gate's decision alone, one row with <c>over_cap</c>, on the parameters of <see cref="RecordSightingsSql"/> ($12 unused).
    /// It is the very CTEs the sightings statement runs, so a test can drive the gate across its thresholds without the ranking.
    /// </summary>
    public static readonly string GateDecisionSql = "WITH " + IncomingCtes + ",\n" + GateCtes + "\nSELECT g.over_cap FROM gate AS g;";

    /// <summary>
    /// One cycle's sightings for one server, as one statement. $1 server, $2 collector, $3 to $9 parallel arrays, $10 sighting time,
    /// $11 pending cap, $12 most rows a trim drops in one pass. Returns how many new rows it did not insert.
    /// <para>A sighting that records nothing new is filtered before the INSERT (#10219, <see cref="KeepSightingPredicate"/>), except
    /// while the gate ranks. <c>expired_at</c> is cleared on a re-sighting: one transient miss would otherwise retire the row for good.</para>
    /// <para>A new row the trim would drop in the same pass is not inserted (#8789), unless leaving it out could change what the trim
    /// does to another row. The number left out is overwritten in <c>collect.collector_state</c> (<see cref="LeftOutStateOwner"/>),
    /// not added up, because the same rows recur every cycle.</para>
    /// </summary>
    public static readonly string RecordSightingsSql = "WITH " + IncomingCtes + ",\n" + GateCtes + @",
pending_after AS
(
    SELECT
        t.collector_name,
        t.plan_handle,
        t.sql_handle,
        t.statement_start_offset,
        t.statement_end_offset,
        t.database_name,
        t.query_hash,
        t.last_seen_at,
        t.first_seen_at,
        t.observed_bytes,
        false AS is_new
    FROM collect.oversized_plan_backlog AS t
    WHERE (SELECT g.over_cap FROM gate AS g)
    AND   t.server_id = $1
    AND   " + NeverTriedPendingPredicate + @"
    AND   NOT
    (
        t.collector_name = $2
        AND EXISTS (SELECT 1 FROM incoming AS i WHERE " + SameKey("t") + @")
    )
    UNION ALL
    SELECT
        $2::text,
        i.plan_handle,
        i.sql_handle,
        i.statement_start_offset,
        i.statement_end_offset,
        COALESCE(i.database_name, e.database_name),
        COALESCE(i.query_hash, e.query_hash),
        $10::timestamp,
        COALESCE(e.first_seen_at, $10::timestamp),
        i.observed_bytes,
        e.plan_handle IS NULL
    FROM incoming AS i
    LEFT JOIN existing AS e
      ON " + SameKey("e") + @"
    WHERE (SELECT g.over_cap FROM gate AS g)
    AND   (e.plan_handle IS NULL OR (e.captured_at IS NULL AND e.last_attempt_at IS NULL))
),
superseded AS
(
    SELECT
        s.collector_name,
        s.plan_handle,
        s.sql_handle,
        s.statement_start_offset,
        s.statement_end_offset
    FROM
    (
        SELECT
            p.collector_name,
            p.plan_handle,
            p.sql_handle,
            p.statement_start_offset,
            p.statement_end_offset,
            p.last_seen_at,
            max(p.last_seen_at) OVER
            (
                PARTITION BY p.collector_name, p.database_name, p.query_hash
            ) AS newest_sighting_at
        FROM pending_after AS p
        WHERE p.query_hash IS NOT NULL
    ) AS s
    WHERE s.last_seen_at < s.newest_sighting_at - " + RefreshWidth + @"
),
ranked AS
(
    SELECT
        r.*,
        r.is_new
        AND r.sighting_rank > $11
        AND r.total_rows - $11 <= $12
        AND (SELECT count(*) FROM superseded) < $12 AS would_drop
    FROM
    (
        SELECT
            p.*,
            row_number() OVER (ORDER BY " + PendingRankOrder + @") AS sighting_rank,
            count(*) OVER () AS total_rows
        FROM pending_after AS p
        WHERE NOT EXISTS
        (
            SELECT 1
            FROM superseded AS s
            WHERE s.collector_name = p.collector_name
            AND   s.plan_handle = p.plan_handle
            AND   s.sql_handle = p.sql_handle
            AND   s.statement_start_offset = p.statement_start_offset
            AND   s.statement_end_offset = p.statement_end_offset
        )
    ) AS r
),
unsafe_queries AS
(
    SELECT
        q.collector_name,
        q.database_name,
        q.query_hash
    FROM
    (
        SELECT
            p.collector_name,
            p.database_name,
            p.query_hash,
            p.last_seen_at,
            COALESCE(r.would_drop, false) AS would_drop,
            max(p.last_seen_at) OVER
            (
                PARTITION BY p.collector_name, p.database_name, p.query_hash
            ) AS newest_sighting_at
        FROM pending_after AS p
        LEFT JOIN ranked AS r
          ON  r.collector_name = p.collector_name
          AND r.plan_handle = p.plan_handle
          AND r.sql_handle = p.sql_handle
          AND r.statement_start_offset = p.statement_start_offset
          AND r.statement_end_offset = p.statement_end_offset
        WHERE p.query_hash IS NOT NULL
    ) AS q
    GROUP BY
        q.collector_name,
        q.database_name,
        q.query_hash
    HAVING bool_and(q.would_drop) FILTER (WHERE q.last_seen_at = q.newest_sighting_at)
    AND    bool_or(q.last_seen_at < q.newest_sighting_at - " + RefreshWidth + @")
),
skipped AS
(
    SELECT
        r.plan_handle,
        r.sql_handle,
        r.statement_start_offset,
        r.statement_end_offset
    FROM ranked AS r
    WHERE r.would_drop
    AND   NOT EXISTS
    (
        SELECT 1
        FROM unsafe_queries AS u
        WHERE u.collector_name = r.collector_name
        AND   u.database_name IS NOT DISTINCT FROM r.database_name
        AND   u.query_hash = r.query_hash
    )
),
written AS
(
    INSERT INTO collect.oversized_plan_backlog AS b
    (server_id, collector_name, plan_handle, sql_handle, statement_start_offset, statement_end_offset,
     database_name, query_hash, observed_bytes, first_seen_at, last_seen_at)
    SELECT
        $1, $2, i.plan_handle, i.sql_handle, i.statement_start_offset, i.statement_end_offset,
        i.database_name, i.query_hash, i.observed_bytes, $10, $10
    FROM incoming AS i
    LEFT JOIN existing AS e
      ON " + SameKey("e") + @"
    WHERE NOT EXISTS
    (
        SELECT 1
        FROM skipped AS s
        WHERE s.plan_handle = i.plan_handle
        AND   s.sql_handle = i.sql_handle
        AND   s.statement_start_offset = i.statement_start_offset
        AND   s.statement_end_offset = i.statement_end_offset
    )
    AND   ((SELECT g.over_cap FROM gate AS g) OR " + KeepSightingPredicate + @")
    ON CONFLICT ON CONSTRAINT pk_oversized_plan_backlog DO UPDATE SET
        last_seen_at = EXCLUDED.last_seen_at,
        observed_bytes = EXCLUDED.observed_bytes,
        database_name = COALESCE(EXCLUDED.database_name, b.database_name),
        query_hash = COALESCE(EXCLUDED.query_hash, b.query_hash),
        expired_at = NULL
),
left_out AS
(
    INSERT INTO collect.collector_state AS s
    (server_id, collector_name, state_key, state_value, updated_at)
    SELECT
        $1,
        '" + LeftOutStateOwner + @"',
        $2,
        c.n::text,
        $10::timestamp
    FROM
    (
        SELECT count(*) AS n
        FROM skipped
    ) AS c
    WHERE c.n > 0
    OR    EXISTS
    (
        SELECT 1
        FROM collect.collector_state AS x
        WHERE x.server_id = $1
        AND   x.collector_name = '" + LeftOutStateOwner + @"'
        AND   x.state_key = $2
        AND   x.state_value <> '0'
    )
    ON CONFLICT (server_id, collector_name, state_key) DO UPDATE SET
        state_value = EXCLUDED.state_value,
        updated_at = EXCLUDED.updated_at
    WHERE s.state_value <> EXCLUDED.state_value
)
SELECT count(*)::integer
FROM skipped;";

    /// <summary>
    /// The most already-tried rows one claim of <paramref name="limit"/> rows takes while never-tried rows remain, so failing
    /// fetches cannot keep new rows out (#5367). A side short of its share leaves the rest to the other.
    /// </summary>
    public static int TriedRowsPerClaim(int limit) => limit / 2;

    /// <summary>
    /// The sweep's claim for one server: rows with no content and no standing expiry, tried rows first (oldest attempt first),
    /// then never-tried rows, largest plan first. The split is <see cref="TriedRowsPerClaim"/> (#5367). A tried row whose fetch
    /// fails is not counted and never retires. <paramref name="limit"/> is interpolated from the caller's constant, never user input.
    /// </summary>
    public static string ClaimSql(int limit)
    {
        var triedShare = TriedRowsPerClaim(limit).ToString(CultureInfo.InvariantCulture);
        var newShare = (limit - TriedRowsPerClaim(limit)).ToString(CultureInfo.InvariantCulture);
        var all = limit.ToString(CultureInfo.InvariantCulture);
        return @"
SELECT
    collector_name,
    plan_handle,
    sql_handle,
    statement_start_offset,
    statement_end_offset,
    database_name,
    observed_bytes,
    attempt_count,
    tried
FROM
(
    SELECT
        collector_name,
        plan_handle,
        sql_handle,
        statement_start_offset,
        statement_end_offset,
        database_name,
        observed_bytes,
        attempt_count,
        last_attempt_at,
        tried
    FROM
    (
        SELECT
            collector_name,
            plan_handle,
            sql_handle,
            statement_start_offset,
            statement_end_offset,
            database_name,
            observed_bytes,
            attempt_count,
            last_attempt_at,
            last_attempt_at IS NOT NULL AS tried,
            row_number() OVER
            (
                PARTITION BY (last_attempt_at IS NOT NULL)
                ORDER BY last_attempt_at ASC, observed_bytes DESC
            ) AS share_rank
        FROM collect.oversized_plan_backlog
        WHERE server_id = $1
        AND   captured_at IS NULL
        AND   expired_at IS NULL
    ) AS ranked
    ORDER BY
        (share_rank <= CASE WHEN tried THEN " + triedShare + " ELSE " + newShare + @" END) DESC,
        tried DESC,
        last_attempt_at ASC,
        observed_bytes DESC
    LIMIT " + all + @"
) AS claimed
ORDER BY
    tried DESC,
    last_attempt_at ASC,
    observed_bytes DESC;";
    }

    /// <summary>A fetch that returned the plan: store it, and retire any standing expiry.</summary>
    public const string RecordCaptureSql = @"
UPDATE collect.oversized_plan_backlog
SET plan_xml = $8,
    captured_at = $7,
    last_attempt_at = $7,
    attempt_count = attempt_count + 1,
    expired_at = NULL" + KeyPredicate + ";";

    /// <summary>
    /// A fetch that came back with nothing: the handle renders no plan. Stamped and not deleted: the row records that this plan was seen, measured and lost,
    /// and a delete would let the next sighting present it as new.
    /// </summary>
    public const string RecordExpirySql = @"
UPDATE collect.oversized_plan_backlog
SET expired_at = $7,
    last_attempt_at = $7" + KeyPredicate + ";";

    /// <summary>
    /// A fetch that could not complete (connect failure, driver fault, its own budget, or a judging budget an earlier plan had used). NOT an expiry: nothing was learned about the handle,
    /// so the row stays claimable and goes to the back of the tried rows. Not counted in <c>attempt_count</c>, the retirement limit's count of judge timeouts only (#5367).
    /// </summary>
    public const string RecordFailureSql = @"
UPDATE collect.oversized_plan_backlog
SET last_attempt_at = $7" + KeyPredicate + ";";

    /// <summary>
    /// A plan that had the whole judging budget to itself and overran it: the only outcome that adds to <c>attempt_count</c>. The row stays claimable and goes to the back of the tried rows
    /// until the count reaches the sweep's limit and the whole-plan marker is stored as the capture.
    /// </summary>
    public const string RecordAttemptSql = @"
UPDATE collect.oversized_plan_backlog
SET last_attempt_at = $7,
    attempt_count = attempt_count + 1" + KeyPredicate + ";";

    /// <summary>
    /// The key of one row, in the order every statement here lists it after <c>server_id</c>.
    /// </summary>
    private const string RowKeyColumns = @"collector_name,
        plan_handle,
        sql_handle,
        statement_start_offset,
        statement_end_offset";

    /// <summary>
    /// The rows a trim statement may drop: waiting and never attempted. A tried row stays in the claim's round-robin, so an attempt is never discarded unjudged,
    /// and it keeps <c>last_attempt_at</c>, which tells a row dropped unfetched from one a fetch expired.
    /// </summary>
    private const string NeverTriedPendingPredicate = @"captured_at IS NULL
        AND   expired_at IS NULL
        AND   last_attempt_at IS NULL";

    /// <summary>The store schema version of the rung that adds <see cref="PendingIndexName"/> (#9452).</summary>
    public const int PendingIndexVersion = 310;

    /// <summary>
    /// #9452: the partial index of the rows <see cref="NeverTriedPendingPredicate"/> names, so the per-cycle pending count is an
    /// index-only scan. It carries no <c>last_seen_at</c>: a re-sighting writes that column, and an index on it would end the
    /// upsert's heap-only update.
    /// </summary>
    public const string PendingIndexName = "idx_oversized_plan_backlog_pending";

    /// <summary>The statement of the rung (<see cref="PendingIndexVersion"/>). Idempotent.</summary>
    public const string CreatePendingIndexSql =
        "CREATE INDEX IF NOT EXISTS " + PendingIndexName + " ON collect.oversized_plan_backlog (server_id) WHERE " + NeverTriedPendingPredicate + ";";

    /// <summary>
    /// #8691: the head of both trim statements. Rows are joined by <c>ctid</c>, not by key (#9452): on stale statistics the planner
    /// estimates one pending row and picks a join that reruns the window subquery for every row. A row re-sighted between the
    /// subquery and the delete has a new ctid and is left alone.
    /// </summary>
    private const string DeleteDroppedRowsHead = @"
WITH gone AS
(
DELETE FROM collect.oversized_plan_backlog AS b
USING
(";

    /// <summary>
    /// #8691: the tail of both trim statements: deletes the listed rows still waiting untried and adds them to the hour counts in
    /// one statement. $2 is the pass's clock, $3 the start of the day the counts are kept for. Returns how many it dropped.
    /// </summary>
    private const string DeleteAndCountDroppedRows = @") AS dropped
WHERE b.ctid = dropped.row_id
AND   b.server_id = $1
AND   b.captured_at IS NULL
AND   b.expired_at IS NULL
AND   b.last_attempt_at IS NULL
RETURNING
    b.collector_name,
    b.first_seen_at
),
counted AS
(
INSERT INTO collect.oversized_plan_backlog_drops AS d
(server_id, collector_name, hour_start, rows_dropped, rows_first_seen)
SELECT
    $1,
    c.collector_name,
    c.hour_start,
    sum(c.rows_dropped),
    sum(c.rows_first_seen)
FROM
(
    SELECT
        g.collector_name,
        date_trunc('hour', $2::timestamp) AS hour_start,
        1 AS rows_dropped,
        0 AS rows_first_seen
    FROM gone AS g
    UNION ALL
    SELECT
        g.collector_name,
        date_trunc('hour', g.first_seen_at),
        0,
        1
    FROM gone AS g
    WHERE g.first_seen_at >= date_trunc('hour', $3::timestamp)
) AS c
GROUP BY
    c.collector_name,
    c.hour_start
ON CONFLICT ON CONSTRAINT pk_oversized_plan_backlog_drops DO UPDATE SET
    rows_dropped = d.rows_dropped + EXCLUDED.rows_dropped,
    rows_first_seen = d.rows_first_seen + EXCLUDED.rows_first_seen
)
SELECT count(*)::integer
FROM gone;";

    /// <summary>
    /// #8567: drops one server's ($1) never-tried pending rows last sighted more than <see cref="SightingRefreshWidthMinutes"/> before
    /// the newest sighting of their query, at most $4, oldest first ($2, $3: <see cref="DeleteAndCountDroppedRows"/>).
    /// <para>Plan cache churn re-keys one query under new handles, and reads serve a query's latest capture. Only a sighting later
    /// by more than the refresh width supersedes (#10219), since rows of one collection were in cache together.
    /// A row with no <c>query_hash</c> is left alone.</para>
    /// </summary>
    public static readonly string SupersedeSql = DeleteDroppedRowsHead + @"
    SELECT
        row_id
    FROM
    (
        SELECT
            ctid AS row_id,
            " + RowKeyColumns + @",
            last_seen_at,
            max(last_seen_at) OVER
            (
                PARTITION BY collector_name, database_name, query_hash
            ) AS newest_sighting_at
        FROM collect.oversized_plan_backlog
        WHERE server_id = $1
        AND   query_hash IS NOT NULL
        AND   " + NeverTriedPendingPredicate + @"
    ) AS sighted
    WHERE last_seen_at < newest_sighting_at - " + RefreshWidth + @"
    ORDER BY last_seen_at, " + RowKeyColumns + @"
    LIMIT $4
" + DeleteAndCountDroppedRows;

    /// <summary>
    /// #8567: drops one server's ($1) never-tried pending rows past the cap ($4), least recently sighted first, at most $5
    /// ($2, $3: <see cref="DeleteAndCountDroppedRows"/>). Ranked by <see cref="PendingRankOrder"/> (#8789).
    /// <para>The claim takes largest first, so a small plan may never be reached. The newest sightings are kept because their
    /// handles most likely still resolve.</para>
    /// </summary>
    public const string DropOverCapSql = DeleteDroppedRowsHead + @"
    SELECT
        row_id
    FROM
    (
        SELECT
            ctid AS row_id,
            " + RowKeyColumns + @",
            row_number() OVER
            (
                ORDER BY " + PendingRankOrder + @"
            ) AS sighting_rank
        FROM collect.oversized_plan_backlog
        WHERE server_id = $1
        AND   " + NeverTriedPendingPredicate + @"
    ) AS ranked
    WHERE sighting_rank > $4
    ORDER BY sighting_rank DESC
    LIMIT $5
" + DeleteAndCountDroppedRows;

    /// <summary>
    /// #8567: removes one server's ($1) rows dropped unfetched before $2. A trim deletes what it drops (#8691), so only rows an
    /// older build dropped and held match. These conditions imply the predicate of <c>idx_oversized_plan_backlog_dropped</c> (V258).
    /// </summary>
    public const string PurgeDroppedSql = @"
DELETE FROM collect.oversized_plan_backlog
WHERE server_id = $1
AND   captured_at IS NULL
AND   last_attempt_at IS NULL
AND   expired_at < $2;";

    /// <summary>
    /// #8691: removes every server's drop counts before the hour $1 falls in (that hour stays, as a read counts from its start).
    /// All servers, so one the sweep stops reaching keeps no counts past their day.
    /// </summary>
    public const string PurgeDropCountsSql = @"
DELETE FROM collect.oversized_plan_backlog_drops
WHERE hour_start < date_trunc('hour', $1::timestamp);";

    /// <summary>
    /// The <c>query_stats</c> read fallback: the latest captured over-cap plan for a (server, query_hash), database optional.
    /// It does not join the fact table: rows before V128 have NULL statement offsets (#3540), and <c>plan_handle</c> +
    /// <c>sql_handle</c> alone can match a different statement. A non-null <c>plan_xml</c> means the row was capped.
    /// </summary>
    public const string QueryStatsFallbackSql = @"
SELECT plan_xml
FROM collect.oversized_plan_backlog
WHERE server_id = $1
AND   collector_name = 'query_stats'
AND   query_hash = $2
AND   ($3::text IS NULL OR database_name = $3)
AND   plan_xml IS NOT NULL
ORDER BY captured_at DESC
LIMIT 1;";

    /// <summary>
    /// The read-surface fallback for <c>procedure_stats</c> keyed on <c>sql_handle</c>, matching that
    /// collector's MCP read.
    /// </summary>
    public const string ProcedureStatsFallbackBySqlHandleSql = @"
SELECT plan_xml
FROM collect.oversized_plan_backlog
WHERE server_id = $1
AND   collector_name = 'procedure_stats'
AND   sql_handle = $2
AND   plan_xml IS NOT NULL
ORDER BY captured_at DESC
LIMIT 1;";

    /// <summary>
    /// The <c>procedure_stats</c> read fallback keyed on the object, as the Top Procedures grid groups. It joins the fact table
    /// exactly because module DMVs expose no offsets, so this collector's rows all carry the same fixed pair.
    /// </summary>
    public const string ProcedureStatsFallbackByObjectSql = @"
SELECT b.plan_xml
FROM procedure_stats AS ps
JOIN collect.oversized_plan_backlog AS b
  ON  b.server_id = ps.server_id
  AND b.collector_name = 'procedure_stats'
  AND b.plan_handle = ps.plan_handle
  AND b.sql_handle = ps.sql_handle
WHERE ps.server_id = $1
AND   ps.database_name = $2
AND   ps.schema_name = $3
AND   ps.object_name = $4
AND   b.plan_xml IS NOT NULL
ORDER BY ps.collection_time DESC
LIMIT 1;";

    /// <summary>
    /// #13520: the fetched over-cap plan of one procedure <c>plan_handle</c> ($2) on server $1. A history row names its handle, and
    /// the handle leads the primary key after the server and collector.
    /// </summary>
    public const string ProcedureStatsPlanByHandleSql = @"
SELECT plan_xml
FROM collect.oversized_plan_backlog
WHERE server_id = $1
AND   collector_name = 'procedure_stats'
AND   plan_handle = $2
AND   plan_xml IS NOT NULL
ORDER BY captured_at DESC
LIMIT 1;";

    /// <summary>
    /// #13520: the fetched over-cap plan of one <c>plan_handle</c>, when it is the plan with the asked-for hash: a primary key seek.
    /// $1 server_id, $2 plan_handle, $3 query_hash, $4 database_name, $5 query_plan_hash.
    /// <para>The table holds no plan hash and a statement can recompile under the same handle, so the hash is read from the plan. A plan
    /// that carries no hash, such as one the statement filter withheld, is taken by its handle.</para>
    /// </summary>
    public const string QueryStatsPlanByHandleSql = @"
SELECT plan_xml
FROM collect.oversized_plan_backlog
WHERE server_id = $1
AND   collector_name = 'query_stats'
AND   plan_handle = $2
AND   query_hash = $3
AND   database_name = $4
AND   plan_xml IS NOT NULL
AND   (strpos(plan_xml, 'QueryPlanHash=""' || $5::text || '""') > 0 OR strpos(plan_xml, 'QueryPlanHash=""') = 0)
ORDER BY captured_at DESC
LIMIT 1;";

    /// <summary>
    /// #13520: the fetched over-cap plan with one plan hash under any other handle. It searches every fetched plan of the query hash, so it
    /// runs only after <see cref="QueryStatsPlanByHandleSql"/> found nothing. $1 to $5 as there, $2 may be NULL.
    /// </summary>
    public const string QueryStatsPlanByPlanHashSql = @"
SELECT plan_xml
FROM collect.oversized_plan_backlog
WHERE server_id = $1
AND   collector_name = 'query_stats'
AND   plan_handle IS DISTINCT FROM $2::text
AND   query_hash = $3
AND   database_name = $4
AND   plan_xml IS NOT NULL
AND   strpos(plan_xml, 'QueryPlanHash=""' || $5::text || '""') > 0
ORDER BY captured_at DESC
LIMIT 1;";

    /// <summary>One claimed backlog row: its identity, and what the cap measured.</summary>
    /// <param name="CollectorName">Which collector saw it. The outcome statements address the full key.</param>
    /// <param name="Observation">The cache coordinates and the measured size.</param>
    /// <param name="AttemptCount">The row's <c>attempt_count</c>: times the plan overran a whole judging budget of its own.
    /// The sweep retires it at its limit (#5320).</param>
    /// <param name="Tried">Whether <c>last_attempt_at</c> is set. A tried row is judged on its own session (#5367).</param>
    public sealed record PendingPlan(string CollectorName, OversizedPlanObservation Observation, int AttemptCount = 0, bool Tried = false);

    /// <summary>
    /// Records this cycle's over-cap sightings for one server. Opens no connection when there are none.
    /// Never throws: a failed backlog write must not fail a collection cycle that stored its rows.
    /// </summary>
    /// <returns>The sightings the table reflects (not rows written): the batch less the new rows left out for the trim (#8789),
    /// or 0 when none were attempted or the write failed.</returns>
    public static async Task<int> RecordSightingsAsync(
        NpgsqlDataSource postgres,
        int serverId,
        string collectorName,
        IReadOnlyList<OversizedPlanObservation> observations,
        DateTime sightingUtc,
        int pendingRowCap,
        int maxRowsDroppedPerPass,
        ILogger? logger,
        CancellationToken cancellationToken,
        NpgsqlConnection? lentConnection = null)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(observations);

        if (observations.Count == 0)
        {
            return 0;
        }

        /* Naive-UTC storage: Npgsql 6+ infers timestamptz from Kind=Utc and silently zone-shifts — see
           PgCollectorRowWriter. */
        var seenAt = DateTime.SpecifyKind(sightingUtc, DateTimeKind.Unspecified);

        var count = observations.Count;
        var planHandles = new string[count];
        var sqlHandles = new string[count];
        var startOffsets = new int[count];
        var endOffsets = new int[count];
        var databaseNames = new string?[count];
        var queryHashes = new string?[count];
        var observedBytes = new long[count];

        for (var i = 0; i < count; i++)
        {
            var observation = observations[i];
            planHandles[i] = observation.PlanHandle;
            sqlHandles[i] = observation.SqlHandle;
            startOffsets[i] = observation.StatementStartOffset;
            endOffsets[i] = observation.StatementEndOffset;
            databaseNames[i] = observation.DatabaseName;
            queryHashes[i] = observation.QueryHash;
            observedBytes[i] = observation.ObservedBytes;
        }

        try
        {
            await using var lease = await StoreConnectionLease.TakeAsync(postgres, StoreSessionNames.OversizedPlanIntake, lentConnection, logger, cancellationToken).ConfigureAwait(false);
            await using var command = new NpgsqlCommand(RecordSightingsSql, lease.Connection);
            command.CommandTimeout = CommandTimeoutSeconds;

            /* $1..$12 in statement order. One statement, so the whole batch is one transaction. */
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = collectorName });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = planHandles });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = sqlHandles });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = startOffsets });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = endOffsets });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = databaseNames });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = queryHashes });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = observedBytes });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = seenAt });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = pendingRowCap });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = maxRowsDroppedPerPass });

            var notInserted = Convert.ToInt32(
                await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), CultureInfo.InvariantCulture);

            if (notInserted > 0)
            {
                logger?.LogDebug(
                    "Oversized-plan backlog: {Collector} on server {ServerId} did not insert {NotInserted} of {Total} new sighting(s) the trim would drop at once (#8789)",
                    collectorName, serverId, notInserted, count);
            }

            return count - notInserted;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug(
                "Oversized-plan backlog: {Collector} on server {ServerId} recorded none of {Total} sighting(s): {Message}",
                collectorName, serverId, count, ex.Message);
            return 0;
        }
    }
}
