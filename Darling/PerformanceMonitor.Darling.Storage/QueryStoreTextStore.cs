/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */


using System.Collections.Generic;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Where the query-text fetch lands statement text (#2150): one row per <c>(server_id, database_name, query_id)</c>, with the
/// text stored directly.
///
/// <para>Text stays out of the runtime-stats payload's <c>TOP ... WITH TIES ... ORDER BY last_execution_time</c> projection.
/// A Top-N Sort reads ALL its input and carries every output column, so choosing rows materializes <c>nvarchar(max)</c> text for
/// the whole qualifying set (time to first row 4.67 s against 0.45 s at 1,505 rows).</para>
///
/// <para>Not modeled on <see cref="QueryStorePlanMap"/>. Plan XML is enormous and duplicated, which buys the content-addressed
/// dimension and its liveness interlock. Query Store already de-duplicates text, so storing it inline avoids an interlock whose
/// failure mode is silently missing text. PostgreSQL TOASTs the column.</para>
/// </summary>
public static class QueryStoreTextStore
{
    public const string TableName = "collect.query_store_text";

    /// <summary>
    /// The text row's own liveness column. The table is a keyed store with no time dimension, so it is pruned on liveness rather
    /// than by <c>drop_chunks</c>, as <see cref="QueryStorePlanMap"/> is. The touch's stamp is <see cref="QueryStoreTextSeen"/>'s.
    /// This column moves on every upsert and once per <see cref="QueryStoreTextSeen.TextRowRefreshHours"/> hours on a touch, and a
    /// text's effective stamp is the later of the two.
    /// </summary>
    public const string LastSeenColumn = "last_seen";

    /// <summary>
    /// Days ADDED to the widest fact retention before text is eligible to go. Text must outlive the rows that reference it:
    /// retiring it early leaves facts whose statement reads as absent, which nothing distinguishes from a statement that never had text.
    /// </summary>
    public const int PruneMarginDays = 2;

    /// <summary>
    /// The collectors whose fact rows carry a <c>query_id</c> this table resolves to text. The prune horizon is the widest
    /// effective retention among them (<c>DarlingRetention.WidestEffectiveRetentionDays</c>).
    /// </summary>
    public static readonly IReadOnlyList<string> ReferencingCollectors = new[] { "query_store", "query_store_forced_plans", "query_store_hints" };

    /* This const mirrors the IMMUTABLE V74 migration rung and stays byte-frozen with it. The live table differs
       in two ways. V149 (#4250) drops the last_seen btree index and sets fillfactor 90, so an update of last_seen
       changes no indexed column and stays heap-only where the page has room. V281 (#9043) keeps the liveness stamp
       the touch moves every cycle in collect.query_store_text_seen (QueryStoreTextSeen), because the pages of a busy
       store are full: an update that is not heap-only writes a new copy of the whole text row and every trigram of
       it into the GIN index. This table's own last_seen is written by the upsert and by RefreshTextRowSql below,
       and the prune reads the seen table (QueryStoreTextSeen.PruneSql), so nothing scans this heap for last_seen. */
    public const string CreateTableSql = @"CREATE TABLE IF NOT EXISTS collect.query_store_text (
    server_id integer NOT NULL,
    database_name text NOT NULL,
    query_id bigint NOT NULL,
    query_sql_text text,
    last_seen timestamp NOT NULL,
    PRIMARY KEY (server_id, database_name, query_id)
);";

    /// <summary>
    /// Records what a text fetch landed.
    ///
    /// <para>The conflict arm overwrites the TEXT, not just the stamp. <c>query_id</c> is unique within a database only until Query
    /// Store is reset, and id 5 afterwards is a different statement. The <see cref="ProbeSql"/> hash comparison brings us back to
    /// re-read it (#2312), and touching only <c>last_seen</c> would leave the old text attached to the new id.</para>
    ///
    /// <para><c>ORDER BY</c> on the conflict key because concurrent batches touching overlapping keys in different orders deadlock
    /// (#1801). The <c>WHERE EXCLUDED.last_seen &gt;=</c> guard keeps the stamp monotonic so an out-of-order write cannot age a row
    /// into the prune's reach. <c>query_hash</c> takes EXCLUDED only when the fetch carried one.</para>
    ///
    /// <para>The seen row of each inserted text row is written by the table's statement trigger
    /// (<see cref="QueryStoreTextSeen.TriggerSql"/>) after this statement's rows, so text rows lock first and seen rows second.</para>
    /// </summary>
    public const string UpsertSql = @"INSERT INTO collect.query_store_text
    (server_id, database_name, query_id, query_sql_text, query_hash, last_seen)
SELECT server_id, database_name, query_id, query_sql_text, query_hash, stamped
FROM unnest($1::integer[], $2::text[], $3::bigint[], $4::text[], $5::text[], $6::timestamp[])
     AS batch(server_id, database_name, query_id, query_sql_text, query_hash, stamped)
ORDER BY server_id, database_name, query_id
ON CONFLICT (server_id, database_name, query_id) DO UPDATE SET
    query_sql_text = EXCLUDED.query_sql_text,
    query_hash = COALESCE(EXCLUDED.query_hash, query_store_text.query_hash),
    last_seen = EXCLUDED.last_seen
WHERE EXCLUDED.last_seen >= query_store_text.last_seen";

    /// <summary>
    /// The first statement of the text side's touch (#2312, #9043): refreshes the text row's own <c>last_seen</c> for every
    /// referenced statement whose stamp is more than <see cref="QueryStoreTextSeen.TextRowRefreshInterval"/> behind, and adopts the
    /// batch's <c>query_hash</c> where the stored one is NULL.
    ///
    /// <para>The refresh exists for a rollback: a build that prunes on this column must find every live text inside its cutoff
    /// (<see cref="QueryStoreTextSeen.TextRowRefreshHours"/>). Most cycles write nothing.</para>
    ///
    /// <para>It runs before <see cref="TouchSeenSql"/> in one transaction (<see cref="QueryStoreFetchProbe.TouchAndProbeTextsAsync"/>)
    /// so text rows lock first. Two statements, not two data-modifying CTEs, because PostgreSQL does not define their order.</para>
    /// </summary>
    public static readonly string RefreshTextRowSql = @"WITH stale AS (
    SELECT t.server_id, t.database_name, t.query_id, batch.query_hash AS live_hash
    FROM collect.query_store_text AS t
    JOIN unnest($1::integer[], $2::text[], $3::bigint[], $4::text[])
         AS batch(server_id, database_name, query_id, query_hash)
      ON  batch.server_id = t.server_id
      AND batch.database_name = t.database_name
      AND batch.query_id = t.query_id
    WHERE t.last_seen < $5::timestamp - " + QueryStoreTextSeen.TextRowRefreshInterval + @"
       OR (t.query_hash IS NULL AND batch.query_hash IS NOT NULL)
    ORDER BY t.server_id, t.database_name, t.query_id
)
UPDATE collect.query_store_text AS t
SET last_seen = GREATEST(t.last_seen, $5::timestamp),
    query_hash = COALESCE(t.query_hash, x.live_hash)
FROM stale AS x
WHERE t.server_id = x.server_id
  AND t.database_name = x.database_name
  AND t.query_id = x.query_id";

    /// <summary>
    /// The second statement of the touch: the liveness stamp on <see cref="QueryStoreTextSeen"/>. For every referenced statement the
    /// store holds text for, it writes <c>last_seen</c> when the seen row is more than
    /// <see cref="QueryStoreLivenessTouchGuard.GuardInterval"/> behind, and inserts the seen row when there is none (a text row
    /// written while the insert trigger was off).
    ///
    /// <para>The guard width is the plan side's, defined in one place: the horizons are multi-day, so one update per row per window
    /// is enough. It derives from the smaller prune margin, so it is conservative against <see cref="PruneMarginDays"/>.</para>
    ///
    /// <para>The guard sits twice. In the select, because <c>ON CONFLICT DO UPDATE</c> locks every conflicting row whether or not
    /// its <c>WHERE</c> passes, and a row lock is a page write. And on the conflict arm, for a row another session stamped between
    /// this statement's read and its write.</para>
    /// </summary>
    public static readonly string TouchSeenSql = @"INSERT INTO collect.query_store_text_seen AS s
    (server_id, database_name, query_id, last_seen)
SELECT t.server_id, t.database_name, t.query_id, $5::timestamp
FROM unnest($1::integer[], $2::text[], $3::bigint[], $4::text[])
     AS batch(server_id, database_name, query_id, query_hash)
JOIN collect.query_store_text AS t
  ON  t.server_id = batch.server_id
  AND t.database_name = batch.database_name
  AND t.query_id = batch.query_id
LEFT JOIN collect.query_store_text_seen AS cur
  ON  cur.server_id = batch.server_id
  AND cur.database_name = batch.database_name
  AND cur.query_id = batch.query_id
WHERE cur.query_id IS NULL
   OR cur.last_seen < $5::timestamp - " + QueryStoreLivenessTouchGuard.GuardInterval + @"
ORDER BY t.server_id, t.database_name, t.query_id
ON CONFLICT (server_id, database_name, query_id) DO UPDATE
SET last_seen = EXCLUDED.last_seen
WHERE s.last_seen < $5::timestamp - " + QueryStoreLivenessTouchGuard.GuardInterval;

    /// <summary>
    /// The third statement: the missing-set probe (#2312), the single-table sibling of <see cref="QueryStorePlanMap.TouchAndProbeSql"/>.
    /// Per batch row, whether the store holds the text and whether the stored hash still matches the live one. <c>hash_stale</c> is
    /// the Query Store RESET detector: ids renumber, so id 5 with a different hash names a different statement and its text is
    /// refetched within one cycle. A hash <see cref="RefreshTextRowSql"/> adopted in this pass reads as current.
    ///
    /// <para><c>stamped_at</c> is the seen row's <c>last_seen</c> as <see cref="TouchSeenSql"/> left it, read in the same transaction,
    /// and NULL for a text the store does not hold. The probe cache counts a confirmation from it
    /// (<see cref="FetchProbeVerdict.ConfirmedAtUtc"/>), so a cached text is probed again when the guard lets its seen row be
    /// written.</para>
    /// </summary>
    public const string ProbeSql = @"SELECT
    batch.server_id,
    batch.database_name,
    batch.query_id,
    (t.query_id IS NOT NULL) AS resolved,
    (t.query_id IS NOT NULL AND t.query_hash IS NOT NULL AND batch.query_hash IS NOT NULL
        AND t.query_hash <> batch.query_hash) AS hash_stale,
    CASE WHEN t.query_id IS NOT NULL THEN s.last_seen END AS stamped_at
FROM unnest($1::integer[], $2::text[], $3::bigint[], $4::text[])
     AS batch(server_id, database_name, query_id, query_hash)
LEFT JOIN collect.query_store_text AS t
       ON  t.server_id = batch.server_id
       AND t.database_name = batch.database_name
       AND t.query_id = batch.query_id
LEFT JOIN collect.query_store_text_seen AS s
       ON  s.server_id = batch.server_id
       AND s.database_name = batch.database_name
       AND s.query_id = batch.query_id
ORDER BY batch.server_id, batch.database_name, batch.query_id";

    /* The prune retires text whose facts have all aged out, and it is QueryStoreTextSeen.PruneSql: one sequential scan
       of the narrow seen table, a primary-key probe of the text row for each seen row behind the cutoff, and a
       ctid delete, row-capped at DarlingRetention.LivenessTouchedTablePruneRowCap with no ORDER BY (see
       DarlingRetention.UnorderedRowCappedDeleteSql for why a fixed cutoff needs none). The cap's sizing comes from
       the field's last_seen age histogram: this table's rows retire up to ~32 days old, ~150k-220k rows/day.

       Safe to run against live data because a text is retired only when BOTH stamps are behind the cutoff, and
       every pass that re-observes a statement refreshes the seen stamp, and the text row's own once it trails by
       QueryStoreTextSeen.TextRowRefreshHours: a row can only fall behind the cutoff once nothing has referenced it
       for the retention window, and re-fetching text for a statement that comes back is one row through the probe. */
}
