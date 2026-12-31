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
/// Where the query-text fetch lands statement text (#2150), one row per <c>(server_id, database_name, query_id)</c>.
/// <para>Text stays out of the runtime-stats <c>TOP ... WITH TIES ... ORDER BY</c> projection, because a Top-N Sort carries
/// every output column and would materialize <c>nvarchar(max)</c> text for the whole set.</para>
/// <para>Unlike <see cref="QueryStorePlanMap"/>, text is inline: Query Store de-duplicates it, and a content-addressed
/// interlock could silently lose text. PostgreSQL TOASTs the column.</para>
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

    /// <summary>The store schema version that has <c>first_compiled</c>.</summary>
    public const int FirstCompiledVersion = 423;

    /// <summary>
    /// V423 (#14177): when Query Store first compiled the statement of this text, naive UTC. NULL is not known. A living
    /// <c>query_id</c> keeps this time while its hash changes, and an id given to another statement has a later one.
    /// </summary>
    public const string AddFirstCompiledSql =
        "ALTER TABLE collect.query_store_text ADD COLUMN IF NOT EXISTS first_compiled timestamp;";

    /// <summary>What a reader shows for figures of an earlier statement of the same <c>query_id</c>.</summary>
    public const string TextNotKept = "(Text not kept: Query Store gave this query id to another statement)";

    /// <summary>
    /// SQL for the text of figures that last ran at <paramref name="lastExecutionSql"/> (naive UTC): <see cref="TextNotKept"/> when the
    /// stored statement was first compiled after them, else the stored text. A NULL on either side gives the stored text.
    /// </summary>
    public static string TextFor(string textAlias, string lastExecutionSql) =>
        $"CASE WHEN {textAlias}.first_compiled > {lastExecutionSql} THEN '{TextNotKept}' ELSE {textAlias}.query_sql_text END";

    /// <summary>
    /// SQL that is true when figures that last ran at <paramref name="lastExecutionSql"/> (naive UTC) can belong to the stored
    /// statement, and never NULL: a NULL on either side is true, as in <see cref="TextFor"/>.
    /// </summary>
    public static string OfThisStatement(string textAlias, string lastExecutionSql) =>
        $"(({textAlias}.first_compiled > {lastExecutionSql}) IS NOT TRUE)";

    /// <summary>
    /// <see cref="OfThisStatement(string, string)"/> for a row that knows its statement's hash. A text stored without its first compile
    /// time is of another statement when both hashes are known and differ (#10262).
    /// </summary>
    public static string OfThisStatement(string textAlias, string lastExecutionSql, string queryHashSql) =>
        $"({OfThisStatement(textAlias, lastExecutionSql)} AND ({textAlias}.first_compiled IS NOT NULL OR {textAlias}.query_hash IS NULL"
        + $" OR {queryHashSql} IS NULL OR {textAlias}.query_hash = {queryHashSql}))";

    /// <summary>
    /// Records what a text fetch landed.
    /// <para>The conflict arm overwrites the TEXT: a Query Store reset reuses <c>query_id</c> for a different statement
    /// (#2312). It overwrites <c>first_compiled</c> too, with NULL when the fetch has none, because a text and its time come from
    /// the same fetch (#14177). <c>ORDER BY</c> the conflict key, because concurrent batches in different orders deadlock (#1801). The
    /// <c>WHERE</c> keeps the stamp monotonic, so an out-of-order write cannot age a row into the prune.</para>
    /// <para>The statement trigger (<see cref="QueryStoreTextSeen.TriggerSql"/>) writes seen rows after, so text rows lock
    /// first.</para>
    /// </summary>
    public const string UpsertSql = @"INSERT INTO collect.query_store_text
    (server_id, database_name, query_id, query_sql_text, query_hash, last_seen, first_compiled)
SELECT server_id, database_name, query_id, query_sql_text, query_hash, stamped, first_compiled
FROM unnest($1::integer[], $2::text[], $3::bigint[], $4::text[], $5::text[], $6::timestamp[], $7::timestamp[])
     AS batch(server_id, database_name, query_id, query_sql_text, query_hash, stamped, first_compiled)
ORDER BY server_id, database_name, query_id
ON CONFLICT (server_id, database_name, query_id) DO UPDATE SET
    query_sql_text = EXCLUDED.query_sql_text,
    query_hash = COALESCE(EXCLUDED.query_hash, query_store_text.query_hash),
    last_seen = EXCLUDED.last_seen,
    first_compiled = EXCLUDED.first_compiled
WHERE EXCLUDED.last_seen >= query_store_text.last_seen";

    /// <summary>
    /// First statement of the touch (#2312, #9043): refreshes a referenced text row's <c>last_seen</c> when it is over
    /// <see cref="QueryStoreTextSeen.TextRowRefreshInterval"/> behind, and adopts <c>query_hash</c> where NULL. The refresh
    /// keeps every live text inside the cutoff of an older build that prunes on this column, for a rollback.
    /// <para>Runs before <see cref="TouchSeenSql"/> in one transaction so text rows lock first. Two statements, because
    /// PostgreSQL does not order data-modifying CTEs.</para>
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
    /// Second statement of the touch: stamps <see cref="QueryStoreTextSeen"/> when more than
    /// <see cref="QueryStoreLivenessTouchGuard.GuardInterval"/> behind, inserting a missing seen row (text written while the
    /// trigger was off).
    /// <para>The guard sits twice: <c>ON CONFLICT DO UPDATE</c> locks every conflicting row, a page write, even when its
    /// <c>WHERE</c> fails, and the conflict arm covers a concurrent stamp.</para>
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
    /// Third statement: the missing-set probe (#2312). Per batch row, whether the text is held and its hash still matches.
    /// <c>hash_stale</c> is a reason to read the text again, not proof of a Query Store reset: a living id can change its hash (#14177).
    /// <para><c>stamped_at</c> is the seen row's <c>last_seen</c> read in the same transaction, NULL if not held. The probe cache
    /// counts confirmation from it (<see cref="FetchProbeVerdict.ConfirmedAtUtc"/>).</para>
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
