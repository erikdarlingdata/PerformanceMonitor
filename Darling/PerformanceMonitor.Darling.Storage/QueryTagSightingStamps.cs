/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V327 (#10099): <c>collect.query_tag_sighting_stamps</c>, the last-seen stamp of a sighting still being seen. Moving the
/// stamp on the sighting row would rewrite its text sample and every index, so it lives here as a heap-only update.
/// <para>Last-seen is the later of the two stamps, and every reader reads both (<see cref="QueryTagRuleStore.ReadSightingsAsync"/>,
/// <see cref="RestampLiveSql"/>, <see cref="QueryTagSlimSightings.MoveSliceSql"/>). The purge deletes stamps below its move
/// point (<see cref="PruneSql"/>).</para>
/// <para>A flush never stamps a row the purge's move deletes: it takes <see cref="StampGateSql"/> (shared, no wait) and the
/// move takes it exclusively (<see cref="MoveLockSql"/>). The pass reads the clock under that lock
/// (<see cref="RestampBarrierClockSql"/>), releases it, chunk-restamps, then the move retakes it and restamps stamps at or past
/// that clock less the backdate (<see cref="RestampSinceSql"/>). A flush that finds the lock held stamps next flush.</para>
/// </summary>
public static class QueryTagSightingStamps
{
    /// <summary>The store schema version that has the table.</summary>
    public const int Version = 327;

    public const string Table = "collect.query_tag_sighting_stamps";

    /// <summary>
    /// The DDL of the rung. One plain table created empty and its unique index: no data moves. Every statement is idempotent.
    /// The fillfactor leaves room on each page for the next version of its rows, so a stamp move stays on its page.
    /// </summary>
    public const string CreateSql = """
CREATE TABLE IF NOT EXISTS collect.query_tag_sighting_stamps (
    server_id integer NOT NULL,
    key_kind text NOT NULL,
    key text NOT NULL,
    database_name text,
    application_name text,
    login_name text,
    host_name text,
    last_seen timestamptz NOT NULL
) WITH (fillfactor = 70);

CREATE UNIQUE INDEX IF NOT EXISTS ux_query_tag_sighting_stamps_key
    ON collect.query_tag_sighting_stamps (server_id, key_kind, key, COALESCE(application_name, ''), COALESCE(login_name, ''), COALESCE(host_name, ''), COALESCE(database_name, ''));

COMMENT ON TABLE collect.query_tag_sighting_stamps IS 'The last plain re-sighting of a query-tag sighting that is still being seen. A sighting was last seen at the later of this stamp and its own last_seen. No index on last_seen, so a stamp move is a heap-only update.';
""";

    /// <summary>
    /// The two-number advisory lock key that orders a flush's stamp against the purge's move of a slice, shared by
    /// <see cref="StampGateSql"/> and <see cref="MoveLockSql"/>: the issue number and the schema version of the stamp table. It is text
    /// because a constant interpolated string takes only constant strings.
    /// </summary>
    public const string AdvisoryKey = "10099, 327";

    /// <summary>
    /// The gate a flush passes before its stamp statement, in the transaction that holds it: a shared transaction-level advisory lock,
    /// taken without waiting. It returns false while the purge's move of a slice holds the lock (<see cref="MoveLockSql"/>), and the
    /// flush then writes no stamp (the key is in the slice being moved, and the next flush stamps it again). A flush holding the lock
    /// keeps the move from starting until its stamp has committed, so the move's restamp reads it.
    /// </summary>
    public const string StampGateSql = $"SELECT pg_try_advisory_xact_lock_shared({AdvisoryKey})";

    /// <summary>
    /// The lock the purge's move of a slice takes before it restamps and deletes: an exclusive transaction-level advisory lock on the key
    /// <see cref="StampGateSql"/> shares, held to the end of the move's transaction. It waits for stamp transactions in flight, and no
    /// stamp is written after, so the restamp sees every stamp for the slice's rows. The pass's barrier takes the same lock for a moment
    /// before its chunked restamp.
    /// </summary>
    public const string MoveLockSql = $"SELECT pg_advisory_xact_lock({AdvisoryKey})";

    /// <summary>
    /// Moves the stamp of each flushed identity whose sighting and stamp rows are both older than the refresh width, to
    /// <c>statement_timestamp()</c> less the backdate: unlike <c>now()</c> it follows the <see cref="StampGateSql"/> grant that
    /// the purge barrier orders by. <c>$1..$7</c> identity arrays, <c>$8</c> backdate, <c>$9</c> refresh width.
    /// <para>Runs after the sighting upsert, in a transaction after the gate. The stamp test is also in the conflict arm's
    /// <c>WHERE</c>, for a concurrent flush. Rows keep the caller's identity order.</para>
    /// </summary>
    public const string StampSql = """
INSERT INTO collect.query_tag_sighting_stamps AS t
    (server_id, key_kind, key, database_name, application_name, login_name, host_name, last_seen)
SELECT u.server_id, u.key_kind, u.key, u.database_name, u.application_name, u.login_name, u.host_name, statement_timestamp() - $8::interval
FROM unnest($1::integer[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[])
    WITH ORDINALITY AS u(server_id, key_kind, key, database_name, application_name, login_name, host_name, ord)
WHERE NOT EXISTS (
        SELECT 1 FROM collect.query_tag_sighting_stamps AS p
        WHERE p.server_id = u.server_id AND p.key_kind = u.key_kind AND p.key = u.key
          AND COALESCE(p.application_name, '') = COALESCE(u.application_name, '')
          AND COALESCE(p.login_name, '') = COALESCE(u.login_name, '')
          AND COALESCE(p.host_name, '') = COALESCE(u.host_name, '')
          AND COALESCE(p.database_name, '') = COALESCE(u.database_name, '')
          AND p.last_seen >= statement_timestamp() - $8::interval - $9::interval)
  AND EXISTS (
        SELECT 1 FROM collect.query_tag_sightings AS s
        WHERE s.server_id = u.server_id AND s.key_kind = u.key_kind AND s.key = u.key
          AND COALESCE(s.application_name, '') = COALESCE(u.application_name, '')
          AND COALESCE(s.login_name, '') = COALESCE(u.login_name, '')
          AND COALESCE(s.host_name, '') = COALESCE(u.host_name, '')
          AND COALESCE(s.database_name, '') = COALESCE(u.database_name, '')
          AND s.last_seen < statement_timestamp() - $8::interval - $9::interval)
ORDER BY u.ord
ON CONFLICT (server_id, key_kind, key, COALESCE(application_name, ''), COALESCE(login_name, ''), COALESCE(host_name, ''), COALESCE(database_name, ''))
DO UPDATE SET last_seen = EXCLUDED.last_seen
WHERE t.last_seen < EXCLUDED.last_seen - $9::interval
""";

    /// <summary>
    /// The hours of <c>last_seen</c> one restamp statement covers. A purge slice is a day of live keys, thousands of cold wide-row writes
    /// (12,643 rows in 59.5 s on a lab store), so the restamp runs one chunk per statement and transaction. Statements stay inside the
    /// purge's command timeout, row locks of live keys are held for a chunk not the slice, and a failed chunk leaves the earlier ones
    /// restamped.
    /// </summary>
    public const int RestampChunkHours = 4;

    /// <summary>
    /// The settings a purge statement that joins the sighting rows to the stamps runs under, on top of the slice delete's
    /// <c>enable_indexscan = off</c>: no nested loop and no merge join, so the stamps are read once and hash joined instead of probing the
    /// sightings identity index once a stamp into a heap of every day. A <c>work_mem</c> that holds the hash keeps the slice's bitmap exact
    /// (it went lossy at the default 4 MB on a lab store). <c>SET LOCAL</c>, so they end with the purge's transaction.
    /// </summary>
    public const string SliceJoinSettingsSql = "SET LOCAL enable_nestloop = off; SET LOCAL enable_mergejoin = off; SET LOCAL work_mem = '128MB'";

    /// <summary>
    /// Restamps the live keys of one chunk of a purge slice, lifting their rows out of the expired range. <c>$1</c> cutoff,
    /// <c>$2</c>/<c>$3</c> chunk bounds. A sighting with a stamp under the cutoff expires, and its slim row takes the later time
    /// (<see cref="QueryTagSlimSightings.MoveSliceSql"/>). The purge runs it chunk by chunk, then <see cref="RestampSinceSql"/>.
    /// </summary>
    public const string RestampLiveSql = """
UPDATE collect.query_tag_sightings AS w SET last_seen = p.last_seen
FROM collect.query_tag_sighting_stamps AS p
WHERE w.last_seen >= $2 AND w.last_seen < $3 AND w.last_seen < $1
  AND p.last_seen >= $1
  AND p.server_id = w.server_id AND p.key_kind = w.key_kind AND p.key = w.key
  AND COALESCE(p.application_name, '') = COALESCE(w.application_name, '')
  AND COALESCE(p.login_name, '') = COALESCE(w.login_name, '')
  AND COALESCE(p.host_name, '') = COALESCE(w.host_name, '')
  AND COALESCE(p.database_name, '') = COALESCE(w.database_name, '')
""";

    /// <summary>
    /// The first statement of the pass's barrier, before the chunked restamp of a slice: it sets <c>lock_timeout</c> for the transaction
    /// (<c>$1</c> is the interval as text, such as <c>30s</c>), so the exclusive lock request that follows (<see cref="MoveLockSql"/>)
    /// fails with SQLSTATE 55P03 instead of waiting without end on a stalled stamp transaction.
    /// </summary>
    public const string RestampBarrierSettingSql = "SELECT set_config('lock_timeout', $1, true)";

    /// <summary>
    /// Run under the move lock: wall clock less the writer's backdate (<c>$1</c>), the lower bound for
    /// <see cref="RestampSinceSql"/>. A stamp transaction that got <see cref="StampGateSql"/> earlier has committed, and a later
    /// one stamps at or past this bound. A waiting exclusive lock refuses new gates. No stamp transaction lifetime is assumed.
    /// </summary>
    public const string RestampBarrierClockSql = "SELECT clock_timestamp() - $1::interval";

    /// <summary>
    /// The settings <see cref="RestampSinceSql"/> runs under on top of the slice delete's scan setting: no hash join and no merge join, so
    /// the few stamps at or past the bound are each looked up in the sightings identity index, not hashed against the whole slice.
    /// <see cref="RestampSinceSettingsEndSql"/> puts them back for the move.
    /// </summary>
    public const string RestampSinceSettingsSql = "SET LOCAL enable_hashjoin = off; SET LOCAL enable_mergejoin = off";

    /// <summary>Returns the two settings of <see cref="RestampSinceSettingsSql"/> to their defaults.</summary>
    public const string RestampSinceSettingsEndSql = "SET LOCAL enable_hashjoin TO DEFAULT; SET LOCAL enable_mergejoin TO DEFAULT";

    /// <summary>
    /// The restamp inside the move's transaction, after <see cref="MoveLockSql"/>, so no stamp can arrive after it. <c>$1</c>
    /// cutoff, <c>$2</c>/<c>$3</c> slice bounds, <c>$4</c> the <see cref="RestampBarrierClockSql"/> bound, which limits it to
    /// stamps written during the pass so <see cref="RestampSinceSettingsSql"/> plans index lookups.
    /// </summary>
    public const string RestampSinceSql = """
UPDATE collect.query_tag_sightings AS w SET last_seen = p.last_seen
FROM collect.query_tag_sighting_stamps AS p
WHERE w.last_seen >= $2 AND w.last_seen < $3 AND w.last_seen < $1
  AND p.last_seen >= $1 AND p.last_seen >= $4
  AND p.server_id = w.server_id AND p.key_kind = w.key_kind AND p.key = w.key
  AND COALESCE(p.application_name, '') = COALESCE(w.application_name, '')
  AND COALESCE(p.login_name, '') = COALESCE(w.login_name, '')
  AND COALESCE(p.host_name, '') = COALESCE(w.host_name, '')
  AND COALESCE(p.database_name, '') = COALESCE(w.database_name, '')
""";

    /// <summary>
    /// Deletes the stamps below <c>$1</c>, the point the sightings move has passed. Every sighting below it was moved out or folded to a
    /// later stamp. The table has no index on <c>last_seen</c>, so this reads the whole table, which is as small as the keys still being seen.
    /// </summary>
    public const string PruneSql = "DELETE FROM collect.query_tag_sighting_stamps WHERE last_seen < $1";

    /// <summary>
    /// Sightings last seen (the later of the two stamps) since <c>$1</c> for server <c>$2</c> (NULL = all), at most <c>$3</c>.
    /// #12706: a cut lands in one key only. A stamp with no sighting row names nothing, so a short page is re-read with
    /// <see cref="ReadSightingsOrphanFreeSql"/>. #12832: keys sorted before the last join (<c>OFFSET 0</c>) let it stop at the limit.
    /// </summary>
    public const string ReadSightingsSql = """
WITH c AS (
    (SELECT server_id, key_kind, key, application_name, login_name, host_name, database_name, last_seen
     FROM collect.query_tag_sightings WHERE last_seen >= $1 AND ($2::integer IS NULL OR server_id = $2)
     ORDER BY last_seen DESC, server_id, key_kind, key LIMIT $3)
    UNION ALL
    (SELECT server_id, key_kind, key, application_name, login_name, host_name, database_name, last_seen
     FROM collect.query_tag_sighting_stamps WHERE last_seen >= $1 AND ($2::integer IS NULL OR server_id = $2)
     ORDER BY last_seen DESC, server_id, key_kind, key LIMIT $3)
), d AS (
    SELECT server_id, key_kind, key, COALESCE(application_name, '') AS a, COALESCE(login_name, '') AS l, COALESCE(host_name, '') AS h, COALESCE(database_name, '') AS db, max(last_seen) AS last_seen
    FROM c GROUP BY 1, 2, 3, 4, 5, 6, 7
    ORDER BY max(last_seen) DESC, server_id, key_kind, key LIMIT $3
), k AS (
    SELECT d.server_id, d.key_kind, d.key, max(d.last_seen) AS key_seen, sum(count(*)) OVER () AS picked
    FROM d JOIN collect.query_tag_sightings AS w
      ON w.server_id = d.server_id AND w.key_kind = d.key_kind AND w.key = d.key
     AND COALESCE(w.application_name, '') = d.a AND COALESCE(w.login_name, '') = d.l AND COALESCE(w.host_name, '') = d.h AND COALESCE(w.database_name, '') = d.db
    GROUP BY d.server_id, d.key_kind, d.key
)
SELECT w.server_id, w.key_kind, w.key, w.database_name, w.object_name, w.application_name, w.login_name, w.host_name, w.text_sample,
       GREATEST(w.last_seen, p.last_seen), k.picked::bigint
FROM (SELECT * FROM k ORDER BY key_seen DESC, server_id, key_kind, key OFFSET 0) AS k
CROSS JOIN LATERAL (
    SELECT w.* FROM collect.query_tag_sightings AS w
    WHERE w.server_id = k.server_id AND w.key_kind = k.key_kind AND w.key = k.key AND w.last_seen >= $1
    UNION ALL
    SELECT w.* FROM collect.query_tag_sighting_stamps AS moved
    JOIN collect.query_tag_sightings AS w
      ON w.server_id = moved.server_id AND w.key_kind = moved.key_kind AND w.key = moved.key
     AND COALESCE(w.application_name, '') = COALESCE(moved.application_name, '') AND COALESCE(w.login_name, '') = COALESCE(moved.login_name, '')
     AND COALESCE(w.host_name, '') = COALESCE(moved.host_name, '') AND COALESCE(w.database_name, '') = COALESCE(moved.database_name, '')
    WHERE moved.server_id = k.server_id AND moved.key_kind = k.key_kind AND moved.key = k.key AND moved.last_seen >= $1 AND w.last_seen < $1
) AS w
LEFT JOIN LATERAL (
    SELECT stamped.last_seen FROM collect.query_tag_sighting_stamps AS stamped
    WHERE stamped.server_id = w.server_id AND stamped.key_kind = w.key_kind AND stamped.key = w.key
      AND COALESCE(stamped.application_name, '') = COALESCE(w.application_name, '') AND COALESCE(stamped.login_name, '') = COALESCE(w.login_name, '')
      AND COALESCE(stamped.host_name, '') = COALESCE(w.host_name, '') AND COALESCE(stamped.database_name, '') = COALESCE(w.database_name, '')
    LIMIT 1
) AS p ON true
WHERE GREATEST(w.last_seen, p.last_seen) >= $1
ORDER BY k.key_seen DESC, k.server_id, k.key_kind, k.key, GREATEST(w.last_seen, p.last_seen) DESC
LIMIT $3
""";

    /// <summary>
    /// <see cref="ReadSightingsSql"/> with stamps that have no sighting row dropped before the cut, so none takes a place in the limit.
    /// It probes the sightings once for each stamp in the window, so it is the second read of a short page, not the first.
    /// </summary>
    public const string ReadSightingsOrphanFreeSql = """
WITH c AS (
    (SELECT server_id, key_kind, key, application_name, login_name, host_name, database_name, last_seen
     FROM collect.query_tag_sightings WHERE last_seen >= $1 AND ($2::integer IS NULL OR server_id = $2)
     ORDER BY last_seen DESC, server_id, key_kind, key LIMIT $3)
    UNION ALL
    (SELECT p.server_id, p.key_kind, p.key, p.application_name, p.login_name, p.host_name, p.database_name, p.last_seen
     FROM collect.query_tag_sighting_stamps AS p
     WHERE p.last_seen >= $1 AND ($2::integer IS NULL OR p.server_id = $2)
       AND EXISTS (
           SELECT 1 FROM collect.query_tag_sightings AS w
           WHERE w.server_id = p.server_id AND w.key_kind = p.key_kind AND w.key = p.key
             AND COALESCE(w.application_name, '') = COALESCE(p.application_name, '')
             AND COALESCE(w.login_name, '') = COALESCE(p.login_name, '')
             AND COALESCE(w.host_name, '') = COALESCE(p.host_name, '')
             AND COALESCE(w.database_name, '') = COALESCE(p.database_name, ''))
     ORDER BY p.last_seen DESC, p.server_id, p.key_kind, p.key LIMIT $3)
), d AS (
    SELECT server_id, key_kind, key, COALESCE(application_name, '') AS a, COALESCE(login_name, '') AS l, COALESCE(host_name, '') AS h, COALESCE(database_name, '') AS db, max(last_seen) AS last_seen
    FROM c GROUP BY 1, 2, 3, 4, 5, 6, 7
    ORDER BY max(last_seen) DESC, server_id, key_kind, key LIMIT $3
), k AS (
    SELECT d.server_id, d.key_kind, d.key, max(d.last_seen) AS key_seen, sum(count(*)) OVER () AS picked
    FROM d JOIN collect.query_tag_sightings AS w
      ON w.server_id = d.server_id AND w.key_kind = d.key_kind AND w.key = d.key
     AND COALESCE(w.application_name, '') = d.a AND COALESCE(w.login_name, '') = d.l AND COALESCE(w.host_name, '') = d.h AND COALESCE(w.database_name, '') = d.db
    GROUP BY d.server_id, d.key_kind, d.key
)
SELECT w.server_id, w.key_kind, w.key, w.database_name, w.object_name, w.application_name, w.login_name, w.host_name, w.text_sample,
       GREATEST(w.last_seen, p.last_seen), k.picked::bigint
FROM (SELECT * FROM k ORDER BY key_seen DESC, server_id, key_kind, key OFFSET 0) AS k
CROSS JOIN LATERAL (
    SELECT w.* FROM collect.query_tag_sightings AS w
    WHERE w.server_id = k.server_id AND w.key_kind = k.key_kind AND w.key = k.key AND w.last_seen >= $1
    UNION ALL
    SELECT w.* FROM collect.query_tag_sighting_stamps AS moved
    JOIN collect.query_tag_sightings AS w
      ON w.server_id = moved.server_id AND w.key_kind = moved.key_kind AND w.key = moved.key
     AND COALESCE(w.application_name, '') = COALESCE(moved.application_name, '') AND COALESCE(w.login_name, '') = COALESCE(moved.login_name, '')
     AND COALESCE(w.host_name, '') = COALESCE(moved.host_name, '') AND COALESCE(w.database_name, '') = COALESCE(moved.database_name, '')
    WHERE moved.server_id = k.server_id AND moved.key_kind = k.key_kind AND moved.key = k.key AND moved.last_seen >= $1 AND w.last_seen < $1
) AS w
LEFT JOIN LATERAL (
    SELECT stamped.last_seen FROM collect.query_tag_sighting_stamps AS stamped
    WHERE stamped.server_id = w.server_id AND stamped.key_kind = w.key_kind AND stamped.key = w.key
      AND COALESCE(stamped.application_name, '') = COALESCE(w.application_name, '') AND COALESCE(stamped.login_name, '') = COALESCE(w.login_name, '')
      AND COALESCE(stamped.host_name, '') = COALESCE(w.host_name, '') AND COALESCE(stamped.database_name, '') = COALESCE(w.database_name, '')
    LIMIT 1
) AS p ON true
WHERE GREATEST(w.last_seen, p.last_seen) >= $1
ORDER BY k.key_seen DESC, k.server_id, k.key_kind, k.key, GREATEST(w.last_seen, p.last_seen) DESC
LIMIT $3
""";
}
