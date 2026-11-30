/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V327 (#10099): <c>collect.query_tag_sighting_stamps</c>, the last-seen stamp of a query-tag sighting that is still being seen.
/// A sighting row (<c>collect.query_tag_sightings</c>) carries a text sample of up to <see cref="QueryTagSchema.TextSampleMaxLength"/>
/// characters and has an index on <c>last_seen</c>, so moving its stamp writes a whole new row version and all four indexes, on a
/// heap page that is rarely in the same checkpoint as the last move. This table holds only the seven-part identity and the stamp,
/// and has no index on the stamp, so a move is a heap-only update of a short row on a page many keys share.
///
/// <para><b>A sighting's last-seen is the later of the two stamps.</b> The sighting row keeps the stamp of its insert, of its last
/// fill (an object name or text sample it lacked) and of a fold by the retention purge. The stamp row here holds the last plain
/// re-sighting, written at most once every <see cref="QueryTagSightingWriter.ReSightingRefreshWidth"/>. Every reader of a
/// sighting's last-seen reads both: the rule test read (<see cref="QueryTagRuleStore.ReadSightingsAsync"/>) and the retention
/// purge (<see cref="RestampLiveSql"/> and <see cref="QueryTagSlimSightings.MoveSliceSql"/>). The tag map's changed-keys read needs only inserts and fills, which stay on the sighting row.</para>
///
/// <para><b>The table stays as small as the keys still being seen.</b> One row an identity (the unique index), written only for an
/// identity that has a sighting row, and the purge deletes every stamp below the point its move has passed (<see cref="PruneSql"/>).
/// A flush never stamps a row the purge's move deletes: the flush's stamp statement runs after a gate
/// (<see cref="StampGateSql"/>, a shared advisory lock taken without waiting) and the move takes the same lock exclusively
/// (<see cref="MoveLockSql"/>). The pass takes that lock once before its chunked restamp, reads the clock under it (the barrier,
/// <see cref="RestampBarrierClockSql"/>) and releases it, and the move takes it again and restamps the stamps at or past that clock
/// less the backdate under it (<see cref="RestampSinceSql"/>). So a stamp is either committed before the move's restamp, which lifts
/// its row out of the slice, or not written at all, and the flush that found the lock held stamps the key at its next flush.
/// The table never holds more rows than the sightings table, and a stamp outlives its sighting by at most one purge pass.</para>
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
    /// The two-number advisory lock key that orders a flush's stamp against the purge's move of a slice: a fixed label (the issue
    /// number and the schema version of the rung that has the stamp table), shared by <see cref="StampGateSql"/> and
    /// <see cref="MoveLockSql"/>. It is text because a constant interpolated string takes only constant strings.
    /// </summary>
    public const string AdvisoryKey = "10099, 327";

    /// <summary>
    /// The gate a flush passes before its stamp statement, in the transaction that holds the stamp statement: a shared transaction-level advisory
    /// lock, taken without waiting. It returns false while the purge's move of a slice holds the lock (<see cref="MoveLockSql"/>),
    /// and the flush then writes no stamp: the key it would stamp is in the slice being moved or is behind it, and the next flush
    /// stamps it again. A flush that holds the lock keeps the move from starting until its stamp has committed, so the move's
    /// restamp reads it.
    /// </summary>
    public const string StampGateSql = $"SELECT pg_try_advisory_xact_lock_shared({AdvisoryKey})";

    /// <summary>
    /// The lock the purge's move of a slice takes before it restamps and deletes: an exclusive transaction-level advisory lock on the key
    /// <see cref="StampGateSql"/> shares, held to the end of the move's transaction. It waits for the stamp transactions in flight,
    /// and from then on no stamp is written, so the restamp that follows sees every stamp there will be for the slice's rows and no
    /// stamp is written for a row the move deletes. The pass's barrier takes the same lock for a moment before its chunked restamp.
    /// </summary>
    public const string MoveLockSql = $"SELECT pg_advisory_xact_lock({AdvisoryKey})";

    /// <summary>
    /// Moves the stamp of each flushed identity whose sighting row and stamp row are both older than the refresh width, to the
    /// statement's own start (<c>statement_timestamp()</c>) less the backdate. The statement's start follows its gate's grant
    /// (<see cref="StampGateSql"/>), which <c>now()</c>, the start of the transaction, does not: nothing bounds the time between
    /// the two, and the purge's barrier (<see cref="RestampBarrierClockSql"/>) orders a stamp against its clock read by the gate
    /// alone. The width comparisons in the statement use the same function. <c>$1..$7</c> are the identity columns of the flush as arrays (server id, kind,
    /// key, database, application, login, host), <c>$8</c> <see cref="QueryTagSightingWriter.ReSightingBackdate"/> and <c>$9</c>
    /// <see cref="QueryTagSightingWriter.ReSightingRefreshWidth"/>. It runs after the sighting upsert of the same rows, so a new key
    /// and a fill, which that statement stamps <c>now()</c>, write no stamp here, and only an identity that has a sighting row older
    /// than the width gets one. It runs in a transaction after <see cref="StampGateSql"/>, so its snapshot is taken after the gate
    /// and a row the move deleted before the gate is not there to stamp. The stamp test sits twice, as in the sighting
    /// upsert: a <c>NOT EXISTS</c> filter, so an identity that is not due writes nothing, and the conflict arm's
    /// <c>WHERE</c>, which decides when a concurrent flush got there first. The rows keep the caller's identity order.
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
    /// The hours of <c>last_seen</c> one restamp statement covers. A purge slice is a day, and a day of live keys written two weeks
    /// ago is thousands of cold wide-row writes (4.7 ms each on a lab store, 12,643 rows in 59.5 s), so the restamp runs a chunk
    /// a statement and a transaction each: every statement stays far inside the purge's command timeout, the row locks of the live
    /// keys (the keys the sighting writer touches every flush) are held for one chunk and not for the slice, and a chunk that
    /// fails leaves the earlier chunks restamped, so the next pass has less to do and the purge moves forward.
    /// </summary>
    public const int RestampChunkHours = 4;

    /// <summary>
    /// The settings a purge statement that joins the sighting rows to the stamps runs under, on top of the scan setting of the
    /// slice delete (<c>enable_indexscan = off</c>): no nested loop and no merge join, so the stamps are read once and joined to the
    /// slice by a hash join, never a nested loop outer over the stamps that probes the sightings identity index once a stamp into a
    /// heap of every day, and a <c>work_mem</c> that holds the hash (the stamps for a day, the rows of a chunk for a chunk, whichever
    /// the planner finds smaller) and keeps the slice's bitmap exact (a bitmap over the one-day slice of a lab store went lossy at
    /// the default 4 MB: 203,075 lossy heap blocks and 1,041,864 rows rechecked). <c>SET LOCAL</c>, so they end with the purge's
    /// transaction.
    /// </summary>
    public const string SliceJoinSettingsSql = "SET LOCAL enable_nestloop = off; SET LOCAL enable_mergejoin = off; SET LOCAL work_mem = '128MB'";

    /// <summary>
    /// Restamps the live keys of one chunk of a purge slice: a sighting in the chunk whose stamp is at or past the cutoff takes the
    /// stamp, which lifts its row out of the expired range, so a key still being seen is never moved and the next probe never meets
    /// its row again. <c>$1</c> is the cutoff, <c>$2</c> and <c>$3</c> the chunk's start and end. A sighting whose stamp is under the
    /// cutoff is not rewritten: it expires, and the move gives its slim row the later of the two times
    /// (<see cref="QueryTagSlimSightings.MoveSliceSql"/>). The join is on the seven-part identity alone and the stamp side is read
    /// once: with <see cref="SliceJoinSettingsSql"/> it plans as a hash join of the live stamps and the chunk's bitmap heap scan.
    /// A key is rewritten once in the retention period, where a sighting row moved every <see cref="QueryTagSightingWriter.ReSightingRefreshWidth"/>.
    /// The purge runs it chunk by chunk before the move, and then <see cref="RestampSinceSql"/> inside the move's transaction.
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
    /// The first statement of the pass's barrier, a transaction that runs before the chunked restamp of a slice: it sets
    /// <c>lock_timeout</c> for the transaction (<c>$1</c> is the interval as text, such as <c>30s</c>), so the exclusive lock request
    /// that follows (<see cref="MoveLockSql"/>) fails with SQLSTATE 55P03 and not waits for a stalled stamp transaction without end.
    /// </summary>
    public const string RestampBarrierSettingSql = "SELECT set_config('lock_timeout', $1, true)";

    /// <summary>
    /// The last statement of the pass's barrier, run once it holds the move lock: the server's wall clock less the writer's backdate
    /// (<c>$1</c>, <see cref="QueryTagSightingWriter.ReSightingBackdate"/>), the lower bound of the stamps <see cref="RestampSinceSql"/>
    /// reads. A stamp transaction that was granted <see cref="StampGateSql"/> before the barrier was granted the lock holds it to
    /// its commit, so it has committed by the time the barrier reads the clock, and the chunked restamp, which starts after the
    /// barrier, reads its stamp. One granted after the barrier commits runs its stamp statement after that grant, so its stamp, the
    /// statement's start less the backdate (<see cref="StampSql"/>), is at or past this bound. While the barrier waits for the
    /// lock a new gate is refused, because a shared request conflicts with a waiting exclusive one. No bound on how long a stamp
    /// transaction lives is assumed.
    /// </summary>
    public const string RestampBarrierClockSql = "SELECT clock_timestamp() - $1::interval";

    /// <summary>
    /// The settings <see cref="RestampSinceSql"/> runs under on top of the scan setting of the slice delete: no hash join and no merge
    /// join, so the few stamps at or past the bound are read once and each is looked up in the sightings identity index, and not the
    /// stamps of every live key hashed against the whole slice. <see cref="RestampSinceSettingsEndSql"/> puts them back for the move.
    /// </summary>
    public const string RestampSinceSettingsSql = "SET LOCAL enable_hashjoin = off; SET LOCAL enable_mergejoin = off";

    /// <summary>Returns the two settings of <see cref="RestampSinceSettingsSql"/> to their defaults.</summary>
    public const string RestampSinceSettingsEndSql = "SET LOCAL enable_hashjoin TO DEFAULT; SET LOCAL enable_mergejoin TO DEFAULT";

    /// <summary>
    /// The restamp of the move's transaction, after <see cref="MoveLockSql"/>: it lifts the rows of the keys a flush stamped since the
    /// chunked restamp began (<see cref="RestampLiveSql"/> read every stamp committed before it), and no stamp can arrive after it.
    /// <c>$1</c> is the cutoff, <c>$2</c> and <c>$3</c> the slice's start and end and <c>$4</c> the bound the pass's barrier read (<see cref="RestampBarrierClockSql"/>).
    /// It differs from <see cref="RestampLiveSql"/> by the stamp side's lower bound alone, so the stamps it reads are the few written during
    /// the pass and it plans as a lookup of each into the sightings identity index under <see cref="RestampSinceSettingsSql"/>.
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
    /// Deletes the stamps below <c>$1</c>, the point the sightings move has passed. Every sighting below that point was moved
    /// out or folded to a later stamp, so a stamp below it belongs to no sighting or is older than its sighting's own stamp.
    /// The table has no index on <c>last_seen</c>, so this reads the whole table, which is as small as the keys still being seen.
    /// </summary>
    public const string PruneSql = "DELETE FROM collect.query_tag_sighting_stamps WHERE last_seen < $1";

    /// <summary>
    /// The sightings last seen since <c>$1</c>, newest first, for server <c>$2</c> or (NULL) every server, at most <c>$3</c>, with
    /// each row's last-seen the later of its own stamp and its stamp row. The newest <c>$3</c> of each table are enough: a row
    /// among the newest <c>$3</c> by the later stamp is among the newest <c>$3</c> of the table that holds that stamp. The join
    /// back reads the sighting row of each identity kept, which carries the text sample, and drops a stamp that has none (a key
    /// moved out and not yet pruned), so a page that comes back with fewer than <c>$3</c> rows may have lost places to such a
    /// stamp and is read again with <see cref="ReadSightingsOrphanFreeSql"/>. The stamp arm is a top-N sort of the stamps in the
    /// window with nothing joined above it: a probe of the sightings per stamp in the window costs a lookup for every one of them
    /// before the cut.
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
)
SELECT w.server_id, w.key_kind, w.key, w.database_name, w.object_name, w.application_name, w.login_name, w.host_name, w.text_sample, d.last_seen
FROM d JOIN collect.query_tag_sightings AS w
  ON w.server_id = d.server_id AND w.key_kind = d.key_kind AND w.key = d.key
 AND COALESCE(w.application_name, '') = d.a AND COALESCE(w.login_name, '') = d.l AND COALESCE(w.host_name, '') = d.h AND COALESCE(w.database_name, '') = d.db
ORDER BY d.last_seen DESC, w.server_id, w.key_kind, w.key
""";

    /// <summary>
    /// <see cref="ReadSightingsSql"/> with the stamps that have no sighting row dropped before the cut, so none takes a place in the
    /// limit. It returns the page the table holds, which is what <see cref="ReadSightingsSql"/> returns when its page is full. It probes
    /// the sightings once for each stamp in the window, so it is the second read of a short page and not the first.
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
)
SELECT w.server_id, w.key_kind, w.key, w.database_name, w.object_name, w.application_name, w.login_name, w.host_name, w.text_sample, d.last_seen
FROM d JOIN collect.query_tag_sightings AS w
  ON w.server_id = d.server_id AND w.key_kind = d.key_kind AND w.key = d.key
 AND COALESCE(w.application_name, '') = d.a AND COALESCE(w.login_name, '') = d.l AND COALESCE(w.host_name, '') = d.h AND COALESCE(w.database_name, '') = d.db
ORDER BY d.last_seen DESC, w.server_id, w.key_kind, w.key
""";
}
