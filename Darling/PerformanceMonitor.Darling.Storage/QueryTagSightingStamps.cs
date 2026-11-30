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
/// purge (<see cref="FoldSliceSql"/>). The tag map's changed-keys read needs only inserts and fills, which stay on the sighting row.</para>
///
/// <para><b>The table stays as small as the keys still being seen.</b> One row an identity (the unique index), written only for an
/// identity that has a sighting row, and the purge deletes every stamp below the point its move has passed (<see cref="PruneSql"/>).
/// So the table never holds more rows than the sightings table, and a stamp outlives its sighting by at most one purge pass.</para>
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
    /// Moves the stamp of each flushed identity whose sighting row and stamp row are both older than the refresh width, to the
    /// statement's <c>now()</c> less the backdate. <c>$1..$7</c> are the identity columns of the flush as arrays (server id, kind,
    /// key, database, application, login, host), <c>$8</c> <see cref="QueryTagSightingWriter.ReSightingBackdate"/> and <c>$9</c>
    /// <see cref="QueryTagSightingWriter.ReSightingRefreshWidth"/>. It runs after the sighting upsert of the same rows, so a new key
    /// and a fill, which that statement stamps <c>now()</c>, write no stamp here. The same test sits twice, as in the sighting
    /// upsert: a <c>NOT EXISTS</c> filter, so an identity that is not due takes no row lock, and the conflict arm's
    /// <c>WHERE</c>, which decides when a concurrent flush got there first. The rows keep the caller's identity order.
    /// </summary>
    public const string StampSql = """
INSERT INTO collect.query_tag_sighting_stamps AS t
    (server_id, key_kind, key, database_name, application_name, login_name, host_name, last_seen)
SELECT u.server_id, u.key_kind, u.key, u.database_name, u.application_name, u.login_name, u.host_name, now() - $8::interval
FROM unnest($1::integer[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[])
    WITH ORDINALITY AS u(server_id, key_kind, key, database_name, application_name, login_name, host_name, ord)
WHERE NOT EXISTS (
        SELECT 1 FROM collect.query_tag_sighting_stamps AS p
        WHERE p.server_id = u.server_id AND p.key_kind = u.key_kind AND p.key = u.key
          AND COALESCE(p.application_name, '') = COALESCE(u.application_name, '')
          AND COALESCE(p.login_name, '') = COALESCE(u.login_name, '')
          AND COALESCE(p.host_name, '') = COALESCE(u.host_name, '')
          AND COALESCE(p.database_name, '') = COALESCE(u.database_name, '')
          AND p.last_seen >= now() - $8::interval - $9::interval)
  AND NOT EXISTS (
        SELECT 1 FROM collect.query_tag_sightings AS s
        WHERE s.server_id = u.server_id AND s.key_kind = u.key_kind AND s.key = u.key
          AND COALESCE(s.application_name, '') = COALESCE(u.application_name, '')
          AND COALESCE(s.login_name, '') = COALESCE(u.login_name, '')
          AND COALESCE(s.host_name, '') = COALESCE(u.host_name, '')
          AND COALESCE(s.database_name, '') = COALESCE(u.database_name, '')
          AND s.last_seen >= now() - $8::interval - $9::interval)
ORDER BY u.ord
ON CONFLICT (server_id, key_kind, key, COALESCE(application_name, ''), COALESCE(login_name, ''), COALESCE(host_name, ''), COALESCE(database_name, ''))
DO UPDATE SET last_seen = EXCLUDED.last_seen
WHERE t.last_seen < EXCLUDED.last_seen - $9::interval
""";

    /// <summary>
    /// Folds the stamps into the sighting rows of one purge slice: a sighting in the slice whose stamp is later takes the stamp.
    /// <c>$1</c> is the cutoff, <c>$2</c> and <c>$3</c> the slice's start and end, as <see cref="QueryTagSlimSightings.MoveSliceSql"/>
    /// takes them. The purge runs it in the move's transaction, before the move and under the same scan setting, so the slice's
    /// heap pages are read once in block order and the stamps are hashed, not probed a row at a time. A key still being seen then
    /// has a stamp at or past the cutoff and stays, and a key that expired later than its sighting row says moves on its true
    /// last-seen: inside this slice with that stamp on its slim row, or in the slice that covers it.
    /// </summary>
    public const string FoldSliceSql = """
UPDATE collect.query_tag_sightings AS w SET last_seen = p.last_seen
FROM collect.query_tag_sighting_stamps AS p
WHERE w.last_seen < $1 AND w.last_seen >= $2 AND w.last_seen < $3
  AND p.server_id = w.server_id AND p.key_kind = w.key_kind AND p.key = w.key
  AND COALESCE(p.application_name, '') = COALESCE(w.application_name, '')
  AND COALESCE(p.login_name, '') = COALESCE(w.login_name, '')
  AND COALESCE(p.host_name, '') = COALESCE(w.host_name, '')
  AND COALESCE(p.database_name, '') = COALESCE(w.database_name, '')
  AND p.last_seen > w.last_seen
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
    /// back reads the sighting row of each identity kept, which carries the text sample.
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
}
