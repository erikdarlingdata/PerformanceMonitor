/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V320 (#9705): <c>collect.query_tag_sightings_slim</c>, the short form of a query-tag sighting that outlives it, since
/// tag reads join tiers that keep data longer than the sightings. The retention purge appends each sighting it deletes
/// here in the deleting statement, and the map rebuild resolves a key with no sighting left from these rows. A key that
/// has a sighting is resolved from its sightings alone (<see cref="QueryTagMapBuilder"/>).
/// <para>No <c>text_sample</c> (<see cref="QueryTagSchema.TextSampleMaxLength"/>, most of a row's width), so a
/// <c>text</c> or <c>text_tag</c> rule reads only the sightings table. The statement text tables are pruned on the raw
/// horizon too.</para>
/// <para>Append only with no key: a unique key would make every slice touch leaf pages all over the table, so a key can
/// have several rows. The rebuild resolves a key from all of them, and each leaves on its own <c>last_seen</c>.</para>
/// </summary>
public static class QueryTagSlimSightings
{
    /// <summary>The store schema version that has the table.</summary>
    public const int Version = 320;

    public const string Table = "collect.query_tag_sightings_slim";

    /// <summary>
    /// The DDL of the rung. One plain table created empty: no data moves. Every statement is idempotent. The one index is on
    /// <c>last_seen</c>, for the purge of this table. The rebuild reads the heap in block ranges and needs none.
    /// </summary>
    public const string CreateSql = """
CREATE TABLE IF NOT EXISTS collect.query_tag_sightings_slim (
    server_id integer NOT NULL,
    key_kind text NOT NULL,
    key text NOT NULL,
    application_name text,
    login_name text,
    host_name text,
    database_name text,
    object_name text,
    last_seen timestamptz NOT NULL,
    CONSTRAINT ck_query_tag_sightings_slim_kind CHECK (key_kind IN ('hash', 'object', 'caller'))
);

CREATE INDEX IF NOT EXISTS idx_query_tag_sightings_slim_last_seen
    ON collect.query_tag_sightings_slim (last_seen);

COMMENT ON TABLE collect.query_tag_sightings_slim IS 'A query-tag sighting past the sightings window, without its text sample. Appended by the retention purge as it deletes the sighting, read by the tag map rebuild for a key with no sighting left. No key: a caller that aged out twice has two rows.';
""";

    /// <summary>
    /// The hours of <c>last_seen</c> one slice of the move covers (#9705): a day, like every other time-sliced purge. On a lab store, a day
    /// of 402,668 expired rows spread over the heap moved in 5.8 s through the bitmap read the scan setting of <see cref="MoveSliceSql"/>
    /// gives and in 54.6 s through the planner's index scan. A shorter slice saves under 30 percent and multiplies the probes and pacing
    /// waits. A drain with a backlog also caps each slice at <see cref="MoveSliceRowCap"/> rows.
    /// </summary>
    public const int MoveSliceHours = 24;

    /// <summary>
    /// The most rows one slice moves while a drain has a backlog (#9956). A move holds every deleted sighting's row lock
    /// until commit, and an upsert of one of those keys waits under <see cref="QueryTagSightingWriter.CommandTimeoutSeconds"/>,
    /// so the slice is capped. A smaller slice does not slow the drain, whose pace is the WAL pacer's.
    /// </summary>
    public const int MoveSliceRowCap = 25_000;

    /// <summary>
    /// How far below the cutoff the oldest expired sighting must be for a drain to count as a backlog (#9956): two slices of
    /// <see cref="MoveSliceHours"/>. A pass that runs hours late or misses a day stays in the one-day slices. A drain that starts further
    /// back caps every slice it takes at <see cref="MoveSliceRowCap"/> rows.
    /// </summary>
    public const int BacklogHours = 2 * MoveSliceHours;

    /// <summary>
    /// Finds the first slice of a drain: the oldest expired <c>last_seen</c>, the slice's end and whether the drain has a backlog, all
    /// computed by the store. <c>$1</c> is the cutoff. The start is NULL when no expired sighting is left. The probe has no lower bound, so
    /// it reads the <c>last_seen</c> index from its first entry. The purge runs it only when no move left a bound it can trust
    /// (DarlingRetention.ReadSightingsDrainStartAsync).
    /// </summary>
    public static readonly string FirstSliceProbeSql = SliceProbeSql(string.Empty, string.Empty);

    /// <summary>
    /// The same probe from a lower bound: <c>$2</c> is the point the previous slice, or the last slice of an earlier pass, moved through,
    /// and <c>$3</c> is true when the drain already counts as a backlog. Nothing vacuums the table between slices, so a probe from the bottom
    /// of the index would visit the dead entry of every row already deleted (after a pass that moved 1.23 million rows, the next probe from
    /// the bottom ran past the purge's 300 s command timeout).
    /// </summary>
    public static readonly string NextSliceProbeSql = SliceProbeSql(" AND last_seen >= $2", "$3 OR ");

    /* A slice of a backlog ends at the last_seen of the first row past the cap, so every expired row below its end is in it and
       the end stays a bound for the next probe. A run of rows that share the start and are more than the cap moves whole: the
       end is never the start itself, or the slice would move nothing and end the drain. A slice that is not a backlog's, or a
       backlog day under the cap, is the whole day. */
    private static string SliceProbeSql(string lowerBound, string backlogSoFar) => $"""
SELECT
    s.slice_start,
    CASE WHEN s.backlog
         THEN LEAST(
             s.slice_start + INTERVAL '{MoveSliceHours} hours',
             GREATEST(
                 s.slice_start + INTERVAL '1 microsecond',
                 COALESCE(
                     (SELECT c.last_seen FROM collect.query_tag_sightings AS c
                      WHERE c.last_seen >= s.slice_start AND c.last_seen < $1
                      ORDER BY c.last_seen OFFSET {MoveSliceRowCap} LIMIT 1),
                     s.slice_start + INTERVAL '{MoveSliceHours} hours')))
         ELSE s.slice_start + INTERVAL '{MoveSliceHours} hours' END,
    s.backlog
FROM (
    SELECT m.slice_start, ({backlogSoFar}m.slice_start < $1 - INTERVAL '{BacklogHours} hours') AS backlog
    FROM (SELECT min(last_seen) AS slice_start FROM collect.query_tag_sightings WHERE last_seen < $1{lowerBound}) AS m
) AS s
""";

    /// <summary>The <c>collect.collector_state</c> owner of the move's stored bound (#9956), under the fleet's server id.</summary>
    public const string MoveStateOwner = "retention";

    /// <summary>The state key of the point the last slice moved through: its end, or the cutoff when the end lies past it.</summary>
    public const string MovedThroughKey = "query_tag_sightings_moved_through";

    /// <summary>The state key of the sightings table's vacuum count, read after that move committed.</summary>
    public const string VacuumsAtMoveKey = "query_tag_sightings_vacuums_at_move";

    /// <summary>
    /// Stores the point a slice that moved rows moved through (#9956), <c>$2</c>, and the sightings table's count of finished vacuums, under
    /// server <c>$1</c>. The point is the slice's end clamped to the pass's cutoff: a slice ending past the cutoff leaves unexpired rows
    /// between the two, which a bound at its end would skip once they expire. The purge runs it after the move commits, so a stored point is
    /// never ahead of the rows moved, and a failed write leaves an older point, which only costs the next probe the dead entries between.
    /// </summary>
    public const string RecordMovedThroughSql = $"""
INSERT INTO collect.collector_state AS s (server_id, collector_name, state_key, state_value, updated_at)
SELECT $1, '{MoveStateOwner}', k.state_key, k.state_value, now()
FROM (VALUES
    ('{MovedThroughKey}', $2::timestamptz::text),
    ('{VacuumsAtMoveKey}', (SELECT (t.vacuum_count + t.autovacuum_count)::text FROM pg_stat_user_tables AS t WHERE t.relid = 'collect.query_tag_sightings'::regclass))
) AS k(state_key, state_value)
WHERE k.state_value IS NOT NULL
ON CONFLICT (server_id, collector_name, state_key) DO UPDATE SET state_value = EXCLUDED.state_value, updated_at = EXCLUDED.updated_at
""";

    /// <summary>
    /// The lower bound of a pass's first probe (#9956): the point the last slice moved through, while fewer than two vacuums
    /// of the sightings table have finished since (the first may have started before the commit and kept its dead tuples).
    /// No row when there is no point, two vacuums have finished, or the count is below the stored one (statistics reset), and
    /// the probe then starts at the bottom of the index. Only an outside source such as a restore writes a <c>last_seen</c>
    /// below the old bound, as the writer stamps <c>now()</c>, or that less
    /// <see cref="QueryTagSightingWriter.ReSightingBackdate"/>. <c>$1</c> is the server id.
    /// </summary>
    public const string DrainStartBoundSql = $"""
SELECT b.state_value::timestamptz
FROM collect.collector_state AS b
JOIN collect.collector_state AS v
  ON v.server_id = b.server_id AND v.collector_name = b.collector_name AND v.state_key = '{VacuumsAtMoveKey}'
CROSS JOIN (SELECT t.vacuum_count + t.autovacuum_count AS n FROM pg_stat_user_tables AS t WHERE t.relid = 'collect.query_tag_sightings'::regclass) AS c
WHERE b.server_id = $1 AND b.collector_name = '{MoveStateOwner}' AND b.state_key = '{MovedThroughKey}'
  AND c.n >= v.state_value::bigint AND c.n < v.state_value::bigint + 2
""";

    /// <summary>
    /// Deletes one slice of expired sightings and appends their slim rows in one statement, so no sighting is gone without
    /// its slim row. <c>$1</c> is the cutoff, <c>$2</c> and <c>$3</c> the slice's start and end from a probe. The range alone
    /// does not choose the plan (#9705): the purge runs it in its own transaction after
    /// <c>SET LOCAL enable_indexscan = off</c> (#9796, DarlingRetention.WithSliceDeleteScanSettingAsync), because the planner
    /// otherwise takes an index scan that is slower when the rows are spread over the heap. The row count is rows deleted,
    /// which equals rows inserted.
    /// <para>A slim row carries the later of the sighting's time and its stamp (#10099, <see cref="QueryTagSightingStamps"/>).
    /// A key stamped at or past the cutoff is not in the slice, as <see cref="QueryTagSightingStamps.RestampLiveSql"/> lifted
    /// it out first. The stamps are hashed once under <see cref="QueryTagSightingStamps.SliceJoinSettingsSql"/>, which the
    /// purge sets.</para>
    /// </summary>
    public const string MoveSliceSql = """
WITH moved AS (
    DELETE FROM collect.query_tag_sightings
    WHERE last_seen < $1 AND last_seen >= $2 AND last_seen < $3
    RETURNING server_id, key_kind, key, application_name, login_name, host_name, database_name, object_name, last_seen
)
INSERT INTO collect.query_tag_sightings_slim
    (server_id, key_kind, key, application_name, login_name, host_name, database_name, object_name, last_seen)
SELECT m.server_id, m.key_kind, m.key, m.application_name, m.login_name, m.host_name, m.database_name, m.object_name,
       GREATEST(m.last_seen, p.last_seen)
FROM moved AS m
LEFT JOIN collect.query_tag_sighting_stamps AS p
  ON p.server_id = m.server_id AND p.key_kind = m.key_kind AND p.key = m.key
 AND COALESCE(p.application_name, '') = COALESCE(m.application_name, '')
 AND COALESCE(p.login_name, '') = COALESCE(m.login_name, '')
 AND COALESCE(p.host_name, '') = COALESCE(m.host_name, '')
 AND COALESCE(p.database_name, '') = COALESCE(m.database_name, '')
""";
}
