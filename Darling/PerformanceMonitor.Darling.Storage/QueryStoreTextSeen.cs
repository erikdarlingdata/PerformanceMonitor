/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Globalization;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The liveness stamp of <c>collect.query_store_text</c>, in its own narrow table (#9043): one row per
/// <c>(server_id, database_name, query_id)</c> holding only <c>last_seen</c>.
///
/// <para>Why not on the text row: a text row is wide and carries a trigram GIN index for <c>find_queries_by_text</c>. An update
/// that is not heap-only rewrites the whole row and every trigram. Measured on PostgreSQL 18 with 3.45M texts, one 1,500-row
/// touch cost 308-455 ms and 33-55 MB of WAL on the text row against 4-5 ms and 0.5 MB on this table.</para>
///
/// <para><b>Writers.</b> A statement trigger on <c>collect.query_store_text</c> (<see cref="TriggerSql"/>) inserts the seen row of
/// every text row an <c>INSERT</c> lands, whatever build runs it. The liveness touch (<see cref="QueryStoreTextStore.TouchSeenSql"/>)
/// is an upsert, and the daily prune first gives every text with no seen row one (<see cref="AdoptSlice"/>). The foreign key
/// cascades, so every delete of a text row removes its seen row.</para>
///
/// <para><b>Reads.</b> A text's effective stamp is the later of the two stamps: the prune tests both against its cutoff, and
/// <c>find_queries_by_text</c> returns <c>GREATEST</c> of the two with the seen row <c>LEFT JOIN</c>ed.
/// <c>query_store_text.last_seen</c> still moves on every upsert, on the rollback refresh (<see cref="TextRowRefreshHours"/>), and
/// on every touch of an older build. A text with no seen row reads as its own <c>last_seen</c>.</para>
///
/// <para><b>Lock order.</b> Every writer takes the text row before the seen row, each in key order.</para>
///
/// <para>A plain table, never a hypertable, with one primary key and no index on <c>last_seen</c>, so the touch stays heap-only
/// where the page has room (fillfactor 90).</para>
/// </summary>
public static class QueryStoreTextSeen
{
    public const string TableName = "collect.query_store_text_seen";

    /// <summary>The liveness column, the same name as <see cref="QueryStoreTextStore.LastSeenColumn"/>.</summary>
    public const string LastSeenColumn = "last_seen";

    /// <summary>
    /// The table of the rung (V281), created with no key. <see cref="PrimaryKeySql"/> and <see cref="ForeignKeySql"/> add the
    /// constraints after <see cref="BackfillSql"/> because loading first is several times cheaper: on 6.9 million text rows, 51-55 s
    /// with the primary key in place against about 11 s in all loaded bare. A foreign key present during the load would also take a
    /// <c>FOR KEY SHARE</c> lock on every text row, which writes every page of the text heap.
    /// </summary>
    public const string CreateTableSql = @"
CREATE TABLE IF NOT EXISTS collect.query_store_text_seen (
    server_id integer NOT NULL,
    database_name text NOT NULL,
    query_id bigint NOT NULL,
    last_seen timestamp NOT NULL
) WITH (fillfactor = 90);";

    /// <summary>The primary key's name, the one PostgreSQL gives an inline key.</summary>
    public const string PrimaryKeyName = "query_store_text_seen_pkey";

    /// <summary>The primary key, added after <see cref="BackfillSql"/> so the index is built once from sorted keys.
    /// Idempotent.</summary>
    public const string PrimaryKeySql = @"
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'collect.query_store_text_seen'::regclass AND contype = 'p') THEN
        ALTER TABLE collect.query_store_text_seen
            ADD CONSTRAINT " + PrimaryKeyName + @" PRIMARY KEY (server_id, database_name, query_id);
    END IF;
END
$$;";

    /// <summary>The trigger function's name, schema-qualified.</summary>
    public const string TrackFunctionName = "collect.query_store_text_seen_track";

    /// <summary>The insert trigger on <c>collect.query_store_text</c>.</summary>
    public const string InsertTriggerName = "trg_query_store_text_seen_ins";

    /// <summary>
    /// The trigger of the rung (V281): after each <c>INSERT</c> statement on <c>collect.query_store_text</c>, one
    /// <c>INSERT ... SELECT</c> writes the seen rows of the text rows that statement inserted, in key order.
    ///
    /// <para><c>AFTER INSERT ... FOR EACH STATEMENT</c> with a transition table, so a batch costs one insert. An
    /// <c>ON CONFLICT DO UPDATE</c> puts only inserted rows in the transition table, so an updated text keeps its seen row. The
    /// liveness touch is an <c>UPDATE</c> and never fires it. <c>ON CONFLICT DO NOTHING</c> because the row can exist only when
    /// something outside the product wrote it, and the newer stamp is then the one to keep.</para>
    ///
    /// <para>Idempotent, the shape of <see cref="QueryStoreSelfKeys.TriggerSql"/>. <c>CREATE TRIGGER</c> takes a SHARE ROW EXCLUSIVE
    /// lock on the text table, held until the rung commits, so no text insert falls between the trigger and the backfill.</para>
    /// </summary>
    public const string TriggerSql = @"
CREATE OR REPLACE FUNCTION " + TrackFunctionName + @"() RETURNS trigger
LANGUAGE plpgsql AS $f$
BEGIN
    INSERT INTO collect.query_store_text_seen (server_id, database_name, query_id, last_seen)
    SELECT n.server_id, n.database_name, n.query_id, n.last_seen
    FROM landed AS n
    ORDER BY n.server_id, n.database_name, n.query_id
    ON CONFLICT (server_id, database_name, query_id) DO NOTHING;
    RETURN NULL;
END
$f$;

DROP TRIGGER IF EXISTS " + InsertTriggerName + @" ON collect.query_store_text;
CREATE TRIGGER " + InsertTriggerName + @"
    AFTER INSERT ON collect.query_store_text
    REFERENCING NEW TABLE AS landed
    FOR EACH STATEMENT
    EXECUTE FUNCTION " + TrackFunctionName + @"();";

    /// <summary>
    /// Writes the seen row of every text row that has none, stamped with the text row's own <c>last_seen</c>. The rung runs it
    /// once after <see cref="TriggerSql"/>, as one sequential pass over the text table's main heap (no TOAST). The anti-join makes a
    /// second run insert nothing. The rung holds <see cref="TriggerSql"/>'s lock, so no text row arrives before the key is added.
    /// </summary>
    public const string BackfillSql = @"
INSERT INTO collect.query_store_text_seen (server_id, database_name, query_id, last_seen)
SELECT t.server_id, t.database_name, t.query_id, t.last_seen
FROM collect.query_store_text AS t
WHERE NOT EXISTS (
    SELECT 1 FROM collect.query_store_text_seen AS s
    WHERE s.server_id = t.server_id AND s.database_name = t.database_name AND s.query_id = t.query_id);";

    /// <summary>
    /// The prune's first step: gives every text row with no seen row one, stamped with the text row's own <c>last_seen</c>. A text
    /// row lacks one only when written with <see cref="InsertTriggerName"/> off (a restore that disables triggers, a session in
    /// replica mode), and a prune that reads the seen table alone would keep it for good.
    ///
    /// <para>It runs in keyset slices compared as a row in primary key order (<see cref="LivenessAdoptSlice"/>), so no statement
    /// reads either primary key end to end.</para>
    /// </summary>
    public static readonly LivenessAdoptSlice AdoptSlice = new(
        QueryStoreTextStore.TableName, TableName, new[] { "server_id", "database_name", "query_id" }, LastSeenColumn);

    /// <summary>The foreign key's name.</summary>
    public const string ForeignKeyName = "query_store_text_seen_text_fkey";

    /// <summary>
    /// The foreign key to the text row, <c>ON DELETE CASCADE</c>, so any delete of a text row removes its seen row in the same
    /// statement. Added after <see cref="BackfillSql"/> and <see cref="PrimaryKeySql"/> so validation is one join. The touch changes
    /// no key column, so it never fires the check. Idempotent.
    /// </summary>
    public const string ForeignKeySql = @"
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'collect.query_store_text_seen'::regclass AND conname = '" + ForeignKeyName + @"') THEN
        ALTER TABLE collect.query_store_text_seen
            ADD CONSTRAINT " + ForeignKeyName + @" FOREIGN KEY (server_id, database_name, query_id)
            REFERENCES collect.query_store_text (server_id, database_name, query_id) ON DELETE CASCADE;
    END IF;
END
$$;";

    /// <summary>
    /// The smallest widest fact retention the configuration allows for <see cref="QueryStoreTextStore.ReferencingCollectors"/>, in
    /// days. <c>QueryStoreTextRowRefreshTests</c> drives the resolver to its floor and requires this to equal it.
    /// </summary>
    public const int SmallestFactRetentionDays = 1;

    /// <summary>
    /// The youngest age, in hours, at which a build that prunes on <c>query_store_text.last_seen</c> alone can retire a text: its
    /// cutoff at <see cref="SmallestFactRetentionDays"/> plus <see cref="QueryStoreTextStore.PruneMarginDays"/>. That is every build
    /// before the seen table, run against this store after a rollback.
    /// </summary>
    public const int OlderBuildCutoffHours = (SmallestFactRetentionDays + QueryStoreTextStore.PruneMarginDays) * 24;

    /// <summary>
    /// The share of <see cref="OlderBuildCutoffHours"/> the text row's own stamp may trail by, as a divisor. Half leaves the other
    /// half for the probe cache (<see cref="QueryStoreLivenessTouchGuard.GuardHours"/>) and for the time the service is stopped
    /// across a downgrade.
    /// </summary>
    public const int TextRowRefreshShareDivisor = 2;

    /// <summary>
    /// How stale <c>query_store_text.last_seen</c> may get before the touch refreshes it, in hours.
    ///
    /// <para>An older build prunes on the text row's stamp and runs a prune at service start, before its first touch. After a
    /// rollback it must find every live text inside its cutoff, or it retires text that facts still reference. The price is one
    /// text-row write per text per interval instead of one per <see cref="QueryStoreLivenessTouchGuard.GuardHours"/>.</para>
    /// </summary>
    public const int TextRowRefreshHours = OlderBuildCutoffHours / TextRowRefreshShareDivisor;

    /// <summary>The SQL fragment <see cref="QueryStoreTextStore.RefreshTextRowSql"/> interpolates.</summary>
    public static readonly string TextRowRefreshInterval =
        "interval '" + TextRowRefreshHours.ToString(CultureInfo.InvariantCulture) + " hours'";

    /// <summary>
    /// The invariant the derivation has to satisfy: the divisor divides the cutoff exactly, the refresh is no more frequent than
    /// the liveness guard, and a live text's stamp stays inside the older build's cutoff. The stamp trails by at most the refresh
    /// interval plus one probe-cache lifetime (<see cref="QueryStoreLivenessTouchGuard.GuardHours"/>), and what is left of the
    /// cutoff must be at least another guard width.
    /// </summary>
    public static bool TextRowRefreshStaysInsideOlderBuildCutoff() =>
        TextRowRefreshHours * TextRowRefreshShareDivisor == OlderBuildCutoffHours
        && TextRowRefreshHours >= QueryStoreLivenessTouchGuard.GuardHours
        && TextRowRefreshHours + (2 * QueryStoreLivenessTouchGuard.GuardHours) <= OlderBuildCutoffHours;

    /// <summary>
    /// Retires text whose two stamps are both behind the cutoff (<c>$1</c>), at most <paramref name="cap"/> rows a statement.
    /// It scans the seen table sequentially, probes the text row of each stale seen row by primary key, and deletes the text row by
    /// <c>ctid</c>. The cascade removes the seen row. On 3.45 million texts it retired 258,750 in 3.8 s, where a pass over the text
    /// heap reads 765,000 buffers (6 GB) first.
    ///
    /// <para>The text row's own stamp is tested twice. In the capped select, so a seen row that is stale while its text row is fresh
    /// (a store back from an older build) takes no place under the cap. And on the <c>DELETE</c>, which is what a concurrent touch is
    /// re-checked against: a touch rewrites the text row first, and the delete then skips the new version. Before PostgreSQL 17.7
    /// (and the matching minor of each older branch) a Tid Scan does not re-test its <c>ctid</c> condition, so there the stamp test
    /// alone keeps the text.</para>
    ///
    /// <para>The <c>LATERAL ... OFFSET 0</c> keeps the text side a primary-key probe per stale seen row, because a plain join lets
    /// the planner hash the whole text heap. No <c>ORDER BY</c>, for the reason <c>DarlingRetention.UnorderedRowCappedDeleteSql</c>
    /// gives: the cutoff is fixed, so the matching set only shrinks.</para>
    /// </summary>
    public static string PruneSql(int cap) => @"
DELETE FROM collect.query_store_text AS t
USING (
    SELECT x.text_ctid
    FROM collect.query_store_text_seen AS s
    CROSS JOIN LATERAL (
        SELECT k.ctid AS text_ctid
        FROM collect.query_store_text AS k
        WHERE k.server_id = s.server_id AND k.database_name = s.database_name AND k.query_id = s.query_id
        AND   k.last_seen < $1
        OFFSET 0
    ) AS x
    WHERE s.last_seen < $1
    LIMIT " + cap.ToString(CultureInfo.InvariantCulture) + @"
) AS due
WHERE t.ctid = due.text_ctid
AND   t.last_seen < $1";
}
