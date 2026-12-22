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
/// The liveness stamp of <c>collect.query_store_text</c> in a narrow table (#9043): updating the wide text row rewrites
/// its trigram index.
/// <para>A trigger (<see cref="TriggerSql"/>), the touch upsert and the prune's <see cref="AdoptSlice"/> write it. The
/// foreign key cascades. A text's effective stamp is the later of the two.</para>
/// <para><b>Lock order.</b> Every writer takes the text row before the seen row, each in key order.</para>
/// <para>Plain table with no index on <c>last_seen</c>, so the touch stays heap-only.</para>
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
    /// V281's trigger: each <c>INSERT</c> statement on the text table writes its rows' seen rows in key order. Updates,
    /// including the touch, do not fire it. <c>ON CONFLICT DO NOTHING</c> keeps a newer stamp written outside the product.
    /// <para><c>CREATE TRIGGER</c> locks the table until the rung commits, so no insert slips before the backfill.</para>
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
    /// The prune's first step: gives every text with no seen row one, stamped from the text row. That happens when
    /// <see cref="InsertTriggerName"/> is off (a restore, replica mode), and the prune would otherwise keep the text.
    /// Keyset slices, so no statement reads a primary key end to end.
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
    /// How stale <c>query_store_text.last_seen</c> may get before the touch refreshes it. An older build prunes on that stamp
    /// at service start, so after a rollback every live text must be inside its cutoff.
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
    /// Retires text whose two stamps are both older than <c>$1</c>, at most <paramref name="cap"/> rows a statement.
    /// <para>The text stamp is tested in the capped select (a stale seen row takes no cap place) and on the <c>DELETE</c>
    /// (re-checks a concurrent touch). Before PostgreSQL 17.7 and matching minors a Tid Scan does not re-test
    /// <c>ctid</c>, so the stamp test alone keeps the text. <c>LATERAL ... OFFSET 0</c> avoids hashing the text heap.</para>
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
