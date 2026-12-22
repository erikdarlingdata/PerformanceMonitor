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
/// The liveness stamp of the payload dimension tables (<c>collect.query_text_dim</c>, <c>collect.query_plan_dim</c>):
/// <c>collect.{dim}_seen</c>, one row per digest holding only <c>last_seen</c> (#9304), <see cref="QueryStoreTextSeen"/>'s
/// design (#9043). Not on the dimension row: a refresh of an indexed column is never heap-only, so it rewrites the wide row
/// and, for text, adds every trigram to the GIN pending list.
/// <para>A statement trigger on each dimension table (<see cref="TriggerSql"/>) stamps every row an <c>INSERT</c> lands,
/// whatever build runs it (<see cref="PayloadDimensions.UpsertSql"/>, an older build after a rollback, an older instance
/// sharing the store). <see cref="PayloadDimensions.TouchSql"/> refreshes the stamp and inserts a missing one for a referenced
/// digest. The GC (<see cref="PayloadDimensions.CursoredDeleteSql"/>) is the only statement that deletes a dimension row, and
/// it deletes the stamp in the same statement. It first gives every unstamped row a stamp (<see cref="AdoptSlice"/>).</para>
/// <para>No foreign key (<see cref="PayloadDimensionSeenForeignKeyDrop"/>): another delete leaves the stamp, which the GC
/// deletes once it is behind the cutoff. If the content returns first, the trigger's <c>DO NOTHING</c> keeps the old stamp
/// until a refresh updates it, and the GC, seeing a stale stamp and a fresh row, leaves both alone.</para>
/// <para>An older build stamps and prunes on the dimension row's own <c>last_seen</c> and never reads this table, and with no
/// index its prune scans the dimension. So that column is still refreshed every <see cref="WideRowRefreshHours"/> (not every
/// <see cref="PayloadDimensions.LastSeenRefreshGuardHours"/>), in the same statement under the same lock rule, to keep that
/// prune from retiring live content. That refresh can be heap-only.</para>
/// <para>A plain table with a primary key and a <c>last_seen</c> index, which the GC orders by. The stamp update is not
/// heap-only, but the row is narrow.</para>
/// </summary>
public static class PayloadDimensionSeen
{
    /// <summary>The stamp table of a dimension table, schema-qualified (<c>collect.query_text_dim_seen</c>).</summary>
    public static string TableName(string dimTable) => "collect." + SeenName(dimTable);

    /// <summary>The unqualified stamp table name of a dimension table.</summary>
    public static string SeenName(string dimTable)
    {
        PayloadDimensions.PayloadColumnOf(dimTable);
        return dimTable + "_seen";
    }

    /// <summary>The primary key's name, the one PostgreSQL gives an inline key.</summary>
    public static string PrimaryKeyName(string dimTable) => SeenName(dimTable) + "_pkey";

    /// <summary>The name of the foreign key V298 creates and V326 drops (<see cref="PayloadDimensionSeenForeignKeyDrop"/>).</summary>
    public static string ForeignKeyName(string dimTable) => SeenName(dimTable) + "_dim_fkey";

    /// <summary>The index the dimension GC orders by.</summary>
    public static string LastSeenIndexName(string dimTable) => "idx_" + SeenName(dimTable) + "_last_seen";

    /// <summary>The trigger function's name, schema-qualified.</summary>
    public static string TrackFunctionName(string dimTable) => "collect." + SeenName(dimTable) + "_track";

    /// <summary>The insert trigger's name on the dimension table.</summary>
    public static string InsertTriggerName(string dimTable) => "trg_" + SeenName(dimTable) + "_ins";

    /// <summary>The dimension table's own <c>last_seen</c> index before the rung, dropped by <see cref="DropWideIndexSql"/>.</summary>
    public static string WideIndexName(string dimTable) => "idx_" + dimTable + "_last_seen";

    /// <summary>
    /// The smallest horizon an older build's dimension prune can use, in hours: its cutoff is the retention (at least one day, the resolver's clamp) plus one day of margin
    /// (<c>DarlingRetention.ComputeDimensionCutoff</c> and the plan dimension's dedicated horizon both subtract at least that).
    /// </summary>
    public const int OlderBuildCutoffHours = 48;

    /// <summary>
    /// How stale the dimension row's own <c>last_seen</c> may get before the refresh rewrites it, in hours. Half of <see cref="OlderBuildCutoffHours"/>: a live row's own stamp then trails by at most this plus one
    /// <see cref="PayloadDimensions.LastSeenRefreshGuardHours"/> (the refresh only looks at a row when its stamp row is stale), well inside the older build's cutoff.
    /// </summary>
    public const int WideRowRefreshHours = OlderBuildCutoffHours / 2;

    /// <summary>The SQL fragment the refresh interpolates.</summary>
    public static readonly string WideRowRefreshInterval =
        "interval '" + WideRowRefreshHours.ToString(CultureInfo.InvariantCulture) + " hours'";

    /// <summary>
    /// The invariant the derivation must satisfy: the refresh is no more frequent than the stamp's own guard, and a live digest's dimension row stays inside the dimension GC's smallest cutoff (<see cref="OlderBuildCutoffHours"/>).
    /// A row that keeps being referenced trails by at most the refresh interval plus one stamp guard, and what is left of the cutoff after that must be at least another guard width.
    /// That is also why every stamp the GC retires is behind <see cref="WideRowRefreshHours"/>, so a refresh that races the GC always rewrites the dimension row the GC then re-checks.
    /// </summary>
    public static bool WideRowRefreshStaysInsideDimensionCutoff() =>
        WideRowRefreshHours >= PayloadDimensions.LastSeenRefreshGuardHours
        && WideRowRefreshHours + (2 * PayloadDimensions.LastSeenRefreshGuardHours) <= OlderBuildCutoffHours;

    /// <summary>
    /// The table of the rung (V298), created with no key. <see cref="PrimaryKeySql"/>, <see cref="ForeignKeySql"/> and <see cref="LastSeenIndexSql"/> are added after <see cref="BackfillSql"/>,
    /// because loading a bare table is several times cheaper than loading one with its key and index (V281's measurement). Fillfactor 90 keeps room for the rows the refresh rewrites.
    /// </summary>
    public static string CreateTableSql(string dimTable) => $@"
CREATE TABLE IF NOT EXISTS {TableName(dimTable)} (
    digest bytea NOT NULL,
    last_seen timestamp NOT NULL
) WITH (fillfactor = 90);";

    /// <summary>The primary key, added after <see cref="BackfillSql"/>. Idempotent.</summary>
    public static string PrimaryKeySql(string dimTable) => $@"
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = '{TableName(dimTable)}'::regclass AND contype = 'p') THEN
        ALTER TABLE {TableName(dimTable)} ADD CONSTRAINT {PrimaryKeyName(dimTable)} PRIMARY KEY (digest);
    END IF;
END
$$;";

    /// <summary>
    /// The foreign key to the dimension row, <c>ON DELETE CASCADE</c>, as V298 creates it. V326 drops it (<see cref="PayloadDimensionSeenForeignKeyDrop"/>): it costs one primary key lookup of the stamp table
    /// per deleted dimension row, and the GC deletes the stamps itself. Only V298 runs this. Idempotent.
    /// </summary>
    public static string ForeignKeySql(string dimTable) => $@"
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = '{TableName(dimTable)}'::regclass AND conname = '{ForeignKeyName(dimTable)}') THEN
        ALTER TABLE {TableName(dimTable)}
            ADD CONSTRAINT {ForeignKeyName(dimTable)} FOREIGN KEY (digest)
            REFERENCES collect.{dimTable} (digest) ON DELETE CASCADE;
    END IF;
END
$$;";

    /// <summary>The index the GC orders by, built after the load. Idempotent.</summary>
    public static string LastSeenIndexSql(string dimTable) =>
        $"CREATE INDEX IF NOT EXISTS {LastSeenIndexName(dimTable)} ON {TableName(dimTable)} (last_seen);";

    /// <summary>
    /// The trigger of the rung: after each <c>INSERT</c> statement on the dimension table, one <c>INSERT ... SELECT</c> writes the stamp rows of the rows that statement inserted, in key order.
    /// A statement trigger with a transition table, so a batch costs one insert, and <c>ON CONFLICT DO UPDATE</c> or <c>DO NOTHING</c> puts only the rows it inserted there.
    /// <c>CREATE TRIGGER</c> takes a SHARE ROW EXCLUSIVE lock on the dimension table, held to the rung's commit, so no insert falls between the trigger and the backfill. Idempotent.
    /// </summary>
    public static string TriggerSql(string dimTable) => $@"
CREATE OR REPLACE FUNCTION {TrackFunctionName(dimTable)}() RETURNS trigger
LANGUAGE plpgsql AS $f$
BEGIN
    INSERT INTO {TableName(dimTable)} (digest, last_seen)
    SELECT n.digest, n.last_seen
    FROM landed AS n
    ORDER BY n.digest
    ON CONFLICT (digest) DO NOTHING;
    RETURN NULL;
END
$f$;

DROP TRIGGER IF EXISTS {InsertTriggerName(dimTable)} ON collect.{dimTable};
CREATE TRIGGER {InsertTriggerName(dimTable)}
    AFTER INSERT ON collect.{dimTable}
    REFERENCING NEW TABLE AS landed
    FOR EACH STATEMENT
    EXECUTE FUNCTION {TrackFunctionName(dimTable)}();";

    /// <summary>
    /// Writes the stamp row of every dimension row that has none, stamped with the dimension row's own <c>last_seen</c>. The rung runs it once after <see cref="TriggerSql"/>,
    /// when the stamp table is empty, as one sequential pass over the dimension's main heap (no TOAST). The anti-join makes a second run insert nothing.
    /// </summary>
    public static string BackfillSql(string dimTable) => $@"
INSERT INTO {TableName(dimTable)} (digest, last_seen)
SELECT t.digest, t.last_seen
FROM collect.{dimTable} AS t
WHERE NOT EXISTS (SELECT 1 FROM {TableName(dimTable)} AS s WHERE s.digest = t.digest);";

    /// <summary>
    /// Drops the dimension row's own <c>last_seen</c> index. The rung runs it last: from the rung's commit the GC reads this
    /// table's index, so nothing orders by the dimension's. An older build that prunes on it scans the dimension instead.
    /// </summary>
    public static string DropWideIndexSql(string dimTable) => $"DROP INDEX IF EXISTS collect.{WideIndexName(dimTable)};";

    /// <summary>
    /// The GC's first step: gives every dimension row with no stamp row one, stamped with its own <c>last_seen</c>, so the GC judges it by that stamp. A row lacks one only when it was written with the trigger off
    /// (a restore that disables triggers, a session in replica mode), and a GC that reads the stamp table alone would keep it for good.
    /// It runs in keyset slices of the digest (<see cref="LivenessAdoptSlice"/>), so no statement reads either primary key from end to end.
    /// </summary>
    public static LivenessAdoptSlice AdoptSlice(string dimTable) =>
        new("collect." + dimTable, TableName(dimTable), new[] { PayloadDimensions.DigestColumn }, PayloadDimensions.LastSeenColumn);

    /// <summary>The whole rung (V298), in its one transaction, for every dimension table. Order: the lock timeout, then per
    /// table the empty stamp table, the trigger, the backfill, the key, the foreign key and the index, and last the drop of
    /// the dimension's own <c>last_seen</c> index.</summary>
    public static string RungSql(int lockTimeoutSeconds)
    {
        var sb = new System.Text.StringBuilder();
        sb.Append("SET LOCAL lock_timeout = '").Append(lockTimeoutSeconds.ToString(CultureInfo.InvariantCulture)).Append("s';\n");
        foreach (var dimTable in PayloadDimensions.DimTables)
        {
            sb.Append(CreateTableSql(dimTable)).Append('\n')
              .Append(TriggerSql(dimTable)).Append('\n')
              .Append(BackfillSql(dimTable)).Append('\n')
              .Append(PrimaryKeySql(dimTable)).Append('\n')
              .Append(ForeignKeySql(dimTable)).Append('\n')
              .Append(LastSeenIndexSql(dimTable)).Append('\n');
        }

        foreach (var dimTable in PayloadDimensions.DimTables)
        {
            sb.Append(DropWideIndexSql(dimTable)).Append('\n');
        }

        return sb.ToString();
    }
}
