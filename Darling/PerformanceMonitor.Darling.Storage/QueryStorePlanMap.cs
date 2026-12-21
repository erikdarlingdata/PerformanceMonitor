/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The <c>(server_id, database_name, plan_id) → digest</c> map that lets Query Store facts reference plan XML
/// they do not carry (#2210). Inline plan XML re-shipped the same plans 5.0x (43 GB total, 3,743 MB a day).
///
/// <para>Facts have no digest column: a fact row is written when runtime stats arrive, possibly cycles BEFORE its plan XML is
/// fetched. The absence of a map row IS the pending state ("plan not yet collected"). The map is also the fetch's source of
/// truth (#2312): <see cref="TouchAndProbeSql"/> says which referenced plans lack a row.</para>
///
/// <para><b>This table's last_seen IS LOAD-BEARING and is the only protection Query Store digests have.</b> The dimension GC
/// sweeps on <c>last_seen</c> rather than anti-joining references, so every cycle that references a digest must refresh it, which
/// <see cref="TouchAndProbeSql"/> does (#2312 Finding 3).</para>
///
/// <para>The GC's second belt does not cover this: its cutoff is clamped by the oldest DIGEST-CARRYING fact
/// (<c>DarlingRetention.ComputeDimensionCutoff</c>) and Query Store facts carry none. Do not add a Query Store entry to
/// <see cref="PayloadDimensions.All"/> to fix that, because the entry means "this fact column holds a digest".</para>
/// </summary>
public static class QueryStorePlanMap
{
    /// <summary>The map table. Not a hypertable: one row per distinct plan per database, ~175k rows/day of
    /// churn on the measured fleet and near-static once a catalog is warm, so it is dimension-shaped rather
    /// than time-series and is pruned on <see cref="LastSeenColumn"/> rather than by drop_chunks.</summary>
    public const string TableName = "collect.query_store_plan_map";

    /// <summary>The liveness column, swept by the prune and stamped by <see cref="TouchAndProbeSql"/>.</summary>
    public const string LastSeenColumn = "last_seen";

    /* This const mirrors the IMMUTABLE migration rung that created the table and stays byte-frozen with it.
       The LIVE shape differs in two places: V77 relaxed digest to nullable for the #2312 content-less marker
       rows (a plan whose XML the engine cannot persist gets a map row with a NULL digest, so the probe reads
       it as known instead of refetching it forever), and V149 (#4250) drops the last_seen btree index and
       sets fillfactor 90, so the liveness touch's UPDATE (see TouchAndProbeSql below) can go HOT: last_seen
       is the only indexed column that touch ever changed, so once nothing indexes it and the page has
       fillfactor headroom, the touch stops writing a new index entry and (once the page has room) stops
       moving the tuple. The prune (DarlingRetention.UnorderedRowCappedDeleteSql, item 3 of #4250) is the
       only other reader of that index and keeps working off a row-capped sequential scan instead. */
    public const string CreateTableSql = @"CREATE TABLE IF NOT EXISTS collect.query_store_plan_map (
    server_id integer NOT NULL,
    database_name text NOT NULL,
    plan_id bigint NOT NULL,
    digest bytea NOT NULL,
    plan_hash text,
    last_seen timestamp NOT NULL,
    PRIMARY KEY (server_id, database_name, plan_id)
);";

    /* Deliberately NO index on digest. Nothing reads this table by digest: readers resolve
       (server_id, database_name, plan_id) -> digest through the primary key, the liveness touch joins on that
       same key, and the dimension GC sweeps its OWN last_seen rather than asking who references a digest. An
       index nothing queries is pure write tax on a table every plan fetch upserts into. If a reverse lookup
       ("which plans share this content") is ever wanted, add it with the query that needs it. */

    /// <summary>
    /// Records what the plan fetch landed: one row per plan, carrying the digest written to <c>query_plan_dim</c>, or a NULL digest
    /// for a plan whose XML the engine reports as absent (too large to persist, forced-plan failures). The NULL-digest MARKER is
    /// a stored fact so the probe does not re-select those plans every cycle (#2312, V77).
    ///
    /// <para>Both COALESCEs in the conflict arm never replace knowledge with absence: a NULL refetch keeps the stored <c>digest</c>,
    /// and a fetch without a hash keeps the stored <c>plan_hash</c>. Real content or a real hash still advances both.</para>
    ///
    /// <para><c>plan_hash</c> detects in-place rewrites. It is stored because <c>sys.query_store_plan.query_plan_hash</c> reads WITHOUT
    /// decompressing the plan, and <see cref="TouchAndProbeSql"/> compares it against the batch's live hash each cycle (#2312 Finding 4).</para>
    ///
    /// <para>Ordered by the conflict key: concurrent batch upserts that lock rows in different orders deadlock (#1801), as on
    /// <see cref="DarlingModuleMap.RefreshSql"/>. Keep the ORDER BY.</para>
    /// </summary>
    public const string UpsertSql = @"INSERT INTO collect.query_store_plan_map
    (server_id, database_name, plan_id, digest, plan_hash, last_seen)
SELECT server_id, database_name, plan_id, digest, plan_hash, stamped
FROM unnest($1::integer[], $2::text[], $3::bigint[], $4::bytea[], $5::text[], $6::timestamp[])
     AS batch(server_id, database_name, plan_id, digest, plan_hash, stamped)
ORDER BY server_id, database_name, plan_id
ON CONFLICT (server_id, database_name, plan_id) DO UPDATE SET
    digest = COALESCE(EXCLUDED.digest, query_store_plan_map.digest),
    plan_hash = COALESCE(EXCLUDED.plan_hash, query_store_plan_map.plan_hash),
    last_seen = EXCLUDED.last_seen
WHERE EXCLUDED.last_seen >= query_store_plan_map.last_seen";

    /// <summary>
    /// The liveness assertion AND the missing-set probe, one round trip (#2312): for the distinct
    /// <c>(database_name, plan_id, plan_hash)</c> a cycle's runtime batch references, refresh BOTH this map row's <c>last_seen</c> and the
    /// dimension row's, and return per batch row whether the store resolves it and whether its stored hash still matches the live one.
    ///
    /// <para>Both stamps come from the SAME pass, so a map row's <c>last_seen</c> is never older than the newest fact batch that
    /// referenced it and the map prune cannot race the dimension GC. Content then ages out N days since last REFERENCE (V75 horizon).</para>
    ///
    /// <para><c>resolved</c> is "a map row exists", including NULL-digest markers, so a plan the engine cannot persist is known.
    /// <c>hash_stale</c> means the plan kept its id and changed content, and the caller refetches it. A stored NULL hash is never
    /// stale: it is adopted from the batch. <c>stamped_at</c> is the map row's <c>last_seen</c> as the statement leaves it, and the probe
    /// cache counts a confirmation from it (<see cref="FetchProbeVerdict.ConfirmedAtUtc"/>).</para>
    ///
    /// <para>Query Store resets need no detection: the new plan ids come back unresolved and the fetch list picks them up.</para>
    ///
    /// <para>The CTEs run to completion even though the final statement is a SELECT, because PostgreSQL executes data-modifying
    /// <c>WITH</c> statements exactly once. Without that the stamping would silently stop.</para>
    ///
    /// <para>Both guard sites, <c>touched</c> and <c>dim_touch</c>, interpolate <see cref="QueryStoreLivenessTouchGuard.GuardInterval"/>,
    /// the only place the width is written. Each is a PER-ROW predicate. Hash adoption rides the same guard: un-guarding it would
    /// rewrite every legacy row each cycle until its first touch.</para>
    ///
    /// <para><b>The dimension steps never wait on a row lock (#9304).</b> <c>dim_touch</c> (the stamp row of <c>query_plan_dim_seen</c>,
    /// never its <c>content_day</c>) uses <c>FOR UPDATE SKIP LOCKED</c>, as <see cref="PayloadDimensions.TouchSql"/> does. The GC locks the
    /// dimension row then its stamp row, and this statement reaches the stamp row first, so waiting would deadlock (40P01) and roll back
    /// the cycle. A skipped row is one the GC already holds, at its cutoff. <c>dim_adopt</c> gives a legacy dimension row with no stamp
    /// row one, as <see cref="PayloadDimensions.TouchSql"/>'s adopt step does. It uses <c>FOR KEY SHARE SKIP LOCKED</c>: a stamp
    /// written for a row a GC batch then deletes would outlive it (#10025), and the stamp insert would wait through the foreign key (#9304).
    /// The stamp test sits behind <c>OFFSET 0</c> so the planner cannot push the locking test below it and lock every touched plan's dimension row.</para>
    ///
    /// <para>The CTE is ordered by the map's primary key (#1801). An <c>ORDER BY</c> in a CTE feeding <c>UPDATE ... FROM</c> is not a
    /// guaranteed lock order: it makes the common plan deterministic. If a deadlock is observed, drive the update from an ordered
    /// <c>SELECT ... FOR UPDATE</c>.</para>
    /// </summary>
    public static readonly string TouchAndProbeSql = @"WITH touched AS (
    SELECT m.server_id, m.database_name, m.plan_id, m.digest, batch.plan_hash AS live_hash
    FROM collect.query_store_plan_map AS m
    JOIN unnest($1::integer[], $2::text[], $3::bigint[], $4::text[])
         AS batch(server_id, database_name, plan_id, plan_hash)
      ON  batch.server_id = m.server_id
      AND batch.database_name = m.database_name
      AND batch.plan_id = m.plan_id
    WHERE m.last_seen < $5::timestamp - " + QueryStoreLivenessTouchGuard.GuardInterval + @"
    ORDER BY m.server_id, m.database_name, m.plan_id
),
map_touch AS (
    UPDATE collect.query_store_plan_map AS m
    SET last_seen = $5::timestamp,
        plan_hash = COALESCE(m.plan_hash, t.live_hash)
    FROM touched AS t
    WHERE m.server_id = t.server_id
      AND m.database_name = t.database_name
      AND m.plan_id = t.plan_id
    RETURNING t.digest
),
dim_touch AS (
    UPDATE collect.query_plan_dim_seen AS d
    SET last_seen = $5::timestamp
    WHERE d.digest IN (
        SELECT s.digest FROM collect.query_plan_dim_seen AS s
        WHERE s.digest IN (SELECT digest FROM map_touch WHERE digest IS NOT NULL)
          AND s.last_seen < $5::timestamp - " + QueryStoreLivenessTouchGuard.GuardInterval + @"
        ORDER BY s.digest
        FOR UPDATE SKIP LOCKED)
    RETURNING d.digest
),
dim_adopt AS (
    INSERT INTO collect.query_plan_dim_seen (digest, last_seen)
    SELECT m.digest, $5::timestamp
    FROM (SELECT w.digest
          FROM (SELECT DISTINCT digest FROM map_touch WHERE digest IS NOT NULL) AS w
          WHERE NOT EXISTS (SELECT 1 FROM collect.query_plan_dim_seen AS s WHERE s.digest = w.digest)
          OFFSET 0) AS m
    WHERE EXISTS (SELECT 1 FROM collect.query_plan_dim AS d WHERE d.digest = m.digest FOR KEY SHARE SKIP LOCKED)
    ORDER BY m.digest
    ON CONFLICT (digest) DO NOTHING
    RETURNING digest
)
SELECT
    batch.server_id,
    batch.database_name,
    batch.plan_id,
    (m.plan_id IS NOT NULL) AS resolved,
    (m.plan_id IS NOT NULL AND m.plan_hash IS NOT NULL AND batch.plan_hash IS NOT NULL
        AND m.plan_hash <> batch.plan_hash) AS hash_stale,
    CASE WHEN t.plan_id IS NOT NULL THEN $5::timestamp ELSE m.last_seen END AS stamped_at
FROM unnest($1::integer[], $2::text[], $3::bigint[], $4::text[])
     AS batch(server_id, database_name, plan_id, plan_hash)
LEFT JOIN collect.query_store_plan_map AS m
       ON  m.server_id = batch.server_id
       AND m.database_name = batch.database_name
       AND m.plan_id = batch.plan_id
LEFT JOIN (SELECT DISTINCT server_id, database_name, plan_id FROM touched) AS t
       ON  t.server_id = batch.server_id
       AND t.database_name = batch.database_name
       AND t.plan_id = batch.plan_id
ORDER BY batch.server_id, batch.database_name, batch.plan_id";

    /// <summary>
    /// Strips the <see cref="DateTimeKind"/> off a timestamp before it is bound to any of this class's <c>::timestamp</c> parameters
    /// (<see cref="UpsertSql"/>'s stamp array, <see cref="TouchAndProbeSql"/>'s <c>$5</c>, the prune cutoff).
    ///
    /// <para>The #1969 trap: Npgsql infers <c>timestamptz</c> from a <c>Utc</c> or <c>Local</c> Kind, PostgreSQL converts it into the session
    /// zone, and the row lands at the wrong hour with no error. A <c>last_seen</c> written early ages a row out ahead of its facts.
    /// The value is relabelled, not shifted, so callers pass UTC.</para>
    /// </summary>
    public static DateTime Naive(DateTime utc) => DateTime.SpecifyKind(utc, DateTimeKind.Unspecified);

    /// <summary>
    /// Days of margin the map prune adds past the fact-retention horizon. **Strictly less than the dimension
    /// GC's margin**, which is <c>ChunkIntervalDays + 1</c>, see <see cref="MarginOrderingHolds"/>.
    /// </summary>
    public const int PruneMarginDays = 1;

    /// <summary>
    /// The invariant the two horizons must satisfy: the DIMENSION must outlive the MAP. A pruned map row with a surviving dim row
    /// renders "not collected" and is self-correcting. A pruned DIM row with a surviving map row resolves a live fact to absent
    /// content, the silent-missing-plans failure. A function so a change to either margin or to <c>ChunkIntervalDays</c> fails a test.
    /// </summary>
    public static bool MarginOrderingHolds(int chunkIntervalDays) =>
        PruneMarginDays < chunkIntervalDays + 1;

    /* Retires map rows whose facts have all aged out. Since V149 (#4250) dropped LastSeenColumn's btree
       index, the three-scan slice shape this table used to run here (two min() subqueries plus the
       DELETE) cost a sequential scan three times over per statement — on this table's field scale
       (4.04 M rows / 709 MB), a real but modest cost; on its sibling query_store_text (6.86 M rows / ~5
       GB main fork + ~4.35 GB TOAST) the same shape reads on the order of tens of GB per slice. #4250
       item 3 replaced it fleet-wide (both tables) with DarlingRetention.UnorderedRowCappedDeleteSql: a
       single ctid-capped scan with no ORDER BY, which this table's PRIMARY KEY is not indexed by anyway
       (LastSeenColumn has no index to sort through), removing the two extra scans entirely. See that
       builder's summary for why dropping the ordering is correct against a FIXED cutoff, and
       DarlingRetention.LivenessTouchedTablePruneRowCap for how the cap is sized from the field's
       last_seen age histogram.

       Timestamp-driven, NOT an existence check against query_store_stats. An anti-join against a 43 GB
       hypertable per map row is exactly the cost this architecture avoids, and it is unnecessary here
       because TouchAndProbeSql keeps last_seen current for anything live — the same argument the
       dimension GC already rests on, applied to one more timestamped table.

       A plan whose query goes quiet needs no special handling: it stops being touched, its facts age out
       within retention, and the margin ordering retires the map row before the dim row it points at. */
}
