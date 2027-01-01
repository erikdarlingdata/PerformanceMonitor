/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The <c>(server_id, database_name, plan_id) → digest</c> map for plan XML Query Store facts do not carry (#2210).
/// No map row means the plan is not yet collected.
/// <para>This table's <c>last_seen</c> is the only protection Query Store digests have from the dimension GC, so every
/// referencing cycle must refresh it (<see cref="TouchAndProbeSql"/>, #2312). Do not add a Query Store entry to
/// <see cref="PayloadDimensions.All"/>: an entry means "this fact column holds a digest".</para>
/// </summary>
public static class QueryStorePlanMap
{
    /// <summary>The map table. Not a hypertable: one row per distinct plan per database, ~175k rows/day of
    /// churn on the measured fleet and near-static once a catalog is warm, so it is dimension-shaped rather
    /// than time-series and is pruned on <see cref="LastSeenColumn"/> rather than by drop_chunks.</summary>
    public const string TableName = "collect.query_store_plan_map";

    /// <summary>The liveness column, swept by the prune and stamped by <see cref="TouchAndProbeSql"/>.</summary>
    public const string LastSeenColumn = "last_seen";

    /// <summary>
    /// SQL that is true when a map row holds the plan a collected row ran: false only when both plan hashes are known and differ
    /// without case. Query Store restarts its ids when a database is created again, so a plan_id alone does not name a plan (#14494).
    /// </summary>
    public static string IsPlanOfSql(string mapHashSql, string collectedHashSql) =>
        $"((lower({mapHashSql}) = lower({collectedHashSql})) IS NOT FALSE)";

    /// <summary><see cref="IsPlanOfSql"/> for hashes already read.</summary>
    public static bool IsPlanOf(string? mapHash, string? collectedHash) =>
        mapHash is null || collectedHash is null || string.Equals(mapHash, collectedHash, StringComparison.OrdinalIgnoreCase);

    /// <summary>How far back a collected hash is looked for. There is no unbounded pass: compressed chunks have no useful index.</summary>
    public const int CollectedHashLookbackDays = 7;

    /// <summary>The newest stretch of <see cref="CollectedHashLookbackDays"/>, read first: its chunks are not compressed.</summary>
    public static readonly TimeSpan CollectedHashNewestSlice = TimeSpan.FromHours(24);

    /// <summary>
    /// The newest known plan hash collected for one Query Store plan. $1 server_id, $2 database_name, $3 query_id, $4 plan_id,
    /// $5 lower bound on collection_time.
    /// </summary>
    public const string CollectedPlanHashSql = """
        SELECT query_plan_hash
        FROM query_store_stats
        WHERE server_id = $1
        AND   database_name = $2
        AND   query_id = $3
        AND   plan_id = $4
        AND   collection_time >= $5
        AND   query_plan_hash IS NOT NULL
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    /// <summary>
    /// Runs a hash read shaped like <see cref="CollectedPlanHashSql"/> over the newest slice and then over the whole lookback, both
    /// counted back from <paramref name="asOf"/>. Null when no row in reach carries a hash.
    /// </summary>
    public static async Task<string?> ReadCollectedHashAsync(
        NpgsqlDataSource postgres, string sql, int serverId, string? databaseName, long queryId, long planId,
        DateTime asOf, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        foreach (var floor in new[] { asOf - CollectedHashNewestSlice, asOf.AddDays(-CollectedHashLookbackDays) })
        {
            await using var command = postgres.CreateCommand(sql);
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName ?? "" });
            command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = queryId });
            command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = planId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(floor, DateTimeKind.Unspecified) });
            if (await command.ExecuteScalarAsync(cancellationToken) is string hash && !string.IsNullOrWhiteSpace(hash))
            {
                return hash;
            }
        }

        return null;
    }

    /// <summary>
    /// Whether the map row with <paramref name="mapHash"/> holds the plan of (query_id, plan_id), by <see cref="IsPlanOf"/>. A hash
    /// read that fails leaves the collected hash unknown, so the stored plan still answers.
    /// </summary>
    public static async Task<bool> HoldsPlanOfAsync(
        NpgsqlDataSource postgres, string? mapHash, int serverId, string? databaseName, long queryId, long planId,
        DateTime asOf, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        if (mapHash is null)
        {
            return true;
        }

        try
        {
            return IsPlanOf(mapHash, await ReadCollectedHashAsync(
                postgres, CollectedPlanHashSql, serverId, databaseName, queryId, planId, asOf, commandTimeoutSeconds, cancellationToken));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return true;
        }
    }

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
    /// One row per fetched plan, with a NULL digest marker for XML the engine reports absent, so the probe does not
    /// re-select it (#2312, V77). <c>plan_hash</c> detects in-place rewrites without decompressing the plan. A fetch
    /// without XML keeps the stored digest unless both hashes are known and differ: that digest is another plan's.
    /// <para>Keep the ORDER BY: batch upserts locking rows in different orders deadlock (#1801).</para>
    /// </summary>
    public const string UpsertSql = @"INSERT INTO collect.query_store_plan_map
    (server_id, database_name, plan_id, digest, plan_hash, last_seen)
SELECT server_id, database_name, plan_id, digest, plan_hash, stamped
FROM unnest($1::integer[], $2::text[], $3::bigint[], $4::bytea[], $5::text[], $6::timestamp[])
     AS batch(server_id, database_name, plan_id, digest, plan_hash, stamped)
ORDER BY server_id, database_name, plan_id
ON CONFLICT (server_id, database_name, plan_id) DO UPDATE SET
    digest = CASE WHEN EXCLUDED.digest IS NULL AND EXCLUDED.plan_hash <> query_store_plan_map.plan_hash THEN NULL
                  ELSE COALESCE(EXCLUDED.digest, query_store_plan_map.digest) END,
    plan_hash = COALESCE(EXCLUDED.plan_hash, query_store_plan_map.plan_hash),
    last_seen = EXCLUDED.last_seen
WHERE EXCLUDED.last_seen >= query_store_plan_map.last_seen";

    /// <summary>
    /// Liveness stamp and missing-plan probe in one round trip (#2312): refreshes <c>last_seen</c> on the map and
    /// dimension rows in one pass, so the prune cannot race the GC. <c>resolved</c> includes NULL-digest markers,
    /// <c>hash_stale</c> means refetch, and a stored NULL hash is adopted, never stale.
    /// <para>Data-modifying CTEs run even though the final statement is a SELECT. Both guard sites use
    /// <see cref="QueryStoreLivenessTouchGuard.GuardInterval"/> as a per-row predicate.</para>
    /// <para><b>The dimension steps never wait on a row lock (#9304).</b> <c>dim_touch</c> uses
    /// <c>FOR UPDATE SKIP LOCKED</c> because the GC locks in the opposite order (40P01). <c>dim_adopt</c> uses
    /// <c>FOR KEY SHARE SKIP LOCKED</c> so no stamp outlives a GC delete (#10025). <c>OFFSET 0</c> stops the planner
    /// locking every touched plan's row.</para>
    /// <para>The CTE order makes the lock order deterministic in the common plan only (#1801). On a deadlock, drive the
    /// update from an ordered <c>SELECT ... FOR UPDATE</c>.</para>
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
    /// Relabels a UTC value Unspecified before it binds to a <c>::timestamp</c> parameter (#1969): a Utc or Local Kind
    /// binds as <c>timestamptz</c>, lands at the wrong hour silently, and ages rows out early.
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
