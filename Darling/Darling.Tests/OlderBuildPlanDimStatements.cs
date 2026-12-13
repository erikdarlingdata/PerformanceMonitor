/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Globalization;

namespace Darling.Tests;

/// <summary>
/// The plan dimension statements of the build before V362 (#11516), kept as that build wrote them (dev's PayloadDimensions.UpsertSql,
/// TouchSql and CursoredDeleteSql, the plan map's touch arms in QueryStorePlanMap, PgTableTuning's query_plan_dim ALTER and its
/// UntunedHypertablesSql sweep, and PlanDimRecompression's UPDATE). An older build rolled back onto a converted store still runs them, so
/// <see cref="PlanContentOlderBuildWritesLiveTests"/> runs each against a store with routed stamps. They are frozen on purpose: a change to
/// the current statements must not change what the older build does.
/// </summary>
internal static class OlderBuildPlanDimStatements
{
    private const string Dim = "query_plan_dim";

    private const string Seen = "query_plan_dim_seen";

    private const string GuardInterval = "INTERVAL '6 hours'";

    private const string WideInterval = "interval '24 hours'";

    private const string PlanMapGuardInterval = "interval '6 hours'";

    private static string Freshness() =>
        "WHERE NOT EXISTS (\n" +
        $"    SELECT 1 FROM {Seen} s\n" +
        "    WHERE s.digest = u.digest\n" +
        $"    AND   s.last_seen >= $3 - {GuardInterval})\n" +
        "ORDER BY u.digest\n" +
        "ON CONFLICT (digest) DO UPDATE SET last_seen = EXCLUDED.last_seen\n" +
        $"WHERE {Dim}.last_seen < EXCLUDED.last_seen - {WideInterval}";

    /// <summary>The compressed branch: $1 digests (bytea[]), $2 gzip payloads (bytea[]), $3 the collection time.</summary>
    internal static string UpsertCompressed() =>
        $"INSERT INTO {Dim} (digest, query_plan_gz, last_seen)\n" +
        "SELECT u.digest, u.payload, $3\n" +
        "FROM unnest($1::bytea[], $2::bytea[]) AS u(digest, payload)\n" +
        Freshness();

    /// <summary>The text branch (plan_xml_compression = 'none'): $1 digests (bytea[]), $2 payloads (text[]), $3 the collection time.</summary>
    internal static string UpsertText() =>
        $"INSERT INTO {Dim} (digest, query_plan_xml, last_seen)\n" +
        "SELECT u.digest, u.payload, $3\n" +
        "FROM unnest($1::bytea[], $2::text[]) AS u(digest, payload)\n" +
        Freshness();

    /// <summary>The touch: $1 digests (bytea[]), $2 the collection time. Returns the digests with no dimension row.</summary>
    internal static string Touch() =>
        "WITH want AS (\n" +
        $"    SELECT d.digest FROM {Dim} d\n" +
        "    WHERE d.digest = ANY($1::bytea[])\n" +
        "    AND   NOT EXISTS (\n" +
        $"        SELECT 1 FROM {Seen} s\n" +
        "        WHERE s.digest = d.digest\n" +
        $"        AND   s.last_seen >= $2 - {GuardInterval})),\n" +
        "stamped AS (\n" +
        $"    UPDATE {Seen} SET last_seen = $2\n" +
        "    WHERE digest IN (\n" +
        $"        SELECT s.digest FROM {Seen} s\n" +
        "        WHERE s.digest IN (SELECT digest FROM want)\n" +
        $"        AND   s.last_seen < $2 - {GuardInterval}\n" +
        "        ORDER BY s.digest\n" +
        "        FOR UPDATE SKIP LOCKED)\n" +
        "    RETURNING 1),\n" +
        "adopted AS (\n" +
        $"    INSERT INTO {Seen} (digest, last_seen)\n" +
        "    SELECT m.digest, $2\n" +
        "    FROM (SELECT w.digest FROM want w\n" +
        $"          WHERE NOT EXISTS (SELECT 1 FROM {Seen} s WHERE s.digest = w.digest)\n" +
        "          OFFSET 0) AS m\n" +
        $"    WHERE EXISTS (SELECT 1 FROM {Dim} d WHERE d.digest = m.digest FOR KEY SHARE SKIP LOCKED)\n" +
        "    ORDER BY m.digest\n" +
        "    ON CONFLICT (digest) DO NOTHING\n" +
        "    RETURNING 1),\n" +
        "widened AS (\n" +
        $"    UPDATE {Dim} SET last_seen = $2\n" +
        "    WHERE digest IN (\n" +
        $"        SELECT d.digest FROM {Dim} d\n" +
        "        WHERE d.digest IN (SELECT digest FROM want)\n" +
        $"        AND   d.last_seen < $2 - {WideInterval}\n" +
        "        ORDER BY d.digest\n" +
        "        FOR UPDATE SKIP LOCKED)\n" +
        "    RETURNING 1)\n" +
        "SELECT w.digest FROM unnest($1::bytea[]) AS w(digest)\n" +
        $"WHERE NOT EXISTS (SELECT 1 FROM {Dim} d WHERE d.digest = w.digest)\n" +
        "ORDER BY w.digest";

    /// <summary>
    /// The plan map's touch arms (<c>dim_touch</c>, <c>dim_adopt</c>, <c>dim_wide_touch</c>) as they ran after the map's own touch, with the
    /// touched digests supplied as $1 (bytea[]) and the touch time as $5 (timestamp); $2 to $4 are unused placeholders the real statement
    /// binds, so the arms keep their text. Returns the digests the arms saw.
    /// </summary>
    internal static string PlanMapTouchArms() =>
        "WITH map_touch AS (\n" +
        "    SELECT t.digest FROM unnest($1::bytea[]) AS t(digest) WHERE $2::int IS NOT NULL AND $3::int IS NOT NULL AND $4::int IS NOT NULL\n" +
        "),\n" +
        "dim_touch AS (\n" +
        $"    UPDATE collect.{Seen} AS d\n" +
        "    SET last_seen = $5::timestamp\n" +
        "    WHERE d.digest IN (\n" +
        $"        SELECT s.digest FROM collect.{Seen} AS s\n" +
        "        WHERE s.digest IN (SELECT digest FROM map_touch WHERE digest IS NOT NULL)\n" +
        $"          AND s.last_seen < $5::timestamp - {PlanMapGuardInterval}\n" +
        "        ORDER BY s.digest\n" +
        "        FOR UPDATE SKIP LOCKED)\n" +
        "    RETURNING d.digest\n" +
        "),\n" +
        "dim_adopt AS (\n" +
        $"    INSERT INTO collect.{Seen} (digest, last_seen)\n" +
        "    SELECT m.digest, $5::timestamp\n" +
        "    FROM (SELECT w.digest\n" +
        "          FROM (SELECT DISTINCT digest FROM map_touch WHERE digest IS NOT NULL) AS w\n" +
        $"          WHERE NOT EXISTS (SELECT 1 FROM collect.{Seen} AS s WHERE s.digest = w.digest)\n" +
        "          OFFSET 0) AS m\n" +
        $"    WHERE EXISTS (SELECT 1 FROM collect.{Dim} AS d WHERE d.digest = m.digest FOR KEY SHARE SKIP LOCKED)\n" +
        "    ORDER BY m.digest\n" +
        "    ON CONFLICT (digest) DO NOTHING\n" +
        "    RETURNING digest\n" +
        "),\n" +
        "dim_wide_touch AS (\n" +
        $"    UPDATE collect.{Dim} AS d\n" +
        "    SET last_seen = $5::timestamp\n" +
        "    WHERE d.digest IN (\n" +
        $"        SELECT w.digest FROM collect.{Dim} AS w\n" +
        "        WHERE w.digest IN (SELECT digest FROM map_touch WHERE digest IS NOT NULL)\n" +
        $"          AND w.last_seen < $5::timestamp - {WideInterval}\n" +
        "        ORDER BY w.digest\n" +
        "        FOR UPDATE SKIP LOCKED)\n" +
        "    RETURNING d.digest\n" +
        ")\n" +
        "SELECT (SELECT count(*) FROM dim_touch) + (SELECT count(*) FROM dim_adopt) + (SELECT count(*) FROM dim_wide_touch), (SELECT count(*) FROM map_touch)";

    /// <summary>The dimension GC: $1 the cutoff (timestamp), $2 the cursor when <paramref name="hasCursor"/>.</summary>
    internal static string CursoredDelete(int cap, bool hasCursor)
    {
        var capText = cap.ToString(CultureInfo.InvariantCulture);
        var windowPages = System.Math.Max(1, cap / 4).ToString(CultureInfo.InvariantCulture);
        const string sampleEvery = "200";
        return
            "WITH stale AS MATERIALIZED (\n" +
            $"    SELECT s.digest, s.last_seen, s.ctid AS seen_ctid FROM collect.{Seen} s\n" +
            "    WHERE s.last_seen < $1\n" +
            (hasCursor ? "    AND   s.last_seen >= $2\n" : string.Empty) +
            $"    ORDER BY s.last_seen LIMIT {capText}),\n" +
            "sample AS MATERIALIZED (\n" +
            "    SELECT (k.ctid::text::point)[0]::bigint AS page\n" +
            "    FROM (SELECT f.digest, row_number() OVER (ORDER BY f.last_seen) AS rn FROM stale f) AS u\n" +
            $"    JOIN collect.{Dim} k ON k.digest = u.digest\n" +
            $"    WHERE u.rn % {sampleEvery} = 1 OR u.rn = (SELECT count(*) FROM stale)),\n" +
            "win AS MATERIALIZED (\n" +
            "    SELECT w.lo, w.hi FROM (\n" +
            "        SELECT percentile_disc(0.05) WITHIN GROUP (ORDER BY page) AS lo,\n" +
            "               percentile_disc(0.95) WITHIN GROUP (ORDER BY page) AS hi\n" +
            "        FROM sample) AS w\n" +
            $"    WHERE w.hi - w.lo < {windowPages}),\n" +
            "near AS MATERIALIZED (\n" +
            "    SELECT r.digest, r.row_ctid FROM (\n" +
            $"        SELECT d.digest, d.ctid AS row_ctid, d.last_seen FROM collect.{Dim} d\n" +
            "        WHERE d.ctid >= (SELECT format('(%s,0)', w.lo)::tid FROM win w)\n" +
            "        AND   d.ctid <  (SELECT format('(%s,0)', w.hi + 1)::tid FROM win w)\n" +
            "        OFFSET 0) AS r\n" +
            "    WHERE r.last_seen < $1\n" +
            "    AND   r.digest IN (SELECT f.digest FROM stale f)),\n" +
            "judged AS MATERIALIZED (\n" +
            "    SELECT f.digest, f.last_seen, f.seen_ctid,\n" +
            $"           COALESCE(n.row_ctid, (SELECT k.ctid FROM collect.{Dim} k\n" +
            "                                 WHERE k.digest = f.digest AND k.last_seen < $1)) AS row_ctid\n" +
            "    FROM stale f LEFT JOIN near n ON n.digest = f.digest),\n" +
            "orphan AS MATERIALIZED (\n" +
            "    SELECT j.seen_ctid FROM judged j\n" +
            "    WHERE j.row_ctid IS NULL\n" +
            $"    AND   (SELECT k.ctid FROM collect.{Dim} k WHERE k.digest = j.digest) IS NULL),\n" +
            "more AS MATERIALIZED (\n" +
            $"    SELECT s.digest, s.last_seen, s.ctid AS seen_ctid, x.row_ctid FROM collect.{Seen} s\n" +
            "    LEFT JOIN LATERAL (\n" +
            $"        SELECT k.ctid AS row_ctid, k.last_seen < $1 AS is_due FROM collect.{Dim} k\n" +
            "        WHERE k.digest = s.digest\n" +
            "        OFFSET 0) AS x ON true\n" +
            "    WHERE s.last_seen < $1\n" +
            "    AND   s.last_seen >= (SELECT max(f.last_seen) FROM stale f)\n" +
            "    AND   NOT EXISTS (SELECT 1 FROM stale f WHERE f.digest = s.digest)\n" +
            "    AND   x.is_due IS NOT FALSE\n" +
            "    ORDER BY s.last_seen\n" +
            $"    LIMIT (SELECT {capText} - count(*) FROM judged j WHERE j.row_ctid IS NOT NULL) - (SELECT count(*) FROM orphan)),\n" +
            "due AS MATERIALIZED (\n" +
            "    SELECT j.digest, j.last_seen, j.row_ctid, j.seen_ctid FROM judged j WHERE j.row_ctid IS NOT NULL\n" +
            "    UNION ALL\n" +
            "    SELECT m.digest, m.last_seen, m.row_ctid, m.seen_ctid FROM more m WHERE m.row_ctid IS NOT NULL),\n" +
            "gone AS (\n" +
            $"    DELETE FROM collect.{Dim} d\n" +
            "    WHERE d.ctid = ANY (ARRAY(SELECT due.row_ctid FROM due))\n" +
            "    AND   d.last_seen < $1\n" +
            "    RETURNING d.digest),\n" +
            "unstamped AS (\n" +
            $"    DELETE FROM collect.{Seen} s\n" +
            "    WHERE s.ctid = ANY (ARRAY(SELECT due.seen_ctid FROM gone JOIN due ON due.digest = gone.digest))\n" +
            "    AND   s.last_seen < $1\n" +
            "    RETURNING s.digest),\n" +
            "lone AS (\n" +
            $"    DELETE FROM collect.{Seen} s\n" +
            "    WHERE s.ctid = ANY (ARRAY(\n" +
            "        SELECT o.seen_ctid FROM orphan o\n" +
            "        UNION ALL\n" +
            "        SELECT m.seen_ctid FROM more m WHERE m.row_ctid IS NULL))\n" +
            "    AND   s.last_seen < $1\n" +
            "    RETURNING s.last_seen),\n" +
            "moved AS (\n" +
            $"    DELETE FROM collect.{Seen} s\n" +
            "    WHERE (SELECT count(*) FROM unstamped) < (SELECT count(*) FROM gone)\n" +
            "    AND   s.digest = ANY (ARRAY(\n" +
            "        SELECT x.digest FROM (\n" +
            "            SELECT g.digest FROM gone g\n" +
            "            UNION ALL\n" +
            "            SELECT u.digest FROM unstamped u) AS x\n" +
            "        GROUP BY x.digest HAVING count(*) = 1))\n" +
            "    RETURNING 1)\n" +
            "SELECT due.last_seen FROM gone JOIN due ON due.digest = gone.digest\n" +
            "UNION ALL\n" +
            "SELECT l.last_seen FROM lone l";
    }

    /// <summary>PgTableTuning's literal storage statement for the dimension.</summary>
    internal const string TuningAlter =
        "ALTER TABLE collect.query_plan_dim SET (autovacuum_vacuum_scale_factor = 0.02, autovacuum_vacuum_threshold = 10000)";

    /// <summary>PgTableTuning's sweep for hypertables still missing the insert tuning.</summary>
    internal const string UntunedHypertablesSql = @"
SELECT format('%I.%I', h.hypertable_schema, h.hypertable_name)
FROM timescaledb_information.hypertables h
JOIN pg_class c ON c.relname = h.hypertable_name
JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = h.hypertable_schema
WHERE COALESCE(array_to_string(c.reloptions, ','), '') NOT LIKE '%insert_scale_factor%'";

    /// <summary>The recompression verb's batch UPDATE: $1 digests (bytea[]), $2 gzip payloads (bytea[]).</summary>
    internal const string RecompressUpdate = """
        UPDATE query_plan_dim
        SET query_plan_gz = u.gz,
            query_plan_xml = NULL
        FROM unnest($1::bytea[], $2::bytea[]) AS u(digest, gz)
        WHERE query_plan_dim.digest = u.digest
        AND   query_plan_dim.query_plan_xml IS NOT NULL
        """;
}
