/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

/* #1776 own-store: every test mints its own scratch database through ScratchPostgres, so its seed is the only data the plan fetch sees. */

namespace Darling.Tests;

/// <summary>
/// #11356: the plan fetch of <c>get_analysis_facts</c> (<see cref="PgFactCollector.PlanAdvisorySql"/>, and the drill-down's byte-equal twin) groups
/// a window's rows by keys that hold the plan text's md5 instead of the text, so the planner can hash the group, and reads the text of the winners back.
/// The tests hold it to the statement as it was before (the reference below, which grouped by the text) on one seed that covers each shape of row the
/// rewrite could change, and on windows that hold no row and one row.
/// </summary>
public sealed class PlanAdvisoryNarrowGroupLiveTests
{
    private const int ServerId = 11356;
    private const int OtherServerId = 11357;

    /// <summary>
    /// The statement as it was before the group dropped the text (<c>PgFactCollector.PlanAdvisorySql</c> at origin/dev a1ff84e9a, with the routed plan content read of #11516): kept here only so the
    /// new read is held to its replies.
    /// </summary>
    internal static readonly string TextGroupedSql = $@"
/* #8570: the dimension is read only for the rows the fetch may return. query_stats holds one row per query per
   snapshot, so a four-hour window carries tens of thousands of rows and as many distinct plan digests, and a probe
   of the plan content's key per row or per digest is that many random reads of a table of tens of millions of
   rows on a cold cache (30,000 probes and 25 s of a 26 s read). The rank orders each plan's rows without the
   dimension; the probes then walk the plans' costliest rows in cost order and stop at the tenth that has a plan.
   A row has a plan when its own column is set or its digest's stamp routes to a content row that carries text or gzip
   bytes (#2069, #11516: one stamp lookup and one partition probe, or the legacy dimension row of a NULL-routed
   stamp), and a digest with no such row where its stamp routes it has none. Each plan is represented by its
   costliest row that has a plan, so a plan whose costliest row has none is ranked again over all its rows (misses,
   demoted). */
WITH grp AS
(
    /* #9495: the rows of the window are grouped before they are ranked. Every step below reads only a row's plan key,
       its query_plan_xml and query_plan_digest, and its cost, so rows that share those three are interchangeable
       except for cost, and only the costliest of them can matter. A seven-day window holds every snapshot row of the
       server, and ranking them all spilled to disk; the groups are a few percent as many. A NULL cost sorts first
       under DESC, so a group that holds any NULL-cost row takes that NULL, as the row would have ranked. */
    SELECT
        f.database_name,
        f.query_hash,
        COALESCE(f.query_plan_hash, f.plan_handle) AS plan_key,
        f.query_plan_xml,
        f.query_plan_digest,
        CASE WHEN bool_or(f.delta_worker_time IS NULL) THEN NULL ELSE max(f.delta_worker_time) END AS delta_worker_time
    /* #8570: the group reads the table's own thin columns and the plan's digest, not the plan. A plan under the 2 KB
       TOAST limit sits inline in the dimension row, so a join to the dimension here would carry every snapshot row
       with its whole plan (on 67,200 rows of 1.4 KB plans, 26 MB and 21 MB written to disk against 4.5 MB). */
    FROM query_stats AS f
    WHERE f.server_id = $1
    AND   f.collection_time >= $2
    AND   f.collection_time <= $3
    AND   (f.query_plan_xml IS NOT NULL OR f.query_plan_digest IS NOT NULL)
    /* #8570: the own column stays in this filter. 'query_plan_digest IS NOT NULL' alone implies the partial index
       ix_query_stats_digest_floor (collection_time only, rows with a digest), and the planner takes it over
       idx_query_stats_time (server_id, collection_time): it walks the window's rows of every server and fetches
       each one's heap page to test server_id (25,400 pages on a store of 18 servers, against 5,600 through the
       server index, for one server's 86,000-row window). */
    GROUP BY f.database_name, f.query_hash, COALESCE(f.query_plan_hash, f.plan_handle), f.query_plan_xml, f.query_plan_digest
),
cand AS MATERIALIZED
(
    SELECT
        g.query_plan_xml,
        g.query_plan_digest,
        g.delta_worker_time,
        /* #7886: one row per plan. query_stats holds one row per query per snapshot, and every snapshot row of a
           cached plan resolves to the same plan XML. Without this rank the hottest plan fills all ten slots and is
           parsed once per snapshot, so PLAN_WARNING's warning_count and critical_count multiply by its snapshot
           count and the two facts cover one to three plans instead of ten. The plan's costliest row with a plan
           stands for it, and the limit counts distinct plans. A plan is a statement's plan in one database:
           query_plan_hash is a shape hash that two statements with one shape share, as does one statement in two
           databases, and a hashless row's plan_handle is shared by every statement in its batch, so database_name
           and query_hash stay in the key. plan_id numbers the key so the steps below can match on it: the key's
           columns can be NULL, and an equality join on them would not match a NULL to a NULL. */
        DENSE_RANK() OVER (ORDER BY g.database_name, g.query_hash, g.plan_key) AS plan_id,
        ROW_NUMBER() OVER (PARTITION BY g.database_name, g.query_hash, g.plan_key ORDER BY g.delta_worker_time DESC) AS plan_rank
    FROM grp AS g
),
hits AS MATERIALIZED
(
    /* Each plan's costliest row, in cost order, probed one at a time until ten have a plan. The sorted, fenced
       subquery feeds the lateral lookup row by row, so the limit stops the probes at the tenth hit. The LIMIT 1
       keeps each probe an index lookup: without it the planner may hash the whole dimension. */
    SELECT t.plan_id, t.query_plan_xml, t.query_plan_digest, t.delta_worker_time
    FROM
    (
        SELECT c.plan_id, c.query_plan_xml, c.query_plan_digest, c.delta_worker_time
        FROM cand AS c
        WHERE c.plan_rank = 1
        ORDER BY c.delta_worker_time DESC
        OFFSET 0
    ) AS t
    LEFT JOIN LATERAL
    (
        SELECT 1 AS found
        FROM (SELECT t.query_plan_digest AS digest) AS k{PayloadDimensions.RoutedPlanContentLateral("s", "k.digest", "e")}
        WHERE t.query_plan_xml IS NULL
        AND   (e.query_plan_xml IS NOT NULL OR e.query_plan_gz IS NOT NULL)
        LIMIT 1
    ) AS has_plan ON true
    WHERE t.query_plan_xml IS NOT NULL OR has_plan.found IS NOT NULL
    ORDER BY t.delta_worker_time DESC
    LIMIT 10
),
misses AS MATERIALIZED
(
    /* The plans that are not hits and may still place: every one when there are fewer than ten hits, else those
       whose costliest row costs at least the tenth hit or has no cost. Such a plan may still place through a cheaper
       row that has a plan, or through a costliest row tied with the tenth hit that the walk did not reach. A plan
       whose costliest row costs less cannot place: none of its rows costs more. A NULL cost sorts first, so the
       tenth hit's cost is the hits' lowest that is not NULL (min skips NULLs), and a plan whose costliest row has no
       cost was probed before it. When the tenth hit has no cost either, a missed plan can at best tie it, and the
       per-row order breaks that tie arbitrarily too: none qualifies, so rows with no cost, however many, are not
       probed again. */
    SELECT c.plan_id
    FROM cand AS c
    CROSS JOIN (SELECT count(*) AS hit_count, min(h.delta_worker_time) AS floor_cost FROM hits AS h) AS w
    WHERE c.plan_rank = 1
    AND   c.plan_id NOT IN (SELECT h.plan_id FROM hits AS h)
    AND   (w.hit_count < 10
           OR (w.floor_cost IS NOT NULL AND (c.delta_worker_time IS NULL OR c.delta_worker_time >= w.floor_cost)))
),
demoted AS
(
    /* Each missed plan's costliest row that has a plan, over all its rows. */
    SELECT DISTINCT ON (c.plan_id) c.query_plan_xml, c.query_plan_digest, c.delta_worker_time
    FROM
    (
        SELECT c.plan_id, c.query_plan_xml, c.query_plan_digest, c.delta_worker_time
        FROM cand AS c
        WHERE c.plan_id IN (SELECT m.plan_id FROM misses AS m)
        OFFSET 0
    ) AS c
    LEFT JOIN LATERAL
    (
        SELECT 1 AS found
        FROM (SELECT c.query_plan_digest AS digest) AS k{PayloadDimensions.RoutedPlanContentLateral("s", "k.digest", "e")}
        WHERE c.query_plan_xml IS NULL
        AND   (e.query_plan_xml IS NOT NULL OR e.query_plan_gz IS NOT NULL)
        LIMIT 1
    ) AS has_plan ON true
    WHERE c.query_plan_xml IS NOT NULL OR has_plan.found IS NOT NULL
    ORDER BY c.plan_id, c.delta_worker_time DESC
)
SELECT COALESCE(r.query_plan_xml, w.query_plan_xml) AS query_plan_xml, w.query_plan_gz
FROM
(
    SELECT u.query_plan_xml, u.query_plan_digest, u.delta_worker_time
    FROM
    (
        SELECT h.query_plan_xml, h.query_plan_digest, h.delta_worker_time FROM hits AS h
        UNION ALL
        SELECT m.query_plan_xml, m.query_plan_digest, m.delta_worker_time FROM demoted AS m
    ) AS u
    ORDER BY u.delta_worker_time DESC
    LIMIT 10
) AS r
/* #2069: a plan in gzip bytes (query_plan_gz) has the text column NULL, so the projection carries BOTH forms and
   the C# side resolves text-else-gz (PayloadDimensions.ResolveContent). The ten winners' content is read here, by
   their digest, after the limit. */
{PayloadDimensions.RoutedPlanContentLateral("s", "r.query_plan_digest", "w")}
ORDER BY r.delta_worker_time DESC";

    [Fact]
    public Task TheNarrowGroup_ReturnsTheTextGroupedStatementsRows_OnEveryShapeOfRow() =>
        WithStoreAsync(async (connection, end, ct) =>
        {
            await SeedDimensionAsync(connection, ct);

            /* Plans 1 to 14 have a digest with text and four snapshots each: more than ten plans, costs 1,000 per plan apart. */
            for (var key = 1; key <= 14; key++)
            {
                await InsertAsync(connection, end, ct, key, digestTag: key, costs: [(key * 1000) + 111, (key * 1000) + 74, (key * 1000) + 37, key * 1000]);
            }

            /* Plan 15 has no plan hash and no plan handle, so its plan key is NULL. Plan 16 has no database name and no query hash. */
            await InsertAsync(connection, end, ct, 15, digestTag: 15, costs: [20_500, 20_400], planHash: null, planHandle: null);
            await InsertAsync(connection, end, ct, 16, digestTag: 16, costs: [21_500], database: null, queryHash: null);
            /* Plan 17 has a NULL cost among its rows, which sorts first under DESC. */
            await InsertAsync(connection, end, ct, 17, digestTag: 17, costs: [14_300, null, 14_100]);
            /* Plan 18's costliest row has no cost and its digest has no dimension row: no plan, and a miss of the walk. */
            await InsertAsync(connection, end, ct, 18, digestTag: 91, costs: [null]);

            /* Legacy rows: the plan's text sits in the row and there is no digest. */
            await InsertAsync(connection, end, ct, 19, digestTag: 0, costs: [30_000, 29_000], xml: "<ShowPlanXML>legacy 19</ShowPlanXML>");
            /* Plan 20 has two texts under one plan key: the text of the costliest row stands for the plan, once. */
            await InsertAsync(connection, end, ct, 20, digestTag: 0, costs: [31_000, 100], xml: "<ShowPlanXML>legacy 20 old</ShowPlanXML>");
            await InsertAsync(connection, end, ct, 20, digestTag: 0, costs: [40_000, 39_000], xml: "<ShowPlanXML>legacy 20 new</ShowPlanXML>");
            /* Plan 21 has its own text and a digest whose dimension row holds gzip bytes only: the row's own text comes back with the dimension's bytes. */
            await InsertAsync(connection, end, ct, 21, digestTag: 41, costs: [50_000, 49_000], xml: "<ShowPlanXML>legacy 21</ShowPlanXML>");
            /* Plan 26's text is empty. */
            await InsertAsync(connection, end, ct, 26, digestTag: 0, costs: [15_000], xml: "");

            /* Plan 22's digest has gzip bytes only. Plan 23's digest has a dimension row with no content, so it has no plan however much it costs. */
            await InsertAsync(connection, end, ct, 22, digestTag: 41, costs: [60_000]);
            await InsertAsync(connection, end, ct, 23, digestTag: 42, costs: [70_000, 69_000]);

            /* Plan 24's costliest rows point at a digest the dimension no longer holds, its cheaper rows at one with text: it is represented by the cheaper row, and
               places ahead of plan 13, the tenth plan of the walk. */
            await InsertAsync(connection, end, ct, 24, digestTag: 92, costs: [80_000, 79_000]);
            await InsertAsync(connection, end, ct, 24, digestTag: 24, costs: [13_500, 13_400]);
            /* Plan 28 has one row, alone in its snapshot. */
            await InsertAsync(connection, end.AddHours(-50), ct, 28, digestTag: 28, costs: [5]);

            /* A row before the window, and another server's rows, cost more than any of them and must not come back. */
            await InsertAsync(connection, end.AddDays(-10), ct, 25, digestTag: 25, costs: [9_999_999]);
            await InsertAsync(connection, end, ct, 27, digestTag: 27, costs: [9_999_998], serverId: OtherServerId);

            await ExecAsync(connection, ct, "ANALYZE query_stats");

            var start = Unspecified(end.AddDays(-7));
            var stop = Unspecified(end.AddMinutes(5));
            var rows = await StoreQueryDifferential.AssertSameRowsAsync(connection, TextGroupedSql, PgFactCollector.PlanAdvisorySql, [ServerId, start, stop], cancellationToken: ct);
            Assert.Equal(10, rows);

            /* The seed has the shapes: the returned rows hold the legacy text, the demoted plan and the text-and-bytes row, and none of the plans with no plan. */
            var returned = await TextsAsync(connection, PgFactCollector.PlanAdvisorySql, [ServerId, start, stop], ct);
            Assert.Contains("<ShowPlanXML>legacy 19</ShowPlanXML>|<null>", returned);
            Assert.Contains("<ShowPlanXML>legacy 20 new</ShowPlanXML>|<null>", returned);
            Assert.DoesNotContain("<ShowPlanXML>legacy 20 old</ShowPlanXML>|<null>", returned);
            Assert.Contains(returned, r => r.StartsWith("<ShowPlanXML>legacy 21</ShowPlanXML>|", StringComparison.Ordinal) && !r.EndsWith("<null>", StringComparison.Ordinal));
            Assert.Contains("<ShowPlanXML>dim 24</ShowPlanXML>|<null>", returned);
            Assert.DoesNotContain("<ShowPlanXML>dim 13</ShowPlanXML>|<null>", returned);
            Assert.DoesNotContain("<ShowPlanXML>dim 25</ShowPlanXML>|<null>", returned);
            Assert.DoesNotContain("<ShowPlanXML>dim 27</ShowPlanXML>|<null>", returned);
            Assert.DoesNotContain("<null>|<null>", returned);

            /* The drill-down reads its plans with this statement. */
            await StoreQueryDifferential.AssertSameRowsAsync(connection, TextGroupedSql, PgDrillDownCollector.PlanAdvisoryXmlSql, [ServerId, start, stop], cancellationToken: ct);

            /* A window that holds no row, and one that holds one: plan 28's only row. */
            Assert.Equal(0, await StoreQueryDifferential.AssertSameRowsAsync(connection, TextGroupedSql, PgFactCollector.PlanAdvisorySql, [ServerId, Unspecified(end.AddDays(-60)), Unspecified(end.AddDays(-50))], cancellationToken: ct));
            Assert.Equal(1, await StoreQueryDifferential.AssertSameRowsAsync(connection, TextGroupedSql, PgFactCollector.PlanAdvisorySql, [ServerId, Unspecified(end.AddHours(-50).AddMinutes(-30)), Unspecified(end.AddHours(-50).AddMinutes(-30))], cancellationToken: ct));
        });

    /// <summary>
    /// Plans 9 to 12 cost the same, and two places are left for them. Which two the statement returns is not fixed by the statement, so the test holds the new read to
    /// the old one on what is fixed: the plans above the tie in order, and two of the four tied plans.
    /// </summary>
    [Fact]
    public Task TiedPlansAtTheTenthHit_AreFilledFromTheTiedPlans_AsTheTextGroupedStatementDoes() =>
        WithStoreAsync(async (connection, end, ct) =>
        {
            await SeedDimensionAsync(connection, ct);
            for (var key = 1; key <= 8; key++)
            {
                await InsertAsync(connection, end, ct, key, digestTag: key, costs: [(key * 1000) + 5, key * 1000]);
            }

            for (var key = 9; key <= 12; key++)
            {
                await InsertAsync(connection, end, ct, key, digestTag: key, costs: [500, 400]);
            }

            await ExecAsync(connection, ct, "ANALYZE query_stats");
            object[] window = [ServerId, Unspecified(end.AddDays(-7)), Unspecified(end.AddMinutes(5))];
            var above = Enumerable.Range(1, 8).Reverse().Select(key => $"<ShowPlanXML>dim {key}</ShowPlanXML>|<null>").ToList();
            var tied = Enumerable.Range(9, 4).Select(key => $"<ShowPlanXML>dim {key}</ShowPlanXML>|<null>").ToList();

            foreach (var sql in new[] { TextGroupedSql, PgFactCollector.PlanAdvisorySql })
            {
                var rows = await TextsAsync(connection, sql, window, ct);
                Assert.Equal(10, rows.Count);
                Assert.Equal(above, rows.Take(8).ToList());
                Assert.Equal(2, rows.Skip(8).Distinct().Count());
                Assert.All(rows.Skip(8), row => Assert.Contains(row, tied));
            }
        });

    private static DateTime Unspecified(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    private static async Task<List<string>> TextsAsync(NpgsqlConnection connection, string sql, IReadOnlyList<object> parameters, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        foreach (var value in parameters)
        {
            command.Parameters.Add(new NpgsqlParameter { Value = value });
        }

        var rows = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var text = reader.IsDBNull(0) ? "<null>" : reader.GetString(0);
            var gz = reader.IsDBNull(1) ? "<null>" : Convert.ToHexString(reader.GetFieldValue<byte[]>(1));
            rows.Add(text + "|" + gz);
        }

        return rows;
    }

    /// <summary>
    /// Dimension rows by tag: 1 to 40 and 24 hold text 'dim tag'. Tag 41 holds gzip bytes only, 42 holds nothing, and 91 and 92 have no row at all (a digest the
    /// dimension no longer holds).
    /// </summary>
    private static async Task SeedDimensionAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await ExecAsync(connection, ct, @"
INSERT INTO query_plan_dim (digest, query_plan_xml, query_plan_gz, last_seen)
SELECT sha256(convert_to('d11356-' || t, 'UTF8')), '<ShowPlanXML>dim ' || t || '</ShowPlanXML>', NULL, now() AT TIME ZONE 'UTC'
FROM generate_series(1, 40) AS t");
        await ExecAsync(connection, ct, @"
INSERT INTO query_plan_dim (digest, query_plan_xml, query_plan_gz, last_seen)
VALUES (sha256(convert_to('d11356-41', 'UTF8')), NULL, '\x1f8b0800000000000003'::bytea, now() AT TIME ZONE 'UTC'),
       (sha256(convert_to('d11356-42', 'UTF8')), NULL, NULL, now() AT TIME ZONE 'UTC')");
    }

    private static long _collectionOffset;

    /// <summary>
    /// One snapshot row per cost for plan <paramref name="key"/>, newest snapshot first, on the digest of <paramref name="digestTag"/> (0 carries none). A plan key is
    /// the plan hash, else the plan handle.
    /// </summary>
    private static async Task InsertAsync(
        NpgsqlConnection connection, DateTime end, CancellationToken ct, int key, int digestTag, long?[] costs, string? xml = null,
        string? database = "PlanDb", string? queryHash = "", string? planHash = "", string? planHandle = "", int serverId = ServerId)
    {
        for (var snapshot = 0; snapshot < costs.Length; snapshot++)
        {
            await using var command = new NpgsqlCommand(@"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, plan_handle, query_plan_xml, query_plan_digest, delta_worker_time)
VALUES ($1, $2, $3, 'a11356', $4, $5, $6, $7, $8,
        CASE WHEN $9::int = 0 THEN NULL ELSE sha256(convert_to('d11356-' || $9::text, 'UTF8')) END, $10)", connection) { CommandTimeout = 120 };
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = CollectionIdGenerator.Next() + Interlocked.Increment(ref _collectionOffset) });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(end.AddMinutes(-30 - snapshot)) });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)database ?? DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = queryHash is null ? DBNull.Value : "0xH" + key });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = planHash is null ? DBNull.Value : "0xP" + key });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = planHandle is null ? DBNull.Value : "0xL" + key });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)xml ?? DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = digestTag });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = (object?)costs[snapshot] ?? DBNull.Value });
            await command.ExecuteNonQueryAsync(ct);
        }
    }

    private static async Task WithStoreAsync(Func<NpgsqlConnection, DateTime, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live plan advisory group tests (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var connectionString = scratch.ConnectionString;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var succeeded = false;
        try
        {
            await body(connection, LiveClock.Now(), ct);
            succeeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, succeeded, async (cleanupConnection, cleanupCt) =>
                await ExecAsync(cleanupConnection, cleanupCt, "DELETE FROM query_stats WHERE server_id IN (11356, 11357)"));
        }
    }

    private static async Task ExecAsync(NpgsqlConnection connection, CancellationToken ct, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        await command.ExecuteNonQueryAsync(ct);
    }
}
