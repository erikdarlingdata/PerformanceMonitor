/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */

/// <summary>
/// #11220: the recent-plan pick of get_query_store_regressions (<c>DarlingStoredPlanReader.QueryStoreRecentPlansSql</c>) joined the
/// raw snapshots to the page's wanted groups, and the planner hash-joined, so the read cost grew with the server's whole window instead
/// of the page. The pick now carries the page's query ids and database names as <c>= ANY</c> filters on the raw scan, so only the wanted
/// groups' rows reach the join, and its answer must not change. These tests plant a store with a known pick for every kind of group (newest
/// plan, a tie, a group only the interval table holds, a group whose raw snapshot is newest, groups with nothing in the window), run
/// the shipped statement and the statement as it was before, and assert the picks are the same.
/// </summary>
public sealed class QueryStoreRecentPlansPickLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live recent-plan test (it mints its own scratch database).";
    private const int ServerId = 71;
    private const int OtherServerId = 72;
    private const int NoiseQueries = 9000;

    /// <summary>The statement before #11220, verbatim except for the doc comment: the raw arm joins the snapshots to the wanted groups.</summary>
    internal static readonly string OldRecentPlansSql = $$"""
        WITH wanted AS
        (
            SELECT w.database_name, w.query_id
            FROM unnest($2::text[], $3::bigint[]) AS w(database_name, query_id)
        ),
        picked_raw AS
        (
            SELECT DISTINCT ON (s.database_name, s.query_id)
                s.database_name, s.query_id, s.plan_id
            FROM query_store_stats AS s
            JOIN wanted AS w
              ON  w.database_name = s.database_name
              AND w.query_id = s.query_id
            WHERE s.server_id = $1
            AND   s.collection_time >= $4
            AND   s.collection_time <= $5
            AND   s.last_execution_time >= $4
            AND   s.plan_id IS NOT NULL
            ORDER BY s.database_name, s.query_id, s.last_execution_time DESC, s.plan_id DESC
        ),
        picked_interval AS
        (
            SELECT DISTINCT ON (i.database_name, i.query_id)
                i.database_name, i.query_id, i.plan_id
            FROM collect.query_store_interval_wide AS i
            JOIN wanted AS w
              ON  w.database_name = i.database_name
              AND w.query_id = i.query_id
            WHERE i.server_id = $1
            AND   i.first_execution_time >= $4 - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
            AND   i.first_execution_time <= $5 + {{QueryStoreIntervalWide.FirstExecUpperSlackSql}}
            AND   i.last_execution_time >= $4
            AND   i.collection_time <= $5
            AND   i.plan_id IS NOT NULL
            AND   EXISTS
                  (
                      SELECT 1
                      FROM wanted AS w2
                      WHERE NOT EXISTS
                            (
                                SELECT 1
                                FROM picked_raw AS r2
                                WHERE r2.database_name = w2.database_name
                                AND   r2.query_id = w2.query_id
                            )
                  )
            AND   NOT EXISTS
                  (
                      SELECT 1
                      FROM picked_raw AS r
                      WHERE r.database_name = i.database_name
                      AND   r.query_id = i.query_id
                  )
            ORDER BY i.database_name, i.query_id, i.last_execution_time DESC, i.plan_id DESC
        ),
        picked AS
        (
            SELECT database_name, query_id, plan_id FROM picked_raw
            UNION ALL
            SELECT database_name, query_id, plan_id FROM picked_interval
        )
        SELECT
            p.database_name,
            p.query_id,
            p.plan_id,
            d.query_plan_xml,
            d.query_plan_gz,
            CASE WHEN m.plan_id IS NULL THEN
            (
                SELECT t.query_plan_text
                FROM query_store_stats AS t
                WHERE t.server_id = $1
                AND   t.database_name = p.database_name
                AND   t.query_id = p.query_id
                AND   t.plan_id = p.plan_id
                AND   t.collection_time >= $4
                AND   t.collection_time <= $5
                AND   t.query_plan_text IS NOT NULL
                ORDER BY t.collection_time DESC
                LIMIT 1
            ) END AS inline_plan_text
        FROM picked AS p
        LEFT JOIN collect.query_store_plan_map AS m
          ON  m.server_id = $1
          AND m.database_name = p.database_name
          AND m.plan_id = p.plan_id
        LEFT JOIN query_plan_dim AS d
          ON d.digest = m.digest
        """;

    /// <summary>One group of the page and the plan the pick must name (null: the group has no row in the answer).</summary>
    private static readonly (string Database, long QueryId, long? Plan)[] Groups =
    [
        ("dbA", 1, 12),     /* two plans: the newer last_execution_time wins, and a newer NULL-plan row is skipped */
        ("dbA", 2, 22),     /* a tie on last_execution_time goes to the higher plan_id (an older row has a higher plan_id still) */
        ("dbB", 1, 31),     /* the same query_id in another database */
        ("dbA", 4, 42),     /* only the interval table holds it in the window */
        ("dbA", 5, 51),     /* raw answers, though the interval table holds a newer plan for it */
        ("dbA", 6, null),   /* no snapshot at all */
        ("dbA", 7, null),   /* its only snapshot is collected after the window end */
        ("dbA", 8, null),   /* its only snapshot ran before the window start */
        ("dbC", 1, 301),    /* #11220: the slice row is newest, but too close to the slice start to settle the group, so the older chunk is read too */
        ("dbC", 2, 312),    /* the slice row re-reports an old interval (stale last_execution_time), so the older chunk's plan wins */
        ("dbC", 3, 321),    /* nothing in the slice, the plan is in the compressed history only */
        ("dbC", 4, 334),    /* a tie on last_execution_time between the slice and the older chunk: the higher plan_id (the slice's) wins */
        ("dbC", 5, 342),    /* the same tie with the higher plan_id in the older chunk */
    ];

    [Fact]
    public async Task TheShippedPick_IsTheOldPick_ForEveryGroup()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        var end = LiveClock.AnchoredEnd();
        var start = end.AddHours(-168);

        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, null, ct);
        if (scratch.TimescaleEnabled)
        {
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await using var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection);
            await stop.ExecuteNonQueryAsync(ct);
        }

        /* The service's own order: the tuning list creates idx_query_store_stats_server_db_query_plan_time, the index the pair filter reads. */
        await PgTableTuning.ApplyAsync(connection, null, ct);
        await SeedAsync(connection, start, end, ct);
        await CompressOlderChunksAsync(connection, scratch.TimescaleEnabled, end, ct);

        var databases = Groups.Select(g => g.Database).Append("dbA").ToArray();
        var queries = Groups.Select(g => g.QueryId).Append(1L).ToArray();

        var shipped = await RunAsync(connection, DarlingStoredPlanReader.QueryStoreRecentPlansSql, databases, queries, start, end, ct);
        var before = await RunAsync(connection, OldRecentPlansSql, databases, queries, start, end, ct);
        var withFilters = await RunAsync(connection, FiltersOnlyRecentPlansSql, databases, queries, start, end, ct);

        var expected = Groups.Where(g => g.Plan is not null)
            .Select(g => $"{g.Database}|{g.QueryId}|{g.Plan}|{(g.Plan == 42 ? "" : "plan-text-" + g.Plan)}")
            .OrderBy(x => x, StringComparer.Ordinal).ToList();
        Assert.Equal(expected, before);
        Assert.Equal(before, withFilters);
        Assert.Equal(before, shipped);
    }

    /// <summary>
    /// #11220: the raw chunks older than the end's day compress, as the policy does a day and an hour after a chunk closes, so the older
    /// step of the pick reads compressed batches. A store without TimescaleDB has no chunks to compress.
    /// </summary>
    private static async Task CompressOlderChunksAsync(NpgsqlConnection connection, bool timescale, DateTime end, CancellationToken ct)
    {
        if (!timescale)
        {
            return;
        }

        await using (var enable = new NpgsqlCommand(TimescaleSupport.EnableCompressionSql("query_store_stats"), connection))
        {
            await enable.ExecuteNonQueryAsync(ct);
        }

        await using var compress = new NpgsqlCommand(
            "SELECT count(compress_chunk(c, if_not_compressed => true)) FROM show_chunks('query_store_stats'::regclass, older_than => @cut) AS c", connection)
        { CommandTimeout = 600 };
        compress.Parameters.Add(new NpgsqlParameter { ParameterName = "cut", NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(end.Date, DateTimeKind.Unspecified) });
        await compress.ExecuteNonQueryAsync(ct);
    }

    /// <summary>The statement as #11253 shipped it (the old one plus the two <c>= ANY</c> filters on the raw pick), the commit before the slice (#11220).</summary>
    private static readonly string FiltersOnlyRecentPlansSql = OldRecentPlansSql.Replace(
        "ORDER BY s.database_name, s.query_id, s.last_execution_time DESC, s.plan_id DESC",
        "AND   s.query_id = ANY($3::bigint[]) AND s.database_name = ANY($2::text[]) ORDER BY s.database_name, s.query_id, s.last_execution_time DESC, s.plan_id DESC",
        StringComparison.Ordinal);

    /// <summary>
    /// #11220 measurement, not a check: with DARLING_COLD_OUT naming a folder, seeds one busy server (1.3 million snapshots over 168 hours, the
    /// older chunks compressed), writes one EXPLAIN (ANALYZE, BUFFERS) script per statement into the folder and leaves the database in place
    /// (its name in db.txt) so the caller can restart the server and time each statement cold. Without the variable it does nothing.
    /// </summary>
    [Fact]
    public async Task ColdReadMeasurement_SeedsABusyServerAndWritesTheScripts()
    {
        var outFolder = Environment.GetEnvironmentVariable("DARLING_COLD_OUT");
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(outFolder) || string.IsNullOrEmpty(baseConnectionString), "Measurement only: set DARLING_COLD_OUT and DARLING_TEST_PG.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        var end = LiveClock.AnchoredEnd();
        var start = end.AddHours(-168);

        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, null, ct);
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await PgTableTuning.ApplyAsync(connection, null, ct);
        await using (var server = new NpgsqlCommand(
            @"INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
              VALUES (@a, 'cold-a', 'cold-a', TRUE, 16, @t, @t)", connection))
        {
            server.Parameters.AddWithValue("a", ServerId);
            server.Parameters.AddWithValue("t", DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
            await server.ExecuteNonQueryAsync(ct);
        }

        /* 10,000 groups, 2,000 of them snapshotted every 15 minutes (a rotating fifth), and the 30 groups of the page in every snapshot. */
        await using (var bulk = new NpgsqlCommand(
            @"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, query_hash, query_plan_hash, query_text, query_plan_text, execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time)
              SELECT 900000000 + k * 100000 + g, t.ts, @server, 'cold', 'bulk' || (g / 500), (g % 500) + 1, 600000 + g * 2 + CASE WHEN k > 600 THEN 1 ELSE 0 END,
                     '0xQ' || g, '0xP' || g, repeat('SELECT /* bulk */ ', 12) || g, NULL, 10, 1000, 800, t.ts - interval '1 minute' * (g % 40)
              FROM generate_series(0, 671) AS k
              CROSS JOIN LATERAL (SELECT @s + interval '15 minutes' * k AS ts) AS t
              CROSS JOIN generate_series(0, 9999) AS g
              WHERE ((g + k) % 5 = 0 AND NOT (g BETWEEN 35 AND 39 AND k >= 300)) OR g < 30", connection) { CommandTimeout = 1800 })
        {
            bulk.Parameters.AddWithValue("server", ServerId);
            bulk.Parameters.AddWithValue("s", DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
            await bulk.ExecuteNonQueryAsync(ct);
        }

        /* The plan map and dimension a post-cutover store holds for each plan, so the pick resolves text through them and never reads the inline column. */
        await using (var dimension = new NpgsqlCommand(
            @"INSERT INTO query_plan_dim (digest, query_plan_xml, last_seen)
              SELECT decode(md5(x::text), 'hex'), '<ShowPlanXML/>', @t FROM generate_series(0, 19999) AS x ON CONFLICT DO NOTHING;
              INSERT INTO collect.query_store_plan_map (server_id, database_name, plan_id, digest, plan_hash, last_seen)
              SELECT @server, 'bulk' || (g / 500), 600000 + g * 2 + j, decode(md5((g * 2 + j)::text), 'hex'), '0xAA', @t
              FROM generate_series(0, 9999) AS g CROSS JOIN generate_series(0, 1) AS j", connection) { CommandTimeout = 600 })
        {
            dimension.Parameters.AddWithValue("server", ServerId);
            dimension.Parameters.AddWithValue("t", DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
            await dimension.ExecuteNonQueryAsync(ct);
        }

        await CompressOlderChunksAsync(connection, scratch.TimescaleEnabled, end, ct);
        await using (var analyze = new NpgsqlCommand("ANALYZE query_store_stats", connection) { CommandTimeout = 600 })
        {
            await analyze.ExecuteNonQueryAsync(ct);
        }

        string pgCtl = Environment.GetEnvironmentVariable("DARLING_COLD_PGCTL") ?? "";
        string pgData = Environment.GetEnvironmentVariable("DARLING_COLD_PGDATA") ?? "";
        await connection.CloseAsync();

        async Task RestartAsync()
        {
            NpgsqlConnection.ClearAllPools();
            using var process = System.Diagnostics.Process.Start(new System.Diagnostics.ProcessStartInfo(pgCtl, $"restart -w -m fast -D \"{pgData}\" -l \"{pgData}.restart.log\"") { UseShellExecute = false })!;
            await process.WaitForExitAsync(ct);
            Assert.Equal(0, process.ExitCode);
        }

        async Task<string[]> ExplainAsync(string sql, int[] groups)
        {
            var dbs = string.Join(",", groups.Select(g => "bulk" + (g / 500)));
            var qs = string.Join(",", groups.Select(g => (g % 500) + 1));
            await using var c = new NpgsqlConnection(connectionString);
            await c.OpenAsync(ct);
            await using (var prepare = new NpgsqlCommand("PREPARE p(int, text[], bigint[], timestamp, timestamp) AS\n" + sql, c))
            {
                await prepare.ExecuteNonQueryAsync(ct);
            }

            var rows = new List<string>();
            await using var explain = new NpgsqlCommand(
                $"EXPLAIN (ANALYZE, BUFFERS) EXECUTE p({ServerId}, '{{{dbs}}}', '{{{qs}}}', '{start:yyyy-MM-dd HH:mm:ss}', '{end:yyyy-MM-dd HH:mm:ss}')", c) { CommandTimeout = 300 };
            await using var reader = await explain.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                rows.Add(reader.GetString(0));
            }

            return rows.ToArray();
        }

        var report = new List<string>();
        var pages = new (string Name, int[] Groups)[]
        {
            ("page30", Enumerable.Range(0, 30).ToArray()),
            ("mixed35", Enumerable.Range(0, 30).Concat(Enumerable.Range(35, 5)).ToArray()),
        };
        var statements = new (string Name, string Sql)[]
        {
            ("before", OldRecentPlansSql),
            ("filters", FiltersOnlyRecentPlansSql),
            ("slice", DarlingStoredPlanReader.QueryStoreRecentPlansSql),
        };
        Directory.CreateDirectory(outFolder!);
        foreach (var (pageName, groups) in pages)
        {
            foreach (var (name, sql) in statements)
            {
                await RestartAsync();
                var cold = await ExplainAsync(sql, groups);
                var warm = await ExplainAsync(sql, groups);
                await File.WriteAllLinesAsync(Path.Combine(outFolder!, $"{pageName}-{name}-cold.txt"), cold, ct);
                string Sum(string[] plan) =>
                    plan.FirstOrDefault(l => l.Contains("Buffers:"))?.Trim() + " | " + plan.FirstOrDefault(l => l.Contains("Execution Time"))?.Trim() + " | decompress nodes " + plan.Count(l => l.Contains("Decompress"));
                report.Add($"KEEP: {pageName} {name} cold {Sum(cold)}");
                report.Add($"KEEP: {pageName} {name} warm {Sum(warm)}");
            }
        }

        await File.WriteAllLinesAsync(Path.Combine(outFolder!, "report.txt"), report, ct);

        /* The old and the new statement agree on the busy page and the mixed one. */
        await using var check = new NpgsqlConnection(connectionString);
        await check.OpenAsync(ct);
        foreach (var (_, groups) in pages)
        {
            var databases = groups.Select(g => "bulk" + (g / 500)).ToArray();
            var queries = groups.Select(g => (long)((g % 500) + 1)).ToArray();
            var shipped = await RunAsync(check, DarlingStoredPlanReader.QueryStoreRecentPlansSql, databases, queries, start, end, ct);
            var before = await RunAsync(check, OldRecentPlansSql, databases, queries, start, end, ct);
            Assert.Equal(before, shipped);
        }
    }

    private static async Task<List<string>> RunAsync(
        NpgsqlConnection connection, string sql, string[] databases, long[] queries, DateTime start, DateTime end, CancellationToken ct)
    {
        NpgsqlCommand Command(string text)
        {
            var command = new NpgsqlCommand(text, connection);
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = databases });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = queries });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(start, DateTimeKind.Unspecified) });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
            return command;
        }

        var rows = new List<string>();
        await using (var command = Command(sql))
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                rows.Add($"{reader.GetString(0)}|{reader.GetInt64(1)}|{reader.GetInt64(2)}|{(reader.IsDBNull(5) ? "" : reader.GetString(5))}");
            }
        }

        rows.Sort(StringComparer.Ordinal);
        return rows;
    }

    private static async Task SeedAsync(NpgsqlConnection connection, DateTime start, DateTime end, CancellationToken ct)
    {
        async Task Exec(string sql, params (string Name, object Value)[] values)
        {
            await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
            foreach (var (name, value) in values)
            {
                command.Parameters.AddWithValue(name, value);
            }

            await command.ExecuteNonQueryAsync(ct);
        }

        DateTime U(DateTime t) => DateTime.SpecifyKind(t, DateTimeKind.Unspecified);

        await Exec(
            @"INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
              VALUES (@a, 'recent-plans-a', 'recent-plans-a', TRUE, 16, @t, @t), (@b, 'recent-plans-b', 'recent-plans-b', TRUE, 16, @t, @t)",
            ("a", ServerId), ("b", OtherServerId), ("t", U(end)));

        var raw = new List<(int Server, string Db, long Q, long? P, DateTime Collected, DateTime Last)>();
        void Row(string db, long q, long? p, DateTime collected, DateTime last, int server = ServerId) => raw.Add((server, db, q, p, collected, last));

        Row("dbA", 1, 11, end.AddHours(-30), end.AddHours(-30));
        Row("dbA", 1, 12, end.AddHours(-2), end.AddHours(-2));
        Row("dbA", 1, null, end.AddHours(-1), end.AddHours(-1));
        Row("dbA", 2, 21, end.AddHours(-5), end.AddHours(-5));
        Row("dbA", 2, 22, end.AddHours(-5), end.AddHours(-5));
        Row("dbA", 2, 23, end.AddHours(-50), end.AddHours(-50));
        Row("dbB", 1, 31, end.AddHours(-6), end.AddHours(-6));
        Row("dbA", 4, 41, end.AddHours(-3), start.AddHours(-1));
        Row("dbA", 5, 51, end.AddHours(-4), end.AddHours(-4));
        Row("dbA", 7, 71, end.AddHours(1), end.AddHours(1));
        Row("dbA", 8, 81, end.AddHours(-9), start.AddHours(-9));
        Row("dbA", 1, 99, end.AddHours(-1), end.AddHours(-1), OtherServerId);

        /* #11220: groups the 24 hour slice does not settle. The slice starts at end - 24 h and settles a group only past start + 1 h. */
        Row("dbC", 1, 301, end.AddHours(-3), end.AddHours(-23.5));
        Row("dbC", 1, 302, end.AddHours(-40), end.AddHours(-40));
        Row("dbC", 2, 311, end.AddHours(-2), end.AddHours(-30));
        Row("dbC", 2, 312, end.AddHours(-26), end.AddHours(-26));
        Row("dbC", 3, 321, end.AddHours(-100), end.AddHours(-100));
        Row("dbC", 4, 334, end.AddHours(-2), end.AddHours(-25.5));
        Row("dbC", 4, 333, end.AddHours(-25), end.AddHours(-25.5));
        Row("dbC", 5, 341, end.AddHours(-2), end.AddHours(-25.5));
        Row("dbC", 5, 342, end.AddHours(-25), end.AddHours(-25.5));

        await using (var insert = new NpgsqlCommand(
            @"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, query_hash, query_plan_hash, query_text, query_plan_text, execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time)
              SELECT 700000000 + t.n, t.at, t.s, 'recent-plans', t.db, t.q, t.p, '0xQ' || t.q, '0xP' || coalesce(t.p, 0), 'SELECT 1', CASE WHEN t.p IS NULL THEN NULL ELSE 'plan-text-' || t.p END, 10, 1000, 800, t.lt
              FROM unnest($1::timestamp[], $2::int[], $3::text[], $4::bigint[], $5::bigint[], $6::timestamp[]) WITH ORDINALITY AS t(at, s, db, q, p, lt, n)", connection))
        {
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = raw.Select(r => U(r.Collected)).ToArray() });
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = raw.Select(r => r.Server).ToArray() });
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = raw.Select(r => r.Db).ToArray() });
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = raw.Select(r => r.Q).ToArray() });
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = raw.Select(r => r.P).ToArray() });
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = raw.Select(r => U(r.Last)).ToArray() });
            await insert.ExecuteNonQueryAsync(ct);
        }

        /* The noise: other queries of the same server across the whole window, the rows the old statement read and threw away. */
        await Exec(
            @"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, query_hash, query_plan_hash, query_text, query_plan_text, execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time)
              SELECT 800000000 + q * 10 + k, @s + (interval '1 hour' * ((q * 7 + k * 25) % 165)), @server, 'recent-plans', 'noise' || (q % 4), 1000 + q, 5000 + q, '0xQ' || q, '0xP' || q,
                     'SELECT /* noise query text, long enough to make a row about as wide as a real one */ ' || q, NULL, 10, 1000, 800, @s + (interval '1 hour' * ((q * 7 + k * 25) % 165))
              FROM generate_series(1, @n) AS q, generate_series(0, 5) AS k",
            ("s", U(start)), ("server", ServerId), ("n", NoiseQueries));

        /* The interval table: a group the raw table has nothing for (dbA 4), and a newer plan for a group raw answers (dbA 5). */
        await Exec(
            @"INSERT INTO collect.query_store_interval_wide
                  (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, replica_role, runtime_stats_interval_id, interval_start_time_utc)
              VALUES
                  (@e1, @server, 'dbA', 4, 42, 'Regular', @f1, @e1, '0xQ4', 10, 1000, 800, NULL, 4001, @f1),
                  (@e1, @server, 'dbA', 5, 52, 'Regular', @f1, @e1, '0xQ5', 10, 1000, 800, NULL, 5001, @f1)",
            ("e1", U(end.AddHours(-1))), ("f1", U(end.AddHours(-2))), ("server", ServerId));

        await Exec("ANALYZE query_store_stats");
        await Exec("ANALYZE collect.query_store_interval_wide");
    }
}
