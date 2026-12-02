/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */

/// <summary>
/// #10222: the plan-churn statements compute the facts of a database in one pass over the distinct plans, with a window for the first sighting
/// of the database, where a join back to a per-database CTE can be planned as a nested loop that rescans the CTE once per outer row on a
/// partitioned rollup. The join-back form is the oracle here: this class plants several servers, databases, queries and plans across every arm
/// of the closed-hours statement (raw before the served hours, the hours, the days, the hours, raw after), including plans seen once, plans
/// that arrive after the first collection, plans that sit in several arms, ties and rows with no database name, and asserts that each shipped
/// statement returns the oracle's rows over the same store, row for row, for every database choice.
/// </summary>
public sealed class QueryStoreClutterReshapedStatementsLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live reshaped-statement test (it mints its own scratch database).";

    private static readonly DateTime WindowStart = new(2026, 12, 1, 3, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime WindowEnd = new(2026, 12, 6, 20, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime HourStart = new(2026, 12, 1, 18, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime DayStart = new(2026, 12, 2, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime DayEnd = new(2026, 12, 5, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime HourEnd = new(2026, 12, 5, 6, 0, 0, DateTimeKind.Unspecified);

    private static readonly int[] Servers = [1, 2, 3];

    /// <summary>
    /// The oracle: the statement tail as a join of the per-plan facts to a per-database CTE, from <c>per_query</c> on. The shipped statements
    /// run the same facts without the join, so the oracle is each shipped statement's own head followed by this tail.
    /// </summary>
    private const string OracleTail = """
        per_query AS
        (
            SELECT server_id, database_name, query_id, COUNT(*) AS plans
            FROM per_plan
            GROUP BY server_id, database_name, query_id
        ),
        per_database AS
        (
            SELECT
                server_id,
                database_name,
                MIN(first_seen) AS first_collection,
                MAX(last_seen) AS last_collection
            FROM per_plan
            GROUP BY server_id, database_name
        ),
        plan_facts AS
        (
            SELECT
                p.server_id,
                p.database_name,
                COUNT(*) AS distinct_plans,
                COUNT(*) FILTER (WHERE p.first_seen = p.last_seen) AS plans_seen_once,
                COUNT(*) FILTER (WHERE p.first_seen > d.first_collection) AS plans_first_seen_after_first_collection
            FROM per_plan AS p
            JOIN per_database AS d
              ON  d.server_id = p.server_id
              AND d.database_name = p.database_name
            GROUP BY p.server_id, p.database_name
        ),
        query_facts AS
        (
            SELECT
                server_id,
                database_name,
                COUNT(*) AS distinct_queries,
                percentile_disc(0.95) WITHIN GROUP (ORDER BY plans) AS plans_per_query_p95,
                MAX(plans) AS plans_per_query_max
            FROM per_query
            GROUP BY server_id, database_name
        )
        SELECT
            d.server_id,
            d.database_name,
            d.first_collection,
            d.last_collection,
            q.distinct_queries::int,
            p.distinct_plans::int,
            q.plans_per_query_p95::int,
            q.plans_per_query_max::int,
            p.plans_seen_once::int,
            p.plans_first_seen_after_first_collection::int
        FROM per_database AS d
        JOIN plan_facts AS p
          ON  p.server_id = d.server_id
          AND p.database_name = d.database_name
        JOIN query_facts AS q
          ON  q.server_id = d.server_id
          AND q.database_name = d.database_name
        ORDER BY d.server_id, d.database_name
        """;

    /// <summary>
    /// Three servers, three databases (gamma on the third server only), forty queries each with one to four plans and the last with eight (a
    /// database needs at least twenty queries for its 95th percentile to sit below its maximum), a spread key k that decides which arms
    /// hold a plan, and a per-database shift dbo (hours) that moves a database's raw sightings later than its neighbours' on the same server, so
    /// the databases of one server have different first collections and a plan of the later database can sit on either side of the earlier
    /// database's first collection.
    /// </summary>
    private const string PlansCte = """
        WITH plans AS
        (
            SELECT s, db, q, p, (s * 7 + q * 3 + p * 5) % 11 AS k, CASE db WHEN 'beta' THEN 3 WHEN 'gamma' THEN 7 ELSE 0 END AS dbo
            FROM generate_series(1, 3) AS s
            CROSS JOIN (VALUES ('alpha'), ('beta'), ('gamma')) AS d(db)
            CROSS JOIN generate_series(1, 40) AS q
            CROSS JOIN LATERAL generate_series(1, CASE WHEN q = 40 THEN 8 ELSE 1 + ((s + q) % 4) END) AS p
            WHERE db <> 'gamma' OR s = 3
        )
        """;

    private sealed record Churn(int ServerId, string? Database, DateTime First, DateTime Last, int Queries, int Plans, int P95, int Max, int Once, int AfterFirst)
    {
        public override string ToString() => string.Join(
            " | ",
            ServerId.ToString(CultureInfo.InvariantCulture), Database ?? "<null>", First.ToString("o", CultureInfo.InvariantCulture), Last.ToString("o", CultureInfo.InvariantCulture),
            Queries, Plans, P95, Max, Once, AfterFirst);
    }

    private static async Task SeedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await ComposeStampLiveSupport.ExecAsync(connection, @"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
SELECT s, 'reshape-' || s, 'reshape-' || s, TRUE, 15, TIMESTAMP '2026-12-01', TIMESTAMP '2026-12-01' FROM generate_series(1, 3) AS s
ON CONFLICT (server_id) DO NOTHING", ct);

        /* raw before the served hours: one to three sightings of a plan, so its first and last sighting differ or tie */
        await ComposeStampLiveSupport.ExecAsync(connection, PlansCte + @"
INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, query_hash, query_plan_hash, query_text, execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time)
SELECT 900000000 + row_number() OVER (ORDER BY s, db, q, p, i), t, s, 'reshape-' || s, db, q, p, '0xQ' || q, '0xP' || p, 'SELECT 1', 10, 1000, 800, t
FROM
(
    SELECT s, db, q, p, i, TIMESTAMP '2026-12-01 03:00' + ((k + i * 4 + s) % 14 + dbo) * interval '1 hour' + (q * 3 + p) * interval '1 minute' + i * interval '7 minutes' AS t
    FROM plans CROSS JOIN generate_series(0, 2) AS i
    WHERE k IN (0, 1, 2, 5, 8) AND i < 1 + (k % 3)
) AS x", ct);

        /* raw after the served hours */
        await ComposeStampLiveSupport.ExecAsync(connection, PlansCte + @"
INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, query_hash, query_plan_hash, query_text, execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time)
SELECT 910000000 + row_number() OVER (ORDER BY s, db, q, p, i), t, s, 'reshape-' || s, db, q, p, '0xQ' || q, '0xP' || p, 'SELECT 1', 10, 1000, 800, t
FROM
(
    SELECT s, db, q, p, i, TIMESTAMP '2026-12-05 06:00' + ((k + i * 5 + q) % 30) * interval '1 hour' + (q * 3 + p) * interval '1 minute' + i * interval '7 minutes' AS t
    FROM plans CROSS JOIN generate_series(0, 1) AS i
    WHERE k IN (3, 4, 7) AND i < 1 + (k % 2)
) AS x", ct);

        /* the hours before the first served day */
        await ComposeStampLiveSupport.ExecAsync(connection, PlansCte + @"
INSERT INTO collect.query_store_clutter_plan_hourly (server_id, hour_utc, database_name, query_id, plan_id, first_seen, last_seen)
SELECT s, h, db, q, p, h + (q % 10) * interval '1 minute', CASE WHEN k % 2 = 0 THEN h + (q % 10) * interval '1 minute' ELSE h + interval '55 minutes' END
FROM (SELECT s, db, q, p, k, TIMESTAMP '2026-12-01 18:00' + ((k + s) % 6) * interval '1 hour' AS h FROM plans WHERE k IN (0, 3, 6, 9)) AS x", ct);

        /* the hours after the last served day */
        await ComposeStampLiveSupport.ExecAsync(connection, PlansCte + @"
INSERT INTO collect.query_store_clutter_plan_hourly (server_id, hour_utc, database_name, query_id, plan_id, first_seen, last_seen)
SELECT s, h, db, q, p, h + interval '10 minutes', h + (20 + p * 10) * interval '1 minute'
FROM (SELECT s, db, q, p, k, TIMESTAMP '2026-12-05 00:00' + ((k + q) % 6) * interval '1 hour' AS h FROM plans WHERE k IN (2, 4, 10)) AS x", ct);

        /* the served days: two days of one plan for some keys, so the minimum and the maximum are taken across rows */
        await ComposeStampLiveSupport.ExecAsync(connection, PlansCte + @"
INSERT INTO collect.query_store_clutter_plan_daily (server_id, day_utc, database_name, query_id, plan_id, first_seen, last_seen)
SELECT s, d, db, q, p, d + ((k * 3 + q) % 20) * interval '1 hour', d + ((k * 3 + q) % 20) * interval '1 hour' + ((k + p) % 3) * interval '1 hour'
FROM (SELECT s, db, q, p, k, DATE '2026-12-02' + ((k + s + o) % 3) AS d FROM plans CROSS JOIN generate_series(0, 1) AS o WHERE k IN (1, 4, 5, 8, 10) AND (o = 0 OR k IN (1, 5))) AS x", ct);

        /* sightings with no database name, in both rollups: no database carries them */
        await ComposeStampLiveSupport.ExecAsync(connection, @"
INSERT INTO collect.query_store_clutter_plan_hourly (server_id, hour_utc, database_name, query_id, plan_id, first_seen, last_seen)
SELECT 1, TIMESTAMP '2026-12-01 20:00', NULL, q, 1, TIMESTAMP '2026-12-01 20:05', TIMESTAMP '2026-12-01 20:30' FROM generate_series(1, 3) AS q;
INSERT INTO collect.query_store_clutter_plan_daily (server_id, day_utc, database_name, query_id, plan_id, first_seen, last_seen)
SELECT 1, DATE '2026-12-03', NULL, q, 1, TIMESTAMP '2026-12-03 04:00', TIMESTAMP '2026-12-03 09:00' FROM generate_series(1, 3) AS q", ct);
    }

    private static NpgsqlParameter Ts(DateTime value) => new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(value, DateTimeKind.Unspecified) };

    private static async Task<List<Churn>> RunAsync(NpgsqlConnection connection, string sql, string[]? databases, DateTime[] route, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = Servers });
        command.Parameters.Add(Ts(WindowStart));
        command.Parameters.Add(Ts(WindowEnd));
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = databases is null ? DBNull.Value : databases });
        foreach (var edge in route)
        {
            command.Parameters.Add(Ts(edge));
        }

        var rows = new List<Churn>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new Churn(
                reader.GetInt32(0), reader.IsDBNull(1) ? null : reader.GetString(1), reader.GetDateTime(2), reader.GetDateTime(3),
                reader.GetInt32(4), reader.GetInt32(5), reader.GetInt32(6), reader.GetInt32(7), reader.GetInt32(8), reader.GetInt32(9)));
        }

        return rows;
    }

    /// <summary>The oracle statement of a shipped statement: its own head up to <c>per_query</c>, then the join-back tail.</summary>
    private static string Oracle(string shipped)
    {
        var cut = shipped.IndexOf("per_query AS", StringComparison.Ordinal);
        Assert.True(cut > 0, "the shipped statement has a per_query CTE");
        return shipped[..cut] + OracleTail;
    }

    [Fact]
    public async Task EveryPlanChurnStatement_ReturnsTheRowsOfTheJoinBackForm_OnSeveralServersDatabasesAndPlans_ForEveryDatabaseChoice()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, null, ct);
        await SeedAsync(connection, ct);

        var statements = new (string Name, string Sql, DateTime[] Route)[]
        {
            ("raw", DarlingQueryStoreClutterReader.PlanChurnSql, []),
            ("closed days", DarlingQueryStoreClutterReader.PlanChurnClosedDaysSql, [DayStart, DayEnd]),
            ("closed hours", DarlingQueryStoreClutterReader.PlanChurnClosedHoursSql, [HourStart, DayStart, DayEnd, HourEnd]),
        };

        foreach (var (name, sql, route) in statements)
        {
            foreach (var databases in new string[]?[] { null, ["alpha"], ["beta", "gamma"] })
            {
                var label = $"{name}, databases {(databases is null ? "all" : string.Join("+", databases))}";
                var expected = await RunAsync(connection, Oracle(sql), databases, route, ct);
                var actual = await RunAsync(connection, sql, databases, route, ct);
                Assert.True(expected.Count > 0, label + ": the oracle returns rows");
                Assert.Equal(expected.Select(r => r.ToString()).ToArray(), actual.Select(r => r.ToString()).ToArray());
                Assert.DoesNotContain(actual, r => r.Database is null);

                if (databases is null)
                {
                    /* the seed is not degenerate: a database with plans seen once, plans that arrive after its first collection, and several plans per query */
                    Assert.Contains(actual, r => r.Once > 0);
                    Assert.Contains(actual, r => r.AfterFirst > 0);
                    Assert.Contains(actual, r => r.P95 > 1);
                    Assert.Contains(actual, r => r.Max > r.P95);
                    Assert.Equal(Servers.Length, actual.Select(r => r.ServerId).Distinct().Count());
                    Assert.Equal(3, actual.Select(r => r.Database).Distinct().Count());

                    /* the databases of every server have different first collections, so the window of a first collection has to be per database */
                    Assert.Equal(Servers.Length, actual.GroupBy(r => r.ServerId).Count(g => g.Select(r => r.First).Distinct().Count() > 1));
                }
            }
        }
    }
}
