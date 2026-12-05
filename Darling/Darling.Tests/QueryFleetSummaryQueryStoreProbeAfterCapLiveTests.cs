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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch databases through ScratchPostgres and never touches another test's rows. */

/// <summary>
/// #10415: the Query Store daily-mid statement (<see cref="DarlingMcpQueryFleetSummaryTools.BuildQueryStoreMidSql"/>) probes first_hour and
/// last_hour only for the rows it lists, after the server filter, the pair count, the order and the cap. A fixed reference copy that probes
/// every pair is kept here: its <c>probe</c> arm runs two LIMIT 1 reads for every (server, database) pair of the mid before any of those.
/// On one store and one window the two return the same rows in the same order (first_hour and last_hour to the microsecond) for a cap that
/// cuts the list, for the server filter NULL and set, and with and without the per-server raw arm. EXPLAIN (ANALYZE) shows the probe nodes
/// run once for each listed row where the old statement ran them once for each pair.
/// </summary>
public sealed class QueryFleetSummaryQueryStoreProbeAfterCapLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10415 Query Store fleet summary tests.";
    private const string Hash = "0xQS10415";
    private const string Other = "0xQSOTHER10415";
    private static readonly (int Id, string Name)[] Servers = [(-1041511, "q10415-one"), (-1041512, "q10415-two"), (-1041513, "q10415-three")];
    private const int Dbs = 24;
    private static long _intervalId = 10_415_000;

    private sealed record Row(string Server, string? Display, string? Database, long Executions, long CpuUs, long ElapsedUs, DateTime First, DateTime Last, long Pairs);

    /// <summary>The window ends at noon eight days back, so every whole day in it is older than the daily policy's four-day re-read span and the mid
    /// route may read it from the daily. <c>End</c> (12:00) and the start (13:00 seven days earlier) are both off midnight, so both edge days hold
    /// hours: six whole days from <c>DStart</c> to <c>DEnd</c>.</summary>
    private sealed record Timeline(DateTime End, int HoursBack)
    {
        public DateTime Start => End.AddHours(-HoursBack);
        public DateTime DStart => Start.Date.AddDays(1);
        public DateTime DEnd => End.Date;

        /// <summary>The hourly rollups are refreshed below this instant only, so the last two hours of the window are the raw tail
        /// (<c>rawFrom</c> equals it). Both stay above <see cref="DEnd"/>, so the mid route still holds.</summary>
        public DateTime RollupCeiling => End.AddHours(-2);
    }

    private static Timeline NewTimeline()
    {
        var end = DateTime.SpecifyKind(LiveClock.Now().Date.AddDays(-8).AddHours(12), DateTimeKind.Unspecified);
        return new Timeline(end, 167);
    }

    /// <summary>The Query Store raw arm (<c>placed</c> and <c>tail</c>) of the reference statement below (#10415).
    /// A FIXED COPY: a later edit to the product must not move this oracle.</summary>
    private static string OldTailCtes(bool byServerIndex)
    {
        var open = byServerIndex ? "servers AS sv CROSS JOIN LATERAL (" : "(";
        var serverBound = byServerIndex ? "server_id = sv.server_id AND " : "";
        return $"""
        placed AS
        (
            SELECT identified.server_id, identified.database_name, identified.interval_start_time_utc AS point_time,
                   identified.execution_count, identified.avg_duration_us, identified.avg_cpu_time_us
            FROM {open}
                SELECT server_id, database_name, interval_start_time_utc, execution_count, avg_duration_us, avg_cpu_time_us,
                       ROW_NUMBER() OVER
                       (
                           PARTITION BY server_id, database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
                           ORDER BY collection_time DESC, execution_count DESC
                       ) AS rn
                FROM query_store_stats
                WHERE {serverBound}query_hash = $1
                AND   interval_start_time_utc >= $2
                AND   interval_start_time_utc >= $4
                AND   interval_start_time_utc < $3
                AND   collection_time >= GREATEST($2, $4) - interval '1 hour'
                AND   collection_time <= $3 + interval '1 day'
                AND   interval_start_time_utc IS NOT NULL
            ) AS identified
            WHERE identified.rn = 1

            UNION ALL

            SELECT server_id, database_name, collection_time AS point_time, execution_count, avg_duration_us, avg_cpu_time_us
            FROM query_store_stats
            WHERE query_hash = $1
            AND   collection_time >= $2
            AND   collection_time >= $4
            AND   collection_time < $3
            AND   interval_start_time_utc IS NULL
        ),
        tail AS
        (
            SELECT server_id, database_name,
                   SUM(execution_count)::double precision AS executions,
                   SUM(execution_count * avg_cpu_time_us::double precision) AS cpu_us,
                   SUM(execution_count * avg_duration_us::double precision) AS elapsed_us,
                   MIN(date_trunc('hour', point_time)) AS first_hour, MAX(date_trunc('hour', point_time)) AS last_hour
            FROM placed
            GROUP BY server_id, database_name
        ),
        """;
    }

    /// <summary>The reference Query Store daily-mid statement that probes every pair (#10415): its <c>probe</c> arm runs the two
    /// LIMIT 1 reads for every pair of the mid, before the server filter $6 and the cap $5. A FIXED COPY, built from the product's own relation names.</summary>
    private static string OldMidSql(bool byServerIndex)
    {
        var hourlyRelation = $"{TimescaleSupport.QueryStoreStatsCorrectedHourlyView} AS f";
        var dailyRelation = $"{TimescaleSupport.QueryStoreStatsCorrectedDailyView} AS d";
        return $"""
        WITH edge_start AS
        (
            SELECT f.server_id, f.database_name,
                   SUM(f.execution_count_sum)::double precision AS executions, SUM(f.cpu_us_weighted_sum) AS cpu_us, SUM(f.duration_us_weighted_sum) AS elapsed_us,
                   MIN(f.bucket) AS first_hour, MAX(f.bucket) AS last_hour
            FROM {hourlyRelation}
            WHERE f.query_hash = $1
            AND   f.bucket >= $2
            AND   f.bucket < $7
            GROUP BY f.server_id, f.database_name
        ),
        edge_end AS
        (
            SELECT f.server_id, f.database_name,
                   SUM(f.execution_count_sum)::double precision AS executions, SUM(f.cpu_us_weighted_sum) AS cpu_us, SUM(f.duration_us_weighted_sum) AS elapsed_us,
                   MIN(f.bucket) AS first_hour, MAX(f.bucket) AS last_hour
            FROM {hourlyRelation}
            WHERE f.query_hash = $1
            AND   f.bucket >= $8
            AND   f.bucket < $3
            AND   f.bucket < $4
            GROUP BY f.server_id, f.database_name
        ),
        mid AS
        (
            SELECT d.server_id, d.database_name,
                   SUM(d.execution_count_sum)::double precision AS executions, SUM(d.cpu_us_weighted_sum) AS cpu_us, SUM(d.duration_us_weighted_sum) AS elapsed_us,
                   MIN(d.bucket) AS first_day, MAX(d.bucket) AS last_day
            FROM {dailyRelation}
            WHERE d.query_hash = $1
            AND   d.bucket >= $7
            AND   d.bucket < $8
            GROUP BY d.server_id, d.database_name
        ),
        mid_edges AS
        (
            SELECT m.server_id, m.database_name, m.executions, m.cpu_us, m.elapsed_us, m.first_day, m.last_day,
                   EXISTS (SELECT 1 FROM edge_start AS es WHERE es.server_id = m.server_id AND es.database_name IS NOT DISTINCT FROM m.database_name) AS in_start,
                   EXISTS (SELECT 1 FROM edge_end AS ee WHERE ee.server_id = m.server_id AND ee.database_name IS NOT DISTINCT FROM m.database_name) AS in_end
            FROM mid AS m
        ),
        probe AS
        (
            SELECT m.server_id, m.database_name, m.executions, m.cpu_us, m.elapsed_us, fh.bucket AS first_hour, lh.bucket AS last_hour
            FROM mid_edges AS m
            LEFT JOIN LATERAL
            (
                SELECT f.bucket FROM {hourlyRelation}
                WHERE NOT m.in_start
                AND   f.query_hash = $1 AND f.server_id = m.server_id AND f.database_name IS NOT DISTINCT FROM m.database_name
                AND   f.bucket >= m.first_day AND f.bucket < m.first_day + interval '1 day'
                ORDER BY f.bucket LIMIT 1
            ) AS fh ON true
            LEFT JOIN LATERAL
            (
                SELECT f.bucket FROM {hourlyRelation}
                WHERE NOT m.in_end
                AND   f.query_hash = $1 AND f.server_id = m.server_id AND f.database_name IS NOT DISTINCT FROM m.database_name
                AND   f.bucket >= m.last_day AND f.bucket < m.last_day + interval '1 day'
                ORDER BY f.bucket DESC LIMIT 1
            ) AS lh ON true
        ),
        {OldTailCtes(byServerIndex)}
        pairs AS
        (
            SELECT server_id, database_name,
                   COALESCE(SUM(executions), 0)::bigint AS executions, COALESCE(SUM(cpu_us), 0)::bigint AS cpu_us,
                   COALESCE(SUM(elapsed_us), 0)::bigint AS elapsed_us, MIN(first_hour) AS first_hour, MAX(last_hour) AS last_hour
            FROM (SELECT * FROM edge_start UNION ALL SELECT * FROM probe UNION ALL SELECT * FROM edge_end UNION ALL SELECT * FROM tail) AS u
            GROUP BY server_id, database_name
        )
        SELECT s.server_name, s.display_name, p.database_name, p.executions, p.cpu_us, p.elapsed_us, p.first_hour, p.last_hour,
               COUNT(*) OVER () AS pairs
        FROM pairs AS p
        JOIN servers AS s ON s.server_id = p.server_id
        WHERE ($6::integer[] IS NULL OR p.server_id = ANY($6))
        ORDER BY p.cpu_us DESC, s.server_name, p.database_name
        LIMIT $5
        """;
    }

    private sealed record Store(ScratchPostgres Scratch, NpgsqlConnection Connection);

    private static async Task<Store> CreateStoreAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        try
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
            Assert.SkipWhen(!timescaleEnabled, "The live #10415 tests need TimescaleDB.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
            await Exec(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
            foreach (var (id, name) in Servers)
            {
                await DarlingMcpTestData.RegisterServerAsync(connection, id, name, ct);
            }

            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            await Exec(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
            return new Store(scratch, connection);
        }
        catch
        {
            await connection.DisposeAsync();
            await scratch.DisposeAsync();
            throw;
        }
    }

    private static async Task Exec(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task Refresh(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
        refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(to, DateTimeKind.Unspecified));
        await refresh.ExecuteNonQueryAsync(ct);
    }

    /// <summary>One Query Store snapshot of one interval. Whole-number averages, so a weighted sum is exact in double precision and the two
    /// statements, which add the same rows in different orders, agree to the unit.</summary>
    private static Task Snapshot(NpgsqlConnection c, CancellationToken ct, int serverIndex, string? db, DateTime intervalStart, long executions, long avgCpuUs, long avgDurationUs, string hash = Hash)
    {
        var interval = Interlocked.Increment(ref _intervalId);
        return DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_store_stats
                  (collection_id, collection_time, server_id, server_name, database_name, module_name, query_hash,
                   query_id, plan_id, execution_type_desc, replica_role,
                   runtime_stats_interval_id, interval_start_time_utc, first_execution_time,
                   execution_count, avg_duration_us, avg_cpu_time_us, max_duration_us, max_cpu_time_us, interval_end_time_utc)
              VALUES ($1, $2, $3, $4, $5, 'dbo.Proc', $6, $7, $7, 'Regular', 'PRIMARY', $7, $8, $8, $9, $10, $11, 900, 400, $8 + interval '1 hour')",
            CollectionIdGenerator.Next(), intervalStart.AddMinutes(10), Servers[serverIndex].Id, Servers[serverIndex].Name, (object?)db ?? DBNull.Value, hash, interval, intervalStart,
            executions, avgDurationUs, avgCpuUs);
    }

    /// <summary>A store where the cap binds and the probes decide first_hour and last_hour. One pair (one, Alpha) runs every hour of the window.
    /// Every other server has <see cref="Dbs"/> pairs that live only in the mid, on one or two days, in groups that tie on CPU across databases and
    /// servers (a NULL database name among them), so the cut falls inside a tie. Four pairs reach an edge: first edge day only, first edge day and
    /// the mid, the mid and the last edge day, and one whose first and last mid day are the same day. Two more pairs have no mid day: one only in the
    /// last edge day, one only in the raw tail. Rows of another hash sit beside them.</summary>
    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct, Timeline t)
    {
        var from = t.Start.Date;
        for (var at = from; at < t.End; at = at.AddHours(1))
        {
            var h = (long)(at - from).TotalHours;
            await Snapshot(c, ct, 0, "Alpha", at, 1 + h % 5, 100 + h % 7, 200 + h % 11);
            await Snapshot(c, ct, 0, "Alpha", at, 9, 50, 60, Other);
        }

        for (var s = 0; s < Servers.Length; s++)
        {
            for (var g = 1; g <= Dbs; g++)
            {
                var db = s == 2 && g == 1 ? null : $"M{g:00}";
                var cpu = 1_000 + g % 6 * 100;
                await Snapshot(c, ct, s, db, t.DStart.AddDays(g % 5).AddHours(g * 5 % 24), 10, cpu, cpu + 50);
                if (g % 2 == 0)
                {
                    await Snapshot(c, ct, s, db, t.DStart.AddDays((g + 2) % 5).AddHours((g * 7 + 3) % 24), 10, cpu, cpu + 50);
                }
            }
        }

        await Snapshot(c, ct, 0, "EdgeFirst", from.AddHours(14), 8, 4_000, 4_100);
        await Snapshot(c, ct, 0, "EdgeFirst", from.AddHours(20), 8, 4_000, 4_100);
        await Snapshot(c, ct, 1, "EdgeFirstMid", from.AddHours(15), 8, 3_000, 3_100);
        await Snapshot(c, ct, 1, "EdgeFirstMid", t.DStart.AddDays(2).AddHours(4), 8, 3_000, 3_100);
        await Snapshot(c, ct, 1, "MidEdgeLast", t.DStart.AddDays(1).AddHours(6), 8, 2_000, 2_100);
        await Snapshot(c, ct, 1, "MidEdgeLast", t.DEnd.AddHours(3), 8, 2_000, 2_100);
        await Snapshot(c, ct, 2, "OneMidDay", t.DEnd.AddDays(-1).AddHours(2), 8, 1_500, 1_600);
        await Snapshot(c, ct, 2, "OneMidDay", t.DEnd.AddDays(-1).AddHours(22), 8, 1_500, 1_600);

        /* Pairs with no mid day and no first-edge row: the probes' first_day and last_day gates are NULL for them, so first_hour and last_hour must
           come from their own edge_end rows and their own raw tail rows. Both sit below the lowest CPU of the five rows the cap test lists. */
        await Snapshot(c, ct, 1, "EdgeEndOnly", t.DEnd.AddHours(2), 8, 1_200, 1_300);
        await Snapshot(c, ct, 1, "EdgeEndOnly", t.DEnd.AddHours(5), 8, 1_200, 1_300);
        await Snapshot(c, ct, 2, "TailOnly", t.RollupCeiling, 8, 1_100, 1_200);
        await Snapshot(c, ct, 2, "TailOnly", t.RollupCeiling.AddHours(1), 8, 1_100, 1_200);
    }

    private static async Task RefreshAllAsync(NpgsqlConnection c, CancellationToken ct, Timeline t)
    {
        await Refresh(c, TimescaleSupport.QueryStoreStatsIntervalHourlyView, t.Start.Date.AddDays(-1), t.RollupCeiling, ct);
        await Refresh(c, TimescaleSupport.QueryStoreStatsCorrectedHourlyView, t.Start.Date.AddDays(-1), t.RollupCeiling, ct);
        await Refresh(c, TimescaleSupport.QueryStoreStatsCorrectedDailyView, t.Start.Date, t.DEnd, ct);
    }

    private static async Task<(DarlingMcpQueryFleetSummaryTools.DailyMidPlan Plan, DateTime RawFrom)> PlanAsync(NpgsqlDataSource pg, Timeline t, CancellationToken ct)
    {
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        var route = await QueryStoreTrendRouting.ResolveAsync(coverage, pg, ct);
        Assert.True(route.UseRollup);
        var plan = DarlingMcpQueryFleetSummaryTools.PlanQueryStoreDailyMid(coverage, t.Start, t.End, route.RawStartUtc, LiveClock.Now());
        Assert.NotNull(plan);
        Assert.True(await DarlingMcpQueryFleetSummaryTools.DailyHasNoHoleAsync(pg, plan!, ct));
        Assert.Equal(t.DStart, plan!.DStart);
        Assert.Equal(t.DEnd, plan.DEnd);
        return (plan, route.RawStartUtc);
    }

    private static List<object?> Parameters(Timeline t, DateTime rawFrom, DarlingMcpQueryFleetSummaryTools.DailyMidPlan plan, int limit, int[]? servers)
        =>
        [
            Hash,
            DateTime.SpecifyKind(t.Start, DateTimeKind.Unspecified), DateTime.SpecifyKind(t.End, DateTimeKind.Unspecified), DateTime.SpecifyKind(rawFrom, DateTimeKind.Unspecified),
            limit, servers,
            DateTime.SpecifyKind(plan.DStart, DateTimeKind.Unspecified), DateTime.SpecifyKind(plan.DEnd, DateTimeKind.Unspecified),
        ];

    private static void AddParameters(NpgsqlCommand command, Timeline t, DateTime rawFrom, DarlingMcpQueryFleetSummaryTools.DailyMidPlan plan, int limit, int[]? servers)
    {
        command.Parameters.AddWithValue(NpgsqlDbType.Text, Hash);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(t.Start, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(t.End, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(rawFrom, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Integer, limit);
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Integer, (object?)servers ?? DBNull.Value);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(plan.DStart, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(plan.DEnd, DateTimeKind.Unspecified));
    }

    private static async Task<List<Row>> RunAsync(NpgsqlDataSource pg, string sql, Timeline t, DateTime rawFrom, DarlingMcpQueryFleetSummaryTools.DailyMidPlan plan, int limit, int[]? servers, CancellationToken ct)
    {
        await using var command = pg.CreateCommand(sql);
        AddParameters(command, t, rawFrom, plan, limit, servers);
        var rows = new List<Row>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new Row(reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.GetInt64(3), reader.GetInt64(4), reader.GetInt64(5), reader.GetDateTime(6), reader.GetDateTime(7), reader.GetInt64(8)));
        }

        return rows;
    }

    /// <summary>The Limit nodes of the plan that ran more than once: the two probe reads, run once for each row that reaches them. The row cap
    /// and the pair count run once.</summary>
    private static List<double> ProbeLoops(JsonElement node)
    {
        var loops = new List<double>();
        if (node.GetProperty("Node Type").GetString() == "Limit" && node.GetProperty("Actual Loops").GetDouble() > 1)
        {
            loops.Add(node.GetProperty("Actual Loops").GetDouble());
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                loops.AddRange(ProbeLoops(child));
            }
        }

        return loops;
    }

    private static async Task<List<double>> ProbeLoopsAsync(NpgsqlDataSource pg, string sql, Timeline t, DateTime rawFrom, DarlingMcpQueryFleetSummaryTools.DailyMidPlan plan, int limit, CancellationToken ct)
    {
        await using var command = pg.CreateCommand("EXPLAIN (ANALYZE, FORMAT JSON) " + sql);
        AddParameters(command, t, rawFrom, plan, limit, null);
        var json = (string)(await command.ExecuteScalarAsync(ct))!;
        using var doc = JsonDocument.Parse(json);
        return ProbeLoops(doc.RootElement[0].GetProperty("Plan"));
    }

    [Fact]
    public async Task ProbesAfterTheCap_AnswerWhatProbingEveryMidPairAnswers_ForEveryFilterAndCap()
    {
        var ct = TestContext.Current.CancellationToken;
        var t = NewTimeline();
        var store = await CreateStoreAsync(ct);
        await using var scratch = store.Scratch;
        await using var connection = store.Connection;
        var bodySucceeded = false;
        try
        {
            await SeedAsync(connection, ct, t);
            await RefreshAllAsync(connection, ct, t);
            await using var pg = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (plan, rawFrom) = await PlanAsync(pg, t, ct);

            var cases = new (int Limit, int[]? Servers)[]
            {
                (200, null), (5, null), (20, null), (37, null), (1, null), (7, new[] { Servers[0].Id, Servers[2].Id }), (3, new[] { Servers[1].Id }),
                (200, new[] { Servers[2].Id }), (200, new[] { -999 }),
            };
            foreach (var byServerIndex in new[] { false, true })
            {
                var oldSql = OldMidSql(byServerIndex);
                var newSql = DarlingMcpQueryFleetSummaryTools.BuildQueryStoreMidSql(byServerIndex);
                foreach (var (limit, servers) in cases)
                {
                    var label = $"byServerIndex {byServerIndex}, limit {limit}, servers {(servers is null ? "NULL" : string.Join(",", servers))}";
                    var rowCount = await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, newSql, Parameters(t, rawFrom, plan, limit, servers), null, ct);
                    Assert.True(servers is [-999] ? rowCount == 0 : rowCount > 0, $"{label}: the oracle returned {rowCount} rows");
                }
            }

            /* The seed reaches what the probes are for: the answer the oracle and the new statement share holds hours that only a probe can supply. */
            var all = await RunAsync(pg, DarlingMcpQueryFleetSummaryTools.BuildQueryStoreMidSql(), t, rawFrom, plan, 200, null, ct);
            Assert.Equal(Dbs * 3 + 4 + 1 + 2, all.Count);
            Assert.Equal(t.RollupCeiling, rawFrom);
            Row Pair(int server, string? db) => all.Single(r => r.Server == Servers[server].Name && r.Database == db);
            Assert.Equal(t.DStart.AddDays(1).AddHours(5), Pair(0, "M01").First);
            Assert.Equal(t.DStart.AddDays(1).AddHours(5), Pair(0, "M01").Last);
            Assert.Equal(t.DStart.AddDays(1).AddHours(5), Pair(2, null).First);
            Assert.Equal(t.Start.Date.AddHours(14), Pair(0, "EdgeFirst").First);
            Assert.Equal(t.Start.Date.AddHours(15), Pair(1, "EdgeFirstMid").First);
            Assert.Equal(t.DStart.AddDays(2).AddHours(4), Pair(1, "EdgeFirstMid").Last);
            Assert.Equal(t.DStart.AddDays(1).AddHours(6), Pair(1, "MidEdgeLast").First);
            Assert.Equal(t.DEnd.AddHours(3), Pair(1, "MidEdgeLast").Last);
            Assert.Equal(t.DEnd.AddDays(-1).AddHours(2), Pair(2, "OneMidDay").First);
            Assert.Equal(t.DEnd.AddDays(-1).AddHours(22), Pair(2, "OneMidDay").Last);
            Assert.Equal(t.DEnd.AddHours(2), Pair(1, "EdgeEndOnly").First);
            Assert.Equal(t.DEnd.AddHours(5), Pair(1, "EdgeEndOnly").Last);
            Assert.Equal(t.RollupCeiling, Pair(2, "TailOnly").First);
            Assert.Equal(t.RollupCeiling.AddHours(1), Pair(2, "TailOnly").Last);
            Assert.Equal(t.Start, Pair(0, "Alpha").First);
            Assert.Equal(t.End.AddHours(-1), Pair(0, "Alpha").Last);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>Red on the old statement, whose probes run for every pair of the mid (more than the cap), green on the new, whose probes run for the
    /// listed rows only, with and without the per-server raw arm.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ProbesRunOncePerListedRow_NotOncePerPair(bool byServerIndex)
    {
        var ct = TestContext.Current.CancellationToken;
        var t = NewTimeline();
        var store = await CreateStoreAsync(ct);
        await using var scratch = store.Scratch;
        await using var connection = store.Connection;
        var bodySucceeded = false;
        try
        {
            await SeedAsync(connection, ct, t);
            await RefreshAllAsync(connection, ct, t);
            await using var pg = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (plan, rawFrom) = await PlanAsync(pg, t, ct);

            const int cap = 5;
            var newSql = DarlingMcpQueryFleetSummaryTools.BuildQueryStoreMidSql(byServerIndex);
            var listed = await RunAsync(pg, newSql, t, rawFrom, plan, cap, null, ct);
            Assert.Equal(cap, listed.Count);
            Assert.True(listed[0].Pairs > cap, "the cap must cut the pair list");

            var oldLoops = await ProbeLoopsAsync(pg, OldMidSql(byServerIndex), t, rawFrom, plan, cap, ct);
            Assert.NotEmpty(oldLoops);
            Assert.All(oldLoops, loops => Assert.True(loops > cap, $"the old statement probes every mid pair, more than the cap {cap}: {loops} loops"));

            var newLoops = await ProbeLoopsAsync(pg, newSql, t, rawFrom, plan, cap, ct);
            Assert.NotEmpty(newLoops);
            Assert.All(newLoops, loops => Assert.Equal(cap, loops));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }
}
