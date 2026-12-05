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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch databases through ScratchPostgres and never touches another test's rows. */

/// <summary>
/// #10415: the plan cache daily-mid statement (<see cref="DarlingMcpQueryFleetSummaryTools.BuildMidSql"/>) reads the first and last hour of a
/// mid-only pair with one grouped read of the hourly rollup per server and needed day, where it ran two ordered LIMIT 1 probes per listed row.
/// The statement as it stood before that change is kept here as a fixed copy and is the oracle: on one store and
/// one window the two return the same rows in the same order, first_hour and last_hour to the microsecond. The seed holds every kind of pair
/// the day reads meet: mid-only pairs on several servers (one with a NULL database name), a pair in the first edge day and the mid, a pair
/// in the mid and the last edge day, a pair in the mid and the raw tail, a pair in every part (no read), and two databases of one server that
/// share a first day. The cases cross the server filter $6 and a cap $5 under the pair count.
/// </summary>
public sealed class QueryFleetSummaryDayProbeLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10415 fleet summary tests.";
    private const string Hash = "0xQ10415";
    private const string Other = "0xOTHER10415";
    private static readonly (int Id, string Name)[] Servers = [(-1041501, "a10415-one"), (-1041502, "a10415-two"), (-1041503, "a10415-three"), (-1041504, "a10415-four")];

    /// <summary>The daily-mid statement as it stood before #10415: two LIMIT 1 probes per listed row in the final SELECT. A FIXED COPY: a
    /// later edit to <see cref="DarlingMcpQueryFleetSummaryTools.BuildMidSql"/> must not move this oracle.</summary>
    internal static string OldMidSql(string hourlyRelation, string dailyRelation) => $"""
        WITH edge_start AS
        (
            SELECT f.server_id, f.database_name,
                   SUM(f.execution_count_sum) AS executions, SUM(f.worker_time_sum) AS cpu_us, SUM(f.elapsed_time_sum) AS elapsed_us,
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
                   SUM(f.execution_count_sum) AS executions, SUM(f.worker_time_sum) AS cpu_us, SUM(f.elapsed_time_sum) AS elapsed_us,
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
                   SUM(d.execution_count_sum) AS executions, SUM(d.worker_time_sum) AS cpu_us, SUM(d.elapsed_time_sum) AS elapsed_us,
                   MIN(d.bucket) AS first_day, MAX(d.bucket) AS last_day
            FROM {dailyRelation}
            WHERE d.query_hash = $1
            AND   d.bucket >= $7
            AND   d.bucket < $8
            GROUP BY d.server_id, d.database_name
        ),
        tail AS
        (
            SELECT q.server_id, q.database_name,
                   SUM(q.delta_execution_count) AS executions, SUM(q.delta_worker_time) AS cpu_us, SUM(q.delta_elapsed_time) AS elapsed_us,
                   MIN(date_trunc('hour', q.collection_time)) AS first_hour, MAX(date_trunc('hour', q.collection_time)) AS last_hour
            FROM query_stats AS q
            WHERE q.query_hash = $1
            AND   q.collection_time >= $4
            AND   q.collection_time <= $3
            AND   q.collection_time > $2
            GROUP BY q.server_id, q.database_name
        ),
        pairs AS
        (
            SELECT server_id, database_name,
                   COALESCE(SUM(executions), 0)::bigint AS executions, COALESCE(SUM(cpu_us), 0)::bigint AS cpu_us,
                   COALESCE(SUM(elapsed_us), 0)::bigint AS elapsed_us, MIN(first_hour) AS first_hour, MAX(last_hour) AS last_hour,
                   MIN(first_day) AS first_day, MAX(last_day) AS last_day, bool_or(part = 's') AS in_start, bool_or(part = 'e') AS in_end
            FROM
            (
                SELECT 's' AS part, server_id, database_name, executions, cpu_us, elapsed_us, first_hour, last_hour, NULL::timestamp AS first_day, NULL::timestamp AS last_day FROM edge_start
                UNION ALL SELECT 'm', server_id, database_name, executions, cpu_us, elapsed_us, NULL::timestamp, NULL::timestamp, first_day, last_day FROM mid
                UNION ALL SELECT 'e', server_id, database_name, executions, cpu_us, elapsed_us, first_hour, last_hour, NULL::timestamp, NULL::timestamp FROM edge_end
                UNION ALL SELECT 't', server_id, database_name, executions, cpu_us, elapsed_us, first_hour, last_hour, NULL::timestamp, NULL::timestamp FROM tail
            ) AS u
            GROUP BY server_id, database_name
        ),
        listed AS
        (
            SELECT s.server_name, s.display_name, p.server_id, p.database_name, p.executions, p.cpu_us, p.elapsed_us, p.first_hour, p.last_hour,
                   p.first_day, p.last_day, p.in_start, p.in_end, COUNT(*) OVER () AS pairs
            FROM pairs AS p
            JOIN servers AS s ON s.server_id = p.server_id
            WHERE ($6::integer[] IS NULL OR p.server_id = ANY($6))
            ORDER BY p.cpu_us DESC, s.server_name, p.database_name
            LIMIT $5
        )
        SELECT l.server_name, l.display_name, l.database_name, l.executions, l.cpu_us, l.elapsed_us,
               LEAST(l.first_hour, fh.bucket) AS first_hour, GREATEST(l.last_hour, lh.bucket) AS last_hour, l.pairs
        FROM listed AS l
        LEFT JOIN LATERAL
        (
            SELECT f.bucket FROM {hourlyRelation}
            WHERE l.first_day IS NOT NULL AND NOT l.in_start
            AND   f.query_hash = $1 AND f.server_id = l.server_id AND f.database_name IS NOT DISTINCT FROM l.database_name
            AND   f.bucket >= l.first_day AND f.bucket < l.first_day + interval '1 day'
            AND   f.bucket >= $7 AND f.bucket < $8
            ORDER BY f.bucket LIMIT 1
        ) AS fh ON true
        LEFT JOIN LATERAL
        (
            SELECT f.bucket FROM {hourlyRelation}
            WHERE l.last_day IS NOT NULL AND NOT l.in_end
            AND   f.query_hash = $1 AND f.server_id = l.server_id AND f.database_name IS NOT DISTINCT FROM l.database_name
            AND   f.bucket >= l.last_day AND f.bucket < l.last_day + interval '1 day'
            AND   f.bucket >= $7 AND f.bucket < $8
            ORDER BY f.bucket DESC LIMIT 1
        ) AS lh ON true
        ORDER BY l.cpu_us DESC, l.server_name, l.database_name
        """;

    private sealed record Row(string Server, string? Display, string? Database, long Executions, long CpuUs, long ElapsedUs, DateTime First, DateTime Last, long Pairs);

    /// <summary>The window: <c>End</c> a whole hour off midnight, <c>Start</c> fourteen days before it and off midnight, <c>DStart</c> the first
    /// midnight after the start, <c>MidEnd</c> the last day the mid reads (the daily policy's re-read window keeps the newest days on the
    /// hourly edge), and <c>TailFrom</c> the hourly ceiling, two hours before the end, so the last two hours come from the raw rows.</summary>
    private sealed record Timeline(DateTime End, int HoursBack, DateTime Now)
    {
        public DateTime Start => End.AddHours(-HoursBack);
        public DateTime DStart => Start == Start.Date ? Start : Start.Date.AddDays(1);
        public DateTime DEnd => End.Date;
        public DateTime MidEnd => new[] { DEnd, (Now - TimescaleSupport.DailyRefreshStartSpan).Date }.Min();
        public DateTime TailFrom => End.AddHours(-2);
    }

    private sealed record Store(NpgsqlDataSource Pg, Timeline T, DateTime RawFrom, DarlingMcpQueryFleetSummaryTools.DailyMidPlan Plan, string HourlyRelation);

    private static Timeline NewTimeline()
    {
        var now = LiveClock.Now();
        var end = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);
        while (end.Hour < 3)
        {
            end = end.AddHours(-1);
        }

        var hoursBack = 336;
        while (end.AddHours(-hoursBack).Hour == 0)
        {
            hoursBack++;
        }

        return new Timeline(end, hoursBack, now);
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

    private static async Task Insert(NpgsqlConnection connection, CancellationToken ct, int serverIndex, string? db, DateTime at, long executions, long cpuUs, long elapsedUs, string hash = Hash)
    {
        await using var command = new NpgsqlCommand(
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
                  delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, total_logical_reads, sample_interval_seconds)
              VALUES ($1, $2, $3, $4, $5, $6, '0xH10415', $7, $8, $9, 100, 1000, 3600)", connection);
        command.Parameters.AddWithValue(NpgsqlDbType.Bigint, CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(at, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Integer, Servers[serverIndex].Id);
        command.Parameters.AddWithValue(NpgsqlDbType.Text, Servers[serverIndex].Name);
        command.Parameters.AddWithValue(NpgsqlDbType.Text, (object?)db ?? DBNull.Value);
        command.Parameters.AddWithValue(NpgsqlDbType.Text, hash);
        command.Parameters.AddWithValue(NpgsqlDbType.Bigint, executions);
        command.Parameters.AddWithValue(NpgsqlDbType.Bigint, cpuUs);
        command.Parameters.AddWithValue(NpgsqlDbType.Bigint, elapsedUs);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct, Timeline t)
    {
        for (var at = t.Start.Date; at < t.End; at = at.AddHours(1))
        {
            var h = (long)(at - t.Start.Date).TotalHours;

            /* (one, Alpha): every hour of the window, the hourly ceiling and the raw tail included, and another hash beside it. */
            await Insert(c, ct, 0, "Alpha", at.AddMinutes(10), 1 + h % 5, 1_000 + h * 37, 2_000 + h * 91);
            await Insert(c, ct, 0, "Alpha", at.AddMinutes(30), 3, 100, 200, Other);

            /* (one, NULL): the first edge day only, then one mid hour below. */
            if (at < t.DStart)
            {
                await Insert(c, ct, 0, null, at.AddMinutes(15), 2, 700 + h, 800 + h);
            }

            /* (three, Phi): the hours at or after the last mid day, into the last edge day, below the ceiling. */
            if (at >= t.MidEnd && at < t.TailFrom)
            {
                await Insert(c, ct, 2, "Phi", at.AddMinutes(20), 4, 900 + h, 950 + h);
            }
        }

        var first = t.DStart;
        var last = t.MidEnd.AddDays(-1);
        await Insert(c, ct, 0, null, first.AddDays(2).AddHours(9).AddMinutes(30), 5, 4_400, 4_500);

        /* (two, NULL): mid-only, two mid days. */
        await Insert(c, ct, 1, null, first.AddDays(1).AddHours(5).AddMinutes(12), 11, 12_345, 23_456);
        await Insert(c, ct, 1, null, first.AddDays(3).AddHours(17).AddMinutes(48), 13, 54_321, 65_432);

        /* (three, Delta): only in the first daily day. (two, Delta): only in the last. */
        await Insert(c, ct, 2, "Delta", first.AddHours(3).AddMinutes(15), 6, 6_100, 6_200);
        await Insert(c, ct, 2, "Delta", first.AddHours(20).AddMinutes(40), 7, 7_100, 7_200);
        await Insert(c, ct, 1, "Delta", last.AddHours(2).AddMinutes(5), 8, 8_100, 8_200);
        await Insert(c, ct, 1, "Delta", last.AddHours(22).AddMinutes(55), 9, 9_100, 9_200);

        /* (one, Kappa) and (four, Kappa): one database name on two servers, mid-only, on different days. */
        await Insert(c, ct, 0, "Kappa", first.AddDays(1).AddHours(4).AddMinutes(1), 3, 3_100, 3_200);
        await Insert(c, ct, 0, "Kappa", first.AddDays(1).AddHours(6).AddMinutes(1), 3, 3_300, 3_400);
        await Insert(c, ct, 3, "Kappa", first.AddDays(2).AddHours(11).AddMinutes(2), 4, 4_100, 4_200);
        await Insert(c, ct, 3, "Kappa", last.AddDays(-1).AddHours(13).AddMinutes(2), 4, 4_300, 4_400);

        /* (three, Phi): one mid hour before its edge hours. (four, Theta): a mid hour and a raw tail row, never in the last edge day. */
        await Insert(c, ct, 2, "Phi", first.AddDays(1).AddHours(8).AddMinutes(8), 2, 2_200, 2_300);
        await Insert(c, ct, 3, "Theta", first.AddDays(1).AddHours(7).AddMinutes(20), 5, 5_100, 5_200);
        await Insert(c, ct, 3, "Theta", t.TailFrom.AddMinutes(70), 5, 5_300, 5_400);

        /* (one, Sigma) and (one, Tau): two databases of one server, mid-only, that share the first day (first + 2) and differ on the last day,
           so one read of (one, first + 2) answers both first hours and a read that ignored the day would answer them from the wrong day. */
        await Insert(c, ct, 0, "Sigma", first.AddDays(2).AddHours(3).AddMinutes(20), 2, 2_500, 2_600);
        await Insert(c, ct, 0, "Sigma", first.AddDays(2).AddHours(22).AddMinutes(10), 2, 2_700, 2_800);
        await Insert(c, ct, 0, "Sigma", first.AddDays(4).AddHours(7).AddMinutes(5), 2, 2_900, 3_000);
        await Insert(c, ct, 0, "Sigma", first.AddDays(4).AddHours(21).AddMinutes(35), 2, 3_500, 3_600);
        await Insert(c, ct, 0, "Tau", first.AddDays(2).AddHours(5).AddMinutes(30), 1, 1_500, 1_600);
        await Insert(c, ct, 0, "Tau", first.AddDays(2).AddHours(15).AddMinutes(50), 1, 1_700, 1_800);
        await Insert(c, ct, 0, "Tau", first.AddDays(3).AddHours(2).AddMinutes(15), 1, 1_900, 2_000);
        await Insert(c, ct, 0, "Tau", first.AddDays(3).AddHours(18).AddMinutes(45), 1, 2_100, 2_200);
    }

    private static async Task<List<Row>> RunAsync(Store s, string sql, int limit, int[]? servers, CancellationToken ct)
    {
        await using var command = s.Pg.CreateCommand(sql);
        command.Parameters.AddWithValue(NpgsqlDbType.Text, Hash);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(s.T.Start, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(s.T.End, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(s.RawFrom, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Integer, limit);
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Integer, (object?)servers ?? DBNull.Value);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(s.Plan.DStart, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(s.Plan.DEnd, DateTimeKind.Unspecified));
        var rows = new List<Row>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new Row(reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.GetInt64(3), reader.GetInt64(4), reader.GetInt64(5), reader.GetDateTime(6), reader.GetDateTime(7), reader.GetInt64(8)));
        }

        return rows;
    }

    private static async Task WithStoreAsync(Func<Store, Task> body)
    {
        var ct = TestContext.Current.CancellationToken;
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);
        var t = NewTimeline();
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using (var c = new NpgsqlConnection(scratch.ConnectionString))
            {
                await c.OpenAsync(ct);
                await PgMigrations.MigrateAsync(c, ct);
                Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "The live #10415 tests need TimescaleDB.");
                await TimescaleSupport.ConvertToHypertablesAsync(c, null, ct);
                Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(c, null, ct));
                await Exec(c, "SELECT _timescaledb_functions.stop_background_workers()", ct);
                foreach (var (id, name) in Servers)
                {
                    await DarlingMcpTestData.RegisterServerAsync(c, id, name, ct);
                }

                await TimescaleSupport.EnsureContinuousAggregatesAsync(c, null, ct);
                await SeedAsync(c, ct, t);
                await Refresh(c, TimescaleSupport.QueryStatsIntervalHourlyView, t.Start.Date.AddDays(-1), t.TailFrom, ct);
                await Refresh(c, TimescaleSupport.QueryStatsIntervalDailyView, t.Start.Date, t.DEnd, ct);
            }

            await using var pg = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
            var hourlyRelation = coverage.StitchedRelationSql(TimescaleSupport.QueryStatsHourlyView, "f", t.Start, RollupCoverage.StitchTier.Hourly);
            var ceiling = coverage.HourlyEndCeiling(TimescaleSupport.QueryStatsHourlyView, t.Start);
            Assert.NotNull(ceiling);
            var rawFrom = ceiling!.Value > t.Start ? ceiling.Value : t.Start;
            var plan = DarlingMcpQueryFleetSummaryTools.PlanDailyMid(coverage, hourlyRelation, t.Start, t.End, ceiling, LiveClock.Now());
            Assert.NotNull(plan);
            Assert.True(await DarlingMcpQueryFleetSummaryTools.DailyHasNoHoleAsync(pg, plan!, ct));
            Assert.Equal(t.DStart, plan!.DStart);
            Assert.Equal(t.MidEnd, plan.DEnd);
            Assert.True((t.MidEnd - t.DStart).TotalDays >= 6, "The mid must hold the days the seed writes into.");

            await body(new Store(pg, t, rawFrom, plan, hourlyRelation));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task OneReadPerServerAndDay_AnswersWhatTwoProbesPerListedRowAnswer_ForEveryFilterAndCap()
    {
        var ct = TestContext.Current.CancellationToken;
        await WithStoreAsync(async s =>
        {
            var oldSql = OldMidSql(s.HourlyRelation, s.Plan.DailyRelation);
            var newSql = DarlingMcpQueryFleetSummaryTools.BuildMidSql(s.HourlyRelation, s.Plan.DailyRelation);
            var cases = new (int Limit, int[]? Servers)[]
            {
                (200, null), (200, new[] { Servers[0].Id, Servers[3].Id }), (3, null), (1, null), (2, new[] { Servers[1].Id, Servers[2].Id }),
                (200, new[] { Servers[1].Id }), (4, new[] { Servers[0].Id }),
            };
            var differ = new List<string>();
            foreach (var (limit, servers) in cases)
            {
                var label = $"limit {limit}, servers {(servers is null ? "NULL" : string.Join(",", servers))}";
                var old = await RunAsync(s, oldSql, limit, servers, ct);
                var routed = await RunAsync(s, newSql, limit, servers, ct);
                Assert.True(old.Count > 0, label);
                if (!old.SequenceEqual(routed))
                {
                    differ.Add($"{label}: old [{string.Join("; ", old)}] new [{string.Join("; ", routed)}]");
                }
            }

            Assert.True(differ.Count == 0, string.Join(Environment.NewLine, differ));

            /* The seed reaches what it is for: the cases above would agree trivially on an empty or an edge-only store. */
            var all = await RunAsync(s, newSql, 200, null, ct);
            Assert.Equal(11, all.Count);
            Assert.All(all, r => Assert.Equal(11, r.Pairs));
            Assert.Equal(3, (await RunAsync(s, newSql, 3, null, ct)).Count);
        });
    }

    [Fact]
    public async Task FirstAndLastHour_OfAMidOnlyPair_AreTheFirstAndLastHourlyBucketOfItsFirstAndLastDailyDay()
    {
        await WithStoreAsync(async s =>
        {
            var ct = TestContext.Current.CancellationToken;
            var t = s.T;
            var all = await RunAsync(s, DarlingMcpQueryFleetSummaryTools.BuildMidSql(s.HourlyRelation, s.Plan.DailyRelation), 200, null, ct);
            Row Pair(int server, string? db) => all.Single(r => r.Server == Servers[server].Name && r.Database == db);
            var first = t.DStart;
            var last = t.MidEnd.AddDays(-1);

            /* Two databases of one server on one first day: each answers its own first hour, and each its own last day. */
            Assert.Equal(first.AddDays(2).AddHours(3), Pair(0, "Sigma").First);
            Assert.Equal(first.AddDays(4).AddHours(21), Pair(0, "Sigma").Last);
            Assert.Equal(first.AddDays(2).AddHours(5), Pair(0, "Tau").First);
            Assert.Equal(first.AddDays(3).AddHours(18), Pair(0, "Tau").Last);

            /* Mid-only, a NULL database name, on several days: the first hour of its first day, the last hour of its last day. */
            Assert.Equal(first.AddDays(1).AddHours(5), Pair(1, null).First);
            Assert.Equal(first.AddDays(3).AddHours(17), Pair(1, null).Last);

            /* One day holds the whole pair, or one name sits on two servers. */
            Assert.Equal(first.AddHours(3), Pair(2, "Delta").First);
            Assert.Equal(first.AddHours(20), Pair(2, "Delta").Last);
            Assert.Equal(last.AddHours(2), Pair(1, "Delta").First);
            Assert.Equal(last.AddHours(22), Pair(1, "Delta").Last);
            Assert.Equal(first.AddDays(1).AddHours(4), Pair(0, "Kappa").First);
            Assert.Equal(first.AddDays(1).AddHours(6), Pair(0, "Kappa").Last);
            Assert.Equal(first.AddDays(2).AddHours(11), Pair(3, "Kappa").First);
            Assert.Equal(last.AddDays(-1).AddHours(13), Pair(3, "Kappa").Last);

            /* A pair in the mid and one edge reads only the side the edge does not cover: Phi (in the end edge) reads its first day, the NULL
               pair of server one (in the start edge) reads its last day, and Theta ends in the raw tail. */
            Assert.Equal(first.AddDays(1).AddHours(8), Pair(2, "Phi").First);
            Assert.Equal(t.Start, Pair(0, null).First);
            Assert.Equal(first.AddDays(2).AddHours(9), Pair(0, null).Last);
            Assert.Equal(first.AddDays(1).AddHours(7), Pair(3, "Theta").First);
            Assert.Equal(t.TailFrom.AddHours(1), Pair(3, "Theta").Last);
        });
    }
}
