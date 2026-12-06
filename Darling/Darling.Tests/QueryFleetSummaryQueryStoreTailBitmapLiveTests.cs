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
/// #10415: on a store with the rollup the Query Store read runs its raw tail as its own statement with index scans off
/// (<see cref="DarlingMcpQueryFleetSummaryTools.BuildQueryStoreTailSql"/>), and the rest after it with the session's settings, taking the tail's rows as
/// arrays (<see cref="DarlingMcpQueryFleetSummaryTools.BuildQueryStoreRestSql"/>, <see cref="DarlingMcpQueryFleetSummaryTools.ReadQueryStoreSplitAsync"/>).
/// The split read returns the rows the one statement returns (<see cref="DarlingMcpQueryFleetSummaryTools.BuildQueryStoreMidSql"/> and
/// <see cref="DarlingMcpQueryFleetSummaryTools.BuildQueryStoreSql"/>) for a tail with rows, an empty tail and a tail with a legacy row that has no interval
/// start, on a store with pairs seen only in the mid days, so the first and last hour probes run. The tool runs the tail with both index settings off
/// and the rest with both back on.
/// </summary>
public sealed class QueryFleetSummaryQueryStoreTailBitmapLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10415 Query Store tail tests.";
    private const string Hash = "0xQSTAIL10415";
    private const string Other = "0xQSTAILOTHER10415";
    private static readonly (int Id, string Name)[] Servers = [(-1041521, "q10415t-one"), (-1041522, "q10415t-two"), (-1041523, "q10415t-three")];
    private static long _intervalId = 10_415_500;

    /// <summary>The window ends at noon eight days back, so its whole days are older than the daily policy's re-read span and the mid route holds.
    /// The rollups are refreshed below <see cref="RollupCeiling"/>, two hours before the end, so those hours are the raw tail.</summary>
    private sealed record Timeline(DateTime End, int HoursBack)
    {
        public DateTime Start => End.AddHours(-HoursBack);
        public DateTime DStart => Start.Date.AddDays(1);
        public DateTime DEnd => End.Date;
        public DateTime RollupCeiling => End.AddHours(-2);
    }

    private static Timeline NewTimeline() =>
        new(DateTime.SpecifyKind(LiveClock.Now().Date.AddDays(-8).AddHours(12), DateTimeKind.Unspecified), 167);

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

    /// <summary>One Query Store snapshot of one interval, collected ten minutes after it starts. A null <paramref name="intervalStart"/> is a legacy row:
    /// no interval start, collected at <paramref name="collectedAt"/>. Whole-number averages, so every weighted sum is exact in double precision.</summary>
    private static Task Snapshot(
        NpgsqlConnection c, CancellationToken ct, int serverIndex, string? db, DateTime? intervalStart, long executions, long avgCpuUs, long avgDurationUs,
        string hash = Hash, DateTime? collectedAt = null)
    {
        var interval = Interlocked.Increment(ref _intervalId);
        var collected = collectedAt ?? intervalStart!.Value.AddMinutes(10);
        return DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_store_stats
                  (collection_id, collection_time, server_id, server_name, database_name, module_name, query_hash,
                   query_id, plan_id, execution_type_desc, replica_role,
                   runtime_stats_interval_id, interval_start_time_utc, first_execution_time,
                   execution_count, avg_duration_us, avg_cpu_time_us, max_duration_us, max_cpu_time_us, interval_end_time_utc)
              VALUES ($1, $2, $3, $4, $5, 'dbo.Proc', $6, $7, $7, 'Regular', 'PRIMARY', $7, $8::timestamp, $9, $10, $11, $12, 900, 400, $8::timestamp + interval '1 hour')",
            CollectionIdGenerator.Next(), collected, Servers[serverIndex].Id, Servers[serverIndex].Name, (object?)db ?? DBNull.Value, hash, interval,
            (object?)intervalStart ?? DBNull.Value, intervalStart ?? collected, executions, avgDurationUs, avgCpuUs);
    }

    /// <summary>One pair (one, Alpha) every hour of the window, the raw tail's hours included, with a second interval in each tail hour. Pairs seen only in the mid days on every server, one with a NULL database name, so the probes decide their first and last hour.
    /// A pair only in the raw tail, and a legacy row with no interval start inside the tail's hours. Rows of another hash beside them.</summary>
    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct, Timeline t)
    {
        var from = t.Start.Date;
        for (var at = from; at < t.End; at = at.AddHours(1))
        {
            var h = (long)(at - from).TotalHours;
            await Snapshot(c, ct, 0, "Alpha", at, 1 + h % 5, 100 + h % 7, 200 + h % 11);
            await Snapshot(c, ct, 0, "Alpha", at, 9, 50, 60, Other);
            if (at >= t.RollupCeiling)
            {
                await Snapshot(c, ct, 0, "Alpha", at, 3 + h % 5, 100 + h % 7, 200 + h % 11, collectedAt: at.AddMinutes(40));
            }
        }

        for (var s = 0; s < Servers.Length; s++)
        {
            for (var g = 1; g <= 6; g++)
            {
                var db = s == 2 && g == 1 ? null : $"M{g:00}";
                var cpu = 1_000 + g % 3 * 100;
                await Snapshot(c, ct, s, db, t.DStart.AddDays(g % 5).AddHours(g * 5 % 24), 10, cpu, cpu + 50);
                await Snapshot(c, ct, s, db, t.DStart.AddDays((g + 2) % 5).AddHours((g * 7 + 3) % 24), 10, cpu, cpu + 50);
            }
        }

        await Snapshot(c, ct, 1, "EdgeEndOnly", t.DEnd.AddHours(2), 8, 1_200, 1_300);
        await Snapshot(c, ct, 2, "TailOnly", t.RollupCeiling, 8, 1_100, 1_200);
        await Snapshot(c, ct, 2, "TailOnly", t.RollupCeiling.AddHours(1), 8, 1_100, 1_200);
        await Snapshot(c, ct, 1, "LegacyTail", null, 7, 2_500, 2_600, collectedAt: t.RollupCeiling.AddMinutes(30));
        await Snapshot(c, ct, 1, "Alpha", null, 4, 700, 800, collectedAt: t.RollupCeiling.AddMinutes(75));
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
        return (plan!, route.RawStartUtc);
    }

    private static async Task<int> TailRowCountAsync(NpgsqlDataSource pg, bool byServerIndex, Timeline t, DateTime rawFrom, CancellationToken ct)
    {
        await using var command = pg.CreateCommand($"SELECT count(*) FROM ({DarlingMcpQueryFleetSummaryTools.BuildQueryStoreTailSql(byServerIndex)}) AS t");
        command.Parameters.AddWithValue(NpgsqlDbType.Text, Hash);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(t.Start, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(t.End, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(rawFrom, DateTimeKind.Unspecified));
        return (int)(long)(await command.ExecuteScalarAsync(ct))!;
    }

    /// <summary>The split read against the one statement it stands for, on one store and one parameter set: the same rows in the same order, every column
    /// exact, and the same pair count.</summary>
    private static async Task AssertSplitEqualsOneStatementAsync(
        NpgsqlDataSource pg, bool byServerIndex, bool mid, Timeline t, DateTime rawFrom, DarlingMcpQueryFleetSummaryTools.DailyMidPlan plan, int limit, CancellationToken ct)
    {
        var midPlan = mid ? plan : null;
        var whole = mid ? DarlingMcpQueryFleetSummaryTools.BuildQueryStoreMidSql(byServerIndex) : DarlingMcpQueryFleetSummaryTools.BuildQueryStoreSql(true, byServerIndex);
        var one = await DarlingMcpQueryFleetSummaryTools.ReadFleetAsync(
            pg, whole, DarlingMcpQueryFleetSummaryTools.QueryStoreSource, Hash, t.Start, t.End, rawFrom, limit, ct, midPlan);
        var split = await DarlingMcpQueryFleetSummaryTools.ReadQueryStoreSplitAsync(
            pg, DarlingMcpQueryFleetSummaryTools.BuildQueryStoreTailSql(byServerIndex), DarlingMcpQueryFleetSummaryTools.BuildQueryStoreRestSql(mid), Hash, t.Start, t.End,
            rawFrom, limit, ct, midPlan);
        Assert.NotEmpty(one.Rows);
        Assert.Equal(one.Rows, split.Rows);
        Assert.Equal(one.Pairs, split.Pairs);
    }

    /// <summary>The split read returns the one statement's rows, daily-mid and one-relation, per server and one-filter tail, with the cap off and cutting:
    /// for the tail as seeded (rows, a second snapshot of an interval, a legacy row with no interval start), and for an empty tail (raw from the window end).
    /// Red when the rest statement drops, reorders or retypes a column of the tail's arrays.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheSplitRead_ReturnsTheOneStatementsRows(bool byServerIndex)
    {
        var ct = TestContext.Current.CancellationToken;
        var store = await CreateStoreAsync(ct);
        await using var scratch = store.Scratch;
        await using var c = store.Connection;
        var bodySucceeded = false;
        try
        {
            var t = NewTimeline();
            await SeedAsync(c, ct, t);
            await RefreshAllAsync(c, ct, t);
            await using var pg = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (plan, rawFrom) = await PlanAsync(pg, t, ct);

            var all = await DarlingMcpQueryFleetSummaryTools.ReadQueryStoreSplitAsync(
                pg, DarlingMcpQueryFleetSummaryTools.BuildQueryStoreTailSql(byServerIndex), DarlingMcpQueryFleetSummaryTools.BuildQueryStoreRestSql(mid: true), Hash, t.Start, t.End,
                rawFrom, 200, ct, plan);
            Assert.Contains(all.Rows, r => r.Database == "TailOnly");
            Assert.Contains(all.Rows, r => r.Database == "LegacyTail");
            Assert.Contains(all.Rows, r => r.Database == "" && r.Server == Servers[2].Name);
            Assert.Contains(all.Rows, r => r.Database == "M01" && r.First.TimeOfDay != TimeSpan.Zero);
            Assert.True(await TailRowCountAsync(pg, byServerIndex, t, rawFrom, ct) >= 3);
            Assert.Equal(0, await TailRowCountAsync(pg, byServerIndex, t, t.End, ct));

            foreach (var mid in new[] { true, false })
            {
                foreach (var limit in new[] { 200, 5 })
                {
                    await AssertSplitEqualsOneStatementAsync(pg, byServerIndex, mid, t, rawFrom, plan, limit, ct);
                    await AssertSplitEqualsOneStatementAsync(pg, byServerIndex, mid, t, t.End, plan, limit, ct);
                }
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>The tool's Query Store read runs the tail with enable_indexscan and enable_indexonlyscan off, and the rest, on the same connection and
    /// transaction, with both back at the session's values. Red when the tail's settings reach the rest statement, and red when the tail runs with the
    /// session's settings.</summary>
    [Fact]
    public async Task TheTool_ReadsTheTailWithIndexScansOff_AndTheRestWithTheSessionsSettings()
    {
        var ct = TestContext.Current.CancellationToken;
        var store = await CreateStoreAsync(ct);
        await using var scratch = store.Scratch;
        await using var c = store.Connection;
        var bodySucceeded = false;
        var seen = new List<(string Stage, string IndexScan, string IndexOnlyScan)>();
        try
        {
            var t = NewTimeline();
            await SeedAsync(c, ct, t);
            await RefreshAllAsync(c, ct, t);
            await using var pg = NpgsqlDataSource.Create(scratch.ConnectionString);
            string session;
            await using (var before = pg.CreateCommand("SELECT current_setting('enable_indexscan') || ' ' || current_setting('enable_indexonlyscan')"))
            {
                session = (string)(await before.ExecuteScalarAsync(ct))!;
            }

            Assert.Equal("on on", session);
            DarlingMcpQueryFleetSummaryTools.TestOnlyBeforeQueryStoreStatement.Value = async (connection, transaction, stage, token) =>
            {
                await using var probe = new NpgsqlCommand("SELECT current_setting('enable_indexscan'), current_setting('enable_indexonlyscan')", connection) { Transaction = transaction };
                await using var reader = await probe.ExecuteReaderAsync(token);
                Assert.True(await reader.ReadAsync(token));
                seen.Add((stage, reader.GetString(0), reader.GetString(1)));
            };

            var asOf = t.End.ToString("yyyy-MM-ddTHH:mm:ss", CultureInfo.InvariantCulture) + "Z";
            var json = await DarlingMcpQueryFleetSummaryTools.GetQueryFleetSummary(pg, Hash, t.HoursBack, as_of: asOf, limit: 200, cancellationToken: ct);
            using var doc = JsonDocument.Parse(json);
            Assert.False(doc.RootElement.TryGetProperty("error", out _), json);
            Assert.Contains(doc.RootElement.GetProperty("servers").EnumerateArray(), r => r.GetProperty("database_name").GetString() == "TailOnly");

            Assert.Equal(
                new[]
                {
                    (DarlingMcpQueryFleetSummaryTools.QueryStoreTailStage, "off", "off"),
                    (DarlingMcpQueryFleetSummaryTools.QueryStoreRestStage, "on", "on"),
                },
                seen);
            bodySucceeded = true;
        }
        finally
        {
            DarlingMcpQueryFleetSummaryTools.TestOnlyBeforeQueryStoreStatement.Value = null;
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }
}
