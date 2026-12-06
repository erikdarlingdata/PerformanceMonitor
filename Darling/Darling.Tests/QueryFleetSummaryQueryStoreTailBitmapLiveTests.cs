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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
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
    /// no interval start, collected at <paramref name="collectedAt"/>. Whole-number averages, so every weighted sum is exact in double precision. A null
    /// average is a row that stored none. Each call takes a new interval id (it fills query_id, plan_id and runtime_stats_interval_id) unless
    /// <paramref name="intervalId"/> names one: a second snapshot of the same interval, which the tail's <c>rn = 1</c> dedup must collapse (#10415). Returns the id used.</summary>
    private static async Task<long> Snapshot(
        NpgsqlConnection c, CancellationToken ct, int serverIndex, string? db, DateTime? intervalStart, long executions, long? avgCpuUs, long? avgDurationUs,
        string hash = Hash, DateTime? collectedAt = null, long? intervalId = null)
    {
        var interval = intervalId ?? Interlocked.Increment(ref _intervalId);
        var collected = collectedAt ?? intervalStart!.Value.AddMinutes(10);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_store_stats
                  (collection_id, collection_time, server_id, server_name, database_name, module_name, query_hash,
                   query_id, plan_id, execution_type_desc, replica_role,
                   runtime_stats_interval_id, interval_start_time_utc, first_execution_time,
                   execution_count, avg_duration_us, avg_cpu_time_us, max_duration_us, max_cpu_time_us, interval_end_time_utc)
              VALUES ($1, $2, $3, $4, $5, 'dbo.Proc', $6, $7, $7, 'Regular', 'PRIMARY', $7, $8::timestamp, $9, $10, $11, $12, 900, 400, $8::timestamp + interval '1 hour')",
            CollectionIdGenerator.Next(), collected, Servers[serverIndex].Id, Servers[serverIndex].Name, (object?)db ?? DBNull.Value, hash, interval,
            (object?)intervalStart ?? DBNull.Value, intervalStart ?? collected, executions, (object?)avgDurationUs ?? DBNull.Value, (object?)avgCpuUs ?? DBNull.Value);
        return interval;
    }

    /// <summary>One pair (one, Alpha) every hour of the window, the raw tail's hours included, with a second snapshot of the same interval in each tail hour,
    /// collected later and with other counts: the tail keeps only that newer row (#10415). Pairs seen only in the mid days on every server, one with a NULL database name, so the probes decide their first and last hour.
    /// A pair only in the raw tail, and a legacy row with no interval start inside the tail's hours. Rows of another hash beside them.</summary>
    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct, Timeline t)
    {
        var from = t.Start.Date;
        for (var at = from; at < t.End; at = at.AddHours(1))
        {
            var h = (long)(at - from).TotalHours;
            var interval = await Snapshot(c, ct, 0, "Alpha", at, 1 + h % 5, 100 + h % 7, 200 + h % 11);
            await Snapshot(c, ct, 0, "Alpha", at, 9, 50, 60, Other);
            if (at >= t.RollupCeiling)
            {
                /* #10415: the same interval id and start, collected later: the dedup keeps this row (3 + h % 5) and drops the 10-minute one. A new interval id
                   here would make every row its own partition, and a tail with the dedup removed would pass. */
                await Snapshot(c, ct, 0, "Alpha", at, 3 + h % 5, 100 + h % 7, 200 + h % 11, collectedAt: at.AddMinutes(40), intervalId: interval);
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

    private static async Task<int> TailRowCountAsync(NpgsqlDataSource pg, bool byServerIndex, Timeline t, DateTime rawFrom, CancellationToken ct, string where = "")
    {
        await using var command = pg.CreateCommand($"SELECT count(*) FROM ({DarlingMcpQueryFleetSummaryTools.BuildQueryStoreTailSql(byServerIndex)}) AS t{where}");
        DarlingMcpQueryFleetSummaryTools.BindQueryStoreTailParameters(command, Hash, t.Start, t.End, rawFrom, null);
        return (int)(long)(await command.ExecuteScalarAsync(ct))!;
    }

    private sealed record TailRow(int ServerId, string? Database, double Executions, double? CpuUs, double? ElapsedUs, DateTime? FirstHour, DateTime? LastHour);

    /// <summary>The tail statement's rows, in the order of server and database, for the window and boundary given and the web allowlist given (null for none).</summary>
    private static async Task<List<TailRow>> ReadTailAsync(
        NpgsqlDataSource pg, bool byServerIndex, Timeline t, DateTime rawFrom, IReadOnlyList<int>? allowedServerIds, CancellationToken ct)
    {
        await using var command = pg.CreateCommand(DarlingMcpQueryFleetSummaryTools.BuildQueryStoreTailSql(byServerIndex));
        DarlingMcpQueryFleetSummaryTools.BindQueryStoreTailParameters(command, Hash, t.Start, t.End, rawFrom, allowedServerIds);
        var rows = new List<TailRow>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new TailRow(
                reader.GetInt32(0), reader.IsDBNull(1) ? null : reader.GetString(1), reader.GetDouble(2),
                reader.IsDBNull(3) ? null : reader.GetDouble(3), reader.IsDBNull(4) ? null : reader.GetDouble(4),
                reader.IsDBNull(5) ? null : reader.GetDateTime(5), reader.IsDBNull(6) ? null : reader.GetDateTime(6)));
        }

        return rows.OrderBy(r => r.ServerId).ThenBy(r => r.Database, StringComparer.Ordinal).ToList();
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

    /// <summary>#10415: an interval collected twice in the tail counts once, as its newer snapshot. The seed collects each tail hour's (one, Alpha) interval
    /// twice, under one interval id, with different counts: the tail's executions for the pair are the newer snapshots' counts, not both snapshots' sum.
    /// Red when the tail drops its <c>rn = 1</c> dedup.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheTail_CountsAnIntervalCollectedTwiceOnce_AsItsNewerSnapshot(bool byServerIndex)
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
            var (_, rawFrom) = await PlanAsync(pg, t, ct);

            var tail = await ReadTailAsync(pg, byServerIndex, t, rawFrom, null, ct);
            var alpha = tail.Single(r => r.ServerId == Servers[0].Id && r.Database == "Alpha");
            var (executions, cpuUs, elapsedUs) = AlphaSums(t, rawFrom);
            Assert.Equal((executions, cpuUs, elapsedUs), ((long)alpha.Executions, (long)alpha.CpuUs!, (long)alpha.ElapsedUs!));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>#10415: the raw tail takes the web server allowlist. With an allowlist the tail statement returns only the allowed servers' rows (the rows it
    /// returns with no allowlist, narrowed to those servers), so a scoped web user does not read every server's tail. Under the same allowlist the split
    /// read returns the one statement's rows, daily-mid and one-relation. Red when the tail ignores the allowlist.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheTail_TakesTheWebAllowlist_AndTheSplitReadReturnsTheOneStatementsRowsUnderIt(bool byServerIndex)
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

            var everyServer = await ReadTailAsync(pg, byServerIndex, t, rawFrom, null, ct);
            Assert.Equal(Servers.Length, everyServer.Select(r => r.ServerId).Distinct().Count());
            foreach (var allowed in new[] { new[] { Servers[2].Id }, new[] { Servers[0].Id, Servers[1].Id } })
            {
                var scoped = await ReadTailAsync(pg, byServerIndex, t, rawFrom, allowed, ct);
                Assert.NotEmpty(scoped);
                Assert.True(scoped.Count < everyServer.Count);
                Assert.Equal(everyServer.Where(r => allowed.Contains(r.ServerId)).ToList(), scoped);

                foreach (var mid in new[] { true, false })
                {
                    await DarlingServerResolver.ReadWebScopeAsync(allowed, [], async () =>
                    {
                        await AssertSplitEqualsOneStatementAsync(pg, byServerIndex, mid, t, rawFrom, plan, 200, ct);
                        return 0;
                    });
                }
            }

            Assert.Empty(await ReadTailAsync(pg, byServerIndex, t, rawFrom, [], ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>#10415: the rest statement gets what is left of one read deadline, rounded up and never below one second, so the split read does not run for
    /// twice the one statement's deadline. A live test would have to wait out a real deadline (too slow), so the arithmetic is tested alone.</summary>
    [Theory]
    [InlineData(0.0, 100, 100)]
    [InlineData(30.2, 100, 70)]
    [InlineData(30.0, 100, 70)]
    [InlineData(99.5, 100, 1)]
    [InlineData(100.0, 100, 1)]
    [InlineData(250.0, 100, 1)]
    public void TheRestStatementGetsWhatIsLeftOfOneReadDeadline(double elapsedSeconds, int readSeconds, int expected) =>
        Assert.Equal(expected, DarlingMcpQueryFleetSummaryTools.RestCommandTimeoutSeconds(TimeSpan.FromSeconds(elapsedSeconds), readSeconds));

    [Fact]
    public void TheRestStatementOfAReadThatJustStartedGetsTheWholeReadDeadline() =>
        Assert.Equal(McpCommandDeadlines.ReadSeconds, DarlingMcpQueryFleetSummaryTools.RestCommandTimeoutSeconds(TimeSpan.Zero));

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

    /// <summary>The route the tool takes for the window: the rollup's boundary, and the daily mid when its guards hold.</summary>
    private static async Task<(DarlingMcpQueryFleetSummaryTools.DailyMidPlan? Plan, QueryStoreTrendRouting.QueryStoreTrendRoute Route)> RouteAsync(
        NpgsqlDataSource pg, DateTime start, DateTime end, CancellationToken ct)
    {
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        var route = await QueryStoreTrendRouting.ResolveAsync(coverage, pg, ct);
        var plan = route.UseRollup ? DarlingMcpQueryFleetSummaryTools.PlanQueryStoreDailyMid(coverage, start, end, route.RawStartUtc, LiveClock.Now()) : null;
        if (plan is not null && !await DarlingMcpQueryFleetSummaryTools.DailyHasNoHoleAsync(pg, plan, ct))
        {
            plan = null;
        }

        return (plan, route);
    }

    /// <summary>Calls the tool for the window ending at <paramref name="end"/>, and names each Query Store statement stage the read ran.</summary>
    private static async Task<(string Json, List<string> Stages)> CallToolAsync(NpgsqlDataSource pg, DateTime end, int hoursBack, CancellationToken ct)
    {
        var stages = new List<string>();
        DarlingMcpQueryFleetSummaryTools.TestOnlyBeforeQueryStoreStatement.Value = (_, _, stage, _) =>
        {
            lock (stages)
            {
                stages.Add(stage);
            }

            return Task.CompletedTask;
        };
        try
        {
            var asOf = end.ToString("yyyy-MM-ddTHH:mm:ss", CultureInfo.InvariantCulture) + "Z";
            var json = await DarlingMcpQueryFleetSummaryTools.GetQueryFleetSummary(pg, Hash, hoursBack, as_of: asOf, limit: 200, cancellationToken: ct);
            return (json, stages);
        }
        finally
        {
            DarlingMcpQueryFleetSummaryTools.TestOnlyBeforeQueryStoreStatement.Value = null;
        }
    }

    private static List<(string Server, string Database, long Executions, double CpuMs, double ElapsedMs, string First, string Last)> Ordered(
        IEnumerable<(string Server, string Database, long Executions, double CpuMs, double ElapsedMs, string First, string Last)> rows) =>
        rows.OrderBy(r => r.Server, StringComparer.Ordinal).ThenBy(r => r.Database, StringComparer.Ordinal).ToList();

    /// <summary>The (one, Alpha) pair's sums from the seed itself, over the hours from <paramref name="from"/> to the window end: one interval every hour,
    /// and in each tail hour the interval's newer snapshot only (#10415: its older snapshot is the dedup's to drop).</summary>
    private static (long Executions, long CpuUs, long ElapsedUs) AlphaSums(Timeline t, DateTime from)
    {
        long executions = 0, cpuUs = 0, elapsedUs = 0;
        var seedFrom = t.Start.Date;
        for (var at = seedFrom; at < t.End; at = at.AddHours(1))
        {
            if (at < from)
            {
                continue;
            }

            var h = (long)(at - seedFrom).TotalHours;
            var n = at >= t.RollupCeiling ? 3 + h % 5 : 1 + h % 5;
            executions += n;
            cpuUs += n * (100 + h % 7);
            elapsedUs += n * (200 + h % 11);
        }

        return (executions, cpuUs, elapsedUs);
    }

    /// <summary>The tool's Query Store rows are the one statement's rows for the same window and boundary, every column, with the same pair count, and the
    /// (one, Alpha) and TailOnly pairs carry the sums the seed gives, so an hour counted twice or left out is red.</summary>
    private static void AssertToolMatches(string json, (List<DarlingMcpQueryFleetSummaryTools.FleetRow> Rows, int Pairs) one, Timeline t, DateTime from)
    {
        using var doc = JsonDocument.Parse(json);
        Assert.False(doc.RootElement.TryGetProperty("error", out _), json);
        var tool = Ordered(doc.RootElement.GetProperty("servers").EnumerateArray()
            .Where(r => r.GetProperty("source").GetString() == DarlingMcpQueryFleetSummaryTools.QueryStoreSource)
            .Select(r => (r.GetProperty("server_name").GetString()!, r.GetProperty("database_name").GetString()!, r.GetProperty("execution_count").GetInt64(),
                r.GetProperty("cpu_ms").GetDouble(), r.GetProperty("elapsed_ms").GetDouble(), r.GetProperty("first_hour").GetString()!,
                r.GetProperty("last_hour").GetString()!)));
        var expected = Ordered(one.Rows.Select(r => (r.Server, r.Database, r.Executions, Math.Round(r.CpuUs / 1000.0, 2), Math.Round(r.ElapsedUs / 1000.0, 2),
            r.First.ToString("o", CultureInfo.InvariantCulture), r.Last.ToString("o", CultureInfo.InvariantCulture))));
        Assert.NotEmpty(expected);
        Assert.Equal(expected, tool);
        Assert.Equal(one.Pairs, doc.RootElement.GetProperty("server_database_pairs").GetInt32());
        Assert.Equal(one.Rows.Count, doc.RootElement.GetProperty("query_store").GetProperty("rows").GetInt32());

        var (executions, cpuUs, elapsedUs) = AlphaSums(t, from);
        var alpha = tool.Single(r => r.Server == Servers[0].Name && r.Database == "Alpha");
        Assert.Equal(executions, alpha.Executions);
        Assert.Equal(Math.Round(cpuUs / 1000.0, 2), alpha.CpuMs);
        Assert.Equal(Math.Round(elapsedUs / 1000.0, 2), alpha.ElapsedMs);
        Assert.StartsWith(from.ToString("yyyy-MM-ddTHH:00:00", CultureInfo.InvariantCulture), alpha.First);
        Assert.StartsWith(t.End.AddHours(-1).ToString("yyyy-MM-ddTHH:00:00", CultureInfo.InvariantCulture), alpha.Last);
        var tailOnly = tool.Single(r => r.Server == Servers[2].Name && r.Database == "TailOnly");
        Assert.Equal((16L, 17.6, 19.2), (tailOnly.Executions, tailOnly.CpuMs, tailOnly.ElapsedMs));
    }

    /// <summary>Through the tool, on the daily-mid route (167 hours) and the one-relation route (24 hours, too short for a mid), the split read returns the
    /// sums the seed gives and the one statement's rows. Red when the call site hands the rest the window start as its raw boundary: the daily mid's
    /// days are then read again from the raw rows.</summary>
    [Theory]
    [InlineData(167, true)]
    [InlineData(24, false)]
    public async Task TheTool_ReturnsTheSeedsSums_AndTheOneStatementsRows_OnTheDailyMidAndOneRelationRoutes(int hoursBack, bool mid)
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
            var start = t.End.AddHours(-hoursBack);
            var (plan, route) = await RouteAsync(pg, start, t.End, ct);
            Assert.True(route.UseRollup);
            Assert.Equal(mid, plan is not null);

            var one = await DarlingMcpQueryFleetSummaryTools.ReadFleetAsync(
                pg, await DarlingMcpQueryFleetSummaryTools.BuildQueryStoreStatementAsync(pg, useRollup: true, mid, ct), DarlingMcpQueryFleetSummaryTools.QueryStoreSource,
                Hash, start, t.End, route.RawStartUtc, 200, ct, plan);
            var (json, stages) = await CallToolAsync(pg, t.End, hoursBack, ct);
            Assert.Equal(new[] { DarlingMcpQueryFleetSummaryTools.QueryStoreTailStage, DarlingMcpQueryFleetSummaryTools.QueryStoreRestStage }, stages);
            AssertToolMatches(json, one, t, start);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>A store whose corrected hourly rollup holds no bucket routes raw only. Through the tool its Query Store read is one statement over the whole
    /// window: no tail stage and no rest stage run, and the rows are the raw statement's, with the sums the seed gives. Red when a store with no rollup
    /// takes the split read.</summary>
    [Fact]
    public async Task TheTool_OnAStoreWithNoRollup_ReadsTheWindowAsOneStatement()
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
            await using var pg = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (_, route) = await RouteAsync(pg, t.Start, t.End, ct);
            Assert.False(route.UseRollup);

            var one = await DarlingMcpQueryFleetSummaryTools.ReadFleetAsync(
                pg, await DarlingMcpQueryFleetSummaryTools.BuildQueryStoreStatementAsync(pg, useRollup: false, mid: false, ct),
                DarlingMcpQueryFleetSummaryTools.QueryStoreSource, Hash, t.Start, t.End, t.Start, 200, ct);
            var (json, stages) = await CallToolAsync(pg, t.End, t.HoursBack, ct);
            Assert.Empty(stages);
            AssertToolMatches(json, one, t, t.Start);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>A tail pair with a NULL database and no stored averages (NULL cpu and elapsed in the tail's arrays) on the server whose NULL database pair
    /// is also in the mid days: the split read returns the one statement's rows, daily-mid and one-relation, and the tail's executions join that one
    /// pair. Red when the tail's NULL database reaches the rest as another value.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ATailWithANullDatabaseAndNullMeasures_ReturnsTheOneStatementsRows(bool byServerIndex)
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
            await Snapshot(c, ct, 2, null, t.RollupCeiling, 6, null, null);
            await Snapshot(c, ct, 2, null, t.RollupCeiling.AddHours(1), 6, null, null);
            await RefreshAllAsync(c, ct, t);
            await using var pg = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (plan, rawFrom) = await PlanAsync(pg, t, ct);
            Assert.Equal(1, await TailRowCountAsync(pg, byServerIndex, t, rawFrom, ct, " WHERE database_name IS NULL AND cpu_us IS NULL AND elapsed_us IS NULL"));

            foreach (var mid in new[] { true, false })
            {
                await AssertSplitEqualsOneStatementAsync(pg, byServerIndex, mid, t, rawFrom, plan, 200, ct);
            }

            var split = await DarlingMcpQueryFleetSummaryTools.ReadQueryStoreSplitAsync(
                pg, DarlingMcpQueryFleetSummaryTools.BuildQueryStoreTailSql(byServerIndex), DarlingMcpQueryFleetSummaryTools.BuildQueryStoreRestSql(mid: true), Hash, t.Start, t.End,
                rawFrom, 200, ct, plan);
            var nullPair = split.Rows.Single(r => r.Server == Servers[2].Name && r.Database == "");
            Assert.Equal((32L, 22_000L, 23_000L), (nullPair.Executions, nullPair.CpuUs, nullPair.ElapsedUs));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    private static async Task<(int Pid, string IndexScan, string IndexOnlyScan, string StatementTimeout)> SessionAsync(NpgsqlDataSource pg, CancellationToken ct)
    {
        await using var command = pg.CreateCommand(
            "SELECT pg_backend_pid(), current_setting('enable_indexscan'), current_setting('enable_indexonlyscan'), current_setting('statement_timeout')");
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return (reader.GetInt32(0), reader.GetString(1), reader.GetString(2), reader.GetString(3));
    }

    /// <summary>A tail statement that fails mid-read leaves the pool's next read on the same connection with the session's own settings: index scans on and
    /// the session's statement timeout. The raw table is held under an exclusive lock, so the tail waits on it until its statement timeout (set inside the
    /// tail's savepoint) ends it, or until the call is cancelled once the tail is seen waiting. The pool holds one connection and does not reset it on
    /// return, so the next read is the same session and sees only what the read itself left. Red when the read changes the session's settings outside
    /// its transaction.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ATailThatTimesOutOrIsCancelled_LeavesTheNextReadOnThePoolWithTheSessionsSettings(bool cancel)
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
            var oneSession = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { MaxPoolSize = 1, NoResetOnClose = true };
            await using var pg = NpgsqlDataSource.Create(oneSession.ConnectionString);
            var (plan, rawFrom) = await PlanAsync(pg, t, ct);
            var before = await SessionAsync(pg, ct);
            Assert.Equal(("on", "on"), (before.IndexScan, before.IndexOnlyScan));

            await using var locker = new NpgsqlConnection(scratch.ConnectionString);
            await locker.OpenAsync(ct);
            await using var hold = await locker.BeginTransactionAsync(ct);
            await using (var lockTable = new NpgsqlCommand("LOCK TABLE collect.query_store_stats IN ACCESS EXCLUSIVE MODE", locker) { Transaction = hold })
            {
                await lockTable.ExecuteNonQueryAsync(ct);
            }

            var readPid = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
            DarlingMcpQueryFleetSummaryTools.TestOnlyBeforeQueryStoreStatement.Value = async (connection, transaction, stage, token) =>
            {
                if (!cancel)
                {
                    await using var timeout = new NpgsqlCommand("SET LOCAL statement_timeout = '300ms'", connection) { Transaction = transaction };
                    await timeout.ExecuteNonQueryAsync(token);
                }

                await using var backend = new NpgsqlCommand("SELECT pg_backend_pid()", connection) { Transaction = transaction };
                readPid.TrySetResult((int)(await backend.ExecuteScalarAsync(token))!);
            };

            using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            var read = DarlingMcpQueryFleetSummaryTools.ReadQueryStoreSplitAsync(
                pg, DarlingMcpQueryFleetSummaryTools.BuildQueryStoreTailSql(false), DarlingMcpQueryFleetSummaryTools.BuildQueryStoreRestSql(mid: true), Hash, t.Start, t.End,
                rawFrom, 200, cts.Token, plan);
            if (cancel)
            {
                var pid = await readPid.Task.WaitAsync(ct);
                while (true)
                {
                    await using var waiting = new NpgsqlCommand("SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND NOT granted)", locker) { Transaction = hold };
                    waiting.Parameters.AddWithValue(pid);
                    if (await waiting.ExecuteScalarAsync(ct) is true)
                    {
                        break;
                    }

                    await Task.Delay(20, ct);
                }

                await cts.CancelAsync();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => read);
            }
            else
            {
                var timedOut = await Assert.ThrowsAsync<PostgresException>(() => read);
                Assert.Equal(PostgresErrorCodes.QueryCanceled, timedOut.SqlState);
            }

            DarlingMcpQueryFleetSummaryTools.TestOnlyBeforeQueryStoreStatement.Value = null;
            await hold.RollbackAsync(ct);
            Assert.Equal(before.Pid, await readPid.Task);
            Assert.Equal(before, await SessionAsync(pg, ct));
            bodySucceeded = true;
        }
        finally
        {
            DarlingMcpQueryFleetSummaryTools.TestOnlyBeforeQueryStoreStatement.Value = null;
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }
}
