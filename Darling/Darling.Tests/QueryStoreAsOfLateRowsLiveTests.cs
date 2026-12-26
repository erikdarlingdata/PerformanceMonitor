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
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: reads only the scratch database each test mints. */
/// <summary>
/// #13282: an as-of read finds how its late intervals (table row collected after the end) stood at the end in one read of raw
/// <c>query_store_stats</c>. A lookup per late row unpacks a compressed batch for each of them once raw is compressed.
/// </summary>
[Collection("live-postgres")]
public sealed class QueryStoreAsOfLateRowsLiveTests
{
    private const int ServerId = -13282001;
    private const string Db = "asoflate";
    private const int LateQueries = 40;

    private sealed record Snapshot(
        long QueryId, string Outcome, DateTime First, DateTime Collected, long Executions, string? Replica = null, bool NoInterval = false);

    private static async Task<(ScratchPostgres Scratch, NpgsqlConnection Connection)> OpenAsync(CancellationToken ct)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #13282 live tests.");
        var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await ExecAsync(connection, $"INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date) VALUES ({ServerId}, 'asoflate', 'asoflate', TRUE, 16, now(), now())", ct);
        return (scratch, connection);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params NpgsqlParameter[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        command.Parameters.AddRange(parameters);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>An end three days ago, on a whole second.</summary>
    private static DateTime End()
    {
        var now = LiveClock.NowNotAfterReal();
        return DateTime.SpecifyKind(now.AddTicks(-(now.Ticks % TimeSpan.TicksPerSecond)).AddDays(-3), DateTimeKind.Unspecified);
    }

    /// <summary>Writes the snapshots through the collector's own path (raw rows, then the interval tables), in order of collection.</summary>
    private static async Task WriteAsync(ScratchPostgres scratch, IEnumerable<Snapshot> snapshots, CancellationToken ct)
    {
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
        var context = new CollectorContext { ServerId = ServerId, ServerName = "asoflate-host", CollectionTime = DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc), Deltas = new CollectorDeltaCalculator() };
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = "asoflate", Host = "asoflate-host" },
            ConnectionString = "Server=asoflate-host",
            Target = new CollectorTargetInfo { SqlMajorVersion = 16 },
            StorageName = "asoflate-host",
            ServerId = ServerId,
            EngineEdition = 3,
        };
        foreach (var batch in snapshots.GroupBy(s => s.Collected).OrderBy(g => g.Key))
        {
            var rows = batch.Select(s => new QueryStoreCollector.Row
            {
                DatabaseName = Db,
                QueryId = s.QueryId,
                PlanId = s.QueryId,
                ExecutionTypeDesc = s.Outcome,
                FirstExecutionTime = s.First,
                LastExecutionTime = s.First.AddMinutes(1),
                QueryHash = "0x" + s.QueryId,
                QueryPlanHash = "0x" + s.QueryId,
                QueryText = "SELECT " + s.QueryId,
                ExecutionCount = s.Executions,
                AvgCpuTimeUs = 1_000,
                AvgDurationUs = 2_000,
                ReplicaRole = s.Replica,
                RuntimeStatsIntervalId = s.NoInterval ? null : s.QueryId,
                IntervalStartTimeUtc = s.First,
            }).ToList();
            await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, rows, server, batch.Key, context, ct);
        }
    }

    private static NpgsqlParameter Time(DateTime value) => new() { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = value };

    /// <summary>
    /// 40 queries with a Regular and an Aborted outcome, each collected before the end and again after it, on compressed raw: 80 late rows.
    /// Every scan of a raw chunk runs once in the statement, not once for each late row.
    /// </summary>
    [Theory]
    [InlineData("regressions")]
    [InlineData("regressions count")]
    [InlineData("plan regression")]
    [InlineData("plan regression failures")]
    public async Task AnAsOfStatement_OverCompressedRaw_ScansRawOnce_NotOncePerLateRow(string statement)
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await OpenAsync(ct);
        await using var ownedScratch = scratch;
        await using var ownedConnection = connection;
        Assert.SkipWhen(!scratch.TimescaleEnabled, "The store has no TimescaleDB, so there are no compressed chunks to read.");
        await ExecAsync(connection, "SELECT create_hypertable('collect.query_store_stats', by_range('collection_time', INTERVAL '1 day'), if_not_exists => true, migrate_data => true)", ct);
        await ExecAsync(connection, TimescaleSupport.EnableCompressionSql("collect.query_store_stats"), ct);
        await ExecAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);

        var end = End();
        var first = end.AddMinutes(-30);
        await WriteAsync(scratch, Enumerable.Range(1, LateQueries).SelectMany(q => new[] { "Regular", "Aborted" }.SelectMany(o => new[]
        {
            new Snapshot(q, o, first, end.AddMinutes(-10), 10),
            new Snapshot(q, o, first, end.AddMinutes(20), 30),
        })), ct);
        await ExecAsync(connection, "SELECT compress_chunk(c) FROM show_chunks('collect.query_store_stats') AS c", ct);
        await ExecAsync(connection, "ANALYZE", ct);
        await ExecAsync(connection, "SET max_parallel_workers_per_gather = 0", ct);

        await using var command = Statement(statement, end);
        command.Connection = connection;
        command.CommandText = "EXPLAIN (ANALYZE, FORMAT JSON) " + command.CommandText;
        var plan = (string)(await command.ExecuteScalarAsync(ct))!;
        using var document = JsonDocument.Parse(plan);
        var loops = new List<(string Relation, long Loops)>();
        ChunkScans(document.RootElement[0].GetProperty("Plan"), loops);
        Assert.Contains(loops, l => l.Loops > 0);
        Assert.All(loops, l => Assert.True(l.Loops <= 2, $"{l.Relation} was scanned {l.Loops} times for {LateQueries} late queries: {plan}"));
    }

    /// <summary>The statement as the product composes it, bound for a window that ends at <paramref name="end"/>.</summary>
    private static NpgsqlCommand Statement(string statement, DateTime end)
    {
        var command = new NpgsqlCommand();
        var windowStart = end.AddDays(-1);
        var databases = new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value };
        switch (statement)
        {
            case "regressions":
                var plan = QueryStoreRegressionBaseline.AllLive(windowStart) with { RegularFromLatest = true };
                command.CommandText = DarlingQueryStoreRegressionReader.TableSqlFor(plan, splitAtEnd: true);
                DarlingQueryStoreRegressionReader.AddParameters(command, ServerId, windowStart, end, DatabaseFilter.All, 50, windowStart.AddDays(-7), plan, windowStart.AddDays(-7));
                break;
            case "regressions count":
                command.CommandText = QueryStoreRegressionBaseline.AsOfAfterEndCountSql;
                command.Parameters.AddRange(new[] { new NpgsqlParameter { Value = ServerId }, Time(end), databases });
                break;
            case "plan regression":
                command.CommandText = PgFactCollector.PlanRegressionTableAsOfSql;
                command.Parameters.AddRange(new[] { new NpgsqlParameter { Value = ServerId }, Time(end.AddDays(-14)), Time(end.AddDays(-15)), Time(end.AddDays(-15)), Time(end) });
                break;
            default:
                command.CommandText = PgFactCollector.PlanRegressionFailureWideAsOfSql.Replace(PgSecondaryReplicaScope.Marker, string.Empty, StringComparison.Ordinal);
                command.Parameters.AddRange(new[]
                {
                    new NpgsqlParameter { Value = ServerId }, Time(end.AddDays(-14)), Time(windowStart),
                    new NpgsqlParameter { Value = 24.0 }, new NpgsqlParameter { Value = 312.0 }, Time(end),
                });
                break;
        }

        return command;
    }

    /// <summary>Every scan of a chunk or of its compressed twin. query_store_stats is the store's only hypertable here.</summary>
    private static void ChunkScans(JsonElement node, List<(string Relation, long Loops)> scans)
    {
        if (node.TryGetProperty("Relation Name", out var name) && name.GetString()!.Contains("hyper_", StringComparison.Ordinal))
        {
            scans.Add((name.GetString()!, node.GetProperty("Actual Loops").GetInt64()));
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                ChunkScans(child, scans);
            }
        }
    }

    /// <summary>
    /// The rows of <see cref="QueryStoreAsOfSplit.LateCte"/>, as "query|replica|outcome|runs", with raw reaching the end, with a short measured
    /// margin, and with raw aged past the end. Each interval's newest snapshot at or before the end answers (20 runs, not the first one's 10 or
    /// the table row's 30). Query 4 has no interval id, so it never matches raw. Query 5 is first collected after the end. Queries 6 and 7 begin
    /// after the end, and only 6 has a snapshot stamped before it. Query 8 began twelve hours before the end, below the short margin.
    /// </summary>
    [Fact]
    public async Task TheLateRows_AreTheNewestRawSnapshotAtTheEnd_OrTheTableRowWhereRawNoLongerReachesIt()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await OpenAsync(ct);
        await using var ownedScratch = scratch;
        await using var ownedConnection = connection;
        var end = End();
        var first = end.AddMinutes(-30);
        IEnumerable<Snapshot> Three(long query, string outcome = "Regular", string? replica = null, long unit = 10, bool noInterval = false) =>
        [
            new(query, outcome, first, end.AddMinutes(-25), unit, replica, noInterval),
            new(query, outcome, first, end.AddMinutes(-10), 2 * unit, replica, noInterval),
            new(query, outcome, first, end.AddMinutes(20), 3 * unit, replica, noInterval),
        ];
        await WriteAsync(scratch,
        [
            .. Three(1), .. Three(2, replica: "PRIMARY"), .. Three(2, replica: "SECONDARY", unit: 100), .. Three(3), .. Three(3, "Aborted", unit: 1),
            .. Three(4, noInterval: true),
            new(5, "Regular", first, end.AddMinutes(20), 30),
            new(6, "Regular", end.AddMinutes(10), end.AddMinutes(-5), 10), new(6, "Regular", end.AddMinutes(10), end.AddMinutes(40), 30),
            new(7, "Regular", end.AddMinutes(10), end.AddMinutes(40), 30),
            new(8, "Regular", end.AddHours(-12), end.AddHours(-11), 10), new(8, "Regular", end.AddHours(-12), end.AddMinutes(20), 30),
        ], ct);

        string[] columns = ["query_id", "replica_role", "execution_type_desc", "execution_count"];
        var byOutcome = QueryStoreAsOfSplit.LateCte("query_store_stats", "query_store_interval_wide", columns, true, "$1", "$2", "TRUE", "s.server_id = $1");
        var regular = QueryStoreAsOfSplit.LateCte(
            "v_query_store_stats", "query_store_interval_latest", ["query_id", "replica_role", "execution_count"], false, "$1", "$2", "TRUE", "s.execution_type_desc = 'Regular'");

        async Task<List<string>> ReadAsync(string late, string outcome)
        {
            await using var command = new NpgsqlCommand($"WITH {late} SELECT concat_ws('|', query_id, COALESCE(replica_role, '-'), {outcome}, execution_count) FROM late", connection);
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.Add(Time(end));
            var rows = new List<string>();
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                rows.Add(reader.GetString(0));
            }

            rows.Sort(StringComparer.Ordinal);
            return rows;
        }

        string[] atTheEnd = ["1|-|Regular|20", "2|PRIMARY|Regular|20", "2|SECONDARY|Regular|200", "3|-|Aborted|2", "3|-|Regular|20", "6|-|Regular|10", "8|-|Regular|10"];
        Assert.Equal(atTheEnd, await ReadAsync(byOutcome, "execution_type_desc"));
        Assert.Equal(atTheEnd.Where(r => !r.Contains("Aborted", StringComparison.Ordinal)), await ReadAsync(regular, "'Regular'"));
        var shortMargin = TimeSpan.FromHours(3);
        Assert.Equal(atTheEnd.Where(r => r[0] != '8'), await ReadAsync(QueryStoreAsOfSplit.WithLateFloorMargin(byOutcome, shortMargin), "execution_type_desc"));

        await ExecAsync(connection, "DELETE FROM collect.query_store_stats WHERE collection_time <= $1", ct, Time(end));
        string[] fromTheTable =
        [
            "1|-|Regular|30", "2|PRIMARY|Regular|30", "2|SECONDARY|Regular|300", "3|-|Aborted|3", "3|-|Regular|30", "4|-|Regular|30", "5|-|Regular|30", "8|-|Regular|30",
        ];
        Assert.Equal(fromTheTable, await ReadAsync(byOutcome, "execution_type_desc"));
        Assert.Equal(fromTheTable.Where(r => !r.Contains("Aborted", StringComparison.Ordinal)), await ReadAsync(regular, "'Regular'"));
    }
}
