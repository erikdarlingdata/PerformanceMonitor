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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11356: the analysis history gate asks whether a server's history reaches the minimum, and its unbounded read opened every chunk
/// of the history table to answer. The gate now reads a recent range first (a bounded statement the planner cuts to the range's
/// chunks) and reads the whole history only when that range does not reach the minimum. These tests seed histories of different
/// shapes and prove the decision is the one the unbounded read gives, that the exact total still reaches the answers that name it,
/// and that the bounded statement's plan names only the chunks of its range.
///
/// <para><b>Own store</b> (<c>#1776 own-store</c>): each test mints its own scratch database through <see cref="ScratchPostgres"/>
/// and drops it whole.</para>
/// </summary>
public sealed class AnalysisHistoryGateBoundedReadLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #11356 tests.";

    /// <summary>One seeded history: rows from <c>EndMinus - Length</c> to <c>EndMinus</c> hours before the gate's window end.</summary>
    private sealed record Shape(string Name, int ServerId, double OldestHoursBeforeEnd, double NewestHoursBeforeEnd, bool PgTarget, double WindowEndHoursBeforeNow, bool ExpectPass, bool ExpectExact);

    [Fact]
    public async Task TheGate_DecidesAsTheUnboundedReadDoes_OnEveryHistoryShape_AndOnlyReadsTheTotalWhenTheRecentRangeCannotDecide()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await GateStore.BuildAsync(scratch, ct);
        var now = LiveClock.Now();

        /* Hours are counted back from the gate's window end, which is now unless the shape is an as_of in the past. */
        var shapes = new[]
        {
            new Shape("thirty days", 11356001, 30 * 24, 0, false, 0, ExpectPass: true, ExpectExact: false),
            new Shape("ten hours", 11356002, 10, 0, false, 0, ExpectPass: false, ExpectExact: true),
            new Shape("three days that stopped five days before the end", 11356003, 8 * 24, 5 * 24, false, 0, ExpectPass: true, ExpectExact: true),
            new Shape("ten hours that stopped five days before the end", 11356004, (5 * 24) + 10, 5 * 24, false, 0, ExpectPass: false, ExpectExact: true),
            new Shape("rows straddle the range edge and the total reaches the minimum", 11356005, 70, 40, false, 0, ExpectPass: true, ExpectExact: true),
            new Shape("rows straddle the range edge and the total falls short", 11356006, 50, 30, false, 0, ExpectPass: false, ExpectExact: true),
            new Shape("as_of ten days back on a thirty day history", 11356001, 30 * 24, 0, false, 10 * 24, ExpectPass: true, ExpectExact: false),
            new Shape("as_of back to the first half day of a thirty day history", 11356001, 30 * 24, 0, false, (29 * 24) + 12, ExpectPass: false, ExpectExact: true),
            new Shape("ten days that stopped thirty hours before the end", 11356009, 10 * 24, 30, false, 0, ExpectPass: true, ExpectExact: true),
            new Shape("postgres target, thirty days", 11356007, 30 * 24, 0, true, 0, ExpectPass: true, ExpectExact: false),
            new Shape("postgres target, ten hours", 11356008, 10, 0, true, 0, ExpectPass: false, ExpectExact: true),
        };

        foreach (var seeded in shapes.Where(s => s.WindowEndHoursBeforeNow == 0))
        {
            await GateStore.SeedAsync(
                connection, seeded.PgTarget ? "pg_database_stats" : "wait_stats", seeded.ServerId,
                now.AddHours(-seeded.OldestHoursBeforeEnd), now.AddHours(-seeded.NewestHoursBeforeEnd), 30, ct);
        }

        await GateStore.CompressOlderThanAsync(connection, now.AddDays(-2), ct);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var service = new DarlingAnalysisService(postgres);
        var sqlServer = service.EngineFor(MonitoredEngineKind.SqlServer);
        var pg = service.EngineFor(MonitoredEngineKind.Postgres);

        foreach (var shape in shapes)
        {
            var engine = shape.PgTarget ? pg : sqlServer;
            var windowEnd = now.AddHours(-shape.WindowEndHoursBeforeNow);

            var before = await GateStore.UnboundedHoursAsync(connection, engine.DataSpanSql, shape.ServerId, windowEnd, ct);
            var (hours, exact) = await service.ReadHistoryGateAsync(engine, shape.ServerId, windowEnd, ct);

            var passedBefore = AnalysisHistoryGate.HasEnoughHistory(before, service.MinimumDataHours);
            var passesNow = AnalysisHistoryGate.HasEnoughHistory(hours, service.MinimumDataHours);
            Assert.True(shape.ExpectPass == passedBefore, $"{shape.Name}: the unbounded read's decision is not the seeded one ({before:F2} h)");
            Assert.True(passedBefore == passesNow, $"{shape.Name}: the gate decides {passesNow}, the unbounded read decides {passedBefore} ({hours:F2} h against {before:F2} h)");
            Assert.True(shape.ExpectExact == exact, $"{shape.Name}: exact is {exact}");
            if (exact)
            {
                Assert.True(before == hours, $"{shape.Name}: the exact read gives {hours} h, the unbounded read {before} h");
            }
            else
            {
                Assert.InRange(hours, service.MinimumDataHours, before);
            }
        }
    }

    /// <summary>A gate that passes on the recent range must still show the exact total where an answer names it: the window-empty one.</summary>
    [Fact]
    public async Task AWindowEmptyAnswer_AfterAGatePassedOnTheRecentRange_NamesTheExactTotalHistory()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await GateStore.BuildAsync(scratch, ct);

        const int serverId = 11356010;
        const string serverName = "history-gate-window-empty-11356";
        await using (var register = new NpgsqlCommand(@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES ($1, $2, $2, TRUE, 15, $3, $3)", connection))
        {
            register.Parameters.AddWithValue(serverId);
            register.Parameters.AddWithValue(serverName);
            register.Parameters.AddWithValue(NpgsqlDbType.Timestamp, LiveClock.Now());
            await register.ExecuteNonQueryAsync(ct);
        }

        /* Thirty days of waits that stop six hours ago: the default four hour window holds nothing, and the range the gate reads first
           holds only the last 42 hours of the 714 the server has. */
        var now = LiveClock.Now();
        await GateStore.SeedAsync(connection, "wait_stats", serverId, now.AddDays(-30), now.AddHours(-6), 30, ct);
        await GateStore.CompressOlderThanAsync(connection, now.AddDays(-2), ct);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var service = new DarlingAnalysisService(postgres).WithNoStageBudgets();
        /* The window ends at the same instant the seed counts back from. Without asOfUtc the pass ends at the real clock, and with the test clock
           pinned hours away from it the real clock sits inside the seeded rows, so the window is not empty (the pinned-hour job, #11356). */
        var findings = await service.AnalyzeAsync(serverId, serverName, hoursBack: 4, cancellationToken: ct, asOfUtc: now);

        Assert.Empty(findings);
        Assert.Null(service.InsufficientDataMessage);
        Assert.NotNull(service.WindowEmptyMessage);
        Assert.Contains("714.0 hours of total collected history", service.WindowEmptyMessage, StringComparison.Ordinal);
    }

    /// <summary>
    /// A store fault on the window-empty answer's second read of the total must not turn a passed gate into "0.0 hours". An older chunk
    /// is locked by another session and the service's sessions give up on a lock after half a second: the recent range never opens that
    /// chunk, so the gate passes, and the unbounded total read has to open it, so it fails with a fault that is not a shutdown.
    /// </summary>
    [Fact]
    public async Task AWindowEmptyAnswer_WhenTheSecondReadOfTheTotalFails_KeepsTheSpanTheGatePassedOn()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await GateStore.BuildAsync(scratch, ct);

        const int serverId = 11356030;
        const string serverName = "history-gate-second-read-fault-11356";
        await using (var register = new NpgsqlCommand(@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES ($1, $2, $2, TRUE, 15, $3, $3)", connection))
        {
            register.Parameters.AddWithValue(serverId);
            register.Parameters.AddWithValue(serverName);
            register.Parameters.AddWithValue(NpgsqlDbType.Timestamp, LiveClock.Now());
            await register.ExecuteNonQueryAsync(ct);
        }

        var now = LiveClock.Now();
        await GateStore.SeedAsync(connection, "wait_stats", serverId, now.AddDays(-30), now.AddHours(-6), 30, ct);
        await GateStore.CompressOlderThanAsync(connection, now.AddDays(-2), ct);

        var chunks = await GateStore.ChunksAsync(connection, "wait_stats", ct);
        var oldest = chunks.OrderBy(c => c.Start).First();
        await using var holder = await connection.BeginTransactionAsync(ct);
        await using (var hold = new NpgsqlCommand(
            "SELECT format('LOCK TABLE %I.%I IN ACCESS EXCLUSIVE MODE', chunk_schema, chunk_name) FROM timescaledb_information.chunks WHERE hypertable_name = 'wait_stats' AND chunk_name = $1",
            connection, holder))
        {
            hold.Parameters.AddWithValue(oldest.Name);
            var lockSql = (string)(await hold.ExecuteScalarAsync(ct))!;
            await using var lockIt = new NpgsqlCommand(lockSql, connection, holder);
            await lockIt.ExecuteNonQueryAsync(ct);
        }

        var faulting = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Options = "-c lock_timeout=500ms" };
        await using var postgres = NpgsqlDataSource.Create(faulting.ConnectionString);
        var analysis = new DarlingAnalysisService(postgres).WithNoStageBudgets();
        var findings = await analysis.AnalyzeAsync(serverId, serverName, hoursBack: 4, cancellationToken: ct, asOfUtc: now);

        Assert.Empty(findings);
        Assert.Null(analysis.InsufficientDataMessage);
        Assert.NotNull(analysis.WindowEmptyMessage);
        var named = System.Text.RegularExpressions.Regex.Match(analysis.WindowEmptyMessage!, @"(\d+(?:\.\d+)?) hours of total collected history");
        Assert.True(named.Success, analysis.WindowEmptyMessage);
        Assert.True(
            double.Parse(named.Groups[1].Value, CultureInfo.InvariantCulture) >= analysis.MinimumDataHours,
            $"the answer names {named.Groups[1].Value} hours, below the {analysis.MinimumDataHours} the gate passed on");
        await holder.RollbackAsync(ct);
    }

    [Fact]
    public async Task TheBoundedProbe_NamesOnlyTheChunksOfItsRange_WhereTheUnboundedStatementNamesEveryChunk()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await GateStore.BuildAsync(scratch, ct);
        var now = LiveClock.Now();

        foreach (var (table, serverId) in new[] { ("wait_stats", 11356020), ("pg_database_stats", 11356021) })
        {
            await GateStore.SeedAsync(connection, table, serverId, now.AddDays(-45), now, 60, ct);
        }

        await GateStore.CompressOlderThanAsync(connection, now.AddDays(-2), ct);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var service = new DarlingAnalysisService(postgres);
        var lower = now - DarlingAnalysisService.HistoryGateRange(service.MinimumDataHours);

        foreach (var (table, serverId, engine) in new[]
        {
            ("wait_stats", 11356020, service.EngineFor(MonitoredEngineKind.SqlServer)),
            ("pg_database_stats", 11356021, service.EngineFor(MonitoredEngineKind.Postgres)),
        })
        {
            var chunks = await GateStore.ChunksAsync(connection, table, ct);
            var inRange = chunks.Where(c => c.End > lower && c.Start <= now).Select(c => c.Name).ToHashSet();
            Assert.True(chunks.Count >= 30, $"{table}: the store holds {chunks.Count} chunks");
            Assert.True(inRange.Count is >= 1 and <= 4, $"{table}: {inRange.Count} chunks are in the range");
            Assert.Contains(chunks, c => c.Compressed);

            var bounded = await GateStore.ChunksNamedByPlanAsync(connection, engine.BoundedDataSpanSql, serverId, now, lower, bind: true, chunks.Select(c => c.Name), ct);
            Assert.True(inRange.SetEquals(bounded), $"{table}: the bounded probe names {bounded.Count} chunks, its range holds {inRange.Count}");

            /* The statement the gate ran before: no lower bound, so the plan names every chunk. */
            var unbounded = await GateStore.ChunksNamedByPlanAsync(connection, engine.DataSpanSql, serverId, now, null, bind: false, chunks.Select(c => c.Name), ct);
            Assert.True(chunks.Select(c => c.Name).ToHashSet().SetEquals(unbounded), $"{table}: the unbounded statement names {unbounded.Count} of {chunks.Count} chunks");
        }
    }

    /// <summary>
    /// A long window must not lengthen the gate's range: a cold backend loads each named chunk's catalog, so a 168 hour call's gate
    /// planned seven or eight chunks where the minimum plus one chunk needs two or three.
    /// </summary>
    [Fact]
    public async Task TheGateRange_OfAOneWeekWindow_NamesOnlyTheChunksOfTheFixedRange()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await GateStore.BuildAsync(scratch, ct);
        var now = LiveClock.Now();

        foreach (var (table, serverId) in new[] { ("wait_stats", 11356030), ("pg_database_stats", 11356031) })
        {
            await GateStore.SeedAsync(connection, table, serverId, now.AddDays(-14), now, 60, ct);
        }

        await GateStore.CompressOlderThanAsync(connection, now.AddDays(-2), ct);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var service = new DarlingAnalysisService(postgres);

        /* The range the gate reads: the minimum plus one chunk interval back from the window's end, spelled out here so the test
           holds the rule and not the helper. The window is a week. */
        var window = TimeSpan.FromHours(168);
        var fixedLower = now - TimeSpan.FromHours(service.MinimumDataHours) - TimeSpan.FromDays(TimescaleSupport.ChunkIntervalDays);
        var lower = now - DarlingAnalysisService.HistoryGateRange(service.MinimumDataHours);

        foreach (var (table, serverId, engine) in new[]
        {
            ("wait_stats", 11356030, service.EngineFor(MonitoredEngineKind.SqlServer)),
            ("pg_database_stats", 11356031, service.EngineFor(MonitoredEngineKind.Postgres)),
        })
        {
            var chunks = await GateStore.ChunksAsync(connection, table, ct);
            var inFixedRange = chunks.Where(c => c.End > fixedLower && c.Start <= now).Select(c => c.Name).ToHashSet();
            var inWindow = chunks.Where(c => c.End > now - window && c.Start <= now).Select(c => c.Name).ToHashSet();
            Assert.True(inFixedRange.Count is >= 2 and <= 3, $"{table}: {inFixedRange.Count} chunks are in the fixed range");
            Assert.True(inWindow.Count >= 7, $"{table}: {inWindow.Count} chunks are in the window");

            var named = await GateStore.ChunksNamedByPlanAsync(connection, engine.BoundedDataSpanSql, serverId, now, lower, bind: true, chunks.Select(c => c.Name), ct);
            Assert.True(inFixedRange.SetEquals(named), $"{table}: a one week window's gate plans {named.Count} chunks, the fixed range holds {inFixedRange.Count}");
        }
    }
}

/// <summary>The store and the seeds the #11356 tests and its timing harness share.</summary>
internal static class GateStore
{
    private static long _nextCollectionId = 1_135_600_000_000;

    internal sealed record ChunkInfo(string Name, DateTime Start, DateTime End, bool Compressed);

    /// <summary>A migrated store with TimescaleDB on and its tables as hypertables. Skips where the cluster has no TimescaleDB.</summary>
    internal static async Task<NpgsqlConnection> BuildAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #11356 tests need TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await ExecAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await ExecAsync(connection, "SET TIME ZONE 'UTC'", ct);
        return connection;
    }

    /// <summary>One row every <paramref name="stepMinutes"/> minutes from <paramref name="from"/> to <paramref name="to"/>, both ends included.</summary>
    internal static async Task SeedAsync(NpgsqlConnection connection, string table, int serverId, DateTime from, DateTime to, int stepMinutes, CancellationToken ct)
    {
        var column = table == "wait_stats" ? "wait_type, delta_wait_time_ms" : "database_name, xact_commit";
        var values = table == "wait_stats" ? "'SOS_SCHEDULER_YIELD', 5" : "'appdb', 5";
        var baseId = Interlocked.Add(ref _nextCollectionId, 10_000_000);
        await using var seed = new NpgsqlCommand($@"
INSERT INTO collect.{table} (collection_id, collection_time, server_id, server_name, {column})
SELECT $4 + row_number() OVER (), t, $3, 'history-gate-11356', {values}
FROM generate_series($1::timestamp, $2::timestamp, make_interval(mins => $5)) AS t", connection) { CommandTimeout = 300 };
        seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
        seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(to, DateTimeKind.Unspecified));
        seed.Parameters.AddWithValue(serverId);
        seed.Parameters.AddWithValue(baseId);
        seed.Parameters.AddWithValue(stepMinutes);
        await seed.ExecuteNonQueryAsync(ct);
    }

    internal static async Task CompressOlderThanAsync(NpgsqlConnection connection, DateTime olderThan, CancellationToken ct)
    {
        await TimescaleSupport.ApplyCompressionPolicyAsync(connection, null, ct);
        foreach (var table in new[] { "wait_stats", "pg_database_stats" })
        {
            await using var compress = new NpgsqlCommand(
                $"SELECT count(compress_chunk(c, if_not_compressed => true)) FROM show_chunks('collect.{table}', older_than => $1::timestamp) AS c", connection) { CommandTimeout = 300 };
            compress.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(olderThan, DateTimeKind.Unspecified));
            await compress.ExecuteNonQueryAsync(ct);
        }
    }

    /// <summary>The statement the gate ran before the bounded probe, on the same connection.</summary>
    internal static async Task<double> UnboundedHoursAsync(NpgsqlConnection connection, string sql, int serverId, DateTime windowEnd, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified));
        var value = await command.ExecuteScalarAsync(ct);
        return value is null or DBNull ? 0 : Convert.ToDouble(value, CultureInfo.InvariantCulture);
    }

    internal static async Task<List<ChunkInfo>> ChunksAsync(NpgsqlConnection connection, string table, CancellationToken ct)
    {
        var chunks = new List<ChunkInfo>();
        await using var command = new NpgsqlCommand(
            "SELECT chunk_name, range_start::timestamp, range_end::timestamp, is_compressed FROM timescaledb_information.chunks WHERE hypertable_schema = 'collect' AND hypertable_name = $1", connection);
        command.Parameters.AddWithValue(table);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            chunks.Add(new ChunkInfo(reader.GetString(0), reader.GetDateTime(1), reader.GetDateTime(2), reader.GetBoolean(3)));
        }

        return chunks;
    }

    /// <summary>
    /// The chunks an EXPLAIN of the statement names, run the way the gate runs it: with its parameters bound, and for the bounded probe
    /// after the plan-mode setting in the same batch. Only names the catalog lists as chunks of the table count.
    /// </summary>
    internal static async Task<HashSet<string>> ChunksNamedByPlanAsync(
        NpgsqlConnection connection, string sql, int serverId, DateTime windowEnd, DateTime? lower, bool bind, IEnumerable<string> chunkNames, CancellationToken ct)
    {
        await using var batch = new NpgsqlBatch(connection);
        if (bind)
        {
            batch.BatchCommands.Add(new NpgsqlBatchCommand(DarlingAnalysisService.BoundedProbePlanModeSql));
        }

        var explain = new NpgsqlBatchCommand("EXPLAIN (FORMAT JSON) " + sql);
        explain.Parameters.AddWithValue(serverId);
        explain.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified));
        if (lower is { } bound)
        {
            explain.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(bound, DateTimeKind.Unspecified));
        }

        batch.BatchCommands.Add(explain);
        await using var reader = await batch.ExecuteReaderAsync(ct);
        if (bind)
        {
            /* The plan-mode statement's one row comes first. */
            await reader.NextResultAsync(ct);
        }

        await reader.ReadAsync(ct);
        using var plan = JsonDocument.Parse(reader.GetString(0));
        var known = chunkNames.ToHashSet();
        var named = new HashSet<string>();
        Walk(plan.RootElement);
        return named;

        void Walk(JsonElement element)
        {
            switch (element.ValueKind)
            {
                case JsonValueKind.Object:
                    foreach (var property in element.EnumerateObject())
                    {
                        if (property.Name == "Relation Name" && property.Value.GetString() is { } name && known.Contains(name))
                        {
                            named.Add(name);
                        }

                        Walk(property.Value);
                    }

                    break;
                case JsonValueKind.Array:
                    foreach (var item in element.EnumerateArray())
                    {
                        Walk(item);
                    }

                    break;
            }
        }
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        await command.ExecuteNonQueryAsync(ct);
    }
}
