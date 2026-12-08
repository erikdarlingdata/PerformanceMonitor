/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10534: the resize section of get_headroom_projection on a live scratch store, through the tool: a CPU count change from 8 to 16 in
/// the lookback gives resize_measured with two sides, each from its own hours. A resize read held past its deadline gives failed while
/// the CPU node, its headroom and the ceilings section still answer, a CPU count read held on its lock never fails the section, which
/// reads no counts of its own, a tripped guardrail makes the section low confidence, and a PostgreSQL target gives not_collected.
/// </summary>
[Collection("live-postgres")]
public sealed class HeadroomProjectionResizeLiveTests
{
    private const string BoxServer = "darling-headroom-resize-box";
    private const string PostgresServer = "darling-headroom-resize-pg";
    private static readonly int BoxId = ServerIdHelper.GetDeterministicHashCode(BoxServer);
    private static readonly int PostgresId = ServerIdHelper.GetDeterministicHashCode(PostgresServer);

    /* The clock: every read is anchored at as_of, never the wall clock. */
    private static readonly DateTime AsOf = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
    private static string AsOfText => AsOf.ToString("o", CultureInfo.InvariantCulture);
    private static readonly DateTime From = AsOf.AddDays(-21);

    /// <summary>The CPU count goes from 8 to 16 here, on the hour, 10 days into the lookback.</summary>
    private static readonly DateTime Switch = From.AddDays(10);

    private static async Task WithStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> seed, Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the headroom resize live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using (var probe = new NpgsqlCommand("SELECT to_regclass('collect." + TimescaleSupport.PerfmonIntervalBaselineView + "') IS NULL", connection))
        {
            if (await probe.ExecuteScalarAsync(ct) is true)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, TimescaleSupport.CreateBaselineFallbackViewSql(TimescaleSupport.PerfmonIntervalBaselineView, TimescaleSupport.CreatePerfmonIntervalBaselineSql));
            }
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, BoxId, BoxServer, ct);
        var bodySucceeded = false;
        try
        {
            await seed(connection, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>Minute CPU rows over the lookback, SQL Server at 60% before <see cref="Switch"/> and 30% from it, and the CPU count sampled
    /// each hour, 8 before it and 16 from it.</summary>
    private static async Task CpuAsync(NpgsqlConnection c, CancellationToken ct, int serverId, string server)
    {
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t, CASE WHEN t < $5 THEN 60 ELSE 30 END, 5
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
            serverId, server, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(AsOf), DarlingMcpTestData.Naive(Switch));
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_scheduler_stats
    (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
     total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, runnable_percent)
SELECT extract(epoch FROM t)::bigint * 10 + ($1::bigint % 10 + 10) % 10, t, $1, $2, 960, 8, CASE WHEN t < $5 THEN 8 ELSE 16 END, 0, 0, 20, 0, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t",
            serverId, server, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(AsOf), DarlingMcpTestData.Naive(Switch));
    }

    /// <summary>One query_stats row per lookback hour, collected at half past over the 60 minutes before it: 1,000 s of worker time and
    /// 10,000 executions before <see cref="Switch"/>, 1,100 s and 20,000 from it.</summary>
    private static Task QueriesAsync(NpgsqlConnection c, CancellationToken ct) => DarlingMcpTestData.ExecAsync(c, ct,
        @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT extract(epoch FROM t)::bigint * 10 + 1, t + interval '30 minutes', $1, $2, 'db', '0x01', '0x01',
       CASE WHEN t < $5 THEN 1000000000 ELSE 1100000000 END, 1000000000, CASE WHEN t < $5 THEN 10000 ELSE 20000 END, 3600
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t",
        BoxId, BoxServer, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(AsOf), DarlingMcpTestData.Naive(Switch));

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement;

    private static async Task<JsonElement> ProjectAsync(NpgsqlDataSource postgres, string server, CancellationToken ct)
    {
        var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, server, lookback_days: 21, as_of: AsOfText, cancellationToken: ct));
        Assert.False(root.TryGetProperty("status", out _), root.ToString());
        return root;
    }

    [Fact]
    public async Task ACpuCountChangeInTheLookback_GivesAResizeSectionWithTwoSides()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, BoxId, BoxServer);
            await QueriesAsync(c, ct);
        }, async (postgres, ct) =>
        {
            var resize = (await ProjectAsync(postgres, BoxServer, ct)).GetProperty("resize");
            Assert.Equal("resize_measured", resize.GetProperty("state").GetString());
            Assert.Equal(JsonValueKind.Null, resize.GetProperty("gap").ValueKind);
            Assert.Equal(JsonValueKind.Null, resize.GetProperty("gap_asked_at_multiplier").ValueKind);
            var measured = resize.GetProperty("resize");
            var before = measured.GetProperty("before");
            var after = measured.GetProperty("after");

            // Each side's figures are its own hours': 60% of 8 CPUs at 10,000 executions an hour, then 30% of 16 at 20,000.
            Assert.Equal(8, before.GetProperty("cpu_count").GetInt32());
            Assert.Equal(16, after.GetProperty("cpu_count").GetInt32());
            Assert.Equal(60.0, before.GetProperty("sqlserver_cpu_p95_percent_of_box").GetDouble());
            Assert.Equal(30.0, after.GetProperty("sqlserver_cpu_p95_percent_of_box").GetDouble());
            Assert.Equal(10000.0, before.GetProperty("executions_per_hour").GetDouble());
            Assert.Equal(20000.0, after.GetProperty("executions_per_hour").GetDouble());
            Assert.Equal(1000.0, before.GetProperty("query_cpu_seconds_per_hour").GetDouble());
            Assert.Equal(1100.0, after.GetProperty("query_cpu_seconds_per_hour").GetDouble());
            // #10836: the delta collected at half past the switch hour covers its last 30 minutes on 8 CPUs, so that hour is left out.
            Assert.Equal(Switch.AddHours(1).ToString("o", CultureInfo.InvariantCulture), after.GetProperty("window_start_utc").GetString());
            Assert.Equal(1, resize.GetProperty("hours_left_out").GetProperty("query_crosses_change").GetInt32());
            Assert.Equal(AsOf.ToString("o", CultureInfo.InvariantCulture), after.GetProperty("window_end_utc").GetString());
            Assert.Equal(From.ToString("o", CultureInfo.InvariantCulture), before.GetProperty("window_start_utc").GetString());
            Assert.StartsWith("CPU count went from 8 to 16", resize.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task AResizeReadHeldPastItsDeadline_IsFailed_AndTheCpuAndCeilingsStillAnswer()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, BoxId, BoxServer);
            await QueriesAsync(c, ct);
        }, async (postgres, ct) =>
        {
            /* Another session holds query_stats, so the resize read waits on its lock until its deadline. No other section reads
               query_stats here: no hour reaches the limit, so the ceilings section reads nothing. */
            await using var holder = await postgres.OpenConnectionAsync(ct);
            await using var tx = await holder.BeginTransactionAsync(ct);
            await using (var lockCommand = new NpgsqlCommand("LOCK TABLE collect.query_stats IN ACCESS EXCLUSIVE MODE", holder, tx))
            {
                await lockCommand.ExecuteNonQueryAsync(ct);
            }

            // Through the section at a 1 s deadline.
            var answer = await DarlingMcpHeadroomTools.ComputeProjectionAsync(postgres, BoxServer, 21, 28, 1.0, null, AsOfText, NameClash.StoredNameWins, ct);
            var computed = Assert.IsType<DarlingMcpHeadroomTools.HeadroomComputation>(answer.Computation);
            var section = await DarlingMcpHeadroomResizeSection.ReadSectionAsync(
                postgres, BoxId, BoxServer, computed.WindowEnd, 21, computed.Request, computed.Projection, 1, null, ct);
            Assert.Null(section.Result);
            var node = JsonSerializer.SerializeToElement(section.Node, McpHelpers.JsonOptions);
            Assert.Equal("failed", node.GetProperty("state").GetString());
            Assert.Equal("The resize read timed out after 1 s, so no resize or cores gap is given. The CPU answer is complete.", node.GetProperty("sentence").GetString());

            // Through the tool, at the section's own deadline: the rest of the answer is complete.
            var root = await ProjectAsync(postgres, BoxServer, ct);
            var resize = root.GetProperty("resize");
            Assert.Equal("failed", resize.GetProperty("state").GetString());
            Assert.Equal(string.Create(CultureInfo.InvariantCulture, $"The resize read timed out after {DarlingMcpHeadroomResizeSection.ReadSeconds} s, so no resize or cores gap is given. The CPU answer is complete."), resize.GetProperty("sentence").GetString());
            Assert.Equal(JsonValueKind.Null, resize.GetProperty("resize").ValueKind);
            var cpu = root.GetProperty("cpu");
            Assert.Equal(16, cpu.GetProperty("today_cpu_count").GetInt32());
            Assert.False(string.IsNullOrEmpty(cpu.GetProperty("headroom").GetProperty("state").GetString()));
            Assert.Equal("nothing_to_recommend", root.GetProperty("ceilings").GetProperty("state").GetString());
            await tx.RollbackAsync(ct);

            using var cancelled = new CancellationTokenSource();
            await cancelled.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => DarlingMcpHeadroomResizeSection.ReadSectionAsync(
                postgres, BoxId, BoxServer, computed.WindowEnd, 21, computed.Request, computed.Projection, 30, null, cancelled.Token));
        });
    }

    [Fact]
    public async Task ACpuCountReadHeldOnItsLock_NeverFailsTheSection()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, BoxId, BoxServer);
            await QueriesAsync(c, ct);
        }, async (postgres, ct) =>
        {
            var answer = await DarlingMcpHeadroomTools.ComputeProjectionAsync(postgres, BoxServer, 21, 28, 1.0, null, AsOfText, NameClash.StoredNameWins, ct);
            var computed = Assert.IsType<DarlingMcpHeadroomTools.HeadroomComputation>(answer.Computation);

            /* Another session holds the CPU count samples. The section places its hours on the projection request's counts, so it reads
               none of its own and answers at a 1 s deadline. */
            await using var holder = await postgres.OpenConnectionAsync(ct);
            await using var tx = await holder.BeginTransactionAsync(ct);
            await using (var lockCommand = new NpgsqlCommand("LOCK TABLE collect.cpu_scheduler_stats, collect.server_properties IN ACCESS EXCLUSIVE MODE", holder, tx))
            {
                await lockCommand.ExecuteNonQueryAsync(ct);
            }

            var section = await DarlingMcpHeadroomResizeSection.ReadSectionAsync(
                postgres, BoxId, BoxServer, computed.WindowEnd, 21, computed.Request, computed.Projection, 1, null, ct);
            var node = JsonSerializer.SerializeToElement(section.Node, McpHelpers.JsonOptions);
            Assert.Equal("resize_measured", node.GetProperty("state").GetString());
            Assert.Equal(16, node.GetProperty("resize").GetProperty("after").GetProperty("cpu_count").GetInt32());
            await tx.RollbackAsync(ct);
        });
    }

    [Fact]
    public async Task ZzDiagColdSectionTiming()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, BoxId, BoxServer);
            await QueriesAsync(c, ct);
        }, async (postgres, ct) =>
        {
            var answer = await DarlingMcpHeadroomTools.ComputeProjectionAsync(postgres, BoxServer, 21, 28, 1.0, null, AsOfText, NameClash.StoredNameWins, ct);
            var computed = Assert.IsType<DarlingMcpHeadroomTools.HeadroomComputation>(answer.Computation);
            await using var holder = await postgres.OpenConnectionAsync(ct);
            await using var tx = await holder.BeginTransactionAsync(ct);
            await using (var lockCommand = new NpgsqlCommand("LOCK TABLE collect.cpu_scheduler_stats, collect.server_properties IN ACCESS EXCLUSIVE MODE", holder, tx))
            {
                await lockCommand.ExecuteNonQueryAsync(ct);
            }

            var log = new CapturingTestLogger();
            var sw = System.Diagnostics.Stopwatch.StartNew();
            var first = await DarlingMcpHeadroomResizeSection.ReadSectionAsync(postgres, BoxId, BoxServer, computed.WindowEnd, 21, computed.Request, computed.Projection, 30, log, ct);
            var coldMs = sw.ElapsedMilliseconds;
            sw.Restart();
            var second = await DarlingMcpHeadroomResizeSection.ReadSectionAsync(postgres, BoxId, BoxServer, computed.WindowEnd, 21, computed.Request, computed.Projection, 30, log, ct);
            var warmMs = sw.ElapsedMilliseconds;
            await tx.RollbackAsync(ct);
            Assert.Fail($"DIAG cold {coldMs} ms, warm {warmMs} ms, state {JsonSerializer.SerializeToElement(first.Node, McpHelpers.JsonOptions).GetProperty("state").GetString()}, log {log.Joined}");
        });
    }

    /* #10531: a flat 10% server on 8 CPUs over 14 days, with a saved projection whose 80% band (40 to 48.5) its next five hours miss by far
       more than the tolerance. As of after the check pass the guardrail is tripped and the CPU answer is low confidence, and so is the resize
       section. As of the save no check is known yet and neither is. */
    [Fact]
    public async Task ATrippedGuardrail_MakesTheResizeSectionLowConfidence_AsItMakesTheCpuAnswer()
    {
        var saveAt = AsOf;
        var afterPass = saveAt.AddHours(7);
        await WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(c, ct, "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ($1, $2, 'h1')", BoxId, BoxServer);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t, 10, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
                BoxId, BoxServer, DarlingMcpTestData.Naive(saveAt.AddDays(-14)), DarlingMcpTestData.Naive(afterPass));
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.cpu_scheduler_stats
    (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
     total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, runnable_percent)
SELECT extract(epoch FROM t)::bigint * 10 + ($1::bigint % 10 + 10) % 10, t, $1, $2, 960, 8, 8, 0, 0, 20, 0, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t",
                BoxId, BoxServer, DarlingMcpTestData.Naive(saveAt.AddDays(-14)), DarlingMcpTestData.Naive(saveAt.AddHours(8)));
        }, async (postgres, ct) =>
        {
            const string detail = "{\"cpu_count_changes\": [], \"decision\": {\"metric\": \"cpu_p95\", \"limit\": 80, \"crosses\": false, \"by_utc\": \"2026-12-20T00:00:00Z\", \"weekday\": \"Sunday\", \"sentence\": \"test decision\"}}";
            await PerfCastSavedProjectionStore.SaveAsync(
                postgres, BoxId, saveAt, "mcp:test",
                new PerfCastProjectionInputs("hour_of_week_median", 28, 28, "keep_both", 1, 8, 65536, Detail: detail),
                Enumerable.Range(0, 5).Select(i => new PerfCastProjectionHour("cpu_p95", saveAt.AddHours(i), 44.25, 40, 48.5, 30, 58.5)).ToList(),
                [], [], 30, ct);
            var pass = await PerfCastProjectionCheckStore.RunPassAsync(
                postgres, afterPass, PerfCastProjectionCheckRules.DefaultToleranceCpuPoints, TimeSpan.FromSeconds(60), TimeProvider.System, NullLogger.Instance, ct);
            Assert.Equal(5, pass.Missed);

            async Task<JsonElement> AtAsync(DateTime asOf) => Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(
                postgres, BoxServer, lookback_days: 14, as_of: asOf.ToString("o", CultureInfo.InvariantCulture), cancellationToken: ct));

            var tripped = await AtAsync(afterPass);
            Assert.True(tripped.GetProperty("cpu").GetProperty("guardrail").GetProperty("tripped").GetBoolean());
            Assert.True(tripped.GetProperty("cpu").GetProperty("low_confidence").GetBoolean());
            var resize = tripped.GetProperty("resize");
            Assert.Equal(ResizeEngine.StateNoGap, resize.GetProperty("state").GetString());
            Assert.True(resize.GetProperty("low_confidence").GetBoolean(), resize.ToString());

            var clear = await AtAsync(saveAt);
            Assert.False(clear.GetProperty("cpu").GetProperty("guardrail").GetProperty("tripped").GetBoolean());
            Assert.False(clear.GetProperty("cpu").GetProperty("low_confidence").GetBoolean());
            Assert.Equal(ResizeEngine.StateNoGap, clear.GetProperty("resize").GetProperty("state").GetString());
            Assert.False(clear.GetProperty("resize").GetProperty("low_confidence").GetBoolean(), clear.GetProperty("resize").ToString());
        });
    }

    [Fact]
    public async Task APostgreSqlTargetIsNotCollected()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.RegisterServerAsync(c, PostgresId, PostgresServer, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", PostgresId);
            await CpuAsync(c, ct, PostgresId, PostgresServer);
        }, async (postgres, ct) =>
        {
            var resize = (await ProjectAsync(postgres, PostgresServer, ct)).GetProperty("resize");
            Assert.Equal("not_collected", resize.GetProperty("state").GetString());
            Assert.StartsWith(PostgresServer + " runs ", resize.GetProperty("sentence").GetString(), StringComparison.Ordinal);
            Assert.Equal(JsonValueKind.Null, resize.GetProperty("resize").ValueKind);
        });
    }
}
