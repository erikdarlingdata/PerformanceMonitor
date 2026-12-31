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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10531: save_perfcast_projection on a migrated store with a fixed clock. A save at 1x reads back through get_saved_perfcast_projections
/// with its inputs, both metrics' hours, the CPU headroom row, the top consumers of every kind per hour of the week and its decision. A
/// projection that reaches the limit today crosses, a 2x ask is a what-if with no decision, a consumer read that throws or runs past its
/// deadline is saved with no rows and named, a failed child insert leaves no header, a name two servers answer to is refused, and the mcp
/// role saves only once the shipped grants are in.
/// #1776 own-store: each test mints its own scratch database through <see cref="ScratchPostgres"/>.
/// </summary>
[Collection("live-postgres")]
public sealed class PerfCastSaveProjectionLiveTests
{
    private const string Server = "darling-perfcast-save";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(Server);

    /// <summary>A second registration whose display name is the first one's stored name.</summary>
    private const string TwinServer = "darling-perfcast-save-twin";
    private static readonly int TwinId = ServerIdHelper.GetDeterministicHashCode(TwinServer);

    /* The clock: a Monday, 00:00 UTC. The lookback is the 14 days before it, two of every hour of the week. */
    private static readonly DateTime Now = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
    private const int LookbackDays = 14;
    private static readonly DateTime From = Now.AddDays(-LookbackDays);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task WithStoreAsync(
        Func<NpgsqlConnection, CancellationToken, Task> seed, Func<NpgsqlDataSource, string, CancellationToken, Task> body, string? roleToDrop = null)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the PerfCast save live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await EnsureRollupsAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, Server, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ($1, $2, 'h1')", ServerId, Server);
            await seed(connection, ct);
        }

        var bodySucceeded = false;
        try
        {
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(postgres, scratch.ConnectionString, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (owner, token) =>
            {
                if (roleToDrop is not null)
                {
                    await using var drop = new NpgsqlCommand($"DROP OWNED BY {roleToDrop}; DROP ROLE IF EXISTS {roleToDrop}", owner);
                    await drop.ExecuteNonQueryAsync(token);
                }
            });
        }
    }

    /* A store without TimescaleDB gets the perfmon baseline as a plain view at service start, so the scratch store gets the same view here.
       It builds none of the query, procedure and database CPU hourlies, so the consumer reads read their raw rows. */
    private static async Task EnsureRollupsAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await using var probe = new NpgsqlCommand("SELECT to_regclass('collect." + TimescaleSupport.PerfmonIntervalBaselineView + "') IS NULL", c);
        if (await probe.ExecuteScalarAsync(ct) is true)
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                TimescaleSupport.CreateBaselineFallbackViewSql(TimescaleSupport.PerfmonIntervalBaselineView, TimescaleSupport.CreatePerfmonIntervalBaselineSql));
        }
    }

    /// <summary>The hourly rollup <paramref name="createSql"/> builds, as a table holding the same select's rows, so a store without
    /// TimescaleDB holds the relation the consumer read names where TimescaleDB builds it.</summary>
    private static string MaterializedRollup(string createSql) =>
        createSql
            .Replace("CREATE MATERIALIZED VIEW IF NOT EXISTS", "CREATE TABLE", StringComparison.Ordinal)
            .Replace("WITH (timescaledb.continuous) AS", "AS", StringComparison.Ordinal)
            .Replace("WITH NO DATA", "", StringComparison.Ordinal)
            .Replace("time_bucket('1 hour', collection_time)", "date_trunc('hour', collection_time)", StringComparison.Ordinal);

    /// <summary>Minute CPU rows over the lookback at <paramref name="percentSql"/> (an expression of the minute t), other processes at 5%.</summary>
    private static Task CpuAsync(NpgsqlConnection c, CancellationToken ct, string percentSql) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            $@"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sample_time_utc, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT extract(epoch FROM t)::bigint / 60, t, $1, $2, t, t, {percentSql}, 5
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
            ServerId, Server, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(Now));

    /// <summary>8 CPUs every hour, and memory: 32768 MB ten days before the save, 65536 MB a day before, 131072 MB an hour after it.</summary>
    private static async Task CountsAndMemoryAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_scheduler_stats
    (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
     total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, runnable_percent)
SELECT extract(epoch FROM t)::bigint, t, $1, $2, 960, 8, 8, 0, 0, 20, 0, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t",
            ServerId, Server, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(Now));
        foreach (var (at, memory) in new[] { (Now.AddDays(-10), 32768L), (Now.AddDays(-1), 65536L), (Now.AddHours(1), 131072L) })
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, cpu_count, physical_memory_mb) VALUES ($1, $2, $3, $4, 'Developer Edition (64-bit)', 3, 8, $5)",
                (long)(at - DateTime.UnixEpoch).TotalSeconds, DarlingMcpTestData.Naive(at), ServerId, Server, memory);
        }
    }

    /// <summary>Hourly batch requests over the lookback at <paramref name="loadSql"/> per second (an expression of the hour t), one collection
    /// at half past each hour.</summary>
    private static Task LoadAsync(NpgsqlConnection c, CancellationToken ct, string loadSql) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            $@"INSERT INTO collect.perfmon_stats
    (collection_id, collection_time, server_id, server_name, object_name, counter_name, instance_name, cntr_value, delta_cntr_value, sample_interval_seconds)
SELECT extract(epoch FROM t)::bigint, t + interval '30 minutes', $1, $2, 'SQLServer:SQL Statistics', 'Batch Requests/sec', '', ({loadSql}) * 3600, ({loadSql}) * 3600, 3600
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t",
            ServerId, Server, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(Now));

    /// <summary>
    /// One collection at half past every hour of the lookback for each consumer source. Per hour: queries 0x..01 to 0x..06 at their number
    /// in CPU seconds, 0x..01 at 7 s split over two plans (so its hash is re-summed); 0x..01, 03 and 05 in db_odd, the rest in db_even;
    /// dbo.p_one in db_odd at 2 s and dbo.p_one in db_even at 1 s (one name in two databases, two consumers); SOS_SCHEDULER_YIELD at 500 ms, PAGEIOLATCH_SH (padded) at 300 ms and CXPACKET at 0;
    /// db_odd reading 3 MB and writing 1 MB, beside a row with no reads or writes and a row with no interval that are not counted; db_even
    /// at 500 MB and db_odd at a 50 MB file and a file of 100 MB plus the day of the month.
    /// </summary>
    private static async Task ConsumersAsync(NpgsqlConnection c, CancellationToken ct)
    {
        object[] window = [ServerId, Server, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(Now)];
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT extract(epoch FROM t)::bigint * 10 + p.n, t + interval '30 minutes', $1, $2, CASE WHEN p.q % 2 = 1 THEN 'db_odd' ELSE 'db_even' END,
       '0x' || lpad(p.q::text, 16, '0'), '0x0' || p.n::text, p.cpu, p.cpu, 10, 3600
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t
CROSS JOIN (VALUES (1, 1, 3500000), (1, 7, 3500000), (2, 2, 2000000), (3, 3, 3000000), (4, 4, 4000000), (5, 5, 5000000), (6, 6, 6000000)) AS p(q, n, cpu)",
            window);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT extract(epoch FROM t)::bigint * 10 + p.n, t + interval '30 minutes', $1, $2, p.d, p.s, p.o, '0x1' || p.n::text, p.cpu, p.cpu, 4, 3600
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t
CROSS JOIN (VALUES (1, 'db_odd', 'dbo', 'p_one', 2000000), (2, 'db_even', 'dbo', 'p_one', 1000000)) AS p(n, d, s, o, cpu)",
            window);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, sample_interval_seconds)
SELECT extract(epoch FROM t)::bigint * 10 + w.n, t + interval '30 minutes', $1, $2, w.wait_type, 3, w.ms, 3600
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t
CROSS JOIN (VALUES (1, 'SOS_SCHEDULER_YIELD', 500), (2, 'PAGEIOLATCH_SH  ', 300), (3, 'CXPACKET', 0)) AS w(n, wait_type, ms)",
            window);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, delta_reads, delta_writes, delta_read_bytes, delta_write_bytes, sample_interval_seconds)
SELECT extract(epoch FROM t)::bigint * 10 + f.n, t + interval '30 minutes', $1, $2, f.db, 'file_' || f.n::text, f.reads, f.writes, f.read_bytes, f.write_bytes, f.seconds
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t
CROSS JOIN (VALUES (1, 'db_odd', 10, 5, 3145728, 1048576, 3600), (2, 'db_even', 0, 0, 0, 0, 3600), (3, 'db_even', 10, 5, 104857600, 0, 0)) AS f(n, db, reads, writes, read_bytes, write_bytes, seconds)",
            window);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_type_desc, file_name, total_size_mb)
SELECT extract(epoch FROM t)::bigint * 10 + f.n, t + interval '30 minutes', $1, $2, f.db, f.n, 'ROWS', 'file_' || f.n::text,
       CASE WHEN f.n = 1 THEN 100 + extract(day FROM t)::int ELSE f.mb END
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t
CROSS JOIN (VALUES (1, 'db_odd', 0), (2, 'db_odd', 50), (3, 'db_even', 500)) AS f(n, db, mb)",
            window);
    }

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement;

    private static Task<string> SaveAsync(
        NpgsqlDataSource postgres, CancellationToken ct, double queriesMultiplier = 1.0, string? database = null,
        IReadOnlyList<PerfCastConsumerRead>? reads = null, string server = Server) =>
        DarlingMcpPerfCastSaveTools.SavePerfCastProjectionAsync(
            postgres, server, database, LookbackDays, 28, queriesMultiplier, null, Now, null, ct, reads);

    private static async Task<long> CountAsync(NpgsqlDataSource postgres, string table, CancellationToken ct)
    {
        await using var command = postgres.CreateCommand("SELECT count(*) FROM config." + table);
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    private static string Utc(DateTime at) => at.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);

    [Fact]
    public async Task ASaveAt1x_ReadsBackWithItsInputsHoursHeadroomConsumersAndDecision()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, "60");
            await CountsAndMemoryAsync(c, ct);
            await ConsumersAsync(c, ct);
        }, async (postgres, _, ct) =>
        {
            /* Before any save the list is empty, and says a projection appears only once save_perfcast_projection saves one. */
            var none = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, null, Now, ct));
            Assert.Equal("empty", none.GetProperty("status").GetString());
            Assert.Contains("only once save_perfcast_projection saves one", none.GetProperty("message").GetString(), StringComparison.Ordinal);

            JsonElement saved;
            try
            {
                ReadCaller.SetAmbientMcpCaller("claude-desktop 1.2.3");
                ReadCaller.SetAmbientMcpToken("named token ops");
                saved = Parse(await SaveAsync(postgres, ct, database: " db_odd "));
            }
            finally
            {
                ReadCaller.SetAmbientMcpToken(null);
                ReadCaller.SetAmbientMcpCaller(null);
            }

            Assert.Equal("saved", saved.GetProperty("status").GetString());
            var id = saved.GetProperty("projection_id").GetInt64();
            Assert.Equal(Now, saved.GetProperty("saved_at").GetDateTime().ToUniversalTime());
            Assert.Equal("mcp:named token ops, client says: claude-desktop 1.2.3", saved.GetProperty("saved_by").GetString());
            var rows = saved.GetProperty("rows");
            Assert.Equal(1, rows.GetProperty("perfcast_saved_projections").GetInt32());
            Assert.Equal(2 * 28 * 24, rows.GetProperty("perfcast_projection_hours").GetInt32());
            Assert.Equal(168 * 16, rows.GetProperty("perfcast_projection_consumers").GetInt32());
            Assert.Equal(1, rows.GetProperty("perfcast_projection_headroom").GetInt32());
            Assert.Equal("does not cross 80% CPU by 12-28 UTC", saved.GetProperty("decision").GetString());
            Assert.False(saved.GetProperty("what_if").GetBoolean());
            Assert.Equal(JsonValueKind.Null, saved.GetProperty("consumers_note").ValueKind);
            var cpu = saved.GetProperty("cpu");
            Assert.Equal("not_reached", cpu.GetProperty("state").GetString());
            Assert.Equal(60.0, cpu.GetProperty("today_use_percent").GetDouble(), 6);
            Assert.Equal(80.0, cpu.GetProperty("limit").GetProperty("value").GetDouble());

            /* get_saved_perfcast_projections reads it back. */
            var read = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, id, Now, ct));
            var projection = read.GetProperty("projection");
            Assert.Equal(id, projection.GetProperty("projection_id").GetInt64());
            Assert.Equal("mcp:named token ops, client says: claude-desktop 1.2.3", projection.GetProperty("saved_by").GetString());
            Assert.Equal("hour_of_week_median", projection.GetProperty("model").GetString());
            Assert.Equal(LookbackDays, projection.GetProperty("lookback_days").GetInt32());
            Assert.Equal(28, projection.GetProperty("lookahead_days").GetInt32());
            Assert.Equal(JsonValueKind.Null, projection.GetProperty("level_shift").ValueKind);
            Assert.Equal(1.0, projection.GetProperty("queries_multiplier").GetDouble());
            Assert.Equal(8, projection.GetProperty("cpu_count").GetInt32());
            Assert.Equal(65536L, projection.GetProperty("memory_mb").GetInt64());
            Assert.Equal("db_odd", projection.GetProperty("database").GetString());
            Assert.Equal(1.0, projection.GetProperty("multipliers").GetProperty("queries_requested").GetDouble());
            Assert.Equal(1.0, projection.GetProperty("multipliers").GetProperty("queries_applied").GetDouble());
            var detail = projection.GetProperty("detail");
            var decision = detail.GetProperty("decision");
            Assert.Equal("cpu_p95", decision.GetProperty("metric").GetString());
            Assert.Equal(80.0, decision.GetProperty("limit").GetDouble());
            Assert.False(decision.GetProperty("crosses").GetBoolean());
            Assert.Equal(Utc(Now.AddDays(28)), decision.GetProperty("by_utc").GetString());
            Assert.Equal(JsonValueKind.Null, decision.GetProperty("weekday").ValueKind);
            Assert.Equal("does not cross 80% CPU by 12-28 UTC", decision.GetProperty("sentence").GetString());
            Assert.False(detail.GetProperty("what_if").GetBoolean());
            Assert.True(detail.GetProperty("metrics").TryGetProperty("cpu_p95", out JsonElement _));
            Assert.True(detail.GetProperty("metrics").TryGetProperty("cpu_mean", out JsonElement _));
            Assert.Equal(2 * 28 * 24, read.GetProperty("hours_total").GetInt32());
            Assert.Equal(168 * 16, read.GetProperty("consumers_total").GetInt32());
            var headroom = Assert.Single(read.GetProperty("headroom").EnumerateArray());
            Assert.Equal("cpu", headroom.GetProperty("limit").GetString());
            Assert.Equal(60.0, headroom.GetProperty("today_use").GetDouble(), 6);
            Assert.Equal(80.0, headroom.GetProperty("limit_value").GetDouble());
            Assert.Equal(JsonValueKind.Null, headroom.GetProperty("reached_at_multiplier").ValueKind);
            Assert.Equal(JsonValueKind.Number, headroom.GetProperty("not_reached_up_to").ValueKind);
            Assert.Equal(JsonValueKind.Null, headroom.GetProperty("reached_on").ValueKind);

            /* Every row, from the store. */
            var full = await PerfCastSavedProjectionStore.GetAsync(postgres, ServerId, id, 30, ct);
            Assert.NotNull(full);
            var p95 = full.Hours.Where(h => h.Metric == "cpu_p95").ToList();
            var mean = full.Hours.Where(h => h.Metric == "cpu_mean").ToList();
            Assert.Equal(28 * 24, p95.Count);
            Assert.Equal(28 * 24, mean.Count);
            Assert.Equal(Now, p95.Min(h => h.HourStart).ToUniversalTime());
            Assert.Equal(Now.AddDays(28).AddHours(-1), p95.Max(h => h.HourStart).ToUniversalTime());
            Assert.All(p95, h => Assert.Equal(60.0, h.Point, 6));
            Assert.All(mean, h => Assert.True(h.Point == h.InnerLow && h.Point == h.InnerHigh && h.Point == h.OuterLow && h.Point == h.OuterHigh));

            var slots = full.Consumers.Select(k => k.HourStart.ToUniversalTime()).Distinct().OrderBy(t => t).ToList();
            Assert.Equal(168, slots.Count);
            Assert.Equal(Now, slots[0]);
            Assert.Equal(Now.AddHours(167), slots[^1]);

            /* Monday 00:00, the first hour of the lookahead, holds what the two Monday 00:00 hours of the lookback measured. */
            List<PerfCastProjectionConsumer> At(string kind) =>
                full.Consumers.Where(k => k.HourStart.ToUniversalTime() == Now && k.Kind == kind).OrderBy(k => k.Rank).ToList();
            var queries = At("query");
            Assert.Equal(new[] { "0x0000000000000001", "0x0000000000000006", "0x0000000000000005", "0x0000000000000004", "0x0000000000000003" }, queries.Select(q => q.Name));
            Assert.Equal(new[] { 1, 2, 3, 4, 5 }, queries.Select(q => q.Rank));
            Assert.Equal(14000.0, queries[0].Value, 6);
            Assert.Equal(14000.0 / 54000.0, queries[0].Share!.Value, 6);
            Assert.Equal(new[] { "db_odd.dbo.p_one", "db_even.dbo.p_one" }, At("procedure").Select(p => p.Name));
            Assert.Equal(4000.0, At("procedure")[0].Value, 6);
            Assert.Equal(new[] { ("db_odd", 30000.0), ("db_even", 24000.0) }, At("database_cpu").Select(d => (d.Name, Math.Round(d.Value, 6))));
            var io = Assert.Single(At("database_io"));
            Assert.Equal(("db_odd", 8.0), (io.Name, Math.Round(io.Value, 6)));
            Assert.Equal(new[] { ("db_even", 500.0), ("db_odd", 173.0) }, At("database_size").Select(d => (d.Name, Math.Round(d.Value, 6))));
            Assert.Equal(new[] { ("SOS_SCHEDULER_YIELD", 1000.0), ("PAGEIOLATCH_SH", 600.0) }, At("wait").Select(w => (w.Name, Math.Round(w.Value, 6))));
            var sqlserver = Assert.Single(At("sqlserver_cpu"));
            Assert.Equal(60.0, sqlserver.Value, 6);
            Assert.Equal(0.6, sqlserver.Share!.Value, 6);
            var other = Assert.Single(At("other_cpu"));
            Assert.Equal(5.0, other.Value, 6);
            Assert.Equal(0.05, other.Share!.Value, 6);
        });
    }

    /// <summary>
    /// #10640: the largest detail the save writes. The CPU count changes at every minute of the lookback's first 5 days (one
    /// cpu_scheduler_stats collection a minute, 4 and 8 CPUs by turns), the daily level steps from 20% to 60% a week before the save, far
    /// from any change, so the level step is found and left unresolved, and the 2x ask on a server with no load adds the multiplier's
    /// assumptions. Both get_saved_perfcast_projections answers, the list and the projection in full, stay inside the answer budget, and
    /// the detail lists the first and the newest changes with how many it leaves out.
    /// </summary>
    [Fact]
    public async Task ACpuCountThatChangesEveryMinute_KeepsTheListAndTheDetailInsideTheAnswerBudget()
    {
        var stepAt = Now.AddDays(-7);
        var changesTo = From.AddDays(5);
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, $"CASE WHEN t >= '{stepAt.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)}'::timestamp THEN 60 ELSE 20 END");
            await CountsAndMemoryAsync(c, ct);
            /* Half a minute past each minute, so no collection shares the hourly rows' times. The last collection of every hour is at 8 CPUs,
               the count of today, so the hours read as sampled. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.cpu_scheduler_stats
    (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
     total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, runnable_percent)
SELECT extract(epoch FROM t)::bigint, t, $1, $2, 960, 8, CASE WHEN (extract(epoch FROM t)::bigint / 60) % 2 = 0 THEN 4 ELSE 8 END, 0, 0, 20, 0, 0
FROM generate_series($3::timestamp + interval '30 seconds', $4::timestamp, interval '1 minute') AS t",
                ServerId, Server, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(changesTo));
            await ConsumersAsync(c, ct);
        }, async (postgres, _, ct) =>
        {
            var saved = Parse(await SaveAsync(postgres, ct, queriesMultiplier: 2.0));
            Assert.Equal("saved", saved.GetProperty("status").GetString());
            var id = saved.GetProperty("projection_id").GetInt64();

            var list = await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, null, Now, ct);
            var full = await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, id, Now, ct);
            Assert.InRange(System.Text.Encoding.UTF8.GetByteCount(list), 1, McpResponseBudget.DefaultBytes);
            Assert.InRange(System.Text.Encoding.UTF8.GetByteCount(full), 1, McpResponseBudget.DefaultBytes);

            var detail = Parse(full).GetProperty("projection").GetProperty("detail");
            Assert.Equal(JsonValueKind.Object, detail.GetProperty("level_step").ValueKind);
            Assert.Equal("unresolved", detail.GetProperty("level_step").GetProperty("treatment").GetString());
            var keys = detail.GetProperty("assumptions").EnumerateArray().Select(a => a.GetProperty("key").GetString()).ToList();
            Assert.Contains("level_step", keys);
            Assert.Contains("queries_multiplier_ignored", keys);
            const int listed = PerformanceMonitor.Analysis.PerfCast.CpuHeadroomEngine.MaxCpuCountChangesListed;
            var changes = detail.GetProperty("cpu_count_changes");
            Assert.Equal(listed, changes.GetArrayLength());
            Assert.StartsWith(From.AddSeconds(30).ToString("yyyy-MM-dd'T'HH:mm:ss", CultureInfo.InvariantCulture), changes[0].GetProperty("changed_at_utc").GetString(), StringComparison.Ordinal);
            var leftOut = detail.GetProperty("cpu_count_changes_left_out").GetInt32();
            Assert.True(leftOut > 7000, $"left out {leftOut}");
            Assert.EndsWith(
                string.Create(CultureInfo.InvariantCulture, $" {leftOut} CPU count changes between the first and the newest {listed - 1} are left out."),
                detail.GetProperty("cpu_count_sentence").GetString(), StringComparison.Ordinal);

            /* #13191: the live answer's step sentence is the page's, and next_call names the argument beside its values. */
            var answer = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, Server, as_of: Now.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture), cancellationToken: ct));
            var step = answer.GetProperty("cpu").GetProperty("level_step");
            Assert.DoesNotContain("since_step", step.GetProperty("sentence").GetString(), StringComparison.Ordinal);
            Assert.Contains("level_shift", step.GetProperty("next_call").GetString(), StringComparison.Ordinal);
            Assert.Equal(["since_step", "exclude", "keep_both"], step.GetProperty("choices").EnumerateArray().Select(v => v.GetString()));
            var chosen = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, Server, level_shift: "keep_both", as_of: Now.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture), cancellationToken: ct));
            Assert.Equal(JsonValueKind.Null, chosen.GetProperty("cpu").GetProperty("level_step").GetProperty("next_call").ValueKind);
        });
    }

    [Fact]
    public async Task WhereTheStoreHoldsTheHourlyRollups_TheConsumersReadThem_AndMatchTheRawRead()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, "60");
            await CountsAndMemoryAsync(c, ct);
            await ConsumersAsync(c, ct);
        }, async (postgres, connectionString, ct) =>
        {
            var raw = Parse(await SaveAsync(postgres, ct));
            Assert.Equal("saved", raw.GetProperty("status").GetString());

            /* The rollups materialized from the raw rows, then the raw rows deleted: only a read of the rollups can answer what the raw read did. */
            await using (var owner = new NpgsqlConnection(connectionString))
            {
                await owner.OpenAsync(ct);
                await DarlingMcpTestData.ExecAsync(owner, ct, MaterializedRollup(TimescaleSupport.CreateQueryStatsIoHourlySql));
                await DarlingMcpTestData.ExecAsync(owner, ct, MaterializedRollup(TimescaleSupport.CreateProcedureStatsIoHourlySql));
                await DarlingMcpTestData.ExecAsync(owner, ct, MaterializedRollup(TimescaleSupport.CreateQueryStatsDbIntervalHourlySql));
                await DarlingMcpTestData.ExecAsync(owner, ct, "DELETE FROM collect.query_stats");
                await DarlingMcpTestData.ExecAsync(owner, ct, "DELETE FROM collect.procedure_stats");
            }

            var viaRollups = Parse(await SaveAsync(postgres, ct));
            Assert.Equal("saved", viaRollups.GetProperty("status").GetString());
            Assert.Equal(168 * 16, viaRollups.GetProperty("rows").GetProperty("perfcast_projection_consumers").GetInt32());

            var (rawConsumers, rollupConsumers) = (
                await ConsumersOfAsync(postgres, raw.GetProperty("projection_id").GetInt64(), ct),
                await ConsumersOfAsync(postgres, viaRollups.GetProperty("projection_id").GetInt64(), ct));
            Assert.Equal(rawConsumers, rollupConsumers);
            Assert.Contains("query 0x0000000000000001 14000", rollupConsumers, StringComparison.Ordinal);
            Assert.Contains("procedure db_odd.dbo.p_one 4000", rollupConsumers, StringComparison.Ordinal);
            Assert.Contains("procedure db_even.dbo.p_one 2000", rollupConsumers, StringComparison.Ordinal);
            Assert.Contains("database_cpu db_odd 30000", rollupConsumers, StringComparison.Ordinal);
        });
    }

    /// <summary>The three hourlies the consumer reads stitch, materialized from the raw rows as tables, so a store without TimescaleDB holds them.</summary>
    private static readonly (string View, string Create)[] Hourlies =
    [
        (TimescaleSupport.QueryStatsIoHourlyView, TimescaleSupport.CreateQueryStatsIoHourlySql),
        (TimescaleSupport.ProcedureStatsIoHourlyView, TimescaleSupport.CreateProcedureStatsIoHourlySql),
        (TimescaleSupport.QueryStatsDbIntervalHourlyView, TimescaleSupport.CreateQueryStatsDbIntervalHourlySql),
    ];

    /// <summary>The consumer reads over a TimescaleDB store's coverage: every rollup present, the legacy hourlies empty, and the interval, io
    /// and per-database interval hourlies holding the buckets from <paramref name="floor"/> to below <paramref name="ceiling"/>.</summary>
    private static IReadOnlyList<PerfCastConsumerRead> ReadsOver(DateTime floor, DateTime ceiling)
    {
        string[] views =
        [
            TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView,
            TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView,
            TimescaleSupport.QueryStatsDbIntervalHourlyView,
        ];
        var coverage = new RollupCoverage(
            views.ToDictionary(v => v, _ => DarlingMcpTestData.Naive(floor), StringComparer.Ordinal),
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            RollupAvailability.All,
            views.ToDictionary(v => v, _ => DarlingMcpTestData.Naive(ceiling), StringComparer.Ordinal));
        return PerfCastConsumerReader.ReadsOver((_, _) => ValueTask.FromResult(coverage));
    }

    /// <summary>Saves once from the raw rows, then materializes the hourlies, keeps their buckets in [<paramref name="floor"/>,
    /// <paramref name="ceiling"/>) only, deletes the raw query and procedure rows in that span, and saves again over that coverage. Each row
    /// is then held by one source only, so the second save equals the first only when it reads the hourlies inside the span and raw outside it.</summary>
    private static async Task AssertTheStitchedSaveMatchesTheRawSaveAsync(DateTime floor, DateTime ceiling)
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, "60");
            await CountsAndMemoryAsync(c, ct);
            await ConsumersAsync(c, ct);
        }, async (postgres, connectionString, ct) =>
        {
            var raw = Parse(await SaveAsync(postgres, ct));
            Assert.Equal("saved", raw.GetProperty("status").GetString());

            await using (var owner = new NpgsqlConnection(connectionString))
            {
                await owner.OpenAsync(ct);
                foreach (var (view, create) in Hourlies)
                {
                    await DarlingMcpTestData.ExecAsync(owner, ct, MaterializedRollup(create));
                    await DarlingMcpTestData.ExecAsync(owner, ct,
                        $"DELETE FROM collect.{view} WHERE bucket < $1 OR bucket >= $2", DarlingMcpTestData.Naive(floor), DarlingMcpTestData.Naive(ceiling));
                }

                foreach (var table in new[] { "query_stats", "procedure_stats" })
                {
                    await DarlingMcpTestData.ExecAsync(owner, ct,
                        $"DELETE FROM collect.{table} WHERE collection_time >= $1 AND collection_time < $2", DarlingMcpTestData.Naive(floor), DarlingMcpTestData.Naive(ceiling));
                }
            }

            var stitched = Parse(await SaveAsync(postgres, ct, reads: ReadsOver(floor, ceiling)));
            Assert.Equal("saved", stitched.GetProperty("status").GetString());
            Assert.Equal(168 * 16, stitched.GetProperty("rows").GetProperty("perfcast_projection_consumers").GetInt32());

            var rawConsumers = await ConsumersOfAsync(postgres, raw.GetProperty("projection_id").GetInt64(), ct);
            Assert.Equal(rawConsumers, await ConsumersOfAsync(postgres, stitched.GetProperty("projection_id").GetInt64(), ct));
            Assert.Contains("query 0x0000000000000001 14000", rawConsumers, StringComparison.Ordinal);
        });
    }

    /// <summary>#10531: an hourly whose floor is a week after the lookback start. The first week's consumers come from the raw rows.</summary>
    [Fact]
    public Task AnHourlyYoungerThanTheLookback_ReadsTheWeeksBelowItsFloorFromRaw_AndMatchesTheRawRead() =>
        AssertTheStitchedSaveMatchesTheRawSaveAsync(From.AddDays(7), Now);

    /// <summary>#10531: an hourly whose refresh ceiling is six hours before the save. The newest hours' consumers come from the raw rows.</summary>
    [Fact]
    public Task AnHourlyBehindOnItsRefresh_ReadsTheHoursAboveItsCeilingFromRaw_AndMatchesTheRawRead() =>
        AssertTheStitchedSaveMatchesTheRawSaveAsync(From, Now.AddHours(-6));

    /// <summary>A projection's query, procedure and database_cpu consumers at the save's hour of the week, one line each in rank order.</summary>
    private static async Task<string> ConsumersOfAsync(NpgsqlDataSource postgres, long projectionId, CancellationToken ct)
    {
        await using var command = postgres.CreateCommand(
            @"SELECT kind || ' ' || name || ' ' || round(value::numeric, 3)::text || ' ' || coalesce(round(share::numeric, 6)::text, '-')
FROM config.perfcast_projection_consumers
WHERE projection_id = $1 AND kind IN ('query', 'procedure', 'database_cpu')
ORDER BY hour_start, kind, rank");
        command.Parameters.AddWithValue(projectionId);
        var lines = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            lines.Add(reader.GetString(0));
        }

        return string.Join("\n", lines);
    }

    [Fact]
    public async Task AProjectionThatReachesTheLimitToday_Crosses_OnItsFirstHourOverTheLimit()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, "90");
            await CountsAndMemoryAsync(c, ct);
        }, async (postgres, _, ct) =>
        {
            var saved = Parse(await SaveAsync(postgres, ct));
            Assert.Equal("saved", saved.GetProperty("status").GetString());
            Assert.Equal("reached_at_today", saved.GetProperty("cpu").GetProperty("state").GetString());
            Assert.False(saved.GetProperty("what_if").GetBoolean());
            var reachedAt = DateTime.Parse(
                saved.GetProperty("cpu").GetProperty("headroom").GetProperty("reached_at_utc").GetString()!, CultureInfo.InvariantCulture,
                DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal);
            Assert.InRange(reachedAt, Now, Now.AddDays(28));
            var weekday = reachedAt.DayOfWeek.ToString();
            var sentence = $"crosses 80% CPU on {weekday}s by {reachedAt.ToString("MM-dd", CultureInfo.InvariantCulture)} UTC";
            Assert.Equal(sentence, saved.GetProperty("decision").GetString());

            var read = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, saved.GetProperty("projection_id").GetInt64(), Now, ct));
            var decision = read.GetProperty("projection").GetProperty("detail").GetProperty("decision");
            Assert.True(decision.GetProperty("crosses").GetBoolean());
            Assert.Equal(Utc(reachedAt), decision.GetProperty("by_utc").GetString());
            Assert.Equal(weekday, decision.GetProperty("weekday").GetString());
            Assert.Equal(sentence, decision.GetProperty("sentence").GetString());
            var headroom = Assert.Single(read.GetProperty("headroom").EnumerateArray());
            Assert.Equal(1.0, headroom.GetProperty("reached_at_multiplier").GetDouble());
            Assert.Equal(JsonValueKind.Null, headroom.GetProperty("not_reached_up_to").ValueKind);
            Assert.Equal(reachedAt, headroom.GetProperty("reached_on").GetDateTime().ToUniversalTime());
        });
    }

    [Fact]
    public async Task AWhatIfAt2x_IsSavedWithTheMultiplierApplied_AndNoDecision()
    {
        /* CPU is 5 + 0.4 x batch requests/sec on every hour, batch requests 10/sec at midnight and 5 more each hour, with one hour at
           150/sec: the check passes, the two lookback weeks peak at 150 and 125, typically 137.5, so it offers up to 150 / 137.5 = 1.09x and a 2x
           ask is applied at 1.09x. */
        const string Spike = "t = '2026-11-25 23:00'::timestamp";
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, "CASE WHEN date_trunc('hour', t) = '2026-11-25 23:00'::timestamp THEN 65 ELSE 9 + 2 * extract(hour FROM t)::int END");
            await CountsAndMemoryAsync(c, ct);
            await LoadAsync(c, ct, $"CASE WHEN {Spike} THEN 150 ELSE 10 + 5 * extract(hour FROM t)::int END");
        }, async (postgres, _, ct) =>
        {
            var saved = Parse(await SaveAsync(postgres, ct, queriesMultiplier: 2.0));
            Assert.Equal("saved", saved.GetProperty("status").GetString());
            Assert.True(saved.GetProperty("what_if").GetBoolean());
            Assert.Equal(JsonValueKind.Null, saved.GetProperty("decision").ValueKind);

            var read = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, saved.GetProperty("projection_id").GetInt64(), Now, ct));
            var projection = read.GetProperty("projection");
            var applied = projection.GetProperty("queries_multiplier").GetDouble();
            Assert.Equal(1.09, applied, 6);
            Assert.Equal(2.0, projection.GetProperty("multipliers").GetProperty("queries_requested").GetDouble());
            Assert.Equal(1.09, projection.GetProperty("multipliers").GetProperty("queries_applied").GetDouble(), 6);
            var detail = projection.GetProperty("detail");
            Assert.True(detail.GetProperty("multiplier_check").GetProperty("passed").GetBoolean());
            // The 95th percentile is the mean on every hour, so its own fit holds and no part of its check failed (#10852).
            Assert.True(detail.GetProperty("multiplier_check").GetProperty("p95_fit_holds").GetBoolean());
            Assert.Equal(JsonValueKind.Null, detail.GetProperty("multiplier_check").GetProperty("p95_fit_failure").ValueKind);
            Assert.Equal(JsonValueKind.Null, detail.GetProperty("decision").ValueKind);
            Assert.True(detail.GetProperty("what_if").GetBoolean());
        });
    }

    [Fact]
    public async Task AFallingNinetyFifthPercentile_IsSavedWithTheSlopeAsThePartOfItsFitCheckThatFailed()
    {
        /* #10852: batch requests run 10 + 5h per second at hour h, 54 minutes at 5 + h% and 6 at 60 - h%, so the hourly mean (10.5 + 0.8h)
           rises 0.16 points per batch request/sec and holds, and the hourly 95th percentile (60 - h) falls 0.2 on a line that predicts its
           busiest hours. Its fit fails on its slope alone. */
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, "CASE WHEN extract(minute FROM t) < 54 THEN 5 + extract(hour FROM t)::int ELSE 60 - extract(hour FROM t)::int END");
            await CountsAndMemoryAsync(c, ct);
            await LoadAsync(c, ct, "10 + 5 * extract(hour FROM t)::int");
        }, async (postgres, _, ct) =>
        {
            var saved = Parse(await SaveAsync(postgres, ct));
            Assert.Equal("saved", saved.GetProperty("status").GetString());

            var read = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, saved.GetProperty("projection_id").GetInt64(), Now, ct));
            var check = read.GetProperty("projection").GetProperty("detail").GetProperty("multiplier_check");
            Assert.True(check.GetProperty("passed").GetBoolean(), check.ToString());
            Assert.False(check.GetProperty("p95_fit_holds").GetBoolean(), check.ToString());
            Assert.Equal("slope", check.GetProperty("p95_fit_failure").GetString());
        });
    }

    [Fact]
    public async Task AConsumerReadThatThrowsOrRunsPastItsDeadline_IsSavedWithNoRowsAndNamed_AndTheRestIsSaved()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, "60");
            await CountsAndMemoryAsync(c, ct);
            await ConsumersAsync(c, ct);
        }, async (postgres, _, ct) =>
        {
            var reads = PerfCastConsumerReader.Reads.Select(r => r.Kinds[0] switch
            {
                "wait" => new PerfCastConsumerRead(r.Kinds, (_, _, _, _, _, _) => throw new InvalidOperationException("the wait read failed")),
                "procedure" => new PerfCastConsumerRead(r.Kinds, async (_, _, _, _, _, token) =>
                {
                    await Task.Delay(Timeout.Infinite, token);
                    return [];
                }),
                _ => r,
            }).ToList();
            var saved = Parse(await SaveAsync(postgres, ct, reads: reads));
            Assert.Equal("saved", saved.GetProperty("status").GetString());
            var note = saved.GetProperty("consumers_note").GetString();
            Assert.NotNull(note);
            Assert.Contains("procedure", note, StringComparison.Ordinal);
            Assert.Contains("wait", note, StringComparison.Ordinal);
            Assert.Equal(168 * 12, saved.GetProperty("rows").GetProperty("perfcast_projection_consumers").GetInt32());

            var id = saved.GetProperty("projection_id").GetInt64();
            var read = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, id, Now, ct));
            Assert.Equal(note, read.GetProperty("projection").GetProperty("detail").GetProperty("consumers_note").GetString());
            var full = await PerfCastSavedProjectionStore.GetAsync(postgres, ServerId, id, 30, ct);
            Assert.NotNull(full);
            Assert.DoesNotContain(full.Consumers, k => k.Kind is "wait" or "procedure");
            Assert.Equal(
                new[] { "database_cpu", "database_io", "database_size", "other_cpu", "query", "sqlserver_cpu" },
                full.Consumers.Select(k => k.Kind).Distinct().Order(StringComparer.Ordinal));
        });
    }

    [Fact]
    public async Task AChildRowTheStoreRefuses_LeavesNoHeaderAndNoRows()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, "60");
            await CountsAndMemoryAsync(c, ct);
        }, async (postgres, _, ct) =>
        {
            IReadOnlyList<PerfCastConsumerRead> reads =
            [
                new(["query"], (_, _, _, _, _, _) => Task.FromResult<IReadOnlyList<PerfCastHourOfWeekConsumer>>(
                    [new PerfCastHourOfWeekConsumer(PerfCastConsumerReader.HourOfWeek(Now), "not_a_kind", 1, "x", 1.0, null)])),
            ];
            var failed = Parse(await SaveAsync(postgres, ct, reads: reads));
            Assert.Equal("error", failed.GetProperty("status").GetString());
            Assert.Contains("ck_perfcast_projection_consumers_kind", failed.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.Equal(0L, await CountAsync(postgres, "perfcast_saved_projections", ct));
            Assert.Equal(0L, await CountAsync(postgres, "perfcast_projection_hours", ct));
            Assert.Equal(0L, await CountAsync(postgres, "perfcast_projection_headroom", ct));
        });
    }

    [Fact]
    public async Task ANameTwoServersAnswerTo_IsRefused_AndNothingIsSaved()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, "60");
            await CountsAndMemoryAsync(c, ct);
            /* The twin's display name is the first server's stored name. A read lets the stored name win, a write refuses. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date) VALUES ($1, $2, $3, TRUE, 15, $4, $4)",
                TwinId, TwinServer, Server, DarlingMcpTestData.Naive(Now));
        }, async (postgres, _, ct) =>
        {
            var refused = await SaveAsync(postgres, ct);
            Assert.DoesNotContain("projection_id", refused, StringComparison.Ordinal);
            var message = Parse(refused).GetProperty("message").GetString();
            Assert.Contains("matches 2 monitored servers", message, StringComparison.Ordinal);
            Assert.Contains(TwinServer, message, StringComparison.Ordinal);
            Assert.Equal(0L, await CountAsync(postgres, "perfcast_saved_projections", ct));
        });
    }

    /// <summary>The shipped mcp INSERT grants on the four projection tables, lifted from the managed role SQL and pointed at
    /// <paramref name="role"/>.</summary>
    private static string SaveGrantsFor(string role)
    {
        var managed = DarlingManagedRoles.BuildProvisioningSql(
            ProvisioningTestSecrets.Admin, ProvisioningTestSecrets.Viewer, ProvisioningTestSecrets.Mcp, 15);
        var statements = System.Text.RegularExpressions.Regex.Matches(managed, @"(?m)^GRANT INSERT ON config\.perfcast_(?:saved_projections|projection_hours|projection_consumers|projection_headroom) TO mcp;")
            .Select(m => m.Value.Replace(" mcp;", " " + role + ";", StringComparison.Ordinal)).ToList();
        Assert.Equal(4, statements.Count);
        return string.Join("\n", statements);
    }

    [Fact]
    public async Task TheMcpRole_SavesOnlyWithTheShippedGrants()
    {
        var role = "mcp_perfcast_probe_" + Guid.NewGuid().ToString("N")[..8];
        /* A login role belongs to the whole cluster, so a run that cannot clean up must not leave a published password behind. */
        var rolePassword = Convert.ToHexString(System.Security.Cryptography.RandomNumberGenerator.GetBytes(16));
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, "60");
            await CountsAndMemoryAsync(c, ct);
            await ConsumersAsync(c, ct);
            /* What the mcp role reads with: SELECT on every collect and config relation. */
            await DarlingMcpTestData.ExecAsync(c, ct, $@"CREATE ROLE {role} LOGIN NOSUPERUSER PASSWORD '{rolePassword}';
GRANT USAGE ON SCHEMA config, collect TO {role};
GRANT SELECT ON ALL TABLES IN SCHEMA config TO {role};
GRANT SELECT ON ALL TABLES IN SCHEMA collect TO {role};");
        }, async (owner, connectionString, ct) =>
        {
            var roleString = new NpgsqlConnectionStringBuilder(connectionString) { Username = role, Password = rolePassword, Pooling = false }.ConnectionString;
            await using var asMcp = NpgsqlDataSource.Create(roleString);

            /* Before the shipped grants the role is refused, so the save below belongs to them. */
            var refused = Parse(await SaveAsync(asMcp, ct));
            Assert.Equal("error", refused.GetProperty("status").GetString());
            Assert.Contains("permission denied", refused.GetProperty("message").GetString(), StringComparison.OrdinalIgnoreCase);
            Assert.Equal(0L, await CountAsync(owner, "perfcast_saved_projections", ct));

            await using (var grant = owner.CreateCommand(SaveGrantsFor(role)))
            {
                await grant.ExecuteNonQueryAsync(ct);
            }

            var saved = Parse(await SaveAsync(asMcp, ct));
            Assert.Equal("saved", saved.GetProperty("status").GetString());
            Assert.Equal(1L, await CountAsync(owner, "perfcast_saved_projections", ct));
            Assert.Equal((long)(2 * 28 * 24), await CountAsync(owner, "perfcast_projection_hours", ct));
            Assert.Equal((long)(168 * 16), await CountAsync(owner, "perfcast_projection_consumers", ct));
            Assert.Equal(1L, await CountAsync(owner, "perfcast_projection_headroom", ct));
        }, roleToDrop: role);
    }
}
