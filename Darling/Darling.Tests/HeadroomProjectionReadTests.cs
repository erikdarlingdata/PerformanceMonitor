/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#10524: the CPU count rule the headroom read applies, CpuAttribution's, with no store.</summary>
public sealed class HeadroomCpuCountRuleTests
{
    private static readonly DateTime At = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);

    [Fact]
    public void AzureSqlDatabaseUsesItsVcoresNotTheSchedulersItCanSee()
    {
        var (counts, source) = DarlingHeadroomReader.ApplyCountRule(new[] { (At, 16), (At.AddHours(1), 16) }, 5, 4);

        Assert.Equal("vcore_count", source);
        Assert.All(counts, c => Assert.Equal(4, c.CpuCount));
        Assert.Equal(2, counts.Count);
    }

    [Fact]
    public void DtuObjectiveOrElasticPoolHasNoCount()
    {
        var (counts, source) = DarlingHeadroomReader.ApplyCountRule(new[] { (At, 16) }, 5, null);

        Assert.Empty(counts);
        Assert.Null(source);
    }

    [Fact]
    public void BoxedServerUsesTheStoredCpuCount()
    {
        var (counts, source) = DarlingHeadroomReader.ApplyCountRule(new[] { (At, 8), (At.AddDays(1), 16) }, 3, 4);

        Assert.Equal("cpu_count", source);
        Assert.Equal(new[] { 8, 16 }, counts.Select(c => c.CpuCount).ToArray());
    }
}

/// <summary>
/// #10524: <c>get_headroom_projection</c> and <see cref="DarlingHeadroomReader"/> over a real store: hours from minute rows, one CPU
/// count per collection, the Azure vCore count and the DTU-model answer, load rows with no interval skipped and stated, a store with
/// no load source, every projected hour on include_hours, and a PostgreSQL target's answer.
/// </summary>
[Collection("live-postgres")]
public sealed class HeadroomProjectionReadLiveTests
{
    private const string BoxServer = "darling-headroom-box";
    private const string AzureServer = "darling-headroom-azure";
    private const string PostgresServer = "darling-headroom-pg";
    private static readonly int BoxId = ServerIdHelper.GetDeterministicHashCode(BoxServer);
    private static readonly int AzureId = ServerIdHelper.GetDeterministicHashCode(AzureServer);
    private static readonly int PostgresId = ServerIdHelper.GetDeterministicHashCode(PostgresServer);

    /* The clock: every read is anchored at as_of, never the wall clock. */
    private static readonly DateTime AsOf = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
    private static string AsOfText => AsOf.ToString("o", CultureInfo.InvariantCulture);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task WithStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> seed, Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the headroom read live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await EnsureLoadSourceAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, BoxId, BoxServer, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, AzureId, AzureServer, ct);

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

    /* A store without TimescaleDB gets the baseline as a plain view at service start, so the scratch store gets the same view here. */
    private static async Task EnsureLoadSourceAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await using var probe = new NpgsqlCommand("SELECT to_regclass('collect." + TimescaleSupport.PerfmonIntervalBaselineView + "') IS NULL", c);
        if (await probe.ExecuteScalarAsync(ct) is true)
        {
            await DarlingMcpTestData.ExecAsync(c, ct, TimescaleSupport.CreateBaselineFallbackViewSql(TimescaleSupport.PerfmonIntervalBaselineView, TimescaleSupport.CreatePerfmonIntervalBaselineSql));
        }
    }

    /// <summary>Minute CPU rows from <paramref name="from"/> to <paramref name="to"/>, one per minute at <paramref name="percent"/>.</summary>
    private static Task MinutesAsync(NpgsqlConnection c, CancellationToken ct, int serverId, string server, DateTime from, DateTime to, int percent) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t, $5, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
            serverId, server, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(to), percent);

    /// <summary>CPU count rows every hour, two rows per collection (a pre-#5710 split), the higher one the count.</summary>
    private static Task CountsAsync(NpgsqlConnection c, CancellationToken ct, int serverId, string server, DateTime from, DateTime to, int cpuCount) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_scheduler_stats
    (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
     total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, runnable_percent)
SELECT extract(epoch FROM t)::bigint * 10 + part, t, $1, $2, 960, $5, CASE WHEN part = 0 THEN $5 ELSE 1 END, 0, 0, 20, 0, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t
CROSS JOIN (VALUES (0), (1)) AS p(part)",
            serverId, server, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(to), cpuCount);

    private static Task PerfmonAsync(NpgsqlConnection c, CancellationToken ct, int serverId, string server, DateTime at, long delta, int? interval) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.perfmon_stats
    (collection_id, collection_time, server_id, server_name, object_name, counter_name, instance_name, cntr_value, delta_cntr_value, sample_interval_seconds)
VALUES ($1, $2, $3, $4, 'SQLServer:SQL Statistics', 'Batch Requests/sec', '', $5, $5, $6)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId, server, delta, (object?)interval ?? DBNull.Value);

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement;

    [Fact]
    public async Task MinuteRowsBecomeCountedHoursInTodaysBoxWithOneCountPerCollectionAndNullIntervalsSkipped()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, 60);
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
            /* One load hour with a measured collection and one with no interval: the second is skipped and counted. */
            await PerfmonAsync(c, ct, BoxId, BoxServer, AsOf.AddHours(-3).AddMinutes(10), 6000, 60);
            await PerfmonAsync(c, ct, BoxId, BoxServer, AsOf.AddHours(-3).AddMinutes(20), 3000, null);
        }, async (postgres, ct) =>
        {
            var read = await DarlingHeadroomReader.ReadAsync(postgres, BoxId, from, AsOf, 30, ct);
            Assert.Equal(14 * 24, read.CpuHours.Count);
            Assert.All(read.CpuHours, h => Assert.Equal(60, h.SampledMinutes));
            Assert.All(read.CpuHours, h => Assert.Equal(60.0, h.P95Percent, 6));
            Assert.Equal(14 * 24, read.CpuCounts.Count);
            Assert.All(read.CpuCounts, s => Assert.Equal(8, s.CpuCount));
            Assert.Equal("cpu_count", read.CpuCountSource);
            Assert.Equal(1, read.LoadHoursWithoutInterval);
            Assert.Equal(100.0, Assert.Single(read.LoadHours).BatchRequestsPerSecond, 6);

            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var cpu = root.GetProperty("cpu");
            Assert.Equal(8, cpu.GetProperty("today_cpu_count").GetInt32());
            Assert.Equal("cpu_count", cpu.GetProperty("cpu_count_source").GetString());
            Assert.Equal(336, cpu.GetProperty("counted_hours").GetInt32());
            Assert.Equal("not_reached", cpu.GetProperty("state").GetString());
            Assert.True(cpu.GetProperty("band_measured").GetBoolean());
            Assert.Equal(80.0, cpu.GetProperty("limit").GetProperty("value").GetDouble());
            var days = cpu.GetProperty("days").EnumerateArray().ToList();
            Assert.Equal(28, days.Count);
            Assert.All(days, d => Assert.Equal(60.0, d.GetProperty("peak").GetProperty("projected_p95").GetDouble(), 2));
            Assert.Equal(JsonValueKind.Null, cpu.GetProperty("hours").ValueKind);
            Assert.Contains(cpu.GetProperty("assumptions").EnumerateArray(), a => a.GetProperty("key").GetString() == "load_without_interval");
            Assert.Equal(JsonValueKind.Null, root.GetProperty("storage").ValueKind);
            Assert.Contains("projection, not a forecast of plan changes", root.GetProperty("note").GetString(), StringComparison.OrdinalIgnoreCase);
        });
    }

    [Fact]
    public async Task AzureSqlDatabaseIsProjectedInItsVcoresNotItsSchedulerCount()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, AzureId, AzureServer, from, AsOf, 50);
            await CountsAsync(c, ct, AzureId, AzureServer, from, AsOf, 16);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, cpu_count, vcore_count) VALUES ($1, $2, $3, $4, 'SQL Azure', 5, 16, 4)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-1)), AzureId, AzureServer);
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, AzureServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            var cpu = root.GetProperty("cpu");
            Assert.Equal(4, cpu.GetProperty("today_cpu_count").GetInt32());
            Assert.Equal("vcore_count", cpu.GetProperty("cpu_count_source").GetString());
            Assert.Contains(cpu.GetProperty("assumptions").EnumerateArray(), a => a.GetProperty("key").GetString() == "cpu_count_source");
        });
    }

    [Fact]
    public async Task IncludeHoursAddsEveryProjectedHourBesideTheDailyPeaks()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, 60);
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, lookahead_days: 3, include_hours: true, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var cpu = root.GetProperty("cpu");
            Assert.True(cpu.GetProperty("band_measured").GetBoolean());
            var hours = cpu.GetProperty("hours").EnumerateArray().ToList();
            Assert.Equal(3 * 24, hours.Count);
            for (int i = 0; i < hours.Count; i++)
            {
                Assert.Equal(AsOf.AddHours(i), hours[i].GetProperty("hour_utc").GetDateTime().ToUniversalTime());
                Assert.Equal(60.0, hours[i].GetProperty("projected_p95").GetDouble(), 2);
                Assert.Equal(JsonValueKind.Number, hours[i].GetProperty("lower_95").ValueKind);
                Assert.Equal(JsonValueKind.Number, hours[i].GetProperty("upper_95").ValueKind);
                Assert.False(hours[i].GetProperty("beyond_measured_load").GetBoolean());
            }

            /* Each day's peak hour is one of the hours listed. */
            var days = cpu.GetProperty("days").EnumerateArray().ToList();
            Assert.Equal(3, days.Count);
            var listed = hours.Select(h => h.GetProperty("hour_utc").GetString()).ToHashSet(StringComparer.Ordinal);
            Assert.All(days, d => Assert.Contains(d.GetProperty("peak").GetProperty("hour_utc").GetString(), listed));

            var daysOnly = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, lookahead_days: 3, as_of: AsOfText, cancellationToken: ct)).GetProperty("cpu");
            Assert.Equal(JsonValueKind.Null, daysOnly.GetProperty("hours").ValueKind);
            Assert.Equal(3, daysOnly.GetProperty("days").GetArrayLength());
        });
    }

    [Fact]
    public async Task StoreWithNoBaselineViewAnswersCpuWithoutTheMultiplier()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, 60);
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
            await PerfmonAsync(c, ct, BoxId, BoxServer, AsOf.AddHours(-3).AddMinutes(10), 6000, 60);
            await DropLoadSourceAsync(c, ct);
        }, async (postgres, ct) =>
        {
            var read = await DarlingHeadroomReader.ReadAsync(postgres, BoxId, from, AsOf, 30, ct);
            Assert.True(read.LoadSourceMissing);
            Assert.Empty(read.LoadHours);
            Assert.Equal(14 * 24, read.CpuHours.Count);

            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, queries_multiplier: 1.5, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var cpu = root.GetProperty("cpu");
            Assert.Equal("not_reached", cpu.GetProperty("state").GetString());
            Assert.Equal(1.0, cpu.GetProperty("queries_multiplier_applied").GetDouble());
            Assert.False(cpu.GetProperty("multiplier_check").GetProperty("passed").GetBoolean());
            Assert.Contains(cpu.GetProperty("assumptions").EnumerateArray(), a => a.GetProperty("key").GetString() == "load_source_missing");
        });
    }

    [Fact]
    public async Task DtuModelAzureDatabaseUsesCpuPercentAsSampledAndSaysWhy()
    {
        const string dtuServer = "darling-headroom-dtu";
        int dtuId = ServerIdHelper.GetDeterministicHashCode(dtuServer);
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.RegisterServerAsync(c, dtuId, dtuServer, ct);
            await MinutesAsync(c, ct, dtuId, dtuServer, from, AsOf, 50);
            await CountsAsync(c, ct, dtuId, dtuServer, from, AsOf, 16);
            /* A DTU-model objective names no vCores. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, cpu_count, vcore_count) VALUES ($1, $2, $3, $4, 'SQL Azure', 5, 16, NULL)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-1)), dtuId, dtuServer);
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, dtuServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var cpu = root.GetProperty("cpu");
            Assert.Equal(JsonValueKind.Null, cpu.GetProperty("today_cpu_count").ValueKind);
            Assert.Equal(JsonValueKind.Null, cpu.GetProperty("cpu_count_source").ValueKind);
            var assumptions = cpu.GetProperty("assumptions").EnumerateArray().ToList();
            var source = Assert.Single(assumptions, a => a.GetProperty("key").GetString() == "cpu_count_source");
            Assert.Equal("The service objective names no vCores (a DTU-model objective or an elastic pool), so no CPU count applies.", source.GetProperty("sentence").GetString());
            Assert.Contains(assumptions, a => a.GetProperty("key").GetString() == "cores_used" && a.GetProperty("sentence").GetString()!.Contains("CPU percent is used as it was sampled", StringComparison.Ordinal));
            Assert.All(cpu.GetProperty("days").EnumerateArray(), d => Assert.Equal(50.0, d.GetProperty("peak").GetProperty("projected_p95").GetDouble(), 2));
        });
    }

    /* Drops the hourly Batch Requests/sec source, a plain view or a continuous aggregate, as on a store whose baseline supply was never set up. */
    private static async Task DropLoadSourceAsync(NpgsqlConnection c, CancellationToken ct)
    {
        const string view = "collect." + TimescaleSupport.PerfmonIntervalBaselineView;
        try
        {
            await DarlingMcpTestData.ExecAsync(c, ct, "DROP VIEW IF EXISTS " + view + " CASCADE");
        }
        catch (PostgresException)
        {
            await DarlingMcpTestData.ExecAsync(c, ct, "DROP MATERIALIZED VIEW IF EXISTS " + view + " CASCADE");
        }

        await using var probe = new NpgsqlCommand("SELECT to_regclass('" + view + "') IS NULL", c);
        Assert.True(await probe.ExecuteScalarAsync(ct) is true, view + " is still present");
    }

    [Fact]
    public async Task PostgreSqlTargetAnswersNotCollected()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.RegisterServerAsync(c, PostgresId, PostgresServer, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", PostgresId);
        }, async (postgres, ct) =>
        {
            var json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, PostgresServer, as_of: AsOfText, cancellationToken: ct);
            Assert.Equal("not_collected", DarlingMcpTestData.StatusOf(json));
        });
    }

    [Fact]
    public async Task InvalidLevelShiftIsRefused()
    {
        await WithStoreAsync(static (_, _) => Task.CompletedTask, async (postgres, ct) =>
        {
            var json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, level_shift: "sideways", as_of: AsOfText, cancellationToken: ct);
            Assert.Equal("invalid", DarlingMcpTestData.StatusOf(json));
        });
    }

    /// <summary>
    /// The read's time on a store sized like a large one: 28 days of minute CPU and per-minute CPU counts for the target and for 30 other
    /// servers. Runs only when HEADROOM_TIMING_OUT names a file, and writes the measured read time there. It asserts the answer, never a
    /// time.
    /// </summary>
    [Fact]
    public async Task ReadOnALargeStoreIsMeasured()
    {
        var output = Environment.GetEnvironmentVariable("HEADROOM_TIMING_OUT");
        Assert.SkipWhen(string.IsNullOrEmpty(output), "Set HEADROOM_TIMING_OUT to a file to measure the headroom read on a large seeded store.");
        var from = AsOf.AddDays(-28);
        await WithStoreAsync(async (c, ct) =>
        {
            for (int i = 0; i < 31; i++)
            {
                string name = i == 0 ? BoxServer : "darling-headroom-other-" + i.ToString(CultureInfo.InvariantCulture);
                int id = ServerIdHelper.GetDeterministicHashCode(name);
                if (i > 0)
                {
                    await DarlingMcpTestData.RegisterServerAsync(c, id, name, ct);
                }

                await MinutesAsync(c, ct, id, name, from, AsOf, 40 + i % 20);
                await DarlingMcpTestData.ExecAsync(c, ct,
                    @"INSERT INTO collect.cpu_scheduler_stats
    (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
     total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, runnable_percent)
SELECT extract(epoch FROM t)::bigint, t, $1, $2, 960, 8, 8, 0, 0, 20, 0, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
                    id, name, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(AsOf));
                await DarlingMcpTestData.ExecAsync(c, ct,
                    @"INSERT INTO collect.perfmon_stats
    (collection_id, collection_time, server_id, server_name, object_name, counter_name, instance_name, cntr_value, delta_cntr_value, sample_interval_seconds)
SELECT extract(epoch FROM t)::bigint, t, $1, $2, 'SQLServer:SQL Statistics', 'Batch Requests/sec', '', 600, 600, 60
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
                    id, name, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(AsOf));
            }

            await DarlingMcpTestData.ExecAsync(c, ct, "ANALYZE");
        }, async (postgres, ct) =>
        {
            /* One warm-up call, then three measured ones: the slowest is reported. */
            await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, as_of: AsOfText, cancellationToken: ct);
            long slowest = 0;
            string json = "";
            for (int i = 0; i < 3; i++)
            {
                var sw = Stopwatch.StartNew();
                json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, as_of: AsOfText, cancellationToken: ct);
                slowest = Math.Max(slowest, sw.ElapsedMilliseconds);
            }

            var cpu = Parse(json).GetProperty("cpu");
            Assert.Equal(28 * 24, cpu.GetProperty("counted_hours").GetInt32());
            await File.WriteAllTextAsync(output!, string.Create(CultureInfo.InvariantCulture, $"get_headroom_projection slowest of 3 after warm-up: {slowest} ms, 31 servers x 28 days of minute CPU\n"), ct);
        });
    }
}
