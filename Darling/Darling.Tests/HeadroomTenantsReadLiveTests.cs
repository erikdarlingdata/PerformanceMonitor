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
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10528: the tenants section of get_headroom_projection on a live scratch store, through the tool. Server CPU is 10% plus the hour of
/// the day (twice that from 20:00 on one burst day), and three databases hold 10%, 15% and 25% of it, so half of server CPU is tied to
/// databases and server CPU is exactly twice it: the check passes, the median tenant is bravo and the busiest tenth's is charlie, and
/// the CPU engine offers up to 2x (the burst over the typical weekly peak). Sizes are 1,000, 2,000 and 4,000 MB growing 10, 20 and 40
/// MB a day, on a volume with 50,000 MB free.
/// </summary>
[Collection("live-postgres")]
public sealed class HeadroomTenantsReadLiveTests
{
    private const string BoxServer = "darling-headroom-tenants-box";
    private const string PostgresServer = "darling-headroom-tenants-pg";
    private static readonly int BoxId = ServerIdHelper.GetDeterministicHashCode(BoxServer);
    private static readonly int PostgresId = ServerIdHelper.GetDeterministicHashCode(PostgresServer);

    /* The clock: every read is anchored at as_of, never the wall clock. */
    private static readonly DateTime AsOf = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
    private static string AsOfText => AsOf.ToString("o", CultureInfo.InvariantCulture);
    private const int LookbackDays = 21;
    private const int LookaheadDays = 28;
    private static readonly DateTime From = AsOf.AddDays(-LookbackDays);
    private static readonly DateTime BurstDay = From.AddDays(3);

    private static async Task WithStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> seed, Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the headroom tenants live tests (they mint their own scratch database).");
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

    /// <summary>The server's SQL Server CPU percent at hour <c>t</c>: 10 plus the hour of the day, doubled from 20:00 on the burst day.</summary>
    private const string ServerPercentSql =
        "((10 + extract(hour FROM t)::int) * CASE WHEN date_trunc('day', t) = $5::timestamp AND extract(hour FROM t) >= 20 THEN 2 ELSE 1 END)";

    private static async Task CpuAsync(NpgsqlConnection c, CancellationToken ct, int serverId, string server)
    {
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t, " + ServerPercentSql + @", 5
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
            serverId, server, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(AsOf), DarlingMcpTestData.Naive(BurstDay));
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_scheduler_stats
    (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
     total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, runnable_percent)
SELECT extract(epoch FROM t)::bigint * 10 + ($1::bigint % 10 + 10) % 10, t, $1, $2, 960, 8, 8, 0, 0, 20, 0, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t",
            serverId, server, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(AsOf));
    }

    /// <summary>Each database's statement CPU every hour, collected at half past: its share of 8 CPUs at the server's percent, or with
    /// <paramref name="against"/> true at the server's percent twelve hours away, so it falls as server CPU rises.</summary>
    private static Task DatabaseCpuAsync(NpgsqlConnection c, CancellationToken ct, bool against = false) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT (extract(epoch FROM t)::bigint / 3600) * 10 + d.n, t + interval '30 minutes', $1, $2, d.db, '0x0' || d.n::text, '0x1' || d.n::text,
       round(d.share * (CASE WHEN $6 THEN 10 + ((extract(hour FROM t)::int + 12) % 24) ELSE " + ServerPercentSql + @" END) / 100.0 * 8 * 3600 * 1000000)::bigint,
       1000, 10, 3600
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t
CROSS JOIN (VALUES (1, 'alpha', 0.10), (2, 'bravo', 0.15), (3, 'charlie', 0.25)) AS d(n, db, share)",
            BoxId, BoxServer, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(AsOf), DarlingMcpTestData.Naive(BurstDay), against);

    /// <summary>One data file per database, a sample a day for 20 days ending an hour before as_of, on a volume with 50,000 MB free.</summary>
    private static Task SizesAsync(NpgsqlConnection c, CancellationToken ct, bool volumeFree = true) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc, used_size_mb, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb, auto_growth_mb)
SELECT 7000 + d.n * 100 + g, $1::timestamp - g * interval '1 day', $2, $3, d.db, 1, d.db || '_data', 'ROWS', d.size - d.growth * g, 8000, -1, 'D:\', CASE WHEN $4 THEN 50000 END, 64
FROM generate_series(0, 19) AS g
CROSS JOIN (VALUES (1, 'alpha', 1000, 10), (2, 'bravo', 2000, 20), (3, 'charlie', 4000, 40)) AS d(n, db, size, growth)",
            DarlingMcpTestData.Naive(AsOf.AddHours(-1)), BoxId, BoxServer, volumeFree);

    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct, bool against = false)
    {
        await CpuAsync(c, ct, BoxId, BoxServer);
        await DatabaseCpuAsync(c, ct, against);
        await SizesAsync(c, ct);
    }

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement;

    private static Task<string> ToolAsync(NpgsqlDataSource postgres, string server, int? tenants, string? template, CancellationToken ct,
        TimeSpan? deadline = null, double queriesMultiplier = 1.0) =>
        DarlingMcpHeadroomTools.ProjectAsync(postgres, server, null, LookbackDays, LookaheadDays, queriesMultiplier, null, false, AsOfText, 0,
            tenants, template, deadline ?? TimeSpan.FromSeconds(DarlingMcpHeadroomTenants.ReadSeconds), null, null, ct);

    private static async Task<JsonElement> AnswerAsync(NpgsqlDataSource postgres, int? tenants, string? template, CancellationToken ct, TimeSpan? deadline = null, string server = BoxServer)
    {
        var root = Parse(await ToolAsync(postgres, server, tenants, template, ct, deadline));
        Assert.False(root.TryGetProperty("status", out _), root.ToString());
        return root;
    }

    private static string? Assumption(JsonElement root, string key) =>
        root.GetProperty("cpu").GetProperty("assumptions").EnumerateArray()
            .Where(a => a.GetProperty("key").GetString() == key)
            .Select(a => a.GetProperty("sentence").GetString())
            .FirstOrDefault();

    private static double VolumeLimit(JsonElement root, string database) =>
        root.GetProperty("storage").GetProperty("files").EnumerateArray()
            .First(f => f.GetProperty("database").GetString() == database)
            .GetProperty("limit").GetProperty("value").GetDouble();

    private static string? Text(JsonElement root, string name) =>
        root.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;

    [Fact]
    public async Task Tenants_apply_cpu_at_their_multiplier_and_storage_with_their_room()
    {
        await WithStoreAsync((c, ct) => SeedAsync(c, ct), async (postgres, ct) =>
        {
            var today = await AnswerAsync(postgres, null, null, ct);
            var root = await AnswerAsync(postgres, 2, null, ct);
            Assert.Equal("ok", Text(root, "tenants_status"));
            var tenants = root.GetProperty("tenants");
            Assert.Equal("bravo", tenants.GetProperty("tenant").GetProperty("database").GetString());
            Assert.Equal("charlie", tenants.GetProperty("upper_tenant").GetProperty("database").GetString());
            Assert.Equal(50, tenants.GetProperty("attributed_share").GetProperty("share_percent").GetDouble(), 1);
            Assert.True(tenants.GetProperty("check").GetProperty("passed").GetBoolean());

            // Two tenants at 15% each on 50% tied to databases: 1 + 2 x 0.3. The busiest tenth's (25%): 1 + 2 x 0.5.
            var cpu = tenants.GetProperty("cpu");
            Assert.True(cpu.GetProperty("offered").GetBoolean());
            Assert.Equal(1.6, cpu.GetProperty("multiplier").GetDouble(), 3);
            Assert.Equal(2.0, cpu.GetProperty("upper_multiplier").GetDouble(), 3);
            Assert.False(cpu.GetProperty("clamped").GetBoolean());
            Assert.Equal(1.6, root.GetProperty("cpu").GetProperty("queries_multiplier_applied").GetDouble(), 3);
            Assert.True(root.GetProperty("cpu").GetProperty("projected_weekly_peak_percent").GetDouble()
                > today.GetProperty("cpu").GetProperty("projected_weekly_peak_percent").GetDouble());
            Assert.Contains("the CPU tied to databases", Assumption(root, "queries_multiplier"), StringComparison.Ordinal);
            Assert.NotNull(Assumption(root, "tenants"));
            Assert.Null(Assumption(root, "tenants_not_applied"));

            // Storage: two of bravo's 2,000 MB now and 20 MB a day over 28 days take 5,120 MB of each volume's free space.
            var storage = tenants.GetProperty("storage");
            Assert.Equal(16000, storage.GetProperty("added_size_mb").GetDouble(), 0);
            Assert.Equal(40, storage.GetProperty("added_growth_mb_per_day").GetDouble(), 0);
            Assert.True(storage.GetProperty("applied").GetBoolean());
            Assert.Equal(16000 + 40 * LookaheadDays, VolumeLimit(today, "alpha") - VolumeLimit(root, "alpha"), 0);
            Assert.Contains(root.GetProperty("storage").GetProperty("assumptions").EnumerateArray(), a => a.GetProperty("key").GetString() == "added_databases");
            Assert.Equal("IO is not projected per tenant: the file IO collected per database file is not tied to a growth line yet.", tenants.GetProperty("io").GetString());
        });
    }

    /// <summary>#10893: an as_of 40 minutes past the hour. Server CPU is sampled each minute from the window's start to as_of, so the
    /// first hour holds 20 sampled minutes (not counted) and the last 40 (counted). Each database's statement CPU is a whole hour's at
    /// half past every hour from the second hour on, and the last hour's is its 40 minutes', at as_of (00:40), so its interval lies
    /// wholly inside that hour.</summary>
    private static async Task OffTheHourSeedAsync(NpgsqlConnection c, CancellationToken ct, DateTime asOf)
    {
        var start = asOf.AddDays(-LookbackDays);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t, " + ServerPercentSql + @", 5
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
            BoxId, BoxServer, DarlingMcpTestData.Naive(start), DarlingMcpTestData.Naive(asOf), DarlingMcpTestData.Naive(BurstDay));
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_scheduler_stats
    (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
     total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, runnable_percent)
SELECT extract(epoch FROM t)::bigint * 10 + ($1::bigint % 10 + 10) % 10, t, $1, $2, 960, 8, 8, 0, 0, 20, 0, 0
FROM generate_series($3::timestamp, $4::timestamp, interval '1 hour') AS t",
            BoxId, BoxServer, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(AsOf));
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT (extract(epoch FROM t)::bigint / 3600) * 10 + d.n, t + CASE WHEN t = $4::timestamp THEN interval '40 minutes' ELSE interval '30 minutes' END,
       $1, $2, d.db, '0x0' || d.n::text, '0x1' || d.n::text,
       round(d.share * " + ServerPercentSql + @" / 100.0 * 8 * CASE WHEN t = $4::timestamp THEN 2400 ELSE 3600 END * 1000000)::bigint,
       1000, 10, CASE WHEN t = $4::timestamp THEN 2400 ELSE 3600 END
FROM generate_series($3::timestamp + interval '1 hour', $4::timestamp, interval '1 hour') AS t
CROSS JOIN (VALUES (1, 'alpha', 0.10), (2, 'bravo', 0.15), (3, 'charlie', 0.25)) AS d(n, db, share)",
            BoxId, BoxServer, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(AsOf), DarlingMcpTestData.Naive(BurstDay));
        await SizesAsync(c, ct);
    }

    [Fact]
    public async Task An_as_of_off_the_hour_puts_the_last_hours_database_cpu_in_percent_of_its_part_inside_the_window()
    {
        var asOf = AsOf.AddMinutes(40);
        await WithStoreAsync((c, ct) => OffTheHourSeedAsync(c, ct, asOf), async (postgres, ct) =>
        {
            var json = await DarlingMcpHeadroomTools.ProjectAsync(postgres, BoxServer, null, LookbackDays, LookaheadDays, 1.0, null, false,
                asOf.ToString("o", CultureInfo.InvariantCulture), 0, 2, null, TimeSpan.FromSeconds(DarlingMcpHeadroomTenants.ReadSeconds), null, null, ct);
            var root = Parse(json);
            Assert.False(root.TryGetProperty("status", out _), json);
            var tenants = root.GetProperty("tenants");
            var share = tenants.GetProperty("attributed_share");

            // The counted hours are 01:00 on the first day to as_of's own hour: 504, every one with database CPU.
            Assert.Equal(LookbackDays * 24, share.GetProperty("counted_hours").GetInt32());
            Assert.Equal(0, share.GetProperty("server_cpu_not_counted_hours").GetInt32());
            Assert.Equal(0, share.GetProperty("database_cpu_not_collected_hours").GetInt32());

            // The CPU tied to databases is half of server CPU in every minute, the last hour's 40 minutes too.
            double sharePercent = share.GetProperty("share_percent").GetDouble();
            Assert.True(Math.Abs(sharePercent - 50.0) < 0.005, tenants.ToString());

            // bravo holds 15% of server CPU in every counted hour, so its mean is 15% of the server's mean over them.
            static double Percent(DateTime t) => (10 + t.Hour) * (t.Date == BurstDay.Date && t.Hour >= 20 ? 2 : 1);
            double expected = Enumerable.Range(1, LookbackDays * 24).Average(i => 0.15 * Percent(From.AddHours(i)));
            var tenant = tenants.GetProperty("tenant");
            Assert.Equal("bravo", tenant.GetProperty("database").GetString());
            Assert.True(Math.Abs(tenant.GetProperty("mean_cpu_percent").GetDouble() - expected) < 0.0002, tenants.ToString());
        });
    }

    /// <summary>#11026: the engine divides each edge hour's database CPU by its part inside the window, cut to the microsecond as the reads
    /// cut it. At an as_of one tick (100 ns) past the hour the reads take the same rows as on the hour, so the unrounded tenant means are
    /// the same to the last bit. Divided by an uncut window, the first hour (counted, its 60 minutes sampled) would cover one tick less and
    /// bravo's mean would move by about 8e-14, below what the tool prints.</summary>
    [Fact]
    public async Task An_as_of_one_tick_past_the_hour_gives_the_same_unrounded_tenant_means_as_on_the_hour()
    {
        await WithStoreAsync((c, ct) => SeedAsync(c, ct), async (postgres, ct) =>
        {
            var cpuRead = await DarlingHeadroomReader.ReadAsync(postgres, BoxId, From, AsOf, 30, ct);
            var deadline = TimeSpan.FromSeconds(DarlingMcpHeadroomTenants.ReadSeconds);
            var onHour = await DarlingMcpHeadroomTenants.ReadAsync(postgres, BoxId, BoxServer, cpuRead, AsOf, LookbackDays, 2, null,
                DarlingMcpHeadroomTenants.TenantAsk.Databases, deadline, null, ct);
            var past = await DarlingMcpHeadroomTenants.ReadAsync(postgres, BoxId, BoxServer, cpuRead, AsOf.AddTicks(1), LookbackDays, 2, null,
                DarlingMcpHeadroomTenants.TenantAsk.Databases, deadline, null, ct);
            Assert.Equal("ok", onHour.Status);
            Assert.Equal("ok", past.Status);
            var tenant = onHour.Result!.Tenant!;
            Assert.Equal("bravo", tenant.DatabaseName);
            Assert.Equal(tenant.CountedHours, past.Result!.Tenant!.CountedHours);
            Assert.Equal(tenant.MeanCpuPercent, past.Result.Tenant.MeanCpuPercent);
            Assert.Equal(onHour.Result.UpperTenant!.MeanCpuPercent, past.Result.UpperTenant!.MeanCpuPercent);
        });
    }

    [Fact]
    public async Task A_template_sets_the_tenant_and_the_upper_edge()
    {
        await WithStoreAsync((c, ct) => SeedAsync(c, ct), async (postgres, ct) =>
        {
            var today = await AnswerAsync(postgres, null, null, ct);
            var root = await AnswerAsync(postgres, 2, "Charlie", ct);
            var tenants = root.GetProperty("tenants");
            Assert.Equal("charlie", tenants.GetProperty("tenant").GetProperty("database").GetString());
            Assert.Equal("charlie", tenants.GetProperty("upper_tenant").GetProperty("database").GetString());
            Assert.Equal(2.0, tenants.GetProperty("cpu").GetProperty("multiplier").GetDouble(), 3);
            Assert.Equal(16000, tenants.GetProperty("storage").GetProperty("added_size_mb").GetDouble(), 0);
            Assert.Equal(16000 + 80 * LookaheadDays, VolumeLimit(today, "alpha") - VolumeLimit(root, "alpha"), 0);
        });
    }

    [Fact]
    public async Task An_unknown_template_is_refused_with_the_tenant_databases()
    {
        await WithStoreAsync((c, ct) => SeedAsync(c, ct), async (postgres, ct) =>
        {
            var json = await ToolAsync(postgres, BoxServer, 2, "zulu", ct);
            Assert.Contains("tenant_template", json, StringComparison.Ordinal);
            Assert.Contains("zulu", json, StringComparison.Ordinal);
            Assert.Contains("alpha, bravo, charlie", json, StringComparison.Ordinal);
            Assert.DoesNotContain("\"cpu\"", json, StringComparison.Ordinal);
        });
    }

    /// <summary>#11019: on a case-sensitive instance Master is a user database and master the system one. Each takes 1% of the
    /// server's CPU and has a data file like the others'.</summary>
    private static async Task MasterTwinsSeedAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await SeedAsync(c, ct);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT (extract(epoch FROM t)::bigint / 3600) * 10 + d.n, t + interval '30 minutes', $1, $2, d.db, '0x0' || d.n::text, '0x1' || d.n::text,
       round(0.01 * " + ServerPercentSql + @" / 100.0 * 8 * 3600 * 1000000)::bigint, 1000, 10, 3600
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t
CROSS JOIN (VALUES (4, 'Master'), (5, 'master')) AS d(n, db)",
            BoxId, BoxServer, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(AsOf), DarlingMcpTestData.Naive(BurstDay));
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc, used_size_mb, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb, auto_growth_mb)
SELECT 7000 + d.n * 100 + g, $1::timestamp - g * interval '1 day', $2, $3, d.db, 1, d.db || '_data', 'ROWS', 500, 8000, -1, 'D:\', 50000, 64
FROM generate_series(0, 19) AS g
CROSS JOIN (VALUES (4, 'Master'), (5, 'master')) AS d(n, db)",
            DarlingMcpTestData.Naive(AsOf.AddHours(-1)), BoxId, BoxServer);
    }

    /// <summary>#11071: Amazon RDS's rdsadmin with 5% of the server's CPU and a data file like the others'. As a tenant it would make
    /// alpha the median of four.</summary>
    private static async Task RdsAdminSeedAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await SeedAsync(c, ct);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT (extract(epoch FROM t)::bigint / 3600) * 10 + 6, t + interval '30 minutes', $1, $2, 'rdsadmin', '0x06', '0x16',
       round(0.05 * " + ServerPercentSql + @" / 100.0 * 8 * 3600 * 1000000)::bigint, 1000, 10, 3600
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t",
            BoxId, BoxServer, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(AsOf), DarlingMcpTestData.Naive(BurstDay));
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc, used_size_mb, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb, auto_growth_mb)
SELECT 7600 + g, $1::timestamp - g * interval '1 day', $2, $3, 'rdsadmin', 1, 'rdsadmin_data', 'ROWS', 500, 8000, -1, 'D:\', 50000, 64
FROM generate_series(0, 19) AS g",
            DarlingMcpTestData.Naive(AsOf.AddHours(-1)), BoxId, BoxServer);
    }

    [Fact]
    public async Task Rdsadmin_with_rows_is_never_a_tenant_the_median_or_the_template()
    {
        await WithStoreAsync(RdsAdminSeedAsync, async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, 2, null, ct);
            Assert.Equal("bravo", root.GetProperty("tenants").GetProperty("tenant").GetProperty("database").GetString());
            // rdsadmin's 5% stays in the CPU tied to databases, beside the tenants' 50%, as a system database's does.
            Assert.Equal(55, root.GetProperty("tenants").GetProperty("attributed_share").GetProperty("share_percent").GetDouble(), 1);

            // The tenant databases are the three user databases: rdsadmin, which would sort after charlie, is not one.
            var json = await ToolAsync(postgres, BoxServer, 2, "zulu", ct);
            Assert.Contains("alpha, bravo, charlie", json, StringComparison.Ordinal);
            Assert.DoesNotContain("charlie, rdsadmin", json, StringComparison.Ordinal);

            var vendor = await ToolAsync(postgres, BoxServer, 2, "rdsadmin", ct);
            Assert.Contains("The template database rdsadmin is the cloud platform's own database, which is never a tenant", Parse(vendor).GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.DoesNotContain("\"cpu\"", vendor, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task A_user_database_Master_with_rows_is_a_tenant_and_master_never_is()
    {
        await WithStoreAsync(MasterTwinsSeedAsync, async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, 2, "Master", ct);
            Assert.Equal("Master", root.GetProperty("tenants").GetProperty("tenant").GetProperty("database").GetString());

            // The tenant databases in ordinal order: Master is one, and master (which would sort after charlie) is not.
            var json = await ToolAsync(postgres, BoxServer, 2, "zulu", ct);
            Assert.Contains("Master, alpha, bravo, charlie", json, StringComparison.Ordinal);
            Assert.DoesNotContain("charlie, master", json, StringComparison.Ordinal);

            // master names the system database, so Master's CPU and size never stand for it: it is refused under its own name.
            var system = await ToolAsync(postgres, BoxServer, 2, "master", ct);
            Assert.Contains("The template database master is a system database, and master, model, msdb and tempdb are never tenants", system, StringComparison.Ordinal);
            Assert.DoesNotContain("\"cpu\"", system, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task Tenants_with_a_queries_multiplier_and_a_template_alone_are_refused()
    {
        // Both refusals come before any read, so the data source is never opened.
        await using var postgres = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Timeout=1");
        var ct = TestContext.Current.CancellationToken;
        var both = await ToolAsync(postgres, BoxServer, 2, null, ct, queriesMultiplier: 2);
        Assert.Contains("tenants_to_add", both, StringComparison.Ordinal);
        Assert.Contains("queries_multiplier", both, StringComparison.Ordinal);
        var templateAlone = await ToolAsync(postgres, BoxServer, null, "alpha", ct);
        Assert.Contains("tenant_template needs tenants_to_add", templateAlone, StringComparison.Ordinal);
        var none = await ToolAsync(postgres, BoxServer, 0, null, ct);
        // The reply is JSON, which escapes the quotes around the value, so the test reads the words on either side.
        Assert.Contains("Invalid tenants_to_add value", none, StringComparison.Ordinal);
        Assert.Contains("Must be a whole number from 1 to 10000", none, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_failing_check_keeps_cpu_at_today_and_storage_takes_the_tenants()
    {
        await WithStoreAsync((c, ct) => SeedAsync(c, ct, against: true), async (postgres, ct) =>
        {
            var today = await AnswerAsync(postgres, null, null, ct);
            var root = await AnswerAsync(postgres, 2, null, ct);
            Assert.Equal("ok", Text(root, "tenants_status"));
            var tenants = root.GetProperty("tenants");
            Assert.False(tenants.GetProperty("check").GetProperty("passed").GetBoolean());
            var cpu = tenants.GetProperty("cpu");
            Assert.False(cpu.GetProperty("offered").GetBoolean());
            // #11040: the check's reason reads as one sentence after the tenants' own opening.
            Assert.StartsWith("The tenants are not offered for CPU: server CPU ", cpu.GetProperty("reason").GetString(), StringComparison.Ordinal);
            Assert.DoesNotContain("The tenant unit is not offered", cpu.GetProperty("reason").GetString(), StringComparison.Ordinal);
            Assert.Equal(1.0, root.GetProperty("cpu").GetProperty("queries_multiplier_applied").GetDouble());
            Assert.Equal(today.GetProperty("cpu").GetProperty("projected_weekly_peak_percent").GetDouble(),
                root.GetProperty("cpu").GetProperty("projected_weekly_peak_percent").GetDouble());
            Assert.Contains("Storage still uses the tenants", Assumption(root, "tenants_not_applied"), StringComparison.Ordinal);
            Assert.True(tenants.GetProperty("storage").GetProperty("applied").GetBoolean());
            Assert.Equal(16000 + 40 * LookaheadDays, VolumeLimit(today, "alpha") - VolumeLimit(root, "alpha"), 0);
        });
    }

    /// <summary>#11064: with the check failing CPU is not offered, and the io sentence says only why IO is not projected, never that
    /// the tenants move CPU.</summary>
    [Fact]
    public async Task With_the_check_failing_the_io_sentence_says_nothing_about_cpu()
    {
        await WithStoreAsync((c, ct) => SeedAsync(c, ct, against: true), async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, 2, null, ct);
            Assert.Equal("ok", Text(root, "tenants_status"));
            var tenants = root.GetProperty("tenants");
            Assert.False(tenants.GetProperty("cpu").GetProperty("offered").GetBoolean());
            string io = tenants.GetProperty("io").GetString()!;
            Assert.Equal("IO is not projected per tenant: the file IO collected per database file is not tied to a growth line yet.", io);
            Assert.DoesNotContain("CPU", io, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task Tenants_past_the_highest_load_shown_are_projected_to_that_edge_and_say_so()
    {
        await WithStoreAsync((c, ct) => SeedAsync(c, ct), async (postgres, ct) =>
        {
            // Ten tenants ask 1 + 10 x 0.3 = 4x, and the burst day's peak over the typical weekly peak offers 2x.
            var root = await AnswerAsync(postgres, 10, null, ct);
            var cpu = root.GetProperty("tenants").GetProperty("cpu");
            Assert.True(cpu.GetProperty("offered").GetBoolean());
            Assert.Equal(4.0, cpu.GetProperty("multiplier").GetDouble(), 3);
            Assert.True(cpu.GetProperty("clamped").GetBoolean());
            Assert.Equal(2.0, root.GetProperty("cpu").GetProperty("queries_multiplier_applied").GetDouble(), 3);
            Assert.Contains("projected only to that edge, at 2.00x", Assumption(root, "tenants_clamped"), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task A_PostgreSQL_target_answers_at_today_with_tenants_not_collected()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.RegisterServerAsync(c, PostgresId, PostgresServer, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", PostgresId);
            await CpuAsync(c, ct, PostgresId, PostgresServer);
        }, async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, 2, null, ct, server: PostgresServer);
            Assert.Equal("not_collected", Text(root, "tenants_status"));
            Assert.False(root.TryGetProperty("tenants", out var t) && t.ValueKind != JsonValueKind.Null);
            Assert.StartsWith(PostgresServer + " runs ", Text(root, "tenants_note"), StringComparison.Ordinal);
            Assert.Equal(1.0, root.GetProperty("cpu").GetProperty("queries_multiplier_applied").GetDouble());
            Assert.NotNull(Assumption(root, "tenants_not_applied"));
        });
    }

    /// <summary>
    /// #10843: a second connection holds an ACCESS EXCLUSIVE lock on collect.query_stats, so the tenant read's database CPU statement
    /// waits on it until the 1 s deadline ends the read, however busy the thread pool is. The engine kind read (servers) comes first and is
    /// not locked. The CPU section reads cpu_utilization_stats, cpu_scheduler_stats and server_properties, storage reads
    /// database_size_stats, and ceilings reads query_stats only when a projected hour reaches the limit, so ceilings' state matching
    /// today's shows the lock held no other section. The lock is released in finally, so a failed assertion never leaves the table locked.
    /// </summary>
    [Fact]
    public async Task A_tenant_read_past_its_deadline_leaves_every_section_at_today()
    {
        await WithStoreAsync((c, ct) => SeedAsync(c, ct), async (postgres, ct) =>
        {
            var today = await AnswerAsync(postgres, null, null, ct);
            await using var holder = await postgres.OpenConnectionAsync(ct);
            await using var hold = await holder.BeginTransactionAsync(ct);
            JsonElement root;
            try
            {
                await using (var lockCommand = new NpgsqlCommand("LOCK TABLE collect.query_stats IN ACCESS EXCLUSIVE MODE", holder, hold))
                {
                    await lockCommand.ExecuteNonQueryAsync(ct);
                }

                root = await AnswerAsync(postgres, 2, null, ct, deadline: TimeSpan.FromSeconds(1));
            }
            finally
            {
                await hold.RollbackAsync(CancellationToken.None);
            }

            Assert.Equal("failed", Text(root, "tenants_status"));
            Assert.Contains("their read did not finish", Text(root, "tenants_note"), StringComparison.Ordinal);
            Assert.Equal(1.0, root.GetProperty("cpu").GetProperty("queries_multiplier_applied").GetDouble());
            Assert.Contains("their read did not finish", Assumption(root, "tenants_not_applied"), StringComparison.Ordinal);
            Assert.Equal(VolumeLimit(today, "alpha"), VolumeLimit(root, "alpha"));
            Assert.Equal(today.GetProperty("ceilings").GetProperty("state").GetString(), root.GetProperty("ceilings").GetProperty("state").GetString());
        });
    }

    [Theory]
    [InlineData(1, "The tenant was not applied, so every section answers at today's queries: No database statement CPU and no database file size were read")]
    [InlineData(2, "The tenants were not applied, so every section answers at today's queries: No database statement CPU and no database file size were read")]
    public async Task A_server_with_no_tenant_database_answers_empty_and_says_nothing_was_read(int tenantsToAdd, string opening)
    {
        await WithStoreAsync((c, ct) => CpuAsync(c, ct, BoxId, BoxServer), async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, tenantsToAdd, null, ct);
            Assert.Equal("empty", Text(root, "tenants_status"));
            // #11054: the note's subject follows tenants_to_add.
            Assert.StartsWith(opening, Text(root, "tenants_note"), StringComparison.Ordinal);
            Assert.DoesNotContain("no database other than the system databases", Text(root, "tenants_note"), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task A_template_on_a_server_with_no_tenant_database_answers_empty_like_no_template()
    {
        // #10787: the request is not wrong, the server has no tenant database, so the answer is empty as it is without a template.
        await WithStoreAsync((c, ct) => CpuAsync(c, ct, BoxId, BoxServer), async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, 2, "alpha", ct);
            Assert.Equal("empty", Text(root, "tenants_status"));
            Assert.Contains("No database statement CPU and no database file size were read", Text(root, "tenants_note"), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task A_failing_check_with_database_cpu_and_no_sizes_says_storage_does_not_use_the_tenants_either()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, BoxId, BoxServer);
            await DatabaseCpuAsync(c, ct, against: true);
        }, async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, 2, null, ct);
            Assert.Equal("ok", Text(root, "tenants_status"));
            Assert.False(root.GetProperty("tenants").GetProperty("check").GetProperty("passed").GetBoolean());
            var note = Assumption(root, "tenants_not_applied");
            Assert.Contains("Storage does not use the tenants either", note, StringComparison.Ordinal);
            Assert.DoesNotContain("Storage still uses the tenants", note, StringComparison.Ordinal);
        });
    }

    [Theory]
    [InlineData(1, "The tenant is not offered for CPU: the window has no counted CPU hour, so CPU is not projected.")]
    [InlineData(2, "The tenants are not offered for CPU: the window has no counted CPU hour, so CPU is not projected.")]
    public async Task With_no_counted_cpu_hour_storage_still_takes_the_tenants(int tenantsToAdd, string reason)
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await DatabaseCpuAsync(c, ct);
            await SizesAsync(c, ct);
        }, async (postgres, ct) =>
        {
            var today = Parse(await ToolAsync(postgres, BoxServer, null, null, ct));
            var root = Parse(await ToolAsync(postgres, BoxServer, tenantsToAdd, null, ct));
            Assert.Equal("unavailable", Text(root, "status"));
            Assert.Equal("ok", Text(root, "tenants_status"));
            var tenants = root.GetProperty("tenants");
            Assert.Equal(reason, tenants.GetProperty("cpu").GetProperty("reason").GetString());
            Assert.True(tenants.GetProperty("storage").GetProperty("applied").GetBoolean());
            // bravo, the median database, adds 8,000 MB now and 20 MB a day per tenant.
            Assert.Equal(tenantsToAdd * (8000 + 20 * LookaheadDays), VolumeLimit(today, "alpha") - VolumeLimit(root, "alpha"), 0);
        });
    }

    [Fact]
    public async Task Tenants_that_fill_the_volume_raise_no_problem_and_say_so()
    {
        await WithStoreAsync((c, ct) => SeedAsync(c, ct), async (postgres, ct) =>
        {
            // Ten tenants of 8,000 MB need 80,000 MB on a volume with 50,000 MB free, so every file is at its limit at the tenants.
            var today = await AnswerAsync(postgres, null, null, ct);
            var root = await AnswerAsync(postgres, 10, null, ct);
            var files = root.GetProperty("storage").GetProperty("files").EnumerateArray().ToList();
            Assert.Equal(3, files.Count);
            Assert.True(root.GetProperty("storage").GetProperty("files_reaching_limit").GetInt32() > 0, root.GetProperty("storage").ToString());
            Assert.All(files, f => Assert.Equal(JsonValueKind.Null, f.GetProperty("problem_key").ValueKind));
            Assert.All(today.GetProperty("storage").GetProperty("files").EnumerateArray(), f => Assert.Equal(JsonValueKind.Null, f.GetProperty("problem_key").ValueKind));
            Assert.Contains("short", root.GetProperty("storage").ToString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task Tenants_on_files_with_no_volume_free_move_no_file_and_are_not_applied()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, BoxId, BoxServer);
            await DatabaseCpuAsync(c, ct);
            await SizesAsync(c, ct, volumeFree: false);
        }, async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, 2, null, ct);
            Assert.Equal("ok", Text(root, "tenants_status"));
            Assert.False(root.GetProperty("tenants").GetProperty("storage").GetProperty("applied").GetBoolean());
        });
    }

    [Fact]
    public async Task No_tenant_input_answers_as_today_with_the_batch_requests_wording()
    {
        await WithStoreAsync((c, ct) => SeedAsync(c, ct), async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, null, null, ct);
            Assert.Null(Text(root, "tenants_status"));
            Assert.False(root.TryGetProperty("tenants", out var t) && t.ValueKind != JsonValueKind.Null);
            Assert.Contains("batch requests", Assumption(root, "queries_multiplier"), StringComparison.Ordinal);
            Assert.DoesNotContain("tied to databases", root.GetProperty("cpu").GetProperty("assumptions").ToString(), StringComparison.Ordinal);
            Assert.DoesNotContain(root.GetProperty("storage").GetProperty("assumptions").EnumerateArray(), a => a.GetProperty("key").GetString() == "added_databases");
        });
    }
}
