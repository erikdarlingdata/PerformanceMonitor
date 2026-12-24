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
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10539: the tenants section of get_headroom_projection with tenant_unit schema, on a live scratch store, through the tool. Server CPU
/// is 10% plus the hour of the day (twice that from 20:00 on one burst day). One database, app, holds half of it as statement CPU, and
/// its three schemas s1, s2 and s3 hold 10%, 15% and 25% of server CPU as module CPU, so the CPU tied to schemas is all of the statement
/// CPU (the placement floor passes) and server CPU is exactly twice it: the check passes, the median tenant schema is app.s2 and the
/// busiest tenth's is app.s3. The schemas' index sizes are 1,000, 2,000 and 4,000 MB growing 10, 20 and 40 MB a day, and app has one
/// data file of 20,000 MB allocated, 8,000 used, on a volume with 50,000 MB free.
/// </summary>
[Collection("live-postgres")]
public sealed class HeadroomSchemaTenantsReadLiveTests
{
    private const string BoxServer = "darling-headroom-schema-tenants-box";
    private const string PostgresServer = "darling-headroom-schema-tenants-pg";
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
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the headroom schema tenants live tests (they mint their own scratch database).");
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

    /// <summary>app's statement CPU every hour, collected at half past: half of 8 CPUs at the server's percent, the placement floor's denominator.</summary>
    private static Task StatementCpuAsync(NpgsqlConnection c, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT (extract(epoch FROM t)::bigint / 3600) * 10 + 1, t + interval '30 minutes', $1, $2, 'app', '0x01', '0x11',
       round(0.5 * " + ServerPercentSql + @" / 100.0 * 8 * 3600 * 1000000)::bigint,
       1000, 10, 3600
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t",
            BoxId, BoxServer, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(AsOf), DarlingMcpTestData.Naive(BurstDay));

    /// <summary>Each schema's module CPU every hour, collected at half past: its share of 8 CPUs at the server's percent, times
    /// <paramref name="scale"/>. At 0.4 the CPU tied to schemas is 40% of the statement CPU, under the floor.</summary>
    private static Task ModuleCpuAsync(NpgsqlConnection c, CancellationToken ct, double scale = 1.0) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT (extract(epoch FROM t)::bigint / 3600) * 100 + d.n, t + interval '30 minutes', $1, $2, 'app', d.s, 'p' || d.n::text, '0x0b' || d.n::text,
       round($6 * d.share * " + ServerPercentSql + @" / 100.0 * 8 * 3600 * 1000000)::bigint,
       1000, 10, 3600
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t
CROSS JOIN (VALUES (1, 's1', 0.10), (2, 's2', 0.15), (3, 's3', 0.25)) AS d(n, s, share)",
            BoxId, BoxServer, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(AsOf), DarlingMcpTestData.Naive(BurstDay), scale);

    /// <summary>One index per schema, a row a day for 20 days ending an hour before as_of, and app's one data file under them, its rows
    /// ending <paramref name="fileDaysBack"/> days before that.</summary>
    private static async Task SizesAsync(NpgsqlConnection c, CancellationToken ct, int fileDaysBack = 0)
    {
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.index_object_stats (collection_id, collection_time, server_id, server_name, database_name, database_id, schema_name, object_id, table_name, index_id, reserved_mb, used_mb, row_lock_wait_in_ms, index_lock_promotion_count)
SELECT 9000 + d.n * 100 + g, $1::timestamp - g * interval '1 day', $2, $3, 'app', 5, d.s, d.n, 't' || d.n::text, 1, d.size - d.growth * g, d.size - d.growth * g, 0, 0
FROM generate_series(0, 19) AS g
CROSS JOIN (VALUES (1, 's1', 1000, 10), (2, 's2', 2000, 20), (3, 's3', 4000, 40)) AS d(n, s, size, growth)",
            DarlingMcpTestData.Naive(AsOf.AddHours(-1)), BoxId, BoxServer);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc, used_size_mb, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb, auto_growth_mb)
SELECT 7000 + g, $1::timestamp - g * interval '1 day', $2, $3, 'app', 1, 'app_data', 'ROWS', 8000 - 70 * g, 20000, -1, 'D:\', 50000, 64
FROM generate_series(0, 19) AS g",
            DarlingMcpTestData.Naive(AsOf.AddHours(-1).AddDays(-fileDaysBack)), BoxId, BoxServer);
    }

    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct, double scale = 1.0, int fileDaysBack = 0)
    {
        await CpuAsync(c, ct, BoxId, BoxServer);
        await StatementCpuAsync(c, ct);
        await ModuleCpuAsync(c, ct, scale);
        await SizesAsync(c, ct, fileDaysBack);
    }

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement;

    private static Task<string> ToolAsync(NpgsqlDataSource postgres, int? tenants, string? unit, CancellationToken ct,
        TimeSpan? deadline = null, string server = BoxServer, string? template = null, string? include = null, string? exclude = null, string? database = null) =>
        DarlingMcpHeadroomTools.ProjectAsync(postgres, server, database, LookbackDays, LookaheadDays, 1.0, null, false, AsOfText, 0,
            tenants, template, unit, include, exclude, deadline ?? TimeSpan.FromSeconds(DarlingMcpHeadroomTenants.ReadSeconds), null, null, ct);

    private static async Task<JsonElement> AnswerAsync(NpgsqlDataSource postgres, int? tenants, string? unit, CancellationToken ct, TimeSpan? deadline = null, string server = BoxServer)
    {
        var root = Parse(await ToolAsync(postgres, tenants, unit, ct, deadline, server));
        Assert.False(root.TryGetProperty("status", out _), root.ToString());
        return root;
    }

    private static string? Assumption(JsonElement root, string key) =>
        root.GetProperty("cpu").GetProperty("assumptions").EnumerateArray()
            .Where(a => a.GetProperty("key").GetString() == key)
            .Select(a => a.GetProperty("sentence").GetString())
            .FirstOrDefault();

    private static JsonElement FileOf(JsonElement root, string database) =>
        root.GetProperty("storage").GetProperty("files").EnumerateArray().First(f => f.GetProperty("database").GetString() == database);

    private static double FileValue(JsonElement root, string database, string name) => FileOf(root, database).GetProperty(name).GetDouble();

    private static double VolumeLimit(JsonElement root, string database) =>
        FileOf(root, database).GetProperty("limit").GetProperty("value").GetDouble();

    private static string? Text(JsonElement root, string name) =>
        root.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;

    [Fact]
    public async Task Schema_tenants_apply_cpu_at_their_multiplier_and_storage_on_the_host_databases_files()
    {
        await WithStoreAsync((c, ct) => SeedAsync(c, ct), async (postgres, ct) =>
        {
            var today = await AnswerAsync(postgres, null, null, ct);
            var root = await AnswerAsync(postgres, 2, "schema", ct);
            Assert.Equal("ok", Text(root, "tenants_status"));
            var tenants = root.GetProperty("tenants");
            Assert.Equal("schema", tenants.GetProperty("unit").GetString());
            Assert.Equal("app.s2", tenants.GetProperty("tenant").GetProperty("schema").GetString());
            Assert.Equal("app.s3", tenants.GetProperty("upper_tenant").GetProperty("schema").GetString());
            var placed = tenants.GetProperty("placed_share");
            Assert.True(placed.GetProperty("passed").GetBoolean());
            Assert.Equal(100, placed.GetProperty("placed_of_statement_percent").GetDouble(), 0);
            Assert.Equal("app.s3", placed.GetProperty("largest_schema").GetString());
            Assert.Equal("procedure_stats", tenants.GetProperty("collector").GetProperty("collector_name").GetString());
            Assert.True(tenants.GetProperty("check").GetProperty("passed").GetBoolean());

            // Two tenants at 15% each on 50% tied to schemas: 1 + 2 x 0.3. The busiest tenth's (25%): 1 + 2 x 0.5.
            var cpu = tenants.GetProperty("cpu");
            Assert.True(cpu.GetProperty("offered").GetBoolean());
            Assert.Equal(1.6, cpu.GetProperty("multiplier").GetDouble(), 3);
            Assert.Equal(2.0, cpu.GetProperty("upper_multiplier").GetDouble(), 3);
            Assert.Equal(1.6, root.GetProperty("cpu").GetProperty("queries_multiplier_applied").GetDouble(), 3);
            Assert.NotNull(Assumption(root, "tenants"));
            Assert.NotNull(Assumption(root, "tenants_schema_placement"));
            Assert.NotNull(Assumption(root, "tenants_schema_unplaced"));
            Assert.Contains("app", Assumption(root, "tenants_schema_file_split"), StringComparison.Ordinal);
            Assert.Contains("app", Assumption(root, "tenants_schema_host_database"), StringComparison.Ordinal);
            Assert.Null(Assumption(root, "tenants_not_applied"));

            // The CPU section names the load the schema unit passes it: the CPU tied to schemas, not to databases.
            string checkSentence = root.GetProperty("cpu").GetProperty("multiplier_check").GetProperty("sentence").GetString()!;
            Assert.Contains("tied to schemas", checkSentence, StringComparison.Ordinal);
            Assert.DoesNotContain("tied to databases", checkSentence, StringComparison.Ordinal);
            Assert.Contains("percent of today's CPUs tied to schemas", Assumption(root, "measured_load_only"), StringComparison.Ordinal);

            // Storage: two of s2's 2,000 MB now and 20 MB a day go on app's one data file, not on the volume alone.
            var storage = tenants.GetProperty("storage");
            Assert.Equal("app", tenants.GetProperty("host_database").GetString());
            Assert.Equal(4000, storage.GetProperty("added_size_mb").GetDouble(), 0);
            Assert.Equal(40, storage.GetProperty("added_growth_mb_per_day").GetDouble(), 0);
            Assert.True(storage.GetProperty("applied").GetBoolean());
            Assert.Equal(4000, FileValue(root, "app", "used_mb") - FileValue(today, "app", "used_mb"), 0);
            Assert.Equal(VolumeLimit(today, "app"), VolumeLimit(root, "app"));
            var storageKeys = root.GetProperty("storage").GetProperty("assumptions").EnumerateArray().Select(a => a.GetProperty("key").GetString()).ToList();
            Assert.Contains("added_to_database", storageKeys);
            Assert.DoesNotContain("added_databases", storageKeys);
        });
    }

    [Fact]
    public async Task A_tenant_unit_without_tenants_to_add_and_an_unknown_unit_word_are_refused()
    {
        // Both refusals come before any read, so the data source is never opened.
        await using var postgres = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Timeout=1");
        var ct = TestContext.Current.CancellationToken;
        var alone = await ToolAsync(postgres, null, "schema", ct);
        Assert.Contains("tenant_unit needs tenants_to_add", alone, StringComparison.Ordinal);
        var unknown = await ToolAsync(postgres, 2, "workgroup", ct);
        // The reply is JSON, which escapes the quotes around the value, so the test reads the words on either side.
        Assert.Contains("Invalid tenant_unit value", unknown, StringComparison.Ordinal);
        Assert.Contains("Must be database, schema or workload_group", unknown, StringComparison.Ordinal);
        var tooMany = await ToolAsync(postgres, 2, "schema", ct, include: string.Join(",", Enumerable.Range(1, 51).Select(i => "s" + i.ToString(CultureInfo.InvariantCulture))));
        Assert.Contains("it has 51 entries, and the most it takes is 50", tooMany, StringComparison.Ordinal);
        var tooLong = await ToolAsync(postgres, 2, "schema", ct, exclude: new string('x', 258));
        Assert.Contains("an entry has 258 characters", tooLong, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_failing_placement_floor_keeps_cpu_at_today_and_storage_takes_the_tenants()
    {
        await WithStoreAsync((c, ct) => SeedAsync(c, ct, scale: 0.4), async (postgres, ct) =>
        {
            var today = await AnswerAsync(postgres, null, null, ct);
            var root = await AnswerAsync(postgres, 2, "schema", ct);
            Assert.Equal("ok", Text(root, "tenants_status"));
            var tenants = root.GetProperty("tenants");
            Assert.False(tenants.GetProperty("placed_share").GetProperty("passed").GetBoolean());
            Assert.Equal(40, tenants.GetProperty("placed_share").GetProperty("placed_of_statement_percent").GetDouble(), 0);
            var cpu = tenants.GetProperty("cpu");
            Assert.False(cpu.GetProperty("offered").GetBoolean());
            Assert.Contains("under the 50% the check needs", cpu.GetProperty("reason").GetString(), StringComparison.Ordinal);
            Assert.Equal(1.0, root.GetProperty("cpu").GetProperty("queries_multiplier_applied").GetDouble());
            Assert.Equal(today.GetProperty("cpu").GetProperty("projected_weekly_peak_percent").GetDouble(),
                root.GetProperty("cpu").GetProperty("projected_weekly_peak_percent").GetDouble());
            Assert.Contains("Storage still uses the tenants", Assumption(root, "tenants_not_applied"), StringComparison.Ordinal);
            Assert.True(tenants.GetProperty("storage").GetProperty("applied").GetBoolean());
            Assert.Equal(4000, FileValue(root, "app", "used_mb") - FileValue(today, "app", "used_mb"), 0);
        });
    }

    [Fact]
    public async Task A_PostgreSQL_target_answers_at_today_with_schema_tenants_not_collected()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.RegisterServerAsync(c, PostgresId, PostgresServer, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", PostgresId);
            await CpuAsync(c, ct, PostgresId, PostgresServer);
        }, async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, 2, "schema", ct, server: PostgresServer);
            Assert.Equal("not_collected", Text(root, "tenants_status"));
            Assert.False(root.TryGetProperty("tenants", out var t) && t.ValueKind != JsonValueKind.Null);
            Assert.Contains("collects no SQL Server module CPU or index sizes", Text(root, "tenants_note"), StringComparison.Ordinal);
            Assert.Equal(1.0, root.GetProperty("cpu").GetProperty("queries_multiplier_applied").GetDouble());
            Assert.NotNull(Assumption(root, "tenants_not_applied"));
        });
    }

    /// <summary>A second connection holds an ACCESS EXCLUSIVE lock on collect.procedure_stats, so the schema read's module CPU statement
    /// waits on it until the 1 s deadline ends the read. The ceilings section also reads procedure_stats, but only when the projected CPU
    /// reaches its limit, and this seed's CPU never does, so the lock holds back only the tenant read. The lock is released in finally.</summary>
    [Fact]
    public async Task A_schema_read_past_its_deadline_leaves_every_section_at_today()
    {
        await WithStoreAsync((c, ct) => SeedAsync(c, ct), async (postgres, ct) =>
        {
            var today = await AnswerAsync(postgres, null, null, ct);
            await using var holder = await postgres.OpenConnectionAsync(ct);
            await using var hold = await holder.BeginTransactionAsync(ct);
            JsonElement root;
            try
            {
                await using (var lockCommand = new NpgsqlCommand("LOCK TABLE collect.procedure_stats IN ACCESS EXCLUSIVE MODE", holder, hold))
                {
                    await lockCommand.ExecuteNonQueryAsync(ct);
                }

                root = await AnswerAsync(postgres, 2, "schema", ct, deadline: TimeSpan.FromSeconds(1));
            }
            finally
            {
                await hold.RollbackAsync(CancellationToken.None);
            }

            Assert.Equal("failed", Text(root, "tenants_status"));
            Assert.Contains("their read did not finish", Text(root, "tenants_note"), StringComparison.Ordinal);
            Assert.Equal(1.0, root.GetProperty("cpu").GetProperty("queries_multiplier_applied").GetDouble());
            Assert.Contains("their read did not finish", Assumption(root, "tenants_not_applied"), StringComparison.Ordinal);
            Assert.Equal(FileValue(today, "app", "used_mb"), FileValue(root, "app", "used_mb"));
            Assert.Equal(today.GetProperty("ceilings").GetProperty("state").GetString(), root.GetProperty("ceilings").GetProperty("state").GetString());
        });
    }

    [Fact]
    public async Task A_server_with_no_module_cpu_and_no_index_rows_answers_empty()
    {
        await WithStoreAsync((c, ct) => CpuAsync(c, ct, BoxId, BoxServer), async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, 2, "schema", ct);
            Assert.Equal("empty", Text(root, "tenants_status"));
            Assert.Contains("No module CPU and no index size tied to a schema were read", Text(root, "tenants_note"), StringComparison.Ordinal);
            Assert.EndsWith("The read found no index usage collection at or before as_of.", Text(root, "tenants_note"), StringComparison.Ordinal);
            Assert.Equal(1.0, root.GetProperty("cpu").GetProperty("queries_multiplier_applied").GetDouble());
        });
    }

    /// <summary>#10967: legacy's index rows end 20 days before as_of, before the 15-day size window, and no schema has module CPU, so the
    /// answer is empty and has no tenants section. Its note still names the newest index run the read found.</summary>
    [Fact]
    public async Task With_only_index_rows_before_the_size_window_the_empty_answer_names_the_newest_index_run()
    {
        var legacyRun = AsOf.AddDays(-20).AddHours(1);
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, BoxId, BoxServer);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.index_object_stats (collection_id, collection_time, server_id, server_name, database_name, database_id, schema_name, object_id, table_name, index_id, reserved_mb, used_mb, row_lock_wait_in_ms, index_lock_promotion_count)
SELECT 9600 + g, $1::timestamp - g * interval '1 day', $2, $3, 'legacy', 7, 'old', 301, 't301', 1, 100, 100, 0, 0
FROM generate_series(0, 9) AS g",
                DarlingMcpTestData.Naive(legacyRun), BoxId, BoxServer);
        }, async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, 2, "schema", ct);
            Assert.Equal("empty", Text(root, "tenants_status"));
            Assert.False(root.TryGetProperty("tenants", out var section) && section.ValueKind == JsonValueKind.Object);
            Assert.EndsWith($"The newest index usage collection at or before as_of ran at {legacyRun.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)} UTC.", Text(root, "tenants_note"), StringComparison.Ordinal);
            // #10967: beside a named run the reason says the run is too old, not that the index collector may not have run.
            Assert.Contains("The newest index usage collection is older than the recent days that give a schema its size", Text(root, "tenants_note"), StringComparison.Ordinal);
            Assert.DoesNotContain("index_object_stats collectors have not run", Text(root, "tenants_note"), StringComparison.Ordinal);
        });
    }

    /// <summary>#10967: stale's index rows end 5 days before as_of, inside the size window but past the 3 recent days, so none of its
    /// schemas has a size, and it has no module CPU. database_name stale names a collected database with no tenant schema: the answer is
    /// empty, not refused as a database that is not collected. stale.old also has one baseline procedure stats row (a sample interval of
    /// 0), which counts no CPU, so it gives stale no unit with neither measured CPU nor size. onlybase has only such a baseline row and
    /// no index row, and is collected too.</summary>
    [Fact]
    public async Task A_database_name_whose_index_rows_are_all_older_than_the_recent_days_answers_empty_not_invalid()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, ct);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.index_object_stats (collection_id, collection_time, server_id, server_name, database_name, database_id, schema_name, object_id, table_name, index_id, reserved_mb, used_mb, row_lock_wait_in_ms, index_lock_promotion_count)
SELECT 9700 + g, $1::timestamp - g * interval '1 day', $2, $3, 'stale', 8, 'old', 401, 't401', 1, 100, 100, 0, 0
FROM generate_series(0, 4) AS g",
                DarlingMcpTestData.Naive(AsOf.AddDays(-5)), BoxId, BoxServer);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES (9799, $1, $2, $3, 'stale', 'old', 'p_old', '0x0f', 5000000, 1000, 10, 0)",
                DarlingMcpTestData.Naive(AsOf.AddHours(-2)), BoxId, BoxServer);
            // #10967: onlybase has one baseline procedure stats row and no index row at all.
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES (9798, $1, $2, $3, 'onlybase', 'dbo', 'p_base', '0x0e', 5000000, 1000, 10, 0)",
                DarlingMcpTestData.Naive(AsOf.AddHours(-2)), BoxId, BoxServer);
        }, async (postgres, ct) =>
        {
            foreach (var database in new[] { "stale", "onlybase" })
            {
                var reply = await ToolAsync(postgres, 2, "schema", ct, database: database);
                Assert.DoesNotContain("Invalid database_name value", reply, StringComparison.Ordinal);
                var root = Parse(reply);
                Assert.False(root.TryGetProperty("status", out _), reply);
                Assert.Equal("empty", Text(root, "tenants_status"));
                Assert.Contains($"{database} is collected on this server, but no schema in it has module CPU in the window or an index size in the 3 days before as_of", Text(root, "tenants_note"), StringComparison.Ordinal);
            }
        });
    }

    [Fact]
    public async Task The_database_unit_s_tenants_section_carries_the_10528_keys_and_no_schema_key()
    {
        await WithStoreAsync((c, ct) => SeedAsync(c, ct), async (postgres, ct) =>
        {
            foreach (var unit in new[] { null, "database" })
            {
                var root = await AnswerAsync(postgres, 2, unit, ct);
                Assert.Equal("ok", Text(root, "tenants_status"));
                var tenants = root.GetProperty("tenants");
                // The keys and their order as #10528 writes them, the database unit's whole section with no list cut.
                Assert.Equal(
                    new[] { "tenants_to_add", "template", "tenant", "upper_tenant", "attributed_share", "collector", "check", "cpu", "storage", "io" },
                    tenants.EnumerateObject().Select(p => p.Name).ToArray());
                Assert.Equal(
                    new[] { "cpu_source", "runs_cut", "rows_cut", "runs_at_candidate_cap", "runs_without_drain_count", "baseline_rows", "gap_hours", "excluded_databases", "legacy_hourly_hours", "sentence" },
                    tenants.GetProperty("collector").EnumerateObject().Select(p => p.Name).ToArray());
                Assert.Equal(
                    new[] { "added_size_mb", "upper_added_size_mb", "added_growth_mb_per_day", "upper_added_growth_mb_per_day", "applied", "nearest_at_tenants", "nearest_at_upper", "databases_without_size", "databases_without_growth", "sentence" },
                    tenants.GetProperty("storage").EnumerateObject().Select(p => p.Name).ToArray());
                Assert.Equal(2, tenants.GetProperty("tenants_to_add").GetInt32());
                Assert.Equal(JsonValueKind.Null, tenants.GetProperty("template").ValueKind);
                Assert.Equal("app", tenants.GetProperty("tenant").GetProperty("database").GetString());
                Assert.StartsWith("query_stats", tenants.GetProperty("collector").GetProperty("cpu_source").GetString(), StringComparison.Ordinal);
                Assert.Equal(0, tenants.GetProperty("collector").GetProperty("runs_cut").GetInt64());
                Assert.Equal("IO is not projected per tenant: the file IO collected per database file is not tied to a growth line yet.", tenants.GetProperty("io").GetString());
            }
        });
    }

    [Fact]
    public async Task An_exclude_that_leaves_out_the_template_is_refused_on_tenant_exclude_with_an_include_given()
    {
        await WithStoreAsync((c, ct) => SeedAsync(c, ct), async (postgres, ct) =>
        {
            var reply = await ToolAsync(postgres, 2, "schema", ct, template: "app.s2", include: "app.%", exclude: "%s2");
            Assert.Contains("Invalid tenant_exclude value", reply, StringComparison.Ordinal);
            Assert.DoesNotContain("Invalid tenant_include value", reply, StringComparison.Ordinal);
            Assert.Contains("tenant_exclude entry %s2 matches it", reply, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task A_database_name_in_another_case_still_answers_storage_on_the_collected_database()
    {
        await WithStoreAsync((c, ct) => SeedAsync(c, ct), async (postgres, ct) =>
        {
            var today = await AnswerAsync(postgres, null, null, ct);
            var root = Parse(await ToolAsync(postgres, 2, "schema", ct, database: "APP"));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.Equal("ok", Text(root, "tenants_status"));
            Assert.Equal("app", root.GetProperty("tenants").GetProperty("host_database").GetString());
            Assert.Equal(4000, FileValue(root, "app", "used_mb") - FileValue(today, "app", "used_mb"), 0);
        });
    }

    [Fact]
    public async Task With_tenants_to_add_the_storage_read_starts_after_the_cpu_read_began_and_takes_the_host_databases_name()
    {
        /* #11404: with no tenants_to_add the storage read starts with the call. With tenants_to_add the database it reads depends on the
           tenants read, so it starts at the fan-out, after the CPU read began, and reads the host database as the tenants name it ("app"
           for a database_name of APP): the file series is app's, with the schemas' 4,000 MB added, as without the early start. */
        await WithStoreAsync((c, ct) => SeedAsync(c, ct), async (postgres, ct) =>
        {
            var today = await AnswerAsync(postgres, null, null, ct);
            var cpuReadBegan = false;
            var storageAfterCpuRead = false;
            DarlingHeadroomReader.TestOnlyBeforeRead.Value = (sql, _) =>
            {
                if (string.Equals(sql, DarlingHeadroomReader.CpuHoursSql, StringComparison.Ordinal))
                {
                    Volatile.Write(ref cpuReadBegan, true);
                }

                return Task.CompletedTask;
            };
            DarlingMcpHeadroomTools.TestOnlyBeforeStorageRead.Value = _ =>
            {
                storageAfterCpuRead = Volatile.Read(ref cpuReadBegan);
                return Task.CompletedTask;
            };
            string reply;
            try
            {
                reply = await ToolAsync(postgres, 2, "schema", ct, database: "APP");
            }
            finally
            {
                DarlingHeadroomReader.TestOnlyBeforeRead.Value = null;
                DarlingMcpHeadroomTools.TestOnlyBeforeStorageRead.Value = null;
            }

            var root = Parse(reply);
            Assert.False(root.TryGetProperty("status", out _), reply);
            Assert.True(storageAfterCpuRead, "the storage read started before the CPU read did, with tenants_to_add asked");
            Assert.Equal("ok", Text(root, "tenants_status"));
            Assert.Equal(4000, FileValue(root, "app", "used_mb") - FileValue(today, "app", "used_mb"), 0);
        });
    }

    [Fact]
    public async Task A_template_over_257_characters_is_refused_and_a_padded_one_is_echoed_trimmed()
    {
        await WithStoreAsync((c, ct) => SeedAsync(c, ct), async (postgres, ct) =>
        {
            var tooLong = await ToolAsync(postgres, 2, "schema", ct, template: "app." + new string('s', 254));
            Assert.Contains("Invalid tenant_template value: it has 258 characters, and the most it takes is 257", tooLong, StringComparison.Ordinal);

            var root = Parse(await ToolAsync(postgres, 2, "schema", ct, template: "   app.s2   "));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.Equal("app.s2", root.GetProperty("tenants").GetProperty("template").GetString());
        });
    }

    /// <summary>Twelve more schemas in a database with a 128-character name, each schema name 128 characters, so each unit name is 257
    /// characters. They have module CPU and no index row, so both storage lists and both storage sentences name them.</summary>
    [Fact]
    public async Task With_long_schema_names_the_section_stays_within_its_bytes_and_keeps_every_count()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, ct);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT (extract(epoch FROM t)::bigint / 3600) * 100 + 10 + n, t + interval '30 minutes', $1, $2, repeat('d', 128), 's' || lpad(n::text, 2, '0') || repeat('s', 125), 'q', '0x0c',
       1000000, 1000, 10, 3600
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t
CROSS JOIN generate_series(1, 12) AS n",
                BoxId, BoxServer, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(AsOf));
        }, async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, 2, "schema", ct);
            Assert.Equal("ok", Text(root, "tenants_status"));
            var tenants = root.GetProperty("tenants");
            Assert.True(Encoding.UTF8.GetByteCount(tenants.GetRawText()) <= DarlingMcpHeadroomTenants.SectionBytes, tenants.GetRawText().Length.ToString(CultureInfo.InvariantCulture));
            var storage = tenants.GetProperty("storage");
            Assert.Equal(12, storage.GetProperty("schemas_without_size").GetProperty("count").GetInt32());
            Assert.Equal(12, storage.GetProperty("schemas_without_growth").GetProperty("count").GetInt32());
            Assert.True(storage.GetProperty("schemas_without_size").GetProperty("first").GetArrayLength() < DarlingMcpHeadroomTenants.NamesShown);
            Assert.Contains("6,144 bytes", tenants.GetProperty("names_note").GetString(), StringComparison.Ordinal);
            Assert.Equal(4000, storage.GetProperty("added_size_mb").GetDouble(), 0);
        });
    }

    /// <summary>#10942: a 128-character database and 128-character schemas of non-ASCII letters, which the reply writes as \uXXXX
    /// escapes. database_name names it, so its 12 schemas are the tenants and it is the host. Only s01 has index rows, so 11 schemas have
    /// no size and no growth. The host's one data file, under a 128-character non-ASCII logical name, holds 990 of its 1,000 MB max size,
    /// so with the 40 MB the tenants add it is at its limit, the nearest file at the tenants and at the upper edge. With "dotted" the database and file
    /// names are 43 two-letter parts, 128 characters, no part over 16. With "ascii" (#10967) the database and file names are 128 ASCII
    /// letters, whose cut labels are short enough that the section fits at the cut step, so the nearest files keep their cut names.</summary>
    [Theory]
    [InlineData("whole")]
    [InlineData("dotted")]
    [InlineData("ascii")]
    public async Task With_128_character_non_ascii_names_and_a_filling_host_file_the_section_stays_within_its_bytes(string names)
    {
        string database = names switch
        {
            "dotted" => string.Join(".", Enumerable.Repeat("дд", 43)),
            "ascii" => new string('d', 128),
            _ => new string('д', 128),
        };
        string fileName = names switch
        {
            "dotted" => string.Join(".", Enumerable.Repeat("фф", 43)),
            "ascii" => new string('f', 128),
            _ => new string('ф', 128),
        };
        await WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, ct);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT (extract(epoch FROM t)::bigint / 3600) * 100 + 30 + n, t + interval '30 minutes', $1, $2, $5, 's' || lpad(n::text, 2, '0') || repeat(chr(1078), 125), 'q', '0x0d',
       1000000, 1000, 10, 3600
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t
CROSS JOIN generate_series(1, 12) AS n",
                BoxId, BoxServer, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(AsOf), database);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.index_object_stats (collection_id, collection_time, server_id, server_name, database_name, database_id, schema_name, object_id, table_name, index_id, reserved_mb, used_mb, row_lock_wait_in_ms, index_lock_promotion_count)
SELECT 9900 + g, $1::timestamp - g * interval '1 day', $2, $3, $4, 6, 's01' || repeat(chr(1078), 125), 101, 't101', 1, 20 - 0.5 * g, 20 - 0.5 * g, 0, 0
FROM generate_series(0, 19) AS g",
                DarlingMcpTestData.Naive(AsOf.AddHours(-1)), BoxId, BoxServer, database);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc, used_size_mb, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb, auto_growth_mb)
SELECT 7900 + g, $1::timestamp - g * interval '1 day', $2, $3, $4, 1, $5, 'ROWS', 990 - 0.5 * g, 1000, 1000, 'E:\', 50000, 64
FROM generate_series(0, 19) AS g",
                DarlingMcpTestData.Naive(AsOf.AddHours(-1)), BoxId, BoxServer, database, fileName);
        }, async (postgres, ct) =>
        {
            var root = Parse(await ToolAsync(postgres, 2, "schema", ct, database: database));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.Equal("ok", Text(root, "tenants_status"));
            var tenants = root.GetProperty("tenants");
            string text = Regex.Unescape(tenants.GetRawText());
            int bytes = Encoding.UTF8.GetByteCount(tenants.GetRawText());
            Assert.True(bytes <= DarlingMcpHeadroomTenants.SectionBytes, bytes.ToString(CultureInfo.InvariantCulture));
            var storage = tenants.GetProperty("storage");
            Assert.True(storage.ValueKind == JsonValueKind.Object, text);
            Assert.Equal(11, storage.GetProperty("schemas_without_size").GetProperty("count").GetInt32());
            Assert.Equal(11, storage.GetProperty("schemas_without_growth").GetProperty("count").GetInt32());
            Assert.True(storage.GetProperty("nearest_at_tenants").ValueKind == JsonValueKind.Object, text);
            Assert.True(storage.GetProperty("nearest_at_upper").ValueKind == JsonValueKind.Object, text);
            Assert.Equal(40, storage.GetProperty("added_size_mb").GetDouble(), 0);
            Assert.Contains("6,144 bytes", tenants.GetProperty("names_note").GetString(), StringComparison.Ordinal);
            Assert.DoesNotContain(database, text, StringComparison.Ordinal);
            Assert.DoesNotContain(fileName, text, StringComparison.Ordinal);
            if (names == "ascii")
            {
                // #10967: the cut labels fit, so the section stops at the cut step and both nearest files are named by their cut names.
                Assert.Contains($"cut to its first {DarlingMcpHeadroomTenants.NamePartChars} characters", tenants.GetProperty("names_note").GetString(), StringComparison.Ordinal);
                Assert.DoesNotContain("name no database or file", tenants.GetProperty("names_note").GetString(), StringComparison.Ordinal);
                foreach (var key in new[] { "nearest_at_tenants", "nearest_at_upper" })
                {
                    var nearest = storage.GetProperty(key);
                    // 128 letters, one part: its first 16 and "...".
                    Assert.Equal("dddddddddddddddd...", nearest.GetProperty("database").GetString());
                    Assert.Equal("ffffffffffffffff...", nearest.GetProperty("file_name").GetString());
                }
            }
        });
    }

    /// <summary>#10942 (rv NIT 7, review item 4): CPU is not offered (the placement floor fails) and app's file rows end 5 days before
    /// as_of, past the 3 recent days, so no host data file takes the added schemas and the CPU assumption does not say storage uses them.</summary>
    [Fact]
    public async Task With_no_host_file_taking_the_added_schemas_the_cpu_assumption_does_not_say_storage_uses_them()
    {
        await WithStoreAsync((c, ct) => SeedAsync(c, ct, scale: 0.4, fileDaysBack: 5), async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, 2, "schema", ct);
            Assert.Equal("ok", Text(root, "tenants_status"));
            Assert.False(root.GetProperty("tenants").GetProperty("cpu").GetProperty("offered").GetBoolean());
            string notApplied = Assumption(root, "tenants_not_applied")!;
            Assert.DoesNotContain("Storage still uses the tenants", notApplied, StringComparison.Ordinal);
            Assert.Contains("Storage does not use the tenants either", notApplied, StringComparison.Ordinal);
            Assert.Null(Assumption(root, "tenants_schema_file_split"));
            Assert.False(root.GetProperty("tenants").GetProperty("storage").GetProperty("applied").GetBoolean());
        });
    }

    /// <summary>#10942 (rv NIT 7, review nit 5): through the tool, a database_name no read row carries is refused as not collected, and
    /// one that matches app and APP only without case is refused naming both.</summary>
    [Fact]
    public async Task A_database_name_not_collected_and_one_matching_two_databases_only_without_case_are_refused_on_database_name()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, ct);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT (extract(epoch FROM t)::bigint / 3600) * 100 + 60, t + interval '30 minutes', $1, $2, 'APP', 's9', 'q', '0x0e', 1000000, 1000, 10, 3600
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t",
                BoxId, BoxServer, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(AsOf));
        }, async (postgres, ct) =>
        {
            var missing = await ToolAsync(postgres, 2, "schema", ct, database: "nowhere");
            Assert.Contains("Invalid database_name value", missing, StringComparison.Ordinal);
            Assert.Contains("database_name nowhere is not a database collected on this server", missing, StringComparison.Ordinal);
            Assert.DoesNotContain("has module CPU or index size", missing, StringComparison.Ordinal);

            var tie = await ToolAsync(postgres, 2, "schema", ct, database: "App");
            Assert.Contains("Invalid database_name value", tie, StringComparison.Ordinal);
            Assert.Contains("matches 2 databases on this server only without case (APP, app)", tie, StringComparison.Ordinal);
        });
    }

    [Theory]
    [InlineData("short.name", "short.name")]
    [InlineData("abcdefghijklmnopq.s", "abcdefghijklmnopq.s")]
    [InlineData("abcdefghijklmnopqrstu.s", "abcdefghijklmnop....s")]
    [InlineData("a\U0001F600\U0001F600\U0001F600\U0001F600\U0001F600\U0001F600\U0001F600\U0001F600\U0001F600\U0001F600\U0001F600\U0001F600", "a\U0001F600\U0001F600\U0001F600\U0001F600\U0001F600\U0001F600\U0001F600...")]
    [InlineData("abcdefghijklmnoe\u0301fghij", "abcdefghijklmno...")]
    [InlineData("a.b.c.d.e.f.g.h.i.j.k.l.m.n.o.p.q.r.s.t.u.v.w.x.y.z", "a.b.c.d.e.f.g.h.i.j.k.l.m.n.o.p.q.r.s.t....")]
    public void CutName_cuts_a_part_or_the_whole_name_only_when_shorter_and_on_whole_text_elements(string name, string expected)
    {
        Assert.Equal(expected, DarlingMcpHeadroomTenants.CutName(name));
    }
}
