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
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10539: the tenants section of get_headroom_projection with tenant_unit workload_group, on a live scratch store, through the tool.
/// Server CPU is 10% plus the hour of the day (twice that from 20:00 on one burst day). The groups g1, g2 and g3 hold 10%, 15% and 25% of
/// it, and internal and default 10% each, so the CPU tied to workload groups is 70% of server CPU and server CPU rises with it on one
/// line: the check passes, the median tenant group is g2 and the busiest tenth's is g3.
/// </summary>
[Collection("live-postgres")]
public sealed class HeadroomWorkloadGroupTenantsReadLiveTests
{
    private const string BoxServer = "darling-headroom-group-tenants-box";
    private const string PostgresServer = "darling-headroom-group-tenants-pg";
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
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the headroom workload group tenants live tests (they mint their own scratch database).");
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

    /// <summary>Each group's CPU every hour, collected at half past over the hour: its share of 8 CPUs at the server's percent, and 60
    /// requests an hour for g2. With <paramref name="userGroups"/> false only internal and default are written. <paramref name="groupFrom"/>
    /// starts the group rows later than the window (the server's CPU still covers it), null for the whole window.</summary>
    private static Task GroupCpuAsync(NpgsqlConnection c, CancellationToken ct, bool userGroups = true, DateTime? groupFrom = null) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.resource_governor_stats
    (collection_id, collection_time, server_id, server_name, group_id, group_name, pool_id, statistics_start_time, total_cpu_usage_ms,
     total_request_count, delta_cpu_usage_ms, delta_request_count, delta_pool_cpu_usage_ms, sample_interval_seconds)
SELECT (extract(epoch FROM t)::bigint / 3600) * 100 + d.n, t + interval '30 minutes', $1, $2, d.n, d.g, 2, $3::timestamp - interval '1 day', 0, 0,
       round(d.share * " + ServerPercentSql + @" / 100.0 * 8 * 3600 * 1000)::bigint, d.requests, 0, 3600
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t
CROSS JOIN (VALUES (1, 'internal', 0.10, 5), (2, 'default', 0.10, 5), (256, 'g1', 0.10, 20), (257, 'g2', 0.15, 60), (258, 'g3', 0.25, 90)) AS d(n, g, share, requests)
WHERE $6 OR d.n < 256",
            BoxId, BoxServer, DarlingMcpTestData.Naive(groupFrom ?? From), DarlingMcpTestData.Naive(AsOf), DarlingMcpTestData.Naive(BurstDay), userGroups);

    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct, bool userGroups = true)
    {
        await CpuAsync(c, ct, BoxId, BoxServer);
        await GroupCpuAsync(c, ct, userGroups);
    }

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement;

    private static Task<string> ToolAsync(NpgsqlDataSource postgres, int? tenants, CancellationToken ct,
        TimeSpan? deadline = null, string server = BoxServer, string? template = null, string? include = null, string? exclude = null) =>
        DarlingMcpHeadroomTools.ProjectAsync(postgres, server, null, LookbackDays, LookaheadDays, 1.0, null, false, AsOfText, 0,
            tenants, template, tenants is null ? null : "workload_group", include, exclude, deadline ?? TimeSpan.FromSeconds(DarlingMcpHeadroomTenants.ReadSeconds), null, null, ct);

    private static async Task<JsonElement> AnswerAsync(NpgsqlDataSource postgres, int? tenants, CancellationToken ct, TimeSpan? deadline = null,
        string server = BoxServer, string? include = null, string? exclude = null)
    {
        var root = Parse(await ToolAsync(postgres, tenants, ct, deadline, server, include: include, exclude: exclude));
        Assert.False(root.TryGetProperty("status", out _), root.ToString());
        return root;
    }

    private static string? Assumption(JsonElement root, string key) =>
        root.GetProperty("cpu").GetProperty("assumptions").EnumerateArray()
            .Where(a => a.GetProperty("key").GetString() == key)
            .Select(a => a.GetProperty("sentence").GetString())
            .FirstOrDefault();

    private static string? Text(JsonElement root, string name) =>
        root.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;

    private static string? TenantOf(JsonElement root) => root.GetProperty("tenants").GetProperty("tenant").GetProperty("workload_group").GetString();

    [Fact]
    public async Task Workload_group_tenants_apply_cpu_at_their_multiplier_and_carry_no_storage()
    {
        await WithStoreAsync((c, ct) => SeedAsync(c, ct), async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, 2, ct);
            Assert.Equal("ok", Text(root, "tenants_status"));
            var tenants = root.GetProperty("tenants");
            Assert.Equal("workload_group", tenants.GetProperty("unit").GetString());
            Assert.Equal("g2", TenantOf(root));
            Assert.Equal("g3", tenants.GetProperty("upper_tenant").GetProperty("workload_group").GetString());
            Assert.Equal(60, tenants.GetProperty("tenant_requests_per_hour").GetDouble(), 1);
            // Every group's CPU, internal and default included, over server CPU.
            Assert.Equal(70, tenants.GetProperty("attributed_share").GetProperty("share_percent").GetDouble(), 0);
            Assert.Contains("tied to workload groups", tenants.GetProperty("attributed_share").GetProperty("sentence").GetString(), StringComparison.Ordinal);
            // The hours with server CPU and no group CPU go under the unit's own key.
            Assert.Equal(0, tenants.GetProperty("attributed_share").GetProperty("workload_group_cpu_not_collected_hours").GetInt32());
            Assert.False(tenants.GetProperty("attributed_share").TryGetProperty("database_cpu_not_collected_hours", out _));
            Assert.Equal("resource_governor_stats", tenants.GetProperty("collector").GetProperty("collector_name").GetString());
            Assert.True(tenants.GetProperty("check").GetProperty("passed").GetBoolean());

            // Two tenants at 15% each on 70% tied to workload groups: 1 + 2 x 15 / 70.
            var cpu = tenants.GetProperty("cpu");
            Assert.True(cpu.GetProperty("offered").GetBoolean());
            Assert.Equal(1 + 30.0 / 70, cpu.GetProperty("multiplier").GetDouble(), 3);
            Assert.Equal(1 + 50.0 / 70, cpu.GetProperty("upper_multiplier").GetDouble(), 3);
            // 1 + 30 / 70 is 1.4286x, which the reply gives to the hundredth (#11073).
            Assert.Equal(1.43, root.GetProperty("cpu").GetProperty("queries_multiplier_applied").GetDouble());
            Assert.Contains("workload group", Assumption(root, "tenants"), StringComparison.Ordinal);
            Assert.Null(Assumption(root, "tenants_not_applied"));

            // The CPU section names the load the unit passes it: the CPU tied to workload groups, not to databases.
            string checkSentence = root.GetProperty("cpu").GetProperty("multiplier_check").GetProperty("sentence").GetString()!;
            Assert.Contains("tied to workload groups", checkSentence, StringComparison.Ordinal);
            Assert.DoesNotContain("tied to databases", checkSentence, StringComparison.Ordinal);
            Assert.Contains("percent of today's CPUs tied to workload groups", Assumption(root, "measured_load_only"), StringComparison.Ordinal);

            // Workload groups hold no storage.
            Assert.Equal(JsonValueKind.Null, tenants.GetProperty("storage").ValueKind);
            Assert.Equal("Workload groups hold no storage, so storage is unchanged.", tenants.GetProperty("storage_note").GetString());
        });
    }

    /// <summary>#11052: with group CPU in only 10 hours the group check has fewer than the 24 hours it needs, so CPU is not offered, and
    /// the storage note and the not-applied assumption say only that storage is unchanged, and the io sentence only why IO is not
    /// projected, never that the tenants move CPU (#11064).</summary>
    [Fact]
    public async Task With_the_group_check_failing_the_storage_note_says_nothing_about_cpu()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, BoxId, BoxServer);
            await GroupCpuAsync(c, ct, groupFrom: AsOf.AddHours(-10));
        }, async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, 2, ct);
            Assert.Equal("ok", Text(root, "tenants_status"));
            var tenants = root.GetProperty("tenants");
            Assert.False(tenants.GetProperty("check").GetProperty("passed").GetBoolean());
            Assert.Contains("the check needs 24", tenants.GetProperty("check").GetProperty("sentence").GetString(), StringComparison.Ordinal);
            Assert.False(tenants.GetProperty("cpu").GetProperty("offered").GetBoolean());
            Assert.Equal(1.0, root.GetProperty("cpu").GetProperty("queries_multiplier_applied").GetDouble());

            Assert.Equal(JsonValueKind.Null, tenants.GetProperty("storage").ValueKind);
            string note = tenants.GetProperty("storage_note").GetString()!;
            Assert.Equal("Workload groups hold no storage, so storage is unchanged.", note);
            Assert.DoesNotContain("CPU", note, StringComparison.Ordinal);

            string notApplied = Assumption(root, "tenants_not_applied")!;
            Assert.EndsWith("CPU is projected at today's queries. Workload groups hold no storage, so storage is unchanged.", notApplied, StringComparison.Ordinal);
            Assert.DoesNotContain("move only CPU", notApplied, StringComparison.Ordinal);

            // #11064: the io sentence says only why IO is not projected, never that the tenants move CPU.
            string io = tenants.GetProperty("io").GetString()!;
            Assert.Equal("IO is not projected per tenant: no IO is collected per workload group.", io);
            Assert.DoesNotContain("CPU", io, StringComparison.Ordinal);
        });
    }

    /// <summary>#11064: with CPU offered, at 1 tenant and at 2, the section's io sentence says only why IO is not projected.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task The_io_sentence_says_only_why_io_is_not_projected(int tenantsToAdd)
    {
        await WithStoreAsync((c, ct) => SeedAsync(c, ct), async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, tenantsToAdd, ct);
            Assert.Equal("ok", Text(root, "tenants_status"));
            var tenants = root.GetProperty("tenants");
            Assert.Equal(tenantsToAdd, tenants.GetProperty("tenants_to_add").GetInt32());
            Assert.True(tenants.GetProperty("cpu").GetProperty("offered").GetBoolean());
            Assert.Equal("IO is not projected per tenant: no IO is collected per workload group.", tenants.GetProperty("io").GetString());
        });
    }

    [Fact]
    public async Task Include_and_exclude_match_group_names_and_default_is_a_tenant_only_when_included()
    {
        await WithStoreAsync((c, ct) => SeedAsync(c, ct), async (postgres, ct) =>
        {
            // g1 and g3 left: the median of two by nearest rank is the lower, g1.
            Assert.Equal("g1", TenantOf(await AnswerAsync(postgres, 2, ct, exclude: "g2")));
            Assert.Equal("g3", TenantOf(await AnswerAsync(postgres, 2, ct, include: "G3")));
            Assert.Equal("default", TenantOf(await AnswerAsync(postgres, 2, ct, include: "default")));
            var none = await ToolAsync(postgres, 2, ct, include: "internal");
            Assert.Contains("Invalid tenant_include value", none, StringComparison.Ordinal);
            Assert.Contains("matches no tenant workload group", none, StringComparison.Ordinal);
            var template = await ToolAsync(postgres, 2, ct, template: "default");
            Assert.Contains("Invalid tenant_template value", template, StringComparison.Ordinal);
            // #11073: the template is named once, in the reason, and the include list in words.
            Assert.Contains("Invalid tenant_template value. The template workload group default matches no tenant workload group", template, StringComparison.Ordinal);
            Assert.Contains("default is one only when the tenant include list names default exactly.", template, StringComparison.Ordinal);
            Assert.Contains("matches no tenant workload group", template, StringComparison.Ordinal);
            Assert.Contains("The tenant workload groups are: g1, g2, g3.", template, StringComparison.Ordinal);
            // A valid template stands for the tenants in place of the median group g2.
            var g1 = Parse(await ToolAsync(postgres, 2, ct, template: "g1"));
            Assert.Equal("ok", Text(g1, "tenants_status"));
            Assert.Equal("g1", TenantOf(g1));
            Assert.Equal("g1", g1.GetProperty("tenants").GetProperty("upper_tenant").GetProperty("workload_group").GetString());
        });
    }

    [Theory]
    [InlineData(5, "not_collected")]
    [InlineData(8, "ok")]
    public async Task An_Azure_SQL_Database_answers_not_collected_and_a_Managed_Instance_reads_its_groups(int engineEdition, string status)
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, "UPDATE servers SET sql_engine_edition = $1 WHERE server_id = $2", engineEdition, BoxId);
        }, async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, 2, ct);
            Assert.Equal(status, Text(root, "tenants_status"));
            if (status == "not_collected")
            {
                Assert.Contains("is an Azure SQL Database, which has no user-configured Resource Governor workload groups", Text(root, "tenants_note"), StringComparison.Ordinal);
                Assert.Contains("This is a permanent engine gap, not a collection outage.", Text(root, "tenants_note"), StringComparison.Ordinal);
                Assert.Equal(1.0, root.GetProperty("cpu").GetProperty("queries_multiplier_applied").GetDouble());
                Assert.NotNull(Assumption(root, "tenants_not_applied"));
            }
            else
            {
                Assert.Equal("g2", TenantOf(root));
            }
        });
    }

    [Fact]
    public async Task A_PostgreSQL_target_answers_at_today_with_workload_group_tenants_not_collected()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.RegisterServerAsync(c, PostgresId, PostgresServer, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", PostgresId);
            await CpuAsync(c, ct, PostgresId, PostgresServer);
        }, async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, 2, ct, server: PostgresServer);
            Assert.Equal("not_collected", Text(root, "tenants_status"));
            Assert.Contains("collects no SQL Server Resource Governor workload group CPU", Text(root, "tenants_note"), StringComparison.Ordinal);
            Assert.Equal(1.0, root.GetProperty("cpu").GetProperty("queries_multiplier_applied").GetDouble());
        });
    }

    [Fact]
    public async Task A_server_with_only_internal_and_default_answers_empty_with_the_edition_sentence()
    {
        await WithStoreAsync((c, ct) => SeedAsync(c, ct, userGroups: false), async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, 2, ct);
            Assert.Equal("empty", Text(root, "tenants_status"));
            Assert.Contains("only the internal and default workload groups", Text(root, "tenants_note"), StringComparison.Ordinal);
            // #11073: the note's whole sentence follows a period, not a colon, and names the include list in words.
            Assert.StartsWith("The tenants were not applied, so every section answers at today's queries. This server has only", Text(root, "tenants_note"), StringComparison.Ordinal);
            Assert.Contains("The default group is a tenant only when the tenant include list names default exactly.", Text(root, "tenants_note"), StringComparison.Ordinal);
            Assert.DoesNotContain("tenant_include", Text(root, "tenants_note"), StringComparison.Ordinal);
            // #11073: with no server properties row the note makes no edition claim.
            Assert.Contains("so there is no tenant workload group to add more of. The store holds no edition for this server, and no user workload group was read. The default group", Text(root, "tenants_note"), StringComparison.Ordinal);
            Assert.Equal(1.0, root.GetProperty("cpu").GetProperty("queries_multiplier_applied").GetDouble());
        });
    }

    /// <summary>#11073: the empty group note gives the edition sentence of the server's own edition, from its newest server properties
    /// row: Standard before SQL Server 2025 holds only internal and default, SQL Server 2025 Standard and Enterprise can define user groups,
    /// and Express has no Resource Governor in any version, SQL Server 2025 included.</summary>
    [Theory]
    [InlineData(2, "16.0.4135.4", "Standard Edition (64-bit)", "It runs a Standard or Web edition before SQL Server 2025, which holds only those two.")]
    [InlineData(2, "17.0.1000.7", "Standard Edition (64-bit)", "Its edition can define user workload groups from SQL Server 2025, and no user group was read.")]
    [InlineData(3, "16.0.4135.4", "Enterprise Edition (64-bit)", "Its edition can define user workload groups, and no user group was read.")]
    [InlineData(4, "16.0.4135.4", "Express Edition (64-bit)", "It runs Express edition, which has no Resource Governor and holds only those two.")]
    [InlineData(4, "17.0.1000.7", "Express Edition (64-bit)", "It runs Express edition, which has no Resource Governor and holds only those two.")]
    public async Task The_empty_group_note_names_the_servers_own_edition(int engineEdition, string productVersion, string edition, string sentence)
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, ct, userGroups: false);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, engine_edition, cpu_count, socket_count, cores_per_socket) VALUES ($1, $2, $3, $4, $5, $6, $7, 8, 1, 8)",
                PerformanceMonitor.Collectors.CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-1)), BoxId, BoxServer, edition, productVersion, engineEdition);
        }, async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, 2, ct);
            Assert.Equal("empty", Text(root, "tenants_status"));
            Assert.Contains("so there is no tenant workload group to add more of. " + sentence + " The default group is a tenant only", Text(root, "tenants_note"), StringComparison.Ordinal);
        });
    }

    /// <summary>#11073: a failed edition read leaves the empty group note saying the edition could not be read, not that the store holds
    /// none, and the section still answers empty, not failed. The server has an edition row, so only the fault keeps the edition out of
    /// the note. The read is made once.</summary>
    [Fact]
    public async Task A_failed_edition_read_leaves_the_section_empty_with_no_edition_claim()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, ct, userGroups: false);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, engine_edition, cpu_count, socket_count, cores_per_socket) VALUES ($1, $2, $3, $4, $5, $6, $7, 8, 1, 8)",
                PerformanceMonitor.Collectors.CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-1)), BoxId, BoxServer, "Standard Edition (64-bit)", "16.0.4135.4", 2);
        }, async (postgres, ct) =>
        {
            var reads = new System.Runtime.CompilerServices.StrongBox<int>();
            DarlingMcpHeadroomTenants.EditionReadsForTests.Value = reads;
            DarlingMcpHeadroomTenants.EditionReadFaultForTests.Value = new InvalidOperationException("edition read fault for the test");
            try
            {
                var root = await AnswerAsync(postgres, 2, ct);
                Assert.Equal("empty", Text(root, "tenants_status"));
                string note = Text(root, "tenants_note")!;
                Assert.Contains("so there is no tenant workload group to add more of. Its edition could not be read from the store, so this note does not say whether its edition can define user workload groups. The default group", note, StringComparison.Ordinal);
                Assert.DoesNotContain("holds no edition", note, StringComparison.Ordinal);
                Assert.Equal(1.0, root.GetProperty("cpu").GetProperty("queries_multiplier_applied").GetDouble());
                Assert.Equal(1, reads.Value);
            }
            finally
            {
                DarlingMcpHeadroomTenants.EditionReadFaultForTests.Value = null;
                DarlingMcpHeadroomTenants.EditionReadsForTests.Value = null;
            }
        });
    }

    /// <summary>#11073: a window with no group row answers empty saying no workload group CPU was read, a note that names no edition, so
    /// the edition is not read. The server has an edition row, and the counting hook sees every edition read this answer makes.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_window_with_no_group_row_makes_no_edition_read(bool runsLogged)
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, BoxId, BoxServer);
            if (runsLogged)
            {
                await DarlingMcpTestData.ExecAsync(c, ct,
                    @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, drain_rows_read)
VALUES (901, $1, $2, 'resource_governor_stats', $3, 5, 'SUCCESS', 0, NULL)",
                    BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf.AddDays(-1)));
            }
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, engine_edition, cpu_count, socket_count, cores_per_socket) VALUES ($1, $2, $3, $4, $5, $6, $7, 8, 1, 8)",
                PerformanceMonitor.Collectors.CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-1)), BoxId, BoxServer, "Standard Edition (64-bit)", "16.0.4135.4", 2);
        }, async (postgres, ct) =>
        {
            var reads = new System.Runtime.CompilerServices.StrongBox<int>();
            DarlingMcpHeadroomTenants.EditionReadsForTests.Value = reads;
            try
            {
                var root = await AnswerAsync(postgres, 2, ct);
                Assert.Equal("empty", Text(root, "tenants_status"));
                Assert.Contains("No workload group CPU was read for this server in the window", Text(root, "tenants_note"), StringComparison.Ordinal);
                Assert.Equal(0, reads.Value);
            }
            finally
            {
                DarlingMcpHeadroomTenants.EditionReadsForTests.Value = null;
            }
        });
    }

    /// <summary>#11054: the note's subject follows tenants_to_add, "The tenant was" for 1.</summary>
    [Theory]
    [InlineData(1, "The tenant was")]
    [InlineData(2, "The tenants were")]
    public async Task A_window_whose_only_runs_failed_on_permissions_answers_unavailable_naming_view_server_state(int tenantsToAdd, string subject)
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, BoxId, BoxServer);
            /* The collector ran and was denied every time: no group row, only PERMISSIONS runs in the window. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, drain_rows_read)
SELECT 900 + n, $1, $2, 'resource_governor_stats', $3::timestamp + n * interval '1 hour', 5, 'PERMISSIONS', 0, NULL
FROM generate_series(1, 3) AS n",
                BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf.AddDays(-1)));
        }, async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, tenantsToAdd, ct);
            Assert.Equal("unavailable", Text(root, "tenants_status"));
            string note = Text(root, "tenants_note")!;
            Assert.StartsWith(subject + " not applied, so every section answers at today's queries: every resource_governor_stats run for "
                + BoxServer + " in the window (3) failed on permissions, so no workload group CPU was read.", note, StringComparison.Ordinal);
            Assert.Contains("VIEW SERVER STATE", note, StringComparison.Ordinal);
            Assert.Contains("on SQL Server 2022 and later VIEW SERVER PERFORMANCE STATE is enough", note, StringComparison.Ordinal);
            Assert.DoesNotContain("has not run", note, StringComparison.Ordinal);
            Assert.Equal(1.0, root.GetProperty("cpu").GetProperty("queries_multiplier_applied").GetDouble());
        });
    }

    /// <summary>#10975: runs that all failed, not all on permissions, answer unavailable naming the statuses they logged: the collector
    /// ran, so it is never "has not run", and a mix with one permission failure is failed runs, not a missing grant. The note's subject
    /// follows tenants_to_add (#11054), "The tenant was" for 1.</summary>
    [Theory]
    [InlineData("ERROR,ERROR,ERROR", "logged as ERROR (3)", 2)]
    [InlineData("PERMISSIONS,ERROR", "logged as ERROR (1), PERMISSIONS (1)", 2)]
    [InlineData("ERROR,ERROR,ERROR", "logged as ERROR (3)", 1)]
    public async Task A_window_whose_runs_all_failed_answers_unavailable_naming_the_logged_statuses(string statuses, string logged, int tenantsToAdd)
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, BoxId, BoxServer);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, drain_rows_read)
SELECT 900 + s.n, $1, $2, 'resource_governor_stats', $3::timestamp + s.n * interval '1 hour', 5, s.status, 0, NULL
FROM unnest(string_to_array($4, ',')) WITH ORDINALITY AS s(status, n)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf.AddDays(-1)), statuses);
        }, async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, tenantsToAdd, ct);
            Assert.Equal("unavailable", Text(root, "tenants_status"));
            string note = Text(root, "tenants_note")!;
            string subject = tenantsToAdd == 1 ? "The tenant was" : "The tenants were";
            int runs = statuses.Split(',').Length;
            Assert.StartsWith(string.Create(CultureInfo.InvariantCulture, $"{subject} not applied, so every section answers at today's queries: every resource_governor_stats run for {BoxServer} in the window ({runs}) failed, {logged}, so no workload group CPU was read."), note, StringComparison.Ordinal);
            Assert.DoesNotContain("has not run", note, StringComparison.Ordinal);
            Assert.DoesNotContain("VIEW SERVER STATE", note, StringComparison.Ordinal);
            Assert.Equal(1.0, root.GetProperty("cpu").GetProperty("queries_multiplier_applied").GetDouble());
        });
    }

    /// <summary>#10975, a guard on existing behavior: one server CPU hour with no group CPU is counted under the unit's own key.</summary>
    [Fact]
    public async Task An_hour_with_server_cpu_and_no_group_cpu_stays_counted_under_the_workload_group_key()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, "DELETE FROM collect.resource_governor_stats WHERE server_id = $1 AND collection_time = $2",
                BoxId, DarlingMcpTestData.Naive(AsOf.AddDays(-2).AddMinutes(30)));
        }, async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, 2, ct);
            Assert.Equal("ok", Text(root, "tenants_status"));
            Assert.Equal(1, root.GetProperty("tenants").GetProperty("attributed_share").GetProperty("workload_group_cpu_not_collected_hours").GetInt32());
        });
    }

    /// <summary>#11158: internal at 30% and default at 20% of server CPU every hour, and the one user group g1 at
    /// <paramref name="userGroupShare"/> of it, each collected at half past over its hour.</summary>
    private static Task SplitGroupCpuAsync(NpgsqlConnection c, CancellationToken ct, double userGroupShare) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.resource_governor_stats
    (collection_id, collection_time, server_id, server_name, group_id, group_name, pool_id, statistics_start_time, total_cpu_usage_ms,
     total_request_count, delta_cpu_usage_ms, delta_request_count, delta_pool_cpu_usage_ms, sample_interval_seconds)
SELECT (extract(epoch FROM t)::bigint / 3600) * 100 + d.n, t + interval '30 minutes', $1, $2, d.n, d.g, 2, $3::timestamp - interval '1 day', 0, 0,
       round(d.share * " + ServerPercentSql + @" / 100.0 * 8 * 3600 * 1000)::bigint, 10, 0, 3600
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t
CROSS JOIN (VALUES (1, 'internal', 0.30::float8), (2, 'default', 0.20::float8), (256, 'g1', $6::float8)) AS d(n, g, share)",
            BoxId, BoxServer, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(AsOf), DarlingMcpTestData.Naive(BurstDay), userGroupShare);

    /// <summary>#11158: the attributed share is split into internal and default and the one user group, each part in its own numbers,
    /// over the 504 counted hours. With g1 at 0% the whole 50% is internal and default and the sentence says no user group used CPU, and
    /// with g1 at 30% the share is 80%, 50% of it internal and default and 30% g1.</summary>
    [Theory]
    [InlineData(0.0, 50.0, 0.0, "The CPU tied to workload groups is 50% of server CPU over the 504 hours both measured: 50% in the internal and default groups, and 0% in the 1 user group. No user group used CPU in those hours. The CPU not tied to a workload group moves with the checked line.")]
    [InlineData(0.30, 80.0, 30.0, "The CPU tied to workload groups is 80% of server CPU over the 504 hours both measured: 50% in the internal and default groups, and 30% in the 1 user group. The CPU not tied to a workload group moves with the checked line.")]
    public async Task The_attributed_share_splits_internal_and_default_from_the_user_group(double userGroupShare, double share, double userShare, string sentence)
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, BoxId, BoxServer);
            await SplitGroupCpuAsync(c, ct, userGroupShare);
        }, async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, 1, ct);
            Assert.Equal("ok", Text(root, "tenants_status"));
            var attributed = root.GetProperty("tenants").GetProperty("attributed_share");
            Assert.Equal(504, attributed.GetProperty("counted_hours").GetInt32());
            Assert.Equal(share, attributed.GetProperty("share_percent").GetDouble(), 2);
            Assert.Equal(userShare, attributed.GetProperty("user_groups_share_percent").GetDouble(), 2);
            Assert.Equal(sentence, attributed.GetProperty("sentence").GetString());
        });
    }

    /// <summary>#11158: a tenant_include entry of exactly default makes default a user group, so its 20% moves to the user part, and a
    /// group the include leaves out (g1 under an include of default alone) stays in the other part beside internal.</summary>
    [Fact]
    public async Task A_tenant_include_of_default_counts_default_as_a_user_group_in_the_split()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, BoxId, BoxServer);
            await SplitGroupCpuAsync(c, ct, 0.30);
        }, async (postgres, ct) =>
        {
            var both = (await AnswerAsync(postgres, 1, ct, include: "default,g1")).GetProperty("tenants").GetProperty("attributed_share");
            Assert.Equal(80.0, both.GetProperty("share_percent").GetDouble(), 2);
            Assert.Equal(50.0, both.GetProperty("user_groups_share_percent").GetDouble(), 2);
            Assert.Equal("The CPU tied to workload groups is 80% of server CPU over the 504 hours both measured: 30% in the internal group, and 50% in the 2 user groups. The CPU not tied to a workload group moves with the checked line.",
                both.GetProperty("sentence").GetString());

            var defaultOnly = (await AnswerAsync(postgres, 1, ct, include: "default")).GetProperty("tenants").GetProperty("attributed_share");
            Assert.Equal(80.0, defaultOnly.GetProperty("share_percent").GetDouble(), 2);
            Assert.Equal(20.0, defaultOnly.GetProperty("user_groups_share_percent").GetDouble(), 2);
            Assert.Equal("The CPU tied to workload groups is 80% of server CPU over the 504 hours both measured: 60% in the internal group and the 1 group tenant_include and tenant_exclude leave out, and 20% in the 1 user group. The CPU not tied to a workload group moves with the checked line.",
                defaultOnly.GetProperty("sentence").GetString());
        });
    }

    /// <summary>#10975: with as_of on the hour, as_of's hour holds only the row stamped at as_of, whose interval lies in the hour
    /// before. 60 requests at 04:30 and 60 at 05:00, each over half an hour, in (04:00, 05:00] are 120 an hour, not 60.</summary>
    [Fact]
    public async Task An_as_of_on_the_hour_adds_no_empty_hour_to_the_requests_divisor()
    {
        var hour = AsOf.AddHours(-20);
        await WithStoreAsync(
            (c, ct) => DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.resource_governor_stats
    (collection_id, collection_time, server_id, server_name, group_id, group_name, pool_id, statistics_start_time, total_cpu_usage_ms,
     total_request_count, delta_cpu_usage_ms, delta_request_count, delta_pool_cpu_usage_ms, sample_interval_seconds)
SELECT 7000 + n, $3::timestamp + n * interval '30 minutes', $1, $2, 257, 'g2', 2, $3::timestamp - interval '1 day', 0, 0, 1000, 60, 0, 1800
FROM generate_series(1, 2) AS n",
                BoxId, BoxServer, DarlingMcpTestData.Naive(hour)),
            async (postgres, ct) =>
            {
                var read = await DarlingPerfCastWorkloadGroupReader.ReadAsync(postgres, BoxId, TimeSpan.FromHours(1), hour.AddHours(1), TimeSpan.FromSeconds(30), ct);
                var g2 = Assert.Single(read.Groups);
                Assert.Equal(120, g2.MeanRequestsPerHour!.Value, 6);
            });
    }

    /// <summary>#10975: with as_of on the hour, the requests stamped at as_of are over the hour before. In (02:00, 05:00]: 60 requests
    /// at 03:00 over (02:30, 03:00], 60 at 03:30, a restart's baseline at 04:00 and 120 requests at 05:00 over the hour from 04:00. A row
    /// stamped on the hour is in the hour before (#11004): the 03:00 row is in hour 02, the 03:30 row and the baseline, which counts
    /// nothing, in hour 03, and the 05:00 row in hour 04. Hours 02, 03 and 04 hold 60, 60 and 120, each over its whole hour (#10893): 240
    /// requests over 3 hours are 80 an hour, and as_of's own hour holds none.</summary>
    [Fact]
    public async Task Requests_stamped_at_an_as_of_on_the_hour_count_the_hour_before_as_their_span()
    {
        var two = AsOf.AddHours(-22);
        await WithStoreAsync(
            (c, ct) => DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.resource_governor_stats
    (collection_id, collection_time, server_id, server_name, group_id, group_name, pool_id, statistics_start_time, total_cpu_usage_ms,
     total_request_count, delta_cpu_usage_ms, delta_request_count, delta_pool_cpu_usage_ms, sample_interval_seconds)
SELECT 7100 + r.n, $3::timestamp + r.at, $1, $2, 257, 'g2', 2, $3::timestamp - interval '1 day', 0, 0, 1000, r.requests, 0, r.secs
FROM (VALUES (1, interval '1 hour', 60, 1800), (2, interval '90 minutes', 60, 1800), (3, interval '2 hours', 999, 0), (4, interval '3 hours', 120, 3600)) AS r(n, at, requests, secs)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(two)),
            async (postgres, ct) =>
            {
                var read = await DarlingPerfCastWorkloadGroupReader.ReadAsync(postgres, BoxId, TimeSpan.FromHours(3), two.AddHours(3), TimeSpan.FromSeconds(30), ct);
                var g2 = Assert.Single(read.Groups);
                Assert.Equal(new double?[] { 60, 60, 120, null }, g2.Requests);
                Assert.Equal(80, g2.MeanRequestsPerHour!.Value, 6);
            });
    }

    /// <summary>#11004: the same rows read at an as_of of 05:00:00 and of 05:00:01, three hours back, give the same CPU per hour and the
    /// same request rate: no row enters or leaves the window. g2 logs 1000 ms and 60 requests over each half hour, stamped 03:30, 04:00,
    /// 04:30 and 05:00. The rows stamped on the hour are in the hour before, so hours 03 and 04 hold 2000 ms and 120 requests each at both
    /// as_ofs, and the cut-short hour 05 at 05:00:01 holds nothing.</summary>
    [Fact]
    public async Task A_row_stamped_on_the_hour_counts_the_same_at_an_as_of_on_the_hour_and_one_second_past_it()
    {
        var two = AsOf.AddHours(-22);
        await WithStoreAsync(
            (c, ct) => DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.resource_governor_stats
    (collection_id, collection_time, server_id, server_name, group_id, group_name, pool_id, statistics_start_time, total_cpu_usage_ms,
     total_request_count, delta_cpu_usage_ms, delta_request_count, delta_pool_cpu_usage_ms, sample_interval_seconds)
SELECT 7200 + n, $3::timestamp + interval '1 hour' + n * interval '30 minutes', $1, $2, 257, 'g2', 2, $3::timestamp - interval '1 day', 0, 0, 1000, 60, 0, 1800
FROM generate_series(1, 4) AS n",
                BoxId, BoxServer, DarlingMcpTestData.Naive(two)),
            async (postgres, ct) =>
            {
                var onHour = Assert.Single((await DarlingPerfCastWorkloadGroupReader.ReadAsync(postgres, BoxId, TimeSpan.FromHours(3), two.AddHours(3), TimeSpan.FromSeconds(30), ct)).Groups);
                var past = Assert.Single((await DarlingPerfCastWorkloadGroupReader.ReadAsync(postgres, BoxId, TimeSpan.FromHours(3), two.AddHours(3).AddSeconds(1), TimeSpan.FromSeconds(30), ct)).Groups);
                Assert.Equal(new double?[] { null, 2000, 2000, null }, onHour.CpuMs);
                Assert.Equal(onHour.CpuMs, past.CpuMs);
                Assert.Equal(new double?[] { null, 120, 120, null }, onHour.Requests);
                Assert.Equal(onHour.Requests, past.Requests);
                Assert.Equal(120, onHour.MeanRequestsPerHour!.Value, 6);
                Assert.Equal(120, past.MeanRequestsPerHour!.Value, 6);
            });
    }

    /// <summary>#11004: a lookback that is not whole hours, with an as_of on the hour, trims the row stamped at as_of to its part inside
    /// the window, the span it divides by. Over (04:30, 05:00], the row at 05:00 over the hour from 04:00 (1000 ms, 120 requests) is in
    /// hour 04 and counts its half inside the window: 500 ms and 60 requests over half an hour, 120 an hour, not 120 untrimmed requests over
    /// the trimmed half hour.</summary>
    [Fact]
    public async Task A_lookback_of_part_of_an_hour_trims_the_row_stamped_at_an_as_of_on_the_hour()
    {
        var five = AsOf.AddHours(-19);
        await WithStoreAsync(
            (c, ct) => DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.resource_governor_stats
    (collection_id, collection_time, server_id, server_name, group_id, group_name, pool_id, statistics_start_time, total_cpu_usage_ms,
     total_request_count, delta_cpu_usage_ms, delta_request_count, delta_pool_cpu_usage_ms, sample_interval_seconds)
VALUES (7300, $3::timestamp, $1, $2, 257, 'g2', 2, $3::timestamp - interval '1 day', 0, 0, 1000, 120, 0, 3600)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(five)),
            async (postgres, ct) =>
            {
                var read = await DarlingPerfCastWorkloadGroupReader.ReadAsync(postgres, BoxId, TimeSpan.FromMinutes(30), five, TimeSpan.FromSeconds(30), ct);
                var g2 = Assert.Single(read.Groups);
                Assert.Equal(500, g2.CpuMs[0]!.Value, 6);
                Assert.Equal(60, g2.Requests[0]!.Value, 6);
                Assert.Equal(120, g2.MeanRequestsPerHour!.Value, 6);
            });
    }

    /// <summary>#11004: PostgreSQL keeps microseconds, so an as_of one tick (100 ns) past 05:00 is 05:00 to the SQL, and the read gives
    /// the same answer as at 05:00, to the last bit. Over (02:00, 05:00], the row at 02:30 over the hour from 01:30 (1000 ms, 60 requests)
    /// starts before the window and is in the whole first hour, counted whole: 60 requests over that whole hour, 60 an hour.</summary>
    [Fact]
    public async Task An_as_of_one_tick_past_the_hour_reads_the_same_as_on_the_hour()
    {
        var five = AsOf.AddHours(-19);
        await WithStoreAsync(
            (c, ct) => DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.resource_governor_stats
    (collection_id, collection_time, server_id, server_name, group_id, group_name, pool_id, statistics_start_time, total_cpu_usage_ms,
     total_request_count, delta_cpu_usage_ms, delta_request_count, delta_pool_cpu_usage_ms, sample_interval_seconds)
VALUES (7400, $3::timestamp - interval '150 minutes', $1, $2, 257, 'g2', 2, $3::timestamp - interval '1 day', 0, 0, 1000, 60, 0, 3600)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(five)),
            async (postgres, ct) =>
            {
                var onHour = await DarlingPerfCastWorkloadGroupReader.ReadAsync(postgres, BoxId, TimeSpan.FromHours(3), five, TimeSpan.FromSeconds(30), ct);
                var past = await DarlingPerfCastWorkloadGroupReader.ReadAsync(postgres, BoxId, TimeSpan.FromHours(3), five.AddTicks(1), TimeSpan.FromSeconds(30), ct);
                var g2 = Assert.Single(onHour.Groups);
                var g2Past = Assert.Single(past.Groups);
                Assert.Equal(new double?[] { 1000, null, null, null }, g2.CpuMs);
                Assert.Equal(new double?[] { 60, null, null, null }, g2.Requests);
                Assert.Equal(60, g2.MeanRequestsPerHour!.Value, 6);
                Assert.Equal(onHour.HoursUtc, past.HoursUtc);
                Assert.Equal(g2.CpuMs, g2Past.CpuMs);
                Assert.Equal(g2.Requests, g2Past.Requests);
                Assert.Equal(g2.MeanRequestsPerHour, g2Past.MeanRequestsPerHour);
            });
    }

    /// <summary>#11004, #11016: a window with a cut first hour and a cut last hour. Over (04:45, 05:15]: the row at 05:00 over the hour
    /// from 04:00 (1000 ms, 120 requests) is in hour 04 and counts its quarter inside the window, 250 ms and 30 requests. The row at 05:15
    /// over the half hour from 04:45 (1000 ms, 90 requests) is in hour 05, which as_of cuts, so it counts only its part after 05:00, the
    /// hour's start: a quarter hour of its half hour, 500 ms and 45 requests. Each hour covers a quarter hour, so 75 requests over half an
    /// hour are 150 an hour.</summary>
    [Fact]
    public async Task A_window_cut_at_both_ends_trims_each_edge_hour_to_its_part_inside_the_window()
    {
        var five = AsOf.AddHours(-19);
        await WithStoreAsync(
            (c, ct) => DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.resource_governor_stats
    (collection_id, collection_time, server_id, server_name, group_id, group_name, pool_id, statistics_start_time, total_cpu_usage_ms,
     total_request_count, delta_cpu_usage_ms, delta_request_count, delta_pool_cpu_usage_ms, sample_interval_seconds)
VALUES (7500, $3::timestamp, $1, $2, 257, 'g2', 2, $3::timestamp - interval '1 day', 0, 0, 1000, 120, 0, 3600),
       (7501, $3::timestamp + interval '15 minutes', $1, $2, 257, 'g2', 2, $3::timestamp - interval '1 day', 0, 0, 1000, 90, 0, 1800)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(five)),
            async (postgres, ct) =>
            {
                var read = await DarlingPerfCastWorkloadGroupReader.ReadAsync(postgres, BoxId, TimeSpan.FromMinutes(30), five.AddMinutes(15), TimeSpan.FromSeconds(30), ct);
                Assert.Equal(new[] { five.AddHours(-1), five }, read.HoursUtc);
                var g2 = Assert.Single(read.Groups);
                Assert.Equal(2, g2.CpuMs.Count);
                Assert.Equal(250, g2.CpuMs[0]!.Value, 6);
                Assert.Equal(500, g2.CpuMs[1]!.Value, 6);
                Assert.Equal(30, g2.Requests[0]!.Value, 6);
                Assert.Equal(45, g2.Requests[1]!.Value, 6);
                Assert.Equal(150, g2.MeanRequestsPerHour!.Value, 6);
            });
    }

    /// <summary>#11016: a window inside one hour, so its one hour is cut at both ends. Over (05:10, 05:40]: the row at 05:30 over the half
    /// hour from 05:00 (1000 ms, 60 requests) starts before the window and counts its part after 05:10, 20 of its 30 minutes: 666.67 ms and
    /// 40 requests. The row at 05:40 over the 10 minutes from 05:30 (1000 ms, 30 requests) lies inside the window whole. The row at 05:50 is
    /// after as_of. The hour covers half an hour, so 70 requests are 140 an hour.</summary>
    [Fact]
    public async Task A_window_inside_one_hour_trims_that_hour_from_the_window_start()
    {
        var five = AsOf.AddHours(-19);
        await WithStoreAsync(
            (c, ct) => DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.resource_governor_stats
    (collection_id, collection_time, server_id, server_name, group_id, group_name, pool_id, statistics_start_time, total_cpu_usage_ms,
     total_request_count, delta_cpu_usage_ms, delta_request_count, delta_pool_cpu_usage_ms, sample_interval_seconds)
VALUES (7600, $3::timestamp + interval '30 minutes', $1, $2, 257, 'g2', 2, $3::timestamp - interval '1 day', 0, 0, 1000, 60, 0, 1800),
       (7601, $3::timestamp + interval '40 minutes', $1, $2, 257, 'g2', 2, $3::timestamp - interval '1 day', 0, 0, 1000, 30, 0, 600),
       (7602, $3::timestamp + interval '50 minutes', $1, $2, 257, 'g2', 2, $3::timestamp - interval '1 day', 0, 0, 1000, 500, 0, 600)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(five)),
            async (postgres, ct) =>
            {
                var read = await DarlingPerfCastWorkloadGroupReader.ReadAsync(postgres, BoxId, TimeSpan.FromMinutes(30), five.AddMinutes(40), TimeSpan.FromSeconds(30), ct);
                Assert.Equal(new[] { five }, read.HoursUtc);
                var g2 = Assert.Single(read.Groups);
                Assert.Equal(1000 + 1000 * 2.0 / 3, Assert.Single(g2.CpuMs)!.Value, 6);
                Assert.Equal(70, Assert.Single(g2.Requests)!.Value, 6);
                Assert.Equal(140, g2.MeanRequestsPerHour!.Value, 6);
            });
    }

    /// <summary>#11016: each end of the window is cut to the microsecond on its own. With as_of 5 ticks past 05:00 and a lookback of
    /// 3 hours and 3 ticks, as_of minus the lookback is 2 ticks past 02:00, which cuts to 02:00:00 exactly: the window is (02:00, 05:00],
    /// the same as a whole 3 hours back from 05:00. Cutting as_of first and then taking the lookback from it gives 3 ticks before 02:00,
    /// which cuts to 01:59:59.999999 and lets in the row stamped at 02:00 (and its hour 01). The 03:30 row over the half hour from 03:00
    /// (1000 ms, 60 requests) is inside both windows: 1000 ms and 60 requests in hour 03, 60 an hour. The same rows then guard the end
    /// cut (as_of 10 and 15 ticks past 05:00 give one request rate) and the empty window a lookback under 1 us can cut to.</summary>
    [Fact]
    public async Task A_lookback_with_sub_microsecond_ticks_starts_the_window_at_as_of_minus_the_lookback_cut()
    {
        var five = AsOf.AddHours(-19);
        await WithStoreAsync(
            (c, ct) => DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.resource_governor_stats
    (collection_id, collection_time, server_id, server_name, group_id, group_name, pool_id, statistics_start_time, total_cpu_usage_ms,
     total_request_count, delta_cpu_usage_ms, delta_request_count, delta_pool_cpu_usage_ms, sample_interval_seconds)
VALUES (7700, $3::timestamp - interval '3 hours', $1, $2, 257, 'g2', 2, $3::timestamp - interval '1 day', 0, 0, 1000, 60, 0, 3600),
       (7701, $3::timestamp - interval '90 minutes', $1, $2, 257, 'g2', 2, $3::timestamp - interval '1 day', 0, 0, 1000, 60, 0, 1800),
       (7702, $3::timestamp + interval '1 microsecond', $1, $2, 258, 'g3', 2, $3::timestamp - interval '1 day', 0, 0, 60, 60, 0, 60),
       (7703, $3::timestamp - interval '4 hours', $1, $2, 257, 'g2', 2, $3::timestamp - interval '1 day', 0, 0, 1000, 60, 0, 3600)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(five)),
            async (postgres, ct) =>
            {
                var whole = await DarlingPerfCastWorkloadGroupReader.ReadAsync(postgres, BoxId, TimeSpan.FromHours(3), five, TimeSpan.FromSeconds(30), ct);
                var ticks = await DarlingPerfCastWorkloadGroupReader.ReadAsync(postgres, BoxId, TimeSpan.FromHours(3).Add(TimeSpan.FromTicks(3)), five.AddTicks(5), TimeSpan.FromSeconds(30), ct);
                Assert.Equal(new[] { five.AddHours(-3), five.AddHours(-2), five.AddHours(-1), five }, ticks.HoursUtc);
                Assert.Equal(whole.HoursUtc, ticks.HoursUtc);
                var g2 = Assert.Single(ticks.Groups);
                Assert.Equal(new double?[] { null, 1000, null, null }, g2.CpuMs);
                Assert.Equal(new double?[] { null, 60, null, null }, g2.Requests);
                Assert.Equal(60, g2.MeanRequestsPerHour!.Value, 6);
                var g2Whole = Assert.Single(whole.Groups);
                Assert.Equal(g2Whole.CpuMs, g2.CpuMs);
                Assert.Equal(g2Whole.Requests, g2.Requests);

                /* The end cut: g3's row at 05:00:00.000001 over the minute before it (60 ms, 60 requests) is in hour 05, which as_of cuts, so
                   only its 1 us after 05:00 counts: 1/60,000,000 of it, 1e-6 requests, over a covered 1 us, 3600 an hour. as_of 10 ticks past
                   05:00 is that microsecond exactly, and 15 ticks past cuts to it, so both read 3600. With as_of uncut, the 15-tick read
                   divides by 1.5 us: 2400. */
                var atMicrosecond = await DarlingPerfCastWorkloadGroupReader.ReadAsync(postgres, BoxId, TimeSpan.FromHours(3), five.AddTicks(10), TimeSpan.FromSeconds(30), ct);
                var pastMicrosecond = await DarlingPerfCastWorkloadGroupReader.ReadAsync(postgres, BoxId, TimeSpan.FromHours(3), five.AddTicks(15), TimeSpan.FromSeconds(30), ct);
                var g3 = atMicrosecond.Groups.Single(g => g.GroupName == "g3");
                var g3Past = pastMicrosecond.Groups.Single(g => g.GroupName == "g3");
                Assert.Equal(1e-6, g3.Requests[3]!.Value, 12);
                Assert.Equal(3600, g3.MeanRequestsPerHour!.Value, 3);
                Assert.Equal(3600, g3Past.MeanRequestsPerHour!.Value, 3);
                Assert.Equal(g3.MeanRequestsPerHour, g3Past.MeanRequestsPerHour);

                /* The empty window: as_of 5 ticks past 01:00 and a 3-tick lookback cut to (01:00, 01:00], which holds no instant, so g2's row
                   stamped at 01:00 is not read. Taking the lookback from the cut as_of would start at 00:59:59.999999 and read it. */
                var empty = await DarlingPerfCastWorkloadGroupReader.ReadAsync(postgres, BoxId, TimeSpan.FromTicks(3), five.AddHours(-4).AddTicks(5), TimeSpan.FromSeconds(30), ct);
                Assert.Equal(new[] { five.AddHours(-4) }, empty.HoursUtc);
                Assert.Empty(empty.Groups);
            });
    }

    /// <summary>#10975: runs logged in the window with no group row (the rows aged out, or were never written) answer empty saying so,
    /// not that the collector has not run. SUCCESS or SKIPPED runs alone, or mixed with a failure, are not all failed.</summary>
    [Theory]
    [InlineData("SUCCESS")]
    [InlineData("SUCCESS,SUCCESS")]
    [InlineData("SKIPPED,SKIPPED")]
    [InlineData("SUCCESS,ERROR")]
    [InlineData("SKIPPED,ERROR")]
    public async Task Runs_logged_with_no_group_row_say_the_rows_are_not_stored_not_that_the_collector_has_not_run(string statuses)
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, BoxId, BoxServer);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, drain_rows_read)
SELECT 900 + s.n, $1, $2, 'resource_governor_stats', $3::timestamp + s.n * interval '1 hour', 5, s.status, 0, NULL
FROM unnest(string_to_array($4, ',')) WITH ORDINALITY AS s(status, n)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf.AddDays(-1)), statuses);
        }, async (postgres, ct) =>
        {
            var root = await AnswerAsync(postgres, 2, ct);
            Assert.Equal("empty", Text(root, "tenants_status"));
            string note = Text(root, "tenants_note")!;
            string runs = statuses.Contains(',', StringComparison.Ordinal) ? "2 runs" : "1 run";
            Assert.Contains($"logged {runs} in it, but the store holds no workload group row for the window", note, StringComparison.Ordinal);
            Assert.Contains("aged out of the store's retention or were never written", note, StringComparison.Ordinal);
            Assert.DoesNotContain("has not run", note, StringComparison.Ordinal);
            Assert.Equal(1.0, root.GetProperty("cpu").GetProperty("queries_multiplier_applied").GetDouble());
        });
    }

    /// <summary>A second connection holds an ACCESS EXCLUSIVE lock on collect.resource_governor_stats, which only the tenant read reads,
    /// so its statement waits until the 1 s deadline ends the read. The lock is released in finally.</summary>
    [Fact]
    public async Task A_workload_group_read_past_its_deadline_leaves_every_section_at_today()
    {
        await WithStoreAsync((c, ct) => SeedAsync(c, ct), async (postgres, ct) =>
        {
            var today = await AnswerAsync(postgres, null, ct);
            await using var holder = await postgres.OpenConnectionAsync(ct);
            await using var hold = await holder.BeginTransactionAsync(ct);
            JsonElement root;
            try
            {
                await using (var lockCommand = new NpgsqlCommand("LOCK TABLE collect.resource_governor_stats IN ACCESS EXCLUSIVE MODE", holder, hold))
                {
                    await lockCommand.ExecuteNonQueryAsync(ct);
                }

                root = await AnswerAsync(postgres, 2, ct, deadline: TimeSpan.FromSeconds(1));
            }
            finally
            {
                await hold.RollbackAsync(CancellationToken.None);
            }

            Assert.Equal("failed", Text(root, "tenants_status"));
            Assert.Contains("their read did not finish", Text(root, "tenants_note"), StringComparison.Ordinal);
            Assert.Equal(1.0, root.GetProperty("cpu").GetProperty("queries_multiplier_applied").GetDouble());
            Assert.Equal(today.GetProperty("cpu").GetProperty("projected_weekly_peak_percent").GetDouble(),
                root.GetProperty("cpu").GetProperty("projected_weekly_peak_percent").GetDouble());
        });
    }
}
