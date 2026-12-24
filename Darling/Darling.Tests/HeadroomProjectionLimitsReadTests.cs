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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10526: the limits section of get_headroom_projection on a live scratch store: a served section with an edition core cap crossed at
/// growth, a PostgreSQL target, a server with no server_properties row, a read that fails, many crossed files bounded under the reply
/// budget while the CPU days and hours still page, the CPU, storage and limits sections together at their listing caps with the longest
/// names inside the reply budget, and database_name narrowing the file findings.
/// </summary>
[Collection("live-postgres")]
public sealed class HeadroomProjectionLimitsReadLiveTests
{
    private const string BoxServer = "darling-headroom-limits-box";
    private const string PostgresServer = "darling-headroom-limits-pg";
    private static readonly int BoxId = ServerIdHelper.GetDeterministicHashCode(BoxServer);
    private static readonly int PostgresId = ServerIdHelper.GetDeterministicHashCode(PostgresServer);

    /* The clock: every read is anchored at as_of, never the wall clock. */
    private static readonly DateTime AsOf = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
    private static string AsOfText => AsOf.ToString("o", CultureInfo.InvariantCulture);

    private static async Task WithStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> seed, Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the headroom limits live tests (they mint their own scratch database).");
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

    /// <summary>
    /// A flat CPU percent over half the 80% limit. At or under half the limit the CPU answer is quiet and lists no projected day, and
    /// these tests read the days beside the limits section.
    /// </summary>
    private const int Busy = 60;

    /// <summary>Minute CPU rows at a flat percent from <paramref name="from"/> to <paramref name="to"/>.</summary>
    private static Task FlatMinutesAsync(NpgsqlConnection c, CancellationToken ct, int serverId, string server, DateTime from, DateTime to, int percent) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t, $5, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
            serverId, server, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(to), percent);

    /// <summary>One cpu_scheduler_stats row per hour: <paramref name="cpuCount"/> CPUs and 20 of 960 worker threads, no task waiting.</summary>
    private static Task CountsAsync(NpgsqlConnection c, CancellationToken ct, int serverId, string server, DateTime from, DateTime to, int cpuCount) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_scheduler_stats
    (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
     total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, runnable_percent)
SELECT extract(epoch FROM t)::bigint * 10 + ($1::bigint % 10 + 10) % 10, t, $1, $2, 960, $5, $5, 0, 0, 20, 0, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t",
            serverId, server, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(to), cpuCount);

    /// <summary>A SQL Server 2022 Standard properties row a day before as_of.</summary>
    private static Task StandardPropertiesAsync(NpgsqlConnection c, CancellationToken ct, int cpuCount, int sockets, int coresPerSocket) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, engine_edition, cpu_count, socket_count, cores_per_socket) VALUES ($1, $2, $3, $4, 'Standard Edition (64-bit)', '16.0.4135.4', 2, $5, $6, $7)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-1)), BoxId, BoxServer, cpuCount, sockets, coresPerSocket);

    /// <summary>
    /// <paramref name="count"/> files of <paramref name="database"/> in one snapshot a day before as_of, numbered from
    /// <paramref name="firstId"/>. Full and growth disabled when <paramref name="full"/> is true, else 100 MB of unlimited growth.
    /// </summary>
    private static Task FilesAsync(NpgsqlConnection c, CancellationToken ct, string database, int firstId, int count, bool full) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.database_size_stats
    (collection_id, collection_time, server_id, server_name, database_name, file_id, file_type_desc, file_name, total_size_mb, max_size_mb,
     used_size_mb, auto_growth_mb, is_percent_growth, growth_pct)
SELECT 7000000000000 + g, $1, $2, $3, $4, g, 'ROWS', $4 || '_data_' || g::text, 100, -1, CASE WHEN $7 THEN 100 ELSE 10 END,
       CASE WHEN $7 THEN 0 ELSE 64 END, false, 0
FROM generate_series($5::int, $5::int + $6::int - 1) AS g",
            DarlingMcpTestData.Naive(AsOf.AddDays(-1)), BoxId, BoxServer, database, firstId, count, full);

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement;

    /// <summary>A page past offset 0 carries the CPU days and hours and sections_note, and none of the sections that are on the page at offset 0.</summary>
    private static void AssertLaterPageLeavesTheSectionsOff(JsonElement root, string context)
    {
        Assert.Equal(JsonValueKind.String, root.GetProperty("sections_note").ValueKind);
        foreach (var section in new[] { "storage", "storage_note", "marks_note", "limits_status", "limits", "limits_note", "maintenance_status", "maintenance", "maintenance_note", "ceilings", "tenants_status", "tenants", "tenants_note", "resize", "plan_risk" })
        {
            Assert.False(root.TryGetProperty(section, out _), $"{context}: {section} is on a page past offset 0");
        }
    }

    private static List<JsonElement> Findings(JsonElement limits) => limits.GetProperty("findings").EnumerateArray().ToList();

    /* #11073: the same load at 1.333x queries. The reply gives the multiplier applied to the hundredth the sentences show, 1.33, and
       the worker threads used as the sentence shows them: 20 of 960 at 1.333x is 26.66, shown as 27. A positive multiplier under
       0.005 keeps two significant digits in the reply and the sentence, so 0.004x never reads as 0, and neither does the smallest the
       tool takes (any above 0): 1e-16 is written out in full, with no exponent. */
    [Theory]
    [InlineData(1.333, 1.33, "At 1.33x queries, the peak of 20 worker threads becomes 27 of the 960 max worker threads (untested).")]
    [InlineData(0.004, 0.004, "At 0.004x queries, the peak of 20 worker threads becomes ")]
    [InlineData(1e-16, 1e-16, "At 0.0000000000000001x queries, the peak of 20 worker threads becomes ")]
    public async Task AFractionalMultiplierReadsInTheReplyAsTheSentencesShowIt(double requested, double applied, string workersSentence)
    {
        var from = AsOf.AddDays(-21);
        var spike = from.AddDays(8).AddHours(3);
        await WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t,
       CASE WHEN t >= $5 AND t < $5 + interval '1 hour' THEN 100 ELSE 20 + 2 * extract(hour FROM t)::int END, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
                BoxId, BoxServer, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(AsOf), DarlingMcpTestData.Naive(spike));
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 24);
            for (DateTime hour = from; hour < AsOf; hour = hour.AddHours(1))
            {
                long load = hour == spike ? 2500 : 100 + 50 * hour.Hour;
                await DarlingMcpTestData.ExecAsync(c, ct,
                    @"INSERT INTO collect.perfmon_stats
    (collection_id, collection_time, server_id, server_name, object_name, counter_name, instance_name, cntr_value, delta_cntr_value, sample_interval_seconds)
VALUES ($1, $2, $3, $4, 'SQLServer:SQL Statistics', 'Batch Requests/sec', '', $5, $5, 60)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(hour.AddMinutes(10)), BoxId, BoxServer, load * 60);
            }

            await StandardPropertiesAsync(c, ct, 24, 1, 24);
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 21, queries_multiplier: requested, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var cpu = root.GetProperty("cpu");
            Assert.True(cpu.GetProperty("multiplier_check").GetProperty("passed").GetBoolean(), cpu.GetProperty("multiplier_check").ToString());
            Assert.Equal(applied, cpu.GetProperty("queries_multiplier_applied").GetDouble());
            Assert.Equal(requested, cpu.GetProperty("queries_multiplier_requested").GetDouble());

            var workers = Assert.Single(Findings(root.GetProperty("limits")), f => f.GetProperty("kind").GetString() == "worker_threads");
            string sentence = workers.GetProperty("sentence").GetString()!;
            Assert.StartsWith(workersSentence, sentence, StringComparison.Ordinal);
            // The reply's used is the whole count the sentence shows, not the unrounded projection.
            double used = workers.GetProperty("used").GetDouble();
            Assert.Equal(Math.Round(used), used);
            Assert.Contains("becomes " + used.ToString(CultureInfo.InvariantCulture) + " of the 960 max worker threads", sentence, StringComparison.Ordinal);
        });
    }

    /* Load runs 100 + 50h batch requests/sec in hour h of the day and CPU 20 + 2h% (0.04 points a batch request/sec, 66% at 23:00),
       on 24 CPUs of 1 socket of 24 cores. One hour carries 2,500 batch requests/sec at 100% CPU, under the line, so the server is
       offered up to 2x. At 2x the projected weekly peak is 66 + 0.04 x 1,250 = 116% of 24 CPUs, 28 cores, over the 24 SQL Server 2022
       Standard can use, while today's 66% is 16 cores and the server's own 24 cores are within the cap. */
    [Fact]
    public async Task AnEditionCoreCapCrossedAtGrowthIsServedBesideTheCpuSection()
    {
        var from = AsOf.AddDays(-21);
        var spike = from.AddDays(8).AddHours(3);
        await WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t,
       CASE WHEN t >= $5 AND t < $5 + interval '1 hour' THEN 100 ELSE 20 + 2 * extract(hour FROM t)::int END, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
                BoxId, BoxServer, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(AsOf), DarlingMcpTestData.Naive(spike));
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 24);
            for (DateTime hour = from; hour < AsOf; hour = hour.AddHours(1))
            {
                long load = hour == spike ? 2500 : 100 + 50 * hour.Hour;
                await DarlingMcpTestData.ExecAsync(c, ct,
                    @"INSERT INTO collect.perfmon_stats
    (collection_id, collection_time, server_id, server_name, object_name, counter_name, instance_name, cntr_value, delta_cntr_value, sample_interval_seconds)
VALUES ($1, $2, $3, $4, 'SQLServer:SQL Statistics', 'Batch Requests/sec', '', $5, $5, 60)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(hour.AddMinutes(10)), BoxId, BoxServer, load * 60);
            }

            await StandardPropertiesAsync(c, ct, 24, 1, 24);
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 21, queries_multiplier: 2, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var cpu = root.GetProperty("cpu");
            Assert.True(cpu.GetProperty("multiplier_check").GetProperty("passed").GetBoolean(), cpu.GetProperty("multiplier_check").ToString());
            Assert.True(cpu.GetProperty("multiplier_check").GetProperty("p95_fit_holds").GetBoolean(), cpu.GetProperty("multiplier_check").ToString());
            Assert.Equal(2.0, cpu.GetProperty("queries_multiplier_applied").GetDouble());
            Assert.Equal(116.0, cpu.GetProperty("projected_weekly_peak_percent").GetDouble(), 1);

            Assert.Equal("ok", root.GetProperty("limits_status").GetString());
            Assert.Equal(JsonValueKind.Null, root.GetProperty("limits_note").ValueKind);
            var limits = root.GetProperty("limits");
            var edition = limits.GetProperty("edition");
            Assert.Equal("SQL Server 2022 Standard", edition.GetProperty("product").GetString());
            Assert.StartsWith("https://", edition.GetProperty("source_url").GetString(), StringComparison.Ordinal);
            Assert.Matches(@"^\d{4}-\d{2}-\d{2}$", edition.GetProperty("checked_on").GetString());

            var findings = Findings(limits);
            var needed = Assert.Single(findings, f => f.GetProperty("kind").GetString() == "edition_cores" && f.GetProperty("subject").GetString() == "cores needed");
            Assert.True(needed.GetProperty("crossed").GetBoolean(), needed.ToString());
            Assert.Equal("reached_with_growth", needed.GetProperty("state").GetString());
            Assert.Equal(2.0, needed.GetProperty("reached_at_multiplier").GetDouble());
            Assert.False(needed.GetProperty("untested").GetBoolean());
            Assert.Equal(28.0, needed.GetProperty("used").GetDouble());
            Assert.Equal(24.0, needed.GetProperty("limit").GetProperty("value").GetDouble());
            Assert.Equal("cores", needed.GetProperty("limit").GetProperty("unit").GetString());
            Assert.Equal("server", needed.GetProperty("subject_kind").GetString());
            Assert.Equal("At 2x queries, CPU needs 28 cores, and this edition can use 24.", needed.GetProperty("sentence").GetString());
            Assert.Equal(edition.GetProperty("source_url").GetString(), needed.GetProperty("source_url").GetString());
            Assert.Equal(JsonValueKind.Null, needed.GetProperty("reached_at_utc").ValueKind);

            // Worker threads scale with the multiplier too, and are labeled untested: 20 of 960 at 2x is 40.
            var workers = Assert.Single(findings, f => f.GetProperty("kind").GetString() == "worker_threads");
            Assert.False(workers.GetProperty("crossed").GetBoolean());
            Assert.Equal("not_reached", workers.GetProperty("state").GetString());
            Assert.True(workers.GetProperty("untested").GetBoolean());
            Assert.Equal(40.0, workers.GetProperty("used").GetDouble());
            Assert.Equal(findings.Count, limits.GetProperty("findings_total").GetInt32());
            Assert.Equal(JsonValueKind.Null, limits.GetProperty("findings_note").ValueKind);
            Assert.Contains(limits.GetProperty("assumptions").EnumerateArray(), a => a.GetProperty("key").GetString() == "worker_threads_untested");
        });
    }

    /* #10895: an Azure SQL Database read in app with GP_S_Gen5_40 (40 vCores) 22 days before as_of, its CPU flat at 60% for 21 days, and
       app's newest files an hour before as_of naming GP_Gen5_40, so the database was scaled after the properties read. The cores needed
       are counted from the old row's 40 vCores, so the served finding carries no use (used null), no verdict (state no_data, crossed
       false) and the edition_cores_objective_unverified assumption. */
    [Fact]
    public async Task CoresNeededAgainstAnObjectiveTheFilesDoNotConfirm_AreServedWithNoUseAndNoData()
    {
        var from = AsOf.AddDays(-21);
        await WithStoreAsync(async (c, ct) =>
        {
            await FlatMinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, Busy);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, service_objective, engine_edition, cpu_count, vcore_count, database_name) VALUES ($1, $2, $3, $4, 'Azure SQL Database (General Purpose)', 'GP_S_Gen5_40', 5, 40, 40, 'app')",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-22)), BoxId, BoxServer);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_type_desc, file_name, total_size_mb, max_size_mb, service_objective) VALUES ($1, $2, $3, $4, 'app', 1, 'ROWS', 'app_data', 1024, -1, 'GP_Gen5_40')",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddHours(-1)), BoxId, BoxServer);
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 21, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.Equal("ok", root.GetProperty("limits_status").GetString());
            var limits = root.GetProperty("limits");
            var needed = Assert.Single(Findings(limits), f => f.GetProperty("kind").GetString() == "edition_cores" && f.GetProperty("subject").GetString() == "cores needed");
            Assert.Equal(JsonValueKind.Null, needed.GetProperty("used").ValueKind);
            Assert.Equal("no_data", needed.GetProperty("state").GetString());
            Assert.False(needed.GetProperty("crossed").GetBoolean(), needed.ToString());
            Assert.Equal(80.0, needed.GetProperty("limit").GetProperty("value").GetDouble());
            Assert.StartsWith("At today's queries, the vCores CPU needs are not known: they are counted from the vCores of the service objective GP_S_Gen5_40, ",
                needed.GetProperty("sentence").GetString(), StringComparison.Ordinal);
            Assert.Single(limits.GetProperty("assumptions").EnumerateArray(), a => a.GetProperty("key").GetString() == "edition_cores_objective_unverified");
        });
    }

    /* #10906: an Azure SQL Database read in app with GP_Gen5_40 (4 TB) a day before as_of, and app's newest files an hour before as_of
       naming GP_Gen5_4 (1 TB) with no MaxSizeInBytes, so the database was scaled down after the properties read. Its 1.5 TB, under the old
       cap, is served as a crossing of GP_Gen5_4's 1 TB, reached today and counted in findings_total and findings_crossed. */
    [Fact]
    public async Task ASizeOfADatabaseScaledDownAfterItsObjectiveWasRead_IsServedAsACrossingOfTheFilesObjectivesCap()
    {
        var from = AsOf.AddDays(-21);
        await WithStoreAsync(async (c, ct) =>
        {
            await FlatMinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, Busy);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, service_objective, engine_edition, cpu_count, vcore_count, database_name) VALUES ($1, $2, $3, $4, 'Azure SQL Database (General Purpose)', 'GP_Gen5_40', 5, 40, 40, 'app')",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-1)), BoxId, BoxServer);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_type_desc, file_name, total_size_mb, max_size_mb, service_objective) VALUES ($1, $2, $3, $4, 'app', 1, 'ROWS', 'app_data', 1572864, -1, 'GP_Gen5_4')",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddHours(-1)), BoxId, BoxServer);
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 21, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.Equal("ok", root.GetProperty("limits_status").GetString());
            var limits = root.GetProperty("limits");
            var size = Assert.Single(Findings(limits), f => f.GetProperty("kind").GetString() == "database_size");
            Assert.Equal("app", size.GetProperty("subject").GetString());
            Assert.True(size.GetProperty("crossed").GetBoolean(), size.ToString());
            Assert.Equal("reached_at_today", size.GetProperty("state").GetString());
            Assert.Equal(1572864.0, size.GetProperty("used").GetDouble());
            Assert.Equal(1048576.0, size.GetProperty("limit").GetProperty("value").GetDouble());
            Assert.Equal("the largest database the service objective GP_Gen5_4 its files name allows", size.GetProperty("limit").GetProperty("basis").GetString());
            // No database guid was collected on either read, so the files' other objective says the database was scaled or the reads may describe different databases under that name (#10935).
            Assert.EndsWith("the service objective GP_Gen5_4 allows, the objective the files name: the service objective GP_Gen5_40 was read before they were sized, so the database was scaled since, or the reads may describe different databases under that name.",
                size.GetProperty("sentence").GetString(), StringComparison.Ordinal);
            Assert.Equal(Findings(limits).Count, limits.GetProperty("findings_total").GetInt32());
            Assert.Equal(Findings(limits).Count(f => f.GetProperty("crossed").GetBoolean()), limits.GetProperty("findings_crossed").GetInt32());
            Assert.DoesNotContain(limits.GetProperty("assumptions").EnumerateArray(), a => a.GetProperty("key").GetString() == "database_size_objective_unverified");
        });
    }

    /// <summary>
    /// #10653: the store of <see cref="AWorkerSampleAtTheMaxWithAQueue_IsReachedToday_AtAValidTwiceTheQueries"/> for
    /// <paramref name="serverId"/>, a registered server: the growth fit of <see cref="AnEditionCoreCapCrossedAtGrowthIsServedBesideTheCpuSection"/>
    /// over 21 days ending at <see cref="WorkersAtTheMaxAsOf"/>, offered up to 2x, and one cpu_scheduler_stats sample 30 minutes into the
    /// last day at 960 of the 960 max worker threads with 3 tasks waiting for a worker. The Viewer's PerfCast tab test reads the same store.
    /// </summary>
    internal static async Task SeedWorkersAtTheMaxAtGrowthAsync(NpgsqlConnection c, CancellationToken ct, int serverId, string server)
    {
        var from = WorkersAtTheMaxAsOf.AddDays(-21);
        var spike = from.AddDays(8).AddHours(3);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t,
       CASE WHEN t >= $5 AND t < $5 + interval '1 hour' THEN 100 ELSE 20 + 2 * extract(hour FROM t)::int END, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
            serverId, server, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(WorkersAtTheMaxAsOf), DarlingMcpTestData.Naive(spike));
        await CountsAsync(c, ct, serverId, server, from, WorkersAtTheMaxAsOf, 24);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_scheduler_stats
    (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
     total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, runnable_percent)
VALUES ($1, $2, $3, $4, 960, 24, 24, 0, 3, 960, 0, 0)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(WorkersAtTheMaxAsOf.AddDays(-1).AddMinutes(30)), serverId, server);
        for (DateTime hour = from; hour < WorkersAtTheMaxAsOf; hour = hour.AddHours(1))
        {
            long load = hour == spike ? 2500 : 100 + 50 * hour.Hour;
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.perfmon_stats
    (collection_id, collection_time, server_id, server_name, object_name, counter_name, instance_name, cntr_value, delta_cntr_value, sample_interval_seconds)
VALUES ($1, $2, $3, $4, 'SQLServer:SQL Statistics', 'Batch Requests/sec', '', $5, $5, 60)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(hour.AddMinutes(10)), serverId, server, load * 60);
        }

        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, engine_edition, cpu_count, socket_count, cores_per_socket) VALUES ($1, $2, $3, $4, 'Standard Edition (64-bit)', '16.0.4135.4', 2, 24, 1, 24)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(WorkersAtTheMaxAsOf.AddDays(-1)), serverId, server);
    }

    /// <summary>The as-of of <see cref="SeedWorkersAtTheMaxAtGrowthAsync"/>'s store.</summary>
    internal static readonly DateTime WorkersAtTheMaxAsOf = AsOf;

    /* #10653: a worker sample already at the max with a task waiting crosses at today's queries, so at an accepted 2x on a valid fit it
       is reached today, never reached with growth: the 1x judgement in SqlLimitsJudge.Judge is what makes it so. */
    [Fact]
    public async Task AWorkerSampleAtTheMaxWithAQueue_IsReachedToday_AtAValidTwiceTheQueries()
    {
        await WithStoreAsync((c, ct) => SeedWorkersAtTheMaxAtGrowthAsync(c, ct, BoxId, BoxServer), async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 21, queries_multiplier: 2, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var check = root.GetProperty("cpu").GetProperty("multiplier_check");
            Assert.True(check.GetProperty("passed").GetBoolean(), check.ToString());
            Assert.True(check.GetProperty("p95_fit_holds").GetBoolean(), check.ToString());
            Assert.Equal(2.0, root.GetProperty("cpu").GetProperty("queries_multiplier_applied").GetDouble());

            Assert.Equal("ok", root.GetProperty("limits_status").GetString());
            var workers = Assert.Single(Findings(root.GetProperty("limits")), f => f.GetProperty("kind").GetString() == "worker_threads");
            Assert.True(workers.GetProperty("crossed").GetBoolean(), workers.ToString());
            Assert.Equal("reached_at_today", workers.GetProperty("state").GetString());
            Assert.Equal(960.0, workers.GetProperty("used").GetDouble());
        });
    }

    [Fact]
    public async Task APostgreSqlTargetHasNoLimitsAndKeepsItsCpuSection()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.RegisterServerAsync(c, PostgresId, PostgresServer, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", PostgresId);
            await FlatMinutesAsync(c, ct, PostgresId, PostgresServer, from, AsOf, Busy);
            await CountsAsync(c, ct, PostgresId, PostgresServer, from, AsOf, 8);
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, PostgresServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.Equal(28, root.GetProperty("cpu").GetProperty("days_total").GetInt32());
            Assert.Equal("not_collected", root.GetProperty("limits_status").GetString());
            Assert.Equal(JsonValueKind.Null, root.GetProperty("limits").ValueKind);
            Assert.Equal(DarlingSqlLimitsReader.PostgresReason(PostgresServer, "postgres"), root.GetProperty("limits_note").GetString());
        });
    }

    [Fact]
    public async Task AServerWithNoPropertiesRowAnswersLimitsUnavailable()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await FlatMinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, Busy);
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.Equal(28, root.GetProperty("cpu").GetProperty("days_total").GetInt32());
            Assert.Equal("unavailable", root.GetProperty("limits_status").GetString());
            Assert.Equal(JsonValueKind.Null, root.GetProperty("limits").ValueKind);
            Assert.StartsWith("The store has no server properties row with an engine edition for " + BoxServer, root.GetProperty("limits_note").GetString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task ALimitsReadThatFailsLeavesTheCpuSectionWhole()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await FlatMinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, Busy);
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
            await StandardPropertiesAsync(c, ct, 8, 1, 8);
            /* The limits read selects from memory_stats, which the CPU read never touches: without it the limits read throws. */
            await DarlingMcpTestData.ExecAsync(c, ct, "ALTER TABLE collect.memory_stats RENAME TO memory_stats_moved");
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.Equal(28, root.GetProperty("cpu").GetProperty("days_total").GetInt32());
            Assert.Equal("failed", root.GetProperty("limits_status").GetString());
            Assert.Equal(JsonValueKind.Null, root.GetProperty("limits").ValueKind);
            Assert.Equal("The SQL Server and edition limits are not stated: the store read failed (PostgresException). The CPU section is unaffected.", root.GetProperty("limits_note").GetString());
        });
    }

    /* 400 full growth-disabled files all cross. The section lists 10 of them and counts all 400, and every page of 28 days and their
       hours stays inside the reply budget and reads every day and hour once. */
    [Fact]
    public async Task ManyCrossedFilesAreBoundedAndTheCpuDaysStillPage()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await FlatMinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, Busy);
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
            await StandardPropertiesAsync(c, ct, 8, 1, 8);
            await FilesAsync(c, ct, "db1", 1, 400, full: true);
        }, async (postgres, ct) =>
        {
            var hours = new List<string>();
            var days = new List<string>();
            int offset = 0;
            int pages = 0;
            while (true)
            {
                var json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, include_hours: true, as_of: AsOfText, offset: offset, cancellationToken: ct);
                Assert.True(System.Text.Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes, $"page at offset {offset} is {System.Text.Encoding.UTF8.GetByteCount(json)} bytes");
                var root = Parse(json);
                Assert.False(root.TryGetProperty("status", out _), root.ToString());
                if (offset == 0)
                {
                    var limits = root.GetProperty("limits");
                    var files = Findings(limits).Where(f => f.GetProperty("kind").GetString() == "file_size").ToList();
                    Assert.Equal(DarlingMcpHeadroomLimits.FilesListed, files.Count);
                    Assert.All(files, f => Assert.True(f.GetProperty("crossed").GetBoolean()));
                    Assert.All(files, f => Assert.Equal("reached_at_today", f.GetProperty("state").GetString()));
                    Assert.True(limits.GetProperty("findings_total").GetInt32() >= 400);
                    Assert.True(limits.GetProperty("findings_crossed").GetInt32() >= 400);
                    Assert.Contains("390 more files (390 crossed)", limits.GetProperty("findings_note").GetString(), StringComparison.Ordinal);
                }
                else
                {
                    AssertLaterPageLeavesTheSectionsOff(root, $"page at offset {offset}");
                }

                var cpu = root.GetProperty("cpu");
                days.AddRange(cpu.GetProperty("days").EnumerateArray().Select(d => d.GetProperty("day").GetString()!));
                hours.AddRange(cpu.GetProperty("hours").EnumerateArray().Select(h => h.GetProperty("hour_utc").GetString()!));
                pages++;
                if (!root.GetProperty("truncated").GetBoolean())
                {
                    break;
                }

                Assert.True(root.GetProperty("next_offset").GetInt32() > offset);
                offset = root.GetProperty("next_offset").GetInt32();
                Assert.True(pages < 200, "paging does not end");
            }

            Assert.True(pages > 1, "28 days of hours fit one page, so the page cut is not exercised");
            Assert.Equal(28, days.Distinct(StringComparer.Ordinal).Count());
            Assert.Equal(28, days.Count);
            Assert.Equal(28 * 24, hours.Count);
            Assert.Equal(28 * 24, hours.Distinct(StringComparer.Ordinal).Count());
        });
    }

    /// <summary>A name of SQL Server's 128-character sysname maximum, distinct by <paramref name="n"/>.</summary>
    private static string Longest(char fill, int n) => n.ToString("00", CultureInfo.InvariantCulture) + new string(fill, 126);

    /* The whole reply with every section at its listing cap and every name at its maximum length: 28 days of CPU, 30 data files of
       30 databases that each reach their volume's limit inside the lookahead (storage lists 25), so limits counts 30 files and 30
       databases against SQL Server 2022 Express's 10 GB and lists up to 10 and 5, and 8 identity columns, up to 5. Database, file,
       schema, table and column names are 128 characters and the volume mount point 256 (sys.dm_os_volume_stats's nvarchar(256)). The
       two sections together stay inside SectionsBytes, so every page stays inside the MCP reply budget, and the CPU days still all
       read once across the pages. */
    private const int CapsDatabaseCount = 30;
    private const int CapsIdentityCount = 8;

    private static async Task SeedAtCapsAsync(NpgsqlConnection c, CancellationToken ct)
    {
        var from = AsOf.AddDays(-28);
        var volume = "D:\\" + new string('v', 252) + "\\";
        await FlatMinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, Busy);
        await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 4);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, engine_edition, cpu_count, socket_count, cores_per_socket) VALUES ($1, $2, $3, $4, 'Express Edition (64-bit)', '16.0.4135.4', 4, 4, 1, 4)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-1)), BoxId, BoxServer);
        for (var n = 1; n <= CapsDatabaseCount; n++)
        {
            /* One size row a day at 18:00 for 60 days, growing 10 MB a day to 1,000 MB with 150 + n MB free: full in about 15 days. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.database_size_stats
    (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc,
     used_size_mb, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb, auto_growth_mb)
SELECT 8000000000000 + $1::bigint * 1000 + 500 + d, $2::timestamp + d * interval '1 day', $3, $4, $5, 1, $6, 'ROWS',
       1000 + 10 * d, 1000 + 10 * d, -1, $7, $8, 64
FROM generate_series(-59, 0) AS d",
                n, DarlingMcpTestData.Naive(AsOf.AddHours(-6)), BoxId, BoxServer, Longest('d', n), Longest('f', n), volume, 150m + n);
        }

        for (var n = 1; n <= CapsIdentityCount; n++)
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.identity_capacity (collection_id, collection_time, server_id, server_name, database_name) VALUES ($1, $2, $3, $4, $5)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-1)), BoxId, BoxServer, Longest('d', n));
            await DarlingMcpTestData.ExecAsync(c, ct, @"
INSERT INTO collect.identity_capacity
(collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, column_name, data_type, type_precision, last_value, seed_value, increment_value, percent_used)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'int', 10, $9::numeric, 1::numeric, 1::numeric, $10)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-1)), BoxId, BoxServer, Longest('d', n), Longest('s', n), Longest('t', n), Longest('c', n),
                (int.MaxValue / 100L * (50 + n)).ToString(CultureInfo.InvariantCulture), 50.0 + n);
        }
    }

    /// <summary>A 128-character job name of 2-byte characters, which the reply escapes to 6 bytes each, distinct by <paramref name="n"/>.</summary>
    private static string LongestNonAscii(int n) => n.ToString("00", CultureInfo.InvariantCulture) + new string('\u0436', 126);

    /* #10527: the same reply at every listing cap, with 5 tagged index jobs whose names are 128 non-ASCII characters. Each runs daily at
       01:00 for the 27 days before as_of, its duration growing with the server's total data size, so each has a fitted crossing and a
       full summary, and the server has no clock, no backup job and no job history beside them, so the section carries those assumptions
       too. The maintenance section stays inside its own share and every page stays inside the MCP reply budget. */
    [Fact]
    public async Task TaggedJobsWithTheLongestNamesBesideAllThreeSectionsAtTheirCapsFitTheReplyBudget()
    {
        const int jobs = DarlingMcpHeadroomMaintenance.JobsListed;
        await WithStoreAsync(async (c, ct) =>
        {
            await SeedAtCapsAsync(c, ct);
            /* A tag references the control plane's server row. */
            await DarlingMcpTestData.ExecAsync(c, ct, "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ($1, $2, 'h1')", BoxId, BoxServer);
            for (var n = 1; n <= jobs; n++)
            {
                await DarlingMcpTestData.ExecAsync(c, ct,
                    @"INSERT INTO job_history (job_history_id, collection_time, server_id, server_name, instance_id,
                                               job_id, job_name, job_enabled, category_name, step_id, step_name, run_status,
                                               run_status_desc, run_datetime, run_duration_seconds, retries_attempted, message)
SELECT 7000000000 + $1::bigint * 100 + 50 + k, $2::timestamp, $3, $4, 7000000000 + $1::bigint * 100 + 50 + k,
       $5, $6, true, 'Database Maintenance', 0, '(Job outcome)', 1, 'Succeeded', $7::timestamp + k * interval '1 day',
       9000 + 60 * k + $1::integer, 0, 'The job succeeded.'
FROM generate_series(-27, -1) AS k",
                    n, DarlingMcpTestData.Naive(AsOf), BoxId, BoxServer, "job-" + n.ToString(CultureInfo.InvariantCulture), LongestNonAscii(n),
                    DarlingMcpTestData.Naive(AsOf.AddHours(1)));
            }
        }, async (postgres, ct) =>
        {
            for (var n = 1; n <= jobs; n++)
            {
                await PerfCastMaintenanceJobStore.SetAsync(postgres, BoxId, LongestNonAscii(n), PerformanceMonitor.Analysis.PerfCast.MaintenanceJobKind.IndexMaintenance, new TimeOnly(6, 0), "test", 30, ct);
            }

            int offset = 0;
            int pages = 0;
            while (true)
            {
                var json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, as_of: AsOfText, offset: offset, cancellationToken: ct);
                var bytes = System.Text.Encoding.UTF8.GetByteCount(json);
                var root = Parse(json);
                Assert.False(root.TryGetProperty("status", out _), root.ToString());
                int Size(JsonElement e) => System.Text.Encoding.UTF8.GetByteCount(e.GetRawText());
                if (offset == 0)
                {
                    var maintenance = root.GetProperty("maintenance");
                    var size = string.Create(CultureInfo.InvariantCulture,
                        $"page at offset {offset}: {bytes} bytes, cpu {Size(root.GetProperty("cpu"))}, storage {Size(root.GetProperty("storage"))}, limits {Size(root.GetProperty("limits"))}, maintenance {Size(maintenance)}");
                    TestContext.Current.TestOutputHelper?.WriteLine(size);
                    Assert.True(bytes <= McpResponseBudget.DefaultBytes, size + $", over the {McpResponseBudget.DefaultBytes}-byte reply budget");

                    Assert.Equal("ok", root.GetProperty("maintenance_status").GetString());
                    Assert.True(Size(maintenance) <= DarlingMcpHeadroomMaintenance.SectionBytes, size);
                    Assert.Equal(jobs, maintenance.GetProperty("jobs_total").GetInt32());
                    var listed = maintenance.GetProperty("jobs").EnumerateArray().ToList();
                    Assert.InRange(listed.Count, 1, jobs);
                    Assert.All(listed, j => Assert.Equal(128, j.GetProperty("job_name").GetString()!.Length));
                    Assert.All(listed, j => Assert.Equal("crosses_window", j.GetProperty("status").GetString()));
                    Assert.Contains(PerformanceMonitor.Analysis.PerfCast.MaintenanceWindowProjection.NoServerClockAssumption,
                        maintenance.GetProperty("assumptions").EnumerateArray().Select(a => a.GetString()));
                    if (listed.Count < jobs)
                    {
                        Assert.Contains("and fewer here, because the section would pass", maintenance.GetProperty("jobs_note").GetString(), StringComparison.Ordinal);
                    }
                }
                else
                {
                    var size = string.Create(CultureInfo.InvariantCulture, $"page at offset {offset}: {bytes} bytes, cpu {Size(root.GetProperty("cpu"))}");
                    TestContext.Current.TestOutputHelper?.WriteLine(size);
                    Assert.True(bytes <= McpResponseBudget.DefaultBytes, size + $", over the {McpResponseBudget.DefaultBytes}-byte reply budget");
                    AssertLaterPageLeavesTheSectionsOff(root, size);
                }

                pages++;
                if (!root.GetProperty("truncated").GetBoolean())
                {
                    break;
                }

                offset = root.GetProperty("next_offset").GetInt32();
                Assert.True(pages < 30, "paging does not end");
            }
        });
    }

    /// <summary>A procedure name of 62 characters, 60 of them 2-byte characters the reply escapes to 6 bytes each, distinct by <paramref name="n"/>.</summary>
    private static string LongEscapedProcedure(int n) => n.ToString("00", CultureInfo.InvariantCulture) + new string('ж', 60);

    /* #10686: every section at its cap at once. The caps seed and 5 tagged jobs with 128-character non-ASCII names as above, and SQL
       Server at 95% every Wednesday 14:00, over the 80% limit at today's queries, with 12 procedures of long escaped names holding CPU at
       those hours, so the ceilings section lists consumers up to its 6,144 bytes. Storage and limits at 20,480 bytes beside maintenance,
       ceilings and the CPU node would pass the reply budget, so they list fewer, and every page fits with the CPU node whole and the 28
       days each read once. */
    [Fact]
    public async Task EverySectionAtItsCapWithCeilingsAtACrossingFitsTheReplyBudget()
    {
        await WithStoreAsync(SeedEverySectionAtItsCapAsync, async (postgres, ct) =>
        {
            await TagLongJobsAsync(postgres, ct);

            var days = new List<string>();
            int offset = 0;
            int pages = 0;
            while (true)
            {
                var json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, as_of: AsOfText, offset: offset, cancellationToken: ct);
                var bytes = System.Text.Encoding.UTF8.GetByteCount(json);
                var root = Parse(json);
                Assert.False(root.TryGetProperty("status", out _), root.ToString());
                int Size(JsonElement e) => System.Text.Encoding.UTF8.GetByteCount(e.GetRawText());
                string size;
                if (offset == 0)
                {
                    var ceilings = root.GetProperty("ceilings");
                    size = string.Create(CultureInfo.InvariantCulture,
                        $"page at offset {offset}: {bytes} bytes, cpu {Size(root.GetProperty("cpu"))}, storage {Size(root.GetProperty("storage"))}, limits {Size(root.GetProperty("limits"))}, maintenance {Size(root.GetProperty("maintenance"))}, ceilings {Size(ceilings)}, resize {Size(root.GetProperty("resize"))}, days {root.GetProperty("cpu").GetProperty("days").GetArrayLength()}");
                    TestContext.Current.TestOutputHelper?.WriteLine(size);
                    Assert.True(bytes <= McpResponseBudget.DefaultBytes, size + $", over the {McpResponseBudget.DefaultBytes}-byte reply budget");
                    // #10534: the resize section rides in the page at offset 0 inside its own cap.
                    Assert.False(string.IsNullOrEmpty(root.GetProperty("resize").GetProperty("state").GetString()), size);
                    Assert.True(Size(root.GetProperty("resize")) <= DarlingMcpHeadroomResizeSection.SectionBytes, size);

                    Assert.Equal("ceilings", ceilings.GetProperty("state").GetString());
                    Assert.InRange(Size(ceilings), 3072, DarlingMcpHeadroomCeilings.SectionBytes);
                    Assert.All(ceilings.GetProperty("consumers").EnumerateArray(), x => Assert.Equal("procedure", x.GetProperty("kind").GetString()));
                    Assert.Equal("ok", root.GetProperty("maintenance_status").GetString());
                    Assert.True(Size(root.GetProperty("maintenance")) > 2048, size);
                    Assert.Equal("ok", root.GetProperty("limits_status").GetString());
                    Assert.InRange(root.GetProperty("storage").GetProperty("files").GetArrayLength(), 1, DarlingMcpHeadroomTools.StorageFilesShownMost - 1);
                    Assert.Contains("and fewer here, because the storage and limits sections together would pass", root.GetProperty("storage").GetProperty("files_note").GetString(), StringComparison.Ordinal);
                }
                else
                {
                    size = string.Create(CultureInfo.InvariantCulture,
                        $"page at offset {offset}: {bytes} bytes, cpu {Size(root.GetProperty("cpu"))}, days {root.GetProperty("cpu").GetProperty("days").GetArrayLength()}");
                    TestContext.Current.TestOutputHelper?.WriteLine(size);
                    Assert.True(bytes <= McpResponseBudget.DefaultBytes, size + $", over the {McpResponseBudget.DefaultBytes}-byte reply budget");
                    AssertLaterPageLeavesTheSectionsOff(root, size);
                }

                var cpu = root.GetProperty("cpu");
                Assert.Equal(28, cpu.GetProperty("days_total").GetInt32());
                Assert.True(cpu.GetProperty("days").GetArrayLength() >= 1, size);
                days.AddRange(cpu.GetProperty("days").EnumerateArray().Select(d => d.GetProperty("day").GetString()!));
                pages++;
                if (!root.GetProperty("truncated").GetBoolean())
                {
                    break;
                }

                Assert.True(root.GetProperty("next_offset").GetInt32() > offset);
                offset = root.GetProperty("next_offset").GetInt32();
                Assert.True(pages < 30, "paging does not end");
            }

            Assert.Equal(28, days.Count);
            Assert.Equal(28, days.Distinct(StringComparer.Ordinal).Count());
        });
    }

    /* #10677: the fixture above, where the page of one day beside long maintenance and ceilings sections cuts storage and limits again.
       cpu:crossed is marked with a reason of 80 two-byte characters, which the reply escapes to 480 bytes. At each lookahead from 21 to 28
       days, every file, left_out name, limits finding and ceilings consumer listed without the reason is listed with it, and where the
       reason would have cost one of them it is left out and marks_note says why. */
    [Fact]
    public async Task ACpuMarkReason_NeverCostsAListedEntry_WhenThePageOfOneDayCutsTheSections()
    {
        var reason = new string('ж', 80);
        await WithStoreAsync(SeedEverySectionAtItsCapAsync, async (postgres, ct) =>
        {
            await TagLongJobsAsync(postgres, ct);
            var marked = Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                postgres, BoxServer, "cpu:crossed", null, AsOf.AddDays(-1), null, ct));
            Assert.Equal("marked", marked.GetProperty("status").GetString());
            await using var connection = await postgres.OpenConnectionAsync(ct);

            async Task<(string Listed, JsonElement Root)> ReadAsync(int lookahead, string markReason)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "UPDATE config.perfcast_problem_marks SET reason = NULLIF($1, '') WHERE problem_key = 'cpu:crossed'", markReason);
                var json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookahead_days: lookahead, as_of: AsOfText, cancellationToken: ct);
                Assert.True(System.Text.Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes);
                var root = Parse(json);
                Assert.Equal("cpu:crossed", root.GetProperty("cpu").GetProperty("problem_key").GetString());
                return (string.Join("\n", root.GetProperty("storage").GetRawText(), root.GetProperty("limits").GetRawText(), root.GetProperty("ceilings").GetRawText()), root);
            }

            /* marked_by grows the reply in steps under the reason's 480 bytes, both with the reason and without it, so the room the cut
               leaves moves by less than the reason each step and at some step and lookahead the reason would cost a listed entry. */
            int dropped = 0;
            foreach (int pad in new[] { 0, 400, 800, 1200, 1600 })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "UPDATE config.perfcast_problem_marks SET marked_by = 'mcp' || repeat('x', $1) WHERE problem_key = 'cpu:crossed'", pad);
                for (int lookahead = 21; lookahead <= DarlingMcpHeadroomTools.MaxLookaheadDays; lookahead++)
                {
                    var (listedWithout, _) = await ReadAsync(lookahead, "");
                    var (listedWith, root) = await ReadAsync(lookahead, reason);
                    Assert.True(listedWithout == listedWith, string.Create(CultureInfo.InvariantCulture, $"marked_by pad {pad}, lookahead {lookahead}: the reply with the reason lists other entries than without it"));
                    var mark = root.GetProperty("cpu").GetProperty("mark");
                    string? marksNote = root.TryGetProperty("marks_note", out var n) && n.ValueKind == JsonValueKind.String ? n.GetString() : null;
                    if (mark.GetProperty("reason").ValueKind == JsonValueKind.Null)
                    {
                        dropped++;
                        Assert.Equal(DarlingMcpHeadroomTools.ReasonsLeftOutNote, marksNote);
                    }
                    else
                    {
                        Assert.Equal(reason, mark.GetProperty("reason").GetString());
                        Assert.NotEqual(DarlingMcpHeadroomTools.ReasonsLeftOutNote, marksNote);
                    }
                }

                if (dropped > 0)
                {
                    break;
                }
            }

            Assert.True(dropped > 0, "at no marked_by pad and lookahead would the reason cost a listed entry, so the fixture does not reach the rule");
        });
    }

    /* #10836: the fixture and mark above. Where the reason is left out, marks_note says so in the room a reply with a mark keeps for it,
       so the reply lists the same files, left_out names, limits findings, ceilings consumers, resize section and number of days as the
       reply for the same mark with no reason. */
    [Fact]
    public async Task ADroppedCpuMarkReason_ListsWhatTheSameMarkWithNoReasonLists_InTheRoomKeptForItsNote()
    {
        var reason = new string('ж', 80);
        await WithStoreAsync(SeedEverySectionAtItsCapAsync, async (postgres, ct) =>
        {
            await TagLongJobsAsync(postgres, ct);
            var marked = Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                postgres, BoxServer, "cpu:crossed", null, AsOf.AddDays(-1), null, ct));
            Assert.Equal("marked", marked.GetProperty("status").GetString());
            await using var connection = await postgres.OpenConnectionAsync(ct);

            async Task<JsonElement> ReadAsync(int lookahead, string markReason)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "UPDATE config.perfcast_problem_marks SET reason = NULLIF($1, '') WHERE problem_key = 'cpu:crossed'", markReason);
                var json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookahead_days: lookahead, as_of: AsOfText, cancellationToken: ct);
                Assert.True(System.Text.Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes);
                return Parse(json);
            }

            static string Listed(JsonElement root) => string.Join("\n", root.GetProperty("storage").GetRawText(), root.GetProperty("limits").GetRawText(),
                root.GetProperty("ceilings").GetRawText(), root.GetProperty("resize").GetRawText());

            int dropped = 0;
            foreach (int pad in new[] { 0, 200, 400, 600, 800, 1000, 1200, 1400, 1600 })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "UPDATE config.perfcast_problem_marks SET marked_by = 'mcp' || repeat('x', $1) WHERE problem_key = 'cpu:crossed'", pad);
                for (int lookahead = 21; lookahead <= DarlingMcpHeadroomTools.MaxLookaheadDays; lookahead++)
                {
                    var withReason = await ReadAsync(lookahead, reason);
                    if (withReason.GetProperty("cpu").GetProperty("mark").GetProperty("reason").ValueKind != JsonValueKind.Null)
                    {
                        continue;
                    }

                    dropped++;
                    Assert.Equal(DarlingMcpHeadroomTools.ReasonsLeftOutNote, withReason.GetProperty("marks_note").GetString());
                    var noReason = await ReadAsync(lookahead, "");
                    var plain = System.Text.Json.Nodes.JsonNode.Parse(withReason.GetRawText())!.AsObject();
                    plain["marks_note"] = noReason.GetProperty("marks_note").ValueKind == JsonValueKind.String ? noReason.GetProperty("marks_note").GetString() : null;
                    int noteBytes = System.Text.Encoding.UTF8.GetByteCount(withReason.GetRawText()) - System.Text.Encoding.UTF8.GetByteCount(plain.ToJsonString(McpHelpers.JsonOptions));
                    var at = string.Create(CultureInfo.InvariantCulture, $"marked_by pad {pad}, lookahead {lookahead}, the note {noteBytes} bytes");
                    Assert.True(Listed(noReason) == Listed(withReason), at + ": the reply with the reason left out lists other entries than the same mark with no reason");
                    Assert.True(noReason.GetProperty("cpu").GetProperty("days").GetArrayLength() == withReason.GetProperty("cpu").GetProperty("days").GetArrayLength(),
                        at + string.Create(CultureInfo.InvariantCulture,
                            $": {withReason.GetProperty("cpu").GetProperty("days").GetArrayLength()} days with the reason left out, {noReason.GetProperty("cpu").GetProperty("days").GetArrayLength()} with no reason"));
                }
            }

            Assert.True(dropped > 0, "at no marked_by pad and lookahead is the reason left out, so the fixture does not reach the note's room");
        });
    }

    /* #10534: the fixture above with the CPU count flipping between 8 and 4 every 4 hours, so the resize section compares the newest change
       with more than 100 older ones behind it, cut to its own 4,096 bytes. The 8-CPU hours run at half the percent, so every hour uses the
       same cores as in the fixture above and the Wednesday 14:00 hours, on 4 CPUs as today is, still cross. Beside every other section at
       its cap every page fits the reply budget with the resize section at its own cap, lists no more older changes than the section alone,
       counts the rest as left off and adds the listed and left-off ones up to all of them. Storage and limits can give up more bytes than
       every section at its cap passes the reply by, so the reply's cut of the older changes is a fail-safe no page here reaches, and
       PerfCastResizeSectionTests covers how Fitted cuts them. */
    [Fact]
    public async Task ManyOlderCpuCountChangesBesideEverySectionAtItsCap_AreCutAgainToFitTheReply()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await SeedEverySectionAtItsCapAsync(c, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, "DELETE FROM collect.cpu_scheduler_stats WHERE server_id = $1", BoxId);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.cpu_scheduler_stats
    (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
     total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, runnable_percent)
SELECT extract(epoch FROM s.t)::bigint * 10 + ($1::bigint % 10 + 10) % 10, s.t, $1, $2, 960, s.n, s.n, 0, 0, 20, 0, 0
FROM (SELECT t, CASE WHEN (extract(epoch FROM t - $3::timestamp)::bigint / 14400) % 2 = 1 THEN 4 ELSE 8 END AS n
      FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t) AS s",
                BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf.AddDays(-28)), DarlingMcpTestData.Naive(AsOf));
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"UPDATE collect.cpu_utilization_stats SET sqlserver_cpu_utilization = sqlserver_cpu_utilization / 2
WHERE server_id = $1 AND (extract(epoch FROM collection_time - $2::timestamp)::bigint / 14400) % 2 = 0",
                BoxId, DarlingMcpTestData.Naive(AsOf.AddDays(-28)));
        }, async (postgres, ct) =>
        {
            await TagLongJobsAsync(postgres, ct);

            // The section alone, at its own cap, from the projection the reply answers from.
            var answer = await DarlingMcpHeadroomTools.ComputeProjectionAsync(
                postgres, BoxServer, DarlingMcpHeadroomTools.MaxLookbackDays, DarlingMcpHeadroomTools.MaxLookaheadDays, 1.0, null, AsOfText, NameClash.StoredNameWins, ct);
            var computed = Assert.IsType<DarlingMcpHeadroomTools.HeadroomComputation>(answer.Computation);
            var own = await DarlingMcpHeadroomResizeSection.ReadSectionAsync(
                postgres, BoxId, BoxServer, computed.WindowEnd, DarlingMcpHeadroomTools.MaxLookbackDays, computed.Request, computed.Projection,
                DarlingMcpHeadroomResizeSection.ReadSeconds, null, ct);
            int older = Assert.IsType<PerformanceMonitor.Analysis.PerfCast.ResizeComparison>(Assert.IsType<PerformanceMonitor.Analysis.PerfCast.ResizeResult>(own.Result).Resize).OlderChanges.Count;
            Assert.True(older > 100, string.Create(CultureInfo.InvariantCulture, $"{older} older changes"));
            var ownResize = JsonSerializer.SerializeToElement(own.Node, McpHelpers.JsonOptions).GetProperty("resize");
            int ownListed = ownResize.GetProperty("older_changes").GetArrayLength();
            Assert.True(ownResize.GetProperty("older_changes_left_off").GetInt32() > 0);

            int offset = 0;
            int pages = 0;
            while (true)
            {
                var json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, as_of: AsOfText, offset: offset, cancellationToken: ct);
                var bytes = System.Text.Encoding.UTF8.GetByteCount(json);
                var root = Parse(json);
                Assert.False(root.TryGetProperty("status", out _), root.ToString());
                int Size(JsonElement e) => System.Text.Encoding.UTF8.GetByteCount(e.GetRawText());
                if (offset == 0)
                {
                    var resize = root.GetProperty("resize");
                    Assert.Equal("resize_measured", resize.GetProperty("state").GetString());
                    var measured = resize.GetProperty("resize");
                    int listed = measured.GetProperty("older_changes").GetArrayLength();
                    int leftOff = measured.GetProperty("older_changes_left_off").GetInt32();
                    var size = string.Create(CultureInfo.InvariantCulture,
                        $"page at offset {offset}: {bytes} bytes, cpu {Size(root.GetProperty("cpu"))}, storage {Size(root.GetProperty("storage"))}, limits {Size(root.GetProperty("limits"))}, maintenance {Size(root.GetProperty("maintenance"))}, ceilings {Size(root.GetProperty("ceilings"))}, resize {Size(resize)}, older listed {listed} of {older}, {ownListed} at the section's own cap");
                    TestContext.Current.TestOutputHelper?.WriteLine(size);
                    Assert.True(bytes <= McpResponseBudget.DefaultBytes, size + $", over the {McpResponseBudget.DefaultBytes}-byte reply budget");
                    Assert.Equal(older, listed + leftOff);
                    Assert.True(leftOff > 0, size);
                    Assert.True(listed <= ownListed, size);
                    Assert.Contains("older_changes_left_off counts", measured.GetProperty("older_changes_note").GetString(), StringComparison.Ordinal);
                }
                else
                {
                    var size = string.Create(CultureInfo.InvariantCulture, $"page at offset {offset}: {bytes} bytes, cpu {Size(root.GetProperty("cpu"))}");
                    TestContext.Current.TestOutputHelper?.WriteLine(size);
                    Assert.True(bytes <= McpResponseBudget.DefaultBytes, size + $", over the {McpResponseBudget.DefaultBytes}-byte reply budget");
                    AssertLaterPageLeavesTheSectionsOff(root, size);
                }

                pages++;
                if (!root.GetProperty("truncated").GetBoolean())
                {
                    break;
                }

                offset = root.GetProperty("next_offset").GetInt32();
                Assert.True(pages < 30, "paging does not end");
            }
        });
    }

    /// <summary>The fixture of <see cref="EverySectionAtItsCapWithCeilingsAtACrossingFitsTheReplyBudget"/>, whose jobs
    /// <see cref="TagLongJobsAsync"/> tags.</summary>
    private static async Task SeedEverySectionAtItsCapAsync(NpgsqlConnection c, CancellationToken ct)
    {
        const int jobs = DarlingMcpHeadroomMaintenance.JobsListed;
        await SeedAtCapsAsync(c, ct);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "UPDATE collect.cpu_utilization_stats SET sqlserver_cpu_utilization = 95 WHERE server_id = $1 AND extract(dow FROM collection_time) = 3 AND extract(hour FROM collection_time) = 14",
            BoxId);
        for (var n = 1; n <= 12; n++)
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT 9100000000000 + extract(epoch FROM t)::bigint / 3600 * 100 + $1, t + interval '30 minutes', $2, $3, 'db', 'dbo', $4, '0x2' || $1::text, (100 - $1)::bigint * 10000000, (100 - $1)::bigint * 10000000, 4, 3600
FROM generate_series($5::timestamp, $6::timestamp - interval '1 hour', interval '1 hour') AS t
WHERE extract(dow FROM t) = 3 AND extract(hour FROM t) = 14",
                n, BoxId, BoxServer, LongEscapedProcedure(n), DarlingMcpTestData.Naive(AsOf.AddDays(-28)), DarlingMcpTestData.Naive(AsOf));
        }

        await DarlingMcpTestData.ExecAsync(c, ct, "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ($1, $2, 'h1')", BoxId, BoxServer);
        for (var n = 1; n <= jobs; n++)
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO job_history (job_history_id, collection_time, server_id, server_name, instance_id,
                                           job_id, job_name, job_enabled, category_name, step_id, step_name, run_status,
                                           run_status_desc, run_datetime, run_duration_seconds, retries_attempted, message)
SELECT 7000000000 + $1::bigint * 100 + 50 + k, $2::timestamp, $3, $4, 7000000000 + $1::bigint * 100 + 50 + k,
       $5, $6, true, 'Database Maintenance', 0, '(Job outcome)', 1, 'Succeeded', $7::timestamp + k * interval '1 day',
       9000 + 60 * k + $1::integer, 0, 'The job succeeded.'
FROM generate_series(-27, -1) AS k",
                n, DarlingMcpTestData.Naive(AsOf), BoxId, BoxServer, "job-" + n.ToString(CultureInfo.InvariantCulture), LongestNonAscii(n),
                DarlingMcpTestData.Naive(AsOf.AddHours(1)));
        }
    }

    /// <summary>Tags the fixture's jobs with set_maintenance_job, which reads the control plane's server row.</summary>
    private static async Task TagLongJobsAsync(NpgsqlDataSource postgres, CancellationToken ct)
    {
        for (var n = 1; n <= DarlingMcpHeadroomMaintenance.JobsListed; n++)
        {
            await PerfCastMaintenanceJobStore.SetAsync(postgres, BoxId, LongestNonAscii(n), PerformanceMonitor.Analysis.PerfCast.MaintenanceJobKind.IndexMaintenance, new TimeOnly(6, 0), "test", 30, ct);
        }
    }

    [Fact]
    public async Task AllThreeSectionsAtTheirListingCapsWithTheLongestNamesFitTheReplyBudget()
    {
        const int databaseCount = CapsDatabaseCount;
        await WithStoreAsync(SeedAtCapsAsync, async (postgres, ct) =>
        {
            var days = new List<string>();
            int offset = 0;
            int pages = 0;
            while (true)
            {
                var json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, as_of: AsOfText, offset: offset, cancellationToken: ct);
                var bytes = System.Text.Encoding.UTF8.GetByteCount(json);
                var root = Parse(json);
                Assert.False(root.TryGetProperty("status", out _), root.ToString());
                int Size(JsonElement e) => System.Text.Encoding.UTF8.GetByteCount(e.GetRawText());
                if (offset == 0)
                {
                    var storage = root.GetProperty("storage");
                    var limits = root.GetProperty("limits");
                    var size = string.Create(CultureInfo.InvariantCulture,
                        $"page at offset {offset}: {bytes} bytes, cpu {Size(root.GetProperty("cpu"))}, storage {Size(storage)}, limits {Size(limits)}");
                    TestContext.Current.TestOutputHelper?.WriteLine(size);
                    Assert.True(bytes <= McpResponseBudget.DefaultBytes, size + $", over the {McpResponseBudget.DefaultBytes}-byte reply budget");

                    /* At these lengths the two sections at their caps take about 54 KB, so both list fewer, nearest first, and say so. */
                    Assert.True(Size(storage) + Size(limits) <= DarlingMcpHeadroomTools.SectionsBytes, size);
                    Assert.Equal(databaseCount, storage.GetProperty("files_total").GetInt32());
                    Assert.Equal(databaseCount, storage.GetProperty("files_reaching_limit").GetInt32());
                    var files = storage.GetProperty("files").EnumerateArray().ToList();
                    Assert.InRange(files.Count, 1, DarlingMcpHeadroomTools.StorageFilesShownMost - 1);
                    Assert.Equal(files.Count, storage.GetProperty("files_shown").GetInt32());
                    Assert.All(files, f => Assert.Equal(128, f.GetProperty("database").GetString()!.Length));
                    Assert.All(files, f => Assert.Equal("full_by", f.GetProperty("status").GetString()));
                    Assert.Contains("and fewer here, because the storage and limits sections together would pass", storage.GetProperty("files_note").GetString(), StringComparison.Ordinal);

                    Assert.Equal("ok", root.GetProperty("limits_status").GetString());
                    var findings = Findings(limits);
                    Assert.InRange(findings.Count(f => f.GetProperty("kind").GetString() == "file_size"), 1, DarlingMcpHeadroomLimits.FilesListed);
                    Assert.InRange(findings.Count(f => f.GetProperty("kind").GetString() == "database_size"), 1, DarlingMcpHeadroomLimits.DatabasesListed);
                    Assert.InRange(findings.Count(f => f.GetProperty("kind").GetString() == "identity_column"), 1, DarlingMcpHeadroomLimits.IdentityColumnsListed);
                    Assert.True(findings.Count < limits.GetProperty("findings_total").GetInt32());
                    Assert.True(limits.GetProperty("findings_total").GetInt32() > DarlingMcpHeadroomLimits.FilesListed + DarlingMcpHeadroomLimits.DatabasesListed + DarlingMcpHeadroomLimits.IdentityColumnsListed + 1, limits.GetProperty("findings_note").GetString());
                    Assert.Contains("and fewer here, because the storage and limits sections together would pass", limits.GetProperty("findings_note").GetString(), StringComparison.Ordinal);
                    Assert.Single(findings, f => f.GetProperty("kind").GetString() == "worker_threads");
                }
                else
                {
                    var size = string.Create(CultureInfo.InvariantCulture, $"page at offset {offset}: {bytes} bytes, cpu {Size(root.GetProperty("cpu"))}");
                    TestContext.Current.TestOutputHelper?.WriteLine(size);
                    Assert.True(bytes <= McpResponseBudget.DefaultBytes, size + $", over the {McpResponseBudget.DefaultBytes}-byte reply budget");
                    AssertLaterPageLeavesTheSectionsOff(root, size);
                }

                var cpu = root.GetProperty("cpu");
                Assert.Equal(28, cpu.GetProperty("days_total").GetInt32());
                days.AddRange(cpu.GetProperty("days").EnumerateArray().Select(d => d.GetProperty("day").GetString()!));
                pages++;
                if (!root.GetProperty("truncated").GetBoolean())
                {
                    break;
                }

                Assert.True(root.GetProperty("next_offset").GetInt32() > offset);
                offset = root.GetProperty("next_offset").GetInt32();
                Assert.True(pages < 30, "paging does not end");
            }

            Assert.Equal(28, days.Count);
            Assert.Equal(28, days.Distinct(StringComparer.Ordinal).Count());
        });
    }

    [Fact]
    public async Task DatabaseNameNarrowsTheFileFindingsAndKeepsTheServerLimits()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await FlatMinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, Busy);
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
            await StandardPropertiesAsync(c, ct, 8, 1, 8);
            await FilesAsync(c, ct, "db1", 1, 2, full: false);
            await FilesAsync(c, ct, "db2", 3, 1, full: false);
            /* The instance's inventory, so the databases per instance count is complete. */
            foreach (var db in new[] { "db1", "db2" })
            {
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "INSERT INTO collect.database_states (collection_id, collection_time, server_id, server_name, database_name, state_desc) VALUES ($1, $2, $3, $4, $5, 'ONLINE')",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddMinutes(-5)), BoxId, BoxServer, db);
            }
        }, async (postgres, ct) =>
        {
            var whole = Findings(Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct)).GetProperty("limits"));
            Assert.Equal(3, whole.Count(f => f.GetProperty("kind").GetString() == "file_size"));

            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, database_name: "db2", lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.Equal("db2", root.GetProperty("database").GetString());
            var findings = Findings(root.GetProperty("limits"));
            var file = Assert.Single(findings, f => f.GetProperty("kind").GetString() == "file_size");
            Assert.Equal("db2 db2_data_3", file.GetProperty("subject").GetString());
            Assert.Single(findings, f => f.GetProperty("kind").GetString() == "worker_threads");
            // The databases per instance stay the whole instance's two.
            var databases = Assert.Single(findings, f => f.GetProperty("kind").GetString() == "databases_per_instance");
            Assert.Equal(2.0, databases.GetProperty("used").GetDouble());

            // A database the snapshot does not hold is said plainly, not read as no snapshot collected.
            var missing = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, database_name: "db9", lookback_days: 14, as_of: AsOfText, cancellationToken: ct)).GetProperty("limits");
            Assert.DoesNotContain(Findings(missing), f => f.GetProperty("kind").GetString() == "file_size");
            var keys = missing.GetProperty("assumptions").EnumerateArray().Select(a => a.GetProperty("key").GetString()).ToList();
            Assert.Contains("database_not_in_files", keys);
            Assert.DoesNotContain("files_not_collected", keys);
        });
    }

    /* #10651: one answer after a routine drop. droppeddb's full data file was collected an hour before as_of, and the database states
       snapshot 5 minutes before as_of lists only keptdb, so droppeddb was dropped and neither section lists it. newdb's files were collected
       a minute before as_of, after that snapshot, so it may have been created since and both sections keep it. */
    [Fact]
    public async Task ADatabaseTheNewerInventoryOmits_IsInNeitherTheStorageNorTheLimitsSection()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await FlatMinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, Busy);
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
            await StandardPropertiesAsync(c, ct, 8, 1, 8);
            foreach (var (database, fileId, collectedAt) in new[] { ("droppeddb", 1, AsOf.AddHours(-1)), ("keptdb", 2, AsOf.AddHours(-1)), ("newdb", 3, AsOf.AddMinutes(-1)) })
            {
                /* Full with growth disabled: used 100 of 100 MB. */
                await DarlingMcpTestData.ExecAsync(c, ct,
                    @"INSERT INTO collect.database_size_stats
    (collection_id, collection_time, server_id, server_name, database_name, file_id, file_type_desc, file_name, total_size_mb, max_size_mb,
     used_size_mb, auto_growth_mb, is_percent_growth, growth_pct)
VALUES ($1, $2, $3, $4, $5, $6, 'ROWS', $5 || '_data', 100, -1, 100, 0, false, 0)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectedAt), BoxId, BoxServer, database, fileId);
            }

            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.database_states (collection_id, collection_time, server_id, server_name, database_name, state_desc) VALUES ($1, $2, $3, $4, 'keptdb', 'ONLINE')",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddMinutes(-5)), BoxId, BoxServer);
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            // A file of one day's sample is listed or named in left_out, either way in the section's text.
            var storage = root.GetProperty("storage").ToString();
            Assert.Contains("keptdb", storage, StringComparison.Ordinal);
            Assert.Contains("newdb", storage, StringComparison.Ordinal);
            Assert.DoesNotContain("droppeddb", storage, StringComparison.Ordinal);

            var limits = root.GetProperty("limits");
            var fileSubjects = Findings(limits).Where(f => f.GetProperty("kind").GetString() == "file_size").Select(f => f.GetProperty("subject").GetString()).ToList();
            Assert.Contains("keptdb keptdb_data", fileSubjects);
            Assert.Contains("newdb newdb_data", fileSubjects);
            Assert.DoesNotContain("droppeddb", limits.ToString(), StringComparison.Ordinal);
            // Nor any problem key or other section of the answer.
            Assert.DoesNotContain("droppeddb", root.ToString(), StringComparison.Ordinal);
        });
    }

    /* #10651: a database the snapshot rule leaves out is never read as one whose rows were not collected. droppeddb's and goneb's data
       files were collected an hour before as_of, and the database states snapshot 5 minutes before as_of lists only keptdb, which has no
       file rows, so every database with file rows was dropped. */
    [Fact]
    public async Task EveryDatabaseWithFileRowsDropped_SaysTheSnapshotNoLongerListsIt_NotThatNoRowsWereCollected()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await FlatMinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, Busy);
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
            await StandardPropertiesAsync(c, ct, 8, 1, 8);
            foreach (var (database, fileId) in new[] { ("droppeddb", 1), ("goneb", 2) })
            {
                await DarlingMcpTestData.ExecAsync(c, ct,
                    @"INSERT INTO collect.database_size_stats
    (collection_id, collection_time, server_id, server_name, database_name, file_id, file_type_desc, file_name, total_size_mb, max_size_mb,
     used_size_mb, auto_growth_mb, is_percent_growth, growth_pct)
VALUES ($1, $2, $3, $4, $5, $6, 'ROWS', $5 || '_data', 100, -1, 50, 64, false, 0)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddHours(-1)), BoxId, BoxServer, database, fileId);
            }

            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.database_states (collection_id, collection_time, server_id, server_name, database_name, state_desc) VALUES ($1, $2, $3, $4, 'keptdb', 'ONLINE')",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddMinutes(-5)), BoxId, BoxServer);
        }, async (postgres, ct) =>
        {
            var one = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, database_name: "droppeddb", lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.True(!one.TryGetProperty("storage", out var oneStorage) || oneStorage.ValueKind == JsonValueKind.Null, one.ToString());
            var oneNote = one.GetProperty("storage_note").GetString();
            Assert.Contains("database states snapshot", oneNote, StringComparison.Ordinal);
            Assert.Contains("no longer lists database droppeddb, so its file size rows are left out as a dropped database's", oneNote, StringComparison.Ordinal);
            Assert.DoesNotContain("No file size rows", oneNote, StringComparison.Ordinal);

            var whole = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.True(!whole.TryGetProperty("storage", out var wholeStorage) || wholeStorage.ValueKind == JsonValueKind.Null, whole.ToString());
            var wholeNote = whole.GetProperty("storage_note").GetString();
            Assert.Contains("lists none of the 2 databases with file size rows in the 60 days before it, so their rows are left out as dropped databases'", wholeNote, StringComparison.Ordinal);
            Assert.DoesNotContain("collector has not run", wholeNote, StringComparison.Ordinal);
            Assert.DoesNotContain("No database file size rows", wholeNote, StringComparison.Ordinal);
        });
    }

    /// <summary>A 128-character name of 2-byte characters (<paramref name="fill"/>), which the reply escapes to 6 bytes each, distinct by
    /// <paramref name="n"/>.</summary>
    private static string Escaped(char fill, int n) => n.ToString("00", CultureInfo.InvariantCulture) + new string(fill, 126);

    /// <summary>One size row a day at 18:00 for the 60 days before as_of of one file, growing 10 MB a day to 1,000 MB with 150 MB free on
    /// an escaped 256-character volume, so a data file is full in about 15 days.</summary>
    private static Task EscapedFileAsync(NpgsqlConnection c, CancellationToken ct, long idBase, string database, int fileId, string file, string type) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.database_size_stats
    (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc,
     used_size_mb, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb, auto_growth_mb)
SELECT $1::bigint * 100 + 60 + d, $2::timestamp + d * interval '1 day', $3, $4, $5, $6, $7, $8,
       1000 + 10 * d, 1000 + 10 * d, -1, $9, 150, 64
FROM generate_series(-59, 0) AS d",
            idBase, DarlingMcpTestData.Naive(AsOf.AddHours(-6)), BoxId, BoxServer, database, fileId, file, type, "D:\\" + new string('\u0436', 252) + "\\");

    /* #10677: one of each kind with every name escaped. One database holds one data file that reaches its volume's limit, 5 log, 5
       FILESTREAM and 5 full-text files (left out of storage, 3 reasons of 5), and one identity column, all named in 128 2-byte
       characters on a 256-character escaped volume, on SQL Server 2022 Express. Storage at one file and limits at one file, one database
       and one identity column pass SectionsBytes together, so the cut goes on to no entry of either kind and to fewer left_out names. */
    private static async Task SeedOneOfEachEscapedAsync(NpgsqlConnection c, CancellationToken ct)
    {
        var from = AsOf.AddDays(-28);
        var database = Escaped('\u0434', 1);
        await FlatMinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, Busy);
        await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 4);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, engine_edition, cpu_count, socket_count, cores_per_socket) VALUES ($1, $2, $3, $4, 'Express Edition (64-bit)', '16.0.4135.4', 4, 4, 1, 4)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-1)), BoxId, BoxServer);
        await EscapedFileAsync(c, ct, 81000000000, database, 1, Escaped('\u0444', 1), "ROWS");
        var leftOut = new[] { ("LOG", '\u043b'), ("FILESTREAM", '\u0441'), ("FULLTEXT", '\u0442') };
        for (var g = 0; g < leftOut.Length; g++)
        {
            for (var n = 1; n <= 5; n++)
            {
                int fileId = 2 + g * 5 + n;
                await EscapedFileAsync(c, ct, 81000000000 + fileId, database, fileId, Escaped(leftOut[g].Item2, n), leftOut[g].Item1);
            }
        }

        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO collect.identity_capacity (collection_id, collection_time, server_id, server_name, database_name) VALUES ($1, $2, $3, $4, $5)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-1)), BoxId, BoxServer, database);
        await DarlingMcpTestData.ExecAsync(c, ct, @"
INSERT INTO collect.identity_capacity
(collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, column_name, data_type, type_precision, last_value, seed_value, increment_value, percent_used)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'int', 10, $9::numeric, 1::numeric, 1::numeric, 60)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-1)), BoxId, BoxServer, database, Escaped('\u0448', 1), Escaped('\u0442', 1), Escaped('\u0446', 1),
            (int.MaxValue / 100L * 60).ToString(CultureInfo.InvariantCulture));
    }

    [Fact]
    public async Task OneOfEachKindWithEscapedNames_IsCutToNoEntry_InsideTheSectionsBytes_AndKeepsEveryCount()
    {
        await WithStoreAsync(SeedOneOfEachEscapedAsync, async (postgres, ct) =>
        {
            int offset = 0;
            int pages = 0;
            while (true)
            {
                var json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, as_of: AsOfText, offset: offset, cancellationToken: ct);
                var bytes = System.Text.Encoding.UTF8.GetByteCount(json);
                var root = Parse(json);
                Assert.False(root.TryGetProperty("status", out _), root.ToString());
                int Size(JsonElement e) => System.Text.Encoding.UTF8.GetByteCount(e.GetRawText());
                if (offset == 0)
                {
                    var storage = root.GetProperty("storage");
                    var limits = root.GetProperty("limits");
                    var size = string.Create(CultureInfo.InvariantCulture,
                        $"page at offset {offset}: {bytes} bytes, cpu {Size(root.GetProperty("cpu"))}, storage {Size(storage)} with {storage.GetProperty("files").GetArrayLength()} files, limits {Size(limits)} with {Findings(limits).Count} findings");
                    TestContext.Current.TestOutputHelper?.WriteLine(size);
                    Assert.True(bytes <= McpResponseBudget.DefaultBytes, size + $", over the {McpResponseBudget.DefaultBytes}-byte reply budget");
                    Assert.True(Size(storage) + Size(limits) <= DarlingMcpHeadroomTools.SectionsBytes, size + $", over the {DarlingMcpHeadroomTools.SectionsBytes}-byte sections budget");

                    /* Every count is kept: one projected file, and 3 left-out reasons of 5 files each. */
                    Assert.Equal(1, storage.GetProperty("files_total").GetInt32());
                    Assert.Equal(1, storage.GetProperty("files_reaching_limit").GetInt32());
                    var reasons = storage.GetProperty("left_out").EnumerateArray().ToList();
                    Assert.Equal(3, reasons.Count);
                    Assert.All(reasons, r => Assert.Equal(5, r.GetProperty("count").GetInt32()));
                    AssertCutToNoFile(storage, size);
                }
                else
                {
                    var size = string.Create(CultureInfo.InvariantCulture, $"page at offset {offset}: {bytes} bytes, cpu {Size(root.GetProperty("cpu"))}");
                    TestContext.Current.TestOutputHelper?.WriteLine(size);
                    Assert.True(bytes <= McpResponseBudget.DefaultBytes, size + $", over the {McpResponseBudget.DefaultBytes}-byte reply budget");
                    AssertLaterPageLeavesTheSectionsOff(root, size);
                }

                pages++;
                if (!root.GetProperty("truncated").GetBoolean())
                {
                    break;
                }

                offset = root.GetProperty("next_offset").GetInt32();
                Assert.True(pages < 30, "paging does not end");
            }

            /* The same sections, read as the reply reads them, cut to a budget that no entry fits: the cut needs both steps, so it goes to
               no file and then to no left_out name, and every count is kept. */
            var answer = await DarlingMcpHeadroomTools.ComputeProjectionAsync(postgres, BoxServer, DarlingMcpHeadroomTools.MaxLookbackDays, DarlingMcpHeadroomTools.MaxLookaheadDays, 1.0, null, AsOfText, NameClash.StoredNameWins, ct);
            var computed = Assert.IsType<DarlingMcpHeadroomTools.HeadroomComputation>(answer.Computation);
            var (result, note, _) = await DarlingMcpHeadroomTools.StorageProjectAsync(
                postgres, computed.Server.ServerId, null, computed.WindowEnd, DarlingMcpHeadroomTools.MaxLookaheadDays, boxedSqlServer: true, cpuAnswered: true, null, ct);
            Assert.NotNull(result);
            var section = DarlingMcpHeadroomTools.StorageSectionOf(result, note, DarlingMcpHeadroomTools.OrderedFiles(result), _ => null, computed.WindowEnd, withReasons: true);
            var limitsSection = await DarlingMcpHeadroomLimits.ReadAsync(
                postgres, computed.Server.ServerId, computed.Server.DisplayName, computed.WindowEnd, DarlingMcpHeadroomTools.MaxLookbackDays, computed.Request, computed.Projection, null, null, ct);
            var whole = JsonSerializer.SerializeToElement(section.Node, McpHelpers.JsonOptions);
            Assert.Equal(1, whole.GetProperty("files").GetArrayLength());
            Assert.All(whole.GetProperty("left_out").EnumerateArray(), r => Assert.NotEqual(0, r.GetProperty("first_files").GetArrayLength()));

            var (cutStorage, cutLimits, step) = DarlingMcpHeadroomTools.FitSections(section, limitsSection, maxBytes: 1);
            Assert.Equal(0, step);
            var cut = JsonSerializer.SerializeToElement(cutStorage, McpHelpers.JsonOptions);
            var cutText = string.Create(CultureInfo.InvariantCulture, $"storage cut to a 1-byte budget: {cut.GetRawText().Length} characters");
            AssertCutToNoFile(cut, cutText);
            var cutReasons = cut.GetProperty("left_out").EnumerateArray().ToList();
            Assert.Equal(3, cutReasons.Count);
            Assert.All(cutReasons, r => Assert.Equal(5, r.GetProperty("count").GetInt32()));
            Assert.All(cutReasons, r => Assert.Equal(0, r.GetProperty("first_files").GetArrayLength()));
            Assert.Contains("left_out names 0 files for each reason, not 5, because the storage and limits sections together would pass", cut.GetProperty("files_note").GetString(), StringComparison.Ordinal);
            var cutLimitsNode = JsonSerializer.SerializeToElement(cutLimits, McpHelpers.JsonOptions);
            Assert.Equal(JsonSerializer.SerializeToElement(limitsSection.Limits, McpHelpers.JsonOptions).GetProperty("findings_total").GetInt32(), cutLimitsNode.GetProperty("findings_total").GetInt32());
        });
    }

    /// <summary>#10677: a storage section the cut took to no file: the note and the sentence name the budget, and the state and low confidence
    /// are those of the file it would list, every count kept.</summary>
    private static void AssertCutToNoFile(JsonElement storage, string size)
    {
        Assert.Equal(0, storage.GetProperty("files").GetArrayLength());
        Assert.Equal(0, storage.GetProperty("files_shown").GetInt32());
        Assert.Equal(1, storage.GetProperty("files_total").GetInt32());
        Assert.Equal(1, storage.GetProperty("files_reaching_limit").GetInt32());
        Assert.Contains("and fewer here, because the storage and limits sections together would pass", storage.GetProperty("files_note").GetString(), StringComparison.Ordinal);
        Assert.Contains("20,480 bytes", storage.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        Assert.DoesNotContain("every file is left out", storage.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        Assert.NotEqual("no_data", storage.GetProperty("state").GetString());
        Assert.False(storage.GetProperty("low_confidence").GetBoolean(), size);
    }

    /* #10677: with no counted CPU hour the reply has no limits section, so a storage cut names the storage section alone. 25 data files
       of escaped 128-character names that each reach their volume's limit pass SectionsBytes on their own. */
    [Fact]
    public async Task TheStorageOnlyReply_CutsItsFilesToTheSectionsBytes_AndItsNoteNamesTheStorageSectionAlone()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            for (var n = 1; n <= DarlingMcpHeadroomTools.StorageFilesShownMost; n++)
            {
                await EscapedFileAsync(c, ct, 82000000000 + n, Escaped('\u0434', n), 1, Escaped('\u0444', n), "ROWS");
            }
        }, async (postgres, ct) =>
        {
            var json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, as_of: AsOfText, cancellationToken: ct);
            var root = Parse(json);
            Assert.Equal("unavailable", root.GetProperty("status").GetString());
            var storage = root.GetProperty("storage");
            int size = System.Text.Encoding.UTF8.GetByteCount(storage.GetRawText());
            Assert.True(size <= DarlingMcpHeadroomTools.SectionsBytes, $"storage {size} bytes");
            Assert.Equal(DarlingMcpHeadroomTools.StorageFilesShownMost, storage.GetProperty("files_total").GetInt32());
            Assert.InRange(storage.GetProperty("files").GetArrayLength(), 0, DarlingMcpHeadroomTools.StorageFilesShownMost - 1);
            var note = storage.GetProperty("files_note").GetString();
            Assert.Contains("the storage section would pass its share of the reply", note, StringComparison.Ordinal);
            Assert.DoesNotContain("limits", note, StringComparison.Ordinal);
            Assert.False(root.TryGetProperty("limits", out _));
        });
    }
}
