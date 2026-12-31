/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the fixture seeds its own scratch database, so nothing here shares rows with another test. */
/// <summary>
/// Live pin for the storage-side recommendation reads over the golden test's seeded store. The edition facts and the
/// engine edition must equal what the viewer reads for the same server; the memory P95 and the query-stats coverage
/// are compared with values worked out by hand from the seed. Server A is an Enterprise standalone server, server B
/// an Azure SQL Database, server C has no rows.
/// </summary>
public sealed class FinOpsRecommendationsReadsLiveTests
{
    private const int TimeoutSeconds = 30;

    [Fact]
    public async Task StorageReads_MatchTheViewerAndTheSeed_ForServersAbAndC()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live FinOps recommendation reads test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await FinOpsRecommendationsGoldenLiveTests.SeedAsync(connection, ct);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var cutoff = DateTime.SpecifyKind(DateTime.UtcNow.AddDays(-7), DateTimeKind.Unspecified);

        foreach (var id in new[]
                 {
                     FinOpsRecommendationsGoldenLiveTests.ServerIdA,
                     FinOpsRecommendationsGoldenLiveTests.ServerIdB,
                     FinOpsRecommendationsGoldenLiveTests.ServerIdC,
                 })
        {
            var stored = await DarlingFinOpsRecommendationsReader.GetEditionFactsAsync(dataSource, id, TimeoutSeconds, ct);
            var viewed = await viewer.GetEditionFactsAsync(id, ct);
            Assert.Equal(viewed.HasValue, stored.HasValue);
            if (viewed.HasValue)
            {
                Assert.Equal(viewed.Value.Edition, stored!.Value.Edition);
                Assert.Equal(viewed.Value.MajorVersion, stored.Value.MajorVersion);
                Assert.Equal(viewed.Value.CpuCount, stored.Value.CpuCount);
                Assert.Equal(viewed.Value.AgReplicaRole, stored.Value.AgReplicaRole);
                Assert.Equal(viewed.Value.IsHadrEnabled, stored.Value.IsHadrEnabled);
            }

            Assert.Equal(
                await viewer.GetRecommendationEngineEditionAsync(id, ct),
                await DarlingFinOpsRecommendationsReader.GetEngineEditionAsync(dataSource, id, TimeoutSeconds, ct));
        }

        Assert.Null(await DarlingFinOpsRecommendationsReader.GetEditionFactsAsync(dataSource, FinOpsRecommendationsGoldenLiveTests.ServerIdC, TimeoutSeconds, ct));

        var a = await DarlingFinOpsRecommendationsReader.GetEditionFactsAsync(dataSource, FinOpsRecommendationsGoldenLiveTests.ServerIdA, TimeoutSeconds, ct);
        Assert.Equal(new FinOpsEditionFacts("Enterprise Edition (64-bit)", 14, 16, "Standalone", false, BufferPoolMb: 9000), a);

        /* Memory P95: 20 samples, value 13000 + 20 * (i % 5), so five values (13000..13080) four times each. The
           sorted position of the 95th percentile is 0.95 * 19 = 18.05, which lies between ranks 18 and 19, both
           13080, so P95 = 13080. The samples run from 1200 minutes back to 60 minutes back, a span of 1140 minutes
           = 19 hours, so the window reads "20 samples over 19 hours". Servers A and B carry the same series. */
        var expected = (13080, 20L, "20 samples over 19 hours");
        Assert.Equal(expected, await DarlingFinOpsRecommendationsReader.GetMemoryP95Async(dataSource, FinOpsRecommendationsGoldenLiveTests.ServerIdA, cutoff, TimeoutSeconds, ct));
        Assert.Equal(expected, await DarlingFinOpsRecommendationsReader.GetMemoryP95Async(dataSource, FinOpsRecommendationsGoldenLiveTests.ServerIdB, cutoff, TimeoutSeconds, ct));

        /* Server C has no memory rows: nothing sampled. */
        Assert.Equal((0, 0L, RightSizingWindow.Describe(0, TimeSpan.Zero)),
            await DarlingFinOpsRecommendationsReader.GetMemoryP95Async(dataSource, FinOpsRecommendationsGoldenLiveTests.ServerIdC, cutoff, TimeoutSeconds, ct));

        /* Coverage: server A's oldest query_stats row is 8 days old, at or before the 7-day cutoff, so true.
           Servers B and C have no query_stats rows, so false. */
        Assert.True(await DarlingFinOpsRecommendationsReader.HasQueryStatsCoverageAsync(dataSource, FinOpsRecommendationsGoldenLiveTests.ServerIdA, TimeoutSeconds, ct));
        Assert.False(await DarlingFinOpsRecommendationsReader.HasQueryStatsCoverageAsync(dataSource, FinOpsRecommendationsGoldenLiveTests.ServerIdB, TimeoutSeconds, ct));
        Assert.False(await DarlingFinOpsRecommendationsReader.HasQueryStatsCoverageAsync(dataSource, FinOpsRecommendationsGoldenLiveTests.ServerIdC, TimeoutSeconds, ct));
    }

    /// <summary>
    /// #13736: the edition advice compares the buffer pool, or a lower max server memory, and the cores with Standard Edition of the server's
    /// version. A forwarder of a distributed Availability Group gets the advice of a secondary (#13748), and a global primary is called the primary replica.
    /// </summary>
    [Fact]
    public async Task EditionAdvice_ComparesTheServerWithStandardEdition()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live FinOps recommendation reads test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var c = await dataSource.OpenConnectionAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);

        /* One server each: version, buffer pool (newest first, 2 days apart), max server memory, virtual cores, role in a distributed group, group snapshot newer than the properties, TDE in use, whether it fits, what the advice says. */
        (string Version, int[] BufferPoolMb, long MaxMemoryMb, int Cores, string? DistributedRole, string? Groups, bool Tde, bool Fits, string Says)[] servers =
        [
            ("16.0.4135.4", [200000], 2147483647L, 16, "SECONDARY", null, false, false, "decide edition and licensing on the global primary"),
            ("16.0.4135.4", [200000], 150000L, 16, "PRIMARY", null, false, false, "Max server memory is set to 150,000 MB"),
            ("14.0.3456.2", [200000], 2147483647L, 16, null, null, false, false, "200,000 MB"),
            ("16.0.4135.4", [9000], 2147483647L, 32, null, null, false, false, "32 virtual cores"),
            ("17.0.1000.7", [200000], 2147483647L, 32, null, null, false, true, "within the limits of SQL Server 2025 Standard Edition"),
            ("16.0.4135.4", [200000], 100000L, 16, null, null, false, true, "Max server memory is set to 100,000 MB"),
            ("16.0.4135.4", [], 2147483647L, 16, null, null, false, true, "Memory was not compared"),
            ("16.0.4135.4", [9000, 200000], 2147483647L, 16, null, null, false, false, "200,000 MB"),
            ("16.0.4135.4", [9000, 9000, 9000, 9000, 200000], 2147483647L, 16, null, null, false, true, "9,000 MB"),
            ("14.0.3456.2", [200000], 2147483647L, 16, null, null, true, false, "200,000 MB"),
            ("16.0.4135.4", [200000], 2147483647L, 16, "SECONDARY", "second primary", false, false, "This server gets data through a distributed Availability Group"),
            ("16.0.4135.4", [200000], 2147483647L, 16, "SECONDARY", "link removed", false, false, "This is the primary replica"),
        ];
        for (var i = 0; i < servers.Length; i++)
        {
            var server = servers[i];
            var id = 1373600 + i;
            await SeedEditionServerAsync(c, id, server.Version, server.BufferPoolMb, server.MaxMemoryMb, server.Cores, server.DistributedRole, server.Groups, server.Tde, ct);
            var licensing = (await DarlingFinOpsRecommendationsReader.GetRecommendationsAsync(dataSource, id, 1000m, TimeoutSeconds, cancellationToken: ct))
                .Where(r => r.Category == "Licensing").ToList();
            Assert.Equal((server, server.Tde), (server, licensing.RemoveAll(r => r.Finding.StartsWith("TDE in use", StringComparison.Ordinal) && r.EstMonthlySavings is null) == 1));
            var advice = Assert.Single(licensing);

            Assert.Contains(server.Says, advice.Detail, StringComparison.Ordinal);
            Assert.Equal((server, server.Fits ? "High" : "Low"), (server, advice.Severity));
            Assert.Equal((server, server.Fits ? 400m : null), (server, advice.EstMonthlySavings));
            Assert.Equal((server, server.DistributedRole == "PRIMARY" || server.Groups == "link removed"), (server, advice.Detail.Contains("This is the primary replica", StringComparison.Ordinal)));
            Assert.Equal((server, server.DistributedRole == "PRIMARY" || server.Groups is not null), (server, advice.Detail.Contains("Basic Availability Groups", StringComparison.Ordinal)));
        }
    }

    private static async Task SeedEditionServerAsync(
        NpgsqlConnection c, int id, string version, int[] bufferPoolMb, long maxMemoryMb, int cores, string? distributedRole, string? groups, bool tde, CancellationToken ct)
    {
        var name = "edition-" + id;
        var now = DarlingMcpTestData.Naive(DateTime.UtcNow);
        var at = groups == "link removed" ? now.AddHours(-10) : now.AddMinutes(-10);
        await DarlingMcpTestData.RegisterServerAsync(c, id, name, ct);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, engine_edition, cpu_count, socket_count, cores_per_socket, virtual_machine_type, physical_memory_mb, is_hadr_enabled, ag_replica_role) VALUES ($1,$2,$3,$4,'Enterprise Edition (64-bit)',$5,3,$6,2,$7,'HYPERVISOR',262144,$8,$9)",
            CollectionIdGenerator.Next(), at, id, name, version, cores, cores / 2, distributedRole is not null, distributedRole is null ? "Standalone" : "Primary");
        await DarlingMcpTestData.ExecAsync(c, ct, @"
INSERT INTO database_config (config_id, capture_time, server_id, server_name, database_name, state_desc, is_encrypted)
VALUES ($1, $2, $3, $4, 'Sales', 'ONLINE', $5)", CollectionIdGenerator.Next(), at, id, name, tde);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO server_config (config_id, capture_time, server_id, server_name, configuration_name, value_configured, value_in_use, is_dynamic, is_advanced) VALUES ($1,$2,$3,$4,'max server memory (MB)',$5,$5,TRUE,TRUE)",
            CollectionIdGenerator.Next(), at.AddDays(-3), id, name, maxMemoryMb);
        for (var i = 0; i < bufferPoolMb.Length; i++)
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO memory_stats (collection_id, collection_time, server_id, server_name, buffer_pool_mb) VALUES ($1,$2,$3,$4,$5)",
                CollectionIdGenerator.Next(), at.AddDays(-2 * i), id, name, (decimal)bufferPoolMb[i]);
        }

        if (distributedRole is not null)
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO dag_link_states (collection_id, collection_time, server_id, server_name, dag_name, member_ag_name, role_desc, is_local, group_id) VALUES ($1,$2,$3,$4,'DAG1','AG1',$5,TRUE,'dag-guid')",
                CollectionIdGenerator.Next(), groups == "link removed" ? now.AddHours(-2) : at, id, name, distributedRole);
        }

        string[] primaryOf = groups switch { "second primary" => ["AG1", "AG2"], "link removed" => ["AG1"], _ => [] };
        foreach (var group in primaryOf)
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, role_desc, is_local) VALUES ($1,$2,$3,$4,$5,'NODE1','PRIMARY',TRUE)",
                CollectionIdGenerator.Next(), now.AddMinutes(-5), id, name, group);
        }
    }

    /// <summary>#13588: the span runs from the first to the last sample with reads, the samples that the sample count counts.</summary>
    [Fact]
    public async Task ASampleWithWritesOnly_DoesNotStretchTheStorageTierSpan()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live FinOps recommendation reads test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        await using (var connection = await dataSource.OpenConnectionAsync(ct))
        {
            await FinOpsRecommendationsGoldenLiveTests.FileIo(connection, ct, now.AddDays(-5), "Sales", 0, 0, 300, 1);
            await FinOpsRecommendationsGoldenLiveTests.FileIo(connection, ct, now.AddHours(-6), "Sales", 800, 1, 0, 0);
            await FinOpsRecommendationsGoldenLiveTests.FileIo(connection, ct, now.AddHours(-4), "Sales", 800, 1, 0, 0);
            await FinOpsRecommendationsGoldenLiveTests.FileIo(connection, ct, now.AddHours(-1), "Sales", 0, 0, 300, 1);
        }

        var row = Assert.Single(await DarlingFinOpsRecommendationsReader.GetStorageTierIoAsync(
            dataSource, FinOpsRecommendationsGoldenLiveTests.ServerIdA, now.AddDays(-7), TimeoutSeconds, ct));

        Assert.Equal((2L, 600L), (row.WindowSamples, row.TotalWrites));
        Assert.Equal(TimeSpan.FromHours(2), row.LastSample!.Value - row.FirstSample!.Value);
    }

    /// <summary>#13487: the writes of a log file that nobody reads count, and the limit of 1,000 reads is still one for the whole database.</summary>
    [Fact]
    public async Task SlowWritesOfAFileThatIsNeverRead_CountInTheStorageTierRead()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live FinOps recommendation reads test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        await using (var connection = await dataSource.OpenConnectionAsync(ct))
        {
            for (var hour = 1; hour <= 6; hour++)
            {
                await FinOpsRecommendationsGoldenLiveTests.FileIo(connection, ct, now.AddHours(-hour), "SlowLog", 400, 1, 0, 0);
                await FinOpsRecommendationsGoldenLiveTests.FileIo(connection, ct, now.AddHours(-hour), "SlowLog", 0, 0, 300, 20);
                await FinOpsRecommendationsGoldenLiveTests.FileIo(connection, ct, now.AddHours(-hour), "FewReads", 100, 1, 0, 0);
                await FinOpsRecommendationsGoldenLiveTests.FileIo(connection, ct, now.AddHours(-hour), "FewReads", 0, 0, 5000, 1);
            }
        }

        var rows = await DarlingFinOpsRecommendationsReader.GetStorageTierIoAsync(
            dataSource, FinOpsRecommendationsGoldenLiveTests.ServerIdA, now.AddDays(-7), TimeoutSeconds, ct);
        var row = Assert.Single(rows);
        Assert.Equal(("SlowLog", 2400L, 2400L, 1800L, 36000L),
            (row.DatabaseName, row.TotalReads, row.TotalStallReadMs, row.TotalWrites, row.TotalStallWriteMs));
        Assert.Null(StorageTierFigures.Evaluate(rows));
    }

    [Fact]
    public async Task MaintenanceCpuStorageTierAndReservedReads_MatchTheSeed_ForServersAbAndC()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live FinOps recommendation reads test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await FinOpsRecommendationsGoldenLiveTests.SeedAsync(connection, ct);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var cutoff = DateTime.SpecifyKind(DateTime.UtcNow.AddDays(-7), DateTimeKind.Unspecified);
        var idA = FinOpsRecommendationsGoldenLiveTests.ServerIdA;
        var idB = FinOpsRecommendationsGoldenLiveTests.ServerIdB;
        var idC = FinOpsRecommendationsGoldenLiveTests.ServerIdC;

        /* Maintenance runs (server A only; the seed puts no jobs on B or C). WeeklyRebuildA ran long 5 times at 4000 s
           against a 60 s average: avg 4000, max 4000, historical 60, 5 long runs. NightlyLoadA ran long 3 times at
           100, 101 and 101 s: the average is 302 / 3 = 100.67, which converts to 101; max 101, historical 60, 3 long
           runs. HourlyPurgeA ran long only twice, so the HAVING filter drops it. Most long runs first. */
        Assert.Equal(
            new[]
            {
                new MaintenanceJobRun("WeeklyRebuildA", 4000L, 4000L, 60L, 5),
                new MaintenanceJobRun("NightlyLoadA", 101L, 101L, 60L, 3),
            },
            await DarlingFinOpsRecommendationsReader.GetMaintenanceJobRunsAsync(dataSource, idA, cutoff, TimeoutSeconds, ct));
        Assert.Empty(await DarlingFinOpsRecommendationsReader.GetMaintenanceJobRunsAsync(dataSource, idB, cutoff, TimeoutSeconds, ct));
        Assert.Empty(await DarlingFinOpsRecommendationsReader.GetMaintenanceJobRunsAsync(dataSource, idC, cutoff, TimeoutSeconds, ct));

        /* Storage-tier I/O (server A only). Six samples each for OrdersA and SalesA, three hours apart from 2 hours
           back to 17 hours back, every sample 400 reads and 200 writes: 2400 reads and 1200 writes. OrdersA stalls
           2 ms per read and 1 ms per write: 2400 * 2 = 4800 and 1200 * 1 = 1200. SalesA stalls 20 ms per read:
           2400 * 20 = 48000, and 1 ms per write: 1200. Both pass the over-1000-reads filter; ArchiveA (500 reads)
           does not. The first and last sample are 15 hours apart (17 - 2); the query has no ORDER BY, so sort by name. */
        var tiers = (await DarlingFinOpsRecommendationsReader.GetStorageTierIoAsync(dataSource, idA, cutoff, TimeoutSeconds, ct))
            .OrderBy(t => t.DatabaseName, StringComparer.Ordinal).ToList();
        Assert.Equal(new[] { "OrdersA", "SalesA" }, tiers.Select(t => t.DatabaseName).ToArray());
        Assert.Equal(new[] { 2400L, 2400L }, tiers.Select(t => t.TotalReads).ToArray());
        Assert.Equal(new[] { 4800L, 48000L }, tiers.Select(t => t.TotalStallReadMs).ToArray());
        Assert.Equal(new[] { 1200L, 1200L }, tiers.Select(t => t.TotalWrites).ToArray());
        Assert.Equal(new[] { 1200L, 1200L }, tiers.Select(t => t.TotalStallWriteMs).ToArray());
        Assert.Equal(new[] { 6L, 6L }, tiers.Select(t => t.WindowSamples).ToArray());
        foreach (var tier in tiers)
        {
            Assert.Equal(TimeSpan.FromHours(15), tier.LastSample!.Value - tier.FirstSample!.Value);
            Assert.InRange(DateTime.UtcNow - DateTime.SpecifyKind(tier.LastSample.Value, DateTimeKind.Utc), TimeSpan.FromHours(2), TimeSpan.FromHours(2.5));
        }

        Assert.Empty(await DarlingFinOpsRecommendationsReader.GetStorageTierIoAsync(dataSource, idB, cutoff, TimeoutSeconds, ct));
        Assert.Empty(await DarlingFinOpsRecommendationsReader.GetStorageTierIoAsync(dataSource, idC, cutoff, TimeoutSeconds, ct));

        /* Reserved capacity: the same 31 samples (three full cycles of ten and a 31st of 20, the 24-hour CPU rule needs
           the oldest sample 23 hours old). Sum = 3 * 219 + 20 = 677, so the mean is 677 / 31 = 21.8387096774193548.
           Sum of squares = 3 * 4815 + 400 = 14845, so the squared deviations total 14845 - 677^2 / 31 = 60.19355, the
           sample variance is 60.19355 / 30 = 2.00645 and the deviation sqrt = 1.41649. */
        foreach (var id in new[] { idA, idB })
        {
            var reserved = await DarlingFinOpsRecommendationsReader.GetReservedCapacityAsync(dataSource, id, cutoff, TimeoutSeconds, ct);
            Assert.NotNull(reserved);
            Assert.InRange(reserved!.Value.AvgCpuPct, 21.83870m, 21.83872m);
            Assert.InRange(reserved.Value.StddevCpuPct, 1.41649m, 1.41650m);
        }

        Assert.Null(await DarlingFinOpsRecommendationsReader.GetReservedCapacityAsync(dataSource, idC, cutoff, TimeoutSeconds, ct));

        /* The 7-day CPU rule keeps a 24-hour span, and the seed's 31 samples cover only 22.5 hours, so the Hardware CPU row
           is (rightly) silent on them. One more sample for server A two days back gives the rule a watched week; every
           figure below is read again AFTER it, so the checks above are unaffected. */
        await using (var extra = new NpgsqlConnection(scratch.ConnectionString))
        {
            await extra.OpenAsync(ct);
            await using var older = new NpgsqlCommand(
                "CREATE TEMP TABLE older_cpu AS SELECT * FROM cpu_utilization_stats WHERE server_id = " + idA + " LIMIT 1;" +
                "UPDATE older_cpu SET collection_id = 999002, collection_time = now() AT TIME ZONE 'UTC' - interval '2 days';" +
                "INSERT INTO cpu_utilization_stats SELECT * FROM older_cpu", extra);
            await older.ExecuteNonQueryAsync(ct);
        }

        /* The viewer's rows are the independent check on the builders: the Storage values through the builders give
           the same rows the viewer returns. Server A is a 16-core server with 98304 MB of physical memory. */
        var (avg, stddev) = (await DarlingFinOpsRecommendationsReader.GetReservedCapacityAsync(dataSource, idA, cutoff, TimeoutSeconds, ct))!.Value;
        var builtReserved = FinOpsRecommendationFigures.ReservedCapacity(avg, stddev);
        Assert.NotNull(builtReserved);
        var viewedA = await viewer.GetRecommendationsAsync(idA, 1000m, ct);
        var viewedReserved = Assert.Single(viewedA, r => r.Category == "Cloud");
        Assert.Equal(builtReserved!.Finding, viewedReserved.Finding);
        Assert.Equal(builtReserved.Detail, viewedReserved.Detail);

        /* Server A's day averages 21.8%, which the Utilization view calls RIGHT_SIZED, so no CPU right-sizing row (compute or
           Hardware) is built from it: the recommendations follow the view's verdict (#5633 item 11, #5644 W18). */
        Assert.DoesNotContain(viewedA, r => r.Finding.StartsWith("CPU", StringComparison.Ordinal));
    }

    [Fact]
    public async Task DatabaseEncryptionFactsAndAllocatedTotal_MatchTheViewer_ForServersAbAndC()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live FinOps recommendation reads test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await FinOpsRecommendationsGoldenLiveTests.SeedAsync(connection, ct);

            /* Two extra server A rows, in this test's own store only: a database that exists only in a capture 30 hours
               before the latest one, and a database in the latest capture whose encryption flag is NULL. */
            await using var latestCommand = new NpgsqlCommand("SELECT MAX(capture_time) FROM database_config WHERE server_id = $1", connection);
            latestCommand.Parameters.Add(new NpgsqlParameter<int> { TypedValue = FinOpsRecommendationsGoldenLiveTests.ServerIdA });
            var latest = (DateTime)(await latestCommand.ExecuteScalarAsync(ct))!;
            await InsertConfigAsync(connection, ct, latest.AddHours(-30), "OldOnlyA", true);
            await InsertConfigAsync(connection, ct, latest, "NullFlagA", null);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var idA = FinOpsRecommendationsGoldenLiveTests.ServerIdA;
        var idB = FinOpsRecommendationsGoldenLiveTests.ServerIdB;
        var idC = FinOpsRecommendationsGoldenLiveTests.ServerIdC;

        foreach (var id in new[] { idA, idB, idC })
        {
            var stored = await DarlingFinOpsRecommendationsReader.GetDatabaseEncryptionFactsAsync(dataSource, id, TimeoutSeconds, ct);
            var viewed = (await viewer.GetLatestDatabaseConfigAsync(id, cancellationToken: ct))
                .Select(r => new DatabaseEncryptionFact(r.DatabaseName, r.StateDesc, r.IsEncrypted)).ToList();
            Assert.Equal(viewed, stored);

            /* Allocated total and its decimal scale. */
            var storedTotal = (await FinOpsUtilizationFigures.GetLatestStorageTotalsAsync(dataSource, id, TimeoutSeconds, ct))?.AllocatedMb ?? 0m;
            var viewedTotal = DatabaseSizeRow.AllocatedTotalMb(await viewer.GetDatabaseSizeLatestAsync(id, cancellationToken: ct));
            Assert.Equal(viewedTotal, storedTotal);
            Assert.Equal((decimal.GetBits(viewedTotal)[3] >> 16) & 0xFF, (decimal.GetBits(storedTotal)[3] >> 16) & 0xFF);
        }

        /* Server A's latest capture: the four seeded databases plus NullFlagA, compared as a set (the store's text ordering depends on its collation; the ordered
           parity check against the viewer above pins that order). OldOnlyA is only in the older capture, so it is absent. The NULL flag
           reads as not encrypted. Servers B and C carry no configuration rows. */
        var a = await DarlingFinOpsRecommendationsReader.GetDatabaseEncryptionFactsAsync(dataSource, idA, TimeoutSeconds, ct);
        Assert.DoesNotContain(a, f => f.DatabaseName == "OldOnlyA");
        Assert.Equal(
            new[]
            {
                new DatabaseEncryptionFact("NullFlagA", "ONLINE", false),
                new DatabaseEncryptionFact("OrdersA", "ONLINE", true),
                new DatabaseEncryptionFact("SalesA", "ONLINE", true),
                new DatabaseEncryptionFact("app_dev_a", "ONLINE", false),
                new DatabaseEncryptionFact("qa1_a", "ONLINE", false),
            }.OrderBy(f => f.DatabaseName, StringComparer.Ordinal).ToArray(),
            a.OrderBy(f => f.DatabaseName, StringComparer.Ordinal).ToArray());
        Assert.Empty(await DarlingFinOpsRecommendationsReader.GetDatabaseEncryptionFactsAsync(dataSource, idB, TimeoutSeconds, ct));
        Assert.Empty(await DarlingFinOpsRecommendationsReader.GetDatabaseEncryptionFactsAsync(dataSource, idC, TimeoutSeconds, ct));
    }

    private static Task InsertConfigAsync(NpgsqlConnection c, CancellationToken ct, DateTime at, string db, bool? encrypted) =>
        DarlingMcpTestData.ExecAsync(c, ct, @"
INSERT INTO database_config
    (config_id, capture_time, server_id, server_name, database_name,
     state_desc, compatibility_level, collation_name, recovery_model, is_read_only,
     is_auto_close_on, is_auto_shrink_on, is_auto_create_stats_on, is_auto_update_stats_on,
     is_auto_update_stats_async_on, is_read_committed_snapshot_on, snapshot_isolation_state,
     is_parameterization_forced, is_query_store_on, is_encrypted, is_trustworthy_on, is_db_chaining_on,
     is_broker_enabled, is_cdc_enabled, is_mixed_page_allocation_on, log_reuse_wait_desc, page_verify_option,
     target_recovery_time_seconds, delayed_durability, is_accelerated_database_recovery_on,
     is_memory_optimized_enabled, is_optimized_locking_on)
VALUES ($1, $2, $3, $4, $5,
        'ONLINE', 140, 'SQL_Latin1_General_CP1_CI_AS', 'FULL', FALSE,
        FALSE, FALSE, TRUE, TRUE,
        FALSE, TRUE, 'OFF',
        FALSE, TRUE, $6, FALSE, FALSE,
        FALSE, FALSE, FALSE, 'NOTHING', 'CHECKSUM',
        60, 'DISABLED', FALSE,
        FALSE, FALSE)",
            CollectionIdGenerator.Next(), at, FinOpsRecommendationsGoldenLiveTests.ServerIdA, FinOpsRecommendationsGoldenLiveTests.ServerNameA, db,
            encrypted.HasValue ? encrypted.Value : (object)DBNull.Value);

    /// <summary>#13588: a database that the newest capture does not list was not checked, so no saving is named. The databases that the capture
    /// never lists (the system databases, the monitor's own and the excluded ones) do not hold the advice back.</summary>
    [Fact]
    public async Task EditionAdvice_NamesNoSaving_WhileACurrentDatabaseIsMissingFromTheCapture()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live FinOps recommendation reads test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await FinOpsRecommendationsGoldenLiveTests.SeedAsync(connection, ct, DateTime.UtcNow);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var idA = FinOpsRecommendationsGoldenLiveTests.ServerIdA;
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM database_config WHERE server_id = $1", idA);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM database_states WHERE server_id = $1", idA);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO config.config_monitored_servers (server_id, name, host, excluded_databases) VALUES ($1, $2, 'h1', ARRAY['scratch_*'])",
            idA, FinOpsRecommendationsGoldenLiveTests.ServerNameA);
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        await InsertConfigAsync(connection, ct, now.AddDays(-2), "tempdb", false);
        await InsertConfigAsync(connection, ct, now.AddDays(-2), "Sales", false);

        async Task StatesAsync(DateTime at, params string[] databases)
        {
            foreach (var database in databases)
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO database_states (collection_id, collection_time, server_id, server_name, database_name, database_id, state_desc, is_in_standby) VALUES ($1,$2,$3,$4,$5,9,'ONLINE',FALSE)",
                    CollectionIdGenerator.Next(), at, idA, FinOpsRecommendationsGoldenLiveTests.ServerNameA, database);
        }

        async Task<FinOpsRecommendation> LicensingAsync() =>
            Assert.Single(await DarlingFinOpsRecommendationsReader.GetRecommendationsAsync(dataSource, idA, 1000m, TimeoutSeconds, cancellationToken: ct),
                r => r.Category == "Licensing");

        string[] listed = ["master", "model", "msdb", "tempdb", "PerformanceMonitor", "scratch_1", "Sales"];
        await StatesAsync(now.AddMinutes(-20), listed);
        Assert.Equal(400m, (await LicensingAsync()).EstMonthlySavings);

        await StatesAsync(now.AddMinutes(-10), [.. listed, "NewDb"]);
        var notChecked = await LicensingAsync();
        Assert.Null(notChecked.EstMonthlySavings);
        Assert.Contains("NewDb", notChecked.Detail, StringComparison.Ordinal);
        Assert.DoesNotContain("scratch_1", notChecked.Detail, StringComparison.Ordinal);

        /* #13646: the only encrypted database of the newest capture was dropped after it. That is no secondary copy, so the advice stays. */
        foreach (var (database, encrypted) in new[] { ("tempdb", false), ("Sales", false), ("Dropped", true) })
            await InsertConfigAsync(connection, ct, now.AddDays(-1), database, encrypted);
        await StatesAsync(now.AddMinutes(-5), listed);
        Assert.Equal(400m, (await LicensingAsync()).EstMonthlySavings);
    }

    /* #13610: the captured row belongs to the dropped database of that name, so its encryption flag says nothing about the new one. */
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EditionAdvice_CountsADatabaseCreatedAgainSinceTheCapture_AsNotChecked(bool droppedOneWasEncrypted)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live FinOps recommendation reads test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await FinOpsRecommendationsGoldenLiveTests.SeedAsync(connection, ct, DateTime.UtcNow);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var idA = FinOpsRecommendationsGoldenLiveTests.ServerIdA;
        foreach (var table in new[] { "database_config", "database_states", "collect.database_protection" })
            await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM {table} WHERE server_id = $1", idA);

        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var captured = now.AddDays(-2);
        await InsertConfigAsync(connection, ct, captured, "Sales", false);
        await InsertConfigAsync(connection, ct, captured, "Orders", false);

        async Task ProtectionAsync(DateTime at, string database, DateTime? created) =>
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collect.database_protection (collection_id, collection_time, server_id, server_name, database_name, create_date) VALUES ($1,$2,$3,$4,$5,$6)",
                CollectionIdGenerator.Next(), at, idA, FinOpsRecommendationsGoldenLiveTests.ServerNameA, database, created);

        async Task<FinOpsRecommendation> LicensingAsync() =>
            Assert.Single(await DarlingFinOpsRecommendationsReader.GetRecommendationsAsync(dataSource, idA, 1000m, TimeoutSeconds, cancellationToken: ct),
                r => r.Category == "Licensing");

        /* An older database and one with no known create time both stay checked. */
        await ProtectionAsync(now.AddHours(-2), "Sales", captured.AddHours(-1));
        await ProtectionAsync(now.AddHours(-2), "Orders", null);
        Assert.Equal(400m, (await LicensingAsync()).EstMonthlySavings);
        /* #13662: a database can be created again since the capture, so the advice names the capture's time. */
        var readAt = captured.ToString("yyyy-MM-dd HH:mm", System.Globalization.CultureInfo.InvariantCulture) + " UTC";
        Assert.Contains(readAt, (await LicensingAsync()).Detail, StringComparison.Ordinal);

        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE database_config SET is_encrypted = $2 WHERE server_id = $1 AND database_name = 'Orders'", idA, droppedOneWasEncrypted);
        await ProtectionAsync(now.AddHours(-1), "Sales", captured.AddHours(-1));
        await ProtectionAsync(now.AddHours(-1), "Orders", captured.AddHours(1));

        /* The answer is the same with no list of current databases and with one. */
        foreach (var listed in new[] { false, true })
        {
            if (listed)
            {
                foreach (var database in new[] { "Sales", "Orders" })
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        "INSERT INTO database_states (collection_id, collection_time, server_id, server_name, database_name, database_id, state_desc, is_in_standby) VALUES ($1,$2,$3,$4,$5,9,'ONLINE',FALSE)",
                        CollectionIdGenerator.Next(), now.AddMinutes(-10), idA, FinOpsRecommendationsGoldenLiveTests.ServerNameA, database);
            }

            var notChecked = await LicensingAsync();
            Assert.Null(notChecked.EstMonthlySavings);
            Assert.Equal("Low", notChecked.Severity);
            Assert.Contains("Orders", notChecked.Detail, StringComparison.Ordinal);
            Assert.DoesNotContain("Sales", notChecked.Detail, StringComparison.Ordinal);
            Assert.Contains(readAt, notChecked.Detail, StringComparison.Ordinal);
        }
    }

    /* #13429: server A is Enterprise before 2019, where TDE decides. No configuration capture is not the same as no TDE. */
    [Fact]
    public async Task EditionAdvice_NamesASaving_OnlyWhenTdeWasRead()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live FinOps recommendation reads test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await FinOpsRecommendationsGoldenLiveTests.SeedAsync(connection, ct, DateTime.UtcNow);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var idA = FinOpsRecommendationsGoldenLiveTests.ServerIdA;

        async Task<FinOpsRecommendation[]> LicensingAsync() =>
            (await DarlingFinOpsRecommendationsReader.GetRecommendationsAsync(dataSource, idA, 1000m, TimeoutSeconds, cancellationToken: ct))
                .Where(r => r.Category == "Licensing").ToArray();

        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE database_config SET is_encrypted = false WHERE server_id = $1", idA);
        Assert.Equal(400m, Assert.Single(await LicensingAsync()).EstMonthlySavings);

        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM database_config WHERE server_id = $1", idA);
        var notRead = Assert.Single(await LicensingAsync());
        Assert.Null(notRead.EstMonthlySavings);
        Assert.NotEqual("High", notRead.Severity);
        Assert.NotEqual("High", notRead.Confidence);
    }

    [Fact]
    public async Task Composer_ReportsAFailedCheck_ToTheHook_AndKeepsTheRest()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live FinOps recommendation reads test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await FinOpsRecommendationsGoldenLiveTests.SeedAsync(connection, ct, DateTime.UtcNow);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var idA = FinOpsRecommendationsGoldenLiveTests.ServerIdA;
        var baseline = await DarlingFinOpsRecommendationsReader.GetRecommendationsAsync(dataSource, idA, 1000m, TimeoutSeconds, cancellationToken: ct);
        Assert.Contains(baseline, r => r.Category == "Maintenance");

        /* The maintenance read selects from the v_running_jobs view; dropping the view on this scratch store breaks that one read. */
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await using var drop = new NpgsqlCommand("DROP VIEW v_running_jobs CASCADE", connection);
            await drop.ExecuteNonQueryAsync(ct);
        }

        var failed = new System.Collections.Generic.List<string>();
        var after = await DarlingFinOpsRecommendationsReader.GetRecommendationsAsync(
            dataSource, idA, 1000m, TimeoutSeconds, (label, ex) =>
            {
                Assert.NotNull(ex);
                failed.Add(label);
            }, cancellationToken: ct);

        Assert.Equal(new[] { "Maintenance window" }, failed.ToArray());
        Func<FinOpsRecommendation, string> key = r => $"{r.Severity}|{r.Category}|{r.Finding}|{r.Detail}|{r.EstMonthlySavings}";
        Assert.Equal(
            baseline.Where(r => r.Category != "Maintenance").Select(key).ToArray(),
            after.Select(key).ToArray());
    }



    [Fact]
    public async Task CpuRightSizing_FollowsTheUtilizationVerdict_OneRowOneWindowOneP95()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live FinOps recommendation reads test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await FinOpsRecommendationsGoldenLiveTests.SeedAsync(connection, ct, DateTime.UtcNow);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var idA = FinOpsRecommendationsGoldenLiveTests.ServerIdA;

        /* The seed's 22% CPU is RIGHT_SIZED (average 15% or more), so neither CPU row speaks: with a P95 of 24% the old rules said
           "reduce from 16 to 8" about a server the Utilization view called right-sized. */
        var util = await DarlingFinOpsUtilizationReader.GetUtilizationEfficiencyAsync(dataSource, idA, TimeoutSeconds, ct);
        Assert.Equal(ProvisioningVerdict.RightSized, util!.ProvisioningStatus);
        var rightSized = await DarlingFinOpsRecommendationsReader.GetRecommendationsAsync(dataSource, idA, 1000m, TimeoutSeconds, cancellationToken: ct);
        Assert.DoesNotContain(rightSized, r => r.Finding.StartsWith("CPU", StringComparison.Ordinal));

        /* An idle day (8% flat): OVER_PROVISIONED, and exactly one CPU row, read off the view's own 24-hour P95. */
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await using var idle = new NpgsqlCommand(
                "UPDATE cpu_utilization_stats SET sqlserver_cpu_utilization = 8 WHERE server_id = " + idA, connection);
            await idle.ExecuteNonQueryAsync(ct);
        }

        util = await DarlingFinOpsUtilizationReader.GetUtilizationEfficiencyAsync(dataSource, idA, TimeoutSeconds, ct);
        Assert.Equal(ProvisioningVerdict.OverProvisioned, util!.ProvisioningStatus);
        var idleRecs = await DarlingFinOpsRecommendationsReader.GetRecommendationsAsync(dataSource, idA, 1000m, TimeoutSeconds, cancellationToken: ct);
        var cpuRow = Assert.Single(idleRecs, r => r.Finding.StartsWith("CPU", StringComparison.Ordinal));
        Assert.Contains($"P95 = {util.P95CpuPct:N1}%", cpuRow.Finding, StringComparison.Ordinal);
        Assert.Contains("16 logical CPUs", cpuRow.Finding + cpuRow.Detail, StringComparison.Ordinal);
    }

    /* #10266: the VM right-sizing rule gives no advice for a window with no CPU sample (its P95 of 0 is not a measurement). Server A
       uses 4,000 MB of its 64 GB here, so the VM memory row (keep a quarter, 16 GB) replaces the compute row (keep 8 GB) while the CPU
       samples are there. Once they are gone the compute row is back, with no VM memory row and no CPU row. */
    [Fact]
    public async Task VmRightSizing_GivesNoAdvice_WhenTheWindowHoldsNoCpuSample()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live FinOps recommendation reads test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await FinOpsRecommendationsGoldenLiveTests.SeedAsync(connection, ct, DateTime.UtcNow);
            await using var small = new NpgsqlCommand(
                "UPDATE memory_stats SET total_server_memory_mb = 4000 WHERE server_id = " + FinOpsRecommendationsGoldenLiveTests.ServerIdA, connection);
            await small.ExecuteNonQueryAsync(ct);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var idA = FinOpsRecommendationsGoldenLiveTests.ServerIdA;

        var withCpu = await DarlingFinOpsRecommendationsReader.GetRecommendationsAsync(dataSource, idA, 1000m, TimeoutSeconds, cancellationToken: ct);
        var vmRow = Assert.Single(withCpu, r => r.Finding.StartsWith("Memory", StringComparison.Ordinal));
        Assert.StartsWith("Memory: reduce from 64GB to 16GB", vmRow.Finding, StringComparison.Ordinal);

        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await using var none = new NpgsqlCommand("DELETE FROM cpu_utilization_stats WHERE server_id = " + idA, connection);
            await none.ExecuteNonQueryAsync(ct);
        }

        var withoutCpu = await DarlingFinOpsRecommendationsReader.GetRecommendationsAsync(dataSource, idA, 1000m, TimeoutSeconds, cancellationToken: ct);
        var computeRow = Assert.Single(withoutCpu, r => r.Finding.StartsWith("Memory", StringComparison.Ordinal));
        Assert.StartsWith("Memory over-provisioned", computeRow.Finding, StringComparison.Ordinal);
        Assert.DoesNotContain(withoutCpu, r => r.Finding.StartsWith("CPU", StringComparison.Ordinal));
    }

    /// <summary>#13509: 16 logical processors on 8 physical cores are licensed as 8 on a physical machine and as 16 on a virtual one. A virtual
    /// machine, and each socket of a physical one, needs at least 4 core licenses.</summary>
    [Theory]
    [InlineData("NONE", 16, 4, 8, "$3,333")]
    [InlineData("HYPERVISOR", 16, 4, 16, "$6,667")]
    [InlineData("NONE", 8, 2, 8, "$3,333")]
    [InlineData("HYPERVISOR", 2, 1, 4, "$1,667")]
    public async Task DowngradeSaving_CountsTheLicensedCores_OfTheHostType(string hostType, int processors, int coresPerSocket, int cores, string saving)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live licensed cores test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var idA = FinOpsRecommendationsGoldenLiveTests.ServerIdA;
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await FinOpsRecommendationsGoldenLiveTests.SeedAsync(connection, ct, DateTime.UtcNow);
            await using var host = new NpgsqlCommand(
                $"UPDATE server_properties SET virtual_machine_type = '{hostType}', cpu_count = {processors}, socket_count = 2, cores_per_socket = {coresPerSocket} WHERE server_id = {idA}", connection);
            await host.ExecuteNonQueryAsync(ct);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var rows = await DarlingFinOpsRecommendationsReader.GetRecommendationsAsync(dataSource, idA, 1000m, TimeoutSeconds, cancellationToken: ct);
        var row = Assert.Single(rows, r => r.Finding.StartsWith("Enterprise to Standard", StringComparison.Ordinal));
        Assert.Contains(saving, row.Finding, StringComparison.Ordinal);
        Assert.Contains($"({cores} ", row.Finding, StringComparison.Ordinal);
        Assert.Equal(hostType != "NONE", row.Detail.Contains("Hyper-V", StringComparison.Ordinal));
    }
}
