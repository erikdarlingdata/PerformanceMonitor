/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/// <summary>The edges of the FinOps recommendation reads: the cutoff, each limit, the newest row and the server.</summary>
/* #1776 own-store: the test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class FinOpsRecommendationEdgesRowsLiveTests
{
    private const int ServerId = 14673;
    private const int OtherServerId = 14674;
    private const int Timeout = 30;
    private static readonly DateTime Cutoff = new(2026, 11, 13, 12, 0, 0, DateTimeKind.Unspecified);

    [Fact]
    public async Task EachRead_KeepsToItsServer_ItsCutoff_AndItsLimits()
    {
        var ct = TestContext.Current.CancellationToken;
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live FinOps reads.");
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var connection = await store.OpenConnectionAsync(ct);

        Task Add(string table, int server, double hour, params (string, object?)[] values) =>
            StoreRowSeed.InsertAsync(connection, table, server, "pm14673-" + server, Cutoff.AddHours(hour), ct, values);

        /* Edition facts and engine edition: the newest row, which is not the last one stored. */
        Task Properties(int server, double hour, string edition, string version, int cpus, string role, bool hadr, int engine) =>
            Add("server_properties", server, hour, ("edition", edition), ("product_version", version), ("cpu_count", cpus),
                ("ag_replica_role", role), ("is_hadr_enabled", hadr), ("engine_edition", engine));
        await Properties(ServerId, 2, "Enterprise Edition", "16.0.4000.1", 12, "PRIMARY", true, 3);
        await Properties(ServerId, 1, "Standard Edition", "14.0.1000.1", 4, "Standalone", false, 2);
        await Properties(OtherServerId, 3, "Express Edition", "13.0.1000.1", 2, "SECONDARY", false, 4);

        var facts = (await DarlingFinOpsRecommendationsReader.GetEditionFactsAsync(store, ServerId, Timeout, ct))!.Value;
        Assert.Equal(("Enterprise Edition", 16, 12, "PRIMARY", true), (facts.Edition, facts.MajorVersion, facts.CpuCount, facts.AgReplicaRole, facts.IsHadrEnabled));
        Assert.Equal(3, await DarlingFinOpsRecommendationsReader.GetEngineEditionAsync(store, ServerId, Timeout, ct));
        /* The reader looks at the first row only, so the statement's own row count shows a lost limit. */
        await using (var edition = new NpgsqlCommand(DarlingFinOpsRecommendationsReader.EngineEditionSql, connection))
        {
            edition.Parameters.AddWithValue(ServerId);
            await using var editionRows = await edition.ExecuteReaderAsync(ct);
            Assert.True(await editionRows.ReadAsync(ct));
            Assert.False(await editionRows.ReadAsync(ct));
        }

        /* Memory: 100 to 2000 in 20 samples from the cutoff on, so the 95th percentile lies 0.05 of the way from 1900 to 2000. */
        for (var i = 0; i < 20; i++)
        {
            await Add("memory_stats", ServerId, i, ("total_server_memory_mb", (i + 1) * 100));
        }

        await Add("memory_stats", ServerId, -1, ("total_server_memory_mb", 90_000));
        await Add("memory_stats", OtherServerId, 1, ("total_server_memory_mb", 90_000));
        Assert.Equal((1905, 20L, RightSizingWindow.Describe(20, TimeSpan.FromHours(19))),
            await DarlingFinOpsRecommendationsReader.GetMemoryP95Async(store, ServerId, Cutoff, Timeout, ct));

        /* Jobs: 3 long runs are enough and 2 are not, whatever lies before the cutoff, on the other server or without an average. */
        Task Job(int server, double hour, string job, bool ranLong, int duration = 10, int average = 5) =>
            Add("running_jobs", server, hour, ("job_name", job), ("is_running_long", ranLong), ("current_duration_seconds", duration), ("avg_duration_seconds", average));
        await Job(ServerId, 0, "three", true, 10, 2);
        await Job(ServerId, 1, "three", true, 20, 4);
        await Job(ServerId, 2, "three", true, 30, 6);
        await Job(ServerId, 3, "three", false, 60, 8);
        await Job(ServerId, 1, "two", true);
        await Job(ServerId, 2, "two", true);
        await Job(ServerId, 3, "two", false);
        await Job(ServerId, -1, "two", true);
        await Job(OtherServerId, 1, "two", true);
        await Job(ServerId, 4, "two", true, average: 0);
        Assert.Equal(new[] { new MaintenanceJobRun("three", 30, 60, 5, 3) },
            await DarlingFinOpsRecommendationsReader.GetMaintenanceJobRunsAsync(store, ServerId, Cutoff, Timeout, ct));

        /* Eleven jobs, the one with the fewest long runs over the cap. */
        const int ManyJobsServerId = 14675;
        for (var job = 0; job <= 10; job++)
        {
            for (var run = 0; run < 3 + job; run++)
            {
                await Job(ManyJobsServerId, run, "job" + job, true);
            }
        }

        Assert.Equal(Enumerable.Range(1, 10).Reverse().Select(j => "job" + j),
            (await DarlingFinOpsRecommendationsReader.GetMaintenanceJobRunsAsync(store, ManyJobsServerId, Cutoff, Timeout, ct)).Select(r => r.JobName));

        /* Storage: 1,001 reads are enough and 1,000 are not. */
        Task Io(int server, double hour, string database, int reads, int stallRead, int writes, int stallWrite) =>
            Add("file_io_stats", server, hour, ("database_name", database), ("delta_reads", reads), ("delta_stall_read_ms", stallRead),
                ("delta_writes", writes), ("delta_stall_write_ms", stallWrite));
        await Io(ServerId, 0, "over", 501, 11, 7, 13);
        await Io(ServerId, 5, "over", 500, 12, 8, 14);
        await Io(ServerId, 1, "at", 1_000, 1, 1, 1);
        await Io(ServerId, -1, "at", 1, 1, 1, 1);
        await Io(OtherServerId, 1, "at", 1, 1, 1, 1);
        Assert.Equal(new[] { new StorageTierIo("over", 1_001, 23, 15, 27, Cutoff, Cutoff.AddHours(5), 2) },
            await DarlingFinOpsRecommendationsReader.GetStorageTierIoAsync(store, ServerId, Cutoff, Timeout, ct));

        /* Reserved capacity: 24 samples of 10 and 30 are enough and 23 are not. */
        for (var i = 0; i < 24; i++)
        {
            await Add("cpu_utilization_stats", ServerId, i, ("sqlserver_cpu_utilization", i % 2 == 0 ? 10 : 30));
            await Add("cpu_utilization_stats", OtherServerId, i - 1, ("sqlserver_cpu_utilization", 90));
        }

        await Add("cpu_utilization_stats", ServerId, -1, ("sqlserver_cpu_utilization", 100));
        var (average, deviation) = (await DarlingFinOpsRecommendationsReader.GetReservedCapacityAsync(store, ServerId, Cutoff, Timeout, ct))!.Value;
        Assert.Equal(20m, average);
        Assert.Equal(Math.Sqrt(24 * 100 / 23d), (double)deviation, 6);
        Assert.Null(await DarlingFinOpsRecommendationsReader.GetReservedCapacityAsync(store, OtherServerId, Cutoff, Timeout, ct));
    }
}
