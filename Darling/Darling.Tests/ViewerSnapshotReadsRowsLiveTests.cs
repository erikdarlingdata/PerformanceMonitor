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
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>Which stored captures the viewer reads of sessions, plan cache and system health events return.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class ViewerSnapshotReadsRowsLiveTests
{
    private const int ServerId = 14673;
    private const int OtherServerId = 14674;
    private static readonly DateTime Start = new(2026, 11, 13, 12, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime End = Start.AddHours(1);

    [Fact]
    public async Task TheLatestBatch_AndTheSlicer_ReadOneServersSessions()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        Task Add(int session, double minute, int cpu, int server = ServerId, string database = "a") =>
            StoreRowSeed.InsertAsync(connection, "query_snapshots", server, "pm14673-" + server, Start.AddMinutes(minute), ct,
                ("session_id", session), ("database_name", database), ("query_text", "SELECT 1"), ("program_name", "app"), ("cpu_time_ms", cpu),
                ("total_elapsed_time_ms", cpu * 2), ("reads", cpu * 3), ("logical_reads", cpu * 4), ("writes", cpu * 5),
                ("requested_memory_mb", 11), ("used_memory_mb", 12), ("max_used_memory_mb", 13), ("tempdb_current_mb", 14), ("tempdb_allocations_mb", 15),
                ("tran_log_used_mb", 16), ("tran_start_time", Start.AddMinutes(-7)), ("request_id", 17));

        await Add(51, 0, 1_000);
        await Add(52, 10, 900);
        await Add(53, 60, 100);
        await Add(54, 60, 300);
        await Add(55, 60, 200, database: "b");
        await Add(56, 61, 800, OtherServerId);
        await Add(57, 60, 700, OtherServerId);
        await Add(58, 10, 600, OtherServerId);

        var batch = await viewer.GetLatestQuerySnapshotBatchAsync(ServerId, null, ct);
        Assert.Equal(End, batch.BatchTime);
        Assert.Equal([54, 55, 53], batch.Rows.Select(r => r.SessionId));
        Assert.Equal([55], (await viewer.GetLatestQuerySnapshotBatchAsync(ServerId, ["b"], ct)).Rows.Select(r => r.SessionId));

        /* The window's own start is out, its end is in. */
        var (total, rows) = await viewer.GetLatestQuerySnapshotsAsync(ServerId, Start, End, null, ct);
        Assert.Equal(4, total);
        Assert.Equal([54, 55, 53, 52], rows.Select(r => r.SessionId));
        foreach (var row in rows.Concat(batch.Rows))
        {
            Assert.Equal((11d, 12d, 13d), (row.RequestedMemoryMb, row.UsedMemoryMb, row.MaxUsedMemoryMb));
            Assert.Equal((14d, 15d, 16d), (row.TempdbCurrentMb, row.TempdbAllocationsMb, row.TranLogUsedMb));
            Assert.Equal((Start.AddMinutes(-7), 17), (row.TranStartTime, row.RequestId));
        }

        var buckets = await viewer.GetActiveQuerySlicerDataAsync(ServerId, Start, End, null, ct);
        Assert.Equal([Start.AddMinutes(10), End], buckets.Select(b => b.BucketTime));
        Assert.Equal([(1L, 900d, 1_800d), (3L, 600d, 1_200d)], buckets.Select(b => ((long)b.SessionCount, b.TotalCpu, b.TotalElapsed)));
        Assert.Equal([(2_700d, 3_600d, 4_500d), (1_800d, 2_400d, 3_000d)], buckets.Select(b => (b.TotalReads, b.TotalLogicalReads, b.TotalWrites)));

        /* A day's window has hour buckets. */
        var hours = await viewer.GetActiveQuerySlicerDataAsync(ServerId, Start.AddHours(-23), End, null, ct);
        Assert.Equal([(Start, 2L), (End, 3L)], hours.Select(b => (b.BucketTime, (long)b.SessionCount)));
    }

    [Fact]
    public async Task ThePlanCacheSnapshot_IsTheServersNewestCaptureInTheWindow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        Task Add(string type, int minute, int size, int plans, int server = ServerId) =>
            StoreRowSeed.InsertAsync(connection, "plan_cache_stats", server, "pm14673-" + server, Start.AddMinutes(minute), ct,
                ("cacheobjtype", "Compiled Plan"), ("objtype", type), ("total_plans", plans), ("total_size_mb", size),
                ("single_use_plans", 3), ("single_use_size_mb", 4), ("multi_use_plans", 5), ("multi_use_size_mb", 6),
                ("avg_use_count", 7), ("avg_size_kb", 8), ("oldest_plan_create_time", Start.AddDays(-1)));

        await Add("at start", 0, 999, 9);
        Assert.Empty(await viewer.GetPlanCacheSnapshotAsync(ServerId, Start, End, ct));

        await Add("older", 49, 999, 9);
        await Add("after", 61, 999, 9);
        await Add("other", 55, 999, 9, OtherServerId);
        for (var i = 1; i <= 29; i++)
        {
            await Add("group" + i, 50, i, 1);
        }

        await Add("few plans", 50, 50, 1);
        await Add("many plans", 50, 50, 2);

        /* 31 groups, the smallest one over the cap, and a tie on size that the plan count breaks. */
        var rows = await viewer.GetPlanCacheSnapshotAsync(ServerId, Start, End, ct);
        Assert.Equal(rows, await viewer.GetPlanCacheSnapshotAsync(ServerId, Start, Start.AddMinutes(50), ct));
        Assert.Equal(["many plans", "few plans", .. Enumerable.Range(2, 28).Reverse().Select(i => "group" + i)], rows.Select(r => r.Objtype));
        Assert.Equal(new PlanCacheSnapshotRow("Compiled Plan", "many plans", 2, 50, 3, 4, 5, 6, 7m, 8, Start.AddDays(-1)), rows[0]);
        Assert.Equal(Start.AddMinutes(50), (await viewer.GetPlanCacheSummaryAsync(ServerId, Start, End, ct)).CollectionTime);
    }

    [Fact]
    public async Task TheSystemHealthEvents_AreOneServersWindow_NewestFirst()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        const string Scheduler = "scheduler_monitor_system_health_ring_buffer_recorded";

        /* The CPU figure tells the events apart. */
        Task Add(int cpu, int minute, int server = ServerId, string type = Scheduler) =>
            StoreRowSeed.InsertAsync(connection, "system_health_events", server, "pm14673-" + server, Start.AddMinutes(minute), ct,
                ("event_type", type), ("event_xml", $"""
                    <event name="{Scheduler}" package="sqlos" timestamp="{Start.AddMinutes(minute):yyyy-MM-dd'T'HH:mm:ss}Z">
                      <data name="process_utilization"><value>{cpu}</value></data>
                      <data name="system_idle"><value>1</value></data>
                      <data name="memory_utilization"><value>100</value></data>
                    </event>
                    """));

        await Add(91, 0);
        await Add(92, 20);
        await Add(93, 60);
        await Add(94, 61);
        await Add(95, 30, OtherServerId);
        await Add(96, 30, type: "error_reported");

        Assert.Equal(new int?[] { 93, 92 }, (await viewer.GetSchedulerIssuesAsync(ServerId, Start, End, ct)).Select(r => r.SqlCpuUtilization));
    }

    private static async Task<ScratchPostgres> CreateAsync(CancellationToken ct)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live viewer reads.");
        return await ScratchPostgres.CreateAsync(connectionString!, ct);
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }
}
