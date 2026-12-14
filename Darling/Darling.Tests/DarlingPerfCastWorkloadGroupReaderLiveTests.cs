/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10539: the PerfCast workload group read on seeded collect.resource_governor_stats rows. Each group's CPU per UTC hour, trimmed at the
/// edge hours, with baseline rows (a first sighting or a new statistics_start_time) and negative deltas never counted, and the collector's
/// facts. #1776 own-store: each test mints its own scratch database through <see cref="ScratchPostgres"/>.
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingPerfCastWorkloadGroupReaderLiveTests
{
    private const string Server = "darling-perfcast-workload-group";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(Server);

    /* The clock: 2026-11-30 05:30 UTC, a 5 hour lookback, so the window is (00:30, 05:30] and touches hours 00:00 to 05:00. */
    private static readonly DateTime AsOf = new(2026, 11, 30, 5, 30, 0, DateTimeKind.Utc);
    private static readonly TimeSpan Lookback = TimeSpan.FromHours(5);
    private static readonly DateTime Day = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime Epoch = Day.AddDays(-3);
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(30);

    private static async Task WithStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> seed, Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the PerfCast workload group read live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, Server, ct);
            await seed(connection, ct);
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(postgres, ct);
    }

    private static long _id = 7000;

    /// <summary>One group row as the collector writes it: <paramref name="intervalSeconds"/> 0 is a baseline, null an unmeasured interval.</summary>
    private static Task GroupAsync(
        NpgsqlConnection c, CancellationToken ct, string group, DateTime at, long deltaCpuMs, int? intervalSeconds = 300, long deltaRequests = 10,
        int groupId = 256, DateTime? epoch = null) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.resource_governor_stats
    (collection_id, collection_time, server_id, server_name, group_id, group_name, pool_id, statistics_start_time, total_cpu_usage_ms,
     total_request_count, delta_cpu_usage_ms, delta_request_count, delta_pool_cpu_usage_ms, sample_interval_seconds)
VALUES ($1, $2, $3, $4, $5, $6, 2, $7, 0, 0, $8, $9, 0, $10)",
            Interlocked.Increment(ref _id), DarlingMcpTestData.Naive(at), ServerId, Server, groupId, group, DarlingMcpTestData.Naive(epoch ?? Epoch),
            deltaCpuMs, deltaRequests, intervalSeconds);

    private static Task<PerfCastWorkloadGroupRead> ReadAsync(NpgsqlDataSource postgres, CancellationToken ct) =>
        DarlingPerfCastWorkloadGroupReader.ReadAsync(postgres, ServerId, Lookback, AsOf, Deadline, ct);

    private static IReadOnlyList<double?> CpuOf(PerfCastWorkloadGroupRead read, string group) => read.Groups.Single(g => g.GroupName == group).CpuMs;

    [Fact]
    public async Task The_edge_hours_count_only_the_part_of_a_row_s_interval_inside_the_window()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            /* The window starts at 00:30. Collected at 00:35 over 900 s, so its interval is (00:20, 00:35]: 5 of its 15 minutes are inside. */
            await GroupAsync(c, ct, "tenant_a", Day.AddMinutes(35), 9000, intervalSeconds: 900);
            /* as_of 05:30 cuts hour 05 short. Collected at 05:10 over 900 s, (04:55, 05:10]: 10 of its 15 minutes are in hour 05. */
            await GroupAsync(c, ct, "tenant_a", Day.AddHours(5).AddMinutes(10), 9000, intervalSeconds: 900);
            /* A whole hour counts a row whole. */
            await GroupAsync(c, ct, "tenant_a", Day.AddHours(2).AddMinutes(10), 4000, intervalSeconds: 900);
        }, async (postgres, ct) =>
        {
            var read = await ReadAsync(postgres, ct);
            Assert.Equal(Enumerable.Range(0, 6).Select(h => DateTime.SpecifyKind(Day.AddHours(h), DateTimeKind.Utc)), read.HoursUtc);
            var cpu = CpuOf(read, "tenant_a");
            Assert.Equal(3000, cpu[0]!.Value, 6);
            Assert.Equal(4000, cpu[2]!.Value, 6);
            Assert.Equal(6000, cpu[5]!.Value, 6);
            Assert.Null(cpu[1]);
            Assert.Equal(DarlingPerfCastWorkloadGroupReader.Source, read.CpuSource);
        });
    }

    [Fact]
    public async Task A_restart_s_new_statistics_start_time_is_a_baseline_not_a_drop_and_a_negative_delta_is_never_counted()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await GroupAsync(c, ct, "tenant_a", Day.AddHours(1).AddMinutes(10), 1000);
            /* The instance restarted: the counters count from a new statistics_start_time, so the collector writes a baseline row (interval 0)
               whose delta is the new counter, not the interval's work. */
            await GroupAsync(c, ct, "tenant_a", Day.AddHours(1).AddMinutes(15), 50000, intervalSeconds: 0, epoch: Day.AddHours(1).AddMinutes(12));
            await GroupAsync(c, ct, "tenant_a", Day.AddHours(1).AddMinutes(20), 200, epoch: Day.AddHours(1).AddMinutes(12));
            /* The collector clamps a drop to 0, so a store it wrote holds no negative delta. One here is left out of its hour. */
            await GroupAsync(c, ct, "tenant_a", Day.AddHours(1).AddMinutes(25), -500, epoch: Day.AddHours(1).AddMinutes(12));
            /* A row with no sample interval measured no interval: its delta is never counted. */
            await GroupAsync(c, ct, "tenant_a", Day.AddHours(1).AddMinutes(30), 7000, intervalSeconds: null, epoch: Day.AddHours(1).AddMinutes(12));
        }, async (postgres, ct) =>
        {
            var read = await ReadAsync(postgres, ct);
            Assert.Equal(1200, CpuOf(read, "tenant_a")[1]!.Value, 6);
            Assert.Equal(1, read.Collector.BaselineRows);
            Assert.Equal(1, read.Collector.NegativeDeltaRows);
        });
    }

    [Fact]
    public async Task Two_groups_read_per_hour_with_a_gap_hour_named_and_internal_and_default_never_tenants()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await GroupAsync(c, ct, "tenant_a", Day.AddHours(1).AddMinutes(10), 1000, deltaRequests: 30);
            await GroupAsync(c, ct, "tenant_a", Day.AddHours(3).AddMinutes(10), 3000, deltaRequests: 10);
            await GroupAsync(c, ct, "internal", Day.AddHours(1).AddMinutes(10), 700, groupId: 1);
            await GroupAsync(c, ct, "default", Day.AddHours(1).AddMinutes(10), 400, groupId: 2);
            /* An interval over half an hour follows a collection gap: its hour is named, and its CPU still counts. */
            await GroupAsync(c, ct, "internal", Day.AddHours(3).AddMinutes(40), 900, intervalSeconds: 2400, groupId: 1);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, drain_rows_read)
VALUES (1, $1, $2, 'resource_governor_stats', $3, 5, 'SUCCESS', 3, NULL)",
                ServerId, Server, DarlingMcpTestData.Naive(Day.AddHours(2)));
        }, async (postgres, ct) =>
        {
            var read = await ReadAsync(postgres, ct);
            Assert.Equal(new[] { "default", "internal", "tenant_a" }, read.Groups.Select(g => g.GroupName));
            Assert.Equal(new double?[] { null, 1000, null, 3000, null, null }, CpuOf(read, "tenant_a"));
            Assert.Equal(new double?[] { null, 700, null, 900, null, null }, CpuOf(read, "internal"));
            Assert.Equal(20, read.Groups.Single(g => g.GroupName == "tenant_a").MeanRequestsPerHour!.Value, 6);
            Assert.Equal([DateTime.SpecifyKind(Day.AddHours(3), DateTimeKind.Utc)], read.Collector.GapHoursUtc);
            Assert.Equal(1, read.Collector.RunsWithoutDrainCount);
            Assert.Equal(0, read.Collector.RunsAtCandidateCap);
            Assert.Null(read.Collector.ExcludedDatabases);

            var units = read.ToEngineInputs(defaultIsTenant: false);
            Assert.True(units.Single(u => u.DatabaseName == "internal").IsSystemDatabase);
            Assert.True(units.Single(u => u.DatabaseName == "default").IsSystemDatabase);
            Assert.False(units.Single(u => u.DatabaseName == "tenant_a").IsSystemDatabase);
            Assert.False(read.ToEngineInputs(defaultIsTenant: true).Single(u => u.DatabaseName == "default").IsSystemDatabase);
            Assert.All(units, u => Assert.Null(u.SizeBytesNow));
        });
    }

    [Fact]
    public async Task Requests_per_hour_divide_by_the_covered_part_of_the_edge_hours_not_a_whole_hour()
    {
        /* as_of 05:30 with a 1 day lookback: the window is (11-29 05:30, 11-30 05:30], so its first and last hours each cover 30 minutes. */
        var lookback = TimeSpan.FromDays(1);
        var start = Day.AddDays(-1).AddHours(5).AddMinutes(30);
        await WithStoreAsync(async (c, ct) =>
        {
            /* Each row's 600 s interval lies inside the window, so each counts whole: 100 requests in the first half hour, 100 in a whole
               hour and 50 in the last half hour, 250 over 2 covered hours. */
            await GroupAsync(c, ct, "tenant_a", start.AddMinutes(10), 1000, intervalSeconds: 600, deltaRequests: 100);
            await GroupAsync(c, ct, "tenant_a", Day.AddHours(2).AddMinutes(10), 1000, intervalSeconds: 600, deltaRequests: 100);
            await GroupAsync(c, ct, "tenant_a", Day.AddHours(5).AddMinutes(20), 1000, intervalSeconds: 600, deltaRequests: 50);
        }, async (postgres, ct) =>
        {
            var read = await DarlingPerfCastWorkloadGroupReader.ReadAsync(postgres, ServerId, lookback, AsOf, Deadline, ct);
            var group = read.Groups.Single(g => g.GroupName == "tenant_a");
            Assert.Equal(100, group.Requests[0]!.Value, 6);
            Assert.Equal(50, group.Requests[^1]!.Value, 6);
            Assert.Equal(125, group.MeanRequestsPerHour!.Value, 6);
        });
    }
}
