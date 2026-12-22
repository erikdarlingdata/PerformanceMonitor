/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Lite.Tests;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// Every FinOps scenario's CPU samples must sit inside the window the FinOps utilization read uses
/// (<c>GetUtilizationEfficiencyAsync</c>: the last 24 hours from now), at any time of day the suite runs.
///
/// <para>Seeded from <see cref="TestDataSeeder.TestPeriodStart"/>, which is anchored to 04:00 UTC (#4385), the
/// samples sat 24 to 28 hours back between 03:45 and 04:00 UTC. The read found none, so HasCpuSample was false
/// and the CPU and VM right-sizing rules gave no advice: six FinOpsTests failed every day in that quarter hour.
/// The seeder takes a clock, so this class places the samples as a run at 03:50 would, without waiting for the
/// real clock to get there. The read test below keeps the window this class checks equal to the read's.</para>
/// </summary>
public sealed class FinOpsCpuSampleWindowTests : IClassFixture<SharedDuckDbFixture>
{
    /// <summary>The hours <c>GetUtilizationEfficiencyAsync</c> reads back from now. Checked against the read below.</summary>
    private const int UtilizationWindowHours = 24;

    /// <summary>Every FinOps scenario that seeds cpu_utilization_stats. A new one goes here too.</summary>
    private static readonly Dictionary<string, Func<TestDataSeeder, Task>> Scenarios = new()
    {
        ["OverProvisionedEnterprise"] = s => s.SeedOverProvisionedEnterpriseAsync(),
        ["RightSizing"] = s => s.SeedRightSizingScenarioAsync(engineEdition: 3, withCpuSamples: true),
        ["VmRightSizingTarget"] = s => s.SeedVmRightSizingTargetAsync(),
        ["AzureSqlDbVcore"] = s => s.SeedAzureSqlDbVcoreAsync(),
        ["CleanFinOpsServer"] = s => s.SeedCleanFinOpsServerAsync(),
        ["StableCpuForReservedCapacity"] = s => s.SeedStableCpuForReservedCapacityAsync(),
        ["BurstyCpu"] = s => s.SeedBurstyCpuAsync()
    };

    private readonly DuckDbInitializer _duckDb;

    public FinOpsCpuSampleWindowTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    /// <summary>
    /// Each scenario at 03:50 UTC (inside the quarter hour before the 04:00 anchor rolls forward a day, when the
    /// anchored samples were all more than 24 hours old) and at 12:00 UTC (an ordinary hour).
    ///
    /// <para>Both are on a day 30 days before the run. A sample placed from <see cref="TestDataSeeder.TestPeriodStart"/>,
    /// which the real clock anchors, then falls outside the window at either time, so a scenario that goes back to
    /// the anchored seed fails here on any day, not only in the quarter hour it breaks in.</para>
    /// </summary>
    public static TheoryData<string, int, int> ScenariosAtTimesOfDay()
    {
        var data = new TheoryData<string, int, int>();
        foreach (var scenario in Scenarios.Keys)
        {
            data.Add(scenario, 3, 50);
            data.Add(scenario, 12, 0);
        }
        return data;
    }

    [Theory]
    [MemberData(nameof(ScenariosAtTimesOfDay))]
    public async Task EveryCpuSampleIsInsideTheUtilizationWindow(string scenario, int hour, int minute)
    {
        var nowUtc = DateTime.UtcNow.Date.AddDays(-30).AddHours(hour).AddMinutes(minute);

        using (var seeder = new TestDataSeeder(_duckDb, () => nowUtc))
        {
            await Scenarios[scenario](seeder);
        }

        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        using var command = connection.CreateCommand();
        command.CommandText = @"
SELECT
    COUNT(*) AS seeded,
    COUNT(*) FILTER (WHERE collection_time >= $2 AND collection_time <= $3) AS in_window
FROM v_cpu_utilization_stats
WHERE server_id = $1";
        command.Parameters.Add(new DuckDBParameter { Value = TestDataSeeder.TestServerId });
        command.Parameters.Add(new DuckDBParameter { Value = nowUtc.AddHours(-UtilizationWindowHours) });
        command.Parameters.Add(new DuckDBParameter { Value = nowUtc });

        using var reader = await command.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        var seeded = Convert.ToInt64(reader.GetValue(0));
        var inWindow = Convert.ToInt64(reader.GetValue(1));

        Assert.True(seeded > 0, $"{scenario} seeded no CPU samples.");
        if (inWindow != seeded)
        {
            Assert.Fail(
                $"{scenario} at {nowUtc:HH:mm} UTC: {inWindow} of its {seeded} CPU samples are inside the " +
                $"{UtilizationWindowHours}-hour utilization read " +
                $"({nowUtc.AddHours(-UtilizationWindowHours):yyyy-MM-dd HH:mm} to {nowUtc:yyyy-MM-dd HH:mm} UTC).");
        }
    }

    /// <summary>The read counts the samples of the last <see cref="UtilizationWindowHours"/> hours and no older one.</summary>
    [Fact]
    public async Task UtilizationRead_CountsOnlyTheCpuSamplesInsideItsWindow()
    {
        var now = DateTime.UtcNow;
        using (var readLock = _duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync();

            using (var memory = connection.CreateCommand())
            {
                memory.CommandText = @"
INSERT INTO memory_stats
    (collection_id, collection_time, server_id, server_name, total_physical_memory_mb, available_physical_memory_mb,
     target_server_memory_mb, total_server_memory_mb, buffer_pool_mb)
VALUES (-1, $1, $2, 'WindowSrv', 8192, 4000, 4000, 3000, 2000)";
                memory.Parameters.Add(new DuckDBParameter { Value = now.AddHours(-1) });
                memory.Parameters.Add(new DuckDBParameter { Value = TestDataSeeder.TestServerId });
                await memory.ExecuteNonQueryAsync();
            }

            foreach (var (id, at, cpu) in new[]
            {
                (-2L, now.AddHours(-(UtilizationWindowHours - 1)), 40),
                (-3L, now.AddHours(-(UtilizationWindowHours + 1)), 90),
            })
            {
                using var sample = connection.CreateCommand();
                sample.CommandText = @"
INSERT INTO cpu_utilization_stats
    (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
VALUES ($1, $2, $3, 'WindowSrv', $2, $4, 0)";
                sample.Parameters.Add(new DuckDBParameter { Value = id });
                sample.Parameters.Add(new DuckDBParameter { Value = at });
                sample.Parameters.Add(new DuckDBParameter { Value = TestDataSeeder.TestServerId });
                sample.Parameters.Add(new DuckDBParameter { Value = cpu });
                await sample.ExecuteNonQueryAsync();
            }
        }

        var row = await new LocalDataService(_duckDb).GetUtilizationEfficiencyAsync(TestDataSeeder.TestServerId);

        Assert.NotNull(row);
        Assert.Equal(1L, row!.CpuSamples);
        Assert.Equal(40, row.MaxCpuPct);
    }
}
