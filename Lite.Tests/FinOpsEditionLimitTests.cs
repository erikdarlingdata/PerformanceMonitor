/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#12633: Lite's Standard Edition limit warning and health score sum.</summary>
public sealed class FinOpsEditionLimitTests(SharedDuckDbFixture fixture) : IClassFixture<SharedDuckDbFixture>
{
    [Theory]
    [InlineData("16.0.4135.4 - CU18", "NONE", 2, 8, 32, 65536L, null)]        // 16 physical cores, 32 logical
    [InlineData("16.0.4135.4 - CU18", "HYPERVISOR", 2, 8, 32, 65536L, "CPU: 32 cores (Standard limited to 24)")]
    [InlineData("16.0.4135.4 - CU18", null, 2, 16, 64, 65536L, null)]         // host type unknown
    [InlineData("17.0.1000.7 - RTM", "NONE", 2, 16, 64, 196608L, null)]       // 2025 allows 32 cores and 256 GB
    [InlineData("12.0.6449.1 - SP3", "NONE", 2, 20, 80, 327680L, null)]       // no entry for the version
    public void LicenseWarning_UsesTheVersionsLimitsAndPhysicalCoresOnAHost(
        string version, string? hostType, int sockets, int coresPerSocket, int cpus, long memoryMb, string? expected)
    {
        var row = new ServerPropertyRow
        {
            Edition = "Standard Edition (64-bit)", EngineEdition = 2, ProductVersion = version, CpuCount = cpus,
            SocketCount = sockets, CoresPerSocket = coresPerSocket, VirtualMachineType = hostType, PhysicalMemoryMb = memoryMb,
        };
        Assert.Equal(expected, row.LicenseWarning);
    }

    /// <summary>#13736: the edition advice names each limit an Enterprise server is over, with no saving, and counts a figure it did not get as not compared.</summary>
    [Theory]
    [InlineData(13, "NONE", 2, 8, 32, 140000.0, "140,000 MB")]              // 16 physical cores fit, the buffer pool does not
    [InlineData(16, "NONE", 2, 16, 64, 90000.0, "32 physical cores")]
    [InlineData(16, "HYPERVISOR", 8, 1, 8, 90000.0, "8 sockets")]
    [InlineData(17, "NONE", 2, 16, 64, 200000.0, null)]                     // 2025 allows 32 cores and 256 GB
    [InlineData(16, null, 2, 16, 64, null, null)]                           // neither figure read
    [InlineData(12, "NONE", 2, 20, 80, 327680.0, null)]                     // no entry for the version
    public void EnterpriseAdvice_NamesTheStandardLimitTheServerIsOver(
        int majorVersion, string? hostType, int sockets, int coresPerSocket, int cpus, double? bufferPoolMb, string? over)
    {
        var fit = StandardEditionFit.For(majorVersion, cpus, sockets, coresPerSocket, hostType, bufferPoolMb, null);
        Assert.Equal(over is not null, fit.OverLimit is not null);
        if (over is null)
        {
            Assert.Equal(majorVersion != 17, fit.Note.Contains("not compared", StringComparison.Ordinal));
            return;
        }

        var row = LocalDataService.OverStandardLimitRecommendation(fit, "");
        Assert.Contains(over, row.Detail, StringComparison.Ordinal);
        Assert.Equal("Low", row.Severity);
        Assert.Null(row.EstMonthlySavings);
    }

    /// <summary>#13736: after a restart the live buffer pool is small, so the largest size of the last 7 days is compared.</summary>
    [Fact]
    public async Task BufferPool_IsTheLargestOfTheLiveSizeAndTheLast7Days()
    {
        const int serverId = -1_373_600;
        fixture.ResetData();
        var service = new LocalDataService(fixture.DuckDb);
        Assert.Equal(9000, await service.LargestBufferPoolMbAsync(serverId, 9000));

        using (var connection = fixture.DuckDb.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            foreach (var (daysAgo, mb) in new[] { (8, 300000), (2, 200000), (0, 9000) })
            {
                using var command = connection.CreateCommand();
                command.CommandText = "INSERT INTO memory_stats (collection_id, collection_time, server_id, server_name, buffer_pool_mb) VALUES ($1, $2, $3, 'edition', $4)";
                command.Parameters.Add(new DuckDBParameter { Value = -1_373_600L - daysAgo });
                command.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow.AddDays(-daysAgo) });
                command.Parameters.Add(new DuckDBParameter { Value = serverId });
                command.Parameters.Add(new DuckDBParameter { Value = mb });
                await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
            }
        }

        Assert.Equal(200000, await service.LargestBufferPoolMbAsync(serverId, 9000));
        Assert.Equal(200000, await service.LargestBufferPoolMbAsync(serverId, null));
        Assert.Equal(250000, await service.LargestBufferPoolMbAsync(serverId, 250000));
    }

    [Fact]
    public void HealthScore_IsTheExactWeightedSum() =>
        Assert.Equal(60, FinOpsHealthCalculator.Overall(15, 87, 93));
}
