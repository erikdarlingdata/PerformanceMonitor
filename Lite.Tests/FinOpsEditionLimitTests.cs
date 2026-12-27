/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#12633: Lite's Standard Edition limit warning and health score sum.</summary>
public sealed class FinOpsEditionLimitTests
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

    [Fact]
    public void HealthScore_IsTheExactWeightedSum() =>
        Assert.Equal(60, FinOpsHealthCalculator.Overall(15, 87, 93));
}
