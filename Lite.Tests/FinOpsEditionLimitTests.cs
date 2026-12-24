/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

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

    [Fact]
    public void HealthScore_IsTheExactWeightedSum() =>
        Assert.Equal(60, FinOpsHealthCalculator.Overall(15, 87, 93));
}
