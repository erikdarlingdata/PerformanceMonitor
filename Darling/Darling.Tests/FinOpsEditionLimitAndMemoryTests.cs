/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage.FinOps;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#12633: the Standard Edition limit warning, the VM memory floor and the health score sum.</summary>
public sealed class FinOpsEditionLimitAndMemoryTests
{
    [Theory]
    [InlineData("NONE", 2, 8, 32, null)]                                             // 16 physical cores, 32 logical
    [InlineData("NONE", 2, 16, 64, "CPU: 32 cores (Standard limited to 24)")]
    [InlineData("HYPERVISOR", 2, 8, 32, "CPU: 32 cores (Standard limited to 24)")]   // a virtual machine counts logical CPUs
    [InlineData(null, 2, 16, 64, null)]                                              // host type unknown
    [InlineData("NONE", null, null, 64, null)]                                       // topology unknown
    public void LicenseWarning_CountsPhysicalCoresOnAHostAndLogicalCpusInAVirtualMachine(
        string? hostType, int? sockets, int? coresPerSocket, int cpus, string? expected)
    {
        var row = new ServerPropertyRow
        {
            Edition = "Standard Edition (64-bit)", EngineEdition = 2, ProductVersion = "16.0.4135.4 - CU18", CpuCount = cpus,
            SocketCount = sockets, CoresPerSocket = coresPerSocket, VirtualMachineType = hostType, PhysicalMemoryMb = 65536,
        };
        Assert.Equal(expected, row.LicenseWarning);
    }

    [Theory]
    [InlineData("17.0.1000.7 - RTM", 32, 196608L, null)]
    [InlineData("17.0.1000.7 - RTM", 40, 327680L, "CPU: 40 cores (Standard limited to 32); RAM: 320GB (Standard limited to 256GB)")]
    [InlineData("16.0.4135.4 - CU18", 32, 196608L, "CPU: 32 cores (Standard limited to 24); RAM: 192GB (Standard limited to 128GB)")]
    [InlineData("12.0.6449.1 - SP3", 40, 327680L, null)]   // no entry for the version
    [InlineData("", 40, 327680L, null)]                    // version unknown
    public void LicenseWarning_TakesTheLimitsOfTheServersVersion(string version, int cpus, long memoryMb, string? expected)
    {
        var row = new ServerPropertyRow
        {
            Edition = "Standard Edition (64-bit)", EngineEdition = 2, ProductVersion = version, CpuCount = cpus,
            SocketCount = 2, CoresPerSocket = cpus / 2, VirtualMachineType = "NONE", PhysicalMemoryMb = memoryMb,
        };
        Assert.Equal(expected, row.LicenseWarning);
    }

    [Fact]
    public void VmMemoryRow_IsNotGivenWhenTwiceTheP95IsNoReduction_AndNeverTargetsBelowIt()
    {
        // 256 GB with a P95 of 63 GB: a quarter of the RAM is the memory SQL Server already uses.
        var atP95 = FinOpsRecommendationFigures.VmRightSizing(90m, "w", 2, 262144, 64512, 16, "m", 1000m);
        Assert.Contains("from 256GB to 126GB", Assert.Single(atP95).Finding, System.StringComparison.Ordinal);

        // The 8 GB floor on an 8 GB host is no reduction, so there is no row.
        Assert.Empty(FinOpsRecommendationFigures.VmRightSizing(90m, "w", 2, 8192, 1000, 16, "m", 1000m));
    }

    [Fact]
    public void HealthScore_IsTheExactWeightedSum() =>
        Assert.Equal(60, FinOpsHealthCalculator.Overall(15, 87, 93));
}
