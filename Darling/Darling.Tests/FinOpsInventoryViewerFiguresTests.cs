/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage.FinOps;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The Server Inventory figures the desktop grid computes itself: the Standard-edition license warning
/// and the Azure SQL Database hardware blanks and note. Expected values are worked out by hand.
/// </summary>
public sealed class FinOpsInventoryViewerFiguresTests
{
    /// <summary>A server with no monthly cost has empty cost cells, and a server with one keeps both figures.</summary>
    [Fact]
    public void InventoryCost_WithNoMonthlyCostSet_IsEmpty()
    {
        var unset = new ServerPropertyRow { MonthlyCost = 0m };
        Assert.Equal((decimal?)null, unset.MonthlyCost);
        Assert.Equal((decimal?)null, unset.AnnualCost);

        var set = new ServerPropertyRow { MonthlyCost = 100m };
        Assert.Equal(100m, set.MonthlyCost);
        Assert.Equal(1200m, set.AnnualCost);
    }

    [Theory]
    [InlineData(true, 35, 16384, 8000, 50, 90)]   // cpu 75, memory 100 (buffer pool 49% of RAM), storage 100: 30 + 30 + 30
    [InlineData(true, 100, 16384, 3000, 20, 40)]  // cpu 0, memory 60 (18% of RAM), storage 75: 0 + 18 + 22.5
    [InlineData(false, 0, 16384, 8000, 50, 100)]  // no CPU sample: the CPU term is left out, memory and storage keep 30:30
    public void HealthScore_IsTheUtilizationRule_OverP95BufferPoolAndFreeSpace(
        bool hasCpu, int p95, int physicalMb, int bufferPoolMb, int freePct, int expected) =>
        Assert.Equal(expected, FinOpsUtilizationFigures.HealthScore(hasCpu, p95, physicalMb, bufferPoolMb, freePct));

    [Theory]
    [InlineData(59, "poor")]
    [InlineData(60, "fair")]
    [InlineData(79, "fair")]
    [InlineData(80, "good")]
    public void HealthBand_CutsAt60And80(int score, string band)
    {
        Assert.Equal(band, FinOpsUtilizationFigures.HealthBand(score));
    }

    [Theory]
    [InlineData("Standard Edition (64-bit)", 24, 131072L, null)]
    [InlineData("Standard Edition (64-bit)", 25, 131072L, "CPU: 25 cores (Standard limited to 24)")]
    [InlineData("Standard Edition (64-bit)", 24, 131073L, "RAM: 128GB (Standard limited to 128GB)")]
    [InlineData("Standard Edition (64-bit)", 32, 262144L, "CPU: 32 cores (Standard limited to 24); RAM: 256GB (Standard limited to 128GB)")]
    [InlineData("Enterprise Edition (64-bit)", 64, 524288L, null)]
    public void LicenseWarning_FiresOnlyOnStandardOverTheCaps(string edition, int cpus, long memoryMb, string? expected)
    {
        var row = new ServerPropertyRow
        {
            Edition = edition, EngineEdition = 2, ProductVersion = "16.0.4135.4", CpuCount = cpus, PhysicalMemoryMb = memoryMb,
            SocketCount = 1, CoresPerSocket = cpus, VirtualMachineType = "NONE",
        };
        Assert.Equal(expected, row.LicenseWarning);
        Assert.Equal(expected, FinOpsInventoryFigures.LicenseWarning(edition, 2, 16, cpus, 1, cpus, "NONE", memoryMb));
    }

    /// <summary>L5 (#5542): the inventory has no score both with no CPU sample and with no memory sample, and the note names the one
    /// that applies. A server with no verdict has no CPU sample; a server with a verdict has one, so it lacks the memory sample.</summary>
    [Fact]
    public void NoScoreNote_NamesTheInputThatIsMissing()
    {
        var noCpu = new ServerPropertyRow { HealthScore = null };
        Assert.Contains("no CPU sample", noCpu.HealthScoreNote, StringComparison.Ordinal);

        var noMemory = new ServerPropertyRow { ProvisioningStatus = PerformanceMonitor.Common.ProvisioningVerdict.RightSized, HealthScore = null };
        Assert.Contains("no memory sample", noMemory.HealthScoreNote, StringComparison.Ordinal);
    }

    [Fact]
    public void LicenseWarning_NeverWarnsOnAzureSqlDatabaseHostMemory()
    {
        const string edition = "Azure SQL Database (Standard)";
        var row = new ServerPropertyRow { Edition = edition, EngineEdition = 5, CpuCount = 2, PhysicalMemoryMb = 934000 };
        Assert.Null(row.LicenseWarning);
        Assert.Null(FinOpsInventoryFigures.LicenseWarning(edition, 5, 12, 2, null, null, null, 934000));
    }

    [Fact]
    public void AzureSqlDatabase_BlanksTheHostHardwareAndSaysWhy()
    {
        var row = new ServerPropertyRow { EngineEdition = 5, CpuCount = 2, PhysicalMemoryMb = 934000, SocketCount = 0, CoresPerSocket = 32 };
        Assert.Equal(2, row.CpuCount);
        Assert.Null(row.PhysicalMemoryMb);
        Assert.Null(row.SocketCount);
        Assert.Null(row.CoresPerSocket);
        Assert.Equal(ServerHardwareScope.InventoryHardwareNote, row.HardwareUnavailableReason);
        Assert.Null(FinOpsInventoryFigures.PhysicalMemoryMb(5, 934000));
        Assert.Null(FinOpsInventoryFigures.SocketCount(5, 0));
        Assert.Null(FinOpsInventoryFigures.CoresPerSocket(5, 32));
        Assert.Equal(row.HardwareUnavailableReason, FinOpsInventoryFigures.HardwareNote(5, null));
    }

    [Fact]
    public void OtherEditions_KeepTheStoredHardwareAndNoNote()
    {
        var row = new ServerPropertyRow { EngineEdition = 3, CpuCount = 8, PhysicalMemoryMb = 65536, SocketCount = 2, CoresPerSocket = 4 };
        Assert.Equal(65536L, row.PhysicalMemoryMb);
        Assert.Equal(2, row.SocketCount);
        Assert.Equal(4, row.CoresPerSocket);
        Assert.Null(row.HardwareUnavailableReason);
        row.HardwareUnavailableReason = "no permission";
        Assert.Equal("no permission", row.HardwareUnavailableReason);
        Assert.Equal(65536L, FinOpsInventoryFigures.PhysicalMemoryMb(3, 65536));
        Assert.Equal("no permission", FinOpsInventoryFigures.HardwareNote(5, "no permission"));
        Assert.Null(FinOpsInventoryFigures.HardwareNote(3, null));
    }
}
