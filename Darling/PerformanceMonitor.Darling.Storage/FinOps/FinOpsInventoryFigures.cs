/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>
/// The figures the Server Inventory derives from the collected server properties and metrics: the Standard-edition license warning, and the Azure SQL Database
/// hardware blanks and note. The health band is <see cref="FinOpsUtilizationFigures.HealthBand"/>.
/// </summary>
public static class FinOpsInventoryFigures
{
    /// <summary>
    /// The license-limit warning for Standard edition (CPU or memory over its limit), or null. Where the engine edition's hardware columns are the host's,
    /// the memory is blanked first, so no RAM warning comes from a host's memory.
    /// </summary>
    public static string? LicenseWarning(
        string? edition, int engineEdition, int? majorVersion, int cpuCount, int? socketCount, int? coresPerSocket,
        string? virtualMachineType, long storedPhysicalMemoryMb) =>
        StandardEditionLicenseWarning.For(edition, engineEdition, majorVersion, cpuCount, socketCount, coresPerSocket,
            virtualMachineType, PhysicalMemoryMb(engineEdition, storedPhysicalMemoryMb));

    /// <summary>The stored physical memory, or null when the engine edition's hardware columns are the host's.</summary>
    public static long? PhysicalMemoryMb(int engineEdition, long stored) =>
        ServerHardwareScope.HardwareIsTheHosts(engineEdition) ? null : stored;

    /// <summary>The stored socket count, or null when the engine edition's hardware columns are the host's.</summary>
    public static int? SocketCount(int engineEdition, int? stored) =>
        ServerHardwareScope.HardwareIsTheHosts(engineEdition) ? null : stored;

    /// <summary>The stored cores per socket, or null when the engine edition's hardware columns are the host's.</summary>
    public static int? CoresPerSocket(int engineEdition, int? stored) =>
        ServerHardwareScope.HardwareIsTheHosts(engineEdition) ? null : stored;

    /// <summary>The stored hardware note, else the host-scoped note when the hardware columns are the host's, else null.</summary>
    public static string? HardwareNote(int engineEdition, string? stored) =>
        stored ?? (ServerHardwareScope.HardwareIsTheHosts(engineEdition) ? ServerHardwareScope.InventoryHardwareNote : null);
}
