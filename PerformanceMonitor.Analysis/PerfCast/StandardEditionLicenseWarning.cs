/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Analysis.PerfCast;

/// <summary>The Server Inventory's Standard Edition license warning, for Darling and Lite (#12633).</summary>
public static class StandardEditionLicenseWarning
{
    /// <summary>
    /// The CPU or memory over the version's Standard Edition limit (<see cref="PlatformLimitReference"/>), or null. A physical host counts
    /// physical cores and a virtual machine counts logical CPUs. An unknown host type or topology gives no CPU warning, and an unknown
    /// version gives none at all.
    /// </summary>
    public static string? For(
        string? edition, int engineEdition, int? majorVersion, int cpuCount, int? socketCount, int? coresPerSocket,
        string? virtualMachineType, long? physicalMemoryMb)
    {
        if (edition is null || !edition.Contains("Standard", StringComparison.OrdinalIgnoreCase)) return null;

        var row = PlatformLimitReference.Find(
            PerfCastPlatform.SqlServer, majorVersion, edition, engineEdition > 0 ? engineEdition : null);
        if (row is null) return null;

        var warnings = new List<string>();
        var isVirtual = SqlLimitsEngine.IsVirtualMachine(virtualMachineType);
        if (isVirtual is bool virtualMachine && socketCount is > 0 && coresPerSocket is > 0 && row.MaxCores is int maxCores)
        {
            var cores = virtualMachine ? cpuCount : socketCount.Value * coresPerSocket.Value;
            if (cores > maxCores) warnings.Add($"CPU: {cores} cores (Standard limited to {maxCores})");
        }

        if (physicalMemoryMb is long ramMb && row.MaxMemoryMb is double maxMemoryMb && ramMb > maxMemoryMb)
        {
            warnings.Add($"RAM: {ramMb / 1024}GB (Standard limited to {(long)maxMemoryMb / 1024}GB)");
        }

        return warnings.Count > 0 ? string.Join("; ", warnings) : null;
    }

    /// <summary>The major version at the front of a product version ("16.0.4135.4 - CU18" is 16), or null.</summary>
    public static int? MajorVersionOf(string? productVersion) =>
        int.TryParse(productVersion?.Split('.')[0], out var major) && major > 0 ? major : null;
}
