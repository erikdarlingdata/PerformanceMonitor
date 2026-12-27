/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common;

/// <summary>The cores a SQL Server license is counted on, and the noun the advice prints beside the number (#13509).</summary>
public readonly record struct LicensedCores(int Count, string Noun)
{
    /// <summary>
    /// A physical machine is licensed by physical core (sockets times cores per socket), a virtual machine by the processors it is given.
    /// When the host type or the topology is unknown the logical count is used, and the noun says so.
    /// </summary>
    public static LicensedCores For(int cpuCount, int? socketCount, int? coresPerSocket, string? virtualMachineType)
    {
        if (string.IsNullOrWhiteSpace(virtualMachineType))
            return new(cpuCount, "logical processors");
        if (!string.Equals(virtualMachineType.Trim(), "NONE", StringComparison.OrdinalIgnoreCase))
            return new(cpuCount, "virtual cores");

        var physical = (socketCount ?? 0) * (coresPerSocket ?? 0);
        return cpuCount > 0 && physical > 0 ? new(physical, "physical cores") : new(cpuCount, "logical processors");
    }
}
