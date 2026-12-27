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
    /// When the host type or the topology is unknown the logical count is used, and the noun says so. The smallest license is
    /// <see cref="MinimumCores"/> cores, for each virtual machine and for each socket of a physical one.
    /// </summary>
    public static LicensedCores For(int cpuCount, int? socketCount, int? coresPerSocket, string? virtualMachineType)
    {
        if (string.IsNullOrWhiteSpace(virtualMachineType))
            return new(cpuCount, "logical processors");
        if (!string.Equals(virtualMachineType.Trim(), "NONE", StringComparison.OrdinalIgnoreCase))
            return AtLeast(cpuCount, cpuCount > 0 ? MinimumCores : 0, "virtual cores") with
            {
                Note = " A physical host with the Hyper-V role also reports as virtual: count its physical cores instead."
            };

        var physical = (socketCount ?? 0) * (coresPerSocket ?? 0);
        return cpuCount > 0 && physical > 0
            ? AtLeast(physical, (socketCount ?? 0) * MinimumCores, "physical cores")
            : new(cpuCount, "logical processors");
    }

    /// <summary>The fewest core licenses SQL Server is sold in, for one virtual machine or one physical socket.</summary>
    private const int MinimumCores = 4;

    /// <summary>A sentence for the end of the advice's detail text, with a leading space. Null when there is nothing to add.</summary>
    public string? Note { get; init; }

    private static LicensedCores AtLeast(int cores, int minimum, string noun) =>
        cores < minimum ? new(minimum, "core licenses, the minimum for this server") : new(cores, noun);
}
