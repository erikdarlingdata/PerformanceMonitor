/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;

namespace PerformanceMonitor.Analysis.PerfCast;

/// <summary>
/// Whether an Enterprise server fits in Standard Edition of its version (#13736), for the edition advice of Darling and Lite. The limits
/// are the rows of <see cref="PlatformLimitReference"/>.
/// </summary>
/// <param name="OverLimit">The limits the server is over, as sentences, or null when it is over none that could be compared.</param>
/// <param name="Note">What was compared and is within the limit, and what was not compared. Starts with a space.</param>
public sealed record StandardEditionFit(string? OverLimit, string Note)
{
    /// <summary>
    /// Compares the buffer pool, or max server memory when that is lower, and the cores. A physical host counts physical cores and a virtual
    /// machine counts logical CPUs, as <see cref="StandardEditionLicenseWarning"/> does. A missing figure is named, never taken as a fit.
    /// </summary>
    /// <param name="bufferPoolMb">The largest size of the last 7 days, because the buffer pool is small for days after a restart.</param>
    public static StandardEditionFit For(
        int? majorVersion, int cpuCount, int? socketCount, int? coresPerSocket, string? virtualMachineType,
        double? bufferPoolMb, double? maxServerMemoryMb)
    {
        var row = PlatformLimitReference.Find(PerfCastPlatform.SqlServer, majorVersion, "Standard");
        if (row is null)
        {
            return new(null, " Memory and cores were not compared with the limits of Standard Edition, because its limits for this version are not known here.");
        }

        var product = row.ProductName + " Edition";
        var over = new List<string>();
        var within = new List<string>();
        var missing = new List<string>();

        if (row.MaxMemoryMb is double limitMb)
        {
            var maxMb = maxServerMemoryMb is > 0 ? maxServerMemoryMb : null;
            var byMax = maxMb is double m && (bufferPoolMb is double pool ? m < pool : m <= limitMb);
            if ((byMax ? maxMb : bufferPoolMb) is double value)
            {
                value = Math.Round(value);
                var says = byMax ? Text($"max server memory is set to {value:N0} MB") : Text($"the buffer pool held up to {value:N0} MB in the collected samples (up to 7 days)");
                if (value > limitMb)
                    over.Add(Text($"{Capital(says)}, and {product} uses at most {limitMb:N0} MB ({limitMb / 1024:N0} GB) for the buffer pool."));
                else
                    within.Add(says);
            }
            else
            {
                missing.Add("memory");
            }
        }

        if (row.MaxCores is int maxCores)
        {
            var isVirtual = SqlLimitsEngine.IsVirtualMachine(virtualMachineType);
            var cores = isVirtual switch
            {
                true => cpuCount,
                false => (socketCount ?? 0) * (coresPerSocket ?? 0),
                null => 0,
            };
            if (cores > 0)
            {
                var says = Text($"the server has {cores:N0} {(isVirtual == true ? "virtual" : "physical")} cores");
                var tooManySockets = row.MaxSockets is int maxSockets && socketCount > maxSockets;
                if (cores > maxCores)
                    over.Add(Text($"{Capital(says)}, and {product} uses at most {maxCores}."));
                if (tooManySockets)
                    over.Add(Text($"The server has {socketCount} sockets, and {product} uses at most {row.MaxSockets}."));
                if (cores <= maxCores && !tooManySockets)
                    within.Add(says);
            }
            else
            {
                missing.Add("cores");
            }
        }

        var note = within.Count > 0 ? $" {Capital(string.Join(" and ", within))}, within the limits of {product}." : "";
        if (missing.Count > 0)
        {
            note += $" {Capital(string.Join(" and ", missing))} {(missing is ["memory"] ? "was" : "were")} not compared with the limits of Standard Edition, because the figures were not collected.";
        }

        return new(over.Count > 0 ? string.Join(" ", over) : null, note);
    }

    /// <summary>The finding for a server over a limit. It has no saving and is not urgent.</summary>
    public const string OverLimitFinding = "Enterprise Edition: this server is over the limits of Standard Edition";

    /// <summary>The detail of <see cref="OverLimitFinding"/>. Read only when <see cref="OverLimit"/> is set.</summary>
    public string OverLimitDetail =>
        OverLimit + " Standard Edition leaves the rest unused, so no saving is estimated. Consider a downgrade only if the workload needs no more than that.";

    private static string Text(FormattableString text) => text.ToString(CultureInfo.InvariantCulture);

    private static string Capital(string text) => char.ToUpperInvariant(text[0]) + text[1..];
}
