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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Service.Targets;

namespace PerformanceMonitor.Darling.Service;

public static partial class DarlingCliCommands
{
    /// <summary>The <c>--test-connection</c> lines for one entry's PgBouncer addresses (#12844), tried at the same time and listed in
    /// order. This process signs in. A warning never changes the exit code.</summary>
    internal static async Task<IReadOnlyList<string>> CheckPgBouncerAsync(MonitoredServer server, CancellationToken cancellationToken)
    {
        IReadOnlyList<PgBouncerConsoleOptions> addresses;
        try
        {
            addresses = PgBouncerSignIn.ConsoleOptions(server);
        }
        catch (InvalidOperationException ex)
        {
            return new[] { $"  [WARN] {server.DisplayName}: PgBouncer is not checked: {ex.Message}" };
        }

        return await Task.WhenAll(addresses.Select(async options =>
        {
            var reading = await PgBouncerConsole.ReadAsync(options, new[] { PgBouncerCommand.Version }, cancellationToken);
            return FormatPgBouncerLine(server.DisplayName, options, reading.Status, reading.Version, reading.Message);
        }));
    }

    /// <summary>One address's line. PURE, and never holds the password.</summary>
    internal static string FormatPgBouncerLine(
        string serverName, PgBouncerConsoleOptions options, PgBouncerStatus status, string? version, string message)
    {
        var host = options.Host.Contains(':', StringComparison.Ordinal) ? $"[{options.Host}]" : options.Host;
        var at = $"{serverName}: PgBouncer {host}:{options.Port.ToString(CultureInfo.InvariantCulture)}";
        return status switch
        {
            PgBouncerStatus.Ok => $"         {at} connected, version {version?.Replace("PgBouncer ", "", StringComparison.Ordinal)}.",
            PgBouncerStatus.RefusedLogin =>
                $"  [WARN] {at} refused the login. Add {options.Username} to stats_users in pgbouncer.ini, and check the password. {message}",
            PgBouncerStatus.NoConsole => $"  [WARN] {at} is not a PgBouncer console. {message}",
            _ => $"  [WARN] {at} could not be reached or read. {message}",
        };
    }
}
