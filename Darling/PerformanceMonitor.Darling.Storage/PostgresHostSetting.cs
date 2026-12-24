/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The rule for a PostgreSQL entry's host (#12824). Npgsql reads a comma as a list of hosts and connects to the first one that
/// answers, so one stored server could hold rows from two, and <c>host,5432</c> names a host nobody has. SQL Server hosts keep
/// <c>host,port</c> and are never passed here.
/// </summary>
public static class PostgresHostSetting
{
    /// <summary>The refusal for a host with a comma when what follows it is a number.</summary>
    public const string PortMessage = "A PostgreSQL host cannot hold a comma. Put the port in the port field, not after the host.";

    /// <summary>The refusal for every other comma.</summary>
    public const string OneServerMessage = "A PostgreSQL host cannot hold a comma. Use one entry per server.";

    /// <summary>Why <paramref name="host"/> may not be a PostgreSQL entry's host, or null when it may be.</summary>
    public static string? Refusal(string? host)
    {
        var comma = host?.IndexOf(',', StringComparison.Ordinal) ?? -1;
        if (comma < 0)
        {
            return null;
        }

        var after = host![(comma + 1)..].Trim();
        return comma > 0 && int.TryParse(after, NumberStyles.None, CultureInfo.InvariantCulture, out _) ? PortMessage : OneServerMessage;
    }
}
