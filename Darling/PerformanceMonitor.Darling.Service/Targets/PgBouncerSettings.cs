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

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>One PgBouncer address of a server entry (#12844).</summary>
public sealed record PgBouncerAddress(string Host, int Port);

/// <summary>The rules for a server entry's <c>pgBouncer</c> settings (#12844). Pure.</summary>
public static class PgBouncerSettings
{
    public const int DefaultPort = 6432;
    public const int MaxAddresses = 5;

    /// <summary>The setting's text as the store holds it: trimmed, blank as null.</summary>
    public static string? Normalize(string? text) => string.IsNullOrWhiteSpace(text) ? null : text.Trim();

    /// <summary>
    /// The comma-separated <c>host</c>, <c>host:port</c> or <c>[ipv6]:port</c> entries, or null when any entry has an empty
    /// host or a bad port. The count and duplicate rules are <see cref="Validate"/>'s.
    /// </summary>
    public static IReadOnlyList<PgBouncerAddress>? Parse(string? text)
    {
        var list = new List<PgBouncerAddress>();
        foreach (var item in (text ?? string.Empty).Split(',', StringSplitOptions.TrimEntries))
        {
            string host;
            string? port = null;
            if (item.StartsWith('['))
            {
                var close = item.IndexOf(']');
                if (close < 0)
                {
                    return null;
                }

                host = item[1..close];
                var rest = item[(close + 1)..];
                if (rest.Length > 0)
                {
                    if (rest[0] != ':')
                    {
                        return null;
                    }

                    port = rest[1..];
                }
            }
            else
            {
                var parts = item.Split(':');
                if (parts.Length > 2)
                {
                    return null;
                }

                host = parts[0];
                port = parts.Length == 2 ? parts[1] : null;
            }

            var number = DefaultPort;
            if (host.Length == 0 || host.Any(c => char.IsWhiteSpace(c) || c is '/' or '[' or ']')
                || (port is not null && (!int.TryParse(port, NumberStyles.None, CultureInfo.InvariantCulture, out number) || number is < 1 or > 65535)))
            {
                return null;
            }

            list.Add(new PgBouncerAddress(host, number));
        }

        return list;
    }

    /// <summary>Why the entry's PgBouncer settings are refused, or null when they are usable or not set.
    /// <paramref name="earlier"/> is the entries listed before this one: an address belongs to one entry.</summary>
    public static string? Validate(MonitoredServer server, IEnumerable<MonitoredServer> earlier)
    {
        var addresses = Normalize(server.PgBouncer);
        var user = Normalize(server.PgBouncerUsername);
        var password = Normalize(server.PgBouncerEncryptedPassword);
        var mode = Normalize(server.PgBouncerEncryptMode);
        if (addresses is null && user is null && password is null && mode is null)
        {
            return null;
        }

        if (addresses is null || user is null || password is null)
        {
            return "set pgBouncer, pgBouncerUsername and pgBouncerEncryptedPassword together.";
        }

        if (!server.IsPostgres)
        {
            return "pgBouncer is for PostgreSQL targets only.";
        }

        if (Parse(addresses) is not { } list)
        {
            return "pgBouncer takes host, host:port or [ipv6]:port entries, separated by commas, with a port from 1 to 65535.";
        }

        if (list.Count > MaxAddresses)
        {
            return $"pgBouncer takes at most {MaxAddresses} addresses.";
        }

        if (list.Select(Key).Distinct(StringComparer.OrdinalIgnoreCase).Count() != list.Count)
        {
            return "pgBouncer lists the same address twice.";
        }

        foreach (var other in earlier)
        {
            if (other is not null && Normalize(other.PgBouncer) is { } theirs
                && Parse(theirs) is { } taken && list.Select(Key).Intersect(taken.Select(Key), StringComparer.OrdinalIgnoreCase).Any())
            {
                return $"a pgBouncer address is already listed by server '{other.DisplayName}', and an address belongs to one server.";
            }
        }

        if (list.Any(a => RdsEndpoint.IsProxyHost(a.Host)))
        {
            return "pgBouncer cannot be an RDS Proxy endpoint.";
        }

        if (!DarlingSecretSource.IsReference(password))
        {
            return "pgBouncerEncryptedPassword takes an env:NAME or file:path reference only.";
        }

        if (mode is not null && mode.ToUpperInvariant() is not ("OPTIONAL" or "MANDATORY" or "STRICT"))
        {
            return "pgBouncerEncryptMode must be Optional, Mandatory or Strict, or left out.";
        }

        return null;
    }

    private static string Key(PgBouncerAddress address) => address.Host + "|" + address.Port.ToString(CultureInfo.InvariantCulture);
}
