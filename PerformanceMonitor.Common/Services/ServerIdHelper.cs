/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common;

/// <summary>
/// Deterministic int server-id derivation. <c>string.GetHashCode()</c> is randomized per process, so persisted rows
/// would not match the next launch. Both apps MUST use this one FNV-1a implementation.
/// </summary>
public static class ServerIdHelper
{
    /// <summary>
    /// Process-independent FNV-1a hash of a string.
    /// </summary>
    public static int GetDeterministicHashCode(string value)
    {
        unchecked
        {
            var hash = (int)2166136261;
            foreach (var c in value)
            {
                hash = (hash ^ c) * 16777619;
            }
            return hash;
        }
    }

    /// <summary>The suffix <see cref="BuildStorageName"/> gives a ReadOnlyIntent registration's storage name.</summary>
    public const string ReadOnlySuffix = ":RO";

    /// <summary>
    /// The canonical storage name of a monitored server, hashed to its server_id. Azure SQL Database adds the
    /// database name
    /// and ReadOnlyIntent adds ":RO". Every SKU MUST build names through this.
    /// <para>#2218: engine and port are optional and discriminate only when present. Lite derives server_id fresh at
    /// runtime, so changing what this returns for an EXISTING server re-keys it and orphans its history silently.
    /// Darling's registered servers take their id from the store (#2158). Engine is folded to a short token, and SQL
    /// Server
    /// appends nothing.</para>
    /// </summary>
    public static string BuildStorageName(
        string serverName,
        string? databaseName,
        bool readOnlyIntent,
        string? engine = null,
        int port = 0)
    {
        var name = string.IsNullOrWhiteSpace(databaseName)
            ? serverName
            : serverName + ":" + databaseName;

        /* Engine BEFORE port and both before :RO, so the suffix order is fixed regardless of which
           discriminators a caller supplies — two callers passing the same facts in a different order must
           not produce two identities. */
        var engineToken = EngineToken(engine);
        if (engineToken is not null)
        {
            name += ":" + engineToken;
        }

        if (port > 0)
        {
            name += ":" + port.ToString(System.Globalization.CultureInfo.InvariantCulture);
        }

        return readOnlyIntent ? name + ReadOnlySuffix : name;
    }

    /// <summary>
    /// The registration kind of a server (#4734): <c>plain</c>, <c>read-only</c>, <c>per-database</c> or
    /// <c>per-database, read-only</c>. A machine can be registered several ways, so a write names which it picked. Never
    /// parsed from the storage name, where a database called <c>RO</c> would read as the suffix.
    /// </summary>
    public static string DescribeKind(string? databaseName, bool readOnlyIntent)
    {
        var perDatabase = !string.IsNullOrWhiteSpace(databaseName);
        if (perDatabase)
        {
            return readOnlyIntent ? "per-database, read-only" : "per-database";
        }

        return readOnlyIntent ? "read-only" : "plain";
    }

    /// <summary>
    /// The identity token for an engine. Null for SQL Server and unspecified (#2218), since a token would re-key every
    /// existing server. Unrecognized values are null too, so a typo cannot mint a new identity.
    /// </summary>
    private static string? EngineToken(string? engine)
    {
        if (string.IsNullOrWhiteSpace(engine))
        {
            return null;
        }

        var trimmed = engine.Trim();
        if (trimmed.StartsWith("postgres", StringComparison.OrdinalIgnoreCase)
            || trimmed.Equals("pg", StringComparison.OrdinalIgnoreCase))
        {
            return "pg";
        }

        return null;
    }
}
