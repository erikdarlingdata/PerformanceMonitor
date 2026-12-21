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
/// Deterministic int server-id derivation used by the analysis pipeline.
///
/// <para>
/// <c>string.GetHashCode()</c> is randomized per process on .NET Core, so persisted rows in
/// <c>config.analysis_findings</c> / <c>config.analysis_muted</c> (Dashboard) and their DuckDB equivalents (Lite)
/// would not match the next launch. This shared FNV-1a hash keeps them stable. Both apps MUST use this one
/// implementation so they derive the same id for the same server name.
/// </para>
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
    /// The canonical storage name a monitored server is identified by (hashed via
    /// <see cref="GetDeterministicHashCode"/> to derive server_id). Appends the database name for Azure SQL Database
    /// connections so different databases on one logical server get distinct server_ids, and ":RO" for ReadOnlyIntent
    /// connections. Every SKU MUST build storage names through this one implementation.
    ///
    /// <para><b>#2218: engine and port are OPTIONAL.</b> A SQL Server and a PostgreSQL instance on one host, or two
    /// instances distinguished only by port, would collide into one server_id. Both discriminate only when present.</para>
    ///
    /// <para>Lite derives server_id FRESH at runtime from this function with no stored id to fall back on
    /// (<c>RemoteCollectorService.GetServerNameForStorage</c>), so any change to what this returns for an EXISTING
    /// server re-keys it and orphans its history silently. Appending nothing at the defaults keeps Lite's
    /// three-argument call unchanged. The same covers Darling's SQL Server targets, which pass no port.</para>
    ///
    /// <para>Darling's registered PostgreSQL and explicit-port servers do not re-key either: their id comes from the
    /// store (<c>StoredServerId</c>) and is only DERIVED for an entry with no row yet (#2158).</para>
    ///
    /// <para>Engine is folded to a short token so <c>"PostgreSQL"</c>, <c>"postgres"</c> and <c>"Postgres"</c> give ONE
    /// identity. SQL Server appends nothing, since that would re-key every server in both SKUs.</para>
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
    /// What kind of registration a server is (#4734): <c>plain</c>, <c>read-only</c>, <c>per-database</c>, or
    /// <c>per-database, read-only</c>. A machine can be registered several of these ways at once under one machine
    /// name, so a write that resolves a name to one of them says which it picked.
    ///
    /// <para>Read from the two facts <see cref="BuildStorageName"/> suffixes the name for (a blank database counts as
    /// none), never parsed back out of the storage name, where a database called <c>RO</c> would read as the suffix.</para>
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
    /// The identity token for an engine, or null when it contributes nothing: SQL Server and an unspecified engine
    /// (#2218).
    ///
    /// <para>Null for SQL Server is load-bearing, since a token would re-key every existing server in both SKUs.
    /// Unrecognized values also return null rather than being interpolated raw, so a typo cannot mint a new identity
    /// for an existing server. The engine gate elsewhere rejects an unknown engine loudly.</para>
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
