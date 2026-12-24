/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// <c>collect.export_straggler_count</c>: the number of other sessions holding an open writing transaction started before the
/// window's cutoff, for the export's straggler guard.
/// <para>The export login is neither a member of <c>pg_read_all_stats</c> nor the store owner, so PostgreSQL shows it NULL in
/// <c>state</c>, <c>backend_xid</c> and <c>xact_start</c> for the collectors' sessions (they write as the owner) and its own
/// count is always 0. This function is SECURITY DEFINER, owned by the role that creates it at service start, so it sees them.
/// It returns one number: no pid, query text or user name leaves it.</para>
/// <para>Created at service start, not in a versioned migration. Like <see cref="StoreJobRunsFunction"/>, the hourly pass reruns
/// the <c>CREATE OR REPLACE</c>, which restores a dropped function and keeps existing grants.</para>
/// <para>EXECUTE is revoked from PUBLIC and Darling grants it to no role: no Darling reader calls it and Darling does not know
/// the export's login. The export's deployment grants it. The export probes for the function and the privilege, and counts from
/// <c>pg_stat_activity</c> itself when either is missing.</para>
/// <para>The search path is pinned to <c>pg_catalog, pg_temp</c>, every object is schema-qualified, and the function is STABLE.
/// The predicate mirrors the export's <c>StragglerGuard.Sql</c> and the exporter cannot reference this assembly, so change this
/// body and <c>StragglerGuard.Sql</c> together.</para>
/// </summary>
public static class ExportStragglerCountFunction
{
    public const string FunctionName = "export_straggler_count";

    /// <summary>The argument types, spelled once so the revoke, the probe and the tests cannot name different functions.</summary>
    public const string ArgumentTypes = "timestamp with time zone, text";

    public static string BuildFunctionSql(string collectSchema)
    {
        var collect = QuoteIdentifier(collectSchema);
        const string body = @"
/* darling-export:straggler_guard */
SELECT pg_catalog.count(*)
FROM pg_catalog.pg_stat_activity AS a
WHERE a.datname = pg_catalog.current_database()
AND   a.pid <> pg_catalog.pg_backend_pid()
AND   a.application_name IS DISTINCT FROM p_exclude_application_name
AND   a.backend_type = 'client backend'
AND   a.state <> 'idle'
AND   a.backend_xid IS NOT NULL
AND   a.xact_start < p_collection_to;
";
        var tag = DollarTag("fn", body);

        return $@"
CREATE OR REPLACE FUNCTION {collect}.{FunctionName}
(
    p_collection_to timestamp with time zone,
    p_exclude_application_name text
)
RETURNS bigint
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS {tag}{body}{tag};
REVOKE ALL ON FUNCTION {collect}.{FunctionName}({ArgumentTypes}) FROM PUBLIC;";
    }

    /// <summary>Creates or refreshes the function and revokes EXECUTE from PUBLIC. Returns true when it is in place.</summary>
    public static async Task<bool> CreateAsync(NpgsqlConnection connection, string collectSchema, ILogger? logger, CancellationToken cancellationToken)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        await using (var create = new NpgsqlCommand(BuildFunctionSql(collectSchema), connection) { CommandTimeout = 60 })
        {
            await create.ExecuteNonQueryAsync(cancellationToken);
        }

        logger?.LogDebug("Export straggler count: {Schema}.{Function} is in place.", collectSchema, FunctionName);
        return true;
    }

    private static string DollarTag(string stem, string body)
    {
        for (var n = 0; ; n++)
        {
            var tag = n == 0 ? $"${stem}$" : $"${stem}{n}$";
            if (!body.Contains(tag, StringComparison.Ordinal))
            {
                return tag;
            }
        }
    }

    private static string QuoteIdentifier(string identifier)
    {
        if (string.IsNullOrEmpty(identifier))
        {
            throw new ArgumentException("An identifier is required.", nameof(identifier));
        }

        return "\"" + identifier.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";
    }
}
