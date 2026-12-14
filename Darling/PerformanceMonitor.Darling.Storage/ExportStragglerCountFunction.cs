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
/// <c>collect.export_straggler_count</c>: the count the export's straggler guard needs before it reads a window, the number of other sessions
/// that still hold an open writing transaction which started before the window's cutoff.
///
/// <para><b>Why a function.</b> The export reads as a login that is not a member of <c>pg_read_all_stats</c> and not the store owner. For
/// another role's session PostgreSQL shows that login NULL in <c>state</c>, <c>backend_xid</c> and <c>xact_start</c>, so a count it runs
/// itself is always 0 and the guard never waits. The collectors write as the store owner. This function runs as the store owner
/// (SECURITY DEFINER, owned by the role that creates it at service start), so <c>pg_stat_activity</c> shows it the collectors' sessions in
/// full. If the owner is also a member of <c>pg_read_all_stats</c> or a superuser it sees every session, but nothing here depends on that.
/// It returns one number: no pid, no query text and no user name leaves it.</para>
///
/// <para><b>Created at service start, not in a versioned migration.</b> Like <see cref="StoreJobRunsFunction"/>, the hourly pass runs the
/// same <c>CREATE OR REPLACE</c>, so a dropped function comes back within the hour. <c>CREATE OR REPLACE</c> keeps the grants a function
/// already has.</para>
///
/// <para><b>Grant.</b> EXECUTE is revoked from PUBLIC and Darling grants it to no role: no Darling reader calls it, and Darling does not
/// know the export's login. The export's deployment grants EXECUTE to its login. The export probes for the function and its EXECUTE
/// privilege, and counts from <c>pg_stat_activity</c> itself when either is missing.</para>
///
/// <para><b>Hygiene.</b> The search path is pinned to <c>pg_catalog, pg_temp</c>, every object is schema-qualified, and the function is
/// STABLE. The predicate is the export's own <c>StragglerGuard.Sql</c>: the same database, not the caller's own backend, a client backend,
/// not idle, a transaction ID assigned, started before <c>p_collection_to</c>, and an application name other than
/// <c>p_exclude_application_name</c>. <c>pg_backend_pid()</c> inside the function is the caller's backend. The exporter cannot reference
/// this assembly, so the predicate is kept twice: change this body and <c>StragglerGuard.Sql</c> together.</para>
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
