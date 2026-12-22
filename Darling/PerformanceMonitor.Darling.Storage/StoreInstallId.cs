/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The install id's row in the store (#4961), which tells this install's Extended Events sessions from another's.
/// <see cref="InstallId"/> owns the format. Only <see cref="EnsureAsync"/> (service start, after migrations) makes one.
/// <see cref="TryReadAsync(NpgsqlConnection, CancellationToken)"/> writes nothing.
/// <para><b>Binding:</b> database OID, table OID, cluster <c>system_identifier</c>, major version. OIDs survive
/// <c>pg_upgrade</c> but not dump/restore. A changed cluster id with both OIDs unchanged keeps the id only if the major
/// rose (<see cref="IsSameStore"/>). A foreign or invalid binding gets a new id and one Warning, and the old id's sessions
/// are left alone because that install may still run. Host names are not bound.</para>
/// <para>A server that revokes <c>pg_control_system()</c> must still start: a NULL cluster id is stored, never counts as
/// changed, and the OIDs decide (<see cref="RebindSql"/>).</para>
/// <para>Safe for concurrent starts: <c>ON CONFLICT DO NOTHING</c> then read back, and UPDATEs guarded by the value read.</para>
/// </summary>
public static class StoreInstallId
{
    /// <summary>The store this connection is on: the cluster's <c>system_identifier</c>, the database's OID, the OID of the
    /// install id table and the server's major version (<c>server_version_num / 10000</c>). A server that revokes
    /// <c>pg_control_system()</c> refuses with SQLSTATE 42501, which <see cref="EnsureAsync"/> answers with <see cref="DatabaseOidSql"/>.
    /// Only sent once <see cref="ClusterIdPrivilegeSql"/> says this login may make the call (#6888).</summary>
    public const string BindingSql = @"
SELECT s.system_identifier, d.oid::bigint, 'config.config_install_id'::regclass::oid::bigint,
       current_setting('server_version_num')::int / 10000
FROM pg_catalog.pg_control_system() AS s
CROSS JOIN pg_database AS d
WHERE d.datname = current_database()";

    /// <summary>#6888: asked first, in its own statement, whether this login may call <c>pg_control_system()</c>. PostgreSQL checks the
    /// privilege when the statement starts, so a refused <see cref="BindingSql"/> raises 42501 and the server logs
    /// <c>permission denied for function pg_control_system</c>, which Darling reads when the store's server is also monitored.
    /// <c>has_function_privilege</c> is callable by any login and <c>to_regprocedure</c> makes a missing function read as NULL, so the answer
    /// is false either way. (<c>DarlingServerConnector.PostgresIdentityPrivilegeQueryText</c> asks the same of a monitored target, kept apart
    /// because they live in different projects.)</summary>
    public const string ClusterIdPrivilegeSql =
        "SELECT COALESCE(pg_catalog.has_function_privilege(current_user, "
        + "pg_catalog.to_regprocedure('pg_catalog.pg_control_system()'), 'EXECUTE'), false)";

    /// <summary>The two OIDs and the major version, for a store whose server refuses this login the cluster id. Every
    /// login can read them, so a refusal of this statement is not answered with a fallback.</summary>
    public const string DatabaseOidSql = @"
SELECT d.oid::bigint, 'config.config_install_id'::regclass::oid::bigint, current_setting('server_version_num')::int / 10000
FROM pg_database AS d
WHERE d.datname = current_database()";

    /// <summary>The row, if there is one. The only statement a reader runs, so it names no column a store older than
    /// the migration that adds <c>table_oid</c> lacks: the CLI can read a store the upgraded service has not migrated
    /// yet.</summary>
    public const string ReadSql = @"
SELECT install_id, system_identifier, database_oid
FROM config.config_install_id
WHERE id = 1";

    /// <summary>The row with its table OID and major version, for <see cref="EnsureAsync"/> alone: it runs after the
    /// migrations, so the columns are there.</summary>
    public const string ReadWithTableOidSql = @"
SELECT install_id, system_identifier, database_oid, table_oid, server_major
FROM config.config_install_id
WHERE id = 1";

    /// <summary>Makes the row if no start has yet; a start that loses the race changes nothing.</summary>
    public const string InsertSql = @"
INSERT INTO config.config_install_id (id, install_id, system_identifier, database_oid, table_oid, server_major)
VALUES (1, $1, $2, $3, $4, $5)
ON CONFLICT (id) DO NOTHING";

    /// <summary>Replaces the id and its binding, but only while the row still holds the id this start read, so of
    /// several starts that saw the same row exactly one replaces it.</summary>
    public const string ReplaceSql = @"
UPDATE config.config_install_id
SET install_id = $1, system_identifier = $2, database_oid = $3, table_oid = $4, server_major = $5, created_at = (now() AT TIME ZONE 'UTC')
WHERE id = 1 AND install_id = $6";

    /// <summary>Fills missing or changed binding values and keeps the id. If this start can't read the cluster id and the row
    /// has one, the major stays with it: a new major beside an old cluster id would make a later start read it as a copy and
    /// issue a new id. Guarded by the id read and a still-stale value (major counts only where written, as in
    /// <c>NeedsRebind</c>), so exactly one start writes and logs.</summary>
    public const string RebindSql = @"
UPDATE config.config_install_id
SET table_oid = COALESCE(table_oid, $1),
    system_identifier = COALESCE($2::bigint, system_identifier),
    server_major = CASE WHEN $2::bigint IS NULL AND system_identifier IS NOT NULL THEN server_major ELSE $3 END
WHERE id = 1 AND install_id = $4
  AND (table_oid IS NULL
       OR (($2::bigint IS NOT NULL OR system_identifier IS NULL) AND server_major IS DISTINCT FROM $3)
       OR ($2::bigint IS NOT NULL AND system_identifier IS DISTINCT FROM $2::bigint))";

    /// <summary>The deadline on every statement here, in seconds. Each touches one row of a table that holds one row, so
    /// a statement that takes longer than this is waiting on something (a peer holding the row, a store that has
    /// stopped answering), and the start's own retry is the better place to wait than the statement.</summary>
    public const int CommandTimeoutSeconds = 30;

    /// <summary>How many times a start re-reads before it gives up: each pass either finds a usable row or watches
    /// another start make one, so more than a couple means the row is being changed under it without end.</summary>
    private const int MaxAttempts = 5;

    /// <summary>What this connection's store is. The cluster id is null when the server refused it (see
    /// <see cref="DatabaseOidSql"/>); the two OIDs and the major version are always known.</summary>
    private readonly record struct Binding(long? SystemIdentifier, long DatabaseOid, long TableOid, int ServerMajor);

    /// <summary>What the row holds. The cluster id is null when the start that made the row could not read it; the table
    /// OID and the major version are null on a row made before they were kept, and on a row a reader read (it does not
    /// select them).</summary>
    private readonly record struct Row(string InstallId, long? SystemIdentifier, long DatabaseOid, long? TableOid, int? ServerMajor);

    /// <summary>
    /// The service's: returns this store's install id, making the row when it is absent and replacing the id when it
    /// does not belong to this store. Call it once at start, after the migrations and before any worker.
    /// </summary>
    public static async Task<string> EnsureAsync(NpgsqlConnection connection, ILogger logger, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(logger);

        var binding = await ReadBindingAsync(connection, logger, cancellationToken);

        for (var attempt = 0; attempt < MaxAttempts; attempt++)
        {
            await InsertIfAbsentAsync(connection, InstallId.NewId(), binding, cancellationToken);

            var row = await ReadRowAsync(connection, ReadWithTableOidSql, cancellationToken);
            if (row is not { } stored)
            {
                continue;   // the row went between the insert and the read: make it again
            }

            var validId = InstallId.IsValid(stored.InstallId);
            var sameStore = IsSameStore(
                stored.SystemIdentifier, stored.DatabaseOid, stored.TableOid, stored.ServerMajor,
                binding.SystemIdentifier, binding.DatabaseOid, binding.TableOid, binding.ServerMajor);
            if (validId && sameStore)
            {
                if (!NeedsRebind(stored, binding))
                {
                    return stored.InstallId;
                }

                if (await RebindAsync(connection, stored.InstallId, binding, cancellationToken))
                {
                    if (stored.SystemIdentifier is { } storedCluster && binding.SystemIdentifier is { } currentCluster && storedCluster != currentCluster)
                    {
                        logger.LogInformation(
                            "The cluster's identifier changed from {StoredClusterId} to {CurrentClusterId} since the install id " +
                            "'{InstallId}' was made, and the server's major version rose from {StoredMajor} to {CurrentMajor}. The store " +
                            "is the same one (its database and the install id table keep their OIDs through a major upgrade), so the id " +
                            "stays and the row now carries the new cluster id and major version.",
                            storedCluster, currentCluster, stored.InstallId, stored.ServerMajor, binding.ServerMajor);
                    }

                    return stored.InstallId;
                }

                continue;   // another start changed the row between this read and the update: read it again
            }

            var replacement = InstallId.NewId();
            if (await ReplaceAsync(connection, stored.InstallId, replacement, binding, cancellationToken))
            {
                logger.LogWarning(
                    "The install id stored for this store, '{OldInstallId}', cannot be kept: {Reason}. This install made a new id, " +
                    "'{NewInstallId}'. Extended Events sessions named for the old id are left alone, because the install that made " +
                    "them may still be running.",
                    stored.InstallId, DescribeWhy(validId, sameStore, stored, binding), replacement);
            }

            /* Read again either way: the row now holds ours when this start won the replacement and the winner's when
               another start did, and either is what every start on this store must agree on. */
        }

        throw new InvalidOperationException(
            "The install id row could not be settled: it kept changing while this start was reading it.");
    }

    /// <summary>
    /// For the CLI and the Viewer: the stored id when the row holds a valid id, otherwise null (no row, no table on a store older than the
    /// migration that makes it, or a value that is not an id). It never inserts, updates or repairs, and it does not read the store's
    /// binding, so a refused cluster id, a row stored without one, or a store below the <c>table_oid</c> migration changes nothing
    /// for it: <see cref="ReadSql"/> names no column that store lacks.
    /// </summary>
    public static async Task<string?> TryReadAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        try
        {
            var row = await ReadRowAsync(connection, ReadSql, cancellationToken);
            return row is { } found && InstallId.IsValid(found.InstallId) ? found.InstallId : null;
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            return null;
        }
    }

    /// <summary><see cref="TryReadAsync(NpgsqlConnection, CancellationToken)"/> on a connection of the data source's.</summary>
    public static async Task<string?> TryReadAsync(NpgsqlDataSource dataSource, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);

        await using var connection = await dataSource.OpenConnectionAsync(StoreSessionNames.InstallId, cancellationToken);
        return await TryReadAsync(connection, cancellationToken);
    }

    /// <summary>
    /// Whether a stored row belongs to this store. The database OID must match, and the table OID once stored. A changed
    /// cluster id is the same store only when the major rose (a row with table OID but no major must match the cluster id).
    /// A row without a table OID is compared by cluster id when both have one.
    /// <para><c>pg_upgrade</c> preserves database and relation OIDs but not <c>system_identifier</c>. A row copied into a
    /// fresh install of the same version can match both OIDs, but not the cluster id.</para>
    /// </summary>
    public static bool IsSameStore(
        long? storedClusterId, long storedDatabaseOid, long? storedTableOid, int? storedMajor,
        long? currentClusterId, long currentDatabaseOid, long currentTableOid, int currentMajor)
    {
        if (storedDatabaseOid != currentDatabaseOid)
        {
            return false;
        }

        var clusterChanged = storedClusterId is { } storedCluster
            && currentClusterId is { } currentCluster
            && storedCluster != currentCluster;

        if (storedTableOid is not { } storedTable)
        {
            return !clusterChanged;
        }

        if (storedTable != currentTableOid)
        {
            return false;
        }

        return !clusterChanged || (storedMajor is { } major && currentMajor > major);
    }

    /// <summary>Whether a row that is this store's still has a binding value to write, term for term what <see cref="RebindSql"/> would
    /// write: its table OID when it has none, its major version when it has none or another (unless this start can't read the cluster id
    /// and the row has one), or the cluster id when the current one is known and the row's differs or is missing. A true here that the
    /// statement does not match would leave the start reading the same row until it gave up.</summary>
    private static bool NeedsRebind(Row stored, Binding binding)
    {
        var majorIsWritten = binding.SystemIdentifier is not null || stored.SystemIdentifier is null;
        return stored.TableOid is null
            || (majorIsWritten && stored.ServerMajor != binding.ServerMajor)
            || (binding.SystemIdentifier is { } current && stored.SystemIdentifier != current);
    }

    private static string DescribeWhy(bool validId, bool sameStore, Row stored, Binding binding)
    {
        var notAnId = "it is not eight lowercase hex digits";
        if (validId)
        {
            return "it was made for a different store (" + DescribeDifference(stored, binding) + ")";
        }

        return sameStore
            ? notAnId
            : notAnId + " and it was made for a different store (" + DescribeDifference(stored, binding) + ")";
    }

    /// <summary>Which binding differed, as the Warning names it: each OID that changed, with the value in this store and
    /// the value in the row. The cluster id is named for a row that has no table OID yet, and for a row whose OIDs both
    /// match (the cases in which it decides), with the two major versions, or the lack of a stored one, because the major
    /// is what separates an upgrade from a copy.</summary>
    private static string DescribeDifference(Row stored, Binding binding)
    {
        var differences = new List<string>();
        if (stored.DatabaseOid != binding.DatabaseOid)
        {
            differences.Add($"the database OID is {binding.DatabaseOid} here and {stored.DatabaseOid} in the row");
        }

        if (stored.TableOid is { } storedTable && storedTable != binding.TableOid)
        {
            differences.Add($"the install id table's OID is {binding.TableOid} here and {storedTable} in the row");
        }

        if (stored.SystemIdentifier is { } storedCluster && binding.SystemIdentifier is { } currentCluster && storedCluster != currentCluster
            && (stored.TableOid is null || (differences.Count == 0 && stored.TableOid == binding.TableOid)))
        {
            var cluster = $"the cluster id is {currentCluster} here and {storedCluster} in the row";
            differences.Add(stored.TableOid is null
                ? cluster
                : stored.ServerMajor is { } storedMajor
                    ? $"{cluster}, and the server's major version is {binding.ServerMajor} here and {storedMajor} in the row, which is not an upgrade"
                    : $"{cluster}, and the row has no major version to show an upgrade");
        }

        return string.Join("; ", differences);
    }

    /// <summary>Reads the cluster and the database. A server that refuses this login the cluster id (SQLSTATE 42501,
    /// insufficient_privilege, and only that) is answered with the database's OID alone, and one Information line says
    /// so; any other failure is not a refusal and still fails the start, which the worker's start-up retry then takes
    /// over. The OID read sits outside the catch, so a failure of its own is never taken for a refusal.</summary>
    private static async Task<Binding> ReadBindingAsync(NpgsqlConnection connection, ILogger logger, CancellationToken cancellationToken)
    {
        if (await TryReadClusterAndDatabaseAsync(connection, cancellationToken) is { } binding)
        {
            return binding;
        }

        await using var command = new NpgsqlCommand(DatabaseOidSql, connection) { CommandTimeout = CommandTimeoutSeconds };
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            throw new InvalidOperationException("The store's database could not be identified.");
        }

        logger.LogInformation(
            "The install id is bound to the store's database alone, because the cluster's identifier can't be read with this login.");
        return new Binding(null, reader.GetInt64(0), reader.GetInt64(1), reader.GetInt32(2));
    }

    /// <summary>The cluster and the database in one statement, or null when the server refuses this login the cluster id.
    /// A refusal is found out by asking first (#6888), so the usual refused login never makes the server raise and log it.</summary>
    private static async Task<Binding?> TryReadClusterAndDatabaseAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using (var privilege = new NpgsqlCommand(ClusterIdPrivilegeSql, connection) { CommandTimeout = CommandTimeoutSeconds })
        {
            if (await privilege.ExecuteScalarAsync(cancellationToken) is not true)
            {
                return null;
            }
        }

        try
        {
            await using var command = new NpgsqlCommand(BindingSql, connection) { CommandTimeout = CommandTimeoutSeconds };
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                throw new InvalidOperationException("The store's cluster and database could not be identified.");
            }

            return new Binding(reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2), reader.GetInt32(3));
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.InsufficientPrivilege)
        {
            return null;
        }
    }

    private static async Task<Row?> ReadRowAsync(NpgsqlConnection connection, string sql, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = CommandTimeoutSeconds };
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var tableOid = reader.FieldCount > 3 && !reader.IsDBNull(3) ? reader.GetInt64(3) : (long?)null;
        var serverMajor = reader.FieldCount > 4 && !reader.IsDBNull(4) ? reader.GetInt32(4) : (int?)null;
        return new Row(reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetInt64(1), reader.GetInt64(2), tableOid, serverMajor);
    }

    /// <summary>The cluster id as a statement parameter: typed, so a NULL (a refused read) reaches the server as a
    /// bigint NULL rather than a value whose type it has to guess.</summary>
    private static NpgsqlParameter ClusterIdParameter(Binding binding)
    {
        return new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = (object?)binding.SystemIdentifier ?? DBNull.Value };
    }

    private static async Task InsertIfAbsentAsync(NpgsqlConnection connection, string installId, Binding binding, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(InsertSql, connection) { CommandTimeout = CommandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { Value = installId });
        command.Parameters.Add(ClusterIdParameter(binding));
        command.Parameters.Add(new NpgsqlParameter { Value = binding.DatabaseOid });
        command.Parameters.Add(new NpgsqlParameter { Value = binding.TableOid });
        command.Parameters.Add(new NpgsqlParameter { Value = binding.ServerMajor });
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>True when this call changed the row, false when another start already had.</summary>
    private static async Task<bool> ReplaceAsync(
        NpgsqlConnection connection, string oldInstallId, string newInstallId, Binding binding, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(ReplaceSql, connection) { CommandTimeout = CommandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { Value = newInstallId });
        command.Parameters.Add(ClusterIdParameter(binding));
        command.Parameters.Add(new NpgsqlParameter { Value = binding.DatabaseOid });
        command.Parameters.Add(new NpgsqlParameter { Value = binding.TableOid });
        command.Parameters.Add(new NpgsqlParameter { Value = binding.ServerMajor });
        command.Parameters.Add(new NpgsqlParameter { Value = oldInstallId });
        return await command.ExecuteNonQueryAsync(cancellationToken) == 1;
    }

    /// <summary>True when this call wrote the row's missing or changed binding values, false when another start already
    /// had (or replaced the id), in which case the caller reads the row again.</summary>
    private static async Task<bool> RebindAsync(NpgsqlConnection connection, string installId, Binding binding, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(RebindSql, connection) { CommandTimeout = CommandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { Value = binding.TableOid });
        command.Parameters.Add(ClusterIdParameter(binding));
        command.Parameters.Add(new NpgsqlParameter { Value = binding.ServerMajor });
        command.Parameters.Add(new NpgsqlParameter { Value = installId });
        return await command.ExecuteNonQueryAsync(cancellationToken) == 1;
    }
}
