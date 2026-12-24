/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V341 (#10573): two <c>collect.server_properties</c> facts for the PerfCast edition limits. <c>virtual_machine_type</c> (NONE
/// on a physical host) says whether the core limit counts cores or logical processors. <c>database_name</c> is the row's
/// connection database, which an Azure SQL Database service objective describes.
/// <para>A follow-up UPDATE writes both, because <c>ServerPropertiesCollector.PayloadColumns</c> is shared with Lite's DuckDB
/// schema and positional appender, which lack them. NULL: the row predates this rung or the engine did not say. No backfill.</para>
/// </summary>
public static class ServerPropertiesHostFacts
{
    /// <summary>The rung that adds the two columns.</summary>
    public const int Version = 341;

    /// <summary>
    /// Nullable with no DEFAULT, so the ADD COLUMN is catalog-only on a compressed hypertable. <c>server_properties</c> has no
    /// <c>v_</c> passthrough view (V16), so no view is refreshed.
    /// </summary>
    public const string MigrationSql = @"
ALTER TABLE collect.server_properties ADD COLUMN IF NOT EXISTS virtual_machine_type text;
ALTER TABLE collect.server_properties ADD COLUMN IF NOT EXISTS database_name text;";

    /// <summary>The savepoint the stamp runs behind: a fault there never fails the batch.</summary>
    internal const string SavepointName = "sp_host_facts";

    /// <summary>$1 server, $2 collection time, $3 virtual machine type, $4 database name.</summary>
    internal const string StampSql = @"
UPDATE collect.server_properties
SET virtual_machine_type = $3,
    database_name = $4
WHERE server_id = $1
  AND collection_time = $2";

    /// <summary>
    /// Stamps the batch's row with its host type and database name, on the COPY's transaction behind <see cref="SavepointName"/>. Runs
    /// nothing when the row carries neither. A fault rolls back to the savepoint and is logged: the row is stored with both NULL, and
    /// the next collection writes them again.
    /// </summary>
    public static async Task<int> StampAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, DateTime collectionTime,
        IEnumerable<ServerPropertiesCollector.Row> rows, int commandTimeoutSeconds, ILogger? logger, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(rows);

        var row = rows.LastOrDefault(static r => r.VirtualMachineType is not null || r.DatabaseName is not null);
        if (row.VirtualMachineType is null && row.DatabaseName is null)
        {
            return 0;
        }

        await transaction.SaveAsync(SavepointName, cancellationToken);
        try
        {
            await using var command = new NpgsqlCommand(StampSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(collectionTime, DateTimeKind.Unspecified) });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)row.VirtualMachineType ?? DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)row.DatabaseName ?? DBNull.Value });
            var written = await command.ExecuteNonQueryAsync(cancellationToken);
            await transaction.ReleaseAsync(SavepointName, cancellationToken);
            return written;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            await transaction.RollbackAsync(SavepointName, cancellationToken);
            logger?.LogWarning(ex,
                "Server properties (#10573): the row for server {ServerId} at {CollectionTime} was stored without its host type and database name; the next collection writes them again.",
                serverId, collectionTime);
            return 0;
        }
    }
}
