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
/// V347 (#10935): <c>database_guid</c> on <c>collect.server_properties</c> and <c>collect.database_size_stats</c>.
/// On Azure SQL Database it is <c>logical_database_guid</c>, documented as constant for a database's life, and the
/// PerfCast limits use it to tell a scale from another database of the same name. NULL means unknown.
/// <para>A follow-up UPDATE after the COPY writes it: <c>PayloadColumns</c> are shared with Lite's DuckDB schema and
/// positional appender, which lack it (as #10573 and #10597). Rollback needs no step (nullable, no DEFAULT).</para>
/// </summary>
public static class DatabaseGuidFacts
{
    /// <summary>The rung that adds the two columns.</summary>
    public const int Version = 347;

    /// <summary>
    /// Nullable with no DEFAULT, so each ADD COLUMN is catalog-only on a compressed hypertable. Appended last, so a fresh and an
    /// upgraded store share one column order. <c>server_properties</c> has no <c>v_</c> view (V16). The view refresh re-expands
    /// <c>v_database_size_stats</c>' pinned <c>SELECT *</c>.
    /// </summary>
    public const string MigrationSql = @"
ALTER TABLE collect.server_properties ADD COLUMN IF NOT EXISTS database_guid uuid;
ALTER TABLE collect.database_size_stats ADD COLUMN IF NOT EXISTS database_guid uuid;
CREATE OR REPLACE VIEW v_database_size_stats AS SELECT * FROM database_size_stats;";

    /// <summary>The savepoint the stamps run behind: a fault there never fails the batch.</summary>
    internal const string SavepointName = "sp_database_guid";

    /// <summary>$1 server, $2 collection time, $3 database guid.</summary>
    internal const string PropertiesStampSql = @"
UPDATE collect.server_properties
SET database_guid = $3
WHERE server_id = $1
  AND collection_time = $2";

    /// <summary>$1 server, $2 collection time, $3 database name, $4 database guid.</summary>
    internal const string SizeStampSql = @"
UPDATE collect.database_size_stats
SET database_guid = $4
WHERE server_id = $1
  AND collection_time = $2
  AND database_name = $3";

    /// <summary>
    /// Stamps the batch's server properties row with its database guid, on the COPY's transaction behind
    /// <see cref="SavepointName"/>. Runs nothing when the row carries none. A fault rolls back to the savepoint and is logged: the
    /// row is stored with the guid NULL, which the limits read as unknown.
    /// </summary>
    public static async Task<int> StampPropertiesAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, DateTime collectionTime,
        IEnumerable<ServerPropertiesCollector.Row> rows, int commandTimeoutSeconds, ILogger? logger, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(rows);

        var guid = rows.LastOrDefault(static r => r.DatabaseGuid is not null).DatabaseGuid;
        if (guid is not { } value)
        {
            return 0;
        }

        await transaction.SaveAsync(SavepointName, cancellationToken);
        try
        {
            await using var command = new NpgsqlCommand(PropertiesStampSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(collectionTime, DateTimeKind.Unspecified) });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = value });
            var written = await command.ExecuteNonQueryAsync(cancellationToken);
            await transaction.ReleaseAsync(SavepointName, cancellationToken);
            return written;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            await transaction.RollbackAsync(SavepointName, cancellationToken);
            logger?.LogWarning(ex,
                "Server properties (#10935): the row for server {ServerId} at {CollectionTime} was stored without its database guid, which the limits read as unknown.",
                serverId, collectionTime);
            return 0;
        }
    }

    /// <summary>
    /// Stamps each database in the batch with its database guid, on the COPY's transaction behind <see cref="SavepointName"/>.
    /// Runs nothing for a database whose rows carry none. A fault rolls back to the savepoint and is logged: the rows are stored
    /// with the guid NULL, which the limits read as unknown.
    /// </summary>
    public static async Task<int> StampSizesAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, DateTime collectionTime,
        IEnumerable<DatabaseSizeStatsCollector.Row> rows, int commandTimeoutSeconds, ILogger? logger, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(rows);

        var stamps = rows
            .Where(static r => r.DatabaseGuid is not null)
            .GroupBy(static r => r.DatabaseName, StringComparer.Ordinal)
            .Select(static g => g.Last())
            .ToList();
        if (stamps.Count == 0)
        {
            return 0;
        }

        await transaction.SaveAsync(SavepointName, cancellationToken);
        try
        {
            var written = 0;
            foreach (var row in stamps)
            {
                await using var command = new NpgsqlCommand(SizeStampSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(collectionTime, DateTimeKind.Unspecified) });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = row.DatabaseName });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = row.DatabaseGuid!.Value });
                written += await command.ExecuteNonQueryAsync(cancellationToken);
            }

            await transaction.ReleaseAsync(SavepointName, cancellationToken);
            return written;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            await transaction.RollbackAsync(SavepointName, cancellationToken);
            logger?.LogWarning(ex,
                "Database sizes (#10935): the rows for server {ServerId} at {CollectionTime} were stored without their database guid, which the limits read as unknown.",
                serverId, collectionTime);
            return 0;
        }
    }
}
