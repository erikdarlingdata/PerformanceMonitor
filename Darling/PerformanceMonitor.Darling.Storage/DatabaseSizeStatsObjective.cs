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
/// V343 (#10597): <c>collect.database_size_stats.service_objective</c> and <c>max_size_bytes</c>, an Azure SQL Database's own service
/// objective (<c>DATABASEPROPERTYEX(DB_NAME(), 'ServiceObjective')</c>) and max size (<c>'MaxSizeInBytes'</c>), stored on the file rows of the
/// same collection run so the PerfCast limits check each database's size against its own limits. Both are NULL on every other engine and on a
/// row stored before this rung, and NULL means unknown, never no limit.
///
/// <para>Both are written by a follow-up UPDATE onto the rows the COPY just stored, rather than as payload columns:
/// <c>DatabaseSizeStatsCollector.PayloadColumns</c> is shared with Lite's DuckDB schema and its positional appender, which have neither
/// column (the way #10573 stamps <c>server_properties</c>). The stamp keys on server, collection time and database name, so it only ever
/// touches the rows of the run that read the values.</para>
///
/// <para><b>Rolling back.</b> Two nullable columns with no DEFAULT. An older build's COPY names its own columns, so the columns stay NULL on the
/// rows it writes, and no older read names them, so a rollback needs no step and its README line is not changed.</para>
/// </summary>
public static class DatabaseSizeStatsObjective
{
    /// <summary>The rung that adds the two columns.</summary>
    public const int Version = 343;

    /// <summary>
    /// Nullable with no DEFAULT, so the ADD COLUMN is catalog-only on a compressed hypertable. Appended last, after <c>is_autogrow_all_files</c>,
    /// so a fresh store and an upgraded one share one column order. The trailing view refresh re-expands <c>v_database_size_stats</c>' pinned
    /// <c>SELECT *</c>.
    /// </summary>
    public const string MigrationSql = @"
ALTER TABLE collect.database_size_stats ADD COLUMN IF NOT EXISTS service_objective text;
ALTER TABLE collect.database_size_stats ADD COLUMN IF NOT EXISTS max_size_bytes bigint;
CREATE OR REPLACE VIEW v_database_size_stats AS SELECT * FROM database_size_stats;";

    /// <summary>The savepoint the stamp runs behind: a fault there never fails the batch.</summary>
    internal const string SavepointName = "sp_size_objective";

    /// <summary>$1 server, $2 collection time, $3 database name, $4 service objective, $5 max size in bytes.</summary>
    internal const string StampSql = @"
UPDATE collect.database_size_stats
SET service_objective = $4,
    max_size_bytes = $5
WHERE server_id = $1
  AND collection_time = $2
  AND database_name = $3";

    /// <summary>
    /// Stamps each database in the batch with its objective and max size, on the COPY's transaction behind <see cref="SavepointName"/>.
    /// Runs nothing for a database whose rows carry neither. A fault rolls back to the savepoint and is logged: the rows are stored with both
    /// NULL, which the limits read as unknown.
    /// </summary>
    public static async Task<int> StampAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, DateTime collectionTime,
        IEnumerable<DatabaseSizeStatsCollector.Row> rows, int commandTimeoutSeconds, ILogger? logger, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(rows);

        var stamps = rows
            .Where(static r => r.ServiceObjective is not null || r.MaxSizeBytes is not null)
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
                await using var command = new NpgsqlCommand(StampSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(collectionTime, DateTimeKind.Unspecified) });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = row.DatabaseName });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)row.ServiceObjective ?? DBNull.Value });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = (object?)row.MaxSizeBytes ?? DBNull.Value });
                written += await command.ExecuteNonQueryAsync(cancellationToken);
            }

            await transaction.ReleaseAsync(SavepointName, cancellationToken);
            return written;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            await transaction.RollbackAsync(SavepointName, cancellationToken);
            logger?.LogWarning(ex,
                "Database sizes (#10597): the rows for server {ServerId} at {CollectionTime} were stored without their service objective and max size, which the limits read as unknown.",
                serverId, collectionTime);
            return 0;
        }
    }
}
