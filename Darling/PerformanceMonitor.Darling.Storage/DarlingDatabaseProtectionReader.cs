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
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// One database in the newest capture (#6873), as the collector stored it. Times are UTC. A renamed database carries the create date and backups
/// the store holds under its earlier name (#13430). No overdue judgment is stored:
/// <see cref="DatabaseProtectionBands"/> makes it.
/// </summary>
public sealed record DatabaseProtectionFact(
    string DatabaseName,
    string? StateDesc,
    string? RecoveryModelDesc,
    DateTime? CreateDate,
    string? ReplicaRole,
    string? Platform,
    DateTime? LastGoodCheckDbTime,
    string? CheckDbState,
    DateTime? LastFullBackupTime,
    string? FullBackupState,
    DateTime? LastLogBackupTime,
    string? LogBackupState,
    string? ErrorLogState = null,
    string? ErrorLogMessage = null,
    string? ErrorLogGrant = null,
    bool? ErrorLogBackfillComplete = null,
    string? ErrorLogSkippedArchives = null,
    int? ErrorLogUnparsedLines = null,
    DateTime? ErrorLogCheckDbTime = null,
    string? ErrorLogCheckDbOptions = null,
    int? ErrorLogCheckDbErrors = null,
    bool? ReplicaReadable = null);

/// <summary>What <see cref="DarlingDatabaseProtectionReader.ReadAsync"/> found: one entry per database in the newest capture, by name.</summary>
/// <param name="Databases">The databases of the newest capture. Empty when the window holds no capture.</param>
/// <param name="NewestCapture">The newest capture in the window (UTC), or null when the window holds none.</param>
public sealed record DatabaseProtectionRead(IReadOnlyList<DatabaseProtectionFact> Databases, DateTime? NewestCapture)
{
    /// <summary>The window holds at least one capture.</summary>
    public bool HasCapture => NewestCapture is not null;
}

/// <summary>
/// #6873: per-database last good CHECKDB and last full and log backup, from <c>collect.database_protection</c> (V223). One pass stamps one
/// <c>collection_time</c>, so the newest capture is the current set of databases. Bounded by <c>server_id</c> and
/// <c>collection_time</c> (<c>idx_database_protection_time</c>).
/// </summary>
public static class DarlingDatabaseProtectionReader
{
    /// <summary>
    /// #10163: the columns after <c>collection_time</c> that both protection reads select from a relation aliased <c>r</c> carrying
    /// <c>group_full_time</c> and <c>group_log_time</c>, the newest backup on ANY monitored replica of the same AG database. A backup is
    /// recorded only in the msdb of the replica that took it, so each time is the newer of the replica's and the group's, and
    /// <c>none_in_window</c> with a group time reads <c>recorded</c>. Other states stay as stored. The <c>prior_*</c> columns come from
    /// <see cref="PriorNameJoinSql"/> and roll in the same way.
    /// </summary>
    public const string RolledColumnsSql = @"
       r.database_name, r.state_desc, r.recovery_model_desc,
       LEAST(r.create_date, r.prior_create_date) AS create_date, r.replica_role, r.platform,
       r.last_good_checkdb_time, r.checkdb_state,
       GREATEST(r.last_full_backup_time, r.group_full_time, r.prior_full_time) AS last_full_backup_time,
       CASE WHEN r.full_backup_state = 'none_in_window' AND COALESCE(r.group_full_time, r.prior_full_time) IS NOT NULL THEN 'recorded' ELSE r.full_backup_state END AS full_backup_state,
       GREATEST(r.last_log_backup_time, r.group_log_time, r.prior_log_time) AS last_log_backup_time,
       CASE WHEN r.log_backup_state = 'none_in_window' AND COALESCE(r.group_log_time, r.prior_log_time) IS NOT NULL THEN 'recorded' ELSE r.log_backup_state END AS log_backup_state,
       r.errorlog_state, r.errorlog_message, r.errorlog_grant, r.errorlog_backfill_complete, r.errorlog_skipped_archives, r.errorlog_unparsed_lines,
       r.errorlog_checkdb_time, r.errorlog_checkdb_options, r.errorlog_checkdb_errors, r.replica_readable";

    /// <summary>The text two stored paths of one file share (#13610). Windows ignores case, and an attach can store another case. On Linux and in
    /// blob storage (a path that starts with a slash or http), two cases are two files.</summary>
    private const string FilePathKeySql = "CASE WHEN x.physical_name ~* '^(/|https?:)' THEN x.physical_name ELSE lower(x.physical_name) END";

    /// <summary>
    /// #13430: <c>sys.databases.create_date</c> moves on a rename, and msdb keeps a backup under the name it was taken with. For a row
    /// aliased <c>d</c>, finds the database under its earlier name in the newest protection capture before <c>create_date</c>. The database id
    /// must be in every <c>database_states</c> capture from there to <c>create_date</c>, because an id is reused after a drop.
    /// Its new name comes from the first capture after <c>create_date</c>, where the earlier name must be gone: a listener failover puts another
    /// instance, with its own ids, behind the same <c>server_id</c>.
    /// Both names must share a file path in <c>database_size_stats</c>, on each side of <c>create_date</c> (#13587): a rename keeps the paths, and
    /// a database created within a minute of a drop can take the dropped one's id. With no size row on one side the database counts as new.
    /// Each time and row is its own LATERAL, so it is an index seek. A time subquery as a join condition runs once per stored row.
    /// </summary>
    public const string PriorNameJoinSql = @"
LEFT JOIN LATERAL
(
    SELECT p.create_date AS prior_create_date, p.last_full_backup_time AS prior_full_time, p.last_log_backup_time AS prior_log_time
    FROM (SELECT MAX(x.collection_time) AS collection_time
          FROM collect.database_protection AS x
          WHERE x.server_id = d.server_id
          AND   x.collection_time > d.create_date - interval '1 day' AND x.collection_time <= d.create_date) AS seen
    CROSS JOIN LATERAL
         (SELECT MAX(x.collection_time) AS collection_time
          FROM collect.database_states AS x
          WHERE x.server_id = d.server_id
          AND   x.collection_time > seen.collection_time - interval '1 day' AND x.collection_time <= seen.collection_time) AS before
    CROSS JOIN LATERAL
         (SELECT MIN(x.collection_time) AS collection_time
          FROM collect.database_states AS x
          WHERE x.server_id = d.server_id
          AND   x.collection_time > d.create_date AND x.collection_time <= d.collection_time
          AND   before.collection_time IS NOT NULL) AS since
    CROSS JOIN LATERAL
         (SELECT x.database_id
          FROM collect.database_states AS x
          WHERE x.server_id = d.server_id AND x.collection_time = since.collection_time AND x.database_name = d.database_name
          LIMIT 1) AS cur
    CROSS JOIN LATERAL
         (SELECT x.database_name
          FROM collect.database_states AS x
          WHERE x.server_id = d.server_id AND x.collection_time = before.collection_time AND x.database_id = cur.database_id
          AND   x.database_name <> d.database_name
          LIMIT 1) AS known
    CROSS JOIN LATERAL
         (SELECT x.create_date, x.last_full_backup_time, x.last_log_backup_time
          FROM collect.database_protection AS x
          WHERE x.server_id = d.server_id AND x.collection_time = seen.collection_time AND x.database_name = known.database_name
          LIMIT 1) AS p
    CROSS JOIN LATERAL
         (SELECT MAX(x.collection_time) AS collection_time
          FROM collect.database_size_stats AS x
          WHERE x.server_id = d.server_id
          AND   x.collection_time > d.create_date - interval '1 day' AND x.collection_time <= d.create_date
          AND   known.database_name IS NOT NULL) AS sized_before
    CROSS JOIN LATERAL
         (SELECT MAX(x.collection_time) AS collection_time
          FROM collect.database_size_stats AS x
          WHERE x.server_id = d.server_id
          AND   x.collection_time > d.create_date AND x.collection_time <= d.collection_time
          AND   sized_before.collection_time IS NOT NULL) AS sized_since
    CROSS JOIN LATERAL
         (SELECT array_agg(" + FilePathKeySql + @") AS paths
          FROM collect.database_size_stats AS x
          WHERE x.server_id = d.server_id AND x.collection_time = sized_before.collection_time AND x.database_name = known.database_name) AS files
    CROSS JOIN LATERAL
         (SELECT 1 AS found
          FROM collect.database_size_stats AS x
          WHERE x.server_id = d.server_id AND x.collection_time = sized_since.collection_time AND x.database_name = d.database_name
          AND   " + FilePathKeySql + @" = ANY (files.paths)
          LIMIT 1) AS same_file
    WHERE NOT EXISTS (
            SELECT 1 FROM collect.database_states AS x
            WHERE x.server_id = d.server_id
            AND   x.collection_time > before.collection_time AND x.collection_time <= d.create_date
            GROUP BY x.collection_time
            HAVING COUNT(*) FILTER (WHERE x.database_id = cur.database_id) = 0)
    AND   NOT EXISTS (
            SELECT 1 FROM collect.database_states AS x
            WHERE x.server_id = d.server_id AND x.collection_time = since.collection_time AND x.database_name = known.database_name)
) AS o ON d.create_date > d.collection_time - interval '30 days'";

    /// <summary>The newest capture's rows, backups rolled up across the group's replicas (#10163). $1 server, $2 window start, $3 window end.
    /// <c>peers</c> reads the newest sample inside the same window of each enabled server (one index seek each, as the fleet read does), keeps
    /// the rows of this capture's groups and takes the newest backup per group, so a replica whose newest sample is older than the window does
    /// not contribute. It runs only when the capture holds a database in a group.</summary>
    public const string NewestCaptureSql = @"
WITH mine AS (
    SELECT server_id, collection_time, database_name, state_desc, recovery_model_desc, create_date, replica_role, platform,
           last_good_checkdb_time, checkdb_state, last_full_backup_time, full_backup_state, last_log_backup_time, log_backup_state,
           errorlog_state, errorlog_message, errorlog_grant, errorlog_backfill_complete, errorlog_skipped_archives, errorlog_unparsed_lines,
           errorlog_checkdb_time, errorlog_checkdb_options, errorlog_checkdb_errors, replica_readable, group_database_id
    FROM collect.database_protection
    WHERE server_id = $1
    AND   collection_time = (
            SELECT MAX(collection_time) FROM collect.database_protection
            WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3)
),
peers AS (
    SELECT p.group_database_id, MAX(p.last_full_backup_time) AS group_full_time, MAX(p.last_log_backup_time) AS group_log_time
    FROM servers AS s
    CROSS JOIN LATERAL
    (
        SELECT MAX(x.collection_time) AS collection_time
        FROM collect.database_protection AS x
        WHERE x.server_id = s.server_id
        AND   x.collection_time > $2 AND x.collection_time <= $3
    ) AS n
    JOIN collect.database_protection AS p ON p.server_id = s.server_id AND p.collection_time = n.collection_time
    WHERE s.is_enabled
    AND   EXISTS (SELECT 1 FROM mine WHERE group_database_id IS NOT NULL)
    AND   p.group_database_id IN (SELECT group_database_id FROM mine WHERE group_database_id IS NOT NULL)
    GROUP BY p.group_database_id
)
SELECT r.collection_time," + RolledColumnsSql + @"
FROM (SELECT d.*, g.group_full_time, g.group_log_time, o.prior_create_date, o.prior_full_time, o.prior_log_time
      FROM mine AS d
      LEFT JOIN peers AS g ON g.group_database_id = d.group_database_id" + PriorNameJoinSql + @") AS r
ORDER BY lower(r.database_name), r.database_name";

    /// <summary>One server's Excluded Databases list (#10465). $1 server.</summary>
    public const string ExcludedDatabasesSql = "SELECT excluded_databases FROM config.config_monitored_servers WHERE server_id = $1";

    /// <summary>Every server's Excluded Databases list that holds an entry (#10465), for the fleet read.</summary>
    public const string FleetExcludedDatabasesSql =
        "SELECT server_id, excluded_databases FROM config.config_monitored_servers WHERE cardinality(excluded_databases) > 0";

    /// <summary>
    /// Reads the newest capture of one server in the window (UTC), without the databases on its Excluded Databases list
    /// (<see cref="WithoutExcluded"/>). <see cref="DatabaseProtectionRead.NewestCapture"/> is set even when the list leaves none.
    /// </summary>
    public static async Task<DatabaseProtectionRead> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end,
        int commandTimeoutSeconds = StorageCommandDeadlines.McpReadSeconds,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var (databases, newest) = await ReadNewestCaptureRowsAsync(postgres, serverId, start, end, commandTimeoutSeconds, cancellationToken);
        if (databases.Count == 0)
        {
            return new DatabaseProtectionRead(databases, newest);
        }

        var excluded = await ReadExcludedAsync(postgres, serverId, commandTimeoutSeconds, cancellationToken);
        return new DatabaseProtectionRead(WithoutExcluded(databases, excluded), newest);
    }

    /// <summary>
    /// The newest capture's rows of one server as stored, before the Excluded Databases list is applied. A caller that read every
    /// server's list once applies it with <see cref="WithoutExcluded"/> and gets what <see cref="ReadAsync"/> returns (#11968).
    /// </summary>
    public static async Task<(List<DatabaseProtectionFact> Databases, DateTime? NewestCapture)> ReadNewestCaptureRowsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end,
        int commandTimeoutSeconds = StorageCommandDeadlines.McpReadSeconds,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        DateTime? newest = null;
        var databases = new List<DatabaseProtectionFact>();
        await using (var command = postgres.CreateCommand(NewestCaptureSql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(end, DateTimeKind.Unspecified));

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                newest = reader.GetDateTime(0);
                string? Text(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
                DateTime? Time(int i) => reader.IsDBNull(i) ? null : reader.GetDateTime(i);
                bool? Flag(int i) => reader.IsDBNull(i) ? null : reader.GetBoolean(i);
                int? Count(int i) => reader.IsDBNull(i) ? null : reader.GetInt32(i);
                /* #8865: the error log facts (V278), NULL on a row written before it. */
                databases.Add(new DatabaseProtectionFact(
                    Text(1) ?? string.Empty, Text(2), Text(3), Time(4), Text(5), Text(6),
                    Time(7), Text(8), Time(9), Text(10), Time(11), Text(12),
                    Text(13), Text(14), Text(15), Flag(16), Text(17), Count(18), Time(19), Text(20), Count(21), Flag(22)));
            }
        }

        return (databases, newest);
    }

    /// <summary>
    /// #10465: the facts without the databases on the server's Excluded Databases list, matched as the collector matches them
    /// (<see cref="DatabaseNamePattern.MatchesAny"/>). The newest capture can predate the save, and a server with every database excluded
    /// writes no newer capture, so filtering at read time makes a save reach every surface. A platform-managed row that is the whole capture
    /// stays: the collector reads the Azure SQL Database a server was added with even when it is excluded.
    /// </summary>
    public static List<DatabaseProtectionFact> WithoutExcluded(IReadOnlyList<DatabaseProtectionFact> facts, IReadOnlyList<string>? excluded)
    {
        ArgumentNullException.ThrowIfNull(facts);
        var isAddedDatabase = facts.Count == 1 && string.Equals(facts[0].Platform, DatabaseProtectionCollector.PlatformManaged, StringComparison.Ordinal);
        var kept = new List<DatabaseProtectionFact>(facts.Count);
        foreach (var fact in facts)
        {
            if (excluded is { Count: > 0 }
                && !isAddedDatabase
                && DatabaseNamePattern.MatchesAny(excluded, fact.DatabaseName))
            {
                continue;
            }

            kept.Add(fact);
        }

        return kept;
    }

    /// <summary>
    /// One server's Excluded Databases list, empty when the server has no entry. A role or store that cannot read it (42501 no privilege, 42P01 no
    /// table) reads as an empty list, so the capture is shown as stored rather than the read failing.
    /// </summary>
    public static async Task<IReadOnlyList<string>> ReadExcludedAsync(
        NpgsqlDataSource postgres, int serverId, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        try
        {
            await using var command = postgres.CreateCommand(ExcludedDatabasesSql);
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.AddWithValue(serverId);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken) && !reader.IsDBNull(0))
            {
                return reader.GetFieldValue<string[]>(0);
            }
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.InsufficientPrivilege or PostgresErrorCodes.UndefinedTable)
        {
        }

        return Array.Empty<string>();
    }

    /// <summary>
    /// Every server's Excluded Databases list that holds an entry, by server id, for the fleet read. A role or store that cannot read it reads as no
    /// lists, as <see cref="ReadExcludedAsync"/> does.
    /// </summary>
    public static async Task<Dictionary<int, string[]>> ReadFleetExcludedAsync(
        NpgsqlDataSource postgres, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var lists = new Dictionary<int, string[]>();
        try
        {
            await using var command = postgres.CreateCommand(FleetExcludedDatabasesSql);
            command.CommandTimeout = commandTimeoutSeconds;
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                if (!reader.IsDBNull(1))
                {
                    lists[reader.GetInt32(0)] = reader.GetFieldValue<string[]>(1);
                }
            }
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.InsufficientPrivilege or PostgresErrorCodes.UndefinedTable)
        {
            lists.Clear();
        }

        return lists;
    }
}
