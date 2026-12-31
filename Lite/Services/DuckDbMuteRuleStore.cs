/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// DuckDB-backed <see cref="IMuteRuleStore"/> over <c>config_mute_rules</c>. Every method throws on failure, and
/// <see cref="MuteRuleService"/> keeps the try/catch, logging and cache (persist-then-cache order). <see cref="LoadAllAsync"/>
/// throws too: a swallow would report a silently NARROWED set in force, as rows read before the fault are already listed.
/// <para>UPDATEs (<see cref="UpdateAsync"/>, <see cref="SetEnabledAsync"/>) and DELETEs (<see cref="DeleteAsync"/> and the
/// timer's <see cref="DeleteExpiredAsync"/>) can run at the same instant and DuckDB fails the loser, so they take the write
/// lock. <see cref="InsertAsync"/> needs only the read lock an append takes (<c>FindingStore.MuteStoryAsync</c> does), and
/// keeps the write lock so the store is consistent (#2463). Rule on <c>DuckDbInitializer.s_dbLock</c>.</para>
/// </summary>
public sealed class DuckDbMuteRuleStore : IMuteRuleStore
{
    private readonly DuckDbInitializer _dbInitializer;

    public DuckDbMuteRuleStore(DuckDbInitializer dbInitializer)
    {
        _dbInitializer = dbInitializer;
    }

    public async Task<IReadOnlyList<MuteRule>> LoadAllAsync(CancellationToken cancellationToken = default)
    {
        var rules = new List<MuteRule>();

        using var readLock = _dbInitializer.AcquireReadLock(cancellationToken);
        using var connection = _dbInitializer.CreateConnection();
        await connection.OpenAsync(cancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
                    SELECT id, enabled, created_at_utc, expires_at_utc, reason,
                           server_name, metric_name, database_pattern,
                           query_text_pattern, wait_type_pattern, job_name_pattern,
                           client_app_pattern, server_id
                    FROM config_mute_rules
                    ORDER BY created_at_utc DESC";

        using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rules.Add(new MuteRule
            {
                Id = reader.GetString(0),
                Enabled = reader.GetBoolean(1),
                CreatedAtUtc = reader.GetDateTime(2),
                ExpiresAtUtc = reader.IsDBNull(3) ? null : reader.GetDateTime(3),
                Reason = reader.IsDBNull(4) ? null : reader.GetString(4),
                ServerName = reader.IsDBNull(5) ? null : reader.GetString(5),
                MetricName = reader.IsDBNull(6) ? null : reader.GetString(6),
                DatabasePattern = reader.IsDBNull(7) ? null : reader.GetString(7),
                QueryTextPattern = reader.IsDBNull(8) ? null : reader.GetString(8),
                WaitTypePattern = reader.IsDBNull(9) ? null : reader.GetString(9),
                JobNamePattern = reader.IsDBNull(10) ? null : reader.GetString(10),
                ClientAppPattern = reader.IsDBNull(11) ? null : reader.GetString(11),
                ServerId = reader.IsDBNull(12) ? null : reader.GetInt32(12)
            });
        }

        return rules;
    }

    public async Task InsertAsync(MuteRule rule)
    {
        using var writeLock = _dbInitializer.AcquireWriteLock();
        PreservedTableRestore.ThrowIfRestorePending(_dbInitializer.ArchivePath, "config_mute_rules");
        using var connection = _dbInitializer.CreateConnection();
        await connection.OpenAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
                INSERT INTO config_mute_rules
                    (id, enabled, created_at_utc, expires_at_utc, reason,
                     server_name, metric_name, database_pattern,
                     query_text_pattern, wait_type_pattern, job_name_pattern, client_app_pattern, server_id)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)";
        cmd.Parameters.Add(new DuckDBParameter { Value = rule.Id });
        cmd.Parameters.Add(new DuckDBParameter { Value = rule.Enabled });
        cmd.Parameters.Add(new DuckDBParameter { Value = rule.CreatedAtUtc });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)rule.ExpiresAtUtc ?? System.DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)rule.Reason ?? System.DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)rule.ServerName ?? System.DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)rule.MetricName ?? System.DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)rule.DatabasePattern ?? System.DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)rule.QueryTextPattern ?? System.DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)rule.WaitTypePattern ?? System.DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)rule.JobNamePattern ?? System.DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)rule.ClientAppPattern ?? System.DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)rule.ServerId ?? System.DBNull.Value });
        await cmd.ExecuteNonQueryAsync();
    }

    /// <summary>Saves an edit. The stored server id stays while the server name does, and goes when the edit names another server.
    /// <paramref name="rule"/> takes the id the store holds, so the caller's list matches it.</summary>
    public async Task UpdateAsync(MuteRule rule)
    {
        using var writeLock = _dbInitializer.AcquireWriteLock();
        PreservedTableRestore.ThrowIfRestorePending(_dbInitializer.ArchivePath, "config_mute_rules");
        using var connection = _dbInitializer.CreateConnection();
        await connection.OpenAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
                    UPDATE config_mute_rules SET
                        expires_at_utc = $2, reason = $3,
                        server_name = $4, metric_name = $5, database_pattern = $6,
                        query_text_pattern = $7, wait_type_pattern = $8, job_name_pattern = $9, client_app_pattern = $10,
                        server_id = CASE WHEN lower(server_name) IS NOT DISTINCT FROM lower(CAST($4 AS VARCHAR)) THEN server_id END
                    WHERE id = $1
                    RETURNING server_id";
        cmd.Parameters.Add(new DuckDBParameter { Value = rule.Id });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)rule.ExpiresAtUtc ?? System.DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)rule.Reason ?? System.DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)rule.ServerName ?? System.DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)rule.MetricName ?? System.DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)rule.DatabasePattern ?? System.DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)rule.QueryTextPattern ?? System.DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)rule.WaitTypePattern ?? System.DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)rule.JobNamePattern ?? System.DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)rule.ClientAppPattern ?? System.DBNull.Value });
        rule.ServerId = await cmd.ExecuteScalarAsync() is int serverId ? serverId : null;
    }

    public async Task SetEnabledAsync(string ruleId, bool enabled)
    {
        using var writeLock = _dbInitializer.AcquireWriteLock();
        PreservedTableRestore.ThrowIfRestorePending(_dbInitializer.ArchivePath, "config_mute_rules");
        using var connection = _dbInitializer.CreateConnection();
        await connection.OpenAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = "UPDATE config_mute_rules SET enabled = $2 WHERE id = $1";
        cmd.Parameters.Add(new DuckDBParameter { Value = ruleId });
        cmd.Parameters.Add(new DuckDBParameter { Value = enabled });
        await cmd.ExecuteNonQueryAsync();
    }

    public async Task DeleteAsync(string ruleId)
    {
        using var writeLock = _dbInitializer.AcquireWriteLock();
        PreservedTableRestore.ThrowIfRestorePending(_dbInitializer.ArchivePath, "config_mute_rules");
        using var connection = _dbInitializer.CreateConnection();
        await connection.OpenAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = "DELETE FROM config_mute_rules WHERE id = $1";
        cmd.Parameters.Add(new DuckDBParameter { Value = ruleId });
        await cmd.ExecuteNonQueryAsync();
    }

    /* Not refused while a restore is pending: this is a timer-driven sweep, not a user choice. A rule it deletes
       that the restart then restores is expired again on the next pass, and matching ignores an expired rule. */
    public async Task DeleteExpiredAsync(IReadOnlyList<string> expiredIds)
    {
        using var writeLock = _dbInitializer.AcquireWriteLock();
        using var connection = _dbInitializer.CreateConnection();
        await connection.OpenAsync();
        foreach (var id in expiredIds)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = "DELETE FROM config_mute_rules WHERE id = $1";
            cmd.Parameters.Add(new DuckDBParameter { Value = id });
            await cmd.ExecuteNonQueryAsync();
        }
    }
}
