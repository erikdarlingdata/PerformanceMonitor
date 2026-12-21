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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The newest stored <c>pg_settings</c> snapshot for one server, the input to the logging-settings audit (<c>get_pg_logging_audit</c>, #3607).
/// <para>A READ over <c>pg_server_config</c> and not a collector: every setting judged is a plain core GUC that <c>PgServerConfigCollector</c>
/// (#2658) already stores hourly, so a second collector would write the same rows. The snapshot's <c>collection_time</c> is the audit's
/// <c>captured_at</c> (#3541 A10).</para>
/// <para>Anchored on <c>MAX(collection_time)</c> and not a window, for the reason <see cref="DarlingPgServerConfigReader.CurrentConfigSql"/> gives:
/// configuration is a state, and an hours filter would call a server unconfigured when its hourly collector last ran just outside it.</para>
/// <para>Session-scoped rows are excluded as the config reader excludes them: a <c>client</c>-sourced row is the collector's own connection, and
/// a monitoring login carrying <c>SET log_min_duration_statement = 0</c> would make the audit call the server instrumented while every other backend
/// logs nothing. The list is inline so <c>DarlingPgReadSqlParsesLiveTests</c> can parse-check the constant.</para>
/// <para>The whole snapshot travels, not just the judged settings. The audit needs any <c>rds.*</c> GUC as evidence of the hosting flavour for its
/// remedies, since <c>MonitoredEngineKind.Postgres</c> covers both RDS and self-hosted. Filtering here would also put the settings list in two places.</para>
/// </summary>
public static class DarlingPgLoggingAuditReader
{
    /// <param name="Name">The GUC name.</param>
    /// <param name="Setting">Its value as the server rendered it, TEXT, units and all, never cast here.</param>
    /// <param name="Unit">The unit <c>pg_settings</c> reports (<c>ms</c>, <c>kB</c>), or null.</param>
    /// <param name="Context">When a change takes effect: <c>postmaster</c> needs a restart, everything
    /// else a reload at most.</param>
    /// <param name="Source">Where the value came from (<c>default</c>, <c>configuration file</c>, <c>user</c>, <c>database</c>),
    /// which separates the server's setting from an override the monitoring role resolves.</param>
    /// <param name="BootValue">The compiled-in default.</param>
    /// <param name="PendingRestart">The file and the running server disagree about this one.</param>
    /// <param name="CollectionTime">When the snapshot was taken, the audit's <c>captured_at</c>.</param>
    public sealed record PgLoggingSettingRow(
        string Name,
        string? Setting,
        string? Unit,
        string? Context,
        string? Source,
        string? BootValue,
        bool PendingRestart,
        DateTime CollectionTime);

    /* The same two-step anchor as CurrentConfigSql: the newest collection_time for the server, then every
       non-session row at that instant. ORDER BY name so the judgment code's lookups and the test fixtures
       meet the rows in one stable order.

       #3974: bounded from below by DarlingPgServerConfigReader.ConfigSnapshotLowerBounds on both the anchor
       and the row scan, the same day-first-then-unbounded shape CurrentConfigSql runs (its remark has the
       measurement) - GetNewestSnapshotAsync runs the day first and falls back only when that found no rows,
       which for this ALWAYS-non-empty population (a snapshot's server-wide rows never number zero) means
       only when the day found no snapshot at all. $2 the lower bound. */
    public const string NewestSnapshotSql = """
        SELECT
            c.name,
            c.setting,
            c.unit,
            c.context,
            c.source,
            c.boot_val,
            coalesce(c.pending_restart, false),
            c.collection_time
        FROM pg_server_config AS c
        WHERE c.server_id = $1
        AND   c.collection_time >= $2
        AND   c.collection_time = (
                  SELECT MAX(collection_time)
                  FROM pg_server_config
                  WHERE server_id = $1
                  AND   collection_time >= $2)
        AND   c.name IS NOT NULL
        AND   coalesce(c.source, '') NOT IN ('client', 'session', 'override')
        /* V138 (#3691): server-wide rows only. pg_server_config also holds the per-database and per-role
           overrides now, and the judgment code below looks each logging setting up BY NAME in the rows this
           returns - a second row named log_min_duration_statement from one database's override would either
           shadow the server's value or make the lookup order-dependent, and the audit's whole claim is
           about what the SERVER logs. Several of these ARE overridable per database
           (log_min_duration_statement, log_lock_waits, log_temp_files), so this is a live collision, not a
           theoretical one. The inner MAX(collection_time) is per SERVER and needs no predicate. */
        AND   c.database_name IS NULL
        AND   c.role_name IS NULL
        ORDER BY c.name
        """;

    public static async Task<List<PgLoggingSettingRow>> GetNewestSnapshotAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgLoggingSettingRow>();

        /* #3974: the day first, and every retained snapshot only when that found nothing. */
        foreach (var lowerBound in DarlingPgServerConfigReader.ConfigSnapshotLowerBounds(DateTime.UtcNow))
        {
            rows.Clear();
            await using var command = postgres.CreateCommand(NewestSnapshotSql);
            command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(lowerBound);

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                rows.Add(new PgLoggingSettingRow(
                    Name: reader.GetString(0),
                    Setting: reader.IsDBNull(1) ? null : reader.GetString(1),
                    Unit: reader.IsDBNull(2) ? null : reader.GetString(2),
                    Context: reader.IsDBNull(3) ? null : reader.GetString(3),
                    Source: reader.IsDBNull(4) ? null : reader.GetString(4),
                    BootValue: reader.IsDBNull(5) ? null : reader.GetString(5),
                    PendingRestart: !reader.IsDBNull(6) && reader.GetBoolean(6),
                    /* Stored naive-UTC, read back as UTC — the readiness reader's convention. */
                    CollectionTime: DateTime.SpecifyKind(reader.GetDateTime(7), DateTimeKind.Utc)));
            }

            if (rows.Count > 0) break;
        }

        return rows;
    }
}
