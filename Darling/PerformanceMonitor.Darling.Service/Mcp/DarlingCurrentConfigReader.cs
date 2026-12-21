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
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Service-side latest-snapshot reads for the current-config MCP tools (<see cref="DarlingMcpConfigTools"/>):
/// get_server_config / get_database_config / get_trace_flags. Unlike <see cref="DarlingConfigHistoryReader"/>, these return
/// the most recent capture via <c>capture_time = (SELECT MAX(capture_time) ...)</c> against the config passthrough views.
/// The SQL is the viewer's Configuration-tab reads (<c>ViewerDataService.Config.cs</c>) ported to Postgres. The database-config
/// SELECT's column order is load-bearing: the reader maps it by incrementing ordinal. Public-const SQL so Darling.Tests pin it.
/// </summary>
internal static class DarlingCurrentConfigReader
{
    /* ─────────────────────────── server config (sys.configurations) ─────────────────────────── */

    public sealed record ServerConfigReadRow(
        string ConfigurationName, long ValueConfigured, long ValueInUse, bool IsDynamic, bool IsAdvanced)
    {
        public bool ValuesMatch => PerformanceMonitor.Common.ConfigValuesMatch.Matches(ConfigurationName, ValueConfigured, ValueInUse);
    }

    /// <summary>Latest sys.configurations snapshot for one server — the viewer's <c>ServerConfigSql</c> plus
    /// the trailing <c>capture_time</c> (#3541 A10): config is captured ON CONNECT, so the "current" value this
    /// read serves can be as old as the last successful connect, and the tool must be able to say so.
    /// $1 server_id.</summary>
    public const string ServerConfigSql = """
        SELECT configuration_name, value_configured, value_in_use, is_dynamic, is_advanced, capture_time
        FROM v_server_config
        WHERE server_id = $1
        AND   capture_time = (SELECT MAX(capture_time) FROM v_server_config WHERE server_id = $1)
        ORDER BY lower(configuration_name), configuration_name
        """;

    public static async Task<LatestSnapshot<ServerConfigReadRow>> GetLatestServerConfigAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        var rows = new List<ServerConfigReadRow>();
        DateTime? capturedAt = null;
        await using var command = postgres.CreateCommand(ServerConfigSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new ServerConfigReadRow(
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                !reader.IsDBNull(3) && reader.GetBoolean(3),
                !reader.IsDBNull(4) && reader.GetBoolean(4)));
            capturedAt ??= reader.GetDateTime(5);
        }

        return new LatestSnapshot<ServerConfigReadRow>(capturedAt, rows);
    }

    /* ─────────────────────────── database config (sys.databases) ─────────────────────────── */

    public sealed record DatabaseConfigReadRow(
        string DatabaseName, string StateDesc, int CompatibilityLevel, string CollationName, string RecoveryModel,
        bool IsReadOnly, bool IsAutoCloseOn, bool IsAutoShrinkOn, bool IsAutoCreateStatsOn, bool IsAutoUpdateStatsOn,
        bool IsAutoUpdateStatsAsyncOn, bool IsRcsiOn, string SnapshotIsolationState, bool IsParameterizationForced,
        bool IsQueryStoreOn, bool IsEncrypted, bool IsTrustworthyOn, bool IsDbChainingOn, bool IsBrokerEnabled,
        bool IsCdcEnabled, bool IsMixedPageAllocationOn, string LogReuseWaitDesc, string PageVerifyOption,
        int TargetRecoveryTimeSeconds, string DelayedDurability, bool IsAcceleratedDatabaseRecoveryOn,
        bool IsMemoryOptimizedEnabled, bool? IsOptimizedLockingOn);

    /* 28 columns in the viewer's / Lite's exact SELECT order — the reader below maps them by incrementing
       ordinal, so this list's order is load-bearing and must stay byte-identical. capture_time is APPENDED
       as a 29th column (#3541 A10) and read by explicit ordinal 28, so the 28-column mapping is untouched. */
    public const string DatabaseConfigSql = """
        SELECT database_name, state_desc, compatibility_level, collation_name, recovery_model,
               is_read_only, is_auto_close_on, is_auto_shrink_on,
               is_auto_create_stats_on, is_auto_update_stats_on, is_auto_update_stats_async_on,
               is_read_committed_snapshot_on, snapshot_isolation_state, is_parameterization_forced,
               is_query_store_on, is_encrypted, is_trustworthy_on, is_db_chaining_on,
               is_broker_enabled, is_cdc_enabled, is_mixed_page_allocation_on,
               log_reuse_wait_desc, page_verify_option, target_recovery_time_seconds, delayed_durability,
               is_accelerated_database_recovery_on, is_memory_optimized_enabled, is_optimized_locking_on,
               capture_time
        FROM v_database_config
        WHERE server_id = $1
        AND   capture_time = (SELECT MAX(capture_time) FROM v_database_config WHERE server_id = $1)
        ORDER BY lower(database_name), database_name
        """;

    /// <summary>The ordinal of the appended <c>capture_time</c> column in <see cref="DatabaseConfigSql"/> — one
    /// past the 28-column block the incrementing mapping consumes.</summary>
    private const int DatabaseConfigCaptureTimeOrdinal = 28;

    public static async Task<LatestSnapshot<DatabaseConfigReadRow>> GetLatestDatabaseConfigAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        var rows = new List<DatabaseConfigReadRow>();
        DateTime? capturedAt = null;
        await using var command = postgres.CreateCommand(DatabaseConfigSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            /* Incrementing-ordinal mapping copied from the viewer/Lite so the 28-column order in
               DatabaseConfigSql binds to the same fields — see the byte-identical note above. */
            var ordinal = 0;
            rows.Add(new DatabaseConfigReadRow(
                reader.IsDBNull(ordinal) ? "" : reader.GetString(ordinal),
                reader.IsDBNull(++ordinal) ? "" : reader.GetString(ordinal),
                reader.IsDBNull(++ordinal) ? 0 : reader.GetInt32(ordinal),
                reader.IsDBNull(++ordinal) ? "" : reader.GetString(ordinal),
                reader.IsDBNull(++ordinal) ? "" : reader.GetString(ordinal),
                !reader.IsDBNull(++ordinal) && reader.GetBoolean(ordinal),
                !reader.IsDBNull(++ordinal) && reader.GetBoolean(ordinal),
                !reader.IsDBNull(++ordinal) && reader.GetBoolean(ordinal),
                !reader.IsDBNull(++ordinal) && reader.GetBoolean(ordinal),
                !reader.IsDBNull(++ordinal) && reader.GetBoolean(ordinal),
                !reader.IsDBNull(++ordinal) && reader.GetBoolean(ordinal),
                !reader.IsDBNull(++ordinal) && reader.GetBoolean(ordinal),
                reader.IsDBNull(++ordinal) ? "" : reader.GetString(ordinal),
                !reader.IsDBNull(++ordinal) && reader.GetBoolean(ordinal),
                !reader.IsDBNull(++ordinal) && reader.GetBoolean(ordinal),
                !reader.IsDBNull(++ordinal) && reader.GetBoolean(ordinal),
                !reader.IsDBNull(++ordinal) && reader.GetBoolean(ordinal),
                !reader.IsDBNull(++ordinal) && reader.GetBoolean(ordinal),
                !reader.IsDBNull(++ordinal) && reader.GetBoolean(ordinal),
                !reader.IsDBNull(++ordinal) && reader.GetBoolean(ordinal),
                !reader.IsDBNull(++ordinal) && reader.GetBoolean(ordinal),
                reader.IsDBNull(++ordinal) ? "" : reader.GetString(ordinal),
                reader.IsDBNull(++ordinal) ? "" : reader.GetString(ordinal),
                reader.IsDBNull(++ordinal) ? 0 : reader.GetInt32(ordinal),
                reader.IsDBNull(++ordinal) ? "" : reader.GetString(ordinal),
                !reader.IsDBNull(++ordinal) && reader.GetBoolean(ordinal),
                !reader.IsDBNull(++ordinal) && reader.GetBoolean(ordinal),
                reader.IsDBNull(++ordinal) ? null : reader.GetBoolean(ordinal)));
            capturedAt ??= reader.GetDateTime(DatabaseConfigCaptureTimeOrdinal);
        }

        return new LatestSnapshot<DatabaseConfigReadRow>(capturedAt, rows);
    }

    /// <summary>
    /// #5245: the rows of <paramref name="rows"/> whose database is one of <paramref name="databases"/>
    /// (<see cref="DatabaseFilter.All"/> keeps every row). Filters in C# over the latest snapshot with
    /// <see cref="StringComparison.OrdinalIgnoreCase"/>. The caller tests the unfiltered snapshot for "nothing collected" first,
    /// so a filter that matches nothing is a quiet answer, never "unavailable".
    /// </summary>
    public static List<DatabaseConfigReadRow> FilterToDatabases(IEnumerable<DatabaseConfigReadRow> rows, DatabaseFilter databases)
    {
        if (databases.IsAll)
        {
            return rows.ToList();
        }

        var chosen = databases.Names;
        return rows
            .Where(r => chosen.Any(name => r.DatabaseName.Equals(name, StringComparison.OrdinalIgnoreCase)))
            .ToList();
    }

    /* ─────────────────────────── trace flags (DBCC TRACESTATUS) ─────────────────────────── */

    public sealed record TraceFlagReadRow(int TraceFlag, bool Status, bool IsGlobal, bool IsSession);

    /// <summary>Latest trace-flags snapshot for one server, the viewer's <c>TraceFlagsSql</c> plus the trailing
    /// <c>capture_time</c> (#3541 A10). $1 server_id. A row exists only while a flag is enabled.
    ///
    /// <para>#3999: anchored on the collector's newest successful run, not the newest row. A capture with every flag off writes
    /// zero rows (<c>DBCC TRACESTATUS(-1)</c> lists only flags that are on), so <c>capture_time = MAX(capture_time)</c> would fall
    /// back to an older capture with a flag still on. The second <c>AND</c> checks the row count of the newest SUCCESS in
    /// <c>v_collection_log</c>. Timestamps cannot decide it: the service stamps the log row when the run ends and Lite when it
    /// starts. No SUCCESS row, or a NULL count, keeps the plain reading.</para>
    /// </summary>
    public const string TraceFlagsSql = """
        SELECT trace_flag, status, is_global, is_session, capture_time
        FROM v_trace_flags
        WHERE server_id = $1
        AND   capture_time = (SELECT MAX(capture_time) FROM v_trace_flags WHERE server_id = $1)
        AND   COALESCE(
                  (SELECT rows_collected FROM v_collection_log
                   WHERE server_id = $1 AND collector_name = 'trace_flags' AND status = 'SUCCESS'
                   ORDER BY collection_time DESC NULLS LAST
                   LIMIT 1),
                  1) > 0
        ORDER BY trace_flag
        """;

    public static async Task<LatestSnapshot<TraceFlagReadRow>> GetLatestTraceFlagsAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        var rows = new List<TraceFlagReadRow>();
        DateTime? capturedAt = null;
        await using var command = postgres.CreateCommand(TraceFlagsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new TraceFlagReadRow(
                reader.IsDBNull(0) ? 0 : reader.GetInt32(0),
                !reader.IsDBNull(1) && reader.GetBoolean(1),
                !reader.IsDBNull(2) && reader.GetBoolean(2),
                !reader.IsDBNull(3) && reader.GetBoolean(3)));
            capturedAt ??= reader.GetDateTime(4);
        }

        return new LatestSnapshot<TraceFlagReadRow>(capturedAt, rows);
    }
}
