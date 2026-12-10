/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The current-config snapshot MCP tools — get_server_config, get_database_config, get_trace_flags — served
/// over Darling's Postgres store, the same names Lite exposes. Where the sibling
/// <see cref="DarlingMcpConfigHistoryTools"/> diffs config snapshots into a CHANGE history (empty on a stable
/// server), these answer "what is it set to RIGHT NOW" — the most recent capture per server, via the
/// <see cref="DarlingCurrentConfigReader"/> latest-snapshot reads (<c>MAX(capture_time)</c> over the config
/// passthrough views). All STORED reads (no live monitored-server hit); each tool body mirrors Lite's
/// <c>McpConfigTools</c> field-for-field so an MCP client sees one consistent product across the SKUs.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpConfigTools
{
    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_server_config"), Description("Gets the current SQL Server instance configuration (sys.configurations). Shows all sp_configure settings with configured and in-use values. Useful for checking CTFP, MAXDOP, max memory, and other instance-level settings right now (unlike get_server_config_changes, which shows only what changed between captures). LATEST IS A TIME: the configuration is checked hourly by default and written when it changes or the newest capture is a day old, and a daily or slower schedule (a run time, a frequency of a day or more, or on-load only) writes every successful run, so 'current' here means 'as of the last capture' - captured_at is that instant, and it can be up to a day old (more on a slower schedule) while nothing has changed.")]
    public static async Task<string> GetServerConfig(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var snapshot = await DarlingCurrentConfigReader.GetLatestServerConfigAsync(postgres, resolved.ServerId, cancellationToken);
            if (snapshot.IsEmpty)
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "server_config", cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "server_config", cancellationToken)
                    ?? McpHelpers.Status(
                        "unavailable",
                        $"No server configuration data available for {resolved.DisplayName}. The config collector may not have run yet. Check get_collection_health for {resolved.DisplayName} to see if the collector is failing or still waiting for its first run.");

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                /* #3541 A10: the connect-time capture this "current" configuration is as of. */
                captured_at = McpHelpers.FormatUtcInstant(snapshot.CapturedAt!.Value),
                setting_count = snapshot.Count,
                settings = snapshot.Rows.Select(r => new
                {
                    name = r.ConfigurationName,
                    value_configured = r.ValueConfigured,
                    value_in_use = r.ValueInUse,
                    values_match = r.ValuesMatch,
                    is_dynamic = r.IsDynamic,
                    is_advanced = r.IsAdvanced
                })
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_server_config", ex);
        }
    }

    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_database_config"), Description("Gets database-level configuration for all databases (sys.databases). Shows recovery model, RCSI, auto-shrink, auto-close, Query Store, compatibility level, page verify, and other settings. Critical for identifying misconfigured databases. LATEST IS A TIME: captured when the collector connects, not on a schedule - captured_at is the instant these settings are as of, and a database created or altered since is not reflected until the next connect.")]
    public static Task<string> GetDatabaseConfig(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Filter to a specific database. Omit for all databases.")] string? database_name = null,
        CancellationToken cancellationToken = default) =>
        GetDatabaseConfig(postgres, server_name, DatabaseFilter.One(database_name), cancellationToken);

    /// <summary>
    /// The same read over a SET of databases (#5245). The MCP tool passes <see cref="DatabaseFilter.One"/> of its one
    /// <c>database_name</c> and the web route passes the repeated keys (#5244). <b>A whitespace-only name now means every database</b>
    /// (it used to filter to nothing); any other name is matched as before, ignoring case, and a list matches any name in it.
    /// "Nothing collected" is judged on the whole snapshot, before the filter.
    /// </summary>
    internal static async Task<string> GetDatabaseConfig(
        NpgsqlDataSource postgres,
        string? server_name,
        DatabaseFilter databases,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var snapshot = await DarlingCurrentConfigReader.GetLatestDatabaseConfigAsync(postgres, resolved.ServerId, cancellationToken);
            if (snapshot.IsEmpty)
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "database_config", cancellationToken)
                    /* #10204: the collector's newest run recorded a named skip: that is the answer. Lite's twin. */
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "database_config", cancellationToken)
                    ?? McpHelpers.Status(
                        "unavailable",
                        "No database configuration data available. The config collector may not have run yet.");

            var filtered = DarlingCurrentConfigReader.FilterToDatabases(snapshot.Rows, databases);

            var result = filtered.Select(r => new
            {
                database_name = r.DatabaseName,
                state = r.StateDesc,
                compatibility_level = r.CompatibilityLevel,
                collation = r.CollationName,
                recovery_model = r.RecoveryModel,
                read_only = r.IsReadOnly,
                rcsi = r.IsRcsiOn,
                snapshot_isolation = r.SnapshotIsolationState,
                auto_close = r.IsAutoCloseOn,
                auto_shrink = r.IsAutoShrinkOn,
                auto_create_stats = r.IsAutoCreateStatsOn,
                auto_update_stats = r.IsAutoUpdateStatsOn,
                auto_update_stats_async = r.IsAutoUpdateStatsAsyncOn,
                query_store = r.IsQueryStoreOn,
                page_verify = r.PageVerifyOption,
                parameterization_forced = r.IsParameterizationForced,
                delayed_durability = r.DelayedDurability,
                target_recovery_time_seconds = r.TargetRecoveryTimeSeconds,
                encrypted = r.IsEncrypted,
                trustworthy = r.IsTrustworthyOn,
                db_chaining = r.IsDbChainingOn,
                broker_enabled = r.IsBrokerEnabled,
                cdc_enabled = r.IsCdcEnabled,
                mixed_page_allocation = r.IsMixedPageAllocationOn,
                accelerated_database_recovery = r.IsAcceleratedDatabaseRecoveryOn,
                memory_optimized = r.IsMemoryOptimizedEnabled,
                optimized_locking = r.IsOptimizedLockingOn,
                log_reuse_wait = r.LogReuseWaitDesc
            }).ToList();

            /* A filter that matched nothing in a snapshot that does hold databases: say why, once. The shape and status stay as they were. */
            if (result.Count == 0)
            {
                return JsonSerializer.Serialize(new
                {
                    server = resolved.DisplayName,
                    captured_at = McpHelpers.FormatUtcInstant(snapshot.CapturedAt!.Value),
                    database_count = result.Count,
                    databases = result,
                    note = McpHelpers.DatabaseConfigFilterMissNote
                }, McpHelpers.JsonOptions);
            }

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                captured_at = McpHelpers.FormatUtcInstant(snapshot.CapturedAt!.Value),
                database_count = result.Count,
                databases = result
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_database_config", ex);
        }
    }

    /// <summary>#5633 item 19: the empty answer of <c>get_trace_flags</c>. A successful trace_flags run that stored nothing says no flag is
    /// enabled as of that run; with no successful run it answers unavailable, because nobody has looked yet (#7459).</summary>
    internal static string EmptyTraceFlagsStatus(CollectorRunFacts runFacts)
    {
        var (status, message) = runFacts.TraceFlagsEmpty();
        return McpHelpers.Status(status, message);
    }

    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_trace_flags"), Description("Gets active trace flags on the SQL Server instance. Shows flag number, enabled status, and whether the flag is global or session-scoped. LATEST IS A TIME: captured when the collector connects, not on a schedule - captured_at is the instant these flags are as of; a flag turned on or off since is not reflected until the next connect.")]
    public static async Task<string> GetTraceFlags(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var snapshot = await DarlingCurrentConfigReader.GetLatestTraceFlagsAsync(postgres, resolved.ServerId, cancellationToken);
            if (snapshot.IsEmpty)
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "trace_flags", cancellationToken)
                    /* #10204: the collector's newest run recorded a named skip: that is the answer. Lite's twin. */
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "trace_flags", cancellationToken)
                    ?? EmptyTraceFlagsStatus(await DarlingCollectorRunFactsReader.ReadAsync(postgres, resolved.ServerId, "trace_flags", null, null, cancellationToken));

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                captured_at = McpHelpers.FormatUtcInstant(snapshot.CapturedAt!.Value),
                trace_flag_count = snapshot.Count,
                trace_flags = snapshot.Rows.Select(r => new
                {
                    trace_flag = r.TraceFlag,
                    enabled = r.Status,
                    is_global = r.IsGlobal,
                    is_session = r.IsSession
                })
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_trace_flags", ex);
        }
    }
}
