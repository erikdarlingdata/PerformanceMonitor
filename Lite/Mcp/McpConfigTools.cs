using System.ComponentModel;
using System.Text.Json;
using ModelContextProtocol.Server;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitorLite.Mcp;

[McpServerToolType]
public sealed class McpConfigTools
{
    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [McpServerTool(Name = "get_server_config"), Description("Gets the current SQL Server instance configuration (sys.configurations). Shows all sp_configure settings with configured and in-use values. Useful for checking CTFP, MAXDOP, max memory, and other instance-level settings right now (unlike get_server_config_changes, which shows only what changed between snapshots). LATEST IS A TIME: configuration is captured when the collector connects and then on its schedule (hourly by default), so 'current' here means 'as of the newest capture' - captured_at is that instant. A setting changed by someone else shows up on the next capture, so on the default hourly schedule a value can be up to about an hour old while the monitor stays connected, longer if the collector's schedule was changed.")]
    public static async Task<string> GetServerConfig(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var rows = await dataService.GetLatestServerConfigAsync(resolved.ServerId);
            if (rows.Count == 0)
                return await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "server_config", awsRdsKind: AwsRdsKind.None)
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "server_config")
                    ?? McpHelpers.Status(
                        "unavailable",
                        $"No server configuration data available for {resolved.DisplayName}. The config collector may not have run yet. Check get_collection_health for {resolved.DisplayName} to see if the collector is failing or still waiting for its first run.");

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                /* #3541 A10: the connect-time capture this "current" configuration is as of. */
                captured_at = McpHelpers.FormatUtcInstant(rows[0].CaptureTime),
                setting_count = rows.Count,
                settings = rows.Select(r => new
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
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_server_config", ex);
        }
    }

    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [McpServerTool(Name = "get_database_config"), Description("Gets database-level configuration for all databases (sys.databases). Shows recovery model, RCSI, auto-shrink, auto-close, Query Store, compatibility level, page verify, and other settings. Critical for identifying misconfigured databases. LATEST IS A TIME: captured when the collector connects, not on a schedule - captured_at is the instant these settings are as of, and a database created or altered since is not reflected until the next connect.")]
    public static async Task<string> GetDatabaseConfig(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Filter to a specific database. Omit for all databases.")] string? database_name = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var rows = await dataService.GetLatestDatabaseConfigAsync(resolved.ServerId);
            if (rows.Count == 0)
                return await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "database_config")
                    /* #10204: the collector's newest run recorded a named skip: that is the answer. Darling's twin. */
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "database_config")
                    ?? McpHelpers.Status(
                        "unavailable",
                        "No database configuration data available. The config collector may not have run yet.");

            IEnumerable<DatabaseConfigRow> filtered = rows;
            if (!string.IsNullOrWhiteSpace(database_name))
                filtered = filtered.Where(r => r.DatabaseName.Equals(database_name, StringComparison.OrdinalIgnoreCase));

            /* Taken from the unfiltered snapshot, so a database_name that matches nothing still says when. */
            var capturedAt = rows[0].CaptureTime;

            var result = filtered.Select(r => new
            {
                database_name = r.DatabaseName,
                state = r.StateDesc,
                compatibility_level = r.CompatibilityLevel,
                recovery_model = r.RecoveryModel,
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
                accelerated_database_recovery = r.IsAcceleratedDatabaseRecoveryOn,
                optimized_locking = r.IsOptimizedLockingOn,
                log_reuse_wait = r.LogReuseWaitDesc
            }).ToList();

            /* A filter that matched nothing in a snapshot that does hold databases: say why, once. The shape and status stay as they were. */
            if (result.Count == 0)
            {
                return JsonSerializer.Serialize(new
                {
                    server = resolved.DisplayName,
                    captured_at = McpHelpers.FormatUtcInstant(capturedAt),
                    database_count = result.Count,
                    databases = result,
                    note = McpHelpers.DatabaseConfigFilterMissNote
                }, McpHelpers.JsonOptions);
            }

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                captured_at = McpHelpers.FormatUtcInstant(capturedAt),
                database_count = result.Count,
                databases = result
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_database_config", ex);
        }
    }

    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [McpServerTool(Name = "get_database_scoped_config"), Description("Gets database-scoped configuration settings (sys.database_scoped_configurations). Shows MAXDOP, legacy CE, parameter sniffing, and other per-database settings. LATEST IS A TIME: captured when the collector connects, not on a schedule - captured_at is the instant these settings are as of. A reply over the 32,768-byte response budget keeps whole databases in name order and leaves the last ones off: budget_truncated is true with a budget_note saying how many of how many databases fit and the first one left off (pass database_name to read it).")]
    public static async Task<string> GetDatabaseScopedConfig(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Filter to a specific database. Omit for all databases.")] string? database_name = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var rows = await dataService.GetLatestDatabaseScopedConfigAsync(resolved.ServerId);
            if (rows.Count == 0)
                return await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "database_scoped_config")
                    /* #10204: the collector's newest run recorded a named skip: that is the answer. Darling's twin. */
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "database_scoped_config")
                    ?? McpHelpers.Status(
                        "unavailable",
                        "No database-scoped configuration data available. The config collector may not have run yet.");

            IEnumerable<DatabaseScopedConfigRow> filtered = rows;
            if (!string.IsNullOrWhiteSpace(database_name))
                filtered = filtered.Where(r => r.DatabaseName.Equals(database_name, StringComparison.OrdinalIgnoreCase));

            var capturedAt = rows[0].CaptureTime;

            var grouped = filtered
                .GroupBy(r => r.DatabaseName)
                .Select(g => new
                {
                    database_name = g.Key,
                    settings = g.Select(r => new
                    {
                        name = r.ConfigurationName,
                        value = r.Value,
                        value_for_secondary = string.IsNullOrEmpty(r.ValueForSecondary) ? null : r.ValueForSecondary
                    })
                }).ToList();

            var scopedReply = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                captured_at = McpHelpers.FormatUtcInstant(capturedAt),
                database_count = grouped.Count,
                databases = grouped
            }, McpHelpers.JsonOptions);

            /* #11243: a server with many databases ran past the 32,768-byte response budget with no word of it. Whole databases are kept in
               name order, the last ones are left off, and the reply says so (budget_truncated, budget_note with how many of how many fit and
               the first database left off, which database_name reads). database_count is the databases returned. Darling's twin. */
            return McpResponseBudget.CapArrayInReply(
                scopedReply, "databases", "databases in name order, the last ones left off", "databases",
                kept => ScopedConfigBudgetCutRemedy(grouped[kept].database_name),
                "budget_truncated", "budget_note", McpResponseBudget.DefaultBytes, onKept: (node, kept) => node["database_count"] = kept);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_database_scoped_config", ex);
        }
    }

    /// <summary>
    /// #11243: the way to the databases a budget cut left off the end of <c>get_database_scoped_config</c>, a whole sentence for
    /// <see cref="McpResponseBudget.CapArrayInReply"/>: the first database left off, and <c>database_name</c> to read one database's settings.
    /// Whole databases are kept in name order, so the databases after the last one returned are the ones left off.
    /// </summary>
    internal static string ScopedConfigBudgetCutRemedy(string firstLeftOff) =>
        $"The last databases were left off and the first one left off is {firstLeftOff}. Pass database_name to read one database's settings.";

    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [McpServerTool(Name = "get_query_store_health"), Description("Per-database Query Store health: actual/desired state (desired READ_WRITE, actual READ_ONLY = the storage-cap failure). query_capture_mode (churn knob): ALL (2016/17 default) churns most; AUTO (2019+ default) skips minor ones; CUSTOM tunes AUTO; NONE stops new capture. wait_stats_capture_mode: ON default, OFF empties per-query waits. null on either: pre-rung row, or pre-2017 engine for wait_stats - never OFF. No verdict rendered. No rows = unavailable or not_collected; an unmatched database_name gives database_count 0. LATEST IS A TIME: captured_at is the newest hourly capture. <<GUIDE>> Gets per-database Query Store health (sys.database_query_store_options): actual vs desired state, readonly_reason (decoded), storage used vs cap, cleanup mode and thresholds, the runtime-stats interval length, and (the two trailing fields on every row) query_capture_mode and wait_stats_capture_mode. The classic silent failure is desired READ_WRITE with actual READ_ONLY after the storage cap hit: check this when Query Store data looks stale or missing. CAPTURE MODE IS THE PLAN-CHURN KNOB: query_capture_mode is the one option on this row that names a plan-churn factory. ALL captures every query the engine compiles, one-off ad hoc statements included, on an ad hoc workload each distinct text is a new query with a new plan, so the store fills toward max_storage_size_mb, size-based cleanup cycles, and the READ_ONLY cap hit that readonly_reason decodes follows; ALL was the engine default on SQL Server 2016 and 2017. AUTO skips insignificant queries (the engine's own thresholds over a day: fewer than 30 executions, under 1 s of compile CPU and under 100 ms of execution CPU) and has been the default since SQL Server 2019 and on Azure SQL Database. CUSTOM (2019+) is AUTO with operator-set thresholds: the capture_policy_* knobs, which this row does not collect, so CUSTOM here says the thresholds were tuned, not to what. NONE stops capturing NEW queries while the store keeps collecting compile and runtime statistics for the ones it already holds. wait_stats_capture_mode ON (the default) records per-plan wait statistics into every runtime-stats interval, at a per-execution bookkeeping cost and more store bytes per interval; OFF saves both and leaves the store's per-query wait view empty. Both are the DMV's *_desc spelling verbatim. null means the row was written by a build that did not record it or, for wait_stats_capture_mode, the engine is older than SQL Server 2017 (the column does not exist there), never OFF. Consumed by the Viewer's Query Store grid and, next, on Darling, by get_query_store_clutter as its churn × ALL 'switch to AUTO' arm; this tool reports the modes and renders no verdict on them. Collected hourly by default; OFF is recorded as OFF (an absent database means not collected, never off). LATEST IS A TIME: this is the newest hourly capture, and captured_at is its instant.")]
    public static async Task<string> GetQueryStoreHealth(
        LocalDataService dataService,
        ServerManager serverManager,
        McpCollectorRunTimes runTimes,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Filter to a specific database. Omit for all databases.")] string? database_name = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            /* The interval the query_store_health collector is scheduled at on the server, the shipped one when the schedules cannot say. */
            var healthIntervalMinutes = runTimes.CollectorIntervalMinutes(resolved.ServerId, "query_store_health")
                ?? PerformanceMonitor.Collectors.CollectorScheduleDefaults.All["query_store_health"].FrequencyMinutes;
            var rows = await dataService.GetLatestQueryStoreHealthAsync(resolved.ServerId);
            if (rows.Count == 0)
                return await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "query_store_health")
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "query_store_health")
                    ?? McpHelpers.Status(
                        "unavailable",
                        QueryStoreSnapshotStaleness.NoCaptureMessage("query_store_health", healthIntervalMinutes));

            /* #7584: the on-prem health capture always holds a tempdb row, so on a readable secondary the read is never empty and the
               miss path above never runs. A capture of only tempdb has no database Query Store is read for, so it gets the same
               readable-secondary answer; a server that is not one answers null here and keeps showing the rows as before. */
            if (rows.All(r => string.Equals(r.DatabaseName, "tempdb", StringComparison.OrdinalIgnoreCase))
                && await McpRuntimePrecondition.QueryStoreReadableSecondaryStatusAsync(dataService, resolved.ServerId, resolved.DisplayName) is { } secondaryStatus)
                return secondaryStatus;

            IEnumerable<QueryStoreHealthRow> filtered = rows;
            if (!string.IsNullOrWhiteSpace(database_name))
                filtered = filtered.Where(r => r.DatabaseName.Equals(database_name, StringComparison.OrdinalIgnoreCase));

            var capturedAt = rows[0].CaptureTime;

            var result = filtered.Select(r => new
            {
                database_name = r.DatabaseName,
                actual_state = r.ActualState,
                desired_state = r.DesiredState,
                /* The condition this collector exists to surface, pre-folded so a client cannot miss it. */
                state_matches_desired = string.Equals(r.ActualState, r.DesiredState, StringComparison.OrdinalIgnoreCase),
                readonly_reason = r.ReadonlyReason,
                readonly_reason_decoded = QueryStoreReadonlyReason.DecodeWithState(r.ActualState, r.ReadonlyReason) is { Length: > 0 } decoded ? decoded : null,
                current_storage_size_mb = r.CurrentStorageMb,
                max_storage_size_mb = r.MaxStorageMb,
                pct_of_cap = r.MaxStorageMb > 0 ? Math.Round(100.0 * r.CurrentStorageMb / r.MaxStorageMb, 1) : (double?)null,
                size_based_cleanup_mode = string.IsNullOrEmpty(r.SizeBasedCleanupMode) ? null : r.SizeBasedCleanupMode,
                stale_query_threshold_days = r.StaleQueryThresholdDays,
                max_plans_per_query = r.MaxPlansPerQuery,
                interval_length_minutes = r.IntervalLengthMinutes,
                /* v64 (#3796): the two capture modes, TRAILING and in the collector's order, so a client that
                   indexed the row by position before the rung still finds its ten fields where they were. The
                   DMV's *_desc spelling verbatim, and null is published as null rather than coalesced: it is
                   the pre-rung row or the 2016 engine (wait stats), a real state the description spells out,
                   and the same key shape both SKUs emit. No verdict on the value — that is #3797's. */
                query_capture_mode = r.QueryCaptureMode,
                wait_stats_capture_mode = r.WaitStatsCaptureMode,
            }).ToList();

            /* A snapshot that predates a role change passes the tempdb-only check above, so a readable secondary's reason rides on
               every data answer, with the capture's age when it is older than a few hourly cycles. */
            var secondaryNote = await McpRuntimePrecondition.QueryStoreReadableSecondaryMessageAsync(dataService, resolved.ServerId, resolved.DisplayName);
            var staleNote = QueryStoreSnapshotStaleness.Note(
                DateTime.SpecifyKind(capturedAt, DateTimeKind.Utc), DateTime.UtcNow, "query_store_health",
                runTimes.IsCollectorEnabled(resolved.ServerId, "query_store_health") ?? true,
                healthIntervalMinutes);
            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                captured_at = McpHelpers.FormatUtcInstant(capturedAt),
                note = QueryStoreSnapshotStaleness.Join(secondaryNote, staleNote),
                database_count = result.Count,
                databases = result
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_query_store_health", ex);
        }
    }

    /// <summary>#5633 item 19: the empty answer of get_trace_flags. A successful trace_flags run that stored nothing says no flag is enabled as of
    /// that run; with no successful run it answers unavailable, because nobody has looked yet (#7459).</summary>
    internal static string EmptyTraceFlagsStatus(CollectorRunFacts runFacts)
    {
        var (status, message) = runFacts.TraceFlagsEmpty();
        return McpHelpers.Status(status, message);
    }

    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [McpServerTool(Name = "get_trace_flags"), Description("Gets active trace flags on the SQL Server instance. Shows flag number, enabled status, and whether the flag is global or session-scoped. LATEST IS A TIME: captured when the collector connects, not on a schedule - captured_at is the instant these flags are as of; a flag turned on or off since is not reflected until the next connect.")]
    public static async Task<string> GetTraceFlags(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var rows = await dataService.GetLatestTraceFlagsAsync(resolved.ServerId);
            if (rows.Count == 0)
                return await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "trace_flags", awsRdsKind: AwsRdsKind.None)
                    /* #10204: the collector's newest run recorded a named skip: that is the answer. Darling's twin. */
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "trace_flags")
                    ?? EmptyTraceFlagsStatus(await dataService.GetCollectorRunFactsAsync(resolved.ServerId, "trace_flags"));

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                captured_at = McpHelpers.FormatUtcInstant(rows[0].CaptureTime),
                trace_flag_count = rows.Count,
                trace_flags = rows.Select(r => new
                {
                    trace_flag = r.TraceFlag,
                    enabled = r.Status,
                    is_global = r.IsGlobal,
                    is_session = r.IsSession
                })
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_trace_flags", ex);
        }
    }
}
