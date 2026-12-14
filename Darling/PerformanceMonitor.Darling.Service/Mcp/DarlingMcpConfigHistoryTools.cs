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
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The config / trace-flag diagnostic-depth MCP tools — get_server_config_changes,
/// get_database_config_changes, get_trace_flag_changes (the Dashboard's change-history names) and the two
/// Lite latest-snapshot names, get_database_scoped_config and get_query_store_health — served over Darling's
/// Postgres store. The three change tools diff the store's append-only config snapshots (the Dashboard reads
/// pre-materialized <c>report.*_changes</c> tables that Darling does not have, so Darling computes the diff
/// from the raw snapshot history via <see cref="DarlingConfigHistoryReader"/>); the latest-snapshot tools
/// port Lite's over the viewer's reads. All are STORED reads (no live monitored-server hit).
///
/// <para>
/// Each change tool's Description states the two honest caveats plainly (they are NOT silently dropped):
/// (1) server configuration (<c>server_config</c>) is checked on its collector schedule, hourly by default or at a set run time,
/// so a change shows at the next run that sees it, while database configuration and trace flags are captured ON CONNECT, so
/// their change granularity equals the connect/restart cadence and a stable deployment may show no changes until the next
/// connect; (2) the tools emit only the values Darling
/// collects — the Dashboard's <c>requires_restart</c> / <c>description</c> / <c>setting_type</c> /
/// generated <c>change_description</c> enrichment is not collected here and is omitted.
/// </para>
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpConfigHistoryTools
{
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_server_config_changes"), Description("Gets server configuration change history by diffing sp_configure (sys.configurations) snapshots. Shows which settings changed and their old vs new configured/in-use values. NOTE: the configuration is checked hourly by default, and a check stores a capture when a setting changed or the newest capture is a day old. A daily or slower schedule (a run time, a frequency of a day or more, or on-load only) stores every successful run. Either way a change shows at the next run that sees it and needs at least two captures. requires_restart and the setting description are not collected and are omitted.")]
    public static async Task<string> GetServerConfigChanges(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 168 (7 days).")] int hours_back = 168,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        try
        {
            var windowEndNaive = NaiveUtc(windowEnd);
            var windowStart = windowEndNaive.AddHours(-hours_back);
            var snapshots = await DarlingConfigHistoryReader.GetServerConfigSnapshotsAsync(postgres, resolved.ServerId, cancellationToken);
            /* Unanchored, the tool still reads the full history and only lower-bounds — see UpperEdge, which
               keeps DateTime.MaxValue as the (no-op) upper edge so the shared both-edges diff reproduces the
               prior behaviour exactly. An as_of anchor is what closes the upper edge. */
            /* #11030: the hourly checks that stored nothing saw the old value still in place, so previous_capture_time is the newest of them
               before the change, the same start the analysis finding and the change watch use. */
            var noChangeRuns = await DarlingCollectorRunFactsReader.ReadEmptyServerConfigRunsAsync(postgres, resolved.ServerId, windowStart, windowEndNaive, cancellationToken);
            var changes = ConfigChangeDiff.DiffServerConfigChanges(snapshots, noChangeRuns, windowStart, UpperEdge(as_of, windowEndNaive));
            if (changes.Count == 0)
            {
                /* Decide not_collected first: it carries no notice, so probing before it would throw the probe away. */
                var notCollected = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "server_config", cancellationToken)
                    /* #10250: the collector's newest run recorded a named skip: that is the answer. Lite's twin. */
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "server_config", cancellationToken);
                if (notCollected is not null)
                {
                    return notCollected;
                }

                var emptyNotice = await ReadNoticeAsync(postgres, "server_config", resolved.ServerName, windowStart, windowEndNaive, emptyAnswer: true, logger, cancellationToken);
                var captures = DistinctCaptures(snapshots.Select(s => s.CaptureTime), UpperEdge(as_of, windowEndNaive));
                /* #7167: an offline server's empty window answers unavailable, as the get_pg_* reads do. */
                /* #10250: a collector with no run ever logged looked at nothing, so the empty answer is unavailable (an offline server keeps its offline
                   answer). Lite's twin. */
                var answer = await DarlingRuntimePrecondition.NeverRanAsync(postgres, resolved.ServerId, resolved.DisplayName, "server_config",
                    await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, NoChanges(resolved.DisplayName, hours_back, captures, emptyNotice, serverConfig: true), cancellationToken, windowStart), cancellationToken);
                /* #11044: with no capture stored, runs that all timed out or failed read nothing from the server, so that is unavailable too. */
                return captures == 0
                    ? await DarlingRuntimePrecondition.NoRunSucceededAsync(postgres, resolved.ServerId, resolved.DisplayName, "server_config", answer, cancellationToken)
                    : answer;
            }

            var notice = await ReadNoticeAsync(postgres, "server_config", resolved.ServerName, windowStart, windowEndNaive, emptyAnswer: false, logger, cancellationToken);
            var result = changes.Select(c => new
            {
                change_time = McpHelpers.FormatUtcInstant(c.ChangeTime),
                configuration_name = c.ConfigurationName,
                old_value_configured = c.OldValueConfigured,
                new_value_configured = c.NewValueConfigured,
                old_value_in_use = c.OldValueInUse,
                new_value_in_use = c.NewValueInUse,
                is_dynamic = c.IsDynamic,
                is_advanced = c.IsAdvanced,
                /* #7662: change_time is the first capture that held the new value; the change happened after this one. */
                previous_capture_time = McpHelpers.FormatUtcInstant(c.PreviousCaptureTime)
            });

            var json = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: the window floor, always present on a data answer. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                change_count = changes.Count,
                changes = result
            }, McpHelpers.JsonOptions);

            /* A failed probe costs the notice, never the changes (see DarlingMcpWindowNotice.ReadAsync). */
            return notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_server_config_changes", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_database_config_changes"), Description("Gets database configuration change history by diffing sys.databases snapshots. Shows which database settings changed (recovery model, RCSI, compatibility level, etc.) with old and new values; setting_name is the underlying column name. log_reuse_wait_desc is the engine's live reason the log cannot truncate, not a setting, so its flips are listed apart in status_changes and never in changes. NOTE: this edition captures config on server connect (not on a fixed schedule), so changes are detected between connect snapshots and need at least two; the setting category/description narrative is not collected and is omitted.")]
    public static Task<string> GetDatabaseConfigChanges(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 168 (7 days).")] int hours_back = 168,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
        => GetDatabaseConfigChanges(postgres, server_name, hours_back, DatabaseFilter.One(database_name), as_of, logger, cancellationToken);

    /// <summary>
    /// #5245: the get_database_config_changes read over a LIST of databases. The MCP tool passes
    /// <c>DatabaseFilter.One(database_name)</c> (blank is every database) and the web route the repeated keys (#5244); every answer
    /// shape echoes <c>database_name</c> (the name for one database, "the chosen databases" for two or more, null for all). The snapshots are filtered in SQL, so the diff, the
    /// window notice and the not_collected check are unchanged, and the only one-name consumer is the empty answer, which
    /// says which databases it looked at (<see cref="DatabaseScopeText"/>) instead of claiming the SERVER has too few captures.
    /// </summary>
    internal static async Task<string> GetDatabaseConfigChanges(
        NpgsqlDataSource postgres,
        string? server_name,
        int hours_back,
        DatabaseFilter databases,
        string? as_of,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        try
        {
            var windowEndNaive = NaiveUtc(windowEnd);
            var windowStart = windowEndNaive.AddHours(-hours_back);
            var snapshots = await DarlingConfigHistoryReader.GetDatabaseConfigSnapshotsAsync(postgres, resolved.ServerId, databases, cancellationToken);
            var windowEndEdge = UpperEdge(as_of, windowEndNaive);
            var diffed = ConfigChangeDiff.DiffDatabaseConfigChanges(snapshots, windowStart, windowEndEdge);
            /* #7662: a state_desc change takes the minute database_states first saw the new state, not the next config snapshot. A row
               dated back out of the window is not a change of the window, so it is dropped from the list and the counts. */
            var allChanges = ConfigChangeDiff.ApplyDatabaseStateTimes(
                diffed,
                await DatabaseStateReadings.ReadAsync(postgres, resolved.ServerId, diffed, McpCommandDeadlines.ReadSeconds, cancellationToken),
                windowStart, windowEndEdge);
            /* #7416 item 2: log_reuse_wait_desc is the engine's live reason the log cannot truncate, not a setting. It is reported apart in
               status_changes so the history is kept without calling it a configuration change. */
            var changes = allChanges.Where(c => ConfigChangeAttribution.IsAttributableDatabaseSetting(c.SettingName)).ToList();
            var statusChanges = allChanges.Where(c => !ConfigChangeAttribution.IsAttributableDatabaseSetting(c.SettingName)).ToList();
            if (allChanges.Count == 0)
            {
                /* Decide not_collected first: it carries no notice, so probing before it would throw the probe away. */
                var notCollected = McpHelpers.WithDatabase(
                    await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "database_config", cancellationToken)
                    /* #10204: the collector's newest run recorded a named skip: that is the answer. Lite's twin. */
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "database_config", cancellationToken),
                    databases.Describe());
                if (notCollected is not null)
                {
                    return notCollected;
                }

                var emptyNotice = await ReadNoticeAsync(postgres, "database_config", resolved.ServerName, windowStart, windowEndNaive, emptyAnswer: true, logger, cancellationToken);
                /* #10250: a collector with no run ever logged looked at nothing, so the empty answer is unavailable (an offline server keeps its offline
                   answer). Lite's twin. */
                return await DarlingRuntimePrecondition.NeverRanAsync(postgres, resolved.ServerId, resolved.DisplayName, "database_config",
                    await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, McpHelpers.WithDatabase(
                    NoChanges(resolved.DisplayName, hours_back, DistinctCaptures(snapshots.Select(s => s.CaptureTime), UpperEdge(as_of, windowEndNaive)), emptyNotice, DatabaseScopeText(databases)),
                    databases.Describe())!, cancellationToken, windowStart), cancellationToken);
            }

            var notice = await ReadNoticeAsync(postgres, "database_config", resolved.ServerName, windowStart, windowEndNaive, emptyAnswer: false, logger, cancellationToken);
            var result = changes.Select(c => new
            {
                change_time = McpHelpers.FormatUtcInstant(c.ChangeTime),
                database_name = c.DatabaseName,
                setting_name = c.SettingName,
                old_value = c.OldValue,
                new_value = c.NewValue,
                previous_capture_time = McpHelpers.FormatUtcInstant(c.PreviousCaptureTime)
            });

            var json = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: the window floor, always present on a data answer. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                database_name = databases.Describe(),
                change_count = changes.Count,
                changes = result,
                status_change_count = statusChanges.Count,
                status_changes = statusChanges.Select(c => new
                {
                    change_time = McpHelpers.FormatUtcInstant(c.ChangeTime),
                    database_name = c.DatabaseName,
                    setting_name = c.SettingName,
                    old_value = c.OldValue,
                    new_value = c.NewValue,
                    previous_capture_time = McpHelpers.FormatUtcInstant(c.PreviousCaptureTime)
                })
            }, McpHelpers.JsonOptions);

            /* A failed probe costs the notice, never the changes (see DarlingMcpWindowNotice.ReadAsync). */
            return notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_database_config_changes", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_trace_flag_changes"), Description("Gets trace flag change history by diffing DBCC TRACESTATUS snapshots. Shows which trace flags were enabled or disabled (change_type), with scope (global/session) and the change time. NOTE: this edition captures config on server connect (not on a fixed schedule), so changes are detected between connect snapshots and need at least two.")]
    public static async Task<string> GetTraceFlagChanges(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 168 (7 days).")] int hours_back = 168,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        try
        {
            var windowEndNaive = NaiveUtc(windowEnd);
            var windowStart = windowEndNaive.AddHours(-hours_back);
            var snapshots = await DarlingConfigHistoryReader.GetTraceFlagSnapshotsAsync(postgres, resolved.ServerId, cancellationToken);
            /* #5633 item 19: a successful run that stored no row is an empty snapshot, so the LAST flag being turned off is a change. */
            var emptyRuns = await DarlingCollectorRunFactsReader.ReadEmptyTraceFlagRunsAsync(postgres, resolved.ServerId, windowStart, windowEndNaive, cancellationToken);
            var changes = ConfigChangeDiff.DiffTraceFlagChanges(snapshots, emptyRuns, windowStart, UpperEdge(as_of, windowEndNaive));
            if (changes.Count == 0)
            {
                /* Decide not_collected first: it carries no notice, so probing before it would throw the probe away. */
                var notCollected = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "trace_flags", cancellationToken)
                    /* #10250: the collector's newest run recorded a named skip: that is the answer. Lite's twin. */
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "trace_flags", cancellationToken);
                if (notCollected is not null)
                {
                    return notCollected;
                }

                var emptyNotice = await ReadNoticeAsync(postgres, "trace_flags", resolved.ServerName, windowStart, windowEndNaive, emptyAnswer: true, logger, cancellationToken);
                /* #5633 item 19: a successful run that stored zero rows IS the collector saying no flag is on; only a collector that has not
                   run (or stored rows) really has "fewer than two snapshots". */
                var runFacts = await DarlingCollectorRunFactsReader.ReadAsync(postgres, resolved.ServerId, "trace_flags", null, windowEndNaive, cancellationToken);
                /* #10250: a collector with no run ever logged looked at nothing, so the empty answer is unavailable (an offline server keeps its offline
                   answer). Lite's twin. */
                return await DarlingRuntimePrecondition.NeverRanAsync(postgres, resolved.ServerId, resolved.DisplayName, "trace_flags",
                    await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, NoTraceFlagChanges(resolved.DisplayName, hours_back, DistinctCaptures(snapshots.Select(s => s.CaptureTime), UpperEdge(as_of, windowEndNaive)), emptyNotice, runFacts), cancellationToken, windowStart), cancellationToken);
            }

            var notice = await ReadNoticeAsync(postgres, "trace_flags", resolved.ServerName, windowStart, windowEndNaive, emptyAnswer: false, logger, cancellationToken);
            var result = changes.Select(c => new
            {
                change_time = McpHelpers.FormatUtcInstant(c.ChangeTime),
                /* #11187: change_time is the first capture that showed the new state; the change happened after this earlier capture. Lite's twin. */
                previous_capture_time = McpHelpers.FormatUtcInstant(c.PreviousCaptureTime),
                trace_flag = c.TraceFlag,
                change_type = c.ChangeType,
                previous_status = c.PreviousStatus,
                new_status = c.NewStatus,
                scope = Scope(c.IsGlobal, c.IsSession),
                is_global = c.IsGlobal,
                is_session = c.IsSession
            });

            var json = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: the window floor, always present on a data answer. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                change_count = changes.Count,
                changes = result
            }, McpHelpers.JsonOptions);

            /* A failed probe costs the notice, never the changes (see DarlingMcpWindowNotice.ReadAsync). */
            return notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_trace_flag_changes", ex);
        }
    }

    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_database_scoped_config"), Description("Gets database-scoped configuration settings (sys.database_scoped_configurations). Shows MAXDOP, legacy CE, parameter sniffing, and other per-database settings. LATEST IS A TIME: captured when the collector connects, not on a schedule - captured_at is the instant these settings are as of. A reply over the 32,768-byte response budget keeps whole databases in name order and leaves the last ones off: budget_truncated is true with a budget_note saying how many of how many databases fit and the first one left off (pass database_name to read it).")]
    public static Task<string> GetDatabaseScopedConfig(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Filter to a specific database. Omit for all databases.")] string? database_name = null,
        CancellationToken cancellationToken = default)
        => GetDatabaseScopedConfig(postgres, server_name, DatabaseFilter.One(database_name), McpResponseBudget.DefaultBytes, cancellationToken);

    /// <summary>
    /// #5245: the GetDatabaseScopedConfig read over a LIST of databases. The MCP tool passes <see cref="DatabaseFilter.One"/> of its one
    /// <c>database_name</c> (a blank or whitespace-only name is every database) and the web route passes the repeated keys (#5244).
    /// The read stays a latest-snapshot read of the whole server filtered in memory (so an empty store still answers
    /// unavailable / not_collected for the server, never "no such database"), and the in-memory match is list-aware
    /// (<see cref="MatchesDatabases"/>, case-insensitive as it always was). The payload names no database beyond each row's own.
    /// </summary>
    internal static Task<string> GetDatabaseScopedConfig(
        NpgsqlDataSource postgres,
        string? server_name,
        DatabaseFilter databases,
        CancellationToken cancellationToken)
        => GetDatabaseScopedConfig(postgres, server_name, databases, null, cancellationToken);

    /// <summary>
    /// #11243: the read above under an explicit <paramref name="responseByteBudget"/>. The MCP tool passes <see cref="McpResponseBudget.DefaultBytes"/>
    /// and keeps the whole databases that fit it. The web route passes none, and keeps every database its page lists.
    /// </summary>
    internal static async Task<string> GetDatabaseScopedConfig(
        NpgsqlDataSource postgres,
        string? server_name,
        DatabaseFilter databases,
        int? responseByteBudget,
        CancellationToken cancellationToken)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var snapshot = await DarlingConfigHistoryReader.GetLatestDatabaseScopedConfigAsync(postgres, resolved.ServerId, cancellationToken);
            if (snapshot.IsEmpty)
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "database_scoped_config", cancellationToken)
                    /* #10204: the collector's newest run recorded a named skip: that is the answer. Lite's twin. */
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "database_scoped_config", cancellationToken)
                    ?? McpHelpers.Status(
                        "unavailable",
                        "No database-scoped configuration data available. The config collector may not have run yet.");

            IEnumerable<DarlingConfigHistoryReader.DatabaseScopedConfigReadRow> filtered = snapshot.Rows;
            filtered = MatchesDatabases(filtered, databases, r => r.DatabaseName);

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
                /* #3541 A10: the connect-time capture these settings are as of. */
                captured_at = McpHelpers.FormatUtcInstant(snapshot.CapturedAt!.Value),
                database_count = grouped.Count,
                databases = grouped
            }, McpHelpers.JsonOptions);

            /* #11243: a server with many databases ran past the 32,768-byte response budget with no word of it. The MCP tool keeps whole
               databases in name order, leaves the last ones off, and says so (budget_truncated, budget_note with how many of how many fit and
               the first database left off, which database_name reads). database_count is the databases returned. The web route passes no budget
               and keeps every database. Lite's twin. */
            return responseByteBudget is int byteBudget
                ? McpResponseBudget.CapArrayInReply(
                    scopedReply, "databases", "databases in name order, the last ones left off", "databases",
                    kept => ScopedConfigBudgetCutRemedy(grouped[kept].database_name),
                    "budget_truncated", "budget_note", byteBudget, onKept: (node, kept) => node["database_count"] = kept)
                : scopedReply;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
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
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_query_store_health"), Description("Per-database Query Store health: actual/desired state (desired READ_WRITE, actual READ_ONLY = the storage-cap failure). query_capture_mode (churn knob): ALL (2016/17 default) churns most; AUTO (2019+ default) skips minor ones; CUSTOM tunes AUTO; NONE stops new capture. wait_stats_capture_mode: ON default, OFF empties per-query waits. null on either: pre-rung row, or pre-2017 engine for wait_stats - never OFF. No verdict rendered. No rows = unavailable or not_collected; an unmatched database_name gives database_count 0. LATEST IS A TIME: captured_at is the newest hourly capture. <<GUIDE>> Gets per-database Query Store health (sys.database_query_store_options): actual vs desired state, readonly_reason (decoded), storage used vs cap, cleanup mode and thresholds, the runtime-stats interval length, and (the two trailing fields on every row) query_capture_mode and wait_stats_capture_mode. The classic silent failure is desired READ_WRITE with actual READ_ONLY after the storage cap hit: check this when Query Store data looks stale or missing. CAPTURE MODE IS THE PLAN-CHURN KNOB: query_capture_mode is the one option on this row that names a plan-churn factory. ALL captures every query the engine compiles, one-off ad hoc statements included, on an ad hoc workload each distinct text is a new query with a new plan, so the store fills toward max_storage_size_mb, size-based cleanup cycles, and the READ_ONLY cap hit that readonly_reason decodes follows; ALL was the engine default on SQL Server 2016 and 2017. AUTO skips insignificant queries (the engine's own thresholds over a day: fewer than 30 executions, under 1 s of compile CPU and under 100 ms of execution CPU) and has been the default since SQL Server 2019 and on Azure SQL Database. CUSTOM (2019+) is AUTO with operator-set thresholds: the capture_policy_* knobs, which this row does not collect, so CUSTOM here says the thresholds were tuned, not to what. NONE stops capturing NEW queries while the store keeps collecting compile and runtime statistics for the ones it already holds. wait_stats_capture_mode ON (the default) records per-plan wait statistics into every runtime-stats interval, at a per-execution bookkeeping cost and more store bytes per interval; OFF saves both and leaves the store's per-query wait view empty. Both are the DMV's *_desc spelling verbatim. null means the row was written by a build that did not record it or, for wait_stats_capture_mode, the engine is older than SQL Server 2017 (the column does not exist there), never OFF. Consumed by the Viewer's Query Store grid and, next, on Darling, by get_query_store_clutter as its churn × ALL 'switch to AUTO' arm; this tool reports the modes and renders no verdict on them. Collected hourly by default; OFF is recorded as OFF (an absent database means not collected, never off). LATEST IS A TIME: this is the newest hourly capture, and captured_at is its instant.")]
    public static Task<string> GetQueryStoreHealth(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Filter to a specific database. Omit for all databases.")] string? database_name = null,
        CancellationToken cancellationToken = default)
        => GetQueryStoreHealth(postgres, server_name, DatabaseFilter.One(database_name), cancellationToken);

    /// <summary>
    /// #5245: the GetQueryStoreHealth read over a LIST of databases. The MCP tool passes <see cref="DatabaseFilter.One"/> of its one
    /// <c>database_name</c> (a blank or whitespace-only name is every database) and the web route passes the repeated keys (#5244).
    /// The read stays a latest-snapshot read of the whole server filtered in memory (so an empty store still answers
    /// unavailable / not_collected for the server, never "no such database"), and the in-memory match is list-aware
    /// (<see cref="MatchesDatabases"/>, case-insensitive as it always was). The payload names no database beyond each row's own.
    /// </summary>
    internal static async Task<string> GetQueryStoreHealth(
        NpgsqlDataSource postgres,
        string? server_name,
        DatabaseFilter databases,
        CancellationToken cancellationToken)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var snapshot = await DarlingConfigHistoryReader.GetLatestQueryStoreHealthAsync(postgres, resolved.ServerId, cancellationToken);
            if (snapshot.IsEmpty)
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_store_health", cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_store_health", cancellationToken)
                    ?? McpHelpers.Status(
                        "unavailable",
                        QueryStoreSnapshotStaleness.NoCaptureMessage(
                            "query_store_health",
                            (await DarlingGatedCollectorRows.CollectorScheduleAsync(postgres, resolved.ServerId, "query_store_health", cancellationToken)).IntervalMinutes));

            /* #7584: the on-prem health capture always holds a tempdb row (its database list is database_id > 4 OR = 2), so on a
               readable secondary the snapshot is never empty and the miss path above never runs. A snapshot of only tempdb has no
               database Query Store is read for, so it gets the same readable-secondary answer; a server that is not a readable
               secondary answers null here and keeps showing the rows as before. */
            if (snapshot.Rows.All(r => string.Equals(r.DatabaseName, "tempdb", StringComparison.OrdinalIgnoreCase))
                && await DarlingRuntimePrecondition.QueryStoreReadableSecondaryStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, cancellationToken) is { } secondaryStatus)
                return secondaryStatus;

            IEnumerable<DarlingConfigHistoryReader.QueryStoreHealthReadRow> filtered = snapshot.Rows;
            filtered = MatchesDatabases(filtered, databases, r => r.DatabaseName);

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
                /* V137 (#3796): the two capture modes, TRAILING and in the collector's order, so a client that
                   indexed the row by position before the rung still finds its ten fields where they were. The
                   DMV's *_desc spelling verbatim, and null is published as null rather than coalesced: it is
                   the pre-rung row or the 2016 engine (wait stats), a real state the description spells out,
                   and the same key shape both SKUs emit. No verdict on the value — that is #3797's. */
                query_capture_mode = r.QueryCaptureMode,
                wait_stats_capture_mode = r.WaitStatsCaptureMode,
            }).ToList();

            /* A snapshot that predates a role change passes the tempdb-only check above, so a readable secondary's reason rides on
               every data answer, with the capture's age when it is older than a few hourly cycles. */
            var secondaryNote = await DarlingRuntimePrecondition.QueryStoreReadableSecondaryMessageAsync(postgres, resolved.ServerId, resolved.DisplayName, cancellationToken);
            var healthSchedule = await DarlingGatedCollectorRows.CollectorScheduleAsync(postgres, resolved.ServerId, "query_store_health", cancellationToken);
            var staleNote = QueryStoreSnapshotStaleness.Note(
                DateTime.SpecifyKind(snapshot.CapturedAt!.Value, DateTimeKind.Utc), DateTime.UtcNow, "query_store_health",
                healthSchedule.Enabled, healthSchedule.IntervalMinutes);
            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                captured_at = McpHelpers.FormatUtcInstant(snapshot.CapturedAt!.Value),
                note = QueryStoreSnapshotStaleness.Join(secondaryNote, staleNote),
                database_count = result.Count,
                databases = result
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_query_store_health", ex);
        }
    }

    /// <summary>The number of distinct config CAPTURES (capture_time values) among the snapshot rows — the
    /// reads return one row per setting/database/flag per capture, so a raw row count would never hit the
    /// "fewer than two snapshots" branch on a freshly-connected server. Only captures at or before
    /// <paramref name="upperEdge"/> count, so an answer as of a past instant counts the captures that existed then.</summary>
    private static int DistinctCaptures(IEnumerable<DateTime> captureTimes, DateTime upperEdge) =>
        captureTimes.Where(t => t <= upperEdge).Distinct().Count();

    /// <summary>The "empty" miss for a change tool — distinguishes "no snapshots collected yet" from "snapshots
    /// exist but nothing changed", so a caller understands why the history is empty (the on-connect cadence).</summary>
    private static string NoChanges(string serverName, int hoursBack, int snapshotCount, McpWindowNotice notice, string? databaseScope = null, bool serverConfig = false) =>
        McpHelpers.Status(
            "empty",
            snapshotCount <= 1
                ? serverConfig
                    /* #11009: server_config is checked hourly by default and stored when a setting changed or the newest capture is a
                       day old, and a daily or slower schedule stores every successful run (#11045), so fewer than two captures (counted over the stored history up to the answer's
                       upper edge, DistinctCaptures) leave nothing to compare. Zero and one say different things. */
                    ? (snapshotCount == 0
                        ? "No server configuration capture is stored for this server yet."
                        : "Only one server configuration capture is stored for this server, so there is nothing to compare it with.")
                      + " The service checks the configuration hourly by default and stores a capture when a setting changed or the newest capture is a day old. A daily or slower schedule (a run time, a frequency of a day or more, or on-load only) stores every successful run. A change shows after the next run that sees it."
                    : (databaseScope is null
                        ? "No configuration change history yet: fewer than two config snapshots have been captured for this server."
                        : $"No configuration change history yet: fewer than two config snapshots have been captured for {databaseScope} on this server.")
                      + " Config is captured when the service connects to the server, so changes appear once a second connect snapshot exists."
                : $"No configuration changes detected {McpHelpers.InTheLast($"{hoursBack} hours")} across the captured snapshots{(databaseScope is null ? "" : " for " + databaseScope)}.",
            notice.IsUnavailable
                ? (object)new { server = serverName, snapshot_count = snapshotCount }
                : (object)new { server = serverName, snapshot_count = snapshotCount, effective_start = notice.EffectiveStart, window_truncated = notice.WindowTruncated, truncation_note = notice.TruncationNote });

    /// <summary>
    /// #5633 item 19: the empty answer of <c>get_trace_flag_changes</c>. When the trace_flags collector's newest successful run stored zero
    /// rows, no flag is on (<c>DBCC TRACESTATUS(-1)</c> lists only flags that are), and that is what the answer says instead of "fewer than
    /// two snapshots". Otherwise it is <see cref="NoChanges"/> unchanged. <c>snapshot_count</c> stays what it always was: captures that
    /// listed a flag.
    /// </summary>
    internal static string NoTraceFlagChanges(string serverName, int hoursBack, int snapshotCount, McpWindowNotice notice, CollectorRunFacts runFacts)
    {
        var none = runFacts.NoTraceFlagsEnabled();
        if (none is null)
        {
            return NoChanges(serverName, hoursBack, snapshotCount, notice);
        }

        /* A run that finds no flag stores no rows; the diff reads each successful empty run as an empty capture, so a flag turned off shows as a
           change at that run's time. Reaching this answer means none falls in the window: say that rather than imply an earlier flag is still on. */
        var message = snapshotCount == 0
            ? none + " No trace flag has ever been captured as enabled, so there is nothing to diff."
            : none + " Earlier captures listed a flag, and a successful run that finds none counts as an empty capture, so a flag turned off shows as a change at that run's time; none falls in this window.";
        return McpHelpers.Status(
            "empty",
            message,
            notice.IsUnavailable
                ? (object)new { server = serverName, snapshot_count = snapshotCount }
                : (object)new { server = serverName, snapshot_count = snapshotCount, effective_start = notice.EffectiveStart, window_truncated = notice.WindowTruncated, truncation_note = notice.TruncationNote });
    }

    /// <summary>#5245: keeps the rows whose database is one of the chosen ones (ordinal, ignoring case: the match these two
    /// reads always made against one name); every row for <see cref="DatabaseFilter.All"/>.</summary>
    internal static IEnumerable<T> MatchesDatabases<T>(IEnumerable<T> rows, DatabaseFilter databases, Func<T, string> database)
    {
        if (databases.IsAll)
            return rows;
        var names = databases.Names;
        return rows.Where(r => names.Any(n => n.Equals(database(r), StringComparison.OrdinalIgnoreCase)));
    }

    /// <summary>How a filtered empty answer names the databases it looked at, after "for ": null for every database (the text is
    /// then the one it always was), "the database X" for one name, "the chosen databases" for two or more. The same words
    /// <see cref="DarlingMcpBlockingTools.ForChosenDatabases"/> and Lite's <c>McpDatabaseSelection.ForChosen</c> build.</summary>
    internal static string? DatabaseScopeText(DatabaseFilter databases) =>
        databases.IsAll ? null : DarlingMcpBlockingTools.ForChosenDatabases(databases)[" for ".Length..];

    /// <summary>
    /// The window-floor notice for one change tool, from the collector's own table. The rule matches the viewer's and the web's
    /// Config Changes notes: the probe counts a snapshot or a logged run INSIDE the window, and a snapshot from BEFORE the window
    /// does not count as covered. Config is captured on connect, so a server that stayed connected holds no snapshot in a recent
    /// window; with no run of the collector logged in it either, an empty answer says the store holds no collection there rather
    /// than claiming the server was monitored. (Lite also counts a pre-window snapshot; Darling deliberately does not, so the tool,
    /// the viewer and the web page never disagree about the same window.) A change is stamped with the capture_time of the snapshot
    /// that showed it, which is the probe's column, so no event-time rule applies. A data answer on a window of 90 minutes or less
    /// starts no probe; an empty one always does.
    /// </summary>
    private static Task<McpWindowNotice> ReadNoticeAsync(
        NpgsqlDataSource postgres, string table, string serverName, DateTime windowStart, DateTime windowEnd, bool emptyAnswer, ILogger? logger, CancellationToken cancellationToken) =>
        DarlingMcpWindowNotice.ReadAsync(
            () => DarlingMcpWindowNotice.Probe(postgres, table, serverName, windowStart, windowEnd, cancellationToken),
            windowStart, windowEnd, table, emptyAnswer: emptyAnswer, logger: logger, cancellationToken: cancellationToken);

    /// <summary>Global / Session / Global+Session scope label from the two flags.</summary>
    private static string Scope(bool? isGlobal, bool? isSession) =>
        (isGlobal == true, isSession == true) switch
        {
            (true, true) => "Global+Session",
            (true, false) => "Global",
            (false, true) => "Session",
            _ => "",
        };

    private static DateTime NaiveUtc(DateTime utc) => DateTime.SpecifyKind(utc, DateTimeKind.Unspecified);

    /// <summary>
    /// The diff's upper edge. With no <c>as_of</c> the read stays open-ended (<see cref="DateTime.MaxValue"/>)
    /// — byte-for-byte the pre-#2495 behaviour, which is the whole compatibility contract of that change; an
    /// anchored read bounds at the anchor, because that is the point of sending one.
    ///
    /// <para>Lite's twin computes <c>now</c> for the same unanchored case rather than an open edge, and the
    /// two are NOT reconciled here on purpose. <c>capture_time</c> is stamped <c>DateTime.UtcNow</c> by the
    /// collector in the same process that later reads it, so a snapshot can never carry a timestamp after
    /// the read's own <c>now</c> — the two edges cannot select different rows, and unifying them would be an
    /// unrelated behaviour change to two shipped reads inside a change that promises not to make one.</para>
    /// </summary>
    private static DateTime UpperEdge(string? asOf, DateTime anchorNaiveUtc) =>
        string.IsNullOrWhiteSpace(asOf) ? DateTime.MaxValue : anchorNaiveUtc;
}
