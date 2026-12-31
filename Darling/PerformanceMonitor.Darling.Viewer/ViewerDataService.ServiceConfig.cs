/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Reads and writes of <c>config.config_service</c>, the single-row (id=1) service-wide flags <c>StoreConfigProvider</c> honors (#1562).
///
/// <para>Writes are UPDATE-only, never INSERT: the service seeds this row last at startup and its presence marks the seed
/// complete, so an early viewer INSERT would make it skip seeding the other sections from darling.json. The update is a no-op
/// on an unseeded store, and a trigger bumps <c>config_version</c> so the service reloads.
/// <c>paused</c> is read only here: it changes by a <c>pause</c>/<c>resume</c> command.</para>
///
/// <para>Writes go through <see cref="ExecuteWriteAsync"/> so a read-only seat gets <see cref="ViewerReadOnlyException"/>.
/// Darling.Tests pin the SQL's shape and parity with <c>StoreConfigProvider.ReadServiceRowAsync</c>.</para>
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>The service-wide flags (id=1): paused + the three viewer-owned toggles. Column order matches
    /// the service's <c>ReadServiceRowAsync</c> prefix.</summary>
    public const string ServiceConfigSelectSql =
        "SELECT paused, capture_plans, mcp_enabled, mcp_port, web_enabled, web_port, query_store_backfill_enabled, query_store_text_budget_mb, max_concurrent_sweeps, query_store_fetch_top_n, plan_content_retention_days, compose_statement_timeout_seconds, plan_xml_compression FROM config_service WHERE id = 1";

    /// <summary>Updates ONLY the viewer-owned service flags on the seeded row (never <c>paused</c> — a
    /// command). The self-bump trigger fires <c>config_version</c>. $1 capture_plans, $2 mcp_enabled, $3 mcp_port,
    /// $4 web_enabled, $5 web_port, $6 query_store_backfill_enabled (#2167), $7 query_store_text_budget_mb, $8 max_concurrent_sweeps, $9 query_store_fetch_top_n, $10 plan_content_retention_days, $11 compose_statement_timeout_seconds, $12 plan_xml_compression (#9638).</summary>
    public const string ServiceConfigUpdateFlagsSql = @"
UPDATE config_service
SET capture_plans = $1, mcp_enabled = $2, mcp_port = $3, web_enabled = $4, web_port = $5, query_store_backfill_enabled = $6, query_store_text_budget_mb = $7, max_concurrent_sweeps = $8, query_store_fetch_top_n = $9, plan_content_retention_days = $10, compose_statement_timeout_seconds = $11, plan_xml_compression = $12
WHERE id = 1";

    /// <summary>Reads the service-wide flags, or null when the store has not seeded <c>config_service</c> yet
    /// (a pre-Stage-1 store, or the service has not started) — the Settings window then shows viewer defaults
    /// and the Pause toggle reflects "unknown/not paused".</summary>
    public async Task<ServiceConfigRow?> GetServiceConfigAsync(CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(ServiceConfigSelectSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return ReadServiceConfigRow(reader);
    }

    private static ServiceConfigRow ReadServiceConfigRow(NpgsqlDataReader reader) => new()
    {
        Paused = reader.GetBoolean(0),
        CapturePlans = reader.GetBoolean(1),
        McpEnabled = reader.GetBoolean(2),
        McpPort = reader.GetInt32(3),
        WebEnabled = reader.GetBoolean(4),
        WebPort = reader.GetInt32(5),
        QueryStoreBackfillEnabled = reader.GetBoolean(6),
        QueryStoreTextBudgetMb = reader.GetInt32(7),
        MaxConcurrentSweeps = reader.GetInt32(8),
        QueryStoreFetchTopN = reader.GetInt32(9),
        PlanContentRetentionDays = reader.GetInt32(10),
        ComposeStatementTimeoutSeconds = reader.GetInt32(11),
        PlanXmlCompression = reader.GetString(12),
    };

    /// <summary>
    /// Whether the service reports itself paused (the Pause/Resume toggle's state). Returns <c>false</c> on any non-cancellation error
    /// (a pre-V17 store, a transient blip), as <see cref="IsConfigSeededAsync"/> does, so the toggle degrades to "Running".
    /// </summary>
    public async Task<bool> IsServicePausedAsync(CancellationToken cancellationToken = default)
    {
        try
        {
            var row = await GetServiceConfigAsync(cancellationToken);
            return row?.Paused ?? false;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return false;
        }
    }

    /// <summary>Updates the viewer-owned service flags whole (MCP, web dashboard, global plan capture). The Settings window saves with
    /// <see cref="SaveServiceFlagsAsync"/>. A no-op on an unseeded store (zero rows). Read-only seats throw <see cref="ViewerReadOnlyException"/>.</summary>
    public async Task UpdateServiceFlagsAsync(
        bool capturePlans, bool mcpEnabled, int mcpPort, bool webEnabled, int webPort, bool queryStoreBackfillEnabled, int queryStoreTextBudgetMb, int maxConcurrentSweeps, int queryStoreFetchTopN,
        int planContentRetentionDays, int composeStatementTimeoutSeconds, string planXmlCompression, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(ServiceConfigUpdateFlagsSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        BindServiceFlags(command, new ServiceConfigRow
        {
            CapturePlans = capturePlans,
            McpEnabled = mcpEnabled,
            McpPort = mcpPort,
            WebEnabled = webEnabled,
            WebPort = webPort,
            QueryStoreBackfillEnabled = queryStoreBackfillEnabled,
            QueryStoreTextBudgetMb = queryStoreTextBudgetMb,
            MaxConcurrentSweeps = maxConcurrentSweeps,
            QueryStoreFetchTopN = queryStoreFetchTopN,
            PlanContentRetentionDays = planContentRetentionDays,
            ComposeStatementTimeoutSeconds = composeStatementTimeoutSeconds,
            PlanXmlCompression = planXmlCompression,
        });
        await ExecuteWriteAsync(command, cancellationToken);
    }

    /// <summary>The Settings window Save: writes only the service flags that differ between <paramref name="opened"/> and
    /// <paramref name="edited"/> (<see cref="SaveEditsAsync"/>). A no-op on an unseeded store.</summary>
    public Task SaveServiceFlagsAsync(ServiceConfigRow opened, ServiceConfigRow edited, CancellationToken cancellationToken = default) =>
        SaveEditsAsync(opened, edited, s_noGroups, ServiceConfigSelectSql, ReadServiceConfigRow, ServiceConfigUpdateFlagsSql, BindServiceFlags, check: null, cancellationToken);

    private static void BindServiceFlags(NpgsqlCommand command, ServiceConfigRow row)
    {
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = row.CapturePlans });
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = row.McpEnabled });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = row.McpPort });
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = row.WebEnabled });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = row.WebPort });
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = row.QueryStoreBackfillEnabled });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = row.QueryStoreTextBudgetMb });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = row.MaxConcurrentSweeps });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = row.QueryStoreFetchTopN });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = row.PlanContentRetentionDays });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = row.ComposeStatementTimeoutSeconds });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = row.PlanXmlCompression });
    }

    /// <summary>
    /// Bumps the <c>config_version</c> reload beacon without changing a flag, as the service's <c>reload</c> command does. It is
    /// what makes a write to a <c>config.*</c> table with no bump trigger of its own take effect live. A no-op on an unseeded store.
    ///
    /// <para>The mute-rule writers call it although <c>config_mute_rules</c> has <c>trg_bump_mute_rules</c> (V117): the two bumps
    /// collapse into one reload, and the viewer does not check the store's version before writing.</para>
    /// </summary>
    public const string ConfigReloadSignalSql =
        "UPDATE config_service SET updated_at = (now() AT TIME ZONE 'UTC') WHERE id = 1";

    /// <summary>
    /// At most how long the running service takes to notice a beacon bump: it polls <c>config_version</c> at the top of every sweep tick, <c>DarlingWorker.s_sweepInterval</c> (15 s).
    /// The viewer does not reference the Service project, so the figure is restated for the status line a mute write shows (#3570)
    /// and pinned against the service's source by <c>Darling.Tests.ViewerTraySnoozeTests</c>.
    /// It bounds the service's own channels (email/webhook). The viewer's tray toast honors the rule on its next poll.
    /// </summary>
    public const int ServiceReloadTickSeconds = 15;

    /// <summary>Bumps the reload beacon (see <see cref="ConfigReloadSignalSql"/>) so the service re-reads the
    /// store on its next sweep — used after a write to a config table without its own bump trigger.</summary>
    public async Task SignalConfigReloadAsync(CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(ConfigReloadSignalSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        await ExecuteWriteAsync(command, cancellationToken);
    }
}

/// <summary>The viewer-visible <c>config_service</c> flags: the observed <see cref="Paused"/> state plus the
/// viewer-owned toggles (<see cref="CapturePlans"/>, <see cref="McpEnabled"/>/<see cref="McpPort"/>, and the
/// web dashboard <see cref="WebEnabled"/>/<see cref="WebPort"/>). Defaults mirror the V17/V30 DDL.</summary>
public sealed class ServiceConfigRow
{
    public bool Paused { get; set; }
    public bool CapturePlans { get; set; } = true;
    public bool McpEnabled { get; set; }
    public int McpPort { get; set; } = 5152;
    public bool WebEnabled { get; set; }
    public int WebPort { get; set; } = 5153;

    /// <summary>The #2167 Query Store backfill off switch — service reads it live; default on.</summary>
    public bool QueryStoreBackfillEnabled { get; set; } = true;

    /// <summary>The #2164 per-database query_store text budget in MB — service reads it live; default 64.</summary>
    public int QueryStoreTextBudgetMb { get; set; } = 64;

    /// <summary>The #2170 fleet sweep width — service reads it live; default 4.</summary>
    public int MaxConcurrentSweeps { get; set; } = 4;

    /// <summary>The #6211 Query Store fetch top-N (plans per database-hour and metric) - service reads it live; default 100, 0 = every new plan.</summary>
    public int QueryStoreFetchTopN { get; set; } = 100;

    /// <summary>The #9638 plan XML retention in days (0 = off) - service reads it live, clamped to 7-365 when on; default 21.</summary>
    public int PlanContentRetentionDays { get; set; } = 21;

    /// <summary>The #9638 statement timeout in seconds of the composed reads - the service bakes it into the viewer and mcp roles at its next start; default 60.</summary>
    public int ComposeStatementTimeoutSeconds { get; set; } = 60;

    /// <summary>The #9638 plan XML storage form, 'gzip' or 'none' - service reads it live; default 'gzip'.</summary>
    public string PlanXmlCompression { get; set; } = "gzip";
}
