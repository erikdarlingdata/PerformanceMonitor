/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

// Column-filter wiring copied from Lite/Controls/ServerTab.Filters.cs (the Darling viewer owns its own copy), and
// LoadConfigurationAsync, the Configuration tab's parallel latest-snapshot load that feeds the config managers.

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using System.Windows.Media;
using PerformanceMonitor.Ui;
using static PerformanceMonitor.Ui.DataGridHelpers;

namespace PerformanceMonitor.Darling.Viewer;

public partial class ViewerServerTab : UserControl
{
    /* Grid -> its filter manager, keyed for the FilterButton_Click visual-tree walk. */
    private readonly Dictionary<DataGrid, IDataGridFilterManager> _filterManagers = new();

    private DataGridFilterManager<ServerConfigRow>? _serverConfigFilterMgr;
    private DataGridFilterManager<DatabaseConfigRow>? _databaseConfigFilterMgr;
    private DataGridFilterManager<DatabaseScopedConfigRow>? _dbScopedConfigFilterMgr;
    private DataGridFilterManager<QueryStoreHealthRow>? _queryStoreHealthFilterMgr;
    private DataGridFilterManager<ViewerDataService.QueryStoreClutterRow>? _queryStoreClutterFilterMgr;
    private DataGridFilterManager<AutomaticTuningRow>? _automaticTuningFilterMgr;
    private DataGridFilterManager<TraceFlagRow>? _traceFlagsFilterMgr;
    private DataGridFilterManager<ConfigAuditGridRow>? _configAuditFilterMgr;
    private DataGridFilterManager<RunningJobRow>? _runningJobsFilterMgr;
    private DataGridFilterManager<ViewerLongQueryRow>? _longQueryFilterMgr;
    private DataGridFilterManager<ViewerBlockedProcessRow>? _blockedProcessFilterMgr;
    private DataGridFilterManager<DeadlockProcessDetail>? _deadlockFilterMgr;
    private DataGridFilterManager<ViewerQuerySnapshotRow>? _querySnapshotsFilterMgr;
    private DataGridFilterManager<ViewerQueryStatsRow>? _queryStatsFilterMgr;
    private DataGridFilterManager<ViewerProcedureStatsRow>? _procStatsFilterMgr;
    private DataGridFilterManager<ViewerQueryStoreRow>? _queryStoreFilterMgr;
    private DataGridFilterManager<ViewerQueryStoreRegressionRow>? _queryStoreRegressionsFilterMgr;
    private DataGridFilterManager<PlanCorrectionRow>? _planCorrectionFilterMgr;
    private DataGridFilterManager<CollectorHealthRow>? _collectionHealthFilterMgr;
    private DataGridFilterManager<CollectionLogRow>? _collectionLogFilterMgr;
    private DataGridFilterManager<ServerConfigChangeRow>? _serverConfigChangesFilterMgr;
    private DataGridFilterManager<DatabaseConfigChangeRow>? _databaseConfigChangesFilterMgr;
    private DataGridFilterManager<TraceFlagChangeRow>? _traceFlagChangesFilterMgr;

    /* ========== Column Filtering ========== */

    private void InitializeFilterManagers()
    {
        _serverConfigFilterMgr = new DataGridFilterManager<ServerConfigRow>(ServerConfigGrid);
        _databaseConfigFilterMgr = new DataGridFilterManager<DatabaseConfigRow>(DatabaseConfigGrid);
        _dbScopedConfigFilterMgr = new DataGridFilterManager<DatabaseScopedConfigRow>(DatabaseScopedConfigGrid);
        _queryStoreHealthFilterMgr = new DataGridFilterManager<QueryStoreHealthRow>(QueryStoreHealthGrid);
        _queryStoreClutterFilterMgr = new DataGridFilterManager<ViewerDataService.QueryStoreClutterRow>(QueryStoreClutterGrid);
        _automaticTuningFilterMgr = new DataGridFilterManager<AutomaticTuningRow>(AutomaticTuningGrid);
        _traceFlagsFilterMgr = new DataGridFilterManager<TraceFlagRow>(TraceFlagsGrid);
        _configAuditFilterMgr = new DataGridFilterManager<ConfigAuditGridRow>(ConfigAuditGrid);
        _runningJobsFilterMgr = new DataGridFilterManager<RunningJobRow>(RunningJobsGrid);
        _longQueryFilterMgr = new DataGridFilterManager<ViewerLongQueryRow>(LongQueryCompletionsGrid);
        _blockedProcessFilterMgr = new DataGridFilterManager<ViewerBlockedProcessRow>(BlockedProcessReportGrid);
        _deadlockFilterMgr = new DataGridFilterManager<DeadlockProcessDetail>(DeadlockGrid);
        /* Empty-state wording (F15): a grid that comes back with no rows says what is missing, in the words the System Events
           sub-tabs use, instead of showing a bare header row. Grids without wording here say EmptyState.DefaultGridText. */
        EmptyState.SetText(QuerySnapshotsGrid, NoActiveQueriesText);
        EmptyState.SetText(ProcedureStatsGrid, ProcedureStatsEmptyText);
        EmptyState.SetText(BlockedProcessReportGrid, NoBlockedProcessReportsText);
        EmptyState.SetText(DeadlockGrid, NoDeadlocksText);
        /* The two plan-correction grids are worded by the server's registered version. */
        ApplyPlanCorrectionEmptyTexts(PlanCorrectionTarget());
        EmptyState.SetText(QueryStoreRegressionsGrid, QueryStoreRegressionsEmptyText);
        _querySnapshotsFilterMgr = new DataGridFilterManager<ViewerQuerySnapshotRow>(QuerySnapshotsGrid);
        _queryStatsFilterMgr = new DataGridFilterManager<ViewerQueryStatsRow>(QueryStatsGrid);
        _procStatsFilterMgr = new DataGridFilterManager<ViewerProcedureStatsRow>(ProcedureStatsGrid);
        _queryStoreFilterMgr = new DataGridFilterManager<ViewerQueryStoreRow>(QueryStoreGrid);
        _queryStoreRegressionsFilterMgr = new DataGridFilterManager<ViewerQueryStoreRegressionRow>(QueryStoreRegressionsGrid);
        _planCorrectionFilterMgr = new DataGridFilterManager<PlanCorrectionRow>(PlanCorrectionGrid);
        _collectionHealthFilterMgr = new DataGridFilterManager<CollectorHealthRow>(CollectionHealthGrid);
        _collectionLogFilterMgr = new DataGridFilterManager<CollectionLogRow>(CollectionLogGrid);
        _serverConfigChangesFilterMgr = new DataGridFilterManager<ServerConfigChangeRow>(ServerConfigChangesGrid);
        _databaseConfigChangesFilterMgr = new DataGridFilterManager<DatabaseConfigChangeRow>(DatabaseConfigChangesGrid);
        _traceFlagChangesFilterMgr = new DataGridFilterManager<TraceFlagChangeRow>(TraceFlagChangesGrid);

        _filterManagers[ServerConfigGrid] = _serverConfigFilterMgr;
        _filterManagers[DatabaseConfigGrid] = _databaseConfigFilterMgr;
        _filterManagers[DatabaseScopedConfigGrid] = _dbScopedConfigFilterMgr;
        _filterManagers[QueryStoreHealthGrid] = _queryStoreHealthFilterMgr;
        _filterManagers[QueryStoreClutterGrid] = _queryStoreClutterFilterMgr;
        _filterManagers[AutomaticTuningGrid] = _automaticTuningFilterMgr;
        _filterManagers[TraceFlagsGrid] = _traceFlagsFilterMgr;
        _filterManagers[ConfigAuditGrid] = _configAuditFilterMgr;
        _filterManagers[RunningJobsGrid] = _runningJobsFilterMgr;
        _filterManagers[LongQueryCompletionsGrid] = _longQueryFilterMgr;
        _filterManagers[BlockedProcessReportGrid] = _blockedProcessFilterMgr;
        _filterManagers[DeadlockGrid] = _deadlockFilterMgr;
        _filterManagers[QuerySnapshotsGrid] = _querySnapshotsFilterMgr;
        _filterManagers[QueryStatsGrid] = _queryStatsFilterMgr;
        _filterManagers[ProcedureStatsGrid] = _procStatsFilterMgr;
        _filterManagers[QueryStoreGrid] = _queryStoreFilterMgr;
        _filterManagers[QueryStoreRegressionsGrid] = _queryStoreRegressionsFilterMgr;
        _filterManagers[PlanCorrectionGrid] = _planCorrectionFilterMgr;
        _filterManagers[CollectionHealthGrid] = _collectionHealthFilterMgr;
        _filterManagers[CollectionLogGrid] = _collectionLogFilterMgr;
        _filterManagers[ServerConfigChangesGrid] = _serverConfigChangesFilterMgr;
        _filterManagers[DatabaseConfigChangesGrid] = _databaseConfigChangesFilterMgr;
        _filterManagers[TraceFlagChangesGrid] = _traceFlagChangesFilterMgr;
    }

    /// <summary>
    /// Configuration tab load: fires the latest-snapshot reads concurrently, then hands each result to its filter
    /// manager's UpdateData so active column filters survive the refresh.
    /// LoadInnerTabAsync owns the try/catch that surfaces failures on the status bar.
    /// </summary>
    private async Task LoadConfigurationAsync(ViewerLoadTimer? timer = null)
    {
        using var readFanOut = ViewerReadFanOut.Of(7);

        /* #9112: every read is named on the load's clock, and the grid builds are one named client step. */
        var serverConfigTask = Timed(timer, "Server Configuration read", _dataService.GetLatestServerConfigAsync(_server.ServerId));
        var databaseConfigTask = Timed(timer, "Database Configuration read", _dataService.GetLatestDatabaseConfigAsync(_server.ServerId, databaseNames: SelectedDatabaseFilter));
        var databaseScopedConfigTask = Timed(timer, "Database Scoped Configuration read", _dataService.GetLatestDatabaseScopedConfigAsync(_server.ServerId, databaseNames: SelectedDatabaseFilter));
        var queryStoreHealthTask = Timed(timer, "Query Store Health read", _dataService.GetLatestQueryStoreHealthAsync(_server.ServerId, databaseNames: SelectedDatabaseFilter));
        var automaticTuningTask = Timed(timer, "Automatic Tuning read", _dataService.GetLatestAutomaticTuningAsync(_server.ServerId, databaseNames: SelectedDatabaseFilter));
        var traceFlagsTask = Timed(timer, "Trace Flags read", _dataService.GetLatestTraceFlagsAsync(_server.ServerId));
        var configAuditTask = Timed(timer, "Configuration Audit read", ReadConfigAuditAsync());

        await LoadParts.SettleAsync(Task.WhenAll(
            serverConfigTask, databaseConfigTask, databaseScopedConfigTask, queryStoreHealthTask, automaticTuningTask, traceFlagsTask, configAuditTask));

        /* The seven are done, and the not-collected note below may read the store once more. Release here so that read is not priced
           against contention that has already finished. */
        readFanOut.Release();

        var parts = new LoadParts(this, timer, "Configuration", hasRange: false);
        var serverConfig = parts.Answered(serverConfigTask, "Server Configuration read", ServerConfigGrid) ? serverConfigTask.Result : null;
        var databaseConfig = parts.Answered(databaseConfigTask, "Database Configuration read", DatabaseConfigGrid) ? databaseConfigTask.Result : null;
        var databaseScopedConfig = parts.Answered(databaseScopedConfigTask, "Database Scoped Configuration read", DatabaseScopedConfigGrid) ? databaseScopedConfigTask.Result : null;
        var queryStoreHealth = parts.Answered(queryStoreHealthTask, "Query Store Health read", QueryStoreHealthGrid) ? queryStoreHealthTask.Result : null;
        var automaticTuning = parts.Answered(automaticTuningTask, "Automatic Tuning read", AutomaticTuningGrid) ? automaticTuningTask.Result : null;
        var traceFlags = parts.Answered(traceFlagsTask, "Trace Flags read", TraceFlagsGrid) ? traceFlagsTask.Result : null;
        /* A null audit is a failed read that its own message names, so it does not count as an answer. */
        var configAudit = configAuditTask.Result;
        if (configAudit is not null)
        {
            _ = parts.Answered(configAuditTask, "Configuration Audit read", ConfigAuditGrid);
        }

        ClientStep(timer, "Configuration grid build", () =>
        {
            if (serverConfig is not null)
            {
                _serverConfigFilterMgr!.UpdateData(serverConfig);
            }

            if (databaseConfig is not null)
            {
                _databaseConfigFilterMgr!.UpdateData(databaseConfig);
            }

            if (databaseScopedConfig is not null)
            {
                _dbScopedConfigFilterMgr!.UpdateData(databaseScopedConfig);
            }
        });
        /* #8576: each Query Store row says how old it is once it is older than its collector's cadence. The interval read follows the
           fan-out and is skipped when no row exists to carry it. */
        if (queryStoreHealth is { Count: > 0 })
        {
            var healthInterval = await Timed(timer, "Query Store Health interval read", _dataService.GetQueryStoreHealthIntervalMinutesAsync(_server.ServerId));
            foreach (var healthRow in queryStoreHealth)
            {
                healthRow.CollectorIntervalMinutes = healthInterval;
            }
        }

        ClientStep(timer, "Query Store, Automatic Tuning and Trace Flags grid build", () =>
        {
            if (queryStoreHealth is not null)
            {
                _queryStoreHealthFilterMgr!.UpdateData(queryStoreHealth);
            }

            if (automaticTuning is not null)
            {
                _automaticTuningFilterMgr!.UpdateData(automaticTuning);
            }

            if (traceFlags is not null)
            {
                _traceFlagsFilterMgr!.UpdateData(traceFlags);
            }

            ShowConfigAudit(configAudit);
        });
        parts.Finish();

        /* Where the collector cannot run (Azure SQL Database) or has never run for this server, an empty grid says so. Keyed on the
           unfiltered row count. */
        if (serverConfig is not null)
        {
            await Timed(timer, "Server Configuration engine gap read", ShowEngineGapAsync(ServerConfigNoDataMessage, "server_config", serverConfig.Count));
        }

        if (databaseConfig is not null)
        {
            await Timed(timer, "Database Configuration engine gap read", ShowEngineGapAsync(DatabaseConfigNoDataMessage, "database_config", databaseConfig.Count));
        }

        if (databaseScopedConfig is not null)
        {
            await Timed(timer, "Scoped Configuration engine gap read", ShowEngineGapAsync(DatabaseScopedConfigNoDataMessage, "database_scoped_config", databaseScopedConfig.Count));
        }

        if (queryStoreHealth is not null)
        {
            await Timed(timer, "Query Store health engine gap read", ShowEngineGapAsync(QueryStoreHealthNoDataMessage, "query_store_health", queryStoreHealth.Count));
        }

        if (traceFlags is not null)
        {
            await Timed(timer, "Trace Flags engine gap read", ShowEngineGapAsync(TraceFlagsNoDataMessage, "trace_flags", traceFlags.Count, keepsOwnEmptyText: true));
        }

        if (configAudit is not null)
        {
            await Timed(timer, "Configuration Audit engine gap read", ShowEngineGapAsync(ConfigAuditNoDataMessage, "server_config", configAudit.Count, keepsOwnEmptyText: true));
        }

        /* #12948: "none enabled" needs a successful run that found none. An engine gap's note goes first. */
        if (traceFlags is { Count: 0 } && TraceFlagsNoDataMessage.Text == EmptyState.ShownText(_ownNoDataText[TraceFlagsNoDataMessage])
            && await Timed(timer, "Trace Flags run read", _dataService.TraceFlagsEmptyClaimAsync(_server.ServerId)) is { } unread)
        {
            EmptyState.SetMessage(TraceFlagsNoDataMessage, unread);
        }
    }

    /// <summary>The audit's rows, or null when the read failed. <see cref="ShowConfigAudit"/> then says so.</summary>
    private async Task<List<ConfigAuditGridRow>?> ReadConfigAuditAsync()
    {
        try
        {
            return await _dataService.GetConfigAuditAsync(_server.ServerId, _server.DisplayName);
        }
        catch (Exception ex) when (!ViewerReadScope.Current.IsCancellationRequested)
        {
            ViewerLogger.Error("ViewerServerTab", "The configuration audit could not be read", ex);
            return null;
        }
    }

    /// <summary>The Configuration Audit grid, with its one sentence when the audit has no row or, for null, could not be read.</summary>
    internal void ShowConfigAudit(List<ConfigAuditGridRow>? rows)
    {
        _configAuditFilterMgr!.UpdateData(rows ?? []);
        /* The element's own words are kept first, for the next read that answers. */
        _ownNoDataText.TryAdd(ConfigAuditNoDataMessage, ConfigAuditNoDataMessage.Text);
        EmptyState.SetMessage(ConfigAuditNoDataMessage, rows is null
            ? "The configuration audit could not be read. The Viewer log has the cause."
            : _ownNoDataText[ConfigAuditNoDataMessage]);
        ConfigAuditNoDataMessage.Visibility = rows is not { Count: > 0 } ? Visibility.Visible : Visibility.Collapsed;
    }

    /* Host/apply plumbing lives in the shared Ui controller. Lazy (a field initializer can't reference the
       instance field _filterManagers); the XAML-wired FilterButton_Click forwards to it. */
    private ColumnFilterPopupController? _filterPopupControllerField;
    private ColumnFilterPopupController FilterPopupController => _filterPopupControllerField ??= new ColumnFilterPopupController(_filterManagers);

    private void FilterButton_Click(object sender, RoutedEventArgs e) => FilterPopupController.HandleFilterButtonClick(sender);
}
