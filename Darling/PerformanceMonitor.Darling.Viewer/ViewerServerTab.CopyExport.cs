/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Text;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using Microsoft.Win32;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.PlanAnalysis;
using PerformanceMonitor.Ui;
using static PerformanceMonitor.Ui.FileSaveHelper;
using static PerformanceMonitor.Ui.DataGridHelpers;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Grid copy/export, Copy Repro Script and XML-save handlers, copied from Lite's <c>ServerTab.CopyExport.cs</c>.
/// Repro scripts come from STORED row fields and the stored plan in Postgres (#4239), never a live connection.
/// </summary>
public partial class ViewerServerTab
{
    /* The product tag ReproScriptBuilder stamps in the repro-script header comment. */
    private const string ReproProductName = "SQL Server Performance Monitor";

    private void CopyCell_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyCell(sender);

    private void CopyRow_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyRow(sender);

    private void CopyAllRows_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyAllRows(sender);

    private void ExportToCsv_Click(object sender, RoutedEventArgs e) =>
        DataGridExport.ExportToCsv(sender, _server.DisplayName, ViewerExportSettings.CsvSeparator);

    /// <summary>
    /// "Copy Repro Script" for the query grids: builds T-SQL from the row's STORED fields, with no live SQL connection.
    /// The stored plan (in-row, else a best-effort Postgres read, #4239) enriches the parameters, else the repro is plan-less.
    /// </summary>
    private async void CopyReproScript_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not MenuItem menuItem) return;
        var grid = FindParentDataGrid(menuItem);
        if (grid?.CurrentItem is not { } row) return;

        /* Best-effort STORED-plan enrichment for the query grids (a Postgres read, never a live SQL
           connection). Active Queries prefers its in-row plan (the live grid) and only fetches by natural key
           when HasQueryPlan is true but the row itself carries none (a stored-row read, #4239). Failures fall
           through to a plan-less repro. */
        string? enrichedPlanXml = null;
        try
        {
            switch (row)
            {
                case ViewerQueryStatsRow stats when !PerformanceMonitor.Common.QueryHashIdentity.IsUnknown(stats.QueryHash):
                    enrichedPlanXml = await _dataService.GetQueryStatsPlanXmlAsync(_server.ServerId, stats.DatabaseName, stats.QueryHash);
                    break;
                case ViewerQueryStoreRow qs:
                    enrichedPlanXml = await _dataService.GetQueryStorePlanTextAsync(_server.ServerId, qs.DatabaseName, qs.QueryId, qs.PlanId, qs.QueryPlanHash);
                    break;
                case ViewerQuerySnapshotRow snapshot when snapshot.HasQueryPlan:
                    enrichedPlanXml = !string.IsNullOrEmpty(snapshot.QueryPlan)
                        ? snapshot.QueryPlan
                        : await _dataService.GetQuerySnapshotPlanXmlAsync(_server.ServerId, snapshot.CollectionTime, snapshot.SessionId, snapshot.RequestId, live: false, snapshot.DatabaseName);
                    break;
            }
        }
        catch
        {
            /* Stored-plan enrichment is best-effort — build the repro from the row's other stored fields. */
        }

        var script = BuildReproScriptForRow(row, enrichedPlanXml, ReproProductName,
            isAzureSqlDb: _server.EngineEdition == CollectorEngineCapability.AzureSqlDatabaseEngineEdition);
        if (string.IsNullOrEmpty(script)) return;

        /* SetDataObject(copy=false) avoids WPF's problematic Clipboard.Flush(); see dotnet/wpf#9901. */
        ClipboardText.TrySetDataObject(script);
    }

    /// <summary>
    /// Maps a query-grid row to a repro script built from its STORED fields. <paramref name="enrichedPlanXml"/> is the
    /// caller's best-effort stored plan (#4239), and null gives a plan-less repro. Returns null for a row with no query
    /// text, a text that was not kept or an unsupported row type, so the caller no-ops.
    /// </summary>
    internal static string? BuildReproScriptForRow(object row, string? enrichedPlanXml, string productName, bool isAzureSqlDb = false)
    {
        switch (row)
        {
            case ViewerQuerySnapshotRow snapshot:
                if (string.IsNullOrEmpty(snapshot.QueryText)) return null;
                return ReproScriptBuilder.BuildReproScript(
                    snapshot.QueryText, snapshot.DatabaseName, enrichedPlanXml, snapshot.TransactionIsolationLevel,
                    "Active Queries", isAzureSqlDb, productName);

            case ViewerQueryStatsRow stats:
                if (string.IsNullOrEmpty(stats.QueryText)) return null;
                return ReproScriptBuilder.BuildReproScript(
                    stats.QueryText, stats.DatabaseName, enrichedPlanXml, null,
                    "Top Queries (dm_exec_query_stats)", isAzureSqlDb, productName);

            case ViewerQueryStoreRow qs:
                if (string.IsNullOrEmpty(qs.QueryText) || qs.QueryText == QueryStoreTextStore.TextNotKept) return null;
                return ReproScriptBuilder.BuildReproScript(
                    qs.QueryText, qs.DatabaseName, enrichedPlanXml, null,
                    "Query Store", isAzureSqlDb, productName);

            /* Query Store Regressions carries the query-text sample but no plan (the regression aggregates
               OVER plans — plan_count deltas, not a single plan_id — so any one plan would mislead; the
               plan-change story is in the double-click history window). Build a plan-less repro from the
               sample, exactly what ReproScriptBuilder produces when the plan is unavailable. */
            case ViewerQueryStoreRegressionRow reg:
                if (string.IsNullOrEmpty(reg.QueryTextSample) || reg.QueryTextSample == QueryStoreTextStore.TextNotKept) return null;
                return ReproScriptBuilder.BuildReproScript(
                    reg.QueryTextSample, reg.DatabaseName, null, null,
                    "Query Store Regressions", isAzureSqlDb, productName);

            default:
                return null;
        }
    }

    private void DownloadBlockedProcessXml_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not Button btn || btn.DataContext is not ViewerBlockedProcessRow row || string.IsNullOrEmpty(row.BlockedProcessReportXml)) return;
        SaveXmlToFile(row.BlockedProcessReportXml, $"blocked_process_{row.EventTime:yyyyMMdd_HHmmss}.xml", "blocked process XML", "blocked process report");
    }

    private void DownloadDeadlockXml_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not Button btn || btn.DataContext is not DeadlockProcessDetail row || string.IsNullOrEmpty(row.DeadlockGraphXml)) return;
        SaveXmlToFile(row.DeadlockGraphXml, $"deadlock_{row.DeadlockTime:yyyyMMdd_HHmmss}.xml", "deadlock XML", "deadlock graph");
    }
}
