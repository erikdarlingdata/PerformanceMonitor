/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Input;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The per-row double-click execution-history drill-downs for Top Queries, Top Procedures and Query Store rows
/// (<see cref="QueryStatsHistoryWindow"/> / <see cref="ProcedureHistoryWindow"/> / <see cref="QueryStoreHistoryWindow"/>)
/// over the toolbar's window (<see cref="GetWindowUtc"/>). Separate from #1409's SelectionChanged slicer overlay
/// (ViewerServerTab.SlicerOverlay.cs), and both coexist on the same grids. The row to window-key mapping is in pure static
/// <c>Map*HistoryKey</c> methods so it is unit-testable without WPF.
/// </summary>
public partial class ViewerServerTab
{
    /// <summary>The fields that identify a double-clicked Top-Queries row's history window (Lite gates on a
    /// non-empty database + query_hash).</summary>
    public sealed record QueryStatsHistoryKey(string DatabaseName, string QueryHash, string QueryText);

    /// <summary>The fields that identify a double-clicked Top-Procedures row's history window (Lite gates on a
    /// non-empty database + object name).</summary>
    public sealed record ProcedureHistoryKey(string DatabaseName, string SchemaName, string ObjectName);

    /// <summary>The fields that identify a double-clicked Query Store row's history window (Lite gates on a
    /// non-empty database + a non-zero query_id; the window is query-scoped, plan_id seeds the launched row).</summary>
    public sealed record QueryStoreHistoryKey(string DatabaseName, long QueryId, long PlanId, string QueryText);

    /// <summary>
    /// Wires the three query grids' MouseDoubleClick to their history windows. Called from the constructor after
    /// InitializeComponent. The grids are never re-created, so there is no unsubscribe (as <see cref="WireSlicerOverlays"/>).
    /// </summary>
    private void WireHistoryDrillDowns()
    {
        QueryStatsGrid.MouseDoubleClick += QueryStatsGrid_MouseDoubleClick;
        ProcedureStatsGrid.MouseDoubleClick += ProcedureStatsGrid_MouseDoubleClick;
        QueryStoreGrid.MouseDoubleClick += QueryStoreGrid_MouseDoubleClick;
        QueryStoreRegressionsGrid.MouseDoubleClick += QueryStoreRegressionsGrid_MouseDoubleClick;
        WirePgQueryDetailDrillDowns();
    }

    /// <summary>
    /// #12273: a double-click on a PostgreSQL grid row that carries a queryid opens <see cref="PgQueryDetailWindow"/> over the
    /// toolbar's window. A row with no statement (id 0) or no id opens nothing. The id goes through
    /// <see cref="PgQueryDetailSections.KeyFor(string?)"/>, which keeps it as the text of an int64.
    /// </summary>
    private void WirePgQueryDetailDrillDowns()
    {
        /* #12805: a range dragged on the Timeline opens that window's top queries. */
        PgTimelineContent.TopQueriesRequested += async (from, to) =>
        {
            try
            {
                await DeepLinkToPgActivityAsync(RecommendationLinkTarget.PgQueryShapes, from, to);
            }
            catch (Exception ex)
            {
                ViewerLogger.Warn("PostgreSQL timeline", $"top queries for a range failed: {ex.Message}");
            }
        };
        PgTopQueriesGrid.MouseDoubleClick += (s, e) => OpenPgQueryDetail(e, PgTopQueriesGrid, PgQueryDetailSections.KeyFor((PgTopQueriesGrid.SelectedItem as PgDisplay.StatementRow)?.QueryId));
        PgCapturedPlansGrid.MouseDoubleClick += (s, e) => OpenPgQueryDetail(e, PgCapturedPlansGrid, PgQueryDetailSections.KeyFor((PgCapturedPlansGrid.SelectedItem as PgDisplay.CapturedPlanRow)?.QueryId));
        PgPredicateStatsGrid.MouseDoubleClick += (s, e) => OpenPgQueryDetail(e, PgPredicateStatsGrid, PgQueryDetailSections.KeyFor((PgPredicateStatsGrid.SelectedItem as PgDisplay.PredicateStatRow)?.QueryId));
        PgWaitSamplingGrid.MouseDoubleClick += (s, e) => OpenPgQueryDetail(e, PgWaitSamplingGrid, PgQueryDetailSections.KeyFor((PgWaitSamplingGrid.SelectedItem as PgDisplay.WaitSamplingRow)?.QueryId));
        PgWaitInsightsGrid.MouseDoubleClick += (s, e) => OpenPgQueryDetail(e, PgWaitInsightsGrid, PgQueryDetailSections.KeyFor((PgWaitInsightsGrid.SelectedItem as PgDisplay.WaitInsightsRow)?.QueryId));
        PgKernelStatsGrid.MouseDoubleClick += (s, e) => OpenPgQueryDetail(e, PgKernelStatsGrid, PgQueryDetailSections.KeyFor((PgKernelStatsGrid.SelectedItem as PgDisplay.KernelStatRow)?.QueryId));
    }

    private readonly Dictionary<DataGrid, (DateTime StartUtc, DateTime EndUtc)> _rowsRanges = [];

    /// <summary>Keeps the UTC range that a grid's rows were read with. Call it where the rows are bound.</summary>
    private void KeepRowsRange(DataGrid grid, DateTime startUtc, DateTime endUtc) => _rowsRanges[grid] = (startUtc, endUtc);

    /// <summary>#13523: the range a window opened from a row of this grid covers. The toolbar and the strip can have moved since the rows were read.</summary>
    internal (DateTime StartUtc, DateTime EndUtc) RowsRangeUtc(DataGrid grid) => _rowsRanges.TryGetValue(grid, out var range) ? range : GetWindowUtc();

    private void OpenPgQueryDetail(MouseButtonEventArgs e, DataGrid grid, string? queryId)
    {
        if (!DataGridRowHit.IsOnRow(e.OriginalSource) || queryId is null) return;

        var (startUtc, endUtc) = RowsRangeUtc(grid);
        var window = new PgQueryDetailWindow(_dataService, _server, queryId, startUtc, endUtc)
        {
            Owner = Window.GetWindow(this),
        };
        window.ShowDialog();
    }

    /// <summary>Maps a Top-Queries grid row to its history-window key, or null when the row can't open one
    /// (missing database or query_hash) — Lite's <c>QueryStatsGrid_MouseDoubleClick</c> guard. Pure + static.</summary>
    internal static QueryStatsHistoryKey? MapQueryStatsHistoryKey(ViewerQueryStatsRow? row)
        => row is null || string.IsNullOrEmpty(row.DatabaseName) || string.IsNullOrEmpty(row.QueryHash)
            ? null
            : new QueryStatsHistoryKey(row.DatabaseName, row.QueryHash, row.QueryText);

    /// <summary>Maps a Top-Procedures grid row to its history-window key, or null when the row can't open one
    /// (missing database or object name) — Lite's <c>ProcedureStatsGrid_MouseDoubleClick</c> guard. Pure + static.</summary>
    internal static ProcedureHistoryKey? MapProcedureHistoryKey(ViewerProcedureStatsRow? row)
        => row is null || string.IsNullOrEmpty(row.DatabaseName) || string.IsNullOrEmpty(row.ObjectName)
            ? null
            : new ProcedureHistoryKey(row.DatabaseName, row.SchemaName, row.ObjectName);

    /// <summary>Maps a Query Store grid row to its history-window key, or null when the row can't open one
    /// (missing database or a zero query_id) — Lite's <c>QueryStoreGrid_MouseDoubleClick</c> guard. Pure + static.</summary>
    internal static QueryStoreHistoryKey? MapQueryStoreHistoryKey(ViewerQueryStoreRow? row)
        => row is null || string.IsNullOrEmpty(row.DatabaseName) || row.QueryId == 0
            ? null
            : new QueryStoreHistoryKey(row.DatabaseName, row.QueryId, row.PlanId, row.QueryText);

    /// <summary>Maps a Query Store Regressions grid row to a Query Store history-window key, or null when the row can't open
    /// one (missing database or a zero query_id), as the Dashboard's <c>QueryStoreRegressionsDataGrid_MouseDoubleClick</c> does.
    /// The row aggregates over plans, so plan_id is 0, the Dashboard's "no specific plan to seed" value.</summary>
    internal static QueryStoreHistoryKey? MapQueryStoreRegressionHistoryKey(ViewerQueryStoreRegressionRow? row)
        => row is null || string.IsNullOrEmpty(row.DatabaseName) || row.QueryId == 0
            ? null
            : new QueryStoreHistoryKey(row.DatabaseName, row.QueryId, 0, row.QueryTextSample);

    private void QueryStatsGrid_MouseDoubleClick(object sender, MouseButtonEventArgs e)
    {
        if (!DataGridRowHit.IsOnRow(e.OriginalSource)) return;
        if (MapQueryStatsHistoryKey(QueryStatsGrid.SelectedItem as ViewerQueryStatsRow) is not { } key) return;

        var (startUtc, endUtc) = RowsRangeUtc(QueryStatsGrid);
        var window = new QueryStatsHistoryWindow(
            _dataService, _server.ServerId, _server.DisplayName, key.DatabaseName, key.QueryHash, key.QueryText, startUtc, endUtc)
        {
            Owner = Window.GetWindow(this),
        };
        window.ShowDialog();
    }

    private void ProcedureStatsGrid_MouseDoubleClick(object sender, MouseButtonEventArgs e)
    {
        if (!DataGridRowHit.IsOnRow(e.OriginalSource)) return;
        if (MapProcedureHistoryKey(ProcedureStatsGrid.SelectedItem as ViewerProcedureStatsRow) is not { } key) return;

        var (startUtc, endUtc) = RowsRangeUtc(ProcedureStatsGrid);
        var window = new ProcedureHistoryWindow(
            _dataService, _server.ServerId, key.DatabaseName, key.SchemaName, key.ObjectName, startUtc, endUtc)
        {
            Owner = Window.GetWindow(this),
        };
        window.ShowDialog();
    }

    private void QueryStoreGrid_MouseDoubleClick(object sender, MouseButtonEventArgs e)
    {
        if (!DataGridRowHit.IsOnRow(e.OriginalSource)) return;
        if (MapQueryStoreHistoryKey(QueryStoreGrid.SelectedItem as ViewerQueryStoreRow) is not { } key) return;

        var (startUtc, endUtc) = RowsRangeUtc(QueryStoreGrid);
        var window = new QueryStoreHistoryWindow(
            _dataService, _server.ServerId, _server.DisplayName, key.DatabaseName, key.QueryId, key.PlanId, key.QueryText, startUtc, endUtc)
        {
            Owner = Window.GetWindow(this),
        };
        window.ShowDialog();
    }

    private void QueryStoreRegressionsGrid_MouseDoubleClick(object sender, MouseButtonEventArgs e)
    {
        if (!DataGridRowHit.IsOnRow(e.OriginalSource)) return;
        if (MapQueryStoreRegressionHistoryKey(QueryStoreRegressionsGrid.SelectedItem as ViewerQueryStoreRegressionRow) is not { } key) return;

        var (startUtc, endUtc) = RowsRangeUtc(QueryStoreRegressionsGrid);
        var window = new QueryStoreHistoryWindow(
            _dataService, _server.ServerId, _server.DisplayName, key.DatabaseName, key.QueryId, key.PlanId, key.QueryText, startUtc, endUtc)
        {
            Owner = Window.GetWindow(this),
        };
        window.ShowDialog();
    }
}
