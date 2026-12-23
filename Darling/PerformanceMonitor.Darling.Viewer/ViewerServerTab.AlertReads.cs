/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Alerting Reads panel (#12805). It asks once when its tab opens and on Refresh, never on the automatic refresh,
/// so it does not fill the command table.
/// </summary>
public partial class ViewerServerTab
{
    private bool _alertReadsAsked;
    private bool _alertReadsPending;

    /// <summary>Not awaited: a service that does not answer must not hold the tab's load.</summary>
    private void AskAlertReadsOnce()
    {
        if (_alertReadsAsked)
        {
            return;
        }

        _alertReadsAsked = true;
        if (!_alertReadsPending)
        {
            _ = AskAlertReadsAsync();
        }
    }

    private async Task AskAlertReadsAsync()
    {
        _alertReadsPending = true;
        if ((_server.IsPostgres ? PgAlertingReadsGrid : AlertingReadsGrid).Visibility != Visibility.Visible)
        {
            ShowAlertingReads(new AlertReadHealthAnswer(null, "Asking the service..."));
        }

        AlertReadHealthAnswer answer;
        try
        {
            answer = await _dataService.RequestAlertReadHealthAsync(_server.ServerId);
        }
        catch (ViewerReadOnlyException)
        {
            answer = new AlertReadHealthAnswer(null, ViewerDataService.AlertReadsNeedEditText);
        }
        catch (Exception ex)
        {
            ViewerLogger.Warn("Collection Health", $"Alerting reads request failed: {ex.Message}");
            answer = new AlertReadHealthAnswer(null, ViewerDataService.AlertReadsFailedText);
        }
        finally
        {
            _alertReadsPending = false;
        }

        ShowAlertingReads(answer);
    }

    /// <summary>Draws the row, or the one sentence in its place, on the tab set this server has.</summary>
    internal void ShowAlertingReads(AlertReadHealthAnswer answer)
    {
        var grid = _server.IsPostgres ? PgAlertingReadsGrid : AlertingReadsGrid;
        var message = _server.IsPostgres ? PgAlertingReadsMessage : AlertingReadsMessage;
        message.Text = answer.Message ?? string.Empty;
        message.Visibility = answer.Message is null ? Visibility.Collapsed : Visibility.Visible;
        grid.Visibility = answer.Figures is null ? Visibility.Collapsed : Visibility.Visible;
        if (answer.Figures is { } figures)
        {
            AlertingReadsRow.Show(grid, AlertingReadsRow.From(figures, utc => ViewerTimeHelper.FormatForDisplay(utc, "yyyy-MM-dd HH:mm:ss")),
                TryFindResource("NumericCell") as Style);
        }
    }
}
