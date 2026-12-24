/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Windows;

namespace PerformanceMonitor.Darling.Viewer;

public partial class SettingsWindow
{
    /// <summary>#12805: the Daily Health Report's Preview.</summary>
    private async void DailyReportPreviewButton_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService == null)
        {
            return;
        }

        DailyReportPreviewButton.IsEnabled = false;
        ShowDailyReportPreview(new DailyReportPreview(ViewerDataService.DailyReportBuildingText, null, null));
        DailyReportPreview preview;
        try
        {
            preview = await _dataService.RequestDailyHealthReportAsync();
        }
        catch (ViewerReadOnlyException)
        {
            preview = new DailyReportPreview(ViewerDataService.DailyReportNeedsEditText, null, null);
        }
        catch (Exception ex)
        {
            ViewerLogger.Error("Settings", "daily report preview failed", ex);
            preview = new DailyReportPreview(ViewerDataService.DailyReportFailedPrefix + ex.Message, null, null);
        }

        ShowDailyReportPreview(preview);
        DailyReportPreviewButton.IsEnabled = true;
    }

    private void ShowDailyReportPreview(DailyReportPreview preview)
    {
        static Visibility Shown(string? text) => string.IsNullOrEmpty(text) ? Visibility.Collapsed : Visibility.Visible;

        DailyReportPreviewMessage.Text = preview.Message ?? "";
        DailyReportPreviewMessage.Visibility = Shown(preview.Message);
        DailyReportPreviewSubject.Text = preview.Subject ?? "";
        DailyReportPreviewSubject.Visibility = Shown(preview.Subject);
        DailyReportPreviewText.Text = preview.Text ?? "";
        DailyReportPreviewText.Visibility = Shown(preview.Text);
    }
}
