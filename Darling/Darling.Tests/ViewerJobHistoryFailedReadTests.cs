/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>#13501: a failed Job History read never leaves another server's runs under the picked server's name.</summary>
[Collection("application-theme")]
public sealed class ViewerJobHistoryFailedReadTests
{
    [Theory]
    [InlineData(1, true)]
    [InlineData(2, false)]
    public void AFailedRead_EmptiesAnotherServersRuns_AndKeepsTheSameServers(int picked, bool kept)
    {
        StaTestThread.Run(async () =>
        {
            var tab = new JobHistoryTab();
            tab.Initialize(new ViewerDataService(FastFailingStore.Endpoint + ";Username=nobody;Database=nothing;Timeout=3;Pooling=false"));
            tab.ServerFilterComboBox.Items.Add(new ComboBoxItem { Content = "first", Tag = "1" });
            tab.ServerFilterComboBox.Items.Add(new ComboBoxItem { Content = "second", Tag = "2" });
            tab.ServerFilterComboBox.SelectedIndex = picked;
            tab.JobHistoryDataGrid.ItemsSource = new[] { new ViewerJobHistoryRow { ServerId = 1, JobName = "nightly" } };
            tab.JobCountIndicator.Text = "1 job run";
            tab.AgentStatusIndicator.Text = "Agent: Running";
            tab.LastRefreshedIndicator.Text = "Refreshed 1m ago";
            tab.JobHistoryTruncationBanner.Text = "Showing since yesterday";
            tab.JobHistoryTruncationBanner.Visibility = Visibility.Visible;
            tab.Shown.Read(1);

            await tab.RefreshJobsAsync();

            if (!kept)
            {
                tab.FilterPopup_FilterApplied(null, new FilterAppliedEventArgs());
            }

            Assert.Equal(kept ? 1 : 0, tab.JobHistoryDataGrid.Items.Count);
            Assert.Equal(kept, tab.JobCountIndicator.Text.Length > 0);
            Assert.Equal(kept, tab.AgentStatusIndicator.Text.Length > 0);
            Assert.Equal(kept, tab.JobHistoryTruncationBanner.Visibility == Visibility.Visible);
            Assert.Equal(kept, tab.LastRefreshedIndicator.Text.Contains("failed", StringComparison.Ordinal));
            Assert.Equal(!kept, tab.NoJobsMessage.Text.Contains("failed", StringComparison.Ordinal));
        });
    }
}
