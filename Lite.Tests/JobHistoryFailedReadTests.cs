/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Windows.Controls;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#13501: a failed Job History read never leaves another server's runs under the picked server's name.</summary>
public sealed class JobHistoryFailedReadTests
{
    [Theory]
    [InlineData(1, true)]
    [InlineData(2, false)]
    public void AFailedRead_EmptiesAnotherServersRuns_AndKeepsTheSameServers(int picked, bool kept)
    {
        /* A store with no tables: every read throws. */
        var path = Path.Combine(Path.GetTempPath(), $"jobhistory-failed-{Guid.NewGuid():N}.duckdb");
        using var store = new DuckDbInitializer(path);
        StaTestThread.Run(async () =>
        {
            var tab = new JobHistoryTab();
            tab.ServerFilterComboBox.Items.Add(new ComboBoxItem { Content = "first", Tag = "1" });
            tab.ServerFilterComboBox.Items.Add(new ComboBoxItem { Content = "second", Tag = "2" });
            tab.ServerFilterComboBox.SelectedIndex = picked;
            tab.JobHistoryDataGrid.ItemsSource = new[] { new JobHistoryRow { ServerId = 1, JobName = "nightly" } };
            tab.JobCountIndicator.Text = "1 job run";
            tab.AgentStatusIndicator.Text = "Agent: Running";
            tab.JobHistoryWindowTruncatedBanner.Text = "Showing since yesterday";
            tab.Shown.Read(1);

            tab.Initialize(new LocalDataService(store));
            await tab.LoadJobsAsync();

            if (!kept)
            {
                tab.FilterPopup_FilterApplied(null, new FilterAppliedEventArgs());
            }

            Assert.Equal(kept ? 1 : 0, tab.JobHistoryDataGrid.Items.Count);
            Assert.Equal(kept, tab.JobCountIndicator.Text.Length > 0);
            Assert.Equal(kept, tab.AgentStatusIndicator.Text.Length > 0);
            Assert.Equal(kept, tab.JobHistoryWindowTruncatedBanner.Text.Length > 0);
            Assert.Equal(!kept, tab.NoJobsMessage.Text.Contains("failed", StringComparison.Ordinal));
        });
    }
}
