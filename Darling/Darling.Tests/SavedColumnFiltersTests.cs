/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Windows;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #14308: the Viewer's half of <see cref="SavedColumnFilters"/>. The history and drill-down windows and the alert rule dialog
/// have no server scope, so their filters are never saved.
/// </summary>
[Collection("application-theme")] // #8395: changes the application-scope theme
public sealed class SavedColumnFiltersTests
{
    private static readonly Dictionary<string, string> s_removedOnPurpose = new();

    [Fact]
    public void AFilterSavedByTheLastRelease_IsStillSet_OnEveryGrid()
    {
        StaTestThread.Run(() =>
        {
            var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            var added = new[] { new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml"), ThemeManager.SharedStylesUri }
                .Select(source => new ResourceDictionary { Source = source }).ToList();
            added.ForEach(app.Resources.MergedDictionaries.Add);
            try
            {
                var data = new ViewerDataService("Host=127.0.0.1;Port=1;Database=darling;Username=darling");
                var alerts = new AlertsHistoryTab();
                alerts.Initialize(data);
                var jobs = new JobHistoryTab();
                jobs.Initialize(data);
                SavedColumnFilters.Check("Darling/Darling.Tests", s_removedOnPurpose,
                    new FinOpsTab(),
                    new ViewerServerTab(data, new DarlingServer(int.Parse(SavedColumnFilters.ServerId, CultureInfo.InvariantCulture), SavedColumnFilters.ServerName, SavedColumnFilters.ServerDisplayName, true, null)), alerts, jobs);
            }
            finally
            {
                added.ForEach(d => app.Resources.MergedDictionaries.Remove(d));
            }
        });
    }
}
