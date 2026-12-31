/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Windows;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #14308: Lite's half of <see cref="SavedColumnFilters"/>. The history and drill-down windows have no server scope, so their
/// filters are never saved.
/// </summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class SavedColumnFiltersLiteTests
{
    private static readonly Dictionary<string, string> s_removedOnPurpose = new();

    [Fact]
    public void AFilterSavedByTheLastRelease_IsStillSet_OnEveryGrid()
    {
        var dir = Directory.CreateTempSubdirectory("SavedColumnFilters_");
        try
        {
            using var duckDb = new DuckDbInitializer(Path.Combine(dir.FullName, "test.duckdb"));
            StaTestThread.Run(() =>
            {
                var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
                var theme = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitorLite;component/Themes/DarkTheme.xaml") };
                app.Resources.MergedDictionaries.Add(theme);
                try
                {
                    var server = new ServerConnection { Id = SavedColumnFilters.ServerId, ServerName = SavedColumnFilters.ServerName, DisplayName = SavedColumnFilters.ServerDisplayName, IsEnabled = true };
                    var serverTab = new ServerTab(server, duckDb, new CredentialResolver(new CredentialService(), null));
                    try
                    {
                        var data = new LocalDataService(duckDb);
                        var alerts = new AlertsHistoryTab();
                        alerts.Initialize(data, _ => null);
                        var jobs = new JobHistoryTab();
                        jobs.Initialize(data);
                        SavedColumnFilters.Check("Lite.Tests", s_removedOnPurpose, new FinOpsTab(), serverTab, alerts, jobs);
                    }
                    finally
                    {
                        serverTab.StopRefresh();
                    }
                }
                finally
                {
                    app.Resources.MergedDictionaries.Remove(theme);
                }
            });
        }
        finally
        {
            dir.Delete(recursive: true);
        }
    }
}
