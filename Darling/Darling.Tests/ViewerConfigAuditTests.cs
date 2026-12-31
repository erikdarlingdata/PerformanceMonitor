/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>#12805: the Viewer's Configuration Audit grids, filled from facts.</summary>
[Collection(ApplicationThemeGuard.CollectionName)]
public sealed class ViewerConfigAuditGridTests
{
    private static Fact Config(string key, double value, double severity = 0) =>
        new() { Source = "config", Key = key, Value = value, Severity = severity };

    private static ViewerServerTab NewTab() => new(
        new ViewerDataService("Host=127.0.0.1;Port=1;Database=darling;Username=darling"),
        new DarlingServer(1, "audit-test", "audit-test", true, null));

    private static T WithTheme<T>(Func<T> body)
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var added = new List<ResourceDictionary>
        {
            new() { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") },
            new() { Source = ThemeManager.SharedStylesUri },
        };
        added.ForEach(app.Resources.MergedDictionaries.Add);
        try
        {
            return body();
        }
        finally
        {
            added.ForEach(d => app.Resources.MergedDictionaries.Remove(d));
        }
    }

    [Fact]
    public void TheSqlServerGrid_ShowsTheAuditsRows_AndSaysSoWhenThereAreNone() => StaTestThread.Run(() => WithTheme(() =>
    {
        var tab = NewTab();
        var grid = (DataGrid)tab.FindName("ConfigAuditGrid");
        var empty = (TextBlock)tab.FindName("ConfigAuditNoDataMessage");

        tab.ShowConfigAudit(ViewerDataService.ConfigAuditRowsFrom(
            [Config("CONFIG_CTFP", 5), Config("CONFIG_MAXDOP", 4), Config("CONFIG_MAX_MEMORY_MB", 2147483647)], 3, 65536));

        var rows = grid.Items.Cast<ConfigAuditGridRow>().ToList();
        Assert.Equal(["cost threshold for parallelism", "max degree of parallelism", "max server memory (MB)"], rows.Select(r => r.Setting));
        Assert.Equal(("warning", "5", "50", HealthSeverity.Warning), (rows[0].Status, rows[0].CurrentText, rows[0].SuggestedText, rows[0].Severity));
        Assert.Equal(ConfigAuditGuidance.SuggestedMaxMemoryMb(65536), rows[2].SuggestedValue);
        Assert.Equal(Visibility.Collapsed, empty.Visibility);

        tab.ShowConfigAudit(null);
        Assert.Empty(grid.Items);
        Assert.Equal(Visibility.Visible, empty.Visibility);
        Assert.Equal("The configuration audit could not be read. The Viewer log has the cause.", empty.Text);

        tab.ShowConfigAudit([]);
        Assert.Equal(Visibility.Visible, empty.Visibility);
        Assert.Equal("No configuration settings to audit.", empty.Text);
        return true;
    }));

    [Fact]
    public void ThePostgresGrid_ShowsAWarningAndANotApplicableRow() => StaTestThread.Run(() => WithTheme(() =>
    {
        var tab = NewTab();
        var grid = (DataGrid)tab.FindName("PgConfigAuditGrid");

        var skipped = Config(PgTargetFactKeys.ConfigCheckpointTimeout, 300);
        tab.ShowPgConfigAudit(PgConfigAuditRows.Build([Config(PgTargetFactKeys.ConfigSharedBuffers, 128, 0.6), skipped], isAurora: true));

        var rows = grid.Items.Cast<PgConfigRecommendation>().ToDictionary(r => r.FactKey);
        var warning = rows[PgTargetFactKeys.ConfigSharedBuffers];
        Assert.Equal(("warning", "128 MB", HealthSeverity.Warning), (warning.Status, warning.CurrentValue, warning.Severity));
        var notApplicable = rows[PgTargetFactKeys.ConfigCheckpointTimeout];
        Assert.Equal(("not_applicable", "5 min", HealthSeverity.Unknown), (notApplicable.Status, notApplicable.CurrentValue, notApplicable.Severity));
        Assert.Equal("not applicable", notApplicable.StatusText);
        return true;
    }));

    [Fact]
    public void ThePostgresGrid_ShowsTheSuggestedValue_AndLeavesARowWithoutOneBlank() => StaTestThread.Run(() => WithTheme(() =>
    {
        var tab = NewTab();
        var grid = (DataGrid)tab.FindName("PgConfigAuditGrid");
        var host = new Fact { Source = "pg_memory", Key = PgTargetFactKeys.HostMemoryPressure };
        host.Metadata[PgTargetScorer.MemoryTotalMinBytesKey] = 64.0 * 1024 * 1024 * 1024;

        tab.ShowPgConfigAudit(PgConfigAuditRows.Build(
            [Config(PgTargetFactKeys.ConfigEffectiveCacheSize, 4096), Config(PgTargetFactKeys.ConfigMaxConnections, 100), host], isAurora: false));

        var column = Assert.Single(grid.Columns.OfType<DataGridTextColumn>(), c => Equals(c.Header, "Suggested"));
        Assert.Equal(nameof(PgConfigRecommendation.SuggestedValue), ((System.Windows.Data.Binding)column.Binding).Path.Path);
        var rows = grid.Items.Cast<PgConfigRecommendation>().ToDictionary(r => r.FactKey);
        var cache = rows[PgTargetFactKeys.ConfigEffectiveCacheSize];
        Assert.Equal(("review", "4 GB", "48 GB"), (cache.Status, cache.CurrentValue, cache.SuggestedValue));
        Assert.Null(rows[PgTargetFactKeys.ConfigMaxConnections].SuggestedValue);
        return true;
    }));
}

/// <summary>#12805: the Viewer's own audit read against a live store.</summary>
[Collection("live-postgres")]
public sealed class ViewerConfigAuditReadTests
{
    private const int ServerId = -1280501;

    [Fact]
    public async Task TheViewersRead_GivesTheAuditsRowsFromTheStore()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the Viewer config audit live test.");
        var ct = TestContext.Current.CancellationToken;

        await using var dataSource = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(connectionString)
        {
            SearchPath = PgSchemaGenerator.SearchPath,
        }.ConnectionString);
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        Task Delete() => DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM server_config WHERE server_id = $1", ServerId);

        await Delete();
        try
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO server_config (config_id, capture_time, server_id, server_name, configuration_name, value_configured, value_in_use, is_dynamic, is_advanced)
VALUES ($1, $2, $3, 'viewer-12805', 'cost threshold for parallelism', 5, 5, true, true)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DateTime.UtcNow), ServerId);

            await using var data = new ViewerDataService(connectionString!);
            var row = Assert.Single(await data.GetConfigAuditAsync(ServerId, "viewer-12805", ct));

            Assert.Equal(("cost threshold for parallelism", "warning", 5, 50), (row.Setting, row.Status, row.CurrentValue, row.SuggestedValue));
        }
        finally
        {
            await Delete();
        }
    }
}
