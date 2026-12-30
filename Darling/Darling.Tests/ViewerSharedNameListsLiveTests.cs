/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each live fact mints its own scratch database through ScratchPostgres and never touches another one. */

/// <summary>#14157: Server Inventory, Server Actions and Mute Rules show a server's address when another server has its name.</summary>
[Collection("application-theme")]
public sealed class ViewerSharedNameListsLiveTests
{
    private const string SalesA = "Sales Reporting (sql-a.example.com)";
    private const string SalesB = "Sales Reporting (sql-b.example.com)";

    [Fact]
    public async Task ServerInventory_ShowsTheAddressOfASharedName()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var viewer = new ViewerDataService(ViewerConnection(scratch));
        await viewer.GetManagedServersAsync(ct);

        var shown = (await viewer.GetServerInventoryAsync(cancellationToken: ct)).OrderBy(r => r.ServerId).Select(r => (r.ServerId, r.ServerName));

        Assert.Equal([(7, SalesA), (8, SalesB), (9, "Billing")], shown);
    }

    [Fact]
    public async Task ServerActions_ShowTheAddressOfASharedName()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var viewer = new ViewerDataService(ViewerConnection(scratch));
        await viewer.GetManagedServersAsync(ct);

        StaTestThread.Run(() => WithThemeAsync(async () =>
        {
            var tab = new ServerActionsTab();
            tab.Initialize(viewer, readOnly: false, "tester");
            await tab.LoadAsync();

            var shown = ((DataGrid)tab.FindName("ServersGrid")).Items.Cast<ServerActionViewRow>()
                .Select(r => (r.ServerId, r.ServerName)).Distinct().OrderBy(r => r.ServerId);
            Assert.Equal([(7, SalesA), (8, SalesB), (9, "Billing")], shown);
        }));
    }

    [Fact]
    public async Task MuteRules_ShowTheAddressOnlyOnARuleForOneServer()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var viewer = new ViewerDataService(ViewerConnection(scratch));
        await viewer.GetManagedServersAsync(ct);
        await viewer.InsertMuteRuleAsync(Rule("only-b", 8, "Sales Reporting"), ct);
        await viewer.InsertMuteRuleAsync(Rule("both", null, "Sales Reporting"), ct);
        await viewer.InsertMuteRuleAsync(Rule("renamed", 9, "Sales Reporting"), ct);
        await viewer.InsertMuteRuleAsync(Rule("gone", 99, "Sales Reporting"), ct);
        var nightly = Rule("billing", 9, "Billing");
        (nightly.RecurStartTime, nightly.RecurEndTime, nightly.RecurTimeZone) = (new TimeOnly(22, 0), new TimeOnly(2, 0), "UTC");
        await viewer.InsertMuteRuleAsync(nightly, ct);

        StaTestThread.Run(() => WithThemeAsync(async () =>
        {
            var window = new MuteRulesWindow(viewer);
            try
            {
                StaTestThread.ShowOffScreen(window);
                var grid = (DataGrid)window.FindName("RulesGrid");
                await TestWait.UntilAsync(() => grid.Items.Count == 5, "the rules to load", TimeSpan.FromSeconds(30), ct);
                grid.UpdateLayout();

                string Cell(object row, string header) =>
                    ((TextBlock)grid.Columns.Single(c => (string)c.Header == header).GetCellContent(row)).Text;
                var shown = grid.Items.Cast<object>().ToDictionary(row => Cell(row, "Reason"), row => Cell(row, "Server"));
                Assert.Equal(
                    new Dictionary<string, string>
                    {
                        ["only-b"] = SalesB, ["both"] = "Sales Reporting", ["billing"] = "Billing", ["renamed"] = "Billing", ["gone"] = "Sales Reporting",
                    }, shown);
                var matches = grid.Items.Cast<object>().ToDictionary(row => Cell(row, "Reason"), row => Cell(row, "Matches"));
                Assert.Contains(SalesB, matches["only-b"], StringComparison.Ordinal);
                Assert.DoesNotContain("#", matches["only-b"], StringComparison.Ordinal);
                Assert.DoesNotContain("sql-", matches["both"], StringComparison.Ordinal);

                /* A click on a header sorts by the column's sort path. */
                var schedule = grid.Columns.Single(c => (string)c.Header == "Schedule").SortMemberPath;
                grid.Items.SortDescriptions.Add(new SortDescription(schedule, ListSortDirection.Descending));
                grid.UpdateLayout();
                Assert.Equal("billing", Cell(grid.Items[0], "Reason"));
            }
            finally
            {
                window.Close();
            }
        }));
    }

    private static MuteRule Rule(string id, int? serverId, string serverName) => new()
    {
        Id = id,
        Enabled = true,
        CreatedAtUtc = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc),
        ServerId = serverId,
        ServerName = serverName,
        MetricName = "High CPU",
        Reason = id,
    };

    private static async Task WithThemeAsync(Func<Task> body)
    {
        var theme = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") };
        Application.Current!.Resources.MergedDictionaries.Add(theme);
        try
        {
            await body();
        }
        finally
        {
            Application.Current!.Resources.MergedDictionaries.Remove(theme);
        }
    }

    private static string ViewerConnection(ScratchPostgres scratch) =>
        new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;

    /// <summary>Two servers named Sales Reporting (7 and 8) and one named Billing (9), all configured and collected once.</summary>
    private static async Task<ScratchPostgres> MigratedStoreAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live shared name tests.");
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(ViewerConnection(scratch));
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, null, ct);
        await using var command = new NpgsqlCommand(
            "INSERT INTO config.config_service (id) VALUES (1) ON CONFLICT (id) DO NOTHING; "
            + "INSERT INTO config.config_monitored_servers (server_id, name, host, is_enabled) VALUES "
            + "(7, 'Sales Reporting', 'sql-a.example.com', TRUE), (8, 'Sales Reporting', 'sql-b.example.com', TRUE), (9, 'Billing', 'sql-c.example.com', TRUE); "
            + "INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date) "
            + "SELECT server_id, host, name, TRUE, 16, now(), now() FROM config.config_monitored_servers; "
            + "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition) "
            + "SELECT server_id, now() AT TIME ZONE 'UTC', server_id, host, 'Developer Edition', '16.0.4000.1', 'RTM', 3 FROM config.config_monitored_servers", connection);
        await command.ExecuteNonQueryAsync(ct);
        return scratch;
    }
}
