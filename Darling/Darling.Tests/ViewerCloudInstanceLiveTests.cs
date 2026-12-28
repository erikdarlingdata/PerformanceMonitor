/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>#13241: the desktop viewer's cloud data of a Cloud SQL for SQL Server instance, and the resource name it needs.</summary>
/* #1776 own-store: ScratchPostgres mints its own database, so nothing is shared. The collection is for the theme it merges (#8395). */
[Collection("viewer-time-statics")]
public sealed class ViewerCloudInstanceLiveTests
{
    private const int ServerId = 1324101;
    private const string ServerName = "cloud-sql-server";
    private const string ResourceName = "projects/test-project/instances/sql1";

    [Fact]
    public async Task TheDialog_StoresTheCloudSqlNameOfASqlServer_AndABlankBoxClearsIt()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        await viewer.UpsertMonitoredServerAsync(Row(null), ct);

        await SaveWithAsync(viewer, "", ResourceName, ct);
        Assert.Equal(ResourceName, (await viewer.GetMonitoredServerAsync(ServerId, ct))!.GoogleResourceName);

        await SaveWithAsync(viewer, ResourceName, "", ct);
        Assert.Null((await viewer.GetMonitoredServerAsync(ServerId, ct))!.GoogleResourceName);
    }

    [Fact]
    public async Task TheCloudTab_ShowsTheCloudTablesRows_AndAFailedReadLeavesTheOtherPartsFilled()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET is_cloud_sql = TRUE WHERE server_id = $1", ServerId);
        await viewer.UpsertMonitoredServerAsync(Row(ResourceName), ct);
        await SeedAsync(connection, "instance_cloud_events", "instance_cloud_metrics", "instance_cloud_state", "sql1", ct);
        await SeedAsync(connection, "pg_instance_events", "pg_instance_metrics", "pg_instance_cluster", "pg1", ct);

        var server = Assert.Single(await viewer.GetServersAsync(ct), s => s.ServerId == ServerId);
        Assert.True(server.IsCloudSql);
        Assert.True(server.HasGoogleResourceName);

        using var dir = new TempDir();
        var store = new ViewerServerStore(Path.Combine(dir.Path, "servers.json"), new NoSecrets());
        StaTestThread.Run(async () =>
        {
            using var theme = new Theme();
            var tab = new ViewerServerTab(viewer, server, serverStore: store);
            try
            {
                await LoadAsync(tab, "LoadConfigChangesAsync", [null]);
                Assert.Equal(Visibility.Visible, ((TabItem)tab.FindName("CloudInstanceTab")).Visibility);
                Assert.Equal(["sql1"], Items<PgDisplay.InstanceEventRow>(tab, "CloudEventsGrid").Select(r => r.SourceId));
                Assert.Equal(["sql1"], Items<PgDisplay.InstanceSignalRow>(tab, "CloudSignalsGrid").Select(r => r.SourceId));
                Assert.Equal(["sql1"], Items<PgDisplay.InstanceClusterRow>(tab, "CloudStateGrid").Select(r => r.Name));

                server.HasGoogleResourceName = false;
                await LoadAsync(tab, "LoadCloudInstanceAsync", [DateTime.UtcNow.AddDays(-9), DateTime.UtcNow.AddDays(-8), null]);
                foreach (var note in new[] { "CloudEventsNote", "CloudSignalsNote", "CloudStateNote" })
                {
                    Assert.Contains("Google resource name", ((TextBlock)tab.FindName(note)).Text, StringComparison.Ordinal);
                }

                await DarlingMcpTestData.ExecAsync(connection, ct, "DROP TABLE collect.instance_cloud_metrics CASCADE");
                await LoadAsync(tab, "LoadConfigChangesAsync", [null]);
                Assert.Null(((DataGrid)tab.FindName("CloudSignalsGrid")).ItemsSource);
                Assert.Single(Items<PgDisplay.InstanceEventRow>(tab, "CloudEventsGrid"));

                ((DataGrid)tab.FindName("CloudEventsGrid")).ItemsSource = null;
                await DarlingMcpTestData.ExecAsync(connection, ct, "DROP TABLE collect.server_config CASCADE");
                await LoadAsync(tab, "LoadConfigChangesAsync", [null]);
                Assert.NotNull(tab.PartialFailureText);
                Assert.Single(Items<PgDisplay.InstanceEventRow>(tab, "CloudEventsGrid"));

                server.IsCloudSql = false;
                await LoadAsync(tab, "LoadCloudInstanceAsync", [DateTime.UtcNow.AddHours(-1), DateTime.UtcNow, null]);
                Assert.Equal(Visibility.Collapsed, ((TabItem)tab.FindName("CloudInstanceTab")).Visibility);
            }
            finally
            {
                tab.Dispose();
            }
        });
    }

    /// <summary>#13242: on Amazon RDS the tab shows with no Google name, an empty part says what the newest run lacked, and the dialog keeps an AWS role.</summary>
    [Fact]
    public async Task ASqlServerOnRds_ShowsTheTab_SaysWhatIsMissing_AndKeepsItsRole()
    {
        const string role = "arn:aws:iam::123456789012:role/monitor";
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET is_aws_rds = TRUE WHERE server_id = $1", ServerId);
        await viewer.UpsertMonitoredServerAsync(Row(null), ct);
        await SeedAsync(connection, "instance_cloud_events", "instance_cloud_metrics", "instance_cloud_state", "solo", ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.instance_cloud_metrics");
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
VALUES (1, $1, $2, 'instance_cloud_metrics', $3, 1, 'SUCCESS', 0, $4), (2, $1, $2, 'instance_cloud_events', $3, 1, 'SUCCESS', 0, $4)",
            ServerId, ServerName, DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-2)), "No AWS credentials were found - " + CollectorHealthClassifier.DidNotLookNoteWords);

        var server = Assert.Single(await viewer.GetServersAsync(ct), s => s.ServerId == ServerId);
        using var dir = new TempDir();
        var store = new ViewerServerStore(Path.Combine(dir.Path, "servers.json"), new NoSecrets());
        StaTestThread.Run(async () =>
        {
            using var theme = new Theme();
            var tab = new ViewerServerTab(viewer, server, serverStore: store);
            try
            {
                await LoadAsync(tab, "LoadConfigChangesAsync", [null]);
                Assert.Equal(Visibility.Visible, ((TabItem)tab.FindName("CloudInstanceTab")).Visibility);
                Assert.Equal(["solo"], Items<PgDisplay.InstanceEventRow>(tab, "CloudEventsGrid").Select(r => r.SourceId));
                Assert.StartsWith("No AWS credentials were found", ((TextBlock)tab.FindName("CloudSignalsNote")).Text, StringComparison.Ordinal);
                Assert.Contains("No AWS credentials were found", ((TextBlock)tab.FindName("CloudEventsNote")).Text, StringComparison.Ordinal);
            }
            finally
            {
                tab.Dispose();
            }
        });

        await SaveWithAsync(viewer, "", role, ct, "AwsRoleBox");
        Assert.Equal(role, (await viewer.GetMonitoredServerAsync(ServerId, ct))!.AwsRoleArn);
    }

    [Fact]
    public async Task TheCloudTab_ShowsForAnAzureSqlServer_AndNamesTheMissingAzureId()
    {
        const string Host = "orders-sql.database.windows.net";
        const string Id = "/subscriptions/11111111-2222-3333-4444-555555555555/resourceGroups/rg/providers/Microsoft.Sql/servers/orders-sql";
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, Host, ct);
        var row = Row(null);
        row.Host = Host;
        await viewer.UpsertMonitoredServerAsync(row, ct);
        await SaveWithAsync(viewer, "", Id, ct, "AzureResourceIdBox");
        Assert.Equal(Id, (await viewer.GetMonitoredServerAsync(ServerId, ct))!.AzureResourceId);
        await SeedAsync(connection, "instance_cloud_events", "instance_cloud_metrics", "instance_cloud_state", "orders", ct);

        var server = Assert.Single(await viewer.GetServersAsync(ct), s => s.ServerId == ServerId);
        Assert.True(server.IsAzureSql);
        Assert.True(server.HasAzureResourceId);

        using var dir = new TempDir();
        var store = new ViewerServerStore(Path.Combine(dir.Path, "servers.json"), new NoSecrets());
        StaTestThread.Run(async () =>
        {
            using var theme = new Theme();
            var tab = new ViewerServerTab(viewer, server, serverStore: store);
            try
            {
                await LoadAsync(tab, "LoadConfigChangesAsync", [null]);
                Assert.Equal(Visibility.Visible, ((TabItem)tab.FindName("CloudInstanceTab")).Visibility);
                Assert.Equal(["orders"], Items<PgDisplay.InstanceEventRow>(tab, "CloudEventsGrid").Select(r => r.SourceId));

                server.HasAzureResourceId = false;
                await LoadAsync(tab, "LoadConfigChangesAsync", [null]);
                Assert.Contains("Azure resource id", ((TextBlock)tab.FindName("CloudEventsNote")).Text, StringComparison.Ordinal);
                await LoadAsync(tab, "LoadCloudInstanceAsync", [DateTime.UtcNow.AddDays(-9), DateTime.UtcNow.AddDays(-8), null]);
                foreach (var note in new[] { "CloudEventsNote", "CloudSignalsNote", "CloudStateNote" })
                {
                    Assert.Contains("Azure resource id", ((TextBlock)tab.FindName(note)).Text, StringComparison.Ordinal);
                }
            }
            finally
            {
                tab.Dispose();
            }
        });
    }

    private static T[] Items<T>(ViewerServerTab tab, string grid) =>
        ((DataGrid)tab.FindName(grid)).ItemsSource!.Cast<T>().ToArray();

    private static Task LoadAsync(ViewerServerTab tab, string method, object?[] arguments) =>
        (Task)typeof(ViewerServerTab).GetMethod(method, BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(tab, arguments)!;

    /// <summary>Opens the edit dialog on the stored row, checks what the box shows, types <paramref name="typed"/> and saves the row it builds.</summary>
    private static async Task SaveWithAsync(ViewerDataService viewer, string shown, string typed, CancellationToken ct, string boxName = "GoogleResourceNameBox")
    {
        var opened = (await viewer.GetMonitoredServerAsync(ServerId, ct))!;
        using var dir = new TempDir();
        var built = StaTestThread.Run(() =>
        {
            using var theme = new Theme();
            var secrets = new NoSecrets();
            var servers = new ViewerServerStore(Path.Combine(dir.Path, "servers.json"), secrets);
            var profiles = new ViewerProfileStore(servers, Path.Combine(dir.Path, "profiles.json"), secrets);
            var dialog = new AddServerDialog(viewer, servers, profiles, opened, isFavorite: false);
            var box = (TextBox)dialog.FindName(boxName);
            Assert.Equal(shown, box.Text);
            box.Text = typed;
            var row = dialog.BuildRowFromForm(out var error, out _);
            Assert.Null(error);
            dialog.Close();
            return row!;
        });
        await viewer.UpsertMonitoredServerAsync(built, ct);
    }

    private static async Task SeedAsync(NpgsqlConnection connection, string events, string metrics, string state, string source, CancellationToken ct)
    {
        var at = DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-10));
        await DarlingMcpTestData.ExecAsync(connection, ct,
            $@"INSERT INTO collect.{events} (collection_id, collection_time, server_id, server_name, event_time, source_type, source_id, event_kind, categories, message)
VALUES (1, $1, $2, $3, $1, 'instance', $4, 'restart', 'test', 'restarted')", at, ServerId, ServerName, source);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            $@"INSERT INTO collect.{metrics} (collection_id, collection_time, server_id, server_name, metric_time, source_id, metric_name, metric_value, unit)
VALUES (1, $1, $2, $3, $1, $4, 'disk', 1000, 'bytes')", at, ServerId, ServerName, source);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            $@"INSERT INTO collect.{state} (collection_id, collection_time, server_id, server_name, row_kind, item_id, role, observed_time)
VALUES (1, $1, $2, $3, 'member', $4, 'primary', $1)", at, ServerId, ServerName, source);
    }

    private static MonitoredServerRow Row(string? resourceName) => new()
    {
        ServerId = ServerId, Name = ServerName, Host = "cloud-sql.example.test", Auth = "windows", EncryptMode = "Mandatory",
        GoogleResourceName = resourceName,
    };

    private static async Task<ScratchPostgres> MigratedStoreAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live cloud instance tests.");
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        return scratch;
    }

    private sealed class TempDir : IDisposable
    {
        public string Path { get; } = Directory.CreateTempSubdirectory("darling-13241-").FullName;

        public void Dispose() => Directory.Delete(Path, recursive: true);
    }

    private sealed class Theme : IDisposable
    {
        private readonly Application _app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        private readonly ResourceDictionary[] _theme =
        [
            new() { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") },
            new() { Source = ThemeManager.SharedStylesUri },
        ];

        public Theme()
        {
            foreach (var dictionary in _theme)
            {
                _app.Resources.MergedDictionaries.Add(dictionary);
            }
        }

        public void Dispose()
        {
            foreach (var dictionary in _theme)
            {
                _app.Resources.MergedDictionaries.Remove(dictionary);
            }
        }
    }

    private sealed class NoSecrets : IViewerServerSecretStore
    {
        public void Save(string id, string username, string password) { }
        public (string Username, string Password)? Find(string id) => null;
        public void Delete(string id) { }
    }
}
