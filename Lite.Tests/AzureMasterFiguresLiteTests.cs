/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #13667: an Azure SQL Database server added without a database name says that its CPU, waits, memory, tempdb and counters are those of
/// <c>master</c>, in the tools and on the server tab. A server with a database name, and a box server, say nothing.
/// </summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class AzureMasterFiguresLiteTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string Note = "master_figures_note";

    private readonly SharedDuckDbFixture _fixture;
    private readonly string _configDir = Directory.CreateTempSubdirectory("pmlite-13667-").FullName;
    private readonly ServerManager _serverManager;
    private long _nextId = -900_000;

    public AzureMasterFiguresLiteTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _fixture = fixture;
        _serverManager = new ServerManager(_configDir);
    }

    public void Dispose()
    {
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    [Theory]
    [InlineData(5, null, true)]
    [InlineData(5, "master", true)]
    [InlineData(5, "AppDb", false)]
    [InlineData(3, null, false)]
    public async Task EveryToolWithTheseFigures_CarriesTheNoteForAMasterOnly(int edition, string? database, bool expected)
    {
        var server = await AddServerAsync(edition, database);

        foreach (var (tool, json) in await CallAllAsync(server.DisplayName))
        {
            using var doc = JsonDocument.Parse(json);
            Assert.True((HintNote(doc.RootElement) || doc.RootElement.TryGetProperty(Note, out _)) == expected, $"{tool} without data: {json}");
        }

        await ExecAsync(@"INSERT INTO memory_stats
            (collection_id, collection_time, server_id, server_name, total_physical_memory_mb, available_physical_memory_mb,
             target_server_memory_mb, total_server_memory_mb, buffer_pool_mb, system_memory_state)
            VALUES ($1, $2, $3, 'azure-master-test', 65536, 16384, 49152, 49152, 40000, 'Available physical memory is high')",
            _nextId--, DateTime.UtcNow, IdOf(server));

        using var data = JsonDocument.Parse(await McpMemoryTools.GetMemoryStats(new LocalDataService(_fixture.DuckDb), _serverManager, server.DisplayName));
        Assert.False(data.RootElement.TryGetProperty("status", out _));
        Assert.Equal(expected, data.RootElement.TryGetProperty(Note, out _));
    }

    [Theory]
    [InlineData(5, 0, null, true)]
    [InlineData(0, 5, null, true)]
    [InlineData(5, 0, "AppDb", false)]
    [InlineData(3, 0, null, false)]
    public async Task TheServerTab_ShowsTheLineOnTheTabsWithTheseFiguresOnly(int connectedEdition, int storedEdition, string? database, bool expected)
    {
        var server = await AddServerAsync(storedEdition, database);

        List<string> shown = [];
        StaTestThread.Run(async () =>
        {
            await Task.Yield();
            var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            var saved = app.Resources.MergedDictionaries.ToList();
            app.Resources.MergedDictionaries.Clear();
            app.Resources.MergedDictionaries.Add(new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitorLite;component/Themes/DarkTheme.xaml") });
            app.Resources.MergedDictionaries.Add(new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Ui;component/Themes/SharedStyles.xaml") });
            try
            {
                var tab = new ServerTab(server, _fixture.DuckDb, new CredentialResolver(new CredentialService(), null), sqlEngineEdition: connectedEdition);
                await (Task)typeof(ServerTab).GetMethod("RefreshEngineEditionAsync", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.Invoke(tab, null)!;

                var note = (TextBlock)tab.FindName("MasterFiguresNote");
                var tabs = (TabControl)tab.FindName("MainTabControl");
                foreach (var item in tabs.Items.OfType<TabItem>().Reverse())
                {
                    tabs.SelectedItem = item;
                    if (note.Visibility == Visibility.Visible)
                    {
                        shown.Add((string)item.Header);
                    }
                }
            }
            finally
            {
                app.Resources.MergedDictionaries.Clear();
                foreach (var dictionary in saved)
                {
                    app.Resources.MergedDictionaries.Add(dictionary);
                }
            }
        });

        string[] figures = expected ? ["CPU", "Memory", "Overview", "Perfmon", "Wait Stats", "tempdb"] : [];
        Assert.Equal(figures, shown.Order(StringComparer.Ordinal));
    }

    [Fact]
    public void TheAddServerNote_IsForAnAzureSqlDatabaseWithoutADatabaseName()
    {
        Assert.NotNull(AddServerDialog.MasterFiguresNote(5, " "));
        Assert.Null(AddServerDialog.MasterFiguresNote(5, "AppDb"));
        Assert.Null(AddServerDialog.MasterFiguresNote(3, ""));
        Assert.Null(AddServerDialog.MasterFiguresNote(0, ""));
    }

    private static bool HintNote(JsonElement root) =>
        root.TryGetProperty("hints", out var hints) && hints.ValueKind == JsonValueKind.Object && hints.TryGetProperty(Note, out _);

    private async Task<List<(string Tool, string Json)>> CallAllAsync(string name)
    {
        var s = new LocalDataService(_fixture.DuckDb);
        var m = _serverManager;
        return
        [
            ("get_server_summary", await McpHealthTools.GetServerSummary(s, m, name)),
            ("get_cpu_utilization", await McpCpuTools.GetCpuUtilization(s, m, name)),
            ("get_wait_stats", await McpWaitTools.GetWaitStats(s, m, name)),
            ("get_memory_stats", await McpMemoryTools.GetMemoryStats(s, m, name)),
            ("get_resource_semaphore", await McpMemoryTools.GetResourceSemaphore(s, m, name)),
            ("get_memory_grants", await McpMemoryTools.GetMemoryGrants(s, m, name)),
            ("get_tempdb_trend", await McpTempDbTools.GetTempDbTrend(s, m, name)),
            ("get_perfmon_stats", await McpPerfmonTools.GetPerfmonStats(s, m, name)),
        ];
    }

    private static int IdOf(ServerConnection server) =>
        RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));

    private async Task<ServerConnection> AddServerAsync(int storedEdition, string? database)
    {
        var server = new ServerConnection
        {
            Id = Guid.NewGuid().ToString(), ServerName = "azure-master-test", DisplayName = "azure-master-display", DatabaseName = database, IsEnabled = true,
        };
        _serverManager.AddServer(server);
        if (storedEdition != 0)
        {
            await ExecAsync(@"INSERT INTO server_properties
                (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition,
                 cpu_count, hyperthread_ratio, physical_memory_mb, utc_offset_minutes, time_zone_id)
                VALUES ($1, $2, $3, 'azure-master-test', 'SQL Azure', '12.0.2000.8', 'RTM', $4, 2, 1, 16384, 0, 'UTC')",
                _nextId--, DateTime.UtcNow, IdOf(server), storedEdition);
        }

        return server;
    }

    private async Task ExecAsync(string sql, params object[] values)
    {
        using var readLock = _fixture.DuckDb.AcquireReadLock();
        using var connection = _fixture.DuckDb.CreateConnection();
        await connection.OpenAsync();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in values)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value });
        }

        await command.ExecuteNonQueryAsync();
    }
}
