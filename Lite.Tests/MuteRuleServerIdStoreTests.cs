/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Text.Json;
using System.Threading.Tasks;
using System.Windows;
using DuckDB.NET.Data;
using Hardcodet.Wpf.TaskbarNotification;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#14263: a mute rule made from an alert or a snooze holds the server's id, so another server with the same display name
/// still alerts. A rule without an id matches by name.</summary>
[Collection("application-theme")]
public sealed class MuteRuleServerIdStoreTests : IDisposable
{
    private const string SharedName = "shared-name";
    private const string Metric = "High CPU";
    private const int ServerA = 101;
    private const int ServerB = -202;

    private readonly string _tempDir;
    private readonly string _dbPath;

    public MuteRuleServerIdStoreTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _dbPath = Path.Combine(_tempDir, "test.duckdb");
    }

    public void Dispose()
    {
        try
        {
            Directory.Delete(_tempDir, recursive: true);
        }
        catch (IOException)
        {
            /* Best-effort cleanup */
        }
    }

    [Fact]
    public async Task TheStore_KeepsTheServerId_UntilAnEditNamesAnotherServer()
    {
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();
        var store = new DuckDbMuteRuleStore(initializer);
        var service = NewService(store);
        await service.AddRuleAsync(new MuteRule { Id = "r", ServerName = SharedName, ServerId = ServerB, MetricName = Metric });
        Assert.Equal(ServerB, (await store.LoadAllAsync()).Single().ServerId);

        /* An editor that does not know the id leaves it alone. */
        Assert.True(await service.UpdateRuleAsync(new MuteRule { Id = "r", ServerName = SharedName.ToUpperInvariant(), MetricName = Metric, Reason = "edited" }));
        var stored = (await store.LoadAllAsync()).Single();
        Assert.Equal(("edited", (int?)ServerB), (stored.Reason, stored.ServerId));
        Assert.Equal(ServerB, service.GetRules().Single().ServerId);

        var renamed = stored.Clone();
        renamed.ServerName = "another-server";
        Assert.True(await service.UpdateRuleAsync(renamed));
        Assert.Null((await store.LoadAllAsync()).Single().ServerId);
        Assert.Null(service.GetRules().Single().ServerId);
    }

    [Fact]
    public async Task AStoreFromV99_GainsTheColumn_AndItsRulesStillMatchByName()
    {
        using (var fresh = new DuckDbInitializer(_dbPath))
        {
            await fresh.InitializeAsync();
        }

        using (var conn = new DuckDBConnection($"Data Source={_dbPath}"))
        {
            await conn.OpenAsync();
            await ExecAsync(conn, "ALTER TABLE config_mute_rules DROP COLUMN IF EXISTS server_id");
            await ExecAsync(conn, $"INSERT INTO config_mute_rules (id, enabled, created_at_utc, server_name, metric_name) VALUES ('old', TRUE, TIMESTAMP '2026-10-01 00:00:00', '{SharedName}', '{Metric}')");
            await ExecAsync(conn, "DELETE FROM schema_version");
            await ExecAsync(conn, "INSERT INTO schema_version (version) VALUES (99)");
        }

        using var upgraded = new DuckDbInitializer(_dbPath);
        await upgraded.InitializeAsync();
        var store = new DuckDbMuteRuleStore(upgraded);
        var service = NewService(store);
        await service.LoadAsync();
        Assert.Null(service.GetRules().Single().ServerId);
        Assert.Equal((true, true), Muted(service));

        await store.InsertAsync(new MuteRule { Id = "new", ServerName = SharedName, ServerId = ServerA, MetricName = Metric });
        Assert.Equal(ServerA, (await store.LoadAllAsync()).Single(r => r.Id == "new").ServerId);
    }

    /// <summary>An alert row without an id makes a rule by name, which covers both servers.</summary>
    [Theory]
    [InlineData(ServerA, false)]
    [InlineData(0, true)]
    public async Task MuteThisAlert_SilencesTheAlertsOwnServer(int rowServerId, bool otherServerMuted)
    {
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();
        var store = new DuckDbMuteRuleStore(initializer);
        var row = new AlertHistoryRow { ServerId = rowServerId, ServerName = SharedName, StoredServerName = SharedName, MetricName = Metric };

        await store.InsertAsync(SaveFrom(AlertsHistoryTab.MuteContextFor(row)));

        var service = NewService(store);
        await service.LoadAsync();
        Assert.Equal((true, otherServerMuted), Muted(service));
    }

    [Fact]
    public async Task ASnooze_SilencesTheAlertsOwnServerOnly()
    {
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();
        var service = NewService(new DuckDbMuteRuleStore(initializer));

        StaTestThread.Run(async () =>
        {
            var balloon = new SnoozeBalloon("t", "m", BalloonIcon.Warning, SharedName, Metric, service, () => { }, ServerA);
            await balloon.Snooze(TimeSpan.FromHours(1));
        });

        Assert.Equal((true, false), Muted(service));
    }

    /// <summary>A rule for one of the two servers is narrower than a rule by name, so it does not stand in for one.</summary>
    [Fact]
    public async Task CreateMuteRule_ByName_IsNotRefusedForARuleWithAnId()
    {
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();
        var service = NewService(new DuckDbMuteRuleStore(initializer));
        await service.AddRuleAsync(new MuteRule { ServerName = SharedName, ServerId = ServerA, MetricName = Metric });

        var answer = await McpAlertTools.CreateMuteRuleAsync(service, Path.Combine(_tempDir, "archive"), SharedName, Metric, null, null, null, null, null, null, null);

        using var doc = JsonDocument.Parse(answer);
        Assert.Equal("created", doc.RootElement.GetProperty("status").GetString());
        Assert.Equal((true, true), Muted(service));
    }

    private static MuteRuleService NewService(IMuteRuleStore store) => new(store, new AppLoggerAdapter<MuteRuleService>());

    /// <summary>Whether each server's alert is muted, asked as the alert engine asks it.</summary>
    private static (bool A, bool B) Muted(MuteRuleService service) => (
        service.IsAlertMuted(new AlertMuteContext { ServerName = SharedName, ServerId = ServerA, MetricName = Metric }),
        service.IsAlertMuted(new AlertMuteContext { ServerName = SharedName, ServerId = ServerB, MetricName = Metric }));

    private static MuteRule SaveFrom(AlertMuteContext context) =>
        StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
        {
            var dialog = new MuteRuleDialog(context);
            try
            {
                typeof(MuteRuleDialog).GetMethod("Save_Click", BindingFlags.Instance | BindingFlags.NonPublic)!
                    .Invoke(dialog, new object?[] { null, new RoutedEventArgs() });
            }
            catch (TargetInvocationException ex) when (ex.InnerException is InvalidOperationException)
            {
                /* A dialog that was never shown cannot take a DialogResult: that is the last statement of a valid save. */
            }
            finally
            {
                dialog.Close();
            }

            return dialog.Rule;
        }));

    private static async Task ExecAsync(DuckDBConnection conn, string sql)
    {
        using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync();
    }
}
