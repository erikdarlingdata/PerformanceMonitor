/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Text.Json;
using System.Threading.Tasks;
using System.Windows;
using DuckDB.NET.Data;
using Hardcodet.Wpf.TaskbarNotification;
using PerformanceMonitor.Common;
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

        var opened = service.GetRules().Single();
        var edited = SaveFrom(() => new MuteRuleDialog(opened), SharedName.ToUpperInvariant());
        Assert.Equal(MuteRuleEditResult.Saved, await service.UpdateRuleAsync(edited, opened));
        Assert.Equal((SharedName.ToUpperInvariant(), (int?)ServerB), await StoredServerAsync(store));
        Assert.Equal(ServerB, service.GetRules().Single().ServerId);

        opened = service.GetRules().Single();
        var renamed = SaveFrom(() => new MuteRuleDialog(opened), "another-server");
        Assert.Equal(MuteRuleEditResult.Saved, await service.UpdateRuleAsync(renamed, opened));
        Assert.Equal(("another-server", (int?)null), await StoredServerAsync(store));
        Assert.Null(service.GetRules().Single().ServerId);
    }

    /// <summary>The list shows the server's name of today and the edit window the saved one, so the name of today, with or without
    /// the address, still means the rule's own server.</summary>
    [Theory]
    [InlineData("shared-name", "shared-name", ServerA)]
    [InlineData("SHARED-NAME (host-a)", "shared-name", ServerA)]
    [InlineData("shared-name (host-b)", "shared-name (host-b)", null)]
    [InlineData("Other", "Other", null)]
    public void AnEditThatTypesTheServersNameOfToday_KeepsItsId(string typed, string savedName, int? savedId)
    {
        var listed = SharedServerNames.Of([(ServerA, SharedName, "host-a"), (ServerB, SharedName, "host-b"), (ServerC, "Other", "host-c")]);
        var opened = new MuteRule { Id = "r", ServerName = "old-name", ServerId = ServerA, MetricName = Metric };

        var edited = SaveFrom(() => new MuteRuleDialog(opened, listed), typed);

        Assert.Equal((savedName, savedId), (edited.ServerName, edited.ServerId));
    }

    [Fact]
    public async Task UpdateMuteRule_WithTheServersNameOfToday_KeepsItsId_AndSoDoesItsUndo()
    {
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();
        var store = new DuckDbMuteRuleStore(initializer);
        var service = NewService(store);
        await service.AddRuleAsync(new MuteRule { Id = "r", ServerName = "old-name", ServerId = ServerA, MetricName = Metric });

        using var updated = JsonDocument.Parse(await McpAlertTools.UpdateMuteRuleAsync(service, Archive, "r", $"{{\"server_name\":\"{SharedName}\"}}", Registered));
        Assert.Equal((SharedName, (int?)ServerA), await StoredServerAsync(store));
        Assert.Equal((true, false), Muted(service));

        var args = updated.RootElement.GetProperty("undo").GetProperty("arguments");
        await McpAlertTools.UpdateMuteRuleAsync(service, Archive, "r", args.GetProperty("changes_json").GetString()!, Registered);
        Assert.Equal((SharedName, (int?)ServerA), await StoredServerAsync(store));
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

        await store.InsertAsync(SaveFrom(() => new MuteRuleDialog(AlertsHistoryTab.MuteContextFor(row))));

        var service = NewService(store);
        await service.LoadAsync();
        Assert.Equal((true, otherServerMuted), Muted(service));
    }

    /// <summary>#14614: an ended alert's row is stored under its closing title, which no alert has.</summary>
    [Fact]
    public void MuteThisAlert_OnAnEndedAlertsRow_SilencesTheAlertItEnds()
    {
        var row = new AlertHistoryRow
        {
            ServerId = ServerA, ServerName = SharedName, StoredServerName = SharedName,
            MetricName = "CPU Resolved", ContextJson = $"{{\"Resolves\":\"{Metric}\"}}",
        };

        var rule = SaveFrom(() => new MuteRuleDialog(AlertsHistoryTab.MuteContextFor(row)));

        Assert.True(rule.MatchesAt(new AlertMuteContext { ServerName = SharedName, ServerId = ServerA, MetricName = Metric }, DateTime.UtcNow));
    }

    /// <summary>#14614: the row of an ended per-database alert names its database only in the context JSON.</summary>
    [Theory]
    [InlineData("Database State", "Sales", "Sales")]
    [InlineData("Forced Plan Failing", "forceplan:Sales:2026:41:7", "Sales:2026")]
    public void MuteThisAlert_OnAnEndedAlertsRow_SilencesItsDatabaseOnly(string metric, string subject, string database)
    {
        var stored = PerformanceMonitor.Alerting.AlertResolutionRecords.BuildResolutionRecord(
            new PerformanceMonitor.Alerting.AlertResolution("101", SharedName, metric, metric + " Resolved", "back to normal", subject));
        var row = new AlertHistoryRow
        {
            ServerId = ServerA, ServerName = SharedName, StoredServerName = SharedName,
            MetricName = stored.MetricName, DetailText = stored.DetailText, ContextJson = stored.ContextJson,
        };

        var rule = SaveFrom(() => new MuteRuleDialog(AlertsHistoryTab.MuteContextFor(row)));

        AlertMuteContext Fire(string name) => new() { ServerName = SharedName, ServerId = ServerA, MetricName = metric, DatabaseName = name };
        Assert.True(rule.MatchesAt(Fire(database), DateTime.UtcNow));
        Assert.False(rule.MatchesAt(Fire("Other"), DateTime.UtcNow));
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

        var answer = await McpAlertTools.CreateMuteRuleAsync(service, Archive, SharedName, Metric, null, null, null, null, null, null, null);

        using var doc = JsonDocument.Parse(answer);
        Assert.Equal("created", doc.RootElement.GetProperty("status").GetString());
        Assert.Equal((true, true), Muted(service));
    }

    /// <summary>A deleted rule for one of two servers with the same name comes back for that server only.</summary>
    [Fact]
    public async Task TheUndoOfADelete_SilencesTheSameServerOnly()
    {
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();
        var service = NewService(new DuckDbMuteRuleStore(initializer));
        await service.AddRuleAsync(new MuteRule { Id = "r", ServerName = SharedName, ServerId = ServerA, MetricName = Metric });

        using var deleted = JsonDocument.Parse(await McpAlertTools.DeleteMuteRuleAsync(service, Archive, "r"));
        Assert.Equal((false, false), Muted(service));
        var args = deleted.RootElement.GetProperty("undo").GetProperty("arguments");
        int? serverId = args.TryGetProperty("server_id", out var id) ? id.GetInt32() : null;
        await McpAlertTools.CreateMuteRuleAsync(service, Archive, args.GetProperty("server_name").GetString(), args.GetProperty("metric_name").GetString(),
            null, null, null, null, null, null, null, server_id: serverId, serverNames: Registered);

        Assert.Equal((true, false), Muted(service));
    }

    [Fact]
    public async Task TheUndoOfAChangedServerName_SilencesTheSameServerOnly()
    {
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();
        var store = new DuckDbMuteRuleStore(initializer);
        var service = NewService(store);
        await service.AddRuleAsync(new MuteRule { Id = "r", ServerName = SharedName, ServerId = ServerA, MetricName = Metric });

        using var updated = JsonDocument.Parse(await McpAlertTools.UpdateMuteRuleAsync(service, Archive, "r", "{\"server_name\":\"Other\"}", Registered));
        Assert.Equal((false, false), Muted(service));
        Assert.Equal(("Other", (int?)ServerC), await StoredServerAsync(store));

        var args = updated.RootElement.GetProperty("undo").GetProperty("arguments");
        await McpAlertTools.UpdateMuteRuleAsync(service, Archive, "r", args.GetProperty("changes_json").GetString()!, Registered);
        Assert.Equal((true, false), Muted(service));
    }

    [Fact]
    public async Task UpdateMuteRule_SetsAndClearsTheServerId_AndRefusesAnUnknownOne()
    {
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();
        var store = new DuckDbMuteRuleStore(initializer);
        var service = NewService(store);
        await service.AddRuleAsync(new MuteRule { Id = "r", ServerName = SharedName, MetricName = Metric });

        async Task<string> UpdateAsync(string value)
        {
            using var answer = JsonDocument.Parse(await McpAlertTools.UpdateMuteRuleAsync(service, Archive, "r", "{\"server_id\":" + value + "}", Registered));
            return answer.RootElement.GetProperty("status").GetString()!;
        }

        Assert.Equal("updated", await UpdateAsync(ServerB.ToString(CultureInfo.InvariantCulture)));
        Assert.Equal((false, true), Muted(service));
        Assert.Equal("invalid", await UpdateAsync("999"));
        Assert.Equal("invalid", await UpdateAsync("\"x\""));
        Assert.Equal((SharedName, (int?)ServerB), await StoredServerAsync(store));
        Assert.Equal("updated", await UpdateAsync("null"));
        Assert.Equal((SharedName, (int?)null), await StoredServerAsync(store));
        Assert.Equal((true, true), Muted(service));
    }

    [Fact]
    public async Task CreateMuteRule_WithAServerId_TakesTheRegisteredName_AndRefusesAnUnknownOne()
    {
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();
        var store = new DuckDbMuteRuleStore(initializer);
        var service = NewService(store);

        async Task<JsonElement> CreateAsync(int id)
        {
            using var answer = JsonDocument.Parse(await McpAlertTools.CreateMuteRuleAsync(service, Archive, null, Metric, null, null, null, null, null, null, null,
                server_id: id, serverNames: Registered));
            return answer.RootElement.Clone();
        }

        Assert.Equal("invalid", (await CreateAsync(999)).GetProperty("status").GetString());
        Assert.Empty(await store.LoadAllAsync());

        Assert.Equal(ServerA, (await CreateAsync(ServerA)).GetProperty("mute_rule").GetProperty("server_id").GetInt32());
        Assert.Equal((SharedName, (int?)ServerA), await StoredServerAsync(store));
        Assert.Equal((true, false), Muted(service));
    }

    [Fact]
    public async Task ARuleWithAnId_NeverHoldsAnotherServersName()
    {
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();
        var store = new DuckDbMuteRuleStore(initializer);
        var service = NewService(store);

        static string StatusOf(string json)
        {
            using var answer = JsonDocument.Parse(json);
            return answer.RootElement.GetProperty("status").GetString()!;
        }

        Task<string> CreateAsync(string name) => McpAlertTools.CreateMuteRuleAsync(service, Archive, name, Metric, null, null, null, null, null, null, null,
            server_id: ServerA, serverNames: Registered);

        Assert.Equal("invalid", StatusOf(await CreateAsync("Other")));
        Assert.Empty(await store.LoadAllAsync());
        Assert.Equal("created", StatusOf(await CreateAsync("my label")));
        Assert.Equal((SharedName, (int?)ServerA), await StoredServerAsync(store));

        var id = Assert.Single(await store.LoadAllAsync()).Id;
        Task<string> UpdateAsync(string changes) => McpAlertTools.UpdateMuteRuleAsync(service, Archive, id, changes, Registered);
        Assert.Equal("invalid", StatusOf(await UpdateAsync($"{{\"server_id\":{ServerA},\"server_name\":\"Other\"}}")));

        using var moved = JsonDocument.Parse(await UpdateAsync($"{{\"server_id\":{ServerC}}}"));
        Assert.Equal(("Other", (int?)ServerC), await StoredServerAsync(store));
        await UpdateAsync(moved.RootElement.GetProperty("undo").GetProperty("arguments").GetProperty("changes_json").GetString()!);
        Assert.Equal((SharedName, (int?)ServerA), await StoredServerAsync(store));
    }

    private const int ServerC = 303;

    private static readonly Dictionary<int, string> Registered = new() { [ServerA] = SharedName, [ServerB] = SharedName, [ServerC] = "Other" };

    private string Archive => Path.Combine(_tempDir, "archive");

    private static async Task<(string? Name, int? Id)> StoredServerAsync(DuckDbMuteRuleStore store)
    {
        var rule = (await store.LoadAllAsync()).Single();
        return (rule.ServerName, rule.ServerId);
    }

    private static MuteRuleService NewService(IMuteRuleStore store) => new(store, new AppLoggerAdapter<MuteRuleService>());

    /// <summary>Whether each server's alert is muted, asked as the alert engine asks it.</summary>
    private static (bool A, bool B) Muted(MuteRuleService service) => (
        service.IsAlertMuted(new AlertMuteContext { ServerName = SharedName, ServerId = ServerA, MetricName = Metric }),
        service.IsAlertMuted(new AlertMuteContext { ServerName = SharedName, ServerId = ServerB, MetricName = Metric }));

    private static MuteRule SaveFrom(Func<MuteRuleDialog> open, string? serverName = null) =>
        StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
        {
            var dialog = open();
            if (serverName is not null)
            {
                dialog.ServerNameBox.Text = serverName;
            }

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
