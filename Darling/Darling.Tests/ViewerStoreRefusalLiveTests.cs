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
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. */
/// <summary>#14530: a store the Viewer refuses stays refused until a new connection, and a store whose version is unknown stays usable.</summary>
[Collection("viewer-time-statics")]
public sealed class ViewerStoreRefusalLiveTests
{
    private const BindingFlags Instance = BindingFlags.Instance | BindingFlags.NonPublic;
    private const string Hide = "ALTER FUNCTION collect.darling_store_versions() RENAME TO darling_store_versions_hidden";
    private const string Restore = "ALTER FUNCTION collect.darling_store_versions_hidden() RENAME TO darling_store_versions";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>The store turns out to be older while a server-list load is in flight, and that load then succeeds.</summary>
    [Fact]
    public Task ARefusalDuringAServerListLoad_Lasts_AndNothingCanWrite() => WithStoreAsync(async (store, owner, ct) =>
    {
        var before = await ScalarAsync<int>(owner, "SELECT cooldown_minutes FROM config.config_alert_settings WHERE id = 1", ct);
        StaTestThread.Run(() => ThemedAsync(async _ =>
        {
            var w = new MainWindow();
            try
            {
                var data = new ViewerDataService(store);
                typeof(MainWindow).GetField("_dataService", Instance)!.SetValue(w, data);
                var reads = new List<TaskCompletionSource<List<DarlingServer>>>();
                w.ReadServers = () =>
                {
                    reads.Add(new());
                    return reads[^1].Task;
                };

                /* What an open dialog holds: a loaded row, and a model that keeps the data source itself. Both leave connections in the pool. */
                var row = (await data.GetAlertSettingsAsync(ct))!;
                var tags = data.CreateQueryTagsModel();
                await tags.ReadSnapshotAsync();

                var load = (Task)typeof(MainWindow).GetMethod("LoadServersAsync", Instance)!.Invoke(w, [true])!;
                await ExecAsync(owner, Hide, ct);
                Tick(w, "OnStoreVersionTick");
                bool Unavailable() => (bool)typeof(MainWindow).GetField("_storeUnavailable", Instance)!.GetValue(w)!;
                await TestWait.UntilAsync(Unavailable, "the older store to be refused", TimeSpan.FromSeconds(30), ct);
                var refusal = ((TextBlock)w.FindName("MessageText")).Text;

                reads[0].SetResult([new DarlingServer(1, "s1", "S1", true, 16)]);
                await load;

                Assert.True(Unavailable());
                Assert.Empty(((FleetView)typeof(MainWindow).GetField("_fleet", Instance)!.GetValue(w)!).All);

                row.CooldownMinutes = before + 7;
                Assert.Equal(refusal, (await Record.ExceptionAsync(() => data.UpsertAlertSettingsAsync(row, ct)))?.Message);
                Assert.Equal(refusal, (await Record.ExceptionAsync(() => tags.CreateTagAsync("refused", null)))?.Message);

                /* The state a failed list read leaves, which the retry tick acts on. */
                typeof(MainWindow).GetField("_serverListReadFailed", Instance)!.SetValue(w, true);
                Tick(w, "OnStoreRetryTick");
                Assert.Single(reads);
                Assert.Equal(refusal, ((TextBlock)w.FindName("MessageText")).Text);
            }
            finally
            {
                w.Close();
            }
        }));

        Assert.Equal(before, await ScalarAsync<int>(owner, "SELECT cooldown_minutes FROM config.config_alert_settings WHERE id = 1", ct));
        Assert.Equal(0L, await ScalarAsync<long>(owner, "SELECT count(*) FROM config.query_tags WHERE name = 'refused'", ct));
    });

    [Fact]
    public Task ANewConnectionToTheUpdatedStore_ClearsTheRefusal() => WithStoreAsync(async (store, owner, ct) =>
    {
        await ExecAsync(owner, Hide, ct);
        await using var refused = new ViewerDataService(store);
        var refusal = await refused.CheckStoreVersionAsync(DateTime.UtcNow, ct);
        Assert.NotNull(refusal);

        await ExecAsync(owner, Restore, ct);
        Assert.Equal(refusal, await refused.CheckStoreVersionAsync(DateTime.UtcNow, ct));
        Assert.Equal(refusal, (await Record.ExceptionAsync(() => refused.GetAlertSettingsAsync(ct)))?.Message);

        await using var again = new ViewerDataService(store);
        Assert.Null(await again.CheckStoreVersionAsync(DateTime.UtcNow, ct));
        var row = (await again.GetAlertSettingsAsync(ct))!;
        row.CooldownMinutes += 7;
        await again.UpsertAlertSettingsAsync(row, ct);
        Assert.Equal(row.CooldownMinutes, (await again.GetAlertSettingsAsync(ct))!.CooldownMinutes);
    });

    /// <summary>A login without the version function on a current store: the settings page has the stored values and a save keeps them.</summary>
    [Fact]
    public Task WithTheVersionFunctionRefused_TheAlertSettingsKeepTheNewestColumns() => WithLimitedLoginAsync(async (store, _, owner, ct) =>
    {
        await ExecAsync(owner, @"UPDATE config.config_alert_settings
SET enabled = true, long_running_job_max_minutes = 137, report_failure_enabled = NOT report_failure_enabled, report_failure_lookback_minutes = 95 WHERE id = 1", ct);
        const string Stored = "SELECT concat_ws('|', long_running_job_max_minutes, report_failure_enabled, report_failure_lookback_minutes) FROM config.config_alert_settings WHERE id = 1";
        var before = await ScalarAsync<string>(owner, Stored, ct);

        await using var data = new ViewerDataService(store);
        Assert.Null(await data.CheckStoreVersionAsync(DateTime.UtcNow, ct));
        var row = (await data.GetAlertSettingsAsync(ct))!;
        Assert.Equal(before, string.Join('|', row.LongRunningJobMaxMinutes, row.ReportFailureEnabled ? "t" : "f", row.ReportFailureLookbackMinutes));

        /* With the row gone, a column the save leaves out comes back as its default. */
        await ExecAsync(owner, "DELETE FROM config.config_alert_settings", ct);
        await data.UpsertAlertSettingsAsync(row, ct);
        Assert.Equal(before, await ScalarAsync<string>(owner, Stored, ct));

        StaTestThread.Run(() => ThemedAsync(async dir =>
        {
            var window = new SettingsWindow(new ViewerPreferences(), new ViewerAppSettingsStore(Path.Combine(dir, "settings.json")), data);
            StaTestThread.ShowOffScreen(window);
            try
            {
                await TestWait.UntilAsync(() => (bool)typeof(SettingsWindow).GetField("_storeLoaded", Instance)!.GetValue(window)!,
                    "the settings to load from the store", TimeSpan.FromSeconds(30), ct);
                Assert.True(((CheckBox)window.FindName("AlertAgentAlertFiredCheckBox")).IsEnabled);
            }
            finally
            {
                window.Close();
            }
        }));
    });

    [Fact]
    public Task AnUnknownVersion_IsAskedAgainLater_AndBecomesKnown() => WithLimitedLoginAsync(async (store, role, owner, ct) =>
    {
        var start = new DateTime(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);
        var later = start + ViewerDataService.StoreVersionRecheckInterval;
        await using var current = new ViewerDataService(store);
        await using var older = new ViewerDataService(store);
        Assert.Null(await current.CheckStoreVersionAsync(start, ct));
        Assert.Null(await older.CheckStoreVersionAsync(start, ct));

        await ExecAsync(owner, $"GRANT EXECUTE ON FUNCTION collect.darling_store_versions() TO {role}", ct);
        Assert.Null(await current.RecheckUnknownStoreVersionAsync(later, ct));

        await ExecAsync(owner, Hide, ct);
        Assert.Null(await older.RecheckUnknownStoreVersionAsync(later.AddSeconds(-1), ct));
        Assert.NotNull(await older.RecheckUnknownStoreVersionAsync(later, ct));
        /* Its version is known since the first recheck, so it is not asked a third time. */
        Assert.Null(await current.RecheckUnknownStoreVersionAsync(later + ViewerDataService.StoreVersionRecheckInterval, ct));
    });

    private static void Tick(MainWindow w, string handler) =>
        typeof(MainWindow).GetMethod(handler, Instance)!.Invoke(w, [null, EventArgs.Empty]);

    private static async Task ThemedAsync(Func<string, Task> body)
    {
        var app = Application.Current!;
        static Uri ThemeUri(string name) => new($"pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/{name}Theme.xaml");
        var (theme, provider, mode) = (ThemeManager.CurrentTheme, ThemeManager.ThemeUriProvider, ViewerTimeHelper.CurrentDisplayMode);
        var dictionaries = app.Resources.MergedDictionaries.ToList();
        ThemeManager.ThemeUriProvider = ThemeUri;
        app.Resources.MergedDictionaries.Add(new ResourceDictionary { Source = ThemeUri("Dark") });
        var dir = Directory.CreateTempSubdirectory("StoreRefusal_").FullName;
        try
        {
            await body(dir);
        }
        finally
        {
            ThemeManager.Apply(theme);
            ThemeManager.ThemeUriProvider = provider;
            ViewerTimeHelper.CurrentDisplayMode = mode;
            app.Resources.MergedDictionaries.Clear();
            dictionaries.ForEach(app.Resources.MergedDictionaries.Add);
            Directory.Delete(dir, recursive: true);
        }
    }

    private static async Task WithStoreAsync(Func<string, NpgsqlConnection, CancellationToken, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the store refusal tests (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        await new StoreConfigProvider(source).SeedIfEmptyAsync(new DarlingConfig(), ct);
        await using var owner = await source.OpenConnectionAsync(ct);
        await body(scratch.ConnectionString, owner, ct);
    }

    /// <summary>A login that reads and writes every table of the store and may not run the version function.</summary>
    private static Task WithLimitedLoginAsync(Func<string, string, NpgsqlConnection, CancellationToken, Task> body) => WithStoreAsync(async (store, owner, ct) =>
    {
        var role = "store_refusal_" + Guid.NewGuid().ToString("N")[..8];
        const string password = "store-refusal-test-pw";
        await ExecAsync(owner, $"CREATE ROLE {role} LOGIN PASSWORD '{password}' NOSUPERUSER", ct);
        var bodySucceeded = false;
        try
        {
            await ExecAsync(owner, $@"DO $$ BEGIN EXECUTE format('GRANT CONNECT ON DATABASE %I TO {role}', current_database()); END $$;
GRANT USAGE ON SCHEMA collect, config TO {role};
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA collect, config TO {role};
GRANT USAGE ON ALL SEQUENCES IN SCHEMA collect, config TO {role}", ct);
            await body(new NpgsqlConnectionStringBuilder(store) { Username = role, Password = password, Pooling = false }.ConnectionString, role, owner, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(store, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await ExecAsync(cleanup, $"DROP OWNED BY {role}", cleanupCt);
                await ExecAsync(cleanup, $"DROP ROLE IF EXISTS {role}", cleanupCt);
            });
        }
    });

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<T> ScalarAsync<T>(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return (T)(await command.ExecuteScalarAsync(ct))!;
    }
}
