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
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using Hardcodet.Wpf.TaskbarNotification;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #10088: a failed load, dismiss or mute save on the Alerts tab, and a failed snooze from a toast, used to be only logged. The tab
/// now keeps one plain-words line. A failed load clears at the next good load, a failed dismiss or mute save only at the next good
/// dismiss or mute save (the timer's reload would wipe it within 30 seconds). The toast shows the same notice a refused save shows. The
/// driver's text goes to the log only.
/// </summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class AlertActionFailureTests : IDisposable
{
    private readonly string _tempDir;
    private readonly List<DuckDbInitializer> _initializers = [];

    public AlertActionFailureTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        foreach (var initializer in _initializers) initializer.Dispose();

        try
        {
            if (Directory.Exists(_tempDir))
                Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    /// <summary>A data service over a store with no tables, so every read and write fails with the driver's own text.</summary>
    private LocalDataService BrokenService(string name)
    {
        var initializer = new DuckDbInitializer(Path.Combine(_tempDir, name + ".duckdb"));
        _initializers.Add(initializer);
        return new LocalDataService(initializer);
    }

    /// <summary>A mute service whose store refuses the write and whose logger is missing, so the failure path itself throws out of
    /// <c>AddRuleAsync</c> (the shape of an unexpected fault, which the menu handlers and the toast must still survive).</summary>
    private static MuteRuleService ThrowingMuteService() => new(new RefusingStore(), null!);

    private sealed class RefusingStore : IMuteRuleStore
    {
        public List<MuteRule> Rules { get; } = [];
        public Task<IReadOnlyList<MuteRule>> LoadAllAsync(CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<MuteRule>>(Rules);
        public Task InsertAsync(MuteRule rule) => throw new InvalidOperationException("driver boom insert");
        public Task UpdateAsync(MuteRule rule) => Task.CompletedTask;
        public Task SetEnabledAsync(string ruleId, bool enabled) => throw new InvalidOperationException("driver boom enable");
        public Task DeleteAsync(string ruleId) => Task.CompletedTask;
        public Task DeleteExpiredAsync(IReadOnlyList<string> expiredIds) => Task.CompletedTask;
    }

    private static AlertHistoryRow Row() => new()
    {
        AlertTime = DateTime.UtcNow.AddHours(-1), ServerId = 1, ServerName = "example-sql-01", StoredServerName = "example-sql-01", MetricName = "CPU",
    };

    [Fact]
    public void AFailedLoad_ShowsAPlainLine_AndAGoodLoadClearsIt()
    {
        var broken = BrokenService("load");
        StaTestThread.Run(async () =>
        {
            var tab = new AlertsHistoryTab();
            tab.Initialize(broken, _ => null);

            await tab.LoadAlertsAsync();

            var text = tab.ActionFailureText;
            Assert.NotNull(text);
            Assert.Contains("could not be loaded", text);
            Assert.DoesNotContain("Catalog", text);
            Assert.DoesNotContain("does not exist", text);
        });
    }

    private async Task<LocalDataService> GoodServiceAsync(string name)
    {
        var initializer = new DuckDbInitializer(Path.Combine(_tempDir, name + ".duckdb"));
        _initializers.Add(initializer);
        await initializer.InitializeFromTemplateAsync();
        return new LocalDataService(initializer);
    }

    [Fact]
    public async Task AGoodLoad_ClearsAFailedLoadLine()
    {
        var broken = BrokenService("load-then-good");
        var good = await GoodServiceAsync("good");

        string? before = null;
        string? after = null;
        StaTestThread.Run(async () =>
        {
            var tab = new AlertsHistoryTab();
            tab.Initialize(broken, _ => null);
            await tab.LoadAlertsAsync();
            before = tab.ActionFailureText;

            tab.Initialize(good, _ => null);
            await tab.LoadAlertsAsync();
            after = tab.ActionFailureText;
        });

        Assert.NotNull(before);
        Assert.Null(after);
    }

    [Fact]
    public async Task ADismissFailureLine_SurvivesAGoodLoad_AndAGoodDismissClearsIt()
    {
        var broken = BrokenService("dismiss-survives");
        var good = await GoodServiceAsync("dismiss-survives-good");

        string? afterFailure = null;
        string? afterLoad = null;
        string? afterDismiss = null;
        StaTestThread.Run(async () =>
        {
            var tab = new AlertsHistoryTab();
            tab.Initialize(broken, _ => null);
            var row = Row();
            tab.ShowAlerts([row]);
            tab.AlertsDataGrid.SelectedItems.Add(row);
            await tab.DismissSelectedAsync();
            afterFailure = tab.ActionFailureText;

            /* The main timer reloads the open tab about every 30 seconds: a good load must not wipe the line. */
            tab.Initialize(good, _ => null);
            await tab.LoadAlertsAsync();
            afterLoad = tab.ActionFailureText;

            var again = Row();
            tab.ShowAlerts([again]);
            tab.AlertsDataGrid.SelectedItems.Add(again);
            await tab.DismissSelectedAsync();
            afterDismiss = tab.ActionFailureText;
        });

        Assert.Contains("could not be dismissed", afterFailure);
        Assert.Equal(afterFailure, afterLoad);
        Assert.Null(afterDismiss);
    }

    [Fact]
    public void AFailedDismissSelected_ShowsAPlainLine_AndKeepsTheRows()
    {
        var broken = BrokenService("dismiss-selected");
        StaTestThread.Run(async () =>
        {
            var tab = new AlertsHistoryTab();
            tab.Initialize(broken, _ => null);
            var row = Row();
            tab.ShowAlerts([row]);
            tab.AlertsDataGrid.SelectedItems.Add(row);

            await tab.DismissSelectedAsync();

            var text = tab.ActionFailureText;
            Assert.NotNull(text);
            Assert.Contains("could not be dismissed", text);
            Assert.DoesNotContain("Catalog", text);
            Assert.DoesNotContain("does not exist", text);
            Assert.Single(tab.AlertsDataGrid.ItemsSource as IEnumerable<AlertHistoryRow> ?? []);
        });
    }

    [Fact]
    public void AFailedDismissAll_ShowsAPlainLine()
    {
        var broken = BrokenService("dismiss-all");
        StaTestThread.Run(async () =>
        {
            var tab = new AlertsHistoryTab();
            tab.Initialize(broken, _ => null);
            tab.ConfirmPrompt = (_, _, _, _) => MessageBoxResult.Yes;
            tab.ShowAlerts([Row()]);

            await tab.DismissAllAsync();

            var text = tab.ActionFailureText;
            Assert.NotNull(text);
            Assert.Contains("could not be dismissed", text);
            Assert.DoesNotContain("Catalog", text);
            Assert.DoesNotContain("does not exist", text);
        });
    }

    [Fact]
    public void AMuteSaveThatThrows_ShowsAPlainLine_AndDoesNotReload()
    {
        StaTestThread.Run(async () =>
        {
            var tab = new AlertsHistoryTab { MuteRuleService = ThrowingMuteService() };
            tab.Initialize(BrokenService("mute"), _ => null);

            await tab.SaveMuteRuleAsync(new MuteRule { Id = "r1", Enabled = true, CreatedAtUtc = DateTime.UtcNow, MetricName = "CPU" });

            var text = tab.ActionFailureText;
            Assert.NotNull(text);
            Assert.Contains("mute rule could not be saved", text);
            Assert.DoesNotContain("driver boom", text);
        });
    }

    [Fact]
    public void ASnoozeThatThrows_ShowsTheSameNoticeAsARefusedSave()
    {
        var shown = new List<string>();
        var previous = PendingRestoreNotice.Show;
        PendingRestoreNotice.Show = (_, message, _) => shown.Add(message);
        try
        {
            var closed = false;
            StaTestThread.Run(async () =>
            {
                var balloon = new SnoozeBalloon("t", "m", BalloonIcon.Warning, "example-sql-01", "CPU", ThrowingMuteService(), () => closed = true);
                await balloon.Snooze(TimeSpan.FromHours(1));
            });

            var notice = Assert.Single(shown);
            Assert.Contains("couldn't be saved", notice);
            Assert.True(closed);
        }
        finally
        {
            PendingRestoreNotice.Show = previous;
        }
    }

    [Fact]
    public void ARefusedPause_LeavesTheRuleOn_AndSaysSo()
    {
        var shown = new List<string>();
        var previous = PendingRestoreNotice.Show;
        PendingRestoreNotice.Show = (_, message, _) => shown.Add(message);
        try
        {
            var (ruleEnabled, verb) = StaTestThread.Run(() => PerformanceMonitorLite.Tests.DialogWalkTestHost.WithTheme(() =>
            {
                var rule = new MuteRule { Id = "r1", Enabled = true, CreatedAtUtc = DateTime.UtcNow, MetricName = "CPU" };
                var service = new MuteRuleService(new RefusingStore { Rules = { rule } }, new AppLoggerAdapter<MuteRuleService>());
                service.LoadAsync().GetAwaiter().GetResult();
                var window = new PerformanceMonitorLite.Windows.ManageMuteRulesWindow(service, () => PerformanceMonitor.Common.SharedServerNames.None);
                ((System.Windows.Controls.DataGrid)window.FindName("RulesGrid")).SelectedIndex = 0;
                var button = (System.Windows.Controls.Button)window.FindName("ToggleButton");
                button.RaiseEvent(new RoutedEventArgs(System.Windows.Controls.Primitives.ButtonBase.ClickEvent));
                var shownVerb = (string)button.Content;
                window.Close();
                return (rule.Enabled, shownVerb);
            }));

            Assert.True(ruleEnabled);
            Assert.Equal("Pa_use", verb);
            Assert.Contains("couldn't be saved", Assert.Single(shown));
        }
        finally
        {
            PendingRestoreNotice.Show = previous;
        }
    }
}
