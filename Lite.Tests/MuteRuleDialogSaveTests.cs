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
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace Lite.Tests;

/// <summary>#12961: the mute rule dialog saves while it is open, so a refused save keeps what was typed.</summary>
[Collection("application-theme")]
public sealed class MuteRuleDialogSaveTests
{
    private sealed class Store : IMuteRuleStore
    {
        public bool Refuses { get; set; }

        public Task<IReadOnlyList<MuteRule>> LoadAllAsync(CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<MuteRule>>([]);
        public Task InsertAsync(MuteRule rule) => Task.CompletedTask;
        public Task UpdateAsync(MuteRule rule) => Refuses ? throw new InvalidOperationException("driver text") : Task.CompletedTask;
        public Task SetEnabledAsync(string ruleId, bool enabled) => Task.CompletedTask;
        public Task DeleteAsync(string ruleId) => Task.CompletedTask;
        public Task DeleteExpiredAsync(IReadOnlyList<string> expiredIds) => Task.CompletedTask;
    }

    [Fact]
    public async Task ARefusedEdit_StaysOpen_AndLeavesTheStoredRule_AndAGoodSaveClosesIt()
    {
        var store = new Store();
        var service = new MuteRuleService(store, new AppLoggerAdapter<MuteRuleService>());
        Assert.True(await service.AddRuleAsync(new MuteRule { Id = "r1", Enabled = true, CreatedAtUtc = DateTime.UtcNow, ServerName = "sql01", Reason = "stored" }));
        store.Refuses = true;
        var seen = new List<string>();

        var saved = StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
        {
            var dialog = new MuteRuleDialog(service.GetRules()[0]);
            dialog.Save = () => PendingRestoreNotice.MuteSaveRefusalAsync(() => service.UpdateRuleAsync(dialog.Rule));
            ((TextBox)dialog.FindName("ReasonBox")).Text = "typed";
            var button = (Button)dialog.FindName("SaveButton");
            dialog.ContentRendered += (_, _) =>
            {
                button.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
                seen.Add($"{dialog.IsVisible} {((TextBlock)dialog.FindName("StatusText")).Text}");
                seen.Add($"{((TextBox)dialog.FindName("ReasonBox")).Text} {service.GetRules()[0].Reason}");
                store.Refuses = false;
                button.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
            };
            StaTestThread.PlaceOffScreen(dialog);
            return dialog.ShowDialog();
        }));

        Assert.Equal(new[] { "True " + PendingRestoreNotice.SaveFailedText, "typed stored" }, seen);
        Assert.True(saved);
        Assert.Equal("typed", service.GetRules()[0].Reason);
    }

    [Fact]
    public async Task ANewRuleThatRepeatsOneInForce_IsRefusedWithTheNotice_AndNotAdded()
    {
        var service = new MuteRuleService(new Store(), new AppLoggerAdapter<MuteRuleService>());
        static MuteRule Rule(string id) => new() { Id = id, Enabled = true, CreatedAtUtc = DateTime.UtcNow, ServerName = "sql01" };

        Assert.Null(await PendingRestoreNotice.MuteAddRefusalAsync(service, Rule("r1")));
        Assert.Equal(MuteRuleDuplicates.Notice, await PendingRestoreNotice.MuteAddRefusalAsync(service, Rule("r2")));

        Assert.Single(service.GetRules());
    }

    [Fact]
    public async Task ARestoreThatStartedWhileTheDialogIsOpen_RefusesTheSave_BeforeTheWrite()
    {
        var archive = Directory.CreateTempSubdirectory("lite-12961-");
        try
        {
            File.WriteAllLines(Path.Combine(archive.FullName, PreservedTableRestore.RestoreMarkerFileName), ["pm_preserve_x", "config_mute_rules"]);
            var writes = 0;

            var refusal = await PendingRestoreNotice.MuteSaveRefusalAsync(() =>
            {
                writes++;
                return Task.FromResult(true);
            }, archive.FullName);

            Assert.NotNull(refusal);
            Assert.Equal(0, writes);
        }
        finally
        {
            archive.Delete(recursive: true);
        }
    }
}
