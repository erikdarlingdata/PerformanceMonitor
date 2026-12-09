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
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls.Primitives;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// A Save of the Collector Schedules window that follows a failed read (#4938): no successful read, no write. A failed read leaves
/// the window holding nothing for it, which looks the same as a store with nothing stored, so a Save must not write what the window
/// never saw. The Save's contents come from a pure plan (<see cref="CollectorScheduleOverlay.BuildSavePlan"/>), tested here without
/// a window or a store, and rendered window tests drive its Save (#11044) with the re-read held, refused, hung, cancelled or outlived.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class CollectorScheduleEditorSaveGuardTests
{
    private const string Daily = "index_object_stats";
    private const int ServerId = 41;
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    /// <summary>The grid of a scope the window read nothing for: every cell the code default, every Run at cell "Use default".</summary>
    private static List<CollectorScheduleEditItem> Grid() => CollectorSchedulePresets.BuildDefaultSchedule();

    /// <summary>The Save's run-time re-read of a store that holds no run times.</summary>
    private static Task<List<CollectorRunTimeRow>> NoRunTimes(CancellationToken _) => Task.FromResult(new List<CollectorRunTimeRow>());

    private static string Window() => CSharpSourceWalker.StripCommentsAndStrings(
        RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Viewer", "CollectorScheduleEditorWindow.xaml.cs"));

    /// <summary>A server whose only override is a run-time row (set from the command line, say) opens on "Use default schedule" when
    /// the run-time read fails, because the window then holds no run times. A plain Save of that window, nothing changed, must not
    /// send the clear that "Use default schedule" otherwise sends: that clear deleted the run-time row it never showed.</summary>
    [Fact]
    public void ASave_AfterAFailedRunTimeRead_ThatChangedNothing_SendsNoRunTimeDeleteOrClear()
    {
        var plan = CollectorScheduleOverlay.BuildSavePlan(
            Grid(), Array.Empty<CollectorRunTimeRow>(), ServerId, usesDefault: true, resetToDefaults: false, schedulesRead: true, runTimesRead: false, scheduleRows: Array.Empty<CollectorScheduleRow>());

        Assert.Null(plan.Refusal);
        Assert.Empty(plan.RunTimeChanges);
        Assert.False(plan.ClearRunTimes);
        Assert.Empty(plan.Rows);
    }

    /// <summary>The control: the same window after a read that worked still clears the scope's run times on "Use default schedule",
    /// which is what that checkbox means. The guard is for the unread case only.</summary>
    [Fact]
    public void ASave_AfterASuccessfulRead_OnUseDefaultSchedule_StillClearsTheServersRunTimes()
    {
        var plan = CollectorScheduleOverlay.BuildSavePlan(
            Grid(), new[] { new CollectorRunTimeRow(ServerId, Daily, 300) }, ServerId, usesDefault: true, resetToDefaults: false, schedulesRead: true, runTimesRead: true, scheduleRows: Array.Empty<CollectorScheduleRow>());

        Assert.Null(plan.Refusal);
        Assert.True(plan.ClearRunTimes);
    }

    /// <summary>A server that does customize its schedule still saves it when the run-time read failed, and sends no run-time change
    /// with it: not a delete, not an upsert, not a clear.</summary>
    [Fact]
    public void ASave_AfterAFailedRunTimeRead_StillSavesTheSchedule_WithNoRunTimeChange()
    {
        var grid = Grid();
        grid.Single(i => i.Name == "wait_stats").FrequencyMinutes = 10;

        var plan = CollectorScheduleOverlay.BuildSavePlan(
            grid, Array.Empty<CollectorRunTimeRow>(), ServerId, usesDefault: false, resetToDefaults: false, schedulesRead: true, runTimesRead: false, scheduleRows: Array.Empty<CollectorScheduleRow>());

        Assert.Null(plan.Refusal);
        Assert.Contains(plan.Rows, r => r.CollectorName == "wait_stats" && r.FrequencyMinutes == 10);
        Assert.Empty(plan.RunTimeChanges);
        Assert.False(plan.ClearRunTimes);
    }

    /// <summary>A run time typed into a cell, or a Reset to Defaults, is something the user asked for. With the run times unread it
    /// cannot be written safely, so the Save is refused outright and says why, and sends nothing, instead of saving the rest and
    /// quietly dropping that.</summary>
    [Fact]
    public void ASave_AfterAFailedRunTimeRead_IsRefused_WhenItWouldDropATypedRunTimeOrAReset()
    {
        var typed = Grid();
        typed.Single(i => i.Name == Daily).RunAtText = "02:00";

        var withTime = CollectorScheduleOverlay.BuildSavePlan(
            typed, Array.Empty<CollectorRunTimeRow>(), ServerId, usesDefault: false, resetToDefaults: false, schedulesRead: true, runTimesRead: false, scheduleRows: Array.Empty<CollectorScheduleRow>());
        var withReset = CollectorScheduleOverlay.BuildSavePlan(
            Grid(), Array.Empty<CollectorRunTimeRow>(), ServerId, usesDefault: false, resetToDefaults: true, schedulesRead: true, runTimesRead: false, scheduleRows: Array.Empty<CollectorScheduleRow>());

        foreach (var plan in new[] { withTime, withReset })
        {
            Assert.Equal(CollectorScheduleOverlay.RunTimesUnreadRefusal, plan.Refusal);
            Assert.Empty(plan.Rows);
            Assert.Empty(plan.RunTimeChanges);
            Assert.False(plan.ClearRunTimes);
        }
    }

    /// <summary>The schedule read has the same shape: a failed read leaves the window on the code defaults, and a Save of that
    /// replaces the scope's stored rows with nothing. After a failed schedule read the Save is refused and sends nothing, for the
    /// fleet scope and for a server alike.</summary>
    [Theory]
    [InlineData(null, false)]
    [InlineData(ServerId, true)]
    [InlineData(ServerId, false)]
    public void ASave_AfterAFailedScheduleRead_IsRefused_AndSendsNothing(int? serverId, bool usesDefault)
    {
        var plan = CollectorScheduleOverlay.BuildSavePlan(
            Grid(), Array.Empty<CollectorRunTimeRow>(), serverId, usesDefault, resetToDefaults: false, schedulesRead: false, runTimesRead: true, scheduleRows: Array.Empty<CollectorScheduleRow>());

        Assert.Equal(CollectorScheduleOverlay.SchedulesUnreadRefusal, plan.Refusal);
        Assert.Empty(plan.Rows);
        Assert.Empty(plan.RunTimeChanges);
        Assert.False(plan.ClearRunTimes);
    }

    /// <summary>A server's Save of server_config at 02:00 on the hourly default, while another session gave the fleet row a frequency
    /// of 120 after this window read the rows (#11044). Judged on the rows the window read, the time passes and the service later drops
    /// it. The Save reads the rows again, sees the fleet rows changed, refuses and sends nothing.</summary>
    [Fact]
    public async System.Threading.Tasks.Task ASave_WhoseFleetRowsChangedAfterTheWindowRead_IsRefused_AndSendsNothing()
    {
        var grid = Grid();
        grid.Single(i => i.Name == "server_config").RunAtText = "02:00";
        var reads = 0;

        var plan = await CollectorScheduleOverlay.PlanSaveAsync(
            grid, Array.Empty<CollectorRunTimeRow>(), ServerId, usesDefault: false, resetToDefaults: false, schedulesRead: true, runTimesRead: true,
            scheduleRows: Array.Empty<CollectorScheduleRow>(),
            readSchedules: _ =>
            {
                reads++;
                return System.Threading.Tasks.Task.FromResult(new List<CollectorScheduleRow> { new(null, "server_config", 120, null, null) });
            },
            readRunTimes: NoRunTimes, readBound: Bound, cancellationToken: default);

        Assert.Equal(1, reads);
        Assert.Equal(CollectorScheduleOverlay.FleetRowsChangedRefusal, plan.Refusal);
        Assert.Empty(plan.Rows);
        Assert.Empty(plan.RunTimeChanges);
        Assert.False(plan.ClearRunTimes);
    }

    /// <summary>The controls (#11044): with the fleet rows as the window read them, the Save goes on to the run-time check, which
    /// refuses 02:00 under the fleet's 120 and passes it on the hourly default. A re-read that fails refuses the Save.</summary>
    [Fact]
    public async System.Threading.Tasks.Task ASave_WithTheFleetRowsUnchanged_IsCheckedAndPlanned_AndAFailedReReadIsRefused()
    {
        var grid = Grid();
        grid.Single(i => i.Name == "server_config").RunAtText = "02:00";
        var fleet = new List<CollectorScheduleRow> { new(null, "server_config", 120, null, null) };

        var underFleet = await CollectorScheduleOverlay.PlanSaveAsync(
            grid, Array.Empty<CollectorRunTimeRow>(), ServerId, usesDefault: false, resetToDefaults: false, schedulesRead: true, runTimesRead: true,
            scheduleRows: fleet, readSchedules: _ => System.Threading.Tasks.Task.FromResult(new List<CollectorScheduleRow>(fleet)), readRunTimes: NoRunTimes, readBound: Bound, cancellationToken: default);
        Assert.Equal(global::PerformanceMonitor.Collectors.CollectorRunTime.IntervalRefusalMessage("server_config", 60), underFleet.Refusal);

        var onDefault = await CollectorScheduleOverlay.PlanSaveAsync(
            grid, Array.Empty<CollectorRunTimeRow>(), ServerId, usesDefault: false, resetToDefaults: false, schedulesRead: true, runTimesRead: true,
            scheduleRows: Array.Empty<CollectorScheduleRow>(), readSchedules: _ => System.Threading.Tasks.Task.FromResult(new List<CollectorScheduleRow>()), readRunTimes: NoRunTimes, readBound: Bound, cancellationToken: default);
        Assert.Null(onDefault.Refusal);
        Assert.Contains(onDefault.RunTimeChanges, c => c.CollectorName == "server_config");

        var failed = await CollectorScheduleOverlay.PlanSaveAsync(
            grid, Array.Empty<CollectorRunTimeRow>(), ServerId, usesDefault: false, resetToDefaults: false, schedulesRead: true, runTimesRead: true,
            scheduleRows: Array.Empty<CollectorScheduleRow>(), readSchedules: _ => throw new InvalidOperationException("store gone"), readRunTimes: NoRunTimes, readBound: Bound, cancellationToken: default);
        Assert.StartsWith("Could not read the schedules again before saving: store gone", failed.Refusal, StringComparison.Ordinal);
        Assert.Empty(failed.Rows);
        Assert.Empty(failed.RunTimeChanges);
    }

    private const int OtherServerId = 42;

    /// <summary>A real Collector Schedules window (never shown, so Loaded never reads the store) on the first server's scope, with
    /// the Save's write and message box replaced by recorders.</summary>
    private static CollectorScheduleEditorWindow ScopedWindow(List<string> messages, List<int?> written)
    {
        _ = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var viewer = new ViewerDataService("Host=127.0.0.1;Port=1;Username=u;Database=d");
        var window = new CollectorScheduleEditorWindow(viewer, new List<DarlingServer>
        {
            new(ServerId, "Sales", "Sales", true, null),
            new(OtherServerId, "Tenant01", "Tenant01", true, null),
        });
        window.ShowSaveMessage = (text, _, _) => messages.Add(text);
        window.ReadRunTimesForSave = NoRunTimes;
        window.WriteSchedules = (serverId, _, _, _) =>
        {
            written.Add(serverId);
            return Task.CompletedTask;
        };
        window.PopulateScopeCombos();
        window.ScopeCombo.SelectedIndex = 1;
        return window;
    }

    private static void ClickSave(CollectorScheduleEditorWindow window) =>
        window.SaveButton.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));

    /// <summary>Lets the dispatcher run the Save's continuation until <paramref name="done"/> holds, failing after ten seconds.</summary>
    private static async Task Until(Func<bool> done)
    {
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (!done())
        {
            Assert.True(DateTime.UtcNow < deadline, "the Save did not finish");
            await Task.Delay(10);
        }
    }

    private static void CloseIfOpen(CollectorScheduleEditorWindow window, bool closed)
    {
        if (!closed)
        {
            window.Close();
        }
    }

    /// <summary>#11044: a Save started on one server's scope, with another server picked while the re-read is held, writes the
    /// first server's plan to the first server. The scope, preset and grid are disabled while the re-read runs.</summary>
    [Fact]
    public void TheWindowsSave_SendsTheScopeItStartedOn_WhenTheScopeChangesDuringTheReRead()
    {
        StaTestThread.Run(async () =>
        {
            var messages = new List<string>();
            var written = new List<int?>();
            var window = ScopedWindow(messages, written);
            var closed = false;
            window.Closed += (_, _) => closed = true;
            var held = new TaskCompletionSource<List<CollectorScheduleRow>>(TaskCreationOptions.RunContinuationsAsynchronously);
            window.ReadSchedulesForSave = _ => held.Task;
            try
            {
                ClickSave(window);
                Assert.False(window.SaveButton.IsEnabled);
                Assert.False(window.ScopeCombo.IsEnabled);
                Assert.False(window.PresetCombo.IsEnabled);
                Assert.False(window.ScheduleGrid.IsEnabled);

                window.ScopeCombo.SelectedIndex = 2;
                held.SetResult(new List<CollectorScheduleRow>());
                await Until(() => written.Count > 0);

                Assert.Equal(new int?[] { ServerId }, written);
                Assert.Empty(messages);
            }
            finally
            {
                CloseIfOpen(window, closed);
            }
        });
    }

    /// <summary>#11044: a fleet Save whose re-read finds the fleet rows changed shows the refusal, writes nothing, and gives the
    /// scope, the grid and Save back.</summary>
    [Fact]
    public void TheWindowsSave_WhosePlanIsRefused_SendsNothing_AndEnablesTheWindowAgain()
    {
        StaTestThread.Run(async () =>
        {
            var messages = new List<string>();
            var written = new List<int?>();
            var window = ScopedWindow(messages, written);
            window.ScopeCombo.SelectedIndex = 0;
            window.ReadSchedulesForSave = _ => Task.FromResult(new List<CollectorScheduleRow> { new(null, "server_config", 120, null, null) });
            try
            {
                ClickSave(window);
                await Until(() => messages.Count > 0);

                Assert.Equal(CollectorScheduleOverlay.FleetRowsChangedRefusal, Assert.Single(messages));
                Assert.Empty(written);
                Assert.True(window.SaveButton.IsEnabled);
                Assert.True(window.ScopeCombo.IsEnabled);
                Assert.True(window.ScheduleGrid.IsEnabled);
            }
            finally
            {
                window.Close();
            }
        });
    }

    /// <summary>#11044: a re-read that hangs past the bound, and one that is cancelled, end in the "Could not read the schedules
    /// again" refusal with nothing written and Save enabled again.</summary>
    [Fact]
    public void TheWindowsSave_WhoseReReadHangsOrIsCancelled_IsRefused_AndSaveIsEnabledAgain()
    {
        StaTestThread.Run(async () =>
        {
            var messages = new List<string>();
            var written = new List<int?>();
            var window = ScopedWindow(messages, written);
            window.SaveReReadBound = TimeSpan.FromMilliseconds(50);
            try
            {
                window.ReadSchedulesForSave = _ => new TaskCompletionSource<List<CollectorScheduleRow>>().Task;
                ClickSave(window);
                await Until(() => messages.Count > 0);
                Assert.StartsWith("Could not read the schedules again before saving: the read did not finish within 0.05 seconds.", Assert.Single(messages), StringComparison.Ordinal);
                Assert.True(window.SaveButton.IsEnabled);

                messages.Clear();
                window.ReadSchedulesForSave = _ => Task.FromCanceled<List<CollectorScheduleRow>>(new CancellationToken(canceled: true));
                ClickSave(window);
                await Until(() => messages.Count > 0);
                Assert.StartsWith("Could not read the schedules again before saving: the read was cancelled.", Assert.Single(messages), StringComparison.Ordinal);
                Assert.True(window.SaveButton.IsEnabled);
                Assert.Empty(written);
            }
            finally
            {
                window.Close();
            }
        });
    }

    /// <summary>#11044: a window closed while its Save's re-read runs writes nothing and shows nothing.</summary>
    [Fact]
    public void TheWindowsSave_WhoseWindowClosesDuringTheReRead_SendsNothing()
    {
        StaTestThread.Run(async () =>
        {
            var messages = new List<string>();
            var written = new List<int?>();
            var window = ScopedWindow(messages, written);
            var held = new TaskCompletionSource<List<CollectorScheduleRow>>(TaskCreationOptions.RunContinuationsAsynchronously);
            window.ReadSchedulesForSave = _ => held.Task;

            ClickSave(window);
            window.Close();
            held.SetResult(new List<CollectorScheduleRow>());
            await Until(() => window.SaveButton.IsEnabled);

            Assert.Empty(written);
            Assert.Empty(messages);
        });
    }

    /// <summary>The window records a failed read and keeps its warning in front of every later status text. Its status line is
    /// written in ONE place, because any other assignment to it is what overwrote the warning.</summary>
    [Fact]
    public void TheWindow_KeepsAFailedReadsWarningVisible_AndBuildsItsSaveFromThePlan()
    {
        var window = Window();

        Assert.Single(Regex.Matches(window, @"StatusText\.Text = "));

        /* Both reads set a warning of their own when they fail, and the same reads clear it when they work. */
        var runTimeRead = window[window.IndexOf("private async Task ReloadRunTimesAsync(", StringComparison.Ordinal)..window.IndexOf("private void ShowStatus(", StringComparison.Ordinal)];
        Assert.Contains("_runTimeReadWarning = ", runTimeRead, StringComparison.Ordinal);
        var scheduleRead = window[window.IndexOf("private async Task ReloadSchedulesAsync(", StringComparison.Ordinal)..window.IndexOf("private async Task ReloadRunTimesAsync(", StringComparison.Ordinal)];
        Assert.Contains("_scheduleReadWarning = ", scheduleRead, StringComparison.Ordinal);

        /* "Apply Default to All Servers" re-reads through the same two steps, so a re-read that fails guards the next Save too. */
        var applyAll = window[window.IndexOf("private async void ApplyDefaultToAll_Click(", StringComparison.Ordinal)..window.IndexOf("private void CancelButton_Click(", StringComparison.Ordinal)];
        Assert.Contains("await ReloadSchedulesAsync();", applyAll, StringComparison.Ordinal);
        Assert.Contains("await ReloadRunTimesAsync();", applyAll, StringComparison.Ordinal);
    }
}
