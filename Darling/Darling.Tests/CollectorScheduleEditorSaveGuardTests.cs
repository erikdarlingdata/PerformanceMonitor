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
/// a window or a store, and rendered window tests drive its Save (#11044) with the re-read held, refused, hung, cancelled or outlived,
/// its open and "Apply Default to All Servers" with reads that fail or work, and the one write a Save makes.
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

    /// <summary>One call of the Save's write, as the window made it.</summary>
    private sealed record SaveCall(int? ServerId, List<CollectorScheduleRow> Rows, IReadOnlyList<CollectorRunTimeChange> RunTimeChanges, bool ClearRunTimes);

    /// <summary>A real Collector Schedules window (never shown, so Loaded never reads the store unless a test raises it) on the
    /// scope at <paramref name="scope"/> (0 the fleet, 1 the first server), with the Save's write and message box replaced by
    /// recorders and its re-read of the schedule rows answering none.</summary>
    private static CollectorScheduleEditorWindow ScopedWindow(List<string> messages, List<int?> written, int scope = 1, List<SaveCall>? calls = null)
    {
        _ = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var viewer = new ViewerDataService("Host=127.0.0.1;Port=1;Username=u;Database=d");
        var window = new CollectorScheduleEditorWindow(viewer, new List<DarlingServer>
        {
            new(ServerId, "Sales", "Sales", true, null),
            new(OtherServerId, "Tenant01", "Tenant01", true, null),
        });
        window.AskLeave = () => MessageBoxResult.No;
        window.ShowSaveMessage = (text, _, _) => messages.Add(text);
        window.ReadRunTimesForSave = NoRunTimes;
        window.ReadSchedulesForSave = _ => Task.FromResult(new List<CollectorScheduleRow>());
        window.WriteSchedules = (serverId, rows, runTimeChanges, clearRunTimes) =>
        {
            written.Add(serverId);
            calls?.Add(new SaveCall(serverId, rows.ToList(), runTimeChanges, clearRunTimes));
            return Task.CompletedTask;
        };
        window.PopulateScopeCombos();
        window.ScopeCombo.SelectedIndex = scope;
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

    private const string ScheduleWarning = "Could not read the current schedules: store gone";
    private const string RunTimeWarning = "Could not read the run times: store gone";
    private static readonly CollectorScheduleResetCounts Removed = new(ScheduleOverrides: 2, RunTimes: 1);

    /// <summary>Sets the window's own reads (at open and after "Apply Default to All Servers"): the one named fails, the other works.
    /// The stubs return finished tasks, so a click or the open runs to its end before it returns.</summary>
    private static void SetReads(CollectorScheduleEditorWindow window, bool schedulesFail, bool runTimesFail)
    {
        window.ReadSchedules = () => schedulesFail
            ? Task.FromException<List<CollectorScheduleRow>>(new InvalidOperationException("store gone"))
            : Task.FromResult(new List<CollectorScheduleRow>());
        window.ReadRunTimes = () => runTimesFail
            ? Task.FromException<List<CollectorRunTimeRow>>(new InvalidOperationException("store gone"))
            : Task.FromResult(new List<CollectorRunTimeRow>());
    }

    /// <summary>Runs the window's open (its Loaded handler) without showing it.</summary>
    private static void Open(CollectorScheduleEditorWindow window) =>
        window.RaiseEvent(new RoutedEventArgs(FrameworkElement.LoadedEvent));

    private static void Click(ButtonBase button) => button.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));

    /// <summary>The grid row of a collector, as the Save reads it.</summary>
    private static CollectorScheduleEditItem Row(CollectorScheduleEditorWindow window, string collector) =>
        ((IEnumerable<CollectorScheduleEditItem>)window.ScheduleGrid.ItemsSource).Single(i => i.Name == collector);

    /// <summary>#4938: a read that fails at open shows its warning, and every later status (a scope change here) keeps it in front
    /// of the new text, because the warning is what says the Save is refused. The refused Save leaves it showing.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AFailedReadAtOpen_ShowsItsWarning_InFrontOfEveryLaterStatus(bool runTimeReadFails)
    {
        StaTestThread.Run(async () =>
        {
            var messages = new List<string>();
            var written = new List<int?>();
            var window = ScopedWindow(messages, written, scope: 0);
            window.AskYesNo = (_, _, _) => MessageBoxResult.Yes;
            SetReads(window, schedulesFail: !runTimeReadFails, runTimesFail: runTimeReadFails);
            var warning = runTimeReadFails ? RunTimeWarning : ScheduleWarning;
            try
            {
                Open(window);
                Assert.StartsWith(warning, window.StatusText.Text, StringComparison.Ordinal);
                Assert.Contains("Fleet-wide default schedule.", window.StatusText.Text, StringComparison.Ordinal);

                window.ScopeCombo.SelectedIndex = 1;
                Assert.StartsWith(warning, window.StatusText.Text, StringComparison.Ordinal);
                Assert.Contains("Using the fleet-wide default (read-only).", window.StatusText.Text, StringComparison.Ordinal);

                /* The Save each failed read refuses: any Save after a failed schedule read, a Reset after a failed run-time read. */
                window.ScopeCombo.SelectedIndex = 0;
                if (runTimeReadFails)
                {
                    Click(window.ResetDefaultsButton);
                }

                ClickSave(window);
                await Until(() => messages.Count > 0);
                Assert.Equal(runTimeReadFails ? CollectorScheduleOverlay.RunTimesUnreadRefusal : CollectorScheduleOverlay.SchedulesUnreadRefusal, Assert.Single(messages));
                Assert.Empty(written);
                Assert.StartsWith(warning, window.StatusText.Text, StringComparison.Ordinal);
            }
            finally
            {
                window.Close();
            }
        });
    }

    /// <summary>#4938: reads that work after reads that failed clear both warnings: "Apply Default to All Servers" reads again,
    /// its status is the reset's text alone, and the next Save is written.</summary>
    [Fact]
    public void AReadThatWorks_AfterOneThatFailed_ClearsItsWarning()
    {
        StaTestThread.Run(async () =>
        {
            var messages = new List<string>();
            var written = new List<int?>();
            var window = ScopedWindow(messages, written, scope: 0);
            var closed = false;
            window.Closed += (_, _) => closed = true;
            window.AskYesNo = (_, _, _) => MessageBoxResult.Yes;
            window.ResetAllServerSchedules = () => Task.FromResult(Removed);
            SetReads(window, schedulesFail: true, runTimesFail: true);
            try
            {
                Open(window);
                Assert.StartsWith(ScheduleWarning, window.StatusText.Text, StringComparison.Ordinal);
                Assert.Contains(RunTimeWarning, window.StatusText.Text, StringComparison.Ordinal);

                SetReads(window, schedulesFail: false, runTimesFail: false);
                Click(window.ApplyDefaultToAllButton);
                Assert.Equal(CollectorScheduleOverlay.FormatResetStatus(Removed), window.StatusText.Text);

                ClickSave(window);
                await Until(() => written.Count > 0);
                Assert.Equal(new int?[] { null }, written);
                Assert.Empty(messages);
            }
            finally
            {
                CloseIfOpen(window, closed);
            }
        });
    }

    /// <summary>#4938: "Apply Default to All Servers" is one reset write, then reads the schedules and the run times again so the
    /// window shows what is stored now. It writes nothing else: no Save write and no run-time write of its own. The one-transaction
    /// half is the data service's, proved live by
    /// <see cref="CollectorRunTimeViewerLiveTests.ApplyDefaultToAllServers_ThatFailsAfterTheScheduleDelete_LeavesTheScheduleRowsAndTheRunTimesInPlace"/>.</summary>
    [Fact]
    public void ApplyDefaultToAllServers_MakesOneResetWrite_AndReadsTheSchedulesAndTheRunTimesAgain()
    {
        StaTestThread.Run(() =>
        {
            var messages = new List<string>();
            var written = new List<int?>();
            var window = ScopedWindow(messages, written, scope: 0);
            window.AskYesNo = (_, _, _) => MessageBoxResult.Yes;
            int resets = 0, scheduleReads = 0, runTimeReads = 0;
            window.ResetAllServerSchedules = () =>
            {
                resets++;
                return Task.FromResult(Removed);
            };
            window.ReadSchedules = () =>
            {
                scheduleReads++;
                return Task.FromResult(new List<CollectorScheduleRow>());
            };
            window.ReadRunTimes = () =>
            {
                runTimeReads++;
                return Task.FromResult(new List<CollectorRunTimeRow>());
            };
            try
            {
                Click(window.ApplyDefaultToAllButton);

                Assert.Equal(1, resets);
                Assert.Equal(1, scheduleReads);
                Assert.Equal(1, runTimeReads);
                Assert.True(window.Saved);
                Assert.Empty(written);
                Assert.Empty(messages);
                Assert.Equal(CollectorScheduleOverlay.FormatResetStatus(Removed), window.StatusText.Text);
            }
            finally
            {
                window.Close();
            }
        });
    }

    /// <summary>#4938: a read that fails after "Apply Default to All Servers" sets its warning in front of the reset's text, and
    /// that warning guards the next Save: any Save after a failed schedule read, a Reset after a failed run-time read.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ApplyDefaultToAllServers_WhoseReReadFails_SetsTheWarningThatGuardsTheNextSave(bool runTimeReadFails)
    {
        StaTestThread.Run(async () =>
        {
            var messages = new List<string>();
            var written = new List<int?>();
            var window = ScopedWindow(messages, written, scope: 0);
            window.AskYesNo = (_, _, _) => MessageBoxResult.Yes;
            window.ResetAllServerSchedules = () => Task.FromResult(Removed);
            SetReads(window, schedulesFail: !runTimeReadFails, runTimesFail: runTimeReadFails);
            var warning = runTimeReadFails ? RunTimeWarning : ScheduleWarning;
            try
            {
                Click(window.ApplyDefaultToAllButton);
                Assert.StartsWith(warning, window.StatusText.Text, StringComparison.Ordinal);
                Assert.EndsWith(CollectorScheduleOverlay.FormatResetStatus(Removed), window.StatusText.Text, StringComparison.Ordinal);

                if (runTimeReadFails)
                {
                    Click(window.ResetDefaultsButton);
                }

                ClickSave(window);
                await Until(() => messages.Count > 0);
                Assert.Equal(runTimeReadFails ? CollectorScheduleOverlay.RunTimesUnreadRefusal : CollectorScheduleOverlay.SchedulesUnreadRefusal, Assert.Single(messages));
                Assert.Empty(written);
            }
            finally
            {
                window.Close();
            }
        });
    }

    /// <summary>#4938: a Save that changes a schedule row and a run time makes ONE write that carries both, so the store can write
    /// them in one transaction and a schedule write that fails takes the run time back. That half is the data service's, proved
    /// live by <see cref="CollectorRunTimeViewerLiveTests.AScheduleWriteThatFails_LeavesTheRunTimeUnsaved_BecauseTheSaveIsOneTransaction"/>.</summary>
    [Fact]
    public void TheWindowsSave_WithAScheduleAndARunTimeChange_MakesOneWrite_CarryingBoth()
    {
        StaTestThread.Run(async () =>
        {
            var messages = new List<string>();
            var written = new List<int?>();
            var calls = new List<SaveCall>();
            var window = ScopedWindow(messages, written, scope: 0, calls: calls);
            var closed = false;
            window.Closed += (_, _) => closed = true;
            try
            {
                Row(window, "wait_stats").FrequencyMinutes = 10;
                Row(window, Daily).RunAtText = "02:00";

                ClickSave(window);
                await Until(() => written.Count > 0);

                var call = Assert.Single(calls);
                Assert.Null(call.ServerId);
                Assert.Contains(call.Rows, r => r.ServerId is null && r.CollectorName == "wait_stats" && r.FrequencyMinutes == 10);
                Assert.Equal(new CollectorRunTimeChange(null, Daily, 120), Assert.Single(call.RunTimeChanges));
                Assert.False(call.ClearRunTimes);
                Assert.Empty(messages);
            }
            finally
            {
                CloseIfOpen(window, closed);
            }
        });
    }

    /// <summary>#4938: "Reset to Defaults" then Save makes the one write with the scope's run-time clear set, so the scope's run
    /// times go with its schedule rows. The store deleting them in the same transaction is proved live by
    /// <see cref="CollectorRunTimeViewerLiveTests.ASaveAfterAReset_LeavesNoRunTimeRowForTheScope_AndKeepsEveryOtherScopes"/>.</summary>
    [Fact]
    public void TheWindowsSave_AfterResetToDefaults_SendsTheScopesRunTimeClearInItsOneWrite()
    {
        StaTestThread.Run(async () =>
        {
            var messages = new List<string>();
            var written = new List<int?>();
            var calls = new List<SaveCall>();
            var window = ScopedWindow(messages, written, scope: 0, calls: calls);
            var closed = false;
            window.Closed += (_, _) => closed = true;
            window.AskYesNo = (_, _, _) => MessageBoxResult.Yes;
            try
            {
                Click(window.ResetDefaultsButton);
                ClickSave(window);
                await Until(() => written.Count > 0);

                var call = Assert.Single(calls);
                Assert.Null(call.ServerId);
                Assert.True(call.ClearRunTimes);
                Assert.Empty(call.RunTimeChanges);
                Assert.Empty(messages);
            }
            finally
            {
                CloseIfOpen(window, closed);
            }
        });
    }
}
