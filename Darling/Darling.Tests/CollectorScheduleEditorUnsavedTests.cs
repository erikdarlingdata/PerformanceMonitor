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
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>The Collector Schedules window keeps what the person typed (#12969): a cell with no valid value stops the Save, and
/// unsaved edits are asked about before a scope change, "Use default schedule" or a close drops them.</summary>
[Collection("application-theme")]
public sealed class CollectorScheduleEditorUnsavedTests
{
    private const int ServerId = 41;

    private sealed class Harness
    {
        public List<string> Messages { get; } = new();
        public List<(int? Scope, List<CollectorScheduleRow> Rows)> Written { get; } = new();
        public int Asked { get; set; }
        public MessageBoxResult Answer { get; set; } = MessageBoxResult.Cancel;
        public bool Closed { get; set; }
    }

    private static void OnShownWindow(Func<CollectorScheduleEditorWindow, Harness, Task> body) =>
        StaTestThread.Run(async () =>
        {
            _ = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            var harness = new Harness();
            /* The store the stubs stand for: a server override that a Save writes is read back. */
            var stored = new List<CollectorScheduleRow> { new(ServerId, "wait_stats", 7, null, null) };
            var window = new CollectorScheduleEditorWindow(
                new ViewerDataService("Host=127.0.0.1;Port=1;Username=u;Database=d"),
                new List<DarlingServer> { new(ServerId, "Sales", "Sales", true, null) })
            {
                ShowSaveMessage = (text, _, _) => harness.Messages.Add(text),
                ReadSchedules = () => Task.FromResult(stored.ToList()),
                ReadSchedulesForSave = _ => Task.FromResult(stored.ToList()),
                ReadRunTimes = () => Task.FromResult(new List<CollectorRunTimeRow>()),
                ReadRunTimesForSave = _ => Task.FromResult(new List<CollectorRunTimeRow>()),
                AskLeave = () =>
                {
                    harness.Asked++;
                    return harness.Answer;
                },
            };
            window.WriteSchedules = (scope, rows, _, _) =>
            {
                var written = rows.ToList();
                harness.Written.Add((scope, written));
                stored.RemoveAll(r => r.ServerId == scope);
                stored.AddRange(written);
                return Task.CompletedTask;
            };
            window.Closed += (_, _) => harness.Closed = true;
            try
            {
                StaTestThread.ShowOffScreen(window);
                StaTestThread.Settle(window);
                await body(window, harness);
            }
            finally
            {
                harness.Answer = MessageBoxResult.No;
                window.Close();
                await Until(() => harness.Closed);
            }
        });

    private static async Task Until(Func<bool> done)
    {
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (!done())
        {
            Assert.True(DateTime.UtcNow < deadline, "the window did not finish");
            await Task.Delay(10);
        }
    }

    private static CollectorScheduleEditItem Row(CollectorScheduleEditorWindow window, string name) =>
        window.ScheduleGrid.Items.Cast<CollectorScheduleEditItem>().Single(i => i.Name == name);

    private static DataGridColumn Column(CollectorScheduleEditorWindow window, string header) =>
        window.ScheduleGrid.Columns.Single(c => (string)c.Header == header);

    /// <summary>Opens a cell for editing and types into it, without leaving it.</summary>
    private static void Type(CollectorScheduleEditorWindow window, string collector, string header, string text)
    {
        var item = Row(window, collector);
        var column = Column(window, header);
        window.ScheduleGrid.ScrollIntoView(item, column);
        StaTestThread.Settle(window);
        window.ScheduleGrid.CurrentCell = new DataGridCellInfo(item, column);
        Assert.True(window.ScheduleGrid.BeginEdit(), "the cell did not open for editing");
        Assert.IsType<TextBox>(column.GetCellContent(item)).Text = text;
    }

    private static void ClickSave(CollectorScheduleEditorWindow window) =>
        window.SaveButton.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));

    private static void AssertInCell(CollectorScheduleEditorWindow window, string collector, string header, string text)
    {
        Assert.Same(Row(window, collector), window.ScheduleGrid.CurrentCell.Item);
        Assert.Equal(header, window.ScheduleGrid.CurrentCell.Column.Header);
        Assert.Equal(text, Assert.IsType<TextBox>(window.ScheduleGrid.CurrentCell.Column.GetCellContent(Row(window, collector))).Text);
    }

    [Theory]
    [InlineData("Every (min)", "abc", false, "Every (min) for server_config must be a whole number from 0 to 525600.")]
    [InlineData("Every (min)", "abc", true, "Every (min) for server_config must be a whole number from 0 to 525600.")]
    [InlineData("Keep (days)", "", false, "Keep (days) for server_config must be a whole number from 1 to 3650.")]
    public void Save_WithACellThatHoldsNoNumber_NamesIt_StaysOpen_AndSavesOnceItIsFixed(string header, string text, bool leaveTheRow, string refusal)
    {
        OnShownWindow(async (window, harness) =>
        {
            Type(window, "server_config", header, text);
            if (leaveTheRow)
            {
                window.ScheduleGrid.CurrentCell = new DataGridCellInfo(Row(window, "wait_stats"), Column(window, header));
            }

            ClickSave(window);

            Assert.Equal(refusal, Assert.Single(harness.Messages));
            Assert.Empty(harness.Written);
            Assert.False(harness.Closed);
            AssertInCell(window, "server_config", header, text);

            Assert.IsType<TextBox>(Column(window, header).GetCellContent(Row(window, "server_config"))).Text = "45";
            ClickSave(window);
            await Until(() => harness.Closed);
            var row = Assert.Single(Assert.Single(harness.Written).Rows, r => r.CollectorName == "server_config");
            Assert.Equal(45, header == "Every (min)" ? row.FrequencyMinutes : row.RetentionDays);
            Assert.Equal(0, harness.Asked);
        });
    }

    [Fact]
    public void Save_WithARunAtThatIsNoTime_NamesTheCollector_AndPutsTheKeyboardInTheCell()
    {
        OnShownWindow((window, harness) =>
        {
            Type(window, "server_config", "Run at (HH:MM)", "abc");
            ClickSave(window);

            Assert.StartsWith("'server_config': Run at", Assert.Single(harness.Messages), StringComparison.Ordinal);
            Assert.Empty(harness.Written);
            AssertInCell(window, "server_config", "Run at (HH:MM)", "abc");
            return Task.CompletedTask;
        });
    }

    [Fact]
    public void AScopeChange_WithUnsavedEdits_AsksFirst()
    {
        OnShownWindow(async (window, harness) =>
        {
            Type(window, "server_config", "Every (min)", "45");
            window.ScopeCombo.SelectedIndex = 1;
            Assert.Equal(1, harness.Asked);
            Assert.Equal(0, window.ScopeCombo.SelectedIndex);
            Assert.Equal(45, Row(window, "server_config").FrequencyMinutes);

            harness.Answer = MessageBoxResult.Yes;
            window.ScopeCombo.SelectedIndex = 1;
            await Until(() => window.ScopeCombo.SelectedIndex == 1);
            var saved = Assert.Single(harness.Written);
            Assert.Null(saved.Scope);
            Assert.Contains(saved.Rows, r => r.CollectorName == "server_config" && r.FrequencyMinutes == 45);
            Assert.Equal(7, Row(window, "wait_stats").FrequencyMinutes);
            Assert.False(harness.Closed);

            /* Nothing is unsaved after the Save, so going back asks nothing and shows what was saved. */
            window.ScopeCombo.SelectedIndex = 0;
            Assert.Equal(2, harness.Asked);
            Assert.Equal(45, Row(window, "server_config").FrequencyMinutes);

            harness.Answer = MessageBoxResult.No;
            Type(window, "server_config", "Every (min)", "50");
            window.ScopeCombo.SelectedIndex = 1;
            Assert.Equal(1, window.ScopeCombo.SelectedIndex);
            Assert.Single(harness.Written);
        });
    }

    [Fact]
    public void UseDefaultSchedule_WithUnsavedEdits_AsksFirst()
    {
        OnShownWindow((window, harness) =>
        {
            window.ScopeCombo.SelectedIndex = 1;
            Type(window, "wait_stats", "Every (min)", "9");
            window.UseDefaultCheckBox.IsChecked = true;
            Assert.Equal(1, harness.Asked);
            Assert.False(window.UseDefaultCheckBox.IsChecked);
            Assert.Equal(9, Row(window, "wait_stats").FrequencyMinutes);

            harness.Answer = MessageBoxResult.No;
            window.UseDefaultCheckBox.IsChecked = true;
            Assert.True(window.UseDefaultCheckBox.IsChecked);
            Assert.NotEqual(9, Row(window, "wait_stats").FrequencyMinutes);
            return Task.CompletedTask;
        });
    }

    [Fact]
    public void Closing_WithUnsavedEdits_AsksFirst()
    {
        OnShownWindow(async (window, harness) =>
        {
            Type(window, "server_config", "Every (min)", "45");
            window.Close();
            Assert.Equal(1, harness.Asked);
            Assert.False(harness.Closed);

            harness.Answer = MessageBoxResult.Yes;
            window.Close();
            await Until(() => harness.Closed);
            Assert.Contains(Assert.Single(harness.Written).Rows, r => r.CollectorName == "server_config" && r.FrequencyMinutes == 45);
        });
    }

    [Fact]
    public void Closing_WhileASavedScheduleIsReadAgain_ClosesOnceItIsRead()
    {
        OnShownWindow(async (window, harness) =>
        {
            var read = window.ReadSchedules;
            var release = new TaskCompletionSource();
            window.ReadSchedules = async () =>
            {
                await release.Task;
                return await read();
            };
            harness.Answer = MessageBoxResult.Yes;
            Type(window, "server_config", "Every (min)", "45");
            window.ScopeCombo.SelectedIndex = 1;
            await Until(() => harness.Written.Count == 1);

            window.Close();
            Assert.False(harness.Closed);
            release.SetResult();
            await Until(() => harness.Closed);
            Assert.Equal(1, harness.Asked);
        });
    }

    /// <summary>#13606: "Apply Default to All Servers" reads again while the opening read still runs, and the opening read ends last.</summary>
    [Fact]
    public void AnOlderOpeningRead_DoesNotDropWhatWasTypedAfterTheNewerOne() =>
        StaTestThread.Run(async () =>
        {
            _ = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            var reads = new List<TaskCompletionSource<List<CollectorScheduleRow>>>();
            var window = new CollectorScheduleEditorWindow(
                new ViewerDataService("Host=127.0.0.1;Port=1;Username=u;Database=d"),
                new List<DarlingServer> { new(ServerId, "Sales", "Sales", true, null) })
            {
                ReadSchedules = () =>
                {
                    reads.Add(new());
                    return reads[^1].Task;
                },
                ReadRunTimes = () => Task.FromResult(new List<CollectorRunTimeRow>()),
                AskYesNo = (_, _, _) => MessageBoxResult.Yes,
                AskLeave = () => MessageBoxResult.No,
                ResetAllServerSchedules = () => Task.FromResult(new CollectorScheduleResetCounts(ScheduleOverrides: 1, RunTimes: 0)),
            };
            var closed = false;
            window.Closed += (_, _) => closed = true;
            try
            {
                StaTestThread.ShowOffScreen(window);
                await Until(() => reads.Count == 1);
                window.ApplyDefaultToAllButton.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
                await Until(() => reads.Count == 2);
                reads[1].SetResult([]);
                await Until(() => window.ScheduleGrid.Items.Count > 0);
                Row(window, "wait_stats").FrequencyMinutes = 9;

                reads[0].SetResult([new(null, "wait_stats", 7, null, null)]);
                StaTestThread.Settle(window);
                await Task.Yield();
                Assert.Equal(9, Row(window, "wait_stats").FrequencyMinutes);
            }
            finally
            {
                window.Close();
                await Until(() => closed);
            }
        });

    /// <summary>#13606: a scope picked before the stored rows are in would show the defaults as if they were stored.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TheScopePicker_IsOffUntilTheOpeningReadEnds(bool fails) =>
        StaTestThread.Run(async () =>
        {
            _ = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            var read = new TaskCompletionSource<List<CollectorScheduleRow>>();
            var window = new CollectorScheduleEditorWindow(
                new ViewerDataService("Host=127.0.0.1;Port=1;Username=u;Database=d"),
                new List<DarlingServer> { new(ServerId, "Sales", "Sales", true, null) })
            {
                ReadSchedules = () => read.Task,
                ReadRunTimes = () => Task.FromResult(new List<CollectorRunTimeRow>()),
                AskLeave = () => MessageBoxResult.No,
            };
            var closed = false;
            window.Closed += (_, _) => closed = true;
            try
            {
                StaTestThread.ShowOffScreen(window);
                StaTestThread.Settle(window);
                Assert.False(window.ScopeCombo.IsEnabled);

                if (fails)
                {
                    read.SetException(new InvalidOperationException("no store"));
                }
                else
                {
                    read.SetResult([]);
                }

                await Until(() => window.ScheduleGrid.Items.Count > 0);
                await Until(() => window.ScopeCombo.IsEnabled);
            }
            finally
            {
                window.Close();
                await Until(() => closed);
            }
        });

    /// <summary>#13606: what is typed or picked while "Apply Default to All Servers" runs would be lost when it reads the rows again.</summary>
    [Fact]
    public void ApplyDefaultToAll_TurnsTheEditorOff_UntilItsRowsAreIn_AlsoWhenTheOpeningReadEndsMeanwhile() =>
        StaTestThread.Run(async () =>
        {
            _ = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            var reads = new List<TaskCompletionSource<List<CollectorScheduleRow>>>();
            var write = new TaskCompletionSource<CollectorScheduleResetCounts>();
            var window = new CollectorScheduleEditorWindow(
                new ViewerDataService("Host=127.0.0.1;Port=1;Username=u;Database=d"),
                new List<DarlingServer> { new(ServerId, "Sales", "Sales", true, null) })
            {
                ReadSchedules = () =>
                {
                    reads.Add(new());
                    return reads[^1].Task;
                },
                ReadRunTimes = () => Task.FromResult(new List<CollectorRunTimeRow>()),
                AskYesNo = (_, _, _) => MessageBoxResult.Yes,
                AskLeave = () => MessageBoxResult.No,
                ResetAllServerSchedules = () => write.Task,
            };
            bool[] On() => [window.ScopeCombo.IsEnabled, window.ScheduleGrid.IsEnabled, window.SaveButton.IsEnabled];
            var closed = false;
            window.Closed += (_, _) => closed = true;
            try
            {
                StaTestThread.ShowOffScreen(window);
                await Until(() => reads.Count == 1);
                window.ApplyDefaultToAllButton.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
                Assert.Equal([false, false, false], On());

                reads[0].SetResult([]);
                await Until(() => window.ScheduleGrid.Items.Count > 0);
                StaTestThread.Settle(window);
                Assert.Equal([false, false, false], On());

                write.SetResult(new CollectorScheduleResetCounts(ScheduleOverrides: 1, RunTimes: 0));
                await Until(() => reads.Count == 2);
                Assert.Equal([false, false, false], On());

                reads[1].SetResult([]);
                await Until(() => On().All(on => on));
            }
            finally
            {
                window.Close();
                await Until(() => closed);
            }
        });
}
