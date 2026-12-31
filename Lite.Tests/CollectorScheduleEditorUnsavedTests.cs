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
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>Lite's Collector Schedules window keeps what the person typed (#12969): a cell with no valid value stops the Save, unsaved
/// edits are asked about before they are dropped, and a schedule file that cannot be written changes no schedule in use.</summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class CollectorScheduleEditorUnsavedTests
{
    private const string ServerId = "server-1";

    private sealed class Harness
    {
        public required string Dir { get; init; }
        public required ScheduleManager Schedules { get; init; }
        public required CollectorScheduleEditorWindow Window { get; init; }
        public List<string> Messages { get; } = new();
        public int Asked { get; set; }
        public MessageBoxResult Answer { get; set; } = MessageBoxResult.Cancel;
        public bool Closed { get; set; }
    }

    private static void OnShownWindow(bool forServer, Action<Harness> body)
    {
        var dir = DialogWalkTestHost.ScratchDir("ScheduleUnsaved");
        try
        {
            StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
            {
                var schedules = new ScheduleManager(dir);
                var servers = new ServerManager(dir);
                if (forServer)
                {
                    var own = schedules.GetSchedulesForServer(ServerId).ToList();
                    own.Single(s => s.Name == "wait_stats").FrequencyMinutes = 7;
                    schedules.SetScheduleForServer(ServerId, own);
                }

                var window = forServer
                    ? new CollectorScheduleEditorWindow(schedules, servers, new ServerConnection { Id = ServerId, DisplayName = "Sales" })
                    : new CollectorScheduleEditorWindow(schedules, servers);
                var harness = new Harness { Dir = dir, Schedules = schedules, Window = window };
                window.ShowSaveMessage = harness.Messages.Add;
                window.AskLeave = () =>
                {
                    harness.Asked++;
                    return harness.Answer;
                };
                window.Closed += (_, _) => harness.Closed = true;
                try
                {
                    DialogWalkTestHost.Show(window);
                    body(harness);
                }
                finally
                {
                    harness.Answer = MessageBoxResult.No;
                    window.Close();
                }

                return true;
            }));
        }
        finally
        {
            DialogWalkTestHost.Delete(dir);
        }
    }

    private static CollectorSchedule Row(Harness h, string name) =>
        h.Window.ScheduleGrid.Items.Cast<CollectorSchedule>().Single(i => i.Name == name);

    private static int Stored(Harness h, string name) =>
        h.Schedules.GetDefaultSchedule().Single(s => s.Name == name).FrequencyMinutes;

    private static DataGridColumn Column(Harness h, string header) =>
        h.Window.ScheduleGrid.Columns.Single(c => (string)c.Header == header);

    /// <summary>Opens a cell for editing and types into it, without leaving it.</summary>
    private static void Type(Harness h, string collector, string header, string text)
    {
        var grid = h.Window.ScheduleGrid;
        var item = Row(h, collector);
        var column = Column(h, header);
        grid.ScrollIntoView(item, column);
        StaTestThread.Settle(h.Window);
        grid.CurrentCell = new DataGridCellInfo(item, column);
        Assert.True(grid.BeginEdit(), "the cell did not open for editing");
        Assert.IsType<TextBox>(column.GetCellContent(item)).Text = text;
    }

    private static void ClickSave(Harness h) =>
        h.Window.SaveButton.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));

    [Theory]
    [InlineData("Every (min)", "abc", false, "Every (min) for server_config must be a whole number of 0 or more.")]
    [InlineData("Every (min)", "abc", true, "Every (min) for server_config must be a whole number of 0 or more.")]
    [InlineData("Look back (days)", "", false, "Look back (days) for server_config must be a whole number of 1 or more.")]
    [InlineData("Run at (HH:MM)", "abc", false, "'server_config': Run at must be a 24-hour time from 00:00 to 23:59, such as 02:00.")]
    public void Save_WithACellThatHoldsNoValidValue_NamesIt_AndStaysOpenInThatCell(string header, string text, bool leaveTheRow, string refusal)
    {
        OnShownWindow(forServer: false, h =>
        {
            Type(h, "server_config", header, text);
            if (leaveTheRow)
            {
                h.Window.ScheduleGrid.CurrentCell = new DataGridCellInfo(Row(h, "wait_stats"), Column(h, header));
            }

            ClickSave(h);

            Assert.Equal(refusal, Assert.Single(h.Messages));
            Assert.False(h.Closed);
            Assert.False(h.Window.Saved);
            Assert.Same(Row(h, "server_config"), h.Window.ScheduleGrid.CurrentCell.Item);
            Assert.Equal(header, h.Window.ScheduleGrid.CurrentCell.Column.Header);
            Assert.Equal(text, Assert.IsType<TextBox>(Column(h, header).GetCellContent(Row(h, "server_config"))).Text);
        });
    }

    [Fact]
    public void UseDefaultSchedule_WithUnsavedEdits_AsksFirst()
    {
        OnShownWindow(forServer: true, h =>
        {
            Type(h, "wait_stats", "Every (min)", "9");
            h.Window.UseDefaultCheckBox.IsChecked = true;
            Assert.Equal(1, h.Asked);
            Assert.False(h.Window.UseDefaultCheckBox.IsChecked);
            Assert.Equal(9, Row(h, "wait_stats").FrequencyMinutes);

            h.Answer = MessageBoxResult.No;
            h.Window.UseDefaultCheckBox.IsChecked = true;
            Assert.True(h.Window.UseDefaultCheckBox.IsChecked);
            Assert.NotEqual(9, Row(h, "wait_stats").FrequencyMinutes);
        });
    }

    [Theory]
    [InlineData(MessageBoxResult.Yes)]
    [InlineData(MessageBoxResult.No)]
    public void ApplyingTheDefaultToAll_WithUnsavedEdits_AsksOnce_AndNoServerKeepsItsOwnSchedule(MessageBoxResult answer)
    {
        OnShownWindow(forServer: true, h =>
        {
            Type(h, "wait_stats", "Every (min)", "9");
            h.Answer = answer;
            h.Window.AskYesNo = (_, _, _) => MessageBoxResult.Yes;

            h.Window.ApplyDefaultToAllButton.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));

            Assert.Equal(1, h.Asked);
            Assert.False(h.Schedules.HasServerOverride(ServerId));
            Assert.True(h.Window.UseDefaultCheckBox.IsChecked);
        });
    }

    [Fact]
    public void Closing_WithUnsavedEdits_AsksFirst()
    {
        OnShownWindow(forServer: false, h =>
        {
            Type(h, "server_config", "Every (min)", "45");
            h.Window.Close();
            Assert.Equal(1, h.Asked);
            Assert.False(h.Closed);

            h.Answer = MessageBoxResult.Yes;
            h.Window.Close();
            Assert.True(h.Closed);
            Assert.Equal(45, Stored(h, "server_config"));
        });
    }

    /// <summary>The schedule file is read-only, so its write throws. The default scope, a server's own schedule and a server put back
    /// on the default each keep what was in use, and the window says why and stays open.</summary>
    [Theory]
    [InlineData("default")]
    [InlineData("server")]
    [InlineData("use default")]
    public void ASaveWhoseFileCannotBeWritten_ChangesNoScheduleInUse_AndSaysWhy(string scope)
    {
        OnShownWindow(forServer: scope != "default", h =>
        {
            var before = Values(h);
            if (scope == "use default")
            {
                h.Window.UseDefaultCheckBox.IsChecked = true;
            }
            else
            {
                Row(h, "wait_stats").FrequencyMinutes = 9;
                Row(h, "server_config").FrequencyMinutes = 45;
            }

            var file = Path.Combine(h.Dir, "collection_schedule.json");
            File.SetAttributes(file, FileAttributes.ReadOnly);
            try
            {
                ClickSave(h);
            }
            finally
            {
                File.SetAttributes(file, FileAttributes.Normal);
            }

            Assert.StartsWith("Could not save the collector schedules: ", Assert.Single(h.Messages), StringComparison.Ordinal);
            Assert.False(h.Closed);
            Assert.False(h.Window.Saved);
            Assert.Equal(scope != "default", h.Schedules.HasServerOverride(ServerId));
            Assert.Equal(before, Values(h));
        });
    }

    [Fact]
    public void ApplyingTheDefaultToAll_WhenTheFileCannotBeWritten_KeepsEveryServersSchedule()
    {
        OnShownWindow(forServer: true, h =>
        {
            h.Schedules.SetScheduleForServer("second", h.Schedules.GetSchedulesForServer(ServerId).ToList());
            var file = Path.Combine(h.Dir, "collection_schedule.json");
            File.SetAttributes(file, FileAttributes.ReadOnly);
            try
            {
                Assert.ThrowsAny<Exception>(() => h.Schedules.RemoveAllServerOverrides());
            }
            finally
            {
                File.SetAttributes(file, FileAttributes.Normal);
            }

            Assert.True(h.Schedules.HasServerOverride(ServerId));
            Assert.True(h.Schedules.HasServerOverride("second"));

            Assert.Equal(2, h.Schedules.RemoveAllServerOverrides());
            Assert.False(h.Schedules.HasServerOverride(ServerId));
            Assert.False(h.Schedules.HasServerOverride("second"));
        });
    }

    private static List<string> Values(Harness h) =>
        h.Schedules.GetDefaultSchedule().Concat(h.Schedules.GetSchedulesForServer(ServerId))
            .Select(s => $"{s.Name} {s.Enabled} {s.FrequencyMinutes} {s.RetentionDays} {s.RunAt}")
            .ToList();
}
