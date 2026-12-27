/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Windows.Controls;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace Lite.Tests;

/// <summary>#13505: what Lite's Query Tag Usage window says about deadlocks, how its tag picker follows the tags, and whose clock its range uses.</summary>
[Collection("application-theme")]
public sealed class QueryTagUsageWindowTests
{
    private static readonly DateTime Made = new(2026, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);

    private static QueryTagRow Tag(int id, string name, int? parent = null, int day = 0) => new(id, name, parent, 0, null, Made.AddDays(day));

    private static T Field<T>(QueryTagUsageWindow window, string name) =>
        (T)typeof(QueryTagUsageWindow).GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(window)!;

    [Fact]
    public void ADeadlockWithoutAReadableGraph_AndACutScan_AreSaid() => StaTestThread.Run(() =>
    {
        string[] sections = ["plan_cache", "query_store", "procedures", "blocking_reports", "blocking_snapshots"];
        var data = new QueryTagRollupData(
            [Tag(1, "A")], sections.ToDictionary(s => s, _ => new List<QueryTagRollupFact>()),
            [new QueryTagDeadlockFact(1, new Dictionary<int, int>(), 0, true)], true, new Dictionary<string, string>());
        var view = QueryTagUsageView.Build(data, [(1, "s")], allServers: false, tagFilter: null);
        var window = new QueryTagUsageWindow(null!, (1, "s"), [], ServerClock.Utc);

        window.Render(new QueryTagUsageResult(null, view.Tables.Where(t => t.Section == "deadlocks").ToList()));

        var said = window.TablesPanel.Children.OfType<TextBlock>().Select(t => t.Text).ToList();
        Assert.Contains(said, t => t.Contains("Deadlocks 1", StringComparison.Ordinal));
        Assert.Contains(said, t => t.Contains("1 deadlock ", StringComparison.Ordinal) && t.Contains("2,000", StringComparison.Ordinal));
        return 0;
    });

    /// <summary>The last step is a deleted tag whose id a new tag got: another tag, so the picked one is gone.</summary>
    [Fact]
    public void ThePicker_KeepsTheTagByItsId_AndSaysWhenItIsGone() => StaTestThread.Run(() =>
    {
        var window = new QueryTagUsageWindow(null!, (1, "s"), [], ServerClock.Utc);
        var picker = Field<ComboBox>(window, "_tag");
        Assert.Null(window.FillTags([Tag(1, "A"), Tag(2, "B")]));
        StaTestThread.WithDispatcherContext(() => picker.SelectedItem = "B");

        Assert.Null(window.FillTags([Tag(1, "A"), Tag(2, "Renamed", 1), Tag(3, "New")]));
        Assert.EndsWith("Renamed", (string)picker.SelectedItem, StringComparison.Ordinal);
        Assert.Contains("New", picker.Items.Cast<string>());

        Assert.Contains("Renamed", window.FillTags([Tag(1, "A"), Tag(2, "Other", day: 1)]) ?? "", StringComparison.Ordinal);
        Assert.Equal(QueryTagGrid.AllChoice, picker.SelectedItem);
        return 0;
    });

    [Fact]
    public void TheRange_FollowsTheClockOfTheWindowsServer_AndLocalTimeForAllServers() => StaTestThread.Run(() =>
    {
        var saved = ServerTimeHelper.CurrentDisplayMode;
        try
        {
            ServerTimeHelper.CurrentDisplayMode = TimeDisplayMode.ServerTime;
            var window = new QueryTagUsageWindow(null!, (1, "s"), [], ServerClock.FixedOffset(13 * 60 + 17));
            var range = Field<TimeRangePicker>(window, "_range");
            Assert.Equal(TimeSpan.FromMinutes(13 * 60 + 17), range.Zone.GetUtcOffset(Made));

            StaTestThread.WithDispatcherContext(() => Field<ComboBox>(window, "_scope").SelectedIndex = 1);
            Assert.Equal(TimeZoneInfo.Local, range.Zone);
        }
        finally
        {
            ServerTimeHelper.CurrentDisplayMode = saved;
        }

        return 0;
    });
}
