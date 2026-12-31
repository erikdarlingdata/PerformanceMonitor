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
using System.Reflection;
using System.Threading.Tasks;
using System.Windows.Controls;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#13505: what the Viewer's Query Tag Usage window says about deadlocks, and how its tag picker follows the tags.</summary>
[Collection("application-theme")]
public sealed class QueryTagUsageWindowTests
{
    [Fact]
    public void ADeadlockWithoutAReadableGraph_AndACutScan_AreSaid() => StaTestThread.Run(() =>
    {
        var data = new QueryTagRollupData(
            [new QueryTagNode(1, "A", null)], new Dictionary<string, List<QueryTagRollupFact>>(),
            [new QueryTagDeadlockFact(1, new Dictionary<int, int>(), 0, true)], true,
            new Dictionary<string, string>(), new Dictionary<int, string>(), new Dictionary<string, string>());
        var view = QueryTagUsageView.Build(data, [(1, "s")], allServers: false, tagFilter: null);
        var window = new QueryTagUsageWindow(null!, null!, null!);

        window.Render(new QueryTagUsageResult(null, view.Tables.Where(t => t.Section == "deadlocks").ToList()));

        var said = window.TablesPanel.Children.OfType<TextBlock>().Select(t => t.Text).ToList();
        Assert.Contains(said, t => t.Contains("Deadlocks 1", StringComparison.Ordinal));
        Assert.Contains(said, t => t.Contains("1 deadlock ", StringComparison.Ordinal) && t.Contains("2,000", StringComparison.Ordinal));
        return 0;
    });

    [Fact]
    public void ThePicker_KeepsTheTagByItsId_SaysWhenItIsGone_AndStartsNoRead() => StaTestThread.Run(() =>
    {
        var reads = 0;
        var window = new QueryTagUsageWindow(null!, null!, () =>
        {
            reads++;
            return Task.FromException<List<DarlingServer>>(new InvalidOperationException("no store"));
        });
        ComboBox Box(string name) => (ComboBox)typeof(QueryTagUsageWindow).GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(window)!;
        var picker = Box("_tag");
        Box("_scope").SelectedIndex = 1;
        Assert.Null(window.FillTags([new(1, "A", null), new(2, "B", null)]));
        var before = reads;
        picker.SelectedItem = "B";
        Assert.True(reads > before);
        before = reads;

        Assert.Null(window.FillTags([new(1, "A", null), new(2, "Renamed", 1), new(3, "New", null)]));
        Assert.EndsWith("Renamed", (string)picker.SelectedItem, StringComparison.Ordinal);
        Assert.Contains("New", picker.Items.Cast<string>());

        Assert.Contains("Renamed", window.FillTags([new(1, "A", null)]) ?? "", StringComparison.Ordinal);
        Assert.Equal(QueryTagUsageView.AllChoice, picker.SelectedItem);
        Assert.Equal(before, reads);
        return 0;
    });
}
