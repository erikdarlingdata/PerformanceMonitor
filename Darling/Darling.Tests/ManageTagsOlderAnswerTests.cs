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
using System.Windows;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#13606: the Manage Server Tags window shows the state after the last change, whichever read ends last.</summary>
[Collection("application-theme")]
public sealed class ManageTagsOlderAnswerTests
{
    private const BindingFlags Private = BindingFlags.Instance | BindingFlags.NonPublic;
    private static readonly DarlingTag One = new(1, "One", null, 0);
    private static readonly DarlingTag Two = new(2, "Two", null, 1);

    private static void OnWindow(Func<ManageTagsWindow, List<TaskCompletionSource<(List<DarlingTag> Tags, List<DarlingTagAssignment> Assignments)>>, Task> body) =>
        StaTestThread.Run(async () =>
        {
            _ = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            var reads = new List<TaskCompletionSource<(List<DarlingTag> Tags, List<DarlingTagAssignment> Assignments)>>();
            var window = new ManageTagsWindow(
                new ViewerDataService("Host=127.0.0.1;Port=1;Username=u;Database=d"),
                new List<DarlingServer> { new(41, "Sales", "Sales", true, null) })
            {
                ReadTags = () =>
                {
                    reads.Add(new());
                    return reads[^1].Task;
                },
                SaveAssignment = (_, _, _) => Task.CompletedTask,
            };
            try
            {
                await body(window, reads);
            }
            finally
            {
                window.Close();
            }
        });

    private static Task Reload(ManageTagsWindow window) =>
        (Task)typeof(ManageTagsWindow).GetMethod("ReloadTagsAsync", Private)!.Invoke(window, null)!;

    private static string[] Shown(ManageTagsWindow window) =>
        window.TagTree.ItemsSource.Cast<TagNode>().Select(n => n.Tag.Name).ToArray();

    [Fact]
    public void AnOlderReload_DoesNotReplaceTheNewerOne() => OnWindow(async (window, reads) =>
    {
        var older = Reload(window);
        var newer = Reload(window);
        reads[1].SetResult(([One, Two], []));
        await newer;
        reads[0].SetResult(([One], []));
        await older;

        Assert.Equal(["One", "Two"], Shown(window));
    });

    /// <summary>The reload read the servers before the box was ticked, so its answer alone would untick it.</summary>
    [Fact]
    public void AServerTickedWhileAReloadRuns_StaysTicked() => OnWindow(async (window, reads) =>
    {
        var opening = Reload(window);
        reads[0].SetResult(([One], []));
        await opening;
        typeof(ManageTagsWindow).GetField("_selectedNode", Private)!.SetValue(window, window.TagTree.ItemsSource.Cast<TagNode>().Single());

        var older = Reload(window);
        var tick = (Task)typeof(ManageTagsWindow).GetMethod("ApplyAssignmentAsync", Private)!.Invoke(window, [41, true])!;
        foreach (var later in reads.Skip(2))
        {
            later.SetResult(([One], [new DarlingTagAssignment(41, 1)]));
        }

        await tick;
        reads[1].SetResult(([One], []));
        await older;

        Assert.True(Assert.Single(window.ServerCheckList.ItemsSource.Cast<ServerCheckItem>()).IsChecked);
    });

    [Fact]
    public void CheckAllThatEndsAfterAnotherTagIsPicked_DoesNotTickItsBoxes() => OnWindow(async (window, reads) =>
    {
        var opening = Reload(window);
        reads[0].SetResult(([One, Two], []));
        await opening;
        void Pick(string name)
        {
            typeof(ManageTagsWindow).GetField("_selectedNode", Private)!.SetValue(window, window.TagTree.ItemsSource.Cast<TagNode>().Single(n => n.Tag.Name == name));
            typeof(ManageTagsWindow).GetMethod("RefreshMembers", Private)!.Invoke(window, null);
        }

        bool Ticked() => Assert.Single(window.ServerCheckList.ItemsSource.Cast<ServerCheckItem>()).IsChecked;
        var save = new TaskCompletionSource();
        window.SaveAssignment = (_, _, _) => save.Task;

        Pick("One");
        var checkAll = (Task)typeof(ManageTagsWindow).GetMethod("BulkSetAsync", Private)!.Invoke(window, [true])!;
        Pick("Two");
        save.SetResult();
        await checkAll;

        Assert.False(Ticked());
        Pick("One");
        Assert.True(Ticked());
    });
}
