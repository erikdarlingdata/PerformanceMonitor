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
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using System.Windows.Input;
using System.Windows.Media;
using System.Windows.Threading;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#13879: ticking a server in Manage Server Tags keeps the keyboard on that server, whatever the save rebuilds.</summary>
[Collection("application-theme")]
public sealed class ManageTagsKeyboardPlaceTests
{
    private static readonly DarlingTag One = new(1, "One", null, 0);

    private static void OnWindow(Func<ManageTagsWindow, Task> body) => StaTestThread.Run(async () =>
    {
        _ = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var window = new ManageTagsWindow(
            new ViewerDataService("Host=127.0.0.1;Port=1;Username=u;Database=d"),
            [new(41, "Sales", "Sales", true, null), new(42, "Web", "Web", true, null)])
        {
            ReadTags = () => Task.FromResult<(List<DarlingTag>, List<DarlingTagAssignment>)>(([One], [])),
            SaveAssignment = (_, _, _) => Task.CompletedTask,
        };
        StaTestThread.ShowOffScreen(window);
        try
        {
            await Idle(window);
            ((TreeViewItem)window.TagTree.ItemContainerGenerator.ContainerFromIndex(0)).IsSelected = true;
            await Idle(window);
            await body(window);
        }
        finally
        {
            window.Close();
        }
    });

    private static Task Idle(Window window) => window.Dispatcher.InvokeAsync(() => { }, DispatcherPriority.ContextIdle).Task;

    private static IEnumerable<DependencyObject> Visuals(DependencyObject root) =>
        Enumerable.Range(0, VisualTreeHelper.GetChildrenCount(root)).Select(i => VisualTreeHelper.GetChild(root, i))
            .SelectMany(c => Visuals(c).Prepend(c));

    private static CheckBox Box(ManageTagsWindow window, int serverId) =>
        Visuals(window.ServerCheckList).OfType<CheckBox>().Single(b => ((ServerCheckItem)b.DataContext).ServerId == serverId);

    private static void Tick(ManageTagsWindow window, int serverId)
    {
        var box = Box(window, serverId);
        box.Focus();
        box.IsChecked = true;
        box.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
    }

    /// <summary>Starts a reload whose answer never arrives, so that the save beside it reads the tags again.</summary>
    private static void ReloadBeside(ManageTagsWindow window, List<DarlingTag> tagsAfterwards)
    {
        window.ReadTags = () => new TaskCompletionSource<(List<DarlingTag>, List<DarlingTagAssignment>)>().Task;
        _ = typeof(ManageTagsWindow).GetMethod("ReloadTagsAsync", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(window, null);
        window.ReadTags = () => Task.FromResult<(List<DarlingTag>, List<DarlingTagAssignment>)>((tagsAfterwards, [new DarlingTagAssignment(42, 1)]));
    }

    [Fact]
    public void ATickedServer_KeepsTheKeyboard_AfterTheListIsRebuilt() => OnWindow(async window =>
    {
        ReloadBeside(window, [One]);
        var before = Box(window, 42);
        Tick(window, 42);
        await Idle(window);

        var after = Box(window, 42);
        Assert.NotSame(before, after);
        Assert.True(after.IsChecked);
        Assert.Same(after, FocusManager.GetFocusedElement(window));
    });

    [Fact]
    public void WhenTheTickedServerLeftTheList_TheListHasTheKeyboard() => OnWindow(async window =>
    {
        ReloadBeside(window, []);
        Tick(window, 42);
        await Idle(window);

        Assert.Empty(window.ServerCheckList.Items);
        Assert.Same(window.ServerCheckList, FocusManager.GetFocusedElement(window));
    });

    [Fact]
    public void TheAddAllButton_KeepsTheKeyboard_AfterItsSave() => OnWindow(async window =>
    {
        var save = new TaskCompletionSource();
        window.SaveAssignment = (_, _, _) => save.Task;
        window.CheckAllButton.Focus();
        window.CheckAllButton.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
        await Idle(window);
        /* Focus() raises no event on a control that still has the keyboard, so the window's focused element would stay null (#14193). */
        Keyboard.ClearFocus();
        FocusManager.SetFocusedElement(window, null);
        save.SetResult();
        await Idle(window);

        Assert.Same(window.CheckAllButton, FocusManager.GetFocusedElement(window));
    });

    /// <summary>Close stays on during a save, so the keyboard can be there when the save ends.</summary>
    [Fact]
    public void AKeyboardMovedToCloseDuringTheSave_StaysThere() => OnWindow(async window =>
    {
        var save = new TaskCompletionSource();
        window.SaveAssignment = (_, _, _) => save.Task;
        var close = Visuals(window).OfType<Button>().Single(b => b.IsCancel);
        Tick(window, 42);
        close.Focus();
        save.SetResult();
        await Idle(window);

        Assert.True(window.TagWorkArea.IsEnabled);
        Assert.Same(close, FocusManager.GetFocusedElement(window));
    });
}
