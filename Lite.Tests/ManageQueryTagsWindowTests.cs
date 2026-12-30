/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using PerformanceMonitor.Common.QueryTags;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#12968: the Manage Query Tags window and its name prompt, driven as the real windows over a real store.</summary>
[Collection("application-theme")]
public sealed class ManageQueryTagsWindowTests : IClassFixture<SharedDuckDbFixture>
{
    private readonly LocalDataService _data;

    public ManageQueryTagsWindowTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _data = new LocalDataService(fixture.DuckDb);
    }

    [Fact]
    public async Task ARuleForARemovedServer_ShowsItAsRemoved_AndIsSavedForThatServer()
    {
        var tag = await _data.CreateQueryTagAsync("Reports", null);
        await _data.AddQueryTagRuleAsync(new QueryTagRuleInput(QueryTagRuleField.Login, "gone*", tag, Priority: 1, ServerId: 99));
        await _data.AddQueryTagRuleAsync(new QueryTagRuleInput(QueryTagRuleField.Login, "all*", tag, Priority: 2));

        WithWindow(async window =>
        {
            window.RuleGrid.SelectedIndex = 0;
            Assert.Equal("server 99 (removed)", (window.RuleServerBox.SelectedItem as QueryTagServerChoice)?.Name);
            window.RuleGrid.SelectedIndex = 1;
            Assert.Equal(new[] { "All servers" }, window.RuleServerBox.Items.Cast<QueryTagServerChoice>().Select(c => c.Name));

            window.RuleGrid.SelectedIndex = 0;
            Click(window, "_Add rule");
            Assert.StartsWith("That server was removed.", window.StatusText.Text);
            Assert.Equal((2, false), (window.RuleGrid.Items.Count, window.ChangedAny));

            DependencyObject tab = window.RuleGrid;
            while (tab is not TabItem) tab = LogicalTreeHelper.GetParent(tab);
            ((TabItem)tab).IsSelected = true;
            var save = LogicalButtons(window).Single(b => b.Content as string == "_Save edit");
            Assert.True(await PumpUntilAsync(() => save.IsVisible && Cells(window.RuleGrid).Any()), "the rules tab did not show");
            foreach (var (inList, end, priority) in new (bool, UIElement, string)[] { (false, save, "40"), (true, window.RuleGrid, "50") })
            {
                /* The keyboard goes back to the button, and to the list when the reload replaced the row it was in. An off-screen window does
                   not lose the focus by itself. */
                Assert.True(await PumpUntilAsync(() => Cells(window.RuleGrid).Any()), "the rows did not show");
                Assert.True((inList ? Cells(window.RuleGrid).First() : (UIElement)save).Focus());
                window.PriorityBox.Text = priority;
                save.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
                Assert.False(window.WorkArea.IsEnabled);
                /* Focus() raises no event on a control that still has the keyboard, so the window's focused element would stay null (#14193). */
                System.Windows.Input.Keyboard.ClearFocus();
                System.Windows.Input.FocusManager.SetFocusedElement(window, null);
                Assert.True(await PumpUntilAsync(() => window.WorkArea.IsEnabled && window.ChangedAny), "the save did not finish");
                Assert.Same(end, System.Windows.Input.FocusManager.GetFocusedElement(window));
            }

            /* An added rule leaves no rule open, so the next save says so and changes nothing. */
            window.RuleServerBox.SelectedItem = window.RuleServerBox.Items.Cast<QueryTagServerChoice>().First(c => c.Id is null);
            window.PatternBox.Text = "new*";
            Click(window, "_Add rule");
            /* The window closes the open rule in a later dispatcher turn than the one that enables the work area. */
            Assert.True(await PumpUntilAsync(() => window.WorkArea.IsEnabled && window.RuleGrid.Items.Count == 3 && window.RuleGrid.SelectedItem is null),
                "the new rule did not show, or a rule stayed open");
            window.StatusText.Text = string.Empty;
            Click(window, "_Save edit");
            Assert.True(window.WorkArea.IsEnabled);
            Assert.NotEmpty(window.StatusText.Text);
        });

        var saved = (await _data.GetQueryTagRulesAsync()).Single(r => r.Pattern == "gone*");
        Assert.Equal((50, (int?)99), (saved.Priority, saved.ServerId));
    }

    /* A tool can write rules while the window is open. */
    [Fact]
    public async Task AReload_KeepsWhatWasTyped_TakesOverTheOtherFields_AndNeverOpensAnotherRuleWithTheSameId()
    {
        var tag = await _data.CreateQueryTagAsync("Outside", null);
        var id = await _data.AddQueryTagRuleAsync(new QueryTagRuleInput(QueryTagRuleField.Login, "svc*", tag, Priority: 100));

        WithWindow(async window =>
        {
            window.RuleGrid.SelectedItem = window.RuleGrid.Items.Cast<QueryTagRuleView>().Single(v => v.Row.Id == id);
            window.PatternBox.Text = "typed*";
            await _data.UpdateQueryTagRuleAsync(id, new QueryTagRuleInput(QueryTagRuleField.Login, "svc*", tag, Priority: 7, Enabled: false));
            await window.ReloadAsync();
            Assert.Equal((id, "typed*", "7", (bool?)false),
                (((QueryTagRuleView)window.RuleGrid.SelectedItem).Row.Id, window.PatternBox.Text, window.PriorityBox.Text, window.EnabledBox.IsChecked));

            await _data.DeleteQueryTagRuleAsync(id);
            Assert.Equal(id, await _data.AddQueryTagRuleAsync(new QueryTagRuleInput(QueryTagRuleField.Login, "other*", tag)));
            await window.ReloadAsync();
            Assert.Null(window.RuleGrid.SelectedItem);
        });
    }

    [Fact]
    public async Task AReload_KeepsTheChosenRuleTag_AndChoosesNoneOnceItIsDeleted()
    {
        await _data.CreateQueryTagAsync("Alpha", null);
        var chosen = await _data.CreateQueryTagAsync("Beta", null);
        await _data.AddQueryTagRuleAsync(new QueryTagRuleInput(QueryTagRuleField.Login, "svc*", chosen));

        WithWindow(async window =>
        {
            Assert.Equal("Alpha", (window.RuleTagBox.SelectedItem as QueryTagRow)?.Name);
            window.RuleGrid.SelectedIndex = 0;

            Click(window, "Enable/_disable");
            Assert.True(await PumpUntilAsync(() => window.WorkArea.IsEnabled && window.ChangedAny), "the first write did not finish");
            Assert.Equal(chosen, (window.RuleTagBox.SelectedItem as QueryTagRow)?.Id);

            await Task.Run(() => _data.DeleteQueryTagAsync(chosen));
            await window.ReloadAsync();
            Assert.Null(window.RuleTagBox.SelectedItem);
            await window.ReloadAsync();
            Assert.Null(window.RuleTagBox.SelectedItem);
        });
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARefusedTagName_StaysInTheOpenPrompt(bool serverTags)
    {
        await _data.CreateQueryTagAsync("Reports", null);
        await _data.CreateServerTagAsync("Reports", null);
        await _data.AddQueryTagRuleAsync(new QueryTagRuleInput(QueryTagRuleField.TextTag, null, null));

        if (!serverTags)
        {
            WithWindow(window => RefuseThenSaveAsync(window, "Reports", "Fresh"));
            Assert.Contains(await _data.GetQueryTagsAsync(), t => t.Name == "Fresh");
            return;
        }

        StaTestThread.Run(() => DialogWalkTestHost.WithTheme(async () =>
        {
            var window = new ManageTagsWindow(_data, []);
            StaTestThread.ShowOffScreen(window);
            try
            {
                await RefuseThenSaveAsync(window, "Reports", "Fresh");
            }
            finally
            {
                window.Close();
            }
        }));
    }

    /// <summary>Opens the window's New Tag prompt, tries a blank and a taken name, then saves a free one.</summary>
    private static async Task RefuseThenSaveAsync(Window window, string taken, string free)
    {
        _ = window.Dispatcher.BeginInvoke(() => Click(window, "_New Tag"));
        TagNameDialog? prompt = null;
        Assert.True(await PumpUntilAsync(() => (prompt = window.OwnedWindows.OfType<TagNameDialog>().FirstOrDefault()) is { IsLoaded: true }), "the prompt did not open");
        try
        {
            Click(prompt!, "_OK");
            Assert.Equal("A name is required.", prompt!.StatusText.Text);

            prompt.NameBox.Text = taken;
            Click(prompt, "_OK");
            Assert.True(await PumpUntilAsync(() => prompt.StatusText.Text.Contains("already", StringComparison.OrdinalIgnoreCase)), "the refusal did not show: " + prompt.StatusText.Text);
            Assert.True(prompt.IsVisible);
            Assert.Equal(taken, prompt.NameBox.Text);

            prompt.NameBox.Text = free;
            Click(prompt, "_OK");
            Assert.True(await PumpUntilAsync(() => !prompt.IsVisible), "the saved name did not close the prompt: " + prompt.StatusText.Text);
        }
        finally
        {
            prompt!.Close();
        }
    }

    /// <summary>#13606: tag A is picked and then tag B, and the read for A ends last or the read for B fails.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AssignmentsOfTheTagPickedBefore_AreNotShownUnderTheNewOne(bool newerFails)
    {
        var tag = await _data.CreateQueryTagAsync("Reports", null);
        await _data.AddQueryTagRuleAsync(new QueryTagRuleInput(QueryTagRuleField.Login, "all*", tag));

        WithWindow(async window =>
        {
            var reads = new System.Collections.Generic.List<TaskCompletionSource<System.Collections.Generic.List<QueryTagAssignmentRow>>>();
            window.ReadAssignments = _ =>
            {
                reads.Add(new());
                return reads[^1].Task;
            };
            var ofTheFirst = new QueryTagAssignmentRow(1, 1, "hash", null, "0x01", null, null, null, null, DateTime.UnixEpoch, "test");
            void Pick(int id) => Private(window, "TagTree_SelectedItemChanged", window,
                new RoutedPropertyChangedEventArgs<object>(null!, new QueryTagNodeView(new QueryTagTreeItem(new QueryTagRow(id, $"Tag {id}", null, 0, null, DateTime.UnixEpoch), 0, []))));

            Pick(1);
            Pick(2);
            if (newerFails)
            {
                reads[0].SetResult([ofTheFirst]);
                reads[1].SetException(new InvalidOperationException("the newer read"));
                Assert.True(await PumpUntilAsync(() => window.StatusText.Text.Contains("the newer read", StringComparison.Ordinal)), "the failure was not said");
            }
            else
            {
                reads[1].SetResult([]);
                reads[0].SetResult([ofTheFirst]);
                await Task.Delay(1, TestContext.Current.CancellationToken);
            }

            Assert.Empty(window.AssignGrid.Items);
        });
    }

    /// <summary>#13606: the tag window shows the state after the last change, and reads again when a server is ticked beside a reload.</summary>
    [Fact]
    public async Task AnOlderServerTagReload_DoesNotReplaceTheNewerOne()
    {
        var id = await _data.CreateServerTagAsync("One", null);
        StaTestThread.Run(() => DialogWalkTestHost.WithTheme(async () =>
        {
            var one = new ServerTag(id, "One", null, 0, null);
            var reads = new System.Collections.Generic.List<TaskCompletionSource<(System.Collections.Generic.List<ServerTag> Tags, System.Collections.Generic.List<ServerTagAssignment> Assignments)>>();
            var window = new ManageTagsWindow(_data, [])
            {
                ReadTags = () =>
                {
                    reads.Add(new());
                    return reads[^1].Task;
                },
            };
            try
            {
                var older = (Task)Private(window, "ReloadTagsAsync")!;
                var newer = (Task)Private(window, "ReloadTagsAsync")!;
                reads[1].SetResult(([one, new ServerTag(id + 1, "Two", null, 1, null)], []));
                await newer;
                reads[0].SetResult(([one], []));
                await older;
                Assert.Equal(["One", "Two"], window.TagTree.ItemsSource.Cast<TagNode>().Select(n => n.Tag.Name));

                typeof(ManageTagsWindow).GetField("_selectedNode", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                    .SetValue(window, window.TagTree.ItemsSource.Cast<TagNode>().First());
                _ = Private(window, "ReloadTagsAsync");
                var tick = (Task)Private(window, "ApplyAssignmentAsync", 41, true)!;
                Assert.True(await PumpUntilAsync(() => reads.Count == 4), "the tick did not read the tags again");
                reads[3].SetResult(([one], [new ServerTagAssignment(41, id)]));
                await tick;
            }
            finally
            {
                window.Close();
            }
        }));
    }

    /// <summary>#13879: ticking a server keeps the keyboard on that server's box when the save rebuilds the list.</summary>
    [Fact]
    public async Task ATickedServer_KeepsTheKeyboard_AfterTheListIsRebuilt()
    {
        var id = await _data.CreateServerTagAsync("One", null);
        StaTestThread.Run(() => DialogWalkTestHost.WithTheme(async () =>
        {
            var window = new ManageTagsWindow(_data,
            [
                new() { ServerName = "sales", DisplayName = "Sales" },
                new() { ServerName = "web", DisplayName = "Web" },
            ]);
            StaTestThread.ShowOffScreen(window);
            try
            {
                CheckBox? Box() => Visuals(window.ServerCheckList).OfType<CheckBox>().SingleOrDefault(b => b.DataContext is ServerCheckItem { DisplayName: "Web" });
                Assert.True(await PumpUntilAsync(() => window.TagTree.ItemContainerGenerator.ContainerFromIndex(0) is TreeViewItem), "the tags did not load");
                ((TreeViewItem)window.TagTree.ItemContainerGenerator.ContainerFromIndex(0)).IsSelected = true;
                Assert.True(await PumpUntilAsync(() => Box() is not null), "the servers did not show");

                /* A reload whose answer never arrives makes the save read the tags again. */
                var read = window.ReadTags;
                window.ReadTags = () => new TaskCompletionSource<(System.Collections.Generic.List<ServerTag>, System.Collections.Generic.List<ServerTagAssignment>)>().Task;
                _ = Private(window, "ReloadTagsAsync");
                window.ReadTags = read;

                var before = Box()!;
                before.Focus();
                before.IsChecked = true;
                before.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
                Assert.True(await PumpUntilAsync(() => window.TagWorkArea.IsEnabled && Box() is { } b && b != before), "the list was not rebuilt");

                Assert.True(Box()!.IsChecked);
                Assert.Same(Box(), System.Windows.Input.FocusManager.GetFocusedElement(window));
            }
            finally
            {
                window.Close();
            }
        }));

        Assert.Equal(id, Assert.Single(await _data.GetServerTagAssignmentsAsync()).TagId);
    }

    private static System.Collections.Generic.IEnumerable<DependencyObject> Visuals(DependencyObject root) =>
        Enumerable.Range(0, System.Windows.Media.VisualTreeHelper.GetChildrenCount(root)).Select(i => System.Windows.Media.VisualTreeHelper.GetChild(root, i))
            .SelectMany(c => Visuals(c).Prepend(c));

    private static object? Private(object window, string method, params object[] args) =>
        window.GetType().GetMethod(method, System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.Invoke(window, args);

    private void WithWindow(Func<ManageQueryTagsWindow, Task> body) =>
        StaTestThread.Run(() => DialogWalkTestHost.WithTheme(async () =>
        {
            var window = new ManageQueryTagsWindow(_data, []);
            StaTestThread.ShowOffScreen(window);
            try
            {
                Assert.True(await PumpUntilAsync(() => window.RuleGrid.Items.Count > 0), "the rules did not load");
                await body(window);
            }
            finally
            {
                window.Close();
            }
        }));

    private static System.Collections.Generic.IEnumerable<DataGridCell> Cells(DependencyObject root) =>
        Enumerable.Range(0, System.Windows.Media.VisualTreeHelper.GetChildrenCount(root)).Select(i => System.Windows.Media.VisualTreeHelper.GetChild(root, i))
            .SelectMany(c => c is DataGridCell cell ? [cell] : Cells(c));

    private static void Click(Window window, string content)
    {
        var button = LogicalButtons(window).Single(b => b.Content as string == content);
        button.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
    }

    private static System.Collections.Generic.IEnumerable<Button> LogicalButtons(DependencyObject root) =>
        LogicalTreeHelper.GetChildren(root).OfType<DependencyObject>()
            .SelectMany(c => c is Button b ? [b] : LogicalButtons(c));

    private static async Task<bool> PumpUntilAsync(Func<bool> condition)
    {
        for (var i = 0; i < 500 && !condition(); i++)
        {
            await Task.Delay(20, TestContext.Current.CancellationToken);
        }

        return condition();
    }
}
