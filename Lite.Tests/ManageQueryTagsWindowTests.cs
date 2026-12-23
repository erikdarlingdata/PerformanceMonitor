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

            window.PriorityBox.Text = "50";
            Click(window, "_Save edit");
            Assert.True(await PumpUntilAsync(() => window.WorkArea.IsEnabled && window.ChangedAny), "the save did not finish");
        });

        var saved = (await _data.GetQueryTagRulesAsync()).Single(r => r.Pattern == "gone*");
        Assert.Equal((50, (int?)99), (saved.Priority, saved.ServerId));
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
