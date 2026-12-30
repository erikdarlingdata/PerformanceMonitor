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
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using Npgsql;
using PerformanceMonitor.Common.QueryTags;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints its own scratch database through ScratchPostgres and never touches another one. */

/// <summary>#12805: the Viewer's Manage Query Tags window and the name prompts, driven as the real windows over a real store.</summary>
[Collection("application-theme")]
public sealed class ManageQueryTagsWindowTests
{
    private const string ViewDefinition = "{\"panels\":[{\"read\":\"get_wait_stats\",\"viz\":\"table\",\"params\":{\"hours\":4}}]}";

    [Fact]
    public async Task ARuleForARemovedServer_ShowsItAsRemoved_AndIsSavedForThatServer()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var source = NpgsqlDataSource.Create(ViewerConnection(scratch));
        await using var viewer = new ViewerDataService(ViewerConnection(scratch));
        var (rules, tag) = await SeedAsync(source, viewer, ct);
        await rules.InsertRuleAsync(QueryTagRuleField.Login, "gone*", 1, true, tag, 99, "test", ct);
        await rules.InsertRuleAsync(QueryTagRuleField.Login, "all*", 2, true, tag, null, "test", ct);
        await using var holder = await source.OpenConnectionAsync(ct);

        RunWindow(() => new ManageQueryTagsWindow(viewer, []), async window =>
        {
            await UntilAsync(() => window.RuleGrid.Items.Count == 2, "the rules to load");
            Select(window, "gone*");
            Assert.Equal("server 99 (removed)", (window.RuleServerBox.SelectedItem as QueryTagServerChoice)?.Name);
            Select(window, "all*");
            Assert.Equal(new[] { "All servers" }, window.RuleServerBox.Items.Cast<QueryTagServerChoice>().Select(c => c.Name));

            Select(window, "gone*");
            Click(window, "_Add rule");
            Assert.StartsWith("That server was removed.", window.StatusText.Text);
            Assert.Equal((2, false), (window.RuleGrid.Items.Count, window.ChangedAny));

            window.PriorityBox.Text = "50";
            DependencyObject tab = window.RuleGrid;
            while (tab is not TabItem) tab = LogicalTreeHelper.GetParent(tab);
            ((TabItem)tab).IsSelected = true;
            var save = Buttons(window).Single(b => b.Content as string == "_Save edit");
            await UntilAsync(() => save.IsVisible && Cells(window.RuleGrid).Any(), "the rules tab to show");
            foreach (var (inList, end) in new (bool, UIElement)[] { (false, save), (true, window.RuleGrid) })
            {
                /* The keyboard goes back to the button, and to the list when the reload replaced the row it was in. An off-screen window does
                   not lose the focus by itself. */
                await UntilAsync(() => Cells(window.RuleGrid).Any(), "the rows to show");
                Assert.True((inList ? Cells(window.RuleGrid).First() : (UIElement)save).Focus());
                /* The held table keeps the save open: on a slow machine every answer can be there at once, and the save ends inside the click. */
                await using (var held = await holder.BeginTransactionAsync(ct))
                {
                    await using (var table = new NpgsqlCommand("LOCK TABLE config.query_tag_rules IN ACCESS EXCLUSIVE MODE", holder, held))
                    {
                        await table.ExecuteNonQueryAsync(ct);
                    }

                    Press(save);
                    Assert.False(window.WorkArea.IsEnabled, "the save did not start: " + window.StatusText.Text);
                    /* Focus() raises no event on a control that still has the keyboard, so the window's focused element would stay null (#14193). */
                    System.Windows.Input.Keyboard.ClearFocus();
                    System.Windows.Input.FocusManager.SetFocusedElement(window, null);
                    await held.RollbackAsync(ct);
                }

                await UntilAsync(() => window.WorkArea.IsEnabled && window.ChangedAny, "the save to finish");
                Assert.Same(end, System.Windows.Input.FocusManager.GetFocusedElement(window));
            }
        });

        var saved = (await rules.ListRulesAsync(ct)).Single(r => r.Pattern == "gone*");
        Assert.Equal((50, (int?)99), (saved.Priority, saved.ServerId));
    }

    [Fact]
    public async Task AReload_KeepsTheChosenTagAndTheTypedValues_AndTheSaveSendsOnlyThose()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var source = NpgsqlDataSource.Create(ViewerConnection(scratch));
        await using var viewer = new ViewerDataService(ViewerConnection(scratch));
        var (rules, tag) = await SeedAsync(source, viewer, ct);
        Assert.True((await viewer.CreateQueryTagsModel().CreateTagAsync("Beta", null)).Ok);
        var beta = (await viewer.CreateQueryTagsModel().ReadSnapshotAsync()).Tags.Single(t => t.Name == "Beta").Id;
        var rule = await rules.InsertRuleAsync(QueryTagRuleField.Login, "svc*", 100, true, tag, null, "test", ct);

        RunWindow(() => new ManageQueryTagsWindow(viewer, []), async window =>
        {
            var refusals = new List<string>();
            window.ShowRefusal = (text, _) => refusals.Add(text);
            await UntilAsync(() => window.RuleGrid.Items.Count == 1, "the rule to load");
            Select(window, "svc*");
            window.PatternBox.Text = "typed*";
            window.RuleTagBox.SelectedItem = window.RuleTagBox.Items.Cast<QueryTagRow>().Single(t => t.Id == beta);

            /* Someone else renames the chosen tag and changes the rule's priority and enabled state meanwhile. */
            await ExecAsync(source, $"UPDATE config.query_tags SET name = 'Gamma' WHERE id = {beta}", ct);
            await ExecAsync(source, $"UPDATE config.query_tag_rules SET priority = 7, enabled = false WHERE id = {rule.Id}", ct);
            await window.ReloadAsync();
            Assert.Equal(("typed*", (int?)beta, "7", (bool?)false),
                (window.PatternBox.Text, (window.RuleTagBox.SelectedItem as QueryTagRow)?.Id, window.PriorityBox.Text, window.EnabledBox.IsChecked));

            window.PatternBox.Text = " ";
            Click(window, "_Save edit");
            await UntilAsync(() => refusals.Count == 1 && window.WorkArea.IsEnabled, "the refusal");
            Assert.StartsWith("The pattern is empty", refusals[0], StringComparison.Ordinal);
            Assert.Equal((" ", (int?)beta), (window.PatternBox.Text, (window.RuleTagBox.SelectedItem as QueryTagRow)?.Id));

            window.PatternBox.Text = "typed*";
            Click(window, "_Save edit");
            await UntilAsync(() => window.WorkArea.IsEnabled && window.ChangedAny, "the save to finish");

            var saved = Assert.Single(await rules.ListRulesAsync(ct));
            Assert.Equal(("typed*", (int?)beta, 7, false), (saved.Pattern, saved.TagId, saved.Priority, saved.Enabled));

            await ExecAsync(source, $"DELETE FROM config.query_tags WHERE id = {beta}", ct);
            await window.ReloadAsync();
            Assert.Null(window.RuleTagBox.SelectedItem);
            Click(window, "_Save edit");
            Assert.Equal("Select a rule to save.", window.StatusText.Text);
        });
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARefusedName_StaysInTheOpenPrompt(bool customView)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var source = NpgsqlDataSource.Create(ViewerConnection(scratch));
        await using var viewer = new ViewerDataService(ViewerConnection(scratch));

        if (!customView)
        {
            await SeedAsync(source, viewer, ct);
            RunWindow(() => new ManageQueryTagsWindow(viewer, []), async window =>
            {
                await UntilAsync(() => window.TagTree.Items.Count == 1, "the tags to load");
                await RefuseThenSaveAsync(window, () => Click(window, "_New Tag"), "Alpha", "Fresh");
            });
            Assert.Contains((await viewer.CreateQueryTagsModel().ReadSnapshotAsync()).Tags, t => t.Name == "Fresh");
            return;
        }

        var view = Assert.IsType<CustomViewResult.Ok>(await viewer.CreateCustomViewAsync("Mine", null, ViewDefinition, null, ct)).View!;
        Assert.IsType<CustomViewResult.Ok>(await viewer.CreateCustomViewAsync("Taken", null, ViewDefinition, null, ct));
        RunWindow(() => new CustomViewsWindow(viewer), async window =>
        {
            await UntilAsync(() => window.ViewsGrid.Items.Count == 2, "the views to load");
            window.ViewsGrid.SelectedItem = window.ViewsGrid.Items.OfType<CustomViewRow>().Single(r => r.Id == view.Id);
            await UntilAsync(() => window.RenameButton.IsEnabled, "the view to open");
            await RefuseThenSaveAsync(window, () => Click(window, "_Rename..."), "Taken", "Fresh");
        });
        var renamed = Assert.IsType<CustomViewResult.Ok>(await new CustomViewStore(source, 30).GetAsync(view.Id, cancellationToken: ct)).View!;
        Assert.Equal("Fresh", renamed.Name);
    }

    /// <summary>Opens a name prompt, tries a blank and a taken name, then saves a free one.</summary>
    private static async Task RefuseThenSaveAsync(Window window, Action open, string taken, string free)
    {
        _ = window.Dispatcher.BeginInvoke(open);
        TagNameDialog? prompt = null;
        await UntilAsync(() => (prompt = window.OwnedWindows.OfType<TagNameDialog>().FirstOrDefault()) is { IsLoaded: true }, "the prompt to open");
        try
        {
            prompt!.NameBox.Text = " ";
            Press(prompt.SaveButton);
            Assert.Equal("A name is required.", prompt.StatusText.Text);

            prompt.NameBox.Text = taken;
            Press(prompt.SaveButton);
            await UntilAsync(() => !prompt.IsVisible || prompt.StatusText.Text.Contains("already", StringComparison.OrdinalIgnoreCase), "the refusal");
            Assert.True(prompt.IsVisible, "the refused name closed the prompt");
            Assert.Equal(taken, prompt.NameBox.Text);

            await UntilAsync(() => prompt.SaveButton.IsEnabled, "the prompt to take another name");
            prompt.NameBox.Text = free;
            Press(prompt.SaveButton);
            await UntilAsync(() => !prompt.IsVisible, "the saved name to close the prompt");
        }
        finally
        {
            prompt!.Close();
        }
    }

    private static async Task<(QueryTagRuleStore Rules, int TagId)> SeedAsync(NpgsqlDataSource source, ViewerDataService viewer, CancellationToken ct)
    {
        var model = viewer.CreateQueryTagsModel();
        Assert.True((await model.CreateTagAsync("Alpha", null)).Ok);
        ct.ThrowIfCancellationRequested();
        return (new QueryTagRuleStore(source), (await model.ReadSnapshotAsync()).Tags.Single().Id);
    }

    /// <summary>#13646: the buttons and the server list are off while a save runs, so a second press cannot act on boxes that still show the
    /// state before it. They come back after the save, and after one that fails.</summary>
    [Fact]
    public async Task TheServerTagButtons_AreOffWhileASaveRuns_AndComeBack()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var holder = new NpgsqlConnection(ViewerConnection(scratch));
        await holder.OpenAsync(ct);
        await DarlingMcpTestData.RegisterServerAsync(holder, 31, "tagged", ct);
        await using var viewer = new ViewerDataService(ViewerConnection(scratch));
        await viewer.CreateServerTagAsync("Reports", null, ct);

        RunWindow(() => new ManageTagsWindow(viewer, [new DarlingServer(31, "tagged", "tagged", true, null)]), async window =>
        {
            await UntilAsync(() => window.TagTree.Items.Count == 1, "the tags to load");
            window.TagTree.UpdateLayout();
            ((TreeViewItem)window.TagTree.ItemContainerGenerator.ContainerFromIndex(0)).IsSelected = true;
            await UntilAsync(() => window.CheckAllButton.IsEnabled, "the tag to be selected");

            await using (var held = await holder.BeginTransactionAsync(ct))
            {
                await using (var table = new NpgsqlCommand("LOCK TABLE server_tag_map IN ACCESS EXCLUSIVE MODE", holder, held))
                {
                    await table.ExecuteNonQueryAsync(ct);
                }

                Press(window.CheckAllButton);
                Assert.Equal((false, false, false), (window.CheckAllButton.IsEnabled, window.UncheckAllButton.IsEnabled, window.ServerCheckList.IsEnabled));
                await held.RollbackAsync(ct);
            }

            await UntilAsync(() => window.UncheckAllButton.IsEnabled && window.ChangedAny, "the save to finish");
            Assert.True(Assert.Single(window.ServerCheckList.Items.Cast<ServerCheckItem>()).IsChecked);

            await Assert.ThrowsAsync<InvalidOperationException>(() => window.SaveAsync(() => Task.FromException(new InvalidOperationException("refused"))));
            Assert.True(window.CheckAllButton.IsEnabled);
        });
    }

    /// <summary>#13646: a Run Custom View window that closes while its server list loads runs no panel after it.</summary>
    [Fact]
    public async Task ARunWindowClosedWhileItsServerListLoads_StartsNothingMore()
    {
        await using var viewer = new ViewerDataService("Host=127.0.0.1;Port=1;Username=u;Database=d");
        var servers = new TaskCompletionSource<List<DarlingServer>>();
        var asked = false;
        var view = new CustomView(1, "Notes", "{\"kind\":\"notebook\",\"cells\":[{\"type\":\"markdown\",\"text\":\"note\"}]}", null, 1, default, default, null, null, false, null, true);

        RunWindow(() => new CustomViewRunWindow(viewer, view) { ReadServers = _ => { asked = true; return servers.Task; } }, async window =>
        {
            await UntilAsync(() => asked, "the server list to be asked for");
            window.Close();
            servers.SetResult([new DarlingServer(31, "late", "late", true, null)]);
            await window.Dispatcher.InvokeAsync(() => { }, System.Windows.Threading.DispatcherPriority.ContextIdle);

            Assert.Null(window.ServerBox.ItemsSource);
            Assert.Empty(window.Panels.Children);
        });
    }

    private static void RunWindow<T>(Func<T> create, Func<T, Task> body)
        where T : Window =>
        StaTestThread.Run(async () =>
        {
            var theme = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") };
            Application.Current!.Resources.MergedDictionaries.Add(theme);
            try
            {
                var window = create();
                StaTestThread.ShowOffScreen(window);
                try
                {
                    await body(window);
                }
                finally
                {
                    window.Close();
                }
            }
            finally
            {
                Application.Current!.Resources.MergedDictionaries.Remove(theme);
            }
        });

    private static IEnumerable<DataGridCell> Cells(DependencyObject root) =>
        Enumerable.Range(0, System.Windows.Media.VisualTreeHelper.GetChildrenCount(root)).Select(i => System.Windows.Media.VisualTreeHelper.GetChild(root, i))
            .SelectMany(c => c is DataGridCell cell ? [cell] : Cells(c));

    private static void Select(ManageQueryTagsWindow window, string pattern) =>
        window.RuleGrid.SelectedItem = window.RuleGrid.Items.Cast<QueryTagRuleView>().Single(v => v.Pattern == pattern);

    private static void Click(Window window, string content) => Press(Buttons(window).Single(b => b.Content as string == content));

    private static void Press(Button button) => button.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));

    private static IEnumerable<Button> Buttons(DependencyObject root) =>
        LogicalTreeHelper.GetChildren(root).OfType<DependencyObject>().SelectMany(c => c is Button b ? [b] : Buttons(c));

    private static async Task UntilAsync(Func<bool> condition, string what)
    {
        for (var i = 0; i < 500 && !condition(); i++)
        {
            await Task.Delay(20, TestContext.Current.CancellationToken);
        }

        Assert.True(condition(), "timed out waiting for " + what);
    }

    private static async Task ExecAsync(NpgsqlDataSource source, string sql, CancellationToken ct)
    {
        await using var command = source.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static string ViewerConnection(ScratchPostgres scratch) =>
        new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;

    private static async Task<ScratchPostgres> MigratedStoreAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live query tag window tests.");
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(ViewerConnection(scratch));
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, null, ct);
        return scratch;
    }
}
