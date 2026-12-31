/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using System.Windows.Threading;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #13503: a handler whose window closes while it waits stops there. Each test holds the read, closes the window and lets the read finish:
/// an exception the handler raises after that reaches the dispatcher, which hands it to the test.
/// </summary>
[Collection("application-theme")]
public sealed class ViewerWindowClosedMidReadTests
{
    private const string UnreachableStore = "Host=127.0.0.1;Port=1;Username=u;Database=d";

    private sealed class NoSecrets : IViewerServerSecretStore
    {
        public void Save(string id, string username, string password) { }
        public (string Username, string Password)? Find(string id) => null;
        public void Delete(string id) { }
    }

    private static void WithTheme(Func<string, Task> body) => StaTestThread.Run(async () =>
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        /* Settings applies its theme by a name only the running app serves, so the provider names the Viewer's own files. */
        static Uri ThemeUri(string name) => new($"pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/{name}Theme.xaml");
        var (previousTheme, previousProvider) = (ThemeManager.CurrentTheme, ThemeManager.ThemeUriProvider);
        var previousDictionaries = app.Resources.MergedDictionaries.ToList();
        ThemeManager.ThemeUriProvider = ThemeUri;
        app.Resources.MergedDictionaries.Add(new ResourceDictionary { Source = ThemeUri("Dark") });
        var dir = Directory.CreateTempSubdirectory("ClosedMidRead_").FullName;
        try
        {
            await body(dir);
        }
        finally
        {
            ThemeManager.Apply(previousTheme);
            ThemeManager.ThemeUriProvider = previousProvider;
            app.Resources.MergedDictionaries.Clear();
            previousDictionaries.ForEach(app.Resources.MergedDictionaries.Add);
            Directory.Delete(dir, recursive: true);
        }
    });

    private static void Raise(Window window, string handler) =>
        window.GetType().GetMethod(handler, BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(window, [window, new RoutedEventArgs()]);

    private static async Task Idle() => await Dispatcher.Yield(DispatcherPriority.ApplicationIdle);

    [Fact]
    public void AddGrant_WhosePeopleWindowClosed_OpensNothing() => WithTheme(async _ =>
    {
        await using var data = new ViewerDataService(UnreachableStore);
        var read = new TaskCompletionSource<ViewerRouteScopeInputs?>();
        var window = new PeopleWindow(data, readOnly: false, "alice") { ReadScopeInputs = () => read.Task };
        StaTestThread.ShowOffScreen(window);
        var at = new DateTime(2026, 11, 1, 12, 0, 0, DateTimeKind.Utc);
        window.PeopleGrid.ItemsSource = PersonViewRow.From([new PersonRow(1, "Ann", true, at, "person:alice", at, "person:alice", [], [])]);
        window.PeopleGrid.SelectedIndex = 0;

        Raise(window, "AddGrant_Click");
        window.Close();
        read.SetResult(null);
        await Idle();
    });

    [Fact]
    public void SettingsSave_IsOffWhileItRuns_AndEndsQuietlyWhenTheWindowClosed() => WithTheme(async dir =>
    {
        await using var data = new ViewerDataService(UnreachableStore);
        var write = new TaskCompletionSource<bool>();
        var writes = 0;
        var window = new SettingsWindow(new ViewerPreferences(), new ViewerAppSettingsStore(Path.Combine(dir, "settings.json")), data)
        {
            StoreWriteOverride = () => { writes++; return write.Task; },
        };
        StaTestThread.ShowOffScreen(window);
        typeof(SettingsWindow).GetField("_storeLoaded", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(window, true);

        Raise(window, "SaveButton_Click");
        Assert.Equal(1, writes);
        Assert.False(((Button)window.FindName("SaveButton")).IsEnabled);

        window.Close();
        write.SetResult(true);
        await Idle();
    });

    [Fact]
    public void ViewPlan_WhoseHistoryWindowClosed_OpensNothing() => WithTheme(async _ =>
    {
        await using var data = new ViewerDataService(UnreachableStore);
        var read = new TaskCompletionSource<string?>();
        var start = new DateTime(2026, 11, 1, 12, 0, 0, DateTimeKind.Utc);
        var window = new QueryStoreHistoryWindow(data, 1, "S", "Db", 11, 22, "SELECT 1", start, start.AddHours(1)) { ReadPlanText = _ => read.Task };
        StaTestThread.ShowOffScreen(window);

        Raise(window, "ViewPlan_Click");
        window.Close();
        read.SetResult(null);
        await Idle();

        /* No plan stored is a message window of its own: a closed window shows none. */
        Assert.DoesNotContain(Application.Current.Windows.Cast<Window>(), w => w.Title == "No Plan Available");
    });

    [Fact]
    public void AGraph_WhoseOwnerClosed_IsNotShown() => WithTheme(_ =>
    {
        var owner = new Window();
        StaTestThread.ShowOffScreen(owner);
        owner.Close();
        Assert.Null(GraphViewerWindow.ShowGraph(owner, new TextBlock(), "Plan"));
        return Task.CompletedTask;
    });

    /// <summary>#13614: a control whose tab was closed has no window, so the graph it asked for does not open on its own.</summary>
    [Fact]
    public void AGraph_WhoseTabWasClosed_IsNotShown() => WithTheme(_ =>
    {
        var graph = GraphViewerWindow.ShowGraph(Window.GetWindow(new UserControl()), new TextBlock(), "Plan");
        graph?.Close();
        Assert.Null(graph);
        return Task.CompletedTask;
    });

    [Fact]
    public void NoWindow_CountsAsGone() => Assert.True(((Window?)null).IsGone());

    /// <summary>#13516: Cancel while the password key is read. Nothing is added, and the count the caller reads is the truth.</summary>
    [Fact]
    public void BulkAdd_CancelledWhileTheKeyIsRead_AddsNothing() => WithTheme(async dir =>
    {
        await using var data = new ViewerDataService(UnreachableStore);
        var secrets = new NoSecrets();
        var servers = new ViewerServerStore(Path.Combine(dir, "servers.json"), secrets);
        var dialog = new AddMultipleServersDialog(data, servers, new ViewerProfileStore(servers, Path.Combine(dir, "profiles.json"), secrets));
        var key = new TaskCompletionSource<(ViewerPasswordSealer?, string?, string?)>();
        var added = new List<string>();
        var closed = false;
        dialog.ResolveSealer = _ => key.Task;
        dialog.ReadServers = () => Task.FromResult(new List<MonitoredServerRow>());
        dialog.AddServer = row =>
        {
            added.Add(row.Host);
            return Task.FromResult(new MonitoredServerAddResult(MonitoredServerAddOutcome.Added, null));
        };
        dialog.Closed += (_, _) => closed = true;
        StaTestThread.ShowOffScreen(dialog);
        dialog.PasteBox.Text = "one\ntwo";

        dialog.AddButton.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
        dialog.Close();
        key.SetResult((null, null, null));
        await Idle();

        Assert.Empty(added);
        Assert.Equal(0, dialog.AddedCount);
        Assert.True(closed);
    });

    /// <summary>A write that was sent keeps Edit Server open until its answer, so a refusal is read.</summary>
    [Fact]
    public void AddServer_ClosedDuringItsWrite_StaysToShowTheRefusal() => WithTheme(async dir =>
    {
        await using var data = new ViewerDataService(UnreachableStore);
        var secrets = new NoSecrets();
        var servers = new ViewerServerStore(Path.Combine(dir, "servers.json"), secrets);
        var row = new MonitoredServerRow { ServerId = 7, Name = "Before", Host = "sql01", Auth = "integrated", EncryptMode = "Mandatory" };
        var write = new TaskCompletionSource<string?>();
        var dialog = new AddServerDialog(data, servers, new ViewerProfileStore(servers, Path.Combine(dir, "profiles.json"), secrets), row, isFavorite: false)
        {
            ReadOccupant = _ => Task.FromResult<MonitoredServerRow?>(null),
            WriteServer = _ => write.Task,
        };
        StaTestThread.ShowOffScreen(dialog);

        Raise(dialog, "SaveButton_Click");
        await StaysOpenUntil(dialog, () => write.SetResult("refused"));
        Assert.Equal(("refused", true), (dialog.StatusText.Text, dialog.SaveButton.IsEnabled));
    });

    /// <summary>A close refused during the write leaves nothing behind: the good answer closes the dialog with true.</summary>
    [Fact]
    public void ExcludedDatabases_AfterARefusedCancel_ClosesOnAGoodAnswer() => WithTheme(async _ =>
    {
        await using var data = new ViewerDataService(UnreachableStore);
        var write = new TaskCompletionSource();
        var dialog = new ExcludedDatabasesDialog(data, new MonitoredServerRow { ServerId = 7, Name = "S", Host = "sql01" }, "S") { WriteList = (_, _) => write.Task };
        var openAfterCancel = false;
        DependencyPropertyDescriptor.FromProperty(ItemsControl.ItemsSourceProperty, typeof(ItemsControl))
            .AddValueChanged(dialog.DatabasesItemsControl, (_, _) => dialog.Dispatcher.InvokeAsync(() =>
            {
                Raise(dialog, "Save_Click");
                Raise(dialog, "Cancel_Click");
                openAfterCancel = dialog.IsVisible;
                write.SetResult();
            }, DispatcherPriority.ApplicationIdle));
        StaTestThread.PlaceOffScreen(dialog);

        var saved = dialog.ShowDialog();

        Assert.Equal((true, true, true), (openAfterCancel, saved == true, dialog.ExclusionsModified));
    });

    /// <summary>A signing key is shown once: closing while it is made leaves the window open, and Save off, until the key is on the screen.</summary>
    [Fact]
    public void ASigningKey_WhoseWindowIsClosedWhileItIsMade_IsStillShown() => WithTheme(async _ =>
    {
        await using var data = new ViewerDataService(UnreachableStore);
        var made = new TaskCompletionSource<string?>();
        /* A route without an id reads no key state from the store. */
        var dialog = new NotificationRouteEditDialog(null, new NotificationRouteRow { MetricMatch = "High CPU" }, data) { MakeSigningKey = _ => made.Task };
        StaTestThread.ShowOffScreen(dialog);

        Raise(dialog, "SigningKeyButton_Click");
        var saveWhileMade = dialog.SaveButton.IsEnabled;
        await StaysOpenUntil(dialog, () => made.SetResult("new-key"));
        Assert.Equal(("new-key", Visibility.Visible), (dialog.SigningKeyShownBox.Text, dialog.SigningKeyShownPanel.Visibility));
        Assert.Equal((false, true), (saveWhileMade, dialog.SaveButton.IsEnabled));
    });

    [Fact]
    public void ExcludedDatabases_ClosedDuringItsWrite_StaysToShowTheRefusal() => WithTheme(async _ =>
    {
        await using var data = new ViewerDataService(UnreachableStore);
        var write = new TaskCompletionSource();
        var dialog = new ExcludedDatabasesDialog(data, new MonitoredServerRow { ServerId = 7, Name = "S", Host = "sql01" }, "S") { WriteList = (_, _) => write.Task };
        /* An unreachable store loads an empty list, and Save is refused until that list is shown. */
        var loaded = new TaskCompletionSource();
        DependencyPropertyDescriptor.FromProperty(ItemsControl.ItemsSourceProperty, typeof(ItemsControl))
            .AddValueChanged(dialog.DatabasesItemsControl, (_, _) => loaded.TrySetResult());
        StaTestThread.ShowOffScreen(dialog);
        await loaded.Task;
        await Idle();

        Raise(dialog, "Save_Click");
        await StaysOpenUntil(dialog, () => write.SetException(new InvalidOperationException("refused")));
        Assert.Equal(("Failed to save: refused", true), (dialog.StatusText.Text, dialog.SaveButton.IsEnabled));
    });

    /// <summary>Closes the window while its write is held, then answers the write. The window closes only after that.</summary>
    private static async Task StaysOpenUntil(Window window, Action answer)
    {
        var closed = false;
        window.Closed += (_, _) => closed = true;
        window.Close();
        Assert.False(closed);

        answer();
        await Idle();
        Assert.False(closed);
        window.Close();
        Assert.True(closed);
    }

    /// <summary>#13516: a new display name leaves the stored encryption word alone, and the test connects with it too.</summary>
    [Theory]
    [InlineData("mandatory", 1)]
    [InlineData("STRICT", 2)]
    [InlineData("optional", 0)]
    [InlineData("SomethingElse", 1)]
    [InlineData("", 1)]
    public void ARenamedServer_KeepsItsStoredEncryption(string stored, int shown) => WithTheme(async dir =>
    {
        await using var data = new ViewerDataService(UnreachableStore);
        var secrets = new NoSecrets();
        var servers = new ViewerServerStore(Path.Combine(dir, "servers.json"), secrets);
        var row = new MonitoredServerRow { ServerId = 7, Name = "Before", Host = "sql01", Auth = "integrated", EncryptMode = stored, TrustServerCertificate = true };
        var dialog = new AddServerDialog(data, servers, new ViewerProfileStore(servers, Path.Combine(dir, "profiles.json"), secrets), row, isFavorite: false);
        try
        {
            dialog.DisplayNameBox.Text = "After";
            var saved = dialog.BuildRowFromForm(out var error, out _);

            Assert.Null(error);
            Assert.Equal(("After", stored, true), (saved!.Name, saved.EncryptMode, saved.TrustServerCertificate));
            Assert.Equal(shown, dialog.EncryptModeComboBox.SelectedIndex);

            dialog.EncryptModeComboBox.SelectedIndex = shown == 2 ? 1 : 2;
            Assert.Equal(shown == 2 ? "Mandatory" : "Strict", dialog.BuildRowFromForm(out _, out _)!.EncryptMode);
        }
        finally
        {
            dialog.Close();
        }
    });
}
