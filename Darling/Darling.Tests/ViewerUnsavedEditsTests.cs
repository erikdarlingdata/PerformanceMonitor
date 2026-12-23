/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.ObjectModel;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each live fact mints its own scratch database through ScratchPostgres and never touches another one. */

/// <summary>#12970: typed edits are not dropped in silence, and a save does not replace what somebody else changed.</summary>
[Collection("application-theme")]
public sealed class ViewerUnsavedEditsTests
{
    private static void Click(Button button) => button.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));

    private static async Task UntilAsync(Func<bool> done)
    {
        for (var i = 0; i < 1500 && !done(); i++)
        {
            await Task.Delay(20);
        }

        Assert.True(done(), "the window did not get there");
    }

    private static DatabaseStateOverridesWindow.EditRow StateRow(DatabaseStateOverridesWindow window, string name) =>
        window.StatesGrid.Items.OfType<DatabaseStateOverridesWindow.EditRow>().Single(r => r.DatabaseName == name);

    private static async Task ExecAsync(ScratchPostgres scratch, string sql)
    {
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var command = source.CreateCommand(sql);
        await command.ExecuteNonQueryAsync();
    }

    private static Task SeedStatesAsync(ScratchPostgres scratch) => ExecAsync(scratch, """
        INSERT INTO collect.database_states (collection_id, collection_time, server_id, server_name, database_name, database_id, state_desc, is_in_standby)
        SELECT row_number() OVER (), (now() AT TIME ZONE 'UTC'), s, 'srv' || s, d, 5, 'ONLINE', false FROM unnest(ARRAY[1, 2]) s, unnest(ARRAY['alpha', 'beta']) d
        """);

    private static readonly DarlingServer[] TwoServers =
    [
        new(1, "srv1", "srv1", true, 16),
        new(2, "srv2", "srv2", true, 16),
    ];

    [Fact]
    public async Task DatabaseStates_LeavingUnsavedEdits_AsksFirst()
    {
        await using var scratch = await MigratedStoreAsync(TestContext.Current.CancellationToken);
        await SeedStatesAsync(scratch);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        StaTestThread.Run(async () =>
        {
            using var theme = new Theme();
            var asked = 0;
            var answer = MessageBoxResult.Cancel;
            var window = new DatabaseStateOverridesWindow(viewer, TwoServers);
            window.AskUnsaved = () => { asked++; return answer; };
            await UntilAsync(() => window.StatesGrid.Items.Count == 2);
            StateRow(window, "alpha").ExpectedState = "OFFLINE";

            window.ServerCombo.SelectedIndex = 1;
            Assert.Equal((1, 0), (asked, window.ServerCombo.SelectedIndex));
            Click(window.RefreshButton);
            Assert.Equal(2, asked);
            window.StatesGrid.SelectedItem = StateRow(window, "beta");
            Click(ClippedButton(window, "Reset Selected"));
            Assert.Equal(3, asked);
            window.Close();
            await UntilAsync(() => asked == 4);
            Assert.Equal("OFFLINE", StateRow(window, "alpha").ExpectedState);

            answer = MessageBoxResult.No;
            window.ServerCombo.SelectedIndex = 1;
            await UntilAsync(() => window.StatesGrid.Items.Count == 2);
            Assert.Equal((5, 1), (asked, window.ServerCombo.SelectedIndex));
            Assert.Equal("ONLINE", StateRow(window, "alpha").ExpectedState);
            window.Close();
        });
    }

    private static Button ClippedButton(DependencyObject root, string start) =>
        Logical(root).OfType<Button>().Single(b => b.Content is string s && s.StartsWith(start, StringComparison.Ordinal));

    private static System.Collections.Generic.IEnumerable<DependencyObject> Logical(DependencyObject root) =>
        LogicalTreeHelper.GetChildren(root).OfType<DependencyObject>().SelectMany(c => Logical(c).Prepend(c));

    [Fact]
    public async Task DatabaseStates_ASave_LeavesAStateThatChangedSinceTheRead_AndNamesIt()
    {
        await using var scratch = await MigratedStoreAsync(TestContext.Current.CancellationToken);
        await SeedStatesAsync(scratch);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        StaTestThread.Run(async () =>
        {
            using var theme = new Theme();
            var window = new DatabaseStateOverridesWindow(viewer, TwoServers) { AskUnsaved = () => MessageBoxResult.No };
            await UntilAsync(() => window.StatesGrid.Items.Count == 2);
            await viewer.SetDatabaseStateExpectedAsync(1, "alpha", "(ignore)");
            StateRow(window, "alpha").ExpectedState = "OFFLINE";
            StateRow(window, "beta").ExpectedState = "RESTORING";

            Assert.False(await window.SaveAsync());

            Assert.Contains("alpha", window.StatusText.Text, StringComparison.Ordinal);
            Assert.DoesNotContain("beta", window.StatusText.Text, StringComparison.Ordinal);
            var stored = (await viewer.GetDatabaseStateExpectationsAsync(1)).ToDictionary(r => r.DatabaseName, r => r.ExpectedState);
            Assert.Equal("(ignore)", stored["alpha"]);
            Assert.Equal("RESTORING", stored["beta"]);

            /* A removed expectation is a change too, and a database that had none can get one. */
            await ExecAsync(scratch, "DELETE FROM config.database_state_expected");
            Assert.False(await viewer.TrySetDatabaseStateExpectedAsync(1, "beta", "OFFLINE", "RESTORING"));
            Assert.True(await viewer.TrySetDatabaseStateExpectedAsync(1, "beta", "OFFLINE", ""));
            window.Close();
        });
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ExcludedDatabases_ASaveCountsTheTypedName_AndRefusesAListThatChanged(bool xeSessions)
    {
        await using var scratch = await MigratedStoreAsync(TestContext.Current.CancellationToken);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var row = new MonitoredServerRow { ServerId = 12970, Name = "edited", Host = "edited.example.test", Auth = "windows", EncryptMode = "Mandatory" };
        await viewer.UpsertMonitoredServerAsync(row);
        async Task<string> StoredAsync() => string.Join(",", xeSessions
            ? await viewer.GetMonitoredServerXeSessionDatabasesAsync(row.ServerId)
            : (await viewer.GetMonitoredServerAsync(row.ServerId))!.ExcludedDatabases);

        StaTestThread.Run(async () =>
        {
            using var theme = new Theme();
            async Task<ExcludedDatabasesDialog> OpenAsync()
            {
                var dialog = new ExcludedDatabasesDialog(viewer, row, "edited", xeSessions);
                StaTestThread.ShowOffScreen(dialog);
                await UntilAsync(() => dialog.DatabasesItemsControl.ItemsSource is not null);
                return dialog;
            }

            var stale = await OpenAsync();
            var first = await OpenAsync();
            first.ManualAddBox.Text = " typed ";
            Click(first.SaveButton);
            await UntilAsync(() => first.ExclusionsModified);
            Assert.Equal("typed", await StoredAsync());

            stale.ManualAddBox.Text = "late";
            Click(stale.SaveButton);
            await UntilAsync(() => stale.StatusText.Text.StartsWith("Another person or tool changed", StringComparison.Ordinal));
            Assert.Equal("typed", await StoredAsync());
            Assert.Contains(stale.DatabasesItemsControl.Items.OfType<ExcludedDatabaseItem>(), i => i.Name == "late" && i.IsExcluded);
            stale.Close();
            first.Close();
        });
    }

    [Fact]
    public async Task Profile_ARefusedSave_KeepsTheTypedText_AndLeavingItAsks()
    {
        await using var scratch = await MigratedStoreAsync(TestContext.Current.CancellationToken);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        StaTestThread.Run(async () =>
        {
            using var theme = new Theme();
            var asked = 0;
            var window = new InvestigationsWindow(viewer, false, "tester");
            window.AskUnsavedProfile = () => { asked++; return MessageBoxResult.Cancel; };
            window.SetScopes(Scopes(7));
            await viewer.SaveInvestigationProfileAsync(null, null, "theirs", "other", null);
            window.ProfileTextBox.Text = "mine";

            await window.SaveProfileCommandAsync();
            Assert.Equal(("mine", "theirs", Visibility.Visible),
                (window.ProfileTextBox.Text, window.ProfileTheirsBox.Text, window.ProfileTheirsPanel.Visibility));

            window.ProfileScopeBox.SelectedIndex = 1;
            Assert.Equal((1, 0, "mine"), (asked, window.ProfileScopeBox.SelectedIndex, window.ProfileTextBox.Text));

            window.SetScopes(Scopes(7));
            Assert.Equal("mine", window.ProfileTextBox.Text);

            await window.SaveProfileCommandAsync();
            Assert.Equal("mine", Assert.Single(await viewer.GetInvestigationProfilesAsync()).ProfileText);
            window.Close();
        });
    }

    private static ViewerRouteScopeInputs Scopes(params int[] servers) =>
        new(servers.Select(id => (id, "srv" + id)).ToList(), [], new System.Collections.Generic.Dictionary<int, System.Collections.Generic.IReadOnlyCollection<int>>(), true);

    private static void OnInvestigations(Func<InvestigationsWindow, Task> body) => StaTestThread.Run(async () =>
    {
        await using var viewer = new ViewerDataService("Host=127.0.0.1;Port=1;Username=nobody;Database=nothing;Timeout=3;Pooling=false");
        var window = new InvestigationsWindow(viewer, false, "tester");
        await body(window);
        window.Close();
    });

    [Fact]
    public void ARefresh_KeepsTheChosenScopes_AndAScopeThatIsGoneRefusesTheSave() => OnInvestigations(async window =>
    {
        window.SetScopes(Scopes(7, 8));
        window.NoteScopeBox.SelectedIndex = 2;
        window.ProfileScopeBox.SelectedIndex = 2;
        window.SetScopes(Scopes(8));
        Assert.Equal(8, ((InvestigationsWindow.ScopeChoice)window.NoteScopeBox.SelectedItem).ServerId);
        Assert.Equal(8, ((InvestigationsWindow.ScopeChoice)window.ProfileScopeBox.SelectedItem).ServerId);

        window.SetScopes(Scopes(7));
        window.NoteTextBox.Text = "only for one server";
        await window.WriteNoteCommandAsync();
        Assert.Equal("Choose the fleet or a server in Scope.", window.StatusText.Text);
        await window.SaveProfileCommandAsync();
        Assert.Equal("Choose the fleet, a server or a tag.", window.StatusText.Text);
    });

    [Fact]
    public void TypedFeedback_StaysWithItsReport_AndIsClearedAfterTheSave() => OnInvestigations(window =>
    {
        InvestigationsWindow.FeedbackReportItem Report() => new(new InvestigationFeedbackListRow(
            Guid.NewGuid(), "srv", "blocking", "Blocking", DateTime.UtcNow, DateTime.UtcNow, "agent-a", "real", "root", null,
            Array.Empty<InvestigationFeedbackRow>()));
        var reports = (ObservableCollection<InvestigationsWindow.FeedbackReportItem>)window.FeedbackReportsGrid.ItemsSource;
        reports.Add(Report());
        reports.Add(Report());
        (int, string) Boxes() => (window.FeedbackVerdictBox.SelectedIndex, window.FeedbackCommentBox.Text);

        window.FeedbackReportsGrid.SelectedItem = reports[0];
        window.FeedbackVerdictBox.SelectedIndex = 2;
        window.FeedbackCommentBox.Text = "wrong server";
        window.FeedbackReportsGrid.SelectedItem = reports[1];
        Assert.Equal((0, ""), Boxes());
        window.FeedbackReportsGrid.SelectedItem = reports[0];
        Assert.Equal((2, "wrong server"), Boxes());

        window.ClearFeedbackInput(reports[0].Row.RequestId);
        Assert.Equal((0, ""), Boxes());
        return Task.CompletedTask;
    });

    /// <summary>The app's Dark theme, merged as App.xaml supplies it and taken out again.</summary>
    private sealed class Theme : IDisposable
    {
        private readonly ResourceDictionary _theme = new()
        {
            Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml"),
        };

        public Theme() => Application.Current!.Resources.MergedDictionaries.Add(_theme);

        public void Dispose() => Application.Current!.Resources.MergedDictionaries.Remove(_theme);
    }

    private static async Task<ScratchPostgres> MigratedStoreAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live dialog save tests.");
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var owner = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        await using var connection = new NpgsqlConnection(owner);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, null, ct);
        return scratch;
    }
}
