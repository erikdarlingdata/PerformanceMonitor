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
using PerformanceMonitor.Alerting;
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

    /// <summary>#13515: with no expected state an integrity state deviates, and a transient one waits.</summary>
    [Fact]
    public void ADatabaseStateRow_WithNoExpectedState_DeviatesOnlyInAnIntegrityState()
    {
        Assert.True(new DatabaseStateOverridesWindow.EditRow { CurrentState = "SUSPECT", ExpectedState = DatabaseStateTokens.NotSetText }.IsDeviating);
        Assert.False(new DatabaseStateOverridesWindow.EditRow { CurrentState = "RESTORING", ExpectedState = DatabaseStateTokens.NotSetText }.IsDeviating);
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
            var notSet = StateRow(window, "alpha").ExpectedState;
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
            Assert.Equal(notSet, StateRow(window, "alpha").ExpectedState);
            window.Close();
        });
    }

    /// <summary>#13502: while a newly picked view is read, Move to folder cannot move the view that was picked before.</summary>
    [Fact]
    public async Task CustomViews_MoveWaitsForThePickedView()
    {
        const string definition = "{\"panels\":[{\"read\":\"get_wait_stats\",\"viz\":\"table\",\"params\":{\"hours\":4}}]}";
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        var store = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        await using var viewer = new ViewerDataService(store);
        Assert.IsType<CustomViewResult.Ok>(await viewer.CreateCustomViewAsync("One", null, definition, null, ct));
        Assert.IsType<CustomViewResult.Ok>(await viewer.CreateCustomViewAsync("Two", null, definition, null, ct));
        StaTestThread.Run(async () =>
        {
            using var theme = new Theme();
            var window = new CustomViewsWindow(viewer);
            var load = typeof(CustomViewsWindow).GetMethod("LoadAsync", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
            await (Task)load.Invoke(window, [null])!;
            await UntilAsync(() => window.MoveButton.IsEnabled);

            var release = new TaskCompletionSource();
            var read = window.ReadView;
            window.ReadView = async id =>
            {
                await release.Task;
                return await read(id);
            };
            window.ViewsGrid.SelectedItem = window.ViewsGrid.Items.OfType<CustomViewRow>().Single(r => r.Name == "Two");
            Assert.False(window.MoveButton.IsEnabled);

            release.SetResult();
            await UntilAsync(() => window.MoveButton.IsEnabled);
            Assert.StartsWith("Two", window.EditorHeader.Text, StringComparison.Ordinal);
            window.Close();
        });
    }

    /// <summary>#13502: while a picked view is read the old text cannot be changed or saved, and a save that ends then leaves the pick alone. A new view still saves.</summary>
    [Fact]
    public async Task CustomViews_ASaveLeavesTheNewerPickAlone_AndTheEditorWaitsForIt()
    {
        const string definition = "{\"panels\":[{\"read\":\"get_wait_stats\",\"viz\":\"table\",\"params\":{\"hours\":4}}]}";
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        var store = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        await using var viewer = new ViewerDataService(store);
        Assert.IsType<CustomViewResult.Ok>(await viewer.CreateCustomViewAsync("One", null, definition, null, ct));
        Assert.IsType<CustomViewResult.Ok>(await viewer.CreateCustomViewAsync("Two", null, definition, null, ct));
        StaTestThread.Run(async () =>
        {
            const System.Reflection.BindingFlags hidden = System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic;
            using var theme = new Theme();
            var window = new CustomViewsWindow(viewer);
            await (Task)typeof(CustomViewsWindow).GetMethod("LoadAsync", hidden)!.Invoke(window, [null])!;
            await UntilAsync(() => window.SaveButton.IsEnabled);
            CustomViewRow Listed(string name) => window.ViewsGrid.Items.OfType<CustomViewRow>().Single(r => r.Name == name);
            string? Picked() => (window.ViewsGrid.SelectedItem as CustomViewRow)?.Name;
            Assert.Equal("One", Picked());

            var release = new TaskCompletionSource();
            var read = window.ReadView;
            window.ReadView = async id =>
            {
                await release.Task;
                return await read(id);
            };
            var list = window.ViewsGrid.ItemsSource;
            Click(window.SaveButton);
            window.ViewsGrid.SelectedItem = Listed("Two");
            Assert.Equal((false, false, true), (window.SaveButton.IsEnabled, window.ValidateButton.IsEnabled, window.DefinitionBox.IsReadOnly));

            await UntilAsync(() => !ReferenceEquals(list, window.ViewsGrid.ItemsSource));
            Assert.Equal("Two", Picked());
            release.SetResult();
            await UntilAsync(() => window.SaveButton.IsEnabled);
            Assert.StartsWith("Two", window.EditorHeader.Text, StringComparison.Ordinal);

            typeof(CustomViewsWindow).GetMethod("StartNew", hidden)!.Invoke(window, ["Three", null, null, definition]);
            Assert.True(window.SaveButton.IsEnabled);
            Click(window.SaveButton);
            await UntilAsync(() => Picked() == "Three");
            window.Close();
        });
    }

    /// <summary>#13502: text typed while the save runs stays in the editor as an unsaved change, and a second save stores it.</summary>
    [Fact]
    public async Task CustomViews_TextTypedDuringASave_StaysUnsaved()
    {
        static string Definition(int hours) => "{\"panels\":[{\"read\":\"get_wait_stats\",\"viz\":\"table\",\"params\":{\"hours\":" + hours + "}}]}";
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        var store = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        await using var viewer = new ViewerDataService(store);
        Assert.IsType<CustomViewResult.Ok>(await viewer.CreateCustomViewAsync("One", null, Definition(4), null, ct));
        StaTestThread.Run(async () =>
        {
            const System.Reflection.BindingFlags hidden = System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic;
            using var theme = new Theme();
            var window = new CustomViewsWindow(viewer);
            await (Task)typeof(CustomViewsWindow).GetMethod("LoadAsync", hidden)!.Invoke(window, [null])!;
            await UntilAsync(() => window.SaveButton.IsEnabled);
            bool Dirty() => (bool)typeof(CustomViewsWindow).GetField("_dirty", hidden)!.GetValue(window)!;

            window.DefinitionBox.Text = Definition(5);
            Click(window.SaveButton);
            window.DefinitionBox.Text = Definition(6);
            await UntilAsync(() => window.EditorHeader.Text.Contains("version 2", StringComparison.Ordinal));
            Assert.Equal((Definition(6), true), (window.DefinitionBox.Text, Dirty()));

            Click(window.SaveButton);
            await UntilAsync(() => window.EditorHeader.Text.Contains("version 3", StringComparison.Ordinal));
            Assert.False(Dirty());
            Assert.Contains("6", window.DefinitionBox.Text, StringComparison.Ordinal);
            window.Close();
        });
    }

    private static Button ClippedButton(DependencyObject root, string start) =>
        Logical(root).OfType<Button>().Single(b => b.Content is string s && s.StartsWith(start, StringComparison.Ordinal));

    private static System.Collections.Generic.IEnumerable<DependencyObject> Logical(DependencyObject root) =>
        LogicalTreeHelper.GetChildren(root).OfType<DependencyObject>().SelectMany(c => Logical(c).Prepend(c));

    [Fact]
    public async Task DatabaseStates_ADatabaseWithNoExpectedState_ShowsNoState_AndCanGetItsCurrentOne()
    {
        await using var scratch = await MigratedStoreAsync(TestContext.Current.CancellationToken);
        await SeedStatesAsync(scratch);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        /* The read learns no baseline from RESTORING, and learns ONLINE for beta. */
        await ExecAsync(scratch, "UPDATE collect.database_states SET state_desc = 'RESTORING' WHERE database_name = 'alpha'");
        StaTestThread.Run(async () =>
        {
            using var theme = new Theme();
            var window = new DatabaseStateOverridesWindow(viewer, TwoServers) { AskUnsaved = () => MessageBoxResult.No };
            StaTestThread.ShowOffScreen(window);
            ComboBox? Box(string name) => window.StatesGrid.Items.Count == 2 ? window.ExpectedColumn.GetCellContent(StateRow(window, name)) as ComboBox : null;
            await UntilAsync(() => Box("alpha")?.SelectedItem is not null && Box("beta")?.SelectedItem is not null);

            var notSet = Assert.IsType<string>(Box("alpha")!.SelectedItem);
            Assert.NotEqual("RESTORING", notSet);
            Assert.Equal("ONLINE", Box("beta")!.SelectedItem);
            Assert.Contains(notSet, Box("alpha")!.Items.OfType<string>());
            Assert.DoesNotContain(notSet, Box("beta")!.Items.OfType<string>());

            /* Nothing was touched, so nothing is written. */
            Assert.True(await window.SaveAsync());
            Assert.True(string.IsNullOrEmpty((await viewer.GetDatabaseStateExpectationsAsync(1)).Single(r => r.DatabaseName == "alpha").ExpectedState));

            window.StatesGrid.CurrentCell = new DataGridCellInfo(StateRow(window, "alpha"), window.ExpectedColumn);
            Assert.True(window.StatesGrid.BeginEdit());
            Box("alpha")!.SelectedItem = "RESTORING";
            Assert.True(await window.SaveAsync());
            var stored = (await viewer.GetDatabaseStateExpectationsAsync(1)).Single(r => r.DatabaseName == "alpha");
            Assert.Equal(("RESTORING", true), (stored.ExpectedState, stored.IsUserOverride));
            window.Close();
        });
    }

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
            var mine = Assert.Single(await viewer.GetInvestigationProfilesAsync());
            Assert.Equal("mine", mine.ProfileText);

            /* The store holds the text this window saved under a version it has not read, as after a failed read: nobody's text is lost. */
            await viewer.SaveInvestigationProfileAsync(null, null, "mine", "tester", mine.ModifiedAtUtc);
            window.ProfileTextBox.Text = "mine too";
            await window.SaveProfileCommandAsync();
            Assert.Equal("mine too", Assert.Single(await viewer.GetInvestigationProfilesAsync()).ProfileText);
            Assert.Equal(("Profile saved.", Visibility.Collapsed), (window.StatusText.Text, window.ProfileTheirsPanel.Visibility));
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
    public void TypedFeedback_StaysWithItsReport() => OnInvestigations(window =>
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
        return Task.CompletedTask;
    });

    // #12974: a save replaces the person's own earlier answer, so the form opens on it.
    [Fact]
    public void Feedback_OpensOnYourOwnAnswer_FollowsTheStoredOne_AndKeepsAChange() => OnInvestigations(window =>
    {
        var id = Guid.NewGuid();
        InvestigationFeedbackRow Answer(string author, string verdict, string? corrected, string comment) =>
            new(id, verdict, corrected, "the plan", comment, author, DateTime.UtcNow);
        var reports = (ObservableCollection<InvestigationsWindow.FeedbackReportItem>)window.FeedbackReportsGrid.ItemsSource;
        void Refresh(params InvestigationFeedbackRow[] answers)
        {
            reports.Clear();
            reports.Add(new(new InvestigationFeedbackListRow(id, "srv", "blocking", "Blocking", DateTime.UtcNow, DateTime.UtcNow, "agent-a", "real", "root", null, answers)));
            window.FeedbackReportsGrid.SelectedItem = reports[0];
        }

        var other = Answer("someone", "right", null, "not mine");
        Refresh(other);
        Assert.Equal(new InvestigationsWindow.FeedbackInput(0, 0, "", ""), window.ReadFeedbackInput());

        Refresh(other, Answer("Tester", "wrong", "false_positive", "first"));
        Assert.Equal(new InvestigationsWindow.FeedbackInput(2, 2, "the plan", "first"), window.ReadFeedbackInput());

        Refresh(other, Answer("tester", "partly", null, "newer"));
        Assert.Equal(new InvestigationsWindow.FeedbackInput(1, 0, "the plan", "newer"), window.ReadFeedbackInput());

        window.FeedbackCommentBox.Text = "typed";
        Refresh(other, Answer("tester", "wrong", null, "newest"));
        Assert.Equal(new InvestigationsWindow.FeedbackInput(1, 0, "the plan", "typed"), window.ReadFeedbackInput());

        window.ClearFeedbackInput(id, window.ReadFeedbackInput());
        Refresh(other, Answer("tester", "partly", null, "as stored"));
        Assert.Equal(new InvestigationsWindow.FeedbackInput(1, 0, "the plan", "as stored"), window.ReadFeedbackInput());
        return Task.CompletedTask;
    });

    // #12974: pasted text over a limit is kept whole, counted beside the box and refused by the save.
    [Theory]
    [InlineData("reason", 500, "Reason")]
    [InlineData("missed", 4000, "Step the agent missed")]
    [InlineData("comment", 4000, "Comment")]
    [InlineData("note", 2000, "Note")]
    [InlineData("profile", 4000, "Profile")]
    public void TextOverTheLimit_IsNotCut_ShowsTheCount_AndIsRefused(string kind, int max, string label) => OnInvestigations(async window =>
    {
        var (box, count) = kind switch
        {
            "reason" => (window.CloseReasonBox, window.CloseReasonLimitText),
            "missed" => (window.FeedbackMissedBox, window.FeedbackMissedLimitText),
            "comment" => (window.FeedbackCommentBox, window.FeedbackCommentLimitText),
            "profile" => (window.ProfileTextBox, window.ProfileLimitText),
            _ => (window.NoteTextBox, window.NoteLimitText),
        };

        /* MaxLength cuts typed and pasted text only, never text set in code. */
        Assert.Equal(0, box.MaxLength);
        box.Text = new string('x', max);
        Assert.Equal("", count.Text);
        box.Text += "x";
        Assert.Equal($"{max + 1} of {max} characters", count.Text);

        var refusal = $"{label} has {max + 1} characters and the limit is {max}.";
        if (kind == "reason")
        {
            var request = new InvestigationRequestViewRow { State = "open" };
            Assert.Equal(refusal, InvestigationsWindow.CloseError(request, box.Text));
            return;
        }

        if (kind == "note")
        {
            await window.WriteNoteCommandAsync();
        }
        else if (kind == "profile")
        {
            await window.SaveProfileCommandAsync();
        }
        else
        {
            var reports = (ObservableCollection<InvestigationsWindow.FeedbackReportItem>)window.FeedbackReportsGrid.ItemsSource;
            reports.Add(new(new InvestigationFeedbackListRow(Guid.NewGuid(), "srv", "blocking", "Blocking", DateTime.UtcNow, DateTime.UtcNow,
                "agent-a", "real", "root", null, Array.Empty<InvestigationFeedbackRow>())));
            window.FeedbackReportsGrid.SelectedItem = reports[0];
            await window.SaveFeedbackCommandAsync();
        }

        Assert.Equal(refusal, window.StatusText.Text);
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
