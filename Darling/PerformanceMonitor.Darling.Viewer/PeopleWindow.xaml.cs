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
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The People screen (#7107): people, identities and grants, read from the store and changed through the service. A store
/// below V237 shows that it needs an upgrade and offers no buttons. A read-only seat sees no write buttons.
/// </summary>
public partial class PeopleWindow : Window
{
    private readonly ViewerDataService _dataService;
    private readonly string _login;
    private readonly bool _readOnly;
    private bool _storeReady;

    /* What the newest read of the lists said when it failed, empty when it worked. */
    private string _readFailure = "";

    /// <summary>Reads the people. Tests replace it.</summary>
    internal Func<Task<PeopleReadResult>> ReadPeople { get; set; }

    /// <summary>Reads who has history. Tests replace it to pick a person while it runs.</summary>
    internal Func<Task<IReadOnlySet<long>?>> ReadPeopleWithHistory { get; set; }

    public PeopleWindow(ViewerDataService dataService)
        : this(dataService, dataService?.IsReadOnly ?? false, Environment.UserName)
    {
        Loaded += async (_, _) => await LoadAsync();
    }

    /// <summary>The seam the tests use: the seat's role and the login are given, and nothing is read on load.</summary>
    internal PeopleWindow(ViewerDataService dataService, bool readOnly, string login)
    {
        InitializeComponent();
        _dataService = dataService ?? throw new ArgumentNullException(nameof(dataService));
        ReadPeople = () => _dataService.ReadPeopleAsync();
        ReadPeopleWithHistory = () => _dataService.ReadPeopleWithHistoryAsync();
        ReadScopeInputs = async () => await _dataService.GetNotificationRouteScopeInputsAsync();
        _readOnly = readOnly;
        _login = login;
        ConfirmDelete = person => MessageBox.Show(this, PeopleText.DeleteConfirmation(person.DisplayName), "Delete person",
            MessageBoxButton.OKCancel, MessageBoxImage.Warning) == MessageBoxResult.OK;
        ConfirmDisable = person => MessageBox.Show(this, PeopleText.DisableConfirmation(person.DisplayName), "Disable person",
            MessageBoxButton.OKCancel, MessageBoxImage.Warning) == MessageBoxResult.OK;
        SetButtons();
    }

    /// <summary>Asks before a disable and answers whether to go on (#12805). Enabling takes nothing away, so it does not ask.</summary>
    internal Func<PersonViewRow, bool> ConfirmDisable { get; set; }

    /// <summary>Asks before a delete and answers whether to go on. A message box by default. The tests answer for the person a message box waits on.</summary>
    internal Func<PersonViewRow, bool> ConfirmDelete { get; set; }

    /// <summary>Add a grant's read of the servers and tags, the store's unless a test sets it.</summary>
    internal Func<Task<ViewerRouteScopeInputs?>> ReadScopeInputs { get; set; }

    private PersonViewRow? SelectedPerson => PeopleGrid.SelectedItem as PersonViewRow;

    private void SetButtons()
    {
        var writable = _storeReady && !_readOnly;
        var visibility = writable ? Visibility.Visible : Visibility.Collapsed;
        PersonButtons.Visibility = visibility;
        IdentityButtons.Visibility = visibility;
        GrantButtons.Visibility = visibility;
    }

    private int _peopleLoad;

    internal async Task LoadAsync()
    {
        var load = ++_peopleLoad;
        try
        {
            var result = await ReadPeople();
            /* #13606: a reload that began later owns the list. */
            if (load != _peopleLoad)
            {
                return;
            }

            _readFailure = "";
            _storeReady = !result.StoreNeedsUpgrade;
            SetButtons();
            if (result.StoreNeedsUpgrade)
            {
                PeopleGrid.ItemsSource = null;
                DetailPanel.Visibility = Visibility.Collapsed;
                EmptyState.SetMessage(EmptyMessage, PeopleText.NeedsUpgradeNote);
                EmptyMessage.Visibility = Visibility.Visible;
                return;
            }

            DetailPanel.Visibility = Visibility.Visible;
            /* Only a seat that can delete needs to know who has history, and only the admin role reads it. */
            var rows = PersonViewRow.From(result.People, _readOnly ? null : await ReadPeopleWithHistory());
            if (load != _peopleLoad)
            {
                return;
            }

            /* Read after the wait: the person picked meanwhile stays picked. */
            var selectedId = SelectedPerson?.PersonId;
            PeopleGrid.ItemsSource = rows;
            PeopleGrid.SelectedItem = rows.FirstOrDefault(r => r.PersonId == selectedId) ?? (rows.Count > 0 ? rows[0] : null);
            EmptyState.SetShortened(EmptyMessage, "No person is set up.", PeopleText.EmptyNote(_readOnly));
            EmptyMessage.Visibility = rows.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
            ShowDetail();
            if (_readOnly)
                StatusText.Text = PeopleText.ReadOnlyNote + ViewerReadOnlyException.HowToConnectAsAdmin;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Error("People", "Failed to read the people", ex);
            if (load == _peopleLoad)
            {
                StatusText.Text = _readFailure = "Could not read the people: " + ex.Message;
            }
        }
    }

    private void ShowDetail()
    {
        var person = SelectedPerson;
        IdentitiesGrid.ItemsSource = person?.Identities;
        GrantsGrid.ItemsSource = person?.Grants;
        IdentitiesHeader.Text = person is null ? "Sign-ins" : "Sign-ins of " + person.DisplayName;
        GrantsHeader.Text = person is null ? "Grants" : "Grants of " + person.DisplayName;
        ToggleButton.Content = person is { Enabled: false } ? "_Enable" : "_Disable";
        DeleteButton.Visibility = person is { CanDelete: true } ? Visibility.Visible : Visibility.Collapsed;
    }

    private void PeopleGrid_SelectionChanged(object sender, SelectionChangedEventArgs e) => ShowDetail();

    /// <summary>Sends one command, shows the service's sentence and reads the lists again. Returns whether the change took.</summary>
    private async Task<bool> RunAsync(Func<Task<PersonCommandAnswer>> send)
    {
        try
        {
            StatusText.Text = "Asking the service...";
            var answer = await send();
            StatusText.Text = answer.Message;
            await LoadAsync();
            /* #13606: the change is made, and a list that could not be read again is still the one from before it. */
            StatusText.Text = _readFailure.Length == 0 ? answer.Message : answer.Message + " " + _readFailure;
            return answer.Succeeded;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            StatusText.Text = "Could not make the change: " + ex.Message;
            return false;
        }
    }

    private void AddPerson_Click(object sender, RoutedEventArgs e)
    {
        var dialog = new TagNameDialog("Add person", "Display name:", "", PersonDirectory.MaxDisplayNameLength)
        {
            Owner = this,
            Save = async name => await RunAsync(() => _dataService.AddPersonAsync(name, _login)) ? null : StatusText.Text,
        };
        dialog.ShowDialog();
    }

    private void RenamePerson_Click(object sender, RoutedEventArgs e)
    {
        if (SelectedPerson is not { } person)
        {
            StatusText.Text = "Select a person first.";
            return;
        }

        var dialog = new TagNameDialog("Rename person", "Display name:", person.DisplayName, PersonDirectory.MaxDisplayNameLength)
        {
            Owner = this,
            Save = async name => await RunAsync(() => _dataService.RenamePersonAsync(person.PersonId, name, _login)) ? null : StatusText.Text,
        };
        dialog.ShowDialog();
    }

    private async void TogglePerson_Click(object sender, RoutedEventArgs e)
    {
        if (SelectedPerson is not { } person)
        {
            StatusText.Text = "Select a person first.";
            return;
        }

        await TogglePersonAsync(person);
    }

    /// <summary>Enables a disabled person at once, and disables an enabled one only once the administrator confirms.</summary>
    internal async Task TogglePersonAsync(PersonViewRow person)
    {
        if (!person.Enabled || ConfirmDisable(person))
            await RunAsync(() => _dataService.SetPersonEnabledAsync(person.PersonId, !person.Enabled, _login));
    }

    private async void DeletePerson_Click(object sender, RoutedEventArgs e) => await DeleteSelectedPersonAsync();

    /// <summary>Deletes the selected person once the administrator confirms. A person the service refuses stays, and its sentence says why.</summary>
    internal async Task DeleteSelectedPersonAsync()
    {
        if (SelectedPerson is not { } person)
        {
            StatusText.Text = "Select a person first.";
            return;
        }

        if (ConfirmDelete(person))
            await RunAsync(() => _dataService.DeletePersonAsync(person.PersonId, _login));
    }

    private async void AddIdentity_Click(object sender, RoutedEventArgs e)
    {
        if (SelectedPerson is not { } person)
        {
            StatusText.Text = "Select a person first.";
            return;
        }

        var dialog = new PersonIdentityDialog(person.DisplayName) { Owner = this };
        dialog.Save = async () =>
            await RunAsync(() => _dataService.AddPersonIdentityAsync(person.PersonId, dialog.Kind, dialog.ExternalId, _login)) ? null : StatusText.Text;
        dialog.ShowDialog();
    }

    private async void RemoveIdentity_Click(object sender, RoutedEventArgs e)
    {
        if (IdentitiesGrid.SelectedItem is not PersonIdentityViewRow identity)
        {
            StatusText.Text = "Select a sign-in first.";
            return;
        }

        var ask = MessageBox.Show(this, "Remove the " + identity.KindDisplay + " sign-in " + identity.ExternalId + "?" + Environment.NewLine + Environment.NewLine
            + "That sign-in will no longer map to " + SelectedPerson?.DisplayName + ".", "Remove sign-in", MessageBoxButton.OKCancel, MessageBoxImage.Warning);
        if (ask == MessageBoxResult.OK)
            await RunAsync(() => _dataService.RemovePersonIdentityAsync(identity.IdentityId, _login));
    }

    private async void AddGrant_Click(object sender, RoutedEventArgs e)
    {
        if (SelectedPerson is not { } person)
        {
            StatusText.Text = "Select a person first.";
            return;
        }

        ViewerRouteScopeInputs? inputs = null;
        try
        {
            inputs = await ReadScopeInputs();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            StatusText.Text = "Could not read the servers and tags: " + ex.Message;
        }

        if (this.IsGone())
        {
            return;
        }

        var dialog = new PersonGrantDialog(person.DisplayName, inputs) { Owner = this };
        dialog.Save = async () =>
            await RunAsync(() => _dataService.AddPersonGrantAsync(person.PersonId, dialog.Capability, dialog.Kinds, dialog.ScopeServerId, dialog.ScopeTagId, _login)) ? null : StatusText.Text;
        dialog.ShowDialog();
    }

    private async void RemoveGrant_Click(object sender, RoutedEventArgs e)
    {
        if (GrantsGrid.SelectedItem is not PersonGrantViewRow grant)
        {
            StatusText.Text = "Select a grant first.";
            return;
        }

        var ask = MessageBox.Show(this, "Remove the grant \"" + grant.CapabilityDisplay + "\" for " + grant.ScopeDisplay + "?", "Remove grant",
            MessageBoxButton.OKCancel, MessageBoxImage.Warning);
        if (ask == MessageBoxResult.OK)
            await RunAsync(() => _dataService.RemovePersonGrantAsync(grant.GrantId, _login));
    }

    private void Close_Click(object sender, RoutedEventArgs e) => Close();
}
