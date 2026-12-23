/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#12972: a refused or failed save of a credential profile changes nothing in memory, in the file or in the secret store.</summary>
[Collection("application-theme")] // #8395: changes the application-scope theme
public sealed class EditCredentialProfileDialogTests : IDisposable
{
    private const string ThemeUri = "pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml";

    private readonly string _dir = Directory.CreateTempSubdirectory("profile-dialog-").FullName;
    private readonly MemorySecrets _secrets = new();
    private readonly ViewerProfileStore _store;

    public EditCredentialProfileDialogTests() => _store = Reload();

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    /// <summary>A blank secret with another sign-in type, or with no stored secret, is refused in the words of the add form.</summary>
    [Theory]
    [InlineData(AuthenticationTypes.SqlServer, true, AuthenticationTypes.ServicePrincipal, "Client secret is required for service principal profiles.")]
    [InlineData(AuthenticationTypes.ManagedIdentity, false, AuthenticationTypes.SqlServer, "Password is required for SQL Server profiles.")]
    [InlineData(AuthenticationTypes.SqlServer, false, AuthenticationTypes.SqlServer, "Password is required for SQL Server profiles.")]
    public void ABlankSecret_IsRefused_WhenNoStoredSecretFitsTheType(string storedType, bool secretStored, string chosenType, string refusal) => OnTheWindowThread(() =>
    {
        var profile = new ViewerCredentialProfile { Name = "fleet", AuthType = storedType, Username = "monitor" };
        _store.AddProfile(profile, "monitor", secretStored ? "made-up-1" : null);

        var status = Save(profile, dialog =>
        {
            dialog.SqlAuthRadio.IsChecked = chosenType == AuthenticationTypes.SqlServer;
            dialog.ServicePrincipalAuthRadio.IsChecked = chosenType == AuthenticationTypes.ServicePrincipal;
            dialog.UsernameBox.Text = "monitor";
            dialog.AzureClientIdBox.Text = "client";
        });

        Assert.Equal(refusal, status);
        Assert.Equal(storedType, _store.GetProfile(profile.Id)!.AuthType);
    });

    [Fact]
    public void ABlankSecret_WithTheSameType_KeepsTheStoredOne() => OnTheWindowThread(() =>
    {
        var profile = new ViewerCredentialProfile { Name = "fleet", AuthType = AuthenticationTypes.SqlServer, Username = "monitor" };
        _store.AddProfile(profile, "monitor", "made-up-1");

        Save(profile, dialog =>
        {
            dialog.NameBox.Text = "renamed";
            dialog.PasswordBox.Password = "";
        });

        Assert.Equal("renamed", _store.GetProfile(profile.Id)!.Name);
        Assert.Equal("made-up-1", StoredSecret(profile.Id));
    });

    /// <summary>A name that is taken is refused, and the next save of another profile does not write the refused values.</summary>
    [Fact]
    public void ARefusedEdit_ChangesNothing_AndIsNotWrittenByTheNextSave() => OnTheWindowThread(() =>
    {
        var profile = new ViewerCredentialProfile { Name = "fleet", AuthType = AuthenticationTypes.SqlServer, Username = "monitor" };
        _store.AddProfile(profile, "monitor", "made-up-1");
        _store.AddProfile(new ViewerCredentialProfile { Name = "taken", AuthType = AuthenticationTypes.ManagedIdentity });

        var status = Save(profile, dialog => dialog.NameBox.Text = "taken");
        _store.AddProfile(new ViewerCredentialProfile { Name = "third", AuthType = AuthenticationTypes.ManagedIdentity });

        Assert.Contains("already exists", status);
        Assert.Equal("fleet", _store.GetProfile(profile.Id)!.Name);
        Assert.Equal("fleet", Reload().GetProfile(profile.Id)!.Name);
    });

    /// <summary>A secret that the secret store does not keep fails the save, and the file goes back with it.</summary>
    [Fact]
    public void ASecretThatIsNotStored_FailsTheSave_AndPutsTheFileBack()
    {
        var profile = new ViewerCredentialProfile { Name = "fleet", AuthType = AuthenticationTypes.SqlServer, Username = "monitor" };
        _store.AddProfile(profile, "monitor", "made-up-1");
        var before = File.ReadAllText(_store.FilePath);
        _secrets.Refused = "made-up-2";

        var edited = new ViewerCredentialProfile { Id = profile.Id, Name = "renamed", AuthType = AuthenticationTypes.SqlServer, Username = "monitor" };
        var added = new ViewerCredentialProfile { Name = "second", AuthType = AuthenticationTypes.SqlServer, Username = "monitor" };
        Assert.Throws<InvalidOperationException>(() => _store.UpdateProfile(edited, "monitor", "made-up-2"));
        Assert.Throws<InvalidOperationException>(() => _store.AddProfile(added, "monitor", "made-up-2"));

        Assert.Equal(before, File.ReadAllText(_store.FilePath));
        Assert.Equal("fleet", Assert.Single(_store.GetAll()).Name);
        Assert.Equal("made-up-1", StoredSecret(profile.Id));

        _store.AddProfile(added, "monitor", "made-up-3");
        Assert.Equal(2, Reload().GetAll().Count);
    }

    private ViewerProfileStore Reload() =>
        new(new ViewerServerStore(Path.Combine(_dir, "servers.json"), _secrets), Path.Combine(_dir, "profiles.json"), _secrets);

    private string? StoredSecret(string id) => _secrets.Find(ViewerProfileStore.ProfileCredentialId(id))?.Password;

    /// <summary>Opens the edit window, types, presses Save and returns the status line.</summary>
    private string Save(ViewerCredentialProfile profile, Action<EditCredentialProfileDialog> type)
    {
        var dialog = new EditCredentialProfileDialog(_store, profile);
        try
        {
            type(dialog);
            LogicalButtons(dialog).Single(b => (b.Content as string) == "_Save").RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
            return dialog.StatusText.Text;
        }
        finally
        {
            dialog.Close();
        }
    }

    private static IEnumerable<Button> LogicalButtons(DependencyObject parent) =>
        LogicalTreeHelper.GetChildren(parent).OfType<DependencyObject>()
            .SelectMany(child => child is Button button ? new[] { button } : LogicalButtons(child));

    private static void OnTheWindowThread(Action body) => StaTestThread.Run(() =>
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var theme = new ResourceDictionary { Source = new Uri(ThemeUri) };
        app.Resources.MergedDictionaries.Add(theme);
        try
        {
            body();
        }
        finally
        {
            app.Resources.MergedDictionaries.Remove(theme);
        }
    });

    /// <summary>Drops the refused secret and the entry it would replace without an error, as the Windows store can.</summary>
    private sealed class MemorySecrets : IViewerServerSecretStore
    {
        private readonly Dictionary<string, (string Username, string Password)> _map = new();

        public string? Refused { get; set; }

        public void Save(string id, string username, string password)
        {
            _map.Remove(id);
            if (password != Refused)
            {
                _map[id] = (username, password);
            }
        }

        public (string Username, string Password)? Find(string id) => _map.TryGetValue(id, out var v) ? v : null;

        public void Delete(string id) => _map.Remove(id);
    }
}
