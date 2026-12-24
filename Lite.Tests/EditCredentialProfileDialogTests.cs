/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#12972: a refused save in the credential profile window changes nothing in memory or in profiles.json.</summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class EditCredentialProfileDialogTests : IDisposable
{
    private readonly string _dir = DialogWalkTestHost.ScratchDir("ProfileDialog");
    private ProfileManager _profiles = null!;

    public void Dispose() => DialogWalkTestHost.Delete(_dir);

    /// <summary>A blank secret with another sign-in type, or with no stored secret, is refused in the words of the add form.</summary>
    [Theory]
    [InlineData(AuthenticationTypes.SqlServer, true, AuthenticationTypes.ServicePrincipal, "Client secret is required for service principal profiles.")]
    [InlineData(AuthenticationTypes.ManagedIdentity, false, AuthenticationTypes.SqlServer, "Password is required for SQL Server profiles.")]
    [InlineData(AuthenticationTypes.SqlServer, false, AuthenticationTypes.SqlServer, "Password is required for SQL Server profiles.")]
    public void ABlankSecret_IsRefused_WhenNoStoredSecretFitsTheType(string storedType, bool secretStored, string chosenType, string refusal) => OnTheWindowThread(() =>
    {
        var profile = new CredentialProfile { Name = "fleet", AuthType = storedType, Username = "monitor" };
        _profiles.AddProfile(profile, "monitor", secretStored ? "made-up-1" : null);

        var status = Save(profile, dialog =>
        {
            dialog.SqlAuthRadio.IsChecked = chosenType == AuthenticationTypes.SqlServer;
            dialog.ServicePrincipalAuthRadio.IsChecked = chosenType == AuthenticationTypes.ServicePrincipal;
            dialog.UsernameBox.Text = "monitor";
            dialog.AzureClientIdBox.Text = "client";
        });

        Assert.Equal(refusal, status);
        Assert.Equal(storedType, _profiles.GetProfile(profile.Id)!.AuthType);
    });

    [Fact]
    public void ABlankSecret_WithTheSameType_KeepsTheStoredOne() => OnTheWindowThread(() =>
    {
        var profile = new CredentialProfile { Name = "fleet", AuthType = AuthenticationTypes.SqlServer, Username = "monitor" };
        _profiles.AddProfile(profile, "monitor", "made-up-1");

        Save(profile, dialog =>
        {
            dialog.NameBox.Text = "renamed";
            dialog.PasswordBox.Password = "";
        });

        Assert.Equal("renamed", _profiles.GetProfile(profile.Id)!.Name);
        Assert.Equal("made-up-1", StoredSecret(profile.Id));
    });

    /// <summary>A name that is taken is refused, and the next save of another profile does not write the refused values.</summary>
    [Fact]
    public void ARefusedEdit_ChangesNothing_AndIsNotWrittenByTheNextSave() => OnTheWindowThread(() =>
    {
        var profile = new CredentialProfile { Name = "fleet", AuthType = AuthenticationTypes.SqlServer, Username = "monitor" };
        _profiles.AddProfile(profile, "monitor", "made-up-1");
        _profiles.AddProfile(new CredentialProfile { Name = "taken", AuthType = AuthenticationTypes.ManagedIdentity });

        var status = Save(profile, dialog => dialog.NameBox.Text = "taken");
        _profiles.AddProfile(new CredentialProfile { Name = "third", AuthType = AuthenticationTypes.ManagedIdentity });

        Assert.Contains("already exists", status);
        Assert.Equal("fleet", _profiles.GetProfile(profile.Id)!.Name);
        Assert.Equal("fleet", Reload().GetProfile(profile.Id)!.Name);
    });

    private ProfileManager Reload() => new(new ServerManager(_dir));

    private string? StoredSecret(string id) => _profiles.CredentialService.GetCredential(ProfileManager.ProfileCredentialId(id))?.Password;

    /// <summary>Opens the edit window, types, presses Save and returns the status line.</summary>
    private string Save(CredentialProfile profile, Action<EditCredentialProfileDialog> type)
    {
        var dialog = new EditCredentialProfileDialog(_profiles, profile);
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

    private static IEnumerable<Button> LogicalButtons(DependencyObject root) => DialogWalkTestHost.LogicalDescendants(root).OfType<Button>();

    /* The manager is made in the test's own flow, where the in-memory credentials are in place. */
    private void OnTheWindowThread(Action body)
    {
        _profiles = Reload();
        StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
        {
            body();
            return true;
        }));
    }
}
