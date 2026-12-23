/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#12972: a failed save of a credential profile leaves the list, profiles.json and the stored secret as they were.</summary>
[InMemoryCredentials]
public sealed class ProfileManagerFailedSaveTests : IDisposable
{
    private static readonly string s_refusedSecret = new('x', CredentialStore.MaxSecretLength + 1);
    private readonly string _dir = DialogWalkTestHost.ScratchDir("ProfileFailedSave");

    private string ProfilesFile => Path.Combine(_dir, "profiles.json");

    public void Dispose()
    {
        File.SetAttributes(ProfilesFile, FileAttributes.Normal);
        DialogWalkTestHost.Delete(_dir);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AFailedAdd_CanBeRepeated(bool fileRefuses)
    {
        var profiles = new ProfileManager(new ServerManager(_dir));
        var before = File.ReadAllText(ProfilesFile);
        if (fileRefuses)
            File.SetAttributes(ProfilesFile, FileAttributes.ReadOnly);

        Assert.ThrowsAny<Exception>(() => profiles.AddProfile(Fleet(), "monitor", fileRefuses ? "made-up-1" : s_refusedSecret));

        Assert.Empty(profiles.GetAll());
        Assert.Equal(before, File.ReadAllText(ProfilesFile));

        File.SetAttributes(ProfilesFile, FileAttributes.Normal);
        profiles.AddProfile(Fleet(), "monitor", "made-up-1");
        Assert.Single(new ProfileManager(new ServerManager(_dir)).GetAll());
    }

    [Fact]
    public void AnEditWhoseSecretIsRefused_PutsTheFileAndTheSecretBack()
    {
        var profiles = new ProfileManager(new ServerManager(_dir));
        var profile = Fleet();
        profiles.AddProfile(profile, "monitor", "made-up-1");
        var before = File.ReadAllText(ProfilesFile);

        var edited = new CredentialProfile { Id = profile.Id, Name = "renamed", AuthType = AuthenticationTypes.SqlServer, Username = "other" };
        Assert.Throws<InvalidOperationException>(() => profiles.UpdateProfile(edited, "other", s_refusedSecret));

        Assert.Equal("fleet", profiles.GetProfile(profile.Id)!.Name);
        Assert.Equal(before, File.ReadAllText(ProfilesFile));
        Assert.Equal(("monitor", "made-up-1"), profiles.CredentialService.GetCredential(ProfileManager.ProfileCredentialId(profile.Id)));
    }

    [Fact]
    public void ADeleteTheFileRefuses_KeepsTheProfile()
    {
        var profiles = new ProfileManager(new ServerManager(_dir));
        var profile = Fleet();
        profiles.AddProfile(profile, "monitor", "made-up-1");
        File.SetAttributes(ProfilesFile, FileAttributes.ReadOnly);

        Assert.ThrowsAny<Exception>(() => profiles.DeleteProfile(profile.Id));

        Assert.Single(profiles.GetAll());
        Assert.True(profiles.HasStoredSecret(profile));
    }

    private static CredentialProfile Fleet() => new() { Name = "fleet", AuthType = AuthenticationTypes.SqlServer, Username = "monitor" };
}
