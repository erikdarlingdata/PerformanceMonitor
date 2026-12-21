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
using System.Text.Json;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The registry of named <see cref="ViewerCredentialProfile"/> records, the port of Lite's <c>ProfileManager</c>, used by
/// <see cref="ManageServersWindow"/>. Stored as JSON in %APPDATA%\PerformanceMonitorDarling\viewer-profiles.json, with
/// each secret in Credential Manager under <c>profile_{id}</c> through the same <see cref="IViewerServerSecretStore"/> as
/// the server store (the prefix avoids collisions with bare-GUID server keys).
///
/// <para>Holds a one-way reference to <see cref="ViewerServerStore"/> for the in-use check only: a profile cannot be deleted
/// while a server references it. The path and the secret store are injectable for tests. The viewer never opens SqlClient.</para>
/// </summary>
public sealed class ViewerProfileStore
{
    /// <summary>Credential Manager key prefix for profile secrets, combined with the bare id → <c>profile_{id}</c>.</summary>
    public const string ProfileKeyPrefix = "profile_";

    private const string LogSource = "ViewerProfileStore";

    private static readonly JsonSerializerOptions s_jsonOptions = new() { WriteIndented = true };

    private readonly string _filePath;
    private readonly IViewerServerSecretStore _secrets;
    private readonly ViewerServerStore _serverStore;
    private readonly List<ViewerCredentialProfile> _profiles;

    /// <summary>Builds the Credential Manager key for a profile's secret (<c>profile_{id}</c>).</summary>
    public static string ProfileCredentialId(string profileId) => $"{ProfileKeyPrefix}{profileId}";

    /// <param name="serverStore">The server registry, queried for the referential-integrity (in-use) check.</param>
    /// <param name="filePath">Override the on-disk location (tests pass a temp file); null uses <see cref="DefaultFilePath"/>.</param>
    /// <param name="secretStore">Override the credential vault (tests pass an in-memory fake); null uses the real Credential Manager.</param>
    public ViewerProfileStore(ViewerServerStore serverStore, string? filePath = null, IViewerServerSecretStore? secretStore = null)
    {
        _serverStore = serverStore ?? throw new ArgumentNullException(nameof(serverStore));
        _filePath = filePath ?? DefaultFilePath();
        _secrets = secretStore ?? new WindowsCredentialServerSecretStore();
        _profiles = LoadFromDisk();
    }

    /// <summary>The resolved registry file path (surfaced for tests and diagnostics).</summary>
    public string FilePath => _filePath;

    /// <summary>%APPDATA%\PerformanceMonitorDarling\viewer-profiles.json.</summary>
    public static string DefaultFilePath()
    {
        var directory = Path.Combine(
            Environment.GetFolderPath(Environment.SpecialFolder.ApplicationData),
            "PerformanceMonitorDarling");
        return Path.Combine(directory, "viewer-profiles.json");
    }

    /// <summary>All profiles, sorted by display name (case-insensitive). Fresh snapshot; safe to mutate.</summary>
    public List<ViewerCredentialProfile> GetAll() =>
        _profiles.OrderBy(p => p.Name, StringComparer.OrdinalIgnoreCase).ToList();

    /// <summary>The profile with this id, or null.</summary>
    public ViewerCredentialProfile? GetProfile(string id)
    {
        if (string.IsNullOrEmpty(id))
        {
            return null;
        }

        return _profiles.FirstOrDefault(p => p.Id == id);
    }

    /// <summary>
    /// Adds a profile and stores its secret in Credential Manager under <c>profile_{id}</c> (SqlServer and
    /// ServicePrincipal only). Rejects a duplicate id or, per process, a duplicate display name.
    /// </summary>
    public void AddProfile(ViewerCredentialProfile profile, string? username = null, string? secret = null)
    {
        ArgumentNullException.ThrowIfNull(profile);

        if (_profiles.Any(p => p.Id == profile.Id))
        {
            throw new InvalidOperationException($"Profile with ID {profile.Id} already exists");
        }
        if (_profiles.Any(p => string.Equals(p.Name, profile.Name, StringComparison.OrdinalIgnoreCase)))
        {
            throw new InvalidOperationException($"A profile named '{profile.Name}' already exists");
        }

        _profiles.Add(profile);
        try
        {
            Save();
        }
        catch
        {
            /* Not on disk, so not in the list: a retry must not trip the duplicate check on a profile that
               was never written. */
            _profiles.Remove(profile);
            throw;
        }

        StoreSecretIfNeeded(profile, username, secret);
    }

    /// <summary>
    /// Updates a profile, re-storing the secret when a fresh one is supplied. Editing the secret affects ALL servers
    /// that reference it. A blank secret keeps the stored one. Switching to ManagedIdentity clears it.
    /// </summary>
    public void UpdateProfile(ViewerCredentialProfile profile, string? username = null, string? secret = null)
    {
        ArgumentNullException.ThrowIfNull(profile);

        var existing = _profiles.FirstOrDefault(p => p.Id == profile.Id)
            ?? throw new InvalidOperationException($"Profile with ID {profile.Id} not found");
        if (_profiles.Any(p => p.Id != profile.Id &&
                               string.Equals(p.Name, profile.Name, StringComparison.OrdinalIgnoreCase)))
        {
            throw new InvalidOperationException($"A profile named '{profile.Name}' already exists");
        }

        var index = _profiles.IndexOf(existing);
        _profiles[index] = profile;
        try
        {
            Save();
        }
        catch
        {
            _profiles[index] = existing;
            throw;
        }

        if (profile.AuthType == AuthenticationTypes.ManagedIdentity)
        {
            /* MI never has a secret; clear any stale one (e.g. profile retyped from SP -> MI). */
            _secrets.Delete(ProfileCredentialId(profile.Id));
        }
        else if (!string.IsNullOrEmpty(username) && secret is not null)
        {
            /* Only re-store when a fresh secret was supplied (a blank PasswordBox on edit means "leave it"). */
            _secrets.Save(ProfileCredentialId(profile.Id), username, secret);
        }
    }

    /// <summary>
    /// Deletes a profile and its stored secret. Blocked (throws) while ANY server references it —
    /// referential integrity is a delete-constraint, not a cascade.
    /// </summary>
    public void DeleteProfile(string id)
    {
        ArgumentException.ThrowIfNullOrEmpty(id);

        var inUse = CountServersUsingProfile(id);
        if (inUse > 0)
        {
            throw new InvalidOperationException(
                $"This profile is used by {CountText.Plural(inUse, "server")}. Reassign or remove {(inUse == 1 ? "it" : "them")} first.");
        }

        var profile = _profiles.FirstOrDefault(p => p.Id == id);
        if (profile is not null)
        {
            var index = _profiles.IndexOf(profile);
            _profiles.RemoveAt(index);
            try
            {
                Save();
            }
            catch
            {
                _profiles.Insert(index, profile);
                throw;
            }

            _secrets.Delete(ProfileCredentialId(id));
        }
    }

    /// <summary>The servers (in the registry) that reference the given profile id.</summary>
    public int CountServersUsingProfile(string profileId)
    {
        if (string.IsNullOrEmpty(profileId))
        {
            return 0;
        }

        return _serverStore.GetAllServers().Count(s => s.CredentialProfileId == profileId);
    }

    /// <summary>
    /// Whether a profile's secret is present in Credential Manager. SqlServer/ServicePrincipal require
    /// one; ManagedIdentity needs none (returns true).
    /// </summary>
    public bool HasStoredSecret(ViewerCredentialProfile profile)
    {
        if (profile.AuthType == AuthenticationTypes.ManagedIdentity)
        {
            return true;
        }

        return _secrets.Find(ProfileCredentialId(profile.Id)) is not null;
    }

    /// <summary>The stored (username, secret) for a profile, or null — used to pre-fill the profile editor on edit.</summary>
    public (string Username, string Password)? GetSecret(string profileId) =>
        _secrets.Find(ProfileCredentialId(profileId));

    private void StoreSecretIfNeeded(ViewerCredentialProfile profile, string? username, string? secret)
    {
        if (profile.AuthType == AuthenticationTypes.ManagedIdentity)
        {
            return; // no secret
        }

        if (!string.IsNullOrEmpty(username) && secret is not null)
        {
            _secrets.Save(ProfileCredentialId(profile.Id), username, secret);
        }
    }

    /// <summary>
    /// Reads the profile list through the guard the server registry uses. An unreadable file (torn write, trailing
    /// comma, antivirus lock) starts the viewer with an empty list, is logged and left on disk, and <see cref="Save"/>
    /// copies it aside before replacing it, so the next Add does not erase every profile (#7209, #2434).
    /// </summary>
    private List<ViewerCredentialProfile> LoadFromDisk() =>
        ViewerSettingsFile.Load<List<ViewerCredentialProfile>>(_filePath, LogSource, s_jsonOptions).Value!;

    private void Save()
    {
        if (!ViewerSettingsFile.Save(_filePath, _profiles, LogSource, s_jsonOptions))
        {
            throw new IOException(
                $"The credential profiles could not be saved to '{_filePath}'. The file is unreadable or " +
                "cannot be written; see the viewer log for the reason. Nothing was changed.");
        }
    }
}
