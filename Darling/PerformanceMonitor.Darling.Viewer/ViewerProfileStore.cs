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
/// The registry of named <see cref="ViewerCredentialProfile"/>s, port of Lite's <c>ProfileManager</c>, stored in
/// %APPDATA%\PerformanceMonitorDarling\viewer-profiles.json. Secrets go to Credential Manager under
/// <c>profile_{id}</c> (the prefix avoids collisions with server keys).
///
/// <para>References <see cref="ViewerServerStore"/> only so an in-use profile cannot be deleted. The path and
/// secret store are injectable for tests. The viewer never opens SqlClient.</para>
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
    private bool _fileWritten;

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
            SaveWithSecret(profile, username, secret);
        }
        catch
        {
            /* Not on disk, so not in the list: a retry must not trip the duplicate check on a profile that
               was never written. */
            _profiles.Remove(profile);
            PutFileBack();
            throw;
        }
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
            SaveWithSecret(profile, username, secret);
        }
        catch
        {
            _profiles[index] = existing;
            PutFileBack();
            throw;
        }

        if (profile.AuthType == AuthenticationTypes.ManagedIdentity)
        {
            /* MI never has a secret; clear any stale one (e.g. profile retyped from SP -> MI). */
            _secrets.Delete(ProfileCredentialId(profile.Id));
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

    /// <summary>
    /// Imports the profiles of another viewer's viewer-profiles.json by Lite's rule (<c>ProfileManager.ImportProfilesFromFile</c>):
    /// a profile whose id or name is already here is skipped, and an empty entry or one whose sign-in type a profile cannot have is
    /// refused. Secrets are not importable. When the save fails, the list is what it was before (#12973).
    /// </summary>
    public (int Imported, int Skipped, int Refused) ImportProfilesFromFile(string path)
    {
        ArgumentException.ThrowIfNullOrEmpty(path);

        var incoming = JsonSerializer.Deserialize<List<ViewerCredentialProfile?>>(File.ReadAllText(path), s_jsonOptions) ?? [];
        var imported = 0;
        var skipped = 0;
        var refused = 0;
        var before = _profiles.Count;
        foreach (var profile in incoming)
        {
            if (profile is null || string.IsNullOrEmpty(profile.Id)
                || profile.AuthType is not (AuthenticationTypes.SqlServer or AuthenticationTypes.ServicePrincipal or AuthenticationTypes.ManagedIdentity))
            {
                refused++;
                ViewerLogger.Warn(LogSource, $"Import Settings did not import credential profile '{ServerFieldText.Escape(profile?.Name ?? "")}': "
                    + "it is empty, or its sign-in type is not one a profile can have.");
                continue;
            }

            if (_profiles.Any(p => p.Id == profile.Id || string.Equals(p.Name, profile.Name, StringComparison.OrdinalIgnoreCase)))
            {
                skipped++;
                continue;
            }

            _profiles.Add(profile);
            imported++;
        }

        if (imported > 0)
        {
            try
            {
                Save();
            }
            catch
            {
                _profiles.RemoveRange(before, _profiles.Count - before);
                throw;
            }
        }

        return (imported, skipped, refused);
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

    /// <summary>
    /// Writes the file, then the secret when a fresh one is given. The secret store reports no failure, so the secret is read
    /// back. When it is not there, the earlier secret goes back and this throws (#12972).
    /// </summary>
    private void SaveWithSecret(ViewerCredentialProfile profile, string? username, string? secret)
    {
        _fileWritten = false;
        Save();
        _fileWritten = true;

        if (profile.AuthType == AuthenticationTypes.ManagedIdentity || string.IsNullOrEmpty(username) || secret is null)
        {
            return;
        }

        var key = ProfileCredentialId(profile.Id);
        var earlier = _secrets.Find(key);
        _secrets.Save(key, username, secret);
        if (_secrets.Find(key) == (username, secret))
        {
            return;
        }

        if (earlier is { } kept)
        {
            _secrets.Save(key, kept.Username, kept.Password);
        }

        throw new InvalidOperationException("The secret could not be saved to Windows Credential Manager. Nothing was changed.");
    }

    /// <summary>Writes the list again after a save that failed once the file was written.</summary>
    private void PutFileBack()
    {
        if (_fileWritten)
        {
            ViewerSettingsFile.Save(_filePath, _profiles, LogSource, s_jsonOptions);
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
