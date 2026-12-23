/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Models;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Named credential profiles in <c>profiles.json</c> beside <c>servers.json</c>, persisted like <see cref="ServerManager"/>.
/// <para>SECURITY: secrets live ONLY in Windows Credential Manager (<c>PerformanceMonitorLite_profile_{id}</c>), never in
/// profiles.json. ManagedIdentity stores none.</para>
/// <para><see cref="IProfileLookup"/> lets <see cref="ServerManager"/> resolve profiles fail-closed without this class.</para>
/// </summary>
public class ProfileManager : IProfileLookup
{
    /// <summary>
    /// Credential Manager key prefix for profile secrets. Servers pass a bare GUID and profiles a <c>profile_</c>-prefixed id,
    /// so the namespaces cannot collide (nor with the SMTP/webhook literals).
    /// </summary>
    public const string ProfileKeyPrefix = "profile_";

    private static readonly JsonSerializerOptions s_jsonOptions = new() { WriteIndented = true };
    private readonly string _configFilePath;
    private readonly CredentialService _credentialService;
    private readonly ServerManager _serverManager;
    private readonly ILogger<ProfileManager>? _logger;
    private List<CredentialProfile> _profiles;
    private readonly object _profilesLock = new();

    /// <summary>
    /// Builds the Credential Manager key for a profile's secret (<c>profile_{id}</c>).
    /// </summary>
    public static string ProfileCredentialId(string profileId) => $"{ProfileKeyPrefix}{profileId}";

    public ProfileManager(ServerManager serverManager, ILogger<ProfileManager>? logger = null)
    {
        _serverManager = serverManager ?? throw new ArgumentNullException(nameof(serverManager));
        // Profiles live in the SAME directory as servers.json (the shared config dir).
        var configDirectory = Path.GetDirectoryName(serverManager.ConfigFilePath) ?? App.SharedConfigDirectory;
        _configFilePath = Path.Combine(configDirectory, "profiles.json");
        _credentialService = serverManager.CredentialService;
        _logger = logger;
        _profiles = new List<CredentialProfile>();

        LoadProfiles();
    }

    /// <summary>
    /// Gets the credential service used to store/retrieve profile secrets.
    /// </summary>
    public CredentialService CredentialService => _credentialService;

    /// <summary>
    /// Gets all profiles sorted by display name.
    /// </summary>
    public List<CredentialProfile> GetAll()
    {
        lock (_profilesLock)
        {
            return _profiles.OrderBy(p => p.Name, StringComparer.OrdinalIgnoreCase).ToList();
        }
    }

    /// <summary>
    /// Gets a profile by its id, or null if not found.
    /// </summary>
    public CredentialProfile? GetProfile(string id)
    {
        if (string.IsNullOrEmpty(id)) return null;
        lock (_profilesLock)
        {
            return _profiles.FirstOrDefault(p => p.Id == id);
        }
    }

    /// <summary>
    /// Adds a profile. SqlServer/ServicePrincipal secrets go to Credential Manager as <c>profile_{id}</c>.
    /// </summary>
    /// <param name="profile">The profile to add (auth type + non-secret fields).</param>
    /// <param name="username">SQL username or SP client id (the Credential Manager username).</param>
    /// <param name="secret">SQL password or SP client secret. Ignored for ManagedIdentity.</param>
    public void AddProfile(CredentialProfile profile, string? username = null, string? secret = null)
    {
        if (profile == null) throw new ArgumentNullException(nameof(profile));

        lock (_profilesLock)
        {
            if (_profiles.Any(p => p.Id == profile.Id))
            {
                throw new InvalidOperationException($"Profile with ID {profile.Id} already exists");
            }
            // Per-process name-uniqueness (UX nicety; the Id is the real key, N-2).
            if (_profiles.Any(p => string.Equals(p.Name, profile.Name, StringComparison.OrdinalIgnoreCase)))
            {
                throw new InvalidOperationException($"A profile named '{profile.Name}' already exists");
            }

            var undoSecret = _credentialService.UndoFor(ProfileCredentialId(profile.Id));
            var fileWritten = false;
            _profiles.Add(profile);
            try
            {
                SaveProfiles();
                fileWritten = true;
                StoreSecretIfNeeded(profile, username, secret);
            }
            catch
            {
                /* A failed add leaves nothing behind, so a second Save is not refused as a duplicate (#12972). */
                _profiles.Remove(profile);
                if (fileWritten)
                    PutBack(undoSecret);
                throw;
            }
        }

        _logger?.LogInformation("Added credential profile '{Name}' ({AuthType})", profile.Name, profile.AuthType);
    }

    /// <summary>
    /// Updates an existing profile (and re-stores its secret). Editing a profile's secret intentionally
    /// affects ALL servers that reference it (the blast radius the editor warns about).
    /// </summary>
    public void UpdateProfile(CredentialProfile profile, string? username = null, string? secret = null)
    {
        if (profile == null) throw new ArgumentNullException(nameof(profile));

        lock (_profilesLock)
        {
            var existing = _profiles.FirstOrDefault(p => p.Id == profile.Id);
            if (existing == null)
            {
                throw new InvalidOperationException($"Profile with ID {profile.Id} not found");
            }
            // Per-process name-uniqueness (excluding self).
            if (_profiles.Any(p => p.Id != profile.Id &&
                                   string.Equals(p.Name, profile.Name, StringComparison.OrdinalIgnoreCase)))
            {
                throw new InvalidOperationException($"A profile named '{profile.Name}' already exists");
            }

            var index = _profiles.IndexOf(existing);
            var undoSecret = _credentialService.UndoFor(ProfileCredentialId(profile.Id));
            var fileWritten = false;
            _profiles[index] = profile;
            try
            {
                SaveProfiles();
                fileWritten = true;
                UpdateSecretIfNeeded(profile, username, secret);
            }
            catch
            {
                /* The file and the secret stay from the same save (#12972). */
                _profiles[index] = existing;
                if (fileWritten)
                    PutBack(undoSecret);
                throw;
            }
        }

        _logger?.LogInformation("Updated credential profile '{Name}' ({AuthType})", profile.Name, profile.AuthType);
    }

    /// <summary>
    /// Deletes a profile and its stored secret. Throws while ANY server references it, as a delete-constraint rather than a cascade.
    /// It reads this process's in-memory server list, so cross-user races may slip through, and the fail-closed resolution guard is
    /// the safety net.
    /// </summary>
    public void DeleteProfile(string id)
    {
        if (string.IsNullOrEmpty(id)) throw new ArgumentException("Profile id cannot be null or empty", nameof(id));

        int inUse = CountServersUsingProfile(id);
        if (inUse > 0)
        {
            throw new InvalidOperationException(
                $"This profile is used by {CountText.Plural(inUse, "server")}. Reassign or remove {(inUse == 1 ? "it" : "them")} first.");
        }

        CredentialProfile? profile;
        lock (_profilesLock)
        {
            profile = _profiles.FirstOrDefault(p => p.Id == id);
            if (profile != null)
            {
                var index = _profiles.IndexOf(profile);
                _profiles.RemoveAt(index);
                try
                {
                    SaveProfiles();
                }
                catch
                {
                    /* Still in profiles.json, so still in the list (#12972). */
                    _profiles.Insert(index, profile);
                    throw;
                }
            }
        }

        if (profile != null)
        {
            _credentialService.DeleteCredential(ProfileCredentialId(id));
            _logger?.LogInformation("Deleted credential profile '{Name}'", profile.Name);
        }
    }

    /// <summary>
    /// Counts the servers (in this process's in-memory list) that reference the given profile id.
    /// The one-way <see cref="ServerManager"/> dependency exists for exactly this query (§6).
    /// </summary>
    public int CountServersUsingProfile(string profileId)
    {
        if (string.IsNullOrEmpty(profileId)) return 0;
        return _serverManager.GetAllServers().Count(s => s.CredentialProfileId == profileId);
    }

    /// <summary>
    /// Checks whether a profile's secret is present in Credential Manager. SqlServer/ServicePrincipal
    /// require one; ManagedIdentity needs none (returns true).
    /// </summary>
    public bool HasStoredSecret(CredentialProfile profile)
    {
        if (profile.AuthType == AuthenticationTypes.ManagedIdentity)
            return true;
        return _credentialService.CredentialExists(ProfileCredentialId(profile.Id));
    }

    /// <summary>Writes the earlier list and secret again after a save that failed once the file was written.</summary>
    private void PutBack(Action undoSecret)
    {
        undoSecret();
        try { SaveProfiles(); }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { /* SaveProfiles logged it; the save's own error is shown */ }
    }

    private void UpdateSecretIfNeeded(CredentialProfile profile, string? username, string? secret)
    {
        if (profile.AuthType == AuthenticationTypes.ManagedIdentity)
        {
            // MI never has a secret; clear any stale one (e.g. profile retyped from SP -> MI).
            _credentialService.DeleteCredential(ProfileCredentialId(profile.Id));
        }
        else if (!string.IsNullOrEmpty(username) && secret != null)
        {
            // Only re-store when a fresh secret was supplied (edit-load uses pre-fill-on-edit;
            // a blank PasswordBox means "leave the stored secret unchanged").
            if (!_credentialService.UpdateCredential(ProfileCredentialId(profile.Id), username, secret))
            {
                throw new InvalidOperationException("Failed to update profile secret in Windows Credential Manager");
            }
        }
    }

    private void StoreSecretIfNeeded(CredentialProfile profile, string? username, string? secret)
    {
        if (profile.AuthType == AuthenticationTypes.ManagedIdentity)
            return; // no secret

        if (!string.IsNullOrEmpty(username) && secret != null)
        {
            if (!_credentialService.SaveCredential(ProfileCredentialId(profile.Id), username, secret))
            {
                throw new InvalidOperationException("Failed to save profile secret to Windows Credential Manager");
            }
        }
    }

    /// <summary>
    /// Imports credential profiles from an external profiles.json file (mirrors <see cref="ServerManager.ImportServersFromFile"/>).
    /// Existing ids are skipped. Secrets are not importable (Credential Manager is per-user/machine), so an imported profile needs its
    /// secret entered once in the profile editor. An empty entry, or one whose sign-in type a profile cannot have, is refused. When the
    /// save fails, the list is what it was before (#12973). Returns (imported, skipped, refused).
    /// </summary>
    public (int Imported, int Skipped, int Refused) ImportProfilesFromFile(string profilesJsonPath)
    {
        if (!File.Exists(profilesJsonPath))
            throw new FileNotFoundException("profiles.json not found", profilesJsonPath);

        var json = File.ReadAllText(profilesJsonPath);
        var config = JsonSerializer.Deserialize<ProfilesConfig>(json);
        var importedProfiles = config?.Profiles ?? new List<CredentialProfile>();

        int imported = 0;
        int skipped = 0;
        int refused = 0;

        lock (_profilesLock)
        {
            var before = _profiles.Count;
            foreach (var profile in importedProfiles)
            {
                // Skip a sign-in type a profile cannot have, as loading profiles.json does.
                if (profile == null || string.IsNullOrEmpty(profile.Id) || !IsProfileAuthType(profile.AuthType))
                {
                    refused++;
                    _logger?.LogWarning("Import Settings did not import credential profile '{Name}': it is empty, or its sign-in type is not one a profile can have", profile?.Name);
                    continue;
                }
                // Skip if the same id already exists (keep our local secret association intact).
                if (_profiles.Any(p => p.Id == profile.Id))
                {
                    skipped++;
                    continue;
                }
                // Skip if a same-named profile already exists (per-process name uniqueness).
                if (_profiles.Any(p => string.Equals(p.Name, profile.Name, StringComparison.OrdinalIgnoreCase)))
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
                    SaveProfiles();
                }
                catch
                {
                    _profiles.RemoveRange(before, _profiles.Count - before);
                    throw;
                }
            }
        }

        _logger?.LogInformation("Imported {Imported} credential profiles, skipped {Skipped}, refused {Refused}", imported, skipped, refused);
        return (imported, skipped, refused);
    }

    private void LoadProfiles()
    {
        if (!File.Exists(_configFilePath))
        {
            _profiles = new List<CredentialProfile>();
            SaveProfiles();
            return;
        }

        try
        {
            string json = File.ReadAllText(_configFilePath);
            var config = JsonSerializer.Deserialize<ProfilesConfig>(json);
            _profiles = ProfilesWithAValidAuthType(config?.Profiles);

            /* Create backup of valid config */
            try { File.Copy(_configFilePath, _configFilePath + ".bak", overwrite: true); }
            catch { /* best effort */ }

            _logger?.LogInformation("Loaded {Count} credential profiles", _profiles.Count);
        }
        catch (Exception ex)
        {
            /* #9772: the file exists and could not be read as a profile list. The user's copy is kept before anything can
               write profiles.json: the next save writes the list Lite is running on over it, and a fresh start with no usable
               backup runs on no profiles. profiles.json itself is never written here, so a file the user can still fix by
               hand is not replaced by an empty list. */
            var keptCopy = RejectedConfigCopy.Keep(_configFilePath);

            _profiles = new List<CredentialProfile>();
            var runningOn = "no profiles (there is no profiles.json.bak)";
            var bakPath = _configFilePath + ".bak";
            if (File.Exists(bakPath))
            {
                try
                {
                    string bakJson = File.ReadAllText(bakPath);
                    var bakConfig = JsonSerializer.Deserialize<ProfilesConfig>(bakJson);
                    _profiles = ProfilesWithAValidAuthType(bakConfig?.Profiles);
                    runningOn = $"the {_profiles.Count} profiles in profiles.json.bak";
                }
                catch (Exception bakEx)
                {
                    _profiles = new List<CredentialProfile>();
                    runningOn = $"no profiles (profiles.json.bak could not be read either: {bakEx.GetType().Name})";
                }
            }

            _logger?.LogWarning(
                "Lite could not read {File}: {Error} (JSON path {JsonPath}). Lite is running on {RunningOn}. The rejected file is kept as {KeptCopy}, and profiles.json is left as it is until the next save.",
                _configFilePath, $"{ex.GetType().Name}: {ex.Message}", (ex as JsonException)?.Path ?? "none", runningOn, keptCopy);
        }
    }

    /// <summary>Whether a profile may have this sign-in type: SQL Server login, service principal or managed identity.</summary>
    internal static bool IsProfileAuthType(string? authType) =>
        authType is AuthenticationTypes.SqlServer or AuthenticationTypes.ServicePrincipal or AuthenticationTypes.ManagedIdentity;

    /// <summary>
    /// The profiles read from profiles.json, without any whose sign-in type a profile cannot have (Windows, the interactive Entra modes,
    /// or an unknown value). The editor never writes one, and a server that names it is asked about before Lite connects, as for a
    /// profile that is not found.
    /// </summary>
    private List<CredentialProfile> ProfilesWithAValidAuthType(List<CredentialProfile>? profiles)
    {
        var kept = new List<CredentialProfile>();
        foreach (var profile in profiles ?? new List<CredentialProfile>())
        {
            if (profile != null && IsProfileAuthType(profile.AuthType))
                kept.Add(profile);
            else
                _logger?.LogWarning("Skipped credential profile '{Name}': its sign-in type '{AuthType}' is not one a profile can have",
                    profile?.Name, profile?.AuthType);
        }

        return kept;
    }

    private void SaveProfiles()
    {
        lock (_profilesLock)
        {
            try
            {
                var config = new ProfilesConfig { Profiles = _profiles };
                string json = JsonSerializer.Serialize(config, s_jsonOptions);
                File.WriteAllText(_configFilePath, json);
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "Failed to save profiles.json");
                throw;
            }
        }
    }

    /// <summary>
    /// JSON wrapper for the profiles list (mirrors ServerManager's private ServersConfig).
    /// </summary>
    private class ProfilesConfig
    {
        public List<CredentialProfile> Profiles { get; set; } = new();
    }
}
