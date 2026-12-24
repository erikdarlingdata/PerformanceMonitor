/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Text.Json;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Windows Credential Manager access for a server entry's secret (SQL password / SP client secret),
/// abstracted so tests can substitute an in-memory fake and never touch the real per-user vault.
/// </summary>
public interface IViewerServerSecretStore
{
    void Save(string id, string username, string password);
    (string Username, string Password)? Find(string id);
    void Delete(string id);
}

/// <summary>
/// Production secret store: the shared <see cref="CredentialStore"/> with the Darling prefix, so per-server secrets
/// never collide with Lite's, the Dashboard's or the viewer's SMTP/webhook secrets (<see cref="ViewerSecretStore"/>).
/// Failures are no-ops or null, since a server-management action must not crash when the vault is unavailable.
/// </summary>
public sealed class WindowsCredentialServerSecretStore : IViewerServerSecretStore
{
    private readonly CredentialStore _store = new("PerformanceMonitorDarling_");

    public void Save(string id, string username, string password)
    {
        try
        {
            _store.SaveCredential(id, username, password);
        }
        catch
        {
            /* Never let a vault write crash server management. */
        }
    }

    public (string Username, string Password)? Find(string id)
    {
        try
        {
            return _store.GetCredential(id);
        }
        catch
        {
            return null;
        }
    }

    public void Delete(string id)
    {
        try
        {
            _store.DeleteCredential(id);
        }
        catch
        {
            /* No-op on a missing key or vault error. */
        }
    }
}

/// <summary>
/// The viewer's registry of monitored-server definitions, the analog of Lite's <c>ServerManager</c>. Persists
/// <see cref="ViewerServerEntry"/> as JSON at %APPDATA%\PerformanceMonitorDarling\viewer-servers.json, like
/// <see cref="ViewerPreferencesStore"/> and <see cref="ViewerAppSettingsStore"/>. Secrets go to Windows Credential Manager
/// keyed by <see cref="ViewerServerEntry.Id"/>, never to the JSON. The path and secret store are injectable for tests.
/// </summary>
public sealed class ViewerServerStore
{
    private static readonly JsonSerializerOptions s_jsonOptions = new() { WriteIndented = true };

    /// <summary>The <see cref="ViewerLogger"/> source every diagnostic from this store is filed under.</summary>
    private const string LogSource = "ViewerServerStore";

    private readonly string _filePath;
    private readonly IViewerServerSecretStore _secrets;
    private readonly List<ViewerServerEntry> _servers;

    /// <param name="filePath">Override the on-disk location (tests pass a temp file); null uses <see cref="DefaultFilePath"/>.</param>
    /// <param name="secretStore">Override the credential vault (tests pass an in-memory fake); null uses the real Credential Manager.</param>
    public ViewerServerStore(string? filePath = null, IViewerServerSecretStore? secretStore = null)
    {
        _filePath = filePath ?? DefaultFilePath();
        _secrets = secretStore ?? new WindowsCredentialServerSecretStore();
        _servers = LoadFromDisk();
    }

    /// <summary>The resolved registry file path (surfaced for tests and diagnostics).</summary>
    public string FilePath => _filePath;

    /// <summary>
    /// What the constructor's load found. <see cref="SettingsFileState.Absent"/> is a first run and says nothing.
    /// <see cref="SettingsFileState.Unreadable"/> means the registry is on disk, unreadable and ignored, which differs from
    /// "no servers added yet" (#2434).
    /// </summary>
    public SettingsFileState LastLoadState { get; private set; } = SettingsFileState.Absent;

    /// <summary>Why the registry could not be read, or null when it could.</summary>
    public string? LastLoadProblem { get; private set; }

    /// <summary>
    /// Always empty here, so all three stores answer the same questions. The member recovery of #2456 only edits a root
    /// JSON object and this file's root is an array, so dropping a bad element would silently delete a monitored server
    /// (the loss #2434 prevents). The registry stays all-or-nothing, pinned by a control test.
    /// </summary>
    public IReadOnlyList<SettingsMemberProblem> LastLoadUnreadableMembers { get; private set; } =
        Array.Empty<SettingsMemberProblem>();

    /// <summary>
    /// Whether the last write of the registry reached disk (#2434). Every mutator ends in <see cref="Save"/> and several
    /// already return something else (<c>ToggleFavorite</c>, <c>ImportServersFromFile</c>), so the answer lives here.
    /// True until a write is attempted.
    /// </summary>
    public bool LastSaveSucceeded { get; private set; } = true;

    /// <summary>%APPDATA%\PerformanceMonitorDarling\viewer-servers.json.</summary>
    public static string DefaultFilePath()
    {
        var directory = Path.Combine(
            Environment.GetFolderPath(Environment.SpecialFolder.ApplicationData),
            "PerformanceMonitorDarling");
        return Path.Combine(directory, "viewer-servers.json");
    }

    /// <summary>
    /// All registered server definitions, favorites first (Lite's pin rule), then by display name
    /// (case-insensitive). Returns a fresh sorted snapshot; callers may safely mutate the list.
    /// </summary>
    public List<ViewerServerEntry> GetAllServers() =>
        _servers
            .OrderByDescending(s => s.IsFavorite)
            .ThenBy(s => s.DisplayName, StringComparer.OrdinalIgnoreCase)
            .ToList();

    /// <summary>
    /// The first registered entry whose server name matches (case-insensitive), or null. Only for an entry filed under a
    /// key that is one server's alone (a <see cref="FavoriteKey"/>, or the collected server name the database filter uses).
    /// Not a way to find a server by host: databases on one Azure SQL Database server share a host.
    /// </summary>
    public ViewerServerEntry? GetByServerName(string serverName) =>
        _servers.FirstOrDefault(s => string.Equals(s.ServerName, serverName, StringComparison.OrdinalIgnoreCase));

    /// <summary>
    /// The registered entry that is the same server as <paramref name="entry"/>, or null: same host, database and read-only
    /// intent, any letter case (a missing database only equals a missing database). The host alone is not enough, since
    /// databases on one Azure SQL Database server share a host. Used by the import so a second database is not dropped as a duplicate.
    /// </summary>
    private ViewerServerEntry? FindSameServer(ViewerServerEntry entry) =>
        _servers.FirstOrDefault(s =>
            string.Equals(s.ServerName, entry.ServerName, StringComparison.OrdinalIgnoreCase)
            && string.Equals(
                string.IsNullOrWhiteSpace(s.DatabaseName) ? null : s.DatabaseName.Trim(),
                string.IsNullOrWhiteSpace(entry.DatabaseName) ? null : entry.DatabaseName.Trim(),
                StringComparison.OrdinalIgnoreCase)
            && s.ReadOnlyIntent == entry.ReadOnlyIntent);

    /// <summary>
    /// Whether the entry filed under this name (case-insensitive) is a favorite. It says nothing about a server: use
    /// <see cref="IsFavorite(int, string[])"/>, which reads the entry filed under the server's id (#4768).
    /// </summary>
    public bool IsFavorite(string serverName) => GetByServerName(serverName)?.IsFavorite == true;

    /// <summary>Adds a new server definition, persists it, and stores its secret when one was supplied.</summary>
    public void AddServer(ViewerServerEntry entry, string? username, string? password)
    {
        ArgumentNullException.ThrowIfNull(entry);
        _servers.Add(entry);
        ApplySecret(entry.Id, username, password);
        Save();
    }

    /// <summary>
    /// Replaces the registered entry with the same <see cref="ViewerServerEntry.Id"/> (adding it if new),
    /// updates its secret, and persists. Mirrors Lite's <c>ServerManager.UpdateServer</c>.
    /// </summary>
    public void UpdateServer(ViewerServerEntry entry, string? username, string? password)
    {
        ArgumentNullException.ThrowIfNull(entry);
        ReplaceOrAdd(entry);
        ApplySecret(entry.Id, username, password);
        Save();
    }

    /// <summary>Persists an in-place edit of an existing entry (e.g. excluded databases) without touching its secret.</summary>
    public void UpdateServer(ViewerServerEntry entry)
    {
        ArgumentNullException.ThrowIfNull(entry);
        ReplaceOrAdd(entry);
        Save();
    }

    /// <summary>Removes the server with this id, deletes its stored secret, and persists.</summary>
    public void DeleteServer(string id)
    {
        var removed = _servers.RemoveAll(s => s.Id == id) > 0;
        if (removed)
        {
            _secrets.Delete(id);
            Save();
        }
    }

    /// <summary>
    /// Imports another viewer's registry file and returns the counts. A server already held (same host, database and read-only
    /// intent) is skipped. An empty entry, or one whose host is not allowed, is refused and logged. Each import gets a fresh id,
    /// since secrets never cross machines.
    /// <para>When the import throws, a failed save included, the registry is what it was before (#12973).</para>
    /// <para>A <see cref="FavoriteKey"/> entry is a star (#4768), in neither count. It is added only when absent, so a local unpin
    /// stands.</para>
    /// </summary>
    public (int Imported, int Skipped, int Refused) ImportServersFromFile(string path)
    {
        ArgumentException.ThrowIfNullOrEmpty(path);

        var incoming = JsonSerializer.Deserialize<List<ViewerServerEntry>>(File.ReadAllText(path), s_jsonOptions)
            ?? new List<ViewerServerEntry>();

        var imported = 0;
        var skipped = 0;
        var refused = 0;
        var carriedStars = 0;
        var before = _servers.Count;
        try
        {
            foreach (var entry in incoming)
            {
                if (entry is null || string.IsNullOrWhiteSpace(entry.ServerName))
                {
                    refused++;
                    ViewerLogger.Warn(LogSource, "Import Settings did not import an entry: it is empty or has no server name.");
                    continue;
                }

                if (IsFavoriteKey(entry.ServerName))
                {
                    if (GetByServerName(entry.ServerName) is null)
                    {
                        entry.Id = Guid.NewGuid().ToString();
                        _servers.Add(entry);
                        carriedStars++;
                    }

                    continue;
                }

                /* #6352: an imported entry is a new registration here: a host SqlClient would read as a named pipe or an admin
                   connection is not imported (counted as refused). */
                if (PerformanceMonitor.Common.ServerHostSetting.Refusal(entry.ServerName) is { } hostRefusal)
                {
                    refused++;
                    ViewerLogger.Warn(LogSource, $"Import Settings did not import server '{ServerFieldText.Escape(entry.DisplayName ?? entry.ServerName)}': {hostRefusal}");
                    continue;
                }

                if (FindSameServer(entry) is not null)
                {
                    skipped++;
                    continue;
                }

                entry.Id = Guid.NewGuid().ToString();
                _servers.Add(entry);
                imported++;
            }

            if ((imported > 0 || carriedStars > 0) && !Save())
            {
                throw new IOException(
                    $"The servers could not be saved to {Path.GetFileName(_filePath)}, so none was imported. See the viewer log for the reason.");
            }
        }
        catch
        {
            _servers.RemoveRange(before, _servers.Count - before);
            throw;
        }

        return (imported, skipped, refused);
    }

    /// <summary>
    /// Sets the flag on the entry filed under <paramref name="serverName"/> in memory, creating a minimal entry when a
    /// favorite has none yet. Returns whether anything changed, for the caller to save. Favorites are viewer-local (the
    /// service never reads them), so they stay in viewer-servers.json while definitions live in
    /// <c>config.config_monitored_servers</c>.
    /// </summary>
    private bool ApplyFavorite(string serverName, bool isFavorite)
    {
        var entry = GetByServerName(serverName);
        if (entry is null)
        {
            if (!isFavorite)
            {
                /* Nothing pinned and nothing to pin — don't write an empty registry entry. */
                return false;
            }

            _servers.Add(NewFavoriteEntry(serverName));
            return true;
        }

        if (entry.IsFavorite == isFavorite)
        {
            return false;
        }

        entry.IsFavorite = isFavorite;
        return true;
    }

    private static ViewerServerEntry NewFavoriteEntry(string serverName) => new()
    {
        ServerName = serverName,
        DisplayName = serverName,
        IsFavorite = true
    };

    /// <summary>The prefix that marks a registry entry as a server's favorite flag; see <see cref="FavoriteKey"/>.</summary>
    private const string FavoriteKeyPrefix = "server-id:";

    /// <summary>
    /// The one key a server's favorite flag is filed under (#4768), shared by <see cref="IsFavorite(int, string[])"/>,
    /// <see cref="SetFavorite(int, bool, string[])"/> and <see cref="ToggleFavorite(int, string[])"/>.
    /// <para>Keyed by id, which survives an address edit (#2158). A host or name key would star a later server at the old address.</para>
    /// </summary>
    public static string FavoriteKey(int serverId) =>
        FavoriteKeyPrefix + serverId.ToString(CultureInfo.InvariantCulture);

    /// <summary>
    /// Whether a registry entry name is a <see cref="FavoriteKey"/>. Such an entry is a favorite flag, not a
    /// server definition, so anything that turns registry entries into server definitions must skip it.
    /// </summary>
    public static bool IsFavoriteKey(string? serverName) =>
        serverName is not null && serverName.StartsWith(FavoriteKeyPrefix, StringComparison.Ordinal);

    /// <summary>
    /// Whether the server with this id is a favorite (#4768). <paramref name="legacyNames"/> are the names the caller knows
    /// the server by: a flag found under any is carried over to the <see cref="FavoriteKey"/> on this read, once, and the
    /// old entry is dropped (or un-starred when it holds something else).
    /// </summary>
    public bool IsFavorite(int serverId, params string?[] legacyNames)
    {
        var key = FavoriteKey(serverId);
        if (CarryOverLegacyFavorites(key, legacyNames))
        {
            Save();
        }

        return IsFavorite(key);
    }

    /// <summary>
    /// Sets (not toggles) the favorite flag of the server with this id and clears any flag under
    /// <paramref name="legacyNames"/>, so a host change (pass the old and new host) leaves the flag only on the
    /// <see cref="FavoriteKey"/> (#4768). Returns the resulting state.
    /// </summary>
    public bool SetFavorite(int serverId, bool isFavorite, params string?[] legacyNames)
    {
        var key = FavoriteKey(serverId);

        /* This write supersedes what the old names held, so it is cleared rather than carried over. */
        var changed = ClearLegacyFavorites(key, legacyNames);
        changed |= ApplyFavorite(key, isFavorite);
        if (changed)
        {
            Save();
        }

        return isFavorite;
    }

    /// <summary>
    /// Flips the favorite flag of the server with this id, carrying over a flag filed under
    /// <paramref name="legacyNames"/> first so the flip starts from what the operator saw, and persists. Returns the new state (#4768).
    /// </summary>
    public bool ToggleFavorite(int serverId, params string?[] legacyNames) =>
        SetFavorite(serverId, !IsFavorite(serverId, legacyNames), legacyNames);

    /// <summary>
    /// Moves a flag filed under one of <paramref name="legacyNames"/> to <paramref name="key"/>. Returns whether the registry
    /// changed, for the caller to save.
    /// <para>An existing key entry wins, so a leftover star cannot undo an unpin.</para>
    /// </summary>
    private bool CarryOverLegacyFavorites(string key, string?[]? legacyNames)
    {
        if (!ClearLegacyFavorites(key, legacyNames))
        {
            return false;
        }

        if (GetByServerName(key) is null)
        {
            _servers.Add(NewFavoriteEntry(key));
        }

        return true;
    }

    /// <summary>
    /// Un-stars every entry under <paramref name="legacyNames"/>, removing those that held only the star. True if any was starred.
    /// <para>Others stay: the database filter (#1319) and the one-time import's definition are filed under the same name.</para>
    /// </summary>
    private bool ClearLegacyFavorites(string key, string?[]? legacyNames)
    {
        if (legacyNames is null)
        {
            return false;
        }

        var cleared = false;
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { key };
        foreach (var name in legacyNames)
        {
            if (string.IsNullOrWhiteSpace(name) || !seen.Add(name))
            {
                continue;
            }

            var starred = _servers
                .Where(s => s.IsFavorite && string.Equals(s.ServerName, name, StringComparison.OrdinalIgnoreCase))
                .ToList();
            foreach (var entry in starred)
            {
                entry.IsFavorite = false;
                if (HoldsNothingButAFavoriteFlag(entry))
                {
                    _servers.Remove(entry);
                }

                cleared = true;
            }
        }

        return cleared;
    }

    /// <summary>
    /// The properties of a <see cref="ViewerServerEntry"/> that say nothing about which server it is, so an old entry may
    /// differ from a bare favorite in these and still count as one (#4768). See <see cref="HoldsNothingButAFavoriteFlag"/>.
    /// </summary>
    private static readonly HashSet<string> NotPartOfTheServer = new(StringComparer.Ordinal)
    {
        nameof(ViewerServerEntry.Id),            // a generated key for the entry; a bare favorite made now has its own
        nameof(ViewerServerEntry.CreatedDate),   // when the entry was made, which a bare favorite made now cannot match
        nameof(ViewerServerEntry.LastConnected), // the same, stamped when the entry was made
        nameof(ViewerServerEntry.IsFavorite)     // the star being moved, which the caller has just cleared
    };

    /* Declared after NotPartOfTheServer on purpose: static initializers run in the order they are written. */
    private static readonly PropertyInfo[] ComparedToABareFavorite = typeof(ViewerServerEntry)
        .GetProperties(BindingFlags.Public | BindingFlags.Instance)
        .Where(p => !NotPartOfTheServer.Contains(p.Name))
        .ToArray();

    /// <summary>
    /// Whether an entry is what <see cref="NewFavoriteEntry"/> builds for its name and nothing has been set since. Compared
    /// over every public property of <see cref="ViewerServerEntry"/> except <see cref="NotPartOfTheServer"/>, found by
    /// reflection so a later setting is covered. Lists match by count and sequence, the rest by <c>Equals</c>.
    /// </summary>
    private static bool HoldsNothingButAFavoriteFlag(ViewerServerEntry entry)
    {
        var bare = NewFavoriteEntry(entry.ServerName);
        foreach (var property in ComparedToABareFavorite)
        {
            var held = property.GetValue(entry);
            var bareValue = property.GetValue(bare);
            var same = property.PropertyType == typeof(List<string>)
                ? (held as List<string> ?? new List<string>()).SequenceEqual(
                    bareValue as List<string> ?? new List<string>(), StringComparer.Ordinal)
                : object.Equals(held, bareValue);
            if (!same)
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>#1319: the persisted per-server display database filter (empty list = All / not yet set).</summary>
    public List<string> GetViewFilterDatabases(string serverName)
        => GetByServerName(serverName)?.ViewFilterDatabases ?? new List<string>();

    /// <summary>
    /// #1319: persists the per-server display database filter, adopting a minimal registry entry when the server has none
    /// (as <see cref="SetFavorite(int, bool, string[])"/>). An empty list clears the filter and writes no new entry.
    /// </summary>
    public void SetViewFilterDatabases(string serverName, List<string> databases)
    {
        if (string.IsNullOrWhiteSpace(serverName))
        {
            return;
        }

        var entry = GetByServerName(serverName);
        if (entry is null)
        {
            if (databases.Count == 0)
            {
                return;
            }

            _servers.Add(new ViewerServerEntry
            {
                ServerName = serverName,
                DisplayName = serverName,
                ViewFilterDatabases = databases
            });
        }
        else
        {
            entry.ViewFilterDatabases = databases;
        }

        Save();
    }

    /// <summary>The stored (username, password) for a server id, or null — used to pre-fill the Edit dialog.</summary>
    public (string Username, string Password)? GetCredential(string id) => _secrets.Find(id);

    private void ApplySecret(string id, string? username, string? password)
    {
        if (!string.IsNullOrEmpty(username) && !string.IsNullOrEmpty(password))
        {
            _secrets.Save(id, username, password);
        }
        else
        {
            /* Windows / Entra / Managed Identity carry no per-server secret — clear any stale one so a
               later auth-mode switch can't resurrect it (mirrors Lite's scrub-on-zero-touch behavior). */
            _secrets.Delete(id);
        }
    }

    private void ReplaceOrAdd(ViewerServerEntry entry)
    {
        var index = _servers.FindIndex(s => s.Id == entry.Id);
        if (index >= 0)
        {
            _servers[index] = entry;
        }
        else
        {
            _servers.Add(entry);
        }
    }

    /// <summary>
    /// Reads the registry, starting empty when nothing usable is there so a corrupt registry never blocks startup. The
    /// state and failure are recorded and logged, and <see cref="Save"/> copies the file aside before replacing it, so an
    /// unreadable registry is not overwritten by an empty list (#2434).
    /// </summary>
    private List<ViewerServerEntry> LoadFromDisk()
    {
        var read = ViewerSettingsFile.Load<List<ViewerServerEntry>>(_filePath, LogSource, s_jsonOptions);
        LastLoadState = read.State;
        LastLoadProblem = read.Problem;
        LastLoadUnreadableMembers = read.UnreadableMembers ?? Array.Empty<SettingsMemberProblem>();
        return read.Value!;
    }

    /// <summary>
    /// Persists the registry and reports whether it reached disk. Every mutator calls it, so it is the whole-file
    /// replacement behind an ordinary click.
    /// </summary>
    private bool Save()
    {
        LastSaveSucceeded = ViewerSettingsFile.Save(_filePath, _servers, LogSource, s_jsonOptions);
        return LastSaveSucceeded;
    }
}
