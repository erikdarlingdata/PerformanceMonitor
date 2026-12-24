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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins the viewer's server-definition registry (<see cref="ViewerServerStore"/>) — JSON round-trip,
/// Lite's favorites-first ordering, ToggleFavorite (including the adopt-on-first-favorite path), CRUD,
/// and Import. Every test uses a temp file and an in-memory secret fake, so nothing touches the real
/// per-user profile or Windows Credential Manager.
/// </summary>
public sealed class ViewerServerStoreTests : IDisposable
{
    private readonly string _path = Path.Combine(Path.GetTempPath(), $"viewer-servers-{Guid.NewGuid():N}.json");
    private readonly FakeSecretStore _secrets = new();

    private ViewerServerStore NewStore() => new(_path, _secrets);

    public void Dispose()
    {
        try
        {
            if (File.Exists(_path))
            {
                File.Delete(_path);
            }
        }
        catch
        {
            /* best-effort temp cleanup */
        }
    }

    [Fact]
    public void AddServer_RoundTripsThroughDisk()
    {
        var store = NewStore();
        store.AddServer(new ViewerServerEntry
        {
            ServerName = "SQL2022",
            DisplayName = "Prod",
            AuthenticationType = AuthenticationTypes.SqlServer,
            MonthlyCostUsd = 250m,
            ReadOnlyIntent = true,
            ExcludedDatabases = new List<string> { "junk" }
        }, "sa", "secret");

        /* A fresh store over the same file must see the persisted definition. */
        var reloaded = NewStore().GetAllServers();
        var entry = Assert.Single(reloaded);
        Assert.Equal("SQL2022", entry.ServerName);
        Assert.Equal("Prod", entry.DisplayName);
        Assert.Equal(AuthenticationTypes.SqlServer, entry.AuthenticationType);
        Assert.Equal(250m, entry.MonthlyCostUsd);
        Assert.True(entry.ReadOnlyIntent);
        Assert.Equal("Prod (Read-Only)", entry.DisplayNameWithIntent);
        Assert.Contains("junk", entry.ExcludedDatabases);
    }

    [Fact]
    public void AddServer_StoresSecret_AndGetCredentialReturnsIt()
    {
        var store = NewStore();
        var entry = new ViewerServerEntry { ServerName = "A", DisplayName = "A", AuthenticationType = AuthenticationTypes.SqlServer };
        store.AddServer(entry, "sa", "pw");

        var cred = store.GetCredential(entry.Id);
        Assert.True(cred.HasValue);
        Assert.Equal("sa", cred!.Value.Username);
        Assert.Equal("pw", cred.Value.Password);
    }

    [Fact]
    public void AddServer_WithoutCredentials_ClearsAnyStaleSecret()
    {
        var store = NewStore();
        var entry = new ViewerServerEntry { ServerName = "A", DisplayName = "A" };
        _secrets.Save(entry.Id, "old", "old");

        store.AddServer(entry, null, null);

        Assert.Null(store.GetCredential(entry.Id));
    }

    [Fact]
    public void GetAllServers_SortsFavoritesFirst_ThenByDisplayName()
    {
        var store = NewStore();
        store.AddServer(new ViewerServerEntry { ServerName = "z", DisplayName = "Zeta" }, null, null);
        store.AddServer(new ViewerServerEntry { ServerName = "a", DisplayName = "Alpha" }, null, null);
        store.AddServer(new ViewerServerEntry { ServerName = "m", DisplayName = "Mu", IsFavorite = true }, null, null);

        var order = store.GetAllServers().Select(s => s.DisplayName).ToList();

        Assert.Equal(new[] { "Mu", "Alpha", "Zeta" }, order);
    }

    [Fact]
    public void ToggleFavorite_AdoptsUnknownServer_ThenFlips()
    {
        var store = NewStore();

        Assert.True(store.ToggleFavorite(2019));      // adopt + pin
        Assert.True(store.IsFavorite(2019));
        Assert.Single(store.GetAllServers());

        Assert.False(store.ToggleFavorite(2019));     // unpin the same entry (not a second one)
        Assert.False(store.IsFavorite(2019));
        Assert.Single(store.GetAllServers());
    }

    [Fact]
    public void ToggleFavorite_FindsAnEarlierVersionsEntry_WhateverTheCaseOfItsName()
    {
        var store = NewStore();
        store.AddServer(
            new ViewerServerEntry { ServerName = "SQL2022", DisplayName = "Prod", IsFavorite = true }, null, null);

        Assert.False(store.ToggleFavorite(2022, "sql2022"));   // it was starred, so the toggle unpins

        Assert.False(store.IsFavorite(2022, "sql2022"));
        Assert.False(store.IsFavorite("SQL2022"));
        Assert.Equal(2, store.GetAllServers().Count);          // the definition stays, plus the server's own entry
        Assert.NotNull(store.GetByServerName("SQL2022"));
        Assert.NotNull(store.GetByServerName(ViewerServerStore.FavoriteKey(2022)));
    }

    [Fact]
    public void UpdateServer_ReplacesById_AndPersists()
    {
        var store = NewStore();
        var entry = new ViewerServerEntry { ServerName = "A", DisplayName = "A" };
        store.AddServer(entry, null, null);

        entry.DisplayName = "Renamed";
        entry.MonthlyCostUsd = 99m;
        store.UpdateServer(entry);

        var reloaded = Assert.Single(NewStore().GetAllServers());
        Assert.Equal("Renamed", reloaded.DisplayName);
        Assert.Equal(99m, reloaded.MonthlyCostUsd);
    }

    [Fact]
    public void DeleteServer_RemovesEntry_AndDeletesSecret()
    {
        var store = NewStore();
        var entry = new ViewerServerEntry { ServerName = "A", DisplayName = "A", AuthenticationType = AuthenticationTypes.SqlServer };
        store.AddServer(entry, "sa", "pw");

        store.DeleteServer(entry.Id);

        Assert.Empty(NewStore().GetAllServers());
        Assert.Null(_secrets.Find(entry.Id));
    }

    [Fact]
    public void ImportServersFromFile_UpsertsByName_SkippingDuplicates()
    {
        /* Source registry written by another install. */
        var source = Path.Combine(Path.GetTempPath(), $"viewer-servers-src-{Guid.NewGuid():N}.json");
        var sourceStore = new ViewerServerStore(source, new FakeSecretStore());
        sourceStore.AddServer(new ViewerServerEntry { ServerName = "shared", DisplayName = "Shared" }, null, null);
        sourceStore.AddServer(new ViewerServerEntry { ServerName = "extra", DisplayName = "Extra" }, null, null);

        try
        {
            var store = NewStore();
            store.AddServer(new ViewerServerEntry { ServerName = "shared", DisplayName = "Existing" }, null, null);

            var (imported, skipped, _) = store.ImportServersFromFile(source);

            Assert.Equal(1, imported);   // "extra"
            Assert.Equal(1, skipped);    // "shared" already present
            Assert.Equal(2, store.GetAllServers().Count);
            Assert.NotNull(store.GetByServerName("extra"));
        }
        finally
        {
            try { File.Delete(source); } catch { /* best-effort */ }
        }
    }

    /// <summary>
    /// Imports from a registry file that <paramref name="fillSource"/> writes through a store of its own (another
    /// install's viewer-servers.json), then deletes the file.
    /// </summary>
    private static (int Imported, int Skipped) ImportFromRegistryHolding(
        ViewerServerStore target, Action<ViewerServerStore> fillSource)
    {
        var source = Path.Combine(Path.GetTempPath(), $"viewer-servers-src-{Guid.NewGuid():N}.json");
        try
        {
            fillSource(new ViewerServerStore(source, new FakeSecretStore()));
            var (imported, skipped, _) = target.ImportServersFromFile(source);
            return (imported, skipped);
        }
        finally
        {
            try { File.Delete(source); } catch { /* best-effort */ }
        }
    }

    [Fact]
    public void ImportServersFromFile_AFolderHoldingOnlyFavoriteKeys_ImportsNoServerDefinitions()
    {
        var store = NewStore();

        var (imported, skipped) = ImportFromRegistryHolding(store, source =>
        {
            source.SetFavorite(11, true);   // server-id:11 and server-id:12 are stars, not servers
            source.SetFavorite(12, true);
        });

        Assert.Equal(0, imported);
        Assert.Equal(0, skipped);
    }

    [Fact]
    public void ImportServersFromFile_AFavoriteKeyTheRegistryAlreadyHolds_IsNotCountedAsAnAlreadyConfiguredServer()
    {
        var store = NewStore();
        store.AddServer(new ViewerServerEntry { ServerName = "shared", DisplayName = "Existing" }, null, null);
        store.SetFavorite(11, true);

        var (imported, skipped) = ImportFromRegistryHolding(store, source =>
        {
            source.AddServer(new ViewerServerEntry { ServerName = "shared", DisplayName = "Shared" }, null, null);
            source.AddServer(new ViewerServerEntry { ServerName = "extra", DisplayName = "Extra" }, null, null);
            source.SetFavorite(11, true);
        });

        Assert.Equal(1, imported);   // "extra"
        Assert.Equal(1, skipped);    // "shared"; server-id:11 is a star, not a configured server
    }

    [Fact]
    public void ImportServersFromFile_FavoriteKeys_StillCarryTheirStarOver_ButNeverOverwriteWhatTheRegistryHolds()
    {
        var store = NewStore();
        store.SetFavorite(12, true);
        store.SetFavorite(12, false);   // the operator unpinned server 12 here

        ImportFromRegistryHolding(store, source =>
        {
            source.SetFavorite(11, true);
            source.SetFavorite(12, true);
        });

        Assert.True(store.IsFavorite(11));    // no entry here yet, so the star arrives
        Assert.False(store.IsFavorite(12));   // an entry that exists wins
        Assert.True(new ViewerServerStore(_path, _secrets).IsFavorite(11));   // and it was saved, not just held in memory
    }

    /// <summary>In-memory <see cref="IViewerServerSecretStore"/> so tests never touch Windows Credential Manager.</summary>
    private sealed class FakeSecretStore : IViewerServerSecretStore
    {
        private readonly Dictionary<string, (string Username, string Password)> _map = new();

        public void Save(string id, string username, string password) => _map[id] = (username, password);

        public (string Username, string Password)? Find(string id) =>
            _map.TryGetValue(id, out var v) ? v : null;

        public void Delete(string id) => _map.Remove(id);
    }

    /// <summary>#6352: an imported entry is a new registration, so a named-pipe or admin host is skipped.</summary>
    [Fact]
    public void ImportServersFromFile_SkipsAPipeOrAdminHost()
    {
        var source = Path.Combine(Path.GetTempPath(), $"viewer-servers-src-{Guid.NewGuid():N}.json");
        var sourceStore = new ViewerServerStore(source, new FakeSecretStore());
        sourceStore.AddServer(new ViewerServerEntry { ServerName = "np:pipe-host", DisplayName = "Pipe" }, null, null);
        sourceStore.AddServer(new ViewerServerEntry { ServerName = "admin:dac-host", DisplayName = "Dac" }, null, null);
        sourceStore.AddServer(new ViewerServerEntry { ServerName = "plain-host", DisplayName = "Plain" }, null, null);

        try
        {
            var store = NewStore();

            var counts = store.ImportServersFromFile(source);

            Assert.Equal((1, 0, 2), counts);   // refused, not "already configured" (#12973)
            Assert.Equal("plain-host", Assert.Single(store.GetAllServers()).ServerName);
        }
        finally
        {
            try { File.Delete(source); } catch { /* best-effort */ }
        }
    }

    /// <summary>#12973: a null row after a good one is refused and counted, and the good rows on both sides are saved.</summary>
    [Fact]
    public void ImportServersFromFile_ANullRow_IsRefusedAndCounted_AndItsNeighboursAreSaved()
    {
        var source = Path.Combine(Path.GetTempPath(), $"viewer-servers-src-{Guid.NewGuid():N}.json");
        File.WriteAllText(source, "[{\"ServerName\":\"first\"},null,{\"ServerName\":\"last\"}]");
        try
        {
            Assert.Equal((2, 0, 1), NewStore().ImportServersFromFile(source));

            Assert.Equal(new[] { "first", "last" }, NewStore().GetAllServers().Select(s => s.ServerName).Order(StringComparer.Ordinal));
        }
        finally
        {
            try { File.Delete(source); } catch { /* best-effort */ }
        }
    }

    /// <summary>#12973: when the registry cannot be saved, the import throws and no imported server or star stays in memory.</summary>
    [Fact]
    public void ImportServersFromFile_WhenTheSaveFails_LeavesTheRegistryInMemoryAsItWas()
    {
        var store = NewStore();
        store.AddServer(new ViewerServerEntry { ServerName = "existing", DisplayName = "Existing" }, null, null);

        /* Held open with no sharing, so the registry can be neither read nor replaced. */
        using (new FileStream(_path, FileMode.Open, FileAccess.ReadWrite, FileShare.None))
        {
            Assert.Throws<IOException>(() => ImportFromRegistryHolding(store, source =>
            {
                source.AddServer(new ViewerServerEntry { ServerName = "extra", DisplayName = "Extra" }, null, null);
                source.SetFavorite(11, true);
            }));
        }

        Assert.Equal("existing", Assert.Single(store.GetAllServers()).ServerName);
    }
}
