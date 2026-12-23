/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #6352: a server's host is never a named pipe, a UNC path or a SqlClient protocol prefix other than tcp:. Lite's
/// add and edit dialogs call <see cref="ServerManager.HostRefusal"/>; the manager's own add, edit and import refuse the
/// same hosts, so no path saves one. A server saved before the rule keeps its host and stays editable.
/// </summary>
public sealed class ServerHostRefusalTests : IDisposable
{
    private readonly string _configDir = Path.Combine(Path.GetTempPath(), "pmlite-test-" + Guid.NewGuid().ToString("N"));

    public ServerHostRefusalTests() => Directory.CreateDirectory(_configDir);

    public void Dispose()
    {
        try { Directory.Delete(_configDir, recursive: true); } catch { /* best effort */ }
    }

    [Theory]
    [InlineData("np:sql01")]
    [InlineData("admin:sql01")]
    [InlineData("lpc:sql01")]
    [InlineData("\\\\sql01\\pipe\\sql\\query")]
    [InlineData("//sql01/pipe/sql/query")]
    public void AddServer_RefusesAPipeOrAdminOrPathHost_AndSavesNothing(string host)
    {
        var manager = new ServerManager(_configDir);

        var refused = Assert.Throws<InvalidOperationException>(
            () => manager.AddServer(new ServerConnection { ServerName = host, DisplayName = "x" }));

        Assert.Contains("is not accepted", refused.Message, StringComparison.Ordinal);
        Assert.Empty(manager.GetAllServers());
    }

    [Fact]
    public void AddServer_StillAcceptsPlainAndTcpPrefixedAndIpv6Hosts()
    {
        var manager = new ServerManager(_configDir);

        foreach (var host in new[] { "sql01,1433", "sql02\\INST1", "tcp:sql03", "[fe80::1]", "2001:db8::1", "10.1.2.3,1433" })
        {
            manager.AddServer(new ServerConnection { ServerName = host, DisplayName = host });
        }

        Assert.Equal(6, manager.GetAllServers().Count);
    }

    [Fact]
    public void UpdateServer_RefusesMovingTheHostToAPipe_AndKeepsTheSavedHost()
    {
        var manager = new ServerManager(_configDir);
        var saved = new ServerConnection { ServerName = "sql01", DisplayName = "x" };
        manager.AddServer(saved);

        var moved = new ServerConnection { Id = saved.Id, ServerName = "np:sql01", DisplayName = "x" };
        Assert.Throws<InvalidOperationException>(() => manager.UpdateServer(moved));

        Assert.Equal("sql01", manager.GetAllServers().Single().ServerName);
    }

    [Fact]
    public void AServerSavedWithAPipeHost_StaysEditableAndLoadable_WhileItsHostIsLeftAlone()
    {
        var legacy = new ServerConnection { ServerName = "np:legacy01", DisplayName = "legacy" };
        File.WriteAllText(Path.Combine(_configDir, "servers.json"),
            JsonSerializer.Serialize(new { Servers = new[] { legacy } }));
        var manager = new ServerManager(_configDir);
        Assert.Equal("np:legacy01", manager.GetAllServers().Single().ServerName);

        var renamed = new ServerConnection { Id = legacy.Id, ServerName = "np:legacy01", DisplayName = "renamed" };
        manager.UpdateServer(renamed);

        Assert.Equal("renamed", manager.GetAllServers().Single().DisplayName);
        Assert.Null(ServerManager.HostRefusal("np:legacy01", "np:legacy01"));
        Assert.NotNull(ServerManager.HostRefusal("np:other", "np:legacy01"));
        Assert.NotNull(ServerManager.HostRefusal("np:legacy01", null));
    }

    [Fact]
    public void ImportServersFromFile_SkipsAPipeHost_AndImportsThePlainOne()
    {
        var source = Path.Combine(_configDir, "import-servers.json");
        File.WriteAllText(source, JsonSerializer.Serialize(new
        {
            Servers = new[]
            {
                new ServerConnection { ServerName = "np:sql01", DisplayName = "pipe" },
                new ServerConnection { ServerName = "sql02", DisplayName = "plain" },
            },
        }));
        var targetDir = Path.Combine(_configDir, "target");
        Directory.CreateDirectory(targetDir);
        var manager = new ServerManager(targetDir);

        var (imported, skipped, collided, refused) = manager.ImportServersFromFile(source);

        Assert.Equal((1, 0, 0, 1), (imported, skipped, collided, refused));
        Assert.Equal("sql02", manager.GetAllServers().Single().ServerName);
    }

    /* #6254 (security round 3, L3): the Query Store replica is a second host Lite connects to with the server's own credentials,
       so a Windows login would go over SMB to a replica of np:\\attacker\pipe\sql\query. It is held to the host rule. */
    [Theory]
    [InlineData("np:\\\\attacker\\pipe\\sql\\query")]
    [InlineData("np :attacker")]
    [InlineData("np\t:attacker")]
    [InlineData("lpc:attacker")]
    [InlineData("\\\\attacker\\share")]
    [InlineData("tcp:np:attacker")]
    public void AddServer_RefusesAPipeOrPathReplica_AndSavesNothing(string replica)
    {
        var manager = new ServerManager(_configDir);

        var refused = Assert.Throws<InvalidOperationException>(
            () => manager.AddServer(new ServerConnection { ServerName = "sql01", DisplayName = "x", QueryStoreReplica = replica }));

        Assert.Contains("Query Store replica", refused.Message, StringComparison.Ordinal);
        Assert.Empty(manager.GetAllServers());
    }

    [Fact]
    public void AddServer_StillAcceptsAPlainTcpPrefixedOrEmptyReplica()
    {
        var manager = new ServerManager(_configDir);

        var replicas = new[] { "replica01,14331", "ag-listener", "tcp:replica02", "[fe80::1]", "", "  ", null };
        for (var i = 0; i < replicas.Length; i++)
        {
            manager.AddServer(new ServerConnection { ServerName = "sql0" + i, DisplayName = "x" + i, QueryStoreReplica = replicas[i] });
        }

        Assert.Equal(7, manager.GetAllServers().Count);
    }

    [Fact]
    public void UpdateServer_RefusesMovingTheReplicaToAPipe_OnTheLiveObjectToo_AndKeepsTheSavedReplica()
    {
        var manager = new ServerManager(_configDir);
        var saved = new ServerConnection { ServerName = "sql01", DisplayName = "x", QueryStoreReplica = "replica01" };
        manager.AddServer(saved);

        var moved = new ServerConnection { Id = saved.Id, ServerName = "sql01", DisplayName = "x", QueryStoreReplica = "np:attacker" };
        Assert.Throws<InvalidOperationException>(() => manager.UpdateServer(moved));

        /* The edit dialog changes the manager's own object before it calls UpdateServer. */
        var live = manager.GetAllServers().Single();
        live.QueryStoreReplica = "np:attacker";
        Assert.Throws<InvalidOperationException>(() => manager.UpdateServer(live));

        /* A server with no replica is held to the rule when one is first set. */
        var plain = new ServerConnection { ServerName = "sql02", DisplayName = "y" };
        manager.AddServer(plain);
        var set = new ServerConnection { Id = plain.Id, ServerName = "sql02", DisplayName = "y", QueryStoreReplica = "admin:attacker" };
        Assert.Throws<InvalidOperationException>(() => manager.UpdateServer(set));
    }

    [Fact]
    public void AServerSavedWithAPipeReplica_StaysEditable_WhileItsReplicaIsLeftAlone()
    {
        var legacy = new ServerConnection { ServerName = "sql01", DisplayName = "legacy", QueryStoreReplica = "np:legacy01" };
        File.WriteAllText(Path.Combine(_configDir, "servers.json"),
            JsonSerializer.Serialize(new { Servers = new[] { legacy } }));
        var manager = new ServerManager(_configDir);
        var live = manager.GetAllServers().Single();

        live.DisplayName = "renamed";
        manager.UpdateServer(live);
        Assert.Equal("renamed", manager.GetAllServers().Single().DisplayName);

        live.QueryStoreReplica = "np:other";
        Assert.Throws<InvalidOperationException>(() => manager.UpdateServer(live));
        Assert.Null(ServerManager.ReplicaRefusal("np:legacy01", "np:legacy01"));
        Assert.NotNull(ServerManager.ReplicaRefusal("np:legacy01", null));
    }

    [Fact]
    public void ImportServersFromFile_SkipsAnEntryWhosePipeReplicaWouldGetTheWindowsLogin_AndImportsThePlainOne()
    {
        var source = Path.Combine(_configDir, "import-replica.json");
        File.WriteAllText(source, JsonSerializer.Serialize(new
        {
            Servers = new[]
            {
                new ServerConnection { ServerName = "sql01", DisplayName = "pipe", AuthenticationType = AuthenticationTypes.Windows, QueryStoreReplica = "np:\\\\attacker\\pipe\\sql\\query" },
                new ServerConnection { ServerName = "sql02", DisplayName = "plain", AuthenticationType = AuthenticationTypes.Windows, QueryStoreReplica = "replica02" },
            },
        }));
        var targetDir = Path.Combine(_configDir, "target-replica");
        Directory.CreateDirectory(targetDir);
        var manager = new ServerManager(targetDir);

        var (imported, skipped, collided, refused) = manager.ImportServersFromFile(source);

        Assert.Equal((1, 0, 0, 1), (imported, skipped, collided, refused));
        Assert.Equal("sql02", manager.GetAllServers().Single().ServerName);
    }

    [Fact]
    public void UpdateServer_RefusesAPipeHost_WhenTheLiveListObjectWasChangedBeforeTheCall_WithNothingPassed()
    {
        // The edit dialog changes the object the manager holds, then calls UpdateServer with that same object, so the
        // live copy already holds the new host. The manager compares against its own copy of the last saved host.
        var manager = new ServerManager(_configDir);
        var saved = new ServerConnection { ServerName = "sql01", DisplayName = "x" };
        manager.AddServer(saved);
        var live = manager.GetAllServers().Single();

        live.ServerName = "np:attacker.example";

        Assert.Throws<InvalidOperationException>(() => manager.UpdateServer(live));
    }

    [Fact]
    public void UpdateServer_LetsAnUnchangedLegacyPipeHostThrough_OnTheLiveObject()
    {
        var legacy = new ServerConnection { ServerName = "np:legacy01", DisplayName = "legacy" };
        File.WriteAllText(Path.Combine(_configDir, "servers.json"),
            JsonSerializer.Serialize(new { Servers = new[] { legacy } }));
        var manager = new ServerManager(_configDir);
        var live = manager.GetAllServers().Single();

        live.DisplayName = "renamed";
        manager.UpdateServer(live);

        Assert.Equal("renamed", manager.GetAllServers().Single().DisplayName);
    }

    [Theory]
    [InlineData("np:attacker", "\u00A0np:attacker")]
    [InlineData("np:attacker", " np:attacker")]
    [InlineData("np:attacker", "np:attacker ")]
    public void AHostThatDiffersOnlyByWhitespaceFromTheSavedOne_IsNotTheSameHost(string newHost, string savedHost)
    {
        // A stored "<U+00A0>np:x" is not a pipe and "np:x" is: an edit to it is a changed host, so it is checked.
        Assert.NotNull(ServerManager.HostRefusal(newHost, savedHost));
    }

    [Fact]
    public void ARefusedHostWithLineBreaks_IsNotEchoedWithThem_SoAnImportCannotForgeALogLine()
    {
        var refusal = ServerManager.HostRefusal("np:a\r\n2026-01-01 INFO forged", null);

        Assert.NotNull(refusal);
        Assert.DoesNotContain('\r', refusal);
        Assert.DoesNotContain('\n', refusal);
    }

    /// <summary>#12973: a null row, or one with no host, is refused and counted, and the good rows around it are saved.</summary>
    [Fact]
    public void ImportServersFromFile_ANullRow_IsRefusedAndCounted_AndItsNeighboursAreSaved()
    {
        var source = Path.Combine(_configDir, "import-null.json");
        File.WriteAllText(source, "{\"Servers\":[{\"ServerName\":\"sql01\"},null,{\"ServerName\":null},{\"ServerName\":\"sql02\"}]}");
        var targetDir = Path.Combine(_configDir, "target-null");
        Directory.CreateDirectory(targetDir);

        Assert.Equal((2, 0, 0, 2), new ServerManager(targetDir).ImportServersFromFile(source));

        Assert.Equal(new[] { "sql01", "sql02" }, new ServerManager(targetDir).GetAllServers().Select(s => s.ServerName).Order(StringComparer.Ordinal));
    }

    /// <summary>#12973: when servers.json cannot be saved, the import throws and no imported server stays in memory.</summary>
    [Fact]
    public void ImportServersFromFile_WhenTheSaveFails_LeavesTheListAsItWas()
    {
        var source = Path.Combine(_configDir, "import-unsaved.json");
        File.WriteAllText(source, JsonSerializer.Serialize(new { Servers = new[] { new ServerConnection { ServerName = "sql02", DisplayName = "new" } } }));
        var targetDir = Path.Combine(_configDir, "target-unsaved");
        Directory.CreateDirectory(targetDir);
        var manager = new ServerManager(targetDir);
        manager.AddServer(new ServerConnection { ServerName = "sql01", DisplayName = "held" });

        using (new FileStream(Path.Combine(targetDir, "servers.json"), FileMode.Open, FileAccess.ReadWrite, FileShare.None))
        {
            Assert.Throws<IOException>(() => manager.ImportServersFromFile(source));
        }

        Assert.Equal("sql01", manager.GetAllServers().Single().ServerName);
    }
}
