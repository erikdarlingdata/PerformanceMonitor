/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */
/// <summary>
/// #12597: the server list is imported from darling.json once per store. These tests start the store the way the service does
/// (<see cref="StoreConfigProvider.SeedIfEmptyAsync"/>, then the first view) and count what a start would monitor.
/// </summary>
public sealed class StoreSeedOnceLiveTests
{
    private const string FileJson = """{"servers":[{"name":"once-sql-01","host":"once-sql-01.example.test"},{"name":"once-sql-02","host":"once-sql-02.example.test"}]}""";

    private static async Task ExecAsync(NpgsqlDataSource owner, string sql, CancellationToken ct)
    {
        await using var command = owner.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> RegisteredAsync(NpgsqlDataSource owner, CancellationToken ct)
    {
        await using var command = owner.CreateCommand("SELECT count(*) FROM config_monitored_servers");
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    /// <summary>A start seeds the store and loads it; returns how many servers that start would monitor.</summary>
    private static async Task<int> StartAsync(NpgsqlDataSource owner, CancellationToken ct)
    {
        var config = DarlingConfig.Parse(FileJson);
        var provider = new StoreConfigProvider(owner);
        await provider.SeedIfEmptyAsync(config, ct);
        var view = await provider.LoadViewAsync(config, ct);
        Assert.NotNull(view);
        return view!.StartupServers(config.Servers).Count;
    }

    [Fact]
    public async Task RemovingEveryServer_IsNotUndoneByTheNextStart()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratchStore, owner, _) = await ServerAddViewerRoleLiveTests.OpenAsync(ct);
        await using var scratchHolder = scratchStore;
        await using var ownerHolder = owner;

        Assert.Equal(2, await StartAsync(owner, ct));
        await ExecAsync(owner, "DELETE FROM config_monitored_servers", ct);

        Assert.Equal(0, await StartAsync(owner, ct));
        Assert.Equal(0, await RegisteredAsync(owner, ct));
    }

    [Fact]
    public async Task AFailedImport_RunsAgainOnALaterStart()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratchStore, owner, _) = await ServerAddViewerRoleLiveTests.OpenAsync(ct);
        await using var scratchHolder = scratchStore;
        await using var ownerHolder = owner;

        await ExecAsync(owner, "ALTER TABLE config.config_monitored_servers ADD CONSTRAINT refuse_import_12597 CHECK (name <> 'once-sql-02')", ct);
        /* Nothing is registered, and the start still monitors the file's servers. */
        Assert.Equal(2, await StartAsync(owner, ct));
        Assert.Equal(0, await RegisteredAsync(owner, ct));

        await ExecAsync(owner, "ALTER TABLE config.config_monitored_servers DROP CONSTRAINT refuse_import_12597", ct);

        Assert.Equal(2, await StartAsync(owner, ct));
        Assert.Equal(2, await RegisteredAsync(owner, ct));
    }
}
