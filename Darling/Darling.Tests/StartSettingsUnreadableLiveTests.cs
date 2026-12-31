/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */
/// <summary>
/// #13427: which server list a start uses when its first read of the settings fails. darling.json still names a server that was
/// removed in the product.
/// </summary>
public sealed class StartSettingsUnreadableLiveTests
{
    private const string FileJson = """{"servers":[{"name":"start-sql-01","host":"start-sql-01.example.test"},{"name":"start-sql-02","host":"start-sql-02.example.test"}]}""";

    private const string HideNotification = "ALTER TABLE config.config_notification RENAME TO config_notification_held";
    private const string ShowNotification = "ALTER TABLE config.config_notification_held RENAME TO config_notification";

    /* A view in the table's place whose one row fails with a division by zero, so the import record cannot be read either. */
    private const string BreakService =
        "ALTER TABLE config.config_service RENAME TO config_service_held; " +
        "CREATE VIEW config.config_service AS SELECT * FROM config.config_service_held WHERE 1 / (id * 0) = 1";
    private const string RepairService =
        "DROP VIEW config.config_service; ALTER TABLE config.config_service_held RENAME TO config_service";

    private static async Task ExecAsync(NpgsqlDataSource owner, string sql, CancellationToken ct)
    {
        await using var command = owner.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(ct);
    }

    [Theory]
    [InlineData(HideNotification, ShowNotification)]
    [InlineData(BreakService, RepairService)]
    public async Task UnreadableSettings_HoldTheStart_UntilTheStoresOwnListIsRead(string breakSql, string repairSql)
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratchStore, owner, _) = await ServerAddViewerRoleLiveTests.OpenAsync(ct);
        await using var scratchHolder = scratchStore;
        await using var ownerHolder = owner;

        var config = DarlingConfig.Parse(FileJson);
        await new StoreConfigProvider(owner).SeedIfEmptyAsync(config, ct);
        await ExecAsync(owner, "DELETE FROM config.config_monitored_servers WHERE name = 'start-sql-02'", ct);
        await ExecAsync(owner, breakSql, ct);

        var log = new CapturingTestLogger();
        var start = new StoreConfigProvider(owner, log).LoadStartupViewAsync(config, TimeSpan.FromMilliseconds(20), null, ct);
        await TestWait.UntilAsync(
            () => start.IsCompleted || log.CountAtLevel(LogLevel.Debug) >= 4, "several failed reads of the settings", TimeSpan.FromSeconds(60), ct);
        Assert.False(start.IsCompleted, "the start went on without the store's settings");

        /* The failed read's own warning and the one that says the start waits, however many tries there were. */
        Assert.Equal(2, log.CountAtLevel(LogLevel.Warning));

        await ExecAsync(owner, repairSql, ct);
        var view = await start.WaitAsync(TimeSpan.FromSeconds(60), ct);

        Assert.NotNull(view);
        Assert.Equal("start-sql-01", Assert.Single(view!.StartupServers(config.Servers)).Name);
    }

    [Theory]
    [InlineData("DELETE FROM config.config_service")]
    [InlineData("DROP TABLE config.config_service CASCADE")]
    public async Task AnImportKnownNotToBeFinished_StartsFromTheFile_WithNoWait(string unfinishedSql)
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratchStore, owner, _) = await ServerAddViewerRoleLiveTests.OpenAsync(ct);
        await using var scratchHolder = scratchStore;
        await using var ownerHolder = owner;

        await ExecAsync(owner, HideNotification, ct);
        await ExecAsync(owner, unfinishedSql, ct);

        var view = await new StoreConfigProvider(owner)
            .LoadStartupViewAsync(DarlingConfig.Parse(FileJson), TimeSpan.FromHours(1), null, ct).WaitAsync(TimeSpan.FromSeconds(60), ct);

        /* No view: the worker keeps darling.json's list. */
        Assert.Null(view);
    }
}
