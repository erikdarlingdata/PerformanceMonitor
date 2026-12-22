/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the fact mints its own scratch database through ScratchPostgres and never touches the shared one. */
/// <summary>
/// get_alert_settings reads two config tables, and both come from one snapshot (#3314): a commit that lands between the two
/// reads shows in neither half, so the settings are never a mix of before and after.
/// </summary>
public class AlertSettingsSnapshotLiveTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task ACommitBetweenTheTwoConfigReads_ShowsInNeitherHalf()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the settings snapshot read (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var writer = new NpgsqlConnection(scratch.ConnectionString);
        await writer.OpenAsync(ct);
        await PgMigrations.MigrateAsync(writer, ct);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bodySucceeded = false;
        try
        {
            await new StoreConfigProvider(dataSource).SeedIfEmptyAsync(new DarlingConfig(), ct);
            await ExecAsync(writer, "UPDATE config_alert_settings SET cooldown_minutes = 11 WHERE id = 1", ct);
            await ExecAsync(writer, "UPDATE config_notification SET email_cooldown_minutes = 12 WHERE id = 1", ct);

            /* The lock holds the second read back until the writer commits, so the commit lands between the two reads. */
            await using var transaction = await writer.BeginTransactionAsync(ct);
            await ExecAsync(writer, "LOCK TABLE config_notification IN ACCESS EXCLUSIVE MODE", ct);
            await ExecAsync(writer, "UPDATE config_alert_settings SET cooldown_minutes = 91 WHERE id = 1", ct);
            await ExecAsync(writer, "UPDATE config_notification SET email_cooldown_minutes = 92 WHERE id = 1", ct);

            var read = Task.Run(() => DarlingMcpAlertTools.GetAlertSettings(dataSource, cancellationToken: ct), ct);
            await using (var waiting = dataSource.CreateCommand(
                "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE relation = 'config_notification'::regclass "
                + "AND database = (SELECT oid FROM pg_database WHERE datname = current_database()) AND NOT granted)"))
            {
                while (!(bool)(await waiting.ExecuteScalarAsync(ct))!)
                {
                    Assert.False(read.IsCompleted, "the read finished without waiting on config_notification");
                    await Task.Delay(20, ct);
                }
            }

            await transaction.CommitAsync(ct);

            var payload = JsonNode.Parse(await read)!;
            Assert.Equal(
                (11, 12),
                (payload["cooldown_minutes"]!.GetValue<int>(), payload["delivery"]!["cooldown_minutes"]!.GetValue<int>()));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
