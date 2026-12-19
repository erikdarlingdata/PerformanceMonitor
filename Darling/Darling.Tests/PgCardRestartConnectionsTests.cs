/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12094 and #12095: a PostgreSQL target's fleet card carries its backend count against max_connections, its uptime and the settings
/// waiting for a restart, in place of the worker-thread block it never had. A SQL Server card is unchanged, and the pending-restart
/// analysis result names the settings with the value each is running now.
/// </summary>
public sealed class PgCardRestartConnectionsTests
{
    private static readonly DateTime Now = new(2026, 12, 19, 12, 0, 0, DateTimeKind.Utc);

    private static FleetServerCard Card(string? engineKind, DarlingPgInstanceReader.Row? pgInstance) =>
        DarlingFleetReader.BuildCard(
            new DarlingFleetReader.FleetServerRow(1, "srv-1", "srv-1", null, engineKind, false),
            default, default, default, default, default, default, default, default,
            Now.AddSeconds(-30), default, null, Now, TimeSpan.FromHours(1), DeadlockRateThresholds.Default,
            pgInstance: pgInstance);

    [Fact]
    public void PostgresCard_CarriesConnectionsUptimeAndPendingRestart()
    {
        var card = Card(MonitoredEngineKind.Postgres, new DarlingPgInstanceReader.Row(
            42, 200, 2, ["max_connections", "shared_buffers"], Now.AddDays(-3).AddHours(-4)));

        Assert.Equal(42, card.PgConnections);
        Assert.Equal(200, card.PgMaxConnections);
        Assert.Equal(21.0, card.PgConnectionPercent);
        Assert.Equal((3 * 24 + 4) * 3600L, card.PgUptimeSeconds);
        Assert.Equal(2, card.PgPendingRestartCount);
        Assert.Equal("2 settings are waiting for a restart: max_connections, shared_buffers", card.PgPendingRestartAdvisory);
    }

    [Fact]
    public void PostgresCard_WithNothingCollected_ReadsNullNeverZero_AndNoneNeverPendingIsNoAdvisory()
    {
        var empty = Card(MonitoredEngineKind.Postgres, null);
        Assert.Null(empty.PgConnections);
        Assert.Null(empty.PgConnectionPercent);
        Assert.Null(empty.PgUptimeSeconds);
        Assert.Null(empty.PgPendingRestartCount);
        Assert.Null(empty.PgPendingRestartAdvisory);

        var none = Card(MonitoredEngineKind.Postgres, new DarlingPgInstanceReader.Row(5, null, 0, [], null));
        Assert.Equal(0, none.PgPendingRestartCount);
        Assert.Null(none.PgPendingRestartAdvisory);
        Assert.Null(none.PgPendingRestartSettings);
        Assert.Null(none.PgConnectionPercent);
    }

    [Fact]
    public void SqlServerCard_IsUnchanged_NoPostgresFieldsInItsJson()
    {
        var card = Card(null, new DarlingPgInstanceReader.Row(42, 200, 2, ["shared_buffers"], Now.AddDays(-1)));
        var json = JsonSerializer.Serialize(card, DarlingFleetReader.JsonOptions);

        Assert.DoesNotContain("\"pg_", json, StringComparison.Ordinal);
        Assert.Contains("\"total_threads\"", json, StringComparison.Ordinal);
    }

    [Fact]
    public void PostgresCardJson_HasTheTilesAndKeepsTheThreadsBlockNull()
    {
        var card = Card(MonitoredEngineKind.Postgres, new DarlingPgInstanceReader.Row(7, 100, 1, ["wal_level"], Now.AddMinutes(-90)));
        using var doc = JsonDocument.Parse(JsonSerializer.Serialize(card, DarlingFleetReader.JsonOptions));

        Assert.Equal(7, doc.RootElement.GetProperty("pg_connections").GetInt64());
        Assert.Equal(7.0, doc.RootElement.GetProperty("pg_connection_percent").GetDouble());
        Assert.Equal(5400, doc.RootElement.GetProperty("pg_uptime_seconds").GetInt64());
        Assert.Equal("wal_level", Assert.Single(doc.RootElement.GetProperty("pg_pending_restart_settings").EnumerateArray()).GetString());
        Assert.Equal(JsonValueKind.Null, doc.RootElement.GetProperty("total_threads").ValueKind);
    }

    [Fact]
    public void Advisory_ListsFiveNamesThenCountsTheRest_AndSingularises()
    {
        string[] names = ["a", "b", "c", "d", "e", "f", "g"];
        Assert.Equal("7 settings are waiting for a restart: a, b, c, d, e and 2 more", DarlingPgInstanceReader.PendingRestartAdvisory(7, names));
        Assert.Equal("1 setting is waiting for a restart: a", DarlingPgInstanceReader.PendingRestartAdvisory(1, ["a"]));
        Assert.Null(DarlingPgInstanceReader.PendingRestartAdvisory(0, []));
        Assert.Null(DarlingPgInstanceReader.PendingRestartAdvisory(null, null));
        Assert.Null(DarlingPgInstanceReader.ConnectionPercent(10, 0));
        Assert.Equal("3d 4h", DarlingPgInstanceReader.UptimeText((3 * 24 + 4) * 3600L + 59));
        Assert.Equal("5h 7m", DarlingPgInstanceReader.UptimeText(5 * 3600L + 7 * 60));
        Assert.Equal("12m", DarlingPgInstanceReader.UptimeText(12 * 60L));
    }

    [Fact]
    public void PendingRestartFact_NamesTheSettingsWithTheirRunningValues()
    {
        Assert.Null(PgPendingRestartFinding.ToFact([], 9));

        var fact = PgPendingRestartFinding.ToFact(
        [
            new("shared_buffers", "16384", "8kB"),
            new("max_connections", "100", null),
            new("max_wal_size", "1024", "MB"),
            new("temp_buffers", "8192", "kB"),
            new("checkpoint_timeout", "300", "s"),
            new("wal_writer_delay", "200", "ms"),
        ], 9)!;

        Assert.Equal(PgTargetFactKeys.PendingRestart, fact.Key);
        Assert.Equal(6, fact.Value);
        Assert.Equal(
            "checkpoint_timeout running 5 min, max_connections running 100, max_wal_size running 1 GB, "
            + "shared_buffers running 128 MB, temp_buffers running 8 MB, wal_writer_delay running 200 ms",
            fact.ObjectName);
        Assert.Equal(PgTargetScorer.ConfigAdvisoryBase, PgTargetScorer.ScoreBase(fact), 6);
        Assert.True(PgTargetFactKeys.IsConfigAdvisoryRoot(PgTargetFactKeys.PendingRestart));

        var card = FactAdvice.Compose(PgTargetFactKeys.PendingRestart, new Dictionary<string, Fact> { [fact.Key] = fact });
        Assert.NotNull(card);
        Assert.Contains("6 settings are waiting for a restart", card!.Headline, StringComparison.Ordinal);
        Assert.Contains("max_connections running 100", card.Investigation, StringComparison.Ordinal);
    }
}

/// <summary>#12094, #12095 against the store: one statement gives the backend count at the newest instant, the newest snapshot's max_connections and pending settings, and the uptime.</summary>
[Collection("live-postgres")]
public sealed class PgCardRestartConnectionsLiveTests
{
    private const string Name = "pg-card-restart-live";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(Name);
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task TheReader_ReadsTheNewestInstant_AndTheNewestSnapshot()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live card test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, Name, ct);
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            var newest = now.AddMinutes(-1);
            var older = now.AddMinutes(-2);

            /* An older instant with a different count must not be summed into the newest one. */
            foreach (var (at, db, backends) in new[] { (older, "a", 90), (older, "b", 90), (newest, "a", 30), (newest, "b", 12) })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name,
    xact_commit, xact_rollback, blks_read, blks_hit, temp_files, temp_bytes, deadlocks, stats_reset, numbackends)
VALUES ($1, $2, $3, $4, $5, 0, 0, 0, 0, 0, 0, 0, NULL, $6)",
                    CollectionIdGenerator.Next(), at, ServerId, Name, db, backends);
            }

            /* The newest snapshot has shared_buffers pending and a session-scoped row that is not the server's. An older snapshot had nothing pending. */
            await SeedConfigAsync(connection, ct, now.AddHours(-3), "max_connections", "100", "postmaster", "configuration file", false);
            await SeedConfigAsync(connection, ct, now.AddHours(-3), "shared_buffers", "16384", "postmaster", "configuration file", false);
            await SeedConfigAsync(connection, ct, now.AddMinutes(-30), "max_connections", "200", "postmaster", "configuration file", false);
            await SeedConfigAsync(connection, ct, now.AddMinutes(-30), "shared_buffers", "16384", "postmaster", "configuration file", true);
            await SeedConfigAsync(connection, ct, now.AddMinutes(-30), "work_mem", "4096", "user", "client", true);

            var started = now.AddDays(-2);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO pg_write_stats (collection_id, collection_time, server_id, server_name, num_timed, num_requested, num_done, restartpoints_timed, restartpoints_req, restartpoints_done, checkpoint_write_time_ms, checkpoint_sync_time_ms, buffers_written_checkpoint, slru_written, checkpointer_stats_reset, buffers_clean, maxwritten_clean, buffers_alloc, buffers_backend, buffers_backend_fsync, bgwriter_stats_reset, wal_records, wal_fpi, wal_bytes, wal_buffers_full, wal_write, wal_sync, wal_write_time_ms, wal_sync_time_ms, wal_stats_reset, postmaster_start_time) VALUES ($1, $2, $3, $4, 1, 1, 1, 0, 0, 0, 10.0, 5.0, 100, 0, NULL, 10, 0, 100, 5, 0, NULL, 100, 5, 65536, 0, 10, 5, 1.0, 1.0, NULL, $5)",
                CollectionIdGenerator.Next(), now.AddMinutes(-1), ServerId, Name, started);

            var rows = await DarlingPgInstanceReader.ReadAsync(postgres, [ServerId], now, 30, ct);
            var row = rows[ServerId];

            Assert.Equal(42, row.Connections);
            Assert.Equal(200, row.MaxConnections);
            Assert.Equal(1, row.PendingRestartCount);
            Assert.Equal("shared_buffers", Assert.Single(row.PendingRestartSettings));
            Assert.Equal(started, row.PostmasterStartTime);

            /* The analysis statement reads the same newest snapshot. */
            await using var cmd = new NpgsqlCommand(PgTargetFactCollector.PgTargetPendingRestartSql, connection);
            cmd.Parameters.AddWithValue(ServerId);
            cmd.Parameters.AddWithValue(now);
            cmd.Parameters.AddWithValue(now.AddDays(-1));
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal("shared_buffers", reader.GetString(0));
            Assert.Equal("16384", reader.GetString(1));
            Assert.False(await reader.ReadAsync(ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, DeleteRowsAsync);
        }
    }

    private static Task SeedConfigAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime at, string name, string setting, string context, string source, bool pending) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_server_config
    (collection_id, collection_time, server_id, server_name, name, setting, unit, category, context, vartype,
     source, boot_val, reset_val, sourcefile, sourceline, pending_restart, short_desc)
VALUES ($1, $2, $3, $4, $5, $6, NULL, 'Test', $7, 'integer', $8, NULL, $6, NULL, 0, $9, NULL)",
            CollectionIdGenerator.Next(), at, ServerId, Name, name, setting, context, source, pending);

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var table in new[] { "pg_database_stats", "pg_server_config", "pg_write_stats" })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM {table} WHERE server_id = $1", ServerId);
        }

        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
    }
}
