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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12416: <c>get_pg_write_stats</c> says why the <c>wal_*</c> columns are NULL. Aurora has its own reason, and a stock server below
/// PostgreSQL 14 has no <c>pg_stat_wal</c> either, so its reply names that major. A server at 14 or later, or one whose major the registry does
/// not carry, makes no claim. Every target is planted with the same rows, so the only difference between the replies is the registry's facts.
/// </summary>
[Collection("live-postgres")]
public sealed class PgWriteStatsWalAvailabilityTests
{
    private const string NamePrefix = "pg-wal-avail-";

    private readonly record struct Target(string Name, string? EngineKind, int? Major);

    [Fact]
    public async Task AStockServerBelow14_SaysItHasNoWalView_AndNamesItsMajor_AgainstDevPostgres()
    {
        var replies = await ReadAsync(new Target("stock12", MonitoredEngineKind.Postgres, 12));

        var reason = AvailabilityOf(replies["stock12"]);
        Assert.StartsWith("not_collected", reason, StringComparison.Ordinal);
        Assert.Contains("12", reason, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AnAuroraServer_KeepsItsOwnReason_WhateverItsMajor_AgainstDevPostgres()
    {
        var replies = await ReadAsync(
            new Target("aurora16", MonitoredEngineKind.AuroraPostgres, 16),
            new Target("aurora12", MonitoredEngineKind.AuroraPostgres, 12));

        var current = AvailabilityOf(replies["aurora16"]);
        Assert.StartsWith("not_collected", current, StringComparison.Ordinal);
        Assert.Contains("Aurora", current, StringComparison.Ordinal);

        /* An Aurora server on a major below 14 is told the Aurora reason too: it is the engine, not the version, that has no pg_stat_wal. */
        Assert.Equal(current, AvailabilityOf(replies["aurora12"]));
    }

    [Fact]
    public async Task AStockServerAt14OrLater_HasNoWalAvailability_AgainstDevPostgres()
    {
        var replies = await ReadAsync(
            new Target("stock14", MonitoredEngineKind.Postgres, 14),
            new Target("stock17", MonitoredEngineKind.Postgres, 17));

        Assert.Null(AvailabilityOf(replies["stock14"]));
        Assert.Null(AvailabilityOf(replies["stock17"]));
    }

    [Fact]
    public async Task AServerWhoseMajorIsUnknown_HasNoWalAvailability_AgainstDevPostgres()
    {
        var replies = await ReadAsync(
            new Target("stockunknown", MonitoredEngineKind.Postgres, null),
            new Target("kindunknown", null, null));

        Assert.Null(AvailabilityOf(replies["stockunknown"]));
        Assert.Null(AvailabilityOf(replies["kindunknown"]));
    }

    /* ───────────────────────── fixtures ───────────────────────── */

    /// <summary>The reply's <c>wal_availability</c>, or null when the member is absent or null.</summary>
    private static string? AvailabilityOf(JsonElement reply) =>
        reply.TryGetProperty("wal_availability", out var member) && member.ValueKind == JsonValueKind.String ? member.GetString() : null;

    /// <summary>
    /// Registers each target, plants the same hour of one-minute rows for it, reads its <c>get_pg_write_stats</c> reply and hands the replies
    /// over by name. A tool error would parse as JSON too, so each reply must carry the checkpoint figures before it is handed over.
    /// </summary>
    private static async Task<Dictionary<string, JsonElement>> ReadAsync(params Target[] targets)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the #12416 write-stats WAL availability test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, targets, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);

        var replies = new Dictionary<string, JsonElement>();
        var bodySucceeded = false;
        try
        {
            var now = DateTime.UtcNow;
            var windowEnd = DateTime.SpecifyKind(new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute)), DateTimeKind.Unspecified).AddMinutes(-1);
            var seriesStart = windowEnd.AddHours(-1).AddMinutes(-1);
            var asOf = windowEnd.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture);

            foreach (var target in targets)
            {
                var serverName = NamePrefix + target.Name;
                var serverId = ServerIdHelper.GetDeterministicHashCode(serverName);
                await PgTargetFactCollectorTests.RegisterServerAsync(connection, serverId, serverName, target.EngineKind, target.Major, ct);
                await PlantSeriesAsync(connection, serverId, serverName, seriesStart, minutes: 61, ct);

                using var doc = JsonDocument.Parse(await DarlingMcpPgServerStateTools.GetPgWriteStats(postgres, serverName, 1, as_of: asOf));
                Assert.True(doc.RootElement.TryGetProperty("checkpoints_timed", out _), doc.RootElement.GetRawText());
                replies[target.Name] = doc.RootElement.Clone();
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, targets, cleanupCt));
        }

        return replies;
    }

    /// <summary>
    /// One-minute <c>pg_write_stats</c> rows from <paramref name="start"/> for <paramref name="minutes"/> (both ends inclusive): a timed checkpoint a
    /// minute, and no WAL columns, which is how a target with no <c>pg_stat_wal</c> reports.
    /// </summary>
    private static async Task PlantSeriesAsync(
        NpgsqlConnection connection, int serverId, string serverName, DateTime start, int minutes, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO pg_write_stats
    (collection_id, collection_time, server_id, server_name,
     num_timed, num_requested, num_done, checkpoint_write_time_ms, checkpoint_sync_time_ms, buffers_written_checkpoint, checkpointer_stats_reset,
     buffers_clean, maxwritten_clean, buffers_alloc, buffers_backend, buffers_backend_fsync, bgwriter_stats_reset,
     wal_records, wal_fpi, wal_bytes, wal_buffers_full, wal_write, wal_sync, wal_write_time_ms, wal_sync_time_ms, wal_stats_reset,
     postmaster_start_time)
SELECT $1 + n, $2 + (n * interval '1 minute'), $3, $4,
       500 + n, 1000, 1500 + n, n * 1.0, n * 1.0, 0, NULL,
       0, 0, 0, NULL, NULL, NULL,
       NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
       NULL
FROM generate_series(0, $5) AS n", connection) { CommandTimeout = 120 };
        command.Parameters.AddWithValue(CollectionIdGenerator.Next() + 4_000_000L);
        command.Parameters.AddWithValue(start);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(serverName);
        command.Parameters.AddWithValue(minutes);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, IEnumerable<Target> targets, CancellationToken ct)
    {
        var ids = string.Join(", ", targets.Select(t => ServerIdHelper.GetDeterministicHashCode(NamePrefix + t.Name)));
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM pg_write_stats WHERE server_id IN ({ids}); " +
            $"DELETE FROM servers WHERE server_id IN ({ids});", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
