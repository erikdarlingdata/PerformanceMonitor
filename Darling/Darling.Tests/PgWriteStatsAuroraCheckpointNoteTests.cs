/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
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
/// #12148: an Aurora target's checkpointer view counts time, not write work, so its <c>get_pg_write_stats</c> reply says so in
/// <c>checkpoint_note</c> and does not word the checkpoint figures as a write-pressure signal. A stock PostgreSQL target's reply is unchanged.
/// The two targets are planted with the same rows, so the only difference between the replies is the registry's engine kind.
/// </summary>
[Collection("live-postgres")]
public sealed class PgWriteStatsAuroraCheckpointNoteTests
{
    private const string AuroraServerName = "pg-write-note-aurora";
    private static readonly int AuroraServerId = ServerIdHelper.GetDeterministicHashCode(AuroraServerName);
    private const string StockServerName = "pg-write-note-stock";
    private static readonly int StockServerId = ServerIdHelper.GetDeterministicHashCode(StockServerName);

    [Fact]
    public void TheNote_IsPlacedAfterTheCheckpointSyncTime_AndEveryOtherMemberStaysWhereItWas()
    {
        const string stockReply = "{\"server\":\"s\",\"checkpoint_write_time_ms\":2,\"checkpoint_sync_time_ms\":3,\"buffers_clean\":4,\"note\":\"n\"}";

        var withNote = DarlingMcpPgServerStateTools.WithCheckpointNote(stockReply);

        using var doc = JsonDocument.Parse(withNote);
        var keys = doc.RootElement.EnumerateObject().Select(p => p.Name).ToList();
        Assert.Equal(new[] { "server", "checkpoint_write_time_ms", "checkpoint_sync_time_ms", "checkpoint_note", "buffers_clean", "note" }, keys);
        Assert.Equal(DarlingMcpPgServerStateTools.AuroraCheckpointNote, doc.RootElement.GetProperty("checkpoint_note").GetString());
        Assert.Equal(3, doc.RootElement.GetProperty("checkpoint_sync_time_ms").GetInt32());
        Assert.Equal(4, doc.RootElement.GetProperty("buffers_clean").GetInt32());
    }

    [Fact]
    public async Task AnAuroraReply_CarriesTheCheckpointNote_BesideTheCheckpointFigures_AndAStockReplyDoesNot_AgainstDevPostgres()
    {
        await RunBothAsync((aurora, stock) =>
        {
            var auroraKeys = aurora.EnumerateObject().Select(p => p.Name).ToList();
            var stockKeys = stock.EnumerateObject().Select(p => p.Name).ToList();

            Assert.Equal(JsonValueKind.String, aurora.GetProperty("checkpoint_note").ValueKind);
            Assert.False(stock.TryGetProperty("checkpoint_note", out _));

            /* Beside the figures, and the only member the Aurora reply adds. */
            Assert.Equal("checkpoint_note", auroraKeys[auroraKeys.IndexOf("checkpoint_sync_time_ms") + 1]);
            Assert.Equal(stockKeys, auroraKeys.Where(k => k != "checkpoint_note").ToList());

            /* The note names the figures it speaks to, and no figure changes: the rows are what the target reported. */
            var note = aurora.GetProperty("checkpoint_note").GetString()!;
            foreach (var field in new[] { "checkpoints_timed", "checkpoint_write_time_ms", "checkpoint_sync_time_ms", "pct_checkpoints_requested" })
            {
                Assert.Contains(field, note, StringComparison.Ordinal);
            }

            foreach (var figure in new[] { "checkpoints_timed", "checkpoints_requested", "checkpoint_write_time_ms", "checkpoint_sync_time_ms", "buffers_written_checkpoint" })
            {
                Assert.Equal(stock.GetProperty(figure).GetRawText(), aurora.GetProperty(figure).GetRawText());
            }
        });
    }

    [Fact]
    public async Task AnAuroraReplysNote_DoesNotReadRequestedCheckpointsAsWriteVolume_AndAStockReplysNoteStillDoes_AgainstDevPostgres()
    {
        await RunBothAsync((aurora, stock) =>
        {
            /* max_wal_size is what the stock note blames a high requested share on. */
            Assert.Contains("max_wal_size", stock.GetProperty("note").GetString(), StringComparison.Ordinal);
            Assert.DoesNotContain("max_wal_size", aurora.GetProperty("note").GetString(), StringComparison.Ordinal);
        });
    }

    /* ───────────────────────── fixtures ───────────────────────── */

    /// <summary>Plants the same hour of one-minute rows for an Aurora and a stock target, reads both replies through the tool and hands over their roots.</summary>
    private static async Task RunBothAsync(Action<JsonElement, JsonElement> assertReplies)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the #12148 write-stats checkpoint note test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            var now = DateTime.UtcNow;
            var windowEnd = DateTime.SpecifyKind(new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute)), DateTimeKind.Unspecified).AddMinutes(-1);
            var seriesStart = windowEnd.AddHours(-1).AddMinutes(-1);

            await PgTargetFactCollectorTests.RegisterServerAsync(connection, AuroraServerId, AuroraServerName, MonitoredEngineKind.AuroraPostgres, 16, ct);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, StockServerId, StockServerName, MonitoredEngineKind.Postgres, 16, ct);
            await PlantHeartbeatSeriesAsync(connection, AuroraServerId, AuroraServerName, seriesStart, minutes: 61, ct);
            await PlantHeartbeatSeriesAsync(connection, StockServerId, StockServerName, seriesStart, minutes: 61, ct);

            var asOf = windowEnd.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture);
            using var aurora = JsonDocument.Parse(await DarlingMcpPgServerStateTools.GetPgWriteStats(postgres, AuroraServerName, 1, as_of: asOf));
            using var stock = JsonDocument.Parse(await DarlingMcpPgServerStateTools.GetPgWriteStats(postgres, StockServerName, 1, as_of: asOf));

            /* A tool error would parse as JSON too, so name the figures both replies must carry before comparing them. */
            Assert.True(aurora.RootElement.TryGetProperty("checkpoints_timed", out _), aurora.RootElement.GetRawText());
            Assert.True(stock.RootElement.TryGetProperty("checkpoints_timed", out _), stock.RootElement.GetRawText());

            assertReplies(aurora.RootElement, stock.RootElement);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// One-minute <c>pg_write_stats</c> rows from <paramref name="start"/> for <paramref name="minutes"/> (both ends inclusive) in the
    /// shape an Aurora checkpointer view reports: a timed checkpoint a minute, a millisecond of write and sync time a minute, no buffers and
    /// no WAL columns. No postmaster start is stamped, so no restart is read into the window.
    /// </summary>
    private static async Task PlantHeartbeatSeriesAsync(
        NpgsqlConnection connection, int serverId, string serverName, DateTime start, int minutes, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO pg_write_stats
    (collection_id, collection_time, server_id, server_name,
     num_timed, num_requested, num_done, checkpoint_write_time_ms, checkpoint_sync_time_ms, buffers_written_checkpoint, checkpointer_stats_reset,
     buffers_clean, maxwritten_clean, buffers_alloc, buffers_backend, buffers_backend_fsync, bgwriter_stats_reset,
     wal_records, wal_fpi, wal_bytes, wal_buffers_full, wal_write, wal_sync, wal_write_time_ms, wal_sync_time_ms, wal_stats_reset)
SELECT $1 + n, $2 + (n * interval '1 minute'), $3, $4,
       500 + n, 1000, 1500 + n, n * 1.0, n * 1.0, 0, NULL,
       0, 0, 0, NULL, NULL, NULL,
       NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
FROM generate_series(0, $5) AS n", connection) { CommandTimeout = 120 };
        command.Parameters.AddWithValue(CollectionIdGenerator.Next() + 4_000_000L);
        command.Parameters.AddWithValue(start);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(serverName);
        command.Parameters.AddWithValue(minutes);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var ids = $"{AuroraServerId}, {StockServerId}";
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM pg_write_stats WHERE server_id IN ({ids}); " +
            $"DELETE FROM servers WHERE server_id IN ({ids});", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
