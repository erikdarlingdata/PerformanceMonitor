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
/// The two targets are planted with the same checkpoint rows, and only the stock target carries WAL counters, so the replies differ by the registry's engine kind and by that WAL column set.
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
        Assert.Equal(PgWriteStatsText.AuroraCheckpointNote, doc.RootElement.GetProperty("checkpoint_note").GetString());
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

            /* No figure changes: the rows are what the target reported. */
            foreach (var figure in new[] { "checkpoints_timed", "checkpoints_requested", "checkpoint_write_time_ms", "checkpoint_sync_time_ms", "buffers_written_checkpoint" })
            {
                Assert.Equal(stock.GetProperty(figure).GetRawText(), aurora.GetProperty(figure).GetRawText());
            }
        });
    }

    [Fact]
    public async Task AnAuroraReplyNote_DoesNotOpenWithTheStockNotesFirstSentence_AgainstDevPostgres()
    {
        await RunBothAsync((aurora, stock) =>
        {
            /* The stock note opens with the sentence that reads a high requested share as write volume. The Aurora note for the same figures does not repeat it. */
            var stockNote = stock.GetProperty("note").GetString()!;
            var firstSentenceEnd = stockNote.IndexOf(". ", StringComparison.Ordinal);
            Assert.True(firstSentenceEnd > 0, stockNote);
            var stockFirstSentence = stockNote[..(firstSentenceEnd + 2)];

            Assert.False(aurora.GetProperty("note").GetString()!.StartsWith(stockFirstSentence, StringComparison.Ordinal));
        });
    }

    [Fact]
    public async Task AnAuroraReplyRestartNote_DoesNotEndWithTheStockNotesLastSentence_AgainstDevPostgres()
    {
        await RunBothAsync((aurora, stock) =>
        {
            Assert.True(aurora.GetProperty("postmaster_restarted").GetBoolean());
            Assert.True(stock.GetProperty("postmaster_restarted").GetBoolean());

            /* With a restart in the window the stock note ends on a sentence that points at the WAL figures, which an Aurora reply does not carry. */
            var stockNote = stock.GetProperty("note").GetString()!;
            var lastSentenceStart = stockNote.LastIndexOf(". ", StringComparison.Ordinal);
            Assert.True(lastSentenceStart > 0, stockNote);
            var stockLastSentence = stockNote[(lastSentenceStart + 2)..];

            Assert.False(aurora.GetProperty("note").GetString()!.EndsWith(stockLastSentence, StringComparison.Ordinal));
        }, withRestart: true);
    }

    [Fact]
    public async Task AnAuroraReplyRestartNote_DoesNotSendTheReaderToALaterWindow_AsTheStockNoteDoes_AgainstDevPostgres()
    {
        await RunBothAsync((aurora, stock) =>
        {
            Assert.True(aurora.GetProperty("postmaster_restarted").GetBoolean());
            Assert.True(stock.GetProperty("postmaster_restarted").GetBoolean());

            /* The stock restart note's last but one sentence tells the reader to start the window after the restart to see the null figures. On Aurora no checkpoint
               figure is a write signal, so the Aurora note does not send the reader after them. The sentence is cut from the stock note, not retyped here. */
            var stockNote = stock.GetProperty("note").GetString()!;
            var lastSentenceStart = stockNote.LastIndexOf(". ", StringComparison.Ordinal);
            Assert.True(lastSentenceStart > 0, stockNote);
            var previousSentenceStart = stockNote.LastIndexOf(". ", lastSentenceStart - 1, StringComparison.Ordinal);
            Assert.True(previousSentenceStart > 0, stockNote);
            var stockLastButOneSentence = stockNote[(previousSentenceStart + 2)..(lastSentenceStart + 2)];
            Assert.False(string.IsNullOrWhiteSpace(stockLastButOneSentence), stockNote);

            Assert.DoesNotContain(stockLastButOneSentence, aurora.GetProperty("note").GetString()!, StringComparison.Ordinal);
        }, withRestart: true);
    }

    /* ───────────────────────── fixtures ───────────────────────── */

    /// <summary>
    /// Plants an hour of one-minute rows for an Aurora and a stock target (the stock rows also carry WAL counters), reads both replies through the tool and hands over their roots.
    /// <paramref name="withRestart"/> makes both series carry a postmaster restart half way through the window.
    /// </summary>
    private static async Task RunBothAsync(Action<JsonElement, JsonElement> assertReplies, bool withRestart = false)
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
            var restartAtMinute = withRestart ? 30 : -1;
            await PlantHeartbeatSeriesAsync(connection, AuroraServerId, AuroraServerName, seriesStart, minutes: 61, restartAtMinute, withWal: false, ct);
            await PlantHeartbeatSeriesAsync(connection, StockServerId, StockServerName, seriesStart, minutes: 61, restartAtMinute, withWal: true, ct);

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
    /// NULL WAL columns, unless <paramref name="withWal"/> plants rising WAL counters as a stock server carries. <paramref name="restartAtMinute"/> below 0 stamps no postmaster start, so no restart is read into the window. From 0 up, the rows from that minute on
    /// carry a postmaster start later than the rows before it, which is a restart between the two.
    /// </summary>
    private static async Task PlantHeartbeatSeriesAsync(
        NpgsqlConnection connection, int serverId, string serverName, DateTime start, int minutes, int restartAtMinute, bool withWal, CancellationToken ct)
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
       CASE WHEN $9 THEN n * 10 END, CASE WHEN $9 THEN n END, CASE WHEN $9 THEN n * 1000.0 END, NULL, NULL, NULL, NULL, NULL, NULL,
       CASE WHEN $6 < 0 THEN NULL WHEN n >= $6 THEN $8 ELSE $7 END
FROM generate_series(0, $5) AS n", connection) { CommandTimeout = 120 };
        command.Parameters.AddWithValue(CollectionIdGenerator.Next() + 4_000_000L);
        command.Parameters.AddWithValue(start);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(serverName);
        command.Parameters.AddWithValue(minutes);
        command.Parameters.AddWithValue(restartAtMinute);
        command.Parameters.AddWithValue(start.AddDays(-3));
        command.Parameters.AddWithValue(start.AddMinutes(restartAtMinute).AddSeconds(-30));
        command.Parameters.AddWithValue(withWal);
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
