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
/// not carry, makes no claim. Every target is planted with the same checkpoint rows. A target's registry facts, whether it carries WAL counters
/// and whether its checkpointer counters were reset inside the window are what differ between the replies.
/// #12451: a restart note states the timed count only when the row carries it, and a row with no WAL values has no <c>wal_fpi</c> sentence.
/// </summary>
[Collection("live-postgres")]
public sealed class PgWriteStatsWalAvailabilityTests
{
    private const string NamePrefix = "pg-wal-avail-";

    /// <summary>
    /// <paramref name="WithWal"/> plants real WAL counters, otherwise the WAL columns are NULL as on a server with no <c>pg_stat_wal</c>.
    /// <paramref name="CheckpointerReset"/> moves <c>checkpointer_stats_reset</c> half way through the window, so the read returns a NULL <c>checkpoints_timed</c>.
    /// <paramref name="BlankFullPageImages"/> leaves <c>wal_fpi</c> NULL beside the other planted WAL counters (#12469).
    /// </summary>
    private readonly record struct Target(string Name, string? EngineKind, int? Major, bool WithWal = false, bool CheckpointerReset = false, bool BlankFullPageImages = false);

    [Fact]
    public async Task AStockServerBelow14_SaysItHasNoWalView_AndNamesItsMajor_AgainstDevPostgres()
    {
        var replies = await ReadAsync(new Target("stock12", MonitoredEngineKind.Postgres, 12));

        var reason = AvailabilityOf(replies["stock12"]);
        Assert.StartsWith("not_collected", reason, StringComparison.Ordinal);
        Assert.Contains("12", reason, StringComparison.Ordinal);

        /* The web panel shows only the text before the first ", ", so that clause names the missing view and the major on its own. */
        var cut = reason!.IndexOf(", ", StringComparison.Ordinal);
        Assert.True(cut > 0, reason);
        Assert.Contains("pg_stat_wal", reason[..cut], StringComparison.Ordinal);
        Assert.Contains("12", reason[..cut], StringComparison.Ordinal);
    }

    [Fact]
    public async Task AnAuroraServer_KeepsItsOwnReason_WhateverItsMajor_AgainstDevPostgres()
    {
        var replies = await ReadAsync(
            new Target("aurora16", MonitoredEngineKind.AuroraPostgres, 16),
            new Target("aurora12", MonitoredEngineKind.AuroraPostgres, 12),
            new Target("stock12", MonitoredEngineKind.Postgres, 12),
            new Target("kindunknown12", null, 12));

        var current = AvailabilityOf(replies["aurora16"]);
        Assert.StartsWith("not_collected", current, StringComparison.Ordinal);
        Assert.Contains("Aurora", current, StringComparison.Ordinal);
        Assert.Contains(PgWriteStatsText.AuroraStatementWalNote, current, StringComparison.Ordinal);
        Assert.Contains(PgWriteStatsText.AuroraStatementWalNote, NoteOf(replies["aurora16"]), StringComparison.Ordinal);

        /* An Aurora server on a major below 14 is told the Aurora reason and the Aurora note too: it is the engine, not the version, that has no pg_stat_wal. */
        Assert.Equal(current, AvailabilityOf(replies["aurora12"]));
        Assert.Equal(NoteOf(replies["aurora16"]), NoteOf(replies["aurora12"]));

        /* A target whose kind is unknown but whose major is below 14 is told the below-14 reason, the same as a stock server of that major. */
        var unknownKind = AvailabilityOf(replies["kindunknown12"]);
        Assert.StartsWith("not_collected", unknownKind, StringComparison.Ordinal);
        Assert.NotEqual(current, unknownKind);
        Assert.Equal(AvailabilityOf(replies["stock12"]), unknownKind);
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

    [Fact]
    public async Task ARegistryMajorBelow14_WithWalFiguresInTheRow_MakesNoClaim_AgainstDevPostgres()
    {
        /* A registry major that has not caught up with an upgrade sits beside real WAL figures: the reply does not say they are unavailable. */
        var replies = await ReadAsync(
            new Target("stock13wal", MonitoredEngineKind.Postgres, 13, WithWal: true),
            new Target("stock16wal", MonitoredEngineKind.Postgres, 16, WithWal: true));

        Assert.NotEqual(JsonValueKind.Null, replies["stock13wal"].GetProperty("wal_bytes").ValueKind);
        Assert.Null(AvailabilityOf(replies["stock13wal"]));
        Assert.Equal(NoteOf(replies["stock16wal"]), NoteOf(replies["stock13wal"]));
    }

    [Fact]
    public async Task ABelow14Note_DoesNotReadLikeTheNoteOfAServerWithWalFigures_AgainstDevPostgres()
    {
        /* 12 and 16 sit on the same side of the PostgreSQL 17 backend-counter change, so only the WAL clause can tell their notes apart. */
        var replies = await ReadAsync(
            new Target("stock12", MonitoredEngineKind.Postgres, 12),
            new Target("stock16wal", MonitoredEngineKind.Postgres, 16, WithWal: true));

        Assert.NotEqual(NoteOf(replies["stock16wal"]), NoteOf(replies["stock12"]));
    }

    [Fact]
    public async Task ABelow14RestartNote_DoesNotEndLikeTheNoteOfAServerWithWalFigures_AgainstDevPostgres()
    {
        var replies = await ReadWithRestartAsync(
            new Target("stock12", MonitoredEngineKind.Postgres, 12),
            new Target("stock16wal", MonitoredEngineKind.Postgres, 16, WithWal: true));

        Assert.True(replies["stock12"].GetProperty("postmaster_restarted").GetBoolean());
        Assert.True(replies["stock16wal"].GetProperty("postmaster_restarted").GetBoolean());

        /* The stock restart note ends on a sentence that points at the WAL figures, which a server below 14 does not carry. */
        Assert.NotEqual(LastSentenceOf(NoteOf(replies["stock16wal"])), LastSentenceOf(NoteOf(replies["stock12"])));
    }

    [Fact]
    public async Task ARestartNote_FollowsTheWalValuesOfTheRow_NotTheRegistryMajor_AgainstDevPostgres()
    {
        /* A 14+ server whose row carries NULL WAL columns is not told its WAL figures are stated. */
        var replies = await ReadWithRestartAsync(
            new Target("stock12", MonitoredEngineKind.Postgres, 12),
            new Target("stock16", MonitoredEngineKind.Postgres, 16),
            new Target("stock16wal", MonitoredEngineKind.Postgres, 16, WithWal: true));

        foreach (var name in new[] { "stock12", "stock16", "stock16wal" })
        {
            Assert.True(replies[name].GetProperty("postmaster_restarted").GetBoolean(), name);
        }

        var noWalBelow14 = LastSentenceOf(NoteOf(replies["stock12"]));
        Assert.Equal(noWalBelow14, LastSentenceOf(NoteOf(replies["stock16"])));
        Assert.NotEqual(noWalBelow14, LastSentenceOf(NoteOf(replies["stock16wal"])));
    }

    [Fact]
    public async Task ARestartNote_StatesTheTimedCountOnlyWhenTheRowCarriesIt_AgainstDevPostgres()
    {
        /* A checkpointer reset inside the window blanks checkpoints_timed, so a restart note that says the timed count is still stated would be wrong. */
        var replies = await ReadWithRestartAsync(
            new Target("stock16", MonitoredEngineKind.Postgres, 16),
            new Target("stock16reset", MonitoredEngineKind.Postgres, 16, CheckpointerReset: true),
            new Target("stock16walreset", MonitoredEngineKind.Postgres, 16, WithWal: true, CheckpointerReset: true),
            new Target("aurora16", MonitoredEngineKind.AuroraPostgres, 16),
            new Target("aurora16reset", MonitoredEngineKind.AuroraPostgres, 16, CheckpointerReset: true));

        foreach (var name in new[] { "stock16", "stock16reset", "stock16walreset", "aurora16", "aurora16reset" })
        {
            Assert.True(replies[name].GetProperty("postmaster_restarted").GetBoolean(), name);
        }

        Assert.NotEqual(JsonValueKind.Null, replies["stock16"].GetProperty("checkpoints_timed").ValueKind);
        Assert.Equal(JsonValueKind.Null, replies["stock16reset"].GetProperty("checkpoints_timed").ValueKind);
        Assert.Equal(JsonValueKind.Null, replies["stock16walreset"].GetProperty("checkpoints_timed").ValueKind);
        Assert.NotEqual(JsonValueKind.Null, replies["aurora16"].GetProperty("checkpoints_timed").ValueKind);
        Assert.Equal(JsonValueKind.Null, replies["aurora16reset"].GetProperty("checkpoints_timed").ValueKind);

        /* The sentence that states the timed count is the last one of the note of the target that carries it. */
        var timedStated = LastSentenceOf(NoteOf(replies["stock16"]));
        Assert.DoesNotContain(timedStated, NoteOf(replies["stock16reset"]), StringComparison.Ordinal);
        Assert.DoesNotContain(timedStated, NoteOf(replies["stock16walreset"]), StringComparison.Ordinal);

        /* An Aurora target states the timed count while its row carries it, and not once a checkpointer reset has blanked it. */
        Assert.Contains(timedStated, NoteOf(replies["aurora16"]), StringComparison.Ordinal);
        Assert.DoesNotContain(timedStated, NoteOf(replies["aurora16reset"]), StringComparison.Ordinal);

        /* The WAL figures are still stated for the target that carries them, so its note ends on a sentence the one without them does not. */
        Assert.NotEqual(LastSentenceOf(NoteOf(replies["stock16reset"])), LastSentenceOf(NoteOf(replies["stock16walreset"])));
    }

    [Fact]
    public async Task ARestartNote_WithWalFiguresAndABlankTimedCount_StatesTheWalFiguresAndNoTimedCount_AgainstDevPostgres()
    {
        var replies = await ReadWithRestartAsync(
            new Target("stock16walreset", MonitoredEngineKind.Postgres, 16, WithWal: true, CheckpointerReset: true),
            new Target("stock16wal", MonitoredEngineKind.Postgres, 16, WithWal: true),
            new Target("stock16reset", MonitoredEngineKind.Postgres, 16, CheckpointerReset: true));

        foreach (var name in new[] { "stock16walreset", "stock16wal", "stock16reset" })
        {
            Assert.True(replies[name].GetProperty("postmaster_restarted").GetBoolean(), name);
        }

        Assert.Equal(JsonValueKind.Null, replies["stock16walreset"].GetProperty("checkpoints_timed").ValueKind);
        Assert.NotEqual(JsonValueKind.Null, replies["stock16walreset"].GetProperty("wal_bytes").ValueKind);

        /* The row carries WAL figures and no timed count, so the note states the first and not the second. */
        var note = NoteOf(replies["stock16walreset"]);
        Assert.Contains("WAL figures", note, StringComparison.Ordinal);
        Assert.DoesNotContain("timed count", note, StringComparison.Ordinal);

        /* The same phrases follow the figures on the other rows: both carried, and neither carried. */
        Assert.Contains("WAL figures", NoteOf(replies["stock16wal"]), StringComparison.Ordinal);
        Assert.Contains("timed count", NoteOf(replies["stock16wal"]), StringComparison.Ordinal);
        Assert.DoesNotContain("WAL figures", NoteOf(replies["stock16reset"]), StringComparison.Ordinal);
        Assert.DoesNotContain("timed count", NoteOf(replies["stock16reset"]), StringComparison.Ordinal);
    }

    [Fact]
    public async Task ANoteWithNoRestart_HasNoFullPageImagesSentence_WhenTheRowCarriesNoWalValues_AgainstDevPostgres()
    {
        var replies = await ReadAsync(
            new Target("stock16", MonitoredEngineKind.Postgres, 16),
            new Target("stock16wal", MonitoredEngineKind.Postgres, 16, WithWal: true),
            new Target("stock16nofpi", MonitoredEngineKind.Postgres, 16, WithWal: true, BlankFullPageImages: true));

        foreach (var name in new[] { "stock16", "stock16wal", "stock16nofpi" })
        {
            Assert.False(replies[name].GetProperty("postmaster_restarted").GetBoolean(), name);
        }

        Assert.Null(AvailabilityOf(replies["stock16"]));
        Assert.Contains("wal_fpi", NoteOf(replies["stock16wal"]), StringComparison.Ordinal);
        Assert.DoesNotContain("wal_fpi", NoteOf(replies["stock16"]), StringComparison.Ordinal);

        /* A row with WAL records and bytes but no full-page images value makes no claim about full-page images. */
        Assert.NotEqual(JsonValueKind.Null, replies["stock16nofpi"].GetProperty("wal_bytes").ValueKind);
        Assert.Equal(JsonValueKind.Null, replies["stock16nofpi"].GetProperty("wal_fpi").ValueKind);
        Assert.NotEqual(JsonValueKind.Null, replies["stock16wal"].GetProperty("wal_fpi").ValueKind);
        Assert.DoesNotContain("wal_fpi", NoteOf(replies["stock16nofpi"]), StringComparison.Ordinal);
    }

    /* ───────────────────────── fixtures ───────────────────────── */

    private static string NoteOf(JsonElement reply) => reply.GetProperty("note").GetString()!;

    /// <summary>The text after the last ". " of <paramref name="note"/>.</summary>
    private static string LastSentenceOf(string note)
    {
        var start = note.LastIndexOf(". ", StringComparison.Ordinal);
        Assert.True(start > 0, note);
        return note[(start + 2)..];
    }

    /// <summary>The reply's <c>wal_availability</c>, or null when the member is absent or null.</summary>
    private static string? AvailabilityOf(JsonElement reply) =>
        reply.TryGetProperty("wal_availability", out var member) && member.ValueKind == JsonValueKind.String ? member.GetString() : null;

    /// <summary>
    /// Registers each target, plants the same hour of one-minute rows for it, reads its <c>get_pg_write_stats</c> reply and hands the replies
    /// over by name. A tool error would parse as JSON too, so each reply must carry the checkpoint figures before it is handed over.
    /// </summary>
    private static Task<Dictionary<string, JsonElement>> ReadAsync(params Target[] targets) => ReadCoreAsync(withRestart: false, targets);

    /// <summary>As <see cref="ReadAsync"/>, with every series carrying a postmaster restart half way through the window.</summary>
    private static Task<Dictionary<string, JsonElement>> ReadWithRestartAsync(params Target[] targets) => ReadCoreAsync(withRestart: true, targets);

    private static async Task<Dictionary<string, JsonElement>> ReadCoreAsync(bool withRestart, Target[] targets)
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
                await PlantSeriesAsync(connection, serverId, serverName, seriesStart, minutes: 61, restartAtMinute: withRestart ? 30 : -1, target.WithWal, checkpointerResetAtMinute: target.CheckpointerReset ? 30 : -1, target.BlankFullPageImages, ct);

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
    /// minute, and NULL WAL columns (how a target with no <c>pg_stat_wal</c> reports) unless <paramref name="withWal"/> plants rising WAL counters.
    /// <paramref name="restartAtMinute"/> below 0 stamps no postmaster start, so no restart is read into the window. From 0 up, the rows from that minute on
    /// carry a postmaster start later than the rows before it, which is a restart between the two.
    /// </summary>
    private static async Task PlantSeriesAsync(
        NpgsqlConnection connection, int serverId, string serverName, DateTime start, int minutes, int restartAtMinute, bool withWal, int checkpointerResetAtMinute, bool blankFullPageImages, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO pg_write_stats
    (collection_id, collection_time, server_id, server_name,
     num_timed, num_requested, num_done, checkpoint_write_time_ms, checkpoint_sync_time_ms, buffers_written_checkpoint, checkpointer_stats_reset,
     buffers_clean, maxwritten_clean, buffers_alloc, buffers_backend, buffers_backend_fsync, bgwriter_stats_reset,
     wal_records, wal_fpi, wal_bytes, wal_buffers_full, wal_write, wal_sync, wal_write_time_ms, wal_sync_time_ms, wal_stats_reset,
     postmaster_start_time)
SELECT $1 + n, $2 + (n * interval '1 minute'), $3, $4,
       500 + n, 1000, 1500 + n, n * 1.0, n * 1.0, 0, CASE WHEN $10 >= 0 AND n >= $10 THEN $2 + ($10 * interval '1 minute') - interval '30 seconds' END,
       0, 0, 0, NULL, NULL, NULL,
       CASE WHEN $9 THEN n * 10 END, CASE WHEN $9 AND NOT $11 THEN n END, CASE WHEN $9 THEN n * 1000.0 END, NULL, NULL, NULL, NULL, NULL, NULL,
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
        command.Parameters.AddWithValue(checkpointerResetAtMinute);
        command.Parameters.AddWithValue(blankFullPageImages);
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
