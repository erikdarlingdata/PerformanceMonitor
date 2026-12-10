/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10369 LIVE: the tempdb peak read in <c>get_tempdb_trend</c>. The peak is the window's fullest log sample (ranked by percent first), the
/// worst row that has a captured holder rides beside it, a NULL log reuse wait is not "reusable" (the #9247 alert gate's reading), and a
/// holder sample no worse than the reported holder is not repeated as <c>peak_log_holder</c>.
/// </summary>
/* #1776 own-store: every test here boots its own database through ScratchPostgres and works entirely inside
   it, so it cannot race the shared store's live collection and is left out of [Collection("live-postgres")]
   deliberately (the next sweep should not "fix" that). */
public sealed class TempDbPeakReadLiveTests
{
    private const string ServerName = "darling-tempdb-peak-10369";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    private static string Stamp(DateTime utc) => DateTime.SpecifyKind(utc, DateTimeKind.Unspecified).ToString("o");

    [Fact]
    public async Task ThePeak_IsTheFullestSample_AndTheWorstHolderRowRidesBesideIt()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live #10369 peak read tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        var tA = now.AddMinutes(-30);
        var tB = now.AddMinutes(-20);
        var tNewest = now.AddMinutes(-5);
        /* A: 97 percent, ACTIVE_TRANSACTION, no holder columns. B: 60 percent with a holder. Newest: 10 percent, NOTHING. */
        await InsertAsync(connection, tA, 97.0, "ACTIVE_TRANSACTION", null, null, null, ct);
        await InsertAsync(connection, tB, 60.0, "ACTIVE_TRANSACTION", 88, "bulk_loader", 1_500_000_000L, ct);
        await InsertAsync(connection, tNewest, 10.0, "NOTHING", null, null, null, ct);

        var start = now.AddHours(-1);
        var end = now.AddMinutes(1);
        var peak = await DarlingDataReader.GetPeakTempDbLogHolderAsync(postgres, ServerId, start, end, ct);
        var worst = await DarlingDataReader.GetWorstTempDbLogHolderAsync(postgres, ServerId, start, end, ct);
        Assert.NotNull(peak);
        Assert.Equal(tA.Ticks, peak!.AsOfUtc.Ticks);
        Assert.Equal(97.0, peak.LogUsedPercent!.Value);
        Assert.NotNull(worst);
        Assert.Equal(tB.Ticks, worst!.AsOfUtc.Ticks);
        Assert.Equal(88, worst.SessionId);

        using var doc = JsonDocument.Parse(await DarlingMcpDataTools.GetTempDbTrend(postgres, ServerName, hours_back: 1, cancellationToken: ct));
        var root = doc.RootElement;
        var peakJson = root.GetProperty("peak_log_holder");
        Assert.Equal(Stamp(tA), peakJson.GetProperty("captured_at").GetString());
        Assert.Equal(97.0, peakJson.GetProperty("log_used_percent").GetDouble());
        Assert.Equal("peak_in_window", root.GetProperty("log_holder_source").GetString());
        Assert.Equal(Stamp(tB), root.GetProperty("log_holder_captured_at").GetString());
        Assert.Equal(88, root.GetProperty("log_holder_session_id").GetInt32());
    }

    [Fact]
    public async Task ANoHolderRowAtOrAboveTheFloor_IsReturned_WithANullOrARealWait_AndBelowItIsNot()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live #10369 peak read tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        var start = now.AddHours(-1);
        var end = now.AddMinutes(1);

        /* Just under the floor with an unknown wait: nothing to report. */
        await InsertAsync(connection, now.AddMinutes(-40), TempDbLogHolderLine.MinLogUsedPercent - 1, null, null, null, null, ct);
        Assert.Null(await DarlingDataReader.GetPeakTempDbLogHolderAsync(postgres, ServerId, start, end, ct));

        /* A 90 percent row, NULL wait, no holder: the alert gate trips on it, so the read must return it. */
        var tNull = now.AddMinutes(-30);
        await InsertAsync(connection, tNull, 90.0, null, null, null, null, ct);
        var peak = await DarlingDataReader.GetPeakTempDbLogHolderAsync(postgres, ServerId, start, end, ct);
        Assert.NotNull(peak);
        Assert.Equal(tNull.Ticks, peak!.AsOfUtc.Ticks);
        Assert.Null(peak.LogReuseWaitDesc);

        /* A no-holder row at exactly the floor with a real wait is returned too (the positive case of the #9247 gate). */
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM tempdb_stats WHERE server_id = $1", ServerId);
        var tFloor = now.AddMinutes(-20);
        await InsertAsync(connection, tFloor, TempDbLogHolderLine.MinLogUsedPercent, "ACTIVE_TRANSACTION", null, null, null, ct);
        var floor = await DarlingDataReader.GetPeakTempDbLogHolderAsync(postgres, ServerId, start, end, ct);
        Assert.NotNull(floor);
        Assert.Equal(tFloor.Ticks, floor!.AsOfUtc.Ticks);

        using var doc = JsonDocument.Parse(await DarlingMcpDataTools.GetTempDbTrend(postgres, ServerName, hours_back: 1, cancellationToken: ct));
        Assert.Equal(Stamp(tFloor), doc.RootElement.GetProperty("peak_log_holder").GetProperty("captured_at").GetString());
    }

    [Fact]
    public async Task ATieOnPercent_WithTheNewestHolder_IsNotRepeatedAsThePeak()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live #10369 peak read tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        var tOlder = now.AddMinutes(-20);
        var tNewest = now.AddMinutes(-5);
        /* Same 80 percent. The older sample holds more log bytes so it wins the peak's tie-break, but it is no worse than the newest holder. */
        await InsertAsync(connection, tOlder, 80.0, "ACTIVE_TRANSACTION", 70, "etl_login", 3_000_000_000L, ct);
        await InsertAsync(connection, tNewest, 80.0, "ACTIVE_TRANSACTION", 88, "bulk_loader", 1_000_000_000L, ct);

        var peak = await DarlingDataReader.GetPeakTempDbLogHolderAsync(postgres, ServerId, now.AddHours(-1), now.AddMinutes(1), ct);
        Assert.NotNull(peak);
        Assert.Equal(tOlder.Ticks, peak!.AsOfUtc.Ticks);

        using var doc = JsonDocument.Parse(await DarlingMcpDataTools.GetTempDbTrend(postgres, ServerName, hours_back: 1, cancellationToken: ct));
        var root = doc.RootElement;
        Assert.Equal("latest_sample", root.GetProperty("log_holder_source").GetString());
        Assert.Equal(88, root.GetProperty("log_holder_session_id").GetInt32());
        Assert.False(root.TryGetProperty("peak_log_holder", out _));
    }

    [Fact]
    public async Task AWorseOlderHolder_BehindAFullerNoHolderPeak_IsNamedByWorstLogHolder_AndItsLoginIsMasked()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live #10369 peak read tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        var tPeak = now.AddMinutes(-30);
        var tB = now.AddMinutes(-20);
        var tNewest = now.AddMinutes(-5);
        const string loginB = "zzlogin-worst-q7c2";
        const string loginA = "zzlogin-newest-q7c2";
        /* The peak: 90 percent, no holder columns. B: 80 percent with a holder. Newest A: 60 percent with a holder. B is named by no other field. */
        await InsertAsync(connection, tPeak, 90.0, "ACTIVE_TRANSACTION", null, null, null, ct);
        await InsertAsync(connection, tB, 80.0, "ACTIVE_TRANSACTION", 22, loginB, 2_000_000_000L, ct);
        await InsertAsync(connection, tNewest, 60.0, "ACTIVE_TRANSACTION", 11, loginA, 1_000_000_000L, ct);

        var reply = await DarlingMcpDataTools.GetTempDbTrend(postgres, ServerName, hours_back: 1, cancellationToken: ct);
        using (var doc = JsonDocument.Parse(reply))
        {
            var root = doc.RootElement;
            Assert.Equal("latest_sample", root.GetProperty("log_holder_source").GetString());
            Assert.Equal(11, root.GetProperty("log_holder_session_id").GetInt32());
            Assert.Equal(Stamp(tPeak), root.GetProperty("peak_log_holder").GetProperty("captured_at").GetString());
            var worst = root.GetProperty("worst_log_holder");
            Assert.Equal(22, worst.GetProperty("session_id").GetInt32());
            Assert.Equal(80.0, worst.GetProperty("log_used_percent").GetDouble());
            Assert.Equal(Stamp(tB), worst.GetProperty("captured_at").GetString());
            Assert.Equal(loginB, worst.GetProperty("login_name").GetString());
            Assert.StartsWith("Worst tempdb log holder at", worst.GetProperty("note").GetString()!, StringComparison.Ordinal);
            Assert.DoesNotContain(loginB, worst.GetProperty("note").GetString()!, StringComparison.Ordinal);
        }

        /* At metadataOnly the worst holder's login is masked in its login_name field and appears nowhere else. */
        var masked = McpDataDetailMasker.ForAnswer(McpDataDetail.MetadataOnly).Answer(reply);
        Assert.DoesNotContain(loginB, masked, StringComparison.Ordinal);
        Assert.DoesNotContain(loginA, masked, StringComparison.Ordinal);
        using var maskedDoc = JsonDocument.Parse(masked);
        Assert.Equal(22, maskedDoc.RootElement.GetProperty("worst_log_holder").GetProperty("session_id").GetInt32());
        Assert.NotEqual(loginB, maskedDoc.RootElement.GetProperty("worst_log_holder").GetProperty("login_name").GetString());
    }

    private static async Task InsertAsync(
        NpgsqlConnection connection, DateTime collectionTimeUtc, double percent, string? reuseWait, int? sessionId, string? loginName, long? logBytesUsed, CancellationToken ct)
    {
        const string sql = @"INSERT INTO tempdb_stats (collection_id, collection_time, server_id, server_name, total_reserved_mb, unallocated_mb,
    log_total_mb, log_used_mb, log_used_percent, log_reuse_wait_desc, log_truncation_holdup_reason, holder_session_id, holder_login_name,
    holder_program_name, holder_begin_time, holder_log_bytes_used)
VALUES ($1, $2, $3, $4, 100, 900, 2048, $5, $6, $7, $7, $8, $9, $10, $11, $12)";
        using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 60 };
        var stamp = DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified);
        command.Parameters.AddWithValue(collectionTimeUtc.Ticks ^ ServerId);
        command.Parameters.AddWithValue(stamp);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(2048.0 * percent / 100.0);
        command.Parameters.AddWithValue(percent);
        command.Parameters.AddWithValue((object?)reuseWait ?? DBNull.Value);
        command.Parameters.AddWithValue((object?)sessionId ?? DBNull.Value);
        command.Parameters.AddWithValue((object?)loginName ?? DBNull.Value);
        command.Parameters.AddWithValue(sessionId.HasValue ? "MyApp" : (object)DBNull.Value);
        command.Parameters.AddWithValue(sessionId.HasValue ? stamp.AddMinutes(-10) : (object)DBNull.Value);
        command.Parameters.AddWithValue((object?)logBytesUsed ?? DBNull.Value);
        await command.ExecuteNonQueryAsync(ct);
    }
}
