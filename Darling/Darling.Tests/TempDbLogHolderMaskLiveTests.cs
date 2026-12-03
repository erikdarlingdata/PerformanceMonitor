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
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10369 part 1: under <c>mcp.dataDetail = metadataOnly</c> the tempdb log holder's login leaves <c>get_tempdb_trend</c> nowhere,
/// not in <c>log_holder_login_name</c>, <c>peak_log_holder.login_name</c> or either note. Reads a real store, then masks the reply the way the host filter does.
/// </summary>
public sealed class TempDbLogHolderMaskLiveTests
{
    /* #1776 own-store: each test reads its own scratch database, so no shared fixed server id or row cleanup is needed. */
    private const string ServerName = "darling-tempdb-holder-mask";
    private const string NewestLogin = "zzlogin-newest-q7c1";
    private const string PeakLogin = "zzlogin-peak-q7c1";

    [Fact]
    public async Task GetTempDbTrend_AtMetadataOnly_NamesNeitherHolderLogin_AndFullDoesBothInTheirFieldsOnly()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live tempdb holder mask test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var serverId = ServerIdHelper.GetDeterministicHashCode(ServerName);
        await DarlingMcpTestData.RegisterServerAsync(connection, serverId, ServerName, ct);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        /* An older spike (96%, 1.5 GB held) and a newest collection with a different holder (72%, 1 GB held): the reply names both holders. */
        await InsertAsync(connection, serverId, now.AddMinutes(-20), 96.0, 88, PeakLogin, 1_500_000_000L, ct);
        await InsertAsync(connection, serverId, now.AddMinutes(-1), 72.0, 99, NewestLogin, 1_000_000_000L, ct);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var reply = await DarlingMcpDataTools.GetTempDbTrend(dataSource, ServerName, hours_back: 1, cancellationToken: ct);

        /* Control: the seed reached the answer, as fields, at full detail. */
        using (var full = JsonDocument.Parse(McpDataDetailMasker.MaskJson(reply, McpDataDetail.Full)))
        {
            Assert.Equal(NewestLogin, full.RootElement.GetProperty("log_holder_login_name").GetString());
            Assert.Equal(PeakLogin, full.RootElement.GetProperty("peak_log_holder").GetProperty("login_name").GetString());
            Assert.DoesNotContain(NewestLogin, full.RootElement.GetProperty("log_holder_note").GetString()!, StringComparison.Ordinal);
            Assert.DoesNotContain(PeakLogin, full.RootElement.GetProperty("peak_log_holder").GetProperty("note").GetString()!, StringComparison.Ordinal);
        }

        var masked = McpDataDetailMasker.ForAnswer(McpDataDetail.MetadataOnly).Answer(reply);
        Assert.DoesNotContain(NewestLogin, masked, StringComparison.Ordinal);
        Assert.DoesNotContain(PeakLogin, masked, StringComparison.Ordinal);
        Assert.Contains("log_holder_login_name", masked, StringComparison.Ordinal);
    }

    private static Task InsertAsync(NpgsqlConnection connection, int serverId, DateTime at, double percent, int session, string login, long bytes, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"INSERT INTO tempdb_stats (collection_id, collection_time, server_id, server_name, total_reserved_mb, unallocated_mb,
    log_total_mb, log_used_mb, log_used_percent, log_reuse_wait_desc, log_truncation_holdup_reason, holder_session_id, holder_login_name,
    holder_program_name, holder_begin_time, holder_log_bytes_used)
VALUES ($1, $2, $3, $4, 100, 900, 2048, $5, $6, 'ACTIVE_TRANSACTION', 'ACTIVE_TRANSACTION', $7, $8, 'MaskApp', $9, $10)",
            at.Ticks ^ serverId, DarlingMcpTestData.Naive(at), serverId, ServerName, 2048 * percent / 100.0, percent, session, login,
            DarlingMcpTestData.Naive(at.AddMinutes(-10)), bytes);

    [Fact]
    public void TheTempDbLogSpaceAlertContext_MasksTheHolderLogin_AtMetadataOnly()
    {
        var kept = McpDataDetailMasker.MaskField("Holder Login", NewestLogin, McpDataDetail.Full);
        var masked = McpDataDetailMasker.MaskField("Holder Login", NewestLogin, McpDataDetail.MetadataOnly);

        Assert.Equal(NewestLogin, kept);
        Assert.DoesNotContain(NewestLogin, masked!, StringComparison.Ordinal);
    }
}
