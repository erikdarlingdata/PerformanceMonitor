/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #8881, Lite's half: the tempdb log columns through the real DuckDB store and the real read. A row that carries the log reads back its
/// percent, reasons and holder. A row stored without it (the shape every row had before v83, and an engine without the function) reads back
/// null, never zero.
/// </summary>
public sealed class TempDbLogSpaceStoreTests : IClassFixture<SharedDuckDbFixture>
{
    private readonly DuckDbInitializer _duckDb;

    public TempDbLogSpaceStoreTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    [Fact]
    public async Task ALogRow_RoundTripsItsPercentReasonsAndHolder()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.ClearTestDataAsync();
        await seeder.SeedTestServerAsync();
        await seeder.SeedTempDbAsync(reservedMb: 100, unallocatedMb: 900, logUsedPercent: 87.5, logHoldup: "ACTIVE_TRANSACTION", holderSessionId: 61, holderLogin: "etl_login");

        var info = await new LocalDataService(_duckDb).GetLatestTempDbSpaceAsync(TestDataSeeder.TestServerId);

        Assert.NotNull(info);
        Assert.Equal(87.5, info!.LogUsedPercent!.Value, precision: 2);
        Assert.Equal(1000d, info.LogTotalMb!.Value, precision: 2);
        Assert.Equal("ACTIVE_TRANSACTION", info.LogReuseWaitDesc);
        Assert.Equal("ACTIVE_TRANSACTION", info.LogTruncationHoldupReason);
        Assert.Equal(61, info.HolderSessionId);
        Assert.Equal("etl_login", info.HolderLoginName);
    }

    [Fact]
    public async Task ARowWithoutTheLog_ReadsNull_NeverZero_AndKeepsTheSpace()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.ClearTestDataAsync();
        await seeder.SeedTestServerAsync();
        await seeder.SeedTempDbAsync(reservedMb: 300, unallocatedMb: 700);

        var info = await new LocalDataService(_duckDb).GetLatestTempDbSpaceAsync(TestDataSeeder.TestServerId);

        Assert.NotNull(info);
        Assert.Equal(300d, info!.TotalReservedMb, precision: 2);
        Assert.Null(info.LogUsedPercent);
        Assert.Null(info.LogTruncationHoldupReason);
        Assert.Null(info.HolderSessionId);
    }

    /* #8881 second step: the tempdb chart's "Log Used" series and the holder line, through the real DuckDB store and the real chart read. */

    [Fact]
    public async Task TheChartRead_CarriesLogUsedMb_AndARowStoredBeforeTheLogColumnsIsNullNotZero()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.ClearTestDataAsync();
        await seeder.SeedTestServerAsync();
        /* Rows 0 to 7 are stored the way every row was before v83 (no log columns). Rows 8 to 15 carry a log 60 percent used of 1000 MB. */
        await seeder.SeedTempDbAsync(reservedMb: 100, unallocatedMb: 900, logUsedPercent: 60, logFromRow: 8);

        var rows = await new LocalDataService(_duckDb).GetTempDbTrendAsync(
            TestDataSeeder.TestServerId, fromDate: TestDataSeeder.TestPeriodStart.AddMinutes(-1), toDate: TestDataSeeder.TestPeriodEnd);

        Assert.Equal(16, rows.Count);
        Assert.All(rows.Take(8), r => Assert.Null(r.LogUsedMb));
        Assert.All(rows.Skip(8), r => Assert.Equal(600d, r.LogUsedMb!.Value, precision: 2));

        /* What the chart plots: the old rows are gaps (NaN), never a zero that would read as an empty log. */
        var plotted = TempDbLogSeries.Values(rows.Select(r => r.LogUsedMb).ToList());
        Assert.NotNull(plotted);
        Assert.All(plotted!.Take(8), v => Assert.True(double.IsNaN(v)));
        Assert.All(plotted.Skip(8), v => Assert.Equal(600d, v, precision: 2));
        Assert.Equal(600d, TempDbLogSeries.Max(plotted), precision: 2);
    }

    [Fact]
    public async Task TheChartRead_OfAServerWithNoLogAnywhere_DrawsNoLogSeriesAtAll()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.ClearTestDataAsync();
        await seeder.SeedTestServerAsync();
        await seeder.SeedTempDbAsync(reservedMb: 300, unallocatedMb: 700);

        var rows = await new LocalDataService(_duckDb).GetTempDbTrendAsync(
            TestDataSeeder.TestServerId, fromDate: TestDataSeeder.TestPeriodStart.AddMinutes(-1), toDate: TestDataSeeder.TestPeriodEnd);

        Assert.Equal(16, rows.Count);
        Assert.All(rows, r => Assert.Null(r.LogUsedMb));
        Assert.Null(TempDbLogSeries.Values(rows.Select(r => r.LogUsedMb).ToList()));
    }

    [Fact]
    public async Task TheHolderLine_NamesTheOldestTransactionOfTheNewestCollection()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.ClearTestDataAsync();
        await seeder.SeedTestServerAsync();
        await seeder.SeedTempDbAsync(
            reservedMb: 100, unallocatedMb: 900, logUsedPercent: 70, logHoldup: "ACTIVE_TRANSACTION", holderSessionId: 87, holderLogin: "app_user",
            holderProgram: "MyApp", holderOpenMinutes: 14, holderLogBytesUsed: 3435973837);

        var holder = await new LocalDataService(_duckDb).GetNewestTempDbLogHolderAsync(
            TestDataSeeder.TestServerId, fromDate: TestDataSeeder.TestPeriodStart.AddMinutes(-1), toDate: TestDataSeeder.TestPeriodEnd);

        var line = TempDbLogHolderLine.Build(holder, includeLogin: true);
        Assert.Contains("session 87", line);
        Assert.Contains("app_user", line);
        Assert.Contains("MyApp", line);
        Assert.Contains("14 minutes", line);
        Assert.Contains("3.2 GB", line);
        Assert.Contains("ACTIVE_TRANSACTION", line);
    }

    [Fact]
    public async Task TheHolderLine_IsAbsentWhenTheNewestCollectionHasNoHolder_AndWhenTheWindowIsEmpty()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.ClearTestDataAsync();
        await seeder.SeedTestServerAsync();
        /* A log 20 percent used: the collector captures no holder below 50 percent. */
        await seeder.SeedTempDbAsync(reservedMb: 100, unallocatedMb: 900, logUsedPercent: 20, logHoldup: "NOTHING");
        var service = new LocalDataService(_duckDb);

        var noHolder = await service.GetNewestTempDbLogHolderAsync(
            TestDataSeeder.TestServerId, fromDate: TestDataSeeder.TestPeriodStart.AddMinutes(-1), toDate: TestDataSeeder.TestPeriodEnd);
        Assert.NotNull(noHolder);
        Assert.Null(TempDbLogHolderLine.Build(noHolder));

        var empty = await service.GetNewestTempDbLogHolderAsync(
            TestDataSeeder.TestServerId, fromDate: TestDataSeeder.TestPeriodEnd.AddDays(-30), toDate: TestDataSeeder.TestPeriodEnd.AddDays(-29));
        Assert.Null(empty);
        Assert.Null(TempDbLogHolderLine.Build(empty));
    }

    [Fact]
    public async Task GetTempDbTrend_SurfacesPeakHistoricalHolderWhenCleared_AndIgnoresNothingWithNoHolder()
    {
        var configDir = Path.Combine(Path.GetTempPath(), "pmlite-tempdb-peak-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(configDir);
        try
        {
            const string serverName = "TempDbPeakSrv";
            var serverManager = new ServerManager(configDir);
            var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = serverName, DisplayName = serverName, IsEnabled = true };
            serverManager.AddServer(server);
            var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));

            using var seeder = new TestDataSeeder(_duckDb);
            await seeder.ClearTestDataAsync();
            var service = new LocalDataService(_duckDb);

            var now = DateTime.UtcNow;
            now = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Utc);
            var tNothing = now.AddMinutes(-25);
            var tSpike = now.AddMinutes(-15);
            var tCleared = now.AddMinutes(-5);

            async Task InsertRowAsync(long id, DateTime utc, double usedMb, double percent, string? reuseWait, string? holdup, int? sessionId, string? login, string? program, long? bytesUsed)
            {
                using var conn = _duckDb.CreateConnection();
                await conn.OpenAsync();
                using var cmd = conn.CreateCommand();
                cmd.CommandText = @"INSERT INTO tempdb_stats (
    collection_id, collection_time, server_id, server_name,
    total_reserved_mb, unallocated_mb,
    log_total_mb, log_used_mb, log_used_percent,
    log_reuse_wait_desc, log_truncation_holdup_reason,
    holder_session_id, holder_login_name, holder_program_name, holder_begin_time, holder_log_bytes_used)
VALUES ($1, $2, $3, $4, 100, 900, 2048, $5, $6, $7, $8, $9, $10, $11, $12, $13)";
                var stamp = DateTime.SpecifyKind(utc, DateTimeKind.Unspecified);
                cmd.Parameters.Add(new DuckDBParameter { Value = id });
                cmd.Parameters.Add(new DuckDBParameter { Value = stamp });
                cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
                cmd.Parameters.Add(new DuckDBParameter { Value = serverName });
                cmd.Parameters.Add(new DuckDBParameter { Value = usedMb });
                cmd.Parameters.Add(new DuckDBParameter { Value = percent });
                cmd.Parameters.Add(new DuckDBParameter { Value = (object?)reuseWait ?? DBNull.Value });
                cmd.Parameters.Add(new DuckDBParameter { Value = (object?)holdup ?? DBNull.Value });
                cmd.Parameters.Add(new DuckDBParameter { Value = (object?)sessionId ?? DBNull.Value });
                cmd.Parameters.Add(new DuckDBParameter { Value = (object?)login ?? DBNull.Value });
                cmd.Parameters.Add(new DuckDBParameter { Value = (object?)program ?? DBNull.Value });
                cmd.Parameters.Add(new DuckDBParameter { Value = sessionId.HasValue ? stamp.AddMinutes(-10) : (object)DBNull.Value });
                cmd.Parameters.Add(new DuckDBParameter { Value = (object?)bytesUsed ?? DBNull.Value });
                await cmd.ExecuteNonQueryAsync();
            }

            /* (c) NOTHING with high percent and no holder (#9247), AND a routine 3%-used ACTIVE_TRANSACTION
               with no holder (below the 50% floor): neither may invent noise. */
            await InsertRowAsync(9001, tNothing, 1800, 90.0, "NOTHING", null, null, null, null, null);
            await InsertRowAsync(9004, tNothing.AddMinutes(1), 60, 3.0, "ACTIVE_TRANSACTION", "ACTIVE_TRANSACTION", null, null, null, null);
            Assert.Null(await service.GetPeakTempDbLogHolderAsync(serverId, hoursBack: 1, asOfUtc: now));
            using (var nothingDoc = JsonDocument.Parse(await McpTempDbTools.GetTempDbTrend(service, serverManager, serverName, hours_back: 1)))
            {
                var root = nothingDoc.RootElement;
                Assert.Equal(JsonValueKind.Null, root.GetProperty("log_holder_session_id").ValueKind);
                Assert.Equal(JsonValueKind.Null, root.GetProperty("log_holder_source").ValueKind);
                Assert.Equal(JsonValueKind.Null, root.GetProperty("log_holder_captured_at").ValueKind);
                Assert.False(root.TryGetProperty("peak_log_holder", out _));
            }

            /* (a) Active holder on newest sample -> log_holder_source = latest_sample. */
            await InsertRowAsync(9002, tSpike, 1960, 96.0, "ACTIVE_TRANSACTION", "ACTIVE_TRANSACTION", 88, "bulk_loader", "BulkLoader", 1_500_000_000L);
            using (var activeDoc = JsonDocument.Parse(await McpTempDbTools.GetTempDbTrend(service, serverManager, serverName, hours_back: 1, as_of: tSpike.AddMinutes(1).ToString("o"))))
            {
                var root = activeDoc.RootElement;
                Assert.Equal(88, root.GetProperty("log_holder_session_id").GetInt32());
                Assert.Equal("bulk_loader", root.GetProperty("log_holder_login_name").GetString());
                Assert.Equal("latest_sample", root.GetProperty("log_holder_source").GetString());
                Assert.Equal(DateTime.SpecifyKind(tSpike, DateTimeKind.Utc).ToString("o"), root.GetProperty("log_holder_captured_at").GetString());
            }

            /* (b) Spike cleared before newest sample -> surfaces historical holder with peak_in_window + captured_at. */
            await InsertRowAsync(9003, tCleared, 200, 10.0, "NOTHING", null, null, null, null, null);
            using (var clearedDoc = JsonDocument.Parse(await McpTempDbTools.GetTempDbTrend(service, serverManager, serverName, hours_back: 1)))
            {
                var root = clearedDoc.RootElement;
                Assert.Equal("NOTHING", root.GetProperty("log_reuse_wait_desc").GetString());
                Assert.Equal(88, root.GetProperty("log_holder_session_id").GetInt32());
                Assert.Equal("bulk_loader", root.GetProperty("log_holder_login_name").GetString());
                Assert.Equal("peak_in_window", root.GetProperty("log_holder_source").GetString());
                Assert.Equal(DateTime.SpecifyKind(tSpike, DateTimeKind.Utc).ToString("o"), root.GetProperty("log_holder_captured_at").GetString());
                Assert.Contains("session 88", root.GetProperty("log_holder_note").GetString(), StringComparison.Ordinal);
                Assert.DoesNotContain("is held up by", root.GetProperty("log_holder_note").GetString(), StringComparison.Ordinal);
            }

            /* (d) Empty window -> null peak holder. */
            Assert.Null(await service.GetPeakTempDbLogHolderAsync(serverId, fromDate: now.AddDays(-30), toDate: now.AddDays(-29)));
        }
        finally
        {
            try { Directory.Delete(configDir, recursive: true); } catch (IOException) { /* temp dir */ }
        }
    }

    /// <summary>#10369 part 1: at metadataOnly neither holder login (the newest sample's, nor the window peak's) is in the reply, in a field or a note.</summary>
    [Fact]
    public async Task GetTempDbTrend_AtMetadataOnly_NamesNeitherHolderLogin()
    {
        const string newestLogin = "zzlogin-newest-q7c1";
        const string peakLogin = "zzlogin-peak-q7c1";
        var configDir = Path.Combine(Path.GetTempPath(), "pmlite-tempdb-mask-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(configDir);
        try
        {
            const string serverName = "TempDbMaskSrv";
            var serverManager = new ServerManager(configDir);
            var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = serverName, DisplayName = serverName, IsEnabled = true };
            serverManager.AddServer(server);
            var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));

            using var seeder = new TestDataSeeder(_duckDb);
            await seeder.ClearTestDataAsync();
            var service = new LocalDataService(_duckDb);
            var now = DateTime.UtcNow;
            now = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Utc);

            async Task InsertRowAsync(long id, DateTime utc, double percent, int session, string login, long bytesUsed)
            {
                using var conn = _duckDb.CreateConnection();
                await conn.OpenAsync();
                using var cmd = conn.CreateCommand();
                cmd.CommandText = @"INSERT INTO tempdb_stats (
    collection_id, collection_time, server_id, server_name, total_reserved_mb, unallocated_mb, log_total_mb, log_used_mb, log_used_percent,
    log_reuse_wait_desc, log_truncation_holdup_reason, holder_session_id, holder_login_name, holder_program_name, holder_begin_time, holder_log_bytes_used)
VALUES ($1, $2, $3, $4, 100, 900, 2048, $5, $6, 'ACTIVE_TRANSACTION', 'ACTIVE_TRANSACTION', $7, $8, 'MaskApp', $9, $10)";
                var stamp = DateTime.SpecifyKind(utc, DateTimeKind.Unspecified);
                cmd.Parameters.Add(new DuckDBParameter { Value = id });
                cmd.Parameters.Add(new DuckDBParameter { Value = stamp });
                cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
                cmd.Parameters.Add(new DuckDBParameter { Value = serverName });
                cmd.Parameters.Add(new DuckDBParameter { Value = 2048 * percent / 100.0 });
                cmd.Parameters.Add(new DuckDBParameter { Value = percent });
                cmd.Parameters.Add(new DuckDBParameter { Value = session });
                cmd.Parameters.Add(new DuckDBParameter { Value = login });
                cmd.Parameters.Add(new DuckDBParameter { Value = stamp.AddMinutes(-10) });
                cmd.Parameters.Add(new DuckDBParameter { Value = bytesUsed });
                await cmd.ExecuteNonQueryAsync();
            }

            await InsertRowAsync(9101, now.AddMinutes(-20), 96.0, 88, peakLogin, 1_500_000_000L);
            await InsertRowAsync(9102, now.AddMinutes(-1), 72.0, 99, newestLogin, 1_000_000_000L);

            var reply = await McpTempDbTools.GetTempDbTrend(service, serverManager, serverName, hours_back: 1);

            /* Control: the seed reached the answer, as fields, at full detail. */
            using (var full = JsonDocument.Parse(McpDataDetailMasker.MaskJson(reply, McpDataDetail.Full)))
            {
                Assert.Equal(newestLogin, full.RootElement.GetProperty("log_holder_login_name").GetString());
                Assert.Equal(peakLogin, full.RootElement.GetProperty("peak_log_holder").GetProperty("login_name").GetString());
                Assert.DoesNotContain(newestLogin, full.RootElement.GetProperty("log_holder_note").GetString()!, StringComparison.Ordinal);
                Assert.DoesNotContain(peakLogin, full.RootElement.GetProperty("peak_log_holder").GetProperty("note").GetString()!, StringComparison.Ordinal);
            }

            var masked = McpDataDetailMasker.ForAnswer(McpDataDetail.MetadataOnly).Answer(reply);
            Assert.DoesNotContain(newestLogin, masked, StringComparison.Ordinal);
            Assert.DoesNotContain(peakLogin, masked, StringComparison.Ordinal);
            Assert.Contains("log_holder_login_name", masked, StringComparison.Ordinal);
        }
        finally
        {
            try { Directory.Delete(configDir, recursive: true); } catch (IOException) { /* temp dir */ }
        }
    }

    private static string Stamp(DateTime utc) => DateTime.SpecifyKind(utc, DateTimeKind.Utc).ToString("o");

    private async Task InsertPeakRowAsync(int serverId, string serverName, long id, DateTime utc, double percent, string? reuseWait, int? sessionId, string? login, long? bytesUsed)
    {
        using var conn = _duckDb.CreateConnection();
        await conn.OpenAsync();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = @"INSERT INTO tempdb_stats (
    collection_id, collection_time, server_id, server_name,
    total_reserved_mb, unallocated_mb,
    log_total_mb, log_used_mb, log_used_percent,
    log_reuse_wait_desc, log_truncation_holdup_reason,
    holder_session_id, holder_login_name, holder_program_name, holder_begin_time, holder_log_bytes_used)
VALUES ($1, $2, $3, $4, 100, 900, 2048, $5, $6, $7, $7, $8, $9, $10, $11, $12)";
        var stamp = DateTime.SpecifyKind(utc, DateTimeKind.Unspecified);
        cmd.Parameters.Add(new DuckDBParameter { Value = id });
        cmd.Parameters.Add(new DuckDBParameter { Value = stamp });
        cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = serverName });
        cmd.Parameters.Add(new DuckDBParameter { Value = 2048.0 * percent / 100.0 });
        cmd.Parameters.Add(new DuckDBParameter { Value = percent });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)reuseWait ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)sessionId ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)login ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = sessionId.HasValue ? "MyApp" : (object)DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = sessionId.HasValue ? stamp.AddMinutes(-10) : (object)DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)bytesUsed ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync();
    }

    /* ClearTestDataAsync deletes only the seeder's own server id, and this test seeds under its own, so each section clears its own rows here. */
    private async Task ClearPeakRowsAsync(int serverId)
    {
        using var conn = _duckDb.CreateConnection();
        await conn.OpenAsync();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "DELETE FROM tempdb_stats WHERE server_id = $1";
        cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
        await cmd.ExecuteNonQueryAsync();
    }

    /* #10369: the peak ranks by percent first, the worst holder row rides beside it, an unknown (NULL) wait is not reusable, and a tie is not repeated. */
    [Fact]
    public async Task ThePeak_IsTheFullestSample_TheWorstHolderRowRidesBeside_AndANullWaitOrATieBehavesLikeTheAlertGate()
    {
        var configDir = Path.Combine(Path.GetTempPath(), "pmlite-tempdb-peak2-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(configDir);
        try
        {
            const string serverName = "TempDbPeak2Srv";
            var serverManager = new ServerManager(configDir);
            var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = serverName, DisplayName = serverName, IsEnabled = true };
            serverManager.AddServer(server);
            var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));

            using var seeder = new TestDataSeeder(_duckDb);
            await seeder.ClearTestDataAsync();
            var service = new LocalDataService(_duckDb);

            var now = DateTime.UtcNow;
            now = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Utc);
            var tA = now.AddMinutes(-30);
            var tB = now.AddMinutes(-20);
            var tNewest = now.AddMinutes(-5);

            /* A: 97 percent, ACTIVE_TRANSACTION, no holder columns. B: 60 percent with a holder. Newest: 10 percent, NOTHING. */
            await InsertPeakRowAsync(serverId, serverName, 9101, tA, 97.0, "ACTIVE_TRANSACTION", null, null, null);
            await InsertPeakRowAsync(serverId, serverName, 9102, tB, 60.0, "ACTIVE_TRANSACTION", 88, "bulk_loader", 1_500_000_000L);
            await InsertPeakRowAsync(serverId, serverName, 9103, tNewest, 10.0, "NOTHING", null, null, null);
            var peak = await service.GetPeakTempDbLogHolderAsync(serverId, hoursBack: 1, asOfUtc: now);
            var worst = await service.GetWorstTempDbLogHolderAsync(serverId, hoursBack: 1, asOfUtc: now);
            Assert.NotNull(peak);
            Assert.NotNull(worst);
            Assert.Equal(tA.Ticks, peak.AsOfUtc.Ticks);
            Assert.Equal(97.0, peak.LogUsedPercent!.Value);
            Assert.Equal(tB.Ticks, worst.AsOfUtc.Ticks);
            Assert.Equal(88, worst.SessionId);
            using (var doc = JsonDocument.Parse(await McpTempDbTools.GetTempDbTrend(service, serverManager, serverName, hours_back: 1)))
            {
                var root = doc.RootElement;
                var peakJson = root.GetProperty("peak_log_holder");
                Assert.Equal(Stamp(tA), peakJson.GetProperty("captured_at").GetString());
                Assert.Equal(97.0, peakJson.GetProperty("log_used_percent").GetDouble());
                Assert.Equal("peak_in_window", root.GetProperty("log_holder_source").GetString());
                Assert.Equal(Stamp(tB), root.GetProperty("log_holder_captured_at").GetString());
                Assert.Equal(88, root.GetProperty("log_holder_session_id").GetInt32());
            }

            /* A no-holder row just under the floor with an unknown wait is nothing. At 90 percent with a NULL wait the alert gate trips, so the read returns it. */
            await ClearPeakRowsAsync(serverId);
            await InsertPeakRowAsync(serverId, serverName, 9111, now.AddMinutes(-40), TempDbLogHolderLine.MinLogUsedPercent - 1, null, null, null, null);
            Assert.Null(await service.GetPeakTempDbLogHolderAsync(serverId, hoursBack: 1, asOfUtc: now));
            await InsertPeakRowAsync(serverId, serverName, 9112, tA, 90.0, null, null, null, null);
            var nullWait = await service.GetPeakTempDbLogHolderAsync(serverId, hoursBack: 1, asOfUtc: now);
            Assert.NotNull(nullWait);
            Assert.Equal(tA.Ticks, nullWait.AsOfUtc.Ticks);
            Assert.Null(nullWait.LogReuseWaitDesc);

            /* A no-holder row at exactly the floor with a real wait is returned too. */
            await ClearPeakRowsAsync(serverId);
            await InsertPeakRowAsync(serverId, serverName, 9121, tB, TempDbLogHolderLine.MinLogUsedPercent, "ACTIVE_TRANSACTION", null, null, null);
            var floor = await service.GetPeakTempDbLogHolderAsync(serverId, hoursBack: 1, asOfUtc: now);
            Assert.NotNull(floor);
            Assert.Equal(tB.Ticks, floor.AsOfUtc.Ticks);

            /* A tie on percent with the newest holder: the older sample holds more log bytes and wins the peak's tie-break, but it is no worse, so no peak_log_holder. */
            await ClearPeakRowsAsync(serverId);
            await InsertPeakRowAsync(serverId, serverName, 9131, tB, 80.0, "ACTIVE_TRANSACTION", 70, "etl_login", 3_000_000_000L);
            await InsertPeakRowAsync(serverId, serverName, 9132, tNewest, 80.0, "ACTIVE_TRANSACTION", 88, "bulk_loader", 1_000_000_000L);
            var tiePeak = await service.GetPeakTempDbLogHolderAsync(serverId, hoursBack: 1, asOfUtc: now);
            Assert.NotNull(tiePeak);
            Assert.Equal(tB.Ticks, tiePeak.AsOfUtc.Ticks);
            using (var tieDoc = JsonDocument.Parse(await McpTempDbTools.GetTempDbTrend(service, serverManager, serverName, hours_back: 1)))
            {
                var root = tieDoc.RootElement;
                Assert.Equal("latest_sample", root.GetProperty("log_holder_source").GetString());
                Assert.Equal(88, root.GetProperty("log_holder_session_id").GetInt32());
                Assert.False(root.TryGetProperty("peak_log_holder", out _));
            }
        }
        finally
        {
            try { Directory.Delete(configDir, recursive: true); } catch (IOException) { /* temp dir */ }
        }
    }

    /* #10369: a newest holder (60 percent), a fuller peak with no holder columns (90 percent) and a worse older holder (80 percent): worst_log_holder names the older holder, and its login is masked at metadataOnly. */
    [Fact]
    public async Task AWorseOlderHolder_BehindAFullerNoHolderPeak_IsNamedByWorstLogHolder_AndItsLoginIsMasked()
    {
        const string loginB = "zzlogin-worst-q7c2";
        const string loginA = "zzlogin-newest-q7c2";
        var configDir = Path.Combine(Path.GetTempPath(), "pmlite-tempdb-worst-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(configDir);
        try
        {
            const string serverName = "TempDbWorstSrv";
            var serverManager = new ServerManager(configDir);
            var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = serverName, DisplayName = serverName, IsEnabled = true };
            serverManager.AddServer(server);
            var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));

            using var seeder = new TestDataSeeder(_duckDb);
            await seeder.ClearTestDataAsync();
            var service = new LocalDataService(_duckDb);

            var now = DateTime.UtcNow;
            now = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Utc);
            var tPeak = now.AddMinutes(-30);
            var tB = now.AddMinutes(-20);
            var tNewest = now.AddMinutes(-5);
            await InsertPeakRowAsync(serverId, serverName, 9201, tPeak, 90.0, "ACTIVE_TRANSACTION", null, null, null);
            await InsertPeakRowAsync(serverId, serverName, 9202, tB, 80.0, "ACTIVE_TRANSACTION", 22, loginB, 2_000_000_000L);
            await InsertPeakRowAsync(serverId, serverName, 9203, tNewest, 60.0, "ACTIVE_TRANSACTION", 11, loginA, 1_000_000_000L);

            var reply = await McpTempDbTools.GetTempDbTrend(service, serverManager, serverName, hours_back: 1);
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

            var masked = McpDataDetailMasker.ForAnswer(McpDataDetail.MetadataOnly).Answer(reply);
            Assert.DoesNotContain(loginB, masked, StringComparison.Ordinal);
            Assert.DoesNotContain(loginA, masked, StringComparison.Ordinal);
            using var maskedDoc = JsonDocument.Parse(masked);
            Assert.Equal(22, maskedDoc.RootElement.GetProperty("worst_log_holder").GetProperty("session_id").GetInt32());
            Assert.NotEqual(loginB, maskedDoc.RootElement.GetProperty("worst_log_holder").GetProperty("login_name").GetString());
        }
        finally
        {
            try { Directory.Delete(configDir, recursive: true); } catch (IOException) { /* temp dir */ }
        }
    }
}
