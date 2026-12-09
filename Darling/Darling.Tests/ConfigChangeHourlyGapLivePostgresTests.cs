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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11030 on the real store (gated, DARLING_TEST_PG): Darling checks <c>server_config</c> hourly and stores a capture only on a change or
/// once a day, so after a quiet day the two stored captures a change is dated between are a day apart even though the check an hour before
/// the change still showed the old value. The check that stored nothing is a SUCCESS run of <c>server_config</c> with
/// <c>rows_collected = 0</c> in <c>collection_log</c>. The gap starts at the newest such run, in the analysis finding
/// (<see cref="ConfigChangeAttribution.MetaObservationGapHours"/>) and in the MCP read (<c>previous_capture_time</c>) alike. A run that failed
/// proves nothing about the value and never starts the gap.
/// </summary>
[Collection("live-postgres")]
public sealed class ConfigChangeHourlyGapLivePostgresTests
{
    private const string ServerName = "darling-config-hourly-gap-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string Maxdop = "max degree of parallelism";

    /// <summary>A quiet hourly check's recorded duration, so the run START the reads return sits this far before the stamped end.</summary>
    private const long QuietRunDurationMs = 50;

    /// <summary>UTC+10, as the trace anchor test: the collected offset is local minus UTC, so a trace line at UTC instant t is stored as t + 600 min.</summary>
    private const int ServerOffsetMinutes = 600;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task AQuietDayOfHourlyChecksThenAChange_ReportsAboutAnHourOfGap_InTheFindingAndTheMcpRead()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live hourly-gap test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            var now = TruncateToMinutes(DateTime.UtcNow);
            await PlantQuietDayThenChangeAsync(connection, now, failedRunMinutesBeforeChange: null, ct);

            var service = new DarlingAnalysisService(postgres).WithNoStageBudgets();
            var findings = await service.AnalyzeAsync(ServerId, ServerName, 4, ct);

            var finding = Assert.Single(findings, f => f.RootFactKey == ConfigChangeAttribution.FactKey);
            Assert.Equal(1.0, finding.RootFactMetadata![ConfigChangeAttribution.MetaObservationGapHours], precision: 3);

            /* The MCP read says the same: the change happened after the last quiet hourly check, one hour before the capture. */
            using var doc = JsonDocument.Parse(await DarlingMcpConfigHistoryTools.GetServerConfigChanges(postgres, ServerName, 48, null, null, ct));
            var change = doc.RootElement.GetProperty("changes")[0];
            Assert.Equal(now.AddHours(-4).AddMilliseconds(-QuietRunDurationMs), ParseStamp(change.GetProperty("previous_capture_time").GetString()!), TimeSpan.FromMilliseconds(5));
            Assert.Equal(now.AddHours(-3), ParseStamp(change.GetProperty("change_time").GetString()!));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task AFailedRunJustBeforeTheChange_DoesNotShortenTheGap()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live failed-run control.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            var now = TruncateToMinutes(DateTime.UtcNow);
            await PlantQuietDayThenChangeAsync(connection, now, failedRunMinutesBeforeChange: 5, ct);

            var service = new DarlingAnalysisService(postgres).WithNoStageBudgets();
            var findings = await service.AnalyzeAsync(ServerId, ServerName, 4, ct);

            var finding = Assert.Single(findings, f => f.RootFactKey == ConfigChangeAttribution.FactKey);
            Assert.Equal(1.0, finding.RootFactMetadata![ConfigChangeAttribution.MetaObservationGapHours], precision: 3);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #11030 review: the log row is stamped when a run ENDS, but the run read <c>sys.configurations</c> earlier. A change that lands during
    /// the last quiet run, with its sp_configure line (msg 15457), is before that run's end stamp. The gap starts at the run's START, so the
    /// line stays inside the trace anchor's span and the finding still says "changed at", not "first observed at". Read from the end stamp
    /// the line was dropped and the anchor fell back to the capture time.
    /// </summary>
    [Fact]
    public async Task AChangeDuringTheLastQuietRun_KeepsItsTraceLine_InTheAnchorSpan()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live in-run change test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            var now = TruncateToMinutes(DateTime.UtcNow);
            /* The last quiet run is stamped 4 h ago and took 2 minutes, so it started 4 h 2 min ago. The change landed one minute before its stamp. */
            var runStart = now.AddHours(-4).AddMinutes(-2);
            var changedAtUtc = now.AddHours(-4).AddMinutes(-1);
            await PlantQuietDayThenChangeAsync(
                connection, now, failedRunMinutesBeforeChange: null, ct, lastQuietRunDurationMs: 120_000, traceLineAtUtc: changedAtUtc);

            var service = new DarlingAnalysisService(postgres).WithNoStageBudgets();
            var findings = await service.AnalyzeAsync(ServerId, ServerName, 4, ct);

            var finding = Assert.Single(findings, f => f.RootFactKey == ConfigChangeAttribution.FactKey);
            var m = finding.RootFactMetadata!;
            Assert.Equal(ConfigChangeAttribution.AnchorSourceDefaultTrace, m[ConfigChangeAttribution.MetaAnchorClock]);
            Assert.Equal(
                new DateTimeOffset(DateTime.SpecifyKind(changedAtUtc, DateTimeKind.Utc)).ToUnixTimeSeconds(),
                m[ConfigChangeAttribution.MetaChangeTimeUnix]);

            /* The MCP read starts the change's span at the run's start too. */
            using var doc = JsonDocument.Parse(await DarlingMcpConfigHistoryTools.GetServerConfigChanges(postgres, ServerName, 48, null, null, ct));
            var change = doc.RootElement.GetProperty("changes")[0];
            Assert.Equal(runStart, ParseStamp(change.GetProperty("previous_capture_time").GetString()!), TimeSpan.FromMilliseconds(5));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /* ─────────────────────────── fixtures ─────────────────────────── */

    /// <summary>The tool's round-trip text for a naive UTC time, read back as the same wall-clock value (DateTime equality ignores Kind).</summary>
    private static DateTime ParseStamp(string text) =>
        DateTime.Parse(text, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.RoundtripKind);

    private static DateTime TruncateToMinutes(DateTime value) =>
        DateTime.SpecifyKind(new DateTime(value.Ticks - (value.Ticks % TimeSpan.TicksPerMinute)), DateTimeKind.Unspecified);

    /// <summary>
    /// A stored capture 27 h ago, a successful run that stored nothing at every hour from 26 h ago to 4 h ago, then the changed capture 3 h
    /// ago. With a failed run, one is logged that many minutes before the change.
    /// </summary>
    private static async Task PlantQuietDayThenChangeAsync(
        NpgsqlConnection connection, DateTime now, int? failedRunMinutesBeforeChange, CancellationToken ct,
        long lastQuietRunDurationMs = QuietRunDurationMs, DateTime? traceLineAtUtc = null)
    {
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await PlantWaitAsync(connection, now.AddHours(-30), "CC11030_STALE_WAIT", 60_000L, ct);
        for (var minutesAgo = 600; minutesAgo >= 0; minutesAgo -= 15)
            await PlantWaitAsync(connection, now.AddMinutes(-minutesAgo), "CC11030_BENIGN_WAIT", 100L, ct);

        await PlantServerConfigAsync(connection, now.AddHours(-27), 0, ct);
        for (var hoursAgo = 26; hoursAgo >= 4; hoursAgo--)
            await PlantRunAsync(connection, now.AddHours(-hoursAgo), "SUCCESS", 0, ct, hoursAgo == 4 ? lastQuietRunDurationMs : QuietRunDurationMs);

        if (traceLineAtUtc is { } traceAt)
        {
            await PlantServerOffsetAsync(connection, now.AddHours(-30), ct);
            await PlantReconfigureLineAsync(connection, traceAt, 0, 8, ct);
        }

        if (failedRunMinutesBeforeChange is { } minutes)
            await PlantRunAsync(connection, now.AddHours(-3).AddMinutes(-minutes), "ERROR", 0, ct);

        await PlantServerConfigAsync(connection, now.AddHours(-3), 8, ct);
        await PlantRunAsync(connection, now.AddHours(-3), "SUCCESS", 1, ct);
    }

    private static async Task PlantWaitAsync(NpgsqlConnection connection, DateTime at, string waitType, long deltaWaitMs, CancellationToken ct) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO wait_stats
    (collection_id, collection_time, server_id, server_name, wait_type,
     waiting_tasks_count, wait_time_ms, signal_wait_time_ms,
     delta_waiting_tasks, delta_wait_time_ms, delta_signal_wait_time_ms)
VALUES ($1, $2, $3, $4, $5, 50, $6, 0, 50, $6, 0)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, waitType, deltaWaitMs);

    private static async Task PlantServerConfigAsync(NpgsqlConnection connection, DateTime captureTime, long value, CancellationToken ct) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO server_config
    (config_id, capture_time, server_id, server_name, configuration_name,
     value_configured, value_in_use, is_dynamic, is_advanced)
VALUES ($1, $2, $3, $4, $5, $6, $6, TRUE, TRUE)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(captureTime), ServerId, ServerName, Maxdop, value);

    private static async Task PlantRunAsync(
        NpgsqlConnection connection, DateTime at, string status, long rows, CancellationToken ct, long durationMs = QuietRunDurationMs) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected)
VALUES ($1, $2, $3, 'server_config', $4, $7, $5, NULL, $6)",
            CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(at), status, rows, durationMs);

    /// <summary>The server's collected offset (<c>server_properties.utc_offset_minutes</c>), which the trace read de-skews by.</summary>
    private static async Task PlantServerOffsetAsync(NpgsqlConnection connection, DateTime collectionTimeUtc, CancellationToken ct) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO server_properties
    (collection_id, collection_time, server_id, server_name, edition, product_version, product_level,
     engine_edition, utc_offset_minutes)
VALUES ($1, $2, $3, $4, 'Developer Edition', '16.0.4265.3', 'RTM', 3, $5)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectionTimeUtc), ServerId, ServerName, ServerOffsetMinutes);

    /// <summary>One stored msg 15457 line as the collector writes it, <c>event_time</c> in the server's local wall clock (the UTC instant plus the offset).</summary>
    private static async Task PlantReconfigureLineAsync(NpgsqlConnection connection, DateTime changedAtUtc, long oldValue, long newValue, CancellationToken ct)
    {
        var storedLocal = DarlingMcpTestData.Naive(changedAtUtc.AddMinutes(ServerOffsetMinutes));
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO default_trace_events
    (default_trace_event_id, collection_time, server_id, server_name,
     event_time, event_name, event_class, spid, database_id, database_name, error_number, severity, text_data)
VALUES ($1, $2, $3, $4, $5, 'ErrorLog', 22, 95, 1, 'master', 15457, 10, $6)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(changedAtUtc.AddMinutes(1)), ServerId, ServerName,
            storedLocal,
            $"{storedLocal:yyyy-MM-dd HH:mm:ss.ff} spid95      Configuration option '{Maxdop}' changed from {oldValue} to {newValue}. Run the RECONFIGURE statement to install.");
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM wait_stats WHERE server_id = {ServerId}; " +
            $"DELETE FROM server_config WHERE server_id = {ServerId}; " +
            $"DELETE FROM server_properties WHERE server_id = {ServerId}; " +
            $"DELETE FROM default_trace_events WHERE server_id = {ServerId}; " +
            $"DELETE FROM collection_log WHERE server_id = {ServerId}; " +
            $"DELETE FROM analysis_findings WHERE server_id = {ServerId}; " +
            $"DELETE FROM analysis_muted WHERE server_id = {ServerId}; " +
            $"DELETE FROM servers WHERE server_id = {ServerId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
