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
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #8890 on a live PostgreSQL store: the Severe Error switch lives in <c>config.config_alert_settings</c> (V328) and survives the service's reload, a
/// store upgraded from V327 gains it off, and the Darling alert adapter reads the stored <c>error_reported</c> events through its own SQL: the qualifying
/// ones of this server collected since the given time, each stored event once, named by the database their id was at the error's time.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Each fact mints its own scratch database through ScratchPostgres. */
public sealed class SevereErrorAlertLiveTests
{
    private const string ServerName = "darling-severe-error-e2e";
    private const string OtherServerName = "darling-severe-error-e2e-other";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static readonly int OtherServerId = ServerIdHelper.GetDeterministicHashCode(OtherServerName);
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live #8890 Severe Error tests (they mint their own scratch databases).";

    private static async Task<bool> EngineSwitchAfterTheServiceLoadAsync(string connectionString, CancellationToken ct)
    {
        await using var dataSource = NpgsqlDataSource.Create(connectionString);
        var config = new DarlingConfig();
        var view = await new StoreConfigProvider(dataSource).LoadViewAsync(config, ct);
        Assert.NotNull(view);
        StoreConfigProvider.ApplyToConfig(config, view);
        return new DarlingAlertSettings(config).SevereErrorEnabled;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, CancellationToken ct, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task TheStoredSwitch_StartsOffForAFreshStore_AndSurvivesTheServiceReload()
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var bodySucceeded = false;
        try
        {
            await using (var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString))
            {
                await new StoreConfigProvider(dataSource).SeedIfEmptyAsync(new DarlingConfig(), ct);
            }

            /* A fresh store: off. */
            Assert.False(await EngineSwitchAfterTheServiceLoadAsync(scratch.ConnectionString, ct));

            /* Switched on in the store: the reload keeps it on. */
            await ExecAsync(connection, ct, "UPDATE config.config_alert_settings SET severe_error_enabled = TRUE WHERE id = 1");
            Assert.True(await EngineSwitchAfterTheServiceLoadAsync(scratch.ConnectionString, ct));

            /* The Viewer's read and save carry the column: a save of the loaded row switched off reaches the service. */
            await using (var viewer = new ViewerDataService(scratch.ConnectionString))
            {
                var row = await viewer.GetAlertSettingsAsync(ct);
                Assert.NotNull(row);
                Assert.True(row.SevereErrorEnabled);
                row.SevereErrorEnabled = false;
                await viewer.UpsertAlertSettingsAsync(row, ct);
            }

            Assert.False(await EngineSwitchAfterTheServiceLoadAsync(scratch.ConnectionString, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task ADarlingJsonSwitchOn_SeedsANewStoreOn()
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var bodySucceeded = false;
        try
        {
            var config = JsonSerializer.Deserialize<DarlingConfig>("{\"alerts\":{\"severeErrorEnabled\":true}}")!;
            await using (var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString))
            {
                await new StoreConfigProvider(dataSource).SeedIfEmptyAsync(config, ct);
            }

            Assert.True(await EngineSwitchAfterTheServiceLoadAsync(scratch.ConnectionString, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AStoreUpgradedFromV327_GainsTheSwitchOff_KeepsItsOtherSettings_AndTheProbeNamesTheRung()
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var bodySucceeded = false;
        try
        {
            await using (var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString))
            {
                await new StoreConfigProvider(dataSource).SeedIfEmptyAsync(new DarlingConfig(), ct);
            }

            await ExecAsync(connection, ct, "UPDATE config.config_alert_settings SET cpu_threshold_percent = 91 WHERE id = 1");

            /* The store as V327 left it: no column, and no V328 row in the version table. */
            await RungRewindArtifacts.DropSentinelsAboveAsync(connection, 327, ct);
            await ExecAsync(connection, ct, "DELETE FROM darling_schema_version WHERE version >= 328");
            await using (var check = new NpgsqlCommand(
                "SELECT count(*) FROM pg_attribute WHERE attrelid = 'config.config_alert_settings'::regclass AND NOT attisdropped " +
                "AND attname = '" + SevereErrorAlertSwitch.Column + "'", connection))
            {
                Assert.Equal(0L, await check.ExecuteScalarAsync(ct));
            }

            await using (var older = new ViewerDataService(scratch.ConnectionString))
            {
                Assert.Equal(327, await older.GetStoreSchemaVersionAsync(ct));
            }

            var applied = await PgMigrations.MigrateAsync(connection, ct);
            Assert.Equal(PgMigrations.Scripts.Count(m => m.Version >= SevereErrorAlertSwitch.Version), applied);

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            Assert.Equal(PgMigrations.Scripts[^1].Version, await viewer.GetStoreSchemaVersionAsync(ct));
            var row = await viewer.GetAlertSettingsAsync(ct);
            Assert.NotNull(row);
            Assert.False(row.SevereErrorEnabled);
            Assert.Equal(91, row.CpuThresholdPercent);
            Assert.False(await EngineSwitchAfterTheServiceLoadAsync(scratch.ConnectionString, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheAdapter_ReadsTheQualifyingErrorsOfThisServer_CollectedSinceTheTime_EachOnce_NamedByTheirDatabase()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var adapter = new DarlingAlertReadAdapter(dataSource);
        var key = ServerId.ToString(System.Globalization.CultureInfo.InvariantCulture);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, OtherServerId, OtherServerName, ct);
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            var since = now.AddMinutes(-30);

            /* Nothing stored: nothing found. */
            Assert.Empty(await adapter.GetSevereErrorsAsync(key, since, ct));

            /* Database id 7 is AppDb. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, database_id)
VALUES ($1,$2,$3,$4,$5,$6)", CollectionIdGenerator.Next(), now.AddHours(-1), ServerId, ServerName, "AppDb", 7);

            var at824 = now.AddMinutes(-12);
            var at20 = now.AddMinutes(-11);
            await StoreAsync(connection, ct, ServerId, at824, now.AddMinutes(-10), ErrorXml(at824, 824, 24, 7));
            /* The same event stored again by a later collection: read once, at its first collection. */
            await StoreAsync(connection, ct, ServerId, at824, now.AddMinutes(-5), ErrorXml(at824, 824, 24, 7));
            await StoreAsync(connection, ct, ServerId, at20, now.AddMinutes(-10), ErrorXml(at20, 50001, 20, 7));
            /* Below the rule's severity: not read. */
            await StoreAsync(connection, ct, ServerId, at20, now.AddMinutes(-10), ErrorXml(at20, 50000, 16, 7));
            /* Collected before the time: not read. */
            var old = now.AddHours(-2);
            await StoreAsync(connection, ct, ServerId, old, old, ErrorXml(old, 823, 24, 7));
            /* First stored before the time and stored again after it by a later run inside the collectors' 10-minute event fallback window: the event is not
               new, so neither copy is read (Lite's read says the same). */
            var restored = now.AddMinutes(-34);
            await StoreAsync(connection, ct, ServerId, restored, now.AddMinutes(-33), ErrorXml(restored, 825, 24, 7));
            await StoreAsync(connection, ct, ServerId, restored, now.AddMinutes(-26), ErrorXml(restored, 825, 24, 7));
            /* Another server's error: not read. */
            await StoreAsync(connection, ct, OtherServerId, at824, now.AddMinutes(-10), ErrorXml(at824, 824, 24, 7));

            var errors = await adapter.GetSevereErrorsAsync(key, since, ct);

            Assert.Equal(new[] { 824, 50001 }, errors.Select(e => e.ErrorNumber).OrderBy(n => n).ToArray());
            var e824 = errors.Single(e => e.ErrorNumber == 824);
            Assert.Equal(24, e824.Severity);
            Assert.Equal(at824, e824.EventTimeUtc);
            Assert.Equal(now.AddMinutes(-10), e824.CollectedAtUtc);
            Assert.Equal("AppDb", e824.DatabaseName);
            Assert.Equal("live probe 824", e824.Message);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheAdapter_ReadsSeverity19FromTheDefaultTrace_EachErrorOnce_WithItsUtcTimeDatabaseAndMessage()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var adapter = new DarlingAlertReadAdapter(dataSource);
        var key = ServerId.ToString(System.Globalization.CultureInfo.InvariantCulture);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, OtherServerId, OtherServerName, ct);
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            var since = now.AddMinutes(-30);

            /* The server's own clock is 4 hours behind UTC. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, utc_offset_minutes) VALUES ($1,$2,$3,$4,$5)",
                CollectionIdGenerator.Next(), now.AddHours(-1), ServerId, ServerName, -240);

            var at = now.AddMinutes(-12);
            await StoreTraceAsync(connection, ct, ServerId, at, now.AddMinutes(-10), 50000, 19, 100);
            /* The same event stored again. */
            await StoreTraceAsync(connection, ct, ServerId, at, now.AddMinutes(-5), 50000, 19, 100);
            /* Other severities, and another event class. */
            await StoreTraceAsync(connection, ct, ServerId, at, now.AddMinutes(-10), 50001, 20, 101);
            await StoreTraceAsync(connection, ct, ServerId, at, now.AddMinutes(-10), 50002, 16, 102);
            await StoreTraceAsync(connection, ct, ServerId, at, now.AddMinutes(-10), 50003, 19, 103, eventClass: 21);
            /* First stored before the time, and a second copy after it. */
            await StoreTraceAsync(connection, ct, ServerId, now.AddMinutes(-40), now.AddMinutes(-35), 50004, 19, 104);
            await StoreTraceAsync(connection, ct, ServerId, now.AddMinutes(-40), now.AddMinutes(-5), 50004, 19, 104);
            /* Over a day old when it is first stored. */
            await StoreTraceAsync(connection, ct, ServerId, now.AddHours(-26), now.AddMinutes(-10), 50005, 19, 105);
            await StoreTraceAsync(connection, ct, OtherServerId, at, now.AddMinutes(-10), 50006, 19, 106);

            var error = Assert.Single(await adapter.GetSevereErrorsAsync(key, since, ct));

            Assert.Equal(50000, error.ErrorNumber);
            Assert.Equal(19, error.Severity);
            Assert.Equal(1, error.State);
            Assert.Equal(at, error.EventTimeUtc);
            Assert.Equal(now.AddMinutes(-10), error.CollectedAtUtc);
            Assert.Equal("AppDb", error.DatabaseName);
            Assert.Equal("sev 19 from master", error.Message);
            Assert.Equal(SevereErrorSources.DefaultTrace, error.Source);

            /* With a system_health error in the window, both come back. */
            await StoreAsync(connection, ct, ServerId, at, now.AddMinutes(-10), ErrorXml(at, 824, 24, 7));
            var both = await adapter.GetSevereErrorsAsync(key, since, ct);
            Assert.Equal(new[] { 824, 50000 }, both.Select(e => e.ErrorNumber).OrderBy(n => n).ToArray());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static Task StoreTraceAsync(
        NpgsqlConnection connection, CancellationToken ct, int serverId, DateTime eventTimeUtc, DateTime collectedAt, int errorNumber, int severity, long sequence, int eventClass = 22) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO default_trace_events (default_trace_event_id, collection_time, server_id, server_name, event_time, event_name, event_class, database_name, text_data, error_number, severity, state, event_sequence)
VALUES ($1,$2,$3,$4,$5,'ErrorLog',$6,'AppDb',$7,$8,$9,1,$10)",
            CollectionIdGenerator.Next(), collectedAt, serverId, serverId == ServerId ? ServerName : OtherServerName, eventTimeUtc.AddHours(-4), eventClass,
            TraceText(errorNumber, severity), errorNumber, severity, sequence);

    private static string TraceText(int errorNumber, int severity) =>
        $"2026-12-29 08:40:31.09 spid55      Error: {errorNumber}, Severity: {severity}, State: 1.\n2026-12-29 08:40:31.09 spid55      sev 19 from master\n";

    private static string ErrorXml(DateTime at, int errorNumber, int severity, int databaseId) =>
        $"<event name=\"error_reported\" package=\"sqlserver\" timestamp=\"{at:yyyy-MM-ddTHH:mm:ss.fffZ}\">" +
        $"<data name=\"error_number\"><value>{errorNumber}</value></data>" +
        $"<data name=\"severity\"><value>{severity}</value></data>" +
        "<data name=\"state\"><value>1</value></data>" +
        $"<data name=\"message\"><value>live probe {errorNumber}</value></data>" +
        $"<action name=\"database_id\"><value>{databaseId}</value></action>" +
        "</event>";

    private static Task StoreAsync(NpgsqlConnection connection, CancellationToken ct, int serverId, DateTime eventTime, DateTime collectedAt, string xml) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1,$2,$3,$4,$5,$6,$7)",
            CollectionIdGenerator.Next(), collectedAt, serverId, serverId == ServerId ? ServerName : OtherServerName, eventTime,
            SystemHealthParser.ErrorReportedEvent, xml);
}
