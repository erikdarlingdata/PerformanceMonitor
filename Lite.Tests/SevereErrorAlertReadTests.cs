/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #8890: the DuckDB execution of the Severe Error alert's read through Lite's own query. The qualifying <c>error_reported</c> events of this server
/// first stored since the given time come back, each stored event once and named by the database their id was at the error's time. An event below the
/// rule, another server's, one collected before the time and one first stored before the time and stored again after it do not.
/// </summary>
[Collection("app-alert-statics")]
public sealed class SevereErrorAlertReadTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const int ServerId = 434343;
    private const string ServerName = "SEVERE-ERROR-LITE";
    private readonly DuckDbInitializer _duckDb;
    private DuckDBConnection? _seedConn;
    private long _nextId = 1_000_000;

    public SevereErrorAlertReadTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    public void Dispose() => _seedConn?.Dispose();

    [Fact]
    public async Task TheRead_FindsTheQualifyingErrorsOfThisServer_CollectedSinceTheTime_EachOnce_NamedByTheirDatabase()
    {
        var service = new LocalDataService(_duckDb);
        var now = DateTime.UtcNow;
        now = new DateTime(now.Ticks - now.Ticks % TimeSpan.TicksPerSecond, DateTimeKind.Utc);
        var since = now.AddMinutes(-30);

        Assert.Empty(await service.GetSevereErrorAlertEventsAsync(ServerId, since));

        /* Database id 7 is AppDb. */
        await ExecAsync(
            "INSERT INTO database_size_stats (collection_id, server_id, server_name, collection_time, database_name, database_id, file_id, file_type_desc, file_name, physical_name, total_size_mb) "
            + "VALUES ($1, $2, $3, $4, 'AppDb', 7, 1, 'ROWS', 'data_0', 'data_0.mdf', 4.00)",
            _nextId++, ServerId, ServerName, Naive(now.AddHours(-1)));

        var at824 = now.AddMinutes(-12);
        var at20 = now.AddMinutes(-11);
        await StoreAsync(ServerId, at824, now.AddMinutes(-10), ErrorXml(at824, 824, 24, 7));
        /* The same event stored again by a later collection: read once, at its first collection. */
        await StoreAsync(ServerId, at824, now.AddMinutes(-5), ErrorXml(at824, 824, 24, 7));
        await StoreAsync(ServerId, at20, now.AddMinutes(-10), ErrorXml(at20, 50001, 20, 7));
        /* Below the rule's severity: not read. */
        await StoreAsync(ServerId, at20, now.AddMinutes(-10), ErrorXml(at20, 50000, 16, 7));
        /* Collected before the time: not read, and neither is its copy stored again after the time by a later run inside the collectors' 10-minute event fallback window (the event is not new). */
        var old = now.AddMinutes(-34);
        await StoreAsync(ServerId, old, now.AddMinutes(-33), ErrorXml(old, 823, 24, 7));
        await StoreAsync(ServerId, old, now.AddMinutes(-26), ErrorXml(old, 823, 24, 7));
        /* Another server's error: not read. */
        await StoreAsync(ServerId + 1, at824, now.AddMinutes(-10), ErrorXml(at824, 824, 24, 7));

        var errors = await service.GetSevereErrorAlertEventsAsync(ServerId, since);

        Assert.Equal(new[] { 824, 50001 }, errors.Select(e => e.ErrorNumber).OrderBy(n => n).ToArray());
        var e824 = errors.Single(e => e.ErrorNumber == 824);
        Assert.Equal(24, e824.Severity);
        Assert.Equal(at824, DateTime.SpecifyKind(e824.EventTimeUtc, DateTimeKind.Utc));
        Assert.Equal(now.AddMinutes(-10), DateTime.SpecifyKind(e824.CollectedAtUtc, DateTimeKind.Utc));
        Assert.Equal("AppDb", e824.DatabaseName);
        Assert.Equal("lite probe 824", e824.Message);
    }

    [Fact]
    public async Task TheRead_FindsSeverity19InTheDefaultTrace_EachErrorOnce_WithItsUtcTimeDatabaseAndMessage()
    {
        var service = new LocalDataService(_duckDb);
        var now = DateTime.UtcNow;
        now = new DateTime(now.Ticks - now.Ticks % TimeSpan.TicksPerSecond, DateTimeKind.Utc);
        var since = now.AddMinutes(-30);

        /* The server's own clock is 4 hours behind UTC. */
        await ExecAsync(
            "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition, utc_offset_minutes) "
            + "VALUES ($1, $2, $3, $4, 'Developer Edition', '16.0.4000.1', 'RTM', 3, -240)",
            _nextId++, Naive(now.AddHours(-1)), ServerId, ServerName);

        var at = now.AddMinutes(-12);
        await StoreTraceAsync(ServerId, at, now.AddMinutes(-10), 50000, 19, 100);
        /* The same event stored again. */
        await StoreTraceAsync(ServerId, at, now.AddMinutes(-5), 50000, 19, 100);
        /* Other severities, and another event class. */
        await StoreTraceAsync(ServerId, at, now.AddMinutes(-10), 50001, 20, 101);
        await StoreTraceAsync(ServerId, at, now.AddMinutes(-10), 50002, 16, 102);
        await StoreTraceAsync(ServerId, at, now.AddMinutes(-10), 50003, 19, 103, eventClass: 21);
        /* First stored before the time, and a second copy after it. */
        await StoreTraceAsync(ServerId, now.AddMinutes(-40), now.AddMinutes(-35), 50004, 19, 104);
        await StoreTraceAsync(ServerId, now.AddMinutes(-40), now.AddMinutes(-5), 50004, 19, 104);
        /* Over a day old when it is first stored. */
        await StoreTraceAsync(ServerId, now.AddHours(-26), now.AddMinutes(-10), 50005, 19, 105);
        await StoreTraceAsync(ServerId + 1, at, now.AddMinutes(-10), 50006, 19, 106);

        var error = Assert.Single(await service.GetSevereTraceErrorsAsync(ServerId, since));

        Assert.Equal(50000, error.ErrorNumber);
        Assert.Equal(19, error.Severity);
        Assert.Equal(1, error.State);
        Assert.Equal(at, error.EventTimeUtc);
        Assert.Equal(now.AddMinutes(-10), error.CollectedAtUtc);
        Assert.Equal("AppDb", error.DatabaseName);
        Assert.Equal("sev 19 from master", error.Message);
        Assert.Equal(SevereErrorSources.DefaultTrace, error.Source);
    }

    /// <summary>#14009: a stored severity 19 error is sent once. The second pass is past the cooldown with the row still in the window.</summary>
    [Fact]
    public async Task AStoredSeverity19Error_SendsOneSevereErrorAlert_AndTheNextPassSendsNone()
    {
        var now = DateTime.UtcNow;
        now = new DateTime(now.Ticks - now.Ticks % TimeSpan.TicksPerSecond, DateTimeKind.Utc);

        /* The server's own clock is 4 hours behind UTC. */
        await ExecAsync(
            "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition, utc_offset_minutes) "
            + "VALUES ($1, $2, $3, $4, 'Developer Edition', '16.0.4000.1', 'RTM', 3, -240)",
            _nextId++, Naive(now.AddHours(-1)), ServerId, ServerName);

        var at = now.AddMinutes(-4);
        await StoreTraceAsync(ServerId, at, now.AddMinutes(-2), 50000, 19, 100);
        await StoreTraceAsync(ServerId, at, now.AddMinutes(-2), 50002, 16, 101);

        var beforeEnabled = App.AlertsEnabled;
        var beforeSevere = App.AlertSevereErrorEnabled;
        var beforeCooldown = App.AlertCooldownMinutes;
        try
        {
            App.AlertsEnabled = true;
            App.AlertSevereErrorEnabled = true;
            App.AlertCooldownMinutes = 5;

            var adapter = new LiteAlertReadAdapter(new LocalDataService(_duckDb));
            var deliverer = new MonitorOwnBlockingAlertReadTests.RecordingDeliverer();
            var clock = now;
            var engine = new AlertEngine(
                new AppAlertEngineSettings(), adapter,
                DispatchProxy.Create<IAlertStateStore, BlockingHeldRowLiteTests.ReadAdapterProxy>(), deliverer,
                isAlertMuted: _ => false, utcNow: () => clock);
            Task PassAsync() => engine.EvaluateServerAsync(
                new AlertServerSnapshot(ServerId.ToString(), ServerName, true, null, null, false, false, clock),
                TestContext.Current.CancellationToken);

            await PassAsync();

            var sent = Assert.Single(deliverer.Outcomes, o => o.MetricName == AlertEngine.SevereErrorMetric);
            Assert.Equal(1d, sent.NumericCurrentValue);
            Assert.Contains("50000", sent.DetailText);
            Assert.Contains("AppDb", sent.DetailText);
            Assert.Contains("sev 19 from master", sent.DetailText);
            Assert.Contains(at.ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture), sent.DetailText);

            clock = now.AddMinutes(10);
            Assert.Single(await adapter.GetSevereTraceErrorsAsync(
                ServerId.ToString(), clock.AddMinutes(-AlertEngine.SevereErrorLookbackMinutes), TestContext.Current.CancellationToken));
            await PassAsync();

            Assert.Single(deliverer.Outcomes, o => o.MetricName == AlertEngine.SevereErrorMetric);
        }
        finally
        {
            App.AlertsEnabled = beforeEnabled;
            App.AlertSevereErrorEnabled = beforeSevere;
            App.AlertCooldownMinutes = beforeCooldown;
        }
    }

    private Task StoreTraceAsync(int serverId, DateTime eventTimeUtc, DateTime collectedAt, int errorNumber, int severity, long sequence, int eventClass = 22) =>
        ExecAsync(
            "INSERT INTO default_trace_events (default_trace_event_id, collection_time, server_id, server_name, event_time, event_name, event_class, database_name, text_data, error_number, severity, state, event_sequence) "
            + "VALUES ($1, $2, $3, $4, $5, 'ErrorLog', $6, 'AppDb', $7, $8, $9, 1, $10)",
            _nextId++, Naive(collectedAt), serverId, ServerName, Naive(eventTimeUtc.AddHours(-4)), eventClass,
            $"2026-12-29 08:40:31.09 spid55      Error: {errorNumber}, Severity: {severity}, State: 1.\n2026-12-29 08:40:31.09 spid55      sev 19 from master\n",
            errorNumber, severity, sequence);

    private static DateTime Naive(DateTime utc) => DateTime.SpecifyKind(utc, DateTimeKind.Unspecified);

    private static string ErrorXml(DateTime at, int errorNumber, int severity, int databaseId) =>
        $"<event name=\"error_reported\" package=\"sqlserver\" timestamp=\"{at:yyyy-MM-ddTHH:mm:ss.fffZ}\">" +
        $"<data name=\"error_number\"><value>{errorNumber}</value></data>" +
        $"<data name=\"severity\"><value>{severity}</value></data>" +
        "<data name=\"state\"><value>1</value></data>" +
        $"<data name=\"message\"><value>lite probe {errorNumber}</value></data>" +
        $"<action name=\"database_id\"><value>{databaseId}</value></action>" +
        "</event>";

    private Task StoreAsync(int serverId, DateTime eventTime, DateTime collectedAt, string xml) =>
        ExecAsync(
            "INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml) "
            + "VALUES ($1, $2, $3, $4, $5, $6, $7)",
            _nextId++, Naive(collectedAt), serverId, ServerName, Naive(eventTime), SystemHealthParser.ErrorReportedEvent, xml);

    private async Task ExecAsync(string sql, params object[] values)
    {
        using var readLock = _duckDb.AcquireReadLock();
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }

        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = sql;
        foreach (var value in values)
        {
            cmd.Parameters.Add(new DuckDBParameter { Value = value });
        }

        await cmd.ExecuteNonQueryAsync();
    }
}
