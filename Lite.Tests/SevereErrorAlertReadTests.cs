/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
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
