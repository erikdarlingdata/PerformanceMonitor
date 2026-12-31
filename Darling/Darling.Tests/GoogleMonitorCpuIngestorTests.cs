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
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.GoogleCloudClientTests;

namespace Darling.Tests;

/// <summary>#13213: CPU and memory of a Google instance: what is asked, which minutes are stored, and which wait for their other figure.</summary>
// #1776 own-store: each store test mints its store through ScratchPostgres. The project allow list is a process-wide static (#5602).
[Collection("timing")]
public sealed class GoogleMonitorCpuIngestorTests : IDisposable
{
    private const int ServerId = 912395;

    private readonly GoogleProjectAllowlist _saved = GoogleProjectAllowlist.Current;

    public GoogleMonitorCpuIngestorTests() => Allow();

    public void Dispose() => GoogleProjectAllowlist.Current = _saved;

    private static DateTime At(int minute) => new(2026, 12, 20, 10, minute, 0, DateTimeKind.Utc);

    private static GoogleMonitorCpuIngestor Ingestor(NpgsqlDataSource store, FakeHandler handler, FakeToken token, DateTime? now = null)
        => new(store, new HttpClient(handler), token.Get) { UtcNow = () => now ?? Now };

    internal static async Task WithStoreAsync(Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the Google Cloud Monitoring tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(store, ct);
    }

    private static async Task<List<(DateTime Minute, double? Cpu, double? Memory)>> StoredAsync(NpgsqlDataSource store, CancellationToken ct)
    {
        var rows = new List<(DateTime, double?, double?)>();
        await using var command = store.CreateCommand(
            "SELECT sample_time, round(cpu_percent::numeric, 6)::float8, round(memory_percent::numeric, 6)::float8 FROM collect.pg_cpu_utilization WHERE server_id = $1 ORDER BY sample_time");
        command.Parameters.AddWithValue(ServerId);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add((DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc), reader.IsDBNull(1) ? null : reader.GetDouble(1), reader.IsDBNull(2) ? null : reader.GetDouble(2)));
        }

        return rows;
    }

    [Fact]
    public Task ACloudSqlMinute_WaitsForItsMemory_AndIsThenStoredOnceWithBoth() => WithStoreAsync(async (store, ct) =>
    {
        var memoryUpTo = 2;
        var handler = new FakeHandler(url => Json(url.Contains("cpu/utilization", StringComparison.Ordinal)
            ? Series([(At(1), "0.11"), (At(2), "0.12"), (At(3), "0.13")])
            : url.Contains("memory/quota", StringComparison.Ordinal)
            ? Series([(At(1), "1824522240"), (At(3), "1824522240")])
            : Series([.. Enumerable.Range(1, memoryUpTo).Select(m => (At(m), "0.4" + m))])));
        var ingestor = Ingestor(store, handler, new FakeToken());

        Assert.Equal(2, (await ingestor.IngestAsync(ServerId, "orders", CloudSql, false, ct)).Rows);
        Assert.Equal(new (DateTime, double?, double?)[] { (At(1), 11.0, 41.0), (At(2), 12.0, 42.0) }, await StoredAsync(store, ct));

        Assert.Equal(3, handler.Urls.Count);
        Assert.StartsWith("https://monitoring.googleapis.com/v3/projects/" + Project + "/timeSeries?", handler.Urls[0], StringComparison.Ordinal);
        Assert.Contains("resource.labels.database_id=\"orders-project:orders-db\"", handler.Urls[0], StringComparison.Ordinal);
        Assert.Contains("interval.startTime=2026-12-20T09:50:30Z&interval.endTime=2026-12-20T10:05:30Z", handler.Urls[0], StringComparison.Ordinal);

        memoryUpTo = 3;
        Assert.Equal(1, (await ingestor.IngestAsync(ServerId, "orders", CloudSql, false, ct)).Rows);
        Assert.Equal<(DateTime, double?, double?)>((At(3), 13.0, 43.0), (await StoredAsync(store, ct))[^1]);
        Assert.Contains("interval.startTime=2026-12-20T10:02:00Z", handler.Urls[3], StringComparison.Ordinal);
        /* A minute with no size of its own is stored without one, and is not held back for it. */
        await using (var sized = store.CreateCommand("SELECT array_agg(coalesce(memory_total_bytes, 0) ORDER BY sample_time) FROM collect.pg_cpu_utilization WHERE server_id = $1"))
        {
            sized.Parameters.AddWithValue(ServerId);
            Assert.Equal(new long[] { 1824522240, 0, 1824522240 }, (long[])(await sized.ExecuteScalarAsync(ct))!);
        }

        Assert.Equal(0, (await ingestor.IngestAsync(ServerId, "orders", CloudSql, false, ct)).Rows);
    });

    [Fact]
    public void AMinuteWithoutItsOtherFigure_IsStoredAfterTenMinutes_AndNotBefore()
    {
        var cpu = new Dictionary<DateTime, double> { [At(1)] = 10, [At(8)] = 20 };
        var none = new Dictionary<DateTime, double>();

        Assert.Empty(GoogleMonitorCpuIngestor.Rows(cpu, none, At(9)));
        var waited = Assert.Single(GoogleMonitorCpuIngestor.Rows(cpu, none, At(12)));
        Assert.Equal((At(1), 10.0, null), (waited.SampleTime, waited.CpuPercent, waited.MemoryPercent));
        Assert.Empty(GoogleMonitorCpuIngestor.Rows(none, cpu, At(9)));
    }

    [Fact]
    public Task AnAlloyDbInstance_StoresItsCpuWithNoMemory_FromOneRequest() => WithStoreAsync(async (store, ct) =>
    {
        var handler = new FakeHandler(_ => Json(Series([(At(1), "0.5"), (At(2), "1.3"), (At(3), "-1"), (At(4), "1e999"), (At(30), "0.5")])));

        await Ingestor(store, handler, new FakeToken()).IngestAsync(ServerId, "orders", AlloyDb, true, ct);

        /* A burst over the share reads 100. A negative, a number that fits no double and a minute after now are not stored. */
        Assert.Equal(new (DateTime, double?, double?)[] { (At(1), 50.0, null), (At(2), 100.0, null) }, await StoredAsync(store, ct));
        var url = Assert.Single(handler.Urls);
        Assert.Contains("alloydb.googleapis.com/instance/cpu/average_utilization", url, StringComparison.Ordinal);
        Assert.Contains("resource.labels.project_id=\"orders-project\"", url, StringComparison.Ordinal);
        Assert.Contains("instance_id=\"orders-primary\"", url, StringComparison.Ordinal);
        Assert.Contains("resource.labels.cluster_id=\"orders-cluster\" AND resource.labels.location=\"us-east1\"", url, StringComparison.Ordinal);
    });

    [Fact]
    public async Task AProjectOffTheList_MakesNoTokenRequestAndNoHttpRequest()
    {
        Allow("another-project");
        var token = new FakeToken();
        var handler = new FakeHandler(_ => Json("{}"));
        await using var unused = NpgsqlDataSource.Create("Host=localhost;Port=1;Database=unused");

        await Assert.ThrowsAsync<GoogleCloudPreconditionException>(() => Ingestor(unused, handler, token)
            .IngestAsync(ServerId, "orders", CloudSql, false, TestContext.Current.CancellationToken));

        Assert.Empty(handler.Urls);
        Assert.Equal(0, token.Requests);
    }

    [Fact]
    public Task AnUnknownInstance_StoresNothing_AndARefusalNeverCarriesTheToken() => WithStoreAsync(async (store, ct) =>
    {
        var refuse = false;
        var handler = new FakeHandler(_ => refuse
            ? new HttpResponseMessage(HttpStatusCode.Forbidden) { Content = new StringContent(TokenText) }
            : Json("{\"unit\":\"10^2.%\"}"));
        var ingestor = Ingestor(store, handler, new FakeToken());
        Assert.Equal(0, (await ingestor.IngestAsync(ServerId, "orders", CloudSql, false, ct)).Rows);

        refuse = true;
        var fault = await Assert.ThrowsAsync<GoogleCloudPreconditionException>(() => ingestor.IngestAsync(ServerId, "orders", CloudSql, false, ct));
        Assert.DoesNotContain(TokenText, fault.ToString(), StringComparison.Ordinal);
        Assert.Empty(await StoredAsync(store, ct));
    });
}
