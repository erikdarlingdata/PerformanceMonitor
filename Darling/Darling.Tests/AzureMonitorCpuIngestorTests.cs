/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Azure.Core;
using Azure.Identity;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12299 part B: the Azure Monitor read of an Azure flexible server's CPU and memory. A fake handler and a fake credential stand in for Azure, so
/// the tests state what is asked of it and what is stored. The live ones mint their own store (#1776 own-store, through <c>ScratchPostgres</c>).
/// </summary>
public sealed class AzureMonitorCpuIngestorTests : IDisposable
{
    private const string Subscription = "11111111-2222-3333-4444-555555555555";
    private const string ResourceId = "/subscriptions/" + Subscription + "/resourceGroups/rg-data/providers/Microsoft.DBforPostgreSQL/flexibleServers/orders-db";
    private const string Host = "orders-db.postgres.database.azure.com";
    private const string TokenText = "eyJ-token-text-that-must-never-be-logged";
    private static readonly DateTime Now = new(2026, 12, 20, 10, 5, 30, DateTimeKind.Utc);

    private readonly AzureSubscriptionAllowlist _saved = AzureSubscriptionAllowlist.Current;

    public AzureMonitorCpuIngestorTests() => AzureSubscriptionAllowlist.Current = AzureSubscriptionAllowlist.From(new[] { Subscription });

    public void Dispose() => AzureSubscriptionAllowlist.Current = _saved;

    private sealed class FakeCredential : TokenCredential
    {
        public int Requests;

        public override AccessToken GetToken(TokenRequestContext requestContext, CancellationToken cancellationToken) => Token();

        public override ValueTask<AccessToken> GetTokenAsync(TokenRequestContext requestContext, CancellationToken cancellationToken) => new(Token());

        private AccessToken Token()
        {
            Interlocked.Increment(ref Requests);
            return new AccessToken(TokenText, DateTimeOffset.UtcNow.AddHours(1));
        }
    }

    private sealed class FakeHandler(Func<HttpRequestMessage, HttpResponseMessage> answer) : HttpMessageHandler
    {
        public readonly List<HttpRequestMessage> Seen = new();

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Seen.Add(request);
            return Task.FromResult(answer(request));
        }
    }

    private static string Metrics(params int[] minutes)
    {
        string Series(string name, int offset)
        {
            var points = new List<string>();
            foreach (var minute in minutes)
            {
                points.Add($"{{\"timeStamp\":\"2026-12-20T10:{minute:00}:00Z\",\"average\":{minute + offset}.5}}");
            }

            return $"{{\"name\":{{\"value\":\"{name}\"}},\"timeseries\":[{{\"data\":[{string.Join(",", points)}]}}]}}";
        }

        return "{\"value\":[" + Series("cpu_percent", 10) + "," + Series("memory_percent", 20) + "]}";
    }

    private static HttpResponseMessage Json(string body) => new(HttpStatusCode.OK) { Content = new StringContent(body) };

    private static AzureMonitorCpuIngestor Ingestor(NpgsqlDataSource store, FakeHandler handler, FakeCredential credential)
        => new(store, new HttpClient(handler), () => credential) { UtcNow = () => Now };

    private static async Task<NpgsqlDataSource> StoreAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PerformanceMonitor.Darling.Storage.PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO config.config_monitored_servers (server_id, name, host, is_enabled) VALUES (912391, 'orders-db', 'orders-db', TRUE)");
        }

        return NpgsqlDataSource.Create(scratch.ConnectionString);
    }

    private static async Task<List<(DateTime Minute, double? Cpu, double? Memory, long? HostMemory)>> StoredAsync(NpgsqlDataSource store, CancellationToken ct)
    {
        var rows = new List<(DateTime, double?, double?, long?)>();
        await using var command = store.CreateCommand(
            "SELECT sample_time, cpu_percent, memory_percent, memory_total_bytes FROM collect.pg_cpu_utilization WHERE server_id = 912391 ORDER BY sample_time");
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add((reader.GetDateTime(0), reader.IsDBNull(1) ? null : reader.GetDouble(1), reader.IsDBNull(2) ? null : reader.GetDouble(2),
                reader.IsDBNull(3) ? null : reader.GetInt64(3)));
        }

        return rows;
    }

    [Fact]
    public async Task TheRead_WritesOneRowPerMinuteWithBothFigures_AndASecondRunOverTheSameWindowWritesNone()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the Azure Monitor live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var store = await StoreAsync(scratch, ct);
        var credential = new FakeCredential();
        var window = Metrics(0, 1, 2);
        var handler = new FakeHandler(_ => Json(window));
        var ingestor = Ingestor(store, handler, credential);

        var first = await ingestor.IngestAsync(912391, "orders-db", Host, ResourceId, ct);

        Assert.Equal(3, first.Rows);
        var request = Assert.Single(handler.Seen);
        Assert.Equal("Bearer", request.Headers.Authorization!.Scheme);
        Assert.Equal(TokenText, request.Headers.Authorization.Parameter);
        var url = request.RequestUri!.ToString();
        Assert.StartsWith("https://management.azure.com" + ResourceId + "/providers/Microsoft.Insights/metrics?api-version=2023-10-01", url, StringComparison.Ordinal);
        Assert.Contains("metricnames=cpu_percent,memory_percent", url, StringComparison.Ordinal);
        Assert.Contains("interval=PT1M", url, StringComparison.Ordinal);
        Assert.Contains("aggregation=Average", url, StringComparison.Ordinal);
        Assert.Contains("timespan=2026-12-20T09:50:30Z/2026-12-20T10:05:30Z", url, StringComparison.Ordinal);

        var stored = await StoredAsync(store, ct);
        Assert.Equal(3, stored.Count);
        Assert.Equal(new DateTime(2026, 12, 20, 10, 1, 0), stored[1].Minute);
        Assert.Equal(11.5, stored[1].Cpu);
        Assert.Equal(21.5, stored[1].Memory);
        Assert.All(stored, row => Assert.Null(row.HostMemory));

        /* The same window again: the read starts at the newest stored minute and keeps only later ones, so nothing is written twice. */
        var second = await ingestor.IngestAsync(912391, "orders-db", Host, ResourceId, ct);
        Assert.Equal(0, second.Rows);
        Assert.Contains("timespan=2026-12-20T10:02:00Z/", handler.Seen[1].RequestUri!.ToString(), StringComparison.Ordinal);
        Assert.Equal(3, (await StoredAsync(store, ct)).Count);

        /* A new minute is the only one added. */
        window = Metrics(0, 1, 2, 3);
        var third = await ingestor.IngestAsync(912391, "orders-db", Host, ResourceId, ct);
        Assert.Equal(1, third.Rows);
        Assert.Equal(4, (await StoredAsync(store, ct)).Count);
    }

    [Theory]
    [InlineData("subscriptionLeftTheList")]
    [InlineData("hostNoLongerMatches")]
    public async Task ARefusedStoredId_MakesNoTokenRequestAndNoHttpRequest_AndIsAPrecondition(string refusal)
    {
        AzureSubscriptionAllowlist.Current = refusal == "subscriptionLeftTheList"
            ? AzureSubscriptionAllowlist.From(new[] { "99999999-2222-3333-4444-555555555555" })
            : AzureSubscriptionAllowlist.From(new[] { Subscription });
        var host = refusal == "hostNoLongerMatches" ? "other-db.postgres.database.azure.com" : Host;
        var credential = new FakeCredential();
        var handler = new FakeHandler(_ => Json(Metrics(0)));
        await using var unused = NpgsqlDataSource.Create("Host=localhost;Port=1;Database=unused");

        var fault = await Assert.ThrowsAsync<AzureMonitorPreconditionException>(
            () => Ingestor(unused, handler, credential).IngestAsync(912391, "orders-db", host, ResourceId, TestContext.Current.CancellationToken));

        Assert.Empty(handler.Seen);
        Assert.Equal(0, credential.Requests);
        Assert.Contains(refusal == "subscriptionLeftTheList" ? "allowedAzureSubscriptions" : "no longer passes its checks", fault.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(HttpStatusCode.Forbidden, "Monitoring Reader")]
    [InlineData(HttpStatusCode.Unauthorized, "Monitoring Reader")]
    [InlineData(HttpStatusCode.NotFound, "no server")]
    public async Task ARefusalOrAMissingServer_IsAPreconditionThatNeverCarriesTheToken(HttpStatusCode status, string expected)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the Azure Monitor live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var store = await StoreAsync(scratch, ct);
        var handler = new FakeHandler(_ => new HttpResponseMessage(status) { Content = new StringContent("{\"error\":\"" + TokenText + "\"}") });

        var fault = await Assert.ThrowsAsync<AzureMonitorPreconditionException>(
            () => Ingestor(store, handler, new FakeCredential()).IngestAsync(912391, "orders-db", Host, ResourceId, ct));

        Assert.Contains(expected, fault.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(TokenText, fault.ToString(), StringComparison.Ordinal);
        Assert.Empty(await StoredAsync(store, ct));
    }

    [Fact]
    public async Task ATooManyRequestsOrAServerFault_IsAnErrorForThisRun_NotAPrecondition()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the Azure Monitor live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var store = await StoreAsync(scratch, ct);

        foreach (var status in new[] { HttpStatusCode.TooManyRequests, HttpStatusCode.BadGateway })
        {
            var handler = new FakeHandler(_ => new HttpResponseMessage(status));
            var fault = await Assert.ThrowsAsync<InvalidOperationException>(
                () => Ingestor(store, handler, new FakeCredential()).IngestAsync(912391, "orders-db", Host, ResourceId, ct));
            Assert.Contains(((int)status).ToString(System.Globalization.CultureInfo.InvariantCulture), fault.Message, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void AServicePrincipal_ResolvesItsSecretFromAnEnvOrFileReference_AndAMissingOneIsAPreconditionNotACrash()
    {
        const string variable = "DARLING_TEST_AZURE_SP_SECRET_12299";
        var config = new AzureMonitorConfig
        {
            Credential = AzureMonitorConfig.CredentialServicePrincipal,
            TenantId = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
            ClientId = "bbbbbbbb-bbbb-cccc-dddd-eeeeeeeeeeee",
            Secret = "env:" + variable,
        };

        Environment.SetEnvironmentVariable(variable, null);
        var missingVariable = Assert.Throws<AzureMonitorPreconditionException>(() => AzureMonitorCredentials.Build(config));
        Assert.Contains("azureMonitor.secret", missingVariable.Message, StringComparison.Ordinal);

        try
        {
            Environment.SetEnvironmentVariable(variable, "not-a-real-secret-value");
            Assert.IsType<ClientSecretCredential>(AzureMonitorCredentials.Build(config));
        }
        finally
        {
            Environment.SetEnvironmentVariable(variable, null);
        }

        var path = Path.Combine(Path.GetTempPath(), "darling-azure-secret-" + Guid.NewGuid().ToString("N") + ".txt");
        config.Secret = "file:" + path;
        Assert.Throws<AzureMonitorPreconditionException>(() => AzureMonitorCredentials.Build(config));

        File.WriteAllText(path, "not-a-real-secret-value\n");
        try
        {
            Assert.IsType<ClientSecretCredential>(AzureMonitorCredentials.Build(config));
        }
        finally
        {
            File.Delete(path);
        }
    }
}
