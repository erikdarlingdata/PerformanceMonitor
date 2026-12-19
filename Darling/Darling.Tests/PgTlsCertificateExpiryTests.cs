/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Net.Security;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12189: the TLS certificate a monitored PostgreSQL server presents. The pure arms (grade, block, handshake capture) run anywhere, the live arm
/// (V387's table, the store write and read, the fact) needs <c>DARLING_TEST_PG</c>.
/// #1776 own-store: the live test mints its own database through <c>ScratchPostgres</c>.
/// </summary>
public sealed class PgTlsCertificateExpiryTests
{
    private const int ServerId = 912189;
    private const string ServerName = "tls-cert-expiry";

    private static Fact Fact(double days, bool stale = false) => new()
    {
        Source = PgTargetSources.KernelSource,
        Key = PgTargetFactKeys.TlsCertificateExpiry,
        Value = days,
        Metadata = { [PgTargetScorer.TlsCertStaleKey] = stale ? 1 : 0 },
    };

    [Theory]
    [InlineData(40.0, false, 0.0)]
    [InlineData(20.0, false, 0.6)]
    [InlineData(5.0, false, 1.5)]
    [InlineData(-2.0, false, 1.5)]
    [InlineData(5.0, true, 0.0)]
    public void TheDaysLeft_Grade_ClearWarningCriticalExpiredAndStale(double days, bool stale, double expected) =>
        Assert.Equal(expected, PgTargetScorer.ScoreBase(Fact(days, stale)));

    [Fact]
    public void TheToolBlock_SaysWhyThereIsNoCertificate_AndWhenItIsStale()
    {
        var now = new DateTime(2026, 12, 19, 12, 0, 0, DateTimeKind.Utc);
        static string Read(object block, string name) =>
            JsonSerializer.SerializeToElement(block).TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.String ? value.GetString()! : "";

        var none = PgTlsCertificateBlock.Build(new PgServerCertificateTable.Row(now, PgServerCertificateTable.StateNone, null, null, null, null, null), now);
        Assert.Equal("not_collected", Read(none, "status"));
        Assert.Equal("connection does not use TLS", Read(none, "reason"));

        var fresh = new PgServerCertificateTable.Row(now.AddHours(-1), PgServerCertificateTable.StatePresented, now.AddDays(-300), now.AddDays(5), "CN=db", "CN=ca", "AB12");
        var ok = JsonSerializer.SerializeToElement(PgTlsCertificateBlock.Build(fresh, now));
        Assert.Equal("ok", ok.GetProperty("status").GetString());
        Assert.Equal("within_7_days", ok.GetProperty("expiry").GetString());
        Assert.Equal(5, ok.GetProperty("days_left").GetInt32());

        Assert.Equal("stale", Read(PgTlsCertificateBlock.Build(fresh with { SeenUtc = now.AddDays(-3) }, now), "status"));
        Assert.Equal("expired", Read(PgTlsCertificateBlock.Build(fresh with { NotAfterUtc = now.AddDays(-1) }, now), "expiry"));
    }

    [Fact]
    public void TheHandshakeCapture_RecordsASelfSignedCertificatesDates_EvenWhenTheChainFails()
    {
        PostgresServerCertificateObserver.Clear();
        using var key = RSA.Create(2048);
        var request = new CertificateRequest("CN=capture-test", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        var notAfter = DateTimeOffset.UtcNow.AddDays(20);
        using var certificate = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-10), notAfter);

        var settings = new NpgsqlConnectionStringBuilder { Host = "capture.invalid", Port = 5499, SslMode = SslMode.Require };
        var options = new SslClientAuthenticationOptions { RemoteCertificateValidationCallback = (_, _, _, _) => true };
        PostgresTlsChainPolicy.ApplyChainPolicy(options, settings);

        /* Npgsql's Require and Prefer callback returns true whatever the chain says; the capture runs before it, with the chain errors set. */
        Assert.True(options.RemoteCertificateValidationCallback!(this, certificate, null, SslPolicyErrors.RemoteCertificateChainErrors));

        var seen = PostgresServerCertificateObserver.Get("capture.invalid", 5499);
        Assert.NotNull(seen);
        Assert.Equal(certificate.NotAfter.ToUniversalTime(), seen!.NotAfterUtc);
        Assert.Equal("CN=capture-test", seen.Subject);
        Assert.Equal(certificate.Thumbprint, seen.Thumbprint);
        Assert.Null(PostgresServerCertificateObserver.Get("capture.invalid", 5498));
    }

    [Fact]
    public async Task APlantedCertificateRow_ReachesTheFact_OnAStoreAtV387()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the TLS certificate live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.Postgres, 17, ct);

        /* The row's foreign key points at the registry the service reads its targets from. */
        await using (var register = new NpgsqlCommand(
            "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES (912189, 'tls-cert-expiry', 'host-912189')", connection))
        {
            await register.ExecuteNonQueryAsync(ct);
        }

        Assert.Equal(387, PgServerCertificateTable.Version);
        Assert.Equal(PgServerCertificateTable.Version, StorageVersion.SchemaVersion);
        /* The viewer's own probe path (the reader's column list, not the reflected map) says a migrated store is V387: a probe that dropped the sentinel mapped it to 377 and the connect gate refused it. */
        await using (var viewer = new ViewerDataService(scratch.ConnectionString))
        {
            Assert.Equal(PgServerCertificateTable.Version, await viewer.GetStoreSchemaVersionAsync(ct));
        }

        await using (var exists = new NpgsqlCommand("SELECT to_regclass('config.pg_server_certificate') IS NOT NULL", connection))
        {
            Assert.True((bool)(await exists.ExecuteScalarAsync(ct))!);
        }

        var now = DateTime.UtcNow;
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var certificate = new PostgresServerCertificateObserver.Snapshot(now.AddDays(-340), now.AddDays(20), "CN=db", "CN=ca", "AB12", now.AddHours(-1));
        await PgServerCertificateTable.UpsertAsync(postgres, ServerId, PgServerCertificateTable.StatePresented, certificate.SeenUtc, certificate, ct);
        /* A second write replaces the row: one row per server. */
        await PgServerCertificateTable.UpsertAsync(postgres, ServerId, PgServerCertificateTable.StatePresented, certificate.SeenUtc, certificate, ct);

        var row = await PgServerCertificateTable.ReadAsync(postgres, ServerId, ct);
        Assert.Equal("CN=db", row!.Subject);
        Assert.Equal(DateTimeKind.Utc, row.NotAfterUtc!.Value.Kind);

        var context = new AnalysisContext
        {
            ServerId = ServerId, ServerName = ServerName, TimeRangeStart = now.AddHours(-1), TimeRangeEnd = now, ServerUtcOffset = TimeSpan.Zero,
            Coverage = new WindowCoverage { NominalMs = 3_600_000, ObservedMs = 3_600_000, SampleCount = 4 },
        };
        var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(context);
        var fact = Assert.Single(facts, f => f.Key == PgTargetFactKeys.TlsCertificateExpiry);
        Assert.InRange(fact.Value, 19.9, 20.1);
        Assert.Equal(0, fact.Metadata[PgTargetScorer.TlsCertStaleKey]);
        Assert.Equal(0.6, PgTargetScorer.ScoreBase(fact));
    }
}
