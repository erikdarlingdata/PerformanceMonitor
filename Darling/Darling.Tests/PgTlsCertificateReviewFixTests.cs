/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12189 review fixes: the certificate capture never changes a handshake's verdict, a server this process has not reached keeps its stored row, a
/// server that stopped offering TLS stops showing its certificate, a failed write warns (once an hour), a certificate that starts in the future grades
/// critical, the daily probe of a server whose connection verifies the certificate, and the finding's way to the alert sender.
/// </summary>
/* #1776 own-store: the live tests mint their own scratch database through ScratchPostgres. */
[Collection("timing")]
public sealed class PgTlsCertificateReviewFixTests
{
    private const int ServerId = 912190;

    private static X509Certificate2 SelfSigned(string name, DateTimeOffset notBefore, DateTimeOffset notAfter)
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest("CN=" + name, key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        using var created = request.CreateSelfSigned(notBefore, notAfter);
        /* A key SslStream can use on Windows: an exported and reloaded PKCS#12, not the ephemeral key. */
        return X509CertificateLoader.LoadPkcs12(created.Export(X509ContentType.Pfx), null);
    }

    private static Fact Fact(double days, bool notYetValid) => new()
    {
        Source = PgTargetSources.KernelSource,
        Key = PgTargetFactKeys.TlsCertificateExpiry,
        Value = days,
        Metadata = { [PgTargetScorer.TlsCertStaleKey] = 0, [PgTargetScorer.TlsCertNotYetValidKey] = notYetValid ? 1 : 0 },
    };

    private sealed class WorkerLog : ILogger<DarlingWorker>
    {
        public List<LogLevel> Levels { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            lock (Levels)
            {
                Levels.Add(logLevel);
            }
        }
    }

    private static DarlingWorker NewWorker(ILogger<DarlingWorker> logger, NpgsqlDataSource store) =>
        new(logger, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(), new MonitoredServerRegistryState(), new CollectorRuntimeState(),
            new WebTlsCertificateState(), new BaselineCache(), new ReadLatencyAccumulator())
        {
            StoreForTests = store,
        };

    private static ServerRuntime Runtime(string connectionString)
    {
        var config = new MonitoredServer { Name = "tls-review", Host = "tls-review-host", Engine = "postgres" };
        return new ServerRuntime
        {
            Config = config,
            ConnectionString = connectionString,
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql },
            StorageName = "tls-review",
            ServerId = ServerId,
        };
    }

    private static int ClosedPort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    /// <summary>Fix 1: a certificate the capture cannot read must not turn an accepted handshake into a failed one.</summary>
    [Fact]
    public void ACaptureThatThrows_LeavesTheHandshakeVerdictAsTheInnerCallbackGaveIt()
    {
        PostgresServerCertificateObserver.Clear();
        var disposed = SelfSigned("disposed", DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(30));
        disposed.Dispose();
        var settings = new NpgsqlConnectionStringBuilder { Host = "throwing-capture.invalid", Port = 5497, SslMode = SslMode.Require };

        foreach (var verdict in new[] { true, false })
        {
            var options = new SslClientAuthenticationOptions();
            /* The inner callback of Prefer and Require answers true to a missing certificate, so the policy wraps it; this one answers the verdict under test for a real one. */
            options.RemoteCertificateValidationCallback = (_, certificate, _, _) => certificate is null ? true : verdict;
            PostgresTlsChainPolicy.ApplyChainPolicy(options, settings);
            Assert.Equal(verdict, options.RemoteCertificateValidationCallback!(this, disposed, null, SslPolicyErrors.None));
        }

        Assert.Null(PostgresServerCertificateObserver.Get("throwing-capture.invalid", 5497));
    }

    /// <summary>Fix 4: a failed write warns, and warns once an hour for a server, not once per sweep.</summary>
    [Fact]
    public async Task AFailedCertificateWrite_WarnsOnce_NotOnEverySweep()
    {
        var port = ClosedPort();
        var store = NpgsqlDataSource.Create($"Host=127.0.0.1;Port={port};Database=x;Username=x;Timeout=2;Pooling=false");
        var log = new WorkerLog();
        var worker = NewWorker(log, store);
        var runtime = Runtime($"Host=127.0.0.1;Port={port};Database=x;Username=x;SSL Mode=Disable");

        await worker.RecordServerCertificateAsync(runtime, TestContext.Current.CancellationToken);
        await worker.RecordServerCertificateAsync(runtime, TestContext.Current.CancellationToken);

        Assert.Single(log.Levels, level => level == LogLevel.Warning);
    }

    /// <summary>Fix 5: a certificate that starts in the future grades critical and the block says so.</summary>
    [Fact]
    public void ACertificateThatStartsInTheFuture_GradesCritical_AndTheBlockSaysNotYetValid()
    {
        Assert.Equal(PgTargetScorer.TlsCertCriticalScore, PgTargetScorer.ScoreBase(Fact(200, notYetValid: true)));
        Assert.Equal(0.0, PgTargetScorer.ScoreBase(Fact(200, notYetValid: false)));

        var advice = PgTargetAdvice.Compose(
            PgTargetFactKeys.TlsCertificateExpiry,
            new Dictionary<string, Fact> { [PgTargetFactKeys.TlsCertificateExpiry] = Fact(200, notYetValid: true) })!;
        Assert.Contains("not valid yet", advice.Headline, StringComparison.Ordinal);

        var now = new DateTime(2026, 12, 19, 12, 0, 0, DateTimeKind.Utc);
        var row = new PgServerCertificateTable.Row(now.AddHours(-1), PgServerCertificateTable.StatePresented, now.AddDays(3), now.AddDays(300), "CN=db", "CN=ca", "AB12");
        var block = JsonSerializer.SerializeToElement(PgTlsCertificateBlock.Build(row, now));
        Assert.Equal("not_yet_valid", block.GetProperty("expiry").GetString());
        Assert.True(block.GetProperty("not_yet_valid").GetBoolean());
    }

    /// <summary>Fixes 2 and 3, on a real store: an unreached server keeps its row, and a plaintext open replaces it with none.</summary>
    [Fact]
    public async Task APreferServer_KeepsItsRowUntilReached_AndShowsNoneOnceAPlaintextOpenIsSeen()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the certificate row live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using (var register = new NpgsqlCommand(
            $"INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ({ServerId}, 'tls-review', 'host-{ServerId}')", connection))
        {
            await register.ExecuteNonQueryAsync(ct);
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var now = DateTime.UtcNow;
        var good = new PostgresServerCertificateObserver.Snapshot(now.AddDays(-300), now.AddDays(20), "CN=db", "CN=ca", "AB12", now.AddHours(-1));
        await PgServerCertificateTable.UpsertAsync(postgres, ServerId, PgServerCertificateTable.StatePresented, good.SeenUtc, good, ct);
        var worker = NewWorker(NullLogger<DarlingWorker>.Instance, postgres);

        /* Fix 2: Prefer, no handshake recorded, the server down. The sweep probes in the background, learns nothing and leaves the row. */
        PostgresServerCertificateObserver.Clear();
        var down = Runtime($"Host=127.0.0.1;Port={ClosedPort()};Database=x;Username=x;SSL Mode=Prefer;Timeout=2");
        await worker.RecordServerCertificateAsync(down, ct);
        await (worker.LastTargetCertificateProbe ?? Task.CompletedTask);
        Assert.Equal(PgServerCertificateTable.StatePresented, (await PgServerCertificateTable.ReadAsync(postgres, ServerId, ct))!.State);

        /* Fix 3: a certificate recorded, then a plaintext session opened to the same host and port (the store's own server speaks no TLS in the test). */
        var target = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SslMode = SslMode.Prefer };
        using var certificate = SelfSigned("was-tls", DateTimeOffset.UtcNow.AddDays(-5), DateTimeOffset.UtcNow.AddDays(20));
        PostgresServerCertificateObserver.Record(target.Host, target.Port, certificate);
        Assert.NotNull(PostgresServerCertificateObserver.Get(target.Host, target.Port));

        var plain = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SslMode = SslMode.Disable };
        await using (var session = new NpgsqlConnection(plain.ConnectionString))
        {
            await session.OpenAsync(ct);
            PostgresTargetProvider.NoteTls(session, target);
        }

        Assert.Null(PostgresServerCertificateObserver.Get(target.Host, target.Port));
        await worker.RecordServerCertificateAsync(Runtime(target.ConnectionString), ct);
        Assert.Equal(PgServerCertificateTable.StateNone, (await PgServerCertificateTable.ReadAsync(postgres, ServerId, ct))!.State);
    }

    /// <summary>
    /// Review fix (round 1): a pooled session handshakes once, so a healthy server whose last handshake is older than the stale window must stay fresh
    /// while the ticks keep finding its session encrypted. Without the tick's confirmation the same snapshot reads stale, and an unencrypted tick
    /// (the test store speaks no TLS) moves nothing.
    /// </summary>
    [Fact]
    public async Task AHealthyPooledServer_WhoseLastHandshakeIsOlderThanTheStaleWindow_IsNotStale_WhileTicksConfirmTls()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the certificate staleness live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, "tls-review", MonitoredEngineKind.Postgres, 17, ct);
        await using (var register = new NpgsqlCommand(
            $"INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ({ServerId}, 'tls-review', 'host-{ServerId}')", connection))
        {
            await register.ExecuteNonQueryAsync(ct);
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        const string host = "pooled-healthy.invalid";
        const int port = 5499;
        var target = Runtime($"Host={host};Port={port};Database=x;Username=x;SSL Mode=Require");
        var now = DateTime.UtcNow;
        var handshake = new PostgresServerCertificateObserver.Snapshot(now.AddDays(-300), now.AddDays(20), "CN=db", "CN=ca", "AB12", now.AddHours(-49));

        async Task<double> StaleAfterSweepAsync(DarlingWorker worker)
        {
            await worker.RecordServerCertificateAsync(target, ct);
            var context = new AnalysisContext
            {
                ServerId = ServerId, ServerName = "tls-review", TimeRangeStart = DateTime.UtcNow.AddHours(-1), TimeRangeEnd = DateTime.UtcNow, ServerUtcOffset = TimeSpan.Zero,
                Coverage = new WindowCoverage { NominalMs = 3_600_000, ObservedMs = 3_600_000, SampleCount = 4 },
            };
            var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(context);
            return Assert.Single(facts, f => f.Key == PgTargetFactKeys.TlsCertificateExpiry).Metadata[PgTargetScorer.TlsCertStaleKey];
        }

        /* Control: the handshake is 49 hours old and nothing since has said the session is encrypted, so the row reads stale. */
        PostgresServerCertificateObserver.Plant(host, port, handshake);
        Assert.Equal(1, await StaleAfterSweepAsync(NewWorker(NullLogger<DarlingWorker>.Instance, postgres)));

        /* An unencrypted session (the store's own server speaks no TLS here) confirms nothing, and a session whose answer is not true neither: the snapshot keeps its time. */
        var plainSettings = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SslMode = SslMode.Disable };
        PostgresServerCertificateObserver.Plant(plainSettings.Host, plainSettings.Port, handshake);
        await using (var plain = new NpgsqlConnection(plainSettings.ConnectionString))
        {
            await plain.OpenAsync(ct);
            await PostgresTargetProvider.ConfirmTlsStillInUseAsync(plain, ct);
        }

        Assert.Equal(handshake, PostgresServerCertificateObserver.Get(plainSettings.Host, plainSettings.Port));
        PostgresServerCertificateObserver.NotePlaintext(plainSettings.Host, plainSettings.Port); /* the store's server really is plaintext: leave no planted certificate behind */
        PostgresTargetProvider.ApplyTlsConfirmation(false, host, port);
        Assert.Equal(handshake, PostgresServerCertificateObserver.Get(host, port));

        /* A tick that finds the session still encrypted moves the seen time and nothing else, and the next sweep writes a fresh row. */
        PostgresTargetProvider.ApplyTlsConfirmation(true, host, port);
        var confirmed = PostgresServerCertificateObserver.Get(host, port)!;
        Assert.Equal(handshake with { SeenUtc = confirmed.SeenUtc }, confirmed);
        Assert.True(DateTime.UtcNow - confirmed.SeenUtc < TimeSpan.FromMinutes(1));
        Assert.Equal(0, await StaleAfterSweepAsync(NewWorker(NullLogger<DarlingWorker>.Instance, postgres)));
    }

    /// <summary>A one-connection server: reads the 8-byte SSLRequest, answers <paramref name="answer"/>, and on S serves <paramref name="certificate"/>.</summary>
    private static async Task<(byte[] Request, bool Handshaken)> ServeOnceAsync(TcpListener listener, byte answer, X509Certificate2? certificate, CancellationToken ct)
    {
        using var client = await listener.AcceptTcpClientAsync(ct);
        var stream = client.GetStream();
        var request = new byte[8];
        await stream.ReadExactlyAsync(request, ct);
        await stream.WriteAsync(new[] { answer }, ct);
        if (answer != (byte)'S')
        {
            return (request, false);
        }

        await using var tls = new SslStream(stream, leaveInnerStreamOpen: false);
        await tls.AuthenticateAsServerAsync(new SslServerAuthenticationOptions { ServerCertificate = certificate }, ct);
        return (request, true);
    }

    /// <summary>Fix 6: the probe sends the SSLRequest, reads S, handshakes and keeps the leaf certificate, with no startup packet.</summary>
    [Fact]
    public async Task TheProbe_AsksForTls_AndKeepsTheCertificateTheServerPresents()
    {
        var ct = TestContext.Current.CancellationToken;
        using var certificate = SelfSigned("probe-target", DateTimeOffset.UtcNow.AddDays(-10), DateTimeOffset.UtcNow.AddDays(25));
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        try
        {
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            var server = ServeOnceAsync(listener, (byte)'S', certificate, ct);
            var result = await PostgresServerCertificateProbe.ProbeAsync("127.0.0.1", port, TimeSpan.FromSeconds(20), ct);
            var (request, handshaken) = await server;

            Assert.Equal(new byte[] { 0, 0, 0, 8, 0x04, 0xD2, 0x16, 0x2F }, request);
            Assert.True(handshaken);
            Assert.Equal(PostgresServerCertificateProbe.Outcome.Presented, result.Outcome);
            Assert.Equal(certificate.Thumbprint, result.Certificate!.Thumbprint);
            Assert.Equal("CN=probe-target", result.Certificate.Subject);
            Assert.Equal(certificate.NotAfter.ToUniversalTime(), result.Certificate.NotAfterUtc);
        }
        finally
        {
            listener.Stop();
        }
    }

    [Fact]
    public async Task TheProbe_OfAServerThatAnswersN_ReportsNoTls()
    {
        var ct = TestContext.Current.CancellationToken;
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        try
        {
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            var server = ServeOnceAsync(listener, (byte)'N', null, ct);
            var result = await PostgresServerCertificateProbe.ProbeAsync("127.0.0.1", port, TimeSpan.FromSeconds(20), ct);
            await server;

            Assert.Equal(PostgresServerCertificateProbe.Outcome.NoTls, result.Outcome);
            Assert.Null(result.Certificate);
        }
        finally
        {
            listener.Stop();
        }
    }

    [Fact]
    public async Task TheProbe_OfAServerThatNeverAnswers_GivesUpAtItsDeadline()
    {
        var ct = TestContext.Current.CancellationToken;
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        try
        {
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            /* The server accepts and says nothing: the connection stays in the listener's backlog. */
            var clock = Stopwatch.StartNew();
            var result = await PostgresServerCertificateProbe.ProbeAsync("127.0.0.1", port, TimeSpan.FromMilliseconds(500), ct);

            Assert.Equal(PostgresServerCertificateProbe.Outcome.Failed, result.Outcome);
            Assert.True(clock.Elapsed < TimeSpan.FromSeconds(10), $"the probe ran {clock.Elapsed.TotalSeconds:0.0} seconds past a half-second deadline");
        }
        finally
        {
            listener.Stop();
        }
    }

    /// <summary>
    /// #12189 alert: the finding of the certificate fact goes through the real routing gate and the analysis notification service at the shipped settings
    /// (notify bar 1.5, uncorroborated route digest). An expired certificate, one not yet valid and one 5 days from expiry page, because client connections
    /// fail. One 20 days out is the 30-day warning and stays in the digest, and so does the warning when an operator lowers the notify bar under its score.
    /// </summary>
    [Theory]
    [InlineData(-2.0, false, 1)]
    [InlineData(200.0, true, 1)]
    [InlineData(5.0, false, 1)]
    [InlineData(20.0, false, 0)]
    public async Task ACertificateFinding_PagesAtDefaultSettings_OnlyWhenConnectionsFail(double days, bool notYetValid, int expectedPages)
    {
        var severity = PgTargetScorer.ScoreBase(Fact(days, notYetValid));

        static AnalysisFinding Finding(double severity, double days) => new()
        {
            ServerId = 1, ServerName = "PG01", Category = "pg_kernel", StoryPath = "PG_TLS_CERT_EXPIRY", StoryPathHash = "tlscert000000001",
            IncidentId = string.Empty, Severity = severity, Confidence = 0.2, FactCount = 1, RootFactKey = PgTargetFactKeys.TlsCertificateExpiry, RootFactValue = days,
            TimeRangeStart = new DateTime(2026, 12, 19, 1, 0, 0, DateTimeKind.Utc), TimeRangeEnd = new DateTime(2026, 12, 19, 2, 0, 0, DateTimeKind.Utc),
        };

        async Task<int> DeliveredAsync(double? notifySeverity)
        {
            using var endpoint = new CapturingWebhookEndpoint();
            var config = new DarlingConfig();
            config.Webhooks.GenericUrl = endpoint.Url;
            if (notifySeverity is { } bar) config.Analysis.NotifySeverity = bar;
            var settings = new DarlingAlertSettings(config);
            var sender = new DarlingFindingAlertSender(
                settings, new DiscardingHistoryStore(),
                new WebhookAlertService(settings, DarlingAlertDeliverer.Branding, NullLogger<WebhookAlertService>.Instance, new DiscardingHistoryStore()),
                NullLogger.Instance);
            var notifier = new AnalysisNotificationService(sender, settings, f => f.ServerId.ToString(), NullLogger<AnalysisNotificationService>.Instance);
            await notifier.NotifyAsync([Finding(severity, days)]);
            await notifier.FlushPendingAsync();
            return endpoint.Bodies.Count;
        }

        Assert.Equal(expectedPages, await DeliveredAsync(null));

        var route = FindingRouting.Classify(Finding(severity, days), FindingRoute.Digest, 0.5).Route;
        var persisted = FindingRouting.ClassifyPersisted(PgTargetFactKeys.TlsCertificateExpiry, 0.2, 1, FindingRoute.Digest, severity, 0.5, null).Route;
        Assert.Equal(expectedPages == 1 ? FindingRoute.Page : FindingRoute.Digest, route);
        Assert.Equal(route, persisted);
        /* A lowered notify bar lets the 30-day warning reach the gate, and it still does not page. */
        Assert.Equal(expectedPages, await DeliveredAsync(0.5));
    }
}
