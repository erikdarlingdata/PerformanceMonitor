/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The Patroni REST client. A fake handler answers in the shapes of Patroni 2.1.0, 3.0.4, 4.1.0 and 5.0.0, and a loopback
/// listener stands in where the real handler's own settings are the thing under test.
/// </summary>
public sealed class PatroniClientTests
{
    private const string Identifier = "7412345678901234567";
    private const string Marker = "body-text-that-must-never-be-quoted";

    private static string PatroniBody(string version = "4.1.0", string identifier = Identifier) =>
        $$$"""{"state":"running","role":"replica","database_system_identifier":"{{{identifier}}}","patroni":{"version":"{{{version}}}","scope":"orders","name":"pg2"}}""";

    private static string ClusterBody(string members, string extra = "") => $$"""{"members":[{{members}}],"scope":"orders"{{extra}}}""";

    private const string Leader = """{"name":"pg1","role":"leader","state":"running","api_url":"http://elsewhere.invalid:8008/patroni","timeline":3}""";

    [Theory]
    [InlineData("2.1.0", "replica", "running", """ "lag":0 """, 0L, null, null)]
    [InlineData("3.0.4", "replica", "streaming", """ "lag":16384 """, 16384L, null, null)]
    [InlineData("4.1.0", "quorum_standby", "streaming", """ "lag":10,"lsn":"0/3000060","receive_lag":20,"replay_lag":30 """, 10L, 20L, 30L)]
    [InlineData("5.0.0", "sync_standby", "in archive recovery", """ "lag":"unknown","receive_lag":"unknown","replay_lag":"unknown" """, null, null, null)]
    public async Task ClusterOfEachVersionIsReadWithThreePathsAndNoReturnedAddress(
        string version, string role, string state, string lags, long? lag, long? receive, long? replay)
    {
        var replica = $$"""{"name":"pg2","role":"{{role}}","state":"{{state}}","api_url":"http://elsewhere.invalid:8008/patroni","timeline":3,{{lags}}}""";
        var fake = new FakeHandler((_, path) => path == "/patroni" ? (200, PatroniBody(version)) : (200, ClusterBody(Leader + "," + replica)));

        var result = await fake.Client().ReadClusterAsync(Options("http://pg1:8008"), Identifier, TestContext.Current.CancellationToken);

        Assert.Equal(PatroniStatus.Ok, result.Status);
        Assert.Null(result.Message);
        Assert.Equal(("orders", Identifier, version, true), (result.Scope, result.SystemIdentifier, result.Version, result.IdentifierChecked));
        Assert.False(result.Paused);
        Assert.Equal(new PatroniMember("pg1", "leader", "running", 3, null, null, null), result.Members![0]);
        Assert.Equal(new PatroniMember("pg2", role, state, 3, lag, receive, replay), result.Members[1]);
        Assert.Equal(["GET http://pg1:8008/patroni", "GET http://pg1:8008/cluster"], fake.Requests);
    }

    [Theory]
    [InlineData("""{"name":"m","lag":-1}""", "m", null, null)]
    [InlineData("""{"name":"m","lag":1.5}""", "m", null, null)]
    [InlineData("""{"name":"m","lag":"12","timeline":2}""", "m", 2L, null)]
    [InlineData("""{"name":"m","lag":7,"timeline":"3"}""", "m", null, 7L)]
    [InlineData("""{"name":5,"lag":7}""", null, null, 7L)]
    [InlineData("""{"name":"m"}""", "m", null, null)]
    [InlineData("""{"name":" a\n\u202Eb "}""", "a b", null, null)]
    public async Task AFieldOfTheWrongKindIsNullAndServerTextIsCleaned(string member, string? name, long? timeline, long? lag)
    {
        var fake = new FakeHandler((_, path) => path == "/patroni" ? (200, PatroniBody()) : (200, ClusterBody(member)));

        var result = await fake.Client().ReadClusterAsync(Options("http://pg1:8008"), null, TestContext.Current.CancellationToken);

        var read = Assert.Single(result.Members!);
        Assert.Equal((name, timeline, lag), (read.Name, read.Timeline, read.LagBytes));
    }

    [Theory]
    [InlineData(""" ,"pause":true """, true)]
    [InlineData("", false)]
    [InlineData(""" ,"pause":"true" """, null)]
    public async Task PausedIsReadFromPause(string extra, bool? paused)
    {
        var fake = new FakeHandler((_, path) => path == "/patroni" ? (200, PatroniBody()) : (200, ClusterBody(Leader, extra)));

        var result = await fake.Client().ReadClusterAsync(Options("http://pg1:8008"), Identifier, TestContext.Current.CancellationToken);

        Assert.Equal(paused, result.Paused);
    }

    [Theory]
    [InlineData(100, false)]
    [InlineData(101, true)]
    public async Task MembersAreCappedAndTextIsCutAt256(int count, bool cut)
    {
        var members = string.Join(",", Enumerable.Range(0, count).Select(i => $$"""{"name":"m{{i}}","state":"{{new string('s', 300)}}"}"""));
        var fake = new FakeHandler((_, path) => path == "/patroni" ? (200, PatroniBody()) : (200, ClusterBody(members)));

        var result = await fake.Client().ReadClusterAsync(Options("http://pg1:8008"), Identifier, TestContext.Current.CancellationToken);

        Assert.Equal((100, cut), (result.Members!.Count, result.MembersCut));
        Assert.True(result.Members[0].State!.Length <= 256);
    }

    [Theory]
    [InlineData("""[1,100,"no recovery target specified"]""", 1L, 100L, null, null)]
    [InlineData("""[2,200,"reason","2026-12-01T12:00:00.5+02:00"]""", 2L, 200L, "2026-12-01T10:00:00.5000000", null)]
    [InlineData("""[3,300,"reason","2026-12-01T12:00:00+00:00","pg2"]""", 3L, 300L, "2026-12-01T12:00:00.0000000", "pg2")]
    [InlineData("""[4,"x","reason","not a time",9]""", 4L, null, null, null)]
    public async Task HistoryRowsOfThreeToFiveItemsAreRead(string row, long timeline, long? lsn, string? time, string? leader)
    {
        var fake = new FakeHandler((_, path) => path == "/patroni" ? (200, PatroniBody("2.1.0")) : (200, "[" + row + "]"));

        var result = await fake.Client().ReadHistoryAsync(Options("http://pg1:8008"), Identifier, TestContext.Current.CancellationToken);

        Assert.Equal(PatroniStatus.Ok, result.Status);
        var read = Assert.Single(result.Rows);
        Assert.Equal((timeline, lsn, leader), (read.Timeline!.Value, read.Lsn, read.NewLeader));
        Assert.Equal(time, read.EventTimeUtc?.ToString("yyyy-MM-ddTHH:mm:ss.fffffff", System.Globalization.CultureInfo.InvariantCulture));
        Assert.True(read.EventTimeUtc is null || read.EventTimeUtc.Value.Kind == DateTimeKind.Utc);
        Assert.Equal(["GET http://pg1:8008/patroni", "GET http://pg1:8008/history"], fake.Requests);
    }

    [Theory]
    [InlineData(10_000, false, 1L)]
    [InlineData(10_001, true, 2L)]
    public async Task ALongHistoryKeepsTheNewestRows(int count, bool cut, long first)
    {
        var rows = "[" + string.Join(",", Enumerable.Range(1, count).Select(i => $"[{i},{i},\"r\"]")) + "]";
        var fake = new FakeHandler((_, path) => path == "/patroni" ? (200, PatroniBody()) : (200, rows));

        var result = await fake.Client().ReadHistoryAsync(Options("http://pg1:8008"), Identifier, TestContext.Current.CancellationToken);

        Assert.Equal((10_000, cut), (result.Rows.Count, result.RowsCut));
        Assert.Equal((first, (long)count), (result.Rows[0].Timeline!.Value, result.Rows[^1].Timeline!.Value));
    }

    private const string Deep = "[[[[[[[[[[[[[[[[1]]]]]]]]]]]]]]]]";

    [Theory]
    [InlineData(200, "<html>" + Marker + "</html>", 200, "{}", nameof(PatroniStatus.NotPatroni), "is not a Patroni address. The default port is 8008.")]
    [InlineData(200, "[\"" + Marker + "\"]", 200, "{}", nameof(PatroniStatus.NotPatroni), "is not a Patroni address")]
    [InlineData(200, "{\"patroni\":{\"version\":\"4.1.0\"}}", 200, "{}", nameof(PatroniStatus.NotPatroni), "is not a Patroni address")]
    [InlineData(503, Marker, 200, "{}", nameof(PatroniStatus.Unreachable), "http://pg1:8008: HTTP 503")]
    [InlineData(200, null, 500, Marker, nameof(PatroniStatus.Unreachable), "http://pg1:8008: HTTP 500")]
    [InlineData(200, null, 200, "[\"" + Marker + "\"]", nameof(PatroniStatus.Unreachable), "http://pg1:8008: unreadable answer")]
    [InlineData(200, null, 200, "<html>" + Marker + "</html>", nameof(PatroniStatus.Unreachable), "unreadable answer")]
    [InlineData(200, null, 200, "{\"a\":" + Deep + "}", nameof(PatroniStatus.Unreachable), "unreadable answer")]
    public async Task AnAnswerThatCannotBeUsedSaysWhyWithoutQuotingIt(
        int firstStatus, string? first, int secondStatus, string second, string status, string message)
    {
        var fake = new FakeHandler((_, path) => path == "/patroni" ? (firstStatus, first ?? PatroniBody()) : (secondStatus, second));

        var result = await fake.Client().ReadClusterAsync(Options("http://pg1:8008"), Identifier, TestContext.Current.CancellationToken);

        Assert.Equal(status, result.Status.ToString());
        Assert.Contains(message, result.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(Marker, result.Message, StringComparison.Ordinal);
        Assert.Null(result.Members);
    }

    [Fact]
    public async Task AHistoryThatIsNotAnArrayIsUnreadable()
    {
        var fake = new FakeHandler((_, path) => path == "/patroni" ? (200, PatroniBody()) : (200, "{}"));

        var result = await fake.Client().ReadHistoryAsync(Options("http://pg1:8008"), Identifier, TestContext.Current.CancellationToken);

        Assert.Equal(PatroniStatus.Unreachable, result.Status);
        Assert.Contains("unreadable answer", result.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(Identifier, Identifier, nameof(PatroniStatus.Ok), true)]
    [InlineData("7000000000000000000", Identifier, nameof(PatroniStatus.OtherCluster), true)]
    [InlineData(Identifier, null, nameof(PatroniStatus.Ok), false)]
    [InlineData("", Identifier, nameof(PatroniStatus.Ok), false)]
    public async Task TheSystemIdentifierSaysWhetherTheClusterIsThisOne(string reported, string? expected, string status, bool checkedIdentifier)
    {
        var fake = new FakeHandler((_, path) => path == "/patroni" ? (200, PatroniBody(identifier: reported)) : (200, ClusterBody(Leader)));

        var result = await fake.Client().ReadClusterAsync(Options("http://pg1:8008"), expected, TestContext.Current.CancellationToken);

        Assert.Equal((status, checkedIdentifier), (result.Status.ToString(), result.IdentifierChecked));
        if (status == nameof(PatroniStatus.OtherCluster))
        {
            Assert.Equal("http://pg1:8008 belongs to a different cluster than this server.", result.Message);
            Assert.Null(result.Members);
            Assert.Single(fake.Requests);
        }
    }

    [Theory]
    [InlineData("throw", "throw")]
    [InlineData("ok", "throw")]
    [InlineData("other", "ok")]
    public async Task TheFirstAddressWithAGoodAnswerWinsForBothCalls(string firstPatroni, string firstCluster)
    {
        var fake = new FakeHandler((host, path) =>
        {
            var mode = path == "/patroni" ? firstPatroni : firstCluster;
            if (host == "pg1" && mode == "throw")
            {
                throw new HttpRequestException("no");
            }

            var identifier = host == "pg1" && mode == "other" ? "1" : Identifier;
            return path == "/patroni" ? (200, PatroniBody(identifier: identifier)) : (200, ClusterBody(Leader));
        });

        var result = await fake.Client().ReadClusterAsync(Options("http://pg1:8008", "http://pg2:8008"), Identifier, TestContext.Current.CancellationToken);

        Assert.Equal((PatroniStatus.Ok, "http://pg2:8008"), (result.Status, result.Address));
        Assert.Equal(["GET http://pg2:8008/patroni", "GET http://pg2:8008/cluster"], fake.Requests.Skip(fake.Requests.Count - 2));
    }

    [Fact]
    public async Task AnAddressWithAUserNameIsNotRequested()
    {
        var fake = new FakeHandler((_, _) => (200, PatroniBody()));

        var result = await fake.Client().ReadClusterAsync(Options("http://admin:secret@pg1:8008"), Identifier, TestContext.Current.CancellationToken);

        Assert.Equal(PatroniStatus.Unreachable, result.Status);
        Assert.Contains("user name", result.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("secret", result.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("admin", result.Message, StringComparison.Ordinal);
        Assert.Empty(fake.Requests);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(6)]
    public void OptionsTakeOneToFiveAddresses(int count) =>
        Assert.Throws<ArgumentException>(() => Options(Enumerable.Range(0, count).Select(i => $"http://pg{i}:8008").ToArray()));

    [Fact]
    public async Task ACancelledCallerGetsTheCancellation()
    {
        using var cancel = new CancellationTokenSource();
        var fake = new FakeHandler((_, _) =>
        {
            cancel.Cancel();
            throw new HttpRequestException("no");
        });

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => fake.Client().ReadClusterAsync(Options("http://pg1:8008"), Identifier, cancel.Token));
    }

    [Fact]
    public async Task ALinkLocalAddressIsRefusedInThisClientsOwnWords()
    {
        var result = await new PatroniClient().ReadClusterAsync(Options("http://169.254.1.1:8008"), Identifier, TestContext.Current.CancellationToken);

        Assert.Equal(PatroniStatus.Unreachable, result.Status);
        Assert.Contains("link-local", result.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("webhook", result.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Theory]
    [InlineData("redirect", nameof(PatroniStatus.Unreachable), "HTTP 302")]
    [InlineData("too large", nameof(PatroniStatus.Unreachable), "unreadable answer")]
    [InlineData("slow", nameof(PatroniStatus.Unreachable), "timeout")]
    [InlineData("503", nameof(PatroniStatus.Unreachable), "HTTP 503")]
    [InlineData("closed", nameof(PatroniStatus.Unreachable), "refused")]
    [InlineData("hangs up", nameof(PatroniStatus.Unreachable), "the connection failed")]
    [InlineData("cookie", nameof(PatroniStatus.Ok), null)]
    public async Task TheRealHandlerKeepsToItsLimits(string mode, string status, string? message)
    {
        await using var target = new Loopback(_ => new Answer(200, PatroniBody()));
        await using var server = new Loopback(path => mode switch
        {
            "redirect" => new Answer(302, "", "Location: " + target.Address + path + "\r\n"),
            "too large" => new Answer(200, PatroniBody() + new string(' ', 1024 * 1024)),
            "slow" => new Answer(200, path == "/patroni" ? PatroniBody() : ClusterBody(Leader)) { Delay = TimeSpan.FromSeconds(3) },
            "503" => new Answer(503, PatroniBody()),
            "hangs up" => throw new IOException("no answer"),
            _ => new Answer(200, path == "/patroni" ? PatroniBody() : ClusterBody(Leader), "Set-Cookie: s=1; Path=/\r\n"),
        });
        var address = server.Address;
        if (mode == "closed")
        {
            await server.DisposeAsync();
        }

        var client = mode == "slow" ? new PatroniClient { Timeout = TimeSpan.FromMilliseconds(300) } : new PatroniClient();
        var result = await client.ReadClusterAsync(Options(address), Identifier, TestContext.Current.CancellationToken);

        Assert.Equal(status, result.Status.ToString());
        if (message is not null)
        {
            Assert.Contains(message, result.Message, StringComparison.Ordinal);
        }

        Assert.Empty(target.Requests);
        Assert.DoesNotContain(server.Requests, r => r.Contains("Cookie:", StringComparison.OrdinalIgnoreCase));
    }

    [Theory]
    [InlineData(false, nameof(PatroniStatus.Unreachable))]
    [InlineData(true, nameof(PatroniStatus.Ok))]
    public async Task ASelfSignedCertificateIsReadOnlyWhenTheEntryTrustsIt(bool trust, string status)
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest("CN=127.0.0.1", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        using var created = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddMinutes(-5), DateTimeOffset.UtcNow.AddHours(1));
        using var certificate = X509CertificateLoader.LoadPkcs12(created.Export(X509ContentType.Pfx), null);
        await using var server = new Loopback(path => new Answer(200, path == "/patroni" ? PatroniBody() : ClusterBody(Leader)), certificate);
        var options = new PatroniOptions([new Uri(server.Address)], trust);

        var result = await new PatroniClient().ReadClusterAsync(options, Identifier, TestContext.Current.CancellationToken);

        Assert.Equal(status, result.Status.ToString());
        if (!trust)
        {
            Assert.Contains("TLS failed", result.Message, StringComparison.Ordinal);
        }
    }

    private static PatroniOptions Options(params string[] addresses) => new(addresses.Select(a => new Uri(a)).ToList(), false);

    private sealed class FakeHandler(Func<string, string, (int Status, string Body)> answer) : HttpMessageHandler
    {
        public List<string> Requests { get; } = [];

        public PatroniClient Client() => new(new HttpClient(this), new HttpClient(this));

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Requests.Add(request.Method + " " + request.RequestUri);
            var (status, body) = answer(request.RequestUri!.Host, request.RequestUri.AbsolutePath);
            return Task.FromResult(new HttpResponseMessage((HttpStatusCode)status) { Content = new StringContent(body) });
        }
    }

    private sealed record Answer(int Status, string Body, string Headers = "")
    {
        public TimeSpan Delay { get; init; }
    }

    /// <summary>A loopback HTTP or HTTPS server: one request per connection.</summary>
    private sealed class Loopback : IAsyncDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly CancellationTokenSource _stop = new();
        private readonly Func<string, Answer> _answer;
        private readonly X509Certificate2? _certificate;
        private bool _disposed;

        public Loopback(Func<string, Answer> answer, X509Certificate2? certificate = null)
        {
            _answer = answer;
            _certificate = certificate;
            _listener.Start();
            Address = (certificate is null ? "http" : "https") + "://127.0.0.1:" + ((IPEndPoint)_listener.LocalEndpoint).Port;
            _ = Task.Run(AcceptAsync);
        }

        public string Address { get; }

        public ConcurrentQueue<string> Requests { get; } = new();

        private async Task AcceptAsync()
        {
            try
            {
                while (!_stop.IsCancellationRequested)
                {
                    var client = await _listener.AcceptTcpClientAsync(_stop.Token);
                    _ = Task.Run(() => ServeAsync(client));
                }
            }
            catch (Exception) when (_stop.IsCancellationRequested)
            {
            }
        }

        private async Task ServeAsync(TcpClient client)
        {
            try
            {
                using var owned = client;
                Stream stream = client.GetStream();
                if (_certificate is not null)
                {
                    var tls = new SslStream(stream);
                    await tls.AuthenticateAsServerAsync(new SslServerAuthenticationOptions { ServerCertificate = _certificate }, _stop.Token);
                    stream = tls;
                }

                var head = new StringBuilder();
                var buffer = new byte[4096];
                while (!head.ToString().Contains("\r\n\r\n", StringComparison.Ordinal))
                {
                    var read = await stream.ReadAsync(buffer, _stop.Token);
                    if (read == 0)
                    {
                        return;
                    }

                    head.Append(Encoding.ASCII.GetString(buffer, 0, read));
                }

                Requests.Enqueue(head.ToString());
                var answer = _answer(head.ToString().Split(' ')[1]);
                await Task.Delay(answer.Delay, _stop.Token);
                var body = Encoding.UTF8.GetBytes(answer.Body);
                var header = $"HTTP/1.1 {answer.Status} X\r\nContent-Length: {body.Length}\r\nConnection: close\r\n{answer.Headers}\r\n";
                await stream.WriteAsync(Encoding.ASCII.GetBytes(header), _stop.Token);
                await stream.WriteAsync(body, _stop.Token);
                await stream.FlushAsync(_stop.Token);
            }
            catch (Exception ex) when (ex is IOException or OperationCanceledException or System.Security.Authentication.AuthenticationException)
            {
                /* The client gave up: it refused the certificate, hit its size limit or timed out. */
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            await _stop.CancelAsync();
            _listener.Stop();
            _stop.Dispose();
        }
    }
}
