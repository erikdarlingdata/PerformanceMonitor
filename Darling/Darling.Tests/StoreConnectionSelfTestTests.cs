/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>
/// Pins the #1954 layered store-connection self-test. The pure halves are the ones that must not
/// drift: <see cref="StoreConnectionSelfTest.ClassifyOpenFailure"/> (the TLS-vs-auth attribution
/// table for a failed Open — one network exchange, attributed by exception shape),
/// <see cref="StoreConnectionSelfTest.EvaluateSchemaGate"/> (whose OLDER/NEWER wording tells the
/// operator WHICH half to upgrade), and <see cref="StoreConnectionSelfTest.FormatReport"/> (whose
/// verdict must name the FIRST failed layer and must not overclaim skipped ones). The gated live
/// half runs the real ladder against dev Postgres: the happy path, the by-elimination TCP arm, and
/// the unknown-database auth arm (chosen over a wrong password because CI's Postgres trusts local
/// connections — a wrong password would still authenticate there; the 28P01 shape is pinned purely
/// instead).
/// </summary>
public sealed class StoreConnectionSelfTestTests
{
    /* #12708: Npgsql takes a missing password from PGPASSWORD, which a hosted Windows runner sets, and these tests need none. */
    static StoreConnectionSelfTestTests() => Environment.SetEnvironmentVariable("PGPASSWORD", null);

    /* ---------------- ClassifyOpenFailure: the attribution table ---------------- */

    [Theory]
    [InlineData("28P01", StoreConnectionSelfTest.AuthLayer)] // invalid_password
    [InlineData("28000", StoreConnectionSelfTest.AuthLayer)] // invalid_authorization_specification
    [InlineData("3D000", StoreConnectionSelfTest.AuthLayer)] // invalid_catalog_name (post-auth: server said so)
    [InlineData("53300", StoreConnectionSelfTest.AuthLayer)] // any server-spoken state: session was rejected, not the handshake
    public void ClassifyOpenFailure_PostgresSqlStates_AttributeToAuth(string sqlState, string expectedLayer)
    {
        var (layer, detail) = StoreConnectionSelfTest.ClassifyOpenFailure(
            new PostgresException("server said no", "ERROR", "ERROR", sqlState));

        Assert.Equal(expectedLayer, layer);
        Assert.Contains(sqlState, detail, StringComparison.Ordinal);
    }

    [Fact]
    public void ClassifyOpenFailure_NestedPostgresException_IsFoundThroughTheWrapper()
    {
        var wrapped = new NpgsqlException("outer wrapper",
            new PostgresException("password authentication failed for user \"darling\"", "FATAL", "FATAL", "28P01"));

        var (layer, detail) = StoreConnectionSelfTest.ClassifyOpenFailure(wrapped);

        Assert.Equal(StoreConnectionSelfTest.AuthLayer, layer);
        Assert.Contains("darling", detail, StringComparison.Ordinal);
    }

    [Fact]
    public void ClassifyOpenFailure_AuthenticationException_AttributesToTls()
    {
        var wrapped = new NpgsqlException("exception while performing SSL handshake",
            new AuthenticationException("The remote certificate is invalid according to the validation procedure."));

        var (layer, detail) = StoreConnectionSelfTest.ClassifyOpenFailure(wrapped);

        Assert.Equal(StoreConnectionSelfTest.TlsLayer, layer);
        Assert.Contains("certificate", detail, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ClassifyOpenFailure_SslWordedMessage_AttributesToTls()
    {
        var (layer, _) = StoreConnectionSelfTest.ClassifyOpenFailure(
            new NpgsqlException("SSL connection is required by the server"));

        Assert.Equal(StoreConnectionSelfTest.TlsLayer, layer);
    }

    [Fact]
    public void ClassifyOpenFailure_Unrecognized_DefaultsToTlsByElimination_AndSaysSo()
    {
        var (layer, detail) = StoreConnectionSelfTest.ClassifyOpenFailure(
            new InvalidOperationException("something novel"));

        Assert.Equal(StoreConnectionSelfTest.TlsLayer, layer);
        Assert.Contains("unclassified", detail, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("something novel", detail, StringComparison.Ordinal);
    }

    /* ---------------- EvaluateSchemaGate: which half upgrades ---------------- */

    [Fact]
    public void SchemaGate_EqualVersions_Pass()
    {
        var (outcome, detail) = StoreConnectionSelfTest.EvaluateSchemaGate(
            StorageVersion.SchemaVersion, StorageVersion.SchemaVersion);

        Assert.Equal(StoreConnectionSelfTest.LayerOutcome.Passed, outcome);
        Assert.Contains($"v{StorageVersion.SchemaVersion}", detail, StringComparison.Ordinal);
    }

    [Fact]
    public void SchemaGate_OlderStore_TellsTheOperatorTheServiceMigrates()
    {
        var (outcome, detail) = StoreConnectionSelfTest.EvaluateSchemaGate(10, 48);

        Assert.Equal(StoreConnectionSelfTest.LayerOutcome.Failed, outcome);
        Assert.Contains("OLDER", detail, StringComparison.Ordinal);
        Assert.Contains("service", detail, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void SchemaGate_NewerStore_TellsTheOperatorToUpgradeTheViewer()
    {
        var (outcome, detail) = StoreConnectionSelfTest.EvaluateSchemaGate(99, 48);

        Assert.Equal(StoreConnectionSelfTest.LayerOutcome.Failed, outcome);
        Assert.Contains("NEWER", detail, StringComparison.Ordinal);
        Assert.Contains("viewer", detail, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>#12180: a store at this build's top id that also holds a rung this build does not know is newer than the viewer, so the layer fails and says to upgrade the viewer, not the service.</summary>
    [Fact]
    public void SchemaGate_SameVersionButUnknownRungs_FailsWithUpgradeTheViewer()
    {
        var (outcome, detail) = StoreConnectionSelfTest.EvaluateSchemaGate(
            StorageVersion.SchemaVersion, StorageVersion.SchemaVersion, storeHasUnknownRungs: true);

        Assert.Equal(StoreConnectionSelfTest.LayerOutcome.Failed, outcome);
        Assert.Contains("rungs this viewer does not know", detail, StringComparison.Ordinal);
        Assert.Contains("upgrade the viewer", detail, StringComparison.Ordinal);
        Assert.DoesNotContain("matches", detail, StringComparison.Ordinal);
    }

    [Fact]
    public void SchemaGate_NeverStamped_FailsWithStartTheService()
    {
        var (outcome, detail) = StoreConnectionSelfTest.EvaluateSchemaGate(0, 48);

        Assert.Equal(StoreConnectionSelfTest.LayerOutcome.Failed, outcome);
        Assert.Contains("never migrated", detail, StringComparison.Ordinal);
    }

    /* ---------------- FormatReport: verdict honesty ---------------- */

    [Fact]
    public void FormatReport_NamesTheFirstFailedLayer()
    {
        var report = StoreConnectionSelfTest.FormatReport(new[]
        {
            new StoreConnectionSelfTest.LayerResult(StoreConnectionSelfTest.ConfigLayer, StoreConnectionSelfTest.LayerOutcome.Passed, "ok", TimeSpan.Zero),
            new StoreConnectionSelfTest.LayerResult(StoreConnectionSelfTest.DnsLayer, StoreConnectionSelfTest.LayerOutcome.Failed, "no", TimeSpan.Zero),
            new StoreConnectionSelfTest.LayerResult(StoreConnectionSelfTest.TcpLayer, StoreConnectionSelfTest.LayerOutcome.NotReached, "an earlier layer failed", TimeSpan.Zero)
        });

        Assert.StartsWith(StoreConnectionSelfTest.ReportHeader, report, StringComparison.Ordinal);
        Assert.Contains("Verdict: failed at the dns layer.", report, StringComparison.Ordinal);
    }

    [Fact]
    public void FormatReport_AllPassed_SaysSo_ButSkippedLayersAreNotOverclaimed()
    {
        var allPassed = StoreConnectionSelfTest.FormatReport(new[]
        {
            new StoreConnectionSelfTest.LayerResult(StoreConnectionSelfTest.ConfigLayer, StoreConnectionSelfTest.LayerOutcome.Passed, "ok", TimeSpan.Zero)
        });
        Assert.Contains("all layers passed", allPassed, StringComparison.Ordinal);

        var withSkips = StoreConnectionSelfTest.FormatReport(new[]
        {
            new StoreConnectionSelfTest.LayerResult(StoreConnectionSelfTest.ConfigLayer, StoreConnectionSelfTest.LayerOutcome.Passed, "ok", TimeSpan.Zero),
            new StoreConnectionSelfTest.LayerResult(StoreConnectionSelfTest.TlsLayer, StoreConnectionSelfTest.LayerOutcome.Skipped, "unproven under Prefer", TimeSpan.Zero)
        });
        Assert.DoesNotContain("all layers passed", withSkips, StringComparison.Ordinal);
        Assert.Contains("no layer failed", withSkips, StringComparison.Ordinal);
        Assert.Contains("tls", withSkips, StringComparison.Ordinal);
    }

    /* ---------------- RunAsync against a server that asks for a password (#12708) ---------------- */

    [Fact]
    public async Task RunAsync_NoPasswordWhenTheServerAsksForOne_FailsAuth_NotTls()
    {
        await using var server = new PasswordDemandingServer(IPAddress.Loopback);

        var results = await StoreConnectionSelfTest.RunAsync(NoPassword($"Host=127.0.0.1;Port={server.Port}"));

        AssertAskedForAPassword(results);
    }

    [Theory]
    [InlineData("127.0.0.1", "Host=localhost:{0}", "localhost")]
    [InlineData("::1", "Host=[::1]:{0}", "[::1]")]
    [InlineData("::1", "Host=::1;Port={0}", "::1")]
    public async Task RunAsync_HostThatCarriesItsPort_IsSplitAsNpgsqlSplitsIt(string listenOn, string hostPart, string host)
    {
        await using var server = new PasswordDemandingServer(IPAddress.Parse(listenOn));

        var results = await StoreConnectionSelfTest.RunAsync(
            NoPassword(string.Format(CultureInfo.InvariantCulture, hostPart, server.Port)));

        Assert.Contains($"endpoint {host}:{server.Port},", results[0].Detail, StringComparison.Ordinal);
        Assert.NotEqual(StoreConnectionSelfTest.LayerOutcome.Failed, results[1].Outcome);
        Assert.Equal(StoreConnectionSelfTest.LayerOutcome.Passed, results[2].Outcome);
        Assert.EndsWith($":{server.Port}", results[2].Detail, StringComparison.Ordinal);
        AssertAskedForAPassword(results);
    }

    [Fact]
    public async Task RunAsync_ListOfHosts_PassesDnsAndTcpOnTheOneThatAnswers()
    {
        await using var server = new PasswordDemandingServer(IPAddress.Loopback);

        /* A port nothing listens on: bound to get the number, then released. */
        var closed = new TcpListener(IPAddress.Loopback, 0);
        closed.Start();
        var closedPort = ((IPEndPoint)closed.LocalEndpoint).Port;
        closed.Stop();

        var results = await StoreConnectionSelfTest.RunAsync(
            NoPassword($"Host=127.0.0.1:{closedPort},127.0.0.1:{server.Port}"));

        Assert.Equal(StoreConnectionSelfTest.LayerOutcome.Passed, results[2].Outcome);
        AssertAskedForAPassword(results);
    }

    private static string NoPassword(string hostPart) =>
        hostPart + ";Username=darling;Database=darling;SSL Mode=Disable;Pooling=false;Timeout=10";

    private static void AssertAskedForAPassword(IReadOnlyList<StoreConnectionSelfTest.LayerResult> results)
    {
        var auth = results.Single(r => r.Layer == StoreConnectionSelfTest.AuthLayer);
        Assert.True(auth.Outcome == StoreConnectionSelfTest.LayerOutcome.Failed, StoreConnectionSelfTest.FormatReport(results));
        Assert.Equal("the server asks for a password and the connection string has none", auth.Detail);
        Assert.Equal(StoreConnectionSelfTest.LayerOutcome.Skipped, results.Single(r => r.Layer == StoreConnectionSelfTest.TlsLayer).Outcome);
    }

    /// <summary>Speaks just enough of the PostgreSQL protocol to answer a startup with a SCRAM password request.</summary>
    private sealed class PasswordDemandingServer : IAsyncDisposable
    {
        private readonly TcpListener _listener;
        private readonly CancellationTokenSource _stop = new();
        private readonly Task _loop;

        public PasswordDemandingServer(IPAddress address)
        {
            _listener = new TcpListener(address, 0);
            _listener.Start();
            Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
            _loop = AcceptAsync();
        }

        public int Port { get; }

        private async Task AcceptAsync()
        {
            while (!_stop.IsCancellationRequested)
            {
                try
                {
                    using var client = await _listener.AcceptTcpClientAsync(_stop.Token);
                    await ServeAsync(client.GetStream());
                }
                catch (Exception ex) when (ex is IOException or SocketException or OperationCanceledException)
                {
                    /* the TCP probe connects and hangs up, and Dispose stops the accept */
                }
            }
        }

        private async Task ServeAsync(NetworkStream stream)
        {
            var header = new byte[8];
            while (true)
            {
                await stream.ReadExactlyAsync(header, _stop.Token);
                var length = BinaryPrimitives.ReadInt32BigEndian(header);
                var code = BinaryPrimitives.ReadInt32BigEndian(header.AsSpan(4));

                /* SSLRequest and GSSENCRequest are answered "no", and the startup message follows. */
                if (code is 80877103 or 80877104)
                {
                    await stream.WriteAsync("N"u8.ToArray(), _stop.Token);
                    continue;
                }

                await stream.ReadExactlyAsync(new byte[length - 8], _stop.Token);
                break;
            }

            /* AuthenticationSASL: type 'R', length, code 10, the mechanism list. */
            var mechanisms = "SCRAM-SHA-256\0\0"u8.ToArray();
            var reply = new byte[9 + mechanisms.Length];
            reply[0] = (byte)'R';
            BinaryPrimitives.WriteInt32BigEndian(reply.AsSpan(1), 8 + mechanisms.Length);
            BinaryPrimitives.WriteInt32BigEndian(reply.AsSpan(5), 10);
            mechanisms.CopyTo(reply, 9);
            await stream.WriteAsync(reply, _stop.Token);

            while (await stream.ReadAsync(header, _stop.Token) > 0)
            {
                /* wait for the client to hang up */
            }
        }

        public async ValueTask DisposeAsync()
        {
            await _stop.CancelAsync();
            await _loop;
            _listener.Stop();
            _stop.Dispose();
        }
    }

    /* ---------------- RunAsync: the no-network shapes ---------------- */

    [Fact]
    public async Task RunAsync_GarbageConnectionString_FailsConfig_EverythingElseNotReached()
    {
        var results = await StoreConnectionSelfTest.RunAsync("this is not a connection string");

        Assert.Equal(6, results.Count);
        Assert.Equal(StoreConnectionSelfTest.LayerOutcome.Failed, results[0].Outcome);
        Assert.Equal(StoreConnectionSelfTest.ConfigLayer, results[0].Layer);
        Assert.All(results.Skip(1), r => Assert.Equal(StoreConnectionSelfTest.LayerOutcome.NotReached, r.Outcome));
    }

    [Fact]
    public async Task RunAsync_ParsesButNoHost_FailsConfig()
    {
        var results = await StoreConnectionSelfTest.RunAsync("Username=darling;Database=darling");

        Assert.Equal(StoreConnectionSelfTest.LayerOutcome.Failed, results[0].Outcome);
        Assert.Contains("no Host", results[0].Detail, StringComparison.Ordinal);
    }

    [Fact]
    public async Task RunAsync_CallerCancellation_Propagates_InsteadOfFabricatingAVerdict()
    {
        /* Review catch on #2006: a genuinely cancelled probe must throw, not report the layer it
           happened to be standing on as "refused/unreachable". An ALREADY-cancelled token makes
           this deterministic with no network dependence: config parses, dns is skipped (IP
           literal), and the TCP probe observes the token before dialing — environments differ on
           whether an unroutable address hangs or rejects, so a timer-based version would race. */
        var cancelled = new System.Threading.CancellationToken(canceled: true);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            StoreConnectionSelfTest.RunAsync(
                "Host=192.0.2.1;Port=5432;Username=x;Password=x;Database=x", cancelled));
    }
}
