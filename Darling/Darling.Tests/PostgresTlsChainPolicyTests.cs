/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

#nullable enable

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10270: every product PostgreSQL open runs <see cref="PostgresTlsChainPolicy"/>, so a handshake whose validation
/// callback accepts any chain (Prefer, Require, the Require retry after Allow) builds the server chain with downloads off and
/// no revocation check, and a handshake that verifies (VerifyCA, VerifyFull) runs exactly as it does without the callback.
/// Each test builds its own certificate authority and a loopback responder (<see cref="TlsChainLab"/>) that counts every
/// AIA and CRL request, so the checks count requests and read outcomes and never read a clock. The server sends its
/// certificate alone, so the issuer is fetched by the client or the chain is partial.
/// </summary>
[Collection(TlsChainLabCollection.Name)]
public sealed class PostgresTlsChainPolicyTests
{
    public static TheoryData<string, SslMode> NonVerifyingOpens()
    {
        var data = new TheoryData<string, SslMode>();
        foreach (var path in OpenPaths)
        {
            foreach (var mode in new[] { SslMode.Require, SslMode.Prefer, SslMode.Allow })
            {
                data.Add(path, mode);
            }
        }

        return data;
    }

    public static TheoryData<string, SslMode> VerifyingOpens()
    {
        var data = new TheoryData<string, SslMode>();
        foreach (var path in OpenPaths)
        {
            foreach (var mode in new[] { SslMode.VerifyFull, SslMode.VerifyCA })
            {
                data.Add(path, mode);
            }
        }

        return data;
    }

    /// <summary>The open paths the product has: the factory's three shapes, the monitored-server provider's builder, the
    /// monitored-server connector's data source and the store connection self-test. The Exporter has its own test project.</summary>
    private static readonly string[] OpenPaths =
        ["connection", "dataSource", "dataSourceBuilder", "targetBuilder", "targetConnection", "storeSelfTest"];

    private const string Accepted = "accepted";

    /// <summary>Opens one connection through <paramref name="path"/> and reports whether the client accepted the server's
    /// certificate. The lab's server answers the startup with a FATAL error, so an accepted handshake ends in a
    /// <see cref="PostgresException"/> and a rejected one in any other failure.</summary>
    private static async Task<string> OpenAsync(string path, string connectionString)
    {
        if (path == "storeSelfTest")
        {
            /* The self-test reports its TLS layer as Passed under Require and above and as Skipped under Prefer and Allow, where a
               successful open does not prove a handshake. Only a failed TLS layer is a certificate the client refused. */
            var layers = await StoreConnectionSelfTest.RunAsync(connectionString);
            return layers.Single(l => l.Layer == StoreConnectionSelfTest.TlsLayer).Outcome == StoreConnectionSelfTest.LayerOutcome.Failed
                ? "rejected"
                : Accepted;
        }

        try
        {
            switch (path)
            {
                case "connection":
                    await using (var connection = PostgresTlsChainPolicy.CreateConnection(connectionString))
                    {
                        await connection.OpenAsync();
                    }

                    break;
                case "dataSource":
                    await using (var source = PostgresTlsChainPolicy.CreateDataSource(connectionString))
                    {
                        await using var connection = await source.OpenConnectionAsync();
                    }

                    break;
                case "dataSourceBuilder":
                    await using (var source = PostgresTlsChainPolicy.CreateDataSourceBuilder(connectionString).Build())
                    {
                        await using var connection = await source.OpenConnectionAsync();
                    }

                    break;
                case "targetBuilder":
                    await using (var connection = PostgresTargetProvider.CreatePinnedConnection(connectionString))
                    {
                        await connection.OpenAsync();
                    }

                    break;
                case "targetConnection":
                    await using (var source = DarlingServerConnector.OpenWithoutTypeLoading(connectionString))
                    {
                        await using var connection = await source.OpenConnectionAsync();
                    }

                    break;
                case "raw":
                    await using (var connection = new NpgsqlConnection(connectionString))
                    {
                        await connection.OpenAsync();
                    }

                    break;
                default:
                    throw new ArgumentOutOfRangeException(nameof(path), path, null);
            }

            return "opened";
        }
        catch (PostgresException)
        {
            return Accepted;
        }
        catch (Exception ex) when (ex is not ArgumentOutOfRangeException)
        {
            return "rejected";
        }
    }

    /// <summary>The names the responder was asked for, without the lab's per-test prefix, in a stable order.</summary>
    private static List<string> Fetched(TlsChainLab lab) =>
        lab.FetchPaths.Select(p => p[(p.LastIndexOf('/') + 1)..]).Order(StringComparer.Ordinal).ToList();

    /// <summary>The distinct names the responder was asked for. A verifying open with a configured root builds SslStream's first chain against
    /// that root, so what the chain needs is fetched once. Without the callback the first build runs against this machine's trust and Npgsql
    /// builds the chain again with the root, so the same names can be fetched twice on a platform with no URL cache. The sets are the same and the
    /// counts are not.</summary>
    private static List<string> FetchedSet(TlsChainLab lab) => Fetched(lab).Distinct(StringComparer.Ordinal).ToList();

    /* ---------------------------------------------------------------- non-verifying modes: nothing is fetched */

    [Theory]
    [MemberData(nameof(NonVerifyingOpens))]
    public async Task NonVerifyingOpen_FetchesNothing_AndTheCertificateIsAccepted(string path, SslMode mode)
    {
        using var lab = TlsChainLab.Create();

        var outcome = await OpenAsync(path, lab.ConnectionString(mode));

        lab.AssertNoClientRequests();
        Assert.Equal(Accepted, outcome);
        Assert.Equal(1, lab.TlsCompleted);
    }

    [Theory]
    [InlineData("connection", SslMode.Require)]
    [InlineData("dataSource", SslMode.Prefer)]
    [InlineData("targetBuilder", SslMode.Require)]
    [InlineData("targetConnection", SslMode.Prefer)]
    [InlineData("storeSelfTest", SslMode.Require)]
    public async Task NonVerifyingOpen_WithCheckCertificateRevocationOn_FetchesNothing(string path, SslMode mode)
    {
        using var lab = TlsChainLab.Create(revokeLeaf: true);

        var outcome = await OpenAsync(path, lab.ConnectionString(mode, checkRevocation: true));

        lab.AssertNoClientRequests();
        Assert.Equal(Accepted, outcome);
        Assert.Equal(1, lab.TlsCompleted);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task NonVerifyingOpen_AcceptsAnExpiredIssuerAndARevokedLeaf_AsItAlwaysDid(bool expiredIssuing, bool revokeLeaf)
    {
        using var lab = TlsChainLab.Create(expiredIssuing, revokeLeaf);

        var outcome = await OpenAsync("connection", lab.ConnectionString(SslMode.Require, checkRevocation: true));

        Assert.Equal(Accepted, outcome);
        lab.AssertNoClientRequests();
    }

    /// <summary>The control: the same lab without the callback. It shows the lab sees a fetch, so the zero above is the callback
    /// and not a lab that cannot count. Without the callback a Require open of a leaf-only server fetches the issuer.</summary>
    [Theory]
    [InlineData(SslMode.Require)]
    [InlineData(SslMode.Prefer)]
    public async Task RawConstruction_FetchesTheIssuer_SoTheZeroAboveIsTheCallback(SslMode mode)
    {
        using var lab = TlsChainLab.Create();

        var outcome = await OpenAsync("raw", lab.ConnectionString(mode));

        Assert.Equal(Accepted, outcome);
        Assert.Contains("ca.cer", Fetched(lab));
    }

    /* ---------------------------------------------------------------- verifying modes: the same as without the callback */

    /// <summary>A verifying open of a leaf-only server needs the issuer from the AIA address, so a policy with downloads off would fail it.
    /// The callback leaves it alone: the same requests and the same outcome as a raw open against a lab of its own.</summary>
    [Theory]
    [MemberData(nameof(VerifyingOpens))]
    public async Task VerifyingOpen_WithTheRootCertificate_FetchesTheIssuerAndIsAccepted_AsWithoutTheCallback(string path, SslMode mode)
    {
        using var labWithCallback = TlsChainLab.Create();
        using var labWithout = TlsChainLab.Create();

        var outcome = await OpenAsync(path, labWithCallback.ConnectionString(mode, withRootCertificate: true));
        var rawOutcome = await OpenAsync("raw", labWithout.ConnectionString(mode, withRootCertificate: true));

        Assert.Equal(Accepted, rawOutcome);
        Assert.Equal(rawOutcome, outcome);
        Assert.Equal(FetchedSet(labWithout), FetchedSet(labWithCallback));
        Assert.Contains("ca.cer", Fetched(labWithCallback));
        Assert.Equal(labWithout.TlsCompleted, labWithCallback.TlsCompleted);
    }

    [Theory]
    [InlineData(SslMode.VerifyFull)]
    [InlineData(SslMode.VerifyCA)]
    public async Task VerifyingOpen_WithoutARootThisMachineTrusts_IsRejected_AsWithoutTheCallback(SslMode mode)
    {
        using var labWithCallback = TlsChainLab.Create();
        using var labWithout = TlsChainLab.Create();

        var outcome = await OpenAsync("connection", labWithCallback.ConnectionString(mode));
        var rawOutcome = await OpenAsync("raw", labWithout.ConnectionString(mode));

        Assert.Equal("rejected", rawOutcome);
        Assert.Equal(rawOutcome, outcome);
        Assert.Equal(Fetched(labWithout), Fetched(labWithCallback));
    }

    [Theory]
    [InlineData(false, false, false, Accepted)]
    [InlineData(true, false, false, Accepted)]
    [InlineData(true, true, false, "rejected")]
    [InlineData(false, true, false, Accepted)]
    [InlineData(false, false, true, "rejected")]
    [InlineData(true, false, true, "rejected")]
    public async Task VerifyFull_RevokedLeafExpiredIssuer_AndTheRevocationSetting_DecideAsWithoutTheCallback(
        bool checkRevocation, bool revokeLeaf, bool expiredIssuing, string expected)
    {
        using var labWithCallback = TlsChainLab.Create(expiredIssuing, revokeLeaf);
        using var labWithout = TlsChainLab.Create(expiredIssuing, revokeLeaf);
        var withCallback = labWithCallback.ConnectionString(SslMode.VerifyFull, withRootCertificate: true, checkRevocation: checkRevocation);
        var without = labWithout.ConnectionString(SslMode.VerifyFull, withRootCertificate: true, checkRevocation: checkRevocation);

        var outcome = await OpenAsync("connection", withCallback);
        var rawOutcome = await OpenAsync("raw", without);

        Assert.Equal(rawOutcome, outcome);
        Assert.Equal(expected, outcome);
        Assert.Equal(FetchedSet(labWithout), FetchedSet(labWithCallback));
        if (checkRevocation)
        {
            Assert.Contains("ca.crl", Fetched(labWithCallback));
        }
        else
        {
            Assert.DoesNotContain("ca.crl", Fetched(labWithCallback));
        }
    }

    /* ---------------------------------------------------------------- the mode is read when the handshake runs */

    [Fact]
    public async Task ABuilderEditedToVerifyFullAfterItWasCreated_VerifiesAndFetchesTheIssuer()
    {
        using var lab = TlsChainLab.Create();
        var builder = PostgresTlsChainPolicy.CreateDataSourceBuilder(lab.ConnectionString(SslMode.Prefer));
        builder.ConnectionStringBuilder.SslMode = SslMode.VerifyFull;
        builder.ConnectionStringBuilder.RootCertificate = lab.RootPemPath;
        await using var source = builder.Build();

        var ex = await Record.ExceptionAsync(async () =>
        {
            await using var connection = await source.OpenConnectionAsync();
        });

        Assert.IsType<PostgresException>(ex);
        Assert.Contains("ca.cer", Fetched(lab));
    }

    [Fact]
    public async Task ABuilderEditedToRequireAfterItWasCreated_FetchesNothing()
    {
        using var lab = TlsChainLab.Create();
        var builder = PostgresTlsChainPolicy.CreateDataSourceBuilder(lab.ConnectionString(SslMode.VerifyFull, withRootCertificate: true));
        builder.ConnectionStringBuilder.SslMode = SslMode.Require;
        await using var source = builder.Build();

        var ex = await Record.ExceptionAsync(async () =>
        {
            await using var connection = await source.OpenConnectionAsync();
        });

        Assert.IsType<PostgresException>(ex);
        lab.AssertNoClientRequests();
        Assert.Equal(1, lab.TlsCompleted);
    }

    [Theory]
    [InlineData(SslMode.Require, SslMode.VerifyFull, true)]
    [InlineData(SslMode.VerifyFull, SslMode.Require, false)]
    public async Task ACloneWithAnotherSslMode_RunsTheCallbackForThatMode(SslMode from, SslMode to, bool clonedOpenFetches)
    {
        using var lab = TlsChainLab.Create();
        await using var original = PostgresTlsChainPolicy.CreateConnection(lab.ConnectionString(from, withRootCertificate: from == SslMode.VerifyFull));
        await using var clone = original.CloneWith(lab.ConnectionString(to, withRootCertificate: to == SslMode.VerifyFull));

        var ex = await Record.ExceptionAsync(() => clone.OpenAsync());

        Assert.IsType<PostgresException>(ex);
        Assert.Equal(clonedOpenFetches, lab.FetchPaths.Count > 0);
    }

    [Fact]
    public async Task APgSslRootCertFromTheEnvironment_MakesAVerifyFullOpenVerify_AndItFetchesTheIssuer()
    {
        using var lab = TlsChainLab.Create();
        var previous = Environment.GetEnvironmentVariable("PGSSLROOTCERT");
        Environment.SetEnvironmentVariable("PGSSLROOTCERT", lab.RootPemPath);
        try
        {
            var outcome = await OpenAsync("connection", lab.ConnectionString(SslMode.VerifyFull));

            Assert.Equal(Accepted, outcome);
            Assert.Contains("ca.cer", Fetched(lab));
        }
        finally
        {
            Environment.SetEnvironmentVariable("PGSSLROOTCERT", previous);
        }
    }

    /// <summary>A PGSSLMODE in the environment is whatever Npgsql does with it: the open must come out the same with and without the
    /// callback, and a handshake Npgsql runs as trust-the-server must fetch nothing.</summary>
    [Fact]
    public async Task APgSslModeInTheEnvironment_NeverChangesTheOutcome_AndATrustAllHandshakeFetchesNothing()
    {
        using var labWithCallback = TlsChainLab.Create();
        using var labWithout = TlsChainLab.Create();
        var previous = Environment.GetEnvironmentVariable("PGSSLMODE");
        Environment.SetEnvironmentVariable("PGSSLMODE", "verify-full");
        try
        {
            var outcome = await OpenAsync("connection", labWithCallback.ConnectionString(SslMode.Require));
            var rawOutcome = await OpenAsync("raw", labWithout.ConnectionString(SslMode.Require));

            Assert.Equal(rawOutcome, outcome);
            if (rawOutcome == Accepted)
            {
                labWithCallback.AssertNoClientRequests();
            }
            else
            {
                Assert.Equal(Fetched(labWithout), Fetched(labWithCallback));
            }
        }
        finally
        {
            Environment.SetEnvironmentVariable("PGSSLMODE", previous);
        }
    }

    /// <summary>Allow starts without TLS and the server refuses that startup, so Npgsql retries as Require. That retry is a trust-all
    /// handshake and runs the callback like any other.</summary>
    [Fact]
    public async Task Allow_RetriesAsRequire_AndTheRetryFetchesNothing()
    {
        using var lab = TlsChainLab.Create();

        var outcome = await OpenAsync("dataSource", lab.ConnectionString(SslMode.Allow));

        Assert.Equal(Accepted, outcome);
        Assert.Equal(1, lab.TlsCompleted);
        Assert.True(lab.Connections >= 2, "a plain startup first, then the TLS retry");
        lab.AssertNoClientRequests();
    }
}
