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
using System.IO;
using System.Linq;
using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10270: a verifying handshake (VerifyCA, VerifyFull) that Npgsql validates against one configured root certificate runs with that root
/// as the only trusted root of SslStream's chain policy, and every outcome stays the one Npgsql reaches without the callback. Two groups
/// of checks. The outcome checks open the same lab shape through the product open and through a raw connection and compare what the
/// client decided and what it fetched. The root checks read the chain policy the callback left in the options Npgsql built for the
/// handshake, so a root that was set after the builder existed, one the environment names, a file that cannot be read and a file with
/// several certificates are each read as Npgsql reads them. Each test builds its own certificate authority, so nothing cached by another
/// test answers for it, and nothing reads a clock.
/// </summary>
[Collection(TlsChainLabCollection.Name)]
public sealed class PostgresTlsChainRootTests
{
    private const string Accepted = "accepted";
    private const string Rejected = "rejected";

    /// <summary>What the chain policy in the options of one handshake held when the handshake began.</summary>
    private sealed record PolicySnapshot(bool HasPolicy, X509ChainTrustMode TrustMode, string[] CustomRoots, string[] ExtraRoots, bool DownloadsDisabled, X509RevocationMode RevocationMode);

    private static PolicySnapshot Snapshot(SslClientAuthenticationOptions options)
    {
        var policy = options.CertificateChainPolicy;
        return policy is null
            ? new PolicySnapshot(false, default, [], [], false, default)
            : new PolicySnapshot(true, policy.TrustMode, policy.CustomTrustStore.Select(c => c.Thumbprint).ToArray(),
                policy.ExtraStore.Select(c => c.Thumbprint).ToArray(), policy.DisableCertificateDownloads, policy.RevocationMode);
    }

    /// <summary>
    /// Opens one connection, through the product open or through a raw <see cref="NpgsqlConnection"/>, and reports whether the client accepted
    /// the server's certificate: the lab's server answers the startup with a FATAL error, so an accepted handshake ends in a
    /// <see cref="PostgresException"/> and a rejected one in any other failure. <paramref name="seen"/> receives the options after the
    /// product callback ran and before the handshake starts.
    /// </summary>
    private static async Task<string> OpenAsync(bool product, string connectionString, Action<PolicySnapshot>? seen = null)
    {
        try
        {
            await using var connection = product ? PostgresTlsChainPolicy.CreateConnection(connectionString) : new NpgsqlConnection(connectionString);
            if (seen is not null)
            {
                var inner = connection.SslClientAuthenticationOptionsCallback;
                connection.SslClientAuthenticationOptionsCallback = options =>
                {
                    inner?.Invoke(options);
                    seen(Snapshot(options));
                };
            }

            await connection.OpenAsync();
            return "opened";
        }
        catch (PostgresException)
        {
            return Accepted;
        }
        catch (Exception)
        {
            return Rejected;
        }
    }

    private static List<string> Fetched(TlsChainLab lab) =>
        lab.FetchPaths.Select(p => p[(p.LastIndexOf('/') + 1)..]).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToList();

    private static string ConnectionStringWithRoot(string connectionString, string rootPath) =>
        new NpgsqlConnectionStringBuilder(connectionString) { RootCertificate = rootPath }.ConnectionString;

    private static string TempFile(string extension) => Path.Combine(Path.GetTempPath(), "tls-root-" + Guid.NewGuid().ToString("N")[..10] + extension);

    /* ---------------------------------------------------------------- outcomes with a configured root: the same as without the callback */

    /// <summary>One row per decision a verifying open can reach. The expected outcome is what Npgsql decides without the callback, so a row
    /// that fails says the policy changed a decision and not that the lab moved.</summary>
    [Theory]
    [InlineData(SslMode.VerifyFull, false, false, false, false, Accepted)]
    [InlineData(SslMode.VerifyCA, false, false, false, false, Accepted)]
    [InlineData(SslMode.VerifyFull, false, false, false, true, Rejected)]
    [InlineData(SslMode.VerifyCA, false, false, false, true, Accepted)]
    [InlineData(SslMode.VerifyFull, true, true, false, false, Rejected)]
    [InlineData(SslMode.VerifyCA, true, true, false, false, Rejected)]
    [InlineData(SslMode.VerifyFull, true, false, false, false, Accepted)]
    [InlineData(SslMode.VerifyCA, true, false, false, false, Accepted)]
    [InlineData(SslMode.VerifyFull, false, false, true, false, Rejected)]
    [InlineData(SslMode.VerifyCA, false, false, true, false, Rejected)]
    public async Task VerifyingOpen_WithTheConfiguredRoot_DecidesAsWithoutTheCallback(
        SslMode mode, bool revokeLeaf, bool checkRevocation, bool expiredIssuing, bool nameMismatch, string expected)
    {
        using var labWithCallback = TlsChainLab.Create(expiredIssuing, revokeLeaf, nameMismatch);
        using var labWithout = TlsChainLab.Create(expiredIssuing, revokeLeaf, nameMismatch);

        var outcome = await OpenAsync(true, labWithCallback.ConnectionString(mode, withRootCertificate: true, checkRevocation: checkRevocation));
        var rawOutcome = await OpenAsync(false, labWithout.ConnectionString(mode, withRootCertificate: true, checkRevocation: checkRevocation));

        Assert.Equal(expected, rawOutcome);
        Assert.Equal(rawOutcome, outcome);
        Assert.Equal(Fetched(labWithout), Fetched(labWithCallback));
    }

    /// <summary>The server sends its certificate alone, so the issuer comes from the AIA address. A policy with downloads off, or one that
    /// leaves the server's issuer out of the chain, would fail this open.</summary>
    [Theory]
    [InlineData(SslMode.VerifyFull)]
    [InlineData(SslMode.VerifyCA)]
    public async Task VerifyingOpen_OfALeafOnlyServer_FetchesTheIssuerFromTheAiaAddress_AndIsAccepted(SslMode mode)
    {
        using var lab = TlsChainLab.Create();

        var outcome = await OpenAsync(true, lab.ConnectionString(mode, withRootCertificate: true));

        Assert.Equal(Accepted, outcome);
        Assert.Contains("ca.cer", Fetched(lab));
        Assert.Equal(1, lab.TlsCompleted);
    }

    private static bool IsOcsp(string path) => path.Contains("/ocsp", StringComparison.Ordinal);

    /// <summary>A server certificate that names an OCSP responder and no revocation list, where the responder cannot answer. With the revocation
    /// check on, the open asks the responder, the status stays unknown and the open fails as it does without the callback; with the check off it
    /// asks nothing and passes. A policy that dropped the operator's revocation mode would pass the first case.</summary>
    [Theory]
    [InlineData(SslMode.VerifyFull, true, Rejected)]
    [InlineData(SslMode.VerifyCA, true, Rejected)]
    [InlineData(SslMode.VerifyFull, false, Accepted)]
    [InlineData(SslMode.VerifyCA, false, Accepted)]
    public async Task VerifyingOpen_OfAnOcspOnlyLeaf_AsksTheResponderOnlyWhenRevocationIsChecked_AndDecidesAsWithoutTheCallback(
        SslMode mode, bool checkRevocation, string expected)
    {
        using var labWithCallback = TlsChainLab.Create(ocspOnly: true);
        using var labWithout = TlsChainLab.Create(ocspOnly: true);

        var outcome = await OpenAsync(true, labWithCallback.ConnectionString(mode, withRootCertificate: true, checkRevocation: checkRevocation));
        var rawOutcome = await OpenAsync(false, labWithout.ConnectionString(mode, withRootCertificate: true, checkRevocation: checkRevocation));

        Assert.Equal(expected, rawOutcome);
        Assert.Equal(rawOutcome, outcome);
        Assert.Equal(checkRevocation, labWithout.FetchPaths.Any(IsOcsp));
        Assert.Equal(checkRevocation, labWithCallback.FetchPaths.Any(IsOcsp));
    }

    [Theory]
    [InlineData(SslMode.VerifyFull)]
    [InlineData(SslMode.VerifyCA)]
    public async Task VerifyingOpen_WithTheRootOfAnotherAuthority_IsRejected_AsWithoutTheCallback(SslMode mode)
    {
        using var labWithCallback = TlsChainLab.Create();
        using var labWithout = TlsChainLab.Create();
        using var otherForCallback = TlsChainLab.Create();
        using var otherForRaw = TlsChainLab.Create();

        var outcome = await OpenAsync(true, ConnectionStringWithRoot(labWithCallback.ConnectionString(mode), otherForCallback.RootPemPath));
        var rawOutcome = await OpenAsync(false, ConnectionStringWithRoot(labWithout.ConnectionString(mode), otherForRaw.RootPemPath));

        Assert.Equal(Rejected, rawOutcome);
        Assert.Equal(rawOutcome, outcome);
    }

    /* ---------------------------------------------------------------- the root is read as Npgsql reads it */

    [Theory]
    [InlineData(SslMode.VerifyFull, false, X509RevocationMode.NoCheck)]
    [InlineData(SslMode.VerifyCA, false, X509RevocationMode.NoCheck)]
    [InlineData(SslMode.VerifyFull, true, X509RevocationMode.Online)]
    [InlineData(SslMode.VerifyCA, true, X509RevocationMode.Online)]
    public async Task ARootInTheConnectionString_IsTheOnlyCandidateRootOfTheChainPolicy_WithTheOperatorsRevocationMode(
        SslMode mode, bool checkRevocation, X509RevocationMode expectedRevocation)
    {
        using var lab = TlsChainLab.Create();
        PolicySnapshot? seen = null;

        var outcome = await OpenAsync(true, lab.ConnectionString(mode, withRootCertificate: true, checkRevocation: checkRevocation), s => seen = s);

        var snapshot = Assert.IsType<PolicySnapshot>(seen);
        Assert.Equal(Accepted, outcome);
        Assert.True(snapshot.HasPolicy);
        Assert.Equal(X509ChainTrustMode.CustomRootTrust, snapshot.TrustMode);
        Assert.Empty(snapshot.CustomRoots);
        Assert.Equal(new[] { lab.RootThumbprint }, snapshot.ExtraRoots);
        Assert.False(snapshot.DownloadsDisabled);
        Assert.Equal(expectedRevocation, snapshot.RevocationMode);
    }

    [Fact]
    public async Task APgSslRootCertFromTheEnvironment_IsTheOnlyCandidateRootOfTheChainPolicy()
    {
        using var lab = TlsChainLab.Create();
        PolicySnapshot? seen = null;
        var previous = Environment.GetEnvironmentVariable("PGSSLROOTCERT");
        Environment.SetEnvironmentVariable("PGSSLROOTCERT", lab.RootPemPath);
        try
        {
            var outcome = await OpenAsync(true, lab.ConnectionString(SslMode.VerifyFull), s => seen = s);

            var snapshot = Assert.IsType<PolicySnapshot>(seen);
            Assert.Equal(Accepted, outcome);
            Assert.Equal(X509ChainTrustMode.CustomRootTrust, snapshot.TrustMode);
            Assert.Empty(snapshot.CustomRoots);
            Assert.Equal(new[] { lab.RootThumbprint }, snapshot.ExtraRoots);
        }
        finally
        {
            Environment.SetEnvironmentVariable("PGSSLROOTCERT", previous);
        }
    }

    [Fact]
    public async Task ARootSetOnTheBuilderAfterItWasCreated_IsTheOnlyCandidateRootOfTheChainPolicy()
    {
        using var lab = TlsChainLab.Create();
        PolicySnapshot? seen = null;
        var builder = PostgresTlsChainPolicy.CreateDataSourceBuilder(lab.ConnectionString(SslMode.VerifyFull));
        builder.ConnectionStringBuilder.RootCertificate = lab.RootPemPath;
        builder.UseSslClientAuthenticationOptionsCallback(options =>
        {
            PostgresTlsChainPolicy.ApplyChainPolicy(options);
            seen = Snapshot(options);
        });
        await using var source = builder.Build();

        var ex = await Record.ExceptionAsync(async () =>
        {
            await using var connection = await source.OpenConnectionAsync();
        });

        var snapshot = Assert.IsType<PolicySnapshot>(seen);
        Assert.IsType<PostgresException>(ex);
        Assert.Equal(X509ChainTrustMode.CustomRootTrust, snapshot.TrustMode);
        Assert.Empty(snapshot.CustomRoots);
        Assert.Equal(new[] { lab.RootThumbprint }, snapshot.ExtraRoots);
    }

    /// <summary>
    /// A root given to the builder as a certificate instance is the caller's, and Npgsql hands that same instance to the validation of every
    /// handshake of the data source. The probe leaves it undisposed, so each open validates against it and is accepted.
    /// </summary>
    [Fact]
    public async Task ARootCertificateInstanceOnTheBuilder_StaysUsable_AndEveryOpenOfTheDataSourceIsAccepted()
    {
        using var lab = TlsChainLab.Create();
        var roots = new X509Certificate2Collection();
        roots.ImportFromPemFile(lab.RootPemPath);
        using var labRoot = Assert.Single(roots);
        var builder = PostgresTlsChainPolicy.CreateDataSourceBuilder(lab.ConnectionString(SslMode.VerifyFull));
        builder.UseRootCertificate(labRoot);
        await using var source = builder.Build();

        var first = await OpenSourceAsync(source);
        var second = await OpenSourceAsync(source);

        Assert.Equal(Accepted, first);
        Assert.Equal(Accepted, second);
        Assert.Equal(lab.RootThumbprint, labRoot.Thumbprint);
    }

    /// <summary>
    /// Every handshake that probes the same configured root carries the same copy of it as its candidate issuer, so a handshake leaves no
    /// copy behind. Both opens are accepted, both policies hold one instance, and that instance still reads its thumbprint after both
    /// handshakes ended.
    /// </summary>
    [Theory]
    [InlineData(SslMode.VerifyFull)]
    [InlineData(SslMode.VerifyCA)]
    public async Task TwoHandshakesWithTheSameConfiguredRoot_CarryOneCopyOfIt_AndBothAreAccepted(SslMode mode)
    {
        using var lab = TlsChainLab.Create();
        var connectionString = lab.ConnectionString(mode, withRootCertificate: true);
        var carried = new List<X509Certificate2>();

        var first = await OpenCarryingRootAsync(connectionString, carried);
        var second = await OpenCarryingRootAsync(connectionString, carried);

        Assert.Equal(Accepted, first);
        Assert.Equal(Accepted, second);
        Assert.Equal(2, carried.Count);
        Assert.Same(carried[0], carried[1]);
        Assert.Equal(lab.RootThumbprint, carried[1].Thumbprint);
    }

    /// <summary>Opens one product connection and adds to <paramref name="carried"/> the one certificate the chain policy's extra store held
    /// when the handshake began.</summary>
    private static async Task<string> OpenCarryingRootAsync(string connectionString, List<X509Certificate2> carried)
    {
        try
        {
            await using var connection = PostgresTlsChainPolicy.CreateConnection(connectionString);
            var inner = connection.SslClientAuthenticationOptionsCallback;
            connection.SslClientAuthenticationOptionsCallback = options =>
            {
                inner?.Invoke(options);
                carried.Add(options.CertificateChainPolicy!.ExtraStore.Single());
            };

            await connection.OpenAsync();
            return "opened";
        }
        catch (PostgresException)
        {
            return Accepted;
        }
        catch (Exception)
        {
            return Rejected;
        }
    }

    private static async Task<string> OpenSourceAsync(NpgsqlDataSource source)
    {
        try
        {
            await using var connection = await source.OpenConnectionAsync();
            return "opened";
        }
        catch (PostgresException)
        {
            return Accepted;
        }
        catch (Exception)
        {
            return Rejected;
        }
    }

    /* ---------------------------------------------------------------- the probe-to-handshake window: the verdict trusts the roots Npgsql loads then */

    /// <summary>
    /// The root file holds the old authority's root when the product callback probes it and the new authority's root when Npgsql loads it
    /// for the verdict (the seam replaces the file between the two reads). A server whose chain ends at the old root is refused, as it is
    /// without the callback, and a server whose chain ends at the new root is accepted by the next open, which probes the new file.
    /// </summary>
    [Theory]
    [InlineData(SslMode.VerifyFull)]
    [InlineData(SslMode.VerifyCA)]
    public async Task ARootFileReplacedBetweenTheProbeAndTheHandshake_RefusesTheOldRoot_AndTheNextOpenAcceptsTheNewRoot(SslMode mode)
    {
        using var oldAuthority = TlsChainLab.Create();
        using var newAuthority = TlsChainLab.Create();
        var rootFile = TempFile(".pem");
        try
        {
            File.Copy(oldAuthority.RootPemPath, rootFile, overwrite: true);
            var oldServer = ConnectionStringWithRoot(oldAuthority.ConnectionString(mode), rootFile);
            var newServer = ConnectionStringWithRoot(newAuthority.ConnectionString(mode), rootFile);

            /* The file is stable: the old root is accepted, so the refusal below comes from the replacement and not from the lab. */
            var stable = await OpenAsync(true, oldServer);

            PostgresTlsChainPolicy.AfterRootProbe.Value = () => File.Copy(newAuthority.RootPemPath, rootFile, overwrite: true);
            string refused;
            try
            {
                refused = await OpenAsync(true, oldServer);
            }
            finally
            {
                PostgresTlsChainPolicy.AfterRootProbe.Value = null;
            }

            var nextOpen = await OpenAsync(true, newServer);
            var rawAfterReplacement = await OpenAsync(false, oldServer);

            Assert.Equal(Accepted, stable);
            Assert.Equal(Rejected, refused);
            Assert.Equal(Accepted, nextOpen);
            Assert.Equal(Rejected, rawAfterReplacement);
        }
        finally
        {
            File.Delete(rootFile);
        }
    }

    /// <summary>The policy of a handshake whose root file was replaced after the probe still names the probed root only as a candidate
    /// issuer, so the roots the verdict trusts are the ones Npgsql adds to the custom trust store and nothing the policy put there.</summary>
    [Fact]
    public async Task TheProbedRoot_NeverAnchorsTheVerdict_WhenTheFileChangesAfterTheProbe()
    {
        using var oldAuthority = TlsChainLab.Create();
        using var newAuthority = TlsChainLab.Create();
        var rootFile = TempFile(".pem");
        try
        {
            File.Copy(oldAuthority.RootPemPath, rootFile, overwrite: true);
            PolicySnapshot? seen = null;
            PostgresTlsChainPolicy.AfterRootProbe.Value = () => File.Copy(newAuthority.RootPemPath, rootFile, overwrite: true);
            try
            {
                await OpenAsync(true, ConnectionStringWithRoot(oldAuthority.ConnectionString(SslMode.VerifyFull), rootFile), s => seen = s);
            }
            finally
            {
                PostgresTlsChainPolicy.AfterRootProbe.Value = null;
            }

            var snapshot = Assert.IsType<PolicySnapshot>(seen);
            Assert.Empty(snapshot.CustomRoots);
            Assert.Equal(new[] { oldAuthority.RootThumbprint }, snapshot.ExtraRoots);
        }
        finally
        {
            File.Delete(rootFile);
        }
    }

    /// <summary>A verifying handshake with no root configured is the system trust path: the options stay as Npgsql built them, with
    /// downloads on, because a download can be the one thing that completes the chain.</summary>
    [Theory]
    [InlineData(SslMode.VerifyFull)]
    [InlineData(SslMode.VerifyCA)]
    public async Task AVerifyingOpenWithNoRoot_LeavesTheChainPolicyUntouched_AndIsRejected_AsWithoutTheCallback(SslMode mode)
    {
        using var labWithCallback = TlsChainLab.Create();
        using var labWithout = TlsChainLab.Create();
        PolicySnapshot? seen = null;
        var previous = Environment.GetEnvironmentVariable("PGSSLROOTCERT");
        Environment.SetEnvironmentVariable("PGSSLROOTCERT", null);
        try
        {
            var outcome = await OpenAsync(true, labWithCallback.ConnectionString(mode), s => seen = s);
            var rawOutcome = await OpenAsync(false, labWithout.ConnectionString(mode));

            var snapshot = Assert.IsType<PolicySnapshot>(seen);
            Assert.False(snapshot.HasPolicy);
            Assert.Equal(Rejected, rawOutcome);
            Assert.Equal(rawOutcome, outcome);
            Assert.Equal(Fetched(labWithout), Fetched(labWithCallback));
        }
        finally
        {
            Environment.SetEnvironmentVariable("PGSSLROOTCERT", previous);
        }
    }

    /// <summary>A root file that cannot be read is doubt: the options stay as Npgsql built them and the open ends as it does without the
    /// callback. The missing file and the file that holds no certificate are the two ways Npgsql's own load throws.</summary>
    [Theory]
    [InlineData(SslMode.VerifyFull, "missing")]
    [InlineData(SslMode.VerifyCA, "missing")]
    [InlineData(SslMode.VerifyFull, "garbage")]
    [InlineData(SslMode.VerifyCA, "garbage")]
    public async Task AnUnreadableRootFile_LeavesTheChainPolicyUntouched_AndIsRejected_AsWithoutTheCallback(SslMode mode, string kind)
    {
        using var labWithCallback = TlsChainLab.Create();
        using var labWithout = TlsChainLab.Create();
        var path = TempFile(".pem");
        if (kind == "garbage")
        {
            await File.WriteAllTextAsync(path, "this file holds no certificate");
        }

        try
        {
            PolicySnapshot? seen = null;

            var outcome = await OpenAsync(true, ConnectionStringWithRoot(labWithCallback.ConnectionString(mode), path), s => seen = s);
            var rawOutcome = await OpenAsync(false, ConnectionStringWithRoot(labWithout.ConnectionString(mode), path));

            var snapshot = Assert.IsType<PolicySnapshot>(seen);
            Assert.False(snapshot.HasPolicy);
            Assert.Equal(Rejected, rawOutcome);
            Assert.Equal(rawOutcome, outcome);
        }
        finally
        {
            File.Delete(path);
        }
    }

    /// <summary>A root file with several certificates is doubt as well: Npgsql trusts every certificate in it, the policy names none, and the
    /// open ends as it does without the callback.</summary>
    [Theory]
    [InlineData(SslMode.VerifyFull)]
    [InlineData(SslMode.VerifyCA)]
    public async Task ARootFileWithTwoCertificates_LeavesTheChainPolicyUntouched_AndIsAccepted_AsWithoutTheCallback(SslMode mode)
    {
        using var labWithCallback = TlsChainLab.Create();
        using var labWithout = TlsChainLab.Create();
        using var other = TlsChainLab.Create();
        var bundleForCallback = TempFile(".pem");
        var bundleForRaw = TempFile(".pem");
        try
        {
            var otherPem = await File.ReadAllTextAsync(other.RootPemPath);
            /* A newline between the two blocks: the PEM text of one certificate has no trailing newline, and a block glued to the one before it is not found. */
            await File.WriteAllTextAsync(bundleForCallback, otherPem + Environment.NewLine + await File.ReadAllTextAsync(labWithCallback.RootPemPath));
            await File.WriteAllTextAsync(bundleForRaw, otherPem + Environment.NewLine + await File.ReadAllTextAsync(labWithout.RootPemPath));
            PolicySnapshot? seen = null;

            var outcome = await OpenAsync(true, ConnectionStringWithRoot(labWithCallback.ConnectionString(mode), bundleForCallback), s => seen = s);
            var rawOutcome = await OpenAsync(false, ConnectionStringWithRoot(labWithout.ConnectionString(mode), bundleForRaw));

            var snapshot = Assert.IsType<PolicySnapshot>(seen);
            Assert.False(snapshot.HasPolicy);
            Assert.Equal(Accepted, rawOutcome);
            Assert.Equal(rawOutcome, outcome);
            Assert.Equal(Fetched(labWithout), Fetched(labWithCallback));
        }
        finally
        {
            File.Delete(bundleForCallback);
            File.Delete(bundleForRaw);
        }
    }

    /* ---------------------------------------------------------------- the trust-all handshakes keep their policy, the retry included */

    [Theory]
    [InlineData(SslMode.Require)]
    [InlineData(SslMode.Prefer)]
    public async Task ATrustAllOpen_GetsAPolicyWithDownloadsOffAndNoRevocationCheck(SslMode mode)
    {
        using var lab = TlsChainLab.Create();
        PolicySnapshot? seen = null;

        var outcome = await OpenAsync(true, lab.ConnectionString(mode, checkRevocation: true), s => seen = s);

        var snapshot = Assert.IsType<PolicySnapshot>(seen);
        Assert.Equal(Accepted, outcome);
        Assert.True(snapshot.HasPolicy);
        Assert.True(snapshot.DownloadsDisabled);
        Assert.Equal(X509RevocationMode.NoCheck, snapshot.RevocationMode);
        Assert.Empty(snapshot.CustomRoots);
        lab.AssertNoClientRequests();
    }

    /// <summary>Allow starts without TLS, the server refuses that startup, and Npgsql retries as Require. The retry reaches the options
    /// callback the same way any Require handshake does and gets the policy with downloads off.</summary>
    [Fact]
    public async Task Allow_RetriesAsRequire_ThroughTheSameCallback_AndTheRetryGetsADownloadsOffPolicy()
    {
        using var lab = TlsChainLab.Create();
        var snapshots = new List<PolicySnapshot>();

        var outcome = await OpenAsync(true, lab.ConnectionString(SslMode.Allow), snapshots.Add);

        Assert.Equal(Accepted, outcome);
        var retry = Assert.Single(snapshots);
        Assert.True(retry.HasPolicy);
        Assert.True(retry.DownloadsDisabled);
        Assert.Equal(X509RevocationMode.NoCheck, retry.RevocationMode);
        Assert.True(lab.Connections >= 2, "a plain startup first, then the TLS retry");
        lab.AssertNoClientRequests();
    }
}
