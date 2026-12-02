using System.Threading;
using System.Threading.Tasks;
using Darling.Tests;
using Npgsql;
using Xunit;

namespace PerformanceMonitor.Exporter.Tests;

/// <summary>
/// #10270: the Exporter opens its store connections through the chain policy it compiles from the Storage project. A handshake whose
/// validation callback accepts any chain fetches no issuer, CRL or OCSP address, and a verifying handshake runs as it does without
/// the callback. Each test builds its own certificate authority and a loopback responder that counts every request (the lab is
/// linked from Darling.Tests), so the checks count requests and read outcomes and never read a clock.
/// </summary>
public sealed class StoreConnectionFactoryTlsChainTests
{
    [Theory]
    [InlineData(SslMode.Require)]
    [InlineData(SslMode.Prefer)]
    [InlineData(SslMode.Allow)]
    public async Task OpenAsync_NonVerifyingMode_FetchesNothing_AndTheCertificateIsAccepted(SslMode mode)
    {
        using var lab = TlsChainLab.Create(revokeLeaf: true);
        var builder = new NpgsqlConnectionStringBuilder(lab.ConnectionString(mode, checkRevocation: true));

        await Assert.ThrowsAsync<PostgresException>(() => StoreConnectionFactory.OpenAsync(builder, CancellationToken.None));

        Assert.Empty(lab.FetchPaths);
        Assert.Equal(1, lab.TlsCompleted);
    }

    /// <summary>The control: the same lab without the callback fetches the issuer, so the zero above is the callback.</summary>
    [Fact]
    public async Task RawConstruction_FetchesTheIssuer()
    {
        using var lab = TlsChainLab.Create();
        await using var connection = new NpgsqlConnection(lab.ConnectionString(SslMode.Require));

        await Assert.ThrowsAsync<PostgresException>(() => connection.OpenAsync());

        Assert.Contains(lab.FetchPaths, p => p.EndsWith("/ca.cer"));
    }

    [Fact]
    public async Task OpenAsync_VerifyFullWithTheRootCertificate_FetchesTheIssuer_AndIsAccepted()
    {
        using var lab = TlsChainLab.Create();
        var builder = new NpgsqlConnectionStringBuilder(lab.ConnectionString(SslMode.VerifyFull, withRootCertificate: true));

        await Assert.ThrowsAsync<PostgresException>(() => StoreConnectionFactory.OpenAsync(builder, CancellationToken.None));

        Assert.Contains(lab.FetchPaths, p => p.EndsWith("/ca.cer"));
        Assert.Equal(1, lab.TlsCompleted);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task OpenAsync_VerifyFull_ExpiredIssuerOrRevokedLeafWithTheCheckOn_IsRejected(bool expiredIssuing, bool revokeLeaf)
    {
        using var lab = TlsChainLab.Create(expiredIssuing, revokeLeaf);
        var builder = new NpgsqlConnectionStringBuilder(lab.ConnectionString(SslMode.VerifyFull, withRootCertificate: true, checkRevocation: true));

        var ex = await Record.ExceptionAsync(() => StoreConnectionFactory.OpenAsync(builder, CancellationToken.None));

        Assert.NotNull(ex);
        Assert.IsNotType<PostgresException>(ex);
        Assert.Equal(0, lab.TlsCompleted);
    }
}
