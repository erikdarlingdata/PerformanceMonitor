/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

#nullable enable

using System;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Numerics;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace Darling.Tests;

/// <summary>
/// #10270: a PostgreSQL TLS lab on loopback, built fresh for each test. A root, an issuing CA the root signed and a server
/// certificate the issuing CA signed, all new, so nothing .NET cached from another test (it keeps the intermediates it fetches)
/// can answer for this one. The server certificate names this lab's own responder for its issuer (AIA) and its revocation list
/// (CRL), and the server sends the certificate alone, so a client has to fetch the issuer to build the chain. The responder counts
/// every request it gets, which is how a test tells a handshake that fetched from one that did not, without any timing.
///
/// <para>The PostgreSQL side is a listener that answers the SSL request, completes the TLS handshake and answers the startup
/// message with a FATAL error, so a handshake the client accepts ends in a <see cref="PostgresException"/> and one it rejects ends
/// in a TLS failure. <see cref="TlsCompleted"/> counts the handshakes the server finished: a handshake the client accepted is always
/// counted before the client sees the FATAL error, and one it rejected may or may not be (TLS 1.3 lets the server finish before it
/// hears the client's alert), so a test reads the count only for a handshake it expects the client to accept. A plain (no SSL
/// request) startup is answered with the same error, which is what makes Allow retry as Require.</para>
///
/// <para>Nothing is added to a certificate store. The server sends only its own certificate, so SslStream has no extra certificates to
/// copy into an intermediate store.</para>
/// </summary>
internal sealed class TlsChainLab : IDisposable
{
    private const int SslRequestCode = 80877103;

    private readonly List<IDisposable> _owned = [];
    private readonly CancellationTokenSource _stop = new();
    private readonly TcpListener _responder;
    private readonly TcpListener _server;
    private readonly string _folder;
    private readonly string _prefix = Guid.NewGuid().ToString("N")[..10];
    private readonly byte[] _issuingDer;
    private readonly byte[] _issuingCrl;
    private readonly byte[] _rootCrl;
    private readonly SslStreamCertificateContext _context;
    private readonly ConcurrentQueue<string> _paths = new();
    private readonly Task _responderLoop;
    private readonly Task _serverLoop;
    private int _tlsCompleted;
    private int _connections;

    private TlsChainLab(bool expiredIssuing, bool revokeLeaf)
    {
        _folder = Path.Combine(Path.GetTempPath(), "tls-lab-" + _prefix);
        Directory.CreateDirectory(_folder);

        _responder = new TcpListener(IPAddress.Loopback, 0);
        _responder.Start();
        _server = new TcpListener(IPAddress.Loopback, 0);
        _server.Start();
        var responderPort = ((IPEndPoint)_responder.LocalEndpoint).Port;
        Port = ((IPEndPoint)_server.LocalEndpoint).Port;
        var baseUrl = $"http://127.0.0.1:{responderPort}/{_prefix}";

        var now = DateTimeOffset.UtcNow;
        var rootKey = NewKey();
        var rootRequest = new CertificateRequest($"CN=lab root {_prefix}", rootKey, HashAlgorithmName.SHA256);
        rootRequest.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, true, 1, true));
        rootRequest.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.KeyCertSign | X509KeyUsageFlags.CrlSign, true));
        rootRequest.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(rootRequest.PublicKey, false));
        var root = Own(rootRequest.CreateSelfSigned(now.AddDays(-10), now.AddDays(30)));

        var issuingKey = NewKey();
        var issuingRequest = new CertificateRequest($"CN=lab issuing {_prefix}", issuingKey, HashAlgorithmName.SHA256);
        issuingRequest.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, true, 0, true));
        issuingRequest.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.KeyCertSign | X509KeyUsageFlags.CrlSign, true));
        issuingRequest.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(issuingRequest.PublicKey, false));
        issuingRequest.CertificateExtensions.Add(X509AuthorityKeyIdentifierExtension.CreateFromCertificate(root, true, false));
        issuingRequest.CertificateExtensions.Add(CertificateRevocationListBuilder.BuildCrlDistributionPointExtension([$"{baseUrl}/root.crl"]));
        var issuingFrom = expiredIssuing ? now.AddDays(-9) : now.AddDays(-5);
        var issuingTo = expiredIssuing ? now.AddDays(-1) : now.AddDays(20);
        using var issuingNoKey = issuingRequest.Create(root.SubjectName, X509SignatureGenerator.CreateForECDsa(rootKey), issuingFrom, issuingTo, Serial());
        var issuing = Own(issuingNoKey.CopyWithPrivateKey(issuingKey));
        _issuingDer = issuing.RawData;

        var leafKey = NewKey();
        var leafRequest = new CertificateRequest("CN=127.0.0.1", leafKey, HashAlgorithmName.SHA256);
        leafRequest.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, true));
        leafRequest.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.DigitalSignature, true));
        leafRequest.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension(new OidCollection { new Oid("1.3.6.1.5.5.7.3.1") }, false));
        var names = new SubjectAlternativeNameBuilder();
        names.AddDnsName("localhost");
        names.AddIpAddress(IPAddress.Loopback);
        leafRequest.CertificateExtensions.Add(names.Build());
        leafRequest.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(leafRequest.PublicKey, false));
        leafRequest.CertificateExtensions.Add(X509AuthorityKeyIdentifierExtension.CreateFromCertificate(issuing, true, false));
        leafRequest.CertificateExtensions.Add(new X509AuthorityInformationAccessExtension(null, [$"{baseUrl}/ca.cer"], false));
        leafRequest.CertificateExtensions.Add(CertificateRevocationListBuilder.BuildCrlDistributionPointExtension([$"{baseUrl}/ca.crl"]));
        using var leafNoKey = leafRequest.Create(issuing.SubjectName, X509SignatureGenerator.CreateForECDsa(issuingKey), now.AddDays(-1), now.AddDays(10), Serial());
        var leaf = Own(ReloadWithUsableKey(leafNoKey.CopyWithPrivateKey(leafKey)));

        var issuingList = new CertificateRevocationListBuilder();
        if (revokeLeaf)
        {
            issuingList.AddEntry(leaf, now.AddHours(-1), X509RevocationReason.KeyCompromise);
        }

        _issuingCrl = issuingList.Build(issuing, BigInteger.One, now.AddDays(5), HashAlgorithmName.SHA256, null, now.AddHours(-2));
        _rootCrl = new CertificateRevocationListBuilder().Build(root, BigInteger.One, now.AddDays(5), HashAlgorithmName.SHA256, null, now.AddHours(-2));

        RootPemPath = Path.Combine(_folder, "root.pem");
        File.WriteAllText(RootPemPath, root.ExportCertificatePem());
        Issuing = issuing;

        /* The certificate alone: no extra certificates, so SslStream copies nothing into a store. */
        _context = SslStreamCertificateContext.Create(leaf, additionalCertificates: null, offline: true);

        _responderLoop = Task.Run(() => AcceptLoopAsync(_responder, RespondAsync));
        _serverLoop = Task.Run(() => AcceptLoopAsync(_server, ServeAsync));
    }

    /// <summary>The port of the PostgreSQL side of the lab.</summary>
    public int Port { get; }

    /// <summary>A PEM file holding this lab's root, for a Root Certificate setting.</summary>
    public string RootPemPath { get; }

    /// <summary>The issuing CA, so a test can remove what .NET cached of it.</summary>
    public X509Certificate2 Issuing { get; }

    /// <summary>The requests the AIA, CRL and OCSP responder has answered.</summary>
    public int FetchHits => _paths.Count;

    /// <summary>The paths the responder was asked for, in arrival order.</summary>
    public IReadOnlyCollection<string> FetchPaths => _paths.ToArray();

    /// <summary>The TLS handshakes the server finished. Exact for a handshake the client accepted, unreliable for one it rejected.</summary>
    public int TlsCompleted => Volatile.Read(ref _tlsCompleted);

    /// <summary>The TCP connections the server accepted.</summary>
    public int Connections => Volatile.Read(ref _connections);

    public static TlsChainLab Create(bool expiredIssuing = false, bool revokeLeaf = false) => new(expiredIssuing, revokeLeaf);

    /// <summary>A connection string for this lab. Unpooled, so no earlier open shapes this one, and without GSS so no
    /// Kerberos attempt comes first.</summary>
    public string ConnectionString(SslMode mode, bool withRootCertificate = false, bool checkRevocation = false) =>
        new NpgsqlConnectionStringBuilder
        {
            Host = "127.0.0.1",
            Port = Port,
            Username = "lab",
            Database = "lab",
            SslMode = mode,
            GssEncryptionMode = GssEncryptionMode.Disable,
            Pooling = false,
            Timeout = 20,
            RootCertificate = withRootCertificate ? RootPemPath : null,
            CheckCertificateRevocation = checkRevocation,
        }.ConnectionString;

    private ECDsa NewKey()
    {
        var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        _owned.Add(key);
        return key;
    }

    private static byte[] Serial()
    {
        var serial = RandomNumberGenerator.GetBytes(12);
        serial[0] = (byte)((serial[0] & 0x7F) | 0x01);
        return serial;
    }

    private X509Certificate2 Own(X509Certificate2 certificate)
    {
        _owned.Add(certificate);
        return certificate;
    }

    /// <summary>
    /// Reloads a certificate that carries an in-memory key from its PKCS#12 image. SChannel cannot use an in-memory key for the server
    /// role, so without the reload the fake server's handshake fails on Windows; the reloaded key works on every platform and never
    /// reaches a certificate store.
    /// </summary>
    private static X509Certificate2 ReloadWithUsableKey(X509Certificate2 withKey)
    {
        using (withKey)
        {
            return X509CertificateLoader.LoadPkcs12(withKey.Export(X509ContentType.Pfx), null);
        }
    }

    private async Task AcceptLoopAsync(TcpListener listener, Func<TcpClient, Task> handle)
    {
        while (!_stop.IsCancellationRequested)
        {
            TcpClient client;
            try
            {
                client = await listener.AcceptTcpClientAsync(_stop.Token);
            }
            catch (Exception)
            {
                return;
            }

            _ = Task.Run(() => handle(client));
        }
    }

    private async Task RespondAsync(TcpClient client)
    {
        using (client)
        {
            try
            {
                await using var stream = client.GetStream();
                var buffer = new byte[4096];
                var read = 0;
                var text = string.Empty;
                while (!text.Contains("\r\n\r\n", StringComparison.Ordinal) && read < buffer.Length)
                {
                    var count = await stream.ReadAsync(buffer.AsMemory(read), _stop.Token);
                    if (count == 0)
                    {
                        break;
                    }

                    read += count;
                    text = Encoding.ASCII.GetString(buffer, 0, read);
                }

                var parts = text.Split("\r\n")[0].Split(' ');
                var path = parts.Length > 1 ? parts[1] : string.Empty;
                _paths.Enqueue(path);

                var (status, contentType, body) =
                    path == $"/{_prefix}/ca.cer" ? ("200 OK", "application/pkix-cert", _issuingDer)
                    : path == $"/{_prefix}/ca.crl" ? ("200 OK", "application/pkix-crl", _issuingCrl)
                    : path == $"/{_prefix}/root.crl" ? ("200 OK", "application/pkix-crl", _rootCrl)
                    : ("404 Not Found", "text/plain", Array.Empty<byte>());
                var head = Encoding.ASCII.GetBytes(
                    $"HTTP/1.1 {status}\r\nContent-Type: {contentType}\r\nContent-Length: {body.Length}\r\nConnection: close\r\n\r\n");
                await stream.WriteAsync(head, _stop.Token);
                await stream.WriteAsync(body, _stop.Token);
            }
            catch (Exception) when (!_stop.IsCancellationRequested)
            {
                /* the client went away */
            }
            catch (OperationCanceledException)
            {
                /* the lab is stopping */
            }
        }
    }

    private async Task ServeAsync(TcpClient client)
    {
        using (client)
        {
            try
            {
                Interlocked.Increment(ref _connections);
                await using var stream = client.GetStream();
                var head = new byte[8];
                await stream.ReadExactlyAsync(head, _stop.Token);
                if (BinaryPrimitives.ReadInt32BigEndian(head.AsSpan(4)) != SslRequestCode)
                {
                    /* A startup message sent without TLS: read it and refuse it, which is what makes Allow retry as Require. */
                    var rest = new byte[Math.Max(0, BinaryPrimitives.ReadInt32BigEndian(head) - 8)];
                    await stream.ReadExactlyAsync(rest, _stop.Token);
                    await WriteFatalAsync(stream);
                    return;
                }

                await stream.WriteAsync(new[] { (byte)'S' }, _stop.Token);
                await using var tls = new SslStream(stream);
                await tls.AuthenticateAsServerAsync(new SslServerAuthenticationOptions { ServerCertificateContext = _context }, _stop.Token);
                Interlocked.Increment(ref _tlsCompleted);

                var length = new byte[4];
                await tls.ReadExactlyAsync(length, _stop.Token);
                await tls.ReadExactlyAsync(new byte[Math.Max(0, BinaryPrimitives.ReadInt32BigEndian(length) - 4)], _stop.Token);
                await WriteFatalAsync(tls);
            }
            catch (Exception) when (!_stop.IsCancellationRequested)
            {
                /* the client ended the handshake on purpose */
            }
            catch (OperationCanceledException)
            {
                /* the lab is stopping */
            }
        }
    }

    /// <summary>An ErrorResponse (FATAL, invalid authorization) in the PostgreSQL wire format.</summary>
    private async Task WriteFatalAsync(Stream stream)
    {
        using var fields = new MemoryStream();
        foreach (var (code, text) in new[] { ('S', "FATAL"), ('V', "FATAL"), ('C', "28000"), ('M', "lab: no login here") })
        {
            fields.WriteByte((byte)code);
            fields.Write(Encoding.ASCII.GetBytes(text));
            fields.WriteByte(0);
        }

        fields.WriteByte(0);
        var message = new byte[5 + (int)fields.Length];
        message[0] = (byte)'E';
        BinaryPrimitives.WriteInt32BigEndian(message.AsSpan(1), 4 + (int)fields.Length);
        fields.ToArray().CopyTo(message, 5);
        await stream.WriteAsync(message, _stop.Token);
        await stream.FlushAsync(_stop.Token);
    }

    public void Dispose()
    {
        _stop.Cancel();
        _responder.Stop();
        _server.Stop();
        try
        {
            Task.WaitAll([_responderLoop, _serverLoop], TimeSpan.FromSeconds(5));
        }
        catch (AggregateException)
        {
            /* the loops end on cancel or on the stopped listener */
        }

        /* .NET keeps an intermediate it fetched. Taking this lab's copy out of the account's store leaves the store as it was found. */
        try
        {
            using var store = new X509Store(StoreName.CertificateAuthority, StoreLocation.CurrentUser);
            store.Open(OpenFlags.ReadWrite | OpenFlags.OpenExistingOnly);
            store.Remove(Issuing);
        }
        catch (CryptographicException)
        {
            /* this account has no such store, so nothing was cached there */
        }

        foreach (var item in _owned)
        {
            item.Dispose();
        }

        _stop.Dispose();
        try
        {
            File.Delete(RootPemPath);
            Directory.Delete(_folder);
        }
        catch (IOException)
        {
            /* a temp folder left behind holds only a public root certificate */
        }
    }
}
