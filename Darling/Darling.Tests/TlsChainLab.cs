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
using System.Diagnostics;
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
/// The collection for every class that builds a <see cref="TlsChainLab"/>. xunit runs a DisableParallelization collection on its own,
/// after the parallel classes. On Windows the first handshake in a process can wait out the platform's chain URL retrieval timeout
/// twice, so the classes that build a lab run apart from the others and no other class runs while a lab handshake is in flight.
/// </summary>
[Xunit.CollectionDefinition(Name, DisableParallelization = true)]
public sealed class TlsChainLabCollection
{
    /// <summary>The collection name.</summary>
    public const string Name = "tls-chain-lab";
}

/// <summary>
/// #10270: a PostgreSQL TLS lab on loopback, built fresh for each test. A root, an issuing CA the root signed and a server
/// certificate the issuing CA signed, all new, so nothing .NET cached from another test (it keeps the intermediates it fetches)
/// can answer for this one. The server certificate names this lab's own responder for its issuer (AIA) and its revocation list
/// (CRL), and the server sends the certificate alone, so a client has to fetch the issuer to build the chain. The responder counts
/// every request it gets, which is how a test tells a handshake that fetched from one that did not, without any timing.
///
/// <para>A request is the client's only if it arrives after the server has written its first handshake flight, because a client
/// cannot know the certificate's addresses before it has the certificate. The server's own TLS stack can ask for them while it
/// prepares that flight (Windows SChannel builds the server's chain from the leaf), so the lab answers a request that arrives
/// earlier with 404 and lists it apart in <see cref="ServerSidePaths"/>. <see cref="FetchPaths"/> then holds the client's
/// requests alone, and the server's lookup neither counts as a client fetch nor leaves the issuer behind for the client to find
/// in a cache. A platform whose server stack builds no chain asks for nothing, which <see cref="AssertNoClientRequests"/>
/// checks. <see cref="Describe"/> lists every event with its time since the lab was built, for a failure message.</para>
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
    private readonly ConcurrentQueue<string> _serverPaths = new();
    private readonly ConcurrentQueue<string> _events = new();
    private readonly Stopwatch _clock = Stopwatch.StartNew();
    private readonly Task _responderLoop;
    private readonly Task _serverLoop;
    private int _tlsCompleted;
    private int _connections;
    private int _serverBuilding;

    private TlsChainLab(bool expiredIssuing, bool revokeLeaf, bool nameMismatch, bool ocspOnly)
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
        var leafRequest = new CertificateRequest(nameMismatch ? "CN=mismatch.invalid" : "CN=127.0.0.1", leafKey, HashAlgorithmName.SHA256);
        leafRequest.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, true));
        leafRequest.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.DigitalSignature, true));
        leafRequest.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension(new OidCollection { new Oid("1.3.6.1.5.5.7.3.1") }, false));
        var names = new SubjectAlternativeNameBuilder();
        if (nameMismatch)
        {
            names.AddDnsName("mismatch.invalid");
        }
        else
        {
            names.AddDnsName("localhost");
            names.AddIpAddress(IPAddress.Loopback);
        }

        leafRequest.CertificateExtensions.Add(names.Build());
        leafRequest.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(leafRequest.PublicKey, false));
        leafRequest.CertificateExtensions.Add(X509AuthorityKeyIdentifierExtension.CreateFromCertificate(issuing, true, false));
        leafRequest.CertificateExtensions.Add(new X509AuthorityInformationAccessExtension(
            ocspOnly ? new[] { $"{baseUrl}/ocsp" } : null, [$"{baseUrl}/ca.cer"], false));
        if (!ocspOnly)
        {
            leafRequest.CertificateExtensions.Add(CertificateRevocationListBuilder.BuildCrlDistributionPointExtension([$"{baseUrl}/ca.crl"]));
        }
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
        RootThumbprint = root.Thumbprint;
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

    private volatile bool _responderSilent;

    /// <summary>True makes the responder take every client request and never answer it, for a server whose fetch points hang.</summary>
    public bool ResponderSilent
    {
        get => _responderSilent;
        set => _responderSilent = value;
    }

    /// <summary>The thumbprint of this lab's root, so a test can tell which root a chain policy trusts.</summary>
    public string RootThumbprint { get; }

    /// <summary>The issuing CA, so a test can remove what .NET cached of it.</summary>
    public X509Certificate2 Issuing { get; }

    /// <summary>The requests the client made to the AIA, CRL and OCSP responder.</summary>
    public int FetchHits => _paths.Count;

    /// <summary>The paths the client asked the responder for, in arrival order.</summary>
    public IReadOnlyCollection<string> FetchPaths => _paths.ToArray();

    /// <summary>The paths the server's own TLS stack asked the responder for while it prepared its first flight, in arrival order.
    /// The responder answered each with 404.</summary>
    public IReadOnlyCollection<string> ServerSidePaths => _serverPaths.ToArray();

    /// <summary>Every event the lab saw with its time in milliseconds since the lab was built, one per line, for a failure message.</summary>
    public string Describe() => string.Join(Environment.NewLine, _events);

    /// <summary>Asserts the client asked the responder for nothing. Where the server's TLS stack builds no chain of its own the server
    /// asks for nothing too, so the check also holds the ordering the lab relies on: a request that came before the server's first flight
    /// would be listed as the server's and kept out of the client's list.</summary>
    public void AssertNoClientRequests()
    {
        Xunit.Assert.True(_paths.IsEmpty, $"The client asked the responder for {string.Join(", ", _paths)}.{Environment.NewLine}{Describe()}");
        if (!OperatingSystem.IsWindows())
        {
            Xunit.Assert.True(_serverPaths.IsEmpty, $"The server asked the responder for {string.Join(", ", _serverPaths)}.{Environment.NewLine}{Describe()}");
        }
    }

    /// <summary>The TLS handshakes the server finished. Exact for a handshake the client accepted, unreliable for one it rejected.</summary>
    public int TlsCompleted => Volatile.Read(ref _tlsCompleted);

    /// <summary>The TCP connections the server accepted.</summary>
    public int Connections => Volatile.Read(ref _connections);

    /// <summary>A lab with a valid chain by default. <paramref name="expiredIssuing"/> expires the issuing CA, <paramref name="revokeLeaf"/>
    /// lists the server certificate on the issuing CA's revocation list, and <paramref name="nameMismatch"/> gives the server certificate a
    /// name that is not the address the client connects to. <paramref name="ocspOnly"/> gives the server certificate an OCSP responder address
    /// and no revocation list: the responder answers that address with 404, so a client that checks revocation cannot learn the status.</summary>
    public static TlsChainLab Create(bool expiredIssuing = false, bool revokeLeaf = false, bool nameMismatch = false, bool ocspOnly = false) =>
        new(expiredIssuing, revokeLeaf, nameMismatch, ocspOnly);

    /// <summary>A connection string for this lab. Unpooled, so no earlier open shapes this one, and without GSS so no
    /// Kerberos attempt comes first. The connect budget outlasts two waits of the platform's chain URL retrieval timeout, because
    /// the first handshake in a process can spend one in the server's TLS stack and one in the client's chain build.</summary>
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
            Timeout = 90,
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
    /// role, so without the reload the fake server's handshake fails on Windows. The reloaded key works on every platform and never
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
                var fromServer = Volatile.Read(ref _serverBuilding) > 0;
                (fromServer ? _serverPaths : _paths).Enqueue(path);
                Log($"responder: {(fromServer ? "the server's TLS stack" : "the client")} asked {path}");
                if (!fromServer && ResponderSilent)
                {
                    /* A fetch point that takes the request and never answers: the connection stays open until the lab stops. */
                    await new TaskCompletionSource().Task.WaitAsync(_stop.Token);
                }

                var (status, contentType, body) =
                    fromServer ? ("404 Not Found", "text/plain", Array.Empty<byte>())
                    : path == $"/{_prefix}/ca.cer" ? ("200 OK", "application/pkix-cert", _issuingDer)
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
                Log("server: SSL request answered, the TLS handshake starts");
                await using var transport = new FlightStream(this, client.Client);
                await using var tls = new SslStream(transport);
                transport.StartBuilding();
                try
                {
                    await tls.AuthenticateAsServerAsync(new SslServerAuthenticationOptions { ServerCertificateContext = _context }, _stop.Token);
                }
                finally
                {
                    transport.StopBuilding("server: the handshake ended before it wrote a flight");
                }

                Log("server: the TLS handshake is done");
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

    private void Log(string text) => _events.Enqueue($"{_clock.ElapsedMilliseconds,7} ms  {text}");

    /// <summary>The server's side of a connection once it speaks TLS. The first write is the server's first handshake flight, so a
    /// request the responder hears before it is the server's own and a request after it is the client's. The mark is set before the
    /// write starts, so a client that has the certificate can only ask after it.</summary>
    private sealed class FlightStream : NetworkStream
    {
        private readonly TlsChainLab _lab;
        private int _building;

        public FlightStream(TlsChainLab lab, Socket socket)
            : base(socket, ownsSocket: false)
        {
            _lab = lab;
        }

        public void StartBuilding()
        {
            if (Interlocked.Exchange(ref _building, 1) == 0)
            {
                Interlocked.Increment(ref _lab._serverBuilding);
            }
        }

        public void StopBuilding(string reason)
        {
            if (Interlocked.Exchange(ref _building, 0) == 1)
            {
                Interlocked.Decrement(ref _lab._serverBuilding);
                _lab.Log(reason);
            }
        }

        public override void Write(byte[] buffer, int offset, int count)
        {
            StopBuilding("server: the first flight is written");
            base.Write(buffer, offset, count);
        }

        public override void Write(ReadOnlySpan<byte> buffer)
        {
            StopBuilding("server: the first flight is written");
            base.Write(buffer);
        }

        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
        {
            StopBuilding("server: the first flight is written");
            return base.WriteAsync(buffer, offset, count, cancellationToken);
        }

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            StopBuilding("server: the first flight is written");
            return base.WriteAsync(buffer, cancellationToken);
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
