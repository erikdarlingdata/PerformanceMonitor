using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace Darling.Tests;

internal enum FakeAuth
{
    Trust,
    Md5,
    Scram,
    Cleartext,
    UnknownMechanism,
    ScramWithoutProof,
    ScramContinuedTwice,
}

internal enum FakeTls
{
    No,
    Yes,
    YesThenPlainBytes,
    Silent,
}

/// <summary>A scripted PgBouncer console on a loopback port. Every reply carries a notice to be skipped.</summary>
internal sealed class FakePgBouncer : IDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly CancellationTokenSource _stop = new();
    private readonly Lazy<X509Certificate2> _certificate = new(CreateCertificate);

    public FakeAuth Auth { get; init; } = FakeAuth.Trust;

    public FakeTls Tls { get; init; } = FakeTls.No;

    public string Password { get; init; } = "s3cret-Pa55";

    public bool BadSignature { get; init; }

    public (string State, string Text)? StartupError { get; init; }

    /// <summary>True to read the query and never answer it.</summary>
    public bool SilentOnQuery { get; init; }

    public Dictionary<string, byte[]> Replies { get; } = new(StringComparer.Ordinal)
    {
        ["SHOW VERSION"] = Table(["version"], ["PgBouncer 1.26.1"]),
    };

    public List<string> Queries { get; } = [];

    public List<string> StartupParameters { get; } = [];

    public string? PasswordMessage { get; private set; }

    public TaskCompletionSource Terminated { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public int Port { get; private set; }

    public string CertificatePem => _certificate.Value.ExportCertificatePem();

    public FakePgBouncer Start()
    {
        _listener.Start();
        Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
        _ = Task.Run(AcceptAsync);
        return this;
    }

    public static byte[] Message(char type, params byte[][] body)
    {
        var joined = body.SelectMany(b => b).ToArray();
        var message = new byte[joined.Length + 5];
        message[0] = (byte)type;
        BinaryPrimitives.WriteInt32BigEndian(message.AsSpan(1), joined.Length + 4);
        joined.CopyTo(message, 5);
        return message;
    }

    public static byte[] Int32(int value)
    {
        var bytes = new byte[4];
        BinaryPrimitives.WriteInt32BigEndian(bytes, value);
        return bytes;
    }

    private static byte[] Int16(int value) => [(byte)(value >> 8), (byte)value];

    private static byte[] Text(string value) => Encoding.UTF8.GetBytes(value + "\0");

    public static byte[] Description(params string[] columns) =>
        Message('T', [Int16(columns.Length), .. columns.Select(c => (byte[])[.. Text(c), .. new byte[18]])]);

    public static byte[] Row(params string?[] values) =>
        Message('D', [Int16(values.Length), .. values.Select(v => v is null
            ? Int32(-1)
            : (byte[])[.. Int32(Encoding.UTF8.GetByteCount(v)), .. Encoding.UTF8.GetBytes(v)])]);

    public static byte[] Ready() => Message('Z', [(byte)'I']);

    public static byte[] Notice() => Message('N', Text("Sa notice"), [0]);

    public static byte[] Error(string state, string text) =>
        Message('E', [(byte)'S'], Text("ERROR"), [(byte)'C'], Text(state), [(byte)'M'], Text(text), [0]);

    public static byte[] Join(params byte[][] parts) => parts.SelectMany(p => p).ToArray();

    public static byte[] Table(string[] columns, params string?[][] rows) =>
        Join([Notice(), Description(columns), .. rows.Select(r => Row(r)), Message('C', Text("SHOW")), Ready()]);

    private static X509Certificate2 CreateCertificate()
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest("CN=127.0.0.1", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        var names = new SubjectAlternativeNameBuilder();
        names.AddIpAddress(IPAddress.Loopback);
        request.CertificateExtensions.Add(names.Build());
        using var created = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddMinutes(-5), DateTimeOffset.UtcNow.AddHours(1));
        return X509CertificateLoader.LoadPkcs12(created.Export(X509ContentType.Pfx), null);
    }

    private async Task AcceptAsync()
    {
        while (!_stop.IsCancellationRequested)
        {
            try
            {
                var client = await _listener.AcceptTcpClientAsync(_stop.Token);
                _ = Task.Run(() => HandleAsync(client, _stop.Token));
            }
            catch (Exception)
            {
                /* The listener stops with the server. */
            }
        }
    }

    private async Task HandleAsync(TcpClient client, CancellationToken ct)
    {
        using (client)
        {
            try
            {
                await ServeAsync(client.GetStream(), ct);
            }
            catch (Exception)
            {
                /* A client that hangs up early ends only its own connection. */
            }
        }
    }

    private async Task ServeAsync(Stream stream, CancellationToken ct)
    {
        await stream.ReadExactlyAsync(new byte[8], ct);
        switch (Tls)
        {
            case FakeTls.Silent:
                await Task.Delay(Timeout.Infinite, ct);
                return;
            case FakeTls.No:
                await stream.WriteAsync("N"u8.ToArray(), ct);
                await ConverseAsync(stream, ct);
                return;
            case FakeTls.YesThenPlainBytes:
                await stream.WriteAsync("Sinjected"u8.ToArray(), ct);
                await Task.Delay(Timeout.Infinite, ct);
                return;
            default:
                await stream.WriteAsync("S"u8.ToArray(), ct);
                await using (var tls = new SslStream(stream))
                {
                    await tls.AuthenticateAsServerAsync(new SslServerAuthenticationOptions { ServerCertificate = _certificate.Value }, ct);
                    await ConverseAsync(tls, ct);
                }

                return;
        }
    }

    private async Task ConverseAsync(Stream stream, CancellationToken ct)
    {
        var length = new byte[4];
        await stream.ReadExactlyAsync(length, ct);
        var startup = new byte[BinaryPrimitives.ReadInt32BigEndian(length) - 4];
        await stream.ReadExactlyAsync(startup, ct);
        StartupParameters.AddRange(Encoding.UTF8.GetString(startup, 4, startup.Length - 4).Split('\0', StringSplitOptions.RemoveEmptyEntries));

        if (StartupError is { } refused)
        {
            await stream.WriteAsync(Error(refused.State, refused.Text), ct);
            return;
        }

        if (!await SignInAsync(stream, ct))
        {
            return;
        }

        await stream.WriteAsync(Join(Message('S', Text("server_version"), Text("1.26.1")), Message('K', Int32(1), Int32(2)), Ready()), ct);

        while (true)
        {
            var (type, body) = await ReadAsync(stream, ct);
            if (type == 'X')
            {
                Terminated.TrySetResult();
                return;
            }

            var sql = Encoding.UTF8.GetString(body).TrimEnd('\0');
            Queries.Add(sql);
            if (SilentOnQuery)
            {
                await Task.Delay(Timeout.Infinite, ct);
            }

            var reply = Replies.TryGetValue(sql, out var scripted) ? scripted : Table(["name"]);
            await stream.WriteAsync(reply, ct);
        }
    }

    private async Task<bool> SignInAsync(Stream stream, CancellationToken ct)
    {
        switch (Auth)
        {
            case FakeAuth.Md5:
                byte[] salt = [1, 2, 3, 4];
                await stream.WriteAsync(Message('R', Int32(5), salt), ct);
                PasswordMessage = Encoding.UTF8.GetString((await ReadAsync(stream, ct)).Body).TrimEnd('\0');
                break;

            case FakeAuth.Cleartext:
                await stream.WriteAsync(Message('R', Int32(3)), ct);
                PasswordMessage = Encoding.UTF8.GetString((await ReadAsync(stream, ct)).Body).TrimEnd('\0');
                break;

            case FakeAuth.UnknownMechanism:
                await stream.WriteAsync(Message('R', Int32(10), Text("SCRAM-SHA-1"), [0]), ct);
                await ReadAsync(stream, ct);
                return false;

            case FakeAuth.Scram or FakeAuth.ScramWithoutProof or FakeAuth.ScramContinuedTwice:
                await ScramAsync(stream, ct);
                return true;
        }

        await stream.WriteAsync(Message('R', Int32(0)), ct);
        return true;
    }

    private async Task ScramAsync(Stream stream, CancellationToken ct)
    {
        await stream.WriteAsync(Message('R', Int32(10), Text("SCRAM-SHA-256"), [0]), ct);
        var initial = (await ReadAsync(stream, ct)).Body;
        var clientFirst = Encoding.UTF8.GetString(initial, "SCRAM-SHA-256\0".Length + 4, initial.Length - "SCRAM-SHA-256\0".Length - 4);
        var firstBare = clientFirst[3..];
        var salt = "0123456789abcdef"u8.ToArray();
        var serverFirst = $"r={firstBare[(firstBare.IndexOf("r=", StringComparison.Ordinal) + 2)..]}serverpart,s={Convert.ToBase64String(salt)},i=4096";
        await stream.WriteAsync(Message('R', Int32(11), Encoding.UTF8.GetBytes(serverFirst)), ct);
        var clientFinal = Encoding.UTF8.GetString((await ReadAsync(stream, ct)).Body);
        if (Auth == FakeAuth.ScramContinuedTwice)
        {
            await stream.WriteAsync(Message('R', Int32(11), Encoding.UTF8.GetBytes(serverFirst)), ct);
            await ReadAsync(stream, ct);
            return;
        }

        var withoutProof = clientFinal[..clientFinal.LastIndexOf(",p=", StringComparison.Ordinal)];
        var authMessage = Encoding.UTF8.GetBytes($"{firstBare},{serverFirst},{withoutProof}");

        var salted = Rfc2898DeriveBytes.Pbkdf2(Encoding.UTF8.GetBytes(Password), salt, 4096, HashAlgorithmName.SHA256, 32);
        var clientKey = HMACSHA256.HashData(salted, "Client Key"u8.ToArray());
        var clientSignature = HMACSHA256.HashData(SHA256.HashData(clientKey), authMessage);
        var proof = clientKey.Zip(clientSignature, (k, s) => (byte)(k ^ s)).ToArray();
        if (clientFinal[(withoutProof.Length + 3)..] != Convert.ToBase64String(proof))
        {
            await stream.WriteAsync(Error("08P01", "password authentication failed"), ct);
            return;
        }

        var signature = HMACSHA256.HashData(HMACSHA256.HashData(salted, "Server Key"u8.ToArray()), authMessage);
        if (BadSignature)
        {
            signature[0] ^= 1;
        }

        if (Auth == FakeAuth.Scram)
        {
            await stream.WriteAsync(Message('R', Int32(12), Encoding.UTF8.GetBytes("v=" + Convert.ToBase64String(signature))), ct);
        }

        await stream.WriteAsync(Message('R', Int32(0)), ct);
    }

    private static async Task<(char Type, byte[] Body)> ReadAsync(Stream stream, CancellationToken ct)
    {
        var header = new byte[5];
        await stream.ReadExactlyAsync(header, ct);
        var body = new byte[BinaryPrimitives.ReadInt32BigEndian(header.AsSpan(1)) - 4];
        await stream.ReadExactlyAsync(body, ct);
        return ((char)header[0], body);
    }

    public void Dispose()
    {
        _stop.Cancel();
        _listener.Stop();
        _stop.Dispose();
        if (_certificate.IsValueCreated)
        {
            _certificate.Value.Dispose();
        }
    }
}
