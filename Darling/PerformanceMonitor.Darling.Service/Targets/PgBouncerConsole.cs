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
using System.IO;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// A small PostgreSQL wire client for PgBouncer's admin console. Npgsql cannot be used: it sends every command through the extended protocol,
/// and the console answers that with an error and a disconnect. This signs in, runs a fixed list of SHOW commands with the simple query
/// message, and ends with Terminate. <c>--test-connection</c> calls it; the collectors are a later part.
/// </summary>
internal static partial class PgBouncerConsole
{
    private const int ProtocolVersion = 196608;
    private const int SslRequestCode = 80877103;
    private const int MaxMessageLength = 1024 * 1024;
    private const int MaxRows = 50_000;
    private const long MaxBytes = 16 * 1024 * 1024;
    private const int MaxMessageText = 300;

    /// <summary>
    /// Signs in, runs <paramref name="commands"/> in order on one connection and reports what came back. It does not throw for anything the server
    /// does; it throws only when <paramref name="cancellationToken"/> is cancelled. SHOW VERSION is always sent first, because it tells a console
    /// from some other server.
    /// </summary>
    public static async Task<PgBouncerReading> ReadAsync(
        PgBouncerConsoleOptions options,
        IReadOnlyList<PgBouncerCommand> commands,
        CancellationToken cancellationToken,
        PgBouncerLimits? limits = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(commands);
        limits ??= PgBouncerLimits.Default;

        var results = new Dictionary<PgBouncerCommand, PgBouncerResult>();
        string? version = null;
        var budget = new ByteBudget();

        PgBouncerReading End(PgBouncerStatus status, string message) =>
            new(status, Clean(message), version, results);

        using var total = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        total.CancelAfter(limits.Total);

        try
        {
            using var client = new TcpClient();
            Stream stream;
            using (var connect = CancellationTokenSource.CreateLinkedTokenSource(total.Token))
            {
                connect.CancelAfter(limits.Connect);
                await client.ConnectAsync(options.Host, options.Port, connect.Token);
                stream = await NegotiateTlsAsync(client, options, connect.Token);
                await SignInAsync(stream, options, connect.Token);
            }

            await using (stream)
            {
                var (versionResult, _) = await RunAsync(stream, PgBouncerCommand.Version, limits, budget, total.Token);
                version = versionResult.Rows.Count > 0 ? versionResult.Rows[0].GetText("version") : null;
                version = version is null ? null : Clean(version);
                if (version is null || !version.StartsWith("PgBouncer", StringComparison.Ordinal))
                {
                    return End(PgBouncerStatus.NoConsole, versionResult.Error ?? "The server did not answer SHOW VERSION as PgBouncer does.");
                }

                var note = "";
                foreach (var command in commands)
                {
                    var (result, problem) = command == PgBouncerCommand.Version
                        ? (versionResult, null)
                        : await RunAsync(stream, command, limits, budget, total.Token);
                    results[command] = result;
                    note = problem ?? note;
                }

                await TryTerminateAsync(stream, total.Token);
                return End(PgBouncerStatus.Ok, note);
            }
        }
        catch (Exception) when (cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException(cancellationToken);
        }
        catch (ConsoleException ex)
        {
            return End(ex.Status, ex.Message);
        }
        catch (OperationCanceledException)
        {
            return End(PgBouncerStatus.Unreachable, "The server did not answer within the time limit.");
        }
        catch (Exception ex) when (ex is SocketException or IOException or AuthenticationException or CryptographicException or ArgumentException
                                   or UnauthorizedAccessException)
        {
            return End(PgBouncerStatus.Unreachable, ex.InnerException is { } inner ? $"{ex.Message} {inner.Message}" : ex.Message);
        }
    }

    private static string Clean(string? text) => DarlingServerConnector.CleanServerText(text, MaxMessageText) ?? "";

    private static async Task<Stream> NegotiateTlsAsync(TcpClient client, PgBouncerConsoleOptions options, CancellationToken ct)
    {
        var network = client.GetStream();
        var request = new byte[8];
        BinaryPrimitives.WriteInt32BigEndian(request, 8);
        BinaryPrimitives.WriteInt32BigEndian(request.AsSpan(4), SslRequestCode);
        await network.WriteAsync(request, ct);

        /* Two bytes of room, so bytes sent along with the answer are seen. */
        var answer = new byte[2];
        var read = await network.ReadAsync(answer, ct);
        if (read == 0)
        {
            throw new ConsoleException(PgBouncerStatus.Unreachable, "The server closed the connection when asked for TLS.");
        }

        if (answer[0] == (byte)'N' && read == 1)
        {
            if (options.TlsMode != PgBouncerTlsMode.Optional)
            {
                throw new ConsoleException(PgBouncerStatus.Unreachable, "TLS is required and the server does not offer it.");
            }

            return network;
        }

        if (answer[0] != (byte)'S')
        {
            throw new ConsoleException(PgBouncerStatus.Unreachable, "The server gave no valid answer to the TLS request.");
        }

        /* Anything already waiting was sent unencrypted and would be read as if it came through TLS. */
        if (read > 1 || client.Available > 0)
        {
            throw new ConsoleException(PgBouncerStatus.Unreachable, "The server sent unencrypted bytes before TLS started.");
        }

        var tls = new SslStream(network, leaveInnerStreamOpen: false);
        try
        {
            await tls.AuthenticateAsClientAsync(TlsOptions(options), ct);
            return tls;
        }
        catch
        {
            await tls.DisposeAsync();
            throw;
        }
    }

    internal static SslClientAuthenticationOptions TlsOptions(PgBouncerConsoleOptions options)
    {
        var tls = new SslClientAuthenticationOptions { TargetHost = options.Host };

        /* The chain policy follows a PostgreSQL target's (PostgresTlsChainPolicy): downloads off only where the certificate is not judged. */
        if (options.TlsMode != PgBouncerTlsMode.VerifyFull)
        {
            /* Optional and Require encrypt without judging the certificate, as a PostgreSQL target's Prefer and Require do. */
            tls.CertificateChainPolicy = new X509ChainPolicy
            {
                DisableCertificateDownloads = true,
                RevocationMode = X509RevocationMode.NoCheck,
            };
#pragma warning disable CA5359
            tls.RemoteCertificateValidationCallback = static (_, _, _, _) => true;
#pragma warning restore CA5359
        }
        else if (!string.IsNullOrWhiteSpace(options.RootCertificate))
        {
            var roots = new X509Certificate2Collection();
            roots.ImportFromPemFile(options.RootCertificate);
            var policy = new X509ChainPolicy
            {
                TrustMode = X509ChainTrustMode.CustomRootTrust,
                RevocationMode = X509RevocationMode.NoCheck,
            };
            policy.CustomTrustStore.AddRange(roots);
            tls.CertificateChainPolicy = policy;
        }

        return tls;
    }

    /// <summary>
    /// Whether a sign-in error says the server cannot serve now, not that the login is wrong. PgBouncer sends its own errors as 08P01
    /// whatever the cause, so those are told apart by the texts of its client.c and objects.c (#13398).
    /// </summary>
    private static bool CannotServe(string? state, string? text) =>
        state is ['5', '3' or '7' or '8', ..]
        || (state == "08P01" && text is not null && Array.Exists(CannotServeTexts, t => text.Contains(t, StringComparison.OrdinalIgnoreCase)));

    private static readonly string[] CannotServeTexts =
        ["server login has been failing", "server shutting down", "pooler is shutting down", "no more connections allowed"];

    private static async Task SignInAsync(Stream stream, PgBouncerConsoleOptions options, CancellationToken ct)
    {
        var startup = new MemoryStream();
        startup.Write(new byte[8]);
        foreach (var part in new[] { "user", options.Username, "database", "pgbouncer" })
        {
            startup.Write(Encoding.UTF8.GetBytes(part));
            startup.WriteByte(0);
        }

        startup.WriteByte(0);
        var bytes = startup.ToArray();
        BinaryPrimitives.WriteInt32BigEndian(bytes, bytes.Length);
        BinaryPrimitives.WriteInt32BigEndian(bytes.AsSpan(4), ProtocolVersion);
        await stream.WriteAsync(bytes, ct);

        ScramSha256? scram = null;
        var scramVerified = false;
        var scramContinued = false;
        var signedIn = false;
        while (true)
        {
            var (type, body) = await ReadMessageAsync(stream, ct);
            switch (type)
            {
                case 'N' or 'S' or 'K':
                    break;

                case 'E':
                    var (state, text) = ParseError(body);
                    throw new ConsoleException(
                        state == "3D000" ? PgBouncerStatus.NoConsole
                            : CannotServe(state, text) ? PgBouncerStatus.Unreachable
                            : PgBouncerStatus.RefusedLogin,
                        $"{state}: {text}");

                case 'R' when !signedIn:
                    var code = ReadInt32(body, 0);
                    switch (code)
                    {
                        case 0:
                            /* A server that started SCRAM and then skips its proof has not shown it knows the password. */
                            if (scram is not null && !scramVerified)
                            {
                                throw Refused("The server accepted the sign-in without proving it knows the password.");
                            }

                            signedIn = true;
                            break;

                        case 3:
                            if (stream is not SslStream || options.TlsMode != PgBouncerTlsMode.VerifyFull)
                            {
                                throw Refused("The server asked for the password in clear text, which is sent only over TLS with VerifyFull. Use VerifyFull or SCRAM.");
                            }

                            await SendAsync(stream, 'p', NullTerminated(options.Password), ct);
                            break;

                        case 5:
                            if (body.Length < 8)
                            {
                                throw Protocol("The server sent a short MD5 request.");
                            }

                            await SendAsync(stream, 'p', NullTerminated(Md5Password(options, body.AsSpan(4, 4))), ct);
                            break;

                        case 10:
                            if (Array.IndexOf(Encoding.ASCII.GetString(body, 4, body.Length - 4).Split('\0'), "SCRAM-SHA-256") < 0)
                            {
                                throw Refused("The server offers no sign-in mechanism this client knows.");
                            }

                            scram = new ScramSha256(options.Password, Convert.ToBase64String(RandomNumberGenerator.GetBytes(18)));
                            var first = Encoding.UTF8.GetBytes(scram.ClientFirst());
                            var initial = new MemoryStream();
                            initial.Write(NullTerminated("SCRAM-SHA-256"));
                            var length = new byte[4];
                            BinaryPrimitives.WriteInt32BigEndian(length, first.Length);
                            initial.Write(length);
                            initial.Write(first);
                            await SendAsync(stream, 'p', initial.ToArray(), ct);
                            break;

                        case 11 when scram is not null && !scramContinued:
                            scramContinued = true;
                            string final;
                            try
                            {
                                final = scram.ClientFinal(Encoding.UTF8.GetString(body, 4, body.Length - 4));
                            }
                            catch (ArgumentException ex)
                            {
                                throw Refused(ex.Message);
                            }

                            await SendAsync(stream, 'p', Encoding.UTF8.GetBytes(final), ct);
                            break;

                        case 12 when scram is not null:
                            if (!scram.VerifyServerFinal(Encoding.UTF8.GetString(body, 4, body.Length - 4)))
                            {
                                throw Refused("The server's SCRAM signature is wrong.");
                            }

                            scramVerified = true;
                            break;

                        default:
                            throw Refused("The server asked for a sign-in method this client does not have.");
                    }

                    break;

                case 'Z' when signedIn:
                    return;

                default:
                    throw Protocol("The server sent an unexpected message during sign-in.");
            }
        }
    }

    private static string Md5Password(PgBouncerConsoleOptions options, ReadOnlySpan<byte> salt)
    {
        /* MD5 is what the protocol's md5 sign-in is made of; it is not used for anything else. */
#pragma warning disable CA5351
        var inner = Convert.ToHexStringLower(MD5.HashData(Encoding.UTF8.GetBytes(options.Password + options.Username)));
        byte[] salted = [.. Encoding.ASCII.GetBytes(inner), .. salt];
        return "md5" + Convert.ToHexStringLower(MD5.HashData(salted));
#pragma warning restore CA5351
    }

    private static ConsoleException Refused(string message) => new(PgBouncerStatus.RefusedLogin, message);

    private static ConsoleException Protocol(string message) => new(PgBouncerStatus.Unreachable, message);

    /// <summary>Ends the call with a status. Its message never holds the password.</summary>
    private sealed class ConsoleException(PgBouncerStatus status, string message) : Exception(message)
    {
        public PgBouncerStatus Status { get; } = status;
    }
}
