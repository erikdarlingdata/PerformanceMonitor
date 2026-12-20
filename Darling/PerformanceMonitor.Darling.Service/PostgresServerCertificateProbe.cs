/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #12189: reads the TLS certificate a PostgreSQL server presents without Npgsql, for a target whose connection hands the handshake's certificate to
/// nothing else (SSL Mode VerifyCA and VerifyFull, where Npgsql throws if the validation callback is replaced, and a Root Certificate, where it throws
/// for any mode). It opens a TCP connection, sends the 8-byte SSLRequest (length 8, code 80877103) and reads one byte. On <c>S</c> it runs a client
/// TLS handshake whose validation callback keeps the leaf certificate and accepts it, then closes. On <c>N</c> the server offers no TLS. No startup
/// packet and no credential is ever sent, so the server sees a client that asked for TLS and went away. One hard deadline covers the connect, the
/// answer and the handshake.
/// </summary>
internal static class PostgresServerCertificateProbe
{
    /// <summary>What the probe found.</summary>
    internal enum Outcome
    {
        /// <summary>The server answered <c>S</c> and presented a certificate.</summary>
        Presented,

        /// <summary>The server answered <c>N</c>: it does not offer TLS.</summary>
        NoTls,

        /// <summary>Nothing was learned: the connect, the answer or the handshake failed or ran past the deadline.</summary>
        Failed,
    }

    /// <summary>The probe's answer. <see cref="Certificate"/> is set only for <see cref="Outcome.Presented"/>, <see cref="Error"/> only for <see cref="Outcome.Failed"/>.</summary>
    internal sealed record Result(Outcome Outcome, PostgresServerCertificateObserver.Snapshot? Certificate, string? Error);

    /// <summary>The SSLRequest message: length 8, then the request code 80877103 (1234, 5679), both big-endian.</summary>
    private static readonly byte[] SslRequest = [0x00, 0x00, 0x00, 0x08, 0x04, 0xD2, 0x16, 0x2F];

    internal static async Task<Result> ProbeAsync(string host, int port, TimeSpan deadline, CancellationToken cancellationToken)
    {
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(deadline);
        var token = budget.Token;
        try
        {
            using var client = new TcpClient { NoDelay = true };
            await client.ConnectAsync(host, port, token).ConfigureAwait(false);
            var stream = client.GetStream();
            await stream.WriteAsync(SslRequest, token).ConfigureAwait(false);

            var answer = new byte[1];
            if (await stream.ReadAsync(answer, token).ConfigureAwait(false) != 1)
            {
                return new Result(Outcome.Failed, null, "the server closed the connection without answering the SSL request");
            }

            if (answer[0] == (byte)'N')
            {
                return new Result(Outcome.NoTls, null, null);
            }

            if (answer[0] != (byte)'S')
            {
                return new Result(Outcome.Failed, null, $"the server answered the SSL request with byte {answer[0]}");
            }

            PostgresServerCertificateObserver.Snapshot? seen = null;
            /* CA5359: the callback accepts every certificate on purpose. The probe only reads the certificate's dates and names, and sends no credential,
               no startup packet and no query over this stream, so there is nothing for a forged certificate to take. */
#pragma warning disable CA5359
            await using var tls = new SslStream(stream, leaveInnerStreamOpen: false, (_, certificate, _, _) =>
            {
                seen = PostgresServerCertificateObserver.Read(certificate);
                return true;
            });
#pragma warning restore CA5359
            await tls.AuthenticateAsClientAsync(
                new SslClientAuthenticationOptions
                {
                    TargetHost = host,
                    /* Nothing is trusted or verified here, so nothing is fetched: no issuer, CRL or OCSP address the certificate names is followed. */
                    CertificateChainPolicy = new X509ChainPolicy { DisableCertificateDownloads = true, RevocationMode = X509RevocationMode.NoCheck },
                },
                token).ConfigureAwait(false);

            return seen is null
                ? new Result(Outcome.Failed, null, "the handshake finished without a server certificate")
                : new Result(Outcome.Presented, seen, null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return new Result(
                Outcome.Failed, null,
                ex is OperationCanceledException ? $"no answer within {deadline.TotalSeconds:0} seconds" : ex.GetType().Name + ": " + ex.Message);
        }
    }
}
