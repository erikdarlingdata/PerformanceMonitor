/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingWorker
{
    /// <summary>The longest a PostgreSQL target's unchanged certificate row goes without being written again (#12189).</summary>
    internal static readonly TimeSpan TargetCertificateRewriteInterval = TimeSpan.FromMinutes(10);

    /// <summary>What the last write for each server said, so a sweep that sees the same certificate does not write the row again (#12189).</summary>
    private readonly ConcurrentDictionary<int, (string Key, DateTime WrittenUtc)> _targetCertificateWrites = new();

    /// <summary>
    /// #12189: keeps the TLS certificate the PostgreSQL target presented at the collector's own handshake, so its expiry can be warned about.
    /// Nothing connects here: <see cref="PostgresServerCertificateObserver"/> holds what the handshakes this process already made saw, and
    /// this writes it to <c>config.pg_server_certificate</c>, replacing the server's row, when it changed or the last write is
    /// <see cref="TargetCertificateRewriteInterval"/> old. A server connected with a verifying SSL Mode (VerifyCA, VerifyFull) is recorded as
    /// <c>not_exposed</c>, because Npgsql gives a verifying handshake's certificate to nothing else. A server reached without TLS (SSL Mode
    /// Prefer, and none was offered) is recorded as <c>none</c>. A failed write is logged and left for the next sweep.
    /// </summary>
    internal async Task RecordServerCertificateAsync(ServerRuntime runtime, CancellationToken cancellationToken)
    {
        var postgres = _postgres;
        if (postgres is null || runtime.Target.Engine != CollectorTargetEngine.PostgreSql)
        {
            return;
        }

        try
        {
            var settings = new NpgsqlConnectionStringBuilder(runtime.ConnectionString);
            var now = DateTime.UtcNow;
            string state;
            PostgresServerCertificateObserver.Snapshot? certificate = null;
            var seen = now;
            switch (settings.SslMode)
            {
                case SslMode.VerifyCA:
                case SslMode.VerifyFull:
                    state = PgServerCertificateTable.StateNotExposed;
                    break;
                case SslMode.Disable:
                    state = PgServerCertificateTable.StateNone;
                    break;
                default:
                    certificate = PostgresServerCertificateObserver.Get(settings.Host, settings.Port);
                    if (certificate is not null)
                    {
                        state = PgServerCertificateTable.StatePresented;
                        seen = certificate.SeenUtc;
                    }
                    else if (settings.SslMode == SslMode.Require)
                    {
                        /* Require cannot connect without TLS, so a server with no recorded handshake has not been reached by this process yet. */
                        return;
                    }
                    else
                    {
                        state = PgServerCertificateTable.StateNone;
                    }

                    break;
            }

            var key = $"{state}|{certificate?.Thumbprint}|{certificate?.NotAfterUtc:O}";
            if (_targetCertificateWrites.TryGetValue(runtime.ServerId, out var last)
                && last.Key == key && now - last.WrittenUtc < TargetCertificateRewriteInterval)
            {
                return;
            }

            await PgServerCertificateTable.UpsertAsync(postgres, runtime.ServerId, state, seen, certificate, cancellationToken);
            _targetCertificateWrites[runtime.ServerId] = (key, now);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogDebug("TLS certificate row for '{Server}' was not written; the next sweep tries again: {Error}", runtime.Config.DisplayName, ex.Message);
        }
    }
}
