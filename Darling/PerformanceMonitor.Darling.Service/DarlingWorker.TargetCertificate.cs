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

    /// <summary>The longest a server goes between probes of its certificate (#12189). A probe is a TCP connection and a TLS handshake that sends no credential.</summary>
    internal static readonly TimeSpan TargetCertificateProbeInterval = TimeSpan.FromHours(24);

    /// <summary>The least time between two warnings about a failed certificate write for one server (#12189).</summary>
    internal static readonly TimeSpan TargetCertificateWarnInterval = TimeSpan.FromHours(1);

    /// <summary>When each server's certificate was last probed, success or not, so a server is probed at most once per <see cref="TargetCertificateProbeInterval"/>.</summary>
    private readonly ConcurrentDictionary<int, DateTime> _targetCertificateProbes = new();

    /// <summary>When each server's failed certificate write was last warned about.</summary>
    private readonly ConcurrentDictionary<int, DateTime> _targetCertificateWarnings = new();

    /// <summary>The probes running in the background, kept for tests to await.</summary>
    internal Task? LastTargetCertificateProbe { get; private set; }

    /// <summary>
    /// #12189: keeps the TLS certificate the PostgreSQL target presented, so its expiry can be warned about. The sweep itself connects to nothing:
    /// <see cref="PostgresServerCertificateObserver"/> holds what the handshakes this process already made saw, and this writes it to
    /// <c>config.pg_server_certificate</c>, replacing the server's row, when it changed or the last write is
    /// <see cref="TargetCertificateRewriteInterval"/> old. SSL Mode Disable is recorded as <c>none</c>. A connection this process opened without TLS
    /// (SSL Mode Prefer or Allow, observed by the connection's own <c>pg_stat_ssl</c> read) is recorded as <c>none</c>. Where the handshake gives the
    /// observer nothing (VerifyCA, VerifyFull, a Root Certificate, or no connection made yet) the sweep writes nothing and starts
    /// <see cref="ProbeServerCertificateAsync"/> in the background, at most once per <see cref="TargetCertificateProbeInterval"/>. A row already
    /// stored is never replaced by a guess: a server this process has not reached leaves its row as it was.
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
            if (settings.SslMode is SslMode.VerifyCA or SslMode.VerifyFull)
            {
                StartCertificateProbe(runtime, settings, cancellationToken);
                return;
            }

            if (settings.SslMode == SslMode.Disable)
            {
                state = PgServerCertificateTable.StateNone;
            }
            else if (PostgresServerCertificateObserver.Get(settings.Host, settings.Port) is { } observed)
            {
                certificate = observed;
                state = PgServerCertificateTable.StatePresented;
                seen = observed.SeenUtc;
            }
            else if (PostgresServerCertificateObserver.WasPlaintext(settings.Host, settings.Port))
            {
                state = PgServerCertificateTable.StateNone;
            }
            else
            {
                /* No handshake gave the observer a certificate and no plaintext open was seen: this process has not reached the server (a stored row
                   stays as it is), or its handshake is one the observer is not handed (a Root Certificate, set in the string or in the environment). */
                StartCertificateProbe(runtime, settings, cancellationToken);
                return;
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
            WarnCertificateWriteFailed(runtime, ex);
        }
    }

    /// <summary>
    /// #12189: a failed certificate write is a warning, once per server per <see cref="TargetCertificateWarnInterval"/>, and the next sweep tries
    /// again. A sweep runs every few seconds, so an unthrottled warning would fill the log while the store is down, and a Debug line alone left
    /// an expiry warning silently missing.
    /// </summary>
    private void WarnCertificateWriteFailed(ServerRuntime runtime, Exception ex)
    {
        var now = DateTime.UtcNow;
        if (_targetCertificateWarnings.TryGetValue(runtime.ServerId, out var warned) && now - warned < TargetCertificateWarnInterval)
        {
            _logger.LogDebug("TLS certificate row for '{Server}' was not written: {Error}", runtime.Config.DisplayName, ex.Message);
            return;
        }

        _targetCertificateWarnings[runtime.ServerId] = now;
        _logger.LogWarning(
            "The TLS certificate row for '{Server}' could not be written, so its certificate expiry is not being tracked. The next sweep tries again, and this warning repeats at most once an hour: {Error}",
            runtime.Config.DisplayName, ex.Message);
    }

    /// <summary>Starts the probe in the background when this server has not been probed within <see cref="TargetCertificateProbeInterval"/>.</summary>
    private void StartCertificateProbe(ServerRuntime runtime, NpgsqlConnectionStringBuilder settings, CancellationToken cancellationToken)
    {
        var now = DateTime.UtcNow;
        if (_targetCertificateProbes.TryGetValue(runtime.ServerId, out var last) && now - last < TargetCertificateProbeInterval)
        {
            return;
        }

        _targetCertificateProbes[runtime.ServerId] = now;
        LastTargetCertificateProbe = Task.Run(() => ProbeServerCertificateAsync(runtime, settings, cancellationToken), CancellationToken.None);
    }

    /// <summary>
    /// #12189: probes the server's certificate (<see cref="PostgresServerCertificateProbe"/>) within the connection string's connect timeout and
    /// writes the answer through the same writer as the sweep: <c>presented</c> with the certificate, or <c>none</c> when the server offers no TLS.
    /// A probe that learned nothing writes nothing.
    /// </summary>
    internal async Task ProbeServerCertificateAsync(ServerRuntime runtime, NpgsqlConnectionStringBuilder settings, CancellationToken cancellationToken)
    {
        var postgres = _postgres;
        if (postgres is null)
        {
            return;
        }

        try
        {
            var deadline = TimeSpan.FromSeconds(settings.Timeout > 0 ? settings.Timeout : 15);
            var result = await PostgresServerCertificateProbe.ProbeAsync(settings.Host ?? "localhost", settings.Port, deadline, cancellationToken);
            switch (result.Outcome)
            {
                case PostgresServerCertificateProbe.Outcome.Presented:
                    await PgServerCertificateTable.UpsertAsync(
                        postgres, runtime.ServerId, PgServerCertificateTable.StatePresented, result.Certificate!.SeenUtc, result.Certificate, cancellationToken);
                    break;
                case PostgresServerCertificateProbe.Outcome.NoTls:
                    await PgServerCertificateTable.UpsertAsync(
                        postgres, runtime.ServerId, PgServerCertificateTable.StateNone, DateTime.UtcNow, null, cancellationToken);
                    break;
                default:
                    _logger.LogDebug("TLS certificate probe of '{Server}' learned nothing: {Error}", runtime.Config.DisplayName, result.Error);
                    break;
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            WarnCertificateWriteFailed(runtime, ex);
        }
    }
}
