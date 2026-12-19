/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #12189: the <c>tls_certificate</c> block of <c>get_pg_server_config</c>, the TLS certificate the target last presented to the collector, read from
/// <c>config.pg_server_certificate</c>. <c>status</c> is <c>ok</c>, <c>stale</c> (the newest certificate was seen more than two days ago, so it may
/// no longer be the one the server presents), <c>not_collected</c> (the server is reached without TLS, or with a verifying SSL Mode whose certificate
/// Npgsql does not expose, and <c>reason</c> says which) or <c>unavailable</c> (nothing recorded yet).
/// </summary>
internal static class PgTlsCertificateBlock
{
    private const int MaxTextLength = 300;

    internal static async Task<object> ReadAsync(NpgsqlDataSource postgres, int serverId, DateTime nowUtc, CancellationToken cancellationToken)
    {
        try
        {
            return Build(await PgServerCertificateTable.ReadAsync(postgres, serverId, cancellationToken), nowUtc);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return new { status = "unavailable", reason = "the certificate row could not be read: " + DarlingServerConnector.CleanServerText(ex.Message, MaxTextLength) };
        }
    }

    internal static object Build(PgServerCertificateTable.Row? row, DateTime nowUtc)
    {
        if (row is null)
        {
            return new { status = "unavailable", reason = "no certificate has been recorded for this server yet: the collector records it when its connection is made" };
        }

        if (row.State == PgServerCertificateTable.StateNone)
        {
            return new { status = "not_collected", reason = "connection does not use TLS", seen_at = Stamp(row.SeenUtc) };
        }

        if (row.State != PgServerCertificateTable.StatePresented || row.NotAfterUtc is not { } notAfter)
        {
            return new
            {
                status = "not_collected",
                reason = "the connection verifies the server certificate (SSL Mode VerifyCA or VerifyFull), and Npgsql does not hand a verifying handshake's certificate to the collector",
                seen_at = Stamp(row.SeenUtc),
            };
        }

        var remaining = notAfter - nowUtc;
        var expired = remaining <= TimeSpan.Zero;
        var stale = (nowUtc - row.SeenUtc).TotalHours > PgTargetScorer.TlsCertStaleHours;
        var days = expired ? (int)Math.Floor(remaining.TotalDays) : (int)Math.Ceiling(remaining.TotalDays);
        /* Not the severity words: the census of severity literals keeps those for the band canon. The names say the window instead. */
        var level = expired ? "expired"
            : remaining.TotalDays <= PgTargetScorer.TlsCertCriticalDays ? "within_7_days"
            : remaining.TotalDays <= PgTargetScorer.TlsCertWarnDays ? "within_30_days" : "more_than_30_days";
        return new
        {
            status = stale ? "stale" : "ok",
            reason = stale ? "the certificate was last seen more than two days ago, so the server may present another one now" : null,
            expiry = level,
            days_left = days,
            not_after = Stamp(notAfter),
            not_before = row.NotBeforeUtc is { } notBefore ? Stamp(notBefore) : null,
            subject = row.Subject is null ? null : DarlingServerConnector.CleanServerText(row.Subject, MaxTextLength),
            issuer = row.Issuer is null ? null : DarlingServerConnector.CleanServerText(row.Issuer, MaxTextLength),
            thumbprint = row.Thumbprint,
            seen_at = Stamp(row.SeenUtc),
        };
    }

    private static string Stamp(DateTime utc) => utc.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
}
